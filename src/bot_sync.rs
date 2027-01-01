
//! 按 Orca Bot 稳定 UUID 自动同步改名。
//!
//! Orca Bot 的 id（UUID）不可变，显示名 name 可被用户随时修改。桥接把绑定时的 UUID 记录为
//! default_bot_id（账号配置）/ route_prefs.bot_id（/use 路由），之后在启动、面板刷新、投递失败时
//! 对照 orca bot list --json 对账：名字仍存在则回填 UUID；名字消失但 UUID 命中则视为改名，
//! 自动把 bot:<old> / chat:<old>/<cid> 更新为新名字并落盘。

use crate::error::{BridgeError, Result};
use crate::router::BridgeRouter;
use crate::session::SessionStore;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use toml_edit::{value, DocumentMut, Item, Table};

/// 面板刷新触发对账的最短间隔
pub const RECONCILE_TTL: Duration = Duration::from_secs(8);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveBot {
    pub id: String,
    pub name: String,
    /// 远程配对主机（来自 `server.on` / `server.name`）；本机 Bot 为 None
    pub server: Option<String>,
}

/// 解析 orca bot list --json，完整保留 id（UUID）、name 与远程 server。
pub fn parse_live_bots(raw_json: &str) -> Vec<LiveBot> {
    let Ok(val) = serde_json::from_str::<Value>(raw_json.trim()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    collect(&val, &mut out);
    out
}

fn collect(val: &Value, out: &mut Vec<LiveBot>) {
    if let Some(arr) = val.as_array() {
        for item in arr {
            let Some(name) = item.get("name").and_then(|v| v.as_str()).map(str::trim) else {
                continue;
            };
            if name.is_empty() {
                continue;
            }
            let id = item
                .get("id")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("")
                .to_string();
            let server = item
                .get("server")
                .and_then(|s| {
                    s.get("on")
                        .or_else(|| s.get("name"))
                        .and_then(|v| v.as_str())
                        .or_else(|| s.as_str())
                })
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("local"))
                .map(str::to_string);
            let name = name.strip_prefix("bot:").unwrap_or(name).to_string();
            if !out
                .iter()
                .any(|b| b.name == name && b.id == id && b.server == server)
            {
                out.push(LiveBot { id, name, server });
            }
        }
        return;
    }
    for key in ["result", "data"] {
        if let Some(inner) = val.get(key) {
            collect(inner, out);
        }
    }
    for key in ["bots", "items", "list"] {
        if let Some(inner) = val.get(key) {
            collect(inner, out);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BotTarget {
    Bot {
        name: String,
        server: Option<String>,
    },
    Chat {
        name: String,
        server: Option<String>,
        chat_id: String,
    },
}

fn parse_bot_target(target: &str) -> Option<BotTarget> {
    let t = target.trim();
    if let Some(rest) = t.strip_prefix("bot:") {
        let (name, server) = crate::orca::split_bot_name_and_host(rest);
        return (!name.is_empty()).then(|| BotTarget::Bot {
            name: name.to_string(),
            server: server.map(str::to_string),
        });
    }
    if let Some(rest) = t.strip_prefix("chat:") {
        let (bot_part, cid) = rest.split_once('/')?;
        let (name, server) = crate::orca::split_bot_name_and_host(bot_part);
        let cid = cid.trim();
        if name.is_empty() || cid.is_empty() {
            return None;
        }
        return Some(BotTarget::Chat {
            name: name.to_string(),
            server: server.map(str::to_string),
            chat_id: cid.to_string(),
        });
    }
    None
}

/// 目标是否指向某个 Orca Bot（bot:<name>[@<host>] 或 chat:<name>[@<host>]/<chat-id>）
pub fn is_bot_target(target: &str) -> bool {
    parse_bot_target(target).is_some()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileAction {
    /// 非 Bot 目标，跳过
    Skip,
    /// 名字仍存在；backfill 为需要回填/修正的 bot_id
    Unchanged { backfill: Option<String> },
    /// 已改名
    Renamed { new_target: String, bot_id: String },
    /// 名字不存在且无法按 UUID 找回
    Unresolved,
}

pub fn reconcile_bot_target(
    target: &str,
    stored_bot_id: Option<&str>,
    live_bots: &[LiveBot],
) -> ReconcileAction {
    let Some(parsed) = parse_bot_target(target) else {
        return ReconcileAction::Skip;
    };
    let (name, server, chat_id) = match &parsed {
        BotTarget::Bot { name, server } => (name.as_str(), server.as_deref(), None),
        BotTarget::Chat {
            name,
            server,
            chat_id,
        } => (name.as_str(), server.as_deref(), Some(chat_id.as_str())),
    };
    let stored = stored_bot_id.map(str::trim).filter(|s| !s.is_empty());
    if let Some(live) = live_bots
        .iter()
        .find(|b| b.name == name && b.server.as_deref() == server)
    {
        let backfill = if live.id.is_empty() {
            None
        } else if stored != Some(live.id.as_str()) {
            Some(live.id.clone())
        } else {
            None
        };
        return ReconcileAction::Unchanged { backfill };
    }
    if let Some(sid) = stored {
        if let Some(live) = live_bots
            .iter()
            .find(|b| !b.id.is_empty() && b.id == sid && b.server.as_deref() == server)
        {
            let new_target = crate::orca::format_bot_target(&live.name, server, chat_id);
            return ReconcileAction::Renamed {
                new_target,
                bot_id: live.id.clone(),
            };
        }
    }
    ReconcileAction::Unresolved
}

/// 按名字与所在主机查 UUID
pub fn bot_id_for_name(target: &str, live_bots: &[LiveBot]) -> Option<String> {
    let parsed = parse_bot_target(target)?;
    let (name, server) = match parsed {
        BotTarget::Bot { name, server } | BotTarget::Chat { name, server, .. } => (name, server),
    };
    live_bots
        .iter()
        .find(|b| b.name == name && b.server == server && !b.id.is_empty())
        .map(|b| b.id.clone())
}

// ---------------- config.toml 读写 ----------------

#[derive(Debug, Clone)]
pub struct AccountTargetRow {
    /// None 表示旧版单账号（写顶层 [orca]）
    pub account_id: Option<String>,
    pub target: String,
    pub bot_id: Option<String>,
}

fn tbl_str(t: &Table, key: &str) -> String {
    t.get(key)
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string()
}

fn load_doc(path: &Path) -> Result<DocumentMut> {
    let raw = std::fs::read_to_string(path)?;
    raw.parse::<DocumentMut>()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))
}

/// 读取配置中所有账号（含停用账号）的目标与 default_bot_id
pub fn read_account_targets(path: &Path) -> Result<Vec<AccountTargetRow>> {
    let doc = load_doc(path)?;
    let top_target = doc
        .get("orca")
        .and_then(|i| i.as_table())
        .map(|t| tbl_str(t, "default_terminal"))
        .unwrap_or_default();
    let top_id = doc
        .get("orca")
        .and_then(|i| i.as_table())
        .map(|t| tbl_str(t, "default_bot_id"))
        .filter(|s| !s.is_empty());
    let mut rows = Vec::new();
    let accounts = doc
        .get("wecom_accounts")
        .and_then(|i| i.as_array_of_tables())
        .filter(|a| !a.is_empty());
    if let Some(arr) = accounts {
        for t in arr.iter() {
            let id = tbl_str(t, "id");
            if id.is_empty() {
                continue;
            }
            let own = tbl_str(t, "default_terminal");
            let (target, bot_id) = if own.is_empty() {
                (top_target.clone(), top_id.clone())
            } else {
                (
                    own,
                    Some(tbl_str(t, "default_bot_id")).filter(|s| !s.is_empty()),
                )
            };
            rows.push(AccountTargetRow {
                account_id: Some(id),
                target,
                bot_id,
            });
        }
    } else {
        rows.push(AccountTargetRow {
            account_id: None,
            target: top_target,
            bot_id: top_id,
        });
    }
    Ok(rows)
}

fn account_table_mut<'a>(doc: &'a mut DocumentMut, account_id: Option<&str>) -> Option<&'a mut Table> {
    match account_id {
        None => {
            if doc.get("orca").and_then(|i| i.as_table()).is_none() {
                doc["orca"] = Item::Table(Table::new());
            }
            doc.get_mut("orca").and_then(|i| i.as_table_mut())
        }
        Some(id) => doc
            .get_mut("wecom_accounts")?
            .as_array_of_tables_mut()?
            .iter_mut()
            .find(|t| tbl_str(t, "id") == id),
    }
}

/// 一项配置更新：new_target 为 Some 时改写 default_terminal；bot_id 为 Some(Some) 写入、Some(None) 删除
#[derive(Debug, Clone)]
pub struct TargetUpdate {
    pub account_id: Option<String>,
    pub new_target: Option<String>,
    pub bot_id: Option<Option<String>>,
}

/// 在 TOML 文本上应用更新（保留注释与表顺序），返回新文本与是否有变化
pub fn apply_target_updates_str(input: &str, updates: &[TargetUpdate]) -> Result<(String, bool)> {
    let mut doc: DocumentMut = input
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    let mut changed = false;
    for u in updates {
        let Some(table) = account_table_mut(&mut doc, u.account_id.as_deref()) else {
            continue;
        };
        if let Some(nt) = &u.new_target {
            if tbl_str(table, "default_terminal") != *nt {
                table["default_terminal"] = value(nt.as_str());
                changed = true;
            }
        }
        if let Some(bid) = &u.bot_id {
            match bid {
                Some(id) => {
                    if tbl_str(table, "default_bot_id") != *id {
                        table["default_bot_id"] = value(id.as_str());
                        changed = true;
                    }
                }
                None => {
                    if table.remove("default_bot_id").is_some() {
                        changed = true;
                    }
                }
            }
        }
    }
    Ok((doc.to_string(), changed))
}

fn atomic_write_private(path: &Path, content: &str) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let fname = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("config.toml");
    let tmp = parent.join(format!(".{fname}.{}.tmp", uuid::Uuid::new_v4()));
    std::fs::write(&tmp, content)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

pub fn persist_target_updates(path: &Path, updates: &[TargetUpdate]) -> Result<bool> {
    if updates.is_empty() || !path.exists() {
        return Ok(false);
    }
    let _guard = crate::setup::config_write_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let raw = std::fs::read_to_string(path)?;
    let (rendered, changed) = apply_target_updates_str(&raw, updates)?;
    if changed {
        atomic_write_private(path, &rendered)?;
    }
    Ok(changed)
}

/// 面板保存目标后记录 default_bot_id：非 Bot 目标清空；Bot 目标优先用传入 UUID，否则按名解析。
pub fn record_default_bot_id(
    path: &Path,
    account_id: Option<&str>,
    target: &str,
    explicit_bot_id: Option<&str>,
    live_bots: &[LiveBot],
) -> Result<()> {
    let bot_id = if !is_bot_target(target) {
        None
    } else {
        explicit_bot_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| bot_id_for_name(target, live_bots))
    };
    // Bot 目标但解析不到 UUID 时不改动已有记录以外：清空以免旧 UUID 指向别的 Bot
    persist_target_updates(
        path,
        &[TargetUpdate {
            account_id: account_id.map(str::to_string),
            new_target: None,
            bot_id: Some(bot_id),
        }],
    )?;
    Ok(())
}

// ---------------- 对账执行 ----------------

#[derive(Debug, Default, Clone)]
pub struct SyncReport {
    pub renamed: Vec<(String, String, String)>, // (account, old, new)
    pub backfilled: usize,
    pub routes_renamed: usize,
}

struct Cache {
    at: Option<Instant>,
    bots: Vec<LiveBot>,
}

fn cache() -> &'static Mutex<Cache> {
    static C: OnceLock<Mutex<Cache>> = OnceLock::new();
    C.get_or_init(|| Mutex::new(Cache { at: None, bots: Vec::new() }))
}

fn sync_lock() -> &'static tokio::sync::Mutex<()> {
    static L: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    L.get_or_init(|| tokio::sync::Mutex::new(()))
}

async fn fetch_live_bots(cli_bin: &str, force: bool) -> Option<Vec<LiveBot>> {
    if !force {
        if let Ok(c) = cache().lock() {
            if let Some(at) = c.at {
                if at.elapsed() < RECONCILE_TTL {
                    return Some(c.bots.clone());
                }
            }
        }
    }
    let args = vec!["bot".to_string(), "list".to_string(), "--json".to_string()];
    let out = crate::transport::default_cli_runner()
        .run(cli_bin, &args, &[], Duration::from_secs(10))
        .await
        .ok()?;
    if !out.success {
        return None;
    }
    let bots = parse_live_bots(&String::from_utf8_lossy(&out.stdout));
    if bots.is_empty() {
        return None;
    }
    if let Ok(mut c) = cache().lock() {
        c.at = Some(Instant::now());
        c.bots = bots.clone();
    }
    Some(bots)
}

/// 用给定的 live bots 执行一次对账（便于单测）
pub async fn reconcile_with_bots(
    cfg_path: &Path,
    store: &SessionStore,
    router: Option<&BridgeRouter>,
    live: &[LiveBot],
) -> Result<SyncReport> {
    let mut report = SyncReport::default();
    let rows = read_account_targets(cfg_path)?;
    let mut updates = Vec::new();
    for row in rows {
        match reconcile_bot_target(&row.target, row.bot_id.as_deref(), live) {
            ReconcileAction::Unchanged { backfill: Some(id) } => {
                updates.push(TargetUpdate {
                    account_id: row.account_id.clone(),
                    new_target: None,
                    bot_id: Some(Some(id)),
                });
                report.backfilled += 1;
            }
            ReconcileAction::Renamed { new_target, bot_id } => {
                tracing::info!(
                    account_id = row.account_id.as_deref().unwrap_or("default"),
                    old_target = %row.target,
                    new_target = %new_target,
                    bot_id = %bot_id,
                    "检测到 Orca Bot 已改名，按稳定 UUID 自动同步绑定目标"
                );
                report.renamed.push((
                    row.account_id.clone().unwrap_or_else(|| "default".into()),
                    row.target.clone(),
                    new_target.clone(),
                ));
                updates.push(TargetUpdate {
                    account_id: row.account_id.clone(),
                    new_target: Some(new_target),
                    bot_id: Some(Some(bot_id)),
                });
            }
            _ => {}
        }
    }
    persist_target_updates(cfg_path, &updates)?;

    // 内存态：仅更新目标，不触发热加载/WS 重连
    if let Some(router) = router {
        for (acct, _old, new) in &report.renamed {
            router.apply_renamed_default_target(acct, new).await;
        }
    }

    // SQLite /use 路由
    let routes = store.list_route_prefs().await?;
    for (route_key, alias, stored_id) in routes {
        let target_id = router
            .map(|r| r.resolve_alias(&alias))
            .unwrap_or_else(|| alias.clone());
        match reconcile_bot_target(&target_id, stored_id.as_deref(), live) {
            ReconcileAction::Unchanged { backfill: Some(id) } => {
                store.set_route_bot_id(route_key, id).await?;
            }
            ReconcileAction::Renamed { new_target, bot_id } => {
                // 别名若是 session.bots 映射名则只更新 bot_id；直接写 bot:/chat: 的别名同步改名
                if alias == target_id {
                    let n = store
                        .rename_route_target(&route_key, &alias, &new_target, &bot_id)
                        .await?;
                    report.routes_renamed += n;
                } else {
                    store.set_route_bot_id(route_key.clone(), bot_id).await?;
                }
                tracing::info!(route_key = %route_key, old = %target_id, new = %new_target, "已同步 /use 路由到改名后的 Bot");
            }
            _ => {}
        }
    }
    Ok(report)
}

/// 拉取 Bot 列表并对账。force=true 跳过 TTL 缓存。
pub async fn reconcile_bot_names(
    cfg_path: &Path,
    cli_bin: &str,
    store: &SessionStore,
    router: Option<&BridgeRouter>,
    force: bool,
) -> Option<SyncReport> {
    let _guard = sync_lock().lock().await;
    let live = fetch_live_bots(cli_bin, force).await?;
    match reconcile_with_bots(cfg_path, store, router, &live).await {
        Ok(r) => Some(r),
        Err(e) => {
            tracing::warn!(error = %e, "Orca Bot 改名对账失败");
            None
        }
    }
}

pub async fn live_bots_cached(cli_bin: &str) -> Vec<LiveBot> {
    fetch_live_bots(cli_bin, false).await.unwrap_or_default()
}

/// 投递失败是否像「找不到目标 Bot」（Bot 被改名或删除）
pub fn looks_like_missing_bot_error(err: &str) -> bool {
    let l = err.to_ascii_lowercase();
    let mentions_bot = l.contains("bot");
    mentions_bot
        && (l.contains("not found")
            || l.contains("unknown")
            || l.contains("no such")
            || l.contains("no bot named")
            || l.contains("does not exist")
            || l.contains("not exist")
            || err.contains("不存在")
            || err.contains("未找到")
            || err.contains("找不到"))
}

/// 投递失败后的改名自愈：强制拉取最新 Bot 列表对账。
/// 返回该失败目标改名后的新目标（仅当确认是改名时）。
pub async fn heal_renamed_target(
    cli_bin: &str,
    store: &SessionStore,
    router: Option<&BridgeRouter>,
    failed_target: &str,
) -> Option<String> {
    let cfg_path = config_path()?;
    if !is_bot_target(failed_target) {
        return None;
    }
    let _guard = sync_lock().lock().await;
    let live = fetch_live_bots(cli_bin, true).await?;
    // 失败目标当前名字若仍存在，说明不是改名
    if !matches!(
        reconcile_bot_target(failed_target, None, &live),
        ReconcileAction::Unresolved
    ) {
        return None;
    }
    // 找出记录过的 UUID：账号 default_terminal 或 /use 路由
    let mut stored: Option<String> = None;
    if let Ok(rows) = read_account_targets(&cfg_path) {
        stored = rows
            .iter()
            .find(|r| r.target.trim() == failed_target.trim())
            .and_then(|r| r.bot_id.clone());
    }
    if stored.is_none() {
        if let Ok(routes) = store.list_route_prefs().await {
            stored = routes
                .into_iter()
                .find(|(_, alias, _)| alias.trim() == failed_target.trim())
                .and_then(|(_, _, id)| id);
        }
    }
    let stored = stored?;
    match reconcile_bot_target(failed_target, Some(&stored), &live) {
        ReconcileAction::Renamed { new_target, .. } => {
            if let Err(e) = reconcile_with_bots(&cfg_path, store, router, &live).await {
                tracing::warn!(error = %e, "投递失败后的 Bot 改名对账写回失败");
            }
            Some(new_target)
        }
        _ => None,
    }
}

static CFG_PATH: OnceLock<PathBuf> = OnceLock::new();

pub fn set_config_path(p: PathBuf) {
    let _ = CFG_PATH.set(p);
}

pub fn config_path() -> Option<PathBuf> {
    CFG_PATH.get().cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIST: &str = r#"{"ok":true,"result":{"bots":[{"id":"533e678c-e80f-4048-9d42-b85d06df504c","name":"OrcaBot","agent":"hermes"},{"id":"eb0d3765-95b3-4e49-a7d1-7b4a688ab65d","name":"GroqBuild"}]}}"#;

    #[test]
    fn parse_live_bots_keeps_uuid_and_name() {
        let bots = parse_live_bots(LIST);
        assert_eq!(bots.len(), 2);
        assert_eq!(bots[0].id, "533e678c-e80f-4048-9d42-b85d06df504c");
        assert_eq!(bots[0].name, "OrcaBot");
        assert_eq!(bots[1].name, "GroqBuild");
    }

    #[test]
    fn reconcile_backfills_when_name_exists() {
        let bots = parse_live_bots(LIST);
        assert_eq!(
            reconcile_bot_target("bot:OrcaBot", None, &bots),
            ReconcileAction::Unchanged {
                backfill: Some("533e678c-e80f-4048-9d42-b85d06df504c".into())
            }
        );
        assert_eq!(
            reconcile_bot_target("chat:OrcaBot/c1", Some("533e678c-e80f-4048-9d42-b85d06df504c"), &bots),
            ReconcileAction::Unchanged { backfill: None }
        );
    }

    #[test]
    fn reconcile_detects_rename_for_bot_and_chat_targets() {
        let bots = parse_live_bots(LIST);
        assert_eq!(
            reconcile_bot_target("bot:OldName", Some("533e678c-e80f-4048-9d42-b85d06df504c"), &bots),
            ReconcileAction::Renamed {
                new_target: "bot:OrcaBot".into(),
                bot_id: "533e678c-e80f-4048-9d42-b85d06df504c".into()
            }
        );
        assert_eq!(
            reconcile_bot_target("chat:OldName/room-7", Some("eb0d3765-95b3-4e49-a7d1-7b4a688ab65d"), &bots),
            ReconcileAction::Renamed {
                new_target: "chat:GroqBuild/room-7".into(),
                bot_id: "eb0d3765-95b3-4e49-a7d1-7b4a688ab65d".into()
            }
        );
        assert_eq!(reconcile_bot_target("bot:Gone", None, &bots), ReconcileAction::Unresolved);
        assert_eq!(reconcile_bot_target("active", None, &bots), ReconcileAction::Skip);
        assert_eq!(reconcile_bot_target("term_abc", Some("x"), &bots), ReconcileAction::Skip);
    }

    #[test]
    fn reconcile_preserves_remote_ssh_host_on_rename_and_backfill() {
        let raw = r#"{"ok":true,"result":{"bots":[
            {"id":"u-local","name":"OrcaBot"},
            {"id":"05858a12-c45f-432f-b0bd-ec5ac7cbc768","name":"DSH","server":{"name":"dev@dsh-orca:2222","on":"dev@dsh-orca:2222"}},
            {"id":"05858a12-c45f-432f-b0bd-ec5ac7cbc768","name":"DSH","server":{"name":"dsh-orca","on":"dsh-orca"}}
        ]}}"#;
        let bots = parse_live_bots(raw);
        assert_eq!(bots.len(), 3);
        assert_eq!(
            bot_id_for_name("bot:DSH@dsh-orca", &bots).as_deref(),
            Some("05858a12-c45f-432f-b0bd-ec5ac7cbc768")
        );
        assert_eq!(bot_id_for_name("bot:DSH", &bots), None);
        assert_eq!(
            reconcile_bot_target("bot:DSH@dsh-orca", None, &bots),
            ReconcileAction::Unchanged {
                backfill: Some("05858a12-c45f-432f-b0bd-ec5ac7cbc768".into())
            }
        );
        assert_eq!(
            reconcile_bot_target(
                "bot:OldDSH@dsh-orca",
                Some("05858a12-c45f-432f-b0bd-ec5ac7cbc768"),
                &bots
            ),
            ReconcileAction::Renamed {
                new_target: "bot:DSH@dsh-orca".into(),
                bot_id: "05858a12-c45f-432f-b0bd-ec5ac7cbc768".into(),
            }
        );
        assert_eq!(
            reconcile_bot_target(
                "chat:OldDSH@dev@dsh-orca:2222/room-1",
                Some("05858a12-c45f-432f-b0bd-ec5ac7cbc768"),
                &bots
            ),
            ReconcileAction::Renamed {
                new_target: "chat:DSH@dev@dsh-orca:2222/room-1".into(),
                bot_id: "05858a12-c45f-432f-b0bd-ec5ac7cbc768".into(),
            }
        );
        // 本地目标不会错配到远程同 UUID
        assert_eq!(
            reconcile_bot_target(
                "bot:OldDSH",
                Some("05858a12-c45f-432f-b0bd-ec5ac7cbc768"),
                &bots
            ),
            ReconcileAction::Unresolved
        );
    }

    #[test]
    fn toml_updates_preserve_comments_and_disabled_flag() {
        let input = r#"# top comment
[orca]
default_terminal = ""

[[wecom_accounts]]
id = "OrcaMac"
enabled = true
default_terminal = "bot:OldName"
default_bot_id = "533e678c-e80f-4048-9d42-b85d06df504c"

[[wecom_accounts]]
id = "main"
enabled = false # keep disabled
default_terminal = "bot:GroqBuild"
"#;
        let (out, changed) = apply_target_updates_str(
            input,
            &[
                TargetUpdate {
                    account_id: Some("OrcaMac".into()),
                    new_target: Some("bot:OrcaBot".into()),
                    bot_id: None,
                },
                TargetUpdate {
                    account_id: Some("main".into()),
                    new_target: None,
                    bot_id: Some(Some("eb0d3765-95b3-4e49-a7d1-7b4a688ab65d".into())),
                },
            ],
        )
        .unwrap();
        assert!(changed);
        assert!(out.contains("# top comment"));
        assert!(out.contains("enabled = false # keep disabled"));
        assert!(out.contains("default_terminal = \"bot:OrcaBot\""));
        assert!(out.contains("default_bot_id = \"eb0d3765-95b3-4e49-a7d1-7b4a688ab65d\""));
        assert!(out.find("OrcaMac").unwrap() < out.find("\"main\"").unwrap());
    }

    #[tokio::test]
    async fn sqlite_route_rename_sync_preserves_history_and_migrates_schema() {
        let dir = std::env::temp_dir().join(format!("wec23-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("bridge.db");
        {
            // 旧库：route_prefs 没有 bot_id 列
            let conn = rusqlite::Connection::open(&db).unwrap();
            conn.execute_batch(
                "CREATE TABLE route_prefs (route_key TEXT PRIMARY KEY, bot_alias TEXT NOT NULL, updated_at INTEGER NOT NULL);
                 INSERT INTO route_prefs VALUES ('wecom:dm:alice', 'bot:OldBot', 1);",
            )
            .unwrap();
        }
        let store = SessionStore::open(&db).unwrap();
        drop(store);
        let store = SessionStore::open(&db).unwrap();
        let routes = store.list_route_prefs().await.unwrap();
        assert_eq!(routes, vec![("wecom:dm:alice".to_string(), "bot:OldBot".to_string(), None)]);

        store.set_route_bot_id("wecom:dm:alice".into(), "uuid-1".into()).await.unwrap();
        store
            .get_or_create_session("wecom:dm:alice:bot:OldBot".into(), "bot:OldBot".into(), "bot:OldBot".into())
            .await
            .unwrap();
        store
            .append_message("wecom:dm:alice:bot:OldBot".into(), "user".into(), "hello".into(), None, true)
            .await
            .unwrap();

        let n = store.rename_routes_by_bot_id("uuid-1", "OldBot", "NewBot").await.unwrap();
        assert_eq!(n, 1);
        let routes = store.list_route_prefs().await.unwrap();
        assert_eq!(routes[0].1, "bot:NewBot");
        assert_eq!(routes[0].2.as_deref(), Some("uuid-1"));
        assert_eq!(
            store.message_count("wecom:dm:alice:bot:NewBot".into()).await.unwrap(),
            1,
            "改名后会话历史应随会话键迁移"
        );
        let sess = store
            .get_or_create_session("wecom:dm:alice:bot:NewBot".into(), "x".into(), "x".into())
            .await
            .unwrap();
        assert_eq!(sess.bot_id, "bot:NewBot");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reconcile_backfills_ids_and_renames_account_targets_including_disabled() {
        let dir = std::env::temp_dir().join(format!("wec23-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = dir.join("config.toml");
        std::fs::write(&cfg, r###"# keep me
[orca]
default_terminal = ""

[[wecom_accounts]]
id = "OrcaMac"
enabled = true
default_terminal = "bot:OldBot"
default_bot_id = "uuid-old"

[[wecom_accounts]]
id = "main"
enabled = false
default_terminal = "chat:GroqBuild/c9"
"###).unwrap();
        let store = SessionStore::open(dir.join("bridge.db")).unwrap();
        store.set_route_bot("wecom:dm:bob".into(), "chat:OldBot/r1".into()).await.unwrap();
        store.set_route_bot_id("wecom:dm:bob".into(), "uuid-old".into()).await.unwrap();
        let live = vec![
            LiveBot { id: "uuid-old".into(), name: "NewBot".into(), server: None },
            LiveBot { id: "uuid-g".into(), name: "GroqBuild".into(), server: None },
        ];
        let report = reconcile_with_bots(&cfg, &store, None, &live).await.unwrap();
        assert_eq!(report.renamed.len(), 1);
        assert_eq!(report.backfilled, 1);
        assert_eq!(report.routes_renamed, 1);
        let text = std::fs::read_to_string(&cfg).unwrap();
        assert!(text.contains("# keep me"));
        assert!(text.contains("default_terminal = \"bot:NewBot\""));
        assert!(text.contains("enabled = false"));
        assert!(text.contains("default_bot_id = \"uuid-g\""));
        let routes = store.list_route_prefs().await.unwrap();
        assert_eq!(routes[0].1, "chat:NewBot/r1");

        // 再次对账无变化
        let again = reconcile_with_bots(&cfg, &store, None, &live).await.unwrap();
        assert!(again.renamed.is_empty());
        assert_eq!(again.backfilled, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_bot_error_detection() {
        assert!(looks_like_missing_bot_error("Bot \"OldBot\" not found"));
        assert!(looks_like_missing_bot_error("unknown bot: OldBot"));
        assert!(looks_like_missing_bot_error(
            "There is no bot named DSH on this computer."
        ));
        assert!(!looks_like_missing_bot_error("connection timed out"));
        assert!(!looks_like_missing_bot_error("terminal not found"));
    }
}
