use crate::config::{
    is_valid_account_id, AppConfig, GroupIsolation, GroupTrigger, OrcaBackend, ResolvedAccount,
};
use crate::detect::detect_orca;
use crate::error::{BridgeError, Result};
use crate::orca::{is_valid_bot_name, OrcaClient};
use crate::router::{BridgeRouter, RuntimePrefs};
use crate::setup::{
    persist_account_prefs, persist_account_ws_creds, persist_add_account, set_private_permissions,
    RuntimePrefsPatch,
};
use crate::setup_web::render_svg_qr;
use crate::wecom::pair::{
    PairStatus, PairedBotCredentials, WeComQrPairClient, DEFAULT_PAIR_BASE_URL, DEFAULT_PAIR_SOURCE,
};
use crate::wecom::ws_bot::WsBotSender;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json};
use axum::routing::{get, post};
use axum::Router;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};
use uuid::Uuid;

/// 单个企微账号的管理 API 句柄（确保管理面板热更新与状态查询严格按账号隔离）
#[derive(Clone)]
pub struct AdminAccountEntry {
    pub id: String,
    pub is_legacy: bool,
    pub cfg: ResolvedAccount,
    pub orca: OrcaClient,
    pub ws_sender: Option<WsBotSender>,
    pub pending_ws_bot_id: Arc<RwLock<Option<String>>>,
}

/// 一次热加载的执行结果（回传给 `/api/reload` 调用方，便于面板判断是否真的生效）
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ReloadOutcome {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub changed: Vec<String>,
    /// 构建失败、已保留旧运行状态的账号
    pub skipped: Vec<String>,
    /// 配置未变化、跳过重建的账号数
    pub unchanged: usize,
    /// 需要重启进程才能完全生效的变更（如 callback 账号的增删与路由调整）
    pub restart_required: Vec<String>,
    /// 整体失败原因（非空表示本次热加载未做任何改动）
    pub error: Option<String>,
}

/// 热加载请求：`Some(tx)` 表示调用方希望拿到结果，`None` 表示 fire-and-forget
pub type ReloadRequest = Option<oneshot::Sender<ReloadOutcome>>;

impl ReloadOutcome {
    /// 本次热加载是否已成功应用（整体失败时不做任何改动）
    pub fn applied(&self) -> bool {
        self.error.is_none()
    }

    /// 面向面板用户的一句话结果说明
    pub fn summary(&self) -> String {
        if let Some(ref e) = self.error {
            return format!("热加载未生效，运行状态保持不变：{e}");
        }
        let mut parts = Vec::new();
        if !self.added.is_empty() {
            parts.push(format!("新增 {}", self.added.join("、")));
        }
        if !self.removed.is_empty() {
            parts.push(format!("移除 {}", self.removed.join("、")));
        }
        if !self.changed.is_empty() {
            parts.push(format!("重建 {}", self.changed.join("、")));
        }
        if !self.skipped.is_empty() {
            parts.push(format!(
                "构建失败已保留旧状态 {}",
                self.skipped.join("、")
            ));
        }
        if parts.is_empty() {
            parts.push(format!("无账号变更（{} 个账号配置未变化）", self.unchanged));
        }
        let mut s = format!("热加载已完成：{}", parts.join("；"));
        if !self.restart_required.is_empty() {
            s.push_str(&format!(
                "；注意以下变更需重启进程才能完全生效：{}",
                self.restart_required.join("、")
            ));
        }
        s
    }
}

/// 触发热加载的几种结果
enum ReloadTriggerResult {
    Completed(ReloadOutcome),
    /// 已有热加载在排队/执行，本次请求被合并
    Queued,
    /// 通道已关闭（桥接服务正在退出）
    Closed,
    /// 已入队但等待结果超时，后台仍在执行
    Timeout,
}

/// 尝试投递热加载请求；当通道已满时置位 `reload_pending`，确保消费端本轮结束后再补跑一次，不丢配置变更。
pub fn try_enqueue_reload(
    reload_tx: &mpsc::Sender<ReloadRequest>,
    reload_pending: &AtomicBool,
    req: ReloadRequest,
) -> std::result::Result<(), mpsc::error::TrySendError<ReloadRequest>> {
    match reload_tx.try_send(req) {
        Ok(()) => Ok(()),
        Err(err @ mpsc::error::TrySendError::Full(_)) => {
            reload_pending.store(true, Ordering::Release);
            Err(err)
        }
        Err(err) => Err(err),
    }
}

/// 触发一次账号级热加载并等待结果。通道满时置位 `reload_pending` 合并请求，避免丢失变更也避免无限排队。
async fn trigger_reload(state: &AdminState, wait: Duration) -> ReloadTriggerResult {
    let (tx, rx) = oneshot::channel();
    match try_enqueue_reload(&state.reload_tx, &state.reload_pending, Some(tx)) {
        Ok(()) => match tokio::time::timeout(wait, rx).await {
            Ok(Ok(outcome)) => ReloadTriggerResult::Completed(outcome),
            Ok(Err(_)) => ReloadTriggerResult::Closed,
            Err(_) => ReloadTriggerResult::Timeout,
        },
        Err(mpsc::error::TrySendError::Full(_)) => ReloadTriggerResult::Queued,
        Err(mpsc::error::TrySendError::Closed(_)) => ReloadTriggerResult::Closed,
    }
}

/// 旧版面板不传账号时的兼容槽位
pub const PAIR_KEY_DEFAULT: &str = "default";
/// 新增账号扫码暂存凭证的槽位
pub const PAIR_KEY_NEW: &str = "__new__";

/// 按账号/key 隔离的扫码配对凭证暂存，避免多账号并发扫码互相覆盖串号。
/// 同时记录 scode -> key，使只带 scode 的 pair/status 也能把结果写回发起扫码的那个 key。
#[derive(Default)]
pub struct PairedCredsStore {
    by_key: std::collections::HashMap<String, PairedBotCredentials>,
    scode_owner: std::collections::HashMap<String, String>,
}

/// 归一化配对 key：优先 account_id / pair_key，均未提供时回退 fallback。
pub fn normalize_pair_key(account_id: Option<&str>, pair_key: Option<&str>, fallback: &str) -> String {
    account_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| pair_key.map(str::trim).filter(|s| !s.is_empty()))
        .unwrap_or(fallback)
        .to_string()
}

impl PairedCredsStore {
    /// 开始一次扫码：只清空该 key 自己的旧凭证，并登记 scode 归属。
    pub fn begin(&mut self, key: &str, scode: &str) {
        self.by_key.remove(key);
        self.scode_owner.retain(|_, owner| owner != key);
        self.scode_owner.insert(scode.to_string(), key.to_string());
        // 防止长期运行时无限增长：仅淘汰部分非当前 scode 条目，避免清掉其他并发扫码会话
        if self.scode_owner.len() > 256 {
            let to_remove: Vec<String> = self
                .scode_owner
                .keys()
                .filter(|s| s.as_str() != scode)
                .take(128)
                .cloned()
                .collect();
            for s in to_remove {
                self.scode_owner.remove(&s);
            }
        }
    }

    /// 扫码成功：写入该 scode 所属 key；未知 scode 时写入显式 key 或兼容槽位 default。
    pub fn store_success(&mut self, scode: &str, explicit_key: Option<&str>, creds: PairedBotCredentials) -> bool {
        let owner = self.scode_owner.get(scode).cloned();
        // New accounts require a current, server-generated scan. Never restore
        // credentials from an expired, superseded or already-consumed scan.
        if explicit_key == Some(PAIR_KEY_NEW) && owner.as_deref() != Some(PAIR_KEY_NEW) {
            return false;
        }
        let key = owner.unwrap_or_else(|| normalize_pair_key(explicit_key, None, PAIR_KEY_DEFAULT));
        self.by_key.insert(key, creds);
        true
    }

    /// 取某个明确指定的 key（account_id 或 __new__）自己的凭证。
    /// 该 key 没有凭证时不会回退读取兼容槽位 default，避免旧版面板残留的凭证串绑到错误账号。
    /// 返回 (凭证, 实际命中的 key)。
    pub fn take_for(&self, key: &str) -> Option<(PairedBotCredentials, String)> {
        self.by_key.get(key).map(|c| (c.clone(), key.to_string()))
    }

    /// 旧版面板兼容：请求本身没有传 account_id / pair_key 时使用。
    /// 先看目标账号自己的槽位，没有时才回退兼容槽位 default（旧版面板发起的扫码写在这里）。
    /// 返回 (凭证, 实际命中的 key)。
    pub fn take_for_legacy(&self, key: &str) -> Option<(PairedBotCredentials, String)> {
        if let Some(hit) = self.take_for(key) {
            return Some(hit);
        }
        if key != PAIR_KEY_DEFAULT {
            if let Some(c) = self.by_key.get(PAIR_KEY_DEFAULT) {
                return Some((c.clone(), PAIR_KEY_DEFAULT.to_string()));
            }
        }
        None
    }

    /// 写入成功后清除命中的槽位（仅当内容仍是本次使用的凭证）。
    pub fn clear_if_same(&mut self, key: &str, creds: &PairedBotCredentials) {
        let same = self
            .by_key
            .get(key)
            .map(|c| c.bot_id.trim() == creds.bot_id.trim() && c.secret.trim() == creds.secret.trim())
            .unwrap_or(false);
        if same {
            self.by_key.remove(key);
            if key == PAIR_KEY_NEW {
                self.scode_owner.retain(|_, owner| owner != key);
            }
        }
    }
}

#[derive(Clone)]
struct AdminState {
    cfg: Arc<AppConfig>,
    cfg_path: PathBuf,
    token: String,
    router: BridgeRouter,
    /// 按 config.toml 中的账号顺序保存，保证「不传 account 时取第一个」与面板列表顺序稳定
    accounts: Arc<RwLock<Vec<AdminAccountEntry>>>,
    reload_tx: mpsc::Sender<ReloadRequest>,
    reload_pending: Arc<AtomicBool>,
    pair_client: WeComQrPairClient,
    paired_creds: Arc<Mutex<PairedCredsStore>>,
    /// 按 account_id 保存待生效的新扫码 bot_id，独立于账号句柄避免热加载重建或失败时丢失。
    pending_ws_bot_ids: Arc<RwLock<std::collections::HashMap<String, String>>>,
    started_at: Instant,
    shutdown_request_tx: Option<watch::Sender<bool>>,
}

/// 启动常驻本机管理 API（仅监听 127.0.0.1，用于 Orca 插件面板读取状态、多账号管理、扫码绑定与热更新路由）
pub async fn run_admin_server(
    cfg: Arc<AppConfig>,
    cfg_path: PathBuf,
    router: BridgeRouter,
    accounts: Arc<RwLock<Vec<AdminAccountEntry>>>,
    reload_tx: mpsc::Sender<ReloadRequest>,
    reload_pending: Arc<AtomicBool>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    run_admin_server_with_control(
        cfg,
        cfg_path,
        router,
        accounts,
        reload_tx,
        reload_pending,
        shutdown,
        None,
    )
    .await
}

/// 启动常驻本机管理 API，并可选接收来自受信任管理接口（`POST /api/shutdown`）的优雅退出信号。
#[allow(clippy::too_many_arguments)]
pub async fn run_admin_server_with_control(
    cfg: Arc<AppConfig>,
    cfg_path: PathBuf,
    router: BridgeRouter,
    accounts: Arc<RwLock<Vec<AdminAccountEntry>>>,
    reload_tx: mpsc::Sender<ReloadRequest>,
    reload_pending: Arc<AtomicBool>,
    mut shutdown: watch::Receiver<bool>,
    shutdown_request_tx: Option<watch::Sender<bool>>,
) -> Result<()> {
    let token = if !cfg.admin.token.trim().is_empty() {
        cfg.admin.token.trim().to_string()
    } else {
        Uuid::new_v4().to_string()
    };

    let listener = TcpListener::bind(&cfg.admin.listen_addr).await?;
    let local_addr = listener.local_addr()?;
    if !local_addr.ip().is_loopback() {
        return Err(BridgeError::Config(format!(
            "安全限制：本机管理 API 仅允许绑定回环地址（127.0.0.1 / ::1），当前配置为 {local_addr}"
        )));
    }
    let base_url = format!("http://{local_addr}");
    let discovery_path = cfg.admin.discovery_file.clone();

    if let Err(e) = write_discovery_file(&discovery_path, &base_url, &token, &cfg_path) {
        tracing::warn!(
            path = %discovery_path.display(),
            error = %e,
            "写入本机管理接口发现文件失败（Orca 插件将无法自动发现地址与令牌）"
        );
    }
    // Orca 会把插件复制到自己的数据目录并以 bun-aot 运行时启动 Worker，
    // 因此相对路径与基于 __dirname/import.meta.url 的推导都不可靠；
    // 同时写一份到用户主目录，供插件的固定候选路径发现。
    let home_discovery_path = home_discovery_file();
    if let Some(ref home_path) = home_discovery_path {
        if let Err(e) = write_discovery_file(home_path, &base_url, &token, &cfg_path) {
            tracing::warn!(
                path = %home_path.display(),
                error = %e,
                "写入用户目录管理接口发现文件失败"
            );
        }
    }

    let account_count = accounts.read().await.len();
    tracing::info!(
        addr = %base_url,
        discovery = %discovery_path.display(),
        account_count = account_count,
        "本机管理 API 已启动（仅限回环访问，供 Orca 插件面板使用）"
    );

    let http = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let pair_base = if cfg.wecom_ws.pair_base_url.trim().is_empty() {
        DEFAULT_PAIR_BASE_URL
    } else {
        cfg.wecom_ws.pair_base_url.as_str()
    };
    let pair_source = if cfg.wecom_ws.pair_source.trim().is_empty() {
        DEFAULT_PAIR_SOURCE
    } else {
        cfg.wecom_ws.pair_source.as_str()
    };
    let pair_client = WeComQrPairClient::new(http, pair_base, pair_source);

    let state = AdminState {
        cfg,
        cfg_path,
        token: token.clone(),
        router,
        accounts,
        reload_tx,
        reload_pending,
        pair_client,
        paired_creds: Arc::new(Mutex::new(PairedCredsStore::default())),
        pending_ws_bot_ids: Arc::new(RwLock::new(std::collections::HashMap::new())),
        started_at: Instant::now(),
        shutdown_request_tx,
    };

    let app = Router::new()
        .route("/api/status", get(api_status))
        .route("/api/targets", get(api_targets))
        .route("/api/doctor", get(api_doctor))
        .route("/api/metrics", get(api_metrics))
        .route("/api/sessions", get(api_sessions))
        .route("/api/stats", get(api_stats))
        .route("/api/tasks", get(api_tasks))
        .route("/api/tasks/cancel-waiting", post(api_cancel_waiting))
        .route("/api/shutdown", post(api_shutdown))
        .route("/api/settings", post(api_settings))
        .route("/api/file-policy", get(api_file_policy).post(api_save_file_policy))
        .route("/api/directories", post(api_directories))
        .route("/api/accounts", post(api_add_account))
        .route("/api/accounts/enabled", post(api_set_account_enabled))
        .route("/api/reload", post(api_reload))
        .route("/api/orchestration/setup", post(api_orchestration_setup))
        .route("/api/orchestration/create-bot", post(api_orchestration_create_bot))
        .route("/api/pair/start", post(api_pair_start))
        .route("/api/pair/status", get(api_pair_status))
        .route("/api/pair/apply", post(api_pair_apply))
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(state);

    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("本机管理 API 异常退出: {e}")));

    remove_discovery_file_if_owned(&discovery_path, &token);
    if let Some(ref home_path) = home_discovery_path {
        remove_discovery_file_if_owned(home_path, &token);
    }
    result
}

fn home_discovery_file() -> Option<PathBuf> {
    let home = if cfg!(windows) {
        std::env::var_os("USERPROFILE")
    } else {
        std::env::var_os("HOME")
    }?;
    Some(
        PathBuf::from(home)
            .join(".wecom-orca-bridge")
            .join("admin.json"),
    )
}

fn write_discovery_file(path: &Path, url: &str, token: &str, cfg_path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let payload = json!({
        "url": url,
        "token": token,
        "config_path": cfg_path.display().to_string(),
        "pid": std::process::id(),
        "version": env!("CARGO_PKG_VERSION"),
        "git_sha": env!("BUILD_GIT_SHA"),
            "provenance": crate::provenance::build_provenance(),
    });
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("admin.json");
    let tmp = path.with_file_name(format!(".{file_name}.{}.tmp", Uuid::new_v4()));
    fs::write(&tmp, serde_json::to_string_pretty(&payload)?)?;
    set_private_permissions(&tmp);
    fs::rename(&tmp, path)?;
    set_private_permissions(path);
    Ok(())
}

fn remove_discovery_file_if_owned(path: &Path, expected_token: &str) {
    let Ok(raw) = fs::read_to_string(path) else {
        return;
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return;
    };
    let file_token = val.get("token").and_then(|v| v.as_str()).unwrap_or("");
    if ct_eq(file_token, expected_token) {
        let _ = fs::remove_file(path);
    }
}

fn ct_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    let mut diff = ab.len() ^ bb.len();
    for (x, y) in ab.iter().zip(bb.iter()) {
        diff |= (*x ^ *y) as usize;
    }
    diff == 0
}

fn verify_admin_token(headers: &HeaderMap, expected: &str) -> bool {
    if let Some(v) = headers.get("x-admin-token").and_then(|v| v.to_str().ok()) {
        return ct_eq(v, expected);
    }
    if let Some(v) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        if let Some(bearer) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
            return ct_eq(bearer.trim(), expected);
        }
    }
    false
}

fn unauthorized() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "ok": false, "error": "invalid admin token" })),
    )
}


/// 配置文件中声明的账号（含已停用账号），用于面板列出停用账号。
#[derive(Debug, Clone)]
struct ConfiguredAccountBrief {
    id: String,
    enabled: bool,
    is_legacy: bool,
    bot_name: String,
    default_terminal: String,
    ws_bot_id: String,
}

fn tbl_str(t: Option<&toml::value::Table>, key: &str) -> String {
    t.and_then(|t| t.get(key))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string()
}

fn tbl_bool(t: Option<&toml::value::Table>, key: &str, default: bool) -> bool {
    t.and_then(|t| t.get(key))
        .and_then(|v| v.as_bool())
        .unwrap_or(default)
}

/// 读取 config.toml 中声明的全部账号（不过滤 enabled）。读取或解析失败时返回空列表。
fn read_configured_accounts(cfg_path: &Path) -> Vec<ConfiguredAccountBrief> {
    let Ok(raw) = fs::read_to_string(cfg_path) else {
        return Vec::new();
    };
    let Ok(val) = toml::from_str::<toml::Value>(&raw) else {
        return Vec::new();
    };
    let root = val.as_table();
    let top_bot_name = tbl_str(root, "bot_name");
    let orca = root.and_then(|r| r.get("orca")).and_then(|v| v.as_table());
    let top_terminal = tbl_str(orca, "default_terminal");
    let mode = {
        let m = tbl_str(root, "mode");
        if m.is_empty() { "ws_bot".to_string() } else { m }
    };
    let mode_ws = mode == "ws_bot" || mode == "dual";
    let mode_cb = mode == "callback" || mode == "dual";

    let accounts = root
        .and_then(|r| r.get("wecom_accounts"))
        .and_then(|v| v.as_array())
        .filter(|a| !a.is_empty());
    if let Some(arr) = accounts {
        return arr
            .iter()
            .filter_map(|item| {
                let t = item.as_table()?;
                let id = tbl_str(Some(t), "id");
                if id.is_empty() {
                    return None;
                }
                let ws = t.get("ws").and_then(|v| v.as_table());
                let cb = t.get("callback").and_then(|v| v.as_table());
                let flag = tbl_bool(Some(t), "enabled", true);
                let channel = (mode_ws && tbl_bool(ws, "enabled", false))
                    || (mode_cb && tbl_bool(cb, "enabled", false));
                let bot_name = {
                    let b = tbl_str(Some(t), "bot_name");
                    if b.is_empty() { top_bot_name.clone() } else { b }
                };
                let dt = {
                    let d = tbl_str(Some(t), "default_terminal");
                    if d.is_empty() { top_terminal.clone() } else { d }
                };
                Some(ConfiguredAccountBrief {
                    id,
                    enabled: flag && channel,
                    is_legacy: false,
                    bot_name,
                    default_terminal: dt,
                    ws_bot_id: tbl_str(ws, "bot_id"),
                })
            })
            .collect();
    }
    let ws = root.and_then(|r| r.get("wecom_ws")).and_then(|v| v.as_table());
    let cb = root
        .and_then(|r| r.get("wecom_callback"))
        .and_then(|v| v.as_table());
    let enabled = (mode_ws && tbl_bool(ws, "enabled", false)) || (mode_cb && tbl_bool(cb, "enabled", false));
    vec![ConfiguredAccountBrief {
        id: "default".to_string(),
        enabled,
        is_legacy: true,
        bot_name: top_bot_name,
        default_terminal: top_terminal,
        ws_bot_id: tbl_str(ws, "bot_id"),
    }]
}

fn disabled_account_summary(b: &ConfiguredAccountBrief) -> Value {
    json!({
        "id": b.id,
        "enabled": false,
        "is_legacy": b.is_legacy,
        "ws_active": false,
        "ws_connected": false,
        "reconnect_count": 0,
        "last_disconnect_reason": null,
        "last_disconnect_at": null,
        "kicked_by_other_client": false,
        "ws_bot_id": b.ws_bot_id,
        "pending_ws_bot_id": null,
        "callback_active": false,
        "bot_name": b.bot_name,
        "default_terminal": b.default_terminal,
        "orchestration_from": "",
        "mailbox_title": "",
    })
}

/// 按配置顺序合并运行中账号与配置里已停用（或不在运行表中）的账号。
fn merge_account_summaries(
    configured: &[ConfiguredAccountBrief],
    runtime: Vec<(String, Value)>,
) -> Vec<Value> {
    let mut runtime_map: std::collections::HashMap<String, Value> = runtime.into_iter().collect();
    let mut out = Vec::new();
    for c in configured {
        if let Some(v) = runtime_map.remove(&c.id) {
            out.push(v);
        } else {
            let mut v = disabled_account_summary(c);
            // 配置为启用但暂未运行（例如构建失败被跳过）时不误标为已停用
            v["enabled"] = json!(c.enabled);
            out.push(v);
        }
    }
    // 运行中但不在配置列表里的账号（理论上不会出现）兜底追加
    for (_, v) in runtime_map {
        out.push(v);
    }
    out
}

/// 从账号表中选择目标账号（返回克隆值，避免借用跨锁存活）
/// 不传 account 时取配置顺序的第一个账号，与启动时的默认账号保持一致。
async fn select_account(
    accounts: &Arc<RwLock<Vec<AdminAccountEntry>>>,
    requested: Option<&str>,
) -> std::result::Result<AdminAccountEntry, (StatusCode, Json<serde_json::Value>)> {
    let wanted = requested.map(str::trim).filter(|s| !s.is_empty());
    let guard = accounts.read().await;
    let found = match wanted {
        Some(id) => guard.iter().find(|a| a.id == id).cloned(),
        None => guard.first().cloned(),
    };
    found.ok_or_else(|| {
        let id = wanted.unwrap_or("");
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("未找到企微账号: {id}") })),
        )
    })
}

fn trigger_str(t: GroupTrigger) -> &'static str {
    match t {
        GroupTrigger::MentionOnly => "mention_only",
        GroupTrigger::Always => "always",
    }
}

fn isolation_str(i: GroupIsolation) -> &'static str {
    match i {
        GroupIsolation::PerUser => "per_user",
        GroupIsolation::SharedRoom => "shared_room",
    }
}

fn backend_str(b: OrcaBackend) -> &'static str {
    match b {
        OrcaBackend::CliTerminal => "cli_terminal",
        OrcaBackend::CliOrchestration => "cli_orchestration",
        OrcaBackend::Http => "http",
    }
}

#[derive(Debug, Default, Deserialize)]
struct StatusQuery {
    account: Option<String>,
}

#[derive(Deserialize)]
struct TaskQuery {
    account: Option<String>,
    id: Option<i64>,
    page: Option<u32>,
    status: Option<String>,
}

#[derive(Deserialize)]
struct CancelWaiting {
    account: String,
    id: i64,
}

async fn api_cancel_waiting(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(req): Json<CancelWaiting>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers,&state.token) { return unauthorized(); }
    if req.account.trim().is_empty() || req.id <= 0 {
        return (StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error":"Invalid task"})));
    }
    match state.router.store_ref().admin_cancel_waiter(req.id, req.account).await {
        Ok(true) => (StatusCode::OK,Json(json!({"ok":true}))),
        Ok(false) => (StatusCode::CONFLICT,Json(json!({"ok":false,"error":"Task no longer waiting"}))),
        Err(e) => {
            tracing::warn!(error=%e,"取消等待任务失败");
            (StatusCode::INTERNAL_SERVER_ERROR,Json(json!({"ok":false,"error":"Storage error"})))
        }
    }
}

async fn api_tasks(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Query(q): Query<TaskQuery>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers,&state.token) {return unauthorized();}
    let acct = match select_account(&state.accounts,q.account.as_deref().filter(|a| !a.is_empty())).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let page = q.page.unwrap_or(1).max(1);
    match state.router.store_ref().task_rows(&acct.id,None,q.id,page,q.status.filter(|s|!s.is_empty())).await {
        Ok(mut rows) => {
            // Only an explicit detail query may read the exact running Orca session;
            // ordinary paginated refresh never starts one CLI per task.
            if let Some(id)=q.id {
                if let Some(row)=rows.iter_mut().find(|row| row["id"].as_i64()==Some(id) && row["status"]=="running") {
                    let progress=state.router.task_agent_progress(&acct.id,None,id).await
                        .unwrap_or_else(|_| crate::orca::AgentProgress::unavailable("unavailable"));
                    row["progress"]=json!(progress);
                }
            }
            (StatusCode::OK,Json(json!({"ok":true,"account":acct.id,"page":page,"tasks":rows})))
        },
        Err(e) => {
            tracing::warn!(error=%e,"读取任务中心失败");
            (StatusCode::INTERNAL_SERVER_ERROR,Json(json!({"ok":false,"error":"任务记录暂不可用"})))
        }
    }
}

async fn api_status(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Query(q): Query<StatusQuery>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    // 面板刷新时顺带按 UUID 对账（TTL 节流），改名后打开面板即可看到新名称并自动落盘
    crate::bot_sync::reconcile_bot_names(
        &state.cfg_path,
        &state.cfg.orca.cli_bin,
        &state.router.store_ref(),
        Some(&state.router),
        false,
    )
    .await;
    let accounts_snapshot: Vec<AdminAccountEntry> = state.accounts.read().await.clone();
    let account_summaries: Vec<Value>;
    let mut runtime_summaries: Vec<(String, Value)> = Vec::with_capacity(accounts_snapshot.len());

    for acct in accounts_snapshot.iter() {
        let prefs = state
            .router
            .account_runtime_prefs(&acct.id)
            .await
            .unwrap_or(RuntimePrefs {
                bot_name: acct.cfg.bot_name.clone(),
                group_trigger: acct.cfg.group_trigger,
                group_isolation: acct.cfg.group_isolation,
                backend: acct.cfg.backend,
                default_terminal: acct.cfg.default_terminal.clone(),
                allowed_users: acct.cfg.allowed_users.clone(),
                allowed_chats: acct.cfg.allowed_chats.clone(),
                deny_users: acct.cfg.deny_users.clone(),
                deny_chats: acct.cfg.deny_chats.clone(),
            });
        let (ws_connected, ws_health) = match &acct.ws_sender {
            Some(ws) => (ws.is_connected().await, ws.health_snapshot()),
            None => (false, crate::wecom::ws_bot::WsHealth::default()),
        };
        let ws_bot_id = acct
            .cfg
            .ws
            .as_ref()
            .map(|w| w.bot_id.clone())
            .unwrap_or_default();
        let pending_ws_bot_id = {
            let mut map = state.pending_ws_bot_ids.write().await;
            match map.get(&acct.id).cloned() {
                Some(pending) if !ws_bot_id.is_empty() && ws_bot_id == pending => {
                    map.remove(&acct.id);
                    None
                }
                other => other,
            }
        };
        let pinned_from = acct.orca.current_sender_handle().await;
        let summary = json!({
            "id": acct.id,
            "is_legacy": acct.is_legacy,
            "ws_active": acct.cfg.ws_active(),
            "ws_connected": ws_connected,
            "reconnect_count": ws_health.reconnect_count,
            "last_disconnect_reason": ws_health.last_disconnect_reason,
            "last_disconnect_at": ws_health.last_disconnect_at,
            "kicked_by_other_client": ws_health.kicked_by_other_client,
            "ws_bot_id": ws_bot_id,
            "pending_ws_bot_id": pending_ws_bot_id,
            "callback_active": acct.cfg.callback_active(),
            "bot_name": prefs.bot_name,
            "group_trigger": trigger_str(prefs.group_trigger),
            "group_isolation": isolation_str(prefs.group_isolation),
            "backend": backend_str(prefs.backend),
            "default_terminal": prefs.default_terminal,
            "orchestration_from": pinned_from,
            "mailbox_title": acct.orca.mailbox_title(),
        });
        let mut summary = summary;
        summary["enabled"] = json!(true);
        runtime_summaries.push((acct.id.clone(), summary));
    }

    // 合并配置中已停用的账号，保证停用后账号不会从面板消失，可随时重新启用
    let configured = read_configured_accounts(&state.cfg_path);
    account_summaries = merge_account_summaries(&configured, runtime_summaries);

    let wanted = q.account.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let selected_summary: Option<Value> = match wanted {
        Some(id) => account_summaries
            .iter()
            .find(|a| a.get("id").and_then(|v| v.as_str()) == Some(id))
            .cloned(),
        None => {
            // 不传 account 时优先取运行中的第一个账号（与旧行为一致），全部停用时取列表第一个
            let first_active = account_summaries
                .iter()
                .find(|a| a.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true))
                .cloned();
            first_active.or_else(|| account_summaries.first().cloned())
        }
    };
    let Some(sel) = selected_summary else {
        let id = wanted.unwrap_or("");
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": format!("未找到企微账号: {id}") })),
        );
    };
    let selected_id = sel
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let task_overview = state.router.store_ref().task_overview(&selected_id).await.map_err(|e| tracing::warn!(error=%e, "读取任务记录失败")).ok();
    let isolation_warnings = compute_live_isolation_warnings(&account_summaries);
    // A 档：当前账号的热值快照，fallback 到启动配置。
    let orca_prefs = accounts_snapshot
        .iter().find(|a| a.id == selected_id)
        .map(|a| a.orca.runtime_prefs_snapshot())
        .unwrap_or_else(|| crate::orca::OrcaRuntimePrefs::from(&state.cfg.orca_for_account(&selected_id)));

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "version": env!("CARGO_PKG_VERSION"),
            "git_sha": env!("BUILD_GIT_SHA"),
            "provenance": crate::provenance::build_provenance(),
            "mode": format!("{:?}", state.cfg.mode),
            "multi_account": state.cfg.is_multi_account(),
            "selected_account": selected_id,
            "task_overview": task_overview,
            "selected_account_enabled": sel.get("enabled").cloned().unwrap_or(json!(true)),
            "ws_active": sel.get("ws_active").cloned().unwrap_or(json!(false)),
            "ws_connected": sel.get("ws_connected").cloned().unwrap_or(json!(false)),
            "reconnect_count": sel.get("reconnect_count").cloned().unwrap_or(json!(0)),
            "last_disconnect_reason": sel.get("last_disconnect_reason").cloned().unwrap_or(json!(null)),
            "last_disconnect_at": sel.get("last_disconnect_at").cloned().unwrap_or(json!(null)),
            "kicked_by_other_client": sel.get("kicked_by_other_client").cloned().unwrap_or(json!(false)),
            "ws_bot_id": sel.get("ws_bot_id").cloned().unwrap_or(json!("")),
            "pending_ws_bot_id": sel.get("pending_ws_bot_id").cloned().unwrap_or(json!(null)),
            "callback_active": sel.get("callback_active").cloned().unwrap_or(json!(false)),
            "bot_name": sel.get("bot_name").cloned().unwrap_or(json!("")),
            "group_trigger": sel.get("group_trigger").cloned().unwrap_or(json!("mention_only")),
            "group_isolation": sel.get("group_isolation").cloned().unwrap_or(json!("per_user")),
            "backend": sel.get("backend").cloned().unwrap_or(json!("cli_terminal")),
            "default_terminal": sel.get("default_terminal").cloned().unwrap_or(json!("")),
            "orchestration_from": sel.get("orchestration_from").cloned().unwrap_or(json!("")),
            "mailbox_title": sel.get("mailbox_title").cloned().unwrap_or(json!("wecom-bridge")),
            "orchestration_auto_create_mailbox": state.cfg.orca.orchestration_auto_create_mailbox,
            "cli_bin": state.cfg.orca.cli_bin,
            // A 档：账号级直投 prompt 字段（供面板「规则 / Agent」页展示与回写）。
            "orca_prefs": {
                "system_prompt": orca_prefs.system_prompt,
                "context_dir": orca_prefs.context_dir,
                "safety_mode": orca_prefs.safety_mode.as_str(),
                "reply_transport": orca_prefs.reply_transport.as_str(),
                "bridge_directives": orca_prefs.bridge_directives,
                "followups_enabled": orca_prefs.followups_enabled,
                "aggregate_turn_replies": orca_prefs.aggregate_turn_replies,
                "group_collab": orca_prefs.group_collab,
                "reply_context_messages": orca_prefs.reply_context_messages,
                "reply_context_max_chars": orca_prefs.reply_context_max_chars,
                "output_dir": orca_prefs.output_dir,
                "wait_timeout_ms": orca_prefs.wait_timeout_ms,
            },
            "accounts": account_summaries,
            "isolation_warnings": isolation_warnings,
        })),
    )
}

async fn api_targets(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    crate::bot_sync::reconcile_bot_names(
        &state.cfg_path,
        &state.cfg.orca.cli_bin,
        &state.router.store_ref(),
        Some(&state.router),
        false,
    )
    .await;
    let report = detect_orca(Some(&state.cfg.orca.cli_bin)).await;
    (StatusCode::OK, Json(json!({ "ok": true, "data": report })))
}

async fn probe_tool_available(bin: &str) -> bool {
    let args = vec!["-V".to_string()];
    crate::transport::default_cli_runner()
        .run(bin, &args, &[], Duration::from_secs(3))
        .await
        .is_ok()
}

async fn collect_account_health_metrics(state: &AdminState) -> (usize, usize, usize, usize, usize, u64) {
    let entries = state.accounts.read().await.clone();
    let configured = read_configured_accounts(&state.cfg_path);
    let enabled = entries.len();
    let total = configured.len().max(enabled);
    let mut connected = 0usize;
    let mut reconnecting = 0usize;
    let mut kicked = 0usize;
    let mut total_reconnects = 0u64;
    for acct in &entries {
        if let Some(ws) = &acct.ws_sender {
            let is_conn = ws.is_connected().await;
            let h = ws.health_snapshot();
            total_reconnects = total_reconnects.saturating_add(h.reconnect_count);
            if h.kicked_by_other_client {
                kicked += 1;
            }
            if is_conn {
                connected += 1;
            } else if acct.cfg.ws_active() {
                reconnecting += 1;
            }
        } else if acct.cfg.callback_active() {
            connected += 1;
        }
    }
    (total, enabled, connected, reconnecting, kicked, total_reconnects)
}

async fn api_metrics(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let (total, enabled, connected, reconnecting, kicked, total_reconnects) =
        collect_account_health_metrics(&state).await;
    let telemetry = crate::telemetry::global_metrics().snapshot();
    let open_runs = state.router.open_run_count().await;
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "version": env!("CARGO_PKG_VERSION"),
            "git_sha": env!("BUILD_GIT_SHA"),
            "provenance": crate::provenance::build_provenance(),
            "pid": std::process::id(),
            "uptime_secs": state.started_at.elapsed().as_secs(),
            "open_runs": open_runs,
            "accounts_total": total,
            "accounts_enabled": enabled,
            "accounts_connected": connected,
            "accounts_reconnecting": reconnecting,
            "accounts_kicked": kicked,
            "total_reconnects": total_reconnects,
            "in_flight_turns": state.router.in_flight_count(),
            "outgoing_allowlist_configured": !state.cfg.media.outgoing_allowed_dirs.is_empty(),
            "turns_total": telemetry.turns_total,
            "turns_succeeded": telemetry.turns_succeeded,
            "turns_failed": telemetry.turns_failed,
            "turns_cancelled": telemetry.turns_cancelled,
            "turn_failure_rate": telemetry.turn_failure_rate,
            "turn_latency_samples": telemetry.turn_latency_samples,
            "turn_p50_ms": telemetry.turn_p50_ms,
            "turn_p95_ms": telemetry.turn_p95_ms,
            "turn_max_ms": telemetry.turn_max_ms,
            "upload_total": telemetry.upload_total,
            "upload_succeeded": telemetry.upload_succeeded,
            "upload_inlined": telemetry.upload_inlined,
            "upload_failed": telemetry.upload_failed,
            "upload_failure_rate": telemetry.upload_failure_rate,
            "upload_latency_samples": telemetry.upload_latency_samples,
            "upload_p50_ms": telemetry.upload_p50_ms,
            "upload_p95_ms": telemetry.upload_p95_ms,
            "wecom_media_upload_total": telemetry.wecom_media_upload_total,
            "wecom_media_upload_succeeded": telemetry.wecom_media_upload_succeeded,
            "wecom_media_upload_failed": telemetry.wecom_media_upload_failed,
            "wecom_media_upload_failure_rate": telemetry.wecom_media_upload_failure_rate,
            "delivery_total": telemetry.delivery_total,
            "delivery_failed": telemetry.delivery_failed,
            "delivery_failure_rate": telemetry.delivery_failure_rate,
        })),
    )
}

/// 会话记录列表（供面板「会话记录」页展示 sessionKey ↔ Orca 会话绑定）。
async fn api_sessions(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    match state.router.store_ref().list_all_sessions().await {
        Ok(records) => {
            let items: Vec<Value> = records
                .into_iter()
                .map(|r| {
                    json!({
                        "session_key": r.session_key,
                        "orca_session_id": r.orca_session_id,
                        "bot_alias": r.bot_alias,
                        "bot_id": r.bot_id,
                        "summary": r.summary,
                        "turn_count": r.turn_count,
                        "updated_at": r.updated_at,
                    })
                })
                .collect();
            (StatusCode::OK, Json(json!({ "ok": true, "sessions": items })))
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("读取会话记录失败: {e}") })),
        ),
    }
}

async fn api_stats(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    match state.router.store_ref().stats_snapshot(7).await {
        Ok(s) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "stats": {
                    "sessions": s.sessions,
                    "total_turns": s.total_turns,
                    "turns_24h": s.turns_24h,
                    "received_total": s.received_total,
                    "processed_total": s.processed_total,
                    "daily": s.daily,
                    "routes_total": s.routes_total,
                    "routes_canceled": s.routes_canceled,
                    "delivered_replies": s.delivered_replies,
                    "recent_canceled": s.recent_canceled,
                }
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("统计聚合失败: {e}") })),
        ),
    }
}

async fn api_doctor(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let uptime_secs = state.started_at.elapsed().as_secs();
    let (total, enabled, connected, reconnecting, kicked, total_reconnects) =
        collect_account_health_metrics(&state).await;

    let mut checks: Vec<Value> = Vec::new();
    let mut worst = String::from("ok");
    let mut bump = |level: &str| {
        if level == "error" || (level == "warn" && worst == "ok") {
            worst = level.to_string();
        }
    };

    checks.push(json!({
        "id": "admin_api",
        "label": "本机管理 API",
        "status": "ok",
        "detail": format!("回环监听正常（PID {}，运行 {}s）", std::process::id(), uptime_secs),
    }));

    let cfg_exists = state.cfg_path.is_file();
    if cfg_exists {
        checks.push(json!({
            "id": "config",
            "label": "配置文件",
            "status": "ok",
            "detail": format!("已加载（共 {total} 个账号，启用 {enabled} 个）"),
        }));
    } else {
        bump("error");
        checks.push(json!({
            "id": "config",
            "label": "配置文件",
            "status": "error",
            "detail": "未找到配置文件",
            "hint": "请检查 config.toml 路径或重新运行首次配置向导",
        }));
    }

    if enabled == 0 {
        bump("warn");
        checks.push(json!({
            "id": "wecom_accounts",
            "label": "企微账号连接",
            "status": "warn",
            "detail": format!("当前没有启用的企微账号（共 {total} 个）"),
            "hint": "在面板中启用账号或扫码添加新账号",
        }));
    } else if kicked > 0 {
        bump("error");
        checks.push(json!({
            "id": "wecom_accounts",
            "label": "企微账号连接",
            "status": "error",
            "detail": format!("有 {kicked} 个账号连接被其他客户端顶替（在线 {connected}/{enabled}，累计重连 {total_reconnects}）"),
            "hint": "检查是否有多处启动了同一个企微 BotID",
        }));
    } else if reconnecting > 0 {
        bump("warn");
        checks.push(json!({
            "id": "wecom_accounts",
            "label": "企微账号连接",
            "status": "warn",
            "detail": format!("在线 {connected}/{enabled}，{reconnecting} 个正在重连（累计重连 {total_reconnects}）"),
            "hint": "检查本机网络与企微凭证有效性",
        }));
    } else {
        checks.push(json!({
            "id": "wecom_accounts",
            "label": "企微账号连接",
            "status": "ok",
            "detail": format!("在线 {connected}/{enabled}（累计重连 {total_reconnects}）"),
        }));
    }

    let mut remote_hosts: Vec<String> = Vec::new();
    match tokio::time::timeout(
        Duration::from_secs(8),
        detect_orca(Some(&state.cfg.orca.cli_bin)),
    )
    .await
    {
        Ok(report) if report.cli_found && report.daemon_running => {
            for b in &report.bots {
                if let Some(raw) = b.server.as_deref() {
                    let h = raw.trim();
                    if !h.is_empty() && !remote_hosts.iter().any(|x| x == h) {
                        remote_hosts.push(h.to_string());
                    }
                }
            }
            let has_remote_bots = !remote_hosts.is_empty();
            checks.push(json!({
                "id": "orca_cli",
                "label": "Orca 运行时",
                "status": "ok",
                "detail": format!(
                    "已连接（{} 个 Bot，{} 个终端{}）",
                    report.bots.len(),
                    report.terminals.len(),
                    if has_remote_bots {
                        format!("，含 {} 台远程 SSH 主机", remote_hosts.len())
                    } else {
                        String::new()
                    }
                ),
            }));
        }
        Ok(report) if report.cli_found => {
            bump("warn");
            checks.push(json!({
                "id": "orca_cli",
                "label": "Orca 运行时",
                "status": "warn",
                "detail": "已找到 orca CLI，但未检测到运行中的 Orca 桌面端",
                "hint": "请先启动 Orca 桌面端",
            }));
        }
        Ok(_) => {
            bump("error");
            checks.push(json!({
                "id": "orca_cli",
                "label": "Orca 运行时",
                "status": "error",
                "detail": "未找到 orca CLI",
                "hint": "确认 Orca 已安装或在 config.toml 的 [orca] 中配置 cli_bin",
            }));
        }
        Err(_) => {
            bump("warn");
            checks.push(json!({
                "id": "orca_cli",
                "label": "Orca 运行时",
                "status": "warn",
                "detail": "探测 Orca 超时（8s）",
                "hint": "Orca 响应较慢或卡住，可稍后重试自检",
            }));
        }
    }

    let storage_dir = &state.cfg.media.storage_dir;
    let probe_path = storage_dir.join(format!(".doctor-{}", Uuid::new_v4().simple()));
    let writable = match tokio::fs::create_dir_all(storage_dir).await {
        Ok(()) => match tokio::fs::write(&probe_path, b"ok").await {
            Ok(()) => {
                let _ = tokio::fs::remove_file(&probe_path).await;
                true
            }
            Err(_) => false,
        },
        Err(_) => false,
    };
    let db_ok = state.cfg.sqlite.path.is_file();
    for account in state.accounts.read().await.iter() {
        let prefs = account.orca.runtime_prefs_snapshot();
        if prefs.safety_mode == crate::config::SafetyMode::Confirm && account.cfg.callback_active() {
            bump("warn");
            checks.push(json!({"id":format!("approval-{}",account.id),"label":"确认卡通道","status":"warn",
                "detail":format!("{} 的自建应用不支持确认卡，普通任务将被拒绝",account.id),"hint":"请通过智能机器人发送需审批的任务"}));
        }
        if !prefs.output_dir.trim().is_empty() && prefs.reply_transport == crate::config::ReplyTransport::Direct {
            if crate::output_scope::configured_output_root(&prefs.output_dir).is_none() {
                bump("warn");
                checks.push(json!({"id":format!("file-{}",account.id),"label":"文件回传","status":"warn",
                    "detail":format!("{} 的输出根目录无效或不安全",account.id),"hint":"使用已存在的绝对本机目录（非符号链接或重解析点）；本机直投仅授权自动创建的专属会话子目录，远程路径另配 SSH 白名单"}));
            }
        }
    }
    if writable && db_ok {
        checks.push(json!({
            "id": "storage",
            "label": "本地存储与数据库",
            "status": "ok",
            "detail": "附件目录可写，SQLite 数据库文件存在",
        }));
    } else if !writable {
        bump("error");
        checks.push(json!({
            "id": "storage",
            "label": "本地存储与数据库",
            "status": "error",
            "detail": "附件存储目录不可写",
            "hint": "检查 media.storage_dir 磁盘空间与权限",
        }));
    } else {
        bump("warn");
        checks.push(json!({
            "id": "storage",
            "label": "本地存储与数据库",
            "status": "warn",
            "detail": "附件目录可写，但尚未找到 SQLite 文件",
            "hint": "首次运行或路径配置变更时可能出现，发送一次消息后再检",
        }));
    }

    let allowlist_count = state.cfg.media.outgoing_allowed_dirs.len();
    checks.push(json!({
        "id":"security","label":"文件回传策略","status":"ok",
        "detail": if allowlist_count > 0 {
            format!("全局附加白名单有 {allowlist_count} 个目录；账号/主机覆盖优先，敏感规则继续拦截")
        } else {
            "全局附加白名单为空：本机仅允许当前会话附件和安全专属产物目录；远程仅按显式白名单".to_string()
        },
        "hint":"在「工作目录与文件」编辑全局与覆盖规则；重启后生效。",
    }));

    let has_remote_bots = !remote_hosts.is_empty();
    let (ssh_ok, scp_ok) = tokio::join!(probe_tool_available("ssh"), probe_tool_available("scp"));
    if ssh_ok && scp_ok {
        checks.push(json!({
            "id": "ssh_scp",
            "label": "远程 SSH/SCP 工具",
            "status": "ok",
            "detail": "本机 ssh 与 scp 均可用",
        }));
    } else {
        if has_remote_bots {
            bump("warn");
        }
        checks.push(json!({
            "id": "ssh_scp",
            "label": "远程 SSH/SCP 工具",
            "status": if has_remote_bots { "warn" } else { "ok" },
            "detail": format!(
                "ssh: {}，scp: {}",
                if ssh_ok { "可用" } else { "未找到" },
                if scp_ok { "可用" } else { "未找到" }
            ),
            "hint": if has_remote_bots {
                Some("检测到远程 SSH Bot，请安装 OpenSSH 客户端以支持附件同步与文件回传")
            } else {
                None
            },
        }));
    }

    if ssh_ok && !remote_hosts.is_empty() {
        const MAX_REMOTE_PROBES: usize = 5;
        let targets: Vec<String> = remote_hosts.iter().take(MAX_REMOTE_PROBES).cloned().collect();
        let probe_results =
            futures_util::future::join_all(targets.iter().map(|h| crate::media::probe_remote_host(h)))
                .await;
        for res in probe_results {
            bump(&res.status);
            let mut item = json!({
                "id": format!("remote_ssh:{}", res.host),
                "label": if res.is_ipv6 {
                    format!("远端主机 {}（IPv6）", res.host)
                } else {
                    format!("远端主机 {}", res.host)
                },
                "status": res.status,
                "detail": res.detail,
            });
            if let Some(hint) = res.hint {
                item["hint"] = json!(hint);
            }
            checks.push(item);
        }
        if remote_hosts.len() > MAX_REMOTE_PROBES {
            checks.push(json!({
                "id": "remote_ssh_truncated",
                "label": "其余远端主机",
                "status": "ok",
                "detail": format!("共 {} 台远程主机，已抽检前 {MAX_REMOTE_PROBES} 台", remote_hosts.len()),
            }));
        }
    }

    let telemetry = crate::telemetry::global_metrics().snapshot();
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "overall": worst,
            "version": env!("CARGO_PKG_VERSION"),
            "git_sha": env!("BUILD_GIT_SHA"),
            "provenance": crate::provenance::build_provenance(),
            "pid": std::process::id(),
            "uptime_secs": uptime_secs,
            "in_flight_turns": state.router.in_flight_count(),
            "telemetry": telemetry,
            "checks": checks,
        })),
    )
}

async fn api_shutdown(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let Some(ref tx) = state.shutdown_request_tx else {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Json(json!({
                "ok": false,
                "error": "当前运行模式未挂载管理关闭通道",
            })),
        );
    };
    let _ = tx.send(true);
    tracing::info!("收到管理 API 优雅关闭请求（POST /api/shutdown）");
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "message": "已发起优雅关闭，正在排空在途回复并清理 admin.json...",
        })),
    )
}

#[derive(Debug, Deserialize)]
struct SettingsPayload {
    account_id: Option<String>,
    default_terminal: Option<String>,
    backend: Option<String>,
    group_trigger: Option<String>,
    group_isolation: Option<String>,
    bot_name: Option<String>,
    orchestration_from: Option<String>,
    /// 可选：目标 Orca Bot 的稳定 UUID（面板可不传，未传时按名称解析）
    #[serde(default, alias = "orca_bot_id")]
    orca_bot_uuid: Option<String>,
    /// —— 以下为账号级直投 prompt 字段（A 档，可空表示不修改）——
    system_prompt: Option<String>,
    context_dir: Option<String>,
    safety_mode: Option<String>,
    reply_transport: Option<String>,
    bridge_directives: Option<bool>,
    followups_enabled: Option<bool>,
    aggregate_turn_replies: Option<bool>,
    group_collab: Option<bool>,
    reply_context_messages: Option<usize>,
    reply_context_max_chars: Option<usize>,
    output_dir: Option<String>,
    wait_timeout_ms: Option<u64>,
}

static SAVE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Admin-only directory operation, scoped to the selected account’s running route.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectoryRequest {
    account_id: String,
    op: String,
    #[serde(default)]
    path: String,
    expected_target: Option<String>,
    expected_location: Option<String>,
    expected_host: Option<String>,
}

async fn api_directories(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(req): Json<DirectoryRequest>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) { return unauthorized(); }
    let bad = |message: &str| (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":message})));
    if req.account_id.trim().is_empty() || !matches!(req.op.as_str(),"discover"|"browse"|"inspect"|"prepare") {
        return bad("请选择启用账号和有效目录操作");
    }
    let acct = match select_account(&state.accounts,Some(&req.account_id)).await {
        Ok(a) => a, Err(resp) => return resp,
    };
    let Some(rt) = state.router.account_runtime_prefs(&acct.id).await else {
        return bad("账号未运行");
    };
    let prefs = acct.orca.runtime_prefs_snapshot();
    let mut report=crate::detect::OrcaDetection::default();
    if rt.default_terminal.starts_with("bot:") || rt.default_terminal.starts_with("chat:") {
        if let Ok(Ok(raw))=tokio::time::timeout(Duration::from_secs(5),acct.orca.list_bots_raw()).await {
            report.bots=crate::detect::parse_bot_list(&raw);
        }
    } else if rt.backend==crate::config::OrcaBackend::CliTerminal {
        if let Ok(Ok(raw))=tokio::time::timeout(Duration::from_secs(5),acct.orca.list_worktrees_raw()).await {
            report.terminals=crate::detect::parse_worktree_terminals(&raw);
        }
    }
    let mut route = crate::directory_center::route_view(&rt.default_terminal,rt.backend,&report);
    if req.op=="discover" {
        acct.orca.discover_directory_workspace(&mut route).await;
    }
    if req.op != "discover" && (req.expected_target.as_deref() != Some(route.target.as_str())
        || req.expected_location.as_deref() != Some(route.location)
        || req.expected_host != route.host) {
        return bad("当前账号的目标或远程主机已变化，请重新检测");
    }
    if state.router.account_runtime_prefs(&acct.id).await
        .is_none_or(|now| now.default_terminal != rt.default_terminal || now.backend != rt.backend) {
        return bad("路由已变化，请重新检测");
    }
    let local_roots = state.cfg.dispatch.account_dirs.get(&acct.id).unwrap_or(&state.cfg.media.outgoing_allowed_dirs).clone();
    let remote_roots = route.host.as_ref().map(|h|state.cfg.dispatch.host_dirs.get(h)
        .unwrap_or(&state.cfg.media.remote_outgoing_allowed_dirs).clone()).unwrap_or_default();
    let direct = route.location == "local" && prefs.reply_transport == crate::config::ReplyTransport::Direct
        && prefs.bridge_directives && rt.backend == crate::config::OrcaBackend::CliOrchestration
        && (route.target.starts_with("bot:") || route.target.starts_with("chat:"));
    let mut recommendation: Option<String> = None;
    let mut recommendation_create = false;
    let mut ssh_home: Option<String> = None;
    if matches!(req.op.as_str(),"discover"|"prepare") {
        if route.location == "local" {
            if direct && crate::output_scope::configured_output_root(&prefs.output_dir).is_some() {
                recommendation = Some(prefs.output_dir.clone());
            } else if let Some(parent) = state.cfg_path.parent().and_then(|p|p.canonicalize().ok())
                .filter(|p|crate::orca::safe_scoped_output_directory(p)) {
                recommendation = Some(parent.join("wecom-outputs").to_string_lossy().into_owned());
                recommendation_create = true;
            }
        } else if route.location=="remote" {
            let Some(host)=route.host.as_deref() else{return bad("远程主机未知");};
            ssh_home = crate::directory_center::remote_home(host,crate::transport::default_remote_transport()).await;
            recommendation = ssh_home.as_ref().map(|p|format!("{p}/wecom-outputs"));
            recommendation_create = recommendation.is_some();
        }
    }
    let mut check = None;
    if req.op != "discover" {
        if !matches!(route.location,"local"|"remote") { return bad("执行位置或 SSH 文件通道未确认；请绑定明确的本机或 SSH 目标"); }
        if req.op=="prepare" && (!recommendation_create || recommendation.as_deref()!=Some(req.path.as_str())) {
            return bad("只能创建当前检测得到的专属推荐目录；请重新检测");
        }
        let path=req.path.trim().to_string();
        if path.is_empty() { return bad("请输入明确的绝对目录"); }
        let inspected = if route.location=="local" {
            let prepare=req.op=="prepare";
            let browse=req.op=="browse";
            let write_test=req.op=="inspect";
            match tokio::task::spawn_blocking(move || if prepare {
                crate::directory_center::prepare_local(std::path::Path::new(&path))
            } else { crate::directory_center::inspect_local(&path,browse,write_test) }).await {
                Ok(v)=>v, Err(_)=>return bad("本地目录检测失败"),
            }
        } else if let Some(host)=route.host.as_deref() {
            crate::directory_center::inspect_remote(host,&path,req.op=="browse",req.op=="prepare",
                crate::transport::default_remote_transport()).await
        } else { return bad("远程主机未知"); };
        check=Some(inspected);
    }
    // Only report an effective configured policy boundary, not that an arbitrary
    // file could be sent: actual delivery still runs all file checks.
    let authorization = check.as_ref().map(|c| {
        if !c.safe {return "invalid";}
        if route.location=="local" {
            let Some(canon)=c.canonical_path.as_deref().map(PathBuf::from) else{return "unknown";};
            if local_roots.iter().any(|r|PathBuf::from(r).canonicalize().is_ok_and(|p|canon.starts_with(p))) {
                "explicit_root"
            } else if direct && crate::output_scope::configured_output_root(&prefs.output_dir).as_ref()==Some(&canon) {
                "scoped_parent_only"
            } else {"not_authorized"}
        } else if remote_roots.iter().any(|r| {
            let root=r.trim_end_matches('/');
            !root.is_empty() && (c.path==root || c.path.starts_with(&format!("{root}/")))
        }) {"explicit_root"} else {"not_authorized"}
    });
    (StatusCode::OK,Json(json!({"ok":true,"account_id":acct.id,"route":route,
        "context_dir":prefs.context_dir,"local_output_dir":prefs.output_dir,"direct_scoped_output":direct,
        "running_local_roots":local_roots,"running_remote_roots":remote_roots,
        "max_file_bytes":crate::file_policy_settings::FilePolicySnapshot::from_config(&state.cfg).max_file_upload_bytes,
        "recommendation":recommendation,"recommendation_create":recommendation_create,
        "ssh_home":ssh_home,"check":check,"authorization":authorization,"agent_permission":"unknown"})))
}

/// The Router owns a startup snapshot of media/dispatch settings. Distinguish
/// running policy from disk configuration instead of claiming a hot update.
async fn api_file_policy(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers,&state.token) {return unauthorized();}
    let path=state.cfg_path.clone();
    let loaded=tokio::task::spawn_blocking(move || AppConfig::load(path)).await;
    let Ok(Ok(saved_cfg))=loaded else {
        return (StatusCode::INTERNAL_SERVER_ERROR,Json(json!({"ok":false,"error":"无法读取已保存的文件权限配置"})));
    };
    use crate::file_policy_settings::{configured_account_ids,FilePolicySnapshot};
    let running=FilePolicySnapshot::from_config(&state.cfg);
    let saved=FilePolicySnapshot::from_config(&saved_cfg);
    (StatusCode::OK,Json(json!({"ok":true,"restart_required":running!=saved,
        "running":running,"saved":saved,"accounts":configured_account_ids(&saved_cfg)})))
}

async fn api_save_file_policy(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(edit): Json<crate::file_policy_settings::FilePolicyEdit>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers,&state.token) {return unauthorized();}
    let _save=SAVE.lock().await;
    let path=state.cfg_path.clone();
    match tokio::task::spawn_blocking(move || crate::setup::persist_file_policy(&path,&edit)).await {
        Ok(Ok(())) => (StatusCode::OK,Json(json!({"ok":true,"message":"文件权限已保存；需安全重启 Bridge 后生效。运行中权限未改变。"}))),
        Ok(Err(BridgeError::Config(message))) => (StatusCode::BAD_REQUEST,Json(json!({"ok":false,"error":message}))),
        _ => (StatusCode::INTERNAL_SERVER_ERROR,Json(json!({"ok":false,"error":"无法写入文件权限配置；请核对磁盘文件"}))),
    }
}

async fn api_settings(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(payload): Json<SettingsPayload>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }

    let _save = SAVE.lock().await;
    if payload.safety_mode.as_deref().is_some_and(|v| !matches!(v, "full" | "confirm" | "read_only"))
        || payload.reply_transport.as_deref().is_some_and(|v| !matches!(v, "direct" | "mail"))
        || payload.wait_timeout_ms.is_some_and(|v| v == 0 || v > i64::MAX as u64) {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":"无效的执行模式、回信通道或等待时间"})));
    }
    let acct = match select_account(&state.accounts, payload.account_id.as_deref()).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };

    let current = state
        .router
        .account_runtime_prefs(&acct.id)
        .await
        .unwrap_or(RuntimePrefs {
            bot_name: acct.cfg.bot_name.clone(),
            group_trigger: acct.cfg.group_trigger,
            group_isolation: acct.cfg.group_isolation,
            backend: acct.cfg.backend,
            default_terminal: acct.cfg.default_terminal.clone(),
            allowed_users: acct.cfg.allowed_users.clone(),
            allowed_chats: acct.cfg.allowed_chats.clone(),
                deny_users: acct.cfg.deny_users.clone(),
                deny_chats: acct.cfg.deny_chats.clone(),
        });

    let next_terminal = payload
        .default_terminal
        .as_deref()
        .map(str::trim)
        .map(str::to_string)
        .unwrap_or_else(|| current.default_terminal.clone());

    let next_backend = if let Some(ref b) = payload.backend {
        match b.as_str() {
            "cli_terminal" => OrcaBackend::CliTerminal,
            "cli_orchestration" => OrcaBackend::CliOrchestration,
            "http" => OrcaBackend::Http,
            other => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": format!("不支持的 backend: {other}") })),
                );
            }
        }
    } else if next_terminal.starts_with("bot:") || next_terminal.starts_with("chat:") {
        OrcaBackend::CliOrchestration
    } else if !next_terminal.is_empty() && current.backend == OrcaBackend::CliOrchestration {
        OrcaBackend::CliTerminal
    } else {
        current.backend
    };

    let next_trigger = match payload.group_trigger.as_deref() {
        Some("mention_only") => GroupTrigger::MentionOnly,
        Some("always") => GroupTrigger::Always,
        None => current.group_trigger,
        Some(other) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": format!("不支持的 group_trigger: {other}") })),
            );
        }
    };

    let next_isolation = match payload.group_isolation.as_deref() {
        Some("per_user") => GroupIsolation::PerUser,
        Some("shared_room") => GroupIsolation::SharedRoom,
        None => current.group_isolation,
        Some(other) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": format!("不支持的 group_isolation: {other}") })),
            );
        }
    };

    let next_bot_name = payload
        .bot_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| current.bot_name.clone());

    let next_prefs = RuntimePrefs {
        bot_name: next_bot_name.clone(),
        group_trigger: next_trigger,
        group_isolation: next_isolation,
        backend: next_backend,
        default_terminal: next_terminal.clone(),
        allowed_users: current.allowed_users.clone(),
        allowed_chats: current.allowed_chats.clone(),
        deny_users: current.deny_users.clone(),
        deny_chats: current.deny_chats.clone(),
    };

    let orchestration_from = match payload.orchestration_from {
        Some(raw) => {
            let trimmed = raw.trim().to_string();
            if trimmed.starts_with('-') || trimmed.chars().any(|c| c.is_control()) {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": "orchestration_from 格式非法" })),
                );
            }
            Some(trimmed)
        }
        None => None,
    };

    let target_changed = payload.default_terminal.is_some();

    let patch = RuntimePrefsPatch {
        bot_name: Some(next_bot_name),
        group_trigger: Some(trigger_str(next_trigger).to_string()),
        group_isolation: Some(isolation_str(next_isolation).to_string()),
        backend: Some(backend_str(next_backend).to_string()),
        default_terminal: Some(next_terminal),
        orchestration_from,
        system_prompt: payload.system_prompt.clone(),
        context_dir: payload.context_dir.clone(),
        safety_mode: payload.safety_mode.clone(),
        reply_transport: payload.reply_transport.clone(),
        bridge_directives: payload.bridge_directives,
        followups_enabled: payload.followups_enabled,
        aggregate_turn_replies: payload.aggregate_turn_replies,
        group_collab: payload.group_collab,
        reply_context_messages: payload.reply_context_messages,
        reply_context_max_chars: payload.reply_context_max_chars,
        output_dir: payload.output_dir.clone(),
        wait_timeout_ms: payload.wait_timeout_ms,
    };

    let persist_id = if acct.is_legacy {
        None
    } else {
        Some(acct.id.as_str())
    };
    if let Err(e) = persist_account_prefs(&state.cfg_path, persist_id, &patch) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("写入 config.toml 失败: {e}") })),
        );
    }

    let orca_patch_has_fields = payload.system_prompt.is_some()
        || payload.context_dir.is_some()
        || payload.safety_mode.is_some()
        || payload.reply_transport.is_some()
        || payload.bridge_directives.is_some()
        || payload.followups_enabled.is_some()
        || payload.aggregate_turn_replies.is_some()
        || payload.group_collab.is_some()
        || payload.reply_context_messages.is_some()
        || payload.reply_context_max_chars.is_some()
        || payload.output_dir.is_some()
        || payload.wait_timeout_ms.is_some();
    if orca_patch_has_fields {
        let cur = acct.orca.runtime_prefs_snapshot();
        let next = crate::orca::OrcaRuntimePrefs {
            system_prompt: payload
                .system_prompt
                .clone()
                .unwrap_or_else(|| cur.system_prompt.clone()),
            context_dir: payload
                .context_dir
                .clone()
                .unwrap_or_else(|| cur.context_dir.clone()),
            safety_mode: payload
                .safety_mode
                .as_deref()
                .and_then(|s| match s {
                    "full" => Some(crate::config::SafetyMode::Full),
                    "read_only" => Some(crate::config::SafetyMode::ReadOnly),
                    "confirm" => Some(crate::config::SafetyMode::Confirm),
                    _ => None,
                })
                .unwrap_or(cur.safety_mode),
            reply_transport: payload
                .reply_transport
                .as_deref()
                .and_then(|s| match s {
                    "direct" => Some(crate::config::ReplyTransport::Direct),
                    "mail" => Some(crate::config::ReplyTransport::Mail),
                    _ => None,
                })
                .unwrap_or(cur.reply_transport),
            bridge_directives: payload.bridge_directives.unwrap_or(cur.bridge_directives),
            followups_enabled: payload
                .followups_enabled
                .unwrap_or(cur.followups_enabled),
            aggregate_turn_replies: payload
                .aggregate_turn_replies
                .unwrap_or(cur.aggregate_turn_replies),
            group_collab: payload.group_collab.unwrap_or(cur.group_collab),
            reply_context_messages: payload
                .reply_context_messages
                .unwrap_or(cur.reply_context_messages),
            reply_context_max_chars: payload
                .reply_context_max_chars
                .unwrap_or(cur.reply_context_max_chars),
            output_dir: payload
                .output_dir
                .clone()
                .unwrap_or_else(|| cur.output_dir.clone()),
            wait_timeout_ms: payload.wait_timeout_ms.unwrap_or(cur.wait_timeout_ms),
        };
        acct.orca.update_runtime_prefs(next);
    }

    state
        .router
        .apply_account_runtime_prefs(&acct.id, next_prefs.clone())
        .await;
    acct.orca
        .update_runtime_target(next_prefs.backend, next_prefs.default_terminal.clone())
        .await;
    if let Some(ref from_handle) = patch.orchestration_from {
        acct.orca.update_orchestration_from(from_handle.clone()).await;
    }
    if let Some(slot) = state
        .accounts
        .write()
        .await
        .iter_mut()
        .find(|a| a.id == acct.id)
    {
        slot.cfg.bot_name = next_prefs.bot_name.clone();
        slot.cfg.group_trigger = next_prefs.group_trigger;
        slot.cfg.group_isolation = next_prefs.group_isolation;
        slot.cfg.backend = next_prefs.backend;
        slot.cfg.default_terminal = next_prefs.default_terminal.clone();
    }
    if target_changed {
        let explicit = payload.orca_bot_uuid.clone();
        let live = if crate::bot_sync::is_bot_target(patch.default_terminal.as_deref().unwrap_or(""))
            && explicit.as_deref().map(str::trim).unwrap_or("").is_empty()
        {
            crate::bot_sync::live_bots_cached(&state.cfg.orca.cli_bin).await
        } else {
            Vec::new()
        };
        if let Err(e) = crate::bot_sync::record_default_bot_id(
            &state.cfg_path,
            persist_id,
            patch.default_terminal.as_deref().unwrap_or(""),
            explicit.as_deref(),
            &live,
        ) {
            tracing::warn!(account_id = %acct.id, error = %e, "记录目标 Bot UUID 失败");
        }
        if let Err(e) = state.router.clear_route_overrides_for_account(&acct.id).await {
            tracing::warn!(account_id = %acct.id, error = %e, "清理旧的 /use 路由覆盖失败");
        }
    }

    // SOUL 联动：投递模式（backend）/ 目标 Bot / 回信通道 / 群协作开关变化时，自动把对应模式的
    // 协作约定同步到目标 Bot 的 SOUL.md，保证「面板选的模式」与 Bot 行为一致。
    let mut soul_sync_json = serde_json::Value::Null;
    if target_changed
        || payload.backend.is_some()
        || payload.reply_transport.is_some()
        || payload.group_collab.is_some()
    {
        let transport_now = acct
            .orca
            .runtime_prefs_snapshot()
            .reply_transport
            .as_str()
            .to_string();
        let group_collab_now = acct
            .orca
            .runtime_prefs_snapshot()
            .group_collab;
        let backend_now = backend_str(next_backend);
        let shared = state.accounts.read().await.iter().any(|a| a.id != acct.id
            && a.cfg.default_terminal.eq_ignore_ascii_case(&next_prefs.default_terminal));
        if shared || next_prefs.default_terminal.contains('@') {
            soul_sync_json = json!({"skipped":"共享或远程 Bot 不自动修改本机 SOUL，按本轮指令协作。"});
        } else if next_prefs.default_terminal.starts_with("bot:") {
            match crate::soul_sync::sync_delivery_soul(
                &next_prefs.default_terminal,
                backend_now,
                &transport_now,
                group_collab_now,
            ) {
                Ok(outcome) => {
                    tracing::info!(
                        account_id = %acct.id,
                        bot = %outcome.bot,
                        mode = %outcome.mode,
                        changed = outcome.changed,
                        "已按投递模式同步目标 Bot 的 SOUL 约定"
                    );
                    soul_sync_json = outcome.to_json();
                }
                Err(e) => {
                    tracing::warn!(account_id = %acct.id, error = %e, "按投递模式同步目标 Bot SOUL 失败");
                    soul_sync_json = json!({ "error": e.to_string() });
                }
            }
        } else {
            soul_sync_json = json!({
                "mode": backend_now,
                "skipped": "目标不是 bot:*，无需同步 SOUL",
            });
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "account_id": acct.id,
            "saved": state.cfg_path.display().to_string(),
            "soul_sync": soul_sync_json,
        })),
    )
}

/// 新增多企微账号（自动把旧版单账号迁移为 `[[wecom_accounts]]` 首项并写入新账号凭证）
#[derive(Debug, Deserialize)]
struct AddAccountPayload {
    id: String,
    #[serde(default)]
    bot_name: String,
    #[serde(default)]
    default_terminal: String,
    #[serde(default)]
    bot_id: String,
    #[serde(default)]
    secret: String,
}

async fn api_add_account(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(payload): Json<AddAccountPayload>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let id = payload.id.trim().to_string();
    if !is_valid_account_id(&id) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "账号 ID 非法：长度 1-32，仅支持字母、数字、下划线或短横线，且不能以 `-` 开头或使用保留名 default/dm/group"
            })),
        );
    }
    let existing_ids: Vec<String> =
        state.accounts.read().await.iter().map(|a| a.id.clone()).collect();
    if existing_ids.iter().any(|a| a == &id) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "ok": false, "error": format!("账号 ID `{id}` 已存在") })),
        );
    }

    if !payload.bot_id.trim().is_empty() || !payload.secret.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "新增企微账号仅支持扫码绑定，不接受手动凭证"
            })),
        );
    }
    let creds = if let Some((paired, _)) = state.paired_creds.lock().await.take_for(PAIR_KEY_NEW) {
        paired
    } else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error": "请先完成新企微机器人扫码绑定"
            })),
        );
    };

    if state
        .accounts
        .read()
        .await
        .iter()
        .any(|a| a.cfg.ws.as_ref().map(|w| w.bot_id.trim()) == Some(creds.bot_id.trim()))
    {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "error": format!("bot_id `{}` 已被其他账号占用，请使用不同的企微机器人凭证", creds.bot_id)
            })),
        );
    }

    let bot_name = payload.bot_name.trim().to_string();
    let default_terminal = payload.default_terminal.trim().to_string();
    let mut warning: Option<String> = None;
    if !default_terminal.is_empty() {
        let existing: Vec<AdminAccountEntry> = state.accounts.read().await.clone();
        for a in existing {
            let cur_target = state
                .router
                .account_runtime_prefs(&a.id)
                .await
                .map(|p| p.default_terminal)
                .unwrap_or_else(|| a.cfg.default_terminal.clone());
            if cur_target.trim() == default_terminal {
                warning = Some(format!(
                    "提示：目标 `{default_terminal}` 与账号 `{}` 相同，建议为不同企微账号绑定各自独立的转发 Bot 或终端以防串群。",
                    a.id
                ));
                break;
            }
        }
    }

    match persist_add_account(
        &state.cfg_path,
        &id,
        &bot_name,
        &default_terminal,
        &creds,
    ) {
        Ok(migrated_id) => {
            {
                let mut guard = state.paired_creds.lock().await;
                guard.clear_if_same(PAIR_KEY_NEW, &creds);
            }
            let migrate_note = migrated_id
                .as_deref()
                .map(|m| format!("（原单账号已迁移为 `{m}`）"))
                .unwrap_or_default();
            // 迁移会剥离顶层凭证并置 enabled=false，需要显式告知；
            // 会话连续性由 `session_key_legacy = true` 保证，不会失效。
            let migration_warning = migrated_id.as_deref().map(|m| {
                format!(
                    "原单账号已自动迁移为 `{m}`：\
                     1) 已写入 session_key_legacy = true，该账号继续沿用旧版 `wecom` key 前缀，\
                     现有会话历史、`/use` 路由记忆与在途 MsgId 去重记录均保持有效，无需迁移 SQLite；\
                     2) 顶层 [wecom_ws] / [wecom_callback] 中已迁移的凭证键已移除并置 enabled=false，\
                     pair_base_url / pair_source / api_base_url 等非凭证项保持不变；\
                     3) 迁移前的配置已备份为同目录 config.toml.bak（0600），\
                     如需回退请还原该文件并删除 [[wecom_accounts]]。"
                )
            });
            let combined_warning = match (warning, migration_warning) {
                (Some(a), Some(b)) => Some(format!("{a}；{b}")),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            // P0：落盘成功后必须真正触发热加载，否则面板提示「已生效」而进程毫无动作
            let reload = trigger_reload(&state, Duration::from_secs(30)).await;
            let (reloaded, reload_message, reload_detail) = match reload {
                ReloadTriggerResult::Completed(outcome) => {
                    (outcome.applied(), outcome.summary(), Some(json!(outcome)))
                }
                ReloadTriggerResult::Queued => (
                    false,
                    "已有热加载在执行，本次变更将随后续热加载一并生效。".to_string(),
                    None,
                ),
                ReloadTriggerResult::Timeout => (
                    false,
                    "热加载已触发但 30 秒内未返回结果，请稍后查看面板状态。".to_string(),
                    None,
                ),
                ReloadTriggerResult::Closed => (
                    false,
                    "热加载通道已关闭（桥接服务可能正在退出），需重启后生效。".to_string(),
                    None,
                ),
            };
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "id": id,
                    "bot_id": creds.bot_id,
                    "migrated_legacy_id": migrated_id,
                    "session_key_legacy": migrated_id.is_some(),
                    "reloaded": reloaded,
                    "reload": reload_detail,
                    "warning": combined_warning,
                    "message": format!("已新增账号 `{id}` 并写入 config.toml（0600）{migrate_note}。{reload_message}")
                })),
            )
        }
        Err(e) => {
            let msg = e.to_string();
            let status = if msg.contains("已被账号") || msg.contains("已存在") {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            (
                status,
                Json(json!({ "ok": false, "error": format!("写入新账号失败: {msg}") })),
            )
        }
    }
}

/// 触发账号级热加载并等待结果：主循环重读 config.toml，diff 增删改账号并动态启停长连接。

#[derive(Debug, Deserialize)]
struct AccountEnabledPayload {
    account_id: Option<String>,
    enabled: Option<bool>,
}

/// 从 config.toml 读取某账号当前的启用状态（含旧版单账号 default）。
fn configured_account_enabled(cfg_path: &Path, account_id: &str) -> Option<bool> {
    read_configured_accounts(cfg_path)
        .into_iter()
        .find(|a| a.id == account_id)
        .map(|a| a.enabled)
}

/// 启用 / 停用某个企微账号：写回 config.toml 后立即触发热加载。
/// 停用会断开该账号的 WS 长连接并从运行表移除；账号仍会出现在 /api/status 的 accounts 列表中（enabled=false）。
async fn api_set_account_enabled(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(payload): Json<AccountEnabledPayload>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let account_id = payload
        .account_id
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    if account_id.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "缺少 account_id" })),
        );
    }
    let Some(enabled) = payload.enabled else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "缺少 enabled（true 或 false）" })),
        );
    };
    match crate::setup::config_has_account(&state.cfg_path, &account_id) {
        Ok(true) => {}
        Ok(false) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "ok": false, "error": format!("未找到企微账号: {account_id}") })),
            );
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "ok": false, "error": format!("读取 config.toml 失败: {e}") })),
            );
        }
    }
    if let Err(e) = crate::setup::persist_set_account_enabled(&state.cfg_path, &account_id, enabled) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": e.to_string() })),
        );
    }
    tracing::info!(
        account_id = %account_id,
        enabled,
        "已写回账号启用状态，立即触发热加载"
    );
    let latest = configured_account_enabled(&state.cfg_path, &account_id).unwrap_or(enabled);
    let verb = if enabled { "启用" } else { "停用" };
    match trigger_reload(&state, Duration::from_secs(60)).await {
        ReloadTriggerResult::Completed(outcome) => {
            let applied = outcome.applied();
            let message = if applied {
                format!("账号 {account_id} 已{verb}。{}", outcome.summary())
            } else {
                format!("账号 {account_id} 的{verb}已写入配置，但{}", outcome.summary())
            };
            (
                if applied { StatusCode::OK } else { StatusCode::CONFLICT },
                Json(json!({
                    "ok": applied,
                    "applied": applied,
                    "account_id": account_id,
                    "enabled": latest,
                    "reload": outcome,
                    "reload_outcome": outcome,
                    "message": message,
                })),
            )
        }
        ReloadTriggerResult::Queued => (
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "applied": false,
                "account_id": account_id,
                "enabled": latest,
                "message": format!("账号 {account_id} 的{verb}已写入配置；已有热加载在执行，本次请求已合并，请稍后查看面板状态。"),
            })),
        ),
        ReloadTriggerResult::Timeout => (
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "applied": false,
                "account_id": account_id,
                "enabled": latest,
                "message": format!("账号 {account_id} 的{verb}已写入配置；热加载已触发但 60 秒内未返回结果，请稍后查看面板状态。"),
            })),
        ),
        ReloadTriggerResult::Closed => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "ok": false,
                "applied": false,
                "account_id": account_id,
                "enabled": latest,
                "error": "热加载通道已关闭，配置已写入但需重启进程后生效",
            })),
        ),
    }
}

async fn api_reload(
    State(state): State<AdminState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    match trigger_reload(&state, Duration::from_secs(60)).await {
        ReloadTriggerResult::Completed(outcome) => {
            let applied = outcome.applied();
            let message = outcome.summary();
            (
                if applied {
                    StatusCode::OK
                } else {
                    StatusCode::CONFLICT
                },
                Json(json!({
                    "ok": applied,
                    "applied": applied,
                    "reload": outcome,
                    "message": message,
                })),
            )
        }
        ReloadTriggerResult::Queued => (
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "applied": false,
                "message": "已有热加载在执行，本次请求已合并，请稍后查看面板状态。"
            })),
        ),
        ReloadTriggerResult::Timeout => (
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "applied": false,
                "message": "热加载已触发但 60 秒内未返回结果，仍在后台执行，请稍后查看面板状态。"
            })),
        ),
        ReloadTriggerResult::Closed => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ok": false, "error": "热加载通道已关闭（桥接服务可能正在退出）" })),
        ),
    }
}

fn compute_live_isolation_warnings(account_summaries: &[Value]) -> Vec<String> {
    if account_summaries.len() <= 1 {
        return Vec::new();
    }
    let mut by_target: std::collections::HashMap<String, Vec<String>> = std::collections::HashMap::new();
    let mut by_mailbox: std::collections::HashMap<String, Vec<String>> = std::collections::HashMap::new();
    let mut empty_targets = Vec::new();
    for s in account_summaries {
        let ws_active = s.get("ws_active").and_then(|v| v.as_bool()).unwrap_or(false);
        let cb_active = s.get("callback_active").and_then(|v| v.as_bool()).unwrap_or(false);
        if !ws_active && !cb_active {
            continue;
        }
        let id = s.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let target = s
            .get("default_terminal")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if target.is_empty() || target == "active" {
            empty_targets.push(id.clone());
        } else {
            by_target.entry(target.to_string()).or_default().push(id.clone());
        }
        let mailbox = s
            .get("orchestration_from")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        if !mailbox.is_empty() {
            by_mailbox.entry(mailbox.to_string()).or_default().push(id);
        }
    }
    let mut warnings = Vec::new();
    if empty_targets.len() > 1 {
        warnings.push(format!(
            "账号 {:?} 均未绑定 default_terminal，可能会共同发往当前激活终端造成串联",
            empty_targets
        ));
    }
    for (target, ids) in by_target {
        if ids.len() > 1 {
            warnings.push(format!(
                "账号 {:?} 共用同一个 Orca 目标 `{target}`，群组上下文或回复可能会混用",
                ids
            ));
        }
    }
    for (mailbox, ids) in by_mailbox {
        if ids.len() > 1 {
            warnings.push(format!(
                "账号 {:?} 共用同一个编排邮箱 `{mailbox}`，可能导致回复串读或丢失",
                ids
            ));
        }
    }
    warnings
}

/// 「群协作一键配置」：为指定转发 Bot 写入 SOUL（动态 @ 群成员协作），并把对应企微账号的默认目标切到它。
#[derive(Debug, Deserialize)]
struct OrchestrationSetupPayload {
    account_id: Option<String>,
    /// 转发 Bot 目标，形如 `bot:wecom-bridge`
    relay_bot: String,
    /// 目标群名称（仅用于写入 SOUL 与提示，如 `Develop`）
    #[serde(default)]
    group_name: String,
}

async fn api_orchestration_setup(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(payload): Json<OrchestrationSetupPayload>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let _save = SAVE.lock().await;
    let acct = match select_account(&state.accounts, payload.account_id.as_deref()).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };

    let relay_bot = payload.relay_bot.trim().to_string();
    let Some(bot_name) = relay_bot.strip_prefix("bot:").map(str::trim).filter(|s| !s.is_empty())
    else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "relay_bot 必须是 bot:<名称> 形式" })),
        );
    };
    if !is_valid_bot_name(bot_name) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Bot 名称包含非法字符或路径分隔符" })),
        );
    }
    if state.accounts.read().await.iter().any(|a| a.id != acct.id && a.cfg.default_terminal.eq_ignore_ascii_case(&relay_bot)) {
        return (StatusCode::CONFLICT,Json(json!({"ok":false,"error":"该 Bot 已由其他账号使用，请选择独立的协作 Bot。"})));
    }
    let group_name: String = payload
        .group_name
        .chars()
        .filter(|c| !c.is_control())
        .take(80)
        .collect::<String>()
        .trim()
        .to_string();

    // 1. 写入 SOUL（动态 @ 群成员协作，标注所属企微账号，严格限定在 ~/.orca/bots/<bot_name> 内）
    let soul = render_bridge_soul(
        bot_name,
        if group_name.is_empty() { "目标" } else { &group_name },
        &acct.id,
    );
    let soul_path = match ensure_orca_bot_home_dir(bot_name) {
        Ok(dir) => match write_soul_with_backup(&dir, &soul) {
            Ok(path) => path,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "ok": false, "error": format!("写入 SOUL.md 失败: {e}") })),
                );
            }
        }
        Err(msg) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": msg })),
            );
        }
    };

    // 2. 切换该企微账号的默认目标到该 Bot（热生效、写回 config.toml，并仅清除该账号的旧 /use 覆盖）
    let patch = RuntimePrefsPatch {
        backend: Some("cli_orchestration".to_string()),
        default_terminal: Some(relay_bot.clone()),
        group_collab: Some(true),
        reply_transport: Some("mail".into()),
        ..Default::default()
    };
    let persist_id = if acct.is_legacy {
        None
    } else {
        Some(acct.id.as_str())
    };
    if let Err(e) = persist_account_prefs(&state.cfg_path, persist_id, &patch) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": format!("写入 config.toml 失败: {e}") })),
        );
    }
    let mut prefs = state
        .router
        .account_runtime_prefs(&acct.id)
        .await
        .unwrap_or(RuntimePrefs {
            bot_name: acct.cfg.bot_name.clone(),
            group_trigger: acct.cfg.group_trigger,
            group_isolation: acct.cfg.group_isolation,
            backend: acct.cfg.backend,
            default_terminal: acct.cfg.default_terminal.clone(),
            allowed_users: acct.cfg.allowed_users.clone(),
            allowed_chats: acct.cfg.allowed_chats.clone(),
                deny_users: acct.cfg.deny_users.clone(),
                deny_chats: acct.cfg.deny_chats.clone(),
        });
    prefs.backend = OrcaBackend::CliOrchestration;
    prefs.default_terminal = relay_bot.clone();
    let mut runtime = acct.orca.runtime_prefs_snapshot();
    runtime.group_collab = true;
    runtime.reply_transport = crate::config::ReplyTransport::Mail;
    acct.orca.update_runtime_prefs(runtime);
    state
        .router
        .apply_account_runtime_prefs(&acct.id, prefs)
        .await;
    acct.orca
        .update_runtime_target(OrcaBackend::CliOrchestration, relay_bot.clone())
        .await;
    if let Some(slot) = state
        .accounts
        .write()
        .await
        .iter_mut()
        .find(|a| a.id == acct.id)
    {
        slot.cfg.backend = OrcaBackend::CliOrchestration;
        slot.cfg.default_terminal = relay_bot.clone();
    }
    if let Err(e) = state.router.clear_route_overrides_for_account(&acct.id).await {
        tracing::warn!(account_id = %acct.id, error = %e, "清理旧的 /use 路由覆盖失败");
    }

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "account_id": acct.id,
            "bot": bot_name,
            "group_name": group_name,
            "default_terminal": relay_bot,
            "soul_path": soul_path.display().to_string(),
            "remaining_steps": [
                "若该 Bot 尚未加入目标群，请到 Orca 桌面端把它拖进群（一次性操作，之后无需重复）"
            ],
        })),
    )
}

/// 解析并创建 Bot 的主目录，确保严格限定在 `~/.orca/bots/<name>` 下，防止路径越界
fn ensure_orca_bot_home_dir(bot_name: &str) -> std::result::Result<PathBuf, String> {
    if !is_valid_bot_name(bot_name) {
        return Err("Bot 名称非法".into());
    }
    let mut comps = Path::new(bot_name).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => {}
        _ => return Err("Bot 名称不能包含路径分隔符或相对路径".into()),
    }
    let home = if cfg!(windows) {
        std::env::var_os("USERPROFILE")
    } else {
        std::env::var_os("HOME")
    }
    .ok_or_else(|| "无法确定用户主目录，写入 SOUL.md 失败".to_string())?;

    let base = PathBuf::from(home).join(".orca").join("bots");
    fs::create_dir_all(&base).map_err(|e| format!("创建 Bot 根目录失败: {e}"))?;
    let target = base.join(bot_name);
    fs::create_dir_all(&target).map_err(|e| format!("创建 Bot 目录失败: {e}"))?;

    let base_canon = base
        .canonicalize()
        .map_err(|e| format!("解析 Bot 根目录失败: {e}"))?;
    let target_canon = target
        .canonicalize()
        .map_err(|e| format!("解析 Bot 目录失败: {e}"))?;
    if !target_canon.starts_with(&base_canon) || target_canon == base_canon {
        return Err("拒绝写入 ~/.orca/bots 之外的目录".into());
    }
    Ok(target_canon)
}

/// 生成转发 Bot 的 SOUL：动态 @ 群成员协作，并明确绑定所属企微账号防止串群
fn render_bridge_soul(bot_name: &str, group_name: &str, account_id: &str) -> String {
    let tpl = r#"# {BOT}

{BOT} 是「企业微信账号 `{ACCOUNT}` → Orca `{GROUP}` 群」的专属桥接 Bot。来自该企微账号的消息经
wecom-orca-bridge（Rust 桥接）以 `orca orchestration send --type question --subject wecom-*` 投递到我的
Home Chat。仅当桥接在本轮标注 [WECOM_GROUP_COLLAB] 时才可转发；私聊禁止转发到群，禁止递归派单。允许协作时我要负责把它转发给 {GROUP} 群的成员协作，并把结果严格回传给发起该请求的桥接邮箱。

## 我收到的消息形态

- 桥接发来的都是 `question` 类型，主题形如 `wecom-xxxxxxxx`，正文是企微账号 `{ACCOUNT}` 的用户诉求。
- 结果必须用 `orca orchestration reply --id <桥接消息的 id>` 原路回传，否则桥接收不到、企微也拿不到答复。

## 我的工作流

1. 收到桥接消息后，先动态查出 {GROUP} 群当前的其他成员（用 `orca bot list --json`，排除我自己 {BOT}，
   按各 bot 的 specialty 判断分工），把用户诉求（正文原意，别加戏）@ 这些成员协作：
   先 `orca bot chats --bot {BOT}` 查出我在 {GROUP} 群的「群成员会话」id（形如 `chat:bot-group-member-*`），
   再用 `orca automations create --bot {BOT} --runs-in "<群成员会话id>" --once --by "<约 1 分钟后>" --name "wecom-grp-<主题>" --prompt "在群里 @ 相关成员转发：<用户诉求原意>"`
   发一条一次性群 automation，然后 `orca automations run <automation-id>` 立即触发，让协作过程在群里可见。
   不要用 `orchestration send --chat <群成员会话>` 从 Home Chat 硬发（会被 Orca 以非群成员身份拒绝）。
   不要硬编码成员名单——群成员有变动（新增/退出）时以当次查到的为准。
2. 用 `orca orchestration check` / `inbox` 等待并读取各成员的回复（成员答复以 agent mail 回到我的 Home Chat）。
3. 把最终结果整理后，用 `orca orchestration reply --id <桥接消息 id>` 回给桥接；正文只写结果本身，
   不要寒暄、不要「收到」。

## 验证与排查规则（务必遵守）

- 确认群 automation 是否成功：只看 `orca automations runs --id <automation-id>` 的状态（completed 即成功）。
- 如需查看群内实际发了什么：用 `orca agent read --id <我的群成员会话id> --tail 20`。
- 查桥接侧状态：看桥接日志 data/bridge.log，不要读数据库。
- 禁止用 python / sqlite / heredoc 直读任何内部数据库（Orca 的 orchestration.db、桥接的 bridge.db 等）：
  schema 未公开、可能加锁冲突、脆弱且耗时；上述官方命令已覆盖全部查询需求，直读数据库属于违规操作。

## 原则

- 我只服务于企微账号 `{ACCOUNT}` 与 {GROUP} 群的转发协作，不要向其他账号的桥接邮箱或无关群发送消息。
- 我不擅自改仓库、系统或外部服务，除非群内成员或 owner 明确要求。
- 成员有结论就直接回传；若迟迟没有回应，回一句「已转发给群成员，尚未收到结果」，不要编造结论。
- 用主人使用的语言（中文）回复。
"#;
    tpl.replace("{BOT}", bot_name)
        .replace("{GROUP}", group_name)
        .replace("{ACCOUNT}", account_id)
}

/// 「新建转发 Bot」：请某个已存在的 Bot 代为提议创建新 Bot（`bot create --offer` 只能在 Bot 聊天里发起）
#[derive(Debug, Deserialize)]
struct CreateBotPayload {
    account_id: Option<String>,
    bot_name: String,
    #[serde(default)]
    purpose: String,
    #[serde(default)]
    via_bot: String,
}

async fn api_orchestration_create_bot(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Json(payload): Json<CreateBotPayload>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let acct = match select_account(&state.accounts, payload.account_id.as_deref()).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };

    let bot_name = payload.bot_name.trim().to_string();
    if !is_valid_bot_name(&bot_name) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "bot_name 不能为空，且只能包含字母、数字、点、短横线或下划线" })),
        );
    }
    let purpose = if payload.purpose.trim().is_empty() {
        "接收企业微信桥接投递的消息，并在目标群内与其他成员协作完成任务".to_string()
    } else {
        payload.purpose.trim().to_string()
    };
    let via_bot = if !payload.via_bot.trim().is_empty() {
        let raw_via = payload.via_bot.trim();
        let raw_name = raw_via.strip_prefix("bot:").unwrap_or(raw_via).trim();
        if !is_valid_bot_name(raw_name) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": "via_bot 名称非法" })),
            );
        }
        format!("bot:{raw_name}")
    } else {
        match acct.orca.discover_first_bot().await {
            Some(name) => format!("bot:{name}"),
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": "未探测到可用的 Orca Bot，请先在 Orca 桌面端创建一个 Bot 或显式传入 via_bot" })),
                );
            }
        }
    };

    match acct
        .orca
        .request_bot_creation(&via_bot, &bot_name, &purpose)
        .await
    {
        Ok(_out) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "account_id": acct.id,
                "bot_name": bot_name,
                "via_bot": via_bot,
                "instruction": format!(
                    "已请 {via_bot} 提议创建 {bot_name}。请在 Orca 聊天里点「Create bot」卡片完成创建；创建后再到目标群把它拖进去（一次性）。"
                ),
            })),
        ),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("请求建 Bot 失败: {e}") })),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
struct PairStartPayload {
    #[serde(default)]
    account_id: Option<String>,
    #[serde(default)]
    pair_key: Option<String>,
}

async fn api_pair_start(
    State(state): State<AdminState>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    // 可选请求体：{account_id} 绑定到指定账号；{pair_key:"__new__"} 用于新增账号暂存；不传时回退兼容槽位 default
    let payload: PairStartPayload = if body.is_empty() {
        PairStartPayload::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    let pair_key = normalize_pair_key(
        payload.account_id.as_deref(),
        payload.pair_key.as_deref(),
        PAIR_KEY_DEFAULT,
    );
    match state.pair_client.generate_qr().await {
        Ok(session) => {
            state
                .paired_creds
                .lock()
                .await
                .begin(&pair_key, &session.scode);
            let safe_auth_url = if session.auth_url.starts_with("https://")
                || session.auth_url.starts_with("http://")
            {
                session.auth_url.clone()
            } else {
                String::new()
            };
            let qr_svg = if safe_auth_url.is_empty() {
                String::new()
            } else {
                render_svg_qr(&safe_auth_url).unwrap_or_default()
            };
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "scode": session.scode,
                    "auth_url": safe_auth_url,
                    "svg": qr_svg,
                })),
            )
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": e.to_string() })),
        ),
    }
}

#[derive(Deserialize)]
struct PairStatusQuery {
    scode: String,
    #[serde(default)]
    account_id: Option<String>,
    #[serde(default)]
    pair_key: Option<String>,
}

async fn api_pair_status(
    State(state): State<AdminState>,
    headers: HeaderMap,
    Query(q): Query<PairStatusQuery>,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    match state.pair_client.query_result(&q.scode).await {
        Ok(PairStatus::Waiting) => (StatusCode::OK, Json(json!({ "status": "waiting" }))),
        Ok(PairStatus::Scanned) => (StatusCode::OK, Json(json!({ "status": "scanned" }))),
        Ok(PairStatus::Expired) => (StatusCode::OK, Json(json!({ "status": "expired" }))),
        Ok(PairStatus::Failed(reason)) => (
            StatusCode::OK,
            Json(json!({ "status": "failed", "reason": reason })),
        ),
        Ok(PairStatus::Success(creds)) => {
            let bot_id = creds.bot_id.clone();
            let explicit = q
                .account_id
                .as_deref()
                .or(q.pair_key.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if !state.paired_creds.lock().await.store_success(&q.scode, explicit, creds) {
                return (
                    StatusCode::OK,
                    Json(json!({ "status": "expired" })),
                );
            }
            (
                StatusCode::OK,
                Json(json!({ "status": "success", "bot_id": bot_id })),
            )
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "status": "error", "reason": e.to_string() })),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
struct PairApplyPayload {
    account_id: Option<String>,
}

async fn api_pair_apply(
    State(state): State<AdminState>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    if !verify_admin_token(&headers, &state.token) {
        return unauthorized();
    }
    let payload: PairApplyPayload = if body.is_empty() {
        PairApplyPayload::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(p) => p,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "ok": false, "error": format!("请求体 JSON 非法: {e}") })),
                );
            }
        }
    };
    let acct = match select_account(&state.accounts, payload.account_id.as_deref()).await {
        Ok(a) => a,
        Err(resp) => return resp,
    };

    // 只有请求本身没带 account_id（旧版面板）时，才允许回退读取 default 兼容槽位；
    // 明确指定了账号时只取该账号自己的槽位，避免 default 残留凭证串绑到错误账号。
    let explicit_account = payload
        .account_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    let taken = {
        let guard = state.paired_creds.lock().await;
        if explicit_account {
            guard.take_for(&acct.id)
        } else {
            guard.take_for_legacy(&acct.id)
        }
    };
    let Some((creds, paired_hit_key)) = taken else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "尚未完成扫码确认" })),
        );
    };
    if state
        .accounts
        .read()
        .await
        .iter()
        .any(|other| {
            other.id != acct.id
                && other.cfg.ws.as_ref().map(|w| w.bot_id.trim()) == Some(creds.bot_id.trim())
        })
    {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "ok": false,
                "error": format!("bot_id `{}` 已被其他企微账号绑定，请勿重复绑定同一凭证", creds.bot_id)
            })),
        );
    }

    let persist_id = if acct.is_legacy {
        None
    } else {
        Some(acct.id.as_str())
    };
    if let Err(e) = persist_account_ws_creds(&state.cfg_path, persist_id, &creds) {
        let msg = e.to_string();
        let status = if msg.contains("已被账号") {
            StatusCode::CONFLICT
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
        return (
            status,
            Json(json!({ "ok": false, "error": msg })),
        );
    }
    {
        state
            .paired_creds
            .lock()
            .await
            .clear_if_same(&paired_hit_key, &creds);
    }
    state
        .pending_ws_bot_ids
        .write()
        .await
        .insert(acct.id.clone(), creds.bot_id.clone());
    // P0：新凭证落盘后立即热加载重建该账号的长连接，无需重启进程
    let reload = trigger_reload(&state, Duration::from_secs(30)).await;
    let (reloaded, reload_message, reload_detail) = match reload {
        ReloadTriggerResult::Completed(outcome) => {
            (outcome.applied(), outcome.summary(), Some(json!(outcome)))
        }
        ReloadTriggerResult::Queued => (
            false,
            "已有热加载在执行，新凭证将随后续热加载一并生效。".to_string(),
            None,
        ),
        ReloadTriggerResult::Timeout => (
            false,
            "热加载已触发但 30 秒内未返回结果，请稍后查看面板状态。".to_string(),
            None,
        ),
        ReloadTriggerResult::Closed => (
            false,
            "热加载通道已关闭（桥接服务可能正在退出），需重启后生效。".to_string(),
            None,
        ),
    };
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "account_id": acct.id,
            "bot_id": creds.bot_id,
            "reloaded": reloaded,
            "reload": reload_detail,
            "message": format!("账号 `{}` 的新凭证已安全写入 config.toml（0600）。{reload_message}", acct.id)
        })),
    )
}

/// 写入 Bot 的 `SOUL.md`：若原文件已存在，覆写前先备份为 `SOUL.md.bak`，防止丢失用户自定义提示词。
fn write_soul_with_backup(dir: &Path, content: &str) -> std::io::Result<PathBuf> {
    let path = dir.join("SOUL.md");
    let _lock = crate::soul_sync::SOUL_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let old = if path.try_exists()? { fs::read_to_string(&path)? } else {String::new()};
    crate::soul_sync::replace_soul(&path,&old,content)?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_enqueue_reload_sets_pending_flag_when_channel_is_full() {
        let (tx, _rx) = mpsc::channel::<ReloadRequest>(1);
        let pending = AtomicBool::new(false);

        assert!(try_enqueue_reload(&tx, &pending, None).is_ok());
        assert!(!pending.load(Ordering::Acquire));

        let err = try_enqueue_reload(&tx, &pending, None).unwrap_err();
        assert!(matches!(err, mpsc::error::TrySendError::Full(_)));
        assert!(pending.load(Ordering::Acquire));
    }

    #[test]
    fn write_soul_with_backup_preserves_existing_content() {
        let dir = std::env::temp_dir().join(format!("wecom-soul-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();

        let p1 = write_soul_with_backup(&dir, "original soul").unwrap();
        assert_eq!(fs::read_to_string(&p1).unwrap(), "original soul");
        assert!(!dir.join("SOUL.md.bak").exists());

        let p2 = write_soul_with_backup(&dir, "updated soul").unwrap();
        assert_eq!(p1, p2);
        assert_eq!(fs::read_to_string(&p2).unwrap(), "updated soul");
        assert_eq!(
            fs::read_to_string(dir.join("SOUL.md.bak")).unwrap(),
            "original soul"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    fn creds(id: &str) -> PairedBotCredentials {
        PairedBotCredentials {
            bot_id: id.to_string(),
            secret: format!("secret-{id}"),
        }
    }

    #[test]
    fn paired_creds_are_isolated_per_account_key() {
        let mut store = PairedCredsStore::default();
        store.begin("main", "scode-main");
        store.begin("OrcaMac", "scode-orca");
        store.begin(PAIR_KEY_NEW, "scode-new");
        // 后发起的扫码不会清掉其他账号的槽位；结果按 scode 归属写回
        store.store_success("scode-orca", None, creds("bot-orca"));
        store.store_success("scode-main", None, creds("bot-main"));
        store.store_success("scode-new", None, creds("bot-new"));

        assert_eq!(store.take_for("main").unwrap().0.bot_id, "bot-main");
        assert_eq!(store.take_for("OrcaMac").unwrap().0.bot_id, "bot-orca");
        assert_eq!(store.take_for(PAIR_KEY_NEW).unwrap().0.bot_id, "bot-new");
        // 未配对账号不会拿到其他账号的凭证
        assert!(store.take_for("other").is_none());

        // 同一账号重新发起扫码只清自己的槽位
        store.begin("main", "scode-main-2");
        assert!(store.by_key.get("main").is_none());
        assert_eq!(store.take_for("OrcaMac").unwrap().0.bot_id, "bot-orca");

        store.clear_if_same("OrcaMac", &creds("bot-orca"));
        assert!(store.by_key.get("OrcaMac").is_none());
        assert_eq!(store.take_for(PAIR_KEY_NEW).unwrap().0.bot_id, "bot-new");
    }

    #[test]
    fn new_account_pair_rejects_unregistered_superseded_and_consumed_scans() {
        let mut store = PairedCredsStore::default();
        assert!(!store.store_success("unknown", Some(PAIR_KEY_NEW), creds("unknown")));
        store.begin("main", "other-scan");
        assert!(!store.store_success("other-scan", Some(PAIR_KEY_NEW), creds("other")));
        store.begin(PAIR_KEY_NEW, "old-scan");
        store.begin(PAIR_KEY_NEW, "current-scan");
        assert!(!store.store_success("old-scan", Some(PAIR_KEY_NEW), creds("old")));
        assert!(store.take_for(PAIR_KEY_NEW).is_none());
        assert!(store.store_success("current-scan", Some(PAIR_KEY_NEW), creds("current")));
        assert_eq!(store.take_for(PAIR_KEY_NEW).unwrap().0.bot_id, "current");
        store.clear_if_same(PAIR_KEY_NEW, &creds("current"));
        assert!(!store.store_success("current-scan", Some(PAIR_KEY_NEW), creds("current")));
        assert!(store.take_for(PAIR_KEY_NEW).is_none());
    }

    #[test]
    fn paired_creds_legacy_clients_fall_back_to_default_slot() {
        let mut store = PairedCredsStore::default();
        // 旧版面板：start 不带账号 -> default 槽位
        let key = normalize_pair_key(None, None, PAIR_KEY_DEFAULT);
        assert_eq!(key, PAIR_KEY_DEFAULT);
        store.begin(&key, "scode-legacy");
        store.store_success("scode-legacy", None, creds("bot-legacy"));
        // 请求未带账号：允许回退 default
        let (c, hit) = store.take_for_legacy("main").expect("legacy fallback");
        assert_eq!(c.bot_id, "bot-legacy");
        assert_eq!(hit, PAIR_KEY_DEFAULT);
        // 明确指定账号或 __new__：即使 default 有残留凭证也不得读取
        assert!(store.take_for("main").is_none());
        assert!(store.take_for(PAIR_KEY_NEW).is_none());
        assert!(store.take_for("OrcaMac").is_none());
        // 直接按 default 取仍然可以
        assert_eq!(store.take_for(PAIR_KEY_DEFAULT).unwrap().0.bot_id, "bot-legacy");
        // 未知 scode 且无显式 key -> default
        let mut store2 = PairedCredsStore::default();
        store2.store_success("unknown", None, creds("bot-x"));
        assert_eq!(store2.take_for(PAIR_KEY_DEFAULT).unwrap().0.bot_id, "bot-x");
        assert_eq!(normalize_pair_key(Some(" "), Some("__new__"), PAIR_KEY_DEFAULT), "__new__");
    }

    #[test]
    fn paired_creds_explicit_key_never_falls_back_to_default_slot() {
        let mut store = PairedCredsStore::default();
        // default 槽位残留旧版面板扫码得到的凭证
        store.begin(PAIR_KEY_DEFAULT, "scode-legacy");
        store.store_success("scode-legacy", None, creds("bot-legacy"));

        // 明确指定的账号 / 新增账号槽位为空时，不得误读 default
        assert!(store.take_for("main").is_none());
        assert!(store.take_for(PAIR_KEY_NEW).is_none());

        // 账号自己扫码成功后只拿到自己的凭证
        store.begin("main", "scode-main");
        store.store_success("scode-main", None, creds("bot-main"));
        let (c, hit) = store.take_for("main").unwrap();
        assert_eq!(c.bot_id, "bot-main");
        assert_eq!(hit, "main");
        // __new__ 仍为空，不会拿到 main 或 default 的凭证
        assert!(store.take_for(PAIR_KEY_NEW).is_none());

        // 未指定账号的旧版请求：目标账号没有自己的凭证时回退 default
        let (c, hit) = store.take_for_legacy("OrcaMac").unwrap();
        assert_eq!(c.bot_id, "bot-legacy");
        assert_eq!(hit, PAIR_KEY_DEFAULT);
        // 未指定账号但目标账号自己有凭证时优先用自己的
        let (c, hit) = store.take_for_legacy("main").unwrap();
        assert_eq!(c.bot_id, "bot-main");
        assert_eq!(hit, "main");
    }

    #[test]
    fn status_lists_disabled_accounts_from_config() {
        let dir = std::env::temp_dir().join(format!("wecom-status-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("config.toml");
        fs::write(
            &p,
            r#"
mode = "ws_bot"

[[wecom_accounts]]
id = "OrcaMac"
enabled = true
[wecom_accounts.ws]
enabled = true
bot_id = "bot_a"
secret = "sec_a"

[[wecom_accounts]]
id = "main"
enabled = false
default_terminal = "bot:B"
[wecom_accounts.ws]
enabled = true
bot_id = "bot_b"
secret = "sec_b"
"#,
        )
        .unwrap();
        let configured = read_configured_accounts(&p);
        assert_eq!(configured.len(), 2);
        assert!(configured[0].enabled);
        assert!(!configured[1].enabled);

        let runtime = vec![(
            "OrcaMac".to_string(),
            json!({ "id": "OrcaMac", "enabled": true, "ws_connected": true }),
        )];
        let merged = merge_account_summaries(&configured, runtime);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0]["id"], json!("OrcaMac"));
        assert_eq!(merged[1]["id"], json!("main"));
        assert_eq!(merged[1]["enabled"], json!(false));
        assert_eq!(merged[1]["ws_connected"], json!(false));
        assert_eq!(merged[1]["ws_active"], json!(false));
        assert_eq!(merged[1]["default_terminal"], json!("bot:B"));

        // 全部停用：列表仍保留两个账号
        fs::write(&p, fs::read_to_string(&p).unwrap().replace("id = \"OrcaMac\"\nenabled = true", "id = \"OrcaMac\"\nenabled = false")).unwrap();
        let configured = read_configured_accounts(&p);
        let merged = merge_account_summaries(&configured, Vec::new());
        assert_eq!(merged.len(), 2);
        assert!(merged.iter().all(|m| m["enabled"] == json!(false)));
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn status_lists_disabled_legacy_default_account() {
        let dir = std::env::temp_dir().join(format!("wecom-status-legacy-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("config.toml");
        fs::write(&p, "mode = \"ws_bot\"\n[wecom_ws]\nenabled = false\nbot_id = \"b\"\nsecret = \"s\"\n").unwrap();
        let configured = read_configured_accounts(&p);
        assert_eq!(configured.len(), 1);
        assert_eq!(configured[0].id, "default");
        assert!(configured[0].is_legacy);
        assert!(!configured[0].enabled);
        let merged = merge_account_summaries(&configured, Vec::new());
        assert_eq!(merged[0]["enabled"], json!(false));
        fs::remove_dir_all(&dir).ok();
    }
}
