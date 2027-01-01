//! 按投递模式自动同步目标 Bot 的 SOUL 协作约定。
//!
//! 面板切换「投递模式 / 目标 Bot / 回信通道」时，把对应模式的协作约定块
//! upsert 到目标 Bot 的 `~/.orca/bots/<bot>/SOUL.md`（哨兵标记替换，幂等），
//! 使 Bot 的实际行为与面板选择的链路自动保持一致，无需手动改 SOUL。
//!
//! 块格式：
//! ```text
//! <!-- wecom-orca-bridge:delivery BEGIN -->
//! …约定正文…
//! <!-- wecom-orca-bridge:delivery END -->
//! ```

use crate::error::{BridgeError, Result};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};

pub const BLOCK_BEGIN: &str = "<!-- wecom-orca-bridge:delivery BEGIN -->";
pub const BLOCK_END: &str = "<!-- wecom-orca-bridge:delivery END -->";

/// SOUL 同步结果（供 /api/settings 返回给面板展示）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoulSyncOutcome {
    pub bot: String,
    pub mode: String,
    pub soul_path: Option<PathBuf>,
    /// changed=true 表示本次写入了 SOUL.md；removed=true 表示删除了旧模式块
    pub changed: bool,
    pub skipped: Option<String>,
}

impl SoulSyncOutcome {
    pub fn to_json(&self) -> Value {
        json!({
            "bot": self.bot,
            "mode": self.mode,
            "soul_path": self.soul_path.as_ref().map(|p| p.display().to_string()),
            "changed": self.changed,
            "skipped": self.skipped,
        })
    }
}

/// 验证与排查规则：所有模式共用。禁止直读内部数据库，验证只走官方 CLI。
const VERIFY_RULES: &str = r#"验证与排查规则（务必遵守）：
- 确认群 automation 是否成功：只看 `orca automations runs --id <automation-id>` 的状态（completed 即成功）。
- 如需查看群内实际发了什么：用 `orca agent read --id <你的群成员会话id> --tail 20`（群成员会话记录即群内可见内容）。
- 查桥接侧状态：看桥接日志 data/bridge.log，不要读数据库。
- 禁止用 python / sqlite / heredoc 直读任何内部数据库（Orca 的 orchestration.db、桥接的 bridge.db 等）：
  schema 未公开、可能加锁冲突、脆弱且耗时；上述官方命令已覆盖全部查询需求，直读数据库属于违规操作。"#;

/// 依据「后端 + 回信通道 + 群协作开关」生成本模式应写入 SOUL 的约定块。
/// 返回 None 表示该模式不涉及 Bot（如 cli_terminal），应移除既有块。
/// `group_collab` 为 true 时，无论 mail/direct 都让 Bot 建群 automation 在群里 @ 成员（群可见）；
/// 为 false 时维持旧行为（mail 走私聊 agent mail、direct 私聊直答）。
pub fn delivery_block(
    backend: &str,
    transport: &str,
    bot_name: &str,
    group_collab: bool,
) -> Option<String> {
    if backend == "cli_terminal" {
        return None;
    }
    let is_mail = backend == "cli_orchestration" && transport == "mail";
    if group_collab {
        // 群协作开关开启：统一走「群房间 automation」让 Bot 在群里 @ 成员（群可见）。
        let tag = if is_mail { "Mail 群协作" } else { "Direct 群协作" };
        let reply_rule = if is_mail {
            "4. 把最终结果整理后，用 `orca orchestration reply --id <桥接消息 id>` 原路回传给桥接；正文只写结果本身，不要寒暄。"
        } else {
            "4. 把最终结果直接在本会话作为回复发出（桥接会通过 agent wait / read 自动取回）；不要用 orchestration reply 回桥接邮箱。"
        };
        return Some(format!(
            r#"{BEGIN}
**【投递模式联动约定 · {TAG} · 由 wecom-orca-bridge 面板自动维护，请勿手改】**

仅当本轮桥接明确标注 [WECOM_GROUP_COLLAB] 时允许在指定群协作。私聊和其他轮次禁止转发到群。
每个任务最多一轮协作，禁止成员递归派单，禁止重复触发。未确定唯一目标群时先询问。

1. 先用 `orca bot chats --bot {BOT}` 查出你在目标群的「群成员会话」id（形如 `chat:bot-group-member-*`，标题为目标群名）。
2. 用 `orca automations create` 以你自己的群成员会话发一条一次性群 automation（务必用 `--bot {BOT}` 且 `--runs-in` 填你刚查到的群成员会话 id）：
   ```
   orca automations create --bot {BOT} --runs-in "chat:bot-group-member-<你的群成员会话id>" --once --by "<约 1 分钟后>" --name "wecom-grp-<主题>" --prompt "在群里 @ 相关成员转发消息要点：<用户诉求原意>"
   ```
   这样 automation 会以你的群成员身份在群里 @ 成员，群墙出现可见消息、协作可追溯。
   （不要用 `orchestration send --chat <群成员会话>` 从 Home Chat 硬发——那会被 Orca 以「非群成员身份」拒绝。）
3. 用 `orca automations run <automation-id>` 立即触发；用 `orca automations runs --id <automation-id>` 查看结果；成员答复以 agent mail 回到你的 Home Chat，用 `orca orchestration check` / `inbox` 读取。
{VERIFY_RULES}
{REPLY_RULE}
5. 含本机生成文件时，按桥接约定在正文用单独一行 `FILE: <绝对路径>` 回传。
{END}"#,
            BEGIN = BLOCK_BEGIN,
            END = BLOCK_END,
            BOT = bot_name,
            TAG = tag,
            REPLY_RULE = reply_rule,
            VERIFY_RULES = VERIFY_RULES,
        ));
    }
    if is_mail {
        // 群协作关闭的 mail：走私聊 agent mail（旧行为）
        return Some(format!(
            r#"{BEGIN}
**【投递模式联动约定 · Mail 群协作 · 由 wecom-orca-bridge 面板自动维护，请勿手改】**

收到来自桥接编排邮箱的消息（From: `term_*`，主题 `wecom-*`）后，直接通过 agent mail 私聊 @ 相关成员协作
（`orca orchestration send --to bot:<成员> --type question`），成员答复以 agent mail 回到你的 Home Chat，
用 `orca orchestration check` / `inbox` 读取。最终结果用 `orca orchestration reply --id <桥接消息 id>` 原路回传，
正文只写结果本身，不要寒暄。含本机生成文件时，按桥接约定在正文用单独一行 `FILE: <绝对路径>` 回传。

{VERIFY_RULES}
{END}"#,
        BEGIN = BLOCK_BEGIN,
        END = BLOCK_END,
        VERIFY_RULES = VERIFY_RULES,
    ));
    }
    // direct（或 http）且群协作关闭：agent send 直投 Home Chat，私聊直答
    Some(format!(
        r#"{BEGIN}
**【投递模式联动约定 · Direct 直连 · 由 wecom-orca-bridge 面板自动维护，请勿手改】**

收到桥接直投到本 Home Chat 的消息（主题 `wecom-*`）后，直接在本会话处理并把结论作为回复发出；
不要往群里转发、不要用 orchestration reply 回桥接邮箱——桥接会通过 agent wait / read 自动取回
你在本会话的回复。含本机生成文件时，按桥接约定在正文用单独一行 `FILE: <绝对路径>` 回传。
{END}"#,
        BEGIN = BLOCK_BEGIN,
        END = BLOCK_END,
    ))
}

/// 在 SOUL 文本中 upsert 哨兵块：block=None 时移除既有块。
/// 返回 Some(新文本) 表示有变化；None 表示无需修改。
pub fn upsert_block(soul: &str, block: Option<&str>) -> Option<String> {
    let trimmed = soul.trim_end_matches(['\n', '\r']);
    let (begin_idx, end_idx) = match (
        trimmed.find(BLOCK_BEGIN),
        trimmed.find(BLOCK_END),
    ) {
        (Some(s), Some(e)) if s < e && trimmed.matches(BLOCK_BEGIN).count() == 1
            && trimmed.matches(BLOCK_END).count() == 1 => (s, e + BLOCK_END.len()),
        (None, None) => {
            // 尚无标记：追加块；block=None 时无需修改
            let b = block?;
            let sep = if trimmed.is_empty() { "" } else { "\n\n" };
            return Some(format!("{trimmed}{sep}{b}\n"));
        }
        // 标记不完整（只有一半）：不动，避免破坏用户文件
        _ => return None,
    };
    let head = trimmed[..begin_idx].trim_end_matches(['\n', '\r']);
    let tail = trimmed[end_idx..].trim_start_matches('\n');

    let new = match block {
        Some(b) => {
            let body = match (
                head.trim().is_empty(),
                tail.trim().is_empty(),
            ) {
                (true, true) => format!("{b}\n"),
                (true, false) => format!("{b}\n\n{tail}"),
                (false, true) => format!("{head}\n\n{b}\n"),
                (false, false) => format!("{head}\n\n{b}\n\n{tail}"),
            };
            body
        }
        None => match (head.trim().is_empty(), tail.trim().is_empty()) {
            (true, true) => String::new(),
            (true, false) => tail.to_string(),
            (false, true) => head.to_string(),
            (false, false) => format!("{head}\n{tail}"),
        },
    };

    if new.trim_end_matches('\n') == trimmed.trim_end_matches('\n') {
        None
    } else {
        Some(new)
    }
}

/// 在 `~/.orca/bots/` 下定位 Bot 的主目录：优先按 bot.json 的 name 大小写不敏感匹配，
/// 兜底按目录名（小写）匹配且目录内存在 SOUL.md。
pub fn find_bot_home_dir(bot_name: &str) -> Option<PathBuf> {
    let home = if cfg!(windows) {
        std::env::var_os("USERPROFILE")?
    } else {
        std::env::var_os("HOME")?
    };
    let base = PathBuf::from(home).join(".orca").join("bots");
    let entries = fs::read_dir(&base).ok()?;
    let lower = bot_name.to_lowercase();
    let mut fallback = None;
    for entry in entries.flatten() {
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let manifest = dir.join("bot.json");
        if let Ok(raw) = fs::read_to_string(&manifest) {
            if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                if let Some(name) = val.get("name").and_then(|v| v.as_str()) {
                    if name.eq_ignore_ascii_case(bot_name) {
                        return Some(dir);
                    }
                }
            }
        }
        if fallback.is_none()
            && dir.file_name().map(|n| n.to_string_lossy().to_lowercase()) == Some(lower.clone())
            && dir.join("SOUL.md").exists()
        {
            fallback = Some(dir);
        }
    }
    fallback
}

/// 主入口：按当前模式同步目标 Bot（`bot:<name>`）的 SOUL 约定块。
/// backend / transport 取值与 config 一致（cli_orchestration|cli_terminal|http；mail|direct）。
pub fn sync_delivery_soul(
    bot_target: &str,
    backend: &str,
    transport: &str,
    group_collab: bool,
) -> Result<SoulSyncOutcome> {
    let _guard = SOUL_LOCK.lock().unwrap_or_else(|e|e.into_inner());
    let bot_name = bot_target
        .strip_prefix("bot:")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            BridgeError::Internal(format!("SOUL 同步仅支持 bot:<名称> 目标，收到: {bot_target}"))
        })?
        .to_string();

    let mode = if backend == "cli_terminal" {
        "cli_terminal".to_string()
    } else if group_collab {
        "group".to_string()
    } else if backend == "cli_orchestration" && transport == "mail" {
        "mail".to_string()
    } else {
        "direct".to_string()
    };

    let block = delivery_block(backend, transport, &bot_name, group_collab);
    if block.is_none() {
        // 终端直连模式不涉及 Bot；若目标不是 bot: 也直接跳过
        if let Some(dir) = find_bot_home_dir(&bot_name) {
            let soul_path = dir.join("SOUL.md");
            if soul_path.exists() {
                let content = fs::read_to_string(&soul_path)?;
                if let Some(new) = upsert_block(&content, None) {
                    replace_soul(&soul_path, &content, &new)?;
                    return Ok(SoulSyncOutcome {
                        bot: bot_name,
                        mode,
                        soul_path: Some(soul_path),
                        changed: true,
                        skipped: None,
                    });
                }
                return Ok(SoulSyncOutcome {
                    bot: bot_name,
                    mode,
                    soul_path: Some(soul_path),
                    changed: false,
                    skipped: None,
                });
            }
        }
        return Ok(SoulSyncOutcome {
            bot: bot_name,
            mode,
            soul_path: None,
            changed: false,
            skipped: Some("未找到该 Bot 的 SOUL.md，跳过".to_string()),
        });
    }

    let dir = find_bot_home_dir(&bot_name).ok_or_else(|| {
        BridgeError::Internal(format!("未在 ~/.orca/bots 下找到 Bot「{bot_name}」的主目录"))
    })?;
    let soul_path = dir.join("SOUL.md");
    let content = if soul_path.exists() {
        fs::read_to_string(&soul_path)?
    } else {
        String::new()
    };
    if let Some(new) = upsert_block(&content, block.as_deref()) {
        replace_soul(&soul_path, &content, &new)?;
        return Ok(SoulSyncOutcome {
            bot: bot_name,
            mode,
            soul_path: Some(soul_path),
            changed: true,
            skipped: None,
        });
    }
    Ok(SoulSyncOutcome {
        bot: bot_name,
        mode,
        soul_path: Some(soul_path),
        changed: false,
        skipped: None,
    })
}

pub(crate) static SOUL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Caller holds SOUL_LOCK for the complete read/merge/replace operation.
pub(crate) fn replace_soul(path: &Path, expected: &str, content: &str) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind, Write};
    let conflict = || Error::new(ErrorKind::AlreadyExists, "SOUL 已被其他程序修改，请刷新后重试");
    if path.is_symlink() { return Err(conflict()); }
    let exists = path.try_exists()?;
    if exists {
        if fs::read_to_string(path)? != expected { return Err(conflict()); }
        if expected == content { return Ok(()); }
        let first = path.with_file_name("SOUL.md.bak");
        let backup = if first.try_exists()? {
            path.with_file_name(format!("SOUL.md.{}.bak",uuid::Uuid::new_v4()))
        } else { first };
        let mut file = fs::OpenOptions::new().create_new(true).write(true).open(&backup)?;
        crate::setup::set_private_permissions(&backup);
        file.write_all(expected.as_bytes())?;
        file.sync_all()?;
    } else if !expected.is_empty() { return Err(conflict()); }
    let temp = path.with_file_name(format!(".SOUL.{}.tmp", uuid::Uuid::new_v4()));
    let mut file = fs::OpenOptions::new().create_new(true).write(true).open(&temp)?;
    crate::setup::set_private_permissions(&temp);
    let result = (|| {
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        drop(file);
        if path.try_exists()? != exists || (exists && fs::read_to_string(path)? != expected) {
            return Err(conflict());
        }
        fs::rename(&temp,path)
    })();
    if result.is_err() { let _ = fs::remove_file(temp); }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflicts_keep_user_changes_and_earlier_backups() {
        let dir=tempfile::tempdir().unwrap();
        let path=dir.path().join("SOUL.md");
        replace_soul(&path,"","first").unwrap();
        replace_soul(&path,"first","second").unwrap();
        assert!(replace_soul(&path,"first","lost").is_err());
        replace_soul(&path,"second","third").unwrap();
        assert_eq!(fs::read_to_string(dir.path().join("SOUL.md.bak")).unwrap(),"first");
        assert_eq!(fs::read_to_string(&path).unwrap(),"third");
        assert!(upsert_block(&format!("{BLOCK_END}{BLOCK_BEGIN}"),Some("x")).is_none());
    }

    #[test]
    fn upsert_inserts_block_into_empty_soul() {
        let block = delivery_block("cli_orchestration", "mail", "no2", false).unwrap();
        let new = upsert_block("# no2\n\n简介", Some(&block)).unwrap();
        assert!(new.contains(BLOCK_BEGIN));
        assert!(new.contains(BLOCK_END));
        assert!(new.starts_with("# no2"));
        assert!(new.contains("agent mail"));
    }

    #[test]
    fn upsert_is_idempotent() {
        let block = delivery_block("cli_orchestration", "mail", "no2", false).unwrap();
        let once = upsert_block("# no2", Some(&block)).unwrap();
        assert!(upsert_block(&once, Some(&block)).is_none());
    }

    #[test]
    fn upsert_replaces_old_mode_block() {
        let mail = delivery_block("cli_orchestration", "mail", "no2", false).unwrap();
        let direct = delivery_block("cli_orchestration", "direct", "no2", false).unwrap();
        let with_mail = upsert_block("# no2", Some(&mail)).unwrap();
        let switched = upsert_block(&with_mail, Some(&direct)).unwrap();
        assert!(switched.contains("Direct 直连"));
        assert!(!switched.contains("Mail 群协作"));
        assert_eq!(switched.matches(BLOCK_BEGIN).count(), 1);
    }

    #[test]
    fn upsert_removes_block_when_none() {
        let mail = delivery_block("cli_orchestration", "mail", "no2", false).unwrap();
        let with_mail = upsert_block("# no2\n\n简介", Some(&mail)).unwrap();
        let removed = upsert_block(&with_mail, None).unwrap();
        assert!(!removed.contains(BLOCK_BEGIN));
        assert!(removed.contains("# no2"));
        assert!(removed.contains("简介"));
        assert!(upsert_block(&removed, None).is_none());
    }

    #[test]
    fn terminal_mode_has_no_block() {
        assert!(delivery_block("cli_terminal", "mail", "no2", false).is_none());
    }

    #[test]
    fn group_collab_enables_automation_for_both_modes() {
        let mail = delivery_block("cli_orchestration", "mail", "no2", true).unwrap();
        let direct = delivery_block("cli_orchestration", "direct", "no2", true).unwrap();
        // 群协作开启时，两种模式都含群 automation 指令
        assert!(mail.contains("automations create"));
        assert!(mail.contains("runs-in"));
        assert!(direct.contains("automations create"));
        assert!(direct.contains("runs-in"));
        // mail 回传走 orchestration reply，direct 走本会话回复
        assert!(mail.contains("orchestration reply"));
        assert!(direct.contains("agent wait / read"));
        assert!(!direct.contains("orchestration reply --id <桥接消息 id>"));
    }

    #[test]
    fn group_collab_off_keeps_private_behavior() {
        let direct = delivery_block("cli_orchestration", "direct", "no2", false).unwrap();
        assert!(!direct.contains("automations create"));
        assert!(direct.contains("不要往群里转发"));
    }

    #[test]
    fn verify_rules_forbid_internal_db_access() {
        // 群协作块与 mail 私聊块都必须包含「验证只走官方 CLI + 禁止直读内部数据库」规则
        for (backend, transport, collab) in [
            ("cli_orchestration", "mail", true),
            ("cli_orchestration", "direct", true),
            ("cli_orchestration", "mail", false),
        ] {
            let block = delivery_block(backend, transport, "no2", collab).unwrap();
            assert!(block.contains("禁止用 python / sqlite"), "block for {backend}/{transport}/{collab}");
            assert!(block.contains("orchestration.db"), "block for {backend}/{transport}/{collab}");
            assert!(block.contains("automations runs --id"), "block for {backend}/{transport}/{collab}");
            assert!(block.contains("agent read --id"), "block for {backend}/{transport}/{collab}");
        }
        // direct 私聊直答块不涉及群/协作验证，不加该规则
        let direct = delivery_block("cli_orchestration", "direct", "no2", false).unwrap();
        assert!(!direct.contains("禁止用 python / sqlite"));
    }

    #[test]
    fn incomplete_markers_are_left_alone() {
        let soul = format!("# a\n{BLOCK_BEGIN}\nno end marker");
        assert!(upsert_block(&soul, Some("x")).is_none());
    }
}
