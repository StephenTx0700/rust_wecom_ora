use crate::error::{BridgeError, Result};
use crate::wecom::pair::PairedBotCredentials;
use serde::Deserialize;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use toml_edit::{value, DocumentMut, Item, Table};

/// 首次启动向导提交的绑定参数（Web 向导与 GPUI 原生窗口共用）
#[derive(Debug, Clone, Deserialize)]
pub struct SetupSubmission {
    pub orca_backend: Option<String>,
    pub orca_cli_bin: Option<String>,
    pub orca_terminal: Option<String>,
    pub orchestration_from: Option<String>,
    pub bot_name: Option<String>,
    pub group_trigger: Option<String>,
    pub group_isolation: Option<String>,
    pub bot_id: Option<String>,
    pub bot_secret: Option<String>,
}

/// 运行时热更新配置补丁（由本机管理 API / Orca 插件面板提交，保留原有注释写回 config.toml）
#[derive(Debug, Clone, Default)]
pub struct RuntimePrefsPatch {
    pub bot_name: Option<String>,
    pub group_trigger: Option<String>,
    pub group_isolation: Option<String>,
    pub backend: Option<String>,
    pub default_terminal: Option<String>,
    pub orchestration_from: Option<String>,
    /// —— 以下为全局 `[orca]` 直投 prompt 相关字段（A 档）——
    pub system_prompt: Option<String>,
    pub context_dir: Option<String>,
    pub safety_mode: Option<String>,
    pub reply_transport: Option<String>,
    pub bridge_directives: Option<bool>,
    pub followups_enabled: Option<bool>,
    pub aggregate_turn_replies: Option<bool>,
    pub group_collab: Option<bool>,
    pub reply_context_messages: Option<usize>,
    pub reply_context_max_chars: Option<usize>,
    pub output_dir: Option<String>,
    pub wait_timeout_ms: Option<u64>,
}

/// 判断是否需要自动弹出首次启动向导：
/// - `config.toml` 不存在；或
/// - 未配置有效 `wecom_ws` 凭证且未启用自建应用回调。
pub fn needs_initial_setup(cfg_path: &Path) -> bool {
    if !cfg_path.exists() {
        return true;
    }
    let Ok(raw) = fs::read_to_string(cfg_path) else {
        return true;
    };
    let Ok(val) = raw.parse::<toml::Value>() else {
        return true;
    };

    let multi_ok = val
        .get("wecom_accounts")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter().any(|acct| {
                let enabled = acct.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
                if !enabled {
                    return false;
                }
                let ws_ok = acct
                    .get("ws")
                    .map(|ws| {
                        let e = ws.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                        let bid = ws.get("bot_id").and_then(|v| v.as_str()).unwrap_or("");
                        let sec = ws.get("secret").and_then(|v| v.as_str()).unwrap_or("");
                        e && !bid.trim().is_empty() && !sec.trim().is_empty()
                    })
                    .unwrap_or(false);
                let cb_ok = acct
                    .get("callback")
                    .and_then(|cb| cb.get("enabled"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                ws_ok || cb_ok
            })
        })
        .unwrap_or(false);

    if multi_ok {
        return false;
    }

    let ws_ok = val
        .get("wecom_ws")
        .map(|ws| {
            let enabled = ws.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
            let bid = ws.get("bot_id").and_then(|v| v.as_str()).unwrap_or("");
            let sec = ws.get("secret").and_then(|v| v.as_str()).unwrap_or("");
            enabled && !bid.trim().is_empty() && !sec.trim().is_empty()
        })
        .unwrap_or(false);

    let cb_ok = val
        .get("wecom_callback")
        .and_then(|cb| cb.get("enabled"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    !ws_ok && !cb_ok
}

/// 串行化本进程内对 `config.toml` 的「读-改-写」操作，避免并发请求互相覆盖。
/// 注意：不可在已持有该锁时递归调用同样会加锁的函数；也不得跨 `.await` 持有。
pub fn config_write_lock() -> &'static std::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
}

/// 原子保存首次启动向导配置（保留原有注释，并设置 Unix 0600 权限）
pub fn save_wizard_config(
    cfg_path: &Path,
    submission: &SetupSubmission,
    paired_creds: Option<&PairedBotCredentials>,
) -> Result<()> {
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let base_template = if cfg_path.exists() {
        fs::read_to_string(cfg_path)?
    } else {
        DEFAULT_STARTER_TOML.to_string()
    };

    let rendered = apply_wizard_config_str(&base_template, submission, paired_creds)?;
    atomic_write_private(cfg_path, &rendered)
}

pub fn apply_wizard_config_str(
    input: &str,
    submission: &SetupSubmission,
    paired_creds: Option<&PairedBotCredentials>,
) -> Result<String> {
    let mut doc: DocumentMut = input
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;

    let cb_already_enabled = doc
        .get("wecom_callback")
        .and_then(|cb| cb.get("enabled"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    doc["mode"] = value(if cb_already_enabled { "dual" } else { "ws_bot" });
    if let Some(ref name) = submission.bot_name {
        if !name.trim().is_empty() {
            doc["bot_name"] = value(name.trim());
        }
    }
    if let Some(ref trigger) = submission.group_trigger {
        if trigger == "mention_only" || trigger == "always" {
            doc["group_trigger"] = value(trigger.as_str());
        }
    }

    ensure_table(&mut doc, "session");
    if let Some(ref iso) = submission.group_isolation {
        if iso == "per_user" || iso == "shared_room" {
            doc["session"]["group_isolation"] = value(iso.as_str());
        }
    }

    ensure_table(&mut doc, "orca");
    let backend = submission
        .orca_backend
        .as_deref()
        .filter(|b| matches!(*b, "cli_terminal" | "cli_orchestration" | "http"))
        .unwrap_or("cli_terminal");
    doc["orca"]["backend"] = value(backend);
    if let Some(ref cli) = submission.orca_cli_bin {
        if !cli.trim().is_empty() {
            doc["orca"]["cli_bin"] = value(cli.trim());
        }
    }
    doc["orca"]["default_terminal"] = value(
        submission
            .orca_terminal
            .as_deref()
            .unwrap_or("")
            .trim(),
    );
    if let Some(ref from_handle) = submission.orchestration_from {
        doc["orca"]["orchestration_from"] = value(from_handle.trim());
    }

    let manual_pair = submission
        .bot_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .zip(
            submission
                .bot_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        );

    let creds: Option<(&str, &str)> = if let Some((bid, sec)) = manual_pair {
        Some((bid, sec))
    } else {
        paired_creds
            .map(|c| (c.bot_id.trim(), c.secret.trim()))
            .filter(|(bid, sec)| !bid.is_empty() && !sec.is_empty())
    };

    if doc.get("wecom_accounts").is_none() && has_legacy_single_account_config(&doc) {
        // 存量旧版单账号配置：保持原有写回方式（顶层 [wecom_ws]），不做结构迁移。
        ensure_table(&mut doc, "wecom_ws");
        doc["wecom_ws"]["enabled"] = value(true);
        if let Some((bid, sec)) = creds {
            doc["wecom_ws"]["bot_id"] = value(bid);
            doc["wecom_ws"]["secret"] = value(sec);
        }
        return Ok(doc.to_string());
    }

    // 默认多账号结构：凭证与账号级设置写入 [[wecom_accounts]] 的 `main` 账号。
    let bot_name = doc
        .get("bot_name")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let backend = doc
        .get("orca")
        .and_then(|o| o.get("backend"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let default_terminal = doc
        .get("orca")
        .and_then(|o| o.get("default_terminal"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let orchestration_from = doc
        .get("orca")
        .and_then(|o| o.get("orchestration_from"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let group_trigger = doc
        .get("group_trigger")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let group_isolation = doc
        .get("session")
        .and_then(|o| o.get("group_isolation"))
        .and_then(|v| v.as_str())
        .map(str::to_string);

    let target_id = ensure_default_multi_account(&mut doc)?;
    let table = find_account_table_mut(&mut doc, &target_id)
        .ok_or_else(|| BridgeError::Config(format!("未找到账号 `{target_id}`")))?;
    table["enabled"] = value(true);
    if let Some(bn) = bot_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        table["bot_name"] = value(bn);
    }
    if let Some(be) = backend.as_deref() {
        table["backend"] = value(be);
    }
    if let Some(dt) = default_terminal.as_deref() {
        table["default_terminal"] = value(dt.trim());
    }
    if let Some(from_h) = orchestration_from.as_deref() {
        table["orchestration_from"] = value(from_h.trim());
    }
    if let Some(gt) = group_trigger.as_deref() {
        table["group_trigger"] = value(gt);
    }
    if let Some(gi) = group_isolation.as_deref() {
        table["group_isolation"] = value(gi);
    }
    if table.get("ws").and_then(|w| w.as_table()).is_none() {
        table.insert("ws", Item::Table(Table::new()));
    }
    let ws = table["ws"]
        .as_table_mut()
        .ok_or_else(|| BridgeError::Config(format!("账号 `{target_id}` 的 ws 不是合法 TOML 表")))?;
    ws["enabled"] = value(true);
    if let Some((bid, sec)) = creds {
        ws["bot_id"] = value(bid);
        ws["secret"] = value(sec);
    } else {
        if ws.get("bot_id").is_none() {
            ws["bot_id"] = value("");
        }
        if ws.get("secret").is_none() {
            ws["secret"] = value("");
        }
    }

    Ok(doc.to_string())
}

/// 将编排邮箱终端句柄固定写入 `config.toml` 的 `[orca] orchestration_from`（保留注释，原子替换，Unix 0600 权限）
pub fn persist_orchestration_from(cfg_path: &Path, handle: &str) -> Result<()> {
    let trimmed = handle.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = if cfg_path.exists() {
        fs::read_to_string(cfg_path)?
    } else {
        DEFAULT_STARTER_TOML.to_string()
    };
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    ensure_table(&mut doc, "orca");
    let current = doc["orca"]
        .get("orchestration_from")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if current == trimmed {
        return Ok(());
    }
    doc["orca"]["orchestration_from"] = value(trimmed);
    atomic_write_private(cfg_path, &doc.to_string())
}

/// 原子持久化运行期偏好设置到 `config.toml`（保留原有注释，设置 Unix 0600 权限）
fn apply_orca_fields(table: &mut Table, patch: &RuntimePrefsPatch) {
    if let Some(ref v) = patch.system_prompt {
        table["system_prompt"] = value(v);
    }
    if let Some(ref v) = patch.context_dir {
        table["context_dir"] = value(v);
    }
    if let Some(ref v) = patch.safety_mode {
        if matches!(v.as_str(), "full" | "read_only" | "confirm") {
            table["safety_mode"] = value(v.as_str());
        }
    }
    if let Some(ref v) = patch.reply_transport {
        if matches!(v.as_str(), "direct" | "mail") {
            table["reply_transport"] = value(v.as_str());
        }
    }
    if let Some(v) = patch.bridge_directives {
        table["bridge_directives"] = value(v);
    }
    if let Some(v) = patch.followups_enabled {
        table["followups_enabled"] = value(v);
    }
    if let Some(v) = patch.aggregate_turn_replies {
        table["aggregate_turn_replies"] = value(v);
    }
    if let Some(v) = patch.group_collab {
        table["group_collab"] = value(v);
    }
    if let Some(v) = patch.reply_context_messages {
        table["reply_context_messages"] = value(v as i64);
    }
    if let Some(v) = patch.reply_context_max_chars {
        table["reply_context_max_chars"] = value(v as i64);
    }
    if let Some(ref v) = patch.output_dir {
        table["output_dir"] = value(v);
    }
    if let Some(v) = patch.wait_timeout_ms {
        table["wait_timeout_ms"] = value(v as i64);
    }
}

/// Persist only file authorization policy. Running BridgeRouter config is immutable;
/// caller must explicitly restart before changes take effect.
pub(crate) fn persist_file_policy(cfg_path:&Path, edit:&crate::file_policy_settings::FilePolicyEdit) -> Result<()> {
    let _guard=config_write_lock().lock().unwrap_or_else(|e|e.into_inner());
    let existing=fs::read_to_string(cfg_path)?;
    let rendered=crate::file_policy_settings::apply_file_policy_edit(&existing,edit)?;
    atomic_write_private(cfg_path,&rendered)
}

pub fn persist_runtime_prefs(cfg_path: &Path, patch: &RuntimePrefsPatch) -> Result<()> {
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = if cfg_path.exists() {
        fs::read_to_string(cfg_path)?
    } else {
        DEFAULT_STARTER_TOML.to_string()
    };
    let rendered = apply_runtime_prefs_str(&existing, patch)?;
    atomic_write_private(cfg_path, &rendered)
}

pub fn apply_runtime_prefs_str(input: &str, patch: &RuntimePrefsPatch) -> Result<String> {
    let mut doc: DocumentMut = input
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;

    if let Some(ref name) = patch.bot_name {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            doc["bot_name"] = value(trimmed);
        }
    }
    if let Some(ref trigger) = patch.group_trigger {
        if trigger == "mention_only" || trigger == "always" {
            doc["group_trigger"] = value(trigger.as_str());
        }
    }
    if let Some(ref iso) = patch.group_isolation {
        if iso == "per_user" || iso == "shared_room" {
            ensure_table(&mut doc, "session");
            doc["session"]["group_isolation"] = value(iso.as_str());
        }
    }

    if patch.backend.is_some()
        || patch.default_terminal.is_some()
        || patch.orchestration_from.is_some()
    {
        ensure_table(&mut doc, "orca");
        if let Some(ref backend) = patch.backend {
            if matches!(backend.as_str(), "cli_terminal" | "cli_orchestration" | "http") {
                doc["orca"]["backend"] = value(backend.as_str());
            }
        }
        if let Some(ref term) = patch.default_terminal {
            doc["orca"]["default_terminal"] = value(term.trim());
        }
        if let Some(ref from_handle) = patch.orchestration_from {
            doc["orca"]["orchestration_from"] = value(from_handle.trim());
        }
    }

    ensure_table(&mut doc, "orca");
    apply_orca_fields(doc["orca"].as_table_mut().ok_or_else(|| BridgeError::Config("orca 必须为表".into()))?, patch);
    Ok(doc.to_string())
}

/// 持久化全局 `[orca]` 直投 prompt 相关字段（system_prompt / bridge_directives / followups 等）。
/// 这些字段不属于某个企微账号，统一写回顶层 `[orca]` 表，保留原有注释、原子写入 0600。
pub fn persist_orca_prefs(cfg_path: &Path, patch: &RuntimePrefsPatch) -> Result<()> {
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = if cfg_path.exists() {
        fs::read_to_string(cfg_path)?
    } else {
        DEFAULT_STARTER_TOML.to_string()
    };
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    ensure_table(&mut doc, "orca");
    apply_orca_fields(doc["orca"].as_table_mut().ok_or_else(|| BridgeError::Config("orca 必须为表".into()))?, patch);
    atomic_write_private(cfg_path, &doc.to_string())
}

/// 按企微账号 ID 持久化 `orchestration_from`（多账号写回对应 `[[wecom_accounts]]`，单账号写回 `[orca]`）
pub fn persist_account_orchestration_from(
    cfg_path: &Path,
    account_id: Option<&str>,
    handle: &str,
) -> Result<()> {
    let trimmed = handle.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let Some(acct_id) = account_id.filter(|id| !id.is_empty()) else {
        return persist_orchestration_from(cfg_path, trimmed);
    };
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    if !cfg_path.exists() {
        return Err(BridgeError::Config(format!(
            "config.toml 不存在，无法为账号 `{acct_id}` 固定 orchestration_from"
        )));
    }
    let existing = fs::read_to_string(cfg_path)?;
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    // 与 `persist_account_prefs` / `persist_account_ws_creds` 保持一致：找不到账号必须报错。
    // 静默 Ok(()) 会让「账号被改名/删除」的情况每次启动都重新创建邮箱终端、留下孤儿终端，
    // 而且调用方 `pin_sender_to_config` 只在 Err 时打 warn，静默成功等于完全无感。
    let Some(table) = find_account_table_mut(&mut doc, acct_id) else {
        return Err(BridgeError::Config(format!(
            "在 config.toml 的 [[wecom_accounts]] 中未找到账号 `{acct_id}`，orchestration_from 未写回"
        )));
    };
    let cur = table
        .get("orchestration_from")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if cur == trimmed {
        return Ok(());
    }
    table["orchestration_from"] = value(trimmed);
    atomic_write_private(cfg_path, &doc.to_string())
}

/// 按企微账号 ID 持久化运行期偏好设置（保留原有注释，原子写入 0600）
pub fn persist_account_prefs(
    cfg_path: &Path,
    account_id: Option<&str>,
    patch: &RuntimePrefsPatch,
) -> Result<()> {
    let Some(acct_id) = account_id.filter(|id| !id.is_empty()) else {
        return persist_runtime_prefs(cfg_path, patch);
    };
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = if cfg_path.exists() {
        fs::read_to_string(cfg_path)?
    } else {
        return Err(BridgeError::Config("config.toml 不存在".into()));
    };
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    let Some(table) = find_account_table_mut(&mut doc, acct_id) else {
        return Err(BridgeError::Config(format!(
            "在 config.toml 的 [[wecom_accounts]] 中未找到账号 `{acct_id}`"
        )));
    };
    if let Some(ref name) = patch.bot_name {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            table["bot_name"] = value(trimmed);
        }
    }
    if let Some(ref trigger) = patch.group_trigger {
        if trigger == "mention_only" || trigger == "always" {
            table["group_trigger"] = value(trigger.as_str());
        }
    }
    if let Some(ref iso) = patch.group_isolation {
        if iso == "per_user" || iso == "shared_room" {
            table["group_isolation"] = value(iso.as_str());
        }
    }
    if let Some(ref backend) = patch.backend {
        if matches!(backend.as_str(), "cli_terminal" | "cli_orchestration" | "http") {
            table["backend"] = value(backend.as_str());
        }
    }
    if let Some(ref term) = patch.default_terminal {
        table["default_terminal"] = value(term.trim());
    }
    if let Some(ref from_handle) = patch.orchestration_from {
        table["orchestration_from"] = value(from_handle.trim());
    }
    apply_orca_fields(table, patch);
    atomic_write_private(cfg_path, &doc.to_string())
}

/// 按企微账号 ID 写入扫码配对凭证（多账号写回对应 `[[wecom_accounts]].ws`，单账号写回 `[wecom_ws]`）
pub fn persist_account_ws_creds(
    cfg_path: &Path,
    account_id: Option<&str>,
    creds: &PairedBotCredentials,
) -> Result<()> {
    let legacy_default = account_id == Some("default") && !fs::read_to_string(cfg_path)?
        .parse::<DocumentMut>().map_err(|e| BridgeError::Config(e.to_string()))?
        .get("wecom_accounts").is_some_and(|v| v.is_array_of_tables());
    let Some(acct_id) = account_id.filter(|id| !id.is_empty() && !legacy_default) else {
        return crate::wecom::pair::write_credentials_to_toml(
            &cfg_path.display().to_string(),
            creds,
        );
    };
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = fs::read_to_string(cfg_path)?;
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    let target_bid = creds.bot_id.trim();
    if let Some(arr) = doc.get("wecom_accounts").and_then(|v| v.as_array_of_tables()) {
        for other in arr.iter() {
            let other_id = other
                .get("id")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("");
            if other_id == acct_id {
                continue;
            }
            let other_bid = other
                .get("ws")
                .and_then(|w| w.get("bot_id"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("");
            if !target_bid.is_empty() && other_bid == target_bid {
                return Err(BridgeError::Config(format!(
                    "bot_id `{target_bid}` 已被账号 `{other_id}` 使用，请勿重复绑定同一凭证"
                )));
            }
        }
    }
    let Some(table) = find_account_table_mut(&mut doc, acct_id) else {
        return Err(BridgeError::Config(format!(
            "在 config.toml 的 [[wecom_accounts]] 中未找到账号 `{acct_id}`"
        )));
    };
    if table.get("ws").is_none() {
        table.insert("ws", Item::Table(Table::new()));
    }
    let ws = table["ws"]
        .as_table_mut()
        .ok_or_else(|| BridgeError::Config(format!("账号 `{acct_id}` 的 ws 不是合法 TOML 表")))?;
    ws["enabled"] = value(true);
    ws["bot_id"] = value(target_bid);
    ws["secret"] = value(creds.secret.trim());
    atomic_write_private(cfg_path, &doc.to_string())
}

/// 新增一个多账号 `[[wecom_accounts]]` 条目（若当前仍为旧版单账号配置，自动把现有账号无损迁移为第一项 `main`）
pub fn persist_add_account(
    cfg_path: &Path,
    account_id: &str,
    bot_name: &str,
    default_terminal: &str,
    creds: &PairedBotCredentials,
) -> Result<Option<String>> {
    let id = account_id.trim();
    if !crate::config::is_valid_account_id(id) {
        return Err(BridgeError::Config(format!(
            "账号 ID `{id}` 非法（需 1..=32 位字母/数字/_/-，不能以 `-` 开头或为 default/dm/group）"
        )));
    }
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = if cfg_path.exists() {
        fs::read_to_string(cfg_path)?
    } else {
        DEFAULT_STARTER_TOML.to_string()
    };
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;

    let mut migrated_id: Option<String> = None;
    if doc.get("wecom_accounts").is_none() {
        let mut arr = toml_edit::ArrayOfTables::new();
        let mode = doc
            .get("mode")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("ws_bot");
        let mode_allows_ws = matches!(mode, "ws_bot" | "dual");
        let mode_allows_cb = matches!(mode, "callback" | "dual");

        let legacy_ws_tbl = doc.get("wecom_ws").and_then(|i| i.as_table()).filter(|t| {
            let enabled = t.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
            let bid = t.get("bot_id").and_then(|v| v.as_str()).unwrap_or("").trim();
            let sec = t.get("secret").and_then(|v| v.as_str()).unwrap_or("").trim();
            mode_allows_ws && enabled && !bid.is_empty() && !sec.is_empty()
        });
        let legacy_cb_tbl = doc.get("wecom_callback").and_then(|i| i.as_table()).filter(|t| {
            let enabled = t.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
            let corp_id = t.get("corp_id").and_then(|v| v.as_str()).unwrap_or("").trim();
            let corp_sec = t
                .get("corp_secret")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            let token = t.get("token").and_then(|v| v.as_str()).unwrap_or("").trim();
            let aes = t
                .get("encoding_aes_key")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            mode_allows_cb
                && enabled
                && !corp_id.is_empty()
                && !corp_sec.is_empty()
                && !token.is_empty()
                && !aes.is_empty()
        });

        let migrated_ws = legacy_ws_tbl.is_some();
        let migrated_cb = legacy_cb_tbl.is_some();

        if migrated_ws || migrated_cb {
            let mut first = Table::new();
            let first_id = if id == "main" { "primary" } else { "main" };
            first["id"] = value(first_id);
            first["enabled"] = value(true);
            // 沿用旧版 `wecom` session/route/dedup key 前缀，使迁移前的会话历史、
            // `/use` 路由记忆与在途 MsgId 去重记录继续命中，SQLite 中无需改名。
            first["session_key_legacy"] = value(true);
            if let Some(bn) = doc.get("bot_name").and_then(|v| v.as_str()) {
                first["bot_name"] = value(bn);
            }
            if let Some(dt) = doc
                .get("orca")
                .and_then(|o| o.get("default_terminal"))
                .and_then(|v| v.as_str())
            {
                first["default_terminal"] = value(dt);
            }
            if let Some(from_h) = doc
                .get("orca")
                .and_then(|o| o.get("orchestration_from"))
                .and_then(|v| v.as_str())
            {
                if !from_h.trim().is_empty() {
                    first["orchestration_from"] = value(from_h);
                }
            }
            if let Some(be) = doc
                .get("orca")
                .and_then(|o| o.get("backend"))
                .and_then(|v| v.as_str())
            {
                first["backend"] = value(be);
            }
            // 注意：不能直接 clone 旧表。toml_edit 序列化时按 Table 记录的原始 position 排序输出，
            // 克隆会把旧 `[wecom_ws]` 在文件靠前的位置一并带过来，导致 `[wecom_accounts.ws]`
            // 被输出到 `[[wecom_accounts]]` 之前，生成非法 TOML。这里重建为无位置信息的新表。
            if let Some(ws_tbl) = legacy_ws_tbl {
                first.insert("ws", Item::Table(clone_table_without_position(ws_tbl)));
            }
            if let Some(cb_tbl) = legacy_cb_tbl {
                first.insert(
                    "callback",
                    Item::Table(clone_table_without_position(cb_tbl)),
                );
            }
            arr.push(first);
            migrated_id = Some(first_id.to_string());
        }
        doc.insert("wecom_accounts", Item::ArrayOfTables(arr));

        // 迁移完成后剥离顶层表中「已迁移」的凭证键并显式置 enabled = false。
        // 只删凭证、不删整表：`[wecom_ws].pair_base_url / pair_source` 与
        // `[wecom_callback].api_base_url` 仍被 admin.rs / main.rs 读取，删掉会破坏扫码配对与发送。
        // 置 enabled = false 是为了将来删除 [[wecom_accounts]] 时明确报错，
        // 而不是让旧凭证静默复活。
        if migrated_ws {
            strip_migrated_legacy_credentials(doc.get_mut("wecom_ws"), &["bot_id", "secret"]);
        }
        if migrated_cb {
            strip_migrated_legacy_credentials(
                doc.get_mut("wecom_callback"),
                &[
                    "corp_id",
                    "agent_id",
                    "corp_secret",
                    "token",
                    "encoding_aes_key",
                ],
            );
        }
    }

    let arr = doc["wecom_accounts"]
        .as_array_of_tables_mut()
        .ok_or_else(|| BridgeError::Config("wecom_accounts 不是合法的 TOML 数组表".into()))?;
    let target_bid = creds.bot_id.trim();
    for existing_tbl in arr.iter() {
        let existing_id = existing_tbl
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if existing_id == id {
            return Err(BridgeError::Config(format!("账号 ID `{id}` 已存在")));
        }
        let existing_bid = existing_tbl
            .get("ws")
            .and_then(|w| w.get("bot_id"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if !target_bid.is_empty() && existing_bid == target_bid {
            return Err(BridgeError::Config(format!(
                "bot_id `{target_bid}` 已被账号 `{existing_id}` 使用，请勿重复绑定同一凭证"
            )));
        }
    }

    let mut tbl = Table::new();
    tbl["id"] = value(id);
    tbl["enabled"] = value(true);
    let trimmed_bn = bot_name.trim();
    if !trimmed_bn.is_empty() {
        tbl["bot_name"] = value(trimmed_bn);
    }
    let dt = default_terminal.trim();
    tbl["default_terminal"] = value(dt);
    let backend = if dt.starts_with("bot:") || dt.starts_with("chat:") {
        "cli_orchestration"
    } else {
        "cli_terminal"
    };
    tbl["backend"] = value(backend);
    tbl["orchestration_from"] = value("");

    let mut ws = Table::new();
    ws["enabled"] = value(true);
    ws["bot_id"] = value(creds.bot_id.trim());
    ws["secret"] = value(creds.secret.trim());
    tbl.insert("ws", Item::Table(ws));
    arr.push(tbl);

    // 自动迁移会改写顶层配置（剥离凭证、置 enabled=false），并使既有 session_key /
    // route_key 前缀从 `wecom:` 变为 `wecom:<id>:`，属于不易回退的改写。
    // 写盘前先留一份 0600 备份，便于需要时人工还原。
    if migrated_id.is_some() && cfg_path.exists() {
        backup_config_file(cfg_path)?;
    }

    atomic_write_private(cfg_path, &doc.to_string())?;
    Ok(migrated_id)
}

/// 迁移到 `[[wecom_accounts]]` 后，移除顶层表中已迁移的凭证键并显式置 `enabled = false`。
///
/// 只移除 `credential_keys` 指定的键，其余非凭证项保持原样，避免破坏仍被读取的
/// `pair_base_url` / `pair_source` / `api_base_url` / `url` / `callback_path` 等配置。
fn strip_migrated_legacy_credentials(item: Option<&mut Item>, credential_keys: &[&str]) {
    let Some(item) = item else { return };
    let Some(tbl) = item.as_table_mut() else { return };
    for key in credential_keys {
        tbl.remove(key);
    }
    tbl["enabled"] = value(false);
}

/// 备份当前 `config.toml` 为同目录的 `config.toml.bak`（0600），返回备份路径。
///
/// 固定文件名即可：迁移只在 `[[wecom_accounts]]` 首次出现时发生一次，
/// 重复触发意味着用户手工删除过该数组，此时覆盖旧备份仍然是「最近一次迁移前」的状态。
fn backup_config_file(cfg_path: &Path) -> Result<PathBuf> {
    let bak = cfg_path.with_extension("toml.bak");
    fs::copy(cfg_path, &bak)?;
    set_private_permissions(&bak);
    Ok(bak)
}

/// 复制一张表及其嵌套子表，但不保留原表在文档中的 `position`，
/// 避免序列化时被排到所属 `[[wecom_accounts]]` 之前。键顺序与键/表注释保持不变。
fn clone_table_without_position(src: &Table) -> Table {
    let mut out = Table::new();
    out.set_implicit(src.is_implicit());
    out.set_dotted(src.is_dotted());
    *out.decor_mut() = src.decor().clone();
    for (key, item) in src.iter() {
        let cloned = clone_item_without_position(item);
        match src.get_key_value(key) {
            Some((k, _)) => {
                out.insert_formatted(k, cloned);
            }
            None => {
                out.insert(key, cloned);
            }
        }
    }
    out
}

fn clone_item_without_position(item: &Item) -> Item {
    match item {
        Item::Table(t) => Item::Table(clone_table_without_position(t)),
        Item::ArrayOfTables(arr) => {
            let mut out = toml_edit::ArrayOfTables::new();
            for t in arr.iter() {
                out.push(clone_table_without_position(t));
            }
            Item::ArrayOfTables(out)
        }
        other => other.clone(),
    }
}

fn table_str<'a>(tbl: &'a Table, key: &str) -> &'a str {
    tbl.get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("")
}

/// 判断文档是否仍是「已配置过的旧版单账号」结构（没有 `wecom_accounts`，
/// 且顶层 `[wecom_ws]` 有凭证或 `[wecom_callback]` 已启用）。
/// 这类配置继续按旧版方式读写，保持向后兼容；其余情况一律使用 `[[wecom_accounts]]`。
fn has_legacy_single_account_config(doc: &DocumentMut) -> bool {
    let ws_creds = doc
        .get("wecom_ws")
        .and_then(|i| i.as_table())
        .map(|t| !table_str(t, "bot_id").is_empty() && !table_str(t, "secret").is_empty())
        .unwrap_or(false);
    let cb_enabled = doc
        .get("wecom_callback")
        .and_then(|i| i.as_table())
        .map(|t| t.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false))
        .unwrap_or(false);
    ws_creds || cb_enabled
}

/// 确保文档使用 `[[wecom_accounts]]` 结构，并返回默认写入目标账号 ID：
/// 优先 `main`，否则取第一个账号；数组为空时新建 `main`。
///
/// 若文档原本没有 `wecom_accounts`，会新建数组，并把顶层 `[wecom_ws]` / `[wecom_callback]`
/// 中的凭证键移除、`enabled` 置为 false（`pair_base_url` / `api_base_url` 等公共项保留）。
fn ensure_default_multi_account(doc: &mut DocumentMut) -> Result<String> {
    if doc.get("wecom_accounts").is_none() {
        doc.insert(
            "wecom_accounts",
            Item::ArrayOfTables(toml_edit::ArrayOfTables::new()),
        );
        strip_migrated_legacy_credentials(doc.get_mut("wecom_ws"), &["bot_id", "secret"]);
        strip_migrated_legacy_credentials(
            doc.get_mut("wecom_callback"),
            &[
                "corp_id",
                "agent_id",
                "corp_secret",
                "token",
                "encoding_aes_key",
            ],
        );
    }
    let arr = doc["wecom_accounts"]
        .as_array_of_tables_mut()
        .ok_or_else(|| BridgeError::Config("wecom_accounts 不是合法的 TOML 数组表".into()))?;
    let ids: Vec<String> = arr
        .iter()
        .map(|t| table_str(t, "id").to_string())
        .collect();
    if let Some(id) = ids.iter().find(|id| id.as_str() == "main") {
        return Ok(id.clone());
    }
    if let Some(id) = ids.iter().find(|id| !id.is_empty()) {
        return Ok(id.clone());
    }
    let mut main = Table::new();
    main["id"] = value("main");
    main["enabled"] = value(true);
    arr.push(main);
    Ok("main".to_string())
}

/// 将扫码配对得到的凭证写入「默认账号」：
/// - 已有 `[[wecom_accounts]]`：写入 `main`（不存在 `main` 时写入第一个账号）；
/// - 没有 `wecom_accounts` 但是已配置的旧版单账号：继续写顶层 `[wecom_ws]`（向后兼容）；
/// - 其余情况（文件不存在 / 尚无任何凭证）：创建 `[[wecom_accounts]]` 的 `main` 账号并写入。
pub fn persist_default_ws_creds(cfg_path: &Path, creds: &PairedBotCredentials) -> Result<String> {
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = if cfg_path.exists() {
        fs::read_to_string(cfg_path)?
    } else {
        DEFAULT_STARTER_TOML.to_string()
    };
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    if doc.get("wecom_accounts").is_none() && has_legacy_single_account_config(&doc) {
        crate::wecom::pair::write_credentials_to_toml_unlocked(
            &cfg_path.display().to_string(),
            creds,
        )?;
        return Ok("default".to_string());
    }
    let target_id = ensure_default_multi_account(&mut doc)?;
    let table = find_account_table_mut(&mut doc, &target_id)
        .ok_or_else(|| BridgeError::Config(format!("未找到账号 `{target_id}`")))?;
    if table.get("ws").and_then(|w| w.as_table()).is_none() {
        table.insert("ws", Item::Table(Table::new()));
    }
    let ws = table["ws"]
        .as_table_mut()
        .ok_or_else(|| BridgeError::Config(format!("账号 `{target_id}` 的 ws 不是合法 TOML 表")))?;
    ws["enabled"] = value(true);
    ws["bot_id"] = value(creds.bot_id.trim());
    ws["secret"] = value(creds.secret.trim());
    atomic_write_private(cfg_path, &doc.to_string())?;
    Ok(target_id)
}

/// `bind-orca` 使用：若配置采用（或应采用）`[[wecom_accounts]]` 结构，
/// 将 backend / default_terminal / orchestration_from 同步写入默认账号，返回该账号 ID。
/// 旧版单账号配置返回 `Ok(None)`，不做任何改动。
pub fn bind_default_account_orca(
    doc: &mut DocumentMut,
    backend: &str,
    terminal_handle: Option<&str>,
    from_handle: Option<&str>,
) -> Result<Option<String>> {
    if doc.get("wecom_accounts").is_none() && has_legacy_single_account_config(doc) {
        return Ok(None);
    }
    let target_id = ensure_default_multi_account(doc)?;
    let table = find_account_table_mut(doc, &target_id)
        .ok_or_else(|| BridgeError::Config(format!("未找到账号 `{target_id}`")))?;
    table["backend"] = value(backend);
    if let Some(handle) = terminal_handle {
        table["default_terminal"] = value(handle.trim());
    }
    if let Some(from_h) = from_handle {
        table["orchestration_from"] = value(from_h.trim());
    }
    Ok(Some(target_id))
}

/// 写盘前校验内容是合法 TOML，防止任何非法配置落盘。
pub fn validate_toml_before_write(content: &str) -> Result<()> {
    toml::from_str::<toml::Value>(content)
        .map(|_| ())
        .map_err(|e| {
            BridgeError::Config(format!(
                "写盘前 TOML 校验失败，已拒绝写入 config.toml（原文件保持不变）: {e}"
            ))
        })
}

/// 面板停用旧版单账号时，记录停用前各通道的 enabled，便于重新启用时原样恢复。
const LEGACY_RESTORE_KEY: &str = "panel_restore_enabled";

fn legacy_channel_enabled(doc: &DocumentMut, name: &str) -> Option<bool> {
    let t = doc.get(name)?.as_table()?;
    Some(t.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false))
}

fn legacy_channel_has_creds(doc: &DocumentMut, name: &str) -> bool {
    let Some(t) = doc.get(name).and_then(|i| i.as_table()) else {
        return false;
    };
    let nonempty = |k: &str| {
        t.get(k)
            .and_then(|v| v.as_str())
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
    };
    if name == "wecom_ws" {
        nonempty("bot_id") && nonempty("secret")
    } else {
        nonempty("corp_id") && nonempty("corp_secret") && nonempty("token") && nonempty("encoding_aes_key")
    }
}

fn set_legacy_enabled(doc: &mut DocumentMut, enabled: bool) -> Result<()> {
    let has_ws = doc.get("wecom_ws").and_then(|i| i.as_table()).is_some();
    let has_cb = doc.get("wecom_callback").and_then(|i| i.as_table()).is_some();
    if !has_ws && !has_cb {
        return Err(BridgeError::Config(
            "旧版单账号配置中未找到 [wecom_ws] 或 [wecom_callback]，无法切换启用状态".into(),
        ));
    }
    if !enabled {
        for name in ["wecom_ws", "wecom_callback"] {
            let Some(prev) = legacy_channel_enabled(doc, name) else {
                continue;
            };
            let tbl = doc[name].as_table_mut().expect("table checked above");
            // 已经停用时不覆盖之前记录的恢复值
            if prev {
                tbl[LEGACY_RESTORE_KEY] = value(true);
            }
            tbl["enabled"] = value(false);
        }
        return Ok(());
    }
    let mut restored_any = false;
    let mut has_marker = false;
    for name in ["wecom_ws", "wecom_callback"] {
        let Some(tbl) = doc.get_mut(name).and_then(|i| i.as_table_mut()) else {
            continue;
        };
        if let Some(prev) = tbl.get(LEGACY_RESTORE_KEY).and_then(|v| v.as_bool()) {
            has_marker = true;
            tbl.remove(LEGACY_RESTORE_KEY);
            tbl["enabled"] = value(prev);
            restored_any |= prev;
        }
    }
    if !has_marker {
        for name in ["wecom_ws", "wecom_callback"] {
            if legacy_channel_has_creds(doc, name) {
                if let Some(tbl) = doc.get_mut(name).and_then(|i| i.as_table_mut()) {
                    tbl["enabled"] = value(true);
                    restored_any = true;
                }
            }
        }
    }
    if !restored_any {
        return Err(BridgeError::Config(
            "旧版单账号没有可恢复的接入通道（缺少 ws / callback 凭证），请先完成扫码绑定或填写凭证".into(),
        ));
    }
    Ok(())
}

/// 切换某个企微账号的启用状态并写回 config.toml（保留注释与其他字段，0600 原子写入）。
///
/// - 多账号模式：在 `[[wecom_accounts]]` 中找到 `id == account_id` 的表项写入 `enabled = <bool>`；
/// - 旧版单账号模式（没有 `[[wecom_accounts]]`）：仅接受 `account_id == "default"`，
///   切换顶层 `[wecom_ws].enabled` / `[wecom_callback].enabled`，停用时记录原状态以便恢复。
///
/// 返回 `Ok(true)` 表示命中多账号条目，`Ok(false)` 表示旧版单账号。
pub fn persist_set_account_enabled(cfg_path: &Path, account_id: &str, enabled: bool) -> Result<bool> {
    let id = account_id.trim();
    if id.is_empty() {
        return Err(BridgeError::Config("account_id 不能为空".into()));
    }
    let _guard = config_write_lock().lock().unwrap_or_else(|e| e.into_inner());
    let existing = fs::read_to_string(cfg_path)
        .map_err(|e| BridgeError::Config(format!("读取 config.toml 失败: {e}")))?;
    let mut doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;

    let multi = doc
        .get("wecom_accounts")
        .and_then(|i| i.as_array_of_tables())
        .map(|a| !a.is_empty())
        .unwrap_or(false);
    if multi {
        let Some(tbl) = find_account_table_mut(&mut doc, id) else {
            return Err(BridgeError::Config(format!("未找到企微账号 `{id}`")));
        };
        tbl["enabled"] = value(enabled);
    } else {
        if id != "default" {
            return Err(BridgeError::Config(format!(
                "当前为旧版单账号配置，仅支持账号 `default`，未找到企微账号 `{id}`"
            )));
        }
        set_legacy_enabled(&mut doc, enabled)?;
    }
    // atomic_write_private 内部会先做 toml::from_str::<toml::Value> 校验
    atomic_write_private(cfg_path, &doc.to_string())?;
    Ok(multi)
}

/// 判断配置文件中是否存在指定账号（含 `enabled = false` 的账号与旧版单账号 `default`）。
pub fn config_has_account(cfg_path: &Path, account_id: &str) -> Result<bool> {
    let id = account_id.trim();
    let existing = fs::read_to_string(cfg_path)
        .map_err(|e| BridgeError::Config(format!("读取 config.toml 失败: {e}")))?;
    let doc: DocumentMut = existing
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;
    let arr = doc
        .get("wecom_accounts")
        .and_then(|i| i.as_array_of_tables())
        .filter(|a| !a.is_empty());
    Ok(match arr {
        Some(arr) => arr
            .iter()
            .any(|t| t.get("id").and_then(|v| v.as_str()).map(str::trim) == Some(id)),
        None => id == "default",
    })
}

fn find_account_table_mut<'a>(doc: &'a mut DocumentMut, account_id: &str) -> Option<&'a mut Table> {
    let arr = doc.get_mut("wecom_accounts")?.as_array_of_tables_mut()?;
    arr.iter_mut()
        .find(|t| t.get("id").and_then(|v| v.as_str()).map(str::trim) == Some(account_id))
}

fn atomic_write_private(path: &Path, content: &str) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    validate_toml_before_write(content)?;
    fs::create_dir_all(parent)?;
    let fname = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("config.toml");
    let tmp = parent.join(format!(".{fname}.{}.tmp", uuid::Uuid::new_v4()));
    fs::write(&tmp, content)?;
    set_private_permissions(&tmp);
    fs::rename(&tmp, path)?;
    set_private_permissions(path);
    Ok(())
}

fn ensure_table(doc: &mut DocumentMut, name: &str) {
    if doc.get(name).is_none() {
        doc.insert(name, Item::Table(Table::new()));
    }
}

/// 跨平台打开系统默认浏览器（无额外依赖）
pub fn open_in_browser(url: &str) {
    let mut cmd = if cfg!(target_os = "macos") {
        let mut c = std::process::Command::new("open");
        c.arg(url);
        c
    } else if cfg!(target_os = "windows") {
        let mut c = std::process::Command::new("cmd");
        c.args(["/C", "start", "", url]);
        c
    } else {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(url);
        c
    };
    let _ = cmd.spawn();
}

/// 检查当前环境是否具备桌面图形会话（用于自动决定默认 UI 模式）
pub fn has_desktop_display() -> bool {
    if cfg!(target_os = "macos") || cfg!(target_os = "windows") {
        true
    } else {
        env::var_os("DISPLAY").is_some() || env::var_os("WAYLAND_DISPLAY").is_some()
    }
}

#[cfg(unix)]
pub fn set_private_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        perms.set_mode(0o600);
        let _ = fs::set_permissions(path, perms);
    }
}

#[cfg(not(unix))]
pub fn set_private_permissions(_path: &Path) {}

pub const DEFAULT_STARTER_TOML: &str = r#"# wecom-orca-bridge 配置文件（由首次启动向导自动生成）
mode = "ws_bot"
queue_capacity = 256
worker_concurrency = 4
group_trigger = "mention_only"
bot_name = "Orca"

[sqlite]
path = "./data/bridge.db"
dedup_ttl_hours = 72

[session]
group_isolation = "per_user"
window_messages = 20
summarize_threshold = 28
max_chunk_bytes = 1800
default_bot = "default"

[session.bots]
default = "active"

[media]
storage_dir = "./data/attachments"
max_download_bytes = 20971520
max_image_upload_bytes = 10485760
max_file_upload_bytes = 20971520
include_image_base64 = true
max_inline_image_bytes = 4194304
retention_days = 7

[orca]
backend = "cli_terminal"
cli_bin = "orca"
default_terminal = ""
wait_timeout_ms = 180000
read_limit = 1000
orchestration_wait_reply = true
orchestration_from = ""
orchestration_auto_create_mailbox = true
base_url = "http://127.0.0.1:9477/api/v1"
token = ""
timeout_secs = 180
ack_delay_ms = 1200
mcp_endpoint = ""

# 顶层 [wecom_ws] / [wecom_callback] 仅保留旧版单账号兼容与公共配对参数；
# 默认账号凭证写在下方 [[wecom_accounts]] 中，因此这里 enabled = false 且不含凭证。
[wecom_ws]
enabled = false
url = "wss://openws.work.weixin.qq.com"
heartbeat_interval_secs = 30
reconnect_min_backoff_secs = 2
reconnect_max_backoff_secs = 60
streaming_reply = true
pair_base_url = "https://work.weixin.qq.com"
pair_source = "wecom-orca-bridge"
pair_poll_interval_secs = 3
pair_timeout_secs = 180

[wecom_callback]
enabled = false
listen_addr = "0.0.0.0:8080"
callback_path = "/wecom/callback"
corp_id = ""
agent_id = 0
corp_secret = ""
token = ""
encoding_aes_key = ""
api_base_url = "https://qyapi.weixin.qq.com"

[admin]
enabled = true
listen_addr = "127.0.0.1:9488"
discovery_file = "./data/admin.json"
token = ""

# ------------------------------------------------------------
# 默认多账号结构：首次配置即写入 [[wecom_accounts]]（首个账号 id = "main"）。
# 旧版单账号配置（仅顶层 [wecom_ws] / [wecom_callback]）仍可正常读取，无需手工迁移。
# ------------------------------------------------------------
[[wecom_accounts]]
id = "main"
enabled = true
bot_name = "Orca"
backend = "cli_terminal"
default_terminal = ""
orchestration_from = ""

[wecom_accounts.ws]
enabled = true
bot_id = ""
secret = ""
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_and_updates_wizard_config() {
        let sub = SetupSubmission {
            orca_backend: Some("cli_terminal".into()),
            orca_cli_bin: Some("/opt/homebrew/bin/orca".into()),
            orca_terminal: Some("term_codex".into()),
            orchestration_from: Some("term_wecom".into()),
            bot_name: Some("Orca".into()),
            group_trigger: Some("mention_only".into()),
            group_isolation: Some("per_user".into()),
            bot_id: None,
            bot_secret: None,
        };
        let creds = PairedBotCredentials {
            bot_id: "bot_99".into(),
            secret: "sec_88".into(),
        };
        let out = apply_wizard_config_str(DEFAULT_STARTER_TOML, &sub, Some(&creds)).unwrap();
        assert!(out.contains("cli_bin = \"/opt/homebrew/bin/orca\""));
        assert!(out.contains("default_terminal = \"term_codex\""));
        assert!(out.contains("orchestration_from = \"term_wecom\""));
        assert!(out.contains("bot_id = \"bot_99\""));
        assert!(out.contains("secret = \"sec_88\""));
    }

    #[test]
    fn persists_runtime_prefs_preserving_comments() {
        let patch = RuntimePrefsPatch {
            bot_name: Some("WindowsBot".into()),
            group_trigger: Some("always".into()),
            group_isolation: Some("shared_room".into()),
            backend: Some("cli_orchestration".into()),
            default_terminal: Some("bot:Windows".into()),
            orchestration_from: Some("term_mailbox".into()),
            ..Default::default()
        };
        let out = apply_runtime_prefs_str(DEFAULT_STARTER_TOML, &patch).unwrap();
        assert!(out.contains("# wecom-orca-bridge 配置文件"));
        assert!(out.contains("bot_name = \"WindowsBot\""));
        assert!(out.contains("group_trigger = \"always\""));
        assert!(out.contains("group_isolation = \"shared_room\""));
        assert!(out.contains("backend = \"cli_orchestration\""));
        assert!(out.contains("default_terminal = \"bot:Windows\""));
        assert!(out.contains("orchestration_from = \"term_mailbox\""));
    }

    fn temp_cfg(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("wecom-setup-{name}-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        dir.join("config.toml")
    }

    fn wizard_submission() -> SetupSubmission {
        SetupSubmission {
            orca_backend: Some("cli_orchestration".into()),
            orca_cli_bin: Some("/Applications/Orca.app/Contents/Resources/bin/orca".into()),
            orca_terminal: Some("bot:GroqBuild".into()),
            orchestration_from: None,
            bot_name: Some("Orca".into()),
            group_trigger: Some("mention_only".into()),
            group_isolation: Some("per_user".into()),
            bot_id: None,
            bot_secret: None,
        }
    }

    #[test]
    fn scoped_settings_survive_restart_without_changing_defaults() {
        let path = temp_cfg("scope");
        save_wizard_config(&path, &wizard_submission(), Some(&PairedBotCredentials {bot_id:"id".into(),secret:"s".into()})).unwrap();
        let patch = RuntimePrefsPatch {
            group_collab: Some(true), safety_mode:Some("confirm".into()),
            system_prompt: Some("account-only".into()), ..Default::default()
        };
        persist_account_prefs(&path,Some("main"),&patch).unwrap();
        let cfg = crate::config::AppConfig::load(&path).unwrap();
        let main = cfg.orca_for_account("main");
        assert!(main.group_collab);
        assert_eq!(main.safety_mode.as_str(),"confirm");
        assert_eq!(main.system_prompt,"account-only");
        assert!(!cfg.orca_for_account("other").group_collab);
        assert_ne!(cfg.orca.system_prompt,"account-only");
        fs::remove_dir_all(path.parent().unwrap()).ok();
    }

    #[test]
    fn wizard_writes_default_multi_account_config() {
        let cfg_path = temp_cfg("wizard");
        let creds = PairedBotCredentials {
            bot_id: "bot_main".into(),
            secret: "sec_main".into(),
        };
        save_wizard_config(&cfg_path, &wizard_submission(), Some(&creds)).unwrap();
        let raw = fs::read_to_string(&cfg_path).unwrap();

        assert!(raw.contains("[[wecom_accounts]]"), "{raw}");
        let val: toml::Value = toml::from_str(&raw).unwrap();
        let accounts = val["wecom_accounts"].as_array().unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0]["id"].as_str(), Some("main"));
        assert_eq!(accounts[0]["enabled"].as_bool(), Some(true));
        assert_eq!(accounts[0]["backend"].as_str(), Some("cli_orchestration"));
        assert_eq!(accounts[0]["default_terminal"].as_str(), Some("bot:GroqBuild"));
        assert_eq!(accounts[0]["ws"]["bot_id"].as_str(), Some("bot_main"));
        assert_eq!(accounts[0]["ws"]["secret"].as_str(), Some("sec_main"));
        assert_eq!(val["wecom_ws"]["enabled"].as_bool(), Some(false));
        assert!(val["wecom_ws"].get("bot_id").is_none(), "{raw}");
        assert!(val["wecom_ws"].get("secret").is_none(), "{raw}");

        let cfg: crate::config::AppConfig = toml::from_str(&raw).unwrap();
        assert!(cfg.is_multi_account());
        crate::config::AppConfig::load(&cfg_path).expect("生成的配置应能加载并通过校验");
        assert!(!needs_initial_setup(&cfg_path));
        fs::remove_dir_all(cfg_path.parent().unwrap()).ok();
    }

    /// 旧版单账号配置：完整的公共配置 + 顶层 `[wecom_ws]` 凭证，且 `[wecom_ws]` 位于文件靠前位置。
    fn legacy_single_account_toml() -> String {
        let marker = "# 顶层 [wecom_ws]";
        assert!(DEFAULT_STARTER_TOML.contains(marker));
        let body = DEFAULT_STARTER_TOML
            .split(marker)
            .next()
            .unwrap()
            .split("[sqlite]")
            .nth(1)
            .map(|rest| format!("[sqlite]{rest}"))
            .unwrap();
        format!(
            "mode = \"ws_bot\"\nbot_name = \"Orca\"\n\n[wecom_ws]\nenabled = true\nbot_id = \"legacy_bot\"\nsecret = \"legacy_sec\"\npair_base_url = \"https://work.weixin.qq.com\"\n\n{body}[wecom_callback]\nenabled = false\n"
        )
    }

    #[test]
    fn wizard_keeps_legacy_single_account_config_layout() {
        let legacy = legacy_single_account_toml();
        assert!(legacy.parse::<toml::Value>().is_ok(), "{legacy}");
        let out = apply_wizard_config_str(&legacy, &wizard_submission(), None).unwrap();
        let val: toml::Value = toml::from_str(&out).unwrap();
        assert!(val.get("wecom_accounts").is_none(), "{out}");
        assert_eq!(val["wecom_ws"]["bot_id"].as_str(), Some("legacy_bot"));
        assert_eq!(val["wecom_ws"]["enabled"].as_bool(), Some(true));
    }

    #[test]
    fn add_account_migrates_legacy_config_without_stray_account_ws_table() {
        let cfg_path = temp_cfg("migrate");
        fs::write(&cfg_path, legacy_single_account_toml()).unwrap();
        let creds = PairedBotCredentials {
            bot_id: "new_bot".into(),
            secret: "new_sec".into(),
        };
        let migrated = persist_add_account(&cfg_path, "ops", "Ops", "bot:Ops", &creds).unwrap();
        assert_eq!(migrated.as_deref(), Some("main"));

        let raw = fs::read_to_string(&cfg_path).unwrap();
        let first_account = raw.find("[[wecom_accounts]]").expect(&raw);
        if let Some(ws_pos) = raw.find("[wecom_accounts.ws]") {
            assert!(ws_pos > first_account, "游离的 [wecom_accounts.ws]:\n{raw}");
        }
        let cfg: crate::config::AppConfig =
            toml::from_str(&raw).unwrap_or_else(|e| panic!("解析失败: {e}\n{raw}"));
        assert_eq!(cfg.wecom_accounts.len(), 2);
        let main = cfg.wecom_accounts.iter().find(|a| a.id == "main").unwrap();
        let ops = cfg.wecom_accounts.iter().find(|a| a.id == "ops").unwrap();
        let main_ws = main.ws.as_ref().unwrap();
        assert_eq!(main_ws.bot_id, "legacy_bot");
        assert_eq!(main_ws.secret, "legacy_sec");
        assert!(main.session_key_legacy);
        let ops_ws = ops.ws.as_ref().unwrap();
        assert_eq!(ops_ws.bot_id, "new_bot");
        assert_eq!(ops_ws.secret, "new_sec");
        assert!(!cfg.wecom_ws.enabled);
        assert!(cfg.wecom_ws.bot_id.is_empty());
        fs::remove_dir_all(cfg_path.parent().unwrap()).ok();
    }

    #[test]
    fn default_pair_creates_main_account_when_no_legacy_credentials() {
        let cfg_path = temp_cfg("pair-new");
        let creds = PairedBotCredentials {
            bot_id: "pair_bot".into(),
            secret: "pair_sec".into(),
        };
        let target = persist_default_ws_creds(&cfg_path, &creds).unwrap();
        assert_eq!(target, "main");
        let raw = fs::read_to_string(&cfg_path).unwrap();
        let cfg: crate::config::AppConfig = toml::from_str(&raw).unwrap();
        assert_eq!(cfg.wecom_accounts.len(), 1);
        assert_eq!(cfg.wecom_accounts[0].ws.as_ref().unwrap().bot_id, "pair_bot");
        assert!(!cfg.wecom_ws.enabled);
        fs::remove_dir_all(cfg_path.parent().unwrap()).ok();
    }

    #[test]
    fn default_pair_keeps_legacy_single_account_credentials_at_top_level() {
        let cfg_path = temp_cfg("pair-legacy");
        fs::write(&cfg_path, legacy_single_account_toml()).unwrap();
        let creds = PairedBotCredentials {
            bot_id: "pair_bot".into(),
            secret: "pair_sec".into(),
        };
        let target = persist_default_ws_creds(&cfg_path, &creds).unwrap();
        assert_eq!(target, "default");
        let raw = fs::read_to_string(&cfg_path).unwrap();
        let val: toml::Value = toml::from_str(&raw).unwrap();
        assert!(val.get("wecom_accounts").is_none(), "{raw}");
        assert_eq!(val["wecom_ws"]["bot_id"].as_str(), Some("pair_bot"));
        fs::remove_dir_all(cfg_path.parent().unwrap()).ok();
    }

    #[test]
    fn rejects_invalid_toml_before_writing() {
        let cfg_path = temp_cfg("invalid");
        fs::write(&cfg_path, "mode = \"ws_bot\"\n").unwrap();
        let err = atomic_write_private(&cfg_path, "[wecom_accounts.ws]\nx = 1\n[[wecom_accounts]]\n")
            .unwrap_err();
        assert!(err.to_string().contains("TOML"), "{err}");
        assert_eq!(fs::read_to_string(&cfg_path).unwrap(), "mode = \"ws_bot\"\n");
        fs::remove_dir_all(cfg_path.parent().unwrap()).ok();
    }

    fn wec19_tmp_cfg(content: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("wecom-enabled-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("config.toml");
        fs::write(&p, content).unwrap();
        p
    }

    const WEC19_MULTI: &str = r#"# top comment
mode = "ws_bot"
[sqlite]
path = "./data/bridge.db"
[session]
[media]
storage_dir = "./data/attachments"
[orca]
[wecom_ws]
[wecom_callback]

[[wecom_accounts]]
id = "OrcaMac"
enabled = true
bot_name = "Orca"
default_terminal = "bot:A"

[wecom_accounts.ws]
enabled = true
bot_id = "bot_a"
secret = "sec_a"

[[wecom_accounts]]
id = "main"
enabled = true
default_terminal = "bot:B"

[wecom_accounts.ws]
enabled = true
bot_id = "bot_b"
secret = "sec_b"
"#;

    #[test]
    fn persist_set_account_enabled_toggles_without_touching_other_fields() {
        let p = wec19_tmp_cfg(WEC19_MULTI);
        assert!(persist_set_account_enabled(&p, "main", false).unwrap());
        let raw = fs::read_to_string(&p).unwrap();
        assert!(raw.contains("# top comment"));
        let v: toml::Value = toml::from_str(&raw).unwrap();
        let arr = v["wecom_accounts"].as_array().unwrap();
        assert_eq!(arr[0]["enabled"].as_bool(), Some(true));
        assert_eq!(arr[1]["enabled"].as_bool(), Some(false));
        assert_eq!(arr[1]["default_terminal"].as_str(), Some("bot:B"));
        assert_eq!(arr[1]["ws"]["secret"].as_str(), Some("sec_b"));
        assert_eq!(arr[1]["ws"]["enabled"].as_bool(), Some(true));
        assert_eq!(arr[0]["ws"]["bot_id"].as_str(), Some("bot_a"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        }

        persist_set_account_enabled(&p, "main", true).unwrap();
        let v: toml::Value = toml::from_str(&fs::read_to_string(&p).unwrap()).unwrap();
        assert_eq!(v["wecom_accounts"][1]["enabled"].as_bool(), Some(true));

        // 两个账号都停用也能写盘
        persist_set_account_enabled(&p, "main", false).unwrap();
        persist_set_account_enabled(&p, "OrcaMac", false).unwrap();
        let cfg = crate::config::AppConfig::load(&p).expect("全部停用且管理 API 默认开启时应可加载");
        assert!(cfg.resolved_accounts().is_empty());

        assert!(persist_set_account_enabled(&p, "nope", false).is_err());
        assert!(config_has_account(&p, "main").unwrap());
        assert!(!config_has_account(&p, "nope").unwrap());
        fs::remove_dir_all(p.parent().unwrap()).ok();
    }

    #[test]
    fn persist_set_account_enabled_legacy_default_restores_previous_channels() {
        let legacy = "mode = \"ws_bot\"\n[sqlite]\npath = \"./data/bridge.db\"\n[session]\n[media]\nstorage_dir = \"./data/attachments\"\n[orca]\n\n[wecom_ws]\nenabled = true\nbot_id = \"b\"\nsecret = \"s\"\n\n[wecom_callback]\nenabled = false\n";
        let p = wec19_tmp_cfg(legacy);
        assert!(!persist_set_account_enabled(&p, "default", false).unwrap());
        let v: toml::Value = toml::from_str(&fs::read_to_string(&p).unwrap()).unwrap();
        assert_eq!(v["wecom_ws"]["enabled"].as_bool(), Some(false));
        assert_eq!(v["wecom_ws"]["bot_id"].as_str(), Some("b"));
        assert!(crate::config::AppConfig::load(&p).is_ok());

        // 重复停用不应丢失恢复信息
        persist_set_account_enabled(&p, "default", false).unwrap();
        persist_set_account_enabled(&p, "default", true).unwrap();
        let v: toml::Value = toml::from_str(&fs::read_to_string(&p).unwrap()).unwrap();
        assert_eq!(v["wecom_ws"]["enabled"].as_bool(), Some(true));
        assert_eq!(v["wecom_callback"]["enabled"].as_bool(), Some(false));
        assert!(v["wecom_ws"].get("panel_restore_enabled").is_none());

        assert!(persist_set_account_enabled(&p, "main", false).is_err());
        assert!(config_has_account(&p, "default").unwrap());
        fs::remove_dir_all(p.parent().unwrap()).ok();
    }
}
