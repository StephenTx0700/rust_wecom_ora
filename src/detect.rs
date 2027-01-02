use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use crate::transport::{default_cli_runner, CliRunner};
use std::sync::Arc;
use std::time::Duration;

/// 本机探测到的 Orca 桌面端终端/工作区项
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetectedTerminal {
    pub handle: String,
    pub label: String,
    pub worktree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_host_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    pub status: Option<String>,
}

/// 探测到的已创建 Orca Bot（含本机及远程 SSH Target / 配对主机，来自 `orca bot list --json`）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetectedBot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub name: String,
    pub target: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    pub agent: Option<String>,
    pub model: Option<String>,
    pub purpose: Option<String>,
    pub status: Option<String>,
}

/// 探测到的 Orca 群聊房间 / 指定会话（来自 `orca bot chats [--environment <host>] --bot <name> --json`）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetectedChat {
    /// 桥接目标形式：`chat:<bot>/<chat-id>` 或 `chat:<bot>@<host>/<chat-id>`
    pub target: String,
    pub label: String,
    pub title: String,
    pub bot: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    pub chat_id: String,
    pub is_group: bool,
}

/// 本机 Orca 自动检测汇总结果（供 CLI bind-orca、Web 向导与 GPUI 窗口共用）
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrcaDetection {
    pub cli_found: bool,
    pub cli_path: Option<String>,
    pub config_path: Option<String>,
    pub config_exists: bool,
    pub has_api_token: bool,
    pub daemon_running: bool,
    pub terminals: Vec<DetectedTerminal>,
    pub bots: Vec<DetectedBot>,
    pub chats: Vec<DetectedChat>,
    pub raw_preview: Option<String>,
    pub hints: Vec<String>,
}

/// 自动探测本机安装的 Orca 桌面端、配置文件与运行中终端会话
pub async fn detect_orca(custom_cli: Option<&str>) -> OrcaDetection {
    detect_orca_with_runner(custom_cli, default_cli_runner()).await
}

/// 可注入 `CliRunner` 的 Orca 探测实现（便于集成测试离线回归）。
pub async fn detect_orca_with_runner(
    custom_cli: Option<&str>,
    runner: Arc<dyn CliRunner>,
) -> OrcaDetection {
    let mut hints = Vec::new();
    let cli_path = find_orca_cli(custom_cli);
    let config_path = default_orca_config_path();
    let config_exists = config_path.as_ref().map(|p| p.exists()).unwrap_or(false);
    let has_api_token = config_path
        .as_ref()
        .filter(|p| p.exists())
        .map(|p| check_config_has_token(p))
        .unwrap_or(false);

    let mut daemon_running = false;
    let mut terminals = Vec::new();
    let mut bots = Vec::new();
    let mut chats = Vec::new();
    let mut raw_preview = None;

    if let Some(ref bin) = cli_path {
        let bin_str = bin.to_string_lossy().to_string();
        let timeout = Duration::from_secs(5);
        // 优先查询 `orca terminal list --json`（直接返回可用的 term_* 句柄）
        let list_args = vec!["terminal".to_string(), "list".to_string(), "--json".to_string()];
        match runner.run(&bin_str, &list_args, &[], timeout).await {
            Ok(out) if out.success => {
                daemon_running = true;
                let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                terminals = parse_worktree_terminals(&stdout);
                let trimmed = stdout.trim();
                if !trimmed.is_empty() {
                    raw_preview = Some(trimmed.chars().take(1200).collect());
                }
            }
            _ => {}
        }

        // 若 terminal list 未拿到结果，再尝试 `orca worktree ps --json` 兜底
        if terminals.is_empty() {
            let ps_args = vec!["worktree".to_string(), "ps".to_string(), "--json".to_string()];
            match runner.run(&bin_str, &ps_args, &[], timeout).await {
                Ok(out) if out.success => {
                    daemon_running = true;
                    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                    let parsed = parse_worktree_terminals(&stdout);
                    if !parsed.is_empty() {
                        terminals = parsed;
                    }
                    let trimmed = stdout.trim();
                    if raw_preview.is_none() && !trimmed.is_empty() {
                        raw_preview = Some(trimmed.chars().take(1200).collect());
                    }
                }
                Ok(out) if !daemon_running => {
                    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                    hints.push(format!(
                        "已找到 Orca CLI ({bin_str})，但查询终端未就绪（{stderr}）。请先启动 Orca 桌面端并打开至少一个终端。"
                    ));
                }
                Err(e) if !daemon_running && e.kind() == std::io::ErrorKind::TimedOut => {
                    hints.push(format!("调用 `{bin_str}` 查询终端超时（5s）。"));
                }
                Err(e) if !daemon_running => {
                    hints.push(format!("无法运行 Orca CLI ({bin_str}): {e}"));
                }
                _ => {}
            }
        }

        // 额外探测已创建的 Orca Bots（`orca bot list --json`）
        let bot_args = vec!["bot".to_string(), "list".to_string(), "--json".to_string()];
        if let Ok(out) = runner.run(&bin_str, &bot_args, &[], timeout).await {
            if out.success {
                daemon_running = true;
                let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                bots = parse_bot_list(&stdout);
            }
        }

        // 探测每个 Bot 的群聊房间 / 其他会话（远程主机加 `--environment <host>`）
        if !bots.is_empty() {
            let tasks = bots.iter().take(32).map(|b| {
                let runner = Arc::clone(&runner);
                let bin_str = bin_str.clone();
                let bot_name = b.name.clone();
                let server = b.server.clone();
                async move {
                    let args = if let Some(ref srv) = server {
                        if !crate::orca::is_valid_remote_host(srv) {
                            return Vec::new();
                        }
                        vec![
                            "bot".to_string(),
                            "chats".to_string(),
                            "--environment".to_string(),
                            srv.clone(),
                            "--bot".to_string(),
                            bot_name.clone(),
                            "--json".to_string(),
                        ]
                    } else {
                        vec![
                            "bot".to_string(),
                            "chats".to_string(),
                            "--bot".to_string(),
                            bot_name.clone(),
                            "--json".to_string(),
                        ]
                    };
                    match runner.run(&bin_str, &args, &[], timeout).await {
                        Ok(out) if out.success => parse_bot_chats_on(
                            &String::from_utf8_lossy(&out.stdout),
                            &bot_name,
                            server.as_deref(),
                        ),
                        _ => Vec::new(),
                    }
                }
            });
            for found in futures_util::future::join_all(tasks).await {
                chats.extend(found);
            }
            chats.sort_by(|a, b| {
                b.is_group
                    .cmp(&a.is_group)
                    .then_with(|| a.label.cmp(&b.label))
            });
            chats.dedup_by(|a, b| a.target == b.target);
        }

        if daemon_running && terminals.is_empty() && bots.is_empty() {
            hints.push(
                "已检测到 Orca 运行中，但当前没有活跃终端窗格或已创建的 Bot。请先在 Orca 桌面端打开一个终端或创建 Bot 后重新检测。"
                    .to_string(),
            );
        } else if daemon_running && terminals.is_empty() && !bots.is_empty() {
            hints.push(format!(
                "当前无活跃终端窗格，但已检测到 {} 个 Orca Bot，可直接选择绑定（将自动使用 orchestration 模式）。",
                bots.len()
            ));
        }
    } else {
        hints.push("未在 PATH 或常见安装目录找到 `orca`（Linux 上可能是 `orca-ide`）CLI，请确认已安装 Orca 桌面端或手动填入路径。".to_string());
    }

    OrcaDetection {
        cli_found: cli_path.is_some(),
        cli_path: cli_path.map(|p| p.to_string_lossy().to_string()),
        config_path: config_path.map(|p| p.to_string_lossy().to_string()),
        config_exists,
        has_api_token,
        daemon_running,
        terminals,
        bots,
        chats,
        raw_preview,
        hints,
    }
}

/// 按顺序查找 `orca` 可执行文件：自定义路径 -> PATH -> 常见安装目录
pub fn find_orca_cli(custom: Option<&str>) -> Option<PathBuf> {
    if let Some(raw) = custom {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            if p.is_file() {
                return Some(p);
            }
            if let Some(found) = find_in_path(trimmed) {
                return Some(found);
            }
        }
    }

    if let Some(found) = find_in_path("orca") {
        return Some(found);
    }
    #[cfg(target_os = "linux")]
    if let Some(found) = find_in_path("orca-ide") {
        return Some(found);
    }

    for candidate in common_orca_cli_candidates() {
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn find_in_path(bin_name: &str) -> Option<PathBuf> {
    let path_var = env::var_os("PATH")?;
    for dir in env::split_paths(&path_var) {
        let direct = dir.join(bin_name);
        if direct.is_file() {
            return Some(direct);
        }
        #[cfg(windows)]
        {
            for ext in ["exe", "cmd", "bat"] {
                let with_ext = dir.join(format!("{bin_name}.{ext}"));
                if with_ext.is_file() {
                    return Some(with_ext);
                }
            }
        }
    }
    None
}

fn common_orca_cli_candidates() -> Vec<PathBuf> {
    let mut list = Vec::new();
    let home = env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from);

    if cfg!(target_os = "macos") {
        list.extend(macos_orca_app_cli_candidates(home.as_deref()));
        list.push(PathBuf::from("/opt/homebrew/bin/orca"));
        list.push(PathBuf::from("/usr/local/bin/orca"));
        if let Some(h) = home {
            list.push(h.join(".local/bin/orca"));
        }
    } else if cfg!(target_os = "windows") {
        if let Some(local) = env::var_os("LOCALAPPDATA") {
            let base = PathBuf::from(local);
            list.push(base.join("Programs/Orca/orca.exe"));
            list.push(base.join("Orca/orca.exe"));
        }
        if let Some(pf) = env::var_os("ProgramFiles") {
            list.push(PathBuf::from(pf).join("Orca/orca.exe"));
        }
    } else {
        list.push(PathBuf::from("/usr/local/bin/orca"));
        list.push(PathBuf::from("/usr/bin/orca"));
        if let Some(h) = home {
            list.push(h.join(".local/bin/orca"));
            list.push(h.join(".cargo/bin/orca"));
        }
    }
    list
}

/// macOS 上 Orca.app 内置 CLI 的候选路径。
///
/// 实际 CLI 位于 `Contents/Resources/bin/orca`，优先探测；`Contents/Resources/app/bin/orca`
/// 作为旧版本布局的兼容回退。`Contents/MacOS/orca` 是 Electron 桌面端主程序（不是 CLI，
/// 调用会因单实例锁直接退出），因此不列入候选。
fn macos_orca_app_cli_candidates(home: Option<&Path>) -> Vec<PathBuf> {
    let mut list = vec![
        PathBuf::from("/Applications/Orca.app/Contents/Resources/bin/orca"),
    ];
    if let Some(h) = home {
        // macOS 路径固定用 `/` 分隔，避免在 Windows 上 `join` 拼成反斜杠
        list.push(PathBuf::from(format!(
            "{}/Applications/Orca.app/Contents/Resources/bin/orca",
            h.display()
        )));
    }
    list.push(PathBuf::from(
        "/Applications/Orca.app/Contents/Resources/app/bin/orca",
    ));
    if let Some(h) = home {
        list.push(PathBuf::from(format!(
            "{}/Applications/Orca.app/Contents/Resources/app/bin/orca",
            h.display()
        )));
    }
    list
}

/// Orca 本地配置文件标准路径（macOS / Linux / Windows）
pub fn default_orca_config_path() -> Option<PathBuf> {
    if cfg!(target_os = "macos") {
        let home = env::var_os("HOME")?;
        Some(PathBuf::from(home).join("Library/Application Support/orca/config.json"))
    } else if cfg!(target_os = "windows") {
        let appdata = env::var_os("APPDATA")?;
        Some(PathBuf::from(appdata).join("orca/config.json"))
    } else {
        let home = env::var_os("HOME")?;
        Some(PathBuf::from(home).join(".config/orca/config.json"))
    }
}

fn check_config_has_token(path: &Path) -> bool {
    let Ok(raw) = fs::read_to_string(path) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
        return false;
    };
    val.get("api_token")
        .and_then(|v| v.as_str())
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false)
}

/// 解析 `orca terminal list --json` / `orca worktree ps --json` 输出，
/// 兼容 Orca `{ ok, result: { ... } }` 包装、数组与嵌套 `terminals`/`panes`/`sessions` 结构
pub fn parse_worktree_terminals(raw_json: &str) -> Vec<DetectedTerminal> {
    let Ok(val) = serde_json::from_str::<Value>(raw_json) else {
        return Vec::new();
    };
    let mut results = Vec::new();
    collect_from_root(&val, &mut results);

    // 去重并保持顺序
    let mut seen = std::collections::HashSet::new();
    results.retain(|item| seen.insert(item.handle.clone()));
    results
}

fn reported_working_dir(item: &Value) -> Option<String> {
    ["cwd", "workingDirectory", "workingDir", "workdir", "workspacePath", "worktreePath"]
        .iter().find_map(|key| item.get(*key).and_then(Value::as_str))
        .map(str::trim).filter(|p| !p.is_empty() && p.len() <= 4096 && !p.chars().any(char::is_control))
        .map(str::to_string)
}

fn collect_from_root(val: &Value, out: &mut Vec<DetectedTerminal>) {
    if let Some(arr) = val.as_array() {
        collect_items(arr, None, None, out);
        return;
    }
    if let Some(res) = val.get("result") {
        collect_from_root(res, out);
    }
    if let Some(data) = val.get("data") {
        collect_from_root(data, out);
    }
    for key in ["worktrees", "terminals", "sessions", "items", "panes"] {
        if let Some(arr) = val.get(key).and_then(|v| v.as_array()) {
            collect_items(arr, None, None, out);
        }
    }
}

fn collect_items(items: &[Value], parent_wt: Option<&str>, parent_dir: Option<&str>, out: &mut Vec<DetectedTerminal>) {
    for item in items {
        let wt_name = item
            .get("worktreeName")
            .or_else(|| item.get("worktree"))
            .or_else(|| item.get("name"))
            .or_else(|| item.get("branch"))
            .or_else(|| item.get("worktreePath"))
            .or_else(|| item.get("path"))
            .and_then(|v| v.as_str())
            .or(parent_wt);
        let status = item
            .get("status")
            .or_else(|| item.get("agentState"))
            .or_else(|| item.get("state"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        let reported_dir = reported_working_dir(item).or_else(|| parent_dir.map(str::to_string));
        let has_nested = ["terminals", "panes", "sessions"]
            .iter()
            .any(|k| item.get(*k).and_then(|v| v.as_array()).is_some());

        if let Some(handle) = item
            .get("handle")
            .or_else(|| item.get("terminalHandle"))
            .or_else(|| item.get("terminal"))
            .or_else(|| item.get("terminal_id"))
            .or_else(|| if has_nested { None } else { item.get("id") })
            .and_then(|v| v.as_str())
        {
            let title = item
                .get("title")
                .or_else(|| item.get("label"))
                .or_else(|| item.get("name"))
                .or_else(|| item.get("cwd"))
                .and_then(|v| v.as_str())
                .unwrap_or(handle);
            let label = match wt_name {
                Some(wt) if wt != title => format!("{wt} · {title}"),
                _ => title.to_string(),
            };
            out.push(DetectedTerminal {
                handle: handle.to_string(),
                label,
                worktree: wt_name.map(|s| s.to_string()),
                execution_host_id: item.get("executionHostId").or_else(||item.get("hostId")).and_then(Value::as_str).map(str::to_string),
                working_dir: reported_dir.clone(),
                status: status.clone(),
            });
        }

        // 递归展开嵌套的 terminals / panes / sessions
        for nested_key in ["terminals", "panes", "sessions"] {
            if let Some(nested) = item.get(nested_key).and_then(|v| v.as_array()) {
                collect_items(nested, wt_name, reported_dir.as_deref(), out);
            }
        }
    }
}

/// 解析 `orca bot chats --bot <name> --json` 输出，提取本机 Bot 的群聊房间与其他可投递会话。
pub fn parse_bot_chats(raw_json: &str, bot_name: &str) -> Vec<DetectedChat> {
    parse_bot_chats_on(raw_json, bot_name, None)
}

/// 解析 `orca bot chats [--environment <host>] --bot <name> --json` 输出，保留远程主机标识。
/// 跳过 Home Chat 与已关闭会话；群聊房间排在前面。
pub fn parse_bot_chats_on(
    raw_json: &str,
    bot_name: &str,
    server: Option<&str>,
) -> Vec<DetectedChat> {
    let Ok(val) = serde_json::from_str::<Value>(raw_json) else {
        return Vec::new();
    };
    let Some(items) = val
        .get("result")
        .and_then(|r| r.get("chats"))
        .or_else(|| val.get("data").and_then(|d| d.get("chats")))
        .or_else(|| val.get("chats"))
        .and_then(|v| v.as_array())
    else {
        return Vec::new();
    };
    let (bot, parsed_host) = crate::orca::split_bot_name_and_host(bot_name);
    let srv = server
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("local"))
        .or(parsed_host);
    let mut out = Vec::new();
    for item in items {
        let Some(id) = item
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if item.get("closed").and_then(|v| v.as_bool()).unwrap_or(false)
            || item.get("home").and_then(|v| v.as_bool()).unwrap_or(false)
        {
            continue;
        }
        let title = item
            .get("title")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(id)
            .to_string();
        let is_group = id.starts_with("bot-group-member-")
            || item.get("group").and_then(|v| v.as_bool()).unwrap_or(false);
        let group_tag = if is_group { "（群聊）" } else { "" };
        let label = match srv {
            Some(h) => format!("{bot} [{h}] · {title}{group_tag}"),
            None => format!("{bot} · {title}{group_tag}"),
        };
        out.push(DetectedChat {
            target: crate::orca::format_bot_target(bot, srv, Some(id)),
            label,
            title,
            bot: bot.to_string(),
            server: srv.map(str::to_string),
            working_dir: reported_working_dir(item),
            chat_id: id.to_string(),
            is_group,
        });
    }
    out.sort_by(|a, b| b.is_group.cmp(&a.is_group).then_with(|| a.label.cmp(&b.label)));
    out
}

/// 解析 `orca bot list --json` 输出，兼容 `{ ok, result: { bots: [...] } }`、`{ bots: [...] }`、
/// `{ data: [...] }` 及顶层数组格式
pub fn parse_bot_list(raw_json: &str) -> Vec<DetectedBot> {
    let Ok(val) = serde_json::from_str::<Value>(raw_json) else {
        return Vec::new();
    };
    let mut results = Vec::new();
    collect_bots_from_root(&val, &mut results);

    let mut seen = std::collections::HashSet::new();
    results.retain(|b| seen.insert(b.target.clone()));
    results
}

fn collect_bots_from_root(val: &Value, out: &mut Vec<DetectedBot>) {
    if let Some(arr) = val.as_array() {
        collect_bot_items(arr, out);
        return;
    }
    if let Some(res) = val.get("result") {
        collect_bots_from_root(res, out);
    }
    if let Some(data) = val.get("data") {
        collect_bots_from_root(data, out);
    }
    for key in ["bots", "items", "list"] {
        if let Some(arr) = val.get(key).and_then(|v| v.as_array()) {
            collect_bot_items(arr, out);
        }
    }
}

fn collect_bot_items(items: &[Value], out: &mut Vec<DetectedBot>) {
    for item in items {
        let name = if let Some(s) = item.as_str() {
            s.trim()
        } else {
            item.get("name")
                .or_else(|| item.get("slug"))
                .or_else(|| item.get("handle"))
                .or_else(|| item.get("id"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("")
        };
        if name.is_empty() {
            continue;
        }
        let id = item
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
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
        let display_name = name.strip_prefix("bot:").unwrap_or(name).to_string();
        let target = crate::orca::format_bot_target(&display_name, server.as_deref(), None);
        let agent = item
            .get("agent")
            .or_else(|| item.get("defaultAgent"))
            .or_else(|| item.get("harness"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.to_string());
        let model = item
            .get("model")
            .or_else(|| item.get("defaultModel"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.to_string());
        let purpose = item
            .get("purpose")
            .or_else(|| item.get("description"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.to_string());
        let status = item
            .get("status")
            .or_else(|| item.get("state"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.to_string());

        let head = match server {
            Some(ref srv) => format!("{display_name} [{srv}]"),
            None => display_name.clone(),
        };
        let mut parts = vec![head];
        if let Some(ref ag) = agent {
            parts.push(ag.clone());
        }
        if let Some(ref md) = model {
            parts.push(md.clone());
        }
        let label = parts.join(" · ");

        out.push(DetectedBot {
            id,
            name: display_name,
            target,
            label,
            server,
            working_dir: reported_working_dir(item),
            agent,
            model,
            purpose,
            status,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested_worktree_terminals() {
        let sample = r#"{
          "worktrees": [
            {
              "name": "wecom-bridge",
              "terminals": [
                { "handle": "term_main", "title": "Claude Code", "status": "idle" },
                { "handle": "term_test", "title": "Codex", "status": "running" }
              ]
            }
          ]
        }"#;
        let items = parse_worktree_terminals(sample);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].handle, "term_main");
        assert_eq!(items[0].label, "wecom-bridge · Claude Code");
        assert_eq!(items[1].status.as_deref(), Some("running"));
    }

    #[test]
    fn parses_bot_list_json() {
        let sample = r#"{
          "ok": true,
          "result": {
            "bots": [
              { "name": "d2", "agent": "claude", "model": "sonnet", "purpose": "代码审查" },
              { "name": "Windows", "agent": "codex", "state": "idle" },
              { "name": "D" }
            ]
          }
        }"#;
        let bots = parse_bot_list(sample);
        assert_eq!(bots.len(), 3);
        assert_eq!(bots[0].target, "bot:d2");
        assert_eq!(bots[0].label, "d2 · claude · sonnet");
        assert_eq!(bots[1].status.as_deref(), Some("idle"));
        assert_eq!(bots[2].target, "bot:D");
    }

    #[test]
    fn parses_remote_ssh_target_bots_and_chats() {
        let sample = r#"{
          "ok": true,
          "result": {
            "bots": [
              { "id": "u-local", "name": "OrcaBot", "agent": "grok" },
              {
                "id": "05858a12-c45f-432f-b0bd-ec5ac7cbc768",
                "name": "DSH",
                "agent": "dsh",
                "server": { "name": "dev@dsh-orca:2222", "on": "dev@dsh-orca:2222" }
              },
              {
                "id": "05858a12-c45f-432f-b0bd-ec5ac7cbc768",
                "name": "DSH",
                "agent": "dsh",
                "server": { "name": "dsh-orca", "on": "dsh-orca" }
              }
            ]
          }
        }"#;
        let bots = parse_bot_list(sample);
        assert_eq!(bots.len(), 3);
        assert_eq!(bots[0].target, "bot:OrcaBot");
        assert_eq!(bots[0].server, None);
        assert_eq!(bots[1].target, "bot:DSH@dev@dsh-orca:2222");
        assert_eq!(bots[1].server.as_deref(), Some("dev@dsh-orca:2222"));
        assert_eq!(bots[1].label, "DSH [dev@dsh-orca:2222] · dsh");
        assert_eq!(bots[2].target, "bot:DSH@dsh-orca");
        assert_eq!(bots[2].server.as_deref(), Some("dsh-orca"));
        assert_eq!(bots[2].label, "DSH [dsh-orca] · dsh");

        let chat_sample = r#"{
          "ok": true,
          "result": {
            "bot": "DSH",
            "chats": [
              { "id": "8d1d95fa", "title": "Home", "home": true, "closed": false },
              { "id": "bot-group-member-99", "title": "RemoteOps", "closed": false }
            ]
          }
        }"#;
        let chats = parse_bot_chats_on(chat_sample, "DSH", Some("dsh-orca"));
        assert_eq!(chats.len(), 1);
        assert_eq!(chats[0].target, "chat:DSH@dsh-orca/bot-group-member-99");
        assert_eq!(chats[0].server.as_deref(), Some("dsh-orca"));
        assert_eq!(chats[0].label, "DSH [dsh-orca] · RemoteOps（群聊）");
    }

    #[test]
    fn parses_bot_chats_json() {
        let sample = r#"{
          "ok": true,
          "result": {
            "bot": "Windows",
            "chats": [
              { "id": "7884cb0c", "title": "Home", "home": true, "closed": false },
              { "id": "bot-group-member-1d064231", "title": "Develop", "closed": false },
              { "id": "1f56afa2", "title": "查询技能", "closed": false },
              { "id": "old-chat", "title": "旧会话", "closed": true }
            ]
          }
        }"#;
        let chats = parse_bot_chats(sample, "Windows");
        assert_eq!(chats.len(), 2);
        assert_eq!(chats[0].target, "chat:Windows/bot-group-member-1d064231");
        assert!(chats[0].is_group);
        assert_eq!(chats[1].target, "chat:Windows/1f56afa2");
        assert!(!chats[1].is_group);
    }

    #[test]
    fn default_config_path_is_present() {
        if env::var_os("HOME").is_some() || env::var_os("APPDATA").is_some() {
            assert!(default_orca_config_path().is_some());
        }
    }

    #[test]
    fn macos_candidates_prefer_resources_bin_and_skip_gui_binary() {
        let home = PathBuf::from("/Users/demo");
        let list = macos_orca_app_cli_candidates(Some(&home));
        let strs: Vec<String> = list.iter().map(|p| p.to_string_lossy().to_string()).collect();
        assert_eq!(
            strs,
            vec![
                "/Applications/Orca.app/Contents/Resources/bin/orca".to_string(),
                "/Users/demo/Applications/Orca.app/Contents/Resources/bin/orca".to_string(),
                "/Applications/Orca.app/Contents/Resources/app/bin/orca".to_string(),
                "/Users/demo/Applications/Orca.app/Contents/Resources/app/bin/orca".to_string(),
            ]
        );
        assert!(strs.iter().any(|s| s.contains("Contents/Resources/bin/orca")));
        assert!(!strs.iter().any(|s| s.contains("Contents/MacOS/orca")));
        let no_home = macos_orca_app_cli_candidates(None);
        assert_eq!(no_home[0], PathBuf::from("/Applications/Orca.app/Contents/Resources/bin/orca"));
    }
}
