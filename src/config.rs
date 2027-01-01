use crate::error::{BridgeError, Result};
use serde::Deserialize;
use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    WsBot,
    Callback,
    Dual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupTrigger {
    MentionOnly,
    Always,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupIsolation {
    PerUser,
    SharedRoom,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct DispatchPolicy {
    pub archive_limit_mib: u32,
    pub wait_secs: u32,
    pub global_limit: usize,
    pub account_limit: usize,
    pub agent_limit: usize,
    pub shared_admins: std::collections::HashMap<String, Vec<String>>,
    pub account_dirs: std::collections::HashMap<String, Vec<String>>,
    pub host_dirs: std::collections::HashMap<String, Vec<String>>,
}

impl Default for DispatchPolicy {
    fn default() -> Self {
        Self {
            archive_limit_mib: 512, wait_secs: 30,
            global_limit: 16, account_limit: 8, agent_limit: 1,
            shared_admins: Default::default(),
            account_dirs: Default::default(),
            host_dirs: Default::default(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub dispatch: DispatchPolicy,
    pub mode: RunMode,
    #[serde(default = "default_queue_capacity")]
    pub queue_capacity: usize,
    #[serde(default = "default_worker_concurrency")]
    pub worker_concurrency: usize,
    #[serde(default = "default_group_trigger")]
    pub group_trigger: GroupTrigger,
    #[serde(default = "default_bot_name")]
    pub bot_name: String,
    pub sqlite: SqliteConfig,
    pub session: SessionConfig,
    pub media: MediaConfig,
    pub orca: OrcaConfig,
    pub wecom_ws: WeComWsConfig,
    pub wecom_callback: WeComCallbackConfig,
    /// 可选多企微账号配置（非空时启用原生多账号隔离模式，忽略顶层 wecom_ws / wecom_callback）
    #[serde(default)]
    pub wecom_accounts: Vec<WeComAccountConfig>,
    #[serde(default)]
    pub admin: AdminConfig,
    /// 允许使用机器人的企微用户白名单（留空表示全部放行）
    #[serde(default)]
    pub allowed_users: Vec<String>,
    /// 允许使用机器人的企微群聊 chat_id 白名单（留空表示全部放行）
    #[serde(default)]
    pub allowed_chats: Vec<String>,
    /// 拒绝使用机器人的企微用户黑名单（优先级高于白名单）
    #[serde(default)]
    pub deny_users: Vec<String>,
    /// 拒绝使用机器人的企微群聊 chat_id 黑名单（优先级高于白名单）
    #[serde(default)]
    pub deny_chats: Vec<String>,
    /// 忽略进程启动前积压/延迟投递的企微消息（按消息创建时间判断），避免重启后补跑旧任务
    #[serde(default = "default_true")]
    pub ignore_offline_messages: bool,
    /// 可选日志文件与自动轮转配置
    #[serde(default)]
    pub logging: LoggingConfig,
}

/// 单个企微账号配置（支持独立 WS 长连接、独立回调路径、独立 Orca 目标与独立编排邮箱）
#[derive(Debug, Clone, Deserialize)]
pub struct WeComAccountConfig {
    pub id: String,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub context_dir: Option<String>,
    #[serde(default)]
    pub safety_mode: Option<SafetyMode>,
    #[serde(default)]
    pub reply_transport: Option<ReplyTransport>,
    #[serde(default)]
    pub bridge_directives: Option<bool>,
    #[serde(default)]
    pub followups_enabled: Option<bool>,
    #[serde(default)]
    pub aggregate_turn_replies: Option<bool>,
    #[serde(default)]
    pub group_collab: Option<bool>,
    #[serde(default)]
    pub reply_context_messages: Option<usize>,
    #[serde(default)]
    pub reply_context_max_chars: Option<usize>,
    #[serde(default)]
    pub output_dir: Option<String>,
    #[serde(default)]
    pub wait_timeout_ms: Option<u64>,

    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub bot_name: Option<String>,
    #[serde(default)]
    pub group_trigger: Option<GroupTrigger>,
    #[serde(default)]
    pub group_isolation: Option<GroupIsolation>,
    #[serde(default)]
    pub backend: Option<OrcaBackend>,
    #[serde(default)]
    pub default_terminal: Option<String>,
    /// 绑定目标为 Orca Bot（bot:<name> / chat:<name>/<chat-id>）时记录的稳定 Bot UUID，
    /// 用于用户在 Orca 中重命名 Bot 后自动同步显示名。
    #[serde(default)]
    pub default_bot_id: Option<String>,
    #[serde(default)]
    pub orchestration_from: Option<String>,
    #[serde(default)]
    pub ws: Option<WeComWsConfig>,
    #[serde(default)]
    pub callback: Option<WeComCallbackConfig>,
    /// 该账号由旧版单账号自动迁移而来，沿用旧版 `wecom` session/route/dedup key 前缀，
    /// 以保留迁移前的会话历史与 `/use` 路由记忆。由 `persist_add_account` 迁移时写入。
    /// 整个配置中最多允许一个账号开启，否则会与旧版 key 空间冲突。
    #[serde(default)]
    pub session_key_legacy: bool,
    /// 账号级用户白名单（未配置时继承顶层 allowed_users；空数组表示放行所有用户）
    #[serde(default)]
    pub allowed_users: Option<Vec<String>>,
    /// 账号级群聊白名单（未配置时继承顶层 allowed_chats；空数组表示放行所有群聊）
    #[serde(default)]
    pub allowed_chats: Option<Vec<String>>,
    /// 账号级用户黑名单（未配置时继承顶层 deny_users；空数组表示不拒绝任何用户）
    #[serde(default)]
    pub deny_users: Option<Vec<String>>,
    /// 账号级群聊黑名单（未配置时继承顶层 deny_chats；空数组表示不拒绝任何群聊）
    #[serde(default)]
    pub deny_chats: Option<Vec<String>>,
}

/// 归一化后的运行账号视图（统一兼容旧版单账号与新版 `[[wecom_accounts]]` 多账号）
#[derive(Debug, Clone)]
pub struct ResolvedAccount {
    pub id: String,
    pub is_legacy: bool,
    /// 沿用旧版 `wecom` key 前缀（由单账号自动迁移而来）
    pub session_key_legacy: bool,
    pub bot_name: String,
    pub group_trigger: GroupTrigger,
    pub group_isolation: GroupIsolation,
    pub backend: OrcaBackend,
    pub default_terminal: String,
    pub orchestration_from: String,
    pub ws: Option<WeComWsConfig>,
    pub callback: Option<WeComCallbackConfig>,
    pub allowed_users: Vec<String>,
    pub allowed_chats: Vec<String>,
    pub deny_users: Vec<String>,
    pub deny_chats: Vec<String>,
}

impl ResolvedAccount {
    pub fn ws_active(&self) -> bool {
        self.ws.is_some()
    }

    pub fn callback_active(&self) -> bool {
        self.callback.is_some()
    }

    /// 计算 session/route/dedup key 时使用的账号标识。
    ///
    /// 由单账号自动迁移而来的账号返回 `"default"`，让 `SessionStore` 沿用旧版 `wecom` 前缀，
    /// 从而保留迁移前的会话历史与 `/use` 路由记忆（避免 SQLite 中的旧记录变成孤儿）。
    /// 其余账号返回自身 id，key 形如 `wecom:<id>:...`，彼此不冲突。
    pub fn session_key_account_id(&self) -> &str {
        if self.session_key_legacy {
            "default"
        } else {
            self.id.as_str()
        }
    }
}

/// 校验多账号 ID（防止与保留命名空间 `default`/`dm`/`group` 或 SQLite LIKE 匹配冲突）
pub fn is_valid_account_id(id: &str) -> bool {
    let s = id.trim();
    if s.is_empty() || s.len() > 32 {
        return false;
    }
    if s.starts_with('-') || matches!(s, "default" | "dm" | "group") {
        return false;
    }
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
}

#[derive(Debug, Clone, Deserialize)]
pub struct AdminConfig {
    /// 是否启动常驻本机管理 API（仅限 127.0.0.1 回环，供 Orca 插件面板调用）
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// 管理 API 监听地址（默认 127.0.0.1:9488，设为 127.0.0.1:0 可随机端口）
    #[serde(default = "default_admin_listen_addr")]
    pub listen_addr: String,
    /// 地址与令牌发现文件路径（供 Orca 插件后台 Worker 读取，权限 0600）
    #[serde(default = "default_admin_discovery_file")]
    pub discovery_file: PathBuf,
    /// 管理接口鉴权令牌；留空时每次启动自动生成随机 UUID
    #[serde(default)]
    pub token: String,
}

pub const DEFAULT_LOG_MAX_BYTES: u64 = 10 * 1024 * 1024;
pub const DEFAULT_LOG_KEEP_FILES: usize = 3;

fn default_log_max_bytes() -> u64 {
    DEFAULT_LOG_MAX_BYTES
}

fn default_log_keep_files() -> usize {
    DEFAULT_LOG_KEEP_FILES
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Text,
    Compact,
    Json,
}

impl LogFormat {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "text" => Some(Self::Text),
            "compact" => Some(Self::Compact),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct LoggingConfig {
    /// 日志文件路径；留空时写 stdout（命令行 --log-file 优先）
    #[serde(default)]
    pub file: Option<String>,
    /// 日志输出格式："text"（默认）| "compact" | "json"（NDJSON，便于聚合检索）
    #[serde(default)]
    pub format: LogFormat,
    /// 单个日志文件最大字节数，超出时自动轮转（默认 10 MiB）
    #[serde(default = "default_log_max_bytes")]
    pub max_bytes: u64,
    /// 轮转保留的历史文件份数（默认 3，即 .1/.2/.3）
    #[serde(default = "default_log_keep_files")]
    pub keep_files: usize,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            file: None,
            format: LogFormat::Text,
            max_bytes: DEFAULT_LOG_MAX_BYTES,
            keep_files: DEFAULT_LOG_KEEP_FILES,
        }
    }
}

fn normalize_whitelist(list: &[String]) -> Vec<String> {
    list.iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect()
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            listen_addr: default_admin_listen_addr(),
            discovery_file: default_admin_discovery_file(),
            token: String::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct SqliteConfig {
    pub path: PathBuf,
    #[serde(default = "default_dedup_ttl_hours")]
    pub dedup_ttl_hours: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionConfig {
    #[serde(default = "default_group_isolation")]
    pub group_isolation: GroupIsolation,
    #[serde(default = "default_window_messages")]
    pub window_messages: usize,
    #[serde(default = "default_summarize_threshold")]
    pub summarize_threshold: usize,
    #[serde(default = "default_max_chunk_bytes")]
    pub max_chunk_bytes: usize,
    #[serde(default = "default_bot_alias")]
    pub default_bot: String,
    #[serde(default)]
    pub bots: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MediaConfig {
    pub storage_dir: PathBuf,
    #[serde(default = "default_max_download_bytes")]
    pub max_download_bytes: u64,
    #[serde(default = "default_max_image_upload_bytes")]
    pub max_image_upload_bytes: u64,
    #[serde(default = "default_max_file_upload_bytes")]
    pub max_file_upload_bytes: u64,
    #[serde(default = "default_true")]
    pub include_image_base64: bool,
    #[serde(default = "default_max_inline_image_bytes")]
    pub max_inline_image_bytes: u64,
    #[serde(default = "default_retention_days")]
    pub retention_days: u64,
    /// Bot 通过 `FILE: <路径>` 回传本地文件时，除当前会话附件目录外
    /// 额外允许的目录白名单。目录外、敏感文件或超过上传大小上限的文件会被拦截并在回复中提示。
    #[serde(default)]
    pub outgoing_allowed_dirs: Vec<String>,
    /// SSH 回传仅允许显式配置的 POSIX 目录。空列表禁止远程文件回传。
    #[serde(default)]
    pub remote_outgoing_allowed_dirs: Vec<String>,
    /// 附件下载是否允许使用 HTTP_PROXY/HTTPS_PROXY/ALL_PROXY 等环境代理。默认 false：
    /// 下载客户端禁用环境代理，确保连接目标始终由 SafeDnsResolver 解析并校验，防止代理绕过内网地址校验。
    /// 仅当本机必须经代理才能访问企微 CDN 时才设为 true（此时目标地址由代理侧解析）。
    #[serde(default)]
    pub allow_proxy: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrcaBackend {
    /// 通过 `orca terminal send / wait / read` 直连本机 Orca 桌面端会话（推荐）
    CliTerminal,
    /// 通过 `orca orchestration send` 向编排邮箱/会话投递消息
    CliOrchestration,
    /// 通过通用 HTTP REST API (/chat/completions) 对接自建网关
    Http,
}

/// Bot 回信通道（`reply_transport`）：
/// - `mail`（默认）：`orca orchestration send` 邮件投递 + inbox 轮询回信，兼容远程主机
/// - `direct`：`orca agent send` 会话直投 + `orca agent wait` 真 turn 终态事件 + `agent read` 取回信；
///   仅本机 Bot 生效，远程/非 Bot 目标自动回退 mail
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyTransport {
    #[default]
    Mail,
    Direct,
}

impl ReplyTransport {
    pub fn as_str(&self) -> &'static str {
        match self {
            ReplyTransport::Mail => "mail",
            ReplyTransport::Direct => "direct",
        }
    }
}

/// 安全档位（对齐飞书桥 `safetyMode`）：
/// - `full`：自动执行（默认，与既有行为一致）
/// - `read_only`：仅向 Agent 注入只读提示，不强制文件系统只读
/// - `confirm`：执行前先发交互确认卡，批准后才执行
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SafetyMode {
    #[default]
    Full,
    ReadOnly,
    Confirm,
}

impl SafetyMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            SafetyMode::Full => "full",
            SafetyMode::ReadOnly => "read_only",
            SafetyMode::Confirm => "confirm",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrcaConfig {
    /// 后端模式: "cli_terminal"（桌面版推荐） | "cli_orchestration" | "http"
    #[serde(default = "default_orca_backend")]
    pub backend: OrcaBackend,
    /// Bot 回信通道: "mail"（默认）| "direct"
    #[serde(default)]
    pub reply_transport: ReplyTransport,
    /// Orca CLI 可执行文件名或绝对路径（桌面版默认 "orca"）
    #[serde(default = "default_orca_cli_bin")]
    pub cli_bin: String,
    /// 默认绑定的 Orca 终端句柄（留空或 "active" 表示当前激活终端）
    #[serde(default)]
    pub default_terminal: String,
    /// 默认目标为 Orca Bot 时记录的稳定 Bot UUID（旧版单账号使用），用于 Bot 改名后自动同步。
    #[serde(default)]
    pub default_bot_id: Option<String>,
    /// `orca terminal wait --for tui-idle` 超时毫秒数
    #[serde(default = "default_orca_wait_timeout_ms")]
    pub wait_timeout_ms: u64,
    /// `orca terminal read --limit` 读取行数上限
    #[serde(default = "default_orca_read_limit")]
    pub read_limit: u32,
    /// CLI 投递（`reply_transport = "direct"`）时，附带多少条桥接侧历史消息作为上下文。
    /// 0 表示不附带（与旧行为一致）；默认 20，与飞书桥的 `maxHistoryTurns = 10`（即 20 条消息）看齐。
    #[serde(default = "default_reply_context_messages")]
    pub reply_context_messages: usize,
    /// 附带的每条历史消息最大字符数（超出截断），默认 500，与飞书桥 `historyMaxCharsPerMessage` 一致。
    #[serde(default = "default_reply_context_max_chars")]
    pub reply_context_max_chars: usize,
    /// 直投 prompt 头部注入的系统提示词（对齐飞书桥的 `systemPrompt`）。
    /// 留空表示不注入；默认与飞书桥原文一致，保证两条链路的行为基线相同。
    #[serde(default = "default_system_prompt")]
    pub system_prompt: String,
    /// 业务上下文 / 规范目录（对齐飞书桥 `contextDir`）：会话首次同步时仅注入
    /// 解析后的目录路径与目录内 Markdown 规则文件清单，Agent 按需自行读取，不整目录塞进每轮上下文。
    /// 留空表示不注入。支持 `~` 与相对路径。
    #[serde(default)]
    pub context_dir: String,
    /// 安全档位：full（自动）/ read_only（只读提示）/ confirm（确认卡）。默认 full，与既有行为一致。
    #[serde(default)]
    pub safety_mode: SafetyMode,
    /// 直投 prompt 是否注入 `[WECOM_BRIDGE]` / `[WECOM_DELEGATED_REPLY]` / `[WECOM_FILE_OUTPUT]` 指令块
    /// （对齐飞书桥的 `[FEISHU_BRIDGE]` 等三块）。默认开启。
    #[serde(default = "default_true")]
    pub bridge_directives: bool,
    /// 是否解析回复正文末尾的 `<followups>a|b|c</followups>` 并转成企微文本建议
    /// （对齐飞书桥的 followups；企微无按钮 UI，降级为「你可以继续问：」列表）。默认开启。
    #[serde(default = "default_true")]
    pub followups_enabled: bool,
    /// 本机直投产物的既有绝对根目录；只自动创建并授权 wecom-sessions/<会话 UUID>。
    /// 留空或根目录不可用时不授权新目录；已有会话附件目录、显式白名单权限不变。
    #[serde(default)]
    pub output_dir: String,
    /// 方案 D：是否聚合本轮 turn 内的多条 assistant 文本（而非只取最后一条）。
    /// 群协作 / 分步汇报时只取末条会丢成员细节；默认开启，设为 false 退回旧行为。
    #[serde(default = "default_true")]
    pub aggregate_turn_replies: bool,
    /// 是否让目标 Bot 通过「群房间 automation」在群里 @ 成员协作（群可见）。
    /// true 时无论 mail/direct，Bot 收到桥接消息都会建一次性群 automation 在群里发言；
    /// false 时维持旧行为（mail 走私聊 agent mail、direct 私聊直答）。默认 false。
    #[serde(default)]
    pub group_collab: bool,
    /// `cli_orchestration` 模式下是否尝试通过 `--wait` / `inbox` 等待并回传 Bot 回复
    #[serde(default = "default_true")]
    pub orchestration_wait_reply: bool,
    /// `cli_orchestration` / `bot:*` 模式的发送方（邮箱）终端句柄；留空时读取 ORCA_TERMINAL_HANDLE 或自动查找含 wecom 的专用终端
    #[serde(default)]
    pub orchestration_from: String,
    /// 未找到专用邮箱终端或旧句柄失效时，是否自动执行 `orca terminal create --title "wecom-bridge" --json` 自愈
    #[serde(default = "default_true")]
    pub orchestration_auto_create_mailbox: bool,
    /// 仅 backend = "http" 时使用
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub token: String,
    #[serde(default = "default_orca_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_ack_delay_ms")]
    pub ack_delay_ms: u64,
    #[serde(default)]
    pub mcp_endpoint: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WeComWsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_ws_url")]
    pub url: String,
    #[serde(default)]
    pub bot_id: String,
    #[serde(default)]
    pub secret: String,
    #[serde(default = "default_heartbeat_secs")]
    pub heartbeat_interval_secs: u64,
    #[serde(default = "default_reconnect_min_secs")]
    pub reconnect_min_backoff_secs: u64,
    #[serde(default = "default_reconnect_max_secs")]
    pub reconnect_max_backoff_secs: u64,
    #[serde(default = "default_true")]
    pub streaming_reply: bool,
    #[serde(default = "default_pair_base_url")]
    pub pair_base_url: String,
    #[serde(default = "default_pair_source")]
    pub pair_source: String,
    #[serde(default = "default_pair_poll_secs")]
    pub pair_poll_interval_secs: u64,
    #[serde(default = "default_pair_timeout_secs")]
    pub pair_timeout_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WeComCallbackConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    #[serde(default = "default_callback_path")]
    pub callback_path: String,
    #[serde(default)]
    pub corp_id: String,
    #[serde(default)]
    pub agent_id: i64,
    #[serde(default)]
    pub corp_secret: String,
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub encoding_aes_key: String,
    #[serde(default = "default_wecom_api_base")]
    pub api_base_url: String,
}

impl AppConfig {
    /// 账号未覆盖的字段继承全局 Orca 配置。
    pub fn orca_for_account(&self, id: &str) -> OrcaConfig {
        let mut cfg = self.orca.clone();
        if let Some(a) = self.wecom_accounts.iter().find(|a| a.id.trim() == id) {
            if let Some(v) = &a.system_prompt { cfg.system_prompt = v.clone(); }
            if let Some(v) = &a.context_dir { cfg.context_dir = v.clone(); }
            if let Some(v) = a.safety_mode { cfg.safety_mode = v; }
            if let Some(v) = a.reply_transport { cfg.reply_transport = v; }
            if let Some(v) = a.bridge_directives { cfg.bridge_directives = v; }
            if let Some(v) = a.followups_enabled { cfg.followups_enabled = v; }
            if let Some(v) = a.aggregate_turn_replies { cfg.aggregate_turn_replies = v; }
            if let Some(v) = a.group_collab { cfg.group_collab = v; }
            if let Some(v) = a.reply_context_messages { cfg.reply_context_messages = v; }
            if let Some(v) = a.reply_context_max_chars { cfg.reply_context_max_chars = v; }
            if let Some(v) = &a.output_dir { cfg.output_dir = v.clone(); }
            if let Some(v) = a.wait_timeout_ms { cfg.wait_timeout_ms = v; }
        }
        cfg
    }

    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let raw = fs::read_to_string(path.as_ref())
            .map_err(|e| BridgeError::Config(format!("无法读取配置文件: {e}")))?;
        let mut cfg: AppConfig =
            toml::from_str(&raw).map_err(|e| BridgeError::Config(format!("TOML 解析失败: {e}")))?;

        cfg.apply_env_overrides()?;
        cfg.validate()?;
        // 把相对路径锚定到 config 文件所在目录，避免从任意 cwd 启动时
        // `./data/bridge.db` / `./data/attachments` / `./data/admin.json` 落到错误位置。
        cfg.resolve_relative_paths(path.as_ref());
        Ok(cfg)
    }

    /// 将 `sqlite.path`、`media.storage_dir`、`admin.discovery_file` 三个相对路径
    /// 统一锚定到 config 文件所在目录（跨平台安全：绝对路径保持不变，相对路径 join 到 config 目录）。
    fn resolve_relative_paths(&mut self, config_path: &Path) {
        let config_dir = config_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        for target in [
            &mut self.sqlite.path,
            &mut self.media.storage_dir,
            &mut self.admin.discovery_file,
        ] {
            if !target.is_absolute() {
                *target = config_dir.join(&*target);
            }
        }
        if let Some(ref mut log_file) = self.logging.file {
            let trimmed = log_file.trim();
            if !trimmed.is_empty() && !trimmed.starts_with('~') && !Path::new(trimmed).is_absolute() {
                *log_file = config_dir.join(trimmed).to_string_lossy().into_owned();
            }
        }
        for dir in self.media.outgoing_allowed_dirs.iter_mut().chain(self.dispatch.account_dirs.values_mut().flatten()) {
            let trimmed = dir.trim();
            if !trimmed.is_empty() && !trimmed.starts_with('~') && !Path::new(trimmed).is_absolute() {
                *dir = config_dir.join(trimmed).to_string_lossy().into_owned();
            }
        }
    }

    fn apply_env_overrides(&mut self) -> Result<()> {
        if let Ok(mode) = env::var("BRIDGE_MODE") {
            self.mode = match mode.as_str() {
                "ws_bot" => RunMode::WsBot,
                "callback" => RunMode::Callback,
                "dual" => RunMode::Dual,
                other => {
                    return Err(BridgeError::Config(format!("非法 BRIDGE_MODE: {other}")));
                }
            };
        }
        if let Ok(v) = env::var("ORCA_CLI_BIN") {
            if !v.is_empty() {
                self.orca.cli_bin = v;
            }
        }
        if let Ok(v) = env::var("ORCA_TERMINAL") {
            self.orca.default_terminal = v;
        }
        if let Ok(v) = env::var("ORCA_FROM_TERMINAL") {
            self.orca.orchestration_from = v;
        }
        if let Ok(v) = env::var("ORCA_BASE_URL") {
            if !v.is_empty() {
                self.orca.base_url = v;
            }
        }
        if let Ok(v) = env::var("ORCA_TOKEN") {
            self.orca.token = v;
        }
        if let Ok(v) = env::var("ADMIN_LISTEN_ADDR") {
            if !v.trim().is_empty() {
                self.admin.listen_addr = v.trim().to_string();
            }
        }
        if let Ok(v) = env::var("ADMIN_TOKEN") {
            self.admin.token = v;
        }
        Ok(())
    }

    pub fn ws_active(&self) -> bool {
        matches!(self.mode, RunMode::WsBot | RunMode::Dual) && self.wecom_ws.enabled
    }

    pub fn callback_active(&self) -> bool {
        matches!(self.mode, RunMode::Callback | RunMode::Dual) && self.wecom_callback.enabled
    }

    pub fn is_multi_account(&self) -> bool {
        !self.wecom_accounts.is_empty()
    }

    pub fn resolved_accounts(&self) -> Vec<ResolvedAccount> {
        if self.wecom_accounts.is_empty() {
            return vec![ResolvedAccount {
                id: "default".to_string(),
                is_legacy: true,
                session_key_legacy: true,
                bot_name: self.bot_name.clone(),
                group_trigger: self.group_trigger,
                group_isolation: self.session.group_isolation,
                backend: self.orca.backend,
                default_terminal: self.orca.default_terminal.clone(),
                orchestration_from: self.orca.orchestration_from.clone(),
                ws: if self.ws_active() {
                    Some(self.wecom_ws.clone())
                } else {
                    None
                },
                callback: if self.callback_active() {
                    Some(self.wecom_callback.clone())
                } else {
                    None
                },
                allowed_users: normalize_whitelist(&self.allowed_users),
                allowed_chats: normalize_whitelist(&self.allowed_chats),
                deny_users: normalize_whitelist(&self.deny_users),
                deny_chats: normalize_whitelist(&self.deny_chats),
            }];
        }

        self.wecom_accounts
            .iter()
            .filter(|a| a.enabled)
            .map(|a| {
                let dt = a
                    .default_terminal
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let backend = a.backend.unwrap_or_else(|| {
                    if dt.starts_with("bot:") || dt.starts_with("chat:") {
                        OrcaBackend::CliOrchestration
                    } else {
                        self.orca.backend
                    }
                });
                ResolvedAccount {
                    id: a.id.trim().to_string(),
                    is_legacy: false,
                    session_key_legacy: a.session_key_legacy,
                    bot_name: a
                        .bot_name
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&self.bot_name)
                        .to_string(),
                    group_trigger: a.group_trigger.unwrap_or(self.group_trigger),
                    group_isolation: a.group_isolation.unwrap_or(self.session.group_isolation),
                    backend,
                    default_terminal: dt,
                    orchestration_from: a
                        .orchestration_from
                        .as_deref()
                        .unwrap_or("")
                        .trim()
                        .to_string(),
                    ws: a.ws.as_ref().filter(|w| w.enabled).cloned(),
                    callback: a.callback.as_ref().filter(|c| c.enabled).cloned(),
                    allowed_users: normalize_whitelist(
                        a.allowed_users.as_deref().unwrap_or(&self.allowed_users),
                    ),
                    allowed_chats: normalize_whitelist(
                        a.allowed_chats.as_deref().unwrap_or(&self.allowed_chats),
                    ),
                    deny_users: normalize_whitelist(
                        a.deny_users.as_deref().unwrap_or(&self.deny_users),
                    ),
                    deny_chats: normalize_whitelist(
                        a.deny_chats.as_deref().unwrap_or(&self.deny_chats),
                    ),
                }
            })
            .collect()
    }

    pub fn isolation_warnings(&self) -> Vec<String> {
        let accounts = self.resolved_accounts();
        if accounts.len() <= 1 {
            return Vec::new();
        }
        let mut by_target: HashMap<String, Vec<String>> = HashMap::new();
        let mut by_mailbox: HashMap<String, Vec<String>> = HashMap::new();
        let mut empty_targets = Vec::new();
        for a in &accounts {
            if !a.ws_active() && !a.callback_active() {
                continue;
            }
            let t = a.default_terminal.trim();
            if t.is_empty() || t == "active" {
                empty_targets.push(a.id.clone());
            } else {
                by_target.entry(t.to_string()).or_default().push(a.id.clone());
            }
            let m = a.orchestration_from.trim();
            if !m.is_empty() {
                by_mailbox.entry(m.to_string()).or_default().push(a.id.clone());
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

    fn validate(&self) -> Result<()> {
        if self.session.window_messages == 0 {
            return Err(BridgeError::Config("session.window_messages 必须大于 0".into()));
        }
        if self.session.summarize_threshold <= self.session.window_messages {
            return Err(BridgeError::Config(
                "session.summarize_threshold 必须大于 session.window_messages".into(),
            ));
        }
        if self.session.max_chunk_bytes < 256 {
            return Err(BridgeError::Config(
                "session.max_chunk_bytes 不应小于 256 字节".into(),
            ));
        }
        if [self.dispatch.global_limit, self.dispatch.account_limit, self.dispatch.agent_limit]
            .iter().any(|&n| n == 0 || n > tokio::sync::Semaphore::MAX_PERMITS) {
            return Err(BridgeError::Config("dispatch 并发限制超出有效范围".into()));
        }
        if self.queue_capacity == 0 || self.worker_concurrency == 0 {
            return Err(BridgeError::Config(
                "queue_capacity 和 worker_concurrency 必须大于 0".into(),
            ));
        }

        if self.wecom_accounts.is_empty() {
            if self.ws_active() {
                validate_ws_config(&self.wecom_ws, "wecom_ws")?;
            }
            if self.callback_active() {
                validate_callback_config(&self.wecom_callback, "wecom_callback")?;
            }
            if self.orca.backend == OrcaBackend::Http && self.orca.base_url.trim().is_empty() {
                return Err(BridgeError::Config(
                    "orca.backend = \"http\" 时必须配置 orca.base_url".into(),
                ));
            }
            // 管理 API 开启时允许全部停用：进程与面板继续运行，用户可随时从面板重新启用。
            if !self.ws_active() && !self.callback_active() && !self.admin.enabled {
                return Err(BridgeError::Config(
                    "至少需要启用 ws_bot 或 callback 其中一种接入模式".into(),
                ));
            }
        } else {
            let mut seen_ids = std::collections::HashSet::new();
            let mut seen_bot_ids = std::collections::HashSet::new();
            let mut seen_corp_agents = std::collections::HashSet::new();
            let mut seen_cb_routes: Vec<(String, String, String)> = Vec::new();
            let mut legacy_session_key_owner: Option<String> = None;
            let mut active_count = 0usize;

            for acct in &self.wecom_accounts {
                let id = acct.id.trim();
                if !is_valid_account_id(id) {
                    return Err(BridgeError::Config(format!(
                        "wecom_accounts.id `{id}` 非法（需 1..=32 位字母/数字/_/-，且不能为 default/dm/group）"
                    )));
                }
                if !seen_ids.insert(id.to_string()) {
                    return Err(BridgeError::Config(format!(
                        "wecom_accounts.id `{id}` 重复"
                    )));
                }
                // `session_key_legacy` 让账号沿用旧版 `wecom` key 前缀，只能有一个账号开启，
                // 否则两个账号会共用同一 key 空间、互相串会话与 `/use` 路由记忆。
                // 放在 enabled 判断之前：被禁用的账号一旦日后启用同样会冲突。
                if acct.session_key_legacy {
                    if let Some(prev) = legacy_session_key_owner.replace(id.to_string()) {
                        return Err(BridgeError::Config(format!(
                            "session_key_legacy 只能由一个账号开启（`{prev}` 与 `{id}` 同时开启会导致两者共用旧版 `wecom` key 空间而串会话）"
                        )));
                    }
                }
                if !acct.enabled {
                    continue;
                }
                let mut has_channel = false;
                if let Some(ref ws) = acct.ws {
                    if ws.enabled {
                        validate_ws_config(ws, &format!("wecom_accounts[{id}].ws"))?;
                        let bid = ws.bot_id.trim().to_string();
                        if !seen_bot_ids.insert(bid.clone()) {
                            return Err(BridgeError::Config(format!(
                                "多个企微账号重复使用相同的 ws.bot_id `{bid}`"
                            )));
                        }
                        has_channel = true;
                    }
                }
                if let Some(ref cb) = acct.callback {
                    if cb.enabled {
                        validate_callback_config(cb, &format!("wecom_accounts[{id}].callback"))?;
                        let corp_agent = (cb.corp_id.trim().to_string(), cb.agent_id);
                        if !seen_corp_agents.insert(corp_agent) {
                            return Err(BridgeError::Config(format!(
                                "多个企微账号重复使用相同的 corp_id/agent_id（账号 `{id}`）"
                            )));
                        }
                        let norm_path = {
                            let p = cb.callback_path.trim();
                            if p.len() > 1 {
                                p.trim_end_matches('/').to_string()
                            } else {
                                p.to_string()
                            }
                        };
                        let addr_key = cb.listen_addr.trim().to_string();
                        let (host, port) = addr_key
                            .parse::<std::net::SocketAddr>()
                            .map(|sa| (sa.ip().to_string(), sa.port().to_string()))
                            .unwrap_or_else(|_| match addr_key.rsplit_once(':') {
                                Some((h, p)) => (
                                    h.trim_matches(['[', ']']).to_string(),
                                    p.to_string(),
                                ),
                                None => (addr_key.clone(), String::new()),
                            });
                        let route_conflict =
                            seen_cb_routes.iter().any(|(prev_host, prev_port, prev_path)| {
                                *prev_path == norm_path
                                    && *prev_port == port
                                    && (*prev_host == host
                                        || matches!(prev_host.as_str(), "0.0.0.0" | "::")
                                        || matches!(host.as_str(), "0.0.0.0" | "::"))
                            });
                        if route_conflict {
                            return Err(BridgeError::Config(format!(
                                "多个企微账号重复绑定了冲突的回调地址与路径（账号 `{id}`: {} {}）",
                                cb.listen_addr, cb.callback_path
                            )));
                        }
                        seen_cb_routes.push((host, port, norm_path));
                        has_channel = true;
                    }
                }
                let dt = acct.default_terminal.as_deref().unwrap_or("").trim();
                let effective_backend = acct.backend.unwrap_or_else(|| {
                    if dt.starts_with("bot:") || dt.starts_with("chat:") {
                        OrcaBackend::CliOrchestration
                    } else {
                        self.orca.backend
                    }
                });
                if has_channel
                    && effective_backend == OrcaBackend::Http
                    && self.orca.base_url.trim().is_empty()
                {
                    return Err(BridgeError::Config(format!(
                        "账号 `{id}` 启用 http 后端时必须配置 orca.base_url"
                    )));
                }
                if has_channel {
                    active_count += 1;
                }
            }
            // 管理 API 开启时允许所有账号都被停用（enabled = false）：保留管理 API 供面板重新启用。
            if active_count == 0 && !self.admin.enabled {
                return Err(BridgeError::Config(
                    "wecom_accounts 中至少需要一个启用 ws 或 callback 的账号".into(),
                ));
            }
        }

        if self.admin.enabled {
            let addr: std::net::SocketAddr = self
                .admin
                .listen_addr
                .trim()
                .parse()
                .map_err(|e| BridgeError::Config(format!("admin.listen_addr 不是合法地址: {e}")))?;
            if !addr.ip().is_loopback() {
                return Err(BridgeError::Config(
                    "admin.listen_addr 出于安全考虑必须绑定到回环地址 (127.0.0.1 / ::1)".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn resolve_bot_id(&self, alias: &str) -> String {
        self.session
            .bots
            .get(alias)
            .cloned()
            .unwrap_or_else(|| alias.to_string())
    }
}

fn default_queue_capacity() -> usize {
    256
}
fn default_worker_concurrency() -> usize {
    4
}
fn default_group_trigger() -> GroupTrigger {
    GroupTrigger::MentionOnly
}
fn default_bot_name() -> String {
    "Orca".into()
}
fn default_dedup_ttl_hours() -> u64 {
    72
}
fn default_group_isolation() -> GroupIsolation {
    GroupIsolation::PerUser
}
fn default_window_messages() -> usize {
    20
}
fn default_summarize_threshold() -> usize {
    28
}
fn default_max_chunk_bytes() -> usize {
    1800
}
fn default_bot_alias() -> String {
    "default".into()
}
fn default_max_download_bytes() -> u64 {
    20 * 1024 * 1024
}
fn default_max_image_upload_bytes() -> u64 {
    10 * 1024 * 1024
}
fn default_max_file_upload_bytes() -> u64 {
    20 * 1024 * 1024
}
fn default_max_inline_image_bytes() -> u64 {
    4 * 1024 * 1024
}
fn default_retention_days() -> u64 {
    7
}
fn default_orca_backend() -> OrcaBackend {
    OrcaBackend::CliTerminal
}
fn default_orca_cli_bin() -> String {
    "orca".into()
}
fn default_orca_wait_timeout_ms() -> u64 {
    // 与飞书桥 `timeoutSec = 600` 看齐：企微长任务不应比飞书更早被判超时。
    600_000
}
fn default_orca_read_limit() -> u32 {
    1000
}
fn default_reply_context_messages() -> usize {
    20
}
fn default_reply_context_max_chars() -> usize {
    500
}
/// 与飞书桥 `systemPrompt` 原文保持一致，保证两条链路的行为基线相同。
fn default_system_prompt() -> String {
    "你是一名通过企业微信与用户协作的全能智能助手。\n\n\
     ## 回复与行事准则\n\
     - 准确理解用户意图，回复清晰、精炼、有条理，善用 Markdown 分段与列表提升可读性。\n\
     - 无论是日常问答、信息总结、文案写作，还是结合本地工作区处理文档与任务，都基于事实作答；不确定时坦诚说明。\n\
     - 涉及删除文件、覆盖重要内容或执行高风险操作前，必须先说明影响并征得用户确认。\n\
     - 严禁泄露密钥、Token、密码等敏感信息。"
        .into()
}
fn default_orca_timeout_secs() -> u64 {
    180
}
fn default_ack_delay_ms() -> u64 {
    1200
}
fn default_ws_url() -> String {
    "wss://openws.work.weixin.qq.com".into()
}
fn default_heartbeat_secs() -> u64 {
    30
}
fn default_reconnect_min_secs() -> u64 {
    2
}
fn default_reconnect_max_secs() -> u64 {
    60
}
fn default_listen_addr() -> String {
    "0.0.0.0:8080".into()
}
fn default_callback_path() -> String {
    "/wecom/callback".into()
}
fn default_wecom_api_base() -> String {
    "https://qyapi.weixin.qq.com".into()
}
fn default_true() -> bool {
    true
}
fn default_pair_base_url() -> String {
    "https://work.weixin.qq.com".into()
}
fn default_pair_source() -> String {
    "wecom-orca-bridge".into()
}
fn default_pair_poll_secs() -> u64 {
    3
}
fn default_pair_timeout_secs() -> u64 {
    180
}
fn default_admin_listen_addr() -> String {
    "127.0.0.1:9488".into()
}
fn default_admin_discovery_file() -> PathBuf {
    PathBuf::from("./data/admin.json")
}

fn validate_ws_config(ws: &WeComWsConfig, section: &str) -> Result<()> {
    if ws.bot_id.trim().is_empty() || ws.secret.trim().is_empty() {
        return Err(BridgeError::Config(format!(
            "启用 {section} 时必须提供 bot_id 与 secret"
        )));
    }
    let ws_url = ws.url.trim();
    if !ws_url.starts_with("wss://") && !ws_url.starts_with("ws://") {
        return Err(BridgeError::Config(format!(
            "{section}.url 必须以 wss:// 或 ws:// 开头"
        )));
    }
    let pair_base = ws.pair_base_url.trim();
    if !pair_base.is_empty()
        && !pair_base.starts_with("https://")
        && !pair_base.starts_with("http://")
    {
        return Err(BridgeError::Config(format!(
            "{section}.pair_base_url 必须以 https:// 或 http:// 开头"
        )));
    }
    Ok(())
}

fn validate_callback_config(cb: &WeComCallbackConfig, section: &str) -> Result<()> {
    if cb.corp_id.trim().is_empty()
        || cb.corp_secret.trim().is_empty()
        || cb.token.trim().is_empty()
        || cb.encoding_aes_key.trim().is_empty()
    {
        return Err(BridgeError::Config(format!(
            "启用 {section} 时必须提供 corp_id / corp_secret / token / encoding_aes_key"
        )));
    }
    if !cb.callback_path.trim().starts_with('/') {
        return Err(BridgeError::Config(format!(
            "{section}.callback_path 必须以 / 开头"
        )));
    }
    let api_base = cb.api_base_url.trim();
    if !api_base.is_empty()
        && !api_base.starts_with("https://")
        && !api_base.starts_with("http://")
    {
        return Err(BridgeError::Config(format!(
            "{section}.api_base_url 必须以 https:// 或 http:// 开头"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::SessionStore;
    use crate::types::ChatScope;

    fn account(id: &str, session_key_legacy: bool) -> ResolvedAccount {
        ResolvedAccount {
            id: id.to_string(),
            is_legacy: false,
            session_key_legacy,
            bot_name: "Bot".to_string(),
            group_trigger: GroupTrigger::MentionOnly,
            group_isolation: GroupIsolation::PerUser,
            backend: OrcaBackend::CliOrchestration,
            default_terminal: "bot:x".to_string(),
            orchestration_from: String::new(),
            ws: None,
            callback: None,
            allowed_users: Vec::new(),
            allowed_chats: Vec::new(),
            deny_users: Vec::new(),
            deny_chats: Vec::new(),
        }
    }

    #[test]
    fn migrated_account_reuses_legacy_key_prefix() {
        assert_eq!(account("main", true).session_key_account_id(), "default");
        assert_eq!(account("ops", false).session_key_account_id(), "ops");
    }

    #[test]
    fn migrated_and_named_accounts_do_not_collide() {
        let scope = ChatScope::Direct {
            user_id: "u1".to_string(),
        };
        let migrated = account("main", true);
        let named = account("ops", false);

        let legacy_key = SessionStore::build_session_key_for_account(
            migrated.session_key_account_id(),
            &scope,
            GroupIsolation::PerUser,
            "alias",
        );
        let named_key = SessionStore::build_session_key_for_account(
            named.session_key_account_id(),
            &scope,
            GroupIsolation::PerUser,
            "alias",
        );

        // 迁移账号沿用旧版 `wecom` 前缀，迁移前的 SQLite 记录无需改名即可继续命中
        assert_eq!(legacy_key, "wecom:dm:u1:alias");
        assert_eq!(named_key, "wecom:ops:dm:u1:alias");
        assert_ne!(legacy_key, named_key);
    }

    #[test]
    fn migrated_account_keeps_legacy_route_and_dedup_keys() {
        let scope = ChatScope::Group {
            chat_id: "g1".to_string(),
            user_id: "u1".to_string(),
        };
        let migrated = account("main", true);

        assert_eq!(
            SessionStore::route_scope_key_for_account(
                migrated.session_key_account_id(),
                &scope,
                GroupIsolation::PerUser,
            ),
            "wecom:group:g1:u1"
        );
        assert_eq!(
            SessionStore::dedup_key(migrated.session_key_account_id(), "msg-1"),
            "msg-1"
        );
    }
}

#[cfg(test)]
mod path_resolve_tests {
    use super::*;
    use crate::setup::DEFAULT_STARTER_TOML;

    #[test]
    fn 相对路径锚定到配置目录() {
        let dir = std::env::temp_dir().join(format!("wecom-cfg-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("config.toml");
        // 填假凭证让 validate 通过（本测试只关心路径解析）
        let toml = DEFAULT_STARTER_TOML
            .replace("bot_id = \"\"", "bot_id = \"test-bot-id\"")
            .replace("secret = \"\"", "secret = \"test-secret\"");
        std::fs::write(&cfg_path, toml).unwrap();

        let cfg = AppConfig::load(&cfg_path).expect("加载配置失败");

        // 三个相对路径都应变成基于 config 目录的绝对路径
        assert!(cfg.sqlite.path.is_absolute());
        assert!(cfg.media.storage_dir.is_absolute());
        assert!(cfg.admin.discovery_file.is_absolute());
        assert_eq!(cfg.sqlite.path, dir.join("data/bridge.db"));
        assert_eq!(cfg.media.storage_dir, dir.join("data/attachments"));
        assert_eq!(cfg.admin.discovery_file, dir.join("data/admin.json"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn 绝对路径保持不变() {
        let dir = std::env::temp_dir().join(format!("wecom-cfg-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        // 把 sqlite.path 改成绝对路径（正斜杠避免 TOML 反斜杠转义），并填假凭证过 validate
        let abs_db = dir.join("bridge.db");
        let abs_db_str = abs_db.to_string_lossy().replace('\\', "/");
        let toml = DEFAULT_STARTER_TOML
            .replace("./data/bridge.db", &abs_db_str)
            .replace("bot_id = \"\"", "bot_id = \"test-bot-id\"")
            .replace("secret = \"\"", "secret = \"test-secret\"");
        let cfg_path = dir.join("config.toml");
        std::fs::write(&cfg_path, toml).unwrap();

        let cfg = AppConfig::load(&cfg_path).expect("加载配置失败");
        // 绝对路径保持不变，不被二次 join（比较时归一化分隔符）
        assert!(cfg.sqlite.path.is_absolute());
        assert_eq!(
            cfg.sqlite.path.to_string_lossy().replace('\\', "/"),
            abs_db.to_string_lossy().replace('\\', "/")
        );
        // 相对路径仍被锚定
        assert!(cfg.media.storage_dir.is_absolute());

        std::fs::remove_dir_all(&dir).ok();
    }
}

#[cfg(test)]
mod media_outgoing_tests {
    use super::*;

    fn base_toml(accounts: &str) -> String {
        format!(
            r#"
mode = "ws_bot"
[sqlite]
path = "./data/bridge.db"
[session]
window_messages = 10
[media]
storage_dir = "./data/attachments"
[orca]
backend = "cli_orchestration"
[wecom_ws]
enabled = false
[wecom_callback]
{accounts}
"#
        )
    }

    #[test]
    fn outgoing_allowed_dirs_parses_from_media_section() {
        let raw = base_toml("").replace(
            "storage_dir = \"./data/attachments\"",
            "storage_dir = \"./data/attachments\"\noutgoing_allowed_dirs = [\"/srv/reports\"]",
        );
        let cfg: AppConfig = toml::from_str(&raw).unwrap();
        assert_eq!(cfg.media.outgoing_allowed_dirs, vec!["/srv/reports".to_string()]);
    }

    #[test]
    fn media_allow_proxy_defaults_to_false_and_parses_true() {
        let cfg: AppConfig = toml::from_str(&base_toml("")).unwrap();
        assert!(!cfg.media.allow_proxy, "media.allow_proxy 默认必须为 false");
        let raw = base_toml("").replace(
            "storage_dir = \"./data/attachments\"",
            "storage_dir = \"./data/attachments\"\nallow_proxy = true",
        );
        let cfg: AppConfig = toml::from_str(&raw).unwrap();
        assert!(cfg.media.allow_proxy);
    }

    #[test]
    fn whitelist_and_logging_defaults_and_account_override() {
        let raw = r#"
mode = "ws_bot"
allowed_users = [" alice ", ""]
allowed_chats = ["chat-1"]

[sqlite]
path = "./data/test.db"

[session]
window_messages = 10

[media]
storage_dir = "./data/media"

[orca]
backend = "cli_orchestration"

[wecom_ws]
enabled = false

[wecom_callback]
enabled = false

[[wecom_accounts]]
id = "a1"
enabled = true
[wecom_accounts.ws]
enabled = true
bot_id = "b1"
secret = "s1"

[[wecom_accounts]]
id = "a2"
enabled = true
allowed_users = ["bob"]
allowed_chats = []
[wecom_accounts.ws]
enabled = true
bot_id = "b2"
secret = "s2"
"#;
        let cfg: AppConfig = toml::from_str(raw).expect("parse config");
        assert_eq!(cfg.logging.file, None);
        assert_eq!(cfg.logging.max_bytes, DEFAULT_LOG_MAX_BYTES);
        assert_eq!(cfg.logging.keep_files, DEFAULT_LOG_KEEP_FILES);
        let accts = cfg.resolved_accounts();
        assert_eq!(accts.len(), 2);
        // a1 继承顶层白名单并自动 trim/去空
        assert_eq!(accts[0].allowed_users, vec!["alice"]);
        assert_eq!(accts[0].allowed_chats, vec!["chat-1"]);
        // a2 显式覆盖白名单
        assert_eq!(accts[1].allowed_users, vec!["bob"]);
        assert!(accts[1].allowed_chats.is_empty());
    }
}

#[cfg(test)]
mod wec19_all_disabled_tests {
    use super::*;

    #[test]
    fn all_accounts_disabled_loads_when_admin_enabled_and_fails_otherwise() {
        let multi = r#"
mode = "ws_bot"
[sqlite]
path = "./data/bridge.db"
[session]
[media]
storage_dir = "./data/attachments"
[orca]
[wecom_ws]
[wecom_callback]
[admin]
enabled = true
[[wecom_accounts]]
id = "OrcaMac"
enabled = false
[wecom_accounts.ws]
enabled = true
bot_id = "bot_a"
secret = "sec_a"
[[wecom_accounts]]
id = "main"
enabled = false
[wecom_accounts.ws]
enabled = true
bot_id = "bot_b"
secret = "sec_b"
"#;
        let cfg: AppConfig = toml::from_str(multi).unwrap();
        assert!(cfg.validate().is_ok());
        assert!(cfg.resolved_accounts().is_empty());

        let no_admin = multi.replace("[admin]\nenabled = true", "[admin]\nenabled = false");
        let cfg: AppConfig = toml::from_str(&no_admin).unwrap();
        assert!(cfg.validate().is_err());

        let legacy = "mode = \"ws_bot\"\n[sqlite]\npath = \"./data/bridge.db\"\n[session]\n[media]\nstorage_dir = \"./data/attachments\"\n[orca]\n[wecom_callback]\n[admin]\nenabled = true\n[wecom_ws]\nenabled = false\nbot_id = \"b\"\nsecret = \"s\"\n";
        let cfg: AppConfig = toml::from_str(legacy).unwrap();
        assert!(cfg.validate().is_ok());
        let cfg: AppConfig = toml::from_str(&legacy.replace("enabled = true", "enabled = false")).unwrap();
        assert!(cfg.validate().is_err());
    }
}
