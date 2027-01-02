use crate::chunker::split_markdown_utf8;
use crate::config::{AppConfig, GroupIsolation, GroupTrigger, OrcaBackend};
use crate::error::{BridgeError, Result};
use crate::media::MediaManager;
use crate::orca::OrcaClient;
use crate::session::SessionStore;
use crate::telemetry::{generate_turn_id, global_metrics};
use crate::types::{IncomingMessage, OutgoingMessage, SavedAttachment, TransportKind};
use crate::wecom::api::WeComAppClient;
use crate::wecom::ws_bot::{build_confirm_card, build_followup_card, build_stopped_template_card, WsBotSender, CONFIRM_APPROVE_KEY_PREFIX, CONFIRM_DENY_KEY_PREFIX, FOLLOWUP_EVENT_KEY_PREFIX, STOP_TASK_DONE_KEY, STOP_TASK_EVENT_KEY};
use serde_json::json;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify, RwLock};
use tracing::Instrument;
use uuid::Uuid;

/// 企微 markdown 主动推送单条 content 的安全上限（与 ws_bot::MARKDOWN_MAX_BYTES 一致）
pub const CHUNK_BYTES_UPPER_BOUND: usize = crate::wecom::ws_bot::MARKDOWN_MAX_BYTES;
pub const CHUNK_BYTES_LOWER_BOUND: usize = 256;
/// 企微自建应用（回调模式）markdown 消息 content 上限 2048 字节
pub const APP_MARKDOWN_MAX_BYTES: usize = 2048;

/// 将配置的 session.max_chunk_bytes 限制在 [256, MARKDOWN_MAX_BYTES] 内，作为 markdown 分片大小。
pub fn effective_chunk_bytes(configured: usize) -> usize {
    configured.clamp(CHUNK_BYTES_LOWER_BOUND, CHUNK_BYTES_UPPER_BOUND)
}

/// 同步回复中的 FILE: 标记解析结果
pub struct SyncFileMarks {
    pub text: String,
    pub attachments: Vec<crate::types::OutgoingAttachment>,
}

/// 同步回复路径：解析正文中的 FILE: 标记（按安全策略校验），合法文件并入附件，被拦截或不存在时附带提示。
pub fn apply_sync_file_marks(
    out: &OutgoingMessage,
    policy: &crate::orca::FileMarkPolicy,
) -> SyncFileMarks {
    let parsed = crate::orca::parse_file_marks_ordered(&out.text, policy, false);
    let mut text = parsed.text;
    if let Some(notice) = crate::orca::blocked_file_marks_notice(parsed.blocked) {
        text.push_str(&notice);
    }
    if let Some(notice) = crate::orca::missing_file_marks_notice(parsed.missing) {
        text.push_str(&notice);
    }
    let mut all = out.attachments.clone();
    for item in parsed.items {
        if let crate::orca::FileMarkItem::Local(att) = item {
            all.push(att);
        }
    }
    SyncFileMarks {
        text,
        attachments: all,
    }
}

fn attachment_part(
    att: &crate::types::OutgoingAttachment,
    origins: &HashMap<std::path::PathBuf, (String, String)>,
) -> String {
    match origins.get(&att.local_path) {
        Some((host, path)) => format!("remote:{host:?}:{path:?}"),
        None => format!("local:{:?}", att.local_path),
    }
}

/// FILE: 标记解析结果（含远程 SSH Target 拉取的临时文件，发送后必须清理）
pub struct ResolvedFileMarks {
    pub text: String,
    pub attachments: Vec<crate::types::OutgoingAttachment>,
    pub blocked: usize,
    pub missing: usize,
    pub origins: HashMap<std::path::PathBuf,(String,String)>,
    pub remote_temps: Vec<std::path::PathBuf>,
    pub remote_failed: usize,
}

/// 解析回复正文中的 FILE: 标记。
/// 本机目标（on_host = None）完全沿用原本地策略；远程 SSH Target Bot 时，
/// 对通过远程路径安全校验的 `/` 绝对路径，优先用 scp 从远程主机拉取到桥接临时目录后作为附件（避免误传本机同名文件）。
/// 多个 FILE: 按原文出现顺序逐个处理，本机文件与远程文件不会互相打乱顺序。
pub async fn resolve_file_marks_maybe_remote(
    text: &str,
    policy: &crate::orca::FileMarkPolicy,
    on_host: Option<&str>,
) -> ResolvedFileMarks {
    let remote_host = on_host
        .map(str::trim)
        .filter(|h| !h.is_empty() && crate::orca::is_valid_remote_host(h));
    let parsed = crate::orca::parse_file_marks_ordered(text, policy, remote_host.is_some());
    let mut attachments = Vec::new();
    let mut remote_temps = Vec::new();
    let mut origins = HashMap::new();
    let mut remote_failed = 0usize;
    for item in parsed.items {
        match item {
            crate::orca::FileMarkItem::Local(att) => attachments.push(att),
            crate::orca::FileMarkItem::Remote(remote_path) => {
                let Some(host) = remote_host else {
                    continue;
                };
                match crate::media::fetch_remote_file(host, &remote_path, policy.max_file_bytes).await {
                    Ok(local) => {
                        let local_for_sniff = local.clone();
                        let kind = tokio::task::spawn_blocking(move || {
                            use std::io::Read;
                            let head = std::fs::File::open(&local_for_sniff).ok().and_then(|mut f| {
                                let mut buf = [0u8; 8];
                                f.read_exact(&mut buf).ok().map(|_| buf)
                            });
                            if head
                                .as_ref()
                                .map(|h| crate::media::sniff_image_kind(h).is_some())
                                .unwrap_or(false)
                            {
                                crate::types::MediaKind::Image
                            } else {
                                crate::types::MediaKind::File
                            }
                        })
                        .await
                        .unwrap_or(crate::types::MediaKind::File);
                        let file_name = remote_path
                            .rsplit('/')
                            .next()
                            .filter(|n| !n.is_empty())
                            .unwrap_or("file")
                            .to_string();
                        tracing::info!(on_host = %host, remote_path = %remote_path, file = %file_name, "已从远程 SSH Target 拉取 FILE 文件");
                        origins.insert(local.clone(),(host.to_string(),remote_path.clone()));
                        remote_temps.push(local.clone());
                        attachments.push(crate::types::OutgoingAttachment {
                            kind,
                            file_name,
                            local_path: local,
                        });
                    }
                    Err(reason) => {
                        remote_failed += 1;
                        tracing::warn!(on_host = %host, remote_path = %remote_path, reason = %reason, "从远程 SSH Target 拉取 FILE 文件失败");
                    }
                }
            }
        }
    }
    ResolvedFileMarks {
        text: parsed.text,
        origins,
        attachments,
        blocked: parsed.blocked,
        missing: parsed.missing,
        remote_temps,
        remote_failed,
    }
}

/// 远程文件拉取失败时的用户可见提示。
pub fn remote_file_fetch_failed_notice(failed: usize) -> Option<String> {
    if failed == 0 {
        return None;
    }
    Some(format!(
        "\n\n> ⚠️ 有 {failed} 个远程文件未能从 SSH Target 自动拉取回传，请检查远程路径是否存在以及本机到该主机的 SSH 连接。"
    ))
}

/// 从目标字符串（bot:<name>[@<host>] / chat:<name>[@<host>]/<chat-id> / <name>[@<host>]）提取远程主机。
pub fn remote_host_in_target(target: &str) -> Option<String> {
    let s = target.trim();
    let raw = if let Some(rest) = s.strip_prefix("chat:") {
        rest.split('/').next().unwrap_or("")
    } else {
        s
    };
    let (_, host) = crate::orca::split_bot_name_and_host(raw);
    host.map(str::trim)
        .filter(|h| !h.is_empty() && crate::orca::is_valid_remote_host(h))
        .map(str::to_string)
}

/// 根据会话记录的目标（可能是别名 active/default）与账号 default_terminal 解析本轮实际目标的远程主机。
/// 目标未显式带 @<host> 时，对照在线 Bot 列表按唯一远程主机兜底（与投递时的自动识别一致）。
pub async fn resolve_on_host_for_label(
    orca: &OrcaClient,
    label: &str,
    orca_session_id: &str,
    cli_bin: &str,
) -> Option<String> {
    let default_terminal = orca.runtime_default_terminal().await;
    let effective =
        crate::orca::resolve_orchestration_target(label, &default_terminal, orca_session_id);
    if effective.starts_with("orca_session_id:") || effective.starts_with("term:") {
        return None;
    }
    if let Some(h) = remote_host_in_target(&effective) {
        return Some(h);
    }
    let is_bot_like = effective.starts_with("bot:") || effective.starts_with("chat:");
    if !is_bot_like {
        return None;
    }
    let raw = if let Some(rest) = effective.strip_prefix("chat:") {
        rest.split('/').next().unwrap_or("")
    } else {
        effective.as_str()
    };
    let (name, _) = crate::orca::split_bot_name_and_host(raw);
    if name.is_empty() {
        return None;
    }
    let live = crate::bot_sync::live_bots_cached(cli_bin).await;
    match crate::orca::resolve_bare_bot_host(name, &live) {
        Ok(Some(h)) if crate::orca::is_valid_remote_host(&h) => Some(h),
        _ => None,
    }
}

/// 进程级「接入门控」：优雅退出开始时关闭，WS 长连接与自建应用回调不再把新消息放入入站队列，
/// 但 WS 长连接保持在线，供在途异步回复继续回传。
///
/// 入队方先取得读锁（acquire_enqueue），在持有读锁期间检查开关并完成入队；
/// close 取得写锁后才把开关置为 false。因此 close 返回时，所有先前已取得
/// 读锁的入队都已结束，之后的入队都会看到关闭状态，消除「检查开关后、入队前」被关停插入的竞态。
/// 正常运行时多个入队方并发持有读锁，互不阻塞。
#[derive(Clone)]
pub struct IntakeGate {
    open: Arc<RwLock<bool>>,
}

impl Default for IntakeGate {
    fn default() -> Self {
        Self::new()
    }
}

impl IntakeGate {
    pub fn new() -> Self {
        Self {
            open: Arc::new(RwLock::new(true)),
        }
    }

    /// 关闭接入：等待所有正在进行的入队结束后返回
    pub async fn close(&self) {
        *self.open.write().await = false;
    }

    /// 当前是否仍接收新消息（仅用于快速判断；入队必须通过 acquire_enqueue）
    pub async fn is_open(&self) -> bool {
        *self.open.read().await
    }

    /// 取得入队许可：返回的读锁必须一直持有到入队完成；接入已关闭时返回 None。
    pub async fn acquire_enqueue(&self) -> Option<tokio::sync::OwnedRwLockReadGuard<bool>> {
        let guard = Arc::clone(&self.open).read_owned().await;
        if *guard {
            Some(guard)
        } else {
            None
        }
    }
}

static INTAKE_GATE: std::sync::OnceLock<IntakeGate> = std::sync::OnceLock::new();

/// 全局接入门控
pub fn intake_gate() -> &'static IntakeGate {
    INTAKE_GATE.get_or_init(IntakeGate::new)
}

/// 关闭消息接入（优雅退出第一步）。返回后保证不再有新消息进入入站队列。
pub async fn close_intake() {
    intake_gate().close().await;
}

/// 当前是否仍接收新消息
pub async fn intake_open() -> bool {
    intake_gate().is_open().await
}

/// 在途后台异步回复任务计数器（零依赖：原子计数 + Notify）。
/// 优雅退出时等待这些 detached 任务收尾，避免重启瞬间丢失正在等待的 Orca 回复。
#[derive(Clone, Default)]
pub struct InFlightTracker {
    inner: Arc<InFlightInner>,
}

#[derive(Default)]
struct InFlightInner {
    count: AtomicUsize,
    notify: Notify,
}

/// RAII 计数守卫：无论任务正常结束、提前 return 还是 panic，Drop 都会减计数并唤醒等待者。
pub struct InFlightGuard {
    inner: Arc<InFlightInner>,
}

impl InFlightTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn track(&self) -> InFlightGuard {
        self.inner.count.fetch_add(1, Ordering::SeqCst);
        InFlightGuard {
            inner: self.inner.clone(),
        }
    }

    pub fn count(&self) -> usize {
        self.inner.count.load(Ordering::SeqCst)
    }

    /// 等待在途任务归零；timeout 内未归零返回 false。0 个在途时立即返回。
    pub async fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.count() == 0 {
                return true;
            }
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            // 先注册等待，再复查计数，避免在检查与等待之间错过通知
            notified.as_mut().enable();
            if self.count() == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.count() == 0;
            }
        }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.inner.count.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.inner.notify.notify_waiters();
        }
    }
}

/// session_generations 的软上限：超过后清理当前没有活跃会话锁的条目
pub const SESSION_GENERATIONS_SOFT_CAP: usize = 512;

/// 流式进度占位 / 步骤刷新文案底部附带的醒目 /stop 提示（最终回复 finish=true 会整体替换进度文本，提示随之消失）
pub const STOP_PROGRESS_HINT: &str = "\n\n🔶 **任务操作**\n- `/tasks` 查看任务编号\n- `/stop 编号` 停止已关联的本机直投任务回传\n\n⚠️ 停止回传不等于 Orca 已终止。";

const TASK_STOP_CAUTION: &str = "⚠️ 停止回传不等于 Orca 已终止。";

fn has_scoped_task_controls(text: &str) -> bool {
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some(id) = line.strip_prefix("🔶 **任务 #").and_then(|v| v.strip_suffix("**")) {
            if id.parse::<i64>().is_ok()
                && lines.next().is_some_and(|v| v == format!("- `/progress {id}` 查看进度")) {
                return true;
            }
        }
    }
    false
}

/// 在流式进度文案底部追加操作提示（幂等，不覆盖已有任务范围）
pub fn with_stop_progress_hint(text: &str) -> String {
    if text.contains(STOP_PROGRESS_HINT.trim_start())
        || has_scoped_task_controls(text)
        || text.contains("停止 Bridge 回传，不保证 Orca 终止") {
        text.to_string()
    } else {
        format!("{text}{STOP_PROGRESS_HINT}")
    }
}

/// Scoped controls are stable even if an earlier acknowledgement remains visible.
fn with_task_controls(text: &str, id: Option<i64>, can_stop: bool) -> String {
    let Some(id) = id else { return with_stop_progress_hint(text) };
    let controls = format!("{text}\n\n🔶 **任务 #{id}**\n- `/progress {id}` 查看进度");
    if can_stop {
        format!("{controls}\n- `/stop {id}` 停止回传\n\n{TASK_STOP_CAUTION}")
    } else {
        format!("{controls}\n\n⚠️ 当前任务暂不支持精确停止，请在 Orca 中操作。")
    }
}

/// 异步轮次被 /stop、/cancel、/new、/reset 等作废后，用于收尾占位流的文本（替换掉进度与 /stop 提示）
pub const STOPPED_STREAM_TEXT: &str = "⏹ 已停止等待，Orca 执行状态待确认。";

/// StopCardRegistry 的容量上限：超限优先清理已完成条目，再清理最早条目
pub const STOP_CARD_REGISTRY_CAP: usize = 512;

/// 登记在册的企微「停止按钮」模板卡片条目
#[derive(Debug, Clone)]
pub struct StopCardEntry {
    pub run_id: i64,
    pub account_id: String,
    pub route_key: String,
    pub session_key: String,
    pub target: String,
    pub completed: bool,
    pub created_seq: u64,
}

/// 有界停止按钮卡片登记表（按 task_id 索引）
#[derive(Debug, Default)]
pub struct StopCardRegistry {
    entries: HashMap<String, StopCardEntry>,
    next_seq: u64,
}

impl StopCardRegistry {
    pub fn register(
        &mut self,
        task_id: String,
        run_id: i64,
        account_id: String,
        route_key: String,
        session_key: String,
        target: String,
    ) {
        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.entries.insert(
            task_id,
            StopCardEntry {
                run_id,
                account_id,
                route_key,
                session_key,
                target,
                completed: false,
                created_seq: seq,
            },
        );
        self.prune_if_needed();
    }

    pub fn mark_completed(&mut self, task_id: &str) {
        if let Some(entry) = self.entries.get_mut(task_id) {
            entry.completed = true;
        }
    }

    pub fn mark_completed_by_session(&mut self, session_key: &str) {
        for entry in self.entries.values_mut() {
            if entry.session_key == session_key {
                entry.completed = true;
            }
        }
    }

    /// 原子消费一次进行中的停止卡片：仅当 task_id 存在且尚未完成时置为 completed 并返回条目。
    /// 重复点击或任务已结束均返回 None。
    pub fn take_active_for_stop(&mut self, task_id: &str) -> Option<StopCardEntry> {
        let entry = self.entries.get_mut(task_id)?;
        if entry.completed {
            return None;
        }
        entry.completed = true;
        Some(entry.clone())
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn prune_if_needed(&mut self) {
        while self.entries.len() > STOP_CARD_REGISTRY_CAP {
            let completed_oldest = self
                .entries
                .iter()
                .filter(|(_, e)| e.completed)
                .min_by_key(|(_, e)| e.created_seq)
                .map(|(k, _)| k.clone());
            if let Some(k) = completed_oldest {
                self.entries.remove(&k);
                continue;
            }
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.created_seq)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                self.entries.remove(&k);
            } else {
                break;
            }
        }
    }
}

/// 追问快捷按钮登记表的容量上限
pub const FOLLOWUP_REGISTRY_CAP: usize = 1024;

/// 追问按钮点击动作：点击后把 `question` 作为新用户消息投递回原会话。
#[derive(Debug, Clone)]
pub struct FollowupEntry {
    pub account_id: String,
    pub question: String,
    pub scope: crate::types::ChatScope,
    pub created_seq: u64,
}

/// 有界追问按钮登记表（按 `followup:<task_id>:<序号>` 索引）。
#[derive(Debug, Default)]
pub struct FollowupRegistry {
    entries: HashMap<String, FollowupEntry>,
    next_seq: u64,
}

impl FollowupRegistry {
    pub fn register_batch(
        &mut self,
        task_id: &str,
        account_id: String,
        items: &[String],
        scope: crate::types::ChatScope,
    ) {
        let mut added = 0usize;
        for (idx, item) in items.iter().enumerate() {
            let q = item.trim();
            if q.is_empty() {
                continue;
            }
            self.next_seq = self.next_seq.saturating_add(1);
            let seq = self.next_seq;
            self.entries.insert(
                format!("{FOLLOWUP_EVENT_KEY_PREFIX}{task_id}:{idx}"),
                FollowupEntry {
                    account_id: account_id.clone(),
                    question: q.to_string(),
                    scope: scope.clone(),
                    created_seq: seq,
                },
            );
            added += 1;
        }
        if added > 0 {
            self.prune_if_needed();
        }
    }

    /// 点击后取出动作；返回 None 表示已消费或未登记。
    pub fn take(&mut self, event_key: &str) -> Option<FollowupEntry> {
        self.entries.remove(event_key)
    }

    fn prune_if_needed(&mut self) {
        while self.entries.len() > FOLLOWUP_REGISTRY_CAP {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.created_seq)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                self.entries.remove(&k);
            } else {
                break;
            }
        }
    }
}

/// 确认卡登记表的容量上限
pub const CONFIRM_REGISTRY_CAP: usize = 256;

/// 等待确认的任务：批准后把原消息重新投递执行。
#[derive(Debug, Clone)]
pub struct ConfirmEntry {
    binding: Option<DispatchBinding>,
    generation: u64,
    session: String,
    expires: Instant,
    consumed: Arc<tokio::sync::Notify>,
    pub account_id: String,
    pub msg: IncomingMessage,
    pub created_seq: u64,
}

/// 有界确认卡登记表（按 task_id 索引）。
#[derive(Debug, Default)]
pub struct ConfirmRegistry {
    entries: HashMap<String, ConfirmEntry>,
    next_seq: u64,
}

impl ConfirmRegistry {
    pub fn register(&mut self, task_id: String, account_id: String, msg: IncomingMessage) {
        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.entries.insert(
            task_id,
            ConfirmEntry {
                binding: None,
                generation: 0,
                session: String::new(),
                expires: Instant::now() + Duration::from_secs(600),
                consumed: Arc::new(tokio::sync::Notify::new()),
                account_id,
                msg,
                created_seq: seq,
            },
        );
        self.prune_if_needed();
    }

    fn consume(&mut self, id: &str, account: &str, scope: &crate::types::ChatScope) -> Option<ConfirmEntry> {
        let entry = self.entries.get(id)?;
        if entry.account_id != account || entry.msg.scope != *scope {
            return None;
        }
        if entry.expires <= Instant::now() { return None; }
        self.take(id)
    }

    /// 批准/拒绝时取出待确认任务；None 表示已消费或未登记。
    pub fn take(&mut self, task_id: &str) -> Option<ConfirmEntry> {
        let entry=self.entries.remove(task_id)?;
        entry.consumed.notify_one();
        Some(entry)
    }

    fn prune_if_needed(&mut self) {
        while self.entries.len() > CONFIRM_REGISTRY_CAP {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.created_seq)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                self.take(&k);
            } else {
                break;
            }
        }
    }
}

/// 每个会话允许排队等待的待处理消息上限
pub const MAX_PENDING_PER_SESSION: usize = 3;

/// 同一会话排队已满时的提示
pub const SESSION_QUEUE_FULL_REPLY: &str =
    "⚠️ 当前会话排队已满（最多 3 条），请稍候或发送 `/tasks` 核对编号，使用 `/cancel 编号` 取消排队；本机直投任务可用 `/stop 编号` 停止回传。";

/// 同一会话上一轮仍在等待 Orca 异步回复时，对新消息的即时提示（保留兼容常量）
pub const SESSION_BUSY_REPLY: &str = "⏳ 上一条消息仍在处理中，请稍候回复完成，或发送 `/reset` 开启新会话。";

/// 私聊白名单拦截提示
pub const WHITELIST_DENIED_DIRECT: &str = "⛔ 当前账号未授权使用此机器人，请联系管理员。";

/// 群聊白名单拦截提示
pub const WHITELIST_DENIED_GROUP: &str = "⛔ 当前群聊或账号未授权使用此机器人，请联系管理员。";

/// 构造不支持消息类型的友好提示
pub fn unsupported_msg_type_reply(msg_type: &str) -> String {
    format!("ℹ️ 暂不支持该消息类型（{msg_type}），请改发文字、图片、语音或文件。")
}

/// 校验企微用户 / 群聊白名单（空列表表示全部放行）。拦截时返回对应提示文案。
pub fn check_whitelist(
    scope: &crate::types::ChatScope,
    allowed_users: &[String],
    allowed_chats: &[String],
    deny_users: &[String],
    deny_chats: &[String],
) -> Option<&'static str> {
    // 黑名单优先：命中即拒绝（无论白名单如何）
    if deny_users.iter().any(|u| u.trim() == scope.user_id()) {
        return Some(WHITELIST_DENIED_DIRECT);
    }
    if scope.is_group() {
        if let Some(chat_id) = scope.chat_id() {
            if deny_chats.iter().any(|c| c.trim() == chat_id) {
                return Some(WHITELIST_DENIED_GROUP);
            }
        }
    }
    let user_allowed = allowed_users.is_empty()
        || allowed_users.iter().any(|u| u.trim() == scope.user_id());
    if scope.is_group() {
        let chat_allowed = allowed_chats.is_empty()
            || allowed_chats
                .iter()
                .any(|c| Some(c.trim()) == scope.chat_id());
        if !chat_allowed || !user_allowed {
            return Some(WHITELIST_DENIED_GROUP);
        }
    } else if !user_allowed {
        return Some(WHITELIST_DENIED_DIRECT);
    }
    None
}

/// 迟到的异步回复是否已被 `/new` / `/reset` 作废（会话代际已变化）。
/// 作废的回复既不写入 SQLite，也不发送给用户。
/// session_key 是否属于某个 route_key：session_key = route_key + ":" + bot_alias
pub fn session_key_belongs_to_route(session_key: &str, route_key: &str) -> bool {
    session_key
        .strip_prefix(route_key)
        .is_some_and(|rest| rest.starts_with(':'))
}

pub fn late_reply_discarded(expected_gen: u64, current_gen: u64) -> bool {
    expected_gen != current_gen
}

/// 可通过本机管理 API / Orca 插件面板热更新的路由偏好
#[derive(Clone, Debug, PartialEq, Eq)]
struct DispatchBinding {
    prefs: RuntimePrefs,
    orca: crate::orca::OrcaRuntimePrefs,
    route: String,
    alias: String,
    generation: u64,
}

struct QueuedTurn {
    msg: IncomingMessage,
    binding: DispatchBinding,
    ingress_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimePrefs {
    pub bot_name: String,
    pub group_trigger: GroupTrigger,
    pub group_isolation: GroupIsolation,
    pub backend: OrcaBackend,
    pub default_terminal: String,
    pub allowed_users: Vec<String>,
    pub allowed_chats: Vec<String>,
    pub deny_users: Vec<String>,
    pub deny_chats: Vec<String>,
}

/// 单个企微账号的运行期上下文（连接通道、附件令牌、Orca 客户端与热更新偏好彻底隔离）
#[derive(Clone)]
pub struct AccountContext {
    pub prefs: Arc<RwLock<RuntimePrefs>>,
    pub media: MediaManager,
    pub orca: OrcaClient,
    pub ws_sender: Option<WsBotSender>,
    pub app_client: Option<WeComAppClient>,
    /// 计算 session/route/dedup key 时使用的账号标识。
    /// 由单账号自动迁移而来的账号为 `"default"`（沿用旧版 `wecom` 前缀，保留既有会话），
    /// 其余等于账号 id。真实账号 id 仍用于配置查找、邮箱标题、日志与管理接口。
    pub session_key_id: String,
}

/// 核心路由器：负责多账号隔离、会话串行化、指令分发、附件下载解密、上下文滑动窗口压缩与双模回复
#[derive(Clone)]
pub struct BridgeRouter {
    wait_slots: Arc<tokio::sync::Semaphore>,
    limits: Arc<crate::dispatch::Limits>,
    cfg: Arc<AppConfig>,
    store: SessionStore,
    accounts: Arc<RwLock<HashMap<String, AccountContext>>>,
    /// 进程启动时刻（unix 秒）：`ignore_offline_messages` 开启时丢弃早于此时间的积压/离线消息
    started_at: i64,
    /// 默认账号指针：热加载删除/禁用原默认账号后必须同步更新，否则空 account_id 的消息会被全部拒绝
    default_account_id: Arc<RwLock<String>>,
    /// 同一 account_id + route_key 内部串行执行，避免用户连续发两条消息导致多轮上下文乱序
    session_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    /// 按企微聊天维度（account_id + chat_scope）串行化出站发送，
    /// 防止首轮最终回复（正文+溢出分片+附件）与后台后续回信在同一聊天内交错乱序
    chat_send_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    /// 会话代际计数器：/new 或 /reset 时递增，避免迟到的上轮异步回复写回并污染新会话
    session_generations: Arc<RwLock<HashMap<String, u64>>>,
    /// 每会话轻量待处理消息队列（上限 MAX_PENDING_PER_SESSION = 3）
    pending_queues: Arc<Mutex<HashMap<String, VecDeque<QueuedTurn>>>>,
    /// 在途后台异步回复任务（优雅退出时等待收尾）
    in_flight: InFlightTracker,
    /// 企微长连接「停止按钮」模板卡片登记表（上限 STOP_CARD_REGISTRY_CAP）
    stop_cards: Arc<Mutex<StopCardRegistry>>,
    /// 追问快捷按钮登记表（上限 FOLLOWUP_REGISTRY_CAP）
    followups: Arc<Mutex<FollowupRegistry>>,
    /// 确认卡登记表（上限 CONFIRM_REGISTRY_CAP）
    confirms: Arc<Mutex<ConfirmRegistry>>,
    /// 主动完成提醒去重器：按 (account:session_key:规范化正文) 记录最近推送时刻，30 秒内相同结果只推一次。
    completion_dedup: Arc<std::sync::Mutex<HashMap<String, std::time::Instant>>>,
    /// 首轮仍在等待回复的编排主题（规范化 subject）：后台后续回信监听器跳过这些主题，避免与首轮流式回复竞争
    in_flight_subjects: Arc<std::sync::Mutex<HashSet<String>>>,
    followup_delivery_lock: Arc<Mutex<()>>,
    followup_active_delivery: Arc<Mutex<()>>,
    followup_failures: Arc<std::sync::Mutex<HashMap<String, u32>>>,
    /// 直投轮次重启接续：按主题记录首次发现 / 上次轮询 / 发送退避状态
    direct_recovery: Arc<std::sync::Mutex<HashMap<String, DirectRecoveryState>>>,
}

/// 直投轮次重启接续的单主题进度与退避状态
#[derive(Default)]
struct DirectRecoveryState {
    first_seen: Option<Instant>,
    last_poll: Option<Instant>,
    next_send_at: Option<Instant>,
    send_failures: u32,
}

#[path = "admission.rs"]
mod admission;

impl BridgeRouter {
    pub fn new(
        cfg: Arc<AppConfig>,
        store: SessionStore,
        media: MediaManager,
        orca: OrcaClient,
        ws_sender: Option<WsBotSender>,
        app_client: Option<WeComAppClient>,
    ) -> Self {
        let initial_prefs = RuntimePrefs {
            bot_name: cfg.bot_name.clone(),
            group_trigger: cfg.group_trigger,
            group_isolation: cfg.session.group_isolation,
            backend: cfg.orca.backend,
            default_terminal: cfg.orca.default_terminal.clone(),
            allowed_users: cfg.allowed_users.clone(),
            allowed_chats: cfg.allowed_chats.clone(),
            deny_users: cfg.deny_users.clone(),
            deny_chats: cfg.deny_chats.clone(),
        };
        let mut accounts = HashMap::new();
        accounts.insert(
            "default".to_string(),
            AccountContext {
                prefs: Arc::new(RwLock::new(initial_prefs)),
                media,
                orca,
                ws_sender,
                app_client,
                session_key_id: "default".to_string(),
            },
        );
        Self::new_multi(cfg, store, accounts, "default".to_string())
    }

    pub fn new_multi(
        cfg: Arc<AppConfig>,
        store: SessionStore,
        accounts: HashMap<String, AccountContext>,
        default_account_id: String,
    ) -> Self {
        Self {
            wait_slots: Arc::new(tokio::sync::Semaphore::new(cfg.queue_capacity.min(tokio::sync::Semaphore::MAX_PERMITS))),
            limits: Arc::new(crate::dispatch::Limits::new(&cfg.dispatch)),
            cfg,
            store,
            accounts: Arc::new(RwLock::new(accounts)),
            started_at: chrono::Utc::now().timestamp(),
            default_account_id: Arc::new(RwLock::new(default_account_id)),
            session_locks: Arc::new(Mutex::new(HashMap::new())),
            chat_send_locks: Arc::new(Mutex::new(HashMap::new())),
            session_generations: Arc::new(RwLock::new(HashMap::new())),
            pending_queues: Arc::new(Mutex::new(HashMap::new())),
            in_flight: InFlightTracker::new(),
            stop_cards: Arc::new(Mutex::new(StopCardRegistry::default())),
            followups: Arc::new(Mutex::new(FollowupRegistry::default())),
            confirms: Arc::new(Mutex::new(ConfirmRegistry::default())),
            completion_dedup: Arc::new(std::sync::Mutex::new(HashMap::new())),
            in_flight_subjects: Arc::new(std::sync::Mutex::new(HashSet::new())),
            followup_delivery_lock: Arc::new(Mutex::new(())),
            followup_active_delivery: Arc::new(Mutex::new(())),
            followup_failures: Arc::new(std::sync::Mutex::new(HashMap::new())),
            direct_recovery: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    /// 等待在途后台异步回复任务结束（最多 timeout）；返回是否已全部结束。
    pub async fn wait_in_flight(&self, timeout: Duration) -> bool {
        self.in_flight.wait_idle(timeout).await
    }

    /// 当前在途后台异步回复任务数
    pub fn in_flight_count(&self) -> usize {
        self.in_flight.count()
    }

    /// 异步通知 Orca 侧停止/喊停当前轮次（不阻塞用户回执与卡片更新，失败仅记录 warn 日志）
    async fn verify_local_stop_fence(&self,fence:&crate::session::LocalStopFence,timeout_secs:u64)->bool {
        let Some(ctx)=self.account_context(&fence.account).await else {return false;};
        match ctx.orca.agent_wait_turn(&fence.request,timeout_secs).await {
            Ok(outcome) if matches!(outcome.status.as_str(),"done"|"refused")=>
                self.store.confirm_local_stop_finished(fence).await.unwrap_or(false),
            _=>false,
        }
    }

    /// No target-only CLI interrupt is sent for a numbered local stop. New
    /// submissions must wait for request-bound terminal evidence. If unavailable,
    /// defer the new task as recoverable; never inject it into an uncertain turn.
    async fn blocking_local_stop(&self,target:&str,session:&str)->Result<Option<i64>> {
        for _ in 0..8 {
            let Some(fence)=self.store.unresolved_stop_for_target(target,session).await? else {return Ok(None);};
            if fence.status=="running" || !self.verify_local_stop_fence(&fence,5).await {
                return Ok(Some(fence.task));
            }
        }
        Ok(self.store.unresolved_stop_for_target(target,session).await?.map(|f|f.task))
    }

    async fn spawn_orca_stop(&self, account: String, ctx: AccountContext, target: String,
        id: Option<i64>, scope: crate::types::ChatScope) {
        let Some(id) = id else { return; };
        let db = self.store.clone();
        tokio::spawn(async move {
            use crate::orca::StopTurnOutcome::*;
            let feedback = if !db.can_interrupt(id,&target).await.unwrap_or(false) {
                "无法唯一确认正在执行的目标，未发送远程中断。请在 Orca 核对。"
            } else {
                match ctx.orca.stop_active_turn(&target).await {
                    Ok(TerminalInterrupted{..}) => "已向终端发送中断，请核对进程是否结束。",
                    Ok(AgentSteered{..}) => "Agent 已收到停止指令，尚未确认执行结束。",
                    Ok(TargetNotResolved{..}) => "未找到可停止的目标，请在 Orca 核对。",
                    Ok(NotSupported) => "当前通道不支持停止，已停止等待。",
                    Err(e) => {
                        tracing::warn!(error=%e,account,"停止请求失败");
                        "停止请求失败，请在 Orca 核对。"
                    }
                }
            };
            let _ = db.stop_feedback(id,feedback).await;
            let text = format!("任务 #{id} · {feedback}");
            if let Some(ws) = ctx.ws_sender {
                let _ = ws.send_markdown(&scope,&text).await;
            } else if let Some(app) = ctx.app_client {
                let _ = app.send_markdown(&scope,&text).await;
            }
        });
    }

    /// 处理企微长连接模板卡片按钮点击事件（高优先级独立通道调用，确保 5 秒内响应）
    pub async fn handle_template_card_event(&self, ev: crate::types::TemplateCardEvent) {
        let account_id = if ev.account_id.is_empty() {
            self.default_account_id().await
        } else {
            ev.account_id.clone()
        };
        let Some(ctx) = self.accounts.read().await.get(&account_id).cloned() else {
            tracing::warn!(account_id = %account_id, task_id = %ev.task_id, "收到未知账号的模板卡片事件，已忽略");
            return;
        };
        let Some(ws) = ctx.ws_sender.clone() else {
            return;
        };
        let prefs = ctx.prefs.read().await.clone();
        if let Some(denied) = check_whitelist(&ev.scope, &prefs.allowed_users, &prefs.allowed_chats, &prefs.deny_users, &prefs.deny_chats) {
            tracing::warn!(
                account_id = %account_id,
                user_id = %ev.scope.user_id(),
                chat_id = ?ev.scope.chat_id(),
                task_id = %ev.task_id,
                "白名单拦截未授权模板卡片点击事件"
            );
            let card = build_stopped_template_card(&ev.task_id, "⛔ 无权操作", denied, "未授权");
            let _ = ws.respond_update_template_card(&ev.req_id, card).await;
            return;
        }

        if ev.event_key == STOP_TASK_EVENT_KEY {
            // 停止按钮：走原有停止流程
        } else if ev.event_key.starts_with(CONFIRM_APPROVE_KEY_PREFIX)
            || ev.event_key.starts_with(CONFIRM_DENY_KEY_PREFIX)
        {
            // 确认卡：批准则重新投递原消息，拒绝则提示已取消
            let approve = ev.event_key.starts_with(CONFIRM_APPROVE_KEY_PREFIX);
            let prefix = if approve { CONFIRM_APPROVE_KEY_PREFIX } else { CONFIRM_DENY_KEY_PREFIX };
            if ev.event_key.strip_prefix(prefix) != Some(ev.task_id.as_str()) { return; }
            let entry = {
                let mut cards = self.confirms.lock().await;
                if cards.entries.get(&ev.task_id).is_some_and(|c| c.account_id != account_id || c.msg.scope != ev.scope) {
                    return;
                }
                cards.consume(&ev.task_id, &account_id, &ev.scope)
            };
            match entry {
                Some(c) => {
                    let route = SessionStore::route_scope_key_for_account(&ctx.session_key_id,&ev.scope,prefs.group_isolation);
                    let current = DispatchBinding {
                        prefs: prefs.clone(), orca: ctx.orca.runtime_prefs_snapshot(),
                        alias: self.current_bot_alias(&route).await, route,
                        generation: self.current_session_generation(&c.session).await,
                    };
                    if approve && c.generation != self.current_session_generation(&c.session).await {
                        let _ = self.store.task_state(&c.msg,crate::session::TaskState::Cancelled).await;
                        let card = build_stopped_template_card(&ev.task_id,"确认已失效","会话已经重置或停止，请重新发送。","已失效");
                        let _ = ws.respond_update_template_card(&ev.req_id,card).await;
                        if let Some(binding) = &c.binding { self.schedule_next_pending(&binding.route).await; }
                        return;
                    }
                    if approve && c.binding.as_ref() != Some(&current) {
                        let _ = self.store.task_state(&c.msg,crate::session::TaskState::Recoverable).await;
                        let card = build_stopped_template_card(&ev.task_id,"配置已变化","任务未执行。请用 /tasks 查看并重新确认。","已失效");
                        let _ = ws.respond_update_template_card(&ev.req_id,card).await;
                        if let Some(binding) = &c.binding { self.schedule_next_pending(&binding.route).await; }
                        self.wake_pending_scope(&account_id, &c.msg.scope).await;
                        return;
                    }
                    let _ = ws.respond_update_template_card(&ev.req_id, json!({
                        "card_type": "button_interaction",
                        "main_title": {
                            "title": if approve { "✅ 已批准" } else { "已取消" },
                            "desc": if approve { "正在提交，可能需要排队。" } else { "任务未执行。" },
                        },
                        "button_list": [{ "text": if approve { "已批准" } else { "已取消" }, "style": 2, "key": STOP_TASK_DONE_KEY }],
                        "replace_text": if approve { "已批准" } else { "已取消" },
                        "task_id": ev.task_id,
                    })).await;
                    if !approve {
                        let _ = self.store.task_state(&c.msg, crate::session::TaskState::Cancelled).await;
                        if let Some(binding) = &c.binding { self.schedule_next_pending(&binding.route).await; }
                        self.wake_pending_scope(&account_id, &c.msg.scope).await;
                    } else {
                        let mut msg = c.msg;
                        // 标记为已确认，避免再次弹确认卡

                        msg.req_id = None;
                        if let Err(e) = self.dispatch_message(msg, c.binding).await {
                            tracing::warn!(account_id = %c.account_id, error = %e, "确认批准后重新投递失败");
                        }
                    }
                }
                None => {
                    let _ = ws.respond_update_template_card(&ev.req_id, json!({
                        "card_type": "button_interaction",
                        "main_title": { "title": "ℹ️ 已失效", "desc": "该确认已处理过或已过期。" },
                        "button_list": [{ "text": "已失效", "style": 2, "key": STOP_TASK_DONE_KEY }],
                        "replace_text": "已失效",
                        "task_id": ev.task_id,
                    })).await;
                }
            }
            return;
        } else if ev.event_key.starts_with(FOLLOWUP_EVENT_KEY_PREFIX) {
            // 追问快捷按钮：取出问题并作为新用户消息投递回原会话
            let entry = {
                let mut registry = self.followups.lock().await;
                if registry.entries.get(&ev.event_key).is_some_and(|f| f.account_id != account_id || f.scope != ev.scope) { return; }
                registry.take(&ev.event_key)
            };
            match entry {
                Some(f) => {
                    if f.account_id != account_id {
                        tracing::warn!(account_id = %account_id, task_id = %ev.task_id, "追问按钮账号不匹配，已忽略");
                    } else {
                        let _ = ws.respond_update_template_card(&ev.req_id, json!({
                            "card_type": "button_interaction",
                            "main_title": { "title": "正在处理", "desc": &f.question },
                            "button_list": [{ "text": "已追问", "style": 2, "key": STOP_TASK_DONE_KEY }],
                            "replace_text": "已追问",
                            "task_id": ev.task_id,
                        })).await;
                        let msg = IncomingMessage {
                            account_id: f.account_id.clone(),
                            transport: crate::types::TransportKind::WsBot,
                            msg_id: format!("followup-{}", Uuid::new_v4()),
                            req_id: None,
                            mentioned: true,
                            scope: f.scope.clone(),
                            text: f.question.clone(),
                            sender_name: None,
                            attachments: Vec::new(),
                            unsupported_msg_type: None,
                            created_at: chrono::Utc::now().timestamp(),
                        };
                        let key = SessionStore::dedup_key(&ctx.session_key_id, &msg.msg_id);
                        match self.store.record_inbound(key, self.cfg.sqlite.dedup_ttl_hours, Some(msg.clone())).await {
                            Ok(true) => {}
                            Ok(false) => return,
                            Err(e) => { tracing::error!(error=%e,"追问任务登记失败"); return; }
                        }
                        if let Err(e) = self.handle_message(msg).await {
                            tracing::warn!(account_id = %f.account_id, error = %e, "追问按钮投递失败");
                        }
                    }
                }
                None => {
                    let _ = ws.respond_update_template_card(&ev.req_id, json!({
                        "card_type": "button_interaction",
                        "main_title": { "title": "ℹ️ 已失效", "desc": "该追问已处理过或已过期。" },
                        "button_list": [{ "text": "已失效", "style": 2, "key": STOP_TASK_DONE_KEY }],
                        "replace_text": "已失效",
                        "task_id": ev.task_id,
                    })).await;
                }
            }
            return;
        } else {
            return;
        }

        let expected_route = SessionStore::route_scope_key_for_account(&ctx.session_key_id, &ev.scope, prefs.group_isolation);
        let active_entry = {
            let mut cards = self.stop_cards.lock().await;
            if cards.entries.get(&ev.task_id).is_some_and(|e| e.account_id != account_id || e.route_key != expected_route) { return; }
            cards.take_active_for_stop(&ev.task_id)
        };
        // Legacy cards may remain visible indefinitely. Never redirect their
        // stop action to a newer or unrelated Orca execution.
        let accepted=match active_entry {
            Some(entry)=>self.store.request_local_stop(&account_id,&ev.scope,&entry.session_key,entry.run_id).await.unwrap_or(false),
            None=>false,
        };
        match accepted {
            true => {
                let card=build_stopped_template_card(&ev.task_id,"⏹ 已请求停止回传",
                    "仅停止 Bridge 的该任务回传；Orca 可能仍在执行，请在 Orca 核对/停止。原请求确认结束前不会提交后续任务。","已请求停止回传");
                if let Err(e)=ws.respond_update_template_card(&ev.req_id,card).await {
                    tracing::warn!(error=%e,"更新旧停止卡片失败");
                }
            }
            false => {
                let card = build_stopped_template_card(
                    &ev.task_id,
                    "ℹ️ 该卡片已失效",
                    "任务已完成、已处理或无法核对原请求；不会停止其他任务。",
                    "已失效",
                );
                if let Err(e) = ws.respond_update_template_card(&ev.req_id, card).await {
                    tracing::warn!(
                        account_id = %account_id,
                        task_id = %ev.task_id,
                        error = %e,
                        "更新已结束模板卡片状态失败"
                    );
                }
            }
        }
    }

    async fn current_session_generation(&self, session_key: &str) -> u64 {
        self.session_generations
            .read()
            .await
            .get(session_key)
            .copied()
            .unwrap_or(0)
    }

    async fn bump_session_generation(&self, session_key: &str) -> u64 {
        let mut guard = self.session_generations.write().await;
        let next = guard
            .get(session_key)
            .copied()
            .unwrap_or(0)
            .saturating_add(1);
        guard.insert(session_key.to_string(), next);
        drop(guard);
        self.prune_session_generations(session_key).await;
        next
    }

    /// session_generations 超过软上限时回收：只删除当前没有活跃会话（route_key 锁未被持有/引用）的条目，
    /// 且不删除刚写入的 current。活跃会话的后台任务仍持有 route_key 锁，因此其代际不会被误删，
    /// 不会影响进行中的迟到回复代际检测。
    async fn prune_session_generations(&self, current: &str) {
        if self.session_generations.read().await.len() <= SESSION_GENERATIONS_SOFT_CAP {
            return;
        }
        let active_routes: Vec<String> = {
            let locks = self.session_locks.lock().await;
            locks
                .iter()
                .filter(|(_, v)| Arc::strong_count(v) > 1)
                .map(|(k, _)| k.clone())
                .collect()
        };
        let mut gens = self.session_generations.write().await;
        if gens.len() <= SESSION_GENERATIONS_SOFT_CAP {
            return;
        }
        let before = gens.len();
        gens.retain(|session_key, _| {
            session_key == current
                || active_routes
                    .iter()
                    .any(|route| session_key_belongs_to_route(session_key, route))
        });
        tracing::debug!(
            before,
            after = gens.len(),
            "session_generations 超过上限，已回收无活跃会话的代际条目"
        );
    }

    /// 当前默认账号 ID（空 account_id 消息的回落目标）
    pub(crate) fn store_ref(&self) -> &SessionStore {
        &self.store
    }

    pub(crate) fn resolve_alias(&self, alias: &str) -> String {
        self.cfg.resolve_bot_id(alias)
    }

    /// Bot 改名后只更新内存中的默认目标（prefs 与 Orca 运行期目标），不触发热加载或 WS 重连。
    pub async fn apply_renamed_default_target(&self, account_id: &str, new_target: &str) {
        let Some(ctx) = self.accounts.read().await.get(account_id).cloned() else {
            return;
        };
        let backend = {
            let mut prefs = ctx.prefs.write().await;
            prefs.default_terminal = new_target.to_string();
            prefs.backend
        };
        ctx.orca
            .update_runtime_target(backend, new_target.to_string())
            .await;
    }

    pub async fn default_account_id(&self) -> String {
        self.default_account_id.read().await.clone()
    }

    /// 热加载：同步默认账号指针（仅在指针确实变化时更新）
    pub async fn set_default_account_id(&self, id: String) {
        let mut guard = self.default_account_id.write().await;
        if *guard != id {
            tracing::info!(from = %*guard, to = %id, "默认企微账号已随热加载变更");
            *guard = id;
        }
    }

    pub async fn account_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.accounts.read().await.keys().cloned().collect();
        ids.sort();
        ids
    }

    pub async fn account_context(&self, account_id: &str) -> Option<AccountContext> {
        self.accounts.read().await.get(account_id).cloned()
    }

    /// 热加载：新增或替换某个账号的运行期上下文
    pub async fn insert_account(&self, account_id: String, ctx: AccountContext) {
        self.accounts.write().await.insert(account_id, ctx);
    }

    /// 热加载：移除某个账号的运行期上下文
    pub async fn remove_account(&self, account_id: &str) -> Option<AccountContext> {
        self.accounts.write().await.remove(account_id)
    }

    pub async fn account_runtime_prefs(&self, account_id: &str) -> Option<RuntimePrefs> {
        let ctx = self.accounts.read().await.get(account_id).cloned()?;
        let prefs = ctx.prefs.read().await.clone();
        Some(prefs)
    }

    pub async fn apply_account_runtime_prefs(&self, account_id: &str, next: RuntimePrefs) -> bool {
        let Some(ctx) = self.accounts.read().await.get(account_id).cloned() else {
            return false;
        };
        *ctx.prefs.write().await = next;
        true
    }

    pub async fn clear_route_overrides_for_account(&self, account_id: &str) -> Result<()> {
        // 必须按 session_key_id 清理：迁移而来的账号用的是旧版 `wecom` 前缀，
        // 直接传 account_id 会漏删它的 `/use` 路由记忆。
        let key_id = self
            .accounts
            .read()
            .await
            .get(account_id)
            .map(|ctx| ctx.session_key_id.clone())
            .unwrap_or_else(|| account_id.to_string());
        // 清除 /use 路由绑定同样会改变会话目标：先按清除前的别名作废这些路由上仍在等待的旧目标异步回复。
        self.bump_generations_for_account_routes(&key_id).await;
        self.store.clear_route_prefs_for_account(key_id).await?;
        Ok(())
    }

    /// 路由键是否属于指定 session_key_id 的账号（与 clear_route_prefs_for_account 的删除范围一致）
    fn route_key_belongs_to_account(route_key: &str, key_id: &str) -> bool {
        if key_id == "default" || key_id.is_empty() {
            route_key.starts_with("wecom:dm:") || route_key.starts_with("wecom:group:")
        } else {
            route_key.starts_with(&format!("wecom:{key_id}:"))
        }
    }

    /// 递增某账号下所有「有活跃会话锁或已有代际记录」的会话代际。
    /// 在途异步回复持有 route_key 会话锁，其 session_key = route_key + ":" + 当前别名。
    async fn bump_generations_for_account_routes(&self, key_id: &str) {
        let mut targets: std::collections::HashSet<String> = std::collections::HashSet::new();
        let active_routes: Vec<String> = {
            let locks = self.session_locks.lock().await;
            locks
                .iter()
                .filter(|(k, v)| Arc::strong_count(v) > 1 && Self::route_key_belongs_to_account(k, key_id))
                .map(|(k, _)| k.clone())
                .collect()
        };
        for route in &active_routes {
            let alias = self.current_bot_alias(route).await;
            targets.insert(format!("{route}:{alias}"));
        }
        {
            let gens = self.session_generations.read().await;
            for session_key in gens.keys() {
                let belongs = active_routes
                    .iter()
                    .any(|route| session_key_belongs_to_route(session_key, route))
                    || Self::route_key_belongs_to_account(session_key, key_id);
                if belongs {
                    targets.insert(session_key.clone());
                }
            }
        }
        for session_key in targets {
            self.bump_session_generation(&session_key).await;
            self.cancel_followup_routes(&session_key).await;
        }
    }

    pub async fn runtime_prefs(&self) -> RuntimePrefs {
        let default_id = self.default_account_id().await;
        if let Some(ctx) = self.accounts.read().await.get(&default_id) {
            return ctx.prefs.read().await.clone();
        }
        RuntimePrefs {
            bot_name: self.cfg.bot_name.clone(),
            group_trigger: self.cfg.group_trigger,
            group_isolation: self.cfg.session.group_isolation,
            backend: self.cfg.orca.backend,
            default_terminal: self.cfg.orca.default_terminal.clone(),
            allowed_users: self.cfg.allowed_users.clone(),
            allowed_chats: self.cfg.allowed_chats.clone(),
            deny_users: self.cfg.deny_users.clone(),
            deny_chats: self.cfg.deny_chats.clone(),
        }
    }

    pub async fn apply_runtime_prefs(&self, next: RuntimePrefs) {
        let default_id = self.default_account_id().await;
        let _ = self.apply_account_runtime_prefs(&default_id, next).await;
    }

    pub async fn clear_route_overrides(&self) -> Result<()> {
        let default_id = self.default_account_id().await;
        self.clear_route_overrides_for_account(&default_id).await
    }

    pub async fn handle_message(&self, msg: IncomingMessage) -> Result<()> {
        self.dispatch_message(msg, None).await
    }

    async fn dispatch_message(&self, msg: IncomingMessage, approved: Option<DispatchBinding>) -> Result<()> {
        let account_id = if msg.account_id.is_empty() {
            self.default_account_id().await
        } else {
            msg.account_id.clone()
        };
        let turn_id = generate_turn_id();
        let turn_span = tracing::info_span!(
            "turn",
            turn_id = %turn_id,
            account_id = %account_id,
            msg_id = %msg.msg_id
        );
        let journal_msg = msg.clone();
        let result = self.handle_message_inner(account_id.clone(), turn_id, msg, approved)
            .instrument(turn_span)
            .await;
        if result.is_err() {
            let _ = self.store.recover_unsubmitted_ingress_error(&journal_msg).await;
        }
        self.wake_pending_scope(&account_id, &journal_msg.scope).await;
        result
    }

    async fn wake_pending_scope(&self, account_id:&str, scope:&crate::types::ChatScope) {
        if let Some(ctx)=self.account_context(account_id).await {
            let isolation=ctx.prefs.read().await.group_isolation;
            let route=SessionStore::route_scope_key_for_account(&ctx.session_key_id,scope,isolation);
            self.schedule_next_pending(&route).await;
        }
    }

    async fn handle_message_inner(
        &self,
        account_id: String,
        turn_id: String,
        msg: IncomingMessage,
        approved: Option<DispatchBinding>,
    ) -> Result<()> {
        let Some(ctx) = self.accounts.read().await.get(&account_id).cloned() else {
            return Err(BridgeError::Config(format!(
                "收到未知企微账号 `{account_id}` 的消息，已拒绝投递以防跨账号串线"
            )));
        };
        let prefs = ctx.prefs.read().await.clone();

        // 1. 群聊触发策略检查（兼容自建应用回调未携带 @ 元数据时在正文前缀识别 @BotName）
        if msg.scope.is_group()
            && prefs.group_trigger == GroupTrigger::MentionOnly
            && !msg.mentioned
            && !has_mention_prefix(&msg.text, &prefs.bot_name)
        {
            self.store.task_state(&msg, crate::session::TaskState::Ignored).await?;
            return Ok(());
        }

        // 1b. 企微用户 / 群聊白名单检查（默认空列表全部放行）
        if let Some(denied) = check_whitelist(&msg.scope, &prefs.allowed_users, &prefs.allowed_chats, &prefs.deny_users, &prefs.deny_chats) {
            tracing::warn!(
                account_id = %account_id,
                user_id = %msg.scope.user_id(),
                chat_id = ?msg.scope.chat_id(),
                "白名单拦截未授权消息"
            );
            self.send_text_reply(&ctx, &msg, denied).await?;
            self.store.task_state(&msg, crate::session::TaskState::Ignored).await?;
            return Ok(());
        }

        // 1b2. 忽略离线/积压消息：消息创建时间早于进程启动时刻则丢弃（created_at=0 视为未知，不丢弃）
        if self.cfg.ignore_offline_messages
            && msg.created_at > 0
            && msg.created_at < self.started_at
        {
            tracing::debug!(
                account_id = %account_id,
                msg_id = %msg.msg_id,
                created_at = msg.created_at,
                started_at = self.started_at,
                "忽略启动前积压的离线消息"
            );
            self.store.task_state(&msg, crate::session::TaskState::Ignored).await?;
            return Ok(());
        }

        // 1c. 暂不支持的用户消息类型（video/location/link/merged_msg 等）明确反馈
        if let Some(ref kind) = msg.unsupported_msg_type {
            tracing::info!(
                account_id = %account_id,
                msg_type = %kind,
                "收到暂不支持的企微消息类型，返回提示"
            );
            let notice = unsupported_msg_type_reply(kind);
            self.send_text_reply(&ctx, &msg, &notice).await?;
            self.store.task_state(&msg, crate::session::TaskState::Ignored).await?;
            return Ok(());
        }

        let cleaned_text = strip_mention(&msg.text, &prefs.bot_name);
        // Never replay control commands. Resume only the original sender's unsubmitted work.
        if cleaned_text.starts_with('/') {
            self.store.task_state(&msg, crate::session::TaskState::Command).await?;
        }
        if cleaned_text.split_whitespace().next() == Some("/resume") {
            let id = cleaned_text.split_whitespace().nth(1).and_then(|n| n.trim_start_matches('#').parse().ok()).unwrap_or(0);
            let Some(mut original) = self.store.recover_task(id, &account_id, &msg.scope).await? else {
                return self.send_text_reply(&ctx, &msg, "未找到可恢复的任务。发送 /tasks 查看本会话任务。").await;
            };
            if strip_mention(&original.text, &prefs.bot_name).trim_start().starts_with('/') || original.transport != msg.transport {
                self.store.task_state(&original, crate::session::TaskState::Rejected).await?;
                return self.send_text_reply(&ctx, &msg, "无法恢复控制指令或跨通道消息，请重新发送。").await;
            }
            original.created_at = chrono::Utc::now().timestamp();
            original.req_id = msg.req_id;
            return Box::pin(self.handle_message_inner(account_id, turn_id, original, None)).await;
        }
        let route_key = SessionStore::route_scope_key_for_account(
            &ctx.session_key_id,
            &msg.scope,
            prefs.group_isolation,
        );
        let active_alias = self.current_bot_alias(&route_key).await;
        let session_key = SessionStore::build_session_key_for_account(
            &ctx.session_key_id,
            &msg.scope,
            prefs.group_isolation,
            &active_alias,
        );
        let bot_id = self.cfg.resolve_bot_id(&active_alias);

        let mut command = cleaned_text.split_whitespace();
        let kind = command.next();
        if matches!(kind,Some("/retry" | "/add")) {
            let id = command.next().and_then(|v|v.trim_start_matches('#').parse().ok()).unwrap_or(0);
            let extra = (kind == Some("/add")).then(||command.collect::<Vec<_>>().join(" "));
            let Some(child) = self.store.child_request(id,&msg,&session_key,extra).await? else {
                return self.send_text_reply(&ctx,&msg,"仅明确未执行的任务可 /retry 编号。补充请用 /add 编号 内容，作为同会话后续轮次处理。").await;
            };
            if strip_mention(&child.text,&prefs.bot_name).starts_with('/') {
                self.store.task_state(&child,crate::session::TaskState::Ignored).await?;
                return self.send_text_reply(&ctx,&msg,"控制指令不能重试。").await;
            }
            return Box::pin(self.handle_message_inner(account_id,turn_id,child,None)).await;
        }
        if cleaned_text.split_whitespace().next() == Some("/resend") {
            let id = cleaned_text.split_whitespace().nth(1).and_then(|n| n.trim_start_matches('#').parse().ok()).unwrap_or(0);
            let policy = self.file_policy_for_session(&session_key,&account_id,None).await?;
            if let Some(out) = self.store.receipt(id, &msg, policy,self.cfg.dispatch.clone()).await? {
                let result = self.deliver_outgoing(&ctx, &msg, &format!("resend-{}",Uuid::new_v4()),false,&out,false).await;
                let delivered = result.is_ok() && out.complete;
                global_metrics().record_delivery_result(delivered);
                if self.store.manual_delivery(&msg,id,delivered).await? {
                    global_metrics().record_recovered_turn_completed();
                }
                return result;
            }
            return self.send_text_reply(&ctx,&msg,"当前会话没有可重发的结果，请用 /tasks 核对编号。").await;
        }
        // 2. 内置控制指令（/new /reset /use /terminals /bots /chats /status /help）
        if let Some(reply) = self
            .try_handle_command(
                &account_id,
                &ctx,
                &cleaned_text,
                &msg.scope,
                &route_key,
                &session_key,
                &active_alias,
                &bot_id,
                prefs.group_isolation,
            )
            .await?
        {
            self.send_text_reply(&ctx, &msg, &reply).await?;
            return Ok(());
        }

        if cleaned_text.is_empty() && msg.attachments.is_empty() {
            self.store.task_state(&msg, crate::session::TaskState::Ignored).await?;
            return Ok(());
        }

        let binding = DispatchBinding {
            prefs: prefs.clone(), orca: ctx.orca.runtime_prefs_snapshot(),
            alias: active_alias.clone(), route: route_key.clone(),
            generation: self.current_session_generation(&session_key).await,
        };
        if approved.as_ref().is_some_and(|old| old != &binding) {
            self.store.task_state(&msg,crate::session::TaskState::Recoverable).await?;
            return self.send_text_reply(&ctx,&msg,"配置已变化，请发送 /tasks 重新核对任务。").await;
        }
        if approved.is_none() && binding.orca.safety_mode == crate::config::SafetyMode::Confirm {
            self.store.task_state(&msg, crate::session::TaskState::Approval).await?;
            if msg.transport != crate::types::TransportKind::WsBot || ctx.ws_sender.is_none() {
                self.store.task_state(&msg, crate::session::TaskState::Rejected).await?;
                return self.send_text_reply(&ctx, &msg, "当前通道不支持确认卡，任务未执行。请使用已连接的智能机器人。").await;
            }
            if let Some(ws) = &ctx.ws_sender {
                let generation = self.current_session_generation(&session_key).await;
                let id = format!("confirm-{}", Uuid::new_v4());
                let summary: String = msg.text.chars().take(120).collect();
                let card = build_confirm_card(&id, &format!("{summary}（仅发起人可确认，10 分钟有效）"));
                let consumed = {
                    let mut registry = self.confirms.lock().await;
                    if registry.entries.len() >= CONFIRM_REGISTRY_CAP {
                        drop(registry);
                        self.store.task_state(&msg, crate::session::TaskState::Recoverable).await?;
                        return self.send_text_reply(&ctx, &msg, "待确认任务已满，任务未执行。请稍后用 /tasks 查看并恢复。").await;
                    }
                    registry.register(id.clone(),account_id.clone(),msg.clone());
                    let entry=registry.entries.get_mut(&id).expect("registered confirmation");
                    entry.binding = Some(binding);
                    entry.generation = generation;
                    entry.session = session_key.clone();
                    entry.consumed.clone()
                };
                let expire_id = id.clone();
                let router = self.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        _ = consumed.notified() => {}
                        _ = tokio::time::sleep(Duration::from_secs(600)) => router.expire_confirmation(&expire_id).await,
                    }
                });
                if ws.send_template_card(&msg.scope, card).await.is_err()
                    && self.confirms.lock().await.take(&id).is_some() {
                    self.store.task_state(&msg, crate::session::TaskState::Rejected).await?;
                    self.send_text_reply(&ctx, &msg, "确认卡发送失败，任务未执行。请稍后重试。").await?;
                }
            }
            return Ok(());
        }

        // Serialize only the short durable-queue transition, never approval
        // waiting or model execution. The original SQLite ingress ID orders
        // tasks even when later confirmation cards are clicked first.
        let lock = self.get_session_lock(&route_key).await;
        let guard = Arc::clone(&lock).try_lock_owned().ok();
        let mut queues = self.pending_queues.lock().await;
        // A reset/stop may invalidate an approval while its callback is in flight.
        if approved.is_some() && binding.generation != self.current_session_generation(&session_key).await {
            drop(queues);
            drop(guard);
            self.store.task_state(&msg,crate::session::TaskState::Cancelled).await?;
            return self.send_text_reply(&ctx,&msg,"确认已失效，会话已重置或停止。").await;
        }
        let (id, blocker) = self.store.ingress_order(&msg, prefs.group_isolation).await?;
        let ingress_id = match id {
            Some(id)=>id,
            #[cfg(test)]
            None=>i64::MAX, // unit-test helpers without ingress journal
            #[cfg(not(test))]
            None=>{
                drop(queues);
                drop(guard);
                return self.send_text_reply(&ctx,&msg,"任务登记不存在，无法保证消息顺序，未执行。").await;
            }
        };
        let queue_is_empty = queues.get(&route_key).is_none_or(|q| q.is_empty());
        let session_guard = if guard.is_some() && queue_is_empty && blocker.is_none() {
            self.store.task_state(&msg,crate::session::TaskState::Queued).await?;
            drop(queues);
            guard.expect("checked session lock")
        } else {
            let q=queues.entry(route_key.clone()).or_default();
            let mut evicted=None;
            if q.len() >= MAX_PENDING_PER_SESSION {
                let victim=q.iter().enumerate().max_by_key(|(_,turn)|turn.ingress_id)
                    .filter(|(_,turn)|turn.ingress_id>ingress_id).map(|(index,_)|index);
                let Some(victim)=victim else {
                    drop(queues);
                    drop(guard);
                    self.store.task_state(&msg,crate::session::TaskState::Rejected).await?;
                    self.schedule_next_pending(&route_key).await;
                    return self.send_text_reply(&ctx,&msg,SESSION_QUEUE_FULL_REPLY).await;
                };
                // Earlier approval must not be rejected behind later approved
                // tasks occupying every slot. Keep the latest one recoverable.
                self.store.task_state(&q[victim].msg,crate::session::TaskState::Recoverable).await?;
                evicted=q.remove(victim);
            }
            let insert_at=q.iter().position(|later|later.ingress_id>ingress_id).unwrap_or(q.len());
            self.store.task_state(&msg,crate::session::TaskState::Queued).await?;
            let mut queued_msg=msg.clone();
            queued_msg.req_id=None;
            q.insert(insert_at,QueuedTurn{msg:queued_msg,binding:binding.clone(),ingress_id});
            let pos=insert_at+1;
            drop(queues);
            drop(guard);
            if let Some(evicted)=evicted {
                let detail=if evicted.ingress_id==i64::MAX {"".to_string()} else {format!(" #{}",evicted.ingress_id)};
                let notice=format!("较早任务需要优先进入队列；较晚任务{detail}未执行，可用 /tasks 查看并 /resume 恢复。");
                let _=self.send_text_reply(&ctx,&evicted.msg,&notice).await;
            }
            let notice=if let Some(earlier)=blocker {
                format!("⏳ 已接收，等待前序任务 #{earlier} 确认或处理后，按原消息顺序执行（当前排第 {pos} 位）。")
            } else {
                format!("⏳ 上一条仍在处理，已加入队列（当前排第 {pos} 位），完成后自动接着处理。")
            };
            let sent=self.send_text_reply(&ctx,&msg,&notice).await;
            self.schedule_next_pending(&route_key).await;
            sent?;
            return Ok(());
        };

        self.process_with_session_lock(
            account_id,
            turn_id,
            ctx,
            msg,
            cleaned_text,
            route_key,
            session_key,
            active_alias,
            bot_id,
            session_guard,
        )
        .await
    }

    /// 向指定会话的待处理队列追加一条消息（清除已用于回执的 req_id），返回 1-based 排队位次；满队返回 Err(len)。
    #[cfg(test)]
    async fn enqueue_pending(&self,route_key:&str,msg:IncomingMessage) -> std::result::Result<usize,usize> {
        let ctx = self.account_context(&msg.account_id).await.unwrap();
        let binding = DispatchBinding { prefs:ctx.prefs.read().await.clone(),orca:ctx.orca.runtime_prefs_snapshot(),
            route:route_key.into(), alias:self.current_bot_alias(route_key).await, generation:0 };
        self.enqueue_bound(route_key,msg,binding).await
    }

    #[cfg(test)]
    async fn enqueue_bound(&self, route_key: &str, mut msg: IncomingMessage, binding:DispatchBinding) -> std::result::Result<usize, usize> {
        let mut queues = self.pending_queues.lock().await;
        let q = queues.entry(route_key.to_string()).or_default();
        if q.len() >= MAX_PENDING_PER_SESSION {
            return Err(q.len());
        }
        // 原 req_id 已用于立即发送排队回执，排队消息真正回复时改走主动推送
        msg.req_id = None;
        q.push_back(QueuedTurn {msg,binding,ingress_id:i64::MAX});
        Ok(q.len())
    }

    #[cfg(test)]
    async fn pop_pending(&self, route_key: &str) -> Option<QueuedTurn> {
        let mut queues = self.pending_queues.lock().await;
        let msg = queues.get_mut(route_key).and_then(|q| q.pop_front());
        if queues.get(route_key).is_some_and(|q| q.is_empty()) {
            queues.remove(route_key);
        }
        msg
    }

    /// A blocked later task does not retain a session/worker lock. Wakeups on
    /// approval/denial/expiry or earlier ingress classification recheck SQLite.
    /// Explicit /next may prioritize a ready queued task, not bypass approval.
    async fn pop_ready_pending(&self, route_key:&str) -> Result<Option<QueuedTurn>> {
        let mut queues=self.pending_queues.lock().await;
        let Some(q)=queues.get_mut(route_key) else { return Ok(None) };
        let mut ready=None;
        for (index,turn) in q.iter().enumerate() {
            let (_id,blocker)=self.store.ingress_order(&turn.msg,turn.binding.prefs.group_isolation).await?;
            #[cfg(not(test))]
            if _id.is_none() { return Err(BridgeError::Internal("排队任务缺少入站记录，已停止执行".into())); }
            if blocker.is_none() {ready=Some(index);break;}
        }
        let next=ready.and_then(|i|q.remove(i));
        if q.is_empty() {queues.remove(route_key);}
        Ok(next)
    }

    async fn expire_confirmation(&self, id:&str) {
        let expired=self.confirms.lock().await.take(id);
        if let Some(expired)=expired {
            let _=self.store.task_state(&expired.msg,crate::session::TaskState::Recoverable).await;
            if let Some(binding)=expired.binding {
                self.schedule_next_pending(&binding.route).await;
            }
            self.wake_pending_scope(&expired.account_id,&expired.msg.scope).await;
        }
    }

    async fn invalidate_confirmations(&self, session_key:&str) {
        let removed={
            let mut confirms=self.confirms.lock().await;
            let ids:Vec<_>=confirms.entries.iter().filter(|(_,c)|c.session==session_key).map(|(id,_)|id.clone()).collect();
            ids.iter().filter_map(|id|confirms.take(id)).collect::<Vec<_>>()
        };
        for c in removed {
            let _=self.store.task_state(&c.msg,crate::session::TaskState::Cancelled).await;
        }
    }

    async fn clear_pending_queue(&self, route_key: &str) -> usize {
        let removed = self.pending_queues.lock().await.remove(route_key).unwrap_or_default();
        for msg in &removed {
            if let Err(e) = self.store.task_state(&msg.msg,crate::session::TaskState::Cancelled).await {
                tracing::error!(error=%e, "取消排队记录失败");
            }
        }
        removed.len()
    }

    pub async fn pending_queue_len(&self, route_key: &str) -> usize {
        self.pending_queues
            .lock()
            .await
            .get(route_key)
            .map(|q| q.len())
            .unwrap_or(0)
    }

    /// 若当前会话空闲且存在待处理排队消息，则弹出队首并在独立后台任务中串行继续处理（纳入 InFlightTracker）。
    fn schedule_next_pending(&self, route_key: &str) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        let route_key = route_key.to_string();
        Box::pin(async move {
            if !intake_open().await {
                return;
            }
            let lock = self.get_session_lock(&route_key).await;
            let Ok(guard) = Arc::clone(&lock).try_lock_owned() else {
                return;
            };
            let next_msg=match self.pop_ready_pending(&route_key).await {
                Ok(Some(msg))=>msg,
                Ok(None)=>return,
                Err(e)=>{tracing::warn!(error=%e,"检查前序待确认任务失败，保持队列不执行");return;}
            };
            let router = self.clone();
            let in_flight_guard = self.in_flight.track();
            tokio::spawn(async move {
                let _in_flight_guard = in_flight_guard;
                router.handle_queued_message(next_msg, guard).await;
            });
        })
    }

    async fn handle_queued_message(
        &self,
        QueuedTurn {msg,binding,..}: QueuedTurn,
        session_guard: tokio::sync::OwnedMutexGuard<()>,
    ) {
        let account_id = if msg.account_id.is_empty() {
            self.default_account_id().await
        } else {
            msg.account_id.clone()
        };
        let Some(ctx) = self.accounts.read().await.get(&account_id).cloned() else {
            let _ = self.store.task_state(&msg,crate::session::TaskState::Recoverable).await;
            drop(session_guard);
            self.schedule_next_pending(&binding.route).await;
            return;
        };
        let prefs = ctx.prefs.read().await.clone();
        let route_key = SessionStore::route_scope_key_for_account(
            &ctx.session_key_id,
            &msg.scope,
            prefs.group_isolation,
        );
        if let Some(denied) = check_whitelist(&msg.scope, &prefs.allowed_users, &prefs.allowed_chats, &prefs.deny_users, &prefs.deny_chats) {
            let _ = self.store.task_state(&msg,crate::session::TaskState::Rejected).await;
            let _ = self.send_text_reply(&ctx, &msg, denied).await;
            drop(session_guard);
            self.schedule_next_pending(&binding.route).await;
            return;
        }
        let active_alias = self.current_bot_alias(&route_key).await;
        if binding.route != route_key || binding.prefs != prefs || binding.alias != active_alias
            || binding.orca != ctx.orca.runtime_prefs_snapshot() {
            let _ = self.store.task_state(&msg,crate::session::TaskState::Recoverable).await;
            let _ = self.send_text_reply(&ctx,&msg,"排队期间配置或目标已改变，任务未提交。请发送 /tasks 核对后恢复。").await;
            drop(session_guard);
            self.schedule_next_pending(&binding.route).await;
            return;
        }
        let cleaned_text = strip_mention(&msg.text, &prefs.bot_name);
        if cleaned_text.is_empty() && msg.attachments.is_empty() {
            drop(session_guard);
            self.schedule_next_pending(&binding.route).await;
            return;
        }
        let session_key = SessionStore::build_session_key_for_account(
            &ctx.session_key_id,
            &msg.scope,
            prefs.group_isolation,
            &active_alias,
        );
        let bot_id = self.cfg.resolve_bot_id(&active_alias);
        let turn_id = generate_turn_id();
        let turn_span = tracing::info_span!(
            "turn",
            turn_id = %turn_id,
            account_id = %account_id,
            msg_id = %msg.msg_id,
            queued = true
        );
        if let Err(e) = self
            .process_with_session_lock(
                account_id.clone(),
                turn_id,
                ctx,
                msg,
                cleaned_text,
                route_key,
                session_key,
                active_alias,
                bot_id,
                session_guard,
            )
            .instrument(turn_span)
            .await
        {
            tracing::warn!(account_id = %account_id, error = %e, "排队消息处理失败");
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_turn_with_lock(
        &self,
        account_id: String,
        turn_id: String,
        ctx: AccountContext,
        msg: IncomingMessage,
        cleaned_text: String,
        route_key: String,
        session_key: String,
        active_alias: String,
        bot_id: String,
        permits: [tokio::sync::OwnedSemaphorePermit; 3],
        guard_slot: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<()> {
        let turn_started = Instant::now();
        let prefs = ctx.prefs.read().await.clone();
        let target = if matches!(bot_id.as_str(), "" | "active" | "default") {prefs.default_terminal} else {bot_id.clone()};
        self.store.begin_run(&msg,target,session_key.clone(),format!("{:?}",prefs.backend)).await?;
        // 回复头部（对齐飞书会话样式）：`> 发信人：任务内容`。仅拼在发送侧，历史与 Orca 上下文不受影响。
        // 显示名使用报文可选字段，缺失时使用可读的 userid 摘要；路由始终保留完整身份。
        let reply_header =
            render_reply_header(
                sender_display_name(msg.sender_name.as_deref(), msg.scope.user_id()).as_deref(),
                &cleaned_text,
            );
        let session = match self
            .store
            .get_or_create_session(session_key.clone(), active_alias.clone(), bot_id.clone())
            .await
        {
            Ok(s) => s,
            Err(e) => {
                global_metrics().record_turn_failed(turn_started.elapsed().as_millis() as u64);
                return Err(e);
            }
        };

        // 3. 慢任务先发送回执（WS 模式使用同一 stream_id 开启流式占位）
        let stream_id = format!("st-{}", Uuid::new_v4());
        let ack_delay = Duration::from_millis(self.cfg.orca.ack_delay_ms);
        let mut sent_ack = false;

        let saved_attachments: Vec<SavedAttachment> = if msg.attachments.is_empty() {
            Vec::new()
        } else {
            let attachments_fut = ctx.media.fetch_all(&session.orca_session_id, &msg.attachments);
            tokio::pin!(attachments_fut);
            let fetch_res = tokio::select! {
                res = &mut attachments_fut => res,
                _ = tokio::time::sleep(ack_delay) => {
                    sent_ack = true;
                    let ack_text = prepend_reply_header(&reply_header, "已收到附件，正在解密并处理…");
                    self.send_progress_ack(&ctx, &msg, &stream_id, &ack_text).await;
                    attachments_fut.await
                }
            };
            match fetch_res {
                Ok(atts) => atts,
                Err(e) => {
                    global_metrics().record_turn_failed(turn_started.elapsed().as_millis() as u64);
                    let err_text = prepend_reply_header(&reply_header, &format!("附件下载或解密失败：{e}"));
                    let _ = self
                        .deliver_outgoing(
                            &ctx,
                            &msg,
                            &stream_id,
                            sent_ack,
                            &OutgoingMessage {
                                text: err_text,
                                attachments: Vec::new(),
                            },
                            false,
                        )
                        .await;
                    return Err(e);
                }
            }
        };

        // 4. 超过摘要阈值时压缩早期消息，控制上下文 Token 占用
        let active_summary = match self
            .compact_if_needed(
                &ctx,
                &session.session_key,
                &session.bot_id,
                &session.orca_session_id,
                session.summary.as_deref(),
            )
            .await
        {
            Ok(s) => s.or_else(|| session.summary.clone()),
            Err(e) => {
                global_metrics().record_turn_failed(turn_started.elapsed().as_millis() as u64);
                return Err(e);
            }
        };

        let history = match self
            .store
            .recent_messages(session.session_key.clone(), self.cfg.session.window_messages)
            .await
        {
            Ok(h) => h,
            Err(e) => {
                global_metrics().record_turn_failed(turn_started.elapsed().as_millis() as u64);
                return Err(e);
            }
        };

        let user_summary = build_history_user_content(&cleaned_text, &saved_attachments);
        let att_meta_json = if saved_attachments.is_empty() {
            None
        } else {
            serde_json::to_string(&saved_attachments).ok()
        };

        // 自愈基线：投递前先记录目标 Bot 会话里已存在的历史 unknown_execution discard_id，
        // 后台步骤轮询在本轮 subject 尚未出现时不会把这些旧错误误判为当前卡住。
        // 目标名与实际投递一致：从 bot:<name> / chat:<bot>/<chat-id>（含 default_terminal 回退）解析真实 Bot 名；
        // 只有确实指向具体 Bot 时才查基线，避免把 "active"/"default" 等别名传进去打无效 WARN。
        let heal_baseline = match ctx.orca.heal_baseline_bot_name(&session.bot_id).await {
            Some(bot_name) => ctx.orca.snapshot_unknown_execution_ids(&bot_name).await,
            None => std::collections::HashSet::new(),
        };

        // 5. 异步投递 Orca：立即返回「已投递」回执，后台继续轮询该账号专属邮箱的回传
        let mut session = session;
        let runtime = ctx.orca.runtime_prefs_snapshot();
        let turn_text = if ctx.prefs.read().await.backend == crate::config::OrcaBackend::CliOrchestration {
            if runtime.group_collab && msg.scope.is_group() {
                format!("[WECOM_GROUP_COLLAB] 本轮允许在已指定的 Orca 群内协作一次。未确定唯一群请先询问，禁止递归派单或重复转发，由你统一回复。\n{cleaned_text}")
            } else {
                format!("[WECOM_PRIVATE] 本轮不得将消息、文件或结果转发到群或发起群协作。\n{cleaned_text}")
            }
        } else { cleaned_text.clone() };
        let mut send_result = ctx
            .orca
            .send_turn_async(
                &session.bot_id,
                &session.orca_session_id,
                active_summary.as_deref(),
                &history,
                &turn_text,
                &saved_attachments,
            )
            .await;
        // 投递失败且疑似目标 Bot 不存在：强制按稳定 UUID 对账一次，确认改名则用新目标透明重试一次
        if let Err(e) = &send_result {
            let err_text = e.to_string();
            if crate::bot_sync::looks_like_missing_bot_error(&err_text) {
                let effective = {
                    let b = session.bot_id.trim();
                    if !b.is_empty() && b != "default" && b != "active" {
                        b.to_string()
                    } else {
                        ctx.orca.runtime_default_terminal().await
                    }
                };
                if let Some(new_target) = crate::bot_sync::heal_renamed_target(
                    &ctx.orca.cli_bin(),
                    &self.store,
                    Some(self),
                    &effective,
                )
                .await
                {
                    tracing::info!(
                        account_id = %account_id,
                        old_target = %effective,
                        new_target = %new_target,
                        "目标 Bot 已改名，已按 UUID 同步并用新目标重试投递一次"
                    );
                    let retry_id = if session.bot_id.trim() == effective.trim() {
                        new_target.clone()
                    } else {
                        session.bot_id.clone()
                    };
                    send_result = ctx
                        .orca
                        .send_turn_async(
                            &retry_id,
                            &session.orca_session_id,
                            active_summary.as_deref(),
                            &history,
                            &turn_text,
                            &saved_attachments,
                        )
                        .await;
                    if send_result.is_ok() && retry_id != session.bot_id {
                        session.bot_id = retry_id;
                    }
                }
            }
        }
        let (mut out, pending) = match send_result {
            Ok(res) => res,
            Err(e) => {
                global_metrics().record_turn_failed(turn_started.elapsed().as_millis() as u64);
                let err_text = prepend_reply_header(&reply_header, &format!("执行失败：{e}"));
                let _ = self
                    .deliver_outgoing(
                        &ctx,
                        &msg,
                        &stream_id,
                        sent_ack,
                        &OutgoingMessage {
                            text: err_text,
                            attachments: Vec::new(),
                        },
                        false,
                    )
                    .await;
                return Err(e);
            }
        };

        // 5.5 若存在异步 pending 回复，立即登记主题路由与首轮在途标记（先于可能失败的写库与回执发送），
        //     避免写库/发回执中途失败时漏掉该主题的后台后续回信跟踪。
        let mut bound_pending = false;
        let mut early_subject_guard = if let Some(ref p) = pending {
            if let Err(e) = self.store.bind_pending(&msg,p).await {
                tracing::warn!(error=%e,"登记请求编号失败，继续监听原回信");
            } else {
                bound_pending = true;
            }
            Some(
                self.register_reply_route(
                    &account_id,
                    &msg.scope,
                    &session.session_key,
                    &session.bot_id,
                    p.subject(),
                    p.sent_msg_id(),
                    p.sender_handle(),
                    p.direct_session_id(),
                )
                .await,
            )
        } else {
            None
        };

        // 6. 持久化本轮对话（若存在异步 pending 回复，先不递增轮次，待真实回复到达后再回写并递增）
        let is_async_pending = pending.is_some();
        let task_number=self.store.task_number(&msg).await.unwrap_or(None);
        let can_scope_stop=bound_pending && task_number.is_some() && pending.as_ref().is_some_and(|p|p.is_direct() && p.execution_request().is_some());
        if let Err(e) = self
            .store
            .append_message(
                session.session_key.clone(),
                "user".into(),
                user_summary,
                att_meta_json,
                false,
            )
            .await
        {
            global_metrics().record_turn_failed(turn_started.elapsed().as_millis() as u64);
            return Err(e);
        }
        if let Err(e) = self
            .store
            .append_message(
                session.session_key.clone(),
                "assistant".into(),
                out.text.clone(),
                None,
                !is_async_pending,
            )
            .await
        {
            global_metrics().record_turn_failed(turn_started.elapsed().as_millis() as u64);
            return Err(e);
        }

        // 7. 立即回传「已投递」回执。若有异步 pending 回复，此处只开流占位（finish=false 保持流可更新）；
        //    否则一次性推送全量内容并 finish=true 结束流。
        // 同步回复（cli_terminal / HTTP / 编排同步返回）同样解析 FILE: 标记并作为附件回传；
        // 异步 pending 时此处只是「已投递」占位回执，真实回复在后台任务里解析。
        let sync_out;
        let mut sync_origins = HashMap::new();
        let mut sync_remote_failed = false;
        let mut sync_remote_temps: Vec<std::path::PathBuf> = Vec::new();
        let deliver_out = if is_async_pending {
            // 异步占位回执同样带上回复头部（真实回复与进度气泡由后台任务统一拼头）
            out.text = with_task_controls(&prepend_reply_header(&reply_header, &out.text),task_number,can_scope_stop);
            &out
        } else {
            let sync_on_host = resolve_on_host_for_label(
                &ctx.orca,
                &session.bot_id,
                &session.orca_session_id,
                &self.cfg.orca.cli_bin,
            )
            .await;
            let policy = self.session_file_policy(&session.orca_session_id,&account_id,sync_on_host.as_deref(),None);
            let parsed =
                resolve_file_marks_maybe_remote(&out.text, &policy, sync_on_host.as_deref()).await;
            let mut sync_text = parsed.text.clone();
            if let Some(notice) = crate::orca::blocked_file_marks_notice(parsed.blocked) {
                sync_text.push_str(&notice);
            }
            if let Some(notice) = crate::orca::missing_file_marks_notice(parsed.missing) {
                sync_text.push_str(&notice);
            }
            if let Some(notice) = remote_file_fetch_failed_notice(parsed.remote_failed) {
                sync_text.push_str(&notice);
            }
            let mut sync_atts = out.attachments.clone();
            sync_atts.extend(parsed.attachments.iter().cloned());
            sync_origins = parsed.origins;
            sync_remote_failed = parsed.remote_failed > 0;
            sync_remote_temps = parsed.remote_temps.clone();
            sync_out = OutgoingMessage {
                text: prepend_reply_header(&reply_header, &sync_text),
                attachments: sync_atts,
            };
            &sync_out
        };
        if !is_async_pending {
            if let Err(e) = self.store.archive_result(&msg,&deliver_out.text,&deliver_out.attachments,sync_origins).await {
                tracing::warn!(error=%e,"保存重发结果失败");
            }
        }
        let deliver_result = if is_async_pending && self.store.local_stop_requested(&msg).await.unwrap_or(false) {
            Ok(())
        } else {
            self.deliver_outgoing_with_controls(&ctx, &msg, &stream_id, sent_ack, deliver_out, is_async_pending, is_async_pending && can_scope_stop).await
        };
        // 远程拉取的临时文件：无论发送成功与否都立即清理
        crate::media::cleanup_remote_temp_files(&sync_remote_temps);
        if is_async_pending {
            if let Err(e) = deliver_result {
                // A provisional acknowledgement is not the final reply. Orca was
                // already submitted; keep waiting and permit normal recovery.
                tracing::warn!(error=%e, "异步占位回复发送失败，继续等待 Orca 最终结果");
            }
        } else {
            let elapsed_ms = turn_started.elapsed().as_millis() as u64;
            let delivered = deliver_result.is_ok() && !sync_remote_failed;
            self.store.task_state(&msg, crate::session::TaskState::outcome(true, delivered, false)).await?;
            global_metrics().record_delivery_result(delivered);
            global_metrics().record_turn_completed(elapsed_ms);
            if let Err(e) = deliver_result { return Err(e); }
            tracing::info!(elapsed_ms, delivered, "同步轮次处理完成");
        }

        // 8. 若存在待回复上下文，后台继续轮询，拿到结果后持久化到 SQLite 并用同一 stream 收尾；
        //    若流已超 10 分钟自动结束，则回退为 markdown 主动推送（24h 内有效），保证完整回复不丢失。
        if let Some(pending) = pending {
            let orca = ctx.orca.clone();
            let bot_name = pending.target_bot_name();
            let on_host = pending.target_on_host().map(str::to_string);
            let subject = pending.subject().to_string();
            let retry_bot_id = session.bot_id.clone();
            let retry_orca_session_id = session.orca_session_id.clone();
            let retry_text = turn_text.clone();
            let retry_attachments = saved_attachments.clone();
            let retry_summary = active_summary.clone();
            let retry_history = history.clone();
            let ws = ctx.ws_sender.clone();
            let app = ctx.app_client.clone();
            let media = ctx.media.clone();
            let store = self.store.clone();
            let session_key = session.session_key.clone();
            let expected_gen = self.current_session_generation(&session_key).await;
            let session_generations = self.session_generations.clone();
            let scoped_output = pending.is_direct().then_some(runtime.output_dir.as_str());
            let file_mark_policy = self.session_file_policy(&session.orca_session_id,&account_id,on_host.as_deref(),scoped_output);
            let journal_msg = msg.clone();
            let scope = msg.scope.clone();
            let transport = msg.transport;
            let req_id = msg.req_id.clone();
            let stream_id = stream_id.clone();
            let max_bytes = self.effective_chunk_bytes();
            let acct_owned = account_id.clone();
            let turn_id_owned = turn_id.clone();
            let reply_span = tracing::info_span!(
                "turn",
                turn_id = %turn_id_owned,
                account_id = %acct_owned,
                subject = %subject
            );
            let session_guard = match guard_slot.take() {
                Some(g) => g,
                None => {
                    // 理论上不会发生（守卫仅在本函数内被取走）；不 panic，避免拖垮整个 worker。
                    // 收尾已开启的占位流后按内部错误返回，由外层释放会话锁并驱动队列。
                    tracing::error!(
                        account_id = %acct_owned,
                        subject = %subject,
                        "会话锁守卫缺失，放弃本轮后台异步回复"
                    );
                    if transport == TransportKind::WsBot {
                        if let (Some(ws), Some(req_id)) = (&ws, &req_id) {
                            if ws.streaming_enabled() {
                                let _ = ws
                                    .respond_stream(
                                        req_id,
                                        &stream_id,
                                        "⚠️ 内部状态异常，本轮未能继续等待回复。",
                                        true,
                                    )
                                    .await;
                            }
                        }
                    }
                    return Err(crate::error::BridgeError::Internal(
                        "session_guard 缺失".into(),
                    ));
                }
            };
            // No standalone automatic stop card: WeCom only permits updating
            // the card during its click callback; otherwise it remains stale.
            // Existing legacy card callbacks stay task-scoped and fail closed.
            let card_id = format!("stop-{turn_id}");
            let router_for_drain = self.clone();
            let route_key_for_drain = route_key.clone();
            // 投递回执里的异常状态提示（如用量上限排队）：步骤进度刷新会整体替换气泡内容，需在刷新时一并保留
            let receipt_notice_for_steps = crate::orca::receipt_notice_line(&out.text);
            // 登记在途任务：优雅退出时等待其收尾（守卫随任务结束/panic 自动释放）
            let in_flight_guard = self.in_flight.track();
            // 复用在步骤 5.5 已登记的主题路由与首轮在途标记（若缺失则兜底补登）
            let subject_guard = match early_subject_guard.take() {
                Some(g) => g,
                None => {
                    self.register_reply_route(
                        &account_id,
                        &msg.scope,
                        &session.session_key,
                        &session.bot_id,
                        &subject,
                        pending.sent_msg_id(),
                        pending.sender_handle(),
                        pending.direct_session_id(),
                    )
                    .await
                }
            };
            tokio::spawn(async move {
                let _in_flight_guard = in_flight_guard;
                let mut permits = Some(permits);
                let mut subject_guards = vec![subject_guard];
                // 跨异步回复全程持有同一 route_key 的会话锁，确保同一会话严格串行
                let session_guard = session_guard;
                let timeout = Duration::from_millis(runtime.wait_timeout_ms.max(1));
                let started = turn_started;

                // 定位目标 Bot 的 Home Chat 会话（支持远程 --environment <host>），并后台实时推流「执行步骤」进度
                let session_id = orca
                    .resolve_bot_session_id_on(&bot_name, on_host.as_deref())
                    .await;
                // 自愈信号：步骤轮询检测到会话卡住并 discard 成功后，通知主流程重投原消息
                let (heal_tx, mut heal_rx) = tokio::sync::oneshot::channel::<()>();
                let live_view = Arc::new(std::sync::Mutex::new(LiveStreamView::default()));
                let steps_task = match session_id.clone() {
                    Some(sid) => {
                        let orca_poll = orca.clone();
                        let poll_host = on_host.clone();
                        let poll_baseline = heal_baseline.clone();
                        let poll_ws = ws.clone();
                        let poll_req = req_id.clone();
                        let poll_stream = stream_id.clone();
                        let poll_subject = subject.clone();
                        let poll_notice = receipt_notice_for_steps.clone();
                        let poll_gens = session_generations.clone();
                        let poll_session_key = session_key.clone();
                        let poll_view = live_view.clone();
                        let poll_header = reply_header.clone();
                        let poll_store=store.clone();
                        let poll_msg=journal_msg.clone();
                        Some(tokio::spawn(async move {
                            const MAX_DISCARD_ATTEMPTS: u8 = 3; // 初次尝试 + 最多重试 2 次
                            let mut last_sig = String::new();
                            let mut discard_attempts: u8 = 0;
                            // 本轮 subject 连续未出现在会话记录中的轮询次数
                            let mut subject_missing_polls: u32 = 0;
                            loop {
                                let cur_gen = poll_gens
                                    .read()
                                    .await
                                    .get(&poll_session_key)
                                    .copied()
                                    .unwrap_or(0);
                                if late_reply_discarded(expected_gen, cur_gen) || poll_store.local_stop_requested(&poll_msg).await.unwrap_or(false) {
                                    break;
                                }
                                if let Some(info) = orca_poll
                                    .read_agent_turn_on(&sid, poll_host.as_deref(), Some(&poll_subject))
                                    .await
                                {
                                    if info.subject_matched {
                                        subject_missing_polls = 0;
                                    } else {
                                        subject_missing_polls = subject_missing_polls.saturating_add(1);
                                    }
                                    // 自愈：会话卡住（unknown_execution）→ 丢弃卡住的 turn 并通知主流程重投；
                                    // 仅 discard 成功才发自愈信号并退出轮询，失败允许有限重试。
                                    // 本轮 subject 尚未出现时，尾部扫到的 unknown_execution 可能是旧轮次遗留：
                                    // 需连续至少 2 次未见 subject，且 discard_id 不在投递前记录的基线中才触发。
                                    let heal_hint = info.discard_hint.as_deref().filter(|hint| {
                                        crate::orca::tail_heal_allowed(
                                            info.subject_matched,
                                            subject_missing_polls,
                                            hint,
                                            &poll_baseline,
                                        )
                                    });
                                    if let Some(hint) = heal_hint {
                                        if discard_attempts < MAX_DISCARD_ATTEMPTS {
                                            let cur_gen = poll_gens
                                                .read()
                                                .await
                                                .get(&poll_session_key)
                                                .copied()
                                                .unwrap_or(0);
                                            if late_reply_discarded(expected_gen, cur_gen) || poll_store.local_stop_requested(&poll_msg).await.unwrap_or(false) {
                                                break;
                                            }
                                            discard_attempts += 1;
                                            tracing::warn!(
                                                session_id = %sid,
                                                turn_id = hint,
                                                attempt = discard_attempts,
                                                max_attempts = MAX_DISCARD_ATTEMPTS,
                                                "步骤轮询检测到会话卡住，触发自愈 discard"
                                            );
                                            match orca_poll
                                                .discard_turn_on(&sid, poll_host.as_deref(), hint)
                                                .await
                                            {
                                                Ok(()) => {
                                                    let _ = heal_tx.send(());
                                                    break;
                                                }
                                                Err(e) => {
                                                    tracing::warn!(
                                                        error = %e,
                                                        attempt = discard_attempts,
                                                        max_attempts = MAX_DISCARD_ATTEMPTS,
                                                        "自愈 discard 失败"
                                                    );
                                                }
                                            }
                                        }
                                    }
                                    let intermediate = {
                                        let mut view = poll_view.lock().unwrap_or_else(|e| e.into_inner());
                                        view.latest = Some(info.clone());
                                        view.updated_at = Some(tokio::time::Instant::now());
                                        view.intermediate.clone()
                                    };
                                    let mut sig = crate::orca::steps_signature(&info);
                                    if let Some(text) = &intermediate {
                                        sig.push_str("|mid:");
                                        sig.push_str(text);
                                    }
                                    if sig != last_sig {
                                        last_sig = sig;
                                        tracing::info!(steps = info.steps.len(), state = ?info.state, "执行步骤进度变化");
                                        if let (Some(ws), Some(req_id)) = (&poll_ws, &poll_req) {
                                          if ws.streaming_enabled() {
                                            let cur_gen = poll_gens
                                                .read()
                                                .await
                                                .get(&poll_session_key)
                                                .copied()
                                                .unwrap_or(0);
                                            if late_reply_discarded(expected_gen, cur_gen) || poll_store.local_stop_requested(&poll_msg).await.unwrap_or(false) {
                                                break;
                                            }
                                            let progress_line = match &intermediate {
                                                Some(text) => Some(render_intermediate_stream(
                                                    text,
                                                    &info,
                                                    poll_notice.as_deref(),
                                                )),
                                                None => crate::orca::render_progress_line(&info),
                                            };
                                            if let Some(line) = progress_line {
                                                tracing::info!(line = %line, "推流执行步骤进度");
                                                let line = match &poll_notice {
                                                    Some(notice) if intermediate.is_none() => {
                                                        format!("{line}\n\n{notice}")
                                                    }
                                                    _ => line,
                                                };
                                                let line = prepend_reply_header(&poll_header, &line);
                                                let hinted = with_task_controls(&line,task_number,can_scope_stop);
                                                let _ = ws.respond_stream(req_id, &poll_stream, &hinted, false).await;
                                            }
                                          }
                                        }
                                    }
                                    // 本轮完成（有步骤且 done）才退出；否则继续等本轮开始/推进
                                    if info.state.as_deref() == Some("done") && !info.steps.is_empty() {
                                        break;
                                    }
                                }
                                tokio::time::sleep(Duration::from_millis(1500)).await;
                            }
                        }))
                    }
                    None => None,
                };

                // 等正文；若步骤轮询先触发自愈，则 discard 已完成，改为重投原消息。
                // biased：原回复分支优先，原回复已到达时不会被同时就绪的自愈信号抢占。
                // 等待期间若 /new、/reset 改变了会话代际，提前结束等待并释放会话锁，让新会话可以继续。
                let mut round_request_id = pending.sent_msg_id().map(str::to_string);
                let mut round_sender = pending.sender_handle().map(str::to_string);
                let pending_is_direct = pending.is_direct();
                let mut reply_fut = Box::pin(pending.wait_reply_with_id(timeout));
                let mut current_subject = subject.clone();
                let mut healed = false;
                let mut reset_while_waiting = false;
                let mut local_stop_seen=false;
                let (reply_opt, final_subject) = loop {
                    tokio::select! {
                    biased;
                    r = &mut reply_fut => break (r, current_subject),
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {
                        // Stop only this reply's progress. Keep its original
                        // request wait and target/session permit until terminal
                        // confirmation (or a durable unresolved fence).
                        if !local_stop_seen && store.local_stop_requested(&journal_msg).await.unwrap_or(false) {
                            local_stop_seen=true;
                            if let Some(task)=&steps_task {task.abort();}
                            if transport==TransportKind::WsBot {
                                if let (Some(sender),Some(req))=(&ws,&req_id) {
                                    if sender.streaming_enabled() {
                                        let _=sender.respond_stream(req,&stream_id,
                                            "⏹ Bridge 已停止该任务的回传更新；原 Orca 仍可能执行，后台等待确认。",true).await;
                                    }
                                }
                            }
                        }
                        let current_gen = session_generations
                            .read()
                            .await
                            .get(&session_key)
                            .copied()
                            .unwrap_or(0);
                        if late_reply_discarded(expected_gen, current_gen) {
                            reset_while_waiting = true;
                            break (None, current_subject);
                        }
                    }
                    heal = &mut heal_rx, if !healed && !reset_while_waiting => {
                        healed = true;
                        if heal.is_err() {
                            // 步骤轮询任务已退出且未触发自愈：继续只等原回复
                            continue;
                        }
                        let current_gen = session_generations
                            .read()
                            .await
                            .get(&session_key)
                            .copied()
                            .unwrap_or(0);
                        if late_reply_discarded(expected_gen, current_gen) {
                            reset_while_waiting = true;
                            break (None, current_subject);
                        }
                        // A stopped task must never be replayed by self-heal.
                        if !store.reserve_self_heal(&journal_msg).await.unwrap_or(false) {
                            continue;
                        }
                        tracing::warn!("自愈 discard 已完成，重投原消息");
                        match orca
                            .send_turn_async(
                                &retry_bot_id,
                                &retry_orca_session_id,
                                retry_summary.as_deref(),
                                &retry_history,
                                &retry_text,
                                &retry_attachments,
                            )
                            .await
                        {
                            Ok((_, Some(p2))) => {
                                let ns = p2.subject().to_string();
                                round_request_id = p2.sent_msg_id().map(str::to_string);
                                round_sender = p2.sender_handle().map(str::to_string);
                                // 自愈已丢弃原请求：屏蔽原主题的迟到回复，避免与重投结果重复
                                if crate::session::normalize_orca_subject(&ns)
                                    != crate::session::normalize_orca_subject(&subject)
                                {
                                    if let Err(e) = store.cancel_reply_route(subject.clone()).await {
                                        tracing::warn!(account_id = %acct_owned, error = %e, "取消自愈前的回信路由失败");
                                    }
                                }
                                let rebound = store.bind_pending(&journal_msg,&p2).await.is_ok();
                                subject_guards.push(
                                    router_for_drain
                                        .register_reply_route(
                                            &acct_owned,
                                            &scope,
                                            &session_key,
                                            &retry_bot_id,
                                            &ns,
                                            p2.sent_msg_id(),
                                            p2.sender_handle(),
                                            p2.direct_session_id(),
                                        )
                                        .await,
                                );
                                // 替换 reply_fut 并继续主 select 循环，确保重试期间同样响应 /stop、/new、/reset 取消
                                current_subject = ns;
                                reply_fut = Box::pin(p2.wait_reply_with_id(timeout));
                                if rebound { let _ = store.release_self_heal(&journal_msg).await; }
                            }
                            Ok((sync_out, None)) => {
                                // The replacement has no bound pending ID. Keep the
                                // stop reservation through finalization.
                                if sync_out.text.trim().is_empty() {
                                    break (None, current_subject);
                                } else {
                                    break (Some((sync_out.text, None)), current_subject);
                                }
                            }
                            Err(e) => {
                                // Submission outcome may be uncertain; do not expose the old ID.
                                tracing::warn!(account_id = %acct_owned, error = %e, "自愈重投原消息失败");
                                break (None, current_subject);
                            }
                        }
                    }
                    }
                };

                // 拿到回复后、写入历史与发送回复之前校验会话代际：
                // 已被 /new、/reset 作废的迟到回复直接丢弃（既不写 SQLite 也不发给用户），
                // 仅安静结束此前开启的占位流，并随任务结束释放会话锁。
                let current_gen = session_generations
                    .read()
                    .await
                    .get(&session_key)
                    .copied()
                    .unwrap_or(0);
                if reset_while_waiting || late_reply_discarded(expected_gen, current_gen) {
                    tracing::info!(
                        account_id = %acct_owned,
                        session_key = %session_key,
                        expected_gen,
                        current_gen,
                        "会话在异步回复期间已重置，丢弃迟到回复（不写入历史、不发送给用户）"
                    );
                    // 已被 /stop、/new、/reset 等作废：屏蔽本任务主题的滞后回信
                    for guard in &subject_guards {
                        if let Err(e) = store.cancel_reply_route(guard.subject.clone()).await {
                            tracing::warn!(account_id = %acct_owned, error = %e, "标记回信路由已取消失败");
                        }
                    }
                    if let Some(task) = steps_task {
                        task.abort();
                        let _ = task.await;
                    }
                    if transport == TransportKind::WsBot {
                        if let (Some(ws), Some(req_id)) = (&ws, &req_id) {
                            // 用中止提示替换占位进度（含 /stop 提示），并 finish 结束该流，避免一直停在“思考中”。
                            // 非流式模式从未开启占位流，无需也不能补发收尾流。
                            if ws.streaming_enabled() {
                                let _ = ws
                                    .respond_stream(req_id, &stream_id, STOPPED_STREAM_TEXT, true)
                                    .await;
                            }
                        }
                    }
                    drop(subject_guards);
                    router_for_drain.stop_cards.lock().await.mark_completed(&card_id);
                    drop(permits.take());
                    drop(session_guard);
                    let _ = store.task_state(&journal_msg,crate::session::TaskState::Stopped).await;
                    global_metrics().record_turn_cancelled();
                    router_for_drain
                        .schedule_next_pending(&route_key_for_drain)
                        .await;
                    return;
                }

                let (reply_opt, reply_msg_id) = match reply_opt {
                    Some((body, mid)) => {
                        // M3：首轮回复（含进程内缓冲命中）统一做截断检测，疑似截断时重读一次
                        let body = orca
                            .ensure_complete_body(body, mid.as_deref(), round_sender.as_deref())
                            .await;
                        (Some(body), mid)
                    }
                    None => (None, None),
                };
                // 首轮收口改为等待 Orca 会话真正空闲：首条回信到达时若关联会话仍为 working，
                // 先把中间回信展示在流式气泡中并继续同步步骤，持续收集同一主题的后续回信，
                // 直到会话离开 working、达到流式安全等待上限或收到 /stop。
                let mut hit_stream_limit = false;
                let mut stopped_during_idle_wait = false;
                let mut round_replies: Vec<RoundReply> = Vec::new();
                if let Some(first_body) = reply_opt.clone() {
                    let mut checked_reply_ids: HashSet<String> = HashSet::new();
                    let mut notice_reply_ids: HashSet<String> = HashSet::new();
                    if let Some(ref mid) = reply_msg_id {
                        if !mid.is_empty() {
                            checked_reply_ids.insert(mid.clone());
                        }
                    }
                    let collect_round = |messages: Vec<crate::orca::InboxMessage>,
                                         replies: &mut Vec<RoundReply>,
                                         notice_ids: &mut HashSet<String>| {
                        let mut added_ids: Vec<String> = Vec::new();
                        for m in messages {
                            if !inbox_message_belongs_to_round(
                                &m,
                                &final_subject,
                                round_request_id.as_deref(),
                                round_sender.as_deref(),
                            ) {
                                continue;
                            }
                            if m.is_notice {
                                if let Some(ref id) = m.id {
                                    notice_ids.insert(id.clone());
                                }
                            }
                            // 暂存原始正文，待 ensure_complete_body 完成后再对通知类消息统一格式化，避免重读覆盖前缀
                            if insert_round_reply(
                                replies,
                                RoundReply {
                                    id: m.id.clone(),
                                    sequence: m.sequence,
                                    body: m.body.clone(),
                                },
                            ) {
                                if let Some(id) = m.id.filter(|s| !s.is_empty()) {
                                    added_ids.push(id);
                                }
                            }
                        }
                        added_ids
                    };
                    let finalize_unchecked =
                        |replies: &mut [RoundReply], checked: &mut HashSet<String>|
                         -> Vec<(String, String)> {
                            let mut todo = Vec::new();
                            for r in replies.iter() {
                                if let Some(id) = r.id.as_deref().filter(|s| !s.is_empty()) {
                                    if !checked.contains(id) && !r.body.is_empty() {
                                        todo.push((id.to_string(), r.body.clone()));
                                    }
                                }
                            }
                            for (id, _) in &todo {
                                checked.insert(id.clone());
                            }
                            todo
                        };
                    let inbox = orca.collect_round_inbox_messages().await;
                    let first_seq = reply_msg_id
                        .as_deref()
                        .and_then(|id| {
                            inbox
                                .iter()
                                .find(|m| m.id.as_deref() == Some(id))
                                .map(|m| m.sequence)
                        })
                        .unwrap_or(0);
                    insert_round_reply(
                        &mut round_replies,
                        RoundReply {
                            id: reply_msg_id.clone(),
                            sequence: first_seq,
                            body: first_body,
                        },
                    );
                    let limit = idle_wait_limit(timeout);
                    let has_steps_task = steps_task.is_some();
                    let read_state_direct = || async {
                        match session_id.as_deref() {
                            Some(sid) => orca
                                .read_agent_turn_on(sid, on_host.as_deref(), Some(&final_subject))
                                .await
                                .map(|info| info.state),
                            None => None,
                        }
                    };
                    const LIVE_STATE_STALE_AFTER: Duration = Duration::from_secs(5);
                    let read_state_cached = || {
                        let view = live_view.lock().unwrap_or_else(|e| e.into_inner());
                        let info = view.latest.as_ref()?;
                        // done 状态属于终态，无需再重复直读；其他状态若超过 5s 未刷新则退回直读，避免 CLI 瞬时失败后卡在陈旧 working。
                        let is_fresh = view
                            .updated_at
                            .map(|t| t.elapsed() <= LIVE_STATE_STALE_AFTER)
                            .unwrap_or(false);
                        if is_fresh || info.state.as_deref() == Some("done") {
                            Some(info.state.clone())
                        } else {
                            None
                        }
                    };
                    let state_now = if has_steps_task {
                        match read_state_cached() {
                            Some(s) => Some(s),
                            None => read_state_direct().await,
                        }
                    } else if session_id.is_some() {
                        read_state_direct().await
                    } else {
                        None
                    };
                    let mut decision = decide_after_first_reply(
                        session_id.as_deref(),
                        state_now.as_ref().and_then(|s| s.as_deref()),
                        started.elapsed(),
                        limit,
                    );
                    if decision == IdleWaitDecision::KeepWaiting
                        || decision == IdleWaitDecision::CloseLimit
                    {
                        // 首条回信之后可能已有同主题的后续回信，先一并收集
                        let mut replies = std::mem::take(&mut round_replies);
                        let _ = collect_round(inbox, &mut replies, &mut notice_reply_ids);
                        let todo = finalize_unchecked(&mut replies, &mut checked_reply_ids);
                        round_replies = replies;
                        for (id, rbody) in todo {
                            let mut full = orca
                                .ensure_complete_body(rbody, Some(&id), round_sender.as_deref())
                                .await;
                            if notice_reply_ids.contains(&id) {
                                full = crate::orca::format_bot_request_notice(&full);
                            }
                            if let Some(slot) =
                                round_replies.iter_mut().find(|x| x.id.as_deref() == Some(&id))
                            {
                                slot.body = full;
                            }
                        }
                    }
                    if decision == IdleWaitDecision::KeepWaiting {
                        tracing::info!(
                            account_id = %acct_owned,
                            subject = %final_subject,
                            "首条回信到达时 Orca 会话仍在 working，继续保持流式气泡并等待会话空闲"
                        );
                        let streaming = transport == TransportKind::WsBot
                            && ws.as_ref().is_some_and(|w| w.streaming_enabled())
                            && req_id.is_some();
                        let mut shown = String::new();
                        // 静默追踪：最近一次可观测活动（新回信 / 新执行步骤）的时刻，
                        // 用于「回信已送达且本轮无新增活动」的实质结束判定
                        let mut last_activity = Instant::now();
                        let mut prev_steps_sig = String::new();
                        loop {
                            if store.local_stop_requested(&journal_msg).await.unwrap_or(false) { break; }
                            let merged = merge_round_reply_bodies(&round_replies);
                            let (steps_sig, has_running_tools) = {
                                let view =
                                    live_view.lock().unwrap_or_else(|e| e.into_inner());
                                let latest = view.latest.clone().unwrap_or_default();
                                (
                                    crate::orca::steps_signature(&latest),
                                    latest.steps.iter().any(|st| st.last_state == "running"),
                                )
                            };
                            if merged != shown || steps_sig != prev_steps_sig {
                                last_activity = Instant::now();
                            }
                            prev_steps_sig = steps_sig;
                            // 静默时长：仅在有回信且无工具运行中时计数；工具执行中视为活动
                            let quiet_for = if merged.is_empty() || has_running_tools {
                                None
                            } else {
                                Some(last_activity.elapsed())
                            };
                            if streaming && merged != shown {
                                shown = merged.clone();
                                let info = {
                                    let mut view =
                                        live_view.lock().unwrap_or_else(|e| e.into_inner());
                                    view.intermediate = Some(merged.clone());
                                    view.latest.clone().unwrap_or_default()
                                };
                                // 仅在没有并发 steps_task 时由此循环直接推流，避免与 steps_task 竞争调用 respond_stream
                                if !has_steps_task {
                                    let text = render_intermediate_stream(
                                        &merged,
                                        &info,
                                        receipt_notice_for_steps.as_deref(),
                                    );
                                    let text = prepend_reply_header(&reply_header, &text);
                                    let hinted = with_task_controls(&text,task_number,can_scope_stop);
                                    if let (Some(ws), Some(req_id)) = (&ws, &req_id) {
                                        let _ = ws
                                            .respond_stream(req_id, &stream_id, &hinted, false)
                                            .await;
                                    }
                                }
                            } else if !streaming {
                                live_view
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .intermediate = Some(merged);
                            }
                            tokio::time::sleep(Duration::from_millis(1500)).await;
                            let current_gen = session_generations
                                .read()
                                .await
                                .get(&session_key)
                                .copied()
                                .unwrap_or(0);
                            let stopped = late_reply_discarded(expected_gen, current_gen);
                            let state = if has_steps_task {
                                match read_state_cached() {
                                    Some(s) => Some(s),
                                    None => read_state_direct().await,
                                }
                            } else {
                                read_state_direct().await
                            };
                            decision = decide_while_waiting(
                                stopped,
                                state.as_ref().and_then(|s| s.as_deref()),
                                state.is_some(),
                                started.elapsed(),
                                limit,
                                quiet_for,
                            );
                            let inbox = orca.collect_round_inbox_messages().await;
                            let mut replies = std::mem::take(&mut round_replies);
                            let _ = collect_round(inbox, &mut replies, &mut notice_reply_ids);
                            let todo = finalize_unchecked(&mut replies, &mut checked_reply_ids);
                            round_replies = replies;
                            for (id, rbody) in todo {
                                let mut full = orca
                                    .ensure_complete_body(rbody, Some(&id), round_sender.as_deref())
                                    .await;
                                if notice_reply_ids.contains(&id) {
                                    full = crate::orca::format_bot_request_notice(&full);
                                }
                                if let Some(slot) =
                                    round_replies.iter_mut().find(|x| x.id.as_deref() == Some(&id))
                                {
                                    slot.body = full;
                                }
                            }
                            match decision {
                                IdleWaitDecision::KeepWaiting => continue,
                                IdleWaitDecision::AbortStopped => {
                                    stopped_during_idle_wait = true;
                                    break;
                                }
                                IdleWaitDecision::CloseQuiet => {
                                    // 实质结束：回信已送达，静默窗口内无新回信/新步骤/运行中工具。
                                    // 不追加「仍在后台」提示——本轮内容已完整交付，后续活动走「后续回信」。
                                    tracing::info!(
                                        account_id = %acct_owned,
                                        subject = %final_subject,
                                        replies = round_replies.len(),
                                        "回信送达后本轮无新增活动，按静默判定实质结束，收口流式气泡"
                                    );
                                    break;
                                }
                                IdleWaitDecision::CloseLimit => {
                                    hit_stream_limit = true;
                                    tracing::info!(
                                        account_id = %acct_owned,
                                        subject = %final_subject,
                                        replies = round_replies.len(),
                                        "等待会话空闲达到流式安全等待上限，先收口已收到的回信，后续回信交由后台监听器推送"
                                    );
                                    break;
                                }
                                _ => {
                                    // 会话已离开 working：再补拉一次 inbox，避免最后一刻发出的回信漏掉
                                    let inbox = orca.collect_round_inbox_messages().await;
                                    let mut replies = std::mem::take(&mut round_replies);
                                    let _ = collect_round(inbox, &mut replies, &mut notice_reply_ids);
                                    let todo = finalize_unchecked(&mut replies, &mut checked_reply_ids);
                                    round_replies = replies;
                                    for (id, rbody) in todo {
                                        let mut full = orca
                                            .ensure_complete_body(
                                                rbody,
                                                Some(&id),
                                                round_sender.as_deref(),
                                            )
                                            .await;
                                        if notice_reply_ids.contains(&id) {
                                            full = crate::orca::format_bot_request_notice(&full);
                                        }
                                        if let Some(slot) = round_replies
                                            .iter_mut()
                                            .find(|x| x.id.as_deref() == Some(&id))
                                        {
                                            slot.body = full;
                                        }
                                    }
                                    tracing::info!(
                                        account_id = %acct_owned,
                                        subject = %final_subject,
                                        replies = round_replies.len(),
                                        "Orca 会话已空闲，收口本轮流式气泡"
                                    );
                                    break;
                                }
                            }
                        }
                    } else if decision == IdleWaitDecision::CloseLimit {
                        hit_stream_limit = true;
                    }
                }

                if stopped_during_idle_wait {
                    tracing::info!(
                        account_id = %acct_owned,
                        session_key = %session_key,
                        "等待会话空闲期间任务已被 /stop 等操作中止，丢弃本轮回信"
                    );
                    for guard in &subject_guards {
                        if let Err(e) = store.cancel_reply_route(guard.subject.clone()).await {
                            tracing::warn!(account_id = %acct_owned, error = %e, "标记回信路由已取消失败");
                        }
                    }
                    if let Some(task) = steps_task {
                        task.abort();
                        let _ = task.await;
                    }
                    if transport == TransportKind::WsBot {
                        if let (Some(ws), Some(req_id)) = (&ws, &req_id) {
                            if ws.streaming_enabled() {
                                let _ = ws
                                    .respond_stream(req_id, &stream_id, STOPPED_STREAM_TEXT, true)
                                    .await;
                            }
                        }
                    }
                    drop(subject_guards);
                    router_for_drain.stop_cards.lock().await.mark_completed(&card_id);
                    drop(permits.take());
                    drop(session_guard);
                    let _ = store.task_state(&journal_msg,crate::session::TaskState::Stopped).await;
                    global_metrics().record_turn_cancelled();
                    router_for_drain
                        .schedule_next_pending(&route_key_for_drain)
                        .await;
                    return;
                }

                // 停止步骤进度轮询，并读取最终结构化结果（正文到达 ≈ Bot 已完成本轮）
                if let Some(task) = steps_task {
                    task.abort();
                    let _ = task.await;
                }
                let may_finalize=store.claim_reply_finalization(&journal_msg).await.unwrap_or(false);
                if !may_finalize {
                    if let Some(fence)=store.local_stop_by_message(&journal_msg).await.unwrap_or(None) {
                        let remaining_secs=timeout.saturating_sub(started.elapsed()).as_secs().clamp(5,600);
                        let confirmed=router_for_drain.verify_local_stop_fence(&fence,remaining_secs).await;
                        if !confirmed {
                            let _=store.task_state(&journal_msg,crate::session::TaskState::Unknown).await;
                        }
                        // Only this task's subjects; no session generation bump.
                        for guard in &subject_guards {
                            let _=store.cancel_reply_route(guard.subject.clone()).await;
                        }
                        if !local_stop_seen && transport==TransportKind::WsBot {
                            if let (Some(sender),Some(req))=(&ws,&req_id) {
                                if sender.streaming_enabled() {
                                    let _=sender.respond_stream(req,&stream_id,
                                        "⏹ Bridge 已停止该任务回传；原 Orca 执行状态请在 Orca 核对。",true).await;
                                }
                            }
                        }
                        global_metrics().record_turn_cancelled();
                    } else {
                        tracing::warn!("未能安全确认最终回复可提交，停止回传");
                    }
                    drop(subject_guards);
                    drop(permits.take());
                    drop(session_guard);
                    router_for_drain.schedule_next_pending(&route_key_for_drain).await;
                    return;
                }
                let final_info: crate::orca::AgentTurnInfo = match session_id.as_deref() {
                    Some(sid) => orca
                        .read_agent_turn_on(sid, on_host.as_deref(), Some(&final_subject))
                        .await
                        .unwrap_or_default(),
                    None => crate::orca::AgentTurnInfo::default(),
                };
                tracing::info!(steps = final_info.steps.len(), agent = ?final_info.agent, "本轮最终执行过程");

                // 权威正文：以 turn 最终 assistant 输出为准，避免 Bot 重复/测试消息被无脑拼接；
                // turn 输出缺失时回退为 inbox 拼接合并。
                // 方案 D：开启聚合时取 turn 内多条 assistant 文本（群协作细节不再只落到末条）。
                let turn_text = orca.turn_authoritative_text(&final_info);
                let reply_opt = if reply_opt.is_some() && !round_replies.is_empty() {
                    Some(choose_authoritative_reply(&round_replies, turn_text.as_deref()))
                } else {
                    reply_opt
                };
                // 首轮回复即将送达企微：先登记其 Orca 消息 ID，防止后台监听器并发重复推送；
                // 若后续出站发送完全失败，则回滚该标记以便后台监听器在连接恢复后自动补发。
                // last_sequence 游标仅在确认送达后推进，避免发送失败时掩盖漏信窗口。
                // 首轮回复的「已送达」登记必须等到确认送达后再写（见下方发送结果分支）：
                // 若在发送前登记，进程在发送途中中断（重启/崩溃）会让后台监听器永久跳过该回复。
                // 发送前这段时间由 in_flight_subjects 在途主题守卫阻止后台监听器抢发。
                let mut tracked_reply_msg_ids: Vec<String> = Vec::new();
                let mut max_round_seq: i64 = 0;
                if reply_opt.is_some() {
                    if let Some(ref mid) = reply_msg_id {
                        tracked_reply_msg_ids.push(mid.clone());
                    }
                    for r in &round_replies {
                        if r.sequence > max_round_seq {
                            max_round_seq = r.sequence;
                        }
                        if let Some(id) = r.id.as_deref().filter(|s| !s.is_empty()) {
                            if !tracked_reply_msg_ids.iter().any(|x| x == id) {
                                tracked_reply_msg_ids.push(id.to_string());
                            }
                        }
                    }
                };
                let had_reply = reply_opt.is_some();
                let delivery_keys: Vec<String> = if !had_reply { Vec::new() } else if pending_is_direct {
                    subject_guards.iter().filter(|g| !g.subject.is_empty())
                        .map(|g| format!("{acct_owned}:direct-recover:{}", g.subject)).collect()
                } else {
                    tracked_reply_msg_ids.iter().map(|id| format!("{acct_owned}:{id}")).collect()
                };
                let execution_elapsed_ms = started.elapsed().as_millis() as u64;
                let reply_text = match reply_opt {
                    Some(reply) => {
                        if let Err(e) = store
                            .append_reply_history(
                                &delivery_keys,
                                session_key,
                                reply.clone(),
                                true,
                            )
                            .await
                        {
                            tracing::warn!(account_id = %acct_owned, error = %e, "异步 Orca 回复写入 SQLite 失败");
                        }
                        reply
                    }
                    None => {
                        "等待 Orca 协作回复超时或失败，请稍后重试或检查目标 Bot 状态。".to_string()
                    }
                };

                // 解析出站文件标记：Bot 用 `FILE: <绝对路径>` 回传的产物 → 经安全策略校验后作为附件发图/发文件，
                // 正文里的标记行被替换掉，仅保留描述文字。
                let resolved_marks = resolve_file_marks_maybe_remote(
                    &reply_text,
                    &file_mark_policy,
                    on_host.as_deref(),
                )
                .await;
                let remote_temps = resolved_marks.remote_temps;
                let remote_failed = resolved_marks.remote_failed;
                let missing_files = resolved_marks.missing;
                let (clean_text, out_attachments, blocked_files) = (
                    resolved_marks.text,
                    resolved_marks.attachments,
                    resolved_marks.blocked,
                );

                // 对齐飞书桥：提取末尾 `<followups>a|b|c</followups>`，企微无按钮 UI，降级为文本建议。
                // 读 OrcaClient 的热值快照（与 safety_mode 一致），保证面板切换后无需重启即生效。
                let (clean_text, followup_items) = if orca.runtime_prefs_snapshot().followups_enabled {
                    crate::orca::parse_followups(&clean_text)
                } else {
                    (clean_text, Vec::new())
                };

                // 追加「执行过程」步骤清单 + footer（agent · 耗时），作为最终回复。
                // 正文已出现并不证明每个工具成功结束；保留 Orca 明确报告的工具状态。
                let final_steps = if final_info.subject_matched && final_info.latest_user_subject_matched {
                    final_info.steps.clone()
                } else { Vec::new() };
                let mut final_text = crate::orca::render_final_reply(
                    &clean_text,
                    &final_steps,
                    final_info.agent.as_deref(),
                    started.elapsed(),
                );
                if let Some(notice) = crate::orca::blocked_file_marks_notice(blocked_files) {
                    final_text.push_str(&notice);
                }
                if let Some(notice) = crate::orca::missing_file_marks_notice(missing_files) {
                    final_text.push_str(&notice);
                }
                if let Some(notice) = remote_file_fetch_failed_notice(remote_failed) {
                    final_text.push_str(&notice);
                }
                // 追问建议统一由下方的 button_interaction 卡承载，正文不再重复追加「你可以继续问」文本，
                // 避免同一批 followups 既出现在正文又单独发一张卡（双重输出）。
                // 上限收口时若本轮正文已收到（回答已产生），不再提示「仍在后台执行」；
                // 该提示仅在正文尚未出现、任务确实还要继续跑时才有意义。
                if hit_stream_limit && clean_text.trim().is_empty() {
                    final_text.push_str(IDLE_WAIT_LIMIT_NOTE);
                }
                // 最终回复拼上回复头部（历史写库用的是未拼头的 reply_text，不受影响）
                let final_text = prepend_reply_header(&reply_header, &final_text);

                // 仅在实际出站发送阶段（拉完远程文件之后）获取同聊天发送锁；
                // 附件素材上传移出发送锁，避免大文件上传长时间阻塞同聊后续回信推送。
                let chat_send_lock = router_for_drain.get_chat_send_lock(&acct_owned, &scope).await;
                let mut _chat_send_guard = Some(chat_send_lock.lock().await);

                // 优先用同一 stream 更新并 finish 收尾；失败（如超过 10 分钟流已自动结束）则回退 markdown 推送
                if had_reply {
                    if let Err(e) = store.archive_result(&journal_msg,&final_text,&out_attachments,resolved_marks.origins.clone()).await {
                        tracing::warn!(error=%e,"保存异步重发结果失败");
                    }
                }
                router_for_drain.stop_cards.lock().await.mark_completed(&card_id);
                let mut incomplete = remote_failed > 0;
                let mut text_failed = false;
                let mut first_round_delivered = false;
                match transport {
                    TransportKind::WsBot => {
                        let stream_result = match (&ws, &req_id) {
                            (Some(ws), Some(req_id)) if !ws.streaming_enabled() => {
                                // 非流式：最终回复用 aibot_respond_msg + markdown 一次性回复
                                Some(respond_markdown_final(ws, req_id, &final_text).await)
                            }
                            (Some(ws), Some(req_id)) => Some(
                                ws.respond_stream_retry(req_id, &stream_id, &final_text, true).await,
                            ),
                            _ => None,
                        };
                        // 回退要发的文本：流式彻底失败发完整内容；流式成功但溢出则只补溢出部分
                        let (head_sent, fallback): (bool, Option<String>) = match stream_result {
                            None => (false, Some(final_text.clone())),
                            Some(Err(())) => (false, Some(final_text.clone())),
                            Some(Ok(None)) => (true, None),
                            Some(Ok(Some(overflow))) => (true, Some(overflow)),
                        };
                        first_round_delivered = head_sent;
                        if let (Some(text), Some(ws)) = (fallback, &ws) {
                            let stats = send_markdown_chunks_fallthrough(
                                &MarkdownTransport::Ws(ws.clone()),
                                &scope,
                                &text,
                                max_bytes,
                                &acct_owned,
                            )
                            .await;
                            text_failed = stats.failed > 0;
                            incomplete |= text_failed;
                            if stats.sent > 0 {
                                first_round_delivered = true;
                            }
                        }
                        if first_round_delivered && !text_failed {
                            store.note_part(&delivery_keys,"body").await;
                        }
                        drop(_chat_send_guard.take());
                        // 回传 Bot 生成的图片/文件：先在锁外完成三阶段上传，再短持锁按序发出
                        if first_round_delivered {
                            if let Some(ws) = &ws {
                                for att in &out_attachments {
                                    match ws.upload_media(&att.local_path, att.kind).await {
                                        Ok(media_id) => {
                                            let _g = chat_send_lock.lock().await;
                                            if let Err(e) = ws.send_media(&scope, att.kind, &media_id).await {
                                                incomplete = true;
                                                tracing::warn!(account_id = %acct_owned, file = %att.file_name, error = %e, "异步回传文件失败");
                                                let _ = ws.send_markdown(&scope, &format!("（文件 `{}` 发送失败：{e}）", att.file_name)).await;
                                            } else {
                                                store.note_part(&delivery_keys,&attachment_part(att, &resolved_marks.origins)).await;
                                            }
                                        }
                                        Err(e) => {
                                            incomplete = true;
                                            tracing::warn!(account_id = %acct_owned, file = %att.file_name, error = %e, "异步上传素材失败");
                                            let _g = chat_send_lock.lock().await;
                                            let _ = ws.send_markdown(&scope, &format!("（文件 `{}` 上传失败：{e}）", att.file_name)).await;
                                        }
                                    }
                                }
                            }
                        }
                        // 追问快捷按钮卡：正文送达后发一张 button_interaction 卡并登记映射，点击即重新投递该问题。
                        if first_round_delivered && !followup_items.is_empty() {
                            if let Some(ws) = &ws {
                                let followup_task_id = format!("followup-{subject}");
                                if let Some(card) = build_followup_card(&followup_task_id, &followup_items) {
                                    let sent = ws.send_template_card(&scope, card.clone()).await;
                                    if sent.is_ok() {
                                        router_for_drain.followups.lock().await.register_batch(
                                            &followup_task_id,
                                            acct_owned.clone(),
                                            &followup_items,
                                            scope.clone(),
                                        );
                                    }
                                }
                            }
                        }
                    }
                    TransportKind::CallbackApp => {
                        if let Some(app) = &app {
                            let stats = send_markdown_chunks_fallthrough(
                                &MarkdownTransport::App(app.clone()),
                                &scope,
                                &final_text,
                                max_bytes,
                                &acct_owned,
                            )
                            .await;
                            text_failed = stats.failed > 0;
                            incomplete |= text_failed;
                            first_round_delivered = stats.sent > 0;
                            if first_round_delivered && !text_failed {
                            store.note_part(&delivery_keys,"body").await;
                        }
                        drop(_chat_send_guard.take());
                            if first_round_delivered {
                                for att in &out_attachments {
                                    match media.upload_to_wecom(att).await {
                                        Ok(media_id) => {
                                            let _g = chat_send_lock.lock().await;
                                            if let Err(e) = app.send_media(&scope, att.kind, &media_id).await {
                                                incomplete = true;
                                                tracing::warn!(
                                                    account_id = %acct_owned,
                                                    file = %att.file_name,
                                                    error = %e,
                                                    "回调模式异步回传文件失败"
                                                );
                                                let _ = app
                                                    .send_markdown(
                                                        &scope,
                                                        &format!("（文件 `{}` 发送失败：{e}）", att.file_name),
                                                    )
                                                    .await;
                                            } else {
                                                store.note_part(&delivery_keys,&attachment_part(att, &resolved_marks.origins)).await;
                                            }
                                        }
                                        Err(e) => {
                                            incomplete = true;
                                            tracing::warn!(
                                                account_id = %acct_owned,
                                                file = %att.file_name,
                                                error = %e,
                                                "回调模式异步上传素材失败"
                                            );
                                            let _g = chat_send_lock.lock().await;
                                            let _ = app
                                                .send_markdown(
                                                    &scope,
                                                    &format!("（文件 `{}` 上传失败：{e}）", att.file_name),
                                                )
                                                .await;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                drop(_chat_send_guard);

                // H2：仅在首轮确认送达后才登记「已送达」并推进游标；
                // 未送达不登记（保持可补发），由后台 inbox 监听器（mail）或直投接续轮询（direct）自动补发。
                if had_reply && first_round_delivered && !incomplete {
                    for mid in &tracked_reply_msg_ids {
                        if let Err(e) = store.mark_orca_message_delivered(mid.clone()).await {
                            tracing::warn!(account_id = %acct_owned, error = %e, "登记首轮已送达 Orca 消息失败");
                        }
                    }
                    if pending_is_direct {
                        for guard in &subject_guards {
                            if let Err(e) = store
                                .mark_orca_message_delivered(format!("direct:{}", guard.subject))
                                .await
                            {
                                tracing::warn!(account_id = %acct_owned, error = %e, "登记直投轮次已送达标记失败");
                            }
                        }
                    }
                    if max_round_seq > 0 {
                        for guard in &subject_guards {
                            if let Err(e) = store
                                .advance_reply_route_sequence(guard.subject.clone(), max_round_seq)
                                .await
                            {
                                tracing::warn!(account_id = %acct_owned, error = %e, "推进回信路由 last_sequence 失败");
                            }
                        }
                    }
                } else if had_reply {
                    tracing::warn!(
                        account_id = %acct_owned,
                        "首轮回复发送未成功，回信路由保持开放，待后台监听器/重启接续自动补发"
                    );
                }
                // 远程拉取的临时文件：无论发送成功与否都立即清理
                crate::media::cleanup_remote_temp_files(&remote_temps);
                let state = crate::session::TaskState::outcome(had_reply, first_round_delivered, incomplete);
                if let Err(e) = store.task_state(&journal_msg, state).await {
                    tracing::warn!(error=%e, "记录首轮投递状态失败");
                }
                let elapsed_ms = started.elapsed().as_millis() as u64;
                record_first_reply_metrics(global_metrics(), had_reply, first_round_delivered && !incomplete, execution_elapsed_ms);
                if had_reply && first_round_delivered && !incomplete {
                    tracing::info!(elapsed_ms, "异步轮次处理完成");
                } else {
                    // Missing authoritative reply leaves execution unknown, not
                    // proven failed. Recovery can establish completion later.
                    tracing::warn!(
                        elapsed_ms,
                        had_reply,
                        first_round_delivered,
                        "异步轮次未能完成送达"
                    );
                }
                // 直投模式的回信来自会话读取（agent read），不走邮件：确认送达后取消本轮回信路由，
                // 避免 Bot 混发邮件时被后台 inbox 监听器当作「后续回信」重复推送。
                // 本轮未取到/未送达回复时保留路由，交由直投接续轮询在重启或连接恢复后重新读取会话补发。
                if pending_is_direct && had_reply && first_round_delivered && !incomplete {
                    for guard in &subject_guards {
                        if let Err(e) = store.cancel_reply_route(guard.subject.clone()).await {
                            tracing::warn!(
                                account_id = %acct_owned,
                                error = %e,
                                "取消直投轮次的邮件回信路由失败"
                            );
                        }
                    }
                }
                drop(subject_guards);
                drop(permits.take());
                drop(session_guard);
                router_for_drain
                    .schedule_next_pending(&route_key_for_drain)
                    .await;
            }
            .instrument(reply_span));
        }

        Ok(())
    }

    /// Read only the persisted identity of a running direct task. No calls are sent to a
    /// resolved default bot or other session; rescope after the bounded read to handle races.
    pub(crate) async fn task_agent_progress(&self, account:&str, scope:Option<&crate::types::ChatScope>, id:i64) -> Result<crate::orca::AgentProgress> {
        use crate::orca::AgentProgress;
        let Some((session,subject)) = self.store.running_progress_target(account,scope,id).await? else {
            return Ok(AgentProgress::unavailable("unsupported"));
        };
        let Some(ctx) = self.account_context(account).await else {
            return Ok(AgentProgress::unavailable("unavailable"));
        };
        let read = tokio::time::timeout(Duration::from_secs(5),
            ctx.orca.read_agent_turn_on(&session,None,Some(&subject))).await;
        if self.store.running_progress_target(account,scope,id).await? != Some((session,subject)) {
            return Ok(AgentProgress::unavailable("changed"));
        }
        Ok(match read {
            Ok(Some(info)) => AgentProgress::from_turn(&info),
            _ => AgentProgress::unavailable("unavailable"),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_handle_command(
        &self,
        account_id: &str,
        ctx: &AccountContext,
        text: &str,
        scope: &crate::types::ChatScope,
        route_key: &str,
        session_key: &str,
        active_alias: &str,
        bot_id: &str,
        group_isolation: GroupIsolation,
    ) -> Result<Option<String>> {
        let trimmed = text.trim();
        if !trimmed.starts_with('/') {
            return Ok(None);
        }

        let mut parts = trimmed.split_whitespace();
        let cmd = parts.next().unwrap_or("");
        let arg = parts.next();

        let shared = scope.is_group() && group_isolation == GroupIsolation::SharedRoom;
        let admin = self.cfg.dispatch.shared_admins.get(account_id)
            .is_some_and(|users| users.iter().any(|user| user == scope.user_id()));
        if shared && !admin && (matches!(cmd, "/new" | "/reset" | "/clearqueue" | "/next")
            || (matches!(cmd,"/stop"|"/cancel") && arg.is_none()) || (cmd == "/use" && arg.is_some())) {
            return Ok(Some("共享会话的控制操作需要管理员权限。可用 /cancel 编号 取消自己的排队任务。".into()));
        }
        match cmd {
            "/tasks" => Ok(Some(self.store.tasks_page(account_id,scope,arg.and_then(|s| s.parse().ok()).unwrap_or(1)).await?)),
            "/steer" => Ok(Some("暂不支持直接向正在执行的轮次注入指令：目前 Orca --now 无法原子绑定指定任务，可能另开一轮。为防止错投或重复执行，本指令未投递。请用 /add 编号 内容 安排同会话后续轮次。".into())),
            "/progress" => {
                let id = arg.and_then(|s|s.trim_start_matches('#').parse().ok()).unwrap_or(0);
                let rows = self.store.task_rows(account_id,Some(scope),Some(id),1,None).await?;
                let Some(row) = rows.first() else { return Ok(Some("未找到本人任务；请使用 /progress 编号。".into())); };
                if row["status"] != "running" {
                    return Ok(Some(format!("任务 #{id} · {}\n当前未处于执行中，不查询 Agent 会话。",
                        row["status"].as_str().unwrap_or("unknown"))));
                }
                let progress = self.task_agent_progress(account_id,Some(scope),id).await?;
                let hint=if row["stop"].as_str()==Some(crate::session::LOCAL_STOP_REQUESTED) {
                    "已请求停止 Bridge 回传；Orca 可能仍在执行，请在 Orca 核对/停止。".to_string()
                } else if row["request"].as_str().is_some_and(|v|!v.is_empty())
                    && self.store.running_progress_target(account_id,Some(scope),id).await?.is_some() {
                    format!("- `/stop {id}` 停止回传\n\n{TASK_STOP_CAUTION}")
                } else {"尚未关联可精确核对的本机直投请求，停止执行请在 Orca 操作。".into()};
                Ok(Some(format!("任务 #{id}\n{}\n\n{hint}",progress.render_zh())))
            }

            "/detail" => {
                let id = arg.and_then(|s|s.trim_start_matches('#').parse().ok()).unwrap_or(0);
                let rows = self.store.task_rows(account_id,Some(scope),Some(id),1,None).await?;
                let Some(row) = rows.first() else { return Ok(Some("未找到本人任务。".into())); };
                let value = |k:&str| row[k].as_str().unwrap_or("—");
                Ok(Some(format!("任务 #{id} · {}\n目标 {} · {}\n执行 {} · 回传 {}\n停止反馈 {}\n{}",
                    value("status"),value("target"),value("backend"),value("execution"),value("delivery"),value("stop"),
                    if row["receipt"] == true {format!("重发结果 /resend {id}")} else {String::new()})))
            }
            "/queue" => Ok(Some(format!("本会话有 {} 条排队任务，最多 {} 条。发送 /tasks 查看个人任务。", self.pending_queue_len(route_key).await, MAX_PENDING_PER_SESSION))),
            "/clearqueue" => {
                let count = self.clear_pending_queue(route_key).await;
                Ok(Some(format!("已取消 {count} 条排队任务，正在执行的任务不受影响。")))
            }

            "/cancel" | "/next" if arg.is_some() => {
                if cmd == "/next" && shared && !admin {
                    return Ok(Some("共享群队列不支持调整顺序。".into()));
                }
                let id = arg.and_then(|s|s.trim_start_matches('#').parse().ok()).unwrap_or(0);
                if cmd == "/cancel" && self.store.cancel_waiter(id,account_id,scope).await? {
                    return Ok(Some(format!("已取消等待执行名额的任务 #{id}。")));
                }
                let Some(key) = self.store.queued_message_id(id,account_id,scope).await? else {
                    return Ok(Some("找不到你在本会话中的排队任务，请发送 /tasks 核对编号。".into()));
                };
                let mut queues = self.pending_queues.lock().await;
                let Some(q) = queues.get_mut(route_key) else {return Ok(Some("任务已离开队列。".into()))};
                let Some(pos) = q.iter().position(|v|v.msg.scope == *scope && v.msg.account_id == account_id && v.msg.msg_id == key) else {
                    return Ok(Some("任务已离开队列。".into()));
                };
                if cmd == "/next" {
                    q.make_contiguous()[..=pos].rotate_right(1);
                    return Ok(Some(format!("任务 #{id} 将在当前任务结束后优先执行。")));
                }
                self.store.task_state(&q[pos].msg,crate::session::TaskState::Cancelled).await?;
                q.remove(pos);
                if q.is_empty() {queues.remove(route_key);}
                Ok(Some(format!("已取消排队任务 #{id}。")))
            }
            "/next" => Ok(Some("请提供排队任务编号，例如 /next 12。".into())),
            "/stop" if arg.is_some() => {
                let Some(id)=arg.and_then(|s|s.trim_start_matches('#').parse::<i64>().ok()).filter(|id|*id>0) else {
                    return Ok(Some("请输入任务编号，例如 /stop 12 或 /stop #12。".into()));
                };
                if self.store.request_local_stop(account_id,scope,session_key,id).await? {
                    return Ok(Some(format!("任务 #{id} · 已请求停止 Bridge 回传；Orca 可能仍在执行，请在 Orca 核对/停止。原请求确认结束前不会提交后续任务。")));
                }
                if let Some(fence)=self.store.local_stop_recheck(account_id,scope,id).await? {
                    return Ok(Some(if self.verify_local_stop_fence(&fence,5).await {
                        format!("任务 #{id} 原 Orca 请求已确认结束；可用 /tasks 查看并 /resume 未提交任务。")
                    }else{format!("任务 #{id} 已记录停止回传，但尚无法确认原请求结束，请在 Orca 核对/停止，后续任务不会误投。")}));
                }
                Ok(Some("未找到本人当前可精确停止的执行中本机直投任务（可能已完成、正在提交/收尾或未关联原请求）。排队任务请用 /cancel 编号；其他任务请在 Orca 核对。".into()))
            }
            "/stop" | "/cancel" => {
                let active = self.store.active_task(account_id, session_key).await?;
                let target = if !bot_id.trim().is_empty() && bot_id != "default" && bot_id != "active" {
                    bot_id.to_string()
                } else {
                    ctx.prefs.read().await.default_terminal.clone()
                };
                if self.store.unresolved_stop_for_target(&target,session_key).await?.is_some() {
                    return Ok(Some("当前目标已有未确认结束的精确停止回传请求。为避免误中其他轮次，不发送会话级中断，请在 Orca 核对/停止。".into()));
                }
                self.bump_session_generation(session_key).await;
                self.invalidate_confirmations(session_key).await;
                self.cancel_followup_routes(session_key).await;
                self.stop_cards.lock().await.mark_completed_by_session(session_key);
                let action = if active.is_some() { "已请求停止" } else { "未找到运行记录，未发送远程中断" };
                self.spawn_orca_stop(account_id.to_string(),ctx.clone(),target,active,scope.clone()).await;
                let queued = self.pending_queue_len(route_key).await;
                let extra = if queued > 0 {
                    format!("，另有 {queued} 条排队消息将在当前任务结束后继续处理")
                } else {
                    String::new()
                };
                Ok(Some(format!(
                    "⏹ {action}（兼容的当前会话级尽力中断，并非任务编号绑定），尚未确认 Orca 已停止（会话上下文已保留{extra}）。"
                )))
            }
            "/new" | "/reset" => {
                self.cancel_followup_routes(session_key).await;
                let s = self
                    .store
                    .reset_session(session_key.to_string(), active_alias.to_string(), bot_id.to_string())
                    .await?;
                self.bump_session_generation(session_key).await;
                let _ = self.clear_pending_queue(route_key).await;
                self.invalidate_confirmations(session_key).await;
                self.stop_cards.lock().await.mark_completed_by_session(session_key);
                Ok(Some(format!(
                    "已重置当前会话上下文。\n- 账号: `{account_id}`\n- Bot: `{active_alias}` ({bot_id})\n- 新会话 ID: `{}`",
                    s.orca_session_id
                )))
            }
            "/use" => {
                let Some(alias) = arg else {
                    let available: Vec<&String> = self.cfg.session.bots.keys().collect();
                    return Ok(Some(format!(
                        "用法：`/use <term_handle | bot:名称 | 别名>`\n当前配置别名：{available:?}\n发送 `/terminals` 查看终端窗格，或发送 `/bots` 查看已创建的 Orca Bots。"
                    )));
                };
                let target_id = self.cfg.resolve_bot_id(alias);
                self.store
                    .set_route_bot(route_key.to_string(), alias.to_string())
                    .await?;
                // 记录绑定目标对应的 Orca Bot 稳定 UUID，便于 Bot 改名后自动同步
                {
                    let target_id = target_id.clone();
                    let alias_owned = alias.to_string();
                    let rk = route_key.to_string();
                    let store = self.store.clone();
                    let cli = ctx.orca.cli_bin();
                    tokio::spawn(async move {
                        let t = if target_id.starts_with("bot:") || target_id.starts_with("chat:") {
                            target_id
                        } else {
                            alias_owned
                        };
                        if crate::bot_sync::is_bot_target(&t) {
                            let live = crate::bot_sync::live_bots_cached(&cli).await;
                            if let Some(id) = crate::bot_sync::bot_id_for_name(&t, &live) {
                                let _ = store.set_route_bot_id(rk, id).await;
                            }
                        }
                    });
                }
                let new_key = SessionStore::build_session_key_for_account(
                    &ctx.session_key_id,
                    scope,
                    group_isolation,
                    alias,
                );
                let _ = self
                    .store
                    .switch_bot(new_key, alias.to_string(), target_id.clone())
                    .await;
                // 与 /new、/reset 一致：递增切换前目标会话（session_key 含旧别名）的代际，
                // 使旧目标尚未返回的异步回复作废，并让等待中的后台任务尽快释放 route_key 会话锁。
                self.bump_session_generation(session_key).await;
                self.invalidate_confirmations(session_key).await;
                self.cancel_followup_routes(session_key).await;
                let extra = if target_id.starts_with("bot:") || target_id.starts_with("chat:") {
                    "\n提示：已自动按 Orca 编排（`orchestration`）通道路由；支持 `--wait` 或 `inbox` 时会自动把回复拉回企微。发送 `/chats` 可查看 Orca 群聊房间。"
                } else {
                    ""
                };
                Ok(Some(format!("已切换账号 `{account_id}` 的当前目标至 `{alias}` (`{target_id}`)。{extra}")))
            }
            "/dirs" => {
                let rt = ctx.prefs.read().await.clone();
                let prefs = ctx.orca.runtime_prefs_snapshot();
                let target = crate::orca::resolve_orchestration_target(bot_id,&rt.default_terminal,"");
                let mut report = crate::detect::OrcaDetection::default();
                // Read only Orca target metadata, never issue an Agent instruction or
                // probe a filesystem from a WeCom conversation.
                if target.starts_with("bot:") || target.starts_with("chat:") {
                    if let Ok(Ok(raw)) = tokio::time::timeout(Duration::from_secs(4),ctx.orca.list_bots_raw()).await {
                        report.bots = crate::detect::parse_bot_list(&raw);
                    }
                } else if rt.backend == crate::config::OrcaBackend::CliTerminal {
                    if let Ok(Ok(raw)) = tokio::time::timeout(Duration::from_secs(4),ctx.orca.list_worktrees_raw()).await {
                        report.terminals = crate::detect::parse_worktree_terminals(&raw);
                    }
                }
                let mut route = crate::directory_center::route_view(&target,rt.backend,&report);
                if !scope.is_group() {
                    let _=tokio::time::timeout(Duration::from_secs(6),ctx.orca.discover_directory_workspace(&mut route)).await;
                }
                let local = route.location=="local";
                let auto = local && prefs.bridge_directives && rt.backend==crate::config::OrcaBackend::CliOrchestration
                    && prefs.reply_transport==crate::config::ReplyTransport::Direct
                    && (target.starts_with("bot:") || target.starts_with("chat:"))
                    && crate::output_scope::configured_output_root(&prefs.output_dir).is_some();
                let scoped = if auto && !scope.is_group() {
                    self.store.attachment_session(session_key).await?.and_then(|id|
                        crate::output_scope::ScopedOutputRoot::for_session(&prefs.output_dir,&id,false))
                } else { None };
                let local_count = self.cfg.dispatch.account_dirs.get(account_id)
                    .unwrap_or(&self.cfg.media.outgoing_allowed_dirs).len();
                let remote_count = route.host.as_ref().map(|h|self.cfg.dispatch.host_dirs.get(h)
                    .unwrap_or(&self.cfg.media.remote_outgoing_allowed_dirs).len()).unwrap_or(0);
                Ok(Some(crate::directory_center::conversation_dirs(scope.is_group(),route.host.as_deref().filter(|_|route.location=="remote"),
                    local,route.working_dir.as_deref(),scoped.as_ref().map(|s|s.path()),
                    local_count,remote_count,self.cfg.media.max_file_upload_bytes,auto)))
            }
            "/status" => {
                let s = self
                    .store
                    .get_or_create_session(
                        session_key.to_string(),
                        active_alias.to_string(),
                        bot_id.to_string(),
                    )
                    .await?;
                let count = self.store.message_count(session_key.to_string()).await?;
                let rt = ctx.prefs.read().await.clone();
                let rt_target = if rt.default_terminal.trim().is_empty() {
                    "(自动探测)".to_string()
                } else {
                    rt.default_terminal.clone()
                };
                let mailbox = ctx.orca.current_sender_handle().await;
                let mailbox_str = if mailbox.trim().is_empty() {
                    format!("(待创建: {})", ctx.orca.mailbox_title())
                } else {
                    mailbox
                };
                Ok(Some(format!(
                    "当前会话状态：\n- 企微账号: `{account_id}`\n- Session Key: `{}`\n- Orca Session: `{}`\n- Bot: `{}` (`{}`)\n- 账号运行时后端: `{:?}` (默认目标 `{}`)\n- 编排邮箱句柄: `{}`\n- 已完成轮次: {}\n- 窗口消息数: {} / {}\n- 已有摘要: {}",
                    s.session_key,
                    s.orca_session_id,
                    s.bot_alias,
                    s.bot_id,
                    rt.backend,
                    rt_target,
                    mailbox_str,
                    s.turn_count,
                    count,
                    self.cfg.session.window_messages,
                    if s.summary.is_some() { "是" } else { "否" }
                )))
            }
            "/terminals" | "/list" => match ctx.orca.list_worktrees_raw().await {
                Ok(raw) => {
                    let items = crate::detect::parse_worktree_terminals(&raw);
                    if !items.is_empty() {
                        let lines = items
                            .iter()
                            .map(|t| {
                                let st = t
                                    .status
                                    .as_deref()
                                    .map(|s| format!(" [{s}]"))
                                    .unwrap_or_default();
                                format!("- {}{st}\n  发送 `/use {}` 切换", t.label, t.handle)
                            })
                            .collect::<Vec<_>>()
                            .join("\n");
                        Ok(Some(format!(
                            "本机 Orca 桌面端可用终端：\n{lines}\n\n提示：如需切换到已创建的 Orca Bot，请发送 `/bots`。"
                        )))
                    } else {
                        let preview: String = raw.chars().take(1200).collect();
                        Ok(Some(format!(
                            "本机 Orca 桌面端运行中会话（可使用 `/use <terminal_handle>` 切换，或发送 `/bots` 查看 Bot）：\n```json\n{preview}\n```"
                        )))
                    }
                }
                Err(e) => Ok(Some(format!(
                    "读取 Orca 终端列表失败：{e}\n请确认 Orca 桌面端已打开且 `orca` 命令在 PATH 中。"
                ))),
            },
            "/bots" => match ctx.orca.list_bots_raw().await {
                Ok(raw) => {
                    let bots = crate::detect::parse_bot_list(&raw);
                    if !bots.is_empty() {
                        let lines = bots
                            .iter()
                            .map(|b| {
                                let st = b
                                    .status
                                    .as_deref()
                                    .map(|s| format!(" [{s}]"))
                                    .unwrap_or_default();
                                let desc = b
                                    .purpose
                                    .as_deref()
                                    .map(|p| format!(" — {p}"))
                                    .unwrap_or_default();
                                format!("- {}{st}{desc}\n  发送 `/use {}` 切换", b.label, b.target)
                            })
                            .collect::<Vec<_>>()
                            .join("\n");
                        Ok(Some(format!(
                            "已探测到的 Orca Bots（含远程 SSH 主机，通过 `orchestration` 投递）：\n{lines}"
                        )))
                    } else {
                        let preview: String = raw.chars().take(1200).collect();
                        if preview.trim().is_empty() || preview.trim() == "[]" {
                            Ok(Some("未检测到已创建的 Orca Bot。请先在 Orca 桌面端 Bots 栏创建。".to_string()))
                        } else {
                            Ok(Some(format!(
                                "已调用 `orca bot list --json`，但未识别出标准 Bot 条目：\n```json\n{preview}\n```\n可使用 `/use bot:<名称>` 手动切换。"
                            )))
                        }
                    }
                }
                Err(e) => Ok(Some(format!(
                    "读取 Orca Bot 列表失败：{e}\n请确认当前 Orca CLI 支持 `orca bot list --json`（Linux 上可能是 `orca-ide`）。"
                ))),
            },
            "/chats" => {
                let raw = ctx.orca.list_bots_raw().await;
                let bots = raw
                    .as_deref()
                    .map(crate::detect::parse_bot_list)
                    .unwrap_or_default();
                let mut chats = Vec::new();
                for b in bots.iter().take(32) {
                    if let Ok(out) = ctx
                        .orca
                        .list_bot_chats_on_raw(&b.name, b.server.as_deref())
                        .await
                    {
                        chats.extend(crate::detect::parse_bot_chats_on(
                            &out,
                            &b.name,
                            b.server.as_deref(),
                        ));
                    }
                }
                if chats.is_empty() {
                    Ok(Some("未检测到 Orca 群聊房间或其他会话。请先在 Orca 桌面端创建群聊并把 Bot 加入其中。".to_string()))
                } else {
                    let lines = chats
                        .iter()
                        .map(|c| format!("- {}\n  发送 `/use {}` 切换", c.label, c.target))
                        .collect::<Vec<_>>()
                        .join("\n");
                    Ok(Some(format!("本机 Orca 群聊房间 / 会话：\n{lines}")))
                }
            }
            "/help" => Ok(Some(
                "支持指令：\n- `/tasks 页码` 查看个人任务，`/detail 编号` 查看详情，`/progress 编号` 查看已确认的直投 Agent 实时进度\n- `/add 编号 内容` 安排同会话后续轮次（不会中途注入），`/retry 编号` 重试未执行任务\n- `/resend 编号` 重发结果，`/resume 编号` 按当前配置恢复未提交任务\n- `/queue` 查看排队数，`/next 编号` 提前，`/cancel 编号` 取消，`/clearqueue` 清空个人队列\n- `/stop 编号`：仅停止本人精确任务的 Bridge 回传，Orca 可能仍在执行；请在 Orca 核对/停止。排队任务用 `/cancel 编号`。兼容的无编号 `/stop` 或 `/cancel` 为当前会话级尽力中断，不保证实际停止\n- `/new` 或 `/reset`：清空上下文并开启新会话\n- `/use <handle|bot:名称[@主机]|chat:bot[@主机]/会话id|别名>`：切换当前绑定的 Orca 终端、Bot 或群聊房间（远程 SSH 主机写 `@主机`）\n- `/terminals`：查看本机 Orca 桌面端活跃终端与工作区\n- `/bots`：查看已创建的 Orca Bots（含远程主机，支持 `/use bot:<名称>[@<主机>]`）\n- `/chats`：查看 Orca 群聊房间与其它会话（支持 `/use chat:<bot>[@<主机>]/<会话id>`）\n- `/dirs`：查看当前会话执行位置、专属产物目录与回传限制\n- `/status`：查看当前账号、会话、邮箱句柄与窗口状态\n- 支持直接发送文字、图片与文件。"
                    .to_string(),
            )),
            _ => Ok(None),
        }
    }

    async fn compact_if_needed(
        &self,
        ctx: &AccountContext,
        session_key: &str,
        bot_id: &str,
        orca_session_id: &str,
        existing_summary: Option<&str>,
    ) -> Result<Option<String>> {
        let total = self.store.message_count(session_key.to_string()).await?;
        if total < self.cfg.session.summarize_threshold {
            return Ok(None);
        }
        let overflow_count = total.saturating_sub(self.cfg.session.window_messages);
        if overflow_count == 0 {
            return Ok(None);
        }
        let oldest = self
            .store
            .oldest_messages(session_key.to_string(), overflow_count)
            .await?;
        let Some((max_id, _)) = oldest.last() else {
            return Ok(None);
        };
        let entries: Vec<_> = oldest.iter().map(|(_, e)| e.clone()).collect();
        match ctx
            .orca
            .summarize_history(bot_id, orca_session_id, existing_summary, &entries)
            .await
        {
            Ok(new_summary) => {
                self.store
                    .apply_summary(session_key.to_string(), new_summary.clone(), *max_id)
                    .await?;
                tracing::info!(session_key, overflow_count, "已完成对话上下文摘要压缩");
                Ok(Some(new_summary))
            }
            Err(e) => {
                tracing::warn!(error = %e, "摘要压缩失败，本轮继续使用滑动窗口");
                Ok(None)
            }
        }
    }

    async fn send_progress_ack(
        &self,
        ctx: &AccountContext,
        msg: &IncomingMessage,
        stream_id: &str,
        text: &str,
    ) {
        match msg.transport {
            TransportKind::WsBot => {
                if let (Some(ws), Some(req_id)) = (&ctx.ws_sender, &msg.req_id) {
                    if ws.streaming_enabled() {
                        let hinted = with_stop_progress_hint(text);
                        let _ = ws.respond_stream(req_id, stream_id, &hinted, false).await;
                    }
                }
            }
            TransportKind::CallbackApp => {
                if let Some(app) = &ctx.app_client {
                    send_markdown_chunks_fallthrough(
                        &MarkdownTransport::App(app.clone()),
                        &msg.scope,
                        text,
                        self.effective_chunk_bytes().min(APP_MARKDOWN_MAX_BYTES),
                        &msg.account_id,
                    )
                    .await;
                }
            }
        }
    }

    async fn send_text_reply(
        &self,
        ctx: &AccountContext,
        msg: &IncomingMessage,
        text: &str,
    ) -> Result<()> {
        match msg.transport {
            TransportKind::WsBot => {
                if let Some(ws) = &ctx.ws_sender {
                    // 长连接优先全程流式（同一 stream 一次收尾）；超长溢出部分用 markdown 主动推送补齐
                    if let Some(req_id) = &msg.req_id {
                        let stream_id = format!("cmd-{}", Uuid::new_v4());
                        let fallback = if !ws.streaming_enabled() {
                            respond_markdown_final(ws, req_id, text).await
                        } else {
                            ws.respond_stream_retry(req_id, &stream_id, text, true).await
                        };
                        let fallback = match fallback {
                            Err(()) => Some(text.to_string()),
                            Ok(Some(overflow)) => Some(overflow),
                            Ok(None) => None,
                        };
                        if let Some(rest) = fallback {
                            send_markdown_chunks_fallthrough(
                                &MarkdownTransport::Ws(ws.clone()),
                                &msg.scope,
                                &rest,
                                self.effective_chunk_bytes(),
                                &msg.account_id,
                            )
                            .await;
                        }
                    } else {
                        send_markdown_chunks_fallthrough(
                            &MarkdownTransport::Ws(ws.clone()),
                            &msg.scope,
                            text,
                            self.effective_chunk_bytes(),
                            &msg.account_id,
                        )
                        .await;
                    }
                }
            }
            TransportKind::CallbackApp => {
                if let Some(app) = &ctx.app_client {
                    send_markdown_chunks_fallthrough(
                        &MarkdownTransport::App(app.clone()),
                        &msg.scope,
                        text,
                        self.effective_chunk_bytes(),
                        &msg.account_id,
                    )
                    .await;
                }
            }
        }
        Ok(())
    }

    async fn deliver_outgoing(
        &self,
        ctx: &AccountContext,
        msg: &IncomingMessage,
        stream_id: &str,
        sent_ack: bool,
        out: &OutgoingMessage,
        keep_stream_open: bool,
    ) -> Result<()> {
        self.deliver_outgoing_with_controls(ctx,msg,stream_id,sent_ack,out,keep_stream_open,false).await
    }

    async fn deliver_outgoing_with_controls(
        &self,
        ctx: &AccountContext,
        msg: &IncomingMessage,
        stream_id: &str,
        sent_ack: bool,
        out: &OutgoingMessage,
        keep_stream_open: bool,
        task_bound_ack: bool,
    ) -> Result<()> {
        // 同步最终回复（非占位帧）同样获取同聊天出站发送锁，防止与后台后续回信交错
        let _chat_send_guard = if !keep_stream_open {
            let lock = self.get_chat_send_lock(&msg.account_id, &msg.scope).await;
            Some(lock.lock_owned().await)
        } else {
            None
        };
        let mut incomplete = false;
        match msg.transport {
            TransportKind::WsBot => {
                if let Some(ws) = &ctx.ws_sender {
                    if let Some(req_id) = &msg.req_id {
                        if out.text.is_empty() {
                            if sent_ack && ws.streaming_enabled() {
                                let _ = ws.respond_stream_retry(req_id, stream_id, "（已完成，无文本输出）", true).await;
                            }
                        } else if keep_stream_open {
                            // 异步 pending：先开流占位，finish=false 保持可更新；真实回复随后用同一 stream 收尾。
                            // 非流式也发送一次独立文本回执（包含任务编号与安全停止提示），
                            // 最终回复仍走正常发送链路，不发送不可自动撤回的停止卡片。
                            if ws.streaming_enabled() {
                                let hinted = with_stop_progress_hint(&out.text);
                                let _ = ws.respond_stream_retry(req_id, stream_id, &hinted, false).await;
                            } else if task_bound_ack {
                                let _ = ws.send_markdown(&msg.scope, &with_stop_progress_hint(&out.text)).await;
                            } else if let Some(notice) = crate::orca::receipt_notice_line(&out.text) {
                                let _ = ws.send_markdown(&msg.scope, &notice).await;
                            }
                        } else if !ws.streaming_enabled() {
                            // 非流式一次性回复：aibot_respond_msg + markdown；失败或超长部分回退主动推送
                            let rest = match respond_markdown_final(ws, req_id, &out.text).await {
                                Err(()) => Some(out.text.clone()),
                                Ok(overflow) => overflow,
                            };
                            if let Some(rest) = rest {
                                incomplete |= send_markdown_chunks_fallthrough(
                                    &MarkdownTransport::Ws(ws.clone()),
                                    &msg.scope,
                                    &rest,
                                    self.effective_chunk_bytes(),
                                    &msg.account_id,
                                )
                                .await.failed > 0;
                            }
                        } else {
                            // 一次性回复：全量内容 + finish=true 结束流；超长溢出用 markdown 补齐
                            let fallback = match ws.respond_stream_retry(req_id, stream_id, &out.text, true).await {
                                Err(()) => Some(out.text.clone()),
                                Ok(Some(overflow)) => Some(overflow),
                                Ok(None) => None,
                            };
                            if let Some(rest) = fallback {
                                incomplete |= send_markdown_chunks_fallthrough(
                                    &MarkdownTransport::Ws(ws.clone()),
                                    &msg.scope,
                                    &rest,
                                    self.effective_chunk_bytes(),
                                    &msg.account_id,
                                )
                                .await.failed > 0;
                            }
                        }
                    } else {
                        incomplete |= send_markdown_chunks_fallthrough(
                            &MarkdownTransport::Ws(ws.clone()),
                            &msg.scope,
                            &out.text,
                            self.effective_chunk_bytes(),
                            &msg.account_id,
                        )
                        .await.failed > 0;
                    }

                    // 长连接模式优先走长连接三阶段上传 + aibot_send_msg 直接回传图片/文件；
                    // 未配置自建应用时兜底用长连接上传，真正失败才降级为文字提示（不丢信息）。
                    if !out.attachments.is_empty() {
                        // 上传前先给一条进度提示（独立 markdown，不占用已结束的流式气泡）
                        if out.attachments.len() > 1 {
                            let _ = ws
                                .send_markdown(
                                    &msg.scope,
                                    &format!("正在上传并发送 {} 个文件…", out.attachments.len()),
                                )
                                .await;
                        }
                        for att in &out.attachments {
                            let sent = if let Some(app) = &ctx.app_client {
                                // 有自建应用：走 upload_to_wecom + send_media（成熟通道）
                                match ctx.media.upload_to_wecom(att).await {
                                    Ok(media_id) => {
                                        app.send_media(&msg.scope, att.kind, &media_id).await.is_ok()
                                    }
                                    Err(e) => {
                                        tracing::warn!(file = %att.file_name, error = %e, "自建应用上传失败，尝试长连接通道");
                                        false
                                    }
                                }
                            } else {
                                false
                            };
                            if !sent {
                                // 长连接通道：三阶段上传 + 主动推送
                                match ws.upload_media(&att.local_path, att.kind).await {
                                    Ok(media_id) => {
                                        if let Err(e) = ws.send_media(&msg.scope, att.kind, &media_id).await {
                                            incomplete = true;
                                            tracing::warn!(file = %att.file_name, error = %e, "长连接回传文件失败");
                                            let _ = ws
                                                .send_markdown(
                                                    &msg.scope,
                                                    &format!(
                                                        "已生成文件 `{}`，但发送失败：{e}",
                                                        att.file_name
                                                    ),
                                                )
                                                .await;
                                        }
                                    }
                                    Err(e) => {
                                        incomplete = true;
                                        tracing::warn!(file = %att.file_name, error = %e, "长连接上传素材失败");
                                        let _ = ws
                                            .send_markdown(
                                                &msg.scope,
                                                &format!(
                                                    "已生成文件 `{}`，但上传企微失败：{e}",
                                                    att.file_name
                                                ),
                                            )
                                            .await;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            TransportKind::CallbackApp => {
                if let Some(app) = &ctx.app_client {
                    incomplete |= send_markdown_chunks_fallthrough(
                        &MarkdownTransport::App(app.clone()),
                        &msg.scope,
                        &out.text,
                        self.effective_chunk_bytes(),
                        &msg.account_id,
                    )
                    .await.failed > 0;
                    for att in &out.attachments {
                        match ctx.media.upload_to_wecom(att).await {
                            Ok(media_id) => {
                                if let Err(e) = app.send_media(&msg.scope, att.kind, &media_id).await {
                                    incomplete = true;
                                    tracing::warn!(
                                        account_id = %msg.account_id,
                                        file = %att.file_name,
                                        error = %e,
                                        "回调模式同步回传文件失败"
                                    );
                                    let _ = app
                                        .send_markdown(
                                            &msg.scope,
                                            &format!("（文件 `{}` 发送失败：{e}）", att.file_name),
                                        )
                                        .await;
                                }
                            }
                            Err(e) => {
                                incomplete = true;
                                tracing::warn!(
                                    account_id = %msg.account_id,
                                    file = %att.file_name,
                                    error = %e,
                                    "回调模式同步上传素材失败"
                                );
                                let _ = app
                                    .send_markdown(
                                        &msg.scope,
                                        &format!("（文件 `{}` 上传失败：{e}）", att.file_name),
                                    )
                                    .await;
                            }
                        }
                    }
                }
            }
        }
        if !keep_stream_open && (incomplete || (msg.transport == TransportKind::WsBot && ctx.ws_sender.is_none()) || (msg.transport == TransportKind::CallbackApp && ctx.app_client.is_none())) {
            return Err(BridgeError::Internal("部分结果未送达，可用 /resend 编号 重发".into()));
        }
        Ok(())
    }

    /// 当前配置生效的 markdown 分片大小（session.max_chunk_bytes，限制在安全上限内）
    fn effective_chunk_bytes(&self) -> usize {
        effective_chunk_bytes(self.cfg.session.max_chunk_bytes)
    }

    async fn get_session_lock(&self, route_key: &str) -> Arc<Mutex<()>> {
        let mut guard = self.session_locks.lock().await;
        if guard.len() > 256 {
            guard.retain(|_, v| Arc::strong_count(v) > 1);
        }
        guard
            .entry(route_key.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    pub(crate) fn chat_send_lock_key(account_id: &str, scope: &crate::types::ChatScope) -> String {
        match scope {
            crate::types::ChatScope::Direct { user_id } => format!("{account_id}:direct:{user_id}"),
            crate::types::ChatScope::Group { chat_id, .. } => format!("{account_id}:group:{chat_id}"),
        }
    }

    async fn get_chat_send_lock(
        &self,
        account_id: &str,
        scope: &crate::types::ChatScope,
    ) -> Arc<Mutex<()>> {
        let key = Self::chat_send_lock_key(account_id, scope);
        let mut guard = self.chat_send_locks.lock().await;
        if guard.len() > 256 {
            guard.retain(|_, v| Arc::strong_count(v) > 1);
        }
        guard
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    async fn current_bot_alias(&self, route_key: &str) -> String {
        match self.store.get_route_bot(route_key.to_string()).await {
            Ok(Some(alias)) => alias,
            Ok(None) => self.cfg.session.default_bot.clone(),
            Err(e) => {
                tracing::warn!(error = %e, "读取路由偏好失败，回退默认 Bot");
                self.cfg.session.default_bot.clone()
            }
        }
    }
}

/// 非流式最终回复：通过 aibot_respond_msg（msgtype=markdown）透传 req_id 一次性回复。
/// 返回语义与 WsBotSender::respond_stream_retry 一致：
/// - Ok(None)：已完整回复；
/// - Ok(Some(overflow))：上限内部分已回复，超出部分需主动推送补齐；
/// - Err(())：回复失败，调用方应将完整内容回退主动推送。
async fn respond_markdown_final(
    ws: &WsBotSender,
    req_id: &str,
    content: &str,
) -> std::result::Result<Option<String>, ()> {
    let (head, overflow) = split_markdown_overflow(content, crate::wecom::ws_bot::MARKDOWN_MAX_BYTES);
    match ws.respond_markdown(req_id, &head).await {
        Ok(()) => Ok(overflow),
        Err(e) => {
            tracing::warn!(error = %e, "非流式 markdown 回复失败，回退主动推送");
            Err(())
        }
    }
}

/// 按字节上限拆分（UTF-8 安全边界），返回 (上限内前缀, 超出部分)
fn split_markdown_overflow(content: &str, max_bytes: usize) -> (String, Option<String>) {
    // Markdown 感知首片切分：不再按裸 UTF-8 字节硬切破坏代码块/表格
    crate::chunker::split_markdown_head(content, max_bytes)
}

fn is_mention_trim_char(c: char) -> bool {
    c.is_whitespace() || matches!(c, '\u{00a0}' | '\u{200b}' | '\u{feff}')
}

fn is_mention_delimiter(c: char) -> bool {
    is_mention_trim_char(c) || matches!(c, ':' | '：')
}

fn match_mention_tail<'a>(raw: &'a str, bot_name: &str) -> Option<&'a str> {
    let s = raw.trim_matches(is_mention_trim_char);
    if bot_name.is_empty() {
        return None;
    }
    let tag = format!("@{bot_name}");
    if s.len() >= tag.len() && s.is_char_boundary(tag.len()) {
        let (head, tail) = s.split_at(tag.len());
        if head.eq_ignore_ascii_case(&tag) {
            match tail.chars().next() {
                None => return Some(""),
                Some(next_ch) if is_mention_delimiter(next_ch) => {
                    let after = tail
                        .trim_start_matches(|c: char| matches!(c, ':' | '：'))
                        .trim_matches(is_mention_trim_char);
                    return Some(after);
                }
                Some(_) => return None,
            }
        }
    }
    None
}

/// 判断群聊文本是否以 `@BotName` 开头且后面紧跟边界分隔符（防止 `@DevBotExtra` 误命中 `@DevBot`）
pub fn has_mention_prefix(raw: &str, bot_name: &str) -> bool {
    match_mention_tail(raw, bot_name).is_some()
}

/// 剔除群聊消息开头的 `@BotName` 前缀（兼容前导 NBSP/ZWSP、冒号与大小写差异，并校验词边界）
pub fn strip_mention(raw: &str, bot_name: &str) -> String {
    if let Some(tail) = match_mention_tail(raw, bot_name) {
        return tail.to_string();
    }
    raw.trim_matches(is_mention_trim_char).to_string()
}

/// 回复头部任务摘要最多保留的字符数，超长截断并追加 `…`。
const REPLY_HEADER_TASK_MAX_CHARS: usize = 60;

/// Sender label is presentation only. A stable opaque ID is not a human
/// name: mask long identifiers but keep readable short IDs intact.
pub fn sender_display_name(sender_name: Option<&str>, user_id: &str) -> Option<String> {
    let uid=user_id.trim();
    let label=sender_name.filter(|name|name.trim()!=uid)
        .and_then(crate::types::sanitize_sender_name);
    if label.is_some() { return label; }
    if uid.is_empty() || uid.eq_ignore_ascii_case("unknown") { return None; }
    if uid.chars().count()<=20 {
        return crate::types::sanitize_sender_name(uid);
    }
    let start: String=uid.chars().take(6).collect();
    let end: String=uid.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
    crate::types::sanitize_sender_name(&format!("企微用户 {start}…{end}"))
}

/// 回复头部（对齐飞书会话样式）：`> 发信人：任务内容`。
/// 名字缺失时用 userid 摘要；任务文本清洗后为空（如纯图片/文件消息）时不加头。
pub fn render_reply_header(sender_name: Option<&str>, task_text: &str) -> Option<String> {
    // 压成单行：所有空白（含换行）折叠为单个空格
    let task = task_text.split_whitespace().collect::<Vec<_>>().join(" ");
    if task.is_empty() {
        return None;
    }
    let task = if task.chars().count() > REPLY_HEADER_TASK_MAX_CHARS {
        let mut out: String = task.chars().take(REPLY_HEADER_TASK_MAX_CHARS).collect();
        out.push('…');
        out
    } else {
        task
    };
    Some(match sender_name.and_then(crate::types::sanitize_sender_name) {
        Some(name) => format!("> {name}：{task}"),
        None => format!("> {task}"),
    })
}

/// 在面向用户展示的文本前拼上回复头部（若有）。头部只拼在发送侧，历史与 Orca 上下文不受影响。
pub fn prepend_reply_header(header: &Option<String>, text: &str) -> String {
    match header {
        Some(h) => format!("{h}\n\n{text}"),
        None => text.to_string(),
    }
}

fn build_history_user_content(text: &str, attachments: &[SavedAttachment]) -> String {
    if attachments.is_empty() {
        return text.to_string();
    }
    let tags: Vec<String> = attachments
        .iter()
        .map(|a| format!("[{}: {} -> {}]", a.kind.label_zh(), a.file_name, a.local_path.display()))
        .collect();
    if text.is_empty() {
        tags.join(" ")
    } else {
        format!("{text}\n{}", tags.join("\n"))
    }
}

/// markdown 主动推送通道（WS 主动推送 / 自建应用），供分片兜底复用同一套「失败不中止」逻辑。
#[derive(Clone)]
enum FollowupTransport {
    Ws(WsBotSender),
    App(WeComAppClient),
}

impl FollowupTransport {
    async fn send_markdown(&self, scope: &crate::types::ChatScope, content: &str) -> Result<()> {
        match self {
            FollowupTransport::Ws(ws) => ws.send_markdown(scope, content).await,
            FollowupTransport::App(app) => app.send_markdown(scope, content).await,
        }
    }

    async fn can_retry(&self) -> bool {
        match self {
            FollowupTransport::Ws(ws) => ws.is_connected().await,
            FollowupTransport::App(_) => true,
        }
    }

    fn chunk_bytes(&self, configured: usize) -> usize {
        match self {
            FollowupTransport::Ws(_) => configured,
            FollowupTransport::App(_) => configured.min(APP_MARKDOWN_MAX_BYTES),
        }
    }
}

pub enum MarkdownTransport {
    Ws(WsBotSender),
    App(WeComAppClient),
}

impl MarkdownTransport {
    async fn send_markdown(&self, scope: &crate::types::ChatScope, content: &str) -> Result<()> {
        match self {
            MarkdownTransport::Ws(ws) => ws.send_markdown(scope, content).await,
            MarkdownTransport::App(app) => app.send_markdown(scope, content).await,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ChunkSendStats {
    sent: usize,
    #[allow(dead_code)]
    failed: usize,
    #[allow(dead_code)]
    total: usize,
}

/// markdown 主动推送：按 `max_bytes` 分片，单片失败退避重试一次后**继续发送剩余片**（不中止），
/// 保证完整回复不因单片失败而丢失；若部分分片失败则向用户发出明确提示，并返回发送统计供上层决定是否回滚去重。
async fn send_markdown_chunks_fallthrough(
    sender: &MarkdownTransport,
    scope: &crate::types::ChatScope,
    text: &str,
    max_bytes: usize,
    account_id: &str,
) -> ChunkSendStats {
    if text.trim().is_empty() {
        return ChunkSendStats::default();
    }
    // 回调/自建应用模式：分片上限钳制在 2048 字节以内，避免超过企微应用消息上限被截断
    let max_bytes = if matches!(sender, MarkdownTransport::App(_)) {
        max_bytes.min(APP_MARKDOWN_MAX_BYTES)
    } else {
        max_bytes
    };
    let chunks = split_markdown_utf8(text, max_bytes);
    let total = chunks.len();
    let mut sent = 0usize;
    let mut failed = 0usize;
    for (idx, chunk) in chunks.iter().enumerate() {
        if sender.send_markdown(scope, chunk).await.is_ok() {
            sent += 1;
            continue;
        }
        // 退避重试一次
        tokio::time::sleep(Duration::from_secs(2)).await;
        if sender.send_markdown(scope, chunk).await.is_ok() {
            sent += 1;
        } else {
            failed += 1;
            tracing::warn!(
                account_id,
                chunk_idx = idx,
                chunk_total = total,
                "markdown 分片发送失败（重试一次仍失败），继续发送后续分片"
            );
        }
    }
    if failed > 0 {
        tracing::warn!(account_id, failed, total, "本轮回复有 {failed}/{total} 片未送达，完整文本已落库可补发");
        if sent > 0 {
            let _ = sender
                .send_markdown(
                    scope,
                    &format!("> ⚠️ 本轮回复有 {failed}/{total} 个分片发送失败，部分内容可能未完整显示，请稍后重试。"),
                )
                .await;
        }
    }
    ChunkSendStats { sent, failed, total }
}

// ===== 后台常驻 inbox 监听：延迟后续回信 =====

const FOLLOWUP_TTL_HOURS: u64 = 48;
const FOLLOWUP_INBOX_LIMIT: usize = 100;

/// M4：窗口已满且窗口内最旧消息的 sequence 仍大于游标，说明游标之后的消息可能被挤出窗口。
pub fn inbox_window_may_have_gap(
    messages: &[crate::orca::InboxMessage],
    limit: usize,
    cursor: i64,
) -> bool {
    messages.len() >= limit
        && messages
            .iter()
            .map(|m| m.sequence)
            .min()
            .map(|oldest| oldest > cursor)
            .unwrap_or(false)
}

const FOLLOWUP_POLL_INTERVAL: Duration = Duration::from_secs(4);
const FOLLOWUP_CLEANUP_INTERVAL: Duration = Duration::from_secs(3600);
/// 后续回信发送失败时前 N 次逐条告警的阈值（之后每 50 次降噪告警；不再因失败次数永久放弃重试）。
const FOLLOWUP_MAX_SEND_FAILURES: u32 = 3;
/// 直投轮次重启接续：同一主题两次会话读取的最小间隔
const DIRECT_RECOVERY_POLL_INTERVAL: Duration = Duration::from_secs(5);
/// 直投轮次重启接续：单条路由最长接续窗口（超窗仍读不到最终回复则收口路由，避免无限轮询）
const DIRECT_RECOVERY_WINDOW: Duration = Duration::from_secs(3600);

/// 首轮回复在途标记；首轮结束、任务取消或 panic 时自动移除。
pub struct InFlightSubjectGuard {
    subjects: Arc<std::sync::Mutex<HashSet<String>>>,
    subject: String,
}

impl Drop for InFlightSubjectGuard {
    fn drop(&mut self) {
        self.subjects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.subject);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowupReply {
    pub message: crate::orca::InboxMessage,
    pub route: crate::session::OrcaReplyRoute,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FollowupSendResult {
    Sent,
    Partial,
    Failed,
}

/// Execution and outbound delivery are separate outcomes. A successful Orca
/// response remains a successful execution even when WeCom is disconnected.
fn record_first_reply_metrics(
    metrics: &crate::telemetry::BridgeMetrics,
    had_reply: bool,
    delivered: bool,
    elapsed_ms: u64,
) {
    if had_reply {
        metrics.record_turn_completed(elapsed_ms);
        metrics.record_delivery_result(delivered);
    }
}

/// 主动完成提醒去重窗口：同一会话 30 秒内相同正文只推一次（对齐飞书桥 30s 合并去重）。
const COMPLETION_DEDUP_WINDOW: std::time::Duration = std::time::Duration::from_secs(30);

/// 归一化正文为去重 key 的一部分（折叠空白 + 截断）。
fn completion_dedup_key(account: &str, session_key: &str, body: &str) -> Option<String> {
    let normalized: String = body
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(80)
        .collect();
    if normalized.trim().is_empty() {
        return None;
    }
    Some(format!("{account}:{session_key}:{normalized}"))
}

/// 检查 30 秒内是否已成功推送过相同结果（只读，不记录）。
fn completion_recently_sent(
    dedup: &std::sync::Mutex<HashMap<String, std::time::Instant>>,
    account: &str,
    session_key: &str,
    body: &str,
) -> bool {
    let Some(key) = completion_dedup_key(account, session_key, body) else {
        return false;
    };
    let map = dedup.lock().unwrap_or_else(|e| e.into_inner());
    match map.get(&key) {
        Some(prev) if std::time::Instant::now().duration_since(*prev) < COMPLETION_DEDUP_WINDOW => true,
        _ => false,
    }
}

/// 发送成功后记录本次完成提醒（滑动窗口）。
fn record_completion_sent(
    dedup: &std::sync::Mutex<HashMap<String, std::time::Instant>>,
    account: &str,
    session_key: &str,
    body: &str,
) {
    let Some(key) = completion_dedup_key(account, session_key, body) else {
        return;
    };
    let mut map = dedup.lock().unwrap_or_else(|e| e.into_inner());
    let now = std::time::Instant::now();
    map.insert(key, now);
    // 清理过期条目，避免无界增长
    if map.len() > 4096 {
        map.retain(|_, v| now.duration_since(*v) < COMPLETION_DEDUP_WINDOW);
    }
}

/// 从邮箱快照中选出应主动推送的后续回信，保持邮箱顺序。
pub fn select_followup_replies(
    messages: &[crate::orca::InboxMessage],
    routes: &[crate::session::OrcaReplyRoute],
    in_flight: &HashSet<String>,
    delivered: &HashSet<String>,
    current_sender: Option<&str>,
) -> Vec<FollowupReply> {
    use crate::session::normalize_orca_subject;

    let mut bridge_handles: HashSet<&str> = HashSet::new();
    for r in routes {
        if let Some(h) = r.sender_handle.as_deref().filter(|h| !h.is_empty()) {
            bridge_handles.insert(h);
        }
    }
    if let Some(h) = current_sender.map(str::trim).filter(|h| !h.is_empty()) {
        bridge_handles.insert(h);
    }
    let request_ids: HashSet<&str> = routes
        .iter()
        .filter_map(|r| r.request_id.as_deref())
        .collect();

    let mut sorted: Vec<&crate::orca::InboxMessage> = messages.iter().collect();
    sorted.sort_by_key(|m| m.sequence);
    let mut seen: HashSet<&str> = HashSet::new();
    let mut out = Vec::new();

    for m in sorted {
        let Some(id) = m.id.as_deref().filter(|id| !id.is_empty()) else {
            continue;
        };
        // M7：非空 botRequestNotice 不再静默跳过，匹配到已登记路由后转为用户可见状态通知
        if m.body.trim().is_empty()
            || delivered.contains(id)
            || request_ids.contains(id)
        {
            continue;
        }
        let from = m.from_handle.as_str();
        if !from.is_empty() && (from == m.to_handle || bridge_handles.contains(from)) {
            continue;
        }

        // 优先按原请求 ID 匹配线程，其次按规范化主题精确匹配。
        let thread_route = m.thread_id.as_deref().and_then(|t| {
            routes
                .iter()
                .find(|r| !t.is_empty() && r.request_id.as_deref() == Some(t))
        });
        let subject = normalize_orca_subject(&m.subject);
        let route = thread_route.or_else(|| {
            if subject.is_empty() {
                None
            } else {
                routes
                    .iter()
                    .find(|r| normalize_orca_subject(&r.subject) == subject)
            }
        });
        let Some(route) = route else {
            continue;
        };
        if route.canceled
            || in_flight.contains(&normalize_orca_subject(&route.subject))
            || in_flight.contains(&subject)
        {
            continue;
        }

        // 收件箱跨账号共享；只转发发给本路由邮箱的回复。
        if let Some(expected) = route.sender_handle.as_deref().filter(|h| !h.is_empty()) {
            if !m.to_handle.is_empty() && m.to_handle != expected {
                continue;
            }
        }

        if seen.insert(id) {
            out.push(FollowupReply {
                message: m.clone(),
                route: route.clone(),
            });
        }
    }
    out
}


/// 企微流式气泡安全等待上限：距本轮开始约 570 秒后不再继续等待会话空闲。
/// 企微协议要求流式消息在首次推送后 10 分钟内 finish，留 30 秒余量作为协议兜底。
pub const STREAM_IDLE_WAIT_LIMIT: Duration = Duration::from_secs(570);

/// 达到流式安全等待上限、会话仍在执行时追加到收口内容末尾的提示。
pub const IDLE_WAIT_LIMIT_NOTE: &str =
    "\n\n> ⏳ 任务仍在后台继续执行，完成后将自动推送最终结果。";

/// 静默窗口：回信已送达后，连续这么久既无新回信、也无新执行步骤（且无工具在跑），
/// 视为本轮实质结束，立即收口流式气泡——由真实状态驱动，不等超时。
pub const STREAM_QUIET_WINDOW: Duration = Duration::from_secs(15);

/// 本轮收集到的一条 Orca 回信。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundReply {
    pub id: Option<String>,
    pub sequence: i64,
    pub body: String,
}

/// 流式安全等待上限：270 秒，且不超过首轮回复等待上限。
pub fn idle_wait_limit(reply_timeout: Duration) -> Duration {
    STREAM_IDLE_WAIT_LIMIT.min(reply_timeout)
}

/// 只有存在可追踪的会话且其状态为 working 时，才需要继续等待会话空闲。
pub fn session_is_working(session_id: Option<&str>, state: Option<&str>) -> bool {
    session_id.map(str::trim).is_some_and(|s| !s.is_empty())
        && state.map(str::trim) == Some("working")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleWaitDecision {
    /// 立即按原有行为收口。
    CloseNow,
    /// 会话仍在 working，继续等待。
    KeepWaiting,
    /// 会话已离开 working，补拉一次 inbox 后正常收口。
    CloseIdle,
    /// 静默判定实质结束：回信已送达，且静默窗口内无新回信/新步骤/运行中工具。
    CloseQuiet,
    /// 达到流式安全等待上限，优雅收口并交给后台监听器。
    CloseLimit,
    /// 收到 /stop 等取消信号。
    AbortStopped,
}

/// 收到首条回信后的决策。
pub fn decide_after_first_reply(
    session_id: Option<&str>,
    state: Option<&str>,
    elapsed: Duration,
    limit: Duration,
) -> IdleWaitDecision {
    if !session_is_working(session_id, state) {
        IdleWaitDecision::CloseNow
    } else if elapsed >= limit {
        IdleWaitDecision::CloseLimit
    } else {
        IdleWaitDecision::KeepWaiting
    }
}

/// 等待空闲期间每一轮的决策。state_known 为 false 表示本次状态读取失败，继续等待。
///
/// `quiet_for`：回信送达后经过的静默时长（无新回信/新步骤/运行中工具）；None 表示尚无回信。
/// 静默超过窗口且会话仍 working → 视为本轮实质结束（CloseQuiet），由真实状态驱动、不等超时。
pub fn decide_while_waiting(
    stopped: bool,
    state: Option<&str>,
    state_known: bool,
    elapsed: Duration,
    limit: Duration,
    quiet_for: Option<Duration>,
) -> IdleWaitDecision {
    if stopped {
        IdleWaitDecision::AbortStopped
    } else if elapsed >= limit {
        IdleWaitDecision::CloseLimit
    } else if state_known && state.map(str::trim) != Some("working") {
        IdleWaitDecision::CloseIdle
    } else if quiet_for.is_some_and(|q| q >= STREAM_QUIET_WINDOW) {
        IdleWaitDecision::CloseQuiet
    } else {
        IdleWaitDecision::KeepWaiting
    }
}

/// 规范化回信正文用于去重比较：折叠所有空白（空格/换行/制表符）为单个空格。
fn normalize_reply_body(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// 截取正文前 50 个字符用于日志预览。
fn reply_body_preview(s: &str) -> String {
    s.chars().take(50).collect::<String>()
}

/// 按消息 ID 去重后加入本轮回信，并保持 sequence 升序。返回是否为新回信。
///
/// 除消息 ID 去重外，还按规范化正文去重：Bot 偶发重复推送相同内容
/// （如重试、送达测试消息）时仅保留首条，避免最终回复出现重复段落。
pub fn insert_round_reply(replies: &mut Vec<RoundReply>, next: RoundReply) -> bool {
    let dup = match next.id.as_deref().filter(|s| !s.is_empty()) {
        Some(id) => replies.iter().any(|r| r.id.as_deref() == Some(id)),
        None => replies
            .iter()
            .any(|r| r.id.is_none() && r.sequence == next.sequence && r.body == next.body),
    };
    if dup {
        return false;
    }
    let norm = normalize_reply_body(&next.body);
    if !norm.is_empty()
        && replies
            .iter()
            .any(|r| normalize_reply_body(&r.body) == norm)
    {
        tracing::warn!(
            id = ?next.id,
            sequence = next.sequence,
            preview = %reply_body_preview(&next.body),
            "检测到与本轮已有回信正文重复的消息，已丢弃（仅保留首条）"
        );
        return false;
    }
    replies.push(next);
    replies.sort_by_key(|r| r.sequence);
    true
}

/// 合并本轮回信正文：仅 1 条时原样输出；多条按 sequence 升序用分隔线连接。
pub fn merge_round_reply_bodies(replies: &[RoundReply]) -> String {
    let mut sorted: Vec<&RoundReply> = replies.iter().collect();
    sorted.sort_by_key(|r| r.sequence);
    if sorted.len() <= 1 {
        return sorted
            .first()
            .map(|r| r.body.clone())
            .unwrap_or_default();
    }
    sorted
        .iter()
        .map(|r| r.body.trim())
        .collect::<Vec<_>>()
        .join("\n\n---\n\n")
}

/// 选择本轮权威回复正文。
///
/// 优先采用 agent turn 的最终 assistant 输出（`orca agent read` 结构化结果，唯一数据源），
/// 避免 Bot 偶发的重复消息、送达测试消息被无脑拼接进最终回复：
/// - 与 turn 文本相同、或为其子串的回信视为重复/噪声，丢弃（记 info 日志便于观察 Bot 行为）；
/// - turn 文本是某条回信的子串时，改用更完整的该条回信为基底（防 turn 文本缺附件标记丢内容）；
/// - turn 文本未覆盖、但含 `FILE:` 附件标记的回信保留并追加（附件必须送达）；
/// - turn 文本缺失（结构化读取失败或本轮未定位到）时，回退为原有的 inbox 拼接合并。
pub fn choose_authoritative_reply(replies: &[RoundReply], turn_final: Option<&str>) -> String {
    let Some(turn_text) = turn_final.map(str::trim).filter(|s| !s.is_empty()) else {
        return merge_round_reply_bodies(replies);
    };
    let norm_turn = normalize_reply_body(turn_text);
    let mut base = turn_text.to_string();
    let mut extras: Vec<String> = Vec::new();
    for r in replies {
        let norm = normalize_reply_body(&r.body);
        if norm.is_empty() {
            continue;
        }
        if norm == norm_turn || norm_turn.contains(&norm) {
            if norm != norm_turn {
                tracing::info!(
                    id = ?r.id,
                    preview = %reply_body_preview(&r.body),
                    "回信内容已包含在 turn 最终输出中，不再重复拼接"
                );
            }
            continue;
        }
        if norm.contains(&norm_turn) && norm.len() > normalize_reply_body(&base).len() {
            // 回信比 turn 文本更完整（如附带了 turn 文本缺失的 FILE: 标记），改用它为基底
            base = r.body.trim().to_string();
            continue;
        }
        if r.body.contains("FILE:") {
            extras.push(r.body.trim().to_string());
        } else {
            tracing::info!(
                id = ?r.id,
                preview = %reply_body_preview(&r.body),
                "回信未包含在 turn 最终输出中且无附件标记，按 Bot 侧噪声丢弃"
            );
        }
    }
    if extras.is_empty() {
        base
    } else {
        let mut s = base;
        for e in &extras {
            s.push_str("\n\n---\n\n");
            s.push_str(e);
        }
        s
    }
}

/// 判断 inbox 消息是否属于本轮（线程 ID 指向原请求，或规范化主题一致），并排除桥接自身发出的消息。
pub fn inbox_message_belongs_to_round(
    m: &crate::orca::InboxMessage,
    subject: &str,
    request_id: Option<&str>,
    sender_handle: Option<&str>,
) -> bool {
    if m.body.trim().is_empty() {
        return false;
    }
    if let Some(id) = request_id.filter(|s| !s.is_empty()) {
        if m.id.as_deref() == Some(id) {
            return false;
        }
    }
    let want = crate::session::normalize_orca_subject(subject);
    let got = crate::session::normalize_orca_subject(&m.subject);
    let thread_ok = request_id
        .filter(|s| !s.is_empty())
        .zip(m.thread_id.as_deref())
        .is_some_and(|(a, b)| a == b);
    let subject_ok = !want.is_empty() && got == want;
    if !thread_ok && !subject_ok {
        return false;
    }
    if let Some(expected) = sender_handle.map(str::trim).filter(|s| !s.is_empty()) {
        if !m.from_handle.is_empty() && m.from_handle == expected {
            return false;
        }
        if !m.to_handle.is_empty() && m.to_handle != expected {
            return false;
        }
    }
    true
}

/// 等待空闲期间的流式气泡内容：已收到的回信正文 + 「⚡ 执行过程」步骤清单（无步骤时退回进度行）。
pub fn render_intermediate_stream(
    replies_text: &str,
    info: &crate::orca::AgentTurnInfo,
    notice: Option<&str>,
) -> String {
    let mut s = replies_text.trim_end().to_string();
    if info.subject_matched && info.latest_user_subject_matched && !info.steps.is_empty() {
        s.push_str("\n\n⚡ 执行过程\n");
        for (i, st) in info.steps.iter().enumerate() {
            let icon = match st.last_state.as_str() {
                "completed" | "done" => "✅",
                "failed" | "error" => "❌",
                _ => "🔄",
            };
            let label = if st.count > 1 {
                format!("{} ×{}", st.name, st.count)
            } else {
                st.name.clone()
            };
            s.push_str(&format!("{}. {} `{}`\n", i + 1, icon, label));
        }
        s = s.trim_end().to_string();
    } else if let Some(line) = crate::orca::render_progress_line(info) {
        s.push_str("\n\n");
        s.push_str(&line);
    }
    if let Some(notice) = notice {
        s.push_str("\n\n");
        s.push_str(notice);
    }
    s
}

/// 步骤轮询与首轮等待共享的流式展示状态。
#[derive(Default)]
struct LiveStreamView {
    /// 已收到中间回信并进入等待空闲阶段时，为合并后的回信正文。
    intermediate: Option<String>,
    latest: Option<crate::orca::AgentTurnInfo>,
    updated_at: Option<tokio::time::Instant>,
}

async fn wait_followup_shutdown(rx: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

impl BridgeRouter {
    fn followup_in_flight_snapshot(&self) -> HashSet<String> {
        self.in_flight_subjects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_arguments)]
    async fn register_reply_route(
        &self,
        account_id: &str,
        scope: &crate::types::ChatScope,
        session_key: &str,
        target_label: &str,
        subject: &str,
        request_id: Option<&str>,
        sender_handle: Option<&str>,
        direct_session_id: Option<&str>,
    ) -> InFlightSubjectGuard {
        let subject = crate::session::normalize_orca_subject(subject);
        self.in_flight_subjects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(subject.clone());
        let guard = InFlightSubjectGuard {
            subjects: self.in_flight_subjects.clone(),
            subject: subject.clone(),
        };
        if subject.is_empty() {
            return guard;
        }
        let (chat_type, chat_id, scope_user_id) = match scope {
            crate::types::ChatScope::Direct { user_id } => {
                ("direct".to_string(), user_id.clone(), None)
            }
            crate::types::ChatScope::Group { chat_id, user_id } => {
                ("group".to_string(), chat_id.clone(), Some(user_id.clone()))
            }
        };
        let nonempty = |v: Option<&str>| {
            v.map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        };
        let direct_session_id = nonempty(direct_session_id);
        let route = crate::session::OrcaReplyRoute {
            subject,
            request_id: nonempty(request_id),
            account_id: account_id.to_string(),
            chat_type,
            chat_id,
            scope_user_id,
            session_key: session_key.to_string(),
            target_label: nonempty(Some(target_label)),
            sender_handle: nonempty(sender_handle),
            canceled: false,
            last_sequence: 0,
            delivery_mode: if direct_session_id.is_some() {
                "direct".to_string()
            } else {
                "mail".to_string()
            },
            direct_session_id,
        };
        if let Err(e) = self.store.upsert_reply_route(route).await {
            tracing::warn!(account_id, error = %e, "登记 Orca 后续回信路由失败");
        }
        guard
    }

    async fn cancel_followup_routes(&self, session_key: &str) {
        if let Err(e) = self
            .store
            .cancel_reply_routes_for_session(session_key.to_string())
            .await
        {
            tracing::warn!(session_key, error = %e, "取消 Orca 后续回信路由失败");
        }
    }

    async fn followup_account(
        &self,
        route: &crate::session::OrcaReplyRoute,
    ) -> Option<(AccountContext, FollowupTransport)> {
        // 停用账号会从 router.accounts 移除。
        let ctx = self.account_context(&route.account_id).await?;
        let transport = if let Some(ws) = ctx.ws_sender.clone() {
            if !ws.is_connected().await {
                return None;
            }
            FollowupTransport::Ws(ws)
        } else if let Some(app) = ctx.app_client.clone() {
            // 回调/自建应用模式：没有 WS 长连接，改走 WeComAppClient
            FollowupTransport::App(app)
        } else {
            return None;
        };
        {
            let prefs = ctx.prefs.read().await;
            if check_whitelist(&route.scope(), &prefs.allowed_users, &prefs.allowed_chats, &prefs.deny_users, &prefs.deny_chats).is_some()
            {
                return None;
            }
        }
        Some((ctx, transport))
    }

    /// 常驻后台监听器；收到退出信号或发送端关闭时立即结束。
    /// 统计仍待接续（未取消）的回信路由数：面板概览「遗留 open-run」与重启接回提示用。
    pub async fn open_run_count(&self) -> usize {
        match self.store.list_reply_routes(FOLLOWUP_TTL_HOURS).await {
            Ok(routes) => routes.iter().filter(|r| !r.canceled).count(),
            Err(_) => 0,
        }
    }

    pub async fn run_followup_inbox_listener(
        &self,
        mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ) {
        // 启动时接回提示：若存在上次进程遗留的未取消接续路由，打日志说明将自动接回。
        let leftover = self.open_run_count().await;
        if leftover > 0 {
            tracing::info!(leftover, "检测到上次运行遗留的接续任务，重启后将自动接回并继续推送回信");
        }
        let run = async {
            let mut ticker = tokio::time::interval(FOLLOWUP_POLL_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut last_cleanup: Option<tokio::time::Instant> = None;
            loop {
                ticker.tick().await;
                // Also recover missed queue wakeups. For example, a rolled-back
                // ingress that never reached a router worker has no callback
                // with which to release its later, already-approved successors.
                let routes:Vec<_>=self.pending_queues.lock().await.keys().cloned().collect();
                for route in routes { self.schedule_next_pending(&route).await; }
                if last_cleanup
                    .map(|t| t.elapsed() >= FOLLOWUP_CLEANUP_INTERVAL)
                    .unwrap_or(true)
                {
                    last_cleanup = Some(tokio::time::Instant::now());
                    if let Err(e) = self.store.cleanup_reply_routes(FOLLOWUP_TTL_HOURS).await {
                        tracing::warn!(error = %e, "清理过期 Orca 回信路由失败");
                    }
                }
                self.poll_followup_replies_once().await;
                self.poll_direct_recoveries_once().await;
            }
        };
        tokio::select! {
            biased;
            _ = wait_followup_shutdown(&mut shutdown_rx) => {}
            _ = run => {}
        }
        // 等待正在进行的单条投递收尾，最多 2 秒，避免阻塞退出。
        if tokio::time::timeout(Duration::from_secs(2), self.followup_active_delivery.lock())
            .await
            .is_err()
        {
            tracing::warn!("等待 Orca 后续回信投递收尾超时，继续退出");
        }
        tracing::debug!("Orca 后续回信后台监听已停止");
    }

    /// 直投轮次重启接续：直投模式的回信来自会话读取（`agent read`），不走邮箱。
    /// 进程在轮次进行中重启/被中断时，进程内的等待循环随之消失；
    /// 这里对仍开放且登记了直投会话 ID 的路由定期重读 Bot 会话，读到最终回复即补发并收口路由。
    /// 同时兜底「发送阶段瞬时失败」的直投回复（路由保持开放，等待连接恢复后补发）。
    async fn poll_direct_recoveries_once(&self) -> usize {
        let routes = match self.store.list_reply_routes(FOLLOWUP_TTL_HOURS).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "读取直投接续路由失败");
                return 0;
            }
        };
        let pending: Vec<crate::session::OrcaReplyRoute> = routes
            .into_iter()
            .filter(|r| {
                !r.canceled
                    && r.delivery_mode == "direct"
                    && r.direct_session_id
                        .as_deref()
                        .map(|s| !s.trim().is_empty())
                        .unwrap_or(false)
            })
            .collect();
        // 清理已收口/过期的接续状态
        {
            let mut states = self
                .direct_recovery
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let alive: HashSet<&str> = pending.iter().map(|r| r.subject.as_str()).collect();
            states.retain(|k, _| alive.contains(k.as_str()));
        }
        if pending.is_empty() {
            return 0;
        }
        let in_flight = self.followup_in_flight_snapshot();
        let mut delivered = 0usize;
        for route in pending {
            let subject_norm = crate::session::normalize_orca_subject(&route.subject);
            // 本轮仍在链路上（含正在进行的主流程）时不接续，避免与主流程重复推送
            if in_flight.contains(&subject_norm) {
                continue;
            }
            let now = Instant::now();
            enum RecoveryDecision {
                Skip,
                Expired,
                Poll,
            }
            let decision = {
                let mut states = self
                    .direct_recovery
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let st = states.entry(subject_norm.clone()).or_default();
                if st
                    .last_poll
                    .map(|t| now.duration_since(t) < DIRECT_RECOVERY_POLL_INTERVAL)
                    .unwrap_or(false)
                {
                    RecoveryDecision::Skip
                } else if st.next_send_at.map(|t| now < t).unwrap_or(false) {
                    RecoveryDecision::Skip
                } else {
                    if st.first_seen.is_none() {
                        st.first_seen = Some(now);
                    }
                    let first_seen = st.first_seen.unwrap_or(now);
                    if now.duration_since(first_seen) > DIRECT_RECOVERY_WINDOW {
                        RecoveryDecision::Expired
                    } else {
                        st.last_poll = Some(now);
                        RecoveryDecision::Poll
                    }
                }
            };
            match decision {
                RecoveryDecision::Skip => continue,
                RecoveryDecision::Expired => {
                    tracing::warn!(
                        account_id = %route.account_id,
                        subject = %route.subject,
                        "直投轮次接续超窗仍未读到最终回复，收口该回信路由"
                    );
                    if let Err(e) = self.store.cancel_reply_route(route.subject.clone()).await {
                        tracing::warn!(error = %e, "收口直投接续路由失败");
                    }
                    continue;
                }
                RecoveryDecision::Poll => {}
            }
            let Some(ctx) = self.account_context(&route.account_id).await else {
                continue;
            };
            let Some(sid) = route.direct_session_id.as_deref() else {
                continue;
            };
            if let Ok(Some(request)) = self.store.request_id(&route.account_id,&route.subject).await {
                if let Ok(wait) = ctx.orca.agent_wait_turn(&request,5).await {
                    if matches!(wait.status.as_str(),"timed_out" | "refused" | "fenced") { continue; }
                }
            }
            let Some(info) = ctx
                .orca
                .read_agent_turn_on(sid, None, Some(&route.subject))
                .await
            else {
                continue;
            };
            if !info.subject_matched || matches!(info.state.as_deref(),Some("working" | "running" | "pending")) { continue; }
            let Some(body) = ctx.orca.turn_authoritative_text(&info) else {
                continue;
            };
            // 已确认送达过（送达后、取消路由前进程退出）：直接收口，避免重复推送
            let delivered_key = format!("direct:{subject_norm}");
            let already_delivered = self
                .store
                .delivered_orca_messages(vec![delivered_key.clone()])
                .await
                .map(|s| s.contains(&delivered_key))
                .unwrap_or(false);
            if already_delivered {
                let _ = self.store.cancel_reply_route(route.subject.clone()).await;
                continue;
            }
            let Some((_ctx, transport)) = self.followup_account(&route).await else {
                continue;
            };
            let claimed = FollowupReply {
                message: crate::orca::InboxMessage {
                    id: Some(format!("direct-recover:{subject_norm}")),
                    from_handle: String::new(),
                    to_handle: String::new(),
                    subject: format!("Re: {}", route.subject),
                    thread_id: None,
                    msg_type: "reply".to_string(),
                    body: body.clone(),
                    sequence: 0,
                    is_notice: false,
                },
                route: route.clone(),
            };
            let result = self.send_followup_reply(&transport, &claimed).await;
            self.record_recovered_execution(&route.account_id, &route.subject, result).await;
            match result {
                FollowupSendResult::Sent => {
                    if let Err(e) = self.store.mark_orca_message_delivered(delivered_key).await {
                        tracing::warn!(error = %e, "登记直投接续已送达标记失败");
                    }
                    if let Err(e) = self.store.cancel_reply_route(route.subject.clone()).await {
                        tracing::warn!(error = %e, "收口直投接续路由失败");
                    }
                    delivered += 1;
                    tracing::info!(
                        account_id = %route.account_id,
                        subject = %route.subject,
                        "已接续推送中断轮次的直投最终回复"
                    );
                }
                FollowupSendResult::Partial | FollowupSendResult::Failed => {
                    let mut states = self
                        .direct_recovery
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let st = states.entry(subject_norm.clone()).or_default();
                    st.send_failures = st.send_failures.saturating_add(1);
                    let backoff_secs = (5u64 << st.send_failures.min(7)).min(600);
                    st.next_send_at = Some(Instant::now() + Duration::from_secs(backoff_secs));
                    tracing::warn!(
                        account_id = %route.account_id,
                        subject = %route.subject,
                        failures = st.send_failures,
                        backoff_secs,
                        "直投接续回复发送失败，稍后重试"
                    );
                }
            }
        }
        delivered
    }

    async fn poll_followup_replies_once(&self) -> usize {
        let routes = match self.store.list_reply_routes(FOLLOWUP_TTL_HOURS).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "读取 Orca 回信路由失败");
                return 0;
            }
        };
        let in_flight = self.followup_in_flight_snapshot();
        let active: Vec<_> = routes
            .iter()
            .filter(|r| {
                !r.canceled
                    && r.delivery_mode != "direct"
                    && !in_flight.contains(&crate::session::normalize_orca_subject(&r.subject))
            })
            .collect();
        if active.is_empty() {
            return 0;
        }

        // Orca inbox 默认列出本机所有邮箱；同一 CLI 每轮只读取一次，并记录所属在线账号集合。
        let mut fetchers: Vec<(String, OrcaClient, HashSet<String>)> = Vec::new();
        let mut route_bins: HashMap<String, String> = HashMap::new();
        for route in &active {
            let Some((ctx, _)) = self.followup_account(route).await else {
                continue;
            };
            let bin = ctx.orca.cli_bin();
            route_bins.insert(route.subject.clone(), bin.clone());
            if let Some((_, _, accts)) = fetchers.iter_mut().find(|(b, _, _)| b == &bin) {
                accts.insert(route.account_id.clone());
            } else {
                let mut accts = HashSet::new();
                accts.insert(route.account_id.clone());
                fetchers.push((bin, ctx.orca.clone(), accts));
            }
        }

        let mut total = 0;
        for (bin, orca, online_accts) in fetchers {
            // M4：仅以本 CLI 在线活跃路由中最小的 last_sequence 作为游标，判断默认窗口是否可能漏掉中间消息
            let cursor = active
                .iter()
                .filter(|r| {
                    online_accts.contains(&r.account_id)
                        && route_bins.get(&r.subject).map(String::as_str) == Some(bin.as_str())
                })
                .map(|r| r.last_sequence)
                .min()
                .unwrap_or(0);
            let key = format!("poll:{bin}");
            match orca.fetch_inbox_messages_limited(FOLLOWUP_INBOX_LIMIT).await {
                Ok((mut messages, sender)) => {
                    self.followup_failures
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&key);
                    if inbox_window_may_have_gap(&messages, FOLLOWUP_INBOX_LIMIT, cursor) {
                        let bigger = FOLLOWUP_INBOX_LIMIT * 2;
                        tracing::warn!(
                            limit = FOLLOWUP_INBOX_LIMIT,
                            bigger,
                            cursor,
                            "Orca inbox 窗口内全部消息 sequence 均大于游标且已达到 limit，扩大 limit 重新拉取以防漏信"
                        );
                        match orca.fetch_inbox_messages_limited(bigger).await {
                            Ok((expanded, _)) => {
                                if inbox_window_may_have_gap(&expanded, bigger, cursor) {
                                    tracing::warn!(
                                        limit = bigger,
                                        cursor,
                                        "扩大 limit 后仍可能有更早的回信被挤出窗口"
                                    );
                                }
                                messages = expanded;
                            }
                            Err(e) => {
                                tracing::warn!(error = %e, "扩大 limit 重新拉取 Orca inbox 失败，沿用原窗口");
                            }
                        }
                    }
                    let Some((delivered_count, failed_subjects)) = self
                        .deliver_followups_from_messages_with_failures(&messages, sender.as_deref())
                        .await
                    else {
                        tracing::warn!(bin = %bin, "本轮后续回信投递前读取状态失败，跳过推进 last_sequence 游标");
                        continue;
                    };
                    total += delivered_count;
                    if let Some(max_seq) = messages.iter().map(|m| m.sequence).max() {
                        for route in &active {
                            if !online_accts.contains(&route.account_id)
                                || route_bins.get(&route.subject).map(String::as_str)
                                    != Some(bin.as_str())
                                || failed_subjects.contains(&route.subject)
                            {
                                continue;
                            }
                            if let Err(e) = self
                                .store
                                .advance_reply_route_sequence(route.subject.clone(), max_seq)
                                .await
                            {
                                tracing::warn!(error = %e, "推进回信路由 last_sequence 失败");
                            }
                        }
                    }
                }
                Err(e) => {
                    // 持续故障只在首次记录警告，避免每 4 秒刷屏。
                    let count = {
                        let mut f = self
                            .followup_failures
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        let n = f.entry(key).or_insert(0);
                        *n = n.saturating_add(1);
                        *n
                    };
                    if count == 1 {
                        tracing::warn!(error = %e, "后台轮询 Orca 收件箱失败，稍后重试");
                    } else {
                        tracing::debug!(error = %e, count, "后台轮询 Orca 收件箱仍失败");
                    }
                }
            }
        }
        total
    }

    #[cfg(test)]
    async fn deliver_followups_from_messages(
        &self,
        messages: &[crate::orca::InboxMessage],
        current_sender: Option<&str>,
    ) -> usize {
        self.deliver_followups_from_messages_with_failures(messages, current_sender)
            .await
            .map(|(n, _)| n)
            .unwrap_or(0)
    }

    async fn deliver_followups_from_messages_with_failures(
        &self,
        messages: &[crate::orca::InboxMessage],
        current_sender: Option<&str>,
    ) -> Option<(usize, HashSet<String>)> {
        if messages.is_empty() {
            return Some((0, HashSet::new()));
        }
        let _guard = self.followup_delivery_lock.lock().await;
        let routes = match self.store.list_reply_routes(FOLLOWUP_TTL_HOURS).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "读取 Orca 回信路由失败");
                return None;
            }
        };
        // 直投模式的路由不走邮箱回信，由直投接续轮询（poll_direct_recoveries_once）处理
        let routes: Vec<_> = routes
            .into_iter()
            .filter(|r| r.delivery_mode != "direct")
            .collect();
        if routes.is_empty() {
            return Some((0, HashSet::new()));
        }
        let ids: Vec<String> = messages.iter().filter_map(|m| m.id.clone()).collect();
        let delivered = match self.store.delivered_orca_messages(ids).await {
            Ok(d) => d,
            Err(e) => {
                tracing::warn!(error = %e, "读取 Orca 回信去重记录失败");
                return None;
            }
        };
        let in_flight = self.followup_in_flight_snapshot();

        let mut bridges: HashSet<String> = HashSet::new();
        let accounts: Vec<AccountContext> = self.accounts.read().await.values().cloned().collect();
        for ctx in accounts {
            let h = ctx.orca.current_sender_handle().await;
            if !h.trim().is_empty() {
                bridges.insert(h.trim().to_string());
            }
        }
        let filtered: Vec<crate::orca::InboxMessage> = messages
            .iter()
            .filter(|m| m.from_handle.is_empty() || !bridges.contains(&m.from_handle))
            .cloned()
            .collect();

        let selected =
            select_followup_replies(&filtered, &routes, &in_flight, &delivered, current_sender);
        let mut count = 0;
        let mut failed_subjects: HashSet<String> = HashSet::new();
        for item in selected {
            let Some(id) = item.message.id.clone() else {
                continue;
            };
            // 同一主题前一条发送失败时暂停后续消息，保持顺序。
            if failed_subjects.contains(&item.route.subject) {
                continue;
            }
            // 发送前重新核对，防止拉取邮箱期间用户取消或首轮重新登记。
            let latest = match self.store.get_reply_route(item.route.subject.clone()).await {
                Ok(Some(r)) => r,
                Ok(None) => continue,
                Err(e) => {
                    tracing::warn!(error = %e, "复核 Orca 回信路由失败");
                    failed_subjects.insert(item.route.subject.clone());
                    continue;
                }
            };
            if latest.canceled
                || latest.request_id != item.route.request_id
                || self
                    .followup_in_flight_snapshot()
                    .contains(&crate::session::normalize_orca_subject(&latest.subject))
            {
                continue;
            }
            let Some((_, transport)) = self.followup_account(&latest).await else {
                // 账号停用或离线：保留为未送达且不推进本路由游标，待账号恢复后在保留期内补发。
                failed_subjects.insert(latest.subject.clone());
                continue;
            };
            let active_delivery = self.followup_active_delivery.clone().lock_owned().await;
            // 独立任务完成单条投递：退出监听时给它短暂收尾时间，减少已登记去重却未发出的丢失。
            let router = self.clone();
            let claimed = FollowupReply {
                message: item.message,
                route: latest,
            };
            let subject = claimed.route.subject.clone();
            let subject_for_err = subject.clone();
            let account = claimed.route.account_id.clone();
            let message_id = id.clone();
            let task = tokio::spawn(async move {
                let _active_delivery = active_delivery;
                // 同一条消息由 active_delivery 串行处理，完整发送后才持久化成功标记。
                match router.store.delivered_orca_messages(vec![message_id.clone()]).await {
                    Ok(ids) if ids.contains(&message_id) => return Ok(None),
                    Ok(_) => {}
                    Err(e) => {
                        tracing::warn!(account_id = %account, error = %e, "查询回信投递记录失败");
                        return Err(());
                    }
                }
                // 主动完成提醒去重：发送前检查 30 秒内是否已成功推过相同结果；仅发送成功后记录。
                let session_key = claimed.route.session_key.clone();
                let body = claimed.message.body.clone();
                let notice_scope = format!("{}:{}", session_key, claimed.route.subject);
                if claimed.message.is_notice
                    && completion_recently_sent(&router.completion_dedup, &account, &notice_scope, &body) {
                    tracing::debug!(
                        account_id = %account,
                        session_key = %session_key,
                        "30 秒内已推送相同完成结果，跳过本次重复提醒"
                    );
                    router.store.mark_orca_message_delivered(message_id.clone()).await.map_err(|_| ())?;
                    return Ok(None);
                }
                let result = router.send_followup_reply(&transport, &claimed).await;
                if !claimed.message.is_notice {
                    router.record_recovered_execution(&account, &claimed.route.subject, result).await;
                }
                if result == FollowupSendResult::Sent {
                    if let Err(e) = router.store.mark_orca_message_delivered(message_id.clone()).await {
                        tracing::warn!(error = %e, "写入回信投递记录失败");
                        return Err(());
                    }
                    if claimed.message.is_notice {
                        record_completion_sent(&router.completion_dedup, &account, &notice_scope, &body);
                    }
                }
                if result != FollowupSendResult::Sent {
                    let failures = {
                        let mut f = router
                            .followup_failures
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if f.len() > 2000 {
                            // 优先保留轮询故障计数，清理大量已恢复的发送失败计数
                            f.retain(|k, _| k.starts_with("poll:"));
                        }
                        let n = f.entry(format!("send:{message_id}")).or_insert(0);
                        *n = n.saturating_add(1);
                        *n
                    };
                    if failures <= FOLLOWUP_MAX_SEND_FAILURES || failures % 50 == 0 {
                        tracing::warn!(
                            account_id = %account,
                            message_id = %message_id,
                            failures,
                            "后续回信发送失败，稍后重试"
                        );
                    }
                }
                Ok(Some(result))
            });
            match task.await {
                Ok(Ok(Some(FollowupSendResult::Sent))) => count += 1,
                Ok(Ok(None)) => {}
                Ok(Ok(Some(FollowupSendResult::Failed | FollowupSendResult::Partial))) => {
                    failed_subjects.insert(subject);
                }
                Ok(Err(())) => {
                    failed_subjects.insert(subject_for_err);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "Orca 后续回信投递任务异常");
                    failed_subjects.insert(subject_for_err);
                }
            }
        }
        Some((count, failed_subjects))
    }

    fn session_file_policy(&self, session_id: &str, account:&str, host:Option<&str>, output:Option<&str>) -> crate::orca::FileMarkPolicy {
        let storage = self.cfg.media.storage_dir.join(crate::media::sanitize_filename(session_id));
        let policy = crate::orca::FileMarkPolicy::for_bridge(
            &storage,
            self.cfg.media.max_file_upload_bytes,
            self.cfg.dispatch.account_dirs.get(account).unwrap_or(&self.cfg.media.outgoing_allowed_dirs),
        ).with_remote_roots(host.and_then(|h|self.cfg.dispatch.host_dirs.get(h)).unwrap_or(&self.cfg.media.remote_outgoing_allowed_dirs));
        // Existing scopes may be recovered or replayed for their original local
        // conversation. Current account configuration and permissions still apply.
        match (host,output) {
            (None,Some(dir)) => policy.with_session_output(dir,session_id),
            _ => policy,
        }
    }

    async fn file_policy_for_session(&self, session_key: &str,account:&str,host:Option<&str>) -> Result<crate::orca::FileMarkPolicy> {
        let session_id = self.store.attachment_session(session_key).await?
            .unwrap_or_else(|| format!("unbound-{}", Uuid::new_v4()));
        let output = if host.is_none() {
            self.account_context(account).await.map(|ctx|ctx.orca.runtime_prefs_snapshot().output_dir)
        } else { None };
        Ok(self.session_file_policy(&session_id,account,host,output.as_deref()))
    }

    async fn record_recovered_execution(&self, account: &str, subject: &str, result: FollowupSendResult) {
        match self.store.reconcile_delivery(account, subject, result == FollowupSendResult::Sent).await {
            Ok(recovered) => for _ in 0..recovered { global_metrics().record_recovered_turn_completed(); },
            Err(e) => tracing::warn!(error=%e, "保存恢复投递结果失败"),
        }
    }

    async fn send_followup_reply(
        &self,
        ws: &FollowupTransport,
        item: &FollowupReply,
    ) -> FollowupSendResult {
        self.send_followup_reply_with_metrics(ws, item, global_metrics()).await
    }

    async fn send_followup_reply_with_metrics(
        &self,
        ws: &FollowupTransport,
        item: &FollowupReply,
        metrics: &crate::telemetry::BridgeMetrics,
    ) -> FollowupSendResult {
        let result = self.send_followup_reply_inner(ws, item).await;
        metrics.record_delivery_result(result == FollowupSendResult::Sent);
        result
    }

    async fn send_followup_reply_inner(
        &self,
        ws: &FollowupTransport,
        item: &FollowupReply,
    ) -> FollowupSendResult {
        let route = &item.route;
        let scope = route.scope();
        let receipt = format!("{}:{}",route.account_id,item.message.id.as_deref().unwrap_or(&route.subject));
        let keys = [receipt.clone()];
        let parts = match self.store.delivered_parts(receipt).await {
            Ok(parts) => parts,
            Err(_) => return FollowupSendResult::Failed,
        };
        // M3：后续回信同样做截断检测与一次完整重读
        let mut checked_body = item.message.body.clone();
        if let Some(ctx) = self.account_context(&route.account_id).await {
            checked_body = ctx
                .orca
                .ensure_complete_body(
                    checked_body,
                    item.message.id.as_deref(),
                    route.sender_handle.as_deref(),
                )
                .await;
        } else if crate::orca::body_looks_truncated(&checked_body) {
            checked_body.push_str(crate::orca::TRUNCATION_USER_NOTICE);
        }
        if item.message.is_notice {
            checked_body = crate::orca::format_bot_request_notice(&checked_body);
        }
        let followup_on_host = match route
            .target_label
            .as_deref()
            .and_then(remote_host_in_target)
        {
            Some(h) => Some(h),
            None => {
                match self.account_context(&route.account_id).await {
                    Some(ctx) => {
                        resolve_on_host_for_label(
                            &ctx.orca,
                            route.target_label.as_deref().unwrap_or(""),
                            "",
                            &self.cfg.orca.cli_bin,
                        )
                        .await
                    }
                    None => None,
                }
            }
        };
        let policy = match self.file_policy_for_session(&route.session_key,&route.account_id,followup_on_host.as_deref()).await {
            Ok(policy) => policy,
            Err(e) => {
                tracing::warn!(error=%e, "无法核对会话文件权限，保留回信以便重试");
                return FollowupSendResult::Failed;
            }
        };
        let resolved_marks = resolve_file_marks_maybe_remote(
            &checked_body,
            &policy,
            followup_on_host.as_deref(),
        )
        .await;
        let remote_temps = resolved_marks.remote_temps;
        let (clean_text, attachments, blocked) = (
            resolved_marks.text,
            resolved_marks.attachments,
            resolved_marks.blocked,
        );
        let remote_failed = resolved_marks.remote_failed;
        let body = if clean_text.trim().is_empty() {
            "附件如下。"
        } else {
            clean_text.trim()
        };
        let mut text = format!("📨 **后续回信**\n\n{body}");
        if let Some(notice) = crate::orca::blocked_file_marks_notice(blocked) {
            text.push_str(&notice);
        }
        if let Some(notice) = crate::orca::missing_file_marks_notice(resolved_marks.missing) {
            text.push_str(&notice);
        }
        if let Some(notice) = remote_file_fetch_failed_notice(remote_failed) {
            text.push_str(&notice);
        }

        // 仅在拉完远程文件后、实际出站发送阶段获取同聊天发送锁，
        // 保证后续回信的正文分片与附件作为一个整体顺序发出，不与首轮回复交错。
        let chat_send_lock = self.get_chat_send_lock(&route.account_id, &scope).await;
        let _chat_send_guard = chat_send_lock.lock().await;

        let chunks = split_markdown_utf8(&text, ws.chunk_bytes(self.effective_chunk_bytes()));
        let total_chunks = chunks.len();
        let mut sent = 0usize;
        let mut failed_chunks = 0usize;
        let mut canceled_midway = false;
        for (idx, chunk) in chunks.iter().enumerate() {
            if idx > 0 {
                if let Ok(Some(r)) = self.store.get_reply_route(route.subject.clone()).await {
                    if r.canceled {
                        canceled_midway = true;
                        break;
                    }
                }
            }
            let part = format!("chunk:{idx}");
            if parts.contains("body") || parts.contains(&part) {
                sent += 1;
                continue;
            }
            let mut result = ws.send_markdown(&scope, chunk).await;
            if result.is_err() && ws.can_retry().await {
                tokio::time::sleep(Duration::from_millis(500)).await;
                result = ws.send_markdown(&scope, chunk).await;
            }
            match result {
                Ok(()) => {
                    sent += 1;
                    self.store.note_part(&keys,&part).await;
                }
                Err(e) => {
                    failed_chunks += 1;
                    tracing::warn!(
                        account_id = %route.account_id,
                        message_id = ?item.message.id,
                        chunk_idx = idx,
                        chunk_total = total_chunks,
                        error = %e,
                        "推送 Orca 后续回信分片失败"
                    );
                    if !ws.can_retry().await {
                        break;
                    }
                }
            }
        }
        let mut failed = failed_chunks > 0 || canceled_midway || remote_failed > 0;
        if failed && sent == 0 {
            drop(_chat_send_guard);
            crate::media::cleanup_remote_temp_files(&remote_temps);
            return FollowupSendResult::Failed;
        }
        if failed_chunks > 0 && sent > 0 && !canceled_midway {
            let _ = ws
                .send_markdown(
                    &scope,
                    &format!(
                        "> ⚠️ 后续回信有部分分片发送失败（已送达 {sent}/{total_chunks} 片），内容可能未完整显示。"
                    ),
                )
                .await;
        }

        // 若用户在发送期间重置了会话，不把旧内容写回新会话。
        let canceled = canceled_midway
            || matches!(
                self.store.get_reply_route(route.subject.clone()).await,
                Ok(Some(r)) if r.canceled
            );
        if !canceled {
            if let Err(e) = self
                .store
                .append_reply_history(
                    &keys,
                    route.session_key.clone(),
                    item.message.body.clone(),
                    route.delivery_mode == "direct",
                )
                .await
            {
                tracing::warn!(account_id = %route.account_id, error = %e, "Orca 后续回信写入 SQLite 失败");
            }
            // 正文分片发完后先释放发送锁，避免大文件上传长时间阻塞同聊其他消息
            drop(_chat_send_guard);
            for att in &attachments {
                let part = attachment_part(att, &resolved_marks.origins);
                if parts.contains(&part) {continue;}
                let upload: Result<String> = match ws {
                    FollowupTransport::Ws(sender) => sender.upload_media(&att.local_path, att.kind).await,
                    FollowupTransport::App(_) => match self.account_context(&route.account_id).await {
                        Some(ctx) => ctx.media.upload_to_wecom(att).await,
                        None => Err(BridgeError::Internal("账号已停用，无法上传附件".into())),
                    },
                };
                match upload {
                    Ok(media_id) => {
                        let _g = chat_send_lock.lock().await;
                        let sent = match ws {
                            FollowupTransport::Ws(sender) => sender.send_media(&scope, att.kind, &media_id).await,
                            FollowupTransport::App(app) => app.send_media(&scope, att.kind, &media_id).await,
                        };
                        if sent.is_ok() {self.store.note_part(&keys,&part).await;}
                        if let Err(e) = sent {
                            failed = true;
                            tracing::warn!(account_id = %route.account_id, file = %att.file_name, error = %e, "后续回信回传文件失败");
                            let _ = ws
                                .send_markdown(
                                    &scope,
                                    &format!("（文件 `{}` 发送失败：{e}）", att.file_name),
                                )
                                .await;
                        }
                    }
                    Err(e) => {
                        failed = true;
                        tracing::warn!(account_id = %route.account_id, file = %att.file_name, error = %e, "后续回信上传素材失败");
                        let _g = chat_send_lock.lock().await;
                        let _ = ws
                            .send_markdown(
                                &scope,
                                &format!("（文件 `{}` 上传失败：{e}）", att.file_name),
                            )
                            .await;
                    }
                }
            }
        } else {
            drop(_chat_send_guard);
        }
        // 远程拉取的临时文件：无论发送成功与否都立即清理
        crate::media::cleanup_remote_temp_files(&remote_temps);
        tracing::info!(
            account_id = %route.account_id,
            subject = %route.subject,
            message_id = ?item.message.id,
            partial = failed,
            "已推送 Orca 后续回信"
        );
        if failed {
            FollowupSendResult::Partial
        } else {
            FollowupSendResult::Sent
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;
    use crate::media::MediaManager;
    use crate::orca::OrcaClient;
    use crate::session::SessionStore;
    use reqwest::Client;

    pub(super) async fn test_router() -> (BridgeRouter, std::path::PathBuf) {
        let base = std::env::temp_dir().join(format!("wecom-router-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let db_path = base.join("bridge.db");
        let cfg_toml = format!(
            r#"
mode = "ws_bot"
[sqlite]
path = {:?}
[session]
window_messages = 10
[media]
storage_dir = {:?}
[orca]
backend = "cli_orchestration"
[wecom_ws]
[wecom_callback]
"#,
            db_path.display().to_string(),
            base.join("attachments").display().to_string()
        );
        let cfg: AppConfig = toml::from_str(&cfg_toml).unwrap();
        let store = SessionStore::open(&db_path).unwrap();
        let http = Client::new();
        let media = MediaManager::new(
            http,
            cfg.media.clone(),
            "https://qyapi.weixin.qq.com".to_string(),
            None,
        )
        .unwrap();
        let orca = OrcaClient::new(cfg.orca.clone()).unwrap();
        let router = BridgeRouter::new(Arc::new(cfg), store, media, orca, None, None);
        (router, base)
    }

    #[tokio::test]
    async fn session_generation_increments_on_reset() {
        let (router, base) = test_router().await;
        let sk = "wecom:dm:alice:default";
        assert_eq!(router.current_session_generation(sk).await, 0);

        let g1 = router.bump_session_generation(sk).await;
        assert_eq!(g1, 1);
        assert_eq!(router.current_session_generation(sk).await, 1);

        // 其他会话的代际不受影响
        assert_eq!(router.current_session_generation("wecom:dm:bob:default").await, 0);

        // 模拟异步任务拍下 expected_gen=1，期间发生重置变为 2，迟到回复不再写入历史
        let expected_gen = router.current_session_generation(sk).await;
        let g2 = router.bump_session_generation(sk).await;
        assert_eq!(g2, 2);
        assert_ne!(router.current_session_generation(sk).await, expected_gen);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn owned_session_lock_serializes_across_spawned_task() {
        let (router, base) = test_router().await;
        let lock = router.get_session_lock("wecom:dm:alice").await;
        let guard = Arc::clone(&lock).lock_owned().await;

        let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let e1 = events.clone();
        let t1 = tokio::spawn(async move {
            let _g = guard;
            tokio::time::sleep(Duration::from_millis(40)).await;
            e1.lock().await.push("first_done");
        });

        // 稍作让步确保 t1 已持有锁，再尝试获取同一 route_key 的锁
        tokio::time::sleep(Duration::from_millis(5)).await;
        let lock2 = router.get_session_lock("wecom:dm:alice").await;
        let _g2 = Arc::clone(&lock2).lock_owned().await;
        events.lock().await.push("second_acquired");

        t1.await.unwrap();
        assert_eq!(*events.lock().await, vec!["first_done", "second_acquired"]);

        let _ = std::fs::remove_dir_all(&base);
    }
    #[tokio::test]
    async fn use_command_bumps_previous_target_generation() {
        let (router, base) = test_router().await;
        let scope = crate::types::ChatScope::Direct {
            user_id: "alice".to_string(),
        };
        let old_key = SessionStore::build_session_key_for_account(
            "default",
            &scope,
            GroupIsolation::PerUser,
            "default",
        );
        let before = router.current_session_generation(&old_key).await;
        let mut msg = IncomingMessage {
            account_id: "default".to_string(),
            transport: TransportKind::WsBot,
            msg_id: "m-use-1".to_string(),
            req_id: Some("use-1".to_string()),
            mentioned: true,
            scope: crate::types::ChatScope::Direct { user_id: "alice".to_string() },
            text: String::new(),
            sender_name: None,
            attachments: Vec::new(),
            unsupported_msg_type: None,
            created_at: 0,
        };
        msg.text = "/use bot:other".to_string();
        router.handle_message(msg).await.unwrap();
        let after = router.current_session_generation(&old_key).await;
        assert_eq!(after, before + 1, "/use 应递增切换前目标会话的代际");
        assert!(late_reply_discarded(before, after), "旧目标的在途回复应被作废");
        assert_eq!(
            router
                .store
                .get_route_bot("wecom:dm:alice".to_string())
                .await
                .unwrap()
                .as_deref(),
            Some("bot:other")
        );
        // 用法错误（缺少参数）不切换，也不递增代际
        let mut bad = IncomingMessage {
            account_id: "default".to_string(),
            transport: TransportKind::WsBot,
            msg_id: "m-use-2".to_string(),
            req_id: Some("use-2".to_string()),
            mentioned: true,
            scope: crate::types::ChatScope::Direct { user_id: "alice".to_string() },
            text: String::new(),
            sender_name: None,
            attachments: Vec::new(),
            unsupported_msg_type: None,
            created_at: 0,
        };
        bad.text = "/use".to_string();
        router.handle_message(bad).await.unwrap();
        let new_key = SessionStore::build_session_key_for_account(
            "default",
            &scope,
            GroupIsolation::PerUser,
            "bot:other",
        );
        assert_eq!(router.current_session_generation(&new_key).await, 0);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn clearing_route_overrides_bumps_active_route_generation() {
        let (router, base) = test_router().await;
        let scope = crate::types::ChatScope::Direct {
            user_id: "carol".to_string(),
        };
        router
            .store
            .set_route_bot("wecom:dm:carol".to_string(), "bot:x".to_string())
            .await
            .unwrap();
        // 模拟在途异步回复持有 route_key 会话锁
        let lock = router.get_session_lock("wecom:dm:carol").await;
        let _guard = lock.lock_owned().await;
        let key = SessionStore::build_session_key_for_account(
            "default",
            &scope,
            GroupIsolation::PerUser,
            "bot:x",
        );
        let before = router.current_session_generation(&key).await;
        router.clear_route_overrides_for_account("default").await.unwrap();
        assert_eq!(router.current_session_generation(&key).await, before + 1);
        assert_eq!(
            router.store.get_route_bot("wecom:dm:carol".to_string()).await.unwrap(),
            None
        );
        drop(_guard);
        let _ = std::fs::remove_dir_all(&base);
    }
}

#[cfg(test)]
mod batch2_polish_tests {
    use super::*;

    #[tokio::test]
    async fn try_lock_owned_returns_immediately_when_session_busy() {
        let (router, base) = super::tests::test_router().await;
        let lock = router.get_session_lock("wecom:dm:alice").await;
        // 模拟后台异步回复任务正持有该会话锁
        let held = Arc::clone(&lock).lock_owned().await;

        let started = std::time::Instant::now();
        let busy = Arc::clone(&lock).try_lock_owned();
        assert!(busy.is_err(), "会话忙时 try_lock_owned 应立即失败而不是等待");
        assert!(started.elapsed() < Duration::from_millis(200));

        // 其他会话不受影响
        let other = router.get_session_lock("wecom:dm:bob").await;
        assert!(Arc::clone(&other).try_lock_owned().is_ok());

        drop(held);
        assert!(Arc::clone(&lock).try_lock_owned().is_ok(), "上一轮结束后应可再次获取");
        assert!(SESSION_BUSY_REPLY.contains("/reset"));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn generation_change_discards_late_reply_write_and_send() {
        let (router, base) = super::tests::test_router().await;
        let sk = "wecom:dm:alice:default";
        let expected_gen = router.current_session_generation(sk).await;
        assert!(!late_reply_discarded(
            expected_gen,
            router.current_session_generation(sk).await
        ));

        // /new 或 /reset 递增代际后，迟到回复必须被丢弃（不写历史、不发送）
        router.bump_session_generation(sk).await;
        let current = router.current_session_generation(sk).await;
        assert!(late_reply_discarded(expected_gen, current));

        let mut history_written = false;
        let mut sent_to_user = false;
        if !late_reply_discarded(expected_gen, current) {
            history_written = true;
            sent_to_user = true;
        }
        assert!(!history_written && !sent_to_user);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn max_chunk_bytes_config_is_applied_and_clamped() {
        assert_eq!(effective_chunk_bytes(1800), 1800);
        assert_eq!(effective_chunk_bytes(10), CHUNK_BYTES_LOWER_BOUND);
        assert_eq!(
            effective_chunk_bytes(1_000_000),
            crate::wecom::ws_bot::MARKDOWN_MAX_BYTES
        );
        let text = "中文内容".repeat(300); // 3600 个汉字 = 10800 字节
        let chunks = split_markdown_utf8(&text, effective_chunk_bytes(1800));
        assert!(chunks.len() > 1);
        assert!(chunks.iter().all(|c| c.len() <= 1800));
        assert_eq!(chunks.concat(), text);
    }

    #[test]
    fn sync_reply_file_marks_become_attachments_and_blocked_notice() {
        let base = std::env::current_dir()
            .unwrap()
            .join("target")
            .join(format!("wecom-sync-file-{}", uuid::Uuid::new_v4()));
        let storage = base.join("attachments");
        let workspace = base.join("workspace");
        let outside = base.join("outside");
        std::fs::create_dir_all(&storage).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let ok_file = workspace.join("report.txt");
        std::fs::write(&ok_file, b"ok").unwrap();
        let bad_file = outside.join("leak.txt");
        std::fs::write(&bad_file, b"no").unwrap();
        let policy = crate::orca::FileMarkPolicy::for_bridge(
            &storage,
            1024 * 1024,
            &[workspace.display().to_string()],
        );
        let out = OutgoingMessage {
            text: format!(
                "结果如下\nFILE: {}\nFILE: {}",
                ok_file.display(),
                bad_file.display()
            ),
            attachments: Vec::new(),
        };
        let parsed = apply_sync_file_marks(&out, &policy);
        assert_eq!(parsed.attachments.len(), 1);
        assert_eq!(parsed.attachments[0].file_name, "report.txt");
        assert!(!parsed.text.contains("FILE:"));
        assert!(parsed.text.contains("结果如下"));
        assert!(parsed.text.contains("未自动回传"));
        let _ = std::fs::remove_dir_all(&base);
    }
}

#[cfg(test)]
mod remaining_fix_tests {
    use super::*;
    use crate::types::{ChatScope, TransportKind};
    use crate::wecom::ws_bot::WsBotSender;
    use tokio::sync::mpsc;

    // ---------- InFlightTracker ----------

    #[tokio::test]
    async fn in_flight_zero_returns_immediately() {
        let tracker = InFlightTracker::new();
        assert_eq!(tracker.count(), 0);
        let started = std::time::Instant::now();
        assert!(tracker.wait_idle(Duration::from_secs(10)).await);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "0 在途时应立即返回，而不是等到超时"
        );
    }

    #[tokio::test]
    async fn in_flight_waits_until_guard_dropped() {
        let tracker = InFlightTracker::new();
        let guard = tracker.track();
        assert_eq!(tracker.count(), 1);

        let waiter_tracker = tracker.clone();
        let waiter = tokio::spawn(async move {
            let started = std::time::Instant::now();
            let done = waiter_tracker.wait_idle(Duration::from_secs(5)).await;
            (done, started.elapsed())
        });

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!waiter.is_finished(), "仍有在途任务时等待者不应提前返回");

        drop(guard);
        let (done, elapsed) = waiter.await.unwrap();
        assert!(done, "在途任务结束后等待应返回 true");
        assert!(elapsed >= Duration::from_millis(60), "等待应持续到任务结束: {elapsed:?}");
        assert_eq!(tracker.count(), 0);
    }

    #[tokio::test]
    async fn in_flight_guard_panic_still_decrements() {
        let tracker = InFlightTracker::new();
        let guard = tracker.track();
        let other = tracker.track();
        assert_eq!(tracker.count(), 2);

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = guard;
            panic!("模拟后台回复任务 panic");
        }));
        assert!(panicked.is_err());
        assert_eq!(tracker.count(), 1, "panic 展开时守卫 Drop 仍应减计数");

        drop(other);
        assert_eq!(tracker.count(), 0);
        assert!(tracker.wait_idle(Duration::from_millis(50)).await);
    }

    #[tokio::test]
    async fn in_flight_timeout_returns_false_with_remaining_count() {
        let tracker = InFlightTracker::new();
        let g1 = tracker.track();
        let g2 = tracker.track();
        let started = std::time::Instant::now();
        let done = tracker.wait_idle(Duration::from_millis(100)).await;
        assert!(!done, "超时且仍有在途任务时应返回 false");
        assert!(started.elapsed() >= Duration::from_millis(90));
        assert_eq!(tracker.count(), 2, "超时后未完成计数应保持不变");
        drop(g1);
        drop(g2);
        assert_eq!(tracker.count(), 0);
    }

    // ---------- session_generations 容量回收 ----------

    #[tokio::test]
    async fn session_generations_prune_over_cap_keeps_active_and_current() {
        let (router, base) = super::tests::test_router().await;
        for i in 0..SESSION_GENERATIONS_SOFT_CAP {
            router
                .bump_session_generation(&format!("wecom:dm:idle{i}:default"))
                .await;
        }
        assert_eq!(
            router.session_generations.read().await.len(),
            SESSION_GENERATIONS_SOFT_CAP,
            "未超过上限时不回收"
        );

        // 活跃会话：后台异步回复任务持有 route_key 锁（strong_count > 1）
        let active_lock = router.get_session_lock("wecom:dm:active").await;
        let held = Arc::clone(&active_lock).lock_owned().await;
        let active_gen = router.bump_session_generation("wecom:dm:active:botA").await;
        assert_eq!(active_gen, 1);

        // 第 513 条：刚写入的 current 触发回收
        let current = "wecom:dm:current:default";
        router.bump_session_generation(current).await;

        let gens = router.session_generations.read().await.clone();
        assert!(gens.len() <= SESSION_GENERATIONS_SOFT_CAP, "回收后不应超过上限: {}", gens.len());
        assert_eq!(gens.get(current), Some(&1), "刚写入的条目必须保留");
        assert_eq!(gens.get("wecom:dm:active:botA"), Some(&1), "有活跃锁的会话代际必须保留");
        assert!(
            !gens.keys().any(|k| k.starts_with("wecom:dm:idle")),
            "无活跃锁的条目应被回收"
        );
        assert_eq!(gens.len(), 2);

        // 回收不影响活跃会话的代际检测：再次 /reset 仍在原代际上递增
        assert_eq!(router.bump_session_generation("wecom:dm:active:botA").await, 2);

        drop(held);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn session_key_route_prefix_match_is_exact() {
        assert!(session_key_belongs_to_route("wecom:dm:alice:bot", "wecom:dm:alice"));
        assert!(!session_key_belongs_to_route("wecom:dm:alice2:bot", "wecom:dm:alice"));
        assert!(!session_key_belongs_to_route("wecom:dm:alice", "wecom:dm:alice"));
    }

    // ---------- streaming_reply = false 路由路径 ----------

    fn ws_msg(req_id: &str) -> IncomingMessage {
        IncomingMessage {
            account_id: "default".to_string(),
            transport: TransportKind::WsBot,
            msg_id: format!("m-{req_id}"),
            req_id: Some(req_id.to_string()),
            mentioned: true,
            scope: ChatScope::Direct {
                user_id: "alice".to_string(),
            },
            text: "你好".to_string(),
            sender_name: None,
            attachments: Vec::new(),
            unsupported_msg_type: None,
            created_at: 0,
        }
    }

    async fn router_with_sender(
        streaming: bool,
    ) -> (BridgeRouter, AccountContext, mpsc::Receiver<String>, std::path::PathBuf) {
        let (router, base) = super::tests::test_router().await;
        let sender = WsBotSender::new(streaming);
        let (tx, rx) = mpsc::channel::<String>(16);
        sender.set_channel_for_test(Some(tx)).await;
        {
            let mut accounts = router.accounts.write().await;
            accounts.get_mut("default").unwrap().ws_sender = Some(sender);
        }
        let ctx = router.account_context("default").await.unwrap();
        (router, ctx, rx, base)
    }

    fn drain(rx: &mut mpsc::Receiver<String>) -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        while let Ok(p) = rx.try_recv() {
            out.push(serde_json::from_str(&p).unwrap());
        }
        out
    }

    #[tokio::test]
    async fn external_followup_prefix_cannot_skip_approval() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let mut prefs = ctx.orca.runtime_prefs_snapshot();
        prefs.safety_mode = crate::config::SafetyMode::Confirm;
        ctx.orca.update_runtime_prefs(prefs);
        let mut msg = ws_msg("gate");
        msg.msg_id = "followup-untrusted".into();
        let worker = router.clone();
        let job = tokio::spawn(async move { worker.handle_message(msg).await });
        let frame = tokio::time::timeout(Duration::from_secs(2),rx.recv()).await.unwrap().unwrap();
        assert!(frame.contains("confirm_approve:"));
        job.abort();
        let _ = job.await;
        drop(router);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn non_streaming_route_skips_progress_and_replies_with_markdown() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        assert!(!ctx.ws_sender.as_ref().unwrap().streaming_enabled());
        let msg = ws_msg("req-ns");

        // 进度提示：非流式模式不发送任何占位帧
        router.send_progress_ack(&ctx, &msg, "st-1", "🤔 正在思考…").await;
        assert!(drain(&mut rx).is_empty(), "非流式模式不应发送进度提示");

        // 异步 pending 占位（keep_stream_open=true）：非流式模式不发占位
        let pending = OutgoingMessage {
            text: "正在处理…".to_string(),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing(&ctx, &msg, "st-1", true, &pending, true)
            .await
            .unwrap();
        assert!(drain(&mut rx).is_empty(), "非流式模式不应开启占位流");

        // 最终回复：aibot_respond_msg + markdown，一次性回复，不含 stream
        let out = OutgoingMessage {
            text: "最终答复".to_string(),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing(&ctx, &msg, "st-1", false, &out, false)
            .await
            .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["cmd"], "aibot_respond_msg");
        assert_eq!(frames[0]["headers"]["req_id"], "req-ns");
        assert_eq!(frames[0]["body"]["msgtype"], "markdown");
        assert_eq!(frames[0]["body"]["markdown"]["content"], "最终答复");
        assert!(frames[0]["body"].get("stream").is_none());

        // 指令回复路径（send_text_reply）同样走非流式 markdown
        router.send_text_reply(&ctx, &msg, "指令回复").await.unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["body"]["msgtype"], "markdown");
        assert_eq!(frames[0]["body"]["markdown"]["content"], "指令回复");
        assert!(frames[0]["body"].get("stream").is_none());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn streaming_route_still_sends_progress_and_stream_reply() {
        let (router, ctx, mut rx, base) = router_with_sender(true).await;
        let msg = ws_msg("req-s");

        router.send_progress_ack(&ctx, &msg, "st-2", "🤔 正在思考…").await;
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "流式模式应发送进度提示");
        assert_eq!(frames[0]["body"]["msgtype"], "stream");
        assert_eq!(frames[0]["body"]["stream"]["finish"], false);

        let out = OutgoingMessage {
            text: "流式答复".to_string(),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing(&ctx, &msg, "st-2", true, &out, false)
            .await
            .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["body"]["msgtype"], "stream");
        assert_eq!(frames[0]["body"]["stream"]["finish"], true);
        assert_eq!(frames[0]["body"]["stream"]["content"], "流式答复");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn intake_is_open_during_normal_operation() {
        assert!(intake_open().await, "正常运行时接入开关必须保持打开");
    }

    #[tokio::test]
    async fn intake_gate_rejects_enqueue_after_close_and_waits_for_inflight_enqueue() {
        let gate = IntakeGate::new();
        let (tx, mut rx) = mpsc::channel::<u8>(4);

        // 正常运行：并发读锁可同时取得，入队成功
        let p1 = gate.acquire_enqueue().await.expect("打开时应允许入队");
        let p2 = gate.acquire_enqueue().await.expect("读锁之间不应互斥");
        tx.try_send(1).unwrap();
        drop(p1);
        drop(p2);

        // 一个入队仍持有读锁时，close 必须等待它结束
        let permit = gate.acquire_enqueue().await.expect("打开时应允许入队");
        let closer = {
            let gate = gate.clone();
            tokio::spawn(async move { gate.close().await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!closer.is_finished(), "仍有入队持有读锁时 close 不应提前返回");
        tx.try_send(2).unwrap();
        drop(permit);
        tokio::time::timeout(Duration::from_secs(2), closer)
            .await
            .expect("入队释放读锁后 close 应及时返回")
            .unwrap();

        // close 返回后严格拒绝新的入队
        assert!(!gate.is_open().await);
        assert!(gate.acquire_enqueue().await.is_none(), "关停后必须拒绝入队");
        assert!(gate.acquire_enqueue().await.is_none());
        assert_eq!(rx.recv().await, Some(1));
        assert_eq!(rx.recv().await, Some(2));
        assert!(rx.try_recv().is_err(), "关停后不应再有新消息入队");
    }


    #[tokio::test]
    async fn cancel_by_number_only_removes_the_selected_waiting_task() {
        let (router, ctx, _rx, base) = router_with_sender(false).await;
        let msg = ws_msg("cancel-id");
        let key = SessionStore::route_scope_key_for_account(&ctx.session_key_id, &msg.scope, GroupIsolation::PerUser);
        let held = router.get_session_lock(&key).await.lock_owned().await;
        router.store.record_inbound("k".into(), 24, Some(msg.clone())).await.unwrap();
        router.handle_message(msg.clone()).await.unwrap();
        let mut cmd = ws_msg("command");
        cmd.text = "/cancel 1".into();
        router.handle_message(cmd).await.unwrap();
        assert_eq!(router.pending_queue_len(&key).await,0);
        assert!(router.store.recent_tasks("default",&msg.scope).await.unwrap().contains("已取消"));
        drop(held);
        drop(router);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn default_file_policy_isolates_session_attachments() {
        let (router,base) = super::tests::test_router().await;
        let first = router.store.get_or_create_session("a".into(),"a".into(),"a".into()).await.unwrap();
        let path = router.cfg.media.storage_dir.join(&first.orca_session_id).join("report.txt");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path,b"private").unwrap();
        let own = router.file_policy_for_session("a","default",None).await.unwrap();
        let other = router.file_policy_for_session("b","default",None).await.unwrap();
        assert!(crate::orca::validate_outgoing_file_path(&path,&own).is_ok());
        assert!(crate::orca::validate_outgoing_file_path(&path,&other).is_err());
        drop(router);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn unsafe_live_steer_is_control_reply_not_a_new_turn() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let mut msg=ws_msg("steer-test");
        msg.text="/steer 1 do not submit this".into();
        router.store.record_inbound("steer-inbound".into(),24,Some(msg.clone())).await.unwrap();
        let key=SessionStore::route_scope_key_for_account(&ctx.session_key_id,&msg.scope,GroupIsolation::PerUser);
        router.handle_message(msg.clone()).await.unwrap();
        let frames=drain(&mut rx);
        assert!(frames.iter().any(|frame| frame.to_string().contains("本指令未投递")));
        assert_eq!(router.pending_queue_len(&key).await,0);
        assert!(router.store.task_rows("default",Some(&msg.scope),None,1,None).await.unwrap().is_empty());
        let mut progress=ws_msg("progress-missing");
        progress.text="/progress 123".into();
        router.handle_message(progress).await.unwrap();
        assert!(drain(&mut rx).iter().any(|frame| frame.to_string().contains("未找到本人任务")));
        drop(router);
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn dirs_command_does_not_enqueue_or_create_session() {
        let (router,ctx,mut rx,_base)=router_with_sender(false).await;
        struct NoCli;
        impl crate::transport::CliRunner for NoCli {
            fn run<'a>(&'a self,_p:&'a str,_a:&'a [String],_env:&'a [(&'a str,&'a str)],_timeout:Duration)
            -> futures_util::future::BoxFuture<'a,std::io::Result<crate::transport::CommandOutput>> {
                Box::pin(async { panic!("/dirs with unbound target must not call CLI or send Agent work") })
            }
        }
        router.accounts.write().await.get_mut("default").unwrap().orca=ctx.orca.clone().with_cli_runner(Arc::new(NoCli));
        let mut msg=ws_msg("dirs-test");
        msg.text="/dirs".into();
        let route_key=SessionStore::route_scope_key_for_account(&ctx.session_key_id,&msg.scope,GroupIsolation::PerUser);
        let key=SessionStore::build_session_key_for_account(&ctx.session_key_id,&msg.scope,GroupIsolation::PerUser,"default");
        router.handle_message(msg.clone()).await.unwrap();
        assert!(drain(&mut rx).iter().any(|f|f.to_string().contains("当前会话目录")));
        assert_eq!(router.pending_queue_len(&route_key).await,0);
        assert!(router.store.attachment_session(&key).await.unwrap().is_none());
        assert!(router.store.task_rows("default",Some(&msg.scope),None,1,None).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn shared_room_commands_require_account_admin() {
        let (router, ctx, _rx, base) = router_with_sender(false).await;
        let scope = ChatScope::Group{chat_id:"room".into(),user_id:"alice".into()};
        for cmd in ["/reset","/new","/stop","/cancel","/use bot:X","/clearqueue","/next 1"] {
            let reply = router.try_handle_command("default",&ctx,cmd,&scope,"room","s","default","bot:X",GroupIsolation::SharedRoom).await.unwrap().unwrap();
            assert!(reply.contains("管理员"),"{cmd}");
        }
        assert_eq!(router.current_session_generation("s").await,0);
        let _ = std::fs::remove_dir_all(base);
    }

    async fn ordered_card_id(router:&BridgeRouter,msg:&IncomingMessage) -> String {
        router.confirms.lock().await.entries.iter()
            .find(|(_,c)|c.msg.msg_id==msg.msg_id).unwrap().0.clone()
    }

    async fn click_ordered_card(router:&BridgeRouter,msg:&IncomingMessage,approve:bool) {
        let id=ordered_card_id(router,msg).await;
        let prefix=if approve {CONFIRM_APPROVE_KEY_PREFIX}else{CONFIRM_DENY_KEY_PREFIX};
        router.handle_template_card_event(crate::types::TemplateCardEvent{
            account_id:msg.account_id.clone(),req_id:format!("click-{}",msg.msg_id),
            task_id:id.clone(),event_key:format!("{prefix}{id}"),
            scope:msg.scope.clone(),card_type:"button_interaction".into(),
        }).await;
    }

    fn enable_confirm(ctx:&AccountContext) {
        let mut p=ctx.orca.runtime_prefs_snapshot();
        p.safety_mode=crate::config::SafetyMode::Confirm;
        ctx.orca.update_runtime_prefs(p);
    }

    async fn journal_ordered(router:&BridgeRouter,msg:&IncomingMessage) {
        assert!(router.store.record_inbound(msg.msg_id.clone(),24,Some(msg.clone())).await.unwrap());
    }

    #[tokio::test]
    async fn approval_order_holds_later_click_even_before_earlier_worker_and_releases_fifo() {
        let (router,ctx,mut rx,base)=router_with_sender(false).await;
        enable_confirm(&ctx);
        let early=ws_msg("earlier-inbound");
        let later=ws_msg("later-inbound");
        // Persist actual arrival order, process later worker/card first.
        journal_ordered(&router,&early).await;
        journal_ordered(&router,&later).await;
        router.handle_message(later.clone()).await.unwrap();
        click_ordered_card(&router,&later,true).await;
        let route=SessionStore::route_scope_key_for_account(&ctx.session_key_id,&early.scope,GroupIsolation::PerUser);
        assert_eq!(router.pending_queue_len(&route).await,1);
        assert!(router.pop_ready_pending(&route).await.unwrap().is_none());
        assert_eq!(router.in_flight_count(),0);
        let held=router.get_session_lock(&route).await.try_lock_owned().expect("approval hold must not occupy worker/session lock");
        router.handle_message(early.clone()).await.unwrap();
        click_ordered_card(&router,&early,true).await;
        assert_eq!(router.pending_queue_len(&route).await,2);
        assert_eq!(router.pop_ready_pending(&route).await.unwrap().unwrap().msg.msg_id,early.msg_id);
        assert_eq!(router.pop_ready_pending(&route).await.unwrap().unwrap().msg.msg_id,later.msg_id);
        drop(held);
        let frames=drain(&mut rx);
        assert!(frames.iter().any(|f|f.to_string().contains("等待前序任务")));
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn approval_order_denial_or_expiry_unblocks_only_already_approved_later_task() {
        for deny in [true,false] {
            let (router,ctx,mut rx,base)=router_with_sender(false).await;
            enable_confirm(&ctx);
            let early=ws_msg("deny-or-expire-early");
            let later=ws_msg("deny-or-expire-later");
            journal_ordered(&router,&early).await;
            journal_ordered(&router,&later).await;
            router.handle_message(early.clone()).await.unwrap();
            router.handle_message(later.clone()).await.unwrap();
            click_ordered_card(&router,&later,true).await;
            let route=SessionStore::route_scope_key_for_account(&ctx.session_key_id,&early.scope,GroupIsolation::PerUser);
            assert!(router.pop_ready_pending(&route).await.unwrap().is_none());
            let held=router.get_session_lock(&route).await.try_lock_owned().unwrap();
            if deny { click_ordered_card(&router,&early,false).await; }
            else { let id=ordered_card_id(&router,&early).await; router.expire_confirmation(&id).await; }
            let next=router.pop_ready_pending(&route).await.unwrap().unwrap();
            assert_eq!(next.msg.msg_id,later.msg_id);
            let tasks=router.store.task_rows("default",Some(&early.scope),Some(1),1,None).await.unwrap();
            assert_eq!(tasks[0]["status"],if deny {"cancelled"}else{"recoverable"});
            assert!(router.pop_ready_pending(&route).await.unwrap().is_none());
            drop(held); drain(&mut rx);
            let _=std::fs::remove_dir_all(base);
        }
    }

    #[tokio::test]
    async fn approval_order_denial_wakes_scheduler_automatically_without_blocking_another_scope() {
        let (router,ctx,mut rx,base)=router_with_sender(false).await;
        enable_confirm(&ctx);
        let early=ws_msg("wake-blocker");
        let late=ws_msg("wake-later");
        let mut other=ws_msg("wake-other");
        other.scope=ChatScope::Direct{user_id:"bob".into()};
        for m in [&early,&late,&other] {
            journal_ordered(&router,m).await;
            router.handle_message(m.clone()).await.unwrap();
        }
        // No test invocation is allowed to reach a real Orca process. Hold
        // the target's capacity and inspect actual asynchronous admission.
        let target=ctx.orca.runtime_default_terminal().await;
        let held=router.limits.acquire(&router.cfg.dispatch,"another",&target).unwrap();
        click_ordered_card(&router,&late,true).await;
        assert!(!router.store.is_waiting(&late).await.unwrap());
        click_ordered_card(&router,&other,true).await;
        assert!(router.store.is_waiting(&other).await.unwrap(),"different private scope is not blocked");
        click_ordered_card(&router,&early,false).await;
        tokio::time::timeout(Duration::from_secs(2),async {
            while !router.store.is_waiting(&late).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("denial automatically wakes approved successor");
        assert!(router.store.admin_cancel_waiter(2,"default".into()).await.unwrap());
        assert!(router.store.admin_cancel_waiter(3,"default".into()).await.unwrap());
        drop(held);
        assert!(router.wait_in_flight(Duration::from_secs(3)).await);
        drain(&mut rx);
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn approval_order_respects_existing_queue_and_preserves_earliest_when_slots_full() {
        let (router,ctx,mut rx,base)=router_with_sender(false).await;
        enable_confirm(&ctx);
        let messages:Vec<_>=(1..=5).map(|i|ws_msg(&format!("full-approval-{i}"))).collect();
        for m in &messages {
            journal_ordered(&router,m).await;
            router.handle_message(m.clone()).await.unwrap();
        }
        let route=SessionStore::route_scope_key_for_account(&ctx.session_key_id,&messages[0].scope,GroupIsolation::PerUser);
        let held=router.get_session_lock(&route).await.try_lock_owned().unwrap();
        // First task was already approved and queued. Two later tasks fill
        // the queue while #2 is still awaiting confirmation. A late approval
        // must not claim the last slot ahead of the earlier original task.
        for index in [0,3,4] {click_ordered_card(&router,&messages[index],true).await;}
        assert_eq!(router.pending_queue_len(&route).await,3);
        click_ordered_card(&router,&messages[1],true).await;
        assert_eq!(router.pending_queue_len(&route).await,3);
        assert_eq!(router.pop_ready_pending(&route).await.unwrap().unwrap().msg.msg_id,messages[0].msg_id);
        assert_eq!(router.pop_ready_pending(&route).await.unwrap().unwrap().msg.msg_id,messages[1].msg_id);
        // Task #3 is unapproved, so #4 still must not start.
        assert!(router.pop_ready_pending(&route).await.unwrap().is_none());
        let tasks=router.store.task_rows("default",Some(&messages[0].scope),Some(5),1,None).await.unwrap();
        assert_eq!(tasks[0]["status"],"recoverable");
        click_ordered_card(&router,&messages[2],false).await;
        assert_eq!(router.pop_ready_pending(&route).await.unwrap().unwrap().msg.msg_id,messages[3].msg_id);
        drop(held);drain(&mut rx);
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn approval_order_reset_cancels_held_and_unapproved_tasks_and_new_ingress_is_not_blocked() {
        let (router,ctx,mut rx,base)=router_with_sender(false).await;
        enable_confirm(&ctx);
        let early=ws_msg("prior-reset");
        let late=ws_msg("later-reset");
        journal_ordered(&router,&early).await;
        journal_ordered(&router,&late).await;
        router.handle_message(early.clone()).await.unwrap();
        router.handle_message(late.clone()).await.unwrap();
        click_ordered_card(&router,&late,true).await;
        let route=SessionStore::route_scope_key_for_account(&ctx.session_key_id,&early.scope,GroupIsolation::PerUser);
        assert_eq!(router.pending_queue_len(&route).await,1);
        let mut reset=ws_msg("reset-held-approval");
        reset.text="/reset".into();
        router.handle_message(reset).await.unwrap();
        assert_eq!(router.pending_queue_len(&route).await,0);
        assert!(router.confirms.lock().await.entries.is_empty());
        let rows=router.store.task_rows("default",Some(&early.scope),None,1,None).await.unwrap();
        assert!(rows.iter().all(|r|r["status"]=="cancelled"));
        let next=ws_msg("after-reset");
        journal_ordered(&router,&next).await;
        assert_eq!(router.store.ingress_order(&next,GroupIsolation::PerUser).await.unwrap().1,None);
        drain(&mut rx);
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn reset_invalidates_confirmation_card() {
        let (router,ctx,mut rx,base) = router_with_sender(false).await;
        let mut p=ctx.orca.runtime_prefs_snapshot();
        p.safety_mode=crate::config::SafetyMode::Confirm;
        ctx.orca.update_runtime_prefs(p);
        let msg=ws_msg("approval");
        router.store.record_inbound("k".into(),24,Some(msg.clone())).await.unwrap();
        router.handle_message(msg.clone()).await.unwrap();
        let id=router.confirms.lock().await.entries.keys().next().unwrap().clone();
        let mut reset=ws_msg("reset");
        reset.text="/reset".into();
        router.handle_message(reset).await.unwrap();
        router.handle_template_card_event(crate::types::TemplateCardEvent{
            account_id:"default".into(),req_id:"approved".into(),task_id:id.clone(),
            event_key:format!("{CONFIRM_APPROVE_KEY_PREFIX}{id}"),scope:msg.scope.clone(),
            card_type:"button_interaction".into(),
        }).await;
        assert!(router.store.recent_tasks("default",&msg.scope).await.unwrap().contains("已取消"));
        assert!(drain(&mut rx).len()>=2);
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn capacity_release_revalidates_account_before_submitting() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let msg = ws_msg("capacity-change");
        let target = ctx.orca.runtime_default_terminal().await;
        let held = router.limits.acquire(&router.cfg.dispatch,"another",&target).unwrap();
        router.store.record_inbound("key".into(),24,Some(msg.clone())).await.unwrap();
        router.handle_message(msg.clone()).await.unwrap();
        assert!(router.store.is_waiting(&msg).await.unwrap());
        ctx.prefs.write().await.default_terminal = "bot:changed".into();
        drop(held);
        assert!(router.wait_in_flight(Duration::from_secs(3)).await);
        assert!(router.store.recent_tasks(&msg.account_id,&msg.scope).await.unwrap().contains("/resume"));
        assert_eq!(drain(&mut rx).len(),1);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn capacity_wait_is_cancellable_without_starting_orca() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let msg = ws_msg("capacity");
        let target = ctx.orca.runtime_default_terminal().await;
        let _held = router.limits.acquire(&router.cfg.dispatch,"another",&target).unwrap();
        router.store.record_inbound("key".into(),24,Some(msg.clone())).await.unwrap();
        router.handle_message(msg.clone()).await.unwrap();
        assert!(router.store.is_waiting(&msg).await.unwrap());
        let mut cancel = ws_msg("cancel-wait");
        cancel.text = "/cancel 1".into();
        router.handle_message(cancel).await.unwrap();
        assert!(router.wait_in_flight(Duration::from_secs(3)).await);
        let row = router.store.task_rows("default",None,Some(1),1,None).await.unwrap();
        assert_eq!(row[0]["status"],"cancelled");
        assert!(row[0]["started"].is_null());
        assert_eq!(drain(&mut rx).len(),1);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn queued_work_is_not_redirected_after_settings_change() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let msg = ws_msg("bound");
        let key = SessionStore::route_scope_key_for_account(&ctx.session_key_id,&msg.scope,GroupIsolation::PerUser);
        let held = router.get_session_lock(&key).await.lock_owned().await;
        router.store.record_inbound("key".into(),24,Some(msg.clone())).await.unwrap();
        router.handle_message(msg.clone()).await.unwrap();
        assert_eq!(router.pending_queue_len(&key).await,1);
        ctx.prefs.write().await.default_terminal = "bot:another".into();
        drop(held);
        router.schedule_next_pending(&key).await;
        assert!(router.wait_in_flight(Duration::from_secs(3)).await);
        assert!(router.store.recent_tasks(&msg.account_id,&msg.scope).await.unwrap().contains("/resume"));
        assert_eq!(drain(&mut rx).len(),2);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn pending_queue_enqueues_up_to_3_rejects_4th_and_drains() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let scope = ChatScope::Direct { user_id: "u1".into() };
        let route_key = SessionStore::route_scope_key_for_account(
            &ctx.session_key_id,
            &scope,
            GroupIsolation::PerUser,
        );
        // 先占住会话锁，模拟上一轮正在等待 Orca 回复
        let lock = router.get_session_lock(&route_key).await;
        let held = Arc::clone(&lock).try_lock_owned().expect("acquire lock");

        for i in 1..=3 {
            let mut m = ws_msg(&format!("req-{i}"));
            m.msg_id = format!("m-{i}");
            m.scope = scope.clone();
            m.text = format!("补充消息 {i}");
            router.handle_message(m).await.unwrap();
        }
        assert_eq!(router.pending_queue_len(&route_key).await, 3);

        // 第 4 条应被拒绝并返回满队提示
        let mut m4 = ws_msg("req-4");
        m4.msg_id = "m-4".into();
        m4.scope = scope.clone();
        m4.text = "第4条".into();
        router.handle_message(m4).await.unwrap();
        assert_eq!(router.pending_queue_len(&route_key).await, 3);

        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 4);
        assert!(frames[0]["body"]["markdown"]["content"].as_str().unwrap().contains("排第 1 位"));
        assert!(frames[1]["body"]["markdown"]["content"].as_str().unwrap().contains("排第 2 位"));
        assert!(frames[2]["body"]["markdown"]["content"].as_str().unwrap().contains("排第 3 位"));
        assert_eq!(frames[3]["body"]["markdown"]["content"].as_str().unwrap(), SESSION_QUEUE_FULL_REPLY);

        // 确认入队消息已清除原 req_id，避免后续回复复用已结束的回执 req_id
        let popped = router.pop_pending(&route_key).await.expect("pop first");
        assert!(popped.msg.req_id.is_none());
        assert_eq!(popped.msg.text, "补充消息 1");
        assert_eq!(router.pending_queue_len(&route_key).await, 2);

        // 释放锁并触发自动排空（将剩余 2 条改为空文本使排空可瞬间完成而不依赖外部 Orca）
        let _ = router.clear_pending_queue(&route_key).await;
        let mut empty_m = ws_msg("req-drain");
        empty_m.scope = scope.clone();
        empty_m.text = "   ".into();
        router.enqueue_pending(&route_key, empty_m).await.unwrap();
        drop(held);
        router.schedule_next_pending(&route_key).await;
        assert!(router.wait_in_flight(Duration::from_secs(2)).await);
        assert_eq!(router.pending_queue_len(&route_key).await, 0);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn stop_command_bumps_generation_clears_queue_and_preserves_history() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let scope = ChatScope::Direct { user_id: "u-stop".into() };
        let route_key = SessionStore::route_scope_key_for_account(
            &ctx.session_key_id,
            &scope,
            GroupIsolation::PerUser,
        );
        let alias = router.current_bot_alias(&route_key).await;
        let session_key = SessionStore::build_session_key_for_account(
            &ctx.session_key_id,
            &scope,
            GroupIsolation::PerUser,
            &alias,
        );
        // 写入已有会话与历史消息
        let sess = router
            .store
            .get_or_create_session(session_key.clone(), alias.clone(), "active".into())
            .await
            .unwrap();
        router
            .store
            .append_message(session_key.clone(), "user".into(), "历史问题".into(), None, true)
            .await
            .unwrap();
        let gen_before = router.current_session_generation(&session_key).await;

        // 模拟会话忙 + 排队 2 条
        let lock = router.get_session_lock(&route_key).await;
        let _held = Arc::clone(&lock).try_lock_owned().unwrap();
        for i in 1..=2 {
            let mut m = ws_msg(&format!("q-{i}"));
            m.scope = scope.clone();
            m.text = format!("queued {i}");
            router.enqueue_pending(&route_key, m).await.unwrap();
        }

        // 发送 /stop（在拿锁之前即可生效）
        let mut stop_msg = ws_msg("req-stop");
        stop_msg.scope = scope.clone();
        stop_msg.text = "/stop".into();
        router.handle_message(stop_msg).await.unwrap();

        // 代际递增（作废在途回复）、排队消息保留，但历史与 orca_session_id 保留
        assert!(router.current_session_generation(&session_key).await > gen_before);
        assert_eq!(router.pending_queue_len(&route_key).await, 2);
        let after_sess = router
            .store
            .get_or_create_session(session_key.clone(), alias, "active".into())
            .await
            .unwrap();
        assert_eq!(after_sess.orca_session_id, sess.orca_session_id);
        assert_eq!(router.store.message_count(session_key).await.unwrap(), 1);

        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        let reply = frames[0]["body"]["markdown"]["content"].as_str().unwrap();
        assert!(reply.contains("尚未确认 Orca 已停止"));
        assert!(reply.contains("2 条"));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn unsupported_msgtype_replies_in_dm_and_silent_in_unmentioned_group() {
        let (router, _ctx, mut rx, base) = router_with_sender(false).await;

        // 1. 私聊收到不支持类型：应回复友好提示
        let mut dm = ws_msg("req-unsup-dm");
        dm.text = String::new();
        dm.unsupported_msg_type = Some("video".into());
        router.handle_message(dm).await.unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert!(frames[0]["body"]["markdown"]["content"].as_str().unwrap().contains("video"));

        // 2. 群聊未 @ 机器人且为 MentionOnly：绝不乱回
        let mut grp = ws_msg("req-unsup-grp");
        grp.mentioned = false;
        grp.scope = ChatScope::Group {
            chat_id: "g-1".into(),
            user_id: "u1".into(),
        };
        grp.text = String::new();
        grp.unsupported_msg_type = Some("location".into());
        router.handle_message(grp).await.unwrap();
        assert!(drain(&mut rx).is_empty(), "群聊未 @ 时不应回复不支持消息类型提示");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn whitelist_allows_and_blocks_direct_and_group_messages() {
        let (router, _ctx, mut rx, base) = router_with_sender(false).await;

        // 配置白名单：仅允许 alice 和 chat-ok
        let mut prefs = router.runtime_prefs().await;
        prefs.allowed_users = vec!["alice".into()];
        prefs.allowed_chats = vec!["chat-ok".into()];
        router.apply_runtime_prefs(prefs).await;

        // 未授权私聊被拦截
        let mut m_bob = ws_msg("req-bob");
        m_bob.scope = ChatScope::Direct { user_id: "bob".into() };
        m_bob.text = "/help".into();
        router.handle_message(m_bob).await.unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["body"]["markdown"]["content"].as_str().unwrap(), WHITELIST_DENIED_DIRECT);

        // 授权私聊放行（/help 正常返回）
        let mut m_alice = ws_msg("req-alice");
        m_alice.scope = ChatScope::Direct { user_id: "alice".into() };
        m_alice.text = "/help".into();
        router.handle_message(m_alice).await.unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert!(frames[0]["body"]["markdown"]["content"].as_str().unwrap().contains("/stop"));

        // 未授权群聊被拦截（即便用户是 alice）
        let mut g_bad = ws_msg("req-gbad");
        g_bad.scope = ChatScope::Group { chat_id: "chat-other".into(), user_id: "alice".into() };
        g_bad.text = "/help".into();
        router.handle_message(g_bad).await.unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["body"]["markdown"]["content"].as_str().unwrap(), WHITELIST_DENIED_GROUP);

        // 授权群聊 + 授权用户放行
        let mut g_ok = ws_msg("req-gok");
        g_ok.scope = ChatScope::Group { chat_id: "chat-ok".into(), user_id: "alice".into() };
        g_ok.text = "/help".into();
        router.handle_message(g_ok).await.unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert!(frames[0]["body"]["markdown"]["content"].as_str().unwrap().contains("支持指令"));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn stop_card_registry_lifecycle_and_cap_pruning() {
        let mut reg = StopCardRegistry::default();
        reg.register(
            "stop-1".into(),
            1,
            "main".into(),
            "rk-1".into(),
            "sk-1".into(),
            "bot:OrcaMac".into(),
        );
        assert_eq!(reg.len(), 1);
        // 第一次点击命中并置为 completed
        let hit = reg.take_active_for_stop("stop-1").expect("first stop should hit");
        assert_eq!(hit.session_key, "sk-1");
        assert_eq!(hit.target, "bot:OrcaMac");
        // 重复点击返回 None
        assert!(reg.take_active_for_stop("stop-1").is_none());

        // 写入超过上限时优先回收已完成条目，且总容量不超过 STOP_CARD_REGISTRY_CAP
        for i in 0..(STOP_CARD_REGISTRY_CAP + 20) {
            let tid = format!("stop-fill-{i}");
            reg.register(
                tid.clone(),
                (i + 2) as i64,
                "main".into(),
                format!("rk-{i}"),
                format!("sk-{i}"),
                "bot:OrcaMac".into(),
            );
            if i < 50 {
                reg.mark_completed(&tid);
            }
        }
        assert_eq!(reg.len(), STOP_CARD_REGISTRY_CAP);
        // 最早完成的 stop-1 与 stop-fill-0 已被优先回收
        assert!(reg.take_active_for_stop("stop-fill-0").is_none());
        // 最新的仍活跃
        assert!(reg.take_active_for_stop(&format!("stop-fill-{}", STOP_CARD_REGISTRY_CAP + 19)).is_some());
    }

    #[tokio::test]
    async fn template_card_stop_event_requests_exact_local_stop_without_generation_bump() {
        let (router, _ctx, mut rx, base) = router_with_sender(true).await;
        let scope = ChatScope::Direct { user_id: "u1".into() };
        let route_key = SessionStore::route_scope_key_for_account("default", &scope, GroupIsolation::PerUser);
        let session_key = SessionStore::build_session_key_for_account("default", &scope, GroupIsolation::PerUser, "default");
        let gen_before = router.current_session_generation(&session_key).await;

        // 预置排队消息与活跃停止卡片
        let mut qm = ws_msg("q-1");
        qm.scope = scope.clone();
        router.enqueue_pending(&route_key, qm).await.unwrap();
        let mut active = ws_msg("active-stop-test");
        active.scope = scope.clone();
        router.store.record_inbound("active-stop-test".into(),24,Some(active.clone())).await.unwrap();
        router.store.task_state(&active,crate::session::TaskState::Running).await.unwrap();
        // A mismatched fixture target prevents the stop worker from contacting any live CLI.
        router.store.begin_run(&active,"fixture-not-real".into(),session_key.clone(),"fixture".into()).await.unwrap();
        let run_id=router.store.active_task("default",&session_key).await.unwrap().unwrap();
        {
            let db=rusqlite::Connection::open(base.join("bridge.db")).unwrap();
            db.execute("UPDATE task_runs SET subject='legacy-fixture-subject',request_id='legacy-fixture-request',
                direct_session='legacy-fixture-session' WHERE task=?1",[run_id]).unwrap();
        }
        router.stop_cards.lock().await.register(
            "stop-live-1".into(),
            run_id,
            "default".into(),
            route_key.clone(),
            session_key.clone(),
            "bot:OrcaMac".into(),
        );

        let ev = crate::types::TemplateCardEvent {
            account_id: "default".into(),
            req_id: "cb-req-1".into(),
            task_id: "stop-live-1".into(),
            event_key: STOP_TASK_EVENT_KEY.into(),
            scope: scope.clone(),
            card_type: "button_interaction".into(),
        };
        router.handle_template_card_event(ev.clone()).await;

        assert_eq!(router.current_session_generation(&session_key).await,gen_before);
        assert!(router.store.local_stop_requested(&active).await.unwrap());
        assert_eq!(router.pending_queue_len(&route_key).await, 1);
        let frames: Vec<_> = drain(&mut rx).into_iter().filter(|frame| frame["cmd"]=="aibot_respond_update_msg").collect();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["cmd"], "aibot_respond_update_msg");
        assert_eq!(frames[0]["headers"]["req_id"], "cb-req-1");
        assert_eq!(frames[0]["body"]["response_type"], "update_template_card");
        assert_eq!(frames[0]["body"]["template_card"]["main_title"]["title"], "⏹ 已请求停止回传");
        assert!(frames[0]["body"]["template_card"]["main_title"]["desc"].as_str().unwrap().contains("Orca 可能仍在执行"));

        // 第二次点击同一已停止卡片：回复「该任务已结束」
        let mut ev2 = ev;
        ev2.req_id = "cb-req-2".into();
        router.handle_template_card_event(ev2).await;
        let frames2: Vec<_> = drain(&mut rx).into_iter().filter(|frame| frame["cmd"]=="aibot_respond_update_msg").collect();
        assert_eq!(frames2.len(), 1);
        assert_eq!(frames2[0]["headers"]["req_id"], "cb-req-2");
        assert_eq!(frames2[0]["body"]["template_card"]["main_title"]["title"], "ℹ️ 该卡片已失效");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[derive(Default)]
    struct StopReadCli {
        calls:std::sync::Mutex<Vec<Vec<String>>>,
        done:std::sync::atomic::AtomicBool,
    }
    impl crate::transport::CliRunner for StopReadCli {
        fn run<'a>(&'a self,_program:&'a str,args:&'a [String],_env:&'a [(&'a str,&'a str)],_timeout:Duration)
            -> futures_util::future::BoxFuture<'a,std::io::Result<crate::transport::CommandOutput>> {
            self.calls.lock().unwrap().push(args.to_vec());
            let read=args.get(1).is_some_and(|s|s=="read");
            assert_eq!(args.first().map(String::as_str),Some("agent"),"no real or target-level stop expected");
            assert!(read || args.get(1).is_some_and(|s|s=="wait"),"only read-only Orca CLI allowed");
            let status=if self.done.load(std::sync::atomic::Ordering::Relaxed) {"done"}else{"timed_out"};
            let stdout=if read {r#"{"ok":true,"result":{"entries":[]}}"#.to_string()}
                else {format!(r#"{{"ok":true,"result":{{"status":"{status}","outcome":"success"}}}}"#)};
            Box::pin(async move {Ok(crate::transport::CommandOutput{
                status_code:Some(0),success:true,stdout:stdout.into_bytes(),stderr:Vec::new()
            })})
        }
    }

    #[tokio::test]
    async fn scoped_stop_command_rejects_stale_wrong_scope_and_finalizing_ids_and_uses_read_only_fence() {
        let (router,ctx,mut rx,base)=router_with_sender(false).await;
        let mock=Arc::new(StopReadCli::default());
        router.accounts.write().await.get_mut("default").unwrap().orca=ctx.orca.clone().with_cli_runner(mock.clone());
        let scope=ChatScope::Direct{user_id:"alice".into()};
        let alias="default";
        let session=SessionStore::build_session_key_for_account(&ctx.session_key_id,&scope,GroupIsolation::PerUser,alias);
        let old=ws_msg("scoped-old");
        journal_ordered(&router,&old).await;
        router.store.task_state(&old,crate::session::TaskState::Running).await.unwrap();
        router.store.begin_run(&old,"fixture".into(),session.clone(),"fixture".into()).await.unwrap();
        let old_id=router.store.task_number(&old).await.unwrap().unwrap();
        router.store.task_state(&old,crate::session::TaskState::Delivered).await.unwrap();
        let new=ws_msg("scoped-new");
        journal_ordered(&router,&new).await;
        router.store.task_state(&new,crate::session::TaskState::Running).await.unwrap();
        router.store.begin_run(&new,"fixture".into(),session.clone(),"fixture".into()).await.unwrap();
        let new_id=router.store.task_number(&new).await.unwrap().unwrap();
        {
            let db=rusqlite::Connection::open(base.join("bridge.db")).unwrap();
            db.execute("UPDATE task_runs SET subject='scoped-subject',request_id='exact-request',
                direct_session='exact-session' WHERE task=?1",[new_id]).unwrap();
        }
        let gen=router.current_session_generation(&session).await;
        let mut stale=ws_msg("scoped-stale-command");stale.text=format!("/stop {old_id}");
        router.handle_message(stale).await.unwrap();
        assert!(!router.store.local_stop_requested(&new).await.unwrap());
        let mut foreign=ws_msg("scoped-foreign");foreign.text=format!("/stop #{new_id}");
        foreign.scope=ChatScope::Direct{user_id:"mallory".into()};
        router.handle_message(foreign).await.unwrap();
        assert!(!router.store.local_stop_requested(&new).await.unwrap());
        assert_eq!(router.current_session_generation(&session).await,gen);
        assert!(mock.calls.lock().unwrap().is_empty());
        let mut progress=ws_msg("progress-control");progress.text=format!("/progress {new_id}");
        router.handle_message(progress).await.unwrap();
        assert!(drain(&mut rx).iter().any(|f|f.to_string().contains(&format!("/stop {new_id}"))));
        assert!(router.store.reserve_self_heal(&new).await.unwrap());
        assert!(!router.store.reserve_self_heal(&new).await.unwrap());
        assert!(!router.store.request_local_stop("default",&scope,&session,new_id).await.unwrap());
        assert!(!router.store.local_stop_requested(&new).await.unwrap());
        router.store.release_self_heal(&new).await.unwrap();
        let mut valid=ws_msg("scoped-valid");valid.text=format!("/stop #{new_id}");
        router.handle_message(valid).await.unwrap();
        assert!(router.store.local_stop_requested(&new).await.unwrap());
        assert_eq!(router.current_session_generation(&session).await,gen);
        assert!(!router.store.claim_reply_finalization(&new).await.unwrap());
        assert!(!router.store.reserve_self_heal(&new).await.unwrap());
        assert_eq!(router.blocking_local_stop("fixture",&session).await.unwrap(),Some(new_id));
        assert!(mock.calls.lock().unwrap().iter().all(|args|args.get(1).is_some_and(|s|s=="read")));
        router.store.task_state(&new,crate::session::TaskState::Unknown).await.unwrap();
        assert_eq!(router.blocking_local_stop("fixture",&session).await.unwrap(),Some(new_id));
        mock.done.store(true,std::sync::atomic::Ordering::Relaxed);
        assert_eq!(router.blocking_local_stop("fixture",&session).await.unwrap(),None);
        assert!(mock.calls.lock().unwrap().iter().filter(|args|args.get(1).is_some_and(|s|s=="wait")).all(|args|args.get(2).is_some_and(|s|s=="exact-request")));
        assert!(!router.store.local_stop_requested(&new).await.unwrap());

        let finishing=ws_msg("scoped-finishing");
        journal_ordered(&router,&finishing).await;
        router.store.task_state(&finishing,crate::session::TaskState::Running).await.unwrap();
        router.store.begin_run(&finishing,"fixture".into(),session.clone(),"fixture".into()).await.unwrap();
        let id=router.store.task_number(&finishing).await.unwrap().unwrap();
        {
            let db=rusqlite::Connection::open(base.join("bridge.db")).unwrap();
            db.execute("UPDATE task_runs SET subject='finishing-subject',request_id='finishing-request',
                direct_session='exact-session' WHERE task=?1",[id]).unwrap();
        }
        assert!(router.store.claim_reply_finalization(&finishing).await.unwrap());
        let mut stop=ws_msg("scoped-finishing-command");stop.text=format!("/stop {id}");
        router.handle_message(stop).await.unwrap();
        assert!(!router.store.local_stop_requested(&finishing).await.unwrap());
        assert_eq!(router.current_session_generation(&session).await,gen);
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn old_stop_card_cannot_stop_new_task_in_same_session() {
        let (router, _ctx, mut rx, base) = router_with_sender(true).await;
        let scope=ChatScope::Direct{user_id:"u1".into()};
        let route_key=SessionStore::route_scope_key_for_account("default",&scope,GroupIsolation::PerUser);
        let session_key=SessionStore::build_session_key_for_account("default",&scope,GroupIsolation::PerUser,"default");
        let mut old=ws_msg("old-stop");
        old.scope=scope.clone();
        router.store.record_inbound("old-stop".into(),24,Some(old.clone())).await.unwrap();
        router.store.task_state(&old,crate::session::TaskState::Running).await.unwrap();
        router.store.begin_run(&old,"fixture".into(),session_key.clone(),"fixture".into()).await.unwrap();
        let old_id=router.store.active_task("default",&session_key).await.unwrap().unwrap();
        // Deliberately leave the stale registry entry active before the next task.
        router.stop_cards.lock().await.register("stop-old".into(),old_id,"default".into(),route_key,session_key.clone(),"fixture".into());
        router.store.task_state(&old,crate::session::TaskState::Delivered).await.unwrap();
        let mut new=ws_msg("new-stop");
        new.scope=scope.clone();
        router.store.record_inbound("new-stop".into(),24,Some(new.clone())).await.unwrap();
        router.store.task_state(&new,crate::session::TaskState::Running).await.unwrap();
        router.store.begin_run(&new,"fixture".into(),session_key.clone(),"fixture".into()).await.unwrap();
        let new_id=router.store.active_task("default",&session_key).await.unwrap().unwrap();
        assert_ne!(old_id,new_id);
        let gen=router.current_session_generation(&session_key).await;
        router.handle_template_card_event(crate::types::TemplateCardEvent{
            account_id:"default".into(),req_id:"old-card-click".into(),task_id:"stop-old".into(),
            event_key:STOP_TASK_EVENT_KEY.into(),scope,card_type:"button_interaction".into(),
        }).await;
        assert_eq!(router.current_session_generation(&session_key).await,gen);
        assert_eq!(router.store.active_task("default",&session_key).await.unwrap(),Some(new_id));
        let frames=drain(&mut rx);
        assert_eq!(frames.len(),1);
        assert_eq!(frames[0]["body"]["template_card"]["button_list"][0]["key"],STOP_TASK_DONE_KEY);
        let _=std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn template_card_stop_event_respects_whitelist() {
        let (router, ctx, mut rx, base) = router_with_sender(true).await;
        {
            let mut prefs = ctx.prefs.write().await;
            prefs.allowed_users = vec!["alice".into()];
        }
        router.stop_cards.lock().await.register(
            "stop-wl-1".into(),
            1,
            "default".into(),
            "rk-wl".into(),
            "sk-wl".into(),
            "bot:OrcaMac".into(),
        );
        let gen_before = router.current_session_generation("sk-wl").await;
        let ev = crate::types::TemplateCardEvent {
            account_id: "default".into(),
            req_id: "cb-wl-1".into(),
            task_id: "stop-wl-1".into(),
            event_key: STOP_TASK_EVENT_KEY.into(),
            scope: ChatScope::Direct { user_id: "mallory".into() },
            card_type: "button_interaction".into(),
        };
        router.handle_template_card_event(ev).await;

        // 未授权用户不应递增代际或消费停止卡片
        assert_eq!(router.current_session_generation("sk-wl").await, gen_before);
        assert!(router.stop_cards.lock().await.take_active_for_stop("stop-wl-1").is_some());
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["cmd"], "aibot_respond_update_msg");
        assert_eq!(frames[0]["body"]["template_card"]["main_title"]["title"], "⛔ 无权操作");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn followup_click_on_expired_registry_returns_stale_card() {
        let (router, _ctx, mut rx, base) = router_with_sender(true).await;
        // 未登记任何 followup，点击应返回「已失效」卡，不触发 turn
        let ev = crate::types::TemplateCardEvent {
            account_id: "default".into(),
            req_id: "cb-fu-1".into(),
            task_id: "followup-task-1".into(),
            event_key: "followup:task-1:0".into(),
            scope: ChatScope::Direct { user_id: "alice".into() },
            card_type: "button_interaction".into(),
        };
        router.handle_template_card_event(ev).await;
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["cmd"], "aibot_respond_update_msg");
        assert_eq!(frames[0]["body"]["template_card"]["main_title"]["title"], "ℹ️ 已失效");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn followup_registry_register_and_take_roundtrip() {
        let mut reg = FollowupRegistry::default();
        let items = vec!["查 CPU".into(), "看内存".into()];
        reg.register_batch(
            "task-9",
            "default".into(),
            &items,
            ChatScope::Direct { user_id: "alice".into() },
        );
        let e = reg.take("followup:task-9:1").unwrap();
        assert_eq!(e.question, "看内存");
        assert_eq!(e.account_id, "default");
        // 已消费后再取返回 None
        assert!(reg.take("followup:task-9:1").is_none());
        // 序号 0 仍可消费
        assert!(reg.take("followup:task-9:0").is_some());
    }

    #[test]
    fn confirm_registry_register_and_take_roundtrip() {
        let mut reg = ConfirmRegistry::default();
        let mut msg = ws_msg("c-1");
        msg.text = "删除生产数据".into();
        reg.register("confirm-1".into(), "default".into(), msg);
        let scope = reg.entries["confirm-1"].msg.scope.clone();
        assert!(reg.consume("confirm-1", "other", &scope).is_none());
        assert!(reg.consume("confirm-1", "default", &crate::types::ChatScope::Direct { user_id: "stranger".into() }).is_none());
        let e = reg.consume("confirm-1", "default", &scope).unwrap();
        assert_eq!(e.msg.text, "删除生产数据");
        assert_eq!(e.account_id, "default");
        // 已消费后再取返回 None
        assert!(reg.take("confirm-1").is_none());
    }

    #[test]
    fn whitelist_deny_takes_precedence_over_allow() {
        use crate::types::ChatScope;
        let scope = ChatScope::Direct { user_id: "alice".into() };
        // 空列表 → 放行
        assert!(check_whitelist(&scope, &[], &[], &[], &[]).is_none());
        // 白名单命中 → 放行
        assert!(check_whitelist(&scope, &["alice".into()], &[], &[], &[]).is_none());
        // 黑名单命中 → 拒绝（即使白名单也命中）
        assert!(check_whitelist(&scope, &["alice".into()], &[], &["alice".into()], &[]).is_some());
        // 群聊黑名单
        let group = ChatScope::Group { chat_id: "room-1".into(), user_id: "bob".into() };
        assert!(check_whitelist(&group, &[], &[], &[], &["room-1".into()]).is_some());
        // 非命中用户 → 白名单拒绝
        assert!(check_whitelist(&scope, &["bob".into()], &[], &[], &[]).is_some());
    }

    #[test]
    fn completion_dedup_suppresses_duplicate_within_window() {
        let dedup = std::sync::Mutex::new(HashMap::new());
        let body = "任务已完成，共修改 3 个文件";
        // 未记录前不抑制
        assert!(!completion_recently_sent(&dedup, "default", "sk-1", body));
        // 记录一次成功后，30 秒内相同正文应抑制
        record_completion_sent(&dedup, "default", "sk-1", body);
        assert!(completion_recently_sent(&dedup, "default", "sk-1", body));
        // 不同正文不抑制
        assert!(!completion_recently_sent(&dedup, "default", "sk-1", "任务失败：编译错误"));
        // 不同会话相同正文不抑制（key 含 session_key）
        assert!(!completion_recently_sent(&dedup, "default", "sk-2", body));
        // 空白正文不参与去重
        assert!(!completion_recently_sent(&dedup, "default", "sk-1", "   "));
    }

    // ---------- 流式进度内联 /stop 提示（替代独立停止按钮卡片） ----------

    #[test]
    fn stop_progress_hint_is_appended_once_and_final_reply_has_none() {
        let hinted = with_stop_progress_hint("⏳ 正在执行工具 `write_file`（1/3 步）");
        assert!(hinted.ends_with(STOP_PROGRESS_HINT));
        assert!(hinted.contains("- `/stop 编号` 停止已关联的本机直投任务回传"));
        assert!(!hinted.contains("`/stop`"));
        assert!(!hinted.contains("<font"), "{hinted}");
        assert!(!hinted.contains("</font>"), "{hinted}");
        assert!(!STOP_PROGRESS_HINT.contains("<font"), "{STOP_PROGRESS_HINT}");
        assert!(!STOP_PROGRESS_HINT.contains("</font>"), "{STOP_PROGRESS_HINT}");
        // 幂等：重复追加不会出现两行提示
        assert_eq!(with_stop_progress_hint(&hinted), hinted);
        let fin = crate::orca::render_final_reply("最终正文", &[], None, Duration::from_secs(3));
        assert!(!fin.contains("/stop"), "{fin}");
        assert!(!STOPPED_STREAM_TEXT.contains("/stop"));
    }

    #[test]
    fn scoped_task_controls_have_one_command_per_line_and_no_generic_fallback() {
        let ack = "⏳ Orca Bot：`wecom-bridge-no2` **正在处理** · 完成后自动回传";
        let expected = format!("{ack}\n\n🔶 **任务 #17**\n- `/progress 17` 查看进度\n- `/stop 17` 停止回传\n\n{TASK_STOP_CAUTION}");
        let bound = with_task_controls(ack, Some(17), true);
        assert_eq!(bound, expected);
        assert_eq!(with_stop_progress_hint(&bound), bound);
        let unbound = with_task_controls(ack, Some(17), false);
        assert!(unbound.contains("\n- `/progress 17` 查看进度"));
        assert!(!unbound.contains("/stop"));
        assert_eq!(with_stop_progress_hint(&unbound), unbound);
        let generic = with_task_controls(ack, None, false);
        assert!(generic.contains("\n- `/tasks` 查看任务编号\n- `/stop 编号`"));
        assert_eq!(with_stop_progress_hint(&generic), generic);
    }

    #[tokio::test]
    async fn streaming_progress_carries_inline_stop_hint_and_final_reply_drops_it() {
        let (router, ctx, mut rx, base) = router_with_sender(true).await;
        let msg = ws_msg("req-hint");

        router.send_progress_ack(&ctx, &msg, "st-hint", "🤔 正在思考…").await;
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["body"]["msgtype"], "stream");
        assert_eq!(frames[0]["body"]["stream"]["finish"], false);
        let content = frames[0]["body"]["stream"]["content"].as_str().unwrap().to_string();
        assert!(content.starts_with("🤔 正在思考…"), "{content}");
        assert!(content.ends_with(STOP_PROGRESS_HINT), "{content}");
        assert!(!content.contains("<font"), "{content}");
        assert!(!content.contains("</font>"), "{content}");

        // 异步 pending 占位同样附带提示
        let pending = OutgoingMessage {
            text: "已投递至 Orca 目标，正在协作处理。".to_string(),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing(&ctx, &msg, "st-hint", true, &pending, true)
            .await
            .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["body"]["stream"]["finish"], false);
        let pending_content = frames[0]["body"]["stream"]["content"].as_str().unwrap();
        assert!(pending_content.ends_with(STOP_PROGRESS_HINT));
        assert!(!pending_content.contains("<font"), "{pending_content}");
        assert!(!pending_content.contains("</font>"), "{pending_content}");

        // 最终回复 finish=true 整体替换进度文本，不含 /stop 提示
        let out = OutgoingMessage {
            text: "最终答复".to_string(),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing(&ctx, &msg, "st-hint", true, &out, false)
            .await
            .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["body"]["stream"]["finish"], true);
        assert_eq!(frames[0]["body"]["stream"]["content"], "最终答复");

        // 全程不再主动发送独立的停止按钮模板卡片
        assert!(frames.iter().all(|f| f["body"]["msgtype"] != "template_card"));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn router_no_longer_sends_standalone_stop_template_card() {
        let src = include_str!("router.rs");
        let needle = ["build_stop", "_button_card("].concat();
        assert!(!src.contains(&needle), "router 不应再发送独立停止按钮卡片");
    }

    #[tokio::test]
    async fn progress_bubble_keeps_orca_receipt_notice_until_final_reply() {
        let (router, ctx, mut rx, base) = router_with_sender(true).await;
        let msg = ws_msg("req-notice");
        let notice = "A's Home chat stopped at its usage limit, so this is queued there and has not started.";
        let pending = OutgoingMessage {
            text: crate::orca::append_receipt_notice("已投递至 Orca 目标 `bot:A`，正在协作处理，结果稍后推送。", notice),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing(&ctx, &msg, "st-notice", false, &pending, true)
            .await
            .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["body"]["stream"]["finish"], false);
        let content = frames[0]["body"]["stream"]["content"].as_str().unwrap().to_string();
        let ack_pos = content.find("已投递至 Orca 目标").expect("投递文案");
        let notice_pos = content.find("⚠️ **Orca 提示：**").expect("Orca 提示");
        let stop_pos = content.find(STOP_PROGRESS_HINT.trim_start()).expect("/stop 提示");
        assert!(ack_pos < notice_pos && notice_pos < stop_pos, "{content}");
        assert!(content.contains(notice), "{content}");
        assert!(!content.contains("<font"), "{content}");
        assert!(!content.contains("</font>"), "{content}");
        let preserved = crate::orca::receipt_notice_line(&pending.text).expect("步骤刷新应保留 Orca 提示");
        assert_eq!(preserved, format!("⚠️ **Orca 提示：**{notice}"));
        let refreshed = with_stop_progress_hint(&format!("⏳ 正在执行工具 `write_file`（1/3 步）\n\n{preserved}"));
        assert!(refreshed.contains(&preserved), "{refreshed}");
        assert!(refreshed.ends_with(STOP_PROGRESS_HINT), "{refreshed}");
        assert!(!preserved.contains("<font"), "{preserved}");
        assert!(!preserved.contains("</font>"), "{preserved}");
        assert!(!refreshed.contains("<font"), "{refreshed}");
        assert!(!refreshed.contains("</font>"), "{refreshed}");

        let out = OutgoingMessage {
            text: "最终答复".to_string(),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing(&ctx, &msg, "st-notice", true, &out, false)
            .await
            .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["body"]["stream"]["finish"], true);
        assert_eq!(frames[0]["body"]["stream"]["content"], "最终答复");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn non_streaming_async_ack_still_delivers_orca_receipt_notice() {
        let (router, ctx, mut rx, base) = router_with_sender(false).await;
        let msg = ws_msg("req-notice-ns");
        let plain = OutgoingMessage {
            text: with_task_controls("已投递至 Orca 目标 `bot:A`，正在协作处理，结果稍后推送。",Some(12),true),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing_with_controls(&ctx, &msg, "st-ns", false, &plain, true, true)
            .await
            .unwrap();
        let ack=drain(&mut rx);
        assert_eq!(ack.len(),1);
        assert_eq!(ack[0]["cmd"],"aibot_send_msg");
        assert!(ack[0].to_string().contains("/stop 12"));
        assert!(ack[0].to_string().contains("/progress 12"));
        assert_ne!(ack[0]["body"]["msgtype"],"template_card");
        assert_eq!(ack[0]["body"]["markdown"]["content"], plain.text);
        assert!(plain.text.contains("\n- `/progress 12` 查看进度\n- `/stop 12` 停止回传\n\n"));

        let noticed = OutgoingMessage {
            text: crate::orca::append_receipt_notice(&plain.text, "A's Home chat stopped at its usage limit."),
            attachments: Vec::new(),
        };
        router
            .deliver_outgoing_with_controls(&ctx, &msg, "st-ns", false, &noticed, true, true)
            .await
            .unwrap();
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["cmd"], "aibot_send_msg");
        let body = frames[0].to_string();
        assert!(body.contains("⚠️ **Orca 提示：**A's Home chat stopped at its usage limit."), "{body}");
        assert!(!body.contains("<font"), "{body}");
        assert!(!body.contains("</font>"), "{body}");
        assert!(body.contains("/stop 12"), "{body}");
        assert!(!body.contains("`/stop`"), "{body}");

        let _ = std::fs::remove_dir_all(&base);
    }
}

#[cfg(test)]
mod followup_tests {
    use super::*;
    use crate::orca::parse_inbox_messages;
    use crate::types::ChatScope;
    use serde_json::{json, Value};
    use tokio::sync::mpsc;

    fn direct() -> ChatScope {
        ChatScope::Direct {
            user_id: "alice".into(),
        }
    }

    async fn setup() -> (
        BridgeRouter,
        AccountContext,
        mpsc::Receiver<String>,
        std::path::PathBuf,
    ) {
        let (router, base) = super::tests::test_router().await;
        let sender = WsBotSender::new(true);
        let (tx, rx) = mpsc::channel::<String>(32);
        sender.set_channel_for_test(Some(tx)).await;
        router
            .accounts
            .write()
            .await
            .get_mut("default")
            .unwrap()
            .ws_sender = Some(sender);
        let ctx = router.account_context("default").await.unwrap();
        (router, ctx, rx, base)
    }

    async fn register(
        router: &BridgeRouter,
        scope: &ChatScope,
        session: &str,
        subject: &str,
    ) -> InFlightSubjectGuard {
        router
            .store
            .get_or_create_session(session.into(), "bot:DSH".into(), "bot:DSH".into())
            .await
            .unwrap();
        router
            .register_reply_route(
                "default",
                scope,
                session,
                "bot:DSH",
                subject,
                Some(&format!("req-{subject}")),
                Some("term-bridge"),
                None,
            )
            .await
    }

    fn msg(id: &str, seq: i64, subject: &str, body: &str) -> Value {
        json!({
            "id": id,
            "sequence": seq,
            "from_handle": "orca_session_id:dsh on remote",
            "to_handle": "term-bridge",
            "subject": format!("Re: {subject}"),
            "thread_id": format!("req-{subject}"),
            "type": "status",
            "body": body,
            "payload": "{\"botAnswer\":{}}"
        })
    }

    fn parsed(items: Vec<Value>) -> Vec<crate::orca::InboxMessage> {
        parse_inbox_messages(&json!({"ok": true, "result": {"messages": items}}).to_string())
    }

    fn drain(rx: &mut mpsc::Receiver<String>) -> Vec<Value> {
        let mut out = Vec::new();
        while let Ok(p) = rx.try_recv() {
            out.push(serde_json::from_str(&p).unwrap());
        }
        out
    }

    #[cfg(unix)]
    async fn install_fake_cli(router: &BridgeRouter, ctx: &AccountContext, base: &std::path::Path) {
        use std::os::unix::fs::PermissionsExt;
        let script = base.join("fake-orca");
        let content = [
            "#!/bin/sh".to_string(),
            format!("echo invoked >> '{0}/calls'", base.display()),
            format!("echo \"$@\" >> '{0}/calls'", base.display()),
            format!("cat '{0}/inbox.json'", base.display()),
            String::new(),
        ]
        .join(&char::from(10u8).to_string());
        std::fs::write(&script, content).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(base.join("inbox.json"), r#"{"result":{"messages":[]}}"#).unwrap();
        let mut cfg = router.cfg.orca.clone();
        cfg.cli_bin = script.display().to_string();
        cfg.orchestration_from = "term-bridge".into();
        let _ = ctx;
        router
            .accounts
            .write()
            .await
            .get_mut("default")
            .unwrap()
            .orca = OrcaClient::new(cfg).unwrap();
    }

    #[tokio::test]
    async fn followup_matches_normalized_subject_and_thread() {
        use crate::session::normalize_orca_subject;
        assert_eq!(
            normalize_orca_subject("  re: RE: Fwd: fw: wecom-a1  "),
            "wecom-a1"
        );
        assert_eq!(normalize_orca_subject("Reply wecom-a1"), "Reply wecom-a1");

        let (router, _ctx, _rx, base) = setup().await;
        drop(register(&router, &direct(), "s-a", "wecom-a1").await);
        let other = ChatScope::Group {
            chat_id: "room-1".into(),
            user_id: "bob".into(),
        };
        drop(register(&router, &other, "s-b", "wecom-b2").await);
        let routes = router.store.list_reply_routes(48).await.unwrap();
        assert_eq!(
            routes
                .iter()
                .find(|r| r.subject == "wecom-b2")
                .unwrap()
                .scope(),
            other
        );

        let mut by_subject = msg("m1", 1, "wecom-a1", "按主题");
        by_subject["thread_id"] = Value::Null;
        by_subject["subject"] = json!("RE: Re: wecom-a1");
        let mut by_thread = msg("m2", 2, "wecom-b2", "按线程");
        by_thread["subject"] = json!("另一个主题");
        let unrelated = msg("m3", 3, "wecom-a10", "不相关");
        let selected = select_followup_replies(
            &parsed(vec![by_thread, unrelated, by_subject]),
            &routes,
            &HashSet::new(),
            &HashSet::new(),
            Some("term-bridge"),
        );
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].message.id.as_deref(), Some("m1"));
        assert_eq!(selected[0].route.session_key, "s-a");
        assert_eq!(selected[1].message.id.as_deref(), Some("m2"));
        assert_eq!(selected[1].route.session_key, "s-b");
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn followup_pushes_delayed_reply_once_and_records_history() {
        let (router, _ctx, mut rx, base) = setup().await;
        let guard = register(&router, &direct(), "s-a", "wecom-a1").await;
        router
            .store
            .mark_orca_message_delivered("first".into())
            .await
            .unwrap();
        drop(guard);

        let first = msg("first", 1, "wecom-a1", "已派 worker");
        assert_eq!(
            router
                .deliver_followups_from_messages(&parsed(vec![first.clone()]), Some("term-bridge"))
                .await,
            0
        );
        assert!(drain(&mut rx).is_empty());

        let second = msg(
            "second",
            2,
            "wecom-a1",
            "最终分析结果\nFILE: /etc/passwd-does-not-exist",
        );
        let inbox = parsed(vec![second.clone(), first, second]);
        assert_eq!(
            router
                .deliver_followups_from_messages(&inbox, Some("term-bridge"))
                .await,
            1
        );
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["cmd"], "aibot_send_msg");
        assert_eq!(frames[0]["body"]["chatid"], "alice");
        let content = frames[0]["body"]["markdown"]["content"].as_str().unwrap();
        assert!(content.contains("最终分析结果"));
        assert!(content.contains("不存在或无法读取") || content.contains("未自动回传"));
        assert!(!content.contains("FILE:"));
        assert!(!content.contains("已派 worker"));

        let history = router
            .store
            .recent_messages("s-a".into(), 10)
            .await
            .unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].role, "assistant");
        assert!(history[0].content.contains("最终分析结果"));

        assert_eq!(
            router
                .deliver_followups_from_messages(&inbox, Some("term-bridge"))
                .await,
            0
        );
        assert!(drain(&mut rx).is_empty());
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn followup_skips_inflight_stopped_notices_and_echoes() {
        let (router, ctx, mut rx, base) = setup().await;
        let route_key = SessionStore::route_scope_key_for_account(
            &ctx.session_key_id,
            &direct(),
            GroupIsolation::PerUser,
        );
        let alias = router.current_bot_alias(&route_key).await;
        let session = SessionStore::build_session_key_for_account(
            &ctx.session_key_id,
            &direct(),
            GroupIsolation::PerUser,
            &alias,
        );
        let guard = register(&router, &direct(), &session, "wecom-stop").await;
        let reply = msg("r1", 1, "wecom-stop", "后续结果");
        let inbox = parsed(vec![reply]);
        assert_eq!(
            router.deliver_followups_from_messages(&inbox, None).await,
            0
        );
        assert!(drain(&mut rx).is_empty());
        drop(guard);
        assert!(router.followup_in_flight_snapshot().is_empty());

        let mut stop = IncomingMessage {
            account_id: "default".into(),
            transport: TransportKind::WsBot,
            msg_id: "stop".into(),
            req_id: Some("stop".into()),
            mentioned: true,
            scope: direct(),
            text: "/stop".into(),
            sender_name: None,
            attachments: vec![],
            unsupported_msg_type: None,
            created_at: 0,
        };
        router.handle_message(stop.clone()).await.unwrap();
        stop.text.clear();
        assert!(
            router
                .store
                .get_reply_route("wecom-stop".into())
                .await
                .unwrap()
                .unwrap()
                .canceled
        );
        drain(&mut rx);
        assert_eq!(
            router.deliver_followups_from_messages(&inbox, None).await,
            0
        );

        drop(register(&router, &direct(), "s-other", "wecom-other").await);
        let mut notice = msg("n1", 2, "wecom-other", "系统错误通知");
        notice["payload"] = json!("{\"botRequestNotice\":{\"error\":\"failed\"}}");
        let mut object_notice = msg("n2", 3, "wecom-other", "对象通知");
        object_notice["payload"] = json!({"botRequestNotice": {}});
        let mut echo = msg("e1", 4, "wecom-other", "桥接回显");
        echo["from_handle"] = json!("term-bridge");
        echo["to_handle"] = json!("worker");
        let mut self_echo = msg("e2", 5, "wecom-other", "自发自收");
        self_echo["from_handle"] = json!("term-bridge");
        let mut worker = msg("w1", 6, "wecom-other", "发给 worker");
        worker["to_handle"] = json!("worker");
        let mut original = msg("req-wecom-other", 7, "wecom-other", "原始请求");
        original["from_handle"] = json!("");

        let ignored = parsed(vec![
            notice,
            object_notice,
            echo,
            self_echo,
            worker,
            original,
        ]);
        // M7：属于已登记路由的非空 botRequestNotice 转为用户可见状态通知（n1、n2 共 2 条）
        assert_eq!(
            router
                .deliver_followups_from_messages(&ignored, Some("term-bridge"))
                .await,
            2
        );
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 2);
        for f in &frames {
            let c = f["body"]["markdown"]["content"].as_str().unwrap();
            assert!(c.contains("Orca 任务状态通知"), "{c}");
        }
        // 去重：再次投递不会重复发送
        assert_eq!(
            router
                .deliver_followups_from_messages(&ignored, Some("term-bridge"))
                .await,
            0
        );
        assert!(drain(&mut rx).is_empty());
        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn followup_poll_is_idle_without_routes_and_waits_for_online_account() {
        let (router, ctx, mut rx, base) = setup().await;
        install_fake_cli(&router, &ctx, &base).await;
        let calls = || std::fs::read_to_string(base.join("calls")).unwrap_or_default();

        assert_eq!(router.poll_followup_replies_once().await, 0);
        let guard = register(&router, &direct(), "s-a", "wecom-a1").await;
        assert_eq!(router.poll_followup_replies_once().await, 0);
        assert!(calls().is_empty(), "空闲或首轮在途时不应调用 CLI");
        drop(guard);

        std::fs::write(
            base.join("inbox.json"),
            json!({"result":{"messages":[msg("m1", 1, "wecom-a1", "延迟结果")]}}).to_string(),
        )
        .unwrap();

        let account = router.remove_account("default").await.unwrap();
        assert_eq!(router.poll_followup_replies_once().await, 0);
        assert!(calls().is_empty());
        router
            .insert_account("default".into(), account.clone())
            .await;

        let ws = account.ws_sender.clone().unwrap();
        let saved_msgs = router.account_context("default").await.unwrap();
        ws.set_channel_for_test(None).await;
        assert_eq!(router.poll_followup_replies_once().await, 0);
        let inbox = saved_msgs.orca.fetch_inbox_messages().await.unwrap().0;
        assert_eq!(
            router.deliver_followups_from_messages(&inbox, None).await,
            0
        );
        assert!(router
            .store
            .delivered_orca_messages(vec!["m1".into()])
            .await
            .unwrap()
            .is_empty());

        let (tx, mut rx2) = mpsc::channel(8);
        ws.set_channel_for_test(Some(tx)).await;
        assert_eq!(router.poll_followup_replies_once().await, 1);
        assert!(calls().contains("orchestration inbox --full --json"));
        assert_eq!(drain(&mut rx2).len(), 1);
        assert!(drain(&mut rx).is_empty());

        router.cancel_followup_routes("s-a").await;
        let before = calls();
        assert_eq!(router.poll_followup_replies_once().await, 0);
        assert_eq!(calls(), before);
        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn first_reply_metrics_distinguish_execution_from_delivery_and_ignore_unknown() {
        let metrics = crate::telemetry::BridgeMetrics::new();
        record_first_reply_metrics(&metrics, true, false, 42);
        record_first_reply_metrics(&metrics, false, false, 55);
        // Background delivery retry succeeds, with no new execution.
        metrics.record_delivery_result(true);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.turns_total, 1);
        assert_eq!(snapshot.turns_succeeded, 1);
        assert_eq!(snapshot.turns_failed, 0);
        assert_eq!(snapshot.delivery_total, 2);
        assert_eq!(snapshot.delivery_failed, 1);
        assert_eq!(snapshot.turn_latency_samples, 1);
        metrics.record_recovered_turn_completed();
        assert_eq!(metrics.snapshot().turns_succeeded, 2);
        assert_eq!(metrics.snapshot().turn_latency_samples, 1);
    }

    #[tokio::test]
    async fn direct_recovery_reuses_first_reply_history_across_repeated_delivery() {
        let (router, ctx, _rx, base) = setup().await;
        let subject = "wecom-direct-history";
        router.store.get_or_create_session("s-a".into(),"bot:DSH".into(),"bot:DSH".into()).await.unwrap();
        let guard = router.register_reply_route("default", &direct(), "s-a", "bot:DSH", subject,
            Some("req-1"), None, Some("direct-session")).await;
        drop(guard);
        let key = format!("default:direct-recover:{subject}");
        let body = "equal reply".to_string();
        // This is precisely the failed first-round delivery boundary: history
        // already exists but no body/chunk delivery checkpoint was set.
        router.store.append_reply_history(&[key.clone()], "s-a".into(), body.clone(), true).await.unwrap();
        let route = router.store.get_reply_route(subject.into()).await.unwrap().unwrap();
        let item = FollowupReply { route, message: crate::orca::InboxMessage {
            id: Some(format!("direct-recover:{subject}")), from_handle: String::new(),
            to_handle: String::new(), subject: format!("Re: {subject}"), thread_id: None,
            msg_type: "reply".into(), body: body.clone(), sequence: 0, is_notice: false,
        }};
        let ws = ctx.ws_sender.unwrap();
        let transport = FollowupTransport::Ws(ws.clone());
        let (tx, closed) = mpsc::channel(4);
        drop(closed);
        ws.set_channel_for_test(Some(tx)).await;
        let metrics = crate::telemetry::BridgeMetrics::new();
        record_first_reply_metrics(&metrics, true, false, 45);
        assert_eq!(router.send_followup_reply_with_metrics(&transport, &item, &metrics).await, FollowupSendResult::Failed);
        let (tx, mut rx) = mpsc::channel(8);
        ws.set_channel_for_test(Some(tx)).await;
        assert_eq!(router.send_followup_reply_with_metrics(&transport, &item, &metrics).await, FollowupSendResult::Sent);
        assert_eq!(drain(&mut rx).len(), 1);
        assert_eq!(metrics.snapshot().delivery_total, 3);
        assert_eq!(metrics.snapshot().delivery_failed, 2);
        assert_eq!(metrics.snapshot().turns_succeeded, 1);
        assert_eq!(metrics.snapshot().turns_failed, 0);
        // Simulate a crash after body checkpoint, before final delivery marker.
        assert_eq!(router.send_followup_reply_with_metrics(&transport, &item, &metrics).await, FollowupSendResult::Sent);
        assert!(drain(&mut rx).is_empty());
        assert_eq!(router.store.recent_messages("s-a".into(), 10).await.unwrap().len(), 1);
        assert_eq!(router.store.list_all_sessions().await.unwrap()[0].turn_count, 1);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn equal_followup_answers_from_distinct_tasks_are_each_delivered_and_recorded() {
        let (router, _ctx, mut rx, base) = setup().await;
        drop(register(&router, &direct(), "s-a", "wecom-equal-a").await);
        drop(register(&router, &direct(), "s-a", "wecom-equal-b").await);
        let inbox = parsed(vec![
            msg("equal-a", 1, "wecom-equal-a", "equal reply"),
            msg("equal-b", 2, "wecom-equal-b", "equal reply"),
        ]);
        assert_eq!(router.deliver_followups_from_messages(&inbox, None).await, 2);
        assert_eq!(drain(&mut rx).len(), 2);
        let history = router.store.recent_messages("s-a".into(), 10).await.unwrap();
        assert_eq!(history.len(), 2);
        assert!(history.iter().all(|m| m.content=="equal reply"));
        assert_eq!(router.deliver_followups_from_messages(&inbox, None).await, 0);
        assert!(drain(&mut rx).is_empty());
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn followup_failed_send_keeps_retrying_until_recovered() {
        let (router, ctx, _rx, base) = setup().await;
        drop(register(&router, &direct(), "s-a", "wecom-a1").await);
        let ws = ctx.ws_sender.unwrap();
        let (tx, closed) = mpsc::channel(1);
        drop(closed);
        ws.set_channel_for_test(Some(tx)).await;
        let inbox = parsed(vec![msg("m1", 1, "wecom-a1", "发送失败的回复")]);

        // 连续多次失败（超过告警阈值）也不得永久标记已送达：始终回滚，保持可重试
        for _ in 0..(FOLLOWUP_MAX_SEND_FAILURES + 2) {
            assert_eq!(
                router.deliver_followups_from_messages(&inbox, None).await,
                0
            );
            assert!(router
                .store
                .delivered_orca_messages(vec!["m1".into()])
                .await
                .unwrap()
                .is_empty());
        }
        assert!(router
            .store
            .recent_messages("s-a".into(), 10)
            .await
            .unwrap()
            .is_empty());

        // 连接恢复后（如重启后长连接重新就绪）自动补发成功
        let (tx, mut recovered) = mpsc::channel(4);
        ws.set_channel_for_test(Some(tx)).await;
        assert_eq!(
            router.deliver_followups_from_messages(&inbox, None).await,
            1
        );
        assert!(!drain(&mut recovered).is_empty());
        assert!(router
            .store
            .delivered_orca_messages(vec!["m1".into()])
            .await
            .unwrap()
            .contains("m1"));
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn followup_cleanup_removes_expired_routes_and_dedup_records() {
        let (router, _ctx, _rx, base) = setup().await;
        drop(register(&router, &direct(), "s-a", "wecom-old").await);
        drop(register(&router, &direct(), "s-a", "wecom-new").await);
        router
            .store
            .mark_orca_message_delivered("old".into())
            .await
            .unwrap();
        router
            .store
            .mark_orca_message_delivered("new".into())
            .await
            .unwrap();
        {
            let conn = rusqlite::Connection::open(base.join("bridge.db")).unwrap();
            let old = chrono::Utc::now().timestamp() - 100 * 3600;
            conn.execute(
                "UPDATE orca_reply_routes SET created_at = ?1 WHERE subject = 'wecom-old'",
                [old],
            )
            .unwrap();
            conn.execute(
                "UPDATE orca_delivered_messages SET delivered_at = ?1 WHERE message_id = 'old'",
                [old],
            )
            .unwrap();
        }
        assert_eq!(router.store.cleanup_reply_routes(48).await.unwrap(), 1);
        let routes = router.store.list_reply_routes(48).await.unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].subject, "wecom-new");
        let delivered = router
            .store
            .delivered_orca_messages(vec!["old".into(), "new".into()])
            .await
            .unwrap();
        assert_eq!(delivered, HashSet::from(["new".to_string()]));
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn followup_listener_stops_immediately_on_shutdown() {
        let (router, _ctx, _rx, base) = setup().await;
        let (tx, rx) = tokio::sync::watch::channel(false);
        let r = router.clone();
        let task = tokio::spawn(async move { r.run_followup_inbox_listener(rx).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!task.is_finished());
        tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("退出信号应立即停止监听器")
            .unwrap();

        // 启动前已经发出退出信号时也应立即结束。
        let (_tx, rx) = tokio::sync::watch::channel(true);
        tokio::time::timeout(
            Duration::from_secs(1),
            router.run_followup_inbox_listener(rx),
        )
        .await
        .unwrap();
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn first_round_failure_rollback_allows_followup_redelivery() {
        let (router, ctx, mut rx, base) = setup().await;
        let guard = register(&router, &direct(), "s-rb", "wecom-rb1").await;

        // 模拟首轮先标记已送达、随后发送完全失败并回滚标记，最后释放首轮在途守卫
        router
            .store
            .mark_orca_message_delivered("m-rb1".into())
            .await
            .unwrap();
        router
            .store
            .unmark_orca_message_delivered("m-rb1".into())
            .await
            .unwrap();
        drop(guard);

        let inbox = parsed(vec![msg("m-rb1", 1, "wecom-rb1", "断线期间漏发的完整回复")]);
        // 连接恢复后，后台监听器应自动补发该条回复
        assert!(ctx.ws_sender.as_ref().unwrap().is_connected().await);
        assert_eq!(
            router.deliver_followups_from_messages(&inbox, None).await,
            1
        );
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        assert!(frames[0].to_string().contains("断线期间漏发的完整回复"));
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn chat_send_lock_serializes_concurrent_outbound_sends_for_same_chat() {
        let (router, _ctx, _rx, base) = setup().await;
        let scope = direct();
        let events = Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));

        let lock1 = router.get_chat_send_lock("default", &scope).await;
        let lock2 = router.get_chat_send_lock("default", &scope).await;
        assert!(Arc::ptr_eq(&lock1, &lock2));

        let g1 = lock1.lock_owned().await;
        let ev1 = events.clone();
        let ev2 = events.clone();

        let t2 = tokio::spawn(async move {
            let _g2 = lock2.lock_owned().await;
            ev2.lock().unwrap().push("followup-body");
            ev2.lock().unwrap().push("followup-att");
        });

        // 给 t2 足够时间尝试抢锁，验证它必须等待首轮发送完毕
        tokio::time::sleep(Duration::from_millis(30)).await;
        ev1.lock().unwrap().push("first-body");
        ev1.lock().unwrap().push("first-att");
        drop(g1);

        t2.await.unwrap();
        let seq = events.lock().unwrap().clone();
        assert_eq!(seq, vec!["first-body", "first-att", "followup-body", "followup-att"]);

        // 不同聊天使用不同的锁，互不阻塞
        let other_scope = ChatScope::Direct { user_id: "bob".into() };
        let other_lock = router.get_chat_send_lock("default", &other_scope).await;
        assert!(!Arc::ptr_eq(&router.get_chat_send_lock("default", &scope).await, &other_lock));
        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn m4_inbox_window_gap_detection() {
        let mk = |seq: i64| crate::orca::InboxMessage {
            id: Some(format!("m{seq}")),
            from_handle: "bot".into(),
            to_handle: "term-bridge".into(),
            subject: "Re: wecom-x".into(),
            thread_id: None,
            msg_type: String::new(),
            body: "b".into(),
            sequence: seq,
            is_notice: false,
        };
        let full: Vec<_> = (50..60).map(mk).collect();
        // 窗口已满且最旧 sequence 大于游标 → 可能有缺口
        assert!(inbox_window_may_have_gap(&full, 10, 20));
        // 窗口未满 → 已看到全部
        assert!(!inbox_window_may_have_gap(&full, 11, 20));
        // 最旧 sequence 不大于游标 → 无缺口
        assert!(!inbox_window_may_have_gap(&full, 10, 50));
        assert!(!inbox_window_may_have_gap(&[], 0, 0));
    }

    #[test]
    fn m4_parse_inbox_invalid_json_returns_empty_without_panic() {
        assert!(parse_inbox_messages("not json {{{").is_empty());
    }

    #[tokio::test]
    async fn m4_last_sequence_migrates_and_only_advances_forward() {
        let (router, _ctx, _rx, base) = setup().await;
        let guard = register(&router, &direct(), "s-seq", "wecom-seq").await;
        drop(guard);
        let r = router.store.get_reply_route("wecom-seq".into()).await.unwrap().unwrap();
        assert_eq!(r.last_sequence, 0);
        router.store.advance_reply_route_sequence("wecom-seq".into(), 42).await.unwrap();
        router.store.advance_reply_route_sequence("Re: wecom-seq".into(), 7).await.unwrap();
        let r = router.store.get_reply_route("wecom-seq".into()).await.unwrap().unwrap();
        assert_eq!(r.last_sequence, 42, "游标只增不减");
        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn m7_format_bot_request_notice_is_user_readable() {
        let t = crate::orca::format_bot_request_notice("worker 执行失败");
        assert!(t.starts_with("⚠️ Orca 任务状态通知："));
        assert!(t.contains("worker 执行失败"));
        assert!(crate::orca::format_bot_request_notice("  ").contains("未返回正式回答"));
    }

    #[test]
    fn m3_truncation_notice_text_is_user_visible() {
        assert!(crate::orca::TRUNCATION_USER_NOTICE.contains("回复内容可能不完整"));
        assert!(crate::orca::body_looks_truncated("abc (truncated; --full)"));
    }

    #[test]
    fn l3_file_marks_inside_code_fence_are_kept_and_missing_notice_is_specific() {
        let fence = "```";
        let text = format!("示例：\n{fence}\nFILE: /tmp/example-in-code.png\n{fence}\nFILE: /definitely/missing/wec30.png");
        let parsed = crate::orca::parse_file_marks_ordered(&text, &crate::orca::FileMarkPolicy::default(), false);
        assert!(parsed.text.contains("FILE: /tmp/example-in-code.png"), "代码块内示例应保留");
        assert!(!parsed.text.contains("wec30.png"));
        assert_eq!(parsed.missing, 1);
        assert_eq!(parsed.blocked, 0);
        let n = crate::orca::missing_file_marks_notice(parsed.missing).unwrap();
        assert!(n.contains("文件不存在或无法读取"));
    }

    #[test]
    fn m8_app_chunk_limit_is_2048() {
        assert_eq!(APP_MARKDOWN_MAX_BYTES, 2048);
        let long = "回调模式长文本。".repeat(400);
        let chunks = split_markdown_utf8(&long, effective_chunk_bytes(16384).min(APP_MARKDOWN_MAX_BYTES));
        assert!(chunks.len() > 1);
        for c in &chunks {
            assert!(c.len() <= 2048);
        }
    }


    fn rr(id: &str, seq: i64, body: &str) -> super::RoundReply {
        super::RoundReply {
            id: Some(id.into()),
            sequence: seq,
            body: body.into(),
        }
    }

    #[test]
    fn idle_wait_closes_immediately_when_idle_or_without_session() {
        use super::{decide_after_first_reply, IdleWaitDecision::*};
        let limit = Duration::from_secs(270);
        let t = Duration::from_secs(54);
        assert_eq!(decide_after_first_reply(Some("sid"), Some("idle"), t, limit), CloseNow);
        assert_eq!(decide_after_first_reply(Some("sid"), Some("done"), t, limit), CloseNow);
        assert_eq!(decide_after_first_reply(Some("sid"), Some("stopped"), t, limit), CloseNow);
        assert_eq!(decide_after_first_reply(Some("sid"), None, t, limit), CloseNow);
        assert_eq!(decide_after_first_reply(None, Some("working"), t, limit), CloseNow);
        assert_eq!(decide_after_first_reply(Some("sid"), Some("working"), t, limit), KeepWaiting);
        assert_eq!(
            decide_after_first_reply(Some("sid"), Some("working"), Duration::from_secs(300), limit),
            CloseLimit
        );
        assert_eq!(
            super::idle_wait_limit(Duration::from_secs(900)),
            super::STREAM_IDLE_WAIT_LIMIT
        );
        assert_eq!(
            super::idle_wait_limit(Duration::from_secs(120)),
            Duration::from_secs(120)
        );
    }

    #[tokio::test]
    async fn idle_wait_keeps_stream_open_while_working_and_merges_second_reply_after_idle() {
        use super::{decide_while_waiting, IdleWaitDecision::*};
        let (router, _ctx, _rx, base) = setup().await;
        let guard = register(&router, &direct(), "s-idle1", "wecom-idle1").await;
        let limit = Duration::from_secs(270);

        // 第 54 秒收到中间确认，会话仍 working：继续等待，不释放首轮在途标记
        let mut replies = vec![rr("m-i1", 10, "收到，正在整理一份系统性分析并重新生成高清架构图…")];
        let mut state = Some("working");
        assert_eq!(
            decide_while_waiting(false, state, true, Duration::from_secs(60), limit, None),
            KeepWaiting
        );
        let shown = super::render_intermediate_stream(
            &super::merge_round_reply_bodies(&replies),
            &crate::orca::AgentTurnInfo {
                state: Some("working".into()),
                subject_matched: true,
                latest_user_subject_matched: true,
                steps: vec![crate::orca::StepItem {
                    name: "write_file".into(),
                    count: 1,
                    last_state: "running".into(),
                }],
                ..Default::default()
            },
            None,
        );
        let hinted = super::with_stop_progress_hint(&shown);
        assert!(hinted.starts_with("收到，正在整理"));
        assert!(hinted.find("⚡ 执行过程").unwrap() > hinted.find("收到").unwrap());
        assert!(hinted.find("/stop").unwrap() > hinted.find("⚡ 执行过程").unwrap());
        assert!(hinted.contains("write_file"));

        // 等待期间后台监听器不会抢推同一主题
        let inflight = router.followup_in_flight_snapshot();
        let routes = router.store.list_reply_routes(24).await.unwrap();
        let inbox = parsed(vec![
            msg("m-i1", 10, "wecom-idle1", "收到，正在整理一份系统性分析并重新生成高清架构图…"),
            msg("m-i2", 12, "wecom-idle1", "分析完成\nFILE: /tmp/architecture_diagram.png"),
        ]);
        assert!(super::select_followup_replies(&inbox, &routes, &inflight, &HashSet::new(), None).is_empty());

        // 会话变 idle：补拉 inbox，按 sequence 收集第二条
        state = Some("idle");
        assert_eq!(
            decide_while_waiting(false, state, true, Duration::from_secs(122), limit, None),
            CloseIdle
        );
        for m in &inbox {
            if super::inbox_message_belongs_to_round(m, "wecom-idle1", Some("req-wecom-idle1"), Some("term-bridge")) {
                super::insert_round_reply(
                    &mut replies,
                    super::RoundReply { id: m.id.clone(), sequence: m.sequence, body: m.body.clone() },
                );
            }
        }
        assert_eq!(replies.len(), 2);
        let merged = super::merge_round_reply_bodies(&replies);
        assert_eq!(
            merged,
            "收到，正在整理一份系统性分析并重新生成高清架构图…\n\n---\n\n分析完成\nFILE: /tmp/architecture_diagram.png"
        );

        // 两条都登记已送达并推进游标；释放在途标记后后台监听器不重复推送
        for r in &replies {
            router.store.mark_orca_message_delivered(r.id.clone().unwrap()).await.unwrap();
        }
        router.store.advance_reply_route_sequence("wecom-idle1".into(), 12).await.unwrap();
        drop(guard);
        assert_eq!(router.deliver_followups_from_messages(&inbox, None).await, 0);
        let delivered = router
            .store
            .delivered_orca_messages(vec!["m-i1".into(), "m-i2".into()])
            .await
            .unwrap();
        assert_eq!(delivered.len(), 2);
        let route = router.store.get_reply_route("wecom-idle1".into()).await.unwrap().unwrap();
        assert_eq!(route.last_sequence, 12);
        assert!(!route.canceled, "正常收口后路由保留给更晚的后续回信");

        // 单条回信保持原文
        assert_eq!(super::merge_round_reply_bodies(&replies[..1]), replies[0].body);
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn idle_wait_limit_closes_gracefully_and_followup_route_takes_later_reply() {
        use super::{decide_while_waiting, IdleWaitDecision::*};
        let (router, _ctx, mut rx, base) = setup().await;
        let guard = register(&router, &direct(), "s-idle2", "wecom-idle2").await;
        let limit = super::idle_wait_limit(Duration::from_secs(900));
        assert_eq!(
            decide_while_waiting(false, Some("working"), true, Duration::from_secs(580), limit, None),
            CloseLimit
        );
        // 状态读取失败时不误判为空闲
        assert_eq!(
            decide_while_waiting(false, None, false, Duration::from_secs(100), limit, None),
            KeepWaiting
        );
        let replies = vec![rr("m-l1", 5, "收到，正在处理…")];
        for r in &replies {
            router.store.mark_orca_message_delivered(r.id.clone().unwrap()).await.unwrap();
        }
        let mut final_text = super::merge_round_reply_bodies(&replies);
        final_text.push_str(super::IDLE_WAIT_LIMIT_NOTE);
        assert!(final_text.contains("任务仍在后台继续执行，完成后将自动推送最终结果。"));

        // 收口后释放在途标记，后台监听器接管之后到达的最终回信
        drop(guard);
        let later = parsed(vec![
            msg("m-l1", 5, "wecom-idle2", "收到，正在处理…"),
            msg("m-l2", 9, "wecom-idle2", "最终结果"),
        ]);
        assert_eq!(router.deliver_followups_from_messages(&later, None).await, 1);
        let frames = drain(&mut rx);
        assert_eq!(frames.len(), 1);
        let text = frames[0].to_string();
        assert!(text.contains("最终结果"));
        assert!(!text.contains("收到，正在处理"));
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn idle_wait_stop_aborts_and_cancels_route() {
        use super::{decide_while_waiting, IdleWaitDecision::*};
        let (router, _ctx, mut rx, base) = setup().await;
        let _guard = register(&router, &direct(), "s-idle3", "wecom-idle3").await;
        let expected = router.current_session_generation("s-idle3").await;
        assert_eq!(
            decide_while_waiting(false, Some("working"), true, Duration::from_secs(70), Duration::from_secs(270), None),
            KeepWaiting
        );
        // /stop 递增会话代际
        router.bump_session_generation("s-idle3").await;
        let current = router.current_session_generation("s-idle3").await;
        let stopped = super::late_reply_discarded(expected, current);
        assert!(stopped);
        assert_eq!(
            decide_while_waiting(stopped, Some("working"), true, Duration::from_secs(72), Duration::from_secs(270), None),
            AbortStopped
        );
        // 与既有中止路径一致：取消该会话的后续回信路由
        router.cancel_followup_routes("s-idle3").await;
        let route = router.store.get_reply_route("wecom-idle3".into()).await.unwrap().unwrap();
        assert!(route.canceled);
        let inbox = parsed(vec![msg("m-s2", 3, "wecom-idle3", "中止后的迟到回信")]);
        assert_eq!(router.deliver_followups_from_messages(&inbox, None).await, 0);
        assert!(drain(&mut rx).is_empty());
        assert_eq!(super::STOPPED_STREAM_TEXT, "⏹ 已停止等待，Orca 执行状态待确认。");
        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn decide_while_waiting_closes_quiet_after_reply_delivered() {
        use super::{decide_while_waiting, IdleWaitDecision::*};
        let limit = Duration::from_secs(570);
        // 回信已送达、无工具在跑、静默超过窗口 → 实质结束（不等超时）
        assert_eq!(
            decide_while_waiting(
                false,
                Some("working"),
                true,
                Duration::from_secs(60),
                limit,
                Some(Duration::from_secs(16))
            ),
            CloseQuiet
        );
        // 静默不足窗口 → 继续等待
        assert_eq!(
            decide_while_waiting(
                false,
                Some("working"),
                true,
                Duration::from_secs(60),
                limit,
                Some(Duration::from_secs(5))
            ),
            KeepWaiting
        );
        // 尚无回信（None）→ 不触发静默判定
        assert_eq!(
            decide_while_waiting(false, Some("working"), true, Duration::from_secs(60), limit, None),
            KeepWaiting
        );
        // 会话转 idle：真实终态优先于静默
        assert_eq!(
            decide_while_waiting(
                false,
                Some("idle"),
                true,
                Duration::from_secs(60),
                limit,
                Some(Duration::from_secs(30))
            ),
            CloseIdle
        );
        // 静默与超限同时满足：协议兜底优先
        assert_eq!(
            decide_while_waiting(
                false,
                Some("working"),
                true,
                Duration::from_secs(600),
                limit,
                Some(Duration::from_secs(30))
            ),
            CloseLimit
        );
    }

    #[test]
    fn idle_wait_round_matching_filters_other_subjects_and_bridge_echoes() {
        let inbox = parsed(vec![
            msg("m-a", 1, "wecom-x", "本轮"),
            msg("m-b", 2, "wecom-y", "别的主题"),
        ]);
        assert!(super::inbox_message_belongs_to_round(&inbox[0], "wecom-x", Some("req-wecom-x"), Some("term-bridge")));
        assert!(!super::inbox_message_belongs_to_round(&inbox[1], "wecom-x", Some("req-wecom-x"), Some("term-bridge")));
        let mut replies = Vec::new();
        assert!(super::insert_round_reply(&mut replies, rr("b", 3, "后")));
        assert!(super::insert_round_reply(&mut replies, rr("a", 1, "先")));
        assert!(!super::insert_round_reply(&mut replies, rr("a", 1, "先")));
        assert_eq!(super::merge_round_reply_bodies(&replies), "先\n\n---\n\n后");
    }

    #[test]
    fn sender_display_name_falls_back_to_userid() {
        // 有显示名 → 直接用
        assert_eq!(
            super::sender_display_name(Some("Stephen (张)"), "zhangsan").as_deref(),
            Some("Stephen (张)")
        );
        // 无显示名 → 降级 userid
        assert_eq!(
            super::sender_display_name(None, "zhangsan").as_deref(),
            Some("zhangsan")
        );
        // 占位符/空白 userid 不作为展示名
        assert_eq!(super::sender_display_name(None, "unknown"), None);
        assert_eq!(super::sender_display_name(None, "  "), None);
        // 空白显示名视为缺失，走降级
        assert_eq!(
            super::sender_display_name(Some("  "), "zhangsan").as_deref(),
            Some("zhangsan")
        );
    }

    #[test]
    fn sender_display_name_masks_opaque_id_without_changing_routing() {
        let id="woDEMO0123456789ABCDEFGHIJKLTEST";
        let label=super::sender_display_name(None,id).unwrap();
        assert_eq!(label,"企微用户 woDEMO…TEST");
        assert_eq!(super::sender_display_name(Some(id),id).as_deref(),Some(label.as_str()));
        assert!(!super::render_reply_header(Some(&label),"hello").unwrap().contains(id));
        assert_eq!(super::sender_display_name(Some(" Stephen\n\t张 "),id).as_deref(),Some("Stephen 张"));
        let long=super::sender_display_name(Some(&"张".repeat(100)),id).unwrap();
        assert_eq!(long.chars().count(),40);
        assert!(long.ends_with('…'));
        let scope=crate::types::ChatScope::Direct{user_id:id.to_owned()};
        assert_eq!(scope.user_id(),id);
    }

    #[test]
    fn render_reply_header_formats_sender_and_task() {
        // 有名字：`> 名字：任务`
        assert_eq!(
            super::render_reply_header(Some("Stephen (张)"), "生成一张图片 二次元").as_deref(),
            Some("> Stephen (张)：生成一张图片 二次元")
        );
        // 无名字：仅任务内容
        assert_eq!(
            super::render_reply_header(None, "查一下明天天气").as_deref(),
            Some("> 查一下明天天气")
        );
        // 名字为空白串视为缺失
        assert_eq!(
            super::render_reply_header(Some("  "), "任务").as_deref(),
            Some("> 任务")
        );
        // 多行压成单行；超长截断
        assert_eq!(
            super::render_reply_header(Some("a"), "第一行\n\n第二行").as_deref(),
            Some("> a：第一行 第二行")
        );
        let long = "你".repeat(61);
        let out = super::render_reply_header(None, &long).unwrap();
        assert_eq!(out.chars().count(), 63); // `> ` + 60 字任务摘要 + `…`
        assert!(out.starts_with("> "));
        assert!(out.ends_with('…'));

        // 空任务（如纯图片消息无文字）不加头
        assert_eq!(super::render_reply_header(Some("a"), "   "), None);
        assert_eq!(super::render_reply_header(None, ""), None);

        // 拼接：头 + 空行 + 原文；无头时原样
        let h = Some("> a：任务".to_string());
        assert_eq!(super::prepend_reply_header(&h, "正文"), "> a：任务\n\n正文");
        assert_eq!(super::prepend_reply_header(&None, "正文"), "正文");
    }

    #[test]
    fn insert_round_reply_dedups_by_normalized_body() {
        let mut replies = Vec::new();
        assert!(super::insert_round_reply(&mut replies, rr("a", 1, "测试送达（无附件）。")));
        // 不同 id、相同正文（含空白差异）→ 正文级去重，仅保留首条
        assert!(!super::insert_round_reply(
            &mut replies,
            rr("b", 2, "测试送达（无附件）。\n")
        ));
        assert!(!super::insert_round_reply(
            &mut replies,
            rr("c", 3, "  测试送达（无附件）。  ")
        ));
        // 正文不同 → 正常保留
        assert!(super::insert_round_reply(&mut replies, rr("d", 4, "正式回复正文")));
        assert_eq!(replies.len(), 2);
        assert_eq!(replies[0].id.as_deref(), Some("a"));
        assert_eq!(replies[1].id.as_deref(), Some("d"));
    }

    #[test]
    fn choose_authoritative_reply_prefers_turn_output_and_keeps_file_marks() {
        // 场景还原：Bot 发了送达测试 + 重复正文 ×2，turn 输出为唯一权威正文
        let replies = vec![
            rr("n1", 1, "测试送达（无附件）。"),
            rr("r1", 2, "这是分析结果。"),
            rr("r2", 3, "这是分析结果。"),
        ];
        assert_eq!(
            super::choose_authoritative_reply(&replies, Some("这是分析结果。")),
            "这是分析结果。"
        );

        // turn 文本缺附件标记：保留含 FILE: 的回信（去重后）
        let with_file = vec![
            rr("r1", 1, "这是分析结果。"),
            rr("r2", 2, "这是分析结果。"),
            rr("f1", 3, "FILE: /tmp/architecture_diagram.png"),
        ];
        let out = super::choose_authoritative_reply(&with_file, Some("这是分析结果。"));
        assert_eq!(
            out,
            "这是分析结果。\n\n---\n\nFILE: /tmp/architecture_diagram.png"
        );

        // 回信比 turn 文本更完整 → 改用更完整的回信为基底
        let superset = vec![rr("f1", 1, "这是分析结果。\nFILE: /tmp/architecture_diagram.png")];
        assert_eq!(
            super::choose_authoritative_reply(&superset, Some("这是分析结果。")),
            "这是分析结果。\nFILE: /tmp/architecture_diagram.png"
        );

        // turn 文本缺失 → 回退为 inbox 拼接合并（正文去重由 insert_round_reply 在入队时完成）
        let fallback = vec![rr("x", 1, "第一条"), rr("y", 2, "第二条")];
        assert_eq!(
            super::choose_authoritative_reply(&fallback, None),
            "第一条\n\n---\n\n第二条"
        );
    }
}
