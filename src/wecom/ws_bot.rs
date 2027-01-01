use crate::config::WeComWsConfig;
use crate::error::{BridgeError, Result};
use crate::session::SessionStore;
use crate::types::{ChatScope, IncomingAttachment, IncomingMessage, MediaKind, TemplateCardEvent, TransportKind};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use uuid::Uuid;

/// 企微智能机器人流式消息单条 `content` 上限（UTF-8 字节）。官方文档为 20480，这里留余量。
pub const STREAM_MAX_BYTES: usize = 20_000;

/// `aibot_send_msg` 主动推送（markdown 等）单条 `content` 上限。
/// 官方同样为 20480 字节；超长回复的「补尾分片」用此上限，减少分片数量。
pub const MARKDOWN_MAX_BYTES: usize = 16_384;

/// 临时素材分片上传：单个分片（Base64 编码前）上限 512KB，这里留余量。
const UPLOAD_CHUNK_BYTES: usize = 512 * 1024;
/// 最多 100 个分片（约 50MB，超出企微单个文件上限）。
const UPLOAD_MAX_CHUNKS: usize = 100;

/// 计算文件需要拆成多少个上传分片（向上取整）。
fn upload_chunk_count(size: usize) -> usize {
    size.div_ceil(UPLOAD_CHUNK_BYTES)
}

/// 按字节上限安全拆分超长内容（绝不在多字节 UTF-8 字符中间切断）。
/// 仅用于「单条回复超过流式上限」的兜底：返回 `(上限内前缀, 超出的尾巴)`；未超限时尾巴为 `None`。
fn split_stream_overflow(content: &str, max_bytes: usize) -> (String, Option<String>) {
    // Markdown 感知：按首片上限切出第 1 片，避免在代码块/表格中间硬切；剩余部分交调用方按常规分片补发。
    crate::chunker::split_markdown_head(content, max_bytes)
}

/// 供 Worker 协程向当前活跃的 WebSocket 长连接回发流式/主动消息
/// 单个企微账号的 WS 长连接健康遥测快照（供 /api/status 与插件面板展示）
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct WsHealth {
    pub reconnect_count: u64,
    pub last_disconnect_reason: Option<String>,
    pub last_disconnect_at: Option<String>,
    pub kicked_by_other_client: bool,
}

#[derive(Clone)]
pub struct WsBotSender {
    outbound: Arc<RwLock<Option<mpsc::Sender<String>>>>,
    streaming_enabled: bool,
    /// 等待服务端响应的请求：req_id → 响应帧回填通道（用于三阶段上传等需要读返回值的命令）
    pending_requests: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>>,
    /// 出站发送限流计数（企微单会话 30 条/分钟、1000 条/小时）：滑动窗口 + 软告警
    send_limiter: Arc<Mutex<SendLimiter>>,
    /// 连接健康遥测（重连次数、最近断线原因/时间、是否被他端顶替）
    health: Arc<std::sync::Mutex<WsHealth>>,
    /// 仅单测用：当通过 `set_channel_for_test` 注入无服务端应答循环的 mock 通道时，跳过 ACK 等待
    #[cfg(test)]
    auto_ack_for_test: Arc<std::sync::atomic::AtomicBool>,
}

/// 文本/媒体出站帧等待企微 ACK 的超时时间
const SEND_ACK_TIMEOUT: Duration = Duration::from_secs(10);

/// 简单的滑动窗口限流计数器（软限流：超阈值仅告警，不硬阻塞）
struct SendLimiter {
    /// 一分钟窗口内已发送的帧数
    minute_count: usize,
    /// 一小时窗口内已发送的帧数
    hour_count: usize,
    /// 一分钟窗口起点（epoch 秒）
    minute_start: u64,
    /// 一小时窗口起点（epoch 秒）
    hour_start: u64,
}

impl SendLimiter {
    fn new(now: u64) -> Self {
        Self {
            minute_count: 0,
            hour_count: 0,
            minute_start: now,
            hour_start: now,
        }
    }

    /// 记录一次发送，返回是否触发任一阈值（供告警）
    fn record(&mut self, now: u64) -> bool {
        if now.saturating_sub(self.minute_start) >= 60 {
            self.minute_start = now;
            self.minute_count = 0;
        }
        if now.saturating_sub(self.hour_start) >= 3600 {
            self.hour_start = now;
            self.hour_count = 0;
        }
        self.minute_count += 1;
        self.hour_count += 1;
        self.minute_count > 30 || self.hour_count > 1000
    }
}

impl WsBotSender {
    pub fn new(streaming_enabled: bool) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        Self {
            outbound: Arc::new(RwLock::new(None)),
            streaming_enabled,
            pending_requests: Arc::new(Mutex::new(HashMap::new())),
            send_limiter: Arc::new(Mutex::new(SendLimiter::new(now))),
            health: Arc::new(std::sync::Mutex::new(WsHealth::default())),
            #[cfg(test)]
            auto_ack_for_test: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// 获取当前长连接健康遥测快照
    pub fn health_snapshot(&self) -> WsHealth {
        self.health
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// 记录收到 disconnected_event（同凭证在他处建立连接被顶替）
    pub fn record_kicked_by_other_client(&self, reason: impl Into<String>) {
        let mut h = self.health.lock().unwrap_or_else(|e| e.into_inner());
        h.kicked_by_other_client = true;
        h.last_disconnect_reason = Some(reason.into());
        h.last_disconnect_at = Some(Utc::now().to_rfc3339());
    }

    /// 记录一次断线事件（可选择是否递增重连计数）
    pub fn record_disconnect(&self, reason: impl Into<String>, increment_reconnect: bool) {
        let mut h = self.health.lock().unwrap_or_else(|e| e.into_inner());
        if increment_reconnect {
            h.reconnect_count = h.reconnect_count.saturating_add(1);
        }
        h.last_disconnect_reason = Some(reason.into());
        h.last_disconnect_at = Some(Utc::now().to_rfc3339());
    }

    /// 仅递增重连次数（如已被 disconnected_event 写入更明确原因后连接随之断开）
    pub fn increment_reconnect_count(&self) {
        let mut h = self.health.lock().unwrap_or_else(|e| e.into_inner());
        h.reconnect_count = h.reconnect_count.saturating_add(1);
    }

    pub fn streaming_enabled(&self) -> bool {
        self.streaming_enabled
    }

    pub async fn is_connected(&self) -> bool {
        self.outbound.read().await.is_some()
    }

    /// 仅测试用：注入出站通道，便于在其他模块的单测中捕获实际发出的帧（自动放行 ACK）
    #[cfg(test)]
    pub(crate) async fn set_channel_for_test(&self, tx: Option<mpsc::Sender<String>>) {
        self.auto_ack_for_test
            .store(true, std::sync::atomic::Ordering::Release);
        self.set_channel(tx).await;
    }

    /// 仅测试用：注入出站通道并保持真实 ACK 等待语义（需测试主动调用 resolve_pending）
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) async fn set_channel_manual_ack_for_test(&self, tx: Option<mpsc::Sender<String>>) {
        self.auto_ack_for_test
            .store(false, std::sync::atomic::Ordering::Release);
        self.set_channel(tx).await;
    }

    async fn set_channel(&self, tx: Option<mpsc::Sender<String>>) {
        let is_disconnect = tx.is_none();
        {
            let mut guard = self.outbound.write().await;
            *guard = tx;
        }
        if is_disconnect {
            // 断线时立刻清理 pending_requests，drop 所有 oneshot::Sender，
            // 让正在等待 ACK 的调用方立即收到发送失败而非干等超时。
            self.pending_requests.lock().await.clear();
        }
    }

    /// 内部：收到下行帧时，按 req_id 回填等待中的请求（不匹配则返回 false）
    async fn resolve_pending(&self, req_id: Option<&str>, frame: &Value) -> bool {
        let Some(rid) = req_id else { return false };
        let tx = { self.pending_requests.lock().await.remove(rid) };
        if let Some(tx) = tx {
            let _ = tx.send(frame.clone());
            true
        } else {
            false
        }
    }

    /// 流式或一次性回复 `aibot_respond_msg`（必须透传触发回调的 `req_id`）。
    /// `finish == true` 为最终收尾帧，等待企微按 `req_id` 回传 `errcode == 0` ACK；
    /// `finish == false` 为中间进度帧，保持快速非阻塞发送以免拖慢推流。
    pub async fn respond_stream(
        &self,
        req_id: &str,
        stream_id: &str,
        content: &str,
        finish: bool,
    ) -> Result<()> {
        let frame = json!({
            "cmd": "aibot_respond_msg",
            "headers": { "req_id": req_id },
            "body": {
                "msgtype": "stream",
                "stream": {
                    "id": stream_id,
                    "finish": finish,
                    "content": content
                }
            }
        });
        if finish {
            self.send_and_wait_ack(frame, req_id, "aibot_respond_msg(stream finish)")
                .await
        } else {
            self.send_json(frame).await
        }
    }

    /// 流式回复并退避重试。
    ///
    /// 语义：**绝大多数回复（≤ STREAM_MAX_BYTES）整条走流式、finish=true 一次收尾，完全不分片。**
    /// 仅当单条回复超过企微 `stream.content` 上限（20480 字节）时，才会把超出上限的尾巴
    /// 交回调用方用 markdown 主动推送补齐——这是平台硬限制，不是常规分片。
    ///
    /// 同一 stream 更新失败（如超 10 分钟流已自动结束、长连接短暂断开）时，按 2s / 5s / 15s 退避重试。
    ///
    /// 返回：
    /// - `Ok(None)`：内容已通过流式完整送达；
    /// - `Ok(Some(overflow))`：上限内的内容已流式送达，超出部分放回 `overflow` 待 markdown 补齐；
    /// - `Err(())`：流式发送彻底失败，调用方应将**完整内容**回退 markdown 主动推送。
    pub async fn respond_stream_retry(
        &self,
        req_id: &str,
        stream_id: &str,
        content: &str,
        finish: bool,
    ) -> std::result::Result<Option<String>, ()> {
        // 仅超长回复才拆分：上限内走流式，超出部分交调用方 markdown 补发（UTF-8 安全边界）
        let (stream_part, overflow) = split_stream_overflow(content, STREAM_MAX_BYTES);

        let delays = [2u64, 5, 15];
        let mut attempt = 0;
        loop {
            match self.respond_stream(req_id, stream_id, &stream_part, finish).await {
                Ok(()) => return Ok(overflow),
                Err(e) => {
                    if attempt >= delays.len() {
                        tracing::warn!(
                            stream_id,
                            attempts = attempt + 1,
                            error = %e,
                            "流式回复重试后仍失败，回退主动推送"
                        );
                        return Err(());
                    }
                    tracing::warn!(
                        stream_id,
                        attempt = attempt + 1,
                        retry_in_secs = delays[attempt],
                        error = %e,
                        "流式回复发送失败，退避重试"
                    );
                    tokio::time::sleep(Duration::from_secs(delays[attempt])).await;
                    attempt += 1;
                }
            }
        }
    }

    /// 主动推送消息 `aibot_send_msg`（用于超长文本后续分片或无回调场景）
    /// 构造非流式回复帧：aibot_respond_msg + msgtype=markdown（透传触发回调的 req_id）。
    /// 官方协议中 aibot_respond_msg 支持 markdown 等非流式类型，streaming_reply=false 时用它一次性回复。
    fn markdown_reply_frame(req_id: &str, content: &str) -> Value {
        json!({
            "cmd": "aibot_respond_msg",
            "headers": { "req_id": req_id },
            "body": {
                "msgtype": "markdown",
                "markdown": { "content": content }
            }
        })
    }

    /// 非流式一次性回复 aibot_respond_msg（msgtype=markdown，必须透传触发回调的 req_id），等待企微 ACK。
    pub async fn respond_markdown(&self, req_id: &str, content: &str) -> Result<()> {
        self.send_and_wait_ack(
            Self::markdown_reply_frame(req_id, content),
            req_id,
            "aibot_respond_msg(markdown)",
        )
        .await
    }

    pub async fn send_markdown(&self, scope: &ChatScope, content: &str) -> Result<()> {
        let chatid = scope.chat_id().unwrap_or_else(|| scope.user_id());
        let req_id = Uuid::new_v4().to_string();
        let frame = json!({
            "cmd": "aibot_send_msg",
            "headers": { "req_id": req_id },
            "body": {
                "chatid": chatid,
                "chat_type": if scope.is_group() { 2 } else { 1 },
                "msgtype": "markdown",
                "markdown": { "content": content }
            }
        });
        self.send_and_wait_ack(frame, &req_id, "aibot_send_msg(markdown)")
            .await
    }

    /// 主动发送一张 template_card（追问快捷按钮卡等），走 aibot_send_msg。
    pub async fn send_template_card(&self, scope: &ChatScope, template_card: Value) -> Result<()> {
        let frame = build_send_template_card_frame(scope, template_card);
        let req_id = frame
            .pointer("/headers/req_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        self.send_and_wait_ack(frame, &req_id, "aibot_send_msg(template_card)")
            .await
    }

    /// 响应 template_card_event，通过 aibot_respond_update_msg 更新模板卡片状态（必须透传回调 req_id）
    pub async fn respond_update_template_card(
        &self,
        req_id: &str,
        template_card: Value,
    ) -> Result<()> {
        let frame = build_update_template_card_frame(req_id, template_card);
        self.send_json(frame).await
    }

    pub async fn send_json(&self, frame: Value) -> Result<()> {
        let payload = serde_json::to_string(&frame)?;
        let tx = {
            let guard = self.outbound.read().await;
            guard.clone()
        };
        let Some(tx) = tx else {
            return Err(BridgeError::WebSocket("当前企微长连接尚未就绪".into()));
        };
        // 频控软告警：接近企微 30 条/分钟、1000 条/小时 上限时记录，便于排查丢帧
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if self.send_limiter.lock().await.record(now) {
            tracing::warn!("出站发送频率接近企微限流阈值（30 条/分钟或 1000 条/小时），注意节流");
        }
        tx.send(payload)
            .await
            .map_err(|_| BridgeError::WebSocket("长连接发送通道已关闭".into()))
    }

    /// 发送一帧并等待企微按 `req_id` 回传 ACK，校验 `errcode == 0`。
    async fn send_and_wait_ack(&self, frame: Value, req_id: &str, action: &str) -> Result<()> {
        #[cfg(test)]
        if self
            .auto_ack_for_test
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return self.send_json(frame).await;
        }
        let resp = self.request_json(frame, req_id, SEND_ACK_TIMEOUT).await?;
        let errcode = resp.get("errcode").and_then(|v| v.as_i64()).unwrap_or(-1);
        if errcode != 0 {
            let errmsg = resp.get("errmsg").and_then(|v| v.as_str()).unwrap_or("");
            return Err(BridgeError::WebSocket(format!(
                "{action} 被企微拒绝 (errcode={errcode}): {errmsg}"
            )));
        }
        Ok(())
    }

    /// 发送一帧并等待服务端按 req_id 回传的响应（用于三阶段上传及文本/媒体 ACK 校验）。
    async fn request_json(&self, frame: Value, req_id: &str, timeout: Duration) -> Result<Value> {
        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self.pending_requests.lock().await;
            guard.insert(req_id.to_string(), tx);
        }
        // 无论后续成败，确保 pending 表不残留
        let send_res = self.send_json(frame).await;
        let resp = if send_res.is_ok() {
            match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(v)) => Ok(v),
                Ok(Err(_)) => Err(BridgeError::WebSocket(
                    "等待企微响应时通道被关闭".into(),
                )),
                Err(_) => Err(BridgeError::WebSocket(format!(
                    "等待企微响应超时（{} 秒）",
                    timeout.as_secs()
                ))),
            }
        } else {
            Err(send_res.unwrap_err())
        };
        self.pending_requests.lock().await.remove(req_id);
        resp
    }

    /// 上传本地图片/文件到企微临时素材（长连接三阶段分片），返回 `media_id`。
    /// `kind` 决定 type（image / file）；文件读取、MD5 计算与分片在此完成。
    pub async fn upload_media(&self, local_path: &std::path::Path, kind: MediaKind) -> Result<String> {
        let result = self.upload_media_inner(local_path, kind).await;
        crate::telemetry::global_metrics().record_wecom_media_upload_result(result.is_ok());
        result
    }

    async fn upload_media_inner(&self, local_path: &std::path::Path, kind: MediaKind) -> Result<String> {
        let data = tokio::fs::read(local_path)
            .await
            .map_err(|e| BridgeError::Media(format!("读取待上传文件失败: {e}")))?;
        if data.len() <= 5 {
            return Err(BridgeError::Media("企微临时素材要求文件必须大于 5 字节".into()));
        }
        let total_chunks = upload_chunk_count(data.len());
        if total_chunks > UPLOAD_MAX_CHUNKS {            return Err(BridgeError::Media(format!(
                "文件过大（{} 字节，最多 {} 个分片）",
                data.len(),
                UPLOAD_MAX_CHUNKS
            )));
        }
        let file_name = local_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("file")
            .to_string();
        let media_type = match kind {
            MediaKind::Image => "image",
            _ => "file",
        };
        let md5 = crate::crypto::md5_hex(&data);

        // 1. init
        let init_id = format!("up-init-{}", Uuid::new_v4());
        let init_frame = json!({
            "cmd": "aibot_upload_media_init",
            "headers": { "req_id": init_id },
            "body": {
                "type": media_type,
                "filename": file_name,
                "total_size": data.len(),
                "total_chunks": total_chunks,
                "md5": md5
            }
        });
        let init_resp = self
            .request_json(init_frame, &init_id, Duration::from_secs(15))
            .await?;
        let errcode = init_resp.get("errcode").and_then(|v| v.as_i64()).unwrap_or(-1);
        if errcode != 0 {
            let errmsg = init_resp.get("errmsg").and_then(|v| v.as_str()).unwrap_or("");
            return Err(BridgeError::WebSocket(format!(
                "上传素材初始化失败 (errcode={errcode}): {errmsg}"
            )));
        }
        let upload_id = init_resp
            .pointer("/body/upload_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| BridgeError::WebSocket("上传初始化响应缺少 upload_id".into()))?
            .to_string();

        // 2. 逐片上传（顺序发送，单片失败退避重试一次）
        use base64::Engine;
        for idx in 0..total_chunks {
            let start = idx * UPLOAD_CHUNK_BYTES;
            let end = ((idx + 1) * UPLOAD_CHUNK_BYTES).min(data.len());
            let chunk_b64 = base64::engine::general_purpose::STANDARD.encode(&data[start..end]);
            let chunk_id = format!("up-chunk-{}-{}", Uuid::new_v4(), idx);
            let chunk_frame = json!({
                "cmd": "aibot_upload_media_chunk",
                "headers": { "req_id": chunk_id },
                "body": {
                    "upload_id": upload_id,
                    "chunk_index": idx,
                    "base64_data": chunk_b64
                }
            });
            let mut ok = self
                .request_json(chunk_frame, &chunk_id, Duration::from_secs(15))
                .await
                .map(|r| r.get("errcode").and_then(|v| v.as_i64()).unwrap_or(-1) == 0)
                .unwrap_or(false);
            if !ok {
                // 退避重试一次
                tokio::time::sleep(Duration::from_secs(1)).await;
                let retry_id = format!("up-chunk-r-{}-{}", Uuid::new_v4(), idx);
                let retry_frame = json!({
                    "cmd": "aibot_upload_media_chunk",
                    "headers": { "req_id": retry_id },
                    "body": {
                        "upload_id": upload_id,
                        "chunk_index": idx,
                        "base64_data": chunk_b64
                    }
                });
                ok = self
                    .request_json(retry_frame, &retry_id, Duration::from_secs(15))
                    .await
                    .map(|r| r.get("errcode").and_then(|v| v.as_i64()).unwrap_or(-1) == 0)
                    .unwrap_or(false);
            }
            if !ok {
                return Err(BridgeError::WebSocket(format!(
                    "上传素材分片 {idx}/{total_chunks} 失败"
                )));
            }
        }

        // 3. finish
        let finish_id = format!("up-finish-{}", Uuid::new_v4());
        let finish_frame = json!({
            "cmd": "aibot_upload_media_finish",
            "headers": { "req_id": finish_id },
            "body": { "upload_id": upload_id }
        });
        let finish_resp = self
            .request_json(finish_frame, &finish_id, Duration::from_secs(15))
            .await?;
        let errcode = finish_resp.get("errcode").and_then(|v| v.as_i64()).unwrap_or(-1);
        if errcode != 0 {
            let errmsg = finish_resp.get("errmsg").and_then(|v| v.as_str()).unwrap_or("");
            return Err(BridgeError::WebSocket(format!(
                "上传素材完成失败 (errcode={errcode}): {errmsg}"
            )));
        }
        finish_resp
            .pointer("/body/media_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| BridgeError::WebSocket("上传完成响应缺少 media_id".into()))
    }

    /// 主动推送图片/文件消息 `aibot_send_msg`（msgtype=image/file，需先 upload_media 拿 media_id）
    pub async fn send_media(&self, scope: &ChatScope, kind: MediaKind, media_id: &str) -> Result<()> {
        let chatid = scope.chat_id().unwrap_or_else(|| scope.user_id());
        let msgtype = match kind {
            MediaKind::Image => "image",
            _ => "file",
        };
        // msgtype 同时是 body 字段名与消息内容字段名，需动态拼 key
        let mut body = serde_json::Map::new();
        body.insert("chatid".into(), json!(chatid));
        body.insert("chat_type".into(), json!(if scope.is_group() { 2 } else { 1 }));
        body.insert("msgtype".into(), json!(msgtype));
        body.insert(msgtype.into(), json!({ "media_id": media_id }));
        let req_id = Uuid::new_v4().to_string();
        let frame = json!({
            "cmd": "aibot_send_msg",
            "headers": { "req_id": req_id },
            "body": Value::Object(body)
        });
        self.send_and_wait_ack(frame, &req_id, "aibot_send_msg(media)")
            .await
    }
}

/// 企微模板卡片「停止生成」按钮的 event_key
pub const STOP_TASK_EVENT_KEY: &str = "stop_task";
/// 企微模板卡片已停止/已结束后的占位按钮 key（点击不再触发停止）
pub const STOP_TASK_DONE_KEY: &str = "stop_task_done";
/// 追问快捷按钮的 event_key 前缀：完整 key 为 `followup:<task_id>:<序号>`
pub const FOLLOWUP_EVENT_KEY_PREFIX: &str = "followup:";
/// 确认卡按钮的 event_key 前缀：`confirm_approve:<task_id>` / `confirm_deny:<task_id>`
pub const CONFIRM_APPROVE_KEY_PREFIX: &str = "confirm_approve:";
pub const CONFIRM_DENY_KEY_PREFIX: &str = "confirm_deny:";

/// 构造带「停止生成」按钮的企微 button_interaction 模板卡片
pub fn build_stop_button_card(task_id: &str, target_label: &str) -> Value {
    let target = target_label.trim();
    let desc = if target.is_empty() {
        "仅当前任务运行时有效。收到最终回复后本卡自动失效；停止请求不等于确认 Agent 已终止。".to_string()
    } else {
        format!("目标：{target}。仅当前任务运行时有效，收到最终回复后本卡失效；停止请求不等于确认 Agent 已终止。")
    };
    json!({
        "card_type": "button_interaction",
        "main_title": {
            "title": "⏳ 正在处理中",
            "desc": desc,
        },
        "button_list": [
            {
                "text": "请求停止",
                "style": 4,
                "key": STOP_TASK_EVENT_KEY,
            }
        ],
        "task_id": task_id,
    })
}

/// 构造更新为「已停止」或「已结束」状态的模板卡片
pub fn build_stopped_template_card(
    task_id: &str,
    title: &str,
    desc: &str,
    replace_text: &str,
) -> Value {
    json!({
        "card_type": "button_interaction",
        "main_title": {
            "title": title,
            "desc": desc,
        },
        "button_list": [
            {
                "text": replace_text,
                "style": 2,
                "key": STOP_TASK_DONE_KEY,
            }
        ],
        "replace_text": replace_text,
        "task_id": task_id,
    })
}

/// 构造追问快捷按钮的 button_interaction 模板卡片（对齐飞书桥群聊快捷按钮）。
/// 每个按钮 key 为 `followup:<task_id>:<序号>`，点击后由路由层映射回原问题并重新投递。
/// `items` 为空时返回 None（不发送卡片）。
pub fn build_followup_card(task_id: &str, items: &[String]) -> Option<Value> {
    let cleaned: Vec<&str> = items
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .take(3)
        .collect();
    if cleaned.is_empty() {
        return None;
    }
    let button_list: Vec<Value> = cleaned
        .iter()
        .enumerate()
        .map(|(idx, text)| {
            json!({
                "text": *text,
                "style": 1,
                "key": format!("{FOLLOWUP_EVENT_KEY_PREFIX}{task_id}:{idx}"),
            })
        })
        .collect();
    Some(json!({
        "card_type": "button_interaction",
        "main_title": {
            "title": "你可以继续问",
            "desc": "点击下方按钮直接追问",
        },
        "button_list": button_list,
        "task_id": task_id,
    }))
}

/// 构造「确认执行」交互卡片（对齐飞书桥 confirm 模式）。
/// 按钮 key：`confirm_approve:<task_id>` 与 `confirm_deny:<task_id>`。
pub fn build_confirm_card(task_id: &str, summary: &str) -> Value {
    let desc = if summary.trim().is_empty() {
        "即将交给 Agent 执行，是否继续？".to_string()
    } else {
        format!("即将执行：{summary}")
    };
    json!({
        "card_type": "button_interaction",
        "main_title": {
            "title": "⚠️ 请求确认",
            "desc": desc,
        },
        "button_list": [
            { "text": "确认执行", "style": 1, "key": format!("{CONFIRM_APPROVE_KEY_PREFIX}{task_id}") },
            { "text": "取消", "style": 2, "key": format!("{CONFIRM_DENY_KEY_PREFIX}{task_id}") },
        ],
        "task_id": task_id,
    })
}

/// 构造 aibot_send_msg 发送 template_card 的完整帧
pub fn build_send_template_card_frame(scope: &ChatScope, template_card: Value) -> Value {
    let chatid = scope.chat_id().unwrap_or_else(|| scope.user_id());
    json!({
        "cmd": "aibot_send_msg",
        "headers": { "req_id": Uuid::new_v4().to_string() },
        "body": {
            "chatid": chatid,
            "chat_type": if scope.is_group() { 2 } else { 1 },
            "msgtype": "template_card",
            "template_card": template_card,
        }
    })
}

/// 构造 aibot_respond_update_msg 更新模板卡片的完整帧
pub fn build_update_template_card_frame(req_id: &str, template_card: Value) -> Value {
    json!({
        "cmd": "aibot_respond_update_msg",
        "headers": { "req_id": req_id },
        "body": {
            "response_type": "update_template_card",
            "template_card": template_card,
        }
    })
}

/// 解析企微长连接 aibot_event_callback 中的 template_card_event（兼容 event_key 与 eventkey）
pub fn parse_template_card_event(account_id: &str, frame: &Value) -> Option<TemplateCardEvent> {
    let event_type = frame.pointer("/body/event/eventtype").and_then(|v| v.as_str())?;
    if event_type != "template_card_event" {
        return None;
    }
    let req_id = frame
        .pointer("/headers/req_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let tce = frame.pointer("/body/event/template_card_event")?;
    let task_id = tce
        .get("task_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let event_key = tce
        .get("event_key")
        .or_else(|| tce.get("eventkey"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let card_type = tce
        .get("card_type")
        .or_else(|| tce.get("cardtype"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let body = frame.get("body")?;
    let user_id = stable_ws_sender_id(body)?;
    let scope = ws_sender_scope(body,user_id)?;
    Some(TemplateCardEvent {
        account_id: account_id.to_string(),
        req_id,
        task_id,
        event_key,
        scope,
        card_type,
    })
}

/// 启动企微智能机器人长连接循环（自动订阅鉴权、30s 心跳、指数退避重连）
pub async fn run_ws_bot(
    account_id: String,
    session_key_id: String,
    cfg: WeComWsConfig,
    incoming_tx: mpsc::Sender<IncomingMessage>,
    card_event_tx: Option<mpsc::Sender<TemplateCardEvent>>,
    reply_sender: WsBotSender,
    store: SessionStore,
    dedup_ttl_hours: u64,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut backoff = cfg.reconnect_min_backoff_secs.max(1);
    let max_backoff = cfg.reconnect_max_backoff_secs.max(backoff);

    loop {
        if *shutdown.borrow() {
            tracing::info!(account_id = %account_id, "企微长连接模块收到退出信号");
            break;
        }

        tracing::info!(account_id = %account_id, url = %cfg.url, "正在连接企业微信智能机器人长连接...");
        let mut was_authenticated = false;
        let mut kicked_this_conn = false;
        let mut close_reason: Option<String> = None;
        match connect_and_pump(
            &account_id,
            &session_key_id,
            &cfg,
            &incoming_tx,
            card_event_tx.as_ref(),
            &reply_sender,
            &store,
            dedup_ttl_hours,
            &mut was_authenticated,
            &mut kicked_this_conn,
            &mut close_reason,
            &mut shutdown,
        )
        .await
        {
            Ok(()) => {
                backoff = cfg.reconnect_min_backoff_secs.max(1);
                tracing::info!(account_id = %account_id, "企微长连接正常关闭");
                if !*shutdown.borrow() {
                    if kicked_this_conn {
                        reply_sender.increment_reconnect_count();
                    } else {
                        reply_sender.record_disconnect(
                            close_reason.unwrap_or_else(|| "对端关闭连接".to_string()),
                            true,
                        );
                    }
                }
            }
            Err(e) => {
                if was_authenticated {
                    backoff = cfg.reconnect_min_backoff_secs.max(1);
                }
                tracing::warn!(account_id = %account_id, error = %e, retry_in_secs = backoff, "企微长连接断开，准备重连");
                if !*shutdown.borrow() {
                    if kicked_this_conn {
                        reply_sender.increment_reconnect_count();
                    } else {
                        reply_sender.record_disconnect(e.to_string(), true);
                    }
                }
            }
        }

        reply_sender.set_channel(None).await;

        if *shutdown.borrow() {
            break;
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(backoff)) => {
                backoff = (backoff.saturating_mul(2)).min(max_backoff);
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn connect_and_pump(
    account_id: &str,
    session_key_id: &str,
    cfg: &WeComWsConfig,
    incoming_tx: &mpsc::Sender<IncomingMessage>,
    card_event_tx: Option<&mpsc::Sender<TemplateCardEvent>>,
    reply_sender: &WsBotSender,
    store: &SessionStore,
    dedup_ttl_hours: u64,
    was_authenticated: &mut bool,
    kicked_this_conn: &mut bool,
    close_reason: &mut Option<String>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    const WS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);
    let (ws_stream, _) = tokio::time::timeout(WS_HANDSHAKE_TIMEOUT, connect_async(&cfg.url))
        .await
        .map_err(|_| {
            BridgeError::WebSocket(format!(
                "握手超时（{}s）",
                WS_HANDSHAKE_TIMEOUT.as_secs()
            ))
        })?
        .map_err(|e| BridgeError::WebSocket(format!("握手失败: {e}")))?;
    let (mut write, mut read) = ws_stream.split();

    let (out_tx, mut out_rx) = mpsc::channel::<String>(128);
    // 鉴权成功前不向外部暴露 outbound channel，避免 status 误报已连接或提前发送业务消息
    reply_sender.set_channel(None).await;

    // 1. 建立连接后立即发送 aibot_subscribe 鉴权订阅帧
    let sub_frame = json!({
        "cmd": "aibot_subscribe",
        "headers": { "req_id": format!("sub-{}", Uuid::new_v4()) },
        "body": {
            "bot_id": cfg.bot_id,
            "secret": cfg.secret
        }
    });
    write
        .send(Message::Text(serde_json::to_string(&sub_frame)?))
        .await
        .map_err(|e| BridgeError::WebSocket(format!("发送订阅帧失败: {e}")))?;

    // 2. 启动定时心跳任务（默认 30s）
    let hb_tx = out_tx.clone();
    let hb_interval = Duration::from_secs(cfg.heartbeat_interval_secs.max(10));
    let hb_timeout = (hb_interval * 3).max(Duration::from_secs(90));
    let hb_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(hb_interval);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let ping = json!({
                "cmd": "ping",
                "headers": { "req_id": format!("ping-{}", Uuid::new_v4()) }
            });
            if hb_tx.send(ping.to_string()).await.is_err() {
                break;
            }
        }
    });

    let mut last_inbound = tokio::time::Instant::now();
    let mut watchdog = tokio::time::interval(hb_interval);
    watchdog.tick().await;

    // 3. 双向事件循环
    let result = loop {
        tokio::select! {
            Some(payload) = out_rx.recv() => {
                if let Err(e) = write.send(Message::Text(payload)).await {
                    break Err(BridgeError::WebSocket(format!("发送帧失败: {e}")));
                }
            }
            _ = watchdog.tick() => {
                if last_inbound.elapsed() > hb_timeout {
                    tracing::warn!(
                        account_id = %account_id,
                        idle_secs = last_inbound.elapsed().as_secs(),
                        hb_timeout_secs = hb_timeout.as_secs(),
                        "企微长连接心跳超时，主动断开并重连"
                    );
                    break Err(BridgeError::WebSocket(format!(
                        "长连接心跳超时（超过 {} 秒未收到服务端帧）",
                        hb_timeout.as_secs()
                    )));
                }
            }
            next_msg = read.next() => {
                match next_msg {
                    Some(Ok(Message::Text(text))) => {
                        last_inbound = tokio::time::Instant::now();
                        if let Err(e) = handle_inbound_frame(
                            account_id,
                            session_key_id,
                            &text,
                            incoming_tx,
                            card_event_tx,
                            reply_sender,
                            &out_tx,
                            was_authenticated,
                            kicked_this_conn,
                            store,
                            dedup_ttl_hours,
                        ).await {
                            tracing::warn!(account_id = %account_id, error = %e, "处理长连接下行帧异常");
                            if matches!(e, BridgeError::WebSocket(_)) && !*was_authenticated {
                                break Err(e);
                            }
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        last_inbound = tokio::time::Instant::now();
                        let _ = write.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_inbound = tokio::time::Instant::now();
                    }
                    Some(Ok(Message::Close(frame))) => {
                        match frame {
                            Some(f) => {
                                let code = u16::from(f.code);
                                let reason_str = f.reason.to_string();
                                tracing::info!(
                                    account_id = %account_id,
                                    close_code = code,
                                    close_reason = %reason_str,
                                    "企微长连接收到服务端 Close 帧"
                                );
                                *close_reason = Some(if reason_str.is_empty() {
                                    format!("服务端 Close (code={code})")
                                } else {
                                    format!("服务端 Close (code={code}): {reason_str}")
                                });
                            }
                            None => {
                                tracing::info!(
                                    account_id = %account_id,
                                    "企微长连接收到服务端 Close 帧（无状态码）"
                                );
                                *close_reason = Some("服务端 Close（无状态码）".to_string());
                            }
                        }
                        break Ok(());
                    }
                    None => {
                        tracing::info!(account_id = %account_id, "企微长连接已被对端关闭（未收到 Close 帧）");
                        *close_reason = Some("对端关闭连接（未收到 Close 帧）".to_string());
                        break Ok(());
                    }
                    Some(Err(e)) => {
                        break Err(BridgeError::WebSocket(format!("读取帧错误: {e}")));
                    }
                    _ => {}
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    let _ = write.send(Message::Close(None)).await;
                    break Ok(());
                }
            }
        }
    };

    hb_task.abort();
    result
}

/// 入站队列满时的背压等待上限
const WS_QUEUE_SEND_TIMEOUT_MS: u64 = 500;

pub const QUEUE_FULL_REPLY: &str = "⚠️ 当前消息队列已满，请稍后重试。";

/// 队列满丢弃消息前，通过现有 WS 发送器回复忙提示并结束流。
async fn notify_queue_full(reply_sender: &WsBotSender, msg: &IncomingMessage) {
    if let Some(req_id) = msg.req_id.as_deref() {
        let stream_id = format!("busy-{}", Uuid::new_v4());
        let sent = if reply_sender.streaming_enabled() {
            reply_sender
                .respond_stream(req_id, &stream_id, QUEUE_FULL_REPLY, true)
                .await
        } else {
            reply_sender.respond_markdown(req_id, QUEUE_FULL_REPLY).await
        };
        if sent.is_ok() {
            return;
        }
    }
    let _ = reply_sender.send_markdown(&msg.scope, QUEUE_FULL_REPLY).await;
}

async fn handle_inbound_frame(
    account_id: &str,
    session_key_id: &str,
    raw: &str,
    incoming_tx: &mpsc::Sender<IncomingMessage>,
    card_event_tx: Option<&mpsc::Sender<TemplateCardEvent>>,
    reply_sender: &WsBotSender,
    out_tx: &mpsc::Sender<String>,
    was_authenticated: &mut bool,
    kicked_this_conn: &mut bool,
    store: &SessionStore,
    dedup_ttl_hours: u64,
) -> Result<()> {
    let frame: Value = serde_json::from_str(raw)?;
    let cmd = frame.get("cmd").and_then(|v| v.as_str()).unwrap_or("");
    let req_id = frame
        .pointer("/headers/req_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    // 若这是某次「发帧-等响应」请求（如三阶段上传）的响应，按 req_id 回填后直接返回
    if reply_sender
        .resolve_pending(req_id.as_deref(), &frame)
        .await
    {
        return Ok(());
    }

    match cmd {
        "aibot_msg_callback" => {
            let body = frame.get("body").unwrap_or(&Value::Null);
            // 持有接入门控读锁直到入队完成：关停 close_intake 返回后不会再有新消息入队
            let Some(_intake_permit) = crate::router::intake_gate().acquire_enqueue().await else {
                tracing::info!(account_id = %account_id, "进程正在退出，忽略新的长连接消息");
                return Ok(());
            };
            if let Some(mut msg) = parse_msg_callback(account_id, body, req_id) {
                msg.account_id = account_id.to_string();
                let dedup_id = SessionStore::dedup_key(session_key_id, &msg.msg_id);
                if store
                    .record_inbound(dedup_id.clone(), dedup_ttl_hours, Some(msg.clone()))
                    .await?
                {
                    // 队列满时短暂背压等待（最多 500ms，不长时间阻塞心跳处理）；仍满则回滚去重标记，
                    // 并给用户明确的忙提示，不再静默丢消息（WS 长连接没有让企微重发的机制）。
                    if let Err(e) = incoming_tx
                        .send_timeout(msg, Duration::from_millis(WS_QUEUE_SEND_TIMEOUT_MS))
                        .await
                    {
                        let queue_full = matches!(e, mpsc::error::SendTimeoutError::Timeout(_));
                        let dropped = e.into_inner();
                        tracing::warn!(
                            account_id = %account_id,
                            queue_full,
                            dedup_id = %dedup_id,
                            "入站队列已满或已关闭，回滚去重标记"
                        );
                        let _ = store.remove_processed_msg(dedup_id).await;
                        if queue_full {
                            notify_queue_full(reply_sender, &dropped).await;
                        }
                    }
                }
            }
        }
        "aibot_event_callback" => {
            let event_type = frame
                .pointer("/body/event/eventtype")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if event_type == "disconnected_event" {
                // 官方语义：同一 BotID 的新连接建立后，服务端通知旧连接已被顶替并随后断开。
                *kicked_this_conn = true;
                reply_sender.record_kicked_by_other_client(
                    "disconnected_event：同一机器人在别处建立了新连接，本连接被顶替",
                );
                tracing::warn!(
                    account_id = %account_id,
                    event_type,
                    "企微长连接收到 disconnected_event（通常表示同一机器人在别处建立了新连接，本连接被顶替）"
                );
            } else if event_type == "enter_chat" {
                if let Some(rid) = req_id {
                    let welcome = json!({
                        "cmd": "aibot_respond_welcome_msg",
                        "headers": { "req_id": rid },
                        "body": {
                            "msgtype": "text",
                            "text": {
                                "content": "已连接 Orca，支持多轮上下文、图片和文件。发送 /help 查看指令。"
                            }
                        }
                    });
                    let _ = out_tx.try_send(welcome.to_string());
                }
            } else if event_type == "template_card_event" {
                if let Some(ev) = parse_template_card_event(account_id, &frame) {
                    if let Some(tx) = card_event_tx {
                        if let Err(e) = tx.try_send(ev) {
                            tracing::warn!(
                                account_id = %account_id,
                                error = %e,
                                "模板卡片事件高优先级通道已满或关闭，事件被丢弃"
                            );
                        }
                    } else {
                        tracing::debug!(account_id = %account_id, "未配置模板卡片事件处理器，忽略 template_card_event");
                    }
                } else {
                    tracing::warn!(account_id = %account_id, "收到格式不完整的 template_card_event，已忽略");
                }
            }
        }
        "" | "aibot_subscribe" => {
            // 可能是订阅确认或心跳响应
            let is_sub = cmd == "aibot_subscribe"
                || req_id.as_deref().map(|r| r.starts_with("sub-")).unwrap_or(false);
            if let Some(errcode) = frame.get("errcode").and_then(|v| v.as_i64()) {
                if errcode != 0 {
                    let errmsg = frame.get("errmsg").and_then(|v| v.as_str()).unwrap_or("");
                    tracing::error!(account_id = %account_id, errcode, errmsg, "企微长连接返回错误");
                    if is_sub {
                        return Err(BridgeError::WebSocket(format!(
                            "aibot_subscribe 鉴权失败 (errcode={errcode}): {errmsg}"
                        )));
                    }
                } else if is_sub && !*was_authenticated {
                    *was_authenticated = true;
                    reply_sender.set_channel(Some(out_tx.clone())).await;
                    tracing::info!(account_id = %account_id, "企微长连接 aibot_subscribe 鉴权成功");
                }
            }
        }
        other => {
            tracing::debug!(account_id = %account_id, cmd = other, "收到未处理的企微长连接命令");
        }
    }

    Ok(())
}

/// WS 长连接消息缺少 msgid（或为空）时的确定性去重 ID：ws-fallback:<sha256 hex>。
///
/// 同一报文被重推时稳定字段不变，因此用 account_id、msgtype、from、chatid/chattype、
/// create_time、req_id、正文、附件 URL/文件名/md5 以及引用内容计算 SHA-256；
/// 各字段带长度前缀，避免拼接歧义。不使用当前时间，避免重推时得到不同的键。
fn fallback_ws_msg_id(account_id: &str, body: &Value, user_id: &str, req_id: Option<&str>) -> String {
    fn scalar(v: Option<&Value>) -> String {
        match v {
            Some(Value::String(s)) => s.trim().to_string(),
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::Bool(b)) => b.to_string(),
            _ => String::new(),
        }
    }
    fn push_media(parts: &mut Vec<String>, node: Option<&Value>) {
        let Some(obj) = node else { return };
        parts.push(scalar(obj.get("url")));
        parts.push(scalar(obj.get("filename")));
        parts.push(scalar(obj.get("name")));
        parts.push(scalar(obj.get("md5")));
    }
    fn push_items(parts: &mut Vec<String>, node: &Value) {
        parts.push(scalar(node.pointer("/text/content")));
        parts.push(scalar(node.pointer("/voice/content")));
        push_media(parts, node.get("image"));
        push_media(parts, node.get("file"));
        if let Some(items) = node.pointer("/mixed/msg_item").and_then(|v| v.as_array()) {
            for item in items {
                parts.push(scalar(item.get("msgtype")));
                parts.push(scalar(item.pointer("/text/content")));
                push_media(parts, item.get("image"));
                push_media(parts, item.get("file"));
            }
        }
    }

    let mut parts: Vec<String> = vec![
        account_id.trim().to_string(),
        scalar(body.get("msgtype")),
        user_id.to_string(),
        scalar(body.get("chatid")),
        scalar(body.get("chattype")),
        scalar(body.get("create_time")),
        req_id.map(str::trim).unwrap_or("").to_string(),
    ];
    push_items(&mut parts, body);
    if let Some(quote) = body.get("quote") {
        parts.push(scalar(quote.get("msgtype")));
        push_items(&mut parts, quote);
    }
    let mut buf: Vec<u8> = Vec::new();
    for part in &parts {
        buf.extend_from_slice(&(part.len() as u64).to_be_bytes());
        buf.extend_from_slice(part.as_bytes());
    }
    format!("ws-fallback:{}", hex::encode(crate::crypto::sha256_bytes(&buf)))
}

/// Normalize only stable identity aliases inside the authenticated sender object.
/// A display name, quoted sender, top-level key or message text never authenticates.
fn stable_ws_sender_id(body: &Value) -> Option<&str> {
    let from=body.get("from")?.as_object()?;
    let mut id=None;
    for key in ["userid","user_id","userId"] {
        let Some(value)=from.get(key) else { continue; };
        if value.is_null() { continue; }
        let value=value.as_str()?.trim();
        if value.is_empty() { continue; }
        if value.eq_ignore_ascii_case("unknown") || value.chars().any(char::is_control) {
            return None;
        }
        match id {
            Some(known) if known!=value=>return None,
            Some(_)=>{},
            None=>id=Some(value),
        }
    }
    id
}

fn ws_sender_scope(body:&Value,user_id:&str)->Option<ChatScope> {
    let user_id=user_id.to_owned();
    if body.get("chattype").and_then(Value::as_str)==Some("group") {
        // Never map a malformed group event to a direct chat or shared group.
        let chat_id=body.get("chatid")?.as_str()?.trim();
        if chat_id.is_empty() || chat_id.chars().any(char::is_control) { return None; }
        Some(ChatScope::Group { chat_id:chat_id.to_owned(), user_id })
    } else {
        Some(ChatScope::Direct {user_id})
    }
}

/// 解析 `aibot_msg_callback` JSON 为统一入站消息（支持 text / image / file / voice / mixed）
pub fn parse_msg_callback(account_id: &str, body: &Value, req_id: Option<String>) -> Option<IncomingMessage> {
    let user_id=stable_ws_sender_id(body)?;
    let scope=ws_sender_scope(body,user_id)?;
    let msg_id = body
        .get("msgid")
        .and_then(|v| {
            v.as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .or_else(|| v.as_i64().map(|n| n.to_string()))
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .unwrap_or_else(|| fallback_ws_msg_id(account_id, body, user_id, req_id.as_deref()));

    // Optional display name is UI-only; never infer identity from it.
    let sender_name = ["name", "nickname", "alias"].iter().find_map(|key| {
        let value=body.get("from")?.get(*key)?.as_str()?;
        if value.trim()==user_id { return None; }
        crate::types::sanitize_sender_name(value)
    });

    let mut text_parts = Vec::new();
    let mut attachments = Vec::new();
    let msgtype = body.get("msgtype").and_then(|v| v.as_str()).unwrap_or("");

    match msgtype {
        "text" => {
            if let Some(c) = body.pointer("/text/content").and_then(|v| v.as_str()) {
                text_parts.push(c.to_string());
            }
        }
        "image" => {
            if let Some(att) = extract_encrypted_attachment(body.get("image"), MediaKind::Image) {
                attachments.push(att);
            }
        }
        "file" => {
            if let Some(att) = extract_encrypted_attachment(body.get("file"), MediaKind::File) {
                attachments.push(att);
            }
        }
        "voice" => {
            if let Some(c) = body.pointer("/voice/content").and_then(|v| v.as_str()) {
                text_parts.push(c.to_string());
            }
        }
        "mixed" => {
            if let Some(items) = body.pointer("/mixed/msg_item").and_then(|v| v.as_array()) {
                for item in items {
                    let kind = item.get("msgtype").and_then(|v| v.as_str()).unwrap_or("");
                    match kind {
                        "text" => {
                            if let Some(c) = item.pointer("/text/content").and_then(|v| v.as_str()) {
                                text_parts.push(c.to_string());
                            }
                        }
                        "image" => {
                            if let Some(att) =
                                extract_encrypted_attachment(item.get("image"), MediaKind::Image)
                            {
                                attachments.push(att);
                            }
                        }
                        "file" => {
                            if let Some(att) =
                                extract_encrypted_attachment(item.get("file"), MediaKind::File)
                            {
                                attachments.push(att);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        other => {
            if other.trim().is_empty() || other == "event" {
                return None;
            }
            let created_at = body
                .get("create_time")
                .and_then(|v| v.as_i64())
                .unwrap_or_else(|| Utc::now().timestamp());
            return Some(IncomingMessage {
                account_id: "default".to_string(),
                transport: TransportKind::WsBot,
                msg_id,
                req_id,
                mentioned: true,
                scope,
                text: String::new(),
                sender_name,
                attachments: Vec::new(),
                unsupported_msg_type: Some(other.to_string()),
                created_at,
            });
        }
    }

    // 引用消息：群聊里「右键引用 + @机器人」时，被引用的内容在 body.quote 中，
    // 主消息往往只有一句文字。这里把 quote 里的图片/文件并入附件（打通「引用收图」链路），
    // 并把 quote 里的文字 / 语音转写 / 图文混排中的文字段提取为引用文本。
    let mut quote_texts: Vec<String> = Vec::new();
    if let Some(quote) = body.get("quote") {
        let qtype = quote.get("msgtype").and_then(|v| v.as_str()).unwrap_or("");
        match qtype {
            "text" => {
                if let Some(c) = quote.pointer("/text/content").and_then(|v| v.as_str()) {
                    quote_texts.push(c.to_string());
                }
            }
            "voice" => {
                if let Some(c) = quote.pointer("/voice/content").and_then(|v| v.as_str()) {
                    quote_texts.push(c.to_string());
                }
            }
            "image" => {
                if let Some(att) = extract_encrypted_attachment(quote.get("image"), MediaKind::Image) {
                    attachments.push(att);
                }
            }
            "file" => {
                if let Some(att) = extract_encrypted_attachment(quote.get("file"), MediaKind::File) {
                    attachments.push(att);
                }
            }
            "mixed" => {
                if let Some(items) = quote.pointer("/mixed/msg_item").and_then(|v| v.as_array()) {
                    for item in items {
                        let kind = item.get("msgtype").and_then(|v| v.as_str()).unwrap_or("");
                        match kind {
                            "text" => {
                                if let Some(c) = item.pointer("/text/content").and_then(|v| v.as_str()) {
                                    quote_texts.push(c.to_string());
                                }
                            }
                            "image" => {
                                if let Some(att) =
                                    extract_encrypted_attachment(item.get("image"), MediaKind::Image)
                                {
                                    attachments.push(att);
                                }
                            }
                            "file" => {
                                if let Some(att) =
                                    extract_encrypted_attachment(item.get("file"), MediaKind::File)
                                {
                                    attachments.push(att);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            _ => {}
        }
    }

    // 引用文本追加在当前消息「之后」：router 只剔除正文开头的 @BotName，并按剔除后的正文
    // 是否以 / 开头识别内置命令；把引用块放在前面会让 @BotName 和 /命令 不再位于开头。
    // 当前消息本身是内置命令（如「@Bot /use」）时不追加引用，避免引用块被当成命令参数。
    let current_text = text_parts.join("\n");
    let quote_text = quote_texts
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    let text = if quote_text.is_empty() || looks_like_builtin_command(&current_text) {
        current_text
    } else if current_text.trim().is_empty() {
        format_quote_block(&quote_text)
    } else {
        format!("{}\n\n{}", current_text.trim_end(), format_quote_block(&quote_text))
    };

    let created_at = body
        .get("create_time")
        .and_then(|v| v.as_i64())
        .unwrap_or_else(|| Utc::now().timestamp());

    Some(IncomingMessage {
        account_id: "default".to_string(),
        transport: TransportKind::WsBot,
        msg_id,
        req_id,
        // 长连接机器人回调在群聊里天然仅在被 @ 时下发
        mentioned: true,
        scope,
        text,
        sender_name,
        attachments,
        unsupported_msg_type: None,
        created_at,
    })
}

/// 引用文本最多保留的字符数（按 Unicode 字符计，超出部分截断并追加 `…`），避免超长引用撑爆 prompt。
const QUOTE_TEXT_MAX_CHARS: usize = 4000;

/// 引用块起始标记（追加在当前消息之后）。
pub const QUOTE_BLOCK_HEADER: &str = "[引用消息]";

/// 按字符数做 UTF-8 安全截断。
fn truncate_quote_text(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars).collect();
    out.push('…');
    out
}

/// 把引用文本格式化为引用块：`[引用消息]` 标题 + 每行前加 `> `。
fn format_quote_block(text: &str) -> String {
    let truncated = truncate_quote_text(text.trim(), QUOTE_TEXT_MAX_CHARS);
    let mut out = String::from(QUOTE_BLOCK_HEADER);
    for line in truncated.lines() {
        out.push('\n');
        out.push_str("> ");
        out.push_str(line);
    }
    out
}

/// 判断当前消息（可带开头的 `@某人`）是否为桥接内置命令。
/// 这里不知道账号配置的 bot_name，因此只要开头的 `@xxx` 之后（或正文直接）以 `/` 开头即视为命令。
fn looks_like_builtin_command(text: &str) -> bool {
    let is_trim = |c: char| c.is_whitespace() || matches!(c, '\u{00a0}' | '\u{200b}' | '\u{feff}');
    let s = text.trim_matches(is_trim);
    if s.starts_with('/') {
        return true;
    }
    let Some(rest) = s.strip_prefix('@') else {
        return false;
    };
    let Some(idx) = rest.find(|c: char| is_trim(c) || matches!(c, ':' | '：')) else {
        return false;
    };
    rest[idx..]
        .trim_start_matches(|c: char| matches!(c, ':' | '：'))
        .trim_matches(is_trim)
        .starts_with('/')
}

fn extract_encrypted_attachment(node: Option<&Value>, kind: MediaKind) -> Option<IncomingAttachment> {
    let obj = node?;
    let url = obj.get("url")?.as_str()?.to_string();
    let aes_key = obj.get("aeskey")?.as_str()?.to_string();
    let md5 = obj.get("md5").and_then(|v| v.as_str()).map(|s| s.to_string());
    let file_name = obj
        .get("filename")
        .or_else(|| obj.get("name"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let file_size = obj.get("filesize").and_then(|v| v.as_u64());

    Some(IncomingAttachment::EncryptedUrl {
        kind,
        url,
        aes_key,
        md5,
        file_name,
        file_size,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 未超限内容整体返回无溢出() {
        let s = "短回复";
        let (prefix, overflow) = split_stream_overflow(s, 100);
        assert_eq!(prefix, s);
        assert!(overflow.is_none());
    }

    #[test]
    fn 超限内容按字节截断且不切断中文() {
        // 每个汉字 3 字节；构造 10 个汉字 = 30 字节，上限 12 字节应截在 4 个汉字处（12 字节边界）
        let s = "一二三四五六七八九十";
        let (prefix, overflow) = split_stream_overflow(s, 12);
        assert_eq!(prefix, "一二三四");
        assert_eq!(overflow.as_deref(), Some("五六七八九十"));
        // 截断点必须是合法 UTF-8 边界
        assert!(prefix.is_char_boundary(prefix.len()));
    }

    #[test]
    fn 上限落在多字节字符中间时前移() {
        // 3 个汉字 = 9 字节；上限 8 字节落在第 3 个字中间，应回退到 6 字节（2 个汉字）
        let s = "一二三";
        let (prefix, overflow) = split_stream_overflow(s, 8);
        assert_eq!(prefix, "一二");
        assert_eq!(overflow.as_deref(), Some("三"));
    }
}

#[cfg(test)]
mod markdown_limit_tests {
    use super::*;

    #[test]
    fn markdown_补尾上限留足余量() {
        // 官方 markdown content 上限 20480，我们用 16384 留余量，避免单条贴边被网关拒收
        assert!(MARKDOWN_MAX_BYTES < 20_480);
        assert!(MARKDOWN_MAX_BYTES >= 16_000);
    }

    #[test]
    fn 流式上限同样留足余量() {
        assert!(STREAM_MAX_BYTES < 20_480);
        assert!(STREAM_MAX_BYTES >= 19_000);
    }

    #[test]
    fn 上传分片数量向上取整() {
        assert_eq!(upload_chunk_count(0), 0);
        assert_eq!(upload_chunk_count(1), 1);
        assert_eq!(upload_chunk_count(UPLOAD_CHUNK_BYTES), 1);
        assert_eq!(upload_chunk_count(UPLOAD_CHUNK_BYTES + 1), 2);
        assert_eq!(upload_chunk_count(UPLOAD_CHUNK_BYTES * 100), 100);
    }
}

#[cfg(test)]
mod quote_tests {
    use super::*;

    #[test]
    fn 引用图片消息被并入附件() {
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "@bot 看看这张图" },
            "quote": {
                "msgtype": "image",
                "image": { "url": "https://example.com/a.png", "aeskey": "AESKEY", "md5": "abc" }
            }
        });
        let msg = parse_msg_callback("default", &body, Some("req-1".to_string())).expect("应能解析");
        assert_eq!(msg.text, "@bot 看看这张图");
        assert_eq!(msg.attachments.len(), 1);
        match &msg.attachments[0] {
            IncomingAttachment::EncryptedUrl { kind, .. } => {
                assert!(matches!(kind, MediaKind::Image));
            }
            _ => panic!("引用图应解析为加密 URL 附件"),
        }
    }

    #[test]
    fn 无引用消息不额外产生附件() {
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "hello" }
        });
        let msg = parse_msg_callback("default", &body, Some("req-2".to_string())).expect("应能解析");
        assert!(msg.attachments.is_empty());
    }

    #[test]
    fn 引用纯文本消息追加为引用块() {
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "@Orca 帮我看下这个" },
            "quote": { "msgtype": "text", "text": { "content": "第一行\n第二行" } }
        });
        let msg = parse_msg_callback("default", &body, None).expect("应能解析");
        assert_eq!(msg.text, "@Orca 帮我看下这个\n\n[引用消息]\n> 第一行\n> 第二行");
        assert!(msg.attachments.is_empty());
    }

    #[test]
    fn 引用文本不影响开头的bot提及剔除与命令识别() {
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "@Orca 帮我看下这个" },
            "quote": { "msgtype": "text", "text": { "content": "被引用的原文" } }
        });
        let msg = parse_msg_callback("default", &body, None).expect("应能解析");
        assert!(crate::router::has_mention_prefix(&msg.text, "Orca"));
        let cleaned = crate::router::strip_mention(&msg.text, "Orca");
        assert_eq!(cleaned, "帮我看下这个\n\n[引用消息]\n> 被引用的原文");
        assert!(!cleaned.trim().starts_with('/'));
    }

    #[test]
    fn 引用语音转写消息追加为引用块() {
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "翻译成英文" },
            "quote": { "msgtype": "voice", "voice": { "content": "明天上午十点开会" } }
        });
        let msg = parse_msg_callback("default", &body, None).expect("应能解析");
        assert_eq!(msg.text, "翻译成英文\n\n[引用消息]\n> 明天上午十点开会");
    }

    #[test]
    fn 引用图文混排文字进正文图片进附件() {
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "@Orca 总结一下" },
            "quote": {
                "msgtype": "mixed",
                "mixed": { "msg_item": [
                    { "msgtype": "text", "text": { "content": "混排里的文字" } },
                    { "msgtype": "image", "image": { "url": "https://example.com/m.png", "aeskey": "AESKEY" } },
                    { "msgtype": "text", "text": { "content": "第二段文字" } }
                ] }
            }
        });
        let msg = parse_msg_callback("default", &body, None).expect("应能解析");
        assert_eq!(msg.text, "@Orca 总结一下\n\n[引用消息]\n> 混排里的文字\n> 第二段文字");
        assert_eq!(msg.attachments.len(), 1);
        match &msg.attachments[0] {
            IncomingAttachment::EncryptedUrl { kind, .. } => assert!(matches!(kind, MediaKind::Image)),
            _ => panic!("引用混排里的图片应解析为加密 URL 附件"),
        }
    }

    #[test]
    fn 超长引用文本按字符安全截断() {
        let long: String = "汉".repeat(QUOTE_TEXT_MAX_CHARS + 500);
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "看看" },
            "quote": { "msgtype": "text", "text": { "content": long } }
        });
        let msg = parse_msg_callback("default", &body, None).expect("应能解析");
        let block = msg.text.split("\n\n").nth(1).expect("应有引用块");
        let quoted = block.strip_prefix("[引用消息]\n> ").expect("引用块格式");
        assert_eq!(quoted.chars().count(), QUOTE_TEXT_MAX_CHARS + 1);
        assert!(quoted.ends_with('…'));
        assert!(quoted.trim_end_matches('…').chars().all(|c| c == '汉'));

        // 恰好等于上限时不截断
        let exact = truncate_quote_text(&"字".repeat(QUOTE_TEXT_MAX_CHARS), QUOTE_TEXT_MAX_CHARS);
        assert_eq!(exact.chars().count(), QUOTE_TEXT_MAX_CHARS);
        assert!(!exact.ends_with('…'));
    }

    #[test]
    fn 当前消息为内置命令时不追加引用文本() {
        for content in ["/use", "@Orca /reset", "@Orca：/new", "  /status"] {
            let body = json!({
            "from": { "userid": "alice" },
                "msgtype": "text",
                "text": { "content": content },
                "quote": { "msgtype": "text", "text": { "content": "被引用的原文" } }
            });
            let msg = parse_msg_callback("default", &body, None).expect("应能解析");
            assert_eq!(msg.text, content, "命令消息不应追加引用块: {content}");
        }
        assert!(!looks_like_builtin_command("@Orca 帮我 /use"));
        assert!(!looks_like_builtin_command("普通消息"));
    }

    #[test]
    fn 引用文本为空白时不追加引用块() {
        let body = json!({
            "from": { "userid": "alice" },
            "msgtype": "text",
            "text": { "content": "hello" },
            "quote": { "msgtype": "text", "text": { "content": "   " } }
        });
        let msg = parse_msg_callback("default", &body, None).expect("应能解析");
        assert_eq!(msg.text, "hello");
    }
}

#[cfg(test)]
mod limiter_tests {
    use super::*;

    #[test]
    fn 分钟内发送超过30条触发告警() {
        let mut l = SendLimiter::new(1000);
        for _ in 0..30 {
            assert!(!l.record(1000));
        }
        assert!(l.record(1000)); // 第 31 条触发
    }

    #[test]
    fn 跨分钟窗口自动重置() {
        let mut l = SendLimiter::new(1000);
        for _ in 0..31 {
            l.record(1000);
        }
        // 60 秒后进入新窗口，重新计数
        assert!(!l.record(1060));
    }

    #[test]
    fn 小时内发送超过1000条触发告警() {
        let mut l = SendLimiter::new(0);
        let mut warn = false;
        for i in 0..=1000 {
            if l.record(i) {
                warn = true;
                break;
            }
        }
        assert!(warn);
    }
}

#[cfg(test)]
mod non_stream_reply_tests {
    use super::*;

    #[test]
    fn markdown_reply_frame_is_non_stream_respond_msg() {
        let f = WsBotSender::markdown_reply_frame("req-1", "你好");
        assert_eq!(f["cmd"], "aibot_respond_msg");
        assert_eq!(f["headers"]["req_id"], "req-1");
        assert_eq!(f["body"]["msgtype"], "markdown");
        assert_eq!(f["body"]["markdown"]["content"], "你好");
        assert!(f["body"].get("stream").is_none());
    }

    #[tokio::test]
    async fn respond_markdown_sends_frame_on_outbound_channel() {
        let sender = WsBotSender::new(false);
        assert!(!sender.streaming_enabled());
        let (tx, mut rx) = mpsc::channel::<String>(4);
        sender.set_channel_for_test(Some(tx)).await;
        sender.respond_markdown("req-9", "最终回复").await.unwrap();
        let payload = rx.recv().await.unwrap();
        let v: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(v["cmd"], "aibot_respond_msg");
        assert_eq!(v["headers"]["req_id"], "req-9");
        assert_eq!(v["body"]["msgtype"], "markdown");
        assert_eq!(v["body"]["markdown"]["content"], "最终回复");
    }

    #[test]
    fn sender_identity_aliases_keep_full_scope_and_dedup() {
        let id="woDEMO0123456789ABCDEFGHIJKLTEST";
        let body=json!({"from":{"userid":id},"msgtype":"text","text":{"content":"hello"}});
        let original=parse_msg_callback("main",&body,None).unwrap();
        for from in [
            json!({"userid":id}),
            json!({"user_id":format!(" {id} ")}),
            json!({"userId":id}),
            json!({"userid":"  ","userId":id}),
            json!({"userid":id,"user_id":format!(" {id} "),"userId":id}),
        ] {
            let mut alternative=body.clone();
            alternative["from"]=from;
            let msg=parse_msg_callback("main",&alternative,None).unwrap();
            assert_eq!(msg.scope,ChatScope::Direct{user_id:id.into()});
            assert_eq!(msg.msg_id,original.msg_id);
            alternative["chattype"]=json!("group");
            alternative["chatid"]=json!(" room ");
            let msg=parse_msg_callback("main",&alternative,None).unwrap();
            assert_eq!(msg.scope,ChatScope::Group{chat_id:"room".into(),user_id:id.into()});
        }
        let mut renamed=body.clone();
        renamed["from"]["name"]=json!("Stephen");
        assert_eq!(parse_msg_callback("main",&renamed,None).unwrap().msg_id,original.msg_id);
        renamed["from"]["userid"]=json!("someone-else");
        assert_ne!(parse_msg_callback("main",&renamed,None).unwrap().msg_id,original.msg_id);
    }

    #[test]
    fn sender_identity_missing_conflicting_or_invalid_fails_closed() {
        let mut body=json!({"msgtype":"text","user_id":"top-level","text":{"content":"userid=alice"},
            "quote":{"from":{"userid":"quoted"}}});
        assert!(parse_msg_callback("main",&body,None).is_none());
        for from in [
            json!({"name":"alice","nickname":"alice","alias":"alice"}),
            json!({"userid":"alice","user_id":"mallory"}),
            json!({"user_id":"alice","userId":"mallory"}),
            json!({"userid":"  "}),
            json!({"userid":"unknown"}),
            json!({"userid":"ali\nce"}),
            json!({"userid":42}),
        ] {
            body["from"]=from;
            assert!(parse_msg_callback("main",&body,None).is_none());
            body["chattype"]=json!("group");
            body["chatid"]=json!("room");
            assert!(parse_msg_callback("main",&body,None).is_none());
        }
        body["from"]=json!({"userId":"alice"});
        body["chatid"]=json!("");
        assert!(parse_msg_callback("main",&body,None).is_none());
    }

    #[test]
    fn sender_name_precedence_is_display_only_and_safe() {
        let mut body=json!({"from":{"userid":"alice","name":"  Stephen\n Zhang\t ",
            "nickname":"N","alias":"A"},"msgtype":"text","text":{"content":"hello"}});
        let msg=parse_msg_callback("main",&body,None).unwrap();
        assert_eq!(msg.sender_name.as_deref(),Some("Stephen Zhang"));
        assert_eq!(msg.scope.user_id(),"alice");
        body["from"]["name"]=json!("\n \t");
        assert_eq!(parse_msg_callback("main",&body,None).unwrap().sender_name.as_deref(),Some("N"));
        body["from"]["nickname"]=json!(" ");
        assert_eq!(parse_msg_callback("main",&body,None).unwrap().sender_name.as_deref(),Some("A"));
        body["from"]["name"]=json!("alice"); // echoed ID is not a human name.
        assert_eq!(parse_msg_callback("main",&body,None).unwrap().sender_name.as_deref(),Some("A"));
        body["from"]["name"]=json!("长".repeat(80));
        let label=parse_msg_callback("main",&body,None).unwrap().sender_name.unwrap();
        assert_eq!(label.chars().count(),40);
        assert!(label.ends_with('…'));
    }

    #[test]
    fn sender_identity_card_aliases_match_message_and_reject_missing_actor() {
        let mut frame=json!({"cmd":"aibot_event_callback","headers":{"req_id":"req"},
          "body":{"msgtype":"event","chattype":"group","chatid":"room","from":{"userId":"alice"},
            "event":{"eventtype":"template_card_event","template_card_event":{
              "card_type":"button_interaction","event_key":"confirm_approve:test","task_id":"test"}}}});
        for key in ["userid","user_id","userId"] {
            frame["body"]["from"]=json!({});
            frame["body"]["from"][key]=json!(" alice ");
            let parsed=parse_template_card_event("main",&frame).unwrap();
            assert_eq!(parsed.scope,ChatScope::Group{chat_id:"room".into(),user_id:"alice".into()});
        }
        frame["body"]["from"]=json!({"userid":"alice","userId":"bob"});
        assert!(parse_template_card_event("main",&frame).is_none());
        frame["body"]["from"]=json!({"name":"alice"});
        assert!(parse_template_card_event("main",&frame).is_none());
        frame["body"]["from"]=json!({"userId":"alice"});
        frame["body"]["chatid"]=json!(" ");
        assert!(parse_template_card_event("main",&frame).is_none());
    }

    #[test]
    fn missing_msgid_uses_deterministic_fallback_for_redelivery() {
        let body = json!({
            "msgtype": "text",
            "chattype": "single",
            "from": { "userid": "alice" },
            "create_time": 1735100001,
            "text": { "content": "你好" }
        });
        let a = parse_msg_callback("main", &body, Some("req-a".into())).unwrap();
        let b = parse_msg_callback("main", &body, Some("req-a".into())).unwrap();
        assert!(a.msg_id.starts_with("ws-fallback:"), "{}", a.msg_id);
        assert_eq!(a.msg_id.len(), "ws-fallback:".len() + 64);
        assert_eq!(a.msg_id, b.msg_id, "同一无 msgid 报文重推必须得到相同去重键");

        let mut empty = body.clone();
        empty["msgid"] = json!("");
        assert_eq!(parse_msg_callback("main", &empty, Some("req-a".into())).unwrap().msg_id, a.msg_id);

        // 不同账号 / 正文 / 发送者 / 时间 / 引用内容得到不同键
        assert_ne!(parse_msg_callback("OrcaMac", &body, Some("req-a".into())).unwrap().msg_id, a.msg_id);
        let mut other = body.clone();
        other["text"]["content"] = json!("再见");
        assert_ne!(parse_msg_callback("main", &other, Some("req-a".into())).unwrap().msg_id, a.msg_id);
        let mut later = body.clone();
        later["create_time"] = json!(1735100002);
        assert_ne!(parse_msg_callback("main", &later, Some("req-a".into())).unwrap().msg_id, a.msg_id);
        let mut quoted = body.clone();
        quoted["quote"] = json!({ "msgtype": "text", "text": { "content": "被引用" } });
        assert_ne!(parse_msg_callback("main", &quoted, Some("req-a".into())).unwrap().msg_id, a.msg_id);

        // 附件 URL 参与区分
        let img = |url: &str| json!({ "msgtype": "image", "from": { "userid": "bob" }, "create_time": 1, "image": { "url": url, "aeskey": "k" } });
        let i1 = parse_msg_callback("main", &img("https://cdn/1"), None).unwrap();
        let i2 = parse_msg_callback("main", &img("https://cdn/2"), None).unwrap();
        assert!(i1.msg_id.starts_with("ws-fallback:"));
        assert_ne!(i1.msg_id, i2.msg_id);

        // 有 msgid 时保持原值
        let mut with_id = body.clone();
        with_id["msgid"] = json!("abc123");
        assert_eq!(parse_msg_callback("main", &with_id, None).unwrap().msg_id, "abc123");
    }

    #[test]
    fn ws_health_tracks_disconnects_and_kicked_event() {
        let sender = WsBotSender::new(true);
        let h0 = sender.health_snapshot();
        assert_eq!(h0.reconnect_count, 0);
        assert!(!h0.kicked_by_other_client);
        assert!(h0.last_disconnect_reason.is_none());

        sender.record_disconnect("读取帧错误: reset", true);
        let h1 = sender.health_snapshot();
        assert_eq!(h1.reconnect_count, 1);
        assert!(!h1.kicked_by_other_client);
        assert_eq!(h1.last_disconnect_reason.as_deref(), Some("读取帧错误: reset"));
        assert!(h1.last_disconnect_at.is_some());

        sender.record_kicked_by_other_client("disconnected_event：被顶替");
        sender.increment_reconnect_count();
        let h2 = sender.health_snapshot();
        assert_eq!(h2.reconnect_count, 2);
        assert!(h2.kicked_by_other_client);
        assert_eq!(
            h2.last_disconnect_reason.as_deref(),
            Some("disconnected_event：被顶替")
        );
    }

    #[test]
    fn ws_parse_unsupported_msgtype_sets_flag_and_ignores_event() {
        let video = json!({
            "msgid": "m-vid-1",
            "msgtype": "video",
            "chattype": "single",
            "from": { "userid": "alice" },
            "create_time": 1735100000
        });
        let parsed = parse_msg_callback("main", &video, Some("r1".into()))
            .expect("unsupported user msgtype should produce IncomingMessage");
        assert_eq!(parsed.unsupported_msg_type.as_deref(), Some("video"));
        assert!(parsed.text.is_empty());

        let evt = json!({
            "msgid": "m-evt-1",
            "msgtype": "event",
            "from": { "userid": "alice" }
        });
        assert!(parse_msg_callback("main", &evt, None).is_none());
    }

    #[test]
    fn stop_button_card_and_update_frame_match_wecom_spec() {
        let card = build_stop_button_card("stop-abc123", "bot:OrcaMac");
        assert_eq!(card["card_type"], "button_interaction");
        assert_eq!(card["task_id"], "stop-abc123");
        assert_eq!(card["button_list"][0]["key"], STOP_TASK_EVENT_KEY);
        assert_eq!(card["button_list"][0]["style"], 4);
        assert!(card["main_title"]["desc"].as_str().unwrap().contains("bot:OrcaMac"));

        let send_frame = build_send_template_card_frame(
            &ChatScope::Group {
                chat_id: "wr_chat_1".into(),
                user_id: "alice".into(),
            },
            card,
        );
        assert_eq!(send_frame["cmd"], "aibot_send_msg");
        assert_eq!(send_frame["body"]["chatid"], "wr_chat_1");
        assert_eq!(send_frame["body"]["chat_type"], 2);
        assert_eq!(send_frame["body"]["msgtype"], "template_card");
        assert_eq!(send_frame["body"]["template_card"]["task_id"], "stop-abc123");

        let stopped = build_stopped_template_card("stop-abc123", "⏹ 已停止", "已中止当前任务", "已停止");
        let upd_frame = build_update_template_card_frame("req-99", stopped);
        assert_eq!(upd_frame["cmd"], "aibot_respond_update_msg");
        assert_eq!(upd_frame["headers"]["req_id"], "req-99");
        assert_eq!(upd_frame["body"]["response_type"], "update_template_card");
        assert_eq!(upd_frame["body"]["template_card"]["card_type"], "button_interaction");
        assert_eq!(upd_frame["body"]["template_card"]["replace_text"], "已停止");
        assert_eq!(upd_frame["body"]["template_card"]["button_list"][0]["key"], STOP_TASK_DONE_KEY);
    }

    #[test]
    fn followup_card_builds_buttons_with_prefixed_keys() {
        let items = vec![
            "查 CPU".to_string(),
            "看内存".to_string(),
            "磁盘占用".to_string(),
            "多余的一项".to_string(),
        ];
        let card = build_followup_card("task-1", &items).unwrap();
        assert_eq!(card["card_type"], "button_interaction");
        assert_eq!(card["task_id"], "task-1");
        let buttons = card["button_list"].as_array().unwrap();
        assert_eq!(buttons.len(), 3); // 最多 3 个
        assert_eq!(buttons[0]["key"], "followup:task-1:0");
        assert_eq!(buttons[1]["key"], "followup:task-1:1");
        assert_eq!(buttons[2]["key"], "followup:task-1:2");
        assert_eq!(buttons[0]["text"], "查 CPU");

        // 空列表返回 None
        assert!(build_followup_card("task-2", &[]).is_none());
        assert!(build_followup_card("task-3", &["  ".to_string()]).is_none());
    }

    #[test]
    fn confirm_card_builds_approve_and_deny_buttons() {
        let card = build_confirm_card("c-1", "删除 production 目录");
        assert_eq!(card["card_type"], "button_interaction");
        assert_eq!(card["task_id"], "c-1");
        let buttons = card["button_list"].as_array().unwrap();
        assert_eq!(buttons.len(), 2);
        assert_eq!(buttons[0]["key"], "confirm_approve:c-1");
        assert_eq!(buttons[1]["key"], "confirm_deny:c-1");
        assert!(card["main_title"]["desc"].as_str().unwrap().contains("删除 production 目录"));
    }

    #[test]
    fn parse_template_card_event_supports_event_key_and_eventkey() {
        let frame_snake = json!({
            "cmd": "aibot_event_callback",
            "headers": { "req_id": "req-1" },
            "body": {
                "from": { "userid": "alice" },
                "chattype": "group",
                "chatid": "wr_1",
                "msgtype": "event",
                "event": {
                    "eventtype": "template_card_event",
                    "template_card_event": {
                        "card_type": "button_interaction",
                        "event_key": "stop_task",
                        "task_id": "stop-001"
                    }
                }
            }
        });
        let ev1 = parse_template_card_event("main", &frame_snake).expect("should parse snake_case");
        assert_eq!(ev1.account_id, "main");
        assert_eq!(ev1.req_id, "req-1");
        assert_eq!(ev1.task_id, "stop-001");
        assert_eq!(ev1.event_key, "stop_task");
        assert_eq!(ev1.card_type, "button_interaction");
        assert_eq!(
            ev1.scope,
            ChatScope::Group {
                chat_id: "wr_1".into(),
                user_id: "alice".into(),
            }
        );

        let frame_flat = json!({
            "cmd": "aibot_event_callback",
            "headers": { "req_id": "req-2" },
            "body": {
                "from": { "userid": "bob" },
                "chattype": "single",
                "msgtype": "event",
                "event": {
                    "eventtype": "template_card_event",
                    "template_card_event": {
                        "cardtype": "button_interaction",
                        "eventkey": "stop_task",
                        "task_id": "stop-002"
                    }
                }
            }
        });
        let ev2 = parse_template_card_event("OrcaMac", &frame_flat).expect("should parse flat keys");
        assert_eq!(ev2.event_key, "stop_task");
        assert_eq!(ev2.card_type, "button_interaction");
        assert_eq!(ev2.scope, ChatScope::Direct { user_id: "bob".into() });
    }

    #[tokio::test]
    async fn ws_send_waits_for_ack_and_succeeds_on_errcode_zero() {
        let sender = WsBotSender::new(true);
        let (tx, mut rx) = mpsc::channel::<String>(8);
        sender.set_channel_manual_ack_for_test(Some(tx)).await;

        // 1. finish=false 中间进度帧不等待 ACK，立即返回
        sender
            .respond_stream("cb-progress", "s-1", "进度中...", false)
            .await
            .unwrap();
        let prog_raw = rx.recv().await.unwrap();
        let prog: Value = serde_json::from_str(&prog_raw).unwrap();
        assert_eq!(prog["body"]["stream"]["finish"], false);

        // 2. respond_stream(finish=true) 等待 ACK(errcode=0)
        let s1 = sender.clone();
        let h1 = tokio::spawn(async move {
            s1.respond_stream("cb-final", "s-1", "最终内容", true).await
        });
        let raw1 = rx.recv().await.unwrap();
        let v1: Value = serde_json::from_str(&raw1).unwrap();
        assert_eq!(v1["headers"]["req_id"], "cb-final");
        assert_eq!(v1["body"]["stream"]["finish"], true);
        let resolved = sender
            .resolve_pending(Some("cb-final"), &json!({"headers":{"req_id":"cb-final"},"errcode":0,"errmsg":"ok"}))
            .await;
        assert!(resolved);
        h1.await.unwrap().unwrap();

        // 3. send_markdown 等待 ACK(errcode=0)
        let scope = ChatScope::Direct { user_id: "alice".into() };
        let s2 = sender.clone();
        let sc2 = scope.clone();
        let h2 = tokio::spawn(async move { s2.send_markdown(&sc2, "主动推送").await });
        let raw2 = rx.recv().await.unwrap();
        let v2: Value = serde_json::from_str(&raw2).unwrap();
        let rid2 = v2["headers"]["req_id"].as_str().unwrap().to_string();
        assert!(sender
            .resolve_pending(Some(&rid2), &json!({"headers":{"req_id": rid2},"errcode":0,"errmsg":"ok"}))
            .await);
        h2.await.unwrap().unwrap();

        // 4. send_media 等待 ACK(errcode=0)
        let s3 = sender.clone();
        let h3 = tokio::spawn(async move { s3.send_media(&scope, MediaKind::Image, "med-1").await });
        let raw3 = rx.recv().await.unwrap();
        let v3: Value = serde_json::from_str(&raw3).unwrap();
        let rid3 = v3["headers"]["req_id"].as_str().unwrap().to_string();
        assert!(sender
            .resolve_pending(Some(&rid3), &json!({"headers":{"req_id": rid3},"errcode":0,"errmsg":"ok"}))
            .await);
        h3.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn wecom_file_upload_requires_init_chunk_finish_and_send_ack() {
        let dir=tempfile::tempdir().unwrap();
        let path=dir.path().join("test.txt");
        let content=b"WECOMORCA-MEDIA-TEST";
        std::fs::write(&path,content).unwrap();
        let sender=WsBotSender::new(false);
        let (tx,mut rx)=mpsc::channel::<String>(8);
        sender.set_channel_manual_ack_for_test(Some(tx)).await;
        let worker=sender.clone();
        let pending=tokio::spawn(async move {worker.upload_media(&path,MediaKind::File).await});
        use base64::Engine;
        for (cmd,body) in [
            ("aibot_upload_media_init",json!({"upload_id":"fixture-upload"})),
            ("aibot_upload_media_chunk",json!({})),
            ("aibot_upload_media_finish",json!({"media_id":"fixture-media"})),
        ] {
            let raw=tokio::time::timeout(Duration::from_secs(3),rx.recv()).await.unwrap().unwrap();
            let frame:Value=serde_json::from_str(&raw).unwrap();
            assert_eq!(frame["cmd"],cmd);
            if cmd=="aibot_upload_media_chunk" {
                let bytes=base64::engine::general_purpose::STANDARD.decode(frame["body"]["base64_data"].as_str().unwrap()).unwrap();
                assert_eq!(bytes,content);
            }
            let rid=frame["headers"]["req_id"].as_str().unwrap();
            assert!(sender.resolve_pending(Some(rid),&json!({"headers":{"req_id":rid},"errcode":0,"body":body})).await);
        }
        assert_eq!(pending.await.unwrap().unwrap(),"fixture-media");
        let worker=sender.clone();
        let scope=ChatScope::Direct{user_id:"fixture".into()};
        let send=tokio::spawn(async move {worker.send_media(&scope,MediaKind::File,"fixture-media").await});
        let raw=tokio::time::timeout(Duration::from_secs(3),rx.recv()).await.unwrap().unwrap();
        let frame:Value=serde_json::from_str(&raw).unwrap();
        assert_eq!(frame["cmd"],"aibot_send_msg");
        let rid=frame["headers"]["req_id"].as_str().unwrap();
        assert!(sender.resolve_pending(Some(rid),&json!({"headers":{"req_id":rid},"errcode":0})).await);
        assert!(send.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn ws_send_returns_err_on_nonzero_errcode() {
        let sender = WsBotSender::new(true);
        let (tx, mut rx) = mpsc::channel::<String>(4);
        sender.set_channel_manual_ack_for_test(Some(tx)).await;

        let scope = ChatScope::Direct { user_id: "alice".into() };
        let s = sender.clone();
        let h = tokio::spawn(async move { s.send_markdown(&scope, "限流测试").await });
        let raw = rx.recv().await.unwrap();
        let v: Value = serde_json::from_str(&raw).unwrap();
        let rid = v["headers"]["req_id"].as_str().unwrap().to_string();
        sender
            .resolve_pending(
                Some(&rid),
                &json!({"headers":{"req_id": rid},"errcode":45009,"errmsg":"api freq out of limit"}),
            )
            .await;
        let err = h.await.unwrap().unwrap_err().to_string();
        assert!(err.contains("45009"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn ws_send_fails_immediately_on_disconnect() {
        let sender = WsBotSender::new(true);
        let (tx, mut rx) = mpsc::channel::<String>(4);
        sender.set_channel_manual_ack_for_test(Some(tx)).await;

        let scope = ChatScope::Direct { user_id: "alice".into() };
        let s = sender.clone();
        let h = tokio::spawn(async move { s.send_markdown(&scope, "断线测试").await });
        // 确认帧已写出进入等待 ACK 状态
        let _ = rx.recv().await.unwrap();
        // 模拟断线：set_channel(None) 应立即唤醒等待中的 oneshot，而不是干等 10s 超时
        let started = std::time::Instant::now();
        sender.set_channel(None).await;
        let res = tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .expect("断线应立即唤醒等待 ACK 的任务")
            .unwrap();
        assert!(res.is_err());
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}
