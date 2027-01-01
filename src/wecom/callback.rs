use crate::crypto::WxBizMsgCrypt;
use crate::error::{BridgeError, Result};
use crate::session::SessionStore;
use crate::types::{ChatScope, IncomingAttachment, IncomingMessage, MediaKind, TransportKind};
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use chrono::Utc;
use quick_xml::events::Event;
use quick_xml::Reader;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Clone)]
pub struct CallbackState {
    pub account_id: String,
    /// 计算 MsgId 去重键时使用的账号标识；迁移而来的账号为 `"default"`（沿用旧版裸 MsgId）。
    pub session_key_id: String,
    pub crypt: Arc<WxBizMsgCrypt>,
    pub tx: mpsc::Sender<IncomingMessage>,
    pub store: SessionStore,
    pub dedup_ttl_hours: u64,
    /// 热加载禁用/移除账号时置 false，使仍挂载的回调路由立即拒收新消息。
    pub enabled: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Debug, Deserialize)]
pub struct CallbackQuery {
    pub msg_signature: String,
    pub timestamp: String,
    pub nonce: String,
    pub echostr: Option<String>,
}

/// 构建单个回调路径的 Axum 子路由（供多账号按 listen_addr 合并）
pub fn build_callback_route(callback_path: &str, state: CallbackState) -> Router {
    Router::new()
        .route(callback_path, get(handle_verify).post(handle_callback))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(state)
}

/// 构建 Axum 回调路由（GET URL 验证 + POST 异步消息入队 + /healthz）
pub fn build_router(callback_path: &str, state: CallbackState) -> Router {
    Router::new()
        .route("/healthz", get(|| async { (StatusCode::OK, "ok") }))
        .merge(build_callback_route(callback_path, state))
}

async fn handle_verify(
    State(state): State<CallbackState>,
    Query(q): Query<CallbackQuery>,
) -> impl IntoResponse {
    let Some(echostr) = q.echostr else {
        return (StatusCode::BAD_REQUEST, "missing echostr".to_string());
    };
    match state
        .crypt
        .verify_url(&q.msg_signature, &q.timestamp, &q.nonce, &echostr)
    {
        Ok(plain) => (StatusCode::OK, plain),
        Err(e) => {
            tracing::warn!(error = %e, "企微回调 URL 验证失败");
            (StatusCode::FORBIDDEN, "signature invalid".to_string())
        }
    }
}

/// 回调时间戳最大允许偏差（秒），防止重放过期报文
const CALLBACK_MAX_TIMESTAMP_SKEW_SECS: i64 = 300;

/// 关键设计：验签解密并入有界队列后**立即返回 200**，严格保证在企微 5 秒超时窗口内响应
async fn handle_callback(
    State(state): State<CallbackState>,
    Query(q): Query<CallbackQuery>,
    body: String,
) -> impl IntoResponse {
    if !crate::crypto::is_timestamp_fresh(&q.timestamp, CALLBACK_MAX_TIMESTAMP_SKEW_SECS) {
        tracing::warn!(
            account_id = %state.account_id,
            timestamp = %q.timestamp,
            "企微回调请求时间戳过期或非法，已拒绝"
        );
        return (StatusCode::FORBIDDEN, "timestamp expired");
    }

    if !state.enabled.load(std::sync::atomic::Ordering::Acquire) {
        tracing::info!(account_id = %state.account_id, "账号已停用，暂不接收新的回调消息");
        return (StatusCode::SERVICE_UNAVAILABLE, "account disabled");
    }

    if !crate::router::intake_open().await {
        tracing::info!(account_id = %state.account_id, "进程正在退出，暂不接收新的回调消息");
        return (StatusCode::SERVICE_UNAVAILABLE, "shutting down");
    }

    let outer = match parse_xml_fields(&body) {
        Ok(map) => map,
        Err(e) => {
            tracing::warn!(error = %e, "外层 XML 解析失败");
            return (StatusCode::BAD_REQUEST, "bad xml");
        }
    };
    let Some(encrypt) = outer.get("Encrypt") else {
        return (StatusCode::BAD_REQUEST, "missing Encrypt");
    };

    let inner_xml = match state
        .crypt
        .decrypt_msg(&q.msg_signature, &q.timestamp, &q.nonce, encrypt)
    {
        Ok(xml) => xml,
        Err(e) => {
            tracing::warn!(error = %e, "企微回调报文验签解密失败");
            return (StatusCode::FORBIDDEN, "decrypt failed");
        }
    };

    let fields = match parse_xml_fields(&inner_xml) {
        Ok(map) => map,
        Err(e) => {
            tracing::warn!(error = %e, "内层明文 XML 解析失败");
            return (StatusCode::OK, "success");
        }
    };

    if let Some(mut msg) = map_xml_to_incoming(&fields) {
        msg.account_id = state.account_id.clone();
        // 持有接入门控读锁直到入队完成（含去重写入），关停 close_intake 返回后不会再有新消息入队
        let Some(_intake_permit) = crate::router::intake_gate().acquire_enqueue().await else {
            tracing::info!(account_id = %state.account_id, "进程正在退出，暂不接收新的回调消息");
            return (StatusCode::SERVICE_UNAVAILABLE, "shutting down");
        };
        // MsgId 幂等去重（按账号隔离命名空间）：企微超时重试不会重复触发 Orca 执行，不同企微账号同 MsgId 也不互撞
        let dedup_id = SessionStore::dedup_key(&state.session_key_id, &msg.msg_id);
        match state
            .store
            .record_inbound(dedup_id.clone(), state.dedup_ttl_hours, Some(msg.clone()))
            .await
        {
            Ok(true) => {
                if let Err(e) = state.tx.try_send(msg) {
                    tracing::error!(
                        account_id = %state.account_id,
                        error = %e,
                        dedup_id = %dedup_id,
                        "入站消息队列已满或已关闭，回滚去重标记以便重试"
                    );
                    let _ = state.store.remove_processed_msg(dedup_id).await;
                    return (StatusCode::SERVICE_UNAVAILABLE, "queue full");
                }
            }
            Ok(false) => {
                tracing::debug!(account_id = %state.account_id, dedup_id = %dedup_id, "跳过重复回调 MsgId");
            }
            Err(e) => {
                tracing::error!(account_id = %state.account_id, error = %e, "MsgId 判重写入失败");
                return (StatusCode::INTERNAL_SERVER_ERROR, "dedup error");
            }
        }
    }

    (StatusCode::OK, "success")
}

/// 解析扁平企微回调 XML 为键值 Map（兼容 CDATA 与普通文本节点）
pub fn parse_xml_fields(xml: &str) -> Result<HashMap<String, String>> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut map: HashMap<String, String> = HashMap::new();
    let mut current_tag: Option<String> = None;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if name != "xml" {
                    current_tag = Some(name);
                }
            }
            Ok(Event::Text(e)) => {
                if let Some(ref tag) = current_tag {
                    let val = e
                        .unescape()
                        .map_err(|err| BridgeError::Xml(err.to_string()))?
                        .into_owned();
                    map.entry(tag.clone()).or_default().push_str(&val);
                }
            }
            Ok(Event::CData(e)) => {
                if let Some(ref tag) = current_tag {
                    let val = std::str::from_utf8(e.as_ref())
                        .map_err(|err| BridgeError::Xml(err.to_string()))?
                        .to_string();
                    map.entry(tag.clone()).or_default().push_str(&val);
                }
            }
            Ok(Event::End(_)) => {
                current_tag = None;
            }
            Ok(Event::Eof) => break,
            Err(err) => return Err(BridgeError::Xml(err.to_string())),
            _ => {}
        }
    }

    Ok(map)
}

fn map_xml_to_incoming(fields: &HashMap<String, String>) -> Option<IncomingMessage> {
    let msg_type = fields.get("MsgType")?.as_str();
    if msg_type == "event" {
        return None;
    }

    let from_user = fields.get("FromUserName")?.trim().to_string();
    if from_user.is_empty() {
        return None;
    }
    let msg_id = fields
        .get("MsgId")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| fallback_callback_msg_id(fields));
    let created_at = fields
        .get("CreateTime")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or_else(|| Utc::now().timestamp());
    let scope = match fields.get("ChatId") {
        Some(chat_id) if !chat_id.is_empty() => ChatScope::Group {
            chat_id: chat_id.clone(),
            user_id: from_user,
        },
        _ => ChatScope::Direct { user_id: from_user },
    };

    let mut text = String::new();
    let mut attachments = Vec::new();
    let mut unsupported_msg_type: Option<String> = None;

    match msg_type {
        "text" => {
            text = fields.get("Content").cloned().unwrap_or_default();
        }
        "image" => {
            if let Some(media_id) = fields.get("MediaId") {
                attachments.push(IncomingAttachment::WeComMediaId {
                    kind: MediaKind::Image,
                    media_id: media_id.clone(),
                    file_name: None,
                    file_ext: Some("png".into()),
                    file_size: None,
                });
            }
        }
        "file" => {
            if let Some(media_id) = fields.get("MediaId") {
                attachments.push(IncomingAttachment::WeComMediaId {
                    kind: MediaKind::File,
                    media_id: media_id.clone(),
                    file_name: fields.get("FileName").cloned(),
                    file_ext: fields.get("FileExt").cloned(),
                    file_size: fields.get("FileTotalLen").and_then(|v| v.parse().ok()),
                });
            }
        }
        "voice" => {
            if let Some(media_id) = fields.get("MediaId") {
                attachments.push(IncomingAttachment::WeComMediaId {
                    kind: MediaKind::Voice,
                    media_id: media_id.clone(),
                    file_name: None,
                    file_ext: fields.get("Format").cloned().or_else(|| Some("amr".into())),
                    file_size: None,
                });
            }
            if let Some(rec) = fields.get("Recognition") {
                text = rec.clone();
            }
        }
        "video" => {
            if let Some(media_id) = fields.get("MediaId") {
                attachments.push(IncomingAttachment::WeComMediaId {
                    kind: MediaKind::Video,
                    media_id: media_id.clone(),
                    file_name: None,
                    file_ext: Some("mp4".into()),
                    file_size: None,
                });
            }
        }
        other => {
            if other.trim().is_empty() {
                return None;
            }
            tracing::debug!(msg_type = other, "收到暂不支持的企微回调消息类型，交由路由层回复提示");
            unsupported_msg_type = Some(other.to_string());
        }
    }

    Some(IncomingMessage {
        account_id: "default".to_string(),
        transport: TransportKind::CallbackApp,
        msg_id,
        req_id: None,
        mentioned: !scope.is_group(),
        scope,
        text,
        // 自建应用回调 XML 只有 FromUserName（userid），拿不到显示名
        sender_name: None,
        attachments,
        unsupported_msg_type,
        created_at,
    })
}


/// 回调缺少 MsgId（或为空）时的确定性去重 ID：fallback:<sha256 hex>。
///
/// 企微超时重试会原样重发同一报文，因此用报文自身的稳定字段
/// (MsgType, FromUserName, ChatId/ToUserName, CreateTime, Content, MediaId, PicUrl, Recognition, Event, EventKey,
/// ThumbMediaId, Title, Description, Url, Location_X, Location_Y, Scale, Label)
/// 计算 SHA-256，保证重试命中同一去重键；各字段带长度前缀，避免拼接歧义。
///
/// 协议固有边界：若同一用户在同一秒内连发两条完全相同的纯文本且报文都没有 MsgId，
/// 这些稳定字段完全一致，无法区分「企微重试」与「用户连发」，后者会被当作重复丢弃。
fn fallback_callback_msg_id(fields: &HashMap<String, String>) -> String {
    let get = |k: &str| fields.get(k).map(|s| s.trim()).unwrap_or("");
    let chat_id = get("ChatId");
    let chat_or_to = if chat_id.is_empty() { get("ToUserName") } else { chat_id };
    let parts = [
        get("MsgType"),
        get("FromUserName"),
        chat_or_to,
        get("CreateTime"),
        get("Content"),
        get("MediaId"),
        get("PicUrl"),
        get("Recognition"),
        get("Event"),
        get("EventKey"),
        get("ThumbMediaId"),
        get("Title"),
        get("Description"),
        get("Url"),
        get("Location_X"),
        get("Location_Y"),
        get("Scale"),
        get("Label"),
    ];
    let mut buf: Vec<u8> = Vec::new();
    for part in parts {
        buf.extend_from_slice(&(part.len() as u64).to_be_bytes());
        buf.extend_from_slice(part.as_bytes());
    }
    format!("fallback:{}", hex::encode(crate::crypto::sha256_bytes(&buf)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_file_xml_with_cdata() {
        let xml = r#"
        <xml>
          <ToUserName><![CDATA[ww123]]></ToUserName>
          <FromUserName><![CDATA[alice]]></FromUserName>
          <CreateTime>1735100001</CreateTime>
          <MsgType><![CDATA[file]]></MsgType>
          <FileName><![CDATA[report.pdf]]></FileName>
          <FileExt><![CDATA[pdf]]></FileExt>
          <MediaId><![CDATA[MEDIA_ABC]]></MediaId>
          <FileTotalLen>4096</FileTotalLen>
          <MsgId>99887766</MsgId>
        </xml>"#;

        let fields = parse_xml_fields(xml).unwrap();
        let msg = map_xml_to_incoming(&fields).unwrap();
        assert_eq!(msg.msg_id, "99887766");
        assert_eq!(msg.attachments.len(), 1);
    }

    #[tokio::test]
    async fn rejects_expired_timestamp_callback() {
        let db_path = std::env::temp_dir().join(format!("wecom-cb-test-{}.db", uuid::Uuid::new_v4()));
        let store = SessionStore::open(&db_path).unwrap();
        let aes_key = base64::Engine::encode(&base64::engine::general_purpose::STANDARD_NO_PAD, [7u8; 32]);
        let crypt = Arc::new(WxBizMsgCrypt::new("tok", &aes_key, "ww123").unwrap());
        let (tx, _rx) = mpsc::channel(4);
        let state = CallbackState {
            account_id: "default".into(),
            session_key_id: "default".into(),
            crypt,
            tx,
            store,
            dedup_ttl_hours: 72,
            enabled: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };

        // 过期 1 小时的时间戳应被直接拦截返回 403
        let expired_ts = (Utc::now().timestamp() - 3600).to_string();
        let resp = handle_callback(
            State(state.clone()),
            Query(CallbackQuery {
                msg_signature: "sig".into(),
                timestamp: expired_ts,
                nonce: "123".into(),
                echostr: None,
            }),
            "<xml><Encrypt>abc</Encrypt></xml>".to_string(),
        )
        .await
        .into_response();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        // 非数字时间戳也应被拦截返回 403
        let resp_bad = handle_callback(
            State(state.clone()),
            Query(CallbackQuery {
                msg_signature: "sig".into(),
                timestamp: "not-a-timestamp".into(),
                nonce: "123".into(),
                echostr: None,
            }),
            "<xml><Encrypt>abc</Encrypt></xml>".to_string(),
        )
        .await
        .into_response();
        assert_eq!(resp_bad.status(), StatusCode::FORBIDDEN);

        // 当前时间戳应通过新鲜度检查（继续进入 XML 校验并返回 400 missing Encrypt）
        let fresh_ts = Utc::now().timestamp().to_string();
        let resp_fresh = handle_callback(
            State(state),
            Query(CallbackQuery {
                msg_signature: "sig".into(),
                timestamp: fresh_ts,
                nonce: "123".into(),
                echostr: None,
            }),
            "<xml></xml>".to_string(),
        )
        .await
        .into_response();
        assert_eq!(resp_fresh.status(), StatusCode::BAD_REQUEST);

        let _ = std::fs::remove_file(&db_path);
    }
    #[test]
    fn sha256_matches_known_vectors() {
        assert_eq!(
            hex::encode(crate::crypto::sha256_bytes(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex::encode(crate::crypto::sha256_bytes(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // 跨分组（> 55 字节）输入
        assert_eq!(
            hex::encode(crate::crypto::sha256_bytes(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq")),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn sender_identity_callback_xml_uses_only_from_user_name() {
        let xml=text_xml("<MsgId>1</MsgId>","hello");
        let id="woDEMO0123456789ABCDEFGHIJKLTEST";
        let xml=xml.replace("<![CDATA[alice]]>",&format!("<![CDATA[{id}]]>"));
        let mut fields=parse_xml_fields(&xml).unwrap();
        let incoming=map_xml_to_incoming(&fields).unwrap();
        assert_eq!(incoming.scope,ChatScope::Direct{user_id:id.into()});
        assert!(incoming.sender_name.is_none());
        fields.remove("FromUserName");
        fields.insert("userid".into(),"alice".into());
        fields.insert("Name".into(),"Alice".into());
        assert!(map_xml_to_incoming(&fields).is_none());
        fields.insert("FromUserName".into(),"  ".into());
        assert!(map_xml_to_incoming(&fields).is_none());
    }

    fn text_xml(msg_id_line: &str, content: &str) -> String {
        format!(
            "<xml><ToUserName><![CDATA[ww123]]></ToUserName><FromUserName><![CDATA[alice]]></FromUserName>\
             <CreateTime>1735100001</CreateTime><MsgType><![CDATA[text]]></MsgType>\
             <Content><![CDATA[{content}]]></Content>{msg_id_line}</xml>"
        )
    }

    #[test]
    fn missing_msg_id_uses_deterministic_fallback_for_retries() {
        let a = map_xml_to_incoming(&parse_xml_fields(&text_xml("", "你好")).unwrap()).unwrap();
        // 企微重试原样重发：再次解析必须得到相同的去重 ID
        let b = map_xml_to_incoming(&parse_xml_fields(&text_xml("", "你好")).unwrap()).unwrap();
        assert!(a.msg_id.starts_with("fallback:"), "{}", a.msg_id);
        assert_eq!(a.msg_id.len(), "fallback:".len() + 64);
        assert_eq!(a.msg_id, b.msg_id);

        // 空 MsgId 与缺失 MsgId 等价
        let empty = map_xml_to_incoming(&parse_xml_fields(&text_xml("<MsgId></MsgId>", "你好")).unwrap()).unwrap();
        assert_eq!(empty.msg_id, a.msg_id);

        // 不同正文 / 不同时间是不同消息
        let other = map_xml_to_incoming(&parse_xml_fields(&text_xml("", "再见")).unwrap()).unwrap();
        assert_ne!(other.msg_id, a.msg_id);
        let later_xml = text_xml("", "你好").replace("1735100001", "1735100002");
        let later = map_xml_to_incoming(&parse_xml_fields(&later_xml).unwrap()).unwrap();
        assert_ne!(later.msg_id, a.msg_id);

        // 有 MsgId 时保持原值
        let with_id = map_xml_to_incoming(&parse_xml_fields(&text_xml("<MsgId>42</MsgId>", "你好")).unwrap()).unwrap();
        assert_eq!(with_id.msg_id, "42");
    }

    #[test]
    fn missing_msg_id_media_fallback_distinguishes_media_id() {
        let mk = |media: &str| {
            format!(
                "<xml><ToUserName>ww123</ToUserName><FromUserName>bob</FromUserName><CreateTime>1735100001</CreateTime>\
                 <MsgType><![CDATA[image]]></MsgType><MediaId><![CDATA[{media}]]></MediaId><PicUrl><![CDATA[https://x/{media}]]></PicUrl></xml>"
            )
        };
        let a1 = map_xml_to_incoming(&parse_xml_fields(&mk("M1")).unwrap()).unwrap();
        let a2 = map_xml_to_incoming(&parse_xml_fields(&mk("M1")).unwrap()).unwrap();
        let b = map_xml_to_incoming(&parse_xml_fields(&mk("M2")).unwrap()).unwrap();
        assert_eq!(a1.msg_id, a2.msg_id);
        assert_ne!(a1.msg_id, b.msg_id);
    }

    #[test]
    fn missing_msg_id_fallback_distinguishes_link_and_location_fields() {
        let mk = |title: &str, x: &str| {
            format!(
                "<xml><ToUserName>ww123</ToUserName><FromUserName>bob</FromUserName><CreateTime>1735100001</CreateTime>\
                 <MsgType><![CDATA[link]]></MsgType><Title><![CDATA[{title}]]></Title><Url><![CDATA[https://x/a]]></Url>\
                 <Location_X>{x}</Location_X></xml>"
            )
        };
        let id = |xml: String| fallback_callback_msg_id(&parse_xml_fields(&xml).unwrap());
        let a = id(mk("标题A", "31.2"));
        assert_eq!(a, id(mk("标题A", "31.2")), "重试必须命中同一去重键");
        assert_ne!(a, id(mk("标题B", "31.2")));
        assert_ne!(a, id(mk("标题A", "30.1")));
    }

    #[test]
    fn callback_unsupported_msgtype_sets_flag_and_event_ignored() {
        let loc_xml = r#"<xml><ToUserName><![CDATA[corp]]></ToUserName><FromUserName><![CDATA[alice]]></FromUserName><CreateTime>1735100002</CreateTime><MsgType><![CDATA[location]]></MsgType><Location_X>39.9</Location_X><Location_Y>116.4</Location_Y><MsgId>9001</MsgId></xml>"#;
        let fields = parse_xml_fields(loc_xml).unwrap();
        let msg = map_xml_to_incoming(&fields).expect("location should map to unsupported");
        assert_eq!(msg.unsupported_msg_type.as_deref(), Some("location"));
        assert!(msg.mentioned);

        let evt_xml = r#"<xml><ToUserName><![CDATA[corp]]></ToUserName><FromUserName><![CDATA[alice]]></FromUserName><CreateTime>1735100003</CreateTime><MsgType><![CDATA[event]]></MsgType><Event><![CDATA[subscribe]]></Event></xml>"#;
        let evt_fields = parse_xml_fields(evt_xml).unwrap();
        assert!(map_xml_to_incoming(&evt_fields).is_none());
    }
}