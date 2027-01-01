use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// 接入渠道来源，决定回复走长连接还是自建应用 REST API
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    WsBot,
    CallbackApp,
}

/// 会话范围：单聊 / 群聊
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChatScope {
    Direct { user_id: String },
    Group { chat_id: String, user_id: String },
}

impl ChatScope {
    pub fn user_id(&self) -> &str {
        match self {
            ChatScope::Direct { user_id } => user_id,
            ChatScope::Group { user_id, .. } => user_id,
        }
    }

    pub fn chat_id(&self) -> Option<&str> {
        match self {
            ChatScope::Direct { .. } => None,
            ChatScope::Group { chat_id, .. } => Some(chat_id),
        }
    }

    pub fn is_group(&self) -> bool {
        matches!(self, ChatScope::Group { .. })
    }
}

/// Display only: names are not authentication identities. Keep one bounded,
/// readable line and discard control/bidi override characters.
pub(crate) fn sanitize_sender_name(value: &str) -> Option<String> {
    let clean: String = value.chars().map(|c| {
        if c.is_control() || matches!(c,'\u{061c}'|'\u{200e}'|'\u{200f}'|'\u{202a}'..='\u{202e}'|'\u{2066}'..='\u{2069}') {
            ' '
        } else { c }
    }).collect();
    let line=clean.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.is_empty() { return None; }
    const MAX_CHARS: usize=40;
    if line.chars().count()>MAX_CHARS {
        Some(line.chars().take(MAX_CHARS-1).chain(std::iter::once('…')).collect())
    } else { Some(line) }
}

/// 入站附件的原始描述（尚未下载解密）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum IncomingAttachment {
    /// 智能机器人长连接下发的加密 CDN 资源
    EncryptedUrl {
        kind: MediaKind,
        url: String,
        aes_key: String,
        md5: Option<String>,
        file_name: Option<String>,
        file_size: Option<u64>,
    },
    /// 自建应用回调下发的临时素材 media_id（3 天有效期）
    WeComMediaId {
        kind: MediaKind,
        media_id: String,
        file_name: Option<String>,
        file_ext: Option<String>,
        file_size: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    Image,
    File,
    Voice,
    Video,
}

impl MediaKind {
    pub fn as_wecom_upload_type(&self) -> &'static str {
        match self {
            MediaKind::Image => "image",
            MediaKind::Voice => "voice",
            MediaKind::Video => "video",
            MediaKind::File => "file",
        }
    }

    pub fn default_ext(&self) -> &'static str {
        match self {
            MediaKind::Image => "png",
            MediaKind::Voice => "amr",
            MediaKind::Video => "mp4",
            MediaKind::File => "bin",
        }
    }

    pub fn label_zh(&self) -> &'static str {
        match self {
            MediaKind::Image => "图片",
            MediaKind::Voice => "语音",
            MediaKind::Video => "视频",
            MediaKind::File => "文件",
        }
    }
}

/// 下载并解密落盘后的本地附件
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedAttachment {
    pub kind: MediaKind,
    pub file_name: String,
    pub local_path: PathBuf,
    pub mime_type: String,
    pub size_bytes: u64,
    pub sha256_or_md5: Option<String>,
    /// 图片场景下可选的 base64 data URI（供支持视觉的模型直接内联）
    pub inline_data_uri: Option<String>,
}

/// 统一的入站消息模型（屏蔽长连接 JSON 与自建应用 XML 差异）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncomingMessage {
    /// 所属企微账号标识（旧版单账号模式固定为 `"default"`）
    pub account_id: String,
    pub transport: TransportKind,
    pub msg_id: String,
    /// 长连接流式回复必须透传原始 req_id
    pub req_id: Option<String>,
    /// 是否显式 @ 了机器人（单聊默认为 true）
    pub mentioned: bool,
    pub scope: ChatScope,
    pub text: String,
    /// 发送者显示名（长连接报文 `from.name` 等字段，若有）；仅用于回复头部展示，拿不到时为 None
    pub sender_name: Option<String>,
    pub attachments: Vec<IncomingAttachment>,
    /// 暂不支持的企微用户消息类型（如 video/location/link/merged_msg 等）；Some 时由路由层回复友好提示
    pub unsupported_msg_type: Option<String>,
    pub created_at: i64,
}

/// Orca 返回的生成附件（本地文件或图片）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutgoingAttachment {
    pub kind: MediaKind,
    pub file_name: String,
    pub local_path: PathBuf,
}

/// 统一出站回复
#[derive(Debug, Clone)]
pub struct OutgoingMessage {
    pub text: String,
    pub attachments: Vec<OutgoingAttachment>,
}

/// 存入 SQLite 的历史对话条目
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub role: String, // "user" | "assistant" | "system"
    pub content: String,
    pub attachments_json: Option<String>,
    pub created_at: i64,
}

/// 会话元数据
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRecord {
    pub session_key: String,
    pub orca_session_id: String,
    pub bot_alias: String,
    pub bot_id: String,
    pub summary: Option<String>,
    pub turn_count: u64,
    pub updated_at: i64,
}

/// 企微长连接模板卡片按钮点击事件（template_card_event）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateCardEvent {
    pub account_id: String,
    /// 透传给 aibot_respond_update_msg 的原始 req_id（5 秒内有效）
    pub req_id: String,
    pub task_id: String,
    pub event_key: String,
    pub scope: ChatScope,
    pub card_type: String,
}
