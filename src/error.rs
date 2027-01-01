use thiserror::Error;

pub type Result<T> = std::result::Result<T, BridgeError>;

#[derive(Debug, Error)]
pub enum BridgeError {
    #[error("配置错误: {0}")]
    Config(String),

    #[error("加解密错误: {0}")]
    Crypto(String),

    #[error("签名校验失败")]
    InvalidSignature,

    #[error("XML 解析错误: {0}")]
    Xml(String),

    #[error("JSON 序列化/解析错误: {0}")]
    Json(#[from] serde_json::Error),

    #[error("数据库错误: {0}")]
    Database(#[from] rusqlite::Error),

    #[error("HTTP 请求错误: {0}")]
    Http(#[from] reqwest::Error),

    #[error("IO 错误: {0}")]
    Io(#[from] std::io::Error),

    #[error("媒体校验失败: {0}")]
    Media(String),

    #[error("企微 API 错误 (errcode={code}): {message}")]
    WeComApi { code: i64, message: String },

    #[error("Orca API 错误 (status={status}): {message}")]
    OrcaApi { status: i32, message: String },

    #[error("WebSocket 错误: {0}")]
    WebSocket(String),

    #[error("内部任务错误: {0}")]
    Internal(String),
}

impl BridgeError {
    /// 企业微信 access_token 过期或无效错误码
    pub fn is_token_expired(&self) -> bool {
        matches!(
            self,
            BridgeError::WeComApi { code, .. } if *code == 40014 || *code == 42001 || *code == 40001
        )
    }
}
