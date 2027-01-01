use crate::error::{BridgeError, Result};
use crate::types::{ChatScope, MediaKind};
use crate::wecom::token::AccessTokenCache;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};

/// 企业微信自建应用消息发送客户端（自动处理 access_token 过期重刷重试）
#[derive(Clone)]
pub struct WeComAppClient {
    http: Client,
    api_base_url: String,
    agent_id: i64,
    token_cache: AccessTokenCache,
}

impl WeComAppClient {
    pub fn new(
        http: Client,
        api_base_url: impl Into<String>,
        agent_id: i64,
        token_cache: AccessTokenCache,
    ) -> Self {
        Self {
            http,
            api_base_url: api_base_url.into().trim_end_matches('/').to_string(),
            agent_id,
            token_cache,
        }
    }

    /// 发送文本或 Markdown（企微应用消息单聊/群聊自动适配）
    pub async fn send_markdown(&self, scope: &ChatScope, content: &str) -> Result<()> {
        let payload = match scope {
            ChatScope::Direct { user_id } => json!({
                "touser": user_id,
                "agentid": self.agent_id,
                "msgtype": "markdown",
                "markdown": { "content": content }
            }),
            ChatScope::Group { chat_id, .. } => json!({
                "chatid": chat_id,
                "msgtype": "markdown",
                "markdown": { "content": content }
            }),
        };
        let path = match scope {
            ChatScope::Direct { .. } => "/cgi-bin/message/send",
            ChatScope::Group { .. } => "/cgi-bin/appchat/send",
        };
        self.post_with_retry(path, &payload).await
    }

    pub async fn send_text(&self, scope: &ChatScope, content: &str) -> Result<()> {
        let payload = match scope {
            ChatScope::Direct { user_id } => json!({
                "touser": user_id,
                "agentid": self.agent_id,
                "msgtype": "text",
                "text": { "content": content }
            }),
            ChatScope::Group { chat_id, .. } => json!({
                "chatid": chat_id,
                "msgtype": "text",
                "text": { "content": content }
            }),
        };
        let path = match scope {
            ChatScope::Direct { .. } => "/cgi-bin/message/send",
            ChatScope::Group { .. } => "/cgi-bin/appchat/send",
        };
        self.post_with_retry(path, &payload).await
    }

    /// 发送已上传的临时素材（image / file / voice / video）
    pub async fn send_media(&self, scope: &ChatScope, kind: MediaKind, media_id: &str) -> Result<()> {
        let msgtype = kind.as_wecom_upload_type();
        let payload = match scope {
            ChatScope::Direct { user_id } => json!({
                "touser": user_id,
                "agentid": self.agent_id,
                "msgtype": msgtype,
                msgtype: { "media_id": media_id }
            }),
            ChatScope::Group { chat_id, .. } => json!({
                "chatid": chat_id,
                "msgtype": msgtype,
                msgtype: { "media_id": media_id }
            }),
        };
        let path = match scope {
            ChatScope::Direct { .. } => "/cgi-bin/message/send",
            ChatScope::Group { .. } => "/cgi-bin/appchat/send",
        };
        self.post_with_retry(path, &payload).await
    }

    async fn post_with_retry(&self, path: &str, payload: &Value) -> Result<()> {
        let first = self.post_once(path, payload, false).await;
        match first {
            Err(ref e) if e.is_token_expired() => {
                tracing::warn!("企微 access_token 已过期，自动刷新并重试一次");
                self.post_once(path, payload, true).await
            }
            other => other,
        }
    }

    async fn post_once(&self, path: &str, payload: &Value, force_refresh: bool) -> Result<()> {
        let token = self.token_cache.get_token(force_refresh).await?;
        let url = format!("{}{}", self.api_base_url, path);
        let resp: ApiResp = self
            .http
            .post(&url)
            .query(&[("access_token", token.as_str())])
            .json(payload)
            .send()
            .await?
            .json()
            .await?;

        if resp.errcode != 0 {
            return Err(BridgeError::WeComApi {
                code: resp.errcode,
                message: resp.errmsg,
            });
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct ApiResp {
    errcode: i64,
    #[serde(default)]
    errmsg: String,
}
