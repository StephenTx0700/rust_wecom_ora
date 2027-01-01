use crate::error::{BridgeError, Result};
use reqwest::Client;
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[derive(Clone)]
struct CachedToken {
    value: String,
    expires_at: Instant,
}

/// 线程安全的企业微信自建应用 access_token 缓存（Single-Flight 防并发击穿）
#[derive(Clone)]
pub struct AccessTokenCache {
    http: Client,
    api_base_url: String,
    corp_id: String,
    corp_secret: String,
    state: Arc<Mutex<Option<CachedToken>>>,
}

impl AccessTokenCache {
    pub fn new(
        http: Client,
        api_base_url: impl Into<String>,
        corp_id: impl Into<String>,
        corp_secret: impl Into<String>,
    ) -> Self {
        Self {
            http,
            api_base_url: api_base_url.into().trim_end_matches('/').to_string(),
            corp_id: corp_id.into(),
            corp_secret: corp_secret.into(),
            state: Arc::new(Mutex::new(None)),
        }
    }

    /// 获取可用 token；`force_refresh = true` 时强制重刷（如遇到 40014 / 42001 错误码）
    pub async fn get_token(&self, force_refresh: bool) -> Result<String> {
        let mut guard = self.state.lock().await;
        if !force_refresh {
            if let Some(ref cached) = *guard {
                if Instant::now() < cached.expires_at {
                    return Ok(cached.value.clone());
                }
            }
        }

        let url = format!("{}/cgi-bin/gettoken", self.api_base_url);
        let resp: GetTokenResp = self
            .http
            .get(&url)
            .query(&[
                ("corpid", self.corp_id.as_str()),
                ("corpsecret", self.corp_secret.as_str()),
            ])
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

        let token = resp
            .access_token
            .ok_or_else(|| BridgeError::WeComApi {
                code: -1,
                message: "gettoken 未返回 access_token".into(),
            })?;
        // 提前 180 秒失效，避免边界过期
        let ttl = resp.expires_in.unwrap_or(7200).saturating_sub(180).max(60);
        *guard = Some(CachedToken {
            value: token.clone(),
            expires_at: Instant::now() + Duration::from_secs(ttl),
        });
        Ok(token)
    }
}

#[derive(Deserialize)]
struct GetTokenResp {
    errcode: i64,
    #[serde(default)]
    errmsg: String,
    access_token: Option<String>,
    expires_in: Option<u64>,
}
