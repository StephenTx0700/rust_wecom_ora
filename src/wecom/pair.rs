use crate::error::{BridgeError, Result};
use reqwest::Client;
use serde::Deserialize;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use toml_edit::{value, DocumentMut, Item, Table};

pub const DEFAULT_PAIR_BASE_URL: &str = "https://work.weixin.qq.com";
pub const DEFAULT_PAIR_SOURCE: &str = "wecom-orca-bridge";

/// 扫码创建会话信息（由 /ai/qc/generate 返回）
#[derive(Debug, Clone)]
pub struct PairSession {
    pub scode: String,
    pub auth_url: String,
}

/// 扫码成功后的长连接凭证
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairedBotCredentials {
    pub bot_id: String,
    pub secret: String,
}

/// /ai/qc/query_result 轮询状态
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PairStatus {
    /// 等待用户扫码
    Waiting,
    /// 已扫码，等待在手机企微确认创建
    Scanned,
    /// 已确认创建，拿到 botid 与 secret
    Success(PairedBotCredentials),
    /// 二维码已过期
    Expired,
    /// 用户取消或接口拒绝
    Failed(String),
}

/// 企微智能机器人扫码一键创建与关联客户端
///
/// 说明：`/ai/qc/*` 属于企业微信 AI 助手快捷配对接口（非长期承诺稳定的开放平台标准 API），
/// 实现上做了嵌套 `data` 与扁平 JSON 双重兼容，并保留手动配置 `bot_id` / `secret` 的兜底路径。
#[derive(Clone)]
pub struct WeComQrPairClient {
    http: Client,
    base_url: String,
    source: String,
    plat: u8,
}

impl WeComQrPairClient {
    pub fn new(http: Client, base_url: impl Into<String>, source: impl Into<String>) -> Self {
        Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            source: source.into(),
            plat: detect_platform_code(),
        }
    }

    /// 1. 请求 `/ai/qc/generate` 获取 `scode` 与用于渲染二维码的 `auth_url`
    pub async fn generate_qr(&self) -> Result<PairSession> {
        let url = format!("{}/ai/qc/generate", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[
                ("source", self.source.as_str()),
                ("plat", &self.plat.to_string()),
            ])
            .send()
            .await?
            .error_for_status()?;
        let body: serde_json::Value = resp.json().await?;
        parse_generate_response(&body)
    }

    /// 2. 请求 `/ai/qc/query_result?scode=...` 查询当前扫码状态
    pub async fn query_result(&self, scode: &str) -> Result<PairStatus> {
        let url = format!("{}/ai/qc/query_result", self.base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[("scode", scode)])
            .send()
            .await?
            .error_for_status()?;
        let body: serde_json::Value = resp.json().await?;
        parse_query_response(&body)
    }

    /// 3. 完整轮询流程：持续查询直到成功、过期、失败、超时或收到退出信号
    pub async fn poll_until_done(
        &self,
        scode: &str,
        poll_interval: Duration,
        timeout: Duration,
        mut shutdown: watch::Receiver<bool>,
        mut on_status: impl FnMut(&PairStatus),
    ) -> Result<PairedBotCredentials> {
        let deadline = Instant::now() + timeout;
        let interval = poll_interval.max(Duration::from_secs(1));
        let mut last_status = PairStatus::Waiting;

        loop {
            if Instant::now() >= deadline {
                return Err(BridgeError::WeComApi {
                    code: -2,
                    message: "扫码配对超时，请重新执行 pair 命令获取新二维码".into(),
                });
            }

            let status = self.query_result(scode).await?;
            if status != last_status {
                on_status(&status);
                last_status = status.clone();
            }

            match status {
                PairStatus::Success(creds) => return Ok(creds),
                PairStatus::Expired => {
                    return Err(BridgeError::WeComApi {
                        code: -3,
                        message: "二维码已过期，请重新执行 pair 命令".into(),
                    });
                }
                PairStatus::Failed(reason) => {
                    return Err(BridgeError::WeComApi {
                        code: -4,
                        message: format!("扫码配对失败: {reason}"),
                    });
                }
                PairStatus::Waiting | PairStatus::Scanned => {}
            }

            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return Err(BridgeError::Internal("用户已取消扫码配对".into()));
                    }
                }
            }
        }
    }
}

/// 平台编码（沿用企微快捷配对约定：macOS=1, Windows=2, Linux=3）
pub fn detect_platform_code() -> u8 {
    if cfg!(target_os = "macos") {
        1
    } else if cfg!(target_os = "windows") {
        2
    } else {
        3
    }
}

/// 使用 `qrcode` crate 在终端渲染紧凑型 Unicode 二维码
pub fn render_terminal_qr(content: &str) -> Result<String> {
    let code = qrcode::QrCode::new(content.as_bytes())
        .map_err(|e| BridgeError::Internal(format!("生成二维码失败: {e}")))?;
    let rendered = code
        .render::<qrcode::render::unicode::Dense1x2>()
        .dark_color(qrcode::render::unicode::Dense1x2::Light)
        .light_color(qrcode::render::unicode::Dense1x2::Dark)
        .quiet_zone(true)
        .build();
    Ok(rendered)
}

/// 解析 `/ai/qc/generate` 响应（兼容 `{ data: { scode, auth_url } }` 与扁平结构）
pub fn parse_generate_response(body: &serde_json::Value) -> Result<PairSession> {
    if let Some(errcode) = body.get("errcode").and_then(|v| v.as_i64()) {
        if errcode != 0 {
            let errmsg = body
                .get("errmsg")
                .and_then(|v| v.as_str())
                .unwrap_or("generate failed");
            return Err(BridgeError::WeComApi {
                code: errcode,
                message: errmsg.to_string(),
            });
        }
    }

    let node = body.get("data").unwrap_or(body);
    let scode = node
        .get("scode")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| BridgeError::WeComApi {
            code: -1,
            message: "generate 响应缺少 scode 字段".into(),
        })?;
    let auth_url = node
        .get("auth_url")
        .or_else(|| node.get("qrcode_url"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| BridgeError::WeComApi {
            code: -1,
            message: "generate 响应缺少 auth_url 字段".into(),
        })?;

    Ok(PairSession {
        scode: scode.to_string(),
        auth_url: auth_url.to_string(),
    })
}

/// 解析 `/ai/qc/query_result` 响应
pub fn parse_query_response(body: &serde_json::Value) -> Result<PairStatus> {
    if let Some(errcode) = body.get("errcode").and_then(|v| v.as_i64()) {
        if errcode != 0 {
            let errmsg = body
                .get("errmsg")
                .and_then(|v| v.as_str())
                .unwrap_or("query_result failed");
            return Err(BridgeError::WeComApi {
                code: errcode,
                message: errmsg.to_string(),
            });
        }
    }

    let node = body.get("data").unwrap_or(body);
    let status_str = node
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("waiting")
        .to_ascii_lowercase();

    match status_str.as_str() {
        "waiting" | "pending" | "init" | "new" => Ok(PairStatus::Waiting),
        "scanned" | "scan" | "confirming" => Ok(PairStatus::Scanned),
        "expired" | "timeout" => Ok(PairStatus::Expired),
        "canceled" | "cancelled" | "rejected" | "failed" | "error" => {
            let msg = node
                .get("errmsg")
                .or_else(|| node.get("message"))
                .and_then(|v| v.as_str())
                .unwrap_or(&status_str);
            Ok(PairStatus::Failed(msg.to_string()))
        }
        "success" | "confirmed" | "done" => {
            let creds = extract_credentials(node)?;
            Ok(PairStatus::Success(creds))
        }
        other => {
            // 部分版本直接返回 bot_info 而省略 status="success"
            if node.get("bot_info").is_some() {
                let creds = extract_credentials(node)?;
                return Ok(PairStatus::Success(creds));
            }
            tracing::debug!(status = other, "收到未知扫码状态，继续轮询");
            Ok(PairStatus::Waiting)
        }
    }
}

fn extract_credentials(node: &serde_json::Value) -> Result<PairedBotCredentials> {
    let info = node.get("bot_info").unwrap_or(node);
    let parsed: BotInfoRaw = serde_json::from_value(info.clone()).map_err(|e| {
        BridgeError::WeComApi {
            code: -1,
            message: format!("bot_info 结构解析失败: {e}"),
        }
    })?;
    let bot_id = parsed
        .botid
        .or(parsed.bot_id)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| BridgeError::WeComApi {
            code: -1,
            message: "扫码成功但未返回 botid".into(),
        })?;
    let secret = parsed
        .secret
        .filter(|s| !s.is_empty())
        .ok_or_else(|| BridgeError::WeComApi {
            code: -1,
            message: "扫码成功但未返回 secret".into(),
        })?;

    Ok(PairedBotCredentials { bot_id, secret })
}

#[derive(Deserialize)]
struct BotInfoRaw {
    botid: Option<String>,
    bot_id: Option<String>,
    secret: Option<String>,
}

/// 保留原有注释和格式，将扫码获取的 `bot_id` / `secret` 原子回写到 `config.toml`
pub fn write_credentials_to_toml(path: impl AsRef<Path>, creds: &PairedBotCredentials) -> Result<()> {
    let _guard = crate::setup::config_write_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    write_credentials_to_toml_unlocked(path, creds)
}

/// 在调用方已持有 `crate::setup::config_write_lock()` 时使用，避免同线程重入死锁。
pub(crate) fn write_credentials_to_toml_unlocked(
    path: impl AsRef<Path>,
    creds: &PairedBotCredentials,
) -> Result<()> {
    let target = path.as_ref();
    let existing = if target.exists() {
        fs::read_to_string(target)?
    } else {
        String::new()
    };

    let updated = apply_credentials_to_toml_str(&existing, creds)?;
    crate::setup::validate_toml_before_write(&updated)?;
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let fname = target
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("config.toml");
    let tmp = parent.join(format!(".{fname}.{}.tmp", uuid::Uuid::new_v4()));
    fs::write(&tmp, updated)?;
    set_private_permissions(&tmp);
    fs::rename(&tmp, target)?;
    set_private_permissions(target);
    Ok(())
}

/// 纯函数：将 `wecom_ws.enabled / bot_id / secret` 写入 TOML 字符串并保留注释
pub fn apply_credentials_to_toml_str(input: &str, creds: &PairedBotCredentials) -> Result<String> {
    let mut doc: DocumentMut = input
        .parse()
        .map_err(|e| BridgeError::Config(format!("解析 config.toml 失败: {e}")))?;

    if doc.get("wecom_ws").is_none() {
        doc.insert("wecom_ws", Item::Table(Table::new()));
    }
    let table = doc["wecom_ws"]
        .as_table_mut()
        .ok_or_else(|| BridgeError::Config("[wecom_ws] 不是合法的 TOML 表".into()))?;

    table["enabled"] = value(true);
    table["bot_id"] = value(creds.bot_id.trim());
    table["secret"] = value(creds.secret.trim());

    Ok(doc.to_string())
}

#[cfg(unix)]
fn set_private_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::metadata(path) {
        let mut perms = meta.permissions();
        perms.set_mode(0o600);
        let _ = fs::set_permissions(path, perms);
    }
}

#[cfg(not(unix))]
fn set_private_permissions(_path: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested_and_flat_generate_responses() {
        let nested = serde_json::json!({
            "errcode": 0,
            "data": {
                "scode": "sc_12345",
                "auth_url": "https://work.weixin.qq.com/ai/qc/auth?scode=sc_12345"
            }
        });
        let session = parse_generate_response(&nested).unwrap();
        assert_eq!(session.scode, "sc_12345");
        assert!(session.auth_url.contains("sc_12345"));

        let flat = serde_json::json!({
            "scode": "sc_flat",
            "auth_url": "https://example.com/auth"
        });
        assert_eq!(parse_generate_response(&flat).unwrap().scode, "sc_flat");
    }

    #[test]
    fn parses_query_states_and_credentials() {
        let waiting = serde_json::json!({ "data": { "status": "waiting" } });
        assert_eq!(parse_query_response(&waiting).unwrap(), PairStatus::Waiting);

        let scanned = serde_json::json!({ "data": { "status": "scanned" } });
        assert_eq!(parse_query_response(&scanned).unwrap(), PairStatus::Scanned);

        let expired = serde_json::json!({ "data": { "status": "expired" } });
        assert_eq!(parse_query_response(&expired).unwrap(), PairStatus::Expired);

        let ok = serde_json::json!({
            "data": {
                "status": "success",
                "bot_info": {
                    "botid": "bot_abc",
                    "secret": "sec_xyz"
                }
            }
        });
        assert_eq!(
            parse_query_response(&ok).unwrap(),
            PairStatus::Success(PairedBotCredentials {
                bot_id: "bot_abc".into(),
                secret: "sec_xyz".into()
            })
        );
    }

    #[test]
    fn updates_toml_while_preserving_comments() {
        let sample = "# 保留顶部注释\nmode = \"ws_bot\"\n\n[wecom_ws]\n# 长连接配置\nenabled = false\nbot_id = \"\"\nsecret = \"\"\n";
        let creds = PairedBotCredentials {
            bot_id: "bot_001".into(),
            secret: "sec_002".into(),
        };
        let out = apply_credentials_to_toml_str(sample, &creds).unwrap();
        assert!(out.contains("# 保留顶部注释"));
        assert!(out.contains("# 长连接配置"));
        assert!(out.contains("enabled = true"));
        assert!(out.contains("bot_id = \"bot_001\""));
        assert!(out.contains("secret = \"sec_002\""));
    }

    #[test]
    fn renders_terminal_qr_code() {
        let qr = render_terminal_qr("https://work.weixin.qq.com/ai/qc/auth?scode=demo").unwrap();
        assert!(qr.lines().count() > 8);
    }
}
