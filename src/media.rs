use crate::config::MediaConfig;
use crate::crypto::{decrypt_media_bytes, md5_hex};
use crate::error::{BridgeError, Result};
use crate::transport::{default_remote_transport, RemoteTransport};
use crate::types::{IncomingAttachment, MediaKind, OutgoingAttachment, SavedAttachment};
use crate::wecom::token::AccessTokenCache;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chrono::Utc;
use reqwest::multipart::{Form, Part};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use uuid::Uuid;

/// 附件下载、解密、校验、落盘、上传与过期清理管理器
#[derive(Clone)]
pub struct MediaManager {
    http: Client,
    cdn_http: Client,
    cfg: MediaConfig,
    api_base_url: String,
    token_cache: Option<AccessTokenCache>,
}

impl MediaManager {
    pub fn new(
        http: Client,
        cfg: MediaConfig,
        api_base_url: String,
        token_cache: Option<AccessTokenCache>,
    ) -> Result<Self> {
        fs::create_dir_all(&cfg.storage_dir)?;
        let mut cdn_builder = Client::builder()
            .timeout(Duration::from_secs(60))
            // 重定向不自动跟随：由 get_cdn_checked 手动逐跳跟随，并对每一跳做字面量 + DNS 解析后的内网校验
            .redirect(reqwest::redirect::Policy::none())
            // 建连时由 SafeDnsResolver 解析并校验 IP，reqwest 直接连接已校验的地址：
            // 消除「校验时解析」与「建连时再次解析」之间的 DNS 重绑定窗口
            .dns_resolver(Arc::new(SafeDnsResolver));
        if !cfg.allow_proxy {
            // 默认禁用环境代理：经代理转发时 DNS 由代理侧解析，会绕过 SafeDnsResolver 的 IP 校验
            cdn_builder = cdn_builder.no_proxy();
        }
        let cdn_http = cdn_builder
            .build()
            .map_err(|e| BridgeError::Media(format!("初始化附件下载 HTTP 客户端失败: {e}")))?;
        Ok(Self {
            http,
            cdn_http,
            cfg,
            api_base_url: api_base_url.trim_end_matches('/').to_string(),
            token_cache,
        })
    }

    /// 发起 CDN 下载：请求前做字面量 + DNS 解析校验；重定向手动逐跳跟随（最多 3 次），每一跳同样校验。
    async fn get_cdn_checked(&self, url: reqwest::Url) -> Result<reqwest::Response> {
        let mut current = url;
        for _ in 0..=MAX_CDN_REDIRECTS {
            validate_cdn_url(&current)?;
            validate_cdn_url_resolved(&current).await?;
            let resp = self
                .cdn_http
                .get(current.clone())
                .send()
                .await
                .map_err(|e| BridgeError::Media(format!("下载附件失败: {e}")))?;
            if resp.status().is_redirection() {
                let location = resp
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| BridgeError::Media("附件下载重定向缺少 Location".into()))?;
                current = current
                    .join(location)
                    .map_err(|e| BridgeError::Media(format!("附件下载重定向地址非法: {e}")))?;
                continue;
            }
            return Ok(resp);
        }
        Err(BridgeError::Media("附件下载重定向次数过多".into()))
    }

    /// 统一处理入站附件列表（智能机器人加密 CDN URL 或 自建应用 media_id）
    pub async fn fetch_all(
        &self,
        session_id: &str,
        attachments: &[IncomingAttachment],
    ) -> Result<Vec<SavedAttachment>> {
        let mut saved = Vec::with_capacity(attachments.len());
        for item in attachments {
            saved.push(self.fetch_one(session_id, item).await?);
        }
        Ok(saved)
    }

    pub async fn fetch_one(
        &self,
        session_id: &str,
        item: &IncomingAttachment,
    ) -> Result<SavedAttachment> {
        match item {
            IncomingAttachment::EncryptedUrl {
                kind,
                url,
                aes_key,
                md5,
                file_name,
                ..
            } => {
                let parsed_url = reqwest::Url::parse(url)
                    .map_err(|e| BridgeError::Media(format!("附件下载地址非法: {e}")))?;
                validate_cdn_url(&parsed_url)?;
                validate_cdn_url_resolved(&parsed_url).await?;
                let raw_name = file_name
                    .clone()
                    .unwrap_or_else(|| format!("{}_{}.{}", kind.as_wecom_upload_type(), Uuid::new_v4(), kind.default_ext()));
                // 下载退避重试（网络抖动不丢附件）：最多 3 次，间隔 1s/2s/4s
                let mut encrypted: Option<Vec<u8>> = None;
                let mut last_err: Option<String> = None;
                for attempt in 0..3 {
                    match self.get_cdn_checked(parsed_url.clone()).await {
                        Ok(resp) => match resp.error_for_status() {
                            Ok(resp) => {
                                if let Some(len) = resp.content_length() {
                                    if len > self.cfg.max_download_bytes {
                                        return Err(BridgeError::Media(format!(
                                            "附件大小 {len} 字节超过限制 {}",
                                            self.cfg.max_download_bytes
                                        )));
                                    }
                                }
                                // 流式逐块读取并累计字节数：无 Content-Length 或声明不实时，超限立即中止，不把整个响应读进内存
                                match read_body_limited(resp, self.cfg.max_download_bytes).await {
                                    Ok(bytes) => {
                                        encrypted = Some(bytes);
                                        break;
                                    }
                                    Err(BodyReadError::TooLarge) => {
                                        return Err(BridgeError::Media("下载内容超过大小限制".into()));
                                    }
                                    Err(BodyReadError::Read(e)) => {
                                        last_err = Some(format!("读取附件响应失败: {e}"))
                                    }
                                }
                            }
                            Err(e) => {
                                if let Some(status) = e.status() {
                                    if status.is_client_error()
                                        && status != reqwest::StatusCode::REQUEST_TIMEOUT
                                        && status != reqwest::StatusCode::TOO_MANY_REQUESTS
                                    {
                                        return Err(BridgeError::Media(format!(
                                            "下载附件失败（HTTP {}，不重试）: {e}",
                                            status.as_u16()
                                        )));
                                    }
                                }
                                last_err = Some(format!("下载附件失败: {e}"));
                            }
                        },
                        Err(e) => last_err = Some(format!("下载附件失败: {e}")),
                    }
                    tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
                }
                let encrypted = encrypted.ok_or_else(|| {
                    BridgeError::Media(format!("附件下载失败（重试 3 次后）: {}", last_err.unwrap_or_default()))
                })?;

                let plain = decrypt_media_bytes(&encrypted, aes_key)?;

                // 收端健壮性：图片做格式嗅探 + 大小校验，拒绝伪装文件与超限图片
                if *kind == MediaKind::Image {
                    if sniff_image_kind(&plain).is_none() {
                        return Err(BridgeError::Media(
                            "下载内容不是合法的图片（仅支持 png/jpg/gif），已拒绝".into(),
                        ));
                    }
                    if (plain.len() as u64) > self.cfg.max_image_upload_bytes {
                        return Err(BridgeError::Media(format!(
                            "图片大小 {} 字节超过企微上限 {} 字节",
                            plain.len(),
                            self.cfg.max_image_upload_bytes
                        )));
                    }
                }

                let digest = md5_hex(&plain);
                if let Some(expected) = md5 {
                    let expected_norm = expected.trim().to_ascii_lowercase();
                    if !expected_norm.is_empty() && digest != expected_norm {
                        return Err(BridgeError::Media(format!(
                            "MD5 校验失败: 期望 {expected_norm}, 实际 {digest}"
                        )));
                    }
                }

                self.persist_bytes(session_id, *kind, &raw_name, &plain, Some(digest))
            }
            IncomingAttachment::WeComMediaId {
                kind,
                media_id,
                file_name,
                file_ext,
                ..
            } => {
                let token_cache = self
                    .token_cache
                    .as_ref()
                    .ok_or_else(|| BridgeError::Config("未配置自建应用 AccessTokenCache，无法下载 media_id".into()))?;
                let first = self
                    .download_media_id_once(token_cache, media_id, false)
                    .await;
                let (bytes, disp_name) = match first {
                    Err(ref e) if e.is_token_expired() => {
                        tracing::warn!("下载临时素材时 token 过期，自动刷新重试一次");
                        self.download_media_id_once(token_cache, media_id, true)
                            .await?
                    }
                    other => other?,
                };

                let fallback_ext = file_ext
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| kind.default_ext());
                let raw_name = file_name
                    .clone()
                    .or(disp_name)
                    .unwrap_or_else(|| format!("media_{}.{}", Uuid::new_v4(), fallback_ext));

                let digest = md5_hex(&bytes);
                self.persist_bytes(session_id, *kind, &raw_name, &bytes, Some(digest))
            }
        }
    }

    /// 主动上传本地文件/图片至企业微信临时素材接口，返回 `media_id`
    pub async fn upload_to_wecom(&self, attachment: &OutgoingAttachment) -> Result<String> {
        let result = self.upload_to_wecom_inner(attachment).await;
        crate::telemetry::global_metrics().record_wecom_media_upload_result(result.is_ok());
        result
    }

    async fn upload_to_wecom_inner(&self, attachment: &OutgoingAttachment) -> Result<String> {
        let token_cache = self
            .token_cache
            .as_ref()
            .ok_or_else(|| BridgeError::Config("未配置自建应用 AccessTokenCache，无法上传素材".into()))?;
        let meta_len = fs::metadata(&attachment.local_path)?.len();

        // 企微限制：所有文件必须 > 5 字节；image <= 10MB；file <= 20MB
        if meta_len <= 5 {
            return Err(BridgeError::Media("企微临时素材要求文件必须大于 5 字节".into()));
        }
        let max_bytes = match attachment.kind {
            MediaKind::Image => self.cfg.max_image_upload_bytes,
            _ => self.cfg.max_file_upload_bytes,
        };
        if meta_len > max_bytes {
            return Err(BridgeError::Media(format!(
                "待上传{}大小 {meta_len} 字节超过企微上限 {max_bytes} 字节",
                attachment.kind.label_zh()
            )));
        }

        let data = fs::read(&attachment.local_path)?;
        let mime = mime_guess::from_path(&attachment.local_path)
            .first_or_octet_stream()
            .to_string();
        let upload_type = attachment.kind.as_wecom_upload_type();
        let safe_name = sanitize_filename(&attachment.file_name);

        let first = self
            .upload_once(token_cache, upload_type, &safe_name, &mime, &data, false)
            .await;
        match first {
            Err(ref e) if e.is_token_expired() => {
                tracing::warn!("上传临时素材时 token 过期，自动刷新重试一次");
                self.upload_once(token_cache, upload_type, &safe_name, &mime, &data, true)
                    .await
            }
            other => other,
        }
    }

    async fn download_media_id_once(
        &self,
        token_cache: &AccessTokenCache,
        media_id: &str,
        force_refresh: bool,
    ) -> Result<(bytes::Bytes, Option<String>)> {
        let token = token_cache.get_token(force_refresh).await?;
        let url = format!("{}/cgi-bin/media/get", self.api_base_url);
        let resp = self
            .http
            .get(&url)
            .query(&[("access_token", token.as_str()), ("media_id", media_id)])
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(BridgeError::Media(format!(
                "下载临时素材 HTTP 失败: {}",
                resp.status()
            )));
        }

        if let Some(len) = resp.content_length() {
            if len > self.cfg.max_download_bytes {
                return Err(BridgeError::Media(format!(
                    "临时素材大小 {len} 字节超过限制 {}",
                    self.cfg.max_download_bytes
                )));
            }
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let disp_name = resp
            .headers()
            .get(reqwest::header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .and_then(extract_filename_from_disposition);

        let bytes = match read_body_limited(resp, self.cfg.max_download_bytes).await {
            Ok(bytes) => bytes,
            Err(BodyReadError::TooLarge) => {
                return Err(BridgeError::Media("临时素材超出最大允许下载大小".into()));
            }
            Err(BodyReadError::Read(e)) => {
                return Err(BridgeError::Media(format!("读取临时素材响应失败: {e}")));
            }
        };
        if content_type.contains("application/json") || content_type.contains("text/plain") {
            if let Ok(err_json) = serde_json::from_slice::<WeComBaseResp>(&bytes) {
                if err_json.errcode != 0 {
                    return Err(BridgeError::WeComApi {
                        code: err_json.errcode,
                        message: err_json.errmsg,
                    });
                }
            }
        }
        Ok((bytes::Bytes::from(bytes), disp_name))
    }

    async fn upload_once(
        &self,
        token_cache: &AccessTokenCache,
        upload_type: &str,
        safe_name: &str,
        mime: &str,
        data: &[u8],
        force_refresh: bool,
    ) -> Result<String> {
        let token = token_cache.get_token(force_refresh).await?;
        let url = format!("{}/cgi-bin/media/upload", self.api_base_url);
        let part = Part::bytes(data.to_vec())
            .file_name(safe_name.to_string())
            .mime_str(mime)
            .map_err(|e| BridgeError::Media(format!("MIME 类型非法: {e}")))?;
        let form = Form::new().part("media", part);

        let resp: WeComUploadResp = self
            .http
            .post(&url)
            .query(&[("access_token", token.as_str()), ("type", upload_type)])
            .multipart(form)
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
        resp.media_id
            .ok_or_else(|| BridgeError::Media("企微上传成功但未返回 media_id".into()))
    }

    fn persist_bytes(
        &self,
        session_id: &str,
        kind: MediaKind,
        raw_name: &str,
        data: &[u8],
        digest: Option<String>,
    ) -> Result<SavedAttachment> {
        let safe_session = sanitize_filename(session_id);
        let dir = self.cfg.storage_dir.join(safe_session);
        fs::create_dir_all(&dir)?;

        let safe_name = sanitize_filename(raw_name);
        let short_id: String = uuid::Uuid::new_v4().simple().to_string().chars().take(8).collect();
        let stamped_name = format!("{}_{}_{}", Utc::now().timestamp_millis(), short_id, safe_name);
        let target_path = dir.join(&stamped_name);
        let tmp_path = dir.join(format!(".tmp_{stamped_name}"));

        // 先写临时文件再原子重命名，避免 Orca 读到半写文件
        fs::write(&tmp_path, data)?;
        fs::rename(&tmp_path, &target_path)?;

        let abs_path = fs::canonicalize(&target_path).unwrap_or(target_path);
        let mime_type = mime_guess::from_path(&abs_path)
            .first_or_octet_stream()
            .to_string();

        let inline_data_uri = if kind == MediaKind::Image
            && self.cfg.include_image_base64
            && (data.len() as u64) <= self.cfg.max_inline_image_bytes
        {
            Some(format!("data:{mime_type};base64,{}", BASE64.encode(data)))
        } else {
            None
        };

        Ok(SavedAttachment {
            kind,
            file_name: safe_name,
            local_path: abs_path,
            mime_type,
            size_bytes: data.len() as u64,
            sha256_or_md5: digest,
            inline_data_uri,
        })
    }

    /// 定期清理过期本地附件
    pub fn cleanup_expired(&self) -> Result<usize> {
        let max_age = Duration::from_secs(self.cfg.retention_days.saturating_mul(86_400));
        let now = SystemTime::now();
        cleanup_dir_recursive(&self.cfg.storage_dir, now, max_age)
    }
}


/// 流式读取响应体的失败原因
enum BodyReadError {
    TooLarge,
    Read(reqwest::Error),
}

/// 逐块读取响应体并累计字节数；一旦累计超过 max_bytes 立即中止并返回 TooLarge，
/// 不会先把整个响应读进内存（防止缺少 Content-Length 或声明不实时的内存放大）。
async fn read_body_limited(
    mut resp: reqwest::Response,
    max_bytes: u64,
) -> std::result::Result<Vec<u8>, BodyReadError> {
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(BodyReadError::Read)? {
        if (buf.len() as u64).saturating_add(chunk.len() as u64) > max_bytes {
            return Err(BodyReadError::TooLarge);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// 发起附件下载前的异步校验：在字面量校验之外，解析域名并检查所有解析结果 IP，
/// 任一结果为内网/回环/链路本地/未指定/多播等地址即拒绝（防 DNS 指向内网的 SSRF）。
async fn validate_cdn_url_resolved(url: &reqwest::Url) -> Result<()> {
    validate_cdn_url(url)?;
    let host = url
        .host_str()
        .ok_or_else(|| BridgeError::Media("附件下载地址缺少主机名".into()))?;
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if bare.parse::<std::net::IpAddr>().is_ok() {
        // IP 字面量已由 validate_cdn_url 校验
        return Ok(());
    }
    let port = url.port_or_known_default().unwrap_or(443);
    let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((bare, port))
        .await
        .map_err(|e| BridgeError::Media(format!("附件下载地址域名解析失败: {e}")))?
        .collect();
    check_resolved_addrs(bare, &addrs)
}

fn check_resolved_addrs(host: &str, addrs: &[std::net::SocketAddr]) -> Result<()> {
    if addrs.is_empty() {
        return Err(BridgeError::Media(format!(
            "附件下载地址域名 {host} 没有解析结果"
        )));
    }
    for addr in addrs {
        if is_forbidden_ip(addr.ip()) {
            return Err(BridgeError::Media(format!(
                "拒绝访问解析到内网或保留地址的附件下载域名 {host}: {}",
                addr.ip()
            )));
        }
    }
    Ok(())
}

/// 判断 IP 是否属于禁止访问的内网/回环/链路本地/未指定/多播/保留地址。
fn is_forbidden_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => is_disallowed_ipv4(v4),
        std::net::IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_disallowed_ipv4(mapped);
            }
            let seg0 = v6.segments()[0];
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (seg0 & 0xfe00) == 0xfc00 // fc00::/7 ULA
                || (seg0 & 0xffc0) == 0xfe80 // fe80::/10 link-local
        }
    }
}

/// 附件下载专用 DNS 解析器：解析结果中任一 IP 属于内网/回环/链路本地/未指定/多播/CGNAT 等
/// 禁止地址即拒绝，并把已校验的地址直接交给 reqwest 建连，封堵 DNS 重绑定（TOCTOU）。
/// validate_cdn_url / validate_cdn_url_resolved 的请求前与逐跳校验继续保留，作为纵深防御。
#[derive(Debug, Default, Clone, Copy)]
struct SafeDnsResolver;

impl SafeDnsResolver {
    async fn resolve_checked(host: &str) -> std::result::Result<Vec<std::net::SocketAddr>, String> {
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((bare, 0))
            .await
            .map_err(|e| format!("附件下载地址域名解析失败: {e}"))?
            .collect();
        check_resolved_addrs(bare, &addrs).map_err(|e| e.to_string())?;
        Ok(addrs)
    }
}

impl reqwest::dns::Resolve for SafeDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let addrs = Self::resolve_checked(name.as_str())
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
            let iter: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

const MAX_CDN_REDIRECTS: usize = 3;

fn validate_cdn_url(url: &reqwest::Url) -> Result<()> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(BridgeError::Media("附件下载地址仅支持 http/https 协议".into()));
    }
    let host = url
        .host_str()
        .ok_or_else(|| BridgeError::Media("附件下载地址缺少主机名".into()))?;
    let host_lower = host.to_ascii_lowercase();
    if host_lower == "localhost" || host_lower.ends_with(".localhost") {
        return Err(BridgeError::Media("拒绝访问本机地址下载附件".into()));
    }
    let bare = host_lower.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<std::net::IpAddr>() {
        let is_disallowed = match ip {
            std::net::IpAddr::V4(v4) => is_disallowed_ipv4(v4),
            std::net::IpAddr::V6(_) => is_forbidden_ip(ip),
        };
        if is_disallowed {
            return Err(BridgeError::Media(format!(
                "拒绝访问内网或保留地址下载附件: {ip}"
            )));
        }
    }
    Ok(())
}

fn is_disallowed_ipv4(ip: std::net::Ipv4Addr) -> bool {
    let o = ip.octets();
    let is_cgnat = o[0] == 100 && (64..=127).contains(&o[1]);
    o[0] == 0
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || is_cgnat
}

/// 图片格式嗅探：通过文件头魔数判断是否为合法图片（png/jpg/gif），
/// 防止伪装成图片的非图片文件进入 Orca。返回可读的格式名，非图片返回 None。
pub fn sniff_image_kind(data: &[u8]) -> Option<&'static str> {
    if data.len() < 8 {
        return None;
    }
    if data.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some("png");
    }
    if data.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("jpg");
    }
    if data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a") {
        return Some("gif");
    }
    None
}

/// 文件名清洗，彻底防范 `../` 路径穿越与非法字符
pub fn sanitize_filename(input: &str) -> String {    let base = Path::new(input)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("attachment.bin");
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '.' | '-' | '_' | ' ') || !c.is_ascii() {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() {
        "attachment.bin".to_string()
    } else {
        trimmed.chars().take(120).collect()
    }
}

fn extract_filename_from_disposition(header: &str) -> Option<String> {
    header.split(';').find_map(|part| {
        let p = part.trim();
        let rest = p.strip_prefix("filename=")?;
        Some(rest.trim_matches('"').to_string())
    })
}

fn cleanup_dir_recursive(dir: &Path, now: SystemTime, max_age: Duration) -> Result<usize> {
    let mut removed = 0usize;
    if !dir.exists() {
        return Ok(0);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path: PathBuf = entry.path();
        if path.is_dir() {
            removed += cleanup_dir_recursive(&path, now, max_age)?;
            if fs::read_dir(&path)?.next().is_none() {
                let _ = fs::remove_dir(&path);
            }
        } else if let Ok(meta) = entry.metadata() {
            if let Ok(modified) = meta.modified() {
                if let Ok(age) = now.duration_since(modified) {
                    if age > max_age && fs::remove_file(&path).is_ok() {
                        removed += 1;
                    }
                }
            }
        }
    }
    Ok(removed)
}

#[derive(Deserialize)]
struct WeComBaseResp {
    errcode: i64,
    #[serde(default)]
    errmsg: String,
}

#[derive(Deserialize)]
struct WeComUploadResp {
    errcode: i64,
    #[serde(default)]
    errmsg: String,
    media_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_blocks_path_traversal() {
        assert_eq!(sanitize_filename("../../etc/passwd"), "passwd");
        assert_eq!(sanitize_filename(".."), "attachment.bin");
        assert_eq!(sanitize_filename("需求文档:V2?.pdf"), "需求文档_V2_.pdf");
    }

    #[test]
    fn 图片魔数嗅探识别合法图片() {
        let png = [0x89u8, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0, 0, 0];
        assert_eq!(sniff_image_kind(&png), Some("png"));
        let jpg = [0xFFu8, 0xD8, 0xFF, 0xE0, 0, 0, 0, 0];
        assert_eq!(sniff_image_kind(&jpg), Some("jpg"));
        let gif = b"GIF89aXXXX";
        assert_eq!(sniff_image_kind(gif), Some("gif"));
    }

    #[test]
    fn 非图片内容嗅探返回空() {
        // 文本、空内容、纯二进制非图片魔数都应拒绝
        assert_eq!(sniff_image_kind(b"hello world"), None);
        assert_eq!(sniff_image_kind(b""), None);
        assert_eq!(sniff_image_kind(&[0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]), None);
    }

    async fn serve_once(response: Vec<u8>) -> std::net::SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(&response).await;
                let _ = sock.shutdown().await;
            }
        });
        addr
    }

    #[tokio::test]
    async fn read_body_limited_aborts_chunked_body_over_limit() {
        // 无 Content-Length（chunked）且正文超过上限：必须中止并报 TooLarge
        let body = "x".repeat(5000);
        let resp_bytes = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            body.len(),
            body
        )
        .into_bytes();
        let addr = serve_once(resp_bytes).await;
        let resp = reqwest::Client::new()
            .get(format!("http://{addr}/a"))
            .send()
            .await
            .unwrap();
        assert!(resp.content_length().is_none());
        match read_body_limited(resp, 1024).await {
            Err(BodyReadError::TooLarge) => {}
            Err(BodyReadError::Read(e)) => panic!("unexpected read error: {e}"),
            Ok(v) => panic!("should abort, got {} bytes", v.len()),
        }
    }

    #[tokio::test]
    async fn read_body_limited_returns_body_within_limit() {
        let body = "hello world";
        let resp_bytes = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            body.len(),
            body
        )
        .into_bytes();
        let addr = serve_once(resp_bytes).await;
        let resp = reqwest::Client::new()
            .get(format!("http://{addr}/a"))
            .send()
            .await
            .unwrap();
        let got = read_body_limited(resp, 1024).await.ok().expect("within limit");
        assert_eq!(got, body.as_bytes());
    }

    #[test]
    fn resolved_private_or_reserved_addresses_are_rejected() {
        use std::net::SocketAddr;
        for ip in [
            "127.0.0.1:443",
            "10.1.2.3:443",
            "192.168.1.1:80",
            "172.16.0.9:80",
            "169.254.169.254:80",
            "100.64.0.1:80",
            "0.0.0.0:80",
            "[::1]:443",
            "[fd00::1]:443",
            "[fe80::1]:443",
            "[::ffff:127.0.0.1]:443",
        ] {
            let addr: SocketAddr = ip.parse().unwrap();
            assert!(is_forbidden_ip(addr.ip()), "{ip} should be forbidden");
            assert!(check_resolved_addrs("cdn.example.com", &[addr]).is_err(), "{ip}");
        }
        let public: SocketAddr = "8.8.8.8:443".parse().unwrap();
        assert!(!is_forbidden_ip(public.ip()));
        assert!(check_resolved_addrs("cdn.example.com", &[public]).is_ok());
        // 多个解析结果中只要有一个内网地址就拒绝
        let mixed: SocketAddr = "10.0.0.1:443".parse().unwrap();
        assert!(check_resolved_addrs("cdn.example.com", &[public, mixed]).is_err());
        assert!(check_resolved_addrs("cdn.example.com", &[]).is_err());
    }

    #[tokio::test]
    async fn resolved_validation_rejects_hostname_pointing_to_loopback() {
        let url = reqwest::Url::parse("https://localhost.localdomain/file").unwrap();
        // localhost.localdomain 可能无法解析；无论解析失败还是解析到回环，都必须拒绝
        let res = validate_cdn_url_resolved(&url).await;
        if let Ok(addrs) = tokio::net::lookup_host(("localhost.localdomain", 443)).await {
            let addrs: Vec<_> = addrs.collect();
            if addrs.iter().any(|a| is_forbidden_ip(a.ip())) {
                assert!(res.is_err());
            }
        } else {
            assert!(res.is_err());
        }
        let lit = reqwest::Url::parse("http://127.0.0.1/x").unwrap();
        assert!(validate_cdn_url_resolved(&lit).await.is_err());
    }
    #[tokio::test]
    async fn safe_dns_resolver_rejects_loopback_and_literal_private_hosts() {
        for host in ["localhost", "127.0.0.1", "10.0.0.1", "[::1]"] {
            let res = SafeDnsResolver::resolve_checked(host).await;
            assert!(res.is_err(), "{host} should be rejected: {res:?}");
        }
    }

    #[tokio::test]
    async fn cdn_client_with_safe_resolver_refuses_loopback_download() {
        // 本机起一个 HTTP 服务，通过 localhost 域名下载必须在解析阶段被拒绝
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                use tokio::io::AsyncWriteExt;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                    .await;
            }
        });
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(SafeDnsResolver))
            .no_proxy()
            .build()
            .unwrap();
        let res = client.get(format!("http://localhost:{port}/a")).send().await;
        assert!(res.is_err(), "localhost download must fail at DNS resolution");
        server.abort();
    }
}

// ---------------------------------------------------------------------------
// 远程 SSH Target Bot 的 FILE: 自动拉取回传
// ---------------------------------------------------------------------------

/// 解析后的 SSH 目标：可选 user、host（IPv6 不含方括号）、可选 port。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SshTarget {
    pub user: Option<String>,
    pub host: String,
    pub port: Option<u16>,
}

fn parse_ssh_port(raw: &str) -> Option<u16> {
    if raw.is_empty() || !raw.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u16>().ok().filter(|p| *p > 0)
}

fn valid_ssh_ident(s: &str, allow_colon: bool) -> bool {
    !s.is_empty()
        && !s.starts_with('-')
        && s.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || matches!(c, '_' | '-' | '.')
                || (allow_colon && c == ':')
        })
}

/// 纯函数：拆分 Orca server.on 远程主机标识。
/// 支持 dsh-orca、dev@dsh-orca、dev@dsh-orca:2222、127.0.0.1:2222、
/// [::1]、[::1]:2222、dev@[::1]:2222 与未加方括号的裸 IPv6（::1，视为无端口）。
/// 非法输入（空、- 开头、空白/控制字符、非法端口、多余 @ 等）返回 None。
pub fn parse_ssh_target(server: &str) -> Option<SshTarget> {
    let s = server.trim();
    if s.is_empty() || s.len() > 128 || s.starts_with('-') {
        return None;
    }
    if s.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return None;
    }
    let (user, rest) = match s.matches('@').count() {
        0 => (None, s),
        1 => {
            let (u, r) = s.split_once('@')?;
            if !valid_ssh_ident(u, false) {
                return None;
            }
            (Some(u.to_string()), r)
        }
        _ => return None,
    };
    if rest.is_empty() {
        return None;
    }
    let (host, port) = if let Some(after_bracket) = rest.strip_prefix('[') {
        let end = after_bracket.find(']')?;
        let host = &after_bracket[..end];
        let tail = &after_bracket[end + 1..];
        let port = if tail.is_empty() {
            None
        } else {
            Some(parse_ssh_port(tail.strip_prefix(':')?)?)
        };
        if host.is_empty() || !host.contains(':') || !valid_ssh_ident(host, true) {
            return None;
        }
        (host.to_string(), port)
    } else {
        if rest.contains('[') || rest.contains(']') {
            return None;
        }
        match rest.matches(':').count() {
            0 => (rest.to_string(), None),
            1 => {
                let (h, p) = rest.split_once(':')?;
                (h.to_string(), Some(parse_ssh_port(p)?))
            }
            // 裸 IPv6，无法区分端口，按无端口处理
            _ => (rest.to_string(), None),
        }
    };
    let is_ipv6 = host.contains(':');
    if !valid_ssh_ident(&host, is_ipv6) {
        return None;
    }
    Some(SshTarget { user, host, port })
}

impl SshTarget {
    /// 生成 scp 主机部分（IPv6 自动加方括号，端口只通过 -P 传递）。
    fn scp_host_prefix(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        match &self.user {
            Some(u) => format!("{u}@{host}"),
            None => host,
        }
    }

    /// 生成 ssh 主机参数（OpenSSH ssh 不接受 IPv6 方括号，端口只通过 -p 传递）。
    pub(crate) fn ssh_host_arg(&self) -> String {
        match &self.user {
            Some(u) => format!("{u}@{}", self.host),
            None => self.host.clone(),
        }
    }
}

/// 远程 FILE: 路径安全校验：
/// - 必须是 / 开头的绝对路径，长度受限；
/// - 禁止 .. 路径段、NUL、换行/控制字符、反引号、$、反斜杠、通配符、引号等；
/// - 禁止敏感目录（/etc、/private/etc、/root、/proc、/sys、/dev、任意 .ssh/.aws/.gnupg/.kube 目录段）；
/// - 禁止敏感文件名（复用本地黑名单：id_rsa、id_ed25519、.env*、credentials、config.toml* 等），
///   且文件名包含 secret / token / credential / password / passwd 时拒绝。
pub fn validate_remote_file_path(path: &str) -> std::result::Result<(), String> {
    let p = path.trim();
    if !p.starts_with('/') {
        return Err("远程路径必须是 / 开头的绝对路径".to_string());
    }
    if p.len() > 1024 {
        return Err("远程路径过长".to_string());
    }
    if p.chars().any(|c| {
        c.is_control()
            || matches!(
                c,
                '\u{60}' | '$' | '\\' | '*' | '?' | '[' | ']' | '"' | '\'' | ';' | '|' | '&' | '<' | '>'
            )
    }) {
        return Err("远程路径包含危险字符".to_string());
    }
    let segments: Vec<&str> = p.split('/').filter(|s| !s.is_empty()).collect();
    if segments.is_empty() {
        return Err("远程路径不是文件".to_string());
    }
    if p.ends_with('/') {
        return Err("远程路径指向目录".to_string());
    }
    for seg in &segments {
        if *seg == ".." {
            return Err("远程路径包含 .. 路径遍历段".to_string());
        }
        let lower = seg.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            ".ssh" | ".aws" | ".gnupg" | ".kube" | ".wecom-orca-bridge"
        ) {
            return Err(format!("远程路径位于敏感目录内: {seg}"));
        }
    }
    let lower_path = p.to_ascii_lowercase();
    for denied in ["/etc", "/private/etc", "/root", "/proc", "/sys", "/dev"] {
        if lower_path == denied || lower_path.starts_with(&format!("{denied}/")) {
            return Err(format!("远程路径位于禁止回传目录内: {denied}"));
        }
    }
    let raw_name = segments[segments.len() - 1];
    let name = raw_name.to_ascii_lowercase();
    if crate::orca::is_sensitive_file_name(raw_name) {
        return Err(format!("命中敏感文件名黑名单: {raw_name}"));
    }
    if name.contains("id_rsa")
        || name.contains("id_ed25519")
        || crate::orca::has_sensitive_name_token(
            raw_name,
            &[
                "secret",
                "secrets",
                "token",
                "tokens",
                "credential",
                "credentials",
                "password",
                "passwd",
            ],
        )
    {
        return Err(format!("文件名包含敏感关键词: {raw_name}"));
    }
    Ok(())
}

/// 构造 scp 参数（不经 shell）：
/// scp -o BatchMode=yes -o ConnectTimeout=10 [-P <port>] -- <[user@]host>:<remote_path> <local_dest>
pub fn build_remote_scp_args(
    target: &SshTarget,
    remote_path: &str,
    local_dest: &Path,
) -> Vec<String> {
    let mut args = vec![
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "ConnectTimeout=10".to_string(),
    ];
    if let Some(port) = target.port {
        args.push("-P".to_string());
        args.push(port.to_string());
    }
    args.push("--".to_string());
    args.push(format!("{}:{}", target.scp_host_prefix(), remote_path));
    args.push(local_dest.to_string_lossy().to_string());
    args
}

/// 桥接专用远程文件临时目录（优先放在当前用户私有目录下，避免共享 /tmp 被预建或符号链接）。
pub fn remote_files_temp_dir() -> PathBuf {
    if let Some(home) = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))
    {
        return PathBuf::from(home)
            .join(".wecom-orca-bridge")
            .join("remote-files");
    }
    let user = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "bridge".to_string());
    let safe_user: String = user
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') { c } else { '_' })
        .take(32)
        .collect();
    std::env::temp_dir().join(format!("wecom-orca-remote-files-{safe_user}"))
}

/// 远程拉取超时（秒）。
pub const REMOTE_SCP_TIMEOUT_SECS: u64 = 30;

fn sanitize_remote_file_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .take(80)
        .collect();
    let cleaned = cleaned.trim_matches(|c| c == '.' || c == '_').to_string();
    if cleaned.is_empty() {
        "file".to_string()
    } else {
        cleaned
    }
}

/// 通过 scp（默认 SFTP 协议，路径不经远程 shell 展开，含空格等特殊字符的文件名无需额外转义）
/// 把远程文件拉到桥接临时目录。成功返回本地临时文件路径；失败时清理残留并返回原因。
pub async fn fetch_remote_file(
    on_host: &str,
    remote_path: &str,
    max_bytes: u64,
) -> std::result::Result<PathBuf, String> {
    fetch_remote_file_with_transport(on_host, remote_path, max_bytes, default_remote_transport())
        .await
}

/// 可注入 `RemoteTransport` 的远程文件拉取实现（便于集成测试离线回归）。
pub async fn fetch_remote_file_with_transport(
    on_host: &str,
    remote_path: &str,
    max_bytes: u64,
    transport: Arc<dyn RemoteTransport>,
) -> std::result::Result<PathBuf, String> {
    if !crate::orca::is_valid_remote_host(on_host) {
        return Err("远程主机标识非法".to_string());
    }
    let target = parse_ssh_target(on_host).ok_or_else(|| "远程主机标识无法解析".to_string())?;
    validate_remote_file_path(remote_path)?;

    let dir = remote_files_temp_dir();
    if let Ok(meta) = fs::symlink_metadata(&dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err("远程文件临时目录异常（不是普通目录或为符号链接）".to_string());
        }
    } else {
        fs::create_dir_all(&dir).map_err(|e| format!("创建远程文件临时目录失败: {e}"))?;
        let meta = fs::symlink_metadata(&dir)
            .map_err(|e| format!("校验远程文件临时目录失败: {e}"))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err("远程文件临时目录异常（不是普通目录或为符号链接）".to_string());
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("设置远程文件临时目录权限失败: {e}"))?;
    }
    let base = remote_path.trim().rsplit('/').next().unwrap_or("file");
    let dest = dir.join(format!(
        "{}-{}",
        Uuid::new_v4().simple(),
        sanitize_remote_file_name(base)
    ));
    let args = build_remote_scp_args(&target, remote_path.trim(), &dest);

    if let Err(err) = transport.run_scp(&args, REMOTE_SCP_TIMEOUT_SECS).await {
        let _ = fs::remove_file(&dest);
        return Err(err);
    }
    let meta = match fs::symlink_metadata(&dest) {
        Ok(m) => m,
        Err(e) => {
            let _ = fs::remove_file(&dest);
            return Err(format!("远程文件未落盘: {e}"));
        }
    };
    if !meta.is_file() {
        let _ = fs::remove_file(&dest);
        return Err("远程目标不是普通文件".to_string());
    }
    let limit = if max_bytes == 0 {
        crate::orca::DEFAULT_OUTGOING_FILE_MAX_BYTES
    } else {
        max_bytes
    };
    if meta.len() > limit {
        let _ = fs::remove_file(&dest);
        return Err(format!(
            "远程文件大小 {} 字节超过上限 {} 字节",
            meta.len(),
            limit
        ));
    }
    Ok(dest)
}

/// 删除远程拉取的临时文件（发送成功与否都应调用）。
pub fn cleanup_remote_temp_files(paths: &[PathBuf]) {
    for p in paths {
        if let Err(e) = fs::remove_file(p) {
            if e.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(path = %p.display(), error = %e, "清理远程拉取临时文件失败");
            }
        }
    }
}


/// 远程 SSH Bot 入站附件上行同步目录（远端容器内）。
pub const REMOTE_INBOX_ROOT: &str = "/tmp/wecom-bridge-inbox";
/// 上传失败时允许内联进 prompt 的文本文件大小上限（32 KB）。
pub const REMOTE_INLINE_MAX_BYTES: u64 = 32_768;
/// 上行同步单文件大小上限（与默认 max_download_bytes 一致，20 MB）。
pub const REMOTE_INBOUND_MAX_UPLOAD_BYTES: u64 = 20 * 1024 * 1024;
/// 上行 scp 超时（秒）。
pub const REMOTE_UPLOAD_TIMEOUT_SECS: u64 = 60;
/// 多附件并发上传上限（避免串行阻塞过久）。
pub const REMOTE_UPLOAD_CONCURRENCY: usize = 3;
/// 单轮入站附件上行同步总时间预算（秒），避免拖长会话锁占用。
pub const REMOTE_UPLOAD_TOTAL_BUDGET_SECS: u64 = 90;
/// 远端目录准备 / 过期清理 ssh 超时（秒）。
pub const REMOTE_PREPARE_TIMEOUT_SECS: u64 = 20;
/// 远端入站附件保留天数。
pub const REMOTE_INBOX_RETENTION_DAYS: u32 = 7;

/// 单个入站附件同步到远端后的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteInboundOutcome {
    /// 已上传，远端容器内可直接读取的绝对路径
    Synced { remote_path: String },
    /// 上传失败，但文件是 <= 32 KB 的合法 UTF-8 文本，已内联内容
    Inlined { content: String, reason: String },
    /// 上传失败且无法内联
    Failed { reason: String },
}

/// 远端附件的展示信息（刻意不保存本机路径，避免渲染 prompt 时泄漏 Mac 本地路径）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteInboundAttachment {
    pub kind: MediaKind,
    pub file_name: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub outcome: RemoteInboundOutcome,
}

fn is_valid_inbox_date(date: &str) -> bool {
    date.len() == 8 && date.bytes().all(|b| b.is_ascii_digit())
}

/// 入站附件文件名消毒：只取最后一段文件名，剥离路径分隔符、`..`、控制字符、空白与 shell 元字符，
/// 保留字母数字（含 Unicode）、`.`、`-`、`_`，并在前面拼上短 ID 防冲突。
pub fn sanitize_inbound_upload_name(original: &str, short_id: &str) -> String {
    let base = original
        .rsplit(|c| c == '/' || c == '\\')
        .next()
        .unwrap_or("");
    let mut cleaned: String = base
        .chars()
        .filter(|c| c.is_alphanumeric() || matches!(c, '.' | '-' | '_'))
        .collect();
    while cleaned.contains("..") {
        cleaned = cleaned.replace("..", ".");
    }
    let mut cleaned = cleaned
        .trim_matches(|c| c == '.' || c == '-' || c == '_')
        .to_string();
    if cleaned.is_empty() {
        cleaned = "file".to_string();
    }
    // 限制长度，尽量保留扩展名
    const MAX_NAME_CHARS: usize = 80;
    if cleaned.chars().count() > MAX_NAME_CHARS {
        let (stem, ext) = match cleaned.rsplit_once('.') {
            Some((s, e)) if !s.is_empty() && !e.is_empty() && e.chars().count() <= 10 => {
                (s.to_string(), format!(".{e}"))
            }
            _ => (cleaned.clone(), String::new()),
        };
        let keep = MAX_NAME_CHARS.saturating_sub(ext.chars().count());
        let stem: String = stem.chars().take(keep).collect();
        cleaned = format!("{stem}{ext}");
    }
    let mut id: String = short_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect();
    if id.is_empty() {
        id = "f".to_string();
    }
    format!("{id}-{cleaned}")
}

fn is_valid_remote_inbox_root(root: &str) -> bool {
    if root == REMOTE_INBOX_ROOT {
        return true;
    }
    let prefix = format!("{REMOTE_INBOX_ROOT}-");
    if let Some(uid) = root.strip_prefix(&prefix) {
        return !uid.is_empty() && uid.bytes().all(|b| b.is_ascii_digit());
    }
    false
}

/// 构造远端目录准备命令参数（不经本机 shell；远端命令只包含校验过的纯数字日期）：
/// 按远端用户 UID 隔离目录（`/tmp/wecom-bridge-inbox-<uid>/<YYYYMMDD>`），
/// 并在 `chmod`/`find` 前校验非符号链接、真实目录且属主为当前 UID，最后把实际目录打印到 stdout。
/// ssh -o BatchMode=yes -o ConnectTimeout=10 [-p <port>] <[user@]host> <remote_cmd>
pub fn build_remote_inbox_prepare_args(
    target: &SshTarget,
    date: &str,
) -> std::result::Result<Vec<String>, String> {
    if !is_valid_inbox_date(date) {
        return Err("远端目录日期非法".to_string());
    }
    let mut args = vec![
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "ConnectTimeout=10".to_string(),
    ];
    if let Some(port) = target.port {
        args.push("-p".to_string());
        args.push(port.to_string());
    }
    args.push(target.ssh_host_arg());
    args.push(format!(
        "uid=$(id -u) && case \"$uid\" in ''|*[!0-9]*) exit 1;; esac && root=\"{root}-$uid\" && [ ! -L \"$root\" ] && umask 077 && mkdir -p \"$root/{date}\" && [ ! -L \"$root\" ] && [ -d \"$root\" ] && owner=$(stat -c %u \"$root\" 2>/dev/null || stat -f %u \"$root\" 2>/dev/null) && [ \"$owner\" = \"$uid\" ] && [ ! -L \"$root/{date}\" ] && [ -d \"$root/{date}\" ] && chmod 700 \"$root\" \"$root/{date}\" && {{ find \"$root\" -mindepth 1 -mtime +{days} -exec rm -rf {{}} + 2>/dev/null || true; }} && printf '%s\\n' \"$root\"",
        root = REMOTE_INBOX_ROOT,
        date = date,
        days = REMOTE_INBOX_RETENTION_DAYS
    ));
    Ok(args)
}

fn validate_remote_inbox_path(remote_path: &str) -> std::result::Result<(), String> {
    let Some((dir, name)) = remote_path.rsplit_once('/') else {
        return Err("远端目标路径结构非法".to_string());
    };
    let Some((inbox_root, date)) = dir.rsplit_once('/') else {
        return Err("远端目标路径结构非法".to_string());
    };
    if !is_valid_remote_inbox_root(inbox_root) {
        return Err("远端目标路径不在入站同步目录内".to_string());
    }
    if !is_valid_inbox_date(date) {
        return Err("远端目标路径结构非法".to_string());
    }
    if name.is_empty()
        || name.starts_with('-')
        || !name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '.' | '-' | '_'))
        || name.contains("..")
    {
        return Err("远端目标文件名非法".to_string());
    }
    Ok(())
}

/// 构造上行 scp 参数（不经 shell）：
/// scp -B -o BatchMode=yes -o ConnectTimeout=15 [-P <port>] -- <local_path> <[user@]host>:<remote_path>
pub fn build_remote_scp_upload_args(
    target: &SshTarget,
    local_path: &Path,
    remote_path: &str,
) -> std::result::Result<Vec<String>, String> {
    validate_remote_inbox_path(remote_path)?;
    let mut args = vec![
        "-B".to_string(),
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "ConnectTimeout=15".to_string(),
    ];
    if let Some(port) = target.port {
        args.push("-P".to_string());
        args.push(port.to_string());
    }
    args.push("--".to_string());
    args.push(local_path.to_string_lossy().to_string());
    args.push(format!("{}:{}", target.scp_host_prefix(), remote_path));
    Ok(args)
}

fn scrub_prefixed_paths(input: &str, prefix: &str, preserve_prefix: Option<&str>) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find(prefix) {
        result.push_str(&rest[..idx]);
        let tail = &rest[idx..];
        let end = tail
            .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | ':' | ',' | ';'))
            .unwrap_or(tail.len());
        let token = &tail[..end];
        if preserve_prefix.is_some_and(|keep| token.starts_with(keep)) {
            result.push_str(token);
        } else {
            result.push_str("<local>");
        }
        rest = &tail[end..];
    }
    result.push_str(rest);
    result
}

fn scrub_windows_user_paths(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if i + 9 <= bytes.len()
            && bytes[i].is_ascii_alphabetic()
            && bytes[i + 1] == b':'
            && (bytes[i + 2] == b'\\' || bytes[i + 2] == b'/')
        {
            let tail = &input[i + 3..];
            let is_users = tail
                .get(..6)
                .is_some_and(|p| p.eq_ignore_ascii_case("users\\") || p.eq_ignore_ascii_case("users/"));
            if is_users {
                result.push_str("<local>");
                let full_tail = &input[i..];
                let end = full_tail
                    .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | ',' | ';'))
                    .unwrap_or(full_tail.len());
                i += end;
                continue;
            }
        }
        let Some(ch) = input[i..].chars().next() else {
            break;
        };
        result.push(ch);
        i += ch.len_utf8();
    }
    result
}

/// 从失败原因中抹去本机路径（macOS/Linux/Windows 用户目录与本地临时目录），避免泄漏给远端 Bot。
fn scrub_local_path_mentions(reason: &str, local_path: &Path) -> String {
    let mut out = reason.to_string();
    let local = local_path.to_string_lossy().to_string();
    if !local.is_empty() {
        out = out.replace(&local, "<local>");
    }
    let tmp_dir = std::env::temp_dir().to_string_lossy().to_string();
    let trimmed_tmp = tmp_dir.trim_end_matches(|c| c == '/' || c == '\\');
    if !trimmed_tmp.is_empty() && trimmed_tmp != "/tmp" && trimmed_tmp != "/" {
        out = scrub_prefixed_paths(&out, trimmed_tmp, None);
    }
    for prefix in ["/Users/", "/home/", "/root/", "/var/folders/"] {
        out = scrub_prefixed_paths(&out, prefix, None);
    }
    out = scrub_prefixed_paths(&out, "/tmp/", Some(REMOTE_INBOX_ROOT));
    scrub_windows_user_paths(&out)
}

/// 远端 Doctor SSH 探测超时（秒）。
pub const REMOTE_DOCTOR_TIMEOUT_SECS: u64 = 10;

/// 远端 SSH/IPv6/目录权限探测结果（供 `GET /api/doctor` 与集成测试复用）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteHostProbeResult {
    pub host: String,
    pub is_ipv6: bool,
    pub status: String, // "ok" | "warn" | "error"
    pub ssh_ok: bool,
    pub inbox_state: String,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

/// 构造远端 Doctor 探测 SSH 参数（不经本机 shell；远端仅使用静态目录常量，无用户输入插值）。
pub fn build_remote_doctor_probe_args(target: &SshTarget) -> Vec<String> {
    let mut args = vec![
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "ConnectTimeout=8".to_string(),
    ];
    if let Some(port) = target.port {
        args.push("-p".to_string());
        args.push(port.to_string());
    }
    args.push(target.ssh_host_arg());
    args.push(format!(
        "uid=$(id -u) && case \"$uid\" in ''|*[!0-9]*) exit 1;; esac && root=\"{root}-$uid\" && mode=none && owner=none && if [ -L \"$root\" ]; then state=symlink; elif [ ! -e \"$root\" ]; then state=missing; elif [ ! -d \"$root\" ]; then state=not_dir; else owner=$(stat -c %u \"$root\" 2>/dev/null || stat -f %u \"$root\" 2>/dev/null || echo none); mode=$(stat -c %a \"$root\" 2>/dev/null || stat -f %Lp \"$root\" 2>/dev/null || echo none); if [ \"$owner\" != \"$uid\" ]; then state=bad_owner; elif [ ! -w \"$root\" ]; then state=not_writable; elif [ \"$mode\" != \"700\" ]; then state=weak_mode; else state=ok; fi; fi && printf 'uid=%s\\nstate=%s\\nmode=%s\\nowner=%s\\n' \"$uid\" \"$state\" \"$mode\" \"$owner\"",
        root = REMOTE_INBOX_ROOT
    ));
    args
}

/// 解析远端 Doctor 探测输出（忽略 MOTD 横幅），返回 `(uid, state, mode)`。
pub fn parse_remote_probe_output(stdout: &str) -> Option<(u32, String, String)> {
    let mut uid: Option<u32> = None;
    let mut state: Option<String> = None;
    let mut mode = String::from("none");
    for raw in stdout.lines() {
        let line = raw.trim();
        if let Some(v) = line.strip_prefix("uid=") {
            uid = v.trim().parse::<u32>().ok();
        } else if let Some(v) = line.strip_prefix("state=") {
            let s = v.trim();
            if matches!(
                s,
                "ok" | "missing" | "symlink" | "not_dir" | "bad_owner" | "not_writable" | "weak_mode"
            ) {
                state = Some(s.to_string());
            }
        } else if let Some(v) = line.strip_prefix("mode=") {
            let m = v.trim();
            if !m.is_empty() && m.len() <= 8 {
                mode = m.to_string();
            }
        }
    }
    Some((uid?, state?, mode))
}

fn classify_ssh_probe_error(err: &str, is_ipv6: bool) -> (String, String) {
    let lower = err.to_ascii_lowercase();
    if lower.contains("permission denied") || lower.contains("publickey") {
        (
            "SSH 免密认证失败".to_string(),
            "请确认本机公钥已加入远端 ~/.ssh/authorized_keys，且可在终端无交互执行 ssh 登录".to_string(),
        )
    } else if lower.contains("host key verification failed") {
        (
            "远端主机指纹未信任".to_string(),
            "请先在终端手动执行一次 ssh 连接并确认 known_hosts 指纹".to_string(),
        )
    } else if lower.contains("could not resolve hostname") || lower.contains("name or service not known") {
        (
            "无法解析远端主机名".to_string(),
            "请检查 ~/.ssh/config、DNS 或 Orca 中该远程 Bot 的 server 配置".to_string(),
        )
    } else if lower.contains("network is unreachable")
        || lower.contains("no route to host")
        || lower.contains("connection timed out")
        || lower.contains("超时")
    {
        let hint = if is_ipv6 {
            "请确认本机与远端 IPv6 路由可达，并检查防火墙是否放行 SSH 端口"
        } else {
            "请确认远端主机在线、SSH 端口可达且无网络/代理阻断"
        };
        ("SSH 连接超时或网络不可达".to_string(), hint.to_string())
    } else {
        (
            err.to_string(),
            "请检查 SSH 配置并尝试在终端执行 `ssh -o BatchMode=yes <host> id` 排查".to_string(),
        )
    }
}

/// 探测单个远程 SSH Bot 主机的连通性、IPv6 格式与 `/tmp/wecom-bridge-inbox-<uid>` 权限。
pub async fn probe_remote_host(host: &str) -> RemoteHostProbeResult {
    probe_remote_host_with_transport(host, default_remote_transport()).await
}

/// 可注入 `RemoteTransport` 的远端主机探测实现（便于集成测试离线回归）。
pub async fn probe_remote_host_with_transport(
    host: &str,
    transport: Arc<dyn RemoteTransport>,
) -> RemoteHostProbeResult {
    let trimmed = host.trim();
    if !crate::orca::is_valid_remote_host(trimmed) {
        return RemoteHostProbeResult {
            host: trimmed.to_string(),
            is_ipv6: trimmed.contains(':'),
            status: "error".to_string(),
            ssh_ok: false,
            inbox_state: "unknown".to_string(),
            detail: "远程主机标识非法".to_string(),
            hint: Some("请检查 Orca 远程 Bot 的 server 配置是否包含非法字符".to_string()),
        };
    }
    let Some(target) = parse_ssh_target(trimmed) else {
        return RemoteHostProbeResult {
            host: trimmed.to_string(),
            is_ipv6: trimmed.contains(':'),
            status: "error".to_string(),
            ssh_ok: false,
            inbox_state: "unknown".to_string(),
            detail: "远程主机地址无法解析".to_string(),
            hint: Some("IPv6 带端口请使用 [addr]:port 格式（如 dev@[::1]:2222）".to_string()),
        };
    };
    let is_ipv6 = target.host.contains(':');
    let family_tag = if is_ipv6 { "（IPv6）" } else { "" };
    let args = build_remote_doctor_probe_args(&target);
    match transport.run_ssh(&args, REMOTE_DOCTOR_TIMEOUT_SECS, true).await {
        Err(err) => {
            let (summary, hint) = classify_ssh_probe_error(&err, is_ipv6);
            RemoteHostProbeResult {
                host: trimmed.to_string(),
                is_ipv6,
                status: "error".to_string(),
                ssh_ok: false,
                inbox_state: "unreachable".to_string(),
                detail: format!("SSH 握手失败{family_tag}：{summary}"),
                hint: Some(hint),
            }
        }
        Ok(stdout) => match parse_remote_probe_output(&stdout) {
            None => RemoteHostProbeResult {
                host: trimmed.to_string(),
                is_ipv6,
                status: "warn".to_string(),
                ssh_ok: true,
                inbox_state: "unknown".to_string(),
                detail: format!("SSH 已连通{family_tag}，但未能解析远端目录检查输出"),
                hint: Some("确认远端默认 shell 为 POSIX 兼容（sh/bash/zsh）且 id/stat 可用".to_string()),
            },
            Some((uid, state, mode)) => {
                let inbox_path = format!("{REMOTE_INBOX_ROOT}-{uid}");
                match state.as_str() {
                    "ok" => RemoteHostProbeResult {
                        host: trimmed.to_string(),
                        is_ipv6,
                        status: "ok".to_string(),
                        ssh_ok: true,
                        inbox_state: state,
                        detail: format!("SSH 连通{family_tag}，{inbox_path} 权限正常（{mode}）"),
                        hint: None,
                    },
                    "missing" => RemoteHostProbeResult {
                        host: trimmed.to_string(),
                        is_ipv6,
                        status: "ok".to_string(),
                        ssh_ok: true,
                        inbox_state: state,
                        detail: format!("SSH 连通{family_tag}，附件目录 {inbox_path} 将在首次上传时自动创建"),
                        hint: None,
                    },
                    "weak_mode" => RemoteHostProbeResult {
                        host: trimmed.to_string(),
                        is_ipv6,
                        status: "warn".to_string(),
                        ssh_ok: true,
                        inbox_state: state,
                        detail: format!("SSH 连通{family_tag}，但 {inbox_path} 权限偏宽（当前 {mode}，建议 700）"),
                        hint: Some(format!("下次上传会自动修正，或手动执行：chmod 700 {inbox_path}")),
                    },
                    "symlink" => RemoteHostProbeResult {
                        host: trimmed.to_string(),
                        is_ipv6,
                        status: "error".to_string(),
                        ssh_ok: true,
                        inbox_state: state,
                        detail: format!("远端 {inbox_path} 是符号链接，已拒绝使用"),
                        hint: Some(format!("请检查并移除异常软链后重试：{inbox_path}")),
                    },
                    "bad_owner" => RemoteHostProbeResult {
                        host: trimmed.to_string(),
                        is_ipv6,
                        status: "error".to_string(),
                        ssh_ok: true,
                        inbox_state: state,
                        detail: format!("远端 {inbox_path} 属主不是当前 SSH 用户（uid {uid}）"),
                        hint: Some(format!("请修正目录属主或删除后由桥接重建：{inbox_path}")),
                    },
                    "not_writable" => RemoteHostProbeResult {
                        host: trimmed.to_string(),
                        is_ipv6,
                        status: "error".to_string(),
                        ssh_ok: true,
                        inbox_state: state,
                        detail: format!("远端 {inbox_path} 当前不可写（mode {mode}）"),
                        hint: Some(format!("请确保当前 SSH 用户可写：chmod 700 {inbox_path}")),
                    },
                    _ => RemoteHostProbeResult {
                        host: trimmed.to_string(),
                        is_ipv6,
                        status: "error".to_string(),
                        ssh_ok: true,
                        inbox_state: state,
                        detail: format!("远端 {inbox_path} 不是普通目录"),
                        hint: Some(format!("请检查并移除同名非目录文件：{inbox_path}")),
                    },
                }
            }
        },
    }
}

fn parse_prepared_remote_root(stdout: &str) -> std::result::Result<String, String> {
    stdout
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| is_valid_remote_inbox_root(line))
        .map(str::to_string)
        .ok_or_else(|| "远端未返回合法的入站同步目录".to_string())
}

/// 判断上传失败的附件是否可作为文本内联：必须是「文件」类型（非图片/语音/视频）、
/// <= 32 KB、不含 NUL 字节且为合法 UTF-8。
pub fn inline_text_candidate(kind: MediaKind, mime_type: &str, bytes: &[u8]) -> Option<String> {
    if !matches!(kind, MediaKind::File) {
        return None;
    }
    let mime = mime_type.trim().to_ascii_lowercase();
    if mime.starts_with("image/") || mime.starts_with("audio/") || mime.starts_with("video/") {
        return None;
    }
    if bytes.len() as u64 > REMOTE_INLINE_MAX_BYTES {
        return None;
    }
    if bytes.contains(&0) {
        return None;
    }
    let text = std::str::from_utf8(bytes).ok()?;
    // 含较多不可见控制字符的内容视为二进制
    let ctrl = text
        .chars()
        .filter(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        .count();
    if ctrl > 0 {
        return None;
    }
    Some(text.to_string())
}

async fn fallback_after_upload_failure(
    att: &SavedAttachment,
    reason: String,
) -> RemoteInboundOutcome {
    let reason = scrub_local_path_mentions(&reason, &att.local_path);
    if matches!(att.kind, MediaKind::File) && att.size_bytes <= REMOTE_INLINE_MAX_BYTES {
        if let Ok(meta) = tokio::fs::symlink_metadata(&att.local_path).await {
            if meta.is_file() && meta.len() <= REMOTE_INLINE_MAX_BYTES {
                if let Ok(bytes) = tokio::fs::read(&att.local_path).await {
                    if let Some(content) = inline_text_candidate(att.kind, &att.mime_type, &bytes) {
                        return RemoteInboundOutcome::Inlined { content, reason };
                    }
                }
            }
        }
    }
    RemoteInboundOutcome::Failed { reason }
}

/// 把企微入站附件通过 scp 上行同步到远程 SSH Target 的按用户隔离目录
/// `/tmp/wecom-bridge-inbox-<uid>/<YYYYMMDD>/`。
/// 多附件采用有界并发上传并受单轮总时间预算约束；返回与输入一一对应的结果，不含本机路径。
pub async fn sync_inbound_attachments_to_remote(
    on_host: &str,
    attachments: &[SavedAttachment],
    max_upload_bytes: u64,
) -> Vec<RemoteInboundAttachment> {
    sync_inbound_attachments_to_remote_with_transport(
        on_host,
        attachments,
        max_upload_bytes,
        default_remote_transport(),
    )
    .await
}

/// 可注入 `RemoteTransport` 的入站附件上行同步实现（便于集成测试离线回归）。
pub async fn sync_inbound_attachments_to_remote_with_transport(
    on_host: &str,
    attachments: &[SavedAttachment],
    max_upload_bytes: u64,
    transport: Arc<dyn RemoteTransport>,
) -> Vec<RemoteInboundAttachment> {
    let limit = if max_upload_bytes == 0 {
        REMOTE_INBOUND_MAX_UPLOAD_BYTES
    } else {
        max_upload_bytes
    };
    let date = chrono::Local::now().format("%Y%m%d").to_string();
    let target = if crate::orca::is_valid_remote_host(on_host) {
        parse_ssh_target(on_host)
    } else {
        None
    };

    let prepared: std::result::Result<String, String> = if !is_valid_inbox_date(&date) {
        Err("远端目录日期非法".to_string())
    } else {
        match &target {
            Some(t) => match build_remote_inbox_prepare_args(t, &date) {
                Ok(args) => transport
                    .run_ssh(&args, REMOTE_PREPARE_TIMEOUT_SECS, true)
                    .await
                    .and_then(|out| parse_prepared_remote_root(&out)),
                Err(e) => Err(e),
            },
            None => Err("远程主机标识无法解析".to_string()),
        }
    };
    if let Err(e) = &prepared {
        tracing::warn!(on_host = %on_host, reason = %e, "准备远端入站附件目录失败，入站附件将按降级策略处理");
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(REMOTE_UPLOAD_TOTAL_BUDGET_SECS);
    let sem = Arc::new(tokio::sync::Semaphore::new(REMOTE_UPLOAD_CONCURRENCY));
    let mut join_set = tokio::task::JoinSet::new();

    for (idx, att) in attachments.iter().enumerate() {
        let sem = Arc::clone(&sem);
        let transport = Arc::clone(&transport);
        let target = target.clone();
        let prepared = prepared.clone();
        let date = date.clone();
        let att = att.clone();
        join_set.spawn(async move {
            let started = Instant::now();
            let outcome = match tokio::time::timeout_at(deadline, sem.acquire_owned()).await {
                Ok(Ok(_permit)) => {
                    sync_one_inbound_attachment(
                        transport.as_ref(),
                        target.as_ref(),
                        &prepared,
                        &date,
                        &att,
                        limit,
                        deadline,
                    )
                    .await
                }
                Ok(Err(_)) => fallback_after_upload_failure(&att, "上行同步信号量已关闭".to_string()).await,
                Err(_) => {
                    fallback_after_upload_failure(
                        &att,
                        format!("上行同步总耗时超过预算（{REMOTE_UPLOAD_TOTAL_BUDGET_SECS}s）"),
                    )
                    .await
                }
            };
            (idx, outcome, started.elapsed().as_millis() as u64)
        });
    }

    let mut outcomes: Vec<Option<(RemoteInboundOutcome, u64)>> = vec![None; attachments.len()];
    while let Some(joined) = join_set.join_next().await {
        if let Ok((idx, outcome, elapsed_ms)) = joined {
            if let Some(slot) = outcomes.get_mut(idx) {
                *slot = Some((outcome, elapsed_ms));
            }
        }
    }

    let metrics = crate::telemetry::global_metrics();
    let mut results = Vec::with_capacity(attachments.len());
    for (att, outcome_opt) in attachments.iter().zip(outcomes.into_iter()) {
        let (outcome, elapsed_ms) = outcome_opt.unwrap_or_else(|| {
            (
                RemoteInboundOutcome::Failed {
                    reason: "上行同步任务异常中断".to_string(),
                },
                0,
            )
        });
        match &outcome {
            RemoteInboundOutcome::Synced { remote_path } => {
                metrics.record_upload_synced(elapsed_ms);
                tracing::info!(
                    on_host = %on_host,
                    file = %att.file_name,
                    remote_path = %remote_path,
                    elapsed_ms,
                    "入站附件已通过 scp 同步到远程 SSH Target"
                );
            }
            RemoteInboundOutcome::Inlined { reason, .. } => {
                metrics.record_upload_inlined(elapsed_ms);
                tracing::warn!(
                    on_host = %on_host,
                    file = %att.file_name,
                    reason = %reason,
                    elapsed_ms,
                    "入站附件上传至远端失败，已内联文本内容"
                );
            }
            RemoteInboundOutcome::Failed { reason } => {
                metrics.record_upload_failed(elapsed_ms);
                tracing::warn!(
                    on_host = %on_host,
                    file = %att.file_name,
                    reason = %reason,
                    elapsed_ms,
                    "入站附件上传至远端失败"
                );
            }
        }
        results.push(RemoteInboundAttachment {
            kind: att.kind,
            file_name: att.file_name.clone(),
            mime_type: att.mime_type.clone(),
            size_bytes: att.size_bytes,
            outcome,
        });
    }
    results
}

async fn sync_one_inbound_attachment(
    transport: &dyn RemoteTransport,
    target: Option<&SshTarget>,
    prepared: &std::result::Result<String, String>,
    date: &str,
    att: &SavedAttachment,
    limit: u64,
    deadline: tokio::time::Instant,
) -> RemoteInboundOutcome {
    let meta = match tokio::fs::symlink_metadata(&att.local_path).await {
        Ok(m) => m,
        Err(e) => {
            return RemoteInboundOutcome::Failed {
                reason: scrub_local_path_mentions(&format!("本地附件不存在或无法读取: {e}"), &att.local_path),
            }
        }
    };
    if !meta.is_file() {
        return RemoteInboundOutcome::Failed {
            reason: "本地附件不是普通文件".to_string(),
        };
    }
    if meta.len() > limit {
        return RemoteInboundOutcome::Failed {
            reason: format!("文件大小 {} 字节超过上行同步上限 {} 字节", meta.len(), limit),
        };
    }
    let Some(target) = target else {
        return fallback_after_upload_failure(att, "远程主机标识无法解析".to_string()).await;
    };
    let remote_root = match prepared {
        Ok(root) => root,
        Err(e) => return fallback_after_upload_failure(att, format!("远端目录准备失败: {e}")).await,
    };
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return fallback_after_upload_failure(
            att,
            format!("上行同步总耗时超过预算（{REMOTE_UPLOAD_TOTAL_BUDGET_SECS}s）"),
        )
        .await;
    }
    let short_id: String = Uuid::new_v4().simple().to_string().chars().take(8).collect();
    let source_name = if att.file_name.trim().is_empty() {
        att.local_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default()
    } else {
        att.file_name.clone()
    };
    let safe_name = sanitize_inbound_upload_name(&source_name, &short_id);
    let remote_path = format!("{remote_root}/{date}/{safe_name}");
    let args = match build_remote_scp_upload_args(target, &att.local_path, &remote_path) {
        Ok(a) => a,
        Err(e) => return fallback_after_upload_failure(att, e).await,
    };
    let timeout_secs = REMOTE_UPLOAD_TIMEOUT_SECS.min(remaining.as_secs().max(1));
    match transport.run_scp(&args, timeout_secs).await {
        Ok(()) => RemoteInboundOutcome::Synced { remote_path },
        Err(e) => fallback_after_upload_failure(att, e).await,
    }
}

#[cfg(test)]
mod remote_tests {
    use super::*;

    fn t(user: Option<&str>, host: &str, port: Option<u16>) -> Option<SshTarget> {
        Some(SshTarget {
            user: user.map(str::to_string),
            host: host.to_string(),
            port,
        })
    }

    #[test]
    fn parse_ssh_target_cases() {
        assert_eq!(parse_ssh_target("dsh-orca"), t(None, "dsh-orca", None));
        assert_eq!(
            parse_ssh_target("dev@dsh-orca:2222"),
            t(Some("dev"), "dsh-orca", Some(2222))
        );
        assert_eq!(parse_ssh_target("dev@dsh-orca"), t(Some("dev"), "dsh-orca", None));
        assert_eq!(parse_ssh_target("127.0.0.1:2222"), t(None, "127.0.0.1", Some(2222)));
        assert_eq!(
            parse_ssh_target("dev@127.0.0.1:2222"),
            t(Some("dev"), "127.0.0.1", Some(2222))
        );
        assert_eq!(parse_ssh_target("[::1]:2222"), t(None, "::1", Some(2222)));
        assert_eq!(parse_ssh_target("dev@[::1]:2222"), t(Some("dev"), "::1", Some(2222)));
        assert_eq!(parse_ssh_target("[::1]"), t(None, "::1", None));
        assert_eq!(parse_ssh_target("::1"), t(None, "::1", None));
        for bad in [
            "",
            "   ",
            "-oProxyCommand=x",
            "-dsh-orca",
            "dsh orca",
            "dev@",
            "@dsh-orca",
            "a@b@c",
            "dsh-orca:",
            "dsh-orca:abc",
            "dsh-orca:0",
            "dsh-orca:70000",
            "host/path",
            "dsh-orca;rm",
            "[::1",
            "[::1]2222",
        ] {
            assert!(parse_ssh_target(bad).is_none(), "should reject {bad:?}");
        }
    }

    #[test]
    fn build_remote_scp_args_cases() {
        let target = parse_ssh_target("dev@dsh-orca:2222").unwrap();
        let args = build_remote_scp_args(&target, "/home/dev/workspace/a b.png", Path::new("/tmp/x"));
        assert_eq!(
            args,
            vec![
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=10",
                "-P",
                "2222",
                "--",
                "dev@dsh-orca:/home/dev/workspace/a b.png",
                "/tmp/x"
            ]
        );
        let alias = parse_ssh_target("dsh-orca").unwrap();
        let args = build_remote_scp_args(&alias, "/home/dev/workspace/arch.png", Path::new("/tmp/y"));
        assert!(!args.iter().any(|a| a == "-P"));
        assert!(args.windows(2).any(|w| w[0] == "--" && w[1] == "dsh-orca:/home/dev/workspace/arch.png"));
        let v6 = parse_ssh_target("[::1]:2222").unwrap();
        let args = build_remote_scp_args(&v6, "/tmp/a.png", Path::new("/tmp/z"));
        assert!(args.iter().any(|a| a == "[::1]:/tmp/a.png"));
    }

    #[test]
    fn remote_file_path_validation() {
        assert!(validate_remote_file_path("/home/dev/workspace/arch.png").is_ok());
        assert!(validate_remote_file_path("/home/dev/workspace/architecture diagram.png").is_ok());
        assert!(validate_remote_file_path("/home/dev/workspace/tokenizer_diagram.png").is_ok());
        assert!(validate_remote_file_path("/home/dev/workspace/myTokenizer.png").is_ok());
        assert!(validate_remote_file_path("/home/dev/workspace/secretariat_plan.pdf").is_ok());
        for bad in [
            "../etc/passwd",
            "/home/dev/../../etc/passwd",
            "/etc/passwd",
            "/etc/hosts",
            "/root/a.png",
            "/proc/self/environ",
            "/sys/kernel",
            "/home/dev/.ssh/id_rsa",
            "/home/dev/.ssh/config",
            "/home/dev/workspace/.env",
            "/home/dev/workspace/.env.prod",
            "/home/dev/workspace/credentials.json",
            "/home/dev/workspace/my_secret.png",
            "/home/dev/workspace/api_token.txt",
            "/home/dev/workspace/apiSecret.json",
            "/home/dev/workspace/authToken.txt",
            "/home/dev/workspace/APIToken.env",
            "/home/dev/workspace/dbPassword.yaml",
            "home/dev/workspace/arch.png",
            "./arch.png",
            "/home/dev/workspace/",
            "/home/dev/workspace/\u{60}id\u{60}.png",
            "/home/dev/$(id).png",
            "/home/dev/a\nb.png",
            "/home/dev/*.png",
            "/home/dev/bridge.db",
            "/home/dev/config.toml",
        ] {
            assert!(validate_remote_file_path(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn inbound_upload_name_sanitization() {
        let cases: &[(&str, &str)] = &[
            ("../../etc/passwd", "abcd1234-passwd"),
            ("..\\..\\windows\\evil.txt", "abcd1234-evil.txt"),
            ("my report v2.txt", "abcd1234-myreportv2.txt"),
            ("a'b\"c.toml", "abcd1234-abc.toml"),
            ("x;rm -rf $|y&.sh", "abcd1234-xrm-rfy.sh"),
            ("报告 (最终).md", "abcd1234-报告最终.md"),
            ("....", "abcd1234-file"),
            ("", "abcd1234-file"),
            ("/", "abcd1234-file"),
            ("-rf", "abcd1234-rf"),
        ];
        for (input, expect) in cases {
            let got = sanitize_inbound_upload_name(input, "abcd1234");
            assert_eq!(&got, expect, "input {input:?}");
            assert!(!got.contains(".."), "{got}");
            assert!(!got.contains('/') && !got.contains('\\') && !got.contains(' '), "{got}");
        }
        let long = format!("{}.json", "n".repeat(200));
        let got = sanitize_inbound_upload_name(&long, "abcd1234");
        assert!(got.ends_with(".json"));
        assert!(got.chars().count() <= 8 + 1 + 80);
    }

    #[test]
    fn inbound_remote_args_use_openssh_port_flags_and_safe_paths() {
        let target = parse_ssh_target("dev@dsh-orca:2222").unwrap();
        let prep = build_remote_inbox_prepare_args(&target, "20261230").unwrap();
        assert!(prep.windows(2).any(|w| w == ["-p", "2222"]));
        assert!(prep.windows(2).any(|w| w == ["-o", "BatchMode=yes"]));
        assert_eq!(prep[prep.len() - 2], "dev@dsh-orca");
        let cmd = prep.last().unwrap();
        assert!(cmd.contains("/tmp/wecom-bridge-inbox-$uid"));
        assert!(cmd.contains("[ ! -L \"$root\" ]"));
        assert!(cmd.contains("chmod 700"));
        assert!(cmd.contains("-mtime +7"));
        assert!(build_remote_inbox_prepare_args(&target, "2026; rm").is_err());

        // IPv6：ssh 不能带方括号，scp 必须带方括号
        let v6 = parse_ssh_target("dev@[::1]:2222").unwrap();
        let prep_v6 = build_remote_inbox_prepare_args(&v6, "20261230").unwrap();
        assert_eq!(prep_v6[prep_v6.len() - 2], "dev@::1");
        let scp_v6 = build_remote_scp_upload_args(
            &v6,
            Path::new("/tmp/local file.txt"),
            "/tmp/wecom-bridge-inbox-1000/20261230/abcd1234-a.txt",
        )
        .unwrap();
        assert_eq!(
            scp_v6.last().unwrap(),
            "dev@[::1]:/tmp/wecom-bridge-inbox-1000/20261230/abcd1234-a.txt"
        );

        let args = build_remote_scp_upload_args(
            &target,
            Path::new("/tmp/local file.txt"),
            "/tmp/wecom-bridge-inbox/20261230/abcd1234-a.txt",
        )
        .unwrap();
        assert_eq!(args[0], "-B");
        assert!(args.windows(2).any(|w| w == ["-P", "2222"]));
        assert!(args.windows(2).any(|w| w == ["-o", "ConnectTimeout=15"]));
        assert_eq!(args.last().unwrap(), "dev@dsh-orca:/tmp/wecom-bridge-inbox/20261230/abcd1234-a.txt");
        assert_eq!(
            parse_prepared_remote_root("welcome banner\n/tmp/wecom-bridge-inbox-1000\n").unwrap(),
            "/tmp/wecom-bridge-inbox-1000"
        );
        assert!(parse_prepared_remote_root("no path here").is_err());
        assert!(build_remote_scp_upload_args(
            &target,
            Path::new("/tmp/x"),
            "/tmp/wecom-bridge-inbox-1000/20261230/abcd1234-a.txt"
        )
        .is_ok());
        assert!(build_remote_scp_upload_args(
            &target,
            Path::new("/tmp/x"),
            "/tmp/wecom-bridge-inbox-abc/20261230/abcd1234-a.txt"
        )
        .is_err());
        assert!(build_remote_scp_upload_args(&target, Path::new("/tmp/x"), "/etc/passwd").is_err());
        assert!(build_remote_scp_upload_args(
            &target,
            Path::new("/tmp/x"),
            "/tmp/wecom-bridge-inbox/20261230/../x"
        )
        .is_err());
    }

    #[test]
    fn inbound_inline_candidate_rules() {
        assert_eq!(
            inline_text_candidate(MediaKind::File, "application/octet-stream", "key = 1\n".as_bytes()),
            Some("key = 1\n".to_string())
        );
        assert!(inline_text_candidate(MediaKind::Image, "image/png", b"hello").is_none());
        assert!(inline_text_candidate(MediaKind::File, "image/png", b"hello").is_none());
        assert!(inline_text_candidate(MediaKind::Voice, "audio/amr", b"hello").is_none());
        assert!(inline_text_candidate(MediaKind::File, "text/plain", b"a\0b").is_none());
        assert!(inline_text_candidate(MediaKind::File, "text/plain", &[0xff, 0xfe, 0xfd]).is_none());
        let big = vec![b'a'; (REMOTE_INLINE_MAX_BYTES + 1) as usize];
        assert!(inline_text_candidate(MediaKind::File, "text/plain", &big).is_none());
        let exact = vec![b'a'; REMOTE_INLINE_MAX_BYTES as usize];
        assert!(inline_text_candidate(MediaKind::File, "text/plain", &exact).is_some());
    }

    #[test]
    fn inbound_failure_reason_scrubs_local_paths() {
        let local = Path::new("/Users/someone/data/attachments/a.txt");
        let r = scrub_local_path_mentions(
            "scp: /Users/someone/data/attachments/a.txt: No such file; /home/bob/.ssh/id_rsa; /root/x; /tmp/secret.txt; C:\\Users\\Alice\\file.txt; remote=/tmp/wecom-bridge-inbox-1000/20261230/a.txt",
            local,
        );
        assert!(!r.contains("/Users/"), "{r}");
        assert!(!r.contains("/home/bob"), "{r}");
        assert!(!r.contains("/root/x"), "{r}");
        assert!(!r.contains("/tmp/secret.txt"), "{r}");
        assert!(!r.contains("C:\\Users\\"), "{r}");
        assert!(r.contains("/tmp/wecom-bridge-inbox-1000/20261230/a.txt"), "{r}");
    }

    #[tokio::test]
    async fn inbound_upload_failure_falls_back_without_local_paths() {
        let dir = std::env::temp_dir().join(format!("wec32-{}", Uuid::new_v4().simple()));
        fs::create_dir_all(&dir).unwrap();
        let mk = |name: &str, kind: MediaKind, mime: &str, bytes: &[u8]| {
            let p = dir.join(name);
            fs::write(&p, bytes).unwrap();
            SavedAttachment {
                kind,
                file_name: name.to_string(),
                local_path: p,
                mime_type: mime.to_string(),
                size_bytes: bytes.len() as u64,
                sha256_or_md5: None,
                inline_data_uri: None,
            }
        };
        let small = mk("conf.toml", MediaKind::File, "application/octet-stream", b"a = 1\n");
        let big = mk("big.txt", MediaKind::File, "text/plain", &vec![b'x'; 40_000]);
        let img = mk("pic.png", MediaKind::Image, "image/png", b"\x89PNG fake");
        let atts = vec![small, big, img];
        // 非法主机标识：不会发起任何 ssh/scp，直接走降级
        let res = sync_inbound_attachments_to_remote("bad host;x", &atts, 0).await;
        assert_eq!(res.len(), 3);
        match &res[0].outcome {
            RemoteInboundOutcome::Inlined { content, .. } => assert_eq!(content, "a = 1\n"),
            other => panic!("expected inline, got {other:?}"),
        }
        assert!(matches!(res[1].outcome, RemoteInboundOutcome::Failed { .. }));
        assert!(matches!(res[2].outcome, RemoteInboundOutcome::Failed { .. }));
        let _ = fs::remove_dir_all(&dir);
    }

}
