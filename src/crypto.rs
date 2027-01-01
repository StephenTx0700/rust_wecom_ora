use crate::error::{BridgeError, Result};
use aes::Aes256;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use cipher::block_padding::{NoPadding, Pkcs7};
use cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use md5::{Digest as _, Md5};
use rand::RngCore;
use sha1::Sha1;

type Aes256CbcEnc = cbc::Encryptor<Aes256>;
type Aes256CbcDec = cbc::Decryptor<Aes256>;

const WECOM_BLOCK_SIZE: usize = 32;

/// 企业微信自建应用回调报文加解密器（实现官方 WXBizMsgCrypt 规范）
#[derive(Debug, Clone)]
pub struct WxBizMsgCrypt {
    token: String,
    aes_key: [u8; 32],
    receive_id: String,
}

impl WxBizMsgCrypt {
    /// `encoding_aes_key` 为企微后台配置的 43 位 Base64 字符串（会自动补 `=`）
    pub fn new(token: impl Into<String>, encoding_aes_key: &str, receive_id: impl Into<String>) -> Result<Self> {
        let trimmed = encoding_aes_key.trim();
        let padded = if trimmed.len() == 43 {
            format!("{trimmed}=")
        } else {
            trimmed.to_string()
        };
        let key_bytes = BASE64
            .decode(padded.as_bytes())
            .map_err(|e| BridgeError::Crypto(format!("EncodingAESKey Base64 解码失败: {e}")))?;
        let aes_key: [u8; 32] = key_bytes
            .try_into()
            .map_err(|_| BridgeError::Crypto("EncodingAESKey 解码后必须为 32 字节".into()))?;

        Ok(Self {
            token: token.into(),
            aes_key,
            receive_id: receive_id.into(),
        })
    }

    /// SHA1 签名：将 [token, timestamp, nonce, encrypt] 按字典序排序后拼接计算
    pub fn signature(&self, timestamp: &str, nonce: &str, encrypted: &str) -> String {
        let mut parts = [self.token.as_str(), timestamp, nonce, encrypted];
        parts.sort_unstable();
        let joined = parts.concat();
        let mut hasher = Sha1::new();
        hasher.update(joined.as_bytes());
        hex::encode(hasher.finalize())
    }

    /// 恒定时间签名校验，避免时序侧信道
    pub fn verify_signature(&self, expected_sig: &str, timestamp: &str, nonce: &str, encrypted: &str) -> bool {
        let actual = self.signature(timestamp, nonce, encrypted);
        constant_time_eq(actual.as_bytes(), expected_sig.trim().as_bytes())
    }

    /// 校验 GET /wecom/callback 的 URL 有效性并返回明文 echostr
    pub fn verify_url(&self, msg_signature: &str, timestamp: &str, nonce: &str, echo_str: &str) -> Result<String> {
        if !self.verify_signature(msg_signature, timestamp, nonce, echo_str) {
            return Err(BridgeError::InvalidSignature);
        }
        self.decrypt_raw(echo_str)
    }

    /// 验签并解密 POST 回调密文 XML
    pub fn decrypt_msg(
        &self,
        msg_signature: &str,
        timestamp: &str,
        nonce: &str,
        encrypted: &str,
    ) -> Result<String> {
        if !self.verify_signature(msg_signature, timestamp, nonce, encrypted) {
            return Err(BridgeError::InvalidSignature);
        }
        self.decrypt_raw(encrypted)
    }

    /// 加密明文消息并生成签名（用于被动回复加密 XML）
    pub fn encrypt_msg(&self, plaintext: &str, timestamp: &str, nonce: &str) -> Result<(String, String)> {
        let mut random_prefix = [0u8; 16];
        rand::thread_rng().fill_bytes(&mut random_prefix);

        let msg_bytes = plaintext.as_bytes();
        let msg_len = (msg_bytes.len() as u32).to_be_bytes();
        let id_bytes = self.receive_id.as_bytes();

        let mut payload = Vec::with_capacity(16 + 4 + msg_bytes.len() + id_bytes.len());
        payload.extend_from_slice(&random_prefix);
        payload.extend_from_slice(&msg_len);
        payload.extend_from_slice(msg_bytes);
        payload.extend_from_slice(id_bytes);

        let padded = pkcs7_pad(&payload, WECOM_BLOCK_SIZE);
        let iv = &self.aes_key[..16];
        let encryptor = Aes256CbcEnc::new_from_slices(&self.aes_key, iv)
            .map_err(|e| BridgeError::Crypto(format!("初始化 AES 加密器失败: {e}")))?;
        let ciphertext = encryptor
            .encrypt_padded_vec_mut::<NoPadding>(&padded);
        let encrypted_b64 = BASE64.encode(ciphertext);
        let sig = self.signature(timestamp, nonce, &encrypted_b64);
        Ok((encrypted_b64, sig))
    }

    fn decrypt_raw(&self, encrypted_b64: &str) -> Result<String> {
        let ciphertext = BASE64
            .decode(encrypted_b64.trim().as_bytes())
            .map_err(|e| BridgeError::Crypto(format!("密文 Base64 解码失败: {e}")))?;
        if ciphertext.is_empty() || ciphertext.len() % 16 != 0 {
            return Err(BridgeError::Crypto("密文长度不是 AES 块大小的整数倍".into()));
        }

        let iv = &self.aes_key[..16];
        let decryptor = Aes256CbcDec::new_from_slices(&self.aes_key, iv)
            .map_err(|e| BridgeError::Crypto(format!("初始化 AES 解密器失败: {e}")))?;
        let mut buf = ciphertext;
        let decrypted = decryptor
            .decrypt_padded_mut::<NoPadding>(&mut buf)
            .map_err(|e| BridgeError::Crypto(format!("AES-256-CBC 解密失败: {e}")))?;

        let unpadded = pkcs7_unpad(decrypted, WECOM_BLOCK_SIZE)?;
        if unpadded.len() < 20 {
            return Err(BridgeError::Crypto("解密明文长度不足 20 字节".into()));
        }

        let msg_len = u32::from_be_bytes([unpadded[16], unpadded[17], unpadded[18], unpadded[19]]) as usize;
        let msg_end = 20usize
            .checked_add(msg_len)
            .ok_or_else(|| BridgeError::Crypto("消息长度溢出".into()))?;
        if msg_end > unpadded.len() {
            return Err(BridgeError::Crypto("消息长度超出解密缓冲".into()));
        }

        let msg_slice = &unpadded[20..msg_end];
        let receive_id_slice = &unpadded[msg_end..];
        let receive_id = std::str::from_utf8(receive_id_slice)
            .map_err(|e| BridgeError::Crypto(format!("receive_id 不是合法 UTF-8: {e}")))?;

        // receive_id 为空时跳过校验（兼容少数测试模式）
        if !self.receive_id.is_empty() && receive_id != self.receive_id {
            return Err(BridgeError::Crypto(format!(
                "receive_id 不匹配: 期望 {}, 实际 {}",
                self.receive_id, receive_id
            )));
        }

        String::from_utf8(msg_slice.to_vec())
            .map_err(|e| BridgeError::Crypto(format!("解密后的 XML 不是合法 UTF-8: {e}")))
    }
}

/// 智能机器人长连接 CDN 媒体文件解密（独立 aeskey，AES-256-CBC，IV = key[..16]）
///
/// 兼容 Base64（43/44 字符）、Hex（64 字符）或原始 32 字节 UTF-8 key 三种常见编码形式。
/// 注意：16 字节与 32 字节 PKCS#7 填充存在极小概率重叠，调用方在存在 `md5` 字段时应继续校验明文 MD5。
pub fn decrypt_media_bytes(encrypted_data: &[u8], raw_aes_key: &str) -> Result<Vec<u8>> {
    let key = decode_media_aes_key(raw_aes_key)?;
    if encrypted_data.is_empty() || encrypted_data.len() % 16 != 0 {
        return Err(BridgeError::Crypto("媒体密文长度非法（非 16 字节整数倍）".into()));
    }

    let iv = &key[..16];
    let decryptor = Aes256CbcDec::new_from_slices(&key, iv)
        .map_err(|e| BridgeError::Crypto(format!("初始化媒体解密器失败: {e}")))?;

    // 优先使用标准 PKCS#7（16 字节块），失败时兼容企微 32 字节块填充
    let mut buf_16 = encrypted_data.to_vec();
    if let Ok(plain) = decryptor.clone().decrypt_padded_mut::<Pkcs7>(&mut buf_16) {
        return Ok(plain.to_vec());
    }

    let mut buf_32 = encrypted_data.to_vec();
    let raw = decryptor
        .decrypt_padded_mut::<NoPadding>(&mut buf_32)
        .map_err(|e| BridgeError::Crypto(format!("媒体 AES-256-CBC 解密失败: {e}")))?;
    pkcs7_unpad(raw, WECOM_BLOCK_SIZE).map(|s| s.to_vec())
}

/// 辅助加密函数（主要用于单元测试和本地联调工具）
pub fn encrypt_media_bytes(plain_data: &[u8], raw_aes_key: &str) -> Result<Vec<u8>> {
    let key = decode_media_aes_key(raw_aes_key)?;
    let iv = &key[..16];
    let encryptor = Aes256CbcEnc::new_from_slices(&key, iv)
        .map_err(|e| BridgeError::Crypto(format!("初始化媒体加密器失败: {e}")))?;
    Ok(encryptor.encrypt_padded_vec_mut::<Pkcs7>(plain_data))
}

/// 将媒体专属 `aeskey` 字符串归一化为 32 字节密钥
pub fn decode_media_aes_key(raw: &str) -> Result<[u8; 32]> {
    let trimmed = raw.trim();

    // 1. 43/44 位 Base64
    if trimmed.len() == 43 || trimmed.len() == 44 {
        let padded = if trimmed.len() == 43 {
            format!("{trimmed}=")
        } else {
            trimmed.to_string()
        };
        if let Ok(bytes) = BASE64.decode(padded.as_bytes()) {
            if let Ok(arr) = bytes.try_into() {
                return Ok(arr);
            }
        }
    }

    // 2. 64 位 Hex
    if trimmed.len() == 64 {
        if let Ok(bytes) = hex::decode(trimmed) {
            if let Ok(arr) = bytes.try_into() {
                return Ok(arr);
            }
        }
    }

    // 3. 原始 32 字节 ASCII key
    if trimmed.len() == 32 {
        let arr: [u8; 32] = trimmed
            .as_bytes()
            .try_into()
            .map_err(|_| BridgeError::Crypto("媒体 aeskey 长度转换失败".into()))?;
        return Ok(arr);
    }

    Err(BridgeError::Crypto(format!(
        "不支持的媒体 aeskey 格式或长度: {} 字节",
        trimmed.len()
    )))
}

/// 计算十六进制小写 MD5，用于校验企微媒体文件完整性
pub fn md5_hex(data: &[u8]) -> String {
    let mut hasher = Md5::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

/// 校验回调时间戳是否在允许的时间偏差窗口内（防止重放旧报文；供可选策略调用）
pub fn is_timestamp_fresh(timestamp: &str, max_skew_secs: i64) -> bool {
    let Ok(ts) = timestamp.trim().parse::<i64>() else {
        return false;
    };
    let now = chrono::Utc::now().timestamp();
    (now - ts).abs() <= max_skew_secs.max(0)
}

fn pkcs7_pad(data: &[u8], block_size: usize) -> Vec<u8> {
    let rem = data.len() % block_size;
    let pad_len = block_size - rem;
    let mut out = Vec::with_capacity(data.len() + pad_len);
    out.extend_from_slice(data);
    out.resize(data.len() + pad_len, pad_len as u8);
    out
}

fn pkcs7_unpad(data: &[u8], block_size: usize) -> Result<&[u8]> {
    let Some(&last) = data.last() else {
        return Err(BridgeError::Crypto("PKCS#7 数据为空".into()));
    };
    let pad_len = last as usize;
    if pad_len == 0 || pad_len > block_size || pad_len > data.len() {
        return Err(BridgeError::Crypto(format!("非法 PKCS#7 填充长度: {pad_len}")));
    }
    let start = data.len() - pad_len;
    if data[start..].iter().any(|&b| b != last) {
        return Err(BridgeError::Crypto("PKCS#7 填充字节不一致".into()));
    }
    Ok(&data[..start])
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// 纯 Rust SHA-256（FIPS 180-4），供回调与 WS 长连接在缺少消息 ID 时计算确定性去重键，避免引入新依赖。
pub fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
        0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
        0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
        0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[4 * i], chunk[4 * i + 1], chunk[4 * i + 2], chunk[4 * i + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (hv, v) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *hv = hv.wrapping_add(v);
        }
    }
    let mut out = [0u8; 32];
    for (i, v) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wx_biz_msg_crypt_roundtrip() {
        let encoding_key = "jWmYm7qr5nMoAUwZRjGtBxmz3KA1tkAj3ykkR6q2B2A";
        let crypt = WxBizMsgCrypt::new("wecom_token_123", encoding_key, "ww1234567890").unwrap();
        let xml = "<xml><MsgType><![CDATA[text]]></MsgType><Content><![CDATA[你好 Orca]]></Content></xml>";

        let (encrypted, sig) = crypt.encrypt_msg(xml, "1735100000", "nonce42").unwrap();
        let decrypted = crypt
            .decrypt_msg(&sig, "1735100000", "nonce42", &encrypted)
            .unwrap();
        assert_eq!(decrypted, xml);

        let err = crypt.decrypt_msg("bad_sig", "1735100000", "nonce42", &encrypted);
        assert!(matches!(err, Err(BridgeError::InvalidSignature)));
    }

    #[test]
    fn media_aes_roundtrip_and_md5() {
        let b64_key = BASE64.encode([7u8; 32]);
        let plain = b"fake png bytes from wecom cdn for testing";
        let encrypted = encrypt_media_bytes(plain, &b64_key).unwrap();
        let decrypted = decrypt_media_bytes(&encrypted, &b64_key).unwrap();
        assert_eq!(decrypted, plain);
        assert_eq!(md5_hex(&decrypted), md5_hex(plain));
    }

    #[test]
    fn media_aes_key_hex_and_ascii() {
        let hex_key = hex::encode([0xabu8; 32]);
        assert_eq!(decode_media_aes_key(&hex_key).unwrap(), [0xabu8; 32]);

        let ascii_key = "0123456789abcdef0123456789abcdef";
        assert_eq!(decode_media_aes_key(ascii_key).unwrap(), *ascii_key.as_bytes());
    }
}
