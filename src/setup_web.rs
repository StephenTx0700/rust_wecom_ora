use crate::detect::detect_orca;
use crate::error::{BridgeError, Result};
use crate::setup::{open_in_browser, save_wizard_config, SetupSubmission};
use crate::wecom::pair::{
    PairStatus, PairedBotCredentials, WeComQrPairClient, DEFAULT_PAIR_BASE_URL, DEFAULT_PAIR_SOURCE,
};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Json};
use axum::routing::{get, post};
use axum::Router;
use qrcode::render::svg;
use reqwest::Client;
use serde::Deserialize;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Mutex};
use uuid::Uuid;

#[derive(Clone)]
struct WebSetupState {
    cfg_path: PathBuf,
    csrf_token: String,
    pair_client: WeComQrPairClient,
    paired_creds: Arc<Mutex<Option<PairedBotCredentials>>>,
    done_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

/// 启动内嵌本地 Web 首次启动向导（仅监听 127.0.0.1 随机端口，保存后自动关闭并转入桥接服务）
pub async fn run_web_setup(cfg_path: PathBuf, auto_open: bool) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let local_addr = listener.local_addr()?;
    let csrf_token = Uuid::new_v4().to_string();
    let url = format!("http://{local_addr}/?token={csrf_token}");

    let http = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let pair_client = WeComQrPairClient::new(http, DEFAULT_PAIR_BASE_URL, DEFAULT_PAIR_SOURCE);
    let (done_tx, done_rx) = oneshot::channel::<()>();

    let state = WebSetupState {
        cfg_path: cfg_path.clone(),
        csrf_token,
        pair_client,
        paired_creds: Arc::new(Mutex::new(None)),
        done_tx: Arc::new(Mutex::new(Some(done_tx))),
    };

    let app = Router::new()
        .route("/", get(serve_index))
        .route("/api/detect-orca", get(api_detect_orca))
        .route("/api/pair/start", post(api_pair_start))
        .route("/api/pair/status", get(api_pair_status))
        .route("/api/save", post(api_save))
        .with_state(state);

    println!("\n========================================================");
    println!("wecom-orca-bridge 首次启动配置向导已开启（仅本机可访问）");
    println!("浏览器地址：{url}");
    println!("目标配置：{}", cfg_path.display());
    println!("完成绑定并点击“保存并启动桥接”后，将自动进入常驻运行。");
    println!("========================================================\n");

    if auto_open {
        open_in_browser(&url);
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = done_rx => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        })
        .await
        .map_err(|e| BridgeError::Internal(format!("本地向导服务退出异常: {e}")))?;

    Ok(())
}

fn ct_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    let mut diff = ab.len() ^ bb.len();
    for (x, y) in ab.iter().zip(bb.iter()) {
        diff |= (*x ^ *y) as usize;
    }
    diff == 0
}

fn verify_token(headers: &HeaderMap, expected: &str) -> bool {
    headers
        .get("x-setup-token")
        .and_then(|v| v.to_str().ok())
        .map(|s| ct_eq(s, expected))
        .unwrap_or(false)
}

#[derive(Deserialize)]
struct IndexQuery {
    token: Option<String>,
}

async fn serve_index(
    State(state): State<WebSetupState>,
    Query(q): Query<IndexQuery>,
) -> impl IntoResponse {
    let ok = q
        .token
        .as_deref()
        .map(|t| ct_eq(t, state.csrf_token.as_str()))
        .unwrap_or(false);
    if !ok {
        return (
            StatusCode::FORBIDDEN,
            Html("<p style=\"font-family:sans-serif;padding:24px\">缺少或无效的访问令牌，请使用终端打印的完整本机地址打开向导。</p>".to_string()),
        );
    }
    (
        StatusCode::OK,
        Html(WIZARD_HTML.replace("__SETUP_TOKEN__", &state.csrf_token)),
    )
}

#[derive(Deserialize)]
struct DetectQuery {
    cli: Option<String>,
}

async fn api_detect_orca(
    State(state): State<WebSetupState>,
    headers: HeaderMap,
    Query(q): Query<DetectQuery>,
) -> impl IntoResponse {
    if !verify_token(&headers, &state.csrf_token) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid setup token" })));
    }
    let report = detect_orca(q.cli.as_deref()).await;
    (StatusCode::OK, Json(json!(report)))
}

async fn api_pair_start(
    State(state): State<WebSetupState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if !verify_token(&headers, &state.csrf_token) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid setup token" })));
    }
    *state.paired_creds.lock().await = None;
    match state.pair_client.generate_qr().await {
        Ok(session) => {
            let safe_auth_url = if session.auth_url.starts_with("https://")
                || session.auth_url.starts_with("http://")
            {
                session.auth_url.clone()
            } else {
                String::new()
            };
            let qr_svg = if safe_auth_url.is_empty() {
                String::new()
            } else {
                render_svg_qr(&safe_auth_url).unwrap_or_default()
            };
            (
                StatusCode::OK,
                Json(json!({
                    "scode": session.scode,
                    "auth_url": safe_auth_url,
                    "svg": qr_svg,
                })),
            )
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

#[derive(Deserialize)]
struct PairStatusQuery {
    scode: String,
}

async fn api_pair_status(
    State(state): State<WebSetupState>,
    headers: HeaderMap,
    Query(q): Query<PairStatusQuery>,
) -> impl IntoResponse {
    if !verify_token(&headers, &state.csrf_token) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid setup token" })));
    }
    match state.pair_client.query_result(&q.scode).await {
        Ok(PairStatus::Waiting) => (StatusCode::OK, Json(json!({ "status": "waiting" }))),
        Ok(PairStatus::Scanned) => (StatusCode::OK, Json(json!({ "status": "scanned" }))),
        Ok(PairStatus::Expired) => (StatusCode::OK, Json(json!({ "status": "expired" }))),
        Ok(PairStatus::Failed(reason)) => (
            StatusCode::OK,
            Json(json!({ "status": "failed", "reason": reason })),
        ),
        Ok(PairStatus::Success(creds)) => {
            let bot_id = creds.bot_id.clone();
            // secret 仅缓存在服务端内存中，不回传给前端 JS
            let mut guard = state.paired_creds.lock().await;
            *guard = Some(creds);
            (
                StatusCode::OK,
                Json(json!({ "status": "success", "bot_id": bot_id })),
            )
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "status": "error", "reason": e.to_string() })),
        ),
    }
}

async fn api_save(
    State(state): State<WebSetupState>,
    headers: HeaderMap,
    Json(submission): Json<SetupSubmission>,
) -> impl IntoResponse {
    if !verify_token(&headers, &state.csrf_token) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "invalid setup token" })));
    }
    let cached = state.paired_creds.lock().await.clone();
    let has_bid = submission
        .bot_id
        .as_deref()
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false);
    let has_sec = submission
        .bot_secret
        .as_deref()
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false);
    if has_bid != has_sec {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "手动填写凭证时必须同时提供 Bot ID 与 Secret；如需使用扫码凭证请将两项留空。" })),
        );
    }
    let has_manual = has_bid && has_sec;

    if cached.is_none() && !has_manual {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "请先扫码绑定企业微信机器人，或手动填写 Bot ID 与 Secret。" })),
        );
    }

    if let Err(e) = save_wizard_config(&state.cfg_path, &submission, cached.as_ref()) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("保存配置失败: {e}") })),
        );
    }

    if let Some(tx) = state.done_tx.lock().await.take() {
        let _ = tx.send(());
    }
    (
        StatusCode::OK,
        Json(json!({ "ok": true, "path": state.cfg_path.display().to_string() })),
    )
}

pub fn render_svg_qr(content: &str) -> Result<String> {
    let code = qrcode::QrCode::new(content.as_bytes())
        .map_err(|e| BridgeError::Internal(format!("生成 SVG 二维码失败: {e}")))?;
    Ok(code
        .render::<svg::Color>()
        .min_dimensions(208, 208)
        .dark_color(svg::Color("#0F172A"))
        .light_color(svg::Color("#FFFFFF"))
        .build())
}

const WIZARD_HTML: &str = r#"<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>wecom-orca-bridge 首次启动向导</title>
  <style>
    * { box-sizing: border-box; }
    body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", "Microsoft YaHei", sans-serif; background: #F8FAFC; color: #0F172A; }
    .wrap { max-width: 960px; margin: 32px auto; padding: 0 20px; }
    h1 { font-size: 22px; margin: 0 0 6px; }
    .sub { color: #64748B; font-size: 13px; margin: 0 0 24px; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
    @media (max-width: 760px) { .grid { grid-template-columns: 1fr; } }
    .card { background: #fff; border: 1px solid #E2E8F0; border-radius: 10px; padding: 20px; }
    .card h2 { font-size: 15px; margin: 0 0 12px; }
    label { display: block; font-size: 12px; color: #475569; margin: 10px 0 4px; }
    input, select { width: 100%; padding: 8px 10px; border: 1px solid #CBD5E1; border-radius: 6px; font-size: 13px; font-family: ui-monospace, Menlo, monospace; }
    button { padding: 8px 14px; border-radius: 6px; border: 1px solid #CBD5E1; background: #fff; color: #0F172A; font-size: 13px; cursor: pointer; }
    button.primary { background: #C2410C; border-color: #C2410C; color: #fff; font-weight: 600; }
    button.primary:hover { background: #9A3412; }
    .meta { font-size: 12px; color: #64748B; line-height: 1.6; }
    .term-list { margin-top: 10px; display: flex; flex-direction: column; gap: 6px; }
    .term-item { padding: 8px 10px; border: 1px solid #E2E8F0; border-radius: 6px; font-size: 12px; cursor: pointer; display: flex; justify-content: space-between; }
    .term-item.active { border-color: #C2410C; background: #FFF7ED; color: #9A3412; }
    .qr-box { margin-top: 12px; border: 1px solid #E2E8F0; border-radius: 8px; padding: 14px; display: flex; flex-direction: column; align-items: center; background: #F8FAFC; min-height: 240px; justify-content: center; }
    .qr-box img { max-width: 208px; height: auto; display: block; }
    .footer { margin-top: 20px; display: flex; justify-content: space-between; align-items: center; gap: 12px; flex-wrap: wrap; }
    .status { font-size: 12px; color: #9A3412; }
  </style>
</head>
<body>
  <div class="wrap">
    <h1>wecom-orca-bridge 首次启动配置向导</h1>
    <p class="sub">仅监听本机 127.0.0.1 · 完成绑定后将自动写入 config.toml（权限 0600）并立即启动桥接服务。</p>
    <div class="grid">
      <div class="card">
        <h2>01. 自动检测并关联 Orca 桌面端</h2>
        <div class="meta" id="orcaSummary">正在扫描系统安装的 Orca...</div>
        <label>orca CLI 路径（可手动覆盖）</label>
        <div style="display:flex;gap:8px">
          <input id="cliBin" value="orca" />
          <button type="button" onclick="detectOrca()">重新检测</button>
        </div>
        <label>选择要绑定的目标终端（term_*）</label>
        <div class="term-list" id="termList"></div>
        <label style="margin-top:12px">或选择已创建的 Orca Bots（bot:&lt;名称&gt;）</label>
        <div class="term-list" id="botList"><div class="meta">正在探测 Orca Bots...</div></div>
        <label>后端模式</label>
        <select id="backend">
          <option value="cli_terminal">cli_terminal（终端窗格，双向一问一答）</option>
          <option value="cli_orchestration">cli_orchestration（编排/Orca Bot，尝试 --wait / inbox 回传回复）</option>
        </select>
        <label>编排邮箱终端句柄（可选，orchestration_from）</label>
        <input id="orchestrationFrom" placeholder="留空则启动时自动创建 wecom-bridge 并固定写入 config.toml" />
        <label>群聊触发策略</label>
        <select id="groupTrigger">
          <option value="mention_only">仅 @机器人 响应</option>
          <option value="always">响应所有消息</option>
        </select>
        <label>群聊会话隔离</label>
        <select id="groupIso">
          <option value="per_user">per_user（每人独立上下文）</option>
          <option value="shared_room">shared_room（整群共享）</option>
        </select>
      </div>
      <div class="card">
        <h2>02. 绑定企业微信智能机器人</h2>
        <div style="display:flex;gap:8px;align-items:center">
          <button id="pairBtn" class="primary" type="button" onclick="startPair()">生成扫码二维码</button>
          <span class="meta" id="pairStatus">等待发起扫码</span>
        </div>
        <div class="qr-box" id="qrBox"><span class="meta">点击上方按钮生成企业微信授权二维码</span></div>
        <details style="margin-top:14px">
          <summary style="font-size:12px;color:#475569;cursor:pointer">扫码失败？切换手动填写 Bot ID / Secret</summary>
          <label>Bot ID</label>
          <input id="manualBotId" placeholder="可选：仅手动模式填写" />
          <label>Secret</label>
          <input id="manualSecret" type="password" placeholder="可选：仅手动模式填写" />
        </details>
      </div>
    </div>
    <div class="card footer">
      <span class="status" id="saveMsg">提示：完成左右两侧选择后点击保存。</span>
      <button id="saveBtn" class="primary" type="button" onclick="saveAndStart()">保存并启动桥接</button>
    </div>
  </div>
  <script>
    const TOKEN = "__SETUP_TOKEN__";
    let selectedTerminal = "";
    let pollTimer = null;
    let pairedBotId = null;
    const hdrs = { "Content-Type": "application/json", "X-Setup-Token": TOKEN };

    let latestTerminals = [];
    let latestBots = [];

    function renderTerminals(items) {
      latestTerminals = items;
      const box = document.getElementById("termList");
      box.innerHTML = "";
      const entries = [{ handle: "", label: "跟随当前激活终端（默认推荐）" }, ...items];
      entries.forEach(item => {
        const el = document.createElement("div");
        el.className = "term-item" + (selectedTerminal === item.handle ? " active" : "");
        const left = document.createElement("span");
        left.textContent = item.label;
        const right = document.createElement("span");
        right.textContent = item.handle || "active";
        el.appendChild(left); el.appendChild(right);
        el.onclick = () => {
          selectedTerminal = item.handle;
          document.getElementById("backend").value = "cli_terminal";
          renderTerminals(latestTerminals);
          renderBots(latestBots);
        };
        box.appendChild(el);
      });
    }

    function renderBots(items) {
      latestBots = items;
      const box = document.getElementById("botList");
      box.innerHTML = "";
      if (!items.length) {
        const empty = document.createElement("div");
        empty.className = "meta";
        empty.textContent = "未探测到已创建的 Orca Bots（若已创建，可在企业微信发送 /bots 检查）。";
        box.appendChild(empty);
        return;
      }
      items.forEach(bot => {
        const el = document.createElement("div");
        el.className = "term-item" + (selectedTerminal === bot.target ? " active" : "");
        const left = document.createElement("span");
        left.textContent = bot.purpose ? `${bot.label} — ${bot.purpose}` : bot.label;
        const right = document.createElement("span");
        right.textContent = bot.target;
        el.appendChild(left); el.appendChild(right);
        el.onclick = () => {
          selectedTerminal = bot.target;
          document.getElementById("backend").value = "cli_orchestration";
          renderTerminals(latestTerminals);
          renderBots(latestBots);
        };
        box.appendChild(el);
      });
    }

    async function detectOrca() {
      const cli = document.getElementById("cliBin").value.trim();
      try {
        const res = await fetch(`/api/detect-orca?cli=${encodeURIComponent(cli)}`, { headers: hdrs });
        const data = await res.json();
        if (!res.ok) {
          document.getElementById("orcaSummary").textContent = data.error || "探测失败";
          return;
        }
        if (data.cli_path) document.getElementById("cliBin").value = data.cli_path;
        const botsCount = (data.bots || []).length;
        const summary = [
          data.cli_found ? `已找到 CLI: ${data.cli_path}` : "未找到 orca CLI",
          data.daemon_running ? "桌面端运行中" : "未探测到活跃工作区",
          botsCount ? `发现 ${botsCount} 个 Bot` : "未发现 Bot",
          data.config_exists ? (data.has_api_token ? "已发现 config.json (含 api_token)" : "已发现 config.json") : "未发现本地 config.json"
        ].join(" · ");
        document.getElementById("orcaSummary").textContent = summary + (data.hints && data.hints.length ? " — " + data.hints[0] : "");
        renderTerminals(data.terminals || []);
        renderBots(data.bots || []);
      } catch (err) {
        document.getElementById("orcaSummary").textContent = "无法连接本机向导服务，请确认进程仍在运行。";
      }
    }

    let pollSeq = 0;

    function stopPairPoll() {
      pollSeq += 1;
      if (pollTimer) {
        clearTimeout(pollTimer);
        pollTimer = null;
      }
    }

    async function startPair() {
      stopPairPoll();
      const mySeq = pollSeq;
      const pairBtn = document.getElementById("pairBtn");
      if (pairBtn) pairBtn.disabled = true;
      document.getElementById("pairStatus").textContent = "正在请求二维码...";
      let res, data;
      try {
        res = await fetch("/api/pair/start", { method: "POST", headers: hdrs });
        data = await res.json();
      } catch (err) {
        document.getElementById("pairStatus").textContent = "请求二维码失败，请重试";
        return;
      } finally {
        if (pairBtn) pairBtn.disabled = false;
      }
      if (mySeq !== pollSeq) return;
      if (!res.ok) {
        document.getElementById("pairStatus").textContent = data.error || "生成失败";
        return;
      }
      const qrBox = document.getElementById("qrBox");
      qrBox.textContent = "";
      if (data.svg) {
        const img = document.createElement("img");
        img.alt = "企业微信绑定二维码";
        img.src = "data:image/svg+xml;charset=utf-8," + encodeURIComponent(data.svg);
        qrBox.appendChild(img);
      } else if (data.auth_url && (data.auth_url.startsWith("https://") || data.auth_url.startsWith("http://"))) {
        const link = document.createElement("a");
        link.href = data.auth_url;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        link.textContent = "打开授权链接";
        qrBox.appendChild(link);
      }
      document.getElementById("pairStatus").textContent = "请用企业微信扫码确认...";
      let attempts = 0;
      let errStreak = 0;
      const tick = async () => {
        if (mySeq !== pollSeq) return;
        attempts += 1;
        if (attempts > 60) {
          stopPairPoll();
          document.getElementById("pairStatus").textContent = "轮询超时，请重新生成二维码";
          return;
        }
        try {
          const sr = await fetch(`/api/pair/status?scode=${encodeURIComponent(data.scode)}`, { headers: hdrs });
          const st = await sr.json().catch(() => ({}));
          if (mySeq !== pollSeq) return;
          if (!sr.ok && st.status !== "error") {
            stopPairPoll();
            document.getElementById("pairStatus").textContent = st.error || st.reason || `查询状态失败 (HTTP ${sr.status})`;
            return;
          }
          errStreak = 0;
          if (st.status === "scanned") {
            document.getElementById("pairStatus").textContent = "已扫码，请在手机点击确认";
          } else if (st.status === "success") {
            stopPairPoll();
            pairedBotId = st.bot_id;
            document.getElementById("pairStatus").textContent = `绑定成功 (${st.bot_id})`;
            return;
          } else if (st.status === "expired" || st.status === "failed" || st.status === "error") {
            stopPairPoll();
            document.getElementById("pairStatus").textContent = st.status === "expired" ? "二维码已过期，请重试" : (st.reason || "绑定失败");
            return;
          }
        } catch (err) {
          if (mySeq !== pollSeq) return;
          errStreak += 1;
          if (errStreak >= 5) {
            stopPairPoll();
            document.getElementById("pairStatus").textContent = "查询状态异常，请重试或改用手动填写";
            return;
          }
          document.getElementById("pairStatus").textContent = `网络波动，正在重试（${errStreak}/5）...`;
        }
        if (mySeq === pollSeq) {
          pollTimer = setTimeout(tick, 3000);
        }
      };
      pollTimer = setTimeout(tick, 3000);
    }

    async function saveAndStart() {
      const saveBtn = document.getElementById("saveBtn");
      const payload = {
        orca_backend: document.getElementById("backend").value,
        orca_cli_bin: document.getElementById("cliBin").value.trim(),
        orca_terminal: selectedTerminal,
        orchestration_from: document.getElementById("orchestrationFrom").value.trim(),
        group_trigger: document.getElementById("groupTrigger").value,
        group_isolation: document.getElementById("groupIso").value,
        bot_id: document.getElementById("manualBotId").value.trim(),
        bot_secret: document.getElementById("manualSecret").value.trim(),
      };
      if (!pairedBotId && (!payload.bot_id || !payload.bot_secret)) {
        document.getElementById("saveMsg").textContent = "请先完成扫码绑定，或展开手动填写 Bot ID / Secret。";
        return;
      }
      stopPairPoll();
      if (saveBtn) saveBtn.disabled = true;
      document.getElementById("saveMsg").textContent = "正在保存配置并启动桥接服务...";
      try {
        const res = await fetch("/api/save", { method: "POST", headers: hdrs, body: JSON.stringify(payload) });
        const data = await res.json();
        if (!res.ok) {
          document.getElementById("saveMsg").textContent = data.error || "保存失败";
          return;
        }
        document.getElementById("saveMsg").textContent = `已保存至 ${data.path}，正在启动桥接服务，本页面可关闭。`;
      } catch (err) {
        document.getElementById("saveMsg").textContent = "请求保存失败，请确认本地向导服务仍在运行。";
      } finally {
        if (saveBtn) saveBtn.disabled = false;
      }
    }

    detectOrca();
  </script>
</body>
</html>
"#;
