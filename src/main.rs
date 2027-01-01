use anyhow::{bail, Result};
use reqwest::Client;
use std::collections::HashMap;
use std::env;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, Mutex, RwLock};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;
use wecom_orca_bridge::admin::{
    run_admin_server_with_control, AdminAccountEntry, ReloadOutcome, ReloadRequest,
};
use wecom_orca_bridge::config::{
    is_valid_account_id, AppConfig, LogFormat, LoggingConfig, OrcaBackend, ResolvedAccount,
    DEFAULT_LOG_KEEP_FILES, DEFAULT_LOG_MAX_BYTES,
};
use wecom_orca_bridge::logging::{JsonLogLayer, RotatingFileWriter};
use wecom_orca_bridge::crypto::WxBizMsgCrypt;
use wecom_orca_bridge::detect::detect_orca;
use wecom_orca_bridge::media::MediaManager;
use wecom_orca_bridge::orca::OrcaClient;
use wecom_orca_bridge::router::{AccountContext, BridgeRouter, RuntimePrefs};
use wecom_orca_bridge::session::SessionStore;
use wecom_orca_bridge::setup::{
    has_desktop_display, needs_initial_setup, persist_account_ws_creds, persist_add_account,
    persist_default_ws_creds,
    set_private_permissions,
};
#[cfg(feature = "gui")]
use wecom_orca_bridge::setup_gui::run_gui_setup;
use wecom_orca_bridge::setup_web::run_web_setup;
use wecom_orca_bridge::types::{IncomingMessage, TemplateCardEvent};
use wecom_orca_bridge::wecom::api::WeComAppClient;
use wecom_orca_bridge::wecom::callback::{build_callback_route, CallbackState};
use wecom_orca_bridge::wecom::pair::{
    render_terminal_qr, PairStatus, WeComQrPairClient,
    DEFAULT_PAIR_BASE_URL, DEFAULT_PAIR_SOURCE,
};
use wecom_orca_bridge::wecom::token::AccessTokenCache;
use wecom_orca_bridge::wecom::ws_bot::{run_ws_bot, WsBotSender};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetupUiMode {
    Auto,
    Web,
    Gui,
}

#[derive(Debug, PartialEq, Eq)]
struct BridgeCliArgs {
    cfg_path: String,
    log_file: Option<String>,
    log_format: Option<LogFormat>,
}

fn resolve_log_format(
    cli_format: Option<LogFormat>,
    logging_cfg: Option<&LoggingConfig>,
) -> LogFormat {
    if let Some(fmt) = cli_format {
        return fmt;
    }
    if let Ok(raw) = env::var("WECOM_LOG_FORMAT") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if let Some(fmt) = LogFormat::parse(trimmed) {
                return fmt;
            }
            eprintln!(
                "[warn] 无效的 WECOM_LOG_FORMAT={trimmed}（仅支持 text | compact | json），回退到配置或 text"
            );
        }
    }
    logging_cfg.map(|c| c.format).unwrap_or(LogFormat::Text)
}

fn init_logging(
    cli_log_file: Option<&str>,
    cli_log_format: Option<LogFormat>,
    logging_cfg: Option<&LoggingConfig>,
) {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let format = resolve_log_format(cli_log_format, logging_cfg);
    let target_file = cli_log_file
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            logging_cfg
                .and_then(|c| c.file.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    if let Some(path) = target_file {
        let max_bytes = logging_cfg
            .map(|c| c.max_bytes)
            .unwrap_or(DEFAULT_LOG_MAX_BYTES);
        let keep_files = logging_cfg
            .map(|c| c.keep_files)
            .unwrap_or(DEFAULT_LOG_KEEP_FILES);
        match RotatingFileWriter::new(path, max_bytes, keep_files) {
            Ok(writer) => {
                match format {
                    LogFormat::Json => {
                        let _ = tracing_subscriber::registry()
                            .with(env_filter)
                            .with(JsonLogLayer::new(writer))
                            .try_init();
                    }
                    LogFormat::Compact => {
                        let _ = tracing_subscriber::fmt()
                            .compact()
                            .with_env_filter(env_filter)
                            .with_ansi(false)
                            .with_writer(writer)
                            .try_init();
                    }
                    LogFormat::Text => {
                        let _ = tracing_subscriber::fmt()
                            .with_env_filter(env_filter)
                            .with_ansi(false)
                            .with_writer(writer)
                            .try_init();
                    }
                }
                return;
            }
            Err(e) => {
                eprintln!("[warn] 无法打开轮转日志文件 {path}: {e}，回退到 stdout");
            }
        }
    }
    let stdout_ansi = std::io::stdout().is_terminal();
    match format {
        LogFormat::Json => {
            let _ = tracing_subscriber::registry()
                .with(env_filter)
                .with(JsonLogLayer::new(std::io::stdout))
                .try_init();
        }
        LogFormat::Compact => {
            let _ = tracing_subscriber::fmt()
                .compact()
                .with_env_filter(env_filter)
                .with_ansi(stdout_ansi)
                .try_init();
        }
        LogFormat::Text => {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(env_filter)
                .with_ansi(stdout_ansi)
                .try_init();
        }
    }
}

fn parse_bridge_cli_args(args: &[String]) -> Result<BridgeCliArgs> {
    let mut cfg_path: Option<String> = None;
    let mut log_file: Option<String> = None;
    let mut log_format: Option<LogFormat> = None;
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-c" | "--config" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--config 缺少路径参数");
                };
                cfg_path = Some(v.clone());
                i += 2;
            }
            s if s.starts_with("--config=") => {
                let v = &s["--config=".len()..];
                if v.is_empty() {
                    bail!("--config 缺少路径参数");
                }
                cfg_path = Some(v.to_string());
                i += 1;
            }
            "--log-file" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--log-file 缺少路径参数");
                };
                log_file = Some(v.clone());
                i += 2;
            }
            s if s.starts_with("--log-file=") => {
                let v = &s["--log-file=".len()..];
                if v.is_empty() {
                    bail!("--log-file 缺少路径参数");
                }
                log_file = Some(v.to_string());
                i += 1;
            }
            "--log-format" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--log-format 缺少参数（支持 text | compact | json）");
                };
                let Some(fmt) = LogFormat::parse(v) else {
                    bail!("无效的 --log-format: {v}（仅支持 text | compact | json）");
                };
                log_format = Some(fmt);
                i += 2;
            }
            s if s.starts_with("--log-format=") => {
                let v = &s["--log-format=".len()..];
                let Some(fmt) = LogFormat::parse(v) else {
                    bail!("无效的 --log-format: {v}（仅支持 text | compact | json）");
                };
                log_format = Some(fmt);
                i += 1;
            }
            other if other.starts_with('-') => {
                bail!("未知参数: {other}（使用 --help 查看用法）");
            }
            path => {
                if cfg_path.is_some() {
                    bail!("未知参数: {path}（使用 --help 查看用法）");
                }
                cfg_path = Some(path.to_string());
                i += 1;
            }
        }
    }
    Ok(BridgeCliArgs {
        cfg_path: cfg_path.unwrap_or_else(|| "config.toml".to_string()),
        log_file,
        log_format,
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    // Inspect a packaged binary without logging, reading config, opening SQLite,
    // starting the setup wizard, or connecting to any external service.
    if matches!(args.first().map(|s| s.as_str()), Some("-V" | "--version")) {
        match args.as_slice() {
            [_] => println!("{} {} ({})", env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"), env!("BUILD_GIT_SHA")),
            [_, flag] if flag == "--json" => println!("{}", serde_json::json!({
                "name": env!("CARGO_PKG_NAME"),
                "version": env!("CARGO_PKG_VERSION"),
                "git_sha": env!("BUILD_GIT_SHA"),
                "provenance": wecom_orca_bridge::provenance::build_provenance(),
            })),
            _ => bail!("用法：wecom-orca-bridge --version [--json]"),
        }
        return Ok(());
    }
    if matches!(args.first().map(|s| s.as_str()), Some("-h" | "--help" | "help")) {
        print_usage();
        return Ok(());
    }
    if args.first().map(|s| s.as_str()) == Some("setup") {
        init_logging(None, None, None);
        let Some(cfg_path) = run_setup_cli(&args[1..]).await? else {
            return Ok(());
        };
        return run_bridge(&cfg_path).await;
    }
    if args.first().map(|s| s.as_str()) == Some("pair") {
        init_logging(None, None, None);
        return run_pair_cli(&args[1..]).await;
    }
    if args.first().map(|s| s.as_str()) == Some("bind-orca") {
        init_logging(None, None, None);
        return run_bind_orca_cli(&args[1..]).await;
    }

    let cli = parse_bridge_cli_args(&args)?;
    let cfg_path = cli.cfg_path;
    let logging_cfg = AppConfig::load(&cfg_path).ok().map(|c| c.logging);
    init_logging(cli.log_file.as_deref(), cli.log_format, logging_cfg.as_ref());
    if needs_initial_setup(Path::new(&cfg_path)) {
        tracing::info!(
            config = %cfg_path,
            "未检测到有效企业微信配置，自动启动首次配置向导"
        );
        let completed = run_setup_wizard(&cfg_path, SetupUiMode::Auto, true).await?;
        if !completed {
            tracing::info!("已取消首次配置向导，安全退出。");
            return Ok(());
        }
    }

    run_bridge(&cfg_path).await
}

/// 单个 ws_bot 长连接任务的运行期句柄（用于热加载时按账号启停）
struct WsAccountHandle {
    shutdown_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

/// 构造单个账号的运行期上下文（AccountContext + AdminAccountEntry），
/// 并返回需要启动的 ws 长连接信息（若有）。供启动与热加载共用，避免两处重复。
async fn build_account(
    acct: &ResolvedAccount,
    cfg: &AppConfig,
    cfg_path: &Path,
    http: &Client,
) -> Result<(
    AccountContext,
    AdminAccountEntry,
    Option<(String, String, wecom_orca_bridge::config::WeComWsConfig, WsBotSender)>,
)> {
    let mut orca_cfg = cfg.orca_for_account(&acct.id);
    orca_cfg.backend = acct.backend;
    orca_cfg.default_terminal = acct.default_terminal.clone();
    orca_cfg.orchestration_from = acct.orchestration_from.clone();

    let mut orca = OrcaClient::new(orca_cfg)?.with_config_path(cfg_path.to_path_buf());
    if !acct.is_legacy {
        orca = orca.with_account_id(acct.id.clone());
    }

    let target_trimmed = acct.default_terminal.trim();
    if acct.backend == OrcaBackend::CliOrchestration
        || target_trimmed.starts_with("bot:")
        || target_trimmed.starts_with("chat:")
    {
        let _ = orca.ensure_mailbox_pinned().await;
    }

    let ws_sender = acct
        .ws
        .as_ref()
        .map(|ws_cfg| WsBotSender::new(ws_cfg.streaming_reply));
    let acct_token_cache = acct.callback.as_ref().map(|cb| {
        AccessTokenCache::new(
            http.clone(),
            cb.api_base_url.clone(),
            cb.corp_id.clone(),
            cb.corp_secret.clone(),
        )
    });
    let acct_media_base = acct
        .callback
        .as_ref()
        .map(|cb| cb.api_base_url.clone())
        .unwrap_or_else(|| cfg.wecom_callback.api_base_url.clone());
    let acct_media = MediaManager::new(
        http.clone(),
        cfg.media.clone(),
        acct_media_base,
        acct_token_cache.clone(),
    )?;
    let app_client = acct.callback.as_ref().zip(acct_token_cache).map(|(cb, tc)| {
        WeComAppClient::new(http.clone(), cb.api_base_url.clone(), cb.agent_id, tc)
    });

    let prefs = Arc::new(RwLock::new(RuntimePrefs {
        bot_name: acct.bot_name.clone(),
        group_trigger: acct.group_trigger,
        group_isolation: acct.group_isolation,
        backend: acct.backend,
        default_terminal: acct.default_terminal.clone(),
        allowed_users: acct.allowed_users.clone(),
        allowed_chats: acct.allowed_chats.clone(),
        deny_users: acct.deny_users.clone(),
        deny_chats: acct.deny_chats.clone(),
    }));

    let session_key_id = acct.session_key_account_id().to_string();
    let ctx = AccountContext {
        prefs,
        media: acct_media,
        orca: orca.clone(),
        ws_sender: ws_sender.clone(),
        app_client,
        session_key_id: session_key_id.clone(),
    };

    let admin_entry = AdminAccountEntry {
        id: acct.id.clone(),
        is_legacy: acct.is_legacy,
        cfg: acct.clone(),
        orca,
        ws_sender: ws_sender.clone(),
        pending_ws_bot_id: Arc::new(RwLock::new(None)),
    };

    let ws_launch = if let (Some(ws_cfg), Some(sender)) = (acct.ws.clone(), ws_sender) {
        Some((acct.id.clone(), session_key_id, ws_cfg, sender))
    } else {
        None
    };

    Ok((ctx, admin_entry, ws_launch))
}

async fn run_bridge(cfg_path: &str) -> Result<()> {
    let cfg = Arc::new(AppConfig::load(cfg_path)?);
    let resolved_accounts = cfg.resolved_accounts();
    if resolved_accounts.is_empty() {
        if !cfg.admin.enabled {
            bail!("未找到任何已启用的企微账号配置（请检查 config.toml 或 [[wecom_accounts]]）");
        }
        tracing::warn!("当前没有任何已启用的企微账号，仅启动本机管理 API，可在面板中重新启用账号");
    }

    let isolation_warnings = cfg.isolation_warnings();
    for w in &isolation_warnings {
        tracing::warn!(warning = %w, "多账号隔离配置风险提示");
    }

    tracing::info!(
        mode = ?cfg.mode,
        multi_account = cfg.is_multi_account(),
        account_count = resolved_accounts.len(),
        "wecom-orca-bridge 正在启动"
    );

    let store = SessionStore::open(&cfg.sqlite.path)?.with_archive_limit(cfg.dispatch.archive_limit_mib);
    // Only one live dispatcher may own the durable inbox for this database.
    let mut lock_path = std::fs::canonicalize(&cfg.sqlite.path)?.into_os_string();
    lock_path.push(".dispatcher.lock");
    let _dispatcher_lock = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(lock_path)?;
    _dispatcher_lock.try_lock().map_err(|e| anyhow::anyhow!("无法独占任务队列，请检查是否重复启动: {e}"))?;
    let interrupted = store.reconcile_interrupted_tasks().await?;
    if interrupted > 0 {
        tracing::warn!(interrupted, "上次运行有未完成任务，使用 /tasks 查看，未自动重投");
    }
    let http = Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?;

    let first_cb = resolved_accounts.iter().find_map(|a| a.callback.as_ref());
    let media_base_url = first_cb
        .map(|cb| cb.api_base_url.clone())
        .unwrap_or_else(|| cfg.wecom_callback.api_base_url.clone());
    let media_token_cache = first_cb.map(|cb| {
        AccessTokenCache::new(
            http.clone(),
            cb.api_base_url.clone(),
            cb.corp_id.clone(),
            cb.corp_secret.clone(),
        )
    });
    let media = MediaManager::new(
        http.clone(),
        cfg.media.clone(),
        media_base_url,
        media_token_cache,
    )?;

    let mut router_accounts = HashMap::new();
    // 保持 config.toml 中的账号顺序：面板「不传 account 时取第一个」与默认账号都依赖它
    let mut admin_accounts: Vec<AdminAccountEntry> = Vec::with_capacity(resolved_accounts.len());
    let mut ws_launch_list = Vec::new();
    let mut cb_launch_list = Vec::new();
    let default_account_id = resolved_accounts
        .first()
        .map(|a| a.id.clone())
        .unwrap_or_default();

    for acct in &resolved_accounts {
        let (ctx, admin_entry, ws_launch) =
            build_account(acct, &cfg, Path::new(cfg_path), &http).await?;
        router_accounts.insert(acct.id.clone(), ctx);
        admin_accounts.push(admin_entry);
        if let Some((acct_id, session_key_id, ws_cfg, sender)) = ws_launch {
            ws_launch_list.push((acct_id, session_key_id, ws_cfg, sender));
        }
        if let Some(cb_cfg) = acct.callback.clone() {
            cb_launch_list.push((
                acct.id.clone(),
                acct.session_key_account_id().to_string(),
                cb_cfg,
            ));
        }
    }

    let router = BridgeRouter::new_multi(
        cfg.clone(),
        store.clone(),
        router_accounts,
        default_account_id,
    );

    // 启动后按 Orca Bot 稳定 UUID 对账一次：回填缺失的 default_bot_id，Bot 已改名则自动同步目标名。
    // 只更新内存中的默认目标，不触发账号热加载或 WS 重连。
    {
        let sync_cfg_path = std::path::PathBuf::from(&cfg_path);
        wecom_orca_bridge::bot_sync::set_config_path(sync_cfg_path.clone());
        let sync_store = store.clone();
        let sync_router = router.clone();
        let sync_cli = cfg.orca.cli_bin.clone();
        tokio::spawn(async move {
            if let Some(report) = wecom_orca_bridge::bot_sync::reconcile_bot_names(
                &sync_cfg_path,
                &sync_cli,
                &sync_store,
                Some(&sync_router),
                true,
            )
            .await
            {
                tracing::info!(
                    renamed = report.renamed.len(),
                    backfilled = report.backfilled,
                    routes_renamed = report.routes_renamed,
                    "启动时 Orca Bot UUID 对账完成"
                );
            }
        });
    }

    // 1. 有界入站消息队列 + 并发工作池
    let (tx, rx) = mpsc::channel::<IncomingMessage>(cfg.queue_capacity);
    let shared_rx = Arc::new(Mutex::new(rx));
    let mut workers = Vec::with_capacity(cfg.worker_concurrency);
    // 优雅退出时通知 worker 排空已入队消息后退出（WS 长连接此时仍持有 tx，不能依赖通道关闭）
    let (drain_tx, drain_rx) = watch::channel(false);
    for worker_id in 0..cfg.worker_concurrency {
        let rx_clone = shared_rx.clone();
        let router_clone = router.clone();
        let mut drain_rx = drain_rx.clone();
        workers.push(tokio::spawn(async move {
            loop {
                let maybe_msg = {
                    let mut guard = rx_clone.lock().await;
                    if *drain_rx.borrow() {
                        match guard.try_recv() {
                            Ok(msg) => Some(msg),
                            Err(_) => break,
                        }
                    } else {
                        tokio::select! {
                            biased;
                            m = guard.recv() => m,
                            _ = drain_rx.changed() => continue,
                        }
                    }
                };
                let Some(msg) = maybe_msg else {
                    break;
                };
                if let Err(e) = router_clone.handle_message(msg).await {
                    tracing::error!(worker_id, error = %e, "消息处理失败");
                }
            }
        }));
    }

    // 2. 定期清理过期本地附件
    let cleanup_media = media.clone();
    let cleanup_store = store.clone();
    let retention_hours = cfg.sqlite.dedup_ttl_hours;
    let cleanup_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(6 * 3600));
        loop {
            ticker.tick().await;
            if let Err(e) = cleanup_store.cleanup_tasks(retention_hours).await {
                tracing::warn!(error=%e,"清理过期任务失败");
            }
            match cleanup_media.cleanup_expired() {
                Ok(n) if n > 0 => tracing::info!(removed = n, "已清理过期附件"),
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "清理过期附件失败"),
            }
        }
    });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // 常驻监听 Orca 收件箱，将首轮结束后到达的后续回信主动推送回企微。
    let followup_task = {
        let router = router.clone();
        let shutdown = drain_rx.clone();
        tokio::spawn(async move {
            router.run_followup_inbox_listener(shutdown).await;
        })
    };

    // 2.5 模板卡片按钮事件（template_card_event）高优先级独立派发通道：
    // 不经由普通消息工作池，确保会话忙或队列紧张时点击「停止」也能在 5 秒回调窗口内立即响应。
    let (card_tx, mut card_rx) = mpsc::channel::<TemplateCardEvent>(128);
    let card_router = router.clone();
    let card_dispatcher = tokio::spawn(async move {
        while let Some(ev) = card_rx.recv().await {
            let r = card_router.clone();
            tokio::spawn(async move {
                r.handle_template_card_event(ev).await;
            });
        }
    });

    // 3. 模式 1：按账号独立启动企业微信智能机器人 WebSocket 长连接（每账号独立 shutdown，支持热加载启停）
    let mut ws_handles: HashMap<String, WsAccountHandle> = HashMap::new();
    for (acct_id, session_key_id, ws_cfg, sender) in ws_launch_list {
        let handle = spawn_ws_bot(
            acct_id.clone(),
            session_key_id,
            ws_cfg,
            sender,
            store.clone(),
            tx.clone(),
            Some(card_tx.clone()),
            cfg.sqlite.dedup_ttl_hours,
        );
        ws_handles.insert(acct_id, handle);
    }

    // 3.5 常驻本机管理 API（仅限 127.0.0.1 回环，供 Orca 插件面板读取状态、扫码绑定与多账号热更新）
    let (reload_tx, reload_rx) = mpsc::channel::<ReloadRequest>(16);
    let reload_pending = Arc::new(AtomicBool::new(false));
    let admin_accounts_shared: Arc<RwLock<Vec<AdminAccountEntry>>> =
        Arc::new(RwLock::new(admin_accounts));
    let (admin_shutdown_req_tx, mut admin_shutdown_req_rx) = watch::channel(false);
    let admin_task = if cfg.admin.enabled {
        let admin_cfg = cfg.clone();
        let admin_cfg_path = PathBuf::from(cfg_path);
        let admin_router = router.clone();
        let admin_shutdown = shutdown_rx.clone();
        let admin_reload_tx = reload_tx.clone();
        let admin_reload_pending = reload_pending.clone();
        let admin_accounts = admin_accounts_shared.clone();
        let admin_shutdown_req = admin_shutdown_req_tx.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = run_admin_server_with_control(
                admin_cfg,
                admin_cfg_path,
                admin_router,
                admin_accounts,
                admin_reload_tx,
                admin_reload_pending,
                admin_shutdown,
                Some(admin_shutdown_req),
            )
            .await
            {
                tracing::error!(error = %e, "本机管理 API 退出");
            }
        }))
    } else {
        None
    };

    // 4. 模式 2：按 listen_addr 分组并合并各账号的回调路径（同一端口可承载多个独立 callback_path）
    let mut cb_groups: HashMap<
        String,
        Vec<(String, String, wecom_orca_bridge::config::WeComCallbackConfig)>,
    > = HashMap::new();
    for (acct_id, session_key_id, cb_cfg) in cb_launch_list {
        cb_groups
            .entry(cb_cfg.listen_addr.trim().to_string())
            .or_default()
            .push((acct_id, session_key_id, cb_cfg));
    }
    let mut cb_enabled_flags: HashMap<String, Arc<AtomicBool>> = HashMap::new();
    let mut http_tasks = Vec::with_capacity(cb_groups.len());
    for (listen_addr, entries) in cb_groups {
        let mut app = axum::Router::new().route(
            "/healthz",
            axum::routing::get(|| async { (axum::http::StatusCode::OK, "ok") }),
        );
        for (acct_id, session_key_id, cb_cfg) in entries {
            let crypt = Arc::new(WxBizMsgCrypt::new(
                cb_cfg.token.clone(),
                &cb_cfg.encoding_aes_key,
                cb_cfg.corp_id.clone(),
            )?);
            let enabled_flag = Arc::new(AtomicBool::new(true));
            cb_enabled_flags.insert(acct_id.clone(), enabled_flag.clone());
            let state = CallbackState {
                account_id: acct_id.clone(),
                session_key_id,
                crypt,
                tx: tx.clone(),
                store: store.clone(),
                dedup_ttl_hours: cfg.sqlite.dedup_ttl_hours,
                enabled: enabled_flag,
            };
            tracing::info!(
                account_id = %acct_id,
                addr = %listen_addr,
                path = %cb_cfg.callback_path,
                "已挂载企微自建应用回调路由"
            );
            app = app.merge(build_callback_route(&cb_cfg.callback_path, state));
        }
        let listener = tokio::net::TcpListener::bind(&listen_addr).await?;
        tracing::info!(addr = %listen_addr, "企微自建应用回调服务已监听");
        let mut http_shutdown = shutdown_rx.clone();
        http_tasks.push(tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                let _ = http_shutdown.changed().await;
            });
            if let Err(e) = server.await {
                tracing::error!(error = %e, "回调服务异常退出");
            }
        }));
    }

    // 5. 主循环：监听退出信号与热加载请求，账号级变更无需重启进程
    let mut reload_rx = reload_rx;
    let reconcile_router = router.clone();
    let reconcile_admin_accounts = admin_accounts_shared.clone();
    let reconcile_http = http.clone();
    let reconcile_cfg_path = PathBuf::from(cfg_path);
    let reconcile_store = store.clone();
    let reconcile_tx = tx.clone();
    let reconcile_card_tx = card_tx.clone();
    let reconcile_ws_handles = Arc::new(Mutex::new(ws_handles));

    let shutdown_signal = wait_for_shutdown_signal();
    let admin_shutdown_signal = wait_for_admin_shutdown(&mut admin_shutdown_req_rx);
    tokio::pin!(shutdown_signal);
    tokio::pin!(admin_shutdown_signal);
    loop {
        tokio::select! {
            _ = &mut shutdown_signal => {
                break;
            }
            _ = &mut admin_shutdown_signal => {
                break;
            }
            req = reload_rx.recv() => {
                let Some(req) = req else {
                    tracing::warn!("热加载通道已关闭，停止监听热加载请求");
                    break;
                };
                tracing::info!("收到热加载请求，重读 config.toml 并同步账号变更...");
                let outcome = reconcile_accounts(
                    &reconcile_cfg_path,
                    &reconcile_router,
                    &reconcile_admin_accounts,
                    &reconcile_http,
                    &reconcile_store,
                    &reconcile_tx,
                    &reconcile_card_tx,
                    &reconcile_ws_handles,
                    &cb_enabled_flags,
                ).await;
                if let Some(ref e) = outcome.error {
                    tracing::error!(error = %e, "账号热加载未生效，运行状态保持不变");
                } else {
                    tracing::info!(
                        added = outcome.added.len(),
                        removed = outcome.removed.len(),
                        changed = outcome.changed.len(),
                        skipped = outcome.skipped.len(),
                        unchanged = outcome.unchanged,
                        "账号热加载完成"
                    );
                }
                for item in &outcome.restart_required {
                    tracing::warn!(item = %item, "该变更需要重启进程才能完全生效");
                }
                if let Some(reply) = req {
                    let _ = reply.send(outcome);
                }
                while reload_pending.swap(false, Ordering::AcqRel) {
                    tracing::info!("检测到热加载期间有新配置变更，补执行一次热加载...");
                    let follow_outcome = reconcile_accounts(
                        &reconcile_cfg_path,
                        &reconcile_router,
                        &reconcile_admin_accounts,
                        &reconcile_http,
                        &reconcile_store,
                        &reconcile_tx,
                        &reconcile_card_tx,
                        &reconcile_ws_handles,
                        &cb_enabled_flags,
                    )
                    .await;
                    if let Some(ref e) = follow_outcome.error {
                        tracing::error!(error = %e, "补执行账号热加载未生效，运行状态保持不变");
                    } else {
                        tracing::info!(
                            added = follow_outcome.added.len(),
                            removed = follow_outcome.removed.len(),
                            changed = follow_outcome.changed.len(),
                            skipped = follow_outcome.skipped.len(),
                            unchanged = follow_outcome.unchanged,
                            "补执行账号热加载完成"
                        );
                    }
                    for item in &follow_outcome.restart_required {
                        tracing::warn!(item = %item, "该变更需要重启进程才能完全生效");
                    }
                }
            }
        }
    }

    tracing::info!("收到退出信号，开始优雅关闭...");
    // 1. 先停接入：WS 长连接与回调不再入队新消息，但 WS 保持在线以便在途回复继续回传
    wecom_orca_bridge::router::close_intake().await;
    drop(tx);
    // 热加载循环持有的 sender 克隆必须释放
    drop(reconcile_tx);
    drop(reconcile_card_tx);
    drop(card_tx);
    cleanup_task.abort();

    // 2. 停止后续回信监听（此时 WS 仍在线，可完成正在进行的投递），再等 worker 排空已入队消息
    let _ = drain_tx.send(true);
    let mut followup_task = followup_task;
    if tokio::time::timeout(Duration::from_secs(12), &mut followup_task)
        .await
        .is_err()
    {
        followup_task.abort();
        let _ = followup_task.await;
        tracing::warn!("停止 Orca 后续回信监听超时（12s），已强制中止该任务");
    }
    for w in workers {
        let _ = w.await;
    }

    // 3. 等待在途后台异步回复收尾（最多 15s；没有在途任务时立即返回）
    let in_flight = router.in_flight_count();
    if in_flight > 0 {
        tracing::info!(in_flight, "等待在途异步回复收尾（最多 15s）...");
    }
    if !router.wait_in_flight(Duration::from_secs(15)).await {
        tracing::warn!(
            remaining = router.in_flight_count(),
            "等待在途异步回复超时（15s），继续退出；下次启动将核对回信，未确认执行状态的任务不会重投"
        );
    }

    // 4. 再停 WS 长连接、管理 API（清理 admin.json）与 HTTP 回调服务
    let _ = shutdown_tx.send(true);
    let mut ws_tasks = Vec::new();
    {
        let mut handles = reconcile_ws_handles.lock().await;
        for (_, h) in handles.drain() {
            let _ = h.shutdown_tx.send(true);
            ws_tasks.push(h.task);
        }
    }
    for mut t in ws_tasks {
        // 与 stop_ws_handle 一致：单个 WS 任务卡住时最多等 10s，然后强制中止，避免阻塞整个退出流程
        if tokio::time::timeout(Duration::from_secs(10), &mut t).await.is_err() {
            t.abort();
            tracing::warn!("停止企微长连接超时（10s），已强制中止该任务");
        }
    }
    card_dispatcher.abort();
    if let Some(t) = admin_task {
        let _ = t.await;
    }
    for t in http_tasks {
        let _ = t.await;
    }

    tracing::info!("wecom-orca-bridge 已安全退出");
    Ok(())
}

/// 校验账号唯一性：重复的账号 ID 或重复的 ws bot_id 会导致跨账号串线，必须在动运行状态之前拦下。
fn validate_accounts_unique(
    accounts: &[ResolvedAccount],
) -> std::result::Result<(), String> {
    let mut ids: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut bot_ids: HashMap<String, String> = HashMap::new();
    for a in accounts {
        if !ids.insert(a.id.clone()) {
            return Err(format!(
                "配置中存在重复的账号 ID `{}`，拒绝热加载以防跨账号串线",
                a.id
            ));
        }
        if let Some(ws) = a.ws.as_ref() {
            let bid = ws.bot_id.trim().to_string();
            if !bid.is_empty() {
                if let Some(other) = bot_ids.insert(bid.clone(), a.id.clone()) {
                    return Err(format!(
                        "bot_id `{bid}` 同时被账号 `{other}` 与 `{}` 使用，拒绝热加载以防跨账号串线",
                        a.id
                    ));
                }
            }
        }
    }
    Ok(())
}

/// 判断 ws 长连接相关配置是否变化（任意运行期字段变化都需要重建连接）
fn ws_runtime_changed(
    old: Option<&wecom_orca_bridge::config::WeComWsConfig>,
    new: Option<&wecom_orca_bridge::config::WeComWsConfig>,
) -> bool {
    match (old, new) {
        (None, None) => false,
        (Some(o), Some(n)) => {
            o.url != n.url
                || o.bot_id != n.bot_id
                || o.secret != n.secret
                || o.heartbeat_interval_secs != n.heartbeat_interval_secs
                || o.reconnect_min_backoff_secs != n.reconnect_min_backoff_secs
                || o.reconnect_max_backoff_secs != n.reconnect_max_backoff_secs
                || o.streaming_reply != n.streaming_reply
        }
        _ => true,
    }
}

/// 判断 callback 凭证是否变化（重建可让出站 token 缓存与 app_client 立即用上新凭证）
fn callback_creds_changed(
    old: Option<&wecom_orca_bridge::config::WeComCallbackConfig>,
    new: Option<&wecom_orca_bridge::config::WeComCallbackConfig>,
) -> bool {
    match (old, new) {
        (None, None) => false,
        (Some(o), Some(n)) => {
            o.corp_id != n.corp_id
                || o.agent_id != n.agent_id
                || o.corp_secret != n.corp_secret
                || o.token != n.token
                || o.encoding_aes_key != n.encoding_aes_key
                || o.api_base_url != n.api_base_url
        }
        _ => true,
    }
}

/// callback 的监听地址/路径变化无法热生效（axum 路由在进程启动时固定）
fn callback_route_changed(old: &ResolvedAccount, new: &ResolvedAccount) -> bool {
    match (old.callback.as_ref(), new.callback.as_ref()) {
        (None, None) => false,
        (Some(o), Some(n)) => o.listen_addr != n.listen_addr || o.callback_path != n.callback_path,
        _ => true,
    }
}

/// 判断某个账号的运行期配置是否发生变化（需要重建）。纯函数，便于单测。
fn account_runtime_changed(old: &ResolvedAccount, new: &ResolvedAccount) -> bool {
    if old.session_key_legacy != new.session_key_legacy
        || old.bot_name != new.bot_name
        || old.group_trigger != new.group_trigger
        || old.group_isolation != new.group_isolation
        || old.backend != new.backend
        || old.default_terminal != new.default_terminal
        || old.orchestration_from != new.orchestration_from
        || old.allowed_users != new.allowed_users
        || old.allowed_chats != new.allowed_chats
    {
        return true;
    }
    if ws_runtime_changed(old.ws.as_ref(), new.ws.as_ref()) {
        return true;
    }
    callback_creds_changed(old.callback.as_ref(), new.callback.as_ref())
}

/// 重读 config.toml，diff 出账号的增删改，动态启停 ws 长连接并同步 router 与 admin 的账号表。
///
/// 原子性：所有需要新建/重建的账号先构建成功，再停旧连接并替换；
/// 单个账号构建失败时保留它的旧运行状态并记入 `skipped`，不会把正在工作的账号拆掉。
/// 整体失败（配置解析失败、无账号、唯一性冲突）时不做任何改动。
async fn reconcile_accounts(
    cfg_path: &Path,
    router: &BridgeRouter,
    admin_accounts: &Arc<RwLock<Vec<AdminAccountEntry>>>,
    http: &Client,
    store: &SessionStore,
    tx: &mpsc::Sender<IncomingMessage>,
    card_tx: &mpsc::Sender<TemplateCardEvent>,
    ws_handles: &Arc<Mutex<HashMap<String, WsAccountHandle>>>,
    cb_enabled_flags: &HashMap<String, Arc<AtomicBool>>,
) -> ReloadOutcome {
    let mut outcome = ReloadOutcome::default();

    let new_cfg = match AppConfig::load(cfg_path) {
        Ok(c) => c,
        Err(e) => {
            outcome.error = Some(format!("读取 config.toml 失败：{e}"));
            return outcome;
        }
    };
    let new_accounts = new_cfg.resolved_accounts();
    if new_accounts.is_empty() && !new_cfg.admin.enabled {
        outcome.error = Some("配置中未找到任何已启用的企微账号，拒绝清空运行状态".to_string());
        return outcome;
    }
    // 管理 API 开启时允许所有账号都被停用：继续往下走，停掉全部账号的长连接并从运行表移除，
    // 管理 API 保持在线，面板仍能列出已停用账号并重新启用。
    if let Err(e) = validate_accounts_unique(&new_accounts) {
        outcome.error = Some(e);
        return outcome;
    }
    for w in new_cfg.isolation_warnings() {
        tracing::warn!(warning = %w, "热加载后账号隔离告警");
    }

    let old_entries: Vec<AdminAccountEntry> = admin_accounts.read().await.clone();
    let new_ids: std::collections::HashSet<String> =
        new_accounts.iter().map(|a| a.id.clone()).collect();
    // router 与 admin 表理论上同步，这里取并集兜底，避免任何一侧残留孤儿账号
    let mut existing_ids: std::collections::HashSet<String> =
        old_entries.iter().map(|a| a.id.clone()).collect();
    for id in router.account_ids().await {
        existing_ids.insert(id);
    }

    // 1. 先构建所有需要新建/重建的账号（此阶段不动任何运行状态）
    struct Prepared {
        id: String,
        ctx: AccountContext,
        admin_entry: AdminAccountEntry,
        ws_launch: Option<(
            String,
            String,
            wecom_orca_bridge::config::WeComWsConfig,
            WsBotSender,
        )>,
    }
    let mut prepared: Vec<Prepared> = Vec::new();
    let mut rebuild_ids: Vec<String> = Vec::new();

    for acct in &new_accounts {
        if let Some(flag) = cb_enabled_flags.get(&acct.id) {
            flag.store(acct.callback_active(), Ordering::Release);
        }
        let old = old_entries.iter().find(|a| a.id == acct.id);
        let is_existing = match old {
            Some(old_entry) => {
                if !account_runtime_changed(&old_entry.cfg, acct) {
                    let effective = new_cfg.orca_for_account(&acct.id);
                    old_entry.orca.update_runtime_prefs(wecom_orca_bridge::orca::OrcaRuntimePrefs::from(&effective));
                    outcome.unchanged += 1;
                    continue;
                }
                if callback_route_changed(&old_entry.cfg, acct) {
                    outcome
                        .restart_required
                        .push(format!("账号 `{}` 的 callback 监听地址/路径", acct.id));
                }
                true
            }
            None => {
                if acct.callback.is_some() {
                    outcome
                        .restart_required
                        .push(format!("新增 callback 账号 `{}`（入站路由需重启才会建立）", acct.id));
                }
                false
            }
        };
        match build_account(acct, &new_cfg, cfg_path, http).await {
            Ok((ctx, admin_entry, ws_launch)) => {
                if is_existing {
                    rebuild_ids.push(acct.id.clone());
                }
                prepared.push(Prepared {
                    id: acct.id.clone(),
                    ctx,
                    admin_entry,
                    ws_launch,
                });
            }
            Err(e) => {
                tracing::error!(
                    account_id = %acct.id,
                    error = %e,
                    "构建账号运行上下文失败，已保留该账号的旧运行状态"
                );
                outcome.skipped.push(acct.id.clone());
            }
        }
    }

    // 2. 停止并移除已不存在 / 已禁用的账号
    for id in existing_ids.difference(&new_ids) {
        if let Some(flag) = cb_enabled_flags.get(id) {
            flag.store(false, Ordering::Release);
        }
        stop_ws_handle(ws_handles, id).await;
        router.remove_account(id).await;
        outcome.removed.push(id.clone());
        if old_entries
            .iter()
            .any(|a| &a.id == id && a.cfg.callback.is_some())
        {
            outcome.restart_required.push(format!(
                "移除 callback 账号 `{id}`（已停收新消息，路由需重启清理）"
            ));
        }
        tracing::info!(account_id = %id, "已移除企微账号");
    }

    // 3. 停掉需要重建账号的旧长连接
    for id in &rebuild_ids {
        stop_ws_handle(ws_handles, id).await;
    }

    // 4. 启动新长连接并替换 router 上下文
    let mut new_admin_entries: Vec<AdminAccountEntry> = Vec::with_capacity(prepared.len());
    for p in prepared {
        if let Some((acct_id, session_key_id, ws_cfg, sender)) = p.ws_launch {
            let handle = spawn_ws_bot(
                acct_id.clone(),
                session_key_id,
                ws_cfg,
                sender,
                store.clone(),
                tx.clone(),
                Some(card_tx.clone()),
                new_cfg.sqlite.dedup_ttl_hours,
            );
            let mut guard = ws_handles.lock().await;
            guard.insert(acct_id, handle);
        }
        router.insert_account(p.id.clone(), p.ctx).await;
        if existing_ids.contains(&p.id) {
            outcome.changed.push(p.id.clone());
            tracing::info!(account_id = %p.id, "已重建企微账号（配置变更）");
        } else {
            outcome.added.push(p.id.clone());
            tracing::info!(account_id = %p.id, "已新增企微账号");
        }
        new_admin_entries.push(p.admin_entry);
    }

    // 5. 同步 admin 账号表：保留未变化账号的原句柄（不丢 pending 配对状态），并恢复 config 顺序
    {
        let mut guard = admin_accounts.write().await;
        guard.retain(|a| new_ids.contains(&a.id));
        for entry in new_admin_entries {
            if let Some(slot) = guard.iter_mut().find(|a| a.id == entry.id) {
                *slot = entry;
            } else {
                guard.push(entry);
            }
        }
        let order: HashMap<&str, usize> = new_accounts
            .iter()
            .enumerate()
            .map(|(i, a)| (a.id.as_str(), i))
            .collect();
        guard.sort_by_key(|a| order.get(a.id.as_str()).copied().unwrap_or(usize::MAX));
    }

    // 6. 同步默认账号指针：原默认账号被删除/禁用或构建失败时，回落到第一个实际可用账号
    if new_accounts.is_empty() {
        router.set_default_account_id(String::new()).await;
        return outcome;
    }
    let mut next_default = new_accounts[0].id.clone();
    for acct in &new_accounts {
        if router.account_context(&acct.id).await.is_some() {
            next_default = acct.id.clone();
            break;
        }
    }
    router.set_default_account_id(next_default).await;

    outcome
}

/// 停止并移除某个账号的 ws 长连接任务
async fn stop_ws_handle(ws_handles: &Arc<Mutex<HashMap<String, WsAccountHandle>>>, id: &str) {
    // 锁作用域必须收窄：if let 的临时守卫会跨 await 存活，会卡住整条热加载链路
    let handle = { ws_handles.lock().await.remove(id) };
    let Some(mut handle) = handle else {
        return;
    };
    let _ = handle.shutdown_tx.send(true);
    // connect_async 没有超时，握手卡住时不能无限等待；超时后强制中止
    match tokio::time::timeout(Duration::from_secs(10), &mut handle.task).await {
        Ok(_) => {}
        Err(_) => {
            handle.task.abort();
            tracing::warn!(account_id = %id, "停止企微长连接超时（10s），已强制中止该任务");
        }
    }
}

/// 启动单个账号的 ws 长连接任务，返回可独立停止的句柄
#[allow(clippy::too_many_arguments)]
fn spawn_ws_bot(
    acct_id: String,
    session_key_id: String,
    ws_cfg: wecom_orca_bridge::config::WeComWsConfig,
    sender: WsBotSender,
    store: SessionStore,
    incoming_tx: mpsc::Sender<IncomingMessage>,
    card_event_tx: Option<mpsc::Sender<TemplateCardEvent>>,
    dedup_ttl_hours: u64,
) -> WsAccountHandle {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        run_ws_bot(
            acct_id,
            session_key_id,
            ws_cfg,
            incoming_tx,
            card_event_tx,
            sender,
            store,
            dedup_ttl_hours,
            shutdown_rx,
        )
        .await;
    });
    WsAccountHandle { shutdown_tx, task }
}

async fn run_pair_cli(args: &[String]) -> Result<()> {
    let mut cfg_path = "config.toml".to_string();
    let mut source_override: Option<String> = None;
    let mut base_url_override: Option<String> = None;
    let mut account_id: Option<String> = None;
    let mut bot_name = String::new();
    let mut default_terminal = String::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" | "-c" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--config 缺少路径参数");
                };
                cfg_path = v.clone();
                i += 2;
            }
            "--account" | "-a" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--account 缺少账号 ID 参数");
                };
                account_id = Some(v.trim().to_string());
                i += 2;
            }
            "--bot-name" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--bot-name 缺少机器人名称参数");
                };
                bot_name = v.trim().to_string();
                i += 2;
            }
            "--terminal" | "-t" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--terminal 缺少目标句柄参数");
                };
                default_terminal = v.trim().to_string();
                i += 2;
            }
            "--source" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--source 缺少参数");
                };
                source_override = Some(v.clone());
                i += 2;
            }
            "--base-url" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--base-url 缺少参数");
                };
                base_url_override = Some(v.clone());
                i += 2;
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => bail!("未知参数: {other}（使用 --help 查看用法）"),
        }
    }

    if let Some(ref id) = account_id {
        if !is_valid_account_id(id) {
            bail!(
                "账号 ID `{id}` 非法：长度 1-32，仅支持字母、数字、下划线或短横线，且不能以 `-` 开头或使用保留名 default/dm/group"
            );
        }
    }

    // 轻量读取可选的 pair_* 配置（优先匹配 --account 对应 [[wecom_accounts]].ws，其次回退顶层 [wecom_ws]）
    let mut base_url = DEFAULT_PAIR_BASE_URL.to_string();
    let mut source = DEFAULT_PAIR_SOURCE.to_string();
    let mut poll_secs = 3u64;
    let mut timeout_secs = 180u64;
    let mut account_exists = false;

    if Path::new(&cfg_path).exists() {
        if let Ok(raw) = std::fs::read_to_string(&cfg_path) {
            if let Ok(val) = raw.parse::<toml::Value>() {
                let mut apply_ws = |ws: &toml::Value| {
                    if let Some(s) = ws.get("pair_base_url").and_then(|v| v.as_str()) {
                        base_url = s.to_string();
                    }
                    if let Some(s) = ws.get("pair_source").and_then(|v| v.as_str()) {
                        source = s.to_string();
                    }
                    if let Some(n) = ws.get("pair_poll_interval_secs").and_then(|v| v.as_integer()) {
                        if n > 0 {
                            poll_secs = n as u64;
                        }
                    }
                    if let Some(n) = ws.get("pair_timeout_secs").and_then(|v| v.as_integer()) {
                        if n > 0 {
                            timeout_secs = n as u64;
                        }
                    }
                };
                if let Some(ws) = val.get("wecom_ws") {
                    apply_ws(ws);
                }
                if let Some(ref target_id) = account_id {
                    if let Some(arr) = val.get("wecom_accounts").and_then(|v| v.as_array()) {
                        if let Some(acct_tbl) = arr.iter().find(|item| {
                            item.get("id").and_then(|v| v.as_str()).map(str::trim)
                                == Some(target_id.as_str())
                        }) {
                            account_exists = true;
                            if let Some(ws) = acct_tbl.get("ws") {
                                apply_ws(ws);
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(s) = source_override {
        source = s;
    }
    if let Some(u) = base_url_override {
        base_url = u;
    }

    let http = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let client = WeComQrPairClient::new(http, &base_url, &source);

    println!("正在向企业微信申请智能机器人扫码配对二维码...");
    let session = client.generate_qr().await?;
    let qr_text = render_terminal_qr(&session.auth_url)?;

    println!("\n{qr_text}\n");
    println!("请使用企业微信手机端扫描上方二维码，并确认创建与关联智能机器人。");
    println!("若终端字体导致二维码变形，可直接打开链接：{}\n", session.auth_url);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });

    let creds = client
        .poll_until_done(
            &session.scode,
            Duration::from_secs(poll_secs),
            Duration::from_secs(timeout_secs),
            shutdown_rx,
            |status| match status {
                PairStatus::Waiting => println!("等待扫码中..."),
                PairStatus::Scanned => println!("已扫码，请在企业微信手机端点击确认..."),
                PairStatus::Success(_) => println!("配对成功！正在保存凭证..."),
                PairStatus::Expired => println!("二维码已过期。"),
                PairStatus::Failed(reason) => println!("配对失败: {reason}"),
            },
        )
        .await?;

    if let Some(ref id) = account_id {
        let path = Path::new(&cfg_path);
        if account_exists {
            persist_account_ws_creds(path, Some(id), &creds)?;
            println!(
                "\n已更新账号 `{id}` 的 bot_id 与 secret 并写入 {}（保留原有注释，权限 0600）。",
                cfg_path
            );
        } else {
            let migrated = persist_add_account(path, id, &bot_name, &default_terminal, &creds)?;
            let note = migrated
                .as_deref()
                .map(|m| format!("（原单账号已迁移为 `{m}`）"))
                .unwrap_or_default();
            println!(
                "\n已新增企微账号 `{id}` 并写入 {}（权限 0600）{note}。",
                cfg_path
            );
            if let Some(m) = migrated.as_deref() {
                println!(
                    "注意：账号 `{m}` 已写入 session_key_legacy = true，继续沿用旧版 `wecom` key 前缀，\
                     现有会话历史与 `/use` 路由记忆保持有效；\
                     顶层 [wecom_ws] / [wecom_callback] 中已迁移的凭证键已移除并置 enabled=false；\
                     迁移前的配置已备份为同目录 config.toml.bak（0600）。"
                );
            }
        }
        println!("重启桥接服务即可生效：cargo run --release -- {cfg_path}");
    } else {
        let target = persist_default_ws_creds(Path::new(&cfg_path), &creds)?;
        if target == "default" {
            println!(
                "\n已将 bot_id 与 secret 写入 {} 的顶层 [wecom_ws]（旧版单账号配置，已保留原有注释，权限已设为 0600）。",
                cfg_path
            );
        } else {
            println!(
                "\n已将 bot_id 与 secret 写入 {} 的 [[wecom_accounts]] 账号 `{target}`（已保留原有注释，权限已设为 0600）。",
                cfg_path
            );
        }
        println!("现在可以直接启动桥接服务：cargo run --release -- {cfg_path}");
    }

    Ok(())
}

async fn run_setup_cli(args: &[String]) -> Result<Option<String>> {
    let mut cfg_path = "config.toml".to_string();
    let mut ui_mode = SetupUiMode::Auto;
    let mut auto_open = true;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" | "-c" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--config 缺少路径参数");
                };
                cfg_path = v.clone();
                i += 2;
            }
            "--ui" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--ui 缺少参数（支持 auto / web / gui）");
                };
                ui_mode = match v.as_str() {
                    "auto" => SetupUiMode::Auto,
                    "web" => SetupUiMode::Web,
                    "gui" => SetupUiMode::Gui,
                    other => bail!("不支持的 --ui 模式: {other}（可选 auto / web / gui）"),
                };
                i += 2;
            }
            "--no-open" => {
                auto_open = false;
                i += 1;
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(None);
            }
            other => bail!("未知参数: {other}（使用 --help 查看用法）"),
        }
    }

    let completed = run_setup_wizard(&cfg_path, ui_mode, auto_open).await?;
    if completed {
        Ok(Some(cfg_path))
    } else {
        println!("配置向导已关闭且未保存配置。");
        Ok(None)
    }
}

async fn run_setup_wizard(cfg_path: &str, mode: SetupUiMode, auto_open: bool) -> Result<bool> {
    let path = PathBuf::from(cfg_path);
    match mode {
        SetupUiMode::Web => {
            run_web_setup(path.clone(), auto_open).await?;
            Ok(!needs_initial_setup(&path))
        }
        SetupUiMode::Gui => {
            #[cfg(feature = "gui")]
            {
                let handle = tokio::runtime::Handle::current();
                tokio::task::block_in_place(|| run_gui_setup(path, handle)).map_err(Into::into)
            }
            #[cfg(not(feature = "gui"))]
            {
                let _ = auto_open;
                println!("当前二进制未启用 GPUI 特性（请使用 `cargo run --release --features gui -- setup --ui gui` 编译）。");
                println!("正在自动切换至内嵌本地 Web 配置向导...");
                run_web_setup(path.clone(), true).await?;
                Ok(!needs_initial_setup(&path))
            }
        }
        SetupUiMode::Auto => {
            #[cfg(feature = "gui")]
            if has_desktop_display() {
                let handle = tokio::runtime::Handle::current();
                return tokio::task::block_in_place(|| run_gui_setup(path, handle))
                    .map_err(Into::into);
            }
            let _ = has_desktop_display;
            run_web_setup(path.clone(), auto_open).await?;
            Ok(!needs_initial_setup(&path))
        }
    }
}

async fn run_bind_orca_cli(args: &[String]) -> Result<()> {
    let mut cfg_path = "config.toml".to_string();
    let mut cli_override: Option<String> = None;
    let mut terminal_handle: Option<String> = None;
    let mut from_handle: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--config" | "-c" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--config 缺少路径参数");
                };
                cfg_path = v.clone();
                i += 2;
            }
            "--cli" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--cli 缺少可执行文件路径参数");
                };
                cli_override = Some(v.clone());
                i += 2;
            }
            "--terminal" | "-t" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--terminal 缺少句柄参数");
                };
                terminal_handle = Some(v.clone());
                i += 2;
            }
            "--from" => {
                let Some(v) = args.get(i + 1) else {
                    bail!("--from 缺少编排邮箱终端句柄参数");
                };
                from_handle = Some(v.clone());
                i += 2;
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => bail!("未知参数: {other}（使用 --help 查看用法）"),
        }
    }

    println!("正在自动探测本机 Orca 桌面端与运行中工作区...");
    let report = detect_orca(cli_override.as_deref()).await;

    if !report.cli_found {
        bail!(
            "未在 PATH 或常见安装目录找到 Orca CLI。\n请在 Orca 桌面端确认 CLI 已安装，或使用 --cli /绝对路径/orca 指定。"
        );
    }

    let resolved_cli = report
        .cli_path
        .clone()
        .unwrap_or_else(|| "orca".to_string());
    println!("发现 Orca CLI：{resolved_cli}");
    if let Some(ref cp) = report.config_path {
        println!(
            "Orca config.json：{}（{}）",
            cp,
            if report.config_exists { "存在" } else { "未找到" }
        );
    }

    if report.daemon_running {
        println!("\n检测到 Orca 桌面端正在运行：");
        if report.terminals.is_empty() {
            if let Some(ref preview) = report.raw_preview {
                println!("{preview}\n");
            }
        } else {
            for t in &report.terminals {
                println!(
                    "  - {} ({}){}",
                    t.label,
                    t.handle,
                    t.status
                        .as_deref()
                        .map(|s| format!(" [{s}]"))
                        .unwrap_or_default()
                );
            }
            println!();
        }
        if !report.bots.is_empty() {
            println!("已创建的 Orca Bots（可使用 --terminal bot:<名称> 绑定）：");
            for b in &report.bots {
                println!(
                    "  - {} ({}){}",
                    b.label,
                    b.target,
                    b.status
                        .as_deref()
                        .map(|s| format!(" [{s}]"))
                        .unwrap_or_default()
                );
            }
            println!();
        }
    } else {
        for hint in &report.hints {
            println!("提示：{hint}");
        }
    }

    let is_orchestration_target = terminal_handle
        .as_deref()
        .map(|h| {
            let t = h.trim();
            t.starts_with("bot:") || t.starts_with("chat:")
        })
        .unwrap_or(false);
    let backend = if is_orchestration_target {
        "cli_orchestration"
    } else {
        "cli_terminal"
    };

    // 写入 [orca] backend 并可选写入 default_terminal
    let existing = if Path::new(&cfg_path).exists() {
        std::fs::read_to_string(&cfg_path)?
    } else {
        wecom_orca_bridge::setup::DEFAULT_STARTER_TOML.to_string()
    };
    let mut doc: toml_edit::DocumentMut = existing
        .parse()
        .map_err(|e| anyhow::anyhow!("解析 {cfg_path} 失败: {e}"))?;
    if doc.get("orca").is_none() {
        doc.insert("orca", toml_edit::Item::Table(toml_edit::Table::new()));
    }
    let table = doc["orca"]
        .as_table_mut()
        .ok_or_else(|| anyhow::anyhow!("[orca] 不是合法的 TOML 表"))?;
    table["backend"] = toml_edit::value(backend);
    table["cli_bin"] = toml_edit::value(resolved_cli.as_str());
    if let Some(ref handle) = terminal_handle {
        table["default_terminal"] = toml_edit::value(handle.as_str());
    }
    if let Some(ref from) = from_handle {
        table["orchestration_from"] = toml_edit::value(from.trim());
    }

    // 多账号结构下，账号级 backend / default_terminal / orchestration_from 优先于顶层 [orca]，
    // 因此绑定结果需要同步写入默认账号（`main`，否则第一个账号），否则绑定不会生效。
    // 旧版单账号配置（无 [[wecom_accounts]] 且已有顶层凭证）保持只写 [orca]。
    let bind_account = wecom_orca_bridge::setup::bind_default_account_orca(
        &mut doc,
        backend,
        terminal_handle.as_deref(),
        from_handle.as_deref(),
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;

    let cfg_p = Path::new(&cfg_path);
    let parent = cfg_p
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let fname = cfg_p
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("config.toml");
    let tmp = parent.join(format!(".{fname}.{}.tmp", uuid::Uuid::new_v4()));
    let rendered = doc.to_string();
    wecom_orca_bridge::setup::validate_toml_before_write(&rendered).map_err(|e| anyhow::anyhow!("{e}"))?;
    std::fs::write(&tmp, rendered)?;
    set_private_permissions(&tmp);
    std::fs::rename(&tmp, cfg_p)?;
    set_private_permissions(cfg_p);

    let from_note = from_handle
        .as_deref()
        .map(|f| format!(", orchestration_from = \"{f}\""))
        .unwrap_or_default();
    if let Some(ref acct) = bind_account {
        println!("已同步写入 [[wecom_accounts]] 账号 `{acct}` 的 backend / default_terminal。");
    }
    match terminal_handle {
        Some(h) => println!(
            "已将 {cfg_path} 绑定为 Orca 桌面端（backend = \"{backend}\", cli_bin = \"{resolved_cli}\", default_terminal = \"{h}\"{from_note}）。"
        ),
        None => println!(
            "已将 {cfg_path} 绑定为 Orca 桌面端（backend = \"{backend}\", cli_bin = \"{resolved_cli}\"{from_note}，未指定 handle 时默认发往当前激活终端）。"
        ),
    }
    println!("下一步直接启动：cargo run --release -- {cfg_path}");
    Ok(())
}

fn print_usage() {
    println!(
        "用法：
  wecom-orca-bridge [config.toml] [--config <path>] [--log-file <path>] [--log-format <text|compact|json>]
      启动企业微信 ↔ Orca 双模桥接服务（首次启动缺少配置时自动打开配置向导；--log-file 启用按大小自动轮转日志；--log-format 支持 text/compact/json，也可用 WECOM_LOG_FORMAT 设置）

  wecom-orca-bridge --version [--json]
      打印二进制版本及构建 Git SHA，不启动桥接服务或读取配置

  wecom-orca-bridge setup [选项]
      打开首次启动可视化配置向导（支持本地 Web 向导与可选 GPUI 原生窗口）
      选项：
        -c, --config <path>   指定写入的 config.toml 路径（默认 config.toml）
        --ui <mode>           选择界面模式：auto | web | gui（默认 auto）
        --no-open             Web 模式下仅打印本机访问地址，不自动打开浏览器

  wecom-orca-bridge pair [选项]
      生成二维码并通过企业微信扫码一键创建/关联智能机器人
      选项：
        -c, --config <path>     指定写入的 config.toml 路径（默认 config.toml）
        -a, --account <id>      写入指定 [[wecom_accounts]] 账号（不存在时自动新增并无损迁移旧单账号）
        --bot-name <name>       新增账号时设置企微内 @ 机器人名称
        -t, --terminal <handle> 新增账号时绑定默认 Orca 目标（如 bot:wecom-bridge-ops）
        --source <name>         覆盖配对来源标识（默认 wecom-orca-bridge）
        --base-url <url>        覆盖配对接口基地址（默认 https://work.weixin.qq.com）

  wecom-orca-bridge bind-orca [选项]
      自动探测本机 Orca 桌面端工作区/终端，并写入 [orca] 绑定配置（终端默认 cli_terminal，bot:/chat: 自动使用 cli_orchestration）
      选项：
        -c, --config <path>     指定写入的 config.toml 路径（默认 config.toml）
        --cli <bin>             指定 orca CLI 路径（省略则自动探测）
        -t, --terminal <handle> 默认绑定的终端句柄、Bot 或群聊（如 bot:Windows 或 chat:Windows/xxx；省略则使用当前激活终端）
        --from <handle>         固定写入编排邮箱终端句柄（[orca] orchestration_from）
        -h, --help              显示帮助"
    );
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("register SIGTERM");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn wait_for_admin_shutdown(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use wecom_orca_bridge::config::{
        GroupIsolation, GroupTrigger, WeComCallbackConfig, WeComWsConfig,
    };

    fn ws(bot_id: &str, secret: &str) -> WeComWsConfig {
        let mut c: WeComWsConfig = toml::from_str("").expect("ws 默认配置可解析");
        c.enabled = true;
        c.bot_id = bot_id.to_string();
        c.secret = secret.to_string();
        c
    }

    fn cb(listen: &str, path: &str) -> WeComCallbackConfig {
        let mut c: WeComCallbackConfig = toml::from_str("").expect("callback 默认配置可解析");
        c.enabled = true;
        c.listen_addr = listen.to_string();
        c.callback_path = path.to_string();
        c
    }

    fn acct(id: &str) -> ResolvedAccount {
        ResolvedAccount {
            id: id.to_string(),
            is_legacy: false,
            session_key_legacy: false,
            bot_name: "bot".to_string(),
            group_trigger: GroupTrigger::MentionOnly,
            group_isolation: GroupIsolation::PerUser,
            backend: OrcaBackend::CliOrchestration,
            default_terminal: "bot:wecom-bridge".to_string(),
            orchestration_from: String::new(),
            ws: Some(ws("bid-1", "sec-1")),
            callback: None,
            allowed_users: Vec::new(),
            allowed_chats: Vec::new(),
            deny_users: Vec::new(),
            deny_chats: Vec::new(),
        }
    }

    #[test]
    fn 未变更的账号不触发重建() {
        assert!(!account_runtime_changed(&acct("main"), &acct("main")));
    }

    #[test]
    fn ws_凭证变化触发重建() {
        let old = acct("main");
        let mut new = acct("main");
        new.ws = Some(ws("bid-1", "sec-2"));
        assert!(account_runtime_changed(&old, &new));
    }

    #[test]
    fn streaming_reply_变化触发重建() {
        let old = acct("main");
        let mut new = acct("main");
        new.ws.as_mut().unwrap().streaming_reply = !old.ws.as_ref().unwrap().streaming_reply;
        assert!(account_runtime_changed(&old, &new));
    }

    #[test]
    fn 群触发与隔离策略变化触发重建() {
        let old = acct("main");
        let mut a = acct("main");
        a.group_trigger = GroupTrigger::Always;
        assert!(account_runtime_changed(&old, &a));
        let mut b = acct("main");
        b.group_isolation = GroupIsolation::SharedRoom;
        assert!(account_runtime_changed(&old, &b));
    }

    #[test]
    fn session_key_legacy_变化触发重建() {
        let old = acct("main");
        let mut new = acct("main");
        new.session_key_legacy = true;
        assert!(account_runtime_changed(&old, &new));
    }

    #[test]
    fn ws_或_callback_有无切换触发重建() {
        let old = acct("main");
        let mut no_ws = acct("main");
        no_ws.ws = None;
        assert!(account_runtime_changed(&old, &no_ws));
        let mut with_cb = acct("main");
        with_cb.callback = Some(cb("127.0.0.1:8080", "/cb"));
        assert!(account_runtime_changed(&old, &with_cb));
    }

    #[test]
    fn callback_凭证变化触发重建但路由变化只提示重启() {
        let mut old = acct("main");
        old.callback = Some(cb("127.0.0.1:8080", "/cb"));
        let mut cred_changed = old.clone();
        cred_changed.callback.as_mut().unwrap().corp_secret = "new-secret".to_string();
        assert!(account_runtime_changed(&old, &cred_changed));
        assert!(!callback_route_changed(&old, &cred_changed));

        let mut route_changed = old.clone();
        route_changed.callback.as_mut().unwrap().callback_path = "/cb2".to_string();
        assert!(!account_runtime_changed(&old, &route_changed));
        assert!(callback_route_changed(&old, &route_changed));
    }

    #[test]
    fn 唯一性校验拦截重复账号_id() {
        let err = validate_accounts_unique(&[acct("main"), acct("main")]).unwrap_err();
        assert!(err.contains("重复的账号 ID"));
    }

    #[test]
    fn 唯一性校验拦截重复_bot_id() {
        let mut other = acct("ops");
        other.ws = Some(ws("bid-1", "sec-9"));
        let err = validate_accounts_unique(&[acct("main"), other]).unwrap_err();
        assert!(err.contains("bid-1"));
    }

    #[test]
    fn 唯一性校验放行不同账号与空_bot_id() {
        let mut other = acct("ops");
        other.ws = Some(ws("bid-2", "sec-9"));
        assert!(validate_accounts_unique(&[acct("main"), other]).is_ok());

        let mut empty_a = acct("a");
        empty_a.ws = Some(ws("", ""));
        let mut empty_b = acct("b");
        empty_b.ws = Some(ws("", ""));
        assert!(validate_accounts_unique(&[empty_a, empty_b]).is_ok());
    }

    #[test]
    fn 白名单变化触发重建() {
        let old = acct("main");
        let mut u = acct("main");
        u.allowed_users = vec!["alice".to_string()];
        assert!(account_runtime_changed(&old, &u));

        let mut c = acct("main");
        c.allowed_chats = vec!["room-1".to_string()];
        assert!(account_runtime_changed(&old, &c));
    }

    #[test]
    fn cli_参数解析支持_log_file() {
        let args: Vec<String> = vec![
            "--config".into(),
            "/tmp/c.toml".into(),
            "--log-file".into(),
            "/tmp/bridge.log".into(),
            "--log-format".into(),
            "json".into(),
        ];
        let parsed = parse_bridge_cli_args(&args).unwrap();
        assert_eq!(parsed.cfg_path, "/tmp/c.toml");
        assert_eq!(parsed.log_file.as_deref(), Some("/tmp/bridge.log"));
        assert_eq!(parsed.log_format, Some(LogFormat::Json));

        let args2: Vec<String> = vec![
            "--log-file=/tmp/b2.log".into(),
            "--log-format=compact".into(),
            "my.toml".into(),
        ];
        let parsed2 = parse_bridge_cli_args(&args2).unwrap();
        assert_eq!(parsed2.cfg_path, "my.toml");
        assert_eq!(parsed2.log_file.as_deref(), Some("/tmp/b2.log"));
        assert_eq!(parsed2.log_format, Some(LogFormat::Compact));

        let bad: Vec<String> = vec!["--log-format=xml".into()];
        assert!(parse_bridge_cli_args(&bad).is_err());
    }
}