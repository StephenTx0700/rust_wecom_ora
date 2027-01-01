//! 原生 GPUI 桌面首次启动配置向导（需启用 `--features gui`）
//!
//! 特点：
//! - 复用 `detect::detect_orca`、`wecom::pair::WeComQrPairClient` 与 `setup::save_wizard_config`；
//! - 直接用 `qrcode::QrCode::to_colors()` 在 GPU 上绘制方块矩阵，无需额外图片解码库；
//! - Linux 构建需安装 Wayland/X11 与 fontconfig 开发库；无桌面环境请使用默认 Web 向导。

use crate::detect::{detect_orca, OrcaDetection};
use crate::error::{BridgeError, Result};
use crate::setup::{save_wizard_config, SetupSubmission};
use crate::wecom::pair::{
    PairStatus, PairedBotCredentials, WeComQrPairClient, DEFAULT_PAIR_BASE_URL, DEFAULT_PAIR_SOURCE,
};
use gpui::{
    div, prelude::*, px, rgb, size, App, Application, Bounds, Context, QuitMode, SharedString,
    Window, WindowBounds, WindowOptions,
};
use qrcode::{Color as QrColor, QrCode};
use reqwest::Client;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct SharedGuiState {
    detection: Option<OrcaDetection>,
    selected_terminal: String,
    selected_backend: String,
    qr_matrix: Option<(usize, Vec<bool>)>,
    pair_status_text: String,
    pairing_in_flight: bool,
    paired_creds: Option<PairedBotCredentials>,
    save_message: String,
    completed: bool,
}

struct SetupWindow {
    cfg_path: PathBuf,
    rt: tokio::runtime::Handle,
    shared: Arc<Mutex<SharedGuiState>>,
}

impl SetupWindow {
    fn trigger_detect(&mut self, cx: &mut Context<Self>) {
        let shared = self.shared.clone();
        let entity = cx.entity().downgrade();
        let rt = self.rt.clone();
        cx.spawn(async move |_, cx| {
            let report = rt
                .spawn(async { detect_orca(None).await })
                .await
                .ok();
            if let Ok(mut g) = shared.lock() {
                g.detection = report;
            }
            let _ = entity.update(cx, |_view, cx| cx.notify());
        })
        .detach();
    }

    fn trigger_qr_pair(&mut self, cx: &mut Context<Self>) {
        if let Ok(mut g) = self.shared.lock() {
            if g.pairing_in_flight {
                return;
            }
            g.pairing_in_flight = true;
            g.pair_status_text = "正在向企业微信申请扫码二维码...".into();
            g.qr_matrix = None;
        }
        cx.notify();

        let shared = self.shared.clone();
        let entity = cx.entity().downgrade();
        let rt = self.rt.clone();

        cx.spawn(async move |_, cx| {
            struct InFlightGuard(Arc<Mutex<SharedGuiState>>);
            impl Drop for InFlightGuard {
                fn drop(&mut self) {
                    if let Ok(mut g) = self.0.lock() {
                        g.pairing_in_flight = false;
                    }
                }
            }
            let _guard = InFlightGuard(shared.clone());

            let http = match Client::builder().timeout(Duration::from_secs(30)).build() {
                Ok(c) => c,
                Err(e) => {
                    if let Ok(mut g) = shared.lock() {
                        g.pair_status_text = format!("初始化 HTTP 客户端失败: {e}");
                    }
                    let _ = entity.update(cx, |_, cx| cx.notify());
                    return;
                }
            };
            let client = WeComQrPairClient::new(http, DEFAULT_PAIR_BASE_URL, DEFAULT_PAIR_SOURCE);
            let session = match rt.spawn({
                let c = client.clone();
                async move { c.generate_qr().await }
            }).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    if let Ok(mut g) = shared.lock() {
                        g.pair_status_text = format!("申请二维码失败: {e}");
                    }
                    let _ = entity.update(cx, |_, cx| cx.notify());
                    return;
                }
                Err(e) => {
                    if let Ok(mut g) = shared.lock() {
                        g.pair_status_text = format!("异步任务异常: {e}");
                    }
                    let _ = entity.update(cx, |_, cx| cx.notify());
                    return;
                }
            };

            if let Ok(code) = QrCode::new(session.auth_url.as_bytes()) {
                let width = code.width();
                let bits = code
                    .to_colors()
                    .into_iter()
                    .map(|c| c == QrColor::Dark)
                    .collect();
                if let Ok(mut g) = shared.lock() {
                    g.qr_matrix = Some((width, bits));
                    g.pair_status_text = "请用企业微信手机端扫描下方二维码".into();
                }
                let _ = entity.update(cx, |_, cx| cx.notify());
            }

            // 最多轮询 60 次（约 180 秒），瞬时网络错误最多连续重试 5 次
            let mut err_streak = 0u8;
            for _ in 0..60 {
                let scode = session.scode.clone();
                let c = client.clone();
                let status = rt
                    .spawn(async move {
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        c.query_result(&scode).await
                    })
                    .await;

                match status {
                    Ok(Ok(PairStatus::Waiting)) => {
                        err_streak = 0;
                    }
                    Ok(Ok(PairStatus::Scanned)) => {
                        err_streak = 0;
                        if let Ok(mut g) = shared.lock() {
                            g.pair_status_text = "已扫码，请在手机企业微信点击确认".into();
                        }
                        let _ = entity.update(cx, |_, cx| cx.notify());
                    }
                    Ok(Ok(PairStatus::Success(creds))) => {
                        if let Ok(mut g) = shared.lock() {
                            g.pair_status_text = format!("绑定成功: {}", creds.bot_id);
                            g.paired_creds = Some(creds);
                        }
                        let _ = entity.update(cx, |_, cx| cx.notify());
                        return;
                    }
                    Ok(Ok(PairStatus::Expired)) => {
                        if let Ok(mut g) = shared.lock() {
                            g.pair_status_text = "二维码已过期，请点击按钮重新生成".into();
                        }
                        let _ = entity.update(cx, |_, cx| cx.notify());
                        return;
                    }
                    Ok(Ok(PairStatus::Failed(reason))) => {
                        if let Ok(mut g) = shared.lock() {
                            g.pair_status_text = format!("配对失败: {reason}");
                        }
                        let _ = entity.update(cx, |_, cx| cx.notify());
                        return;
                    }
                    _ => {
                        err_streak += 1;
                        if err_streak >= 5 {
                            if let Ok(mut g) = shared.lock() {
                                g.pair_status_text = "轮询状态异常，请重试或改用手动配置".into();
                            }
                            let _ = entity.update(cx, |_, cx| cx.notify());
                            return;
                        }
                        if let Ok(mut g) = shared.lock() {
                            g.pair_status_text = format!("网络波动，正在重试（{err_streak}/5）...");
                        }
                        let _ = entity.update(cx, |_, cx| cx.notify());
                    }
                }
            }
            if let Ok(mut g) = shared.lock() {
                g.pair_status_text = "扫码超时，请重新生成二维码".into();
            }
            let _ = entity.update(cx, |_, cx| cx.notify());
        })
        .detach();
    }

    fn save_and_close(&mut self, cx: &mut Context<Self>) {
        let (cli_bin, selected_terminal, selected_backend, creds) = {
            let g = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            let cli = g
                .detection
                .as_ref()
                .and_then(|d| d.cli_path.clone())
                .unwrap_or_else(|| "orca".into());
            (
                cli,
                g.selected_terminal.clone(),
                g.selected_backend.clone(),
                g.paired_creds.clone(),
            )
        };

        let Some(creds) = creds else {
            if let Ok(mut g) = self.shared.lock() {
                g.save_message = "请先完成扫码绑定企业微信机器人".into();
            }
            cx.notify();
            return;
        };

        let sub = SetupSubmission {
            orca_backend: Some(selected_backend),
            orca_cli_bin: Some(cli_bin),
            orca_terminal: Some(selected_terminal),
            orchestration_from: None,
            bot_name: None,
            group_trigger: None,
            group_isolation: None,
            bot_id: None,
            bot_secret: None,
        };

        match save_wizard_config(&self.cfg_path, &sub, Some(&creds)) {
            Ok(()) => {
                if let Ok(mut g) = self.shared.lock() {
                    g.completed = true;
                }
                cx.quit();
            }
            Err(e) => {
                if let Ok(mut g) = self.shared.lock() {
                    g.save_message = format!("保存失败: {e}");
                }
                cx.notify();
            }
        }
    }
}

impl Render for SetupWindow {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let snapshot = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        let orca_summary = match &snapshot.detection {
            None => "正在探测本机 Orca 桌面端...".to_string(),
            Some(d) => format!(
                "{} · {} · {}",
                if d.cli_found {
                    format!("CLI: {}", d.cli_path.as_deref().unwrap_or("orca"))
                } else {
                    "未找到 orca CLI".into()
                },
                if d.daemon_running { "桌面端运行中" } else { "未探测到活跃会话" },
                if d.config_exists { "已发现 config.json" } else { "未发现 config.json" }
            ),
        };
        let terminals = snapshot
            .detection
            .as_ref()
            .map(|d| d.terminals.clone())
            .unwrap_or_default();
        let bots = snapshot
            .detection
            .as_ref()
            .map(|d| d.bots.clone())
            .unwrap_or_default();
        let selected_terminal = snapshot.selected_terminal.clone();
        let qr_matrix = snapshot.qr_matrix.clone();
        let pair_status = snapshot.pair_status_text.clone();
        let save_message = snapshot.save_message.clone();
        drop(snapshot);

        let terminal_rows: Vec<_> = terminals
            .into_iter()
            .map(|t| {
                let is_active = selected_terminal == t.handle;
                render_target_row(t.handle, "cli_terminal".into(), t.label, is_active, cx)
            })
            .collect();
        let bot_rows: Vec<_> = bots
            .into_iter()
            .map(|b| {
                let is_active = selected_terminal == b.target;
                render_target_row(b.target, "cli_orchestration".into(), b.label, is_active, cx)
            })
            .collect();
        let has_bots = !bot_rows.is_empty();
        let default_row = render_target_row(
            "".into(),
            "cli_terminal".into(),
            "跟随当前激活终端（推荐）".into(),
            selected_terminal.is_empty(),
            cx,
        );

        div()
            .size_full()
            .flex()
            .flex_col()
            .gap_4()
            .p_6()
            .bg(rgb(0xf8fafc))
            .text_color(rgb(0x0f172a))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .child(div().text_xl().font_semibold().child("wecom-orca-bridge 首次启动向导 (GPUI)"))
                    .child(
                        div()
                            .text_xs()
                            .text_color(rgb(0x64748b))
                            .child(format!("配置将安全写入 {}（权限 0600）", self.cfg_path.display())),
                    ),
            )
            .child(
                div()
                    .flex()
                    .gap_4()
                    .flex_1()
                    .child(
                        // Left panel: Orca detection
                        div()
                            .flex_1()
                            .flex()
                            .flex_col()
                            .gap_3()
                            .p_4()
                            .bg(rgb(0xffffff))
                            .border_1()
                            .border_color(rgb(0xe2e8f0))
                            .rounded_md()
                            .child(div().text_sm().font_semibold().child("01. 自动检测本机 Orca"))
                            .child(div().text_xs().text_color(rgb(0x475569)).child(SharedString::from(orca_summary)))
                            .child(
                                div()
                                    .px_3()
                                    .py_1()
                                    .border_1()
                                    .border_color(rgb(0xcbd5e1))
                                    .rounded_md()
                                    .text_xs()
                                    .cursor_pointer()
                                    .child("重新检测 Orca")
                                    .on_mouse_down(
                                        gpui::MouseButton::Left,
                                        cx.listener(|view, _, _, cx| view.trigger_detect(cx)),
                                    ),
                            )
                            .child(
                                div()
                                    .flex()
                                    .flex_col()
                                    .gap_2()
                                    .child(div().text_xs().text_color(rgb(0x64748b)).child("终端窗格（cli_terminal）"))
                                    .child(default_row)
                                    .children(terminal_rows)
                                    .when(has_bots, |el| {
                                        el.child(
                                            div()
                                                .pt_2()
                                                .text_xs()
                                                .text_color(rgb(0x64748b))
                                                .child("已创建的 Orca Bots（cli_orchestration）"),
                                        )
                                        .children(bot_rows)
                                    }),
                            ),
                    )
                    .child(
                        // Right panel: WeCom QR pairing
                        div()
                            .flex_1()
                            .flex()
                            .flex_col()
                            .gap_3()
                            .p_4()
                            .bg(rgb(0xffffff))
                            .border_1()
                            .border_color(rgb(0xe2e8f0))
                            .rounded_md()
                            .child(div().text_sm().font_semibold().child("02. 扫码绑定企业微信机器人"))
                            .child(div().text_xs().text_color(rgb(0x475569)).child(SharedString::from(pair_status)))
                            .child(
                                div()
                                    .px_3()
                                    .py_1()
                                    .bg(rgb(0xc2410c))
                                    .text_color(rgb(0xffffff))
                                    .rounded_md()
                                    .text_xs()
                                    .cursor_pointer()
                                    .child("生成扫码二维码")
                                    .on_mouse_down(
                                        gpui::MouseButton::Left,
                                        cx.listener(|view, _, _, cx| view.trigger_qr_pair(cx)),
                                    ),
                            )
                            .child(match qr_matrix {
                                Some((w, bits)) => render_qr_matrix(w, &bits).into_any_element(),
                                None => div()
                                    .p_6()
                                    .border_1()
                                    .border_color(rgb(0xe2e8f0))
                                    .rounded_md()
                                    .text_xs()
                                    .text_color(rgb(0x94a3b8))
                                    .child("点击上方按钮生成二维码")
                                    .into_any_element(),
                            }),
                    ),
            )
            .child(
                div()
                    .flex()
                    .justify_between()
                    .items_center()
                    .p_4()
                    .bg(rgb(0xffffff))
                    .border_1()
                    .border_color(rgb(0xe2e8f0))
                    .rounded_md()
                    .child(div().text_xs().text_color(rgb(0x9a3412)).child(SharedString::from(save_message)))
                    .child(
                        div()
                            .px_4()
                            .py_2()
                            .bg(rgb(0xc2410c))
                            .text_color(rgb(0xffffff))
                            .rounded_md()
                            .text_xs()
                            .font_semibold()
                            .cursor_pointer()
                            .child("保存并启动桥接")
                            .on_mouse_down(
                                gpui::MouseButton::Left,
                                cx.listener(|view, _, _, cx| view.save_and_close(cx)),
                            ),
                    ),
            )
    }
}

fn render_target_row(
    handle: String,
    backend: String,
    label: String,
    active: bool,
    cx: &mut Context<SetupWindow>,
) -> impl IntoElement {
    let pick = handle.clone();
    let pick_backend = backend;
    div()
        .px_3()
        .py_2()
        .border_1()
        .border_color(if active { rgb(0xc2410c) } else { rgb(0xe2e8f0) })
        .bg(if active { rgb(0xfff7ed) } else { rgb(0xf8fafc) })
        .rounded_md()
        .text_xs()
        .cursor_pointer()
        .flex()
        .justify_between()
        .child(SharedString::from(label))
        .child(
            div()
                .text_color(rgb(0x64748b))
                .child(SharedString::from(if handle.is_empty() { "active".into() } else { handle })),
        )
        .on_mouse_down(
            gpui::MouseButton::Left,
            cx.listener(move |view, _, _, cx| {
                if let Ok(mut g) = view.shared.lock() {
                    g.selected_terminal = pick.clone();
                    g.selected_backend = pick_backend.clone();
                }
                cx.notify();
            }),
        )
}

fn render_qr_matrix(width: usize, bits: &[bool]) -> impl IntoElement {
    let cell_px = if width > 35 { 4.0 } else { 5.0 };
    div()
        .p_4()
        .bg(rgb(0xffffff))
        .border_1()
        .border_color(rgb(0xe2e8f0))
        .rounded_md()
        .flex()
        .flex_col()
        .children((0..width).map(|row| {
            let start = row * width;
            div()
                .flex()
                .flex_row()
                .children((0..width).map(|col| {
                    let dark = bits.get(start + col).copied().unwrap_or(false);
                    div()
                        .w(px(cell_px))
                        .h(px(cell_px))
                        .bg(if dark { rgb(0x0f172a) } else { rgb(0xffffff) })
                }))
        }))
}

/// 启动 GPUI 原生配置窗口（建议在主线程上通过 `tokio::task::block_in_place` 调用，以兼容 macOS/Linux 窗口事件循环）
pub fn run_gui_setup(cfg_path: PathBuf, rt_handle: tokio::runtime::Handle) -> Result<bool> {
    let shared = Arc::new(Mutex::new(SharedGuiState {
        detection: None,
        selected_terminal: String::new(),
        selected_backend: "cli_terminal".into(),
        qr_matrix: None,
        pair_status_text: "等待发起扫码".into(),
        pairing_in_flight: false,
        paired_creds: None,
        save_message: "完成 Orca 检测与扫码绑定后点击保存。".into(),
        completed: false,
    }));

    let open_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let open_err_cb = open_err.clone();
    let shared_for_app = shared.clone();
    Application::new()
        .with_quit_mode(QuitMode::LastWindowClosed)
        .run(move |cx: &mut App| {
            let bounds = Bounds::centered(None, size(px(860.0), px(560.0)), cx);
            let cfg = cfg_path.clone();
            let rt = rt_handle.clone();
            let state = shared_for_app.clone();
            if let Err(e) = cx.open_window(
                WindowOptions {
                    window_bounds: Some(WindowBounds::Windowed(bounds)),
                    ..Default::default()
                },
                move |_, cx| {
                    cx.new(|cx| {
                        let mut view = SetupWindow {
                            cfg_path: cfg,
                            rt,
                            shared: state,
                        };
                        view.trigger_detect(cx);
                        view
                    })
                },
            ) {
                if let Ok(mut err) = open_err_cb.lock() {
                    *err = Some(e.to_string());
                }
                cx.quit();
            }
        });

    if let Ok(mut err) = open_err.lock() {
        if let Some(msg) = err.take() {
            return Err(BridgeError::Internal(format!("打开 GPUI 配置窗口失败: {msg}")));
        }
    }

    let completed = shared.lock().map(|g| g.completed).unwrap_or(false);
    Ok(completed)
}
