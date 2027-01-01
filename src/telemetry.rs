use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use uuid::Uuid;

const DEFAULT_LATENCY_WINDOW: usize = 256;

/// 生成用于全链路日志关联的短 `turn_id`（格式：`t-<8位十六进制>`）。
pub fn generate_turn_id() -> String {
    let raw = Uuid::new_v4().simple().to_string();
    format!("t-{}", &raw[..8])
}

/// 分位延迟快照（毫秒）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencySummary {
    pub samples: usize,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub max_ms: u64,
}

/// 固定窗口环形延迟统计器（零额外依赖）。
pub struct LatencyRing {
    cap: usize,
    buf: Mutex<VecDeque<u64>>,
}

impl LatencyRing {
    pub fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            buf: Mutex::new(VecDeque::with_capacity(cap.max(1))),
        }
    }

    pub fn record(&self, ms: u64) {
        let Ok(mut guard) = self.buf.lock() else {
            return;
        };
        if guard.len() >= self.cap {
            guard.pop_front();
        }
        guard.push_back(ms);
    }

    pub fn snapshot(&self) -> LatencySummary {
        let mut values: Vec<u64> = match self.buf.lock() {
            Ok(guard) => guard.iter().copied().collect(),
            Err(_) => return LatencySummary::default(),
        };
        if values.is_empty() {
            return LatencySummary::default();
        }
        values.sort_unstable();
        let n = values.len();
        let p50 = percentile_sorted(&values, 50);
        let p95 = percentile_sorted(&values, 95);
        LatencySummary {
            samples: n,
            p50_ms: p50,
            p95_ms: p95,
            max_ms: values[n - 1],
        }
    }
}

fn percentile_sorted(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len() * pct).saturating_add(99) / 100;
    let clamped = idx.saturating_sub(1).min(sorted.len() - 1);
    sorted[clamped]
}

fn failure_rate(failed: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        ((failed as f64 / total as f64) * 10000.0).round() / 10000.0
    }
}

/// 供 `/api/metrics`、`/api/doctor` 与插件面板消费的关键运行指标快照。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub turns_total: u64,
    pub turns_succeeded: u64,
    pub turns_failed: u64,
    pub turns_cancelled: u64,
    pub turn_failure_rate: f64,
    pub turn_latency_samples: usize,
    pub turn_p50_ms: u64,
    pub turn_p95_ms: u64,
    pub turn_max_ms: u64,
    pub upload_total: u64,
    pub upload_succeeded: u64,
    pub upload_inlined: u64,
    pub upload_failed: u64,
    pub upload_failure_rate: f64,
    pub upload_latency_samples: usize,
    pub upload_p50_ms: u64,
    pub upload_p95_ms: u64,
    /// Actual WeCom media upload attempts; independent of inbound Orca sync.
    #[serde(default)]
    pub wecom_media_upload_total: u64,
    #[serde(default)]
    pub wecom_media_upload_succeeded: u64,
    #[serde(default)]
    pub wecom_media_upload_failed: u64,
    #[serde(default)]
    pub wecom_media_upload_failure_rate: f64,
    pub delivery_total: u64,
    pub delivery_failed: u64,
    pub delivery_failure_rate: f64,
}

struct BridgeMetricsInner {
    turns_succeeded: AtomicU64,
    turns_failed: AtomicU64,
    turns_cancelled: AtomicU64,
    turn_latency: LatencyRing,
    upload_succeeded: AtomicU64,
    upload_inlined: AtomicU64,
    upload_failed: AtomicU64,
    upload_latency: LatencyRing,
    wecom_media_upload_succeeded: AtomicU64,
    wecom_media_upload_failed: AtomicU64,
    delivery_total: AtomicU64,
    delivery_failed: AtomicU64,
}

/// 线程安全的轻量运行指标收集器。
#[derive(Clone)]
pub struct BridgeMetrics {
    inner: Arc<BridgeMetricsInner>,
}

impl Default for BridgeMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl BridgeMetrics {
    pub fn new() -> Self {
        Self::with_window(DEFAULT_LATENCY_WINDOW)
    }

    pub fn with_window(window: usize) -> Self {
        Self {
            inner: Arc::new(BridgeMetricsInner {
                turns_succeeded: AtomicU64::new(0),
                turns_failed: AtomicU64::new(0),
                turns_cancelled: AtomicU64::new(0),
                turn_latency: LatencyRing::new(window),
                upload_succeeded: AtomicU64::new(0),
                upload_inlined: AtomicU64::new(0),
                upload_failed: AtomicU64::new(0),
                upload_latency: LatencyRing::new(window),
                wecom_media_upload_succeeded: AtomicU64::new(0),
                wecom_media_upload_failed: AtomicU64::new(0),
                delivery_total: AtomicU64::new(0),
                delivery_failed: AtomicU64::new(0),
            }),
        }
    }

    pub fn record_turn_completed(&self, duration_ms: u64) {
        self.inner.turns_succeeded.fetch_add(1, Ordering::Relaxed);
        self.inner.turn_latency.record(duration_ms);
    }

    /// Reconciliation may establish successful execution after an outage;
    /// the actual execution duration is unknown, so do not pollute latency
    /// percentiles with elapsed network/bridge downtime.
    pub fn record_recovered_turn_completed(&self) {
        self.inner.turns_succeeded.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_turn_failed(&self, duration_ms: u64) {
        self.inner.turns_failed.fetch_add(1, Ordering::Relaxed);
        self.inner.turn_latency.record(duration_ms);
    }

    pub fn record_turn_cancelled(&self) {
        self.inner.turns_cancelled.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_upload_synced(&self, duration_ms: u64) {
        self.inner.upload_succeeded.fetch_add(1, Ordering::Relaxed);
        self.inner.upload_latency.record(duration_ms);
    }

    pub fn record_upload_inlined(&self, duration_ms: u64) {
        self.inner.upload_inlined.fetch_add(1, Ordering::Relaxed);
        self.inner.upload_latency.record(duration_ms);
    }

    pub fn record_upload_failed(&self, duration_ms: u64) {
        self.inner.upload_failed.fetch_add(1, Ordering::Relaxed);
        self.inner.upload_latency.record(duration_ms);
    }

    /// Count one file-level attempt; internal chunk/token retries are not separate uploads.
    pub fn record_wecom_media_upload_result(&self, ok: bool) {
        if ok {
            self.inner.wecom_media_upload_succeeded.fetch_add(1, Ordering::Relaxed);
        } else {
            self.inner.wecom_media_upload_failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_delivery_result(&self, ok: bool) {
        self.inner.delivery_total.fetch_add(1, Ordering::Relaxed);
        if !ok {
            self.inner.delivery_failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let turns_succeeded = self.inner.turns_succeeded.load(Ordering::Relaxed);
        let turns_failed = self.inner.turns_failed.load(Ordering::Relaxed);
        let turns_cancelled = self.inner.turns_cancelled.load(Ordering::Relaxed);
        let turns_total = turns_succeeded + turns_failed + turns_cancelled;
        let turn_lat = self.inner.turn_latency.snapshot();

        let upload_succeeded = self.inner.upload_succeeded.load(Ordering::Relaxed);
        let upload_inlined = self.inner.upload_inlined.load(Ordering::Relaxed);
        let upload_failed = self.inner.upload_failed.load(Ordering::Relaxed);
        let upload_total = upload_succeeded + upload_inlined + upload_failed;
        let upload_lat = self.inner.upload_latency.snapshot();

        let wecom_media_upload_succeeded = self.inner.wecom_media_upload_succeeded.load(Ordering::Relaxed);
        let wecom_media_upload_failed = self.inner.wecom_media_upload_failed.load(Ordering::Relaxed);
        let wecom_media_upload_total = wecom_media_upload_succeeded + wecom_media_upload_failed;
        let delivery_total = self.inner.delivery_total.load(Ordering::Relaxed);
        let delivery_failed = self.inner.delivery_failed.load(Ordering::Relaxed);

        MetricsSnapshot {
            turns_total,
            turns_succeeded,
            turns_failed,
            turns_cancelled,
            turn_failure_rate: failure_rate(turns_failed, turns_succeeded + turns_failed),
            turn_latency_samples: turn_lat.samples,
            turn_p50_ms: turn_lat.p50_ms,
            turn_p95_ms: turn_lat.p95_ms,
            turn_max_ms: turn_lat.max_ms,
            upload_total,
            upload_succeeded,
            upload_inlined,
            upload_failed,
            upload_failure_rate: failure_rate(upload_failed, upload_total),
            upload_latency_samples: upload_lat.samples,
            upload_p50_ms: upload_lat.p50_ms,
            upload_p95_ms: upload_lat.p95_ms,
            wecom_media_upload_total,
            wecom_media_upload_succeeded,
            wecom_media_upload_failed,
            wecom_media_upload_failure_rate: failure_rate(wecom_media_upload_failed, wecom_media_upload_total),
            delivery_total,
            delivery_failed,
            delivery_failure_rate: failure_rate(delivery_failed, delivery_total),
        }
    }
}

/// 进程级全局指标单例（零破坏接入现有路由与媒体路径）。
pub fn global_metrics() -> &'static BridgeMetrics {
    static METRICS: OnceLock<BridgeMetrics> = OnceLock::new();
    METRICS.get_or_init(BridgeMetrics::new)
}
