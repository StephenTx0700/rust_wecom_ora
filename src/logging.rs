use serde_json::{Map, Number, Value};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

/// 按文件大小自动轮转的零依赖日志写入器（并发安全，实现 Write 与 tracing MakeWriter）。
///
/// 写入前若 current_bytes > 0 且 current_bytes + incoming > max_bytes，则执行滚动重命名：
/// bridge.log.{keep-1} -> bridge.log.{keep} ... bridge.log -> bridge.log.1，并创建新的 bridge.log。
#[derive(Clone)]
pub struct RotatingFileWriter {
    inner: Arc<Mutex<RotatingState>>,
}

struct RotatingState {
    path: PathBuf,
    max_bytes: u64,
    keep_files: usize,
    current_bytes: u64,
    file: Option<File>,
}

impl RotatingFileWriter {
    pub fn new(path: impl Into<PathBuf>, max_bytes: u64, keep_files: usize) -> io::Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let current_bytes = file.metadata().map(|m| m.len()).unwrap_or(0);
        Ok(Self {
            inner: Arc::new(Mutex::new(RotatingState {
                path,
                max_bytes,
                keep_files,
                current_bytes,
                file: Some(file),
            })),
        })
    }
}

pub fn rotated_path(base: &Path, index: usize) -> PathBuf {
    let mut os = OsString::from(base.as_os_str());
    os.push(format!(".{index}"));
    PathBuf::from(os)
}

impl RotatingState {
    fn ensure_file(&mut self) -> io::Result<&mut File> {
        if self.file.is_none() {
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)?;
            self.current_bytes = f.metadata().map(|m| m.len()).unwrap_or(0);
            self.file = Some(f);
        }
        Ok(self.file.as_mut().expect("file just opened"))
    }

    fn rotate_if_needed(&mut self, incoming_len: usize) -> io::Result<()> {
        if self.max_bytes == 0 || self.current_bytes == 0 {
            return Ok(());
        }
        if self.current_bytes.saturating_add(incoming_len as u64) <= self.max_bytes {
            return Ok(());
        }

        // 先 flush 并显式关闭句柄，避免 Windows 上 rename 已打开文件报共享冲突 (os error 32)
        if let Some(mut old) = self.file.take() {
            let _ = old.flush();
            drop(old);
        }

        if self.keep_files == 0 {
            let f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&self.path)?;
            self.file = Some(f);
            self.current_bytes = 0;
            return Ok(());
        }

        let oldest = rotated_path(&self.path, self.keep_files);
        if oldest.exists() {
            let _ = fs::remove_file(&oldest);
        }
        for idx in (1..self.keep_files).rev() {
            let src = rotated_path(&self.path, idx);
            let dst = rotated_path(&self.path, idx + 1);
            if src.exists() {
                fs::rename(&src, &dst)?;
            }
        }
        if self.path.exists() {
            fs::rename(&self.path, rotated_path(&self.path, 1))?;
        }

        let f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        self.file = Some(f);
        self.current_bytes = 0;
        Ok(())
    }
}

impl Write for RotatingFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.rotate_if_needed(buf.len())?;
        let n = guard.ensure_file()?.write(buf)?;
        guard.current_bytes = guard.current_bytes.saturating_add(n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(f) = guard.file.as_mut() {
            f.flush()
        } else {
            Ok(())
        }
    }
}

impl<'a> MakeWriter<'a> for RotatingFileWriter {
    type Writer = RotatingFileWriter;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

struct SpanFields(Map<String, Value>);

struct JsonFieldVisitor<'a>(&'a mut Map<String, Value>);

impl<'a> Visit for JsonFieldVisitor<'a> {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0
            .insert(field.name().to_string(), Value::Number(Number::from(value)));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0
            .insert(field.name().to_string(), Value::Number(Number::from(value)));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        let json_val = Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(value.to_string()));
        self.0.insert(field.name().to_string(), json_val);
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_string(), Value::Bool(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0
            .insert(field.name().to_string(), Value::String(value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(
            field.name().to_string(),
            Value::String(format!("{value:?}")),
        );
    }
}

/// 零额外依赖的单行 NDJSON 日志层（兼容 `Cargo.lock`，自动展平父 span 字段如 `turn_id`）。
pub struct JsonLogLayer<W> {
    writer: W,
}

impl<W> JsonLogLayer<W> {
    pub fn new(writer: W) -> Self {
        Self { writer }
    }
}

impl<S, W> Layer<S> for JsonLogLayer<W>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'a> MakeWriter<'a> + 'static,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut fields = Map::new();
            attrs.record(&mut JsonFieldVisitor(&mut fields));
            span.extensions_mut().insert(SpanFields(fields));
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut exts = span.extensions_mut();
            if let Some(stored) = exts.get_mut::<SpanFields>() {
                values.record(&mut JsonFieldVisitor(&mut stored.0));
            } else {
                let mut fields = Map::new();
                values.record(&mut JsonFieldVisitor(&mut fields));
                exts.insert(SpanFields(fields));
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let meta = event.metadata();
        let mut obj = Map::new();
        obj.insert(
            "timestamp".to_string(),
            Value::String(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
        );
        obj.insert(
            "level".to_string(),
            Value::String(meta.level().as_str().to_string()),
        );
        obj.insert(
            "target".to_string(),
            Value::String(meta.target().to_string()),
        );

        let mut active_span_name: Option<String> = None;
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope.from_root() {
                active_span_name = Some(span.name().to_string());
                if let Some(fields) = span.extensions().get::<SpanFields>() {
                    for (k, v) in &fields.0 {
                        obj.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        if let Some(name) = active_span_name {
            obj.insert("span".to_string(), Value::String(name));
        }

        event.record(&mut JsonFieldVisitor(&mut obj));

        if let Ok(mut line) = serde_json::to_vec(&Value::Object(obj)) {
            line.push(b'\n');
            let mut out = self.writer.make_writer();
            let _ = out.write_all(&line);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotates_when_exceeding_max_bytes_and_caps_keep_files() {
        let dir = std::env::temp_dir().join(format!(
            "wecom-bridge-log-test-{}",
            uuid::Uuid::new_v4()
        ));
        let log_path = dir.join("bridge.log");
        let mut writer = RotatingFileWriter::new(&log_path, 20, 3).expect("init writer");

        for i in 1..=6 {
            let line = format!("line-{i:02}-abcd\n");
            assert_eq!(line.len(), 13);
            writer.write_all(line.as_bytes()).expect("write");
            writer.flush().expect("flush");
        }

        let active = fs::read_to_string(&log_path).expect("read active");
        assert_eq!(active, "line-06-abcd\n");
        assert_eq!(
            fs::read_to_string(rotated_path(&log_path, 1)).expect("read .1"),
            "line-05-abcd\n"
        );
        assert_eq!(
            fs::read_to_string(rotated_path(&log_path, 2)).expect("read .2"),
            "line-04-abcd\n"
        );
        assert_eq!(
            fs::read_to_string(rotated_path(&log_path, 3)).expect("read .3"),
            "line-03-abcd\n"
        );
        assert!(
            !rotated_path(&log_path, 4).exists(),
            "超过 keep_files=3 的历史文件不应保留"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn zero_keep_files_truncates_in_place() {
        let dir = std::env::temp_dir().join(format!(
            "wecom-bridge-log-test-zero-{}",
            uuid::Uuid::new_v4()
        ));
        let log_path = dir.join("bridge.log");
        let mut writer = RotatingFileWriter::new(&log_path, 10, 0).expect("init writer");
        writer.write_all(b"12345678").unwrap();
        writer.write_all(b"abcdef").unwrap();
        writer.flush().unwrap();

        assert_eq!(fs::read_to_string(&log_path).unwrap(), "abcdef");
        assert!(!rotated_path(&log_path, 1).exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SharedBuf {
        type Writer = SharedBuf;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    fn json_log_layer_emits_ndjson_with_flattened_span_fields() {
        use tracing_subscriber::layer::SubscriberExt;

        let buf = SharedBuf::default();
        let subscriber = tracing_subscriber::registry().with(JsonLogLayer::new(buf.clone()));
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(
                "turn",
                turn_id = "t-deadbeef",
                account_id = "default",
                queued = true
            );
            let _enter = span.enter();
            tracing::info!(elapsed_ms = 42u64, "同步 \"完成\"\nnext");
        });

        let raw = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 1);
        let parsed: Value = serde_json::from_str(lines[0]).expect("valid json line");
        assert_eq!(parsed["level"], "INFO");
        assert_eq!(parsed["span"], "turn");
        assert_eq!(parsed["turn_id"], "t-deadbeef");
        assert_eq!(parsed["account_id"], "default");
        assert_eq!(parsed["queued"], true);
        assert_eq!(parsed["elapsed_ms"], 42);
        assert_eq!(parsed["message"], "同步 \"完成\"\nnext");
        assert!(parsed["timestamp"].as_str().is_some());
    }
}
