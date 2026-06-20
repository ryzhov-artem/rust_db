use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    ServerStarted,
    ServerStopped,
    HttpRequestStarted,
    HttpRequestFinished,
    HttpRequestDecodeFailed,
    EngineOperationStarted,
    EngineOperationFinished,
    EngineOperationFailed,
    StorageOperationStarted,
    StorageOperationFinished,
    StorageOperationFailed,
    TableCreated,
    TableDeleted,
    ItemPut,
    ItemGet,
    ItemUpdated,
    ItemDeleted,
    QueryExecuted,
    ScanExecuted,
    BatchOperationExecuted,
    TransactionExecuted,
    TtlSweepFinished,
    StreamRecordCreated,
    SnapshotCreated,
    SnapshotRestored,
    DatabaseReset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EventStatus {
    Ok,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperationAccessMode {
    ReadOnly,
    WriteExclusive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ObservabilityMode {
    Off,
    Basic,
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RedactionMode {
    Safe,
    DebugUnsafeValues,
}

#[derive(Debug, Clone)]
pub struct ObservabilityConfig {
    pub mode: ObservabilityMode,
    pub event_buffer: usize,
    pub log_file: Option<PathBuf>,
    pub redaction: RedactionMode,
}

impl ObservabilityConfig {
    pub fn disabled() -> Self {
        Self {
            mode: ObservabilityMode::Off,
            event_buffer: 0,
            log_file: None,
            redaction: RedactionMode::Safe,
        }
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            mode: ObservabilityMode::Basic,
            event_buffer: 10_000,
            log_file: None,
            redaction: RedactionMode::Safe,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RustDbEvent {
    pub id: String,
    pub timestamp: String,
    pub level: EventLevel,
    pub kind: EventKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub access_mode: Option<OperationAccessMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<EventStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<String>,
    pub details: BTreeMap<String, Value>,
}

impl RustDbEvent {
    pub fn new(kind: EventKind, level: EventLevel) -> Self {
        Self {
            id: format!("evt_{}", Uuid::new_v4().simple()),
            timestamp: now_timestamp(),
            level,
            kind,
            request_id: None,
            operation: None,
            table: None,
            index: None,
            access_mode: None,
            status: None,
            http_status: None,
            duration_ms: None,
            storage: None,
            details: BTreeMap::new(),
        }
    }

    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    pub fn operation(mut self, operation: impl Into<String>) -> Self {
        self.operation = Some(operation.into());
        self
    }

    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = Some(table.into());
        self
    }

    pub fn index(mut self, index: impl Into<String>) -> Self {
        self.index = Some(index.into());
        self
    }

    pub fn access_mode(mut self, access_mode: OperationAccessMode) -> Self {
        self.access_mode = Some(access_mode);
        self
    }

    pub fn status(mut self, status: EventStatus) -> Self {
        self.status = Some(status);
        self
    }

    pub fn http_status(mut self, status: u16) -> Self {
        self.http_status = Some(status);
        self
    }

    pub fn duration_ms(mut self, duration_ms: f64) -> Self {
        self.duration_ms = Some(duration_ms);
        self
    }

    pub fn storage(mut self, storage: impl Into<String>) -> Self {
        self.storage = Some(storage.into());
        self
    }

    pub fn detail(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.details.insert(key.into(), value.into());
        self
    }
}

#[derive(Debug)]
pub struct EventRingBuffer {
    capacity: usize,
    events: VecDeque<RustDbEvent>,
}

impl EventRingBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            events: VecDeque::with_capacity(capacity.min(1024)),
        }
    }

    pub fn push(&mut self, event: RustDbEvent) {
        if self.capacity == 0 {
            return;
        }
        while self.events.len() >= self.capacity {
            self.events.pop_front();
        }
        self.events.push_back(event);
    }

    pub fn recent(&self, limit: usize) -> Vec<RustDbEvent> {
        let limit = limit.min(self.events.len());
        self.events
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect()
    }

    pub fn len(&self) -> usize {
        self.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DurationStats {
    pub count: u64,
    pub total_ms: f64,
    pub max_ms: f64,
}

impl DurationStats {
    fn record(&mut self, duration_ms: f64) {
        self.count += 1;
        self.total_ms += duration_ms;
        self.max_ms = self.max_ms.max(duration_ms);
    }

    pub fn mean_ms(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.total_ms / self.count as f64
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetricsSnapshot {
    pub total_requests: u64,
    pub requests_by_operation: BTreeMap<String, u64>,
    pub errors_by_operation: BTreeMap<String, u64>,
    pub errors_by_error_kind: BTreeMap<String, u64>,
    pub request_durations: BTreeMap<String, DurationStats>,
    pub read_operations: u64,
    pub write_operations: u64,
    pub storage_operations: BTreeMap<String, u64>,
    pub storage_durations: BTreeMap<String, DurationStats>,
    pub table_operations: BTreeMap<String, u64>,
    pub returned_item_counts: BTreeMap<String, u64>,
    pub ttl_sweeps: u64,
    pub stream_records: u64,
}

#[derive(Debug, Default)]
struct MetricsInner {
    snapshot: MetricsSnapshot,
}

#[derive(Debug, Clone, Default)]
pub struct MetricsRegistry {
    inner: Arc<Mutex<MetricsInner>>,
}

impl MetricsRegistry {
    pub fn record_request(
        &self,
        operation: &str,
        access_mode: Option<OperationAccessMode>,
        status: EventStatus,
        duration_ms: f64,
        error_kind: Option<&str>,
    ) {
        let mut inner = self.inner.lock().expect("metrics mutex poisoned");
        inner.snapshot.total_requests += 1;
        *inner
            .snapshot
            .requests_by_operation
            .entry(operation.to_string())
            .or_default() += 1;
        inner
            .snapshot
            .request_durations
            .entry(operation.to_string())
            .or_default()
            .record(duration_ms);
        match access_mode {
            Some(OperationAccessMode::ReadOnly) => inner.snapshot.read_operations += 1,
            Some(OperationAccessMode::WriteExclusive) => inner.snapshot.write_operations += 1,
            None => {}
        }
        if status == EventStatus::Error {
            *inner
                .snapshot
                .errors_by_operation
                .entry(operation.to_string())
                .or_default() += 1;
            if let Some(error_kind) = error_kind {
                *inner
                    .snapshot
                    .errors_by_error_kind
                    .entry(error_kind.to_string())
                    .or_default() += 1;
            }
        }
    }

    pub fn record_storage(
        &self,
        backend: &str,
        operation: &str,
        status: EventStatus,
        duration_ms: f64,
        error_kind: Option<&str>,
    ) {
        let key = format!("{backend}.{operation}");
        let mut inner = self.inner.lock().expect("metrics mutex poisoned");
        *inner
            .snapshot
            .storage_operations
            .entry(key.clone())
            .or_default() += 1;
        inner
            .snapshot
            .storage_durations
            .entry(key)
            .or_default()
            .record(duration_ms);
        if status == EventStatus::Error
            && let Some(error_kind) = error_kind
        {
            *inner
                .snapshot
                .errors_by_error_kind
                .entry(error_kind.to_string())
                .or_default() += 1;
        }
    }

    pub fn record_table_operation(&self, operation: &str) {
        let mut inner = self.inner.lock().expect("metrics mutex poisoned");
        *inner
            .snapshot
            .table_operations
            .entry(operation.to_string())
            .or_default() += 1;
    }

    pub fn record_returned_items(&self, operation: &str, count: usize) {
        let mut inner = self.inner.lock().expect("metrics mutex poisoned");
        *inner
            .snapshot
            .returned_item_counts
            .entry(operation.to_string())
            .or_default() += count as u64;
    }

    pub fn record_ttl_sweep(&self) {
        let mut inner = self.inner.lock().expect("metrics mutex poisoned");
        inner.snapshot.ttl_sweeps += 1;
    }

    pub fn record_stream_record(&self) {
        let mut inner = self.inner.lock().expect("metrics mutex poisoned");
        inner.snapshot.stream_records += 1;
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        self.inner
            .lock()
            .expect("metrics mutex poisoned")
            .snapshot
            .clone()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthSnapshot {
    pub service: String,
    pub version: String,
    pub uptime_ms: u128,
    pub storage: String,
    pub compatibility: String,
    pub address: Option<String>,
    pub observability: ObservabilityMode,
    pub admin_api: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventsSnapshot {
    pub events: Vec<RustDbEvent>,
}

#[derive(Debug)]
struct ObservabilityInner {
    config: ObservabilityConfig,
    started_at: Instant,
    events: Mutex<EventRingBuffer>,
    metrics: MetricsRegistry,
    jsonl: Mutex<Option<BufWriter<File>>>,
}

#[derive(Debug, Clone)]
pub struct ObservabilityHandle {
    inner: Arc<ObservabilityInner>,
}

impl ObservabilityHandle {
    pub fn new(config: ObservabilityConfig) -> std::io::Result<Self> {
        let jsonl = if let Some(path) = config.log_file.as_ref() {
            let file = OpenOptions::new().create(true).append(true).open(path)?;
            Some(BufWriter::new(file))
        } else {
            None
        };
        Ok(Self {
            inner: Arc::new(ObservabilityInner {
                events: Mutex::new(EventRingBuffer::new(config.event_buffer)),
                metrics: MetricsRegistry::default(),
                started_at: Instant::now(),
                jsonl: Mutex::new(jsonl),
                config,
            }),
        })
    }

    pub fn disabled() -> Self {
        Self::new(ObservabilityConfig::disabled()).expect("disabled observability cannot fail")
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.config.mode != ObservabilityMode::Off
    }

    pub fn mode(&self) -> ObservabilityMode {
        self.inner.config.mode
    }

    pub fn redaction(&self) -> RedactionMode {
        self.inner.config.redaction
    }

    pub fn next_request_id(&self) -> String {
        format!("req_{}", Uuid::new_v4().simple())
    }

    pub fn emit(&self, event: RustDbEvent) {
        if !self.is_enabled() {
            return;
        }
        self.inner
            .events
            .lock()
            .expect("event buffer mutex poisoned")
            .push(event.clone());

        let mut jsonl = self.inner.jsonl.lock().expect("jsonl mutex poisoned");
        if let Some(writer) = jsonl.as_mut()
            && serde_json::to_writer(&mut *writer, &event).is_ok()
        {
            let _ = writer.write_all(b"\n");
            let _ = writer.flush();
        }
    }

    pub fn metrics(&self) -> MetricsRegistry {
        self.inner.metrics.clone()
    }

    pub fn events_snapshot(&self, limit: usize) -> EventsSnapshot {
        EventsSnapshot {
            events: self
                .inner
                .events
                .lock()
                .expect("event buffer mutex poisoned")
                .recent(limit),
        }
    }

    pub fn health_snapshot(
        &self,
        version: impl Into<String>,
        storage: impl Into<String>,
        compatibility: impl Into<String>,
        address: Option<String>,
        admin_api: bool,
    ) -> HealthSnapshot {
        HealthSnapshot {
            service: "rustdb".to_string(),
            version: version.into(),
            uptime_ms: self.inner.started_at.elapsed().as_millis(),
            storage: storage.into(),
            compatibility: compatibility.into(),
            address,
            observability: self.mode(),
            admin_api,
        }
    }
}

pub fn elapsed_ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

pub fn safe_error_kind(value: impl std::fmt::Display) -> String {
    value.to_string()
}

fn now_timestamp() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

pub fn safe_details(values: impl IntoIterator<Item = (impl Into<String>, Value)>) -> Value {
    let mut details = BTreeMap::new();
    for (key, value) in values {
        details.insert(key.into(), value);
    }
    json!(details)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn serializes_event_with_stable_safe_shape() {
        let event = RustDbEvent::new(EventKind::HttpRequestFinished, EventLevel::Info)
            .request_id("req_123")
            .operation("PutItem")
            .table("Users")
            .access_mode(OperationAccessMode::WriteExclusive)
            .status(EventStatus::Ok)
            .http_status(200)
            .duration_ms(1.73)
            .storage("memory")
            .detail("body_bytes", json!(128));

        let value = serde_json::to_value(event).unwrap();
        assert_eq!(value["level"], "INFO");
        assert_eq!(value["kind"], "http_request_finished");
        assert_eq!(value["request_id"], "req_123");
        assert_eq!(value["operation"], "PutItem");
        assert_eq!(value["table"], "Users");
        assert_eq!(value["access_mode"], "WriteExclusive");
        assert_eq!(value["status"], "ok");
        assert_eq!(value["http_status"], 200);
        assert_eq!(value["duration_ms"], 1.73);
        assert_eq!(value["storage"], "memory");
        assert_eq!(value["details"]["body_bytes"], 128);
        assert!(value.get("Authorization").is_none());
        assert!(value.get("Item").is_none());
    }

    #[test]
    fn ring_buffer_keeps_recent_events_only() {
        let mut buffer = EventRingBuffer::new(2);
        buffer.push(RustDbEvent::new(EventKind::ServerStarted, EventLevel::Info).detail("n", 1));
        buffer.push(RustDbEvent::new(EventKind::ServerStarted, EventLevel::Info).detail("n", 2));
        buffer.push(RustDbEvent::new(EventKind::ServerStarted, EventLevel::Info).detail("n", 3));

        let recent = buffer.recent(10);
        assert_eq!(buffer.len(), 2);
        assert_eq!(recent[0].details["n"], 2);
        assert_eq!(recent[1].details["n"], 3);
    }

    #[test]
    fn metrics_registry_tracks_requests_errors_and_storage() {
        let metrics = MetricsRegistry::default();
        metrics.record_request(
            "PutItem",
            Some(OperationAccessMode::WriteExclusive),
            EventStatus::Ok,
            2.0,
            None,
        );
        metrics.record_request(
            "PutItem",
            Some(OperationAccessMode::WriteExclusive),
            EventStatus::Error,
            4.0,
            Some("ValidationException"),
        );
        metrics.record_storage("memory", "put_item", EventStatus::Ok, 1.0, None);
        metrics.record_returned_items("Scan", 3);
        metrics.record_ttl_sweep();
        metrics.record_stream_record();

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.total_requests, 2);
        assert_eq!(snapshot.requests_by_operation["PutItem"], 2);
        assert_eq!(snapshot.errors_by_operation["PutItem"], 1);
        assert_eq!(snapshot.errors_by_error_kind["ValidationException"], 1);
        assert_eq!(snapshot.write_operations, 2);
        assert_eq!(snapshot.request_durations["PutItem"].count, 2);
        assert_eq!(snapshot.request_durations["PutItem"].mean_ms(), 3.0);
        assert_eq!(snapshot.storage_operations["memory.put_item"], 1);
        assert_eq!(snapshot.returned_item_counts["Scan"], 3);
        assert_eq!(snapshot.ttl_sweeps, 1);
        assert_eq!(snapshot.stream_records, 1);
    }

    #[test]
    fn disabled_handle_drops_events() {
        let handle = ObservabilityHandle::disabled();
        handle.emit(RustDbEvent::new(EventKind::ServerStarted, EventLevel::Info));
        assert!(handle.events_snapshot(10).events.is_empty());
    }
}
