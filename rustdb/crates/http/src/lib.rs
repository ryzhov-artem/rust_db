use std::net::SocketAddr;
use std::str;
use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::get;
use rustdb_engine::{AccessMode, Engine, request_access_mode};
use rustdb_observability::{
    EventKind, EventLevel, EventStatus, ObservabilityHandle, OperationAccessMode, RustDbEvent,
    elapsed_ms,
};
use rustdb_protocol::{
    ErrorKind, OperationName, ProtocolError, Target, decode_request, encode_response,
};
use rustdb_storage::Storage;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock};
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

const DYNAMODB_JSON_CONTENT_TYPE: &str = "application/x-amz-json-1.0";
const JSON_CONTENT_TYPE: &str = "application/json";
const X_AMZ_TARGET: &str = "x-amz-target";
const X_AMZ_DATE: &str = "x-amz-date";
const DEFAULT_SERVICE_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompatMode {
    AwsSdk,
    FastTests,
}

impl CompatMode {
    pub fn from_name(value: &str) -> Option<Self> {
        match value {
            "aws-sdk" | "strict" => Some(Self::AwsSdk),
            "fast-tests" | "relaxed" => Some(Self::FastTests),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct HttpConfig {
    pub compat: CompatMode,
    pub observability: ObservabilityHandle,
    pub admin_api: bool,
    pub service_version: String,
    pub storage: String,
    pub address: Option<String>,
    pub sqlite_row_checksums: String,
}

impl HttpConfig {
    pub fn new(compat: CompatMode) -> Self {
        Self {
            compat,
            ..Self::aws_sdk()
        }
    }

    pub fn aws_sdk() -> Self {
        Self {
            compat: CompatMode::AwsSdk,
            observability: ObservabilityHandle::disabled(),
            admin_api: false,
            service_version: DEFAULT_SERVICE_VERSION.to_string(),
            storage: "memory".to_string(),
            address: None,
            sqlite_row_checksums: "none".to_string(),
        }
    }

    pub fn fast_tests() -> Self {
        Self::new(CompatMode::FastTests)
    }

    pub fn with_observability(mut self, observability: ObservabilityHandle) -> Self {
        self.observability = observability;
        self
    }

    pub fn with_admin_api(mut self, admin_api: bool) -> Self {
        self.admin_api = admin_api;
        self
    }

    pub fn with_runtime_metadata(
        mut self,
        service_version: impl Into<String>,
        storage: impl Into<String>,
        address: Option<String>,
    ) -> Self {
        self.service_version = service_version.into();
        self.storage = storage.into();
        self.address = address;
        self
    }

    pub fn with_sqlite_row_checksums(mut self, sqlite_row_checksums: impl Into<String>) -> Self {
        self.sqlite_row_checksums = sqlite_row_checksums.into();
        self
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self::aws_sdk()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequestHead {
    pub target: Option<String>,
    pub content_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedTarget {
    pub target: Target,
}

pub fn route_target(head: &HttpRequestHead) -> Result<RoutedTarget, OperationName> {
    let target = head
        .target
        .as_deref()
        .map(Target::parse)
        .ok_or_else(|| OperationName::Unknown(String::new()))?;

    match target.operation {
        OperationName::Unknown(_) => Err(target.operation),
        _ => Ok(RoutedTarget { target }),
    }
}

struct AppState<S> {
    engine: Arc<RwLock<Engine<S>>>,
    config: HttpConfig,
}

struct SerialAppState<S> {
    engine: Arc<Mutex<Engine<S>>>,
    config: HttpConfig,
}

impl<S> Clone for AppState<S> {
    fn clone(&self) -> Self {
        Self {
            engine: Arc::clone(&self.engine),
            config: self.config.clone(),
        }
    }
}

impl<S> Clone for SerialAppState<S> {
    fn clone(&self) -> Self {
        Self {
            engine: Arc::clone(&self.engine),
            config: self.config.clone(),
        }
    }
}

pub fn router<S>(engine: Engine<S>, config: HttpConfig) -> Router
where
    S: Storage + Send + Sync + 'static,
{
    let admin_api = config.admin_api;
    let state = AppState {
        engine: Arc::new(RwLock::new(engine)),
        config,
    };

    let router = Router::new()
        .route("/", get(health).post(dynamodb).options(preflight))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
                .allow_headers(Any),
        )
        .layer(TraceLayer::new_for_http());

    let router = if admin_api {
        router
            .route("/_rustdb/admin/health", get(admin_health))
            .route("/_rustdb/admin/metrics", get(admin_metrics))
            .route("/_rustdb/admin/checksum", get(admin_checksum))
            .route("/_rustdb/admin/events", get(admin_events))
    } else {
        router
    };

    router.with_state(state)
}

pub fn serial_router<S>(engine: Engine<S>, config: HttpConfig) -> Router
where
    S: Storage + Send + 'static,
{
    let admin_api = config.admin_api;
    let state = SerialAppState {
        engine: Arc::new(Mutex::new(engine)),
        config,
    };

    let router = Router::new()
        .route("/", get(health).post(dynamodb_serial).options(preflight))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
                .allow_headers(Any),
        )
        .layer(TraceLayer::new_for_http());

    let router = if admin_api {
        router
            .route("/_rustdb/admin/health", get(admin_health_serial))
            .route("/_rustdb/admin/metrics", get(admin_metrics_serial))
            .route("/_rustdb/admin/checksum", get(admin_checksum_serial))
            .route("/_rustdb/admin/events", get(admin_events_serial))
    } else {
        router
    };

    router.with_state(state)
}

pub async fn serve<S>(
    listener: TcpListener,
    engine: Engine<S>,
    config: HttpConfig,
) -> std::io::Result<()>
where
    S: Storage + Send + Sync + 'static,
{
    axum::serve(listener, router(engine, config)).await
}

pub async fn serve_serial<S>(
    listener: TcpListener,
    engine: Engine<S>,
    config: HttpConfig,
) -> std::io::Result<()>
where
    S: Storage + Send + 'static,
{
    axum::serve(listener, serial_router(engine, config)).await
}

async fn health() -> HttpResponse {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(JSON_CONTENT_TYPE));
    (
        StatusCode::OK,
        headers,
        r#"{"status":"ok","service":"rustdb"}"#,
    )
        .into_response()
}

async fn preflight() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn admin_health<S>(State(state): State<AppState<S>>) -> HttpResponse {
    admin_health_response(&state.config)
}

async fn admin_metrics<S>(State(state): State<AppState<S>>) -> HttpResponse {
    admin_metrics_response(&state.config)
}

async fn admin_checksum<S>(State(state): State<AppState<S>>) -> HttpResponse {
    admin_json_response(checksum_status_json(&state.config))
}

async fn admin_events<S>(
    State(state): State<AppState<S>>,
    Query(query): Query<std::collections::BTreeMap<String, String>>,
) -> HttpResponse {
    admin_events_response(&state.config, &query)
}

async fn admin_health_serial<S>(State(state): State<SerialAppState<S>>) -> HttpResponse {
    admin_health_response(&state.config)
}

async fn admin_metrics_serial<S>(State(state): State<SerialAppState<S>>) -> HttpResponse {
    admin_metrics_response(&state.config)
}

async fn admin_checksum_serial<S>(State(state): State<SerialAppState<S>>) -> HttpResponse {
    admin_json_response(checksum_status_json(&state.config))
}

async fn admin_events_serial<S>(
    State(state): State<SerialAppState<S>>,
    Query(query): Query<std::collections::BTreeMap<String, String>>,
) -> HttpResponse {
    admin_events_response(&state.config, &query)
}

fn admin_health_response(config: &HttpConfig) -> HttpResponse {
    let mut value = serde_json::to_value(config.observability.health_snapshot(
        config.service_version.clone(),
        config.storage.clone(),
        compat_name(config.compat).to_string(),
        config.address.clone(),
        config.admin_api,
    ))
    .unwrap_or_else(|_| json!({}));
    if let Value::Object(map) = &mut value {
        map.insert("checksum".to_string(), checksum_status_json(config));
    }
    admin_json_response(value)
}

fn admin_metrics_response(config: &HttpConfig) -> HttpResponse {
    let mut value = serde_json::to_value(config.observability.metrics().snapshot())
        .unwrap_or_else(|_| json!({}));
    if let Value::Object(map) = &mut value {
        map.insert("checksum".to_string(), checksum_metrics_json(config));
    }
    admin_json_response(value)
}

fn checksum_status_json(config: &HttpConfig) -> Value {
    json!({
        "algorithm": "crc32c",
        "backend": rustdb_checksum::backend_name(),
        "sqlite_row_checksums": config.sqlite_row_checksums,
    })
}

fn checksum_metrics_json(config: &HttpConfig) -> Value {
    json!({
        "algorithm": "crc32c",
        "backend": rustdb_checksum::backend_name(),
        "verifications_total": 0,
        "mismatches_total": 0,
        "bytes_checked_total": 0,
        "snapshot_checksum_validations_total": 0,
        "snapshot_checksum_failures_total": 0,
        "sqlite_row_checksum_enabled_databases_total": if config.sqlite_row_checksums == "crc32c" { 1 } else { 0 },
    })
}

fn admin_events_response(
    config: &HttpConfig,
    query: &std::collections::BTreeMap<String, String>,
) -> HttpResponse {
    let limit = query
        .get("limit")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(100);
    admin_json_response(config.observability.events_snapshot(limit))
}

async fn dynamodb<S>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
    body: Bytes,
) -> HttpResponse
where
    S: Storage + Send + 'static,
{
    let request_id = state.config.observability.next_request_id();
    let started = Instant::now();
    let operation_hint = operation_hint(&headers);
    let body_size = body.len();
    let content_type = optional_header_to_string(&headers, CONTENT_TYPE.as_str());
    emit_http_started(
        &state.config,
        &request_id,
        operation_hint.as_deref(),
        content_type.as_deref(),
        body_size,
    );

    let (operation, request) = match decode_http_request(&headers, &body, &state.config) {
        Ok(value) => value,
        Err(error) => {
            let status = error.status_code();
            emit_decode_failed(
                &state.config,
                &request_id,
                operation_hint.as_deref(),
                &error,
            );
            let (response, response_size) = error_response_with_size(error.clone());
            emit_http_finished(
                &state.config,
                &request_id,
                operation_hint.as_deref().unwrap_or("Unknown"),
                None,
                EventStatus::Error,
                status,
                elapsed_ms(started),
                response_size,
                Some(error.kind.aws_name()),
            );
            return response;
        }
    };

    let access_mode = request_access_mode(&request);
    let response = match request_access_mode(&request) {
        AccessMode::ReadOnly => state.engine.read().await.execute_read_observed(
            request,
            &state.config.observability,
            &request_id,
        ),
        AccessMode::WriteExclusive => state.engine.write().await.execute_write_observed(
            request,
            &state.config.observability,
            &request_id,
        ),
    };

    match response {
        rustdb_protocol::Response::Error(error) => {
            let status = error.status_code();
            let (response, response_size) = error_response_with_size(error.clone());
            emit_http_finished(
                &state.config,
                &request_id,
                operation_label(&operation),
                Some(access_mode),
                EventStatus::Error,
                status,
                elapsed_ms(started),
                response_size,
                Some(error.kind.aws_name()),
            );
            response
        }
        response => {
            let (response, response_size) =
                json_response_with_size(StatusCode::OK, encode_response(&operation, &response));
            emit_http_finished(
                &state.config,
                &request_id,
                operation_label(&operation),
                Some(access_mode),
                EventStatus::Ok,
                200,
                elapsed_ms(started),
                response_size,
                None,
            );
            response
        }
    }
}

async fn dynamodb_serial<S>(
    State(state): State<SerialAppState<S>>,
    headers: HeaderMap,
    body: Bytes,
) -> HttpResponse
where
    S: Storage + Send + 'static,
{
    let request_id = state.config.observability.next_request_id();
    let started = Instant::now();
    let operation_hint = operation_hint(&headers);
    let body_size = body.len();
    let content_type = optional_header_to_string(&headers, CONTENT_TYPE.as_str());
    emit_http_started(
        &state.config,
        &request_id,
        operation_hint.as_deref(),
        content_type.as_deref(),
        body_size,
    );

    let (operation, request) = match decode_http_request(&headers, &body, &state.config) {
        Ok(value) => value,
        Err(error) => {
            let status = error.status_code();
            emit_decode_failed(
                &state.config,
                &request_id,
                operation_hint.as_deref(),
                &error,
            );
            let (response, response_size) = error_response_with_size(error.clone());
            emit_http_finished(
                &state.config,
                &request_id,
                operation_hint.as_deref().unwrap_or("Unknown"),
                None,
                EventStatus::Error,
                status,
                elapsed_ms(started),
                response_size,
                Some(error.kind.aws_name()),
            );
            return response;
        }
    };

    let access_mode = request_access_mode(&request);
    let response = match access_mode {
        AccessMode::ReadOnly => state.engine.lock().await.execute_read_observed(
            request,
            &state.config.observability,
            &request_id,
        ),
        AccessMode::WriteExclusive => state.engine.lock().await.execute_write_observed(
            request,
            &state.config.observability,
            &request_id,
        ),
    };

    match response {
        rustdb_protocol::Response::Error(error) => {
            let status = error.status_code();
            let (response, response_size) = error_response_with_size(error.clone());
            emit_http_finished(
                &state.config,
                &request_id,
                operation_label(&operation),
                Some(access_mode),
                EventStatus::Error,
                status,
                elapsed_ms(started),
                response_size,
                Some(error.kind.aws_name()),
            );
            response
        }
        response => {
            let (response, response_size) =
                json_response_with_size(StatusCode::OK, encode_response(&operation, &response));
            emit_http_finished(
                &state.config,
                &request_id,
                operation_label(&operation),
                Some(access_mode),
                EventStatus::Ok,
                200,
                elapsed_ms(started),
                response_size,
                None,
            );
            response
        }
    }
}

fn decode_http_request(
    headers: &HeaderMap,
    body: &[u8],
    config: &HttpConfig,
) -> Result<(OperationName, rustdb_protocol::Request), ProtocolError> {
    let operation = validate_request_head(headers, config)?;
    let body = str::from_utf8(body).map_err(|error| {
        ProtocolError::new(
            ErrorKind::SerializationException,
            format!("Request body must be UTF-8 JSON: {error}"),
        )
    })?;
    let request = decode_request(&operation, body)?;
    Ok((operation, request))
}

fn validate_request_head(
    headers: &HeaderMap,
    config: &HttpConfig,
) -> Result<OperationName, ProtocolError> {
    validate_content_type(headers)?;
    validate_sigv4_shape(headers, config.compat)?;
    operation_from_headers(headers)
}

fn validate_content_type(headers: &HeaderMap) -> Result<(), ProtocolError> {
    let Some(value) = headers.get(CONTENT_TYPE) else {
        return Err(ProtocolError::new(
            ErrorKind::SerializationException,
            "Missing Content-Type header",
        ));
    };

    let value = value.to_str().map_err(|error| {
        ProtocolError::new(
            ErrorKind::SerializationException,
            format!("Invalid Content-Type header: {error}"),
        )
    })?;

    let media_type = value.split(';').next().unwrap_or("").trim();
    if media_type.eq_ignore_ascii_case(DYNAMODB_JSON_CONTENT_TYPE)
        || media_type.eq_ignore_ascii_case(JSON_CONTENT_TYPE)
    {
        return Ok(());
    }

    Err(ProtocolError::new(
        ErrorKind::SerializationException,
        format!("Unsupported Content-Type header: {value}"),
    ))
}

fn validate_sigv4_shape(headers: &HeaderMap, compat: CompatMode) -> Result<(), ProtocolError> {
    if compat == CompatMode::FastTests {
        return Ok(());
    }

    let authorization = header_to_str(headers, AUTHORIZATION.as_str(), "Authorization")?;
    if !authorization.starts_with("AWS4-HMAC-SHA256 ") {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            "Authorization header must use AWS4-HMAC-SHA256",
        ));
    }

    for required in ["Credential=", "SignedHeaders=", "Signature="] {
        if !authorization.contains(required) {
            return Err(ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Authorization header is missing {required}"),
            ));
        }
    }

    let date = header_to_str(headers, X_AMZ_DATE, "X-Amz-Date")?;
    if date.trim().is_empty() {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            "X-Amz-Date header must not be empty",
        ));
    }

    Ok(())
}

fn operation_from_headers(headers: &HeaderMap) -> Result<OperationName, ProtocolError> {
    let target = header_to_str(headers, X_AMZ_TARGET, "X-Amz-Target")?;
    let target = Target::parse(target);

    match target.operation {
        OperationName::Unknown(name) => Err(ProtocolError::new(
            ErrorKind::UnknownOperationException,
            format!("Unknown operation: {name}"),
        )),
        operation => Ok(operation),
    }
}

fn header_to_str<'a>(
    headers: &'a HeaderMap,
    name: &str,
    display_name: &str,
) -> Result<&'a str, ProtocolError> {
    let Some(value) = headers.get(name) else {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Missing {display_name} header"),
        ));
    };

    value.to_str().map_err(|error| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Invalid {display_name} header: {error}"),
        )
    })
}

fn json_response_with_size(status: StatusCode, value: serde_json::Value) -> (HttpResponse, usize) {
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(DYNAMODB_JSON_CONTENT_TYPE),
    );
    let body = value.to_string();
    let body_size = body.len();
    ((status, headers, body).into_response(), body_size)
}

fn error_response_with_size(error: ProtocolError) -> (HttpResponse, usize) {
    let status =
        StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json_response_with_size(status, error.to_json_value())
}

fn admin_json_response(value: impl serde::Serialize) -> HttpResponse {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(JSON_CONTENT_TYPE));
    match serde_json::to_string(&value) {
        Ok(body) => (StatusCode::OK, headers, body).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            headers,
            serde_json::json!({
                "error": "serialization_failed",
                "message": error.to_string()
            })
            .to_string(),
        )
            .into_response(),
    }
}

fn emit_http_started(
    config: &HttpConfig,
    request_id: &str,
    operation: Option<&str>,
    content_type: Option<&str>,
    body_size: usize,
) {
    let mut event = RustDbEvent::new(EventKind::HttpRequestStarted, EventLevel::Info)
        .request_id(request_id)
        .detail("request_body_bytes", body_size);
    if let Some(operation) = operation {
        event = event.operation(operation);
    }
    if let Some(content_type) = content_type {
        event = event.detail("content_type", content_type);
    }
    config.observability.emit(event);
}

#[allow(clippy::too_many_arguments)]
fn emit_http_finished(
    config: &HttpConfig,
    request_id: &str,
    operation: &str,
    access_mode: Option<AccessMode>,
    status: EventStatus,
    http_status: u16,
    duration_ms: f64,
    response_size: usize,
    error_kind: Option<&str>,
) {
    let access_mode = access_mode.map(observability_access_mode);
    let mut event = RustDbEvent::new(EventKind::HttpRequestFinished, EventLevel::Info)
        .request_id(request_id)
        .operation(operation)
        .status(status)
        .http_status(http_status)
        .duration_ms(duration_ms)
        .storage(config.storage.clone())
        .detail("response_body_bytes", response_size);
    if let Some(access_mode) = access_mode {
        event = event.access_mode(access_mode);
    }
    if let Some(error_kind) = error_kind {
        event = event.detail("error_kind", error_kind);
    }
    config.observability.emit(event);
    config.observability.metrics().record_request(
        operation,
        access_mode,
        status,
        duration_ms,
        error_kind,
    );
}

fn emit_decode_failed(
    config: &HttpConfig,
    request_id: &str,
    operation: Option<&str>,
    error: &ProtocolError,
) {
    let mut event = RustDbEvent::new(EventKind::HttpRequestDecodeFailed, EventLevel::Warn)
        .request_id(request_id)
        .status(EventStatus::Error)
        .http_status(error.status_code())
        .detail("error_kind", error.kind.aws_name());
    if let Some(operation) = operation {
        event = event.operation(operation);
    }
    config.observability.emit(event);
}

fn operation_hint(headers: &HeaderMap) -> Option<String> {
    headers
        .get(X_AMZ_TARGET)
        .and_then(|value| value.to_str().ok())
        .map(Target::parse)
        .map(|target| operation_label(&target.operation).to_string())
}

fn operation_label(operation: &OperationName) -> &str {
    match operation {
        OperationName::CreateTable => "CreateTable",
        OperationName::DescribeTable => "DescribeTable",
        OperationName::ListTables => "ListTables",
        OperationName::DeleteTable => "DeleteTable",
        OperationName::PutItem => "PutItem",
        OperationName::GetItem => "GetItem",
        OperationName::DeleteItem => "DeleteItem",
        OperationName::Scan => "Scan",
        OperationName::Query => "Query",
        OperationName::UpdateItem => "UpdateItem",
        OperationName::BatchGetItem => "BatchGetItem",
        OperationName::BatchWriteItem => "BatchWriteItem",
        OperationName::TransactGetItems => "TransactGetItems",
        OperationName::TransactWriteItems => "TransactWriteItems",
        OperationName::ListStreams => "ListStreams",
        OperationName::DescribeStream => "DescribeStream",
        OperationName::GetShardIterator => "GetShardIterator",
        OperationName::GetRecords => "GetRecords",
        OperationName::UpdateTimeToLive => "UpdateTimeToLive",
        OperationName::DescribeTimeToLive => "DescribeTimeToLive",
        OperationName::SweepTimeToLive => "SweepTimeToLive",
        OperationName::ResetDatabase => "ResetDatabase",
        OperationName::SnapshotDatabase => "SnapshotDatabase",
        OperationName::RestoreSnapshot => "RestoreSnapshot",
        OperationName::SeedTable => "SeedTable",
        OperationName::ExecuteStatement => "ExecuteStatement",
        OperationName::Unknown(value) => value,
    }
}

fn optional_header_to_string(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned)
}

fn observability_access_mode(access_mode: AccessMode) -> OperationAccessMode {
    match access_mode {
        AccessMode::ReadOnly => OperationAccessMode::ReadOnly,
        AccessMode::WriteExclusive => OperationAccessMode::WriteExclusive,
    }
}

fn compat_name(compat: CompatMode) -> &'static str {
    match compat {
        CompatMode::AwsSdk => "aws-sdk",
        CompatMode::FastTests => "fast-tests",
    }
}

pub fn local_addr(host: &str, port: u16) -> Result<SocketAddr, std::net::AddrParseError> {
    format!("{host}:{port}").parse()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration as StdDuration, Instant};

    use rustdb_protocol::{
        AttributeMap, AttributeValue, ErrorKind, Key, KeySchema, KeyType, ProtocolError,
        TableDefinition,
    };
    use rustdb_storage::{OperationResult, ReadPage, SortKeyCondition, Storage, StorageResult};
    use rustdb_storage_memory::MemoryStorage;
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::task::JoinHandle;
    use tokio::time::{Duration, timeout};

    use super::*;

    const AUTHORIZATION_VALUE: &str = concat!(
        "AWS4-HMAC-SHA256 ",
        "Credential=test/20260606/us-east-1/dynamodb/aws4_request, ",
        "SignedHeaders=content-type;host;x-amz-date;x-amz-target, ",
        "Signature=0123456789abcdef"
    );
    static LOCK_BEHAVIOR_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn raw_http_tier1_round_trip() {
        let (addr, server) = spawn_server(HttpConfig::aws_sdk()).await;

        let response = post(&addr, "ListTables", "{}", DYNAMODB_JSON_CONTENT_TYPE, true).await;
        assert_eq!(response.status, 200);
        assert_dynamodb_content_type(&response);
        assert_eq!(response.json()["TableNames"], json!([]));

        let response = post(
            &addr,
            "CreateTable",
            &json!({
                "TableName": "Users",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["Table"]["TableName"], "Users");

        let response = post(
            &addr,
            "PutItem",
            &json!({
                "TableName": "Users",
                "Item": {
                    "pk": {"S": "u#1"},
                    "name": {"S": "Ada"}
                }
            })
            .to_string(),
            JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json(), json!({}));

        let response = post(
            &addr,
            "GetItem",
            &json!({
                "TableName": "Users",
                "Key": {"pk": {"S": "u#1"}}
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["Item"]["name"], json!({"S": "Ada"}));

        let response = post(
            &addr,
            "PutItem",
            &json!({
                "TableName": "Users",
                "Item": {
                    "pk": {"S": "u#1"},
                    "name": {"S": "Ada"}
                },
                "ConditionExpression": "attribute_not_exists(pk)"
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 400);
        assert_eq!(
            response.json()["__type"],
            "com.amazon.coral.service#ConditionalCheckFailedException"
        );

        let response = post(
            &addr,
            "UpdateItem",
            &json!({
                "TableName": "Users",
                "Key": {"pk": {"S": "u#1"}},
                "UpdateExpression": "SET visits = if_not_exists(visits, :zero) + :inc, profile.city = :city",
                "ExpressionAttributeValues": {
                    ":zero": {"N": "0"},
                    ":inc": {"N": "2"},
                    ":city": {"S": "Paris"}
                },
                "ReturnValues": "UPDATED_NEW"
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["Attributes"]["visits"], json!({"N": "2"}));
        assert_eq!(
            response.json()["Attributes"]["profile"]["M"]["city"],
            json!({"S": "Paris"})
        );

        let response = post(
            &addr,
            "Query",
            &json!({
                "TableName": "Users",
                "KeyConditionExpression": "pk = :pk",
                "ExpressionAttributeValues": {
                    ":pk": {"S": "u#1"}
                }
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["Count"], 1);
        assert_eq!(response.json()["Items"][0]["name"], json!({"S": "Ada"}));

        let response = post(
            &addr,
            "Scan",
            &json!({
                "TableName": "Users",
                "ProjectionExpression": "pk"
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["Count"], 1);
        assert_eq!(response.json()["Items"][0], json!({"pk": {"S": "u#1"}}));

        let response = post(
            &addr,
            "Query",
            &json!({
                "TableName": "Users",
                "KeyConditionExpression": "pk = :pk",
                "ExpressionAttributeValues": {
                    ":pk": {"S": "u#1"}
                },
                "Select": "COUNT"
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["Count"], 1);
        assert!(response.json().get("Items").is_none());

        server.abort();
    }

    #[tokio::test]
    async fn raw_http_batch_and_transaction_round_trip() {
        let (addr, server) = spawn_server(HttpConfig::aws_sdk()).await;

        let response = post(
            &addr,
            "CreateTable",
            &json!({
                "TableName": "Users",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);

        let response = post(
            &addr,
            "BatchWriteItem",
            &json!({
                "RequestItems": {
                    "Users": [
                        {
                            "PutRequest": {
                                "Item": {
                                    "pk": {"S": "u#1"},
                                    "name": {"S": "Ada"},
                                    "visits": {"N": "1"},
                                    "hidden": {"S": "secret"}
                                }
                            }
                        },
                        {
                            "PutRequest": {
                                "Item": {
                                    "pk": {"S": "u#2"},
                                    "name": {"S": "Byron"}
                                }
                            }
                        }
                    ]
                }
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["UnprocessedItems"], json!({}));

        let response = post(
            &addr,
            "BatchGetItem",
            &json!({
                "RequestItems": {
                    "Users": {
                        "Keys": [
                            {"pk": {"S": "u#1"}},
                            {"pk": {"S": "u#2"}}
                        ],
                        "ProjectionExpression": "pk, name"
                    }
                }
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(
            response.json()["Responses"]["Users"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            response.json()["Responses"]["Users"][0]["name"],
            json!({"S": "Ada"})
        );
        assert!(
            response.json()["Responses"]["Users"][0]
                .get("hidden")
                .is_none()
        );

        let response = post(
            &addr,
            "TransactGetItems",
            &json!({
                "TransactItems": [
                    {
                        "Get": {
                            "TableName": "Users",
                            "Key": {"pk": {"S": "u#1"}},
                            "ProjectionExpression": "name"
                        }
                    },
                    {
                        "Get": {
                            "TableName": "Users",
                            "Key": {"pk": {"S": "u#missing"}}
                        }
                    }
                ]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(
            response.json()["Responses"][0]["Item"]["name"],
            json!({"S": "Ada"})
        );
        assert_eq!(response.json()["Responses"][1], json!({}));

        let response = post(
            &addr,
            "TransactWriteItems",
            &json!({
                "TransactItems": [
                    {
                        "Update": {
                            "TableName": "Users",
                            "Key": {"pk": {"S": "u#1"}},
                            "UpdateExpression": "SET visits = visits + :inc",
                            "ExpressionAttributeValues": {
                                ":inc": {"N": "2"}
                            }
                        }
                    },
                    {
                        "Delete": {
                            "TableName": "Users",
                            "Key": {"pk": {"S": "u#2"}},
                            "ConditionExpression": "attribute_exists(pk)"
                        }
                    },
                    {
                        "Put": {
                            "TableName": "Users",
                            "Item": {
                                "pk": {"S": "u#3"},
                                "name": {"S": "Curry"}
                            },
                            "ConditionExpression": "attribute_not_exists(pk)"
                        }
                    }
                ]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json(), json!({}));

        let response = post(
            &addr,
            "TransactWriteItems",
            &json!({
                "TransactItems": [
                    {
                        "Put": {
                            "TableName": "Users",
                            "Item": {"pk": {"S": "u#4"}}
                        }
                    },
                    {
                        "ConditionCheck": {
                            "TableName": "Users",
                            "Key": {"pk": {"S": "u#1"}},
                            "ConditionExpression": "attribute_not_exists(pk)"
                        }
                    }
                ]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 400);
        assert_eq!(
            response.json()["__type"],
            "com.amazon.coral.service#TransactionCanceledException"
        );
        assert_eq!(
            response.json()["CancellationReasons"][1]["Code"],
            "ConditionalCheckFailed"
        );

        let response = post(
            &addr,
            "GetItem",
            &json!({
                "TableName": "Users",
                "Key": {"pk": {"S": "u#4"}}
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json(), json!({}));

        server.abort();
    }

    #[tokio::test]
    async fn raw_http_streams_ttl_and_utility_round_trip() {
        let (addr, server) = spawn_server(HttpConfig::aws_sdk()).await;

        let response = post(
            &addr,
            "CreateTable",
            &json!({
                "TableName": "Users",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);

        let response = post(
            &addr,
            "UpdateTimeToLive",
            &json!({
                "TableName": "Users",
                "TimeToLiveSpecification": {
                    "AttributeName": "expires_at",
                    "Enabled": true
                }
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(
            response.json()["TimeToLiveDescription"]["TimeToLiveStatus"],
            "ENABLED"
        );

        let response = post(
            &addr,
            "SeedTable",
            &json!({
                "TableName": "Users",
                "Items": [{
                    "pk": {"S": "u#1"},
                    "expires_at": {"N": "10"}
                }]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["AffectedCount"], 1);

        let response = post_streams(
            &addr,
            "ListStreams",
            &json!({"TableName": "Users"}).to_string(),
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        let stream_arn = response.json()["Streams"][0]["StreamArn"]
            .as_str()
            .unwrap()
            .to_string();

        let response = post_streams(
            &addr,
            "GetShardIterator",
            &json!({
                "StreamArn": stream_arn,
                "ShardId": "shard-000000000000",
                "ShardIteratorType": "TRIM_HORIZON"
            })
            .to_string(),
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        let iterator = response.json()["ShardIterator"]
            .as_str()
            .unwrap()
            .to_string();

        let response = post_streams(
            &addr,
            "GetRecords",
            &json!({"ShardIterator": iterator}).to_string(),
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["Records"][0]["eventName"], "INSERT");

        let response = post(
            &addr,
            "SweepTimeToLive",
            &json!({"NowEpochSeconds": 20}).to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["AffectedCount"], 1);

        server.abort();
    }

    #[tokio::test]
    async fn strict_mode_rejects_missing_auth_but_fast_tests_allows_it() {
        let (addr, server) = spawn_server(HttpConfig::aws_sdk()).await;
        let response = post(&addr, "ListTables", "{}", DYNAMODB_JSON_CONTENT_TYPE, false).await;
        assert_eq!(response.status, 400);
        assert_dynamodb_content_type(&response);
        assert_eq!(
            response.json()["__type"],
            "com.amazon.coral.service#ValidationException"
        );
        server.abort();

        let (addr, server) = spawn_server(HttpConfig::fast_tests()).await;
        let response = post(&addr, "ListTables", "{}", DYNAMODB_JSON_CONTENT_TYPE, false).await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["TableNames"], json!([]));
        server.abort();
    }

    #[tokio::test]
    async fn health_and_preflight_routes_are_available() {
        let (addr, server) = spawn_server(HttpConfig::fast_tests()).await;

        let response = raw_request(
            &addr,
            &format!("GET / HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert_eq!(response.status, 200);
        assert_eq!(
            response.headers.get("content-type").map(String::as_str),
            Some(JSON_CONTENT_TYPE)
        );
        assert_eq!(response.json()["status"], "ok");

        let response = raw_request(
            &addr,
            &format!(
                "OPTIONS / HTTP/1.1\r\nHost: {addr}\r\nOrigin: http://localhost\r\nAccess-Control-Request-Method: POST\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(matches!(response.status, 200 | 204));

        server.abort();
    }

    #[tokio::test]
    async fn admin_api_is_disabled_by_default() {
        let (addr, server) = spawn_server(HttpConfig::fast_tests()).await;

        let response = get(&addr, "/_rustdb/admin/health").await;
        assert_eq!(response.status, 404);

        server.abort();
    }

    #[tokio::test]
    async fn admin_api_returns_metrics_events_and_redacts_request_values() {
        let observability = ObservabilityHandle::new(rustdb_observability::ObservabilityConfig {
            mode: rustdb_observability::ObservabilityMode::Basic,
            event_buffer: 100,
            log_file: None,
            redaction: rustdb_observability::RedactionMode::Safe,
        })
        .unwrap();
        let config = HttpConfig::fast_tests()
            .with_observability(observability)
            .with_admin_api(true)
            .with_runtime_metadata("test-version", "memory", None)
            .with_sqlite_row_checksums("crc32c");
        let (addr, server) = spawn_server(config).await;

        let response = get(&addr, "/_rustdb/admin/health").await;
        assert_eq!(response.status, 200);
        assert_eq!(
            response.headers.get("content-type").map(String::as_str),
            Some(JSON_CONTENT_TYPE)
        );
        assert_eq!(response.json()["version"], "test-version");
        assert_eq!(response.json()["storage"], "memory");
        assert_eq!(response.json()["admin_api"], true);
        assert_eq!(response.json()["checksum"]["algorithm"], "crc32c");
        assert_eq!(
            response.json()["checksum"]["backend"],
            rustdb_checksum::backend_name()
        );
        assert_eq!(
            response.json()["checksum"]["sqlite_row_checksums"],
            "crc32c"
        );

        let response = post(
            &addr,
            "CreateTable",
            &json!({
                "TableName": "Users",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);

        let response = post(
            &addr,
            "PutItem",
            &json!({
                "TableName": "Users",
                "Item": {
                    "pk": {"S": "user#private"},
                    "name": {"S": "AdaSecretValue"}
                }
            })
            .to_string(),
            DYNAMODB_JSON_CONTENT_TYPE,
            true,
        )
        .await;
        assert_eq!(response.status, 200);

        let metrics = get(&addr, "/_rustdb/admin/metrics").await;
        assert_eq!(metrics.status, 200);
        assert_eq!(metrics.json()["total_requests"], 2);
        assert_eq!(metrics.json()["requests_by_operation"]["PutItem"], 1);
        assert_eq!(metrics.json()["checksum"]["algorithm"], "crc32c");
        assert_eq!(
            metrics.json()["checksum"]["sqlite_row_checksum_enabled_databases_total"],
            1
        );

        let checksum = get(&addr, "/_rustdb/admin/checksum").await;
        assert_eq!(checksum.status, 200);
        assert_eq!(checksum.json()["algorithm"], "crc32c");
        assert_eq!(checksum.json()["backend"], rustdb_checksum::backend_name());
        assert_eq!(checksum.json()["sqlite_row_checksums"], "crc32c");

        let events = get(&addr, "/_rustdb/admin/events?limit=100").await;
        assert_eq!(events.status, 200);
        let event_text = events.body;
        assert!(event_text.contains("http_request_started"));
        assert!(event_text.contains("http_request_finished"));
        assert!(event_text.contains("PutItem"));
        assert!(!event_text.contains(AUTHORIZATION_VALUE));
        assert!(!event_text.contains("AdaSecretValue"));
        assert!(!event_text.contains("user#private"));

        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn read_only_requests_share_the_http_read_lock() {
        let _guard = LOCK_BEHAVIOR_TEST_LOCK.lock().await;
        let storage = ConcurrentReadStorage::new();
        let observed = Arc::clone(&storage.observed);
        let (addr, server) = spawn_server_with_storage(storage, HttpConfig::fast_tests()).await;
        let body = json!({"TableName": "Users", "Key": {"pk": {"S": "user#1"}}}).to_string();

        let first = tokio::spawn({
            let body = body.clone();
            async move { post(&addr, "GetItem", &body, DYNAMODB_JSON_CONTENT_TYPE, false).await }
        });
        let second = tokio::spawn(async move {
            post(&addr, "GetItem", &body, DYNAMODB_JSON_CONTENT_TYPE, false).await
        });
        let (first, second) = timeout(Duration::from_secs(6), async {
            tokio::join!(first, second)
        })
        .await
        .unwrap();
        let first = first.unwrap();
        let second = second.unwrap();

        assert_eq!(first.status, 200);
        assert_eq!(second.status, 200);
        assert_eq!(first.json()["Item"]["name"]["S"], "Ada");
        assert_eq!(second.json()["Item"]["name"]["S"], "Ada");
        assert_eq!(observed.max_active.load(Ordering::SeqCst), 2);

        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn write_requests_hold_the_exclusive_http_lock() {
        let _guard = LOCK_BEHAVIOR_TEST_LOCK.lock().await;
        let storage = WriteBlockingStorage::new();
        let observed = Arc::clone(&storage.observed);
        let (addr, server) = spawn_server_with_storage(storage, HttpConfig::fast_tests()).await;
        let put_body = json!({
            "TableName": "Users",
            "Item": {
                "pk": {"S": "user#1"},
                "name": {"S": "Ada"}
            }
        })
        .to_string();
        let get_body = json!({"TableName": "Users", "Key": {"pk": {"S": "user#1"}}}).to_string();

        let put = tokio::spawn({
            let addr = addr;
            async move {
                post(
                    &addr,
                    "PutItem",
                    &put_body,
                    DYNAMODB_JSON_CONTENT_TYPE,
                    false,
                )
                .await
            }
        });

        timeout(Duration::from_secs(15), async {
            while !observed.write_active.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();

        let get = tokio::spawn({
            let addr = addr;
            async move {
                post(
                    &addr,
                    "GetItem",
                    &get_body,
                    DYNAMODB_JSON_CONTENT_TYPE,
                    false,
                )
                .await
            }
        });

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!observed.read_entered_during_write.load(Ordering::SeqCst));

        observed.release_write.store(true, Ordering::SeqCst);
        let put = timeout(Duration::from_secs(2), put).await.unwrap().unwrap();
        let get = timeout(Duration::from_secs(2), get).await.unwrap().unwrap();

        assert_eq!(put.status, 200);
        assert_eq!(get.status, 200);
        assert!(!observed.read_entered_during_write.load(Ordering::SeqCst));

        server.abort();
    }

    async fn spawn_server(config: HttpConfig) -> (SocketAddr, JoinHandle<()>) {
        spawn_server_with_storage(MemoryStorage::new(), config).await
    }

    async fn spawn_server_with_storage<S>(
        storage: S,
        config: HttpConfig,
    ) -> (SocketAddr, JoinHandle<()>)
    where
        S: Storage + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let engine = Engine::new(storage);
        let server = tokio::spawn(async move {
            serve(listener, engine, config).await.unwrap();
        });
        (addr, server)
    }

    async fn post(
        addr: &SocketAddr,
        target: &str,
        body: &str,
        content_type: &str,
        include_auth: bool,
    ) -> RawResponse {
        post_with_prefix(
            addr,
            "DynamoDB_20120810.",
            target,
            body,
            content_type,
            include_auth,
        )
        .await
    }

    async fn get(addr: &SocketAddr, path: &str) -> RawResponse {
        raw_request(
            addr,
            &format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
        )
        .await
    }

    async fn post_streams(
        addr: &SocketAddr,
        target: &str,
        body: &str,
        include_auth: bool,
    ) -> RawResponse {
        post_with_prefix(
            addr,
            "DynamoDBStreams_20120810.",
            target,
            body,
            DYNAMODB_JSON_CONTENT_TYPE,
            include_auth,
        )
        .await
    }

    async fn post_with_prefix(
        addr: &SocketAddr,
        target_prefix: &str,
        target: &str,
        body: &str,
        content_type: &str,
        include_auth: bool,
    ) -> RawResponse {
        let mut headers = format!(
            "POST / HTTP/1.1\r\nHost: {addr}\r\nX-Amz-Target: {target_prefix}{target}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        if include_auth {
            headers.push_str("X-Amz-Date: 20260606T000000Z\r\n");
            headers.push_str("Authorization: ");
            headers.push_str(AUTHORIZATION_VALUE);
            headers.push_str("\r\n");
        }
        headers.push_str("\r\n");
        headers.push_str(body);
        raw_request(addr, &headers).await
    }

    async fn raw_request(addr: &SocketAddr, request: &str) -> RawResponse {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();

        let mut bytes = Vec::new();
        timeout(Duration::from_secs(10), stream.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        RawResponse::parse(&String::from_utf8(bytes).unwrap())
    }

    #[derive(Debug)]
    struct RawResponse {
        status: u16,
        headers: BTreeMap<String, String>,
        body: String,
    }

    impl RawResponse {
        fn parse(raw: &str) -> Self {
            let (head, body) = raw
                .split_once("\r\n\r\n")
                .unwrap_or_else(|| panic!("raw response missing header separator: {raw:?}"));
            let mut lines = head.lines();
            let status = lines
                .next()
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
            let headers = lines
                .filter_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    Some((name.to_ascii_lowercase(), value.trim().to_string()))
                })
                .collect();
            Self {
                status,
                headers,
                body: body.to_string(),
            }
        }

        fn json(&self) -> Value {
            serde_json::from_str(&self.body).unwrap()
        }
    }

    fn assert_dynamodb_content_type(response: &RawResponse) {
        let content_type = response.headers.get("content-type").unwrap();
        assert!(
            content_type.starts_with(DYNAMODB_JSON_CONTENT_TYPE),
            "unexpected content-type: {content_type}"
        );
    }

    #[derive(Debug, Clone)]
    struct ConcurrentReadStorage {
        observed: Arc<ReadConcurrency>,
    }

    #[derive(Debug, Default)]
    struct ReadConcurrency {
        active: AtomicUsize,
        max_active: AtomicUsize,
    }

    impl ConcurrentReadStorage {
        fn new() -> Self {
            Self {
                observed: Arc::new(ReadConcurrency::default()),
            }
        }

        fn unsupported<T>(&self, operation: &str) -> StorageResult<T> {
            Err(ProtocolError::new(
                ErrorKind::ValidationException,
                format!("{operation} is not supported by test storage"),
            ))
        }
    }

    impl Storage for ConcurrentReadStorage {
        fn create_table(&mut self, _definition: TableDefinition) -> StorageResult<()> {
            self.unsupported("create_table")
        }

        fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
            Ok(OperationResult::new(TableDefinition::active(
                table_name,
                KeySchema {
                    partition_key: "pk".to_string(),
                    partition_key_type: KeyType::S,
                    sort_key: None,
                    sort_key_type: None,
                },
            )))
        }

        fn list_tables(&self) -> StorageResult<Vec<String>> {
            Ok(OperationResult::new(vec!["Users".to_string()]))
        }

        fn delete_table(&mut self, _table_name: &str) -> StorageResult<TableDefinition> {
            self.unsupported("delete_table")
        }

        fn put_item(
            &mut self,
            _table_name: &str,
            _key: Key,
            _item: AttributeMap,
        ) -> StorageResult<()> {
            self.unsupported("put_item")
        }

        fn get_item(&self, _table_name: &str, _key: &Key) -> StorageResult<Option<AttributeMap>> {
            let active = self.observed.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.observed.max_active.fetch_max(active, Ordering::SeqCst);

            let started = Instant::now();
            while self.observed.active.load(Ordering::SeqCst) < 2
                && started.elapsed() < StdDuration::from_secs(2)
            {
                std::thread::sleep(StdDuration::from_millis(5));
            }

            let mut item = AttributeMap::new();
            item.insert("pk".to_string(), AttributeValue::S("user#1".to_string()));
            item.insert("name".to_string(), AttributeValue::S("Ada".to_string()));

            self.observed.active.fetch_sub(1, Ordering::SeqCst);
            Ok(OperationResult::new(Some(item)))
        }

        fn delete_item(
            &mut self,
            _table_name: &str,
            _key: &Key,
        ) -> StorageResult<Option<AttributeMap>> {
            self.unsupported("delete_item")
        }

        fn scan(
            &self,
            _table_name: &str,
            _index_name: Option<&str>,
            _exclusive_start_key: Option<&Key>,
            _limit: Option<usize>,
        ) -> StorageResult<ReadPage> {
            Ok(OperationResult::new(ReadPage {
                items: Vec::new(),
                scanned_count: 0,
                last_evaluated_key: None,
            }))
        }

        fn query(
            &self,
            _table_name: &str,
            _index_name: Option<&str>,
            _partition: &AttributeValue,
            _sort_condition: Option<&SortKeyCondition>,
            _scan_index_forward: bool,
            _exclusive_start_key: Option<&Key>,
            _limit: Option<usize>,
        ) -> StorageResult<ReadPage> {
            Ok(OperationResult::new(ReadPage {
                items: Vec::new(),
                scanned_count: 0,
                last_evaluated_key: None,
            }))
        }

        fn reset_storage(&mut self) -> StorageResult<()> {
            self.unsupported("reset_storage")
        }

        fn snapshot_storage(&self, _path: &Path) -> StorageResult<()> {
            self.unsupported("snapshot_storage")
        }

        fn restore_storage(&mut self, _path: &Path) -> StorageResult<()> {
            self.unsupported("restore_storage")
        }
    }

    #[derive(Debug, Clone)]
    struct WriteBlockingStorage {
        observed: Arc<WriteExclusion>,
    }

    #[derive(Debug, Default)]
    struct WriteExclusion {
        write_active: AtomicBool,
        release_write: AtomicBool,
        read_entered_during_write: AtomicBool,
    }

    impl WriteBlockingStorage {
        fn new() -> Self {
            Self {
                observed: Arc::new(WriteExclusion::default()),
            }
        }

        fn unsupported<T>(&self, operation: &str) -> StorageResult<T> {
            Err(ProtocolError::new(
                ErrorKind::ValidationException,
                format!("{operation} is not supported by test storage"),
            ))
        }
    }

    impl Storage for WriteBlockingStorage {
        fn create_table(&mut self, _definition: TableDefinition) -> StorageResult<()> {
            self.unsupported("create_table")
        }

        fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
            Ok(OperationResult::new(TableDefinition::active(
                table_name,
                KeySchema {
                    partition_key: "pk".to_string(),
                    partition_key_type: KeyType::S,
                    sort_key: None,
                    sort_key_type: None,
                },
            )))
        }

        fn list_tables(&self) -> StorageResult<Vec<String>> {
            Ok(OperationResult::new(vec!["Users".to_string()]))
        }

        fn delete_table(&mut self, _table_name: &str) -> StorageResult<TableDefinition> {
            self.unsupported("delete_table")
        }

        fn put_item(
            &mut self,
            _table_name: &str,
            _key: Key,
            _item: AttributeMap,
        ) -> StorageResult<()> {
            self.observed.write_active.store(true, Ordering::SeqCst);
            let started = Instant::now();
            while !self.observed.release_write.load(Ordering::SeqCst)
                && started.elapsed() < StdDuration::from_secs(5)
            {
                std::thread::sleep(StdDuration::from_millis(5));
            }
            self.observed.write_active.store(false, Ordering::SeqCst);
            Ok(OperationResult::new(()))
        }

        fn get_item(&self, _table_name: &str, _key: &Key) -> StorageResult<Option<AttributeMap>> {
            if self.observed.write_active.load(Ordering::SeqCst) {
                self.observed
                    .read_entered_during_write
                    .store(true, Ordering::SeqCst);
            }

            let mut item = AttributeMap::new();
            item.insert("pk".to_string(), AttributeValue::S("user#1".to_string()));
            item.insert("name".to_string(), AttributeValue::S("Ada".to_string()));
            Ok(OperationResult::new(Some(item)))
        }

        fn delete_item(
            &mut self,
            _table_name: &str,
            _key: &Key,
        ) -> StorageResult<Option<AttributeMap>> {
            self.unsupported("delete_item")
        }

        fn scan(
            &self,
            _table_name: &str,
            _index_name: Option<&str>,
            _exclusive_start_key: Option<&Key>,
            _limit: Option<usize>,
        ) -> StorageResult<ReadPage> {
            Ok(OperationResult::new(ReadPage {
                items: Vec::new(),
                scanned_count: 0,
                last_evaluated_key: None,
            }))
        }

        fn query(
            &self,
            _table_name: &str,
            _index_name: Option<&str>,
            _partition: &AttributeValue,
            _sort_condition: Option<&SortKeyCondition>,
            _scan_index_forward: bool,
            _exclusive_start_key: Option<&Key>,
            _limit: Option<usize>,
        ) -> StorageResult<ReadPage> {
            Ok(OperationResult::new(ReadPage {
                items: Vec::new(),
                scanned_count: 0,
                last_evaluated_key: None,
            }))
        }

        fn reset_storage(&mut self) -> StorageResult<()> {
            self.unsupported("reset_storage")
        }

        fn snapshot_storage(&self, _path: &Path) -> StorageResult<()> {
            self.unsupported("snapshot_storage")
        }

        fn restore_storage(&mut self, _path: &Path) -> StorageResult<()> {
            self.unsupported("restore_storage")
        }
    }
}
