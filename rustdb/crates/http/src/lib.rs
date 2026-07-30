use std::net::SocketAddr;
use std::str;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::get;
use rustdb_engine::{AccessMode, Engine, request_access_mode};
use rustdb_protocol::{
    ErrorKind, OperationName, ProtocolError, Target, decode_request, encode_response,
};
use rustdb_storage::Storage;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock};
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

const DYNAMODB_JSON_CONTENT_TYPE: &str = "application/x-amz-json-1.0";
const JSON_CONTENT_TYPE: &str = "application/json";
const X_AMZ_TARGET: &str = "x-amz-target";
const X_AMZ_DATE: &str = "x-amz-date";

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpConfig {
    pub compat: CompatMode,
}

impl HttpConfig {
    pub fn aws_sdk() -> Self {
        Self {
            compat: CompatMode::AwsSdk,
        }
    }

    pub fn fast_tests() -> Self {
        Self {
            compat: CompatMode::FastTests,
        }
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
            config: self.config,
        }
    }
}

impl<S> Clone for SerialAppState<S> {
    fn clone(&self) -> Self {
        Self {
            engine: Arc::clone(&self.engine),
            config: self.config,
        }
    }
}

pub fn router<S>(engine: Engine<S>, config: HttpConfig) -> Router
where
    S: Storage + Send + Sync + 'static,
{
    let state = AppState {
        engine: Arc::new(RwLock::new(engine)),
        config,
    };

    Router::new()
        .route("/", get(health).post(dynamodb).options(preflight))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
                .allow_headers(Any),
        )
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

pub fn serial_router<S>(engine: Engine<S>, config: HttpConfig) -> Router
where
    S: Storage + Send + 'static,
{
    let state = SerialAppState {
        engine: Arc::new(Mutex::new(engine)),
        config,
    };

    Router::new()
        .route("/", get(health).post(dynamodb_serial).options(preflight))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
                .allow_headers(Any),
        )
        .layer(TraceLayer::new_for_http())
        .with_state(state)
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

async fn dynamodb<S>(
    State(state): State<AppState<S>>,
    headers: HeaderMap,
    body: Bytes,
) -> HttpResponse
where
    S: Storage + Send + 'static,
{
    let (operation, request) = match decode_http_request(&headers, &body, state.config) {
        Ok(value) => value,
        Err(error) => return error_response(error),
    };

    let response = match request_access_mode(&request) {
        AccessMode::ReadOnly => state.engine.read().await.execute_read(request),
        AccessMode::WriteExclusive => state.engine.write().await.execute_write(request),
    };

    match response {
        rustdb_protocol::Response::Error(error) => error_response(error),
        response => json_response(StatusCode::OK, encode_response(&operation, &response)),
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
    let (operation, request) = match decode_http_request(&headers, &body, state.config) {
        Ok(value) => value,
        Err(error) => return error_response(error),
    };

    let engine = Arc::clone(&state.engine);
    let response =
        match tokio::task::spawn_blocking(move || engine.blocking_lock().execute(request)).await {
            Ok(response) => response,
            Err(error) => rustdb_protocol::Response::Error(ProtocolError::new(
                ErrorKind::InternalServerError,
                format!("Storage execution task failed: {error}"),
            )),
        };

    match response {
        rustdb_protocol::Response::Error(error) => error_response(error),
        response => json_response(StatusCode::OK, encode_response(&operation, &response)),
    }
}

fn decode_http_request(
    headers: &HeaderMap,
    body: &[u8],
    config: HttpConfig,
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
    config: HttpConfig,
) -> Result<OperationName, ProtocolError> {
    validate_content_type(headers)?;
    validate_sigv4_shape(headers, config)?;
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

fn validate_sigv4_shape(headers: &HeaderMap, config: HttpConfig) -> Result<(), ProtocolError> {
    if config.compat == CompatMode::FastTests {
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

fn json_response(status: StatusCode, value: serde_json::Value) -> HttpResponse {
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(DYNAMODB_JSON_CONTENT_TYPE),
    );
    (status, headers, value.to_string()).into_response()
}

fn error_response(error: ProtocolError) -> HttpResponse {
    let status =
        StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    json_response(status, error.to_json_value())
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
    use rustdb_storage::{
        OperationResult, ReadPage, SortKeyCondition, Storage, StorageResult, StreamRecordDraft,
    };
    use rustdb_storage_memory::MemoryStorage;
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::sync::Notify;
    use tokio::task::JoinHandle;
    use tokio::time::{Duration, timeout};

    use super::*;

    const AUTHORIZATION_VALUE: &str = concat!(
        "AWS4-HMAC-SHA256 ",
        "Credential=test/20260606/us-east-1/dynamodb/aws4_request, ",
        "SignedHeaders=content-type;host;x-amz-date;x-amz-target, ",
        "Signature=0123456789abcdef"
    );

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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn read_only_requests_share_the_http_read_lock() {
        let storage = ConcurrentReadStorage::new();
        let observed = Arc::clone(&storage.observed);
        let (addr, server) = spawn_server_with_storage(storage, HttpConfig::fast_tests()).await;
        let body = json!({"TableName": "Users", "Key": {"pk": {"S": "user#1"}}}).to_string();

        let first = post(&addr, "GetItem", &body, DYNAMODB_JSON_CONTENT_TYPE, false);
        let second = post(&addr, "GetItem", &body, DYNAMODB_JSON_CONTENT_TYPE, false);
        let (first, second) = timeout(Duration::from_secs(3), async {
            tokio::join!(first, second)
        })
        .await
        .unwrap();

        assert_eq!(first.status, 200);
        assert_eq!(second.status, 200);
        assert_eq!(first.json()["Item"]["name"]["S"], "Ada");
        assert_eq!(second.json()["Item"]["name"]["S"], "Ada");
        assert_eq!(observed.max_active.load(Ordering::SeqCst), 2);

        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn write_requests_hold_the_exclusive_http_lock() {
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
            let put_addr = addr;
            async move {
                post(
                    &put_addr,
                    "PutItem",
                    &put_body,
                    DYNAMODB_JSON_CONTENT_TYPE,
                    false,
                )
                .await
            }
        });

        timeout(Duration::from_secs(10), observed.write_started.notified())
            .await
            .unwrap();

        let get = tokio::spawn({
            let get_addr = addr;
            async move {
                post(
                    &get_addr,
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

    #[tokio::test(flavor = "multi_thread")]
    async fn serial_storage_requests_run_on_blocking_thread() {
        let (addr, server) =
            spawn_serial_server_with_storage(RuntimeStartingStorage, HttpConfig::fast_tests())
                .await;

        let response = post(&addr, "ListTables", "{}", DYNAMODB_JSON_CONTENT_TYPE, false).await;
        assert_eq!(response.status, 200);
        assert_eq!(response.json()["TableNames"], json!([]));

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

    async fn spawn_serial_server_with_storage<S>(
        storage: S,
        config: HttpConfig,
    ) -> (SocketAddr, JoinHandle<()>)
    where
        S: Storage + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let engine = Engine::new(storage);
        let server = tokio::spawn(async move {
            serve_serial(listener, engine, config).await.unwrap();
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
        timeout(Duration::from_secs(2), stream.read_to_end(&mut bytes))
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
                && started.elapsed() < StdDuration::from_millis(500)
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
        write_started: Notify,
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
            self.observed.write_started.notify_one();
            let started = Instant::now();
            while !self.observed.release_write.load(Ordering::SeqCst)
                && started.elapsed() < StdDuration::from_secs(30)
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

        fn append_stream_record(&mut self, _record: StreamRecordDraft) -> StorageResult<()> {
            Ok(OperationResult::new(()))
        }
    }

    #[derive(Debug, Clone)]
    struct RuntimeStartingStorage;

    impl RuntimeStartingStorage {
        fn unsupported<T>(&self, operation: &str) -> StorageResult<T> {
            Err(ProtocolError::new(
                ErrorKind::ValidationException,
                format!("{operation} is not supported by test storage"),
            ))
        }

        fn assert_runtime_start_allowed(&self) {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(async {});
        }
    }

    impl Storage for RuntimeStartingStorage {
        fn create_table(&mut self, _definition: TableDefinition) -> StorageResult<()> {
            self.unsupported("create_table")
        }

        fn table_metadata(&self, _table_name: &str) -> StorageResult<TableDefinition> {
            self.unsupported("table_metadata")
        }

        fn list_tables(&self) -> StorageResult<Vec<String>> {
            self.assert_runtime_start_allowed();
            Ok(OperationResult::new(Vec::new()))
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
            self.unsupported("get_item")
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
            self.unsupported("scan")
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
            self.unsupported("query")
        }
    }
}
