use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::{get, post};
use rustdb_node_protocol::{
    AppendStreamRecordRequest, CreateTableRequest, DeleteItemRequest, DeleteTableRequest,
    GetItemRequest, ListTablesRequest, NODE_PROTOCOL_VERSION, NodeCapabilities,
    NodeConsumedCapacity, NodeError, NodeHealth, NodeOperationResult, NodeReadPage, NodeResult,
    PutItemRequest, QueryRequest, ResetStorageRequest, ScanRequest, SetTtlConfigRequest,
    StreamRecordsRequest, TableMetadataRequest, TtlConfigRequest, default_capabilities,
};
use rustdb_protocol::{AttributeMap, ErrorKind, ProtocolError, StreamRecord, TableDefinition};
use rustdb_storage::{OperationResult, ReadPage, Storage, StorageResult, TtlConfig};
use rustdb_storage_sqlite::SqliteStorage;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tower_http::trace::TraceLayer;

const JSON_CONTENT_TYPE: &str = "application/json";
const STORAGE_SCHEMA_VERSION: &str = "sqlite:1";
const MAX_BODY_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeConfig {
    pub node_id: String,
    pub storage_kind: String,
    pub storage_schema_version: String,
    pub token: Option<String>,
}

impl NodeConfig {
    pub fn sqlite(node_id: impl Into<String>, token: Option<String>) -> Self {
        Self {
            node_id: node_id.into(),
            storage_kind: "sqlite".to_string(),
            storage_schema_version: STORAGE_SCHEMA_VERSION.to_string(),
            token,
        }
    }
}

struct NodeState {
    storage: Arc<Mutex<SqliteStorage>>,
    config: NodeConfig,
}

impl Clone for NodeState {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            config: self.config.clone(),
        }
    }
}

pub fn router(storage: SqliteStorage, config: NodeConfig) -> Router {
    let state = NodeState {
        storage: Arc::new(Mutex::new(storage)),
        config,
    };

    Router::new()
        .route("/v1/health", get(health))
        .route("/v1/capabilities", get(capabilities))
        .route("/v1/storage/create-table", post(create_table))
        .route("/v1/storage/table-metadata", post(table_metadata))
        .route("/v1/storage/list-tables", post(list_tables))
        .route("/v1/storage/delete-table", post(delete_table))
        .route("/v1/storage/put-item", post(put_item))
        .route("/v1/storage/get-item", post(get_item))
        .route("/v1/storage/delete-item", post(delete_item))
        .route("/v1/storage/scan", post(scan))
        .route("/v1/storage/query", post(query))
        .route("/v1/storage/set-ttl-config", post(set_ttl_config))
        .route("/v1/storage/ttl-config", post(ttl_config))
        .route(
            "/v1/storage/append-stream-record",
            post(append_stream_record),
        )
        .route("/v1/storage/stream-records", post(stream_records))
        .route("/v1/admin/reset-storage", post(reset_storage))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

pub async fn serve(
    listener: TcpListener,
    storage: SqliteStorage,
    config: NodeConfig,
) -> std::io::Result<()> {
    axum::serve(listener, router(storage, config)).await
}

async fn health(State(state): State<NodeState>) -> Json<NodeHealth> {
    Json(NodeHealth {
        node_id: state.config.node_id,
        protocol_version: NODE_PROTOCOL_VERSION,
        storage_kind: state.config.storage_kind,
        storage_schema_version: state.config.storage_schema_version,
        capabilities: default_capabilities(),
    })
}

async fn capabilities(State(state): State<NodeState>, headers: HeaderMap) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    json_status(
        StatusCode::OK,
        NodeCapabilities {
            protocol_version: NODE_PROTOCOL_VERSION,
            capabilities: default_capabilities(),
        },
    )
}

async fn create_table(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<CreateTableRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state.storage.lock().await.create_table(request.definition);
    operation_response(result)
}

async fn table_metadata(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<TableMetadataRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state
        .storage
        .lock()
        .await
        .table_metadata(&request.table_name);
    operation_response(result)
}

async fn list_tables(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(_request): Json<ListTablesRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state.storage.lock().await.list_tables();
    operation_response(result)
}

async fn delete_table(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<DeleteTableRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state.storage.lock().await.delete_table(&request.table_name);
    operation_response(result)
}

async fn put_item(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<PutItemRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result =
        state
            .storage
            .lock()
            .await
            .put_item(&request.table_name, request.key.into(), request.item);
    operation_response(result)
}

async fn get_item(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<GetItemRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let key = request.key.into();
    let result = state
        .storage
        .lock()
        .await
        .get_item(&request.table_name, &key);
    operation_response(result)
}

async fn delete_item(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<DeleteItemRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let key = request.key.into();
    let result = state
        .storage
        .lock()
        .await
        .delete_item(&request.table_name, &key);
    operation_response(result)
}

async fn scan(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<ScanRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let exclusive_start_key = request.exclusive_start_key.map(Into::into);
    let result = state
        .storage
        .lock()
        .await
        .scan(
            &request.table_name,
            request.index_name.as_deref(),
            exclusive_start_key.as_ref(),
            request.limit,
        )
        .map(map_read_page);
    operation_response(result)
}

async fn query(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<QueryRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let sort_condition = request.sort_condition.map(Into::into);
    let exclusive_start_key = request.exclusive_start_key.map(Into::into);
    let result = state
        .storage
        .lock()
        .await
        .query(
            &request.table_name,
            request.index_name.as_deref(),
            &request.partition,
            sort_condition.as_ref(),
            request.scan_index_forward,
            exclusive_start_key.as_ref(),
            request.limit,
        )
        .map(map_read_page);
    operation_response(result)
}

async fn set_ttl_config(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<SetTtlConfigRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state
        .storage
        .lock()
        .await
        .set_ttl_config(&request.table_name, request.config.into());
    operation_response(result)
}

async fn ttl_config(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<TtlConfigRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state
        .storage
        .lock()
        .await
        .ttl_config(&request.table_name)
        .map(map_ttl_config);
    operation_response(result)
}

async fn append_stream_record(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<AppendStreamRecordRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state
        .storage
        .lock()
        .await
        .append_stream_record(request.record.into());
    operation_response(result)
}

async fn stream_records(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(request): Json<StreamRecordsRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state
        .storage
        .lock()
        .await
        .stream_records(&request.table_name);
    operation_response(result)
}

async fn reset_storage(
    State(state): State<NodeState>,
    headers: HeaderMap,
    Json(_request): Json<ResetStorageRequest>,
) -> HttpResponse {
    if let Some(response) = auth_error(&state, &headers) {
        return response;
    }
    let result = state.storage.lock().await.reset_storage();
    operation_response(result)
}

fn auth_error(state: &NodeState, headers: &HeaderMap) -> Option<HttpResponse> {
    let expected = state.config.token.as_deref()?;
    let actual = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if actual == Some(expected) {
        None
    } else {
        Some(error_response(
            StatusCode::UNAUTHORIZED,
            NodeError {
                kind: "Unauthorized".to_string(),
                message: "RustDB node token is missing or invalid".to_string(),
            },
        ))
    }
}

fn operation_response<T>(result: StorageResult<T>) -> HttpResponse
where
    T: serde::Serialize,
{
    match result {
        Ok(output) => json_status(
            StatusCode::OK,
            NodeResult::ok(NodeOperationResult::from(output)),
        ),
        Err(error) => error_response(
            StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::BAD_REQUEST),
            error.into(),
        ),
    }
}

fn json_status<T>(status: StatusCode, value: T) -> HttpResponse
where
    T: serde::Serialize,
{
    let mut response = Json(value).into_response();
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(JSON_CONTENT_TYPE));
    response
}

fn error_response(status: StatusCode, error: NodeError) -> HttpResponse {
    json_status(
        status,
        NodeResult::<()>::error(ProtocolError::new(error_kind(&error.kind), error.message)),
    )
}

fn error_kind(kind: &str) -> ErrorKind {
    match kind {
        "Unauthorized" => ErrorKind::ValidationException,
        "ValidationException" => ErrorKind::ValidationException,
        "ResourceNotFoundException" => ErrorKind::ResourceNotFoundException,
        "ResourceInUseException" => ErrorKind::ResourceInUseException,
        "InternalServerError" => ErrorKind::InternalServerError,
        _ => ErrorKind::InternalServerError,
    }
}

fn map_read_page(result: OperationResult<ReadPage>) -> OperationResult<NodeReadPage> {
    OperationResult {
        output: result.output.into(),
        consumed_capacity: result.consumed_capacity,
    }
}

fn map_ttl_config(
    result: OperationResult<Option<TtlConfig>>,
) -> OperationResult<Option<rustdb_node_protocol::NodeTtlConfig>> {
    OperationResult {
        output: result.output.map(Into::into),
        consumed_capacity: result.consumed_capacity,
    }
}

#[allow(dead_code)]
fn assert_response_types() {
    fn assert_send<T: Send>() {}
    assert_send::<Body>();
    assert_send::<AttributeMap>();
    assert_send::<TableDefinition>();
    assert_send::<Option<AttributeMap>>();
    assert_send::<Vec<StreamRecord>>();
    assert_send::<Option<NodeConsumedCapacity>>();
}

pub async fn bind_and_serve(
    addr: SocketAddr,
    storage: SqliteStorage,
    config: NodeConfig,
) -> Result<SocketAddr, Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(addr).await?;
    let actual_addr = listener.local_addr()?;
    tokio::spawn(async move {
        if let Err(error) = serve(listener, storage, config).await {
            tracing::error!(%error, "rustdb-node server stopped with error");
        }
    });
    Ok(actual_addr)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use rustdb_node_protocol::{GetItemRequest, NodeKey, NodeTtlConfig, PutItemRequest};
    use rustdb_protocol::{AttributeValue, KeySchema, KeyType, TableDefinition};
    use serde_json::json;
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn node_handles_create_put_get_and_auth() {
        let app = test_app(Some("secret".to_string()));

        let unauth = post(&app, "/v1/storage/list-tables", "{}\n", None).await;
        assert_eq!(unauth.status, 401);
        assert_eq!(unauth.json()["error"]["kind"], "ValidationException");

        let table = TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: None,
                sort_key_type: None,
            },
        );
        let create = post_json(
            &app,
            "/v1/storage/create-table",
            &CreateTableRequest {
                request_id: None,
                definition: table,
            },
            Some("secret"),
        )
        .await;
        assert_eq!(create.status, 200);

        let item = AttributeMap::from([
            ("pk".to_string(), AttributeValue::S("user#1".to_string())),
            ("name".to_string(), AttributeValue::S("Ada".to_string())),
        ]);
        let put = post_json(
            &app,
            "/v1/storage/put-item",
            &PutItemRequest {
                request_id: None,
                table_name: "Users".to_string(),
                key: NodeKey {
                    partition: AttributeValue::S("user#1".to_string()),
                    sort: None,
                },
                item,
            },
            Some("secret"),
        )
        .await;
        assert_eq!(put.status, 200);

        let get = post_json(
            &app,
            "/v1/storage/get-item",
            &GetItemRequest {
                request_id: None,
                table_name: "Users".to_string(),
                key: NodeKey {
                    partition: AttributeValue::S("user#1".to_string()),
                    sort: None,
                },
            },
            Some("secret"),
        )
        .await;
        assert_eq!(get.status, 200);
        assert_eq!(get.json()["ok"]["output"]["name"]["S"], "Ada");
    }

    #[tokio::test]
    async fn node_exposes_ttl_streams_and_reset() {
        let app = test_app(None);
        create_users_table(&app).await;

        let ttl = post_json(
            &app,
            "/v1/storage/set-ttl-config",
            &SetTtlConfigRequest {
                request_id: None,
                table_name: "Users".to_string(),
                config: NodeTtlConfig {
                    attribute_name: "expires_at".to_string(),
                    enabled: true,
                },
            },
            None,
        )
        .await;
        assert_eq!(ttl.status, 200);

        let ttl = post_json(
            &app,
            "/v1/storage/ttl-config",
            &TtlConfigRequest {
                request_id: None,
                table_name: "Users".to_string(),
            },
            None,
        )
        .await;
        assert_eq!(ttl.json()["ok"]["output"]["attribute_name"], "expires_at");

        let record = post_json(
            &app,
            "/v1/storage/append-stream-record",
            &AppendStreamRecordRequest {
                request_id: None,
                record: rustdb_node_protocol::NodeStreamRecordDraft {
                    event_name: rustdb_protocol::StreamEventName::Insert,
                    table_name: "Users".to_string(),
                    keys: AttributeMap::from([(
                        "pk".to_string(),
                        AttributeValue::S("user#1".to_string()),
                    )]),
                    old_image: None,
                    new_image: Some(AttributeMap::from([(
                        "pk".to_string(),
                        AttributeValue::S("user#1".to_string()),
                    )])),
                },
            },
            None,
        )
        .await;
        assert_eq!(record.status, 200);

        let records = post_json(
            &app,
            "/v1/storage/stream-records",
            &StreamRecordsRequest {
                request_id: None,
                table_name: "Users".to_string(),
            },
            None,
        )
        .await;
        assert_eq!(records.json()["ok"]["output"][0]["event_name"], "Insert");

        let reset = post_json(
            &app,
            "/v1/admin/reset-storage",
            &ResetStorageRequest { request_id: None },
            None,
        )
        .await;
        assert_eq!(reset.status, 200);

        let list = post(&app, "/v1/storage/list-tables", "{}", None).await;
        assert_eq!(list.json()["ok"]["output"], json!([]));
    }

    async fn create_users_table(app: &Router) {
        let table = TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: None,
                sort_key_type: None,
            },
        );
        let response = post_json(
            app,
            "/v1/storage/create-table",
            &CreateTableRequest {
                request_id: None,
                definition: table,
            },
            None,
        )
        .await;
        assert_eq!(response.status, 200);
    }

    fn test_app(token: Option<String>) -> Router {
        let db_path = test_db_path();
        let _ = std::fs::remove_file(&db_path);
        let storage = SqliteStorage::open(&db_path).unwrap();
        router(storage, NodeConfig::sqlite("test-node", token))
    }

    fn test_db_path() -> PathBuf {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/node-tests");
        std::fs::create_dir_all(&dir).unwrap();
        dir.join(format!(
            "rustdb-node-test-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    async fn post_json<T>(app: &Router, path: &str, request: &T, token: Option<&str>) -> RawResponse
    where
        T: serde::Serialize,
    {
        post(app, path, &serde_json::to_string(request).unwrap(), token).await
    }

    async fn post(app: &Router, path: &str, body: &str, token: Option<&str>) -> RawResponse {
        let mut builder = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json");
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .clone()
            .oneshot(builder.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        RawResponse {
            status,
            body: String::from_utf8(body.to_vec()).unwrap(),
        }
    }

    struct RawResponse {
        status: u16,
        body: String,
    }

    impl RawResponse {
        fn json(&self) -> serde_json::Value {
            serde_json::from_str(&self.body).unwrap()
        }
    }
}
