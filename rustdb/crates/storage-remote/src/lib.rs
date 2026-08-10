use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

use rustdb_node_protocol::{
    AppendStreamRecordRequest, CreateTableRequest, DeleteItemRequest, DeleteTableRequest,
    GetItemRequest, ListTablesRequest, NodeKey, NodeOperationResult, NodeReadPage, NodeResult,
    PutItemRequest, QueryRequest, ResetStorageRequest, ScanRequest, SetTtlConfigRequest,
    StreamRecordsRequest, TableMetadataRequest, TtlConfigRequest,
};
use rustdb_protocol::{
    AttributeMap, AttributeValue, ErrorKind, Key, ProtocolError, TableDefinition,
};
use rustdb_storage::{
    OperationResult, ReadPage, SortKeyCondition, Storage, StorageResult, StreamRecordDraft,
    TtlConfig,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct RemoteStorage {
    endpoint: Endpoint,
    token: Option<String>,
    timeout: Duration,
}

impl RemoteStorage {
    pub fn new(base_url: impl AsRef<str>) -> Result<Self, ProtocolError> {
        Ok(Self {
            endpoint: Endpoint::parse(base_url.as_ref())?,
            token: None,
            timeout: DEFAULT_TIMEOUT,
        })
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn base_url(&self) -> String {
        self.endpoint.base_url()
    }

    fn post<Req, Out>(&self, path: &str, request: &Req) -> StorageResult<Out>
    where
        Req: Serialize,
        Out: DeserializeOwned,
    {
        let body = serde_json::to_string(request).map_err(serde_error)?;
        let response = self.send(path, &body)?;
        let result = serde_json::from_str::<NodeResult<NodeOperationResult<Out>>>(&response)
            .map_err(serde_error)?;
        result
            .into_result()
            .map(NodeOperationResult::into_operation_result)
    }

    fn send(&self, path: &str, body: &str) -> Result<String, ProtocolError> {
        let addr = self.endpoint.socket_addr(self.timeout)?;
        let mut stream = TcpStream::connect_timeout(&addr, self.timeout).map_err(io_error)?;
        stream
            .set_read_timeout(Some(self.timeout))
            .map_err(io_error)?;
        stream
            .set_write_timeout(Some(self.timeout))
            .map_err(io_error)?;
        let path = self.endpoint.path(path);
        let auth = self
            .token
            .as_ref()
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{auth}\r\n{body}",
            self.endpoint.host_header,
            body.len()
        );
        stream.write_all(request.as_bytes()).map_err(io_error)?;
        stream.flush().map_err(io_error)?;

        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).map_err(io_error)?;
        parse_http_response(&raw)
    }
}

impl Storage for RemoteStorage {
    fn create_table(&mut self, definition: TableDefinition) -> StorageResult<()> {
        self.post(
            "/v1/storage/create-table",
            &CreateTableRequest {
                request_id: None,
                definition,
            },
        )
    }

    fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
        self.post(
            "/v1/storage/table-metadata",
            &TableMetadataRequest {
                request_id: None,
                table_name: table_name.to_string(),
            },
        )
    }

    fn list_tables(&self) -> StorageResult<Vec<String>> {
        self.post(
            "/v1/storage/list-tables",
            &ListTablesRequest { request_id: None },
        )
    }

    fn delete_table(&mut self, table_name: &str) -> StorageResult<TableDefinition> {
        self.post(
            "/v1/storage/delete-table",
            &DeleteTableRequest {
                request_id: None,
                table_name: table_name.to_string(),
            },
        )
    }

    fn put_item(&mut self, table_name: &str, key: Key, item: AttributeMap) -> StorageResult<()> {
        self.post(
            "/v1/storage/put-item",
            &PutItemRequest {
                request_id: None,
                table_name: table_name.to_string(),
                key: key.into(),
                item,
            },
        )
    }

    fn get_item(&self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        self.post(
            "/v1/storage/get-item",
            &GetItemRequest {
                request_id: None,
                table_name: table_name.to_string(),
                key: NodeKey::from(key),
            },
        )
    }

    fn delete_item(&mut self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        self.post(
            "/v1/storage/delete-item",
            &DeleteItemRequest {
                request_id: None,
                table_name: table_name.to_string(),
                key: NodeKey::from(key),
            },
        )
    }

    fn scan(
        &self,
        table_name: &str,
        index_name: Option<&str>,
        exclusive_start_key: Option<&Key>,
        limit: Option<usize>,
    ) -> StorageResult<ReadPage> {
        let result = self.post::<_, NodeReadPage>(
            "/v1/storage/scan",
            &ScanRequest {
                request_id: None,
                table_name: table_name.to_string(),
                index_name: index_name.map(str::to_string),
                exclusive_start_key: exclusive_start_key.map(NodeKey::from),
                limit,
            },
        )?;
        Ok(map_output(result, Into::into))
    }

    #[allow(clippy::too_many_arguments)]
    fn query(
        &self,
        table_name: &str,
        index_name: Option<&str>,
        partition: &AttributeValue,
        sort_condition: Option<&SortKeyCondition>,
        scan_index_forward: bool,
        exclusive_start_key: Option<&Key>,
        limit: Option<usize>,
    ) -> StorageResult<ReadPage> {
        let result = self.post::<_, NodeReadPage>(
            "/v1/storage/query",
            &QueryRequest {
                request_id: None,
                table_name: table_name.to_string(),
                index_name: index_name.map(str::to_string),
                partition: partition.clone(),
                sort_condition: sort_condition.cloned().map(Into::into),
                scan_index_forward,
                exclusive_start_key: exclusive_start_key.map(NodeKey::from),
                limit,
            },
        )?;
        Ok(map_output(result, Into::into))
    }

    fn reset_storage(&mut self) -> StorageResult<()> {
        self.post(
            "/v1/admin/reset-storage",
            &ResetStorageRequest { request_id: None },
        )
    }

    fn set_ttl_config(&mut self, table_name: &str, config: TtlConfig) -> StorageResult<()> {
        self.post(
            "/v1/storage/set-ttl-config",
            &SetTtlConfigRequest {
                request_id: None,
                table_name: table_name.to_string(),
                config: config.into(),
            },
        )
    }

    fn ttl_config(&self, table_name: &str) -> StorageResult<Option<TtlConfig>> {
        let result = self.post::<_, Option<rustdb_node_protocol::NodeTtlConfig>>(
            "/v1/storage/ttl-config",
            &TtlConfigRequest {
                request_id: None,
                table_name: table_name.to_string(),
            },
        )?;
        Ok(map_output(result, |config| config.map(Into::into)))
    }

    fn append_stream_record(&mut self, record: StreamRecordDraft) -> StorageResult<()> {
        self.post(
            "/v1/storage/append-stream-record",
            &AppendStreamRecordRequest {
                request_id: None,
                record: record.into(),
            },
        )
    }

    fn stream_records(
        &self,
        table_name: &str,
    ) -> StorageResult<Vec<rustdb_protocol::StreamRecord>> {
        self.post(
            "/v1/storage/stream-records",
            &StreamRecordsRequest {
                request_id: None,
                table_name: table_name.to_string(),
            },
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Endpoint {
    host_port: String,
    host_header: String,
    path_prefix: String,
}

impl Endpoint {
    fn parse(value: &str) -> Result<Self, ProtocolError> {
        let value = value.trim().trim_end_matches('/');
        let rest = value.strip_prefix("http://").ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::ValidationException,
                "RemoteStorage endpoint must use http://",
            )
        })?;
        let (authority, path_prefix) = rest.split_once('/').unwrap_or((rest, ""));
        if authority.is_empty() {
            return Err(ProtocolError::new(
                ErrorKind::ValidationException,
                "RemoteStorage endpoint host is required",
            ));
        }
        let host_port = if authority.contains(':') {
            authority.to_string()
        } else {
            format!("{authority}:80")
        };
        Ok(Self {
            host_port,
            host_header: authority.to_string(),
            path_prefix: path_prefix.trim_matches('/').to_string(),
        })
    }

    fn socket_addr(&self, timeout: Duration) -> Result<SocketAddr, ProtocolError> {
        self.host_port
            .to_socket_addrs()
            .map_err(io_error)?
            .find(|_| timeout > Duration::ZERO)
            .ok_or_else(|| {
                ProtocolError::new(
                    ErrorKind::InternalServerError,
                    format!("Unable to resolve RustDB node endpoint {}", self.host_port),
                )
            })
    }

    fn path(&self, path: &str) -> String {
        if self.path_prefix.is_empty() {
            path.to_string()
        } else {
            format!("/{}/{}", self.path_prefix, path.trim_start_matches('/'))
        }
    }

    fn base_url(&self) -> String {
        if self.path_prefix.is_empty() {
            format!("http://{}", self.host_header)
        } else {
            format!("http://{}/{}", self.host_header, self.path_prefix)
        }
    }
}

fn map_output<T, U>(result: OperationResult<T>, map: impl FnOnce(T) -> U) -> OperationResult<U> {
    OperationResult {
        output: map(result.output),
        consumed_capacity: result.consumed_capacity,
    }
}

fn parse_http_response(raw: &[u8]) -> Result<String, ProtocolError> {
    let raw = String::from_utf8(raw.to_vec()).map_err(|error| {
        ProtocolError::new(
            ErrorKind::SerializationException,
            format!("RustDB node returned non-UTF-8 response: {error}"),
        )
    })?;
    let (head, body) = raw.split_once("\r\n\r\n").ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::SerializationException,
            "RustDB node returned an invalid HTTP response",
        )
    })?;
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::SerializationException,
                "RustDB node response is missing an HTTP status",
            )
        })?;
    let is_chunked = lines.clone().any(|line| {
        line.to_ascii_lowercase()
            .starts_with("transfer-encoding: chunked")
    });
    let body = if is_chunked {
        decode_chunked(body)?
    } else {
        body.to_string()
    };
    if (200..300).contains(&status) {
        Ok(body)
    } else {
        let node_error = serde_json::from_str::<NodeResult<()>>(&body)
            .ok()
            .and_then(|result| result.error)
            .map(|error| error.into_protocol_error())
            .unwrap_or_else(|| {
                ProtocolError::new(
                    ErrorKind::InternalServerError,
                    format!("RustDB node returned HTTP status {status}"),
                )
            });
        Err(node_error)
    }
}

fn decode_chunked(body: &str) -> Result<String, ProtocolError> {
    let mut rest = body;
    let mut decoded = Vec::new();
    loop {
        let (size_line, after_size) = rest.split_once("\r\n").ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::SerializationException,
                "Invalid chunked RustDB node response",
            )
        })?;
        let size = usize::from_str_radix(size_line.trim(), 16).map_err(|error| {
            ProtocolError::new(
                ErrorKind::SerializationException,
                format!("Invalid chunked response size: {error}"),
            )
        })?;
        if size == 0 {
            break;
        }
        if after_size.len() < size + 2 {
            return Err(ProtocolError::new(
                ErrorKind::SerializationException,
                "Truncated chunked RustDB node response",
            ));
        }
        decoded.extend_from_slice(&after_size.as_bytes()[..size]);
        rest = &after_size[size + 2..];
    }
    String::from_utf8(decoded).map_err(|error| {
        ProtocolError::new(
            ErrorKind::SerializationException,
            format!("RustDB node returned non-UTF-8 chunked body: {error}"),
        )
    })
}

fn io_error(error: impl std::fmt::Display) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("RustDB node I/O error: {error}"),
    )
}

fn serde_error(error: impl std::fmt::Display) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::SerializationException,
        format!("RustDB node JSON error: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rustdb_node::{NodeConfig, serve};
    use rustdb_storage::test_support::run_storage_contract;
    use rustdb_storage_sqlite::SqliteStorage;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn parses_http_endpoint() {
        let endpoint = Endpoint::parse("http://127.0.0.1:9001/base/").unwrap();
        assert_eq!(endpoint.host_port, "127.0.0.1:9001");
        assert_eq!(endpoint.host_header, "127.0.0.1:9001");
        assert_eq!(endpoint.path("/v1/health"), "/base/v1/health");
        assert_eq!(endpoint.base_url(), "http://127.0.0.1:9001/base");
    }

    #[test]
    fn rejects_non_http_endpoint() {
        let error = RemoteStorage::new("https://127.0.0.1:9001").unwrap_err();
        assert_eq!(error.kind, ErrorKind::ValidationException);
    }

    #[test]
    fn decodes_chunked_response_body() {
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n";
        assert_eq!(parse_http_response(raw).unwrap(), "hello");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remote_storage_contract_against_node_when_enabled() {
        if std::env::var("RUSTDB_REMOTE_NODE_TEST").ok().as_deref() != Some("1") {
            eprintln!("skipping remote node storage contract; set RUSTDB_REMOTE_NODE_TEST=1");
            return;
        }

        let db_path = test_db_path();
        let _ = std::fs::remove_file(&db_path);
        let storage = SqliteStorage::open(&db_path).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            serve(
                listener,
                storage,
                NodeConfig::sqlite("contract-node", Some("secret".to_string())),
            )
            .await
            .unwrap();
        });

        let mut remote = RemoteStorage::new(format!("http://{addr}"))
            .unwrap()
            .with_token("secret");
        run_storage_contract(&mut remote);
        server.abort();
    }

    fn test_db_path() -> PathBuf {
        let dir =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/remote-storage-tests");
        std::fs::create_dir_all(&dir).unwrap();
        dir.join(format!(
            "rustdb-remote-storage-test-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }
}
