use serde::{Deserialize, Serialize};

use rustdb_protocol::{
    AttributeMap, AttributeValue, ConsumedCapacity, ErrorKind, Key, ProtocolError, StreamEventName,
    TableDefinition,
};
use rustdb_storage::{OperationResult, ReadPage, SortKeyCondition, StreamRecordDraft, TtlConfig};

pub const NODE_PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeHealth {
    pub node_id: String,
    pub protocol_version: u32,
    pub storage_kind: String,
    pub storage_schema_version: String,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCapabilities {
    pub protocol_version: u32,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeError {
    pub kind: String,
    pub message: String,
}

impl From<ProtocolError> for NodeError {
    fn from(error: ProtocolError) -> Self {
        Self {
            kind: error.kind.aws_name().to_string(),
            message: error.message,
        }
    }
}

impl NodeError {
    pub fn into_protocol_error(self) -> ProtocolError {
        ProtocolError::new(error_kind_from_name(&self.kind), self.message)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeResult<T> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ok: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<NodeError>,
}

impl<T> NodeResult<T> {
    pub fn ok(output: T) -> Self {
        Self {
            ok: Some(output),
            error: None,
        }
    }

    pub fn error(error: ProtocolError) -> Self {
        Self {
            ok: None,
            error: Some(error.into()),
        }
    }

    pub fn into_result(self) -> Result<T, ProtocolError> {
        match (self.ok, self.error) {
            (Some(output), None) => Ok(output),
            (None, Some(error)) => Err(error.into_protocol_error()),
            _ => Err(ProtocolError::new(
                ErrorKind::SerializationException,
                "Invalid RustDB node response envelope",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeOperationResult<T> {
    pub output: T,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<NodeConsumedCapacity>,
}

impl<T> From<OperationResult<T>> for NodeOperationResult<T> {
    fn from(result: OperationResult<T>) -> Self {
        Self {
            output: result.output,
            consumed_capacity: result.consumed_capacity.map(Into::into),
        }
    }
}

impl<T> NodeOperationResult<T> {
    pub fn into_operation_result(self) -> OperationResult<T> {
        OperationResult {
            output: self.output,
            consumed_capacity: self.consumed_capacity.map(Into::into),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeConsumedCapacity {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_name: Option<String>,
    pub capacity_units: f64,
}

impl From<ConsumedCapacity> for NodeConsumedCapacity {
    fn from(value: ConsumedCapacity) -> Self {
        Self {
            table_name: value.table_name,
            capacity_units: value.capacity_units,
        }
    }
}

impl From<NodeConsumedCapacity> for ConsumedCapacity {
    fn from(value: NodeConsumedCapacity) -> Self {
        Self {
            table_name: value.table_name,
            capacity_units: value.capacity_units,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeKey {
    pub partition: AttributeValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<AttributeValue>,
}

impl From<Key> for NodeKey {
    fn from(value: Key) -> Self {
        Self {
            partition: value.partition,
            sort: value.sort,
        }
    }
}

impl From<NodeKey> for Key {
    fn from(value: NodeKey) -> Self {
        Self {
            partition: value.partition,
            sort: value.sort,
        }
    }
}

impl From<&Key> for NodeKey {
    fn from(value: &Key) -> Self {
        Self {
            partition: value.partition.clone(),
            sort: value.sort.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeSortKeyCondition {
    Equal {
        value: AttributeValue,
    },
    BeginsWith {
        value: AttributeValue,
    },
    Between {
        lower: AttributeValue,
        upper: AttributeValue,
    },
}

impl From<SortKeyCondition> for NodeSortKeyCondition {
    fn from(value: SortKeyCondition) -> Self {
        match value {
            SortKeyCondition::Equal(value) => Self::Equal { value },
            SortKeyCondition::BeginsWith(value) => Self::BeginsWith { value },
            SortKeyCondition::Between { lower, upper } => Self::Between { lower, upper },
        }
    }
}

impl From<NodeSortKeyCondition> for SortKeyCondition {
    fn from(value: NodeSortKeyCondition) -> Self {
        match value {
            NodeSortKeyCondition::Equal { value } => Self::Equal(value),
            NodeSortKeyCondition::BeginsWith { value } => Self::BeginsWith(value),
            NodeSortKeyCondition::Between { lower, upper } => Self::Between { lower, upper },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeReadPage {
    pub items: Vec<AttributeMap>,
    pub scanned_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_evaluated_key: Option<AttributeMap>,
}

impl From<ReadPage> for NodeReadPage {
    fn from(value: ReadPage) -> Self {
        Self {
            items: value.items,
            scanned_count: value.scanned_count,
            last_evaluated_key: value.last_evaluated_key,
        }
    }
}

impl From<NodeReadPage> for ReadPage {
    fn from(value: NodeReadPage) -> Self {
        Self {
            items: value.items,
            scanned_count: value.scanned_count,
            last_evaluated_key: value.last_evaluated_key,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeTtlConfig {
    pub attribute_name: String,
    pub enabled: bool,
}

impl From<TtlConfig> for NodeTtlConfig {
    fn from(value: TtlConfig) -> Self {
        Self {
            attribute_name: value.attribute_name,
            enabled: value.enabled,
        }
    }
}

impl From<NodeTtlConfig> for TtlConfig {
    fn from(value: NodeTtlConfig) -> Self {
        Self {
            attribute_name: value.attribute_name,
            enabled: value.enabled,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStreamRecordDraft {
    pub event_name: StreamEventName,
    pub table_name: String,
    pub keys: AttributeMap,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old_image: Option<AttributeMap>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_image: Option<AttributeMap>,
}

impl From<StreamRecordDraft> for NodeStreamRecordDraft {
    fn from(value: StreamRecordDraft) -> Self {
        Self {
            event_name: value.event_name,
            table_name: value.table_name,
            keys: value.keys,
            old_image: value.old_image,
            new_image: value.new_image,
        }
    }
}

impl From<NodeStreamRecordDraft> for StreamRecordDraft {
    fn from(value: NodeStreamRecordDraft) -> Self {
        Self {
            event_name: value.event_name,
            table_name: value.table_name,
            keys: value.keys,
            old_image: value.old_image,
            new_image: value.new_image,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateTableRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub definition: TableDefinition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMetadataRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListTablesRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteTableRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutItemRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
    pub key: NodeKey,
    pub item: AttributeMap,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetItemRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
    pub key: NodeKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteItemRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
    pub key: NodeKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_start_key: Option<NodeKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
    pub partition: AttributeValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort_condition: Option<NodeSortKeyCondition>,
    #[serde(default = "default_scan_index_forward")]
    pub scan_index_forward: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_start_key: Option<NodeKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetTtlConfigRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
    pub config: NodeTtlConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TtlConfigRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendStreamRecordRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub record: NodeStreamRecordDraft,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRecordsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub table_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResetStorageRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

pub fn default_capabilities() -> Vec<String> {
    ["table", "item", "query", "scan", "ttl", "streams", "reset"]
        .into_iter()
        .map(str::to_string)
        .collect()
}

fn default_scan_index_forward() -> bool {
    true
}

fn error_kind_from_name(name: &str) -> ErrorKind {
    match name {
        "ValidationException" => ErrorKind::ValidationException,
        "ResourceNotFoundException" => ErrorKind::ResourceNotFoundException,
        "ResourceInUseException" => ErrorKind::ResourceInUseException,
        "ConditionalCheckFailedException" => ErrorKind::ConditionalCheckFailedException,
        "TransactionCanceledException" => ErrorKind::TransactionCanceledException,
        "SerializationException" => ErrorKind::SerializationException,
        "UnknownOperationException" => ErrorKind::UnknownOperationException,
        "InternalServerError" => ErrorKind::InternalServerError,
        _ => ErrorKind::InternalServerError,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use rustdb_protocol::{IndexProjection, KeySchema, KeyType, TableStatus};

    use super::*;

    #[test]
    fn get_item_request_uses_attribute_value_json() {
        let request = GetItemRequest {
            request_id: Some("req-1".to_string()),
            table_name: "Users".to_string(),
            key: NodeKey {
                partition: AttributeValue::S("user#1".to_string()),
                sort: None,
            },
        };

        let encoded = serde_json::to_value(&request).unwrap();
        assert_eq!(
            encoded,
            json!({
                "request_id": "req-1",
                "table_name": "Users",
                "key": {
                    "partition": { "S": "user#1" }
                }
            })
        );
        let decoded: GetItemRequest = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, request);
    }

    #[test]
    fn node_result_round_trips_success_and_error() {
        let ok = NodeResult::ok(NodeOperationResult {
            output: Some(AttributeMap::from([(
                "pk".to_string(),
                AttributeValue::S("user#1".to_string()),
            )])),
            consumed_capacity: Some(NodeConsumedCapacity {
                table_name: Some("Users".to_string()),
                capacity_units: 1.0,
            }),
        });
        let encoded = serde_json::to_value(&ok).unwrap();
        assert!(encoded.get("error").is_none());
        let decoded: NodeResult<NodeOperationResult<Option<AttributeMap>>> =
            serde_json::from_value(encoded).unwrap();
        assert!(decoded.into_result().unwrap().output.is_some());

        let error = NodeResult::<()>::error(ProtocolError::new(
            ErrorKind::ResourceNotFoundException,
            "Table not found: Users",
        ));
        let encoded = serde_json::to_value(&error).unwrap();
        assert_eq!(encoded["error"]["kind"], "ResourceNotFoundException");
        let decoded: NodeResult<()> = serde_json::from_value(encoded).unwrap();
        let error = decoded.into_result().unwrap_err();
        assert_eq!(error.kind, ErrorKind::ResourceNotFoundException);
    }

    #[test]
    fn table_definition_remains_plain_rustdb_dto() {
        let request = CreateTableRequest {
            request_id: None,
            definition: TableDefinition {
                name: "Users".to_string(),
                key_schema: KeySchema {
                    partition_key: "pk".to_string(),
                    partition_key_type: KeyType::S,
                    sort_key: None,
                    sort_key_type: None,
                },
                global_secondary_indexes: Vec::new(),
                local_secondary_indexes: Vec::new(),
                status: TableStatus::Active,
            },
        };
        let encoded = serde_json::to_value(&request).unwrap();
        assert_eq!(encoded["definition"]["name"], "Users");
        assert!(
            encoded["definition"]["global_secondary_indexes"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            encoded["definition"]["key_schema"]["partition_key_type"],
            json!("S")
        );
        assert_eq!(
            serde_json::from_value::<CreateTableRequest>(encoded).unwrap(),
            request
        );

        let _projection = IndexProjection::All;
    }
}
