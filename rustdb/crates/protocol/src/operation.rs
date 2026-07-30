use std::collections::BTreeMap;

use crate::{AttributeMap, AttributeValue, ProtocolError, TableDefinition};
use serde::{Deserialize, Serialize};

const DYNAMODB_TARGET_PREFIX: &str = "DynamoDB_20120810.";
const STREAMS_TARGET_PREFIX: &str = "DynamoDBStreams_20120810.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub operation: OperationName,
    pub is_streams_operation: bool,
}

impl Target {
    pub fn parse(value: &str) -> Self {
        if let Some(name) = value.strip_prefix(DYNAMODB_TARGET_PREFIX) {
            return Self {
                operation: OperationName::from_name(name),
                is_streams_operation: false,
            };
        }

        if let Some(name) = value.strip_prefix(STREAMS_TARGET_PREFIX) {
            return Self {
                operation: OperationName::from_name(name),
                is_streams_operation: true,
            };
        }

        Self {
            operation: OperationName::Unknown(value.to_string()),
            is_streams_operation: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperationName {
    CreateTable,
    DescribeTable,
    ListTables,
    DeleteTable,
    PutItem,
    GetItem,
    DeleteItem,
    Scan,
    Query,
    UpdateItem,
    BatchGetItem,
    BatchWriteItem,
    TransactGetItems,
    TransactWriteItems,
    ListStreams,
    DescribeStream,
    GetShardIterator,
    GetRecords,
    UpdateTimeToLive,
    DescribeTimeToLive,
    SweepTimeToLive,
    ResetDatabase,
    SnapshotDatabase,
    RestoreSnapshot,
    SeedTable,
    ExecuteStatement,
    Unknown(String),
}

impl OperationName {
    pub fn from_name(name: &str) -> Self {
        match name {
            "CreateTable" => Self::CreateTable,
            "DescribeTable" => Self::DescribeTable,
            "ListTables" => Self::ListTables,
            "DeleteTable" => Self::DeleteTable,
            "PutItem" => Self::PutItem,
            "GetItem" => Self::GetItem,
            "DeleteItem" => Self::DeleteItem,
            "Scan" => Self::Scan,
            "Query" => Self::Query,
            "UpdateItem" => Self::UpdateItem,
            "BatchGetItem" => Self::BatchGetItem,
            "BatchWriteItem" => Self::BatchWriteItem,
            "TransactGetItems" => Self::TransactGetItems,
            "TransactWriteItems" => Self::TransactWriteItems,
            "ListStreams" => Self::ListStreams,
            "DescribeStream" => Self::DescribeStream,
            "GetShardIterator" => Self::GetShardIterator,
            "GetRecords" => Self::GetRecords,
            "UpdateTimeToLive" => Self::UpdateTimeToLive,
            "DescribeTimeToLive" => Self::DescribeTimeToLive,
            "SweepTimeToLive" => Self::SweepTimeToLive,
            "ResetDatabase" => Self::ResetDatabase,
            "SnapshotDatabase" => Self::SnapshotDatabase,
            "RestoreSnapshot" => Self::RestoreSnapshot,
            "SeedTable" => Self::SeedTable,
            "ExecuteStatement" => Self::ExecuteStatement,
            other => Self::Unknown(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    CreateTable(TableDefinition),
    DescribeTable {
        table_name: String,
    },
    ListTables,
    DeleteTable {
        table_name: String,
    },
    PutItem {
        table_name: String,
        item: AttributeMap,
        condition: Option<String>,
        expression: ExpressionContext,
        return_values: ReturnValues,
        return_consumed_capacity: ReturnConsumedCapacity,
    },
    GetItem {
        table_name: String,
        key: AttributeMap,
        return_consumed_capacity: ReturnConsumedCapacity,
    },
    DeleteItem {
        table_name: String,
        key: AttributeMap,
        condition: Option<String>,
        expression: ExpressionContext,
        return_values: ReturnValues,
        return_consumed_capacity: ReturnConsumedCapacity,
    },
    UpdateItem(UpdateItemRequest),
    BatchGetItem(BatchGetRequest),
    BatchWriteItem(BatchWriteRequest),
    TransactGetItems(TransactGetRequest),
    TransactWriteItems(TransactWriteRequest),
    ListStreams {
        table_name: Option<String>,
    },
    DescribeStream {
        stream_arn: String,
    },
    GetShardIterator(GetShardIteratorRequest),
    GetRecords {
        shard_iterator: String,
        limit: Option<usize>,
    },
    UpdateTimeToLive(UpdateTimeToLiveRequest),
    DescribeTimeToLive {
        table_name: String,
    },
    SweepTimeToLive {
        now_epoch_seconds: i64,
    },
    ResetDatabase,
    SnapshotDatabase {
        path: String,
    },
    RestoreSnapshot {
        path: String,
    },
    SeedTable {
        table_name: String,
        items: Vec<AttributeMap>,
    },
    Scan {
        table_name: String,
        options: ReadOptions,
    },
    Query(QueryRequest),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Response {
    TableDescription(TableDefinition),
    TableNames(Vec<String>),
    Item(Option<AttributeMap>),
    ItemWithCapacity {
        item: Option<AttributeMap>,
        consumed_capacity: Option<ConsumedCapacity>,
    },
    Attributes(Option<AttributeMap>),
    AttributesWithCapacity {
        attributes: Option<AttributeMap>,
        consumed_capacity: Option<ConsumedCapacity>,
    },
    Items(Vec<AttributeMap>),
    Read(ReadResult),
    BatchGet(BatchGetResult),
    BatchWrite(BatchWriteResult),
    TransactGet(TransactGetResult),
    TransactWrite,
    TransactWriteWithCapacity {
        consumed_capacity: Vec<ConsumedCapacity>,
    },
    StreamList(Vec<StreamSummary>),
    StreamDescription(StreamDescription),
    ShardIterator(String),
    StreamRecords(StreamRecordsResult),
    TimeToLiveDescription(TimeToLiveDescription),
    Utility(UtilityResult),
    Empty,
    EmptyWithCapacity {
        consumed_capacity: Option<ConsumedCapacity>,
    },
    Error(ProtocolError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSummary {
    pub stream_arn: String,
    pub table_name: String,
    pub stream_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamDescription {
    pub stream_arn: String,
    pub table_name: String,
    pub stream_label: String,
    pub stream_status: StreamStatus,
    pub stream_view_type: StreamViewType,
    pub shards: Vec<ShardDescription>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamStatus {
    Enabled,
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamViewType {
    NewAndOldImages,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardDescription {
    pub shard_id: String,
    pub starting_sequence_number: String,
    pub ending_sequence_number: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetShardIteratorRequest {
    pub stream_arn: String,
    pub shard_id: String,
    pub shard_iterator_type: ShardIteratorType,
    pub sequence_number: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardIteratorType {
    TrimHorizon,
    Latest,
    AtSequenceNumber,
    AfterSequenceNumber,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRecordsResult {
    pub records: Vec<StreamRecord>,
    pub next_shard_iterator: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRecord {
    pub event_id: String,
    pub event_name: StreamEventName,
    pub table_name: String,
    pub keys: AttributeMap,
    pub old_image: Option<AttributeMap>,
    pub new_image: Option<AttributeMap>,
    pub sequence_number: String,
    pub approximate_creation_date_time: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamEventName {
    Insert,
    Modify,
    Remove,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateTimeToLiveRequest {
    pub table_name: String,
    pub attribute_name: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeToLiveDescription {
    pub table_name: String,
    pub attribute_name: Option<String>,
    pub status: TimeToLiveStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeToLiveStatus {
    Enabled,
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UtilityResult {
    pub status: String,
    pub affected_count: Option<usize>,
    pub path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchGetRequest {
    pub request_items: BTreeMap<String, BatchGetTableRequest>,
    pub return_consumed_capacity: ReturnConsumedCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchGetTableRequest {
    pub keys: Vec<AttributeMap>,
    pub consistent_read: bool,
    pub projection: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchGetResult {
    pub responses: BTreeMap<String, Vec<AttributeMap>>,
    pub unprocessed_keys: BTreeMap<String, BatchGetTableRequest>,
    pub consumed_capacity: Vec<ConsumedCapacity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchWriteRequest {
    pub request_items: BTreeMap<String, Vec<BatchWriteItem>>,
    pub return_consumed_capacity: ReturnConsumedCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchWriteItem {
    Put { item: AttributeMap },
    Delete { key: AttributeMap },
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchWriteResult {
    pub unprocessed_items: BTreeMap<String, Vec<BatchWriteItem>>,
    pub consumed_capacity: Vec<ConsumedCapacity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactGetRequest {
    pub items: Vec<TransactGetItem>,
    pub return_consumed_capacity: ReturnConsumedCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactGetItem {
    pub table_name: String,
    pub key: AttributeMap,
    pub projection: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TransactGetResult {
    pub responses: Vec<Option<AttributeMap>>,
    pub consumed_capacity: Vec<ConsumedCapacity>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactWriteRequest {
    pub items: Vec<TransactWriteItem>,
    pub client_request_token: Option<String>,
    pub return_consumed_capacity: ReturnConsumedCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactWriteItem {
    Put {
        table_name: String,
        item: AttributeMap,
        condition: Option<String>,
        expression: ExpressionContext,
    },
    Update(UpdateItemRequest),
    Delete {
        table_name: String,
        key: AttributeMap,
        condition: Option<String>,
        expression: ExpressionContext,
    },
    ConditionCheck {
        table_name: String,
        key: AttributeMap,
        condition: String,
        expression: ExpressionContext,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryRequest {
    pub table_name: String,
    pub key_condition: KeyCondition,
    pub scan_index_forward: bool,
    pub options: ReadOptions,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyCondition {
    pub partition_key: String,
    pub partition_value: AttributeValue,
    pub sort_key: Option<String>,
    pub sort_condition: Option<SortCondition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SortCondition {
    Equal(AttributeValue),
    BeginsWith(AttributeValue),
    Between {
        lower: AttributeValue,
        upper: AttributeValue,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadOptions {
    pub index_name: Option<String>,
    pub limit: Option<usize>,
    pub exclusive_start_key: Option<AttributeMap>,
    pub consistent_read: bool,
    pub select: Select,
    pub projection: Option<Vec<String>>,
    pub return_consumed_capacity: ReturnConsumedCapacity,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            index_name: None,
            limit: None,
            exclusive_start_key: None,
            consistent_read: false,
            select: Select::AllAttributes,
            projection: None,
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Select {
    AllAttributes,
    SpecificAttributes,
    Count,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReadResult {
    pub items: Vec<AttributeMap>,
    pub count: usize,
    pub scanned_count: usize,
    pub last_evaluated_key: Option<AttributeMap>,
    pub select: Select,
    pub consumed_capacity: Option<ConsumedCapacity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExpressionContext {
    pub names: BTreeMap<String, String>,
    pub values: AttributeMap,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateItemRequest {
    pub table_name: String,
    pub key: AttributeMap,
    pub update_expression: String,
    pub condition: Option<String>,
    pub expression: ExpressionContext,
    pub return_values: ReturnValues,
    pub return_consumed_capacity: ReturnConsumedCapacity,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ReturnValues {
    #[default]
    None,
    AllOld,
    AllNew,
    UpdatedOld,
    UpdatedNew,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReturnConsumedCapacity {
    #[default]
    None,
    Total,
    Indexes,
}

impl ReturnConsumedCapacity {
    pub fn should_return(self) -> bool {
        !matches!(self, Self::None)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConsumedCapacity {
    pub table_name: Option<String>,
    pub capacity_units: f64,
}
