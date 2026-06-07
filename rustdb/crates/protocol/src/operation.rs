use std::collections::BTreeMap;

use crate::{AttributeMap, AttributeValue, ProtocolError, TableDefinition};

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
    },
    GetItem {
        table_name: String,
        key: AttributeMap,
    },
    DeleteItem {
        table_name: String,
        key: AttributeMap,
        condition: Option<String>,
        expression: ExpressionContext,
        return_values: ReturnValues,
    },
    UpdateItem(UpdateItemRequest),
    BatchGetItem(BatchGetRequest),
    BatchWriteItem(BatchWriteRequest),
    TransactGetItems(TransactGetRequest),
    TransactWriteItems(TransactWriteRequest),
    Scan {
        table_name: String,
        options: ReadOptions,
    },
    Query(QueryRequest),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    TableDescription(TableDefinition),
    TableNames(Vec<String>),
    Item(Option<AttributeMap>),
    Attributes(Option<AttributeMap>),
    Items(Vec<AttributeMap>),
    Read(ReadResult),
    BatchGet(BatchGetResult),
    BatchWrite(BatchWriteResult),
    TransactGet(TransactGetResult),
    TransactWrite,
    Empty,
    Error(ProtocolError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchGetRequest {
    pub request_items: BTreeMap<String, BatchGetTableRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchGetTableRequest {
    pub keys: Vec<AttributeMap>,
    pub consistent_read: bool,
    pub projection: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchGetResult {
    pub responses: BTreeMap<String, Vec<AttributeMap>>,
    pub unprocessed_keys: BTreeMap<String, BatchGetTableRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchWriteRequest {
    pub request_items: BTreeMap<String, Vec<BatchWriteItem>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchWriteItem {
    Put { item: AttributeMap },
    Delete { key: AttributeMap },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchWriteResult {
    pub unprocessed_items: BTreeMap<String, Vec<BatchWriteItem>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactGetRequest {
    pub items: Vec<TransactGetItem>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactGetItem {
    pub table_name: String,
    pub key: AttributeMap,
    pub projection: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactGetResult {
    pub responses: Vec<Option<AttributeMap>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactWriteRequest {
    pub items: Vec<TransactWriteItem>,
    pub client_request_token: Option<String>,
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
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Select {
    AllAttributes,
    SpecificAttributes,
    Count,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadResult {
    pub items: Vec<AttributeMap>,
    pub count: usize,
    pub scanned_count: usize,
    pub last_evaluated_key: Option<AttributeMap>,
    pub select: Select,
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
