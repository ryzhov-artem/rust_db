use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    AttributeMap, AttributeValue, BatchGetRequest, BatchGetResult, BatchGetTableRequest,
    BatchWriteItem, BatchWriteRequest, BatchWriteResult, ConsumedCapacity, ErrorKind,
    ExpressionContext, IndexKind, IndexProjection, KeyCondition, KeySchema, KeyType, OperationName,
    ProtocolError, QueryRequest, ReadOptions, ReadResult, Request, Response,
    ReturnConsumedCapacity, ReturnValues, SecondaryIndexDefinition, Select, ShardDescription,
    ShardIteratorType, SortCondition, StreamDescription, StreamEventName, StreamRecord,
    StreamRecordsResult, StreamStatus, StreamSummary, StreamViewType, TableDefinition, TableStatus,
    TimeToLiveDescription, TimeToLiveStatus, TransactGetItem, TransactGetRequest,
    TransactGetResult, TransactWriteItem, TransactWriteRequest, UpdateItemRequest,
    UpdateTimeToLiveRequest, UtilityResult,
};

pub fn decode_request(operation: &OperationName, body: &str) -> Result<Request, ProtocolError> {
    match operation {
        OperationName::CreateTable => {
            let dto: CreateTableRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::DescribeTable => {
            let dto: TableNameRequestDto = parse_json(body)?;
            Ok(Request::DescribeTable {
                table_name: dto.table_name,
            })
        }
        OperationName::ListTables => {
            let _: serde_json::Value = parse_json(body)?;
            Ok(Request::ListTables)
        }
        OperationName::DeleteTable => {
            let dto: TableNameRequestDto = parse_json(body)?;
            Ok(Request::DeleteTable {
                table_name: dto.table_name,
            })
        }
        OperationName::PutItem => {
            let dto: PutItemRequestDto = parse_json(body)?;
            let expression = dto.expression_context();
            let return_values = parse_return_values(dto.return_values.as_deref())?;
            let return_consumed_capacity =
                parse_return_consumed_capacity(dto.return_consumed_capacity.as_deref())?;
            Ok(Request::PutItem {
                table_name: dto.table_name,
                item: dto.item,
                condition: dto.condition_expression,
                expression,
                return_values,
                return_consumed_capacity,
            })
        }
        OperationName::GetItem => {
            let dto: KeyedItemRequestDto = parse_json(body)?;
            let return_consumed_capacity =
                parse_return_consumed_capacity(dto.return_consumed_capacity.as_deref())?;
            Ok(Request::GetItem {
                table_name: dto.table_name,
                key: dto.key,
                return_consumed_capacity,
            })
        }
        OperationName::DeleteItem => {
            let dto: KeyedItemRequestDto = parse_json(body)?;
            let expression = dto.expression_context();
            let return_values = parse_return_values(dto.return_values.as_deref())?;
            let return_consumed_capacity =
                parse_return_consumed_capacity(dto.return_consumed_capacity.as_deref())?;
            Ok(Request::DeleteItem {
                table_name: dto.table_name,
                key: dto.key,
                condition: dto.condition_expression,
                expression,
                return_values,
                return_consumed_capacity,
            })
        }
        OperationName::Scan => {
            let dto: ScanRequestDto = parse_json(body)?;
            let table_name = dto.table_name.clone();
            let options = dto.try_read_options()?;
            Ok(Request::Scan {
                table_name,
                options,
            })
        }
        OperationName::Query => {
            let dto: QueryRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::UpdateItem => {
            let dto: UpdateItemRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::BatchGetItem => {
            let dto: BatchGetItemRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::BatchWriteItem => {
            let dto: BatchWriteItemRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::TransactGetItems => {
            let dto: TransactGetItemsRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::TransactWriteItems => {
            let dto: TransactWriteItemsRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::ListStreams => {
            let dto: ListStreamsRequestDto = parse_json(body)?;
            Ok(Request::ListStreams {
                table_name: dto.table_name,
            })
        }
        OperationName::DescribeStream => {
            let dto: DescribeStreamRequestDto = parse_json(body)?;
            Ok(Request::DescribeStream {
                stream_arn: dto.stream_arn,
            })
        }
        OperationName::GetShardIterator => {
            let dto: GetShardIteratorRequestDto = parse_json(body)?;
            dto.try_into()
        }
        OperationName::GetRecords => {
            let dto: GetRecordsRequestDto = parse_json(body)?;
            Ok(Request::GetRecords {
                shard_iterator: dto.shard_iterator,
                limit: dto.limit,
            })
        }
        OperationName::UpdateTimeToLive => {
            let dto: UpdateTimeToLiveRequestDto = parse_json(body)?;
            Ok(Request::UpdateTimeToLive(UpdateTimeToLiveRequest {
                table_name: dto.table_name,
                attribute_name: dto.time_to_live_specification.attribute_name,
                enabled: dto.time_to_live_specification.enabled,
            }))
        }
        OperationName::DescribeTimeToLive => {
            let dto: TableNameRequestDto = parse_json(body)?;
            Ok(Request::DescribeTimeToLive {
                table_name: dto.table_name,
            })
        }
        OperationName::SweepTimeToLive => {
            let dto: SweepTimeToLiveRequestDto = parse_json(body)?;
            Ok(Request::SweepTimeToLive {
                now_epoch_seconds: dto.now_epoch_seconds,
            })
        }
        OperationName::ResetDatabase => {
            let _: serde_json::Value = parse_json(body)?;
            Ok(Request::ResetDatabase)
        }
        OperationName::SnapshotDatabase => {
            let dto: PathRequestDto = parse_json(body)?;
            Ok(Request::SnapshotDatabase { path: dto.path })
        }
        OperationName::RestoreSnapshot => {
            let dto: PathRequestDto = parse_json(body)?;
            Ok(Request::RestoreSnapshot { path: dto.path })
        }
        OperationName::SeedTable => {
            let dto: SeedTableRequestDto = parse_json(body)?;
            Ok(Request::SeedTable {
                table_name: dto.table_name,
                items: dto.items,
            })
        }
        OperationName::Unknown(name) => Err(ProtocolError::new(
            ErrorKind::UnknownOperationException,
            format!("Unknown operation: {name}"),
        )),
        unsupported => Err(ProtocolError::new(
            ErrorKind::UnknownOperationException,
            format!("Unsupported operation in current protocol phase: {unsupported:?}"),
        )),
    }
}

pub fn encode_response(_operation: &OperationName, response: &Response) -> serde_json::Value {
    match response {
        Response::TableDescription(definition) => serde_json::json!({
            "Table": TableDescriptionDto::from(definition)
        }),
        Response::TableNames(table_names) => serde_json::json!({
            "TableNames": table_names
        }),
        Response::Item(Some(item)) => serde_json::json!({
            "Item": item
        }),
        Response::Item(None) => serde_json::json!({}),
        Response::ItemWithCapacity {
            item,
            consumed_capacity,
        } => {
            let mut value = serde_json::Map::new();
            if let Some(item) = item {
                value.insert("Item".to_string(), serde_json::json!(item));
            }
            insert_consumed_capacity(&mut value, consumed_capacity.as_ref());
            serde_json::Value::Object(value)
        }
        Response::Attributes(Some(item)) => serde_json::json!({
            "Attributes": item
        }),
        Response::Attributes(None) => serde_json::json!({}),
        Response::AttributesWithCapacity {
            attributes,
            consumed_capacity,
        } => {
            let mut value = serde_json::Map::new();
            if let Some(attributes) = attributes {
                value.insert("Attributes".to_string(), serde_json::json!(attributes));
            }
            insert_consumed_capacity(&mut value, consumed_capacity.as_ref());
            serde_json::Value::Object(value)
        }
        Response::Items(items) => serde_json::json!({
            "Items": items,
            "Count": items.len(),
            "ScannedCount": items.len()
        }),
        Response::Read(result) => encode_read_result(result),
        Response::BatchGet(result) => encode_batch_get_result(result),
        Response::BatchWrite(result) => encode_batch_write_result(result),
        Response::TransactGet(result) => encode_transact_get_result(result),
        Response::TransactWrite => serde_json::json!({}),
        Response::TransactWriteWithCapacity { consumed_capacity } => {
            let mut value = serde_json::Map::new();
            insert_consumed_capacity_list(&mut value, consumed_capacity);
            serde_json::Value::Object(value)
        }
        Response::StreamList(streams) => encode_stream_list(streams),
        Response::StreamDescription(description) => encode_stream_description(description),
        Response::ShardIterator(iterator) => serde_json::json!({
            "ShardIterator": iterator
        }),
        Response::StreamRecords(result) => encode_stream_records(result),
        Response::TimeToLiveDescription(description) => encode_ttl_description(description),
        Response::Utility(result) => encode_utility_result(result),
        Response::Empty => serde_json::json!({}),
        Response::EmptyWithCapacity { consumed_capacity } => {
            let mut value = serde_json::Map::new();
            insert_consumed_capacity(&mut value, consumed_capacity.as_ref());
            serde_json::Value::Object(value)
        }
        Response::Error(error) => error.to_json_value(),
    }
}

fn parse_json<T>(body: &str) -> Result<T, ProtocolError>
where
    T: for<'de> Deserialize<'de>,
{
    serde_json::from_str(body).map_err(|err| {
        ProtocolError::new(
            ErrorKind::SerializationException,
            format!("Could not parse request JSON: {err}"),
        )
    })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CreateTableRequestDto {
    table_name: String,
    key_schema: Vec<KeySchemaElementDto>,
    attribute_definitions: Vec<AttributeDefinitionDto>,
    global_secondary_indexes: Option<Vec<SecondaryIndexRequestDto>>,
    local_secondary_indexes: Option<Vec<SecondaryIndexRequestDto>>,
}

impl TryFrom<CreateTableRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: CreateTableRequestDto) -> Result<Self, Self::Error> {
        let attr_types = value
            .attribute_definitions
            .into_iter()
            .map(|definition| {
                Ok((
                    definition.attribute_name,
                    parse_key_type(&definition.attribute_type)?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>, ProtocolError>>()?;

        let key_schema = parse_key_schema(value.key_schema, &attr_types)?;
        let mut definition = TableDefinition::active(value.table_name, key_schema);
        definition.global_secondary_indexes = parse_secondary_indexes(
            value.global_secondary_indexes.unwrap_or_default(),
            IndexKind::Global,
            &attr_types,
        )?;
        definition.local_secondary_indexes = parse_secondary_indexes(
            value.local_secondary_indexes.unwrap_or_default(),
            IndexKind::Local,
            &attr_types,
        )?;

        Ok(Request::CreateTable(definition))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct KeySchemaElementDto {
    attribute_name: String,
    key_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AttributeDefinitionDto {
    attribute_name: String,
    attribute_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SecondaryIndexRequestDto {
    index_name: String,
    key_schema: Vec<KeySchemaElementDto>,
    projection: Option<ProjectionDto>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ProjectionDto {
    projection_type: Option<String>,
    non_key_attributes: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TableNameRequestDto {
    table_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListStreamsRequestDto {
    table_name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DescribeStreamRequestDto {
    stream_arn: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct GetShardIteratorRequestDto {
    stream_arn: String,
    shard_id: String,
    shard_iterator_type: String,
    sequence_number: Option<String>,
}

impl TryFrom<GetShardIteratorRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: GetShardIteratorRequestDto) -> Result<Self, Self::Error> {
        let shard_iterator_type = match value.shard_iterator_type.as_str() {
            "TRIM_HORIZON" => ShardIteratorType::TrimHorizon,
            "LATEST" => ShardIteratorType::Latest,
            "AT_SEQUENCE_NUMBER" => ShardIteratorType::AtSequenceNumber,
            "AFTER_SEQUENCE_NUMBER" => ShardIteratorType::AfterSequenceNumber,
            other => {
                return Err(ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Unsupported ShardIteratorType: {other}"),
                ));
            }
        };

        Ok(Request::GetShardIterator(crate::GetShardIteratorRequest {
            stream_arn: value.stream_arn,
            shard_id: value.shard_id,
            shard_iterator_type,
            sequence_number: value.sequence_number,
        }))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct GetRecordsRequestDto {
    shard_iterator: String,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UpdateTimeToLiveRequestDto {
    table_name: String,
    time_to_live_specification: TimeToLiveSpecificationDto,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TimeToLiveSpecificationDto {
    attribute_name: String,
    enabled: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SweepTimeToLiveRequestDto {
    now_epoch_seconds: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PathRequestDto {
    path: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SeedTableRequestDto {
    table_name: String,
    items: Vec<AttributeMap>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ReadOptionsDto {
    index_name: Option<String>,
    limit: Option<usize>,
    exclusive_start_key: Option<AttributeMap>,
    consistent_read: Option<bool>,
    select: Option<String>,
    projection_expression: Option<String>,
    return_consumed_capacity: Option<String>,
}

impl ReadOptionsDto {
    fn into_read_options(
        self,
        names: Option<&BTreeMap<String, String>>,
    ) -> Result<ReadOptions, ProtocolError> {
        if self.limit == Some(0) {
            return Err(ProtocolError::new(
                ErrorKind::ValidationException,
                "Limit must be greater than 0",
            ));
        }

        let projection = match self.projection_expression {
            Some(expression) => Some(parse_projection_expression(&expression, names)?),
            None => None,
        };

        let select = match self.select.as_deref() {
            None => {
                if projection.is_some() {
                    Select::SpecificAttributes
                } else {
                    Select::AllAttributes
                }
            }
            Some("ALL_ATTRIBUTES") => Select::AllAttributes,
            Some("SPECIFIC_ATTRIBUTES") => Select::SpecificAttributes,
            Some("COUNT") => Select::Count,
            Some(other) => {
                return Err(ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Unsupported Select value: {other}"),
                ));
            }
        };

        if matches!(select, Select::SpecificAttributes) && projection.is_none() {
            return Err(ProtocolError::new(
                ErrorKind::ValidationException,
                "SPECIFIC_ATTRIBUTES requires ProjectionExpression",
            ));
        }

        Ok(ReadOptions {
            index_name: self.index_name,
            limit: self.limit,
            exclusive_start_key: self.exclusive_start_key,
            consistent_read: self.consistent_read.unwrap_or(false),
            select,
            projection,
            return_consumed_capacity: parse_return_consumed_capacity(
                self.return_consumed_capacity.as_deref(),
            )?,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PutItemRequestDto {
    table_name: String,
    item: AttributeMap,
    condition_expression: Option<String>,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
    return_values: Option<String>,
    return_consumed_capacity: Option<String>,
}

impl PutItemRequestDto {
    fn expression_context(&self) -> ExpressionContext {
        ExpressionContext {
            names: self
                .expression_attribute_names
                .as_ref()
                .cloned()
                .unwrap_or_default(),
            values: self
                .expression_attribute_values
                .as_ref()
                .cloned()
                .unwrap_or_default(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct KeyedItemRequestDto {
    table_name: String,
    key: AttributeMap,
    condition_expression: Option<String>,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
    return_values: Option<String>,
    return_consumed_capacity: Option<String>,
}

impl KeyedItemRequestDto {
    fn expression_context(&self) -> ExpressionContext {
        ExpressionContext {
            names: self
                .expression_attribute_names
                .as_ref()
                .cloned()
                .unwrap_or_default(),
            values: self
                .expression_attribute_values
                .as_ref()
                .cloned()
                .unwrap_or_default(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UpdateItemRequestDto {
    table_name: String,
    key: AttributeMap,
    update_expression: String,
    condition_expression: Option<String>,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
    return_values: Option<String>,
    return_consumed_capacity: Option<String>,
}

impl TryFrom<UpdateItemRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: UpdateItemRequestDto) -> Result<Self, Self::Error> {
        Ok(Request::UpdateItem(UpdateItemRequest {
            table_name: value.table_name,
            key: value.key,
            update_expression: value.update_expression,
            condition: value.condition_expression,
            expression: ExpressionContext {
                names: value.expression_attribute_names.unwrap_or_default(),
                values: value.expression_attribute_values.unwrap_or_default(),
            },
            return_values: parse_return_values(value.return_values.as_deref())?,
            return_consumed_capacity: parse_return_consumed_capacity(
                value.return_consumed_capacity.as_deref(),
            )?,
        }))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchGetItemRequestDto {
    request_items: BTreeMap<String, BatchGetTableRequestDto>,
    return_consumed_capacity: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchGetTableRequestDto {
    keys: Vec<AttributeMap>,
    consistent_read: Option<bool>,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    projection_expression: Option<String>,
}

impl TryFrom<BatchGetItemRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: BatchGetItemRequestDto) -> Result<Self, Self::Error> {
        let mut request_items = BTreeMap::new();
        for (table_name, request) in value.request_items {
            let projection = match request.projection_expression {
                Some(expression) => Some(parse_projection_expression(
                    &expression,
                    request.expression_attribute_names.as_ref(),
                )?),
                None => None,
            };
            request_items.insert(
                table_name,
                BatchGetTableRequest {
                    keys: request.keys,
                    consistent_read: request.consistent_read.unwrap_or(false),
                    projection,
                },
            );
        }
        Ok(Request::BatchGetItem(BatchGetRequest {
            request_items,
            return_consumed_capacity: parse_return_consumed_capacity(
                value.return_consumed_capacity.as_deref(),
            )?,
        }))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchWriteItemRequestDto {
    request_items: BTreeMap<String, Vec<BatchWriteActionDto>>,
    return_consumed_capacity: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchWriteActionDto {
    put_request: Option<BatchWritePutDto>,
    delete_request: Option<BatchWriteDeleteDto>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchWritePutDto {
    item: AttributeMap,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchWriteDeleteDto {
    key: AttributeMap,
}

impl TryFrom<BatchWriteItemRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: BatchWriteItemRequestDto) -> Result<Self, Self::Error> {
        let mut request_items = BTreeMap::new();
        for (table_name, actions) in value.request_items {
            let mut converted = Vec::new();
            for action in actions {
                match (action.put_request, action.delete_request) {
                    (Some(put), None) => converted.push(BatchWriteItem::Put { item: put.item }),
                    (None, Some(delete)) => {
                        converted.push(BatchWriteItem::Delete { key: delete.key });
                    }
                    _ => {
                        return Err(ProtocolError::new(
                            ErrorKind::ValidationException,
                            "Each BatchWriteItem action must contain exactly one PutRequest or DeleteRequest",
                        ));
                    }
                }
            }
            request_items.insert(table_name, converted);
        }
        Ok(Request::BatchWriteItem(BatchWriteRequest {
            request_items,
            return_consumed_capacity: parse_return_consumed_capacity(
                value.return_consumed_capacity.as_deref(),
            )?,
        }))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactGetItemsRequestDto {
    transact_items: Vec<TransactGetActionDto>,
    return_consumed_capacity: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactGetActionDto {
    get: TransactGetDto,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactGetDto {
    table_name: String,
    key: AttributeMap,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    projection_expression: Option<String>,
}

impl TryFrom<TransactGetItemsRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: TransactGetItemsRequestDto) -> Result<Self, Self::Error> {
        let mut items = Vec::new();
        for action in value.transact_items {
            let projection = match action.get.projection_expression {
                Some(expression) => Some(parse_projection_expression(
                    &expression,
                    action.get.expression_attribute_names.as_ref(),
                )?),
                None => None,
            };
            items.push(TransactGetItem {
                table_name: action.get.table_name,
                key: action.get.key,
                projection,
            });
        }
        Ok(Request::TransactGetItems(TransactGetRequest {
            items,
            return_consumed_capacity: parse_return_consumed_capacity(
                value.return_consumed_capacity.as_deref(),
            )?,
        }))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactWriteItemsRequestDto {
    transact_items: Vec<TransactWriteActionDto>,
    client_request_token: Option<String>,
    return_consumed_capacity: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactWriteActionDto {
    put: Option<TransactPutDto>,
    update: Option<TransactUpdateDto>,
    delete: Option<TransactDeleteDto>,
    condition_check: Option<TransactConditionCheckDto>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactPutDto {
    table_name: String,
    item: AttributeMap,
    condition_expression: Option<String>,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactUpdateDto {
    table_name: String,
    key: AttributeMap,
    update_expression: String,
    condition_expression: Option<String>,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactDeleteDto {
    table_name: String,
    key: AttributeMap,
    condition_expression: Option<String>,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactConditionCheckDto {
    table_name: String,
    key: AttributeMap,
    condition_expression: String,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
}

impl TryFrom<TransactWriteItemsRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: TransactWriteItemsRequestDto) -> Result<Self, Self::Error> {
        let mut items = Vec::new();
        for action in value.transact_items {
            items.push(transact_write_action(action)?);
        }
        Ok(Request::TransactWriteItems(TransactWriteRequest {
            items,
            client_request_token: value.client_request_token,
            return_consumed_capacity: parse_return_consumed_capacity(
                value.return_consumed_capacity.as_deref(),
            )?,
        }))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ScanRequestDto {
    table_name: String,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    #[serde(flatten)]
    read_options: ReadOptionsDto,
}

impl ScanRequestDto {
    fn try_read_options(self) -> Result<ReadOptions, ProtocolError> {
        self.read_options
            .into_read_options(self.expression_attribute_names.as_ref())
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct QueryRequestDto {
    table_name: String,
    key_condition_expression: String,
    expression_attribute_values: AttributeMap,
    expression_attribute_names: Option<BTreeMap<String, String>>,
    scan_index_forward: Option<bool>,
    #[serde(flatten)]
    read_options: ReadOptionsDto,
}

impl TryFrom<QueryRequestDto> for Request {
    type Error = ProtocolError;

    fn try_from(value: QueryRequestDto) -> Result<Self, Self::Error> {
        let key_condition = parse_key_condition(
            &value.key_condition_expression,
            &value.expression_attribute_values,
            value.expression_attribute_names.as_ref(),
        )?;
        let options = value
            .read_options
            .into_read_options(value.expression_attribute_names.as_ref())?;

        Ok(Request::Query(QueryRequest {
            table_name: value.table_name,
            key_condition,
            scan_index_forward: value.scan_index_forward.unwrap_or(true),
            options,
        }))
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct TableDescriptionDto<'a> {
    table_name: &'a str,
    table_status: &'static str,
    key_schema: Vec<KeySchemaElementOutDto<'a>>,
    attribute_definitions: Vec<AttributeDefinitionOutDto<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    global_secondary_indexes: Vec<SecondaryIndexDescriptionDto<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    local_secondary_indexes: Vec<SecondaryIndexDescriptionDto<'a>>,
}

impl<'a> From<&'a TableDefinition> for TableDescriptionDto<'a> {
    fn from(value: &'a TableDefinition) -> Self {
        let mut key_schema = vec![KeySchemaElementOutDto {
            attribute_name: &value.key_schema.partition_key,
            key_type: "HASH",
        }];
        let mut attribute_definitions = vec![AttributeDefinitionOutDto {
            attribute_name: &value.key_schema.partition_key,
            attribute_type: key_type_name(&value.key_schema.partition_key_type),
        }];

        if let Some(sort_key) = &value.key_schema.sort_key {
            key_schema.push(KeySchemaElementOutDto {
                attribute_name: sort_key,
                key_type: "RANGE",
            });
            if let Some(sort_key_type) = &value.key_schema.sort_key_type {
                attribute_definitions.push(AttributeDefinitionOutDto {
                    attribute_name: sort_key,
                    attribute_type: key_type_name(sort_key_type),
                });
            }
        }
        for index in value.secondary_indexes() {
            push_key_definition(
                &mut attribute_definitions,
                &index.key_schema.partition_key,
                &index.key_schema.partition_key_type,
            );
            if let (Some(sort_key), Some(sort_type)) =
                (&index.key_schema.sort_key, &index.key_schema.sort_key_type)
            {
                push_key_definition(&mut attribute_definitions, sort_key, sort_type);
            }
        }

        Self {
            table_name: &value.name,
            table_status: table_status_name(&value.status),
            key_schema,
            attribute_definitions,
            global_secondary_indexes: value
                .global_secondary_indexes
                .iter()
                .map(SecondaryIndexDescriptionDto::from)
                .collect(),
            local_secondary_indexes: value
                .local_secondary_indexes
                .iter()
                .map(SecondaryIndexDescriptionDto::from)
                .collect(),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct KeySchemaElementOutDto<'a> {
    attribute_name: &'a str,
    key_type: &'static str,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct AttributeDefinitionOutDto<'a> {
    attribute_name: &'a str,
    attribute_type: &'static str,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct SecondaryIndexDescriptionDto<'a> {
    index_name: &'a str,
    key_schema: Vec<KeySchemaElementOutDto<'a>>,
    projection: ProjectionOutDto<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    index_status: Option<&'static str>,
}

impl<'a> From<&'a SecondaryIndexDefinition> for SecondaryIndexDescriptionDto<'a> {
    fn from(value: &'a SecondaryIndexDefinition) -> Self {
        let mut key_schema = vec![KeySchemaElementOutDto {
            attribute_name: &value.key_schema.partition_key,
            key_type: "HASH",
        }];
        if let Some(sort_key) = &value.key_schema.sort_key {
            key_schema.push(KeySchemaElementOutDto {
                attribute_name: sort_key,
                key_type: "RANGE",
            });
        }

        Self {
            index_name: &value.name,
            key_schema,
            projection: ProjectionOutDto::from(&value.projection),
            index_status: matches!(value.kind, IndexKind::Global).then_some("ACTIVE"),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
struct ProjectionOutDto<'a> {
    projection_type: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    non_key_attributes: Option<&'a [String]>,
}

impl<'a> From<&'a IndexProjection> for ProjectionOutDto<'a> {
    fn from(value: &'a IndexProjection) -> Self {
        match value {
            IndexProjection::All => Self {
                projection_type: "ALL",
                non_key_attributes: None,
            },
            IndexProjection::KeysOnly => Self {
                projection_type: "KEYS_ONLY",
                non_key_attributes: None,
            },
            IndexProjection::Include(attrs) => Self {
                projection_type: "INCLUDE",
                non_key_attributes: Some(attrs),
            },
        }
    }
}

fn push_key_definition<'a>(
    definitions: &mut Vec<AttributeDefinitionOutDto<'a>>,
    name: &'a str,
    key_type: &'a KeyType,
) {
    if definitions
        .iter()
        .any(|definition| definition.attribute_name == name)
    {
        return;
    }
    definitions.push(AttributeDefinitionOutDto {
        attribute_name: name,
        attribute_type: key_type_name(key_type),
    });
}

fn parse_key_schema(
    elements: Vec<KeySchemaElementDto>,
    attr_types: &BTreeMap<String, KeyType>,
) -> Result<KeySchema, ProtocolError> {
    let mut partition_key = None;
    let mut sort_key = None;

    for element in elements {
        match element.key_type.as_str() {
            "HASH" => partition_key = Some(element.attribute_name),
            "RANGE" => sort_key = Some(element.attribute_name),
            other => {
                return Err(ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Invalid KeyType: {other}"),
                ));
            }
        }
    }

    let partition_key = partition_key.ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            "KeySchema requires a HASH key",
        )
    })?;
    let partition_key_type = lookup_key_type(&partition_key, attr_types)?;
    let sort_key_type = sort_key
        .as_ref()
        .map(|name| lookup_key_type(name, attr_types))
        .transpose()?;

    Ok(KeySchema {
        partition_key,
        partition_key_type,
        sort_key,
        sort_key_type,
    })
}

fn lookup_key_type(
    name: &str,
    attr_types: &BTreeMap<String, KeyType>,
) -> Result<KeyType, ProtocolError> {
    attr_types.get(name).cloned().ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Missing AttributeDefinition for key: {name}"),
        )
    })
}

fn parse_secondary_indexes(
    indexes: Vec<SecondaryIndexRequestDto>,
    kind: IndexKind,
    attr_types: &BTreeMap<String, KeyType>,
) -> Result<Vec<SecondaryIndexDefinition>, ProtocolError> {
    indexes
        .into_iter()
        .map(|index| {
            Ok(SecondaryIndexDefinition {
                name: index.index_name,
                kind: kind.clone(),
                key_schema: parse_key_schema(index.key_schema, attr_types)?,
                projection: parse_index_projection(index.projection)?,
            })
        })
        .collect()
}

fn parse_index_projection(
    projection: Option<ProjectionDto>,
) -> Result<IndexProjection, ProtocolError> {
    let projection = projection.unwrap_or(ProjectionDto {
        projection_type: None,
        non_key_attributes: None,
    });
    match projection.projection_type.as_deref().unwrap_or("ALL") {
        "ALL" => Ok(IndexProjection::All),
        "KEYS_ONLY" => Ok(IndexProjection::KeysOnly),
        "INCLUDE" => Ok(IndexProjection::Include(
            projection.non_key_attributes.unwrap_or_default(),
        )),
        other => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unsupported ProjectionType: {other}"),
        )),
    }
}

fn parse_key_type(value: &str) -> Result<KeyType, ProtocolError> {
    match value {
        "S" => Ok(KeyType::S),
        "N" => Ok(KeyType::N),
        "B" => Ok(KeyType::B),
        other => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Invalid AttributeType: {other}"),
        )),
    }
}

fn key_type_name(value: &KeyType) -> &'static str {
    match value {
        KeyType::S => "S",
        KeyType::N => "N",
        KeyType::B => "B",
    }
}

fn table_status_name(value: &TableStatus) -> &'static str {
    match value {
        TableStatus::Creating => "CREATING",
        TableStatus::Active => "ACTIVE",
        TableStatus::Deleting => "DELETING",
    }
}

fn parse_return_values(value: Option<&str>) -> Result<ReturnValues, ProtocolError> {
    match value.unwrap_or("NONE") {
        "NONE" => Ok(ReturnValues::None),
        "ALL_OLD" => Ok(ReturnValues::AllOld),
        "ALL_NEW" => Ok(ReturnValues::AllNew),
        "UPDATED_OLD" => Ok(ReturnValues::UpdatedOld),
        "UPDATED_NEW" => Ok(ReturnValues::UpdatedNew),
        other => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unsupported ReturnValues value: {other}"),
        )),
    }
}

fn parse_return_consumed_capacity(
    value: Option<&str>,
) -> Result<ReturnConsumedCapacity, ProtocolError> {
    match value.unwrap_or("NONE") {
        "NONE" => Ok(ReturnConsumedCapacity::None),
        "TOTAL" => Ok(ReturnConsumedCapacity::Total),
        "INDEXES" => Ok(ReturnConsumedCapacity::Indexes),
        other => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unsupported ReturnConsumedCapacity value: {other}"),
        )),
    }
}

fn encode_read_result(result: &ReadResult) -> serde_json::Value {
    let mut value = serde_json::Map::new();
    if !matches!(result.select, Select::Count) {
        value.insert("Items".to_string(), serde_json::json!(result.items));
    }
    value.insert("Count".to_string(), serde_json::json!(result.count));
    value.insert(
        "ScannedCount".to_string(),
        serde_json::json!(result.scanned_count),
    );
    if let Some(last_evaluated_key) = &result.last_evaluated_key {
        value.insert(
            "LastEvaluatedKey".to_string(),
            serde_json::json!(last_evaluated_key),
        );
    }
    insert_consumed_capacity(&mut value, result.consumed_capacity.as_ref());
    serde_json::Value::Object(value)
}

fn encode_batch_get_result(result: &BatchGetResult) -> serde_json::Value {
    let mut value = serde_json::Map::new();
    value.insert("Responses".to_string(), serde_json::json!(result.responses));
    value.insert(
        "UnprocessedKeys".to_string(),
        if result.unprocessed_keys.is_empty() {
            serde_json::json!({})
        } else {
            serde_json::json!(
                result
                    .unprocessed_keys
                    .keys()
                    .map(|table| { (table.clone(), serde_json::json!({})) })
                    .collect::<BTreeMap<_, _>>()
            )
        },
    );
    insert_consumed_capacity_list(&mut value, &result.consumed_capacity);
    serde_json::Value::Object(value)
}

fn encode_batch_write_result(result: &BatchWriteResult) -> serde_json::Value {
    let mut value = serde_json::Map::new();
    value.insert(
        "UnprocessedItems".to_string(),
        if result.unprocessed_items.is_empty() {
            serde_json::json!({})
        } else {
            serde_json::json!(
                result
                    .unprocessed_items
                    .keys()
                    .map(|table| { (table.clone(), serde_json::json!([])) })
                    .collect::<BTreeMap<_, _>>()
            )
        },
    );
    insert_consumed_capacity_list(&mut value, &result.consumed_capacity);
    serde_json::Value::Object(value)
}

fn encode_transact_get_result(result: &TransactGetResult) -> serde_json::Value {
    let mut value = serde_json::Map::new();
    value.insert(
        "Responses".to_string(),
        serde_json::json!(
            result
                .responses
                .iter()
                .map(|item| {
                    match item {
                        Some(item) => serde_json::json!({ "Item": item }),
                        None => serde_json::json!({}),
                    }
                })
                .collect::<Vec<_>>()
        ),
    );
    insert_consumed_capacity_list(&mut value, &result.consumed_capacity);
    serde_json::Value::Object(value)
}

fn insert_consumed_capacity(
    value: &mut serde_json::Map<String, serde_json::Value>,
    consumed_capacity: Option<&ConsumedCapacity>,
) {
    if let Some(consumed_capacity) = consumed_capacity {
        value.insert(
            "ConsumedCapacity".to_string(),
            encode_consumed_capacity(consumed_capacity),
        );
    }
}

fn insert_consumed_capacity_list(
    value: &mut serde_json::Map<String, serde_json::Value>,
    consumed_capacity: &[ConsumedCapacity],
) {
    if !consumed_capacity.is_empty() {
        value.insert(
            "ConsumedCapacity".to_string(),
            serde_json::json!(
                consumed_capacity
                    .iter()
                    .map(encode_consumed_capacity)
                    .collect::<Vec<_>>()
            ),
        );
    }
}

fn encode_consumed_capacity(consumed_capacity: &ConsumedCapacity) -> serde_json::Value {
    let mut value = serde_json::Map::new();
    if let Some(table_name) = &consumed_capacity.table_name {
        value.insert("TableName".to_string(), serde_json::json!(table_name));
    }
    value.insert(
        "CapacityUnits".to_string(),
        serde_json::json!(consumed_capacity.capacity_units),
    );
    serde_json::Value::Object(value)
}

fn encode_stream_list(streams: &[StreamSummary]) -> serde_json::Value {
    serde_json::json!({
        "Streams": streams.iter().map(|stream| {
            serde_json::json!({
                "StreamArn": stream.stream_arn,
                "TableName": stream.table_name,
                "StreamLabel": stream.stream_label
            })
        }).collect::<Vec<_>>()
    })
}

fn encode_stream_description(description: &StreamDescription) -> serde_json::Value {
    serde_json::json!({
        "StreamDescription": {
            "StreamArn": description.stream_arn,
            "StreamLabel": description.stream_label,
            "StreamStatus": stream_status_name(&description.stream_status),
            "StreamViewType": stream_view_type_name(&description.stream_view_type),
            "TableName": description.table_name,
            "CreationRequestDateTime": 0,
            "Shards": description.shards.iter().map(encode_shard_description).collect::<Vec<_>>()
        }
    })
}

fn encode_shard_description(shard: &ShardDescription) -> serde_json::Value {
    let mut range = serde_json::Map::new();
    range.insert(
        "StartingSequenceNumber".to_string(),
        serde_json::json!(shard.starting_sequence_number),
    );
    if let Some(ending) = &shard.ending_sequence_number {
        range.insert(
            "EndingSequenceNumber".to_string(),
            serde_json::json!(ending),
        );
    }
    serde_json::json!({
        "ShardId": shard.shard_id,
        "SequenceNumberRange": serde_json::Value::Object(range)
    })
}

fn encode_stream_records(result: &StreamRecordsResult) -> serde_json::Value {
    serde_json::json!({
        "Records": result.records.iter().map(encode_stream_record).collect::<Vec<_>>(),
        "NextShardIterator": result.next_shard_iterator
    })
}

fn encode_stream_record(record: &StreamRecord) -> serde_json::Value {
    let mut dynamodb = serde_json::Map::new();
    dynamodb.insert(
        "ApproximateCreationDateTime".to_string(),
        serde_json::json!(record.approximate_creation_date_time),
    );
    dynamodb.insert("Keys".to_string(), serde_json::json!(record.keys));
    if let Some(old_image) = &record.old_image {
        dynamodb.insert("OldImage".to_string(), serde_json::json!(old_image));
    }
    if let Some(new_image) = &record.new_image {
        dynamodb.insert("NewImage".to_string(), serde_json::json!(new_image));
    }
    dynamodb.insert(
        "SequenceNumber".to_string(),
        serde_json::json!(record.sequence_number),
    );
    dynamodb.insert("SizeBytes".to_string(), serde_json::json!(0));
    dynamodb.insert(
        "StreamViewType".to_string(),
        serde_json::json!(stream_view_type_name(&StreamViewType::NewAndOldImages)),
    );

    serde_json::json!({
        "eventID": record.event_id,
        "eventName": stream_event_name(&record.event_name),
        "eventSource": "aws:dynamodb",
        "eventVersion": "1.1",
        "awsRegion": "local",
        "dynamodb": serde_json::Value::Object(dynamodb)
    })
}

fn encode_ttl_description(description: &TimeToLiveDescription) -> serde_json::Value {
    let mut ttl = serde_json::Map::new();
    ttl.insert(
        "TimeToLiveStatus".to_string(),
        serde_json::json!(ttl_status_name(&description.status)),
    );
    if let Some(attribute_name) = &description.attribute_name {
        ttl.insert(
            "AttributeName".to_string(),
            serde_json::json!(attribute_name),
        );
    }
    serde_json::json!({ "TimeToLiveDescription": serde_json::Value::Object(ttl) })
}

fn encode_utility_result(result: &UtilityResult) -> serde_json::Value {
    let mut value = serde_json::Map::new();
    value.insert("Status".to_string(), serde_json::json!(result.status));
    if let Some(count) = result.affected_count {
        value.insert("AffectedCount".to_string(), serde_json::json!(count));
    }
    if let Some(path) = &result.path {
        value.insert("Path".to_string(), serde_json::json!(path));
    }
    serde_json::Value::Object(value)
}

fn stream_status_name(value: &StreamStatus) -> &'static str {
    match value {
        StreamStatus::Enabled => "ENABLED",
        StreamStatus::Disabled => "DISABLED",
    }
}

fn stream_view_type_name(value: &StreamViewType) -> &'static str {
    match value {
        StreamViewType::NewAndOldImages => "NEW_AND_OLD_IMAGES",
    }
}

fn stream_event_name(value: &StreamEventName) -> &'static str {
    match value {
        StreamEventName::Insert => "INSERT",
        StreamEventName::Modify => "MODIFY",
        StreamEventName::Remove => "REMOVE",
    }
}

fn ttl_status_name(value: &TimeToLiveStatus) -> &'static str {
    match value {
        TimeToLiveStatus::Enabled => "ENABLED",
        TimeToLiveStatus::Disabled => "DISABLED",
    }
}

fn transact_write_action(
    action: TransactWriteActionDto,
) -> Result<TransactWriteItem, ProtocolError> {
    let set_count = usize::from(action.put.is_some())
        + usize::from(action.update.is_some())
        + usize::from(action.delete.is_some())
        + usize::from(action.condition_check.is_some());
    if set_count != 1 {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            "Each TransactWriteItems action must contain exactly one Put, Update, Delete, or ConditionCheck",
        ));
    }

    if let Some(put) = action.put {
        return Ok(TransactWriteItem::Put {
            table_name: put.table_name,
            item: put.item,
            condition: put.condition_expression,
            expression: expression_context(
                put.expression_attribute_names,
                put.expression_attribute_values,
            ),
        });
    }
    if let Some(update) = action.update {
        return Ok(TransactWriteItem::Update(UpdateItemRequest {
            table_name: update.table_name,
            key: update.key,
            update_expression: update.update_expression,
            condition: update.condition_expression,
            expression: expression_context(
                update.expression_attribute_names,
                update.expression_attribute_values,
            ),
            return_values: ReturnValues::None,
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }));
    }
    if let Some(delete) = action.delete {
        return Ok(TransactWriteItem::Delete {
            table_name: delete.table_name,
            key: delete.key,
            condition: delete.condition_expression,
            expression: expression_context(
                delete.expression_attribute_names,
                delete.expression_attribute_values,
            ),
        });
    }
    let check = action.condition_check.expect("set_count checked");
    Ok(TransactWriteItem::ConditionCheck {
        table_name: check.table_name,
        key: check.key,
        condition: check.condition_expression,
        expression: expression_context(
            check.expression_attribute_names,
            check.expression_attribute_values,
        ),
    })
}

fn expression_context(
    names: Option<BTreeMap<String, String>>,
    values: Option<AttributeMap>,
) -> ExpressionContext {
    ExpressionContext {
        names: names.unwrap_or_default(),
        values: values.unwrap_or_default(),
    }
}

fn parse_key_condition(
    expression: &str,
    values: &AttributeMap,
    names: Option<&BTreeMap<String, String>>,
) -> Result<KeyCondition, ProtocolError> {
    let tokens = expression.split_whitespace().collect::<Vec<_>>();
    if tokens.len() < 3 || tokens[1] != "=" {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unsupported KeyConditionExpression: {expression}"),
        ));
    }

    let partition_key = resolve_attribute_name(tokens[0], names)?;
    let partition_value = resolve_attribute_value(tokens[2], values)?;

    if tokens.len() == 3 {
        return Ok(KeyCondition {
            partition_key,
            partition_value,
            sort_key: None,
            sort_condition: None,
        });
    }

    if tokens.len() < 5 || !tokens[3].eq_ignore_ascii_case("AND") {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unsupported KeyConditionExpression: {expression}"),
        ));
    }

    let rest = expression
        .split_once(tokens[2])
        .map(|(_, tail)| tail)
        .and_then(|tail| tail.trim_start().strip_prefix("AND"))
        .map(str::trim)
        .ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Unsupported KeyConditionExpression: {expression}"),
            )
        })?;
    let (sort_key, sort_condition) = parse_sort_condition(rest, values, names)?;

    Ok(KeyCondition {
        partition_key,
        partition_value,
        sort_key: Some(sort_key),
        sort_condition: Some(sort_condition),
    })
}

fn parse_sort_condition(
    expression: &str,
    values: &AttributeMap,
    names: Option<&BTreeMap<String, String>>,
) -> Result<(String, SortCondition), ProtocolError> {
    if expression
        .get(.."begins_with(".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("begins_with("))
    {
        let inside = expression
            .trim()
            .strip_prefix("begins_with(")
            .and_then(|value| value.strip_suffix(')'))
            .ok_or_else(|| {
                ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Unsupported sort key condition: {expression}"),
                )
            })?;
        let (name, value) = inside.split_once(',').ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Unsupported sort key condition: {expression}"),
            )
        })?;
        return Ok((
            resolve_attribute_name(name.trim(), names)?,
            SortCondition::BeginsWith(resolve_attribute_value(value.trim(), values)?),
        ));
    }

    let tokens = expression.split_whitespace().collect::<Vec<_>>();
    match tokens.as_slice() {
        [name, "=", value] => Ok((
            resolve_attribute_name(name, names)?,
            SortCondition::Equal(resolve_attribute_value(value, values)?),
        )),
        [name, between, lower, and, upper]
            if between.eq_ignore_ascii_case("BETWEEN") && and.eq_ignore_ascii_case("AND") =>
        {
            Ok((
                resolve_attribute_name(name, names)?,
                SortCondition::Between {
                    lower: resolve_attribute_value(lower, values)?,
                    upper: resolve_attribute_value(upper, values)?,
                },
            ))
        }
        _ => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unsupported sort key condition: {expression}"),
        )),
    }
}

fn resolve_attribute_name(
    token: &str,
    names: Option<&BTreeMap<String, String>>,
) -> Result<String, ProtocolError> {
    let token = token.trim();
    if token.starts_with('#') {
        return names
            .and_then(|names| names.get(token))
            .cloned()
            .ok_or_else(|| {
                ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Missing ExpressionAttributeNames entry for {token}"),
                )
            });
    }
    Ok(token.to_string())
}

fn resolve_attribute_value(
    token: &str,
    values: &AttributeMap,
) -> Result<AttributeValue, ProtocolError> {
    let token = token.trim();
    if !token.starts_with(':') {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Expected expression attribute value token, got {token}"),
        ));
    }

    values.get(token).cloned().ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Missing ExpressionAttributeValues entry for {token}"),
        )
    })
}

fn parse_projection_expression(
    expression: &str,
    names: Option<&BTreeMap<String, String>>,
) -> Result<Vec<String>, ProtocolError> {
    let mut projection = Vec::new();
    for raw in expression.split(',') {
        let token = raw.trim();
        if token.is_empty() {
            return Err(ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Invalid ProjectionExpression: {expression}"),
            ));
        }
        projection.push(resolve_projection_path(token, names)?);
    }
    Ok(projection)
}

fn resolve_projection_path(
    token: &str,
    names: Option<&BTreeMap<String, String>>,
) -> Result<String, ProtocolError> {
    let Some(names) = names else {
        return Ok(token.to_string());
    };

    let mut resolved = String::new();
    let mut pos = 0;
    while pos < token.len() {
        let ch = token[pos..].chars().next().expect("valid char boundary");
        if ch != '#' {
            resolved.push(ch);
            pos += ch.len_utf8();
            continue;
        }

        let mut end = pos + ch.len_utf8();
        while end < token.len() {
            let next = token[end..].chars().next().expect("valid char boundary");
            if next == '.' || next == '[' || next == ']' {
                break;
            }
            end += next.len_utf8();
        }

        let alias = &token[pos..end];
        let replacement = names.get(alias).ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Missing ExpressionAttributeNames entry for {alias}"),
            )
        })?;
        resolved.push_str(replacement);
        pos = end;
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{AttributeValue, CancellationReason};

    #[test]
    fn decodes_create_table_request() {
        let body = json!({
            "TableName": "Users",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "N"}
            ]
        })
        .to_string();

        let decoded = decode_request(&OperationName::CreateTable, &body).unwrap();
        let Request::CreateTable(table) = decoded else {
            panic!("expected CreateTable");
        };

        assert_eq!(table.name, "Users");
        assert_eq!(table.key_schema.partition_key, "pk");
        assert_eq!(table.key_schema.partition_key_type, KeyType::S);
        assert_eq!(table.key_schema.sort_key.as_deref(), Some("sk"));
        assert_eq!(table.key_schema.sort_key_type, Some(KeyType::N));
    }

    #[test]
    fn decodes_secondary_indexes_on_create_table() {
        let body = json!({
            "TableName": "Users",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "email", "AttributeType": "S"},
                {"AttributeName": "created", "AttributeType": "N"},
                {"AttributeName": "status", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "GsiEmailCreated",
                "KeySchema": [
                    {"AttributeName": "email", "KeyType": "HASH"},
                    {"AttributeName": "created", "KeyType": "RANGE"}
                ],
                "Projection": {
                    "ProjectionType": "INCLUDE",
                    "NonKeyAttributes": ["name"]
                }
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "LsiStatus",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "status", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        })
        .to_string();

        let Request::CreateTable(table) =
            decode_request(&OperationName::CreateTable, &body).unwrap()
        else {
            panic!("expected CreateTable");
        };

        assert_eq!(table.global_secondary_indexes.len(), 1);
        assert_eq!(table.global_secondary_indexes[0].name, "GsiEmailCreated");
        assert_eq!(
            table.global_secondary_indexes[0]
                .key_schema
                .sort_key
                .as_deref(),
            Some("created")
        );
        assert_eq!(
            table.global_secondary_indexes[0].projection,
            IndexProjection::Include(vec!["name".to_string()])
        );
        assert_eq!(table.local_secondary_indexes.len(), 1);
        assert_eq!(table.local_secondary_indexes[0].name, "LsiStatus");
    }

    #[test]
    fn decodes_item_requests_with_attribute_maps() {
        let body = json!({
            "TableName": "Users",
            "Key": {
                "pk": {"S": "u#1"},
                "sk": {"N": "1"}
            }
        })
        .to_string();

        let decoded = decode_request(&OperationName::GetItem, &body).unwrap();
        let Request::GetItem {
            table_name,
            key,
            return_consumed_capacity,
        } = decoded
        else {
            panic!("expected GetItem");
        };

        assert_eq!(table_name, "Users");
        assert_eq!(key["pk"], AttributeValue::S("u#1".to_string()));
        assert_eq!(key["sk"], AttributeValue::N("1".to_string()));
        assert_eq!(return_consumed_capacity, ReturnConsumedCapacity::None);
    }

    #[test]
    fn decodes_all_tier1_request_dtos() {
        assert_eq!(
            decode_request(&OperationName::ListTables, "{}").unwrap(),
            Request::ListTables
        );
        assert_eq!(
            decode_request(
                &OperationName::DescribeTable,
                &json!({ "TableName": "Users" }).to_string()
            )
            .unwrap(),
            Request::DescribeTable {
                table_name: "Users".to_string()
            }
        );
        assert_eq!(
            decode_request(
                &OperationName::DeleteTable,
                &json!({ "TableName": "Users" }).to_string()
            )
            .unwrap(),
            Request::DeleteTable {
                table_name: "Users".to_string()
            }
        );
        assert_eq!(
            decode_request(
                &OperationName::Scan,
                &json!({ "TableName": "Users" }).to_string()
            )
            .unwrap(),
            Request::Scan {
                table_name: "Users".to_string(),
                options: ReadOptions::default(),
            }
        );

        let put = decode_request(
            &OperationName::PutItem,
            &json!({
                "TableName": "Users",
                "Item": {
                    "pk": {"S": "u#1"},
                    "name": {"S": "Ada"}
                }
            })
            .to_string(),
        )
        .unwrap();
        let Request::PutItem {
            table_name, item, ..
        } = put
        else {
            panic!("expected PutItem");
        };
        assert_eq!(table_name, "Users");
        assert_eq!(item["name"], AttributeValue::S("Ada".to_string()));

        let deleted = decode_request(
            &OperationName::DeleteItem,
            &json!({
                "TableName": "Users",
                "Key": {"pk": {"S": "u#1"}}
            })
            .to_string(),
        )
        .unwrap();
        let Request::DeleteItem {
            table_name, key, ..
        } = deleted
        else {
            panic!("expected DeleteItem");
        };
        assert_eq!(table_name, "Users");
        assert_eq!(key["pk"], AttributeValue::S("u#1".to_string()));
    }

    #[test]
    fn decodes_expression_write_request_dtos() {
        let put = decode_request(
            &OperationName::PutItem,
            &json!({
                "TableName": "Users",
                "Item": {"pk": {"S": "u#1"}},
                "ConditionExpression": "attribute_not_exists(#pk)",
                "ExpressionAttributeNames": {"#pk": "pk"},
                "ReturnValues": "ALL_OLD"
            })
            .to_string(),
        )
        .unwrap();
        let Request::PutItem {
            condition,
            expression,
            return_values,
            ..
        } = put
        else {
            panic!("expected PutItem");
        };
        assert_eq!(condition.as_deref(), Some("attribute_not_exists(#pk)"));
        assert_eq!(expression.names["#pk"], "pk");
        assert_eq!(return_values, ReturnValues::AllOld);

        let update = decode_request(
            &OperationName::UpdateItem,
            &json!({
                "TableName": "Users",
                "Key": {"pk": {"S": "u#1"}},
                "UpdateExpression": "SET visits = visits + :inc",
                "ConditionExpression": "attribute_exists(pk)",
                "ExpressionAttributeValues": {
                    ":inc": {"N": "1"}
                },
                "ReturnValues": "UPDATED_NEW"
            })
            .to_string(),
        )
        .unwrap();
        let Request::UpdateItem(update) = update else {
            panic!("expected UpdateItem");
        };
        assert_eq!(update.update_expression, "SET visits = visits + :inc");
        assert_eq!(
            update.expression.values[":inc"],
            AttributeValue::N("1".to_string())
        );
        assert_eq!(update.return_values, ReturnValues::UpdatedNew);
    }

    #[test]
    fn decodes_batch_and_transaction_request_dtos() {
        let decoded = decode_request(
            &OperationName::BatchGetItem,
            &json!({
                "RequestItems": {
                    "Users": {
                        "Keys": [{"pk": {"S": "u#1"}}],
                        "ProjectionExpression": "#pk, name",
                        "ExpressionAttributeNames": {"#pk": "pk"},
                        "ConsistentRead": true
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        let Request::BatchGetItem(batch) = decoded else {
            panic!("expected BatchGetItem");
        };
        assert_eq!(batch.request_items["Users"].keys.len(), 1);
        assert!(batch.request_items["Users"].consistent_read);
        assert_eq!(
            batch.request_items["Users"].projection,
            Some(vec!["pk".to_string(), "name".to_string()])
        );

        let decoded = decode_request(
            &OperationName::BatchWriteItem,
            &json!({
                "RequestItems": {
                    "Users": [
                        {"PutRequest": {"Item": {"pk": {"S": "u#1"}}}},
                        {"DeleteRequest": {"Key": {"pk": {"S": "u#2"}}}}
                    ]
                }
            })
            .to_string(),
        )
        .unwrap();
        let Request::BatchWriteItem(batch) = decoded else {
            panic!("expected BatchWriteItem");
        };
        assert!(matches!(
            batch.request_items["Users"][0],
            BatchWriteItem::Put { .. }
        ));
        assert!(matches!(
            batch.request_items["Users"][1],
            BatchWriteItem::Delete { .. }
        ));

        let decoded = decode_request(
            &OperationName::TransactGetItems,
            &json!({
                "TransactItems": [{
                    "Get": {
                        "TableName": "Users",
                        "Key": {"pk": {"S": "u#1"}},
                        "ProjectionExpression": "name"
                    }
                }]
            })
            .to_string(),
        )
        .unwrap();
        let Request::TransactGetItems(get) = decoded else {
            panic!("expected TransactGetItems");
        };
        assert_eq!(get.items[0].projection, Some(vec!["name".to_string()]));

        let decoded = decode_request(
            &OperationName::TransactWriteItems,
            &json!({
                "ClientRequestToken": "token-1",
                "TransactItems": [
                    {
                        "Put": {
                            "TableName": "Users",
                            "Item": {"pk": {"S": "u#1"}},
                            "ConditionExpression": "attribute_not_exists(pk)"
                        }
                    },
                    {
                        "ConditionCheck": {
                            "TableName": "Users",
                            "Key": {"pk": {"S": "u#2"}},
                            "ConditionExpression": "attribute_exists(pk)"
                        }
                    }
                ]
            })
            .to_string(),
        )
        .unwrap();
        let Request::TransactWriteItems(write) = decoded else {
            panic!("expected TransactWriteItems");
        };
        assert_eq!(write.client_request_token.as_deref(), Some("token-1"));
        assert_eq!(write.items.len(), 2);
        assert!(matches!(write.items[0], TransactWriteItem::Put { .. }));
        assert!(matches!(
            write.items[1],
            TransactWriteItem::ConditionCheck { .. }
        ));
    }

    #[test]
    fn decodes_query_request_dtos() {
        let decoded = decode_request(
            &OperationName::Query,
            &json!({
                "TableName": "Users",
                "KeyConditionExpression": "pk = :pk",
                "ExpressionAttributeValues": {
                    ":pk": {"S": "u#1"}
                }
            })
            .to_string(),
        )
        .unwrap();

        let Request::Query(query) = decoded else {
            panic!("expected Query");
        };
        assert_eq!(query.table_name, "Users");
        assert_eq!(query.key_condition.partition_key, "pk");
        assert_eq!(
            query.key_condition.partition_value,
            AttributeValue::S("u#1".to_string())
        );
        assert_eq!(query.key_condition.sort_key, None);
        assert!(query.scan_index_forward);

        let decoded = decode_request(
            &OperationName::Query,
            &json!({
                "TableName": "Users",
                "KeyConditionExpression": "#pk = :pk AND begins_with(#sk, :prefix)",
                "ExpressionAttributeNames": {
                    "#pk": "pk",
                    "#sk": "sk"
                },
                "ExpressionAttributeValues": {
                    ":pk": {"S": "u#1"},
                    ":prefix": {"S": "order#"}
                },
                "ScanIndexForward": false
            })
            .to_string(),
        )
        .unwrap();

        let Request::Query(query) = decoded else {
            panic!("expected Query");
        };
        assert_eq!(query.key_condition.partition_key, "pk");
        assert_eq!(query.key_condition.sort_key.as_deref(), Some("sk"));
        assert_eq!(
            query.key_condition.sort_condition,
            Some(SortCondition::BeginsWith(AttributeValue::S(
                "order#".to_string()
            )))
        );
        assert!(!query.scan_index_forward);

        let decoded = decode_request(
            &OperationName::Query,
            &json!({
                "TableName": "Users",
                "KeyConditionExpression": "pk = :pk AND sk BETWEEN :lo AND :hi",
                "ExpressionAttributeValues": {
                    ":pk": {"S": "u#1"},
                    ":lo": {"N": "10"},
                    ":hi": {"N": "20"}
                }
            })
            .to_string(),
        )
        .unwrap();

        let Request::Query(query) = decoded else {
            panic!("expected Query");
        };
        assert_eq!(
            query.key_condition.sort_condition,
            Some(SortCondition::Between {
                lower: AttributeValue::N("10".to_string()),
                upper: AttributeValue::N("20".to_string())
            })
        );
    }

    #[test]
    fn decodes_read_options_for_scan_and_query() {
        let decoded = decode_request(
            &OperationName::Scan,
            &json!({
                "TableName": "Users",
                "IndexName": "GsiEmailCreated",
                "Limit": 2,
                "ConsistentRead": true,
                "ExclusiveStartKey": {
                    "pk": {"S": "user#1"}
                },
                "ProjectionExpression": "#pk, profile.city, tags[0]",
                "ExpressionAttributeNames": {
                    "#pk": "pk"
                },
                "ReturnConsumedCapacity": "TOTAL"
            })
            .to_string(),
        )
        .unwrap();

        let Request::Scan {
            table_name,
            options,
        } = decoded
        else {
            panic!("expected Scan");
        };
        assert_eq!(table_name, "Users");
        assert_eq!(options.index_name.as_deref(), Some("GsiEmailCreated"));
        assert_eq!(options.limit, Some(2));
        assert!(options.consistent_read);
        assert_eq!(
            options.exclusive_start_key.unwrap()["pk"],
            AttributeValue::S("user#1".to_string())
        );
        assert_eq!(
            options.projection,
            Some(vec![
                "pk".to_string(),
                "profile.city".to_string(),
                "tags[0]".to_string()
            ])
        );
        assert_eq!(options.select, Select::SpecificAttributes);
        assert_eq!(
            options.return_consumed_capacity,
            ReturnConsumedCapacity::Total
        );

        let decoded = decode_request(
            &OperationName::Query,
            &json!({
                "TableName": "Users",
                "KeyConditionExpression": "#pk = :pk",
                "ExpressionAttributeNames": {
                    "#pk": "pk",
                    "#name": "name"
                },
                "ExpressionAttributeValues": {
                    ":pk": {"S": "user#1"}
                },
                "Select": "COUNT",
                "IndexName": "GsiByName",
                "ProjectionExpression": "#name"
            })
            .to_string(),
        )
        .unwrap();

        let Request::Query(query) = decoded else {
            panic!("expected Query");
        };
        assert_eq!(query.options.index_name.as_deref(), Some("GsiByName"));
        assert_eq!(query.options.select, Select::Count);
        assert_eq!(query.options.projection, Some(vec!["name".to_string()]));
    }

    #[test]
    fn decodes_return_consumed_capacity_options() {
        let decoded = decode_request(
            &OperationName::GetItem,
            &json!({
                "TableName": "Users",
                "Key": {"pk": {"S": "user#1"}},
                "ReturnConsumedCapacity": "INDEXES"
            })
            .to_string(),
        )
        .unwrap();
        let Request::GetItem {
            return_consumed_capacity,
            ..
        } = decoded
        else {
            panic!("expected GetItem");
        };
        assert_eq!(return_consumed_capacity, ReturnConsumedCapacity::Indexes);

        let decoded = decode_request(
            &OperationName::BatchWriteItem,
            &json!({
                "RequestItems": {},
                "ReturnConsumedCapacity": "TOTAL"
            })
            .to_string(),
        )
        .unwrap();
        let Request::BatchWriteItem(request) = decoded else {
            panic!("expected BatchWriteItem");
        };
        assert_eq!(
            request.return_consumed_capacity,
            ReturnConsumedCapacity::Total
        );
    }

    #[test]
    fn encodes_table_names_response() {
        let encoded = encode_response(
            &OperationName::ListTables,
            &Response::TableNames(vec!["Users".to_string()]),
        );

        assert_eq!(encoded, json!({ "TableNames": ["Users"] }));
    }

    #[test]
    fn encodes_item_and_scan_responses() {
        let item = BTreeMap::from([("pk".to_string(), AttributeValue::S("u#1".to_string()))]);

        assert_eq!(
            encode_response(&OperationName::GetItem, &Response::Item(Some(item.clone()))),
            json!({ "Item": item })
        );
        assert_eq!(
            encode_response(
                &OperationName::DeleteItem,
                &Response::Attributes(Some(item.clone()))
            ),
            json!({ "Attributes": item })
        );
        assert_eq!(
            encode_response(&OperationName::GetItem, &Response::Item(None)),
            json!({})
        );
        assert_eq!(
            encode_response(&OperationName::Scan, &Response::Items(vec![item])),
            json!({
                "Items": [{"pk": {"S": "u#1"}}],
                "Count": 1,
                "ScannedCount": 1
            })
        );
        assert_eq!(
            encode_response(&OperationName::PutItem, &Response::Empty),
            json!({})
        );
    }

    #[test]
    fn encodes_paginated_read_responses() {
        let item = BTreeMap::from([("pk".to_string(), AttributeValue::S("u#1".to_string()))]);
        let encoded = encode_response(
            &OperationName::Scan,
            &Response::Read(ReadResult {
                items: vec![item.clone()],
                count: 1,
                scanned_count: 2,
                last_evaluated_key: Some(item.clone()),
                select: Select::AllAttributes,
                consumed_capacity: None,
            }),
        );

        assert_eq!(encoded["Items"], json!([{ "pk": {"S": "u#1"} }]));
        assert_eq!(encoded["Count"], 1);
        assert_eq!(encoded["ScannedCount"], 2);
        assert_eq!(encoded["LastEvaluatedKey"], json!({ "pk": {"S": "u#1"} }));

        let encoded = encode_response(
            &OperationName::Query,
            &Response::Read(ReadResult {
                items: vec![item],
                count: 1,
                scanned_count: 1,
                last_evaluated_key: None,
                select: Select::Count,
                consumed_capacity: None,
            }),
        );
        assert!(encoded.get("Items").is_none());
        assert_eq!(encoded["Count"], 1);
    }

    #[test]
    fn encodes_batch_and_transaction_responses() {
        let item = BTreeMap::from([
            ("pk".to_string(), AttributeValue::S("u#1".to_string())),
            ("name".to_string(), AttributeValue::S("Ada".to_string())),
        ]);
        let encoded = encode_response(
            &OperationName::BatchGetItem,
            &Response::BatchGet(BatchGetResult {
                responses: BTreeMap::from([("Users".to_string(), vec![item.clone()])]),
                unprocessed_keys: BTreeMap::new(),
                consumed_capacity: Vec::new(),
            }),
        );
        assert_eq!(
            encoded["Responses"]["Users"][0]["name"],
            json!({"S": "Ada"})
        );
        assert_eq!(encoded["UnprocessedKeys"], json!({}));

        let encoded = encode_response(
            &OperationName::BatchWriteItem,
            &Response::BatchWrite(BatchWriteResult {
                unprocessed_items: BTreeMap::new(),
                consumed_capacity: Vec::new(),
            }),
        );
        assert_eq!(encoded, json!({"UnprocessedItems": {}}));

        let encoded = encode_response(
            &OperationName::TransactGetItems,
            &Response::TransactGet(TransactGetResult {
                responses: vec![Some(item), None],
                consumed_capacity: Vec::new(),
            }),
        );
        assert_eq!(encoded["Responses"][0]["Item"]["pk"], json!({"S": "u#1"}));
        assert_eq!(encoded["Responses"][1], json!({}));

        assert_eq!(
            encode_response(&OperationName::TransactWriteItems, &Response::TransactWrite),
            json!({})
        );
    }

    #[test]
    fn encodes_consumed_capacity_responses() {
        let item = BTreeMap::from([("pk".to_string(), AttributeValue::S("u#1".to_string()))]);
        let capacity = ConsumedCapacity {
            table_name: Some("Users".to_string()),
            capacity_units: 1.0,
        };

        let encoded = encode_response(
            &OperationName::GetItem,
            &Response::ItemWithCapacity {
                item: Some(item.clone()),
                consumed_capacity: Some(capacity.clone()),
            },
        );
        assert_eq!(encoded["ConsumedCapacity"]["TableName"], "Users");
        assert_eq!(encoded["ConsumedCapacity"]["CapacityUnits"], 1.0);
        assert_eq!(encoded["Item"]["pk"], json!({"S": "u#1"}));

        let encoded = encode_response(
            &OperationName::Scan,
            &Response::Read(ReadResult {
                items: vec![item],
                count: 1,
                scanned_count: 1,
                last_evaluated_key: None,
                select: Select::AllAttributes,
                consumed_capacity: Some(capacity.clone()),
            }),
        );
        assert_eq!(encoded["ConsumedCapacity"]["CapacityUnits"], 1.0);

        let encoded = encode_response(
            &OperationName::BatchWriteItem,
            &Response::BatchWrite(BatchWriteResult {
                unprocessed_items: BTreeMap::new(),
                consumed_capacity: vec![capacity],
            }),
        );
        assert_eq!(encoded["ConsumedCapacity"][0]["TableName"], "Users");
    }

    #[test]
    fn decodes_stream_ttl_and_utility_request_dtos() {
        assert_eq!(
            decode_request(
                &OperationName::ListStreams,
                &json!({"TableName": "Users"}).to_string()
            )
            .unwrap(),
            Request::ListStreams {
                table_name: Some("Users".to_string())
            }
        );
        assert_eq!(
            decode_request(
                &OperationName::GetShardIterator,
                &json!({
                    "StreamArn": "arn:local",
                    "ShardId": "shard-000000000000",
                    "ShardIteratorType": "TRIM_HORIZON"
                })
                .to_string()
            )
            .unwrap(),
            Request::GetShardIterator(crate::GetShardIteratorRequest {
                stream_arn: "arn:local".to_string(),
                shard_id: "shard-000000000000".to_string(),
                shard_iterator_type: ShardIteratorType::TrimHorizon,
                sequence_number: None,
            })
        );
        assert_eq!(
            decode_request(
                &OperationName::UpdateTimeToLive,
                &json!({
                    "TableName": "Users",
                    "TimeToLiveSpecification": {
                        "AttributeName": "expires_at",
                        "Enabled": true
                    }
                })
                .to_string()
            )
            .unwrap(),
            Request::UpdateTimeToLive(UpdateTimeToLiveRequest {
                table_name: "Users".to_string(),
                attribute_name: "expires_at".to_string(),
                enabled: true,
            })
        );
        assert_eq!(
            decode_request(
                &OperationName::SweepTimeToLive,
                &json!({"NowEpochSeconds": 50}).to_string()
            )
            .unwrap(),
            Request::SweepTimeToLive {
                now_epoch_seconds: 50
            }
        );
        assert_eq!(
            decode_request(
                &OperationName::SeedTable,
                &json!({
                    "TableName": "Users",
                    "Items": [{"pk": {"S": "u#1"}}]
                })
                .to_string()
            )
            .unwrap(),
            Request::SeedTable {
                table_name: "Users".to_string(),
                items: vec![BTreeMap::from([(
                    "pk".to_string(),
                    AttributeValue::S("u#1".to_string())
                )])]
            }
        );
    }

    #[test]
    fn encodes_stream_ttl_and_utility_responses() {
        let record = StreamRecord {
            event_id: "1".to_string(),
            event_name: StreamEventName::Insert,
            table_name: "Users".to_string(),
            keys: BTreeMap::from([("pk".to_string(), AttributeValue::S("u#1".to_string()))]),
            old_image: None,
            new_image: Some(BTreeMap::from([(
                "pk".to_string(),
                AttributeValue::S("u#1".to_string()),
            )])),
            sequence_number: "1".to_string(),
            approximate_creation_date_time: 1,
        };
        let encoded = encode_response(
            &OperationName::GetRecords,
            &Response::StreamRecords(StreamRecordsResult {
                records: vec![record],
                next_shard_iterator: "next".to_string(),
            }),
        );
        assert_eq!(encoded["Records"][0]["eventName"], "INSERT");
        assert_eq!(
            encoded["Records"][0]["dynamodb"]["NewImage"]["pk"],
            json!({"S": "u#1"})
        );
        assert_eq!(encoded["NextShardIterator"], "next");

        let encoded = encode_response(
            &OperationName::DescribeTimeToLive,
            &Response::TimeToLiveDescription(TimeToLiveDescription {
                table_name: "Users".to_string(),
                attribute_name: Some("expires_at".to_string()),
                status: TimeToLiveStatus::Enabled,
            }),
        );
        assert_eq!(
            encoded,
            json!({
                "TimeToLiveDescription": {
                    "TimeToLiveStatus": "ENABLED",
                    "AttributeName": "expires_at"
                }
            })
        );

        let encoded = encode_response(
            &OperationName::ResetDatabase,
            &Response::Utility(UtilityResult {
                status: "OK".to_string(),
                affected_count: Some(2),
                path: None,
            }),
        );
        assert_eq!(encoded, json!({"Status": "OK", "AffectedCount": 2}));
    }

    #[test]
    fn encodes_table_description_response() {
        let mut table = TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::S),
            },
        );
        table.global_secondary_indexes = vec![SecondaryIndexDefinition {
            name: "GsiEmailCreated".to_string(),
            kind: IndexKind::Global,
            key_schema: KeySchema {
                partition_key: "email".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("created".to_string()),
                sort_key_type: Some(KeyType::N),
            },
            projection: IndexProjection::Include(vec!["name".to_string()]),
        }];
        table.local_secondary_indexes = vec![SecondaryIndexDefinition {
            name: "LsiStatus".to_string(),
            kind: IndexKind::Local,
            key_schema: KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("status".to_string()),
                sort_key_type: Some(KeyType::S),
            },
            projection: IndexProjection::All,
        }];
        let encoded = encode_response(
            &OperationName::CreateTable,
            &Response::TableDescription(table),
        );

        assert_eq!(encoded["Table"]["TableName"], "Users");
        assert_eq!(encoded["Table"]["TableStatus"], "ACTIVE");
        assert_eq!(
            encoded["Table"]["KeySchema"],
            json!([
                { "AttributeName": "pk", "KeyType": "HASH" },
                { "AttributeName": "sk", "KeyType": "RANGE" }
            ])
        );
        assert_eq!(
            encoded["Table"]["GlobalSecondaryIndexes"][0]["IndexName"],
            "GsiEmailCreated"
        );
        assert_eq!(
            encoded["Table"]["GlobalSecondaryIndexes"][0]["Projection"],
            json!({
                "ProjectionType": "INCLUDE",
                "NonKeyAttributes": ["name"]
            })
        );
        assert_eq!(
            encoded["Table"]["LocalSecondaryIndexes"][0]["IndexName"],
            "LsiStatus"
        );
    }

    #[test]
    fn encodes_error_envelope() {
        let error = ProtocolError::new(ErrorKind::ValidationException, "bad input");
        let encoded = error.to_json_value();

        assert_eq!(
            encoded,
            json!({
                "__type": "com.amazon.coral.service#ValidationException",
                "message": "bad input"
            })
        );
        assert_eq!(error.status_code(), 400);

        let encoded = ProtocolError::transaction_canceled(vec![
            CancellationReason::none(),
            CancellationReason::conditional_check_failed("The conditional request failed"),
        ])
        .to_json_value();
        assert_eq!(
            encoded["__type"],
            "com.amazon.coral.service#TransactionCanceledException"
        );
        assert_eq!(encoded["CancellationReasons"][0]["Code"], "None");
        assert_eq!(
            encoded["CancellationReasons"][1]["Code"],
            "ConditionalCheckFailed"
        );
    }
}
