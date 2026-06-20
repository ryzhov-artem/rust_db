use std::time::Instant;

use rustdb_observability::{
    EventKind, EventLevel, EventStatus, ObservabilityHandle, OperationAccessMode, RustDbEvent,
    elapsed_ms,
};
use rustdb_protocol::{
    AttributeMap, ErrorKind, Key, ProtocolError, Request, Response, ReturnConsumedCapacity,
    ReturnValues, TableDefinition, UpdateItemRequest,
};
use rustdb_storage::Storage;

mod batch;
mod create_table;
mod expressions;
mod item;
mod query;
mod read;
mod scan;
mod streams;
mod ttl;
mod utilities;
mod validation;

#[derive(Debug)]
pub struct Engine<S> {
    storage: S,
    streams: streams::StreamState,
    ttl: ttl::TtlState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessMode {
    ReadOnly,
    WriteExclusive,
}

pub fn request_access_mode(request: &Request) -> AccessMode {
    match request {
        Request::DescribeTable { .. }
        | Request::ListTables
        | Request::GetItem { .. }
        | Request::Scan { .. }
        | Request::Query(_)
        | Request::BatchGetItem(_)
        | Request::TransactGetItems(_)
        | Request::ListStreams { .. }
        | Request::DescribeStream { .. }
        | Request::GetShardIterator(_)
        | Request::GetRecords { .. }
        | Request::DescribeTimeToLive { .. }
        | Request::SnapshotDatabase { .. } => AccessMode::ReadOnly,
        Request::CreateTable(_)
        | Request::DeleteTable { .. }
        | Request::PutItem { .. }
        | Request::DeleteItem { .. }
        | Request::UpdateItem(_)
        | Request::BatchWriteItem(_)
        | Request::TransactWriteItems(_)
        | Request::UpdateTimeToLive(_)
        | Request::SweepTimeToLive { .. }
        | Request::ResetDatabase
        | Request::RestoreSnapshot { .. }
        | Request::SeedTable { .. } => AccessMode::WriteExclusive,
    }
}

fn access_mode_error(request: Request, expected: AccessMode) -> Response {
    Response::Error(ProtocolError::new(
        ErrorKind::InternalServerError,
        format!(
            "Internal access-mode mismatch: request is {:?}, but {:?} execution was requested",
            request_access_mode(&request),
            expected
        ),
    ))
}

impl<S> Engine<S>
where
    S: Storage,
{
    pub fn new(storage: S) -> Self {
        Self {
            storage,
            streams: streams::StreamState::default(),
            ttl: ttl::TtlState::default(),
        }
    }

    pub fn storage(&self) -> &S {
        &self.storage
    }

    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.storage
    }

    pub fn sweep_ttl(&mut self, now_epoch_seconds: i64) -> Result<usize, ProtocolError> {
        self.ttl
            .sweep(&mut self.storage, &mut self.streams, now_epoch_seconds)
    }

    pub fn execute(&mut self, request: Request) -> Response {
        match request_access_mode(&request) {
            AccessMode::ReadOnly => self.execute_read(request),
            AccessMode::WriteExclusive => self.execute_write(request),
        }
    }

    pub fn execute_read_observed(
        &self,
        request: Request,
        observability: &ObservabilityHandle,
        request_id: &str,
    ) -> Response {
        let operation = request_operation(&request);
        let table = request_table(&request).map(ToOwned::to_owned);
        let started = Instant::now();
        emit_engine_started(
            observability,
            request_id,
            operation,
            table.as_deref(),
            OperationAccessMode::ReadOnly,
        );
        let response = self.execute_read(request);
        emit_engine_finished(
            observability,
            request_id,
            operation,
            table.as_deref(),
            OperationAccessMode::ReadOnly,
            started,
            &response,
        );
        response
    }

    pub fn execute_write_observed(
        &mut self,
        request: Request,
        observability: &ObservabilityHandle,
        request_id: &str,
    ) -> Response {
        let operation = request_operation(&request);
        let table = request_table(&request).map(ToOwned::to_owned);
        let started = Instant::now();
        emit_engine_started(
            observability,
            request_id,
            operation,
            table.as_deref(),
            OperationAccessMode::WriteExclusive,
        );
        let response = self.execute_write(request);
        emit_engine_finished(
            observability,
            request_id,
            operation,
            table.as_deref(),
            OperationAccessMode::WriteExclusive,
            started,
            &response,
        );
        response
    }

    pub fn execute_read(&self, request: Request) -> Response {
        match request {
            Request::DescribeTable { table_name } => self
                .storage
                .table_metadata(&table_name)
                .map(|result| Response::TableDescription(result.output))
                .unwrap_or_else(Response::Error),
            Request::ListTables => self
                .storage
                .list_tables()
                .map(|result| Response::TableNames(result.output))
                .unwrap_or_else(Response::Error),
            Request::GetItem {
                table_name,
                key,
                return_consumed_capacity,
            } => item::execute_get_item(&self.storage, table_name, key, return_consumed_capacity),
            Request::BatchGetItem(request) => batch::execute_batch_get(&self.storage, request),
            Request::TransactGetItems(request) => {
                batch::execute_transact_get(&self.storage, request)
            }
            Request::ListStreams { table_name } => self
                .streams
                .list(&self.storage, table_name)
                .unwrap_or_else(Response::Error),
            Request::DescribeStream { stream_arn } => self
                .streams
                .describe(&self.storage, stream_arn)
                .unwrap_or_else(Response::Error),
            Request::GetShardIterator(request) => self
                .streams
                .shard_iterator(&self.storage, request)
                .unwrap_or_else(Response::Error),
            Request::GetRecords {
                shard_iterator,
                limit,
            } => self
                .streams
                .records(shard_iterator, limit)
                .unwrap_or_else(Response::Error),
            Request::DescribeTimeToLive { table_name } => self
                .ttl
                .describe(&self.storage, table_name)
                .unwrap_or_else(Response::Error),
            Request::SnapshotDatabase { path } => {
                utilities::snapshot_database(&self.storage, path).unwrap_or_else(Response::Error)
            }
            Request::Scan {
                table_name,
                options,
            } => scan::execute_scan(&self.storage, table_name, options),
            Request::Query(query) => query::execute_query(&self.storage, query),
            request => access_mode_error(request, AccessMode::ReadOnly),
        }
    }

    pub fn execute_write(&mut self, request: Request) -> Response {
        match request {
            Request::CreateTable(definition) => {
                create_table::execute_create_table(&mut self.storage, definition)
            }
            Request::DeleteTable { table_name } => self
                .storage
                .delete_table(&table_name)
                .map(|result| Response::TableDescription(result.output))
                .unwrap_or_else(Response::Error),
            Request::PutItem {
                table_name,
                item,
                condition,
                expression,
                return_values,
                return_consumed_capacity,
            } => self.execute_put_item_recorded(
                table_name,
                item,
                condition,
                expression,
                return_values,
                return_consumed_capacity,
            ),
            Request::DeleteItem {
                table_name,
                key,
                condition,
                expression,
                return_values,
                return_consumed_capacity,
            } => self.execute_delete_item_recorded(
                table_name,
                key,
                condition,
                expression,
                return_values,
                return_consumed_capacity,
            ),
            Request::UpdateItem(request) => self.execute_update_item_recorded(request),
            Request::BatchWriteItem(request) => {
                batch::execute_batch_write(&mut self.storage, request)
            }
            Request::TransactWriteItems(request) => {
                batch::execute_transact_write(&mut self.storage, request)
            }
            Request::UpdateTimeToLive(request) => self
                .ttl
                .update(&self.storage, request)
                .unwrap_or_else(Response::Error),
            Request::SweepTimeToLive { now_epoch_seconds } => self
                .sweep_ttl(now_epoch_seconds)
                .map(|count| {
                    Response::Utility(rustdb_protocol::UtilityResult {
                        status: "OK".to_string(),
                        affected_count: Some(count),
                        path: None,
                    })
                })
                .unwrap_or_else(Response::Error),
            Request::ResetDatabase => {
                utilities::reset_database(&mut self.storage, &mut self.streams, &mut self.ttl)
                    .unwrap_or_else(Response::Error)
            }
            Request::SnapshotDatabase { path } => {
                utilities::snapshot_database(&self.storage, path).unwrap_or_else(Response::Error)
            }
            Request::RestoreSnapshot { path } => utilities::restore_snapshot(
                &mut self.storage,
                &mut self.streams,
                &mut self.ttl,
                path,
            )
            .unwrap_or_else(Response::Error),
            Request::SeedTable { table_name, items } => {
                utilities::seed_table(&mut self.storage, &mut self.streams, table_name, items)
                    .unwrap_or_else(Response::Error)
            }
            request => access_mode_error(request, AccessMode::WriteExclusive),
        }
    }

    fn execute_put_item_recorded(
        &mut self,
        table_name: String,
        item: AttributeMap,
        condition: Option<String>,
        expression: rustdb_protocol::ExpressionContext,
        return_values: ReturnValues,
        return_consumed_capacity: ReturnConsumedCapacity,
    ) -> Response {
        let context = match self.put_context(&table_name, item.clone(), &return_values) {
            Ok(context) => context,
            Err(error) => return Response::Error(error),
        };
        let response = item::execute_put_item(
            &mut self.storage,
            table_name.clone(),
            item,
            condition,
            expression,
            return_values,
            return_consumed_capacity,
        );
        if !matches!(response, Response::Error(_)) {
            let new_image = Some(context.item.clone());
            self.record_change(context, new_image);
        }
        response
    }

    fn execute_delete_item_recorded(
        &mut self,
        table_name: String,
        key: AttributeMap,
        condition: Option<String>,
        expression: rustdb_protocol::ExpressionContext,
        return_values: ReturnValues,
        return_consumed_capacity: ReturnConsumedCapacity,
    ) -> Response {
        let context = match self.key_context(&table_name, &key, &return_values) {
            Ok(context) => context,
            Err(error) => return Response::Error(error),
        };
        let response = item::execute_delete_item(
            &mut self.storage,
            table_name,
            key,
            condition,
            expression,
            return_values,
            return_consumed_capacity,
        );
        if !matches!(response, Response::Error(_)) {
            self.record_change(context, None);
        }
        response
    }

    fn execute_update_item_recorded(&mut self, request: UpdateItemRequest) -> Response {
        let context = match self.key_context(&request.table_name, &request.key, &ReturnValues::None)
        {
            Ok(context) => context,
            Err(error) => return Response::Error(error),
        };
        let table_name = request.table_name.clone();
        let key = context.key.clone();
        let response = item::execute_update_item(&mut self.storage, request);
        if !matches!(response, Response::Error(_)) {
            let new_image = self
                .storage
                .get_item(&table_name, &key)
                .map(|result| result.output)
                .unwrap_or(None);
            self.record_change(context, new_image);
        }
        response
    }

    fn put_context(
        &self,
        table_name: &str,
        item: AttributeMap,
        return_values: &ReturnValues,
    ) -> Result<ChangeContext, ProtocolError> {
        validate_put_delete_return_values(return_values)?;
        let definition = self.storage.table_metadata(table_name)?.output;
        let (key, item) = validation::validate_put_item(&definition, item)?;
        let old_image = self.storage.get_item(table_name, &key)?.output;
        Ok(ChangeContext {
            table_name: table_name.to_string(),
            definition,
            key,
            item,
            old_image,
        })
    }

    fn key_context(
        &self,
        table_name: &str,
        key: &AttributeMap,
        return_values: &ReturnValues,
    ) -> Result<ChangeContext, ProtocolError> {
        validate_put_delete_return_values(return_values)?;
        let definition = self.storage.table_metadata(table_name)?.output;
        let key = validation::validate_key_map(&definition, key)?;
        let old_image = self.storage.get_item(table_name, &key)?.output;
        Ok(ChangeContext {
            table_name: table_name.to_string(),
            definition,
            key,
            item: AttributeMap::new(),
            old_image,
        })
    }

    fn record_change(&mut self, context: ChangeContext, new_image: Option<AttributeMap>) {
        self.streams.record_change(
            &context.table_name,
            &context.definition,
            &context.key,
            context.old_image,
            new_image,
        );
    }
}

#[derive(Debug)]
struct ChangeContext {
    table_name: String,
    definition: TableDefinition,
    key: Key,
    item: AttributeMap,
    old_image: Option<AttributeMap>,
}

fn validate_put_delete_return_values(return_values: &ReturnValues) -> Result<(), ProtocolError> {
    match return_values {
        ReturnValues::None | ReturnValues::AllOld => Ok(()),
        ReturnValues::AllNew | ReturnValues::UpdatedOld | ReturnValues::UpdatedNew => {
            Err(ProtocolError::new(
                rustdb_protocol::ErrorKind::ValidationException,
                "ReturnValues for PutItem and DeleteItem must be NONE or ALL_OLD",
            ))
        }
    }
}

fn emit_engine_started(
    observability: &ObservabilityHandle,
    request_id: &str,
    operation: &'static str,
    table: Option<&str>,
    access_mode: OperationAccessMode,
) {
    let mut event = RustDbEvent::new(EventKind::EngineOperationStarted, EventLevel::Debug)
        .request_id(request_id)
        .operation(operation)
        .access_mode(access_mode);
    if let Some(table) = table {
        event = event.table(table);
    }
    observability.emit(event);
}

fn emit_engine_finished(
    observability: &ObservabilityHandle,
    request_id: &str,
    operation: &'static str,
    table: Option<&str>,
    access_mode: OperationAccessMode,
    started: Instant,
    response: &Response,
) {
    let duration = elapsed_ms(started);
    let mut event = RustDbEvent::new(
        if matches!(response, Response::Error(_)) {
            EventKind::EngineOperationFailed
        } else {
            EventKind::EngineOperationFinished
        },
        if matches!(response, Response::Error(_)) {
            EventLevel::Warn
        } else {
            EventLevel::Debug
        },
    )
    .request_id(request_id)
    .operation(operation)
    .access_mode(access_mode)
    .duration_ms(duration)
    .status(if matches!(response, Response::Error(_)) {
        EventStatus::Error
    } else {
        EventStatus::Ok
    });

    if let Some(table) = table {
        event = event.table(table);
    }
    if let Some(count) = response_count(response) {
        event = event.detail("result_count", count);
        observability
            .metrics()
            .record_returned_items(operation, count);
    }
    if let Some(units) = response_consumed_capacity_units(response) {
        event = event.detail("consumed_capacity_units", units);
    }
    if let Response::Error(error) = response {
        event = event.detail("error_kind", error.kind.aws_name());
    }

    observability.emit(event);
}

fn request_operation(request: &Request) -> &'static str {
    match request {
        Request::CreateTable(_) => "CreateTable",
        Request::DescribeTable { .. } => "DescribeTable",
        Request::ListTables => "ListTables",
        Request::DeleteTable { .. } => "DeleteTable",
        Request::PutItem { .. } => "PutItem",
        Request::GetItem { .. } => "GetItem",
        Request::DeleteItem { .. } => "DeleteItem",
        Request::Scan { .. } => "Scan",
        Request::Query(_) => "Query",
        Request::UpdateItem(_) => "UpdateItem",
        Request::BatchGetItem(_) => "BatchGetItem",
        Request::BatchWriteItem(_) => "BatchWriteItem",
        Request::TransactGetItems(_) => "TransactGetItems",
        Request::TransactWriteItems(_) => "TransactWriteItems",
        Request::ListStreams { .. } => "ListStreams",
        Request::DescribeStream { .. } => "DescribeStream",
        Request::GetShardIterator(_) => "GetShardIterator",
        Request::GetRecords { .. } => "GetRecords",
        Request::UpdateTimeToLive(_) => "UpdateTimeToLive",
        Request::DescribeTimeToLive { .. } => "DescribeTimeToLive",
        Request::SweepTimeToLive { .. } => "SweepTimeToLive",
        Request::ResetDatabase => "ResetDatabase",
        Request::SnapshotDatabase { .. } => "SnapshotDatabase",
        Request::RestoreSnapshot { .. } => "RestoreSnapshot",
        Request::SeedTable { .. } => "SeedTable",
    }
}

fn request_table(request: &Request) -> Option<&str> {
    match request {
        Request::CreateTable(definition) => Some(&definition.name),
        Request::DescribeTable { table_name }
        | Request::DeleteTable { table_name }
        | Request::PutItem { table_name, .. }
        | Request::GetItem { table_name, .. }
        | Request::DeleteItem { table_name, .. }
        | Request::Scan { table_name, .. }
        | Request::DescribeTimeToLive { table_name }
        | Request::SeedTable { table_name, .. } => Some(table_name),
        Request::Query(request) => Some(&request.table_name),
        Request::UpdateItem(request) => Some(&request.table_name),
        Request::UpdateTimeToLive(request) => Some(&request.table_name),
        Request::ListStreams { table_name } => table_name.as_deref(),
        _ => None,
    }
}

fn response_count(response: &Response) -> Option<usize> {
    match response {
        Response::TableNames(tables) => Some(tables.len()),
        Response::Item(item) => Some(usize::from(item.is_some())),
        Response::ItemWithCapacity { item, .. } => Some(usize::from(item.is_some())),
        Response::Attributes(attributes) => Some(usize::from(attributes.is_some())),
        Response::AttributesWithCapacity { attributes, .. } => {
            Some(usize::from(attributes.is_some()))
        }
        Response::Items(items) => Some(items.len()),
        Response::Read(result) => Some(result.count),
        Response::BatchGet(result) => Some(result.responses.values().map(Vec::len).sum()),
        Response::TransactGet(result) => Some(result.responses.len()),
        Response::StreamList(streams) => Some(streams.len()),
        Response::StreamRecords(result) => Some(result.records.len()),
        Response::Utility(result) => result.affected_count,
        _ => None,
    }
}

fn response_consumed_capacity_units(response: &Response) -> Option<f64> {
    match response {
        Response::ItemWithCapacity {
            consumed_capacity, ..
        }
        | Response::AttributesWithCapacity {
            consumed_capacity, ..
        }
        | Response::EmptyWithCapacity {
            consumed_capacity, ..
        } => consumed_capacity
            .as_ref()
            .map(|capacity| capacity.capacity_units),
        Response::Read(result) => result
            .consumed_capacity
            .as_ref()
            .map(|capacity| capacity.capacity_units),
        Response::BatchGet(result) => Some(
            result
                .consumed_capacity
                .iter()
                .map(|capacity| capacity.capacity_units)
                .sum(),
        ),
        Response::BatchWrite(result) => Some(
            result
                .consumed_capacity
                .iter()
                .map(|capacity| capacity.capacity_units)
                .sum(),
        ),
        Response::TransactGet(result) => Some(
            result
                .consumed_capacity
                .iter()
                .map(|capacity| capacity.capacity_units)
                .sum(),
        ),
        Response::TransactWriteWithCapacity { consumed_capacity } => Some(
            consumed_capacity
                .iter()
                .map(|capacity| capacity.capacity_units)
                .sum(),
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rustdb_observability::{ObservabilityConfig, ObservabilityHandle};
    use rustdb_protocol::{
        AttributeMap, AttributeValue, BatchGetRequest, BatchGetTableRequest, BatchWriteItem,
        BatchWriteRequest, ErrorKind, ExpressionContext, GetShardIteratorRequest, IndexKind,
        IndexProjection, KeyCondition, KeySchema, KeyType, QueryRequest, ReadOptions, Request,
        Response, ReturnConsumedCapacity, ReturnValues, SecondaryIndexDefinition, Select,
        ShardIteratorType, SortCondition, StreamEventName, TableDefinition, TimeToLiveStatus,
        TransactGetItem, TransactGetRequest, TransactWriteItem, TransactWriteRequest,
        UpdateItemRequest, UpdateTimeToLiveRequest,
    };
    use rustdb_storage_memory::MemoryStorage;

    use super::*;

    #[test]
    fn request_access_mode_classifies_read_only_operations() {
        let key = item([("pk", AttributeValue::S("user#1".to_string()))]);
        let read_only = vec![
            Request::DescribeTable {
                table_name: "Users".to_string(),
            },
            Request::ListTables,
            Request::GetItem {
                table_name: "Users".to_string(),
                key: key.clone(),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            },
            Request::Scan {
                table_name: "Users".to_string(),
                options: ReadOptions::default(),
            },
            Request::Query(QueryRequest {
                table_name: "Users".to_string(),
                key_condition: KeyCondition {
                    partition_key: "pk".to_string(),
                    partition_value: AttributeValue::S("user#1".to_string()),
                    sort_key: None,
                    sort_condition: None,
                },
                scan_index_forward: true,
                options: ReadOptions::default(),
            }),
            Request::BatchGetItem(BatchGetRequest {
                request_items: BTreeMap::new(),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Request::TransactGetItems(TransactGetRequest {
                items: Vec::new(),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Request::ListStreams { table_name: None },
            Request::DescribeStream {
                stream_arn: "arn:aws:dynamodb:local:000000000000:table/Users/stream/rustdb"
                    .to_string(),
            },
            Request::GetShardIterator(GetShardIteratorRequest {
                stream_arn: "arn:aws:dynamodb:local:000000000000:table/Users/stream/rustdb"
                    .to_string(),
                shard_id: streams::SHARD_ID.to_string(),
                shard_iterator_type: ShardIteratorType::TrimHorizon,
                sequence_number: None,
            }),
            Request::GetRecords {
                shard_iterator: "rustdb-iterator::stream::0".to_string(),
                limit: None,
            },
            Request::DescribeTimeToLive {
                table_name: "Users".to_string(),
            },
            Request::SnapshotDatabase {
                path: "snapshot.sqlite".to_string(),
            },
        ];

        for request in read_only {
            assert_eq!(
                request_access_mode(&request),
                AccessMode::ReadOnly,
                "{request:?}"
            );
        }
    }

    #[test]
    fn request_access_mode_classifies_write_exclusive_operations() {
        let key = item([("pk", AttributeValue::S("user#1".to_string()))]);
        let user_item = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
        ]);
        let write_exclusive = vec![
            Request::CreateTable(user_table_without_sort()),
            Request::DeleteTable {
                table_name: "Users".to_string(),
            },
            put_request("Users", user_item.clone()),
            delete_request("Users", key.clone()),
            Request::UpdateItem(UpdateItemRequest {
                table_name: "Users".to_string(),
                key: key.clone(),
                update_expression: "SET name = :name".to_string(),
                condition: None,
                expression: ExpressionContext {
                    names: BTreeMap::new(),
                    values: BTreeMap::from([(
                        ":name".to_string(),
                        AttributeValue::S("Ada".to_string()),
                    )]),
                },
                return_values: ReturnValues::None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Request::BatchWriteItem(BatchWriteRequest {
                request_items: BTreeMap::new(),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Request::TransactWriteItems(TransactWriteRequest {
                items: vec![TransactWriteItem::Put {
                    table_name: "Users".to_string(),
                    item: user_item,
                    condition: None,
                    expression: ExpressionContext::default(),
                }],
                client_request_token: None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Request::UpdateTimeToLive(UpdateTimeToLiveRequest {
                table_name: "Users".to_string(),
                attribute_name: "expires_at".to_string(),
                enabled: true,
            }),
            Request::SweepTimeToLive {
                now_epoch_seconds: 1,
            },
            Request::ResetDatabase,
            Request::RestoreSnapshot {
                path: "snapshot.sqlite".to_string(),
            },
            Request::SeedTable {
                table_name: "Users".to_string(),
                items: Vec::new(),
            },
        ];

        for request in write_exclusive {
            assert_eq!(
                request_access_mode(&request),
                AccessMode::WriteExclusive,
                "{request:?}"
            );
        }
    }

    #[test]
    fn split_execute_paths_enforce_access_mode() {
        let mut engine = test_engine();
        assert!(matches!(
            engine.execute_write(Request::CreateTable(user_table_without_sort())),
            Response::TableDescription(created) if created.name == "Users"
        ));

        assert_eq!(
            engine.execute_read(Request::ListTables),
            Response::TableNames(vec!["Users".to_string()])
        );

        assert!(matches!(
            engine.execute_read(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("name", AttributeValue::S("Ada".to_string())),
                ]),
            )),
            Response::Error(error) if error.kind == ErrorKind::InternalServerError
                && error.message.contains("access-mode mismatch")
        ));

        assert!(matches!(
            engine.execute_write(Request::ListTables),
            Response::Error(error) if error.kind == ErrorKind::InternalServerError
                && error.message.contains("access-mode mismatch")
        ));
    }

    #[test]
    fn table_lifecycle_behaves_like_tier1_dynamodb() {
        let mut engine = test_engine();
        let table = user_table_without_sort();

        assert!(matches!(
            engine.execute(Request::CreateTable(table.clone())),
            Response::TableDescription(created) if created.name == "Users"
        ));
        assert!(matches!(
            engine.execute(Request::CreateTable(table)),
            Response::Error(error) if error.kind == ErrorKind::ResourceInUseException
        ));
        assert_eq!(
            engine.execute(Request::ListTables),
            Response::TableNames(vec!["Users".to_string()])
        );
        assert!(matches!(
            engine.execute(Request::DescribeTable {
                table_name: "Users".to_string()
            }),
            Response::TableDescription(described) if described.name == "Users"
        ));
        assert!(matches!(
            engine.execute(Request::DeleteTable {
                table_name: "Users".to_string()
            }),
            Response::TableDescription(deleted) if deleted.name == "Users"
        ));
        assert!(matches!(
            engine.execute(Request::DescribeTable {
                table_name: "Users".to_string()
            }),
            Response::Error(error) if error.kind == ErrorKind::ResourceNotFoundException
        ));
    }

    #[test]
    fn put_get_delete_scan_and_query_round_trip() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let user = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
            ("visits", AttributeValue::N("3".to_string())),
            (
                "tags",
                AttributeValue::Ss(vec!["math".to_string(), "math".to_string()]),
            ),
        ]);

        assert_eq!(engine.execute(put_request("Users", user)), Response::Empty);

        let key = item([("pk", AttributeValue::S("user#1".to_string()))]);
        let Response::Item(Some(stored)) = engine.execute(Request::GetItem {
            table_name: "Users".to_string(),
            key: key.clone(),
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }) else {
            panic!("expected stored item");
        };
        assert_eq!(stored["name"], AttributeValue::S("Ada".to_string()));
        assert_eq!(stored["tags"], AttributeValue::Ss(vec!["math".to_string()]));

        assert_eq!(
            engine.execute(Request::Scan {
                table_name: "Users".to_string(),
                options: ReadOptions::default(),
            }),
            read_items(vec![stored.clone()])
        );

        assert_eq!(
            engine.execute(Request::Query(QueryRequest {
                table_name: "Users".to_string(),
                key_condition: KeyCondition {
                    partition_key: "pk".to_string(),
                    partition_value: AttributeValue::S("user#1".to_string()),
                    sort_key: None,
                    sort_condition: None,
                },
                scan_index_forward: true,
                options: ReadOptions::default(),
            })),
            read_items(vec![stored.clone()])
        );

        assert!(matches!(
            engine.execute(delete_request("Users", key.clone())),
            Response::Empty
        ));
        assert_eq!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(None)
        );
    }

    #[test]
    fn returns_consumed_capacity_only_when_requested() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let user = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
        ]);
        assert!(matches!(
            engine.execute(Request::PutItem {
                table_name: "Users".to_string(),
                item: user,
                condition: None,
                expression: ExpressionContext::default(),
                return_values: ReturnValues::None,
                return_consumed_capacity: ReturnConsumedCapacity::Total,
            }),
            Response::EmptyWithCapacity {
                consumed_capacity: Some(capacity)
            } if capacity.table_name.as_deref() == Some("Users")
                && capacity.capacity_units >= 1.0
        ));

        let key = item([("pk", AttributeValue::S("user#1".to_string()))]);
        assert!(matches!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: key.clone(),
                return_consumed_capacity: ReturnConsumedCapacity::Total,
            }),
            Response::ItemWithCapacity {
                item: Some(_),
                consumed_capacity: Some(capacity),
            } if capacity.table_name.as_deref() == Some("Users")
                && capacity.capacity_units >= 1.0
        ));
        assert!(matches!(
            engine.execute(Request::Scan {
                table_name: "Users".to_string(),
                options: ReadOptions {
                    return_consumed_capacity: ReturnConsumedCapacity::Total,
                    ..ReadOptions::default()
                },
            }),
            Response::Read(result) if result.consumed_capacity.is_some()
        ));

        assert!(matches!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(Some(_))
        ));
    }

    #[test]
    fn key_and_item_validation_rejects_invalid_requests() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_sort()));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([("pk", AttributeValue::S("user#1".to_string()))])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("Missing sort key")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::N("1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                ])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("wrong AttributeValue type")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                    ("bad_set", AttributeValue::Ss(Vec::new())),
                ])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("sets must not be empty")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                    ("bad_number", AttributeValue::N("NaN".to_string())),
                ])
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("Invalid number")
        ));

        assert!(matches!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                    ("extra", AttributeValue::S("x".to_string())),
                ]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("unexpected key attribute")
        ));
    }

    #[test]
    fn number_validation_uses_dynamodb_decimal_bounds() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_numeric_sort()));

        assert_eq!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    (
                        "sk",
                        AttributeValue::N(
                            "9.9999999999999999999999999999999999999e125".to_string(),
                        ),
                    ),
                ]),
            )),
            Response::Empty
        );
        assert_eq!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::N("1e-130".to_string())),
                ]),
            )),
            Response::Empty
        );

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::N("1e126".to_string())),
                ]),
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("outside DynamoDB range")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    (
                        "sk",
                        AttributeValue::N("123456789012345678901234567890123456789".to_string()),
                    ),
                ]),
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("38 digits")
        ));
    }

    #[test]
    fn binary_keys_enforce_dynamodb_byte_limits() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(binary_table_with_sort()));

        assert_eq!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::B(vec![1; 64])),
                    ("sk", AttributeValue::B(vec![2; 64])),
                ]),
            )),
            Response::Empty
        );

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::B(vec![1; 2049])),
                    ("sk", AttributeValue::B(vec![2; 64])),
                ]),
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("2048 bytes")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::B(vec![1; 64])),
                    ("sk", AttributeValue::B(vec![2; 1025])),
                ]),
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("1024 bytes")
        ));
    }

    #[test]
    fn conditional_put_and_delete_use_existing_item_state() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let user = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
        ]);
        assert_eq!(
            engine.execute(Request::PutItem {
                table_name: "Users".to_string(),
                item: user.clone(),
                condition: Some("attribute_not_exists(pk)".to_string()),
                expression: ExpressionContext::default(),
                return_values: ReturnValues::None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Empty
        );

        assert!(matches!(
            engine.execute(Request::PutItem {
                table_name: "Users".to_string(),
                item: user,
                condition: Some("attribute_not_exists(pk)".to_string()),
                expression: ExpressionContext::default(),
                return_values: ReturnValues::None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Error(error) if error.kind == ErrorKind::ConditionalCheckFailedException
        ));

        let mut expression = ExpressionContext::default();
        expression
            .names
            .insert("#name".to_string(), "name".to_string());
        expression
            .values
            .insert(":name".to_string(), AttributeValue::S("Ada".to_string()));
        assert!(matches!(
            engine.execute(Request::DeleteItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                condition: Some("#name = :name".to_string()),
                expression,
                return_values: ReturnValues::AllOld,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Attributes(Some(old)) if old["name"] == AttributeValue::S("Ada".to_string())
        ));
    }

    #[test]
    fn string_keys_enforce_dynamodb_byte_limits() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_sort()));

        assert_eq!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("p".repeat(2048))),
                    ("sk", AttributeValue::S("s".repeat(1024))),
                ]),
            )),
            Response::Empty
        );

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("p".repeat(2049))),
                    ("sk", AttributeValue::S("s".to_string())),
                ]),
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("2048 bytes")
        ));

        assert!(matches!(
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("p".to_string())),
                    ("sk", AttributeValue::S("s".repeat(1025))),
                ]),
            )),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("1024 bytes")
        ));
    }

    #[test]
    fn update_item_applies_expressions_and_return_values() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#1".to_string())),
                ("visits", AttributeValue::N("2".to_string())),
                ("roles", AttributeValue::Ss(vec!["admin".to_string()])),
                (
                    "old_roles",
                    AttributeValue::Ss(vec!["old".to_string(), "keep".to_string()]),
                ),
                ("stale", AttributeValue::S("remove me".to_string())),
            ]),
        ));

        let mut expression = ExpressionContext::default();
        expression
            .values
            .insert(":inc".to_string(), AttributeValue::N("3".to_string()));
        expression
            .values
            .insert(":zero".to_string(), AttributeValue::N("0".to_string()));
        expression
            .values
            .insert(":city".to_string(), AttributeValue::S("Paris".to_string()));
        expression.values.insert(
            ":new_roles".to_string(),
            AttributeValue::Ss(vec!["writer".to_string(), "admin".to_string()]),
        );
        expression.values.insert(
            ":remove_roles".to_string(),
            AttributeValue::Ss(vec!["old".to_string()]),
        );

        let Response::Attributes(Some(updated)) = engine.execute(Request::UpdateItem(
            UpdateItemRequest {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                update_expression: "SET visits = visits + :inc, created = if_not_exists(created, :zero) + :inc, profile.city = if_not_exists(profile.city, :city) REMOVE stale ADD roles :new_roles DELETE old_roles :remove_roles".to_string(),
                condition: Some("attribute_exists(pk)".to_string()),
                expression,
                return_values: ReturnValues::UpdatedNew,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            },
        )) else {
            panic!("expected updated attributes");
        };
        assert_eq!(updated["visits"], AttributeValue::N("5".to_string()));
        assert_eq!(updated["created"], AttributeValue::N("3".to_string()));
        assert!(updated.contains_key("profile"));
        assert!(updated.contains_key("roles"));
        assert!(updated.contains_key("old_roles"));
        assert!(!updated.contains_key("stale"));

        let Response::Item(Some(stored)) = engine.execute(Request::GetItem {
            table_name: "Users".to_string(),
            key: item([("pk", AttributeValue::S("user#1".to_string()))]),
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }) else {
            panic!("expected stored item");
        };
        assert_eq!(stored["visits"], AttributeValue::N("5".to_string()));
        assert_eq!(stored["created"], AttributeValue::N("3".to_string()));
        assert_eq!(
            stored["roles"],
            AttributeValue::Ss(vec!["admin".to_string(), "writer".to_string()])
        );
        assert_eq!(
            stored["old_roles"],
            AttributeValue::Ss(vec!["keep".to_string()])
        );
        assert!(!stored.contains_key("stale"));
    }

    #[test]
    fn numeric_expressions_use_exact_decimal_semantics() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#1".to_string())),
                ("visits", AttributeValue::N("0.1".to_string())),
                ("score", AttributeValue::N("9007199254740993".to_string())),
            ]),
        ));

        let mut expression = ExpressionContext::default();
        expression
            .values
            .insert(":inc".to_string(), AttributeValue::N("0.2".to_string()));

        assert!(matches!(
            engine.execute(Request::UpdateItem(UpdateItemRequest {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                update_expression: "SET visits = visits + :inc".to_string(),
                condition: None,
                expression,
                return_values: ReturnValues::AllNew,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Attributes(Some(updated)) if updated["visits"] == AttributeValue::N("0.3".to_string())
        ));

        let mut expression = ExpressionContext::default();
        expression.values.insert(
            ":rounded".to_string(),
            AttributeValue::N("9007199254740992".to_string()),
        );
        assert!(matches!(
            engine.execute(Request::DeleteItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                condition: Some("score = :rounded".to_string()),
                expression,
                return_values: ReturnValues::None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Error(error) if error.kind == ErrorKind::ConditionalCheckFailedException
        ));
    }

    #[test]
    fn update_item_rejects_key_mutations() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let mut expression = ExpressionContext::default();
        expression.values.insert(
            ":other".to_string(),
            AttributeValue::S("user#2".to_string()),
        );
        assert!(matches!(
            engine.execute(Request::UpdateItem(UpdateItemRequest {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                update_expression: "SET pk = :other".to_string(),
                condition: None,
                expression,
                return_values: ReturnValues::None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("cannot modify key")
        ));
    }

    #[test]
    fn query_supports_sort_key_prefix_range_and_reverse_order() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_sort()));

        for sk in ["order#1", "order#2", "profile"] {
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S(sk.to_string())),
                ]),
            ));
        }

        let Response::Read(result) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: Some("sk".to_string()),
                sort_condition: Some(SortCondition::BeginsWith(AttributeValue::S(
                    "order#".to_string(),
                ))),
            },
            scan_index_forward: false,
            options: ReadOptions::default(),
        })) else {
            panic!("expected query items");
        };
        let items = result.items;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["sk"], AttributeValue::S("order#2".to_string()));
        assert_eq!(items[1]["sk"], AttributeValue::S("order#1".to_string()));

        let Response::Read(result) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: Some("sk".to_string()),
                sort_condition: Some(SortCondition::Between {
                    lower: AttributeValue::S("order#1".to_string()),
                    upper: AttributeValue::S("order#9".to_string()),
                }),
            },
            scan_index_forward: true,
            options: ReadOptions::default(),
        })) else {
            panic!("expected query items");
        };
        assert_eq!(result.items.len(), 2);
    }

    #[test]
    fn scan_supports_limit_exclusive_start_key_projection_and_count_select() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_sort()));

        for (sk, name) in [("a", "Ada"), ("b", "Byron"), ("c", "Curry")] {
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S(sk.to_string())),
                    ("name", AttributeValue::S(name.to_string())),
                    ("hidden", AttributeValue::S("secret".to_string())),
                ]),
            ));
        }

        let Response::Read(first_page) = engine.execute(Request::Scan {
            table_name: "Users".to_string(),
            options: ReadOptions {
                limit: Some(2),
                projection: Some(vec!["pk".to_string(), "name".to_string()]),
                ..ReadOptions::default()
            },
        }) else {
            panic!("expected scan page");
        };
        assert_eq!(first_page.count, 2);
        assert_eq!(first_page.scanned_count, 2);
        assert_eq!(first_page.items.len(), 2);
        assert!(first_page.items[0].contains_key("pk"));
        assert!(first_page.items[0].contains_key("name"));
        assert!(!first_page.items[0].contains_key("hidden"));
        assert!(first_page.last_evaluated_key.is_some());

        let Response::Read(second_page) = engine.execute(Request::Scan {
            table_name: "Users".to_string(),
            options: ReadOptions {
                exclusive_start_key: first_page.last_evaluated_key,
                ..ReadOptions::default()
            },
        }) else {
            panic!("expected second scan page");
        };
        assert_eq!(second_page.count, 1);
        assert_eq!(second_page.last_evaluated_key, None);

        let Response::Read(count_only) = engine.execute(Request::Scan {
            table_name: "Users".to_string(),
            options: ReadOptions {
                select: Select::Count,
                ..ReadOptions::default()
            },
        }) else {
            panic!("expected count scan");
        };
        assert_eq!(count_only.count, 3);
        assert_eq!(count_only.scanned_count, 3);
        assert!(count_only.items.is_empty());
    }

    #[test]
    fn query_pagination_uses_canonical_numeric_sort_key_ordering() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_numeric_sort()));

        for sk in ["10", "2", "1"] {
            engine.execute(put_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::N(sk.to_string())),
                ]),
            ));
        }

        let Response::Read(first_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: None,
                sort_condition: None,
            },
            scan_index_forward: true,
            options: ReadOptions {
                limit: Some(2),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected query page");
        };
        assert_eq!(
            first_page.items[0]["sk"],
            AttributeValue::N("1".to_string())
        );
        assert_eq!(
            first_page.items[1]["sk"],
            AttributeValue::N("2".to_string())
        );
        assert!(first_page.last_evaluated_key.is_some());

        let Response::Read(second_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: None,
                sort_condition: None,
            },
            scan_index_forward: true,
            options: ReadOptions {
                exclusive_start_key: first_page.last_evaluated_key,
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected second query page");
        };
        assert_eq!(
            second_page.items[0]["sk"],
            AttributeValue::N("10".to_string())
        );
        assert_eq!(second_page.last_evaluated_key, None);
    }

    #[test]
    fn secondary_indexes_track_put_update_delete_and_lsi_queries() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_with_secondary_indexes()));

        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#1".to_string())),
                ("sk", AttributeValue::S("profile".to_string())),
                ("email", AttributeValue::S("ada@example.com".to_string())),
                ("created", AttributeValue::N("1".to_string())),
                ("status", AttributeValue::S("active".to_string())),
                ("name", AttributeValue::S("Ada".to_string())),
                ("hidden", AttributeValue::S("secret".to_string())),
            ]),
        ));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#2".to_string())),
                ("sk", AttributeValue::S("profile".to_string())),
                ("email", AttributeValue::S("ada@example.com".to_string())),
                ("created", AttributeValue::N("2".to_string())),
                ("status", AttributeValue::S("active".to_string())),
                ("name", AttributeValue::S("Ada Clone".to_string())),
            ]),
        ));

        let Response::Read(gsi_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "email".to_string(),
                partition_value: AttributeValue::S("ada@example.com".to_string()),
                sort_key: Some("created".to_string()),
                sort_condition: Some(SortCondition::Between {
                    lower: AttributeValue::N("0".to_string()),
                    upper: AttributeValue::N("9".to_string()),
                }),
            },
            scan_index_forward: true,
            options: ReadOptions {
                index_name: Some("GsiEmailCreated".to_string()),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected GSI query page");
        };
        assert_eq!(gsi_page.count, 2);
        assert_eq!(
            gsi_page.items[0]["pk"],
            AttributeValue::S("user#1".to_string())
        );
        assert_eq!(
            gsi_page.items[0]["name"],
            AttributeValue::S("Ada".to_string())
        );
        assert!(!gsi_page.items[0].contains_key("status"));
        assert!(!gsi_page.items[0].contains_key("hidden"));

        let mut expression = ExpressionContext::default();
        expression.values.insert(
            ":email".to_string(),
            AttributeValue::S("ada+new@example.com".to_string()),
        );
        assert_eq!(
            engine.execute(Request::UpdateItem(UpdateItemRequest {
                table_name: "Users".to_string(),
                key: item([
                    ("pk", AttributeValue::S("user#1".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                ]),
                update_expression: "SET email = :email".to_string(),
                condition: None,
                expression,
                return_values: ReturnValues::None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Empty
        );

        let old_email = query_index_partition(
            &mut engine,
            "GsiEmailCreated",
            "email",
            AttributeValue::S("ada@example.com".to_string()),
        );
        assert_eq!(old_email.items.len(), 1);
        assert_eq!(
            old_email.items[0]["pk"],
            AttributeValue::S("user#2".to_string())
        );

        let new_email = query_index_partition(
            &mut engine,
            "GsiEmailCreated",
            "email",
            AttributeValue::S("ada+new@example.com".to_string()),
        );
        assert_eq!(new_email.items.len(), 1);
        assert_eq!(
            new_email.items[0]["pk"],
            AttributeValue::S("user#1".to_string())
        );

        assert_eq!(
            engine.execute(delete_request(
                "Users",
                item([
                    ("pk", AttributeValue::S("user#2".to_string())),
                    ("sk", AttributeValue::S("profile".to_string())),
                ])
            )),
            Response::Empty
        );
        let old_email = query_index_partition(
            &mut engine,
            "GsiEmailCreated",
            "email",
            AttributeValue::S("ada@example.com".to_string()),
        );
        assert_eq!(old_email.items.len(), 0);

        let Response::Read(lsi_page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: "pk".to_string(),
                partition_value: AttributeValue::S("user#1".to_string()),
                sort_key: Some("status".to_string()),
                sort_condition: Some(SortCondition::Equal(AttributeValue::S(
                    "active".to_string(),
                ))),
            },
            scan_index_forward: true,
            options: ReadOptions {
                index_name: Some("LsiStatus".to_string()),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected LSI query page");
        };
        assert_eq!(lsi_page.items.len(), 1);
        assert_eq!(
            lsi_page.items[0]["pk"],
            AttributeValue::S("user#1".to_string())
        );
    }

    #[test]
    fn batch_get_and_write_project_delete_and_validate_atomically() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let mut writes = BTreeMap::new();
        writes.insert(
            "Users".to_string(),
            vec![
                BatchWriteItem::Put {
                    item: item([
                        ("pk", AttributeValue::S("user#1".to_string())),
                        ("name", AttributeValue::S("Ada".to_string())),
                        ("hidden", AttributeValue::S("secret".to_string())),
                    ]),
                },
                BatchWriteItem::Put {
                    item: item([
                        ("pk", AttributeValue::S("user#2".to_string())),
                        ("name", AttributeValue::S("Byron".to_string())),
                    ]),
                },
            ],
        );
        assert!(matches!(
            engine.execute(Request::BatchWriteItem(BatchWriteRequest {
                request_items: writes,
                return_consumed_capacity: ReturnConsumedCapacity::Total,
            })),
            Response::BatchWrite(result) if result.unprocessed_items.is_empty()
                && result.consumed_capacity.len() == 1
                && result.consumed_capacity[0].table_name.as_deref() == Some("Users")
        ));

        let mut reads = BTreeMap::new();
        reads.insert(
            "Users".to_string(),
            BatchGetTableRequest {
                keys: vec![
                    item([("pk", AttributeValue::S("user#1".to_string()))]),
                    item([("pk", AttributeValue::S("user#2".to_string()))]),
                ],
                consistent_read: true,
                projection: Some(vec!["pk".to_string(), "name".to_string()]),
            },
        );
        let Response::BatchGet(result) = engine.execute(Request::BatchGetItem(BatchGetRequest {
            request_items: reads,
            return_consumed_capacity: ReturnConsumedCapacity::Total,
        })) else {
            panic!("expected BatchGetItem result");
        };
        let users = &result.responses["Users"];
        assert_eq!(users.len(), 2);
        assert_eq!(users[0]["name"], AttributeValue::S("Ada".to_string()));
        assert!(!users[0].contains_key("hidden"));
        assert!(result.unprocessed_keys.is_empty());
        assert_eq!(result.consumed_capacity.len(), 1);
        assert_eq!(
            result.consumed_capacity[0].table_name.as_deref(),
            Some("Users")
        );

        let mut deletes = BTreeMap::new();
        deletes.insert(
            "Users".to_string(),
            vec![BatchWriteItem::Delete {
                key: item([("pk", AttributeValue::S("user#2".to_string()))]),
            }],
        );
        assert!(matches!(
            engine.execute(Request::BatchWriteItem(BatchWriteRequest {
                request_items: deletes,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::BatchWrite(_)
        ));
        assert_eq!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#2".to_string()))]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(None)
        );

        let mut invalid = BTreeMap::new();
        invalid.insert(
            "Users".to_string(),
            vec![
                BatchWriteItem::Put {
                    item: item([("pk", AttributeValue::S("user#3".to_string()))]),
                },
                BatchWriteItem::Delete {
                    key: item([("wrong", AttributeValue::S("user#missing".to_string()))]),
                },
            ],
        );
        assert!(matches!(
            engine.execute(Request::BatchWriteItem(BatchWriteRequest {
                request_items: invalid,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
        ));
        assert_eq!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#3".to_string()))]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(None)
        );
    }

    #[test]
    fn batch_and_transaction_limits_return_validation_errors() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        let mut batch_get = BTreeMap::new();
        batch_get.insert(
            "Users".to_string(),
            BatchGetTableRequest {
                keys: (0..101)
                    .map(|index| item([("pk", AttributeValue::S(format!("user#{index}")))]))
                    .collect(),
                consistent_read: false,
                projection: None,
            },
        );
        assert!(matches!(
            engine.execute(Request::BatchGetItem(BatchGetRequest {
                request_items: batch_get,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("BatchGetItem")
        ));

        let mut batch_write = BTreeMap::new();
        batch_write.insert(
            "Users".to_string(),
            (0..26)
                .map(|index| BatchWriteItem::Put {
                    item: item([("pk", AttributeValue::S(format!("user#{index}")))]),
                })
                .collect(),
        );
        assert!(matches!(
            engine.execute(Request::BatchWriteItem(BatchWriteRequest {
                request_items: batch_write,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("BatchWriteItem")
        ));

        assert!(matches!(
            engine.execute(Request::TransactGetItems(TransactGetRequest {
                items: (0..101)
                    .map(|index| TransactGetItem {
                        table_name: "Users".to_string(),
                        key: item([("pk", AttributeValue::S(format!("user#{index}")))]),
                        projection: None,
                    })
                    .collect(),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("TransactGetItems")
        ));

        assert!(matches!(
            engine.execute(Request::TransactWriteItems(TransactWriteRequest {
                items: (0..101)
                    .map(|index| TransactWriteItem::Put {
                        table_name: "Users".to_string(),
                        item: item([("pk", AttributeValue::S(format!("user#{index}")))]),
                        condition: None,
                        expression: ExpressionContext::default(),
                    })
                    .collect(),
                client_request_token: None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::Error(error) if error.kind == ErrorKind::ValidationException
                && error.message.contains("TransactWriteItems")
        ));
    }

    #[test]
    fn transactions_get_write_and_cancel_without_partial_apply() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#1".to_string())),
                ("name", AttributeValue::S("Ada".to_string())),
                ("visits", AttributeValue::N("1".to_string())),
            ]),
        ));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#3".to_string())),
                ("name", AttributeValue::S("Temp".to_string())),
            ]),
        ));

        let Response::TransactGet(read) =
            engine.execute(Request::TransactGetItems(TransactGetRequest {
                items: vec![
                    TransactGetItem {
                        table_name: "Users".to_string(),
                        key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                        projection: Some(vec!["name".to_string()]),
                    },
                    TransactGetItem {
                        table_name: "Users".to_string(),
                        key: item([("pk", AttributeValue::S("user#missing".to_string()))]),
                        projection: None,
                    },
                ],
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }))
        else {
            panic!("expected TransactGetItems result");
        };
        assert_eq!(read.responses.len(), 2);
        let first = read.responses[0].as_ref().expect("first item exists");
        assert_eq!(first["name"], AttributeValue::S("Ada".to_string()));
        assert!(!first.contains_key("pk"));
        assert!(read.responses[1].is_none());

        let mut update_expression = ExpressionContext::default();
        update_expression
            .values
            .insert(":inc".to_string(), AttributeValue::N("2".to_string()));
        assert_eq!(
            engine.execute(Request::TransactWriteItems(TransactWriteRequest {
                items: vec![
                    TransactWriteItem::Update(UpdateItemRequest {
                        table_name: "Users".to_string(),
                        key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                        update_expression: "SET visits = visits + :inc".to_string(),
                        condition: None,
                        expression: update_expression,
                        return_values: ReturnValues::None,
                        return_consumed_capacity: ReturnConsumedCapacity::None,
                    }),
                    TransactWriteItem::Put {
                        table_name: "Users".to_string(),
                        item: item([
                            ("pk", AttributeValue::S("user#2".to_string())),
                            ("name", AttributeValue::S("Byron".to_string())),
                        ]),
                        condition: Some("attribute_not_exists(pk)".to_string()),
                        expression: ExpressionContext::default(),
                    },
                    TransactWriteItem::Delete {
                        table_name: "Users".to_string(),
                        key: item([("pk", AttributeValue::S("user#3".to_string()))]),
                        condition: Some("attribute_exists(pk)".to_string()),
                        expression: ExpressionContext::default(),
                    },
                ],
                client_request_token: None,
                return_consumed_capacity: ReturnConsumedCapacity::None,
            })),
            Response::TransactWrite
        );
        let Response::Item(Some(user1)) = engine.execute(Request::GetItem {
            table_name: "Users".to_string(),
            key: item([("pk", AttributeValue::S("user#1".to_string()))]),
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }) else {
            panic!("expected updated user#1");
        };
        assert_eq!(user1["visits"], AttributeValue::N("3".to_string()));
        assert!(matches!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#2".to_string()))]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(Some(_))
        ));
        assert_eq!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#3".to_string()))]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(None)
        );

        let Response::Error(error) =
            engine.execute(Request::TransactWriteItems(TransactWriteRequest {
                items: vec![
                    TransactWriteItem::Put {
                        table_name: "Users".to_string(),
                        item: item([("pk", AttributeValue::S("user#4".to_string()))]),
                        condition: None,
                        expression: ExpressionContext::default(),
                    },
                    TransactWriteItem::ConditionCheck {
                        table_name: "Users".to_string(),
                        key: item([("pk", AttributeValue::S("user#1".to_string()))]),
                        condition: "attribute_not_exists(pk)".to_string(),
                        expression: ExpressionContext::default(),
                    },
                ],
                client_request_token: Some("token-1".to_string()),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }))
        else {
            panic!("expected transaction cancellation");
        };
        assert_eq!(error.kind, ErrorKind::TransactionCanceledException);
        let reasons = error.cancellation_reasons.expect("cancellation reasons");
        assert_eq!(reasons.len(), 2);
        assert_eq!(reasons[0].code, "None");
        assert_eq!(reasons[1].code, "ConditionalCheckFailed");
        assert_eq!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("user#4".to_string()))]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(None)
        );
    }

    #[test]
    fn streams_record_put_update_delete_side_effects() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("user#1".to_string())),
                ("name", AttributeValue::S("Ada".to_string())),
            ]),
        ));
        let mut expression = ExpressionContext::default();
        expression
            .values
            .insert(":visits".to_string(), AttributeValue::N("1".to_string()));
        engine.execute(Request::UpdateItem(UpdateItemRequest {
            table_name: "Users".to_string(),
            key: item([("pk", AttributeValue::S("user#1".to_string()))]),
            update_expression: "SET visits = :visits".to_string(),
            condition: None,
            expression,
            return_values: ReturnValues::None,
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }));
        engine.execute(delete_request(
            "Users",
            item([("pk", AttributeValue::S("user#1".to_string()))]),
        ));

        let Response::StreamList(streams) = engine.execute(Request::ListStreams {
            table_name: Some("Users".to_string()),
        }) else {
            panic!("expected stream list");
        };
        assert_eq!(streams.len(), 1);
        let stream_arn = streams[0].stream_arn.clone();

        let Response::StreamDescription(description) = engine.execute(Request::DescribeStream {
            stream_arn: stream_arn.clone(),
        }) else {
            panic!("expected stream description");
        };
        assert_eq!(description.table_name, "Users");
        assert_eq!(description.shards[0].shard_id, "shard-000000000000");

        let Response::ShardIterator(iterator) =
            engine.execute(Request::GetShardIterator(GetShardIteratorRequest {
                stream_arn,
                shard_id: "shard-000000000000".to_string(),
                shard_iterator_type: ShardIteratorType::TrimHorizon,
                sequence_number: None,
            }))
        else {
            panic!("expected shard iterator");
        };

        let Response::StreamRecords(result) = engine.execute(Request::GetRecords {
            shard_iterator: iterator,
            limit: Some(10),
        }) else {
            panic!("expected stream records");
        };
        assert_eq!(result.records.len(), 3);
        assert_eq!(result.records[0].event_name, StreamEventName::Insert);
        assert_eq!(
            result.records[0].new_image.as_ref().unwrap()["name"],
            AttributeValue::S("Ada".to_string())
        );
        assert_eq!(result.records[1].event_name, StreamEventName::Modify);
        assert_eq!(
            result.records[1].old_image.as_ref().unwrap()["name"],
            AttributeValue::S("Ada".to_string())
        );
        assert_eq!(
            result.records[1].new_image.as_ref().unwrap()["visits"],
            AttributeValue::N("1".to_string())
        );
        assert_eq!(result.records[2].event_name, StreamEventName::Remove);
        assert!(result.records[2].new_image.is_none());
    }

    #[test]
    fn ttl_status_and_deterministic_sweep_delete_expired_items() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));
        assert!(matches!(
            engine.execute(Request::DescribeTimeToLive {
                table_name: "Users".to_string()
            }),
            Response::TimeToLiveDescription(description)
                if description.status == TimeToLiveStatus::Disabled
        ));

        assert!(matches!(
            engine.execute(Request::UpdateTimeToLive(UpdateTimeToLiveRequest {
                table_name: "Users".to_string(),
                attribute_name: "expires_at".to_string(),
                enabled: true,
            })),
            Response::TimeToLiveDescription(description)
                if description.status == TimeToLiveStatus::Enabled
                    && description.attribute_name == Some("expires_at".to_string())
        ));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("expired".to_string())),
                ("expires_at", AttributeValue::N("10".to_string())),
            ]),
        ));
        engine.execute(put_request(
            "Users",
            item([
                ("pk", AttributeValue::S("fresh".to_string())),
                ("expires_at", AttributeValue::N("100".to_string())),
            ]),
        ));

        assert_eq!(engine.sweep_ttl(50).unwrap(), 1);
        assert_eq!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("expired".to_string()))]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(None)
        );
        assert!(matches!(
            engine.execute(Request::GetItem {
                table_name: "Users".to_string(),
                key: item([("pk", AttributeValue::S("fresh".to_string()))]),
                return_consumed_capacity: ReturnConsumedCapacity::None,
            }),
            Response::Item(Some(_))
        ));
    }

    #[test]
    fn seed_and_reset_database_support_fixture_workflows() {
        let mut engine = test_engine();
        engine.execute(Request::CreateTable(user_table_without_sort()));

        assert!(matches!(
            engine.execute(Request::SeedTable {
                table_name: "Users".to_string(),
                items: vec![
                    item([("pk", AttributeValue::S("user#1".to_string()))]),
                    item([("pk", AttributeValue::S("user#2".to_string()))]),
                ],
            }),
            Response::Utility(result) if result.affected_count == Some(2)
        ));
        assert!(matches!(
            engine.execute(Request::Scan {
                table_name: "Users".to_string(),
                options: ReadOptions::default(),
            }),
            Response::Read(result) if result.count == 2
        ));

        assert!(matches!(
            engine.execute(Request::ResetDatabase),
            Response::Utility(result) if result.status == "OK"
        ));
        assert_eq!(
            engine.execute(Request::ListTables),
            Response::TableNames(vec![])
        );
        assert_eq!(
            engine.execute(Request::ListStreams { table_name: None }),
            Response::StreamList(vec![])
        );
    }

    #[test]
    fn observed_engine_execution_records_safe_operation_events() {
        let observability = ObservabilityHandle::new(ObservabilityConfig {
            event_buffer: 32,
            ..ObservabilityConfig::default()
        })
        .unwrap();
        let mut engine = test_engine();
        assert!(matches!(
            engine.execute_write_observed(
                Request::CreateTable(user_table_without_sort()),
                &observability,
                "req_test"
            ),
            Response::TableDescription(_)
        ));
        assert!(matches!(
            engine.execute_write_observed(
                put_request(
                    "Users",
                    item([
                        ("pk", AttributeValue::S("user#private".to_string())),
                        ("name", AttributeValue::S("AdaSecretValue".to_string())),
                    ]),
                ),
                &observability,
                "req_test"
            ),
            Response::Empty
        ));

        let events = serde_json::to_string(&observability.events_snapshot(32)).unwrap();
        assert!(events.contains("engine_operation_started"));
        assert!(events.contains("engine_operation_finished"));
        assert!(events.contains("CreateTable"));
        assert!(events.contains("PutItem"));
        assert!(events.contains("Users"));
        assert!(!events.contains("user#private"));
        assert!(!events.contains("AdaSecretValue"));
    }

    fn test_engine() -> Engine<MemoryStorage> {
        Engine::new(MemoryStorage::new())
    }

    fn user_table_without_sort() -> TableDefinition {
        TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: None,
                sort_key_type: None,
            },
        )
    }

    fn user_table_with_sort() -> TableDefinition {
        TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::S),
            },
        )
    }

    fn user_table_with_numeric_sort() -> TableDefinition {
        TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::N),
            },
        )
    }

    fn binary_table_with_sort() -> TableDefinition {
        TableDefinition::active(
            "Users",
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::B,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::B),
            },
        )
    }

    fn user_table_with_secondary_indexes() -> TableDefinition {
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
        table
    }

    fn item(values: impl IntoIterator<Item = (&'static str, AttributeValue)>) -> AttributeMap {
        values
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect::<BTreeMap<_, _>>()
    }

    fn put_request(table_name: &str, item: AttributeMap) -> Request {
        Request::PutItem {
            table_name: table_name.to_string(),
            item,
            condition: None,
            expression: ExpressionContext::default(),
            return_values: ReturnValues::None,
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }
    }

    fn delete_request(table_name: &str, key: AttributeMap) -> Request {
        Request::DeleteItem {
            table_name: table_name.to_string(),
            key,
            condition: None,
            expression: ExpressionContext::default(),
            return_values: ReturnValues::None,
            return_consumed_capacity: ReturnConsumedCapacity::None,
        }
    }

    fn query_index_partition(
        engine: &mut Engine<MemoryStorage>,
        index_name: &str,
        partition_key: &str,
        partition_value: AttributeValue,
    ) -> rustdb_protocol::ReadResult {
        let Response::Read(page) = engine.execute(Request::Query(QueryRequest {
            table_name: "Users".to_string(),
            key_condition: KeyCondition {
                partition_key: partition_key.to_string(),
                partition_value,
                sort_key: None,
                sort_condition: None,
            },
            scan_index_forward: true,
            options: ReadOptions {
                index_name: Some(index_name.to_string()),
                ..ReadOptions::default()
            },
        })) else {
            panic!("expected index query page");
        };
        page
    }

    fn read_items(items: Vec<AttributeMap>) -> Response {
        Response::Read(rustdb_protocol::ReadResult {
            count: items.len(),
            scanned_count: items.len(),
            items,
            last_evaluated_key: None,
            select: Select::AllAttributes,
            consumed_capacity: None,
        })
    }
}
