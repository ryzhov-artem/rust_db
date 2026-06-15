use std::collections::{BTreeMap, BTreeSet};

use rustdb_protocol::{
    AttributeMap, BatchGetRequest, BatchGetResult, BatchWriteItem, BatchWriteRequest,
    BatchWriteResult, CancellationReason, ConsumedCapacity, ErrorKind, ExpressionContext, Key,
    ProtocolError, Response, TransactGetRequest, TransactGetResult, TransactWriteItem,
    TransactWriteRequest, UpdateItemRequest,
};
use rustdb_storage::{Storage, sum_consumed_capacity};

use crate::expressions::{apply_update, evaluate_condition, project_item};
use crate::validation::{validate_key_map, validate_put_item};

const MAX_BATCH_GET_ITEMS: usize = 100;
const MAX_BATCH_WRITE_ITEMS: usize = 25;
const MAX_TRANSACTION_ITEMS: usize = 100;

enum PreparedWrite {
    Put {
        table_name: String,
        key: Key,
        item: AttributeMap,
    },
    Delete {
        table_name: String,
        key: Key,
    },
    Check,
}

pub(crate) fn execute_batch_get<S>(storage: &S, request: BatchGetRequest) -> Response
where
    S: Storage,
{
    let return_consumed_capacity = request.return_consumed_capacity;
    let total = request
        .request_items
        .values()
        .map(|table| table.keys.len())
        .sum::<usize>();
    if total > MAX_BATCH_GET_ITEMS {
        return Response::Error(validation_error(format!(
            "BatchGetItem cannot request more than {MAX_BATCH_GET_ITEMS} items"
        )));
    }

    let mut responses = BTreeMap::new();
    let mut consumed_capacity = Vec::new();
    for (table_name, table_request) in request.request_items {
        let definition = match storage.table_metadata(&table_name) {
            Ok(result) => result.output,
            Err(error) => return Response::Error(error),
        };
        let mut items = Vec::new();
        for key in table_request.keys {
            let key = match validate_key_map(&definition, &key) {
                Ok(value) => value,
                Err(error) => return Response::Error(error),
            };
            let item = match storage.get_item(&table_name, &key) {
                Ok(result) => {
                    if let Some(capacity) = result.consumed_capacity {
                        consumed_capacity.push(capacity);
                    }
                    result.output
                }
                Err(error) => return Response::Error(error),
            };
            if let Some(item) = item {
                items.push(project_optional(item, table_request.projection.as_deref()));
            }
        }
        responses.insert(table_name, items);
    }

    Response::BatchGet(BatchGetResult {
        responses,
        unprocessed_keys: BTreeMap::new(),
        consumed_capacity: returned_capacity(return_consumed_capacity, consumed_capacity),
    })
}

pub(crate) fn execute_batch_write<S>(storage: &mut S, request: BatchWriteRequest) -> Response
where
    S: Storage,
{
    let return_consumed_capacity = request.return_consumed_capacity;
    let total = request.request_items.values().map(Vec::len).sum::<usize>();
    if total > MAX_BATCH_WRITE_ITEMS {
        return Response::Error(validation_error(format!(
            "BatchWriteItem cannot contain more than {MAX_BATCH_WRITE_ITEMS} write requests"
        )));
    }

    let mut writes = Vec::new();
    for (table_name, actions) in request.request_items {
        let definition = match storage.table_metadata(&table_name) {
            Ok(result) => result.output,
            Err(error) => return Response::Error(error),
        };
        for action in actions {
            match action {
                BatchWriteItem::Put { item } => {
                    let (key, item) = match validate_put_item(&definition, item) {
                        Ok(value) => value,
                        Err(error) => return Response::Error(error),
                    };
                    writes.push(PreparedWrite::Put {
                        table_name: table_name.clone(),
                        key,
                        item,
                    });
                }
                BatchWriteItem::Delete { key } => {
                    let key = match validate_key_map(&definition, &key) {
                        Ok(value) => value,
                        Err(error) => return Response::Error(error),
                    };
                    writes.push(PreparedWrite::Delete {
                        table_name: table_name.clone(),
                        key,
                    });
                }
            }
        }
    }

    let consumed_capacity = match apply_writes(storage, writes) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };

    Response::BatchWrite(BatchWriteResult {
        unprocessed_items: BTreeMap::new(),
        consumed_capacity: returned_capacity(return_consumed_capacity, consumed_capacity),
    })
}

pub(crate) fn execute_transact_get<S>(storage: &S, request: TransactGetRequest) -> Response
where
    S: Storage,
{
    let return_consumed_capacity = request.return_consumed_capacity;
    if request.items.len() > MAX_TRANSACTION_ITEMS {
        return Response::Error(validation_error(format!(
            "TransactGetItems cannot contain more than {MAX_TRANSACTION_ITEMS} items"
        )));
    }

    let mut responses = Vec::new();
    let mut consumed_capacity = Vec::new();
    for request_item in request.items {
        let projection = request_item.projection.as_deref();
        let definition = match storage.table_metadata(&request_item.table_name) {
            Ok(result) => result.output,
            Err(error) => return Response::Error(error),
        };
        let key = match validate_key_map(&definition, &request_item.key) {
            Ok(value) => value,
            Err(error) => return Response::Error(error),
        };
        let output = match storage.get_item(&request_item.table_name, &key) {
            Ok(result) => {
                if let Some(capacity) = result.consumed_capacity {
                    consumed_capacity.push(capacity);
                }
                result.output
            }
            Err(error) => return Response::Error(error),
        };
        responses.push(output.map(|item| project_optional(item, projection)));
    }

    Response::TransactGet(TransactGetResult {
        responses,
        consumed_capacity: returned_capacity(return_consumed_capacity, consumed_capacity),
    })
}

pub(crate) fn execute_transact_write<S>(storage: &mut S, request: TransactWriteRequest) -> Response
where
    S: Storage,
{
    let return_consumed_capacity = request.return_consumed_capacity;
    if request.items.len() > MAX_TRANSACTION_ITEMS {
        return Response::Error(validation_error(format!(
            "TransactWriteItems cannot contain more than {MAX_TRANSACTION_ITEMS} actions"
        )));
    }

    let mut writes = Vec::new();
    let mut touched = BTreeSet::new();
    let mut reasons = Vec::new();
    let mut failed = false;

    for action in request.items {
        match prepare_transact_write(storage, action, &mut touched) {
            Ok(write) => {
                reasons.push(CancellationReason::none());
                writes.push(write);
            }
            Err(error) => {
                failed = true;
                reasons.push(cancellation_reason(error));
                writes.push(PreparedWrite::Check);
            }
        }
    }

    if failed {
        return Response::Error(ProtocolError::transaction_canceled(reasons));
    }

    let consumed_capacity = match apply_writes(storage, writes) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };

    if return_consumed_capacity.should_return() {
        Response::TransactWriteWithCapacity {
            consumed_capacity: sum_consumed_capacity(consumed_capacity),
        }
    } else {
        Response::TransactWrite
    }
}

fn prepare_transact_write<S>(
    storage: &S,
    action: TransactWriteItem,
    touched: &mut BTreeSet<(String, Key)>,
) -> Result<PreparedWrite, ProtocolError>
where
    S: Storage,
{
    match action {
        TransactWriteItem::Put {
            table_name,
            item,
            condition,
            expression,
        } => {
            let definition = storage.table_metadata(&table_name)?.output;
            let (key, item) = validate_put_item(&definition, item)?;
            ensure_unique_touch(touched, &table_name, &key)?;
            let old = storage.get_item(&table_name, &key)?.output;
            ensure_condition(condition.as_deref(), old.as_ref(), &expression)?;
            Ok(PreparedWrite::Put {
                table_name,
                key,
                item,
            })
        }
        TransactWriteItem::Update(request) => {
            let (table_name, key, item) = prepare_update(storage, request)?;
            ensure_unique_touch(touched, &table_name, &key)?;
            Ok(PreparedWrite::Put {
                table_name,
                key,
                item,
            })
        }
        TransactWriteItem::Delete {
            table_name,
            key,
            condition,
            expression,
        } => {
            let definition = storage.table_metadata(&table_name)?.output;
            let key = validate_key_map(&definition, &key)?;
            ensure_unique_touch(touched, &table_name, &key)?;
            let old = storage.get_item(&table_name, &key)?.output;
            ensure_condition(condition.as_deref(), old.as_ref(), &expression)?;
            Ok(PreparedWrite::Delete { table_name, key })
        }
        TransactWriteItem::ConditionCheck {
            table_name,
            key,
            condition,
            expression,
        } => {
            let definition = storage.table_metadata(&table_name)?.output;
            let key = validate_key_map(&definition, &key)?;
            ensure_unique_touch(touched, &table_name, &key)?;
            let old = storage.get_item(&table_name, &key)?.output;
            ensure_condition(Some(&condition), old.as_ref(), &expression)?;
            Ok(PreparedWrite::Check)
        }
    }
}

fn prepare_update<S>(
    storage: &S,
    request: UpdateItemRequest,
) -> Result<(String, Key, AttributeMap), ProtocolError>
where
    S: Storage,
{
    let definition = storage.table_metadata(&request.table_name)?.output;
    let key = validate_key_map(&definition, &request.key)?;
    let old = storage.get_item(&request.table_name, &key)?.output;
    ensure_condition(
        request.condition.as_deref(),
        old.as_ref(),
        &request.expression,
    )?;

    let base_item = old.unwrap_or_else(|| request.key.clone());
    let outcome = apply_update(
        &request.update_expression,
        Some(&base_item),
        &request.expression,
    )?;
    let (updated_key, updated_item) = validate_put_item(&definition, outcome.item)?;
    if updated_key != key {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            "UpdateExpression cannot modify key attributes",
        ));
    }
    Ok((request.table_name, key, updated_item))
}

fn apply_writes<S>(
    storage: &mut S,
    writes: Vec<PreparedWrite>,
) -> Result<Vec<ConsumedCapacity>, ProtocolError>
where
    S: Storage,
{
    let mut consumed_capacity = Vec::new();
    for write in writes {
        match write {
            PreparedWrite::Put {
                table_name,
                key,
                item,
            } => {
                if let Some(capacity) = storage.put_item(&table_name, key, item)?.consumed_capacity
                {
                    consumed_capacity.push(capacity);
                }
            }
            PreparedWrite::Delete { table_name, key } => {
                if let Some(capacity) = storage.delete_item(&table_name, &key)?.consumed_capacity {
                    consumed_capacity.push(capacity);
                }
            }
            PreparedWrite::Check => {}
        }
    }
    Ok(consumed_capacity)
}

fn returned_capacity(
    return_consumed_capacity: rustdb_protocol::ReturnConsumedCapacity,
    consumed_capacity: Vec<ConsumedCapacity>,
) -> Vec<ConsumedCapacity> {
    if return_consumed_capacity.should_return() {
        sum_consumed_capacity(consumed_capacity)
    } else {
        Vec::new()
    }
}

fn project_optional(item: AttributeMap, projection: Option<&[String]>) -> AttributeMap {
    match projection {
        Some(projection) => project_item(&item, projection),
        None => item,
    }
}

fn ensure_condition(
    condition: Option<&str>,
    item: Option<&AttributeMap>,
    context: &ExpressionContext,
) -> Result<(), ProtocolError> {
    let Some(condition) = condition else {
        return Ok(());
    };
    if evaluate_condition(condition, item, context)? {
        Ok(())
    } else {
        Err(ProtocolError::new(
            ErrorKind::ConditionalCheckFailedException,
            "The conditional request failed",
        ))
    }
}

fn ensure_unique_touch(
    touched: &mut BTreeSet<(String, Key)>,
    table_name: &str,
    key: &Key,
) -> Result<(), ProtocolError> {
    if touched.insert((table_name.to_string(), key.clone())) {
        Ok(())
    } else {
        Err(validation_error(
            "Transaction request cannot include multiple operations on one item",
        ))
    }
}

fn cancellation_reason(error: ProtocolError) -> CancellationReason {
    match error.kind {
        ErrorKind::ConditionalCheckFailedException => {
            CancellationReason::conditional_check_failed(error.message)
        }
        _ => CancellationReason::validation_error(error.message),
    }
}

fn validation_error(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(ErrorKind::ValidationException, message.into())
}
