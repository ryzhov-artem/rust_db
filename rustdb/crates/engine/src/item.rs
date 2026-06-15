use rustdb_protocol::{
    AttributeMap, ConsumedCapacity, ErrorKind, ExpressionContext, ProtocolError, Response,
    ReturnConsumedCapacity, ReturnValues, UpdateItemRequest,
};
use rustdb_storage::Storage;

use crate::expressions::{apply_update, evaluate_condition, filter_updated};
use crate::validation::{validate_key_map, validate_put_item};

pub(crate) fn execute_put_item<S>(
    storage: &mut S,
    table_name: String,
    item: AttributeMap,
    condition: Option<String>,
    expression: ExpressionContext,
    return_values: ReturnValues,
    return_consumed_capacity: ReturnConsumedCapacity,
) -> Response
where
    S: Storage,
{
    if let Err(error) = validate_put_delete_return_values(&return_values) {
        return Response::Error(error);
    }
    let definition = match storage.table_metadata(&table_name) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    let (key, item) = match validate_put_item(&definition, item) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };

    let old = match storage.get_item(&table_name, &key) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    if let Err(error) = ensure_condition(condition.as_deref(), old.as_ref(), &expression) {
        return Response::Error(error);
    }

    storage
        .put_item(&table_name, key, item)
        .map(|result| match return_values {
            ReturnValues::None => {
                empty_response(return_consumed_capacity, result.consumed_capacity)
            }
            ReturnValues::AllOld => {
                attributes_response(old, return_consumed_capacity, result.consumed_capacity)
            }
            ReturnValues::AllNew | ReturnValues::UpdatedOld | ReturnValues::UpdatedNew => {
                unreachable!("validated return values")
            }
        })
        .unwrap_or_else(Response::Error)
}

pub(crate) fn execute_get_item<S>(
    storage: &S,
    table_name: String,
    key: AttributeMap,
    return_consumed_capacity: ReturnConsumedCapacity,
) -> Response
where
    S: Storage,
{
    let definition = match storage.table_metadata(&table_name) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    let key = match validate_key_map(&definition, &key) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };

    storage
        .get_item(&table_name, &key)
        .map(|result| {
            item_response(
                result.output,
                return_consumed_capacity,
                result.consumed_capacity,
            )
        })
        .unwrap_or_else(Response::Error)
}

pub(crate) fn execute_delete_item<S>(
    storage: &mut S,
    table_name: String,
    key: AttributeMap,
    condition: Option<String>,
    expression: ExpressionContext,
    return_values: ReturnValues,
    return_consumed_capacity: ReturnConsumedCapacity,
) -> Response
where
    S: Storage,
{
    if let Err(error) = validate_put_delete_return_values(&return_values) {
        return Response::Error(error);
    }
    let definition = match storage.table_metadata(&table_name) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    let key = match validate_key_map(&definition, &key) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };

    let old = match storage.get_item(&table_name, &key) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    if let Err(error) = ensure_condition(condition.as_deref(), old.as_ref(), &expression) {
        return Response::Error(error);
    }

    storage
        .delete_item(&table_name, &key)
        .map(|result| match return_values {
            ReturnValues::None => {
                empty_response(return_consumed_capacity, result.consumed_capacity)
            }
            ReturnValues::AllOld => attributes_response(
                result.output,
                return_consumed_capacity,
                result.consumed_capacity,
            ),
            ReturnValues::AllNew | ReturnValues::UpdatedOld | ReturnValues::UpdatedNew => {
                unreachable!("validated return values")
            }
        })
        .unwrap_or_else(Response::Error)
}

pub(crate) fn execute_update_item<S>(storage: &mut S, request: UpdateItemRequest) -> Response
where
    S: Storage,
{
    let definition = match storage.table_metadata(&request.table_name) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    let key = match validate_key_map(&definition, &request.key) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };

    let old = match storage.get_item(&request.table_name, &key) {
        Ok(result) => result.output,
        Err(error) => return Response::Error(error),
    };
    if let Err(error) = ensure_condition(
        request.condition.as_deref(),
        old.as_ref(),
        &request.expression,
    ) {
        return Response::Error(error);
    }

    let base_item = old.clone().unwrap_or_else(|| request.key.clone());
    let outcome = match apply_update(
        &request.update_expression,
        Some(&base_item),
        &request.expression,
    ) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };
    let (updated_key, updated_item) = match validate_put_item(&definition, outcome.item) {
        Ok(value) => value,
        Err(error) => return Response::Error(error),
    };
    if updated_key != key {
        return Response::Error(ProtocolError::new(
            ErrorKind::ValidationException,
            "UpdateExpression cannot modify key attributes",
        ));
    }

    let response = match request.return_values {
        ReturnValues::None => Response::Empty,
        ReturnValues::AllOld => Response::Attributes(old.clone()),
        ReturnValues::AllNew => Response::Attributes(Some(updated_item.clone())),
        ReturnValues::UpdatedOld => {
            let old_item = old.unwrap_or_default();
            Response::Attributes(Some(filter_updated(&old_item, &outcome.updated_paths)))
        }
        ReturnValues::UpdatedNew => {
            Response::Attributes(Some(filter_updated(&updated_item, &outcome.updated_paths)))
        }
    };

    let return_consumed_capacity = request.return_consumed_capacity;
    storage
        .put_item(&request.table_name, key, updated_item)
        .map(|result| match response {
            Response::Empty => empty_response(return_consumed_capacity, result.consumed_capacity),
            Response::Attributes(attributes) => attributes_response(
                attributes,
                return_consumed_capacity,
                result.consumed_capacity,
            ),
            other => other,
        })
        .unwrap_or_else(Response::Error)
}

fn item_response(
    item: Option<AttributeMap>,
    return_consumed_capacity: ReturnConsumedCapacity,
    consumed_capacity: Option<ConsumedCapacity>,
) -> Response {
    if return_consumed_capacity.should_return() {
        Response::ItemWithCapacity {
            item,
            consumed_capacity,
        }
    } else {
        Response::Item(item)
    }
}

fn attributes_response(
    attributes: Option<AttributeMap>,
    return_consumed_capacity: ReturnConsumedCapacity,
    consumed_capacity: Option<ConsumedCapacity>,
) -> Response {
    if return_consumed_capacity.should_return() {
        Response::AttributesWithCapacity {
            attributes,
            consumed_capacity,
        }
    } else {
        Response::Attributes(attributes)
    }
}

fn empty_response(
    return_consumed_capacity: ReturnConsumedCapacity,
    consumed_capacity: Option<ConsumedCapacity>,
) -> Response {
    if return_consumed_capacity.should_return() {
        Response::EmptyWithCapacity { consumed_capacity }
    } else {
        Response::Empty
    }
}

fn validate_put_delete_return_values(return_values: &ReturnValues) -> Result<(), ProtocolError> {
    match return_values {
        ReturnValues::None | ReturnValues::AllOld => Ok(()),
        ReturnValues::AllNew | ReturnValues::UpdatedOld | ReturnValues::UpdatedNew => {
            Err(ProtocolError::new(
                ErrorKind::ValidationException,
                "ReturnValues for PutItem and DeleteItem must be NONE or ALL_OLD",
            ))
        }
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
