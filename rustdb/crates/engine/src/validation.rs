use std::collections::{BTreeMap, BTreeSet};

use rustdb_protocol::{
    AttributeMap, AttributeValue, DynamoNumber, ErrorKind, Key, KeySchema, KeyType, ProtocolError,
    QueryRequest, ReadOptions, ReturnConsumedCapacity, Select, SortCondition, TableDefinition,
};
use rustdb_storage::SortKeyCondition;

const MAX_ITEM_SIZE_BYTES: usize = 400 * 1024;
const MAX_PARTITION_KEY_BYTES: usize = 2048;
const MAX_SORT_KEY_BYTES: usize = 1024;

#[derive(Clone, Copy)]
enum KeyRole {
    Partition,
    Sort,
}

impl KeyRole {
    fn max_len(self) -> usize {
        match self {
            Self::Partition => MAX_PARTITION_KEY_BYTES,
            Self::Sort => MAX_SORT_KEY_BYTES,
        }
    }
}

pub(crate) struct ValidatedQuery {
    pub partition: AttributeValue,
    pub sort_condition: Option<SortKeyCondition>,
    pub scan_index_forward: bool,
    pub read: ValidatedReadOptions,
}

pub(crate) struct ValidatedReadOptions {
    pub index_name: Option<String>,
    pub limit: Option<usize>,
    pub exclusive_start_key: Option<Key>,
    pub select: Select,
    pub projection: Option<Vec<String>>,
    pub return_consumed_capacity: ReturnConsumedCapacity,
}

pub(crate) fn validate_table_definition(definition: &TableDefinition) -> Result<(), ProtocolError> {
    if definition.name.trim().is_empty() {
        return validation_error("TableName must not be empty");
    }
    validate_attribute_name("partition key", &definition.key_schema.partition_key)?;
    if let Some(sort_key) = &definition.key_schema.sort_key {
        validate_attribute_name("sort key", sort_key)?;
        if sort_key == &definition.key_schema.partition_key {
            return validation_error("HASH and RANGE key attributes must be different");
        }
        if definition.key_schema.sort_key_type.is_none() {
            return validation_error("RANGE key requires an AttributeDefinition");
        }
    } else if definition.key_schema.sort_key_type.is_some() {
        return validation_error("Sort key type cannot exist without a RANGE key");
    }
    let mut index_names = BTreeSet::new();
    for index in definition.secondary_indexes() {
        if index.name.trim().is_empty() {
            return validation_error("IndexName must not be empty");
        }
        if !index_names.insert(index.name.clone()) {
            return validation_error(format!("Duplicate secondary index name: {}", index.name));
        }
        validate_attribute_name("index partition key", &index.key_schema.partition_key)?;
        if let Some(sort_key) = &index.key_schema.sort_key {
            validate_attribute_name("index sort key", sort_key)?;
            if sort_key == &index.key_schema.partition_key {
                return validation_error("Index HASH and RANGE key attributes must be different");
            }
            if index.key_schema.sort_key_type.is_none() {
                return validation_error("Index RANGE key requires an AttributeDefinition");
            }
        } else if index.key_schema.sort_key_type.is_some() {
            return validation_error("Index sort key type cannot exist without a RANGE key");
        }
        if matches!(index.kind, rustdb_protocol::IndexKind::Local)
            && index.key_schema.partition_key != definition.key_schema.partition_key
        {
            return validation_error("LocalSecondaryIndex HASH key must match the table HASH key");
        }
    }
    Ok(())
}

pub(crate) fn validate_put_item(
    definition: &TableDefinition,
    item: AttributeMap,
) -> Result<(Key, AttributeMap), ProtocolError> {
    let item = normalize_item(item)?;
    if estimated_item_size(&item) > MAX_ITEM_SIZE_BYTES {
        return validation_error("Item size exceeds the 400 KB DynamoDB limit");
    }
    validate_secondary_index_item_keys(definition, &item)?;
    let key = extract_key_from_attrs(&definition.key_schema, &item, false)?;
    Ok((key, item))
}

pub(crate) fn validate_key_map(
    definition: &TableDefinition,
    key: &AttributeMap,
) -> Result<Key, ProtocolError> {
    extract_key_from_attrs(&definition.key_schema, key, true)
}

pub(crate) fn validate_query(
    definition: &TableDefinition,
    query: QueryRequest,
) -> Result<ValidatedQuery, ProtocolError> {
    let read = validate_read_options(definition, query.options)?;
    let key_schema = key_schema_for_read(definition, read.index_name.as_deref())?;
    if query.key_condition.partition_key != key_schema.partition_key {
        return validation_error(format!(
            "Query condition missed key schema element: {}",
            key_schema.partition_key
        ));
    }
    validate_key_value(
        &key_schema.partition_key,
        &query.key_condition.partition_value,
        &key_schema.partition_key_type,
        KeyRole::Partition,
    )?;

    let sort_condition = match (
        &key_schema.sort_key,
        &key_schema.sort_key_type,
        query.key_condition.sort_key,
        query.key_condition.sort_condition,
    ) {
        (_, _, None, None) => None,
        (Some(expected_name), Some(expected_type), Some(actual_name), Some(condition)) => {
            if actual_name != *expected_name {
                return validation_error(format!(
                    "Query condition missed key schema element: {expected_name}"
                ));
            }
            Some(validate_sort_condition(
                expected_name,
                expected_type,
                condition,
            )?)
        }
        (None, _, Some(_), Some(_)) => {
            return validation_error("Query specifies a sort key condition for a HASH-only table");
        }
        _ => return validation_error("Invalid query sort key condition"),
    };

    Ok(ValidatedQuery {
        partition: query.key_condition.partition_value,
        sort_condition,
        scan_index_forward: query.scan_index_forward,
        read,
    })
}

pub(crate) fn validate_read_options(
    definition: &TableDefinition,
    options: ReadOptions,
) -> Result<ValidatedReadOptions, ProtocolError> {
    if options.limit == Some(0) {
        return validation_error("Limit must be greater than 0");
    }

    if let Some(index_name) = &options.index_name {
        key_schema_for_read(definition, Some(index_name))?;
    }

    let exclusive_start_key = options
        .exclusive_start_key
        .as_ref()
        .map(|key| validate_key_map(definition, key))
        .transpose()?;

    if matches!(options.select, Select::SpecificAttributes) && options.projection.is_none() {
        return validation_error("SPECIFIC_ATTRIBUTES requires ProjectionExpression");
    }

    if let Some(projection) = &options.projection {
        for name in projection {
            if name.trim().is_empty() {
                return validation_error("ProjectionExpression contains an empty attribute path");
            }
        }
    }

    let _consistent_read_accepted = options.consistent_read;

    Ok(ValidatedReadOptions {
        index_name: options.index_name,
        limit: options.limit,
        exclusive_start_key,
        select: options.select,
        projection: options.projection,
        return_consumed_capacity: options.return_consumed_capacity,
    })
}

fn key_schema_for_read<'a>(
    definition: &'a TableDefinition,
    index_name: Option<&str>,
) -> Result<&'a KeySchema, ProtocolError> {
    let Some(index_name) = index_name else {
        return Ok(&definition.key_schema);
    };
    definition
        .secondary_index(index_name)
        .map(|index| &index.key_schema)
        .ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Unknown secondary index: {index_name}"),
            )
        })
}

fn validate_secondary_index_item_keys(
    definition: &TableDefinition,
    item: &AttributeMap,
) -> Result<(), ProtocolError> {
    for index in definition.secondary_indexes() {
        validate_optional_index_key(
            &index.key_schema.partition_key,
            &index.key_schema.partition_key_type,
            item,
            KeyRole::Partition,
        )?;
        if let (Some(sort_key), Some(sort_type)) =
            (&index.key_schema.sort_key, &index.key_schema.sort_key_type)
        {
            validate_optional_index_key(sort_key, sort_type, item, KeyRole::Sort)?;
        }
    }
    Ok(())
}

fn validate_optional_index_key(
    name: &str,
    key_type: &KeyType,
    item: &AttributeMap,
    role: KeyRole,
) -> Result<(), ProtocolError> {
    if let Some(value) = item.get(name) {
        validate_key_value(name, value, key_type, role)?;
    }
    Ok(())
}

fn validate_sort_condition(
    name: &str,
    key_type: &KeyType,
    condition: SortCondition,
) -> Result<SortKeyCondition, ProtocolError> {
    match condition {
        SortCondition::Equal(value) => {
            validate_key_value(name, &value, key_type, KeyRole::Sort)?;
            Ok(SortKeyCondition::Equal(value))
        }
        SortCondition::BeginsWith(value) => {
            match (key_type, &value) {
                (KeyType::S, AttributeValue::S(_)) | (KeyType::B, AttributeValue::B(_)) => {}
                (KeyType::N, _) => {
                    return validation_error("begins_with is not supported for Number sort keys");
                }
                _ => {
                    return validation_error(format!(
                        "Sort key attribute {name} has the wrong AttributeValue type"
                    ));
                }
            }
            validate_key_value(name, &value, key_type, KeyRole::Sort)?;
            Ok(SortKeyCondition::BeginsWith(value))
        }
        SortCondition::Between { lower, upper } => {
            validate_key_value(name, &lower, key_type, KeyRole::Sort)?;
            validate_key_value(name, &upper, key_type, KeyRole::Sort)?;
            Ok(SortKeyCondition::Between { lower, upper })
        }
    }
}

fn extract_key_from_attrs(
    schema: &KeySchema,
    attrs: &AttributeMap,
    reject_extra: bool,
) -> Result<Key, ProtocolError> {
    if reject_extra {
        for name in attrs.keys() {
            let is_partition = name == &schema.partition_key;
            let is_sort = schema.sort_key.as_ref().is_some_and(|sort| sort == name);
            if !is_partition && !is_sort {
                return validation_error(format!(
                    "The provided key element does not match the schema: unexpected key attribute {name}"
                ));
            }
        }
    }

    let partition = attrs.get(&schema.partition_key).ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Missing partition key attribute: {}", schema.partition_key),
        )
    })?;
    validate_key_value(
        &schema.partition_key,
        partition,
        &schema.partition_key_type,
        KeyRole::Partition,
    )?;

    let sort = match (&schema.sort_key, &schema.sort_key_type) {
        (Some(sort_name), Some(sort_type)) => {
            let value = attrs.get(sort_name).ok_or_else(|| {
                ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Missing sort key attribute: {sort_name}"),
                )
            })?;
            validate_key_value(sort_name, value, sort_type, KeyRole::Sort)?;
            Some(value.clone())
        }
        _ => None,
    };

    Ok(Key::new(partition.clone(), sort))
}

fn validate_key_value(
    name: &str,
    value: &AttributeValue,
    expected: &KeyType,
    role: KeyRole,
) -> Result<(), ProtocolError> {
    match (expected, value) {
        (KeyType::S, AttributeValue::S(value)) => {
            if value.is_empty() {
                return validation_error(format!(
                    "Key attribute {name} must not be an empty string"
                ));
            }
            validate_key_len(name, value.len(), role)?;
        }
        (KeyType::N, AttributeValue::N(value)) => validate_number(value)?,
        (KeyType::B, AttributeValue::B(value)) => {
            if value.is_empty() {
                return validation_error(format!("Key attribute {name} must not be empty binary"));
            }
            validate_key_len(name, value.len(), role)?;
        }
        _ => {
            return validation_error(format!(
                "Key attribute {name} has the wrong AttributeValue type"
            ));
        }
    }
    Ok(())
}

fn normalize_item(item: AttributeMap) -> Result<AttributeMap, ProtocolError> {
    item.into_iter()
        .map(|(name, value)| Ok((name, normalize_attribute(value)?)))
        .collect()
}

fn normalize_attribute(value: AttributeValue) -> Result<AttributeValue, ProtocolError> {
    match value {
        AttributeValue::N(value) => {
            validate_number(&value)?;
            Ok(AttributeValue::N(value))
        }
        AttributeValue::M(value) => value
            .into_iter()
            .map(|(name, value)| Ok((name, normalize_attribute(value)?)))
            .collect::<Result<BTreeMap<_, _>, ProtocolError>>()
            .map(AttributeValue::M),
        AttributeValue::L(value) => value
            .into_iter()
            .map(normalize_attribute)
            .collect::<Result<Vec<_>, ProtocolError>>()
            .map(AttributeValue::L),
        AttributeValue::Ss(value) => normalize_set(value).map(AttributeValue::Ss),
        AttributeValue::Ns(value) => {
            for number in &value {
                validate_number(number)?;
            }
            normalize_set(value).map(AttributeValue::Ns)
        }
        AttributeValue::Bs(value) => normalize_set(value).map(AttributeValue::Bs),
        value => Ok(value),
    }
}

fn normalize_set<T>(value: Vec<T>) -> Result<Vec<T>, ProtocolError>
where
    T: Ord,
{
    if value.is_empty() {
        return validation_error("DynamoDB sets must not be empty");
    }
    let mut values = value.into_iter().collect::<BTreeSet<_>>();
    if values.is_empty() {
        return validation_error("DynamoDB sets must not be empty");
    }
    Ok(values.pop_first().into_iter().chain(values).collect())
}

fn validate_number(value: &str) -> Result<(), ProtocolError> {
    DynamoNumber::parse(value).map(|_| ())
}

fn validate_key_len(name: &str, len: usize, role: KeyRole) -> Result<(), ProtocolError> {
    let max_len = role.max_len();
    if len > max_len {
        return validation_error(format!(
            "Key attribute {name} exceeds maximum length of {max_len} bytes"
        ));
    }
    Ok(())
}

fn estimated_item_size(item: &AttributeMap) -> usize {
    item.iter()
        .map(|(name, value)| name.len() + estimated_attr_size(value))
        .sum()
}

fn estimated_attr_size(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::S(value) | AttributeValue::N(value) => value.len(),
        AttributeValue::B(value) => value.len(),
        AttributeValue::Bool(_) | AttributeValue::Null => 1,
        AttributeValue::M(value) => estimated_item_size(value),
        AttributeValue::L(value) => value.iter().map(estimated_attr_size).sum(),
        AttributeValue::Ss(value) | AttributeValue::Ns(value) => {
            value.iter().map(String::len).sum()
        }
        AttributeValue::Bs(value) => value.iter().map(Vec::len).sum(),
    }
}

fn validate_attribute_name(kind: &str, name: &str) -> Result<(), ProtocolError> {
    if name.trim().is_empty() {
        return validation_error(format!("{kind} attribute name must not be empty"));
    }
    Ok(())
}

fn validation_error<T>(message: impl Into<String>) -> Result<T, ProtocolError> {
    Err(ProtocolError::new(
        ErrorKind::ValidationException,
        message.into(),
    ))
}
