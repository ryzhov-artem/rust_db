use std::collections::BTreeMap;

use rustdb_protocol::{
    AttributeMap, AttributeValue, DynamoNumber, ErrorKind, IndexProjection, Key, KeySchema,
    ProtocolError, SecondaryIndexDefinition, StreamRecord, TableDefinition,
};
use rustdb_storage::{
    OperationResult, ReadPage, SortKeyCondition, Storage, StorageResult, StreamRecordDraft,
    TtlConfig, read_capacity, write_capacity,
};

#[derive(Debug, Default)]
pub struct MemoryStorage {
    tables: BTreeMap<String, MemoryTable>,
    ttl: BTreeMap<String, TtlConfig>,
    streams: Vec<StreamRecord>,
    next_stream_sequence_number: u64,
}

#[derive(Debug)]
struct MemoryTable {
    definition: TableDefinition,
    items: BTreeMap<CanonicalKey, StoredItem>,
    indexes: BTreeMap<String, MemoryIndex>,
}

#[derive(Debug, Clone)]
struct StoredItem {
    key: Key,
    item: AttributeMap,
}

#[derive(Debug)]
struct MemoryIndex {
    definition: SecondaryIndexDefinition,
    entries: BTreeMap<IndexEntryKey, CanonicalKey>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct IndexEntryKey {
    index_key: CanonicalKey,
    table_key: CanonicalKey,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Storage for MemoryStorage {
    fn create_table(&mut self, definition: TableDefinition) -> StorageResult<()> {
        if self.tables.contains_key(&definition.name) {
            return Err(ProtocolError::new(
                ErrorKind::ResourceInUseException,
                format!("Table already exists: {}", definition.name),
            ));
        }

        let indexes = definition
            .secondary_indexes()
            .cloned()
            .map(|definition| {
                (
                    definition.name.clone(),
                    MemoryIndex {
                        definition,
                        entries: BTreeMap::new(),
                    },
                )
            })
            .collect();

        self.tables.insert(
            definition.name.clone(),
            MemoryTable {
                definition,
                items: BTreeMap::new(),
                indexes,
            },
        );
        Ok(OperationResult::new(()))
    }

    fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
        self.tables
            .get(table_name)
            .map(|table| OperationResult::new(table.definition.clone()))
            .ok_or_else(|| table_not_found(table_name))
    }

    fn list_tables(&self) -> StorageResult<Vec<String>> {
        Ok(OperationResult::new(self.tables.keys().cloned().collect()))
    }

    fn delete_table(&mut self, table_name: &str) -> StorageResult<TableDefinition> {
        self.tables
            .remove(table_name)
            .map(|table| {
                self.ttl.remove(table_name);
                self.streams
                    .retain(|record| record.table_name != table_name);
                OperationResult::new(table.definition)
            })
            .ok_or_else(|| table_not_found(table_name))
    }

    fn put_item(&mut self, table_name: &str, key: Key, item: AttributeMap) -> StorageResult<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .ok_or_else(|| table_not_found(table_name))?;
        let table_key = CanonicalKey::try_from(&key)?;
        if let Some(old) = table.items.get(&table_key).cloned() {
            remove_index_entries(table, &table_key, &old.item)?;
        }
        add_index_entries(table, &table_key, &item)?;
        let consumed_capacity = write_capacity(table_name, Some(&item));
        table.items.insert(table_key, StoredItem { key, item });
        Ok(OperationResult::with_capacity((), consumed_capacity))
    }

    fn get_item(&self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        let table = self
            .tables
            .get(table_name)
            .ok_or_else(|| table_not_found(table_name))?;
        let key = CanonicalKey::try_from(key)?;
        let item = table.items.get(&key).map(|stored| stored.item.clone());
        let consumed_capacity = read_capacity(table_name, item.as_slice());
        Ok(OperationResult::with_capacity(item, consumed_capacity))
    }

    fn delete_item(&mut self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        let table = self
            .tables
            .get_mut(table_name)
            .ok_or_else(|| table_not_found(table_name))?;
        let key = CanonicalKey::try_from(key)?;
        let stored = table.items.remove(&key);
        if let Some(stored) = &stored {
            remove_index_entries(table, &key, &stored.item)?;
        }
        let item = stored.map(|stored| stored.item);
        let consumed_capacity = write_capacity(table_name, item.as_ref());
        Ok(OperationResult::with_capacity(item, consumed_capacity))
    }

    fn scan(
        &self,
        table_name: &str,
        index_name: Option<&str>,
        exclusive_start_key: Option<&Key>,
        limit: Option<usize>,
    ) -> StorageResult<ReadPage> {
        let table = self
            .tables
            .get(table_name)
            .ok_or_else(|| table_not_found(table_name))?;
        let start = exclusive_start_key
            .map(CanonicalKey::try_from)
            .transpose()?;
        let values = match index_name {
            Some(index_name) => index_scan_values(table, index_name)?,
            None => table.items.iter().collect::<Vec<_>>(),
        };
        let page = page_values(&table.definition, index_name, values, start.as_ref(), limit);
        let consumed_capacity = read_capacity(table_name, &page.items);
        Ok(OperationResult::with_capacity(page, consumed_capacity))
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
        let table = self
            .tables
            .get(table_name)
            .ok_or_else(|| table_not_found(table_name))?;
        let partition = CanonicalAttribute::try_from(partition)?;
        let start = exclusive_start_key
            .map(CanonicalKey::try_from)
            .transpose()?;

        let mut items = match index_name {
            Some(index_name) => index_query_values(table, index_name, &partition, sort_condition)?,
            None => table
                .items
                .iter()
                .filter(|(key, _)| {
                    key.partition == partition
                        && sort_condition
                            .map(|condition| sort_matches(key.sort.as_ref(), condition))
                            .unwrap_or(true)
                })
                .collect::<Vec<_>>(),
        };

        if !scan_index_forward {
            items.reverse();
        }

        let page = page_values(&table.definition, index_name, items, start.as_ref(), limit);
        let consumed_capacity = read_capacity(table_name, &page.items);
        Ok(OperationResult::with_capacity(page, consumed_capacity))
    }

    fn reset_storage(&mut self) -> StorageResult<()> {
        self.tables.clear();
        self.ttl.clear();
        self.streams.clear();
        self.next_stream_sequence_number = 0;
        Ok(OperationResult::new(()))
    }

    fn set_ttl_config(&mut self, table_name: &str, config: TtlConfig) -> StorageResult<()> {
        self.table_metadata(table_name)?;
        self.ttl.insert(table_name.to_string(), config);
        Ok(OperationResult::new(()))
    }

    fn ttl_config(&self, table_name: &str) -> StorageResult<Option<TtlConfig>> {
        self.table_metadata(table_name)?;
        Ok(OperationResult::new(self.ttl.get(table_name).cloned()))
    }

    fn append_stream_record(&mut self, record: StreamRecordDraft) -> StorageResult<()> {
        self.table_metadata(&record.table_name)?;
        self.next_stream_sequence_number += 1;
        self.streams
            .push(record.into_record(self.next_stream_sequence_number));
        Ok(OperationResult::new(()))
    }

    fn stream_records(&self, table_name: &str) -> StorageResult<Vec<StreamRecord>> {
        self.table_metadata(table_name)?;
        Ok(OperationResult::new(
            self.streams
                .iter()
                .filter(|record| record.table_name == table_name)
                .cloned()
                .collect(),
        ))
    }
}

fn add_index_entries(
    table: &mut MemoryTable,
    table_key: &CanonicalKey,
    item: &AttributeMap,
) -> Result<(), ProtocolError> {
    for index in table.indexes.values_mut() {
        if let Some(index_key) = index_key_from_item(&index.definition.key_schema, item)? {
            index.entries.insert(
                IndexEntryKey {
                    index_key: CanonicalKey::try_from(&index_key)?,
                    table_key: table_key.clone(),
                },
                table_key.clone(),
            );
        }
    }
    Ok(())
}

fn remove_index_entries(
    table: &mut MemoryTable,
    table_key: &CanonicalKey,
    item: &AttributeMap,
) -> Result<(), ProtocolError> {
    for index in table.indexes.values_mut() {
        if let Some(index_key) = index_key_from_item(&index.definition.key_schema, item)? {
            index.entries.remove(&IndexEntryKey {
                index_key: CanonicalKey::try_from(&index_key)?,
                table_key: table_key.clone(),
            });
        }
    }
    Ok(())
}

fn index_key_from_item(
    schema: &KeySchema,
    item: &AttributeMap,
) -> Result<Option<Key>, ProtocolError> {
    let Some(partition) = item.get(&schema.partition_key).cloned() else {
        return Ok(None);
    };
    let sort = match &schema.sort_key {
        Some(sort_key) => match item.get(sort_key).cloned() {
            Some(value) => Some(value),
            None => return Ok(None),
        },
        None => None,
    };
    let key = Key::new(partition, sort);
    CanonicalKey::try_from(&key)?;
    Ok(Some(key))
}

fn page_values(
    definition: &TableDefinition,
    index_name: Option<&str>,
    values: Vec<(&CanonicalKey, &StoredItem)>,
    exclusive_start_key: Option<&CanonicalKey>,
    limit: Option<usize>,
) -> ReadPage {
    let start_index = exclusive_start_key
        .and_then(|start| values.iter().position(|(key, _)| *key == start))
        .map(|index| index + 1)
        .unwrap_or(0);

    let remaining = values.into_iter().skip(start_index).collect::<Vec<_>>();
    let limit = limit.unwrap_or(remaining.len());
    let page = remaining.iter().take(limit).collect::<Vec<_>>();
    let last_evaluated_key = if page.len() < remaining.len() {
        page.last()
            .map(|(_, stored)| key_to_map(definition, &stored.key))
    } else {
        None
    };

    ReadPage {
        items: page
            .into_iter()
            .map(|(_, stored)| project_index_item(definition, index_name, &stored.item))
            .collect(),
        scanned_count: limit.min(remaining.len()),
        last_evaluated_key,
    }
}

fn index_scan_values<'a>(
    table: &'a MemoryTable,
    index_name: &str,
) -> Result<Vec<(&'a CanonicalKey, &'a StoredItem)>, ProtocolError> {
    let index = table
        .indexes
        .get(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    Ok(index_values(table, index))
}

fn index_query_values<'a>(
    table: &'a MemoryTable,
    index_name: &str,
    partition: &CanonicalAttribute,
    sort_condition: Option<&SortKeyCondition>,
) -> Result<Vec<(&'a CanonicalKey, &'a StoredItem)>, ProtocolError> {
    let index = table
        .indexes
        .get(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    Ok(index
        .entries
        .iter()
        .filter(|(entry, _)| {
            entry.index_key.partition == *partition
                && sort_condition
                    .map(|condition| sort_matches(entry.index_key.sort.as_ref(), condition))
                    .unwrap_or(true)
        })
        .filter_map(|(_, table_key)| table.items.get_key_value(table_key))
        .collect())
}

fn index_values<'a>(
    table: &'a MemoryTable,
    index: &'a MemoryIndex,
) -> Vec<(&'a CanonicalKey, &'a StoredItem)> {
    index
        .entries
        .values()
        .filter_map(|table_key| table.items.get_key_value(table_key))
        .collect()
}

fn project_index_item(
    definition: &TableDefinition,
    index_name: Option<&str>,
    item: &AttributeMap,
) -> AttributeMap {
    let Some(index_name) = index_name else {
        return item.clone();
    };
    let Some(index) = definition.secondary_index(index_name) else {
        return item.clone();
    };

    match &index.projection {
        IndexProjection::All => item.clone(),
        IndexProjection::KeysOnly => project_named_attrs(
            item,
            projected_index_key_names(&definition.key_schema, &index.key_schema, &[]),
        ),
        IndexProjection::Include(attrs) => project_named_attrs(
            item,
            projected_index_key_names(&definition.key_schema, &index.key_schema, attrs),
        ),
    }
}

fn projected_index_key_names(
    table_key: &KeySchema,
    index_key: &KeySchema,
    include: &[String],
) -> Vec<String> {
    let mut names = Vec::new();
    push_unique(&mut names, &table_key.partition_key);
    if let Some(sort_key) = &table_key.sort_key {
        push_unique(&mut names, sort_key);
    }
    push_unique(&mut names, &index_key.partition_key);
    if let Some(sort_key) = &index_key.sort_key {
        push_unique(&mut names, sort_key);
    }
    for name in include {
        push_unique(&mut names, name);
    }
    names
}

fn push_unique(names: &mut Vec<String>, name: &str) {
    if !names.iter().any(|existing| existing == name) {
        names.push(name.to_string());
    }
}

fn project_named_attrs(item: &AttributeMap, names: Vec<String>) -> AttributeMap {
    names
        .into_iter()
        .filter_map(|name| item.get(&name).cloned().map(|value| (name, value)))
        .collect()
}

fn key_to_map(definition: &TableDefinition, key: &Key) -> AttributeMap {
    let mut value = AttributeMap::new();
    value.insert(
        definition.key_schema.partition_key.clone(),
        key.partition.clone(),
    );
    if let (Some(sort_name), Some(sort_value)) = (&definition.key_schema.sort_key, &key.sort) {
        value.insert(sort_name.clone(), sort_value.clone());
    }
    value
}

fn sort_matches(sort: Option<&CanonicalAttribute>, condition: &SortKeyCondition) -> bool {
    let Some(sort) = sort else {
        return false;
    };

    match condition {
        SortKeyCondition::Equal(expected) => {
            CanonicalAttribute::try_from(expected).is_ok_and(|expected| sort == &expected)
        }
        SortKeyCondition::BeginsWith(prefix) => attribute_begins_with(sort, prefix),
        SortKeyCondition::Between { lower, upper } => {
            CanonicalAttribute::try_from(lower).is_ok_and(|lower| sort >= &lower)
                && CanonicalAttribute::try_from(upper).is_ok_and(|upper| sort <= &upper)
        }
    }
}

fn attribute_begins_with(value: &CanonicalAttribute, prefix: &AttributeValue) -> bool {
    match (value, prefix) {
        (CanonicalAttribute::S(value), AttributeValue::S(prefix)) => value.starts_with(prefix),
        (CanonicalAttribute::B(value), AttributeValue::B(prefix)) => value.starts_with(prefix),
        _ => false,
    }
}

fn table_not_found(table_name: &str) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::ResourceNotFoundException,
        format!("Cannot do operations on a non-existent table: {table_name}"),
    )
}

fn unknown_index(index_name: &str) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::ValidationException,
        format!("Unknown secondary index: {index_name}"),
    )
}

fn invalid_key_type() -> ProtocolError {
    ProtocolError::new(
        ErrorKind::ValidationException,
        "Key attributes must use S, N, or B AttributeValue types",
    )
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CanonicalKey {
    partition: CanonicalAttribute,
    sort: Option<CanonicalAttribute>,
}

impl TryFrom<&Key> for CanonicalKey {
    type Error = ProtocolError;

    fn try_from(value: &Key) -> Result<Self, Self::Error> {
        Ok(Self {
            partition: CanonicalAttribute::try_from(&value.partition)?,
            sort: value
                .sort
                .as_ref()
                .map(CanonicalAttribute::try_from)
                .transpose()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum CanonicalAttribute {
    S(String),
    N(DynamoNumber),
    B(Vec<u8>),
}

impl TryFrom<&AttributeValue> for CanonicalAttribute {
    type Error = ProtocolError;

    fn try_from(value: &AttributeValue) -> Result<Self, Self::Error> {
        match value {
            AttributeValue::S(value) => Ok(Self::S(value.clone())),
            AttributeValue::N(value) => Ok(Self::N(DynamoNumber::parse(value)?)),
            AttributeValue::B(value) => Ok(Self::B(value.clone())),
            _ => Err(invalid_key_type()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_trait_contract() {
        let mut storage = MemoryStorage::new();
        rustdb_storage::test_support::run_storage_contract(&mut storage);
    }
}
