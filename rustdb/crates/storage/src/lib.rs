use std::path::Path;

use rustdb_protocol::{
    AttributeMap, AttributeValue, ConsumedCapacity, Key, ProtocolError, StreamEventName,
    StreamRecord, TableDefinition,
};

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub type StorageResult<T> = Result<OperationResult<T>, ProtocolError>;

#[derive(Debug, Clone, PartialEq)]
pub struct OperationResult<T> {
    pub output: T,
    pub consumed_capacity: Option<ConsumedCapacity>,
}

impl<T> OperationResult<T> {
    pub fn new(output: T) -> Self {
        Self {
            output,
            consumed_capacity: None,
        }
    }

    pub fn with_capacity(output: T, consumed_capacity: ConsumedCapacity) -> Self {
        Self {
            output,
            consumed_capacity: Some(consumed_capacity),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SortKeyCondition {
    Equal(AttributeValue),
    BeginsWith(AttributeValue),
    Between {
        lower: AttributeValue,
        upper: AttributeValue,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadPage {
    pub items: Vec<AttributeMap>,
    pub scanned_count: usize,
    pub last_evaluated_key: Option<AttributeMap>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TtlConfig {
    pub attribute_name: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecordDraft {
    pub event_name: StreamEventName,
    pub table_name: String,
    pub keys: AttributeMap,
    pub old_image: Option<AttributeMap>,
    pub new_image: Option<AttributeMap>,
}

impl StreamRecordDraft {
    pub fn into_record(self, sequence_number: u64) -> StreamRecord {
        let sequence_number = sequence_number.to_string();
        let approximate_creation_date_time = sequence_number.parse::<i64>().unwrap_or(i64::MAX);
        StreamRecord {
            event_id: sequence_number.clone(),
            event_name: self.event_name,
            table_name: self.table_name,
            keys: self.keys,
            old_image: self.old_image,
            new_image: self.new_image,
            sequence_number,
            approximate_creation_date_time,
        }
    }
}

pub trait Storage {
    fn create_table(&mut self, definition: TableDefinition) -> StorageResult<()>;
    fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition>;
    fn list_tables(&self) -> StorageResult<Vec<String>>;
    fn delete_table(&mut self, table_name: &str) -> StorageResult<TableDefinition>;
    fn put_item(&mut self, table_name: &str, key: Key, item: AttributeMap) -> StorageResult<()>;
    fn get_item(&self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>>;
    fn delete_item(&mut self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>>;
    fn scan(
        &self,
        table_name: &str,
        index_name: Option<&str>,
        exclusive_start_key: Option<&Key>,
        limit: Option<usize>,
    ) -> StorageResult<ReadPage>;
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
    ) -> StorageResult<ReadPage>;

    fn reset_storage(&mut self) -> StorageResult<()> {
        Err(unsupported_storage_utility("reset"))
    }

    fn snapshot_storage(&self, _path: &Path) -> StorageResult<()> {
        Err(unsupported_storage_utility("snapshot"))
    }

    fn restore_storage(&mut self, _path: &Path) -> StorageResult<()> {
        Err(unsupported_storage_utility("restore"))
    }

    fn set_ttl_config(&mut self, _table_name: &str, _config: TtlConfig) -> StorageResult<()> {
        Err(unsupported_storage_utility("ttl"))
    }

    fn ttl_config(&self, _table_name: &str) -> StorageResult<Option<TtlConfig>> {
        Err(unsupported_storage_utility("ttl"))
    }

    fn append_stream_record(&mut self, _record: StreamRecordDraft) -> StorageResult<()> {
        Err(unsupported_storage_utility("stream"))
    }

    fn stream_records(&self, _table_name: &str) -> StorageResult<Vec<StreamRecord>> {
        Err(unsupported_storage_utility("stream"))
    }
}

fn unsupported_storage_utility(operation: &str) -> ProtocolError {
    ProtocolError::new(
        rustdb_protocol::ErrorKind::ValidationException,
        format!("Storage backend does not support {operation}"),
    )
}

pub fn read_capacity(table_name: &str, items: &[AttributeMap]) -> ConsumedCapacity {
    let bytes = items.iter().map(estimate_item_size).sum::<usize>();
    ConsumedCapacity {
        table_name: Some(table_name.to_string()),
        capacity_units: capacity_units(bytes, 4096),
    }
}

pub fn write_capacity(table_name: &str, item: Option<&AttributeMap>) -> ConsumedCapacity {
    ConsumedCapacity {
        table_name: Some(table_name.to_string()),
        capacity_units: capacity_units(item.map(estimate_item_size).unwrap_or(1), 1024),
    }
}

pub fn sum_consumed_capacity(
    capacity: impl IntoIterator<Item = ConsumedCapacity>,
) -> Vec<ConsumedCapacity> {
    let mut by_table = std::collections::BTreeMap::<Option<String>, f64>::new();
    for consumed in capacity {
        *by_table.entry(consumed.table_name).or_default() += consumed.capacity_units;
    }
    by_table
        .into_iter()
        .map(|(table_name, capacity_units)| ConsumedCapacity {
            table_name,
            capacity_units,
        })
        .collect()
}

fn capacity_units(bytes: usize, unit: usize) -> f64 {
    let bytes = bytes.max(1);
    bytes.div_ceil(unit).max(1) as f64
}

pub fn estimate_item_size(item: &AttributeMap) -> usize {
    item.iter()
        .map(|(name, value)| name.len() + estimate_attribute_size(value))
        .sum()
}

fn estimate_attribute_size(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::S(value) | AttributeValue::N(value) => value.len(),
        AttributeValue::B(value) => value.len(),
        AttributeValue::Bool(_) | AttributeValue::Null => 1,
        AttributeValue::M(value) => estimate_item_size(value),
        AttributeValue::L(value) => value.iter().map(estimate_attribute_size).sum(),
        AttributeValue::Ss(value) | AttributeValue::Ns(value) => {
            value.iter().map(String::len).sum()
        }
        AttributeValue::Bs(value) => value.iter().map(Vec::len).sum(),
    }
}
