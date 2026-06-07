use std::path::Path;

use rustdb_protocol::{AttributeMap, AttributeValue, Key, ProtocolError, TableDefinition};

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
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConsumedCapacity {
    pub table_name: Option<String>,
    pub capacity_units: f64,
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
}

fn unsupported_storage_utility(operation: &str) -> ProtocolError {
    ProtocolError::new(
        rustdb_protocol::ErrorKind::ValidationException,
        format!("Storage backend does not support {operation}"),
    )
}
