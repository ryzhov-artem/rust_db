use std::path::Path;
use std::time::Instant;

use rustdb_observability::{
    EventKind, EventLevel, EventStatus, ObservabilityHandle, RustDbEvent, elapsed_ms,
};
use rustdb_protocol::{AttributeMap, AttributeValue, Key, TableDefinition};

use crate::{ReadPage, SortKeyCondition, Storage, StorageResult};

#[derive(Debug, Clone)]
pub struct ObservedStorage<S> {
    inner: S,
    backend: String,
    observability: ObservabilityHandle,
}

impl<S> ObservedStorage<S> {
    pub fn new(inner: S, backend: impl Into<String>, observability: ObservabilityHandle) -> Self {
        Self {
            inner,
            backend: backend.into(),
            observability,
        }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    pub fn into_inner(self) -> S {
        self.inner
    }

    fn observe<T>(
        &self,
        operation: &str,
        table_name: Option<&str>,
        run: impl FnOnce(&S) -> StorageResult<T>,
        count: impl FnOnce(&T) -> Option<usize>,
    ) -> StorageResult<T> {
        let started = Instant::now();
        self.emit_started(operation, table_name);
        let result = run(&self.inner);
        self.finish(operation, table_name, started, result, count)
    }

    fn observe_mut<T>(
        &mut self,
        operation: &str,
        table_name: Option<&str>,
        run: impl FnOnce(&mut S) -> StorageResult<T>,
        count: impl FnOnce(&T) -> Option<usize>,
    ) -> StorageResult<T> {
        let started = Instant::now();
        self.emit_started(operation, table_name);
        let result = run(&mut self.inner);
        self.finish(operation, table_name, started, result, count)
    }

    fn emit_started(&self, operation: &str, table_name: Option<&str>) {
        let mut event = RustDbEvent::new(EventKind::StorageOperationStarted, EventLevel::Debug)
            .operation(operation)
            .storage(self.backend.clone());
        if let Some(table_name) = table_name {
            event = event.table(table_name);
        }
        self.observability.emit(event);
    }

    fn finish<T>(
        &self,
        operation: &str,
        table_name: Option<&str>,
        started: Instant,
        result: StorageResult<T>,
        count: impl FnOnce(&T) -> Option<usize>,
    ) -> StorageResult<T> {
        let duration = elapsed_ms(started);
        match result {
            Ok(result) => {
                let item_count = count(&result.output);
                let mut event =
                    RustDbEvent::new(EventKind::StorageOperationFinished, EventLevel::Debug)
                        .operation(operation)
                        .storage(self.backend.clone())
                        .status(EventStatus::Ok)
                        .duration_ms(duration);
                if let Some(table_name) = table_name {
                    event = event.table(table_name);
                }
                if let Some(item_count) = item_count {
                    event = event.detail("item_count", item_count);
                }
                self.observability.emit(event);
                self.observability.metrics().record_storage(
                    &self.backend,
                    operation,
                    EventStatus::Ok,
                    duration,
                    None,
                );
                Ok(result)
            }
            Err(error) => {
                let mut event =
                    RustDbEvent::new(EventKind::StorageOperationFailed, EventLevel::Warn)
                        .operation(operation)
                        .storage(self.backend.clone())
                        .status(EventStatus::Error)
                        .duration_ms(duration)
                        .detail("error_kind", error.kind.aws_name());
                if let Some(table_name) = table_name {
                    event = event.table(table_name);
                }
                self.observability.emit(event);
                self.observability.metrics().record_storage(
                    &self.backend,
                    operation,
                    EventStatus::Error,
                    duration,
                    Some(error.kind.aws_name()),
                );
                Err(error)
            }
        }
    }
}

impl<S> Storage for ObservedStorage<S>
where
    S: Storage,
{
    fn create_table(&mut self, definition: TableDefinition) -> StorageResult<()> {
        let table_name = definition.name.clone();
        self.observe_mut(
            "create_table",
            Some(&table_name),
            |inner| inner.create_table(definition),
            |_| None,
        )
    }

    fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
        self.observe(
            "table_metadata",
            Some(table_name),
            |inner| inner.table_metadata(table_name),
            |_| None,
        )
    }

    fn list_tables(&self) -> StorageResult<Vec<String>> {
        self.observe("list_tables", None, Storage::list_tables, |tables| {
            Some(tables.len())
        })
    }

    fn delete_table(&mut self, table_name: &str) -> StorageResult<TableDefinition> {
        self.observe_mut(
            "delete_table",
            Some(table_name),
            |inner| inner.delete_table(table_name),
            |_| None,
        )
    }

    fn put_item(&mut self, table_name: &str, key: Key, item: AttributeMap) -> StorageResult<()> {
        self.observe_mut(
            "put_item",
            Some(table_name),
            |inner| inner.put_item(table_name, key, item),
            |_| None,
        )
    }

    fn get_item(&self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        self.observe(
            "get_item",
            Some(table_name),
            |inner| inner.get_item(table_name, key),
            |item| Some(usize::from(item.is_some())),
        )
    }

    fn delete_item(&mut self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        self.observe_mut(
            "delete_item",
            Some(table_name),
            |inner| inner.delete_item(table_name, key),
            |item| Some(usize::from(item.is_some())),
        )
    }

    fn scan(
        &self,
        table_name: &str,
        index_name: Option<&str>,
        exclusive_start_key: Option<&Key>,
        limit: Option<usize>,
    ) -> StorageResult<ReadPage> {
        self.observe(
            "scan",
            Some(table_name),
            |inner| inner.scan(table_name, index_name, exclusive_start_key, limit),
            |page| Some(page.items.len()),
        )
    }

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
        self.observe(
            "query",
            Some(table_name),
            |inner| {
                inner.query(
                    table_name,
                    index_name,
                    partition,
                    sort_condition,
                    scan_index_forward,
                    exclusive_start_key,
                    limit,
                )
            },
            |page| Some(page.items.len()),
        )
    }

    fn reset_storage(&mut self) -> StorageResult<()> {
        self.observe_mut("reset_storage", None, Storage::reset_storage, |_| None)
    }

    fn snapshot_storage(&self, path: &Path) -> StorageResult<()> {
        self.observe(
            "snapshot_storage",
            None,
            |inner| inner.snapshot_storage(path),
            |_| None,
        )
    }

    fn restore_storage(&mut self, path: &Path) -> StorageResult<()> {
        self.observe_mut(
            "restore_storage",
            None,
            |inner| inner.restore_storage(path),
            |_| None,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rustdb_observability::{ObservabilityConfig, ObservabilityMode, RedactionMode};
    use rustdb_protocol::{AttributeMap, AttributeValue, ErrorKind, Key, KeySchema, KeyType};

    use super::*;
    use crate::OperationResult;

    #[derive(Debug, Default)]
    struct TestStorage {
        tables: BTreeMap<String, TableDefinition>,
        items: BTreeMap<String, Vec<AttributeMap>>,
    }

    impl TestStorage {
        fn unsupported<T>(&self, operation: &str) -> StorageResult<T> {
            Err(rustdb_protocol::ProtocolError::new(
                ErrorKind::ValidationException,
                format!("{operation} unsupported"),
            ))
        }
    }

    impl Storage for TestStorage {
        fn create_table(&mut self, definition: TableDefinition) -> StorageResult<()> {
            self.tables.insert(definition.name.clone(), definition);
            Ok(OperationResult::new(()))
        }

        fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
            self.tables
                .get(table_name)
                .cloned()
                .map(OperationResult::new)
                .ok_or_else(|| {
                    rustdb_protocol::ProtocolError::new(
                        ErrorKind::ResourceNotFoundException,
                        "missing table",
                    )
                })
        }

        fn list_tables(&self) -> StorageResult<Vec<String>> {
            Ok(OperationResult::new(self.tables.keys().cloned().collect()))
        }

        fn delete_table(&mut self, table_name: &str) -> StorageResult<TableDefinition> {
            self.tables
                .remove(table_name)
                .map(OperationResult::new)
                .ok_or_else(|| {
                    rustdb_protocol::ProtocolError::new(
                        ErrorKind::ResourceNotFoundException,
                        "missing table",
                    )
                })
        }

        fn put_item(
            &mut self,
            table_name: &str,
            _key: Key,
            item: AttributeMap,
        ) -> StorageResult<()> {
            self.items
                .entry(table_name.to_string())
                .or_default()
                .push(item);
            Ok(OperationResult::new(()))
        }

        fn get_item(&self, _table_name: &str, _key: &Key) -> StorageResult<Option<AttributeMap>> {
            self.unsupported("get_item")
        }

        fn delete_item(
            &mut self,
            _table_name: &str,
            _key: &Key,
        ) -> StorageResult<Option<AttributeMap>> {
            self.unsupported("delete_item")
        }

        fn scan(
            &self,
            _table_name: &str,
            _index_name: Option<&str>,
            _exclusive_start_key: Option<&Key>,
            _limit: Option<usize>,
        ) -> StorageResult<ReadPage> {
            self.unsupported("scan")
        }

        fn query(
            &self,
            _table_name: &str,
            _index_name: Option<&str>,
            _partition: &AttributeValue,
            _sort_condition: Option<&SortKeyCondition>,
            _scan_index_forward: bool,
            _exclusive_start_key: Option<&Key>,
            _limit: Option<usize>,
        ) -> StorageResult<ReadPage> {
            self.unsupported("query")
        }
    }

    #[test]
    fn observed_storage_records_safe_events_and_metrics() {
        let observability = ObservabilityHandle::new(ObservabilityConfig {
            mode: ObservabilityMode::Basic,
            event_buffer: 32,
            log_file: None,
            redaction: RedactionMode::Safe,
        })
        .unwrap();
        let mut storage =
            ObservedStorage::new(TestStorage::default(), "memory", observability.clone());

        storage
            .create_table(TableDefinition::active(
                "Users",
                KeySchema {
                    partition_key: "pk".to_string(),
                    partition_key_type: KeyType::S,
                    sort_key: None,
                    sort_key_type: None,
                },
            ))
            .unwrap();
        storage
            .put_item(
                "Users",
                Key::new(AttributeValue::S("secret-key".to_string()), None),
                std::collections::BTreeMap::from([
                    (
                        "pk".to_string(),
                        AttributeValue::S("secret-key".to_string()),
                    ),
                    (
                        "name".to_string(),
                        AttributeValue::S("AdaSecretValue".to_string()),
                    ),
                ]),
            )
            .unwrap();

        let events = serde_json::to_string(&observability.events_snapshot(32)).unwrap();
        assert!(events.contains("storage_operation_started"));
        assert!(events.contains("storage_operation_finished"));
        assert!(events.contains("create_table"));
        assert!(events.contains("put_item"));
        assert!(events.contains("Users"));
        assert!(!events.contains("secret-key"));
        assert!(!events.contains("AdaSecretValue"));

        let metrics = observability.metrics().snapshot();
        assert_eq!(metrics.storage_operations["memory.create_table"], 1);
        assert_eq!(metrics.storage_operations["memory.put_item"], 1);
    }
}
