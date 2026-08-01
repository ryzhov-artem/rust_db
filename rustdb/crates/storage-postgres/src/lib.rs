use std::sync::{Mutex, MutexGuard};

use postgres::{Client, NoTls};
use rustdb_protocol::{
    AttributeMap, AttributeValue, DynamoNumber, ErrorKind, IndexProjection, Key, KeySchema,
    ProtocolError, SecondaryIndexDefinition, StreamRecord, TableDefinition,
};
use rustdb_storage::{
    OperationResult, ReadPage, SortKeyCondition, Storage, StorageResult, StreamRecordDraft,
    TtlConfig, read_capacity, write_capacity,
};

const DEFAULT_SCHEMA: &str = "rustdb";
const SCHEMA_VERSION: &str = "1";
const STREAM_SEQUENCE: &str = "_stream_sequence";

pub struct PostgresStorage {
    client: Mutex<Client>,
    schema: String,
}

impl PostgresStorage {
    pub fn open(url: &str) -> Result<Self, ProtocolError> {
        Self::open_with_schema(url, DEFAULT_SCHEMA)
    }

    pub fn open_with_schema(url: &str, schema: impl Into<String>) -> Result<Self, ProtocolError> {
        let schema = schema.into();
        validate_schema_name(&schema)?;
        let mut client = Client::connect(url, NoTls).map_err(postgres_error)?;
        initialize_schema(&mut client, &schema)?;
        Ok(Self {
            client: Mutex::new(client),
            schema,
        })
    }

    fn client(&self) -> Result<MutexGuard<'_, Client>, ProtocolError> {
        self.client.lock().map_err(|_| {
            ProtocolError::new(
                ErrorKind::InternalServerError,
                "Postgres client lock was poisoned",
            )
        })
    }

    fn table(&self, table_name: &str) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(table_name))
    }
}

impl Storage for PostgresStorage {
    fn create_table(&mut self, definition: TableDefinition) -> StorageResult<()> {
        let mut client = self.client()?;
        if table_exists(&mut client, &self.table("_tables"), &definition.name)? {
            return Err(ProtocolError::new(
                ErrorKind::ResourceInUseException,
                format!("Table already exists: {}", definition.name),
            ));
        }
        let metadata_json = serde_json::to_string(&definition).map_err(serde_error)?;
        client
            .execute(
                &format!(
                    "INSERT INTO {}(table_name, metadata_json) VALUES($1, $2)",
                    self.table("_tables")
                ),
                &[&definition.name, &metadata_json],
            )
            .map_err(postgres_error)?;
        Ok(OperationResult::new(()))
    }

    fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
        let mut client = self.client()?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT metadata_json FROM {} WHERE table_name = $1",
                    self.table("_tables")
                ),
                &[&table_name],
            )
            .map_err(postgres_error)?
            .ok_or_else(|| table_not_found(table_name))?;
        Ok(OperationResult::new(decode_table_definition(row.get(0))?))
    }

    fn list_tables(&self) -> StorageResult<Vec<String>> {
        let mut client = self.client()?;
        let rows = client
            .query(
                &format!(
                    "SELECT table_name FROM {} ORDER BY table_name",
                    self.table("_tables")
                ),
                &[],
            )
            .map_err(postgres_error)?;
        Ok(OperationResult::new(
            rows.into_iter().map(|row| row.get(0)).collect(),
        ))
    }

    fn delete_table(&mut self, table_name: &str) -> StorageResult<TableDefinition> {
        let definition = self.table_metadata(table_name)?.output;
        let mut client = self.client()?;
        client.batch_execute("BEGIN").map_err(postgres_error)?;
        let result = (|| {
            delete_table_rows(&mut client, self, table_name)?;
            client
                .execute(
                    &format!(
                        "DELETE FROM {} WHERE table_name = $1",
                        self.table("_tables")
                    ),
                    &[&table_name],
                )
                .map_err(postgres_error)?;
            Ok(OperationResult::new(definition))
        })();
        finish_transaction(&mut client, result)
    }

    fn put_item(&mut self, table_name: &str, key: Key, item: AttributeMap) -> StorageResult<()> {
        let definition = self.table_metadata(table_name)?.output;
        let encoded_key = EncodedKey::try_from(&key)?;
        let item_json = serde_json::to_string(&item).map_err(serde_error)?;
        let item_size = item_json.len() as i64;
        let consumed_capacity = write_capacity(table_name, Some(&item));
        let mut client = self.client()?;
        client.batch_execute("BEGIN").map_err(postgres_error)?;
        let result = (|| {
            remove_index_entries(&mut client, self, table_name, &encoded_key)?;
            client
                .execute(
                    &format!(
                        "INSERT INTO {}(table_name, pk, sk, item_json, item_size)
                         VALUES($1, $2, $3, $4, $5)
                         ON CONFLICT(table_name, pk, sk) DO UPDATE SET
                         item_json = EXCLUDED.item_json,
                         item_size = EXCLUDED.item_size",
                        self.table("_items")
                    ),
                    &[
                        &table_name,
                        &encoded_key.partition,
                        &encoded_key.sort,
                        &item_json,
                        &item_size,
                    ],
                )
                .map_err(postgres_error)?;
            add_index_entries(&mut client, self, &definition, &encoded_key, &item)?;
            Ok(OperationResult::with_capacity((), consumed_capacity))
        })();
        finish_transaction(&mut client, result)
    }

    fn get_item(&self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        self.table_metadata(table_name)?;
        let encoded_key = EncodedKey::try_from(key)?;
        let mut client = self.client()?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT item_json FROM {}
                     WHERE table_name = $1 AND pk = $2 AND sk = $3",
                    self.table("_items")
                ),
                &[&table_name, &encoded_key.partition, &encoded_key.sort],
            )
            .map_err(postgres_error)?;
        let item = row
            .map(|row| serde_json::from_str(row.get(0)).map_err(serde_error))
            .transpose()?;
        let consumed_capacity = read_capacity(table_name, item.as_slice());
        Ok(OperationResult::with_capacity(item, consumed_capacity))
    }

    fn delete_item(&mut self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        let definition = self.table_metadata(table_name)?.output;
        let encoded_key = EncodedKey::try_from(key)?;
        let mut client = self.client()?;
        client.batch_execute("BEGIN").map_err(postgres_error)?;
        let result = (|| {
            let row = client
                .query_opt(
                    &format!(
                        "SELECT item_json FROM {}
                         WHERE table_name = $1 AND pk = $2 AND sk = $3",
                        self.table("_items")
                    ),
                    &[&table_name, &encoded_key.partition, &encoded_key.sort],
                )
                .map_err(postgres_error)?;
            let item = row
                .map(|row| serde_json::from_str(row.get(0)).map_err(serde_error))
                .transpose()?;
            let consumed_capacity = write_capacity(table_name, item.as_ref());
            if item.is_some() {
                remove_index_entries(&mut client, self, &definition.name, &encoded_key)?;
                client
                    .execute(
                        &format!(
                            "DELETE FROM {}
                             WHERE table_name = $1 AND pk = $2 AND sk = $3",
                            self.table("_items")
                        ),
                        &[&table_name, &encoded_key.partition, &encoded_key.sort],
                    )
                    .map_err(postgres_error)?;
            }
            Ok(OperationResult::with_capacity(item, consumed_capacity))
        })();
        finish_transaction(&mut client, result)
    }

    fn scan(
        &self,
        table_name: &str,
        index_name: Option<&str>,
        exclusive_start_key: Option<&Key>,
        limit: Option<usize>,
    ) -> StorageResult<ReadPage> {
        let definition = self.table_metadata(table_name)?.output;
        let mut client = self.client()?;
        let mut rows = match index_name {
            Some(index_name) => read_index_rows(&mut client, self, &definition, index_name)?,
            None => read_base_rows(&mut client, self, &definition)?,
        };
        sort_rows(&mut rows, true);
        let start = exclusive_start_key
            .map(CanonicalKey::try_from)
            .transpose()?;
        let page = page_rows(&definition, rows, start.as_ref(), limit);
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
        let definition = self.table_metadata(table_name)?.output;
        let partition_bytes = canonical_attr_bytes(partition)?;
        let mut client = self.client()?;
        let mut rows = match index_name {
            Some(index_name) => read_index_partition_rows(
                &mut client,
                self,
                &definition,
                index_name,
                &partition_bytes,
            )?,
            None => read_base_partition_rows(&mut client, self, &definition, &partition_bytes)?,
        };
        rows.retain(|row| {
            sort_condition
                .map(|condition| sort_matches(row.order_key.sort.as_ref(), condition))
                .unwrap_or(true)
        });
        sort_rows(&mut rows, scan_index_forward);
        let start = exclusive_start_key
            .map(CanonicalKey::try_from)
            .transpose()?;
        let page = page_rows(&definition, rows, start.as_ref(), limit);
        let consumed_capacity = read_capacity(table_name, &page.items);
        Ok(OperationResult::with_capacity(page, consumed_capacity))
    }

    fn reset_storage(&mut self) -> StorageResult<()> {
        let mut client = self.client()?;
        client.batch_execute("BEGIN").map_err(postgres_error)?;
        let result = (|| {
            for table in [
                "_index_entries",
                "_items",
                "_ttl",
                "_stream_records",
                "_tables",
            ] {
                client
                    .execute(&format!("DELETE FROM {}", self.table(table)), &[])
                    .map_err(postgres_error)?;
            }
            client
                .batch_execute(&format!(
                    "ALTER SEQUENCE {} RESTART WITH 1",
                    self.table(STREAM_SEQUENCE)
                ))
                .map_err(postgres_error)?;
            Ok(OperationResult::new(()))
        })();
        finish_transaction(&mut client, result)
    }

    fn set_ttl_config(&mut self, table_name: &str, config: TtlConfig) -> StorageResult<()> {
        self.table_metadata(table_name)?;
        let mut client = self.client()?;
        client
            .execute(
                &format!(
                    "INSERT INTO {}(table_name, attribute_name, enabled)
                     VALUES($1, $2, $3)
                     ON CONFLICT(table_name) DO UPDATE SET
                     attribute_name = EXCLUDED.attribute_name,
                     enabled = EXCLUDED.enabled",
                    self.table("_ttl")
                ),
                &[&table_name, &config.attribute_name, &config.enabled],
            )
            .map_err(postgres_error)?;
        Ok(OperationResult::new(()))
    }

    fn ttl_config(&self, table_name: &str) -> StorageResult<Option<TtlConfig>> {
        self.table_metadata(table_name)?;
        let mut client = self.client()?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT attribute_name, enabled FROM {} WHERE table_name = $1",
                    self.table("_ttl")
                ),
                &[&table_name],
            )
            .map_err(postgres_error)?;
        Ok(OperationResult::new(row.map(|row| TtlConfig {
            attribute_name: row.get(0),
            enabled: row.get(1),
        })))
    }

    fn append_stream_record(&mut self, record: StreamRecordDraft) -> StorageResult<()> {
        self.table_metadata(&record.table_name)?;
        let mut client = self.client()?;
        let table = self.table("_stream_records");
        let sequence = self.table(STREAM_SEQUENCE);
        let row = client
            .query_one(
                &format!("SELECT nextval({}::regclass)", quote_literal(&sequence)),
                &[],
            )
            .map_err(postgres_error)?;
        let next_sequence = row.get::<_, i64>(0) as u64;
        let record = record.into_record(next_sequence);
        let record_json = serde_json::to_string(&record).map_err(serde_error)?;
        client
            .execute(
                &format!(
                    "INSERT INTO {}(sequence_number, table_name, record_json)
                     VALUES($1, $2, $3)",
                    table
                ),
                &[&(next_sequence as i64), &record.table_name, &record_json],
            )
            .map_err(postgres_error)?;
        Ok(OperationResult::new(()))
    }

    fn stream_records(&self, table_name: &str) -> StorageResult<Vec<StreamRecord>> {
        self.table_metadata(table_name)?;
        let mut client = self.client()?;
        let rows = client
            .query(
                &format!(
                    "SELECT record_json FROM {}
                     WHERE table_name = $1 ORDER BY sequence_number",
                    self.table("_stream_records")
                ),
                &[&table_name],
            )
            .map_err(postgres_error)?;
        let mut records = Vec::new();
        for row in rows {
            records.push(serde_json::from_str(row.get(0)).map_err(serde_error)?);
        }
        Ok(OperationResult::new(records))
    }
}

fn initialize_schema(client: &mut Client, schema: &str) -> Result<(), ProtocolError> {
    let schema_sql = quote_ident(schema);
    client
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS {schema_sql};
             CREATE TABLE IF NOT EXISTS {schema_sql}._config(
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );
             CREATE SEQUENCE IF NOT EXISTS {schema_sql}.{STREAM_SEQUENCE}
                 AS BIGINT
                 START WITH 1
                 MINVALUE 1
                 NO CYCLE;
             CREATE TABLE IF NOT EXISTS {schema_sql}._tables(
                 table_name TEXT PRIMARY KEY,
                 metadata_json TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS {schema_sql}._items(
                 table_name TEXT NOT NULL REFERENCES {schema_sql}._tables(table_name) ON DELETE CASCADE,
                 pk BYTEA NOT NULL,
                 sk BYTEA NOT NULL,
                 item_json TEXT NOT NULL,
                 item_size BIGINT NOT NULL,
                 PRIMARY KEY(table_name, pk, sk)
             );
             CREATE INDEX IF NOT EXISTS _rustdb_items_partition
                 ON {schema_sql}._items(table_name, pk);
             CREATE TABLE IF NOT EXISTS {schema_sql}._index_entries(
                 table_name TEXT NOT NULL REFERENCES {schema_sql}._tables(table_name) ON DELETE CASCADE,
                 index_name TEXT NOT NULL,
                 gsi_pk BYTEA NOT NULL,
                 gsi_sk BYTEA NOT NULL,
                 base_pk BYTEA NOT NULL,
                 base_sk BYTEA NOT NULL,
                 projection_json TEXT NOT NULL,
                 PRIMARY KEY(table_name, index_name, gsi_pk, gsi_sk, base_pk, base_sk)
             );
             CREATE INDEX IF NOT EXISTS _rustdb_index_partition
                 ON {schema_sql}._index_entries(table_name, index_name, gsi_pk);
             CREATE INDEX IF NOT EXISTS _rustdb_index_base
                 ON {schema_sql}._index_entries(table_name, index_name, base_pk, base_sk);
             CREATE TABLE IF NOT EXISTS {schema_sql}._ttl(
                 table_name TEXT PRIMARY KEY REFERENCES {schema_sql}._tables(table_name) ON DELETE CASCADE,
                 attribute_name TEXT NOT NULL,
                 enabled BOOLEAN NOT NULL
             );
             CREATE TABLE IF NOT EXISTS {schema_sql}._stream_records(
                 sequence_number BIGINT PRIMARY KEY,
                 table_name TEXT NOT NULL REFERENCES {schema_sql}._tables(table_name) ON DELETE CASCADE,
                 record_json TEXT NOT NULL
             );"
        ))
        .map_err(postgres_error)?;
    client
        .execute(
            &format!(
                "INSERT INTO {schema_sql}._config(key, value)
                 VALUES('schema_version', $1)
                 ON CONFLICT(key) DO NOTHING"
            ),
            &[&SCHEMA_VERSION],
        )
        .map_err(postgres_error)?;
    let row = client
        .query_one(
            &format!("SELECT value FROM {schema_sql}._config WHERE key = 'schema_version'"),
            &[],
        )
        .map_err(postgres_error)?;
    let version: String = row.get(0);
    if version != SCHEMA_VERSION {
        return Err(ProtocolError::new(
            ErrorKind::InternalServerError,
            format!("Unsupported Postgres schema version {version}; expected {SCHEMA_VERSION}"),
        ));
    }
    Ok(())
}

fn table_exists(
    client: &mut Client,
    tables_table: &str,
    table_name: &str,
) -> Result<bool, ProtocolError> {
    client
        .query_opt(
            &format!("SELECT 1 FROM {tables_table} WHERE table_name = $1"),
            &[&table_name],
        )
        .map(|row| row.is_some())
        .map_err(postgres_error)
}

fn delete_table_rows(
    client: &mut Client,
    storage: &PostgresStorage,
    table_name: &str,
) -> Result<(), ProtocolError> {
    for table in ["_index_entries", "_items", "_ttl", "_stream_records"] {
        client
            .execute(
                &format!("DELETE FROM {} WHERE table_name = $1", storage.table(table)),
                &[&table_name],
            )
            .map_err(postgres_error)?;
    }
    Ok(())
}

fn add_index_entries(
    client: &mut Client,
    storage: &PostgresStorage,
    definition: &TableDefinition,
    base_key: &EncodedKey,
    item: &AttributeMap,
) -> Result<(), ProtocolError> {
    for index in definition.secondary_indexes() {
        let Some(index_key) = index_key_from_item(&index.key_schema, item)? else {
            continue;
        };
        let encoded_index_key = EncodedKey::try_from(&index_key)?;
        let projection = project_index_item(definition, index, item);
        let projection_json = serde_json::to_string(&projection).map_err(serde_error)?;
        client
            .execute(
                &format!(
                    "INSERT INTO {}(
                         table_name, index_name, gsi_pk, gsi_sk, base_pk, base_sk, projection_json
                     )
                     VALUES($1, $2, $3, $4, $5, $6, $7)
                     ON CONFLICT(table_name, index_name, gsi_pk, gsi_sk, base_pk, base_sk)
                     DO UPDATE SET projection_json = EXCLUDED.projection_json",
                    storage.table("_index_entries")
                ),
                &[
                    &definition.name,
                    &index.name,
                    &encoded_index_key.partition,
                    &encoded_index_key.sort,
                    &base_key.partition,
                    &base_key.sort,
                    &projection_json,
                ],
            )
            .map_err(postgres_error)?;
    }
    Ok(())
}

fn remove_index_entries(
    client: &mut Client,
    storage: &PostgresStorage,
    table_name: &str,
    base_key: &EncodedKey,
) -> Result<(), ProtocolError> {
    client
        .execute(
            &format!(
                "DELETE FROM {}
                 WHERE table_name = $1 AND base_pk = $2 AND base_sk = $3",
                storage.table("_index_entries")
            ),
            &[&table_name, &base_key.partition, &base_key.sort],
        )
        .map_err(postgres_error)?;
    Ok(())
}

fn read_base_rows(
    client: &mut Client,
    storage: &PostgresStorage,
    definition: &TableDefinition,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let rows = client
        .query(
            &format!(
                "SELECT pk, sk, item_json FROM {} WHERE table_name = $1",
                storage.table("_items")
            ),
            &[&definition.name],
        )
        .map_err(postgres_error)?;
    rows.into_iter()
        .map(|row| stored_row_from_payload(definition, row.get(2)))
        .collect()
}

fn read_base_partition_rows(
    client: &mut Client,
    storage: &PostgresStorage,
    definition: &TableDefinition,
    partition: &[u8],
) -> Result<Vec<StoredRow>, ProtocolError> {
    let rows = client
        .query(
            &format!(
                "SELECT pk, sk, item_json FROM {}
                 WHERE table_name = $1 AND pk = $2",
                storage.table("_items")
            ),
            &[&definition.name, &partition],
        )
        .map_err(postgres_error)?;
    rows.into_iter()
        .map(|row| stored_row_from_payload(definition, row.get(2)))
        .collect()
}

fn read_index_rows(
    client: &mut Client,
    storage: &PostgresStorage,
    definition: &TableDefinition,
    index_name: &str,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let index = definition
        .secondary_index(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    let rows = client
        .query(
            &format!(
                "SELECT projection_json FROM {}
                 WHERE table_name = $1 AND index_name = $2",
                storage.table("_index_entries")
            ),
            &[&definition.name, &index_name],
        )
        .map_err(postgres_error)?;
    rows.into_iter()
        .map(|row| stored_row_from_index_payload(definition, index, row.get(0)))
        .collect()
}

fn read_index_partition_rows(
    client: &mut Client,
    storage: &PostgresStorage,
    definition: &TableDefinition,
    index_name: &str,
    partition: &[u8],
) -> Result<Vec<StoredRow>, ProtocolError> {
    let index = definition
        .secondary_index(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    let rows = client
        .query(
            &format!(
                "SELECT projection_json FROM {}
                 WHERE table_name = $1 AND index_name = $2 AND gsi_pk = $3",
                storage.table("_index_entries")
            ),
            &[&definition.name, &index_name, &partition],
        )
        .map_err(postgres_error)?;
    rows.into_iter()
        .map(|row| stored_row_from_index_payload(definition, index, row.get(0)))
        .collect()
}

fn stored_row_from_payload(
    definition: &TableDefinition,
    payload: &str,
) -> Result<StoredRow, ProtocolError> {
    let item = serde_json::from_str(payload).map_err(serde_error)?;
    let base_key = key_from_item(&definition.key_schema, &item)?;
    Ok(StoredRow {
        base_order: CanonicalKey::try_from(&base_key)?,
        order_key: CanonicalKey::try_from(&base_key)?,
        base_key,
        item,
    })
}

fn stored_row_from_index_payload(
    definition: &TableDefinition,
    index: &SecondaryIndexDefinition,
    payload: &str,
) -> Result<StoredRow, ProtocolError> {
    let item = serde_json::from_str(payload).map_err(serde_error)?;
    let base_key = key_from_item(&definition.key_schema, &item)?;
    let order_key = key_from_item(&index.key_schema, &item)?;
    Ok(StoredRow {
        base_order: CanonicalKey::try_from(&base_key)?,
        order_key: CanonicalKey::try_from(&order_key)?,
        base_key,
        item,
    })
}

fn sort_rows(rows: &mut [StoredRow], scan_index_forward: bool) {
    rows.sort_by(|left, right| {
        left.order_key
            .cmp(&right.order_key)
            .then_with(|| left.base_order.cmp(&right.base_order))
    });
    if !scan_index_forward {
        rows.reverse();
    }
}

fn page_rows(
    definition: &TableDefinition,
    rows: Vec<StoredRow>,
    exclusive_start_key: Option<&CanonicalKey>,
    limit: Option<usize>,
) -> ReadPage {
    let start_index = exclusive_start_key
        .and_then(|start| rows.iter().position(|row| &row.base_order == start))
        .map(|index| index + 1)
        .unwrap_or(0);

    let remaining = rows.into_iter().skip(start_index).collect::<Vec<_>>();
    let limit = limit.unwrap_or(remaining.len());
    let page = remaining.iter().take(limit).collect::<Vec<_>>();
    let last_evaluated_key = if page.len() < remaining.len() {
        page.last()
            .map(|row| key_to_map(&definition.key_schema, &row.base_key))
    } else {
        None
    };

    ReadPage {
        items: page.into_iter().map(|row| row.item.clone()).collect(),
        scanned_count: limit.min(remaining.len()),
        last_evaluated_key,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredRow {
    base_key: Key,
    base_order: CanonicalKey,
    order_key: CanonicalKey,
    item: AttributeMap,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EncodedKey {
    partition: Vec<u8>,
    sort: Vec<u8>,
}

impl TryFrom<&Key> for EncodedKey {
    type Error = ProtocolError;

    fn try_from(value: &Key) -> Result<Self, Self::Error> {
        Ok(Self {
            partition: canonical_attr_bytes(&value.partition)?,
            sort: value
                .sort
                .as_ref()
                .map(canonical_attr_bytes)
                .transpose()?
                .unwrap_or_default(),
        })
    }
}

fn canonical_attr_bytes(value: &AttributeValue) -> Result<Vec<u8>, ProtocolError> {
    let mut bytes = Vec::new();
    match CanonicalAttribute::try_from(value)? {
        CanonicalAttribute::S(value) => {
            bytes.push(b'S');
            bytes.extend_from_slice(value.as_bytes());
        }
        CanonicalAttribute::N(value) => {
            bytes.push(b'N');
            bytes.extend_from_slice(value.normalized().as_bytes());
        }
        CanonicalAttribute::B(value) => {
            bytes.push(b'B');
            bytes.extend_from_slice(&value);
        }
    }
    Ok(bytes)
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

fn key_from_item(schema: &KeySchema, item: &AttributeMap) -> Result<Key, ProtocolError> {
    let partition = item
        .get(&schema.partition_key)
        .cloned()
        .ok_or_else(invalid_key_type)?;
    let sort = schema
        .sort_key
        .as_ref()
        .map(|name| item.get(name).cloned().ok_or_else(invalid_key_type))
        .transpose()?;
    let key = Key::new(partition, sort);
    CanonicalKey::try_from(&key)?;
    Ok(key)
}

fn key_to_map(schema: &KeySchema, key: &Key) -> AttributeMap {
    let mut value = AttributeMap::new();
    value.insert(schema.partition_key.clone(), key.partition.clone());
    if let (Some(sort_name), Some(sort_value)) = (&schema.sort_key, &key.sort) {
        value.insert(sort_name.clone(), sort_value.clone());
    }
    value
}

fn project_index_item(
    definition: &TableDefinition,
    index: &SecondaryIndexDefinition,
    item: &AttributeMap,
) -> AttributeMap {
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

fn decode_table_definition(value: &str) -> Result<TableDefinition, ProtocolError> {
    serde_json::from_str(value).map_err(serde_error)
}

fn finish_transaction<T>(
    client: &mut Client,
    result: Result<T, ProtocolError>,
) -> Result<T, ProtocolError> {
    match result {
        Ok(value) => {
            client.batch_execute("COMMIT").map_err(postgres_error)?;
            Ok(value)
        }
        Err(error) => {
            let _ = client.batch_execute("ROLLBACK");
            Err(error)
        }
    }
}

fn validate_schema_name(schema: &str) -> Result<(), ProtocolError> {
    if schema.is_empty()
        || !schema
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            "Postgres schema name must contain only ASCII letters, digits, and underscores",
        ));
    }
    Ok(())
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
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

fn postgres_error(error: postgres::Error) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("Postgres error: {error}"),
    )
}

fn serde_error(error: serde_json::Error) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("JSON error: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rustdb_protocol::{IndexKind, KeyType};

    use super::*;

    static NEXT_TEST_SCHEMA: AtomicUsize = AtomicUsize::new(1);

    #[test]
    fn storage_trait_contract_when_postgres_is_configured() {
        let Some(schema) = TestSchema::new() else {
            return;
        };
        let mut storage = schema.open();
        rustdb_storage::test_support::run_storage_contract(&mut storage);
    }

    #[test]
    fn stream_sequence_is_monotonic_and_reset_is_deterministic() {
        let Some(schema) = TestSchema::new() else {
            return;
        };
        let mut storage = schema.open();

        storage.create_table(table_with_sort("StreamA")).unwrap();
        storage.create_table(table_with_sort("StreamB")).unwrap();
        append_insert(&mut storage, "StreamA", "a", "1");
        append_insert(&mut storage, "StreamB", "b", "1");
        storage.delete_table("StreamA").unwrap();
        append_insert(&mut storage, "StreamB", "b", "2");

        let records = storage.stream_records("StreamB").unwrap().output;
        assert_eq!(stream_sequences(&records), vec!["2", "3"]);

        storage.reset_storage().unwrap();
        storage.create_table(table_with_sort("StreamC")).unwrap();
        append_insert(&mut storage, "StreamC", "c", "1");
        let records = storage.stream_records("StreamC").unwrap().output;
        assert_eq!(stream_sequences(&records), vec!["1"]);
    }

    #[test]
    fn ttl_and_stream_state_survive_reopen() {
        let Some(schema) = TestSchema::new() else {
            return;
        };
        {
            let mut storage = schema.open();
            storage.create_table(table_with_sort("Runtime")).unwrap();
            storage
                .set_ttl_config(
                    "Runtime",
                    TtlConfig {
                        attribute_name: "expires_at".to_string(),
                        enabled: true,
                    },
                )
                .unwrap();
            append_insert(&mut storage, "Runtime", "user#1", "1");
        }

        let storage = schema.open();
        assert_eq!(
            storage.ttl_config("Runtime").unwrap().output,
            Some(TtlConfig {
                attribute_name: "expires_at".to_string(),
                enabled: true,
            })
        );
        let records = storage.stream_records("Runtime").unwrap().output;
        assert_eq!(stream_sequences(&records), vec!["1"]);
        assert_eq!(records[0].table_name, "Runtime");
    }

    #[test]
    fn schemas_are_isolated() {
        let Some(left_schema) = TestSchema::new() else {
            return;
        };
        let Some(right_schema) = TestSchema::new() else {
            return;
        };
        let mut left = left_schema.open();
        let mut right = right_schema.open();

        left.create_table(table_with_sort("Shared")).unwrap();
        right.create_table(table_with_sort("Shared")).unwrap();
        left.set_ttl_config(
            "Shared",
            TtlConfig {
                attribute_name: "left_ttl".to_string(),
                enabled: true,
            },
        )
        .unwrap();
        right
            .set_ttl_config(
                "Shared",
                TtlConfig {
                    attribute_name: "right_ttl".to_string(),
                    enabled: false,
                },
            )
            .unwrap();

        put_named_item(&mut left, "Shared", "user#1", "1", "left");
        put_named_item(&mut right, "Shared", "user#1", "1", "right");
        append_insert(&mut left, "Shared", "left", "1");
        append_insert(&mut right, "Shared", "right", "1");

        let key = Key::new(
            AttributeValue::S("user#1".to_string()),
            Some(AttributeValue::N("1".to_string())),
        );
        assert_eq!(
            left.get_item("Shared", &key).unwrap().output.unwrap()["name"],
            AttributeValue::S("left".to_string())
        );
        assert_eq!(
            right.get_item("Shared", &key).unwrap().output.unwrap()["name"],
            AttributeValue::S("right".to_string())
        );
        assert_eq!(
            left.ttl_config("Shared")
                .unwrap()
                .output
                .unwrap()
                .attribute_name,
            "left_ttl"
        );
        assert_eq!(
            right
                .ttl_config("Shared")
                .unwrap()
                .output
                .unwrap()
                .attribute_name,
            "right_ttl"
        );
        assert_eq!(
            left.stream_records("Shared").unwrap().output[0].keys["pk"],
            AttributeValue::S("left".to_string())
        );
        assert_eq!(
            right.stream_records("Shared").unwrap().output[0].keys["pk"],
            AttributeValue::S("right".to_string())
        );
    }

    #[test]
    fn table_and_index_names_support_dynamodb_punctuation() {
        let Some(schema) = TestSchema::new() else {
            return;
        };
        let mut storage = schema.open();
        let table_name = "Table.Name_1-2";
        let index_name = "By.Email_1-2";
        storage
            .create_table(table_with_index(table_name, index_name))
            .unwrap();

        let item = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("sk", AttributeValue::S("profile".to_string())),
            ("email", AttributeValue::S("ada@example.com".to_string())),
            ("created", AttributeValue::N("1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
        ]);
        storage
            .put_item(
                table_name,
                Key::new(item["pk"].clone(), Some(item["sk"].clone())),
                item,
            )
            .unwrap();

        assert_eq!(storage.list_tables().unwrap().output, vec![table_name]);
        let page = storage
            .query(
                table_name,
                Some(index_name),
                &AttributeValue::S("ada@example.com".to_string()),
                None,
                true,
                None,
                None,
            )
            .unwrap()
            .output;
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0]["name"], AttributeValue::S("Ada".to_string()));
    }

    #[test]
    fn incompatible_schema_version_is_rejected() {
        let Some(schema) = TestSchema::new() else {
            return;
        };
        let _storage = schema.open();
        let mut client = Client::connect(&schema.url, NoTls).unwrap();
        client
            .execute(
                &format!(
                    "UPDATE {}._config SET value = '999' WHERE key = 'schema_version'",
                    quote_ident(&schema.name)
                ),
                &[],
            )
            .unwrap();

        let error = match PostgresStorage::open_with_schema(&schema.url, &schema.name) {
            Ok(_) => panic!("incompatible schema version should be rejected"),
            Err(error) => error,
        };
        assert_eq!(error.kind, ErrorKind::InternalServerError);
        assert!(
            error
                .message
                .contains("Unsupported Postgres schema version")
        );
    }

    struct TestSchema {
        url: String,
        name: String,
    }

    impl TestSchema {
        fn new() -> Option<Self> {
            let Some(url) = std::env::var("RUSTDB_POSTGRES_URL").ok() else {
                eprintln!("skipping Postgres test; RUSTDB_POSTGRES_URL is not set");
                return None;
            };
            let name = format!(
                "rustdb_test_{}_{}",
                std::process::id(),
                NEXT_TEST_SCHEMA.fetch_add(1, Ordering::SeqCst)
            );
            let schema = Self { url, name };
            schema.drop_schema();
            Some(schema)
        }

        fn open(&self) -> PostgresStorage {
            PostgresStorage::open_with_schema(&self.url, &self.name).unwrap()
        }

        fn drop_schema(&self) {
            if let Ok(mut client) = Client::connect(&self.url, NoTls) {
                let _ = client.batch_execute(&format!(
                    "DROP SCHEMA IF EXISTS {} CASCADE",
                    quote_ident(&self.name)
                ));
            }
        }
    }

    impl Drop for TestSchema {
        fn drop(&mut self) {
            self.drop_schema();
        }
    }

    fn table_with_sort(name: &str) -> TableDefinition {
        TableDefinition::active(
            name,
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::N),
            },
        )
    }

    fn table_with_index(name: &str, index_name: &str) -> TableDefinition {
        let mut table = TableDefinition::active(
            name,
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("sk".to_string()),
                sort_key_type: Some(KeyType::S),
            },
        );
        table.global_secondary_indexes = vec![SecondaryIndexDefinition {
            name: index_name.to_string(),
            kind: IndexKind::Global,
            key_schema: KeySchema {
                partition_key: "email".to_string(),
                partition_key_type: KeyType::S,
                sort_key: Some("created".to_string()),
                sort_key_type: Some(KeyType::N),
            },
            projection: IndexProjection::Include(vec!["name".to_string()]),
        }];
        table
    }

    fn put_named_item(
        storage: &mut PostgresStorage,
        table_name: &str,
        pk: &str,
        sk: &str,
        name: &str,
    ) {
        let item = item([
            ("pk", AttributeValue::S(pk.to_string())),
            ("sk", AttributeValue::N(sk.to_string())),
            ("name", AttributeValue::S(name.to_string())),
        ]);
        storage
            .put_item(
                table_name,
                Key::new(item["pk"].clone(), Some(item["sk"].clone())),
                item,
            )
            .unwrap();
    }

    fn append_insert(storage: &mut PostgresStorage, table_name: &str, pk: &str, sk: &str) {
        storage
            .append_stream_record(StreamRecordDraft {
                event_name: rustdb_protocol::StreamEventName::Insert,
                table_name: table_name.to_string(),
                keys: item([
                    ("pk", AttributeValue::S(pk.to_string())),
                    ("sk", AttributeValue::N(sk.to_string())),
                ]),
                old_image: None,
                new_image: Some(item([("name", AttributeValue::S("Ada".to_string()))])),
            })
            .unwrap();
    }

    fn stream_sequences(records: &[StreamRecord]) -> Vec<&str> {
        records
            .iter()
            .map(|record| record.sequence_number.as_str())
            .collect()
    }

    fn item(values: impl IntoIterator<Item = (&'static str, AttributeValue)>) -> AttributeMap {
        values
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect::<BTreeMap<_, _>>()
    }
}
