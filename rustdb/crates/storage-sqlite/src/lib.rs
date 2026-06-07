use std::cmp::Ordering;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, params};
use rustdb_protocol::{
    AttributeMap, AttributeValue, ErrorKind, IndexProjection, Key, KeySchema, ProtocolError,
    SecondaryIndexDefinition, TableDefinition,
};
use rustdb_storage::{OperationResult, ReadPage, SortKeyCondition, Storage, StorageResult};

const SCHEMA_VERSION: &str = "1";

pub struct SqliteStorage {
    conn: Connection,
    path: Option<PathBuf>,
}

impl SqliteStorage {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ProtocolError> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(io_error)?;
        }
        let conn = Connection::open(path).map_err(sqlite_error)?;
        Self::from_connection(conn, Some(path.to_path_buf()))
    }

    pub fn in_memory() -> Result<Self, ProtocolError> {
        let conn = Connection::open_in_memory().map_err(sqlite_error)?;
        Self::from_connection(conn, None)
    }

    pub fn reset(&mut self) -> Result<(), ProtocolError> {
        let definitions = self.table_definitions()?;
        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sqlite_error)?;
        let result = (|| {
            for definition in &definitions {
                drop_physical_tables(&self.conn, definition)?;
            }
            self.conn
                .execute("DELETE FROM _tables", [])
                .map_err(sqlite_error)?;
            Ok(())
        })();
        finish_transaction(&self.conn, result)
    }

    pub fn snapshot_to_path(&self, path: impl AsRef<Path>) -> Result<(), ProtocolError> {
        let path = path.as_ref();
        if path.exists() {
            std::fs::remove_file(path).map_err(io_error)?;
        }
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(io_error)?;
        }
        let path = path.to_string_lossy();
        self.conn
            .execute("VACUUM main INTO ?1", params![path.as_ref()])
            .map_err(sqlite_error)?;
        Ok(())
    }

    pub fn restore_from_path(&mut self, path: impl AsRef<Path>) -> Result<(), ProtocolError> {
        let db_path = self.path.clone().ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::ValidationException,
                "RestoreSnapshot requires a file-backed SQLite database",
            )
        })?;
        let snapshot_path = path.as_ref();
        let placeholder = Connection::open_in_memory().map_err(sqlite_error)?;
        let old = std::mem::replace(&mut self.conn, placeholder);
        drop(old);
        std::fs::copy(snapshot_path, &db_path).map_err(io_error)?;
        let conn = Connection::open(&db_path).map_err(sqlite_error)?;
        initialize_connection(&conn)?;
        self.conn = conn;
        Ok(())
    }

    fn from_connection(conn: Connection, path: Option<PathBuf>) -> Result<Self, ProtocolError> {
        initialize_connection(&conn)?;
        Ok(Self { conn, path })
    }

    fn table_definitions(&self) -> Result<Vec<TableDefinition>, ProtocolError> {
        let mut stmt = self
            .conn
            .prepare("SELECT metadata_json FROM _tables ORDER BY table_name")
            .map_err(sqlite_error)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_error)?;
        let mut definitions = Vec::new();
        for row in rows {
            definitions.push(decode_table_definition(&row.map_err(sqlite_error)?)?);
        }
        Ok(definitions)
    }
}

fn initialize_connection(conn: &Connection) -> Result<(), ProtocolError> {
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
             CREATE TABLE IF NOT EXISTS _config(
                 key TEXT PRIMARY KEY,
                 value TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS _tables(
                 table_name TEXT PRIMARY KEY,
                 metadata_json TEXT NOT NULL
             );",
    )
    .map_err(sqlite_error)?;
    conn.execute(
        "INSERT INTO _config(key, value)
             VALUES('schema_version', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![SCHEMA_VERSION],
    )
    .map_err(sqlite_error)?;
    Ok(())
}

impl Storage for SqliteStorage {
    fn create_table(&mut self, definition: TableDefinition) -> StorageResult<()> {
        if table_exists(&self.conn, &definition.name)? {
            return Err(ProtocolError::new(
                ErrorKind::ResourceInUseException,
                format!("Table already exists: {}", definition.name),
            ));
        }

        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sqlite_error)?;
        let result = (|| {
            create_physical_tables(&self.conn, &definition)?;
            let metadata_json = serde_json::to_string(&definition).map_err(serde_error)?;
            self.conn
                .execute(
                    "INSERT INTO _tables(table_name, metadata_json) VALUES(?1, ?2)",
                    params![definition.name, metadata_json],
                )
                .map_err(sqlite_error)?;
            Ok(OperationResult::new(()))
        })();
        finish_transaction(&self.conn, result)
    }

    fn table_metadata(&self, table_name: &str) -> StorageResult<TableDefinition> {
        let metadata_json = self
            .conn
            .query_row(
                "SELECT metadata_json FROM _tables WHERE table_name = ?1",
                params![table_name],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sqlite_error)?
            .ok_or_else(|| table_not_found(table_name))?;
        Ok(OperationResult::new(decode_table_definition(
            &metadata_json,
        )?))
    }

    fn list_tables(&self) -> StorageResult<Vec<String>> {
        let mut stmt = self
            .conn
            .prepare("SELECT table_name FROM _tables ORDER BY table_name")
            .map_err(sqlite_error)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_error)?;
        let mut table_names = Vec::new();
        for row in rows {
            table_names.push(row.map_err(sqlite_error)?);
        }
        Ok(OperationResult::new(table_names))
    }

    fn delete_table(&mut self, table_name: &str) -> StorageResult<TableDefinition> {
        let definition = self.table_metadata(table_name)?.output;
        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sqlite_error)?;
        let result = (|| {
            drop_physical_tables(&self.conn, &definition)?;
            self.conn
                .execute(
                    "DELETE FROM _tables WHERE table_name = ?1",
                    params![table_name],
                )
                .map_err(sqlite_error)?;
            Ok(OperationResult::new(definition))
        })();
        finish_transaction(&self.conn, result)
    }

    fn put_item(&mut self, table_name: &str, key: Key, item: AttributeMap) -> StorageResult<()> {
        let definition = self.table_metadata(table_name)?.output;
        let encoded_key = EncodedKey::try_from(&key)?;
        let table_sql = quote_ident(&item_table_name(table_name));
        let item_json = serde_json::to_string(&item).map_err(serde_error)?;
        let item_size = item_json.len() as i64;

        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sqlite_error)?;
        let result = (|| {
            remove_index_entries(&self.conn, &definition, &encoded_key)?;
            self.conn
                .execute(
                    &format!(
                        "INSERT INTO {table_sql}(pk, sk, item_json, item_size)
                         VALUES(?1, ?2, ?3, ?4)
                         ON CONFLICT(pk, sk) DO UPDATE SET
                         item_json = excluded.item_json,
                         item_size = excluded.item_size"
                    ),
                    params![
                        &encoded_key.partition,
                        &encoded_key.sort,
                        item_json,
                        item_size
                    ],
                )
                .map_err(sqlite_error)?;
            add_index_entries(&self.conn, &definition, &encoded_key, &item)?;
            Ok(OperationResult::new(()))
        })();
        finish_transaction(&self.conn, result)
    }

    fn get_item(&self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        let definition = self.table_metadata(table_name)?.output;
        let encoded_key = EncodedKey::try_from(key)?;
        let table_sql = quote_ident(&item_table_name(&definition.name));
        let item_json = self
            .conn
            .query_row(
                &format!("SELECT item_json FROM {table_sql} WHERE pk = ?1 AND sk = ?2"),
                params![&encoded_key.partition, &encoded_key.sort],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sqlite_error)?;
        let item = item_json.map(|value| decode_item(&value)).transpose()?;
        Ok(OperationResult::new(item))
    }

    fn delete_item(&mut self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        let definition = self.table_metadata(table_name)?.output;
        let encoded_key = EncodedKey::try_from(key)?;
        let table_sql = quote_ident(&item_table_name(&definition.name));

        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sqlite_error)?;
        let result = (|| {
            let item_json = self
                .conn
                .query_row(
                    &format!("SELECT item_json FROM {table_sql} WHERE pk = ?1 AND sk = ?2"),
                    params![&encoded_key.partition, &encoded_key.sort],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(sqlite_error)?;
            let item = item_json.map(|value| decode_item(&value)).transpose()?;
            if item.is_some() {
                remove_index_entries(&self.conn, &definition, &encoded_key)?;
                self.conn
                    .execute(
                        &format!("DELETE FROM {table_sql} WHERE pk = ?1 AND sk = ?2"),
                        params![&encoded_key.partition, &encoded_key.sort],
                    )
                    .map_err(sqlite_error)?;
            }
            Ok(OperationResult::new(item))
        })();
        finish_transaction(&self.conn, result)
    }

    fn scan(
        &self,
        table_name: &str,
        index_name: Option<&str>,
        exclusive_start_key: Option<&Key>,
        limit: Option<usize>,
    ) -> StorageResult<ReadPage> {
        let definition = self.table_metadata(table_name)?.output;
        let mut rows = match index_name {
            Some(index_name) => read_index_rows(&self.conn, &definition, index_name)?,
            None => read_base_rows(&self.conn, &definition)?,
        };
        sort_rows(&mut rows, true);
        let start = exclusive_start_key
            .map(CanonicalKey::try_from)
            .transpose()?;
        Ok(OperationResult::new(page_rows(
            &definition,
            rows,
            start.as_ref(),
            limit,
        )))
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
        let mut rows = match index_name {
            Some(index_name) => {
                read_index_partition_rows(&self.conn, &definition, index_name, &partition_bytes)?
            }
            None => read_base_partition_rows(&self.conn, &definition, &partition_bytes)?,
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
        Ok(OperationResult::new(page_rows(
            &definition,
            rows,
            start.as_ref(),
            limit,
        )))
    }

    fn reset_storage(&mut self) -> StorageResult<()> {
        self.reset()?;
        Ok(OperationResult::new(()))
    }

    fn snapshot_storage(&self, path: &Path) -> StorageResult<()> {
        self.snapshot_to_path(path)?;
        Ok(OperationResult::new(()))
    }

    fn restore_storage(&mut self, path: &Path) -> StorageResult<()> {
        self.restore_from_path(path)?;
        Ok(OperationResult::new(()))
    }
}

fn table_exists(conn: &Connection, table_name: &str) -> Result<bool, ProtocolError> {
    conn.query_row(
        "SELECT 1 FROM _tables WHERE table_name = ?1",
        params![table_name],
        |_| Ok(()),
    )
    .optional()
    .map(|value| value.is_some())
    .map_err(sqlite_error)
}

fn create_physical_tables(
    conn: &Connection,
    definition: &TableDefinition,
) -> Result<(), ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    conn.execute_batch(&format!(
        "CREATE TABLE {table_sql}(
             pk BLOB NOT NULL,
             sk BLOB NOT NULL,
             item_json TEXT NOT NULL,
             item_size INTEGER NOT NULL,
             PRIMARY KEY(pk, sk)
         );"
    ))
    .map_err(sqlite_error)?;

    for index in definition.secondary_indexes() {
        let index_sql = quote_ident(&index_table_name(&definition.name, &index.name));
        let base_index_sql = quote_ident(&format!(
            "{}__base",
            index_table_name(&definition.name, &index.name)
        ));
        conn.execute_batch(&format!(
            "CREATE TABLE {index_sql}(
                 gsi_pk BLOB NOT NULL,
                 gsi_sk BLOB NOT NULL,
                 base_pk BLOB NOT NULL,
                 base_sk BLOB NOT NULL,
                 projection_json TEXT NOT NULL,
                 PRIMARY KEY(gsi_pk, gsi_sk, base_pk, base_sk)
             );
             CREATE INDEX {base_index_sql} ON {index_sql}(base_pk, base_sk);"
        ))
        .map_err(sqlite_error)?;
    }
    Ok(())
}

fn drop_physical_tables(
    conn: &Connection,
    definition: &TableDefinition,
) -> Result<(), ProtocolError> {
    for index in definition.secondary_indexes() {
        let index_sql = quote_ident(&index_table_name(&definition.name, &index.name));
        conn.execute_batch(&format!("DROP TABLE IF EXISTS {index_sql};"))
            .map_err(sqlite_error)?;
    }
    let table_sql = quote_ident(&item_table_name(&definition.name));
    conn.execute_batch(&format!("DROP TABLE IF EXISTS {table_sql};"))
        .map_err(sqlite_error)?;
    Ok(())
}

fn add_index_entries(
    conn: &Connection,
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
        let index_sql = quote_ident(&index_table_name(&definition.name, &index.name));
        conn.execute(
            &format!(
                "INSERT OR REPLACE INTO {index_sql}
                 (gsi_pk, gsi_sk, base_pk, base_sk, projection_json)
                 VALUES(?1, ?2, ?3, ?4, ?5)"
            ),
            params![
                &encoded_index_key.partition,
                &encoded_index_key.sort,
                &base_key.partition,
                &base_key.sort,
                projection_json
            ],
        )
        .map_err(sqlite_error)?;
    }
    Ok(())
}

fn remove_index_entries(
    conn: &Connection,
    definition: &TableDefinition,
    base_key: &EncodedKey,
) -> Result<(), ProtocolError> {
    for index in definition.secondary_indexes() {
        let index_sql = quote_ident(&index_table_name(&definition.name, &index.name));
        conn.execute(
            &format!("DELETE FROM {index_sql} WHERE base_pk = ?1 AND base_sk = ?2"),
            params![&base_key.partition, &base_key.sort],
        )
        .map_err(sqlite_error)?;
    }
    Ok(())
}

fn read_base_rows(
    conn: &Connection,
    definition: &TableDefinition,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    let mut stmt = conn
        .prepare(&format!("SELECT item_json FROM {table_sql}"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sqlite_error)?;
    let mut values = Vec::new();
    for row in rows {
        let item = decode_item(&row.map_err(sqlite_error)?)?;
        let base_key = key_from_item(&definition.key_schema, &item)?;
        values.push(StoredRow {
            base_order: CanonicalKey::try_from(&base_key)?,
            order_key: CanonicalKey::try_from(&base_key)?,
            base_key,
            item,
        });
    }
    Ok(values)
}

fn read_base_partition_rows(
    conn: &Connection,
    definition: &TableDefinition,
    partition: &[u8],
) -> Result<Vec<StoredRow>, ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    let mut stmt = conn
        .prepare(&format!("SELECT item_json FROM {table_sql} WHERE pk = ?1"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map(params![partition], |row| row.get::<_, String>(0))
        .map_err(sqlite_error)?;
    let mut values = Vec::new();
    for row in rows {
        let item = decode_item(&row.map_err(sqlite_error)?)?;
        let base_key = key_from_item(&definition.key_schema, &item)?;
        values.push(StoredRow {
            base_order: CanonicalKey::try_from(&base_key)?,
            order_key: CanonicalKey::try_from(&base_key)?,
            base_key,
            item,
        });
    }
    Ok(values)
}

fn read_index_rows(
    conn: &Connection,
    definition: &TableDefinition,
    index_name: &str,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let index = definition
        .secondary_index(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    let index_sql = quote_ident(&index_table_name(&definition.name, index_name));
    let mut stmt = conn
        .prepare(&format!("SELECT projection_json FROM {index_sql}"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sqlite_error)?;
    index_rows_from_json(definition, index, rows)
}

fn read_index_partition_rows(
    conn: &Connection,
    definition: &TableDefinition,
    index_name: &str,
    partition: &[u8],
) -> Result<Vec<StoredRow>, ProtocolError> {
    let index = definition
        .secondary_index(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    let index_sql = quote_ident(&index_table_name(&definition.name, index_name));
    let mut stmt = conn
        .prepare(&format!(
            "SELECT projection_json FROM {index_sql} WHERE gsi_pk = ?1"
        ))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map(params![partition], |row| row.get::<_, String>(0))
        .map_err(sqlite_error)?;
    index_rows_from_json(definition, index, rows)
}

fn index_rows_from_json(
    definition: &TableDefinition,
    index: &SecondaryIndexDefinition,
    rows: impl Iterator<Item = rusqlite::Result<String>>,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let mut values = Vec::new();
    for row in rows {
        let item = decode_item(&row.map_err(sqlite_error)?)?;
        let base_key = key_from_item(&definition.key_schema, &item)?;
        let order_key = key_from_item(&index.key_schema, &item)?;
        values.push(StoredRow {
            base_order: CanonicalKey::try_from(&base_key)?,
            order_key: CanonicalKey::try_from(&order_key)?,
            base_key,
            item,
        });
    }
    Ok(values)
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
    N(CanonicalNumber),
    B(Vec<u8>),
}

impl TryFrom<&AttributeValue> for CanonicalAttribute {
    type Error = ProtocolError;

    fn try_from(value: &AttributeValue) -> Result<Self, Self::Error> {
        match value {
            AttributeValue::S(value) => Ok(Self::S(value.clone())),
            AttributeValue::N(value) => Ok(Self::N(CanonicalNumber::parse(value)?)),
            AttributeValue::B(value) => Ok(Self::B(value.clone())),
            _ => Err(invalid_key_type()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CanonicalNumber {
    sign: i8,
    int: String,
    frac: String,
}

impl CanonicalNumber {
    fn parse(value: &str) -> Result<Self, ProtocolError> {
        let value = value.trim();
        let (negative, value) = match value.strip_prefix('-') {
            Some(value) => (true, value),
            None => (false, value.strip_prefix('+').unwrap_or(value)),
        };
        let (mantissa, exponent) = match value.find(['e', 'E']) {
            Some(index) => {
                let exponent = value[index + 1..]
                    .parse::<i64>()
                    .map_err(|_| invalid_key_type())?;
                (&value[..index], exponent)
            }
            None => (value, 0),
        };
        let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = format!("{whole}{frac}");
        if digits.is_empty() || !digits.chars().all(|ch| ch.is_ascii_digit()) {
            return Err(invalid_key_type());
        }
        if digits.chars().all(|ch| ch == '0') {
            return Ok(Self {
                sign: 0,
                int: "0".to_string(),
                frac: String::new(),
            });
        }

        let decimal_pos = whole.len() as i64 + exponent;
        let (mut int, mut frac) = if decimal_pos <= 0 {
            (
                "0".to_string(),
                format!("{}{}", "0".repeat((-decimal_pos) as usize), digits),
            )
        } else if decimal_pos as usize >= digits.len() {
            (
                format!(
                    "{}{}",
                    digits,
                    "0".repeat(decimal_pos as usize - digits.len())
                ),
                String::new(),
            )
        } else {
            let index = decimal_pos as usize;
            (digits[..index].to_string(), digits[index..].to_string())
        };

        int = int.trim_start_matches('0').to_string();
        if int.is_empty() {
            int = "0".to_string();
        }
        while frac.ends_with('0') {
            frac.pop();
        }

        let sign = if int == "0" && frac.is_empty() {
            0
        } else if negative {
            -1
        } else {
            1
        };

        Ok(Self { sign, int, frac })
    }

    fn normalized(&self) -> String {
        format!("{}:{}:{}", self.sign, self.int, self.frac)
    }

    fn cmp_abs(&self, other: &Self) -> Ordering {
        self.int
            .len()
            .cmp(&other.int.len())
            .then_with(|| self.int.cmp(&other.int))
            .then_with(|| {
                let max_len = self.frac.len().max(other.frac.len());
                let mut left = self.frac.clone();
                let mut right = other.frac.clone();
                left.extend(std::iter::repeat_n('0', max_len - left.len()));
                right.extend(std::iter::repeat_n('0', max_len - right.len()));
                left.cmp(&right)
            })
    }
}

impl Ord for CanonicalNumber {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.sign.cmp(&other.sign) {
            Ordering::Equal if self.sign < 0 => other.cmp_abs(self),
            Ordering::Equal => self.cmp_abs(other),
            ordering => ordering,
        }
    }
}

impl PartialOrd for CanonicalNumber {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn item_table_name(table_name: &str) -> String {
    format!("rustdb_table_{}", hex(table_name.as_bytes()))
}

fn index_table_name(table_name: &str, index_name: &str) -> String {
    format!(
        "{}__gsi__{}",
        item_table_name(table_name),
        hex(index_name.as_bytes())
    )
}

fn quote_ident(identifier: &str) -> String {
    format!("\"{identifier}\"")
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    output
}

fn decode_table_definition(value: &str) -> Result<TableDefinition, ProtocolError> {
    serde_json::from_str(value).map_err(serde_error)
}

fn decode_item(value: &str) -> Result<AttributeMap, ProtocolError> {
    serde_json::from_str(value).map_err(serde_error)
}

fn finish_transaction<T>(
    conn: &Connection,
    result: Result<T, ProtocolError>,
) -> Result<T, ProtocolError> {
    match result {
        Ok(value) => {
            conn.execute_batch("COMMIT").map_err(sqlite_error)?;
            Ok(value)
        }
        Err(error) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(error)
        }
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

fn sqlite_error(error: rusqlite::Error) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("SQLite error: {error}"),
    )
}

fn serde_error(error: serde_json::Error) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("JSON error: {error}"),
    )
}

fn io_error(error: std::io::Error) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("I/O error: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    #[test]
    fn storage_trait_contract() {
        let mut storage = SqliteStorage::in_memory().unwrap();
        rustdb_storage::test_support::run_storage_contract(&mut storage);
    }

    #[test]
    fn persists_across_reopen() {
        let path = temp_path("persist");
        {
            let mut storage = SqliteStorage::open(&path).unwrap();
            let definition = table("Users");
            storage.create_table(definition).unwrap();
            let item = item("user#1", "Ada");
            storage
                .put_item(
                    "Users",
                    Key::new(AttributeValue::S("user#1".to_string()), None),
                    item,
                )
                .unwrap();
        }

        let storage = SqliteStorage::open(&path).unwrap();
        let item = storage
            .get_item(
                "Users",
                &Key::new(AttributeValue::S("user#1".to_string()), None),
            )
            .unwrap()
            .output
            .unwrap();
        assert_eq!(item["name"], AttributeValue::S("Ada".to_string()));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn reset_removes_tables_and_snapshot_preserves_state() {
        let source = temp_path("source");
        let snapshot = temp_path("snapshot");
        let mut storage = SqliteStorage::open(&source).unwrap();
        storage.create_table(table("Users")).unwrap();
        storage
            .put_item(
                "Users",
                Key::new(AttributeValue::S("user#1".to_string()), None),
                item("user#1", "Ada"),
            )
            .unwrap();

        storage.snapshot_to_path(&snapshot).unwrap();
        let snapshot_storage = SqliteStorage::open(&snapshot).unwrap();
        assert!(snapshot_storage.table_metadata("Users").is_ok());
        assert!(
            snapshot_storage
                .get_item(
                    "Users",
                    &Key::new(AttributeValue::S("user#1".to_string()), None)
                )
                .unwrap()
                .output
                .is_some()
        );

        storage.reset().unwrap();
        assert_eq!(storage.list_tables().unwrap().output, Vec::<String>::new());
        assert!(storage.table_metadata("Users").is_err());

        storage.restore_from_path(&snapshot).unwrap();
        assert!(storage.table_metadata("Users").is_ok());
        assert!(
            storage
                .get_item(
                    "Users",
                    &Key::new(AttributeValue::S("user#1".to_string()), None)
                )
                .unwrap()
                .output
                .is_some()
        );

        let _ = std::fs::remove_file(source);
        let _ = std::fs::remove_file(snapshot);
    }

    fn table(name: &str) -> TableDefinition {
        TableDefinition::active(
            name,
            KeySchema {
                partition_key: "pk".to_string(),
                partition_key_type: rustdb_protocol::KeyType::S,
                sort_key: None,
                sort_key_type: None,
            },
        )
    }

    fn item(pk: &str, name: &str) -> AttributeMap {
        [
            ("pk".to_string(), AttributeValue::S(pk.to_string())),
            ("name".to_string(), AttributeValue::S(name.to_string())),
        ]
        .into_iter()
        .collect()
    }

    fn temp_path(name: &str) -> std::path::PathBuf {
        let id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("rustdb-{name}-{}-{id}.sqlite", std::process::id()))
    }
}
