use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use rustdb_checksum::crc32c;
use rustdb_crypto::{EncryptionProvider, PayloadCrypto};
use rustdb_protocol::{
    AttributeMap, AttributeValue, DynamoNumber, ErrorKind, IndexProjection, Key, KeySchema,
    ProtocolError, SecondaryIndexDefinition, TableDefinition,
};
use rustdb_storage::{
    OperationResult, ReadPage, SortKeyCondition, Storage, StorageResult, read_capacity,
    write_capacity,
};

const SCHEMA_VERSION: &str = "1";
const ENCRYPTION_CONFIG_KEY: &str = "payload_encryption";
const ENCRYPTION_CHECK_CONFIG_KEY: &str = "payload_encryption_check";
const ENCRYPTION_CHECK_AAD: &[u8] = b"rustdb:v1:sqlite:encryption-check";
const ENCRYPTION_CHECK_PLAINTEXT: &[u8] = b"rustdb-sqlite-payload-encryption-v1";
const ROW_CHECKSUM_CONFIG_KEY: &str = "row_checksum";
const ROW_CHECKSUM_CRC32C: &str = "crc32c";
const SNAPSHOT_FORMAT: &str = "rustdb-snapshot-v1";

pub struct SqliteStorage {
    conn: Connection,
    path: Option<PathBuf>,
    crypto: PayloadCrypto,
    row_checksums: RowChecksumMode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChecksumMigrationReport {
    pub db_path: PathBuf,
    pub backup_path: PathBuf,
    pub tables: usize,
    pub base_rows: usize,
    pub index_rows: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChecksumStatusReport {
    pub db_path: PathBuf,
    pub row_checksums: String,
    pub tables: usize,
    pub base_rows: usize,
    pub index_rows: usize,
    pub has_checksum_columns: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChecksumVerifyReport {
    pub db_path: PathBuf,
    pub row_checksums: String,
    pub tables: usize,
    pub base_rows_verified: usize,
    pub index_rows_verified: usize,
    pub mismatches: Vec<RowChecksumMismatch>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChecksumMismatch {
    pub table: String,
    pub index: Option<String>,
    pub kind: String,
    pub column: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotVerifyReport {
    pub path: PathBuf,
    pub manifest: PathBuf,
    pub format: String,
    pub size_bytes: u64,
    pub crc32c: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowChecksumMode {
    Disabled,
    Crc32c,
}

impl RowChecksumMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "none",
            Self::Crc32c => ROW_CHECKSUM_CRC32C,
        }
    }

    fn config_value(self) -> Option<&'static str> {
        match self {
            Self::Disabled => None,
            Self::Crc32c => Some(ROW_CHECKSUM_CRC32C),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SqliteStorageOptions {
    crypto: PayloadCrypto,
    row_checksums: RowChecksumMode,
}

impl Default for SqliteStorageOptions {
    fn default() -> Self {
        Self {
            crypto: PayloadCrypto::plain(),
            row_checksums: RowChecksumMode::Disabled,
        }
    }
}

impl SqliteStorageOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_crypto(mut self, crypto: PayloadCrypto) -> Self {
        self.crypto = crypto;
        self
    }

    pub fn with_row_checksums(mut self, row_checksums: RowChecksumMode) -> Self {
        self.row_checksums = row_checksums;
        self
    }
}

impl SqliteStorage {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ProtocolError> {
        Self::open_with_options(path, SqliteStorageOptions::default())
    }

    pub fn open_encrypted(
        path: impl AsRef<Path>,
        crypto: PayloadCrypto,
    ) -> Result<Self, ProtocolError> {
        Self::open_with_options(path, SqliteStorageOptions::default().with_crypto(crypto))
    }

    pub fn open_with_options(
        path: impl AsRef<Path>,
        options: SqliteStorageOptions,
    ) -> Result<Self, ProtocolError> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(io_error)?;
        }
        let conn = Connection::open(path).map_err(sqlite_error)?;
        Self::from_connection(conn, Some(path.to_path_buf()), options)
    }

    pub fn in_memory() -> Result<Self, ProtocolError> {
        Self::in_memory_with_options(SqliteStorageOptions::default())
    }

    pub fn in_memory_encrypted(crypto: PayloadCrypto) -> Result<Self, ProtocolError> {
        Self::in_memory_with_options(SqliteStorageOptions::default().with_crypto(crypto))
    }

    pub fn in_memory_with_options(options: SqliteStorageOptions) -> Result<Self, ProtocolError> {
        let conn = Connection::open_in_memory().map_err(sqlite_error)?;
        Self::from_connection(conn, None, options)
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
        let path_param = path.to_string_lossy();
        self.conn
            .execute("VACUUM main INTO ?1", params![path_param.as_ref()])
            .map_err(sqlite_error)?;
        write_snapshot_manifest(path)?;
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
        validate_snapshot_manifest(snapshot_path)?;
        let placeholder = Connection::open_in_memory().map_err(sqlite_error)?;
        let old = std::mem::replace(&mut self.conn, placeholder);
        drop(old);
        std::fs::copy(snapshot_path, &db_path).map_err(io_error)?;
        let conn = Connection::open(&db_path).map_err(sqlite_error)?;
        initialize_connection(&conn)?;
        validate_encryption_config(&conn, &self.crypto)?;
        validate_row_checksum_config(&conn, self.row_checksums)?;
        self.conn = conn;
        Ok(())
    }

    fn from_connection(
        conn: Connection,
        path: Option<PathBuf>,
        options: SqliteStorageOptions,
    ) -> Result<Self, ProtocolError> {
        initialize_connection(&conn)?;
        validate_encryption_config(&conn, &options.crypto)?;
        validate_row_checksum_config(&conn, options.row_checksums)?;
        Ok(Self {
            conn,
            path,
            crypto: options.crypto,
            row_checksums: options.row_checksums,
        })
    }

    fn table_definitions(&self) -> Result<Vec<TableDefinition>, ProtocolError> {
        table_definitions_from_connection(&self.conn)
    }
}

pub fn enable_row_checksums(
    db_path: impl AsRef<Path>,
    backup_path: impl AsRef<Path>,
) -> Result<RowChecksumMigrationReport, ProtocolError> {
    let db_path = db_path.as_ref();
    let backup_path = backup_path.as_ref();
    if !db_path.exists() {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("SQLite database does not exist: {}", db_path.display()),
        ));
    }
    if backup_path.exists() {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Backup path already exists: {}", backup_path.display()),
        ));
    }
    if let Some(parent) = backup_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent).map_err(io_error)?;
    }
    std::fs::copy(db_path, backup_path).map_err(io_error)?;

    let conn = Connection::open(db_path).map_err(sqlite_error)?;
    initialize_connection(&conn)?;
    match config_value(&conn, ROW_CHECKSUM_CONFIG_KEY)?.as_deref() {
        None => {}
        Some(ROW_CHECKSUM_CRC32C) => {
            return Err(ProtocolError::new(
                ErrorKind::ValidationException,
                "SQLite row checksums are already enabled",
            ));
        }
        Some(value) => {
            return Err(ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Unsupported SQLite row checksum mode: {value}"),
            ));
        }
    }

    let definitions = table_definitions_from_connection(&conn)?;
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(sqlite_error)?;
    let result = (|| {
        let mut base_rows = 0;
        let mut index_rows = 0;
        for definition in &definitions {
            base_rows += migrate_base_row_checksums(&conn, definition)?;
            for index in definition.secondary_indexes() {
                index_rows += migrate_index_row_checksums(&conn, definition, &index.name)?;
            }
        }
        set_config_value(&conn, ROW_CHECKSUM_CONFIG_KEY, ROW_CHECKSUM_CRC32C)?;
        verify_migrated_row_checksums(&conn, &definitions)?;
        Ok((base_rows, index_rows))
    })();
    let (base_rows, index_rows) = finish_transaction(&conn, result)?;

    Ok(RowChecksumMigrationReport {
        db_path: db_path.to_path_buf(),
        backup_path: backup_path.to_path_buf(),
        tables: definitions.len(),
        base_rows,
        index_rows,
    })
}

pub fn row_checksum_status(
    db_path: impl AsRef<Path>,
) -> Result<RowChecksumStatusReport, ProtocolError> {
    let db_path = db_path.as_ref();
    let conn = open_readonly_database(db_path)?;
    let definitions = table_definitions_from_connection(&conn)?;
    let row_checksums = configured_row_checksum_mode(&conn)?;
    let (base_rows, index_rows, has_checksum_columns) =
        inspect_row_checksum_tables(&conn, &definitions)?;

    Ok(RowChecksumStatusReport {
        db_path: db_path.to_path_buf(),
        row_checksums: row_checksums.as_str().to_string(),
        tables: definitions.len(),
        base_rows,
        index_rows,
        has_checksum_columns,
    })
}

pub fn verify_row_checksums(
    db_path: impl AsRef<Path>,
) -> Result<RowChecksumVerifyReport, ProtocolError> {
    let db_path = db_path.as_ref();
    let conn = open_readonly_database(db_path)?;
    let definitions = table_definitions_from_connection(&conn)?;
    let row_checksums = configured_row_checksum_mode(&conn)?;
    let mut report = RowChecksumVerifyReport {
        db_path: db_path.to_path_buf(),
        row_checksums: row_checksums.as_str().to_string(),
        tables: definitions.len(),
        base_rows_verified: 0,
        index_rows_verified: 0,
        mismatches: Vec::new(),
    };

    if row_checksums == RowChecksumMode::Disabled {
        return Ok(report);
    }

    for definition in &definitions {
        verify_base_row_checksums_collect(&conn, definition, &mut report)?;
        for index in definition.secondary_indexes() {
            verify_index_row_checksums_collect(&conn, definition, &index.name, &mut report)?;
        }
    }

    Ok(report)
}

pub fn ensure_database_can_be_migrated_exclusively(
    db_path: impl AsRef<Path>,
) -> Result<(), ProtocolError> {
    let conn = Connection::open(db_path.as_ref()).map_err(sqlite_error)?;
    conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;")
        .map_err(sqlite_error)
}

pub fn verify_snapshot(path: impl AsRef<Path>) -> Result<SnapshotVerifyReport, ProtocolError> {
    verify_snapshot_manifest(path.as_ref(), true)?
        .ok_or_else(|| invalid_snapshot_manifest("missing manifest"))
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

fn table_definitions_from_connection(
    conn: &Connection,
) -> Result<Vec<TableDefinition>, ProtocolError> {
    let mut stmt = conn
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

fn open_readonly_database(path: &Path) -> Result<Connection, ProtocolError> {
    if !path.exists() {
        return Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("SQLite database does not exist: {}", path.display()),
        ));
    }
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sqlite_error)
}

fn configured_row_checksum_mode(conn: &Connection) -> Result<RowChecksumMode, ProtocolError> {
    match config_value(conn, ROW_CHECKSUM_CONFIG_KEY)?.as_deref() {
        None => Ok(RowChecksumMode::Disabled),
        Some(ROW_CHECKSUM_CRC32C) => Ok(RowChecksumMode::Crc32c),
        Some(value) => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Unsupported SQLite row checksum mode: {value}"),
        )),
    }
}

fn inspect_row_checksum_tables(
    conn: &Connection,
    definitions: &[TableDefinition],
) -> Result<(usize, usize, bool), ProtocolError> {
    let mut base_rows = 0;
    let mut index_rows = 0;
    let mut checksum_table_count = 0;
    let mut checksum_column_count = 0;

    for definition in definitions {
        checksum_table_count += 1;
        let table_name = item_table_name(&definition.name);
        base_rows += count_rows(conn, &table_name)?;
        if column_exists(conn, &table_name, "item_crc32c")? {
            checksum_column_count += 1;
        }

        for index in definition.secondary_indexes() {
            checksum_table_count += 1;
            let index_table = index_table_name(&definition.name, &index.name);
            index_rows += count_rows(conn, &index_table)?;
            if column_exists(conn, &index_table, "projection_crc32c")? {
                checksum_column_count += 1;
            }
        }
    }

    Ok((
        base_rows,
        index_rows,
        checksum_table_count > 0 && checksum_table_count == checksum_column_count,
    ))
}

fn count_rows(conn: &Connection, table_name: &str) -> Result<usize, ProtocolError> {
    let table_sql = quote_ident(table_name);
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM {table_sql}"), [], |row| {
            row.get(0)
        })
        .map_err(sqlite_error)?;
    Ok(count.max(0) as usize)
}

fn column_exists(
    conn: &Connection,
    table_name: &str,
    column_name: &str,
) -> Result<bool, ProtocolError> {
    let table_sql = quote_ident(table_name);
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table_sql})"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(sqlite_error)?;
    for row in rows {
        if row.map_err(sqlite_error)? == column_name {
            return Ok(true);
        }
    }
    Ok(false)
}

fn validate_encryption_config(
    conn: &Connection,
    crypto: &PayloadCrypto,
) -> Result<(), ProtocolError> {
    let configured = config_value(conn, ENCRYPTION_CONFIG_KEY)?;
    match (configured.as_deref(), crypto.algorithm_name()) {
        (None, None) => Ok(()),
        (None, Some(algorithm)) => {
            if has_user_tables(conn)? {
                return Err(ProtocolError::new(
                    ErrorKind::ValidationException,
                    "Cannot enable SQLite payload encryption for an existing plaintext database",
                ));
            }
            set_config_value(conn, ENCRYPTION_CONFIG_KEY, algorithm)?;
            let check = crypto
                .encrypt(ENCRYPTION_CHECK_AAD, ENCRYPTION_CHECK_PLAINTEXT)
                .map_err(crypto_error)?;
            let check = String::from_utf8(check).map_err(utf8_error)?;
            set_config_value(conn, ENCRYPTION_CHECK_CONFIG_KEY, &check)
        }
        (Some(_), None) => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            "SQLite database requires a RustDB encryption key",
        )),
        (Some(configured), Some(algorithm)) if configured == algorithm => {
            let check = config_value(conn, ENCRYPTION_CHECK_CONFIG_KEY)?.ok_or_else(|| {
                ProtocolError::new(
                    ErrorKind::ValidationException,
                    "SQLite database is missing its encryption verification record",
                )
            })?;
            let plaintext = crypto
                .decrypt(ENCRYPTION_CHECK_AAD, check.as_bytes())
                .map_err(crypto_error)?;
            if plaintext == ENCRYPTION_CHECK_PLAINTEXT {
                Ok(())
            } else {
                Err(ProtocolError::new(
                    ErrorKind::ValidationException,
                    "SQLite database encryption verification failed",
                ))
            }
        }
        (Some(configured), Some(algorithm)) => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!(
                "SQLite database uses {configured} payload encryption, but configured key uses {algorithm}"
            ),
        )),
    }
}

fn validate_row_checksum_config(
    conn: &Connection,
    row_checksums: RowChecksumMode,
) -> Result<(), ProtocolError> {
    let configured = config_value(conn, ROW_CHECKSUM_CONFIG_KEY)?;
    match (configured.as_deref(), row_checksums.config_value()) {
        (None, None) => Ok(()),
        (None, Some(value)) => {
            if has_user_tables(conn)? {
                return Err(ProtocolError::new(
                    ErrorKind::ValidationException,
                    "Cannot enable SQLite row checksums for an existing database with tables",
                ));
            }
            set_config_value(conn, ROW_CHECKSUM_CONFIG_KEY, value)
        }
        (Some(configured), Some(value)) if configured == value => Ok(()),
        (Some(configured), None) => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!("SQLite database requires row checksum mode {configured}"),
        )),
        (Some(configured), Some(value)) => Err(ProtocolError::new(
            ErrorKind::ValidationException,
            format!(
                "SQLite database uses {configured} row checksums, but configured mode is {value}"
            ),
        )),
    }
}

fn config_value(conn: &Connection, key: &str) -> Result<Option<String>, ProtocolError> {
    conn.query_row(
        "SELECT value FROM _config WHERE key = ?1",
        params![key],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sqlite_error)
}

fn set_config_value(conn: &Connection, key: &str, value: &str) -> Result<(), ProtocolError> {
    conn.execute(
        "INSERT INTO _config(key, value)
         VALUES(?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )
    .map(|_| ())
    .map_err(sqlite_error)
}

fn has_user_tables(conn: &Connection) -> Result<bool, ProtocolError> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM _tables)", [], |row| {
        row.get::<_, bool>(0)
    })
    .map_err(sqlite_error)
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
            create_physical_tables(&self.conn, &definition, self.row_checksums)?;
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
        let item_json = encode_item_payload(&self.crypto, table_name, &encoded_key, &item)?;
        let item_checksum = checksum_value(self.row_checksums, &item_json);
        let item_size = serde_json::to_string(&item).map_err(serde_error)?.len() as i64;
        let consumed_capacity = write_capacity(table_name, Some(&item));

        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sqlite_error)?;
        let result = (|| {
            remove_index_entries(&self.conn, &definition, &encoded_key)?;
            if let Some(item_checksum) = item_checksum {
                self.conn
                    .execute(
                        &format!(
                            "INSERT INTO {table_sql}(pk, sk, item_json, item_size, item_crc32c)
                             VALUES(?1, ?2, ?3, ?4, ?5)
                             ON CONFLICT(pk, sk) DO UPDATE SET
                             item_json = excluded.item_json,
                             item_size = excluded.item_size,
                             item_crc32c = excluded.item_crc32c"
                        ),
                        params![
                            &encoded_key.partition,
                            &encoded_key.sort,
                            item_json,
                            item_size,
                            item_checksum
                        ],
                    )
                    .map_err(sqlite_error)?;
            } else {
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
            }
            add_index_entries(
                &self.conn,
                &definition,
                &encoded_key,
                &item,
                &self.crypto,
                self.row_checksums,
            )?;
            Ok(OperationResult::with_capacity((), consumed_capacity))
        })();
        finish_transaction(&self.conn, result)
    }

    fn get_item(&self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        let definition = self.table_metadata(table_name)?.output;
        let encoded_key = EncodedKey::try_from(key)?;
        let table_sql = quote_ident(&item_table_name(&definition.name));
        let select = base_payload_select(self.row_checksums);
        let item_row = self
            .conn
            .query_row(
                &format!("SELECT {select} FROM {table_sql} WHERE pk = ?1 AND sk = ?2"),
                params![&encoded_key.partition, &encoded_key.sort],
                |row| read_payload_row(row, self.row_checksums),
            )
            .optional()
            .map_err(sqlite_error)?;
        let item = item_row
            .map(|row| {
                verify_payload_checksum(self.row_checksums, "item_json", &row.payload, row.crc32c)?;
                decode_item_payload(&self.crypto, table_name, &row.encoded_key, &row.payload)
            })
            .transpose()?;
        let consumed_capacity = read_capacity(table_name, item.as_slice());
        Ok(OperationResult::with_capacity(item, consumed_capacity))
    }

    fn delete_item(&mut self, table_name: &str, key: &Key) -> StorageResult<Option<AttributeMap>> {
        let definition = self.table_metadata(table_name)?.output;
        let encoded_key = EncodedKey::try_from(key)?;
        let table_sql = quote_ident(&item_table_name(&definition.name));

        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(sqlite_error)?;
        let result = (|| {
            let select = base_payload_select(self.row_checksums);
            let item_row = self
                .conn
                .query_row(
                    &format!("SELECT {select} FROM {table_sql} WHERE pk = ?1 AND sk = ?2"),
                    params![&encoded_key.partition, &encoded_key.sort],
                    |row| read_payload_row(row, self.row_checksums),
                )
                .optional()
                .map_err(sqlite_error)?;
            let item = item_row
                .map(|row| {
                    verify_payload_checksum(
                        self.row_checksums,
                        "item_json",
                        &row.payload,
                        row.crc32c,
                    )?;
                    decode_item_payload(&self.crypto, table_name, &row.encoded_key, &row.payload)
                })
                .transpose()?;
            let consumed_capacity = write_capacity(table_name, item.as_ref());
            if item.is_some() {
                remove_index_entries(&self.conn, &definition, &encoded_key)?;
                self.conn
                    .execute(
                        &format!("DELETE FROM {table_sql} WHERE pk = ?1 AND sk = ?2"),
                        params![&encoded_key.partition, &encoded_key.sort],
                    )
                    .map_err(sqlite_error)?;
            }
            Ok(OperationResult::with_capacity(item, consumed_capacity))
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
            Some(index_name) => read_index_rows(
                &self.conn,
                &definition,
                index_name,
                &self.crypto,
                self.row_checksums,
            )?,
            None => read_base_rows(&self.conn, &definition, &self.crypto, self.row_checksums)?,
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
        let mut rows = match index_name {
            Some(index_name) => read_index_partition_rows(
                &self.conn,
                &definition,
                index_name,
                &partition_bytes,
                &self.crypto,
                self.row_checksums,
            )?,
            None => read_base_partition_rows(
                &self.conn,
                &definition,
                &partition_bytes,
                &self.crypto,
                self.row_checksums,
            )?,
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
    row_checksums: RowChecksumMode,
) -> Result<(), ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    let item_checksum_column = match row_checksums {
        RowChecksumMode::Disabled => "",
        RowChecksumMode::Crc32c => {
            ",
             item_crc32c INTEGER NOT NULL"
        }
    };
    conn.execute_batch(&format!(
        "CREATE TABLE {table_sql}(
             pk BLOB NOT NULL,
             sk BLOB NOT NULL,
             item_json TEXT NOT NULL,
             item_size INTEGER NOT NULL{item_checksum_column},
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
        let projection_checksum_column = match row_checksums {
            RowChecksumMode::Disabled => "",
            RowChecksumMode::Crc32c => {
                ",
                 projection_crc32c INTEGER NOT NULL"
            }
        };
        conn.execute_batch(&format!(
            "CREATE TABLE {index_sql}(
                 gsi_pk BLOB NOT NULL,
                 gsi_sk BLOB NOT NULL,
                 base_pk BLOB NOT NULL,
                 base_sk BLOB NOT NULL,
                 projection_json TEXT NOT NULL{projection_checksum_column},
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

fn migrate_base_row_checksums(
    conn: &Connection,
    definition: &TableDefinition,
) -> Result<usize, ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    conn.execute(
        &format!("ALTER TABLE {table_sql} ADD COLUMN item_crc32c INTEGER"),
        [],
    )
    .map_err(sqlite_error)?;

    let mut stmt = conn
        .prepare(&format!("SELECT pk, sk, item_json FROM {table_sql}"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sqlite_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sqlite_error)?;
    drop(stmt);

    for (pk, sk, payload) in &rows {
        conn.execute(
            &format!("UPDATE {table_sql} SET item_crc32c = ?1 WHERE pk = ?2 AND sk = ?3"),
            params![i64::from(crc32c(payload.as_bytes())), pk, sk],
        )
        .map_err(sqlite_error)?;
    }
    Ok(rows.len())
}

fn migrate_index_row_checksums(
    conn: &Connection,
    definition: &TableDefinition,
    index_name: &str,
) -> Result<usize, ProtocolError> {
    let index_sql = quote_ident(&index_table_name(&definition.name, index_name));
    conn.execute(
        &format!("ALTER TABLE {index_sql} ADD COLUMN projection_crc32c INTEGER"),
        [],
    )
    .map_err(sqlite_error)?;

    let mut stmt = conn
        .prepare(&format!(
            "SELECT gsi_pk, gsi_sk, base_pk, base_sk, projection_json FROM {index_sql}"
        ))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, Vec<u8>>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .map_err(sqlite_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sqlite_error)?;
    drop(stmt);

    for (gsi_pk, gsi_sk, base_pk, base_sk, payload) in &rows {
        conn.execute(
            &format!(
                "UPDATE {index_sql}
                 SET projection_crc32c = ?1
                 WHERE gsi_pk = ?2 AND gsi_sk = ?3 AND base_pk = ?4 AND base_sk = ?5"
            ),
            params![
                i64::from(crc32c(payload.as_bytes())),
                gsi_pk,
                gsi_sk,
                base_pk,
                base_sk
            ],
        )
        .map_err(sqlite_error)?;
    }
    Ok(rows.len())
}

fn verify_migrated_row_checksums(
    conn: &Connection,
    definitions: &[TableDefinition],
) -> Result<(), ProtocolError> {
    for definition in definitions {
        verify_base_row_checksums(conn, definition)?;
        for index in definition.secondary_indexes() {
            verify_index_row_checksums(conn, definition, &index.name)?;
        }
    }
    Ok(())
}

fn verify_base_row_checksums(
    conn: &Connection,
    definition: &TableDefinition,
) -> Result<(), ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    let mut stmt = conn
        .prepare(&format!("SELECT item_json, item_crc32c FROM {table_sql}"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .map_err(sqlite_error)?;
    for row in rows {
        let (payload, checksum) = row.map_err(sqlite_error)?;
        verify_payload_checksum(RowChecksumMode::Crc32c, "item_json", &payload, checksum)?;
    }
    Ok(())
}

fn verify_index_row_checksums(
    conn: &Connection,
    definition: &TableDefinition,
    index_name: &str,
) -> Result<(), ProtocolError> {
    let index_sql = quote_ident(&index_table_name(&definition.name, index_name));
    let mut stmt = conn
        .prepare(&format!(
            "SELECT projection_json, projection_crc32c FROM {index_sql}"
        ))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .map_err(sqlite_error)?;
    for row in rows {
        let (payload, checksum) = row.map_err(sqlite_error)?;
        verify_payload_checksum(
            RowChecksumMode::Crc32c,
            "projection_json",
            &payload,
            checksum,
        )?;
    }
    Ok(())
}

fn verify_base_row_checksums_collect(
    conn: &Connection,
    definition: &TableDefinition,
    report: &mut RowChecksumVerifyReport,
) -> Result<(), ProtocolError> {
    let table_name = item_table_name(&definition.name);
    if !column_exists(conn, &table_name, "item_crc32c")? {
        report.mismatches.push(row_checksum_mismatch_report(
            &definition.name,
            None,
            "base_row",
            "item_crc32c",
            "SQLite row checksum column missing for item_json",
        ));
        return Ok(());
    }

    let table_sql = quote_ident(&table_name);
    let mut stmt = conn
        .prepare(&format!("SELECT item_json, item_crc32c FROM {table_sql}"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .map_err(sqlite_error)?;
    for row in rows {
        report.base_rows_verified += 1;
        let (payload, checksum) = row.map_err(sqlite_error)?;
        if let Err(error) =
            verify_payload_checksum(RowChecksumMode::Crc32c, "item_json", &payload, checksum)
        {
            report.mismatches.push(row_checksum_mismatch_report(
                &definition.name,
                None,
                "base_row",
                "item_json",
                error.message,
            ));
        }
    }
    Ok(())
}

fn verify_index_row_checksums_collect(
    conn: &Connection,
    definition: &TableDefinition,
    index_name: &str,
    report: &mut RowChecksumVerifyReport,
) -> Result<(), ProtocolError> {
    let index_table = index_table_name(&definition.name, index_name);
    if !column_exists(conn, &index_table, "projection_crc32c")? {
        report.mismatches.push(row_checksum_mismatch_report(
            &definition.name,
            Some(index_name.to_string()),
            "index_row",
            "projection_crc32c",
            "SQLite row checksum column missing for projection_json",
        ));
        return Ok(());
    }

    let index_sql = quote_ident(&index_table);
    let mut stmt = conn
        .prepare(&format!(
            "SELECT projection_json, projection_crc32c FROM {index_sql}"
        ))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
        })
        .map_err(sqlite_error)?;
    for row in rows {
        report.index_rows_verified += 1;
        let (payload, checksum) = row.map_err(sqlite_error)?;
        if let Err(error) = verify_payload_checksum(
            RowChecksumMode::Crc32c,
            "projection_json",
            &payload,
            checksum,
        ) {
            report.mismatches.push(row_checksum_mismatch_report(
                &definition.name,
                Some(index_name.to_string()),
                "index_row",
                "projection_json",
                error.message,
            ));
        }
    }
    Ok(())
}

fn row_checksum_mismatch_report(
    table: &str,
    index: Option<String>,
    kind: &str,
    column: &str,
    message: impl Into<String>,
) -> RowChecksumMismatch {
    RowChecksumMismatch {
        table: table.to_string(),
        index,
        kind: kind.to_string(),
        column: column.to_string(),
        message: message.into(),
    }
}

fn add_index_entries(
    conn: &Connection,
    definition: &TableDefinition,
    base_key: &EncodedKey,
    item: &AttributeMap,
    crypto: &PayloadCrypto,
    row_checksums: RowChecksumMode,
) -> Result<(), ProtocolError> {
    for index in definition.secondary_indexes() {
        let Some(index_key) = index_key_from_item(&index.key_schema, item)? else {
            continue;
        };
        let encoded_index_key = EncodedKey::try_from(&index_key)?;
        let projection = project_index_item(definition, index, item);
        let projection_json = encode_index_payload(
            crypto,
            &definition.name,
            &index.name,
            &encoded_index_key,
            base_key,
            &projection,
        )?;
        let projection_checksum = checksum_value(row_checksums, &projection_json);
        let index_sql = quote_ident(&index_table_name(&definition.name, &index.name));
        if let Some(projection_checksum) = projection_checksum {
            conn.execute(
                &format!(
                    "INSERT OR REPLACE INTO {index_sql}
                     (gsi_pk, gsi_sk, base_pk, base_sk, projection_json, projection_crc32c)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6)"
                ),
                params![
                    &encoded_index_key.partition,
                    &encoded_index_key.sort,
                    &base_key.partition,
                    &base_key.sort,
                    projection_json,
                    projection_checksum
                ],
            )
            .map_err(sqlite_error)?;
        } else {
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
    crypto: &PayloadCrypto,
    row_checksums: RowChecksumMode,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    let select = base_payload_select(row_checksums);
    let mut stmt = conn
        .prepare(&format!("SELECT {select} FROM {table_sql}"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| read_payload_row(row, row_checksums))
        .map_err(sqlite_error)?;
    let mut values = Vec::new();
    for row in rows {
        let row = row.map_err(sqlite_error)?;
        verify_payload_checksum(row_checksums, "item_json", &row.payload, row.crc32c)?;
        let item = decode_item_payload(crypto, &definition.name, &row.encoded_key, &row.payload)?;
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
    crypto: &PayloadCrypto,
    row_checksums: RowChecksumMode,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let table_sql = quote_ident(&item_table_name(&definition.name));
    let select = base_payload_select(row_checksums);
    let mut stmt = conn
        .prepare(&format!("SELECT {select} FROM {table_sql} WHERE pk = ?1"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map(params![partition], |row| {
            read_payload_row(row, row_checksums)
        })
        .map_err(sqlite_error)?;
    let mut values = Vec::new();
    for row in rows {
        let row = row.map_err(sqlite_error)?;
        verify_payload_checksum(row_checksums, "item_json", &row.payload, row.crc32c)?;
        let item = decode_item_payload(crypto, &definition.name, &row.encoded_key, &row.payload)?;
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
    crypto: &PayloadCrypto,
    row_checksums: RowChecksumMode,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let index = definition
        .secondary_index(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    let index_sql = quote_ident(&index_table_name(&definition.name, index_name));
    let select = index_payload_select(row_checksums);
    let mut stmt = conn
        .prepare(&format!("SELECT {select} FROM {index_sql}"))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map([], |row| read_index_payload_row(row, row_checksums))
        .map_err(sqlite_error)?;
    index_rows_from_json(definition, index, rows, crypto, row_checksums)
}

fn read_index_partition_rows(
    conn: &Connection,
    definition: &TableDefinition,
    index_name: &str,
    partition: &[u8],
    crypto: &PayloadCrypto,
    row_checksums: RowChecksumMode,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let index = definition
        .secondary_index(index_name)
        .ok_or_else(|| unknown_index(index_name))?;
    let index_sql = quote_ident(&index_table_name(&definition.name, index_name));
    let select = index_payload_select(row_checksums);
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {select} FROM {index_sql} WHERE gsi_pk = ?1"
        ))
        .map_err(sqlite_error)?;
    let rows = stmt
        .query_map(params![partition], |row| {
            read_index_payload_row(row, row_checksums)
        })
        .map_err(sqlite_error)?;
    index_rows_from_json(definition, index, rows, crypto, row_checksums)
}

fn index_rows_from_json(
    definition: &TableDefinition,
    index: &SecondaryIndexDefinition,
    rows: impl Iterator<Item = rusqlite::Result<IndexPayloadRow>>,
    crypto: &PayloadCrypto,
    row_checksums: RowChecksumMode,
) -> Result<Vec<StoredRow>, ProtocolError> {
    let mut values = Vec::new();
    for row in rows {
        let row = row.map_err(sqlite_error)?;
        verify_payload_checksum(row_checksums, "projection_json", &row.payload, row.crc32c)?;
        let item = decode_index_payload(
            crypto,
            &definition.name,
            &index.name,
            &row.index_key,
            &row.base_key,
            &row.payload,
        )?;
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
struct PayloadRow {
    encoded_key: EncodedKey,
    payload: String,
    crc32c: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct IndexPayloadRow {
    index_key: EncodedKey,
    base_key: EncodedKey,
    payload: String,
    crc32c: Option<i64>,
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

fn encode_item_payload(
    crypto: &PayloadCrypto,
    table_name: &str,
    key: &EncodedKey,
    item: &AttributeMap,
) -> Result<String, ProtocolError> {
    let plaintext = serde_json::to_vec(item).map_err(serde_error)?;
    let encoded = crypto
        .encrypt(&item_payload_aad(table_name, key), &plaintext)
        .map_err(crypto_error)?;
    String::from_utf8(encoded).map_err(utf8_error)
}

fn decode_item_payload(
    crypto: &PayloadCrypto,
    table_name: &str,
    key: &EncodedKey,
    value: &str,
) -> Result<AttributeMap, ProtocolError> {
    let plaintext = crypto
        .decrypt(&item_payload_aad(table_name, key), value.as_bytes())
        .map_err(crypto_error)?;
    serde_json::from_slice(&plaintext).map_err(serde_error)
}

fn encode_index_payload(
    crypto: &PayloadCrypto,
    table_name: &str,
    index_name: &str,
    index_key: &EncodedKey,
    base_key: &EncodedKey,
    item: &AttributeMap,
) -> Result<String, ProtocolError> {
    let plaintext = serde_json::to_vec(item).map_err(serde_error)?;
    let encoded = crypto
        .encrypt(
            &index_payload_aad(table_name, index_name, index_key, base_key),
            &plaintext,
        )
        .map_err(crypto_error)?;
    String::from_utf8(encoded).map_err(utf8_error)
}

fn decode_index_payload(
    crypto: &PayloadCrypto,
    table_name: &str,
    index_name: &str,
    index_key: &EncodedKey,
    base_key: &EncodedKey,
    value: &str,
) -> Result<AttributeMap, ProtocolError> {
    let plaintext = crypto
        .decrypt(
            &index_payload_aad(table_name, index_name, index_key, base_key),
            value.as_bytes(),
        )
        .map_err(crypto_error)?;
    serde_json::from_slice(&plaintext).map_err(serde_error)
}

fn write_snapshot_manifest(path: &Path) -> Result<(), ProtocolError> {
    let bytes = std::fs::read(path).map_err(io_error)?;
    let manifest = serde_json::json!({
        "format": SNAPSHOT_FORMAT,
        "crc32c": format!("{:08x}", crc32c(&bytes)),
        "size_bytes": bytes.len() as u64,
    });
    let manifest = serde_json::to_string_pretty(&manifest).map_err(serde_error)?;
    std::fs::write(snapshot_manifest_path(path), format!("{manifest}\n")).map_err(io_error)
}

fn validate_snapshot_manifest(path: &Path) -> Result<(), ProtocolError> {
    let _ = verify_snapshot_manifest(path, false)?;
    Ok(())
}

fn verify_snapshot_manifest(
    path: &Path,
    require_manifest: bool,
) -> Result<Option<SnapshotVerifyReport>, ProtocolError> {
    let manifest_path = snapshot_manifest_path(path);
    if !manifest_path.exists() {
        if require_manifest {
            return Err(invalid_snapshot_manifest("missing manifest"));
        }
        return Ok(None);
    }

    let manifest = std::fs::read_to_string(&manifest_path).map_err(io_error)?;
    let manifest: serde_json::Value = serde_json::from_str(&manifest).map_err(serde_error)?;
    let format = manifest
        .get("format")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| invalid_snapshot_manifest("missing format"))?;
    if format != SNAPSHOT_FORMAT {
        return Err(invalid_snapshot_manifest("unsupported format"));
    }
    let expected_crc32c = manifest
        .get("crc32c")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| invalid_snapshot_manifest("missing crc32c"))?;
    let expected_size = manifest
        .get("size_bytes")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| invalid_snapshot_manifest("missing size_bytes"))?;

    let bytes = std::fs::read(path).map_err(io_error)?;
    let actual_size = bytes.len() as u64;
    let actual_crc32c = format!("{:08x}", crc32c(&bytes));
    if actual_size != expected_size || actual_crc32c != expected_crc32c {
        return Err(ProtocolError::new(
            ErrorKind::InternalServerError,
            "Snapshot checksum mismatch",
        ));
    }
    Ok(Some(SnapshotVerifyReport {
        path: path.to_path_buf(),
        manifest: manifest_path,
        format: format.to_string(),
        size_bytes: actual_size,
        crc32c: actual_crc32c,
    }))
}

fn snapshot_manifest_path(path: &Path) -> PathBuf {
    path.with_extension("json")
}

fn base_payload_select(row_checksums: RowChecksumMode) -> &'static str {
    match row_checksums {
        RowChecksumMode::Disabled => "pk, sk, item_json",
        RowChecksumMode::Crc32c => "pk, sk, item_json, item_crc32c",
    }
}

fn index_payload_select(row_checksums: RowChecksumMode) -> &'static str {
    match row_checksums {
        RowChecksumMode::Disabled => "gsi_pk, gsi_sk, base_pk, base_sk, projection_json",
        RowChecksumMode::Crc32c => {
            "gsi_pk, gsi_sk, base_pk, base_sk, projection_json, projection_crc32c"
        }
    }
}

fn checksum_value(row_checksums: RowChecksumMode, value: &str) -> Option<i64> {
    match row_checksums {
        RowChecksumMode::Disabled => None,
        RowChecksumMode::Crc32c => Some(i64::from(crc32c(value.as_bytes()))),
    }
}

fn verify_payload_checksum(
    row_checksums: RowChecksumMode,
    column_name: &str,
    value: &str,
    stored: Option<i64>,
) -> Result<(), ProtocolError> {
    match (row_checksums, stored) {
        (RowChecksumMode::Disabled, _) => Ok(()),
        (RowChecksumMode::Crc32c, Some(stored)) => {
            let actual = i64::from(crc32c(value.as_bytes()));
            if actual == stored {
                Ok(())
            } else {
                Err(row_checksum_mismatch(column_name))
            }
        }
        (RowChecksumMode::Crc32c, None) => Err(row_checksum_mismatch(column_name)),
    }
}

fn item_payload_aad(table_name: &str, key: &EncodedKey) -> Vec<u8> {
    let mut aad = b"rustdb:v1:sqlite:item".to_vec();
    push_aad_component(&mut aad, table_name.as_bytes());
    push_aad_component(&mut aad, &key.partition);
    push_aad_component(&mut aad, &key.sort);
    aad
}

fn index_payload_aad(
    table_name: &str,
    index_name: &str,
    index_key: &EncodedKey,
    base_key: &EncodedKey,
) -> Vec<u8> {
    let mut aad = b"rustdb:v1:sqlite:index-projection".to_vec();
    push_aad_component(&mut aad, table_name.as_bytes());
    push_aad_component(&mut aad, index_name.as_bytes());
    push_aad_component(&mut aad, &index_key.partition);
    push_aad_component(&mut aad, &index_key.sort);
    push_aad_component(&mut aad, &base_key.partition);
    push_aad_component(&mut aad, &base_key.sort);
    aad
}

fn push_aad_component(aad: &mut Vec<u8>, value: &[u8]) {
    aad.extend_from_slice(&(value.len() as u64).to_be_bytes());
    aad.extend_from_slice(value);
}

fn read_payload_row(
    row: &rusqlite::Row<'_>,
    row_checksums: RowChecksumMode,
) -> rusqlite::Result<PayloadRow> {
    Ok(PayloadRow {
        encoded_key: EncodedKey {
            partition: row.get(0)?,
            sort: row.get(1)?,
        },
        payload: row.get(2)?,
        crc32c: match row_checksums {
            RowChecksumMode::Disabled => None,
            RowChecksumMode::Crc32c => Some(row.get(3)?),
        },
    })
}

fn read_index_payload_row(
    row: &rusqlite::Row<'_>,
    row_checksums: RowChecksumMode,
) -> rusqlite::Result<IndexPayloadRow> {
    Ok(IndexPayloadRow {
        index_key: EncodedKey {
            partition: row.get(0)?,
            sort: row.get(1)?,
        },
        base_key: EncodedKey {
            partition: row.get(2)?,
            sort: row.get(3)?,
        },
        payload: row.get(4)?,
        crc32c: match row_checksums {
            RowChecksumMode::Disabled => None,
            RowChecksumMode::Crc32c => Some(row.get(5)?),
        },
    })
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

fn row_checksum_mismatch(column_name: &str) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("SQLite row checksum mismatch for {column_name}"),
    )
}

fn invalid_snapshot_manifest(reason: &str) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("Invalid RustDB snapshot manifest: {reason}"),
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

fn crypto_error(error: impl std::error::Error) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("Encryption error: {error}"),
    )
}

fn utf8_error(error: std::string::FromUtf8Error) -> ProtocolError {
    ProtocolError::new(
        ErrorKind::InternalServerError,
        format!("UTF-8 error: {error}"),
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
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    use rustdb_crypto::{EncryptionAlgorithm, LocalEncryptionKey, PayloadCrypto};

    use super::*;

    #[test]
    fn storage_trait_contract() {
        let mut storage = SqliteStorage::in_memory().unwrap();
        rustdb_storage::test_support::run_storage_contract(&mut storage);
    }

    #[test]
    fn encrypted_storage_trait_contract() {
        for algorithm in [
            EncryptionAlgorithm::XChaCha20Poly1305,
            EncryptionAlgorithm::Aes256Gcm,
        ] {
            let mut storage = SqliteStorage::in_memory_encrypted(crypto(algorithm, 1)).unwrap();
            rustdb_storage::test_support::run_storage_contract(&mut storage);
        }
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
    fn encrypted_payloads_persist_without_plaintext_values() {
        for algorithm in [
            EncryptionAlgorithm::XChaCha20Poly1305,
            EncryptionAlgorithm::Aes256Gcm,
        ] {
            let path = temp_path(algorithm.key_file_name());
            let secret = format!("secret-value-{}", algorithm.key_file_name());
            {
                let mut storage =
                    SqliteStorage::open_encrypted(&path, crypto(algorithm, 7)).unwrap();
                storage.create_table(table("Users")).unwrap();
                storage
                    .put_item(
                        "Users",
                        Key::new(AttributeValue::S("user#1".to_string()), None),
                        item("user#1", &secret),
                    )
                    .unwrap();
            }

            let raw = std::fs::read(&path).unwrap();
            assert!(
                !String::from_utf8_lossy(&raw).contains(&secret),
                "SQLite file should not contain plaintext item values for {}",
                algorithm.name()
            );

            let storage = SqliteStorage::open_encrypted(&path, crypto(algorithm, 7)).unwrap();
            let item = storage
                .get_item(
                    "Users",
                    &Key::new(AttributeValue::S("user#1".to_string()), None),
                )
                .unwrap()
                .output
                .unwrap();
            assert_eq!(item["name"], AttributeValue::S(secret));

            assert!(SqliteStorage::open(&path).is_err());
            let _ = std::fs::remove_file(path);
        }
    }

    #[test]
    fn encrypted_database_rejects_wrong_key() {
        let path = temp_path("wrong-key");
        {
            let mut storage = SqliteStorage::open_encrypted(
                &path,
                crypto(EncryptionAlgorithm::XChaCha20Poly1305, 3),
            )
            .unwrap();
            storage.create_table(table("Users")).unwrap();
        }

        let error = match SqliteStorage::open_encrypted(
            &path,
            crypto(EncryptionAlgorithm::XChaCha20Poly1305, 4),
        ) {
            Ok(_) => panic!("wrong key should not open encrypted SQLite database"),
            Err(error) => error,
        };
        assert_eq!(error.kind, ErrorKind::InternalServerError);
        assert!(error.message.contains("Encryption error"));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn row_checksums_detect_base_row_corruption() {
        let path = temp_path("checksum-base");
        let options = SqliteStorageOptions::new().with_row_checksums(RowChecksumMode::Crc32c);
        {
            let mut storage = SqliteStorage::open_with_options(&path, options.clone()).unwrap();
            storage.create_table(table("Users")).unwrap();
            storage
                .put_item(
                    "Users",
                    Key::new(AttributeValue::S("user#1".to_string()), None),
                    item("user#1", "Ada"),
                )
                .unwrap();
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
        }

        let conn = Connection::open(&path).unwrap();
        let table_sql = quote_ident(&item_table_name("Users"));
        conn.execute(
            &format!("UPDATE {table_sql} SET item_json = ?1"),
            params!["{\"corrupted\":true}"],
        )
        .unwrap();
        drop(conn);

        let storage = SqliteStorage::open_with_options(&path, options).unwrap();
        let error = storage
            .get_item(
                "Users",
                &Key::new(AttributeValue::S("user#1".to_string()), None),
            )
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InternalServerError);
        assert!(error.message.contains("row checksum mismatch"));

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn row_checksums_detect_index_projection_corruption() {
        let path = temp_path("checksum-index");
        let options = SqliteStorageOptions::new().with_row_checksums(RowChecksumMode::Crc32c);
        {
            let mut storage = SqliteStorage::open_with_options(&path, options.clone()).unwrap();
            storage.create_table(table_with_gsi("Users")).unwrap();
            storage
                .put_item(
                    "Users",
                    Key::new(AttributeValue::S("user#1".to_string()), None),
                    item_with_email("user#1", "Ada", "ada@example.test"),
                )
                .unwrap();
            assert_eq!(
                storage
                    .scan("Users", Some("ByEmail"), None, None)
                    .unwrap()
                    .output
                    .items
                    .len(),
                1
            );
        }

        let conn = Connection::open(&path).unwrap();
        let index_sql = quote_ident(&index_table_name("Users", "ByEmail"));
        conn.execute(
            &format!("UPDATE {index_sql} SET projection_json = ?1"),
            params!["{\"corrupted\":true}"],
        )
        .unwrap();
        drop(conn);

        let storage = SqliteStorage::open_with_options(&path, options).unwrap();
        let error = storage
            .scan("Users", Some("ByEmail"), None, None)
            .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InternalServerError);
        assert!(error.message.contains("row checksum mismatch"));

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn row_checksums_cannot_be_enabled_for_existing_tables() {
        let path = temp_path("checksum-existing");
        {
            let mut storage = SqliteStorage::open(&path).unwrap();
            storage.create_table(table("Users")).unwrap();
        }

        let error = match SqliteStorage::open_with_options(
            &path,
            SqliteStorageOptions::new().with_row_checksums(RowChecksumMode::Crc32c),
        ) {
            Ok(_) => panic!("row checksums should not enable on existing tables"),
            Err(error) => error,
        };
        assert_eq!(error.kind, ErrorKind::ValidationException);
        assert!(error.message.contains("Cannot enable SQLite row checksums"));

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn migration_enables_row_checksums_for_existing_database() {
        let path = temp_path("checksum-migrate");
        let backup = temp_path("checksum-migrate-backup");
        {
            let mut storage = SqliteStorage::open(&path).unwrap();
            storage.create_table(table_with_gsi("Users")).unwrap();
            storage
                .put_item(
                    "Users",
                    Key::new(AttributeValue::S("user#1".to_string()), None),
                    item_with_email("user#1", "Ada", "ada@example.test"),
                )
                .unwrap();
        }

        let report = enable_row_checksums(&path, &backup).unwrap();
        assert_eq!(report.tables, 1);
        assert_eq!(report.base_rows, 1);
        assert_eq!(report.index_rows, 1);
        assert!(backup.exists());

        let storage = SqliteStorage::open_with_options(
            &path,
            SqliteStorageOptions::new().with_row_checksums(RowChecksumMode::Crc32c),
        )
        .unwrap();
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
        assert_eq!(
            storage
                .scan("Users", Some("ByEmail"), None, None)
                .unwrap()
                .output
                .items
                .len(),
            1
        );

        let backup_storage = SqliteStorage::open(&backup).unwrap();
        assert!(
            backup_storage
                .get_item(
                    "Users",
                    &Key::new(AttributeValue::S("user#1".to_string()), None)
                )
                .unwrap()
                .output
                .is_some()
        );

        remove_file_and_manifest(path);
        remove_file_and_manifest(backup);
    }

    #[test]
    fn row_checksum_status_reports_configured_database() {
        let path = temp_path("checksum-status");
        let options = SqliteStorageOptions::new().with_row_checksums(RowChecksumMode::Crc32c);
        {
            let mut storage = SqliteStorage::open_with_options(&path, options).unwrap();
            storage.create_table(table_with_gsi("Users")).unwrap();
            storage
                .put_item(
                    "Users",
                    Key::new(AttributeValue::S("user#1".to_string()), None),
                    item_with_email("user#1", "Ada", "ada@example.test"),
                )
                .unwrap();
        }

        let report = row_checksum_status(&path).unwrap();
        assert_eq!(report.row_checksums, "crc32c");
        assert_eq!(report.tables, 1);
        assert_eq!(report.base_rows, 1);
        assert_eq!(report.index_rows, 1);
        assert!(report.has_checksum_columns);

        remove_file_and_manifest(path);
    }

    #[test]
    fn row_checksum_verify_collects_base_and_index_mismatches() {
        let path = temp_path("checksum-verify");
        let options = SqliteStorageOptions::new().with_row_checksums(RowChecksumMode::Crc32c);
        {
            let mut storage = SqliteStorage::open_with_options(&path, options).unwrap();
            storage.create_table(table_with_gsi("Users")).unwrap();
            storage
                .put_item(
                    "Users",
                    Key::new(AttributeValue::S("user#1".to_string()), None),
                    item_with_email("user#1", "Ada", "ada@example.test"),
                )
                .unwrap();
        }

        let clean = verify_row_checksums(&path).unwrap();
        assert_eq!(clean.row_checksums, "crc32c");
        assert_eq!(clean.base_rows_verified, 1);
        assert_eq!(clean.index_rows_verified, 1);
        assert!(clean.mismatches.is_empty());

        let conn = Connection::open(&path).unwrap();
        let table_sql = quote_ident(&item_table_name("Users"));
        conn.execute(
            &format!("UPDATE {table_sql} SET item_json = ?1"),
            params!["{\"corrupted\":true}"],
        )
        .unwrap();
        let index_sql = quote_ident(&index_table_name("Users", "ByEmail"));
        conn.execute(
            &format!("UPDATE {index_sql} SET projection_json = ?1"),
            params!["{\"corrupted\":true}"],
        )
        .unwrap();
        drop(conn);

        let report = verify_row_checksums(&path).unwrap();
        assert_eq!(report.base_rows_verified, 1);
        assert_eq!(report.index_rows_verified, 1);
        assert_eq!(report.mismatches.len(), 2);
        assert!(report.mismatches.iter().any(|mismatch| {
            mismatch.kind == "base_row"
                && mismatch.column == "item_json"
                && mismatch.message.contains("row checksum mismatch")
        }));
        assert!(report.mismatches.iter().any(|mismatch| {
            mismatch.kind == "index_row"
                && mismatch.column == "projection_json"
                && mismatch.message.contains("row checksum mismatch")
        }));

        remove_file_and_manifest(path);
    }

    #[test]
    fn migration_rejects_existing_backup_path() {
        let path = temp_path("checksum-migrate-existing-backup");
        let backup = temp_path("checksum-migrate-existing-backup-copy");
        {
            let mut storage = SqliteStorage::open(&path).unwrap();
            storage.create_table(table("Users")).unwrap();
        }
        std::fs::write(&backup, b"existing").unwrap();

        let error = enable_row_checksums(&path, &backup).unwrap_err();
        assert_eq!(error.kind, ErrorKind::ValidationException);
        assert!(error.message.contains("Backup path already exists"));

        remove_file_and_manifest(path);
        remove_file_and_manifest(backup);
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
        assert!(snapshot_manifest_path(&snapshot).exists());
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

        remove_file_and_manifest(source);
        remove_file_and_manifest(snapshot);
    }

    #[test]
    fn snapshot_manifest_records_size_and_crc32c() {
        let source = temp_path("manifest-source");
        let snapshot = temp_path("manifest-snapshot");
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

        let bytes = std::fs::read(&snapshot).unwrap();
        let manifest_path = snapshot_manifest_path(&snapshot);
        let manifest = std::fs::read_to_string(&manifest_path).unwrap();
        let manifest: serde_json::Value = serde_json::from_str(&manifest).unwrap();
        assert_eq!(manifest["format"], "rustdb-snapshot-v1");
        assert_eq!(
            manifest["crc32c"],
            format!("{:08x}", rustdb_checksum::crc32c(&bytes))
        );
        assert_eq!(manifest["size_bytes"], bytes.len() as u64);

        let report = verify_snapshot(&snapshot).unwrap();
        assert_eq!(report.path, snapshot.clone());
        assert_eq!(report.manifest, manifest_path);
        assert_eq!(report.format, SNAPSHOT_FORMAT);
        assert_eq!(report.size_bytes, bytes.len() as u64);
        assert_eq!(
            report.crc32c,
            format!("{:08x}", rustdb_checksum::crc32c(&bytes))
        );

        remove_file_and_manifest(source);
        remove_file_and_manifest(snapshot);
    }

    #[test]
    fn snapshot_verify_requires_manifest() {
        let snapshot = temp_path("manifest-missing-snapshot");
        std::fs::write(&snapshot, b"not a real snapshot").unwrap();

        let error = verify_snapshot(&snapshot).unwrap_err();
        assert_eq!(error.kind, ErrorKind::InternalServerError);
        assert!(error.message.contains("missing manifest"));

        remove_file_and_manifest(snapshot);
    }

    #[test]
    fn restore_rejects_snapshot_checksum_mismatch() {
        let source = temp_path("manifest-corrupt-source");
        let snapshot = temp_path("manifest-corrupt-snapshot");
        let target = temp_path("manifest-corrupt-target");

        let mut source_storage = SqliteStorage::open(&source).unwrap();
        source_storage.create_table(table("Users")).unwrap();
        source_storage
            .put_item(
                "Users",
                Key::new(AttributeValue::S("user#1".to_string()), None),
                item("user#1", "Ada"),
            )
            .unwrap();
        source_storage.snapshot_to_path(&snapshot).unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&snapshot)
            .unwrap()
            .write_all(b"corrupt")
            .unwrap();

        let mut target_storage = SqliteStorage::open(&target).unwrap();
        target_storage.create_table(table("Target")).unwrap();
        let error = target_storage.restore_from_path(&snapshot).unwrap_err();
        assert_eq!(error.kind, ErrorKind::InternalServerError);
        assert!(error.message.contains("Snapshot checksum mismatch"));
        assert!(target_storage.table_metadata("Target").is_ok());

        remove_file_and_manifest(source);
        remove_file_and_manifest(snapshot);
        remove_file_and_manifest(target);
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

    fn table_with_gsi(name: &str) -> TableDefinition {
        let mut definition = table(name);
        definition.global_secondary_indexes = vec![SecondaryIndexDefinition {
            name: "ByEmail".to_string(),
            kind: rustdb_protocol::IndexKind::Global,
            key_schema: KeySchema {
                partition_key: "email".to_string(),
                partition_key_type: rustdb_protocol::KeyType::S,
                sort_key: None,
                sort_key_type: None,
            },
            projection: rustdb_protocol::IndexProjection::All,
        }];
        definition
    }

    fn item(pk: &str, name: &str) -> AttributeMap {
        [
            ("pk".to_string(), AttributeValue::S(pk.to_string())),
            ("name".to_string(), AttributeValue::S(name.to_string())),
        ]
        .into_iter()
        .collect()
    }

    fn item_with_email(pk: &str, name: &str, email: &str) -> AttributeMap {
        [
            ("pk".to_string(), AttributeValue::S(pk.to_string())),
            ("name".to_string(), AttributeValue::S(name.to_string())),
            ("email".to_string(), AttributeValue::S(email.to_string())),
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

    fn remove_file_and_manifest(path: std::path::PathBuf) {
        let _ = std::fs::remove_file(snapshot_manifest_path(&path));
        let _ = std::fs::remove_file(path);
    }

    fn crypto(algorithm: EncryptionAlgorithm, byte: u8) -> PayloadCrypto {
        PayloadCrypto::local(LocalEncryptionKey::new(algorithm, [byte; 32]))
    }
}
