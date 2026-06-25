# RustDB Encryption

RustDB supports optional local encryption for the SQLite storage backend. This
feature is intended for local development and integration-test databases that
should not store item payloads as plaintext on disk.

This is not AWS KMS compatibility and is not a production security boundary.

## Scope

The current implementation encrypts:

- base table `item_json` payloads
- secondary-index `projection_json` payloads
- a small SQLite `_config` verification record used to reject wrong keys

The current implementation intentionally leaves these values plaintext:

- table metadata in `_tables.metadata_json`
- canonical base-table key bytes: `pk`, `sk`
- canonical secondary-index key bytes: `gsi_pk`, `gsi_sk`, `base_pk`, `base_sk`
- SQLite schema names and table names

Keeping canonical keys plaintext preserves deterministic `GetItem`, `Query`,
`Scan`, pagination, GSI, and LSI behavior. Encrypting queryable keys requires a
separate design for deterministic or searchable key protection.

## Algorithms

RustDB local key files can select either supported AEAD algorithm:

- `xchacha20poly1305`
- `aes-256-gcm`

Both use 32-byte keys. `XChaCha20Poly1305` uses 24-byte random nonces.
`AES-256-GCM` uses 12-byte random nonces.

Encrypted payloads are stored as JSON envelopes with:

- envelope version
- algorithm name
- key id
- nonce
- ciphertext

Each encrypted payload is bound to non-secret SQLite row context through
associated authenticated data. Moving an encrypted item or index projection to a
different row should fail decryption.

## Key Files

Key files use this format:

```text
RUSTDB-LOCAL-KEY-v1:<algorithm>:<base64-32-byte-key>
```

Example key generation:

```bash
printf 'RUSTDB-LOCAL-KEY-v1:xchacha20poly1305:%s\n' "$(openssl rand -base64 32)" > rustdb.key
```

or:

```bash
printf 'RUSTDB-LOCAL-KEY-v1:aes-256-gcm:%s\n' "$(openssl rand -base64 32)" > rustdb.key
```

Do not pass raw key material on the command line. Use a key file and protect it
with normal filesystem permissions.

## Running

Encryption is available only for SQLite storage:

```bash
rustdb-server serve \
  --host 127.0.0.1 \
  --port 8002 \
  --db-path data/rustdb.sqlite \
  --encryption-key-file rustdb.key
```

The server rejects `--encryption-key-file` without `--db-path`.

## Compatibility Rules

Opening an encrypted database without a key fails.

Opening an encrypted database with the wrong key fails during SQLite storage
initialization by decrypting the verification record.

Opening an existing plaintext SQLite database with encryption enabled is
rejected once the database already has user tables. This keeps the first-stage
implementation explicit; online migration from plaintext to encrypted payloads
is a later feature.

SQLite snapshots created from encrypted databases remain encrypted because they
copy the database file contents.

## Current Tests

The SQLite storage tests cover:

- normal plaintext SQLite behavior
- encrypted storage contract behavior for both algorithms
- encrypted persistence across reopen
- raw database file absence of known plaintext item values
- wrong-key rejection
- plaintext open rejection for encrypted databases
