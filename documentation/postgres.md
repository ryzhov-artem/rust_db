# RustDB Postgres Storage

RustDB includes an optional single-node Postgres storage backend. It is intended
as a persistent backend for local development and integration tests, not as a
distributed DynamoDB replacement.

## Running

```bash
rustdb-server serve \
  --storage postgres \
  --postgres-url postgres://user:password@localhost:5432/rustdb
```

`--postgres-url` can also be supplied with `RUSTDB_POSTGRES_URL`.

## Storage Model

The backend uses one RustDB-owned Postgres schema, `rustdb` by default. It keeps
DynamoDB validation rules in the engine and stores already-validated data:

- table metadata JSON
- canonical encoded base-table keys
- item JSON payloads
- secondary-index projection JSON
- TTL configuration
- stream records

The first version uses generic Postgres tables instead of one physical table
per DynamoDB table. This keeps table creation simple and makes backend contract
tests deterministic.

## Compatibility

The Postgres backend implements the same `Storage` trait used by memory and
SQLite for table lifecycle, item operations, scan/query, reset, TTL state, and
stream records.

Snapshot and restore utilities remain unsupported for Postgres in this version.
Sharding, partition routing, replication, and distributed transactions are
future storage-layer work.

## Tests

Postgres tests are opt-in so normal local checks do not require a database:

```bash
RUSTDB_POSTGRES_URL=postgres://user:password@localhost:5432/rustdb \
  cargo test -p rustdb-storage-postgres
```
