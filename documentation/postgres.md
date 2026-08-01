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

For checkout-local scripts:

```bash
STORAGE=postgres \
RUSTDB_POSTGRES_URL=postgres://rustdb:rustdb@127.0.0.1:55432/rustdb \
scripts/start-rustdb.sh
```

`POSTGRES_URL` is also accepted by the local scripts and is passed to
`rustdb-server` as `--postgres-url`.

## Storage Model

The backend uses one RustDB-owned Postgres schema, `rustdb` by default. It keeps
DynamoDB validation rules in the engine and stores already-validated data:

- table metadata JSON
- canonical encoded base-table keys
- item JSON payloads
- secondary-index projection JSON
- TTL configuration
- stream records

Stream records use a schema-local Postgres sequence for monotonic sequence
allocation. Resetting the backend clears runtime data and restarts the sequence
at `1`, so tests remain deterministic after `ResetDatabase`.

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

The repository includes a Docker Compose workflow for local Postgres testing:

```bash
docker compose -f test/postgres/compose.yml up -d

cd rustdb
RUSTDB_POSTGRES_URL=postgres://rustdb:rustdb@127.0.0.1:55432/rustdb \
  CARGO_INCREMENTAL=0 \
  cargo test -p rustdb-storage-postgres --locked -- --test-threads=1 --nocapture
```

Run the AWS SDK conformance subset against a Postgres-backed RustDB server:

```bash
STORAGE=postgres \
RUSTDB_POSTGRES_URL=postgres://rustdb:rustdb@127.0.0.1:55432/rustdb \
scripts/start-rustdb.sh

cd node_projects/aws-sdk-smoke
RUSTDB_ENDPOINT=http://127.0.0.1:8002 npm run conformance:rustdb
```

Stop the Docker database when finished:

```bash
docker compose -f test/postgres/compose.yml down
```
