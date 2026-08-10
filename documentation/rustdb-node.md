# RustDB Node Protocol

RustDB node mode is an internal storage-node prototype. It is not the public
DynamoDB-compatible API.

The public API remains:

```text
POST / using DynamoDB JSON
X-Amz-Target operation routing
AWS SDK request shape
```

The node API is separate:

```text
HTTP JSON under /v1
RustDB typed DTOs
Storage trait-shaped operations
```

## Purpose

The node layer prepares RustDB for a client/server storage model without
sharing SQLite database files over a network filesystem.

The intended long-term flow is:

```text
client
  -> rustdb-server public DynamoDB endpoint
  -> engine semantics
  -> storage router
  -> RemoteStorage
  -> rustdb-node
  -> local SQLite or another node-owned backend
```

In the first implementation, `rustdb-node` owns a local SQLite database and
executes storage operations sent over HTTP JSON.

## Binaries

From the development workspace:

```bash
cd rustdb
cargo run -p rustdb-node -- serve \
  --node-id node-a \
  --bind 127.0.0.1:9001 \
  --storage sqlite \
  --db-path target/node-a.sqlite
```

From Git install, use the root install package and select the node binary:

```bash
cargo install --git https://github.com/ryzhov-artem/rust_db.git rustdb-server --bin rustdb-node
```

The existing server install remains:

```bash
cargo install --git https://github.com/ryzhov-artem/rust_db.git rustdb-server
```

## Authentication

The node can require a Bearer token for internal routes:

```bash
printf 'local-secret-token\n' > target/node-token

cargo run -p rustdb-node -- serve \
  --node-id node-a \
  --bind 127.0.0.1:9001 \
  --storage sqlite \
  --db-path target/node-a.sqlite \
  --token-file target/node-token
```

Requests then include:

```text
Authorization: Bearer local-secret-token
```

`GET /v1/health` is intentionally lightweight. Storage and admin routes check
the token when one is configured.

## Endpoints

Health and capabilities:

```text
GET  /v1/health
GET  /v1/capabilities
```

Storage operations:

```text
POST /v1/storage/create-table
POST /v1/storage/table-metadata
POST /v1/storage/list-tables
POST /v1/storage/delete-table
POST /v1/storage/put-item
POST /v1/storage/get-item
POST /v1/storage/delete-item
POST /v1/storage/scan
POST /v1/storage/query
POST /v1/storage/set-ttl-config
POST /v1/storage/ttl-config
POST /v1/storage/append-stream-record
POST /v1/storage/stream-records
```

Admin operation:

```text
POST /v1/admin/reset-storage
```

## Response Shape

Successful responses use:

```json
{
  "ok": {
    "output": null
  }
}
```

When capacity information is present:

```json
{
  "ok": {
    "output": {
      "pk": { "S": "user#1" }
    },
    "consumed_capacity": {
      "table_name": "Users",
      "capacity_units": 1.0
    }
  }
}
```

Errors use:

```json
{
  "error": {
    "kind": "ResourceNotFoundException",
    "message": "Table not found: Users"
  }
}
```

## Example

Start a node:

```bash
cd rustdb
cargo run -p rustdb-node -- serve \
  --node-id node-a \
  --bind 127.0.0.1:9001 \
  --storage sqlite \
  --db-path target/node-a.sqlite
```

Check health:

```bash
curl http://127.0.0.1:9001/v1/health
```

Create a table:

```bash
curl -s http://127.0.0.1:9001/v1/storage/create-table \
  -H 'content-type: application/json' \
  -d '{
    "definition": {
      "name": "Users",
      "key_schema": {
        "partition_key": "pk",
        "partition_key_type": "S",
        "sort_key": null,
        "sort_key_type": null
      },
      "global_secondary_indexes": [],
      "local_secondary_indexes": [],
      "status": "Active"
    }
  }'
```

Put an item:

```bash
curl -s http://127.0.0.1:9001/v1/storage/put-item \
  -H 'content-type: application/json' \
  -d '{
    "table_name": "Users",
    "key": {
      "partition": { "S": "user#1" }
    },
    "item": {
      "pk": { "S": "user#1" },
      "name": { "S": "Ada" }
    }
  }'
```

Get an item:

```bash
curl -s http://127.0.0.1:9001/v1/storage/get-item \
  -H 'content-type: application/json' \
  -d '{
    "table_name": "Users",
    "key": {
      "partition": { "S": "user#1" }
    }
  }'
```

## RemoteStorage

`rustdb-storage-remote` implements the existing synchronous `Storage` trait by
calling `rustdb-node` over HTTP.

The first client implementation intentionally supports plain `http://`
endpoints. That matches the current local/Tailscale test target and avoids
adding a broader TLS/mTLS design before routing exists.

## Tests

Default tests do not require a listening TCP socket:

```bash
cd rustdb
CARGO_INCREMENTAL=0 cargo test -p rustdb-node --offline
CARGO_INCREMENTAL=0 cargo test -p rustdb-storage-remote --offline
```

The end-to-end storage contract test is opt-in because it binds a local
`rustdb-node`:

```bash
RUSTDB_REMOTE_NODE_TEST=1 \
CARGO_INCREMENTAL=0 \
cargo test -p rustdb-storage-remote remote_storage_contract_against_node_when_enabled \
  --offline -- --nocapture
```

## Current Limits

- `rustdb-node` v1 supports SQLite only.
- The main `rustdb-server` does not yet expose `--storage remote` or
  `--storage router`.
- There is no table routing yet.
- There is no partition routing yet.
- There is no cross-node transaction support.
- Write retries are not automatic; idempotency should be added before retrying
  timed-out writes.
- The protocol is JSON over HTTP. Binary codecs, gRPC, mTLS, replication, and
  route generation checks are later stages.

## Next Step

The next architectural step is `rustdb-storage-router`.

The first router should route whole tables to local or remote storage nodes.
Partition routing should wait until table routing, node health checks, and
failure behavior are stable.
