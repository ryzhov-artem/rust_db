# RustDB DynamoDB Emulator Implementation Plan

This plan is for building `rustdb` into a fast Rust implementation of the
DynamoDB API for local tests. The goal is not to recreate AWS DynamoDB internals.
The goal is observable API compatibility for test suites, with stronger
ergonomics and faster startup than DynamoDB Local.

## Current State

The repository currently has a good crate split but only a smoke-test skeleton.

- `crates/protocol` defines a minimal typed DynamoDB-like model:
  - attribute values
  - key schema
  - operation names
  - request/response enums
  - error kinds
- `crates/storage` defines a small synchronous storage trait.
- `crates/storage-memory` implements a simple `BTreeMap` backend.
- `crates/engine` routes typed requests to storage.
- `crates/http` only parses `X-Amz-Target`-style operation names.
- `crates/server` creates an in-memory engine and prints a placeholder message.

This is intentionally small. The next work should add real DynamoDB-compatible
surfaces without collapsing the boundaries between protocol, engine, and
storage.

## Design Influences

### From Dynoxide

Useful ideas to adopt:

- Library-first design: the core database should be directly embeddable in Rust
  tests without HTTP.
- HTTP is an adapter over the same core engine, not a separate implementation.
- Keep an in-memory mode for tests and a SQLite mode for persistent local use.
- Store table metadata separately from data.
- Use conformance tests against real DynamoDB behavior instead of guessing.
- Provide runner scripts and stable endpoints for comparing engines.

Ideas to improve or explore differently:

- Avoid one global storage mutex as the long-term concurrency model.
- Keep expression parsing/evaluation cached and reusable across operations.
- Make compatibility mode explicit: strict DynamoDB, DynamoDB Local-like, and
  fast local mode.
- Build a deterministic embedded test API with snapshots and reset hooks.

### From ScyllaDB Alternator

Useful ideas to adopt conceptually:

- Do not translate DynamoDB operations into text SQL too early. Decode requests
  into typed operation plans, then execute those plans.
- Treat read-modify-write operations as their own category. `PutItem`,
  `UpdateItem`, and `DeleteItem` with conditions must read old state and write
  new state atomically.
- Make write isolation an explicit policy.
- Keep extensive black-box tests that can run against real DynamoDB and any
  local implementation.
- Separate transport concerns from request execution and storage semantics.

Do not port ScyllaDB source code without a license review. Use Alternator as a
design reference, not a code source.

## Architecture Target

```text
AWS JSON HTTP
  -> request head validation
  -> X-Amz-Target router
  -> JSON DTO decoder
  -> protocol request structs
  -> validation and expression planner
  -> engine operation executor
  -> storage trait
  -> memory / sqlite / future backends
```

Important rule: DynamoDB behavior belongs in `protocol`, `validation`,
`expressions`, and `engine`. Storage backends should only store and retrieve
typed records, indexes, streams, and metadata.

## Phase 0 - Baseline Workspace Hygiene

Goal: Make the comparison setup repeatable.

Tasks:

- Keep `dynamo/test/dynamodb-local` as the official Java baseline.
- Keep `dynamo/test/dynoxide` and `dynamo/test/dynoxide-bin` as the Rust
  baseline.
- Keep `dynamo/test/bin/run-*.sh` scripts stable:
  - DynamoDB Local on `localhost:8000`
  - Dynoxide on `localhost:8001`
  - RustDB on `localhost:8002`
- Add a root comparison README later with exact commands for running the same
  smoke tests against all three.

Exit criteria:

- `cargo check` passes in `rustdb`.
- Dynoxide binary reports a version.
- DynamoDB Local starts when Java 17+ is installed.

## Phase 1 - Protocol DTOs and JSON Compatibility

Goal: Accept and emit AWS SDK-compatible DynamoDB JSON for Tier 1 operations.

Files likely touched:

- `crates/protocol/src/attribute.rs`
- `crates/protocol/src/operation.rs`
- new `crates/protocol/src/json.rs`
- new `crates/protocol/src/dto.rs`
- `crates/protocol/Cargo.toml`

Dependencies to add:

- `serde`
- `serde_json`
- `base64`

Implement:

- DynamoDB `AttributeValue` JSON encoding/decoding:
  - `S`, `N`, `B`
  - `BOOL`, `NULL`
  - `M`, `L`
  - `SS`, `NS`, `BS`
- Request DTOs for:
  - `CreateTable`
  - `DescribeTable`
  - `ListTables`
  - `DeleteTable`
  - `PutItem`
  - `GetItem`
  - `DeleteItem`
  - `Scan`
- Response DTOs for the same operations.
- AWS-style error JSON:
  - `__type`
  - `message`
  - HTTP status code mapping.

Tests:

- Attribute JSON round trips.
- Base64 binary attribute round trips.
- Error envelope matches the broad DynamoDB shape.

Exit criteria:

- SDK-like JSON can be decoded into typed requests.
- Typed responses can be encoded back into valid DynamoDB JSON.

## Phase 2 - Real HTTP Server

Goal: Make `rustdb-server` reachable by AWS SDKs and CLI clients.

Files likely touched:

- `crates/http/src/lib.rs`
- `crates/server/src/main.rs`
- `crates/http/Cargo.toml`
- `crates/server/Cargo.toml`

Dependencies to add:

- `tokio`
- `axum`
- `tower-http`
- `tracing`
- `tracing-subscriber`

Implement:

- `POST /` DynamoDB JSON endpoint.
- `GET /` health check.
- `OPTIONS /` CORS preflight.
- `X-Amz-Target` routing.
- Accept `application/x-amz-json-1.0` and `application/json`.
- Return DynamoDB-like responses and errors.
- Local-mode SigV4 shape validation:
  - accept normal AWS SDK signed requests
  - reject totally missing or malformed auth in strict mode
  - allow relaxed mode for simple tests if configured.

CLI shape:

```bash
rustdb-server serve --host 127.0.0.1 --port 8002
rustdb-server serve --host 127.0.0.1 --port 8002 --compat fast-tests
```

Tests:

- Start server on an ephemeral port.
- Send raw HTTP requests for `ListTables`, `CreateTable`, `PutItem`, `GetItem`.
- Verify response content type and status codes.

Exit criteria:

- AWS CLI or SDK can call `ListTables` against `http://localhost:8002`.

## Phase 3 - Core Tier 1 Engine Semantics

Goal: Implement enough DynamoDB behavior for common application tests.

Files likely touched:

- `crates/engine/src/lib.rs`
- new `crates/engine/src/create_table.rs`
- new `crates/engine/src/item.rs`
- new `crates/engine/src/query.rs`
- new `crates/engine/src/scan.rs`
- new `crates/engine/src/validation.rs`
- `crates/storage/src/lib.rs`
- `crates/storage-memory/src/lib.rs`

Implement:

- Table lifecycle:
  - `CreateTable`
  - `DescribeTable`
  - `ListTables`
  - `DeleteTable`
- Item operations:
  - `PutItem`
  - `GetItem`
  - `DeleteItem`
  - `Scan`
  - initial `Query`
- Key validation:
  - table key schema
  - required partition key
  - required sort key
  - only `S`, `N`, `B` as key types
- Item validation:
  - item size limit placeholder
  - empty string/set policy
  - number precision/range policy
  - set deduplication policy.

Storage trait changes:

- Add table metadata retrieval APIs.
- Add prefix/range query API for sort key.
- Add explicit operation result types with consumed capacity placeholders.

Tests:

- Embedded Rust tests against `MemoryStorage`.
- HTTP tests against `rustdb-server`.
- Manual comparison with DynamoDB Local and Dynoxide for the same operations.

Exit criteria:

- A small CRUD app using AWS SDK can run against RustDB.
- Basic Tier 1 operations behave consistently across RustDB, Dynoxide, and
  DynamoDB Local for normal valid requests.

## Phase 4 - Query, Scan, Pagination, and Limits

Goal: Make reads useful for real integration tests.

Implement:

- `Limit`
- `ExclusiveStartKey`
- `LastEvaluatedKey`
- `ConsistentRead` accepted
- `ScanIndexForward`
- `Select`
- `Count`
- `ScannedCount`
- projection support for simple top-level attributes.

Design note:

- Use stable canonical key encoding internally. Do not rely on display strings
  for numeric or binary keys.
- Keep pagination deterministic in memory and SQLite backends.

Tests:

- Query by partition key.
- Query by partition key plus sort key equality/range.
- Scan pagination.
- Projection tests.

Exit criteria:

- Common read-heavy integration tests can move off DynamoDB Local.

## Phase 5 - Expression Engine

Goal: Support condition, update, projection, and key-condition expressions.

New crate or module:

- `crates/expressions` or `crates/engine/src/expressions`

Recommended split:

- tokenizer
- parser
- AST
- name/value substitution
- evaluator
- update applier
- parsed expression cache.

Implement in this order:

1. Attribute path parser:
   - top-level names
   - nested map paths
   - list indexes
   - escaped names through `ExpressionAttributeNames`.
2. Condition evaluator:
   - `attribute_exists`
   - `attribute_not_exists`
   - comparisons
   - `AND`, `OR`, `NOT`
   - `begins_with`
   - `contains`
   - `BETWEEN`
   - `IN`
3. Update expression applier:
   - `SET`
   - `REMOVE`
   - `ADD`
   - `DELETE`
   - `if_not_exists`
   - arithmetic.
4. Projection expression evaluator.
5. Key condition expression planner.

Alternator lesson:

- Treat condition/update writes as read-modify-write operations. The engine
  should have a dedicated RMW path where the old item is read, conditions are
  evaluated, updates are applied, and the new item is written atomically.

Tests:

- Unit tests for parser and evaluator.
- UpdateItem behavior tests.
- Conditional PutItem/DeleteItem tests.
- Cross-target error comparison for a small set of malformed expressions.

Exit criteria:

- Common application conditional writes and update expressions work.

## Phase 6 - Secondary Indexes

Goal: Support GSIs and LSIs enough for application tests.

Protocol:

- `GlobalSecondaryIndexes`
- `LocalSecondaryIndexes`
- `IndexName` in `Query` and `Scan`
- projection definitions.

Storage:

- In memory:
  - maintain index maps alongside base table items.
- SQLite later:
  - either separate index tables or compact secondary index rows.

Index update rule:

- Indexes are maintained synchronously on writes.
- A missing indexed attribute means no index row for that item.

Tests:

- Create table with GSI.
- Put item and query GSI.
- Update item changes GSI membership.
- Delete item removes GSI row.
- LSI query uses same partition key as base table.

Exit criteria:

- GSI/LSI reads work for common test workloads.

## Phase 7 - Batch and Transactions

Goal: Cover common higher-level SDK usage.

Implement:

- `BatchGetItem`
- `BatchWriteItem`
- `TransactGetItems`
- `TransactWriteItems`

Policies:

- In memory backend: atomic per engine call.
- SQLite backend: one SQL transaction.
- Transaction idempotency token support later.

Alternator lesson:

- Make write isolation explicit:
  - `Strict`: all RMW operations serialized per item/table.
  - `Fast`: single-threaded or coarse lock; good for tests.
  - `Unsafe`: only if useful for benchmarking, not default.

Tests:

- Batch limits.
- Transaction cancellation reasons.
- Conditional transaction failure behavior.

Exit criteria:

- Test suites using transaction APIs can run.

## Phase 8 - SQLite Backend

Goal: Add persistent local storage after the engine contract is stable.

New crate:

- `crates/storage-sqlite`

Dependencies:

- `rusqlite` with bundled SQLite initially.

Recommended schema:

```sql
_config(key TEXT PRIMARY KEY, value TEXT NOT NULL)
_tables(table_name TEXT PRIMARY KEY, metadata_json TEXT NOT NULL)
<table>(pk BLOB NOT NULL, sk BLOB NOT NULL, item_json TEXT NOT NULL, item_size INTEGER NOT NULL, PRIMARY KEY(pk, sk))
<table>__gsi__<index>(gsi_pk BLOB NOT NULL, gsi_sk BLOB NOT NULL, base_pk BLOB NOT NULL, base_sk BLOB NOT NULL, projection_json TEXT NOT NULL)
```

Design rule:

- SQLite stores canonical encoded keys and item JSON. It does not decide
  DynamoDB validation rules.

Tests:

- Run the same storage trait tests against memory and SQLite.
- Persistence across process restart.
- Snapshot/reset helper tests.

Exit criteria:

- `rustdb-server --db-path data.sqlite` works.

## Phase 9 - Streams, TTL, and Test Utilities

Goal: Support test workflows that inspect side effects.

Implement:

- DynamoDB Streams:
  - single-shard model initially
  - `ListStreams`
  - `DescribeStream`
  - `GetShardIterator`
  - `GetRecords`
- TTL:
  - configure TTL attribute
  - manual sweep endpoint or deterministic embedded sweep method
  - optional background sweeper in server mode.
- Test utilities:
  - reset database
  - snapshot database
  - restore snapshot
  - seed/import fixture data.

Tests:

- Stream records for put/update/delete.
- TTL status APIs.
- Deterministic TTL sweep in embedded tests.

Exit criteria:

- Most local test setups can replace DynamoDB Local without extra wrappers.

## Phase 10 - Conformance Harness

Goal: Compare behavior against real DynamoDB, DynamoDB Local, and Dynoxide.

Approach:

- Vendor or reference an endpoint-agnostic conformance suite.
- Add a small RustDB smoke suite first if the full conformance suite is too
  large.
- Use target environment variables:
  - `RUSTDB_ENDPOINT=http://localhost:8002`
  - `DYNOXIDE_ENDPOINT=http://localhost:8001`
  - `DDB_LOCAL_ENDPOINT=http://localhost:8000`

Test categories:

- Tier 1: normal CRUD/query/scan/batch behavior.
- Tier 2: transactions, PartiQL, indexes, streams, TTL.
- Tier 3: exact validation ordering and error messages.

Exit criteria:

- A compatibility table exists in docs.
- Every known divergence is documented as:
  - intentional
  - backlog
  - bug.

## Phase 11 - Performance Work

Only optimize after correctness and test ergonomics are stable.

Benchmarks:

- cold startup
- embedded `PutItem`
- embedded `GetItem`
- HTTP `PutItem`
- HTTP `GetItem`
- 50-test suite sequential
- 50-test suite parallel
- memory RSS.

Possible optimizations:

- Avoid JSON reserialization inside embedded mode.
- Cache parsed expressions.
- Use canonical binary key encoding.
- Shard memory backend by table or partition key.
- Add `parking_lot` locks if contention matters.
- Use prepared SQLite statements and transactions.

Exit criteria:

- Benchmarks compare RustDB, Dynoxide, and DynamoDB Local on the same machine.

## Recommended Immediate Next Step

Start with Phase 1 and Phase 2 together:

1. Add `serde` and JSON DTOs for `ListTables`.
2. Implement a real HTTP server.
3. Make this command work:

```bash
aws dynamodb list-tables --endpoint-url http://localhost:8002 --region us-east-1
```

This creates the first real compatibility loop. After that, add `CreateTable`,
`PutItem`, and `GetItem` one by one, always testing against DynamoDB Local and
Dynoxide before expanding the surface.

