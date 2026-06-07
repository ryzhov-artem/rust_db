# Conformance Harness

Phase 10 introduces a small endpoint-agnostic AWS SDK conformance harness. The
full DynamoDB behavioral surface is too large to vendor immediately, so this
suite starts with high-value local-test behavior and leaves room for importing a
larger external suite later.

## Targets

Start targets from `/Users/artemrizhov/Desktop/winc/dynamo`:

```bash
PORT=8000 ./test/bin/run-dynamodb-local.sh
PORT=8001 ./test/bin/run-dynoxide.sh
PORT=8002 ./test/bin/run-rustdb.sh
```

Run the harness from the AWS SDK smoke project:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run conformance:rustdb
```

Run all local targets:

```bash
RUSTDB_ENDPOINT=http://127.0.0.1:8002 \
DYNOXIDE_ENDPOINT=http://127.0.0.1:8001 \
DDB_LOCAL_ENDPOINT=http://127.0.0.1:8000 \
npm run conformance:local
```

Useful filters:

```bash
npm run conformance -- --list
npm run conformance -- --target=rustdb --tier=tier1
npm run conformance -- --targets=rustdb,ddb-local --tiers=tier1,tier2
npm run conformance -- --target=rustdb --report=../../reports/conformance/rustdb.json
```

The target environment variables are:

- `RUSTDB_ENDPOINT`, default `http://127.0.0.1:8002`
- `DYNOXIDE_ENDPOINT`, default `http://127.0.0.1:8001`
- `DDB_LOCAL_ENDPOINT`, default `http://127.0.0.1:8000`
- optional `AWS_DYNAMODB_ENDPOINT` for a nonstandard AWS-compatible endpoint

## Compatibility Table

Status legend:

- `Supported` means the current harness has a passing smoke path.
- `Partial` means useful behavior exists but important DynamoDB semantics are
  known to differ.
- `Backlog` means the feature is intentionally not complete yet.
- `Unknown` means the harness should be used to measure that target.

| Area | RustDB | DynamoDB Local | Dynoxide | Notes |
| --- | --- | --- | --- | --- |
| Table lifecycle | Supported | Supported | Unknown | `CreateTable`, `DescribeTable`, `ListTables`, `DeleteTable`. |
| Attribute JSON | Supported | Supported | Unknown | Scalar, binary, map/list, and set encodings. |
| CRUD/query/scan | Supported | Supported | Unknown | Includes projection and pagination smoke checks. |
| Batch APIs | Supported | Supported | Unknown | `BatchGetItem`, `BatchWriteItem`. |
| Expressions | Partial | Supported | Unknown | RustDB supports common condition/update/projection expressions, not the full grammar. |
| Secondary indexes | Supported | Supported | Unknown | GSI/LSI smoke path passes against RustDB. |
| Transactions | Partial | Supported | Unknown | RustDB supports basic transaction behavior and cancellation reasons. |
| Streams | Partial | Backlog | Backlog | RustDB has a deterministic single-shard model. |
| TTL | Partial | Partial | Backlog | RustDB supports APIs plus deterministic sweep; automatic/persistent TTL is future work. |
| Test utilities | Supported | Not applicable | Not applicable | RustDB-only reset/snapshot/restore/seed/sweep helpers. |
| PartiQL | Backlog | Supported | Backlog | `ExecuteStatement` is tracked but not implemented in RustDB. |
| Tier 3 exact errors | Backlog | Reference | Unknown | Exact validation ordering and messages are not yet a RustDB goal. |

## Known Divergences

### Intentional

- RustDB exposes local-only test utilities: `ResetDatabase`, `SnapshotDatabase`,
  `RestoreSnapshot`, `SeedTable`, and deterministic `SweepTimeToLive`.
- RustDB Streams use a single deterministic shard for test repeatability.
- RustDB has a relaxed HTTP compatibility mode for non-SDK test clients.

### Backlog

- `ExecuteStatement` / PartiQL is not implemented.
- Stream records are not yet emitted for `BatchWriteItem` or
  `TransactWriteItems`; direct `PutItem`, `UpdateItem`, `DeleteItem`, seed, and
  TTL sweep emit records.
- Stream state and TTL configuration are in engine memory and are not persisted
  by the SQLite backend yet.
- TTL has deterministic sweep support, but no background sweeper policy in
  server mode yet.
- Exact DynamoDB validation ordering and exact error messages are not complete.
- Real AWS DynamoDB comparison should run from a separately configured AWS
  account with table cleanup protections before being made part of routine CI.

### Bugs

- No open Phase 10 harness bugs are known at this point. Any failing harness
  case not listed above should be treated as either a new bug or a missing
  documented divergence.

## Current Harness Cases

| Case | Tier | Purpose |
| --- | --- | --- |
| `tier1-crud-query-scan` | Tier 1 | Table lifecycle, item CRUD, query, scan, projection, pagination. |
| `tier1-batch` | Tier 1 | Batch write/get with projection. |
| `tier2-indexes` | Tier 2 | GSI/LSI membership after put/update/delete. |
| `tier2-transactions` | Tier 2 | Transaction reads/writes and conditional cancellation. |
| `tier2-ttl` | Tier 2 | TTL API shape and RustDB deterministic sweep. |
| `tier2-streams` | Tier 2 | RustDB single-shard stream smoke path. |
| `tier2-partiql` | Tier 2 | PartiQL smoke path; known RustDB backlog. |
| `tier3-validation-duplicate-table` | Tier 3 | Broad duplicate table error class. |

The harness marks documented expected divergences as `KNOWN` unless it is run
with `--include-known`.
