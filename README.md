# RustDB

RustDB is a local DynamoDB-compatible test server written in Rust.

RustDB is intended for local development and integration testing. It is not a
production DynamoDB replacement, and compatibility is intentionally growing in
phases.

## Why RustDB?

RustDB provides a local endpoint for testing applications that use AWS SDK
DynamoDB clients. It runs as a single local server process, supports an
in-memory backend for isolated tests, and has a typed Rust implementation that
separates protocol handling, engine semantics, and storage.

The normal interface is the DynamoDB JSON HTTP endpoint. The internal crate
boundaries are intended to make behavior reviewable when compatibility gaps need
to be investigated.

## Features

- DynamoDB JSON endpoint on `/`, accepting `application/x-amz-json-1.0` and
  `application/json`.
- `X-Amz-Target` operation routing for DynamoDB and DynamoDB Streams request
  shapes.
- AWS SDK request-shape mode, `--compat aws-sdk`, enabled by default. This
  validates SigV4 header shape but does not verify signatures.
- Relaxed local testing mode, `--compat fast-tests`, for unsigned local
  requests.
- In-memory storage backend, used by default.
- SQLite storage backend enabled with `--db-path`.
- Optional SQLite payload encryption with `--encryption-key-file`.
- Optional local observability with structured event logging and admin
  endpoints when enabled with `--observability`, `--log-file`, and
  `--admin-api`.
- Table lifecycle operations: `CreateTable`, `DescribeTable`, `ListTables`,
  and `DeleteTable`.
- Item operations: `PutItem`, `GetItem`, `DeleteItem`, and `UpdateItem`.
- `Scan` and `Query`, including limit-based pagination, top-level and nested
  projections, and the implemented key-condition forms.
- Expression support for the implemented subset: attribute paths, condition
  evaluation, projection expressions, and `SET`/`REMOVE`/`ADD`/`DELETE` update
  sections.
- Secondary index support for configured GSIs and LSIs in the memory and SQLite
  backends.
- Basic batch and transaction APIs: `BatchGetItem`, `BatchWriteItem`,
  `TransactGetItems`, and `TransactWriteItems`.
- Local TTL utilities: `UpdateTimeToLive`, `DescribeTimeToLive`, and
  deterministic `SweepTimeToLive`.
- Local single-shard stream utilities backed by in-process state:
  `ListStreams`, `DescribeStream`, `GetShardIterator`, and `GetRecords`.
- Consumed-capacity response fields based on local item-size estimates.

## Quick start

Install the server binary from the repository default branch:

```bash
cargo install --git https://github.com/ryzhov-artem/rust_db.git rustdb-server --locked
```

This installs the `rustdb-server` package from the repository default branch
and places the `rustdb-server` executable in Cargo's binary directory. It does
not install `rustdbctl`, and it does not combine feature branches.

Start with default settings:

```bash
rustdb-server serve
```

Bind explicitly to localhost port 8002:

```bash
rustdb-server serve --host 127.0.0.1 --port 8002
```

Use persistent SQLite storage:

```bash
rustdb-server serve --db-path data/rustdb.sqlite
```

Check the health endpoint:

```bash
curl http://127.0.0.1:8002/
```

Expected response:

```json
{"status":"ok","service":"rustdb"}
```

## Installation variants

Until these features are merged into a release branch or tag, select the build
by branch name:

```bash
# default server from main
cargo install --git https://github.com/ryzhov-artem/rust_db.git rustdb-server --locked --force

# observability-enabled server
cargo install --git https://github.com/ryzhov-artem/rust_db.git --branch feat/observability-backend rustdb-server --locked --force

# rustdbctl from the observability branch
cargo install --git https://github.com/ryzhov-artem/rust_db.git --branch feat/observability-backend rustdb-cli --bin rustdbctl --locked --force

# encryption-enabled server
cargo install --git https://github.com/ryzhov-artem/rust_db.git --branch feat/encryption rustdb-server --locked --force

# combined observability + encryption server
cargo install --git https://github.com/ryzhov-artem/rust_db.git --branch feat/observability-encryption rustdb-server --locked --force

# rustdbctl from the combined branch
cargo install --git https://github.com/ryzhov-artem/rust_db.git --branch feat/observability-encryption rustdb-cli --bin rustdbctl --locked --force
```

For reproducible installs, prefer a release tag once one exists:

```bash
cargo install --git https://github.com/ryzhov-artem/rust_db.git --tag v2.0.0 rustdb-server --locked
```

## AWS CLI example

Use DynamoDB CLI commands against the local endpoint for operations RustDB
currently supports:

```bash
AWS_ACCESS_KEY_ID=test \
AWS_SECRET_ACCESS_KEY=test \
aws dynamodb list-tables \
  --region us-east-1 \
  --endpoint-url http://127.0.0.1:8002
```

## Node.js AWS SDK v3 example

```js
const {
  DynamoDBClient,
  ListTablesCommand,
} = require("@aws-sdk/client-dynamodb");

const client = new DynamoDBClient({
  endpoint: "http://127.0.0.1:8002",
  region: "us-east-1",
  credentials: {
    accessKeyId: "test",
    secretAccessKey: "test",
  },
});

async function main() {
  const result = await client.send(new ListTablesCommand({}));
  console.log(result.TableNames);
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
```

## Architecture

The request path is:

```text
HTTP adapter -> protocol DTOs -> typed Request enum -> engine semantics -> storage trait -> memory/SQLite backend
```

The HTTP adapter validates local request shape, accepts DynamoDB-style JSON, and
routes by `X-Amz-Target`. Protocol DTOs decode AWS-shaped JSON into typed Rust
requests. The engine applies the implemented validation and operation
semantics. Storage is accessed through a trait, with memory and SQLite
implementations behind it.

## Workspace layout

The main implementation lives in the Rust workspace under `rustdb/`. Related
test tooling lives at the repository root:

- `crates/protocol` - attribute values, operation DTOs, request/response types,
  and AWS-style JSON encoding.
- `crates/storage` - storage trait, operation results, capacity helpers, and
  shared storage types.
- `crates/storage-memory` - deterministic in-memory backend.
- `crates/storage-sqlite` - persistent SQLite backend.
- `crates/engine` - implemented table, item, query, scan, expression, batch,
  transaction, stream, TTL, and utility semantics.
- `crates/http` - Axum HTTP adapter and compatibility modes.
- `crates/server` - `rustdb-server` CLI and runtime startup.
- `node_projects/aws-sdk-smoke` - CommonJS AWS SDK v3 smoke, conformance, and
  benchmark scripts.

The repository root contains a thin Cargo package so `cargo install --git` can
install `rustdb-server` directly.

## Storage backends

Memory storage is the default. It is non-persistent and suitable for isolated
local tests and throwaway integration environments.

SQLite storage is enabled with `--db-path`:

```bash
rustdb-server serve --db-path data/rustdb.sqlite
```

SQLite stores table metadata, canonical encoded keys, item JSON, and secondary
index rows. RustDB validation rules remain in the protocol and engine layers,
not in SQLite-specific code.

## Compatibility notes

- In `aws-sdk` mode, RustDB accepts the AWS SDK request shape and validates the
  presence and shape of SigV4-related headers, but SigV4 is not
  cryptographically verified. The local server validates request structure, not
  AWS credentials.
- The default bind address is `127.0.0.1`.
- Do not expose RustDB publicly as a secured database.
- Some DynamoDB features are partial or roadmap items. The current goal is
  practical local test coverage for selected DynamoDB APIs, not full service
  parity.
- `ExecuteStatement` / PartiQL is represented in the protocol surface but is
  not implemented as a DynamoDB-compatible query engine.
- Error messages and validation ordering may differ from DynamoDB.

## Development

Run Rust checks from the workspace:

```bash
cd rustdb
cargo fmt
cargo test
cargo clippy --workspace --all-targets
```

Run the server from source:

```bash
cd rustdb
cargo run -p rustdb-server -- serve --host 127.0.0.1 --port 8002
```

Run AWS SDK smoke tests from another terminal:

```bash
cd node_projects/aws-sdk-smoke
npm install
npm run test:rustdb
npm run test:expressions
npm run test:indexes
npm run test:batch-transactions
```

The smoke project defaults to `http://127.0.0.1:8002`. Override it with
`DYNAMODB_ENDPOINT` when comparing other local targets.

## Roadmap

- Deeper DynamoDB conformance coverage.
- PartiQL / `ExecuteStatement`.
- More exact capacity, throttling, and validation-order behavior.
- SQLite concurrency improvements.
- More documentation and application examples.

## License

MIT OR Apache-2.0
