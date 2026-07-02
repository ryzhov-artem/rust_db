# RustDB

RustDB is a local DynamoDB-compatible test server written in Rust.

RustDB is intended for local development and integration testing. It is not a
production DynamoDB replacement, and compatibility is intentionally growing in
phases.

This `feature-simd` branch adds local checksum diagnostics and SQLite row
checksum support on top of the observability and encryption work. The checksum
work is intended for local integrity testing and Raspberry Pi / AArch64
experiments; it is not a DynamoDB API feature.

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
- Optional SQLite row payload checksums with `--sqlite-row-checksums crc32c`.
- CRC32C checksum crate with scalar fallback and AArch64 CRC acceleration when
  the target is AArch64 Linux and the CPU reports the `crc` feature.
- `rustdbctl` checksum diagnostics for backend detection, CRC32C calculation,
  simple throughput checks, SQLite row-checksum migration/status/verification,
  and snapshot verification.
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
- Snapshot manifests for SQLite snapshots, recording file size and CRC32C.
- Consumed-capacity response fields based on local item-size estimates.

## Quick start

Install the server binary from this branch:

```bash
cargo install \
  --git https://github.com/ryzhov-artem/rust_db.git \
  --branch feature-simd \
  rustdb-server \
  --locked
```

Install the optional admin/checksum CLI from the same branch:

```bash
cargo install \
  --git https://github.com/ryzhov-artem/rust_db.git \
  --branch feature-simd \
  rustdb-server \
  --features cli \
  --bin rustdbctl \
  --locked
```

The first command installs `rustdb-server`. The second installs the `rustdbctl`
binary from the same root package with the `cli` feature enabled.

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

Use persistent SQLite storage with CRC32C row checksums:

```bash
rustdb-server serve \
  --db-path data/rustdb.sqlite \
  --sqlite-row-checksums crc32c
```

`--sqlite-row-checksums` requires `--db-path`; row checksums are not used by the
in-memory backend.

Check the health endpoint:

```bash
curl http://127.0.0.1:8002/
```

Expected response:

```json
{"status":"ok","service":"rustdb"}
```

## Installation variants

Until feature branches are merged into a release branch or tag, select the
build by branch name:

```bash
# default server from main
cargo install --git https://github.com/ryzhov-artem/rust_db.git rustdb-server --locked --force

# feature-simd server with observability, encryption, and checksum support
cargo install --git https://github.com/ryzhov-artem/rust_db.git --branch feature-simd rustdb-server --locked --force

# rustdbctl from feature-simd
cargo install --git https://github.com/ryzhov-artem/rust_db.git --branch feature-simd rustdb-server --features cli --bin rustdbctl --locked --force
```

For reproducible installs, prefer a release tag once one exists:

```bash
cargo install --git https://github.com/ryzhov-artem/rust_db.git --tag v3.0.0 rustdb-server --locked
```

## Checksum usage

Inspect the selected checksum backend:

```bash
rustdbctl checksum backend
```

On AArch64 Linux with the CRC extension, the expected backend is
`aarch64-crc`. Otherwise RustDB uses the scalar C implementation. Force the
portable scalar path when comparing behavior or measuring overhead:

```bash
RUSTDB_CHECKSUM_BACKEND=scalar rustdbctl checksum backend
```

Calculate CRC32C for a string, file, or stdin:

```bash
rustdbctl checksum crc32c --string 123456789
rustdbctl checksum crc32c --file data/rustdb.sqlite
cat data.bin | rustdbctl checksum crc32c --stdin
```

Run a simple local checksum throughput check:

```bash
rustdbctl checksum bench --size 1048576 --iterations 1000
```

Enable row checksums for an existing stopped SQLite database:

```bash
rustdbctl sqlite checksum enable \
  --db-path data/rustdb.sqlite \
  --backup data/rustdb-before-checksums.sqlite \
  --require-stopped-check \
  --yes
```

Inspect or verify SQLite row checksums:

```bash
rustdbctl sqlite checksum status --db-path data/rustdb.sqlite
rustdbctl sqlite checksum verify --db-path data/rustdb.sqlite
```

When the server runs with `--admin-api`, checksum status is also available over
HTTP:

```bash
curl http://127.0.0.1:8002/_rustdb/admin/checksum
rustdbctl checksum status
```

Verify a SQLite snapshot manifest:

```bash
rustdbctl snapshot verify --path data/snapshot.sqlite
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

Checksum-specific flow on this branch:

```text
SQLite payload string -> rustdb-checksum CRC32C -> item_crc32c / projection_crc32c column
SQLite snapshot file -> rustdb-checksum CRC32C -> adjacent snapshot JSON manifest
```

`rustdb-checksum` exposes a safe Rust API over `&[u8]`. It always builds the
scalar C backend. On AArch64 Linux it also builds an ARM ACLE CRC backend and
selects it at runtime only when `std::arch::is_aarch64_feature_detected!("crc")`
reports support. The current RustDB backend uses ARM CRC instructions for
8-byte, 4-byte, and byte tail updates. PMULL is not used in this branch.

## Workspace layout

The main implementation lives in the Rust workspace under `rustdb/`. Related
test tooling lives at the repository root:

- `crates/protocol` - attribute values, operation DTOs, request/response types,
  and AWS-style JSON encoding.
- `crates/checksum` - CRC32C implementation, scalar/AArch64 backend dispatch,
  examples, and Criterion benchmark.
- `crates/cli` - `rustdbctl` admin, checksum, SQLite checksum, and snapshot
  verification commands.
- `crates/crypto` - local SQLite payload encryption support.
- `crates/observability` - structured event and metrics support.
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

With `--sqlite-row-checksums crc32c`, SQLite stores `item_crc32c` for base table
payloads and `projection_crc32c` for secondary-index projection payloads.
RustDB recomputes those values on reads and reports a storage error when a
stored payload checksum no longer matches. Existing SQLite databases must be
migrated with `rustdbctl sqlite checksum enable` or started without row
checksums.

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
- CRC32C detects accidental payload corruption. It is not a cryptographic
  authentication mechanism and does not replace payload encryption or keyed
  integrity.
- SQLite row checksums and snapshot manifests are RustDB-local diagnostics.
  They are not part of DynamoDB compatibility.

## Development

Run Rust checks from the workspace:

```bash
cd rustdb
cargo fmt
cargo test
cargo clippy --workspace --all-targets
cargo test -p rustdb-checksum
cargo test -p rustdb-storage-sqlite row_checksum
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

Run the checksum benchmark:

```bash
cd rustdb
cargo bench -p rustdb-checksum --bench crc32c
```

The smoke project defaults to `http://127.0.0.1:8002`. Override it with
`DYNAMODB_ENDPOINT` when comparing other local targets.

## Roadmap

- Deeper DynamoDB conformance coverage.
- PartiQL / `ExecuteStatement`.
- More exact capacity, throttling, and validation-order behavior.
- SQLite concurrency improvements.
- More exact checksum metrics for admin endpoints.
- Optional PMULL/folding checksum experiments for large snapshots or backup
  files if benchmarks justify the complexity.
- More documentation and application examples.

## License

MIT OR Apache-2.0
