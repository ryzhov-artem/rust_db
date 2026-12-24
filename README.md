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

| Installation | What you get |
| --- | --- |
| [crates.io](https://crates.io/crates/rustdb-cli/2.0.0) · `cargo install --locked rustdb-cli --version 2.0.0` | Only `rustdbctl` 2.0.0, a standalone diagnostic client. You need a separate database server. |
| [Signed Debian 13 (Trixie) ARM64 repository](https://apt.ryzhov.website/) · `rdynamo` | System-wide `rustdb-server` and `rustdbctl`. The tested pair is 3.0.0. |
| [Git revision `fd20edd`](https://github.com/ryzhov-artem/rust_db/tree/fd20edd310af24ca383963740689d7f5d6fd6931) · `--bin rustdb-server` | Cargo builds `rustdb-server` 2.0.0 from the pinned Git source. Only the standalone client above comes from crates.io. |

### System-wide Debian installation

Configure the [signed Trixie repository](https://apt.ryzhov.website/) first.
Installing `rdynamo` may configure the `rdynamo-server` systemd service.
Skip this step if you only want the temporary Cargo test below.

```bash
sudo apt update
sudo apt install rdynamo
/usr/bin/rustdb-server --version
/usr/bin/rustdbctl --version
```

### Isolated in-memory test

Choose **one** pair below. Make sure port 18002 is free. Wait for terminal A
to show `http://127.0.0.1:18002` before running the client in terminal B.
Omitting `--db-path` keeps test data in memory. The explicit paths bypass
`PATH` so you know which client runs.

When finished, press **Ctrl+C in terminal A** to stop only the foreground
test server. This discards the in-memory data.

#### Cargo client and Git server (2.0.0)

On December 22, 2026, installing the Git package on Fedora 45 under QEMU
failed with a `rustdbctl` name collision. Cargo found
two binary targets in the [root package](https://github.com/ryzhov-artem/rust_db/blob/fd20edd310af24ca383963740689d7f5d6fd6931/Cargo.toml)
(`rustdb-server` and `rustdbctl`). Even though the CLI target requires the
`cli` feature, Cargo checked its name against the crates.io client already
in the same install root. `--bin rustdb-server` preserves that client.

In **terminal A** (Bash), install both tools in a temporary directory.
The `printf` command prints the assignment to copy into terminal B.

```bash
LAB="$(mktemp -d)"
cargo install --locked rustdb-cli --version 2.0.0 --root "$LAB/cargo"
cargo install --locked \
  --root "$LAB/cargo" \
  --git https://github.com/ryzhov-artem/rust_db.git \
  --rev fd20edd310af24ca383963740689d7f5d6fd6931 \
  --bin rustdb-server rustdb-server

printf 'LAB=%q\n' "$LAB"
"$LAB/cargo/bin/rustdb-server" serve --host 127.0.0.1 --port 18002 --admin-api
```

In **terminal B** (Bash), paste and run the printed `LAB=...` line first.
Then run the standalone client.

```bash
"$LAB/cargo/bin/rustdbctl" --endpoint http://127.0.0.1:18002 health
"$LAB/cargo/bin/rustdbctl" --endpoint http://127.0.0.1:18002 metrics
"$LAB/cargo/bin/rustdbctl" --endpoint http://127.0.0.1:18002 events
```

#### Packaged server and client (3.0.0)

In **terminal A**, start a separate foreground process without changing
the systemd service.

```bash
/usr/bin/rustdb-server serve --host 127.0.0.1 --port 18002 --admin-api
```

In **terminal B**, use the packaged client. Run `checksum status` only with
the verified 3.0.0 server and client pair.

```bash
/usr/bin/rustdbctl --endpoint http://127.0.0.1:18002 health
/usr/bin/rustdbctl --endpoint http://127.0.0.1:18002 metrics
/usr/bin/rustdbctl --endpoint http://127.0.0.1:18002 events
/usr/bin/rustdbctl --endpoint http://127.0.0.1:18002 checksum status
```

### Admin API compatibility

On Debian 13 ARM64, both clients (2.0.0 and 3.0.0) passed `health`, `metrics`
and `events` against both servers (2.0.0 and 3.0.0) with `--admin-api` enabled.
The 3.0.0 pair also passed `checksum status`.

For an existing installation, check `rustdb-server serve --help` for
`--admin-api`. In the Cargo test, `health` reports `"admin_api": true` and
`"storage": "memory"`.

HTTP 200 on `GET /` only confirms that the root endpoint responds. The older
[`main` server (0.2.0)](https://github.com/ryzhov-artem/rust_db/tree/927dea71e660d320e9dad50a63b2990f6437e5bb)
lacks admin routes. It returned HTTP 404 for admin requests, as did servers
2.0.0 and 3.0.0 started without `--admin-api`, even when `GET /` returned 200.

### Default endpoint for the SDK examples

The examples below use the default address `127.0.0.1:8002`. If RustDB
is already listening there, skip the startup command. Otherwise, in the
shell where you set `LAB`, run the Git build (or substitute
`/usr/bin/rustdb-server` for the Debian build).

```bash
"$LAB/cargo/bin/rustdb-server" serve --host 127.0.0.1 --port 8002
```

Check the root endpoint from another terminal.

```bash
curl http://127.0.0.1:8002/
```

Expected response:

```json
{"status":"ok","service":"rustdb"}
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
