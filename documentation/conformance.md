# RustDB Conformance

RustDB has two conformance layers:

1. The local AWS SDK smoke/conformance runner in `node_projects/aws-sdk-smoke`.
2. An optional external endpoint-agnostic suite cached under `documents/cache`.

Passing these suites means compatibility with the covered cases only. It does not mean full DynamoDB compatibility.

## Local Runner

Start RustDB:

```bash
scripts/start-rustdb.sh
```

Run the RustDB conformance subset:

```bash
cd node_projects/aws-sdk-smoke
npm run conformance:rustdb
```

Run all local comparison targets if they are installed and started:

```bash
cd node_projects/aws-sdk-smoke
npm run conformance:local
```

Reports are written by default to:

```text
documents/reports/conformance/
```

Known divergences are tracked in:

```text
node_projects/aws-sdk-smoke/known-divergences.json
```

## External Suite

The bootstrap script caches `nubo-db/dynamodb-conformance` at a pinned commit under `documents/cache/dynamodb-conformance`.

```bash
scripts/bootstrap-dynamodb-conformance.sh
```

Run Tier 1 against RustDB:

```bash
CONFORMANCE_TARGET=rustdb CONFORMANCE_TIER=tier1 scripts/run-conformance.sh
```

The external suite currently requires Node 24 or newer. The wrapper writes metadata and JSON output to `documents/reports/conformance/`.

## Environment Variables

```bash
RUSTDB_ENDPOINT=http://localhost:8002
DYNOXIDE_ENDPOINT=http://localhost:8001
DDB_LOCAL_ENDPOINT=http://localhost:8000
```

The local runner uses `CONFORMANCE_TARGETS`. The external wrapper uses `CONFORMANCE_TARGET`.

## Recommended CI Shape

Keep default PR checks fast:

```bash
cargo fmt --check
cargo check --workspace
cargo test --workspace
scripts/start-rustdb.sh
cd node_projects/aws-sdk-smoke
npm ci
npm run test:rustdb
npm run conformance:rustdb
```

Run the external conformance suite manually or nightly until its Node 24 requirement and runtime cost are acceptable for every PR.
