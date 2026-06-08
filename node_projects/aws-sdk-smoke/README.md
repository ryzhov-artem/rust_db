# AWS SDK Smoke Tests

Small CommonJS project for checking local DynamoDB-compatible targets through
the JavaScript AWS SDK v3.

## Install

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm install
```

This project keeps npm's cache in
`/Users/artemrizhov/Desktop/winc/dynamo/node_projects/.npm-cache`, so package
installation does not need `sudo`.

## RustDB

Start RustDB in another terminal:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo
PORT=8002 ./test/bin/run-rustdb.sh
```

Run the SDK smoke test:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run test:rustdb
npm run test:expressions
npm run test:indexes
npm run test:batch-transactions
```

The default endpoint is `http://127.0.0.1:8002`. Override it when comparing
other targets:

```bash
DYNAMODB_ENDPOINT=http://127.0.0.1:8000 npm run test:rustdb
DYNAMODB_ENDPOINT=http://127.0.0.1:8001 npm run test:rustdb
DYNAMODB_ENDPOINT=http://127.0.0.1:8002 npm run test:rustdb
```

## Conformance Harness

The conformance harness runs endpoint-agnostic AWS SDK checks and prints a
Markdown result table. It defaults to RustDB:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run conformance:rustdb
```

Compare all local targets after starting them in separate terminals:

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

Known divergences are reported as `KNOWN` by default and do not fail the run.
Use `--include-known` to execute them anyway.

## Benchmark Harness

The benchmark harness is separate from conformance. It measures repeated warm
operations through the AWS SDK and reports `ops/sec`, `p50`, `p95`, `p99`, and
related latency statistics.

RustDB only:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run bench:rustdb
```

All local targets:

```bash
RUSTDB_ENDPOINT=http://localhost:8002 \
DYNOXIDE_ENDPOINT=http://localhost:8001 \
DDB_LOCAL_ENDPOINT=http://localhost:8000 \
npm run bench:local
```

Useful controls:

```bash
npm run bench -- --list
npm run bench -- --target=rustdb --operations=PutItem,GetItem,Query
BENCH_WARMUP=100 BENCH_ITERATIONS=1000 BENCH_REPORT=../../reports/benchmarks/rustdb.json npm run bench:rustdb
npm run bench:startup -- --target=rustdb
```

See `/Users/artemrizhov/Desktop/winc/dynamo/rustdb/docs/benchmarking.md` for
the full benchmark workflow and interpretation rules.
