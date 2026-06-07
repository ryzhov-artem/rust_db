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
