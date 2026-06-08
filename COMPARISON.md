# DynamoDB Emulator Comparison Commands

This file keeps the baseline workflow repeatable. Each server should be run in
its own terminal.

## Start Targets

DynamoDB Local, official Java baseline:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo
PORT=8000 ./test/bin/run-dynamodb-local.sh
```

Dynoxide, existing Rust baseline:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo
PORT=8001 ./test/bin/run-dynoxide.sh
```

RustDB, our implementation:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo
PORT=8002 ./test/bin/run-rustdb.sh
```

## Smoke Test

Use the same raw request against any target by changing `ENDPOINT`.

```bash
ENDPOINT=http://localhost:8000
curl -sS "$ENDPOINT/" \
  -H 'content-type: application/x-amz-json-1.0' \
  -H 'x-amz-target: DynamoDB_20120810.ListTables' \
  -H 'x-amz-date: 20260605T000000Z' \
  -H 'authorization: AWS4-HMAC-SHA256 Credential=test/20260605/us-east-1/dynamodb/aws4_request, SignedHeaders=content-type;host;x-amz-date;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000' \
  --data '{}'
```

Expected broad shape:

```json
{"TableNames":[]}
```

Try all three:

```bash
for port in 8000 8001 8002; do
  ENDPOINT="http://localhost:$port"
  echo "$ENDPOINT"
  curl -sS "$ENDPOINT/" \
    -H 'content-type: application/x-amz-json-1.0' \
    -H 'x-amz-target: DynamoDB_20120810.ListTables' \
    -H 'x-amz-date: 20260605T000000Z' \
    -H 'authorization: AWS4-HMAC-SHA256 Credential=test/20260605/us-east-1/dynamodb/aws4_request, SignedHeaders=content-type;host;x-amz-date;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000' \
    --data '{}'
  echo
done
```

## AWS CLI Alternative

If the AWS CLI is installed:

```bash
aws dynamodb list-tables \
  --endpoint-url http://localhost:8000 \
  --region us-east-1
```

Set `--endpoint-url` to `http://localhost:8001` for Dynoxide and
`http://localhost:8002` for RustDB.

## Conformance Harness

The Node.js AWS SDK project contains the Phase 10 endpoint-agnostic conformance
harness. Start the targets above, then run:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
RUSTDB_ENDPOINT=http://127.0.0.1:8002 \
DYNOXIDE_ENDPOINT=http://127.0.0.1:8001 \
DDB_LOCAL_ENDPOINT=http://127.0.0.1:8000 \
npm run conformance:local
```

RustDB-only quick check:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run conformance:rustdb
```

The compatibility table and known divergence registry live in
`rustdb/docs/conformance.md`.

## Benchmark Harness

Use benchmarks after conformance is green. The benchmark harness measures
repeated warm AWS SDK operations and can separately measure script-to-ready
startup time.

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
BENCH_WARMUP=100 \
BENCH_ITERATIONS=1000 \
RUSTDB_ENDPOINT=http://localhost:8002 \
DYNOXIDE_ENDPOINT=http://localhost:8001 \
DDB_LOCAL_ENDPOINT=http://localhost:8000 \
npm run bench:local
```

Startup timing example:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run bench:startup -- --target=rustdb
```

Full benchmark notes live in `rustdb/docs/benchmarking.md`.
