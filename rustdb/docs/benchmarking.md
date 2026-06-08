# Benchmark Harness

Phase 11 adds a dedicated benchmark harness separate from conformance. The
conformance suite answers "does this behavior match closely enough?" The
benchmark suite answers "how much latency and throughput do local test
workflows see through the AWS SDK?"

The first benchmark layer is SDK-realistic: it uses
`@aws-sdk/client-dynamodb`, signed local requests, and real DynamoDB JSON. A raw
HTTP benchmark can be added later when RustDB is fast enough that AWS SDK
overhead hides server/storage differences.

## Targets

Start targets from `/Users/artemrizhov/Desktop/winc/dynamo` when running normal
operation benchmarks:

```bash
PORT=8000 ./test/bin/run-dynamodb-local.sh
PORT=8001 ./test/bin/run-dynoxide.sh
PORT=8002 ./test/bin/run-rustdb.sh
```

The target endpoint variables are:

```bash
RUSTDB_ENDPOINT=http://localhost:8002
DYNOXIDE_ENDPOINT=http://localhost:8001
DDB_LOCAL_ENDPOINT=http://localhost:8000
```

## Operation Benchmark

Run RustDB only:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run bench:rustdb
```

Run all local targets:

```bash
RUSTDB_ENDPOINT=http://localhost:8002 \
DYNOXIDE_ENDPOINT=http://localhost:8001 \
DDB_LOCAL_ENDPOINT=http://localhost:8000 \
npm run bench:local
```

Tune the run:

```bash
BENCH_WARMUP=100 \
BENCH_ITERATIONS=1000 \
BENCH_CONCURRENCY=1 \
BENCH_BATCH_SIZE=5 \
BENCH_REPORT=../../reports/benchmarks/local.json \
npm run bench:local
```

Useful filters:

```bash
npm run bench -- --list
npm run bench -- --target=rustdb --operations=PutItem,GetItem,Query
npm run bench -- --targets=rustdb,ddb-local --iterations=200 --warmup=25
```

The harness reports:

- `ops/sec`
- `min`
- `mean`
- `p50`
- `p95`
- `p99`
- `max`
- error count

## Startup Benchmark

Startup timing is separate because it must spawn and stop target processes:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/node_projects/aws-sdk-smoke
npm run bench:startup -- --target=rustdb
```

For all local targets:

```bash
npm run bench:startup -- --targets=rustdb,dynoxide,ddb-local
```

The startup benchmark:

1. Verifies the endpoint is not already responding.
2. Spawns the matching script from `test/bin`.
3. Starts the timer.
4. Polls `ListTables`.
5. Stops the timer on the first successful response.
6. Terminates the spawned process group.

For RustDB, the startup measurement uses `test/bin/run-rustdb.sh`, which runs
`cargo run`. If Rust needs to compile, compile time is included. Build first
when measuring warm developer startup:

```bash
cd /Users/artemrizhov/Desktop/winc/dynamo/rustdb
cargo build -p rustdb-server
```

## Current Operations

| Operation | Shape |
| --- | --- |
| `PutItem` | One item write with a unique key. |
| `GetItem` | Point read over pre-seeded items. |
| `UpdateItem` | `SET` update over pre-seeded items. |
| `Query` | Partition query with `Limit=25`. |
| `Scan` | Table scan with `Limit=25`. |
| `BatchWriteItem` | Batch put with configurable batch size. |
| `BatchGetItem` | Batch point reads with projection. |
| `TransactWriteItems` | One put plus one update per transaction. |
| `TransactGetItems` | Two item reads per transaction. |
| `GsiQuery` | Query against `GsiEmailCreated`. |
| `LsiQuery` | Query against `LsiStatus`. |

## Interpretation Rules

- Do not compare numbers from different machines or Node versions as absolute
  truth.
- Use the same `BENCH_WARMUP`, `BENCH_ITERATIONS`, `BENCH_CONCURRENCY`, and
  `BENCH_BATCH_SIZE` across targets.
- Run targets one at a time before using concurrent benchmark mode.
- Treat SDK-realistic numbers as local-test user experience, not pure engine
  throughput.
- Use startup benchmarks separately from operation latency benchmarks.
- Save JSON reports when comparing changes over time.
