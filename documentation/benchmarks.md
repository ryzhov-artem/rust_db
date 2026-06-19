# RustDB Benchmarks

Benchmarks are separate from conformance. Conformance answers "does this behavior match the expected shape?" Benchmarks answer "how fast is this local target for a repeated workload?"

Benchmark numbers are local-environment measurements for the selected cases only. They are not a general DynamoDB compatibility or production-performance claim.

## Targets

The default target endpoints are:

```text
RustDB:         http://localhost:8002
Dynoxide:       http://localhost:8001
DynamoDB Local: http://localhost:8000
```

Use the lifecycle scripts to start or stop local targets:

```bash
scripts/start-rustdb.sh
scripts/start-dynoxide.sh
scripts/start-ddb-local.sh
scripts/stop-local-targets.sh
```

Runtime logs are written to `documents/logs/`. PID files are written to `target/local-services/`.

## Running

Run the RustDB benchmark suite:

```bash
cd node_projects/aws-sdk-smoke
npm run bench:rustdb
```

Run startup measurements only:

```bash
cd node_projects/aws-sdk-smoke
npm run bench:startup
```

Run all local comparison targets:

```bash
cd node_projects/aws-sdk-smoke
npm run bench:local
```

Reports are written by default to:

```text
documents/reports/benchmarks/
```

## Metrics

The benchmark runner reports:

- `ops/sec`: completed SDK operations per second for the measured loop.
- `p50`, `p95`, `p99`: latency percentiles for individual operations.
- `mean`: average operation latency.
- `startup`: time until the first `ListTables` call succeeds.
- `idle RSS`: best-effort process RSS after startup readiness.
- `binary`: target binary or jar size when discoverable.

## Workloads

Current workload names:

```text
PutItem
GetItem
UpdateItem
Query
Scan
BatchWriteItem
BatchGetItem
TransactWriteItems
TransactGetItems
GsiQuery
LsiQuery
```

Select targets and operations explicitly when comparing:

```bash
BENCH_TARGETS=rustdb,dynoxide,ddb-local \
BENCH_OPERATIONS=PutItem,GetItem,Query,Scan \
BENCH_ITERATIONS=1000 \
BENCH_CONCURRENCY=4 \
node scripts/benchmark.cjs
```
