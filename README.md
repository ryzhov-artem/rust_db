# DynamoDB Emulator Research Workspace

This folder is a local workspace for comparing DynamoDB-compatible engines and
building a Rust implementation focused on fast test environments.

## Layout

- `test/dynoxide` - shallow clone of Dynoxide, the Rust SQLite-backed baseline.
- `test/dynoxide-bin` - prebuilt Dynoxide binary for this macOS arm64 machine.
- `test/dynamodb-local` - extracted official DynamoDB Local v3 archive.
- `test/bin` - helper scripts for running comparison targets.
- `rustdb` - our Rust skeleton for a DynamoDB-compatible test engine.
- `COMPARISON.md` - repeatable commands for running and smoke-testing all
  targets.
- `rustdb/docs/conformance.md` - Phase 10 conformance harness usage,
  compatibility table, and divergence registry.
- `rustdb/docs/benchmarking.md` - Phase 11 benchmark harness usage for
  operation latency and startup timing.

## Baseline Targets

Start official DynamoDB Local:

```bash
PORT=8000 ./test/bin/run-dynamodb-local.sh
```

Start Dynoxide from the cloned source:

```bash
PORT=8001 ./test/bin/run-dynoxide.sh
```

Start our project after it grows a real HTTP implementation:

```bash
PORT=8002 ./test/bin/run-rustdb.sh
```

AWS documentation currently recommends DynamoDB Local v3.x for local testing and
notes that v2.6.0+ requires JRE 17 or newer.

See `COMPARISON.md` for exact commands to start all targets and run the same
smoke request or conformance harness against each one.
