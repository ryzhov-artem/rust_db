# RustDB DynamoDB Emulator

This is the starter skeleton for a Rust DynamoDB-compatible emulator aimed at
local tests.

The design is intentionally split into small crates:

- `rustdb-protocol` - DynamoDB-like data model, operations, and error envelope.
- `rustdb-storage` - storage trait and table metadata contract.
- `rustdb-storage-memory` - fast in-memory backend for tests.
- `rustdb-engine` - operation semantics and validation layer.
- `rustdb-http` - future AWS JSON HTTP adapter.
- `rustdb-server` - future CLI/server entry point.

The first skeleton avoided third-party dependencies so it could compile before
committing to `axum`, `serde`, SQLite, or expression parsing crates.

## Intended Direction

1. Implement a small but real HTTP adapter using `X-Amz-Target`.
2. Add JSON protocol structs and AWS-compatible error mapping.
3. Build the in-memory backend first for fast tests.
4. Add SQLite only after the engine/storage boundary is stable.
5. Run the same test set against:
   - DynamoDB Local
   - Dynoxide
   - RustDB
