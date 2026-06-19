# RustDB Compatibility

RustDB is a local DynamoDB-compatible test server. The current goal is fast and useful application-test compatibility, not perfect AWS DynamoDB emulation.

## Current Compatibility Shape

| Area | Status | Notes |
| --- | --- | --- |
| Table lifecycle | Implemented subset | `CreateTable`, `DescribeTable`, `ListTables`, `DeleteTable` are covered by local tests. |
| Basic item CRUD | Implemented subset | `PutItem`, `GetItem`, `DeleteItem`, `UpdateItem` are supported for common SDK flows. |
| Query and Scan | Implemented subset | Includes limits, pagination, simple projections, sort direction, and basic key conditions. |
| Expressions | Partial | Common condition/update/projection expression forms are implemented; exact AWS parser parity is not complete. |
| Secondary indexes | Partial | GSI/LSI support is targeted at common test workloads. |
| Batch APIs | Partial | Batch get/write paths exist with local semantics. |
| Transactions | Partial | Transaction get/write paths exist; exact cancellation ordering and all AWS edge cases remain backlog. |
| SQLite backend | Partial | Persistent backend exists; validation rules stay in the engine layer. |
| Streams | Partial/local | Single-shard local model for tests. |
| TTL | Partial/local | Deterministic sweep support for local test workflows. |
| PartiQL | Not implemented | Tracked as a known divergence. |
| Exact validation order/messages | Not complete | Tier 3 compatibility remains backlog. |

## Compatibility Rules

- DynamoDB JSON protocol compatibility is owned by `rustdb-protocol`.
- DynamoDB validation and behavior are owned by `rustdb-engine`.
- Storage backends should store canonical keys and item JSON; they should not decide DynamoDB validation rules.
- Conformance reports are generated under `documents/reports/conformance/` and are intentionally not tracked.
- Every known divergence should be classified as intentional, backlog, or bug before public release.

## Recommended Review Loop

1. Run RustDB local conformance.
2. Run the same cases against DynamoDB Local and Dynoxide where supported.
3. Record any difference in `node_projects/aws-sdk-smoke/known-divergences.json`.
4. Update this compatibility document only for stable, project-level conclusions.
