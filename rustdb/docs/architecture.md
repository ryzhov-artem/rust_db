# Architecture Notes

The engine follows a clean boundary between DynamoDB semantics and storage.

```text
HTTP adapter
  -> protocol decoder
  -> operation router
  -> validation and expression planner
  -> engine
  -> storage trait
  -> memory/sqlite backends
```

## Design Rules

- Keep DynamoDB behavior out of the storage backends.
- Make the in-memory backend the reference for fast unit tests.
- Make SQLite a persistence backend, not the semantic owner.
- Cache parsed expressions after the expression grammar exists.
- Support selectable compatibility modes later:
  - `strict-dynamodb`
  - `dynamodb-local`
  - `fast-tests`

## Early Operation Priority

1. `CreateTable`
2. `DescribeTable`
3. `ListTables`
4. `PutItem`
5. `GetItem`
6. `DeleteItem`
7. `Scan`
8. `Query`
9. `UpdateItem`
10. batch and transaction APIs

