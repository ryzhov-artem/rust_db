# RustDB Tests

This directory is reserved for cross-target tests.

Planned setup:

- point the same test suite at DynamoDB Local on `localhost:8000`
- point it at Dynoxide on `localhost:8001`
- point it at RustDB on `localhost:8002`

The first useful test harness should exercise only Tier 1 operations:

- create table
- put item
- get item
- delete item
- scan
- list tables
- describe table

