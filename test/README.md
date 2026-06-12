# External Test Baselines

This directory keeps third-party DynamoDB-compatible engines next to the Rust
prototype so we can run the same tests against each endpoint.

## Dynoxide

Locations:

- `dynoxide` - shallow source clone
- `dynoxide-bin` - prebuilt macOS arm64 release binary

The repository is cloned shallowly. Build and run it with:

```bash
./bin/run-dynoxide.sh
```

The script uses the prebuilt binary when available and falls back to
`cargo run --release`. It uses Dynoxide's in-memory mode by default. Set
`DYNOXIDE_DB_PATH` if you need a persistent SQLite file.

## DynamoDB Local

Location: `dynamodb-local`

The official v3 archive is downloaded as `dynamodb_local_latest.tar.gz`, with
its SHA-256 file next to it. The extracted directory contains:

- `DynamoDBLocal.jar`
- `DynamoDBLocal_lib`

Run it with:

```bash
./bin/run-dynamodb-local.sh
```

The script defaults to `-sharedDb -inMemory` so tests do not leave state behind.
This baseline requires JRE 17+.
