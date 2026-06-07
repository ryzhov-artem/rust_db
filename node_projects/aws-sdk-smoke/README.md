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
