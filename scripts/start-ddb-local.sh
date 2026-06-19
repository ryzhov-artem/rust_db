#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=local-target-common.sh
source "$SCRIPT_DIR/local-target-common.sh"

HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8000}"
DDB_DIR="$DYNAMO_DIR/test/dynamodb-local"
DDB_JAR="$DDB_DIR/DynamoDBLocal.jar"

if ! command -v java >/dev/null 2>&1; then
  echo "Java is required for DynamoDB Local."
  echo "DynamoDB Local v2.6.0+ requires JRE 17+."
  exit 1
fi

if [ ! -f "$DDB_JAR" ]; then
  echo "DynamoDB Local is not available: $DDB_JAR"
  exit 1
fi

start_service \
  ddb-local \
  "$HOST" \
  "$PORT" \
  env PORT="$PORT" \
  "$DYNAMO_DIR/test/bin/run-dynamodb-local.sh"
