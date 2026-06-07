#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DYNAMO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
RUSTDB_DIR="$DYNAMO_DIR/rustdb"
PORT="${PORT:-8002}"
HOST="${HOST:-127.0.0.1}"
COMPAT="${COMPAT:-}"

ARGS=(serve --host "$HOST" --port "$PORT")
if [[ -n "$COMPAT" ]]; then
  ARGS+=(--compat "$COMPAT")
fi
if [[ -n "${DB_PATH:-}" ]]; then
  ARGS+=(--db-path "$DB_PATH")
fi

cd "$RUSTDB_DIR"
exec cargo run -p rustdb-server -- "${ARGS[@]}"
