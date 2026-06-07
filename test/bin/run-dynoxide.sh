#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEST_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
DYNOXIDE_DIR="$TEST_DIR/dynoxide"
DYNOXIDE_BIN="$TEST_DIR/dynoxide-bin/dynoxide"
PORT="${PORT:-8001}"
HOST="${HOST:-127.0.0.1}"

if [[ -n "${DYNOXIDE_DB_PATH:-}" ]]; then
  ARGS=(serve --host "$HOST" --port "$PORT" --db-path "$DYNOXIDE_DB_PATH")
else
  ARGS=(serve --host "$HOST" --port "$PORT")
fi

if [[ -x "$DYNOXIDE_BIN" ]]; then
  exec "$DYNOXIDE_BIN" "${ARGS[@]}"
fi

cd "$DYNOXIDE_DIR"
exec cargo run --release -- "${ARGS[@]}"
