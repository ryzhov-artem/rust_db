#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=local-target-common.sh
source "$SCRIPT_DIR/local-target-common.sh"

HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8002}"
COMPAT="${COMPAT:-aws-sdk}"
STORAGE="${STORAGE:-}"

if ! command -v cargo >/dev/null 2>&1; then
  echo "cargo is required to start RustDB from this checkout"
  echo "Install Rust with rustup: https://rustup.rs"
  exit 1
fi

start_service \
  rustdb \
  "$HOST" \
  "$PORT" \
  env HOST="$HOST" PORT="$PORT" COMPAT="$COMPAT" STORAGE="$STORAGE" \
  DB_PATH="${DB_PATH:-}" POSTGRES_URL="${POSTGRES_URL:-}" \
  RUSTDB_POSTGRES_URL="${RUSTDB_POSTGRES_URL:-}" \
  "$DYNAMO_DIR/test/bin/run-rustdb.sh"
