#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=local-target-common.sh
source "$SCRIPT_DIR/local-target-common.sh"

HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8001}"
DYNOXIDE_BIN="$DYNAMO_DIR/test/dynoxide-bin/dynoxide"
DYNOXIDE_DIR="$DYNAMO_DIR/test/dynoxide"

if [ ! -x "$DYNOXIDE_BIN" ] && [ ! -d "$DYNOXIDE_DIR" ]; then
  echo "Dynoxide is not available."
  echo "Expected binary: $DYNOXIDE_BIN"
  echo "Expected source checkout: $DYNOXIDE_DIR"
  exit 1
fi

start_service \
  dynoxide \
  "$HOST" \
  "$PORT" \
  env HOST="$HOST" PORT="$PORT" DYNOXIDE_DB_PATH="${DYNOXIDE_DB_PATH:-}" \
  "$DYNAMO_DIR/test/bin/run-dynoxide.sh"
