#!/usr/bin/env bash
set -euo pipefail

TARGET="${CONFORMANCE_TARGET:-rustdb}"
TIER="${CONFORMANCE_TIER:-tier1}"
REPORT_DIR="${CONFORMANCE_REPORT_DIR:-documents/reports/conformance}"
CACHE_DIR="${DDB_CONFORMANCE_DIR:-documents/cache/dynamodb-conformance}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"

case "$TARGET" in
  rustdb)
    ENDPOINT="${RUSTDB_ENDPOINT:-http://127.0.0.1:8002}"
    ;;
  dynoxide)
    ENDPOINT="${DYNOXIDE_ENDPOINT:-http://127.0.0.1:8001}"
    ;;
  ddb-local)
    ENDPOINT="${DDB_LOCAL_ENDPOINT:-http://127.0.0.1:8000}"
    ;;
  *)
    ENDPOINT="${DYNAMODB_ENDPOINT:-}"
    if [ -z "$ENDPOINT" ]; then
      echo "Unknown target '$TARGET'. Set DYNAMODB_ENDPOINT for custom targets." >&2
      exit 1
    fi
    ;;
esac

case "$TIER" in
  tier1)
    NPM_SCRIPT="test:tier1"
    ;;
  tier2)
    NPM_SCRIPT="test:tier2"
    ;;
  tier3)
    NPM_SCRIPT="test:tier3"
    ;;
  all)
    NPM_SCRIPT="test"
    ;;
  quick)
    NPM_SCRIPT="test:quick"
    ;;
  gating)
    NPM_SCRIPT="test:gating"
    ;;
  *)
    echo "Unsupported tier '$TIER'. Use tier1, tier2, tier3, all, quick, or gating." >&2
    exit 1
    ;;
esac

if ! command -v node >/dev/null 2>&1; then
  echo "Node.js is required. The upstream suite currently requires Node >= 24." >&2
  exit 1
fi

NODE_MAJOR="$(node -p "process.versions.node.split('.')[0]")"
if [ "$NODE_MAJOR" -lt 24 ]; then
  echo "dynamodb-conformance requires Node >= 24; current Node major is $NODE_MAJOR." >&2
  exit 1
fi

scripts/bootstrap-dynamodb-conformance.sh

if [ ! -d "$CACHE_DIR/node_modules" ]; then
  npm --prefix "$CACHE_DIR" install
fi

mkdir -p "$REPORT_DIR"
JSON_REPORT="$REPORT_DIR/external-${TARGET}-${TIER}-${STAMP}.json"
META_REPORT="$REPORT_DIR/external-${TARGET}-${TIER}-${STAMP}.metadata.json"

set +e
DYNAMODB_ENDPOINT="$ENDPOINT" \
AWS_REGION="${AWS_REGION:-us-east-1}" \
AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}" \
AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}" \
npm --prefix "$CACHE_DIR" run "$NPM_SCRIPT" -- --reporter=json --outputFile="$PWD/$JSON_REPORT"
STATUS=$?
set -e

REPO_URL="${DDB_CONFORMANCE_REPO_URL:-https://github.com/nubo-db/dynamodb-conformance.git}" \
PINNED_COMMIT="${DDB_CONFORMANCE_COMMIT:-c090dc13d81ad05147056ea11258517e4615601a}" \
COMMAND_USED="DYNAMODB_ENDPOINT=$ENDPOINT npm --prefix $CACHE_DIR run $NPM_SCRIPT -- --reporter=json --outputFile=$JSON_REPORT" \
TARGET="$TARGET" \
ENDPOINT="$ENDPOINT" \
TIER="$TIER" \
JSON_REPORT="$JSON_REPORT" \
META_REPORT="$META_REPORT" \
STATUS="$STATUS" \
node -e '
const fs = require("node:fs");
const metadata = {
  generatedAt: new Date().toISOString(),
  upstreamRepository: process.env.REPO_URL,
  upstreamCommit: process.env.PINNED_COMMIT,
  command: process.env.COMMAND_USED,
  target: process.env.TARGET,
  endpoint: process.env.ENDPOINT,
  tier: process.env.TIER,
  jsonReport: process.env.JSON_REPORT,
  exitStatus: Number(process.env.STATUS)
};
fs.writeFileSync(process.env.META_REPORT, `${JSON.stringify(metadata, null, 2)}\n`);
'

echo "External conformance JSON report: $JSON_REPORT"
echo "External conformance metadata:    $META_REPORT"
exit "$STATUS"
