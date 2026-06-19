#!/usr/bin/env bash
set -euo pipefail

REPO_URL="${DDB_CONFORMANCE_REPO_URL:-https://github.com/nubo-db/dynamodb-conformance.git}"
PINNED_COMMIT="${DDB_CONFORMANCE_COMMIT:-c090dc13d81ad05147056ea11258517e4615601a}"
CACHE_DIR="${DDB_CONFORMANCE_DIR:-documents/cache/dynamodb-conformance}"

mkdir -p "$(dirname "$CACHE_DIR")"

if ! command -v git >/dev/null 2>&1; then
  echo "git is required to bootstrap dynamodb-conformance" >&2
  exit 1
fi

if [ ! -d "$CACHE_DIR/.git" ]; then
  git clone "$REPO_URL" "$CACHE_DIR"
fi

git -C "$CACHE_DIR" fetch --depth 1 origin "$PINNED_COMMIT"
git -C "$CACHE_DIR" checkout --detach "$PINNED_COMMIT"

echo "Bootstrapped dynamodb-conformance"
echo "Repository: $REPO_URL"
echo "Commit:     $PINNED_COMMIT"
echo "Directory:  $CACHE_DIR"
