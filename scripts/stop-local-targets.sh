#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=local-target-common.sh
source "$SCRIPT_DIR/local-target-common.sh"

if [ "$#" -eq 0 ]; then
  set -- rustdb dynoxide ddb-local
fi

for name in "$@"; do
  stop_service "$name"
done
