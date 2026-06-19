#!/usr/bin/env bash
set -euo pipefail

PID="${1:-}"

if [ -z "$PID" ]; then
  PID="$(pgrep -f "rustdb-server serve" | head -n 1 || true)"
fi

if [ -z "$PID" ]; then
  echo "rustdb-server is not running"
  exit 1
fi

if ! ps -p "$PID" >/dev/null 2>&1; then
  echo "process does not exist: $PID"
  exit 1
fi

echo "| PID | RSS KiB | Command |"
echo "| ---: | ---: | --- |"
ps -o pid= -o rss= -o command= -p "$PID" | awk '{$1=$1; print "| " $1 " | " $2 " | " substr($0, index($0,$3)) " |"}'
