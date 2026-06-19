#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DYNAMO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
SERVICE_DIR="${RUSTDB_SERVICE_DIR:-$DYNAMO_DIR/target/local-services}"
LOG_DIR="${RUSTDB_LOG_DIR:-$DYNAMO_DIR/documents/logs}"

mkdir -p "$SERVICE_DIR" "$LOG_DIR"

pid_file() {
  echo "$SERVICE_DIR/$1.pid"
}

log_file() {
  echo "$LOG_DIR/$1.log"
}

pid_is_running() {
  local pid="$1"
  [ -n "$pid" ] && kill -0 "$pid" >/dev/null 2>&1
}

port_open() {
  local host="$1"
  local port="$2"
  (echo >"/dev/tcp/$host/$port") >/dev/null 2>&1
}

wait_for_port() {
  local name="$1"
  local host="$2"
  local port="$3"
  local timeout="${START_TIMEOUT_SECONDS:-30}"
  local deadline=$((SECONDS + timeout))

  while [ "$SECONDS" -lt "$deadline" ]; do
    if port_open "$host" "$port"; then
      return 0
    fi
    sleep 0.2
  done

  echo "$name did not open $host:$port within ${timeout}s"
  return 1
}

start_service() {
  local name="$1"
  local host="$2"
  local port="$3"
  shift 3

  local pidfile
  local logfile
  pidfile="$(pid_file "$name")"
  logfile="$(log_file "$name")"

  if [ -f "$pidfile" ]; then
    local old_pid
    old_pid="$(cat "$pidfile")"
    if pid_is_running "$old_pid"; then
      echo "$name already running: pid=$old_pid endpoint=http://$host:$port"
      return 0
    fi
    rm -f "$pidfile"
  fi

  if port_open "$host" "$port"; then
    echo "$name port is already open without a managed pid file: http://$host:$port"
    exit 1
  fi

  echo "Starting $name on http://$host:$port"
  nohup "$@" >"$logfile" 2>&1 &
  local pid="$!"
  echo "$pid" >"$pidfile"

  if ! wait_for_port "$name" "$host" "$port"; then
    echo "Startup log: $logfile"
    tail -n 80 "$logfile" || true
    pkill -TERM -P "$pid" >/dev/null 2>&1 || true
    kill "$pid" >/dev/null 2>&1 || true
    rm -f "$pidfile"
    exit 1
  fi

  echo "$name ready: pid=$pid endpoint=http://$host:$port log=$logfile"
}

stop_service() {
  local name="$1"
  local pidfile
  pidfile="$(pid_file "$name")"

  if [ ! -f "$pidfile" ]; then
    echo "$name not managed by these scripts"
    return 0
  fi

  local pid
  pid="$(cat "$pidfile")"
  if ! pid_is_running "$pid"; then
    echo "$name pid is not running: $pid"
    rm -f "$pidfile"
    return 0
  fi

  echo "Stopping $name: pid=$pid"
  pkill -TERM -P "$pid" >/dev/null 2>&1 || true
  kill "$pid" >/dev/null 2>&1 || true
  for _ in $(seq 1 20); do
    if ! pid_is_running "$pid"; then
      rm -f "$pidfile"
      return 0
    fi
    sleep 0.1
  done
  pkill -KILL -P "$pid" >/dev/null 2>&1 || true
  kill -9 "$pid" >/dev/null 2>&1 || true
  rm -f "$pidfile"
}
