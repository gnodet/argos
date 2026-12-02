#!/usr/bin/env bash
# oss-cockpit.sh — Start/stop/restart the OSS Cockpit dashboard
# Usage: oss-cockpit.sh [start|stop|restart|status]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="/opt/data/toolchain/jira-dashboard-venv"
APP="${SCRIPT_DIR}/oss-cockpit.py"
PID_FILE="${SCRIPT_DIR}/.oss-cockpit.pid"
LOG_FILE="${SCRIPT_DIR}/.oss-cockpit.log"
PORT=8744

CMD="${1:-start}"

is_running() {
  if [ -f "$PID_FILE" ]; then
    PID=$(cat "$PID_FILE")
    if kill -0 "$PID" 2>/dev/null; then
      return 0
    fi
  fi
  return 1
}

do_start() {
  if is_running; then
    PID=$(cat "$PID_FILE")
    echo "OSS Cockpit already running (PID $PID) on http://0.0.0.0:${PORT}"
    return 0
  fi
  echo "Starting OSS Cockpit on port ${PORT}..."
  set -a; source /opt/data/profiles/forgebot/.env 2>/dev/null || true; set +a
  set -a; source /opt/data/.secrets/pr-gateway-webhook-secrets.env 2>/dev/null || true; set +a
  nohup "${VENV}/bin/python3" "$APP" > "$LOG_FILE" 2>&1 &
  echo $! > "$PID_FILE"
  sleep 1
  if is_running; then
    echo "OSS Cockpit running (PID $(cat "$PID_FILE")) → http://0.0.0.0:${PORT}"
  else
    echo "ERROR: OSS Cockpit failed to start. Check $LOG_FILE"
    cat "$LOG_FILE" | tail -20
    exit 1
  fi
}

do_stop() {
  if is_running; then
    PID=$(cat "$PID_FILE")
    kill "$PID" 2>/dev/null && echo "Stopped PID $PID" || true
    rm -f "$PID_FILE"
  else
    echo "OSS Cockpit not running"
  fi
}

do_status() {
  if is_running; then
    PID=$(cat "$PID_FILE")
    echo "✓ Running (PID $PID) → http://0.0.0.0:${PORT}"
  else
    echo "✗ Not running"
  fi
}

case "$CMD" in
  start)   do_start ;;
  stop)    do_stop ;;
  restart) do_stop; sleep 1; do_start ;;
  status)  do_status ;;
  *)       echo "Usage: $0 [start|stop|restart|status]"; exit 1 ;;
esac
