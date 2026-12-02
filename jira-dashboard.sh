#!/usr/bin/env bash
# jira-dashboard.sh — Start/stop/restart the JIRA triage dashboard
# Usage: jira-dashboard.sh [start|stop|restart|status]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV="/opt/data/toolchain/jira-dashboard-venv"
APP="${SCRIPT_DIR}/jira-dashboard.py"
PID_FILE="${SCRIPT_DIR}/.jira-dashboard.pid"
LOG_FILE="${SCRIPT_DIR}/.jira-dashboard.log"
PORT=8743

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
    echo "Dashboard already running (PID $PID) on http://0.0.0.0:${PORT}"
    return 0
  fi
  echo "Starting JIRA dashboard on port ${PORT}…"
  source /opt/data/profiles/forgebot/.env 2>/dev/null || true
  nohup "${VENV}/bin/python3" "$APP" > "$LOG_FILE" 2>&1 &
  echo $! > "$PID_FILE"
  sleep 1
  if is_running; then
    echo "Dashboard running (PID $(cat "$PID_FILE")) → http://0.0.0.0:${PORT}"
  else
    echo "ERROR: dashboard failed to start. Check $LOG_FILE"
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
    echo "Dashboard not running"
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
