#!/usr/bin/env bash
# camel-jira-reconcile.sh — Reconcile Camel JIRA "In Progress" issues with GitHub PRs.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
exec python3 -I "${SCRIPT_DIR}/jira-reconcile.py" \
  --project CAMEL \
  --state "${SCRIPT_DIR}/../forgebot-jira-state.json" \
  "$@"
