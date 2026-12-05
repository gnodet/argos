#!/usr/bin/env bash
# maven-weekly-digest.sh — Collect + summarize merged PRs, output email content.
# ForgeBot cron runs this, then a Claude session sends via Gmail MCP.
set -euo pipefail

PROJECT="${1:-maven}"
DAYS=7
DIGEST_DIR="$(cd "$(dirname "$0")/../weekly-digest" && pwd)"
DATA_FILE="/tmp/${PROJECT}-weekly-data.json"
EMAIL_FILE="/tmp/${PROJECT}-weekly-email.txt"

# Update the digest repo
cd "$DIGEST_DIR"
git pull --rebase --quiet 2>/dev/null || true

echo "=== Collecting merged PRs (last ${DAYS} days) ===" >&2
python3 -I "${DIGEST_DIR}/collect-github-weekly.py" \
  --project "${PROJECT}" \
  --days "${DAYS}" \
  --output "${DATA_FILE}"

echo "=== Summarizing ===" >&2
python3 -I "${DIGEST_DIR}/summarize-github-weekly.py" \
  --project "${PROJECT}" \
  --input "${DATA_FILE}" \
  --output "${EMAIL_FILE}"

echo "EMAIL_READY=${EMAIL_FILE}"
cat "${EMAIL_FILE}"
