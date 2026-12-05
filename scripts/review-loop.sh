#!/usr/bin/env bash
# review-loop.sh — PR triage loop: select PRs needing review, queue review jobs.
#
# Runs triage-prs.py for each configured repo, then creates ForgeBot review
# jobs via API for selected PRs.
#
# Usage:
#   ./review-loop.sh [REPO] [--max N]
#
# If no REPO given, iterates over all configured repos.
#
# Environment:
#   GH_TOKEN — GitHub token (or gh CLI auth)
#   FORGEBOT_PORT — ForgeBot API port (default: 8747)

set -euo pipefail

FORGEBOT_PORT="${FORGEBOT_PORT:-8747}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
STATE_DIR="${SCRIPT_DIR}/../.review-state"
MAX="${2:-1}"

mkdir -p "$STATE_DIR"

log() { echo "$(date -u +%H:%M:%S) $*" >&2; }

# Default repos to review if none specified
if [ $# -ge 1 ] && [ "$1" != "--max" ]; then
  REPOS=("$1")
else
  REPOS=(
    "apache/camel"
    "apache/maven"
    "apache/maven-resolver"
    "jline/jline3"
    "apache/mina-sshd"
  )
fi

for REPO in "${REPOS[@]}"; do
  REPO_SLUG=$(echo "$REPO" | tr '/' '-')
  STATE_FILE="${STATE_DIR}/${REPO_SLUG}.json"

  log "Checking ${REPO}..."

  SELECT_OUTPUT=$(python3 -I "${SCRIPT_DIR}/triage-prs.py" \
    "${REPO}" "${STATE_FILE}" \
    --max "${MAX}" --format json 2>/dev/null) || {
    log "  No actionable PRs for ${REPO}"
    continue
  }

  ISSUE_COUNT=$(echo "$SELECT_OUTPUT" | python3 -I -c "import sys,json; d=json.load(sys.stdin); print(len(d.get('prs',[])))")
  if [ "$ISSUE_COUNT" -eq 0 ]; then
    log "  No actionable PRs"
    continue
  fi

  log "  Found ${ISSUE_COUNT} PR(s) to review"

  # Create review jobs via ForgeBot API
  echo "$SELECT_OUTPUT" | python3 -I -c "
import json, sys, urllib.request

data = json.load(sys.stdin)
port = int('${FORGEBOT_PORT}')
repo = '${REPO}'

for pr in data.get('prs', []):
    num = pr['number']
    title = pr['title']
    is_re = pr.get('is_re_review', False)
    reason = pr.get('re_review_reason', '')

    action = 'review'
    prompt_extra = ''
    if is_re:
        prompt_extra = f' This is a re-review: {reason}.'

    payload = json.dumps({
        'type': 'review',
        'repo': repo,
        'pr': num,
        'prompt': prompt_extra,
    }).encode()

    req = urllib.request.Request(
        f'http://localhost:{port}/api/jobs',
        data=payload,
        headers={'Content-Type': 'application/json'},
        method='POST',
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            result = json.loads(resp.read())
            tag = ' (re-review)' if is_re else ''
            print(f'  Queued review for {repo}#{num}{tag}: job {result.get(\"id\", \"?\")}', file=sys.stderr)
    except Exception as e:
        print(f'  Failed to queue review for {repo}#{num}: {e}', file=sys.stderr)

# Update state cursor
cursor = data.get('cursor', '')
deferred_state = data.get('deferred_prs_state', [])
if cursor or deferred_state:
    import os
    state_file = '${STATE_FILE}'
    try:
        with open(state_file) as f:
            state = json.load(f)
    except Exception:
        state = {'reviewed_prs': [], 'skipped_prs': []}

    if cursor:
        state['last_reviewed_updated_at'] = cursor
    if deferred_state:
        state['deferred_prs'] = deferred_state

    with open(state_file, 'w') as f:
        json.dump(state, f, indent=2)
"
done

log "Review loop done"
