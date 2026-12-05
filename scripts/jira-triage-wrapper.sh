#!/usr/bin/env bash
# jira-triage-wrapper.sh — JIRA bug triage + fix dispatch (single cron job).
#
# Two phases:
# 1. TRIAGE: select untriaged bugs, create triage sessions
# 2. DISPATCH: find ACTIONABLE issues not yet dispatched, create fix jobs
#
# Usage:
#   ./jira-triage-wrapper.sh [PROJECT] [MAX_TRIAGE]
#
# Environment:
#   JIRA_TOKEN — Bearer token for JIRA REST API
#   FORGEBOT_PORT — ForgeBot API port (default: 8747)

set -euo pipefail

PROJECT="${1:-CAMEL}"
MAX="${2:-1}"
FORGEBOT_PORT="${FORGEBOT_PORT:-8747}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
STATE_FILE="${SCRIPT_DIR}/../forgebot-jira-state.json"

log() { echo "$(date -u +%H:%M:%S) $*" >&2; }

# Map JIRA project to GitHub repo for worktree
case "$PROJECT" in
  CAMEL)   WORKTREE_REPO="apache/camel" ;;
  MNG)     WORKTREE_REPO="apache/maven" ;;
  SSHD)    WORKTREE_REPO="apache/mina-sshd" ;;
  *)       WORKTREE_REPO="" ;;
esac

# ── Phase 1: TRIAGE — select untriaged bugs and create triage sessions ──

log "Phase 1: Selecting untriaged bugs for ${PROJECT}..."
SELECT_OUTPUT=$(python3 -I "${SCRIPT_DIR}/jira-triage-select.py" \
  --project "${PROJECT}" \
  --state "${STATE_FILE}" \
  --max "${MAX}" \
  --format json 2>/dev/null) || true

ISSUE_COUNT=$(echo "${SELECT_OUTPUT:-'{}'}" | python3 -I -c "import sys,json; d=json.load(sys.stdin); print(len(d.get('issues',[])))" 2>/dev/null || echo 0)

if [ "$ISSUE_COUNT" -gt 0 ]; then
  log "Found ${ISSUE_COUNT} issues to triage"

  echo "$SELECT_OUTPUT" | python3 -I -c "
import json, sys, urllib.request

data = json.load(sys.stdin)
port = int('${FORGEBOT_PORT}')
worktree_repo = '${WORKTREE_REPO}'
state_file = '${STATE_FILE}'

for issue in data.get('issues', []):
    key = issue['key']
    summary = issue['summary']
    url = issue['url']
    priority = issue['priority']
    components = ', '.join(issue.get('components', []))

    prompt = f'''Triage JIRA issue {key}: {summary}

URL: {url}
Priority: {priority}
Components: {components}

Follow the oss-triage-issue guideline to triage this issue:
1. Fetch the full issue details from JIRA
2. Understand the report
3. Reproduce if feasible (search the codebase, check tests)
4. Search for duplicates and related issues
5. Check if already fixed
6. Classify and produce the triage summary

After triage, record your verdict by updating the state file at:
  {state_file}

Read the current JSON, then add/update the entry for {key} in the \"triaged_issues\" dict:

python3 -c \"
import json, datetime
path = '{state_file}'
try:
    state = json.load(open(path))
except:
    state = {{\\\"triaged_issues\\\": {{}}}}
state[\\\"triaged_issues\\\"][\\\"{key}\\\"] = {{
    \\\"verdict\\\": \\\"<YOUR_VERDICT>\\\",
    \\\"reason\\\": \\\"<brief reason>\\\",
    \\\"summary\\\": \\\"<one-line summary>\\\",
    \\\"triaged_at\\\": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    \\\"priority\\\": \\\"{priority}\\\",
    \\\"components\\\": \\\"{components}\\\",
}}
with open(path, \\\"w\\\") as f:
    json.dump(state, f, indent=2)
\"

Replace <YOUR_VERDICT> with one of: ACTIONABLE, SKIP, NOT_A_BUG, DUPLICATE, TOO_LARGE, NEEDS_INFO, ALREADY_FIXED.
Replace <brief reason> and <one-line summary> with your findings.'''

    payload = json.dumps({
        'type': 'triage',
        'prompt': prompt,
        'repo': worktree_repo,
        'pr': 0,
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
            print(f'  Triage job for {key}: {result.get(\"job_id\", \"?\")}', file=sys.stderr)
    except Exception as e:
        print(f'  Failed to create triage job for {key}: {e}', file=sys.stderr)
"
else
  log "No untriaged bugs"
fi

# ── Phase 2: DISPATCH — create fix jobs for undispatched ACTIONABLE issues ──

log "Phase 2: Checking for undispatched ACTIONABLE issues..."

python3 -I -c "
import json, sys, urllib.request, datetime

state_file = '${STATE_FILE}'
port = int('${FORGEBOT_PORT}')
worktree_repo = '${WORKTREE_REPO}'

try:
    with open(state_file) as f:
        state = json.load(f)
except Exception:
    print('  No state file yet', file=sys.stderr)
    sys.exit(0)

triaged = state.get('triaged_issues', {})
dispatched = 0

for key, entry in triaged.items():
    if entry.get('verdict') != 'ACTIONABLE':
        continue
    if entry.get('dispatched'):
        continue

    summary = entry.get('summary', entry.get('reason', ''))
    priority = entry.get('priority', '')
    components = entry.get('components', '')

    prompt = f'''Fix JIRA issue {key}: {summary}

JIRA URL: https://issues.apache.org/jira/browse/{key}
Priority: {priority}
Components: {components}
Triage reason: {entry.get('reason', '')}

This issue was triaged as ACTIONABLE. Follow the oss-fix-issue guideline to implement the fix:
1. Fetch the full issue details from JIRA
2. Understand the problem and the triage findings
3. Implement the fix
4. Write tests
5. Create a PR

After creating the PR, update the state file at {state_file}:
- Set \"dispatched\": true
- Set \"dispatched_at\": current ISO timestamp
- Set \"pr_url\": the PR URL'''

    payload = json.dumps({
        'type': 'fix',
        'prompt': prompt,
        'repo': worktree_repo,
        'pr': 0,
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
            print(f'  Fix job for {key}: {result.get(\"job_id\", \"?\")}', file=sys.stderr)
            dispatched += 1

            # Mark as dispatched in state
            entry['dispatched'] = True
            entry['dispatched_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    except Exception as e:
        print(f'  Failed to create fix job for {key}: {e}', file=sys.stderr)

if dispatched:
    with open(state_file, 'w') as f:
        json.dump(state, f, indent=2)
    print(f'  Dispatched {dispatched} fix job(s)', file=sys.stderr)
else:
    print('  No undispatched ACTIONABLE issues', file=sys.stderr)
"

log "Done"
