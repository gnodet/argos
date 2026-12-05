# ForgeBot

A Claude Code session orchestrator with an embedded PR gateway. It monitors GitHub pull requests, detects events (CI failures, review requests, new comments, ...), and automatically dispatches Claude Code sessions to handle them — reviewing PRs, fixing CI, addressing review feedback, resolving conflicts, backporting, and merging.

## Architecture

```
GitHub (webhooks / polling)
        │
        ▼
  forgebot.py              Single-file Python daemon (:8747)
  ├── Signal detection     Translates GitHub events into signals
  ├── Dispatch rules       Routes signals to job types (review, babysit, merge, ...)
  ├── Job queue            Priority queue with coalescing and concurrency control
  ├── Worker pool          Spawns Claude Code sessions (claude --print, --resume)
  ├── Web UI               Real-time dashboard (forgebot-ui.html, hot-reloaded)
  ├── Cron scheduler       Periodic tasks (triage, digests, reconciliation)
  └── PR cache             ETag-based GraphQL cache for all tracked repos
```

## Signals

Events detected from GitHub and translated into an internal vocabulary:

| Signal | Trigger |
|--------|---------|
| `PUSHED` | New commits on the PR branch |
| `OPENED` | PR opened or reopened |
| `MERGED` | PR merged |
| `CLOSED` | PR closed without merge |
| `CI_GREEN` | All CI checks passed |
| `CI_FAILED` | One or more CI checks failed |
| `NEW_COMMENTS` | New review comments posted |
| `APPROVED` | PR approved |
| `CHANGES_REQUESTED` | Changes requested in review |
| `REVIEW_REQUESTED` | Review requested (filtered to bot user) |
| `CONFLICTING` | PR branch has merge conflicts |
| `LABELED` | Label added or removed |

Signals are coalesced within a 15-second window. `PUSHED` cancels pending `CI_GREEN`/`CI_FAILED`.

## Actions

Each signal maps to a job type, which maps to an action with a prompt, model, turn limit, and priority:

| Action | Priority | Description |
|--------|----------|-------------|
| `manual` | 1 | Free-form prompt from the UI |
| `review` | 2 | Full code review with inline GitHub comments |
| `triage` | 3 | Issue triage and analysis |
| `fix` / `fix-issue` | 4 | Fix CI, address review, fix JIRA issues |
| `babysit` | 5 | React to events (CI fail, comments, pushes) |
| `merge` | 5 | Approve + squash-merge when ready |
| `backport` | 6 | Cherry-pick to maintenance branches |

Actions are defined in `forgebot-actions.json` and editable in the Settings UI.

## Quick Start

### Prerequisites

- Python 3.11+ (stdlib only for forgebot itself)
- `claude` CLI installed and authenticated
- `gh` CLI installed and authenticated
- GitHub token with `repo` scope

### Configuration

Create `.env` in the project directory:

```bash
# GitHub token for the bot user (automated sessions use this)
GH_BOT_TOKEN=ghp_...

# JIRA API token (optional, for issue triage)
JIRA_TOKEN=...

# Webhook secrets (optional, for GitHub webhook mode)
FORGEBOT_WEBHOOK_SECRET=...
```

### Start / Stop / Restart

```bash
# Start as a daemon (backgrounds itself, writes PID to forgebot.pid)
python3 forgebot.py start

# Stop gracefully (waits for running sessions to finish)
python3 forgebot.py stop

# Restart (stop + start)
python3 forgebot.py restart

# Run in foreground (for debugging)
python3 forgebot.py
```

The web UI is at **http://localhost:8747**.

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `FORGEBOT_PORT` | `8747` | HTTP server port |
| `FORGEBOT_BIND` | `0.0.0.0` | Bind address |
| `FORGEBOT_MAX_WORKERS` | `2` | Max concurrent Claude sessions |
| `FORGEBOT_BOT_USER` | `gnodet-bot` | GitHub username for the bot |
| `FORGEBOT_COALESCE_WINDOW` | `15` | Signal coalesce window (seconds) |
| `FORGEBOT_GH_PORT` | `8646` | GitHub webhook receiver port |
| `FORGEBOT_WORKTREE_DIR` | `~/.forgebot/worktrees` | Git worktree directory |

## Project Structure

### Core

| File | Purpose |
|------|---------|
| `forgebot.py` | Main daemon — everything in one file |
| `forgebot-ui.html` | Web UI (hot-reloaded on change) |
| `.env` | Environment variables (not committed) |

### State Files (auto-generated, gitignored)

| File | Purpose |
|------|---------|
| `forgebot.db` | SQLite — session history, output logs, cost tracking |
| `forgebot.pid` | Daemon PID |
| `forgebot.log` | Log file |
| `forgebot-pr-cache.json` | Cached PR data from GitHub GraphQL |
| `forgebot-registry.json` | Active PR watchers and listener state |
| `forgebot-jira-state.json` | JIRA triage state |

### Configuration Files (editable via UI Settings)

| File | Purpose |
|------|---------|
| `forgebot-actions.json` | Action definitions (prompt, model, priority, turns) |
| `forgebot-dispatch-rules.json` | Signal → action routing rules |
| `forgebot-rules.json` | Prompt templates (overrides defaults) |
| `forgebot-projects.json` | Project → repo mappings |
| `forgebot-worktrees.json` | Managed git worktrees |
| `forgebot-crons.json` | Scheduled tasks |

### Skills

Claude Code skills used by forgebot sessions, located in `claude/skills/`:

| Skill | Used By |
|-------|---------|
| `oss-helper/review-pr` | Review action |
| `oss-helper/fix-ci-errors` | CI_FAILED signal |
| `oss-helper/address-review` | CHANGES_REQUESTED, NEW_COMMENTS |
| `oss-helper/backport-pr` | Backport action |
| `oss-helper/merge-pr` | Merge action |
| `oss-helper/fix-issue` | Fix JIRA/GitHub issues |

### Scripts

| File | Purpose |
|------|---------|
| `scripts/jira-reconcile.py` | Sync JIRA issue state |
| `scripts/triage-prs.py` | Batch PR triage |
| `scripts/prune-worktrees.py` | Clean up stale git worktrees |
| `scripts/review-loop.sh` | Batch review runner |

## API

### Sessions

```
GET  /api/sessions              List all sessions
POST /api/sessions              Create a new session
POST /api/sessions/:id/send     Send input to a running session
POST /api/sessions/:id/kill     Kill a running session
GET  /api/sessions/:id/stream   SSE stream of session output
```

### Jobs

```
POST /api/jobs                  Enqueue a job
GET  /api/jobs                  List queued jobs
```

### PR Watchers

```
GET  /api/watches               List active PR watchers
POST /api/watch                 Register a PR watcher
POST /api/babysit               Register a babysit watcher (shortcut)
POST /api/fire                  Manually inject a signal
```

### Gateway Control

```
GET  /api/gateway               Gateway status
GET  /api/history               Signal event history
POST /api/pause                 Pause signal dispatch (buffer signals)
POST /api/resume                Resume dispatch (flush buffered)
GET  /api/settings              Current settings
GET  /api/costs                 Cost analytics
```

## How Signal Dispatch Works

1. **Detection**: GitHub events arrive via polling (every 30s, ETag-conditional) or webhooks
2. **Translation**: Raw events are translated into signals (`check_run` → `CI_GREEN`/`CI_FAILED`)
3. **Coalescing**: Identical signals within a 15s window are merged; cancellation rules apply
4. **Rule matching**: Dispatch rules match signal + repo to an action
5. **Queueing**: A job is enqueued with the action's priority
6. **Dispatch**: The worker pool picks the highest-priority job and spawns a Claude Code session
7. **Execution**: The session runs with the action's prompt, model, and turn limit in a git worktree
8. **Cleanup**: Session output is stored in SQLite; worktree is cleaned up

## License

MIT
