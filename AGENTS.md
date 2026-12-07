# AGENTS.md

How Argos spawns and manages Claude Code sessions.

## Session Lifecycle

1. A signal is detected (via polling or webhook) or a user clicks "New Session" in the UI
2. Dispatch rules match the signal to a job type (review, babysit, merge, ...)
3. The job is enqueued with a priority (1=manual, 2=review, ..., 6=backport)
4. The worker pool picks the highest-priority job when a slot opens (`MAX_WORKERS` concurrent)
5. A Claude Code process is spawned: `claude -p <prompt> --output-format stream-json --verbose --dangerously-skip-permissions`
6. Output is streamed via SSE to the web UI and stored in SQLite
7. On completion, the worktree is cleaned up and the next queued job is dispatched

## How Sessions Are Configured

Each session receives:

- **Prompt**: built from the action definition + signal-specific template + PR context (diff stats, checks, reviews, threads)
- **System prompt**: appended via `--append-system-prompt`, includes rules (no self-merging, no polling, handle event and exit)
- **Model**: per-action (e.g., `claude-sonnet-4-5` for review, `claude-haiku-4-5` for merge)
- **Max turns**: per-action (e.g., 50 for review, 15 for merge)
- **Effort**: per-action (`high` for review, `low` for merge)
- **Working directory**: a managed git worktree checked out to the PR branch

Automated sessions (non-manual) use a bot GitHub token (`ARGOS_BOT_TOKEN_FILE`) so actions appear as the bot user. The Claude config directory is set to `claude/` within the project, giving sessions access to the skills in `claude/skills/`.

## System Prompt Rules

All automated sessions receive these constraints:

- Handle the specific event you were triggered for, then exit
- Do NOT set up CI monitoring, polling loops, or watchers — the gateway handles event detection
- Do NOT use the Monitor tool to watch CI — just push and exit
- NEVER merge unless the action explicitly authorizes it (`allow_merge: true`)
- If running low on turns, write a summary of remaining work for follow-up

The merge action's system prompt replaces the no-merge rule with merge authorization.

## Prompt Resolution Order

When building a session prompt, Argos checks in order:

1. **Signal-specific user override** — `argos-rules.json` entry matching the signal name
2. **Job-type user override** — `argos-rules.json` entry matching the job type
3. **Signal-specific action** — `argos-actions.json` action with `id` matching the signal name (lowercased)
4. **Job-type action** — `argos-actions.json` action with `id` matching the job type
5. **Default fallback** — built-in template

All prompts have PR context appended: diff stats, CI status, review states, unresolved threads.

## Skills

Sessions use skills from `claude/skills/oss-helper/`. Key skills:

| Skill | Purpose |
|-------|---------|
| `review-pr` | Structured code review: fetch diff, check git history, evaluate against project rules, submit GitHub review with inline comments |
| `fix-ci-errors` | Investigate CI logs, identify root cause, fix and push |
| `address-review` | Read review comments, make requested changes, push, resolve threads |
| `backport-pr` | Cherry-pick changes to maintenance branches |
| `merge-pr` | Verify readiness, approve if needed, squash-merge |
| `fix-issue` | Fix a GitHub or JIRA issue |

## Concurrency and Priority

- `MAX_WORKERS` (default 2) controls max concurrent Claude sessions
- Jobs are dispatched in priority order (lower number = higher priority)
- One job per PR per type at a time — duplicate signals are coalesced
- Global pause (`POST /api/pause`) buffers all signals without dispatching

## Resuming Sessions

Sessions can be resumed via `--resume <claude_session_id>`. The UI's "Send" button on a completed session creates a continuation with the original context.

## Key Code Locations

| What | Where |
|------|-------|
| Session spawn | `argos/sessions.py:_run_session()` |
| Session start | `argos/sessions.py:start_session()` |
| Prompt building | `argos/queue.py:_build_prompt()` |
| System prompt | `argos/queue.py:_get_system_prompt()` |
| Job queue | `argos/queue.py:enqueue_job()` / `_try_dispatch_next_job()` |
| Signal detection (poll) | `argos/signals.py` |
| Signal detection (webhook) | `argos/webhooks.py` |
| Dispatch rules | `argos/signals.py` |
| HTTP API + Web UI | `argos/http.py` |
| Config + env vars | `argos/config.py` |

## Environment Variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `ARGOS_PORT` | `8747` | HTTP server port |
| `ARGOS_BIND` | `0.0.0.0` | HTTP bind address |
| `ARGOS_GH_PORT` | `8646` | GitHub webhook port |
| `ARGOS_MAX_WORKERS` | `2` | Max concurrent Claude sessions |
| `ARGOS_MODEL` | — | Override default model |
| `ARGOS_BOT_TOKEN_FILE` | `~/.secrets/gh-bot-token` | Path to GitHub bot token |
| `ARGOS_BOT_USER` | `gnodet-bot` | GitHub bot username |
| `ARGOS_WORKTREE_DIR` | — | Base dir for git worktrees |
| `ARGOS_WEBHOOK_SECRET` | — | GitHub webhook HMAC secret |
| `ARGOS_POLL_INTERVAL` | `30` | Polling interval (seconds) |
