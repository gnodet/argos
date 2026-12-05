# AGENTS.md

How ForgeBot spawns and manages Claude Code sessions.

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

Automated sessions (non-manual) use a bot GitHub token (`GH_BOT_TOKEN`) so actions appear as the bot user. The Claude config directory is set to `claude/` within the project, giving sessions access to the skills in `claude/skills/`.

## System Prompt Rules

All automated sessions receive these constraints:

- Handle the specific event you were triggered for, then exit
- Do NOT set up CI monitoring, polling loops, or watchers — the gateway handles event detection
- Do NOT use the Monitor tool to watch CI — just push and exit
- NEVER merge unless the action explicitly authorizes it (`allow_merge: true`)
- If running low on turns, write a summary of remaining work for follow-up

The merge action's system prompt replaces the no-merge rule with merge authorization.

## Prompt Resolution Order

When building a session prompt, ForgeBot checks in order:

1. **Signal-specific user override** — `forgebot-rules.json` entry matching the signal name
2. **Job-type user override** — `forgebot-rules.json` entry matching the job type
3. **Signal-specific action** — `forgebot-actions.json` action with `id` matching the signal name (lowercased)
4. **Job-type action** — `forgebot-actions.json` action with `id` matching the job type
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
| Session spawn | `forgebot.py:_run_session()` |
| Prompt building | `forgebot.py:_build_prompt()` |
| System prompt | `forgebot.py:_get_system_prompt()` |
| Signal detection (poll) | `forgebot.py:_derive_signals_from_pr()` |
| Signal detection (webhook) | `forgebot.py:_signal_from_webhook()` |
| Dispatch rules | `forgebot.py:_evaluate_dispatch_rules()` |
| Job queue | `forgebot.py:enqueue_job()` / `_try_dispatch_next_job()` |
| Action definitions | `forgebot.py:_DEFAULT_ACTIONS` |
| Default prompts | `forgebot.py:_DEFAULT_PROMPTS` |
| Worker pool | `forgebot.py:start_session()` |
