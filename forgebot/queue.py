"""Job queue, worker pool, actions, rules, dispatch rules, triage, models, and prompt building."""

import json
import os
import re
import subprocess
import threading
import time
from pathlib import Path
from typing import Optional

from .config import (
    SCRIPTS_DIR, JIRA_STATE_FILE, _JIRA_PROJECT_REPO,
    BOT_USER, DEFAULT_MODEL, DEFAULT_MAX_TURNS,
    PRIORITY_BABYSIT, PRIORITY_MAP, SIGNAL_TO_JOB_TYPE,
    MAX_WORKERS, _pause_lock, _PAUSED, _build_session_env,
)
from .db import _db_lock, _get_db, _pid_alive, _repo_to_project, _sse_publish, log

# ---------------------------------------------------------------------------
# Model / max-turns rules
# ---------------------------------------------------------------------------

_RULES_FILE = SCRIPTS_DIR / "forgebot-rules.json"

_DEFAULT_RULES = [
    {"project": "*",      "type": "review",   "model": "claude-opus-4-6",   "max_turns": 30, "effort": "high"},
    {"project": "*",      "type": "babysit",  "model": "claude-opus-4-6",   "max_turns": 25, "effort": "high"},
    {"project": "*",      "type": "backport", "model": "claude-opus-4-6",   "max_turns": 20, "effort": "medium"},
    {"project": "*",      "type": "merge",    "model": "claude-haiku-4-5",  "max_turns": 15, "effort": "low"},
    {"project": "*",      "type": "manual",   "model": "",                  "max_turns": 50, "effort": ""},
    {"project": "*",      "type": "cron",     "model": "claude-opus-4-6",   "max_turns": 15, "effort": "medium"},
]

_VALID_EFFORTS = {"low", "medium", "high", "xhigh", "max", ""}

_rules_lock = threading.Lock()
_rules: list[dict] = []


def _load_rules() -> None:
    global _rules
    if _RULES_FILE.exists():
        try:
            with open(_RULES_FILE) as f:
                _rules = json.load(f)
            log.info("Loaded %d model/turns rules", len(_rules))
            return
        except Exception as e:
            log.warning("Failed to load rules: %s — using defaults", e)
    _rules = list(_DEFAULT_RULES)


def _save_rules() -> None:
    try:
        tmp = _RULES_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_rules, f, indent=2)
        tmp.replace(_RULES_FILE)
    except Exception as e:
        log.error("Failed to save rules: %s", e)


def _match_glob(pattern: str, value: str) -> bool:
    if pattern == "*":
        return True
    return pattern.lower() == value.lower()


def resolve_model_turns(project: str, job_type: str) -> tuple[str, int, str]:
    """Returns (model, max_turns, effort)."""
    with _rules_lock:
        for rule in _rules:
            if (_match_glob(rule.get("project", "*"), project) and
                    _match_glob(rule.get("type", "*"), job_type)):
                return (rule.get("model", DEFAULT_MODEL),
                        rule.get("max_turns", DEFAULT_MAX_TURNS),
                        rule.get("effort", ""))
    action = _get_action(job_type)
    if action:
        return (action.get("model") or DEFAULT_MODEL,
                action.get("max_turns") or DEFAULT_MAX_TURNS,
                action.get("effort", ""))
    return DEFAULT_MODEL, DEFAULT_MAX_TURNS, ""


# ---------------------------------------------------------------------------
# Action definitions
# ---------------------------------------------------------------------------

_ACTIONS_FILE = SCRIPTS_DIR / "forgebot-actions.json"

_DEFAULT_ACTIONS = [
    {
        "id": "review", "label": "Review",
        "prompt": "Review the pull request {repo}#{pr} (branch: {branch}). Use the oss-helper/review-pr skill for the review workflow. Post your review with inline comments on specific lines. Do not ask for confirmation — submit the review directly to GitHub. You MUST always submit a review: APPROVE if no significant issues, REQUEST_CHANGES if blocking issues, COMMENT if only suggestions. Never finish without posting a review.",
        "model": "claude-sonnet-4-5", "max_turns": 50, "effort": "high", "priority": 2, "color": "#7c3aed", "allow_merge": False,
    },
    {
        "id": "babysit", "label": "Babysit",
        "prompt": "An event occurred on {repo}#{pr} (branch: {branch}): {signal}. Investigate and take the appropriate action.",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 5, "color": "#2563eb", "allow_merge": False,
    },
    {
        "id": "fix", "label": "Fix CI",
        "prompt": "The CI has failed on {repo}#{pr} (branch: {branch}). Use the oss-helper/fix-ci-errors skill. Investigate the CI failure logs, identify the root cause, fix the code, and push the fix. Do NOT wait for CI to finish after pushing — just push and exit.",
        "model": "claude-sonnet-4-5", "max_turns": 50, "effort": "high", "priority": 4, "color": "#dc2626", "allow_merge": False,
    },
    {
        "id": "fix-issue", "label": "Fix Issue",
        "prompt": "Fix JIRA issue {jira_key}: {summary}\n\nJIRA URL: https://issues.apache.org/jira/browse/{jira_key}\nPriority: {priority}\nComponents: {components}\nTriage reason: {reason}\n\nYou are already on branch {branch}. Do NOT create a new branch — work on this branch directly.\n\nBefore starting: search GitHub for existing PRs mentioning {jira_key} using `gh search prs {jira_key} --repo <repo>`. If a PR already exists (open or merged), skip the fix and exit.\n\nUse the oss-helper/fix-issue skill.\n\nAfter creating the PR, update the state file at {state_file}:\n- Set \"dispatched\": true\n- Set \"dispatched_at\": current ISO timestamp\n- Set \"pr_url\": the PR URL",
        "model": "claude-sonnet-4-5", "max_turns": 50, "effort": "high", "priority": 4, "color": "#dc2626", "allow_merge": False,
    },
    {
        "id": "triage", "label": "Triage",
        "prompt": "Triage the issue or pull request {repo}#{pr} (branch: {branch}). Assess severity, classify the problem, and recommend next steps.",
        "model": "claude-haiku-4-5", "max_turns": 20, "effort": "medium", "priority": 3, "color": "#0891b2", "allow_merge": False,
    },
    {
        "id": "merge", "label": "Merge",
        "prompt": "Squash-merge the pull request {repo}#{pr} (branch: {branch}). Use the oss-helper/merge-pr skill. You are authorized to approve and merge this PR without asking for confirmation. If the PR has no approvals, run `gh pr review {pr} --repo {repo} --approve` first. Still check that CI is green and there are no unresolved review threads — abort if those checks fail.",
        "model": "claude-haiku-4-5", "max_turns": 15, "effort": "low", "priority": 5, "color": "#15803d", "allow_merge": True,
    },
    {
        "id": "backport", "label": "Backport",
        "prompt": "Port the changes from {repo}#{pr} (branch: {branch}) to these target branches: {backport_branches}.\nLabels on the PR: {labels}\n\nUse the oss-helper/backport-pr skill.",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 6, "color": "#d97706", "allow_merge": False,
    },
    {"id": "manual", "label": "Manual", "prompt": "", "model": "", "max_turns": 50, "effort": "", "priority": 1, "color": "#059669", "allow_merge": False},
    {"id": "cron", "label": "Cron", "prompt": "", "model": "claude-sonnet-4-5", "max_turns": 15, "effort": "medium", "priority": 7, "color": "#334155", "allow_merge": False},
    {
        "id": "changes_requested", "label": "Address Changes",
        "prompt": "Changes were requested on {repo}#{pr} (branch: {branch}). Read the review comments, understand what the reviewer wants, address each comment with code changes, and push the fixes.\n\nAfter pushing, resolve each review thread you have addressed using the GitHub GraphQL API (resolveReviewThread mutation). Only resolve threads where you actually made the requested change.",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 5, "color": "#2563eb", "allow_merge": False,
    },
    {
        "id": "new_comments", "label": "Handle Comments",
        "prompt": "New comments were posted on {repo}#{pr} (branch: {branch}). Read the new comments. If they require code changes, make them and push. If they are just informational, acknowledge them if appropriate.\n\nAfter addressing review comments, resolve each review thread you have addressed using the GitHub GraphQL API (resolveReviewThread mutation). Only resolve threads where you actually made the requested change.",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 5, "color": "#2563eb", "allow_merge": False,
    },
]

_actions_lock = threading.Lock()
_actions: list[dict] = []


def _load_actions() -> None:
    global _actions
    if _ACTIONS_FILE.exists():
        try:
            with open(_ACTIONS_FILE) as f:
                _actions = json.load(f)
            log.info("Loaded %d action definitions", len(_actions))
            return
        except Exception as e:
            log.warning("Failed to load actions: %s — using defaults", e)
    _actions = [dict(a) for a in _DEFAULT_ACTIONS]


def _save_actions() -> None:
    try:
        tmp = _ACTIONS_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_actions, f, indent=2)
        tmp.replace(_ACTIONS_FILE)
    except Exception as e:
        log.error("Failed to save actions: %s", e)


def _get_action(action_id: str) -> dict | None:
    """Look up an action definition by id."""
    with _actions_lock:
        return next((dict(a) for a in _actions if a["id"] == action_id), None)


# ---------------------------------------------------------------------------
# Dispatch rules
# ---------------------------------------------------------------------------

_DISPATCH_RULES_FILE = SCRIPTS_DIR / "forgebot-dispatch-rules.json"

_dispatch_rules_lock = threading.Lock()
_dispatch_rules: list[dict] = []

_project_paused_lock = threading.Lock()
_project_paused: dict[str, bool] = {}


def _load_dispatch_rules() -> None:
    global _dispatch_rules
    if _DISPATCH_RULES_FILE.exists():
        try:
            with open(_DISPATCH_RULES_FILE) as f:
                _dispatch_rules = json.load(f)
            log.info("Loaded %d dispatch rules", len(_dispatch_rules))
            return
        except Exception as e:
            log.error("Failed to load dispatch rules: %s", e)
    _dispatch_rules = []


def _save_dispatch_rules() -> None:
    try:
        tmp = _DISPATCH_RULES_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_dispatch_rules, f, indent=2)
        tmp.replace(_DISPATCH_RULES_FILE)
    except Exception as e:
        log.error("Failed to save dispatch rules: %s", e)


def _repo_to_project_name(repo: str) -> str:
    from .github import _projects, _projects_lock
    with _projects_lock:
        for p in _projects:
            if repo in p.get("repos", []):
                return p["name"]
    return ""


def _resolve_field(pr_data: dict, field: str):
    parts = field.split(".", 1)
    val = pr_data.get(parts[0])
    if val is None:
        return None
    if len(parts) == 1:
        return val
    sub_field = parts[1]
    if isinstance(val, list):
        return [item.get(sub_field) for item in val if isinstance(item, dict) and sub_field in item]
    if isinstance(val, dict):
        return val.get(sub_field)
    return None


def _evaluate_condition(cond: dict, pr_data: dict) -> bool:
    field = cond.get("field", "")
    op = cond.get("op", "eq")
    expected = cond.get("value")
    actual = _resolve_field(pr_data, field)

    if op == "exists":
        return actual is not None
    if op == "not_exists":
        return actual is None
    if actual is None:
        return False
    if op == "eq":
        return actual == expected
    if op == "neq":
        return actual != expected
    if op == "in":
        if isinstance(expected, list):
            if isinstance(actual, list):
                return any(a in expected for a in actual)
            return actual in expected
        return actual == expected
    if op == "not_in":
        if isinstance(expected, list):
            if isinstance(actual, list):
                return not any(a in expected for a in actual)
            return actual not in expected
        return actual != expected
    if op == "contains":
        if isinstance(actual, list):
            return expected in actual
        if isinstance(actual, str):
            return expected in actual
        return False
    if op == "not_contains":
        if isinstance(actual, list):
            return expected not in actual
        if isinstance(actual, str):
            return expected not in actual
        return True
    if op == "matches":
        if isinstance(actual, list):
            return any(isinstance(a, str) and re.search(expected, a) for a in actual)
        return isinstance(actual, str) and bool(re.search(expected, actual))
    if op == "gt":
        try:
            return actual > expected
        except TypeError:
            return False
    if op == "lt":
        try:
            return actual < expected
        except TypeError:
            return False
    if op.startswith("count_"):
        count = len(actual) if isinstance(actual, (list, dict)) else 0
        if op == "count_eq":
            return count == expected
        if op == "count_gt":
            return count > expected
        if op == "count_lt":
            return count < expected
    return False


def _evaluate_conditions(conditions: list[dict], pr_data: dict) -> bool:
    return all(_evaluate_condition(c, pr_data) for c in conditions)


def _should_dispatch_rule(rule: dict, repo: str, pr_num: int, pr_data: dict) -> tuple[bool, str]:
    action = rule.get("action", "")
    cooldown_hours = rule.get("cooldown_hours", 0)
    dedup_field = rule.get("dedup_field", "")

    if action == "review":
        head_sha = pr_data.get("head_sha", "")
        if head_sha:
            bot_reviews = [
                r for r in (pr_data.get("reviews") or [])
                if r.get("author") == BOT_USER
            ]
            if bot_reviews:
                last_bot = bot_reviews[-1]
                if last_bot.get("commit_sha", "").startswith(head_sha) or head_sha.startswith(last_bot.get("commit_sha", "~")):
                    return False, f"bot already reviewed this commit ({head_sha[:8]})"

    with _db_lock:
        conn = _get_db()

        if cooldown_hours > 0:
            cutoff = time.time() - cooldown_hours * 3600
            row = conn.execute(
                "SELECT MAX(created_at) as latest FROM jobs WHERE repo=? AND pr=? AND type=?",
                (repo, pr_num, action),
            ).fetchone()
            if row and row["latest"] and row["latest"] > cutoff:
                conn.close()
                return False, f"cooldown ({cooldown_hours}h, last {int((time.time() - row['latest']) / 60)}m ago)"

        if dedup_field:
            current_value = pr_data.get(dedup_field, "")
            if current_value:
                row = conn.execute(
                    "SELECT meta FROM jobs WHERE repo=? AND pr=? AND type=? ORDER BY created_at DESC LIMIT 1",
                    (repo, pr_num, action),
                ).fetchone()
                if row and row["meta"]:
                    try:
                        last_meta = json.loads(row["meta"])
                        if last_meta.get(dedup_field) == current_value:
                            conn.close()
                            return False, f"dedup ({dedup_field}={current_value[:8]})"
                    except (json.JSONDecodeError, TypeError):
                        pass

        conn.close()

    return True, ""


def _dispatch_by_rules(repo: str, pr_num: int, signals: list[str]) -> None:
    """Evaluate dispatch rules against incoming signals for a PR."""
    from .github import _get_pr_data
    from .signals import is_babysitting, _record

    if not signals:
        return

    with _pause_lock:
        if _PAUSED:
            return

    pr_data = _get_pr_data(repo, pr_num)
    project_name = _repo_to_project_name(repo)

    with _dispatch_rules_lock:
        rules = list(_dispatch_rules)

    for rule in rules:
        if not rule.get("enabled", True):
            continue

        rule_project = rule.get("project", "*")
        if rule_project != "*" and rule_project != project_name:
            continue

        rule_signals = rule.get("signals", [])
        matched_signal = next((s for s in signals if s in rule_signals), None)
        if not matched_signal:
            continue

        action = rule.get("action", "")
        rule_name = rule.get("name", rule.get("id", "?"))

        if action == "babysit":
            if not is_babysitting(repo, pr_num):
                log.debug("Dispatch rule %r: skipped %s#%d → babysit (not babysitting)",
                          rule_name, repo, pr_num)
                continue

        conditions = rule.get("conditions", [])
        if pr_data:
            if conditions and not _evaluate_conditions(conditions, pr_data):
                log.debug("Dispatch rule %r: conditions not met for %s#%d (signal=%s)",
                          rule_name, repo, pr_num, matched_signal)
                continue

            ok, skip_reason = _should_dispatch_rule(rule, repo, pr_num, pr_data)
            if not ok:
                log.info("Dispatch rule %r: skipped %s#%d → %s (%s)",
                         rule_name, repo, pr_num, action, skip_reason)
                continue
        elif conditions:
            log.info("Dispatch rule %r: skipped %s#%d → %s (PR not found, cannot evaluate conditions)",
                     rule_name, repo, pr_num, action)
            continue

        meta = {}
        dedup_field = rule.get("dedup_field", "")
        if dedup_field and pr_data:
            meta[dedup_field] = pr_data.get(dedup_field, "")

        log.info("Dispatch rule %r: %s#%d signal=%s → %s",
                 rule_name, repo, pr_num, matched_signal, action)

        branch = pr_data.get("head_ref", "") if pr_data else ""
        jid = enqueue_job(
            job_type=action,
            repo=repo,
            pr=pr_num,
            branch=branch,
            signal_name=matched_signal,
            meta=meta,
        )
        _record("dispatched", repo, pr_num, matched_signal,
                route=f"rule:{rule_name}", result="ok",
                detail=f"action={action}", job_id=jid)


# ---------------------------------------------------------------------------
# Triage → fix dispatch
# ---------------------------------------------------------------------------

_triage_dispatch_lock = threading.Lock()


def _dispatch_triage_fixes() -> None:
    """Check JIRA state for undispatched ACTIONABLE issues and create fix jobs."""
    from .signals import add_babysit

    with _triage_dispatch_lock:
        if not JIRA_STATE_FILE.is_file():
            return

        try:
            state = json.loads(JIRA_STATE_FILE.read_text())
        except (json.JSONDecodeError, OSError) as e:
            log.warning("Triage dispatch: failed to read JIRA state: %s", e)
            return

        triaged = state.get("triaged_issues", {})
        max_slots = state.get("settings", {}).get("max_in_progress", 7)

        bot_user = os.environ.get("FORGEBOT_GH_USER", "gnodet")
        open_prs = 0
        seen_repos: set[str] = set()
        for key in triaged:
            project_key = key.split("-")[0]
            repo = _JIRA_PROJECT_REPO.get(project_key, "")
            if repo and repo not in seen_repos:
                seen_repos.add(repo)
                try:
                    result = subprocess.run(
                        ["gh", "search", "prs", "--author", bot_user,
                         "--state", "open", "--repo", repo,
                         "--json", "number", "--limit", "100"],
                        capture_output=True, text=True, timeout=15,
                    )
                    if result.returncode == 0 and result.stdout.strip():
                        open_prs += len(json.loads(result.stdout.strip()))
                except Exception:
                    pass
        if open_prs >= max_slots:
            log.info("Triage dispatch: %d/%d open bot PRs, skipping", open_prs, max_slots)
            return

        dispatched_count = 0

        for key, entry in triaged.items():
            if entry.get("verdict") != "ACTIONABLE":
                continue
            if entry.get("dispatched"):
                continue
            if open_prs + dispatched_count >= max_slots:
                break

            project_key = key.split("-")[0]
            repo = _JIRA_PROJECT_REPO.get(project_key, "")

            branch = f"fix/{key}"
            action = _get_action("fix-issue")
            if action and action.get("prompt"):
                prompt = action["prompt"].format(
                    jira_key=key,
                    summary=entry.get("summary", entry.get("reason", "")),
                    priority=entry.get("priority", ""),
                    components=entry.get("components", ""),
                    reason=entry.get("reason", ""),
                    branch=branch,
                    state_file=JIRA_STATE_FILE,
                )
            else:
                prompt = (
                    f"Fix JIRA issue {key}: "
                    f"{entry.get('summary', entry.get('reason', ''))}"
                )
            jid = enqueue_job(
                job_type="fix-issue",
                repo=repo,
                pr=0,
                branch=branch,
                prompt=prompt,
            )
            log.info("Triage dispatch: %s → fix job #%d (branch %s)", key, jid, branch)

            entry["dispatched"] = True
            entry["branch"] = branch
            entry["dispatched_at"] = time.strftime(
                "%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())
            entry["job_id"] = jid
            dispatched_count += 1

        if dispatched_count:
            try:
                JIRA_STATE_FILE.write_text(json.dumps(state, indent=2))
            except OSError as e:
                log.error("Triage dispatch: failed to update state: %s", e)
            log.info("Triage dispatch: created %d fix job(s)", dispatched_count)
            _sse_publish("__all__", "notification", {"type": "triage_updated"})


def _babysit_fix_issue_pr(job_id: int) -> None:
    """After a fix-issue job completes, register its PR for babysitting."""
    from .signals import add_babysit
    try:
        state = json.loads(JIRA_STATE_FILE.read_text())
    except (json.JSONDecodeError, OSError):
        return

    for key, entry in state.get("triaged_issues", {}).items():
        if entry.get("job_id") != job_id:
            continue
        pr_url = entry.get("pr_url", "")
        if not pr_url:
            return
        m = re.match(r"https://github\.com/([^/]+/[^/]+)/pull/(\d+)", pr_url)
        if not m:
            return
        repo, pr_num = m.group(1), int(m.group(2))
        branch = entry.get("branch", "")
        ok, msg = add_babysit(repo, pr_num, branch=branch)
        if ok:
            log.info("Fix-issue job #%d (%s): registered %s#%d for babysit",
                     job_id, key, repo, pr_num)
        return


# ---------------------------------------------------------------------------
# Models configuration
# ---------------------------------------------------------------------------

_MODELS_FILE = SCRIPTS_DIR / "forgebot-models.json"

_DEFAULT_MODELS = [
    {"id": "claude-opus-4-6", "label": "Opus 4.6", "enabled": True},
    {"id": "claude-opus-4-6[1m]", "label": "Opus 4.6 (1M)", "enabled": True},
    {"id": "claude-sonnet-4-5", "label": "Sonnet 4.5", "enabled": True},
    {"id": "claude-haiku-4-5", "label": "Haiku 4.5", "enabled": True},
]

_models_lock = threading.Lock()
_models: list[dict] = []


def _load_models() -> None:
    global _models
    if _MODELS_FILE.exists():
        try:
            with open(_MODELS_FILE) as f:
                _models = json.load(f)
            log.info("Loaded %d models", len(_models))
            return
        except Exception as e:
            log.warning("Failed to load models: %s", e)
    _models = list(_DEFAULT_MODELS)


def _save_models() -> None:
    try:
        tmp = _MODELS_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_models, f, indent=2)
        tmp.replace(_MODELS_FILE)
    except Exception as e:
        log.error("Failed to save models: %s", e)


def get_enabled_models() -> list[dict]:
    with _models_lock:
        return [m for m in _models if m.get("enabled", True)]


def test_model(model_id: str) -> dict:
    try:
        result = subprocess.run(
            ["claude", "-p", "Reply with just: OK", "--output-format", "json",
             "--model", model_id, "--max-turns", "1",
             "--dangerously-skip-permissions"],
            capture_output=True, text=True, timeout=30,
            env={**_build_session_env(), "CLAUDE_CODE_ENTRYPOINT": "forgebot-test"},
        )
        if result.returncode == 0:
            try:
                data = json.loads(result.stdout)
                cost = data.get("cost_usd", data.get("total_cost_usd", 0))
                return {"ok": True, "model": model_id, "cost_usd": cost}
            except json.JSONDecodeError:
                return {"ok": True, "model": model_id, "output": result.stdout[:200]}
        return {"ok": False, "model": model_id, "error": result.stderr[:300]}
    except subprocess.TimeoutExpired:
        return {"ok": False, "model": model_id, "error": "timeout (30s)"}
    except Exception as e:
        return {"ok": False, "model": model_id, "error": str(e)[:300]}


# ---------------------------------------------------------------------------
# Job Queue + Worker Pool
# ---------------------------------------------------------------------------

_worker_lock = threading.Lock()
_running_workers: int = 0
_finished_sessions: set[str] = set()


def enqueue_job(
    job_type: str,
    repo: str = "",
    pr: int = 0,
    branch: str = "",
    worktree: str = "",
    signal_name: str = "",
    prompt: str = "",
    meta: dict = None,
) -> int:
    from .github import _get_pr_data
    action = _get_action(job_type)
    priority = action["priority"] if action else PRIORITY_MAP.get(job_type, PRIORITY_BABYSIT)
    project = _repo_to_project(repo)
    now = time.time()

    if not prompt:
        prompt = _build_prompt(job_type, repo, pr, branch, signal_name, meta or {})

    if pr and repo and meta is None:
        meta = {}
    if pr and repo and "head_sha" not in (meta or {}):
        pr_data = _get_pr_data(repo, pr)
        if pr_data:
            if meta is None:
                meta = {}
            meta["head_sha"] = pr_data.get("head_sha", "")

    with _db_lock:
        conn = _get_db()
        cur = conn.execute(
            """INSERT INTO jobs
               (type, priority, repo, project, pr, branch, worktree,
                signal, prompt, status, created_at, meta)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?)""",
            (job_type, priority, repo, project, pr, branch, worktree,
             signal_name, prompt, now, json.dumps(meta or {})),
        )
        job_id = cur.lastrowid
        conn.commit()
        conn.close()

    log.info("Job enqueued: #%d [%s] %s#%s (priority=%d)", job_id, job_type, repo, pr, priority)
    _sse_publish("__all__", "notification", {
        "type": "job_enqueued", "job_id": job_id,
        "job_type": job_type, "repo": repo, "pr": pr,
    })
    _try_dispatch_next_job()
    return job_id


# ---------------------------------------------------------------------------
# Prompts
# ---------------------------------------------------------------------------

_PROMPTS_FILE = SCRIPTS_DIR / "forgebot-prompts.json"

_DEFAULT_PROMPTS = {
    "system": (
        "You are running inside ForgeBot, an automated PR orchestrator.\n\n"
        "## Important rules\n\n"
        "- You were triggered by a SPECIFIC event on a PR. Handle that event and exit.\n"
        "- Do NOT set up your own CI monitoring, polling loops, or watchers. "
        "The gateway handles event detection and will spawn a new session if something else happens.\n"
        "- Do NOT use the Monitor tool to watch CI. If you pushed a fix, just exit — "
        "the gateway will notify us when CI finishes.\n"
        "- NEVER merge a PR on your own initiative. You may review, comment, push fixes, "
        "and report status, but do NOT run `gh pr merge` or equivalent unless the user's "
        "prompt explicitly asks you to merge.\n"
        "- When you're done, just finish normally. No need to call any callback endpoint.\n"
        "- Be concise and focused on the task at hand.\n"
        "- If you are running low on turns and cannot finish the task, write a clear summary "
        "of what remains to be done as your last message. List the specific next steps so "
        "a follow-up session can pick up where you left off."
    ),
    "review": (
        "Review the pull request {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/review-pr skill for the review workflow. "
        "Post your review with inline comments on specific lines.\n\n"
        "Before starting: check if you (the bot) have already reviewed the current HEAD "
        "commit by running `gh api repos/{repo}/pulls/{pr}/reviews`. If your last review "
        "is on the current HEAD commit, skip the review and exit — no changes since your "
        "last review.\n\n"
        "You MUST always submit a review to GitHub. Do not ask for confirmation — submit "
        "directly. Use the appropriate review event: APPROVE if no significant issues, "
        "REQUEST_CHANGES if blocking issues found, COMMENT if only suggestions/questions. "
        "Never finish without posting a review."
    ),
    "CI_FAILED": (
        "The CI has failed on {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/fix-ci-errors skill. "
        "Investigate the CI failure logs, identify the root cause, fix the code, and push the fix. "
        "The PR branch lives in repo {head_repo}. Push to: "
        "git push https://github.com/{head_repo}.git HEAD:{branch}\n"
        "Do NOT wait for CI to finish after pushing — just push and exit."
    ),
    "CHANGES_REQUESTED": (
        "Changes were requested on {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/address-review skill. "
        "Read the review comments, understand what the reviewer wants, "
        "address each comment with code changes, and push the fixes. "
        "The PR branch lives in repo {head_repo}. Push to: "
        "git push https://github.com/{head_repo}.git HEAD:{branch}\n\n"
        "After pushing, resolve each review thread you have addressed using "
        "the GitHub GraphQL API (resolveReviewThread mutation). "
        "Only resolve threads where you actually made the requested change."
    ),
    "NEW_COMMENTS": (
        "New comments were posted on {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/address-review skill. "
        "Read the new comments. If they require code changes, make them and push. "
        "If they are just informational, acknowledge them if appropriate. "
        "The PR branch lives in repo {head_repo}. Push to: "
        "git push https://github.com/{head_repo}.git HEAD:{branch}\n\n"
        "After addressing review comments, resolve each review thread you have "
        "addressed using the GitHub GraphQL API (resolveReviewThread mutation). "
        "Only resolve threads where you actually made the requested change."
    ),
    "CONFLICTING": (
        "The branch {branch} on {repo}#{pr} has merge conflicts with the base branch ({base_ref}). "
        "Merge the base branch into the PR branch to resolve all conflicts. "
        "Do NOT rebase — use `git merge` to avoid rewriting history.\n\n"
        "The PR branch lives in repo {head_repo}. Push the resolved merge to that repo:\n"
        "  git push https://github.com/{head_repo}.git HEAD:{branch}\n\n"
        "Preserve the intent of the PR changes while incorporating upstream changes. "
        "After resolving and pushing, exit."
    ),
    "CI_GREEN": (
        "CI has passed on {repo}#{pr} (branch: {branch}). "
        "Check if the PR is ready to merge (approved, no unresolved threads, CI green). "
        "If everything is good, report the status. Do not merge."
    ),
    "APPROVED": (
        "The PR {repo}#{pr} (branch: {branch}) has been approved. "
        "Check if CI is green and there are no unresolved threads. "
        "If ready, report the status. Do not merge."
    ),
    "merge": (
        "Squash-merge the pull request {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/merge-pr skill. "
        "You are authorized to approve and merge this PR without asking for confirmation. "
        "If the PR has no approvals, run `gh pr review {pr} --repo {repo} --approve` first. "
        "Still check that CI is green and there are no unresolved review threads — "
        "abort if those checks fail."
    ),
    "backport": (
        "Backport the changes from {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/backport-pr skill. "
        "Create the backport PR(s) for the appropriate maintenance branches."
    ),
    "default": (
        "An event occurred on {repo}#{pr} (branch: {branch}): {signal}. "
        "Investigate and take the appropriate action."
    ),
}

_prompts_lock = threading.Lock()
_prompts: dict[str, str] = {}


def _load_prompts() -> None:
    global _prompts
    if _PROMPTS_FILE.exists():
        try:
            with open(_PROMPTS_FILE) as f:
                _prompts = json.load(f)
            log.info("Loaded %d prompt templates", len(_prompts))
            return
        except Exception as e:
            log.warning("Failed to load prompts: %s — using defaults", e)
    _prompts = dict(_DEFAULT_PROMPTS)


def _save_prompts() -> None:
    try:
        tmp = _PROMPTS_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_prompts, f, indent=2)
        tmp.replace(_PROMPTS_FILE)
    except Exception as e:
        log.error("Failed to save prompts: %s", e)


def _get_system_prompt(project: str = "", job_type: str = "") -> str:
    from .worktrees import _get_skill_hint
    with _prompts_lock:
        base = _prompts.get("system", _DEFAULT_PROMPTS["system"])
    action = _get_action(job_type)
    if action and action.get("allow_merge"):
        base = base.replace(
            "NEVER merge a PR on your own initiative. You may review, comment, push fixes, "
            "and report status, but do NOT run `gh pr merge` or equivalent unless the user's "
            "prompt explicitly asks you to merge.",
            "You are authorized to merge this PR if all checks pass, it is approved, "
            "and there are no unresolved threads."
        )
    skill_hint = _get_skill_hint(project)
    if skill_hint:
        return base + "\n\n" + skill_hint
    return base


def _format_pr_context(pr_data: dict, repo: str, pr: int) -> str:
    if not pr_data:
        return ""
    lines = [f"\n\n--- PR Context (from cache — do not re-fetch) ---"]
    lines.append(f"Title: {pr_data.get('title', '')}")
    lines.append(f"Author: {pr_data.get('author', '')}")
    lines.append(f"Branch: {pr_data.get('base_ref', 'main')} ← {pr_data.get('head_ref', '')}")
    lines.append(f"Head repo: {pr_data.get('head_repo', repo)}")
    lines.append(f"URL: {pr_data.get('url', '')}")
    lines.append(f"State: draft={pr_data.get('draft', False)}, mergeable={pr_data.get('mergeable', '')}")
    lines.append(f"Stats: +{pr_data.get('additions', 0)} -{pr_data.get('deletions', 0)}, {pr_data.get('changed_files', 0)} files")
    labels = [l["name"] for l in pr_data.get("labels", [])]
    if labels:
        lines.append(f"Labels: {', '.join(labels)}")
    ci = pr_data.get("ci", "none")
    lines.append(f"CI: {ci}")
    checks = pr_data.get("checks", [])
    failed = [c for c in checks if c.get("status") == "failure"]
    if failed:
        lines.append("Failed checks: " + ", ".join(c["name"] for c in failed))
    reviews = pr_data.get("reviews", [])
    if reviews:
        review_summary = ", ".join(f"{r['author']}={r['state']}" for r in reviews)
        lines.append(f"Reviews: {review_summary}")
    unresolved = pr_data.get("unresolved_threads", [])
    if unresolved:
        lines.append(f"Unresolved threads ({len(unresolved)}):")
        for t in unresolved:
            loc = f"{t.get('path', '')}:{t.get('line', '')}" if t.get("path") else ""
            lines.append(f"  - {loc} ({t.get('author', '')}): {(t.get('body', '') or '')[:120]}")
    body = (pr_data.get("body") or "").strip()
    if body:
        lines.append(f"Description:\n{body[:1000]}")
    lines.append("--- End PR Context ---")
    return "\n".join(lines)


def _build_prompt(job_type: str, repo: str, pr: int, branch: str,
                  signal_name: str, meta: dict) -> str:
    from .github import _get_pr_data
    pr_data = _get_pr_data(repo, pr)
    all_labels = [l["name"] for l in (pr_data or {}).get("labels", [])]
    port_branches = []
    for l in all_labels:
        m = re.match(r'(?:backport-to-|backport-|forward-port-to-|forward-port-|port/)(.*)', l)
        if m and m.group(1) and m.group(1) != 'skip':
            port_branches.append(m.group(1))
    vars = {
        "repo": repo, "pr": pr, "branch": branch, "signal": signal_name,
        "labels": ", ".join(all_labels) if all_labels else "none",
        "backport_branches": ", ".join(port_branches) if port_branches else "",
        "head_repo": (pr_data or {}).get("head_repo", repo),
        "base_ref": (pr_data or {}).get("base_ref", "main"),
    }
    with _prompts_lock:
        if signal_name and signal_name in _prompts:
            prompt = _prompts[signal_name].format(**vars)
            return prompt + _format_pr_context(pr_data, repo, pr)
        if job_type in _prompts:
            prompt = _prompts[job_type].format(**vars)
            return prompt + _format_pr_context(pr_data, repo, pr)
    signal_action_id = signal_name.lower() if signal_name else ""
    signal_action = _get_action(signal_action_id)
    if signal_action and signal_action.get("prompt"):
        prompt = signal_action["prompt"].format(**vars)
        return prompt + _format_pr_context(pr_data, repo, pr)
    action = _get_action(job_type)
    if action and action.get("prompt"):
        prompt = action["prompt"].format(**vars)
        return prompt + _format_pr_context(pr_data, repo, pr)
    with _prompts_lock:
        template = _prompts.get("default", _DEFAULT_PROMPTS["default"])
    prompt = template.format(**vars)
    return prompt + _format_pr_context(pr_data, repo, pr)


# ---------------------------------------------------------------------------
# Worker dispatch
# ---------------------------------------------------------------------------

def _try_dispatch_next_job() -> None:
    global _running_workers
    from .config import MAX_WORKERS
    from .signals import _listeners, _registry_lock

    with _pause_lock:
        if _PAUSED:
            return

    with _worker_lock:
        if _running_workers >= MAX_WORKERS:
            return

    paused_keys = set()
    with _registry_lock:
        for lkey, entry in _listeners.items():
            if entry.get("pr", 0) == 0 and entry.get("paused"):
                paused_keys.add(entry["repo"])

    with _db_lock:
        conn = _get_db()
        if paused_keys:
            placeholders = ",".join("?" for _ in paused_keys)
            row = conn.execute(
                f"SELECT * FROM jobs WHERE status='queued'"
                f" AND COALESCE(project,'') NOT IN ({placeholders})"
                f" AND COALESCE(repo,'') NOT IN ({placeholders})"
                f" ORDER BY priority, created_at LIMIT 1",
                list(paused_keys) + list(paused_keys),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT * FROM jobs WHERE status='queued' ORDER BY priority, created_at LIMIT 1"
            ).fetchone()
        conn.close()

    if not row:
        return

    job = dict(row)

    with _worker_lock:
        if _running_workers >= MAX_WORKERS:
            return
        _running_workers += 1

    log.info("Dispatching job #%d [%s] %s#%s", job["id"], job["type"], job["repo"], job["pr"])
    _sse_publish("__all__", "notification", {
        "type": "job_started", "job_id": job["id"],
        "job_type": job["type"], "repo": job["repo"], "pr": job["pr"],
    })

    with _db_lock:
        conn = _get_db()
        conn.execute(
            "UPDATE jobs SET status='running', started_at=? WHERE id=?",
            (time.time(), job["id"]),
        )
        conn.commit()
        conn.close()

    from .sessions import create_session, start_session
    session_id = create_session(
        prompt=job["prompt"],
        session_type=job["type"],
        repo=job["repo"],
        pr=job["pr"],
        branch=job["branch"],
        worktree=job["worktree"],
        job_id=job["id"],
    )

    with _db_lock:
        conn = _get_db()
        conn.execute("UPDATE jobs SET session_id=? WHERE id=?", (session_id, job["id"]))
        conn.commit()
        conn.close()

    start_session(session_id)


def _on_session_finished() -> None:
    global _running_workers
    with _worker_lock:
        _running_workers = max(0, _running_workers - 1)
    _try_dispatch_next_job()


def _reconcile_workers() -> None:
    global _running_workers
    with _db_lock:
        conn = _get_db()
        actual = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE status='running'"
        ).fetchone()[0]
        conn.close()
    with _worker_lock:
        if _running_workers != actual:
            log.warning("Worker count drift: counter=%d, actual running jobs=%d — correcting",
                        _running_workers, actual)
            _running_workers = actual


def _session_reaper() -> None:
    from .config import _shutting_down
    from .sessions import _active_sessions, _sessions_lock, _finish_session

    while not _shutting_down:
        time.sleep(30)

        with _sessions_lock:
            snapshot = {k: v for k, v in _active_sessions.items()}
        for sid, state in snapshot.items():
            proc = state.get("proc")
            if not proc:
                continue
            rc = proc.poll()
            if rc is None:
                continue
            started = state.get("started_at", 0)
            if time.time() - started < 30:
                continue
            log.warning("Reaper: session %s process exited (rc=%d) but was not reaped — cleaning up",
                        sid[:8], rc)
            try:
                proc.stdout.close()
            except Exception:
                pass
            _finish_session(sid, "done" if rc == 0 else "error", exit_code=rc)

        with _sessions_lock:
            active_ids = set(_active_sessions.keys())
        with _db_lock:
            conn = _get_db()
            db_running = conn.execute(
                "SELECT id, pid, job_id, started_at FROM sessions WHERE status = 'running'"
            ).fetchall()
            conn.close()
        now = time.time()
        for row in db_running:
            sid = row["id"]
            if sid in active_ids:
                continue
            pid = row["pid"]
            started = row["started_at"] or 0
            if now - started < 60:
                continue
            if pid and _pid_alive(pid):
                continue
            log.warning("Reaper: DB session %s (pid=%s) is dead but still marked running — cleaning up",
                        sid[:8], pid)
            with _db_lock:
                conn = _get_db()
                conn.execute(
                    "UPDATE sessions SET status='killed', finished_at=?, "
                    "error='reaped — process not found' WHERE id=? AND status='running'",
                    (now, sid),
                )
                if row["job_id"]:
                    conn.execute(
                        "UPDATE jobs SET status='error', finished_at=? WHERE id=? AND status='running'",
                        (now, row["job_id"]),
                    )
                conn.commit()
                conn.close()
            _on_session_finished()

        _reconcile_workers()


def list_jobs(limit: int = 50, offset: int = 0, status: str = "") -> dict:
    where = ""
    params: list = []
    if status:
        where = "WHERE status = ?"
        params.append(status)
    with _db_lock:
        conn = _get_db()
        total = conn.execute(
            f"SELECT COUNT(*) FROM jobs {where}", params,
        ).fetchone()[0]
        rows = conn.execute(
            f"SELECT * FROM jobs {where} ORDER BY created_at DESC LIMIT ? OFFSET ?",
            (*params, limit, offset),
        ).fetchall()
        items = []
        for r in rows:
            d = dict(r)
            if d.get("session_id"):
                last = conn.execute(
                    """SELECT data FROM transcript
                       WHERE session_id=? AND type='assistant'
                       ORDER BY seq DESC LIMIT 1""",
                    (d["session_id"],),
                ).fetchone()
                if last:
                    try:
                        msg = json.loads(last["data"]).get("message", {})
                        texts = [c.get("text", "") for c in msg.get("content", []) if c.get("type") == "text"]
                        d["last_message"] = "\n".join(texts)[:500] if texts else ""
                    except (json.JSONDecodeError, KeyError):
                        d["last_message"] = ""
            items.append(d)
        conn.close()
    return {"items": items, "total": total, "limit": limit, "offset": offset}


def get_queue_stats() -> dict:
    with _db_lock:
        conn = _get_db()
        queued = conn.execute("SELECT COUNT(*) FROM jobs WHERE status='queued'").fetchone()[0]
        running = conn.execute("SELECT COUNT(*) FROM jobs WHERE status='running'").fetchone()[0]
        done_today = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE status IN ('done','error','budget') AND finished_at > ?",
            (time.time() - 86400,),
        ).fetchone()[0]
        avg_wait = conn.execute(
            """SELECT AVG(started_at - created_at) FROM jobs
               WHERE started_at IS NOT NULL AND finished_at > ?""",
            (time.time() - 86400,),
        ).fetchone()[0]
        avg_run = conn.execute(
            """SELECT AVG(finished_at - started_at) FROM jobs
               WHERE finished_at IS NOT NULL AND started_at IS NOT NULL AND finished_at > ?""",
            (time.time() - 86400,),
        ).fetchone()[0]
        by_priority = conn.execute(
            """SELECT priority, COUNT(*) as count FROM jobs
               WHERE status='queued' GROUP BY priority ORDER BY priority"""
        ).fetchall()
        conn.close()
    return {
        "queued": queued,
        "running": running,
        "done_today": done_today,
        "avg_wait_s": round(avg_wait or 0, 1),
        "avg_run_s": round(avg_run or 0, 1),
        "by_priority": [dict(r) for r in by_priority],
    }
