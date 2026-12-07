"""Job queue, worker pool, actions, rules, dispatch rules, triage, models, and prompt building."""

import json
import os
import re
import subprocess
import threading
import time
from pathlib import Path

import forgebot.config as cfg
from .config import (
    SCRIPTS_DIR, JIRA_STATE_FILE, _JIRA_PROJECT_REPO,
    BOT_USER, DEFAULT_MODEL, DEFAULT_MAX_TURNS,
    PRIORITY_BABYSIT, PRIORITY_MAP, SIGNAL_TO_JOB_TYPE,
    MAX_WORKERS, _pause_lock, _build_session_env,
)
from .db import _pid_alive, _repo_to_project, _sse_publish, log
from .utils import load_json, save_json, db_conn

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
    _rules = load_json(_RULES_FILE, list(_DEFAULT_RULES))
    log.info("Loaded %d model/turns rules", len(_rules))


def _save_rules() -> None:
    save_json(_RULES_FILE, _rules)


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
        "prompt": "Review the pull request {repo}#{pr} (branch: {branch}). Use the oss-helper/review-pr skill for the review workflow.\n\nThe PR context (metadata, full diff, PR commits) has been pre-fetched and written to `.forgebot-context.md` in the worktree. READ THIS FILE FIRST — it contains everything needed for initial analysis. Only call the GitHub API for data not present there.\n\nYou MUST submit the review to GitHub directly — do not ask for confirmation. Use the appropriate review event: APPROVE if no significant issues, REQUEST_CHANGES if blocking issues, COMMENT if only suggestions/questions. Never finish without posting a review.",
        "model": "claude-sonnet-4-5", "max_turns": 50, "effort": "high", "priority": 2, "color": "#7c3aed", "allow_merge": False,
        "context": {
            "inject_diff": True,
            "diff_max_bytes": 524288,
            "inject_pr_commits": True,
            "inject_reviews_if_changes_requested": True,
            "inject_inline_comments_if_unresolved": True,
        },
    },
    {
        "id": "babysit", "label": "Babysit",
        "prompt": "An event occurred on {repo}#{pr} (branch: {branch}): {signal}.\n\nThe PR context has been pre-fetched and written to `.forgebot-context.md` in the worktree. READ THIS FILE FIRST. Only call the GitHub API for data not present there.\n\nAct according to the signal:\n- CI_FAILED → Investigate CI logs (pre-fetched in context file), determine if flaky or code issue. Fix if possible, rerun if flaky. Push to: `git push https://github.com/{head_repo}.git HEAD:{branch}`\n- CI_GREEN → Check if PR is ready: approved, no unresolved threads. If draft, undraft it.\n- CHANGES_REQUESTED → Read review comments (pre-fetched in context file), fix all issues in a single commit, push.\n- NEW_COMMENTS → Read comments (pre-fetched in context file), fix code issues if any, push.\n- APPROVED → Verify ALL prior review findings are addressed. Report merge-readiness.\n- CONFLICTING → Merge base branch into PR branch (do NOT rebase unless draft). Push.\n- PUSHED → Check CI status, nothing to do if pending.\n\nBefore any push: batch all fixes in one commit, run compile check, push to correct remote based on Head repo.\nAfter fixing review comments: resolve threads via GraphQL silently (no 'Fixed in SHA.' comments).",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 5, "color": "#2563eb", "allow_merge": False,
        "context": {
            "inject_diff": False,
            "inject_ci_runs": True,
            "inject_ci_logs": True,
            "ci_logs_max_bytes": 102400,
            "inject_reviews": True,
            "inject_inline_comments": True,
        },
    },
    {
        "id": "fix", "label": "Fix CI",
        "prompt": "The CI has failed on {repo}#{pr} (branch: {branch}). Investigate the CI failure logs, identify the root cause, and fix the code.\n\nIMPORTANT: You are already on the PR branch. Do NOT create a new branch or a new PR. Fix the code in place and push to the existing PR.\n\nThe CI failure logs have been pre-fetched and written to `.forgebot-context.md` in the worktree. READ THIS FILE FIRST — it contains the failed run list and log excerpts. Only call the GitHub API for data not present there (e.g., full log if the excerpt is insufficient).\n\nSteps:\n1. Read CI status and failed logs from `.forgebot-context.md`.\n2. Determine if the failure is a flaky test (compare with recent green runs on main). If flaky, rerun: `gh run rerun <RUN_ID> --repo {repo} --failed` and exit.\n3. If fixable: apply the fix, run `mvn compile -B -pl <affected-modules> -am` to confirm it compiles, then commit and push.\n4. Push to: `git push https://github.com/{head_repo}.git HEAD:{branch}`\n5. Do NOT wait for CI to finish after pushing — just push and exit.\n\nConstraints: NEVER disable/skip/delete failing tests. NEVER weaken assertions. Fix root causes only.",
        "model": "claude-sonnet-4-5", "max_turns": 50, "effort": "high", "priority": 4, "color": "#dc2626", "allow_merge": False,
        "context": {
            "inject_ci_runs": True,
            "inject_ci_logs": True,
            "ci_logs_max_bytes": 102400,
        },
    },
    {
        "id": "fix-issue", "label": "Fix Issue",
        "prompt": "Fix JIRA issue {jira_key}: {summary}\n\nJIRA URL: https://issues.apache.org/jira/browse/{jira_key}\nPriority: {priority}\nComponents: {components}\nTriage reason: {reason}\n\nYou are already on branch {branch}. Do NOT create a new branch — work on this branch directly.\n\nBefore starting: search GitHub for existing PRs mentioning {jira_key} using `gh search prs {jira_key} --repo <repo>`. If a PR already exists (open or merged), skip the fix and exit.\n\nUse the oss-helper/fix-issue skill.\n\nAfter creating the PR, update the state file at {state_file}:\n- Set \"dispatched\": true\n- Set \"dispatched_at\": current ISO timestamp\n- Set \"pr_url\": the PR URL",
        "model": "claude-sonnet-4-5", "max_turns": 50, "effort": "high", "priority": 4, "color": "#dc2626", "allow_merge": False,
        "context": {},
    },
    {
        "id": "triage", "label": "Triage",
        "prompt": "Triage the issue or pull request {repo}#{pr} (branch: {branch}). Use the oss-helper/oss-triage-issue skill. Assess severity, classify the problem, and recommend next steps. Submit your triage directly without asking for confirmation.",
        "model": "claude-haiku-4-5", "max_turns": 20, "effort": "medium", "priority": 3, "color": "#0891b2", "allow_merge": False,
        "context": {},
    },
    {
        "id": "merge", "label": "Merge",
        "prompt": "Squash-merge the pull request {repo}#{pr} (branch: {branch}). Use the oss-helper/merge-pr skill.\n\nThe PR context (reviews, CI status) has been pre-fetched and written to `.forgebot-context.md`. READ THIS FILE FIRST.\n\nYou are authorized to approve and merge this PR without asking for confirmation. If the PR has no approvals, run `gh pr review {pr} --repo {repo} --approve` first. Skip the interactive confirmation steps in the skill — proceed directly.\n\nIMPORTANT: `reviewDecision` only reflects APPROVE/CHANGES_REQUESTED reviews. COMMENT-type reviews do NOT change reviewDecision. Abort if unresolved findings remain.\n\nStill check that CI is green and there are no unresolved review threads — abort if those checks fail.",
        "model": "claude-haiku-4-5", "max_turns": 15, "effort": "low", "priority": 5, "color": "#15803d", "allow_merge": True,
        "context": {
            "inject_reviews": True,
            "inject_inline_comments_if_unresolved": True,
        },
    },
    {
        "id": "backport", "label": "Backport",
        "prompt": "Port the changes from {repo}#{pr} (branch: {branch}) to these target branches: {backport_branches}.\nLabels on the PR: {labels}\n\nUse the oss-helper/backport-pr skill. Proceed without asking for confirmation at any step. For the sanity build, use `mvn compile -B -DskipTests` by default (backport correctness is validated upstream).",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 6, "color": "#d97706", "allow_merge": False,
        "context": {},
    },
    {"id": "manual", "label": "Manual", "prompt": "", "model": "", "max_turns": 50, "effort": "", "priority": 1, "color": "#059669", "allow_merge": False, "context": {}},
    {"id": "cron", "label": "Cron", "prompt": "", "model": "claude-sonnet-4-5", "max_turns": 15, "effort": "medium", "priority": 7, "color": "#334155", "allow_merge": False, "context": {}},
    {
        "id": "changes_requested", "label": "Address Changes",
        "prompt": "Changes were requested on {repo}#{pr} (branch: {branch}). Read the review comments, understand what the reviewer wants, and address each comment with code changes.\n\nThe full review bodies and inline comments have been pre-fetched and written to `.forgebot-context.md`. READ THIS FILE FIRST — it contains everything needed to understand what changes are requested.\n\nFix ALL findings in a SINGLE commit — do not push incrementally. Run `mvn compile -B -pl <affected-modules> -am` before pushing.\nPush to: `git push https://github.com/{head_repo}.git HEAD:{branch}`\n\nAfter pushing, resolve each addressed thread via GraphQL — do NOT post 'Fixed in SHA.' reply comments. Only resolve threads where you actually made the requested change.",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 5, "color": "#2563eb", "allow_merge": False,
        "context": {
            "inject_diff": True,
            "diff_max_bytes": 204800,
            "inject_reviews": True,
            "inject_inline_comments": True,
        },
    },
    {
        "id": "new_comments", "label": "Handle Comments",
        "prompt": "New comments were posted on {repo}#{pr} (branch: {branch}). The full comment bodies have been pre-fetched and written to `.forgebot-context.md`. READ THIS FILE FIRST.\n\nIf comments require code changes: fix ALL in a single commit, run `mvn compile -B -pl <affected-modules> -am`, then push to `git push https://github.com/{head_repo}.git HEAD:{branch}`.\nIf comments are informational: acknowledge if appropriate.\n\nAfter addressing comments, resolve each addressed thread via GraphQL (silently — no 'Fixed in SHA.' replies). Only resolve threads where you actually made the requested change.",
        "model": "claude-sonnet-4-5", "max_turns": 25, "effort": "high", "priority": 5, "color": "#2563eb", "allow_merge": False,
        "context": {
            "inject_issue_comments": True,
            "inject_inline_comments": True,
        },
    },
]

_actions_lock = threading.Lock()
_actions: list[dict] = []


def _load_actions() -> None:
    global _actions
    _actions = load_json(_ACTIONS_FILE, lambda: [dict(a) for a in _DEFAULT_ACTIONS])
    log.info("Loaded %d action definitions", len(_actions))


def _save_actions() -> None:
    save_json(_ACTIONS_FILE, _actions)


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
    _dispatch_rules = load_json(_DISPATCH_RULES_FILE, [])
    log.info("Loaded %d dispatch rules", len(_dispatch_rules))


def _save_dispatch_rules() -> None:
    save_json(_DISPATCH_RULES_FILE, _dispatch_rules)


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

    with db_conn() as conn:
        if cooldown_hours > 0:
            cutoff = time.time() - cooldown_hours * 3600
            row = conn.execute(
                "SELECT MAX(created_at) as latest FROM jobs WHERE repo=? AND pr=? AND type=?",
                (repo, pr_num, action),
            ).fetchone()
            if row and row["latest"] and row["latest"] > cutoff:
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
                            return False, f"dedup ({dedup_field}={current_value[:8]})"
                    except (json.JSONDecodeError, TypeError):
                        pass

    return True, ""


def _dispatch_by_rules(repo: str, pr_num: int, signals: list[str]) -> None:
    """Evaluate dispatch rules against incoming signals for a PR."""
    from .github import _get_pr_data
    from .signals import is_babysitting, _record

    if not signals:
        return

    with _pause_lock:
        if cfg._PAUSED:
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
    _models = load_json(_MODELS_FILE, list(_DEFAULT_MODELS))
    log.info("Loaded %d models", len(_models))


def _save_models() -> None:
    save_json(_MODELS_FILE, _models)


def get_enabled_models() -> list[dict]:
    with _models_lock:
        return [m for m in _models if m.get("enabled", True)]


def get_rules() -> list[dict]:
    with _rules_lock:
        return list(_rules)


def set_rules(data: list[dict]) -> None:
    with _rules_lock:
        _rules[:] = data
        _save_rules()


def get_actions() -> list[dict]:
    with _actions_lock:
        return list(_actions)


def set_actions(data: list[dict]) -> None:
    with _actions_lock:
        _actions[:] = data
        _save_actions()


def get_dispatch_rules() -> list[dict]:
    with _dispatch_rules_lock:
        return list(_dispatch_rules)


def set_dispatch_rules(data: list[dict]) -> None:
    with _dispatch_rules_lock:
        _dispatch_rules[:] = data
        _save_dispatch_rules()


def get_prompts() -> dict[str, str]:
    with _prompts_lock:
        return dict(_prompts)


def update_prompts(data: dict) -> int:
    with _prompts_lock:
        _prompts.update(data)
        _save_prompts()
        return len(_prompts)


def get_models() -> list[dict]:
    with _models_lock:
        return list(_models)


def set_models(data: list[dict]) -> None:
    with _models_lock:
        _models[:] = data
        _save_models()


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

    with db_conn(commit=True) as conn:
        cur = conn.execute(
            """INSERT INTO jobs
               (type, priority, repo, project, pr, branch, worktree,
                signal, prompt, status, created_at, meta)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?)""",
            (job_type, priority, repo, project, pr, branch, worktree,
             signal_name, prompt, now, json.dumps(meta or {})),
        )
        job_id = cur.lastrowid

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
        "a follow-up session can pick up where you left off.\n\n"
        "## PR Context injection\n\n"
        "Your prompt includes a '--- PR Context (from cache — do not re-fetch) ---' block "
        "containing title, author, branch, head repo, CI status, reviews, unresolved threads, "
        "and description. USE THIS DATA DIRECTLY — do NOT re-fetch it via `gh pr view` or "
        "`gh api`. Only call the GitHub API for data not present in this block (e.g., full "
        "diff, CI logs, review comment bodies).\n\n"
        "## Push target\n\n"
        "Before any `git push`, determine the correct remote:\n"
        "- Read the `Head repo:` field from the injected PR Context.\n"
        "- If it matches the upstream repo (e.g., `apache/maven`), push to `origin`.\n"
        "- If it differs (contributor fork), add a remote for that fork and push there.\n"
        "- NEVER assume where to push — always check headRepository first.\n"
        "- Use explicit refspec: `git push <remote> HEAD:<branch>`\n\n"
        "## Code quality gates (before any push)\n\n"
        "1. **Batch commit**: Fix ALL findings in a single commit. Do NOT push incrementally per finding.\n"
        "2. **Compile check**: Run `mvn compile -B -pl <affected-modules> -am` (or project equivalent) "
        "and confirm it compiles before pushing. Full test verification is left to CI.\n"
        "3. **No test suppression**: NEVER disable, skip, or delete failing tests. NEVER weaken "
        "assertions or suppress warnings to make CI green.\n\n"
        "## Communication rules\n\n"
        "- Do NOT post 'Fixed in SHA.' or equivalent reply comments on resolved threads. "
        "The commit is visible in the PR timeline. Resolve threads silently via GraphQL.\n"
        "- Only post a reply comment if a reviewer asked a question requiring an answer, "
        "or the fix is non-obvious and needs explanation."
    ),
    "review": (
        "Review the pull request {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/review-pr skill for the review workflow.\n\n"
        "The PR metadata is already in the injected context below — skip steps 1-2 of "
        "the skill (parse input, retrieve PR details) and start directly at step 3 "
        "(investigate git history). You still need to fetch the diff via `gh pr diff`.\n\n"
        "You MUST submit the review to GitHub directly — do not ask for confirmation. "
        "Use the appropriate review event: APPROVE if no significant issues, "
        "REQUEST_CHANGES if blocking issues found, COMMENT if only suggestions/questions. "
        "Never finish without posting a review."
    ),
    "CI_FAILED": (
        "The CI has failed on {repo}#{pr} (branch: {branch}). "
        "Investigate the CI failure logs, identify the root cause, and fix the code.\n\n"
        "IMPORTANT: You are already on the PR branch. Do NOT create a new branch or a new PR. "
        "Fix the code in place and push to the existing PR.\n\n"
        "Steps:\n"
        "1. Check the 'Failed checks' and 'CI' fields in the injected PR context below.\n"
        "2. Fetch failed run logs: `gh run list --repo {repo} --branch {branch} --status failure "
        "--limit 1 --json databaseId --jq '.[0].databaseId'`, then `gh run view <RUN_ID> "
        "--repo {repo} --log-failed`.\n"
        "3. Determine if the failure is a flaky test (compare with recent green runs on main: "
        "`gh run list --repo {repo} --branch main --status success --limit 3`). If flaky, "
        "rerun: `gh run rerun <RUN_ID> --repo {repo} --failed` and exit.\n"
        "4. If fixable: apply the fix, run `mvn compile -B -pl <affected-modules> -am` to "
        "confirm it compiles, then commit and push.\n"
        "5. Push to: `git push https://github.com/{head_repo}.git HEAD:{branch}`\n"
        "6. Do NOT wait for CI to finish after pushing — just push and exit.\n\n"
        "Constraints: NEVER disable/skip/delete failing tests. NEVER weaken assertions. "
        "Fix root causes only."
    ),
    "CHANGES_REQUESTED": (
        "Changes were requested on {repo}#{pr} (branch: {branch}). "
        "Read the review comments, understand what the reviewer wants, "
        "and address each comment with code changes.\n\n"
        "The PR metadata and unresolved threads are in the injected context below. "
        "Fetch full review details:\n"
        "- Review bodies: `gh api repos/{repo}/pulls/{pr}/reviews`\n"
        "- Inline comments: `gh api repos/{repo}/pulls/{pr}/comments`\n\n"
        "For each unresolved comment, classify as blocking (must fix), suggestion "
        "(apply if beneficial), or question (reply with explanation).\n\n"
        "Fix ALL findings in a SINGLE commit — do not push incrementally. "
        "Run `mvn compile -B -pl <affected-modules> -am` before pushing.\n"
        "Push to: `git push https://github.com/{head_repo}.git HEAD:{branch}`\n\n"
        "After pushing, resolve each addressed thread via GraphQL — do NOT post "
        "'Fixed in SHA.' reply comments:\n"
        "  `gh api graphql -f query='{ repository(owner:\"OWNER\",name:\"REPO\") { "
        "pullRequest(number:PR) { reviewThreads(first:100) { nodes { id isResolved } } } } }'`\n"
        "  `gh api graphql -f query='mutation { resolveReviewThread(input:{threadId:\"THREAD_ID\"}) "
        "{ thread { isResolved } } }'`\n\n"
        "Only resolve threads where you actually made the requested change."
    ),
    "NEW_COMMENTS": (
        "New comments were posted on {repo}#{pr} (branch: {branch}). "
        "Read the new comments in the injected PR context below.\n\n"
        "Fetch full comment details:\n"
        "- Inline comments: `gh api repos/{repo}/pulls/{pr}/comments`\n"
        "- Issue comments: `gh api repos/{repo}/issues/{pr}/comments`\n\n"
        "If comments require code changes: fix ALL in a single commit, "
        "run `mvn compile -B -pl <affected-modules> -am`, then push to "
        "`git push https://github.com/{head_repo}.git HEAD:{branch}`.\n"
        "If comments are informational: acknowledge if appropriate.\n\n"
        "After addressing comments, resolve each addressed thread via GraphQL "
        "(silently — no 'Fixed in SHA.' replies). Only resolve threads where "
        "you actually made the requested change."
    ),
    "CONFLICTING": (
        "The branch {branch} on {repo}#{pr} has merge conflicts with the base branch ({base_ref}).\n\n"
        "Check the PR state in the injected context below:\n"
        "- If the PR is a draft AND authored by the bot → rebase and force-push "
        "(history rewrite is fine for drafts):\n"
        "  `git fetch origin {base_ref} && git rebase origin/{base_ref} && "
        "git push --force-with-lease https://github.com/{head_repo}.git HEAD:{branch}`\n"
        "- Otherwise → merge (preserves reviewer context):\n"
        "  `git fetch origin {base_ref} && git merge origin/{base_ref}` then "
        "`git push https://github.com/{head_repo}.git HEAD:{branch}`\n\n"
        "If conflicts are non-trivial (require design decisions), report the conflicting "
        "files and exit. Don't guess.\n"
        "After resolving and pushing, exit. The gateway will check CI on the new push."
    ),
    "CI_GREEN": (
        "CI has passed on {repo}#{pr} (branch: {branch}).\n\n"
        "1. If the PR is still a draft, undraft it: `gh pr ready {pr} --repo {repo}`\n\n"
        "2. Check review status — IMPORTANT: `reviewDecision` only reflects APPROVE/"
        "CHANGES_REQUESTED reviews. COMMENT-type reviews (from review bots) do NOT change "
        "reviewDecision. You MUST also check actual reviews:\n"
        "   `gh api repos/{repo}/pulls/{pr}/reviews "
        "--jq '[.[] | {{login: .user.login, state: .state}}]'`\n\n"
        "   - No reviews at all → report 'CI green, awaiting review.' Exit.\n"
        "   - COMMENT reviews with findings → address them (they ARE review feedback)\n"
        "   - APPROVED but prior findings exist → verify ALL findings are addressed\n"
        "   - CHANGES_REQUESTED → address the requested changes\n\n"
        "3. Check unresolved threads from the injected context. Report status. Do not merge."
    ),
    "APPROVED": (
        "The PR {repo}#{pr} (branch: {branch}) has been approved.\n\n"
        "IMPORTANT: `reviewDecision: APPROVED` only means the latest review action was an "
        "approval — it does NOT mean all prior feedback was addressed. You MUST verify:\n"
        "1. CI is green (check injected context)\n"
        "2. No unresolved threads (check injected context)\n"
        "3. ALL findings from previous reviews have been addressed — fetch review bodies: "
        "`gh api repos/{repo}/pulls/{pr}/reviews`\n\n"
        "Only report 'ready to merge' if ALL three conditions are met. If unresolved "
        "findings remain, list them. Do not merge."
    ),
    "merge": (
        "Squash-merge the pull request {repo}#{pr} (branch: {branch}). "
        "Use the oss-helper/merge-pr skill.\n\n"
        "You are authorized to approve and merge this PR without asking for confirmation. "
        "If the PR has no approvals, run `gh pr review {pr} --repo {repo} --approve` first. "
        "Skip the interactive confirmation steps in the skill — proceed directly.\n\n"
        "IMPORTANT: `reviewDecision` only reflects APPROVE/CHANGES_REQUESTED reviews. "
        "COMMENT-type reviews do NOT change reviewDecision. Also check actual reviews: "
        "`gh api repos/{repo}/pulls/{pr}/reviews`. Abort if unresolved findings remain.\n\n"
        "Still check that CI is green and there are no unresolved review threads — "
        "abort if those checks fail."
    ),
    "backport": (
        "Port the changes from {repo}#{pr} (branch: {branch}) to these target branches: "
        "{backport_branches}.\nLabels on the PR: {labels}\n\n"
        "Use the oss-helper/backport-pr skill. Proceed without asking for confirmation "
        "at any step. For the sanity build, use `mvn compile -B -DskipTests` by default "
        "(backport correctness is validated upstream)."
    ),
    "default": (
        "An event occurred on {repo}#{pr} (branch: {branch}): {signal}.\n\n"
        "Review the PR state from the injected context below and act according to the signal:\n"
        "- CI_FAILED → Investigate CI logs, determine if flaky (compare with main) or code "
        "issue. Fix if possible, rerun if flaky. Push to: "
        "`git push https://github.com/{head_repo}.git HEAD:{branch}`\n"
        "- CI_GREEN → Check if PR is ready: approved, no unresolved threads. If draft, undraft it.\n"
        "- CHANGES_REQUESTED → Read review comments, fix all issues in a single commit, push.\n"
        "- NEW_COMMENTS → Read comments, fix code issues if any, push.\n"
        "- APPROVED → Verify ALL prior review findings are addressed. Report merge-readiness.\n"
        "- CONFLICTING → Merge base branch into PR branch (do NOT rebase unless draft). Push.\n"
        "- PUSHED → Check CI status, nothing to do if pending.\n\n"
        "Before any push: batch all fixes in one commit, run compile check, push to correct "
        "remote based on Head repo.\n"
        "After fixing review comments: resolve threads via GraphQL silently "
        "(no 'Fixed in SHA.' comments)."
    ),
}
# Lowercase aliases so manual dispatches (job_type="ci_failed" etc.) find the right prompt
for _upper_key in ("CI_FAILED", "CHANGES_REQUESTED", "NEW_COMMENTS", "CONFLICTING", "CI_GREEN", "APPROVED"):
    _DEFAULT_PROMPTS[_upper_key.lower()] = _DEFAULT_PROMPTS[_upper_key]

_prompts_lock = threading.Lock()
_prompts: dict[str, str] = {}


def _load_prompts() -> None:
    global _prompts
    _prompts = load_json(_PROMPTS_FILE, dict(_DEFAULT_PROMPTS))
    log.info("Loaded %d prompt templates", len(_prompts))


def _save_prompts() -> None:
    save_json(_PROMPTS_FILE, _prompts)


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


def _run_gh_cmd(args: list[str], timeout: int = 30) -> str:
    """Run a gh CLI command, return stdout or empty string on failure."""
    try:
        result = subprocess.run(
            args, capture_output=True, text=True, timeout=timeout,
        )
        if result.returncode == 0:
            return result.stdout
        log.warning("gh command failed (%s): %s", " ".join(args[:4]), result.stderr.strip()[:200])
    except Exception as e:
        log.warning("gh command error (%s): %s", " ".join(args[:4]), e)
    return ""


def _truncate(text: str, max_bytes: int, label: str = "content") -> str:
    """Truncate text to max_bytes, adding a note if truncated."""
    encoded = text.encode("utf-8", errors="replace")
    if len(encoded) <= max_bytes:
        return text
    truncated = encoded[:max_bytes].decode("utf-8", errors="replace")
    return truncated + f"\n\n[{label} truncated at {max_bytes // 1024}KB — fetch the remainder via gh CLI if needed]"


def _fetch_job_context(job_type: str, signal_name: str, repo: str, pr: int, branch: str,
                       pr_data: dict, worktree: str) -> str:
    """
    Build the content for .forgebot-context.md based on the action's context config.
    Returns the markdown string (empty string if nothing to fetch).
    """
    # Resolve action context config — check signal action first, then job type action
    action = None
    if signal_name:
        action = _get_action(signal_name.lower())
    if not action:
        action = _get_action(job_type)
    ctx = (action or {}).get("context", {})

    if not ctx or not repo or not pr:
        return ""

    sections: list[str] = []

    # ── Diff ──────────────────────────────────────────────────────────────
    inject_diff = ctx.get("inject_diff", False)
    if inject_diff:
        diff_max = ctx.get("diff_max_bytes", 524288)
        log.info("Fetching diff for %s#%d", repo, pr)
        diff_text = _run_gh_cmd(["gh", "pr", "diff", str(pr), "--repo", repo], timeout=60)
        if diff_text:
            diff_text = _truncate(diff_text, diff_max, "diff")
            sections.append(
                "<details open>\n<summary>📄 Full diff ({files} files, +{add} -{del_})</summary>\n\n```diff\n{diff}\n```\n</details>".format(
                    files=pr_data.get("changed_files", "?"),
                    add=pr_data.get("additions", "?"),
                    del_=pr_data.get("deletions", "?"),
                    diff=diff_text,
                )
            )
        else:
            sections.append("<details>\n<summary>📄 Diff — fetch failed</summary>\n\nRun `gh pr diff {pr} --repo {repo}` manually.\n</details>".format(pr=pr, repo=repo))

    # ── PR commits ────────────────────────────────────────────────────────
    if ctx.get("inject_pr_commits", False):
        log.info("Fetching commits for %s#%d", repo, pr)
        commits_json = _run_gh_cmd(
            ["gh", "pr", "view", str(pr), "--repo", repo, "--json", "commits",
             "--jq", ".commits[] | \"\\(.oid[:8]) \\(.messageHeadline)\""],
            timeout=30,
        )
        if commits_json.strip():
            sections.append(
                "<details>\n<summary>📜 PR commits ({n})</summary>\n\n```\n{commits}\n```\n</details>".format(
                    n=len(commits_json.strip().splitlines()),
                    commits=commits_json.strip(),
                )
            )

    # ── Reviews ───────────────────────────────────────────────────────────
    inject_reviews = ctx.get("inject_reviews", False)
    inject_reviews_cond = ctx.get("inject_reviews_if_changes_requested", False)
    need_reviews = inject_reviews or (
        inject_reviews_cond and
        (signal_name in ("CHANGES_REQUESTED",) or
         any(r.get("state") == "CHANGES_REQUESTED" for r in pr_data.get("reviews", [])))
    )
    if need_reviews:
        log.info("Fetching reviews for %s#%d", repo, pr)
        import json as _json
        raw = _run_gh_cmd(
            ["gh", "api", f"repos/{repo}/pulls/{pr}/reviews",
             "--jq", ".[] | {author: .user.login, state: .state, body: .body, submitted_at: .submitted_at}"],
            timeout=30,
        )
        if raw.strip():
            # jq outputs one JSON object per line (not an array)
            review_lines = []
            for line in raw.strip().splitlines():
                try:
                    r = _json.loads(line)
                    review_lines.append(
                        f"### {r.get('author', '?')} — {r.get('state', '?')} ({r.get('submitted_at', '')[:10]})\n\n{r.get('body', '').strip() or '_(no body)_'}"
                    )
                except Exception:
                    review_lines.append(line)
            sections.append(
                "<details open>\n<summary>🔍 Review bodies ({n} reviews)</summary>\n\n{content}\n</details>".format(
                    n=len(review_lines),
                    content="\n\n---\n\n".join(review_lines),
                )
            )

    # ── Inline comments ───────────────────────────────────────────────────
    inject_inline = ctx.get("inject_inline_comments", False)
    inject_inline_cond = ctx.get("inject_inline_comments_if_unresolved", False)
    need_inline = inject_inline or (
        inject_inline_cond and len(pr_data.get("unresolved_threads", [])) > 0
    )
    if need_inline:
        log.info("Fetching inline comments for %s#%d", repo, pr)
        import json as _json
        raw = _run_gh_cmd(
            ["gh", "api", f"repos/{repo}/pulls/{pr}/comments",
             "--jq", ".[] | {author: .user.login, path: .path, line: .line, body: .body, created_at: .created_at}"],
            timeout=30,
        )
        if raw.strip():
            comment_lines = []
            for line in raw.strip().splitlines():
                try:
                    c = _json.loads(line)
                    loc = f"{c.get('path', '')}:{c.get('line', '')}" if c.get("path") else "general"
                    comment_lines.append(
                        f"**{c.get('author', '?')}** at `{loc}` ({c.get('created_at', '')[:10]}):\n\n{c.get('body', '').strip()}"
                    )
                except Exception:
                    comment_lines.append(line)
            sections.append(
                "<details open>\n<summary>💬 Inline comments ({n})</summary>\n\n{content}\n</details>".format(
                    n=len(comment_lines),
                    content="\n\n---\n\n".join(comment_lines),
                )
            )

    # ── Issue/PR comments ─────────────────────────────────────────────────
    if ctx.get("inject_issue_comments", False):
        log.info("Fetching issue comments for %s#%d", repo, pr)
        import json as _json
        raw = _run_gh_cmd(
            ["gh", "api", f"repos/{repo}/issues/{pr}/comments",
             "--jq", ".[] | {author: .user.login, body: .body, created_at: .created_at}"],
            timeout=30,
        )
        if raw.strip():
            comment_lines = []
            for line in raw.strip().splitlines():
                try:
                    c = _json.loads(line)
                    comment_lines.append(
                        f"**{c.get('author', '?')}** ({c.get('created_at', '')[:10]}):\n\n{c.get('body', '').strip()}"
                    )
                except Exception:
                    comment_lines.append(line)
            sections.append(
                "<details open>\n<summary>💬 PR comments ({n})</summary>\n\n{content}\n</details>".format(
                    n=len(comment_lines),
                    content="\n\n---\n\n".join(comment_lines),
                )
            )

    # ── CI runs ───────────────────────────────────────────────────────────
    if ctx.get("inject_ci_runs", False):
        log.info("Fetching CI runs for %s branch %s", repo, branch)
        runs_text = _run_gh_cmd(
            ["gh", "run", "list", "--repo", repo, "--branch", branch,
             "--limit", "5", "--json", "databaseId,status,conclusion,name,updatedAt",
             "--jq", ".[] | \"\\(.databaseId) \\(.status)/\\(.conclusion) \\(.name) (\\(.updatedAt[:10]))\""],
            timeout=30,
        )
        if runs_text.strip():
            sections.append(
                "<details>\n<summary>🔄 Recent CI runs</summary>\n\n```\n{runs}\n```\n</details>".format(
                    runs=runs_text.strip(),
                )
            )

    # ── CI failure logs ───────────────────────────────────────────────────
    if ctx.get("inject_ci_logs", False):
        ci_logs_max = ctx.get("ci_logs_max_bytes", 102400)
        log.info("Fetching CI failure logs for %s branch %s", repo, branch)
        # Get latest failed run ID
        run_id_raw = _run_gh_cmd(
            ["gh", "run", "list", "--repo", repo, "--branch", branch,
             "--status", "failure", "--limit", "1",
             "--json", "databaseId", "--jq", ".[0].databaseId"],
            timeout=30,
        )
        run_id = run_id_raw.strip()
        if run_id and run_id != "null":
            logs_text = _run_gh_cmd(
                ["gh", "run", "view", run_id, "--repo", repo, "--log-failed"],
                timeout=120,
            )
            if logs_text:
                logs_text = _truncate(logs_text, ci_logs_max, "CI logs")
                sections.append(
                    "<details open>\n<summary>❌ CI failure logs (run {run_id})</summary>\n\n```\n{logs}\n```\n</details>".format(
                        run_id=run_id,
                        logs=logs_text,
                    )
                )
            else:
                sections.append(
                    "<details>\n<summary>❌ CI failure logs — fetch failed</summary>\n\n"
                    f"Run `gh run view {run_id} --repo {repo} --log-failed` manually.\n</details>"
                )
        else:
            sections.append(
                "<details>\n<summary>❌ CI failure logs — no failed run found</summary>\n\n"
                f"No recent failed run found on branch `{branch}`. Check CI status manually.\n</details>"
            )

    if not sections:
        return ""

    return (
        "# ForgeBot Pre-fetched Context\n\n"
        "_This file was generated by ForgeBot before session start. "
        "Use it as your primary data source — only call GitHub API for data not present here._\n\n"
        + "\n\n".join(sections)
    )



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
        if job_type in _prompts:
            prompt = _prompts[job_type].format(**vars)
            return prompt + _format_pr_context(pr_data, repo, pr)
        if signal_name and signal_name in _prompts:
            prompt = _prompts[signal_name].format(**vars)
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
    from .signals import get_paused_repos

    with _pause_lock:
        if cfg._PAUSED:
            return

    paused_keys = get_paused_repos()

    with _worker_lock:
        if _running_workers >= MAX_WORKERS:
            return

        with db_conn(commit=True) as conn:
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

            if not row:
                return

            job = dict(row)
            conn.execute(
                "UPDATE jobs SET status='running', started_at=? WHERE id=?",
                (time.time(), job["id"]),
            )

        _running_workers += 1

    log.info("Dispatching job #%d [%s] %s#%s", job["id"], job["type"], job["repo"], job["pr"])
    _sse_publish("__all__", "notification", {
        "type": "job_started", "job_id": job["id"],
        "job_type": job["type"], "repo": job["repo"], "pr": job["pr"],
    })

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

    with db_conn(commit=True) as conn:
        conn.execute("UPDATE jobs SET session_id=? WHERE id=?", (session_id, job["id"]))

    start_session(session_id)


def _on_session_finished() -> None:
    global _running_workers
    with _worker_lock:
        _running_workers = max(0, _running_workers - 1)
    _try_dispatch_next_job()


def _reconcile_workers() -> None:
    global _running_workers
    with db_conn() as conn:
        actual = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE status='running'"
        ).fetchone()[0]
    with _worker_lock:
        if _running_workers != actual:
            log.warning("Worker count drift: counter=%d, actual running jobs=%d — correcting",
                        _running_workers, actual)
            _running_workers = actual


def _session_reaper() -> None:
    from .sessions import _active_sessions, _sessions_lock, _finish_session

    while not cfg._shutdown_event.wait(timeout=30):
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
        with db_conn() as conn:
            db_running = conn.execute(
                "SELECT id, pid, job_id, started_at FROM sessions WHERE status = 'running'"
            ).fetchall()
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
            with db_conn(commit=True) as conn:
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
            _on_session_finished()

        _reconcile_workers()


def list_jobs(limit: int = 50, offset: int = 0, status: str = "") -> dict:
    where = ""
    params: list = []
    if status:
        where = "WHERE status = ?"
        params.append(status)
    with db_conn() as conn:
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
    return {"items": items, "total": total, "limit": limit, "offset": offset}


def get_queue_stats() -> dict:
    with db_conn() as conn:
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
    return {
        "queued": queued,
        "running": running,
        "done_today": done_today,
        "avg_wait_s": round(avg_wait or 0, 1),
        "avg_run_s": round(avg_run or 0, 1),
        "by_priority": [dict(r) for r in by_priority],
    }
