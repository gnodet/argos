#!/usr/bin/env python3
"""
forgebot — Claude Code session orchestrator with embedded PR gateway.

Web UI + worker pool for running Claude Code sessions (reviews, babysit,
backports, manual prompts). Includes embedded signal detection, coalescing,
polling, and GitHub webhook handling (replaces standalone pr-gateway).

HTTP server (default :8747):
  GET  /                   Web UI
  GET  /api/sessions       List all sessions
  POST /api/sessions       Create a new session
  POST /api/sessions/:id/send   Send input to a running session
  POST /api/sessions/:id/kill   Kill a running session
  GET  /api/sessions/:id/stream SSE stream of session output
  GET  /api/costs           Cost analytics
  POST /api/jobs            Enqueue a job
  GET  /api/jobs            List jobs
  GET  /api/settings        Current settings
  GET  /api/watches         List active PR listeners
  GET  /api/gateway         Gateway status + watches
  GET  /api/history         Signal event history
  POST /api/watch           Register a PR listener
  POST /api/babysit         Register a PR listener (shortcut)
  POST /api/fire            Inject a signal manually
  POST /api/pause           Pause gateway (buffer signals)
  POST /api/resume          Resume gateway (flush buffered)

GitHub webhook receiver (default :8646):
  POST /github/:owner/:repo   Receive GitHub webhook events
"""

import base64
import collections as _collections
import hashlib
import hmac
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from pathlib import Path
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse, parse_qs, unquote
from urllib.request import Request, urlopen

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SCRIPTS_DIR = Path(__file__).parent
DB_FILE = SCRIPTS_DIR / "forgebot.db"
LOG_FILE = SCRIPTS_DIR / "forgebot.log"
PID_FILE = SCRIPTS_DIR / "forgebot.pid"

_ENV_FILE = SCRIPTS_DIR / ".env"


def _load_dotenv() -> dict:
    """Parse .env file and return a dict of key=value pairs."""
    result = {}
    if _ENV_FILE.is_file():
        for line in _ENV_FILE.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                continue
            k, _, v = line.partition("=")
            k = k.strip()
            v = v.strip().strip("'\"")
            if k:
                result[k] = v
    return result


_BOT_TOKEN_FILE = Path(os.environ.get("FORGEBOT_BOT_TOKEN_FILE", "~/.secrets/gh-bot-token")).expanduser()


def _bot_token() -> str:
    """Return the bot's GitHub PAT for session use."""
    if _BOT_TOKEN_FILE.exists():
        return _BOT_TOKEN_FILE.read_text().strip()
    return os.environ.get("FORGEBOT_BOT_TOKEN", "")


_AUTOMATED_SESSION_TYPES = {"review"}
_READ_ONLY_SESSION_TYPES = {"review"}
_MANAGED_WT_BASE = Path(os.environ.get(
    "FORGEBOT_WORKTREE_DIR",
    str(Path.home() / ".forgebot" / "worktrees"),
))


def _build_session_env(session_type: str = "") -> dict:
    """Build env dict for child processes: os.environ + .env (re-read each time).
    Automated session types use the bot token so actions appear as the bot user."""
    env = dict(os.environ)
    for k, v in _load_dotenv().items():
        if k not in env:
            env[k] = v
    env["CLAUDE_CODE_ENTRYPOINT"] = "forgebot"
    env["CLAUDE_CONFIG_DIR"] = str(FORGEBOT_CONFIG_DIR)
    if session_type in _AUTOMATED_SESSION_TYPES:
        bot_tok = _bot_token()
        if bot_tok:
            env["GH_TOKEN"] = bot_tok
            env["GITHUB_TOKEN"] = bot_tok
    return env


# Load .env into os.environ at startup (for ForgeBot's own config)
for _k, _v in _load_dotenv().items():
    if _k not in os.environ:
        os.environ[_k] = _v

PORT = int(os.environ.get("FORGEBOT_PORT", "8747"))
BIND = os.environ.get("FORGEBOT_BIND", "0.0.0.0")
MAX_WORKERS = int(os.environ.get("FORGEBOT_MAX_WORKERS", "2"))
DEFAULT_MODEL = os.environ.get("FORGEBOT_MODEL", "")
DEFAULT_MAX_TURNS = int(os.environ.get("FORGEBOT_MAX_TURNS", "50"))
SESSION_TIMEOUT = int(os.environ.get("FORGEBOT_SESSION_TIMEOUT", "1800"))

# Embedded gateway (signal detection + webhook receiver)
GH_PORT = int(os.environ.get("FORGEBOT_GH_PORT", "8646"))
GH_BIND = os.environ.get("FORGEBOT_GH_BIND", "0.0.0.0")
WEBHOOK_SECRET = os.environ.get("FORGEBOT_WEBHOOK_SECRET", "")
POLL_INTERVAL = int(os.environ.get("FORGEBOT_POLL_INTERVAL", "30"))
REGISTRY_FILE = SCRIPTS_DIR / "forgebot-registry.json"
JIRA_STATE_FILE = SCRIPTS_DIR / "forgebot-jira-state.json"

_JIRA_PROJECT_REPO = {
    "CAMEL": "apache/camel",
    "MNG": "apache/maven",
    "SSHD": "apache/mina-sshd",
    "MRESOLVER": "apache/maven-resolver",
}

ALL_SIGNALS = {"PUSHED", "OPENED", "MERGED", "CLOSED", "DRAFT",
               "CI_GREEN", "CI_FAILED", "CI_CANCELLED", "CONFLICTING",
               "NEW_COMMENTS", "APPROVED", "CHANGES_REQUESTED",
               "REVIEW_REQUESTED", "LABELED"}

BOT_USER = os.environ.get("FORGEBOT_BOT_USER", "gnodet-bot")
_BOT_WATERMARK = "generated by an AI agent, Hermès"

_COALESCE_WINDOW_S = int(os.environ.get("FORGEBOT_COALESCE_WINDOW", "15"))
_PAUSED: bool = False
_pause_lock = threading.Lock()
_pending_lock = threading.Lock()
_settings_lock = threading.Lock()

# Priority levels (lower number = higher priority)
PRIORITY_MANUAL = 1
PRIORITY_REVIEW = 2
PRIORITY_TRIAGE = 3
PRIORITY_FIX = 4
PRIORITY_BABYSIT = 5
PRIORITY_MERGE = 5
PRIORITY_BACKPORT = 6

PRIORITY_MAP = {
    "manual": PRIORITY_MANUAL,
    "review": PRIORITY_REVIEW,
    "triage": PRIORITY_TRIAGE,
    "fix": PRIORITY_FIX,
    "fix-issue": PRIORITY_FIX,
    "babysit": PRIORITY_BABYSIT,
    "merge": PRIORITY_MERGE,
    "backport": PRIORITY_BACKPORT,
}

# Signal → job type mapping
SIGNAL_TO_JOB_TYPE = {
    "REVIEW_REQUESTED": "review",
    "CI_FAILED": "babysit",
    "PUSHED": "babysit",
    "CHANGES_REQUESTED": "babysit",
    "LABELED": "backport",
}

# ---------------------------------------------------------------------------
# Event history — in-memory ring buffer (500 entries, never persisted)
# ---------------------------------------------------------------------------

_HISTORY_MAXLEN = 500
_history: _collections.deque = _collections.deque(maxlen=_HISTORY_MAXLEN)
_history_lock = threading.Lock()


def _record(kind: str, repo: str, pr: int, signal_name: str,
            route: str = "", result: str = "ok", detail: str = "",
            job_id: int = 0) -> None:
    entry = {
        "ts": time.time(),
        "kind": kind,
        "repo": repo,
        "pr": pr,
        "signal": signal_name,
        "route": route,
        "result": result,
        "detail": detail,
    }
    if job_id:
        entry["job_id"] = job_id
    with _history_lock:
        _history.append(entry)
    _sse_publish("__all__", "notification", {"type": "history_updated"})


def _get_history(limit: int = 100, offset: int = 0) -> dict:
    with _history_lock:
        all_items = list(reversed(_history))
    total = len(all_items)
    items = all_items[offset:offset + limit]
    return {"items": items, "total": total, "limit": limit, "offset": offset}


# ---------------------------------------------------------------------------
# Registry — listener management (embedded gateway)
# ---------------------------------------------------------------------------

_registry_lock = threading.Lock()
_listeners: dict[str, dict] = {}
_pr_state: dict[str, dict] = {}
_babysit_prs: dict[str, dict] = {}

_listener_queues: dict[str, dict] = {}


def _lq(lkey: str) -> dict:
    if lkey not in _listener_queues:
        _listener_queues[lkey] = {
            "timer": None,
            "coalesce": {},
        }
    return _listener_queues[lkey]


def _merge_signal(target: dict, signal_name: str) -> None:
    if signal_name == "PUSHED":
        target.pop("CI_GREEN", None)
        target.pop("CI_FAILED", None)
    elif signal_name in ("CI_GREEN", "CI_FAILED"):
        target.pop("CI_GREEN", None)
        target.pop("CI_FAILED", None)
    target[signal_name] = time.time()


def _listener_key(repo: str, pr: int, route: str) -> str:
    return f"{repo}#{pr}@{route}"


def _pr_key(repo: str, pr: int) -> str:
    return f"{repo}#{pr}"


def _pr_has_poll_listeners(pr_key_str: str) -> bool:
    prefix = pr_key_str + "@"
    repo = pr_key_str.split("#")[0]
    wildcard_prefix = _pr_key(repo, 0) + "@"
    return any(
        k.startswith(prefix) or k.startswith(wildcard_prefix)
        for k in _listeners
    )


def _pr_has_direct_listeners(pr_key_str: str) -> bool:
    prefix = pr_key_str + "@"
    return any(k.startswith(prefix) for k in _listeners)


def _repos_with_poll_wildcard() -> set[str]:
    repos = set()
    with _registry_lock:
        for k, v in _listeners.items():
            if v.get("pr") == 0:
                repos.add(v["repo"])
    return repos


def _pr_has_listeners(pr_key_str: str) -> bool:
    prefix = pr_key_str + "@"
    return any(k.startswith(prefix) for k in _listeners)


def load_registry() -> None:
    global _listeners, _pr_state, _babysit_prs
    if not REGISTRY_FILE.exists():
        return
    try:
        with open(REGISTRY_FILE) as f:
            data = json.load(f)
        with _registry_lock:
            _listeners = data.get("listeners", {})
            _pr_state = data.get("pr_state", {})
            _babysit_prs = data.get("babysit_prs", {})
            migrated = []
            for lkey, entry in list(_listeners.items()):
                if entry.get("pr", 0) != 0 and entry.get("route") == "forgebot":
                    prkey = _pr_key(entry["repo"], entry["pr"])
                    if prkey not in _babysit_prs:
                        _babysit_prs[prkey] = {
                            "repo": entry["repo"],
                            "pr": entry["pr"],
                            "branch": entry.get("branch", ""),
                            "added_at": entry.get("added_at", time.time()),
                        }
                    del _listeners[lkey]
                    migrated.append(lkey)
            if migrated:
                log.info("Migrated %d per-PR listener(s) to babysit: %s",
                         len(migrated), migrated)
        if migrated:
            save_registry()
        log.info("Loaded %d listener(s) for %d PR(s), %d babysit(s)",
                 len(_listeners), len(_pr_state), len(_babysit_prs))
    except Exception as e:
        log.error("Failed to load registry: %s", e)


def save_registry() -> None:
    tmp = REGISTRY_FILE.with_suffix(".tmp")
    try:
        with _registry_lock:
            data = {
                "listeners": dict(_listeners),
                "pr_state": dict(_pr_state),
                "babysit_prs": dict(_babysit_prs),
            }
        with open(tmp, "w") as f:
            json.dump(data, f, indent=2)
        tmp.replace(REGISTRY_FILE)
    except Exception as e:
        log.error("Failed to save registry: %s", e)


def add_watch(entry: dict) -> tuple[bool, str]:
    repo = entry.get("repo", "").strip()
    pr = entry.get("pr")
    route = entry.get("route", "forgebot").strip()

    if not repo or pr is None:
        return False, "repo and pr are required"
    try:
        pr = int(pr)
    except (TypeError, ValueError):
        return False, "pr must be an integer"
    if pr < 0:
        return False, "pr must be a non-negative integer (0 = wildcard)"
    if not re.match(r"^[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+$", repo):
        return False, "repo must be in owner/repo format"

    raw_signals = entry.get("signals", ["*"])
    if raw_signals == ["*"] or "*" in raw_signals:
        signals = ["*"]
    else:
        invalid = set(raw_signals) - ALL_SIGNALS
        if invalid:
            return False, f"Unknown signals: {invalid}. Valid: {ALL_SIGNALS}"
        signals = list(raw_signals)

    lkey = _listener_key(repo, pr, route)
    prkey = _pr_key(repo, pr)
    now = time.time()

    listener = {
        "repo": repo,
        "pr": pr,
        "route": route,
        "signals": signals,
        "branch": entry.get("branch", ""),
        "worktree": entry.get("worktree", ""),
        "deliver": entry.get("deliver", "origin"),
        "meta": entry.get("meta", {}),
        "added_at": now,
        "paused": bool(entry.get("paused", False)),
        "_last_signal": None,
        "_last_fired": None,
    }

    with _registry_lock:
        existed = lkey in _listeners
        _listeners[lkey] = listener
        if pr != 0 and prkey not in _pr_state:
            _pr_state[prkey] = {
                "repo": repo,
                "pr": pr,
                "_etag": None,
                "_head_sha": None,
                "_ci_status": None,
                "_updated_at": None,
                "_last_polled": None,
            }

    save_registry()
    action = "Updated" if existed else "Registered"
    sig_desc = "*" if signals == ["*"] else ",".join(signals)
    pr_desc = "wildcard" if pr == 0 else str(pr)
    log.info("%s listener: %s (pr=%s, signals=%s)", action, lkey, pr_desc, sig_desc)
    return True, f"{action} listener {lkey} (signals={sig_desc})"


def remove_watch(repo: str, pr: int, route: Optional[str] = None) -> tuple[bool, str]:
    prkey = _pr_key(repo, pr)
    with _registry_lock:
        if route:
            lkey = _listener_key(repo, pr, route)
            if lkey not in _listeners:
                return False, f"No listener found for {lkey}"
            del _listeners[lkey]
            if not _pr_has_listeners(prkey):
                _pr_state.pop(prkey, None)
            removed = [lkey]
        else:
            to_remove = [k for k in _listeners if k.startswith(prkey + "@")]
            if not to_remove:
                return False, f"No listeners found for {prkey}"
            for k in to_remove:
                del _listeners[k]
            _pr_state.pop(prkey, None)
            removed = to_remove

    save_registry()
    for k in removed:
        log.info("Removed listener: %s", k)

    with _pending_lock:
        for lkey in removed:
            q = _listener_queues.pop(lkey, None)
            if q and q.get("timer") is not None:
                q["timer"].cancel()

    return True, f"Removed {len(removed)} listener(s): {', '.join(removed)}"


def list_watches() -> list[dict]:
    with _registry_lock:
        return [
            {k: v for k, v in entry.items() if not k.startswith("_")}
            for entry in _listeners.values()
        ]


def pause_watch(repo: str, pr: int, route: str) -> tuple[bool, str]:
    lkey = _listener_key(repo, pr, route)
    with _registry_lock:
        if lkey not in _listeners:
            return False, f"No listener found for {lkey}"
        _listeners[lkey]["paused"] = True
    save_registry()
    log.info("Paused listener: %s", lkey)
    return True, f"Paused {lkey}"


def resume_watch(repo: str, pr: int, route: str) -> tuple[bool, str]:
    lkey = _listener_key(repo, pr, route)
    with _registry_lock:
        if lkey not in _listeners:
            return False, f"No listener found for {lkey}"
        _listeners[lkey]["paused"] = False
    save_registry()
    log.info("Resumed listener: %s", lkey)
    return True, f"Resumed {lkey}"


# ---------------------------------------------------------------------------
# Babysit tracking (dedicated PR set, decoupled from listeners)
# ---------------------------------------------------------------------------

def add_babysit(repo: str, pr: int, branch: str = "") -> tuple[bool, str]:
    if not repo or pr <= 0:
        return False, "repo and pr are required"
    prkey = _pr_key(repo, pr)
    with _registry_lock:
        existed = prkey in _babysit_prs
        _babysit_prs[prkey] = {
            "repo": repo,
            "pr": pr,
            "branch": branch,
            "added_at": time.time(),
        }
    save_registry()
    action = "Updated" if existed else "Started"
    log.info("%s babysit: %s", action, prkey)
    return True, f"{action} babysit for {prkey}"


def remove_babysit(repo: str, pr: int) -> tuple[bool, str]:
    prkey = _pr_key(repo, pr)
    with _registry_lock:
        if prkey not in _babysit_prs:
            return False, f"No babysit found for {prkey}"
        del _babysit_prs[prkey]
    save_registry()
    log.info("Stopped babysit: %s", prkey)
    return True, f"Stopped babysit for {prkey}"


def is_babysitting(repo: str, pr: int) -> bool:
    prkey = _pr_key(repo, pr)
    with _registry_lock:
        return prkey in _babysit_prs


def list_babysit_prs() -> list[dict]:
    with _registry_lock:
        return list(_babysit_prs.values())


# ---------------------------------------------------------------------------
# Signal dispatch (embedded gateway — coalesce then enqueue jobs)
# ---------------------------------------------------------------------------


def _dispatch_coalesced(lkey: str, listener: dict, signals: list[str]) -> None:
    """Create jobs for the coalesced signals.

    Wildcard listeners (pr=0) skip direct dispatch — their signals are handled
    by _dispatch_by_rules via _dispatch_signals.  Only per-PR listeners
    (external consumers) dispatch jobs directly here.
    """
    repo = listener["repo"]
    pr = listener["pr"]
    branch = listener.get("branch", "")
    is_wildcard = listener.get("_wildcard", False) or pr == 0

    if is_wildcard:
        _dispatch_by_rules(repo, pr, signals)
        return

    for sig in signals:
        job_type = SIGNAL_TO_JOB_TYPE.get(sig, "babysit")
        log.info("Dispatching signal %s → %s#%d (job type: %s)",
                 sig, repo, pr, job_type)
        jid = enqueue_job(
            job_type=job_type,
            repo=repo,
            pr=pr,
            branch=branch,
            signal_name=sig,
        )
        _record("dispatched", repo, pr, sig,
                route=listener.get("route", ""), result="ok", job_id=jid)


def _signals_match(listener: dict, signal_name: str) -> bool:
    sigs = listener.get("signals", ["*"])
    return "*" in sigs or signal_name in sigs


def _get_pr_state_snapshot() -> dict[str, dict]:
    with _registry_lock:
        return {k: dict(v) for k, v in _pr_state.items()}


def _get_listeners_for_pr(prkey: str) -> list[dict]:
    repo = prkey.split("#")[0]
    wildcard_prefix = _pr_key(repo, 0) + "@"
    with _registry_lock:
        return [
            dict(v) for k, v in _listeners.items()
            if k.startswith(prkey + "@") or k.startswith(wildcard_prefix)
        ]


def _update_pr_state(prkey: str, **kwargs) -> None:
    with _registry_lock:
        if prkey in _pr_state:
            _pr_state[prkey].update(kwargs)


def _update_pr_field(repo: str, pr_num: int, field: str, value) -> None:
    """Update a single field in the cached PR data."""
    with _pr_cache_lock:
        cached = _pr_cache.get(repo)
        if cached:
            for pr in cached["data"]:
                if pr["number"] == pr_num:
                    pr[field] = value
                    break


def _dispatch_signals(prkey: str, signals: list[str]) -> None:
    """Fan out detected signals to all matching listeners for this PR."""
    if not signals:
        return

    with _pause_lock:
        paused = _PAUSED
    if paused:
        repo_p, pr_str_p = prkey.split("#")
        real_pr_p = int(pr_str_p)
        for listener_p in _get_listeners_for_pr(prkey):
            matched_p = next((s for s in signals if _signals_match(listener_p, s)), None)
            if not matched_p:
                continue
            is_wildcard_p = listener_p["pr"] == 0
            effective_pr_p = real_pr_p if is_wildcard_p else listener_p["pr"]
            lkey_p = _listener_key(listener_p["repo"], listener_p["pr"], listener_p["route"])
            with _pending_lock:
                q_p = _lq(lkey_p)
                _merge_signal(q_p["coalesce"], matched_p)
            _record("skipped", listener_p["repo"], effective_pr_p, matched_p,
                    route=listener_p["route"], result="paused",
                    detail="gateway paused — signal buffered")
        log.debug("Gateway paused — buffered %s for %s", signals, prkey)
        return

    repo, pr_str = prkey.split("#")
    real_pr = int(pr_str)

    listeners = _get_listeners_for_pr(prkey)
    terminal = any(s in ("MERGED", "CLOSED") for s in signals)

    for listener in listeners:
        is_wildcard = listener["pr"] == 0
        route = listener["route"]
        lkey = _listener_key(listener["repo"], listener["pr"], route)

        matched = next((s for s in signals if _signals_match(listener, s)), None)
        if not matched:
            continue

        if listener.get("paused"):
            effective_pr = real_pr if is_wildcard else listener["pr"]
            _record("skipped", listener["repo"], effective_pr, matched,
                    route=route, result="paused",
                    detail="listener paused")
            continue

        effective_listener = listener
        if is_wildcard:
            effective_listener = dict(listener)
            effective_listener["pr"] = real_pr
            effective_listener["_wildcard"] = True

        _record("coalesced", listener["repo"], effective_listener["pr"], matched,
                route=route, result="coalescing",
                detail=f"window={_COALESCE_WINDOW_S}s")

        with _pending_lock:
            q = _lq(lkey)
            _merge_signal(q["coalesce"], matched)

            if q["timer"] is not None:
                q["timer"].cancel()

            def _coalesce_expired(k=lkey, lst=effective_listener):
                with _pending_lock:
                    q2 = _lq(k)
                    q2["timer"] = None
                    if not q2["coalesce"]:
                        return
                    signals_to_dispatch = list(q2["coalesce"].keys())
                    q2["coalesce"].clear()
                _dispatch_coalesced(k, lst, signals_to_dispatch)

            t = threading.Timer(_COALESCE_WINDOW_S, _coalesce_expired)
            t.daemon = True
            q["timer"] = t
            t.start()

    if terminal:
        remove_watch(repo, real_pr)
        remove_babysit(repo, real_pr)
        threading.Thread(
            target=_cleanup_pr_worktrees, args=(repo, real_pr),
            daemon=True, name=f"wt-cleanup-{repo.split('/')[-1]}-{real_pr}",
        ).start()


def _resume_dispatch() -> None:
    """Called after unpausing: flush all buffered coalesced signals."""
    with _registry_lock:
        all_listeners = list(_listeners.values())
    flushed = 0
    for listener in all_listeners:
        lkey = _listener_key(listener["repo"], listener["pr"], listener["route"])
        with _pending_lock:
            q = _lq(lkey)
            if not q["coalesce"]:
                continue
            sigs = list(q["coalesce"].keys())
            q["coalesce"].clear()
        _dispatch_coalesced(lkey, listener, sigs)
        flushed += 1
    if flushed:
        log.info("Resumed: flushed signals for %d listener(s)", flushed)
    else:
        log.info("Resumed: no pending signals to flush")


# ---------------------------------------------------------------------------
# GitHub API helpers for polling (gateway)
# ---------------------------------------------------------------------------

def _gw_gh_get(path: str, etag: Optional[str] = None) -> tuple[int, dict | list | None, str | None]:
    url = f"https://api.github.com/{path.lstrip('/')}"
    headers = {
        "Authorization": f"token {_gh_token()}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if etag:
        headers["If-None-Match"] = etag
    try:
        req = Request(url, headers=headers)
        with urlopen(req, timeout=20) as resp:
            new_etag = resp.headers.get("ETag")
            body = json.loads(resp.read().decode())
            return resp.status, body, new_etag
    except HTTPError as e:
        if e.code == 304:
            return 304, None, None
        log.warning("GitHub API %s → %d", path, e.code)
        return e.code, None, None
    except (URLError, Exception) as e:
        log.warning("GitHub API %s → %s", path, e)
        return 0, None, None


def _gw_get_pr_snapshot(repo: str, pr: int) -> Optional[dict]:
    status, body, _ = _gw_gh_get(f"repos/{repo}/pulls/{pr}")
    if status == 200 and body:
        return {
            "state": body.get("state"),
            "merged": body.get("merged", False),
            "draft": body.get("draft", False),
            "head_sha": body.get("head", {}).get("sha"),
            "updated_at": body.get("updated_at"),
            "labels": sorted(l.get("name", "") for l in body.get("labels", [])),
            "requested_reviewers": sorted(
                r.get("login", "") for r in body.get("requested_reviewers", [])
            ),
            "mergeable": body.get("mergeable"),
        }
    return None


def _gw_get_ci_status(repo: str, sha: str) -> str:
    status, body, _ = _gw_gh_get(f"repos/{repo}/commits/{sha}/check-runs")
    if status == 200 and body:
        runs = body.get("check_runs", [])
        if not runs:
            return "no_checks"
        conclusions = [r.get("conclusion") or "pending" for r in runs]
        if any(c == "failure" for c in conclusions):
            return "failure"
        if all(c == "success" for c in conclusions):
            return "success"
        return "pending"
    status, body, _ = _gw_gh_get(f"repos/{repo}/commits/{sha}/status")
    if status == 200 and body:
        return body.get("state", "unknown")
    return "unknown"


def _check_pulls_changed(repo: str, etag: str | None) -> tuple[bool, list[int], list[dict], str | None]:
    try:
        status, data, new_etag = _gw_gh_get(
            f"repos/{repo}/pulls?state=open&per_page=100", etag=etag
        )
        if status == 304:
            return False, [], [], None
        if status in (200, 201) and isinstance(data, list):
            pr_objects = [pr for pr in data if isinstance(pr, dict) and "number" in pr]
            pr_numbers = [pr["number"] for pr in pr_objects]
            return True, pr_numbers, pr_objects, new_etag
    except Exception as e:
        log.warning("Failed to check pulls for %s: %s", repo, e)
    return True, [], [], None


def _poll_pr(prkey: str, state: dict) -> list[str]:
    repo = state["repo"]
    pr = state["pr"]

    status, _, new_etag = _gw_gh_get(
        f"repos/{repo}/issues/{pr}/timeline?per_page=5",
        etag=state.get("_etag"),
    )
    if new_etag:
        _update_pr_state(prkey, _etag=new_etag, _last_polled=time.time())

    if status == 304:
        return []

    if status not in (200, 201):
        log.warning("Unexpected status %d polling %s", status, prkey)
        return []

    snapshot = _gw_get_pr_snapshot(repo, pr)
    if not snapshot:
        log.warning("Could not fetch PR snapshot for %s", prkey)
        return []

    prev_sha = state.get("_head_sha")
    prev_ci = state.get("_ci_status")
    prev_updated = state.get("_updated_at")
    cur_sha = snapshot["head_sha"]
    cur_updated = snapshot["updated_at"]

    if prev_sha is None:
        cur_ci = _gw_get_ci_status(repo, cur_sha)
        _update_pr_state(prkey,
            _head_sha=cur_sha, _ci_status=cur_ci, _updated_at=cur_updated,
            _labels=snapshot.get("labels", []), _draft=snapshot.get("draft", False),
            _requested_reviewers=snapshot.get("requested_reviewers", []))
        log.info("Initialised state for %s (sha=%.8s, ci=%s)", prkey, cur_sha, cur_ci)
        return []

    signals = []

    if snapshot["merged"]:
        signals.append("MERGED")
    elif snapshot["state"] == "closed":
        signals.append("CLOSED")
    else:
        if cur_sha != prev_sha:
            signals.append("PUSHED")

        cur_ci = _gw_get_ci_status(repo, cur_sha)
        if cur_ci == "failure" and prev_ci != "failure":
            signals.append("CI_FAILED")
        elif cur_ci == "success" and (prev_ci != "success" or cur_sha != prev_sha):
            signals.append("CI_GREEN")

        if prev_updated and cur_updated != prev_updated and cur_sha == prev_sha:
            signals.append("NEW_COMMENTS")

        cur_labels = snapshot.get("labels", [])
        prev_labels = state.get("_labels")
        if prev_labels is not None and cur_labels != prev_labels:
            signals.append("LABELED")

        cur_draft = snapshot.get("draft", False)
        prev_draft = state.get("_draft")
        if prev_draft is not None and cur_draft != prev_draft:
            signals.append("DRAFT")

        cur_reviewers = snapshot.get("requested_reviewers", [])
        prev_reviewers = state.get("_requested_reviewers")
        if prev_reviewers is not None and cur_reviewers != prev_reviewers:
            new_reviewers = set(cur_reviewers) - set(prev_reviewers or [])
            if BOT_USER in new_reviewers:
                signals.append("REVIEW_REQUESTED")

        cur_mergeable = snapshot.get("mergeable")
        prev_mergeable = state.get("_mergeable")
        if cur_mergeable is False and prev_mergeable is not False:
            signals.append("CONFLICTING")

        _update_pr_state(prkey,
            _head_sha=cur_sha, _ci_status=cur_ci, _updated_at=cur_updated,
            _labels=cur_labels, _draft=cur_draft,
            _requested_reviewers=cur_reviewers, _mergeable=cur_mergeable)

    return signals


def poller_loop() -> None:
    log.info("Poller started (interval=%ds)", POLL_INTERVAL)
    _repo_disc: dict[str, dict] = {}
    DISCOVERY_INTERVAL = 120

    while not _shutting_down:
        with _pause_lock:
            paused = _PAUSED
        if paused:
            log.debug("Poller paused — sleeping 5s")
            time.sleep(5)
            continue

        poll_wildcard_repos = _repos_with_poll_wildcard()
        now = time.time()
        unchanged_repos: set[str] = set()
        for repo in poll_wildcard_repos:
            disc = _repo_disc.setdefault(repo, {"ts": 0, "etag": None})
            if now - disc["ts"] < DISCOVERY_INTERVAL:
                if disc.get("last_304"):
                    unchanged_repos.add(repo)
                continue

            changed, pr_numbers, pr_objects, new_etag = _check_pulls_changed(repo, disc["etag"])
            disc["ts"] = time.time()
            if new_etag:
                disc["etag"] = new_etag

            if not changed:
                log.debug("Pulls for %s unchanged (304)", repo)
                disc["last_304"] = True
                unchanged_repos.add(repo)
                continue

            disc["last_304"] = False
            log.info("Discovered %d open PRs for %s: %s", len(pr_numbers), repo,
                     pr_numbers[:10])
            with _registry_lock:
                open_set = set(pr_numbers)
                for pr_obj in pr_objects:
                    pr_num = pr_obj["number"]
                    prkey = _pr_key(repo, pr_num)
                    if prkey not in _pr_state:
                        _pr_state[prkey] = {
                            "repo": repo,
                            "pr": pr_num,
                            "_etag": None,
                            "_head_sha": None,
                            "_ci_status": None,
                            "_updated_at": None,
                            "_last_polled": None,
                        }
                        log.info("Auto-registered PR state for %s#%d (wildcard poll)",
                                 repo, pr_num)

                stale = [
                    pk for pk in list(_pr_state)
                    if _pr_state[pk]["repo"] == repo
                    and _pr_state[pk]["pr"] not in open_set
                    and not _pr_has_direct_listeners(pk)
                ]
                for pk in stale:
                    del _pr_state[pk]
                    log.info("Purged stale PR state for %s (no longer open)", pk)

            for pr_obj in pr_objects:
                pr_num = pr_obj["number"]
                prkey = _pr_key(repo, pr_num)

                with _registry_lock:
                    if not _pr_has_poll_listeners(prkey):
                        continue
                    state = dict(_pr_state.get(prkey, {}))

                if not state:
                    continue

                cur_sha = (pr_obj.get("head") or {}).get("sha")
                cur_updated = pr_obj.get("updated_at")
                prev_sha = state.get("_head_sha")
                prev_ci = state.get("_ci_status")
                prev_updated = state.get("_updated_at")

                if prev_sha is None:
                    cur_ci = _gw_get_ci_status(repo, cur_sha) if cur_sha else "unknown"
                    _update_pr_state(prkey,
                        _head_sha=cur_sha, _ci_status=cur_ci,
                        _updated_at=cur_updated, _last_polled=time.time())
                    log.info("Initialised state for %s (sha=%.8s, ci=%s)",
                             prkey, cur_sha or "?", cur_ci)
                    _record("poll_signal", repo, pr_num, "OPENED", detail="pulls_body")
                    _dispatch_signals(prkey, ["OPENED"])
                    continue

                poll_signals = []

                if cur_sha and cur_sha != prev_sha:
                    poll_signals.append("PUSHED")
                    cur_ci = _gw_get_ci_status(repo, cur_sha)
                    if cur_ci == "failure" and prev_ci != "failure":
                        poll_signals.append("CI_FAILED")
                    elif cur_ci == "success" and prev_ci != "success":
                        poll_signals.append("CI_GREEN")
                    _update_pr_state(prkey,
                        _head_sha=cur_sha, _ci_status=cur_ci,
                        _updated_at=cur_updated, _last_polled=time.time())
                else:
                    if cur_sha and prev_ci not in ("success", "failure"):
                        cur_ci = _gw_get_ci_status(repo, cur_sha)
                        if cur_ci == "success" and prev_ci != "success":
                            poll_signals.append("CI_GREEN")
                            _update_pr_state(prkey,
                                _ci_status=cur_ci, _last_polled=time.time())
                        elif cur_ci == "failure" and prev_ci != "failure":
                            poll_signals.append("CI_FAILED")
                            _update_pr_state(prkey,
                                _ci_status=cur_ci, _last_polled=time.time())
                    if prev_updated and cur_updated and cur_updated != prev_updated:
                        poll_signals.append("NEW_COMMENTS")
                        _update_pr_state(prkey,
                            _updated_at=cur_updated, _last_polled=time.time())

                if poll_signals:
                    for sig in poll_signals:
                        _record("poll_signal", repo, pr_num, sig, detail="pulls_body")
                    _dispatch_signals(prkey, poll_signals)

        pr_states = _get_pr_state_snapshot()

        if not pr_states:
            time.sleep(POLL_INTERVAL)
            continue

        for prkey, state in pr_states.items():
            with _registry_lock:
                if not _pr_has_poll_listeners(prkey):
                    continue

            pr_repo = state.get("repo", prkey.split("#")[0])
            if pr_repo in poll_wildcard_repos and not _pr_has_direct_listeners(prkey):
                continue

            if pr_repo in unchanged_repos:
                continue

            try:
                poll_sigs = _poll_pr(prkey, state)
                if poll_sigs:
                    r, ps = prkey.split("#")
                    for sig in poll_sigs:
                        _record("poll_signal", r, int(ps), sig, detail="poller")
                _dispatch_signals(prkey, poll_sigs)
            except Exception as e:
                log.error("Error polling %s: %s", prkey, e, exc_info=True)

            time.sleep(2)

        time.sleep(POLL_INTERVAL)


# ---------------------------------------------------------------------------
# GitHub webhook handler (embedded gateway)
# ---------------------------------------------------------------------------

def _gh_event_to_signals(event: str, payload: dict) -> list[str]:
    signals = []
    action = payload.get("action", "")

    if event == "pull_request":
        if action == "synchronize":
            signals.append("PUSHED")
        elif action in ("opened", "reopened", "ready_for_review"):
            signals.append("OPENED")
        elif action == "closed":
            if payload.get("pull_request", {}).get("merged"):
                signals.append("MERGED")
            else:
                signals.append("CLOSED")
        elif action == "review_requested":
            requested = payload.get("requested_reviewer") or {}
            if requested.get("login") == BOT_USER:
                signals.append("REVIEW_REQUESTED")
        elif action in ("labeled", "unlabeled"):
            signals.append("LABELED")
        elif action in ("converted_to_draft",):
            signals.append("DRAFT")

    elif event == "check_run":
        if action == "completed":
            conclusion = payload.get("check_run", {}).get("conclusion")
            if conclusion == "success":
                signals.append("CI_GREEN")
            elif conclusion in ("failure", "action_required", "timed_out"):
                signals.append("CI_FAILED")
            elif conclusion in ("cancelled", "skipped", "neutral"):
                signals.append("CI_CANCELLED")

    elif event == "check_suite":
        if action == "completed":
            conclusion = payload.get("check_suite", {}).get("conclusion")
            if conclusion == "success":
                signals.append("CI_GREEN")
            elif conclusion in ("failure", "action_required", "timed_out"):
                signals.append("CI_FAILED")
            elif conclusion in ("cancelled", "skipped", "neutral"):
                signals.append("CI_CANCELLED")

    elif event == "pull_request_review":
        state = payload.get("review", {}).get("state", "")
        if action == "submitted":
            if state == "approved":
                signals.append("APPROVED")
            elif state == "changes_requested":
                signals.append("CHANGES_REQUESTED")
            else:
                body = payload.get("review", {}).get("body", "") or ""
                if _BOT_WATERMARK not in body:
                    signals.append("NEW_COMMENTS")
        elif action == "dismissed":
            signals.append("NEW_COMMENTS")

    elif event in ("issue_comment", "pull_request_review_comment"):
        is_pr = (
            "pull_request" in payload.get("issue", {}).get("html_url", "")
            or "pull_request" in payload
        )
        if is_pr and action in ("created", "edited"):
            comment_body = (
                payload.get("comment", {}).get("body", "")
                or payload.get("review", {}).get("body", "")
                or ""
            )
            if _BOT_WATERMARK not in comment_body:
                signals.append("NEW_COMMENTS")

    elif event == "workflow_run":
        if action == "completed":
            conclusion = payload.get("workflow_run", {}).get("conclusion")
            if conclusion == "success":
                signals.append("CI_GREEN")
            elif conclusion in ("failure", "timed_out", "action_required"):
                signals.append("CI_FAILED")
            elif conclusion in ("cancelled", "skipped", "neutral"):
                signals.append("CI_CANCELLED")

    elif event == "status":
        state = payload.get("state", "")
        if state == "success":
            signals.append("CI_GREEN")
        elif state in ("failure", "error"):
            signals.append("CI_FAILED")

    return signals


def _verify_gh_signature(secret: str, body: bytes, sig_header: str) -> bool:
    if not sig_header or not sig_header.startswith("sha256="):
        return False
    expected = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig_header)


def _extract_pr_number(event: str, payload: dict) -> Optional[int]:
    if event == "pull_request":
        return payload.get("pull_request", {}).get("number")
    elif event == "pull_request_review":
        return payload.get("pull_request", {}).get("number")
    elif event == "pull_request_review_comment":
        return payload.get("pull_request", {}).get("number")
    elif event in ("check_run", "check_suite"):
        prs = payload.get(event, {}).get("pull_requests", [])
        if prs:
            repo_from_payload = (payload.get("repository") or {}).get("full_name", "")
            known = _known_pr_numbers(repo_from_payload)
            tracked = [p.get("number") for p in prs if p.get("number") in known]
            if tracked:
                return tracked[0]
        head_sha = payload.get(event, {}).get("head_sha")
        if head_sha:
            return _find_pr_by_sha(head_sha)
        return None
    elif event == "workflow_run":
        wf_prs = payload.get("workflow_run", {}).get("pull_requests", [])
        if wf_prs:
            repo_from_payload = (payload.get("repository") or {}).get("full_name", "")
            known = _known_pr_numbers(repo_from_payload)
            tracked = [p.get("number") for p in wf_prs if p.get("number") in known]
            if tracked:
                return tracked[0]
        head_sha = payload.get("workflow_run", {}).get("head_sha")
        if head_sha:
            return _find_pr_by_sha(head_sha)
        return None
    elif event == "status":
        head_sha = payload.get("sha")
        if head_sha:
            return _find_pr_by_sha(head_sha)
        return None
    elif event == "issue_comment":
        issue = payload.get("issue", {})
        if "pull_request" in issue:
            return issue.get("number")
    return None


def _known_pr_numbers(repo: str) -> set:
    prefix = f"{repo}#"
    with _registry_lock:
        return {
            state["pr"]
            for key, state in _pr_state.items()
            if key.startswith(prefix)
        }


def _find_pr_by_sha(sha: str) -> Optional[int]:
    with _registry_lock:
        matches = [
            state["pr"] for state in _pr_state.values()
            if state.get("_head_sha") == sha
        ]
    if len(matches) == 1:
        return matches[0]
    return None


def _update_pr_state_from_gh(prkey: str, event: str, payload: dict) -> None:
    if event == "pull_request":
        pr = payload.get("pull_request", {})
        _update_pr_state(prkey,
            _head_sha=pr.get("head", {}).get("sha"),
            _updated_at=pr.get("updated_at"),
        )


_repo_secrets: dict[str, str] = {}
_repo_secrets_lock = threading.Lock()


def set_repo_secret(repo: str, secret: str) -> None:
    with _repo_secrets_lock:
        _repo_secrets[repo] = secret


def _repo_webhook_secret(repo: str) -> str:
    with _repo_secrets_lock:
        return _repo_secrets.get(repo, WEBHOOK_SECRET)


def _load_secrets_from_env() -> None:
    prefix = "WEBHOOK_SECRET_"
    for key, val in os.environ.items():
        if key.startswith(prefix) and val:
            repo_raw = key[len(prefix):]
            if "__" not in repo_raw:
                continue
            owner_part, repo_part = repo_raw.split("__", 1)
            for repo in (
                f"{owner_part}/{repo_part}",
                f"{owner_part}/{repo_part.replace('_', '-')}",
            ):
                _repo_secrets[repo] = val
            log.info("Loaded webhook secret for %s (from env)", f"{owner_part}/{repo_part}")


class GitHubWebhookHandler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        log.debug("GH-webhook: " + fmt, *args)

    def do_POST(self):
        path = urlparse(self.path).path.rstrip("/")
        parts = path.lstrip("/").split("/")
        if len(parts) != 3 or parts[0] != "github":
            self._respond(404, {"error": "not found"})
            return

        repo = f"{parts[1]}/{parts[2]}"

        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length else b""

        sig = self.headers.get("X-Hub-Signature-256", "")
        secret = _repo_webhook_secret(repo)
        if not _verify_gh_signature(secret, body, sig):
            log.warning("Invalid GitHub signature for %s", repo)
            self._respond(403, {"error": "invalid signature"})
            return

        event = self.headers.get("X-GitHub-Event", "")
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            self._respond(400, {"error": "invalid JSON"})
            return

        pr_num = _extract_pr_number(event, payload)
        if pr_num is None:
            self._respond(200, {"ok": True, "message": "ignored"})
            return

        prkey = _pr_key(repo, pr_num)
        webhook_signals = _gh_event_to_signals(event, payload)

        if not webhook_signals:
            self._respond(200, {"ok": True, "message": "no actionable signal"})
            return

        log.info("GitHub webhook: %s#%d event=%s → %s", repo, pr_num, event, webhook_signals)

        for sig_name in webhook_signals:
            _record("webhook_received", repo, pr_num, sig_name, detail=f"event={event}")

        _update_pr_state_from_gh(prkey, event, payload)
        threading.Thread(target=_refresh_single_pr, args=(repo, pr_num), daemon=True).start()
        _dispatch_signals(prkey, webhook_signals)

        self._respond(200, {"ok": True, "signals": webhook_signals})

    def do_GET(self):
        path = urlparse(self.path).path.rstrip("/")
        if path == "/health":
            self._respond(200, {"status": "ok", "port": "github-webhook"})
        else:
            self._respond(404, {"error": "not found"})

    def _respond(self, code: int, data: dict) -> None:
        body = json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def gh_webhook_server() -> None:
    server = HTTPServer((GH_BIND, GH_PORT), GitHubWebhookHandler)
    log.info("GitHub webhook receiver on http://%s:%d (public)", GH_BIND, GH_PORT)
    server.serve_forever()


def _parse_watch_path(path: str) -> Optional[tuple[str, int, Optional[str]]]:
    path = unquote(path)
    parts = path.lstrip("/").split("/")
    if not parts or parts[0] != "watch":
        return None
    rest = parts[1:]
    if len(rest) == 3:
        repo = f"{rest[0]}/{rest[1]}"
        pr_s = rest[2]
        route = None
    elif len(rest) == 4:
        repo = f"{rest[0]}/{rest[1]}"
        pr_s = rest[2]
        route = rest[3]
    else:
        return None
    try:
        pr = int(pr_s)
    except ValueError:
        return None
    return repo, pr, route


# ---------------------------------------------------------------------------
# Projects configuration
# ---------------------------------------------------------------------------

_PROJECTS_FILE = SCRIPTS_DIR / "forgebot-projects.json"

_DEFAULT_PROJECTS = [
    {"name": "maven",  "repos": ["apache/maven", "apache/maven-mvnd", "apache/maven-resolver", "apache/maven-shade-plugin", "apache/maven-compiler-plugin", "apache/maven-surefire"]},
    {"name": "camel",  "repos": ["apache/camel", "apache/camel-spring-boot", "apache/camel-quarkus"]},
    {"name": "jline",  "repos": ["jline/jline3"]},
    {"name": "sshd",   "repos": ["apache/mina-sshd"]},
]

_projects_lock = threading.Lock()
_projects: list[dict] = []


def _load_projects() -> None:
    global _projects
    if _PROJECTS_FILE.exists():
        try:
            with open(_PROJECTS_FILE) as f:
                _projects = json.load(f)
            log.info("Loaded %d projects", len(_projects))
        except Exception as e:
            log.warning("Failed to load projects: %s — using defaults", e)
            _projects = list(_DEFAULT_PROJECTS)
    else:
        _projects = list(_DEFAULT_PROJECTS)


def _save_projects() -> None:
    try:
        tmp = _PROJECTS_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_projects, f, indent=2)
        tmp.replace(_PROJECTS_FILE)
    except Exception as e:
        log.error("Failed to save projects: %s", e)


# ---------------------------------------------------------------------------
# GitHub API (stdlib — no requests dependency)
# ---------------------------------------------------------------------------

GH_TOKEN_FILE = Path(os.environ.get("GH_TOKEN_FILE", "~/.secrets/gh-token")).expanduser()


def _gh_token() -> str:
    if GH_TOKEN_FILE.exists():
        return GH_TOKEN_FILE.read_text().strip()
    t = os.environ.get("GH_TOKEN", "")
    if t:
        return t
    try:
        result = subprocess.run(
            ["gh", "auth", "token"], capture_output=True, text=True, timeout=5,
        )
        if result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip()
    except Exception:
        pass
    return ""


def _gh_graphql(query: str, variables: dict = None) -> dict:
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    req = Request(
        "https://api.github.com/graphql",
        data=body,
        headers={
            "Authorization": f"Bearer {_gh_token()}",
            "Content-Type": "application/json",
        },
    )
    with urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode())
    if "errors" in data:
        log.warning("GraphQL errors: %s", data["errors"])
    return data.get("data", {})


def _gh_rest(path: str) -> Optional[dict]:
    url = f"https://api.github.com/{path.lstrip('/')}"
    req = Request(url, headers={
        "Authorization": f"token {_gh_token()}",
        "Accept": "application/vnd.github+json",
    })
    try:
        with urlopen(req, timeout=15) as resp:
            return json.loads(resp.read().decode())
    except Exception as e:
        log.warning("GitHub REST %s: %s", path, e)
        return None


# ---------------------------------------------------------------------------
# PR data fetching + cache
# ---------------------------------------------------------------------------

_PR_QUERY = """
query($owner: String!, $name: String!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: OPEN, first: 50, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        id number title url body createdAt updatedAt isDraft mergeable
        author { login avatarUrl }
        labels(first: 20) { nodes { name color } }
        headRefName headRefOid baseRefName
        headRepository { owner { login } name nameWithOwner }
        additions deletions changedFiles
        commits(last: 1) {
          nodes { commit { statusCheckRollup { state contexts(first: 30) {
            nodes {
              ... on CheckRun { name conclusion status detailsUrl }
              ... on StatusContext { context state targetUrl }
            }
          } } } }
        }
        reviews(last: 10) {
          nodes { author { login } state submittedAt body commit { oid } }
        }
        reviewThreads(first: 100) {
          nodes { isResolved isOutdated
            comments(first: 50) { nodes { body author { login } createdAt path line diffHunk } }
          }
        }
        comments(last: 5) {
          nodes { author { login } body createdAt }
        }
      }
    }
  }
}
"""

_SINGLE_PR_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      id number title url body createdAt updatedAt isDraft mergeable state
      author { login avatarUrl }
      labels(first: 20) { nodes { name color } }
      headRefName headRefOid baseRefName
      headRepository { owner { login } name nameWithOwner }
      additions deletions changedFiles
      commits(last: 1) {
        nodes { commit { statusCheckRollup { state contexts(first: 30) {
          nodes {
            ... on CheckRun { name conclusion status detailsUrl }
            ... on StatusContext { context state targetUrl }
          }
        } } } }
      }
      reviews(last: 10) {
        nodes { author { login } state submittedAt body }
      }
      reviewThreads(first: 100) {
        nodes { isResolved isOutdated
          comments(first: 50) { nodes { body author { login } createdAt path line diffHunk } }
        }
      }
      comments(last: 5) {
        nodes { author { login } body createdAt }
      }
    }
  }
}
"""

_pr_cache: dict[str, dict] = {}  # repo → {"data": [...], "ts": float, "etag": str|None}
_pr_cache_lock = threading.Lock()
_PR_CACHE_FILE = SCRIPTS_DIR / "forgebot-pr-cache.json"


def _save_pr_cache() -> None:
    try:
        with _pr_cache_lock:
            snapshot = {repo: {"data": c["data"], "etag": c.get("etag"), "ts": c["ts"]}
                        for repo, c in _pr_cache.items()}
        tmp = _PR_CACHE_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(snapshot, f, separators=(",", ":"))
        tmp.replace(_PR_CACHE_FILE)
    except Exception as e:
        log.warning("Failed to save PR cache: %s", e)


def _load_pr_cache() -> None:
    global _pr_cache
    if not _PR_CACHE_FILE.exists():
        return
    try:
        with open(_PR_CACHE_FILE) as f:
            data = json.load(f)
        with _pr_cache_lock:
            _pr_cache = data
        total = sum(len(c.get("data", [])) for c in data.values())
        log.info("Loaded PR cache: %d repos, %d PRs", len(data), total)
    except Exception as e:
        log.warning("Failed to load PR cache: %s", e)


def fetch_prs(repo: str, force: bool = False) -> list[dict]:
    """Return cached PR data. Never fetches from GitHub — the pr_cache_poller does that."""
    if force:
        threading.Thread(target=_fetch_prs_full, args=(repo,), daemon=True).start()
    with _pr_cache_lock:
        cached = _pr_cache.get(repo)
    return cached["data"] if cached else []


def _fetch_prs_bg(repo: str) -> None:
    """Background PR fetch — ETag check first, full GraphQL only if changed."""
    with _pr_cache_lock:
        cached = _pr_cache.get(repo)
    old_etag = cached.get("etag") if cached else None

    # ETag-conditional check on /repos/{repo}/pulls (free on 304)
    status, _, new_etag = _gw_gh_get(
        f"repos/{repo}/pulls?state=open&per_page=1", etag=old_etag
    )
    if status == 304:
        # Nothing changed — just update timestamp
        with _pr_cache_lock:
            if repo in _pr_cache:
                _pr_cache[repo]["ts"] = time.time()
        return

    # Something changed (or first fetch) — do full GraphQL fetch
    _fetch_prs_full(repo, new_etag)


def _transform_pr_node(pr: dict) -> dict:
    """Transform a raw GraphQL PR node into the format used by the cache."""
    commits = pr.get("commits", {}).get("nodes", [])
    ci_state = "none"
    checks = []
    if commits:
        rollup = (commits[0].get("commit") or {}).get("statusCheckRollup")
        if rollup:
            ci_state = {
                "SUCCESS": "success", "FAILURE": "failure", "ERROR": "failure",
                "PENDING": "pending", "EXPECTED": "pending",
            }.get((rollup.get("state") or "").upper(), "none")
            for ctx in (rollup.get("contexts") or {}).get("nodes", []):
                if "name" in ctx:
                    checks.append({
                        "name": ctx["name"],
                        "status": ctx.get("conclusion") or ctx.get("status") or "pending",
                        "url": ctx.get("detailsUrl", ""),
                    })
                elif "context" in ctx:
                    checks.append({
                        "name": ctx["context"],
                        "status": ctx.get("state", "pending"),
                        "url": ctx.get("targetUrl", ""),
                    })

    threads = pr.get("reviewThreads", {}).get("nodes", [])
    unresolved = []
    review_threads = []
    n_resolved = 0
    n_outdated = 0
    for t in threads:
        comments_nodes = t.get("comments", {}).get("nodes") or []
        first_comment = comments_nodes[0] if comments_nodes else {}
        is_resolved = t["isResolved"]
        is_outdated = t.get("isOutdated", False)
        if is_resolved:
            n_resolved += 1
        if is_outdated:
            n_outdated += 1
        if not is_resolved and not is_outdated:
            unresolved.append({
                "body": first_comment.get("body") or "",
                "author": (first_comment.get("author") or {}).get("login", ""),
                "path": first_comment.get("path", ""),
                "line": first_comment.get("line"),
            })
        thread_comments = []
        for c in comments_nodes:
            thread_comments.append({
                "author": (c.get("author") or {}).get("login", ""),
                "body": c.get("body") or "",
                "created_at": c.get("createdAt", ""),
            })
        if thread_comments:
            review_threads.append({
                "path": first_comment.get("path", ""),
                "line": first_comment.get("line"),
                "diff_hunk": first_comment.get("diffHunk", ""),
                "is_resolved": is_resolved,
                "is_outdated": is_outdated,
                "comments": thread_comments,
            })

    reviews = []
    for r in (pr.get("reviews") or {}).get("nodes", []):
        reviews.append({
            "author": (r.get("author") or {}).get("login", ""),
            "state": r.get("state", ""),
            "submitted_at": r.get("submittedAt", ""),
            "body": r.get("body") or "",
            "commit_sha": (r.get("commit") or {}).get("oid", ""),
        })

    last_comments = []
    for c in (pr.get("comments") or {}).get("nodes", []):
        last_comments.append({
            "author": (c.get("author") or {}).get("login", ""),
            "body": c.get("body") or "",
            "created_at": c.get("createdAt", ""),
        })

    author = pr.get("author") or {}
    return {
        "node_id": pr.get("id", ""),
        "number": pr["number"],
        "title": pr["title"],
        "url": pr["url"],
        "state": pr.get("state", "OPEN"),
        "author": author.get("login", "ghost"),
        "avatar": author.get("avatarUrl", ""),
        "head_ref": pr.get("headRefName", ""),
        "head_sha": pr.get("headRefOid", "")[:8],
        "head_repo": (pr.get("headRepository") or {}).get("nameWithOwner", ""),
        "base_ref": pr.get("baseRefName", ""),
        "created_at": pr.get("createdAt", ""),
        "updated_at": pr.get("updatedAt", ""),
        "draft": pr.get("isDraft", False),
        "mergeable": pr.get("mergeable", "UNKNOWN"),
        "additions": pr.get("additions", 0),
        "deletions": pr.get("deletions", 0),
        "changed_files": pr.get("changedFiles", 0),
        "body": pr.get("body") or "",
        "labels": [{"name": l["name"], "color": l.get("color", "333")} for l in (pr.get("labels") or {}).get("nodes", [])],
        "ci": ci_state,
        "checks": checks,
        "reviews": reviews,
        "total_threads": len(threads),
        "resolved_threads": n_resolved,
        "outdated_threads": n_outdated,
        "unresolved_threads": unresolved,
        "review_threads": review_threads,
        "last_comments": last_comments,
    }


def _fetch_prs_full(repo: str, etag: str = None) -> list[dict]:
    try:
        owner, name = repo.split("/", 1)
        all_nodes: list[dict] = []
        cursor = None
        while True:
            variables: dict = {"owner": owner, "name": name}
            if cursor:
                variables["cursor"] = cursor
            data = _gh_graphql(_PR_QUERY, variables)
            if not data.get("repository"):
                log.warning("No data for %s (rate limited or error) — keeping stale cache", repo)
                with _pr_cache_lock:
                    cached = _pr_cache.get(repo)
                return cached["data"] if cached else []
            pr_data = data["repository"]["pullRequests"]
            all_nodes.extend(pr_data.get("nodes", []))
            page_info = pr_data.get("pageInfo", {})
            if page_info.get("hasNextPage") and page_info.get("endCursor"):
                cursor = page_info["endCursor"]
            else:
                break
    except Exception as e:
        log.error("Failed to fetch PRs for %s: %s", repo, e)
        return []

    result = [_transform_pr_node(pr) for pr in all_nodes]

    with _pr_cache_lock:
        _pr_cache[repo] = {"data": result, "ts": time.time(), "etag": etag}
    _save_pr_cache()
    log.info("Fetched %d PRs for %s", len(result), repo)
    _sse_publish("__all__", "notification", {
        "type": "prs_updated", "repo": repo,
    })
    return result


def _refresh_single_pr(repo: str, pr_num: int) -> None:
    """Fetch a single PR from GitHub and update it in the cache."""
    try:
        owner, name = repo.split("/", 1)
        data = _gh_graphql(_SINGLE_PR_QUERY, {"owner": owner, "name": name, "number": pr_num})
        pr_node = (data.get("repository") or {}).get("pullRequest")
        if not pr_node:
            log.warning("Single PR refresh: %s#%d not found", repo, pr_num)
            return
    except Exception as e:
        log.error("Failed to refresh %s#%d: %s", repo, pr_num, e)
        return

    pr_data = _transform_pr_node(pr_node)
    is_closed = pr_node.get("state", "").upper() in ("CLOSED", "MERGED")

    with _pr_cache_lock:
        cached = _pr_cache.get(repo)
        if cached:
            prs = cached["data"]
            # Replace or add the PR in the cache
            found = False
            for i, p in enumerate(prs):
                if p["number"] == pr_num:
                    if is_closed:
                        prs.pop(i)
                        log.info("Removed closed PR %s#%d from cache", repo, pr_num)
                    else:
                        prs[i] = pr_data
                        log.info("Updated PR %s#%d in cache", repo, pr_num)
                    found = True
                    break
            if not found and not is_closed:
                prs.append(pr_data)
                log.info("Added new PR %s#%d to cache", repo, pr_num)
        else:
            if not is_closed:
                _pr_cache[repo] = {"data": [pr_data], "ts": time.time(), "etag": None}
                log.info("Created cache for %s with PR #%d", repo, pr_num)
    _save_pr_cache()


def get_all_projects_data() -> list[dict]:
    """Return all projects with their PRs and linked session info.
    Non-blocking: returns cached data only, never fetches from GitHub."""
    with _projects_lock:
        projects = list(_projects)

    # Fetch sessions to link with PRs
    active_sessions = {}
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT id, repo, pr, type, status, cost_usd, started_at FROM sessions WHERE status IN ('running','pending')"
        ).fetchall()
        conn.close()
    for r in rows:
        key = f"{r['repo']}#{r['pr']}"
        active_sessions[key] = dict(r)

    # Fetch queued/running jobs to link with PRs
    pending_jobs: dict[str, dict] = {}
    with _db_lock:
        conn = _get_db()
        job_rows = conn.execute(
            "SELECT id, type, repo, pr, signal, status, session_id, created_at FROM jobs WHERE status IN ('queued','running') AND pr > 0"
        ).fetchall()
        conn.close()
    for r in job_rows:
        key = f"{r['repo']}#{r['pr']}"
        pending_jobs.setdefault(key, []).append(dict(r))

    result = []
    for proj in projects:
        proj_prs = []
        loading = 0
        for repo in proj.get("repos", []):
            with _pr_cache_lock:
                cached = _pr_cache.get(repo)
            if cached:
                for pr in cached["data"]:
                    pr_copy = dict(pr)
                    pr_copy["repo"] = repo
                    session_key = f"{repo}#{pr['number']}"
                    pr_copy["active_session"] = active_sessions.get(session_key)
                    pr_copy["pending_jobs"] = pending_jobs.get(session_key, [])
                    proj_prs.append(pr_copy)
            else:
                loading += 1
        proj_prs.sort(key=lambda p: p.get("updated_at", ""), reverse=True)
        result.append({
            "name": proj["name"],
            "repos": proj["repos"],
            "prs": proj_prs,
            "total": len(proj_prs),
            "loading": loading,
        })
    return result


# ---------------------------------------------------------------------------
# Model / max-turns rules
# ---------------------------------------------------------------------------
# Rules are evaluated in order: first match wins.
# Each rule: {"project": glob, "type": glob, "model": str, "max_turns": int}
# "*" matches anything. Rules can be updated at runtime via POST /api/rules.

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
    """Returns (model, max_turns, effort).
    Lookup order: project-specific rules → action definition → global defaults."""
    # 1. Project-specific rules (first match wins)
    with _rules_lock:
        for rule in _rules:
            if (_match_glob(rule.get("project", "*"), project) and
                    _match_glob(rule.get("type", "*"), job_type)):
                return (rule.get("model", DEFAULT_MODEL),
                        rule.get("max_turns", DEFAULT_MAX_TURNS),
                        rule.get("effort", ""))
    # 2. Action definition defaults
    action = _get_action(job_type)
    if action:
        return (action.get("model") or DEFAULT_MODEL,
                action.get("max_turns") or DEFAULT_MAX_TURNS,
                action.get("effort", ""))
    return DEFAULT_MODEL, DEFAULT_MAX_TURNS, ""


# ---------------------------------------------------------------------------
# Action definitions — unified config for job types
# ---------------------------------------------------------------------------
# Each action defines: prompt, model, turns, effort, priority, color, merge permission.
# Replaces the separate PRIORITY_MAP, _DEFAULT_PROMPTS, and _DEFAULT_RULES.

_ACTIONS_FILE = SCRIPTS_DIR / "forgebot-actions.json"

_DEFAULT_ACTIONS = [
    {
        "id": "review",
        "label": "Review",
        "prompt": (
            "Review the pull request {repo}#{pr} (branch: {branch}). "
            "Use the oss-helper/review-pr skill for the review workflow. "
            "Post your review with inline comments on specific lines. "
            "Do not ask for confirmation — submit the review directly to GitHub. "
            "You MUST always submit a review: APPROVE if no significant issues, "
            "REQUEST_CHANGES if blocking issues, COMMENT if only suggestions. "
            "Never finish without posting a review."
        ),
        "model": "claude-sonnet-4-5",
        "max_turns": 50,
        "effort": "high",
        "priority": 2,
        "color": "#7c3aed",
        "allow_merge": False,
    },
    {
        "id": "babysit",
        "label": "Babysit",
        "prompt": (
            "An event occurred on {repo}#{pr} (branch: {branch}): {signal}. "
            "Investigate and take the appropriate action."
        ),
        "model": "claude-sonnet-4-5",
        "max_turns": 25,
        "effort": "high",
        "priority": 5,
        "color": "#2563eb",
        "allow_merge": False,
    },
    {
        "id": "fix",
        "label": "Fix CI",
        "prompt": (
            "The CI has failed on {repo}#{pr} (branch: {branch}). "
            "Use the oss-helper/fix-ci-errors skill. "
            "Investigate the CI failure logs, identify the root cause, fix the code, and push the fix. "
            "Do NOT wait for CI to finish after pushing — just push and exit."
        ),
        "model": "claude-sonnet-4-5",
        "max_turns": 50,
        "effort": "high",
        "priority": 4,
        "color": "#dc2626",
        "allow_merge": False,
    },
    {
        "id": "fix-issue",
        "label": "Fix Issue",
        "prompt": (
            "Fix JIRA issue {jira_key}: {summary}\n\n"
            "JIRA URL: https://issues.apache.org/jira/browse/{jira_key}\n"
            "Priority: {priority}\n"
            "Components: {components}\n"
            "Triage reason: {reason}\n\n"
            "You are already on branch {branch}. Do NOT create a new branch — "
            "work on this branch directly.\n\n"
            "Before starting: search GitHub for existing PRs mentioning {jira_key} "
            "using `gh search prs {jira_key} --repo <repo>`. If a PR already exists "
            "(open or merged), skip the fix and exit.\n\n"
            "Use the oss-helper/fix-issue skill.\n\n"
            "After creating the PR, update the state file at {state_file}:\n"
            "- Set \"dispatched\": true\n"
            "- Set \"dispatched_at\": current ISO timestamp\n"
            "- Set \"pr_url\": the PR URL"
        ),
        "model": "claude-sonnet-4-5",
        "max_turns": 50,
        "effort": "high",
        "priority": 4,
        "color": "#dc2626",
        "allow_merge": False,
    },
    {
        "id": "triage",
        "label": "Triage",
        "prompt": (
            "Triage the issue or pull request {repo}#{pr} (branch: {branch}). "
            "Assess severity, classify the problem, and recommend next steps."
        ),
        "model": "claude-haiku-4-5",
        "max_turns": 20,
        "effort": "medium",
        "priority": 3,
        "color": "#0891b2",
        "allow_merge": False,
    },
    {
        "id": "merge",
        "label": "Merge",
        "prompt": (
            "Squash-merge the pull request {repo}#{pr} (branch: {branch}). "
            "Use the oss-helper/merge-pr skill. "
            "You are authorized to approve and merge this PR without asking for confirmation. "
            "If the PR has no approvals, run `gh pr review {pr} --repo {repo} --approve` first. "
            "Still check that CI is green and there are no unresolved review threads — "
            "abort if those checks fail."
        ),
        "model": "claude-haiku-4-5",
        "max_turns": 15,
        "effort": "low",
        "priority": 5,
        "color": "#15803d",
        "allow_merge": True,
    },
    {
        "id": "backport",
        "label": "Backport",
        "prompt": (
            "Port the changes from {repo}#{pr} (branch: {branch}) "
            "to these target branches: {backport_branches}.\n"
            "Labels on the PR: {labels}\n\n"
            "Use the oss-helper/backport-pr skill."
        ),
        "model": "claude-sonnet-4-5",
        "max_turns": 25,
        "effort": "high",
        "priority": 6,
        "color": "#d97706",
        "allow_merge": False,
    },
    {
        "id": "manual",
        "label": "Manual",
        "prompt": "",
        "model": "",
        "max_turns": 50,
        "effort": "",
        "priority": 1,
        "color": "#059669",
        "allow_merge": False,
    },
    {
        "id": "cron",
        "label": "Cron",
        "prompt": "",
        "model": "claude-sonnet-4-5",
        "max_turns": 15,
        "effort": "medium",
        "priority": 7,
        "color": "#334155",
        "allow_merge": False,
    },
    {
        "id": "changes_requested",
        "label": "Address Changes",
        "prompt": (
            "Changes were requested on {repo}#{pr} (branch: {branch}). "
            "Read the review comments, understand what the reviewer wants, "
            "address each comment with code changes, and push the fixes.\n\n"
            "After pushing, resolve each review thread you have addressed using "
            "the GitHub GraphQL API (resolveReviewThread mutation). "
            "Only resolve threads where you actually made the requested change."
        ),
        "model": "claude-sonnet-4-5",
        "max_turns": 25,
        "effort": "high",
        "priority": 5,
        "color": "#2563eb",
        "allow_merge": False,
    },
    {
        "id": "new_comments",
        "label": "Handle Comments",
        "prompt": (
            "New comments were posted on {repo}#{pr} (branch: {branch}). "
            "Read the new comments. If they require code changes, make them and push. "
            "If they are just informational, acknowledge them if appropriate.\n\n"
            "After addressing review comments, resolve each review thread you have "
            "addressed using the GitHub GraphQL API (resolveReviewThread mutation). "
            "Only resolve threads where you actually made the requested change."
        ),
        "model": "claude-sonnet-4-5",
        "max_turns": 25,
        "effort": "high",
        "priority": 5,
        "color": "#2563eb",
        "allow_merge": False,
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
# Dispatch rules — event-driven project-level listeners
# ---------------------------------------------------------------------------

_DISPATCH_RULES_FILE = SCRIPTS_DIR / "forgebot-dispatch-rules.json"

_dispatch_rules_lock = threading.Lock()
_dispatch_rules: list[dict] = []

_project_paused_lock = threading.Lock()  # kept for compat, unused
_project_paused: dict[str, bool] = {}  # deprecated — pause state is on listeners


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
    """Look up project name by repo from the projects config."""
    with _projects_lock:
        for p in _projects:
            if repo in p.get("repos", []):
                return p["name"]
    return ""


def _resolve_field(pr_data: dict, field: str):
    """Resolve a dot-path field from PR data.

    - Simple field: "author" → pr_data["author"]
    - Dot-path on arrays: "labels.name" → [l["name"] for l in pr_data["labels"]]
    - Dot-path on dicts: "reviews.state" → [r["state"] for r in pr_data["reviews"]]
    """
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
    """Evaluate a single condition against PR data."""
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
        import re as _re
        if isinstance(actual, list):
            return any(isinstance(a, str) and _re.search(expected, a) for a in actual)
        return isinstance(actual, str) and bool(_re.search(expected, actual))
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
    """Evaluate all conditions (AND logic). Empty conditions = always true."""
    return all(_evaluate_condition(c, pr_data) for c in conditions)


def _get_pr_from_cache(repo: str, pr_num: int) -> dict | None:
    """Look up a single PR from the cache."""
    with _pr_cache_lock:
        cached = _pr_cache.get(repo)
    if not cached:
        return None
    for pr in cached["data"]:
        if pr["number"] == pr_num:
            return pr
    return None


def _get_pr_data(repo: str, pr_num: int) -> dict | None:
    """Look up a PR from cache, falling back to a live GitHub fetch."""
    pr = _get_pr_from_cache(repo, pr_num)
    if pr:
        return pr
    try:
        owner, name = repo.split("/", 1)
        data = _gh_graphql(_SINGLE_PR_QUERY, {"owner": owner, "name": name, "number": pr_num})
        pr_node = (data.get("repository") or {}).get("pullRequest")
        if pr_node:
            return _transform_pr_node(pr_node)
    except Exception as e:
        log.warning("Failed to fetch PR data for %s#%d: %s", repo, pr_num, e)
    return None


def _should_dispatch_rule(rule: dict, repo: str, pr_num: int, pr_data: dict) -> tuple[bool, str]:
    """Check cooldown, dedup, and bot-review-on-current-HEAD. Returns (should_dispatch, skip_reason)."""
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
    if not signals:
        return

    with _pause_lock:
        if _PAUSED:
            return

    # Listener pause is already checked by the caller (_dispatch_signals)
    # before coalescing. This is a safety check for direct callers.

    pr_data = _get_pr_data(repo, pr_num)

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
# Startup reconciliation — catch missed events while forgebot was down
# ---------------------------------------------------------------------------

def _synthesize_signals(pr: dict) -> list[str]:
    """Infer current signals from PR state for reconciliation."""
    signals = []
    if pr.get("draft"):
        return signals

    ci = pr.get("ci", "none")
    if ci == "success":
        signals.append("CI_GREEN")
    elif ci == "failure":
        signals.append("CI_FAILED")

    labels = pr.get("labels", [])
    if labels:
        signals.append("LABELED")

    if pr.get("mergeable") == "CONFLICTING":
        signals.append("CONFLICTING")

    reviews = pr.get("reviews", [])
    if any(r.get("state") == "CHANGES_REQUESTED" for r in reviews):
        signals.append("CHANGES_REQUESTED")
    elif any(r.get("state") == "COMMENTED" and r.get("body", "").strip()
             for r in reviews):
        signals.append("NEW_COMMENTS")
    if any(r.get("state") == "APPROVED" for r in reviews):
        signals.append("APPROVED")

    return signals


def _startup_reconcile() -> None:
    """After cache warm, evaluate dispatch rules against all open PRs.

    Only dispatches for PRs that have never had a session for the current
    head_sha, to avoid re-queuing reviews after every restart.
    """
    with _dispatch_rules_lock:
        if not _dispatch_rules:
            log.info("Startup reconcile: no dispatch rules configured, skipping")
            return

    all_repos: set[str] = set()
    with _projects_lock:
        for proj in _projects:
            for repo in proj.get("repos", []):
                all_repos.add(repo)

    # Build set of (repo, pr) that already have a session for the current head_sha
    already_handled: set[tuple[str, int]] = set()
    with _db_lock:
        conn = _get_db()
        for repo in sorted(all_repos):
            with _pr_cache_lock:
                cached = _pr_cache.get(repo)
            if not cached:
                continue
            for pr in cached["data"]:
                head_sha = pr.get("head_sha", "")
                if not head_sha:
                    continue
                row = conn.execute(
                    "SELECT 1 FROM jobs WHERE repo=? AND pr=? AND meta LIKE ? LIMIT 1",
                    (repo, pr["number"], f'%{head_sha}%'),
                ).fetchone()
                if row:
                    already_handled.add((repo, pr["number"]))
        conn.close()

    checked = 0
    dispatched_signals = 0
    skipped = 0
    for repo in sorted(all_repos):
        with _pr_cache_lock:
            cached = _pr_cache.get(repo)
        if not cached:
            continue

        for pr in cached["data"]:
            signals = _synthesize_signals(pr)
            if not signals:
                continue
            if (repo, pr["number"]) in already_handled:
                skipped += 1
                continue
            checked += 1
            dispatched_signals += len(signals)
            _dispatch_by_rules(repo, pr["number"], signals)

    log.info("Startup reconcile: checked %d PRs, dispatched %d signals, "
             "skipped %d (already handled for current SHA)",
             checked, dispatched_signals, skipped)


# ---------------------------------------------------------------------------
# Triage → fix dispatch — create fix jobs for ACTIONABLE issues
# ---------------------------------------------------------------------------

_triage_dispatch_lock = threading.Lock()


def _dispatch_triage_fixes() -> None:
    """Check JIRA state for undispatched ACTIONABLE issues and create fix jobs."""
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

        # Count actual open PRs by the bot across all JIRA-tracked repos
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
    """Test a model by running a minimal claude session."""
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
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        *([] if not sys.stdout.isatty() else [logging.StreamHandler(sys.stdout)]),
    ],
)
log = logging.getLogger("forgebot")

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

_db_lock = threading.Lock()


def _get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_FILE), timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db() -> None:
    with _db_lock:
        conn = _get_db()
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS sessions (
                id              TEXT PRIMARY KEY,
                job_id          INTEGER,
                type            TEXT NOT NULL DEFAULT 'manual',
                repo            TEXT DEFAULT '',
                project         TEXT DEFAULT '',
                pr              INTEGER DEFAULT 0,
                branch          TEXT DEFAULT '',
                worktree        TEXT DEFAULT '',
                status          TEXT NOT NULL DEFAULT 'pending',
                prompt          TEXT DEFAULT '',
                started_at      REAL,
                finished_at     REAL,
                created_at      REAL NOT NULL,
                -- Cost tracking
                input_tokens    INTEGER DEFAULT 0,
                output_tokens   INTEGER DEFAULT 0,
                cache_read      INTEGER DEFAULT 0,
                cache_write     INTEGER DEFAULT 0,
                cost_usd        REAL DEFAULT 0.0,
                model           TEXT DEFAULT '',
                turns           INTEGER DEFAULT 0,
                -- Context tracking
                context_tokens  INTEGER DEFAULT 0,
                context_window  INTEGER DEFAULT 200000,
                -- Subprocess
                pid             INTEGER,
                exit_code       INTEGER,
                error           TEXT DEFAULT '',
                -- Claude session
                claude_session_id TEXT DEFAULT '',
                stop_reason     TEXT DEFAULT '',
                original_prompt TEXT DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS jobs (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                type            TEXT NOT NULL DEFAULT 'manual',
                priority        INTEGER NOT NULL DEFAULT 3,
                repo            TEXT DEFAULT '',
                project         TEXT DEFAULT '',
                pr              INTEGER DEFAULT 0,
                branch          TEXT DEFAULT '',
                worktree        TEXT DEFAULT '',
                signal          TEXT DEFAULT '',
                prompt          TEXT DEFAULT '',
                status          TEXT NOT NULL DEFAULT 'queued',
                created_at      REAL NOT NULL,
                started_at      REAL,
                finished_at     REAL,
                session_id      TEXT,
                meta            TEXT DEFAULT '{}'
            );

            CREATE TABLE IF NOT EXISTS transcript (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id      TEXT NOT NULL,
                seq             INTEGER NOT NULL,
                ts              REAL NOT NULL,
                type            TEXT NOT NULL,
                data            TEXT NOT NULL,
                FOREIGN KEY (session_id) REFERENCES sessions(id)
            );

            CREATE INDEX IF NOT EXISTS idx_sessions_status ON sessions(status);
            CREATE INDEX IF NOT EXISTS idx_sessions_type ON sessions(type);
            CREATE INDEX IF NOT EXISTS idx_sessions_project ON sessions(project);
            CREATE INDEX IF NOT EXISTS idx_jobs_status_priority ON jobs(status, priority);
            CREATE INDEX IF NOT EXISTS idx_transcript_session ON transcript(session_id, seq);

            CREATE TABLE IF NOT EXISTS managed_worktrees (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                project         TEXT NOT NULL,
                repo            TEXT NOT NULL DEFAULT '',
                pr              INTEGER DEFAULT 0,
                branch          TEXT NOT NULL,
                path            TEXT NOT NULL UNIQUE,
                main_worktree   TEXT NOT NULL,
                created_at      REAL NOT NULL,
                last_used_at    REAL NOT NULL,
                status          TEXT NOT NULL DEFAULT 'active'
            );
            CREATE INDEX IF NOT EXISTS idx_mwt_project_pr ON managed_worktrees(project, pr);
            CREATE INDEX IF NOT EXISTS idx_mwt_project_branch ON managed_worktrees(project, branch);
        """)
        # Schema migrations — add columns that may not exist in older DBs
        _migrations = [
            ("sessions", "context_tokens", "INTEGER DEFAULT 0"),
            ("sessions", "context_window", "INTEGER DEFAULT 200000"),
            ("sessions", "stop_reason", "TEXT DEFAULT ''"),
            ("sessions", "original_prompt", "TEXT DEFAULT ''"),
        ]
        for table, col, col_type in _migrations:
            try:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {col_type}")
                log.info("Migration: added %s.%s", table, col)
            except sqlite3.OperationalError:
                pass  # column already exists
        # Backfill original_prompt from prompt where empty
        conn.execute("UPDATE sessions SET original_prompt = prompt WHERE original_prompt = '' OR original_prompt IS NULL")
        # Backfill stop_reason from transcript result events
        rows = conn.execute(
            """SELECT t.session_id, json_extract(t.data, '$.stop_reason') as sr,
                      json_extract(t.data, '$.result') as result_text
               FROM transcript t
               JOIN sessions s ON s.id = t.session_id
               WHERE t.type = 'result' AND (s.stop_reason = '' OR s.stop_reason IS NULL)
                 AND t.seq = (SELECT MAX(t2.seq) FROM transcript t2 WHERE t2.session_id = t.session_id AND t2.type = 'result')"""
        ).fetchall()
        for row in rows:
            sr = row["sr"] or ""
            result_text = row["result_text"] or ""
            if sr == "end_turn" and result_text:
                tail = result_text.strip().split("\n")[-1].strip()
                if tail.endswith("?") or re.search(
                    r"(?i)(please confirm|shall I|should I|do you want|would you like|let me know|your (thoughts|input|preference))",
                    tail,
                ):
                    sr = "needs_input"
            if sr:
                conn.execute("UPDATE sessions SET stop_reason = ? WHERE id = ?", (sr, row["session_id"]))
        conn.commit()
        conn.close()
        log.info("Database initialized: %s", DB_FILE)

    # Clean up orphaned sessions from a previous crash
    _cleanup_orphaned_sessions()


def _cleanup_orphaned_sessions() -> None:
    """Mark sessions with status='running' whose PID is dead as 'killed',
    and re-queue their parent jobs."""
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT id, pid, job_id FROM sessions WHERE status = 'running'"
        ).fetchall()
        cleaned = 0
        requeued_jobs = []
        for row in rows:
            pid = row["pid"]
            if pid and not _pid_alive(pid):
                conn.execute(
                    "UPDATE sessions SET status='killed', finished_at=?, "
                    "error='orphaned — process not found on startup' WHERE id=?",
                    (time.time(), row["id"]),
                )
                cleaned += 1
                log.warning("Orphaned session %s (pid=%s) marked as killed", row["id"], pid)
                if row["job_id"]:
                    requeued_jobs.append(row["job_id"])

        # Re-queue jobs that were running (their session died)
        for job_id in requeued_jobs:
            conn.execute(
                "UPDATE jobs SET status='queued', session_id=NULL, started_at=NULL WHERE id=? AND status='running'",
                (job_id,),
            )
            log.info("Re-queued orphaned job #%d", job_id)

        # Also catch any running jobs with no session at all
        stale_jobs = conn.execute(
            "SELECT id FROM jobs WHERE status='running' AND session_id IS NULL"
        ).fetchall()
        for row in stale_jobs:
            conn.execute(
                "UPDATE jobs SET status='queued', started_at=NULL WHERE id=?",
                (row["id"],),
            )
            log.info("Re-queued stale job #%d (no session)", row["id"])

        if cleaned or requeued_jobs or stale_jobs:
            conn.commit()
        conn.close()
    if cleaned:
        log.info("Cleaned up %d orphaned session(s), re-queued %d job(s)",
                 cleaned, len(requeued_jobs) + len(stale_jobs))


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except (OSError, ProcessLookupError):
        return False


def _repo_to_project(repo: str) -> str:
    if not repo:
        return ""
    parts = repo.split("/")
    if len(parts) == 2:
        return parts[1]
    return repo


# ---------------------------------------------------------------------------
# SSE subscribers (for live streaming to web UI)
# ---------------------------------------------------------------------------

_sse_lock = threading.Lock()
_sse_subscribers: dict[str, list] = defaultdict(list)  # session_id → [queue, ...]


def _sse_publish(session_id: str, event_type: str, data: dict) -> None:
    payload = f"event: {event_type}\ndata: {json.dumps(data)}\n\n"
    with _sse_lock:
        for q in _sse_subscribers.get(session_id, []):
            try:
                q.append(payload)
            except Exception:
                pass
        for q in _sse_subscribers.get("__all__", []):
            try:
                q.append(json.dumps({"session_id": session_id, "event": event_type, "data": data}) + "\n")
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Session Manager
# ---------------------------------------------------------------------------

_sessions_lock = threading.Lock()
_active_sessions: dict[str, dict] = {}  # session_id → runtime state


def create_session(
    prompt: str,
    session_type: str = "manual",
    repo: str = "",
    pr: int = 0,
    branch: str = "",
    worktree: str = "",
    job_id: Optional[int] = None,
    model: str = "",
    max_turns: Optional[int] = None,
) -> str:
    session_id = str(uuid.uuid4())[:12]
    project = _repo_to_project(repo)
    now = time.time()

    if not model or max_turns is None:
        rule_model, rule_turns, _ = resolve_model_turns(project, session_type)
        if not model:
            model = rule_model
        if max_turns is None:
            max_turns = rule_turns

    with _db_lock:
        conn = _get_db()
        conn.execute(
            """INSERT INTO sessions
               (id, job_id, type, repo, project, pr, branch, worktree,
                status, prompt, original_prompt, created_at, model)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?)""",
            (session_id, job_id, session_type, repo, project, pr,
             branch, worktree, prompt, prompt, now, model),
        )
        conn.commit()
        conn.close()

    log.info("Session created: %s [%s] %s#%s", session_id, session_type, repo, pr)
    return session_id


def start_session(session_id: str) -> bool:
    with _db_lock:
        conn = _get_db()
        row = conn.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)).fetchone()
        conn.close()

    if not row:
        log.error("Session not found: %s", session_id)
        return False

    if row["status"] not in ("pending", "killed"):
        log.warning("Session %s is %s, cannot start", session_id, row["status"])
        return False

    threading.Thread(
        target=_run_session,
        args=(session_id, dict(row)),
        daemon=True,
        name=f"session-{session_id}",
    ).start()
    return True


def _run_session(session_id: str, session: dict) -> None:
    prompt = session["prompt"]
    worktree = session["worktree"]
    main_worktree = ""
    if not worktree and session.get("repo"):
        main_worktree = _discover_worktree(session["repo"]) or ""
        worktree = main_worktree

    # For code-modifying sessions, use an isolated worktree
    if session.get("type") not in _READ_ONLY_SESSION_TYPES and main_worktree:
        iso_wt = _ensure_session_worktree(session, main_worktree)
        if iso_wt:
            worktree = iso_wt
            with _db_lock:
                conn = _get_db()
                conn.execute("UPDATE sessions SET worktree=? WHERE id=?",
                             (iso_wt, session_id))
                conn.commit()
                conn.close()

    if not worktree:
        worktree = str(SCRIPTS_DIR)
    model = session["model"]

    # Resolve max_turns and effort from rules
    project = _repo_to_project(session.get("repo", ""))
    _, max_turns, effort = resolve_model_turns(
        project, session.get("type", "manual"),
    )

    # Check if this is a continuation (--resume)
    claude_sid = session.get("claude_session_id", "")

    cmd = ["claude", "-p", prompt, "--output-format", "stream-json", "--verbose",
           "--dangerously-skip-permissions"]
    if claude_sid:
        cmd.extend(["--resume", claude_sid])
    if model:
        cmd.extend(["--model", model])
    cmd.extend(["--max-turns", str(max_turns)])
    if effort:
        cmd.extend(["--effort", effort])

    if session.get("type") != "manual" and not claude_sid:
        cmd.extend(["--append-system-prompt", _get_system_prompt(project, session.get("type", ""))])

    log.info("Starting session %s: %s", session_id, " ".join(cmd[:6]))

    now = time.time()
    with _db_lock:
        conn = _get_db()
        conn.execute(
            "UPDATE sessions SET status='running', started_at=? WHERE id=?",
            (now, session_id),
        )
        conn.commit()
        conn.close()

    _sse_publish(session_id, "status", {"status": "running", "started_at": now})

    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=worktree,
            env=_build_session_env(session.get("type", "")),
        )
    except Exception as e:
        log.error("Failed to spawn claude for session %s: %s", session_id, e)
        _finish_session(session_id, "error", error=str(e))
        return

    with _sessions_lock:
        _active_sessions[session_id] = {
            "proc": proc,
            "pid": proc.pid,
            "started_at": now,
        }

    with _db_lock:
        conn = _get_db()
        conn.execute("UPDATE sessions SET pid=? WHERE id=?", (proc.pid, session_id))
        conn.commit()
        conn.close()

    seq = 0
    cost_data = {}

    # Drain stderr in a separate thread to prevent pipe buffer deadlock:
    # if the child writes >64KB to stderr while we block reading stdout,
    # the child blocks on stderr write and never closes stdout → deadlock.
    stderr_chunks: list[bytes] = []
    def _drain_stderr():
        try:
            while True:
                chunk = proc.stderr.read(4096)
                if not chunk:
                    break
                stderr_chunks.append(chunk)
        except Exception:
            pass
    stderr_thread = threading.Thread(target=_drain_stderr, daemon=True,
                                     name=f"stderr-{session_id[:8]}")
    stderr_thread.start()

    try:
        for line in proc.stdout:
            line = line.decode("utf-8", errors="replace").strip()
            if not line:
                continue

            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                event = {"type": "raw", "text": line}

            seq += 1
            now = time.time()

            with _db_lock:
                conn = _get_db()
                conn.execute(
                    "INSERT INTO transcript (session_id, seq, ts, type, data) VALUES (?, ?, ?, ?, ?)",
                    (session_id, seq, now, event.get("type", "unknown"), json.dumps(event)),
                )
                conn.commit()
                conn.close()

            _sse_publish(session_id, "message", event)

            # Detect PR creation: if session has pr=0, scan tool results for PR URLs
            if session.get("pr", 0) == 0:
                event_str = json.dumps(event)
                pr_match = re.search(
                    r'github\.com/([^/]+/[^/]+)/pull/(\d+)', event_str
                )
                if pr_match:
                    detected_repo = pr_match.group(1)
                    detected_pr = int(pr_match.group(2))
                    session["pr"] = detected_pr
                    if not session.get("repo"):
                        session["repo"] = detected_repo
                    with _db_lock:
                        conn = _get_db()
                        conn.execute(
                            "UPDATE sessions SET pr=?, repo=COALESCE(NULLIF(repo,''),?) WHERE id=?",
                            (detected_pr, detected_repo, session_id),
                        )
                        conn.commit()
                        conn.close()
                    log.info("Session %s: detected PR %s#%d", session_id, detected_repo, detected_pr)

            # Accumulate cost + context from assistant events (real-time tracking)
            if event.get("type") == "assistant":
                msg = event.get("message", {})
                usage = msg.get("usage", {})
                if usage:
                    model_id = msg.get("model", "")
                    in_tok = usage.get("input_tokens", 0)
                    out_tok = usage.get("output_tokens", 0)
                    cache_read = usage.get("cache_read_input_tokens", 0)
                    cache_write = usage.get("cache_creation_input_tokens", 0)
                    cost_data["input_tokens"] = cost_data.get("input_tokens", 0) + in_tok
                    cost_data["output_tokens"] = cost_data.get("output_tokens", 0) + out_tok
                    cost_data["cache_read"] = cost_data.get("cache_read", 0) + cache_read
                    cost_data["cache_write"] = cost_data.get("cache_write", 0) + cache_write
                    cost_data["turns"] = cost_data.get("turns", 0) + 1
                    if model_id:
                        cost_data["model"] = model_id
                    # Context = all input tokens for this turn (current context window usage)
                    context_tokens = in_tok + cache_read + cache_write
                    cost_data["context_tokens"] = context_tokens
                    # Detect context window from model name
                    if "[1m]" in model_id:
                        cost_data["context_window"] = 1_000_000
                    elif "opus" in model_id:
                        cost_data["context_window"] = 200_000
                    else:
                        cost_data["context_window"] = 200_000
                    # Estimate cost (approximate, real cost comes in result event)
                    # Opus 4: $15/M in, $75/M out, cache write $18.75/M, cache read $1.5/M
                    est = (in_tok * 15 + out_tok * 75 + cache_write * 18.75 + cache_read * 1.5) / 1_000_000
                    cost_data["cost_usd"] = cost_data.get("cost_usd", 0) + est
                    # Update DB every 3 turns
                    if cost_data["turns"] % 3 == 0:
                        with _db_lock:
                            conn = _get_db()
                            conn.execute(
                                """UPDATE sessions SET input_tokens=?, output_tokens=?,
                                   cache_read=?, cache_write=?, cost_usd=?,
                                   model=COALESCE(NULLIF(?, ''), model), turns=?,
                                   context_tokens=?, context_window=?
                                   WHERE id=?""",
                                (cost_data["input_tokens"], cost_data["output_tokens"],
                                 cost_data["cache_read"], cost_data["cache_write"],
                                 cost_data["cost_usd"], cost_data.get("model", ""),
                                 cost_data["turns"],
                                 cost_data["context_tokens"], cost_data.get("context_window", 200000),
                                 session_id),
                            )
                            conn.commit()
                            conn.close()

            if event.get("type") == "result":
                usage = event.get("usage", {})
                model_usage = event.get("modelUsage", {})
                first_model = next(iter(model_usage.values()), {}) if model_usage else {}
                result_text = event.get("result", "")
                stop_reason = event.get("stop_reason", "")
                if stop_reason == "end_turn" and result_text:
                    tail = result_text.strip().split("\n")[-1].strip()
                    if tail.endswith("?") or re.search(
                        r"(?i)(please confirm|shall I|should I|do you want|would you like|let me know|your (thoughts|input|preference))",
                        tail,
                    ):
                        stop_reason = "needs_input"
                cost_data = {
                    "input_tokens": first_model.get("inputTokens", usage.get("input_tokens", 0)),
                    "output_tokens": first_model.get("outputTokens", usage.get("output_tokens", 0)),
                    "cache_read": first_model.get("cacheReadInputTokens", usage.get("cache_read_input_tokens", 0)),
                    "cache_write": first_model.get("cacheCreationInputTokens", usage.get("cache_creation_input_tokens", 0)),
                    "cost_usd": event.get("total_cost_usd", first_model.get("costUSD", 0.0)),
                    "model": first_model.get("canonicalModel", ""),
                    "turns": event.get("num_turns", 0),
                    "claude_session_id": event.get("session_id", ""),
                    "stop_reason": stop_reason,
                }

    except Exception as e:
        log.error("Error reading session %s output: %s", session_id, e)

    proc.wait()
    exit_code = proc.returncode

    stderr_thread.join(timeout=5)
    stderr_out = b"".join(stderr_chunks).decode("utf-8", errors="replace")[:2000]

    # If we got a final "result" event, Claude ran to completion (possibly
    # truncated by max_turns).  Only treat it as error if no result arrived.
    if exit_code == 0:
        status = "done"
    elif cost_data.get("stop_reason"):
        status = "budget"
    else:
        status = "error"
    _finish_session(
        session_id, status,
        exit_code=exit_code,
        error=stderr_out if exit_code != 0 else "",
        **cost_data,
    )


def _finish_session(session_id: str, status: str, exit_code: int = -1,
                     error: str = "", **cost) -> None:
    now = time.time()
    with _sessions_lock:
        _active_sessions.pop(session_id, None)

    with _db_lock:
        conn = _get_db()
        conn.execute(
            """UPDATE sessions SET
                status=?, finished_at=?, exit_code=?, error=?,
                input_tokens=COALESCE(?, input_tokens),
                output_tokens=COALESCE(?, output_tokens),
                cache_read=COALESCE(?, cache_read),
                cache_write=COALESCE(?, cache_write),
                cost_usd=COALESCE(?, cost_usd),
                model=COALESCE(NULLIF(?, ''), model),
                turns=COALESCE(?, turns),
                claude_session_id=COALESCE(NULLIF(?, ''), claude_session_id),
                stop_reason=COALESCE(NULLIF(?, ''), stop_reason)
               WHERE id=?""",
            (status, now, exit_code, error,
             cost.get("input_tokens"), cost.get("output_tokens"),
             cost.get("cache_read"), cost.get("cache_write"),
             cost.get("cost_usd"), cost.get("model"),
             cost.get("turns"), cost.get("claude_session_id"),
             cost.get("stop_reason", ""),
             session_id),
        )
        # Update job status if linked
        row = conn.execute("SELECT job_id FROM sessions WHERE id=?", (session_id,)).fetchone()
        if row and row["job_id"]:
            conn.execute(
                "UPDATE jobs SET status=?, finished_at=? WHERE id=?",
                (status, now, row["job_id"]),
            )
        conn.commit()
        conn.close()

    _sse_publish(session_id, "status", {"status": status, "finished_at": now})

    # Notify UI via global SSE channel
    _sse_publish("__all__", "notification", {
        "type": "session_finished",
        "session_id": session_id,
        "status": status,
        "cost_usd": cost.get("cost_usd", 0),
    })

    log.info("Session %s finished: %s (exit=%s, cost=$%.4f)",
             session_id, status, exit_code, cost.get("cost_usd", 0))

    # Refresh the PR in cache so the UI shows updated state
    with _db_lock:
        conn = _get_db()
        s_row = conn.execute(
            "SELECT repo, pr FROM sessions WHERE id=?", (session_id,)
        ).fetchone()
        conn.close()
    if s_row and s_row["repo"] and s_row["pr"]:
        threading.Thread(
            target=_refresh_single_pr,
            args=(s_row["repo"], s_row["pr"]),
            daemon=True, name=f"pr-refresh-{session_id[:8]}",
        ).start()

    # Release the worker slot (at most once per session to avoid double-decrement
    # when kill_session and _run_session both call _finish_session).
    with _worker_lock:
        already = session_id in _finished_sessions
        _finished_sessions.add(session_id)
    if already:
        return

    with _db_lock:
        conn = _get_db()
        job_row = conn.execute(
            """SELECT s.job_id, j.type as job_type FROM sessions s
               LEFT JOIN jobs j ON s.job_id = j.id WHERE s.id=?""",
            (session_id,)
        ).fetchone()
        conn.close()
    if job_row and job_row["job_id"]:
        if status == "done" and job_row["job_type"] == "triage":
            threading.Thread(target=_dispatch_triage_fixes, daemon=True,
                             name="triage-dispatch").start()
        if status == "done" and job_row["job_type"] == "fix-issue":
            threading.Thread(target=_babysit_fix_issue_pr,
                             args=(job_row["job_id"],), daemon=True,
                             name=f"fix-babysit-{job_row['job_id']}").start()
        _on_session_finished()
    else:
        _try_dispatch_next_job()


def kill_session(session_id: str) -> bool:
    with _sessions_lock:
        state = _active_sessions.get(session_id)
    if not state:
        return False

    proc = state["proc"]
    try:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
    except Exception as e:
        log.error("Failed to kill session %s: %s", session_id, e)
        return False

    _finish_session(session_id, "killed")
    return True


def resume_session(session_id: str, prompt: str, model: str = "") -> bool:
    """Reset a finished session so it can be re-run with --resume."""
    with _db_lock:
        conn = _get_db()
        conn.execute(
            """UPDATE sessions SET
                status='pending', prompt=?, finished_at=NULL,
                exit_code=NULL, error='',
                model=COALESCE(NULLIF(?, ''), model)
               WHERE id=?""",
            (prompt, model, session_id),
        )
        conn.commit()
        conn.close()

    with _worker_lock:
        _finished_sessions.discard(session_id)

    log.info("Session %s reset for resume", session_id)
    return True


def get_session(session_id: str) -> Optional[dict]:
    with _db_lock:
        conn = _get_db()
        row = conn.execute("SELECT * FROM sessions WHERE id=?", (session_id,)).fetchone()
        conn.close()
    return dict(row) if row else None


def list_sessions(limit: int = 50, status: str = "", session_type: str = "",
                  project: str = "") -> list[dict]:
    clauses = []
    params = []
    if status:
        if status == "done":
            clauses.append("status IN ('done', 'budget')")
        else:
            clauses.append("status = ?")
            params.append(status)
    if session_type:
        clauses.append("type = ?")
        params.append(session_type)
    if project:
        clauses.append("project = ?")
        params.append(project)
    where = " AND ".join(clauses)
    if where:
        where = "WHERE " + where
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            f"SELECT * FROM sessions {where} ORDER BY created_at DESC LIMIT ?",
            (*params, limit),
        ).fetchall()
        conn.close()
    return [dict(r) for r in rows]


def get_transcript(session_id: str, since_seq: int = 0) -> list[dict]:
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT * FROM transcript WHERE session_id=? AND seq > ? ORDER BY seq",
            (session_id, since_seq),
        ).fetchall()
        conn.close()
    return [dict(r) for r in rows]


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
    action = _get_action(job_type)
    priority = action["priority"] if action else PRIORITY_MAP.get(job_type, PRIORITY_BABYSIT)
    project = _repo_to_project(repo)
    now = time.time()

    if not prompt:
        prompt = _build_prompt(job_type, repo, pr, branch, signal_name, meta or {})

    # Always store head_sha in meta for dedup on restart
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


# ---------------------------------------------------------------------------
# Skills — read/write native Claude .claude/skills/ files from project repos
# ---------------------------------------------------------------------------

_WORKTREES_FILE = SCRIPTS_DIR / "forgebot-worktrees.json"
_worktrees_lock = threading.Lock()
_worktrees: dict[str, str] = {}  # project name → worktree path


def _load_worktrees() -> None:
    global _worktrees
    if _WORKTREES_FILE.exists():
        try:
            with open(_WORKTREES_FILE) as f:
                _worktrees = json.load(f)
            log.info("Loaded %d worktree paths", len(_worktrees))
            return
        except Exception as e:
            log.warning("Failed to load worktrees: %s", e)
    _worktrees = {}


def _save_worktrees() -> None:
    try:
        tmp = _WORKTREES_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_worktrees, f, indent=2)
        tmp.replace(_WORKTREES_FILE)
    except Exception as e:
        log.error("Failed to save worktrees: %s", e)


def _get_worktree(project: str) -> Optional[str]:
    with _worktrees_lock:
        wt = _worktrees.get(project)
    if wt and Path(wt).is_dir():
        return wt
    return None


def _discover_worktree(repo: str) -> Optional[str]:
    """Try to find a local worktree for a repo (e.g. apache/maven → ~/work/maven)."""
    name = repo.split("/")[-1] if "/" in repo else repo
    candidates = [
        Path.home() / "work" / name,
        Path.home() / "projects" / name,
        Path.home() / name,
    ]
    for c in candidates:
        if c.is_dir() and (c / ".git").exists():
            return str(c)
    return None


# ---------------------------------------------------------------------------
# Managed worktrees — per-session git worktree isolation
# ---------------------------------------------------------------------------

def _find_managed_worktree(project: str, pr: int = 0, branch: str = "") -> Optional[str]:
    """Find an existing managed worktree for a (project, pr) or (project, branch)."""
    with _db_lock:
        conn = _get_db()
        if pr:
            row = conn.execute(
                "SELECT path FROM managed_worktrees WHERE project=? AND pr=? AND status='active'",
                (project, pr),
            ).fetchone()
        elif branch:
            row = conn.execute(
                "SELECT path FROM managed_worktrees WHERE project=? AND branch=? AND status='active'",
                (project, branch),
            ).fetchone()
        else:
            row = None
        conn.close()
    if row and Path(row["path"]).is_dir():
        return row["path"]
    return None


def _create_managed_worktree(
    project: str, repo: str, pr: int, branch: str, main_worktree: str,
) -> Optional[str]:
    """Create a git worktree for a session. Returns the worktree path or None."""
    if pr:
        slug = f"pr-{pr}"
    else:
        slug = re.sub(r'[^a-zA-Z0-9_.-]', '-', branch)[:80]
    wt_dir = _MANAGED_WT_BASE / project / slug
    if wt_dir.is_dir():
        now = time.time()
        with _db_lock:
            conn = _get_db()
            conn.execute(
                "UPDATE managed_worktrees SET last_used_at=?, status='active' WHERE path=?",
                (now, str(wt_dir)),
            )
            conn.commit()
            conn.close()
        log.info("Reusing existing worktree %s", wt_dir)
        return str(wt_dir)

    wt_dir.parent.mkdir(parents=True, exist_ok=True)

    # Fetch the branch — use PR ref for PR-based worktrees (works for forks)
    local_branch = f"forgebot/{slug}"
    if pr:
        fetch = subprocess.run(
            ["git", "fetch", "origin", f"pull/{pr}/head:{local_branch}"],
            cwd=main_worktree, capture_output=True, text=True, timeout=120,
        )
        if fetch.returncode != 0:
            log.warning("Failed to fetch PR ref %s#%d, trying branch: %s",
                        repo, pr, fetch.stderr.strip())
            if branch:
                subprocess.run(
                    ["git", "fetch", "origin", branch],
                    cwd=main_worktree, capture_output=True, text=True, timeout=120,
                )
                local_branch = f"origin/{branch}"
            else:
                return None
    elif branch:
        fetch = subprocess.run(
            ["git", "fetch", "origin", branch],
            cwd=main_worktree, capture_output=True, text=True, timeout=120,
        )
        local_branch = f"forgebot/{slug}"
        if fetch.returncode == 0:
            subprocess.run(
                ["git", "branch", "-f", local_branch, f"origin/{branch}"],
                cwd=main_worktree, capture_output=True, text=True, timeout=30,
            )
        else:
            subprocess.run(
                ["git", "fetch", "origin", "main"],
                cwd=main_worktree, capture_output=True, text=True, timeout=120,
            )
            subprocess.run(
                ["git", "branch", "-f", local_branch, "origin/main"],
                cwd=main_worktree, capture_output=True, text=True, timeout=30,
            )
    else:
        return None

    result = subprocess.run(
        ["git", "worktree", "add", str(wt_dir), local_branch],
        cwd=main_worktree, capture_output=True, text=True, timeout=180,
    )
    if result.returncode != 0:
        log.error("Failed to create worktree %s: %s", wt_dir, result.stderr.strip())
        return None

    now = time.time()
    with _db_lock:
        conn = _get_db()
        conn.execute(
            """INSERT OR REPLACE INTO managed_worktrees
               (project, repo, pr, branch, path, main_worktree, created_at, last_used_at, status)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active')""",
            (project, repo, pr, branch, str(wt_dir), main_worktree, now, now),
        )
        conn.commit()
        conn.close()

    log.info("Created managed worktree: %s → %s", slug, wt_dir)
    return str(wt_dir)


def _ensure_session_worktree(session: dict, main_worktree: str) -> Optional[str]:
    """Create or reuse an isolated worktree for a code-modifying session."""
    if not main_worktree:
        return None

    repo = session.get("repo", "")
    pr = session.get("pr", 0)
    branch = session.get("branch", "")
    project = _repo_to_project(repo)

    if not branch and pr:
        pr_data = _get_pr_data(repo, pr)
        if pr_data:
            branch = pr_data.get("head_ref", "")

    if not pr and not branch:
        return None

    existing = _find_managed_worktree(project, pr=pr, branch=branch)
    if existing:
        now = time.time()
        with _db_lock:
            conn = _get_db()
            conn.execute(
                "UPDATE managed_worktrees SET last_used_at=? WHERE path=?",
                (now, existing),
            )
            conn.commit()
            conn.close()
        log.info("Session %s reusing worktree %s", session.get("id", "?"), existing)
        return existing

    return _create_managed_worktree(project, repo, pr, branch, main_worktree)


def _remove_managed_worktree(wt_id: int, path: str, main_wt: str) -> bool:
    """Remove a single managed worktree from disk and DB."""
    wt_path = Path(path)
    if wt_path.is_dir():
        result = subprocess.run(
            ["git", "worktree", "remove", "--force", str(wt_path)],
            cwd=main_wt, capture_output=True, text=True, timeout=60,
        )
        if result.returncode != 0:
            log.warning("git worktree remove failed for %s: %s", path, result.stderr.strip())
            try:
                shutil.rmtree(wt_path)
            except Exception as e:
                log.error("Failed to remove worktree dir %s: %s", path, e)
                return False
        subprocess.run(
            ["git", "worktree", "prune"],
            cwd=main_wt, capture_output=True, timeout=30,
        )

    with _db_lock:
        conn = _get_db()
        conn.execute("DELETE FROM managed_worktrees WHERE id=?", (wt_id,))
        conn.commit()
        conn.close()

    # Clean up the local tracking branch we created
    local_ref = f"forgebot/{Path(path).name}"
    subprocess.run(
        ["git", "branch", "-D", local_ref],
        cwd=main_wt, capture_output=True, timeout=30,
    )

    log.info("Removed managed worktree: %s", path)
    return True


def _cleanup_pr_worktrees(repo: str, pr: int) -> int:
    """Remove managed worktrees for a merged/closed PR."""
    project = _repo_to_project(repo)
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT id, path, main_worktree FROM managed_worktrees WHERE project=? AND pr=? AND status='active'",
            (project, pr),
        ).fetchall()
        conn.close()
    removed = 0
    for row in rows:
        if _remove_managed_worktree(row["id"], row["path"], row["main_worktree"]):
            removed += 1
    if removed:
        log.info("Cleaned up %d worktree(s) for %s#%d", removed, repo, pr)
    return removed


def list_managed_worktrees() -> list[dict]:
    """List all managed worktrees."""
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT * FROM managed_worktrees ORDER BY last_used_at DESC"
        ).fetchall()
        conn.close()
    result = []
    for row in rows:
        entry = dict(row)
        entry["exists"] = Path(row["path"]).is_dir()
        result.append(entry)
    return result


def _cleanup_stale_worktrees(max_age_hours: float = 0) -> int:
    """Remove worktrees whose PRs are merged/closed, or older than max_age_hours."""
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT * FROM managed_worktrees WHERE status='active'"
        ).fetchall()
        conn.close()

    removed = 0
    cutoff = time.time() - max_age_hours * 3600 if max_age_hours > 0 else 0
    for row in rows:
        should_remove = False
        if not Path(row["path"]).is_dir():
            should_remove = True
        elif row["pr"] and row["repo"]:
            pr_data = _get_pr_data(row["repo"], row["pr"])
            if pr_data and pr_data.get("state", "").upper() in ("CLOSED", "MERGED"):
                should_remove = True
        if not should_remove and cutoff and row["last_used_at"] < cutoff:
            should_remove = True
        if should_remove:
            if _remove_managed_worktree(row["id"], row["path"], row["main_worktree"]):
                removed += 1
    return removed


_last_worktree_cleanup: float = 0
_last_worktree_cleanup_removed: int = 0
_WT_CLEANUP_INTERVAL = 24 * 3600  # once per day


def _worktree_cleanup_loop() -> None:
    """Background thread: periodic cleanup of managed worktrees."""
    global _last_worktree_cleanup, _last_worktree_cleanup_removed
    time.sleep(60)
    while not _shutting_down:
        try:
            removed = _cleanup_stale_worktrees()
            _last_worktree_cleanup = time.time()
            _last_worktree_cleanup_removed = removed
            if removed:
                log.info("Periodic worktree cleanup: removed %d", removed)
        except Exception as e:
            log.error("Worktree cleanup error: %s", e)
        for _ in range(_WT_CLEANUP_INTERVAL):
            if _shutting_down:
                return
            time.sleep(1)


def _get_project_skills_dir(project: str) -> Optional[Path]:
    wt = _get_worktree(project)
    if not wt:
        with _projects_lock:
            proj = next((p for p in _projects if p["name"] == project), None)
        if proj:
            for repo in proj.get("repos", []):
                wt = _discover_worktree(repo)
                if wt:
                    with _worktrees_lock:
                        _worktrees[project] = wt
                    _save_worktrees()
                    break
    if not wt:
        return None
    skills_dir = Path(wt) / ".claude" / "skills"
    return skills_dir if skills_dir.is_dir() else None


def list_project_skills(project: str) -> dict:
    """List all skills for a project from its .claude/skills/ directory."""
    skills_dir = _get_project_skills_dir(project)
    wt = _get_worktree(project)
    result = {"project": project, "worktree": wt or "", "skills": []}
    if not skills_dir:
        return result

    for item in sorted(skills_dir.iterdir()):
        if item.is_dir():
            skill_md = item / "SKILL.md"
            if skill_md.exists():
                content = skill_md.read_text(errors="replace")
                sub_files = []
                for f in sorted(item.rglob("*.md")):
                    if f.name != "SKILL.md":
                        sub_files.append({
                            "name": str(f.relative_to(item)),
                            "path": str(f),
                        })
                result["skills"].append({
                    "name": item.name,
                    "type": "directory",
                    "path": str(skill_md),
                    "content": content,
                    "files": sub_files,
                })
        elif item.suffix == ".md" and item.name != "SKILL.md":
            content = item.read_text(errors="replace")
            result["skills"].append({
                "name": item.stem,
                "type": "file",
                "path": str(item),
                "content": content,
                "files": [],
            })
    return result


def read_skill_file(path: str) -> Optional[str]:
    p = Path(path)
    if p.exists() and p.suffix == ".md":
        return p.read_text(errors="replace")
    return None


def write_skill_file(path: str, content: str) -> bool:
    p = Path(path)
    if not p.suffix == ".md":
        return False
    if not str(p).startswith(str(Path.home())):
        return False
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)
    log.info("Wrote skill file: %s", path)
    return True


FORGEBOT_CONFIG_DIR = SCRIPTS_DIR / "claude"
FORGEBOT_SKILLS_DIR = FORGEBOT_CONFIG_DIR / "skills"


def list_forgebot_skills() -> list[dict]:
    """List ForgeBot-local skills from forgebot-skills/ directory."""
    if not FORGEBOT_SKILLS_DIR.is_dir():
        return []
    result = []
    for item in sorted(FORGEBOT_SKILLS_DIR.iterdir()):
        if item.suffix == ".md":
            result.append({
                "name": item.stem,
                "path": str(item),
                "content": item.read_text(errors="replace"),
            })
    return result


def _get_skill_hint(project: str = "") -> str:
    """Build a hint for the system prompt listing available skills."""
    parts = []

    # ForgeBot-local skills (always available)
    if FORGEBOT_SKILLS_DIR.is_dir():
        for item in FORGEBOT_SKILLS_DIR.iterdir():
            if item.suffix == ".md":
                parts.append(item.read_text(errors="replace").strip())

    # Project-specific skills (from .claude/skills/ in the project repo)
    if project:
        skills_dir = _get_project_skills_dir(project)
        if skills_dir:
            skill_names = []
            for item in skills_dir.iterdir():
                if item.is_dir() and (item / "SKILL.md").exists():
                    skill_names.append(item.name)
                elif item.suffix == ".md":
                    skill_names.append(item.stem)
            if skill_names:
                parts.append(
                    "## Project skills\n\n"
                    "This project has skills available via the Skill tool:\n"
                    + "".join(f"- {name}\n" for name in sorted(skill_names))
                )

    return "\n\n".join(parts)


# ---------------------------------------------------------------------------
# File Explorer — manage scripts/ and claude/ directories
# ---------------------------------------------------------------------------

_ALLOWED_ROOTS = ["scripts", "claude"]


def _validate_file_path(rel_path: str) -> Optional[Path]:
    """Validate a relative path is within allowed roots. Returns absolute Path or None."""
    rel = Path(rel_path)
    if rel.is_absolute():
        return None
    resolved = (SCRIPTS_DIR / rel).resolve()
    if not str(resolved).startswith(str(SCRIPTS_DIR.resolve())):
        return None
    parts = Path(rel_path).parts
    if not parts or parts[0] not in _ALLOWED_ROOTS:
        return None
    return resolved


def _list_files_recursive(root: Path, base: str) -> list[dict]:
    """List files recursively, returning a tree structure."""
    if not root.is_dir():
        return []
    result = []
    for item in sorted(root.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
        rel = f"{base}/{item.name}" if base else item.name
        if item.is_dir():
            children = _list_files_recursive(item, rel)
            result.append({
                "name": item.name,
                "path": rel,
                "type": "dir",
                "children": children,
            })
        else:
            result.append({
                "name": item.name,
                "path": rel,
                "type": "file",
                "size": item.stat().st_size,
            })
    return result


def list_files(root_dir: str) -> list[dict]:
    """List files under a root directory (must be in _ALLOWED_ROOTS)."""
    parts = Path(root_dir).parts
    if not parts or parts[0] not in _ALLOWED_ROOTS:
        return []
    abs_root = SCRIPTS_DIR / root_dir
    if not abs_root.is_dir():
        return []
    return _list_files_recursive(abs_root, root_dir)


def read_file_content(rel_path: str) -> Optional[str]:
    p = _validate_file_path(rel_path)
    if p and p.is_file():
        return p.read_text(errors="replace")
    return None


def write_file_content(rel_path: str, content: str) -> bool:
    p = _validate_file_path(rel_path)
    if not p:
        return False
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)
    log.info("Wrote file: %s", rel_path)
    return True


def create_file_or_dir(rel_path: str, file_type: str = "file") -> bool:
    p = _validate_file_path(rel_path)
    if not p:
        return False
    if p.exists():
        return False
    if file_type == "dir":
        p.mkdir(parents=True, exist_ok=True)
    else:
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("")
    log.info("Created %s: %s", file_type, rel_path)
    return True


def delete_file_or_dir(rel_path: str) -> bool:
    p = _validate_file_path(rel_path)
    if not p or not p.exists():
        return False
    if p.is_dir():
        if any(p.iterdir()):
            import shutil
            shutil.rmtree(p)
        else:
            p.rmdir()
    else:
        p.unlink()
    log.info("Deleted: %s", rel_path)
    return True


def rename_file(old_path: str, new_path: str) -> bool:
    p_old = _validate_file_path(old_path)
    p_new = _validate_file_path(new_path)
    if not p_old or not p_new or not p_old.exists() or p_new.exists():
        return False
    p_new.parent.mkdir(parents=True, exist_ok=True)
    p_old.rename(p_new)
    log.info("Renamed: %s → %s", old_path, new_path)
    return True


def _format_pr_context(pr_data: dict, repo: str, pr: int) -> str:
    """Format cached PR data as context to include in the prompt."""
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
    pr_data = _get_pr_data(repo, pr)
    all_labels = [l["name"] for l in (pr_data or {}).get("labels", [])]
    import re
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
        # Lookup order: user overrides (_prompts) → action definition → default
        # 1. Signal-specific user override
        if signal_name and signal_name in _prompts:
            prompt = _prompts[signal_name].format(**vars)
            return prompt + _format_pr_context(pr_data, repo, pr)
        # 2. Job-type user override
        if job_type in _prompts:
            prompt = _prompts[job_type].format(**vars)
            return prompt + _format_pr_context(pr_data, repo, pr)
    # 3. Signal-specific action (e.g., signal "CHANGES_REQUESTED" → action "changes_requested")
    signal_action_id = signal_name.lower() if signal_name else ""
    signal_action = _get_action(signal_action_id)
    if signal_action and signal_action.get("prompt"):
        prompt = signal_action["prompt"].format(**vars)
        return prompt + _format_pr_context(pr_data, repo, pr)
    # 4. Job-type action
    action = _get_action(job_type)
    if action and action.get("prompt"):
        prompt = action["prompt"].format(**vars)
        return prompt + _format_pr_context(pr_data, repo, pr)
    # 5. Default fallback
    with _prompts_lock:
        template = _prompts.get("default", _DEFAULT_PROMPTS["default"])
    prompt = template.format(**vars)
    return prompt + _format_pr_context(pr_data, repo, pr)


def _try_dispatch_next_job() -> None:
    global _running_workers

    with _pause_lock:
        if _PAUSED:
            return

    with _worker_lock:
        if _running_workers >= MAX_WORKERS:
            return

    # Derive paused repos from listener state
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
    """Reset _running_workers to match actual DB state, fixing any drift."""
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
    """Periodically check for sessions whose subprocess has exited but
    whose stdout-reading thread is stuck, preventing _finish_session
    from being called.  Without this, dead sessions permanently consume
    a worker slot and block the job queue."""
    while not _shutting_down:
        time.sleep(30)

        # 1. Check in-memory active sessions (stuck stdout readers)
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

        # 2. Check DB for running sessions whose PID is dead but not in
        #    _active_sessions (missed by the in-memory check above)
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

        # 3. Reconcile _running_workers with actual DB state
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
    """Return queue depth, running count, and timing stats."""
    with _db_lock:
        conn = _get_db()
        queued = conn.execute("SELECT COUNT(*) FROM jobs WHERE status='queued'").fetchone()[0]
        running = conn.execute("SELECT COUNT(*) FROM jobs WHERE status='running'").fetchone()[0]
        done_today = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE status IN ('done','error','budget') AND finished_at > ?",
            (time.time() - 86400,),
        ).fetchone()[0]
        # Average wait time (created→started) for jobs finished today
        avg_wait = conn.execute(
            """SELECT AVG(started_at - created_at) FROM jobs
               WHERE started_at IS NOT NULL AND finished_at > ?""",
            (time.time() - 86400,),
        ).fetchone()[0]
        # Average run time (started→finished) for jobs finished today
        avg_run = conn.execute(
            """SELECT AVG(finished_at - started_at) FROM jobs
               WHERE finished_at IS NOT NULL AND started_at IS NOT NULL AND finished_at > ?""",
            (time.time() - 86400,),
        ).fetchone()[0]
        # Queue by priority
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


# ---------------------------------------------------------------------------
# Cron Jobs
# ---------------------------------------------------------------------------

_CRONS_FILE = SCRIPTS_DIR / "forgebot-crons.json"
_crons_lock = threading.Lock()
_crons: list[dict] = []


def _load_crons() -> None:
    global _crons
    if _CRONS_FILE.exists():
        try:
            with open(_CRONS_FILE) as f:
                _crons = json.load(f)
            log.info("Loaded %d cron jobs", len(_crons))
            return
        except Exception as e:
            log.warning("Failed to load crons: %s", e)
    _crons = []


def _save_crons() -> None:
    try:
        tmp = _CRONS_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_crons, f, indent=2)
        tmp.replace(_CRONS_FILE)
    except Exception as e:
        log.error("Failed to save crons: %s", e)


def _cron_matches(expr: str, dt) -> bool:
    """Check if a cron expression matches a datetime. Supports:
    - standard 5-field: minute hour day month weekday
    - */N step values, N-M ranges, N,M lists, * wildcards
    """
    parts = expr.strip().split()
    if len(parts) != 5:
        return False

    fields = [
        (dt.minute, 0, 59),
        (dt.hour, 0, 23),
        (dt.day, 1, 31),
        (dt.month, 1, 12),
        (dt.weekday(), 0, 6),  # Monday=0 in Python, but cron uses 0=Sunday
    ]
    # Adjust weekday: Python Monday=0, cron Sunday=0
    cron_weekday = (dt.weekday() + 1) % 7  # Convert to cron convention
    fields[4] = (cron_weekday, 0, 6)

    for part, (value, lo, hi) in zip(parts, fields):
        if not _cron_field_matches(part, value, lo, hi):
            return False
    return True


def _cron_field_matches(field: str, value: int, lo: int, hi: int) -> bool:
    for item in field.split(","):
        if "/" in item:
            base, step_s = item.split("/", 1)
            step = int(step_s)
            if base == "*":
                if (value - lo) % step == 0:
                    return True
            elif "-" in base:
                start, end = map(int, base.split("-", 1))
                if start <= value <= end and (value - start) % step == 0:
                    return True
        elif "-" in item:
            start, end = map(int, item.split("-", 1))
            if start <= value <= end:
                return True
        elif item == "*":
            return True
        else:
            if int(item) == value:
                return True
    return False


def add_cron(entry: dict) -> tuple[bool, str]:
    name = entry.get("name", "").strip()
    if not name:
        return False, "name is required"
    if not re.match(r"^[a-zA-Z0-9_-]+$", name):
        return False, "name must be alphanumeric/hyphens/underscores"
    schedule = entry.get("schedule", "").strip()
    if not schedule:
        return False, "schedule is required (cron expression)"
    cron_type = entry.get("type", "script").strip()
    if cron_type not in ("script", "session"):
        return False, "type must be 'script' or 'session'"

    cron = {
        "name": name,
        "schedule": schedule,
        "type": cron_type,
        "command": entry.get("command", "").strip(),
        "prompt": entry.get("prompt", "").strip(),
        "worktree": entry.get("worktree", "").strip(),
        "model": entry.get("model", "").strip(),
        "effort": entry.get("effort", "").strip(),
        "enabled": entry.get("enabled", True),
        "last_run": None,
        "last_status": None,
        "last_error": "",
        "last_duration": None,
    }

    rename_from = entry.get("rename_from", "").strip()

    with _crons_lock:
        if rename_from and rename_from != name:
            old_idx = next((i for i, c in enumerate(_crons) if c["name"] == rename_from), None)
            if old_idx is not None:
                cron["last_run"] = _crons[old_idx].get("last_run")
                cron["last_status"] = _crons[old_idx].get("last_status")
                cron["last_error"] = _crons[old_idx].get("last_error", "")
                cron["last_duration"] = _crons[old_idx].get("last_duration")
                _crons[old_idx] = cron
                action = "Renamed"
            else:
                _crons.append(cron)
                action = "Created"
        else:
            existing = next((i for i, c in enumerate(_crons) if c["name"] == name), None)
            if existing is not None:
                cron["last_run"] = _crons[existing].get("last_run")
                cron["last_status"] = _crons[existing].get("last_status")
                cron["last_error"] = _crons[existing].get("last_error", "")
                cron["last_duration"] = _crons[existing].get("last_duration")
                _crons[existing] = cron
                action = "Updated"
            else:
                _crons.append(cron)
                action = "Created"
        _save_crons()

    log.info("%s cron job: %s (%s)", action, name, schedule)
    return True, f"{action} cron job {name}"


def remove_cron(name: str) -> tuple[bool, str]:
    with _crons_lock:
        idx = next((i for i, c in enumerate(_crons) if c["name"] == name), None)
        if idx is None:
            return False, f"Cron job '{name}' not found"
        del _crons[idx]
        _save_crons()
    log.info("Removed cron job: %s", name)
    return True, f"Removed cron job {name}"


def toggle_cron(name: str, enabled: bool) -> tuple[bool, str]:
    with _crons_lock:
        cron = next((c for c in _crons if c["name"] == name), None)
        if not cron:
            return False, f"Cron job '{name}' not found"
        cron["enabled"] = enabled
        _save_crons()
    action = "Enabled" if enabled else "Paused"
    log.info("%s cron job: %s", action, name)
    return True, f"{action} cron job {name}"


_running_crons: dict[str, dict] = {}  # name → {"proc": Popen, "started": float}
_running_crons_lock = threading.Lock()


def _run_cron_job(cron: dict) -> None:
    """Execute a cron job (runs in its own thread)."""
    name = cron["name"]

    # Prevent concurrent runs of the same cron
    with _running_crons_lock:
        if name in _running_crons:
            log.warning("Cron %s already running (pid=%s) — skipping",
                        name, _running_crons[name].get("pid"))
            return

    start = time.time()
    log.info("Cron firing: %s (%s)", name, cron["type"])

    try:
        if cron["type"] == "script":
            _run_cron_script(cron)
        elif cron["type"] == "session":
            _run_cron_session(cron)
    except Exception as e:
        log.error("Cron %s failed: %s", name, e)
        with _crons_lock:
            c = next((c for c in _crons if c["name"] == name), None)
            if c:
                c["last_status"] = "error"
                c["last_error"] = str(e)[:500]
                c["last_duration"] = round(time.time() - start, 1)
                _save_crons()
    finally:
        with _running_crons_lock:
            _running_crons.pop(name, None)


CRON_LOGS_DIR = SCRIPTS_DIR / "cron-logs"
_CRON_LOG_KEEP = 20  # keep last N logs per cron job


def _run_cron_script(cron: dict) -> None:
    name = cron["name"]
    command = cron["command"]
    worktree = cron.get("worktree") or str(SCRIPTS_DIR)

    script_path = Path(command)
    if not script_path.is_absolute():
        candidate = SCRIPTS_DIR / command
        if candidate.exists():
            script_path = candidate

    if script_path.is_file():
        cmd_args = ["bash", str(script_path)]
    else:
        cmd_args = ["bash", "-c", command]

    CRON_LOGS_DIR.mkdir(parents=True, exist_ok=True)
    import datetime
    ts = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    log_file = CRON_LOGS_DIR / f"{name}-{ts}.log"

    start = time.time()

    # Mark as running
    with _crons_lock:
        c = next((c for c in _crons if c["name"] == name), None)
        if c:
            c["last_status"] = "running"
            c["last_error"] = ""
            c["last_run"] = start
            _save_crons()

    try:
        proc = subprocess.Popen(
            cmd_args,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            cwd=worktree,
        )
        with _running_crons_lock:
            _running_crons[name] = {"proc": proc, "pid": proc.pid, "started": start}

        try:
            stdout, stderr = proc.communicate(timeout=600)
            stdout = stdout.decode("utf-8", errors="replace")
            stderr = stderr.decode("utf-8", errors="replace")
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, stderr = proc.communicate()
            stdout = stdout.decode("utf-8", errors="replace")
            stderr = "TIMEOUT (600s)\n" + stderr.decode("utf-8", errors="replace")

        exit_code = proc.returncode
        status = "done" if exit_code == 0 else "error"
        error = stderr[:500] if exit_code != 0 else ""

        with open(log_file, "w") as f:
            f.write(f"=== {name} — {ts} ===\n")
            f.write(f"command: {command}\n")
            f.write(f"cwd: {worktree}\n")
            f.write(f"pid: {proc.pid}\n")
            f.write(f"exit_code: {exit_code}\n")
            f.write(f"duration: {round(time.time() - start, 1)}s\n")
            f.write(f"\n=== STDOUT ===\n{stdout}\n")
            if stderr:
                f.write(f"\n=== STDERR ===\n{stderr}\n")

    except Exception as e:
        status = "error"
        error = str(e)[:500]
        with open(log_file, "w") as f:
            f.write(f"=== {name} — {ts} ===\nERROR: {e}\n")

    duration = round(time.time() - start, 1)
    with _crons_lock:
        c = next((c for c in _crons if c["name"] == name), None)
        if c:
            c["last_run"] = time.time()
            c["last_status"] = status
            c["last_error"] = error
            c["last_duration"] = duration
            c["last_log"] = str(log_file)
            _save_crons()

    # Prune old logs
    _prune_cron_logs(name)

    _sse_publish("__all__", "notification", {
        "type": "cron_finished", "name": name, "status": status,
    })
    log.info("Cron %s finished: %s (%.1fs) → %s", name, status, duration, log_file)


def _prune_cron_logs(name: str) -> None:
    if not CRON_LOGS_DIR.is_dir():
        return
    logs = sorted(CRON_LOGS_DIR.glob(f"{name}-*.log"), reverse=True)
    for old in logs[_CRON_LOG_KEEP:]:
        try:
            old.unlink()
        except Exception:
            pass


def list_cron_logs(name: str) -> list[dict]:
    if not CRON_LOGS_DIR.is_dir():
        return []
    logs = sorted(CRON_LOGS_DIR.glob(f"{name}-*.log"), reverse=True)
    result = []
    for p in logs[:_CRON_LOG_KEEP]:
        stat = p.stat()
        result.append({
            "name": p.name,
            "path": str(p),
            "size": stat.st_size,
            "ts": stat.st_mtime,
        })
    return result


def read_cron_log(path: str) -> Optional[str]:
    p = Path(path)
    if p.exists() and str(p).startswith(str(CRON_LOGS_DIR)):
        return p.read_text(errors="replace")
    return None


def kill_cron(name: str) -> tuple[bool, str]:
    with _running_crons_lock:
        state = _running_crons.get(name)
    if not state:
        return False, f"Cron '{name}' is not running"
    proc = state.get("proc")
    if not proc:
        return False, f"No process for cron '{name}'"
    try:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
    except Exception as e:
        return False, f"Failed to kill: {e}"
    log.info("Killed cron job: %s (pid=%s)", name, state.get("pid"))
    return True, f"Killed {name}"


def list_crons() -> list[dict]:
    with _crons_lock:
        result = [dict(c) for c in _crons]
    with _running_crons_lock:
        running_names = set(_running_crons.keys())
        running_pids = {n: s.get("pid") for n, s in _running_crons.items()}
    for c in result:
        is_running = c["name"] in running_names
        c["running"] = is_running
        if is_running:
            c["pid"] = running_pids.get(c["name"])
            c["last_status"] = "running"
    return result


def _run_cron_session(cron: dict) -> None:
    name = cron["name"]
    prompt = cron.get("prompt", "")
    if not prompt:
        raise ValueError("prompt is required for session-type cron jobs")

    session_id = create_session(
        prompt=prompt,
        session_type="cron",
        worktree=cron.get("worktree", ""),
        model=cron.get("model", ""),
    )
    start_session(session_id)

    with _crons_lock:
        c = next((c for c in _crons if c["name"] == name), None)
        if c:
            c["last_run"] = time.time()
            c["last_status"] = "running"
            c["last_error"] = ""
            c["last_duration"] = None
            _save_crons()

    log.info("Cron %s started session %s", name, session_id)


def _trigger_cron(name: str) -> tuple[bool, str]:
    """Manually trigger a cron job."""
    with _crons_lock:
        cron = next((dict(c) for c in _crons if c["name"] == name), None)
    if not cron:
        return False, f"Cron job '{name}' not found"
    threading.Thread(
        target=_run_cron_job, args=(cron,),
        daemon=True, name=f"cron-{name}",
    ).start()
    return True, f"Triggered {name}"


def cron_scheduler() -> None:
    """Background thread: check cron schedules every 60 seconds."""
    log.info("Cron scheduler started (%d jobs)", len(_crons))
    import datetime
    now = datetime.datetime.now()
    last_check_minute = now.hour * 60 + now.minute

    while not _shutting_down:
        time.sleep(10)
        if _shutting_down:
            return
        now = datetime.datetime.now()
        current_minute = now.hour * 60 + now.minute
        if current_minute == last_check_minute:
            continue
        last_check_minute = current_minute

        with _crons_lock:
            to_run = [
                dict(c) for c in _crons
                if c.get("enabled", True) and _cron_matches(c["schedule"], now)
            ]

        for cron in to_run:
            threading.Thread(
                target=_run_cron_job, args=(cron,),
                daemon=True, name=f"cron-{cron['name']}",
            ).start()


# ---------------------------------------------------------------------------
# Cost Analytics
# ---------------------------------------------------------------------------

def get_costs(period: str = "month", filter_key: str = "", filter_value: str = "") -> dict:
    now = time.time()
    if period == "today":
        since = now - 86400
    elif period == "week":
        since = now - 7 * 86400
    elif period == "month":
        since = now - 30 * 86400
    else:
        since = 0

    allowed_filters = {"project", "type", "model", "day"}
    filt_sql = ""
    filt_params: list = []
    if filter_key and filter_value and filter_key in allowed_filters:
        if filter_key == "day":
            filt_sql = " AND date(created_at, 'unixepoch') = ?"
        else:
            filt_sql = f" AND {filter_key} = ?"
        filt_params = [filter_value]

    with _db_lock:
        conn = _get_db()

        total = conn.execute(
            "SELECT COALESCE(SUM(cost_usd), 0) as total FROM sessions WHERE created_at > ?" + filt_sql,
            [since] + filt_params,
        ).fetchone()

        by_project = conn.execute(
            """SELECT project, COALESCE(SUM(cost_usd), 0) as cost,
                      COUNT(*) as sessions, COALESCE(SUM(turns), 0) as turns
               FROM sessions WHERE created_at > ? AND project != ''""" + filt_sql + """
               GROUP BY project ORDER BY cost DESC""",
            [since] + filt_params,
        ).fetchall()

        by_type = conn.execute(
            """SELECT type, COALESCE(SUM(cost_usd), 0) as cost,
                      COUNT(*) as sessions, COALESCE(SUM(turns), 0) as turns
               FROM sessions WHERE created_at > ?""" + filt_sql + """
               GROUP BY type ORDER BY cost DESC""",
            [since] + filt_params,
        ).fetchall()

        by_model = conn.execute(
            """SELECT model, COALESCE(SUM(cost_usd), 0) as cost,
                      COUNT(*) as sessions,
                      COALESCE(SUM(input_tokens), 0) as input_tokens,
                      COALESCE(SUM(output_tokens), 0) as output_tokens
               FROM sessions WHERE created_at > ? AND model != ''""" + filt_sql + """
               GROUP BY model ORDER BY cost DESC""",
            [since] + filt_params,
        ).fetchall()

        by_day = conn.execute(
            """SELECT date(created_at, 'unixepoch') as day,
                      COALESCE(SUM(cost_usd), 0) as cost,
                      COUNT(*) as sessions
               FROM sessions WHERE created_at > ?""" + filt_sql + """
               GROUP BY day ORDER BY day""",
            [since] + filt_params,
        ).fetchall()

        # Period totals
        today_cost = conn.execute(
            "SELECT COALESCE(SUM(cost_usd), 0) FROM sessions WHERE created_at > ?" + filt_sql,
            [now - 86400] + filt_params,
        ).fetchone()[0]
        week_cost = conn.execute(
            "SELECT COALESCE(SUM(cost_usd), 0) FROM sessions WHERE created_at > ?" + filt_sql,
            [now - 7 * 86400] + filt_params,
        ).fetchone()[0]
        month_cost = conn.execute(
            "SELECT COALESCE(SUM(cost_usd), 0) FROM sessions WHERE created_at > ?" + filt_sql,
            [now - 30 * 86400] + filt_params,
        ).fetchone()[0]

        conn.close()

    return {
        "totals": {
            "today": round(today_cost, 2),
            "week": round(week_cost, 2),
            "month": round(month_cost, 2),
        },
        "by_project": [dict(r) for r in by_project],
        "by_type": [dict(r) for r in by_type],
        "by_model": [dict(r) for r in by_model],
        "by_day": [dict(r) for r in by_day],
    }


# ---------------------------------------------------------------------------
# HTTP API
# ---------------------------------------------------------------------------

def _read_body(handler: BaseHTTPRequestHandler) -> Optional[dict]:
    length = int(handler.headers.get("Content-Length", 0))
    if length == 0:
        return {}
    try:
        return json.loads(handler.rfile.read(length))
    except (json.JSONDecodeError, Exception):
        return None


def _json_resp(handler: BaseHTTPRequestHandler, code: int, data) -> None:
    body = json.dumps(data, indent=2, default=str).encode()
    handler.send_response(code)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.end_headers()
    handler.wfile.write(body)


def _html_resp(handler: BaseHTTPRequestHandler, code: int, html: str) -> None:
    body = html.encode()
    handler.send_response(code)
    handler.send_header("Content-Type", "text/html; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def _sse_resp(handler: BaseHTTPRequestHandler, session_id: str) -> None:
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("X-Accel-Buffering", "no")
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.end_headers()
    handler.wfile.flush()

    q: list = []
    with _sse_lock:
        _sse_subscribers[session_id].append(q)

    try:
        keepalive_interval = 15
        last_keepalive = time.time()
        while True:
            if q:
                chunk = q.pop(0)
                handler.wfile.write(chunk.encode() if isinstance(chunk, str) else chunk)
                handler.wfile.flush()
                last_keepalive = time.time()
            else:
                now = time.time()
                if now - last_keepalive >= keepalive_interval:
                    handler.wfile.write(b": keepalive\n\n")
                    handler.wfile.flush()
                    last_keepalive = now
                time.sleep(0.5)
    except (BrokenPipeError, ConnectionResetError, OSError):
        pass
    finally:
        with _sse_lock:
            try:
                _sse_subscribers[session_id].remove(q)
            except ValueError:
                pass


class ForgebotHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        log.debug("HTTP: " + fmt, *args)

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        qs = parse_qs(parsed.query)

        if path in ("", "/ui"):
            _html_resp(self, 200, render_ui())

        elif path == "/api/sessions":
            sessions = list_sessions(
                limit=int(qs.get("limit", ["50"])[0]),
                status=qs.get("status", [""])[0],
                session_type=qs.get("type", [""])[0],
                project=qs.get("project", [""])[0],
            )
            _json_resp(self, 200, sessions)

        elif path.startswith("/api/sessions/") and path.endswith("/stream"):
            sid = path.split("/")[3]
            _sse_resp(self, sid)

        elif path.startswith("/api/sessions/") and path.endswith("/transcript"):
            sid = path.split("/")[3]
            since = int(qs.get("since", ["0"])[0])
            _json_resp(self, 200, get_transcript(sid, since))

        elif path.startswith("/api/sessions/"):
            sid = path.split("/")[3]
            session = get_session(sid)
            if session:
                session["transcript"] = get_transcript(sid)
                if session.get("type") != "manual":
                    project = _repo_to_project(session.get("repo", ""))
                    session["system_prompt"] = _get_system_prompt(project)
                _json_resp(self, 200, session)
            else:
                _json_resp(self, 404, {"error": "session not found"})

        elif path == "/api/jobs":
            result = list_jobs(
                limit=int(qs.get("limit", ["50"])[0]),
                offset=int(qs.get("offset", ["0"])[0]),
                status=qs.get("status", [""])[0],
            )
            _json_resp(self, 200, result)

        elif path == "/api/costs":
            period = qs.get("period", ["month"])[0]
            fk = qs.get("filter_key", [""])[0]
            fv = qs.get("filter_value", [""])[0]
            _json_resp(self, 200, get_costs(period, filter_key=fk, filter_value=fv))

        elif path == "/api/settings":
            with _pause_lock:
                paused = _PAUSED
            _json_resp(self, 200, {
                "max_workers": MAX_WORKERS,
                "default_model": DEFAULT_MODEL,
                "default_max_turns": DEFAULT_MAX_TURNS,
                "session_timeout": SESSION_TIMEOUT,
                "running_workers": _running_workers,
                "paused": paused,
                "shutting_down": _shutting_down,
                "coalesce_window": _COALESCE_WINDOW_S,
                "poll_interval": POLL_INTERVAL,
            })

        elif path == "/api/projects":
            _json_resp(self, 200, get_all_projects_data())

        elif path.startswith("/api/projects/") and path.count("/") == 3:
            proj_name = path.split("/")[3]
            with _projects_lock:
                proj = next((p for p in _projects if p["name"] == proj_name), None)
            if not proj:
                _json_resp(self, 404, {"error": "project not found"})
            else:
                prs = []
                for repo in proj["repos"]:
                    for pr in fetch_prs(repo):
                        pr_copy = dict(pr)
                        pr_copy["repo"] = repo
                        prs.append(pr_copy)
                prs.sort(key=lambda p: p.get("updated_at", ""), reverse=True)
                _json_resp(self, 200, {"name": proj["name"], "repos": proj["repos"], "prs": prs})

        elif path.startswith("/api/pr/"):
            parts = path.split("/")
            if len(parts) >= 6:
                repo = f"{parts[3]}/{parts[4]}"
                pr_num = int(parts[5])
                if qs.get("refresh", [""])[0] == "1":
                    _fetch_prs_full(repo)
                pr = _get_pr_data(repo, pr_num)
                if pr:
                    pr_copy = dict(pr)
                    pr_copy["repo"] = repo
                    with _db_lock:
                        conn = _get_db()
                        sess = conn.execute(
                            "SELECT id, type, status, cost_usd, started_at, finished_at FROM sessions WHERE repo=? AND pr=? ORDER BY created_at DESC LIMIT 10",
                            (repo, pr_num),
                        ).fetchall()
                        pj = conn.execute(
                            "SELECT id, type, signal, status, session_id, created_at FROM jobs WHERE repo=? AND pr=? AND status IN ('queued','running')",
                            (repo, pr_num),
                        ).fetchall()
                        conn.close()
                    pr_copy["sessions"] = [dict(s) for s in sess]
                    pr_copy["pending_jobs"] = [dict(j) for j in pj]
                    _json_resp(self, 200, pr_copy)
                else:
                    _json_resp(self, 404, {"error": "PR not found"})
            else:
                _json_resp(self, 400, {"error": "use /api/pr/{owner}/{repo}/{number}"})

        elif path == "/api/queue":
            _json_resp(self, 200, get_queue_stats())

        elif path == "/api/crons":
            _json_resp(self, 200, list_crons())

        elif path.startswith("/api/crons/") and path.endswith("/logs"):
            cron_name = path.split("/")[3]
            _json_resp(self, 200, list_cron_logs(cron_name))

        elif path == "/api/cron-log":
            log_path = qs.get("path", [""])[0]
            if not log_path:
                _json_resp(self, 400, {"error": "path parameter required"})
            else:
                content = read_cron_log(log_path)
                if content is not None:
                    _json_resp(self, 200, {"path": log_path, "content": content})
                else:
                    _json_resp(self, 404, {"error": "log not found"})

        elif path == "/api/watches":
            _json_resp(self, 200, list_watches())

        elif path == "/api/babysit":
            _json_resp(self, 200, list_babysit_prs())

        elif path == "/api/gateway":
            watches = list_watches()
            babysit = list_babysit_prs()
            with _pause_lock:
                paused = _PAUSED
            with _registry_lock:
                n_listeners = len(_listeners)
                n_prs = len(_pr_state)
            _json_resp(self, 200, {
                "watches": watches,
                "babysit_prs": babysit,
                "settings": {
                    "paused": paused,
                    "coalesce_window": _COALESCE_WINDOW_S,
                    "poll_interval": POLL_INTERVAL,
                },
                "health": {
                    "status": "ok",
                    "listeners": n_listeners,
                    "prs": n_prs,
                    "babysitting": len(babysit),
                },
            })

        elif path == "/api/history":
            _json_resp(self, 200, _get_history(
                limit=int(qs.get("limit", ["100"])[0]),
                offset=int(qs.get("offset", ["0"])[0]),
            ))

        elif path == "/api/prompts":
            with _prompts_lock:
                _json_resp(self, 200, dict(_prompts))

        elif path == "/api/rules":
            with _rules_lock:
                _json_resp(self, 200, list(_rules))

        elif path == "/api/actions":
            with _actions_lock:
                _json_resp(self, 200, list(_actions))

        elif path == "/api/dispatch-rules":
            with _dispatch_rules_lock:
                _json_resp(self, 200, list(_dispatch_rules))

        elif path == "/api/project-pause":
            # Derive pause state from listener pauses
            paused = {}
            with _registry_lock:
                for lkey, entry in _listeners.items():
                    if entry.get("pr", 0) == 0 and entry.get("paused"):
                        paused[entry["repo"]] = True
            _json_resp(self, 200, paused)

        elif path == "/api/skills":
            _json_resp(self, 200, {
                "forgebot": list_forgebot_skills(),
                "projects": {
                    p["name"]: list_project_skills(p["name"])
                    for p in _projects
                },
            })

        elif path.startswith("/api/skills/") and path.count("/") == 3:
            parts = path.split("/")
            project_name = parts[3]
            _json_resp(self, 200, list_project_skills(project_name))

        elif path == "/api/skill/file":
            file_path = qs.get("path", [""])[0]
            if not file_path:
                _json_resp(self, 400, {"error": "path parameter required"})
            else:
                content = read_skill_file(file_path)
                if content is not None:
                    _json_resp(self, 200, {"path": file_path, "content": content})
                else:
                    _json_resp(self, 404, {"error": "file not found"})

        elif path == "/api/worktrees":
            with _worktrees_lock:
                project_wts = dict(_worktrees)
            managed = list_managed_worktrees()
            _json_resp(self, 200, {
                "projects": project_wts,
                "managed": managed,
                "last_cleanup": _last_worktree_cleanup,
                "last_cleanup_removed": _last_worktree_cleanup_removed,
            })

        elif path.startswith("/api/state/"):
            state_name = path.split("/")[-1]
            if not re.match(r"^[a-zA-Z0-9_-]+$", state_name):
                _json_resp(self, 400, {"error": "invalid state name"})
            else:
                state_path = SCRIPTS_DIR / f"forgebot-{state_name}-state.json"
                if state_path.is_file():
                    try:
                        data = json.loads(state_path.read_text())
                        if state_name == "jira" and "triaged_issues" in data:
                            job_ids = [e.get("job_id") for e in data["triaged_issues"].values() if e.get("job_id")]
                            if job_ids:
                                placeholders = ",".join("?" * len(job_ids))
                                with _db_lock:
                                    conn = _get_db()
                                    rows = conn.execute(
                                        f"SELECT j.id, j.status, j.session_id, s.cost_usd, s.stop_reason FROM jobs j LEFT JOIN sessions s ON j.session_id = s.id WHERE j.id IN ({placeholders})",
                                        job_ids,
                                    ).fetchall()
                                    conn.close()
                                job_info = {r["id"]: dict(r) for r in rows}
                                # Also fetch PR numbers from sessions for jobs that created PRs
                                session_ids = [r["session_id"] for r in rows if r["session_id"]]
                                session_prs = {}
                                if session_ids:
                                    with _db_lock:
                                        conn2 = _get_db()
                                        for sid in session_ids:
                                            sr = conn2.execute(
                                                "SELECT repo, pr FROM sessions WHERE id=? AND pr > 0",
                                                (sid,),
                                            ).fetchone()
                                            if sr:
                                                session_prs[sid] = sr
                                        conn2.close()
                                for entry in data["triaged_issues"].values():
                                    jid = entry.get("job_id")
                                    if jid and jid in job_info:
                                        entry["job_status"] = job_info[jid]["status"]
                                        entry["session_id"] = job_info[jid]["session_id"]
                                        entry["job_cost"] = job_info[jid]["cost_usd"]
                                        entry["stop_reason"] = job_info[jid]["stop_reason"]
                                        # Backfill pr_url from session if not set
                                        if not entry.get("pr_url") and not entry.get("resolved_pr"):
                                            sid = job_info[jid].get("session_id")
                                            if sid and sid in session_prs:
                                                sr = session_prs[sid]
                                                entry["pr_url"] = f"https://github.com/{sr['repo']}/pull/{sr['pr']}"
                        _json_resp(self, 200, data)
                    except Exception:
                        _json_resp(self, 500, {"error": "invalid JSON in state file"})
                else:
                    _json_resp(self, 200, {})

        elif path == "/api/files":
            root_dir = qs.get("dir", [""])[0]
            if not root_dir:
                _json_resp(self, 200, {
                    "scripts": list_files("scripts"),
                    "claude": list_files("claude"),
                })
            else:
                _json_resp(self, 200, list_files(root_dir))

        elif path == "/api/files/content":
            file_path = qs.get("path", [""])[0]
            if not file_path:
                _json_resp(self, 400, {"error": "path parameter required"})
            else:
                content = read_file_content(file_path)
                if content is not None:
                    _json_resp(self, 200, {"path": file_path, "content": content})
                else:
                    _json_resp(self, 404, {"error": "file not found"})

        elif path == "/api/notifications":
            _sse_resp(self, "__all__")

        elif path == "/api/models":
            with _models_lock:
                _json_resp(self, 200, list(_models))

        elif path == "/api/env":
            _json_resp(self, 200, {
                "content": _ENV_FILE.read_text() if _ENV_FILE.is_file() else "",
            })

        elif path == "/health":
            _json_resp(self, 200, {
                "status": "ok",
                "running_workers": _running_workers,
                "max_workers": MAX_WORKERS,
            })

        else:
            _json_resp(self, 404, {"error": "not found"})

    def do_POST(self):
        global _PAUSED
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")

        if path == "/api/sessions":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            prompt = body.get("prompt", "").strip()
            if not prompt:
                _json_resp(self, 400, {"error": "prompt is required"})
                return
            session_id = create_session(
                prompt=prompt,
                session_type=body.get("type", "manual"),
                repo=body.get("repo", ""),
                pr=int(body.get("pr", 0)),
                branch=body.get("branch", ""),
                worktree=body.get("worktree", ""),
                model=body.get("model", ""),
            )
            start_session(session_id)
            _json_resp(self, 201, {"ok": True, "session_id": session_id})

        elif path.startswith("/api/sessions/") and path.endswith("/send"):
            sid = path.split("/")[3]
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            message = body.get("message", "").strip()
            if not message:
                _json_resp(self, 400, {"error": "message is required"})
                return
            session = get_session(sid)
            if not session:
                _json_resp(self, 404, {"error": "session not found"})
                return
            if session["status"] not in ("done", "error", "killed", "budget"):
                _json_resp(self, 400, {"error": f"session still {session['status']}"})
                return
            claude_sid = session.get("claude_session_id", "")
            if not claude_sid:
                _json_resp(self, 400, {"error": "no claude session ID — session may not have finished yet"})
                return
            override_model = body.get("model", "").strip()
            resume_session(sid, message, model=override_model)
            start_session(sid)
            _json_resp(self, 200, {"ok": True, "session_id": sid})

        elif path.startswith("/api/sessions/") and path.endswith("/kill"):
            sid = path.split("/")[3]
            ok = kill_session(sid)
            _json_resp(self, 200 if ok else 404,
                       {"ok": ok, "message": "killed" if ok else "not found or not running"})

        elif path.startswith("/api/sessions/") and path.endswith("/resume"):
            sid = path.split("/")[3]
            session = get_session(sid)
            if not session:
                _json_resp(self, 404, {"error": "session not found"})
                return
            if session["status"] not in ("done", "error", "killed", "budget"):
                _json_resp(self, 400, {"error": f"cannot resume: status={session['status']}"})
                return
            body = _read_body(self) or {}
            new_prompt = body.get("prompt", "Continue where you left off.")
            override_model = body.get("model", "").strip()
            resume_session(sid, new_prompt, model=override_model)
            start_session(sid)
            _json_resp(self, 200, {"ok": True, "session_id": sid})

        elif path == "/api/babysit":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            repo = body.get("repo", "").strip()
            pr = int(body.get("pr", 0))
            branch = body.get("branch", "")
            if not repo or not pr:
                _json_resp(self, 400, {"error": "repo and pr are required"})
                return
            ok, msg = add_babysit(repo, pr, branch)
            _json_resp(self, 200 if ok else 400, {"ok": ok, "message": msg})
            if ok:
                def _babysit_initial_dispatch(r, p):
                    pr_data = _get_pr_data(r, p)
                    if not pr_data:
                        return
                    signals = _synthesize_signals(pr_data)
                    if signals:
                        prkey = _pr_key(r, p)
                        _dispatch_signals(prkey, signals)
                threading.Thread(
                    target=_babysit_initial_dispatch, args=(repo, pr),
                    daemon=True, name=f"babysit-init-{repo}/{pr}",
                ).start()

        elif path == "/api/babysit/stop":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            repo = body.get("repo", "").strip()
            pr = int(body.get("pr", 0))
            if not repo or not pr:
                _json_resp(self, 400, {"error": "repo and pr are required"})
                return
            ok, msg = remove_babysit(repo, pr)
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/triage/redispatch":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            key = body.get("key", "").strip()
            if not key:
                _json_resp(self, 400, {"error": "key is required"})
                return
            try:
                state = json.loads(JIRA_STATE_FILE.read_text())
                triaged = state.get("triaged_issues", {})
                if key not in triaged:
                    _json_resp(self, 404, {"error": f"Issue {key} not found"})
                    return
                triaged[key]["dispatched"] = False
                triaged[key].pop("dispatched_at", None)
                JIRA_STATE_FILE.write_text(json.dumps(state, indent=2))
                log.info("Triage redispatch: reset %s, triggering fix dispatch", key)
                threading.Thread(target=_dispatch_triage_fixes, daemon=True,
                                 name="triage-redispatch").start()
                _json_resp(self, 200, {"ok": True, "message": f"Redispatching {key}"})
            except Exception as e:
                _json_resp(self, 500, {"error": str(e)})

        elif path == "/api/triage/reconcile":
            cron_cmd = None
            try:
                crons = json.loads((SCRIPTS_DIR / "forgebot-crons.json").read_text())
                for c in crons:
                    if "reconcile" in c.get("name", "").lower():
                        cron_cmd = c.get("command") or c.get("script")
                        break
            except Exception:
                pass
            if not cron_cmd:
                cron_cmd = f"python3 -I scripts/jira-reconcile.py --project CAMEL --state {JIRA_STATE_FILE}"
            log.info("Manual reconcile triggered")
            def _run_reconcile():
                try:
                    subprocess.run(cron_cmd, shell=True, cwd=str(SCRIPTS_DIR.parent), timeout=120)
                    log.info("Manual reconcile finished")
                    _sse_publish("__all__", "notification", {"type": "triage_updated"})
                except Exception as e:
                    log.error("Manual reconcile failed: %s", e)
            threading.Thread(target=_run_reconcile, daemon=True, name="manual-reconcile").start()
            _json_resp(self, 200, {"ok": True, "message": "Reconcile started"})

        elif path == "/api/triage/scan":
            triage_cmd = None
            try:
                crons = json.loads((SCRIPTS_DIR / "forgebot-crons.json").read_text())
                for c in crons:
                    if "triage" in c.get("name", "").lower() and "reconcile" not in c.get("name", "").lower():
                        triage_cmd = c.get("command") or c.get("script")
                        break
            except Exception:
                pass
            if not triage_cmd:
                _json_resp(self, 404, {"error": "No triage cron job found"})
                return
            log.info("Manual triage scan triggered: %s", triage_cmd)
            def _run_triage():
                try:
                    subprocess.run(triage_cmd, shell=True, cwd=str(SCRIPTS_DIR.parent), timeout=300)
                    log.info("Manual triage scan finished")
                    _sse_publish("__all__", "notification", {"type": "triage_updated"})
                    _dispatch_triage_fixes()
                except Exception as e:
                    log.error("Manual triage scan failed: %s", e)
            threading.Thread(target=_run_triage, daemon=True, name="manual-triage").start()
            _json_resp(self, 200, {"ok": True, "message": "Triage scan started"})

        elif path == "/api/webhook":
            # Inbound webhook from pr-gateway — creates a job for the signal
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            signal_name = body.get("signal", "")
            repo = body.get("repo", "")
            pr = int(body.get("pr", 0))
            branch = body.get("branch", "")
            job_type = SIGNAL_TO_JOB_TYPE.get(signal_name, "babysit")
            log.info("Inbound webhook: %s %s#%d → job type %s", signal_name, repo, pr, job_type)
            job_id = enqueue_job(
                job_type=job_type,
                repo=repo,
                pr=pr,
                branch=branch,
                worktree=body.get("worktree", ""),
                signal_name=signal_name,
                meta=body.get("meta"),
            )
            _sse_publish("__all__", "notification", {
                "type": "signal_received",
                "signal": signal_name,
                "repo": repo,
                "pr": pr,
                "job_id": job_id,
            })
            _json_resp(self, 201, {"ok": True, "job_id": job_id, "type": job_type})

        elif path == "/api/projects":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array of projects"})
                return
            global _projects
            with _projects_lock:
                old_repos = {r for p in _projects for r in p.get("repos", [])}
                _projects = body
                _save_projects()
                new_repos = {r for p in _projects for r in p.get("repos", [])}
            # Sync listeners: register new repos, remove old ones
            added = new_repos - old_repos
            removed = old_repos - new_repos
            for repo in added:
                existing = [w for w in list_watches() if w["repo"] == repo and w["pr"] == 0 and w["route"] == "forgebot"]
                if not existing:
                    add_watch({"repo": repo, "pr": 0, "route": "forgebot",
                               "signals": ["*"]})
                    log.info("Auto-registered listener for new repo %s", repo)
            for repo in removed:
                remove_watch(repo, 0, "forgebot")
                log.info("Auto-removed listener for dropped repo %s", repo)
            _json_resp(self, 200, {"ok": True, "projects": len(_projects),
                                    "listeners_added": list(added),
                                    "listeners_removed": list(removed)})

        elif path == "/api/gateway/remove":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            repo = body.get("repo", "")
            pr = int(body.get("pr", 0))
            route = body.get("route", "forgebot")
            ok, msg = remove_watch(repo, pr, route)
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path.startswith("/api/pr/") and path.endswith("/draft"):
            parts = path.split("/")
            if len(parts) >= 7:
                repo = f"{parts[3]}/{parts[4]}"
                pr_num = int(parts[5])
                body = _read_body(self)
                if body is None:
                    _json_resp(self, 400, {"error": "invalid JSON"})
                    return
                draft = body.get("draft", True)
                mutation = "convertPullRequestToDraft" if draft else "markPullRequestAsReady"
                pr_data = _get_pr_data(repo, pr_num)
                if not pr_data:
                    _json_resp(self, 404, {"error": "PR not found in cache"})
                    return
                node_id = pr_data.get("node_id", "")
                if not node_id:
                    _json_resp(self, 400, {"error": "PR node_id not available"})
                    return
                cmd = ["gh", "api", "graphql", "-f",
                       f'query=mutation {{ {mutation}(input: {{pullRequestId: "{node_id}"}}) {{ clientMutationId }} }}']
                try:
                    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
                    if result.returncode != 0:
                        _json_resp(self, 500, {"error": f"GitHub API error: {result.stderr.strip()}"})
                        return
                    _update_pr_field(repo, pr_num, "draft", draft)
                    _json_resp(self, 200, {"ok": True, "draft": draft})
                except Exception as e:
                    _json_resp(self, 500, {"error": str(e)})
            else:
                _json_resp(self, 400, {"error": "use /api/pr/{owner}/{repo}/{number}/draft"})

        elif path.startswith("/api/pr/") and path.endswith("/refresh"):
            parts = path.split("/")
            if len(parts) >= 6:
                repo = f"{parts[3]}/{parts[4]}"
                fetch_prs(repo, force=True)
                _json_resp(self, 200, {"ok": True})
            else:
                _json_resp(self, 400, {"error": "use /api/pr/{owner}/{repo}/refresh"})

        elif path == "/api/prompts":
            body = _read_body(self)
            if body is None or not isinstance(body, dict):
                _json_resp(self, 400, {"error": "body must be a JSON object"})
                return
            with _prompts_lock:
                global _prompts
                _prompts.update(body)
                _save_prompts()
            _json_resp(self, 200, {"ok": True, "prompts": len(_prompts)})

        elif path == "/api/rules":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array of rules"})
                return
            with _rules_lock:
                global _rules
                _rules = body
                _save_rules()
            _json_resp(self, 200, {"ok": True, "rules": len(_rules)})

        elif path == "/api/actions":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array of actions"})
                return
            with _actions_lock:
                global _actions
                _actions = body
                _save_actions()
            _json_resp(self, 200, {"ok": True, "actions": len(_actions)})

        elif path == "/api/dispatch-rules":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array"})
                return
            for rule in body:
                if not rule.get("id"):
                    rule["id"] = f"rule-{uuid.uuid4().hex[:8]}"
            with _dispatch_rules_lock:
                global _dispatch_rules
                _dispatch_rules = body
                _save_dispatch_rules()
            _json_resp(self, 200, {"ok": True, "rules": len(_dispatch_rules)})

        elif path == "/api/project-pause":
            # Deprecated — use /api/watch/pause and /api/watch/resume instead
            _json_resp(self, 410, {"error": "use /api/watch/pause and /api/watch/resume"})

        elif path == "/api/skill/file":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            file_path = body.get("path", "")
            content = body.get("content", "")
            if not file_path:
                _json_resp(self, 400, {"error": "path is required"})
                return
            ok = write_skill_file(file_path, content)
            _json_resp(self, 200 if ok else 400,
                       {"ok": ok, "message": "saved" if ok else "invalid path"})

        elif path == "/api/skills/forgebot":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            name = body.get("name", "").strip()
            content = body.get("content", "")
            if not name:
                _json_resp(self, 400, {"error": "name is required"})
                return
            FORGEBOT_SKILLS_DIR.mkdir(parents=True, exist_ok=True)
            path_out = FORGEBOT_SKILLS_DIR / f"{name}.md"
            path_out.write_text(content)
            _json_resp(self, 200, {"ok": True, "path": str(path_out)})

        elif path == "/api/skills/forgebot/delete":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            name = body.get("name", "").strip()
            path_del = FORGEBOT_SKILLS_DIR / f"{name}.md"
            if path_del.exists():
                path_del.unlink()
                _json_resp(self, 200, {"ok": True})
            else:
                _json_resp(self, 404, {"error": "not found"})

        elif path == "/api/worktrees":
            body = _read_body(self)
            if body is None or not isinstance(body, dict):
                _json_resp(self, 400, {"error": "body must be a JSON object"})
                return
            with _worktrees_lock:
                global _worktrees
                _worktrees.update(body)
                _save_worktrees()
            _json_resp(self, 200, {"ok": True})

        elif path == "/api/worktrees/remove":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            wt_id = body.get("id")
            if not wt_id:
                _json_resp(self, 400, {"error": "id required"})
                return
            with _db_lock:
                conn = _get_db()
                row = conn.execute(
                    "SELECT id, path, main_worktree FROM managed_worktrees WHERE id=?",
                    (wt_id,),
                ).fetchone()
                conn.close()
            if not row:
                _json_resp(self, 404, {"error": "worktree not found"})
                return
            ok = _remove_managed_worktree(row["id"], row["path"], row["main_worktree"])
            _json_resp(self, 200, {"ok": ok})

        elif path == "/api/worktrees/cleanup":
            global _last_worktree_cleanup, _last_worktree_cleanup_removed
            body = _read_body(self) or {}
            removed = _cleanup_stale_worktrees(body.get("max_age_hours", 0))
            _last_worktree_cleanup = time.time()
            _last_worktree_cleanup_removed = removed
            _json_resp(self, 200, {"removed": removed})

        elif path == "/api/files/content":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = write_file_content(body.get("path", ""), body.get("content", ""))
            _json_resp(self, 200 if ok else 400,
                       {"ok": ok, "message": "saved" if ok else "invalid path"})

        elif path == "/api/files/create":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = create_file_or_dir(body.get("path", ""), body.get("type", "file"))
            _json_resp(self, 200 if ok else 400,
                       {"ok": ok, "message": "created" if ok else "invalid path or already exists"})

        elif path == "/api/files/delete":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = delete_file_or_dir(body.get("path", ""))
            _json_resp(self, 200 if ok else 404,
                       {"ok": ok, "message": "deleted" if ok else "not found or invalid path"})

        elif path == "/api/files/rename":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = rename_file(body.get("old_path", ""), body.get("new_path", ""))
            _json_resp(self, 200 if ok else 400,
                       {"ok": ok, "message": "renamed" if ok else "invalid paths or target exists"})

        elif path == "/api/jobs":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            signal_name = body.get("signal", "")
            job_type = body.get("type", SIGNAL_TO_JOB_TYPE.get(signal_name, "babysit"))
            job_id = enqueue_job(
                job_type=job_type,
                repo=body.get("repo", ""),
                pr=int(body.get("pr", 0)),
                branch=body.get("branch", ""),
                worktree=body.get("worktree", ""),
                signal_name=signal_name,
                prompt=body.get("prompt", ""),
                meta=body.get("meta"),
            )
            _json_resp(self, 201, {"ok": True, "job_id": job_id})

        elif path == "/api/jobs/cancel":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            job_id = int(body.get("job_id", 0))
            if not job_id:
                _json_resp(self, 400, {"error": "job_id is required"})
                return
            with _db_lock:
                conn = _get_db()
                row = conn.execute("SELECT status, session_id FROM jobs WHERE id=?", (job_id,)).fetchone()
                if not row:
                    conn.close()
                    _json_resp(self, 404, {"error": f"Job #{job_id} not found"})
                    return
                if row["status"] not in ("queued", "running"):
                    conn.close()
                    _json_resp(self, 400, {"error": f"Job #{job_id} is {row['status']}, cannot cancel"})
                    return
                conn.execute(
                    "UPDATE jobs SET status='cancelled', finished_at=? WHERE id=?",
                    (time.time(), job_id),
                )
                conn.commit()
                conn.close()
            if row["status"] == "running" and row["session_id"]:
                kill_session(row["session_id"])
            log.info("Job #%d cancelled", job_id)
            _sse_publish("__all__", "notification", {"type": "job_cancelled", "job_id": job_id})
            _json_resp(self, 200, {"ok": True, "message": f"Job #{job_id} cancelled"})

        elif path == "/api/crons":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = add_cron(body)
            _json_resp(self, 200 if ok else 400, {"ok": ok, "message": msg})

        elif path == "/api/crons/delete":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = remove_cron(body.get("name", ""))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/crons/toggle":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = toggle_cron(body.get("name", ""), body.get("enabled", True))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/crons/trigger":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = _trigger_cron(body.get("name", ""))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/crons/kill":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = kill_cron(body.get("name", ""))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/watch":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = add_watch(body)
            _json_resp(self, 200 if ok else 400, {"ok": ok, "message": msg})

        elif path == "/api/watch/pause":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = pause_watch(
                body.get("repo", ""), int(body.get("pr", 0)),
                body.get("route", "forgebot"))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/watch/resume":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = resume_watch(
                body.get("repo", ""), int(body.get("pr", 0)),
                body.get("route", "forgebot"))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/watch/project":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            project_name = body.get("project", "").strip()
            with _projects_lock:
                proj = next((p for p in _projects if p["name"] == project_name), None)
            if not proj:
                _json_resp(self, 404, {"error": f"project '{project_name}' not found"})
                return
            signals = body.get("signals", ["REVIEW_REQUESTED", "CI_GREEN", "LABELED"])
            results = []
            for repo in proj.get("repos", []):
                ok, msg = add_watch({
                    "repo": repo, "pr": 0, "route": "forgebot",
                    "signals": signals,
                })
                results.append({"repo": repo, "ok": ok, "message": msg})
            _json_resp(self, 200, {"ok": True, "results": results})

        elif path == "/api/watch/project/stop":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            project_name = body.get("project", "").strip()
            with _projects_lock:
                proj = next((p for p in _projects if p["name"] == project_name), None)
            if not proj:
                _json_resp(self, 404, {"error": f"project '{project_name}' not found"})
                return
            results = []
            for repo in proj.get("repos", []):
                ok, msg = remove_watch(repo, 0, "forgebot")
                results.append({"repo": repo, "ok": ok, "message": msg})
            _json_resp(self, 200, {"ok": True, "results": results})

        elif path == "/api/fire":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            repo = body.get("repo", "").strip()
            pr_raw = body.get("pr")
            sig = body.get("signal", "").strip().upper()
            if not repo or pr_raw is None or not sig:
                _json_resp(self, 400, {"error": "repo, pr and signal are required"})
                return
            try:
                pr_num = int(pr_raw)
            except (TypeError, ValueError):
                _json_resp(self, 400, {"error": "pr must be an integer"})
                return
            if sig not in ALL_SIGNALS:
                _json_resp(self, 400, {"error": f"Unknown signal '{sig}'. Valid: {sorted(ALL_SIGNALS)}"})
                return
            prkey = _pr_key(repo, pr_num)
            listeners = _get_listeners_for_pr(prkey)
            if not listeners:
                _json_resp(self, 404, {"error": f"No listeners for {prkey}"})
                return
            log.info("Manual /fire: %s → %s", sig, prkey)
            _dispatch_signals(prkey, [sig])
            _json_resp(self, 200, {
                "ok": True,
                "message": f"Fired {sig} → {prkey} ({len(listeners)} listener(s))",
            })

        elif path == "/api/pause":
            with _pause_lock:
                _PAUSED = True
            log.info("Gateway PAUSED — polling and dispatch suspended")
            _json_resp(self, 200, {"ok": True, "paused": True,
                                   "message": "Gateway paused — signals will be buffered"})

        elif path == "/api/resume":
            with _pause_lock:
                _PAUSED = False
            log.info("Gateway RESUMED — flushing buffered signals")
            _resume_dispatch()
            _try_dispatch_next_job()
            _json_resp(self, 200, {"ok": True, "paused": False,
                                   "message": "Gateway resumed — buffered signals dispatched"})

        elif path == "/api/settings":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            global MAX_WORKERS, _COALESCE_WINDOW_S, POLL_INTERVAL
            if "max_workers" in body:
                MAX_WORKERS = max(1, int(body["max_workers"]))
            if "coalesce_window" in body:
                _COALESCE_WINDOW_S = max(1, int(body["coalesce_window"]))
            if "poll_interval" in body:
                POLL_INTERVAL = max(5, int(body["poll_interval"]))
            log.info("Settings updated: workers=%d coalesce=%ds poll=%ds",
                     MAX_WORKERS, _COALESCE_WINDOW_S, POLL_INTERVAL)
            _json_resp(self, 200, {"ok": True})

        elif path == "/api/env":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            content = body.get("content", "")
            _ENV_FILE.write_text(content)
            log.info("Updated .env file (%d bytes)", len(content))
            _json_resp(self, 200, {"ok": True})

        elif path == "/api/shutdown":
            active = len(_active_sessions)
            with _running_crons_lock:
                crons = len(_running_crons)
            _json_resp(self, 200, {
                "ok": True,
                "message": f"Shutting down (waiting for {active} session(s), {crons} cron(s))",
                "active_sessions": active,
                "running_crons": crons,
            })
            threading.Thread(target=_graceful_shutdown, args=(self.server,),
                             daemon=True, name="shutdown").start()

        elif path == "/api/models":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array"})
                return
            with _models_lock:
                global _models
                _models = body
                _save_models()
            _json_resp(self, 200, {"ok": True})

        elif path == "/api/models/test":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            model_id = body.get("model", "")
            if not model_id:
                _json_resp(self, 400, {"error": "model is required"})
                return
            result = test_model(model_id)
            _json_resp(self, 200, result)

        elif path == "/api/repo-secret":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            repo = body.get("repo", "").strip()
            secret = body.get("secret", "").strip()
            if not repo or not secret:
                _json_resp(self, 400, {"error": "repo and secret are required"})
                return
            set_repo_secret(repo, secret)
            log.info("Set webhook secret for %s", repo)
            _json_resp(self, 200, {"ok": True, "message": f"Secret set for {repo}"})

        else:
            _json_resp(self, 404, {"error": "not found"})

    def do_DELETE(self):
        path = urlparse(self.path).path.rstrip("/")
        parsed = _parse_watch_path(path)
        if not parsed:
            _json_resp(self, 404, {"error": "not found"})
            return
        repo, pr, route = parsed
        ok, msg = remove_watch(repo, pr, route)
        _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})


# ---------------------------------------------------------------------------
# Web UI
# ---------------------------------------------------------------------------

_UI_FILE = SCRIPTS_DIR / "forgebot-ui.html"
_ui_cache: tuple[float, str] = (0.0, "")
_ui_lock = threading.Lock()


def render_ui() -> str:
    with _ui_lock:
        return _reload_ui_if_changed() or "<h1>forgebot-ui.html not found</h1>"


def _reload_ui_if_changed() -> str | None:
    global _ui_cache
    try:
        mtime = _UI_FILE.stat().st_mtime
    except FileNotFoundError:
        return None
    if mtime != _ui_cache[0]:
        html = _UI_FILE.read_text(encoding="utf-8")
        prev_mtime = _ui_cache[0]
        _ui_cache = (mtime, html)
        if prev_mtime > 0:
            log.info("UI file changed — notifying browsers")
            _sse_publish("__all__", "reload", {})
    return _ui_cache[1]


def _ui_watcher() -> None:
    """Background thread: watch forgebot-ui.html for changes."""
    while not _shutting_down:
        time.sleep(2)
        with _ui_lock:
            _reload_ui_if_changed()


_RENDER_UI_PLACEHOLDER = ""  # UI extracted to forgebot-ui.html



# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

_shutting_down = False
_shutdown_event = threading.Event()
SHUTDOWN_TIMEOUT = 300  # max seconds to wait for running sessions


def _graceful_shutdown(server):
    """Graceful shutdown: pause, drain sessions, exit."""
    global _shutting_down, _PAUSED

    if _shutting_down:
        return
    _shutting_down = True

    log.info("Graceful shutdown initiated")

    # 1. Pause all listeners (stop dispatching new work)
    with _pause_lock:
        _PAUSED = True
    log.info("Shutdown: paused all listeners")

    # 2. Stop accepting new HTTP requests
    threading.Thread(target=server.shutdown, daemon=True).start()
    log.info("Shutdown: HTTP server stopping")

    # 3. Wait for running sessions to finish
    deadline = time.time() + SHUTDOWN_TIMEOUT
    while time.time() < deadline:
        with _worker_lock:
            workers = _running_workers
        with _sessions_lock:
            active_ids = list(_active_sessions.keys())
            active_states = {k: v for k, v in _active_sessions.items()}
        with _running_crons_lock:
            crons = len(_running_crons)
        # Reap sessions whose subprocess has already exited
        for sid, state in active_states.items():
            proc = state.get("proc")
            if proc and proc.poll() is not None:
                log.warning("Shutdown: session %s process already exited (rc=%d), reaping",
                            sid[:8], proc.returncode)
                _finish_session(sid, "done" if proc.returncode == 0 else "error",
                                exit_code=proc.returncode)
        active = len(_active_sessions)
        if workers == 0 and active == 0 and crons == 0:
            break
        remaining = int(deadline - time.time())
        log.info("Shutdown: waiting for %d session(s), %d cron(s) (%ds left)",
                 active, crons, remaining)
        time.sleep(5)

    # 4. Log final state
    with _worker_lock:
        workers = _running_workers
    active = len(_active_sessions)
    if active > 0:
        log.warning("Shutdown: %d session(s) still running after timeout, exiting anyway", active)
    else:
        log.info("Shutdown: all sessions finished")

    # 5. Save state
    save_registry()
    _save_crons()
    log.info("Shutdown: state saved")

    _shutdown_event.set()


def main() -> None:
    log.info("ForgeBot starting on http://%s:%d (workers=%d)",
             BIND, PORT, MAX_WORKERS)
    PID_FILE.write_text(str(os.getpid()))
    init_db()
    _load_actions()
    _load_rules()
    _load_dispatch_rules()
    _load_prompts()
    _load_projects()
    _load_worktrees()
    _load_crons()
    _load_models()
    load_registry()
    _load_secrets_from_env()
    _load_pr_cache()

    # PR cache poller — ETag-based, runs continuously
    def _pr_cache_poller():
        """Poll all project repos for PR changes using ETag. First pass uses ETag if cache exists."""
        all_repos = []
        for proj in _projects:
            for repo in proj.get("repos", []):
                if repo not in all_repos:
                    all_repos.append(repo)
        has_cache = bool(_pr_cache)
        if has_cache:
            log.info("PR cache: refreshing %d repos (from persisted cache)", len(all_repos))
        else:
            log.info("PR cache: warming %d repos (no persisted cache)", len(all_repos))
        for repo in all_repos:
            if _shutting_down:
                return
            try:
                if has_cache:
                    _fetch_prs_bg(repo)
                else:
                    _fetch_prs_full(repo)
            except Exception as e:
                log.warning("Cache warm failed for %s: %s", repo, e)
            time.sleep(1 if has_cache else 3)
        log.info("PR cache warmed for %d repos", len(all_repos))
        if not _shutting_down:
            try:
                _startup_reconcile()
            except Exception as e:
                log.error("Startup reconciliation failed: %s", e, exc_info=True)
        while not _shutting_down:
            time.sleep(120)
            for repo in all_repos:
                if _shutting_down:
                    return
                try:
                    _fetch_prs_bg(repo)
                except Exception as e:
                    log.warning("PR poll failed for %s: %s", repo, e)
                time.sleep(2)
    threading.Thread(target=_pr_cache_poller, daemon=True, name="pr-cache-poller").start()

    # Dispatch any queued jobs from a previous run
    _try_dispatch_next_job()

    # Dispatch fix jobs for undispatched ACTIONABLE triage results
    _dispatch_triage_fixes()

    # Start embedded gateway threads
    threading.Thread(target=poller_loop, name="poller", daemon=True).start()
    # Disabled: poller handles all event detection
    # threading.Thread(target=gh_webhook_server, name="gh-webhook", daemon=True).start()
    threading.Thread(target=cron_scheduler, name="cron-scheduler", daemon=True).start()
    threading.Thread(target=_session_reaper, name="session-reaper", daemon=True).start()
    threading.Thread(target=_worktree_cleanup_loop, name="wt-cleanup", daemon=True).start()
    threading.Thread(target=_ui_watcher, name="ui-watcher", daemon=True).start()

    server = ThreadingHTTPServer((BIND, PORT), ForgebotHandler)
    log.info("ForgeBot ready — open http://localhost:%d", PORT)

    # Register signal handlers for graceful shutdown
    def _sig_handler(signum, frame):
        sig_name = signal.Signals(signum).name
        log.info("Received %s", sig_name)
        threading.Thread(target=_graceful_shutdown, args=(server,),
                         daemon=True, name="shutdown").start()

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    try:
        server.serve_forever()
    finally:
        _shutdown_event.wait(timeout=SHUTDOWN_TIMEOUT + 10)
        PID_FILE.unlink(missing_ok=True)
        log.info("ForgeBot stopped.")


if __name__ == "__main__":
    main()
