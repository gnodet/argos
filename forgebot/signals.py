"""Event history, watch registry, babysit tracking, signal dispatch & coalescing, startup reconciliation."""

import collections as _collections
import json
import re
import threading
import time
from typing import Optional

from .config import (
    _COALESCE_WINDOW_S, _PAUSED, _pause_lock, _pending_lock,
    ALL_SIGNALS, BOT_USER, REGISTRY_FILE, SIGNAL_TO_JOB_TYPE,
)
from .db import _db_lock, _get_db, _sse_publish, log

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
    """Create jobs for the coalesced signals."""
    repo = listener["repo"]
    pr = listener["pr"]
    branch = listener.get("branch", "")
    is_wildcard = listener.get("_wildcard", False) or pr == 0

    if is_wildcard:
        from .queue import _dispatch_by_rules
        _dispatch_by_rules(repo, pr, signals)
        return

    from .queue import enqueue_job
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


def _dispatch_signals(prkey: str, signals: list[str]) -> None:
    """Fan out detected signals to all matching listeners for this PR."""
    if not signals:
        return

    from .config import _PAUSED, _pause_lock, _COALESCE_WINDOW_S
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
        from .worktrees import _cleanup_pr_worktrees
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
    """After cache warm, evaluate dispatch rules against all open PRs."""
    from .queue import _dispatch_by_rules
    from .github import _pr_cache, _pr_cache_lock, _projects, _projects_lock

    from .config import _pending_lock as _pl  # noqa: already imported above

    with _db_lock:
        from .queue import _dispatch_rules, _dispatch_rules_lock
    with _dispatch_rules_lock:
        if not _dispatch_rules:
            log.info("Startup reconcile: no dispatch rules configured, skipping")
            return

    all_repos: set[str] = set()
    with _projects_lock:
        for proj in _projects:
            for repo in proj.get("repos", []):
                all_repos.add(repo)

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
