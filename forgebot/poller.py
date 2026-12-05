"""PR state polling and GitHub API helpers for the gateway."""

import json
import time
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from .config import BOT_USER, POLL_INTERVAL, _pause_lock, _PAUSED
from .db import log
from .github import _gh_token
from .signals import (
    _dispatch_signals, _get_pr_state_snapshot,
    _pr_has_direct_listeners, _pr_has_poll_listeners, _pr_key, _pr_state,
    _record, _registry_lock, _repos_with_poll_wildcard, _update_pr_state,
)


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
    return False, [], [], None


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
    from .config import _shutting_down
    log.info("Poller started (interval=%ds)", POLL_INTERVAL)
    _repo_disc: dict[str, dict] = {}
    DISCOVERY_INTERVAL = 120

    while not _shutting_down:
        from .config import _PAUSED, _pause_lock, _shutting_down as _sd
        if _sd:
            break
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
