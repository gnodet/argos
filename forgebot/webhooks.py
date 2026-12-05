"""GitHub webhook handler, event-to-signal mapping, and webhook server."""

import hashlib
import hmac
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Optional
from urllib.parse import urlparse, unquote

from .config import BOT_USER, _BOT_WATERMARK, GH_BIND, GH_PORT, WEBHOOK_SECRET
from .db import log
from .github import _refresh_single_pr
from .signals import (
    _dispatch_signals, _pr_key, _pr_state, _record, _registry_lock,
    _update_pr_state,
)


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
