"""HTTP API handler and UI serving."""

import collections
import json
import re
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import urlparse, parse_qs

import forgebot.config as cfg
from .config import (
    SCRIPTS_DIR, JIRA_STATE_FILE, _ENV_FILE,
    ALL_SIGNALS, SIGNAL_TO_JOB_TYPE, MAX_WORKERS, DEFAULT_MODEL, DEFAULT_MAX_TURNS,
    POLL_INTERVAL, _COALESCE_WINDOW_S, _pause_lock,
    FORGEBOT_SKILLS_DIR,
)
from .db import _repo_to_project, _sse_lock, _sse_subscribers, _sse_publish, get_costs, log
from .utils import db_conn

# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------


def _read_body(handler: BaseHTTPRequestHandler) -> dict | None:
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


def _static_resp(handler: BaseHTTPRequestHandler, code: int, content: str, content_type: str) -> None:
    body = content.encode()
    handler.send_response(code)
    handler.send_header("Content-Type", content_type)
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-cache")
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

    q: collections.deque = collections.deque()
    with _sse_lock:
        _sse_subscribers[session_id].append(q)

    try:
        keepalive_interval = 15
        last_keepalive = time.time()
        while True:
            if q:
                chunk = q.popleft()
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


# ---------------------------------------------------------------------------
# Web UI
# ---------------------------------------------------------------------------

_UI_FILES = {
    "html": SCRIPTS_DIR / "argos-ui.html",
    "css":  SCRIPTS_DIR / "argos-ui.css",
    "js":   SCRIPTS_DIR / "argos-ui.js",
}
_ui_cache: dict[str, tuple[float, str]] = {k: (0.0, "") for k in _UI_FILES}
_ui_lock = threading.Lock()


def render_ui() -> str:
    with _ui_lock:
        return _reload_ui_file("html") or "<h1>argos-ui.html not found</h1>"


def render_css() -> str:
    with _ui_lock:
        return _reload_ui_file("css") or ""


def render_js() -> str:
    with _ui_lock:
        return _reload_ui_file("js") or ""


def _reload_ui_file(key: str) -> str | None:
    fpath = _UI_FILES[key]
    try:
        mtime = fpath.stat().st_mtime
    except FileNotFoundError:
        return None
    cached_mtime, cached_content = _ui_cache[key]
    if mtime != cached_mtime:
        content = fpath.read_text(encoding="utf-8")
        _ui_cache[key] = (mtime, content)
        if cached_mtime > 0:
            log.info("UI file %s changed — notifying browsers", fpath.name)
            _sse_publish("__all__", "reload", {})
        return content
    return cached_content


def _ui_watcher() -> None:
    while not cfg._shutting_down:
        time.sleep(2)
        with _ui_lock:
            for key in _UI_FILES:
                _reload_ui_file(key)


# ---------------------------------------------------------------------------
# ForgebotHandler
# ---------------------------------------------------------------------------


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
        from . import signals, sessions, queue, crons, github, worktrees
        from .webhooks import _parse_watch_path

        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        qs = parse_qs(parsed.query)

        if path in ("", "/ui"):
            _html_resp(self, 200, render_ui())

        elif path == "/argos-ui.css":
            _static_resp(self, 200, render_css(), "text/css; charset=utf-8")

        elif path == "/argos-ui.js":
            _static_resp(self, 200, render_js(), "application/javascript; charset=utf-8")

        elif path == "/argos-icon.png":
            icon_path = SCRIPTS_DIR / "argos-icon.png"
            if icon_path.exists():
                data = icon_path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "public, max-age=86400")
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send_response(404); self.end_headers()

        elif path == "/api/sessions":
            result = sessions.list_sessions(
                limit=int(qs.get("limit", ["50"])[0]),
                offset=int(qs.get("offset", ["0"])[0]),
                status=qs.get("status", [""])[0],
                session_type=qs.get("type", [""])[0],
                project=qs.get("project", [""])[0],
            )
            _json_resp(self, 200, result)

        elif path.startswith("/api/sessions/") and path.endswith("/stream"):
            sid = path.split("/")[3]
            _sse_resp(self, sid)

        elif path.startswith("/api/sessions/") and path.endswith("/transcript"):
            sid = path.split("/")[3]
            since = int(qs.get("since", ["0"])[0])
            _json_resp(self, 200, sessions.get_transcript(sid, since))

        elif path.startswith("/api/sessions/"):
            sid = path.split("/")[3]
            session = sessions.get_session(sid)
            if session:
                session["transcript"] = sessions.get_transcript(sid)
                if session.get("type") != "manual":
                    project = _repo_to_project(session.get("repo", ""))
                    session["system_prompt"] = queue._get_system_prompt(project)
                _json_resp(self, 200, session)
            else:
                _json_resp(self, 404, {"error": "session not found"})

        elif path == "/api/jobs":
            result = queue.list_jobs(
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
                paused = cfg._PAUSED
            import os as _os
            _json_resp(self, 200, {
                "max_workers": MAX_WORKERS,
                "default_model": DEFAULT_MODEL,
                "default_max_turns": DEFAULT_MAX_TURNS,
                "running_workers": queue._running_workers,
                "paused": paused,
                "shutting_down": cfg._shutting_down,
                "coalesce_window": _COALESCE_WINDOW_S,
                "poll_interval": POLL_INTERVAL,
                "gh_user": _os.environ.get("FORGEBOT_GH_USER", "gnodet"),
            })

        elif path == "/api/projects":
            _json_resp(self, 200, github.get_all_projects_data())

        elif path.startswith("/api/projects/") and path.count("/") == 3:
            proj_name = path.split("/")[3]
            with github._projects_lock:
                proj = next((p for p in github._projects if p["name"] == proj_name), None)
            if not proj:
                _json_resp(self, 404, {"error": "project not found"})
            else:
                prs = []
                for repo in proj["repos"]:
                    for pr in github.fetch_prs(repo):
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
                    github._fetch_prs_full(repo)
                pr = github._get_pr_data(repo, pr_num)
                if pr:
                    pr_copy = dict(pr)
                    pr_copy["repo"] = repo
                    with db_conn() as conn:
                        sess = conn.execute(
                            "SELECT id, type, status, cost_usd, started_at, finished_at FROM sessions WHERE repo=? AND pr=? ORDER BY created_at DESC LIMIT 10",
                            (repo, pr_num),
                        ).fetchall()
                        pj = conn.execute(
                            "SELECT id, type, signal, status, session_id, created_at FROM jobs WHERE repo=? AND pr=? AND status IN ('queued','running')",
                            (repo, pr_num),
                        ).fetchall()
                    pr_copy["sessions"] = [dict(s) for s in sess]
                    pr_copy["pending_jobs"] = [dict(j) for j in pj]
                    _json_resp(self, 200, pr_copy)
                else:
                    _json_resp(self, 404, {"error": "PR not found"})
            else:
                _json_resp(self, 400, {"error": "use /api/pr/{owner}/{repo}/{number}"})

        elif path == "/api/queue":
            _json_resp(self, 200, queue.get_queue_stats())

        elif path == "/api/crons":
            _json_resp(self, 200, crons.list_crons())

        elif path.startswith("/api/crons/") and path.endswith("/logs"):
            cron_name = path.split("/")[3]
            _json_resp(self, 200, crons.list_cron_logs(cron_name))

        elif path == "/api/cron-log":
            log_path = qs.get("path", [""])[0]
            if not log_path:
                _json_resp(self, 400, {"error": "path parameter required"})
            else:
                content = crons.read_cron_log(log_path)
                if content is not None:
                    _json_resp(self, 200, {"path": log_path, "content": content})
                else:
                    _json_resp(self, 404, {"error": "log not found"})

        elif path == "/api/watches":
            _json_resp(self, 200, signals.list_watches())

        elif path == "/api/babysit":
            _json_resp(self, 200, signals.list_babysit_prs())

        elif path == "/api/gateway":
            watches = signals.list_watches()
            babysit = signals.list_babysit_prs()
            with _pause_lock:
                paused = cfg._PAUSED
            n_listeners, n_prs = signals.get_listener_stats()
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
            _json_resp(self, 200, signals._get_history(
                limit=int(qs.get("limit", ["100"])[0]),
                offset=int(qs.get("offset", ["0"])[0]),
            ))

        elif path == "/api/prompts":
            _json_resp(self, 200, queue.get_prompts())

        elif path == "/api/rules":
            _json_resp(self, 200, queue.get_rules())

        elif path == "/api/actions":
            _json_resp(self, 200, queue.get_actions())

        elif path == "/api/dispatch-rules":
            _json_resp(self, 200, queue.get_dispatch_rules())

        elif path == "/api/project-pause":
            paused = {r: True for r in signals.get_paused_repos()}
            _json_resp(self, 200, paused)

        elif path == "/api/skills":
            _json_resp(self, 200, {
                "forgebot": worktrees.list_forgebot_skills(),
                "projects": {
                    p["name"]: worktrees.list_project_skills(p["name"])
                    for p in github._projects
                },
            })

        elif path.startswith("/api/skills/") and path.count("/") == 3:
            parts = path.split("/")
            project_name = parts[3]
            _json_resp(self, 200, worktrees.list_project_skills(project_name))

        elif path == "/api/skill/file":
            file_path = qs.get("path", [""])[0]
            if not file_path:
                _json_resp(self, 400, {"error": "path parameter required"})
            else:
                content = worktrees.read_skill_file(file_path)
                if content is not None:
                    _json_resp(self, 200, {"path": file_path, "content": content})
                else:
                    _json_resp(self, 404, {"error": "file not found"})

        elif path == "/api/worktrees":
            project_wts = worktrees.get_project_worktrees()
            managed = worktrees.list_managed_worktrees()
            _json_resp(self, 200, {
                "projects": project_wts,
                "managed": managed,
                "last_cleanup": worktrees._last_worktree_cleanup,
                "last_cleanup_removed": worktrees._last_worktree_cleanup_removed,
            })

        elif path.startswith("/api/state/"):
            state_name = path.split("/")[-1]
            if not re.match(r"^[a-zA-Z0-9_-]+$", state_name):
                _json_resp(self, 400, {"error": "invalid state name"})
            else:
                state_path = SCRIPTS_DIR / f"argos-{state_name}-state.json"
                if state_path.is_file():
                    try:
                        data = json.loads(state_path.read_text())
                        if state_name == "jira" and "triaged_issues" in data:
                            job_ids = [e.get("job_id") for e in data["triaged_issues"].values() if e.get("job_id")]
                            if job_ids:
                                placeholders = ",".join("?" * len(job_ids))
                                with db_conn() as conn:
                                    rows = conn.execute(
                                        f"SELECT j.id, j.status, j.session_id, s.cost_usd, s.stop_reason FROM jobs j LEFT JOIN sessions s ON j.session_id = s.id WHERE j.id IN ({placeholders})",
                                        job_ids,
                                    ).fetchall()
                                job_info = {r["id"]: dict(r) for r in rows}
                                session_ids = [r["session_id"] for r in rows if r["session_id"]]
                                session_prs = {}
                                if session_ids:
                                    with db_conn() as conn:
                                        for sid in session_ids:
                                            sr = conn.execute(
                                                "SELECT repo, pr FROM sessions WHERE id=? AND pr > 0",
                                                (sid,),
                                            ).fetchone()
                                            if sr:
                                                session_prs[sid] = sr
                                for entry in data["triaged_issues"].values():
                                    jid = entry.get("job_id")
                                    if jid and jid in job_info:
                                        entry["job_status"] = job_info[jid]["status"]
                                        entry["session_id"] = job_info[jid]["session_id"]
                                        entry["job_cost"] = job_info[jid]["cost_usd"]
                                        entry["stop_reason"] = job_info[jid]["stop_reason"]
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
                    "scripts": worktrees.list_files("scripts"),
                    "claude": worktrees.list_files("claude"),
                })
            else:
                _json_resp(self, 200, worktrees.list_files(root_dir))

        elif path == "/api/files/content":
            file_path = qs.get("path", [""])[0]
            if not file_path:
                _json_resp(self, 400, {"error": "path parameter required"})
            else:
                content = worktrees.read_file_content(file_path)
                if content is not None:
                    _json_resp(self, 200, {"path": file_path, "content": content})
                else:
                    _json_resp(self, 404, {"error": "file not found"})

        elif path == "/api/notifications":
            _sse_resp(self, "__all__")

        elif path == "/api/models":
            _json_resp(self, 200, queue.get_models())

        elif path == "/api/env":
            _json_resp(self, 200, {
                "content": _ENV_FILE.read_text() if _ENV_FILE.is_file() else "",
            })

        elif path == "/api/issues/detail":
            qs = parse_qs(urlparse(self.path).query)
            repo = qs.get("repo", [""])[0]
            number = int(qs.get("number", ["0"])[0])
            if not repo or not number:
                _json_resp(self, 400, {"error": "repo and number required"})
            else:
                detail = github.fetch_issue_detail(repo, number)
                if detail is None:
                    _json_resp(self, 404, {"error": "Issue not found"})
                else:
                    _json_resp(self, 200, detail)

        elif path.startswith("/api/ref/"):
            # /api/ref/{owner}/{repo}/{number} — resolve PR-or-issue for tooltip
            ref_parts = path.split("/")
            if len(ref_parts) >= 6:
                ref_repo = f"{ref_parts[3]}/{ref_parts[4]}"
                ref_num = int(ref_parts[5])
                result = github.fetch_ref_tooltip(ref_repo, ref_num)
                if result is None:
                    _json_resp(self, 404, {"error": "Not found"})
                else:
                    _json_resp(self, 200, result)
            else:
                _json_resp(self, 400, {"error": "use /api/ref/{owner}/{repo}/{number}"})

        elif path == "/api/items":
            qs = parse_qs(urlparse(self.path).query)
            repo = qs.get("repo", [""])[0]
            item_type = qs.get("type", ["pr"])[0]  # 'pr' | 'issue'
            cursor = qs.get("cursor", [None])[0] or None
            limit = min(int(qs.get("limit", ["50"])[0]), 100)
            state_param = qs.get("state", ["OPEN"])[0].upper()
            label = qs.get("label", [""])[0]
            if not repo:
                _json_resp(self, 400, {"error": "repo required"})
            elif item_type not in ("pr", "issue"):
                _json_resp(self, 400, {"error": "type must be 'pr' or 'issue'"})
            else:
                if state_param == "ALL":
                    states = ["OPEN", "CLOSED"]
                elif state_param in ("OPEN", "CLOSED"):
                    states = [state_param]
                else:
                    states = ["OPEN"]
                result = github.fetch_items_page(
                    repo, item_type, cursor=cursor, limit=limit,
                    states=states, label=label,
                )
                _json_resp(self, 200, result)

        elif path == "/api/issues":
            qs = parse_qs(urlparse(self.path).query)
            repo = qs.get("repo", [""])[0]
            state_param = qs.get("state", ["open"])[0].upper()
            label = qs.get("label", [""])[0]
            limit = int(qs.get("limit", ["50"])[0])
            force = qs.get("fresh", ["0"])[0] == "1"
            # state_param: OPEN, CLOSED, or ALL (both)
            if state_param == "ALL":
                states = ["OPEN", "CLOSED"]
            elif state_param in ("OPEN", "CLOSED"):
                states = [state_param]
            else:
                states = ["OPEN"]
            if repo:
                issues = github.fetch_issues(repo, states=states, label=label,
                                              limit=limit, force=force)
                _json_resp(self, 200, {"repo": repo, "issues": issues})
            else:
                # Return issues for all repos across all projects
                all_results = []
                seen_repos: set[str] = set()
                with github._projects_lock:
                    projects = list(github._projects)
                for proj in projects:
                    for r in proj.get("repos", []):
                        if r in seen_repos:
                            continue
                        seen_repos.add(r)
                        issues = github.fetch_issues(r, states=states, label=label,
                                                      limit=limit, force=force)
                        all_results.append({"repo": r, "project": proj["name"],
                                            "issues": issues})
                _json_resp(self, 200, {"projects": all_results})

        elif path == "/health":
            _json_resp(self, 200, {
                "status": "ok",
                "running_workers": queue._running_workers,
                "max_workers": MAX_WORKERS,
            })

        else:
            _json_resp(self, 404, {"error": "not found"})

    def do_POST(self):
        from . import signals, sessions, queue, crons, github, worktrees
        from .webhooks import set_repo_secret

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
            session_id = sessions.create_session(
                prompt=prompt,
                session_type=body.get("type", "manual"),
                repo=body.get("repo", ""),
                pr=int(body.get("pr", 0)),
                branch=body.get("branch", ""),
                worktree=body.get("worktree", ""),
                model=body.get("model", ""),
            )
            sessions.start_session(session_id)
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
            session = sessions.get_session(sid)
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
            sessions.resume_session(sid, message, model=override_model)
            sessions.start_session(sid)
            _json_resp(self, 200, {"ok": True, "session_id": sid})

        elif path.startswith("/api/sessions/") and path.endswith("/kill"):
            sid = path.split("/")[3]
            ok = sessions.kill_session(sid)
            _json_resp(self, 200 if ok else 404,
                       {"ok": ok, "message": "killed" if ok else "not found or not running"})

        elif path.startswith("/api/sessions/") and path.endswith("/resume"):
            sid = path.split("/")[3]
            session = sessions.get_session(sid)
            if not session:
                _json_resp(self, 404, {"error": "session not found"})
                return
            if session["status"] not in ("done", "error", "killed", "budget"):
                _json_resp(self, 400, {"error": f"cannot resume: status={session['status']}"})
                return
            body = _read_body(self) or {}
            new_prompt = body.get("prompt", "Continue where you left off.")
            override_model = body.get("model", "").strip()
            sessions.resume_session(sid, new_prompt, model=override_model)
            sessions.start_session(sid)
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
            ok, msg = signals.add_babysit(repo, pr, branch)
            _json_resp(self, 200 if ok else 400, {"ok": ok, "message": msg})
            if ok:
                def _babysit_initial_dispatch(r, p):
                    pr_data = github._get_pr_data(r, p)
                    if not pr_data:
                        return
                    sigs = signals._synthesize_signals(pr_data)
                    if sigs:
                        prkey = signals._pr_key(r, p)
                        signals._dispatch_signals(prkey, sigs)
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
            ok, msg = signals.remove_babysit(repo, pr)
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
                threading.Thread(target=queue._dispatch_triage_fixes, daemon=True,
                                 name="triage-redispatch").start()
                _json_resp(self, 200, {"ok": True, "message": f"Redispatching {key}"})
            except Exception as e:
                _json_resp(self, 500, {"error": str(e)})

        elif path == "/api/triage/reconcile":
            cron_cmd = None
            try:
                crons_data = json.loads((SCRIPTS_DIR / "argos-crons.json").read_text())
                for c in crons_data:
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
                crons_data = json.loads((SCRIPTS_DIR / "argos-crons.json").read_text())
                for c in crons_data:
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
                    queue._dispatch_triage_fixes()
                except Exception as e:
                    log.error("Manual triage scan failed: %s", e)
            threading.Thread(target=_run_triage, daemon=True, name="manual-triage").start()
            _json_resp(self, 200, {"ok": True, "message": "Triage scan started"})

        elif path == "/api/webhook":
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
            job_id = queue.enqueue_job(
                job_type=job_type, repo=repo, pr=pr, branch=branch,
                worktree=body.get("worktree", ""), signal_name=signal_name,
                meta=body.get("meta"),
            )
            _sse_publish("__all__", "notification", {
                "type": "signal_received", "signal": signal_name,
                "repo": repo, "pr": pr, "job_id": job_id,
            })
            _json_resp(self, 201, {"ok": True, "job_id": job_id, "type": job_type})

        elif path == "/api/projects":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array of projects"})
                return
            with github._projects_lock:
                old_repos = {r for p in github._projects for r in p.get("repos", [])}
                github._projects = body
                github._save_projects()
                new_repos = {r for p in github._projects for r in p.get("repos", [])}
            added = new_repos - old_repos
            removed = old_repos - new_repos
            for repo in added:
                existing = [w for w in signals.list_watches() if w["repo"] == repo and w["pr"] == 0 and w["route"] == "forgebot"]
                if not existing:
                    signals.add_watch({"repo": repo, "pr": 0, "route": "forgebot", "signals": ["*"]})
                    log.info("Auto-registered listener for new repo %s", repo)
            for repo in removed:
                signals.remove_watch(repo, 0, "forgebot")
                log.info("Auto-removed listener for dropped repo %s", repo)
            _json_resp(self, 200, {"ok": True, "projects": len(github._projects),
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
            ok, msg = signals.remove_watch(repo, pr, route)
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
                pr_data = github._get_pr_data(repo, pr_num)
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
                    github._update_pr_field(repo, pr_num, "draft", draft)
                    _json_resp(self, 200, {"ok": True, "draft": draft})
                except Exception as e:
                    _json_resp(self, 500, {"error": str(e)})
            else:
                _json_resp(self, 400, {"error": "use /api/pr/{owner}/{repo}/{number}/draft"})

        elif path.startswith("/api/pr/") and path.endswith("/refresh"):
            parts = path.split("/")
            if len(parts) >= 6:
                repo = f"{parts[3]}/{parts[4]}"
                github.fetch_prs(repo, force=True)
                _json_resp(self, 200, {"ok": True})
            else:
                _json_resp(self, 400, {"error": "use /api/pr/{owner}/{repo}/refresh"})

        elif path == "/api/prompts":
            body = _read_body(self)
            if body is None or not isinstance(body, dict):
                _json_resp(self, 400, {"error": "body must be a JSON object"})
                return
            count = queue.update_prompts(body)
            _json_resp(self, 200, {"ok": True, "prompts": count})

        elif path == "/api/rules":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array of rules"})
                return
            queue.set_rules(body)
            _json_resp(self, 200, {"ok": True, "rules": len(body)})

        elif path == "/api/actions":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array of actions"})
                return
            queue.set_actions(body)
            _json_resp(self, 200, {"ok": True, "actions": len(body)})

        elif path == "/api/dispatch-rules":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array"})
                return
            for rule in body:
                if not rule.get("id"):
                    rule["id"] = f"rule-{uuid.uuid4().hex[:8]}"
            queue.set_dispatch_rules(body)
            _json_resp(self, 200, {"ok": True, "rules": len(body)})

        elif path == "/api/project-pause":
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
            ok = worktrees.write_skill_file(file_path, content)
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
            worktrees.update_project_worktrees(body)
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
            with db_conn() as conn:
                row = conn.execute(
                    "SELECT id, path, main_worktree FROM managed_worktrees WHERE id=?",
                    (wt_id,),
                ).fetchone()
            if not row:
                _json_resp(self, 404, {"error": "worktree not found"})
                return
            ok = worktrees._remove_managed_worktree(row["id"], row["path"], row["main_worktree"])
            _json_resp(self, 200, {"ok": ok})

        elif path == "/api/worktrees/cleanup":
            body = _read_body(self) or {}
            removed = worktrees._cleanup_stale_worktrees(body.get("max_age_hours", 0))
            worktrees._last_worktree_cleanup = time.time()
            worktrees._last_worktree_cleanup_removed = removed
            _json_resp(self, 200, {"removed": removed})

        elif path == "/api/files/content":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = worktrees.write_file_content(body.get("path", ""), body.get("content", ""))
            _json_resp(self, 200 if ok else 400,
                       {"ok": ok, "message": "saved" if ok else "invalid path"})

        elif path == "/api/files/create":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = worktrees.create_file_or_dir(body.get("path", ""), body.get("type", "file"))
            _json_resp(self, 200 if ok else 400,
                       {"ok": ok, "message": "created" if ok else "invalid path or already exists"})

        elif path == "/api/files/delete":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = worktrees.delete_file_or_dir(body.get("path", ""))
            _json_resp(self, 200 if ok else 404,
                       {"ok": ok, "message": "deleted" if ok else "not found or invalid path"})

        elif path == "/api/files/rename":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok = worktrees.rename_file(body.get("old_path", ""), body.get("new_path", ""))
            _json_resp(self, 200 if ok else 400,
                       {"ok": ok, "message": "renamed" if ok else "invalid paths or target exists"})

        elif path == "/api/jobs":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            signal_name = body.get("signal", "")
            job_type = body.get("type", SIGNAL_TO_JOB_TYPE.get(signal_name, "babysit"))
            job_id = queue.enqueue_job(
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

        elif path == "/api/issues/enqueue":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            repo = body.get("repo", "")
            issue_number = int(body.get("number", 0))
            action = body.get("action", "implement")  # "implement" | "discuss"
            if not repo or not issue_number:
                _json_resp(self, 400, {"error": "repo and number are required"})
                return
            title = body.get("title", f"Issue #{issue_number}")
            issue_url = f"https://github.com/{repo}/issues/{issue_number}"
            branch = f"fix/gh-{issue_number}"
            if action == "discuss":
                # Queue a Hermes agent (via jobs) with a discussion prompt
                prompt = (
                    f"Discuss GitHub issue #{issue_number} on {repo}: {title}\n\n"
                    f"Issue URL: {issue_url}\n\n"
                    f"Read the issue carefully. Post a thoughtful comment on GitHub summarising "
                    f"your analysis: root cause (if a bug), proposed approach (if a feature), "
                    f"effort estimate, and any risks or open questions."
                )
                job_id = queue.enqueue_job(
                    job_type="discuss-issue",
                    repo=repo,
                    pr=0,
                    branch="",
                    prompt=prompt,
                    meta={"issue_number": issue_number, "issue_url": issue_url,
                          "title": title, "action": "discuss"},
                )
            else:
                # Implement: queue a fix-issue job on a fresh branch
                action_def = queue._get_action("fix-issue")
                if action_def and action_def.get("prompt"):
                    # Use the fix-issue action template adapted for GH issues
                    prompt = (
                        f"Fix GitHub issue #{issue_number} on {repo}: {title}\n\n"
                        f"Issue URL: {issue_url}\n\n"
                        f"You are already on branch {branch}. Do NOT create a new branch — "
                        f"work on this branch directly.\n\n"
                        f"Before starting: search GitHub for existing PRs mentioning this issue "
                        f"using `gh search prs \"#{issue_number}\" --repo {repo}`. "
                        f"If a PR already exists (open or merged), skip the fix and exit.\n\n"
                        f"Use the oss-helper/fix-issue skill."
                    )
                else:
                    prompt = (
                        f"Fix GitHub issue #{issue_number} on {repo}: {title}\n\n"
                        f"Issue URL: {issue_url}"
                    )
                job_id = queue.enqueue_job(
                    job_type="fix-issue",
                    repo=repo,
                    pr=0,
                    branch=branch,
                    prompt=prompt,
                    meta={"issue_number": issue_number, "issue_url": issue_url,
                          "title": title, "action": "implement"},
                )
            # Invalidate issue cache so the UI can pick up any state changes
            github.invalidate_issues_cache(repo)
            _json_resp(self, 201, {"ok": True, "job_id": job_id,
                                   "action": action, "branch": branch if action == "implement" else ""})

        elif path == "/api/jobs/cancel":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            job_id = int(body.get("job_id", 0))
            if not job_id:
                _json_resp(self, 400, {"error": "job_id is required"})
                return
            with db_conn(commit=True) as conn:
                row = conn.execute("SELECT status, session_id FROM jobs WHERE id=?", (job_id,)).fetchone()
                if not row:
                    _json_resp(self, 404, {"error": f"Job #{job_id} not found"})
                    return
                if row["status"] not in ("queued", "running"):
                    _json_resp(self, 400, {"error": f"Job #{job_id} is {row['status']}, cannot cancel"})
                    return
                conn.execute(
                    "UPDATE jobs SET status='cancelled', finished_at=? WHERE id=?",
                    (time.time(), job_id),
                )
            if row["status"] == "running" and row["session_id"]:
                sessions.kill_session(row["session_id"])
            log.info("Job #%d cancelled", job_id)
            _sse_publish("__all__", "notification", {"type": "job_cancelled", "job_id": job_id})
            _json_resp(self, 200, {"ok": True, "message": f"Job #{job_id} cancelled"})

        elif path == "/api/jobs/unblock":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            job_id = int(body.get("job_id", 0))
            response = str(body.get("response", "")).strip()
            if not job_id:
                _json_resp(self, 400, {"error": "job_id is required"})
                return
            if not response:
                _json_resp(self, 400, {"error": "response is required"})
                return
            result = sessions._unblock_job(job_id, response)
            if "error" in result:
                _json_resp(self, 400, result)
            else:
                _sse_publish("__all__", "notification", {"type": "job_unblocked", "job_id": job_id,
                                                          "session_id": result["session_id"]})
                _json_resp(self, 200, {"ok": True, **result})

        elif path == "/api/crons":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = crons.add_cron(body)
            _json_resp(self, 200 if ok else 400, {"ok": ok, "message": msg})

        elif path == "/api/crons/delete":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = crons.remove_cron(body.get("name", ""))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/crons/toggle":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = crons.toggle_cron(body.get("name", ""), body.get("enabled", True))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/crons/trigger":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = crons._trigger_cron(body.get("name", ""))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/crons/kill":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = crons.kill_cron(body.get("name", ""))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/watch":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = signals.add_watch(body)
            _json_resp(self, 200 if ok else 400, {"ok": ok, "message": msg})

        elif path == "/api/watch/pause":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = signals.pause_watch(
                body.get("repo", ""), int(body.get("pr", 0)),
                body.get("route", "forgebot"))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/watch/resume":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            ok, msg = signals.resume_watch(
                body.get("repo", ""), int(body.get("pr", 0)),
                body.get("route", "forgebot"))
            _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})

        elif path == "/api/watch/project":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            project_name = body.get("project", "").strip()
            with github._projects_lock:
                proj = next((p for p in github._projects if p["name"] == project_name), None)
            if not proj:
                _json_resp(self, 404, {"error": f"project '{project_name}' not found"})
                return
            sigs = body.get("signals", ["*"])
            results = []
            for repo in proj.get("repos", []):
                ok, msg = signals.add_watch({"repo": repo, "pr": 0, "route": "forgebot", "signals": sigs})
                results.append({"repo": repo, "ok": ok, "message": msg})
            _json_resp(self, 200, {"ok": True, "results": results})

        elif path == "/api/watch/project/stop":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            project_name = body.get("project", "").strip()
            with github._projects_lock:
                proj = next((p for p in github._projects if p["name"] == project_name), None)
            if not proj:
                _json_resp(self, 404, {"error": f"project '{project_name}' not found"})
                return
            results = []
            for repo in proj.get("repos", []):
                ok, msg = signals.remove_watch(repo, 0, "forgebot")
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
            prkey = signals._pr_key(repo, pr_num)
            listeners = signals._get_listeners_for_pr(prkey)
            if not listeners:
                _json_resp(self, 404, {"error": f"No listeners for {prkey}"})
                return
            log.info("Manual /fire: %s → %s", sig, prkey)
            signals._dispatch_signals(prkey, [sig])
            _json_resp(self, 200, {
                "ok": True,
                "message": f"Fired {sig} → {prkey} ({len(listeners)} listener(s))",
            })

        elif path == "/api/pause":
            with _pause_lock:
                cfg._PAUSED = True
            log.info("Gateway PAUSED — polling and dispatch suspended")
            _json_resp(self, 200, {"ok": True, "paused": True,
                                   "message": "Gateway paused — signals will be buffered"})

        elif path == "/api/resume":
            with _pause_lock:
                cfg._PAUSED = False
            log.info("Gateway RESUMED — flushing buffered signals")
            signals._resume_dispatch()
            queue._try_dispatch_next_job()
            _json_resp(self, 200, {"ok": True, "paused": False,
                                   "message": "Gateway resumed — buffered signals dispatched"})

        elif path == "/api/settings":
            body = _read_body(self)
            if body is None:
                _json_resp(self, 400, {"error": "invalid JSON"})
                return
            if "max_workers" in body:
                cfg.MAX_WORKERS = max(1, int(body["max_workers"]))
            if "coalesce_window" in body:
                cfg._COALESCE_WINDOW_S = max(1, int(body["coalesce_window"]))
            if "poll_interval" in body:
                cfg.POLL_INTERVAL = max(5, int(body["poll_interval"]))
            log.info("Settings updated: workers=%d coalesce=%ds poll=%ds",
                     cfg.MAX_WORKERS, cfg._COALESCE_WINDOW_S, cfg.POLL_INTERVAL)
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
            active = len(sessions._active_sessions)
            from .crons import _running_crons, _running_crons_lock
            with _running_crons_lock:
                n_crons = len(_running_crons)
            _json_resp(self, 200, {
                "ok": True,
                "message": f"Shutting down (waiting for {active} session(s), {n_crons} cron(s))",
                "active_sessions": active,
                "running_crons": n_crons,
            })
            from .main import _graceful_shutdown
            threading.Thread(target=_graceful_shutdown, args=(self.server,),
                             daemon=True, name="shutdown").start()

        elif path == "/api/restart":
            import os
            import sys
            active = len(sessions._active_sessions)
            from .crons import _running_crons, _running_crons_lock
            with _running_crons_lock:
                n_crons = len(_running_crons)
            _json_resp(self, 200, {
                "ok": True,
                "message": f"Restarting (waiting for {active} session(s), {n_crons} cron(s))",
                "active_sessions": active,
                "running_crons": n_crons,
            })
            def _do_restart(server):
                from .main import _graceful_shutdown
                _graceful_shutdown(server)
                log.info("Restarting forgebot: %s %s", sys.executable, sys.argv)
                os.execv(sys.executable, [sys.executable] + sys.argv)
            threading.Thread(target=_do_restart, args=(self.server,),
                             daemon=False, name="restart").start()

        elif path == "/api/models":
            body = _read_body(self)
            if body is None or not isinstance(body, list):
                _json_resp(self, 400, {"error": "body must be a JSON array"})
                return
            queue.set_models(body)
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
            result = queue.test_model(model_id)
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
        from .webhooks import _parse_watch_path
        from . import signals

        path = urlparse(self.path).path.rstrip("/")
        parsed = _parse_watch_path(path)
        if not parsed:
            _json_resp(self, 404, {"error": "not found"})
            return
        repo, pr, route = parsed
        ok, msg = signals.remove_watch(repo, pr, route)
        _json_resp(self, 200 if ok else 404, {"ok": ok, "message": msg})
