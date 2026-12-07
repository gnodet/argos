"""Session lifecycle — create, start, run, finish, kill, resume, list, transcript."""

import json
import re
import signal
import subprocess
import threading
import time
import uuid
from typing import Optional

from .config import SCRIPTS_DIR, _READ_ONLY_SESSION_TYPES, _build_session_env
from .db import _repo_to_project, _sse_publish, log
from .utils import db_conn
from pathlib import Path

from .worktrees import _discover_worktree, _ensure_session_worktree

# Per-million-token pricing: (input, output, cache_write, cache_read)
_MODEL_PRICING = {
    "opus":   (15,    75,    18.75, 1.5),
    "sonnet": (3,     15,    3.75,  0.3),
    "haiku":  (0.80,  4,     1,     0.08),
    "fable":  (3,     15,    3.75,  0.3),
}


def _estimate_cost(model_id: str, in_tok: int, out_tok: int,
                   cache_read: int, cache_write: int) -> float:
    mid = model_id.lower()
    for key, prices in _MODEL_PRICING.items():
        if key in mid:
            p_in, p_out, p_cw, p_cr = prices
            return (in_tok * p_in + out_tok * p_out +
                    cache_write * p_cw + cache_read * p_cr) / 1_000_000
    return (in_tok * 3 + out_tok * 15 + cache_write * 3.75 + cache_read * 0.3) / 1_000_000

# ---------------------------------------------------------------------------
# Session Manager
# ---------------------------------------------------------------------------

_sessions_lock = threading.Lock()
_active_sessions: dict[str, dict] = {}  # session_id → runtime state


def _read_result_file(session: dict) -> dict | None:
    """Read .forgebot/result.json from the session worktree. Returns parsed dict or None."""
    worktree = session.get("worktree", "")
    if not worktree:
        return None
    result_path = Path(worktree) / ".forgebot" / "result.json"
    if not result_path.exists():
        log.debug("No result file at %s", result_path)
        return None
    try:
        data = json.loads(result_path.read_text())
        log.info("Result file read: status=%s summary=%s",
                 data.get("status"), (data.get("summary", "") or "")[:80])
        return data
    except Exception as e:
        log.warning("Failed to parse result file %s: %s", result_path, e)
        return None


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
    from .queue import resolve_model_turns
    session_id = str(uuid.uuid4())[:12]
    project = _repo_to_project(repo)
    now = time.time()

    if not model or max_turns is None:
        rule_model, rule_turns, _ = resolve_model_turns(project, session_type)
        if not model:
            model = rule_model
        if max_turns is None:
            max_turns = rule_turns

    with db_conn(commit=True) as conn:
        conn.execute(
            """INSERT INTO sessions
               (id, job_id, type, repo, project, pr, branch, worktree,
                status, prompt, original_prompt, created_at, model)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?)""",
            (session_id, job_id, session_type, repo, project, pr,
             branch, worktree, prompt, prompt, now, model),
        )

    log.info("Session created: %s [%s] %s#%s", session_id, session_type, repo, pr)
    return session_id


def start_session(session_id: str) -> bool:
    with db_conn() as conn:
        row = conn.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)).fetchone()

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
    from .queue import resolve_model_turns, _get_system_prompt, _fetch_job_context
    from .github import _refresh_single_pr, _get_pr_data

    prompt = session["prompt"]
    worktree = session["worktree"]
    main_worktree = ""
    if not worktree and session.get("repo"):
        main_worktree = _discover_worktree(session["repo"]) or ""
        worktree = main_worktree

    if session.get("type") not in _READ_ONLY_SESSION_TYPES and main_worktree:
        iso_wt = _ensure_session_worktree(session, main_worktree)
        if iso_wt:
            worktree = iso_wt
            with db_conn(commit=True) as conn:
                conn.execute("UPDATE sessions SET worktree=? WHERE id=?",
                             (iso_wt, session_id))

    if not worktree:
        worktree = str(SCRIPTS_DIR)

    # Write pre-fetched context file into the worktree (before Claude starts)
    repo = session.get("repo", "")
    pr = session.get("pr", 0)
    branch = session.get("branch", "")
    job_type = session.get("type", "")
    # Fetch signal from the parent job if available
    signal_name = ""
    if session.get("job_id"):
        with db_conn() as conn:
            job_row = conn.execute(
                "SELECT signal FROM jobs WHERE id=?", (session["job_id"],)
            ).fetchone()
            if job_row:
                signal_name = job_row["signal"] or ""
    if repo and pr and worktree != str(SCRIPTS_DIR):
        try:
            pr_data = _get_pr_data(repo, pr) or {}
            ctx_content = _fetch_job_context(
                job_type, signal_name, repo, pr, branch, pr_data, worktree,
            )
            if ctx_content:
                from pathlib import Path as _Path
                ctx_file = _Path(worktree) / ".forgebot-context.md"
                ctx_file.write_text(ctx_content, encoding="utf-8")
                log.info("Session %s: wrote context file (%d bytes) → %s",
                         session_id, len(ctx_content), ctx_file)
        except Exception as e:
            log.warning("Session %s: failed to write context file: %s", session_id, e)

    model = session["model"]

    project = _repo_to_project(session.get("repo", ""))
    _, max_turns, effort = resolve_model_turns(
        project, session.get("type", "manual"),
    )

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
    with db_conn(commit=True) as conn:
        conn.execute(
            "UPDATE sessions SET status='running', started_at=? WHERE id=?",
            (now, session_id),
        )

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

    with db_conn(commit=True) as conn:
        conn.execute("UPDATE sessions SET pid=? WHERE id=?", (proc.pid, session_id))

    seq = 0
    cost_data = {}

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

            with db_conn(commit=True) as conn:
                conn.execute(
                    "INSERT INTO transcript (session_id, seq, ts, type, data) VALUES (?, ?, ?, ?, ?)",
                    (session_id, seq, now, event.get("type", "unknown"), json.dumps(event)),
                )

            _sse_publish(session_id, "message", event)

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
                    with db_conn(commit=True) as conn:
                        conn.execute(
                            "UPDATE sessions SET pr=?, repo=COALESCE(NULLIF(repo,''),?) WHERE id=?",
                            (detected_pr, detected_repo, session_id),
                        )
                    log.info("Session %s: detected PR %s#%d", session_id, detected_repo, detected_pr)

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
                    context_tokens = in_tok + cache_read + cache_write
                    cost_data["context_tokens"] = context_tokens
                    if "[1m]" in model_id:
                        cost_data["context_window"] = 1_000_000
                    elif "opus" in model_id:
                        cost_data["context_window"] = 200_000
                    else:
                        cost_data["context_window"] = 200_000
                    est = _estimate_cost(model_id, in_tok, out_tok, cache_read, cache_write)
                    cost_data["cost_usd"] = cost_data.get("cost_usd", 0) + est
                    if cost_data["turns"] % 3 == 0:
                        with db_conn(commit=True) as conn:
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

    if exit_code == 0:
        status = "done"
    elif cost_data.get("stop_reason"):
        status = "budget"
    else:
        status = "error"

    # Read .forgebot/result.json from the worktree (written by the agent)
    result_data = _read_result_file(session)
    if result_data:
        result_status = result_data.get("status", "")
        # Agent-declared status overrides exit_code-derived status for done/budget/failed/blocked
        if result_status in ("done", "budget", "failed", "blocked"):
            status = result_status
        # budget from result file always wins (agent knows it's close to limit)
        if result_status == "budget" and status == "done":
            status = "budget"

    _finish_session(
        session_id, status,
        exit_code=exit_code,
        error=stderr_out if exit_code != 0 else "",
        result_data=result_data or {},
        **cost_data,
    )


def _finish_session(session_id: str, status: str, exit_code: int = -1,
                     error: str = "", result_data: dict | None = None, **cost) -> None:
    from .queue import _on_session_finished, _try_dispatch_next_job, _dispatch_triage_fixes, _babysit_fix_issue_pr, _worker_lock, _finished_sessions
    from .github import _refresh_single_pr

    result_data = result_data or {}
    blocker = result_data.get("blocker") or {}
    blocked_reason = blocker.get("message", "") if status == "blocked" else ""
    result_json = json.dumps(result_data) if result_data else "{}"

    now = time.time()
    with _sessions_lock:
        _active_sessions.pop(session_id, None)

    with db_conn(commit=True) as conn:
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
        row = conn.execute("SELECT job_id FROM sessions WHERE id=?", (session_id,)).fetchone()
        if row and row["job_id"]:
            conn.execute(
                """UPDATE jobs SET status=?, finished_at=?,
                   result=COALESCE(NULLIF(?, '{}'), result),
                   blocked_reason=COALESCE(NULLIF(?, ''), blocked_reason)
                   WHERE id=?""",
                (status, now, result_json, blocked_reason, row["job_id"]),
            )

    _sse_publish(session_id, "status", {"status": status, "finished_at": now})

    notif: dict = {
        "type": "session_finished",
        "session_id": session_id,
        "status": status,
        "cost_usd": cost.get("cost_usd", 0),
    }
    if result_data.get("summary"):
        notif["summary"] = result_data["summary"]
    if status == "blocked" and blocked_reason:
        notif["blocked_reason"] = blocked_reason
    _sse_publish("__all__", "notification", notif)

    # Deliver external notification for blocked/budget jobs
    if status in ("blocked", "budget"):
        _notify_human(session_id, status, result_data)

    log.info("Session %s finished: %s (exit=%s, cost=$%.4f)",
             session_id, status, exit_code, cost.get("cost_usd", 0))

    with db_conn() as conn:
        s_row = conn.execute(
            "SELECT repo, pr FROM sessions WHERE id=?", (session_id,)
        ).fetchone()
    if s_row and s_row["repo"] and s_row["pr"]:
        threading.Thread(
            target=_refresh_single_pr,
            args=(s_row["repo"], s_row["pr"]),
            daemon=True, name=f"pr-refresh-{session_id[:8]}",
        ).start()

    with _worker_lock:
        already = session_id in _finished_sessions
        _finished_sessions.add(session_id)
    if already:
        return

    with db_conn() as conn:
        job_row = conn.execute(
            """SELECT s.job_id, j.type as job_type FROM sessions s
               LEFT JOIN jobs j ON s.job_id = j.id WHERE s.id=?""",
            (session_id,)
        ).fetchone()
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
    from .queue import _worker_lock, _finished_sessions
    with db_conn(commit=True) as conn:
        conn.execute(
            """UPDATE sessions SET
                status='pending', prompt=?, finished_at=NULL,
                exit_code=NULL, error='',
                model=COALESCE(NULLIF(?, ''), model)
               WHERE id=?""",
            (prompt, model, session_id),
        )

    with _worker_lock:
        _finished_sessions.discard(session_id)

    log.info("Session %s reset for resume", session_id)
    return True


def get_session(session_id: str) -> Optional[dict]:
    with db_conn() as conn:
        row = conn.execute("SELECT * FROM sessions WHERE id=?", (session_id,)).fetchone()
    return dict(row) if row else None


def list_sessions(limit: int = 50, offset: int = 0, status: str = "",
                  session_type: str = "", project: str = "") -> dict:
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
    # Always surface running sessions on top regardless of offset
    running_rows: list[dict] = []
    if offset == 0:
        with db_conn() as conn:
            running_clause = ("WHERE status = 'running'" if not clauses
                              else where + " AND status = 'running'")
            running_rows = [dict(r) for r in conn.execute(
                f"SELECT * FROM sessions {running_clause} ORDER BY created_at DESC",
                params,
            ).fetchall()]
    running_ids = {r["id"] for r in running_rows}
    # Exclude running from the main paginated query to avoid duplicates
    excl_clause = where
    excl_params = list(params)
    if running_ids:
        placeholders = ",".join("?" * len(running_ids))
        excl_clause = (where + f" AND id NOT IN ({placeholders})"
                       if where else f"WHERE id NOT IN ({placeholders})")
        excl_params = list(params) + list(running_ids)
    fetch = limit + 1  # fetch one extra to detect has_more
    with db_conn() as conn:
        rows = conn.execute(
            f"SELECT * FROM sessions {excl_clause} ORDER BY created_at DESC LIMIT ? OFFSET ?",
            (*excl_params, fetch, offset),
        ).fetchall()
    has_more = len(rows) > limit
    page_rows = [dict(r) for r in rows[:limit]]
    # Merge: running (offset==0 only) then page, dedup
    seen: set = set()
    merged: list[dict] = []
    for r in running_rows + page_rows:
        if r["id"] not in seen:
            seen.add(r["id"])
            merged.append(r)
    return {"sessions": merged, "has_more": has_more, "offset": offset}


def _notify_human(session_id: str, status: str, result_data: dict) -> None:
    """Send Slack/Telegram notification for blocked or budget-exhausted jobs."""
    try:
        from .config import SCRIPTS_DIR
        import importlib.util, os

        summary = result_data.get("summary", "")
        blocker = (result_data.get("blocker") or {}).get("message", "")
        next_steps = result_data.get("next_steps") or []

        if status == "blocked":
            title = "🔴 Job blocked — needs your input"
            body = blocker or summary
        else:
            title = "⏱ Job hit turn limit (budget)"
            body = summary

        lines = [f"*{title}*", f"Session: `{session_id}`"]
        if body:
            lines.append(body)
        if next_steps:
            lines.append("*Next steps:*")
            for step in next_steps[:5]:
                lines.append(f"• {step}")

        message = "\n".join(lines)

        # Try Hermes notification via API server
        try:
            import urllib.request
            api_url = os.environ.get("FORGEBOT_API_URL", "http://127.0.0.1:7999")
            payload = json.dumps({"text": message, "destination": "telegram"}).encode()
            req = urllib.request.Request(
                f"{api_url}/api/notify",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            urllib.request.urlopen(req, timeout=5)
        except Exception as e:
            log.warning("_notify_human: HTTP notify failed: %s", e)

    except Exception as e:
        log.warning("_notify_human: failed: %s", e)


def _unblock_job(job_id: int, response: str) -> dict:
    """
    Unblock a blocked job by providing a human response.
    Creates a new session that resumes from the blocked state.
    """
    with db_conn() as conn:
        job = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    if not job:
        return {"error": "job not found"}
    if job["status"] != "blocked":
        return {"error": f"job is {job['status']}, not blocked"}

    # Fetch original session to get claude_session_id for --resume
    with db_conn() as conn:
        sess = conn.execute(
            "SELECT * FROM sessions WHERE job_id=? ORDER BY created_at DESC LIMIT 1",
            (job_id,),
        ).fetchone()

    if not sess:
        return {"error": "no session found for job"}

    # Build continuation prompt
    result_json = job["result"] or "{}"
    try:
        result_data = json.loads(result_json)
    except Exception:
        result_data = {}
    blocker = (result_data.get("blocker") or {}).get("message", "")
    summary = result_data.get("summary", "")

    continuation_prompt = (
        "Continuing from a blocked state.\n\n"
        f"Previous summary: {summary}\n\n"
        f"The question was: {blocker}\n\n"
        f"Human response: {response}\n\n"
        "Continue the work based on this response."
    )

    from . import sessions as _sess_mod
    new_session_id = _sess_mod.create_session(
        prompt=continuation_prompt,
        session_type=sess["type"],
        repo=sess["repo"],
        pr=sess["pr"] or 0,
        branch=sess["branch"] or "",
        worktree=sess["worktree"] or "",
        job_id=job_id,
        model=sess["model"] or "",
    )

    # Mark job as running again, store the unblock response
    with db_conn(commit=True) as conn:
        conn.execute(
            "UPDATE jobs SET status='queued', unblock_response=? WHERE id=?",
            (response, job_id),
        )

    # Carry claude_session_id for context continuity via --resume
    if sess["claude_session_id"]:
        with db_conn(commit=True) as conn:
            conn.execute(
                "UPDATE sessions SET claude_session_id=? WHERE id=?",
                (sess["claude_session_id"], new_session_id),
            )

    _sess_mod.start_session(new_session_id)
    log.info("Job %s unblocked → new session %s", job_id, new_session_id)
    return {"session_id": new_session_id, "job_id": job_id}


def get_transcript(session_id: str, since_seq: int = 0) -> list[dict]:
    with db_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM transcript WHERE session_id=? AND seq > ? ORDER BY seq",
            (session_id, since_seq),
        ).fetchall()
    return [dict(r) for r in rows]
