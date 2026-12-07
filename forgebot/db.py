"""Database (SQLite), logging setup, SSE publishing, and cost analytics."""

import json
import logging
import os
import re
import sqlite3
import sys
import threading
import time
from collections import defaultdict

from .config import DB_FILE, LOG_FILE, SCRIPTS_DIR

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
            # Level 1/2: result file + blocked state
            ("jobs", "result",           "TEXT DEFAULT '{}'"),
            ("jobs", "blocked_reason",   "TEXT DEFAULT ''"),
            ("jobs", "unblock_response", "TEXT DEFAULT ''"),
            ("jobs", "depends_on",       "INTEGER DEFAULT NULL"),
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

    _cleanup_orphaned_sessions()


def _cleanup_orphaned_sessions() -> None:
    """Mark sessions with status='running' whose PID is dead as 'killed',
    and re-queue their parent jobs."""
    with _db_lock:
        conn = _get_db()
        try:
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

            for job_id in requeued_jobs:
                conn.execute(
                    "UPDATE jobs SET status='queued', session_id=NULL, started_at=NULL WHERE id=? AND status='running'",
                    (job_id,),
                )
                log.info("Re-queued orphaned job #%d", job_id)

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
        finally:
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
