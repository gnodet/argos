#!/usr/bin/env python3
"""
JIRA Bug Triage Dashboard — Apache Camel
Provides a live web UI for the jira-issue-loop cron system.
"""

import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from flask import Flask, jsonify, render_template_string, request

# ── Config ───────────────────────────────────────────────────────────────────

FORGEBOT_DIR   = Path("/opt/data/profiles/forgebot")
STATE_FILE     = FORGEBOT_DIR / "scripts" / ".jira-issue-state.json"
ENV_FILE       = FORGEBOT_DIR / ".env"
PRECOND_SCRIPT = FORGEBOT_DIR / "scripts" / "jira-issue-precondition.sh"
GH_TOKEN_FILE  = Path("/opt/data/.secrets/gh-token")

JIRA_BASE      = "https://issues.apache.org/jira/rest/api/2"
JIRA_PROJECT   = "CAMEL"
JIRA_ASSIGNEE  = "gnodet"

PORT = 8743

STATE_DB = Path("/opt/data/state.db")

# ── Helpers ──────────────────────────────────────────────────────────────────

def load_env() -> dict:
    env = {}
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, _, v = line.partition("=")
                env[k.strip()] = v.strip()
    return env

def jira_token() -> str:
    return load_env().get("JIRA_TOKEN", "")

def dispatch_token() -> str:
    return load_env().get("SLACK_DISPATCH_BOT_TOKEN", "")

def gh_token() -> str:
    if GH_TOKEN_FILE.exists():
        return GH_TOKEN_FILE.read_text().strip()
    return load_env().get("GH_TOKEN", "")

def jira_get(path: str, params: dict = None) -> dict:
    r = requests.get(
        f"{JIRA_BASE}{path}",
        headers={"Authorization": f"Bearer {jira_token()}"},
        params=params,
        timeout=15,
    )
    r.raise_for_status()
    return r.json()

def gh_api(path: str, params: dict = None) -> dict | list:
    r = requests.get(
        f"https://api.github.com{path}",
        headers={"Authorization": f"Bearer {gh_token()}", "Accept": "application/vnd.github+json"},
        params=params,
        timeout=15,
    )
    r.raise_for_status()
    return r.json()

def read_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text())
    except Exception:
        return {"triaged_issues": {}}

def write_state(state: dict):
    STATE_FILE.write_text(json.dumps(state, indent=2))

def db_sessions_for_issue(key: str) -> list:
    """Return sessions from state.db that relate to a JIRA key (newest first, limit 20)."""
    if not STATE_DB.exists():
        return []
    try:
        con = sqlite3.connect(str(STATE_DB), timeout=5)
        con.row_factory = sqlite3.Row
        cur = con.execute(
            """
            SELECT id, session_key, title, end_reason, started_at, ended_at
            FROM sessions
            WHERE session_key LIKE ?
               OR title LIKE ?
               OR title LIKE ?
            ORDER BY started_at DESC
            LIMIT 20
            """,
            (f"%{key}%", f"%{key}%", f"%{key.replace('CAMEL-','')}%"),
        )
        rows = []
        for r in cur.fetchall():
            rows.append({
                "id": r["id"],
                "session_key": r["session_key"],
                "title": r["title"],
                "status": "running" if r["ended_at"] is None else (r["end_reason"] or "done"),
                "started_at": r["started_at"],
                "ended_at": r["ended_at"],
            })
        con.close()
        return rows
    except Exception:
        return []

def db_transcript(session_id: str) -> list:
    """Return messages for a session from state.db."""
    if not STATE_DB.exists():
        return []
    try:
        con = sqlite3.connect(str(STATE_DB), timeout=5)
        con.row_factory = sqlite3.Row
        cur = con.execute(
            "SELECT role, content, timestamp FROM messages WHERE session_id=? AND active=1 ORDER BY display_order ASC",
            (session_id,),
        )
        rows = [{"role": r["role"], "text": r["content"], "ts": r["timestamp"]} for r in cur.fetchall()]
        con.close()
        return rows
    except Exception:
        return []

def max_in_progress() -> int:
    """Read MAX_IN_PROGRESS from precondition script default."""
    if PRECOND_SCRIPT.exists():
        for line in PRECOND_SCRIPT.read_text().splitlines():
            if "MAX_IN_PROGRESS" in line and ":-" in line:
                try:
                    return int(line.split(":-")[1].rstrip("}").strip())
                except Exception:
                    pass
    return 7

def set_max_in_progress(new_max: int):
    """Patch MAX_IN_PROGRESS default in the precondition script."""
    text = PRECOND_SCRIPT.read_text()
    import re
    patched = re.sub(
        r'(MAX_IN_PROGRESS="\$\{MAX_IN_PROGRESS:-)\d+(\}")',
        rf'\g<1>{new_max}\2',
        text,
    )
    PRECOND_SCRIPT.write_text(patched)

# ── Cache ─────────────────────────────────────────────────────────────────────

_cache: dict = {}
_cache_lock = threading.Lock()
CACHE_TTL = 60  # seconds

def cache_get(key: str):
    with _cache_lock:
        entry = _cache.get(key)
        if entry and time.time() - entry["ts"] < CACHE_TTL:
            return entry["data"]
    return None

def cache_set(key: str, data):
    with _cache_lock:
        _cache[key] = {"ts": time.time(), "data": data}

# ── Data fetchers ─────────────────────────────────────────────────────────────

def fetch_in_progress_jira():
    """Live JIRA: issues In Progress assigned to gnodet."""
    cached = cache_get("jira_in_progress")
    if cached is not None:
        return cached
    try:
        jql = f'project={JIRA_PROJECT} AND assignee={JIRA_ASSIGNEE} AND status="In Progress"'
        data = jira_get("/search", {
            "jql": jql,
            "fields": "key,summary,priority,updated,status,components",
            "maxResults": 50,
        })
        result = []
        for issue in data.get("issues", []):
            f = issue["fields"]
            result.append({
                "key": issue["key"],
                "summary": f.get("summary", ""),
                "priority": f.get("priority", {}).get("name", "?"),
                "updated": f.get("updated", "")[:10],
                "components": [c["name"] for c in f.get("components", [])],
                "url": f"https://issues.apache.org/jira/browse/{issue['key']}",
            })
        cache_set("jira_in_progress", result)
        return result
    except Exception as e:
        return {"error": str(e)}

def find_pr_for_issue(key: str) -> dict | None:
    """Search GitHub for a PR mentioning the JIRA key."""
    cache_key = f"pr_{key}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached

    result = None
    for repo in ["apache/camel", "apache/camel-spring-boot", "apache/camel-examples", "apache/camel-spring-boot-examples"]:
        try:
            prs = gh_api(f"/search/issues", {
                "q": f"{key} in:title repo:{repo}",
                "per_page": 5,
            })
            items = prs.get("items", [])
            if items:
                pr = items[0]
                result = {
                    "repo": repo,
                    "number": pr["number"],
                    "title": pr["title"],
                    "state": pr["state"],
                    "url": pr["html_url"],
                    "merged_at": pr.get("pull_request", {}).get("merged_at"),
                }
                break
        except Exception:
            pass
    cache_set(cache_key, result)
    return result

def build_dashboard_data() -> dict:
    """Aggregate everything needed for the dashboard."""
    state = read_state()
    triaged = state.get("triaged_issues", {})
    max_slots = max_in_progress()

    # Group by verdict
    by_verdict: dict[str, list] = {}
    for key, entry in triaged.items():
        v = entry.get("verdict", "UNKNOWN")
        by_verdict.setdefault(v, []).append({"key": key, **entry})

    # Live JIRA in-progress
    jira_live = fetch_in_progress_jira()
    jira_live_keys = {i["key"] for i in jira_live} if isinstance(jira_live, list) else set()
    in_progress_count = len(jira_live) if isinstance(jira_live, list) else 0
    available_slots = max(0, max_slots - in_progress_count)

    # ACTIONABLE entries — enrich with PR status
    actionable_entries = sorted(
        by_verdict.get("ACTIONABLE", []),
        key=lambda x: x.get("triaged_at", ""),
        reverse=True,
    )
    for entry in actionable_entries:
        key = entry["key"]
        entry["jira_live"] = key in jira_live_keys
        pr = find_pr_for_issue(key)
        entry["pr"] = pr
        entry["needs_attention"] = entry.get("slack_dispatched") and pr is None

    # Issues In Progress on JIRA but NOT in state (manually assigned)
    state_actionable_keys = {e["key"] for e in actionable_entries}
    manual_in_progress = []
    if isinstance(jira_live, list):
        for issue in jira_live:
            if issue["key"] not in state_actionable_keys:
                manual_in_progress.append(issue)

    # Recent non-actionable verdicts
    recent_other = []
    for verdict in ["SKIP", "NOT_A_BUG", "DUPLICATE", "TOO_LARGE", "NEEDS_INFO", "ALREADY_FIXED"]:
        entries = sorted(
            by_verdict.get(verdict, []),
            key=lambda x: x.get("triaged_at", ""),
            reverse=True,
        )[:5]
        for e in entries:
            e["verdict"] = verdict
        recent_other.extend(entries)
    recent_other.sort(key=lambda x: x.get("triaged_at", ""), reverse=True)

    return {
        "max_slots": max_slots,
        "in_progress_count": in_progress_count,
        "available_slots": available_slots,
        "jira_live": jira_live if isinstance(jira_live, list) else [],
        "jira_error": jira_live.get("error") if isinstance(jira_live, dict) else None,
        "actionable": actionable_entries,
        "manual_in_progress": manual_in_progress,
        "recent_other": recent_other,
        "total_triaged": len(triaged),
        "verdict_counts": {v: len(entries) for v, entries in by_verdict.items()},
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }

# ── Flask app ─────────────────────────────────────────────────────────────────

app = Flask(__name__)

HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>JIRA Bug Triage — Apache Camel</title>
<style>
  :root {
    --bg: #0d1117; --bg2: #161b22; --bg3: #21262d;
    --border: #30363d; --text: #c9d1d9; --dim: #8b949e;
    --green: #3fb950; --red: #f85149; --yellow: #d29922;
    --blue: #58a6ff; --orange: #f0883e; --purple: #bc8cff;
    --pill-h: 24px;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { background: var(--bg); color: var(--text); font: 14px/1.5 'Segoe UI', system-ui, sans-serif; }
  a { color: var(--blue); text-decoration: none; }
  a:hover { text-decoration: underline; }

  /* Layout */
  .container { max-width: 1400px; margin: 0 auto; padding: 20px; }
  .main-layout { display: flex; gap: 16px; align-items: flex-start; }
  .issue-pane { flex: 1; min-width: 0; }
  #tx-panel { display: none; flex: 1; min-width: 320px; max-width: 560px; background: var(--bg2); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; position: sticky; top: 20px; max-height: calc(100vh - 40px); flex-direction: column; }
  #tx-panel.open { display: flex; }
  .tx-header { display: flex; align-items: center; gap: 8px; padding: 10px 14px; border-bottom: 1px solid var(--border); font-size: 13px; font-weight: 600; }
  .tx-header .tx-key { color: var(--blue); }
  .tx-header .spacer { flex: 1; }
  .tx-sel { background: var(--bg3); border: 1px solid var(--border); border-radius: 6px; color: var(--text); font-size: 12px; padding: 3px 6px; max-width: 180px; }
  .tx-status { font-size: 11px; padding: 2px 8px; border-radius: 10px; }
  .tx-status.running { background: rgba(63,185,80,.2); color: var(--green); }
  .tx-status.done    { background: rgba(88,166,255,.15); color: var(--blue); }
  .tx-status.error   { background: rgba(248,81,73,.2); color: var(--red); }
  .tx-status.unknown, .tx-status.timeout, .tx-status.no_session { background: rgba(139,148,158,.12); color: var(--dim); }
  .tx-body { flex: 1; overflow-y: auto; padding: 10px 14px; font-size: 12px; }
  .tx-msg { margin-bottom: 10px; }
  .tx-role { display: flex; justify-content: space-between; font-size: 11px; font-weight: 600; color: var(--dim); margin-bottom: 2px; text-transform: uppercase; letter-spacing: .04em; }
  .tx-ts { font-weight: 400; font-size: 0.72rem; color: var(--dim); }
  .tx-role.assistant { color: var(--blue); }
  .tx-role.tool_result { color: var(--purple); }
  .tx-text { white-space: pre-wrap; word-break: break-word; color: var(--text); line-height: 1.45; }
  .tx-text.tool_use, .tx-text.tool_result { color: var(--dim); font-family: monospace; font-size: 11px; }
  .tx-waiting { text-align: center; padding: 24px; color: var(--dim); font-size: 13px; }
  header { display: flex; align-items: center; gap: 16px; margin-bottom: 24px; flex-wrap: wrap; }
  header h1 { font-size: 20px; font-weight: 600; }
  .subtitle { color: var(--dim); font-size: 13px; }
  .spacer { flex: 1; }
  .refresh-info { color: var(--dim); font-size: 12px; }

  /* Slots bar */
  .slots-bar { background: var(--bg2); border: 1px solid var(--border); border-radius: 10px; padding: 16px 24px; margin-bottom: 20px; display: flex; align-items: center; gap: 24px; flex-wrap: wrap; }
  .slot-metric { display: flex; flex-direction: column; align-items: center; gap: 2px; }
  .slot-metric .val { font-size: 28px; font-weight: 700; line-height: 1; }
  .slot-metric .label { font-size: 11px; color: var(--dim); text-transform: uppercase; letter-spacing: .05em; }
  .val.green { color: var(--green); }
  .val.yellow { color: var(--yellow); }
  .val.red { color: var(--red); }
  .val.blue { color: var(--blue); }
  .slot-sep { width: 1px; height: 40px; background: var(--border); }

  /* Progress bar */
  .slot-progress { flex: 1; min-width: 200px; }
  .progress-track { height: 8px; background: var(--bg3); border-radius: 4px; overflow: hidden; }
  .progress-fill { height: 100%; border-radius: 4px; transition: width .3s; }

  /* Max control */
  .max-control { display: flex; align-items: center; gap: 8px; }
  .max-control label { font-size: 12px; color: var(--dim); }
  .max-control input[type=number] { width: 56px; background: var(--bg3); border: 1px solid var(--border); border-radius: 6px; color: var(--text); padding: 4px 8px; font-size: 14px; }
  .btn { padding: 5px 12px; border-radius: 6px; border: 1px solid var(--border); background: var(--bg3); color: var(--text); cursor: pointer; font-size: 13px; transition: background .15s; }
  .btn:hover { background: var(--bg2); border-color: var(--blue); }
  .btn-primary { background: #1f6feb; border-color: #388bfd; color: #fff; }
  .btn-primary:hover { background: #388bfd; }
  .btn-danger { background: transparent; border-color: var(--red); color: var(--red); }
  .btn-danger:hover { background: rgba(248,81,73,.15); }
  .btn-warn { border-color: var(--yellow); color: var(--yellow); }
  .btn-warn:hover { background: rgba(210,153,34,.15); }

  /* Verdict summary */
  .verdicts { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 20px; }
  .verdict-pill { padding: 4px 12px; border-radius: 20px; font-size: 12px; font-weight: 600; border: 1px solid; }
  .vp-ACTIONABLE { color: var(--orange); border-color: var(--orange); background: rgba(240,136,62,.1); }
  .vp-ALREADY_FIXED { color: var(--green); border-color: var(--green); background: rgba(63,185,80,.1); }
  .vp-SKIP { color: var(--dim); border-color: var(--dim); background: rgba(139,148,158,.08); }
  .vp-NOT_A_BUG { color: var(--blue); border-color: var(--blue); background: rgba(88,166,255,.08); }
  .vp-NEEDS_INFO { color: var(--yellow); border-color: var(--yellow); background: rgba(210,153,34,.1); }
  .vp-TOO_LARGE { color: var(--purple); border-color: var(--purple); background: rgba(188,140,255,.08); }
  .vp-DUPLICATE { color: var(--dim); border-color: var(--dim); background: rgba(139,148,158,.08); }

  /* Sections */
  .section { margin-bottom: 28px; }
  .section-title { font-size: 15px; font-weight: 600; margin-bottom: 12px; display: flex; align-items: center; gap: 8px; }
  .badge { padding: 2px 8px; border-radius: 10px; font-size: 11px; font-weight: 700; }
  .badge-warn { background: rgba(248,81,73,.2); color: var(--red); }
  .badge-info { background: rgba(88,166,255,.2); color: var(--blue); }
  .badge-ok { background: rgba(63,185,80,.2); color: var(--green); }

  /* Cards */
  .card { background: var(--bg2); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; }
  .card-row { display: flex; align-items: center; gap: 10px; padding: 7px 14px; border-bottom: 1px solid var(--border); min-height: 36px; }
  .card-row:last-child { border-bottom: none; }
  .card-row.attention { border-left: 3px solid var(--red); }
  .card-row.ok-pr { border-left: 3px solid var(--green); }
  .card-row.pending-pr { border-left: 3px solid var(--yellow); }
  .card-row.no-dispatch { border-left: 3px solid var(--dim); }

  .issue-key { font-weight: 700; font-size: 13px; white-space: nowrap; min-width: 110px; }
  .issue-summary { flex: 1; color: var(--dim); font-size: 12px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; min-width: 0; }
  .issue-meta { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; margin-top: 4px; }
  .meta-tag { font-size: 11px; color: var(--dim); white-space: nowrap; }
  .priority { font-size: 11px; padding: 1px 7px; border-radius: 10px; font-weight: 600; white-space: nowrap; }
  .prio-Blocker, .prio-Critical { background: rgba(248,81,73,.2); color: var(--red); }
  .prio-Major { background: rgba(240,136,62,.2); color: var(--orange); }
  .prio-Minor { background: rgba(88,166,255,.15); color: var(--blue); }
  .prio-Trivial { background: var(--bg3); color: var(--dim); }

  .pr-badge { font-size: 11px; padding: 2px 8px; border-radius: 10px; white-space: nowrap; }
  .pr-open { background: rgba(63,185,80,.2); color: var(--green); }
  .pr-merged { background: rgba(188,140,255,.2); color: var(--purple); }
  .pr-closed { background: rgba(248,81,73,.2); color: var(--red); }
  .pr-missing { background: rgba(139,148,158,.12); color: var(--dim); }

  .card-actions { display: flex; gap: 6px; align-items: center; flex-wrap: nowrap; flex-shrink: 0; }

  /* Rationale expand — click popover (details element) */
  details.rationale { display: inline; position: relative; }
  details.rationale summary { font-size: 11px; color: var(--blue); cursor: pointer; list-style: none; display: inline; user-select: none; }
  details.rationale summary::-webkit-details-marker { display: none; }
  details.rationale summary::after { content: ' ▸'; }
  details.rationale[open] summary::after { content: ' ▾'; }
  details.rationale .rat-body {
    position: fixed; z-index: 500;
    background: var(--bg3); border: 1px solid var(--border); border-radius: 8px;
    padding: 10px 14px; font-size: 12px; color: var(--dim);
    white-space: pre-wrap; max-width: 520px; width: max-content;
    box-shadow: 0 8px 24px rgba(0,0,0,.6); line-height: 1.5;
  }

  /* Hover tooltip — JS-driven, appended to body */
  #rat-tooltip {
    display: none; position: fixed; z-index: 499;
    background: var(--bg3); border: 1px solid var(--border); border-radius: 8px;
    padding: 8px 12px; font-size: 12px; color: var(--dim);
    white-space: pre-wrap; max-width: 520px; width: max-content;
    box-shadow: 0 8px 24px rgba(0,0,0,.6); line-height: 1.5;
    pointer-events: none;
  }

  /* Prompt modal */
  .modal-overlay { display: none; position: fixed; inset: 0; background: rgba(0,0,0,.7); z-index: 100; align-items: center; justify-content: center; }
  .modal-overlay.open { display: flex; }
  .modal { background: var(--bg2); border: 1px solid var(--border); border-radius: 12px; padding: 24px; width: min(640px, 95vw); }
  .modal h2 { font-size: 16px; margin-bottom: 12px; }
  .modal textarea { width: 100%; height: 160px; background: var(--bg3); border: 1px solid var(--border); border-radius: 8px; color: var(--text); padding: 10px; font: 13px/1.5 monospace; resize: vertical; }
  .modal-actions { display: flex; gap: 8px; justify-content: flex-end; margin-top: 12px; }

  /* Toast */
  #toast { position: fixed; bottom: 24px; right: 24px; background: var(--bg3); border: 1px solid var(--border); border-radius: 8px; padding: 12px 20px; font-size: 13px; opacity: 0; transition: opacity .3s; z-index: 200; max-width: 360px; }
  #toast.show { opacity: 1; }
  #toast.success { border-color: var(--green); color: var(--green); }
  #toast.error { border-color: var(--red); color: var(--red); }

  /* Empty state */
  .empty { text-align: center; padding: 32px; color: var(--dim); font-size: 13px; }

  .error-banner { background: rgba(248,81,73,.1); border: 1px solid var(--red); border-radius: 8px; padding: 10px 16px; color: var(--red); margin-bottom: 16px; font-size: 13px; }
</style>
</head>
<body>
<div class="container">
  <header>
    <div>
      <h1>⚡ JIRA Bug Triage — Apache Camel</h1>
      <div class="subtitle">jira-issue-loop · jira-slot-reconcile</div>
    </div>
    <div class="spacer"></div>
    <div class="refresh-info" id="refresh-info">Auto-refresh in <span id="countdown">60</span>s</div>
    <button class="btn btn-primary" onclick="refreshNow()">↺ Refresh</button>
  </header>

  <div class="main-layout">
    <div class="issue-pane">
      <div id="app">Loading…</div>
    </div>
    <div id="tx-panel">
      <div class="tx-header">
        <span class="tx-key" id="tx-key"></span>
        <select class="tx-sel" id="tx-sel" onchange="loadTxSession(this.value)"></select>
        <span class="spacer"></span>
        <span class="tx-status" id="tx-status-badge"></span>
        <button class="btn" onclick="closeTxPanel()" title="Close">✕</button>
      </div>
      <div class="tx-body" id="tx-body"><div class="tx-waiting">Select an issue to view its session log.</div></div>
    </div>
  </div>
</div>

<!-- Redispatch modal -->
<div class="modal-overlay" id="dispatch-modal">
  <div class="modal">
    <h2>🚀 Re-dispatch Fix Session</h2>
    <p style="font-size:13px;color:var(--dim);margin-bottom:10px">Issue: <strong id="dispatch-key-label"></strong></p>
    <textarea id="dispatch-prompt" placeholder="Enter custom prompt for the fix session…"></textarea>
    <div class="modal-actions">
      <button class="btn" onclick="closeModal()">Cancel</button>
      <button class="btn btn-primary" onclick="submitDispatch()">Dispatch</button>
    </div>
  </div>
</div>

<div id="toast"></div>
<div id="rat-tooltip"></div>

<script>
let currentData = null;
let countdownVal = 60;
let countdownTimer = null;
let currentDispatchKey = null;

// ── Hover tooltip (global, appended to body) ──────────────────────────
const _tt = document.getElementById('rat-tooltip');
let _ttTimer = null;
function showTip(el, text) {
  clearTimeout(_ttTimer);
  _tt.textContent = text;
  _tt.style.display = 'block';
  moveTip(el);
}
function moveTip(el) {
  const r = el.getBoundingClientRect();
  let left = r.left;
  let top  = r.bottom + 6;
  // keep within viewport
  const tw = Math.min(520, window.innerWidth - 24);
  if (left + tw > window.innerWidth - 12) left = window.innerWidth - tw - 12;
  if (left < 8) left = 8;
  if (top + 200 > window.innerHeight) top = r.top - 6 - Math.min(200, r.top - 20);
  _tt.style.left = left + 'px';
  _tt.style.top  = top  + 'px';
  _tt.style.maxWidth = tw + 'px';
}
function hideTip() {
  _ttTimer = setTimeout(() => { _tt.style.display = 'none'; }, 80);
}
// delegated events on the app container
document.getElementById('app').addEventListener('mouseover', e => {
  const el = e.target.closest('[data-ridx]');
  if (!el) return;
  const idx = parseInt(el.dataset.ridx);
  // .issue-summary → rationale tooltip; buttons → action tooltip
  const txt = el.classList.contains('issue-summary')
    ? (window._rationales || [])[idx]
    : (window._tips || [])[idx];
  if (txt) showTip(el, txt);
});
document.getElementById('app').addEventListener('mousemove', e => {
  const el = e.target.closest('[data-ridx]');
  if (el) moveTip(el);
});
document.getElementById('app').addEventListener('mouseout', e => {
  if (!e.target.closest('[data-ridx]')) return;
  hideTip();
});

// position .rat-body when a <details> opens
document.getElementById('app').addEventListener('toggle', e => {
  if (!e.target.matches('details.rationale')) return;
  const det = e.target;
  if (!det.open) return;
  const body = det.querySelector('.rat-body');
  if (!body) return;
  const r = det.getBoundingClientRect();
  let left = r.left;
  let top  = r.bottom + 4;
  const tw = Math.min(520, window.innerWidth - 24);
  if (left + tw > window.innerWidth - 12) left = window.innerWidth - tw - 12;
  if (left < 8) left = 8;
  body.style.left = left + 'px';
  body.style.top  = top  + 'px';
  body.style.maxWidth = tw + 'px';
  // close on outside click
  const close = ev => { if (!det.contains(ev.target)) { det.open = false; document.removeEventListener('click', close); } };
  setTimeout(() => document.addEventListener('click', close), 0);
}, true);

function toast(msg, type='success') {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.className = 'show ' + type;
  setTimeout(() => el.className = '', 3500);
}

// Base path: empty when served directly, '/jira' when via pr-gateway proxy
const BASE = window.location.pathname.startsWith('/jira') ? '/jira' : '';

async function api(method, path, body=null) {
  const opts = { method, headers: {'Content-Type':'application/json'} };
  if (body) opts.body = JSON.stringify(body);
  const r = await fetch(BASE + '/api' + path, opts);
  const j = await r.json();
  if (!r.ok) throw new Error(j.error || 'Request failed');
  return j;
}

async function loadData() {
  try {
    const data = await api('GET', '/data');
    currentData = data;
    render(data);
    document.getElementById('refresh-info').style.display = '';
  } catch(e) {
    document.getElementById('app').innerHTML = `<div class="error-banner">Failed to load data: ${e.message}</div>`;
  }
}

function startCountdown() {
  countdownVal = 60;
  clearInterval(countdownTimer);
  countdownTimer = setInterval(() => {
    countdownVal--;
    const el = document.getElementById('countdown');
    if (el) el.textContent = countdownVal;
    if (countdownVal <= 0) { refreshNow(); }
  }, 1000);
}

function refreshNow() {
  countdownVal = 60;
  loadData();
  startCountdown();
}

function priorityClass(p) {
  return 'prio-' + (p || 'Major').replace(' ','');
}

function prBadge(pr) {
  if (!pr) return '<span class="pr-badge pr-missing">No PR</span>';
  if (pr.merged_at) return `<a href="${pr.url}" target="_blank"><span class="pr-badge pr-merged">✓ Merged</span></a>`;
  if (pr.state === 'open') return `<a href="${pr.url}" target="_blank"><span class="pr-badge pr-open">↗ PR Open</span></a>`;
  return `<a href="${pr.url}" target="_blank"><span class="pr-badge pr-closed">✗ PR Closed</span></a>`;
}

function rowClass(entry) {
  if (!entry.slack_dispatched) return 'no-dispatch';
  if (!entry.pr) return 'attention';
  if (entry.pr.merged_at) return 'ok-pr';
  return 'pending-pr';
}

function ago(iso) {
  if (!iso) return '';
  const d = new Date(iso);
  const diff = (Date.now() - d) / 1000;
  if (diff < 60) return 'just now';
  if (diff < 3600) return Math.floor(diff/60) + 'm ago';
  if (diff < 86400) return Math.floor(diff/3600) + 'h ago';
  return Math.floor(diff/86400) + 'd ago';
}

function render(d) {
  window._rationales = [];  // reset tooltip index on each render
  window._tips = [];        // reset button tooltip index on each render
  const pct = d.max_slots > 0 ? Math.round(d.in_progress_count / d.max_slots * 100) : 0;
  const fillColor = pct >= 100 ? 'var(--red)' : pct >= 75 ? 'var(--yellow)' : 'var(--green)';
  const slotsColor = d.available_slots === 0 ? 'red' : d.available_slots <= 2 ? 'yellow' : 'green';

  // Verdict pills
  const verdictOrder = ['ACTIONABLE','ALREADY_FIXED','NEEDS_INFO','NOT_A_BUG','TOO_LARGE','DUPLICATE','SKIP'];
  const pills = verdictOrder.filter(v => d.verdict_counts[v])
    .map(v => `<span class="verdict-pill vp-${v}">${v} ${d.verdict_counts[v]}</span>`).join('');

  // ACTIONABLE rows
  const needsAttention = d.actionable.filter(e => !e.pr && e.slack_dispatched);
  const hasPR = d.actionable.filter(e => e.pr);
  const notDispatched = d.actionable.filter(e => !e.slack_dispatched);

  function renderActionableRow(entry) {
    const key = entry.key;
    const dispatchedAgo = entry.slack_dispatched ? ago(entry.triaged_at) : 'not dispatched';
    // Raw rationale for tooltip — stored in a JS array, referenced by index
    const rationale = (entry.rationale || '').replace(/</g,'&lt;').replace(/>/g,'&gt;');
    const summary = (entry.summary || '—').replace(/</g,'&lt;');

    const ratHtml = rationale
      ? `<details class="rationale"><summary>rationale</summary><div class="rat-body">${rationale}</div></details>`
      : '';

    const ratIdx = window._rationales ? window._rationales.length : 0;
    if (entry.rationale) { window._rationales = window._rationales || []; window._rationales.push(entry.rationale); }

    const summaryEl = rationale
      ? `<span class="issue-summary" data-ridx="${ratIdx}">${summary} ${ratHtml}</span>`
      : `<span class="issue-summary">${summary}</span>`;

    // Build session history tooltip for the slot reset button
    const sessions = entry.sessions || [];
    const lastSession = sessions[sessions.length - 1];
    let resetTip = 'Free this slot — removes the In Progress assignment on JIRA and clears the dispatch flag, so the issue can be re-triaged next run.';
    if (lastSession) {
      const when = lastSession.ended_at ? ago(lastSession.ended_at) + ' ago' : 'in progress';
      resetTip += `\n\nLast session (${when}): ${lastSession.status}`;
      if (lastSession.conclusion) resetTip += `\n→ ${lastSession.conclusion}`;
    }

    // Re-dispatch tooltip
    let rdispatchTip = 'Start a new fix session for this issue — dispatches a fresh agent with the same context to investigate and open a PR.';
    if (lastSession && lastSession.conclusion) {
      rdispatchTip += `\n\nLast attempt: ${lastSession.conclusion}`;
    } else if (entry.slack_dispatched) {
      rdispatchTip += '\n\nPreviously dispatched — no session conclusion recorded yet.';
    }

    // Session status indicator
    let sessionBadge = '';
    if (lastSession && lastSession.status === 'running') {
      sessionBadge = `<span class="pr-badge pr-open" title="A fix session is currently running — click to view log" style="cursor:pointer" onclick="openTranscript('${key}')">⚡ running</span>`;
    } else if (lastSession && lastSession.status === 'timeout') {
      sessionBadge = `<span class="pr-badge pr-missing" title="${lastSession.conclusion || 'Session timed out without producing a PR'}" style="cursor:pointer" onclick="openTranscript('${key}')">⏱ timed out</span>`;
    } else if (lastSession && lastSession.status === 'no_pr') {
      sessionBadge = `<span class="pr-badge pr-missing" title="${lastSession.conclusion || 'Session ended without a PR'}" style="cursor:pointer" onclick="openTranscript('${key}')">∅ no PR</span>`;
    } else if (lastSession) {
      sessionBadge = `<span class="pr-badge pr-missing" title="Click to view session log" style="cursor:pointer" onclick="openTranscript('${key}')">📋 log</span>`;
    }

    const rdispatchIdx = window._tips ? window._tips.length : 0;
    const resetIdx = rdispatchIdx + 1;
    window._tips = window._tips || [];
    window._tips.push(rdispatchTip, resetTip);

    let actions = `<a href="https://issues.apache.org/jira/browse/${key}" target="_blank"><button class="btn" title="Open issue on JIRA">JIRA ↗</button></a>`;
    if (!entry.pr || entry.pr.state === 'closed') {
      actions += ` <button class="btn btn-warn" data-ridx="${rdispatchIdx}" onclick="openDispatch('${key}')">Re-dispatch</button>`;
    }
    actions += ` <button class="btn btn-danger" data-ridx="${resetIdx}" onclick="resetSlot('${key}')" title="${resetTip.split('\n')[0]}">↺ reset</button>`;

    return `
    <div class="card-row ${rowClass(entry)}">
      <span class="issue-key"><a href="https://issues.apache.org/jira/browse/${key}" target="_blank">${key}</a></span>
      <span class="priority ${priorityClass(entry.priority)}">${entry.priority||'?'}</span>
      ${prBadge(entry.pr)}
      ${sessionBadge}
      ${!entry.jira_live ? '<span class="pr-badge pr-closed">¬JIRA</span>' : ''}
      <span class="meta-tag">${dispatchedAgo}</span>
      ${summaryEl}
      <div class="card-actions">${actions}</div>
    </div>`;
  }

  function renderJiraRow(issue) {
    return `
    <div class="card-row">
      <span class="issue-key"><a href="${issue.url}" target="_blank">${issue.key}</a></span>
      <div style="flex:1">
        <div class="issue-summary">${(issue.summary||'—').replace(/</g,'&lt;')}</div>
        <div class="issue-meta">
          <span class="priority ${priorityClass(issue.priority)}">${issue.priority}</span>
          <span class="meta-tag">updated ${issue.updated}</span>
          ${issue.components.length ? `<span class="meta-tag">📦 ${issue.components.join(', ')}</span>` : ''}
        </div>
      </div>
    </div>`;
  }

  function renderOtherRow(entry) {
    return `
    <div class="card-row">
      <span class="issue-key"><a href="https://issues.apache.org/jira/browse/${entry.key}" target="_blank">${entry.key}</a></span>
      <span class="verdict-pill vp-${entry.verdict}" style="white-space:nowrap">${entry.verdict}</span>
      <div style="flex:1;font-size:13px;color:var(--dim)">${(entry.summary||entry.rationale||'').substring(0,120).replace(/</g,'&lt;')}</div>
      <span class="meta-tag" style="white-space:nowrap">${ago(entry.triaged_at)}</span>
    </div>`;
  }

  const html = `
  ${d.jira_error ? `<div class="error-banner">⚠ JIRA API error: ${d.jira_error}</div>` : ''}

  <!-- Slots bar -->
  <div class="slots-bar">
    <div class="slot-metric">
      <span class="val ${slotsColor}">${d.available_slots}</span>
      <span class="label">Available</span>
    </div>
    <div class="slot-sep"></div>
    <div class="slot-metric">
      <span class="val yellow">${d.in_progress_count}</span>
      <span class="label">In Progress</span>
    </div>
    <div class="slot-sep"></div>
    <div class="slot-metric">
      <span class="val blue">${d.max_slots}</span>
      <span class="label">Max Slots</span>
    </div>
    <div class="slot-sep"></div>
    <div class="slot-progress">
      <div style="font-size:11px;color:var(--dim);margin-bottom:4px">${d.in_progress_count}/${d.max_slots} slots used</div>
      <div class="progress-track">
        <div class="progress-fill" style="width:${Math.min(pct,100)}%;background:${fillColor}"></div>
      </div>
    </div>
    <div class="slot-sep"></div>
    <div class="max-control">
      <label>Max slots</label>
      <input type="number" id="max-input" value="${d.max_slots}" min="1" max="20">
      <button class="btn" onclick="setMax()">Apply</button>
    </div>
  </div>

  <!-- Verdict summary -->
  <div class="verdicts">${pills}</div>

  <!-- Needs attention -->
  ${needsAttention.length > 0 ? `
  <div class="section">
    <div class="section-title">🔴 Dispatched — No PR <span class="badge badge-warn">${needsAttention.length}</span></div>
    <div class="card">${needsAttention.map(renderActionableRow).join('')}</div>
  </div>` : ''}

  <!-- Not dispatched -->
  ${notDispatched.length > 0 ? `
  <div class="section">
    <div class="section-title">⚪ Actionable — Not Dispatched <span class="badge badge-info">${notDispatched.length}</span></div>
    <div class="card">${notDispatched.map(renderActionableRow).join('')}</div>
  </div>` : ''}

  <!-- Has PR -->
  ${hasPR.length > 0 ? `
  <div class="section">
    <div class="section-title">🟢 Actionable — PR Exists <span class="badge badge-ok">${hasPR.length}</span></div>
    <div class="card">${hasPR.map(renderActionableRow).join('')}</div>
  </div>` : ''}

  <!-- Manual in progress (on JIRA but not in state) -->
  ${d.manual_in_progress.length > 0 ? `
  <div class="section">
    <div class="section-title">👤 Manually Assigned In Progress <span class="badge badge-info">${d.manual_in_progress.length}</span></div>
    <div class="card">${d.manual_in_progress.map(renderJiraRow).join('')}</div>
  </div>` : ''}

  <!-- Recent other verdicts -->
  ${d.recent_other.length > 0 ? `
  <div class="section">
    <div class="section-title">📋 Recent Verdicts (last 5 each)</div>
    <div class="card">${d.recent_other.map(renderOtherRow).join('')}</div>
  </div>` : ''}

  <div style="font-size:11px;color:var(--dim);text-align:center;margin-top:12px">
    ${d.total_triaged} issues triaged total · updated ${new Date(d.generated_at).toLocaleTimeString()}
  </div>`;

  document.getElementById('app').innerHTML = html;
}

async function resetSlot(key) {
  if (!confirm(`Reset slot for ${key}? This removes it from state so the loop can re-triage.`)) return;
  try {
    await api('POST', '/reset-slot', { key });
    toast(`${key} reset — loop will re-triage on next run`, 'success');
    await loadData();
  } catch(e) { toast(e.message, 'error'); }
}

async function setMax() {
  const val = parseInt(document.getElementById('max-input').value);
  if (!val || val < 1) { toast('Invalid value', 'error'); return; }
  try {
    await api('POST', '/set-max', { max: val });
    toast(`MAX_IN_PROGRESS set to ${val}`, 'success');
    await loadData();
  } catch(e) { toast(e.message, 'error'); }
}

function openDispatch(key) {
  currentDispatchKey = key;
  const entry = currentData?.actionable?.find(e => e.key === key);
  document.getElementById('dispatch-key-label').textContent = key;
  document.getElementById('dispatch-prompt').value = entry
    ? `Investigate and fix ${key}: ${entry.summary || ''}\n\nJIRA: https://issues.apache.org/jira/browse/${key}\nTriage rationale: ${entry.rationale || ''}\n\nLoad and follow the \`camel-fix-issue\` skill for the complete workflow.`
    : `Fix ${key}\n\nJIRA: https://issues.apache.org/jira/browse/${key}\n\nLoad and follow the \`camel-fix-issue\` skill.`;
  document.getElementById('dispatch-modal').classList.add('open');
}

function closeModal() {
  document.getElementById('dispatch-modal').classList.remove('open');
  currentDispatchKey = null;
}

async function submitDispatch() {
  const prompt = document.getElementById('dispatch-prompt').value.trim();
  if (!prompt || !currentDispatchKey) return;
  const key = currentDispatchKey;
  try {
    const result = await api('POST', '/dispatch', { key, prompt });
    toast(`${key} dispatched to #jira-fixes`, 'success');
    closeModal();
    await loadData();
    // Open transcript panel waiting for the new session
    openTranscript(key, result.launched_at || null);
  } catch(e) { toast(e.message, 'error'); }
}

// Close modal on overlay click
document.getElementById('dispatch-modal').addEventListener('click', e => {
  if (e.target === e.currentTarget) closeModal();
});

// ── Transcript panel ──────────────────────────────────────────────────────────
let _txKey = null;
let _txSessionId = null;
let _txPoll = null;
let _txAfter = null;

function openTranscript(key, afterTs) {
  _txKey = key;
  _txAfter = afterTs || null;
  _txSessionId = null;
  document.getElementById('tx-key').textContent = key;
  document.getElementById('tx-panel').classList.add('open');
  document.getElementById('tx-body').innerHTML = '<div class="tx-waiting">⏳ Loading sessions…</div>';
  document.getElementById('tx-sel').innerHTML = '';
  document.getElementById('tx-status-badge').textContent = '';
  document.getElementById('tx-status-badge').className = 'tx-status';
  clearInterval(_txPoll);
  _fetchSessions(key, afterTs);
}

function closeTxPanel() {
  clearInterval(_txPoll);
  _txPoll = null;
  _txKey = null;
  document.getElementById('tx-panel').classList.remove('open');
}

async function _fetchSessions(key, afterTs) {
  try {
    const url = BASE + '/api/sessions?key=' + encodeURIComponent(key);
    const r = await fetch(url);
    const sessions = await r.json();
    // Filter by afterTs if set
    const filtered = afterTs ? sessions.filter(s => (s.started_at || 0) > afterTs) : sessions;
    if (!filtered.length) {
      if (afterTs) {
        document.getElementById('tx-body').innerHTML = '<div class="tx-waiting">⏳ Waiting for new session to start…</div>';
        clearInterval(_txPoll);
        _txPoll = setInterval(() => _fetchSessions(key, afterTs), 2000);
      } else {
        document.getElementById('tx-body').innerHTML = '<div class="tx-waiting">No sessions found for ' + key + '.</div>';
      }
      return;
    }
    clearInterval(_txPoll);
    _txPoll = null;
    // Populate select
    const sel = document.getElementById('tx-sel');
    sel.innerHTML = filtered.map(s => {
      const lbl = s.title ? s.title.substring(0, 40) : s.id.substring(0, 16);
      return `<option value="${s.id}">${lbl}</option>`;
    }).join('');
    _txSessionId = filtered[0].id;
    _loadTxBody(_txSessionId);
  } catch(e) {
    document.getElementById('tx-body').innerHTML = `<div class="tx-waiting" style="color:var(--red)">Error: ${e.message}</div>`;
  }
}

function loadTxSession(id) {
  _txSessionId = id;
  clearInterval(_txPoll);
  _txPoll = null;
  _loadTxBody(id);
}

async function _loadTxBody(sessionId) {
  if (!sessionId) return;
  try {
    const url = BASE + '/api/transcript?key=' + encodeURIComponent(_txKey) + '&session_id=' + encodeURIComponent(sessionId);
    const r = await fetch(url);
    const data = await r.json();

    // Status badge
    const badge = document.getElementById('tx-status-badge');
    badge.textContent = data.status || '';
    badge.className = 'tx-status ' + (data.status || 'unknown');

    // Messages
    const body = document.getElementById('tx-body');
    const msgs = data.messages || [];
    if (!msgs.length) {
      body.innerHTML = '<div class="tx-waiting">No messages yet…</div>';
    } else {
      const atBottom = body.scrollHeight - body.scrollTop - body.clientHeight < 80;
      body.innerHTML = msgs.map(m => {
        const ts = m.ts ? new Date(m.ts * 1000).toLocaleTimeString() : '';
        const roleClass = m.role || 'user';
        const textClass = (m.role === 'tool_use' || m.role === 'tool_result') ? ' ' + m.role : '';
        const text = (m.text || '').substring(0, 2000).replace(/</g,'&lt;').replace(/>/g,'&gt;');
        return `<div class="tx-msg">
  <div class="tx-role ${roleClass}"><span>${m.role||'?'}</span><span class="tx-ts">${ts}</span></div>
  <div class="tx-text${textClass}">${text}</div>
</div>`;
      }).join('');
      if (atBottom) body.scrollTop = body.scrollHeight;
    }

    // Poll if running
    clearInterval(_txPoll);
    _txPoll = null;
    if (data.status === 'running') {
      _txPoll = setInterval(() => _loadTxBody(sessionId), 4000);
    }
  } catch(e) {
    document.getElementById('tx-body').innerHTML = `<div class="tx-waiting" style="color:var(--red)">Error: ${e.message}</div>`;
  }
}

document.addEventListener('keydown', e => { if (e.key === 'Escape') closeTxPanel(); });

// Init
loadData();
startCountdown();
</script>
</body>
</html>
"""

# ── API routes ────────────────────────────────────────────────────────────────

@app.route("/")
def index():
    return HTML_TEMPLATE, 200, {"Content-Type": "text/html; charset=utf-8"}

@app.route("/api/data")
def api_data():
    try:
        return jsonify(build_dashboard_data())
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/reset-slot", methods=["POST"])
def api_reset_slot():
    key = request.json.get("key", "").strip().upper()
    if not key.startswith("CAMEL-"):
        return jsonify({"error": "Invalid key"}), 400
    state = read_state()
    if key not in state.get("triaged_issues", {}):
        return jsonify({"error": f"{key} not in state"}), 404
    del state["triaged_issues"][key]
    write_state(state)
    # Invalidate cache
    with _cache_lock:
        _cache.pop(f"pr_{key}", None)
    return jsonify({"ok": True, "key": key})

@app.route("/api/set-max", methods=["POST"])
def api_set_max():
    new_max = request.json.get("max")
    if not isinstance(new_max, int) or new_max < 1 or new_max > 20:
        return jsonify({"error": "max must be 1-20"}), 400
    try:
        set_max_in_progress(new_max)
        return jsonify({"ok": True, "max": new_max})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/dispatch", methods=["POST"])
def api_dispatch():
    key = request.json.get("key", "").strip().upper()
    prompt = request.json.get("prompt", "").strip()
    if not key.startswith("CAMEL-") or not prompt:
        return jsonify({"error": "key and prompt required"}), 400

    env = load_env()
    dispatch_tok = env.get("SLACK_DISPATCH_BOT_TOKEN", "")
    if not dispatch_tok:
        return jsonify({"error": "SLACK_DISPATCH_BOT_TOKEN not configured"}), 500

    try:
        r = requests.post(
            "https://slack.com/api/chat.postMessage",
            headers={"Authorization": f"Bearer {dispatch_tok}"},
            json={"channel": "C0BUUDB6QB0", "text": prompt},
            timeout=10,
        )
        result = r.json()
        if not result.get("ok"):
            return jsonify({"error": result.get("error", "Slack error")}), 500

        # Mark as re-dispatched in state
        state = read_state()
        if key in state.get("triaged_issues", {}):
            state["triaged_issues"][key]["slack_dispatched"] = True
            state["triaged_issues"][key]["slack_ts"] = result.get("ts", "")
            state["triaged_issues"][key]["redispatched_at"] = datetime.now(timezone.utc).isoformat()
            write_state(state)

        return jsonify({"ok": True, "ts": result.get("ts"), "launched_at": time.time()})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/api/invalidate-cache", methods=["POST"])
def api_invalidate_cache():
    with _cache_lock:
        _cache.clear()
    return jsonify({"ok": True})

@app.route("/api/sessions")
def api_sessions():
    key = request.args.get("key", "").strip().upper()
    if not key.startswith("CAMEL-"):
        return jsonify({"error": "key required"}), 400
    rows = db_sessions_for_issue(key)
    return jsonify(rows)

@app.route("/api/transcript")
def api_transcript():
    key        = request.args.get("key", "").strip().upper()
    session_id = request.args.get("session_id", "").strip()
    after      = request.args.get("after", type=float)

    if not key.startswith("CAMEL-") and not session_id:
        return jsonify({"error": "key or session_id required"}), 400

    # Resolve session_id if not given
    if not session_id:
        sessions = db_sessions_for_issue(key)
        if after is not None:
            sessions = [s for s in sessions if (s.get("started_at") or 0) > after]
        if not sessions:
            return jsonify({"session_id": None, "status": "no_session", "messages": []})
        session_id = sessions[0]["id"]
        status     = sessions[0].get("status", "unknown")
        title      = sessions[0].get("title", "")
    else:
        # Look up status directly
        status = "unknown"
        title  = ""
        if STATE_DB.exists():
            try:
                con = sqlite3.connect(str(STATE_DB), timeout=5)
                row = con.execute(
                    "SELECT end_reason, ended_at, title FROM sessions WHERE id=?", (session_id,)
                ).fetchone()
                con.close()
                if row:
                    title = row[2] or ""
                    status = "running" if row[1] is None else (row[0] or "done")
            except Exception:
                pass

    messages = db_transcript(session_id)
    return jsonify({"session_id": session_id, "status": status, "title": title, "messages": messages})


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print(f"Starting JIRA Dashboard on http://0.0.0.0:{PORT}")
    app.run(host="0.0.0.0", port=PORT, debug=False, threaded=True)
