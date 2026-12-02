#!/usr/bin/env python3
"""OSS Cockpit -- PR management dashboard for Apache Maven ecosystem.

Served on port 8744, proxied through pr-gateway at /cockpit/*.
"""

import json
import os
import sqlite3
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

import queue

import requests
from flask import Flask, Response, jsonify, render_template_string, request, stream_with_context

app = Flask(__name__)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

FORGEBOT_DIR  = Path("/opt/data/profiles/forgebot")
SCRIPTS_DIR   = FORGEBOT_DIR / "scripts"
STATE_FILE    = SCRIPTS_DIR / ".oss-cockpit-state.json"
GH_TOKEN_FILE = Path("/opt/data/.secrets/gh-token")
STATE_DB      = "/opt/data/profiles/forgebot/state.db"

MY_LOGIN    = "gnodet"
PORT        = 8744
GATEWAY_URL      = "http://localhost:8645"
HERMES_URL       = os.environ.get("HERMES_URL", "http://localhost:8644")
HERMES_API_URL   = "http://localhost:8642"
HERMES_API_KEY   = os.environ.get("API_SERVER_KEY", "")

_GW_USER = os.environ.get("PR_GATEWAY_BASIC_AUTH_USER", "gnodet")
_GW_PASS = os.environ.get("PR_GATEWAY_BASIC_AUTH_PASS", "")

def _gw_auth():
    return (_GW_USER, _GW_PASS) if _GW_PASS else None


# ---------------------------------------------------------------------------
# Cockpit Tasks DB (stored in state.db alongside Hermes sessions)
# ---------------------------------------------------------------------------

_DB_LOCK = threading.Lock()

_TASKS_SCHEMA = """
CREATE TABLE IF NOT EXISTS cockpit_tasks (
    id          TEXT PRIMARY KEY,
    title       TEXT NOT NULL,
    project     TEXT NOT NULL DEFAULT '',
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL,
    status      TEXT NOT NULL DEFAULT 'open',
    hermes_session_id TEXT
);
CREATE TABLE IF NOT EXISTS cockpit_task_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id     TEXT NOT NULL REFERENCES cockpit_tasks(id),
    role        TEXT NOT NULL,
    content     TEXT NOT NULL,
    ts          REAL NOT NULL
);
"""


def _db_conn():
    conn = sqlite3.connect(STATE_DB, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _ensure_tasks_schema():
    with _DB_LOCK:
        conn = _db_conn()
        conn.executescript(_TASKS_SCHEMA)
        conn.commit()
        conn.close()


def _hermes_chat(messages: list, session_id: str | None = None) -> tuple[str, str]:
    """POST to Hermes API server. Returns (reply_text, session_id).

    Uses X-Hermes-Session-Id header to resume an existing session.
    First call: session_id=None → Hermes creates a new session.
    Subsequent calls: pass the session_id from the first call.
    """
    headers = {
        "Authorization": f"Bearer {HERMES_API_KEY}",
        "Content-Type": "application/json",
    }
    if session_id:
        headers["X-Hermes-Session-Id"] = session_id

    payload = {
        "model": "hermes-agent",
        "messages": messages,
    }
    r = requests.post(
        f"{HERMES_API_URL}/v1/chat/completions",
        headers=headers,
        json=payload,
        timeout=300,  # agent turns can take a while
    )
    r.raise_for_status()
    data = r.json()
    reply = data["choices"][0]["message"]["content"]
    # The returned id IS the session id for the next turn
    new_session_id = data.get("id", session_id or "")
    # Hermes stores sessions as api-XXXX; the response id may be chatcmpl-XXXX
    # Look up the actual session id from state.db by matching the api-* record
    actual_session_id = _resolve_session_id(new_session_id)
    return reply, actual_session_id


def _resolve_session_id(response_id: str) -> str:
    """Map chatcmpl-XXXX response id → api-XXXX session id in state.db.

    When no session_id header was sent, Hermes creates a new api-XXXX session.
    The response 'id' field starts with 'chatcmpl-'. We find the latest
    api-XXXX session created within the last 10 seconds.
    """
    if response_id.startswith("api-"):
        return response_id  # already the real session id
    try:
        conn = _db_conn()
        row = conn.execute(
            "SELECT id FROM sessions WHERE source='api_server' ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
        conn.close()
        if row:
            return row["id"]
    except Exception:
        pass
    return response_id

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------

_DEFAULT_PROJECTS = [
    {
        "id": "maven",
        "label": "Maven",
        "repos": [
            {"repo": "apache/maven",                  "backport_branches": ["maven-4.x"]},
            {"repo": "apache/maven-resolver",         "backport_branches": ["maven-4.x"]},
            {"repo": "apache/maven-clean-plugin",     "backport_branches": []},
            {"repo": "apache/maven-resources-plugin", "backport_branches": []},
            {"repo": "apache/maven-jar-plugin",       "backport_branches": []},
            {"repo": "apache/maven-compiler-plugin",  "backport_branches": ["maven-4.x"]},
            {"repo": "apache/maven-surefire",         "backport_branches": []},
        ],
    },
    {
        "id": "maveniverse",
        "label": "Maveniverse",
        "repos": [
            {"repo": "maveniverse/scalpel", "backport_branches": []},
        ],
    },
    {
        "id": "jline",
        "label": "JLine",
        "repos": [
            {"repo": "jline/jline3", "backport_branches": ["jline-3.x"]},
        ],
    },
]

# ---------------------------------------------------------------------------
# Credentials
# ---------------------------------------------------------------------------

def gh_token() -> str:
    if GH_TOKEN_FILE.exists():
        return GH_TOKEN_FILE.read_text().strip()
    return os.environ.get("GH_TOKEN", "")


_GW_SECRETS_FILE = Path("/opt/data/.secrets/pr-gateway-webhook-secrets.env")

def _load_gw_creds() -> tuple | None:
    """Load pr-gateway credentials from env or secrets file at startup."""
    raw = os.environ.get("PR_GATEWAY_BASIC_AUTH", "").strip()
    if not raw and _GW_SECRETS_FILE.exists():
        for line in _GW_SECRETS_FILE.read_text().splitlines():
            if line.startswith("PR_GATEWAY_BASIC_AUTH="):
                raw = line.split("=", 1)[1].strip()
                break
    if raw and ":" in raw:
        u, p = raw.split(":", 1)
        return (u, p)
    return None

# Load once at startup — avoids env-var inheritance issues with nohup
_GW_AUTH: tuple | None = _load_gw_creds()

def gateway_auth():
    return _GW_AUTH

# ---------------------------------------------------------------------------
# State management
# ---------------------------------------------------------------------------

def read_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text())
    except Exception:
        return {"adopted": {}, "dismissed": {}, "projects": _DEFAULT_PROJECTS}


def write_state(state: dict):
    STATE_FILE.write_text(json.dumps(state, indent=2))


def get_projects() -> list:
    return read_state().get("projects", _DEFAULT_PROJECTS)


def is_adopted(repo: str, pr_number: int) -> bool:
    state = read_state()
    return pr_number in state.get("adopted", {}).get(repo, [])


def is_dismissed(repo: str, pr_number: int) -> bool:
    state = read_state()
    return pr_number in state.get("dismissed", {}).get(repo, [])

# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------

_cache: dict = {}
_cache_lock = threading.Lock()

TTL_PR_LIST        = 120   # 2 min — used only as staleness guard; ETag poller keeps data fresh
TTL_REVIEW_THREADS = 300   # 5 min
TTL_GATEWAY        = 15

# ---------------------------------------------------------------------------
# SSE broadcaster — push "repo-updated" events to connected clients
# ---------------------------------------------------------------------------

_sse_clients: list[queue.Queue] = []
_sse_lock = threading.Lock()

def sse_subscribe() -> queue.Queue:
    q: queue.Queue = queue.Queue(maxsize=20)
    with _sse_lock:
        _sse_clients.append(q)
    return q

def sse_unsubscribe(q: queue.Queue):
    with _sse_lock:
        try:
            _sse_clients.remove(q)
        except ValueError:
            pass

def sse_broadcast(event: str, data: str):
    """Push an SSE event to all connected clients. Drop slow clients."""
    msg = f"event: {event}\ndata: {data}\n\n"
    with _sse_lock:
        dead = []
        for q in _sse_clients:
            try:
                q.put_nowait(msg)
            except queue.Full:
                dead.append(q)
        for q in dead:
            try:
                _sse_clients.remove(q)
            except ValueError:
                pass


def cache_get(key: str, ttl: int = 60):
    with _cache_lock:
        entry = _cache.get(key)
        if entry and time.time() - entry["ts"] < ttl:
            return entry["data"]
    return None


def cache_set(key: str, data):
    with _cache_lock:
        _cache[key] = {"ts": time.time(), "data": data}


def cache_invalidate(prefix: str = ""):
    with _cache_lock:
        if not prefix:
            _cache.clear()
        else:
            for k in list(_cache.keys()):
                if k.startswith(prefix):
                    del _cache[k]

# ---------------------------------------------------------------------------
# GitHub helpers
# ---------------------------------------------------------------------------

def gh_api(path: str, params: dict = None):
    r = requests.get(
        f"https://api.github.com{path}",
        headers={
            "Authorization": f"Bearer {gh_token()}",
            "Accept": "application/vnd.github+json",
        },
        params=params,
        timeout=15,
    )
    r.raise_for_status()
    return r.json()


def gh_graphql(query: str, variables: dict = None) -> dict:
    r = requests.post(
        "https://api.github.com/graphql",
        headers={"Authorization": f"Bearer {gh_token()}"},
        json={"query": query, "variables": variables or {}},
        timeout=15,
    )
    r.raise_for_status()
    data = r.json()
    if "errors" in data:
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data["data"]


_BATCH_PR_QUERY = """
query($owner: String!, $name: String!) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: OPEN, first: 50, orderBy: {field: UPDATED_AT, direction: DESC}) {
      nodes {
        number title url createdAt updatedAt isDraft
        author { login }
        labels(first: 20) { nodes { name } }
        headRefOid baseRefName
        commits(last: 1) {
          nodes { commit { statusCheckRollup { state } } }
        }
        reviewThreads(first: 100) {
          nodes { isResolved isOutdated }
        }
      }
    }
  }
}
"""


def fetch_prs_graphql(repo: str, background: bool = False) -> list:
    cache_key = f"prs_gql:{repo}"
    cached = cache_get(cache_key, TTL_PR_LIST)
    if cached is not None:
        return cached
    if background:
        # Called from background thread — actually fetch and populate cache
        pass
    else:
        # Cache miss on a live request — kick off background fetch, return empty immediately
        threading.Thread(target=fetch_prs_graphql, args=(repo, True), daemon=True).start()
        return []
    try:
        owner, name = repo.split("/", 1)
        data = gh_graphql(_BATCH_PR_QUERY, {"owner": owner, "name": name})
        nodes = data["repository"]["pullRequests"]["nodes"]
        result = []
        for pr in nodes:
            # CI from statusCheckRollup
            commits = pr.get("commits", {}).get("nodes", [])
            ci = "none"
            if commits:
                rollup = commits[0].get("commit", {}).get("statusCheckRollup")
                if rollup:
                    state_raw = (rollup.get("state") or "").upper()
                    ci = {
                        "SUCCESS": "success",
                        "FAILURE": "failure",
                        "ERROR":   "failure",
                        "PENDING": "pending",
                        "EXPECTED":"pending",
                    }.get(state_raw, "none")
            # Unresolved review threads (exclude outdated)
            threads = pr.get("reviewThreads", {}).get("nodes", [])
            unresolved = sum(1 for t in threads if not t["isResolved"] and not t["isOutdated"])
            author_login = (pr.get("author") or {}).get("login", "ghost")
            result.append({
                "number":           pr["number"],
                "title":            pr["title"],
                "author":           author_login,
                "url":              pr["url"],
                "head_sha":         pr["headRefOid"],
                "base_ref":         pr["baseRefName"],
                "created_at":       pr["createdAt"],
                "updated_at":       pr["updatedAt"],
                "labels":           [l["name"] for l in pr.get("labels", {}).get("nodes", [])],
                "draft":            pr.get("isDraft", False),
                "ci":               ci,
                "unresolved_threads": unresolved,
            })
        cache_set(cache_key, result)
        return result
    except Exception:
        traceback.print_exc()
        return []

# ---------------------------------------------------------------------------
# pr-gateway integration
# ---------------------------------------------------------------------------

def fetch_gateway_watches() -> list:
    cached = cache_get("gateway:watches", TTL_GATEWAY)
    if cached is not None:
        return cached
    try:
        r = requests.get(f"{GATEWAY_URL}/watches", auth=gateway_auth(), timeout=30)
        data = r.json() if r.ok else []
        cache_set("gateway:watches", data)
        return data
    except Exception:
        traceback.print_exc()
        return []


def fetch_gateway_history() -> list:
    cached = cache_get("gateway:history", TTL_GATEWAY)
    if cached is not None:
        return cached
    try:
        r = requests.get(f"{GATEWAY_URL}/history", auth=gateway_auth(), timeout=30)
        data = r.json() if r.ok else []
        cache_set("gateway:history", data)
        return data
    except Exception:
        traceback.print_exc()
        return []


def is_pr_watched(repo: str, pr_number: int) -> bool:
    return any(
        w.get("repo") == repo and w.get("pr") == pr_number
        for w in fetch_gateway_watches()
    )


def derive_agent_status(repo: str, pr_number: int) -> dict:
    history = fetch_gateway_history()
    pr_events = [
        e for e in history
        if e.get("repo") == repo and e.get("pr") == pr_number
        and e.get("kind") in ("dispatched", "agent_done")
    ]
    if not pr_events:
        return {"status": "idle", "signal": None, "elapsed_s": None}
    latest = pr_events[0]  # history is newest-first
    if latest["kind"] == "agent_done":
        return {
            "status":    "done" if latest.get("result") == "ok" else "error",
            "signal":    latest.get("signal"),
            "elapsed_s": None,
        }
    elapsed = int(time.time() - latest.get("ts", time.time()))
    return {"status": "running", "signal": latest.get("signal"), "elapsed_s": elapsed}


def register_watch(repo: str, pr_number: int, branch: str = "", route: str = "babysit-pr") -> dict:
    try:
        r = requests.post(
            f"{GATEWAY_URL}/watch",
            auth=gateway_auth(),
            json={
                "repo":    repo,
                "pr":      pr_number,
                "route":   route,
                "branch":  branch,
                "signals": ["*"],
                "deliver": "slack:C0BUH66JL3B",
            },
            timeout=5,
        )
        return r.json()
    except Exception as e:
        return {"ok": False, "message": str(e)}

# ---------------------------------------------------------------------------
# Business logic
# ---------------------------------------------------------------------------

def enrich_prs(prs: list, repo: str) -> list:
    """Enrich a list of PRs with gateway/agent data in one batch fetch."""
    watches = fetch_gateway_watches()
    history = fetch_gateway_history()
    # Build lookup sets once
    watched_prs = {(w.get("repo"), w.get("pr")) for w in watches}
    # Group history events by (repo, pr)
    history_by_pr: dict = {}
    for e in history:
        if e.get("kind") not in ("dispatched", "agent_done"):
            continue
        key = (e.get("repo"), e.get("pr"))
        history_by_pr.setdefault(key, []).append(e)
    for pr in prs:
        num = pr["number"]
        pr["watched"] = (repo, num) in watched_prs
        pr_events = history_by_pr.get((repo, num), [])
        if not pr_events:
            pr["agent_status"] = "idle"
            pr["agent_signal"] = None
            pr["agent_elapsed"] = None
        else:
            latest = pr_events[0]  # newest first
            if latest["kind"] == "agent_done":
                pr["agent_status"] = "done" if latest.get("result") == "ok" else "error"
                pr["agent_signal"] = latest.get("signal")
                pr["agent_elapsed"] = None
            else:
                pr["agent_status"] = "running"
                pr["agent_signal"] = latest.get("signal")
                pr["agent_elapsed"] = int(time.time() - latest.get("ts", time.time()))
    return prs


def enrich_pr(pr: dict, repo: str) -> dict:
    """Enrich a single PR (slower path — fetches watches/history each time)."""
    return enrich_prs([pr], repo)[0]


def categorize_prs(repo: str, prs: list, state: dict) -> dict:
    adopted   = set(state.get("adopted",   {}).get(repo, []))
    dismissed = set(state.get("dismissed", {}).get(repo, []))
    mine, inbox, active = [], [], []
    for pr in prs:
        if pr.get("error"):
            continue
        num    = pr["number"]
        author = pr["author"]
        if author == MY_LOGIN:
            mine.append(pr)
        elif num in adopted:
            active.append(pr)
        elif num not in dismissed:
            inbox.append(pr)
    return {"mine": mine, "inbox": inbox, "active": active}


def _sort_prs(prs: list) -> list:
    return sorted(prs, key=lambda p: p.get("updated_at", ""), reverse=True)


def get_backport_status(repo: str, pr_number: int, branch: str) -> str:
    cache_key = f"backport:{repo}:{pr_number}:{branch}"
    cached = cache_get(cache_key, 300)
    if cached is not None:
        return cached
    try:
        q = f'repo:{repo} is:pr "{branch}" #{pr_number} in:title,body'
        r = requests.get(
            "https://api.github.com/search/issues",
            headers={
                "Authorization": f"Bearer {gh_token()}",
                "Accept": "application/vnd.github+json",
            },
            params={"q": q, "per_page": 5},
            timeout=10,
        )
        if r.ok:
            items = r.json().get("items", [])
            result = ("pending" if any(i["state"] == "open" for i in items)
                      else "done") if items else "missing"
        else:
            result = "missing"
        cache_set(cache_key, result)
        return result
    except Exception:
        return "missing"


def determine_auto_action(pr: dict) -> str:
    ci         = pr.get("ci", "none")
    unresolved = pr.get("unresolved_threads", 0)
    if ci == "failure":
        return "fix-ci"
    elif unresolved and unresolved > 0:
        return "address-reviews"
    elif ci == "success":
        return "push-merge"
    return "chat"

# ---------------------------------------------------------------------------
# Flask routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    return HTML_TEMPLATE, 200, {"Content-Type": "text/html; charset=utf-8"}


@app.route("/api/projects")
def api_projects():
    return jsonify(get_projects())


def _bg_refresh(repo: str):
    """Trigger a background refresh of the GraphQL cache for a repo."""
    cache_invalidate(f"prs_gql:{repo}")
    fetch_prs_graphql(repo)

# ---------------------------------------------------------------------------
# ETag-based server-side poller — one thread per repo, keeps cache hot
# ---------------------------------------------------------------------------

# Per-repo ETag store: repo → last ETag seen on REST /pulls endpoint
_etags: dict[str, str] = {}
_etag_lock = threading.Lock()

POLL_INTERVAL = 30   # seconds between REST ETag checks

def _poll_repo(repo: str):
    """
    Continuously poll GitHub REST for ETag changes on a single repo.
    - On 304 Not Modified: data unchanged, no work needed.
    - On 200: ETag changed → refresh GraphQL cache → SSE broadcast.
    - On error: back off, retry after POLL_INTERVAL * 2.
    """
    owner, name = repo.split("/", 1)
    url = f"https://api.github.com/repos/{owner}/{name}/pulls"
    params = {"state": "open", "per_page": 1, "sort": "updated", "direction": "desc"}

    # Initial fetch to warm cache immediately (no ETag yet → always 200)
    _poll_repo_once(repo, url, params)

    while True:
        time.sleep(POLL_INTERVAL)
        try:
            _poll_repo_once(repo, url, params)
        except Exception as e:
            print(f"[poller] {repo} error: {e}")
            time.sleep(POLL_INTERVAL)   # extra back-off on error


def _poll_repo_once(repo: str, url: str, params: dict):
    """Single ETag poll cycle. Returns True if data changed."""
    with _etag_lock:
        etag = _etags.get(repo, "")

    headers = {
        "Authorization": f"Bearer {gh_token()}",
        "Accept": "application/vnd.github+json",
    }
    if etag:
        headers["If-None-Match"] = etag

    r = requests.get(url, headers=headers, params=params, timeout=15)

    if r.status_code == 304:
        # Unchanged — but still refresh if our GraphQL cache is stale
        with _cache_lock:
            entry = _cache.get(f"prs_gql:{repo}")
            age = time.time() - entry["ts"] if entry else None
        if entry is None or (age is not None and age > TTL_PR_LIST):
            # Cache expired even though GitHub says no change — force refresh
            print(f"[poller] {repo} 304 but cache stale (age={age:.0f}s) — refreshing")
            cache_invalidate(f"prs_gql:{repo}")
            fetch_prs_graphql(repo, background=True)
            sse_broadcast("repo-updated", repo)
        return False

    r.raise_for_status()

    new_etag = r.headers.get("ETag", "")
    with _etag_lock:
        old_etag = _etags.get(repo, "")
        _etags[repo] = new_etag

    # Warm GraphQL cache
    cache_invalidate(f"prs_gql:{repo}")
    fetch_prs_graphql(repo, background=True)

    if new_etag != old_etag:
        print(f"[poller] {repo} changed (ETag {old_etag!r} → {new_etag!r})")
        sse_broadcast("repo-updated", repo)
    else:
        print(f"[poller] {repo} initial warm done")
    return True


def _start_pollers():
    """Launch one daemon poll thread per configured repo."""
    repos = [
        repo_cfg["repo"]
        for project in get_projects()
        for repo_cfg in project.get("repos", [])
    ]
    for repo in repos:
        t = threading.Thread(target=_poll_repo, args=(repo,), daemon=True, name=f"poller-{repo}")
        t.start()
    print(f"[poller] started {len(repos)} repo pollers")

@app.route("/api/prs")
def api_prs():
    repo  = request.args.get("repo", "")
    fresh = request.args.get("fresh", "0") == "1"
    if not repo:
        return jsonify({"error": "repo required"}), 400

    # Cache is kept warm by the ETag poller — serve immediately.
    # ?fresh=1 (manual refresh button) forces a synchronous GraphQL refetch.
    cache_key = f"prs_gql:{repo}"
    if fresh:
        cache_invalidate(cache_key)

    with _cache_lock:
        entry = _cache.get(cache_key)

    if entry is not None:
        prs = entry["data"]
    else:
        # Cache not ready yet (server just started) — kick poller, return empty
        # immediately; SSE will notify the client when data arrives.
        threading.Thread(target=fetch_prs_graphql, args=(repo, True), daemon=True).start()
        prs = []

    state = read_state()
    cats  = categorize_prs(repo, prs, state)

    # Enrich all PRs in one batch (single watches+history fetch)
    all_prs = cats["mine"] + cats["inbox"] + cats["active"]
    enrich_prs(all_prs, repo)

    # Tag each PR with its tab(s)
    mine_nums   = {p["number"] for p in cats["mine"]}
    inbox_nums  = {p["number"] for p in cats["inbox"]}
    active_nums = {p["number"] for p in cats["active"]}

    repo_config = next(
        (r for p in get_projects() for r in p["repos"] if r["repo"] == repo),
        {"backport_branches": []}
    )
    backport_branches = repo_config.get("backport_branches", [])

    result = []
    for pr in _sort_prs(all_prs):
        num = pr["number"]
        tabs = []
        if num in mine_nums:   tabs.append("mine")
        if num in inbox_nums:  tabs.append("inbox")
        if num in active_nums: tabs.append("active")

        # Backport status (cached per branch, fast after first load)
        if num in mine_nums or num in active_nums:
            port_labels     = [l for l in pr.get("labels", []) if l.startswith("port/")]
            branches_needed = list(
                {l[len("port/"):] for l in port_labels} | set(backport_branches)
            )
            if branches_needed:
                bp_status = {b: get_backport_status(repo, num, b) for b in branches_needed}
                if any(s != "done" for s in bp_status.values()):
                    tabs.append("backports")
                    pr["backport_status"] = bp_status

        pr["tabs"] = tabs
        result.append(pr)

    return jsonify(result)


@app.route("/api/pr-detail")
def api_pr_detail():
    repo   = request.args.get("repo", "")
    pr_num = request.args.get("pr", type=int)
    if not repo or pr_num is None:
        return jsonify({"error": "repo and pr required"}), 400
    cache_invalidate(f"prs_gql:{repo}")
    prs = fetch_prs_graphql(repo)
    pr  = next((p for p in prs if p["number"] == pr_num), None)
    if not pr:
        return jsonify({"error": "PR not found"}), 404
    enrich_pr(pr, repo)
    return jsonify(pr)


@app.route("/api/action", methods=["POST"])
def api_action():
    body   = request.get_json() or {}
    repo   = body.get("repo", "")
    pr_num = body.get("pr")
    action = body.get("action", "")
    branch = body.get("branch", "")
    if not repo or pr_num is None or not action:
        return jsonify({"ok": False, "message": "repo, pr, action required"}), 400

    if action == "watch":
        result = register_watch(repo, pr_num, branch)
        cache_invalidate("gateway:")
        return jsonify(result)

    if action == "auto":
        prs = fetch_prs_graphql(repo)
        pr  = next((p for p in prs if p["number"] == pr_num), None)
        if pr:
            action = determine_auto_action(pr)

    # Auto-watch: any triggered action implies the user wants to track this PR
    register_watch(repo, pr_num)
    cache_invalidate("gateway:")

    # Map cockpit action → gateway signal
    ACTION_TO_SIGNAL = {
        "review":   "REVIEW_REQUESTED",
        "fix-ci":   "PUSHED",
        "auto":     "PUSHED",
        "backport": "LABELED",
    }

    try:
        signal = ACTION_TO_SIGNAL.get(action, "PUSHED")
        r = requests.post(
            f"{GATEWAY_URL}/fire",
            json={"repo": repo, "pr": pr_num, "signal": signal},
            auth=gateway_auth(),
            timeout=5,
        )
        gw_data = {}
        try:
            gw_data = r.json()
        except Exception:
            pass
        return jsonify({
            "ok":            r.ok,
            "message":       gw_data.get("message", f"Triggered {action} for {repo}#{pr_num}"),
            "hermes_status": r.status_code,
            "launched_at":   time.time(),
        })
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500


@app.route("/api/adopt", methods=["POST"])
def api_adopt():
    body   = request.get_json() or {}
    repo   = body.get("repo", "")
    pr_num = body.get("pr")
    if not repo or pr_num is None:
        return jsonify({"ok": False, "message": "repo and pr required"}), 400
    state     = read_state()
    adopted   = state.setdefault("adopted", {})
    repo_list = adopted.setdefault(repo, [])
    if pr_num not in repo_list:
        repo_list.append(pr_num)
    write_state(state)
    register_watch(repo, pr_num)
    cache_invalidate(f"prs_gql:{repo}")
    cache_invalidate("gateway:")
    return jsonify({"ok": True, "message": f"Adopted {repo}#{pr_num}"})


@app.route("/api/dismiss", methods=["POST"])
def api_dismiss():
    body   = request.get_json() or {}
    repo   = body.get("repo", "")
    pr_num = body.get("pr")
    if not repo or pr_num is None:
        return jsonify({"ok": False, "message": "repo and pr required"}), 400
    state     = read_state()
    dismissed = state.setdefault("dismissed", {})
    repo_list = dismissed.setdefault(repo, [])
    if pr_num not in repo_list:
        repo_list.append(pr_num)
    write_state(state)
    cache_invalidate(f"prs_gql:{repo}")
    return jsonify({"ok": True, "message": f"Dismissed {repo}#{pr_num}"})


@app.route("/api/sessions")
def api_sessions():
    """List all sessions for a given repo+PR, newest first."""
    repo   = request.args.get("repo", "")
    pr_num = request.args.get("pr", type=int)
    if not repo or pr_num is None:
        return jsonify({"error": "repo and pr required"}), 400
    try:
        db = sqlite3.connect(STATE_DB, check_same_thread=False)
        repo_name = repo.split("/")[-1]
        rows = db.execute("""
            SELECT id, started_at, ended_at, title
            FROM sessions
            WHERE (session_key LIKE ? AND session_key LIKE ?)
               OR (title LIKE ? AND title LIKE ?)
               OR (title LIKE ?)
            ORDER BY started_at DESC
            LIMIT 50
        """, (
            f"%{repo_name}%", f"%{pr_num}%",
            f"%#{pr_num}%",   f"%{repo_name}%",
            f"%#%{pr_num}%",
        )).fetchall()
        db.close()
        result = []
        for sid, started, ended, title in rows:
            result.append({
                "id":         sid,
                "started_at": started,
                "ended_at":   ended,
                "title":      title,
                "status":     "done" if ended else "running",
            })
        return jsonify(result)
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/transcript")
def api_transcript():
    repo      = request.args.get("repo", "")
    pr_num    = request.args.get("pr", type=int)
    after     = request.args.get("after", type=float)
    session_id = request.args.get("session_id", "")   # load a specific session directly
    if not repo or pr_num is None:
        return jsonify({"error": "repo and pr required"}), 400
    try:
        db = sqlite3.connect(STATE_DB, check_same_thread=False)
        repo_name = repo.split("/")[-1]
        if session_id:
            rows = db.execute("""
                SELECT id, started_at, ended_at, title, session_key
                FROM sessions WHERE id=?
            """, (session_id,)).fetchall()
        else:
            after_clause = "AND CAST(started_at AS REAL) > ?" if after else ""
            after_param  = [after] if after else []
            rows = db.execute(f"""
                SELECT id, started_at, ended_at, title, session_key
                FROM sessions
                WHERE ((session_key LIKE ? AND session_key LIKE ?)
                   OR (title LIKE ? AND title LIKE ?)
                   OR (title LIKE ?))
                {after_clause}
                ORDER BY started_at DESC
                LIMIT 1
            """, [
                f"%{repo_name}%", f"%{pr_num}%",
                f"%#{pr_num}%",   f"%{repo_name}%",
                f"%#%{pr_num}%",
            ] + after_param).fetchall()
        if not rows:
            return jsonify({"session_id": None, "messages": [], "status": "no_session"})
        sid, started_at, ended_at, title, session_key = rows[0]
        msgs = db.execute("""
            SELECT role, content, timestamp
            FROM messages
            WHERE session_id=? AND role IN ('user','assistant')
            ORDER BY display_order
        """, (sid,)).fetchall()
        result = []
        for role, content, ts in msgs:
            text = ""
            if content:
                try:
                    c = json.loads(content)
                    if isinstance(c, list):
                        text = " ".join(
                            x.get("text", "") if isinstance(x, dict) else str(x)
                            for x in c
                        )
                    else:
                        text = str(c)
                except Exception:
                    text = str(content)
            result.append({"role": role, "text": text.strip(), "ts": ts})
        db.close()
        return jsonify({
            "session_id": sid,
            "title":      title,
            "started_at": started_at,
            "ended_at":   ended_at,
            "status":     "done" if ended_at else "running",
            "messages":   result,
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/transcript/stream")
def api_transcript_stream():
    """SSE endpoint — push new transcript messages as they appear in state.db.

    Query params:
      session_id  — required, the session to tail
      since       — optional int, display_order of the last message already seen
                    (client sends this to avoid re-receiving messages on reconnect)

    Events:
      (default)   — data: JSON {role, text, ts}  (one per new message)
      status      — data: JSON {status}  sent when session ends
      ": heartbeat" comment every 20s to keep the connection alive
    """
    session_id = request.args.get("session_id", "")
    since      = request.args.get("since", type=int, default=0)
    if not session_id:
        return Response("session_id required", status=400)

    def generate():
        last_order = since
        consecutive_errors = 0
        idle_ticks = 0
        while True:
            try:
                db = sqlite3.connect(STATE_DB, check_same_thread=False)
                db.row_factory = sqlite3.Row

                # Fetch messages newer than last_order
                rows = db.execute("""
                    SELECT role, content, timestamp, display_order
                    FROM messages
                    WHERE session_id=? AND role IN ('user','assistant')
                      AND active=1 AND display_order > ?
                    ORDER BY display_order
                """, (session_id, last_order)).fetchall()

                for row in rows:
                    last_order = row["display_order"]
                    text = ""
                    content = row["content"]
                    if content:
                        try:
                            c = json.loads(content)
                            if isinstance(c, list):
                                text = " ".join(
                                    x.get("text", "") if isinstance(x, dict) else str(x)
                                    for x in c
                                )
                            else:
                                text = str(c)
                        except Exception:
                            text = str(content)
                    msg = {"role": row["role"], "text": text.strip(), "ts": row["timestamp"]}
                    yield f"data: {json.dumps(msg)}\n\n"
                    idle_ticks = 0

                # Check if session ended
                sess = db.execute(
                    "SELECT ended_at, end_reason FROM sessions WHERE id=?",
                    (session_id,)
                ).fetchone()
                db.close()

                if sess and sess["ended_at"] is not None:
                    end_reason = sess["end_reason"] or ""
                    status = "error" if "error" in end_reason.lower() else "done"
                    yield f"event: status\ndata: {json.dumps({'status': status})}\n\n"
                    return

                consecutive_errors = 0
            except Exception as e:
                consecutive_errors += 1
                print(f"[tx-stream] error for {session_id}: {e}")
                if consecutive_errors > 5:
                    yield f"event: status\ndata: {json.dumps({'status': 'error'})}\n\n"
                    return

            time.sleep(1)
            idle_ticks += 1
            # Heartbeat every 20s to keep proxies alive
            if idle_ticks % 20 == 0:
                yield ": heartbeat\n\n"

    return Response(
        stream_with_context(generate()),
        content_type="text/event-stream",
        headers={
            "Cache-Control":     "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.route("/api/cancel", methods=["POST"])
def api_cancel():
    body   = request.get_json() or {}
    repo   = body.get("repo", "")
    pr_num = body.get("pr")
    if not repo or pr_num is None:
        return jsonify({"ok": False, "message": "repo and pr required"}), 400
    try:
        # Signal pr-gateway to mark agent done (interrupt)
        r = requests.post(
            f"{GATEWAY_URL}/agent-done",
            json={"repo": repo, "pr": pr_num, "route": "babysit-pr", "status": "error"},
            auth=_gw_auth(),
            timeout=5,
        )
        cache_invalidate("gateway:")
        return jsonify({"ok": True, "message": f"Cancelled agent for {repo}#{pr_num}", "gateway": r.json()})
    except Exception as e:
        return jsonify({"ok": False, "message": str(e)}), 500



# ---------------------------------------------------------------------------
# Tasks API (Hermes session-backed chat tasks)
# ---------------------------------------------------------------------------

@app.route("/api/tasks", methods=["GET"])
def api_tasks_list():
    project = request.args.get("project", "")
    with _DB_LOCK:
        conn = _db_conn()
        if project:
            rows = conn.execute(
                "SELECT * FROM cockpit_tasks WHERE project=? ORDER BY updated_at DESC",
                (project,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM cockpit_tasks ORDER BY updated_at DESC"
            ).fetchall()
        result = [dict(r) for r in rows]
        # Attach message count
        for t in result:
            cnt = conn.execute(
                "SELECT COUNT(*) as n FROM cockpit_task_messages WHERE task_id=?",
                (t["id"],)
            ).fetchone()
            t["message_count"] = cnt["n"] if cnt else 0
        conn.close()
    return jsonify(result)


@app.route("/api/tasks", methods=["POST"])
def api_tasks_create():
    """Create a new task + send first message to Hermes."""
    body    = request.get_json() or {}
    title   = body.get("title", "").strip()
    project = body.get("project", "").strip()
    message = body.get("message", "").strip()
    if not title or not message:
        return jsonify({"ok": False, "message": "title and message required"}), 400

    task_id    = f"task-{int(time.time() * 1000)}"
    now        = time.time()

    # Inject project context into the first message
    context_prefix = ""
    if project:
        context_prefix = f"[Project context: {project}]\n\n"
    full_message = context_prefix + message

    try:
        reply, session_id = _hermes_chat(
            [{"role": "user", "content": full_message}],
            session_id=None,
        )
    except Exception as e:
        return jsonify({"ok": False, "message": f"Hermes error: {e}"}), 500

    with _DB_LOCK:
        conn = _db_conn()
        conn.execute(
            """INSERT INTO cockpit_tasks (id, title, project, created_at, updated_at, status, hermes_session_id)
               VALUES (?, ?, ?, ?, ?, 'open', ?)""",
            (task_id, title, project, now, now, session_id),
        )
        conn.execute(
            "INSERT INTO cockpit_task_messages (task_id, role, content, ts) VALUES (?, 'user', ?, ?)",
            (task_id, message, now),
        )
        conn.execute(
            "INSERT INTO cockpit_task_messages (task_id, role, content, ts) VALUES (?, 'assistant', ?, ?)",
            (task_id, reply, time.time()),
        )
        conn.commit()
        conn.close()

    return jsonify({"ok": True, "task_id": task_id, "session_id": session_id, "reply": reply})


@app.route("/api/tasks/<task_id>/messages", methods=["GET"])
def api_task_messages(task_id):
    with _DB_LOCK:
        conn = _db_conn()
        task = conn.execute(
            "SELECT * FROM cockpit_tasks WHERE id=?", (task_id,)
        ).fetchone()
        if not task:
            conn.close()
            return jsonify({"error": "not found"}), 404
        msgs = conn.execute(
            "SELECT role, content, ts FROM cockpit_task_messages WHERE task_id=? ORDER BY id",
            (task_id,)
        ).fetchall()
        conn.close()
    return jsonify({
        "task": dict(task),
        "messages": [dict(m) for m in msgs],
    })


@app.route("/api/tasks/<task_id>/message", methods=["POST"])
def api_task_send(task_id):
    """Send a follow-up message, resuming the Hermes session."""
    body    = request.get_json() or {}
    message = body.get("message", "").strip()
    if not message:
        return jsonify({"ok": False, "message": "message required"}), 400

    with _DB_LOCK:
        conn = _db_conn()
        task = conn.execute(
            "SELECT * FROM cockpit_tasks WHERE id=?", (task_id,)
        ).fetchone()
        conn.close()

    if not task:
        return jsonify({"ok": False, "message": "task not found"}), 404

    task = dict(task)
    session_id = task.get("hermes_session_id")
    now = time.time()

    try:
        reply, new_session_id = _hermes_chat(
            [{"role": "user", "content": message}],
            session_id=session_id,
        )
    except Exception as e:
        return jsonify({"ok": False, "message": f"Hermes error: {e}"}), 500

    with _DB_LOCK:
        conn = _db_conn()
        conn.execute(
            "INSERT INTO cockpit_task_messages (task_id, role, content, ts) VALUES (?, 'user', ?, ?)",
            (task_id, message, now),
        )
        conn.execute(
            "INSERT INTO cockpit_task_messages (task_id, role, content, ts) VALUES (?, 'assistant', ?, ?)",
            (task_id, reply, time.time()),
        )
        conn.execute(
            "UPDATE cockpit_tasks SET updated_at=?, hermes_session_id=? WHERE id=?",
            (time.time(), new_session_id, task_id),
        )
        conn.commit()
        conn.close()

    return jsonify({"ok": True, "reply": reply, "session_id": new_session_id})


@app.route("/api/tasks/<task_id>/status", methods=["PATCH"])
def api_task_status(task_id):
    body   = request.get_json() or {}
    status = body.get("status", "")
    if status not in ("open", "done"):
        return jsonify({"ok": False, "message": "status must be open or done"}), 400
    with _DB_LOCK:
        conn = _db_conn()
        conn.execute(
            "UPDATE cockpit_tasks SET status=?, updated_at=? WHERE id=?",
            (status, time.time(), task_id),
        )
        conn.commit()
        conn.close()
    return jsonify({"ok": True})


@app.route("/api/tasks/<task_id>", methods=["DELETE"])
def api_task_delete(task_id):
    with _DB_LOCK:
        conn = _db_conn()
        conn.execute("DELETE FROM cockpit_task_messages WHERE task_id=?", (task_id,))
        conn.execute("DELETE FROM cockpit_tasks WHERE id=?", (task_id,))
        conn.commit()
        conn.close()
    return jsonify({"ok": True})


@app.route("/api/gateway-status")
def api_gateway_status():
    watches = fetch_gateway_watches()
    history = fetch_gateway_history()[:50]
    return jsonify({"watches": watches, "recent_history": history})


@app.route("/api/invalidate-cache", methods=["POST"])
def api_invalidate_cache():
    cache_invalidate()
    return jsonify({"ok": True, "message": "Cache cleared"})


@app.route("/api/stream")
def api_stream():
    """SSE endpoint — push 'repo-updated' events when the ETag poller detects changes."""
    q = sse_subscribe()

    def generate():
        # Send a heartbeat comment every 25s to keep the connection alive
        # through proxies (pr-gateway has a 60s timeout — 25s is safe)
        try:
            yield ": heartbeat\n\n"
            while True:
                try:
                    msg = q.get(timeout=25)
                    yield msg
                except queue.Empty:
                    yield ": heartbeat\n\n"
        finally:
            sse_unsubscribe(q)

    return Response(
        stream_with_context(generate()),
        content_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",   # disable nginx buffering if applicable
        },
    )

# ---------------------------------------------------------------------------
# HTML Template
# Note: All { } in CSS/JS that are NOT Jinja2 must be doubled: {{ and }}
# ---------------------------------------------------------------------------

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>OSS Cockpit</title>
  <style>
    :root {
      --bg: #0d1117; --bg2: #161b22; --bg3: #21262d;
      --border: #30363d; --text: #c9d1d9; --dim: #8b949e;
      --green: #3fb950; --red: #f85149; --yellow: #d29922;
      --blue: #58a6ff; --orange: #f0883e; --purple: #bc8cff;
    }
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
    body { background: var(--bg); color: var(--text); font-family: system-ui, -apple-system, sans-serif; font-size: 14px; }
    a { color: var(--blue); text-decoration: none; }
    a:hover { text-decoration: underline; }

    /* Header */
    header {
      background: var(--bg2); border-bottom: 1px solid var(--border);
      padding: 0.6rem 1.5rem; display: flex; align-items: center; gap: 1rem;
    }
    h1 { font-size: 1rem; font-weight: 700; color: var(--blue); white-space: nowrap; }
    #refresh-info { font-size: 0.75rem; color: var(--dim); margin-left: auto; display: flex; align-items: center; gap: 0.5rem; }

    /* Project bar */
    #project-bar {
      background: var(--bg2); border-bottom: 1px solid var(--border);
      padding: 0.5rem 1.5rem; display: flex; align-items: center; gap: 0.6rem; flex-wrap: wrap;
    }
    select {
      background: var(--bg3); color: var(--text); border: 1px solid var(--border);
      border-radius: 5px; padding: 4px 8px; font-size: 0.82rem; cursor: pointer;
    }
    .tab-btn {
      background: none; border: none; color: var(--dim); cursor: pointer;
      padding: 0.35rem 0.7rem; border-radius: 6px; font-size: 0.82rem; border: 1px solid transparent;
    }
    .tab-btn:hover { color: var(--text); background: var(--bg3); }
    .tab-btn.active { background: var(--bg3); color: var(--text); border-color: var(--border); }
    .tab-count { background: var(--bg); border-radius: 999px; padding: 1px 6px; font-size: 0.7rem; margin-left: 4px; color: var(--dim); }

    /* PR list */
    #pr-list { padding: 1rem 1.5rem; display: flex; flex-direction: column; gap: 0.6rem; max-width: 1240px; }

    /* PR list + transcript split layout */
    #pr-tx-wrap { display: flex; gap: 1rem; padding: 0 1.5rem 1rem; max-width: 1560px; }
    #pr-tx-wrap #pr-list { padding: 0; flex: 1; min-width: 0; max-width: none; }
    #tx-resizer {
      flex: none; width: 5px; cursor: col-resize; border-radius: 3px;
      background: var(--border); transition: background 0.15s;
      display: none; align-self: stretch; margin: 0 -2px;
    }
    #tx-resizer:hover, #tx-resizer.dragging { background: var(--blue); }
    #tx-resizer.visible { display: block; }
    #tx-panel {
      flex: none; width: 420px; display: none; flex-direction: column;
      background: var(--bg2); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.8rem 1rem; gap: 0.5rem; max-height: calc(100vh - 160px);
      position: sticky; top: 1rem;
    }
    #tx-panel.visible { display: flex; }
    #tx-panel-header { display: flex; align-items: flex-start; justify-content: space-between; gap: 0.5rem; }
    #tx-panel-title  { font-size: 0.82rem; font-weight: 700; color: var(--text); flex: 1; min-width: 0; word-break: break-word; }
    #tx-panel-status { font-size: 0.72rem; color: var(--dim); margin-top: 2px; }
    #tx-panel-body   { flex: 1; overflow-y: auto; font-size: 0.77rem; font-family: ui-monospace, monospace; }
    #tx-panel-empty  { color: var(--dim); font-size: 0.82rem; padding: 2rem; text-align: center; }
    .pr-card {
      background: var(--bg2); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.85rem 1rem;
    }
    .pr-card:hover { border-color: #444c56; }
    .pr-header { display: flex; align-items: baseline; gap: 0.5rem; flex-wrap: wrap; }
    .pr-title { font-weight: 600; color: var(--blue); font-size: 0.9rem; }
    .pr-num { color: var(--dim); font-size: 0.78rem; white-space: nowrap; }
    .draft-badge {
      background: var(--bg3); border: 1px solid var(--border); color: var(--dim);
      border-radius: 4px; padding: 1px 6px; font-size: 0.68rem; white-space: nowrap;
    }
    .pr-meta {
      display: flex; gap: 0.65rem; align-items: center; margin-top: 0.35rem;
      font-size: 0.78rem; color: var(--dim); flex-wrap: wrap;
    }
    .ci-green { color: var(--green); }
    .ci-red   { color: var(--red); }
    .ci-yellow{ color: var(--yellow); }
    .thread-badge {
      background: #2a1500; border: 1px solid var(--orange); color: var(--orange);
      border-radius: 999px; padding: 1px 7px; font-size: 0.72rem; font-weight: 600;
    }
    .pill {
      display: inline-flex; align-items: center; gap: 0.25rem;
      border-radius: 999px; padding: 2px 10px; font-size: 0.72rem; font-weight: 600;
    }
    .pill-running { background: #2d2a0a; color: var(--yellow); border: 1px solid var(--yellow); }
    .pill-done    { background: #0a2a14; color: var(--green);  border: 1px solid var(--green); }
    .pill-error   { background: #2a0a0a; color: var(--red);    border: 1px solid var(--red); }
    .pill-idle    { color: var(--dim); font-size: 0.72rem; }
    .pr-labels { display: flex; gap: 0.3rem; margin-top: 0.3rem; flex-wrap: wrap; }
    .label-badge {
      background: var(--bg3); border: 1px solid var(--border);
      border-radius: 999px; padding: 1px 7px; font-size: 0.68rem; color: var(--dim);
    }
    .label-port { border-color: #5a3a1a; color: var(--orange); background: #1a0f00; }
    .pr-actions { display: flex; gap: 0.35rem; margin-top: 0.6rem; flex-wrap: wrap; align-items: center; }
    .btn {
      cursor: pointer; border: 1px solid var(--border); border-radius: 5px;
      padding: 3px 10px; font-size: 0.75rem; background: var(--bg3); color: var(--text);
      white-space: nowrap;
    }
    .btn:hover { border-color: var(--blue); color: var(--blue); }
    .btn-auto { border-color: #3a1a5a; color: var(--purple); background: #150a22; }
    .btn-auto:hover { background: #1f0f33; border-color: var(--purple); }
    .btn-adopt { border-color: #1a3a5a; color: var(--blue); background: #0a1522; }
    .btn-adopt:hover { background: #0f1f33; }
    .btn-dim { color: var(--dim); }
    .btn-watched { border-color: var(--green); color: var(--green); }
    .bp-row { display: flex; gap: 0.6rem; align-items: center; margin-top: 0.4rem; flex-wrap: wrap; font-size: 0.78rem; }
    .bp-label { color: var(--dim); }
    .bp-done    { color: var(--green); }
    .bp-pending { color: var(--yellow); }
    .bp-missing { color: var(--red); }
    .empty-state { color: var(--dim); text-align: center; padding: 3rem 1rem; font-size: 0.85rem; }
    .loading    { color: var(--dim); text-align: center; padding: 2rem; font-size: 0.85rem; }
    .error-state { color: var(--red); text-align: center; padding: 2rem; font-size: 0.82rem; }

    .btn-cancel { border-color: var(--red); color: var(--red); background: #1a0505; }
    .btn-cancel:hover { background: #2a0808; }
    .btn:disabled, .btn[disabled] { opacity: 0.35; cursor: not-allowed; pointer-events: none; }

    /* Modal */
    .modal-backdrop {
      display: none; position: fixed; inset: 0; background: rgba(0,0,0,0.65);
      z-index: 2000; align-items: center; justify-content: center;
    }
    .modal-backdrop.open { display: flex; }
    .modal {
      background: var(--bg2); border: 1px solid var(--border); border-radius: 10px;
      padding: 1.5rem; max-width: 520px; width: 90%; box-shadow: 0 8px 32px rgba(0,0,0,0.5);
    }
    .modal h3 { font-size: 0.95rem; margin-bottom: 0.6rem; color: var(--text); }
    .modal p  { font-size: 0.82rem; color: var(--dim); margin-bottom: 1rem; }
    .modal-actions { display: flex; gap: 0.5rem; justify-content: flex-end; }

    /* Transcript modal */
    .transcript-body {
      max-height: 60vh; overflow-y: auto; background: var(--bg); border: 1px solid var(--border);
      border-radius: 6px; padding: 0.75rem; font-size: 0.78rem; margin-bottom: 1rem;
      font-family: ui-monospace, monospace;
    }
    .tx-msg { margin-bottom: 0.6rem; }
    .tx-role { font-weight: 700; margin-bottom: 0.15rem; display: flex; justify-content: space-between; align-items: baseline; }
    .tx-role.user      { color: var(--blue); }
    .tx-role.assistant { color: var(--green); }
    .tx-ts { font-weight: 400; font-size: 0.72rem; color: var(--dim); margin-left: 0.5rem; }
    .tx-text { white-space: pre-wrap; word-break: break-word; color: var(--text); line-height: 1.4; }
    .tx-status { color: var(--yellow); font-size: 0.75rem; margin-bottom: 0.5rem; }

    #toast { position: fixed; bottom: 1.5rem; right: 1.5rem; z-index: 1000; display: flex; flex-direction: column; gap: 0.4rem; }
    .toast-item {
      background: var(--bg2); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.55rem 1rem; font-size: 0.82rem; min-width: 220px;
      transition: opacity 0.3s;
    }
    .toast-ok  { border-color: var(--green); color: var(--green); }
    .toast-err { border-color: var(--red); color: var(--red); }

    /* Tasks tab */
    #tasks-panel { padding: 1rem 1.5rem; max-width: 1100px; display: none; }
    #tasks-panel.visible { display: flex; gap: 1rem; }
    #task-list-col { width: 280px; flex-shrink: 0; display: flex; flex-direction: column; gap: 0.5rem; }
    .task-item {
      background: var(--bg2); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.6rem 0.8rem; cursor: pointer; transition: border-color 0.15s;
    }
    .task-item:hover { border-color: var(--blue); }
    .task-item.active { border-color: var(--blue); background: #0d1a2e; }
    .task-item.done { opacity: 0.5; }
    .task-title { font-size: 0.85rem; font-weight: 600; color: var(--text); }
    .task-meta  { font-size: 0.72rem; color: var(--dim); margin-top: 0.2rem; }
    .task-status-badge {
      font-size: 0.65rem; border-radius: 999px; padding: 1px 6px; margin-left: 4px;
      border: 1px solid;
    }
    .task-status-open { color: var(--green); border-color: var(--green); }
    .task-status-done { color: var(--dim);   border-color: var(--dim); }
    .new-task-form {
      background: var(--bg2); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.7rem; display: flex; flex-direction: column; gap: 0.4rem;
    }
    .new-task-form input, .new-task-form textarea {
      background: var(--bg3); color: var(--text); border: 1px solid var(--border);
      border-radius: 5px; padding: 5px 8px; font-size: 0.82rem; width: 100%;
      resize: vertical; font-family: inherit;
    }
    .new-task-form input:focus, .new-task-form textarea:focus {
      outline: none; border-color: var(--blue);
    }
    #task-chat-col { flex: 1; display: flex; flex-direction: column; gap: 0.5rem; min-width: 0; }
    #task-chat-header { display: flex; align-items: center; gap: 0.5rem; }
    #task-chat-title { font-size: 0.95rem; font-weight: 600; color: var(--text); }
    #task-chat-messages {
      background: var(--bg2); border: 1px solid var(--border); border-radius: 8px;
      padding: 0.75rem; flex: 1; overflow-y: auto; max-height: 65vh;
      display: flex; flex-direction: column; gap: 0.75rem; min-height: 200px;
    }
    .chat-msg { display: flex; flex-direction: column; gap: 0.15rem; }
    .chat-msg-role { font-size: 0.72rem; font-weight: 700; }
    .chat-msg-role.user { color: var(--blue); }
    .chat-msg-role.assistant { color: var(--green); }
    .chat-msg-text {
      font-size: 0.82rem; white-space: pre-wrap; word-break: break-word;
      color: var(--text); line-height: 1.5;
    }
    #task-input-row { display: flex; gap: 0.4rem; align-items: flex-end; }
    #task-input {
      flex: 1; background: var(--bg2); color: var(--text); border: 1px solid var(--border);
      border-radius: 6px; padding: 7px 10px; font-size: 0.85rem; resize: none;
      font-family: inherit; min-height: 40px; max-height: 160px;
    }
    #task-input:focus { outline: none; border-color: var(--blue); }
    .btn-send { background: var(--blue); color: #0d1117; border: none; border-radius: 6px;
      padding: 7px 14px; font-size: 0.82rem; font-weight: 600; cursor: pointer; }
    .btn-send:hover { background: #79b8ff; }
    .btn-send:disabled { opacity: 0.4; cursor: not-allowed; }
    .chat-thinking { color: var(--yellow); font-size: 0.78rem; font-style: italic; }
  </style>
</head>
<body>

<header>
  <h1>&#9881; OSS Cockpit</h1>
  <div id="refresh-info">
    <span id="sse-status" title="Live update connection status">&#128994; Live</span>
    <button class="btn" onclick="manualRefresh()" style="font-size:0.72rem;padding:2px 8px" title="Force a full refresh from GitHub right now">&#8635; Now</button>
  </div>
</header>

<div id="project-bar">
  <select id="repo-select" onchange="switchRepo(this.value)" title="Select repository"></select>
  <span style="color:var(--border)">|</span>
  <button class="tab-btn active" id="tab-mine"      onclick="switchTab('mine')"      title="PRs you authored — monitor CI, reviews, and merge status">My PRs</button>
  <button class="tab-btn"        id="tab-inbox"     onclick="switchTab('inbox')"     title="PRs from others that need your attention — review, adopt or dismiss">Inbox</button>
  <button class="tab-btn"        id="tab-active"    onclick="switchTab('active')"    title="PRs you adopted from others — treated like your own">Active</button>
  <button class="tab-btn"        id="tab-backports" onclick="switchTab('backports')" title="PRs that need a backport to a maintenance branch">Backports</button>
  <button class="tab-btn"        id="tab-tasks"     onclick="switchTab('tasks')"     title="Hermes chat tasks — start project-scoped tasks backed by Hermes sessions">&#129302; Tasks</button>
  <button class="btn btn-dim" style="margin-left:auto;font-size:0.72rem" onclick="invalidateCache()">&#128260; Flush cache</button>
</div>

<div id="pr-tx-wrap">
<div id="pr-list"><div class="loading">Loading&hellip;</div></div>

<!-- Resizer handle -->
<div id="tx-resizer" title="Drag to resize"></div>

<!-- Transcript side panel -->
<div id="tx-panel">
  <div id="tx-panel-header">
    <div>
      <div id="tx-panel-title"></div>
      <div id="tx-panel-status"></div>
    </div>
    <button onclick="closeTranscript()" style="background:none;border:none;color:var(--dim);font-size:1.2rem;cursor:pointer;padding:0;line-height:1;flex-shrink:0" title="Close">&times;</button>
  </div>
  <div id="tx-panel-body">
    <div id="tx-panel-empty">Select a PR session to view.</div>
  </div>
</div>
</div>

<div id="tasks-panel">
  <!-- Left column: task list + new task form -->
  <div id="task-list-col">
    <div class="new-task-form">
      <input id="new-task-title" type="text" placeholder="Task title…" maxlength="120">
      <textarea id="new-task-msg" rows="3" placeholder="First message to Hermes…"></textarea>
      <button class="btn" id="new-task-btn" onclick="createTask()" style="align-self:flex-end">+ New task</button>
    </div>
    <div id="task-items"><div class="loading">Loading tasks…</div></div>
  </div>
  <!-- Right column: chat view -->
  <div id="task-chat-col">
    <div id="task-chat-header" style="display:none">
      <span id="task-chat-title"></span>
      <span style="margin-left:auto;display:flex;gap:0.4rem">
        <button class="btn" id="task-done-btn" onclick="toggleTaskDone()" title="Mark task done/open" style="font-size:0.72rem">Mark done</button>
        <button class="btn btn-dim" onclick="deleteTask()" title="Delete this task" style="font-size:0.72rem">Delete</button>
      </span>
    </div>
    <div id="task-chat-messages" style="display:none"></div>
    <div id="task-input-row" style="display:none">
      <textarea id="task-input" rows="2" placeholder="Message…"></textarea>
      <button class="btn-send" id="task-send-btn" onclick="sendTaskMessage()">Send</button>
    </div>
    <div id="task-chat-empty" style="color:var(--dim);font-size:0.85rem;padding:2rem;text-align:center">
      Select a task or create a new one.
    </div>
  </div>
</div>
<div id="toast"></div>

<script>
const BASE = window.location.pathname.replace(/\/cockpit.*/, '/cockpit');

let currentRepo = '';
let currentTab  = 'mine';

// ── API helper ──────────────────────────────────────────────────────────────
async function api(path, opts) {
  const r = await fetch(BASE + path, opts || {});
  if (!r.ok) {
    const t = await r.text();
    throw new Error(r.status + ' ' + t.slice(0, 200));
  }
  return r.json();
}

// ── Init ────────────────────────────────────────────────────────────────────
async function init() {
  try {
    const projects = await api('/api/projects');
    const sel = document.getElementById('repo-select');
    sel.innerHTML = '';
    for (const proj of projects) {
      const grp = document.createElement('optgroup');
      grp.label = proj.label;
      for (const r of proj.repos) {
        const opt = document.createElement('option');
        opt.value = r.repo;
        opt.textContent = r.repo.replace('apache/', '');
        grp.appendChild(opt);
      }
      sel.appendChild(grp);
    }
    if (sel.options.length > 0) {
      // Restore from URL hash if present and valid
      const h = readHash();
      let targetRepo = sel.options[0].value;
      let targetTab  = 'mine';
      if (h) {
        const opts = Array.from(sel.options).map(o => o.value);
        if (opts.includes(h.repo)) targetRepo = h.repo;
        const validTabs = ['mine', 'active', 'inbox', 'other', 'tasks'];
        if (validTabs.includes(h.tab)) targetTab = h.tab;
      }
      currentRepo = targetRepo;
      sel.value   = targetRepo;
      await loadPRs();
      if (targetTab !== 'mine') switchTab(targetTab);
      else pushHash(targetRepo, 'mine');
    }
  } catch(e) {
    document.getElementById('pr-list').innerHTML =
      `<div class="error-state">Failed to load projects: ${escapeHtml(String(e))}</div>`;
  }
  startSSE();
}

// ── URL hash navigation ──────────────────────────────────────────────────────
function pushHash(repo, tab) {
  const hash = '#' + encodeURIComponent(repo) + '/' + (tab || 'mine');
  if (location.hash !== hash) history.replaceState(null, '', hash);
}

function readHash() {
  // Format: #<encoded-repo>/<tab>  e.g. #apache%2Fmaven/active
  const h = location.hash.slice(1);
  if (!h) return null;
  const slash = h.lastIndexOf('/');
  if (slash < 1) return null;
  const repo = decodeURIComponent(h.slice(0, slash));
  const tab  = h.slice(slash + 1);
  return { repo, tab };
}

// ── Navigation ──────────────────────────────────────────────────────────────
function switchRepo(repo) {
  currentRepo = repo;
  currentTab  = 'mine';
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-mine').classList.add('active');
  pushHash(repo, 'mine');
  loadPRs();
}

function switchTab(tab) {
  currentTab = tab;
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-' + tab).classList.add('active');
  pushHash(currentRepo, tab);

  const prListEl    = document.getElementById('pr-list');
  const tasksPanelEl = document.getElementById('tasks-panel');

  if (tab === 'tasks') {
    prListEl.style.display    = 'none';
    tasksPanelEl.classList.add('visible');
    loadTasks();
    return;
  }

  prListEl.style.display = '';
  tasksPanelEl.classList.remove('visible');

  // If data is already cached for this repo, filter instantly — no network call
  if (_prCache[currentRepo]) {
    _lastLoadedTab = tab;
    renderCurrentTab();
  } else {
    loadPRs();
  }
}

// ── Load & render ───────────────────────────────────────────────────────────
let _lastLoadedRepo = '';
let _lastLoadedTab  = '';

let _prCache = {};   // repo → full PR list from server

async function loadPRs(forceFresh) {
  const isNewRepo = currentRepo !== _lastLoadedRepo;
  if (isNewRepo || forceFresh) {
    // Only show spinner on actual repo switch or force-refresh, not tab switch
    document.getElementById('pr-list').innerHTML = '<div class="loading">Loading&hellip;</div>';
  }
  _lastLoadedRepo = currentRepo;
  _lastLoadedTab  = currentTab;

  const freshParam = forceFresh ? '&fresh=1' : '';
  if (forceFresh || !_prCache[currentRepo]) {
    if (forceFresh) delete _prCache[currentRepo];
    try {
      const data = await api('/api/prs?repo=' + encodeURIComponent(currentRepo) + freshParam);
      _prCache[currentRepo] = Array.isArray(data) ? data : [];
    } catch(e) {
      document.getElementById('pr-list').innerHTML =
        `<div class="error-state">Error: ${escapeHtml(String(e))}</div>`;
      return;
    }
  }
  renderCurrentTab();
}

function renderCurrentTab() {
  const all = _prCache[currentRepo] || [];
  const prs = all.filter(pr => (pr.tabs || []).includes(currentTab));
  renderPRList(prs);
}

function renderPRList(prs, silent) {
  const el = document.getElementById('pr-list');
  if (!Array.isArray(prs) || prs.length === 0) {
    if (!silent) el.innerHTML = '<div class="empty-state">No PRs in this category.</div>';
    return;
  }
  el.innerHTML = prs.map(pr => renderPRCard(pr, currentTab)).join('');
}

function renderPRCard(pr, tab) {
  const prNum = pr.number;
  const draft = pr.draft ? ' <span class="draft-badge" title="This PR is still a draft — not ready for review or merge">Draft</span>' : '';
  const ci    = ciBadge(pr.ci);
  const age   = timeAgo(pr.updated_at);
  const thrBadge = (pr.unresolved_threads > 0)
    ? `<span class="thread-badge" title="${pr.unresolved_threads} unresolved review thread${pr.unresolved_threads > 1 ? 's' : ''} — needs attention before merge">${pr.unresolved_threads} unresolved</span>` : '';
  const authorSpan = (tab === 'inbox' || tab === 'active')
    ? `<span title="PR author">&#128100; ${escapeHtml(pr.author)}</span>` : '';
  const agent = agentPill(pr, prNum);

  // Port labels
  const portLabels = (pr.labels || []).filter(l => l.startsWith('port/'));
  const labelsHtml = portLabels.length
    ? `<div class="pr-labels">${portLabels.map(l =>
        `<span class="label-badge label-port">${escapeHtml(l)}</span>`).join('')}</div>`
    : '';

  // Actions
  let actions = '';
  if (tab === 'mine' || tab === 'active') {
    const watchedCls   = pr.watched ? 'btn-watched' : '';
    const watchedLabel = pr.watched ? '&#128065; Watching' : '&#128065; Watch';
    actions = `
      <button class="btn btn-auto" title="Let the agent decide the best action automatically (fix CI, address reviews, or push to merge)" onclick="withBtnFeedback(this,()=>doAction(${prNum},'auto'))">&#128640; Auto</button>
      <button class="btn" title="Start a free-form chat with the agent about this PR" onclick="withBtnFeedback(this,()=>doAction(${prNum},'chat'))">&#128172; Chat</button>
      <button class="btn" title="Ask the agent to investigate and fix failing CI" onclick="withBtnFeedback(this,()=>doAction(${prNum},'fix-ci'))">&#128295; Fix CI</button>
      <button class="btn" title="Ask the agent to address open review comments" onclick="withBtnFeedback(this,()=>doAction(${prNum},'address-reviews'))">&#128221; Reviews</button>
      <button class="btn" title="Ask the agent to create backport PRs for maintenance branches" onclick="withBtnFeedback(this,()=>doAction(${prNum},'backport'))">&#128256; Backport</button>
      <button class="btn ${watchedCls}" title="Watch this PR — get notified when the agent finishes or CI changes" onclick="withBtnFeedback(this,()=>doWatch(${prNum}))">${watchedLabel}</button>
      <button class="btn btn-dim" title="View the last agent session transcript for this PR" onclick="openTranscript(${prNum})">&#128196; Log</button>`;
  } else if (tab === 'inbox') {
    actions = `
      <button class="btn" title="Ask the agent to review this PR and leave comments" onclick="withBtnFeedback(this,()=>doAction(${prNum},'review'))">Review</button>
      <button class="btn btn-adopt" title="Adopt this PR — move it to Active so you can track and act on it" onclick="withBtnFeedback(this,()=>doAdopt(${prNum}))">Adopt</button>
      <button class="btn btn-dim" title="Dismiss — hide this PR from your inbox" onclick="withBtnFeedback(this,()=>doDismiss(${prNum}))">Dismiss</button>`;
  } else if (tab === 'backports') {
    const bpStatus = pr.backport_status || {};
    const bpItems = Object.entries(bpStatus).map(([branch, status]) => {
      let icon = '';
      if (status === 'done')
        icon = `<span class="bp-done" title="Backport PR exists and is merged on ${branch}">&#10003; done</span>`;
      else if (status === 'pending')
        icon = `<span class="bp-pending" title="Backport PR is open and waiting to be merged on ${branch}">&#8987; pending</span>`;
      else
        icon = `<span class="bp-missing" title="No backport PR found for ${branch}">&#10007; missing</span>
                <button class="btn" style="font-size:0.68rem;padding:1px 6px"
                  title="Ask the agent to create a backport PR targeting ${branch}"
                  onclick="doAction(${prNum}, 'backport', ${JSON.stringify(branch)})">Create</button>`;
      return `<span class="bp-label">${escapeHtml(branch)}:</span> ${icon}`;
    });
    actions = bpItems.length
      ? `<div class="bp-row">${bpItems.join(' &nbsp;&nbsp; ')}</div>` : '';
  }

  return `
<div class="pr-card">
  <div class="pr-header">
    <a class="pr-title" href="${escapeHtml(pr.url)}" target="_blank">${escapeHtml(pr.title)}</a>
    <span class="pr-num">#${prNum}</span>${draft}
  </div>
  <div class="pr-meta">
    ${ci} ${authorSpan}
    <span>&#128337; ${age}</span>
    ${thrBadge}
    ${agent}
  </div>
  ${labelsHtml}
  <div class="pr-actions">${actions}</div>
</div>`;
}

// ── Badges / pills ──────────────────────────────────────────────────────────
function ciBadge(ci) {
  if (ci === 'success') return '<span class="ci-green" title="CI passing">&#9989;</span>';
  if (ci === 'failure') return '<span class="ci-red"   title="CI failing">&#10060;</span>';
  if (ci === 'pending') return '<span class="ci-yellow" title="CI pending">&#128260;</span>';
  return '<span style="color:var(--dim)" title="No CI">&mdash;</span>';
}

function agentPillHtml(pr, prNum) {
  if (!pr.watched) return `<span id="pr-pill-${prNum}"></span>`;
  const s = pr.agent_status;
  const click = `onclick="openTranscript(${prNum})" style="cursor:pointer"`;
  if (s === 'running') {
    const e   = pr.agent_elapsed ? ` ${pr.agent_elapsed}` : '';
    const sig = pr.agent_signal  ? ` (${pr.agent_signal})` : '';
    return `<span class="pill pill-running" title="Agent is actively working on this PR — click to view session" ${click} id="pr-pill-${prNum}">&#128993; running ${e}${sig}</span>`;
  }
  if (s === 'done')  return `<span class="pill pill-done"  title="Agent finished successfully — click to view session" ${click} id="pr-pill-${prNum}">&#9989; done</span>`;
  if (s === 'error') return `<span class="pill pill-error" title="Agent encountered an error — click to view transcript" ${click} id="pr-pill-${prNum}">&#128308; error</span>`;
  return `<span class="pill pill-idle" title="No agent running — use an action button to start one — click to view last session" ${click} id="pr-pill-${prNum}">&mdash; idle</span>`;
}

function agentPill(pr, prNum) {
  return agentPillHtml(pr, prNum || pr.number);
}

// ── Actions ─────────────────────────────────────────────────────────────────
async function doAction(prNum, action, branch) {
  branch = branch || '';
  try {
    const r = await api('/api/action', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({repo: currentRepo, pr: prNum, action, branch}),
    });
    toast(r.message || action, r.ok !== false);
    if (r.ok !== false) {
      startAgentPoll(prNum);
      // Open transcript panel immediately, anchored to this launch time
      openTranscript(prNum, currentRepo, r.launched_at || null);
    } else {
      await loadPRs();
    }
  } catch(e) {
    toast('Error: ' + String(e), false);
  }
}

async function withBtnFeedback(btn, fn) {
  const orig = btn.textContent;
  btn.disabled = true;
  btn.textContent = '…';
  try { await fn(); } finally {
    btn.disabled = false;
    btn.textContent = orig;
  }
}

// After firing an action, optimistically mark the PR as running and
// poll until the agent status settles.
let _pollTimers = {};

function startAgentPoll(prNum) {
  if (_pollTimers[prNum]) return;  // already polling
  // Optimistically flip pill to running right away
  const pill = document.querySelector(`#pr-pill-${prNum}`);
  if (pill) pill.outerHTML = `<span class="pill pill-running" id="pr-pill-${prNum}">&#128993; running…</span>`;

  let attempts = 0;
  _pollTimers[prNum] = setInterval(async () => {
    attempts++;
    try {
      // Fetch fresh data from server, update client cache, re-render pill in-place
      const prs = await api('/api/prs?repo=' + encodeURIComponent(currentRepo));
      if (Array.isArray(prs)) _prCache[currentRepo] = prs;
      const pr  = Array.isArray(prs) && prs.find(p => p.number === prNum);
      if (!pr) { clearPoll(prNum); return; }
      // Update just the pill
      const pillEl = document.querySelector(`#pr-pill-${prNum}`);
      if (pillEl) pillEl.outerHTML = agentPillHtml(pr, prNum);
      // Stop polling once settled or after 5 min
      if (pr.agent_status !== 'running' || attempts > 60) clearPoll(prNum);
    } catch(_) { /* ignore, keep polling */ }
  }, 5000);
}

function clearPoll(prNum) {
  clearInterval(_pollTimers[prNum]);
  delete _pollTimers[prNum];
}

// ── Transcript side panel ────────────────────────────────────────────────────
let _txPrNum    = null;
let _txRepo     = null;
let _txPoll     = null;   // used only for no_session polling
let _txAfter    = null;
let _txSessId   = null;   // currently selected session id
let _txSSE      = null;   // active EventSource for live transcript streaming
let _txLastOrder = 0;     // last display_order received via SSE (for reconnect)

function _stopTxSSE() {
  if (_txSSE) { _txSSE.close(); _txSSE = null; }
  _txLastOrder = 0;
}

async function openTranscript(prNum, repo, after) {
  _txPrNum  = prNum;
  _txRepo   = repo || currentRepo;
  _txAfter  = after || null;
  _txSessId = null;
  document.getElementById('tx-panel').classList.add('visible');
  document.getElementById('tx-resizer').classList.add('visible');
  document.getElementById('tx-panel-title').textContent  = `#${prNum}`;
  document.getElementById('tx-panel-status').textContent = 'Loading…';
  document.getElementById('tx-panel-body').innerHTML     = '<div class="loading">Loading…</div>';
  if (_txPoll) { clearInterval(_txPoll); _txPoll = null; }
  _stopTxSSE();
  await _loadSessionList();
}

async function _loadSessionList() {
  if (!_txPrNum) return;
  try {
    const sessions = await api(`/api/sessions?repo=${encodeURIComponent(_txRepo)}&pr=${_txPrNum}`);
    // If launched with 'after', find the newest session after that time
    if (_txAfter && !_txSessId) {
      const fresh = sessions.find(s => s.started_at > _txAfter);
      _txSessId = fresh ? fresh.id : null;
    } else if (!_txSessId && sessions.length > 0) {
      _txSessId = sessions[0].id;
    }
    _renderSessionSelector(sessions);
    await _loadTranscript();
  } catch(e) {
    document.getElementById('tx-panel-body').innerHTML =
      `<div style="color:var(--red)">Error: ${escapeHtml(String(e))}</div>`;
  }
}

function _renderSessionSelector(sessions) {
  const titleEl = document.getElementById('tx-panel-title');
  if (!sessions || sessions.length === 0) {
    titleEl.innerHTML = `#${_txPrNum} <span style="color:var(--dim);font-weight:400;font-size:0.72rem">— no sessions</span>`;
    return;
  }
  const opts = sessions.map(s => {
    const d   = new Date(s.started_at * 1000);
    const lbl = d.toLocaleDateString() + ' ' + d.toLocaleTimeString([], {hour:'2-digit',minute:'2-digit'});
    const icon = s.status === 'running' ? '🟡' : '✅';
    const sel  = s.id === _txSessId ? ' selected' : '';
    return `<option value="${escapeHtml(s.id)}"${sel}>${icon} ${lbl} — ${escapeHtml((s.title||'').slice(0,40))}</option>`;
  }).join('');
  titleEl.innerHTML = `#${_txPrNum} <select id="tx-sess-select" style="margin-left:0.4rem;font-size:0.75rem;background:var(--bg);border:1px solid var(--border);color:var(--text);border-radius:4px;padding:1px 4px">${opts}</select>`;
  document.getElementById('tx-sess-select').addEventListener('change', e => {
    _txSessId = e.target.value;
    _txAfter  = null;   // explicit selection — ignore after filter
    if (_txPoll) { clearInterval(_txPoll); _txPoll = null; }
    _stopTxSSE();
    _loadTranscript();
  });
}

// Render a single message and append it to the transcript body.
function _appendTxMessage(m) {
  const bodyEl = document.getElementById('tx-panel-body');
  if (!bodyEl) return;
  // Remove empty-state placeholder if present
  const empty = bodyEl.querySelector('#tx-panel-empty');
  if (empty) empty.remove();
  const atBottom = bodyEl.scrollHeight - bodyEl.scrollTop - bodyEl.clientHeight < 60;
  const ts = m.ts ? new Date(m.ts * 1000).toLocaleTimeString() : '';
  const div = document.createElement('div');
  div.className = 'tx-msg';
  div.innerHTML = `<div class="tx-role ${escapeHtml(m.role)}">${m.role === 'assistant' ? '🤖 Hermes' : '👤 User'}<span class="tx-ts">${ts}</span></div><div class="tx-text">${escapeHtml(m.text || '')}</div>`;
  bodyEl.appendChild(div);
  if (atBottom) bodyEl.scrollTop = bodyEl.scrollHeight;
}

// Start an SSE stream for a running session, appending new messages live.
function _startTxSSE(sessionId) {
  _stopTxSSE();   // close any existing stream first
  const url = BASE + `/api/transcript/stream?session_id=${encodeURIComponent(sessionId)}&since=${_txLastOrder}`;
  const es = new EventSource(url);
  _txSSE = es;

  es.onmessage = e => {
    // Default event (new message)
    try {
      const m = JSON.parse(e.data);
      _appendTxMessage(m);
      _txLastOrder = m._order || _txLastOrder;
    } catch(_) {}
  };

  es.addEventListener('status', e => {
    try {
      const d = JSON.parse(e.data);
      const statusEl = document.getElementById('tx-panel-status');
      if (statusEl) {
        if (d.status === 'done')
          statusEl.innerHTML = '<span style="color:var(--green)">✅ Done</span>';
        else if (d.status === 'error')
          statusEl.innerHTML = '<span style="color:var(--red)">❌ Error</span>';
      }
      // Session ended — close SSE, refresh session list to update selector icon
      _stopTxSSE();
      _loadSessionList();
    } catch(_) {}
  });

  es.onerror = () => {
    // SSE failed — fall back to polling
    _stopTxSSE();
    const statusEl = document.getElementById('tx-panel-status');
    if (statusEl) statusEl.innerHTML = '<span style="color:var(--yellow)">🟡 Running…</span>';
    if (!_txPoll) {
      _txPoll = setInterval(() => { if (_txPoll) _loadTranscript(); }, 4000);
    }
  };
}

async function _loadTranscript() {
  if (!_txPrNum) return;
  try {
    let url = `/api/transcript?repo=${encodeURIComponent(_txRepo)}&pr=${_txPrNum}`;
    if (_txSessId)      url += `&session_id=${encodeURIComponent(_txSessId)}`;
    else if (_txAfter)  url += `&after=${_txAfter}`;
    const data = await api(url);
    const statusEl = document.getElementById('tx-panel-status');
    const bodyEl   = document.getElementById('tx-panel-body');

    const running = data.status === 'running';
    const noSess  = data.status === 'no_session';

    // Update session id if we got one and didn't have one yet
    if (data.session_id && !_txSessId) {
      _txSessId = data.session_id;
      await _loadSessionList();  // refresh selector with the new session
      return;
    }

    statusEl.innerHTML = running ? '<span style="color:var(--yellow)">🟡 Running…</span>'
                       : noSess  ? '<span style="color:var(--dim)">Waiting for session…</span>'
                       :           '<span style="color:var(--green)">✅ Done</span>';

    if (noSess) {
      bodyEl.innerHTML = '<div id="tx-panel-empty">Session not started yet — waiting…</div>';
      // Poll every 2s until a session appears
      if (!_txPoll) {
        _txPoll = setInterval(async () => {
          if (!_txPoll) return;
          await _loadSessionList();
        }, 2000);
      }
      return;
    }

    // Render existing messages (full snapshot)
    if (!data.messages || data.messages.length === 0) {
      bodyEl.innerHTML = '<div id="tx-panel-empty">No messages yet.</div>';
    } else {
      const atBottom = bodyEl.scrollHeight - bodyEl.scrollTop - bodyEl.clientHeight < 60;
      bodyEl.innerHTML = data.messages.map(m => {
        const ts = m.ts ? new Date(m.ts * 1000).toLocaleTimeString() : '';
        return `<div class="tx-msg">
          <div class="tx-role ${m.role}">${m.role === 'assistant' ? '🤖 Hermes' : '👤 User'}<span class="tx-ts">${ts}</span></div>
          <div class="tx-text">${escapeHtml(m.text)}</div>
        </div>`;
      }).join('');
      if (atBottom) bodyEl.scrollTop = bodyEl.scrollHeight;
    }

    // For running sessions: switch from polling to SSE
    if (running) {
      if (_txPoll) { clearInterval(_txPoll); _txPoll = null; }
      if (!_txSSE) _startTxSSE(_txSessId);
    } else {
      // Session done — stop everything
      _stopTxSSE();
      if (_txPoll) { clearInterval(_txPoll); _txPoll = null; }
    }
  } catch(e) {
    document.getElementById('tx-panel-body').innerHTML =
      `<div style="color:var(--red)">Error: ${escapeHtml(String(e))}</div>`;
  }
}

function closeTranscript() {
  document.getElementById('tx-panel').classList.remove('visible');
  document.getElementById('tx-resizer').classList.remove('visible');
  if (_txPoll) { clearInterval(_txPoll); _txPoll = null; }
  _stopTxSSE();
  _txPrNum = null; _txRepo = null; _txAfter = null; _txSessId = null;
}

// ── Resizable split panel ────────────────────────────────────────────────────
(function() {
  const TX_WIDTH_KEY = 'cockpit_tx_panel_width';
  const MIN_TX = 280, MAX_TX = 800;
  const panel   = document.getElementById('tx-panel');
  const resizer = document.getElementById('tx-resizer');

  // Restore saved width
  const saved = parseInt(localStorage.getItem(TX_WIDTH_KEY), 10);
  if (saved && saved >= MIN_TX && saved <= MAX_TX) panel.style.width = saved + 'px';

  resizer.addEventListener('mousedown', e => {
    e.preventDefault();
    resizer.classList.add('dragging');
    document.body.style.cursor = 'col-resize';
    document.body.style.userSelect = 'none';
    const startX   = e.clientX;
    const startW   = panel.getBoundingClientRect().width;
    function onMove(e) {
      // Panel is on the right, dragging left = wider
      const delta = startX - e.clientX;
      const newW  = Math.min(MAX_TX, Math.max(MIN_TX, startW + delta));
      panel.style.width = newW + 'px';
    }
    function onUp() {
      resizer.classList.remove('dragging');
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
      localStorage.setItem(TX_WIDTH_KEY, parseInt(panel.style.width, 10));
      document.removeEventListener('mousemove', onMove);
      document.removeEventListener('mouseup',   onUp);
    }
    document.addEventListener('mousemove', onMove);
    document.addEventListener('mouseup',   onUp);
  });
})();

// Close on Escape
document.addEventListener('keydown', e => {
  if (e.key === 'Escape' && _txPrNum) closeTranscript();
});

async function doWatch(prNum) {
  await doAction(prNum, 'watch');
}

async function doAdopt(prNum) {
  try {
    const r = await api('/api/adopt', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({repo: currentRepo, pr: prNum}),
    });
    toast(r.message || 'Adopted', r.ok !== false);
    await loadPRs(true);
  } catch(e) {
    toast('Error: ' + String(e), false);
  }
}

async function doDismiss(prNum) {
  try {
    const r = await api('/api/dismiss', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({repo: currentRepo, pr: prNum}),
    });
    toast(r.message || 'Dismissed', r.ok !== false);
    await loadPRs(true);
  } catch(e) {
    toast('Error: ' + String(e), false);
  }
}

async function invalidateCache() {
  await api('/api/invalidate-cache', {method: 'POST'});
  toast('Cache flushed', true);
  await loadPRs();
}

function manualRefresh() {
  loadPRs(true);  // force fresh from GitHub
}

// ── SSE — live push from server ──────────────────────────────────────────────
let _sse = null;
let _sseReconnectTimer = null;

function startSSE() {
  if (_sse) return;   // already connected
  _connectSSE();
}

function _connectSSE() {
  const statusEl = document.getElementById('sse-status');
  _sse = new EventSource(BASE + '/api/stream');

  _sse.onopen = () => {
    if (statusEl) statusEl.innerHTML = '&#128994; Live';
    if (_sseReconnectTimer) { clearTimeout(_sseReconnectTimer); _sseReconnectTimer = null; }
  };

  // 'repo-updated' event: data = repo slug (e.g. "apache/maven")
  _sse.addEventListener('repo-updated', e => {
    const repo = e.data.trim();
    // Invalidate client cache for this repo so next render fetches fresh data
    delete _prCache[repo];
    // If the user is currently viewing this repo, re-render silently
    if (repo === currentRepo) {
      loadPRs(false);  // no spinner — cache was just cleared
    }
  });

  _sse.onerror = () => {
    if (statusEl) statusEl.innerHTML = '&#128308; Reconnecting…';
    _sse.close();
    _sse = null;
    // Exponential back-off: reconnect after 5s
    if (!_sseReconnectTimer) {
      _sseReconnectTimer = setTimeout(() => {
        _sseReconnectTimer = null;
        _connectSSE();
      }, 5000);
    }
  };
}

// ── Utils ────────────────────────────────────────────────────────────────────
function escapeHtml(s) {
  return String(s)
    .replace(/&/g, '&amp;').replace(/</g, '&lt;')
    .replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function timeAgo(iso) {
  if (!iso) return '?';
  const diff = Math.floor((Date.now() - new Date(iso).getTime()) / 1000);
  if (diff < 60)    return 'just now';
  if (diff < 3600)  return Math.floor(diff / 60) + 'm ago';
  if (diff < 86400) return Math.floor(diff / 3600) + 'h ago';
  return Math.floor(diff / 86400) + 'd ago';
}

function toast(msg, ok) {
  ok = ok !== false;
  const el = document.createElement('div');
  el.className = 'toast-item ' + (ok ? 'toast-ok' : 'toast-err');
  el.textContent = msg;
  document.getElementById('toast').appendChild(el);
  setTimeout(() => { el.style.opacity = '0'; }, 3000);
  setTimeout(() => { el.remove(); }, 3400);
}

// ── Tasks tab ───────────────────────────────────────────────────────────────
let _currentTaskId = null;
let _tasks = [];

async function loadTasks() {
  const proj = currentRepo;  // use repo as project scope
  try {
    const data = await api('/api/tasks?project=' + encodeURIComponent(proj));
    _tasks = Array.isArray(data) ? data : [];
    renderTaskList();
  } catch(e) {
    document.getElementById('task-items').innerHTML =
      `<div class="error-state">Error: ${escapeHtml(String(e))}</div>`;
  }
}

function renderTaskList() {
  const el = document.getElementById('task-items');
  if (_tasks.length === 0) {
    el.innerHTML = '<div class="empty-state" style="padding:1rem;font-size:0.82rem">No tasks yet.</div>';
    return;
  }
  el.innerHTML = _tasks.map(t => {
    const activeCls = t.id === _currentTaskId ? ' active' : '';
    const doneCls   = t.status === 'done' ? ' done' : '';
    const statusBadge = t.status === 'done'
      ? '<span class="task-status-badge task-status-done">done</span>'
      : '<span class="task-status-badge task-status-open">open</span>';
    const msgCount = t.message_count ? `${t.message_count} msgs` : 'new';
    const age = timeAgo(new Date(t.updated_at * 1000).toISOString());
    return `<div class="task-item${activeCls}${doneCls}" onclick="openTask('${escapeHtml(t.id)}')">
  <div class="task-title">${escapeHtml(t.title)}${statusBadge}</div>
  <div class="task-meta">${msgCount} · ${age}</div>
</div>`;
  }).join('');
}

async function openTask(taskId) {
  _currentTaskId = taskId;
  renderTaskList();  // update active highlight

  document.getElementById('task-chat-empty').style.display = 'none';
  document.getElementById('task-chat-header').style.display = 'flex';
  document.getElementById('task-chat-messages').style.display = 'flex';
  document.getElementById('task-input-row').style.display = 'flex';

  document.getElementById('task-chat-messages').innerHTML =
    '<div class="chat-thinking">Loading…</div>';

  try {
    const data = await api('/api/tasks/' + taskId + '/messages');
    const task = data.task;
    document.getElementById('task-chat-title').textContent = task.title;
    document.getElementById('task-done-btn').textContent =
      task.status === 'done' ? 'Reopen' : 'Mark done';
    renderChatMessages(data.messages);
  } catch(e) {
    document.getElementById('task-chat-messages').innerHTML =
      `<div class="error-state">Error: ${escapeHtml(String(e))}</div>`;
  }
}

function renderChatMessages(messages) {
  const el = document.getElementById('task-chat-messages');
  if (!messages || messages.length === 0) {
    el.innerHTML = '<div class="chat-thinking">No messages yet.</div>';
    return;
  }
  el.innerHTML = messages.map(m => `
<div class="chat-msg">
  <span class="chat-msg-role ${m.role}">${m.role === 'user' ? '&#128100; You' : '&#129302; Hermes'}</span>
  <div class="chat-msg-text">${escapeHtml(m.content)}</div>
</div>`).join('');
  el.scrollTop = el.scrollHeight;
}

async function sendTaskMessage() {
  if (!_currentTaskId) return;
  const input = document.getElementById('task-input');
  const msg = input.value.trim();
  if (!msg) return;

  const sendBtn = document.getElementById('task-send-btn');
  sendBtn.disabled = true;
  sendBtn.textContent = '…';
  input.value = '';

  // Optimistically append user message
  const msgEl = document.getElementById('task-chat-messages');
  msgEl.insertAdjacentHTML('beforeend', `
<div class="chat-msg">
  <span class="chat-msg-role user">&#128100; You</span>
  <div class="chat-msg-text">${escapeHtml(msg)}</div>
</div>
<div class="chat-msg" id="thinking-bubble">
  <span class="chat-msg-role assistant">&#129302; Hermes</span>
  <div class="chat-thinking">Thinking…</div>
</div>`);
  msgEl.scrollTop = msgEl.scrollHeight;

  try {
    const r = await api('/api/tasks/' + _currentTaskId + '/message', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({message: msg}),
    });
    // Replace thinking bubble with real reply
    const bubble = document.getElementById('thinking-bubble');
    if (bubble) {
      bubble.innerHTML = `
<span class="chat-msg-role assistant">&#129302; Hermes</span>
<div class="chat-msg-text">${escapeHtml(r.reply)}</div>`;
    }
    msgEl.scrollTop = msgEl.scrollHeight;
    // Refresh task list to update message count / updated_at
    await loadTasks();
  } catch(e) {
    const bubble = document.getElementById('thinking-bubble');
    if (bubble) bubble.innerHTML =
      `<div class="error-state">Error: ${escapeHtml(String(e))}</div>`;
    toast('Send failed: ' + String(e), false);
  } finally {
    sendBtn.disabled = false;
    sendBtn.textContent = 'Send';
  }
}

// Allow Ctrl+Enter / Cmd+Enter to send
document.addEventListener('keydown', (e) => {
  if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
    const focused = document.activeElement;
    if (focused && focused.id === 'task-input') {
      e.preventDefault();
      sendTaskMessage();
    }
  }
});

async function createTask() {
  const title = document.getElementById('new-task-title').value.trim();
  const msg   = document.getElementById('new-task-msg').value.trim();
  if (!title || !msg) { toast('Title and message required', false); return; }

  const btn = document.getElementById('new-task-btn');
  btn.disabled = true; btn.textContent = '…';

  try {
    const r = await api('/api/tasks', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({title, project: currentRepo, message: msg}),
    });
    if (!r.ok) { toast(r.message || 'Failed', false); return; }
    document.getElementById('new-task-title').value = '';
    document.getElementById('new-task-msg').value = '';
    toast('Task created', true);
    await loadTasks();
    openTask(r.task_id);
  } catch(e) {
    toast('Error: ' + String(e), false);
  } finally {
    btn.disabled = false; btn.textContent = '+ New task';
  }
}

async function toggleTaskDone() {
  if (!_currentTaskId) return;
  const task = _tasks.find(t => t.id === _currentTaskId);
  if (!task) return;
  const newStatus = task.status === 'done' ? 'open' : 'done';
  try {
    await api('/api/tasks/' + _currentTaskId + '/status', {
      method: 'PATCH',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({status: newStatus}),
    });
    toast(`Marked ${newStatus}`, true);
    await loadTasks();
    document.getElementById('task-done-btn').textContent =
      newStatus === 'done' ? 'Reopen' : 'Mark done';
  } catch(e) {
    toast('Error: ' + String(e), false);
  }
}

async function deleteTask() {
  if (!_currentTaskId) return;
  try {
    await api('/api/tasks/' + _currentTaskId, {method: 'DELETE'});
    _currentTaskId = null;
    document.getElementById('task-chat-header').style.display = 'none';
    document.getElementById('task-chat-messages').style.display = 'none';
    document.getElementById('task-input-row').style.display = 'none';
    document.getElementById('task-chat-empty').style.display = '';
    toast('Task deleted', true);
    await loadTasks();
  } catch(e) {
    toast('Error: ' + String(e), false);
  }
}

document.addEventListener('DOMContentLoaded', init);
</script>
</body>
</html>"""

if __name__ == "__main__":
    if not STATE_FILE.exists():
        write_state({"adopted": {}, "dismissed": {}, "projects": _DEFAULT_PROJECTS})
    _ensure_tasks_schema()
    _start_pollers()
    app.run(host="0.0.0.0", port=PORT, debug=False, threaded=True)
