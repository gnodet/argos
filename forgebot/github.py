"""GitHub API (REST + GraphQL), PR data fetching/cache, and project management."""

import base64
import json
import os
import subprocess
import threading
import time
from pathlib import Path
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from .config import SCRIPTS_DIR
from .db import _db_lock, _get_db, _sse_publish, log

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

    from .poller import _gw_gh_get
    status, _, new_etag = _gw_gh_get(
        f"repos/{repo}/pulls?state=open&per_page=1", etag=old_etag
    )
    if status == 304:
        with _pr_cache_lock:
            if repo in _pr_cache:
                _pr_cache[repo]["ts"] = time.time()
        return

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


def _update_pr_field(repo: str, pr_num: int, field: str, value) -> None:
    """Update a single field in the cached PR data."""
    with _pr_cache_lock:
        cached = _pr_cache.get(repo)
        if cached:
            for pr in cached["data"]:
                if pr["number"] == pr_num:
                    pr[field] = value
                    break


def get_all_projects_data() -> list[dict]:
    """Return all projects with their PRs and linked session info.
    Non-blocking: returns cached data only, never fetches from GitHub."""
    with _projects_lock:
        projects = list(_projects)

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
# GitHub Issues fetching + cache
# ---------------------------------------------------------------------------

_ISSUES_QUERY = """
query($owner: String!, $name: String!, $cursor: String, $states: [IssueState!]) {
  repository(owner: $owner, name: $name) {
    issues(states: $states, first: 50, after: $cursor, orderBy: {field: UPDATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number title url state createdAt updatedAt
        author { login }
        labels(first: 20) { nodes { name color } }
        comments { totalCount }
        body
      }
    }
  }
}
"""

_issues_cache: dict[str, dict] = {}  # repo -> {data, ts}
_issues_cache_lock = threading.Lock()
_ISSUES_CACHE_TTL = 120  # seconds


def fetch_issues(repo: str, states: list[str] = None, label: str = "",
                 limit: int = 50, force: bool = False) -> list[dict]:
    """Fetch open (or filtered) issues for a repo. Returns cached data if fresh."""
    cache_key = f"{repo}:{','.join(states or ['OPEN'])}:{label}"
    if not force:
        with _issues_cache_lock:
            cached = _issues_cache.get(cache_key)
            if cached and time.time() - cached["ts"] < _ISSUES_CACHE_TTL:
                return cached["data"]

    owner, name = repo.split("/", 1)
    all_issues: list[dict] = []
    cursor = None
    states_param = states or ["OPEN"]

    try:
        while len(all_issues) < limit:
            data = _gh_graphql(_ISSUES_QUERY, {
                "owner": owner, "name": name,
                "cursor": cursor or None, "states": states_param,
            })
            repo_data = data.get("repository", {})
            issues_data = repo_data.get("issues", {})
            nodes = issues_data.get("nodes", [])
            page_info = issues_data.get("pageInfo", {})

            for issue in nodes:
                labels = [n["name"] for n in issue.get("labels", {}).get("nodes", [])]
                if label and label not in labels:
                    continue
                all_issues.append({
                    "number": issue["number"],
                    "title": issue["title"],
                    "url": issue["url"],
                    "state": issue["state"],
                    "created_at": issue["createdAt"],
                    "updated_at": issue["updatedAt"],
                    "author": issue.get("author", {}).get("login", ""),
                    "labels": labels,
                    "label_colors": {
                        n["name"]: n["color"]
                        for n in issue.get("labels", {}).get("nodes", [])
                    },
                    "comments": issue.get("comments", {}).get("totalCount", 0),
                    "body": (issue.get("body") or "")[:500],
                })
                if len(all_issues) >= limit:
                    break

            if not page_info.get("hasNextPage") or not nodes:
                break
            cursor = page_info["endCursor"]
    except Exception as e:
        log.warning("fetch_issues %s: %s", repo, e)

    with _issues_cache_lock:
        _issues_cache[cache_key] = {"data": all_issues, "ts": time.time()}

    return all_issues


def invalidate_issues_cache(repo: str = "") -> None:
    """Invalidate issue cache for one repo (or all if repo is empty)."""
    with _issues_cache_lock:
        if repo:
            keys_to_del = [k for k in _issues_cache if k.startswith(repo + ":")]
            for k in keys_to_del:
                del _issues_cache[k]
        else:
            _issues_cache.clear()


# ---------------------------------------------------------------------------
# ETag-based REST probe helper
# ---------------------------------------------------------------------------

_issues_etag_cache: dict[str, str] = {}  # cache_key -> etag
_issues_etag_lock = threading.Lock()


def _gh_rest_conditional(path: str, etag: Optional[str] = None) -> tuple[int, str | None]:
    """Make a conditional GET to GitHub REST. Returns (status, new_etag).
    Status 304 means unchanged (304 never counts against primary rate limit).
    """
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
            return resp.status, resp.headers.get("ETag")
    except HTTPError as e:
        if e.code == 304:
            return 304, None
        log.warning("GitHub REST conditional %s → %d", path, e.code)
        return e.code, None
    except Exception as e:
        log.warning("GitHub REST conditional %s → %s", path, e)
        return 0, None


# ---------------------------------------------------------------------------
# Unified paginated item fetch (PRs + Issues)
# ---------------------------------------------------------------------------

def fetch_items_page(
    repo: str,
    item_type: str,
    cursor: Optional[str] = None,
    limit: int = 50,
    states: Optional[list[str]] = None,
    label: str = "",
) -> dict:
    """Return one page of PRs or issues for a repo.

    cursor is an opaque base64-encoded JSON string produced by a prior call.
    Returns: {items, next_cursor, has_more}
    """
    if item_type == "pr":
        return _fetch_pr_items_page(repo, cursor, limit)
    elif item_type == "issue":
        return _fetch_issue_items_page(repo, cursor, limit, states=states, label=label)
    else:
        return {"items": [], "next_cursor": None, "has_more": False}


def _make_cursor(data: dict) -> str:
    return base64.b64encode(json.dumps(data).encode()).decode()


def _parse_cursor(cursor: Optional[str]) -> dict:
    if not cursor:
        return {}
    try:
        return json.loads(base64.b64decode(cursor).decode())
    except Exception:
        return {}


def _fetch_pr_items_page(repo: str, cursor: Optional[str], limit: int) -> dict:
    """Serve PRs from the existing proactive cache with virtual cursor = offset."""
    decoded = _parse_cursor(cursor)
    offset = decoded.get("offset", 0)
    with _pr_cache_lock:
        cached = _pr_cache.get(repo)
    all_prs = cached["data"] if cached else []
    page = all_prs[offset:offset + limit]
    new_offset = offset + len(page)
    has_more = new_offset < len(all_prs)
    next_cursor = _make_cursor({"offset": new_offset}) if has_more else None
    return {"items": page, "next_cursor": next_cursor, "has_more": has_more}


def _fetch_issue_items_page(
    repo: str, cursor: Optional[str], limit: int,
    states: Optional[list[str]] = None, label: str = "",
) -> dict:
    """Fetch one page of issues via GraphQL, using ETag REST probe to skip if unchanged."""
    decoded = _parse_cursor(cursor)
    gh_cursor = decoded.get("gh_cursor")  # real GraphQL cursor, None for first page

    states_param = states or ["OPEN"]
    state_key = ",".join(states_param)
    etag_key = f"{repo}:{state_key}:{label}"

    # ETag probe on first page only (gh_cursor is None) — free 304 check
    if gh_cursor is None:
        with _issues_etag_lock:
            old_etag = _issues_etag_cache.get(etag_key)
        # Build a stable REST URL that reflects the same filter as the GraphQL query
        rest_path = f"repos/{repo}/issues?state={'open' if 'OPEN' in states_param and 'CLOSED' not in states_param else 'all'}&per_page=1&sort=updated&direction=desc"
        status, new_etag = _gh_rest_conditional(rest_path, old_etag)
        if status == 304:
            # Nothing changed — return cached first page if available
            cache_key = f"{repo}:{state_key}:{label}"
            with _issues_cache_lock:
                cached = _issues_cache.get(cache_key)
            if cached:
                page = cached["data"][:limit]
                stored_cursor = cached.get("next_cursor")
                has_more = cached.get("has_more", False)
                return {"items": page, "next_cursor": stored_cursor, "has_more": has_more}
            # No cache yet despite 304 — fall through to fetch
        elif new_etag:
            with _issues_etag_lock:
                _issues_etag_cache[etag_key] = new_etag

    # Fetch one page via GraphQL
    owner, name = repo.split("/", 1)
    items: list[dict] = []
    next_gh_cursor = None
    has_more = False
    try:
        data = _gh_graphql(_ISSUES_QUERY, {
            "owner": owner, "name": name,
            "cursor": gh_cursor, "states": states_param,
        })
        repo_data = data.get("repository", {})
        issues_data = repo_data.get("issues", {})
        nodes = issues_data.get("nodes", [])
        page_info = issues_data.get("pageInfo", {})
        has_more = page_info.get("hasNextPage", False)
        next_gh_cursor = page_info.get("endCursor") if has_more else None

        for issue in nodes:
            labels = [n["name"] for n in issue.get("labels", {}).get("nodes", [])]
            if label and label not in labels:
                continue
            items.append({
                "number": issue["number"],
                "title": issue["title"],
                "url": issue["url"],
                "state": issue["state"],
                "created_at": issue["createdAt"],
                "updated_at": issue["updatedAt"],
                "author": issue.get("author", {}).get("login", ""),
                "labels": labels,
                "label_colors": {
                    n["name"]: n["color"]
                    for n in issue.get("labels", {}).get("nodes", [])
                },
                "comments": issue.get("comments", {}).get("totalCount", 0),
                "body": (issue.get("body") or "")[:500],
            })
    except Exception as e:
        log.warning("fetch_issue_items_page %s: %s", repo, e)

    next_cursor = _make_cursor({"gh_cursor": next_gh_cursor}) if has_more else None

    # Cache first-page result for ETag 304 fast path
    if gh_cursor is None and items:
        cache_key = f"{repo}:{state_key}:{label}"
        with _issues_cache_lock:
            _issues_cache[cache_key] = {
                "data": items,
                "ts": time.time(),
                "next_cursor": next_cursor,
                "has_more": has_more,
            }

    return {"items": items, "next_cursor": next_cursor, "has_more": has_more}


# ---------------------------------------------------------------------------
# Issue detail (full body + comments)
# ---------------------------------------------------------------------------

_ISSUE_DETAIL_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    issue(number: $number) {
      number title url state createdAt updatedAt
      author { login avatarUrl }
      labels(first: 20) { nodes { name color } }
      body
      comments(first: 50, orderBy: {field: UPDATED_AT, direction: ASC}) {
        totalCount
        nodes {
          author { login avatarUrl }
          body
          createdAt
          url
        }
      }
    }
  }
}
"""


def fetch_issue_detail(repo: str, number: int) -> dict | None:
    """Fetch full detail for a single issue (body + comments). Not cached."""
    owner, name = repo.split("/", 1)
    try:
        data = _gh_graphql(_ISSUE_DETAIL_QUERY,
                             {"owner": owner, "name": name, "number": number})
        issue = data.get("repository", {}).get("issue")
        if not issue:
            return None
        labels = [n["name"] for n in issue.get("labels", {}).get("nodes", [])]
        label_colors = {
            n["name"]: n["color"]
            for n in issue.get("labels", {}).get("nodes", [])
        }
        comments_nodes = issue.get("comments", {}).get("nodes", [])
        comments = [
            {
                "author": c.get("author", {}).get("login", ""),
                "avatar": c.get("author", {}).get("avatarUrl", ""),
                "body": c.get("body", ""),
                "created_at": c.get("createdAt", ""),
                "url": c.get("url", ""),
            }
            for c in comments_nodes
        ]
        return {
            "number": issue["number"],
            "title": issue["title"],
            "url": issue["url"],
            "state": issue["state"],
            "created_at": issue["createdAt"],
            "updated_at": issue["updatedAt"],
            "author": issue.get("author", {}).get("login", ""),
            "avatar": issue.get("author", {}).get("avatarUrl", ""),
            "labels": labels,
            "label_colors": label_colors,
            "body": issue.get("body") or "",
            "comments_count": issue.get("comments", {}).get("totalCount", 0),
            "comments": comments,
        }
    except Exception as e:
        log.warning("fetch_issue_detail %s#%s: %s", repo, number, e)
        return None


# --- Ref tooltip (PR-or-issue) ---

_REF_TOOLTIP_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pr: pullRequest(number: $number) {
      number title url state createdAt updatedAt
      author { login }
      labels(first: 10) { nodes { name color } }
      additions deletions
      comments { totalCount }
    }
    issue(number: $number) {
      number title url state createdAt updatedAt
      author { login }
      labels(first: 10) { nodes { name color } }
      comments { totalCount }
      body
    }
  }
}
"""

_ref_tooltip_cache: dict[str, dict] = {}
_ref_tooltip_cache_lock = threading.Lock()
_REF_TOOLTIP_TTL = 300  # 5 minutes


def fetch_ref_tooltip(repo: str, number: int) -> dict | None:
    """Resolve a #N ref to either a PR or issue tooltip payload. Cached."""
    cache_key = f"{repo}#{number}"
    with _ref_tooltip_cache_lock:
        cached = _ref_tooltip_cache.get(cache_key)
        if cached and time.time() - cached["_ts"] < _REF_TOOLTIP_TTL:
            return {k: v for k, v in cached.items() if k != "_ts"}

    owner, name = repo.split("/", 1)
    try:
        data = _gh_graphql(_REF_TOOLTIP_QUERY, {"owner": owner, "name": name, "number": number})
        repo_data = data.get("repository") or {}
        pr_node = repo_data.get("pr")
        issue_node = repo_data.get("issue")

        if pr_node:
            labels = [n["name"] for n in pr_node.get("labels", {}).get("nodes", [])]
            label_colors = {n["name"]: n["color"] for n in pr_node.get("labels", {}).get("nodes", [])}
            result = {
                "type": "pr",
                "number": pr_node["number"],
                "title": pr_node["title"],
                "url": pr_node["url"],
                "state": pr_node["state"],
                "created_at": pr_node["createdAt"],
                "updated_at": pr_node["updatedAt"],
                "author": (pr_node.get("author") or {}).get("login", ""),
                "labels": labels,
                "label_colors": label_colors,
                "additions": pr_node.get("additions", 0),
                "deletions": pr_node.get("deletions", 0),
                "comments": (pr_node.get("comments") or {}).get("totalCount", 0),
            }
        elif issue_node:
            labels = [n["name"] for n in issue_node.get("labels", {}).get("nodes", [])]
            label_colors = {n["name"]: n["color"] for n in issue_node.get("labels", {}).get("nodes", [])}
            body = (issue_node.get("body") or "")
            body_preview = body[:300] + ("…" if len(body) > 300 else "")
            result = {
                "type": "issue",
                "number": issue_node["number"],
                "title": issue_node["title"],
                "url": issue_node["url"],
                "state": issue_node["state"],
                "created_at": issue_node["createdAt"],
                "updated_at": issue_node["updatedAt"],
                "author": (issue_node.get("author") or {}).get("login", ""),
                "labels": labels,
                "label_colors": label_colors,
                "comments": (issue_node.get("comments") or {}).get("totalCount", 0),
                "body_preview": body_preview,
            }
        else:
            return None

        result["_ts"] = time.time()
        with _ref_tooltip_cache_lock:
            _ref_tooltip_cache[cache_key] = result
        return {k: v for k, v in result.items() if k != "_ts"}

    except Exception as e:
        log.warning("fetch_ref_tooltip %s#%s: %s", repo, number, e)
        return None
