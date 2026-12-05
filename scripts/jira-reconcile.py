#!/usr/bin/env python3
"""
jira-reconcile.py — Reconcile JIRA "In Progress" issues with GitHub PR status.

Checks issues assigned to the bot that are "In Progress" in JIRA:
- If a merged PR exists on GitHub → transition to Resolved
- If the issue has been In Progress too long with no PR → flag as stale
- Reclaims slots from completed work

Usage:
    python3 -I jira-reconcile.py --project CAMEL --state STATE_FILE [--assignee gnodet-bot]

Environment:
    JIRA_TOKEN — Bearer token for JIRA REST API
    GH_TOKEN   — GitHub token (or gh CLI auth)
    JIRA_BASE_URL — Base URL (default: https://issues.apache.org/jira)

Exit codes:
    0 — reconciliation complete
    2 — error
"""

import argparse
import json
import os
import subprocess
import sys
import urllib.request
import urllib.error
import urllib.parse
from datetime import datetime, timezone

JIRA_BASE = os.environ.get("JIRA_BASE_URL", "https://issues.apache.org/jira")

PROJECT_REPOS = {
    "CAMEL": ["apache/camel", "apache/camel-spring-boot", "apache/camel-quarkus"],
    "MNG": ["apache/maven"],
    "MRESOLVER": ["apache/maven-resolver"],
    "SSHD": ["apache/mina-sshd"],
}

STALE_DAYS = 14


def jira_get(path: str, params: dict = None) -> dict:
    token = os.environ.get("JIRA_TOKEN", "")
    if not token:
        print("ERROR: JIRA_TOKEN not set", file=sys.stderr)
        sys.exit(2)

    url = f"{JIRA_BASE}/rest/api/2{path}"
    if params:
        qs = "&".join(f"{k}={urllib.parse.quote(str(v))}" for k, v in params.items())
        url = f"{url}?{qs}"

    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        print(f"JIRA API error: {e.code} {e.reason}", file=sys.stderr)
        return {}


def gh_check_pr_status(pr_url: str) -> dict | None:
    """Check the status of a known PR by URL."""
    import re
    m = re.match(r"https://github\.com/([^/]+/[^/]+)/pull/(\d+)", pr_url)
    if not m:
        return None
    repo, number = m.group(1), m.group(2)
    try:
        result = subprocess.run(
            ["gh", "pr", "view", number, "--repo", repo,
             "--json", "number,title,state,mergedAt,url"],
            capture_output=True, text=True, timeout=15,
        )
        if result.returncode == 0 and result.stdout.strip():
            pr = json.loads(result.stdout.strip())
            return {
                "repo": repo,
                "number": pr.get("number"),
                "title": pr.get("title", ""),
                "state": "closed" if pr.get("state") == "MERGED" else pr.get("state", "").lower(),
                "url": pr.get("url", pr_url),
                "merged_at": pr.get("mergedAt"),
            }
    except (subprocess.TimeoutExpired, json.JSONDecodeError, Exception):
        pass
    return None


def gh_search_pr(repos: list, jira_key: str) -> dict | None:
    """Search GitHub for a PR mentioning the JIRA key."""
    for repo in repos:
        try:
            result = subprocess.run(
                ["gh", "search", "prs", jira_key,
                 "--repo", repo,
                 "--json", "number,title,state,url",
                 "--limit", "1"],
                capture_output=True, text=True, timeout=15,
            )
            if result.returncode == 0 and result.stdout.strip():
                items = json.loads(result.stdout.strip())
                if not items:
                    continue
                pr = items[0]
                merged_at = None
                if pr.get("state") == "merged":
                    merged_at = "yes"
                return {
                    "repo": repo,
                    "number": pr.get("number"),
                    "title": pr.get("title", ""),
                    "state": "closed" if pr.get("state") == "merged" else pr.get("state", ""),
                    "url": pr.get("url", ""),
                    "merged_at": merged_at,
                }
        except (subprocess.TimeoutExpired, json.JSONDecodeError, Exception):
            continue
    return None


def load_state(path: str) -> dict:
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"triaged_issues": {}, "settings": {"max_in_progress": 7}}


def save_state(path: str, state: dict):
    with open(path, "w") as f:
        json.dump(state, f, indent=2)


def main():
    parser = argparse.ArgumentParser(description="Reconcile JIRA In Progress with GitHub")
    parser.add_argument("--project", required=True, help="JIRA project key (e.g. CAMEL)")
    parser.add_argument("--state", required=True, help="Path to state JSON file")
    parser.add_argument("--assignee", default="gnodet", help="JIRA assignee to filter")
    parser.add_argument("--dry-run", action="store_true", help="Don't modify state")
    args = parser.parse_args()

    state = load_state(args.state)
    triaged = state.get("triaged_issues", {})
    repos = PROJECT_REPOS.get(args.project, [])
    now = datetime.now(timezone.utc)
    now_iso = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    # Fetch In Progress issues from JIRA
    jql = f'project = {args.project} AND assignee = {args.assignee} AND status = "In Progress"'
    print(f"JQL: {jql}", file=sys.stderr)

    data = jira_get("/search", {
        "jql": jql,
        "fields": "key,summary,priority,status,updated,components",
        "maxResults": 50,
    })

    in_progress = data.get("issues", [])
    print(f"Found {len(in_progress)} In Progress issues", file=sys.stderr)

    resolved = []
    stale = []
    active = []
    changes = False

    for issue in in_progress:
        key = issue["key"]
        f = issue["fields"]
        updated = f.get("updated", "")
        summary = f.get("summary", "")

        # Search for a corresponding PR
        pr = gh_search_pr(repos, key) if repos else None

        entry = triaged.get(key, {})

        if pr and pr.get("merged_at"):
            # PR merged → issue is done
            resolved.append({
                "key": key,
                "summary": summary,
                "pr": pr,
            })
            if not args.dry_run:
                entry["verdict"] = "RESOLVED"
                entry["resolved_at"] = now_iso
                entry["resolved_pr"] = pr.get("url", "")
                triaged[key] = entry
                changes = True
            print(f"  RESOLVED: {key} — PR {pr['url']} merged", file=sys.stderr)

        elif pr and pr.get("state") == "open":
            # PR open → still active, update state
            active.append({
                "key": key,
                "summary": summary,
                "pr": pr,
            })
            if not args.dry_run:
                entry["pr_url"] = pr.get("url", "")
                entry["last_checked"] = now_iso
                triaged[key] = entry
                changes = True
            print(f"  ACTIVE: {key} — PR {pr['url']} open", file=sys.stderr)

        elif pr and pr.get("state") == "closed" and not pr.get("merged_at"):
            # PR closed without merge
            stale.append({
                "key": key,
                "summary": summary,
                "reason": "pr_closed",
                "pr": pr,
            })
            if not args.dry_run:
                entry["stale"] = True
                entry["stale_reason"] = "pr_closed"
                entry["last_checked"] = now_iso
                triaged[key] = entry
                changes = True
            print(f"  STALE (PR closed): {key}", file=sys.stderr)

        else:
            # No PR found — check staleness
            days_in_progress = 0
            if updated:
                try:
                    up = datetime.fromisoformat(updated.replace("Z", "+00:00"))
                    days_in_progress = (now - up).days
                except (ValueError, TypeError):
                    pass

            if days_in_progress > STALE_DAYS:
                stale.append({
                    "key": key,
                    "summary": summary,
                    "reason": f"no_pr_{days_in_progress}d",
                    "days": days_in_progress,
                })
                if not args.dry_run:
                    entry["stale"] = True
                    entry["stale_reason"] = f"no_pr_{days_in_progress}d"
                    entry["last_checked"] = now_iso
                    triaged[key] = entry
                    changes = True
                print(f"  STALE (no PR, {days_in_progress}d): {key}", file=sys.stderr)
            else:
                active.append({
                    "key": key,
                    "summary": summary,
                    "pr": None,
                })
                if not args.dry_run:
                    entry["last_checked"] = now_iso
                    triaged[key] = entry
                    changes = True
                print(f"  ACTIVE (no PR yet, {days_in_progress}d): {key}", file=sys.stderr)

    # Second pass: check dispatched ACTIONABLE issues (missing PR or PR not yet resolved)
    dispatched_actionable = [
        k for k, e in triaged.items()
        if e.get("verdict") == "ACTIONABLE"
        and e.get("dispatched")
        and not e.get("resolved_pr")
        and k.startswith(f"{args.project}-")
    ]
    if dispatched_actionable:
        print(f"\nChecking {len(dispatched_actionable)} dispatched ACTIONABLE issues", file=sys.stderr)
    for key in dispatched_actionable:
        entry = triaged[key]
        # If we already have a pr_url, check its status directly
        pr = None
        known_url = entry.get("pr_url", "")
        if known_url:
            pr = gh_check_pr_status(known_url)
        if not pr:
            pr = gh_search_pr(repos, key) if repos else None
        if pr and pr.get("merged_at"):
            resolved.append({"key": key, "summary": entry.get("summary", ""), "pr": pr})
            if not args.dry_run:
                entry["verdict"] = "RESOLVED"
                entry["resolved_at"] = now_iso
                entry["resolved_pr"] = pr.get("url", "")
                changes = True
            print(f"  RESOLVED (from triage): {key} — PR {pr['url']} merged", file=sys.stderr)
        elif pr and pr.get("state") == "open":
            active.append({"key": key, "summary": entry.get("summary", ""), "pr": pr})
            if not args.dry_run:
                entry["pr_url"] = pr.get("url", "")
                entry["last_checked"] = now_iso
                changes = True
            print(f"  ACTIVE (from triage): {key} — PR {pr['url']} open", file=sys.stderr)
        elif pr and pr.get("state") == "closed" and not pr.get("merged_at"):
            stale.append({"key": key, "summary": entry.get("summary", ""), "reason": "pr_closed", "pr": pr})
            if not args.dry_run:
                entry["stale"] = True
                entry["stale_reason"] = "pr_closed"
                entry["last_checked"] = now_iso
                changes = True
            print(f"  STALE (from triage, PR closed): {key}", file=sys.stderr)
        else:
            print(f"  NO PR: {key}", file=sys.stderr)

    if changes:
        state["triaged_issues"] = triaged
        state["last_reconcile"] = now_iso
        save_state(args.state, state)

    # Summary output
    max_slots = state.get("settings", {}).get("max_in_progress", 7)
    available = max(0, max_slots - len(active))

    output = {
        "in_progress": len(in_progress),
        "resolved": len(resolved),
        "stale": len(stale),
        "active": len(active),
        "max_slots": max_slots,
        "available_slots": available,
        "resolved_issues": [r["key"] for r in resolved],
        "stale_issues": [{"key": s["key"], "reason": s["reason"]} for s in stale],
    }
    json.dump(output, sys.stdout, indent=2)
    print()

    if resolved:
        print(f"\n{len(resolved)} issue(s) resolved (PR merged)", file=sys.stderr)
    if stale:
        print(f"{len(stale)} issue(s) flagged as stale", file=sys.stderr)
    print(f"Slots: {len(active)}/{max_slots} used, {available} available", file=sys.stderr)


if __name__ == "__main__":
    main()
