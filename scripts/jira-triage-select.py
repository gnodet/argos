#!/usr/bin/env python3
"""
jira-triage-select.py — Select untriaged JIRA bugs for review.

Queries JIRA for open bugs, filters against a state file of already-triaged
issues, and outputs the next batch for Claude to triage.

Usage:
    python3 -I jira-triage-select.py --project CAMEL --state STATE_FILE [--max N] [--format json|summary]

Environment:
    JIRA_TOKEN — Bearer token for JIRA REST API
    JIRA_BASE_URL — Base URL (default: https://issues.apache.org/jira)

Exit codes:
    0 — issues found (output to stdout)
    1 — no untriaged issues
    2 — error
"""

import argparse
import json
import os
import sys
import urllib.request
import urllib.error
from datetime import datetime, timezone

JIRA_BASE = os.environ.get("JIRA_BASE_URL", "https://issues.apache.org/jira")

# Project-specific config: JIRA project key -> list of GitHub repos to check
PROJECT_REPOS = {
    "CAMEL": ["apache/camel", "apache/camel-spring-boot", "apache/camel-quarkus"],
    "MNG": ["apache/maven"],
    "MRESOLVER": ["apache/maven-resolver"],
    "SSHD": ["apache/mina-sshd"],
}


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
        sys.exit(2)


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
    import urllib.parse

    parser = argparse.ArgumentParser(description="Select untriaged JIRA bugs")
    parser.add_argument("--project", required=True, help="JIRA project key (e.g. CAMEL)")
    parser.add_argument("--state", required=True, help="Path to state JSON file")
    parser.add_argument("--max", type=int, default=3, help="Max issues to return")
    parser.add_argument("--format", choices=["json", "summary"], default="json")
    parser.add_argument("--assignee", default="", help="Filter by assignee (empty = unassigned)")
    parser.add_argument("--priority", default="", help="Minimum priority (e.g. Major)")
    args = parser.parse_args()

    state = load_state(args.state)
    triaged = state.get("triaged_issues", {})

    # Build JQL query: open bugs, optionally unassigned
    jql_parts = [
        f"project = {args.project}",
        "status = Open",
        "issuetype = Bug",
    ]
    if not args.assignee:
        jql_parts.append("assignee is EMPTY")
    if args.priority:
        priority_order = ["Blocker", "Critical", "Major", "Minor", "Trivial"]
        idx = next((i for i, p in enumerate(priority_order) if p.lower() == args.priority.lower()), -1)
        if idx >= 0:
            priorities = priority_order[:idx + 1]
            jql_parts.append(f"priority in ({','.join(priorities)})")

    jql_parts.append("ORDER BY priority ASC, created DESC")
    jql = " AND ".join(jql_parts[:-1]) + " " + jql_parts[-1]

    print(f"JQL: {jql}", file=sys.stderr)

    data = jira_get("/search", {
        "jql": jql,
        "fields": "key,summary,priority,issuetype,components,labels,created,updated,status,reporter,description",
        "maxResults": 50,
    })

    issues = data.get("issues", [])
    print(f"Found {len(issues)} open bugs", file=sys.stderr)

    # Filter out already-triaged issues
    actionable = []
    for issue in issues:
        key = issue["key"]
        if key in triaged:
            verdict = triaged[key].get("verdict", "")
            # Re-check ACTIONABLE issues that have been stale for >7 days
            if verdict == "ACTIONABLE":
                triaged_at = triaged[key].get("triaged_at", "")
                if triaged_at:
                    try:
                        days_ago = (datetime.now(timezone.utc) - datetime.fromisoformat(triaged_at.replace("Z", "+00:00"))).days
                        if days_ago > 7:
                            pass  # will be re-added below
                        else:
                            continue
                    except (ValueError, TypeError):
                        continue
                else:
                    continue
            else:
                continue

        f = issue["fields"]
        actionable.append({
            "key": key,
            "summary": f.get("summary", ""),
            "priority": f.get("priority", {}).get("name", "?"),
            "type": f.get("issuetype", {}).get("name", "Bug"),
            "components": [c["name"] for c in f.get("components", [])],
            "labels": f.get("labels", []),
            "reporter": f.get("reporter", {}).get("displayName", "?"),
            "created": f.get("created", "")[:10],
            "updated": f.get("updated", "")[:10],
            "url": f"{JIRA_BASE}/browse/{key}",
            "has_description": bool(f.get("description", "").strip()),
        })

    # Sort: Blocker > Critical > Major > Minor > Trivial, then oldest first
    priority_rank = {"Blocker": 0, "Critical": 1, "Major": 2, "Minor": 3, "Trivial": 4}
    actionable.sort(key=lambda x: (priority_rank.get(x["priority"], 5), x["created"]))

    selected = actionable[:args.max]

    if not selected:
        if args.format == "summary":
            print(f"No untriaged bugs found for {args.project}.")
        else:
            json.dump({"issues": [], "total_open": len(issues), "total_untriaged": 0}, sys.stdout, indent=2)
            print()
        sys.exit(1)

    if args.format == "json":
        output = {
            "issues": selected,
            "total_open": len(issues),
            "total_untriaged": len(actionable),
            "project": args.project,
        }
        json.dump(output, sys.stdout, indent=2)
        print()
    else:
        remaining = len(actionable) - len(selected)
        print(f"{len(selected)} bug(s) need triage ({remaining} more in queue):")
        for issue in selected:
            desc = " (no description)" if not issue["has_description"] else ""
            print(f"  {issue['key']} [{issue['priority']}] {issue['summary']} — {issue['reporter']}{desc}")

    sys.exit(0)


if __name__ == "__main__":
    main()
