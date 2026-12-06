#!/usr/bin/env python3
"""Get review thread IDs for apache/camel#31162."""

import sys
sys.path.insert(0, '/opt/data/oss/hermes-pr-gateway')

from forgebot.github import _gh_graphql

query = """
query {
  repository(owner: "apache", name: "camel") {
    pullRequest(number: 31162) {
      reviewThreads(first: 100) {
        nodes {
          id
          isResolved
          isOutdated
          comments(first: 1) {
            nodes {
              body
              author { login }
              createdAt
            }
          }
        }
      }
    }
  }
}
"""

data = _gh_graphql(query)
pr = data.get("repository", {}).get("pullRequest", {})
threads = pr.get("reviewThreads", {}).get("nodes", [])

print(f"Total threads: {len(threads)}")
print(f"Resolved: {sum(1 for t in threads if t['isResolved'])}")
print(f"Unresolved: {sum(1 for t in threads if not t['isResolved'] and not t.get('isOutdated', False))}")
print(f"Outdated: {sum(1 for t in threads if t.get('isOutdated', False))}")

print("\n=== UNRESOLVED THREADS ===")
for thread in threads:
    if not thread['isResolved'] and not thread.get('isOutdated', False):
        comments = thread.get('comments', {}).get('nodes', [])
        if comments:
            first = comments[0]
            print(f"\nThread ID: {thread['id']}")
            print(f"Author: {first['author']['login']}")
            print(f"Date: {first['createdAt']}")
            print(f"Preview: {first['body'][:100]}...")
