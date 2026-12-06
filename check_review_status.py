#!/usr/bin/env python3
"""Check review status for apache/camel#31162."""

import sys
sys.path.insert(0, '/opt/data/oss/hermes-pr-gateway')

from forgebot.github import _gh_graphql

query = """
query {
  repository(owner: "apache", name: "camel") {
    pullRequest(number: 31162) {
      reviews(last: 5) {
        nodes {
          id
          author { login }
          state
          submittedAt
          body
          commit { oid }
        }
      }
      commits(last: 1) {
        nodes {
          commit {
            oid
            committedDate
          }
        }
      }
    }
  }
}
"""

data = _gh_graphql(query)
pr = data.get("repository", {}).get("pullRequest", {})

commits = pr.get("commits", {}).get("nodes", [])
latest_commit = commits[0]['commit'] if commits else None

print(f"Latest commit: {latest_commit['oid'][:8] if latest_commit else 'N/A'}")
print(f"Committed at: {latest_commit['committedDate'] if latest_commit else 'N/A'}")

print("\n=== REVIEWS ===")
reviews = pr.get("reviews", {}).get("nodes", [])
for review in reviews:
    commit_sha = review.get('commit', {}).get('oid', '')[:8] if review.get('commit') else 'N/A'
    print(f"\n{review['author']['login']} - {review['state']}")
    print(f"Submitted: {review['submittedAt']}")
    print(f"On commit: {commit_sha}")
    is_outdated = commit_sha != latest_commit['oid'][:8] if latest_commit and commit_sha != 'N/A' else False
    if is_outdated:
        print("Status: OUTDATED (review on older commit)")
    else:
        print("Status: Current")
