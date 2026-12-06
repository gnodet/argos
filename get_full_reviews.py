#!/usr/bin/env python3
"""Fetch full review details for apache/camel#31162."""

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
          comments(first: 50) {
            nodes {
              id
              author { login }
              body
              createdAt
              path
              line
              diffHunk
            }
          }
        }
      }
      reviews(last: 5) {
        nodes {
          author { login }
          state
          submittedAt
          body
        }
      }
    }
  }
}
"""

data = _gh_graphql(query)
pr = data.get("repository", {}).get("pullRequest", {})

import json

print("=== REVIEW THREADS (UNRESOLVED) ===")
threads = pr.get("reviewThreads", {}).get("nodes", [])
for i, thread in enumerate(threads):
    if not thread["isResolved"] and not thread.get("isOutdated", False):
        print(f"\n--- Thread {i+1} (ID: {thread['id']}) ---")
        comments = thread.get("comments", {}).get("nodes", [])
        for comment in comments:
            print(f"\nAuthor: {comment['author']['login']}")
            print(f"Date: {comment['createdAt']}")
            print(f"File: {comment.get('path', 'N/A')}:{comment.get('line', 'N/A')}")
            print(f"Body:\n{comment['body']}\n")

print("\n\n=== LATEST REVIEWS ===")
reviews = pr.get("reviews", {}).get("nodes", [])
for review in reviews[-3:]:
    print(f"\n{review['author']['login']} - {review['state']} at {review['submittedAt']}")
    print(f"Body:\n{review['body']}\n")
