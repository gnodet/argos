#!/usr/bin/env python3
"""Fetch review comments for apache/camel#31162."""

import sys
sys.path.insert(0, '/opt/data/oss/hermes-pr-gateway')

from forgebot.github import _get_pr_data

pr_data = _get_pr_data("apache/camel", 31162)
if not pr_data:
    print("Failed to fetch PR data")
    sys.exit(1)

import json

# Print review threads
print("=== REVIEW THREADS ===")
for thread in pr_data.get("review_threads", []):
    if not thread["is_resolved"]:
        print(f"\nPath: {thread.get('path', 'N/A')}")
        print(f"Line: {thread.get('line', 'N/A')}")
        print(f"Resolved: {thread['is_resolved']}, Outdated: {thread['is_outdated']}")
        print("Comments:")
        for comment in thread.get("comments", []):
            print(f"  - {comment['author']} at {comment['created_at']}:")
            print(f"    {comment['body'][:200]}")

# Print unresolved review comments
print("\n\n=== UNRESOLVED COMMENTS ===")
for comment in pr_data.get("unresolved_threads", []):
    print(f"\nAuthor: {comment['author']}")
    print(f"File: {comment['path']}:{comment.get('line', 'N/A')}")
    print(f"Body: {comment['body']}")

# Print recent reviews
print("\n\n=== RECENT REVIEWS ===")
for review in pr_data.get("reviews", [])[-5:]:
    print(f"\n{review['author']} - {review['state']} at {review['submitted_at']}")
    if review['body']:
        print(f"Body: {review['body'][:300]}")

# Print last general comments
print("\n\n=== LAST COMMENTS ===")
for comment in pr_data.get("last_comments", []):
    print(f"\n{comment['author']} at {comment['created_at']}:")
    print(f"{comment['body'][:300]}")
