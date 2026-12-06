#!/usr/bin/env python3
"""Post response to review comments."""

import sys
import json
sys.path.insert(0, '/opt/data/oss/hermes-pr-gateway')

from forgebot.github import _gh_graphql, _gh_rest
from urllib.request import Request, urlopen

# Post a comment acknowledging the fixes
comment_body = """Thanks @davsclaus for the thorough review! Both issues from your latest review (on adcb8c5) have been addressed in commit 58f9e4c:

1. ✅ **Test failure fixed**: `FailOnFirstStartComponent.createEndpoint` now sets the component on the endpoint (`answer.setComponent(this)`), so `SedaProducer.addToQueue` can resolve the queue reference and the message send succeeds.

2. ✅ **`stopService` guarded**: The `ServiceHelper.stopService(route.get().getConsumer())` call in `doStartRoute()` (line 551) is now wrapped in a try/catch block, matching the restart lambda. If `doStop()` throws, the exception is logged and the original `Error` is still rethrown, so supervision and notification proceed normally.

The CI should now be green, and the fix handles both the first-start and restart-attempt scenarios correctly."""

# Use REST API to post comment
from forgebot.github import _gh_token
token = _gh_token()

url = "https://api.github.com/repos/apache/camel/issues/31162/comments"
data = json.dumps({"body": comment_body}).encode()
req = Request(url, data=data, headers={
    "Authorization": f"token {token}",
    "Accept": "application/vnd.github+json",
    "Content-Type": "application/json",
})

try:
    with urlopen(req, timeout=15) as resp:
        result = json.loads(resp.read().decode())
        print(f"Comment posted successfully: {result['html_url']}")
except Exception as e:
    print(f"Failed to post comment: {e}")
    sys.exit(1)
