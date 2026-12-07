"""
PredicateEngine — shared filtering primitives (Python mirror of PredicateEngine in forgebot-ui.js).

A predicate is a dict with the following shapes:

Leaf predicates:
  { "field": "author",      "op": "eq",          "value": "gnodet" }
  { "field": "labels",      "op": "contains",    "value": "port/main" }
  { "field": "base_branch", "op": "matches",     "value": r"camel-4\\..*" }
  { "field": "ci",          "op": "in",          "value": ["failure", "pending"] }
  { "field": "files",       "op": "any_matches", "value": r".*\\.md" }
  { "field": "count",       "op": "gt",          "value": 5 }
  { "field": "draft",       "op": "exists" }
  { "field": "draft",       "op": "missing" }

Logical combinators:
  { "op": "and", "predicates": [...] }
  { "op": "or",  "predicates": [...] }
  { "op": "not", "predicate":  {...} }

Supported ops: eq, ne, in, not_in, contains, not_contains, matches, any_matches,
               gt, gte, lt, lte, exists, missing, count_eq, count_gt, count_lt,
               and, or, not.
"""

from __future__ import annotations
import re
from typing import Any


def _resolve(ctx: dict, field: str) -> Any:
    """Resolve dot-notation field paths: 'checks.conclusion' on nested dicts/lists."""
    parts = field.split(".", 1)
    val = ctx.get(parts[0])
    if val is None or len(parts) == 1:
        return val
    sub = parts[1]
    if isinstance(val, list):
        return [item.get(sub) for item in val if isinstance(item, dict) and sub in item]
    if isinstance(val, dict):
        return val.get(sub)
    return None


def evaluate(pred: dict, ctx: dict) -> bool:
    """Evaluate a predicate against a context dict. Returns True/False."""
    if not pred:
        return True

    op = pred.get("op", "eq")
    field = pred.get("field", "")
    expected = pred.get("value")

    # ── Logical combinators ──────────────────────────────────────────────────
    if op == "and":
        return all(evaluate(p, ctx) for p in pred.get("predicates", []))
    if op == "or":
        return any(evaluate(p, ctx) for p in pred.get("predicates", []))
    if op == "not":
        return not evaluate(pred.get("predicate", {}), ctx)

    # ── Leaf predicates ──────────────────────────────────────────────────────
    actual = _resolve(ctx, field)

    if op == "exists":
        return actual is not None and actual != ""
    if op == "missing":
        return actual is None or actual == ""

    if actual is None:
        return False

    if op == "eq":
        return actual == expected
    if op == "ne":
        return actual != expected

    if op == "in":
        arr = expected if isinstance(expected, list) else [expected]
        if isinstance(actual, list):
            return any(a in arr for a in actual)
        return actual in arr
    if op == "not_in":
        arr = expected if isinstance(expected, list) else [expected]
        if isinstance(actual, list):
            return not any(a in arr for a in actual)
        return actual not in arr

    if op == "contains":
        if isinstance(actual, list):
            return expected in actual
        if isinstance(actual, str):
            return str(expected) in actual
        return False
    if op == "not_contains":
        if isinstance(actual, list):
            return expected not in actual
        if isinstance(actual, str):
            return str(expected) not in actual
        return True

    if op == "matches":
        # Applies to string or list; list = any element matches
        if not isinstance(expected, str):
            return False
        try:
            pattern = re.compile(expected)
        except re.error:
            return False
        if isinstance(actual, list):
            return any(isinstance(a, str) and pattern.search(a) for a in actual)
        return isinstance(actual, str) and bool(pattern.search(actual))

    if op == "any_matches":
        # Field must be a list; at least one element matches the regex
        if not isinstance(actual, list):
            actual = [actual] if actual is not None else []
        if not isinstance(expected, str):
            return False
        try:
            pattern = re.compile(expected)
        except re.error:
            return False
        return any(isinstance(a, str) and pattern.search(a) for a in actual)

    if op in ("gt", "gte", "lt", "lte"):
        try:
            a_f, b_f = float(actual), float(expected)  # type: ignore[arg-type]
            return {"gt": a_f > b_f, "gte": a_f >= b_f, "lt": a_f < b_f, "lte": a_f <= b_f}[op]
        except (TypeError, ValueError):
            return False

    # count_* ops (backward compat with existing dispatch rules)
    if op.startswith("count_"):
        count = len(actual) if isinstance(actual, (list, dict)) else 0
        expected_i = int(expected) if isinstance(expected, (int, float, str)) else 0
        if op == "count_eq":
            return count == expected_i
        if op == "count_gt":
            return count > expected_i
        if op == "count_lt":
            return count < expected_i

    return False


def evaluate_all(predicates: list[dict], ctx: dict) -> bool:
    """AND-evaluate a flat list of predicates (backward compat with _evaluate_conditions)."""
    return all(evaluate(p, ctx) for p in predicates)


def pr_context(pr_data: dict) -> dict:
    """
    Build a predicate context from a PR data dict (as returned by GitHub API cache).
    Maps canonical field names to predicate-friendly values.
    """
    return {
        "repo":        pr_data.get("repo", ""),
        "author":      pr_data.get("author", ""),
        "base_branch": pr_data.get("base_ref") or pr_data.get("base_branch", ""),
        "head_branch": pr_data.get("head_ref") or pr_data.get("head_branch", ""),
        "title":       pr_data.get("title", ""),
        "labels":      [lb.get("name", lb) if isinstance(lb, dict) else lb
                        for lb in (pr_data.get("labels") or [])],
        "ci":          pr_data.get("ci") or "none",
        "state":       pr_data.get("state", "open"),
        "draft":       pr_data.get("draft", False),
        "number":      pr_data.get("number", 0),
        "files":       pr_data.get("files") or [],
        # Pass through everything else for dot-notation access
        **{k: v for k, v in pr_data.items()
           if k not in ("repo", "author", "base_ref", "head_ref", "title", "labels",
                        "ci", "state", "draft", "number", "files")},
    }
