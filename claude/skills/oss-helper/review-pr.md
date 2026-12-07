> **If running in automated mode** (ForgeBot gateway): skip steps 1-2 (the gateway has already injected the PR context). Start directly at step 3 (investigate git history). You still need to fetch the diff via `gh pr diff`. Submit the review directly — do not ask for confirmation.

### 1. Parse Input

Extract the pull request number:

- If the input is a full GitHub pull request URL (for example, `https://github.com/org/repo/pull/42`), extract the number from the path
- If the input is a number only, use it as-is

### 2. Retrieve Pull Request Details

Fetch the pull request metadata:

```bash
gh pr view <PR_NUMBER> --repo <GITHUB_REPO> --json number,title,body,baseRefName,headRefName,author,changedFiles,additions,deletions
```

Fetch the diff for detailed review:

```bash
gh pr diff <PR_NUMBER> --repo <GITHUB_REPO>
```

If the PR references an issue or ticket, review that context as needed to validate scope and intent.

**Note on `reviewDecision`:** GitHub's `reviewDecision` field only reflects `APPROVE` and `CHANGES_REQUESTED` review events. A `COMMENT`-type review (common from review bots) does NOT update `reviewDecision`. When checking review status, always fetch actual reviews via `gh api repos/{owner}/{repo}/pulls/<number>/reviews` rather than relying solely on `reviewDecision`.

### 3. Investigate Git History

Before reviewing the changes, understand the history of the modified files:

```bash
# Recent changes to files modified by the PR
git log --oneline -15 -- <modified-files>

# Authorship and intent of specific changed areas
git blame -L <start>,<end> -- <file>
```

- Read commit messages and any linked issue references for prior changes to understand **why** the existing code was written the way it is.
- Check if the PR conflicts with or effectively reverts a prior intentional commit. If so, flag this as a finding.
- Look for related issues or discussions in the project tracker that provide context on design decisions in the affected area.

### 4. Review Scope

Review the pull request specifically against the loaded project rules:

- **Project guidelines** - Commit conventions, PR expectations, contribution process
- **Project standards** - Build, test, format, and code-style expectations
- **Project information** - Related repositories or tracker conventions that affect the change

This command is a rules-and-conventions review. It is **not** a replacement for specialized review tools such as CodeRabbit or Sourcery, and it is **not** a replacement for static analyzers such as SonarCloud.

### 5. Evaluate the Pull Request

Check for issues such as:

- Missing or insufficient tests for the changed behavior
- Changes that appear inconsistent with the project's build, test, or formatting requirements
- Commit conventions that do not follow `project-guidelines.md`
- Scope drift: unrelated changes mixed into the PR
- Missing issue linkage or context when the project conventions expect it
- Contribution-process problems (for example, PR body lacks required context)
- Behavioral regressions or obvious risks visible from the diff

### 6. Present Review Findings

Present findings locally in **code review format**:

1. List findings first, ordered by severity
2. Include file references whenever the diff makes that possible
3. Clearly separate:
   - **Confirmed issues** - Directly supported by the diff or rule files
   - **Questions / assumptions** - Areas where the PR may be correct but context is missing
4. If no significant issues are found, state that explicitly

Keep the review concise and actionable. Focus on concrete risks, regressions, rule violations, and missing validation.

**If running interactively, wait for user approval before submitting. If the prompt says to submit directly, do so without waiting.**

### 7. Submit Review to GitHub

Submit the review using the GitHub CLI with inline comments.

#### 8.1 Determine the Review Event

Based on the findings:

| Findings | Event |
|----------|-------|
| No significant issues | `APPROVE` |
| Only questions or suggestions | `COMMENT` |
| Blocking issues found | `REQUEST_CHANGES` |

#### 8.2 Build the Comment Payload

Before building the payload, determine which findings can be placed as inline comments
and which must go in the review body.

**Step 1 — Extract valid diff lines.** Parse `gh pr diff <number> --repo <GITHUB_REPO>` output.
Each hunk header `@@ -old_start,old_count +new_start,new_count @@` defines a range of
valid lines on the RIGHT (new) side: `new_start` through `new_start + new_count - 1`.
Build a map of `{ path → set of valid new-file line numbers }`.

**Step 2 — Classify each finding:**
- If the finding's file + line is in the valid-lines map → **inline comment**
- If the finding references a file in the diff but the specific line is outside any hunk → **out-of-diff comment** (goes in the review body)
- If the finding is not tied to a specific line → **general comment** (goes in the review body)

**Step 3 — Build the JSON payload:**

```bash
gh api repos/{owner}/{repo}/pulls/<number>/reviews --input - <<EOF
{
  "event": "<EVENT>",
  "body": "<overall summary + out-of-diff comments + general comments>",
  "comments": [
    {
      "path": "<file>",
      "line": <line-in-new-file>,
      "side": "RIGHT",
      "body": "<comment>"
    }
  ]
}
EOF
```

**Line resolution rules:**
- `line` must be a line number visible in the diff hunks on the RIGHT side. GitHub
  rejects comments on lines outside the diff context with "Line could not be resolved".
- For multi-line comments spanning a range, use `start_line` and `line` together.
  **Both** must fall within the **same** diff hunk.
- When commenting on a deleted line (only in the old file), use `"side": "LEFT"` and
  the old-file line number.

**Fallback strategy:** If the submission fails with "Line could not be resolved" errors,
move the failed inline comments into the review body as out-of-diff comments and retry.

#### 8.3 Out-of-Diff Comments

Findings that reference a specific file and line but fall outside the diff hunks go in the
review body under a dedicated section:

```markdown
### Out-of-diff comments

**`path/to/File.java:142`** — Description of the finding.
```

This keeps the finding traceable to a location without causing API errors.

#### 8.4 Use Suggestion Blocks

When the fix is clear and concrete, use GitHub suggestion blocks so the author can apply the change with one click:

````
```suggestion
<corrected code>
```
````

Use suggestions for:
- Simple code fixes (typos, naming, missing annotations)
- Style or formatting corrections
- Small logic adjustments where the intent is unambiguous

Do **not** use suggestions for:
- Large refactors or multi-file changes
- Changes where multiple valid approaches exist
- Deletions of entire blocks (use a descriptive comment instead)

For multi-line suggestions, use `start_line` and `line` to span the range, and include the full replacement in the suggestion block. Both endpoints must be within the same hunk.

#### 8.5 General Comments

Findings that are not tied to a specific line (e.g., missing tests, scope drift, convention violations) go in the review body as the overall summary.

#### 8.6 Attribution

The review body must end with: "_This review was generated by an AI agent and may contain inaccuracies. Please verify all suggestions before applying._"

### 8. Constraints

You MUST:

- Review the PR against the loaded project rule files
- Prioritize bugs, regressions, missing tests, and rule violations
- Check git history of modified files to understand prior intent before flagging issues
- Cite the relevant rule file when a finding depends on project conventions
- State explicitly that this review does not replace specialized AI review tools or static analysis
- Distinguish clearly between findings and open questions
- Demonstrate empathy towards the contributor when requesting changes — acknowledge their effort, frame feedback constructively, and avoid dismissive or discouraging language

You MUST NOT:

- Re-implement the pull request instead of reviewing it
- Present the command as a substitute for CodeRabbit, Sourcery, SonarCloud, or similar tools
- Invent project conventions not present in the loaded rule files
- Ignore the diff and review only the PR title/body
- Submit the review to GitHub without user approval
- Use suggestion blocks for large or ambiguous changes

### 9. Acceptance Criteria

- The PR was reviewed against the project's rule files
- Findings are concrete, prioritized, and actionable
- Missing tests, regressions, and convention violations are called out when present
- The review explicitly stays within OSS Helper's scope and does not claim to replace specialized tools
- Review is submitted to GitHub with inline comments on specific lines where possible
- Suggestion blocks are used for clear, concrete fixes
- The review includes the AI-generated disclaimer
