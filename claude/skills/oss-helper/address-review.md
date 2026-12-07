> **If running in automated mode** (ForgeBot gateway): skip steps 1-2 (the gateway has already set up the worktree and injected the PR context), skip confirmation prompts, do NOT create a new branch. Use the injected PR context for PR metadata and unresolved threads. Fix ALL findings in a SINGLE commit — do not push incrementally. Use `mvn compile -B -pl <affected-modules> -am` instead of a full-reactor build. Do NOT post "Fixed in SHA." reply comments — resolve threads silently via GraphQL.

### 1. Identify the Pull Request

- If a PR number or URL is provided, use it.
- If omitted, detect from the current branch:
  ```bash
  gh pr view --repo <GITHUB_REPO> --json number --jq '.number'
  ```
- If no PR is found, abort: "No pull request found for the current branch."

### 2. Gather Review Feedback

Fetch all review activity:

```bash
# PR reviews (approve, request changes, comment)
gh api repos/{owner}/{repo}/pulls/<number>/reviews

# Inline review comments (file/line-specific)
gh api repos/{owner}/{repo}/pulls/<number>/comments

# General issue comments
gh api repos/{owner}/{repo}/issues/<number>/comments
```

Focus on comments from the **latest review round** (comments posted after the most recent push to the PR branch).

### 3. Understand Context via Git History

Before addressing feedback, understand why the code was written the way it is:

```bash
# Recent changes to the files mentioned in review comments
git log --oneline -15 -- <commented-files>

# Authorship and intent of the specific lines under discussion
git blame -L <start>,<end> -- <file>
```

This helps determine whether a reviewer's suggestion conflicts with a prior intentional decision, and provides context for drafting informed replies.

### 4. Categorize Comments

For each unresolved comment, classify as:

| Category | Description | Action |
|----------|-------------|--------|
| **Blocking** | Explicit change requests, correctness issues, missing tests | Must fix |
| **Suggestion** | Optional improvements, alternative approaches | Apply if beneficial, otherwise reply with reasoning |
| **Question** | Reviewer asking for clarification | Reply with explanation |
| **Resolved** | Already addressed or acknowledged | Skip |

### 5. Present Summary

Present all unresolved comments grouped by category (blocking first):

For each comment, show:
- Reviewer name
- File and line reference
- Comment text
- Proposed action (fix, reply, or decline with reason)
- Any git history context that informs the response

**If running interactively, wait for user approval before making changes. If the prompt says to proceed directly, do so without waiting.**

### 6. Address Blocking Issues

- Check out the PR branch if not already on it.
- Address each blocking comment with a code change.
- For questions, draft a reply explaining the reasoning.

### 7. Consider Suggestions

- Apply suggestions that genuinely improve the code without over-engineering.
- For declined suggestions, draft a polite reply explaining why (cite git history, design decisions, or project conventions when relevant).

### 8. Build and Verify

Run the build and test commands from the project's `project-standards.md`:

- Build affected modules
- Run tests
- Run formatter
- Regenerate downstream artifacts if needed
- Check `git status` and commit all changes

### 9. Pre-commit Build Check (MANDATORY before commit)

**For Maven projects only:**

**If running in automated mode** (ForgeBot gateway): run `mvn compile -B -pl <affected-modules> -am` to verify compilation. Full test verification is left to CI. Do NOT run a full-reactor build — the server has limited resources.

**If running interactively**: ask the user which build to run (use `AskUserQuestion`):
- **(a) Skip tests** (faster, step 8 already ran tests): `mvn clean install -DskipTests`
- **(b) Run full tests** (slower, catches cross-module integration regressions): `mvn clean install`

Do NOT pick a default silently — wait for the user's choice. Both options run the **full reactor build** — do NOT add `-pl` or `-am` flags.

Skip this step entirely for non-Maven projects (Go via `make`, yarn, docs-only). If the build fails, fix the issue and re-run — do NOT commit on a failing build.

### 10. Push and Reply

#### 10.1 Commit and Push

Commit with a message summarizing what was addressed:

```bash
git add <changed-files>
git commit -m "<issue-prefix>: Address review feedback"
git push
```

Use the commit format from the project's `project-guidelines.md`.

#### 11.2 Resolve Addressed Threads

After pushing, resolve each review thread you addressed. Use the GitHub GraphQL API:

```bash
# List review threads with their IDs
gh api graphql -f query='query {
  repository(owner: "<owner>", name: "<repo>") {
    pullRequest(number: <number>) {
      reviewThreads(first: 100) {
        nodes { id isResolved comments(first: 1) { nodes { body path line } } }
      }
    }
  }
}'

# Resolve a thread
gh api graphql -f query='mutation { resolveReviewThread(input: {threadId: "<thread-id>"}) { thread { isResolved } } }'
```

Only resolve threads where you actually made the requested change. Do not resolve threads you merely replied to.

#### 11.3 Reply to Comments

For each addressed comment:
- **In automated mode**: do NOT post "Fixed in SHA." or equivalent reply comments. The commit is visible in the PR timeline. Only post a reply if a reviewer asked a question requiring an answer, or the fix is non-obvious and needs explanation.
- **In interactive mode**: reply confirming the fix with a brief explanation.
- For questions, post the drafted reply.

#### 11.4 Update PR Description

Update the PR description to reflect any changes in approach or scope resulting from the review:

```bash
gh pr edit <number> --repo <GITHUB_REPO> --body "..."
```

**Agent attribution:** When updating the PR description, ensure the body ends with a footer identifying your AI agent. If your agent's system prompt already adds such a footer (e.g., Claude Code appends `Generated with [Claude Code]`), do NOT duplicate it. Other agents (Bob Shell, Gemini, OpenCode, Codex) MUST append a footer in the format: `Generated by <Agent Name> via OSS Helper`. If you are not updating the PR description, skip this step.

### 11. Constraints

You MUST:
- Present all findings and proposed actions before making changes (wait for approval only if running interactively)
- Reply to every unresolved comment (fix or explain why not)
- Use git history to inform responses when relevant
- Follow the build, format, and commit conventions from the project's rule files

You MUST NOT:
- Ignore blocking comments
- Make unrelated changes while addressing feedback
- Reply dismissively to suggestions — acknowledge the reviewer's perspective even when declining

### 12. Acceptance Criteria

- All blocking comments are addressed with code changes
- All unresolved comments have replies
- Build and tests pass after changes
- PR description is updated to reflect current state
- Addressed review threads are resolved
