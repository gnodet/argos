### 1. Identify the Pull Request

- If a PR number or URL is provided, use it.
- If omitted, detect from the current branch:
  ```bash
  gh pr view --repo <GITHUB_REPO> --json number,url --jq '.number'
  ```
- If no PR is found, abort: "No pull request found for the current branch."

### 2. Pre-merge Checks

Run ALL of the following checks. If ANY check fails, abort and report which checks failed.

#### 3.1 CI Status

```bash
gh pr checks <number> --repo <GITHUB_REPO>
```

Verify all checks have passed (no failures or pending checks). If any check is failing or still pending, abort: "CI is not green. Failing/pending checks: ..."

#### 3.2 Unresolved Discussions

```bash
gh api repos/{owner}/{repo}/pulls/<number>/reviews
```

Check for:
- Reviews with state `CHANGES_REQUESTED` that haven't been followed by an `APPROVED` from the same reviewer.
- Unresolved review threads.

**IMPORTANT:** `reviewDecision` only reflects `APPROVE`/`CHANGES_REQUESTED` reviews. `COMMENT`-type reviews (from review bots like ForgeBot) do NOT change `reviewDecision`. Always check actual reviews from the API above — a `COMMENT` review with unaddressed findings is a blocker even if `reviewDecision` shows `APPROVED` or is empty.

If there are unresolved conversations or outstanding change requests, abort: "Unresolved discussions found: ..."

#### 3.3 Approvals

```bash
gh pr view <number> --repo <GITHUB_REPO> --json reviews --jq '[.reviews[] | select(.state=="APPROVED")] | map(.author.login) | unique'
```

Verify the PR has the required number of approvals. Check the project's `project-guidelines.md` for the approval policy. If not specified, require at least **1 approval**.

If insufficient approvals, abort: "Only N approval(s) found. Need at least M."

### 3. Understand the Full Changeset

#### 4.1 Read PR Context

- Read the PR description and all commit messages:
  ```bash
  gh pr view <number> --repo <GITHUB_REPO> --json title,body,commits,headRefName
  ```
- Read the full diff:
  ```bash
  gh pr diff <number> --repo <GITHUB_REPO>
  ```

#### 4.2 Check Git History

Understand what the branch contributes in context of the project history:

```bash
# Full commit log on the branch
git log --oneline main..HEAD

# Summary of changes by file
git diff --stat main...HEAD
```

#### 4.3 Identify Linked Issue

- Extract the issue/ticket reference from the branch name, PR title, or PR body.
- For GitHub projects: look for `#<number>`, `Fix #<number>`, `Closes #<number>`.
- For Jira projects: look for `<PROJECT>-<NUMBER>` patterns.

If a linked issue is found, fetch its details for context.

### 4. Write the Merge Commit Message

Compose a squash-merge commit message following the commit format from the project's `project-guidelines.md`.

General structure:

```
<prefix>: Short title (under 70 chars)

<Description of the changes in 200 words max. Explain WHAT changed and WHY.
Focus on the purpose and impact, not a file-by-file listing.>

Closes #<PR number>
```

The `<prefix>` depends on the project conventions (e.g., issue ID for Jira projects, `Fix #N` for GitHub projects, or a conventional commit prefix).

### 5. Set Labels and Milestone

#### 5.1 Determine the target milestone

Find the next open milestone for the repository:

```bash
gh api repos/{owner}/{repo}/milestones --jq '[.[] | select(.state=="open")] | sort_by(.due_on // .title) | .[0] | .title'
```

If the PR already has a milestone set, keep it. Otherwise, propose the next open milestone.

#### 5.2 Determine labels

Analyze the PR diff and commit messages to select appropriate labels. Common label categories:
- **Area labels** (e.g., `area/core`, `area/docs`) — based on which files/modules changed
- **Type labels** (e.g., `bug`, `enhancement`, `dependencies`, `documentation`) — based on the nature of the change

Check the project's `project-guidelines.md` for label conventions. If not specified, look at labels available in the repo:

```bash
gh label list --repo <GITHUB_REPO> --limit 100 --json name,description
```

Pick labels that match the change. Do not create new labels.

#### 5.3 Apply labels and milestone

```bash
gh pr edit <number> --repo <GITHUB_REPO> --add-label "<label1>,<label2>" --milestone "<milestone>"
```

### 6. Confirm with User

Present the following before proceeding:
- Pre-merge check results (all passed)
- Labels and milestone that were set
- The composed commit message
- Merge strategy (squash)

**If running interactively, wait for explicit user approval. If the prompt authorizes merging without confirmation, proceed directly.**

### 8. Merge

Execute the squash merge:

```bash
gh pr merge <number> --repo <GITHUB_REPO> --squash --subject "<title>" --body "<body>" --delete-branch
```

Verify the merge succeeded:

```bash
gh pr view <number> --repo <GITHUB_REPO> --json state --jq '.state'
```

### 9. Cleanup

- Confirm the remote branch was deleted.
- If the local branch matches the PR branch, switch to `main` and pull:
  ```bash
  git checkout main && git pull
  ```

### 10. Constraints

You MUST:
- Run all pre-merge checks before proceeding
- Abort immediately if any check fails
- Present the commit message before merging (wait for approval only if running interactively)
- Use squash merge (unless the project's `project-guidelines.md` specifies otherwise)
- Delete the remote branch after merge

You MUST NOT:
- Merge with failing CI
- Merge with unresolved review discussions
- Merge without sufficient approvals
- Merge without user confirmation (unless the prompt explicitly authorizes it)
- Merge without labels and milestone set (unless no open milestones exist)
- Force-merge or bypass branch protections
- Create new labels that don't already exist in the repo

### 11. Acceptance Criteria

- All pre-merge checks passed
- Labels and milestone are set on the PR
- Commit message was presented (and approved if running interactively)
- PR is merged with a clean squash commit
- Remote branch is deleted
- Local branch is switched to `main` (if applicable)
