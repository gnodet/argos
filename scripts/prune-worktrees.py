#!/usr/bin/env python3
"""
prune-worktrees.py — Daily cleanup of merged/closed PR worktrees in /Users/gnodet/work/

Usage:
    python3 prune-worktrees.py [--dry-run] [--yes]

Flags:
    --dry-run   Show what would be deleted, do nothing
    --yes       Skip confirmation prompt (for cron use)
    --verbose   Print detailed info for each dir

The script:
  1. Lists all dirs in OSS_DIR that are not known main repos
  2. Identifies registered git worktrees vs standalone clones
  3. Checks PR state via `gh pr view` (batch per repo)
  4. Deletes dirs whose PR is MERGED or CLOSED
  5. Prunes stale git worktree refs from each affected main repo
"""

import os
import re
import sys
import json
import subprocess
from pathlib import Path
from collections import defaultdict

# ── Config ──────────────────────────────────────────────────────────────────

OSS_DIR = Path("/Users/gnodet/work")

# Main repos to never delete — extend as needed
MAIN_REPOS = {
    "maven", "camel", "jline3", "scalpel", "pilot", "domtrip", "toolbox",
    "hermes-agent", "hermes-pr-gateway",
    "maven-resolver", "maven-filtering", "maven-clean-plugin",
    "maven-jar-plugin", "maven-install-plugin", "maven-resources-plugin",
    "maven-compiler-plugin", "maven-archiver", "maven-deploy-plugin",
    "maven-artifact-plugin", "camel-spring-boot", "sisu-project",
}

# Repo → (gh repo slug, issue vs PR lookup)
REPO_SLUGS = {
    "maven":                    ("apache/maven",               "pr"),
    "camel":                    ("apache/camel",               "pr"),
    "jline3":                   ("jline/jline3",               "pr"),
    "scalpel":                  ("maveniverse/scalpel",        "pr"),
    "pilot":                    ("maveniverse/pilot",          "pr"),
    "domtrip":                  ("maveniverse/domtrip",        "pr"),
    "toolbox":                  ("maveniverse/toolbox",        "pr"),
    "maven-resolver":           ("apache/maven-resolver",     "pr"),
    "maven-filtering":          ("apache/maven-filtering",    "pr"),
    "maven-clean-plugin":       ("apache/maven-clean-plugin", "pr"),
    "maven-jar-plugin":         ("apache/maven-jar-plugin",   "pr"),
    "maven-install-plugin":     ("apache/maven-install-plugin","pr"),
    "maven-resources-plugin":   ("apache/maven-resources-plugin","pr"),
    "maven-compiler-plugin":    ("apache/maven-compiler-plugin","pr"),
    "maven-archiver":           ("apache/maven-archiver",     "pr"),
    "maven-deploy-plugin":      ("apache/maven-deploy-plugin","pr"),
    "creadur-rat":              ("apache/creadur-rat",        "pr"),
    "modello":                  ("codehaus-plexus/modello",   "pr"),
    "cyclonedx-maven-plugin":   ("CycloneDX/cyclonedx-maven-plugin","pr"),
    "dependabot-core":          ("dependabot/dependabot-core","pr"),
    "epubs":                    ("gnodet/epubs",               "pr"),
    "maven-mvnd":               ("apache/maven-mvnd",         "pr"),
    "maven-dist-tool":          ("apache/maven-dist-tool",    "pr"),
    "maven-surefire":           ("apache/maven-surefire",     "pr"),
    "maven-shade-plugin":       ("apache/maven-shade-plugin", "pr"),
    "maven-site":               ("apache/maven-site",         "pr"),
    "maven-help-plugin":        ("apache/maven-help-plugin",  "pr"),
    "maven-source-plugin":      ("apache/maven-source-plugin","pr"),
    "maven-war-plugin":         ("apache/maven-war-plugin",   "pr"),
    "maven-integration-testing":("apache/maven-integration-testing","pr"),
    "maven-gh-actions-shared":  ("apache/maven-gh-actions-shared","pr"),
    "maven-plugin-tools":       ("apache/maven-plugin-tools", "pr"),
    "camel-spring-boot":        ("apache/camel-spring-boot",  "pr"),
}

# Patterns to extract (project, number) from dir names
# Order matters — most specific first
PR_PATTERNS = [
    # <project>-pr-<N>[-suffix]
    re.compile(r'^(?P<proj>.+?)-pr-(?P<num>\d+)(?:-.*)?$'),
    # <project>-backport-<N>[-suffix]
    re.compile(r'^(?P<proj>.+?)-backport-(?P<num>\d+)(?:-.*)?$'),
    # <project>-port-<N>[-suffix]
    re.compile(r'^(?P<proj>.+?)-port-(?P<num>\d+)(?:-.*)?$'),
]

# ── Helpers ──────────────────────────────────────────────────────────────────

def run(cmd, **kwargs):
    return subprocess.run(cmd, capture_output=True, text=True, **kwargs)


def get_registered_worktrees(main_repos):
    """Return set of absolute paths that are registered git worktrees."""
    from concurrent.futures import ThreadPoolExecutor

    def list_worktrees_for_repo(repo):
        repo_dir = OSS_DIR / repo
        if not repo_dir.is_dir():
            return []
        r = run(["git", "-C", str(repo_dir), "worktree", "list", "--porcelain"])
        if r.returncode != 0:
            return []
        pairs = []
        for line in r.stdout.splitlines():
            if line.startswith("worktree "):
                p = Path(line[len("worktree "):])
                if p != repo_dir:
                    pairs.append((str(p), str(repo_dir)))
        return pairs

    worktree_paths = set()
    worktree_parent = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for pairs in ex.map(list_worktrees_for_repo, main_repos):
            for path, parent in pairs:
                worktree_paths.add(path)
                worktree_parent[path] = parent
    return worktree_paths, worktree_parent


def check_pr_state(repo_slug, pr_num, dir_path=None):
    """Return 'MERGED', 'CLOSED', 'OPEN', or 'UNKNOWN'.

    Falls back to branch-name search when the PR number doesn't exist upstream
    (happens when the dir was named after a local issue/branch number, not the
    upstream PR number — e.g. domtrip-pr-304 → upstream PR #305).
    """
    r = run(["gh", "pr", "view", str(pr_num), "--repo", repo_slug,
             "--json", "state,mergedAt"])
    if r.returncode == 0:
        try:
            data = json.loads(r.stdout)
            return data.get("state", "UNKNOWN")
        except json.JSONDecodeError:
            pass

    # Fallback: search by branch name from the worktree dir
    if dir_path and Path(dir_path).is_dir():
        branch = run(["git", "-C", dir_path, "branch", "--show-current"]).stdout.strip()
        if branch:
            r2 = run(["gh", "pr", "list", "--repo", repo_slug, "--state", "all",
                      "--search", f"head:{branch}", "--json", "state", "--limit", "1"])
            if r2.returncode == 0:
                try:
                    items = json.loads(r2.stdout)
                    if items:
                        return items[0].get("state", "UNKNOWN")
                except json.JSONDecodeError:
                    pass

    return "UNKNOWN"


def find_project_for_dir(dirname):
    """
    Try to find which main project a dir belongs to by longest prefix match.
    E.g. 'maven-compiler-plugin-pr-123' → 'maven-compiler-plugin'
    """
    # Try each pattern
    for pat in PR_PATTERNS:
        m = pat.match(dirname)
        if m:
            proj = m.group("proj")
            num = int(m.group("num"))
            # Find the actual main repo (longest matching prefix)
            candidates = [r for r in MAIN_REPOS if proj.startswith(r) or r.startswith(proj) or proj == r]
            # Also try exact match first
            if proj in REPO_SLUGS:
                return proj, num
            # Try longest prefix
            best = max(candidates, key=len) if candidates else None
            if best and best in REPO_SLUGS:
                return best, num
            # Return proj even if not in REPO_SLUGS — caller handles UNKNOWN
            return proj, num
    return None, None


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    dry_run = "--dry-run" in sys.argv
    auto_yes = "--yes" in sys.argv
    verbose = "--verbose" in sys.argv

    if dry_run:
        print("🔍 DRY RUN — no files will be deleted\n")

    # Step 1: list all candidate dirs
    all_dirs = sorted(d.name for d in OSS_DIR.iterdir() if d.is_dir())
    candidates = [d for d in all_dirs if d not in MAIN_REPOS]

    print(f"Found {len(candidates)} candidate dirs (excluding {len(MAIN_REPOS)} main repos)\n")

    # Step 2: identify registered worktrees
    print("Checking registered git worktrees...")
    worktree_paths, worktree_parent = get_registered_worktrees(MAIN_REPOS)
    print(f"  {len(worktree_paths)} registered worktrees found\n")

    # Step 3: for each candidate, try to determine PR state
    # Group by (repo_slug, pr_num) to batch calls per repo
    to_check = []     # (dirname, proj, pr_num, is_worktree)
    unrecognized = [] # dirs we can't parse

    for dirname in candidates:
        proj, num = find_project_for_dir(dirname)
        abs_path = str(OSS_DIR / dirname)
        is_wt = abs_path in worktree_paths
        if proj is not None and num is not None:
            to_check.append((dirname, proj, num, is_wt))
        else:
            unrecognized.append((dirname, is_wt))

    # Step 4: batch PR state checks
    print(f"Checking PR state for {len(to_check)} dirs (parallel)...\n")
    results = []  # (dirname, state, is_worktree, proj, num)

    # Separate known-slug items from unknown
    known = [(d, proj, num, is_wt) for d, proj, num, is_wt in to_check
             if REPO_SLUGS.get(proj, (None, None))[0] is not None]
    unknown_slug = [(d, proj, num, is_wt) for d, proj, num, is_wt in to_check
                    if REPO_SLUGS.get(proj, (None, None))[0] is None]

    for dirname, proj, num, is_wt in unknown_slug:
        results.append((dirname, "UNKNOWN", is_wt, proj, num))

    # Parallel check using ThreadPoolExecutor
    from concurrent.futures import ThreadPoolExecutor, as_completed

    def check_one(item):
        dirname, proj, num, is_wt = item
        slug = REPO_SLUGS[proj][0]
        dir_path = str(OSS_DIR / dirname)
        state = check_pr_state(slug, num, dir_path=dir_path)
        return (dirname, state, is_wt, proj, num)

    # Group by slug for progress tracking
    by_slug = defaultdict(int)
    for d, proj, num, is_wt in known:
        slug = REPO_SLUGS[proj][0]
        by_slug[slug] += 1
    for slug, count in sorted(by_slug.items()):
        print(f"  [{slug}] {count} PRs to check")
    print()

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = {executor.submit(check_one, item): item for item in known}
        for future in as_completed(futures):
            dirname, state, is_wt, proj, num = future.result()
            if verbose:
                wt_label = "worktree" if is_wt else "clone"
                print(f"  {dirname} → {state} ({wt_label})")
            results.append((dirname, state, is_wt, proj, num))

    # Step 5: partition results
    to_delete = [(d, is_wt, proj, num) for d, state, is_wt, proj, num in results
                 if state in ("MERGED", "CLOSED")]
    to_keep   = [(d, state, is_wt) for d, state, is_wt, proj, num in results
                 if state == "OPEN"]
    unknown   = [(d, state, is_wt) for d, state, is_wt, proj, num in results
                 if state == "UNKNOWN"]

    print(f"\n{'─'*60}")
    print(f"  To delete (MERGED/CLOSED): {len(to_delete)}")
    print(f"  To keep   (OPEN):          {len(to_keep)}")
    print(f"  Unknown (can't parse/find): {len(unknown) + len(unrecognized)}")
    print(f"{'─'*60}\n")

    if to_delete:
        print("Dirs to DELETE:")
        for d, is_wt, proj, num in sorted(to_delete):
            wt_label = "[worktree]" if is_wt else "[clone]"
            print(f"  {wt_label} {d}")
        print()

    if unknown:
        print("Dirs with UNKNOWN state (skipped):")
        for d, state, is_wt in sorted(unknown):
            print(f"  {d}")
        print()

    if unrecognized:
        print("Dirs not matching any PR pattern (skipped):")
        for d, is_wt in sorted(unrecognized):
            wt_label = "[worktree]" if is_wt else "[clone/other]"
            print(f"  {wt_label} {d}")
        print()

    if not to_delete:
        print("✅ Nothing to delete.")
        return

    if dry_run:
        print(f"DRY RUN: would delete {len(to_delete)} dirs")
        return

    # Confirmation
    if not auto_yes:
        answer = input(f"Delete {len(to_delete)} dirs? [y/N] ").strip().lower()
        if answer != "y":
            print("Aborted.")
            return

    # Step 6: delete
    affected_repos = set()
    deleted = []
    errors = []

    for dirname, is_wt, proj, num in sorted(to_delete):
        abs_path = OSS_DIR / dirname
        try:
            # chmod first (git sets d-wxr-xr-x on worktree dirs)
            run(["chmod", "-R", "u+rwx", str(abs_path)])
            import shutil
            shutil.rmtree(abs_path)
            deleted.append(dirname)
            print(f"  ✓ Deleted {dirname}")
            if is_wt:
                parent = worktree_parent.get(str(abs_path))
                if parent:
                    affected_repos.add(parent)
        except Exception as e:
            errors.append((dirname, str(e)))
            print(f"  ✗ Error deleting {dirname}: {e}")

    # Step 7: prune worktree refs in affected main repos (background, can be slow)
    if affected_repos:
        print(f"\nPruning worktree refs in {len(affected_repos)} repos (background)...")
        import threading
        def prune_repo(repo_dir):
            r = run(["git", "-C", repo_dir, "worktree", "prune", "-v"])
            pruned = [l for l in r.stdout.splitlines() if l.strip()]
            count = len(pruned)
            print(f"  {Path(repo_dir).name}: {count} refs pruned")
        threads = [threading.Thread(target=prune_repo, args=(d,)) for d in sorted(affected_repos)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)  # max 60s per repo; don't block the script

    # Summary
    print(f"\n{'='*60}")
    print(f"Deleted: {len(deleted)}  Errors: {len(errors)}")
    if errors:
        print("Errors:")
        for d, e in errors:
            print(f"  {d}: {e}")

    # Disk usage
    r = run(["du", "-sh", str(OSS_DIR)])
    if r.returncode == 0:
        print(f"OSS dir size now: {r.stdout.split()[0]}")

    # Step 8: prune stale backport-bot scratch worktrees
    # The backport bot creates camel-port-* dirs in the scratch cache and /tmp.
    # After sessions end, the filesystem dirs remain but git refs are stale.
    # Clean up:
    #   a) Remove stale scratch dirs (older than 24h idle — bot never reuses them)
    #   b) git worktree prune on camel to drop orphaned refs
    _prune_backport_scratch(dry_run)


def _prune_backport_scratch(dry_run: bool) -> None:
    """Remove stale camel-port-* scratch dirs and prune git refs."""
    import shutil
    import time

    SCRATCH_DIR = Path("/tmp/forgebot-scratch")
    TMP_DIR = Path("/tmp")
    CAMEL_REPO = Path("/Users/gnodet/work/camel")
    MAX_AGE_SECONDS = 24 * 3600  # 24h

    now = time.time()
    stale_dirs = []

    for base in (SCRATCH_DIR, TMP_DIR):
        if not base.is_dir():
            continue
        try:
            entries = list(base.iterdir())
        except PermissionError:
            continue
        for d in entries:
            if not d.name.startswith("camel-port-"):
                continue
            if not d.is_dir():
                continue
            try:
                mtime = d.stat().st_mtime
            except OSError:
                continue
            age = now - mtime
            if age > MAX_AGE_SECONDS:
                stale_dirs.append(d)

    if not stale_dirs:
        print("\n✅ No stale camel-port-* scratch dirs found.")
    else:
        print(f"\n🧹 Stale camel-port-* scratch dirs ({len(stale_dirs)}):")
        for d in sorted(stale_dirs):
            age_h = (now - d.stat().st_mtime) / 3600
            print(f"  {d}  (idle {age_h:.0f}h)")

        if not dry_run:
            deleted = 0
            for d in stale_dirs:
                try:
                    run(["chmod", "-R", "u+rwx", str(d)])
                    shutil.rmtree(d, ignore_errors=True)
                    deleted += 1
                except Exception as e:
                    print(f"  ✗ {d.name}: {e}")
            print(f"  Deleted {deleted}/{len(stale_dirs)} dirs")

    # Always prune git refs — fast even with 1000+ stale refs
    if not dry_run and CAMEL_REPO.is_dir():
        print("\n🔧 Pruning camel git worktree refs...", flush=True)
        r = run(["git", "-C", str(CAMEL_REPO), "worktree", "prune", "-v"])
        pruned = [l for l in r.stdout.splitlines() if l.strip()]
        print(f"  {len(pruned)} stale refs pruned")


if __name__ == "__main__":
    main()
