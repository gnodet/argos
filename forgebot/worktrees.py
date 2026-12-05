"""Worktree management — project worktrees, managed per-session worktrees, skills, and file explorer."""

import json
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Optional

from .config import SCRIPTS_DIR, FORGEBOT_CONFIG_DIR, FORGEBOT_SKILLS_DIR, _MANAGED_WT_BASE
from .db import _db_lock, _get_db, _repo_to_project, log

# ---------------------------------------------------------------------------
# Project worktree paths
# ---------------------------------------------------------------------------

_WORKTREES_FILE = SCRIPTS_DIR / "forgebot-worktrees.json"
_worktrees_lock = threading.Lock()
_worktrees: dict[str, str] = {}  # project name → worktree path


def _load_worktrees() -> None:
    global _worktrees
    if _WORKTREES_FILE.exists():
        try:
            with open(_WORKTREES_FILE) as f:
                _worktrees = json.load(f)
            log.info("Loaded %d worktree paths", len(_worktrees))
            return
        except Exception as e:
            log.warning("Failed to load worktrees: %s", e)
    _worktrees = {}


def _save_worktrees() -> None:
    try:
        tmp = _WORKTREES_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_worktrees, f, indent=2)
        tmp.replace(_WORKTREES_FILE)
    except Exception as e:
        log.error("Failed to save worktrees: %s", e)


def _get_worktree(project: str) -> Optional[str]:
    with _worktrees_lock:
        wt = _worktrees.get(project)
    if wt and Path(wt).is_dir():
        return wt
    return None


def _discover_worktree(repo: str) -> Optional[str]:
    """Try to find a local worktree for a repo (e.g. apache/maven → ~/work/maven)."""
    name = repo.split("/")[-1] if "/" in repo else repo
    candidates = [
        Path.home() / "work" / name,
        Path.home() / "projects" / name,
        Path.home() / name,
    ]
    for c in candidates:
        if c.is_dir() and (c / ".git").exists():
            return str(c)
    return None


# ---------------------------------------------------------------------------
# Managed worktrees — per-session git worktree isolation
# ---------------------------------------------------------------------------

def _find_managed_worktree(project: str, pr: int = 0, branch: str = "") -> Optional[str]:
    """Find an existing managed worktree for a (project, pr) or (project, branch)."""
    with _db_lock:
        conn = _get_db()
        if pr:
            row = conn.execute(
                "SELECT path FROM managed_worktrees WHERE project=? AND pr=? AND status='active'",
                (project, pr),
            ).fetchone()
        elif branch:
            row = conn.execute(
                "SELECT path FROM managed_worktrees WHERE project=? AND branch=? AND status='active'",
                (project, branch),
            ).fetchone()
        else:
            row = None
        conn.close()
    if row and Path(row["path"]).is_dir():
        return row["path"]
    return None


def _create_managed_worktree(
    project: str, repo: str, pr: int, branch: str, main_worktree: str,
) -> Optional[str]:
    """Create a git worktree for a session. Returns the worktree path or None."""
    if pr:
        slug = f"pr-{pr}"
    else:
        slug = re.sub(r'[^a-zA-Z0-9_.-]', '-', branch)[:80]
    wt_dir = _MANAGED_WT_BASE / project / slug
    if wt_dir.is_dir():
        now = time.time()
        with _db_lock:
            conn = _get_db()
            conn.execute(
                "UPDATE managed_worktrees SET last_used_at=?, status='active' WHERE path=?",
                (now, str(wt_dir)),
            )
            conn.commit()
            conn.close()
        log.info("Reusing existing worktree %s", wt_dir)
        return str(wt_dir)

    wt_dir.parent.mkdir(parents=True, exist_ok=True)

    local_branch = f"forgebot/{slug}"
    if pr:
        fetch = subprocess.run(
            ["git", "fetch", "origin", f"pull/{pr}/head:{local_branch}"],
            cwd=main_worktree, capture_output=True, text=True, timeout=120,
        )
        if fetch.returncode != 0:
            log.warning("Failed to fetch PR ref %s#%d, trying branch: %s",
                        repo, pr, fetch.stderr.strip())
            if branch:
                subprocess.run(
                    ["git", "fetch", "origin", branch],
                    cwd=main_worktree, capture_output=True, text=True, timeout=120,
                )
                local_branch = f"origin/{branch}"
            else:
                return None
    elif branch:
        fetch = subprocess.run(
            ["git", "fetch", "origin", branch],
            cwd=main_worktree, capture_output=True, text=True, timeout=120,
        )
        local_branch = f"forgebot/{slug}"
        if fetch.returncode == 0:
            subprocess.run(
                ["git", "branch", "-f", local_branch, f"origin/{branch}"],
                cwd=main_worktree, capture_output=True, text=True, timeout=30,
            )
        else:
            subprocess.run(
                ["git", "fetch", "origin", "main"],
                cwd=main_worktree, capture_output=True, text=True, timeout=120,
            )
            subprocess.run(
                ["git", "branch", "-f", local_branch, "origin/main"],
                cwd=main_worktree, capture_output=True, text=True, timeout=30,
            )
    else:
        return None

    result = subprocess.run(
        ["git", "worktree", "add", str(wt_dir), local_branch],
        cwd=main_worktree, capture_output=True, text=True, timeout=180,
    )
    if result.returncode != 0:
        log.error("Failed to create worktree %s: %s", wt_dir, result.stderr.strip())
        return None

    now = time.time()
    with _db_lock:
        conn = _get_db()
        conn.execute(
            """INSERT OR REPLACE INTO managed_worktrees
               (project, repo, pr, branch, path, main_worktree, created_at, last_used_at, status)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active')""",
            (project, repo, pr, branch, str(wt_dir), main_worktree, now, now),
        )
        conn.commit()
        conn.close()

    log.info("Created managed worktree: %s → %s", slug, wt_dir)
    return str(wt_dir)


def _ensure_session_worktree(session: dict, main_worktree: str) -> Optional[str]:
    """Create or reuse an isolated worktree for a code-modifying session."""
    if not main_worktree:
        return None

    repo = session.get("repo", "")
    pr = session.get("pr", 0)
    branch = session.get("branch", "")
    project = _repo_to_project(repo)

    if not branch and pr:
        from .github import _get_pr_data
        pr_data = _get_pr_data(repo, pr)
        if pr_data:
            branch = pr_data.get("head_ref", "")

    if not pr and not branch:
        return None

    existing = _find_managed_worktree(project, pr=pr, branch=branch)
    if existing:
        now = time.time()
        with _db_lock:
            conn = _get_db()
            conn.execute(
                "UPDATE managed_worktrees SET last_used_at=? WHERE path=?",
                (now, existing),
            )
            conn.commit()
            conn.close()
        log.info("Session %s reusing worktree %s", session.get("id", "?"), existing)
        return existing

    return _create_managed_worktree(project, repo, pr, branch, main_worktree)


def _remove_managed_worktree(wt_id: int, path: str, main_wt: str) -> bool:
    """Remove a single managed worktree from disk and DB."""
    wt_path = Path(path)
    if wt_path.is_dir():
        result = subprocess.run(
            ["git", "worktree", "remove", "--force", str(wt_path)],
            cwd=main_wt, capture_output=True, text=True, timeout=60,
        )
        if result.returncode != 0:
            log.warning("git worktree remove failed for %s: %s", path, result.stderr.strip())
            try:
                shutil.rmtree(wt_path)
            except Exception as e:
                log.error("Failed to remove worktree dir %s: %s", path, e)
                return False
        subprocess.run(
            ["git", "worktree", "prune"],
            cwd=main_wt, capture_output=True, timeout=30,
        )

    with _db_lock:
        conn = _get_db()
        conn.execute("DELETE FROM managed_worktrees WHERE id=?", (wt_id,))
        conn.commit()
        conn.close()

    local_ref = f"forgebot/{Path(path).name}"
    subprocess.run(
        ["git", "branch", "-D", local_ref],
        cwd=main_wt, capture_output=True, timeout=30,
    )

    log.info("Removed managed worktree: %s", path)
    return True


def _cleanup_pr_worktrees(repo: str, pr: int) -> int:
    """Remove managed worktrees for a merged/closed PR."""
    project = _repo_to_project(repo)
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT id, path, main_worktree FROM managed_worktrees WHERE project=? AND pr=? AND status='active'",
            (project, pr),
        ).fetchall()
        conn.close()
    removed = 0
    for row in rows:
        if _remove_managed_worktree(row["id"], row["path"], row["main_worktree"]):
            removed += 1
    if removed:
        log.info("Cleaned up %d worktree(s) for %s#%d", removed, repo, pr)
    return removed


def list_managed_worktrees() -> list[dict]:
    """List all managed worktrees."""
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT * FROM managed_worktrees ORDER BY last_used_at DESC"
        ).fetchall()
        conn.close()
    result = []
    for row in rows:
        entry = dict(row)
        entry["exists"] = Path(row["path"]).is_dir()
        result.append(entry)
    return result


def _cleanup_stale_worktrees(max_age_hours: float = 0) -> int:
    """Remove worktrees whose PRs are merged/closed, or older than max_age_hours."""
    from .github import _get_pr_data
    with _db_lock:
        conn = _get_db()
        rows = conn.execute(
            "SELECT * FROM managed_worktrees WHERE status='active'"
        ).fetchall()
        conn.close()

    removed = 0
    cutoff = time.time() - max_age_hours * 3600 if max_age_hours > 0 else 0
    for row in rows:
        should_remove = False
        if not Path(row["path"]).is_dir():
            should_remove = True
        elif row["pr"] and row["repo"]:
            pr_data = _get_pr_data(row["repo"], row["pr"])
            if pr_data and pr_data.get("state", "").upper() in ("CLOSED", "MERGED"):
                should_remove = True
        if not should_remove and cutoff and row["last_used_at"] < cutoff:
            should_remove = True
        if should_remove:
            if _remove_managed_worktree(row["id"], row["path"], row["main_worktree"]):
                removed += 1
    return removed


_last_worktree_cleanup: float = 0
_last_worktree_cleanup_removed: int = 0
_WT_CLEANUP_INTERVAL = 24 * 3600


def _worktree_cleanup_loop() -> None:
    """Background thread: periodic cleanup of managed worktrees."""
    global _last_worktree_cleanup, _last_worktree_cleanup_removed
    from .config import _shutting_down
    time.sleep(60)
    while not _shutting_down:
        try:
            removed = _cleanup_stale_worktrees()
            _last_worktree_cleanup = time.time()
            _last_worktree_cleanup_removed = removed
            if removed:
                log.info("Periodic worktree cleanup: removed %d", removed)
        except Exception as e:
            log.error("Worktree cleanup error: %s", e)
        for _ in range(_WT_CLEANUP_INTERVAL):
            from .config import _shutting_down as _sd
            if _sd:
                return
            time.sleep(1)


# ---------------------------------------------------------------------------
# Skills — read/write native Claude .claude/skills/ files from project repos
# ---------------------------------------------------------------------------

def _get_project_skills_dir(project: str) -> Optional[Path]:
    from .github import _projects, _projects_lock
    wt = _get_worktree(project)
    if not wt:
        with _projects_lock:
            proj = next((p for p in _projects if p["name"] == project), None)
        if proj:
            for repo in proj.get("repos", []):
                wt = _discover_worktree(repo)
                if wt:
                    with _worktrees_lock:
                        _worktrees[project] = wt
                    _save_worktrees()
                    break
    if not wt:
        return None
    skills_dir = Path(wt) / ".claude" / "skills"
    return skills_dir if skills_dir.is_dir() else None


def list_project_skills(project: str) -> dict:
    """List all skills for a project from its .claude/skills/ directory."""
    skills_dir = _get_project_skills_dir(project)
    wt = _get_worktree(project)
    result = {"project": project, "worktree": wt or "", "skills": []}
    if not skills_dir:
        return result

    for item in sorted(skills_dir.iterdir()):
        if item.is_dir():
            skill_md = item / "SKILL.md"
            if skill_md.exists():
                content = skill_md.read_text(errors="replace")
                sub_files = []
                for f in sorted(item.rglob("*.md")):
                    if f.name != "SKILL.md":
                        sub_files.append({
                            "name": str(f.relative_to(item)),
                            "path": str(f),
                        })
                result["skills"].append({
                    "name": item.name,
                    "type": "directory",
                    "path": str(skill_md),
                    "content": content,
                    "files": sub_files,
                })
        elif item.suffix == ".md" and item.name != "SKILL.md":
            content = item.read_text(errors="replace")
            result["skills"].append({
                "name": item.stem,
                "type": "file",
                "path": str(item),
                "content": content,
                "files": [],
            })
    return result


def read_skill_file(path: str) -> Optional[str]:
    p = Path(path)
    if p.exists() and p.suffix == ".md":
        return p.read_text(errors="replace")
    return None


def write_skill_file(path: str, content: str) -> bool:
    p = Path(path)
    if not p.suffix == ".md":
        return False
    if not str(p).startswith(str(Path.home())):
        return False
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)
    log.info("Wrote skill file: %s", path)
    return True


def list_forgebot_skills() -> list[dict]:
    """List ForgeBot-local skills from forgebot-skills/ directory."""
    if not FORGEBOT_SKILLS_DIR.is_dir():
        return []
    result = []
    for item in sorted(FORGEBOT_SKILLS_DIR.iterdir()):
        if item.suffix == ".md":
            result.append({
                "name": item.stem,
                "path": str(item),
                "content": item.read_text(errors="replace"),
            })
    return result


def _get_skill_hint(project: str = "") -> str:
    """Build a hint for the system prompt listing available skills."""
    parts = []

    if FORGEBOT_SKILLS_DIR.is_dir():
        for item in FORGEBOT_SKILLS_DIR.iterdir():
            if item.suffix == ".md":
                parts.append(item.read_text(errors="replace").strip())

    if project:
        skills_dir = _get_project_skills_dir(project)
        if skills_dir:
            skill_names = []
            for item in skills_dir.iterdir():
                if item.is_dir() and (item / "SKILL.md").exists():
                    skill_names.append(item.name)
                elif item.suffix == ".md":
                    skill_names.append(item.stem)
            if skill_names:
                parts.append(
                    "## Project skills\n\n"
                    "This project has skills available via the Skill tool:\n"
                    + "".join(f"- {name}\n" for name in sorted(skill_names))
                )

    return "\n\n".join(parts)


# ---------------------------------------------------------------------------
# File Explorer — manage scripts/ and claude/ directories
# ---------------------------------------------------------------------------

_ALLOWED_ROOTS = ["scripts", "claude"]


def _validate_file_path(rel_path: str) -> Optional[Path]:
    """Validate a relative path is within allowed roots. Returns absolute Path or None."""
    rel = Path(rel_path)
    if rel.is_absolute():
        return None
    resolved = (SCRIPTS_DIR / rel).resolve()
    if not str(resolved).startswith(str(SCRIPTS_DIR.resolve())):
        return None
    parts = Path(rel_path).parts
    if not parts or parts[0] not in _ALLOWED_ROOTS:
        return None
    return resolved


def _list_files_recursive(root: Path, base: str) -> list[dict]:
    """List files recursively, returning a tree structure."""
    if not root.is_dir():
        return []
    result = []
    for item in sorted(root.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
        rel = f"{base}/{item.name}" if base else item.name
        if item.is_dir():
            children = _list_files_recursive(item, rel)
            result.append({
                "name": item.name,
                "path": rel,
                "type": "dir",
                "children": children,
            })
        else:
            result.append({
                "name": item.name,
                "path": rel,
                "type": "file",
                "size": item.stat().st_size,
            })
    return result


def list_files(root_dir: str) -> list[dict]:
    """List files under a root directory (must be in _ALLOWED_ROOTS)."""
    parts = Path(root_dir).parts
    if not parts or parts[0] not in _ALLOWED_ROOTS:
        return []
    abs_root = SCRIPTS_DIR / root_dir
    if not abs_root.is_dir():
        return []
    return _list_files_recursive(abs_root, root_dir)


def read_file_content(rel_path: str) -> Optional[str]:
    p = _validate_file_path(rel_path)
    if p and p.is_file():
        return p.read_text(errors="replace")
    return None


def write_file_content(rel_path: str, content: str) -> bool:
    p = _validate_file_path(rel_path)
    if not p:
        return False
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content)
    log.info("Wrote file: %s", rel_path)
    return True


def create_file_or_dir(rel_path: str, file_type: str = "file") -> bool:
    p = _validate_file_path(rel_path)
    if not p:
        return False
    if p.exists():
        return False
    if file_type == "dir":
        p.mkdir(parents=True, exist_ok=True)
    else:
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("")
    log.info("Created %s: %s", file_type, rel_path)
    return True


def delete_file_or_dir(rel_path: str) -> bool:
    p = _validate_file_path(rel_path)
    if not p or not p.exists():
        return False
    if p.is_dir():
        if any(p.iterdir()):
            shutil.rmtree(p)
        else:
            p.rmdir()
    else:
        p.unlink()
    log.info("Deleted: %s", rel_path)
    return True


def rename_file(old_path: str, new_path: str) -> bool:
    p_old = _validate_file_path(old_path)
    p_new = _validate_file_path(new_path)
    if not p_old or not p_new or not p_old.exists() or p_new.exists():
        return False
    p_new.parent.mkdir(parents=True, exist_ok=True)
    p_old.rename(p_new)
    log.info("Renamed: %s → %s", old_path, new_path)
    return True
