"""Cron scheduler — periodic script and session execution."""

import datetime
import json
import re
import signal
import subprocess
import threading
import time
from pathlib import Path
from typing import Optional

from .config import SCRIPTS_DIR
from .db import _sse_publish, log

_CRONS_FILE = SCRIPTS_DIR / "forgebot-crons.json"
_crons_lock = threading.Lock()
_crons: list[dict] = []


def _load_crons() -> None:
    global _crons
    if _CRONS_FILE.exists():
        try:
            with open(_CRONS_FILE) as f:
                _crons = json.load(f)
            log.info("Loaded %d cron jobs", len(_crons))
            return
        except Exception as e:
            log.warning("Failed to load crons: %s", e)
    _crons = []


def _save_crons() -> None:
    try:
        tmp = _CRONS_FILE.with_suffix(".tmp")
        with open(tmp, "w") as f:
            json.dump(_crons, f, indent=2)
        tmp.replace(_CRONS_FILE)
    except Exception as e:
        log.error("Failed to save crons: %s", e)


def _cron_matches(expr: str, dt) -> bool:
    parts = expr.strip().split()
    if len(parts) != 5:
        return False

    fields = [
        (dt.minute, 0, 59),
        (dt.hour, 0, 23),
        (dt.day, 1, 31),
        (dt.month, 1, 12),
        (dt.weekday(), 0, 6),
    ]
    cron_weekday = (dt.weekday() + 1) % 7
    fields[4] = (cron_weekday, 0, 6)

    for part, (value, lo, hi) in zip(parts, fields):
        if not _cron_field_matches(part, value, lo, hi):
            return False
    return True


def _cron_field_matches(field: str, value: int, lo: int, hi: int) -> bool:
    for item in field.split(","):
        if "/" in item:
            base, step_s = item.split("/", 1)
            step = int(step_s)
            if base == "*":
                if (value - lo) % step == 0:
                    return True
            elif "-" in base:
                start, end = map(int, base.split("-", 1))
                if start <= value <= end and (value - start) % step == 0:
                    return True
        elif "-" in item:
            start, end = map(int, item.split("-", 1))
            if start <= value <= end:
                return True
        elif item == "*":
            return True
        else:
            if int(item) == value:
                return True
    return False


def add_cron(entry: dict) -> tuple[bool, str]:
    name = entry.get("name", "").strip()
    if not name:
        return False, "name is required"
    if not re.match(r"^[a-zA-Z0-9_-]+$", name):
        return False, "name must be alphanumeric/hyphens/underscores"
    schedule = entry.get("schedule", "").strip()
    if not schedule:
        return False, "schedule is required (cron expression)"
    cron_type = entry.get("type", "script").strip()
    if cron_type not in ("script", "session"):
        return False, "type must be 'script' or 'session'"

    cron = {
        "name": name,
        "schedule": schedule,
        "type": cron_type,
        "command": entry.get("command", "").strip(),
        "prompt": entry.get("prompt", "").strip(),
        "worktree": entry.get("worktree", "").strip(),
        "model": entry.get("model", "").strip(),
        "effort": entry.get("effort", "").strip(),
        "enabled": entry.get("enabled", True),
        "last_run": None,
        "last_status": None,
        "last_error": "",
        "last_duration": None,
    }

    rename_from = entry.get("rename_from", "").strip()

    with _crons_lock:
        if rename_from and rename_from != name:
            old_idx = next((i for i, c in enumerate(_crons) if c["name"] == rename_from), None)
            if old_idx is not None:
                cron["last_run"] = _crons[old_idx].get("last_run")
                cron["last_status"] = _crons[old_idx].get("last_status")
                cron["last_error"] = _crons[old_idx].get("last_error", "")
                cron["last_duration"] = _crons[old_idx].get("last_duration")
                _crons[old_idx] = cron
                action = "Renamed"
            else:
                _crons.append(cron)
                action = "Created"
        else:
            existing = next((i for i, c in enumerate(_crons) if c["name"] == name), None)
            if existing is not None:
                cron["last_run"] = _crons[existing].get("last_run")
                cron["last_status"] = _crons[existing].get("last_status")
                cron["last_error"] = _crons[existing].get("last_error", "")
                cron["last_duration"] = _crons[existing].get("last_duration")
                _crons[existing] = cron
                action = "Updated"
            else:
                _crons.append(cron)
                action = "Created"
        _save_crons()

    log.info("%s cron job: %s (%s)", action, name, schedule)
    return True, f"{action} cron job {name}"


def remove_cron(name: str) -> tuple[bool, str]:
    with _crons_lock:
        idx = next((i for i, c in enumerate(_crons) if c["name"] == name), None)
        if idx is None:
            return False, f"Cron job '{name}' not found"
        del _crons[idx]
        _save_crons()
    log.info("Removed cron job: %s", name)
    return True, f"Removed cron job {name}"


def toggle_cron(name: str, enabled: bool) -> tuple[bool, str]:
    with _crons_lock:
        cron = next((c for c in _crons if c["name"] == name), None)
        if not cron:
            return False, f"Cron job '{name}' not found"
        cron["enabled"] = enabled
        _save_crons()
    action = "Enabled" if enabled else "Paused"
    log.info("%s cron job: %s", action, name)
    return True, f"{action} cron job {name}"


_running_crons: dict[str, dict] = {}
_running_crons_lock = threading.Lock()


def _run_cron_job(cron: dict) -> None:
    name = cron["name"]

    with _running_crons_lock:
        if name in _running_crons:
            log.warning("Cron %s already running (pid=%s) — skipping",
                        name, _running_crons[name].get("pid"))
            return

    start = time.time()
    log.info("Cron firing: %s (%s)", name, cron["type"])

    try:
        if cron["type"] == "script":
            _run_cron_script(cron)
        elif cron["type"] == "session":
            _run_cron_session(cron)
    except Exception as e:
        log.error("Cron %s failed: %s", name, e)
        with _crons_lock:
            c = next((c for c in _crons if c["name"] == name), None)
            if c:
                c["last_status"] = "error"
                c["last_error"] = str(e)[:500]
                c["last_duration"] = round(time.time() - start, 1)
                _save_crons()
    finally:
        with _running_crons_lock:
            _running_crons.pop(name, None)


CRON_LOGS_DIR = SCRIPTS_DIR / "cron-logs"
_CRON_LOG_KEEP = 20


def _run_cron_script(cron: dict) -> None:
    name = cron["name"]
    command = cron["command"]
    worktree = cron.get("worktree") or str(SCRIPTS_DIR)

    script_path = Path(command)
    if not script_path.is_absolute():
        candidate = SCRIPTS_DIR / command
        if candidate.exists():
            script_path = candidate

    if script_path.is_file():
        cmd_args = ["bash", str(script_path)]
    else:
        cmd_args = ["bash", "-c", command]

    CRON_LOGS_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    log_file = CRON_LOGS_DIR / f"{name}-{ts}.log"

    start = time.time()

    with _crons_lock:
        c = next((c for c in _crons if c["name"] == name), None)
        if c:
            c["last_status"] = "running"
            c["last_error"] = ""
            c["last_run"] = start
            _save_crons()

    try:
        proc = subprocess.Popen(
            cmd_args,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            cwd=worktree,
        )
        with _running_crons_lock:
            _running_crons[name] = {"proc": proc, "pid": proc.pid, "started": start}

        try:
            stdout, stderr = proc.communicate(timeout=600)
            stdout = stdout.decode("utf-8", errors="replace")
            stderr = stderr.decode("utf-8", errors="replace")
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, stderr = proc.communicate()
            stdout = stdout.decode("utf-8", errors="replace")
            stderr = "TIMEOUT (600s)\n" + stderr.decode("utf-8", errors="replace")

        exit_code = proc.returncode
        status = "done" if exit_code == 0 else "error"
        error = stderr[:500] if exit_code != 0 else ""

        with open(log_file, "w") as f:
            f.write(f"=== {name} — {ts} ===\n")
            f.write(f"command: {command}\n")
            f.write(f"cwd: {worktree}\n")
            f.write(f"pid: {proc.pid}\n")
            f.write(f"exit_code: {exit_code}\n")
            f.write(f"duration: {round(time.time() - start, 1)}s\n")
            f.write(f"\n=== STDOUT ===\n{stdout}\n")
            if stderr:
                f.write(f"\n=== STDERR ===\n{stderr}\n")

    except Exception as e:
        status = "error"
        error = str(e)[:500]
        with open(log_file, "w") as f:
            f.write(f"=== {name} — {ts} ===\nERROR: {e}\n")

    duration = round(time.time() - start, 1)
    with _crons_lock:
        c = next((c for c in _crons if c["name"] == name), None)
        if c:
            c["last_run"] = time.time()
            c["last_status"] = status
            c["last_error"] = error
            c["last_duration"] = duration
            c["last_log"] = str(log_file)
            _save_crons()

    _prune_cron_logs(name)

    _sse_publish("__all__", "notification", {
        "type": "cron_finished", "name": name, "status": status,
    })
    log.info("Cron %s finished: %s (%.1fs) → %s", name, status, duration, log_file)


def _prune_cron_logs(name: str) -> None:
    if not CRON_LOGS_DIR.is_dir():
        return
    logs = sorted(CRON_LOGS_DIR.glob(f"{name}-*.log"), reverse=True)
    for old in logs[_CRON_LOG_KEEP:]:
        try:
            old.unlink()
        except Exception:
            pass


def list_cron_logs(name: str) -> list[dict]:
    if not CRON_LOGS_DIR.is_dir():
        return []
    logs = sorted(CRON_LOGS_DIR.glob(f"{name}-*.log"), reverse=True)
    result = []
    for p in logs[:_CRON_LOG_KEEP]:
        stat = p.stat()
        result.append({
            "name": p.name,
            "path": str(p),
            "size": stat.st_size,
            "ts": stat.st_mtime,
        })
    return result


def read_cron_log(path: str) -> Optional[str]:
    p = Path(path)
    if p.exists() and str(p).startswith(str(CRON_LOGS_DIR)):
        return p.read_text(errors="replace")
    return None


def kill_cron(name: str) -> tuple[bool, str]:
    with _running_crons_lock:
        state = _running_crons.get(name)
    if not state:
        return False, f"Cron '{name}' is not running"
    proc = state.get("proc")
    if not proc:
        return False, f"No process for cron '{name}'"
    try:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
    except Exception as e:
        return False, f"Failed to kill: {e}"
    log.info("Killed cron job: %s (pid=%s)", name, state.get("pid"))
    return True, f"Killed {name}"


def list_crons() -> list[dict]:
    with _crons_lock:
        result = [dict(c) for c in _crons]
    with _running_crons_lock:
        running_names = set(_running_crons.keys())
        running_pids = {n: s.get("pid") for n, s in _running_crons.items()}
    for c in result:
        is_running = c["name"] in running_names
        c["running"] = is_running
        if is_running:
            c["pid"] = running_pids.get(c["name"])
            c["last_status"] = "running"
    return result


def _run_cron_session(cron: dict) -> None:
    from .sessions import create_session, start_session
    name = cron["name"]
    prompt = cron.get("prompt", "")
    if not prompt:
        raise ValueError("prompt is required for session-type cron jobs")

    session_id = create_session(
        prompt=prompt,
        session_type="cron",
        worktree=cron.get("worktree", ""),
        model=cron.get("model", ""),
    )
    start_session(session_id)

    with _crons_lock:
        c = next((c for c in _crons if c["name"] == name), None)
        if c:
            c["last_run"] = time.time()
            c["last_status"] = "running"
            c["last_error"] = ""
            c["last_duration"] = None
            _save_crons()

    log.info("Cron %s started session %s", name, session_id)


def _trigger_cron(name: str) -> tuple[bool, str]:
    with _crons_lock:
        cron = next((dict(c) for c in _crons if c["name"] == name), None)
    if not cron:
        return False, f"Cron job '{name}' not found"
    threading.Thread(
        target=_run_cron_job, args=(cron,),
        daemon=True, name=f"cron-{name}",
    ).start()
    return True, f"Triggered {name}"


def cron_scheduler() -> None:
    from .config import _shutting_down
    log.info("Cron scheduler started (%d jobs)", len(_crons))
    now = datetime.datetime.now()
    last_check_minute = now.hour * 60 + now.minute

    while not _shutting_down:
        time.sleep(10)
        from .config import _shutting_down as _sd
        if _sd:
            return
        now = datetime.datetime.now()
        current_minute = now.hour * 60 + now.minute
        if current_minute == last_check_minute:
            continue
        last_check_minute = current_minute

        with _crons_lock:
            to_run = [
                dict(c) for c in _crons
                if c.get("enabled", True) and _cron_matches(c["schedule"], now)
            ]

        for cron in to_run:
            threading.Thread(
                target=_run_cron_job, args=(cron,),
                daemon=True, name=f"cron-{cron['name']}",
            ).start()
