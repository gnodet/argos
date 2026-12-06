"""Entry point — server startup, shutdown, main()."""

import os
import signal
import threading
import time
from http.server import ThreadingHTTPServer

import forgebot.config as cfg
from .config import BIND, PORT, PID_FILE, MAX_WORKERS
from .db import init_db, _sse_publish, log
from . import github
from .github import _load_projects, _load_pr_cache, _fetch_prs_bg, _fetch_prs_full, _pr_cache, _projects
from .signals import load_registry, save_registry, _startup_reconcile
from .webhooks import _load_secrets_from_env
from .sessions import _active_sessions, _sessions_lock, _finish_session
from .queue import (
    _load_actions, _load_rules, _load_dispatch_rules, _load_prompts,
    _load_models, _try_dispatch_next_job, _dispatch_triage_fixes,
    _session_reaper, _worker_lock, _running_workers,
)
from .worktrees import _load_worktrees, _worktree_cleanup_loop
from .crons import _load_crons, cron_scheduler, _save_crons, _running_crons, _running_crons_lock
from .poller import poller_loop
from .http import ForgebotHandler, _ui_watcher


def _graceful_shutdown(server):
    """Graceful shutdown: pause, drain sessions, exit."""
    if cfg._shutting_down:
        return
    cfg._shutting_down = True

    log.info("Graceful shutdown initiated")

    with cfg._pause_lock:
        cfg._PAUSED = True
    log.info("Shutdown: paused all listeners")

    threading.Thread(target=server.shutdown, daemon=True).start()
    log.info("Shutdown: HTTP server stopping")

    deadline = time.time() + cfg.SHUTDOWN_TIMEOUT
    while time.time() < deadline:
        with _worker_lock:
            workers = _running_workers
        with _sessions_lock:
            active_ids = list(_active_sessions.keys())
            active_states = {k: v for k, v in _active_sessions.items()}
        with _running_crons_lock:
            crons = len(_running_crons)
        for sid, state in active_states.items():
            proc = state.get("proc")
            if proc and proc.poll() is not None:
                log.warning("Shutdown: session %s process already exited (rc=%d), reaping",
                            sid[:8], proc.returncode)
                _finish_session(sid, "done" if proc.returncode == 0 else "error",
                                exit_code=proc.returncode)
        active = len(_active_sessions)
        if workers == 0 and active == 0 and crons == 0:
            break
        remaining = int(deadline - time.time())
        log.info("Shutdown: waiting for %d session(s), %d cron(s) (%ds left)",
                 active, crons, remaining)
        time.sleep(5)

    with _worker_lock:
        workers = _running_workers
    active = len(_active_sessions)
    if active > 0:
        log.warning("Shutdown: %d session(s) still running after timeout, exiting anyway", active)
    else:
        log.info("Shutdown: all sessions finished")

    save_registry()
    _save_crons()
    log.info("Shutdown: state saved")

    cfg._shutdown_event.set()


def main() -> None:
    log.info("ForgeBot starting on http://%s:%d (workers=%d)",
             BIND, PORT, MAX_WORKERS)
    PID_FILE.write_text(str(os.getpid()))
    init_db()
    _load_actions()
    _load_rules()
    _load_dispatch_rules()
    _load_prompts()
    _load_projects()
    _load_worktrees()
    _load_crons()
    _load_models()
    load_registry()
    _load_secrets_from_env()
    _load_pr_cache()

    def _pr_cache_poller():
        all_repos = []
        for proj in github._projects:
            for repo in proj.get("repos", []):
                if repo not in all_repos:
                    all_repos.append(repo)
        has_cache = bool(github._pr_cache)
        if has_cache:
            log.info("PR cache: refreshing %d repos (from persisted cache)", len(all_repos))
        else:
            log.info("PR cache: warming %d repos (no persisted cache)", len(all_repos))
        for repo in all_repos:
            if cfg._shutting_down:
                return
            try:
                if has_cache:
                    _fetch_prs_bg(repo)
                else:
                    _fetch_prs_full(repo)
            except Exception as e:
                log.warning("Cache warm failed for %s: %s", repo, e)
            time.sleep(1 if has_cache else 3)
        log.info("PR cache warmed for %d repos", len(all_repos))
        if not cfg._shutting_down:
            try:
                _startup_reconcile()
            except Exception as e:
                log.error("Startup reconciliation failed: %s", e, exc_info=True)
        while not cfg._shutting_down:
            time.sleep(120)
            for repo in all_repos:
                if cfg._shutting_down:
                    return
                try:
                    _fetch_prs_bg(repo)
                except Exception as e:
                    log.warning("PR poll failed for %s: %s", repo, e)
                time.sleep(2)
    threading.Thread(target=_pr_cache_poller, daemon=True, name="pr-cache-poller").start()

    _try_dispatch_next_job()
    _dispatch_triage_fixes()

    threading.Thread(target=poller_loop, name="poller", daemon=True).start()
    threading.Thread(target=cron_scheduler, name="cron-scheduler", daemon=True).start()
    threading.Thread(target=_session_reaper, name="session-reaper", daemon=True).start()
    threading.Thread(target=_worktree_cleanup_loop, name="wt-cleanup", daemon=True).start()
    threading.Thread(target=_ui_watcher, name="ui-watcher", daemon=True).start()

    server = ThreadingHTTPServer((BIND, PORT), ForgebotHandler)
    log.info("ForgeBot ready — open http://localhost:%d", PORT)

    def _sig_handler(signum, frame):
        sig_name = signal.Signals(signum).name
        log.info("Received %s", sig_name)
        threading.Thread(target=_graceful_shutdown, args=(server,),
                         daemon=True, name="shutdown").start()

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    try:
        server.serve_forever()
    finally:
        cfg._shutdown_event.wait(timeout=cfg.SHUTDOWN_TIMEOUT + 10)
        PID_FILE.unlink(missing_ok=True)
        log.info("ForgeBot stopped.")
