"""Shared helpers — JSON file I/O, DB context manager, Result type."""

import json
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple

from .db import _db_lock, _get_db, log


class Result(NamedTuple):
    ok: bool
    message: str


def load_json(path: Path, default=None):
    if path.exists():
        try:
            return json.loads(path.read_text())
        except (json.JSONDecodeError, OSError) as e:
            log.warning("Failed to load %s: %s", path.name, e)
    if callable(default):
        return default()
    if isinstance(default, (list, dict)):
        return type(default)(default)
    return default


def save_json(path: Path, data, **kwargs) -> None:
    kw = {"indent": 2}
    kw.update(kwargs)
    try:
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, **kw))
        tmp.replace(path)
    except (OSError, TypeError) as e:
        log.error("Failed to save %s: %s", path.name, e)


@contextmanager
def db_conn(*, commit=False):
    with _db_lock:
        conn = _get_db()
        try:
            yield conn
            if commit:
                conn.commit()
        finally:
            conn.close()
