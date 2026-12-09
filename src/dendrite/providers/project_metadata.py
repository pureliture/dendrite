"""Read-only provider session metadata extraction for project evidence.

Fail-closed helpers that extract ONLY project-path metadata from trusted
local provider stores. They never read conversation bodies: the omp helper
parses only the first jsonl header line inside a bounded byte window, and
the opencode helper performs a read-only immutable SQLite lookup of the
session directory columns. Any error, symlink, malformed row, or missing
value yields "".
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
from pathlib import Path

OMP_HEADER_MAX_BYTES = 16384
_SESSION_ID_SAFE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,160}$")


def _non_symlink_file(path: str) -> Path | None:
    if not path:
        return None
    candidate = Path(path)
    try:
        if candidate.is_file() and not candidate.is_symlink():
            return candidate
    except OSError:
        return None
    return None


# omp writes metadata rows (``title``/``session``/``model_change`` …) ahead of
# the conversation: the ``session`` header row is typically the second line,
# not the first. Only lines whose prefix carries the session type marker are
# ever parsed, so conversation body lines are never even decoded.
_SESSION_HEADER_SNIFF = re.compile(rb'"type"\s*:\s*"session"')
_SNIFF_PREFIX_BYTES = 160
_MAX_HEADER_LINES = 32


def omp_session_cwd(locator_path: str) -> str:
    """Return the omp session-header cwd for a resolved transcript locator.

    Reads at most OMP_HEADER_MAX_BYTES, scans only leading lines inside that
    window, and full-parses solely lines whose prefix matches the session
    header marker. Conversation body lines are never parsed or decoded.
    """
    candidate = _non_symlink_file(locator_path)
    if candidate is None:
        return ""
    try:
        with open(candidate, "rb") as handle:
            head = handle.read(OMP_HEADER_MAX_BYTES)
    except OSError:
        return ""
    for raw_line in head.split(b"\n")[:_MAX_HEADER_LINES]:
        if not _SESSION_HEADER_SNIFF.search(raw_line[:_SNIFF_PREFIX_BYTES]):
            continue
        try:
            row = json.loads(raw_line.decode("utf-8", "replace"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if not isinstance(row, dict) or row.get("type") != "session":
            continue
        cwd = row.get("cwd")
        if isinstance(cwd, str) and cwd.strip():
            return cwd.strip()
    return ""


def opencode_session_directory(db_path: str, session_id: str) -> str:
    """Return the opencode session directory via read-only immutable SQLite.

    Never writes, never triggers a WAL checkpoint: the connection is
    ``mode=ro&immutable=1`` exactly like the other trusted-store readers.
    """
    if not isinstance(session_id, str) or not _SESSION_ID_SAFE_RE.fullmatch(session_id):
        return ""
    candidate = _non_symlink_file(db_path)
    if candidate is None:
        return ""
    try:
        connection = sqlite3.connect(f"file:{candidate}?mode=ro&immutable=1", uri=True)
    except sqlite3.Error:
        return ""
    try:
        try:
            row = connection.execute(
                "select directory, path from session_v2 where id = ? limit 1",
                (session_id,),
            ).fetchone()
        except sqlite3.Error:
            return ""
    finally:
        connection.close()
    if not row:
        return ""
    for value in row:
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def home_directory_path() -> str:
    return os.path.expanduser("~")
