"""Hermes SQLite source adapter (read-only, profile-local store)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

from .base import TranscriptSourceAdapter
from .common import trusted_source_path
from ..redaction import redact_public_ingress_text
from ..transcript_source import readonly_wal_connection

HERMES_MESSAGES_TABLE = "messages"


class HermesSqliteSourceAdapter(TranscriptSourceAdapter):
    """hermes: one profile-local SQLite store; read-only, never written."""

    def read_redacted_transcript(self, request: dict) -> str:
        locator = request.get("source_locator") or {}
        provider = str(request.get("provider") or "")
        path = trusted_source_path(provider, locator.get("runtime_handle"))
        session_id = str(request.get("session_id") or "")
        text = read_hermes_session_text(path, session_id)
        return redact_public_ingress_text(text)


def enumerate_hermes_sessions(db_path, *, limit: int | None = None) -> list[str]:
    if limit is not None and limit <= 0:
        return []
    path = Path(db_path)
    if not path.is_file() or path.is_symlink():
        return []
    try:
        conn = readonly_wal_connection(path)
    except ValueError:
        return []
    try:
        columns = {row[1] for row in conn.execute(f"PRAGMA table_info({HERMES_MESSAGES_TABLE})")}
        if not columns:
            return []
        if "session_id" not in columns:
            return [""]
        query = (
            f"SELECT DISTINCT session_id FROM {HERMES_MESSAGES_TABLE} "
            "WHERE session_id IS NOT NULL ORDER BY session_id"
        )
        if limit is not None:
            rows = conn.execute(f"{query} LIMIT ?", (limit,)).fetchall()
        else:
            rows = conn.execute(query).fetchall()
    except sqlite3.Error:
        return []
    finally:
        conn.close()
    return [str(row[0]) for row in rows]


def count_hermes_sessions(db_path) -> int:
    path = Path(db_path)
    if not path.is_file() or path.is_symlink():
        return 0
    try:
        conn = readonly_wal_connection(path)
    except ValueError:
        return 0
    try:
        columns = {row[1] for row in conn.execute(f"PRAGMA table_info({HERMES_MESSAGES_TABLE})")}
        if not columns:
            return 0
        if "session_id" not in columns:
            return 1
        row = conn.execute(
            f"SELECT COUNT(DISTINCT session_id) FROM {HERMES_MESSAGES_TABLE} "
            "WHERE session_id IS NOT NULL"
        ).fetchone()
    except sqlite3.Error:
        return 0
    finally:
        conn.close()
    return int(row[0]) if row is not None and row[0] is not None else 0


def read_hermes_session_rows(path: Path, session_id: str) -> list[dict]:
    """Raw messages rows for one session (all columns), timestamp/rowid order.

    Shared row selection for the redacted text lane and the raw bytes
    lane: same table/columns/order predicate, no redaction here. The
    rowid tiebreak makes equal timestamps deterministic.
    """
    conn = readonly_wal_connection(path)
    try:
        conn.row_factory = sqlite3.Row
        columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({HERMES_MESSAGES_TABLE})")}
        if "content" not in columns:
            raise ValueError("source_unreadable")
        order_by = "timestamp, rowid" if "timestamp" in columns else "rowid"
        where, params = "", ()
        if "session_id" in columns:
            if not session_id:
                raise ValueError("source_unreadable")
            where, params = "WHERE session_id = ?", (session_id,)
        query = f"SELECT *, rowid AS _rowid FROM {HERMES_MESSAGES_TABLE} {where} ORDER BY {order_by}"
        rows = conn.execute(query, params).fetchall()
    except sqlite3.Error as exc:
        raise ValueError("source_unreadable") from exc
    finally:
        conn.close()
    records = []
    for row in rows:
        record = {key: row[key] for key in row.keys() if key != "_rowid"}
        record["rowid"] = row["_rowid"]
        records.append(record)
    return records


def read_hermes_session_text(path: Path, session_id: str) -> str:
    lines = []
    for row in read_hermes_session_rows(path, session_id):
        content = row.get("content")
        content = "" if content is None else str(content)
        role = str(row["role"]) if row.get("role") is not None else ""
        lines.append(f"{role}: {content}" if role else content)
    return "\n".join(lines)
