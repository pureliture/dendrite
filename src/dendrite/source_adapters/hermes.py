"""Hermes SQLite source adapter (read-only, profile-local store)."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from .base import TranscriptSourceAdapter
from .common import source_path
from ..capture_window import validate_hermes_capture_window
from ..hermes_cursor import logical_message_key
from ..redaction import redact_public_ingress_text
from ..transcript_source import readonly_wal_connection

HERMES_MESSAGES_TABLE = "messages"


class HermesSqliteSourceAdapter(TranscriptSourceAdapter):
    """hermes: one profile-local SQLite store; read-only, never written."""

    def read_redacted_transcript(self, request: dict) -> str:
        locator = request.get("source_locator") or {}
        path = source_path(locator.get("runtime_handle"))
        session_id = str(request.get("session_id") or "")
        capture_window = request.get("capture_window") if isinstance(request.get("capture_window"), dict) else None
        text = read_hermes_session_text(path, session_id, capture_window=capture_window)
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


def read_hermes_session_rows(path: Path, session_id: str, *, capture_window: dict | None = None) -> list[dict]:
    """Raw messages rows for one session (all columns), timestamp/rowid order.

    Shared row selection for the redacted text lane and the raw bytes
    lane: same table/columns/order predicate, no redaction here. The
    rowid tiebreak makes equal timestamps deterministic. 증분 capture_window가
    있으면 물리 rowid 범위를 먼저 좁히고, logical duplicate로 표시된 rowid는
    drain 시점에도 deterministic하게 제외한다.
    """
    normalized_window = validate_hermes_capture_window(capture_window) if capture_window is not None else None
    conn = readonly_wal_connection(path)
    try:
        conn.row_factory = sqlite3.Row
        columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({HERMES_MESSAGES_TABLE})")}
        if "content" not in columns:
            raise ValueError("source_unreadable")
        order_by = "timestamp, rowid" if "timestamp" in columns else "rowid"
        clauses: list[str] = []
        params: list[object] = []
        if "session_id" in columns:
            if not session_id:
                raise ValueError("source_unreadable")
            clauses.append("session_id = ?")
            params.append(session_id)
        if normalized_window is not None:
            clauses.append("rowid >= ?")
            params.append(normalized_window["rowid_start"])
            clauses.append("rowid <= ?")
            params.append(normalized_window["rowid_end"])
            # Compression clone은 drain에서 다시 본문을 읽지 않는 것이 기본이다.
            # SQLite parameter limit은 statement 전체 기준이라 IN chunking으로는 우회할
            # 수 없으므로 skip set은 JSON parameter 1개로 넘기고, 최종 Python filter도 유지한다.
            skip_values = list(normalized_window["skip_rowids"])
            if skip_values:
                clauses.append("rowid NOT IN (SELECT value FROM json_each(?))")
                params.append(json.dumps(skip_values, separators=(",", ":")))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"SELECT *, rowid AS _rowid FROM {HERMES_MESSAGES_TABLE} {where} ORDER BY {order_by}"
        rows = conn.execute(query, params).fetchall()
    except sqlite3.Error as exc:
        raise ValueError("source_unreadable") from exc
    finally:
        conn.close()
    skip_rowids = set(normalized_window["skip_rowids"]) if normalized_window is not None else set()
    records = []
    for row in rows:
        rowid = row["_rowid"]
        if rowid in skip_rowids:
            continue
        record = {key: row[key] for key in row.keys() if key != "_rowid"}
        record["rowid"] = rowid
        records.append(record)
    if normalized_window is not None and len(records) != normalized_window["row_count"]:
        raise ValueError("capture_window_mismatch")
    return records


def read_hermes_window_key_rowids(path: Path, session_id: str, capture_window: dict) -> list[tuple[str, int]]:
    """delivered window의 logical key/rowid 목록을 metadata만으로 다시 읽는다.

    drain이 마지막 chunk의 ack를 받은 시점에 delivery ledger(cursor DB)에 기록할
    key를 계산하기 위한 읽기다. 본문은 읽지 않고 rowid 범위와 skip set은 delivery가
    사용한 window와 동일하게 적용한다. 사라진 row는 결과에서 빠지므로 그 key도
    기록되지 않는다(source에서 삭제된 row는 capture 대상이 아니다).
    """
    normalized_window = validate_hermes_capture_window(capture_window)
    conn = readonly_wal_connection(path)
    try:
        conn.row_factory = sqlite3.Row
        columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({HERMES_MESSAGES_TABLE})")}
        if "content" not in columns:
            raise ValueError("source_unreadable")
        uid_sql = "message_uid" if "message_uid" in columns else "NULL"
        display_sql = "display_identity" if "display_identity" in columns else "NULL"
        clauses = ["rowid >= ?", "rowid <= ?"]
        params: list[object] = [normalized_window["rowid_start"], normalized_window["rowid_end"]]
        if "session_id" in columns:
            if not session_id:
                raise ValueError("source_unreadable")
            clauses.append("session_id = ?")
            params.append(session_id)
        skip_values = sorted(int(item) for item in normalized_window["skip_rowids"])
        if skip_values:
            clauses.append("rowid NOT IN (SELECT value FROM json_each(?))")
            params.append(json.dumps(skip_values, separators=(",", ":")))
        rows = conn.execute(
            f"SELECT rowid AS rowid, {uid_sql} AS message_uid, {display_sql} AS display_identity "
            f"FROM {HERMES_MESSAGES_TABLE} WHERE {' AND '.join(clauses)} ORDER BY rowid",
            params,
        ).fetchall()
    except sqlite3.Error as exc:
        raise ValueError("source_unreadable") from exc
    finally:
        conn.close()
    skip_rowids = set(skip_values)
    return [
        (logical_message_key(row), int(row["rowid"]))
        for row in rows
        if int(row["rowid"]) not in skip_rowids
    ]


def read_hermes_session_text(path: Path, session_id: str, *, capture_window: dict | None = None) -> str:
    lines = []
    for row in read_hermes_session_rows(path, session_id, capture_window=capture_window):
        content = row.get("content")
        content = "" if content is None else str(content)
        role = str(row["role"]) if row.get("role") is not None else ""
        lines.append(f"{role}: {content}" if role else content)
    return "\n".join(lines)
