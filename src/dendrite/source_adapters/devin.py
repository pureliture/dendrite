"""Devin local CLI SQLite source adapter."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from .base import TranscriptSourceAdapter
from .common import source_path
from ..providers.locators import validate_trusted_devin_store_path
from ..redaction import redact_public_ingress_text
from ..transcript_source import readonly_wal_connection

MAX_CHAIN_NODES = 10_000
MAX_NODE_BYTES = 2 * 1024 * 1024
MAX_ADMITTED_TEXT_BYTES = 8 * 1024 * 1024


class DevinSqliteSourceAdapter(TranscriptSourceAdapter):
    """devin: one trusted SQLite store; read-only, never written."""

    def read_redacted_transcript(self, request: dict) -> str:
        locator = request.get("source_locator") or {}
        raw_handle = locator.get("runtime_handle")
        if not isinstance(raw_handle, str) or not raw_handle:
            raise ValueError("source_unproven")
        try:
            trusted = validate_trusted_devin_store_path(Path(raw_handle))
        except ValueError as exc:
            raise ValueError("source_policy_blocked") from exc
        path = source_path(str(trusted))
        session_id = str(request.get("session_id") or "")
        text = read_devin_session_text(path, session_id)
        return redact_public_ingress_text(text)


def read_devin_session_text(path: Path, session_id: str) -> str:
    if not session_id:
        raise ValueError("source_unreadable")
    conn = readonly_wal_connection(path)
    try:
        try:
            conn.execute("BEGIN")
            lines, saw_user, saw_assistant = _read_main_chain_lines(conn, session_id)
            conn.execute("ROLLBACK")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
    finally:
        conn.close()
    if not saw_user or not saw_assistant or not lines:
        raise ValueError("source_parse_failed")
    lines.reverse()
    return "\n".join(lines)


def _read_main_chain_lines(conn: sqlite3.Connection, session_id: str) -> tuple[list[str], bool, bool]:
    try:
        session = conn.execute(
            "SELECT main_chain_id FROM sessions WHERE id = ?",
            (session_id,),
        ).fetchone()
    except sqlite3.Error as exc:
        raise ValueError("source_unreadable") from exc
    if session is None or not _valid_node_id(session[0]):
        raise ValueError("source_parse_failed")

    lines: list[str] = []
    saw_user = False
    saw_assistant = False
    admitted_bytes = 0
    seen: set[int] = set()
    node_id = session[0]
    while node_id is not None:
        if len(seen) >= MAX_CHAIN_NODES or node_id in seen:
            raise ValueError("source_parse_failed")
        seen.add(node_id)
        try:
            row = conn.execute(
                "SELECT parent_node_id, "
                "CASE WHEN length(CAST(chat_message AS BLOB)) <= ? THEN chat_message ELSE NULL END, "
                "length(CAST(chat_message AS BLOB)) "
                "FROM message_nodes WHERE session_id = ? AND node_id = ?",
                (MAX_NODE_BYTES, session_id, node_id),
            ).fetchone()
        except sqlite3.Error as exc:
            raise ValueError("source_unreadable") from exc
        if row is None:
            raise ValueError("source_parse_failed")
        parent_node_id, guarded_message, message_bytes = row
        if parent_node_id is not None and not _valid_node_id(parent_node_id):
            raise ValueError("source_parse_failed")
        if not isinstance(message_bytes, int) or isinstance(message_bytes, bool):
            raise ValueError("source_parse_failed")
        if message_bytes > MAX_NODE_BYTES or guarded_message is None:
            raise ValueError("source_policy_blocked")
        extracted = _devin_message_line(guarded_message, at_head=(node_id == session[0]))
        if extracted is not None:
            role, content = extracted
            content_bytes = len(content.encode("utf-8"))
            if admitted_bytes + content_bytes > MAX_ADMITTED_TEXT_BYTES:
                raise ValueError("source_policy_blocked")
            admitted_bytes += content_bytes
            if role == "user":
                saw_user = True
            else:
                saw_assistant = True
            lines.append(f"{role}: {content}")
        node_id = parent_node_id
    return lines, saw_user, saw_assistant


def _valid_node_id(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _devin_message_line(raw_message, *, at_head: bool) -> tuple[str, str] | None:
    if isinstance(raw_message, (bytes, bytearray)):
        try:
            raw_message = bytes(raw_message).decode("utf-8", errors="strict")
        except (TypeError, UnicodeDecodeError) as exc:
            raise ValueError("source_parse_failed") from exc
    if not isinstance(raw_message, str):
        raise ValueError("source_parse_failed")
    try:
        message = json.loads(raw_message)
    except (TypeError, ValueError) as exc:
        raise ValueError("source_parse_failed") from exc
    if not isinstance(message, dict):
        raise ValueError("source_parse_failed")

    content = message.get("content")
    if not isinstance(content, str) or not content.strip():
        return None
    kind = message.get("role")
    metadata = message.get("metadata")
    if (
        kind == "user"
        and isinstance(metadata, dict)
        and metadata.get("is_user_input") is True
    ):
        return "user", content
    if (
        kind == "assistant"
        and (
            message.get("phase") == "final_answer"
            or (at_head and message.get("phase") is None)
        )
        and not message.get("tool_calls")
    ):
        return "assistant", content
    return None
