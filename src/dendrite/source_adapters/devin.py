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
MAX_METADATA_BYTES = 64 * 1024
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
            lines, saw_user, saw_assistant, saw_summary = _read_main_chain_lines(conn, session_id)
            conn.execute("ROLLBACK")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
    finally:
        conn.close()
    if saw_summary and not saw_user and not saw_assistant:
        raise ValueError("source_parse_failed:compacted_chain_without_turns")
    if not saw_assistant:
        raise ValueError("source_parse_failed:missing_terminal_assistant")
    if not saw_user and not saw_summary:
        raise ValueError("source_parse_failed:missing_user_context")
    if not lines or not any(line.startswith(("user: ", "assistant: ")) for line in lines):
        raise ValueError("source_parse_failed:compacted_chain_without_turns")
    lines.reverse()
    return "\n".join(lines)


def _read_main_chain_lines(conn: sqlite3.Connection, session_id: str) -> tuple[list[str], bool, bool, bool]:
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
    saw_summary = False
    terminal_assistant_admitted = False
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
                "length(CAST(chat_message AS BLOB)), "
                "CASE WHEN length(CAST(metadata AS BLOB)) <= ? THEN metadata ELSE NULL END "
                "FROM message_nodes WHERE session_id = ? AND node_id = ?",
                (MAX_NODE_BYTES, MAX_METADATA_BYTES, session_id, node_id),
            ).fetchone()
        except sqlite3.Error as exc:
            raise ValueError("source_unreadable") from exc
        if row is None:
            raise ValueError("source_parse_failed")
        parent_node_id, guarded_message, message_bytes, guarded_metadata = row
        if parent_node_id is not None and not _valid_node_id(parent_node_id):
            raise ValueError("source_parse_failed")
        if not isinstance(message_bytes, int) or isinstance(message_bytes, bool):
            raise ValueError("source_parse_failed")
        if message_bytes > MAX_NODE_BYTES or guarded_message is None:
            raise ValueError("source_policy_blocked")
        extracted = _devin_message_line(
            guarded_message,
            at_head=(node_id == session[0]),
            summarized_from=_node_summarized_from(guarded_metadata),
            allow_phaseless_assistant=not terminal_assistant_admitted,
        )
        if extracted is not None:
            role, content = extracted
            content_bytes = len(content.encode("utf-8"))
            if admitted_bytes + content_bytes > MAX_ADMITTED_TEXT_BYTES:
                raise ValueError("source_policy_blocked")
            admitted_bytes += content_bytes
            if role == "user":
                saw_user = True
            elif role == "assistant":
                saw_assistant = True
                terminal_assistant_admitted = True
            elif role == "summary":
                saw_summary = True
            lines.append(f"{role}: {content}")
        node_id = parent_node_id
    return lines, saw_user, saw_assistant, saw_summary


def _valid_node_id(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _node_summarized_from(raw_metadata) -> int | None:
    if isinstance(raw_metadata, bytes):
        try:
            raw_metadata = raw_metadata.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(raw_metadata, str) or not raw_metadata:
        return None
    try:
        metadata = json.loads(raw_metadata)
    except ValueError:
        return None
    if not isinstance(metadata, dict):
        return None
    value = metadata.get("summarized_from")
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


def _devin_message_line(raw_message, *, at_head: bool, summarized_from: int | None,
                        allow_phaseless_assistant: bool) -> tuple[str, str] | None:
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
    if kind == "system" and summarized_from is not None:
        return "summary", content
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
            or (message.get("phase") is None and (at_head or allow_phaseless_assistant))
        )
        and not message.get("tool_calls")
    ):
        return "assistant", content
    return None


def read_devin_session_working_directory(path: Path, session_id: str) -> str:
    """Session working_directory for project labeling; empty when unavailable."""
    if not session_id:
        return ""
    try:
        conn = readonly_wal_connection(path)
    except ValueError:
        return ""
    try:
        try:
            row = conn.execute(
                "SELECT working_directory FROM sessions WHERE id = ?",
                (session_id,),
            ).fetchone()
        except sqlite3.Error:
            return ""
    finally:
        conn.close()
    if row is None or not isinstance(row[0], str):
        return ""
    return row[0]


def derive_devin_project_label(working_directory: str, fallback: str) -> str:
    """Repo-aware project label; falls back to canonicalized path then fallback."""
    from ..providers.normalize import canonicalize_project

    value = str(working_directory or "").strip()
    if not value or not value.startswith("/"):
        return fallback
    repo_name = _git_repo_name(Path(value))
    if repo_name:
        return repo_name
    return canonicalize_project(value) or fallback


def _git_repo_name(path: Path) -> str:
    for candidate in (path, *path.parents):
        try:
            is_dir = (candidate / ".git").is_dir()
            is_file = (candidate / ".git").is_file()
        except OSError:
            return ""
        if is_dir:
            return candidate.name
        if is_file:
            try:
                content = (candidate / ".git").read_text(encoding="utf-8", errors="replace")
            except OSError:
                return candidate.name
            for line in content.splitlines():
                if line.startswith("gitdir:"):
                    gitdir = line.split(":", 1)[1].strip()
                    if "/.git/" in gitdir:
                        main_repo = gitdir.split("/.git/", 1)[0]
                        name = main_repo.rstrip("/").rsplit("/", 1)[-1]
                        if name:
                            return name
            return candidate.name
    return ""


def enumerate_devin_sessions(path: Path, *, limit: int | None = None) -> list[tuple[str, int]]:
    """(session_id, main_chain_id) for sessions with a valid chain head."""
    if limit is not None and limit <= 0:
        return []
    conn = readonly_wal_connection(path)
    found: list[tuple[str, int]] = []
    try:
        cursor = conn.execute(
            "SELECT id, main_chain_id FROM sessions WHERE main_chain_id IS NOT NULL ORDER BY created_at"
        )
        for session_id, main_chain_id in cursor:
            if isinstance(session_id, str) and session_id and _valid_node_id(main_chain_id):
                found.append((session_id, main_chain_id))
                if limit is not None and len(found) >= limit:
                    break
    except sqlite3.Error as exc:
        raise ValueError("source_unreadable") from exc
    finally:
        conn.close()
    return found


def count_devin_sessions(path: Path) -> int:
    """Stream-count sessions with a valid chain head (no full list load)."""
    conn = readonly_wal_connection(path)
    count = 0
    try:
        cursor = conn.execute(
            "SELECT id, main_chain_id FROM sessions WHERE main_chain_id IS NOT NULL ORDER BY created_at"
        )
        for session_id, main_chain_id in cursor:
            if isinstance(session_id, str) and session_id and _valid_node_id(main_chain_id):
                count += 1
    except sqlite3.Error as exc:
        raise ValueError("source_unreadable") from exc
    finally:
        conn.close()
    return count

def read_devin_session_rows(path: Path, session_id: str) -> list[dict]:
    """Raw main-chain message_nodes rows for one session, chronological.

    Shared row selection for the raw bytes lane: walks parent links from
    the session's main_chain_id head, fails closed on a missing/invalid
    head, dangling node, cycle, or over-long chain, and returns every
    node's raw columns unredacted in chain order. No trusted-path check
    here -- capture-time spool validation owns path authority, exactly
    like the hermes/opencode row readers.
    """
    if not session_id:
        raise ValueError("source_unreadable")
    conn = readonly_wal_connection(path)
    rows: list[dict] = []
    try:
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("BEGIN")
            try:
                session = conn.execute(
                    "SELECT main_chain_id FROM sessions WHERE id = ?",
                    (session_id,),
                ).fetchone()
                if session is None or not _valid_node_id(session["main_chain_id"]):
                    raise ValueError("source_parse_failed")
                seen: set[int] = set()
                node_id = session["main_chain_id"]
                while node_id is not None:
                    if len(seen) >= MAX_CHAIN_NODES or node_id in seen:
                        raise ValueError("source_parse_failed")
                    seen.add(node_id)
                    try:
                        row = conn.execute(
                            "SELECT node_id, parent_node_id, chat_message, metadata "
                            "FROM message_nodes WHERE session_id = ? AND node_id = ?",
                            (session_id, node_id),
                        ).fetchone()
                    except sqlite3.Error as exc:
                        raise ValueError("source_unreadable") from exc
                    if row is None:
                        raise ValueError("source_parse_failed")
                    parent_node_id = row["parent_node_id"]
                    if parent_node_id is not None and not _valid_node_id(parent_node_id):
                        raise ValueError("source_parse_failed")
                    if not _valid_node_id(row["node_id"]):
                        raise ValueError("source_parse_failed")
                    rows.append(
                        {
                            "node_id": row["node_id"],
                            "parent_node_id": parent_node_id,
                            "chat_message": row["chat_message"],
                            "metadata": row["metadata"],
                        }
                    )
                    node_id = parent_node_id
            finally:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
        except sqlite3.Error as exc:
            raise ValueError("source_unreadable") from exc
    finally:
        conn.close()
    rows.reverse()
    return rows
