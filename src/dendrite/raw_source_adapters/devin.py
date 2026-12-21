"""Devin SQLite raw adapter: main-chain nodes as deterministic JSONL."""
from __future__ import annotations

from pathlib import Path

from ..providers.locators import validate_trusted_devin_store_path
from ..source_adapters.devin import read_devin_session_rows
from .base import RawSourceAdapter, locator_path, locator_session_id
from .common import normalize_json_maybe, serialize_jsonl_records

RAW_DEVIN_SCHEMA = "dendrite_raw_devin_session.v1"


class DevinSqliteRawSourceAdapter(RawSourceAdapter):
    """devin: main-chain message_nodes for one session; read-only store.

    Bytes schema (JSONL, see raw_source_adapters.common): line 1 is
    ``{"schema": RAW_DEVIN_SCHEMA, "provider": "devin",
    "session_id": <id>}``; each following line is one main-chain node
    in chain order: ``{"node_id", "parent_node_id", "chat_message",
    "metadata"}`` with JSON-parseable values embedded structurally.
    Branch nodes off the main chain are excluded. No redaction is
    applied -- unlike the redacted lane's ``read_devin_session_text``,
    which admits only marked user/final-assistant lines.
    """

    def read_raw_bytes(self, locator: dict) -> bytes:
        path = validate_trusted_devin_store_path(locator_path(locator))
        resolved = locator.get("resolved_source_path")
        if resolved is not None:
            if not isinstance(resolved, Path) or path.resolve() != resolved:
                raise ValueError("source_policy_blocked")
            path = resolved
        session_id = locator_session_id(locator)
        rows = read_devin_session_rows(path, session_id)
        records: list[dict] = [
            {"schema": RAW_DEVIN_SCHEMA, "provider": "devin", "session_id": session_id}
        ]
        for row in rows:
            records.append(
                {
                    "node_id": row["node_id"],
                    "parent_node_id": row["parent_node_id"],
                    "chat_message": normalize_json_maybe(row["chat_message"]),
                    "metadata": normalize_json_maybe(row["metadata"]),
                }
            )
        return serialize_jsonl_records(records)
