"""OpenCode SQLite raw adapter: one session's rows as deterministic JSONL."""
from __future__ import annotations

from ..source_adapters.opencode import read_opencode_session_rows
from .base import RawSourceAdapter, locator_path, locator_session_id
from .common import normalize_json_maybe, serialize_jsonl_records

RAW_OPENCODE_SCHEMA = "dendrite_raw_opencode_session.v1"


class OpenCodeSqliteRawSourceAdapter(RawSourceAdapter):
    """opencode: session_message rows for one session; read-only store.

    Bytes schema (JSONL, see raw_source_adapters.common): line 1 is
    ``{"schema": RAW_OPENCODE_SCHEMA, "provider": "opencode",
    "session_id": <id>}``; each following line is
    ``{"order": <seq|rowid>, "rowid": <rowid>, "type": <type>,
    "data": <original data, JSON-parsed when parseable>}`` in
    seq/rowid order. No redaction is applied.
    """

    def read_raw_bytes(self, locator: dict) -> bytes:
        path = locator_path(locator)
        session_id = locator_session_id(locator)
        rows = read_opencode_session_rows(path, session_id)
        records: list[dict] = [
            {"schema": RAW_OPENCODE_SCHEMA, "provider": "opencode", "session_id": session_id}
        ]
        for row in rows:
            records.append(
                {
                    "order": row["order"],
                    "rowid": row["rowid"],
                    "type": "" if row["type"] is None else str(row["type"]),
                    "data": normalize_json_maybe(row["data"]),
                }
            )
        return serialize_jsonl_records(records)
