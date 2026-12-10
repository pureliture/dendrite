"""Hermes SQLite raw adapter: one session's rows as deterministic JSONL."""
from __future__ import annotations

from ..source_adapters.hermes import read_hermes_session_rows
from .base import RawSourceAdapter, locator_path, locator_session_id
from .common import serialize_jsonl_records

RAW_HERMES_SCHEMA = "dendrite_raw_hermes_session.v1"


class HermesSqliteRawSourceAdapter(RawSourceAdapter):
    """hermes: messages rows for one session; profile-local read-only store.

    Bytes schema (JSONL, see raw_source_adapters.common): line 1 is
    ``{"schema": RAW_HERMES_SCHEMA, "provider": "hermes",
    "session_id": <id>}``; each following line is every column of one
    messages row (including ``rowid``) in timestamp/rowid order.
    No redaction is applied.
    """

    def read_raw_bytes(self, locator: dict) -> bytes:
        path = locator_path(locator)
        session_id = locator_session_id(locator)
        rows = read_hermes_session_rows(path, session_id)
        records: list[dict] = [
            {"schema": RAW_HERMES_SCHEMA, "provider": "hermes", "session_id": session_id}
        ]
        records.extend(rows)
        return serialize_jsonl_records(records)
