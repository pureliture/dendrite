"""Deterministic JSONL serialization for raw session rows.

Schema (both SQLite raw adapters): UTF-8 JSONL, one record per line,
keys sorted, compact separators, trailing newline per record. Line 1
is a header record ``{"schema", "provider", "session_id"}``; each
following line is one source row in source order. BLOB values that are
not valid UTF-8 JSON are carried losslessly as
``{"__bytes_b64__": <base64>}``.
"""
from __future__ import annotations

import base64
import json


def normalize_value(value):
    if isinstance(value, (bytes, bytearray)):
        return {"__bytes_b64__": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, dict):
        return {str(key): normalize_value(val) for key, val in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize_value(item) for item in value]
    return value


def normalize_json_maybe(value):
    """Embed parseable JSON values structurally; keep other values raw."""
    if isinstance(value, (bytes, bytearray)):
        try:
            value = bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return normalize_value(value)
    if isinstance(value, str):
        try:
            return normalize_value(json.loads(value))
        except ValueError:
            return value
    return normalize_value(value)


def serialize_jsonl_records(records: list[dict]) -> bytes:
    lines = [
        json.dumps(
            normalize_value(record),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        for record in records
    ]
    return "".join(f"{line}\n" for line in lines).encode("utf-8")
