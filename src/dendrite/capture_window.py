"""Hermes 증분 capture window의 private 스키마와 deterministic digest."""
from __future__ import annotations

import hashlib
import json
import re

HERMES_INCREMENTAL_CAPTURE_SCHEMA = "hermes_incremental_capture.v1"
HERMES_INCREMENTAL_CAPTURE_MODE = "rowid_range"
MAX_SKIP_ROWIDS = 20_000
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def sha256_prefixed(value: str | bytes) -> str:
    data = value if isinstance(value, bytes) else value.encode("utf-8")
    return "sha256:" + hashlib.sha256(data).hexdigest()


def selection_digest_for_keys(message_keys: list[str]) -> str:
    """선택된 logical message key 순서만으로 stable digest를 만든다."""
    digest = hashlib.sha256()
    for key in message_keys:
        digest.update(str(key).encode("utf-8"))
        digest.update(b"\n")
    return "sha256:" + digest.hexdigest()


def capture_window_version_digest(window: dict) -> str:
    """동일한 물리/논리 선택은 mtime과 무관하게 같은 digest를 갖는다."""
    core = {
        "schema_version": window["schema_version"],
        "mode": window["mode"],
        "storage_generation": window["storage_generation"],
        "rowid_start": window["rowid_start"],
        "rowid_end": window["rowid_end"],
        "skip_rowids": list(window["skip_rowids"]),
        "selection_digest": window["selection_digest"],
    }
    serialized = json.dumps(core, sort_keys=True, separators=(",", ":"))
    return sha256_prefixed(serialized)


def build_hermes_capture_window(
    *,
    storage_generation: int,
    rowid_start: int,
    rowid_end: int,
    skip_rowids: list[int],
    row_count: int,
    estimated_transcript_bytes: int,
    selection_digest: str,
) -> dict:
    return validate_hermes_capture_window(
        {
            "schema_version": HERMES_INCREMENTAL_CAPTURE_SCHEMA,
            "mode": HERMES_INCREMENTAL_CAPTURE_MODE,
            "storage_generation": storage_generation,
            "rowid_start": rowid_start,
            "rowid_end": rowid_end,
            "skip_rowids": skip_rowids,
            "row_count": row_count,
            "estimated_transcript_bytes": estimated_transcript_bytes,
            "selection_digest": selection_digest,
        }
    )


def validate_hermes_capture_window(value) -> dict:
    if not isinstance(value, dict):
        raise ValueError("capture_window must be an object")
    if value.get("schema_version") != HERMES_INCREMENTAL_CAPTURE_SCHEMA:
        raise ValueError("unsupported capture_window schema_version")
    if value.get("mode") != HERMES_INCREMENTAL_CAPTURE_MODE:
        raise ValueError("unsupported capture_window mode")
    generation = _positive_int(value.get("storage_generation"), "capture_window.storage_generation")
    start = _positive_int(value.get("rowid_start"), "capture_window.rowid_start")
    end = _positive_int(value.get("rowid_end"), "capture_window.rowid_end")
    if start > end:
        raise ValueError("capture_window rowid_start must be <= rowid_end")
    row_count = _positive_int(value.get("row_count"), "capture_window.row_count")
    estimated = value.get("estimated_transcript_bytes")
    if isinstance(estimated, bool) or not isinstance(estimated, int) or estimated < 0:
        raise ValueError("capture_window.estimated_transcript_bytes must be a non-negative integer")
    skip_rowids = value.get("skip_rowids")
    if not isinstance(skip_rowids, list) or len(skip_rowids) > MAX_SKIP_ROWIDS:
        raise ValueError("capture_window.skip_rowids must be a bounded list")
    normalized_skip: list[int] = []
    for item in skip_rowids:
        rowid = _positive_int(item, "capture_window.skip_rowids[]")
        if rowid < start or rowid > end:
            raise ValueError("capture_window skip rowid outside rowid range")
        normalized_skip.append(rowid)
    if len(set(normalized_skip)) != len(normalized_skip):
        raise ValueError("capture_window skip rowids must be unique")
    selection_digest = value.get("selection_digest")
    if not isinstance(selection_digest, str) or not _SHA256_RE.fullmatch(selection_digest):
        raise ValueError("capture_window.selection_digest must be sha256")
    return {
        "schema_version": HERMES_INCREMENTAL_CAPTURE_SCHEMA,
        "mode": HERMES_INCREMENTAL_CAPTURE_MODE,
        "storage_generation": generation,
        "rowid_start": start,
        "rowid_end": end,
        "skip_rowids": sorted(normalized_skip),
        "row_count": row_count,
        "estimated_transcript_bytes": estimated,
        "selection_digest": selection_digest,
    }


def _positive_int(value, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{field} must be a positive integer")
    return value
