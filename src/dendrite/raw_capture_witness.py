"""Bounded hash-only witness journal for raw capture attempts.

The journal is private operational evidence. It records fixed event tokens,
provider names, timestamps, and already-computed hashes only; it never records
source paths, raw session ids, bodies, credentials, or exception text.
"""
from __future__ import annotations

import fcntl
import json
import os
import re
from pathlib import Path

from .raw_capture_classification import sanitize_capture_context
from .raw_spool import safe_error_token, utc_now_iso

WITNESS_SCHEMA_VERSION_V1 = "dendrite_raw_archive_capture_witness.v1"
WITNESS_SCHEMA_VERSION_V2 = "dendrite_raw_archive_capture_witness.v2"
WITNESS_SCHEMA_VERSION = WITNESS_SCHEMA_VERSION_V2
WITNESS_SCHEMA_VERSIONS = frozenset({WITNESS_SCHEMA_VERSION_V1, WITNESS_SCHEMA_VERSION_V2})
WITNESS_FILENAME = "capture-witness.jsonl"
WITNESS_ROTATED_FILENAME = "capture-witness.jsonl.1"
WITNESS_LOCK_FILENAME = ".capture-witness.lock"
DEFAULT_WITNESS_MAX_BYTES = 1024 * 1024

CAPTURE_SPOOLED = "capture_spooled"
CAPTURE_DEDUPLICATED = "capture_deduplicated"
CAPTURE_REJECTED = "capture_rejected"
CAPTURE_SPOOL_FAILED = "capture_spool_failed"
DISPATCH_TIMEOUT = "dispatch_timeout"
DISPATCH_LAUNCH_FAILED = "dispatch_launch_failed"
DISPATCH_INPUT_INVALID = "dispatch_input_invalid"
RAW_DRAIN_TRIGGER_FAILED = "raw_drain_trigger_failed"

WITNESS_EVENTS = frozenset(
    {
        CAPTURE_SPOOLED,
        CAPTURE_DEDUPLICATED,
        CAPTURE_REJECTED,
        CAPTURE_SPOOL_FAILED,
        DISPATCH_TIMEOUT,
        DISPATCH_LAUNCH_FAILED,
        DISPATCH_INPUT_INVALID,
        RAW_DRAIN_TRIGGER_FAILED,
    }
)

_HASH64 = re.compile(r"^[0-9a-f]{64}$")


def witness_path(root: Path | str) -> Path:
    return Path(root) / WITNESS_FILENAME


def rotated_witness_path(root: Path | str) -> Path:
    return Path(root) / WITNESS_ROTATED_FILENAME


def witness_lock_path(root: Path | str) -> Path:
    return Path(root) / WITNESS_LOCK_FILENAME


def _hash_or_empty(value: object) -> str:
    text = str(value or "")
    return text if _HASH64.fullmatch(text) else ""


def build_witness_record(
    *,
    event: str,
    provider: str = "",
    error_class: str = "",
    session_id_hash: str = "",
    source_locator_hash: str = "",
    capture_context: dict | None = None,
    at: str = "",
) -> dict:
    event_token = safe_error_token(event, "witness_event_invalid")
    if event_token not in WITNESS_EVENTS:
        raise ValueError("witness_event_invalid")
    record = {
        "schema_version": WITNESS_SCHEMA_VERSION,
        "at": at or utc_now_iso(),
        "event": event_token,
    }
    provider_token = safe_error_token(provider, "")
    if provider_token:
        record["provider"] = provider_token
    if error_class:
        record["error_class"] = safe_error_token(error_class, "capture_failed")
    session_hash = _hash_or_empty(session_id_hash)
    locator_hash = _hash_or_empty(source_locator_hash)
    if session_hash:
        record["session_id_hash"] = session_hash
    if locator_hash:
        record["source_locator_hash"] = locator_hash
    if capture_context is not None:
        context = sanitize_capture_context(capture_context)
        if session_hash:
            context["session_id_hash"] = session_hash
        if locator_hash:
            context["source_locator_hash"] = locator_hash
        record.update(context)
    return record


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("witness_write_failed")
        view = view[written:]


def _prepare_private_root(root: Path) -> None:
    if root.is_symlink():
        raise ValueError("witness_root_symlink")
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(root, 0o700)


def _rotate_if_needed(path: Path, rotated: Path, incoming_bytes: int, max_bytes: int) -> None:
    try:
        size = path.stat().st_size
    except FileNotFoundError:
        return
    if size + incoming_bytes <= max_bytes:
        return
    os.replace(path, rotated)
    _fsync_dir(path.parent)


def append_capture_witness(
    root: Path | str,
    *,
    event: str,
    provider: str = "",
    error_class: str = "",
    session_id_hash: str = "",
    source_locator_hash: str = "",
    capture_context: dict | None = None,
    max_bytes: int = DEFAULT_WITNESS_MAX_BYTES,
) -> Path:
    """Append one witness record and return the active journal path.

    Rotation keeps at most one previous generation: when appending would cross
    ``max_bytes``, the active file is atomically renamed to ``*.1`` and a new
    active file is started. The worst-case on-disk footprint is therefore a
    little over 2× ``max_bytes`` (one full rotated generation plus the active
    generation and the record being appended).
    """
    if max_bytes < 4096:
        raise ValueError("witness_max_bytes_too_small")
    record = build_witness_record(
        event=event,
        provider=provider,
        error_class=error_class,
        session_id_hash=session_id_hash,
        source_locator_hash=source_locator_hash,
        capture_context=capture_context,
    )
    data = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    root_path = Path(root)
    _prepare_private_root(root_path)
    path = witness_path(root_path)
    rotated = rotated_witness_path(root_path)
    lock_path = witness_lock_path(root_path)
    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(lock_fd, 0o600)
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        try:
            _rotate_if_needed(path, rotated, len(data), int(max_bytes))
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
            try:
                os.fchmod(fd, 0o600)
                _write_all(fd, data)
                os.fsync(fd)
            finally:
                os.close(fd)
            _fsync_dir(root_path)
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
    finally:
        os.close(lock_fd)
    return path


def try_append_capture_witness(root: Path | str, **kwargs) -> bool:
    """Hook-safe witness append: observability must never block capture."""
    try:
        append_capture_witness(root, **kwargs)
    except Exception:  # noqa: BLE001 - hook-safe boundary
        return False
    return True
