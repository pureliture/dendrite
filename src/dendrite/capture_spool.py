"""Durable locator-only capture spool."""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from time import time

from .spool import JsonFileSpool
from .providers.normalize import validate_capture_request

MAX_QUARANTINE_RETRY_ATTEMPTS = 3
NON_RECOVERABLE_FAILURE_CLASSES = {
    "source_parse_failed",
    "source_policy_blocked",
    "source_unproven",
    "source_unreadable",
}


class TranscriptCaptureSpool:
    SUBDIRS = ("pending", "processing", "acked", "quarantine")

    def __init__(self, root: Path | str):
        self._spool = JsonFileSpool(root, subdirs=self.SUBDIRS, root_label="capture spool")
        self.root = self._spool.root

    def enqueue(self, request: dict) -> Path:
        validate_capture_request(request)
        name = f"{request['request_id']}.json"
        return self._spool.write_json_once(name, request)

    def claim_next(self) -> Path:
        return self._spool.claim_next(empty_message="no pending transcript capture requests")

    def pending_files(self) -> list[Path]:
        return self._spool.files("pending")

    def claim(self, pending_path: Path | str) -> Path:
        source = Path(pending_path)
        if source.parent != self.root / "pending":
            raise ValueError("capture claim path must be inside pending")
        return self._spool.move_to(source, "processing")

    def ack(self, processing_path: Path | str) -> Path:
        return self._spool.ack(processing_path)

    def ack_pending_with_fields(self, pending_path: Path | str, fields: dict) -> Path:
        source = Path(pending_path)
        if source.parent != self.root / "pending":
            raise ValueError("capture ack path must be inside pending")
        request = json.loads(source.read_text(encoding="utf-8"))
        if not isinstance(request, dict):
            raise ValueError("capture request must be a JSON object")
        request.update(dict(fields))
        self._spool.replace_json(source, request)
        return self._spool.move_to(source, "acked")

    def checkpoint_delivery(self, processing_path: Path | str, *, snapshot_hash: str, next_part: int) -> None:
        source = Path(processing_path)
        request = json.loads(source.read_text(encoding="utf-8"))
        request["delivery"] = {"snapshot_hash": snapshot_hash, "next_part": next_part}
        self._spool.replace_json(source, request)

    def quarantine(self, processing_path: Path | str) -> Path:
        return self.quarantine_with_failure(processing_path)

    def quarantine_with_failure(self, processing_path: Path | str, failure: dict | None = None) -> Path:
        source = Path(processing_path)
        if failure is not None:
            try:
                request = json.loads(source.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
                request = None
            if isinstance(request, dict):
                request["last_failure"] = dict(failure)
                self._spool.replace_json(source, request)
        return self._spool.move_to(source, "quarantine")

    def requeue_with_failure(self, processing_path: Path | str, failure: dict | None = None) -> Path:
        source = Path(processing_path)
        if failure is not None:
            try:
                request = json.loads(source.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
                request = None
            if not isinstance(request, dict):
                return self._spool.move_to(source, "quarantine")
            request["last_failure"] = dict(failure)
            self._spool.replace_json(source, request)
        return self._spool.move_to(source, "pending")

    def pending_or_processing_counts(self) -> tuple[int, int]:
        return count_pending_and_processing(self.root)

    def requeue_recoverable_quarantine(
        self, *, max_items: int = 1, max_attempts: int = MAX_QUARANTINE_RETRY_ATTEMPTS
    ) -> int:
        moved = 0
        for source in sorted((self.root / "quarantine").glob("*.json")):
            if moved >= max(max_items, 0):
                break
            try:
                request = json.loads(source.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not _is_recoverable_quarantine_request(request, max_attempts=max_attempts):
                continue
            recovery = dict(request.get("recovery") or {})
            recovery["retry_attempts"] = int(recovery.get("retry_attempts") or 0) + 1
            recovery["last_requeued_at"] = datetime.now(timezone.utc).isoformat()
            request["recovery"] = recovery
            self._spool.replace_json(source, request)
            target = self.root / "pending" / source.name
            if target.exists():
                continue
            self._spool.move_to(source, "pending")
            moved += 1
        return moved

    def requeue_stale_processing(self, *, max_age_seconds: float = 30.0, max_items: int = 10) -> int:
        moved = 0
        cutoff = time() - max(max_age_seconds, 0.0)
        for source in sorted((self.root / "processing").glob("*.json")):
            if moved >= max(max_items, 0):
                break
            if source.stat().st_mtime > cutoff:
                continue
            target = self.root / "pending" / source.name
            if target.exists():
                continue
            self._spool.move_to(source, "pending")
            moved += 1
        return moved

    def depth_counts(self) -> dict[str, int]:
        return self._spool.depth_counts()


def count_pending_and_processing(root: Path | str) -> tuple[int, int]:
    """Count non-symlink *.json files in pending/ and processing/ without mutating disk."""
    root_path = Path(root)
    if root_path.is_symlink():
        raise ValueError("capture spool root must not be a symlink")
    if not root_path.is_dir():
        return (0, 0)
    counts: list[int] = []
    for subdir in ("pending", "processing"):
        dir_path = root_path / subdir
        if dir_path.is_symlink():
            raise ValueError(f"capture spool subdirectory must not be a symlink: {subdir}")
        if not dir_path.is_dir():
            counts.append(0)
            continue
        count = 0
        with os.scandir(dir_path) as entries:
            for entry in entries:
                if entry.name.endswith(".json") and not entry.is_symlink() and entry.is_file(follow_symlinks=False):
                    count += 1
        counts.append(count)
    return (counts[0], counts[1])


def _is_recoverable_quarantine_request(request: dict, *, max_attempts: int) -> bool:
    source_locator = request.get("source_locator") or {}
    runtime_handle = source_locator.get("runtime_handle")
    if not isinstance(runtime_handle, str) or not runtime_handle:
        return False
    path = Path(runtime_handle)
    if path.is_symlink() or not path.is_file():
        return False
    last_failure = request.get("last_failure") or {}
    error_class = str(last_failure.get("error_class") or "")
    if error_class in NON_RECOVERABLE_FAILURE_CLASSES:
        return False
    recovery = request.get("recovery") or {}
    try:
        retry_attempts = int(recovery.get("retry_attempts") or 0)
    except (TypeError, ValueError):
        retry_attempts = 0
    return retry_attempts < max_attempts
