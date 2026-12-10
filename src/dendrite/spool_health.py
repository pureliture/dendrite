"""Stale spool detection for the dendrite thin client.

Scans pending/processing ended JSON entries and records an aggregate,
locator-free warning file when entries exceed the staleness threshold.
No raw paths, handles, session/request ids, transcript bodies, URLs, or
tokens are ever written to the warning file.
"""
from __future__ import annotations

import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .providers.registry import supported_names

STALE_WARNING_FILENAME = ".stale-spool-warning.json"
STALE_WARNING_SCHEMA_VERSION = "dendrite_stale_spool_warning.v1"
DEFAULT_STALE_WARNING_SECONDS = 86400.0
MAX_SCAN = 20000

_SAFE_KEY_RE = re.compile(r"^[A-Za-z0-9_]{1,64}$")


def _parse_observed_epoch(value: object) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _iso_utc(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()


def _provider_bucket(data: object, supported: frozenset[str]) -> str:
    if not isinstance(data, dict):
        return "unknown"
    provider = data.get("provider")
    if not isinstance(provider, str) or not provider.strip():
        return "unknown"
    if provider in supported:
        return provider
    return "unsupported"


def evaluate_stale_spool_warning(
    spool_root: Path | str,
    *,
    threshold_seconds: float = DEFAULT_STALE_WARNING_SECONDS,
    now_epoch: float | None = None,
) -> dict:
    root = Path(spool_root)
    if root.is_symlink():
        raise ValueError("spool root must not be a symlink")
    if threshold_seconds < 0:
        raise ValueError("threshold_seconds must be non-negative")

    warning_path = root / STALE_WARNING_FILENAME
    if warning_path.is_symlink():
        raise ValueError("stale warning file must not be a symlink")

    if not root.is_dir():
        return {
            "stale_spool_warning": False,
            "stale_spool_count": 0,
            "oldest_age_seconds": 0,
        }

    now = time.time() if now_epoch is None else float(now_epoch)
    supported = frozenset(supported_names())

    pending_stale_count = 0
    processing_stale_count = 0
    by_provider: dict[str, int] = {}
    last_error_classes: dict[str, int] = {}
    oldest_age = 0.0
    oldest_epoch: float | None = None
    scanned = 0

    for state in ("pending", "processing"):
        state_dir = root / state
        if state_dir.is_symlink():
            raise ValueError(f"spool subdirectory must not be a symlink: {state}")
        if not state_dir.is_dir():
            continue
        for path in sorted(state_dir.glob("*.json")):
            if scanned >= MAX_SCAN:
                break
            scanned += 1
            if path.is_symlink() or not path.is_file():
                continue

            data: object = None
            parsed_ok = False
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                parsed_ok = True
            except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
                data = None

            epoch: float | None = None
            if parsed_ok and isinstance(data, dict):
                epoch = _parse_observed_epoch(data.get("observed_at"))
            if epoch is None:
                try:
                    epoch = path.stat().st_mtime
                except OSError:
                    continue

            age = max(0.0, now - epoch)
            if age < threshold_seconds:
                continue

            if state == "pending":
                pending_stale_count += 1
            else:
                processing_stale_count += 1

            if age > oldest_age or oldest_epoch is None:
                oldest_age = age
                oldest_epoch = epoch

            bucket = _provider_bucket(data if parsed_ok else None, supported)
            by_provider[bucket] = by_provider.get(bucket, 0) + 1

            if parsed_ok and isinstance(data, dict):
                last_failure = data.get("last_failure")
                if isinstance(last_failure, dict):
                    error_class = last_failure.get("error_class")
                    if isinstance(error_class, str) and error_class:
                        key = error_class if _SAFE_KEY_RE.match(error_class) else "invalid"
                        last_error_classes[key] = last_error_classes.get(key, 0) + 1
        if scanned >= MAX_SCAN:
            break

    stale_count = pending_stale_count + processing_stale_count
    oldest_age_seconds = int(oldest_age) if stale_count > 0 else 0

    if stale_count == 0:
        warning_path.unlink(missing_ok=True)
        return {
            "stale_spool_warning": False,
            "stale_spool_count": 0,
            "oldest_age_seconds": 0,
        }

    oldest_observed_at_iso = _iso_utc(oldest_epoch) if oldest_epoch is not None else _iso_utc(now)
    payload = {
        "schema_version": STALE_WARNING_SCHEMA_VERSION,
        "status": "stale_pending_detected",
        "checked_at": _iso_utc(now),
        "threshold_seconds": int(threshold_seconds),
        "stale_count": stale_count,
        "pending_stale_count": pending_stale_count,
        "processing_stale_count": processing_stale_count,
        "oldest_age_seconds": oldest_age_seconds,
        "oldest_observed_at": oldest_observed_at_iso,
        "by_provider": dict(sorted(by_provider.items())),
        "last_error_classes": dict(sorted(last_error_classes.items())),
    }

    temp_path = warning_path.with_name(
        f".{STALE_WARNING_FILENAME}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    )
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(temp_path, flags, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, warning_path)
        os.chmod(warning_path, 0o600)
    except Exception:
        try:
            temp_path.unlink(missing_ok=True)
        finally:
            raise

    return {
        "stale_spool_warning": True,
        "stale_spool_count": stale_count,
        "oldest_age_seconds": oldest_age_seconds,
    }


def read_stale_spool_warning_summary(spool_root: Path | str) -> dict:
    root = Path(spool_root)
    warning_path = root / STALE_WARNING_FILENAME
    if root.is_symlink() or warning_path.is_symlink() or not warning_path.is_file():
        return {"stale_warning_present": False, "stale_count": 0}
    try:
        data = json.loads(warning_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return {"stale_warning_present": False, "stale_count": 0}
    if not isinstance(data, dict) or data.get("status") != "stale_pending_detected":
        return {"stale_warning_present": False, "stale_count": 0}
    stale_count = data.get("stale_count")
    if isinstance(stale_count, bool) or not isinstance(stale_count, int) or stale_count <= 0:
        return {"stale_warning_present": False, "stale_count": 0}
    return {"stale_warning_present": True, "stale_count": int(stale_count)}
