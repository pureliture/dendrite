"""Detached one-shot transcript drain trigger.

Builds the ``transcript-drain --once`` argv and spawns it as a detached
subprocess. This module is independent of other dendrite modules.
"""

from __future__ import annotations

import subprocess
import sys
import urllib.parse
from collections.abc import Sequence
from pathlib import Path

DEFAULT_TARGET_PROFILE = "index-transcript-memory"
DEFAULT_DRAIN_MAX_ITEMS = 20
DEFAULT_DRAIN_TIMEOUT_SECONDS = 10.0
DEFAULT_LOCK_TTL_SECONDS = 600.0
DEFAULT_STALE_WARNING_SECONDS = 86400.0


def validate_ingress_url(ingress_url: str) -> str:
    cleaned = str(ingress_url or "").strip()
    if not cleaned:
        raise ValueError("ingress_url is required")
    parsed = urllib.parse.urlparse(cleaned)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("ingress_url must use http or https")
    if not parsed.netloc or not parsed.hostname:
        raise ValueError("ingress_url must include host")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("ingress_url must not contain credentials")
    return cleaned.rstrip("/")


def build_drain_once_argv(
    *,
    capture_spool: Path | str,
    ingress_url: str,
    extra_spool_dirs: Sequence[Path | str] = (),
    target_profile: str = DEFAULT_TARGET_PROFILE,
    max_items: int = DEFAULT_DRAIN_MAX_ITEMS,
    timeout_seconds: float = DEFAULT_DRAIN_TIMEOUT_SECONDS,
    lock_ttl_seconds: float = DEFAULT_LOCK_TTL_SECONDS,
    stale_warning_seconds: float = DEFAULT_STALE_WARNING_SECONDS,
    max_transcript_bytes: int | None = None,
) -> list[str]:
    validated_url = validate_ingress_url(ingress_url)
    spool_str = str(capture_spool or "").strip()
    if not spool_str:
        raise ValueError("capture_spool is required")
    profile_str = str(target_profile or "").strip()
    if not profile_str:
        raise ValueError("target_profile is required")
    if isinstance(max_items, bool) or int(max_items) <= 0:
        raise ValueError("max_items must be positive")
    if isinstance(timeout_seconds, bool) or float(timeout_seconds) <= 0:
        raise ValueError("timeout_seconds must be positive")
    if isinstance(lock_ttl_seconds, bool) or float(lock_ttl_seconds) <= 0:
        raise ValueError("lock_ttl_seconds must be positive")
    if isinstance(stale_warning_seconds, bool) or float(stale_warning_seconds) < 0:
        raise ValueError("stale_warning_seconds must be non-negative")

    argv = [
        sys.executable,
        "-m",
        "dendrite",
        "transcript-drain",
        "--once",
        "--capture-spool",
        spool_str,
    ]

    seen: set[str] = {spool_str}
    for entry in extra_spool_dirs or ():
        entry_str = str(entry or "").strip()
        if not entry_str or entry_str in seen:
            continue
        seen.add(entry_str)
        argv.extend(["--extra-spool-dir", entry_str])

    argv.extend(
        [
            "--ingress-url",
            validated_url,
            "--target-profile",
            profile_str,
            "--max-items",
            str(int(max_items)),
            "--timeout-seconds",
            str(float(timeout_seconds)),
            "--lock-ttl-seconds",
            str(float(lock_ttl_seconds)),
            "--stale-warning-seconds",
            str(float(stale_warning_seconds)),
        ]
    )
    if max_transcript_bytes is not None:
        if isinstance(max_transcript_bytes, bool) or int(max_transcript_bytes) <= 0:
            raise ValueError("max_transcript_bytes must be positive")
        argv.extend(["--max-transcript-bytes", str(int(max_transcript_bytes))])
    return argv


def spawn_detached_drain(
    *,
    capture_spool: Path | str,
    ingress_url: str,
    extra_spool_dirs: Sequence[Path | str] = (),
    target_profile: str = DEFAULT_TARGET_PROFILE,
    max_items: int = DEFAULT_DRAIN_MAX_ITEMS,
    timeout_seconds: float = DEFAULT_DRAIN_TIMEOUT_SECONDS,
    lock_ttl_seconds: float = DEFAULT_LOCK_TTL_SECONDS,
    stale_warning_seconds: float = DEFAULT_STALE_WARNING_SECONDS,
    max_transcript_bytes: int | None = None,
) -> bool:
    try:
        argv = build_drain_once_argv(
            capture_spool=capture_spool,
            ingress_url=ingress_url,
            extra_spool_dirs=extra_spool_dirs,
            target_profile=target_profile,
            max_items=max_items,
            timeout_seconds=timeout_seconds,
            lock_ttl_seconds=lock_ttl_seconds,
            stale_warning_seconds=stale_warning_seconds,
            max_transcript_bytes=max_transcript_bytes,
        )
        subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
        )
        return True
    except (OSError, ValueError):
        return False
