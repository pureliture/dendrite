"""Raw source adapter port (mirror of source_adapters.base).

A locator is a dict with ``source_path`` (file or SQLite store path),
``session_id``, and ``provider``. Adapters extract the raw bytes for
one session and never redact: the raw lane ships source bytes to the
raw-archive ingress, unlike the redacted transcript lane.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

from ..source_adapters.common import source_path


class RawSourceAdapter(ABC):
    @abstractmethod
    def read_raw_bytes(self, locator: dict) -> bytes:
        ...


def locator_path(locator: dict) -> Path:
    value = locator.get("source_path") if isinstance(locator, dict) else None
    if isinstance(value, Path):
        value = str(value)
    return source_path(value)


def locator_session_id(locator: dict) -> str:
    if not isinstance(locator, dict):
        return ""
    return str(
        locator.get("session_id") or locator.get("sessionId") or locator.get("sessionID") or ""
    )
