"""Raw source adapter registry (mirrors drain_builder.adapter_for).

SQLite-backed providers extract one session's rows; every other known
provider keeps the whole-file behaviour via FileRawSourceAdapter.
Unknown providers fail closed with ``source_unproven`` through
``adapter_kind_for``, exactly like the redacted lane.
"""
from __future__ import annotations

from pathlib import Path

from ..providers.registry import adapter_kind_for, supported_names
from .base import RawSourceAdapter
from .file import FileRawSourceAdapter
from .devin import DevinSqliteRawSourceAdapter
from .hermes import HermesSqliteRawSourceAdapter
from .opencode import OpenCodeSqliteRawSourceAdapter

__all__ = [
    "DevinSqliteRawSourceAdapter",
    "FileRawSourceAdapter",
    "HermesSqliteRawSourceAdapter",
    "OpenCodeSqliteRawSourceAdapter",
    "RawSourceAdapter",
    "raw_adapter_for",
    "raw_supported_names",
    "resolve_default_raw_source_path",
]

_SQLITE_KINDS = frozenset({"hermes-sqlite", "opencode-sqlite", "devin-sqlite"})


def raw_adapter_for(provider: str) -> RawSourceAdapter:
    kind = adapter_kind_for(provider)
    if kind == "hermes-sqlite":
        return HermesSqliteRawSourceAdapter()
    if kind == "opencode-sqlite":
        return OpenCodeSqliteRawSourceAdapter()
    if kind == "devin-sqlite":
        return DevinSqliteRawSourceAdapter()
    return FileRawSourceAdapter()


def raw_supported_names() -> tuple[str, ...]:
    """Provider names in registry order (same source as the redacted lane)."""
    return supported_names()


def is_sqlite_raw_provider(provider: str) -> bool:
    try:
        return adapter_kind_for(provider) in _SQLITE_KINDS
    except ValueError:
        return False


def resolve_default_raw_source_path(provider: str, payload: dict | None = None) -> str:
    """Default SQLite store path for a session-only live payload.

    Reuses the migrate_roots defaults: opencode's and devin's root
    entries are their ``opencode.db``/``sessions.db`` files themselves;
    hermes's root entry is the hermes home, under which the requested
    profile's ``state.db`` lives.
    Returns "" unless the resolved store is an existing non-symlink
    file -- never fabricates a path.
    """
    if not is_sqlite_raw_provider(provider):
        return ""
    from ..hermes_profiles import hermes_profile_from_payload, state_db_for_profile
    from ..migrate_roots import default_source_roots

    roots = default_source_roots()
    candidate: Path | None
    if provider == "opencode":
        candidate = roots.get("opencode")
    elif provider == "devin":
        candidate = roots.get("devin")
    elif provider == "hermes":
        root = roots.get("hermes")
        if root is None:
            return ""
        candidate = state_db_for_profile(root, hermes_profile_from_payload(payload or {}))
    else:  # pragma: no cover - guarded by is_sqlite_raw_provider
        return ""
    if candidate is None or not candidate.is_file() or candidate.is_symlink():
        return ""
    return str(candidate)
