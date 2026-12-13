"""Raw source adapters, selected via the provider registry (S3-02).

SQLite-backed providers extract one session's rows; every other known
provider keeps the whole-file behaviour via FileRawSourceAdapter.
Unknown providers fail closed with ``source_unproven`` through
``entry_for``, exactly like the redacted lane. The per-provider
factory / sqlite / store-kind metadata lives in
:mod:`dendrite.providers.registry`; this module only re-exports the
concrete classes for compatibility.
"""
from __future__ import annotations

from pathlib import Path

from ..providers.registry import entry_for, supported_names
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

def raw_adapter_for(provider: str) -> RawSourceAdapter:
    factory = entry_for(provider).raw_adapter_factory
    if factory is None:  # pragma: no cover - every registry entry sets one
        raise ValueError("source_unproven")
    return factory()  # type: ignore[return-value]


def raw_supported_names() -> tuple[str, ...]:
    """Provider names in registry order (same source as the redacted lane)."""
    return supported_names()


def is_sqlite_raw_provider(provider: str) -> bool:
    try:
        return entry_for(provider).is_sqlite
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
    entry = entry_for(provider) if is_sqlite_raw_provider(provider) else None
    if entry is None:
        return ""
    from ..hermes_profiles import hermes_profile_from_payload, state_db_for_profile
    from ..migrate_roots import default_source_roots

    roots = default_source_roots()
    candidate: Path | None
    if entry.raw_store_kind == "direct_file":
        candidate = roots.get(provider)
    elif entry.raw_store_kind == "hermes_profile_db":
        root = roots.get(provider)
        if root is None:
            return ""
        candidate = state_db_for_profile(root, hermes_profile_from_payload(payload or {}))
    else:  # pragma: no cover - guarded by is_sqlite_raw_provider
        return ""
    if candidate is None or not candidate.is_file() or candidate.is_symlink():
        return ""
    return str(candidate)
