"""Single source of truth for provider metadata (S3-02).

Every provider-related decision that used to be scattered across
``raw_spool`` (path policy), ``migrate_roots`` (source roots),
``drain_builder`` / ``raw_source_adapters`` (adapter selection) and
``migrate_runner`` (migrate dispatch) is now carried by one
:class:`ProviderEntry` per provider:

- ``name`` / ``adapter_kind`` -- identity and redacted-lane adapter kind
- ``transcript_adapter_factory`` / ``raw_adapter_factory`` -- lazy
  factories (imported on call, so this module stays import-light and
  cycle-free) for the redacted drain and the raw lane
- ``source_root`` -- zero-arg callable returning the default migrate
  source root (env overrides preserved verbatim from the old
  ``migrate_roots`` table)
- ``allowed_roots`` -- zero-arg callable returning the raw-lane
  allowed roots (old ``raw_spool.default_allowed_roots`` policy)
- ``migrate_kind`` -- dispatch key for ``migrate_runner``
- ``raw_store_kind`` -- how the raw lane resolves a default SQLite
  store: ``"direct_file"`` (the root *is* the store file) or
  ``"hermes_profile_db"`` (profile ``state.db`` under the root)

Adding a provider is a one-entry change here plus its adapter class.
Existing public API (``supported_names``, ``adapter_kind_for``,
``is_known_provider``, ``get_registry``, ``PROVIDER_NAMES``) is kept
byte-compatible, including registry order.

Boundary: provider hook -> locator-only spool/outbox -> thin shipper ->
POST 18080. This registry carries no backend/GC/session-memory logic.
"""
from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Literal

AdapterKind = Literal["jsonl", "hermes-sqlite", "opencode-sqlite", "omp-jsonl", "devin-sqlite"]

# Adapters the registry knows how to instantiate. Unknown kinds are
# rejected at import time by _build_registry below.
ADAPTER_KINDS: frozenset[str] = frozenset(
    {"jsonl", "hermes-sqlite", "opencode-sqlite", "omp-jsonl", "devin-sqlite"}
)

MIGRATE_KINDS: frozenset[str] = frozenset({"jsonl", "grok", "antigravity", "hermes", "opencode", "devin"})

RAW_STORE_KINDS: frozenset[str] = frozenset({"direct_file", "hermes_profile_db"})


# ---------------------------------------------------------------------------
# Lazy adapter factories (no adapter imports at registry import time)
# ---------------------------------------------------------------------------

def _make_transcript_adapter(kind: str):
    if kind == "hermes-sqlite":
        from ..source_adapters.hermes import HermesSqliteSourceAdapter

        return HermesSqliteSourceAdapter()
    if kind == "opencode-sqlite":
        from ..source_adapters.opencode import OpenCodeSqliteSourceAdapter

        return OpenCodeSqliteSourceAdapter()
    if kind == "omp-jsonl":
        from ..source_adapters.jsonl_adapter import OmpJsonlSourceAdapter

        return OmpJsonlSourceAdapter()
    if kind == "devin-sqlite":
        from ..source_adapters.devin import DevinSqliteSourceAdapter

        return DevinSqliteSourceAdapter()
    from ..source_adapters.jsonl_adapter import JsonlSourceAdapter

    return JsonlSourceAdapter()


def _make_raw_adapter(kind: str):
    if kind == "hermes-sqlite":
        from ..raw_source_adapters.hermes import HermesSqliteRawSourceAdapter

        return HermesSqliteRawSourceAdapter()
    if kind == "opencode-sqlite":
        from ..raw_source_adapters.opencode import OpenCodeSqliteRawSourceAdapter

        return OpenCodeSqliteRawSourceAdapter()
    if kind == "devin-sqlite":
        from ..raw_source_adapters.devin import DevinSqliteRawSourceAdapter

        return DevinSqliteRawSourceAdapter()
    from ..raw_source_adapters.file import FileRawSourceAdapter

    return FileRawSourceAdapter()


# ---------------------------------------------------------------------------
# Default source roots (moved verbatim from migrate_roots) and raw-lane
# allowed roots (moved verbatim from raw_spool). Pure path construction:
# nothing here reads, stats, or creates the provider store.
# ---------------------------------------------------------------------------

def _codex_root() -> Path:
    return Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex")) / "sessions"


def _claude_root() -> Path:
    config_dir = os.environ.get("CLAUDE_CONFIG_DIR")
    base = Path(config_dir).expanduser() if config_dir else Path.home() / ".claude"
    return base / "projects"


def _gemini_root() -> Path:
    return Path(os.environ.get("GEMINI_HOME") or Path.home() / ".gemini").expanduser()


def _antigravity_root() -> Path:
    brain = os.environ.get("ANTIGRAVITY_BRAIN_ROOT")
    return Path(brain).expanduser() if brain else Path.home() / ".gemini" / "antigravity" / "brain"


def _hermes_root() -> Path:
    hermes_home = os.environ.get("HERMES_HOME")
    return Path(hermes_home) if hermes_home else (Path.home() / ".hermes")


def _grok_root() -> Path:
    return Path(os.environ.get("GROK_HOME") or (Path.home() / ".grok")) / "sessions"


def _opencode_root() -> Path:
    explicit = os.environ.get("OPENCODE_DB_PATH")
    if explicit:
        return Path(explicit)
    opencode_home = os.environ.get("OPENCODE_HOME")
    if opencode_home:
        return Path(opencode_home).expanduser() / "opencode.db"
    return Path.home() / ".local" / "share" / "opencode" / "opencode.db"


def _omp_root() -> Path:
    return Path(os.environ.get("PI_CODING_AGENT_DIR") or (Path.home() / ".omp" / "agent")) / "sessions"


def _devin_root() -> Path:
    home = Path.home()
    devin_sessions_dir = os.environ.get("DEVIN_SESSIONS_DIR") or ""
    if devin_sessions_dir and Path(devin_sessions_dir).is_absolute():
        return Path(devin_sessions_dir) / "cli" / "sessions.db"
    xdg_data_home = os.environ.get("XDG_DATA_HOME") or ""
    devin_home = (
        Path(xdg_data_home)
        if xdg_data_home and Path(xdg_data_home).is_absolute()
        else home / ".local" / "share"
    )
    return devin_home / "devin" / "cli" / "sessions.db"


def _claude_allowed_roots() -> list[Path]:
    explicit = os.environ.get("CLAUDE_CONFIG_DIR")
    base = Path(explicit).expanduser() if explicit else Path.home() / ".claude"
    return [base / "projects", base]


def _gemini_allowed_roots() -> list[Path]:
    return [Path(os.environ.get("GEMINI_HOME") or Path.home() / ".gemini").expanduser()]


def _omp_allowed_roots() -> list[Path]:
    from .locators import default_omp_sessions_dir

    return [default_omp_sessions_dir()]


def _hermes_allowed_roots() -> list[Path]:
    return [Path(os.environ.get("HERMES_HOME") or Path.home() / ".hermes").expanduser()]


def _codex_allowed_roots() -> list[Path]:
    return [Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex").expanduser() / "sessions"]


def _grok_allowed_roots() -> list[Path]:
    return [Path(os.environ.get("GROK_HOME") or Path.home() / ".grok").expanduser() / "sessions"]


def _opencode_allowed_roots() -> list[Path]:
    explicit_db = os.environ.get("OPENCODE_DB_PATH")
    if explicit_db:
        return [Path(explicit_db).expanduser().parent]
    root = os.environ.get("OPENCODE_HOME") or Path.home() / ".local/share/opencode"
    return [Path(root).expanduser()]


def _devin_allowed_roots() -> list[Path]:
    from .locators import _devin_sessions_dir_and_anchor

    sessions_dir, _anchor = _devin_sessions_dir_and_anchor()
    return [sessions_dir]


def _antigravity_allowed_roots() -> list[Path]:
    roots = [
        Path.home() / ".gemini" / "antigravity",
        Path.home() / ".gemini" / "antigravity-cli" / "brain",
    ]
    configured_roots = [_antigravity_root()]
    ak_brain = os.environ.get("AK_BRAIN")
    if ak_brain:
        configured_roots.append(Path(ak_brain).expanduser())
    for configured in configured_roots:
        if configured not in roots:
            roots.append(configured)
    return roots


@dataclass(frozen=True)
class ProviderEntry:
    """One provider's identity and lane metadata.

    All callables are lazy path/factory hints only; constructing an
    entry never touches the filesystem or a provider store.
    """

    name: str
    adapter_kind: AdapterKind = "jsonl"
    migrate_kind: str = "jsonl"
    raw_store_kind: str | None = None
    source_root: Callable[[], Path] | None = None
    allowed_roots: Callable[[], list[Path]] | None = None
    transcript_adapter_factory: Callable[[], object] | None = None
    raw_adapter_factory: Callable[[], object] | None = None

    @property
    def is_sqlite(self) -> bool:
        return self.adapter_kind.endswith("-sqlite")


def _entry(
    name: str,
    adapter_kind: AdapterKind = "jsonl",
    *,
    migrate_kind: str = "jsonl",
    raw_store_kind: str | None = None,
    source_root: Callable[[], Path] | None = None,
    allowed_roots: Callable[[], list[Path]] | None = None,
) -> ProviderEntry:
    return ProviderEntry(
        name=name,
        adapter_kind=adapter_kind,
        migrate_kind=migrate_kind,
        raw_store_kind=raw_store_kind,
        source_root=source_root,
        allowed_roots=allowed_roots,
        transcript_adapter_factory=partial(_make_transcript_adapter, adapter_kind),
        raw_adapter_factory=partial(_make_raw_adapter, adapter_kind),
    )


# Registry order is the historic supported_names() order; keep it stable.
_ENTRIES: tuple[ProviderEntry, ...] = (
    _entry("claude", source_root=_claude_root, allowed_roots=_claude_allowed_roots),
    _entry("codex", source_root=_codex_root, allowed_roots=_codex_allowed_roots),
    _entry("gemini", source_root=_gemini_root, allowed_roots=_gemini_allowed_roots),
    _entry(
        "antigravity",
        migrate_kind="antigravity",
        source_root=_antigravity_root,
        allowed_roots=_antigravity_allowed_roots,
    ),
    _entry("grok", migrate_kind="grok", source_root=_grok_root, allowed_roots=_grok_allowed_roots),
    _entry(
        "hermes",
        "hermes-sqlite",
        migrate_kind="hermes",
        raw_store_kind="hermes_profile_db",
        source_root=_hermes_root,
        allowed_roots=_hermes_allowed_roots,
    ),
    _entry(
        "opencode",
        "opencode-sqlite",
        migrate_kind="opencode",
        raw_store_kind="direct_file",
        source_root=_opencode_root,
        allowed_roots=_opencode_allowed_roots,
    ),
    _entry("omp", "omp-jsonl", source_root=_omp_root, allowed_roots=_omp_allowed_roots),
    _entry(
        "devin",
        "devin-sqlite",
        migrate_kind="devin",
        raw_store_kind="direct_file",
        source_root=_devin_root,
        allowed_roots=_devin_allowed_roots,
    ),
)

# Compat: the plain-jsonl names the old table was built from.
PROVIDER_NAMES: tuple[str, ...] = tuple(e.name for e in _ENTRIES if e.adapter_kind == "jsonl")


def _build_registry(entries: tuple[ProviderEntry, ...]) -> dict[str, ProviderEntry]:
    """Build the registry, rejecting unknown kinds/duplicates at import time."""
    registry: dict[str, ProviderEntry] = {}
    for entry in entries:
        if entry.name in registry:
            raise ValueError(f"duplicate provider {entry.name!r}")
        if entry.adapter_kind not in ADAPTER_KINDS:
            raise ValueError(f"unknown adapter kind {entry.adapter_kind!r} for provider {entry.name!r}")
        if entry.migrate_kind not in MIGRATE_KINDS:
            raise ValueError(f"unknown migrate kind {entry.migrate_kind!r} for provider {entry.name!r}")
        if entry.raw_store_kind is not None and entry.raw_store_kind not in RAW_STORE_KINDS:
            raise ValueError(f"unknown raw store kind {entry.raw_store_kind!r} for provider {entry.name!r}")
        registry[entry.name] = entry
    return registry


_PROVIDERS: dict[str, ProviderEntry] = _build_registry(_ENTRIES)


def get_registry() -> dict[str, ProviderEntry]:
    """Return the provider registry (name -> entry)."""
    return _PROVIDERS


def entry_for(provider: str) -> ProviderEntry:
    """Return the registry entry for ``provider``.

    Unknown providers raise ``ValueError("source_unproven")`` (same as
    :func:`adapter_kind_for`) so callers fail closed.
    """
    try:
        return _PROVIDERS[provider]
    except KeyError:
        raise ValueError("source_unproven") from None


def adapter_kind_for(provider: str) -> AdapterKind:
    """Return the adapter kind registered for ``provider``.

    Unknown providers raise :class:`ValueError` so the drain can
    classify the request as ``source_unproven`` and quarantine it
    instead of silently falling back to the jsonl adapter.
    """
    return entry_for(provider).adapter_kind


def is_known_provider(provider: str) -> bool:
    return provider in _PROVIDERS


def supported_names() -> tuple[str, ...]:
    """Provider names in registry order."""
    return tuple(_PROVIDERS.keys())
