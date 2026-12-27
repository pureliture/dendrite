"""Bulk migration execution."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from .capture_spool import TranscriptCaptureSpool
from .session_project_state import default_hermes_session_project_state_path
from .providers.registry import entry_for, supported_names
from .source_adapters.hermes import count_hermes_sessions, enumerate_hermes_sessions
from .source_adapters.opencode import count_opencode_sessions, enumerate_opencode_sessions
from .source_adapters.devin import count_devin_sessions, enumerate_devin_sessions
from .hermes_profiles import HermesProfileStore, discover_hermes_profile_stores, slug_hermes_profile
from .migrate_requests import (
    build_antigravity_migration_request,
    build_grok_migration_request,
    build_hermes_migration_request,
    build_migration_request,
    build_opencode_migration_request,
    build_devin_migration_request,
)
from .migrate_roots import default_source_roots
from .source_policy import validate_trusted_source_root

SESSION_GLOB = "**/*.jsonl"
SESSION_ZST_GLOB = "**/*.jsonl.zst"
SESSION_GLOBS = (SESSION_GLOB, SESSION_ZST_GLOB)
GROK_UPDATES_NAME = "updates.jsonl"
MIGRATION_PROVIDERS = tuple(supported_names())
SUPPORTED_TRANSCRIPT_PROVIDERS = frozenset(supported_names())


def _session_stem_key(path: Path) -> tuple[str, str]:
    name = path.name
    if name.endswith(".zst"):
        name = name[: -len(".zst")]
    if name.endswith(".jsonl"):
        name = name[: -len(".jsonl")]
    return (str(path.parent), name)


def enumerate_sessions(root: Path, *, pattern: str | None = None) -> list[Path]:
    """Enumerate session files under ``root``.

    Default includes codex's compressed ``*.jsonl.zst`` copies alongside
    plain ``*.jsonl``. When the same stem exists in both forms only the
    plain file is returned (one session must not be counted twice);
    a lone ``.zst`` is returned as-is. An explicit ``pattern`` narrows
    the glob to that single pattern.
    """
    root = Path(root)
    if not root.is_dir():
        return []
    patterns = (pattern,) if pattern else SESSION_GLOBS
    found: list[Path] = []
    for pat in patterns:
        found.extend(p for p in root.glob(pat) if p.is_file() and not p.is_symlink())
    by_stem: dict[tuple[str, str], Path] = {}
    for path in found:
        key = _session_stem_key(path)
        current = by_stem.get(key)
        if current is None or (current.name.endswith(".zst") and not path.name.endswith(".zst")):
            by_stem[key] = path
    return sorted(by_stem.values())


def enumerate_grok_sessions(root: Path) -> list[Path]:
    root = Path(root)
    if not root.is_dir():
        return []
    return sorted(
        path for path in root.rglob(GROK_UPDATES_NAME)
        if path.is_file() and not path.is_symlink()
    )


ANTIGRAVITY_TRANSCRIPT_NAMES = ("transcript_full.jsonl", "transcript.jsonl")


def enumerate_antigravity_sessions(root: Path) -> list[Path]:
    """Enumerate antigravity conversations under a ``brain`` root.

    A conversation is one top-level directory (the ``session_id``); it
    holds both ``transcript.jsonl`` and ``transcript_full.jsonl`` plus
    byproducts (step ``*.jsonl`` chunks, ``output.txt``, scratch files).
    Return exactly one file per conversation: ``transcript_full.jsonl``
    when present (it is the superset copy), else ``transcript.jsonl``;
    within a name the shallowest path wins. Byproducts never count, so
    the same conversation can never be spooled twice.
    """
    root = Path(root)
    if not root.is_dir():
        return []
    priority = {name: rank for rank, name in enumerate(ANTIGRAVITY_TRANSCRIPT_NAMES)}
    best: dict[str, tuple[tuple[int, int, str], Path]] = {}
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames[:] = sorted(
            name for name in dirnames if not (Path(dirpath) / name).is_symlink()
        )
        for name in filenames:
            if name not in priority:
                continue
            path = Path(dirpath) / name
            if path.is_symlink() or not path.is_file():
                continue
            rel_parts = path.relative_to(root).parts
            conversation = rel_parts[0] if len(rel_parts) > 1 else ""
            rank = (priority[name], len(rel_parts), str(path))
            current = best.get(conversation)
            if current is None or rank < current[0]:
                best[conversation] = (rank, path)
    return sorted(path for _rank, path in best.values())


@dataclass
class MigrationReport:
    dry_run: bool = False
    spooled: int = 0
    errors: int = 0
    by_provider: dict = field(default_factory=dict)
    error_classes: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {
            "schema_version": "dendrite_transcript_migrate_result.v1",
            "status": "ok",
            "dry_run": self.dry_run,
            "spooled": self.spooled,
            "errors": self.errors,
            "by_provider": self.by_provider,
            "error_classes": self.error_classes,
        }

    def record_error_class(self, exc: Exception) -> None:
        name = exc.__class__.__name__
        self.error_classes[name] = self.error_classes.get(name, 0) + 1


def migrate(
    *,
    spool_root: str | Path,
    roots: dict[str, Path] | None = None,
    project: str = "",
    providers: list[str] | None = None,
    hermes_profiles: list[str] | None = None,
    limit: int | None = None,
    dry_run: bool = False,
) -> dict:
    roots = roots if roots is not None else default_source_roots()
    providers = providers or list(MIGRATION_PROVIDERS)
    spool = None if dry_run else TranscriptCaptureSpool(spool_root)
    report = MigrationReport(dry_run=dry_run)

    # Dispatch keyed by the registry's migrate_kind (S3-02), not by
    # provider name: a new provider only needs a registry entry whose
    # migrate_kind already has a handler here.
    handlers = {
        "hermes": lambda p: _migrate_hermes(
            roots.get(p),
            spool,
            project=project,
            profiles=hermes_profiles,
            limit=limit,
            dry_run=dry_run,
            report=report,
            session_project_state_path=default_hermes_session_project_state_path(spool_root),
        ),
        "grok": lambda p: _migrate_grok(roots.get(p), spool, project=project, limit=limit, dry_run=dry_run, report=report),
        "antigravity": lambda p: _migrate_antigravity(roots.get(p), spool, project=project, limit=limit, dry_run=dry_run, report=report),
        "opencode": lambda p: _migrate_opencode(roots.get(p), spool, project=project, limit=limit, dry_run=dry_run, report=report),
        "devin": lambda p: _migrate_devin(roots.get(p), spool, project=project, limit=limit, dry_run=dry_run, report=report),
        "jsonl": lambda p: _migrate_jsonl(p, roots.get(p), spool, project=project, limit=limit, dry_run=dry_run, report=report),
    }

    for provider in providers:
        if provider not in MIGRATION_PROVIDERS:
            report.by_provider[provider] = {"status": "unsupported_provider", "found": 0, "spooled": 0, "errors": 0}
            continue
        summary = handlers[entry_for(provider).migrate_kind](provider)
        report.by_provider[provider] = summary
        report.spooled += summary["spooled"]
        report.errors += summary["errors"]

    return report.as_dict()


def _migrate_jsonl(provider: str, root: Path | None, spool: TranscriptCaptureSpool | None, *, project: str, limit: int | None, dry_run: bool, report: MigrationReport) -> dict:
    if not root or not Path(root).is_dir():
        return {"status": "root_unavailable", "root": str(root or ""), "found": 0, "spooled": 0, "errors": 0}
    files = _limit_items(enumerate_sessions(Path(root)), limit)
    spooled = errors = 0
    for path in files:
        try:
            request = build_migration_request(provider, path, project=project)
            if not dry_run:
                spool.enqueue(request)
            spooled += 1
        except Exception as exc:  # noqa: BLE001
            errors += 1
            report.record_error_class(exc)
    return {"status": "ok", "root": str(root), "found": len(files), "spooled": spooled, "errors": errors}


def _migrate_grok(root: Path | None, spool: TranscriptCaptureSpool | None, *, project: str, limit: int | None, dry_run: bool, report: MigrationReport) -> dict:
    if not root or not Path(root).is_dir():
        return {"status": "root_unavailable", "found": 0, "spooled": 0, "errors": 0}
    files = _limit_items(enumerate_grok_sessions(Path(root)), limit)
    spooled = errors = 0
    for path in files:
        try:
            request = build_grok_migration_request(path, project=project)
            if not dry_run:
                spool.enqueue(request)
            spooled += 1
        except Exception as exc:  # noqa: BLE001
            errors += 1
            report.record_error_class(exc)
    return {"status": "ok", "found": len(files), "spooled": spooled, "errors": errors}


def _migrate_antigravity(root: Path | None, spool: TranscriptCaptureSpool | None, *, project: str, limit: int | None, dry_run: bool, report: MigrationReport) -> dict:
    if not root or not Path(root).is_dir():
        return {"status": "root_unavailable", "found": 0, "spooled": 0, "errors": 0}
    root = Path(root)
    files = _limit_items(enumerate_antigravity_sessions(root), limit)
    spooled = errors = 0
    for path in files:
        try:
            rel_parts = path.relative_to(root).parts
            session_id = rel_parts[0] if len(rel_parts) > 1 else root.name
            request = build_antigravity_migration_request(path, session_id, project=project)
            if not dry_run:
                spool.enqueue(request)
            spooled += 1
        except Exception as exc:  # noqa: BLE001
            errors += 1
            report.record_error_class(exc)
    return {"status": "ok", "found": len(files), "spooled": spooled, "errors": errors}


def _migrate_opencode(root: Path | None, spool: TranscriptCaptureSpool | None, *, project: str, limit: int | None, dry_run: bool, report: MigrationReport) -> dict:
    db_path = _resolve_opencode_store(root)
    if db_path is None:
        return {"status": "root_unavailable", "found": 0, "spooled": 0, "errors": 0}
    if not dry_run and limit is None:
        found = count_opencode_sessions(db_path)
        return {"status": "bounded_limit_required", "found": found, "spooled": 0, "errors": 0}
    sessions = enumerate_opencode_sessions(db_path, limit=limit)
    spooled = errors = 0
    for session_id in sessions:
        try:
            request = build_opencode_migration_request(db_path, session_id, project=project)
            if not dry_run:
                spool.enqueue(request)
            spooled += 1
        except Exception as exc:  # noqa: BLE001
            errors += 1
            report.record_error_class(exc)
    return {"status": "ok", "found": len(sessions), "spooled": spooled, "errors": errors}


def _migrate_devin(root: Path | None, spool: TranscriptCaptureSpool | None, *, project: str, limit: int | None, dry_run: bool, report: MigrationReport) -> dict:
    db_path = _resolve_devin_store(root)
    if db_path is None and root is None:
        # Roots dicts built without a devin entry keep the pre-existing
        # trusted-locator behaviour; an explicit-but-unresolvable root
        # fails closed instead of silently falling back to another store.
        from .providers.locators import resolve_devin_session_locator

        try:
            locator = resolve_devin_session_locator()
        except ValueError:
            locator = ""
        db_path = Path(locator) if locator else None
    if db_path is None:
        return {"status": "root_unavailable", "found": 0, "spooled": 0, "errors": 0}
    if not dry_run and limit is None:
        found = count_devin_sessions(db_path)
        return {"status": "bounded_limit_required", "found": found, "spooled": 0, "errors": 0}
    sessions = enumerate_devin_sessions(db_path, limit=limit)
    spooled = errors = 0
    for session_id, main_chain_id in sessions:
        try:
            request = build_devin_migration_request(session_id, main_chain_id, project=project)
            if not dry_run:
                spool.enqueue(request)
            spooled += 1
        except Exception as exc:  # noqa: BLE001
            errors += 1
            report.record_error_class(exc)
    return {"status": "ok", "found": len(sessions), "spooled": spooled, "errors": errors}


def _resolve_opencode_store(root: Path | None) -> Path | None:
    if root is None:
        return None
    candidate = Path(root)
    if candidate.is_file() and not candidate.is_symlink():
        return candidate
    if candidate.is_dir() and not candidate.is_symlink():
        db_path = candidate / "opencode.db"
        if db_path.is_file() and not db_path.is_symlink():
            return db_path
    return None

def _resolve_devin_store(root: Path | None) -> Path | None:
    if root is None:
        return None
    candidate = Path(root)
    if candidate.is_file() and not candidate.is_symlink():
        return candidate
    if candidate.is_dir() and not candidate.is_symlink():
        for db_path in (candidate / "sessions.db", candidate / "cli" / "sessions.db"):
            if db_path.is_file() and not db_path.is_symlink():
                return db_path
    return None


def _migrate_hermes(root: Path | None, spool: TranscriptCaptureSpool | None, *, project: str, profiles: list[str] | None, limit: int | None, dry_run: bool, report: MigrationReport, session_project_state_path: str | Path | None = None) -> dict:
    if not root:
        return {"status": "root_unavailable", "found": 0, "spooled": 0, "errors": 0}
    stores = discover_hermes_profile_stores(root)
    if profiles:
        requested = {slug_hermes_profile(profile) for profile in profiles}
        stores = [store for store in stores if store.profile in requested]
    if not stores:
        return {"status": "root_unavailable", "found": 0, "spooled": 0, "errors": 0}
    if not dry_run and limit is None:
        return _blocked_unbounded_hermes_summary(stores)
    total_found = total_spooled = total_errors = 0
    profile_summaries: dict[str, dict] = {}
    for store in stores:
        summary = _migrate_hermes_store(
            store,
            spool,
            project=project,
            limit=limit,
            dry_run=dry_run,
            report=report,
            session_project_state_path=session_project_state_path,
        )
        profile_summaries[store.profile] = summary
        total_found += summary["found"]
        total_spooled += summary["spooled"]
        total_errors += summary["errors"]
    return {"status": "ok", "found": total_found, "spooled": total_spooled, "errors": total_errors, "profiles": profile_summaries}


def _blocked_unbounded_hermes_summary(stores: list[HermesProfileStore]) -> dict:
    profile_summaries = {}
    total_found = 0
    for store in stores:
        found = count_hermes_sessions(store.path)
        total_found += found
        profile_summaries[store.profile] = {"status": "bounded_limit_required", "found": found, "spooled": 0, "errors": 0}
    return {"status": "bounded_limit_required", "found": total_found, "spooled": 0, "errors": 0, "profiles": profile_summaries}


def _migrate_hermes_store(store: HermesProfileStore, spool: TranscriptCaptureSpool | None, *, project: str, limit: int | None, dry_run: bool, report: MigrationReport, session_project_state_path: str | Path | None = None) -> dict:
    sessions = enumerate_hermes_sessions(store.path, limit=limit)
    spooled = errors = 0
    for session_id in sessions:
        try:
            request = build_hermes_migration_request(
                store.path,
                session_id,
                project=project,
                profile=store.profile,
                session_project_state_path=session_project_state_path,
                record_session_project=not dry_run,
            )
            if not dry_run:
                spool.enqueue(request)
            spooled += 1
        except Exception as exc:  # noqa: BLE001
            errors += 1
            report.record_error_class(exc)
    return {"status": "ok", "found": len(sessions), "spooled": spooled, "errors": errors}


def _limit_items(items: list, limit: int | None) -> list:
    if limit is None:
        return items
    return items[: max(limit, 0)]


def parse_source_root_overrides(values: list[str] | None) -> dict[str, Path]:
    roots = default_source_roots()
    for raw in values or []:
        if "=" not in raw:
            raise ValueError(f"--source-root must be provider=path, got: {raw}")
        provider, _, path = raw.partition("=")
        provider = provider.strip()
        if provider not in MIGRATION_PROVIDERS:
            raise ValueError(f"unknown provider in --source-root: {provider}")
        source_root = Path(path.strip()).expanduser()
        validate_trusted_source_root(provider, source_root)
        roots[provider] = source_root
    return roots
