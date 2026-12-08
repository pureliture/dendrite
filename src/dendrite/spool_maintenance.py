"""Read-only spool diagnostics and bounded spool maintenance operations."""
from __future__ import annotations

import fcntl
import json
import os
import plistlib
import re
import uuid
from datetime import datetime
from collections import Counter
from pathlib import Path
from typing import Iterable

from .drain_builder import adapter_for
from .drain_utils import classify_error as _classify_error, parse_failure_reason as _extract_parse_failure_reason
from .providers.locators import validate_trusted_devin_store_path
from .providers.normalize import (
    PROJECT_PROVENANCE_DERIVED_WORKTREE,
    PROJECT_PROVENANCE_PAYLOAD_CWD,
    PROJECT_PROVENANCE_PAYLOAD_WORKSPACE,
    PROJECT_PROVENANCE_PROVIDER_METADATA,
    PROJECT_PROVENANCE_SESSION_STICKY,
    project_provenance_for_path,
    validate_capture_request,
)
from .providers.registry import supported_names
from .source_adapters.devin import read_devin_session_working_directory

COALESCE_SCHEMA_VERSION = "dendrite_spool_coalesce.v1"
HOOK_DOCTOR_SCHEMA_VERSION = "dendrite_hook_doctor.v1"
REQUEUE_SCHEMA_VERSION = "dendrite_quarantine_requeue.v1"
MAX_DOCTOR_FILES = 20000
_SPOOL_STATES = ("pending", "processing", "quarantine", "acked")
_STRONG_PROJECT_PROVENANCE = frozenset({
    PROJECT_PROVENANCE_PAYLOAD_WORKSPACE,
    PROJECT_PROVENANCE_PAYLOAD_CWD,
    PROJECT_PROVENANCE_PROVIDER_METADATA,
    PROJECT_PROVENANCE_DERIVED_WORKTREE,
    PROJECT_PROVENANCE_SESSION_STICKY,
})
_REQUEUE_PUBLIC_ERROR_CLASSES = frozenset({
    "source_parse_failed",
    "source_unproven",
    "source_unreadable",
    "source_policy_blocked",
    "ingress_rejected",
    "ingress_unreachable",
    "ingress_invalid_json",
    "delivery_snapshot_missing",
    "delivery_snapshot_invalid",
    "delivery_progress_invalid",
    "delivery_target_mismatch",
    "delivery_state_unavailable",
    "delivery_part_budget_exhausted",
    "retry_exhausted",
    "missing_terminal_assistant",
    "missing_user_context",
    "compacted_chain_without_turns",
    "parse_failed",
    "missing",
    "invalid",
})
_PROVIDER_HOOK_FILES = {
    "claude": ((".claude", "settings.json"), (".claude", "settings.local.json")),
    "omp": ((".omp", "agent", "extensions", "dendrite-capture.ts"),),
    "opencode": ((".config", "opencode", "plugins", "dendrite-capture.ts"), (".config", "opencode", "opencode.json")),
    "devin": ((".devin", "hooks.v1.json"),),
    "codex": ((".codex", "config.toml"),),
    "gemini": ((".gemini", "settings.json"),),
    "grok": ((".grok", "hooks"),),
    "antigravity": ((".gemini", "config", "hooks.json"),),
    "hermes": ((".hermes", "config.yaml"),),
}
_LEGACY_MARKERS = ("session-compactor", "rag-ingress", "workspace-advisor")
_SECRETISH_MARKERS = ("BACKEND_" + "API_KEY", "PRIVATE KEY-----", "xoxb-", "ghp_")
_SUPPORTED_PROVIDERS = frozenset(supported_names())
_SAFE_COUNTER_KEY_RE = re.compile(r"^[A-Za-z0-9_]{1,64}$")
_SPOOL_OPTION_VALUE_RE = re.compile(r"(--(?:capture-spool|spool-dir|extra-spool-dir)(?:\s+|=))(?:'[^']*'|\"[^\"]*\"|\S+)")


def coalesce_spool_duplicates(root: Path | str, *, apply: bool = False) -> dict:
    """Move older duplicate pending captures into rollback-preserving ``coalesced/``.

    Identity is intentionally limited to ``(provider, session_id)``. The newest
    pending file by observed_at/mtime remains live; malformed files are never touched.
    """

    root = Path(root)
    if root.is_symlink():
        raise ValueError("spool root must not be a symlink")
    pending = root / "pending"
    if pending.is_symlink():
        raise ValueError("spool pending directory must not be a symlink")
    files = sorted(pending.glob("*.json")) if pending.is_dir() else []
    groups: dict[tuple[str, str], list[tuple[Path, str]]] = {}
    invalid = 0
    provider_counts: Counter[str] = Counter()
    for path in files:
        if path.is_symlink() or not path.is_file():
            invalid += 1
            continue
        try:
            request = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, TypeError, ValueError):
            invalid += 1
            continue
        provider = request.get("provider")
        session_id = request.get("session_id")
        if not isinstance(provider, str) or not provider or not isinstance(session_id, str) or not session_id:
            invalid += 1
            continue
        provider_counts[_public_provider(provider)] += 1
        groups.setdefault((provider, session_id), []).append((path, str(request.get("observed_at") or "")))

    duplicate_groups = 0
    duplicate_provider_counts: Counter[str] = Counter()
    candidates: list[Path] = []
    for (provider, _session_id), group in groups.items():
        if len(group) < 2:
            continue
        duplicate_groups += 1
        ordered = sorted(group, key=_capture_recency_key, reverse=True)
        duplicates = [path for path, _observed_at in ordered[1:]]
        duplicate_provider_counts[_public_provider(provider)] += len(duplicates)
        candidates.extend(duplicates)

    moved = 0
    failures = 0
    if apply and candidates:
        target_dir = root / "coalesced"
        if target_dir.is_symlink():
            raise ValueError("spool coalesced directory must not be a symlink")
        target_dir.mkdir(mode=0o700, exist_ok=True)
        os.chmod(target_dir, 0o700)
        for source in candidates:
            if not source.exists():
                continue
            target = _unused_target(target_dir, source.name)
            try:
                os.rename(source, target)
                os.chmod(target, 0o600)
                moved += 1
            except OSError:
                failures += 1

    return {
        "schema_version": COALESCE_SCHEMA_VERSION,
        "status": "applied" if apply else "dry_run",
        "mode": "apply" if apply else "dry_run",
        "mutation_performed": bool(apply and moved),
        "pending_file_count": len(files),
        "valid_capture_file_count": sum(provider_counts.values()),
        "invalid_file_count": invalid,
        "unique_session_count": len(groups),
        "duplicate_group_count": duplicate_groups,
        "coalesce_candidate_count": len(candidates),
        "moved_count": moved,
        "move_failed_count": failures,
        "preserved_in_place_count": len(candidates) - moved if apply else len(candidates),
        "provider_counts": dict(sorted(duplicate_provider_counts.items())),
        "provider_file_counts": dict(sorted(provider_counts.items())),
        "rollback_available": True,
        "delete_performed": False,
        "raw_paths_printed": False,
        "raw_identifiers_printed": False,
        "raw_transcript_printed": False,
    }


def _capture_recency_key(item: tuple[Path, str]) -> tuple[float, float, str]:
    path, observed_at = item
    try:
        mtime = path.stat().st_mtime
    except OSError:
        mtime = 0.0
    observed_timestamp = mtime
    try:
        observed_timestamp = datetime.fromisoformat(observed_at.replace("Z", "+00:00")).timestamp()
    except (AttributeError, TypeError, ValueError):
        pass
    return (observed_timestamp, mtime, path.name)


def _unused_target(target_dir: Path, filename: str) -> Path:
    base = target_dir / filename
    if not base.exists():
        return base
    stem = base.stem
    for index in range(1, 1000):
        candidate = target_dir / f"{stem}.coalesced-{index}.json"
        if not candidate.exists():
            return candidate
    raise ValueError("coalesced target namespace exhausted")


def requeue_quarantine(
    root: Path | str,
    *,
    apply: bool = False,
    providers: Iterable[str] = (),
    error_classes: Iterable[str] = (),
    max_items: int = 100,
    require_parse_ok: bool = True,
    require_project_evidence: bool = True,
) -> dict:
    """Select bounded recoverable quarantine entries and optionally move them to pending.

    The newest quarantine entry for each ``(provider, session_id)`` is the only
    requeue candidate. Older duplicates are never moved or edited by this tool.
    Failure and recovery counters are reset for the fresh attempt, while any
    delivery checkpoint is preserved so partial multipart delivery is not duplicated.
    """

    root = Path(root)
    if root.is_symlink():
        raise ValueError("spool root must not be a symlink")
    if max_items <= 0:
        raise ValueError("max_items must be positive")
    quarantine = root / "quarantine"
    pending = root / "pending"
    processing = root / "processing"
    for directory, label in ((quarantine, "quarantine"), (pending, "pending"), (processing, "processing")):
        if directory.is_symlink():
            raise ValueError(f"spool {label} directory must not be a symlink")

    provider_filter = {str(provider) for provider in providers if str(provider)}
    error_filter = {str(error_class) for error_class in error_classes if str(error_class)}
    active = _active_capture_identities(root)
    entries = []
    scanned = 0
    invalid_file_count = 0
    provider_filtered_count = 0
    error_filtered_count = 0
    matched_error_counts: Counter[str] = Counter()
    if quarantine.is_dir():
        for path in sorted(quarantine.glob("*.json")):
            scanned += 1
            if path.is_symlink() or not path.is_file():
                invalid_file_count += 1
                continue
            try:
                request = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, TypeError, ValueError):
                invalid_file_count += 1
                continue
            provider = request.get("provider")
            session_id = request.get("session_id")
            if not isinstance(provider, str) or not provider or not isinstance(session_id, str) or not session_id:
                invalid_file_count += 1
                continue
            failure = request.get("last_failure") if isinstance(request.get("last_failure"), dict) else {}
            error_class = str(failure.get("error_class") or "")
            if provider_filter and provider not in provider_filter:
                provider_filtered_count += 1
                continue
            if error_filter and error_class not in error_filter:
                error_filtered_count += 1
                continue
            try:
                validate_capture_request(request)
            except (TypeError, ValueError, KeyError):
                invalid_file_count += 1
                continue
            matched_error_counts[_requeue_public_error_key(error_class)] += 1
            entries.append({
                "path": path,
                "request": request,
                "provider": provider,
                "session_id": session_id,
                "error_class": error_class,
                "recency": _capture_recency_key((path, str(request.get("observed_at") or ""))),
            })

    groups: dict[tuple[str, str], list[dict]] = {}
    for entry in entries:
        groups.setdefault((entry["provider"], entry["session_id"]), []).append(entry)

    duplicate_group_count = sum(1 for group in groups.values() if len(group) > 1)
    duplicate_skipped_count = sum(len(group) - 1 for group in groups.values())
    latest_entries = []
    for group in groups.values():
        ordered = sorted(group, key=lambda entry: entry["recency"], reverse=True)
        latest_entries.append(ordered[0])
    latest_entries.sort(key=lambda entry: entry["recency"])

    skipped_reason_counts: Counter[str] = Counter()
    if duplicate_skipped_count:
        skipped_reason_counts["superseded_quarantine_duplicate"] = duplicate_skipped_count
    parse_failure_reason_counts: Counter[str] = Counter()
    fallback_provenance_counts: Counter[str] = Counter()
    eligible_provenance_counts: Counter[str] = Counter()
    evidence_basis_counts: Counter[str] = Counter()
    eligible_provider_counts: Counter[str] = Counter()
    eligible = []

    for entry in latest_entries:
        identity = (entry["provider"], entry["session_id"])
        if identity in active["pending"]:
            skipped_reason_counts["already_pending"] += 1
            continue
        if identity in active["processing"]:
            skipped_reason_counts["already_processing"] += 1
            continue
        if require_parse_ok:
            parse_ok, parse_reason = _simulate_capture_parse(entry["request"])
            if not parse_ok:
                skipped_reason_counts["parse_failed"] += 1
                parse_failure_reason_counts[_requeue_public_error_key(parse_reason, default="parse_failed")] += 1
                continue
        has_evidence, provenance, evidence_basis = _capture_project_evidence(entry["request"])
        provenance_key = _safe_counter_key(provenance, default="missing")
        if require_project_evidence and not has_evidence:
            skipped_reason_counts["project_evidence_missing"] += 1
            fallback_provenance_counts[provenance_key] += 1
            continue
        eligible_provenance_counts[provenance_key] += 1
        evidence_basis_counts[_safe_counter_key(evidence_basis, default="unknown")] += 1
        eligible_provider_counts[_public_provider(entry["provider"])] += 1
        eligible.append(entry)

    selected = eligible[:max_items]
    deferred_by_cap_count = max(len(eligible) - len(selected), 0)
    moved_count = 0
    move_failed_count = 0
    lock_unavailable = False

    if apply and selected:
        lock_fd = _try_acquire_drain_lock(root)
        if lock_fd is None:
            lock_unavailable = True
        else:
            try:
                active_at_apply = _active_capture_identities(root)
                for entry in selected:
                    identity = (entry["provider"], entry["session_id"])
                    if identity in active_at_apply["pending"]:
                        skipped_reason_counts["already_pending"] += 1
                        continue
                    if identity in active_at_apply["processing"]:
                        skipped_reason_counts["already_processing"] += 1
                        continue
                    source = entry["path"]
                    target = pending / source.name
                    if target.exists() or target.is_symlink():
                        skipped_reason_counts["move_target_exists"] += 1
                        continue
                    if source.is_symlink() or not source.exists():
                        skipped_reason_counts["source_changed"] += 1
                        continue
                    original = entry["request"]
                    reset = dict(original)
                    reset.pop("last_failure", None)
                    reset.pop("recovery", None)
                    try:
                        _replace_json_atomic(source, reset)
                        try:
                            os.rename(source, target)
                        except OSError:
                            if source.exists() and not source.is_symlink():
                                try:
                                    _replace_json_atomic(source, original)
                                except OSError:
                                    pass
                            raise
                        moved_count += 1
                    except (OSError, TypeError, ValueError):
                        move_failed_count += 1
            finally:
                os.close(lock_fd)

    status = "dry_run"
    if apply:
        status = "locked" if lock_unavailable else "applied"
    return {
        "schema_version": REQUEUE_SCHEMA_VERSION,
        "status": status,
        "mode": "apply" if apply else "dry_run",
        "mutation_performed": bool(apply and moved_count),
        "scanned_quarantine_file_count": scanned,
        "invalid_file_count": invalid_file_count,
        "provider_filtered_file_count": provider_filtered_count,
        "error_class_filtered_file_count": error_filtered_count,
        "matched_file_count": len(entries),
        "unique_session_count": len(groups),
        "duplicate_group_count": duplicate_group_count,
        "duplicate_skipped_count": duplicate_skipped_count,
        "eligible_count": len(eligible),
        "selected_count": len(selected),
        "requeued_count": moved_count,
        "move_failed_count": move_failed_count,
        "deferred_by_cap_count": deferred_by_cap_count,
        "failure_metadata_reset_count": moved_count,
        "lock_unavailable": lock_unavailable,
        "skipped_reason_counts": dict(sorted(skipped_reason_counts.items())),
        "parse_failure_reason_counts": dict(sorted(parse_failure_reason_counts.items())),
        "project_provenance_counts": dict(sorted(eligible_provenance_counts.items())),
        "fallback_project_provenance_counts": dict(sorted(fallback_provenance_counts.items())),
        "project_evidence_basis_counts": dict(sorted(evidence_basis_counts.items())),
        "provider_counts": dict(sorted(eligible_provider_counts.items())),
        "error_class_counts": dict(sorted(matched_error_counts.items())),
        "max_items": max_items,
        "require_parse_ok": require_parse_ok,
        "require_project_evidence": require_project_evidence,
        "delete_performed": False,
        "copy_performed": False,
        "dual_write_performed": False,
        "network_used": False,
        "raw_paths_printed": False,
        "raw_identifiers_printed": False,
        "raw_transcript_printed": False,
    }


def _requeue_public_error_key(value, *, default: str = "missing") -> str:
    text = str(value or "")
    if not text:
        return default
    return text if text in _REQUEUE_PUBLIC_ERROR_CLASSES else "invalid"


def _active_capture_identities(root: Path) -> dict[str, set[tuple[str, str]]]:
    active = {"pending": set(), "processing": set()}
    for state in ("pending", "processing"):
        directory = root / state
        if not directory.is_dir():
            continue
        for path in sorted(directory.glob("*.json")):
            if path.is_symlink() or not path.is_file():
                continue
            try:
                request = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, TypeError, ValueError):
                continue
            provider = request.get("provider")
            session_id = request.get("session_id")
            if isinstance(provider, str) and provider and isinstance(session_id, str) and session_id:
                active[state].add((provider, session_id))
    return active


def _simulate_capture_parse(request: dict) -> tuple[bool, str]:
    try:
        adapter_for(str(request.get("provider") or "")).read_redacted_transcript(request)
    except Exception as exc:
        reason = _extract_parse_failure_reason(str(exc))
        if reason:
            return False, reason
        return False, _safe_counter_key(_classify_error(exc), default="parse_failed")
    return True, ""


def _capture_project_evidence(request: dict) -> tuple[bool, str, str]:
    provenance = str(request.get("project_provenance") or "")
    if provenance in _STRONG_PROJECT_PROVENANCE:
        return True, provenance, "capture_request_provenance"
    if str(request.get("provider") or "") == "devin":
        working_directory = _devin_source_working_directory(request)
        if working_directory:
            return (
                True,
                project_provenance_for_path(working_directory, PROJECT_PROVENANCE_PROVIDER_METADATA),
                "devin_sessions_working_directory",
            )
    return False, provenance or "missing", "fallback_or_missing"


def _devin_source_working_directory(request: dict) -> str:
    locator = request.get("source_locator") or {}
    raw_handle = locator.get("runtime_handle")
    session_id = str(request.get("session_id") or "")
    if not isinstance(raw_handle, str) or not raw_handle or not session_id:
        return ""
    try:
        trusted = validate_trusted_devin_store_path(Path(raw_handle))
    except ValueError:
        return ""
    if not trusted.is_file() or trusted.is_symlink():
        return ""
    working_directory = read_devin_session_working_directory(trusted, session_id)
    return working_directory if working_directory.startswith("/") else ""


def _try_acquire_drain_lock(root: Path) -> int | None:
    try:
        fd = os.open(root / ".transcript-drain.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    except OSError:
        return None
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return fd


def _replace_json_atomic(path: Path, payload: dict) -> None:
    temp_path = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temp_path, 0o600)
        os.replace(temp_path, path)
        os.chmod(path, 0o600)
    except Exception:
        try:
            temp_path.unlink(missing_ok=True)
        finally:
            raise


def build_hook_doctor_report(
    spool_roots: Iterable[Path | str], *, home: Path | None = None, project_roots: Iterable[Path | str] = ()
) -> dict:
    """Build aggregate-only, read-only spool and local hook diagnostics."""

    home = home or Path.home()
    spool_reports = []
    findings: list[dict] = []
    degraded = False
    for index, root_value in enumerate(spool_roots, start=1):
        report = _spool_report(Path(root_value), label=f"spool_{index}")
        spool_reports.append(report)
        if report["missing"]:
            findings.append({"scope": report["label"], "code": "spool_missing", "severity": "degraded"})
            degraded = True
        if report["scan_truncated"]:
            findings.append({"scope": report["label"], "code": "scan_truncated", "severity": "degraded"})
            degraded = True

    hooks = _hook_reports(home, project_roots=project_roots)
    launchagent = _launchagent_report(home)
    for provider, item in hooks.items():
        if item["status"] == "degraded":
            degraded = True
            findings.append({"scope": "provider_hook", "provider": provider, "code": item["finding"], "severity": "degraded"})
    if launchagent["status"] == "degraded":
        degraded = True
        findings.append({"scope": "launchagent", "code": launchagent["finding"], "severity": "degraded"})

    return {
        "schema_version": HOOK_DOCTOR_SCHEMA_VERSION,
        "status": "degraded" if degraded else "ok",
        "mutation_performed": False,
        "hook_mutation_performed": False,
        "live_mutation_allowed": False,
        "network_used": False,
        "spools": spool_reports,
        "provider_hooks": hooks,
        "launchagent": launchagent,
        "findings": findings,
        "raw_paths_printed": False,
        "raw_identifiers_printed": False,
        "raw_transcript_printed": False,
    }


def _spool_report(root: Path, *, label: str) -> dict:
    counts = {name: 0 for name in [*_SPOOL_STATES, "coalesced"]}
    provider_counts: Counter[str] = Counter()
    error_classes: Counter[str] = Counter()
    parse_reasons: Counter[str] = Counter()
    provenance_present = 0
    provenance_missing = 0
    scanned = 0
    truncated = False
    for state in _SPOOL_STATES:
        directory = root / state
        if not directory.is_dir():
            continue
        for path in sorted(directory.glob("*.json")):
            if scanned >= MAX_DOCTOR_FILES:
                truncated = True
                break
            counts[state] += 1
            scanned += 1
            if path.is_symlink() or not path.is_file():
                if state == "quarantine":
                    error_classes["invalid_file"] += 1
                provenance_missing += 1
                continue
            try:
                request = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, TypeError, ValueError):
                if state == "quarantine":
                    error_classes["invalid_json"] += 1
                provenance_missing += 1
                continue
            provider = str(request.get("provider") or "missing")
            provider_counts[_public_provider(provider)] += 1
            if isinstance(request.get("project_provenance"), str) and request.get("project_provenance"):
                provenance_present += 1
            else:
                provenance_missing += 1
            if state == "quarantine":
                raw_failure = request.get("last_failure")
                failure = raw_failure if isinstance(raw_failure, dict) else {}
                error_classes[_safe_counter_key(failure.get("error_class"), default="missing")] += 1
                reason = _safe_counter_key(failure.get("parse_failure_reason"), default="")
                if reason:
                    parse_reasons[reason] += 1
        if truncated:
            break
    coalesced = root / "coalesced"
    if coalesced.is_dir():
        counts["coalesced"] = len(list(coalesced.glob("*.json")))
    total_provenance = provenance_present + provenance_missing
    return {
        "label": label,
        "missing": not root.is_dir(),
        "depth_counts": counts,
        "scanned_file_count": scanned,
        "scan_truncated": truncated,
        "provider_counts": dict(sorted(provider_counts.items())),
        "project_provenance": {
            "present_count": provenance_present,
            "missing_count": provenance_missing,
            "present_ratio": (provenance_present / total_provenance) if total_provenance else 0.0,
        },
        "quarantine": {
            "error_class_counts": dict(sorted(error_classes.items())),
            "parse_failure_reason_counts": dict(sorted(parse_reasons.items())),
        },
    }


def _hook_reports(home: Path, *, project_roots: Iterable[Path | str] = ()) -> dict:
    reports = {}
    project_candidates = _project_hook_candidates(project_roots)
    for provider, relatives in sorted(_PROVIDER_HOOK_FILES.items()):
        existing = []
        for relative in relatives:
            candidate = home.joinpath(*relative)
            if provider == "grok" and candidate.is_dir():
                existing.extend(path for path in sorted(candidate.glob("*.json")) if path.is_file() and not path.is_symlink())
                continue
            if candidate.is_file() and not candidate.is_symlink():
                existing.append(candidate)
        existing.extend(project_candidates.get(provider, []))
        if not existing:
            reports[provider] = {"status": "not_configured", "finding": "not_configured"}
            continue
        status = "degraded"
        finding = "managed_capture_entry_missing"
        capture_entry_seen = False
        for path in existing:
            try:
                text = path.read_text(encoding="utf-8", errors="replace")
            except OSError:
                finding = "config_unreadable"
                continue
            evaluations = _managed_capture_evaluations(text, provider)
            if any(evaluation != "not_present" for evaluation in evaluations):
                capture_entry_seen = True
            if "current" in evaluations:
                status = "ok"
                finding = "managed_capture_entry_present"
                break
            if "legacy" in evaluations:
                finding = "legacy_or_unmanaged_capture_entry"
        if not capture_entry_seen and finding == "managed_capture_entry_missing":
            status = "not_configured"
            finding = "not_configured"
        reports[provider] = {"status": status, "finding": finding}
    return reports


def _project_hook_candidates(project_roots: Iterable[Path | str]) -> dict[str, list[Path]]:
    candidates: dict[str, list[Path]] = {provider: [] for provider in _PROVIDER_HOOK_FILES}
    for root_value in list(project_roots)[:50]:
        root = Path(root_value)
        if root.is_symlink() or not root.is_dir():
            continue
        fixed = {
            "devin": root / ".devin" / "hooks.v1.json",
            "claude": root / ".claude" / "settings.json",
            "antigravity": root / ".agents" / "hooks.json",
        }
        for provider, path in fixed.items():
            if path.is_file() and not path.is_symlink():
                candidates[provider].append(path)
        grok_hooks = root / ".grok" / "hooks"
        if grok_hooks.is_dir() and not grok_hooks.is_symlink():
            candidates["grok"].extend(
                path for path in sorted(grok_hooks.glob("*.json")) if path.is_file() and not path.is_symlink()
            )
    return candidates


def _managed_capture_evaluations(text: str, provider: str) -> list[str]:
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        return [_managed_capture_evaluation(text, provider)]
    commands = [value for key, value in _walk_json_strings(parsed) if key == "command"]
    if not commands:
        return ["not_present"]
    return [_managed_capture_evaluation(command, provider) for command in commands]


def _walk_json_strings(value, key: str = ""):
    if isinstance(value, dict):
        for child_key, child_value in value.items():
            yield from _walk_json_strings(child_value, str(child_key))
    elif isinstance(value, list):
        for child in value:
            yield from _walk_json_strings(child, key)
    elif isinstance(value, str):
        yield key, value


def _managed_capture_evaluation(text: str, provider: str) -> str:
    normalized = " ".join(text.replace("\\-", "-").split()).lower()
    provider_flag = re.search(rf"--provider(?:\s+|=)['\"]?{re.escape(provider)}['\"]?(?=\s|$)", normalized)
    if not provider_flag or "transcript-capture" not in normalized:
        return "not_present"
    if any(marker.lower() in normalized for marker in _SECRETISH_MARKERS):
        return "legacy"
    managed_shape = all(token in normalized for token in ("dendrite", "--spool", "--stdin-json", "--non-fatal"))
    if managed_shape and not any(marker in normalized for marker in _LEGACY_MARKERS):
        return "current"
    return "legacy"


def _launchagent_report(home: Path) -> dict:
    directory = home / "Library" / "LaunchAgents"
    candidates = sorted(directory.glob("*.plist")) if directory.is_dir() else []
    saw_drain = False
    saw_current = False
    saw_legacy = False
    for path in candidates[:200]:
        try:
            raw = path.read_bytes()
        except OSError:
            saw_legacy = True
            continue
        if b"transcript-drain" not in raw.lower():
            continue
        saw_drain = True
        try:
            parsed = plistlib.loads(raw)
            normalized = " ".join(" ".join(value for _key, value in _walk_json_strings(parsed)).split()).lower()
        except Exception:
            normalized = " ".join(raw.decode("utf-8", errors="replace").split()).lower()
        legacy_spool = str(home / "Library" / "Application Support" / "session-compactor" / "spool").lower()
        marker_text = normalized.replace(legacy_spool, "<legacy-spool>")
        marker_text = _SPOOL_OPTION_VALUE_RE.sub(r"\1<spool>", marker_text)
        if any(marker in marker_text for marker in _LEGACY_MARKERS) or any(
            marker.lower() in marker_text for marker in _SECRETISH_MARKERS
        ):
            saw_legacy = True
        elif "dendrite" in normalized and "--capture-spool" in normalized:
            saw_current = True
        else:
            saw_legacy = True
    if not saw_drain:
        return {"status": "not_configured", "finding": "not_configured", "candidate_count": len(candidates)}
    if saw_legacy:
        return {"status": "degraded", "finding": "legacy_or_unmanaged_drain_entry", "candidate_count": len(candidates)}
    if saw_current:
        return {"status": "ok", "finding": "managed_drain_entry_present", "candidate_count": len(candidates)}
    return {"status": "degraded", "finding": "managed_drain_entry_missing", "candidate_count": len(candidates)}


def _public_provider(provider: str) -> str:
    return provider if provider in _SUPPORTED_PROVIDERS else "unsupported"


def _safe_counter_key(value, *, default: str) -> str:
    text = str(value or "")
    if not text:
        return default
    return text if _SAFE_COUNTER_KEY_RE.fullmatch(text) else "invalid"
