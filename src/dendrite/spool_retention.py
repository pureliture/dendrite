"""Bounded local retention for terminal capture-spool residue.

The reaper only touches client-local terminal residue: files directly under
``acked/`` and immutable delivery snapshots under ``outbox/snapshots`` whose
capture request is absent from every sibling spool-state directory. It never
reads file contents and never touches ``pending/``, ``processing/``, or
``quarantine/`` payloads.
"""
from __future__ import annotations

import math
import os
import stat
import time
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from .drain_lock import DEFAULT_LOCK_TTL_SECONDS, DrainLock
from .spool import _fsync_dir

RETENTION_SCHEMA_VERSION = "dendrite_spool_retention_result.v1"
RETENTION_SUMMARY_SCHEMA_VERSION = "dendrite_spool_retention_summary.v1"

DEFAULT_ACKED_MAX_AGE_SECONDS = 7.0 * 24.0 * 60.0 * 60.0
DEFAULT_ACKED_MAX_ITEMS = 10_000
DEFAULT_ORPHAN_SNAPSHOT_MIN_AGE_SECONDS = 24.0 * 60.0 * 60.0
DEFAULT_REAP_MAX_ITEMS = 200


def _valid_nonnegative_finite(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
        and float(value) >= 0.0
    )


def _valid_positive_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


@dataclass(frozen=True)
class SpoolRetentionPolicy:
    """Retention bounds for local terminal spool residue.

    ``acked_max_age_seconds`` and ``acked_max_items`` are both enforced. The
    count cap can therefore remove an item before its age expires when the
    terminal backlog exceeds the configured bound. ``max_reap_items`` bounds
    mutation attempts, shared across both residue classes in one run.
    """

    acked_max_age_seconds: float = DEFAULT_ACKED_MAX_AGE_SECONDS
    acked_max_items: int = DEFAULT_ACKED_MAX_ITEMS
    orphan_snapshot_min_age_seconds: float = DEFAULT_ORPHAN_SNAPSHOT_MIN_AGE_SECONDS
    max_reap_items: int = DEFAULT_REAP_MAX_ITEMS

    def __post_init__(self) -> None:
        if not _valid_nonnegative_finite(self.acked_max_age_seconds):
            raise ValueError("acked max age must be a non-negative finite number")
        if not _valid_positive_int(self.acked_max_items):
            raise ValueError("acked max items must be a positive integer")
        if not _valid_nonnegative_finite(self.orphan_snapshot_min_age_seconds):
            raise ValueError("orphan snapshot min age must be a non-negative finite number")
        if not _valid_positive_int(self.max_reap_items):
            raise ValueError("max reap items must be a positive integer")
        object.__setattr__(self, "acked_max_age_seconds", float(self.acked_max_age_seconds))
        object.__setattr__(self, "orphan_snapshot_min_age_seconds", float(self.orphan_snapshot_min_age_seconds))


def _empty_reap_counts() -> dict:
    return {
        "attempted_count": 0,
        "reaped_count": 0,
        "deferred_count": 0,
        "error_count": 0,
        "race_skipped_count": 0,
    }


def _empty_report(policy: SpoolRetentionPolicy, *, status: str) -> dict:
    acked = {
        "scanned_count": 0,
        "age_candidate_count": 0,
        "count_candidate_count": 0,
        "candidate_count": 0,
        "retained_count": 0,
        **_empty_reap_counts(),
    }
    snapshots = {
        "scanned_count": 0,
        "linked_count": 0,
        "young_count": 0,
        "candidate_count": 0,
        "retained_count": 0,
        "state_scan_complete": False,
        **_empty_reap_counts(),
    }
    return {
        "schema_version": RETENTION_SCHEMA_VERSION,
        "status": status,
        "mutation_performed": False,
        "budget_exhausted": False,
        "max_reap_items": policy.max_reap_items,
        "acked": acked,
        "orphan_snapshots": snapshots,
        "reap_error_count": 0,
        "raw_paths_printed": False,
        "raw_identifiers_printed": False,
        "raw_file_content_printed": False,
    }


def _stat_nofollow(path: Path) -> os.stat_result:
    return os.stat(path, follow_symlinks=False)


def _scan_json_files(directory: Path) -> tuple[list[tuple[Path, os.stat_result]], bool]:
    """Return direct regular ``*.json`` children and whether the scan is safe.

    Missing directories are simply empty. Symlink directories, unreadable
    directories, and non-directory paths make the scan unsafe; callers then
    suppress destructive action for that residue class.
    """
    try:
        directory_stat = _stat_nofollow(directory)
    except FileNotFoundError:
        return [], True
    except OSError:
        return [], False
    if not stat.S_ISDIR(directory_stat.st_mode):
        return [], False

    entries: list[tuple[Path, os.stat_result]] = []
    scan_ok = True
    try:
        with os.scandir(directory) as iterator:
            for entry in iterator:
                if not entry.name.endswith(".json"):
                    continue
                try:
                    entry_stat = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                except OSError:
                    scan_ok = False
                    continue
                if not stat.S_ISREG(entry_stat.st_mode):
                    continue
                entries.append((directory / entry.name, entry_stat))
    except OSError:
        return entries, False
    return entries, scan_ok


def _protected_capture_filenames(root: Path) -> tuple[set[str], bool]:
    """Collect direct ``*.json`` names in every sibling state-like directory.

    The scan intentionally includes unknown/manual sibling states as well as
    the four managed states. Keeping a snapshot when uncertain is safer than
    deleting the only immutable delivery residue for a restorable capture.
    """
    protected: set[str] = set()
    complete = True
    try:
        with os.scandir(root) as root_entries:
            child_rows = [(entry.name, entry.path) for entry in root_entries]
    except FileNotFoundError:
        return protected, True
    except OSError:
        return protected, False

    for _name, child_path in child_rows:
        child = Path(child_path)
        try:
            child_stat = _stat_nofollow(child)
        except FileNotFoundError:
            continue
        except OSError:
            complete = False
            continue
        if not stat.S_ISDIR(child_stat.st_mode):
            continue
        try:
            with os.scandir(child) as state_entries:
                for entry in state_entries:
                    if entry.name.endswith(".json"):
                        protected.add(entry.name)
        except OSError:
            complete = False
    return protected, complete


def _entry_timestamp(entry_stat: os.stat_result) -> float:
    """Best available terminal-state timestamp without reading file content."""
    return max(float(entry_stat.st_mtime), float(entry_stat.st_ctime))


def _oldest_first(entries: list[tuple[Path, os.stat_result]]) -> list[tuple[Path, os.stat_result]]:
    return sorted(entries, key=lambda item: (_entry_timestamp(item[1]), item[0].name))


def _select_acked_candidates(
    entries: list[tuple[Path, os.stat_result]],
    *,
    policy: SpoolRetentionPolicy,
    now: float,
) -> tuple[list[tuple[Path, os.stat_result]], int, int]:
    ordered = _oldest_first(entries)
    age_cutoff = now - policy.acked_max_age_seconds
    age_candidates = {
        path for path, entry_stat in entries if _entry_timestamp(entry_stat) <= age_cutoff
    }
    count_excess = max(len(entries) - policy.acked_max_items, 0)
    count_candidates = {path for path, _entry_stat in ordered[:count_excess]}
    selected_paths = age_candidates | count_candidates
    selected = [item for item in ordered if item[0] in selected_paths]
    return selected, len(age_candidates), len(count_candidates)


def _select_orphan_snapshot_candidates(
    entries: list[tuple[Path, os.stat_result]],
    *,
    protected_filenames: set[str],
    state_scan_complete: bool,
    policy: SpoolRetentionPolicy,
    now: float,
) -> tuple[list[tuple[Path, os.stat_result]], int, int]:
    if not state_scan_complete:
        return [], 0, 0
    age_cutoff = now - policy.orphan_snapshot_min_age_seconds
    linked_count = 0
    young_count = 0
    candidates: list[tuple[Path, os.stat_result]] = []
    for path, entry_stat in _oldest_first(entries):
        if path.name in protected_filenames:
            linked_count += 1
            continue
        if _entry_timestamp(entry_stat) > age_cutoff:
            young_count += 1
            continue
        candidates.append((path, entry_stat))
    return candidates, linked_count, young_count


def _same_scanned_file(scanned: os.stat_result, current: os.stat_result) -> bool:
    return (
        (scanned.st_dev, scanned.st_ino)
        == (current.st_dev, current.st_ino)
        and scanned.st_mtime_ns == current.st_mtime_ns
        and scanned.st_ctime_ns == current.st_ctime_ns
        and scanned.st_size == current.st_size
    )


def _reap_candidates(
    candidates: list[tuple[Path, os.stat_result]],
    *,
    attempt_budget: int,
) -> dict:
    counts = _empty_reap_counts()
    mutated_directories: set[Path] = set()
    for path, scanned in candidates:
        if counts["attempted_count"] >= attempt_budget:
            counts["deferred_count"] += 1
            continue
        counts["attempted_count"] += 1
        try:
            current = _stat_nofollow(path)
        except FileNotFoundError:
            counts["race_skipped_count"] += 1
            continue
        except OSError:
            counts["error_count"] += 1
            continue
        if not stat.S_ISREG(current.st_mode) or not _same_scanned_file(scanned, current):
            counts["race_skipped_count"] += 1
            continue
        try:
            path.unlink()
        except FileNotFoundError:
            counts["race_skipped_count"] += 1
            continue
        except OSError:
            counts["error_count"] += 1
            continue
        counts["reaped_count"] += 1
        mutated_directories.add(path.parent)
    for directory in mutated_directories:
        _fsync_dir(directory)
    return counts


def reap_spool_terminal_residue(
    root: Path | str,
    *,
    policy: SpoolRetentionPolicy | None = None,
    now: float | None = None,
) -> dict:
    """Reap bounded terminal residue under one capture spool root.

    This function does not take the drain lock itself; use
    :func:`reap_spool_terminal_residue_with_lock` for the locked CLI path.
    It performs no file-content reads, so malformed residue cannot influence
    selection and private payload bytes never enter reports.
    """
    policy = policy or SpoolRetentionPolicy()
    root_path = Path(root)
    if root_path.is_symlink():
        raise ValueError("spool root must not be a symlink")
    if now is None:
        now_value = time.time()
    else:
        if not _valid_nonnegative_finite(now):
            raise ValueError("now must be a non-negative finite number")
        now_value = float(now)

    report = _empty_report(policy, status="ok")

    protected_filenames, state_scan_complete = _protected_capture_filenames(root_path)
    snapshot_entries, snapshot_scan_ok = _scan_json_files(root_path / "outbox" / "snapshots")
    acked_entries, acked_scan_ok = _scan_json_files(root_path / "acked")

    acked_candidates, age_count, count_count = _select_acked_candidates(
        acked_entries, policy=policy, now=now_value
    )
    snapshot_candidates, linked_count, young_count = _select_orphan_snapshot_candidates(
        snapshot_entries,
        protected_filenames=protected_filenames,
        state_scan_complete=state_scan_complete,
        policy=policy,
        now=now_value,
    )

    snapshot_reap = _reap_candidates(snapshot_candidates, attempt_budget=policy.max_reap_items)
    remaining_budget = max(policy.max_reap_items - snapshot_reap["attempted_count"], 0)
    acked_reap = _reap_candidates(acked_candidates, attempt_budget=remaining_budget)

    acked_scan_error = 0 if acked_scan_ok else 1
    snapshot_scan_error = (0 if snapshot_scan_ok else 1) + (0 if state_scan_complete else 1)

    acked_report = {
        "scanned_count": len(acked_entries),
        "age_candidate_count": age_count,
        "count_candidate_count": count_count,
        "candidate_count": len(acked_candidates),
        "retained_count": max(len(acked_entries) - len(acked_candidates), 0),
        **acked_reap,
    }
    acked_report["error_count"] += acked_scan_error
    snapshot_report = {
        "scanned_count": len(snapshot_entries),
        "linked_count": linked_count,
        "young_count": young_count,
        "candidate_count": len(snapshot_candidates),
        "retained_count": max(len(snapshot_entries) - len(snapshot_candidates), 0),
        "state_scan_complete": bool(state_scan_complete),
        **snapshot_reap,
    }
    snapshot_report["error_count"] += snapshot_scan_error

    report["acked"] = acked_report
    report["orphan_snapshots"] = snapshot_report
    report["reap_error_count"] = acked_report["error_count"] + snapshot_report["error_count"]
    report["budget_exhausted"] = bool(
        acked_reap["deferred_count"] or snapshot_reap["deferred_count"]
    )
    report["mutation_performed"] = bool(
        acked_reap["reaped_count"] or snapshot_reap["reaped_count"]
    )
    if report["reap_error_count"]:
        report["status"] = "degraded"
    return report


def reap_spool_terminal_residue_with_lock(
    root: Path | str,
    *,
    policy: SpoolRetentionPolicy | None = None,
    lock_ttl_seconds: float = DEFAULT_LOCK_TTL_SECONDS,
    now: float | None = None,
) -> dict:
    """Run terminal-residue retention under the existing per-spool drain lock."""
    policy = policy or SpoolRetentionPolicy()
    try:
        lock = DrainLock(root, ttl_seconds=lock_ttl_seconds)
        lock_result = lock.acquire()
    except (OSError, ValueError):
        report = _empty_report(policy, status="degraded")
        report["reap_error_count"] = 1
        report["error_class"] = "lock_unavailable"
        return report

    if not lock_result.acquired:
        report = _empty_report(policy, status="already_running")
        report["stale_lock_recovered"] = lock_result.stale_recovered
        report["stale_lock_reason"] = lock_result.stale_reason
        return report

    try:
        report = reap_spool_terminal_residue(root, policy=policy, now=now)
    finally:
        lock.release()
    report["stale_lock_recovered"] = lock_result.stale_recovered
    report["stale_lock_reason"] = lock_result.stale_reason
    return report


def _zero_summary(status: str) -> dict:
    return {
        "schema_version": RETENTION_SUMMARY_SCHEMA_VERSION,
        "status": status,
        "spool_count": 0,
        "per_spool": [],
        "acked_reaped_count": 0,
        "orphan_snapshot_reaped_count": 0,
        "reap_error_count": 0,
        "lock_already_running_count": 0,
        "budget_exhausted": False,
        "mutation_performed": False,
        "raw_paths_printed": False,
        "raw_identifiers_printed": False,
        "raw_file_content_printed": False,
    }


def disabled_spool_retention_summary() -> dict:
    return _zero_summary("disabled")


def run_spool_retention_maintenance(
    roots: Iterable[Path | str],
    *,
    policy: SpoolRetentionPolicy,
    lock_ttl_seconds: float = DEFAULT_LOCK_TTL_SECONDS,
) -> dict:
    """Run locked retention over ordered spool roots and return aggregate-only data."""
    summary = _zero_summary("ok")
    per_spool = []
    for index, root in enumerate(roots, start=1):
        try:
            result = reap_spool_terminal_residue_with_lock(
                root,
                policy=policy,
                lock_ttl_seconds=lock_ttl_seconds,
            )
        except Exception:
            result = _empty_report(policy, status="degraded")
            result["reap_error_count"] = 1
            result["error_class"] = "retention_failed"
        per_spool.append({"label": f"spool_{index}", **result})

    summary["spool_count"] = len(per_spool)
    summary["per_spool"] = per_spool
    summary["acked_reaped_count"] = sum(
        int(report["acked"]["reaped_count"]) for report in per_spool
    )
    summary["orphan_snapshot_reaped_count"] = sum(
        int(report["orphan_snapshots"]["reaped_count"]) for report in per_spool
    )
    summary["reap_error_count"] = sum(int(report["reap_error_count"]) for report in per_spool)
    summary["lock_already_running_count"] = sum(
        1 for report in per_spool if report["status"] == "already_running"
    )
    summary["budget_exhausted"] = any(bool(report["budget_exhausted"]) for report in per_spool)
    summary["mutation_performed"] = any(bool(report["mutation_performed"]) for report in per_spool)
    if any(report["status"] == "degraded" or int(report["reap_error_count"]) for report in per_spool):
        summary["status"] = "degraded"
    elif summary["lock_already_running_count"]:
        summary["status"] = "partial"
    return summary
