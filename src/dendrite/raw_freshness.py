"""Read-only capture-to-ACK freshness evaluation for the raw archive spool.

The scanner never creates, mutates, moves, or deletes spool entries. The only
intentional write is the caller-specified monitor-private state file used for
rollout baselining and two-tick stall confirmation.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .providers.registry import is_known_provider
from .raw_capture_classification import (
    CLASSIFICATION_LOSS_SUSPECTED,
    CLASSIFICATION_NOISE_CONFIRMED,
    CLASSIFICATION_RECOVERED,
    CLASSIFICATION_UNCLASSIFIED,
    classify_capture_rejection,
)
from .raw_capture_witness import (
    CAPTURE_DEDUPLICATED,
    CAPTURE_REJECTED,
    CAPTURE_SPOOL_FAILED,
    CAPTURE_SPOOLED,
    DISPATCH_INPUT_INVALID,
    DISPATCH_LAUNCH_FAILED,
    DISPATCH_TIMEOUT,
    RAW_DRAIN_TRIGGER_FAILED,
    WITNESS_SCHEMA_VERSIONS,
    rotated_witness_path,
    witness_path,
)
from .raw_spool import utc_now_iso

FRESHNESS_SCHEMA_VERSION = "dendrite_raw_archive_freshness.v1"
STATE_SCHEMA_VERSION = "dendrite_raw_archive_freshness_state.v1"

DEFAULT_STALL_WARN_SECONDS = 15 * 60.0
DEFAULT_STALL_AFTER_SECONDS = 30 * 60.0
DEFAULT_CAPTURE_ERROR_WINDOW_SECONDS = 60 * 60.0
DEFAULT_INPUT_WINDOW_SECONDS = 24 * 3600.0
DEFAULT_RETRY_HOT_ATTEMPTS = 4
DEFAULT_NOISE_RATE_ANOMALY_COUNT = 10
DEFAULT_SCAN_LIMIT = 50000
ACK_SCAN_SLACK_SECONDS = 300.0
CLOCK_SKEW_SECONDS = 300.0

INPUT_EVENTS = frozenset({CAPTURE_SPOOLED, CAPTURE_DEDUPLICATED})
CAPTURE_FAILURE_EVENTS = frozenset(
    {
        CAPTURE_REJECTED,
        CAPTURE_SPOOL_FAILED,
        DISPATCH_TIMEOUT,
        DISPATCH_LAUNCH_FAILED,
        DISPATCH_INPUT_INVALID,
    }
)


@dataclass(frozen=True)
class FreshnessThresholds:
    stall_warn_seconds: float = DEFAULT_STALL_WARN_SECONDS
    stall_after_seconds: float = DEFAULT_STALL_AFTER_SECONDS
    capture_error_window_seconds: float = DEFAULT_CAPTURE_ERROR_WINDOW_SECONDS
    input_window_seconds: float = DEFAULT_INPUT_WINDOW_SECONDS
    retry_hot_attempts: int = DEFAULT_RETRY_HOT_ATTEMPTS
    noise_rate_anomaly_count: int = DEFAULT_NOISE_RATE_ANOMALY_COUNT


@dataclass
class EntryObservation:
    provider: str
    subdir: str
    mtime_epoch: float
    observed_epoch: float | None = None
    commit_epoch: float | None = None
    commit_time_explicit: bool = False
    attempts: int = 0
    quarantine_key: str = ""
    timestamp_fallback: bool = False
    invalid: bool = False


@dataclass
class SpoolScan:
    scan_error: str = ""
    scan_truncated: bool = False
    invalid_live_count: int = 0
    invalid_quarantine_count: int = 0
    invalid_ack_count: int = 0
    timestamp_fallback_count: int = 0
    future_timestamp_count: int = 0
    live_entries: list[EntryObservation] = field(default_factory=list)
    ack_entries: list[EntryObservation] = field(default_factory=list)
    quarantine_entries: list[EntryObservation] = field(default_factory=list)


@dataclass
class WitnessScan:
    coverage: str = "absent"
    events: list[dict] = field(default_factory=list)
    malformed_count: int = 0
    future_timestamp_count: int = 0


def parse_time(value: object) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _iso_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _epoch(value: datetime) -> float:
    return value.timestamp()


def _provider_bucket(value: object) -> str:
    provider = str(value or "")
    return provider if is_known_provider(provider) else "unknown"


def _attempts(value: object) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


def _future(value: float | None, now: datetime) -> bool:
    return value is not None and value > now.timestamp() + CLOCK_SKEW_SECONDS


def _iter_json_files(directory: Path, scan_limit: int) -> tuple[list[tuple[Path, float]], bool, str]:
    if directory.is_symlink() or not directory.is_dir():
        return [], False, "spool_subdirectory_unreadable"
    items: list[tuple[Path, float]] = []
    truncated = False
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                if not entry.name.endswith(".json") or entry.is_symlink():
                    continue
                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    stat_result = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
                except OSError:
                    return items, truncated, "spool_entry_stat_failed"
                if len(items) < scan_limit:
                    items.append((Path(entry.path), float(stat_result.st_mtime)))
                else:
                    truncated = True
    except OSError:
        return items, truncated, "spool_subdirectory_unreadable"
    return items, truncated, ""


def _read_payload(path: Path) -> tuple[dict | None, str]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None, "missing"
    except (OSError, UnicodeDecodeError, ValueError):
        return None, "invalid"
    if not isinstance(payload, dict):
        return None, "invalid"
    return payload, ""


def _read_payload_tolerating_move(path: Path) -> tuple[dict | None, str]:
    for _ in range(2):
        payload, status = _read_payload(path)
        if status != "missing":
            return payload, status
    return None, "missing"


def _quarantine_key(path: Path, payload: dict | None, mtime_epoch: float) -> str:
    quarantined_at = ""
    if payload is not None:
        quarantined_at = str(payload.get("quarantined_at") or "")
    basis = f"{path.name}\0{quarantined_at}\0{int(mtime_epoch)}".encode("utf-8")
    return hashlib.sha256(basis).hexdigest()


def _observe_entry(path: Path, mtime_epoch: float, subdir: str, payload: dict | None) -> EntryObservation:
    invalid = payload is None
    provider = _provider_bucket((payload or {}).get("provider"))
    observation = EntryObservation(
        provider=provider,
        subdir=subdir,
        mtime_epoch=mtime_epoch,
        attempts=_attempts((payload or {}).get("attempts")),
        invalid=invalid,
    )
    if subdir in {"pending", "processing"}:
        observed = parse_time((payload or {}).get("observed_at")) if payload is not None else None
        if observed is None:
            observation.observed_epoch = mtime_epoch
            observation.timestamp_fallback = True
        else:
            observation.observed_epoch = _epoch(observed)
    elif subdir == "acked":
        explicit = parse_time((payload or {}).get("acknowledged_at")) if payload is not None else None
        if explicit is None:
            observation.commit_epoch = mtime_epoch
            observation.timestamp_fallback = True
        else:
            observation.commit_epoch = _epoch(explicit)
            observation.commit_time_explicit = True
    elif subdir == "quarantine":
        observation.quarantine_key = _quarantine_key(path, payload, mtime_epoch)
    return observation


def scan_spool_read_only(
    root: Path | str,
    *,
    now: datetime,
    scan_limit: int = DEFAULT_SCAN_LIMIT,
    ack_horizon_seconds: float,
) -> SpoolScan:
    result = SpoolScan()
    root_path = Path(root)
    if root_path.is_symlink() or not root_path.is_dir():
        result.scan_error = "spool_root_unreadable"
        return result
    if scan_limit < 100:
        scan_limit = 100

    for subdir in ("pending", "processing", "quarantine", "acked"):
        directory = root_path / subdir
        items, truncated, error = _iter_json_files(directory, scan_limit)
        if error:
            result.scan_error = error
            return result
        result.scan_truncated = result.scan_truncated or truncated
        ack_cutoff = now.timestamp() - max(0.0, float(ack_horizon_seconds))
        for path, mtime_epoch in items:
            if subdir == "acked" and mtime_epoch < ack_cutoff:
                continue
            payload, read_status = _read_payload_tolerating_move(path)
            if read_status == "missing":
                continue
            observation = _observe_entry(path, mtime_epoch, subdir, payload)
            target_epoch = (
                observation.observed_epoch
                if subdir in {"pending", "processing"}
                else observation.commit_epoch if subdir == "acked" else mtime_epoch
            )
            if _future(target_epoch, now):
                result.future_timestamp_count += 1
            if observation.timestamp_fallback:
                result.timestamp_fallback_count += 1
            if subdir in {"pending", "processing"}:
                if observation.invalid:
                    result.invalid_live_count += 1
                result.live_entries.append(observation)
            elif subdir == "quarantine":
                if observation.invalid:
                    result.invalid_quarantine_count += 1
                result.quarantine_entries.append(observation)
            elif subdir == "acked":
                if observation.invalid:
                    result.invalid_ack_count += 1
                else:
                    result.ack_entries.append(observation)
    return result


def read_witness_events(root: Path | str, *, now: datetime) -> WitnessScan:
    result = WitnessScan()
    paths = [rotated_witness_path(root), witness_path(root)]
    existing = [path for path in paths if os.path.lexists(path)]
    if not existing:
        return result
    result.coverage = "present"
    for path in existing:
        if path.is_symlink() or not path.is_file():
            result.coverage = "unreadable"
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            continue
        except (OSError, UnicodeDecodeError, ValueError):
            result.coverage = "unreadable"
            continue
        raw_lines = text.splitlines(keepends=True)
        for index, raw_line in enumerate(raw_lines):
            line = raw_line.rstrip("\r\n")
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except ValueError:
                if index == len(raw_lines) - 1 and not raw_line.endswith("\n"):
                    continue
                result.malformed_count += 1
                continue
            if not isinstance(event, dict) or event.get("schema_version") not in WITNESS_SCHEMA_VERSIONS:
                result.malformed_count += 1
                continue
            at = parse_time(event.get("at"))
            if at is None:
                result.malformed_count += 1
                continue
            event["_at_epoch"] = at.timestamp()
            if _future(float(event["_at_epoch"]), now):
                result.future_timestamp_count += 1
            result.events.append(event)
    return result


def empty_state() -> dict:
    return {
        "schema_version": STATE_SCHEMA_VERSION,
        "baseline_created_at": "",
        "baseline_quarantine_keys": None,
        "stall_candidates": {},
    }


def load_freshness_state(path: Path | str) -> tuple[dict, str]:
    state_path = Path(path)
    if not state_path.exists():
        return empty_state(), ""
    if state_path.is_symlink() or not state_path.is_file():
        return empty_state(), "state_unreadable"
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError):
        return empty_state(), "state_unreadable"
    if not isinstance(data, dict) or data.get("schema_version") != STATE_SCHEMA_VERSION:
        return empty_state(), "state_unreadable"
    baseline = data.get("baseline_quarantine_keys")
    if baseline is not None and not (
        isinstance(baseline, list) and all(isinstance(item, str) for item in baseline)
    ):
        return empty_state(), "state_unreadable"
    candidates = data.get("stall_candidates")
    if not isinstance(candidates, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in candidates.items()
    ):
        return empty_state(), "state_unreadable"
    return {
        "schema_version": STATE_SCHEMA_VERSION,
        "baseline_created_at": str(data.get("baseline_created_at") or ""),
        "baseline_quarantine_keys": list(baseline) if baseline is not None else None,
        "stall_candidates": dict(candidates),
    }, ""


def save_freshness_state(path: Path | str, state: dict) -> None:
    state_path = Path(path)
    if state_path.is_symlink():
        raise ValueError("state_path_symlink")
    parent = state_path.parent
    if parent.is_symlink():
        raise ValueError("state_parent_symlink")
    parent_existed = parent.exists()
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not parent_existed:
        os.chmod(parent, 0o700)
    data = (json.dumps(state, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    temp = state_path.with_name(f".{state_path.name}.{os.getpid()}.tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("state_write_failed")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    try:
        os.replace(temp, state_path)
        os.chmod(state_path, 0o600)
    except Exception:
        temp.unlink(missing_ok=True)
        raise
    try:
        dir_fd = os.open(parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        pass


def _provider_state() -> dict:
    return {
        "state": "no_debt",
        "live_debt": 0,
        "pending": 0,
        "processing": 0,
        "oldest_debt_age_seconds": None,
        "last_commit_age_seconds": None,
        "retry_hot": 0,
        "capture_events_24h": 0,
        "capture_rejected_1h": 0,
        "capture_noise_confirmed_1h": 0,
        "capture_unclassified_1h": 0,
        "capture_loss_suspected_1h": 0,
        "capture_recovered_1h": 0,
        "drain_trigger_failed_1h": 0,
        "quarantined": 0,
        "legacy_quarantined": 0,
        "new_quarantined": 0,
    }


def _progress_after_debt(latest_commit: float | None, oldest_debt: float, now: datetime, window_seconds: float) -> bool:
    if latest_commit is None or latest_commit < oldest_debt:
        return False
    return now.timestamp() - latest_commit <= window_seconds


def evaluate_freshness(
    scan: SpoolScan,
    witness: WitnessScan,
    state: dict,
    *,
    now: datetime,
    thresholds: FreshnessThresholds,
) -> tuple[dict, dict]:
    providers: dict[str, dict] = {}
    unknowns: set[str] = set()
    problems: list[dict] = []
    signals: list[dict] = []

    def bucket(provider: str) -> dict:
        if provider not in providers:
            providers[provider] = _provider_state()
        return providers[provider]

    for entry in scan.live_entries:
        item = bucket(entry.provider)
        item["live_debt"] += 1
        if entry.subdir == "pending":
            item["pending"] += 1
        else:
            item["processing"] += 1
        if entry.observed_epoch is not None:
            current = item.get("_oldest_debt_epoch")
            item["_oldest_debt_epoch"] = entry.observed_epoch if current is None else min(current, entry.observed_epoch)
        if entry.attempts >= thresholds.retry_hot_attempts:
            item["retry_hot"] += 1

    for entry in scan.ack_entries:
        if entry.commit_epoch is None or _future(entry.commit_epoch, now):
            continue
        item = bucket(entry.provider)
        current = item.get("_latest_commit_epoch")
        item["_latest_commit_epoch"] = entry.commit_epoch if current is None else max(current, entry.commit_epoch)

    successful_inputs: dict[tuple[str, str], list[float]] = {}
    for event in witness.events:
        if str(event.get("event") or "") not in INPUT_EVENTS:
            continue
        event_epoch = float(event.get("_at_epoch") or 0.0)
        if _future(event_epoch, now):
            continue
        session_hash = str(event.get("session_id_hash") or "")
        if not session_hash:
            continue
        key = (_provider_bucket(event.get("provider")), session_hash)
        successful_inputs.setdefault(key, []).append(event_epoch)

    for event in witness.events:
        event_epoch = float(event.get("_at_epoch") or 0.0)
        if _future(event_epoch, now):
            continue
        age = max(0.0, now.timestamp() - event_epoch)
        provider = _provider_bucket(event.get("provider"))
        item = bucket(provider)
        event_name = str(event.get("event") or "")
        if event_name in INPUT_EVENTS and age <= thresholds.input_window_seconds:
            item["capture_events_24h"] += 1
        if event_name in CAPTURE_FAILURE_EVENTS and age <= thresholds.capture_error_window_seconds:
            item["capture_rejected_1h"] += 1
            classification, _reason = classify_capture_rejection({**event, "provider": provider})
            session_hash = str(event.get("session_id_hash") or "")
            if event_name == CAPTURE_REJECTED and session_hash:
                successes = successful_inputs.get((provider, session_hash), [])
                if any(event_epoch - 1.0 <= success_epoch <= event_epoch + thresholds.input_window_seconds for success_epoch in successes):
                    classification = CLASSIFICATION_RECOVERED
            if classification == CLASSIFICATION_NOISE_CONFIRMED:
                item["capture_noise_confirmed_1h"] += 1
            elif classification == CLASSIFICATION_LOSS_SUSPECTED:
                item["capture_loss_suspected_1h"] += 1
            elif classification == CLASSIFICATION_RECOVERED:
                item["capture_recovered_1h"] += 1
            else:
                item["capture_unclassified_1h"] += 1
        if event_name == RAW_DRAIN_TRIGGER_FAILED and age <= thresholds.capture_error_window_seconds:
            item["drain_trigger_failed_1h"] += 1

    baseline_keys = state.get("baseline_quarantine_keys")
    baseline_ready = isinstance(baseline_keys, list)
    baseline_set = set(baseline_keys or [])
    if not baseline_ready:
        unknowns.add("quarantine_baseline_unavailable")
    for entry in scan.quarantine_entries:
        item = bucket(entry.provider)
        item["quarantined"] += 1
        if baseline_ready:
            if entry.quarantine_key in baseline_set:
                item["legacy_quarantined"] += 1
            else:
                item["new_quarantined"] += 1

    if scan.scan_error:
        unknowns.add(scan.scan_error)
    if scan.scan_truncated:
        unknowns.add("scan_truncated")
    if scan.invalid_live_count or scan.invalid_ack_count:
        unknowns.add("invalid_spool_entry")
    if scan.future_timestamp_count or witness.future_timestamp_count:
        unknowns.add("future_timestamp")
    if witness.coverage == "unreadable":
        unknowns.add("witness_unreadable")
    if witness.malformed_count:
        unknowns.add("witness_malformed")

    scan_complete = not scan.scan_error and not scan.scan_truncated
    raw_stall_providers: set[str] = set()
    slow_providers: set[str] = set()
    if scan_complete:
        for provider, item in providers.items():
            oldest = item.get("_oldest_debt_epoch")
            if item["live_debt"] == 0 or oldest is None or _future(float(oldest), now):
                continue
            age = now.timestamp() - float(oldest)
            latest = item.get("_latest_commit_epoch")
            item["_oldest_debt_age_seconds"] = max(0, int(age))
            if latest is not None:
                item["_last_commit_age_seconds"] = max(0, int(now.timestamp() - float(latest)))
            if age >= thresholds.stall_after_seconds and not _progress_after_debt(
                latest, float(oldest), now, thresholds.stall_after_seconds
            ):
                raw_stall_providers.add(provider)
            elif age >= thresholds.stall_warn_seconds and not _progress_after_debt(
                latest, float(oldest), now, thresholds.stall_warn_seconds
            ):
                slow_providers.add(provider)

    old_candidates = state.get("stall_candidates") if isinstance(state.get("stall_candidates"), dict) else {}
    confirmed_stall_providers = set(raw_stall_providers) & set(old_candidates)
    now_iso = _iso_z(now)
    new_candidates = {
        provider: str(old_candidates.get(provider) or now_iso) for provider in sorted(raw_stall_providers)
    }
    state["stall_candidates"] = new_candidates

    degraded = False
    stalled = False
    for provider in sorted(providers, key=lambda value: (value == "unknown", value)):
        item = providers[provider]
        if provider in confirmed_stall_providers:
            stalled = True
            item["state"] = "stalled"
            problems.append({"code": "commit_progress_stalled", "provider": provider})
        elif provider in raw_stall_providers:
            degraded = True
            item["state"] = "stall_pending_confirmation"
            problems.append({"code": "commit_progress_stall_pending_confirmation", "provider": provider})
        elif provider in slow_providers:
            degraded = True
            item["state"] = "degraded"
            problems.append({"code": "commit_progress_slow", "provider": provider})

        if item["retry_hot"]:
            degraded = True
            if item["state"] == "no_debt":
                item["state"] = "degraded"
            problems.append({"code": "retry_hot", "provider": provider})
        if item["capture_loss_suspected_1h"]:
            degraded = True
            if item["state"] == "no_debt":
                item["state"] = "degraded"
            problems.append({
                "code": "capture_input_loss_suspected",
                "provider": provider,
                "severity": "alert",
                "capture_classification": CLASSIFICATION_LOSS_SUSPECTED,
            })
        if item["capture_unclassified_1h"]:
            degraded = True
            if item["state"] == "no_debt":
                item["state"] = "degraded"
            problems.append({
                "code": "capture_input_failed",
                "provider": provider,
                "severity": "degraded",
                "capture_classification": CLASSIFICATION_UNCLASSIFIED,
            })
        if item["capture_noise_confirmed_1h"] >= thresholds.noise_rate_anomaly_count:
            signals.append({
                "code": "noise_rate_anomaly",
                "provider": provider,
                "severity": "warning",
            })
        if item["new_quarantined"]:
            degraded = True
            if item["state"] == "no_debt":
                item["state"] = "degraded"
            problems.append({"code": "terminal_uncommitted", "provider": provider})

        if item["state"] == "no_debt":
            if item["live_debt"]:
                latest = item.get("_latest_commit_epoch")
                oldest = item.get("_oldest_debt_epoch")
                if latest is not None and oldest is not None and _progress_after_debt(
                    float(latest), float(oldest), now, thresholds.stall_warn_seconds
                ):
                    item["state"] = "progressing"
                else:
                    item["state"] = "within_budget"
            elif item["legacy_quarantined"]:
                item["state"] = "legacy_quarantined"
            elif item["capture_events_24h"] or item.get("_latest_commit_epoch") is not None:
                item["state"] = "capture_observed"

    for item in providers.values():
        if item.get("_oldest_debt_epoch") is not None and item.get("_oldest_debt_age_seconds") is None:
            item["_oldest_debt_age_seconds"] = max(0, int(now.timestamp() - float(item["_oldest_debt_epoch"])))
        if item.get("_latest_commit_epoch") is not None and item.get("_last_commit_age_seconds") is None:
            item["_last_commit_age_seconds"] = max(0, int(now.timestamp() - float(item["_latest_commit_epoch"])))

    visible_providers: dict[str, dict] = {}
    for provider in sorted(providers, key=lambda value: (value == "unknown", value)):
        item = providers[provider]
        include = any(
            item[key]
            for key in (
                "live_debt",
                "retry_hot",
                "capture_events_24h",
                "capture_rejected_1h",
                "capture_noise_confirmed_1h",
                "capture_unclassified_1h",
                "capture_loss_suspected_1h",
                "capture_recovered_1h",
                "drain_trigger_failed_1h",
                "quarantined",
            )
        ) or item.get("_latest_commit_epoch") is not None
        if not include:
            continue
        public_item = {key: value for key, value in item.items() if not key.startswith("_")}
        public_item["oldest_debt_age_seconds"] = item.get("_oldest_debt_age_seconds")
        public_item["last_commit_age_seconds"] = item.get("_last_commit_age_seconds")
        visible_providers[provider] = public_item

    total_pending = sum(item["pending"] for item in providers.values())
    total_processing = sum(item["processing"] for item in providers.values())
    total_live = total_pending + total_processing
    total_capture_events = sum(item["capture_events_24h"] for item in providers.values())
    total_capture_failed = sum(item["capture_rejected_1h"] for item in providers.values())
    total_capture_noise = sum(item["capture_noise_confirmed_1h"] for item in providers.values())
    total_capture_unclassified = sum(item["capture_unclassified_1h"] for item in providers.values())
    total_capture_loss = sum(item["capture_loss_suspected_1h"] for item in providers.values())
    total_capture_recovered = sum(item["capture_recovered_1h"] for item in providers.values())
    total_quarantined = sum(item["quarantined"] for item in providers.values())
    total_legacy_quarantined = sum(item["legacy_quarantined"] for item in providers.values())
    total_new_quarantined = sum(item["new_quarantined"] for item in providers.values())
    any_recent_commit = any(item.get("_latest_commit_epoch") is not None for item in providers.values())

    if scan.scan_error or scan.scan_truncated or witness.coverage == "unreadable":
        input_state = "input_observability_unknown"
    elif total_live:
        input_state = "live_debt_present"
    elif total_capture_events or any_recent_commit:
        input_state = "capture_observed"
    else:
        input_state = "no_capture_observed_24h"

    explicit_commits = [entry for entry in scan.ack_entries if entry.commit_time_explicit]
    fallback_commits = [entry for entry in scan.ack_entries if not entry.commit_time_explicit]
    if explicit_commits and not fallback_commits:
        commit_time_coverage = "acknowledged_at"
    elif scan.ack_entries:
        commit_time_coverage = "mtime_fallback"
    else:
        commit_time_coverage = "no_recent_commit"

    status = "stalled" if stalled else "degraded" if degraded else "unknown" if unknowns else "healthy"
    report = {
        "schema_version": FRESHNESS_SCHEMA_VERSION,
        "status": status,
        "input_state": input_state,
        "checked_at": now_iso,
        "coverage": {
            "scan": "truncated" if scan.scan_truncated else "complete",
            "commit_time": commit_time_coverage,
            "witness": witness.coverage,
        },
        "counts": {
            "pending": total_pending,
            "processing": total_processing,
            "live_debt": total_live,
            "quarantined": total_quarantined,
            "legacy_quarantined": total_legacy_quarantined,
            "new_quarantined": total_new_quarantined,
            "invalid": scan.invalid_live_count + scan.invalid_quarantine_count + scan.invalid_ack_count,
            "capture_events_24h": total_capture_events,
            "capture_rejected_1h": total_capture_failed,
            "capture_noise_confirmed_1h": total_capture_noise,
            "capture_unclassified_1h": total_capture_unclassified,
            "capture_loss_suspected_1h": total_capture_loss,
            "capture_recovered_1h": total_capture_recovered,
        },
        "providers": visible_providers,
        "problems": problems,
        "signals": signals,
        "unknowns": sorted(unknowns),
        "scan_truncated": scan.scan_truncated,
        "quarantine_baseline_at": state.get("baseline_created_at") or None,
    }
    return report, state


def status_exit_code(status: str) -> int:
    if status == "healthy":
        return 0
    if status in {"degraded", "stalled"}:
        return 1
    if status == "misconfigured":
        return 2
    return 3


def run_freshness_check(
    *,
    spool: Path | str,
    state_file: Path | str,
    now: datetime | None = None,
    thresholds: FreshnessThresholds | None = None,
    scan_limit: int = DEFAULT_SCAN_LIMIT,
) -> tuple[dict, int]:
    current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    active_thresholds = thresholds or FreshnessThresholds()
    ack_horizon = active_thresholds.stall_after_seconds + ACK_SCAN_SLACK_SECONDS
    scan = scan_spool_read_only(
        spool,
        now=current,
        scan_limit=scan_limit,
        ack_horizon_seconds=ack_horizon,
    )
    witness = read_witness_events(spool, now=current)
    state, state_error = load_freshness_state(state_file)
    scan_complete = not scan.scan_error and not scan.scan_truncated
    if not state_error and state.get("baseline_quarantine_keys") is None and scan_complete:
        state["baseline_created_at"] = _iso_z(current)
        state["baseline_quarantine_keys"] = sorted(entry.quarantine_key for entry in scan.quarantine_entries)
    report, updated_state = evaluate_freshness(
        scan,
        witness,
        state,
        now=current,
        thresholds=active_thresholds,
    )
    unknowns = set(report.get("unknowns") or [])
    if state_error:
        unknowns.add(state_error)
    elif not scan_complete:
        updated_state["stall_candidates"] = {}
    state_write_error = ""
    if not state_error:
        try:
            save_freshness_state(state_file, updated_state)
        except (OSError, ValueError):
            state_write_error = "state_unwritable"
            unknowns.add(state_write_error)
    if unknowns != set(report.get("unknowns") or []):
        report["unknowns"] = sorted(unknowns)
        if report["status"] == "healthy":
            report["status"] = "unknown"
    return report, status_exit_code(str(report.get("status") or "unknown"))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="raw-archive-freshness")
    parser.add_argument("--spool", required=True)
    parser.add_argument("--state-file", required=True)
    parser.add_argument("--stall-warn-seconds", type=float, default=DEFAULT_STALL_WARN_SECONDS)
    parser.add_argument("--stall-after-seconds", type=float, default=DEFAULT_STALL_AFTER_SECONDS)
    parser.add_argument("--capture-error-window-seconds", type=float, default=DEFAULT_CAPTURE_ERROR_WINDOW_SECONDS)
    parser.add_argument("--input-window-seconds", type=float, default=DEFAULT_INPUT_WINDOW_SECONDS)
    parser.add_argument("--retry-hot-attempts", type=int, default=DEFAULT_RETRY_HOT_ATTEMPTS)
    parser.add_argument("--noise-rate-anomaly-count", type=int, default=DEFAULT_NOISE_RATE_ANOMALY_COUNT)
    parser.add_argument("--scan-limit", type=int, default=DEFAULT_SCAN_LIMIT)
    return parser


def _print_report(report: dict) -> None:
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, separators=(",", ":")))


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    values = (
        args.stall_warn_seconds,
        args.stall_after_seconds,
        args.capture_error_window_seconds,
        args.input_window_seconds,
    )
    if min(values) <= 0 or args.retry_hot_attempts < 1 or args.noise_rate_anomaly_count < 1 or args.scan_limit < 100:
        _print_report(
            {
                "schema_version": FRESHNESS_SCHEMA_VERSION,
                "status": "misconfigured",
                "input_state": "input_observability_unknown",
                "checked_at": utc_now_iso(),
                "coverage": {"scan": "unknown", "commit_time": "unknown", "witness": "unknown"},
                "counts": {},
                "providers": {},
                "problems": [],
                "signals": [],
                "unknowns": ["invalid_threshold"],
                "scan_truncated": False,
                "quarantine_baseline_at": None,
            }
        )
        return 2
    thresholds = FreshnessThresholds(
        stall_warn_seconds=args.stall_warn_seconds,
        stall_after_seconds=args.stall_after_seconds,
        capture_error_window_seconds=args.capture_error_window_seconds,
        input_window_seconds=args.input_window_seconds,
        retry_hot_attempts=args.retry_hot_attempts,
        noise_rate_anomaly_count=args.noise_rate_anomaly_count,
    )
    try:
        report, rc = run_freshness_check(
            spool=args.spool,
            state_file=args.state_file,
            thresholds=thresholds,
            scan_limit=args.scan_limit,
        )
    except Exception:  # noqa: BLE001 - output boundary must never leak paths/exception text
        report = {
            "schema_version": FRESHNESS_SCHEMA_VERSION,
            "status": "unknown",
            "input_state": "input_observability_unknown",
            "checked_at": utc_now_iso(),
            "coverage": {"scan": "unknown", "commit_time": "unknown", "witness": "unknown"},
            "counts": {},
            "providers": {},
            "problems": [],
            "signals": [],
            "unknowns": ["freshness_check_failed"],
            "scan_truncated": False,
            "quarantine_baseline_at": None,
        }
        rc = 3
    _print_report(report)
    return rc


__all__ = [
    "FRESHNESS_SCHEMA_VERSION",
    "FreshnessThresholds",
    "evaluate_freshness",
    "main",
    "run_freshness_check",
    "scan_spool_read_only",
    "status_exit_code",
]
