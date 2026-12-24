"""Hermes profile store를 rowid cursor 기반으로 증분 capture하는 reconciler.

이 모듈은 locator-only boundary를 유지한다. scan 단계에서는 rowid, 길이,
display_identity 같은 메타데이터만 읽고 본문은 spool request에 싣지 않는다.
본문은 기존과 동일하게 drain 시점 read-only adapter가 redaction 후 전송한다.

핵심 invariant: cursor state는 durable delivery ledger다. reconcile은 enqueue만 하고
shipped key를 쓰지 않는다. key는 drain이 마지막 chunk의 ingress ack를 받은 시점에만
기록된다. 따라서 terminal delivery failure(quarantine)는 cursor를 막지 못하는 대신
영구 loss도 만들지 않는다. 다음 scan이 같은 row를 자연스럽게 다시 보고, deterministic
window digest 덕분에 미배송 재캡처는 spool write-once dedupe로 collapse된다.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

try:
    import fcntl
except ImportError:  # pragma: no cover - supported runtime is POSIX/macOS
    fcntl = None

from .capture_spool import TranscriptCaptureSpool
from .capture_window import MAX_SKIP_ROWIDS, build_hermes_capture_window, selection_digest_for_keys
from .hermes_cursor import (
    CURSOR_LOCK_FILENAME,
    HermesIncrementalCursorStore,
    default_cursor_db_path,
    logical_message_key,
    stable_key_prefixes,
)
from .hermes_profiles import discover_hermes_profile_stores, hermes_session_hash_seed, slug_hermes_profile
from .providers.normalize import normalize_provider_capture_request
from .session_project_state import default_hermes_session_project_state_path
from .transcript_source import readonly_wal_connection

RECONCILE_SCHEMA_VERSION = "dendrite_hermes_session_reconcile_result.v1"
DEFAULT_DEBOUNCE_SECONDS = 240.0
# debounce는 정확성 장치가 아니라 효율 장치다 — scan은 read-only WAL snapshot이라
# hot store를 읽어도 일관되고, monotonic rowid cursor가 mid-write partial 상태를
# 뒤따라 capture하므로 correctness는 debounce와 무관하다. debounce가 보호하는 것은
# 진행 중인 대화를 매 run 조각내며 capture/scan하는 amplification과 window cadence다
# (-wal/-shm companion mtime까지 보는 것이 write-in-flight 회피 의도의 증거).
# 그러나 영구 hot store는 debounce window를 한 번도 벗어나지 못해 scan이 무기한
# starvation되고, 이 경우 backlog는 capture되지 않는다. 연속 debounce skip이 이
# 상한을 넘으면 효율 비용(성장 중인 transcript의 잦은 partial capture)을 감수하고
# scan을 강행한다 — 어떤 store도 이 시간 안에는 반드시 한 번 scan된다.
DEFAULT_STARVATION_SECONDS = 900.0
DEFAULT_MAX_CAPTURES = 25
DEFAULT_MAX_RANGE_BYTES = 4 * 1024 * 1024
DEFAULT_MAX_PENDING_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_TRANSCRIPT_BYTES = 32 * 1024 * 1024
_METADATA_BATCH_ROWS = 500


@dataclass(frozen=True)
class HermesSessionScan:
    profile: str
    store_path: Path
    session_id: str
    session_id_hash: str
    max_rowid: int
    message_count: int | None
    cwd: str
    git_repo_root: str


@dataclass
class CaptureSegmentPlan:
    start_rowid: int
    end_rowid: int
    row_count: int
    estimated_transcript_bytes: int
    skip_rowids: list[int]
    message_keys: list[str]
    message_rowids: list[int]


@dataclass(frozen=True)
class SegmentPlanResult:
    segments: list[CaptureSegmentPlan]
    rows_scanned: int
    duplicate_rows: int
    inflight_rows: int
    deadletter_rows: int
    acked_coverage_rows: int
    oversized_rows: int
    oversized_row_details: list[tuple[int, str, int]]
    highest_scanned_rowid: int
    advanced_cursor_rowid: int


@dataclass
class PendingCaptureBudget:
    """기존 backlog와 이 run의 예약 bytes를 함께 보는 fail-closed guard."""

    initial_bytes: int
    max_bytes: int
    reserved_bytes: int = 0

    def try_reserve(self, estimated_bytes: int) -> bool:
        projected = self.initial_bytes + self.reserved_bytes + max(0, int(estimated_bytes))
        if projected > self.max_bytes:
            return False
        self.reserved_bytes += max(0, int(estimated_bytes))
        return True


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def reconcile_hermes_sessions(
    *,
    spool_root: Path | str,
    hermes_home: Path | str | None = None,
    profiles: list[str] | tuple[str, ...] | None = None,
    adopt_current: bool = False,
    debounce_seconds: float = DEFAULT_DEBOUNCE_SECONDS,
    starvation_seconds: float = DEFAULT_STARVATION_SECONDS,
    max_captures: int = DEFAULT_MAX_CAPTURES,
    max_range_bytes: int = DEFAULT_MAX_RANGE_BYTES,
    max_pending_bytes: int = DEFAULT_MAX_PENDING_BYTES,
    max_transcript_bytes: int | None = None,
    dry_run: bool = False,
    now: float | None = None,
) -> dict:
    """Hermes store를 한 번 scan하고 bounded incremental capture request를 enqueue한다."""
    if debounce_seconds < 0:
        raise ValueError("debounce_seconds must be non-negative")
    if starvation_seconds < 0:
        raise ValueError("starvation_seconds must be non-negative")
    if max_captures <= 0:
        raise ValueError("max_captures must be positive")
    if max_range_bytes <= 0:
        raise ValueError("max_range_bytes must be positive")
    if max_pending_bytes <= 0:
        raise ValueError("max_pending_bytes must be positive")
    if max_transcript_bytes is not None and max_transcript_bytes <= 0:
        raise ValueError("max_transcript_bytes must be positive")

    started_at = utc_now_iso()
    effective_transcript_cap = int(max_transcript_bytes or DEFAULT_MAX_TRANSCRIPT_BYTES)
    now_timestamp = float(now if now is not None else datetime.now(timezone.utc).timestamp())
    spool_root = Path(spool_root)
    unknown_legacy_estimate = int(max_transcript_bytes or 32 * 1024 * 1024)
    backlog = inspect_pending_backlog(spool_root, unknown_legacy_estimate=unknown_legacy_estimate)
    budget = PendingCaptureBudget(
        initial_bytes=int(backlog["pending_backlog_bytes"]),
        max_bytes=int(max_pending_bytes),
    )
    report = {
        "schema_version": RECONCILE_SCHEMA_VERSION,
        "status": "ok",
        "dry_run": bool(dry_run),
        "started_at": started_at,
        "profiles_scanned": 0,
        "profiles_skipped_debounce": 0,
        "sessions_scanned": 0,
        "sessions_due": 0,
        "captures_enqueued": 0,
        "captures_would_enqueue": 0,
        "capture_bytes_estimated": 0,
        "migration_backfill_count": 0,
        "adopt_current_count": 0,
        "generation_reset_count": 0,
        "rows_scanned": 0,
        "duplicate_rows_skipped": 0,
        "inflight_rows_skipped": 0,
        "deadletter_rows_skipped": 0,
        "acked_coverage_rows_skipped": 0,
        "oversized_rows_skipped": 0,
        "acked_collision_count": 0,
        "parked_rows_missing_count": 0,
        "quarantine_collision_count": 0,
        "parked_rows_count": 0,
        "unparked_rows_count": 0,
        "scan_backoff_skipped_count": 0,
        "pending_backlog_bytes": int(backlog["pending_backlog_bytes"]),
        "pending_backlog_disk_bytes": int(backlog["pending_backlog_disk_bytes"]),
        "pending_backlog_estimated_bytes": int(backlog["pending_backlog_estimated_bytes"]),
        "max_pending_bytes": int(max_pending_bytes),
        "circuit_open": False,
        "lock_unavailable": False,
        "error_counts": {},
    }

    def error_hit(kind: str) -> None:
        report["error_counts"][kind] = int(report["error_counts"].get(kind) or 0) + 1

    stores = discover_hermes_profile_stores(hermes_home)
    if profiles:
        wanted = {slug_hermes_profile(profile) for profile in profiles}
        stores = [store for store in stores if store.profile in wanted]

    lock_ctx = _reconcile_lock(spool_root) if not dry_run else _null_context(True)
    with lock_ctx as lock_acquired:
        if not lock_acquired:
            report["status"] = "lock_unavailable"
            report["lock_unavailable"] = True
            report["finished_at"] = utc_now_iso()
            return report

        cursor_store = HermesIncrementalCursorStore(default_cursor_db_path(spool_root), create=not dry_run)
        spool = None if dry_run else TranscriptCaptureSpool(spool_root)
        try:
            inflight_coverage = scan_inflight_capture_windows(spool_root)
            for store in stores:
                try:
                    mtime = _store_activity_mtime(store.path)
                except OSError:
                    error_hit("source_unreadable")
                    continue
                if debounce_seconds and now_timestamp - mtime < debounce_seconds:
                    # 영구 hot store는 debounce를 영원히 벗어나지 못한다. skip streak이
                    # starvation 상한을 넘으면 scan을 강행해 liveness를 보장한다.
                    skip_since = cursor_store.profile_debounce_skip_since(store.profile)
                    starved = skip_since is not None and now_timestamp - skip_since >= starvation_seconds
                    if not starved:
                        report["profiles_skipped_debounce"] += 1
                        if not dry_run:
                            cursor_store.record_profile_debounce_skip(store.profile, now=now_timestamp)
                        continue
                report["profiles_scanned"] += 1
                if not dry_run:
                    cursor_store.clear_profile_debounce_skip(store.profile)
                try:
                    scans = scan_hermes_store_sessions(store)
                except (OSError, sqlite3.Error, ValueError):
                    error_hit("source_unreadable")
                    continue
                report["sessions_scanned"] += len(scans)

                for scan in scans:
                    remaining_captures = max_captures - int(report["captures_enqueued"]) - int(report["captures_would_enqueue"])
                    outcome = _reconcile_session(
                        scan,
                        cursor_store=cursor_store,
                        spool=spool,
                        spool_root=spool_root,
                        inflight_coverage=inflight_coverage,
                        adopt_current=adopt_current,
                        max_captures=remaining_captures,
                        max_range_bytes=max_range_bytes,
                        max_transcript_bytes=effective_transcript_cap,
                        pending_budget=budget,
                        dry_run=dry_run,
                        now_iso=started_at,
                    )
                    for key in (
                        "sessions_due",
                        "captures_enqueued",
                        "captures_would_enqueue",
                        "capture_bytes_estimated",
                        "migration_backfill_count",
                        "adopt_current_count",
                        "generation_reset_count",
                        "rows_scanned",
                        "duplicate_rows_skipped",
                        "inflight_rows_skipped",
                        "deadletter_rows_skipped",
                        "acked_coverage_rows_skipped",
                        "oversized_rows_skipped",
                        "acked_collision_count",
                        "quarantine_collision_count",
                        "parked_rows_count",
                        "unparked_rows_count",
                        "parked_rows_missing_count",
                        "scan_backoff_skipped_count",
                    ):
                        report[key] += int(outcome.get(key) or 0)
                    if outcome.get("circuit_open"):
                        report["circuit_open"] = True
                    if outcome.get("error_class"):
                        error_hit(str(outcome["error_class"]))
                    if report["circuit_open"]:
                        break
                if report["circuit_open"]:
                    break
        finally:
            cursor_store.close()

    if report["circuit_open"]:
        report["status"] = "circuit_open"
    elif report["error_counts"]:
        report["status"] = "degraded"
    report["finished_at"] = utc_now_iso()
    return report


def _scan_signature(
    scan: "HermesSessionScan",
    *,
    generation: int,
    key_count: int,
    max_shipped_rowid: int,
    session_inflight: list[tuple[int, int]],
    max_range_bytes: int,
    max_transcript_bytes: int | None,
) -> str:
    inflight_digest = hashlib.sha256(
        ";".join(f"{start}-{end}" for start, end in sorted(session_inflight)).encode("utf-8")
    ).hexdigest()[:16]
    raw = (
        f"{generation}:{scan.max_rowid}:{key_count}:{max_shipped_rowid}:"
        f"{inflight_digest}:{int(max_range_bytes)}:{int(max_transcript_bytes or 0)}"
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def _enqueue_segment_capture(
    scan: "HermesSessionScan",
    segment: CaptureSegmentPlan,
    *,
    generation: int,
    spool: TranscriptCaptureSpool | None,
    spool_root: Path,
    pending_budget: PendingCaptureBudget,
    dry_run: bool,
    now_iso: str,
    outcome: dict,
) -> None:
    """하나의 segment를 window로 만들어 enqueue한다. tombstone 재시도와 공유하는 경로."""
    if not pending_budget.try_reserve(segment.estimated_transcript_bytes):
        outcome["circuit_open"] = True
        return
    window = build_hermes_capture_window(
        storage_generation=generation,
        rowid_start=segment.start_rowid,
        rowid_end=segment.end_rowid,
        skip_rowids=segment.skip_rowids,
        row_count=segment.row_count,
        estimated_transcript_bytes=segment.estimated_transcript_bytes,
        selection_digest=selection_digest_for_keys(segment.message_keys),
    )
    payload = _capture_payload_for_scan(scan, window, now_iso=now_iso)
    try:
        request = normalize_provider_capture_request(
            "hermes",
            payload,
            project="",
            session_project_state_path=default_hermes_session_project_state_path(spool_root),
        )
    except (OSError, ValueError):
        outcome["error_class"] = outcome["error_class"] or "capture_normalize_failed"
        return
    outcome["capture_bytes_estimated"] += int(segment.estimated_transcript_bytes)
    if dry_run:
        outcome["captures_would_enqueue"] += 1
        return
    if spool is None:  # pragma: no cover - non-dry-run은 항상 spool을 만든다
        outcome["error_class"] = outcome["error_class"] or "delivery_state_unavailable"
        return
    try:
        enqueue_path = spool.enqueue(request)
    except (OSError, ValueError):
        outcome["error_class"] = outcome["error_class"] or "delivery_state_unavailable"
        return
    location = enqueue_path.parent.name
    if location == "quarantine":
        # 동일 deterministic request가 quarantine에 있다는 것은 이 window가
        # terminal failure로 dead-letter됐다는 뜻이다. cursor가 앞으로 가지 않으므로
        # row는 사라지지 않지만, 같은 shape의 재시도는 계속 충돌한다. 나머지
        # segment는 계속 진행해 poison row 뒤의 새 row는 capture를 멈추지 않는다.
        outcome["quarantine_collision_count"] += 1
        outcome["error_class"] = outcome["error_class"] or "capture_preexisting_quarantine"
        return
    if location == "acked":
        # drain은 ledger 기록 없이 ack하지 않으므로, acked인데 ledger에 key가 없는
        # 충돌은 cursor state 손상/유실 같은 외부 요인이다. scan-time key 추정으로
        # 입양하면 배송되지 않은 key를 shipped로 잘못 확정할 수 있어 절대 입양하지
        # 않는다. 재enqueue는 write-once dedupe로 collapse되어 비용이 없고, acked
        # entry가 retention으로 정리되면 자연스럽게 재배송되며 server-side
        # idempotency가 중복을 흡수한다. 여기서는 loud count만 남긴다.
        outcome["acked_collision_count"] += 1
        return
    outcome["captures_enqueued"] += 1


def _evaluate_parked_rows(
    scan: "HermesSessionScan",
    *,
    cursor_store: HermesIncrementalCursorStore,
    generation: int,
    shipped_keys: set[str],
    session_inflight: list[tuple[int, int]],
    max_transcript_bytes: int | None,
    remaining_captures: int,
    spool: TranscriptCaptureSpool | None,
    spool_root: Path,
    pending_budget: PendingCaptureBudget,
    dry_run: bool,
    now_iso: str,
    outcome: dict,
) -> None:
    """parked(tombstone) row의 lifecycle을 관리한다.

    oversized row는 명시적 parked 상태로 cursor가 지나간다. 매 run 재평가해 cap이
    올라가면 targeted window로 capture를 재개하고, row가 사라지거나 content가 다른
    경로로 delivered됐으면 tombstone을 거둔다. 이것은 silent skip이 아니라 운영
    가시성이 있는 명시적 제외다.
    """
    parked = cursor_store.parked_rows(scan.profile, scan.session_id_hash, generation=generation)
    if not parked:
        return
    try:
        conn = readonly_wal_connection(scan.store_path)
    except ValueError:
        return
    try:
        conn.row_factory = sqlite3.Row
        for entry in parked:
            rowid = int(entry["rowid"])
            try:
                identity = read_message_identity_at_rowid(conn, scan.session_id, rowid)
            except (OSError, sqlite3.Error, ValueError):
                continue
            if identity is None:
                # row 자체가 사라졌다. delivery 없는 abandonment이므로 delivered
                # 회수와 count를 분리한다. 유실 은닉이 아니라 명시적 폐기다.
                if not dry_run:
                    cursor_store.unpark_row(scan.profile, scan.session_id_hash, generation=generation, rowid=rowid)
                outcome["parked_rows_missing_count"] += 1
                continue
            current_key, estimated = identity
            if current_key in shipped_keys:
                # 현재 identity 기준으로 delivered됐다. tombstone의 오래된 key가 아니라
                # 지금 content의 key로 판단해야 rewrite/abnormal mutation에도 정확하다.
                if not dry_run:
                    cursor_store.unpark_row(scan.profile, scan.session_id_hash, generation=generation, rowid=rowid)
                outcome["unparked_rows_count"] += 1
                continue
            estimated = max(1, estimated)
            if max_transcript_bytes is not None and estimated > int(max_transcript_bytes):
                continue
            if remaining_captures <= 0:
                continue
            if any(start <= rowid <= end for start, end in session_inflight):
                continue
            # cap 상향(또는 row rewrite)으로 이제 통과 가능하다. 현재 metadata로
            # single-row targeted window를 만든다. delivery가 끝나 key가 ledger에
            # 들어올 때까지 tombstone은 유지한다.
            segment = CaptureSegmentPlan(
                start_rowid=rowid,
                end_rowid=rowid,
                row_count=1,
                estimated_transcript_bytes=estimated,
                skip_rowids=[],
                message_keys=[current_key],
                message_rowids=[rowid],
            )
            before = int(outcome["captures_enqueued"]) + int(outcome["captures_would_enqueue"])
            _enqueue_segment_capture(
                scan,
                segment,
                generation=generation,
                spool=spool,
                spool_root=spool_root,
                pending_budget=pending_budget,
                dry_run=dry_run,
                now_iso=now_iso,
                outcome=outcome,
            )
            after = int(outcome["captures_enqueued"]) + int(outcome["captures_would_enqueue"])
            if after > before:
                remaining_captures -= 1
    finally:
        conn.close()
    outcome["parked_rows_count"] += cursor_store.parked_count(
        scan.profile, scan.session_id_hash, generation=generation
    )


def _reconcile_session(
    scan: HermesSessionScan,
    *,
    cursor_store: HermesIncrementalCursorStore,
    spool: TranscriptCaptureSpool | None,
    spool_root: Path,
    inflight_coverage: dict[tuple[str, str], list[tuple[int, int, int]]],
    adopt_current: bool,
    max_captures: int,
    max_range_bytes: int,
    max_transcript_bytes: int | None,
    pending_budget: PendingCaptureBudget,
    dry_run: bool,
    now_iso: str,
) -> dict:
    outcome = {
        "sessions_due": 0,
        "captures_enqueued": 0,
        "captures_would_enqueue": 0,
        "capture_bytes_estimated": 0,
        "migration_backfill_count": 0,
        "adopt_current_count": 0,
        "generation_reset_count": 0,
        "rows_scanned": 0,
        "duplicate_rows_skipped": 0,
        "inflight_rows_skipped": 0,
        "deadletter_rows_skipped": 0,
        "acked_coverage_rows_skipped": 0,
        "oversized_rows_skipped": 0,
        "acked_collision_count": 0,
        "quarantine_collision_count": 0,
        "parked_rows_count": 0,
        "unparked_rows_count": 0,
        "parked_rows_missing_count": 0,
        "scan_backoff_skipped_count": 0,
        "circuit_open": False,
        "error_class": "",
    }
    if scan.max_rowid <= 0:
        return outcome

    state = cursor_store.session_state(scan.profile, scan.session_id_hash)
    generation = int(state.get("storage_generation") or 1) if state else 1
    cursor_rowid = int(state.get("cursor_rowid") or 0) if state else 0
    migration_action = str(state.get("migration_action") or "") if state else ""
    scan_idle_count = int(state.get("scan_idle_count") or 0) if state else 0
    scan_skip_remaining = int(state.get("scan_skip_remaining") or 0) if state else 0
    try:
        store_inode, store_birthtime = store_file_identity(scan.store_path)
    except OSError:
        outcome["error_class"] = "source_unreadable"
        return outcome

    generation_reset = False
    reset_reason = ""
    if state:
        reset_reason = detect_store_generation_reset(
            scan,
            state,
            cursor_rowid=cursor_rowid,
            store_inode=store_inode,
            store_birthtime=store_birthtime,
        )
    if reset_reason:
        # AUTOINCREMENT rowid는 같은 store generation 안에서 후퇴하지 않는다.
        # 후퇴·file 교체는 export/import·restore·rebuild를 뜻하므로 cursor만 새
        # generation으로 되돌린다. content-derived stable key는 generation을 넘어
        # 유지하고, physical rowid fallback은 폐기한다.
        # reset 전이는 scan보다 먼저 하나의 durable transaction으로 commit한다.
        # scan failure/crash가 reset 결정을 지우면 fail-closed full scan 기회가
        # 영구히 사라지므로, commit-first 순서가 아니면 안 된다.
        generation += 1
        generation_reset = True
        cursor_rowid = 0
        migration_action = f"generation_reset:{reset_reason}"
        outcome["generation_reset_count"] += 1
        scan_idle_count = 0
        scan_skip_remaining = 0
        if not dry_run:
            cursor_store.commit_generation_reset(
                scan.profile,
                scan.session_id_hash,
                generation=generation,
                migration_action=migration_action,
                now=now_iso,
                store_inode=store_inode,
                store_birthtime=store_birthtime,
            )

    if state is None:
        if adopt_current:
            outcome["adopt_current_count"] += _adopt_current_session(
                scan,
                cursor_store,
                generation=generation,
                action="adopt_current",
                now_iso=now_iso,
                store_inode=store_inode,
                store_birthtime=store_birthtime,
                dry_run=dry_run,
            )
            return outcome
        outcome["migration_backfill_count"] += 1
        migration_action = "backfill_migration"

    existing_keys = cursor_store.shipped_keys(scan.profile, scan.session_id_hash)
    if generation_reset:
        existing_keys = {key for key in existing_keys if key.startswith(stable_key_prefixes())}
    session_coverage = [
        (start, end, kind)
        for start, end, window_generation, kind in inflight_coverage.get((scan.profile, scan.session_id_hash), [])
        if int(window_generation) == generation
    ]
    session_inflight = [(start, end) for start, end, _kind in session_coverage]
    key_count, max_shipped_rowid = cursor_store.shipped_stats(scan.profile, scan.session_id_hash)
    signature = _scan_signature(
        scan,
        generation=generation,
        key_count=key_count,
        max_shipped_rowid=max_shipped_rowid,
        session_inflight=session_inflight,
        max_range_bytes=max_range_bytes,
        max_transcript_bytes=max_transcript_bytes,
    )

    # scan backoff: 입력이 정적이면 상세 metadata scan을 geometric하게 드물게 돌린다.
    # drain 장기 중단으로 hole이 생겨도 매 run hole부터 tail을 재scan하지 않는다.
    # 새 row(max_rowid), delivery(key 통계), in-flight 변화, cap 변경은 모두 signature를
    # 바꾸므로 즉시 scan이 재개된다. reset 직후에는 항상 scan한다.
    stored_signature = str(state.get("scan_signature") or "") if state else ""
    scan_skipped = False
    plan = None
    if (
        state
        and not generation_reset
        and scan_skip_remaining > 0
        and stored_signature
        and stored_signature == signature
    ):
        scan_skipped = True
        scan_skip_remaining -= 1
        outcome["scan_backoff_skipped_count"] = 1
    elif scan.max_rowid > cursor_rowid:
        outcome["sessions_due"] = 1
        try:
            with closing(readonly_wal_connection(scan.store_path)) as conn:
                conn.row_factory = sqlite3.Row
                # enqueue 예산(max_captures)이 0이어도 planning cap은 최소 1로 둔다.
                # 예산 0 scan은 capture 판정 자체가 불가능한데, max_segments=0이면
                # segment가 구조적으로 닫히지 않아 rows만 scan되고 plan.segments가
                # 비어 idle backoff가 오발화한다. backlog가 큰 정상 운영에서는 매 run
                # 예산이 소진되므로, 예산 소진을 근거로 한 idle-marking은 수렴을 멈춘다.
                # cap=1이면 scan은 첫 window 경계까지만 읽고 capture-worthy 존재 여부라는
                # 정확한 신호만 얻는다 — enqueue는 여전히 예산으로 제한된다.
                plan = plan_capture_segments(
                    conn,
                    scan.session_id,
                    after_rowid=cursor_rowid,
                    shipped_keys=existing_keys,
                    coverage_intervals=session_coverage,
                    max_range_bytes=max_range_bytes,
                    max_segments=max(max_captures, 1),
                    max_rowid=scan.max_rowid,
                    max_transcript_bytes=max_transcript_bytes,
                )
        except (OSError, sqlite3.Error, ValueError):
            outcome["error_class"] = "source_unreadable"
            return outcome

        outcome["rows_scanned"] = plan.rows_scanned
        outcome["duplicate_rows_skipped"] = plan.duplicate_rows
        outcome["inflight_rows_skipped"] = plan.inflight_rows
        outcome["deadletter_rows_skipped"] = plan.deadletter_rows
        outcome["acked_coverage_rows_skipped"] = plan.acked_coverage_rows
        outcome["oversized_rows_skipped"] = plan.oversized_rows
        if plan.oversized_rows:
            outcome["error_class"] = outcome["error_class"] or "transcript_bytes_exceeded"
        if plan.rows_scanned > 0 and not plan.segments and plan.advanced_cursor_rowid <= cursor_rowid:
            # 진전이 없는 정적 scan이었다. geometric backoff로 다음 상세 scan을 늦춘다.
            scan_idle_count += 1
            scan_skip_remaining = min(2 ** scan_idle_count, 16) - 1
        else:
            scan_idle_count = 0
            scan_skip_remaining = 0
    elif scan.max_rowid <= cursor_rowid:
        # settled 상태다. 상세 scan 비용이 아예 없으므로 backoff 카운터만 정리한다.
        scan_idle_count = 0
        scan_skip_remaining = 0

    if not dry_run and plan is not None:
        for rowid, key, cost in plan.oversized_row_details:
            cursor_store.park_row(
                scan.profile,
                scan.session_id_hash,
                generation=generation,
                rowid=rowid,
                message_key=key,
                estimated_bytes=cost,
                error_class="transcript_bytes_exceeded",
                now=now_iso,
            )

    advanced_cursor = plan.advanced_cursor_rowid if plan is not None else cursor_rowid
    if not dry_run:
        # session row는 scan 때마다 갱신한다. cursor는 generation 안에서 MAX upsert로만
        # 움직여 후퇴하지 않고, file identity/generation은 delivery와 무관하게 최신을
        # 유지해야 reset 검출과 in-flight generation filtering이 반복 오작동하지 않는다.
        cursor_store.mark_cursor(
            scan.profile,
            scan.session_id_hash,
            cursor_rowid=advanced_cursor,
            generation=generation,
            migration_action=migration_action,
            now=now_iso,
            store_inode=store_inode,
            store_birthtime=store_birthtime,
            scan_idle_count=scan_idle_count,
            scan_skip_remaining=scan_skip_remaining,
            scan_signature=signature,
        )

    captures_used = 0
    if plan is not None:
        for segment in plan.segments:
            if captures_used >= max_captures:
                break
            before = int(outcome["captures_enqueued"]) + int(outcome["captures_would_enqueue"])
            _enqueue_segment_capture(
                scan,
                segment,
                generation=generation,
                spool=spool,
                spool_root=spool_root,
                pending_budget=pending_budget,
                dry_run=dry_run,
                now_iso=now_iso,
                outcome=outcome,
            )
            after = int(outcome["captures_enqueued"]) + int(outcome["captures_would_enqueue"])
            if after > before:
                captures_used += 1
            if outcome.get("circuit_open") or outcome.get("error_class") in {
                "capture_normalize_failed",
                "delivery_state_unavailable",
            }:
                break

    # tombstone 재평가는 상세 scan과 무관하게 매 run 실행한다. point query만 쓴다.
    _evaluate_parked_rows(
        scan,
        cursor_store=cursor_store,
        generation=generation,
        shipped_keys=existing_keys,
        session_inflight=session_inflight,
        max_transcript_bytes=max_transcript_bytes,
        remaining_captures=max(0, max_captures - captures_used),
        spool=spool,
        spool_root=spool_root,
        pending_budget=pending_budget,
        dry_run=dry_run,
        now_iso=now_iso,
        outcome=outcome,
    )
    return outcome


def _adopt_current_session(
    scan: HermesSessionScan,
    cursor_store: HermesIncrementalCursorStore,
    *,
    generation: int,
    action: str,
    now_iso: str,
    store_inode: int,
    store_birthtime: float,
    dry_run: bool,
) -> int:
    if dry_run:
        return 1
    try:
        with closing(readonly_wal_connection(scan.store_path)) as conn:
            conn.row_factory = sqlite3.Row
            for rows in iter_message_metadata_batches(
                conn,
                scan.session_id,
                after_rowid=0,
                include_size=False,
                max_rowid=scan.max_rowid,
            ):
                cursor_store.adopt_rows(
                    scan.profile,
                    scan.session_id_hash,
                    rows,
                    generation=generation,
                    migration_action=action,
                    now=now_iso,
                )
    except (OSError, sqlite3.Error, ValueError):
        return 0
    cursor_store.mark_cursor(
        scan.profile,
        scan.session_id_hash,
        cursor_rowid=scan.max_rowid,
        generation=generation,
        migration_action=action,
        now=now_iso,
        store_inode=store_inode,
        store_birthtime=store_birthtime,
    )
    return 1


def store_file_identity(path: Path) -> tuple[int, float]:
    """store file의 inode/birthtime 쌍. 교체형 rebuild를 검출하는 1차 신호다."""
    stat = path.stat()
    return int(stat.st_ino), float(getattr(stat, "st_birthtime", 0.0) or 0.0)


def detect_store_generation_reset(
    scan: HermesSessionScan,
    state: dict,
    *,
    cursor_rowid: int,
    store_inode: int,
    store_birthtime: float,
) -> str:
    """generation reset 사유를 돌려준다. 없으면 빈 문자열.

    detection은 구조적 신호인 file identity 교체와 `MAX(rowid)` 후퇴뿐이다.
    둘 다 본문 read가 없는 metadata 비교라 비용이 0에 수렴한다. file identity와
    rowid 순서를 모두 보존하는 in-place content mutation은 client-side에서 원리상
    검출할 수 없으므로 bounded detection residual risk로 문서화하고, upstream이
    durable store generation token을 제공하면 그것으로 대체한다.
    """
    stored_inode = int(state.get("store_inode") or 0)
    stored_birthtime = float(state.get("store_birthtime") or 0.0)
    if stored_inode and store_inode and stored_inode != store_inode:
        return "store_file_replaced"
    if stored_birthtime and store_birthtime and stored_birthtime != store_birthtime:
        return "store_file_replaced"
    if scan.max_rowid < cursor_rowid:
        return "rowid_regression"
    return ""


def read_message_identity_at_rowid(conn: sqlite3.Connection, session_id: str, rowid: int) -> tuple[str, int] | None:
    """한 rowid의 (logical key, scan과 같은 추정 byte cost)를 읽는다. row가 없으면 None.

    추정치는 scan의 `content length + role length + 128`과 정확히 같은 식이어야
    tombstone 재평가와 scan-time 제외 판정이 어긋나지 않는다.
    """
    columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(messages)")}
    if "session_id" not in columns:
        raise ValueError("source_unreadable")
    display_sql = "display_identity" if "display_identity" in columns else "NULL"
    length_sql = "length(CAST(coalesce(content, '') AS BLOB))" if "content" in columns else "0"
    role_sql = "length(CAST(coalesce(role, '') AS BLOB))" if "role" in columns else "0"
    row = conn.execute(
        f"SELECT rowid AS rowid, {display_sql} AS display_identity, "
        f"{length_sql} + {role_sql} + 128 AS estimated_cost "
        "FROM messages WHERE session_id = ? AND rowid = ?",
        (session_id, int(rowid)),
    ).fetchone()
    if row is None:
        return None
    return logical_message_key(row), int(row["estimated_cost"] or 0)


def scan_inflight_capture_windows(spool_root: Path | str) -> dict[tuple[str, str], list[tuple[int, int, int, str]]]:
    """spool 전체(pending/processing/quarantine/acked)의 hermes incremental window를 rowid 범위로 모은다.

    각 interval은 상태 태그를 단다. ``inflight``(pending/processing)는 delivery가
    실제로 진행 중인 row, ``deadletter``(quarantine)는 operator 개입이나 clone 치유가
    필요한 영구 hole 후보, ``acked``는 delivery가 확인된 row다. 세 상태 모두 scan
    재계획에서는 제외되지만 optimistic key 억제는 inflight에만 적용된다
    (plan_capture_segments 참조). deadletter를 재계획에서 제외하는 이유는
    deterministic window를 매 run 재생성해봤자 같은 충돌만 반복하기 때문이다.
    recovery 경로는 operator requeue/entry 삭제/cap 상향, 또는 compression clone이
    새 rowid로 나타나 같은 content key가 ledger에 기록되는 자연 치유다.

    acked도 coverage다. ledger-before-ack invariant 아래서 acked row는 ledger에 있어
    어차피 shipped로 분류되지만, cursor state 유실 같은 외부 손상에서는 ledger가 비어
    있을 수 있다. 그때 acked window를 scan이 계속 재계획하면 collision만 영구히
    반복되는 scan amplification이 된다. acked row는 delivery가 이미 확인된 row이므로
    제외해도 loss가 아니며, acked entry가 retention/operator 정리로 사라지면
    signature가 바뀌어 자연스럽게 재capture되고 server-side idempotency가 흡수한다.
    """
    root = Path(spool_root)
    coverage: dict[tuple[str, str], list[tuple[int, int, int, str]]] = {}
    kinds = {
        "pending": "inflight",
        "processing": "inflight",
        "quarantine": "deadletter",
        "acked": "acked",
    }
    for subdir in ("pending", "processing", "quarantine", "acked"):
        directory = root / subdir
        if directory.is_symlink() or not directory.is_dir():
            continue
        try:
            entries = sorted(directory.glob("*.json"))
        except OSError:
            continue
        for path in entries:
            if path.is_symlink():
                continue
            try:
                request = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(request, dict) or str(request.get("provider") or "") != "hermes":
                continue
            window = request.get("capture_window")
            if not isinstance(window, dict):
                continue
            try:
                start = int(window["rowid_start"])
                end = int(window["rowid_end"])
                generation = int(window["storage_generation"])
            except (KeyError, TypeError, ValueError):
                continue
            profile = str(request.get("hermes_profile") or "")
            session_id_hash = str(request.get("session_id_hash") or "")
            if not profile or not session_id_hash:
                continue
            coverage.setdefault((profile, session_id_hash), []).append((start, end, generation, kinds[subdir]))
    return coverage


def _capture_payload_for_scan(scan: HermesSessionScan, window: dict, *, now_iso: str) -> dict:
    payload = {
        "hook_event_name": "Stop",
        "session_id": scan.session_id,
        "hermes_profile": scan.profile,
        "transcript_path": str(scan.store_path),
        "observed_at": now_iso,
        "capture_window": window,
    }
    if scan.git_repo_root:
        payload["workspacePaths"] = [scan.git_repo_root]
    if scan.cwd:
        payload["cwd"] = scan.cwd
    return payload


def _store_activity_mtime(path: Path) -> float:
    """WAL companion까지 포함한 store activity timestamp를 반환한다.

    WAL mode에서는 main db 파일이 checkpoint까지 오래 갱신되지 않을 수 있으므로
    main 파일만 보면 쓰기 직후인데도 idle로 오인한다. 읽기 전용 판단이므로 companion
    파일의 metadata만 보고, 없으면 main mtime을 사용한다.
    """
    mtimes = [path.stat().st_mtime]
    for suffix in ("-wal", "-shm"):
        companion = Path(str(path) + suffix)
        try:
            if companion.is_file() and not companion.is_symlink():
                mtimes.append(companion.stat().st_mtime)
        except OSError:
            continue
    return max(mtimes)


def scan_hermes_store_sessions(store) -> list[HermesSessionScan]:
    with closing(readonly_wal_connection(store.path)) as conn:
        conn.row_factory = sqlite3.Row
        session_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(sessions)")}
        message_columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(messages)")}
        if "id" not in session_columns or "session_id" not in message_columns:
            raise ValueError("source_unreadable")
        select_parts = ["s.id AS scan_session_id"]
        for column in ("message_count", "cwd", "git_repo_root"):
            if column in session_columns:
                select_parts.append(f"s.{column} AS {column}")
            else:
                select_parts.append(f"NULL AS {column}")
        rows = conn.execute(
            "SELECT " + ", ".join(select_parts) + " FROM sessions s"
        ).fetchall()
        scans = []
        for row in rows:
            session_id = str(row["scan_session_id"] or "")
            if not session_id:
                continue
            # 세션 inventory는 매 run 실행되므로 messages 본문 페이지를 함께 scan하는
            # JOIN aggregate를 쓰지 않는다. session_id,rowid index가 있으면 이 MAX는
            # covering index만 읽고, 본문이 있는 table page는 열지 않는다.
            max_row = conn.execute(
                "SELECT MAX(rowid) AS max_rowid FROM messages WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if max_row is None or max_row["max_rowid"] is None:
                continue
            # normalize의 session_id_hash와 반드시 같은 값이어야 한다. drain이
            # request의 session_id_hash로 ledger에 쓰고 reconcile이 같은 key로
            # scan하므로, seed 계산은 shared helper 하나로만 유지한다.
            session_id_hash = "sha256:" + hashlib.sha256(
                hermes_session_hash_seed(session_id, store.profile).encode("utf-8")
            ).hexdigest()
            scans.append(
                HermesSessionScan(
                    profile=store.profile,
                    store_path=store.path,
                    session_id=session_id,
                    session_id_hash=session_id_hash,
                    max_rowid=int(max_row["max_rowid"]),
                    message_count=_optional_int(row["message_count"]),
                    cwd=str(row["cwd"] or ""),
                    git_repo_root=str(row["git_repo_root"] or ""),
                )
            )
    scans.sort(key=lambda item: item.max_rowid, reverse=True)
    return scans


def iter_message_metadata_batches(
    conn: sqlite3.Connection,
    session_id: str,
    *,
    after_rowid: int,
    batch_size: int = _METADATA_BATCH_ROWS,
    include_size: bool = True,
    max_rowid: int | None = None,
) -> Iterator[list[sqlite3.Row]]:
    columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(messages)")}
    if "content" not in columns or "session_id" not in columns:
        raise ValueError("source_unreadable")
    display_identity_sql = "display_identity" if "display_identity" in columns else "NULL"
    role_sql = "length(CAST(coalesce(role, '') AS BLOB))" if "role" in columns else "0"
    size_sql = (
        "length(CAST(coalesce(content, '') AS BLOB)) + " + role_sql + " + 128"
        if include_size
        else "0"
    )
    upper_clause = " AND rowid <= ?" if max_rowid is not None else ""
    sql = (
        f"SELECT rowid AS rowid, "
        f"{display_identity_sql} AS display_identity, {size_sql} AS estimated_bytes "
        "FROM messages WHERE session_id = ? AND rowid > ?"
        f"{upper_clause} ORDER BY rowid LIMIT ?"
    )
    cursor = int(after_rowid)
    while True:
        params: list[object] = [session_id, cursor]
        if max_rowid is not None:
            params.append(int(max_rowid))
        params.append(int(batch_size))
        rows = conn.execute(sql, params).fetchall()
        if not rows:
            return
        yield rows
        cursor = int(rows[-1]["rowid"])


def new_segment(row: sqlite3.Row, key: str) -> CaptureSegmentPlan:
    rowid = int(row["rowid"])
    cost = max(1, int(row["estimated_bytes"] or 0))
    return CaptureSegmentPlan(
        start_rowid=rowid,
        end_rowid=rowid,
        row_count=1,
        estimated_transcript_bytes=cost,
        skip_rowids=[],
        message_keys=[key],
        message_rowids=[rowid],
    )


def append_segment_row(segment: CaptureSegmentPlan, row: sqlite3.Row, key: str) -> None:
    rowid = int(row["rowid"])
    segment.end_rowid = rowid
    segment.row_count += 1
    segment.estimated_transcript_bytes += max(1, int(row["estimated_bytes"] or 0))
    segment.message_keys.append(key)
    segment.message_rowids.append(rowid)


def finish_segment(segment: CaptureSegmentPlan) -> CaptureSegmentPlan:
    segment.skip_rowids = sorted(
        rowid for rowid in segment.skip_rowids if segment.start_rowid <= rowid <= segment.end_rowid
    )
    return segment


def plan_capture_segments(
    conn: sqlite3.Connection,
    session_id: str,
    *,
    after_rowid: int,
    shipped_keys: set[str],
    coverage_intervals: list[tuple[int, int, str]],
    max_range_bytes: int,
    max_segments: int,
    max_rowid: int | None = None,
    max_transcript_bytes: int | None = None,
) -> SegmentPlanResult:
    """scan row를 durable/covered/unplanned로 나눠 cursor 진행과 window 계획을 동시에 세운다.

    cursor는 scan 순서(rowid 순)에서 연속으로 durably shipped인 row까지만 진행한다.
    coverage 안의 row는 새 window에 포함하지 않지만, optimistic key 억제(clone dedupe)는
    ``inflight``(pending/processing) 상태에만 적용한다. inflight는 delivery가 실제로
    진행 중이라는 전제가 성립하는 유일한 상태다. ``deadletter``(quarantine) row의 key를
    억제하면 compression clone까지 duplicate로 영구 skip돼, clone capture → ledger 기록 →
    cursor 통과로 이어지는 자연 치유 경로가 막힌다. deadletter와 acked coverage row는
    억제하지 않으므로 clone이 새 rowid로 나타나면 정상 capture되고, content-scoped ledger
    key 덕분에 원본 row 지점도 cursor가 통과한다. 억제가 없어도 이중 capture는 아니다 —
    원본 row는 delivery된 적이 없으므로 clone의 1회 배송이 정확한 결과다.

    단일 row 추정치가 transcript cap을 넘으면 어떤 window로도 drain을 통과할 수 없으므로
    scan 시점에 제외한다. quarantine 재생성 누적을 막는 bounded degradation이며, row는
    여전히 scan coverage 안에 남아 매 run count로 보고되고 cap을 올리면 자연스럽게
    capture가 재개된다.
    """
    seen_keys = set(shipped_keys)
    intervals = sorted((int(start), int(end), str(kind)) for start, end, kind in coverage_intervals)
    interval_index = 0
    segments: list[CaptureSegmentPlan] = []
    current: CaptureSegmentPlan | None = None
    rows_scanned = duplicate_rows = inflight_rows = deadletter_rows = acked_coverage_rows = oversized_rows = 0
    oversized_row_details: list[tuple[int, str, int]] = []
    highest = int(after_rowid)
    cursor_advance = int(after_rowid)
    blocked = False
    stop = False

    def close_current() -> None:
        nonlocal current
        if current is not None:
            segments.append(finish_segment(current))
            current = None

    for batch in iter_message_metadata_batches(conn, session_id, after_rowid=after_rowid, max_rowid=max_rowid):
        for row in batch:
            rowid = int(row["rowid"])
            highest = rowid
            rows_scanned += 1
            key = logical_message_key(row)
            cost = max(1, int(row["estimated_bytes"] or 0))
            is_oversized = max_transcript_bytes is not None and cost > int(max_transcript_bytes)
            if not blocked:
                if key in shipped_keys:
                    # drain이 durable delivery를 기록한 row만 cursor를 넘긴다.
                    cursor_advance = rowid
                    continue
                if is_oversized:
                    # cap을 영구히 통과할 수 없는 row는 명시적 parked(tombstone)로 기록되고
                    # cursor는 그 지점을 지나간다. silent skip이 아니다. reconcile이 매 run
                    # cap 상향/row 소실/대체 delivery를 재평가해 tombstone lifecycle을 관리한다.
                    cursor_advance = rowid
                else:
                    blocked = True
            if key in seen_keys:
                duplicate_rows += 1
                if current is not None:
                    if len(current.skip_rowids) >= MAX_SKIP_ROWIDS:
                        # compression churn이 큰 세션에서 skip list가 bounded를 넘으면
                        # window를 여기서 닫아 degrade한다. reconcile 전체가 죽지 않는다.
                        close_current()
                    else:
                        current.skip_rowids.append(rowid)
                continue
            while interval_index < len(intervals) and intervals[interval_index][1] < rowid:
                interval_index += 1
            if (
                interval_index < len(intervals)
                and intervals[interval_index][0] <= rowid <= intervals[interval_index][1]
            ):
                interval_kind = intervals[interval_index][2]
                # coverage row는 어떤 window 범위에도 끼면 안 된다. 여기서 segment를
                # 닫지 않으면 fresh-coverage-fresh 배열에서 window의 rowid 범위가
                # coverage row를 가로질러 뻗는다. skip_rowids에도 없으므로 drain이
                # 범위 내 전체를 읽어 selection이 pin과 어긋나 capture_window_mismatch로
                # deterministic quarantine된다 — deadletter 부분 삭제나 acked retention
                # 정리 같은 문서화된 회복 경로가 정확히 이 배열을 만든다. 경계에서 닫으면
                # window는 항상 fresh row의 연속 run이다.
                close_current()
                if interval_kind == "inflight":
                    inflight_rows += 1
                    # in-flight original이 곧 delivered된다는 optimistic 전제로만 clone
                    # dedupe를 유지한다. delivery가 terminal failure로 끝나면 window는
                    # quarantine으로 이동해 이 억제가 풀리고, clone 치유나 operator
                    # requeue가 회복을 결정한다.
                    seen_keys.add(key)
                elif interval_kind == "deadletter":
                    deadletter_rows += 1
                else:
                    acked_coverage_rows += 1
                continue
            seen_keys.add(key)
            if is_oversized:
                oversized_rows += 1
                oversized_row_details.append((rowid, key, cost))
                # 뒤 window 범위 안에 섞이면 drain이 본문을 읽지 않도록 skip에도 기록한다.
                if current is not None:
                    if len(current.skip_rowids) >= MAX_SKIP_ROWIDS:
                        close_current()
                    else:
                        current.skip_rowids.append(rowid)
                continue
            if current is not None and current.estimated_transcript_bytes + cost > max_range_bytes:
                close_current()
                if len(segments) >= max_segments:
                    stop = True
                    break
            if current is None:
                current = new_segment(row, key)
            else:
                append_segment_row(current, row, key)
        if stop:
            break
    if current is not None and len(segments) < max_segments:
        close_current()
    return SegmentPlanResult(
        segments=[segment for segment in segments if segment.row_count > 0],
        rows_scanned=rows_scanned,
        duplicate_rows=duplicate_rows,
        inflight_rows=inflight_rows,
        deadletter_rows=deadletter_rows,
        acked_coverage_rows=acked_coverage_rows,
        oversized_rows=oversized_rows,
        oversized_row_details=oversized_row_details,
        highest_scanned_rowid=highest,
        advanced_cursor_rowid=cursor_advance,
    )


def inspect_pending_backlog(spool_root: Path | str, *, unknown_legacy_estimate: int) -> dict[str, int]:
    root = Path(spool_root)
    disk_bytes = 0
    for relative in ("pending", "processing", "outbox"):
        disk_bytes += directory_file_bytes(root / relative)
    estimated = 0
    for subdir in ("pending", "processing"):
        directory = root / subdir
        if directory.is_symlink() or not directory.is_dir():
            continue
        try:
            entries = sorted(directory.glob("*.json"))
        except OSError:
            continue
        for path in entries:
            if path.is_symlink():
                continue
            try:
                request = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                estimated += int(unknown_legacy_estimate)
                continue
            estimated += estimate_request_bytes(request, unknown_legacy_estimate=int(unknown_legacy_estimate))
    return {
        "pending_backlog_bytes": max(disk_bytes, estimated),
        "pending_backlog_disk_bytes": disk_bytes,
        "pending_backlog_estimated_bytes": estimated,
    }


def estimate_request_bytes(request: dict, *, unknown_legacy_estimate: int) -> int:
    if not isinstance(request, dict):
        return int(unknown_legacy_estimate)
    window = request.get("capture_window")
    if isinstance(window, dict):
        estimated = window.get("estimated_transcript_bytes")
        if isinstance(estimated, int) and not isinstance(estimated, bool) and estimated >= 0:
            return int(estimated)
    delivery = request.get("delivery")
    if isinstance(delivery, dict):
        snapshot_bytes = delivery.get("snapshot_bytes")
        if isinstance(snapshot_bytes, int) and not isinstance(snapshot_bytes, bool) and snapshot_bytes >= 0:
            return int(snapshot_bytes)
    return int(unknown_legacy_estimate)


def directory_file_bytes(directory: Path) -> int:
    if directory.is_symlink() or not directory.is_dir():
        return 0
    total = 0
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                try:
                    if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                        continue
                    total += int(entry.stat(follow_symlinks=False).st_size)
                except OSError:
                    continue
    except OSError:
        return 0
    return total


def _optional_int(value) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@contextmanager
def _null_context(value):
    yield value


@contextmanager
def _reconcile_lock(spool_root: Path):
    state_dir = Path(spool_root) / "state"
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(state_dir, 0o700)
    lock_path = state_dir / CURSOR_LOCK_FILENAME
    open_flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(lock_path, open_flags, 0o600)
    except OSError:
        yield False
        return
    acquired = False
    try:
        os.fchmod(fd, 0o600)
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except OSError:
                acquired = False
        else:
            acquired = True
        yield acquired
    finally:
        try:
            if acquired and fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
