"""Hermes profile store를 rowid cursor 기반으로 증분 capture하는 reconciler.

이 모듈은 locator-only boundary를 유지한다. scan 단계에서는 rowid, 길이,
display_identity/message_uid 같은 메타데이터만 읽고 본문은 spool request에 싣지
않는다. 본문은 기존과 동일하게 drain 시점 read-only adapter가 redaction 후 전송한다.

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
DEFAULT_MAX_CAPTURES = 25
DEFAULT_MAX_RANGE_BYTES = 4 * 1024 * 1024
DEFAULT_MAX_PENDING_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_TRANSCRIPT_BYTES = 32 * 1024 * 1024
SPOT_CHECK_SAMPLE_COUNT = 8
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
    oversized_rows: int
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
        "oversized_rows_skipped": 0,
        "acked_delivery_adopted_count": 0,
        "quarantine_collision_count": 0,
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
                    report["profiles_skipped_debounce"] += 1
                    continue
                report["profiles_scanned"] += 1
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
                        "oversized_rows_skipped",
                        "acked_delivery_adopted_count",
                        "quarantine_collision_count",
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
        "oversized_rows_skipped": 0,
        "acked_delivery_adopted_count": 0,
        "quarantine_collision_count": 0,
        "circuit_open": False,
        "error_class": "",
    }
    if scan.max_rowid <= 0:
        return outcome

    state = cursor_store.session_state(scan.profile, scan.session_id_hash)
    generation = int(state.get("storage_generation") or 1) if state else 1
    cursor_rowid = int(state.get("cursor_rowid") or 0) if state else 0
    migration_action = str(state.get("migration_action") or "") if state else ""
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
            cursor_store=cursor_store,
            cursor_rowid=cursor_rowid,
            store_inode=store_inode,
            store_birthtime=store_birthtime,
        )
    if reset_reason:
        # AUTOINCREMENT rowid는 같은 store generation 안에서 후퇴하지 않는다.
        # 후퇴·file 교체·boundary key 불일치는 export/import·repair·교체를 뜻하므로
        # cursor만 새 generation으로 되돌린다. content-derived stable key(display/uid)는
        # generation을 넘어 유지하고, physical rowid fallback은 폐기한다.
        generation += 1
        generation_reset = True
        cursor_rowid = 0
        migration_action = f"generation_reset:{reset_reason}"
        outcome["generation_reset_count"] += 1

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

    if scan.max_rowid <= cursor_rowid:
        return outcome
    outcome["sessions_due"] = 1

    existing_keys = cursor_store.shipped_keys(scan.profile, scan.session_id_hash)
    if generation_reset:
        existing_keys = {key for key in existing_keys if key.startswith(stable_key_prefixes())}
    session_inflight = [
        (start, end)
        for start, end, window_generation in inflight_coverage.get((scan.profile, scan.session_id_hash), [])
        if int(window_generation) == generation
    ]
    try:
        with closing(readonly_wal_connection(scan.store_path)) as conn:
            conn.row_factory = sqlite3.Row
            plan = plan_capture_segments(
                conn,
                scan.session_id,
                after_rowid=cursor_rowid,
                shipped_keys=existing_keys,
                inflight_intervals=session_inflight,
                max_range_bytes=max_range_bytes,
                max_segments=max_captures,
                max_rowid=scan.max_rowid,
                max_transcript_bytes=max_transcript_bytes,
            )
    except (OSError, sqlite3.Error, ValueError):
        outcome["error_class"] = "source_unreadable"
        return outcome

    outcome["rows_scanned"] = plan.rows_scanned
    outcome["duplicate_rows_skipped"] = plan.duplicate_rows
    outcome["inflight_rows_skipped"] = plan.inflight_rows
    outcome["oversized_rows_skipped"] = plan.oversized_rows
    if plan.oversized_rows:
        outcome["error_class"] = outcome["error_class"] or "transcript_bytes_exceeded"

    if not dry_run:
        # session row는 scan 때마다 갱신한다. cursor는 generation 안에서 MAX upsert로만
        # 움직여 후퇴하지 않고, file identity/generation은 delivery와 무관하게 최신을
        # 유지해야 reset 검출과 in-flight generation filtering이 반복 오작동하지 않는다.
        cursor_store.mark_cursor(
            scan.profile,
            scan.session_id_hash,
            cursor_rowid=plan.advanced_cursor_rowid,
            generation=generation,
            migration_action=migration_action,
            now=now_iso,
            store_inode=store_inode,
            store_birthtime=store_birthtime,
        )
    if max_captures <= 0 and plan.segments:
        return outcome

    for segment in plan.segments:
        if not pending_budget.try_reserve(segment.estimated_transcript_bytes):
            outcome["circuit_open"] = True
            break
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
            outcome["error_class"] = "capture_normalize_failed"
            break
        outcome["capture_bytes_estimated"] += int(segment.estimated_transcript_bytes)
        if dry_run:
            outcome["captures_would_enqueue"] += 1
            continue
        if spool is None:  # pragma: no cover - non-dry-run은 항상 spool을 만든다
            outcome["error_class"] = "delivery_state_unavailable"
            break
        try:
            enqueue_path = spool.enqueue(request)
        except (OSError, ValueError):
            outcome["error_class"] = "delivery_state_unavailable"
            break
        location = enqueue_path.parent.name
        if location == "quarantine":
            # 동일 deterministic request가 quarantine에 있다는 것은 이 window가
            # terminal failure로 dead-letter됐다는 뜻이다. cursor가 앞으로 가지 않으므로
            # row는 사라지지 않지만, 같은 shape의 재시도는 계속 충돌한다. 나머지
            # segment는 계속 진행해 poison row 뒤의 새 row는 capture를 멈추지 않는다.
            outcome["quarantine_collision_count"] += 1
            outcome["error_class"] = outcome["error_class"] or "capture_preexisting_quarantine"
            continue
        if location == "acked":
            # 동일 request id = 동일 selection digest = 동일 key selection이다.
            # drain crash 등으로 ledger 기록이 유실됐어도 acked라는 delivery 증명이
            # 있으므로 key를 여기서 입양해 scan이 수렴한다.
            cursor_store.record_window_delivery(
                scan.profile,
                scan.session_id_hash,
                list(zip(segment.message_keys, segment.message_rowids, strict=True)),
                generation=generation,
                now=now_iso,
            )
            outcome["acked_delivery_adopted_count"] += 1
            continue
        outcome["captures_enqueued"] += 1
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
    cursor_store: HermesIncrementalCursorStore,
    cursor_rowid: int,
    store_inode: int,
    store_birthtime: float,
) -> str:
    """generation reset 사유를 돌려준다. 없으면 빈 문자열.

    `MAX(rowid)` 후퇴 하나에만 의존하면 restore 후 append로 max가 회복되거나
    낮은 rowid만 복원되는 repair 경로를 놓친다. 그래서 file identity 교체와
    boundary key spot-check을 함께 본다. stable key가 content-derived라는 점 때문에
    false positive은 rescan 비용만 내고, false negative만이 실제 collision 위험이다.
    """
    stored_inode = int(state.get("store_inode") or 0)
    stored_birthtime = float(state.get("store_birthtime") or 0.0)
    if stored_inode and store_inode and stored_inode != store_inode:
        return "store_file_replaced"
    if stored_birthtime and store_birthtime and stored_birthtime != store_birthtime:
        return "store_file_replaced"
    if scan.max_rowid < cursor_rowid:
        return "rowid_regression"
    samples = cursor_store.shipped_key_samples(
        scan.profile,
        scan.session_id_hash,
        generation=int(state.get("storage_generation") or 1),
        limit=SPOT_CHECK_SAMPLE_COUNT,
    )
    if not samples:
        return ""
    try:
        with closing(readonly_wal_connection(scan.store_path)) as conn:
            conn.row_factory = sqlite3.Row
            checked = mismatched = 0
            for rowid, expected_key in samples:
                key = read_message_key_at_rowid(conn, scan.session_id, rowid)
                checked += 1
                if key != expected_key:
                    mismatched += 1
    except (OSError, sqlite3.Error, ValueError):
        return ""
    # in-place rewrite는 active row의 display_identity를 바꿀 수 있으므로 한두 개의
    # 불일치는 rewrite noise일 수 있다. 과반수 불일치나 row 소실만 rebuild로 본다.
    if checked and mismatched > checked // 2:
        return "boundary_key_mismatch"
    return ""


def read_message_key_at_rowid(conn: sqlite3.Connection, session_id: str, rowid: int) -> str | None:
    columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(messages)")}
    if "session_id" not in columns:
        raise ValueError("source_unreadable")
    uid_sql = "message_uid" if "message_uid" in columns else "NULL"
    display_sql = "display_identity" if "display_identity" in columns else "NULL"
    row = conn.execute(
        f"SELECT rowid AS rowid, {uid_sql} AS message_uid, {display_sql} AS display_identity "
        "FROM messages WHERE session_id = ? AND rowid = ?",
        (session_id, int(rowid)),
    ).fetchone()
    if row is None:
        return None
    return logical_message_key(row)


def scan_inflight_capture_windows(spool_root: Path | str) -> dict[tuple[str, str], list[tuple[int, int, int]]]:
    """pending/processing의 hermes incremental window를 (profile, session)별 rowid 범위로 모은다.

    in-flight row는 scan 계획에서 제외한다. window는 enqueue 시점에 경계가 고정되므로
    재계획하지 않는 한 shape이 바뀌지 않고, 배송이 끝나면 key dedupe가 이어 받는다.
    acked/quarantine은 in-flight가 아니다. acked는 collision 입양 경로가, quarantine은
    loud collision 경로가 처리한다.
    """
    root = Path(spool_root)
    coverage: dict[tuple[str, str], list[tuple[int, int, int]]] = {}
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
            coverage.setdefault((profile, session_id_hash), []).append((start, end, generation))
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
    uid_sql = "message_uid" if "message_uid" in columns else "NULL"
    display_identity_sql = "display_identity" if "display_identity" in columns else "NULL"
    role_sql = "length(CAST(coalesce(role, '') AS BLOB))" if "role" in columns else "0"
    size_sql = (
        "length(CAST(coalesce(content, '') AS BLOB)) + " + role_sql + " + 128"
        if include_size
        else "0"
    )
    upper_clause = " AND rowid <= ?" if max_rowid is not None else ""
    sql = (
        f"SELECT rowid AS rowid, {uid_sql} AS message_uid, "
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
    inflight_intervals: list[tuple[int, int]],
    max_range_bytes: int,
    max_segments: int,
    max_rowid: int | None = None,
    max_transcript_bytes: int | None = None,
) -> SegmentPlanResult:
    """scan row를 durable/inflight/unplanned로 나눠 cursor 진행과 window 계획을 동시에 세운다.

    cursor는 scan 순서(rowid 순)에서 연속으로 durably shipped인 row까지만 진행한다.
    in-flight row는 optimistic하게 dedupe visibility에 넣어 compression clone이
    새 rowid로 나타나도 이중 capture되지 않게 하지만, 새 window에는 포함하지 않는다.
    단일 row 추정치가 transcript cap을 넘으면 어떤 window로도 drain을 통과할 수 없으므로
    scan 시점에 제외한다. quarantine 재생성 누적을 막는 bounded degradation이며, row는
    여전히 scan coverage 안에 남아 매 run count로 보고되고 cap을 올리면 자연스럽게
    capture가 재개된다.
    """
    seen_keys = set(shipped_keys)
    intervals = sorted((int(start), int(end)) for start, end in inflight_intervals)
    interval_index = 0
    segments: list[CaptureSegmentPlan] = []
    current: CaptureSegmentPlan | None = None
    rows_scanned = duplicate_rows = inflight_rows = oversized_rows = 0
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
            if not blocked:
                if key in shipped_keys:
                    # drain이 durable delivery를 기록한 row만 cursor를 넘긴다.
                    cursor_advance = rowid
                    continue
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
                inflight_rows += 1
                # in-flight original이 곧 delivered된다는 optimistic 전제로 clone dedupe를
                # 유지한다. terminal failure면 다음 scan에서는 key가 없어 재계획된다.
                seen_keys.add(key)
                continue
            seen_keys.add(key)
            cost = max(1, int(row["estimated_bytes"] or 0))
            if max_transcript_bytes is not None and cost > int(max_transcript_bytes):
                oversized_rows += 1
                # oversized row가 뒤 window 범위 안에 섞이면 drain이 본문을 읽어 버리므로
                # 열린 segment가 있으면 skip으로 기록해 읽기에서 제외한다. cursor는 shipped가
                # 아니므로 이 row를 넘지 못해 scan coverage는 유지된다.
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
        oversized_rows=oversized_rows,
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
