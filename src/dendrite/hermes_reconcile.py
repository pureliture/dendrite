"""Hermes profile store를 rowid cursor 기반으로 증분 capture하는 reconciler.

이 모듈은 locator-only boundary를 유지한다. scan 단계에서는 rowid, 길이,
message_uid/display_identity 같은 메타데이터만 읽고 본문은 spool request에 싣지
않는다. 본문은 기존과 동일하게 drain 시점 read-only adapter가 redaction 후 전송한다.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

try:
    import fcntl
except ImportError:  # pragma: no cover - supported runtime is POSIX/macOS
    fcntl = None

from .capture_spool import TranscriptCaptureSpool
from .capture_window import build_hermes_capture_window, selection_digest_for_keys
from .hermes_profiles import discover_hermes_profile_stores, slug_hermes_profile
from .providers.normalize import normalize_provider_capture_request
from .session_project_state import default_hermes_session_project_state_path
from .transcript_source import readonly_wal_connection

RECONCILE_SCHEMA_VERSION = "dendrite_hermes_session_reconcile_result.v1"
CURSOR_DB_FILENAME = "hermes-incremental-cursor.sqlite3"
CURSOR_LOCK_FILENAME = "hermes-incremental-cursor.lock"
CURSOR_USER_VERSION = 1
DEFAULT_DEBOUNCE_SECONDS = 240.0
DEFAULT_MAX_CAPTURES = 25
DEFAULT_MAX_RANGE_BYTES = 4 * 1024 * 1024
DEFAULT_MAX_PENDING_BYTES = 256 * 1024 * 1024
MIGRATION_MODE_HYBRID = "hybrid"
MIGRATION_MODE_FULL_CAPTURE = "full-capture"
MIGRATION_MODE_ADOPT_CURRENT = "adopt-current"
MIGRATION_MODES = frozenset({
    MIGRATION_MODE_HYBRID,
    MIGRATION_MODE_FULL_CAPTURE,
    MIGRATION_MODE_ADOPT_CURRENT,
})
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
    compression_witness: bool | None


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
    highest_scanned_rowid: int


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


class HermesIncrementalCursorStore:
    """spool-private SQLite cursor state. raw session id/path는 저장하지 않는다."""

    def __init__(self, path: Path | str, *, create: bool = True):
        self.path = Path(path)
        self._memory = not create and not self.path.exists()
        if self._memory:
            self.conn = sqlite3.connect(":memory:")
        else:
            self._validate_paths()
            if create:
                self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                os.chmod(self.path.parent, 0o700)
                self.conn = sqlite3.connect(self.path)
            else:
                uri = self.path.resolve().as_uri() + "?mode=ro"
                self.conn = sqlite3.connect(uri, uri=True)
        self.conn.row_factory = sqlite3.Row
        if self._memory or create:
            self._initialize()
        else:
            self._validate_existing_schema()
        if not self._memory and create:
            os.chmod(self.path, 0o600)

    def close(self) -> None:
        self.conn.close()

    def _validate_paths(self) -> None:
        if self.path.is_symlink():
            raise ValueError("cursor state path must not be a symlink")
        if self.path.parent.exists() and self.path.parent.is_symlink():
            raise ValueError("cursor state directory must not be a symlink")

    def _initialize(self) -> None:
        with self.conn:
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS sessions ("
                "profile TEXT NOT NULL, "
                "session_id_hash TEXT NOT NULL, "
                "cursor_rowid INTEGER NOT NULL, "
                "storage_generation INTEGER NOT NULL, "
                "migration_action TEXT NOT NULL DEFAULT '', "
                "last_capture_at TEXT, "
                "updated_at TEXT NOT NULL, "
                "PRIMARY KEY (profile, session_id_hash))"
            )
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS shipped_messages ("
                "profile TEXT NOT NULL, "
                "session_id_hash TEXT NOT NULL, "
                "message_key TEXT NOT NULL, "
                "first_rowid INTEGER NOT NULL, "
                "first_seen_at TEXT NOT NULL, "
                "PRIMARY KEY (profile, session_id_hash, message_key))"
            )
            self.conn.execute(f"PRAGMA user_version = {CURSOR_USER_VERSION}")

    def _validate_existing_schema(self) -> None:
        tables = {
            str(row["name"])
            for row in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        if not {"sessions", "shipped_messages"}.issubset(tables):
            raise ValueError("cursor_state_unreadable")
        version = self.conn.execute("PRAGMA user_version").fetchone()[0]
        if int(version or 0) > CURSOR_USER_VERSION:
            raise ValueError("cursor_state_unsupported")

    def session_state(self, profile: str, session_id_hash: str) -> dict | None:
        row = self.conn.execute(
            "SELECT * FROM sessions WHERE profile = ? AND session_id_hash = ?",
            (profile, session_id_hash),
        ).fetchone()
        if row is None:
            return None
        return {key: row[key] for key in row.keys()}

    def shipped_keys(self, profile: str, session_id_hash: str) -> set[str]:
        rows = self.conn.execute(
            "SELECT message_key FROM shipped_messages WHERE profile = ? AND session_id_hash = ?",
            (profile, session_id_hash),
        ).fetchall()
        return {str(row["message_key"]) for row in rows}

    def adopt_rows(
        self,
        profile: str,
        session_id_hash: str,
        rows: list[sqlite3.Row],
        *,
        generation: int,
        migration_action: str,
        now: str,
    ) -> None:
        with self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO shipped_messages "
                "(profile, session_id_hash, message_key, first_rowid, first_seen_at) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (profile, session_id_hash, logical_message_key(row), int(row["rowid"]), now)
                    for row in rows
                ],
            )
            highest = max((int(row["rowid"]) for row in rows), default=0)
            if highest:
                self._upsert_cursor(
                    profile,
                    session_id_hash,
                    cursor_rowid=highest,
                    generation=generation,
                    migration_action=migration_action,
                    now=now,
                    captured=False,
                )

    def mark_segment(
        self,
        profile: str,
        session_id_hash: str,
        segment: CaptureSegmentPlan,
        *,
        generation: int,
        migration_action: str,
        now: str,
    ) -> None:
        with self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO shipped_messages "
                "(profile, session_id_hash, message_key, first_rowid, first_seen_at) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (profile, session_id_hash, key, first_rowid, now)
                    for key, first_rowid in zip(segment.message_keys, segment.message_rowids, strict=True)
                ],
            )
            self._upsert_cursor(
                profile,
                session_id_hash,
                cursor_rowid=segment.end_rowid,
                generation=generation,
                migration_action=migration_action,
                now=now,
                captured=True,
            )

    def mark_cursor(
        self,
        profile: str,
        session_id_hash: str,
        *,
        cursor_rowid: int,
        generation: int,
        migration_action: str,
        now: str,
    ) -> None:
        with self.conn:
            self._upsert_cursor(
                profile,
                session_id_hash,
                cursor_rowid=cursor_rowid,
                generation=generation,
                migration_action=migration_action,
                now=now,
                captured=False,
            )

    def _upsert_cursor(
        self,
        profile: str,
        session_id_hash: str,
        *,
        cursor_rowid: int,
        generation: int,
        migration_action: str,
        now: str,
        captured: bool,
    ) -> None:
        self.conn.execute(
            "INSERT INTO sessions "
            "(profile, session_id_hash, cursor_rowid, storage_generation, migration_action, last_capture_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(profile, session_id_hash) DO UPDATE SET "
            "cursor_rowid = CASE "
            "WHEN sessions.storage_generation = excluded.storage_generation "
            "THEN MAX(sessions.cursor_rowid, excluded.cursor_rowid) "
            "ELSE excluded.cursor_rowid END, "
            "storage_generation = excluded.storage_generation, "
            "migration_action = CASE "
            "WHEN sessions.migration_action = '' THEN excluded.migration_action "
            "ELSE sessions.migration_action END, "
            "last_capture_at = COALESCE(excluded.last_capture_at, sessions.last_capture_at), "
            "updated_at = excluded.updated_at",
            (
                profile,
                session_id_hash,
                int(cursor_rowid),
                int(generation),
                migration_action,
                now if captured else None,
                now,
            ),
        )


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def default_cursor_db_path(spool_root: Path | str) -> Path:
    return Path(spool_root) / "state" / CURSOR_DB_FILENAME


def default_legacy_checkpoint_path() -> Path:
    return Path.home() / "Library" / "Application Support" / "AgentKnowledge" / "hermes-session-reconciler.json"


def reconcile_hermes_sessions(
    *,
    spool_root: Path | str,
    hermes_home: Path | str | None = None,
    profiles: list[str] | tuple[str, ...] | None = None,
    legacy_checkpoint_path: Path | str | None = None,
    migration_mode: str = MIGRATION_MODE_HYBRID,
    debounce_seconds: float = DEFAULT_DEBOUNCE_SECONDS,
    max_captures: int = DEFAULT_MAX_CAPTURES,
    max_range_bytes: int = DEFAULT_MAX_RANGE_BYTES,
    max_pending_bytes: int = DEFAULT_MAX_PENDING_BYTES,
    max_transcript_bytes: int | None = None,
    dry_run: bool = False,
    now: float | None = None,
) -> dict:
    """Hermes store를 한 번 scan하고 bounded incremental capture request를 enqueue한다."""
    if migration_mode not in MIGRATION_MODES:
        raise ValueError("unsupported migration_mode")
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
        "migration_adopted_count": 0,
        "migration_backfill_count": 0,
        "generation_reset_count": 0,
        "rows_scanned": 0,
        "duplicate_rows_skipped": 0,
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
    legacy = load_legacy_checkpoint(legacy_checkpoint_path)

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
                        legacy_counts=legacy.get(scan.profile, {}),
                        migration_mode=migration_mode,
                        max_captures=remaining_captures,
                        max_range_bytes=max_range_bytes,
                        pending_budget=budget,
                        dry_run=dry_run,
                        now_iso=started_at,
                    )
                    for key in (
                        "sessions_due",
                        "captures_enqueued",
                        "captures_would_enqueue",
                        "capture_bytes_estimated",
                        "migration_adopted_count",
                        "migration_backfill_count",
                        "generation_reset_count",
                        "rows_scanned",
                        "duplicate_rows_skipped",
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
    legacy_counts: dict[str, int],
    migration_mode: str,
    max_captures: int,
    max_range_bytes: int,
    pending_budget: PendingCaptureBudget,
    dry_run: bool,
    now_iso: str,
) -> dict:
    outcome = {
        "sessions_due": 0,
        "captures_enqueued": 0,
        "captures_would_enqueue": 0,
        "capture_bytes_estimated": 0,
        "migration_adopted_count": 0,
        "migration_backfill_count": 0,
        "generation_reset_count": 0,
        "rows_scanned": 0,
        "duplicate_rows_skipped": 0,
        "circuit_open": False,
        "error_class": "",
    }
    if scan.max_rowid <= 0:
        return outcome

    state = cursor_store.session_state(scan.profile, scan.session_id_hash)
    generation = int(state.get("storage_generation") or 1) if state else 1
    cursor_rowid = int(state.get("cursor_rowid") or 0) if state else 0
    migration_action = str(state.get("migration_action") or "") if state else ""

    generation_reset = False
    if state and scan.max_rowid < cursor_rowid:
        # AUTOINCREMENT rowid는 같은 store generation 안에서 후퇴하지 않는다.
        # 후퇴는 export/import·repair·교체를 뜻하므로 cursor만 새 generation으로
        # 되돌리고 stable logical shipped key(uid)만 유지한다.
        generation += 1
        generation_reset = True
        cursor_rowid = 0
        migration_action = "generation_reset"
        outcome["generation_reset_count"] += 1

    if state is None:
        if migration_mode == MIGRATION_MODE_ADOPT_CURRENT:
            outcome["migration_adopted_count"] += _adopt_current_session(
                scan,
                cursor_store,
                generation=generation,
                action="adopt_current",
                now_iso=now_iso,
                dry_run=dry_run,
            )
            return outcome
        if migration_mode == MIGRATION_MODE_HYBRID:
            legacy_count = legacy_counts.get(scan.session_id)
            if (
                legacy_count is not None
                and scan.message_count == legacy_count
                and scan.compression_witness is None
            ):
                try:
                    scan = replace(
                        scan,
                        compression_witness=scan_compression_witness(scan.store_path, scan.session_id),
                    )
                except (OSError, sqlite3.Error, ValueError):
                    outcome["error_class"] = "source_unreadable"
                    return outcome
        if migration_mode == MIGRATION_MODE_HYBRID and _legacy_checkpoint_allows_adoption(scan, legacy_counts):
            outcome["migration_adopted_count"] += _adopt_current_session(
                scan,
                cursor_store,
                generation=generation,
                action="adopt_legacy_hybrid",
                now_iso=now_iso,
                dry_run=dry_run,
            )
            return outcome
        outcome["migration_backfill_count"] += 1
        migration_action = (
            "full_capture_migration" if migration_mode == MIGRATION_MODE_FULL_CAPTURE else "hybrid_backfill"
        )

    if scan.max_rowid <= cursor_rowid:
        return outcome
    outcome["sessions_due"] = 1
    if max_captures <= 0:
        return outcome

    existing_keys = cursor_store.shipped_keys(scan.profile, scan.session_id_hash)
    if generation_reset:
        # stable identity가 없는 구 schema row는 rowid를 identity로 쓰지만, rowid는 generation을
        # 넘어 안정적이지 않다. export/import에서 같은 rowid에 다른 본문이 있을 수
        # 있으므로 physical fallback key는 dedupe하지 않고 다시 보낸다(중복보다 loss 방지).
        existing_keys = {
            key for key in existing_keys if key.startswith(("uid:", "display:"))
        }
    try:
        with closing(readonly_wal_connection(scan.store_path)) as conn:
            conn.row_factory = sqlite3.Row
            plan = plan_capture_segments(
                conn,
                scan.session_id,
                after_rowid=cursor_rowid,
                existing_keys=existing_keys,
                max_range_bytes=max_range_bytes,
                max_segments=max_captures,
                max_rowid=scan.max_rowid,
            )
    except (OSError, sqlite3.Error, ValueError):
        outcome["error_class"] = "source_unreadable"
        return outcome

    outcome["rows_scanned"] = plan.rows_scanned
    outcome["duplicate_rows_skipped"] = plan.duplicate_rows
    if not plan.segments:
        if not dry_run and plan.highest_scanned_rowid > cursor_rowid:
            cursor_store.mark_cursor(
                scan.profile,
                scan.session_id_hash,
                cursor_rowid=plan.highest_scanned_rowid,
                generation=generation,
                migration_action=migration_action,
                now=now_iso,
            )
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
        if enqueue_path.parent.name == "quarantine":
            # write_json_once는 quarantine에 있는 동일 request도 반환한다. 그것은
            # durable delivery pipeline에 있는 상태가 아니므로 cursor를 앞으로
            # 옮기면 영구 loss가 된다. operator가 quarantine-requeue한 뒤 다음 run에서
            # 같은 deterministic request를 다시 사용해 cursor를 commit한다.
            outcome["error_class"] = "capture_preexisting_quarantine"
            break
        cursor_store.mark_segment(
            scan.profile,
            scan.session_id_hash,
            segment,
            generation=generation,
            migration_action=migration_action,
            now=now_iso,
        )
        outcome["captures_enqueued"] += 1
    return outcome


def _adopt_current_session(
    scan: HermesSessionScan,
    cursor_store: HermesIncrementalCursorStore,
    *,
    generation: int,
    action: str,
    now_iso: str,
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
    return 1


def _legacy_checkpoint_allows_adoption(scan: HermesSessionScan, legacy_counts: dict[str, int]) -> bool:
    legacy_count = legacy_counts.get(scan.session_id)
    if legacy_count is None or scan.message_count is None:
        return False
    # legacy checkpoint에는 capture 시점의 rowid가 없다. count가 증가했다면
    # checkpoint 이후 tail이 생겼지만 어디까지가 이미 full snapshot에 들어갔는지
    # 알 수 없으므로 adoption은 unsafe하다. exact count equality에서만 중복 절감을
    # 위해 baseline을 채택하고, 증가/압축 후퇴는 모두 one-time backfill로 처리한다.
    # compacted/summary row가 보이면 count가 우연히 같아도 checkpoint 이후 compression
    # 여부를 시계열로 증명할 수 없으므로 보수적으로 backfill한다.
    return legacy_count > 0 and scan.message_count == legacy_count and scan.compression_witness is False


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
            seed = f"hermes:{store.profile}:{session_id}"
            session_id_hash = "sha256:" + hashlib.sha256(seed.encode("utf-8", "surrogatepass")).hexdigest()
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
                    compression_witness=None,
                )
            )
    scans.sort(key=lambda item: item.max_rowid, reverse=True)
    return scans


def scan_compression_witness(store_path: Path, session_id: str) -> bool:
    """한 세션의 compression witness만 lazy하게 확인한다.

    이 검사는 hybrid migration의 exact-count adoption 직전에만 필요하다. 매 run의
    session inventory에서 모든 message row를 뒤지지 않기 위해 scan과 분리한다.
    """
    with closing(readonly_wal_connection(store_path)) as conn:
        conn.row_factory = sqlite3.Row
        columns = {str(row["name"]) for row in conn.execute("PRAGMA table_info(messages)")}
        terms = []
        if "compacted" in columns:
            terms.append("coalesce(compacted, 0) != 0")
        if "_compressed_summary" in columns:
            terms.append("coalesce(_compressed_summary, 0) != 0")
        if not terms:
            return False
        row = conn.execute(
            "SELECT 1 FROM messages WHERE session_id = ? AND (" + " OR ".join(terms) + ") LIMIT 1",
            (session_id,),
        ).fetchone()
        return row is not None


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


def logical_message_key(row: sqlite3.Row) -> str:
    uid = row["message_uid"]
    if isinstance(uid, str) and uid.strip():
        digest = hashlib.sha256(uid.encode("utf-8", "surrogatepass")).hexdigest()
        return f"uid:{digest}"
    display_identity = row["display_identity"]
    if isinstance(display_identity, memoryview):
        display_identity = display_identity.tobytes()
    if isinstance(display_identity, (bytes, bytearray)) and len(display_identity) > 0:
        # upstream은 sha256 digest를 BLOB로 저장하지만, 비정상/미래 schema가 의미 있는
        # bytes를 넣더라도 cursor state에 원형을 복사하지 않도록 한 번 더 해시한다.
        digest = hashlib.sha256(bytes(display_identity)).hexdigest()
        return f"display:{digest}"
    if isinstance(display_identity, str) and display_identity.strip():
        digest = hashlib.sha256(display_identity.encode("utf-8", "surrogatepass")).hexdigest()
        return f"display:{digest}"
    return f"rowid:{int(row['rowid'])}"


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
    existing_keys: set[str],
    max_range_bytes: int,
    max_segments: int,
    max_rowid: int | None = None,
) -> SegmentPlanResult:
    seen_keys = set(existing_keys)
    segments: list[CaptureSegmentPlan] = []
    current: CaptureSegmentPlan | None = None
    rows_scanned = duplicate_rows = 0
    highest = int(after_rowid)
    stop = False

    for batch in iter_message_metadata_batches(conn, session_id, after_rowid=after_rowid, max_rowid=max_rowid):
        for row in batch:
            rowid = int(row["rowid"])
            highest = rowid
            rows_scanned += 1
            key = logical_message_key(row)
            if key in seen_keys:
                duplicate_rows += 1
                if current is not None:
                    current.skip_rowids.append(rowid)
                continue
            seen_keys.add(key)
            cost = max(1, int(row["estimated_bytes"] or 0))
            if current is not None and current.estimated_transcript_bytes + cost > max_range_bytes:
                segments.append(finish_segment(current))
                current = None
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
        segments.append(finish_segment(current))
    return SegmentPlanResult(
        segments=segments,
        rows_scanned=rows_scanned,
        duplicate_rows=duplicate_rows,
        highest_scanned_rowid=highest,
    )


def load_legacy_checkpoint(path: Path | str | None) -> dict[str, dict[str, int]]:
    if path is None:
        return {}
    checkpoint_path = Path(path).expanduser()
    try:
        if checkpoint_path.is_symlink() or not checkpoint_path.is_file():
            return {}
        data = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    if not isinstance(data, dict):
        return {}
    result: dict[str, dict[str, int]] = {}
    for profile, sessions in data.items():
        if not isinstance(sessions, dict):
            continue
        profile_slug = slug_hermes_profile(profile)
        result.setdefault(profile_slug, {})
        for session_id, entry in sessions.items():
            if isinstance(entry, dict):
                count = _optional_int(entry.get("messages") if "messages" in entry else entry.get("message_count"))
            else:
                count = _optional_int(entry)
            if isinstance(session_id, str) and session_id and count is not None:
                result[profile_slug][session_id] = count
    return result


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
            window = request.get("capture_window") if isinstance(request, dict) else None
            estimate = window.get("estimated_transcript_bytes") if isinstance(window, dict) else None
            if isinstance(estimate, int) and not isinstance(estimate, bool) and estimate >= 0:
                estimated += estimate
            else:
                estimated += int(unknown_legacy_estimate)
    return {
        "pending_backlog_disk_bytes": int(disk_bytes),
        "pending_backlog_estimated_bytes": int(estimated),
        "pending_backlog_bytes": int(disk_bytes + estimated),
    }


def directory_file_bytes(path: Path) -> int:
    if path.is_symlink() or not path.exists():
        return 0
    if path.is_file():
        try:
            return int(path.stat().st_size)
        except OSError:
            return 0
    if not path.is_dir():
        return 0
    total = 0
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                try:
                    if entry.is_symlink():
                        continue
                    if entry.is_file(follow_symlinks=False):
                        total += int(entry.stat(follow_symlinks=False).st_size)
                    elif entry.is_dir(follow_symlinks=False):
                        total += directory_file_bytes(Path(entry.path))
                except OSError:
                    continue
    except OSError:
        return total
    return total


@contextmanager
def _null_context(value):
    yield value


@contextmanager
def _reconcile_lock(spool_root: Path):
    state_dir = Path(spool_root) / "state"
    if state_dir.exists() and state_dir.is_symlink():
        yield False
        return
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
            except BlockingIOError:
                acquired = False
        else:  # pragma: no cover
            acquired = True
        yield acquired
    finally:
        if acquired and fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _optional_int(value) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None
