"""Thin shipper: drain locator-only capture spool to ingress.

One tick is bounded by ``max_items`` items and ``max_parts_per_tick`` POSTs.
Failure classification never re-raises transcript content; non-recoverable
failures are quarantined.
"""
from __future__ import annotations

import json
import os
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from time import monotonic, time
from .capture_spool import TranscriptCaptureSpool
from .hermes_cursor import HermesIncrementalCursorStore, default_cursor_db_path
from .source_adapters.common import source_path as _source_path
from .drain_lock import DEFAULT_LOCK_TTL_SECONDS, DrainLock
from .providers.normalize import validate_capture_request
from .spool_health import DEFAULT_STALE_WARNING_SECONDS, evaluate_stale_spool_warning
from .transcript_ingest import IngressQueueClient
from .transcript_outbox import LEGACY_SNAPSHOT_SCHEMA_VERSION, TranscriptOutbox
from .drain_builder import PackedTranscriptDocument, queue_source
from .drain_utils import classify_error as _classify_error
from .drain_utils import failure_record as _failure_record
from .drain_utils import INCOMPLETE_CHAIN_PARSE_REASONS as _INCOMPLETE_CHAIN_PARSE_REASONS
from .drain_utils import incomplete_chain_retry_not_before as _incomplete_chain_retry_not_before
from .drain_utils import is_recoverable_error_class as _is_recoverable_error_class
from .drain_utils import now_iso as _now_iso
from .drain_utils import sha256 as _sha256

DRAIN_SCHEMA_VERSION = "dendrite_transcript_drain_result.v1"
PARSER_VERSION = "dendrite-thin-transcript-drain.v2"
MAX_DELIVERY_ATTEMPTS = 8
_DEFAULT_MAX_PARTS_PER_TICK = 300
DEFAULT_MAX_TRANSCRIPT_BYTES = 32 * 1024 * 1024
TRANSCRIPT_MAX_BYTES_ENV = "DENDRITE_TRANSCRIPT_MAX_BYTES"


def default_max_transcript_bytes() -> int:
    raw = os.environ.get(TRANSCRIPT_MAX_BYTES_ENV)
    if raw is None:
        return DEFAULT_MAX_TRANSCRIPT_BYTES
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return DEFAULT_MAX_TRANSCRIPT_BYTES
    return value if value > 0 else DEFAULT_MAX_TRANSCRIPT_BYTES


@dataclass(frozen=True)
class _PendingDeliveryCandidate:
    path: Path
    request: dict | None
    mtime: float
    identity: tuple[str, str, str, str, str] | None
    recency: tuple[float, float, str]
    progress_state: str
    next_part: int


def _capture_observed_timestamp(request: dict) -> float | None:
    values = [request.get("observed_at")]
    public_summary = request.get("public_summary")
    if isinstance(public_summary, dict):
        values.append(public_summary.get("observed_at"))
    for value in values:
        if not isinstance(value, str) or not value:
            continue
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            continue
    return None


def _capture_identity(request: dict) -> tuple[str, str, str, str, str] | None:
    provider = request.get("provider")
    if not isinstance(provider, str) or not provider:
        return None
    profile = request.get("hermes_profile")
    profile_key = profile if isinstance(profile, str) else ""
    locator = request.get("source_locator")
    locator_hash = ""
    if isinstance(locator, dict) and isinstance(locator.get("locator_hash"), str):
        locator_hash = locator["locator_hash"]
    session_id = request.get("session_id")
    if isinstance(session_id, str) and session_id:
        return (provider, profile_key, "session", session_id, locator_hash)
    session_id_hash = request.get("session_id_hash")
    if isinstance(session_id_hash, str) and session_id_hash:
        return (provider, profile_key, "session_hash", session_id_hash, locator_hash)
    if locator_hash:
        return (provider, profile_key, "locator", locator_hash, locator_hash)
    return None


def _has_incremental_capture_window(request: dict) -> bool:
    return isinstance(request.get("capture_window"), dict)


def _capture_progress(request: dict) -> tuple[str, int]:
    if "delivery" not in request:
        return ("none", 0)
    progress = request.get("delivery")
    if not isinstance(progress, dict):
        return ("invalid", 0)
    next_part = progress.get("next_part")
    snapshot_hash = progress.get("snapshot_hash")
    if type(next_part) is not int or next_part < 0 or not isinstance(snapshot_hash, str) or not snapshot_hash:
        return ("invalid", 0)
    return ("active", next_part)


def _pending_delivery_candidate(path: Path) -> _PendingDeliveryCandidate:
    try:
        mtime = path.stat().st_mtime
    except OSError:
        mtime = 0.0
    try:
        request = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(request, dict):
            raise ValueError("capture request must be a JSON object")
        validate_capture_request(request)
    except (OSError, UnicodeDecodeError, TypeError, ValueError):
        return _PendingDeliveryCandidate(path, None, mtime, None, (0.0, mtime, path.name), "invalid", 0)
    observed = _capture_observed_timestamp(request)
    recency = (observed if observed is not None else mtime, mtime, path.name)
    progress_state, next_part = _capture_progress(request)
    return _PendingDeliveryCandidate(
        path,
        request,
        mtime,
        _capture_identity(request),
        recency,
        progress_state,
        next_part,
    )


def _delivery_claim_choices(candidates: list[_PendingDeliveryCandidate]) -> list[_PendingDeliveryCandidate]:
    choices: list[tuple[float, str, _PendingDeliveryCandidate]] = []
    groups: dict[tuple[str, str, str, str, str], list[_PendingDeliveryCandidate]] = {}
    for candidate in candidates:
        if candidate.identity is None:
            choices.append((candidate.mtime, candidate.path.name, candidate))
        else:
            groups.setdefault(candidate.identity, []).append(candidate)
    for group in groups.values():
        invalid = [candidate for candidate in group if candidate.progress_state == "invalid"]
        active = [candidate for candidate in group if candidate.progress_state == "active"]
        if invalid:
            representative = min(invalid, key=lambda candidate: (candidate.mtime, candidate.path.name))
        elif active:
            representative = max(
                active,
                key=lambda candidate: (candidate.next_part, candidate.recency),
            )
        else:
            representative = max(group, key=lambda candidate: candidate.recency)
        oldest_in_group = min(candidate.mtime for candidate in group)
        choices.append((oldest_in_group, representative.path.name, representative))
    return [
        candidate
        for _group_order, _path_name, candidate in sorted(
            choices, key=lambda choice: (choice[0], choice[1])
        )
    ]


def _retry_deferred(request: dict | None, now: float) -> bool:
    if not isinstance(request, dict):
        return False
    failure = request.get("last_failure")
    if not isinstance(failure, dict):
        return False
    not_before = failure.get("retry_not_before")
    if isinstance(not_before, bool) or not isinstance(not_before, (int, float)):
        return False
    return float(not_before) > now


def _claim_delivery_candidate(capture_spool: TranscriptCaptureSpool) -> Path:
    while True:
        pending = capture_spool.pending_files()
        if not pending:
            raise FileNotFoundError("no pending transcript capture requests")
        now = time()
        candidates = [_pending_delivery_candidate(path) for path in pending]
        # deferred 판정은 중복 그룹 대표 선택 뒤에 적용한다. 대표가 아직 due가
        # 아니면 그룹 전체를 건너뛰어 older member가 newest-first를 우회하지 않게 한다.
        for choice in _delivery_claim_choices(candidates):
            if _retry_deferred(choice.request, now):
                continue
            try:
                return capture_spool.claim(choice.path)
            except FileNotFoundError:
                break
        else:
            # 매 그룹의 대표가 아직 due가 아닌 time-deferred retry다. 대기는 실패가
            # 아니므로 drain은 idle로 수렴한다.
            raise FileNotFoundError("no due transcript capture requests")


def _supersede_older_pending(
    capture_spool: TranscriptCaptureSpool,
    outbox: TranscriptOutbox,
    delivered_request: dict,
    snapshot_hash: str,
) -> tuple[int, int]:
    identity = _capture_identity(delivered_request)
    delivered_at = _capture_observed_timestamp(delivered_request)
    if identity is None or delivered_at is None or _has_incremental_capture_window(delivered_request):
        # full snapshot은 최신본이 이전 pending을 대체하지만, 증분 rowid window는
        # 서로 겹치지 않는 history 조각이다. 최신 조각 delivery가 이전 조각을
        # supersede하면 영구적인 transcript hole이 생기므로 절대 대체하지 않는다.
        return (0, 0)
    superseded = failures = 0
    try:
        pending_paths = capture_spool.pending_files()
    except OSError:
        return (0, 1)
    for path in pending_paths:
        candidate = _pending_delivery_candidate(path)
        if candidate.request is None or candidate.identity != identity:
            continue
        if _has_incremental_capture_window(candidate.request):
            continue
        candidate_at = _capture_observed_timestamp(candidate.request)
        if candidate_at is None or candidate_at >= delivered_at:
            continue
        request_id = str(candidate.request.get("request_id") or "")
        record = {
            "superseded_by_request_id": str(delivered_request["request_id"]),
            "superseded_by_snapshot_hash": snapshot_hash,
            "superseded_at": _now_iso(),
        }
        try:
            capture_spool.ack_pending_with_fields(path, {"delivery_superseded": record})
            if request_id:
                try:
                    outbox.discard(request_id)
                except OSError:
                    pass
            superseded += 1
        except (OSError, TypeError, ValueError):
            failures += 1
    return (superseded, failures)


__all__ = [
    "PackedTranscriptDocument",
    "DRAIN_SCHEMA_VERSION",
    "PARSER_VERSION",
    "MAX_DELIVERY_ATTEMPTS",
    "drain_transcript_spool_once",
    "drain_transcript_spools_once",
    "build_drain_document",
    "build_drain_documents",
]


def build_drain_document(
    request: dict,
    *,
    progress_callback=None,
    max_transcript_bytes: int | None = None,
) -> PackedTranscriptDocument:
    documents = build_drain_documents(
        request,
        progress_callback=progress_callback,
        max_transcript_bytes=max_transcript_bytes,
    )
    if len(documents) != 1:
        raise ValueError("transcript_requires_multiple_parts")
    return documents[0]


def build_drain_documents(
    request: dict,
    *,
    progress_callback=None,
    max_transcript_bytes: int | None = None,
) -> list[PackedTranscriptDocument]:
    from .drain_builder import build_drain_documents as _build

    return _build(
        request,
        progress_callback=progress_callback,
        max_transcript_bytes=max_transcript_bytes,
    )


def _evaluate_warning_safe(root: Path, threshold_seconds: float) -> dict:
    try:
        return evaluate_stale_spool_warning(root, threshold_seconds=threshold_seconds)
    except (OSError, ValueError):
        return {"stale_spool_warning": False, "stale_spool_count": 0, "oldest_age_seconds": 0}


def _throttled_lock_heartbeat(lock: DrainLock, *, interval_seconds: float = 1.0):
    last_refresh = 0.0

    def heartbeat() -> None:
        nonlocal last_refresh
        now = monotonic()
        if now - last_refresh < interval_seconds:
            return
        try:
            lock.refresh()
        except OSError as exc:
            raise RuntimeError("delivery_state_unavailable") from exc
        last_refresh = now

    return heartbeat


def _drain_status_from_counts(
    *,
    retry_pending: int,
    quarantined: int,
    queued: int,
    queued_parts: int,
    requeued: int,
) -> str:
    if retry_pending:
        return "retry_pending"
    if quarantined:
        return "quarantined"
    if queued or queued_parts:
        return "queued"
    if requeued:
        return "requeued"
    return "idle"


def drain_transcript_spool_once(
    *,
    capture_spool: TranscriptCaptureSpool,
    ingress: IngressQueueClient,
    target_profile: str,
    max_items: int = 20,
    max_parts_per_tick: int = _DEFAULT_MAX_PARTS_PER_TICK,
    requeue_recoverable_quarantine: bool = False,
    lock_ttl_seconds: float = DEFAULT_LOCK_TTL_SECONDS,
    stale_warning_seconds: float = DEFAULT_STALE_WARNING_SECONDS,
    max_transcript_bytes: int | None = None,
) -> dict:
    if max_transcript_bytes is None:
        max_transcript_bytes = default_max_transcript_bytes()

    def empty_report(**updates):
        report = _drain_transcript_spool_once(
            capture_spool=capture_spool, ingress=ingress, target_profile=target_profile,
            max_items=0, max_parts_per_tick=max_parts_per_tick,
            max_transcript_bytes=max_transcript_bytes,
        )
        report["recovered_processing_count"] = 0
        report["stale_lock_recovered"] = False
        report["stale_lock_reason"] = ""
        report["stale_spool_warning"] = False
        report["stale_spool_count"] = 0
        report.update(updates)
        return report

    lock = DrainLock(capture_spool.root, ttl_seconds=lock_ttl_seconds)
    try:
        lock_result = lock.acquire()
    except OSError:
        return empty_report(
            status="retry_pending", last_status="retry_pending", last_error_class="delivery_state_unavailable"
        )
    if not lock_result.acquired:
        return empty_report(last_status="already_running")
    try:
        requeue_limit = max(max_items, 100) if max_items > 0 else 0
        try:
            recovered = capture_spool.requeue_stale_processing(
                max_age_seconds=0, max_items=requeue_limit
            )
        except OSError:
            return empty_report(
                status="retry_pending",
                last_status="retry_pending",
                last_error_class="delivery_state_unavailable",
                stale_lock_recovered=lock_result.stale_recovered,
                stale_lock_reason=lock_result.stale_reason,
            )
        progress_callback = _throttled_lock_heartbeat(lock)
        report = _drain_transcript_spool_once(
            capture_spool=capture_spool, ingress=ingress, target_profile=target_profile,
            max_items=max_items, max_parts_per_tick=max_parts_per_tick,
            requeue_recoverable_quarantine=requeue_recoverable_quarantine,
            progress_callback=progress_callback,
            max_transcript_bytes=max_transcript_bytes,
        )
        # Teardown race mitigation: if new pending items arrived before release and
        # budget remains, run one follow-up pass within remaining limits.
        remaining_items = max(max_items, 0) - int(report.get("attempted_count") or 0)
        remaining_parts = max(max_parts_per_tick, 0) - int(report.get("post_attempt_count") or 0)
        if report["status"] in {"idle", "queued"} and remaining_items > 0 and remaining_parts > 0:
            try:
                pending_count, _ = capture_spool.pending_or_processing_counts()
            except (OSError, ValueError):
                pending_count = 0
            if pending_count > 0:
                extra = _drain_transcript_spool_once(
                    capture_spool=capture_spool,
                    ingress=ingress,
                    target_profile=target_profile,
                    max_items=remaining_items,
                    max_parts_per_tick=remaining_parts,
                    requeue_recoverable_quarantine=False,
                    progress_callback=progress_callback,
                    max_transcript_bytes=max_transcript_bytes,
                )
                for key in (
                    "attempted_count",
                    "queued_count",
                    "queued_part_count",
                    "post_attempt_count",
                    "delivery_pending_count",
                    "delivery_snapshot_created_count",
                    "delivery_snapshot_resumed_count",
                    "superseded_pending_count",
                    "supersede_failed_count",
                    "quarantined_count",
                    "retry_pending_count",
                ):
                    report[key] = int(report.get(key) or 0) + int(extra.get(key) or 0)
                if extra.get("last_status") != "idle":
                    report["last_status"] = extra["last_status"]
                if extra.get("last_error_class"):
                    report["last_error_class"] = extra["last_error_class"]
                report["mutation_performed"] = bool(report["mutation_performed"] or extra.get("mutation_performed"))
                report["network_used"] = bool(report["network_used"] or extra.get("network_used"))
                report["status"] = _drain_status_from_counts(
                    retry_pending=int(report["retry_pending_count"]),
                    quarantined=int(report["quarantined_count"]),
                    queued=int(report["queued_count"]),
                    queued_parts=int(report["queued_part_count"]),
                    requeued=int(report["requeued_recoverable_count"]),
                )

        warning = _evaluate_warning_safe(capture_spool.root, stale_warning_seconds)
        report["recovered_processing_count"] = recovered
        report["mutation_performed"] = report["mutation_performed"] or bool(recovered)
        report["stale_lock_recovered"] = lock_result.stale_recovered
        report["stale_lock_reason"] = lock_result.stale_reason
        report["stale_spool_warning"] = bool(warning.get("stale_spool_warning"))
        report["stale_spool_count"] = int(warning.get("stale_spool_count") or 0)
        return report
    finally:
        lock.release()


def _with_progress_history(claimed: Path, failure: dict) -> dict:
    """Carry the budget-deferral marker onto later real failure records."""
    try:
        prior = json.loads(claimed.read_text(encoding="utf-8")).get("last_failure") or {}
    except (OSError, TypeError, ValueError):
        return failure
    if prior.get("budget_deferred") or prior.get("error_class") == "delivery_part_budget_exhausted":
        failure["budget_deferred"] = True
    return failure


def _budget_deferral_record(claimed: Path) -> dict:
    failure = _failure_record("delivery_part_budget_exhausted", claimed)
    # failure_record adds one retry, but crossing ticks on budget is not a failure.
    failure["retry_attempts"] = max(int(failure.get("retry_attempts") or 0) - 1, 0)
    failure["recoverable"] = True
    failure["budget_deferred"] = True
    return failure


def _drain_transcript_spool_once(
    *, capture_spool: TranscriptCaptureSpool, ingress: IngressQueueClient,
    target_profile: str, max_items: int = 20,
    max_parts_per_tick: int = _DEFAULT_MAX_PARTS_PER_TICK,
    requeue_recoverable_quarantine: bool = False,
    progress_callback=None,
    max_transcript_bytes: int | None = None,
) -> dict:
    requeued = 0
    if requeue_recoverable_quarantine:
        requeued = capture_spool.requeue_recoverable_quarantine(max_items=max(max_items, 0))
    attempted = queued = queued_parts = delivery_pending = quarantined = retry_pending = post_attempts = 0
    incremental_ledger_failed = 0
    snapshot_created = snapshot_resumed = 0
    superseded_pending = supersede_failed = 0
    part_budget = max(max_parts_per_tick, 0)
    network_used = False
    last_status = "idle"
    last_error_class = ""

    for _ in range(max(max_items, 0)):
        if part_budget <= 0:
            break
        try:
            claimed = _claim_delivery_candidate(capture_spool)
        except FileNotFoundError:
            break
        attempted += 1
        try:
            request = validate_capture_request(json.loads(claimed.read_text(encoding="utf-8")))
            delivery_request = dict(request)
            if max_transcript_bytes is not None:
                delivery_request["_dendrite_max_transcript_bytes"] = int(max_transcript_bytes)
            (
                outbox,
                snapshot_hash,
                documents,
                next_part,
                transport_source,
                created_snapshot,
                capture_key_rowids,
            ) = _prepare_delivery(
                capture_spool,
                claimed,
                delivery_request,
                target_profile,
                progress_callback=progress_callback,
            )
            if created_snapshot:
                snapshot_created += 1
            else:
                snapshot_resumed += 1
            while next_part < len(documents) and part_budget > 0:
                packed = documents[next_part]
                content_hash = _sha256(packed.body)
                network_used = True
                part_budget -= 1
                post_attempts += 1
                enqueue = ingress.enqueue_document(
                    source=dict(transport_source),
                    packed=packed,
                    content_hash=content_hash,
                    target_profile=target_profile,
                    kind=packed.kind,
                    idempotency_key=f"{request['provider']}:{packed.kind}:{content_hash}",
                )
                queued_parts += 1
                next_part += 1
                _checkpoint_delivery(capture_spool, claimed, snapshot_hash, next_part)
                if progress_callback is not None:
                    progress_callback()
                last_status = str(enqueue.get("status") or "queued") if isinstance(enqueue, dict) else "queued"
            if next_part == len(documents):
                # ledger는 spool ack보다 먼저다. 기록이 실패하면 ack하지 않고
                # delivery_state_unavailable retry 경로로 보내 다음 drain이 같은 pinned
                # snapshot을 재시도하게 한다. POST는 server-side idempotency가
                # 흡수하므로 재시도 비용은 bandwidth뿐이며, ledger는 결국 수렴한다.
                # acked인데 ledger가 없는 상태는 이 invariant로 구조적으로 봉쇄된다.
                if not _record_incremental_delivery_if_applicable(capture_spool, request, capture_key_rowids):
                    incremental_ledger_failed += 1
                    raise RuntimeError("delivery_state_unavailable: incremental ledger write failed")
                capture_spool.ack(claimed)
                queued += 1
                try:
                    outbox.discard(str(request["request_id"]))
                except OSError:
                    pass
                newly_superseded, supersede_failures = _supersede_older_pending(
                    capture_spool, outbox, request, snapshot_hash
                )
                superseded_pending += newly_superseded
                supersede_failed += supersede_failures
            else:
                # Budget deferral is progress, not a failure: no attempt bump
                # and no quarantine. The marker distinguishes these requests
                # from genuine delivery-retry exhaustion in quarantine.
                capture_spool.requeue_with_failure(claimed, _budget_deferral_record(claimed))
                delivery_pending += 1
                last_status = "delivery_pending"
                break
        except Exception as exc:
            error_class = _classify_error(exc)
            failure = _with_progress_history(claimed, _failure_record(error_class, claimed, message=str(exc)))
            last_error_class = error_class
            if claimed.exists():
                if _is_recoverable_error_class(error_class) or failure.get("recoverable") is True:
                    if int(failure.get("retry_attempts") or 0) >= MAX_DELIVERY_ATTEMPTS:
                        exhausted = dict(failure)
                        exhausted["error_class"] = "retry_exhausted"
                        exhausted["recoverable"] = False
                        exhausted["message"] = f"{error_class} retry exhausted"
                        capture_spool.quarantine_with_failure(claimed, exhausted)
                        quarantined += 1
                        last_status = "quarantined"
                        continue
                    if str(failure.get("parse_failure_reason") or "") in _INCOMPLETE_CHAIN_PARSE_REASONS:
                        failure["retry_not_before"] = _incomplete_chain_retry_not_before(
                            int(failure.get("retry_attempts") or 0), time()
                        )
                    capture_spool.requeue_with_failure(claimed, failure)
                    retry_pending += 1
                    last_status = "retry_pending"
                    break
                capture_spool.quarantine_with_failure(claimed, failure)
                quarantined += 1
                last_status = "quarantined"

    status = "idle"
    if retry_pending:
        status = "retry_pending"
    elif quarantined:
        status = "quarantined"
    elif queued or queued_parts:
        status = "queued"
    elif requeued:
        status = "requeued"
    return {
        "schema_version": DRAIN_SCHEMA_VERSION,
        "status": status,
        "last_status": last_status,
        "attempted_count": attempted,
        "queued_count": queued,
        "queued_part_count": queued_parts,
        "post_attempt_count": post_attempts,
        "delivery_pending_count": delivery_pending,
        "delivery_snapshot_created_count": snapshot_created,
        "delivery_snapshot_resumed_count": snapshot_resumed,
        "superseded_pending_count": superseded_pending,
        "supersede_failed_count": supersede_failed,
        "quarantined_count": quarantined,
        "retry_pending_count": retry_pending,
        "requeued_recoverable_count": requeued,
        "incremental_ledger_failed_count": incremental_ledger_failed,
        "last_error_class": last_error_class,
        "mutation_performed": bool(attempted or requeued),
        "network_used": network_used,
        "raw_locator_printed": False,
        "raw_transcript_printed": False,
    }


def _record_incremental_delivery_if_applicable(
    capture_spool: TranscriptCaptureSpool, request: dict, capture_key_rowids
) -> bool:
    """hermes incremental window의 durable delivery를 cursor ledger에 기록한다. 성공하면 True.

    key는 snapshot build에 사용된 exact rows에서 계산돼 snapshot top-level local
    field에 고정(pin)된 값뿐이다. upload 후 live source 재독은 어떤 경로에서도
    delivery identity 증거로 쓰지 않는다. pin의 유효성은 첫 POST 전에 이미 검증됐으므로
    여기서의 실패는 local cursor state 쓰기 실패이며, 호출부는 ack 없이 retry로 보낸다.
    """
    if str(request.get("provider") or "") != "hermes":
        return True
    window = request.get("capture_window")
    if not isinstance(window, dict):
        return True
    profile = str(request.get("hermes_profile") or "")
    session_id_hash = str(request.get("session_id_hash") or "")
    if not profile or not session_id_hash:
        return False
    if not isinstance(capture_key_rowids, list) or not capture_key_rowids:
        return False
    try:
        key_rowids = [(str(key), int(rowid)) for key, rowid in capture_key_rowids]
        generation = int(window.get("storage_generation") or 0)
    except (TypeError, ValueError):
        return False
    try:
        store = HermesIncrementalCursorStore(default_cursor_db_path(capture_spool.root), create=True)
        try:
            store.record_window_delivery(
                profile,
                session_id_hash,
                key_rowids,
                generation=generation,
                now=_now_iso(),
            )
        finally:
            store.close()
    except Exception:
        return False
    return True


def _checkpoint_delivery(
    capture_spool: TranscriptCaptureSpool, claimed: Path, snapshot_hash: str, next_part: int
) -> None:
    try:
        capture_spool.checkpoint_delivery(claimed, snapshot_hash=snapshot_hash, next_part=next_part)
    except OSError as exc:
        raise RuntimeError("delivery_state_unavailable") from exc


def _documents_transcript_bytes(documents: list[PackedTranscriptDocument]) -> int:
    if not documents:
        return 0
    metadata = documents[0].metadata if isinstance(documents[0].metadata, dict) else {}
    snapshot_bytes = metadata.get("capture_snapshot_bytes")
    if isinstance(snapshot_bytes, int) and not isinstance(snapshot_bytes, bool) and snapshot_bytes >= 0:
        return snapshot_bytes
    # monkeypatched/legacy document builders에는 source byte metadata가 없을 수 있다.
    # 그 경우도 fail-closed로 유지하기 위해 실제 snapshot에 기록될 body bytes를 본다.
    return sum(len(document.body.encode("utf-8")) for document in documents)


def _extract_capture_key_pin(documents: list[PackedTranscriptDocument]) -> list | None:
    """build 시점 in-memory pin을 metadata에서 꺼내고 metadata에서는 제거한다.

    builder는 adapter가 본문과 같은 row 읽기에서 만든 key를 첫 document metadata에
    싣는다. 그대로 두면 server-bound payload에 control-plane rowid/key 목록이 노출되고
    payload가 부풀므로, snapshot write 전에 반드시 빼내 top-level local field로 옮긴다.
    """
    if not documents:
        return None
    first = documents[0]
    metadata = first.metadata if isinstance(first.metadata, dict) else {}
    pin = metadata.get("capture_key_rowids")
    if pin is None:
        return None
    stripped = dict(metadata)
    stripped.pop("capture_key_rowids", None)
    documents[0] = PackedTranscriptDocument(
        kind=first.kind,
        title=first.title,
        body=first.body,
        metadata=stripped,
        filename=first.filename,
    )
    return pin


def _validate_capture_key_pin(request: dict, snapshot: dict) -> None:
    """hermes incremental window의 pin이 POST 전에 증명 가능한지 검증한다."""
    if str(request.get("provider") or "") != "hermes":
        return
    window = request.get("capture_window")
    if not isinstance(window, dict):
        return
    pin = snapshot.get("capture_key_rowids")
    valid = isinstance(pin, list) and bool(pin)
    if valid:
        try:
            key_rowids = [(str(key), int(rowid)) for key, rowid in pin]
            valid = len(key_rowids) == int(window.get("row_count") or 0) and len(key_rowids) > 0
        except (TypeError, ValueError):
            valid = False
    if not valid:
        raise ValueError("capture_pin_invalid")


def _prepare_delivery(
    capture_spool: TranscriptCaptureSpool,
    claimed: Path,
    request: dict,
    target_profile: str,
    *,
    progress_callback=None,
    max_transcript_bytes: int | None = None,
) -> tuple:
    if max_transcript_bytes is None:
        configured = request.get("_dendrite_max_transcript_bytes")
        if isinstance(configured, int) and not isinstance(configured, bool) and configured > 0:
            max_transcript_bytes = configured
    try:
        outbox = TranscriptOutbox(capture_spool.root / "outbox")
        snapshot = outbox.load(str(request["request_id"]))
        progress = request.get("delivery")
        created_snapshot = False
        if snapshot is None:
            if progress is not None:
                raise ValueError("delivery_snapshot_missing")
            if max_transcript_bytes is not None:
                window = request.get("capture_window") if isinstance(request.get("capture_window"), dict) else None
                estimated = window.get("estimated_transcript_bytes") if isinstance(window, dict) else None
                if isinstance(estimated, int) and estimated > max_transcript_bytes:
                    raise ValueError("transcript_bytes_exceeded")
            # build_drain_documents는 오래된 test/runtime monkeypatch surface이므로
            # 새 keyword 없이 호출하고, circuit breaker는 snapshot write 직전에 적용한다.
            documents = build_drain_documents(request, progress_callback=progress_callback)
            if max_transcript_bytes is not None and _documents_transcript_bytes(documents) > max_transcript_bytes:
                raise ValueError("transcript_bytes_exceeded")
            # shipped identity pin은 build 시점 in-memory transport로만 metadata에
            # 실려 있다. server로 가는 payload에서 빼내 snapshot top-level local
            # field로 옮긴다. hash가 보호하므로 immutable하게 운반된다.
            capture_key_rowids = _extract_capture_key_pin(documents)
            snapshot = outbox.create(
                str(request["request_id"]),
                target_profile=target_profile,
                documents=[asdict(part) for part in documents],
                source=_snapshot_source_if_required(request, documents),
                capture_key_rowids=capture_key_rowids,
            )
            created_snapshot = True
        if snapshot.get("schema_version") == LEGACY_SNAPSHOT_SCHEMA_VERSION:
            transport_source = queue_source(request)
        else:
            transport_source = dict(snapshot.get("source") or {})
        if snapshot["target_profile"] != target_profile:
            raise ValueError("delivery_target_mismatch")
        documents = [PackedTranscriptDocument(**part) for part in snapshot["documents"]]
        if snapshot.get("schema_version") != LEGACY_SNAPSHOT_SCHEMA_VERSION:
            _validate_snapshot_source(transport_source, request, documents)
        # pin 검증은 첫 POST보다 반드시 먼저다. pin이 없는 legacy snapshot을 끝까지
        # upload하고 나서야 ledger 기록에 실패하는 것은 최악의 순서다. 여기서 명시적으로
        # quarantine된 entry는 scan coverage에 남아 같은 deterministic window가 재생성되지
        # 않는다. cover된 row의 회복 경로는 세 가지다: (1) compression이 row를 새 rowid에
        # clone하면 clone은 coverage 밖이라 pin 있는 새 window로 capture되고 content-scoped
        # ledger key가 원본 지점도 cursor가 통과하게 한다, (2) operator가 entry를 삭제하면
        # signature가 바뀌어 재scan된다, (3) operator가 requeue하면 pending 복귀한다.
        # pinless legacy migration은 사실상 (1)이나 (2)로 수렴한다.
        _validate_capture_key_pin(request, snapshot)
        # Resume path도 같은 circuit breaker를 적용한다. 이전 버전이나 더 큰
        # configured cap으로 이미 만들어진 snapshot이더라도, 현재 cap을 넘는
        # transcript를 계속 POST하지 않고 quarantine한다.
        if max_transcript_bytes is not None and _documents_transcript_bytes(documents) > max_transcript_bytes:
            raise ValueError("transcript_bytes_exceeded")
        next_part = 0
        if progress is not None:
            if not isinstance(progress, dict) or progress.get("snapshot_hash") != snapshot["snapshot_hash"]:
                raise ValueError("delivery_progress_invalid")
            next_part = progress.get("next_part")
            if type(next_part) is not int or not 0 <= next_part <= len(documents):
                raise ValueError("delivery_progress_invalid")
        else:
            _checkpoint_delivery(capture_spool, claimed, snapshot["snapshot_hash"], 0)
        return (
            outbox,
            snapshot["snapshot_hash"],
            documents,
            next_part,
            transport_source,
            created_snapshot,
            snapshot.get("capture_key_rowids"),
        )
    except OSError as exc:
        raise RuntimeError("delivery_state_unavailable") from exc


def _snapshot_project(documents: list[PackedTranscriptDocument]) -> str:
    projects = []
    for part in documents:
        metadata = part.metadata
        if not isinstance(metadata, dict) or not isinstance(metadata.get("project"), str):
            raise ValueError("delivery_snapshot_invalid")
        projects.append(metadata["project"])
    if not projects or len(set(projects)) != 1:
        raise ValueError("delivery_snapshot_invalid")
    return projects[0]


def _snapshot_source_if_required(request: dict, documents: list[PackedTranscriptDocument]) -> dict[str, str] | None:
    if request["provider"] != "devin":
        return None
    source = queue_source(request)
    project = _snapshot_project(documents)
    if source["project"] == project:
        return None
    source["project"] = project
    return source


def _validate_snapshot_source(
    source: dict[str, str], request: dict, documents: list[PackedTranscriptDocument]
) -> None:
    if source.get("project") != _snapshot_project(documents):
        raise ValueError("delivery_snapshot_invalid")
    expected = queue_source(request)
    keys = set(expected) | set(source)
    if any(expected.get(key) != source.get(key) for key in keys if key != "project"):
        raise ValueError("delivery_snapshot_invalid")


def drain_transcript_spools_once(
    *,
    capture_spools: list[TranscriptCaptureSpool],
    ingress: IngressQueueClient,
    target_profile: str,
    max_items: int = 20,
    max_parts_per_tick: int = _DEFAULT_MAX_PARTS_PER_TICK,
    requeue_recoverable_quarantine: bool = False,
    lock_ttl_seconds: float = DEFAULT_LOCK_TTL_SECONDS,
    stale_warning_seconds: float = DEFAULT_STALE_WARNING_SECONDS,
    max_transcript_bytes: int | None = None,
) -> dict:
    """Drain multiple independent spools sequentially under one item/part budget.

    No files are copied or dual-written. Each spool keeps its own lock, outbox,
    and delivery checkpoint; the shared budget only bounds this tick.
    """

    if not capture_spools:
        raise ValueError("at least one capture spool is required")
    remaining_items = max(max_items, 0)
    remaining_parts = max(max_parts_per_tick, 0)
    per_spool = []
    totals = Counter()
    network_used = False
    requeued_total = 0
    stale_lock_recovered_count = 0
    stale_spool_warning = False
    stale_spool_count = 0
    last_status = "idle"
    last_error_class = ""
    for index, capture_spool in enumerate(capture_spools, start=1):
        if remaining_items <= 0 or remaining_parts <= 0:
            per_spool.append({"label": f"spool_{index}", "status": "budget_exhausted", "attempted_count": 0})
            continue
        report = drain_transcript_spool_once(
            capture_spool=capture_spool,
            ingress=ingress,
            target_profile=target_profile,
            max_items=remaining_items,
            max_parts_per_tick=remaining_parts,
            requeue_recoverable_quarantine=requeue_recoverable_quarantine,
            lock_ttl_seconds=lock_ttl_seconds,
            stale_warning_seconds=stale_warning_seconds,
            max_transcript_bytes=max_transcript_bytes,
        )
        attempted = int(report.get("attempted_count") or 0)
        parts = int(report.get("queued_part_count") or 0)
        remaining_items = max(remaining_items - attempted, 0)
        remaining_parts = max(remaining_parts - int(report.get("post_attempt_count") or parts), 0)
        network_used = network_used or bool(report.get("network_used"))
        requeued_total += int(report.get("requeued_recoverable_count") or 0)
        if report.get("stale_lock_recovered"):
            stale_lock_recovered_count += 1
        if report.get("stale_spool_warning"):
            stale_spool_warning = True
        stale_spool_count += int(report.get("stale_spool_count") or 0)
        for key in (
            "attempted_count",
            "queued_count",
            "queued_part_count",
            "post_attempt_count",
            "delivery_pending_count",
            "delivery_snapshot_created_count",
            "delivery_snapshot_resumed_count",
            "superseded_pending_count",
            "supersede_failed_count",
            "quarantined_count",
            "retry_pending_count",
            "incremental_ledger_failed_count",
        ):
            totals[key] += int(report.get(key) or 0)
        if report.get("last_status") != "idle":
            last_status = str(report.get("last_status") or "")
        if report.get("last_error_class"):
            last_error_class = str(report.get("last_error_class") or "")
        per_spool.append({
            "label": f"spool_{index}",
            "status": report.get("status"),
            "attempted_count": attempted,
            "queued_count": report.get("queued_count"),
            "queued_part_count": parts,
            "post_attempt_count": report.get("post_attempt_count"),
            "delivery_pending_count": report.get("delivery_pending_count"),
            "delivery_snapshot_created_count": report.get("delivery_snapshot_created_count"),
            "delivery_snapshot_resumed_count": report.get("delivery_snapshot_resumed_count"),
            "superseded_pending_count": report.get("superseded_pending_count"),
            "supersede_failed_count": report.get("supersede_failed_count"),
            "quarantined_count": report.get("quarantined_count"),
            "retry_pending_count": report.get("retry_pending_count"),
            "last_error_class": report.get("last_error_class"),
        })

    status = _drain_status_from_counts(
        retry_pending=totals["retry_pending_count"],
        quarantined=totals["quarantined_count"],
        queued=totals["queued_count"],
        queued_parts=totals["queued_part_count"],
        requeued=requeued_total,
    )
    return {
        "schema_version": DRAIN_SCHEMA_VERSION,
        "status": status,
        "last_status": last_status,
        "spool_count": len(capture_spools),
        "per_spool": per_spool,
        "attempted_count": totals["attempted_count"],
        "queued_count": totals["queued_count"],
        "queued_part_count": totals["queued_part_count"],
        "post_attempt_count": totals["post_attempt_count"],
        "delivery_pending_count": totals["delivery_pending_count"],
        "delivery_snapshot_created_count": totals["delivery_snapshot_created_count"],
        "delivery_snapshot_resumed_count": totals["delivery_snapshot_resumed_count"],
        "superseded_pending_count": totals["superseded_pending_count"],
        "supersede_failed_count": totals["supersede_failed_count"],
        "quarantined_count": totals["quarantined_count"],
        "retry_pending_count": totals["retry_pending_count"],
        "requeued_recoverable_count": requeued_total,
        "incremental_ledger_failed_count": totals["incremental_ledger_failed_count"],
        "stale_lock_recovered_count": stale_lock_recovered_count,
        "stale_spool_warning": stale_spool_warning,
        "stale_spool_count": stale_spool_count,
        "last_error_class": last_error_class,
        "mutation_performed": bool(totals["attempted_count"] or requeued_total),
        "network_used": network_used,
        "raw_locator_printed": False,
        "raw_transcript_printed": False,
    }
