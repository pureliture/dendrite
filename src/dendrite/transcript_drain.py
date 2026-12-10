"""Thin shipper: drain locator-only capture spool to ingress.

One tick is bounded by ``max_items`` items and ``max_parts_per_tick`` POSTs.
Failure classification never re-raises transcript content; non-recoverable
failures are quarantined.
"""
from __future__ import annotations

import json
from collections import Counter
from dataclasses import asdict
from pathlib import Path
from .capture_spool import TranscriptCaptureSpool
from .drain_lock import DEFAULT_LOCK_TTL_SECONDS, DrainLock
from .providers.normalize import validate_capture_request
from .spool_health import DEFAULT_STALE_WARNING_SECONDS, evaluate_stale_spool_warning
from .transcript_ingest import IngressQueueClient
from .transcript_outbox import LEGACY_SNAPSHOT_SCHEMA_VERSION, TranscriptOutbox
from .drain_builder import PackedTranscriptDocument, queue_source
from .drain_utils import classify_error as _classify_error
from .drain_utils import failure_record as _failure_record
from .drain_utils import is_recoverable_error_class as _is_recoverable_error_class
from .drain_utils import sha256 as _sha256

DRAIN_SCHEMA_VERSION = "dendrite_transcript_drain_result.v1"
PARSER_VERSION = "dendrite-thin-transcript-drain.v2"
MAX_DELIVERY_ATTEMPTS = 8
_DEFAULT_MAX_PARTS_PER_TICK = 300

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


def build_drain_document(request: dict) -> PackedTranscriptDocument:
    documents = build_drain_documents(request)
    if len(documents) != 1:
        raise ValueError("transcript_requires_multiple_parts")
    return documents[0]


def build_drain_documents(request: dict) -> list[PackedTranscriptDocument]:
    from .drain_builder import build_drain_documents as _build

    return _build(request)


def _evaluate_warning_safe(root: Path, threshold_seconds: float) -> dict:
    try:
        return evaluate_stale_spool_warning(root, threshold_seconds=threshold_seconds)
    except (OSError, ValueError):
        return {"stale_spool_warning": False, "stale_spool_count": 0, "oldest_age_seconds": 0}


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
) -> dict:
    def empty_report(**updates):
        report = _drain_transcript_spool_once(
            capture_spool=capture_spool, ingress=ingress, target_profile=target_profile,
            max_items=0, max_parts_per_tick=max_parts_per_tick,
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
        report = _drain_transcript_spool_once(
            capture_spool=capture_spool, ingress=ingress, target_profile=target_profile,
            max_items=max_items, max_parts_per_tick=max_parts_per_tick,
            requeue_recoverable_quarantine=requeue_recoverable_quarantine,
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
                )
                for key in (
                    "attempted_count",
                    "queued_count",
                    "queued_part_count",
                    "post_attempt_count",
                    "delivery_pending_count",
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
) -> dict:
    requeued = 0
    if requeue_recoverable_quarantine:
        requeued = capture_spool.requeue_recoverable_quarantine(max_items=max(max_items, 0))
    attempted = queued = queued_parts = delivery_pending = quarantined = retry_pending = post_attempts = 0
    part_budget = max(max_parts_per_tick, 0)
    network_used = False
    last_status = "idle"
    last_error_class = ""

    for _ in range(max(max_items, 0)):
        if part_budget <= 0:
            break
        try:
            claimed = capture_spool.claim_next()
        except FileNotFoundError:
            break
        attempted += 1
        try:
            request = validate_capture_request(json.loads(claimed.read_text(encoding="utf-8")))
            outbox, snapshot_hash, documents, next_part, transport_source = _prepare_delivery(
                capture_spool, claimed, request, target_profile
            )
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
                last_status = str(enqueue.get("status") or "queued") if isinstance(enqueue, dict) else "queued"
            if next_part == len(documents):
                capture_spool.ack(claimed)
                queued += 1
                try:
                    outbox.discard(str(request["request_id"]))
                except OSError:
                    pass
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
        "quarantined_count": quarantined,
        "retry_pending_count": retry_pending,
        "requeued_recoverable_count": requeued,
        "last_error_class": last_error_class,
        "mutation_performed": bool(attempted or requeued),
        "network_used": network_used,
        "raw_locator_printed": False,
        "raw_transcript_printed": False,
    }


def _checkpoint_delivery(
    capture_spool: TranscriptCaptureSpool, claimed: Path, snapshot_hash: str, next_part: int
) -> None:
    try:
        capture_spool.checkpoint_delivery(claimed, snapshot_hash=snapshot_hash, next_part=next_part)
    except OSError as exc:
        raise RuntimeError("delivery_state_unavailable") from exc


def _prepare_delivery(
    capture_spool: TranscriptCaptureSpool, claimed: Path, request: dict, target_profile: str
) -> tuple[TranscriptOutbox, str, list[PackedTranscriptDocument], int, dict[str, str]]:
    try:
        outbox = TranscriptOutbox(capture_spool.root / "outbox")
        snapshot = outbox.load(str(request["request_id"]))
        progress = request.get("delivery")
        if snapshot is None:
            if progress is not None:
                raise ValueError("delivery_snapshot_missing")
            documents = build_drain_documents(request)
            snapshot = outbox.create(
                str(request["request_id"]),
                target_profile=target_profile,
                documents=[asdict(part) for part in documents],
                source=_snapshot_source_if_required(request, documents),
            )
        if snapshot.get("schema_version") == LEGACY_SNAPSHOT_SCHEMA_VERSION:
            transport_source = queue_source(request)
        else:
            transport_source = dict(snapshot.get("source") or {})
        if snapshot["target_profile"] != target_profile:
            raise ValueError("delivery_target_mismatch")
        documents = [PackedTranscriptDocument(**part) for part in snapshot["documents"]]
        if snapshot.get("schema_version") != LEGACY_SNAPSHOT_SCHEMA_VERSION:
            _validate_snapshot_source(transport_source, request, documents)
        next_part = 0
        if progress is not None:
            if not isinstance(progress, dict) or progress.get("snapshot_hash") != snapshot["snapshot_hash"]:
                raise ValueError("delivery_progress_invalid")
            next_part = progress.get("next_part")
            if type(next_part) is not int or not 0 <= next_part <= len(documents):
                raise ValueError("delivery_progress_invalid")
        else:
            _checkpoint_delivery(capture_spool, claimed, snapshot["snapshot_hash"], 0)
        return outbox, snapshot["snapshot_hash"], documents, next_part, transport_source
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
        for key in ("attempted_count", "queued_count", "queued_part_count", "post_attempt_count", "delivery_pending_count", "quarantined_count", "retry_pending_count"):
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
        "quarantined_count": totals["quarantined_count"],
        "retry_pending_count": totals["retry_pending_count"],
        "requeued_recoverable_count": requeued_total,
        "stale_lock_recovered_count": stale_lock_recovered_count,
        "stale_spool_warning": stale_spool_warning,
        "stale_spool_count": stale_spool_count,
        "last_error_class": last_error_class,
        "mutation_performed": bool(totals["attempted_count"] or requeued_total),
        "network_used": network_used,
        "raw_locator_printed": False,
        "raw_transcript_printed": False,
    }
