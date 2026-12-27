"""CLI command handlers."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from .capture import capture_event
from .capture_spool import TranscriptCaptureSpool, count_pending_and_processing
from .drain_trigger import spawn_detached_drain
from .hermes_reconcile import reconcile_hermes_sessions
from .providers.normalize import has_workspace_path, normalize_provider_capture_request
from .session_project_state import default_hermes_session_project_state_path
from .spool_health import evaluate_stale_spool_warning
from .transcript_drain import drain_transcript_spool_once, drain_transcript_spools_once
from .transcript_ingest import IngressQueueClient
from .migrate_runner import migrate, parse_source_root_overrides


def print_json(payload: dict) -> None:
    print(json.dumps(payload, sort_keys=True))


def print_capture_event_result(path) -> None:
    stored = json.loads(path.read_text(encoding="utf-8"))
    print_json(
        {
            "schema_version": "dendrite_capture_result.v1",
            "status": "spooled",
            "event_id": stored["event_id"],
            "provider": stored["provider"],
            "project": stored["project"],
            "event_type": stored["event_type"],
            "content_hash": stored["content_hash"],
            "spool_file": str(path),
        }
    )


def capture_event_from_fixture(args) -> int:
    try:
        payload = json.loads(Path(args.fixture).read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("fixture payload must be a JSON object")
        path = capture_event(payload, spool_root=args.spool)
        print_capture_event_result(path)
        return 0
    except Exception as exc:
        print_json({"status": "capture_error", "error_class": exc.__class__.__name__})
        return 1


def capture_event_from_stdin(args) -> int:
    if not args.stdin_json:
        print_json({"status": "error", "error_class": "stdin_json_required"})
        return 0 if args.non_fatal else 2
    try:
        payload = json.load(sys.stdin)
        if not isinstance(payload, dict):
            raise ValueError("provider payload must be a JSON object")
        payload = {**payload, "provider": args.provider, "project": args.project}
        path = capture_event(payload, spool_root=args.spool)
        print_capture_event_result(path)
        return 0
    except Exception as exc:
        print_json({"status": "capture_error", "error_class": exc.__class__.__name__})
        return 0 if args.non_fatal else 1


def _is_imported_devin_stop_for_claude(payload: dict) -> bool:
    return bool(
        os.environ.get("DEVIN_PROJECT_DIR")
        and payload.get("hook_event_name") == "Stop"
        and isinstance(payload.get("session_id"), str)
        and bool(payload.get("session_id"))
        and isinstance(payload.get("prompt_id"), str)
        and bool(payload.get("prompt_id"))
        and "transcript_path" not in payload
        and "transcriptPath" not in payload
    )


def capture_from_stdin(args) -> int:
    if not args.stdin_json:
        print_json({"status": "error", "error_class": "stdin_json_required"})
        return 0 if args.non_fatal else 2
    try:
        payload = json.load(sys.stdin)
        if not isinstance(payload, dict):
            raise ValueError("provider payload must be a JSON object")
        if args.provider == "claude" and _is_imported_devin_stop_for_claude(payload):
            print_json(
                {
                    "schema_version": "dendrite_transcript_capture_result.v1",
                    "status": "skipped_foreign_hook",
                    "provider": "claude",
                }
            )
            return 0
        if args.require_workspace_path and not has_workspace_path(payload):
            print_json(
                {
                    "schema_version": "dendrite_transcript_capture_result.v1",
                    "status": "skipped_no_workspace_path",
                    "provider": args.provider,
                }
            )
            return 0
        if args.provider == "hermes" and args.hermes_profile:
            payload = {**payload, "hermes_profile": args.hermes_profile}
        if args.provider != "hermes" and not args.project:
            raise ValueError("explicit --project is required for non-hermes transcript capture")
        request = normalize_provider_capture_request(
            args.provider,
            payload,
            project=args.project,
            session_project_state_path=default_hermes_session_project_state_path(args.spool) if args.provider == "hermes" else None,
        )
        if not str((request.get("source_locator") or {}).get("runtime_handle") or ""):
            # An empty handle can never be parsed by any source adapter: every
            # adapter reads strictly through runtime_handle and no drain-time
            # re-resolution exists. Spooling would only manufacture guaranteed
            # quarantine poison, so fail fast like skipped_no_workspace_path.
            print_json(
                {
                    "schema_version": "dendrite_transcript_capture_result.v1",
                    "status": "skipped_no_source_locator",
                    "provider": args.provider,
                    "event_type": request.get("event_type", ""),
                }
            )
            return 0
        path = TranscriptCaptureSpool(args.spool).enqueue(request)
        ingress_url = (getattr(args, "ingress_url", "") or os.environ.get("DENDRITE_INGRESS_URL", "")).strip()
        drain_triggered = False
        if not getattr(args, "no_drain", False) and ingress_url:
            drain_triggered = spawn_detached_drain(
                capture_spool=args.spool,
                ingress_url=ingress_url,
                extra_spool_dirs=tuple(getattr(args, "extra_spool_dir", ()) or ()),
                target_profile=getattr(args, "target_profile", "index-transcript-memory"),
                max_items=getattr(args, "drain_max_items", 20),
                timeout_seconds=getattr(args, "drain_timeout_seconds", 10.0),
            )
        source_locator = request.get("source_locator") or {}
        result = {
            "schema_version": "dendrite_transcript_capture_result.v1",
            "status": "spooled",
            "request_id": request["request_id"],
            "provider": request["provider"],
            "project": request["project"],
            "event_type": request["event_type"],
            "source_locator_hash": source_locator.get("locator_hash", ""),
            "drain_triggered": drain_triggered,
        }
        if request["provider"] != "devin":
            result["spool_file"] = str(path)
        print_json(result)
        return 0
    except Exception as exc:
        print_json(
            {
                "schema_version": "dendrite_transcript_capture_result.v1",
                "status": "capture_error",
                "error_class": exc.__class__.__name__,
            }
        )
        return 0 if args.non_fatal else 1


def hermes_session_reconcile(args) -> int:
    non_fatal = bool(getattr(args, "non_fatal", False))
    try:
        report = reconcile_hermes_sessions(
            spool_root=args.spool,
            hermes_home=str(getattr(args, "hermes_home", "") or "").strip() or None,
            profiles=list(getattr(args, "hermes_profile", []) or []),
            adopt_current=bool(getattr(args, "adopt_current", False)),
            debounce_seconds=args.debounce_seconds,
            starvation_seconds=args.starvation_seconds,
            max_captures=args.max_captures,
            max_range_bytes=args.max_range_bytes,
            max_pending_bytes=args.max_pending_bytes,
            max_transcript_bytes=args.max_transcript_bytes,
            dry_run=bool(args.dry_run),
        )
        ingress_url = (getattr(args, "ingress_url", "") or os.environ.get("DENDRITE_INGRESS_URL", "")).strip()
        drain_triggered = False
        if (
            not args.dry_run
            and not getattr(args, "no_drain", False)
            and ingress_url
            and int(report.get("captures_enqueued") or 0) > 0
        ):
            drain_triggered = spawn_detached_drain(
                capture_spool=args.spool,
                ingress_url=ingress_url,
                extra_spool_dirs=tuple(getattr(args, "extra_spool_dir", ()) or ()),
                target_profile=getattr(args, "target_profile", "index-transcript-memory"),
                max_items=getattr(args, "drain_max_items", 20),
                timeout_seconds=getattr(args, "drain_timeout_seconds", 10.0),
                max_transcript_bytes=getattr(args, "max_transcript_bytes", None),
            )
        report["drain_triggered"] = drain_triggered
        print_json(report)
        status = str(report.get("status") or "")
        if status == "ok":
            return 0
        # circuit_open은 보호적 중단이지만 capture가 멈춘 상태다. 운영 monitoring이
        # exit code만으로도 감지할 수 있도록 별도 code(3)를 쓴다. JSON status가 1차 신호다.
        if status == "circuit_open":
            return 0 if non_fatal else 3
        return 0 if non_fatal else 1
    except Exception as exc:
        print_json(
            {
                "schema_version": "dendrite_hermes_session_reconcile_result.v1",
                "status": "reconcile_error",
                "error_class": exc.__class__.__name__,
                "drain_triggered": False,
            }
        )
        return 0 if non_fatal else 1


def transcript_migrate(args) -> int:
    try:
        roots = parse_source_root_overrides(args.source_root)
        report = migrate(
            spool_root=args.spool,
            roots=roots,
            project=args.project,
            providers=args.provider,
            hermes_profiles=args.hermes_profile,
            limit=args.limit,
            dry_run=args.dry_run,
        )
        print_json(report)
        return 0
    except Exception as exc:
        print_json(
            {
                "schema_version": "dendrite_transcript_migrate_result.v1",
                "status": "migrate_error",
                "error_class": exc.__class__.__name__,
            }
        )
        return 1


def _resolve_catchup_spools(args) -> list[str]:
    spool_args = [str(s).strip() for s in (getattr(args, "spool_dir", ()) or ()) if str(s or "").strip()]
    primary = str(getattr(args, "capture_spool", "") or "").strip()
    if not primary and spool_args:
        primary = spool_args.pop(0)
    if not primary:
        return []
    ordered: list[str] = [primary]
    seen: set[str] = {primary}
    for entry in [*spool_args, *(getattr(args, "extra_spool_dir", ()) or ())]:
        cleaned = str(entry or "").strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            ordered.append(cleaned)
    return ordered


def _evaluate_spools_warning(spool_paths: list[str], threshold_seconds: float) -> tuple[bool, int]:
    any_warning = False
    total_stale = 0
    for spool_path in spool_paths:
        path = Path(spool_path)
        if not path.is_dir():
            continue
        warning = evaluate_stale_spool_warning(path, threshold_seconds=threshold_seconds)
        if warning.get("stale_spool_warning"):
            any_warning = True
        total_stale += int(warning.get("stale_spool_count") or 0)
    return any_warning, total_stale


def transcript_catchup(args) -> int:
    non_fatal = bool(getattr(args, "non_fatal", False))
    try:
        spool_paths = _resolve_catchup_spools(args)
        if not spool_paths:
            print_json(
                {
                    "schema_version": "dendrite_transcript_catchup_result.v1",
                    "status": "error",
                    "error_class": "spool_required",
                    "drain_triggered": False,
                }
            )
            return 0 if non_fatal else 2

        total_pending = 0
        total_processing = 0
        for spool_path in spool_paths:
            pending_c, processing_c = count_pending_and_processing(spool_path)
            total_pending += pending_c
            total_processing += processing_c

        stale_threshold = float(getattr(args, "stale_warning_seconds", 86400.0))
        if total_pending + total_processing == 0:
            stale_warning, stale_count = _evaluate_spools_warning(spool_paths, stale_threshold)
            print_json(
                {
                    "schema_version": "dendrite_transcript_catchup_result.v1",
                    "status": "idle",
                    "spool_count": len(spool_paths),
                    "pending_count": 0,
                    "processing_count": 0,
                    "drain_triggered": False,
                    "network_used": False,
                    "stale_spool_warning": stale_warning,
                    "stale_spool_count": stale_count,
                }
            )
            return 0

        ingress_url = (getattr(args, "ingress_url", "") or os.environ.get("DENDRITE_INGRESS_URL", "")).strip()
        if not ingress_url:
            stale_warning, stale_count = _evaluate_spools_warning(spool_paths, stale_threshold)
            print_json(
                {
                    "schema_version": "dendrite_transcript_catchup_result.v1",
                    "status": "error",
                    "error_class": "ingress_url_required",
                    "spool_count": len(spool_paths),
                    "pending_count": total_pending,
                    "processing_count": total_processing,
                    "drain_triggered": False,
                    "stale_spool_warning": stale_warning,
                    "stale_spool_count": stale_count,
                }
            )
            return 0 if non_fatal else 2

        target_profile = getattr(args, "target_profile", "index-transcript-memory")
        max_items = int(getattr(args, "max_items", 20))
        timeout_seconds = float(getattr(args, "timeout_seconds", 10.0))
        lock_ttl_seconds = float(getattr(args, "lock_ttl_seconds", 600.0))

        if getattr(args, "sync", False):
            ingress = IngressQueueClient(base_url=ingress_url, timeout_seconds=timeout_seconds)
            if len(spool_paths) > 1:
                report = drain_transcript_spools_once(
                    capture_spools=[TranscriptCaptureSpool(p) for p in spool_paths],
                    ingress=ingress,
                    target_profile=target_profile,
                    max_items=max_items,
                    lock_ttl_seconds=lock_ttl_seconds,
                    stale_warning_seconds=stale_threshold,
                )
            else:
                report = drain_transcript_spool_once(
                    capture_spool=TranscriptCaptureSpool(spool_paths[0]),
                    ingress=ingress,
                    target_profile=target_profile,
                    max_items=max_items,
                    lock_ttl_seconds=lock_ttl_seconds,
                    stale_warning_seconds=stale_threshold,
                )
            print_json(report)
            if report["status"] in {"idle", "queued", "requeued"}:
                return 0
            return 0 if non_fatal else 1

        stale_warning, stale_count = _evaluate_spools_warning(spool_paths, stale_threshold)
        triggered = spawn_detached_drain(
            capture_spool=spool_paths[0],
            ingress_url=ingress_url,
            extra_spool_dirs=tuple(spool_paths[1:]),
            target_profile=target_profile,
            max_items=max_items,
            timeout_seconds=timeout_seconds,
            lock_ttl_seconds=lock_ttl_seconds,
            stale_warning_seconds=stale_threshold,
        )
        print_json(
            {
                "schema_version": "dendrite_transcript_catchup_result.v1",
                "status": "triggered" if triggered else "trigger_failed",
                "spool_count": len(spool_paths),
                "pending_count": total_pending,
                "processing_count": total_processing,
                "drain_triggered": triggered,
                "network_used": False,
                "stale_spool_warning": stale_warning,
                "stale_spool_count": stale_count,
            }
        )
        return 0 if (triggered or non_fatal) else 1
    except Exception as exc:
        print_json(
            {
                "schema_version": "dendrite_transcript_catchup_result.v1",
                "status": "catchup_error",
                "error_class": exc.__class__.__name__,
                "drain_triggered": False,
            }
        )
        return 0 if non_fatal else 1
