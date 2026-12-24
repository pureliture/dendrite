"""CLI entry point."""
from __future__ import annotations

import json
import sys  # noqa: F401 -- monkeypatch surface

from .cli_handlers import (
    capture_event_from_fixture,
    capture_event_from_stdin,
    capture_from_stdin,
    hermes_session_reconcile,
    print_json,
    transcript_catchup,
    transcript_migrate,
)
from .cli_parser import build_parser
from .providers.doctor import build_provider_doctor_report
from .providers.hook_plan import build_provider_hook_plan
from .source_catalog import resolve_source_ref, scan_source_catalog
from .capture_spool import TranscriptCaptureSpool
from .spool_maintenance import build_hook_doctor_report, coalesce_spool_duplicates, requeue_quarantine
from .spool_retention import (
    SpoolRetentionPolicy,
    disabled_spool_retention_summary,
    run_spool_retention_maintenance,
)
from .transcript_drain import drain_transcript_spool_once, drain_transcript_spools_once
from .raw_cli import raw_capture_command, raw_catchup_command, raw_credential_command, raw_drain_command, raw_quarantine_command
from .transcript_ingest import IngressQueueClient


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.version:
        print(__version__)
        return 0

    if args.show_boundary:
        print("provider hook -> locator-only spool -> thin shipper -> POST 18080")
        return 0

    if args.command == "capture-fixture":
        return capture_event_from_fixture(args)

    if args.command == "capture":
        return capture_event_from_stdin(args)

    if args.command == "provider":
        if args.provider_command == "doctor":
            print(json.dumps(build_provider_doctor_report(), ensure_ascii=False, sort_keys=True))
            return 0
        if args.provider_command == "hook-plan":
            print(
                json.dumps(
                    build_provider_hook_plan(
                        provider=args.provider,
                        action=args.action,
                        project=args.project,
                        capture_spool=args.capture_spool,
                        ingress_url=args.ingress_url,
                    ),
                    ensure_ascii=False,
                    sort_keys=True,
                )
            )
            return 0

    if args.command == "transcript-capture":
        return capture_from_stdin(args)

    if args.command == "transcript-catchup":
        return transcript_catchup(args)

    if args.command == "spool-coalesce":
        if args.apply and args.dry_run:
            print_json({"status": "error", "error_class": "conflicting_mode"})
            return 2
        report = coalesce_spool_duplicates(args.spool_dir, apply=bool(args.apply))
        print_json(report)
        return 0 if report.get("move_failed_count", 0) == 0 else 1

    if args.command == "quarantine-requeue":
        if args.apply and args.dry_run:
            print_json({"status": "error", "error_class": "dry_run_and_apply_are_mutually_exclusive"})
            return 2
        if args.max_items <= 0:
            print_json({"status": "error", "error_class": "max_items_must_be_positive"})
            return 2
        report = requeue_quarantine(
            args.spool_dir,
            apply=args.apply,
            providers=args.provider,
            error_classes=args.error_class,
            max_items=args.max_items,
            require_parse_ok=args.require_parse_ok,
            require_project_evidence=args.require_project_evidence,
        )
        print_json(report)
        return 1 if report.get("move_failed_count") or report.get("lock_unavailable") else 0

    if args.command == "hook-doctor":
        report = build_hook_doctor_report(args.spool_dir, project_roots=args.project_root)
        print_json(report)
        return 0

    if args.command == "transcript-migrate":
        return transcript_migrate(args)

    if args.command == "hermes-session-reconcile":
        return hermes_session_reconcile(args)

    if args.command == "source-catalog":
        if args.source_catalog_command == "scan":
            report = scan_source_catalog(
                root=args.root,
                root_id=args.root_id,
                device_id=args.device_id,
                public_out=args.public_out,
                private_index=args.private_index,
                sync_policy=args.sync_policy,
                permission_scope=args.permission_scope,
                limit=args.limit,
            )
            print(json.dumps(report, sort_keys=True))
            return 0
        if args.source_catalog_command == "resolve":
            report = resolve_source_ref(
                private_index=args.private_index,
                source_ref_id=args.source_ref_id,
                requesting_device_id=args.requesting_device_id,
                approval_ref=args.approval_ref,
                expected_content_hash=args.expected_content_hash,
                max_bytes=args.max_bytes,
            )
            print(json.dumps(report, sort_keys=True))
            return 0

    if args.command == "transcript-drain":
        if not args.once:
            print_json({"status": "error", "error_class": "once_required"})
            return 2
        spool_args = list(args.spool_dir or [])
        primary_spool = args.capture_spool or (spool_args.pop(0) if spool_args else "")
        if not primary_spool:
            print_json({"status": "error", "error_class": "spool_required"})
            return 2
        extra_spools = [*spool_args, *(args.extra_spool_dir or [])]
        retention_policy = None
        if args.spool_retention:
            try:
                retention_policy = SpoolRetentionPolicy(
                    acked_max_age_seconds=args.spool_retention_acked_max_age_seconds,
                    acked_max_items=args.spool_retention_acked_max_items,
                    orphan_snapshot_min_age_seconds=args.spool_retention_orphan_snapshot_min_age_seconds,
                    max_reap_items=args.spool_retention_max_items,
                )
            except ValueError:
                print_json({"status": "error", "error_class": "invalid_spool_retention_policy"})
                return 2
        ingress = IngressQueueClient(base_url=args.ingress_url, timeout_seconds=args.timeout_seconds)
        if extra_spools:
            spools = [TranscriptCaptureSpool(primary_spool), *map(TranscriptCaptureSpool, extra_spools)]
            report = drain_transcript_spools_once(
                capture_spools=spools,
                ingress=ingress,
                target_profile=args.target_profile,
                max_items=args.max_items,
                requeue_recoverable_quarantine=args.requeue_recoverable_quarantine,
                lock_ttl_seconds=args.lock_ttl_seconds,
                stale_warning_seconds=args.stale_warning_seconds,
                max_transcript_bytes=args.max_transcript_bytes,
            )
        else:
            report = drain_transcript_spool_once(
                capture_spool=TranscriptCaptureSpool(primary_spool),
                ingress=ingress,
                target_profile=args.target_profile,
                max_items=args.max_items,
                requeue_recoverable_quarantine=args.requeue_recoverable_quarantine,
                lock_ttl_seconds=args.lock_ttl_seconds,
                stale_warning_seconds=args.stale_warning_seconds,
                max_transcript_bytes=args.max_transcript_bytes,
            )
        retention_roots = []
        seen_retention_roots = set()
        for root in [primary_spool, *extra_spools]:
            if root not in seen_retention_roots:
                seen_retention_roots.add(root)
                retention_roots.append(root)
        if retention_policy is None:
            retention_report = disabled_spool_retention_summary()
        else:
            retention_report = run_spool_retention_maintenance(
                retention_roots,
                policy=retention_policy,
                lock_ttl_seconds=args.lock_ttl_seconds,
            )
        report["spool_retention"] = retention_report
        report["mutation_performed"] = bool(report.get("mutation_performed")) or bool(
            retention_report.get("mutation_performed")
        )
        print_json(report)
        return 0 if report["status"] in {"idle", "queued", "requeued"} else 1

    if args.command == "raw-archive-capture":
        return raw_capture_command(args)

    if args.command == "raw-archive-catchup":
        return raw_catchup_command(args)

    if args.command == "raw-archive-drain":
        return raw_drain_command(args)

    if args.command == "raw-archive-credential":
        return raw_credential_command(args)

    if args.command == "raw-archive-quarantine":
        return raw_quarantine_command(args)

    parser.print_help()
    return 0
