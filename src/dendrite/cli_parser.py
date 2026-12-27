"""CLI argument parsing."""
from __future__ import annotations

from argparse import SUPPRESS, ArgumentParser, BooleanOptionalAction

from .drain_lock import DEFAULT_LOCK_TTL_SECONDS
from .hermes_reconcile import (
    DEFAULT_DEBOUNCE_SECONDS,
    DEFAULT_MAX_CAPTURES,
    DEFAULT_MAX_PENDING_BYTES,
    DEFAULT_MAX_RANGE_BYTES,
    DEFAULT_STARVATION_SECONDS,
)
from .providers.registry import supported_names
from .migrate_runner import MIGRATION_PROVIDERS
from .spool_health import DEFAULT_STALE_WARNING_SECONDS
from .spool_retention import (
    DEFAULT_ACKED_MAX_AGE_SECONDS,
    DEFAULT_ACKED_MAX_ITEMS,
    DEFAULT_ORPHAN_SNAPSHOT_MIN_AGE_SECONDS,
    DEFAULT_REAP_MAX_ITEMS,
)
from .raw_drain import default_max_attempts, default_max_bytes, default_timeout_seconds
from .transcript_drain import default_max_transcript_bytes


def _add_capture_args(parser: ArgumentParser, *, enforce_provider_choices: bool = False) -> None:
    parser.add_argument(
        "--provider",
        default="",
        choices=list(supported_names()) if enforce_provider_choices else None,
    )
    parser.add_argument("--source-path", default="")
    parser.add_argument("--session-id", default="")
    parser.add_argument("--provider-runtime", default="", help="positive runtime-origin token supplied by a trusted dispatcher")
    parser.add_argument("--machine-id", default="")
    parser.add_argument("--credential-file", default="")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"])
    parser.add_argument("--spool", required=True)
    parser.add_argument("--stdin-json", action="store_true")
    parser.add_argument("--non-fatal", action="store_true")
    parser.add_argument("--allowed-root", action="append", default=[])


def _add_drain_args(parser: ArgumentParser) -> None:
    parser.add_argument("--once", action="store_true", help="run one bounded drain tick")
    parser.add_argument("--spool", required=True)
    parser.add_argument("--ingress-url", required=True)
    parser.add_argument("--provider", default="", help="drain only entries for this provider")
    parser.add_argument("--credential-file", default="")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"])
    parser.add_argument("--machine-id", default="")
    parser.add_argument("--allowed-root", action="append", default=[])
    parser.add_argument("--max-items", type=int, default=5)
    parser.add_argument("--timeout-seconds", type=float, default=default_timeout_seconds())
    parser.add_argument("--max-attempts", type=int, default=default_max_attempts())
    parser.add_argument("--max-bytes", type=int, default=default_max_bytes())


def _add_credential_args(parser: ArgumentParser) -> None:
    parser.add_argument("--credential-file", default="")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"])


def _add_status_args(parser: ArgumentParser) -> None:
    """Args shared by the credential/status surface (token-free metadata)."""
    _add_credential_args(parser)


def _add_requeue_args(parser: ArgumentParser) -> None:
    parser.add_argument("--hash", action="append", default=[])
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="report only; this is the default")
    parser.add_argument("--apply", action="store_true", help="move selected entries to pending")


def _add_quarantine_args(parser: ArgumentParser) -> None:
    parser.add_argument("--spool", required=True)


def build_parser() -> ArgumentParser:
    parser = ArgumentParser(
        prog="dendrite",
        description="Mac thin-client for provider capture, local spool, and neurons ingress enqueue.",
    )
    parser.add_argument("--version", action="store_true", help="print the dendrite version and exit")
    parser.add_argument(
        "--show-boundary",
        action="store_true",
        help="print the current client responsibility boundary and exit",
    )
    subparsers = parser.add_subparsers(dest="command")

    capture_fixture = subparsers.add_parser("capture-fixture", help="spool a minimized event from a JSON fixture")
    capture_fixture.add_argument("--fixture", required=True)
    capture_fixture.add_argument("--spool", required=True)

    capture_event_stdin = subparsers.add_parser("capture", help="spool a minimized event from stdin JSON")
    capture_event_stdin.add_argument("--provider", required=True)
    capture_event_stdin.add_argument("--project", required=True)
    capture_event_stdin.add_argument("--spool", required=True)
    capture_event_stdin.add_argument("--stdin-json", action="store_true")
    capture_event_stdin.add_argument("--non-fatal", action="store_true")

    provider = subparsers.add_parser("provider", help="provider hook planning utilities")
    provider_subparsers = provider.add_subparsers(dest="provider_command")
    provider_subparsers.add_parser("doctor", help="print provider contract readiness")
    hook_plan = provider_subparsers.add_parser("hook-plan", help="print a non-mutating provider hook plan")
    hook_plan.add_argument("--provider", required=True, choices=list(supported_names()))
    hook_plan.add_argument("--action", required=True, choices=["install", "uninstall"])
    hook_plan.add_argument("--project", default="<project>")
    hook_plan.add_argument("--capture-spool", default="<private-transcript-capture-spool>")
    hook_plan.add_argument("--ingress-url", default="<approved-ingress-url>")

    capture = subparsers.add_parser("transcript-capture", help="enqueue a provider locator-only capture request")
    capture.add_argument("--provider", required=True, choices=list(supported_names()))
    capture.add_argument("--project", default="", help="explicit fallback project label; required for non-hermes providers")
    capture.add_argument("--spool", required=True)
    capture.add_argument("--stdin-json", action="store_true", help="read provider hook payload JSON from stdin")
    capture.add_argument("--non-fatal", action="store_true", help="return success after reporting capture errors")
    capture.add_argument("--kickstart-label", default="", help=SUPPRESS)
    capture.add_argument("--hermes-profile", default="", help="Hermes profile name for profile-scoped capture")
    capture.add_argument("--require-workspace-path", action="store_true", help="skip capture when provider payload has no usable workspace path")
    capture.add_argument("--ingress-url", default="", help="optional approved ingress URL for detached one-shot drain; falls back to DENDRITE_INGRESS_URL")
    capture.add_argument("--no-drain", action="store_true", help="spool only without spawning a detached drain")
    capture.add_argument("--drain-max-items", type=int, default=20)
    capture.add_argument("--drain-timeout-seconds", type=float, default=10.0)
    capture.add_argument("--target-profile", default="index-transcript-memory")
    capture.add_argument("--extra-spool-dir", action="append", default=[], help="additional spool root for detached drain; repeatable")

    drain = subparsers.add_parser("transcript-drain", help="drain locator-only transcript capture spool to ingress")
    drain.add_argument("--once", action="store_true", help="run one bounded drain tick")
    drain.add_argument("--capture-spool", help="primary capture spool root; required unless --spool-dir is used")
    drain.add_argument("--spool-dir", action="append", default=[], help="spool root for one shared bounded drain budget; repeatable")
    drain.add_argument("--extra-spool-dir", action="append", default=[], help="additional spool root after --capture-spool for one shared bounded drain budget; repeatable")
    drain.add_argument("--ingress-url", required=True)
    drain.add_argument("--target-profile", default="index-transcript-memory")
    drain.add_argument("--max-items", type=int, default=20, help="maximum capture requests per tick; multipart POSTs use the internal bounded part budget")
    drain.add_argument("--max-transcript-bytes", type=int, default=default_max_transcript_bytes(), help="per-capture transcript circuit breaker before an outbox snapshot is written")
    drain.add_argument("--timeout-seconds", type=float, default=10.0)
    drain.add_argument("--requeue-recoverable-quarantine", action="store_true")
    drain.add_argument("--lock-ttl-seconds", type=float, default=DEFAULT_LOCK_TTL_SECONDS)
    drain.add_argument("--stale-warning-seconds", type=float, default=DEFAULT_STALE_WARNING_SECONDS)
    drain.add_argument(
        "--spool-retention",
        action=BooleanOptionalAction,
        default=True,
        help="run bounded local terminal-residue retention after the drain tick",
    )
    drain.add_argument(
        "--spool-retention-acked-max-age-seconds",
        type=float,
        default=DEFAULT_ACKED_MAX_AGE_SECONDS,
        help="maximum terminal-state age for acked capture residue",
    )
    drain.add_argument(
        "--spool-retention-acked-max-items",
        type=int,
        default=DEFAULT_ACKED_MAX_ITEMS,
        help="maximum acked capture residue files retained per spool",
    )
    drain.add_argument(
        "--spool-retention-orphan-snapshot-min-age-seconds",
        type=float,
        default=DEFAULT_ORPHAN_SNAPSHOT_MIN_AGE_SECONDS,
        help="minimum age before an unreachable delivery snapshot may be reaped",
    )
    drain.add_argument(
        "--spool-retention-max-items",
        type=int,
        default=DEFAULT_REAP_MAX_ITEMS,
        help="maximum residue mutation attempts per spool in one drain tick",
    )

    reconcile = subparsers.add_parser("hermes-session-reconcile", help="enqueue cursor-incremental Hermes session capture windows")
    reconcile.add_argument("--spool", required=True)
    reconcile.add_argument("--hermes-home", default="", help="Hermes home or one state.db; defaults to ~/.hermes")
    reconcile.add_argument("--hermes-profile", action="append", default=[], help="limit to this Hermes profile; repeatable")
    reconcile.add_argument("--adopt-current", action="store_true", help="operator opt-in: treat current store as already delivered without backfilling history")
    reconcile.add_argument("--debounce-seconds", type=float, default=DEFAULT_DEBOUNCE_SECONDS)
    reconcile.add_argument("--starvation-seconds", type=float, default=DEFAULT_STARVATION_SECONDS,
                           help="maximum time a debounce-skipped hot profile may go unscanned before the debounce is overridden")
    reconcile.add_argument("--max-captures", type=int, default=DEFAULT_MAX_CAPTURES)
    reconcile.add_argument("--max-range-bytes", type=int, default=DEFAULT_MAX_RANGE_BYTES)
    reconcile.add_argument("--max-pending-bytes", type=int, default=DEFAULT_MAX_PENDING_BYTES)
    reconcile.add_argument("--max-transcript-bytes", type=int, default=default_max_transcript_bytes())
    reconcile.add_argument("--dry-run", action="store_true")
    reconcile.add_argument("--non-fatal", action="store_true")
    reconcile.add_argument("--ingress-url", default="", help="optional approved ingress URL for detached one-shot drain; falls back to DENDRITE_INGRESS_URL")
    reconcile.add_argument("--no-drain", action="store_true")
    reconcile.add_argument("--drain-max-items", type=int, default=20)
    reconcile.add_argument("--drain-timeout-seconds", type=float, default=10.0)
    reconcile.add_argument("--target-profile", default="index-transcript-memory")
    reconcile.add_argument("--extra-spool-dir", action="append", default=[], help="additional spool root for detached drain; repeatable")

    catchup = subparsers.add_parser("transcript-catchup", help="check pending/processing spools on session start and trigger drain if needed")
    catchup.add_argument("--spool", "--capture-spool", dest="capture_spool", default="", help="primary capture spool root")
    catchup.add_argument("--spool-dir", action="append", default=[], help="spool root to inspect and drain; repeatable")
    catchup.add_argument("--extra-spool-dir", action="append", default=[], help="additional spool root after primary spool; repeatable")
    catchup.add_argument("--ingress-url", default="", help="approved ingress URL; falls back to DENDRITE_INGRESS_URL")
    catchup.add_argument("--target-profile", default="index-transcript-memory")
    catchup.add_argument("--max-items", type=int, default=20)
    catchup.add_argument("--timeout-seconds", type=float, default=10.0)
    catchup.add_argument("--lock-ttl-seconds", type=float, default=DEFAULT_LOCK_TTL_SECONDS)
    catchup.add_argument("--stale-warning-seconds", type=float, default=DEFAULT_STALE_WARNING_SECONDS)
    catchup.add_argument("--sync", action="store_true", help="run bounded drain synchronously instead of spawning a detached process")
    catchup.add_argument("--non-fatal", action="store_true", help="return zero after reporting catch-up errors")

    coalesce = subparsers.add_parser("spool-coalesce", help="report or preserve duplicate pending capture requests")
    coalesce.add_argument("--spool-dir", required=True)
    coalesce.add_argument("--dry-run", action="store_true", help="report only; this is the default")
    coalesce.add_argument("--apply", action="store_true", help="move older duplicates into rollback-preserving coalesced/")

    requeue = subparsers.add_parser("quarantine-requeue", help="selectively requeue bounded recoverable quarantine captures")
    requeue.add_argument("--spool-dir", required=True, help="capture spool root to inspect or mutate with --apply")
    requeue.add_argument("--provider", action="append", default=[], help="provider filter; repeatable")
    requeue.add_argument("--error-class", action="append", default=[], help="quarantine error class filter; repeatable")
    requeue.add_argument("--dry-run", action="store_true", help="report only; this is the default")
    requeue.add_argument("--apply", action="store_true", help="move selected quarantine entries to pending")
    requeue.add_argument("--max-items", type=int, default=100, help="maximum sessions requeued in one apply; must be positive")
    requeue.add_argument("--require-parse-ok", action=BooleanOptionalAction, default=True, help="select only entries that pass the current parser")
    requeue.add_argument("--require-project-evidence", action=BooleanOptionalAction, default=True, help="select only entries with non-fallback project evidence")

    hook_doctor = subparsers.add_parser("hook-doctor", help="read-only aggregate diagnostics for spools and provider hooks")
    hook_doctor.add_argument("--spool-dir", action="append", required=True, help="spool root to inspect; repeatable for current/legacy roots")
    hook_doctor.add_argument("--project-root", action="append", default=[], help="project root whose project-scoped hook files should be inspected; repeatable")

    migrate_cmd = subparsers.add_parser(
        "transcript-migrate",
        help="bulk-spool locator-only capture requests for all historical provider sessions",
    )
    migrate_cmd.add_argument("--spool", required=True)
    migrate_cmd.add_argument("--project", default="", help="fallback project label; neurons re-resolves authority")
    migrate_cmd.add_argument("--provider", action="append", choices=list(MIGRATION_PROVIDERS), help="limit to provider(s); repeatable")
    migrate_cmd.add_argument("--source-root", action="append", help="override a provider source root as provider=/path; repeatable")
    migrate_cmd.add_argument("--hermes-profile", action="append", help="limit Hermes migration to profile(s); repeatable")
    migrate_cmd.add_argument("--limit", type=int, help="max sessions per provider (smoke runs)")
    migrate_cmd.add_argument("--dry-run", action="store_true", help="enumerate and count without spooling")

    source_catalog = subparsers.add_parser("source-catalog", help="local SourceRef catalog utilities")
    source_subparsers = source_catalog.add_subparsers(dest="source_catalog_command")
    source_scan = source_subparsers.add_parser("scan", help="write public SourceRef metadata and a private local index")
    source_scan.add_argument("--root", required=True)
    source_scan.add_argument("--root-id", required=True)
    source_scan.add_argument("--device-id", required=True)
    source_scan.add_argument("--public-out", required=True)
    source_scan.add_argument("--private-index", required=True)
    source_scan.add_argument("--sync-policy", default="metadata_only")
    source_scan.add_argument("--permission-scope", default="project")
    source_scan.add_argument("--limit", type=int)
    source_resolve = source_subparsers.add_parser("resolve", help="resolve a SourceRef from the private same-device index")
    source_resolve.add_argument("--private-index", required=True)
    source_resolve.add_argument("--source-ref-id", required=True)
    source_resolve.add_argument("--requesting-device-id", required=True)
    source_resolve.add_argument("--approval-ref", default="")
    source_resolve.add_argument("--expected-content-hash", default="")
    source_resolve.add_argument("--max-bytes", type=int, default=4096)


    raw_capture = subparsers.add_parser("raw-archive-capture", help="spool a locator-only raw archive capture (never reads the source)")
    _add_capture_args(raw_capture, enforce_provider_choices=True)

    raw_drain = subparsers.add_parser("raw-archive-drain", help="drain raw archive spool to POST /v1/raw-archive/enqueue")
    _add_drain_args(raw_drain)

    raw_catchup = subparsers.add_parser("raw-archive-catchup", help="spool hermes sessions missing from the raw spool (hook safety net)")
    raw_catchup.add_argument("--spool", required=True)
    raw_catchup.add_argument("--hermes-home", default="", help="hermes home dir or a state.db file; defaults to HERMES_HOME or ~/.hermes")
    raw_catchup.add_argument("--hermes-profile", action="append", default=[], help="limit to this profile; repeatable")
    raw_catchup.add_argument("--machine-id", default="")
    raw_catchup.add_argument("--credential-file", default="")
    raw_catchup.add_argument("--credential-backend", default="file", choices=["file", "keychain"])
    raw_catchup.add_argument("--allowed-root", action="append", default=[])
    raw_catchup.add_argument("--limit", type=int, default=500, help="max newly spooled sessions per run")
    raw_catchup.add_argument("--dry-run", action="store_true", help="report only; spool nothing")
    raw_catchup.add_argument("--non-fatal", action="store_true", help="return zero after reporting catch-up errors")

    raw_credential = subparsers.add_parser("raw-archive-credential", help="manage the per-machine raw archive ingress credential")
    _add_credential_args(raw_credential)
    credential_subparsers = raw_credential.add_subparsers(dest="raw_credential_command")
    credential_set = credential_subparsers.add_parser("set", help="create or replace the machine credential")
    credential_set.add_argument("--machine-id", default="")
    credential_set.add_argument("--token-stdin", action="store_true", help="read the token from stdin instead of generating one")
    credential_subparsers.add_parser("rotate", help="replace the token and bump its generation")
    credential_subparsers.add_parser("revoke", help="revoke the stored token")
    credential_subparsers.add_parser("status", help="print token-free credential metadata")

    raw_quarantine = subparsers.add_parser("raw-archive-quarantine", help="list or requeue raw archive quarantine entries")
    _add_quarantine_args(raw_quarantine)
    quarantine_subparsers = raw_quarantine.add_subparsers(dest="raw_quarantine_command")
    quarantine_subparsers.add_parser("list", help="list quarantine entries (hashes/reasons only)")
    quarantine_requeue = quarantine_subparsers.add_parser("requeue", help="move selected quarantine entries back to pending")
    _add_requeue_args(quarantine_requeue)
    return parser
