"""CLI handlers and standalone entrypoints for the raw-archive lane.

Output is hash/reason metadata only: no source paths, session ids,
source bodies, or credential material are printed.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .cli_handlers import print_json
from .cli_parser import (
    _add_capture_args as _cli_add_capture_args,
    _add_credential_args as _cli_add_credential_args,
    _add_drain_args as _cli_add_drain_args,
    _add_quarantine_args as _cli_add_quarantine_args,
    _add_requeue_args as _cli_add_requeue_args,
    _add_status_args as _cli_add_status_args,
)
from .hermes_profiles import discover_hermes_profile_stores, slug_hermes_profile
from .providers.locators import (
    explicit_provider_session_locator,
    provider_session_id,
    resolve_devin_session_locator,
    trusted_devin_session_db_path,
    validate_trusted_devin_store_path,
)
from .providers.normalize import resolve_provider_source_locator
from .providers.registry import is_known_provider
from .raw_capture_classification import build_rejection_observability
from .raw_capture_witness import (
    CAPTURE_DEDUPLICATED,
    CAPTURE_REJECTED,
    CAPTURE_SPOOL_FAILED,
    CAPTURE_SPOOLED,
    try_append_capture_witness,
)
from .raw_credential import CredentialMissing, RawCredentialStore
from .raw_drain import drain_raw_archive_spool_once
from .raw_spool import (
    RawArchiveSpool,
    build_capture_request,
    safe_error_token,
)
from .source_adapters.hermes import enumerate_hermes_sessions


def _error_class(exc: Exception) -> str:
    return safe_error_token(str(exc), "capture_failed")


def _stdin_session_id(provider: str, fields: dict) -> str:
    generic = str(fields.get("session_id") or fields.get("sessionId") or fields.get("sessionID") or "")
    return generic or provider_session_id(provider, fields)


def _devin_raw_source_path(explicit_source_path: str) -> str:
    trusted = trusted_devin_session_db_path()
    if explicit_source_path:
        validate_trusted_devin_store_path(Path(explicit_source_path).expanduser())
    return resolve_devin_session_locator() or str(trusted)


def _payload_source_path(provider: str, fields: dict) -> str:
    if provider == "devin":
        return ""
    direct = fields.get("source_path")
    if isinstance(direct, str) and direct:
        return direct
    explicit = explicit_provider_session_locator(provider, fields)
    if explicit:
        return explicit
    if provider == "hermes":
        # Keep the raw SQLite fallback's profile-aware store selection.
        return ""
    return resolve_provider_source_locator(provider, fields)


def _read_capture_fields(args) -> dict:
    fields: dict = {}
    if getattr(args, "stdin_json", False):
        fields = json.loads(sys.stdin.read() or "{}")
        if not isinstance(fields, dict):
            raise ValueError("invalid_capture_request")
    return fields


def _capture_payload_from_args(args, fields: dict | None = None) -> dict:
    if fields is None:
        fields = _read_capture_fields(args)
    provider = getattr(args, "provider", "") or str(fields.get("provider") or "")
    session_id = getattr(args, "session_id", "") or _stdin_session_id(provider, fields)
    source_path = getattr(args, "source_path", "") or ""
    if provider == "devin":
        source_path = _devin_raw_source_path(source_path)
    elif not source_path:
        source_path = _payload_source_path(provider, fields)
    machine_id = str(getattr(args, "machine_id", "") or "").strip()
    if not machine_id:
        machine_id = str(fields.get("machine_id") or "").strip()
    if not machine_id:
        # Credential store outranks the host-derived fallback in
        # build_capture_request: the server derives its expected
        # machine_id from the credential, so spool entries must match it
        # or drain is rejected with 403. Empty explicit arg (e.g. an env
        # var the hook passed through) must not skip this step.
        machine_id = _credential_store(args).peek_machine_id()
    return build_capture_request(
        provider=provider,
        source_path=source_path,
        session_id=session_id,
        machine_id=machine_id or None,
        allowed_roots=list(getattr(args, "allowed_root", None) or []) or None,
        source_payload=fields,
    )


def _capture_source_candidate(provider: str, fields: dict, explicit_source_path: str) -> str:
    if str(explicit_source_path or "").strip():
        return str(explicit_source_path)
    try:
        if provider == "devin":
            return _devin_raw_source_path("")
        return _payload_source_path(provider, fields)
    except Exception:  # noqa: BLE001 - observability must not alter capture control flow
        direct = fields.get("source_path")
        if isinstance(direct, str) and direct:
            return direct
        explicit = explicit_provider_session_locator(provider, fields)
        return explicit if isinstance(explicit, str) else ""


def _rejection_observability_from_args(args, fields: dict, *, error_class: str = "") -> dict:
    provider = str(getattr(args, "provider", "") or fields.get("provider") or "")
    session_id = str(getattr(args, "session_id", "") or "") or _stdin_session_id(provider, fields)
    source_candidate = _capture_source_candidate(provider, fields, str(getattr(args, "source_path", "") or ""))
    return build_rejection_observability(
        provider,
        fields,
        source_path=source_candidate,
        session_id=session_id,
        provider_runtime=str(getattr(args, "provider_runtime", "") or ""),
        error_class=error_class,
        allowed_roots=list(getattr(args, "allowed_root", None) or []),
    )


def raw_capture_command(args) -> int:
    non_fatal = bool(getattr(args, "non_fatal", False))
    fields: dict = {}
    input_error: Exception | None = None
    try:
        fields = _read_capture_fields(args)
    except Exception as exc:  # noqa: BLE001 - metadata parsing shares the CLI failure boundary
        input_error = exc
    try:
        if input_error is not None:
            raise input_error
        request = _capture_payload_from_args(args, fields=fields)
    except Exception as exc:  # noqa: BLE001 - CLI boundary: token-only output
        error_class = _error_class(exc)
        try:
            observability = _rejection_observability_from_args(args, fields, error_class=error_class)
        except Exception:  # noqa: BLE001 - witness enrichment must never block capture failure recording
            observability = {}
        try_append_capture_witness(
            getattr(args, "spool", ""),
            event=CAPTURE_REJECTED,
            provider=str(getattr(args, "provider", "") or fields.get("provider") or ""),
            error_class=error_class,
            session_id_hash=str(observability.get("session_id_hash") or ""),
            source_locator_hash=str(observability.get("source_locator_hash") or ""),
            capture_context=observability,
        )
        print_json({"status": "error", "error_class": error_class})
        return 0 if non_fatal else 1
    try:
        spool = RawArchiveSpool(args.spool)
        path, deduplicated = spool.enqueue(request)
    except Exception as exc:  # noqa: BLE001 - CLI boundary: token-only output
        error_class = _error_class(exc)
        try_append_capture_witness(
            getattr(args, "spool", ""),
            event=CAPTURE_SPOOL_FAILED,
            provider=str(request.get("provider") or ""),
            error_class=error_class,
            session_id_hash=str(request.get("session_id_hash") or ""),
            source_locator_hash=str(request.get("source_locator_hash") or ""),
        )
        print_json({"status": "error", "error_class": error_class})
        return 0 if non_fatal else 1
    try_append_capture_witness(
        args.spool,
        event=CAPTURE_DEDUPLICATED if deduplicated else CAPTURE_SPOOLED,
        provider=str(request.get("provider") or ""),
        session_id_hash=str(request.get("session_id_hash") or ""),
        source_locator_hash=str(request.get("source_locator_hash") or ""),
    )
    print_json(
        {
            "status": "deduplicated" if deduplicated else "spooled",
            "provider": request["provider"],
            "source_locator_hash": request["source_locator_hash"],
            "session_id_hash": request["session_id_hash"],
            "entry_name": path.name,
        }
    )
    return 0


RAW_CATCHUP_SCHEMA_VERSION = "dendrite_raw_archive_catchup_result.v1"
DEFAULT_RAW_CATCHUP_LIMIT = 500
# Every spool subdir counts as "known": enqueue() alone dedups only
# pending/processing, so without acked/quarantine a periodic catch-up
# would re-spool every already-drained session forever.
_KNOWN_SPOOL_SUBDIRS = ("pending", "processing", "acked", "quarantine")


def _known_capture_keys(spool: RawArchiveSpool) -> set[tuple[str, str, str]]:
    keys: set[tuple[str, str, str]] = set()
    for subdir in _KNOWN_SPOOL_SUBDIRS:
        for path in spool.files(subdir):
            try:
                payload = spool.read_payload(path)
            except (OSError, ValueError):
                continue
            keys.add(
                (
                    str(payload.get("provider") or ""),
                    str(payload.get("session_id_hash") or ""),
                    str(payload.get("source_locator_hash") or ""),
                )
            )
    return keys


def raw_catchup_command(args) -> int:
    """Safety net for hook-missed hermes sessions (design §5.3).

    Enumerates hermes profile stores read-only and spools locator-only
    captures for sessions not already known to the raw spool. Per-session
    rejections are counted, never abort the run. Output is counts and
    safe tokens only: no paths, session ids, or bodies.
    """
    non_fatal = bool(getattr(args, "non_fatal", False))
    dry_run = bool(getattr(args, "dry_run", False))
    limit = int(getattr(args, "limit", DEFAULT_RAW_CATCHUP_LIMIT) or 0)
    if limit < 0:
        limit = 0
    try:
        spool = RawArchiveSpool(args.spool)
        stores = discover_hermes_profile_stores(getattr(args, "hermes_home", "") or None)
        requested = {
            slug_hermes_profile(p) for p in (getattr(args, "hermes_profile", None) or [])
        }
        if requested:
            stores = [s for s in stores if s.profile in requested]
        machine_id = str(getattr(args, "machine_id", "") or "").strip()
        if not machine_id:
            machine_id = _credential_store(args).peek_machine_id()
        allowed_roots = list(getattr(args, "allowed_root", None) or []) or None
        known = _known_capture_keys(spool)
        profiles: dict[str, dict] = {}
        spooled = 0
        truncated = False
        for store in stores:
            counts = {"found": 0, "spooled": 0, "deduplicated": 0, "rejected": 0}
            profiles[store.profile] = counts
            for session_id in enumerate_hermes_sessions(store.path):
                counts["found"] += 1
                try:
                    request = build_capture_request(
                        provider="hermes",
                        source_path=str(store.path),
                        session_id=session_id,
                        machine_id=machine_id or None,
                        allowed_roots=allowed_roots,
                    )
                except Exception as exc:  # noqa: BLE001 - per-session isolation
                    counts["rejected"] += 1
                    counts.setdefault("error_classes", []).append(_error_class(exc))
                    continue
                key = (
                    request["provider"],
                    request["session_id_hash"],
                    request["source_locator_hash"],
                )
                if key in known:
                    counts["deduplicated"] += 1
                    continue
                if spooled >= limit:
                    truncated = True
                    break
                if dry_run:
                    counts["spooled"] += 1
                    spooled += 1
                    known.add(key)
                    continue
                _, deduplicated = spool.enqueue(request)
                known.add(key)
                if deduplicated:
                    counts["deduplicated"] += 1
                else:
                    counts["spooled"] += 1
                    spooled += 1
            if truncated:
                break
        for counts in profiles.values():
            if "error_classes" in counts:
                tally: dict[str, int] = {}
                for token in counts.pop("error_classes"):
                    tally[token] = tally.get(token, 0) + 1
                counts["error_classes"] = tally
        print_json(
            {
                "schema_version": RAW_CATCHUP_SCHEMA_VERSION,
                "status": "ok",
                "provider": "hermes",
                "dry_run": dry_run,
                "limit": limit,
                "truncated": truncated,
                "profiles": profiles,
            }
        )
        return 0
    except Exception as exc:  # noqa: BLE001 - CLI boundary: token-only output
        print_json(
            {
                "schema_version": RAW_CATCHUP_SCHEMA_VERSION,
                "status": "error",
                "error_class": _error_class(exc),
            }
        )
        return 0 if non_fatal else 1


def raw_drain_command(args) -> int:
    if not getattr(args, "once", False):
        print_json({"status": "error", "error_class": "once_required"})
        return 2
    try:
        provider = str(getattr(args, "provider", "") or "").strip()
        if provider and not is_known_provider(provider):
            raise ValueError("unknown_provider")
        spool = RawArchiveSpool(args.spool)
        store = RawCredentialStore(
            getattr(args, "credential_file", "") or None,
            backend=getattr(args, "credential_backend", "file") or "file",
        )
        report = drain_raw_archive_spool_once(
            spool=spool,
            credential_store=store,
            base_url=args.ingress_url,
            timeout_seconds=args.timeout_seconds,
            allowed_roots=list(getattr(args, "allowed_root", None) or []) or None,
            max_items=args.max_items,
            max_attempts=args.max_attempts,
            max_bytes=args.max_bytes,
            provider=provider,
        )
    except Exception as exc:  # noqa: BLE001 - CLI boundary: token-only output
        print_json({"status": "error", "error_class": safe_error_token(str(exc), "drain_failed")})
        return 1
    print_json(report)
    return 0 if report["status"] in {"idle", "acked", "already_running"} else 1


def _credential_store(args) -> RawCredentialStore:
    return RawCredentialStore(
        getattr(args, "credential_file", "") or None,
        backend=getattr(args, "credential_backend", "file") or "file",
    )


def raw_credential_command(args) -> int:
    store = _credential_store(args)
    command = getattr(args, "raw_credential_command", "") or ""
    try:
        if command == "set":
            token = None
            if getattr(args, "token_stdin", False):
                token = sys.stdin.readline().strip() or None
            record = store.set(machine_id=getattr(args, "machine_id", "") or None, token=token)
            print_json({"status": "set", "machine_id": record.machine_id, "generation": record.generation, "revoked": False})
            return 0
        if command == "rotate":
            record = store.rotate()
            print_json({"status": "rotated", "machine_id": record.machine_id, "generation": record.generation, "revoked": False})
            return 0
        if command == "revoke":
            record = store.revoke()
            print_json({"status": "revoked", "machine_id": record.machine_id, "generation": record.generation, "revoked": True})
            return 0
        # status (default): metadata only, never the token
        print_json({"status": "ok", **store.status()})
        return 0
    except CredentialMissing as exc:
        print_json({"status": "error", "error_class": safe_error_token(str(exc), "credential_missing")})
        return 1
    except Exception as exc:  # noqa: BLE001
        print_json({"status": "error", "error_class": safe_error_token(str(exc), "credential_failed")})
        return 1


def raw_quarantine_command(args) -> int:
    spool = RawArchiveSpool(args.spool)
    command = getattr(args, "raw_quarantine_command", "") or ""
    if command == "list":
        entries = spool.list_quarantine()
        print_json({"status": "ok", "count": len(entries), "entries": entries})
        return 0
    if command == "requeue":
        if getattr(args, "apply", False) and getattr(args, "dry_run", False):
            print_json({"status": "error", "error_class": "apply_dry_run_conflict"})
            return 2
        hashes = set(getattr(args, "hash", None) or [])
        names: set[str] = set()
        if hashes:
            for entry in spool.list_quarantine():
                if (
                    entry["entry_name"] in hashes
                    or entry["entry_name"].removesuffix(".json") in hashes
                    or entry["source_locator_hash"] in hashes
                    or entry["content_sha256"] in hashes
                ):
                    names.add(entry["entry_name"])
        selected = spool.list_quarantine()
        if hashes:
            selected = [e for e in selected if e["entry_name"] in names]
        elif not getattr(args, "all", False):
            selected = []
        if not getattr(args, "apply", False):
            print_json({"status": "dry_run", "count": len(selected), "entries": selected})
            return 0
        with spool.acquire_lock() as acquired:
            if not acquired:
                print_json({"status": "error", "error_class": "lock_unavailable"})
                return 1
            moved = spool.requeue_quarantine(entry_names=names or None, all_entries=bool(getattr(args, "all", False)))
        print_json({"status": "requeued", "count": len(moved), "entries": moved})
        return 0
    print_json({"status": "error", "error_class": "command_required"})
    return 2


# -- standalone entrypoints (dispatcher calls these by name) ----------------

def _add_capture_args(parser: argparse.ArgumentParser) -> None:
    _cli_add_capture_args(parser)


def _add_status_args(parser: argparse.ArgumentParser) -> None:
    _cli_add_status_args(parser)


def _add_requeue_args(parser: argparse.ArgumentParser) -> None:
    _cli_add_requeue_args(parser)


def capture_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raw-archive-capture")
    _add_capture_args(parser)
    return raw_capture_command(parser.parse_args(argv))


def _add_drain_args(parser: argparse.ArgumentParser) -> None:
    _cli_add_drain_args(parser)


def drain_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raw-archive-drain")
    _add_drain_args(parser)
    return raw_drain_command(parser.parse_args(argv))


def _add_catchup_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--spool", required=True)
    parser.add_argument("--hermes-home", default="", help="hermes home dir or a state.db file; defaults to HERMES_HOME or ~/.hermes")
    parser.add_argument("--hermes-profile", action="append", default=[], help="limit to this profile; repeatable")
    parser.add_argument("--machine-id", default="")
    parser.add_argument("--credential-file", default="")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"])
    parser.add_argument("--allowed-root", action="append", default=[])
    parser.add_argument("--limit", type=int, default=DEFAULT_RAW_CATCHUP_LIMIT, help="max newly spooled sessions per run")
    parser.add_argument("--dry-run", action="store_true", help="report only; spool nothing")
    parser.add_argument("--non-fatal", action="store_true", help="return zero after reporting catch-up errors")


def catchup_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raw-archive-catchup")
    _add_catchup_args(parser)
    return raw_catchup_command(parser.parse_args(argv))


def _add_credential_args(parser: argparse.ArgumentParser) -> None:
    _cli_add_credential_args(parser)


def credential_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raw-archive-credential")
    _add_credential_args(parser)
    sub = parser.add_subparsers(dest="raw_credential_command")
    set_parser = sub.add_parser("set")
    set_parser.add_argument("--machine-id", default="")
    set_parser.add_argument("--token-stdin", action="store_true")
    sub.add_parser("rotate")
    sub.add_parser("revoke")
    sub.add_parser("status")
    args = parser.parse_args(argv)
    if not args.raw_credential_command:
        args.raw_credential_command = "status"
    return raw_credential_command(args)


def quarantine_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raw-archive-quarantine")
    _cli_add_quarantine_args(parser)
    sub = parser.add_subparsers(dest="raw_quarantine_command")
    sub.add_parser("list")
    requeue = sub.add_parser("requeue")
    _add_requeue_args(requeue)
    args = parser.parse_args(argv)
    if not args.raw_quarantine_command:
        args.raw_quarantine_command = "list"
    # argparse attaches requeue-only attrs only on that subparser.
    args.hash = getattr(args, "hash", []) or []
    args.all = getattr(args, "all", False)
    args.dry_run = getattr(args, "dry_run", False)
    args.apply = getattr(args, "apply", False)
    return raw_quarantine_command(args)


__all__ = [
    "capture_main",
    "catchup_main",
    "credential_main",
    "drain_main",
    "quarantine_main",
    "raw_capture_command",
    "raw_catchup_command",
    "raw_credential_command",
    "raw_drain_command",
    "raw_quarantine_command",
]
