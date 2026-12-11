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
from .raw_credential import CredentialMissing, RawCredentialStore
from .raw_drain import (
    DEFAULT_MAX_ATTEMPTS,
    DEFAULT_MAX_BYTES,
    DEFAULT_TIMEOUT_SECONDS,
    drain_raw_archive_spool_once,
)
from .raw_spool import (
    RAW_SOURCE_ID_ALIASES,
    RawArchiveSpool,
    build_capture_request,
    safe_error_token,
)


def _error_class(exc: Exception) -> str:
    return safe_error_token(str(exc), "capture_failed")


def _capture_payload_from_args(args) -> dict:
    fields: dict = {}
    if getattr(args, "stdin_json", False):
        fields = json.loads(sys.stdin.read() or "{}")
        if not isinstance(fields, dict):
            raise ValueError("invalid_capture_request")
    provider = getattr(args, "provider", "") or str(fields.get("provider") or "")
    session_id = getattr(args, "session_id", "") or str(
        fields.get("session_id") or fields.get("sessionId") or fields.get("sessionID") or ""
    )
    source_path = getattr(args, "source_path", "") or ""
    if not source_path:
        for key in RAW_SOURCE_ID_ALIASES:
            value = fields.get(key)
            if isinstance(value, str) and value:
                source_path = value
                break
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


def raw_capture_command(args) -> int:
    non_fatal = bool(getattr(args, "non_fatal", False))
    try:
        request = _capture_payload_from_args(args)
        spool = RawArchiveSpool(args.spool)
        path, deduplicated = spool.enqueue(request)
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
    except Exception as exc:  # noqa: BLE001 - CLI boundary: token-only output
        print_json({"status": "error", "error_class": _error_class(exc)})
        return 0 if non_fatal else 1


def raw_drain_command(args) -> int:
    if not getattr(args, "once", False):
        print_json({"status": "error", "error_class": "once_required"})
        return 2
    try:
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
    parser.add_argument("--provider", default="")
    parser.add_argument("--source-path", default="")
    parser.add_argument("--session-id", default="")
    parser.add_argument("--machine-id", default="")
    parser.add_argument("--credential-file", default="")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"])
    parser.add_argument("--spool", required=True)
    parser.add_argument("--stdin-json", action="store_true")
    parser.add_argument("--non-fatal", action="store_true")
    parser.add_argument("--allowed-root", action="append", default=[])


def capture_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raw-archive-capture")
    _add_capture_args(parser)
    return raw_capture_command(parser.parse_args(argv))


def _add_drain_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--spool", required=True)
    parser.add_argument("--ingress-url", required=True)
    parser.add_argument("--credential-file", default="")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"])
    parser.add_argument("--machine-id", default="")
    parser.add_argument("--allowed-root", action="append", default=[])
    parser.add_argument("--max-items", type=int, default=5)
    parser.add_argument("--timeout-seconds", type=float, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--max-attempts", type=int, default=DEFAULT_MAX_ATTEMPTS)
    parser.add_argument("--max-bytes", type=int, default=DEFAULT_MAX_BYTES)


def drain_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raw-archive-drain")
    _add_drain_args(parser)
    return raw_drain_command(parser.parse_args(argv))


def _add_credential_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--credential-file", default="")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"])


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
    parser.add_argument("--spool", required=True)
    sub = parser.add_subparsers(dest="raw_quarantine_command")
    sub.add_parser("list")
    requeue = sub.add_parser("requeue")
    requeue.add_argument("--hash", action="append", default=[])
    requeue.add_argument("--all", action="store_true")
    requeue.add_argument("--dry-run", action="store_true", help="report only; this is the default")
    requeue.add_argument("--apply", action="store_true", help="move selected entries to pending")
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
    "credential_main",
    "drain_main",
    "quarantine_main",
    "raw_capture_command",
    "raw_credential_command",
    "raw_drain_command",
    "raw_quarantine_command",
]
