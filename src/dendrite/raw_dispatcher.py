"""Standalone capture dispatcher: locator-only payload -> both capture lanes.

This is deliberately *outside* the dendrite provider hook plan. The hook plan
stays redacted-only (it plans ``transcript-capture`` only); this dispatcher is
the separate one-shot command an approved external hook/target invokes to fan
a provider hook payload out to:

* ``dendrite transcript-capture`` (redacted lane), and
* ``raw-archive-capture`` (raw locator lane, #565 CLI).

The dispatcher never opens the source file named by the payload. It reads the
hook payload JSON once, resolves the provider, and forwards the original
payload bytes unchanged to each capture command on stdin. It does not read,
send, or print source bodies, source paths, session ids, or spool paths:
child results are reduced to an allowlist of hash/status fields before being
printed. Installing this dispatcher as a live hook target requires explicit
approval (see README); nothing here mutates provider configuration.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path

from .cli_handlers import print_json
from .providers.registry import supported_names
from .raw_capture_classification import detect_provider_runtime, normalize_provider_runtime
from .raw_capture_witness import (
    DISPATCH_INPUT_INVALID,
    DISPATCH_LAUNCH_FAILED,
    DISPATCH_TIMEOUT,
    RAW_DRAIN_TRIGGER_FAILED,
    try_append_capture_witness,
)
from .raw_spool import safe_error_token

DISPATCH_PLAN_SCHEMA_VERSION = "dendrite_capture_dispatch_plan.v1"
DISPATCH_RESULT_SCHEMA_VERSION = "dendrite_capture_dispatch_result.v1"

TRANSCRIPT_CAPTURE_NAME = "transcript-capture"
RAW_CAPTURE_NAME = "raw-archive-capture"
RAW_DRAIN_NAME = "raw-archive-drain"

# Child result fields safe to surface: statuses and hashes only. Notably
# absent: spool_file, source paths, session ids, credential material.
_SAFE_CHILD_FIELDS = (
    "status",
    "error_class",
    "provider",
    "source_locator_hash",
    "session_id_hash",
    "drain_triggered",
)
_ERROR_STATUSES = {"error", "capture_error"}


class DispatchInputError(ValueError):
    """Invalid dispatcher input; message is a safe token, never payload data."""

Runner = Callable[..., subprocess.CompletedProcess]
DrainSpawner = Callable[[Sequence[str]], bool]


def _append_dispatch_witness(root, *, event: str, provider: str = "", error_class: str = "") -> None:
    if not root:
        return
    try_append_capture_witness(
        root,
        event=event,
        provider=provider,
        error_class=error_class,
    )


def _payload_provider_token(payload_bytes: bytes) -> str:
    try:
        payload = json.loads(payload_bytes.decode("utf-8", errors="replace"))
    except (UnicodeDecodeError, ValueError):
        return ""
    if not isinstance(payload, dict):
        return ""
    return safe_error_token(payload.get("provider") or "", "")


def _resolve_child_command(
    command: str,
    *,
    dendrite_command: str,
    dispatcher_argv0: str | None = None,
) -> str:
    """Resolve one bare child name to an existing sibling file, else keep it.

    Only bare names (no path separator) are resolved; an absolute or
    relative path given explicitly is respected verbatim. Bare names are
    looked up first next to ``dendrite_command`` when that command carries
    a directory part, then next to the dispatcher executable
    (``sys.argv[0]``). This keeps hook environments whose PATH lacks the
    venv bin directory from failing with ``dispatch_launch_failed`` while
    never spawning a sibling that does not exist as a file.
    """
    cmd = str(command or "")
    if not cmd or "/" in cmd:
        return cmd
    directories: list[Path] = []
    dendrite_path = str(dendrite_command or "")
    if "/" in dendrite_path:
        directories.append(Path(dendrite_path).parent)
    argv0 = dispatcher_argv0
    if argv0 is None:
        argv0 = sys.argv[0] if sys.argv else ""
    if "/" in str(argv0):
        directories.append(Path(str(argv0)).parent)
    for directory in directories:
        candidate = directory / cmd
        try:
            if candidate.is_file():
                return str(candidate)
        except OSError:
            continue
    return cmd


def _default_runner(argv: Sequence[str], *, input_bytes: bytes, timeout_seconds: float) -> subprocess.CompletedProcess:
    return subprocess.run(
        [str(part) for part in argv],
        input=input_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
        timeout=timeout_seconds,
    )


def spawn_detached_raw_drain(argv: Sequence[str]) -> bool:
    """Spawn one ``raw-archive-drain --once`` detached; False on any failure."""
    argv_list = [str(part) for part in argv or []]
    if not argv_list:
        return False
    try:
        subprocess.Popen(
            argv_list,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
        )
        return True
    except (OSError, ValueError):
        return False


def parse_hook_payload(data: bytes) -> dict:
    """Parse the locator-only hook payload. Never touches payload file paths."""
    try:
        payload = json.loads((data or b"").decode("utf-8") or "{}")
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DispatchInputError("invalid_payload_json") from exc
    if not isinstance(payload, dict):
        raise DispatchInputError("invalid_payload_json")
    return payload


def resolve_provider(payload: dict, provider: str = "") -> str:
    resolved = str(provider or payload.get("provider") or "").strip()
    if not resolved:
        raise DispatchInputError("provider_required")
    if resolved not in set(supported_names()):
        # Token only: transcript-capture would reject it too, but failing here
        # avoids spawning either child with an unproven provider.
        raise DispatchInputError("provider_unsupported")
    return resolved


def build_capture_dispatch_plan(
    payload: dict,
    *,
    provider: str = "",
    project: str = "",
    transcript_spool: str,
    raw_spool: str,
    dendrite_command: str = "dendrite",
    raw_capture_command: str = RAW_CAPTURE_NAME,
    raw_drain_command: str = RAW_DRAIN_NAME,
    ingress_url: str = "",
    hermes_profile: str = "",
    machine_id: str = "",
    credential_file: str = "",
    credential_backend: str = "",
    no_raw_drain: bool = False,
    allowed_roots: Iterable[str] = (),
    provider_runtime: str = "",
) -> dict:
    """Plan both capture calls for one hook payload (no execution, no payload reads).

    ``--project`` is only planned when given; transcript-capture itself
    enforces it for non-hermes providers, so a missing project fails that one
    lane without blocking the raw lane. Bare child names are sibling-resolved
    by existence check only (see ``_resolve_child_command``); explicit paths
    are used verbatim.
    """
    resolved_provider = resolve_provider(payload, provider)
    if not str(transcript_spool or "").strip():
        raise DispatchInputError("transcript_spool_required")
    if not str(raw_spool or "").strip():
        raise DispatchInputError("raw_spool_required")

    transcript_argv = [
        _resolve_child_command(str(dendrite_command), dendrite_command=str(dendrite_command)),
        TRANSCRIPT_CAPTURE_NAME,
        "--provider",
        resolved_provider,
    ]
    if str(project or "").strip():
        transcript_argv.extend(["--project", project])
    transcript_argv.extend(
        ["--spool", str(transcript_spool), "--stdin-json", "--non-fatal"]
    )
    if str(ingress_url or "").strip():
        transcript_argv.extend(["--ingress-url", str(ingress_url).strip()])
    if resolved_provider == "hermes" and str(hermes_profile or "").strip():
        transcript_argv.extend(["--hermes-profile", str(hermes_profile).strip()])

    raw_argv = [
        _resolve_child_command(str(raw_capture_command), dendrite_command=str(dendrite_command)),
        "--provider",
        resolved_provider,
        "--spool",
        str(raw_spool),
        "--stdin-json",
        "--non-fatal",
    ]
    runtime_token = normalize_provider_runtime(provider_runtime)
    if runtime_token != "unknown":
        raw_argv.extend(["--provider-runtime", runtime_token])
    if str(machine_id or "").strip():
        raw_argv.extend(["--machine-id", str(machine_id).strip()])
    if str(credential_file or "").strip():
        raw_argv.extend(["--credential-file", str(credential_file).strip()])
    if str(credential_backend or "").strip():
        raw_argv.extend(["--credential-backend", str(credential_backend).strip()])
    for root in allowed_roots or ():
        if str(root or "").strip():
            raw_argv.extend(["--allowed-root", str(root)])
    # Event-style raw drain trigger (same ingress gate as transcript lane):
    # planned here, spawned detached by main() after both captures are tried.
    raw_drain: dict | None = None
    ingress = str(ingress_url or "").strip()
    if ingress and not no_raw_drain:
        drain_argv = [
            _resolve_child_command(str(raw_drain_command or RAW_DRAIN_NAME), dendrite_command=str(dendrite_command)),
            "--once",
            "--spool",
            str(raw_spool),
            "--ingress-url",
            ingress,
            "--provider",
            resolved_provider,
        ]
        if str(credential_file or "").strip():
            drain_argv.extend(["--credential-file", str(credential_file).strip()])
        if str(credential_backend or "").strip():
            drain_argv.extend(["--credential-backend", str(credential_backend).strip()])
        if str(machine_id or "").strip():
            drain_argv.extend(["--machine-id", str(machine_id).strip()])
        for root in allowed_roots or ():
            if str(root or "").strip():
                drain_argv.extend(["--allowed-root", str(root)])
        raw_drain = {"name": RAW_DRAIN_NAME, "argv": drain_argv}

    return {
        "schema_version": DISPATCH_PLAN_SCHEMA_VERSION,
        "provider": resolved_provider,
        "calls": [
            {"name": TRANSCRIPT_CAPTURE_NAME, "argv": transcript_argv},
            {"name": RAW_CAPTURE_NAME, "argv": raw_argv},
        ],
        "source_read": False,
        "raw_drain": raw_drain,
    }


def _child_result(name: str, completed: subprocess.CompletedProcess) -> tuple[dict, bool]:
    """Reduce one child run to allowlisted fields. stderr is never surfaced."""
    result: dict = {"name": name, "returncode": int(completed.returncode or 0)}
    parsed: dict = {}
    stdout = completed.stdout or b""
    if isinstance(stdout, bytes):
        stdout = stdout.decode("utf-8", errors="replace")
    for line in str(stdout).splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                candidate = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(candidate, dict):
                parsed = candidate
                break
    for field in _SAFE_CHILD_FIELDS:
        if field in parsed:
            result[field] = parsed[field]
    status = str(result.get("status") or "")
    ok = int(completed.returncode or 0) == 0 and status not in _ERROR_STATUSES
    if not status:
        result["status"] = "ok" if ok else "error"
    if not ok and "error_class" not in result:
        result["error_class"] = (
            safe_error_token(str(parsed.get("error_class") or ""), "capture_failed")
            if status in _ERROR_STATUSES
            else "capture_failed"
        )
    return result, ok


def run_capture_dispatch(
    payload_bytes: bytes,
    plan: dict,
    *,
    runner: Runner | None = None,
    timeout_seconds: float = 30.0,
    witness_root: str | None = None,
) -> dict:
    """Invoke both planned captures with the same payload bytes.

    Both lanes are always attempted: one lane failing never blocks the other.
    """
    invoke = runner or _default_runner
    calls: list[dict] = []
    outcomes: list[bool] = []
    for call in plan.get("calls") or []:
        name = str(call.get("name") or "")
        argv = [str(part) for part in call.get("argv") or []]
        try:
            completed = invoke(argv, input_bytes=payload_bytes, timeout_seconds=timeout_seconds)
        except subprocess.TimeoutExpired:
            if name == RAW_CAPTURE_NAME:
                _append_dispatch_witness(
                    witness_root,
                    event=DISPATCH_TIMEOUT,
                    provider=str(plan.get("provider") or ""),
                    error_class="dispatch_timeout",
                )
            calls.append(
                {"name": name, "returncode": 1, "status": "error", "error_class": "dispatch_timeout"}
            )
            outcomes.append(False)
            continue
        except OSError:
            if name == RAW_CAPTURE_NAME:
                _append_dispatch_witness(
                    witness_root,
                    event=DISPATCH_LAUNCH_FAILED,
                    provider=str(plan.get("provider") or ""),
                    error_class="dispatch_launch_failed",
                )
            calls.append(
                {"name": name, "returncode": 1, "status": "error", "error_class": "dispatch_launch_failed"}
            )
            outcomes.append(False)
            continue
        result, ok = _child_result(name, completed)
        calls.append(result)
        outcomes.append(ok)
    if outcomes and all(outcomes):
        status = "ok"
    elif any(outcomes):
        status = "partial"
    else:
        status = "error"
    return {
        "schema_version": DISPATCH_RESULT_SCHEMA_VERSION,
        "status": status,
        "provider": plan.get("provider", ""),
        "calls": calls,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dendrite-capture-dispatch",
        description=(
            "One-shot dispatcher (outside the dendrite hook plan): forward a "
            "locator-only provider hook payload on stdin to both "
            "transcript-capture and raw-archive-capture. Never reads the "
            "source file. Installing as a hook target requires approval."
        ),
    )
    parser.add_argument("--provider", default="", help="provider override; defaults to payload provider")
    parser.add_argument("--project", default="", help="project label for transcript-capture (required there for non-hermes)")
    parser.add_argument("--transcript-spool", required=True, help="transcript capture spool root")
    parser.add_argument("--raw-spool", required=True, help="raw archive capture spool root")
    parser.add_argument("--ingress-url", default="", help="optional approved ingress URL forwarded to transcript-capture detached drain and the raw drain trigger")
    parser.add_argument("--hermes-profile", default="", help="Hermes profile for transcript-capture (hermes only)")
    parser.add_argument("--machine-id", default="", help="machine id forwarded to raw-archive-capture")
    parser.add_argument("--allowed-root", action="append", default=[], help="allowed source root for raw-archive-capture; repeatable")
    parser.add_argument("--dendrite-command", default="dendrite", help="transcript-capture executable")
    parser.add_argument("--raw-capture-command", default=RAW_CAPTURE_NAME, help="raw-archive-capture executable")
    parser.add_argument("--raw-drain-command", default=RAW_DRAIN_NAME, help="raw-archive-drain executable")
    parser.add_argument("--credential-file", default="", help="credential file forwarded to raw-archive-capture (machine_id resolution) and the raw drain trigger")
    parser.add_argument("--credential-backend", default="file", choices=["file", "keychain"], help="credential backend forwarded to raw-archive-capture and the raw drain trigger")
    parser.add_argument("--no-raw-drain", action="store_true", help="do not spawn the detached raw-archive-drain trigger")
    parser.add_argument("--provider-runtime", default="", help="positive runtime-origin token; default is best-effort parent-process detection")
    parser.add_argument("--timeout-seconds", type=float, default=30.0, help="per-child timeout")
    parser.add_argument("--dry-run", action="store_true", help="print the dispatch plan only; call neither capture")
    parser.add_argument("--strict", action="store_true", help="exit 1 unless both captures succeed (default: hook-safe exit 0)")
    return parser


def main(
    argv: list[str] | None = None,
    *,
    stdin_bytes: bytes | None = None,
    runner: Runner | None = None,
    drain_spawner: DrainSpawner | None = None,
) -> int:
    args = build_parser().parse_args(argv)
    data = stdin_bytes if stdin_bytes is not None else sys.stdin.buffer.read()
    try:
        payload = parse_hook_payload(data)
        provider_runtime = normalize_provider_runtime(args.provider_runtime)
        if provider_runtime == "unknown":
            provider_runtime = detect_provider_runtime()
        plan = build_capture_dispatch_plan(
            payload,
            provider=args.provider,
            project=args.project,
            transcript_spool=args.transcript_spool,
            raw_spool=args.raw_spool,
            dendrite_command=args.dendrite_command,
            raw_capture_command=args.raw_capture_command,
            ingress_url=args.ingress_url,
            hermes_profile=args.hermes_profile,
            machine_id=args.machine_id,
            allowed_roots=args.allowed_root,
            raw_drain_command=args.raw_drain_command,
            credential_file=args.credential_file,
            credential_backend=args.credential_backend,
            no_raw_drain=args.no_raw_drain,
            provider_runtime=provider_runtime,
        )
    except DispatchInputError as exc:
        error_class = safe_error_token(str(exc), "dispatch_input_invalid")
        _append_dispatch_witness(
            args.raw_spool,
            event=DISPATCH_INPUT_INVALID,
            provider=str(args.provider or "") or _payload_provider_token(data),
            error_class=error_class,
        )
        print_json(
            {
                "schema_version": DISPATCH_RESULT_SCHEMA_VERSION,
                "status": "error",
                "error_class": error_class,
            }
        )
        return 2
    if args.dry_run:
        print_json(plan)
        return 0
    report = run_capture_dispatch(
        data,
        plan,
        runner=runner,
        timeout_seconds=args.timeout_seconds,
        witness_root=args.raw_spool,
    )
    # Event-style raw drain trigger after both captures were attempted.
    # Hook-safe: spawn failure only flips the flag, never status/exit.
    triggered = False
    raw_drain = plan.get("raw_drain") if isinstance(plan.get("raw_drain"), dict) else {}
    drain_argv = [str(part) for part in (raw_drain or {}).get("argv") or []]
    if drain_argv:
        try:
            triggered = bool((drain_spawner or spawn_detached_raw_drain)(drain_argv))
        except Exception:  # noqa: BLE001 - hook-safe boundary
            triggered = False
    if drain_argv and not triggered:
        _append_dispatch_witness(
            args.raw_spool,
            event=RAW_DRAIN_TRIGGER_FAILED,
            provider=str(plan.get("provider") or ""),
            error_class="raw_drain_trigger_failed",
        )
    report["raw_drain_triggered"] = triggered
    print_json(report)
    if args.strict and report["status"] != "ok":
        return 1
    return 0


__all__ = [
    "RAW_DRAIN_NAME",
    "DISPATCH_PLAN_SCHEMA_VERSION",
    "DISPATCH_RESULT_SCHEMA_VERSION",
    "RAW_CAPTURE_NAME",
    "TRANSCRIPT_CAPTURE_NAME",
    "DispatchInputError",
    "build_capture_dispatch_plan",
    "main",
    "parse_hook_payload",
    "resolve_provider",
    "run_capture_dispatch",
    "spawn_detached_raw_drain",
]
