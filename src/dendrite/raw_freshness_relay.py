"""Freshness report relay: ships the monitor's compact v1 report to ingress.

Reads the newest valid compact report line from the freshness monitor log,
re-validates it against the v1 contract (same shape the server re-checks),
enforces a freshness gate, and POSTs the exact original bytes to the
approved ingress endpoint.

Design invariants (Phase 2 §8.1):

- The freshness gate exists so a dead monitor's last report stops being
  relayed within a bounded window. Re-sending stale reports would keep the
  server-side ``received_at`` fresh and hide monitor death from the deadman
  checker. There is deliberately no retry queue and no backoff: the next
  tick re-reads the newest report and sends current state (latest-only
  semantics make loss harmless).
- machine id is never placed in the body or headers. The server derives it
  from the credential. The only credential material on the wire is the
  machine credential token in ``X-Raw-Archive-Credential``.
- stdout is exactly one allowlisted compact outcome JSON line per run;
  stderr is never written. Logs and state carry fixed tokens, counts, and
  timestamps only -- never paths, report bodies, machine ids, or tokens.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from .raw_credential import RawCredentialStore
from .raw_spool import safe_error_token, utc_now_iso

RELAY_SCHEMA_VERSION = "dendrite_raw_archive_freshness_relay.v1"
STATE_SCHEMA_VERSION = "dendrite_raw_archive_freshness_relay_state.v1"
FRESHNESS_SCHEMA_VERSION = "dendrite_raw_archive_freshness.v1"
FRESHNESS_REPORT_PATH = "/v1/raw-archive/freshness-report"

MAX_REPORT_BYTES = 64 * 1024
LOG_TAIL_BYTES = 256 * 1024
LOG_TAIL_LINES = 512
DEFAULT_MAX_REPORT_AGE_SECONDS = 360.0
DEFAULT_TIMEOUT_SECONDS = 10.0
# Mirrors the server-side tolerance: reports further in the future than this
# are rejected there, so relaying them is pointless; treat as malformed.
FUTURE_SKEW_SECONDS = 600.0

_MAX_PROVIDERS = 32
_MAX_ENTRIES = 64
_MAX_COUNTS_KEYS = 32
_MAX_PROVIDER_KEYS = 64
_MAX_PROBLEM_KEYS = 8
_MAX_COUNT_VALUE = 2**31 - 1

_TOKEN_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_PROVIDER_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")

VALID_STATUSES = frozenset(("healthy", "degraded", "stalled", "unknown", "misconfigured"))
VALID_INPUT_STATES = frozenset(
    (
        "no_capture_observed_24h",
        "capture_observed",
        "live_debt_present",
        "input_observability_unknown",
    )
)

REQUIRED_KEYS = frozenset(
    (
        "schema_version",
        "status",
        "input_state",
        "checked_at",
        "coverage",
        "counts",
        "providers",
        "problems",
        "unknowns",
        "scan_truncated",
        "quarantine_baseline_at",
    )
)
OPTIONAL_KEYS = frozenset(("signals",))
ALLOWED_KEYS = REQUIRED_KEYS | OPTIONAL_KEYS

OUTCOME_ACCEPTED = "accepted"
OUTCOME_REJECTED_HTTP = "rejected_http"
OUTCOME_UNREACHABLE = "ingress_unreachable"
OUTCOME_REPORT_MISSING = "report_missing"
OUTCOME_REPORT_MALFORMED = "report_malformed"
OUTCOME_REPORT_STALE = "report_stale"
OUTCOME_CREDENTIAL_MISSING = "credential_missing"
OUTCOME_INTERNAL_ERROR = "internal_error"

_OUTCOME_RC = {
    OUTCOME_ACCEPTED: 0,
    OUTCOME_REJECTED_HTTP: 1,
    OUTCOME_UNREACHABLE: 1,
    OUTCOME_CREDENTIAL_MISSING: 2,
    OUTCOME_REPORT_MISSING: 3,
    OUTCOME_REPORT_MALFORMED: 3,
    OUTCOME_REPORT_STALE: 3,
    OUTCOME_INTERNAL_ERROR: 3,
}


class FreshnessRelayUnreachable(RuntimeError):
    pass


# ---------------------------------------------------------------------------
# compact report validation (mirrors the server-side v1 re-validation)
# ---------------------------------------------------------------------------


def _is_token(value: object) -> bool:
    return isinstance(value, str) and _TOKEN_RE.fullmatch(value) is not None


def _valid_count(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= _MAX_COUNT_VALUE


def _parse_iso_z(value: object) -> datetime | None:
    if not isinstance(value, str) or not value or len(value) > 64:
        return None
    if not value.isprintable():
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    try:
        return parsed.astimezone(timezone.utc)
    except (OverflowError, ValueError):
        return None


def _validate_scalar_leaf(item: object) -> bool:
    if item is None or isinstance(item, bool):
        return True
    if isinstance(item, int):
        return 0 <= item <= _MAX_COUNT_VALUE
    if isinstance(item, str):
        return _TOKEN_RE.fullmatch(item) is not None
    return False


def _validate_counts(value: object) -> bool:
    if not isinstance(value, dict) or not value or len(value) > _MAX_COUNTS_KEYS:
        return False
    for key, item in value.items():
        if not _is_token(key) or not _valid_count(item):
            return False
    return True


def _validate_providers(value: object) -> bool:
    if not isinstance(value, dict) or len(value) > _MAX_PROVIDERS:
        return False
    for name, item in value.items():
        if not isinstance(name, str) or _PROVIDER_RE.fullmatch(name) is None:
            return False
        if not isinstance(item, dict) or len(item) > _MAX_PROVIDER_KEYS:
            return False
        for key, leaf in item.items():
            if not _is_token(key):
                return False
            if not _validate_scalar_leaf(leaf):
                return False
    return True


def _validate_token_dict_list(value: object) -> bool:
    if not isinstance(value, list) or len(value) > _MAX_ENTRIES:
        return False
    for entry in value:
        if not isinstance(entry, dict) or not entry or len(entry) > _MAX_PROBLEM_KEYS:
            return False
        for key, leaf in entry.items():
            if not _is_token(key):
                return False
            if not _validate_scalar_leaf(leaf):
                return False
    return True


def _validate_unknowns(value: object) -> bool:
    if not isinstance(value, list) or len(value) > _MAX_ENTRIES:
        return False
    return all(_is_token(item) for item in value)


def _validate_coverage(value: object) -> bool:
    if not isinstance(value, dict) or not value or len(value) > 8:
        return False
    for key, item in value.items():
        if not _is_token(key) or not _is_token(item):
            return False
    return True


def validate_compact_report(data: object) -> str:
    """Validate a parsed v1 compact report; returns "" or a safe error token.

    Validation is structural: every string value anywhere in the report must
    be a fixed lowercase token, an enum, or a timestamp. There is no free-text
    field in the schema, so a passing report cannot carry paths, session ids,
    machine ids, or credential material -- the shape itself is the privacy
    enforcement.
    """
    if not isinstance(data, dict):
        return "invalid_json"
    keys = set(data.keys())
    if not REQUIRED_KEYS.issubset(keys):
        return "missing_key"
    if not keys.issubset(ALLOWED_KEYS):
        return "unknown_key"
    if data.get("schema_version") != FRESHNESS_SCHEMA_VERSION:
        return "invalid_schema_version"
    status = data.get("status")
    if not isinstance(status, str) or status not in VALID_STATUSES:
        return "invalid_status"
    input_state = data.get("input_state")
    if not isinstance(input_state, str) or input_state not in VALID_INPUT_STATES:
        return "invalid_input_state"
    if _parse_iso_z(data.get("checked_at")) is None:
        return "invalid_checked_at"
    if not isinstance(data.get("scan_truncated"), bool):
        return "invalid_scan_truncated"
    baseline = data.get("quarantine_baseline_at")
    if baseline is not None and _parse_iso_z(baseline) is None:
        return "invalid_baseline_at"
    if not _validate_coverage(data.get("coverage")):
        return "invalid_coverage"
    if not _validate_counts(data.get("counts")):
        return "invalid_counts"
    if not _validate_providers(data.get("providers")):
        return "invalid_providers"
    if not _validate_token_dict_list(data.get("problems")):
        return "invalid_problems"
    if not _validate_unknowns(data.get("unknowns")):
        return "invalid_unknowns"
    if "signals" in data and not _validate_token_dict_list(data.get("signals")):
        return "invalid_signals"
    return ""


# ---------------------------------------------------------------------------
# report log reading
# ---------------------------------------------------------------------------


def read_latest_report_line(log_path: Path) -> tuple[bytes | None, str]:
    """Newest parseable JSON-object line in the log tail, or (None, token).

    Only the tail of the append-only launchd log is scanned. A line torn by
    an in-progress monitor write does not parse and is skipped, so the relay
    either ships a complete previously written report or nothing at all --
    never invented data.
    """
    try:
        size = log_path.stat().st_size
    except OSError:
        return None, "log_unreadable"
    try:
        with open(log_path, "rb") as handle:
            if size > LOG_TAIL_BYTES:
                handle.seek(-LOG_TAIL_BYTES, os.SEEK_END)
            tail = handle.read(LOG_TAIL_BYTES)
    except OSError:
        return None, "log_unreadable"
    lines = tail.split(b"\n")
    scanned = 0
    for raw in reversed(lines):
        line = raw.strip()
        if not line:
            continue
        scanned += 1
        if scanned > LOG_TAIL_LINES:
            break
        if not line.startswith(b"{"):
            continue
        try:
            text = line.decode("utf-8")
        except UnicodeDecodeError:
            continue
        try:
            data = json.loads(text)
        except (ValueError, RecursionError):
            continue
        if isinstance(data, dict):
            return line, ""
    return None, "report_missing"


# ---------------------------------------------------------------------------
# ingress client
# ---------------------------------------------------------------------------


class FreshnessRelayClient:
    """Single-POST client for the freshness report endpoint.

    Unlike the raw enqueue client there is deliberately no machine-id,
    session, or source header: the server derives machine identity from the
    credential.
    """

    def __init__(self, *, base_url: str, token: str, timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS):
        if not base_url:
            raise ValueError("base_url_required")
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme not in {"http", "https"}:
            raise ValueError("base_url_invalid")
        if parsed.username or parsed.password:
            raise ValueError("base_url_invalid")
        self.base_url = base_url.rstrip("/")
        self._token = token
        self.timeout_seconds = timeout_seconds

    def post_report(self, body: bytes) -> tuple[int, str]:
        """POST the exact report bytes; returns (http_status, error_token)."""
        headers = {
            "Content-Type": "application/json",
            "Content-Length": str(len(body)),
            "Accept": "application/json",
            "X-Raw-Archive-Credential": self._token,
        }
        request = urllib.request.Request(
            f"{self.base_url}{FRESHNESS_REPORT_PATH}",
            data=body,
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                status = int(response.status)
                response.read(4096)  # discard; never logged
                return status, ""
        except urllib.error.HTTPError as exc:
            return int(exc.code), _safe_error_token_from_body(exc)
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            raise FreshnessRelayUnreachable("ingress_unreachable") from exc


def _safe_error_token_from_body(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read(4096).decode("utf-8", "ignore")
    except Exception:
        return ""
    try:
        payload = json.loads(raw or "{}")
    except ValueError:
        return ""
    if not isinstance(payload, dict):
        return ""
    for key in ("reasons", "errors"):
        items = payload.get(key)
        if isinstance(items, list):
            for item in items:
                if isinstance(item, str):
                    token = safe_error_token(item, "")
                    if token:
                        return token
    for key in ("error", "status", "error_class"):
        token = safe_error_token(payload.get(key), "")
        if token:
            return token
    return ""


# ---------------------------------------------------------------------------
# relay state file (best-effort consecutive-failure tracking)
# ---------------------------------------------------------------------------


def _read_state(state_file: Path) -> dict:
    try:
        data = json.loads(state_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write_state(state_file: Path, record: dict) -> None:
    """Atomic 0600 write; best-effort -- state failure never masks the outcome."""
    try:
        state_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        tmp = state_file.with_name(f".{state_file.name}.{os.getpid()}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(record, handle, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, state_file)
            os.chmod(state_file, 0o600)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
    except Exception:  # noqa: BLE001 - state is diagnostic only
        pass


# ---------------------------------------------------------------------------
# relay orchestration
# ---------------------------------------------------------------------------


def relay_once(
    *,
    report_log: Path,
    ingress_url: str,
    credential_file: Path,
    state_file: Path,
    max_report_age_seconds: float = DEFAULT_MAX_REPORT_AGE_SECONDS,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    now: datetime | None = None,
) -> dict:
    """One relay pass; returns the outcome record (never raises).

    Exit-code semantics are carried in the outcome token; the caller maps it
    through ``outcome_exit_code``. The exact report bytes are sent unmodified
    so the relay stays byte-transparent and the server remains the schema
    authority.
    """
    current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    outcome = {
        "outcome": OUTCOME_INTERNAL_ERROR,
        "http_status": None,
        "report_checked_at": None,
        "report_age_seconds": None,
        "detail": "",
    }

    try:
        body, read_error = read_latest_report_line(report_log)
        if body is None:
            outcome["outcome"] = OUTCOME_REPORT_MISSING
            outcome["detail"] = read_error if read_error != "report_missing" else ""
            return _finish(outcome, state_file, current)

        if len(body) > MAX_REPORT_BYTES:
            outcome["outcome"] = OUTCOME_REPORT_MALFORMED
            outcome["detail"] = "too_large"
            return _finish(outcome, state_file, current)

        try:
            data = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError, RecursionError):
            data = None
        validation_error = validate_compact_report(data)
        if validation_error:
            outcome["outcome"] = OUTCOME_REPORT_MALFORMED
            outcome["detail"] = validation_error
            return _finish(outcome, state_file, current)

        checked_at = _parse_iso_z(data.get("checked_at"))
        checked_iso = checked_at.isoformat().replace("+00:00", "Z")
        age_seconds = (current - checked_at).total_seconds()
        outcome["report_checked_at"] = checked_iso
        outcome["report_age_seconds"] = int(age_seconds)

        if age_seconds < -FUTURE_SKEW_SECONDS:
            outcome["outcome"] = OUTCOME_REPORT_MALFORMED
            outcome["detail"] = "checked_at_in_future"
            return _finish(outcome, state_file, current)
        if age_seconds > max_report_age_seconds:
            outcome["outcome"] = OUTCOME_REPORT_STALE
            return _finish(outcome, state_file, current)

        token = RawCredentialStore(credential_file).get_token()
        if not token:
            outcome["outcome"] = OUTCOME_CREDENTIAL_MISSING
            return _finish(outcome, state_file, current)

        client = FreshnessRelayClient(base_url=ingress_url, token=token, timeout_seconds=timeout_seconds)
        try:
            status, error_token = client.post_report(body)
        except FreshnessRelayUnreachable:
            outcome["outcome"] = OUTCOME_UNREACHABLE
            return _finish(outcome, state_file, current)

        outcome["http_status"] = status
        if 200 <= status < 300:
            outcome["outcome"] = OUTCOME_ACCEPTED
        else:
            outcome["outcome"] = OUTCOME_REJECTED_HTTP
            outcome["detail"] = error_token
        return _finish(outcome, state_file, current)
    except Exception:  # noqa: BLE001 - output boundary must never leak paths/exception text
        outcome["outcome"] = OUTCOME_INTERNAL_ERROR
        outcome["http_status"] = None
        outcome["detail"] = ""
        return _finish(outcome, state_file, current)


def _finish(outcome: dict, state_file: Path, now: datetime) -> dict:
    """Attach consecutive-failure tracking and persist state best-effort."""
    previous = _read_state(state_file)
    previous_failures = previous.get("consecutive_failures")
    if not isinstance(previous_failures, int) or previous_failures < 0:
        previous_failures = 0
    if outcome["outcome"] == OUTCOME_ACCEPTED:
        consecutive = 0
    else:
        consecutive = previous_failures + 1
    outcome["consecutive_failures"] = consecutive
    attempted_at = now.isoformat().replace("+00:00", "Z")
    _write_state(
        state_file,
        {
            "schema_version": STATE_SCHEMA_VERSION,
            "consecutive_failures": consecutive,
            "last_outcome": outcome["outcome"],
            "last_http_status": outcome["http_status"],
            "last_attempt_at": attempted_at,
        },
    )
    return outcome


def outcome_exit_code(outcome: str) -> int:
    return _OUTCOME_RC.get(outcome, 3)


def _print_outcome(outcome: dict) -> None:
    line = {
        "schema_version": RELAY_SCHEMA_VERSION,
        "at": utc_now_iso(),
        "outcome": outcome.get("outcome") or OUTCOME_INTERNAL_ERROR,
        "http_status": outcome.get("http_status"),
        "report_checked_at": outcome.get("report_checked_at"),
        "report_age_seconds": outcome.get("report_age_seconds"),
        "consecutive_failures": outcome.get("consecutive_failures", 0),
        "detail": outcome.get("detail") or "",
    }
    print(json.dumps(line, sort_keys=True, separators=(",", ":")))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="raw-archive-freshness-relay")
    parser.add_argument("--report-log", required=True)
    parser.add_argument("--ingress-url", required=True)
    parser.add_argument("--credential-file", required=True)
    parser.add_argument("--state-file", required=True)
    parser.add_argument("--max-report-age-seconds", type=float, default=DEFAULT_MAX_REPORT_AGE_SECONDS)
    parser.add_argument("--timeout-seconds", type=float, default=DEFAULT_TIMEOUT_SECONDS)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    outcome = relay_once(
        report_log=Path(args.report_log),
        ingress_url=str(args.ingress_url),
        credential_file=Path(args.credential_file),
        state_file=Path(args.state_file),
        max_report_age_seconds=args.max_report_age_seconds,
        timeout_seconds=args.timeout_seconds,
    )
    _print_outcome(outcome)
    return outcome_exit_code(str(outcome.get("outcome") or ""))


__all__ = [
    "FRESHNESS_REPORT_PATH",
    "FRESHNESS_SCHEMA_VERSION",
    "MAX_REPORT_BYTES",
    "RELAY_SCHEMA_VERSION",
    "FreshnessRelayClient",
    "FreshnessRelayUnreachable",
    "main",
    "outcome_exit_code",
    "read_latest_report_line",
    "relay_once",
    "validate_compact_report",
]
