"""Tests for the raw-archive freshness relay (Phase 2 client).

Privacy invariants under test: the machine id never appears in the request
body or headers, the credential token never appears in output/logs/state,
sentinel paths/session ids in a doctored report cause rejection (structural
validation leaves no free-text field), and the report log is never mutated.
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from dendrite.raw_credential import RawCredentialStore
from dendrite.raw_freshness_relay import (
    FRESHNESS_REPORT_PATH,
    MAX_REPORT_BYTES,
    FreshnessRelayClient,
    main,
    outcome_exit_code,
    read_latest_report_line,
    relay_once,
    validate_compact_report,
)

TOKEN = "machine-token-for-relay-tests-0123456789"
MACHINE_ID = "machine-sentinel-id-never-on-wire"
SENTINEL_PATH = "/private/sentinel/never-on-wire/session.jsonl"
SENTINEL_SESSION = "session-sentinel-never-on-wire"

NOW = datetime(2026, 12, 23, 14, 0, 0, tzinfo=timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


def make_report(*, checked_at: datetime | None = None, **overrides) -> dict:
    report = {
        "schema_version": "dendrite_raw_archive_freshness.v1",
        "status": "healthy",
        "input_state": "capture_observed",
        "checked_at": _iso(checked_at or NOW),
        "coverage": {"scan": "complete", "commit_time": "acknowledged_at", "witness": "present"},
        "counts": {
            "pending": 0,
            "processing": 0,
            "live_debt": 0,
            "quarantined": 3,
            "legacy_quarantined": 3,
            "new_quarantined": 0,
            "invalid": 0,
            "capture_events_24h": 5,
            "capture_rejected_1h": 0,
            "capture_noise_confirmed_1h": 0,
            "capture_unclassified_1h": 0,
            "capture_loss_suspected_1h": 0,
            "capture_recovered_1h": 0,
        },
        "providers": {
            "hermes": {
                "state": "no_debt",
                "live_debt": 0,
                "pending": 0,
                "processing": 0,
                "oldest_debt_age_seconds": None,
                "last_commit_age_seconds": 42,
                "retry_hot": 0,
                "capture_events_24h": 5,
                "capture_rejected_1h": 0,
                "capture_noise_confirmed_1h": 0,
                "capture_unclassified_1h": 0,
                "capture_loss_suspected_1h": 0,
                "capture_recovered_1h": 0,
                "drain_trigger_failed_1h": 0,
                "quarantined": 3,
                "legacy_quarantined": 3,
                "new_quarantined": 0,
            }
        },
        "problems": [],
        "signals": [{"code": "capture_recovered", "provider": "hermes", "severity": "info"}],
        "unknowns": [],
        "scan_truncated": False,
        "quarantine_baseline_at": None,
    }
    report.update(overrides)
    return report


def report_line(report: dict) -> bytes:
    return json.dumps(report, sort_keys=True, separators=(",", ":")).encode("utf-8")


class _Handler(BaseHTTPRequestHandler):
    state: dict = {"status": 200, "requests": [], "body": None}

    def log_message(self, fmt, *args):  # silence
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        type(self).state["requests"].append(
            {"path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body}
        )
        status = type(self).state["status"]
        error = type(self).state.get("error")
        payload = {"error": error} if error else {"status": "accepted"}
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@pytest.fixture()
def fake_ingress():
    _Handler.state = {"status": 200, "requests": []}
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        yield base_url, _Handler.state
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture()
def env(tmp_path):
    log = tmp_path / "freshness.log"
    credential = RawCredentialStore(tmp_path / "cred" / "raw-credential.json")
    credential.set(machine_id=MACHINE_ID, token=TOKEN)
    return {
        "tmp": tmp_path,
        "log": log,
        "credential_path": tmp_path / "cred" / "raw-credential.json",
        "state": tmp_path / "state" / "relay-state.json",
    }


def write_log(log: Path, *lines: bytes) -> None:
    log.write_bytes(b"\n".join(lines) + b"\n")


def run_relay(env, base_url, *, now=NOW, max_age=360.0):
    return relay_once(
        report_log=env["log"],
        ingress_url=base_url,
        credential_file=env["credential_path"],
        state_file=env["state"],
        max_report_age_seconds=max_age,
        timeout_seconds=5.0,
        now=now,
    )


# ---------------------------------------------------------------------------
# validation
# ---------------------------------------------------------------------------


def test_validate_accepts_realistic_report():
    assert validate_compact_report(make_report()) == ""


def test_validate_accepts_missing_signals():
    report = make_report()
    del report["signals"]
    assert validate_compact_report(report) == ""


@pytest.mark.parametrize(
    "mutate,expected",
    [
        (lambda r: r.update(schema_version="other.v1"), "invalid_schema_version"),
        (lambda r: r.update(status="great"), "invalid_status"),
        (lambda r: r.update(input_state="fuzzy"), "invalid_input_state"),
        (lambda r: r.update(checked_at="not-a-time"), "invalid_checked_at"),
        (lambda r: r.update(scan_truncated="yes"), "invalid_scan_truncated"),
        (lambda r: r.update(coverage={}), "invalid_coverage"),
        (lambda r: r.update(counts={}), "invalid_counts"),
        (lambda r: r.update(unknowns=["Bad Token"]), "invalid_unknowns"),
        (lambda r: r.update(extra_key=1), "unknown_key"),
        (lambda r: r.pop("problems"), "missing_key"),
    ],
)
def test_validate_rejects_bad_reports(mutate, expected):
    report = make_report()
    mutate(report)
    assert validate_compact_report(report) == expected


def test_validate_rejects_negative_and_huge_counts():
    report = make_report()
    report["counts"]["pending"] = -1
    assert validate_compact_report(report) == "invalid_counts"
    report = make_report()
    report["counts"]["pending"] = 2**31
    assert validate_compact_report(report) == "invalid_counts"


def test_validate_rejects_sentinel_path_in_problem_fields():
    report = make_report()
    report["problems"] = [
        {"code": "x", "provider": "hermes", "severity": "warning", "capture_classification": "unknown", "note": SENTINEL_PATH}
    ]
    # extra nested key beyond the cap or free-text values must not pass
    assert validate_compact_report(report) in {"invalid_problems"}
    report = make_report()
    report["problems"] = [{"code": SENTINEL_PATH, "provider": "hermes", "severity": "warning"}]
    assert validate_compact_report(report) == "invalid_problems"


def test_validate_rejects_machine_id_shaped_provider_values():
    report = make_report()
    report["providers"]["hermes"]["state"] = MACHINE_ID.upper().replace("-", "_").lower()
    # a non-enum free-form state is still token-shaped; structural validation
    # accepts tokens — the privacy guarantee is that machine id has no field
    # to inhabit. but uppercase/space/punctuation forms are rejected.
    report["providers"]["hermes"]["state"] = MACHINE_ID  # contains dashes
    assert validate_compact_report(report) == "invalid_providers"


# ---------------------------------------------------------------------------
# log reading
# ---------------------------------------------------------------------------


def test_read_latest_picks_last_valid_json_object(env):
    first = report_line(make_report(checked_at=NOW - timedelta(seconds=60)))
    write_log(env["log"], first + b"extra", report_line(make_report()), b"junk-not-json")
    body, error = read_latest_report_line(env["log"])
    assert error == ""
    assert body == report_line(make_report())


def test_read_latest_skips_torn_tail_line(env):
    good = report_line(make_report())
    write_log(env["log"], good, good[:100])  # truncated tail does not parse
    body, error = read_latest_report_line(env["log"])
    assert error == ""
    assert body == good


def test_read_latest_missing_when_no_json(env):
    write_log(env["log"], b"noise only", b"another noise")
    body, error = read_latest_report_line(env["log"])
    assert body is None
    assert error == "report_missing"


def test_read_latest_missing_file(env):
    body, error = read_latest_report_line(env["log"])
    assert body is None
    assert error == "log_unreadable"


# ---------------------------------------------------------------------------
# relay happy path
# ---------------------------------------------------------------------------


def test_relay_posts_exact_bytes_with_credential_only(env, fake_ingress):
    base_url, state = fake_ingress
    line = report_line(make_report())
    write_log(env["log"], line)
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "accepted"
    assert outcome["http_status"] == 200
    assert len(state["requests"]) == 1
    request = state["requests"][0]
    assert request["path"] == FRESHNESS_REPORT_PATH
    # exact byte transparency
    assert request["body"] == line
    headers = request["headers"]
    assert headers.get("x-raw-archive-credential") == TOKEN
    assert headers.get("content-type") == "application/json"
    assert headers.get("content-length") == str(len(line))


def test_relay_never_sends_machine_id(env, fake_ingress):
    base_url, state = fake_ingress
    write_log(env["log"], report_line(make_report()))
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "accepted"
    request = state["requests"][0]
    wire = json.dumps({k: v for k, v in request["headers"].items()}) + request["body"].decode()
    assert MACHINE_ID not in wire
    assert "x-machine-id" not in request["headers"]
    assert "machine" not in request["body"].decode()


def test_relay_output_and_state_never_leak_secrets(env, fake_ingress, capsys):
    base_url, _state = fake_ingress
    # main() uses the real clock, so the report must be fresh in real time
    write_log(env["log"], report_line(make_report(checked_at=datetime.now(timezone.utc))))
    rc = main(
        [
            "--report-log",
            str(env["log"]),
            "--ingress-url",
            base_url,
            "--credential-file",
            str(env["credential_path"]),
            "--state-file",
            str(env["state"]),
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert TOKEN not in combined
    assert MACHINE_ID not in combined
    assert str(env["log"]) not in combined
    assert captured.err == ""
    assert len(captured.out.strip().splitlines()) == 1
    state_text = env["state"].read_text(encoding="utf-8")
    assert TOKEN not in state_text
    assert MACHINE_ID not in state_text
    assert str(env["tmp"]) not in state_text
    # state file is owner-only
    assert env["state"].stat().st_mode & 0o777 == 0o600


def test_relay_does_not_mutate_report_log(env, fake_ingress):
    base_url, _state = fake_ingress
    line = report_line(make_report())
    write_log(env["log"], line)
    before = env["log"].read_bytes()
    stat_before = env["log"].stat()
    run_relay(env, base_url)
    assert env["log"].read_bytes() == before
    assert env["log"].stat().st_ino == stat_before.st_ino


# ---------------------------------------------------------------------------
# failure policy: no retry queue, outcomes classify, rc mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("status", [400, 401, 403, 413, 500, 503])
def test_relay_non2xx_is_rejected_http(env, fake_ingress, status):
    base_url, state = fake_ingress
    state["status"] = status
    write_log(env["log"], report_line(make_report()))
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "rejected_http"
    assert outcome["http_status"] == status
    assert outcome_exit_code(outcome["outcome"]) == 1
    # exactly one attempt — no retry storm
    assert len(state["requests"]) == 1


def test_relay_unreachable_once_only(env):
    write_log(env["log"], report_line(make_report()))
    outcome = run_relay(env, "http://127.0.0.1:1")
    assert outcome["outcome"] == "ingress_unreachable"
    assert outcome_exit_code(outcome["outcome"]) == 1


def test_consecutive_failures_tracked_and_reset(env, fake_ingress):
    base_url, state = fake_ingress
    write_log(env["log"], report_line(make_report()))
    state["status"] = 503
    first = run_relay(env, base_url)
    second = run_relay(env, base_url)
    assert first["consecutive_failures"] == 1
    assert second["consecutive_failures"] == 2
    state["status"] = 200
    third = run_relay(env, base_url)
    assert third["consecutive_failures"] == 0
    persisted = json.loads(env["state"].read_text(encoding="utf-8"))
    assert persisted["consecutive_failures"] == 0
    assert persisted["last_outcome"] == "accepted"


# ---------------------------------------------------------------------------
# freshness gate: stale/future reports are not relayed
# ---------------------------------------------------------------------------


def test_stale_report_not_sent(env, fake_ingress):
    base_url, state = fake_ingress
    old = make_report(checked_at=NOW - timedelta(seconds=400))
    write_log(env["log"], report_line(old))
    outcome = run_relay(env, base_url, max_age=360.0)
    assert outcome["outcome"] == "report_stale"
    assert outcome_exit_code(outcome["outcome"]) == 3
    assert state["requests"] == []


def test_boundary_fresh_report_is_sent(env, fake_ingress):
    base_url, state = fake_ingress
    edge = make_report(checked_at=NOW - timedelta(seconds=359))
    write_log(env["log"], report_line(edge))
    outcome = run_relay(env, base_url, max_age=360.0)
    assert outcome["outcome"] == "accepted"
    assert len(state["requests"]) == 1


def test_future_report_beyond_skew_not_sent(env, fake_ingress):
    base_url, state = fake_ingress
    future = make_report(checked_at=NOW + timedelta(seconds=601))
    write_log(env["log"], report_line(future))
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "report_malformed"
    assert outcome["detail"] == "checked_at_in_future"
    assert state["requests"] == []


def test_future_report_within_skew_is_sent(env, fake_ingress):
    base_url, state = fake_ingress
    future = make_report(checked_at=NOW + timedelta(seconds=120))
    write_log(env["log"], report_line(future))
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "accepted"
    assert len(state["requests"]) == 1


# ---------------------------------------------------------------------------
# malformed/missing input is never relayed
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "content",
    [
        b"not json at all",
        b"{" + b"\"schema_version\":1",
        b"[]",
    ],
)
def test_unparseable_log_means_no_send(env, fake_ingress, content):
    base_url, state = fake_ingress
    write_log(env["log"], content)
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "report_missing"
    assert state["requests"] == []


def test_invalid_schema_report_not_sent(env, fake_ingress):
    base_url, state = fake_ingress
    bad = make_report()
    bad["counts"] = {}
    write_log(env["log"], report_line(bad))
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "report_malformed"
    assert outcome["detail"] == "invalid_counts"
    assert outcome_exit_code(outcome["outcome"]) == 3
    assert state["requests"] == []


def test_oversized_report_not_sent(env, fake_ingress):
    base_url, state = fake_ingress
    report = make_report()
    padding = "a" * (MAX_REPORT_BYTES + 128)
    # unknown long key both oversizes and invalidates; size check must win first
    line = report_line(report)[:-1] + b',"pad":"' + padding.encode() + b'"}'
    assert len(line) > MAX_REPORT_BYTES
    write_log(env["log"], line)
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "report_malformed"
    assert outcome["detail"] == "too_large"
    assert state["requests"] == []


def test_sentinel_doctored_report_not_sent(env, fake_ingress):
    base_url, state = fake_ingress
    report = make_report()
    report["problems"] = [{"code": "x", "provider": "hermes", "severity": "warning", "capture_classification": "unknown", "path": SENTINEL_PATH}]
    line = report_line(report)
    write_log(env["log"], line)
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "report_malformed"
    assert state["requests"] == []
    # and nothing carrying the sentinel ever leaves the process output
    assert SENTINEL_PATH not in json.dumps(outcome)
    assert SENTINEL_SESSION not in json.dumps(outcome)


# ---------------------------------------------------------------------------
# credential handling
# ---------------------------------------------------------------------------


def test_missing_credential_means_no_send(env, fake_ingress):
    base_url, state = fake_ingress
    write_log(env["log"], report_line(make_report()))
    env["credential_path"].unlink()
    outcome = run_relay(env, base_url)
    assert outcome["outcome"] == "credential_missing"
    assert outcome_exit_code(outcome["outcome"]) == 2
    assert state["requests"] == []


def test_client_rejects_userinfo_base_url():
    with pytest.raises(ValueError):
        FreshnessRelayClient(base_url="http://user:pw@127.0.0.1:1", token="x")


# ---------------------------------------------------------------------------
# internal errors stay bounded and safe
# ---------------------------------------------------------------------------


def test_internal_error_output_is_sanitized(env, monkeypatch):
    import dendrite.raw_freshness_relay as relay_mod

    def boom(*args, **kwargs):
        raise RuntimeError(f"boom at {env['log']} token {TOKEN}")

    monkeypatch.setattr(relay_mod, "read_latest_report_line", boom)
    outcome = relay_once(
        report_log=env["log"],
        ingress_url="http://127.0.0.1:1",
        credential_file=env["credential_path"],
        state_file=env["state"],
        now=NOW,
    )
    assert outcome["outcome"] == "internal_error"
    rendered = json.dumps(outcome)
    assert TOKEN not in rendered
    assert str(env["log"]) not in rendered
    assert outcome_exit_code(outcome["outcome"]) == 3


def test_state_write_failure_does_not_change_outcome(env, fake_ingress):
    base_url, _state = fake_ingress
    write_log(env["log"], report_line(make_report()))
    # state file parent is a regular file: writes must fail but outcome stands
    blocker = env["tmp"] / "blocker"
    blocker.write_text("x")
    outcome = relay_once(
        report_log=env["log"],
        ingress_url=base_url,
        credential_file=env["credential_path"],
        state_file=blocker / "impossible" / "state.json",
        now=NOW,
    )
    assert outcome["outcome"] == "accepted"
    assert outcome["http_status"] == 200
