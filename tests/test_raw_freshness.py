from __future__ import annotations

import io
import json
import os
import stat
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from dendrite.raw_capture_witness import (
    CAPTURE_REJECTED,
    CAPTURE_SPOOLED,
    DISPATCH_INPUT_INVALID,
    DISPATCH_TIMEOUT,
    RAW_DRAIN_TRIGGER_FAILED,
    append_capture_witness,
    rotated_witness_path,
    witness_path,
)
from dendrite.raw_cli import capture_main
from dendrite.raw_credential import RawCredentialStore
from dendrite.raw_dispatcher import build_capture_dispatch_plan, main as dispatch_main, run_capture_dispatch
from dendrite.raw_drain import drain_raw_archive_spool_once
from dendrite.raw_freshness import run_freshness_check
from dendrite.raw_spool import RawArchiveSpool, build_capture_request

SECRET_BODY = "RAW-SECRET-BODY-marker-0123456789"
SESSION_ID = "session-secret-id-12345"
TOKEN = "machine-token-for-tests-0123456789"
MACHINE_ID = "machine-1"
UTC = timezone.utc


class _Handler(BaseHTTPRequestHandler):
    state: dict = {"status": 201, "error": None, "requests": []}

    def log_message(self, fmt, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        type(self).state["requests"].append({"path": self.path, "body": body})
        status = type(self).state["status"]
        payload = {"status": "committed"} if status in {200, 201} else {"error": "synthetic_failure"}
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@pytest.fixture()
def fake_ingress():
    _Handler.state = {"status": 201, "error": None, "requests": []}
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
def raw_env(tmp_path):
    source_root = tmp_path / "sessions"
    source_root.mkdir()
    spool_root = tmp_path / "raw-spool"
    spool = RawArchiveSpool(spool_root)
    credential = RawCredentialStore(tmp_path / "cred" / "raw-credential.json")
    credential.set(machine_id=MACHINE_ID, token=TOKEN)
    return {
        "tmp": tmp_path,
        "source_root": source_root,
        "spool_root": spool_root,
        "spool": spool,
        "credential": credential,
        "state_file": tmp_path / "freshness-state.json",
    }


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _source(raw_env, provider: str = "omp", index: int = 0) -> Path:
    source = raw_env["source_root"] / provider / f"session-{index}.jsonl"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text(SECRET_BODY + "\n", encoding="utf-8")
    return source


def _request(raw_env, *, provider: str = "omp", index: int = 0, observed_at: str | None = None) -> dict:
    source = _source(raw_env, provider, index)
    return build_capture_request(
        provider=provider,
        source_path=str(source),
        session_id=f"{SESSION_ID}-{provider}-{index}",
        machine_id=MACHINE_ID,
        allowed_roots=[raw_env["source_root"]],
        observed_at=observed_at,
    )


def _enqueue(raw_env, *, provider: str = "omp", index: int = 0, observed_at: str | None = None) -> Path:
    path, deduplicated = raw_env["spool"].enqueue(
        _request(raw_env, provider=provider, index=index, observed_at=observed_at)
    )
    assert deduplicated is False
    return path


def _witness_events(root: Path) -> list[dict]:
    events = []
    for path in (rotated_witness_path(root), witness_path(root)):
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                events.append(json.loads(line))
    return events


def _assert_public_output_clean(payload: dict | str, raw_env) -> None:
    serialized = payload if isinstance(payload, str) else json.dumps(payload, sort_keys=True)
    forbidden = [SECRET_BODY, SESSION_ID, TOKEN, MACHINE_ID, str(raw_env["source_root"]), str(raw_env["spool_root"])]
    for value in forbidden:
        assert value not in serialized


def test_capture_witness_is_bounded_private_hash_only(raw_env):
    root = raw_env["spool_root"]
    session_hash = "a" * 64
    locator_hash = "b" * 64
    path = append_capture_witness(
        root,
        event=CAPTURE_SPOOLED,
        provider="omp",
        session_id_hash=session_hash,
        source_locator_hash=locator_hash,
    )
    assert path == witness_path(root)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    record = json.loads(path.read_text(encoding="utf-8").splitlines()[0])
    assert record["schema_version"] == "dendrite_raw_archive_capture_witness.v2"
    assert record["event"] == CAPTURE_SPOOLED
    assert record["provider"] == "omp"
    assert record["session_id_hash"] == session_hash
    assert record["source_locator_hash"] == locator_hash
    serialized = json.dumps(record)
    assert SECRET_BODY not in serialized
    assert SESSION_ID not in serialized
    assert str(raw_env["source_root"]) not in serialized

    for _ in range(80):
        append_capture_witness(
            root,
            event=CAPTURE_REJECTED,
            provider="omp",
            error_class="invalid_capture_request",
            max_bytes=4096,
        )
    active_size = witness_path(root).stat().st_size
    rotated_size = rotated_witness_path(root).stat().st_size if rotated_witness_path(root).exists() else 0
    assert active_size <= 4096 + 512
    assert rotated_size <= 4096
    assert active_size + rotated_size <= 2 * 4096 + 512
    assert _witness_events(root)[-1]["event"] == CAPTURE_REJECTED


def test_raw_capture_success_and_rejection_write_witness(raw_env, capsys):
    source = _source(raw_env)
    rc = capture_main(
        [
            "--provider", "omp",
            "--source-path", str(source),
            "--session-id", SESSION_ID,
            "--machine-id", MACHINE_ID,
            "--spool", str(raw_env["spool_root"]),
            "--allowed-root", str(raw_env["source_root"]),
        ]
    )
    assert rc == 0
    stdout = capsys.readouterr().out
    _assert_public_output_clean(stdout, raw_env)
    events = _witness_events(raw_env["spool_root"])
    assert [event["event"] for event in events] == [CAPTURE_SPOOLED]
    assert events[0]["provider"] == "omp"
    assert len(events[0]["session_id_hash"]) == 64
    assert len(events[0]["source_locator_hash"]) == 64
    assert SECRET_BODY not in json.dumps(events)

    rc = capture_main(
        [
            "--provider", "not-a-provider",
            "--source-path", str(source),
            "--session-id", SESSION_ID,
            "--machine-id", MACHINE_ID,
            "--spool", str(raw_env["spool_root"]),
            "--allowed-root", str(raw_env["source_root"]),
        ]
    )
    assert rc == 1
    capsys.readouterr()
    events = _witness_events(raw_env["spool_root"])
    assert events[-1]["event"] == CAPTURE_REJECTED
    assert events[-1]["error_class"]


def _dispatcher_payload():
    return {
        "provider": "claude",
        "session_id": SESSION_ID,
        "transcript_path": "/tmp/synthetic-session.jsonl",
        "cwd": "/tmp/synthetic-project",
    }


def _dispatcher_plan(raw_spool: Path, payload=None):
    return build_capture_dispatch_plan(
        payload or _dispatcher_payload(),
        project="demo",
        transcript_spool="/tmp/transcript-spool",
        raw_spool=str(raw_spool),
        ingress_url="http://127.0.0.1:18080",
        allowed_roots=["/tmp"],
    )


def _ok_runner(argv, *, input_bytes, timeout_seconds):
    status = "spooled"
    return subprocess.CompletedProcess(argv, 0, stdout=(json.dumps({"status": status}) + "\n").encode(), stderr=b"")


def test_dispatcher_timeout_witness_is_raw_lane_only(tmp_path):
    raw_spool = tmp_path / "raw-spool"
    payload = json.dumps(_dispatcher_payload()).encode()

    def runner(argv, *, input_bytes, timeout_seconds):
        if "raw-archive-capture" in argv:
            raise subprocess.TimeoutExpired(argv, timeout_seconds)
        return _ok_runner(argv, input_bytes=input_bytes, timeout_seconds=timeout_seconds)

    report = run_capture_dispatch(
        payload,
        _dispatcher_plan(raw_spool),
        runner=runner,
        witness_root=str(raw_spool),
    )
    assert report["status"] == "partial"
    events = _witness_events(raw_spool)
    assert len(events) == 1
    assert events[0]["event"] == DISPATCH_TIMEOUT
    assert events[0]["provider"] == "claude"


def test_dispatcher_invalid_input_and_drain_trigger_failure_write_witness(tmp_path, capsys):
    raw_spool = tmp_path / "raw-spool"
    rc = dispatch_main(
        [
            "--project", "demo",
            "--transcript-spool", "/tmp/transcript-spool",
            "--raw-spool", str(raw_spool),
        ],
        stdin_bytes=b"{}",
        runner=_ok_runner,
    )
    assert rc == 2
    capsys.readouterr()
    events = _witness_events(raw_spool)
    assert [event["event"] for event in events] == [DISPATCH_INPUT_INVALID]

    rc = dispatch_main(
        [
            "--project", "demo",
            "--transcript-spool", "/tmp/transcript-spool",
            "--raw-spool", str(raw_spool),
            "--ingress-url", "http://127.0.0.1:18080",
        ],
        stdin_bytes=json.dumps(_dispatcher_payload()).encode(),
        runner=_ok_runner,
        drain_spawner=lambda argv: False,
    )
    assert rc == 0
    capsys.readouterr()
    events = _witness_events(raw_spool)
    assert events[-1]["event"] == RAW_DRAIN_TRIGGER_FAILED
    assert events[-1]["provider"] == "claude"


def test_quiet_provider_without_debt_is_healthy(raw_env):
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert rc == 0
    assert report["status"] == "healthy"
    assert report["input_state"] == "no_capture_observed_24h"
    assert report["counts"]["live_debt"] == 0
    assert report["providers"] == {}
    _assert_public_output_clean(report, raw_env)


def test_backlog_with_relevant_commit_progress_is_not_stalled(raw_env):
    now = datetime.now(UTC)
    _enqueue(raw_env, observed_at=_iso(now - timedelta(hours=2)))
    acked_source = _enqueue(raw_env, index=1)
    claimed = raw_env["spool"].claim(acked_source)
    raw_env["spool"].ack(claimed)

    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 0
    assert report["status"] == "healthy"
    assert report["counts"]["live_debt"] == 1
    assert report["providers"]["omp"]["state"] == "progressing"
    assert report["coverage"]["commit_time"] == "mtime_fallback"
    assert not report["problems"]


def test_retry_hot_entry_is_degraded_even_when_other_entries_progress(raw_env):
    now = datetime.now(UTC)
    hot = _enqueue(raw_env, observed_at=_iso(now - timedelta(minutes=2)))
    payload = json.loads(hot.read_text(encoding="utf-8"))
    payload["attempts"] = 4
    hot.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    other = _enqueue(raw_env, index=1)
    raw_env["spool"].ack(raw_env["spool"].claim(other))

    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 1
    assert report["status"] == "degraded"
    assert report["providers"]["omp"]["retry_hot"] == 1
    assert {"code": "retry_hot", "provider": "omp"} in report["problems"]


def test_quarantine_rollout_baselines_existing_and_alerts_only_new(raw_env):
    first = _enqueue(raw_env, index=0)
    raw_env["spool"].quarantine_with_failure(
        raw_env["spool"].claim(first),
        {"last_error_class": "synthetic_failure"},
    )
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert rc == 0
    assert report["status"] == "healthy"
    assert report["counts"]["quarantined"] == 1
    assert report["counts"]["legacy_quarantined"] == 1
    assert report["counts"]["new_quarantined"] == 0
    baseline_at = report["quarantine_baseline_at"]
    assert baseline_at

    second = _enqueue(raw_env, index=1)
    raw_env["spool"].quarantine_with_failure(
        raw_env["spool"].claim(second),
        {"last_error_class": "synthetic_failure"},
    )
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert rc == 1
    assert report["status"] == "degraded"
    assert report["counts"]["quarantined"] == 2
    assert report["counts"]["legacy_quarantined"] == 1
    assert report["counts"]["new_quarantined"] == 1
    assert report["quarantine_baseline_at"] == baseline_at
    assert {"code": "terminal_uncommitted", "provider": "omp"} in report["problems"]


def _noise_context(**overrides):
    context = {
        "hook_event_name": "session_shutdown",
        "agent_kind": "main",
        "invocation_mode": "print",
        "session_persistence": "in_memory",
        "locator_state": "empty",
        "session_file_exists_at_emit": False,
        "zero_turn": True,
        "terminal": True,
        "provider_runtime": "omp",
    }
    context.update(overrides)
    return context


def test_raw_capture_rejection_witness_carries_fixed_discriminators(raw_env, monkeypatch, capsys):
    payload = {
        "provider": "omp",
        "session_id": SESSION_ID,
        "hook_event_name": "session_shutdown",
        "transcript_path": "",
        "agent_kind": "sub",
        "invocation_mode": "print",
        "session_persistence": "in_memory",
        "session_file_exists_at_emit": False,
        "zero_turn": True,
        "terminal": True,
    }
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
    rc = capture_main([
        "--provider", "omp",
        "--provider-runtime", "omp",
        "--machine-id", MACHINE_ID,
        "--spool", str(raw_env["spool_root"]),
        "--stdin-json",
    ])
    assert rc == 1
    _assert_public_output_clean(capsys.readouterr().out, raw_env)
    events = _witness_events(raw_env["spool_root"])
    assert len(events) == 1
    event = events[0]
    assert event["schema_version"] == "dendrite_raw_archive_capture_witness.v2"
    assert event["event"] == CAPTURE_REJECTED
    assert event["error_class"] == "source_path_required"
    assert event["hook_event_name"] == "session_shutdown"
    assert event["agent_kind"] == "sub"
    assert event["invocation_mode"] == "print"
    assert event["session_persistence"] == "in_memory"
    assert event["session_file_exists_at_emit"] is False
    assert event["zero_turn"] is True
    assert event["terminal"] is True
    assert event["provider_runtime"] == "omp"
    assert event["capture_classification"] == "noise_confirmed"
    assert event["capture_classification_reason"] == "omp_in_memory_session"
    assert len(event["session_id_hash"]) == 64
    assert SESSION_ID not in json.dumps(event)


def test_noise_confirmed_rejection_is_informational_not_degraded(raw_env):
    now = datetime.now(UTC)
    append_capture_witness(
        raw_env["spool_root"],
        event=CAPTURE_REJECTED,
        provider="omp",
        error_class="source_path_required",
        capture_context=_noise_context(),
    )
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 0
    assert report["status"] == "healthy"
    assert report["counts"]["capture_rejected_1h"] == 1
    assert report["counts"]["capture_noise_confirmed_1h"] == 1
    assert report["counts"]["capture_unclassified_1h"] == 0
    assert report["problems"] == []


def test_loss_suspected_rejection_is_alert_and_unclassified_is_fail_closed(raw_env):
    now = datetime.now(UTC)
    append_capture_witness(
        raw_env["spool_root"],
        event=CAPTURE_REJECTED,
        provider="omp",
        error_class="source_path_required",
        capture_context=_noise_context(
            session_persistence="durable",
            locator_state="present",
            session_file_exists_at_emit=True,
            zero_turn=False,
        ),
    )
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 1
    assert report["status"] == "degraded"
    assert report["counts"]["capture_loss_suspected_1h"] == 1
    problem = next(item for item in report["problems"] if item["code"] == "capture_input_loss_suspected")
    assert problem["severity"] == "alert"
    assert problem["capture_classification"] == "loss_suspected"

    legacy = {
        "schema_version": "dendrite_raw_archive_capture_witness.v1",
        "at": _iso(now),
        "event": CAPTURE_REJECTED,
        "provider": "claude",
        "error_class": "source_path_required",
    }
    with witness_path(raw_env["spool_root"]).open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(legacy, sort_keys=True) + "\n")
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 1
    assert report["status"] == "degraded"
    assert report["counts"]["capture_unclassified_1h"] == 1
    problem = next(item for item in report["problems"] if item["code"] == "capture_input_failed")
    assert problem["provider"] == "claude"
    assert problem["capture_classification"] == "unclassified"


def test_late_capture_success_recovers_matching_rejection_by_session_hash(raw_env):
    now = datetime.now(UTC)
    session_hash = "c" * 64
    append_capture_witness(
        raw_env["spool_root"],
        event=CAPTURE_REJECTED,
        provider="omp",
        error_class="source_path_required",
        session_id_hash=session_hash,
    )
    append_capture_witness(
        raw_env["spool_root"],
        event=CAPTURE_SPOOLED,
        provider="omp",
        session_id_hash=session_hash,
    )
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now + timedelta(seconds=1),
    )
    assert rc == 0
    assert report["status"] == "healthy"
    assert report["counts"]["capture_rejected_1h"] == 1
    assert report["counts"]["capture_recovered_1h"] == 1
    assert report["counts"]["capture_unclassified_1h"] == 0
    assert report["problems"] == []


def test_noise_rate_anomaly_is_signal_not_freshness_failure(raw_env):
    now = datetime.now(UTC)
    for _ in range(10):
        append_capture_witness(
            raw_env["spool_root"],
            event=CAPTURE_REJECTED,
            provider="omp",
            error_class="source_path_required",
            capture_context=_noise_context(),
        )
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 0
    assert report["status"] == "healthy"
    assert report["counts"]["capture_noise_confirmed_1h"] == 10
    assert report["problems"] == []
    assert {"code": "noise_rate_anomaly", "provider": "omp", "severity": "warning"} in report["signals"]


def test_capture_failure_witness_degrades_immediately_and_rolls_out_of_window(raw_env):
    now = datetime.now(UTC)
    append_capture_witness(
        raw_env["spool_root"],
        event=CAPTURE_REJECTED,
        provider="omp",
        error_class="invalid_capture_request",
    )
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 1
    assert report["status"] == "degraded"
    assert report["counts"]["capture_rejected_1h"] == 1
    assert any(problem["code"] == "capture_input_failed" and problem["provider"] == "omp" for problem in report["problems"])

    later = now + timedelta(hours=2)
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=later,
    )
    assert rc == 0
    assert report["status"] == "healthy"
    assert report["counts"]["capture_rejected_1h"] == 0


def test_freshness_monitor_does_not_mutate_spool(raw_env):
    _enqueue(raw_env)
    append_capture_witness(raw_env["spool_root"], event=CAPTURE_SPOOLED, provider="omp")

    def snapshot(root: Path) -> dict:
        result = {}
        for path in sorted(item for item in root.rglob("*") if item.is_file()):
            relative = str(path.relative_to(root))
            result[relative] = (
                path.read_bytes(),
                path.stat().st_mtime_ns,
                stat.S_IMODE(path.stat().st_mode),
            )
        return result

    before = snapshot(raw_env["spool_root"])
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    after = snapshot(raw_env["spool_root"])
    assert rc in {0, 1, 3}
    assert before == after
    assert not raw_env["state_file"].is_relative_to(raw_env["spool_root"])
    _assert_public_output_clean(report, raw_env)


def test_synthetic_normal_capture_ack_flow_stays_healthy(raw_env, fake_ingress, capsys):
    base_url, _state = fake_ingress
    source = _source(raw_env)
    rc = capture_main(
        [
            "--provider", "omp",
            "--source-path", str(source),
            "--session-id", SESSION_ID,
            "--machine-id", MACHINE_ID,
            "--spool", str(raw_env["spool_root"]),
            "--allowed-root", str(raw_env["source_root"]),
        ]
    )
    assert rc == 0
    _assert_public_output_clean(capsys.readouterr().out, raw_env)

    before_report, before_rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert before_rc == 0
    assert before_report["status"] == "healthy"
    assert before_report["input_state"] == "live_debt_present"
    assert before_report["providers"]["omp"]["state"] == "within_budget"
    assert before_report["counts"]["capture_events_24h"] == 1

    drain_report = drain_raw_archive_spool_once(
        spool=raw_env["spool"],
        base_url=base_url,
        credential_store=raw_env["credential"],
        allowed_roots=[raw_env["source_root"]],
        provider="omp",
    )
    assert drain_report["status"] == "acked"
    acked_files = list((raw_env["spool_root"] / "acked").glob("*.json"))
    assert len(acked_files) == 1
    acked_payload = json.loads(acked_files[0].read_text(encoding="utf-8"))
    assert acked_payload["acknowledged_at"]

    after_report, after_rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert after_rc == 0
    assert after_report["status"] == "healthy"
    assert after_report["counts"]["live_debt"] == 0
    assert after_report["providers"]["omp"]["state"] == "capture_observed"
    assert after_report["coverage"]["commit_time"] == "acknowledged_at"
    assert after_report["input_state"] == "capture_observed"
    _assert_public_output_clean(after_report, raw_env)


def test_synthetic_stalled_capture_requires_two_ticks_and_recovers(raw_env, fake_ingress, capsys):
    base_url, _state = fake_ingress
    source = _source(raw_env)
    rc = capture_main(
        [
            "--provider", "omp",
            "--source-path", str(source),
            "--session-id", SESSION_ID,
            "--machine-id", MACHINE_ID,
            "--spool", str(raw_env["spool_root"]),
            "--allowed-root", str(raw_env["source_root"]),
        ]
    )
    assert rc == 0
    capsys.readouterr()
    pending = list((raw_env["spool_root"] / "pending").glob("*.json"))
    assert len(pending) == 1
    payload = json.loads(pending[0].read_text(encoding="utf-8"))
    start = datetime.now(UTC)
    payload["observed_at"] = _iso(start - timedelta(minutes=45))
    pending[0].write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")

    first, first_rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=start,
    )
    assert first_rc == 1
    assert first["status"] == "degraded"
    assert first["providers"]["omp"]["state"] == "stall_pending_confirmation"
    assert {"code": "commit_progress_stall_pending_confirmation", "provider": "omp"} in first["problems"]
    assert {"code": "commit_progress_stalled", "provider": "omp"} not in first["problems"]

    second_time = start + timedelta(seconds=180)
    second, second_rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=second_time,
    )
    assert second_rc == 1
    assert second["status"] == "stalled"
    assert second["providers"]["omp"]["state"] == "stalled"
    assert {"code": "commit_progress_stalled", "provider": "omp"} in second["problems"]
    assert second["input_state"] == "live_debt_present"
    _assert_public_output_clean(second, raw_env)

    drain_report = drain_raw_archive_spool_once(
        spool=raw_env["spool"],
        base_url=base_url,
        credential_store=raw_env["credential"],
        allowed_roots=[raw_env["source_root"]],
        provider="omp",
    )
    assert drain_report["status"] == "acked"
    recovered, recovered_rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert recovered_rc == 0
    assert recovered["status"] == "healthy"
    assert recovered["counts"]["live_debt"] == 0
    assert recovered["problems"] == []


def test_future_capture_timestamp_is_unknown_not_false_stall(raw_env):
    now = datetime.now(UTC)
    _enqueue(raw_env, observed_at=_iso(now + timedelta(hours=1)))
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
    )
    assert rc == 3
    assert report["status"] == "unknown"
    assert "future_timestamp" in report["unknowns"]
    assert not any(problem["code"] == "commit_progress_stalled" for problem in report["problems"])


def test_scan_cap_is_unknown_not_arbitrary_health_verdict(raw_env):
    now = datetime.now(UTC)
    pending = raw_env["spool_root"] / "pending"
    for index in range(101):
        (pending / f"fixture-{index:03d}.json").write_text("{}\n", encoding="utf-8")
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
        now=now,
        scan_limit=100,
    )
    assert rc == 3
    assert report["status"] == "unknown"
    assert report["scan_truncated"] is True
    assert "scan_truncated" in report["unknowns"]
    assert report["coverage"]["scan"] == "truncated"
    assert report["input_state"] == "input_observability_unknown"


def test_incomplete_trailing_witness_line_is_not_malformed_evidence(raw_env):
    append_capture_witness(raw_env["spool_root"], event=CAPTURE_SPOOLED, provider="omp")
    with witness_path(raw_env["spool_root"]).open("a", encoding="utf-8") as handle:
        handle.write('{"schema_version":"dendrite_raw_archive_capture_witness.v1","event":"cap')
    report, _rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert "witness_malformed" not in report["unknowns"]
    assert report["counts"]["capture_events_24h"] == 1

    with witness_path(raw_env["spool_root"]).open("a", encoding="utf-8") as handle:
        handle.write('bad\n')
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=raw_env["state_file"],
    )
    assert rc == 3
    assert "witness_malformed" in report["unknowns"]


def test_state_file_write_does_not_change_existing_parent_permissions(raw_env):
    parent = raw_env["tmp"] / "shared-state-parent"
    parent.mkdir()
    parent.chmod(0o755)
    state_file = parent / "freshness-state.json"
    report, rc = run_freshness_check(
        spool=raw_env["spool_root"],
        state_file=state_file,
    )
    assert rc == 0
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755
    assert stat.S_IMODE(state_file.stat().st_mode) == 0o600
    assert report["status"] == "healthy"


def test_freshness_cli_outputs_exactly_one_compact_clean_line(raw_env, capsys):
    from dendrite.raw_freshness import main as freshness_main

    rc = freshness_main(
        [
            "--spool", str(raw_env["spool_root"]),
            "--state-file", str(raw_env["state_file"]),
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    lines = captured.out.splitlines()
    assert len(lines) == 1
    report = json.loads(lines[0])
    assert report["schema_version"] == "dendrite_raw_archive_freshness.v1"
    assert report["status"] == "healthy"
    assert ", " not in lines[0]
    _assert_public_output_clean(lines[0], raw_env)


def test_capture_witness_concurrent_appends_are_complete_json_lines(raw_env):
    errors = []

    def worker():
        try:
            for _ in range(20):
                append_capture_witness(raw_env["spool_root"], event=CAPTURE_SPOOLED, provider="omp")
        except Exception as exc:  # noqa: BLE001 - collected for assertion
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert errors == []
    lines = witness_path(raw_env["spool_root"]).read_text(encoding="utf-8").splitlines()
    assert len(lines) == 160
    parsed = [json.loads(line) for line in lines]
    assert all(event["event"] == CAPTURE_SPOOLED for event in parsed)
    assert rotated_witness_path(raw_env["spool_root"]).exists() is False
