from __future__ import annotations

import argparse
import contextlib
import fcntl
import hashlib
import io
import json
import logging
import os
import sqlite3
import stat
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import dendrite.raw_spool
from dendrite import cli as dendrite_cli
from dendrite import raw_cli
from dendrite.cli_parser import build_parser
from dendrite.raw_cli import drain_main
from dendrite.raw_credential import RawCredentialStore
from dendrite.raw_drain import DEFAULT_MAX_BYTES, DEFAULT_TIMEOUT_SECONDS, drain_raw_archive_spool_once
from dendrite.raw_spool import (
    default_machine_id,
    RawArchiveSpool,
    build_capture_request,
    lock_file_is_stale,
    sha256_hex,
    validate_source_path,
)

SECRET_BODY = "RAW-SECRET-BODY-marker-0123456789"
SESSION_ID = "session-secret-id-12345"
TOKEN = "machine-token-for-tests-0123456789"


class _Handler(BaseHTTPRequestHandler):
    state: dict = {"status": 201, "error": None, "requests": []}

    def log_message(self, fmt, *args):  # silence
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        type(self).state["requests"].append(
            {"path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body}
        )
        status = type(self).state["status"]
        error = type(self).state["error"]
        reasons = type(self).state.get("reasons")
        errors = type(self).state.get("errors")
        if errors is not None:
            payload = {"accepted": False, "status": "rejected", "errors": errors}
        elif reasons is not None:
            payload = {"status": "rejected", "reasons": reasons}
        elif error:
            payload = {"error": error}
        else:
            payload = {"status": "committed"}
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
def env(tmp_path):
    source_root = tmp_path / "sessions"
    source_root.mkdir()
    source = source_root / "proj" / "session-1.jsonl"
    source.parent.mkdir()
    source.write_text(SECRET_BODY + "\nsecond line\n", encoding="utf-8")
    spool_root = tmp_path / "raw-spool"
    spool = RawArchiveSpool(spool_root)
    credential = RawCredentialStore(tmp_path / "cred" / "raw-credential.json")
    credential.set(machine_id="machine-1", token=TOKEN)
    return {
        "tmp": tmp_path,
        "source_root": source_root,
        "source": source,
        "spool": spool,
        "spool_root": spool_root,
        "credential": credential,
    }


def test_raw_drain_env_defaults_override_and_safe_fallback(monkeypatch):
    from dendrite.raw_drain import (
        DEFAULT_MAX_ATTEMPTS,
        RAW_ARCHIVE_MAX_ATTEMPTS_ENV,
        RAW_ARCHIVE_MAX_BYTES_ENV,
        RAW_ARCHIVE_TIMEOUT_SECONDS_ENV,
        default_max_attempts,
        default_max_bytes,
        default_timeout_seconds,
    )

    for name in (RAW_ARCHIVE_MAX_BYTES_ENV, RAW_ARCHIVE_TIMEOUT_SECONDS_ENV, RAW_ARCHIVE_MAX_ATTEMPTS_ENV):
        monkeypatch.delenv(name, raising=False)
    assert default_max_bytes() == DEFAULT_MAX_BYTES
    assert default_timeout_seconds() == DEFAULT_TIMEOUT_SECONDS
    assert default_max_attempts() == DEFAULT_MAX_ATTEMPTS

    monkeypatch.setenv(RAW_ARCHIVE_MAX_BYTES_ENV, "12345")
    monkeypatch.setenv(RAW_ARCHIVE_TIMEOUT_SECONDS_ENV, "12.5")
    monkeypatch.setenv(RAW_ARCHIVE_MAX_ATTEMPTS_ENV, "3")
    assert default_max_bytes() == 12345
    assert default_timeout_seconds() == 12.5
    assert default_max_attempts() == 3

    for bad in ("0", "-5", "not-a-number", ""):
        monkeypatch.setenv(RAW_ARCHIVE_MAX_BYTES_ENV, bad)
        monkeypatch.setenv(RAW_ARCHIVE_TIMEOUT_SECONDS_ENV, bad)
        monkeypatch.setenv(RAW_ARCHIVE_MAX_ATTEMPTS_ENV, bad)
        assert default_max_bytes() == DEFAULT_MAX_BYTES
        assert default_timeout_seconds() == DEFAULT_TIMEOUT_SECONDS
        assert default_max_attempts() == DEFAULT_MAX_ATTEMPTS

    monkeypatch.setenv(RAW_ARCHIVE_TIMEOUT_SECONDS_ENV, "inf")
    assert default_timeout_seconds() == DEFAULT_TIMEOUT_SECONDS


def test_raw_drain_parser_defaults_match_env_helpers(monkeypatch):
    from dendrite import cli_parser
    from dendrite.raw_drain import (
        RAW_ARCHIVE_MAX_ATTEMPTS_ENV,
        RAW_ARCHIVE_MAX_BYTES_ENV,
        RAW_ARCHIVE_TIMEOUT_SECONDS_ENV,
        default_max_attempts,
        default_max_bytes,
        default_timeout_seconds,
    )

    monkeypatch.setenv(RAW_ARCHIVE_MAX_BYTES_ENV, "777")
    monkeypatch.setenv(RAW_ARCHIVE_TIMEOUT_SECONDS_ENV, "42.5")
    monkeypatch.setenv(RAW_ARCHIVE_MAX_ATTEMPTS_ENV, "4")
    expected = (default_timeout_seconds(), default_max_attempts(), default_max_bytes())
    assert expected == (42.5, 4, 777)

    via_build = build_parser().parse_args(
        ["raw-archive-drain", "--spool", "spool", "--ingress-url", "http://127.0.0.1:9"]
    )
    assert (via_build.timeout_seconds, via_build.max_attempts, via_build.max_bytes) == expected

    parser = argparse.ArgumentParser()
    raw_cli._add_drain_args(parser)
    via_raw_cli = parser.parse_args(["--spool", "spool", "--ingress-url", "http://127.0.0.1:9"])
    assert (via_raw_cli.timeout_seconds, via_raw_cli.max_attempts, via_raw_cli.max_bytes) == expected

    parser2 = argparse.ArgumentParser()
    cli_parser._add_drain_args(parser2)
    via_parser = parser2.parse_args(["--spool", "spool", "--ingress-url", "http://127.0.0.1:9"])
    assert (via_parser.timeout_seconds, via_parser.max_attempts, via_parser.max_bytes) == expected


def test_raw_drain_default_timeout_is_360_seconds():
    assert DEFAULT_TIMEOUT_SECONDS == 360.0
    args = build_parser().parse_args(
        ["raw-archive-drain", "--spool", "spool", "--ingress-url", "http://127.0.0.1:9"]
    )
    assert args.timeout_seconds == 360.0
    parser = argparse.ArgumentParser()
    raw_cli._add_drain_args(parser)
    assert parser.parse_args(["--spool", "spool", "--ingress-url", "http://127.0.0.1:9"]).timeout_seconds == 360.0


def capture(env, **overrides):
    request = build_capture_request(
        provider="omp",
        source_path=str(env["source"]),
        session_id=SESSION_ID,
        machine_id="machine-1",
        allowed_roots=[env["source_root"]],
        **overrides,
    )
    return env["spool"].enqueue(request)


def drain(env, base_url, **kwargs):
    kwargs.setdefault("allowed_roots", [env["source_root"]])
    return drain_raw_archive_spool_once(
        spool=env["spool"], base_url=base_url, credential_store=env["credential"], **kwargs
    )


def pending_payloads(env):
    return [json.loads(p.read_text(encoding="utf-8")) for p in env["spool"].files("pending")]


def test_capture_spool_is_locator_only_0600_and_deduped(env):
    path, deduplicated = capture(env)
    assert deduplicated is False
    text = path.read_text(encoding="utf-8")
    assert SECRET_BODY not in text
    payload = json.loads(text)
    assert payload["schema_version"] == "dendrite_raw_archive_capture.v1"
    assert payload["attempts"] == 0
    assert payload["session_id_hash"] == sha256_hex(f"omp\0{SESSION_ID}".encode())
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(env["spool_root"].stat().st_mode) == 0o700
    again, deduped = capture(env)
    assert deduped is True
    assert again == path
    assert env["spool"].depth_counts()["pending"] == 1


def test_enqueue_during_processing_creates_pending_and_drains_changed_content(env, fake_ingress):
    base_url, state = fake_ingress
    first, deduplicated = capture(env)
    assert deduplicated is False
    claimed = env["spool"].claim(first)
    assert claimed.parent.name == "processing"

    changed = b"CHANGED-AFTER-CLAIM\n"
    env["source"].write_bytes(changed)
    second, deduplicated = capture(env)
    assert deduplicated is False
    assert second != claimed
    assert second.parent.name == "pending"
    assert env["spool"].depth_counts()["processing"] == 1
    assert env["spool"].depth_counts()["pending"] == 1

    env["spool"].ack(claimed)
    report = drain(env, base_url)
    assert report["status"] == "acked"
    assert state["requests"][-1]["body"] == changed


def test_concurrent_enqueue_same_key_creates_single_pending(env):
    request = build_capture_request(
        provider="omp",
        source_path=str(env["source"]),
        session_id=SESSION_ID,
        machine_id="machine-1",
        allowed_roots=[env["source_root"]],
    )
    barrier = threading.Barrier(8)
    results: list[tuple[Path, bool]] = []
    errors: list[Exception] = []
    lock = threading.Lock()

    def worker():
        try:
            spool = RawArchiveSpool(env["spool_root"])
            barrier.wait(timeout=10)
            outcome = spool.enqueue(dict(request))
            with lock:
                results.append(outcome)
        except Exception as exc:  # noqa: BLE001 - collected and asserted below
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert errors == []
    assert len(results) == 8
    assert sum(1 for _path, deduped in results if not deduped) == 1
    assert sum(1 for _path, deduped in results if deduped) == 7
    assert len({path for path, _deduped in results}) == 1
    assert env["spool"].depth_counts()["pending"] == 1


def test_enqueue_succeeds_while_drain_lock_held(env):
    outcome: dict = {}

    def worker():
        try:
            outcome["result"] = capture(env)
        except Exception as exc:  # noqa: BLE001 - collected and asserted below
            outcome["error"] = exc

    with env["spool"].acquire_lock() as acquired:
        assert acquired is True
        thread = threading.Thread(target=worker)
        thread.start()
        thread.join(timeout=10)
        assert not thread.is_alive()
    assert "error" not in outcome
    path, deduplicated = outcome["result"]
    assert deduplicated is False
    assert path.parent.name == "pending"
    assert env["spool"].enqueue_lock_path.name == ".raw-archive-enqueue.lock"
    assert stat.S_IMODE(env["spool"].enqueue_lock_path.stat().st_mode) == 0o600


def test_capture_never_reads_source_body(env, monkeypatch):
    # A FIFO would block on open/read; capture must only stat/resolve.
    fifo = env["source_root"] / "fifo.jsonl"
    os.mkfifo(fifo)
    request = build_capture_request(
        provider="omp", source_path=str(fifo), session_id=SESSION_ID,
        machine_id="machine-1", allowed_roots=[env["source_root"]],
    )
    path, _ = env["spool"].enqueue(request)
    assert path.exists()


def test_capture_rejects_symlink_and_outside_root(env, tmp_path):
    link = env["source_root"] / "link.jsonl"
    link.symlink_to(env["source"])
    with pytest.raises(ValueError, match="source_symlink"):
        build_capture_request(provider="omp", source_path=str(link), session_id=SESSION_ID,
                              machine_id="machine-1", allowed_roots=[env["source_root"]])
    outside = tmp_path / "outside.jsonl"
    outside.write_text("x", encoding="utf-8")
    with pytest.raises(ValueError, match="source_outside_allowed_root"):
        build_capture_request(provider="omp", source_path=str(outside), session_id=SESSION_ID,
                              machine_id="machine-1", allowed_roots=[env["source_root"]])
    with pytest.raises(ValueError, match="source_outside_allowed_root"):
        validate_source_path("omp", str(outside), allowed_roots=[env["source_root"]])
    with pytest.raises(ValueError, match="source_unproven"):
        build_capture_request(provider="nope", source_path=str(env["source"]), session_id=SESSION_ID,
                              machine_id="machine-1", allowed_roots=[env["source_root"]])


def test_drain_201_acks_and_sends_contract_headers(env, fake_ingress):
    base_url, state = fake_ingress
    capture(env)
    report = drain(env, base_url)
    assert report["status"] == "acked"
    assert report["acked"] == 1
    assert env["spool"].depth_counts() == {"pending": 0, "processing": 0, "acked": 1, "quarantine": 0}
    assert len(state["requests"]) == 1
    req = state["requests"][0]
    assert req["path"] == "/v1/raw-archive/enqueue"
    assert req["body"] == env["source"].read_bytes()
    expected_sha = hashlib.sha256(req["body"]).hexdigest()
    h = req["headers"]
    assert h["x-content-sha256"] == expected_sha
    assert h["x-content-length"] == str(len(req["body"]))
    assert h["content-type"] == "application/octet-stream"
    assert h["authorization"] == f"Bearer {TOKEN}"
    assert h["x-raw-archive-credential"] == TOKEN
    assert h["x-machine-id"] == "machine-1"
    assert h["x-provider"] == "omp"
    assert h["x-session-id"] == sha256_hex(f"omp\0{SESSION_ID}".encode())
    assert h["x-session-id"] != SESSION_ID
    assert h["x-source-id"] == sha256_hex(str(env["source"].resolve()).encode())
    assert h["x-observed-at"]
    # Second drain is idle, no duplicate POST.
    report2 = drain(env, base_url)
    assert report2["status"] == "idle"
    assert len(state["requests"]) == 1


def test_drain_sqlite_source_id_is_composite_per_session(env, fake_ingress):
    from dendrite.raw_spool import composite_sqlite_source_id

    base_url, state = fake_ingress
    db_path = env["source_root"] / "state.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "CREATE TABLE messages (id INTEGER, session_id TEXT, role TEXT, content TEXT, timestamp REAL)"
        )
        conn.executemany(
            "INSERT INTO messages VALUES (?, ?, ?, ?, ?)",
            [
                (1, "sess-a-1111", "user", "alpha", 1.0),
                (2, "sess-b-2222", "user", "beta", 2.0),
            ],
        )
        conn.commit()
    finally:
        conn.close()

    locator_hash = sha256_hex(str(db_path.resolve()).encode("utf-8"))
    for session_id in ("sess-a-1111", "sess-b-2222"):
        request = build_capture_request(
            provider="hermes",
            source_path=str(db_path),
            session_id=session_id,
            machine_id="machine-1",
            allowed_roots=[env["source_root"]],
        )
        env["spool"].enqueue(request)

    report = drain(env, base_url)
    assert report["status"] == "acked"
    assert report["acked"] == 2
    assert len(state["requests"]) == 2

    expected = {}
    for session_id in ("sess-a-1111", "sess-b-2222"):
        session_hash = sha256_hex(f"hermes\0{session_id}".encode("utf-8"))
        expected[session_hash] = composite_sqlite_source_id(locator_hash, session_hash)
    seen_source_ids = set()
    for req in state["requests"]:
        headers = req["headers"]
        assert headers["x-source-id"] == expected[headers["x-session-id"]]
        assert headers["x-source-id"] != locator_hash
        seen_source_ids.add(headers["x-source-id"])
    assert seen_source_ids == set(expected.values())

    # Same (store, session) is deterministic after ack: re-capture reuses it.
    request = build_capture_request(
        provider="hermes",
        source_path=str(db_path),
        session_id="sess-a-1111",
        machine_id="machine-1",
        allowed_roots=[env["source_root"]],
    )
    env["spool"].enqueue(request)
    assert drain(env, base_url)["status"] == "acked"
    assert state["requests"][-1]["headers"]["x-source-id"] == expected[
        sha256_hex(b"hermes\0sess-a-1111")
    ]


@pytest.mark.parametrize("status", [401, 409, 503])
def test_drain_retryable_statuses_retain_and_later_ack(env, fake_ingress, status):
    base_url, state = fake_ingress
    state["status"] = status
    capture(env)
    report = drain(env, base_url)
    assert report["status"] == "retry_pending"
    assert report["retry_pending"] == 1
    payloads = pending_payloads(env)
    assert len(payloads) == 1
    assert payloads[0]["attempts"] == 1
    assert payloads[0]["last_error_class"] == f"http_{status}"
    state["status"] = 201
    report2 = drain(env, base_url)
    assert report2["status"] == "acked"
    assert env["spool"].depth_counts()["acked"] == 1


def test_drain_5xx_exhaustion_quarantines(env, fake_ingress):
    base_url, state = fake_ingress
    state["status"] = 503
    capture(env)
    drain(env, base_url, max_attempts=2)
    report = drain(env, base_url, max_attempts=2)
    assert report["status"] == "quarantined"
    assert env["spool"].depth_counts()["quarantine"] == 1
    entries = env["spool"].list_quarantine()
    assert entries[0]["reason"] == "http_503"
    assert entries[0]["attempts"] == 2


def test_drain_unreachable_retains(env):
    capture(env)
    report = drain(env, "http://127.0.0.1:9", timeout_seconds=2.0)
    assert report["status"] == "retry_pending"
    assert pending_payloads(env)[0]["attempts"] == 1
    assert pending_payloads(env)[0]["last_error_class"] == "ingress_unreachable"


def test_raw_drain_default_max_bytes_is_256mib():
    assert DEFAULT_MAX_BYTES == 256 * 1024 * 1024 == 268435456
    args = build_parser().parse_args(
        ["raw-archive-drain", "--spool", "/tmp/spool", "--ingress-url", "http://127.0.0.1:9"]
    )
    assert args.max_bytes == 268435456


def test_drain_max_bytes_boundary_exact_size_passes(env, fake_ingress):
    base_url, state = fake_ingress
    size = env["source"].stat().st_size
    capture(env)
    report = drain(env, base_url, max_bytes=size)
    assert report["status"] == "acked"
    assert len(state["requests"]) == 1
    # One byte over the same boundary quarantines without a POST.
    capture(env)
    report2 = drain(env, base_url, max_bytes=size - 1)
    assert report2["status"] == "oversized"
    assert report2["items"][0]["size_bucket"] == "lt_1mib"
    assert len(state["requests"]) == 1
    assert env["spool"].depth_counts()["quarantine"] == 1
    assert env["spool"].depth_counts()["pending"] == 0


def test_drain_default_gate_quarantines_sparse_over_256mib(env, fake_ingress):
    base_url, state = fake_ingress
    big = env["source_root"] / "proj" / "big.jsonl"
    with big.open("wb") as handle:
        handle.truncate(DEFAULT_MAX_BYTES + 1)
    request = build_capture_request(
        provider="omp",
        source_path=str(big),
        session_id=SESSION_ID,
        machine_id="machine-1",
        allowed_roots=[env["source_root"]],
    )
    env["spool"].enqueue(request)
    report = drain(env, base_url)
    assert report["status"] == "oversized"
    assert state["requests"] == []
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 1
    assert report["items"][0]["size_bucket"] == "from_256mib_to_1gib"
    entries = env["spool"].list_quarantine()
    assert entries[0]["reason"] == "payload_too_large"
    assert entries[0]["size_bucket"] == "from_256mib_to_1gib"
    notes = env["spool"].read_notifications()
    assert any(
        n["reason"] == "payload_too_large" and n["size_bucket"] == "from_256mib_to_1gib" for n in notes
    )
    # Exact byte count, body, full path, and session id stay out of results.
    exposed = json.dumps({"report": report, "entries": entries, "notes": notes})
    assert str(DEFAULT_MAX_BYTES + 1) not in exposed
    assert SECRET_BODY not in exposed
    assert str(big) not in exposed
    assert SESSION_ID not in exposed


def test_drain_413_quarantines_and_notifies(env, fake_ingress):
    base_url, state = fake_ingress
    state["status"] = 413
    capture(env)
    report = drain(env, base_url)
    assert report["status"] == "oversized"
    assert report["oversized"] == 1
    assert report["items"][0]["size_bucket"] == "lt_1mib"
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 1
    entries = env["spool"].list_quarantine()
    assert entries[0]["reason"] == "payload_too_large"
    assert entries[0]["http_status"] == 413
    assert entries[0]["size_bucket"] == "lt_1mib"
    notes = env["spool"].read_notifications()
    assert any(
        n["reason"] == "payload_too_large" and n["http_status"] == 413 and n["size_bucket"] == "lt_1mib"
        for n in notes
    )
    assert all(
        set(n) <= {"at", "reason", "source_locator_hash", "content_sha256", "http_status", "size_bucket"}
        for n in notes
    )
    assert env["source"].read_bytes() == (SECRET_BODY + "\nsecond line\n").encode()
    # Quarantined entries are skipped by later drains (no repeated POST).
    report2 = drain(env, base_url)
    assert report2["status"] == "idle"
    assert report2["attempted"] == 0
    assert len(state["requests"]) == 1
    assert env["spool"].depth_counts()["quarantine"] == 1


def test_drain_local_oversize_skips_post_and_quarantines(env, fake_ingress):
    base_url, state = fake_ingress
    capture(env)
    report = drain(env, base_url, max_bytes=4)
    assert report["status"] == "oversized"
    assert report["items"][0]["size_bucket"] == "lt_1mib"
    assert state["requests"] == []
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 1
    entries = env["spool"].list_quarantine()
    assert entries[0]["reason"] == "payload_too_large"
    assert entries[0]["size_bucket"] == "lt_1mib"
    assert any(n["reason"] == "payload_too_large" for n in env["spool"].read_notifications())
    # Later drains skip the quarantined entry instead of retrying it.
    report2 = drain(env, base_url, max_bytes=4)
    assert report2["attempted"] == 0
    assert state["requests"] == []
    # Explicit requeue (quarantine CLI path) makes it drainable again.
    moved = env["spool"].requeue_quarantine(all_entries=True)
    assert len(moved) == 1
    assert env["spool"].depth_counts()["pending"] == 1
    report3 = drain(env, base_url)
    assert report3["status"] == "acked"
    assert len(state["requests"]) == 1


def test_hash_mismatch_retries_then_quarantines(env, fake_ingress):
    base_url, state = fake_ingress
    state["status"] = 400
    state["error"] = "hash_mismatch"
    capture(env)
    first = drain(env, base_url, max_attempts=2)
    assert first["status"] == "retry_pending"
    assert pending_payloads(env)[0]["last_error_class"] == "hash_mismatch"
    second = drain(env, base_url, max_attempts=2)
    assert second["status"] == "quarantined"
    assert env["spool"].depth_counts()["quarantine"] == 1
    assert env["spool"].list_quarantine()[0]["reason"] == "hash_mismatch"

def test_drain_404_quarantines_immediately(env, fake_ingress):
    base_url, state = fake_ingress
    state["status"] = 404
    capture(env)
    report = drain(env, base_url)
    assert report["status"] == "quarantined"
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 1
    entries = env["spool"].list_quarantine()
    assert entries[0]["reason"] == "http_404"
    assert entries[0]["attempts"] == 1
    assert len(state["requests"]) == 1


def test_hash_mismatch_reasons_shape_retries_then_quarantines(env, fake_ingress):
    base_url, state = fake_ingress
    state["status"] = 400
    state["reasons"] = ["hash_mismatch"]
    capture(env)
    first = drain(env, base_url, max_attempts=2)
    assert first["status"] == "retry_pending"
    assert pending_payloads(env)[0]["last_error_class"] == "hash_mismatch"
    second = drain(env, base_url, max_attempts=2)
    assert second["status"] == "quarantined"
    assert env["spool"].depth_counts()["quarantine"] == 1
    assert env["spool"].list_quarantine()[0]["reason"] == "hash_mismatch"

def test_hash_mismatch_errors_shape_retries_then_quarantines(env, fake_ingress):
    base_url, state = fake_ingress
    state["status"] = 400
    state["errors"] = ["hash_mismatch"]
    capture(env)
    first = drain(env, base_url, max_attempts=2)
    assert first["status"] == "retry_pending"
    assert pending_payloads(env)[0]["last_error_class"] == "hash_mismatch"
    second = drain(env, base_url, max_attempts=2)
    assert second["status"] == "quarantined"
    assert env["spool"].depth_counts()["quarantine"] == 1
    assert env["spool"].list_quarantine()[0]["reason"] == "hash_mismatch"


def test_403_quarantines_immediately_and_requeue(env, fake_ingress):
    base_url, state = fake_ingress
    state["status"] = 403
    capture(env)
    report = drain(env, base_url)
    assert report["status"] == "quarantined"
    assert env["spool"].depth_counts()["quarantine"] == 1
    entries = env["spool"].list_quarantine()
    rendered = json.dumps(entries)
    assert str(env["source"]) not in rendered
    assert SESSION_ID not in rendered
    assert SECRET_BODY not in rendered
    moved = env["spool"].requeue_quarantine(entry_names={entries[0]["entry_name"]})
    assert len(moved) == 1
    assert env["spool"].depth_counts()["pending"] == 1
    assert pending_payloads(env)[0]["attempts"] == 0


def test_source_missing_retries_then_quarantines(env, fake_ingress):
    base_url, _state = fake_ingress
    capture(env)
    env["source"].unlink()
    first = drain(env, base_url, max_attempts=2)
    assert first["status"] == "retry_pending"
    assert pending_payloads(env)[0]["last_error_class"] == "source_missing"
    second = drain(env, base_url, max_attempts=2)
    assert second["status"] == "quarantined"
    assert env["spool"].list_quarantine()[0]["reason"] == "source_missing"
    assert any(n["reason"] == "source_missing" for n in env["spool"].read_notifications())

def test_corrupt_spool_entry_quarantined_without_blocking_queue(env, fake_ingress):
    base_url, state = fake_ingress
    bad = env["spool"].root / "pending" / "bad.json"
    bad.write_text("{corrupt", encoding="utf-8")
    capture(env)
    report = drain(env, base_url)
    counts = env["spool"].depth_counts()
    assert counts["quarantine"] == 1
    assert counts["acked"] == 1
    assert bad.name not in {p.name for p in env["spool"].files("pending")}
    assert len(state["requests"]) == 1
    # Next tick must not crash on the same poison entry again.
    assert drain(env, base_url)["status"] == "idle"


def test_drain_symlink_swap_quarantines_without_post(env, fake_ingress):
    base_url, state = fake_ingress
    capture(env)
    target = env["source_root"] / "elsewhere.jsonl"
    target.write_text("other", encoding="utf-8")
    env["source"].unlink()
    env["source"].symlink_to(target)
    report = drain(env, base_url)
    assert report["status"] == "quarantined"
    assert state["requests"] == []
    assert env["spool"].list_quarantine()[0]["reason"] == "source_symlink"


def test_lock_held_skips_and_stale_lock_file_recovers(env, fake_ingress):
    base_url, state = fake_ingress
    capture(env)
    lock_path = env["spool_root"] / ".raw-archive-drain.lock"
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        report = drain(env, base_url)
        assert report["status"] == "already_running"
        assert env["spool"].depth_counts()["pending"] == 1
    finally:
        os.close(fd)
    # Stale leftover lock file (dead pid, old timestamp) must not block.
    lock_path.write_text(json.dumps({"pid": 999999, "started_at": "2020-01-01T00:00:00Z"}), encoding="utf-8")
    assert lock_file_is_stale(lock_path, ttl_seconds=300.0) is True
    report = drain(env, base_url)
    assert report["status"] == "acked"
    meta = json.loads(lock_path.read_text(encoding="utf-8"))
    assert meta["pid"] == os.getpid()


def test_processing_orphan_recovered_by_next_drain(env, fake_ingress):
    base_url, _state = fake_ingress
    capture(env)
    claimed = env["spool"].claim_next()
    assert claimed.parent.name == "processing"
    report = drain(env, base_url)
    assert report["status"] == "acked"
    assert report["recovered_processing_count"] == 1


def test_credential_file_0600_rotate_revoke_and_separation(env, tmp_path, monkeypatch):
    monkeypatch.setenv("S3_SECRET_KEY", "s3-secret-value-must-not-leak")
    store = env["credential"]
    path = tmp_path / "cred" / "raw-credential.json"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    status = store.status()
    assert status["has_token"] is True
    assert TOKEN not in json.dumps(status)
    assert "s3-secret-value" not in json.dumps(status)
    old = store.get_token()
    rotated = store.rotate()
    assert rotated.generation == 2
    assert store.get_token() != old
    assert old not in path.read_text(encoding="utf-8") or rotated.token in path.read_text(encoding="utf-8")
    store.revoke()
    assert store.get_token() == ""
    assert store.status()["revoked"] is True


def test_drain_without_credential_leaves_pending_untouched(env, fake_ingress):
    base_url, state = fake_ingress
    capture(env)
    env["credential"].revoke()
    report = drain(env, base_url)
    assert report["status"] == "retry_pending"
    assert report["last_error_class"] == "credential_missing"
    assert report["attempted"] == 0
    assert pending_payloads(env)[0]["attempts"] == 0
    assert state["requests"] == []


def test_keychain_backend_with_fake_security(tmp_path):
    backing: dict[str, str] = {}

    class Result:
        def __init__(self, returncode, stdout=""):
            self.returncode = returncode
            self.stdout = stdout
            self.stderr = ""

    def fake_runner(argv, **kwargs):
        assert argv[0] == "security"
        if "add-generic-password" in argv:
            backing[argv[argv.index("-a") + 1]] = argv[argv.index("-w") + 1]
            return Result(0)
        if "find-generic-password" in argv:
            token = backing.get(argv[argv.index("-a") + 1], "")
            return Result(0 if token else 44, token)
        if "delete-generic-password" in argv:
            backing.pop(argv[argv.index("-a") + 1], None)
            return Result(0)
        return Result(1)

    store = RawCredentialStore(tmp_path / "meta.json", backend="keychain", runner=fake_runner)
    record = store.set(machine_id="machine-9", token="keychain-token-1")
    assert store.get_token() == "keychain-token-1"
    assert "keychain-token-1" not in (tmp_path / "meta.json.meta.json").read_text(encoding="utf-8")
    store.rotate()
    assert store.get_token() not in {"", "keychain-token-1"}
    assert store.status()["generation"] == record.generation + 1
    store.revoke()
    assert store.get_token() == ""


def test_cli_capture_and_drain_and_log_hygiene(env, fake_ingress, capsys, caplog):
    base_url, state = fake_ingress
    spool_dir = str(env["spool_root"])
    with caplog.at_level(logging.INFO, logger="dendrite.raw_drain"):
        rc = dendrite_cli.main([
            "raw-archive-capture", "--provider", "omp",
            "--source-path", str(env["source"]), "--session-id", SESSION_ID,
            "--machine-id", "machine-1", "--spool", spool_dir,
            "--allowed-root", str(env["source_root"]),
        ])
        assert rc == 0
        rc = dendrite_cli.main([
            "raw-archive-drain", "--once", "--spool", spool_dir,
            "--ingress-url", base_url, "--credential-file", str(tmp_cred(env)),
            "--allowed-root", str(env["source_root"]), "--provider", "omp",
        ])
        assert rc == 0
    out = capsys.readouterr().out
    combined = out + caplog.text
    assert SECRET_BODY not in combined
    assert SESSION_ID not in combined
    assert str(env["source"]) not in combined
    assert TOKEN not in combined
    assert len(state["requests"]) == 1
    assert env["spool"].depth_counts()["acked"] == 1


def tmp_cred(env) -> Path:
    return env["tmp"] / "cred" / "raw-credential.json"


def test_capture_main_unknown_provider_non_fatal_returns_zero_json_error(tmp_path, capsys):
    # Standalone entrypoint must not exit 2 via argparse choices; the
    # non-fatal JSON error + exit 0 contract belongs to raw_capture_command.
    rc = raw_cli.capture_main(
        [
            "--provider",
            "unknown",
            "--non-fatal",
            "--spool",
            str(tmp_path / "spool"),
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "error"
    assert out["error_class"] == "source_unproven"


def test_standalone_drain_main_and_quarantine_cli(env, fake_ingress, capsys):
    base_url, state = fake_ingress
    state["status"] = 403
    capture(env)
    rc = drain_main([
        "--once", "--spool", str(env["spool_root"]), "--ingress-url", base_url,
        "--credential-file", str(tmp_cred(env)), "--allowed-root", str(env["source_root"]),
        "--provider", "omp",
    ])
    assert rc == 1
    out = capsys.readouterr().out
    assert "http_403" in out
    rc = dendrite_cli.main([
        "raw-archive-quarantine", "--spool", str(env["spool_root"]), "list",
    ])
    assert rc == 0
    listed = json.loads(capsys.readouterr().out)
    assert listed["entries"][0]["reason"] == "http_403"
    assert str(env["source"]) not in json.dumps(listed)
    rc = dendrite_cli.main([
        "raw-archive-quarantine", "--spool", str(env["spool_root"]), "requeue", "--all", "--apply",
    ])
    assert rc == 0
    assert env["spool"].depth_counts()["pending"] == 1


# -- machine_id resolution: arg -> payload -> credential -> host fallback --

def _capture_cli(env, monkeypatch, *extra, stdin_payload=None):
    argv = [
        "raw-archive-capture", "--provider", "omp",
        "--spool", str(env["spool_root"]), "--allowed-root", str(env["source_root"]),
        *extra,
    ]
    if stdin_payload is not None:
        argv.append("--stdin-json")
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(stdin_payload)))
    else:
        argv += ["--source-path", str(env["source"]), "--session-id", SESSION_ID]
    assert dendrite_cli.main(argv) == 0
    payloads = pending_payloads(env)
    assert len(payloads) == 1
    return payloads[0]


def test_capture_machine_id_resolves_from_credential_store(env, monkeypatch, capsys):
    entry = _capture_cli(
        env, monkeypatch, "--machine-id", "",
        "--credential-file", str(tmp_cred(env)),
    )
    assert entry["machine_id"] == "machine-1"
    assert TOKEN not in capsys.readouterr().out
    spool_text = env["spool"].files("pending")[0].read_text(encoding="utf-8")
    assert TOKEN not in spool_text


def test_capture_explicit_machine_id_wins_over_payload_and_credential(env, monkeypatch):
    entry = _capture_cli(
        env, monkeypatch, "--machine-id", "explicit-1",
        "--credential-file", str(tmp_cred(env)),
        stdin_payload={
            "provider": "omp", "session_id": SESSION_ID,
            "transcript_path": str(env["source"]), "machine_id": "payload-1",
        },
    )
    assert entry["machine_id"] == "explicit-1"


def test_capture_payload_machine_id_wins_over_credential(env, monkeypatch):
    entry = _capture_cli(
        env, monkeypatch, "--machine-id", "   ",
        "--credential-file", str(tmp_cred(env)),
        stdin_payload={
            "provider": "omp", "session_id": SESSION_ID,
            "transcript_path": str(env["source"]), "machine_id": "payload-1",
        },
    )
    assert entry["machine_id"] == "payload-1"


def test_capture_falls_back_to_default_machine_id_without_credential(env, monkeypatch):
    entry = _capture_cli(
        env, monkeypatch, "--machine-id", "",
        "--credential-file", str(env["tmp"] / "missing-credential.json"),
    )
    assert entry["machine_id"] == default_machine_id()
    assert entry["machine_id"] != "machine-1"


def test_credential_peek_machine_id_missing_and_revoked(env, tmp_path):
    assert RawCredentialStore(tmp_path / "nope.json").peek_machine_id() == ""
    assert env["credential"].peek_machine_id() == "machine-1"
    env["credential"].revoke()
    assert env["credential"].peek_machine_id() == ""


def test_capture_via_dispatcher_resolves_credential_machine_id(env, monkeypatch, capsys):
    from dendrite.raw_dispatcher import main as dispatch_main

    payload = {
        "provider": "omp", "session_id": SESSION_ID,
        "transcript_path": str(env["source"]),
    }
    seen_argv: list[list[str]] = []

    def runner(argv, input_bytes=None, timeout_seconds=30.0):
        seen_argv.append(list(argv))
        if "raw-archive-capture" in argv[0]:
            monkeypatch.setattr(
                sys, "stdin", io.StringIO((input_bytes or b"").decode("utf-8"))
            )
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = raw_cli.capture_main(list(argv[1:]))
            return subprocess.CompletedProcess(
                argv, rc, stdout=buf.getvalue().encode(), stderr=b""
            )
        return subprocess.CompletedProcess(
            argv, 0, stdout=b'{"status": "spooled"}', stderr=b""
        )

    rc = dispatch_main(
        [
            "--project", "demo",
            "--transcript-spool", str(env["tmp"] / "transcript-spool"),
            "--raw-spool", str(env["spool_root"]),
            "--machine-id", "",
            "--credential-file", str(tmp_cred(env)),
            "--credential-backend", "file",
            "--allowed-root", str(env["source_root"]),
        ],
        stdin_bytes=json.dumps(payload).encode(),
        runner=runner,
    )
    assert rc == 0
    raw_argv = next(a for a in seen_argv if "raw-archive-capture" in a[0])
    assert "--credential-file" in raw_argv
    assert "--machine-id" not in raw_argv
    payloads = pending_payloads(env)
    assert len(payloads) == 1
    assert payloads[0]["machine_id"] == "machine-1"
    assert TOKEN not in capsys.readouterr().out


def _enqueue_file_capture(env, provider, root, filename, session_id):
    root.mkdir(parents=True, exist_ok=True)
    source = root / filename
    source.write_text(f"{provider}:{filename}\n", encoding="utf-8")
    request = build_capture_request(
        provider=provider,
        source_path=str(source),
        session_id=session_id,
        machine_id="machine-1",
        allowed_roots=[root],
    )
    entry, deduplicated = env["spool"].enqueue(request)
    assert deduplicated is False
    return source, entry


def test_scoped_drain_skips_other_provider_even_when_it_is_queue_head(env, fake_ingress):
    base_url, state = fake_ingress
    claude_source, claude_entry = _enqueue_file_capture(
        env, "claude", env["source_root"] / "claude", "claude.jsonl", "claude-session"
    )
    omp_source, omp_entry = _enqueue_file_capture(
        env, "omp", env["source_root"] / "omp", "omp.jsonl", "omp-session"
    )
    os.utime(claude_entry, (1_700_000_000, 1_700_000_000))
    os.utime(omp_entry, (1_700_000_001, 1_700_000_001))
    assert env["spool"].files("pending")[0] == claude_entry

    report = drain(env, base_url, provider="omp", max_items=1)

    assert report["status"] == "acked"
    assert report["attempted"] == 1
    assert report["acked"] == 1
    assert len(state["requests"]) == 1
    assert state["requests"][0]["headers"]["x-provider"] == "omp"
    assert state["requests"][0]["body"] == omp_source.read_bytes()
    assert env["spool"].files("pending") == [claude_entry]
    pending = pending_payloads(env)
    assert len(pending) == 1
    assert pending[0]["provider"] == "claude"
    assert pending[0]["attempts"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 0
    assert env["spool"].read_notifications() == []
    assert claude_source.exists()


def test_scoped_drain_leaves_malformed_entries_untouched(env, fake_ingress):
    base_url, state = fake_ingress
    bad = env["spool_root"] / "pending" / "bad.json"
    bad.write_text("{corrupt", encoding="utf-8")
    os.utime(bad, (1_700_000_000, 1_700_000_000))
    _source, good_entry = _enqueue_file_capture(
        env, "omp", env["source_root"] / "omp", "omp.jsonl", "omp-session"
    )
    os.utime(good_entry, (1_700_000_001, 1_700_000_001))
    assert env["spool"].files("pending")[0] == bad

    report = drain(env, base_url, provider="omp")

    assert report["status"] == "acked"
    assert report["attempted"] == 1
    assert len(state["requests"]) == 1
    assert bad in env["spool"].files("pending")
    assert env["spool"].depth_counts()["quarantine"] == 0
    assert env["spool"].read_notifications() == []


def test_scoped_drain_respects_custom_root_scope_without_quarantining_other_root(env, fake_ingress):
    base_url, state = fake_ingress
    root_a = env["tmp"] / "root-a"
    root_b = env["tmp"] / "root-b"
    source_a, entry_a = _enqueue_file_capture(env, "omp", root_a, "a.jsonl", "session-a")
    source_b, entry_b = _enqueue_file_capture(env, "omp", root_b, "b.jsonl", "session-b")
    os.utime(entry_a, (1_700_000_000, 1_700_000_000))
    os.utime(entry_b, (1_700_000_001, 1_700_000_001))

    report_a = drain(env, base_url, provider="omp", allowed_roots=[root_a])

    assert report_a["status"] == "acked"
    assert report_a["attempted"] == 1
    assert len(state["requests"]) == 1
    assert state["requests"][0]["body"] == source_a.read_bytes()
    assert env["spool"].files("pending") == [entry_b]
    pending = pending_payloads(env)
    assert len(pending) == 1
    assert pending[0]["attempts"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 0
    assert env["spool"].read_notifications() == []

    report_b = drain(env, base_url, provider="omp", allowed_roots=[root_b])

    assert report_b["status"] == "acked"
    assert report_b["attempted"] == 1
    assert len(state["requests"]) == 2
    assert state["requests"][1]["body"] == source_b.read_bytes()
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["acked"] == 2
    assert env["spool"].depth_counts()["quarantine"] == 0


def test_scoped_drain_without_explicit_roots_uses_provider_default_scope(env, fake_ingress, monkeypatch):
    base_url, state = fake_ingress
    root_a = env["tmp"] / "root-a"
    root_b = env["tmp"] / "root-b"
    source_a, entry_a = _enqueue_file_capture(env, "omp", root_a, "a.jsonl", "session-a")
    source_b, entry_b = _enqueue_file_capture(env, "omp", root_b, "b.jsonl", "session-b")
    os.utime(entry_a, (1_700_000_000, 1_700_000_000))
    os.utime(entry_b, (1_700_000_001, 1_700_000_001))
    monkeypatch.setattr(dendrite.raw_spool, "default_allowed_roots", lambda _provider: [root_a])

    report_a = drain_raw_archive_spool_once(
        spool=env["spool"],
        base_url=base_url,
        credential_store=env["credential"],
        provider="omp",
        allowed_roots=None,
    )

    assert report_a["status"] == "acked"
    assert report_a["attempted"] == 1
    assert len(state["requests"]) == 1
    assert state["requests"][0]["body"] == source_a.read_bytes()
    assert env["spool"].files("pending") == [entry_b]
    pending = pending_payloads(env)
    assert len(pending) == 1
    assert pending[0]["attempts"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 0
    assert env["spool"].read_notifications() == []

    report_b = drain(env, base_url, provider="omp", allowed_roots=[root_b])

    assert report_b["status"] == "acked"
    assert report_b["attempted"] == 1
    assert len(state["requests"]) == 2
    assert state["requests"][1]["body"] == source_b.read_bytes()
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["acked"] == 2
    assert env["spool"].depth_counts()["quarantine"] == 0


def test_scoped_drain_rejects_in_scope_symlink_without_post(env, fake_ingress):
    base_url, state = fake_ingress
    root = env["tmp"] / "root-scope"
    source, _entry = _enqueue_file_capture(env, "omp", root, "scoped.jsonl", "session-scoped")
    target = env["tmp"] / "outside-target.jsonl"
    target.write_text("outside\n", encoding="utf-8")
    source.unlink()
    source.symlink_to(target)

    report = drain(env, base_url, provider="omp", allowed_roots=[root])

    assert report["status"] == "quarantined"
    assert report["items"][0]["reason"] == "source_symlink"
    assert state["requests"] == []
    assert env["spool"].depth_counts()["quarantine"] == 1
    assert env["spool"].list_quarantine()[0]["reason"] == "source_symlink"


def test_unscoped_drain_still_rejects_explicit_root_escape_without_post(env, fake_ingress):
    base_url, state = fake_ingress
    root = env["tmp"] / "root-scope"
    _source, entry = _enqueue_file_capture(env, "omp", root, "scoped.jsonl", "session-scoped")
    outside = env["tmp"] / "outside.jsonl"
    outside.write_text("outside\n", encoding="utf-8")
    payload = json.loads(entry.read_text(encoding="utf-8"))
    payload["source_path"] = str(outside)
    env["spool"].update(entry, payload)

    report = drain(env, base_url, provider="", allowed_roots=[root])

    assert report["status"] == "quarantined"
    assert report["items"][0]["reason"] == "source_outside_allowed_root"
    assert state["requests"] == []
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 1
    assert env["spool"].list_quarantine()[0]["reason"] == "source_outside_allowed_root"


def test_machine_id_credential_mismatch_quarantines_before_post_and_matching_still_acks(env, fake_ingress):
    base_url, state = fake_ingress
    request = build_capture_request(
        provider="omp",
        source_path=str(env["source"]),
        session_id=SESSION_ID,
        machine_id="machine-2",
        allowed_roots=[env["source_root"]],
    )
    env["spool"].enqueue(request)

    report = drain(env, base_url)

    assert report["status"] == "quarantined"
    assert report["items"][0]["reason"] == "machine_id_credential_mismatch"
    assert report["items"][0]["http_status"] is None
    assert state["requests"] == []
    assert env["spool"].depth_counts()["pending"] == 0
    assert env["spool"].depth_counts()["quarantine"] == 1
    entries = env["spool"].list_quarantine()
    assert entries[0]["reason"] == "machine_id_credential_mismatch"
    assert entries[0]["http_status"] is None
    assert entries[0]["attempts"] == 0
    notes = env["spool"].read_notifications()
    assert any(
        note["reason"] == "machine_id_credential_mismatch" and note["http_status"] is None
        for note in notes
    )
    exposed = json.dumps({"report": report, "entries": entries, "notes": notes})
    assert "machine-1" not in exposed
    assert "machine-2" not in exposed
    assert TOKEN not in exposed
    assert SECRET_BODY not in exposed
    assert SESSION_ID not in exposed

    capture(env)
    matching = drain(env, base_url)
    assert matching["status"] == "acked"
    assert len(state["requests"]) == 1
    assert state["requests"][0]["headers"]["x-machine-id"] == "machine-1"


def test_raw_drain_provider_argument_and_unknown_provider_json(tmp_path, capsys):
    argv = [
        "raw-archive-drain", "--once", "--spool", str(tmp_path / "spool"),
        "--ingress-url", "http://127.0.0.1:9", "--provider", "omp",
    ]
    assert build_parser().parse_args(argv).provider == "omp"
    with pytest.raises(ValueError, match="unknown_provider"):
        drain_raw_archive_spool_once(
            spool=RawArchiveSpool(tmp_path / "direct-spool"),
            credential_store=RawCredentialStore(tmp_path / "missing-credential.json"),
            provider="unknown",
        )

    rc = drain_main([
        "--once", "--spool", str(tmp_path / "spool"),
        "--ingress-url", "http://127.0.0.1:9", "--provider", "unknown",
    ])

    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "error"
    assert out["error_class"] == "unknown_provider"
