from __future__ import annotations

import hashlib
import io
import json
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from dendrite.raw_cli import _capture_payload_from_args
from dendrite.raw_credential import RawCredentialStore
from dendrite.raw_drain import drain_raw_archive_spool_once
from dendrite.raw_source_adapters import (
    FileRawSourceAdapter,
    HermesSqliteRawSourceAdapter,
    OpenCodeSqliteRawSourceAdapter,
    raw_adapter_for,
    raw_supported_names,
)
from dendrite.raw_spool import RawArchiveSpool, build_capture_request

SECRET = "RAW-SECRET-marker-0123456789"


def make_opencode_db(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE session_message (session_id TEXT, seq INTEGER, type TEXT, data TEXT)"
    )
    conn.executemany(
        "INSERT INTO session_message VALUES (?, ?, ?, ?)",
        [
            ("sess-a", 2, "user", json.dumps({"content": SECRET, "z": 1, "a": 2})),
            ("sess-b", 1, "user", json.dumps({"content": "OTHER-SESSION"})),
            ("sess-a", 1, "user", json.dumps({"content": "first"})),
            ("sess-a", 3, "assistant", "not-json-plain"),
        ],
    )
    conn.commit()
    conn.close()
    return path


def make_hermes_db(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE messages (id INTEGER, session_id TEXT, role TEXT, content TEXT, timestamp REAL)"
    )
    conn.executemany(
        "INSERT INTO messages VALUES (?, ?, ?, ?, ?)",
        [
            (2, "sess-a", "user", SECRET, 100.0),
            (1, "sess-b", "user", "OTHER-SESSION", 99.0),
            (3, "sess-a", "assistant", "reply", 100.0),
            (4, "sess-a", "user", "earlier", 50.0),
        ],
    )
    conn.commit()
    conn.close()
    return path


def parse_jsonl(data: bytes) -> list[dict]:
    return [json.loads(line) for line in data.decode("utf-8").splitlines()]


class StubClient:
    def __init__(self):
        self.calls = []

    def enqueue_stream(self, stream, **kwargs):
        self.calls.append({"body": stream.read(), **kwargs})
        return 201, ""


def credential(tmp_path: Path) -> RawCredentialStore:
    store = RawCredentialStore(tmp_path / "cred" / "raw-credential.json")
    store.set(machine_id="machine-1", token="machine-token-for-tests")
    return store


def test_file_adapter_reads_verbatim(tmp_path):
    source = tmp_path / "session.jsonl"
    source.write_bytes(b"a\nb\n\x00\xff")
    adapter = FileRawSourceAdapter()
    assert adapter.read_raw_bytes({"source_path": source}) == b"a\nb\n\x00\xff"
    assert isinstance(raw_adapter_for("omp"), FileRawSourceAdapter)
    assert raw_supported_names() == (
        "claude", "codex", "gemini", "antigravity", "grok", "hermes", "opencode", "omp", "devin",
    )


def test_opencode_raw_bytes_deterministic_seq_order(tmp_path):
    db = make_opencode_db(tmp_path / "store" / "opencode.db")
    adapter = OpenCodeSqliteRawSourceAdapter()
    locator = {"source_path": db, "session_id": "sess-a", "provider": "opencode"}
    first = adapter.read_raw_bytes(locator)
    assert first == adapter.read_raw_bytes(locator)  # deterministic re-read
    assert SECRET.encode() in first  # no redaction on the raw lane
    assert b"OTHER-SESSION" not in first
    records = parse_jsonl(first)
    assert records[0] == {
        "schema": "dendrite_raw_opencode_session.v1",
        "provider": "opencode",
        "session_id": "sess-a",
    }
    rows = records[1:]
    assert [row["order"] for row in rows] == [1, 2, 3]
    assert rows[1]["data"] == {"content": SECRET, "z": 1, "a": 2}
    assert rows[2]["data"] == "not-json-plain"
    assert all(row["type"] for row in rows)


def test_hermes_raw_bytes_deterministic_timestamp_rowid_order(tmp_path):
    db = make_hermes_db(tmp_path / "hermes" / "state.db")
    adapter = HermesSqliteRawSourceAdapter()
    locator = {"source_path": db, "session_id": "sess-a", "provider": "hermes"}
    first = adapter.read_raw_bytes(locator)
    assert first == adapter.read_raw_bytes(locator)
    assert SECRET.encode() in first
    assert b"OTHER-SESSION" not in first
    records = parse_jsonl(first)
    assert records[0]["schema"] == "dendrite_raw_hermes_session.v1"
    rows = records[1:]
    assert [row["content"] for row in rows] == ["earlier", SECRET, "reply"]
    assert [row["id"] for row in rows] == [4, 2, 3]  # timestamp, then rowid tiebreak
    assert all(row["session_id"] == "sess-a" for row in rows)


@pytest.mark.parametrize(
    "provider,builder,adapter_type",
    [
        ("opencode", make_opencode_db, OpenCodeSqliteRawSourceAdapter),
        ("hermes", make_hermes_db, HermesSqliteRawSourceAdapter),
    ],
)
def test_sqlite_drain_ships_extracted_bytes_not_whole_db(
    tmp_path, provider, builder, adapter_type
):
    db_name = "opencode.db" if provider == "opencode" else "state.db"
    db = builder(tmp_path / "store" / db_name)
    extracted = adapter_type().read_raw_bytes(
        {"source_path": db, "session_id": "sess-a", "provider": provider}
    )
    assert db.stat().st_size > len(extracted)
    spool = RawArchiveSpool(tmp_path / "spool")
    request = build_capture_request(
        provider=provider,
        source_path=str(db),
        session_id="sess-a",
        machine_id="machine-1",
        allowed_roots=[tmp_path / "store"],
    )
    spool.enqueue(request)
    client = StubClient()
    # max_bytes == extracted size: whole-DB shipping would trip oversize.
    report = drain_raw_archive_spool_once(
        spool=spool,
        client=client,
        credential_store=credential(tmp_path),
        allowed_roots=[tmp_path / "store"],
        max_bytes=len(extracted),
    )
    assert report["status"] == "acked"
    assert report["acked"] == 1
    assert len(client.calls) == 1
    assert client.calls[0]["body"] == extracted
    assert client.calls[0]["body"] != db.read_bytes()
    assert client.calls[0]["content_sha256"] == hashlib.sha256(extracted).hexdigest()
    assert spool.depth_counts()["acked"] == 1


def test_sqlite_extracted_over_max_bytes_quarantines_without_post(tmp_path):
    db = make_hermes_db(tmp_path / "store" / "state.db")
    adapter = HermesSqliteRawSourceAdapter()
    extracted = adapter.read_raw_bytes(
        {"source_path": db, "session_id": "sess-a", "provider": "hermes"}
    )
    spool = RawArchiveSpool(tmp_path / "spool")
    request = build_capture_request(
        provider="hermes",
        source_path=str(db),
        session_id="sess-a",
        machine_id="machine-1",
        allowed_roots=[tmp_path / "store"],
    )
    spool.enqueue(request)
    client = StubClient()
    kwargs = {
        "spool": spool,
        "client": client,
        "credential_store": credential(tmp_path),
        "allowed_roots": [tmp_path / "store"],
        "max_bytes": len(extracted) - 1,
    }
    report = drain_raw_archive_spool_once(**kwargs)
    assert report["status"] == "oversized"
    assert report["items"][0]["size_bucket"] == "lt_1mib"
    assert client.calls == []
    assert spool.depth_counts()["pending"] == 0
    assert spool.depth_counts()["quarantine"] == 1
    entries = spool.list_quarantine()
    assert entries[0]["reason"] == "payload_too_large"
    assert entries[0]["size_bucket"] == "lt_1mib"
    # Quarantined: a later drain does not retry the extraction/POST.
    report2 = drain_raw_archive_spool_once(**kwargs)
    assert report2["attempted"] == 0
    assert client.calls == []


def test_capture_resolves_opencode_default_db_from_session_only(tmp_path, monkeypatch):
    db = make_opencode_db(tmp_path / "store" / "opencode.db")
    monkeypatch.setenv("OPENCODE_DB_PATH", str(db))
    request = build_capture_request(
        provider="opencode",
        source_path="",
        session_id="sess-a",
        machine_id="machine-1",
        allowed_roots=[db.parent],
    )
    assert request["source_path"] == str(db)
    assert request["source_locator_hash"] == hashlib.sha256(str(db.resolve()).encode()).hexdigest()


def test_capture_resolves_hermes_profile_state_db(tmp_path, monkeypatch):
    home = tmp_path / "hermes-home"
    db = home / "profiles" / "pro1" / "state.db"
    db.parent.mkdir(parents=True)
    db.write_bytes(b"")
    monkeypatch.setenv("HERMES_HOME", str(home))
    request = build_capture_request(
        provider="hermes",
        source_path="",
        session_id="sess-a",
        machine_id="machine-1",
        allowed_roots=[home],
        source_payload={"hermes_profile": "pro1"},
    )
    assert request["source_path"] == str(db)


def test_capture_session_only_without_default_db_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setenv("OPENCODE_DB_PATH", str(tmp_path / "missing" / "opencode.db"))
    with pytest.raises(ValueError):
        build_capture_request(
            provider="opencode",
            source_path="",
            session_id="sess-a",
            machine_id="machine-1",
            allowed_roots=[tmp_path],
        )


def test_cli_live_opencode_payload_session_id_only(tmp_path, monkeypatch):
    db = make_opencode_db(tmp_path / "store" / "opencode.db")
    monkeypatch.setenv("OPENCODE_DB_PATH", str(db))
    monkeypatch.setattr(
        sys, "stdin", io.StringIO(json.dumps({"provider": "opencode", "sessionID": "sess-a"}))
    )
    args = SimpleNamespace(
        stdin_json=True,
        provider="",
        session_id="",
        source_path="",
        machine_id="machine-1",
        allowed_root=[str(db.parent)],
    )
    request = _capture_payload_from_args(args)
    assert request["provider"] == "opencode"
    assert request["session_id"] == "sess-a"
    assert request["source_path"] == str(db)
