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

def make_devin_db(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)

    def msg(role: str, content: str, **extra) -> str:
        payload = {"role": role, "content": content}
        payload.update(extra)
        return json.dumps(payload)

    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE sessions(id TEXT PRIMARY KEY,main_chain_id INTEGER,working_directory TEXT,created_at INTEGER)"
    )
    conn.execute(
        "CREATE TABLE message_nodes(session_id TEXT,node_id INTEGER,parent_node_id INTEGER,"
        "chat_message TEXT,metadata TEXT,UNIQUE(session_id,node_id))"
    )
    conn.executemany(
        "INSERT INTO sessions VALUES (?,?,?,?)",
        [("sess-a", 1, "/tmp", 1), ("sess-b", 0, "/tmp", 2), ("sess-null", None, "/tmp", 3)],
    )
    conn.executemany(
        "INSERT INTO message_nodes VALUES (?,?,?,?,?)",
        [
            ("sess-a", 0, None, msg("user", SECRET, metadata={"is_user_input": True}), None),
            ("sess-a", 1, 0, msg("assistant", "reply", phase="final_answer"), None),
            ("sess-a", 50, None, msg("user", "BRANCH-EXCLUDED", metadata={"is_user_input": True}), None),
            ("sess-b", 0, None, msg("user", "OTHER-SESSION", metadata={"is_user_input": True}), None),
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


def test_raw_source_adapter_is_abstract_and_subclasses_instantiate():
    from dendrite.raw_source_adapters import DevinSqliteRawSourceAdapter
    from dendrite.raw_source_adapters.base import RawSourceAdapter

    with pytest.raises(TypeError):
        RawSourceAdapter()

    class _Incomplete(RawSourceAdapter):
        pass

    with pytest.raises(TypeError):
        _Incomplete()

    class _Ok(RawSourceAdapter):
        def read_raw_bytes(self, locator: dict) -> bytes:
            return b"ok"

    assert _Ok().read_raw_bytes({}) == b"ok"
    for cls in (
        FileRawSourceAdapter,
        HermesSqliteRawSourceAdapter,
        OpenCodeSqliteRawSourceAdapter,
        DevinSqliteRawSourceAdapter,
    ):
        assert isinstance(cls(), RawSourceAdapter)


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


def _capture_args(source_path="", allowed_root=None):
    return SimpleNamespace(
        stdin_json=True,
        provider="",
        session_id="",
        source_path=source_path,
        machine_id="machine-1",
        allowed_root=[str(path) for path in (allowed_root or [])],
    )


def test_cli_antigravity_payload_uses_conversation_identity(tmp_path, monkeypatch):
    source = tmp_path / "brain" / "conversation" / "transcript.jsonl"
    source.parent.mkdir(parents=True)
    source.write_text("{}\n", encoding="utf-8")
    conversation_id = "ffeb1faf-78d2-4c12-803e-684d6148b1ec"
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "antigravity",
        "conversationId": conversation_id,
        "transcriptPath": str(source),
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[tmp_path / "brain"]))
    assert request["provider"] == "antigravity"
    assert request["session_id"] == conversation_id
    assert request["source_path"] == str(source)


def test_cli_gemini_payload_derives_identity_from_transcript_filename(tmp_path, monkeypatch):
    source = tmp_path / "chats" / "session-2026-06-07T04-05-96373a3d.jsonl"
    source.parent.mkdir(parents=True)
    source.write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "gemini",
        "transcript_path": str(source),
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[tmp_path / "chats"]))
    assert request["session_id"] == "96373a3d"
    assert request["source_path"] == str(source)


def test_cli_stdin_source_path_alias_is_preserved(tmp_path, monkeypatch):
    source = tmp_path / "sessions" / "transcript.jsonl"
    source.parent.mkdir()
    source.write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "omp",
        "session_id": "session-source-path-1",
        "source_path": str(source),
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[source.parent]))
    assert request["source_path"] == str(source)


def test_cli_opencode_payload_accepts_provider_locator_key(tmp_path, monkeypatch):
    db = make_opencode_db(tmp_path / "store" / "opencode.db")
    monkeypatch.delenv("OPENCODE_DB_PATH", raising=False)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "opencode",
        "session_id": "sess-a",
        "opencode_db_path": str(db),
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[db.parent]))
    assert request["session_id"] == "sess-a"
    assert request["source_path"] == str(db)


def test_cli_opencode_default_store_path_preserves_raw_locator_contract(tmp_path, monkeypatch):
    home = tmp_path / "opencode home"
    db = make_opencode_db(home / "opencode.db")
    monkeypatch.delenv("OPENCODE_DB_PATH", raising=False)
    monkeypatch.setenv("OPENCODE_HOME", str(home))
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "opencode",
        "session_id": "sess-a",
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[home]))
    assert request["source_path"] == str(db)


def test_cli_hermes_payload_accepts_provider_locator_key(tmp_path, monkeypatch):
    db = make_hermes_db(tmp_path / "profiles" / "metis" / "state.db")
    monkeypatch.delenv("HERMES_HOME", raising=False)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "hermes",
        "session_id": "sess-a",
        "hermes_db_path": str(db),
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[db.parent]))
    assert request["session_id"] == "sess-a"
    assert request["source_path"] == str(db)


def test_cli_hermes_session_only_uses_named_profile_raw_fallback(tmp_path, monkeypatch):
    home = tmp_path / "hermes-home"
    make_hermes_db(home / "state.db")
    named = make_hermes_db(home / "profiles" / "metis" / "state.db")
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "hermes",
        "session_id": "sess-a",
        "hermes_profile": "metis",
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[home]))
    assert request["session_id"] == "sess-a"
    assert request["source_path"] == str(named)


def test_cli_omp_session_only_payload_resolves_session_file(tmp_path, monkeypatch):
    session_id = "01JTESTABCDEFGH123456789"
    sessions = tmp_path / "agent" / "sessions"
    source = sessions / "project" / f"2026-11-08T00-26-37-718Z_{session_id}.jsonl"
    source.parent.mkdir(parents=True)
    source.write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path / "agent"))
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "omp",
        "session_id": session_id,
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[sessions]))
    assert request["session_id"] == session_id
    assert request["source_path"] == str(source)


def test_cli_explicit_missing_file_locator_is_spooled_for_later_retry(tmp_path, monkeypatch):
    missing = tmp_path / "sessions" / "missing.jsonl"
    missing.parent.mkdir()
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "omp",
        "session_id": "session-retry-12345",
        "transcript_path": str(missing),
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[tmp_path / "sessions"]))
    assert request["source_path"] == str(missing)


def test_cli_devin_ignores_stdin_locator_and_uses_synthetic_trusted_store(tmp_path, monkeypatch):
    home = tmp_path / "devin-home"
    trusted = make_devin_db(home / "cli" / "sessions.db")
    alternate = make_devin_db(tmp_path / "alternate" / "cli" / "sessions.db")
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(home))
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "devin",
        "session_id": "sess-a",
        "transcript_path": str(alternate),
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[home]))
    assert request["source_path"] == str(trusted)


def test_cli_devin_missing_trusted_store_is_spooled_for_later_retry(tmp_path, monkeypatch):
    home = tmp_path / "devin-home"
    trusted = home / "cli" / "sessions.db"
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(home))
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "provider": "devin",
        "session_id": "sess-a",
    })))
    request = _capture_payload_from_args(_capture_args(allowed_root=[home]))
    assert request["source_path"] == str(trusted)


def test_cli_devin_exact_trusted_source_arg_is_accepted_and_alternate_rejected(tmp_path, monkeypatch):
    home = tmp_path / "devin-home"
    trusted = make_devin_db(home / "cli" / "sessions.db")
    alternate = make_devin_db(tmp_path / "alternate" / "cli" / "sessions.db")
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(home))
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"provider": "devin", "session_id": "sess-a"})))

    request = _capture_payload_from_args(_capture_args(source_path=str(trusted), allowed_root=[home]))
    assert request["source_path"] == str(trusted)

    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"provider": "devin", "session_id": "sess-a"})))
    with pytest.raises(ValueError, match="source_policy_blocked"):
        _capture_payload_from_args(_capture_args(source_path=str(alternate), allowed_root=[home]))


def test_devin_capture_and_drain_succeed_through_trusted_anchor_parent_alias(tmp_path, monkeypatch):
    real_parent = tmp_path / "real"
    trusted_home = real_parent / "devin-home"
    make_devin_db(trusted_home / "cli" / "sessions.db")
    alias_parent = tmp_path / "alias"
    alias_parent.symlink_to(real_parent, target_is_directory=True)
    aliased_home = alias_parent / "devin-home"
    aliased_db = aliased_home / "cli" / "sessions.db"
    assert str(aliased_db) != str(aliased_db.resolve())

    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(aliased_home))
    monkeypatch.setattr(
        sys,
        "stdin",
        io.StringIO(json.dumps({"provider": "devin", "session_id": "sess-a"})),
    )
    request = _capture_payload_from_args(_capture_args())
    assert request["source_path"] == str(aliased_db)
    assert request["source_locator_hash"] == hashlib.sha256(
        str(aliased_db.resolve()).encode("utf-8")
    ).hexdigest()

    spool = RawArchiveSpool(tmp_path / "spool")
    spool.enqueue(request)
    client = StubClient()
    report = drain_raw_archive_spool_once(
        spool=spool,
        client=client,
        credential_store=credential(tmp_path),
    )

    assert report["status"] == "acked"
    assert report["acked"] == 1
    assert len(client.calls) == 1
    rows = parse_jsonl(client.calls[0]["body"])
    assert rows[0] == {
        "provider": "devin",
        "schema": "dendrite_raw_devin_session.v1",
        "session_id": "sess-a",
    }
    assert [row["node_id"] for row in rows[1:]] == [0, 1]
    assert rows[1]["chat_message"]["content"] == SECRET
    assert spool.depth_counts()["acked"] == 1


def test_devin_raw_adapter_registered_and_reads_main_chain_only(tmp_path, monkeypatch):
    from dendrite.raw_source_adapters import DevinSqliteRawSourceAdapter
    from dendrite.source_adapters.devin import read_devin_session_text

    db = make_devin_db(tmp_path / "devin" / "cli" / "sessions.db")
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(tmp_path / "devin"))
    adapter = raw_adapter_for("devin")
    assert isinstance(adapter, DevinSqliteRawSourceAdapter)
    assert "devin" in raw_supported_names()
    data = adapter.read_raw_bytes(
        {"provider": "devin", "source_path": str(db), "session_id": "sess-a"}
    )
    rows = parse_jsonl(data)
    assert rows[0] == {
        "provider": "devin",
        "schema": "dendrite_raw_devin_session.v1",
        "session_id": "sess-a",
    }
    assert [row["node_id"] for row in rows[1:]] == [0, 1]
    assert rows[1]["chat_message"]["content"] == SECRET
    assert "BRANCH-EXCLUDED" not in data.decode("utf-8")
    assert "OTHER-SESSION" not in data.decode("utf-8")
    text = read_devin_session_text(db, "sess-a")
    assert SECRET in text and "reply" in text
    with pytest.raises(ValueError):
        adapter.read_raw_bytes(
            {"provider": "devin", "source_path": str(db), "session_id": "sess-null"}
        )


def test_devin_raw_adapter_rejects_non_trusted_store(tmp_path, monkeypatch):
    home = tmp_path / "devin-home"
    make_devin_db(home / "cli" / "sessions.db")
    alternate = make_devin_db(tmp_path / "alternate" / "cli" / "sessions.db")
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(home))
    with pytest.raises(ValueError, match="source_policy_blocked"):
        raw_adapter_for("devin").read_raw_bytes(
            {"provider": "devin", "source_path": str(alternate), "session_id": "sess-a"}
        )


def test_devin_default_root_and_capture_resolve_from_session_only(tmp_path, monkeypatch):
    from dendrite.migrate_roots import default_source_roots

    home = tmp_path / "devin-home"
    db = make_devin_db(home / "cli" / "sessions.db")
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(home))
    assert default_source_roots()["devin"] == db
    request = build_capture_request(
        provider="devin",
        source_path="",
        session_id="sess-a",
        machine_id="machine-1",
        allowed_roots=[db.parent],
    )
    assert request["source_path"] == str(db)
    monkeypatch.delenv("DEVIN_SESSIONS_DIR")
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg"))
    assert default_source_roots()["devin"] == tmp_path / "xdg" / "devin" / "cli" / "sessions.db"


def test_devin_migrate_enumerates_fixture_db_and_spools_requests(tmp_path, monkeypatch):
    from dendrite.migrate_runner import migrate
    from dendrite.source_adapters.devin import enumerate_devin_sessions

    home = tmp_path / "devin-home"
    db = make_devin_db(home / "cli" / "sessions.db")
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(home))
    assert enumerate_devin_sessions(db) == [("sess-a", 1), ("sess-b", 0)]
    report = migrate(
        spool_root=tmp_path / "spool",
        roots={"devin": db},
        providers=["devin"],
        project="devin-cli",
        limit=10,
    )
    assert report["by_provider"]["devin"] == {
        "status": "ok",
        "found": 2,
        "spooled": 2,
        "errors": 0,
    }
    pending = list((tmp_path / "spool" / "pending").glob("*.json"))
    assert len(pending) == 2
    assert json.loads(pending[0].read_text(encoding="utf-8"))["provider"] == "devin"


def test_enumerate_and_count_devin_sessions_limit_bounds(tmp_path):
    from dendrite.source_adapters.devin import count_devin_sessions, enumerate_devin_sessions

    db = make_devin_db(tmp_path / "cli" / "sessions.db")
    assert enumerate_devin_sessions(db, limit=0) == []
    assert enumerate_devin_sessions(db, limit=-1) == []
    assert enumerate_devin_sessions(db, limit=1) == [("sess-a", 1)]
    assert enumerate_devin_sessions(db, limit=2) == [("sess-a", 1), ("sess-b", 0)]
    assert enumerate_devin_sessions(db, limit=None) == [("sess-a", 1), ("sess-b", 0)]
    assert count_devin_sessions(db) == 2


def test_read_devin_session_rows_single_snapshot_transaction(tmp_path):
    from dendrite.source_adapters.devin import read_devin_session_rows

    db = make_devin_db(tmp_path / "cli" / "sessions.db")
    rows = read_devin_session_rows(db, "sess-a")
    assert [row["node_id"] for row in rows] == [0, 1]
    assert SECRET in rows[0]["chat_message"]
    # Repeatable after the BEGIN/ROLLBACK snapshot: reads do not leak a
    # transaction or mutate the store.
    assert read_devin_session_rows(db, "sess-a") == rows
    with pytest.raises(ValueError, match="source_parse_failed"):
        read_devin_session_rows(db, "sess-null")
    assert read_devin_session_rows(db, "sess-b")[0]["node_id"] == 0


def test_devin_migrate_bounded_limit_required_and_limit(tmp_path):
    from dendrite.migrate_runner import migrate

    db = make_devin_db(tmp_path / "devin-home" / "cli" / "sessions.db")
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots={"devin": db}, providers=["devin"], project="devin-cli")
    devin = report["by_provider"]["devin"]
    assert devin["status"] == "bounded_limit_required"
    assert devin["found"] == 2
    assert devin["spooled"] == 0
    assert not spool.exists() or not list((spool / "pending").glob("*.json"))

    report = migrate(
        spool_root=spool, roots={"devin": db}, providers=["devin"], project="devin-cli", limit=1
    )
    assert report["by_provider"]["devin"] == {"status": "ok", "found": 1, "spooled": 1, "errors": 0}
    assert len(list((spool / "pending").glob("*.json"))) == 1


def test_cli_parser_provider_choices_include_devin():
    from dendrite.cli_parser import build_parser
    from dendrite.providers.registry import supported_names

    assert "devin" in supported_names()
    parser = build_parser()
    args = parser.parse_args(["raw-archive-capture", "--provider", "devin", "--spool", "spool"])
    assert args.provider == "devin"
    args = parser.parse_args(["provider", "hook-plan", "--provider", "devin", "--action", "install"])
    assert args.provider == "devin"
