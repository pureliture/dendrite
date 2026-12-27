"""Devin local CLI provider capture tests (synthetic fixtures only)."""
from __future__ import annotations

import hashlib
import io
import json
import os
import sqlite3
import stat
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from dendrite.cli import main
from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.drain_builder import adapter_for, build_drain_document
from dendrite.migrate_runner import MIGRATION_PROVIDERS, migrate
from dendrite.migrate_requests import build_devin_migration_request
from dendrite.providers.contracts import no_op_hook_response, normalize_provider_event
from dendrite.providers.contracts_def import build_default_provider_source_contracts
from dendrite.providers.doctor import build_provider_doctor_report
from dendrite.providers.hook_plan import build_provider_hook_plan
from dendrite.providers.locators import resolve_devin_session_locator
from dendrite.providers.normalize import SUPPORTED_TRANSCRIPT_PROVIDERS, normalize_provider_capture_request
from dendrite.providers.registry import adapter_kind_for
from dendrite.source_adapters.devin import (
    DevinSqliteSourceAdapter,
    derive_devin_project_label,
    enumerate_devin_sessions,
    read_devin_session_text,
)
from dendrite.transcript_drain import drain_transcript_spool_once
from dendrite.transcript_ingest import build_ingress_enqueue_request_body
from dendrite.transcript_outbox import LEGACY_SNAPSHOT_SCHEMA_VERSION, SNAPSHOT_SCHEMA_VERSION

PROJECT = "dendrite"
SESSION_ID = "devin-session-001"
PROMPT_ID = "prompt-001"
USER_ONE = "remember USER_ONE_MARKER"
USER_TWO = "then USER_TWO_MARKER TOKEN_VALUE=secret-devin-123 at /Users/example/private/devin-note.txt"
ANSWER_ONE = "ANSWER_ONE_MARKER"
ANSWER_FINAL = "PUBLIC FINAL_ANSWER_MARKER"
THINKING_SECRET = "THINKING_TOKEN=secret-thinking-123"
EXCLUDED_MARKERS = [
    "SYSTEM_EXCLUDED_MARKER",
    "THINKING_EXCLUDED_MARKER",
    "TOOL_EXCLUDED_MARKER",
    "UNMARKED_USER_EXCLUDED_MARKER",
    "TOOLCALL_EXCLUDED_MARKER",
    "COMMENTARY_EXCLUDED_MARKER",
    "BRANCH_EXCLUDED_MARKER",
    "OTHER_SESSION_EXCLUDED_MARKER",
    "UNPHASED_INTERNAL_EXCLUDED_MARKER",
]


def _message(role: str, content: str, *, phase="", marked=False, tool_calls=None, thinking=None) -> str:
    payload = {"role": role, "content": content}
    if role == "user":
        payload["metadata"] = {"is_user_input": marked}
    if phase:
        payload["phase"] = phase
    if tool_calls is not None:
        payload["tool_calls"] = tool_calls
    if thinking is not None:
        payload["thinking"] = thinking
    return json.dumps(payload)


def _default_nodes() -> list[tuple[int, int | None, str]]:
    return [
        (0, None, _message("user", USER_ONE, marked=True)),
        (1, 0, _message("system", "SYSTEM_EXCLUDED_MARKER")),
        (2, 1, _message("assistant", "THINKING_EXCLUDED_MARKER", phase="thinking")),
        (3, 2, _message("assistant", ANSWER_ONE, phase="final_answer")),
        (4, 3, _message("tool", "TOOL_EXCLUDED_MARKER")),
        (5, 4, _message("user", "UNMARKED_USER_EXCLUDED_MARKER", marked=False)),
        (6, 5, _message("user", USER_TWO, marked=True)),
        (7, 6, _message("assistant", "TOOLCALL_EXCLUDED_MARKER", phase="final_answer", tool_calls=[{"name": "exec"}])),
        (8, 7, _message("assistant", "UNPHASED_INTERNAL_EXCLUDED_MARKER")),
        (9, 8, _message("assistant", "COMMENTARY_EXCLUDED_MARKER", phase="commentary")),
        (10, 9, _message("assistant", ANSWER_FINAL, thinking=THINKING_SECRET)),
    ]


def _create_schema(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE sessions(id TEXT PRIMARY KEY,main_chain_id INTEGER,working_directory TEXT,created_at INTEGER)")
    conn.execute(
        "CREATE TABLE message_nodes("
        "session_id TEXT,node_id INTEGER,parent_node_id INTEGER,chat_message TEXT,metadata TEXT,"
        "UNIQUE(session_id,node_id))"
    )


def _insert_default_chain(conn: sqlite3.Connection, *, session_id: str = SESSION_ID) -> None:
    conn.execute("INSERT INTO sessions(id,main_chain_id) VALUES (?,?)", (session_id, 10))
    for node_id, parent_id, message in _default_nodes():
        conn.execute(
            "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
            (session_id, node_id, parent_id, message),
        )
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (session_id, 50, None, _message("user", "BRANCH_EXCLUDED_MARKER", marked=True)),
    )
    other = "other-devin-session"
    conn.execute("INSERT INTO sessions(id,main_chain_id) VALUES (?,?)", (other, 0))
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (other, 0, None, _message("user", "OTHER_SESSION_EXCLUDED_MARKER", marked=True)),
    )


def _write_devin_db(path: Path, *, wal: bool = False, keep_writer_open: bool = False):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    if wal:
        conn.execute("PRAGMA journal_mode=WAL")
    _create_schema(conn)
    _insert_default_chain(conn)
    conn.commit()
    if keep_writer_open:
        return conn
    conn.close()
    return None


def _sessions_dir(tmp_path: Path) -> Path:
    path = (tmp_path / "devin-sessions").resolve()
    path.mkdir(parents=True, exist_ok=True)
    return path


def _trusted_db(tmp_path: Path, monkeypatch, *, wal: bool = False) -> Path:
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _write_devin_db(db, wal=wal)
    return db


def _payload(**updates) -> dict:
    payload = {
        "hook_event_name": "Stop",
        "session_id": SESSION_ID,
        "prompt_id": PROMPT_ID,
        "stop_hook_active": False,
        "cwd": "/Users/example/should-not-be-project",
        "workspacePaths": ["/Users/example/should-not-be-project"],
        "text": "raw stdin text must not persist",
        "last_assistant_message": "raw assistant text must not persist",
        "transcript_path": "/tmp/stdin-is-not-path-authority.db",
    }
    payload.update(updates)
    return payload


def _capture_request(db: Path, **updates) -> dict:
    return normalize_provider_capture_request("devin", _payload(**updates), project=PROJECT)


class _RecordingIngress:
    def __init__(self, *, fail_call=None):
        self.calls = []
        self.accepted = []
        self.fail_call = fail_call

    def enqueue_document(self, **kwargs):
        self.calls.append(kwargs)
        if len(self.calls) == self.fail_call:
            raise RuntimeError("ingress enqueue failed: unreachable")
        self.accepted.append(kwargs)
        return {"status": "queued", "job_id": "job-devin-1"}


# --- registration, contract, and diagnostics -------------------------------


def test_devin_is_registered_with_sqlite_adapter_and_backfill():
    assert "devin" in SUPPORTED_TRANSCRIPT_PROVIDERS
    assert adapter_kind_for("devin") == "devin-sqlite"
    assert isinstance(adapter_for("devin"), DevinSqliteSourceAdapter)
    assert "devin" in MIGRATION_PROVIDERS


def test_devin_contract_doctor_and_noop_are_verified_but_install_deferred():
    contracts = {contract.provider: contract for contract in build_default_provider_source_contracts()}
    devin = contracts["devin"]
    assert devin.hook_event == "Stop"
    assert devin.hook_install_status == "deferred_not_installed"
    assert devin.source_status == "source_locator_verified"
    assert devin.native_parser_status == "native_parser_verified_devin_sqlite"
    assert "migration/backfill stays unsupported" in devin.unsupported_reason
    report = build_provider_doctor_report()
    assert report["summary"]["devin"] == "source_locator_verified_current_smoke"
    assert report["providers"]["devin"]["hook_install_status"] == "deferred_not_installed"
    assert no_op_hook_response("devin") == ""


def test_devin_hook_plan_project_file_only_nonmutating_exact_shape(tmp_path):
    project_dir = tmp_path / "project"
    plan = build_provider_hook_plan(provider="devin", action="install", project=str(project_dir))

    assert plan["planned_status"] == "plan_only"
    assert plan["live_mutation_allowed"] is False
    assert plan["hook_mutation_performed"] is False
    cfg = plan["provider_config"]
    assert cfg["candidate_write_targets"] == ["<project>/.devin/hooks.v1.json"]
    assert cfg["config_scope"] == "devin_project_hooks"
    managed = cfg["managed_entry"]
    assert list(managed) == ["Stop"]
    assert len(managed["Stop"]) == 1
    assert set(managed["Stop"][0]) == {"hooks"}
    hook = managed["Stop"][0]["hooks"][0]
    assert hook["type"] == "command"
    assert hook["timeout"] == 10
    assert hook["command"].endswith(" >/dev/null")
    assert "transcript-capture" in hook["command"]
    assert cfg["install_performed"] is False
    assert cfg["provider_config_mutation_performed"] is False
    assert not (project_dir / ".devin").exists()


def test_devin_event_normalizer_returns_only_safe_keys_and_no_raw_text():
    normalized = normalize_provider_event("devin", _payload(prompt_id="prompt-raw", text="private raw text"))

    assert normalized["provider"] == "devin"
    assert normalized["event_type"] == "session_end"
    assert normalized["session_id"] == SESSION_ID
    assert SESSION_ID not in normalized["dedupe_key"]
    assert "prompt-raw" not in json.dumps(normalized, sort_keys=True)
    assert "prompt_id" not in normalized
    assert "prompt" not in normalized
    assert "text" not in normalized
    assert "cwd" not in normalized
    assert "last_assistant_message" not in normalized
    assert "private raw text" not in json.dumps(normalized, sort_keys=True)


@pytest.mark.parametrize(
    "updates",
    [
        {"hook_event_name": "SessionEnd"},
        {"session_id": "bad token with spaces"},
        {"prompt_id": "bad/token"},
    ],
)
def test_devin_event_normalizer_rejects_wrong_event_or_invalid_ids(updates):
    with pytest.raises(ValueError):
        normalize_provider_event("devin", _payload(**updates))


def test_devin_event_normalizer_uses_distinct_event_ids_for_distinct_prompts():
    first = normalize_provider_event("devin", _payload(prompt_id="prompt-one"))
    second = normalize_provider_event("devin", _payload(prompt_id="prompt-two"))

    assert first["event_id"] != second["event_id"]
    assert first["dedupe_key"] != second["dedupe_key"]


# --- locator-only capture ---------------------------------------------------


def test_devin_capture_uses_trusted_override_ignores_stdin_paths_and_redacts_public(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    request = _capture_request(db)

    assert request["provider"] == "devin"
    assert request["event_type"] == "session_end"
    assert request["project"] == PROJECT
    assert request["session_id"] == SESSION_ID
    assert request["source_locator"]["runtime_handle"] == str(db)
    assert request["source_locator"]["raw_path_present"] is True
    blob = json.dumps(request, sort_keys=True)
    assert PROMPT_ID not in blob
    assert "raw stdin text must not persist" not in blob
    assert "raw assistant text must not persist" not in blob
    assert "/tmp/stdin-is-not-path-authority.db" not in blob
    assert str(db) not in json.dumps(request["public_summary"], sort_keys=True)


def test_devin_turn_identity_is_prompt_scoped_not_file_stat_scoped(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    first = _capture_request(db)
    before = (db.stat().st_mtime_ns, db.stat().st_size)
    second = _capture_request(db)
    assert first["request_id"] == second["request_id"]
    expected = "sha256:" + hashlib.sha256(f"devin-stop:{PROMPT_ID}".encode("utf-8")).hexdigest()
    assert first["source_locator"]["locator_version_hash"] == expected
    assert (db.stat().st_mtime_ns, db.stat().st_size) == before

    other = _capture_request(db, prompt_id="prompt-002")
    assert other["request_id"] != first["request_id"]
    assert other["source_locator"]["locator_version_hash"] != first["source_locator"]["locator_version_hash"]


@pytest.mark.parametrize(
    "updates",
    [
        {"hook_event_name": "SessionEnd"},
        {"session_id": ""},
        {"session_id": "bad token with spaces"},
        {"session_id": "x" * 161},
        {"prompt_id": None},
        {"prompt_id": "bad/token"},
        {"prompt_id": "x" * 161},
    ],
)
def test_devin_capture_rejects_non_stop_or_invalid_opaque_tokens(tmp_path, monkeypatch, updates):
    _trusted_db(tmp_path, monkeypatch)
    with pytest.raises(ValueError):
        normalize_provider_capture_request("devin", _payload(**updates), project=PROJECT)


def test_devin_capture_rejects_missing_trusted_source_locator(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    with pytest.raises(ValueError, match="source locator"):
        normalize_provider_capture_request("devin", _payload(), project=PROJECT)


def test_devin_sessions_dir_override_must_be_absolute(tmp_path, monkeypatch):
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", "relative-sessions")
    with pytest.raises(ValueError, match="absolute"):
        resolve_devin_session_locator()


def test_devin_stdin_db_path_has_no_authority(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    attacker = tmp_path / "attacker-controlled.db"
    _write_devin_db(attacker)
    request = _capture_request(db, transcript_path=str(attacker), transcriptPath=str(attacker), source_locator=str(attacker))
    assert request["source_locator"]["runtime_handle"] == str(db)


# --- CLI capture and foreign Claude hook separation -------------------------


def test_cli_transcript_capture_devin_spools_without_spool_file_or_raw_identifiers(tmp_path, monkeypatch, capsys):
    db = _trusted_db(tmp_path, monkeypatch)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(_payload())))

    rc = main([
        "transcript-capture", "--provider", "devin", "--project", PROJECT,
        "--spool", str(tmp_path / "capture-spool"), "--stdin-json",
    ])

    assert rc == 0
    output_text = capsys.readouterr().out
    output = json.loads(output_text)
    assert output["status"] == "spooled"
    assert output["provider"] == "devin"
    assert "spool_file" not in output
    assert str(db) not in output_text
    assert SESSION_ID not in output_text
    assert PROMPT_ID not in output_text
    pending = next((tmp_path / "capture-spool" / "pending").glob("*.json"))
    assert stat.S_IMODE(pending.stat().st_mode) == 0o600
    stored = json.loads(pending.read_text(encoding="utf-8"))
    assert PROMPT_ID not in json.dumps(stored, sort_keys=True)


def test_claude_capture_skips_imported_devin_stop_without_spool_or_kick(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DEVIN_PROJECT_DIR", str(tmp_path / "project"))
    triggered = []
    monkeypatch.setattr("dendrite.cli_handlers.spawn_detached_drain", lambda **kwargs: triggered.append(kwargs) or True)
    payload = _payload()
    payload.pop("transcript_path", None)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))

    rc = main([
        "transcript-capture", "--provider", "claude", "--project", PROJECT,
        "--spool", str(tmp_path / "capture-spool"), "--stdin-json",
        "--ingress-url", "http://127.0.0.1:18080", "--kickstart-label", "test-label",
    ])

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "skipped_foreign_hook"
    assert output["provider"] == "claude"
    assert triggered == []
    spool = tmp_path / "capture-spool"
    assert not spool.exists() or not list((spool / "pending").glob("*.json"))


def test_claude_capture_with_transcript_path_remains_legitimate_when_devin_env_present(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DEVIN_PROJECT_DIR", str(tmp_path / "project"))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    transcript = tmp_path / "claude-transcript.jsonl"
    transcript.write_text('{"role":"user","content":"legitimate claude"}\n', encoding="utf-8")
    payload = _payload(transcript_path=str(transcript))
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))

    rc = main([
        "transcript-capture", "--provider", "claude", "--project", PROJECT,
        "--spool", str(tmp_path / "capture-spool"), "--stdin-json",
    ])

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "spooled"
    assert output["provider"] == "claude"
    assert len(list((tmp_path / "capture-spool" / "pending").glob("*.json"))) == 1


# --- adapter extraction and WAL behavior ------------------------------------


def test_devin_adapter_reads_only_marked_user_and_final_assistant_in_chain_order(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    text = DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))

    lines = text.splitlines()
    assert lines[0] == f"user: {USER_ONE}"
    assert lines[1] == f"assistant: {ANSWER_ONE}"
    assert lines[2].startswith("user: then USER_TWO_MARKER")
    assert lines[3] == f"assistant: {ANSWER_FINAL}"
    for marker in EXCLUDED_MARKERS:
        assert marker not in text
    assert "secret-devin-123" not in text
    assert THINKING_SECRET not in text
    assert "secret-thinking-123" not in text
    assert "/Users/example/private/devin-note.txt" not in text


def test_devin_adapter_does_not_admit_type_only_user_message(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db))
    _create_schema(conn)
    conn.execute("INSERT INTO sessions(id,main_chain_id) VALUES (?,?)", (SESSION_ID, 2))
    rows = [
        (0, None, _message("user", "VALID_USER_MARKER", marked=True)),
        (1, 0, json.dumps({"type": "user", "content": "TYPE_ONLY_USER_EXCLUDED_MARKER", "metadata": {"is_user_input": True}})),
        (2, 1, _message("assistant", "TYPE_TEST_FINAL_MARKER", phase="final_answer")),
    ]
    for node_id, parent_id, message in rows:
        conn.execute(
            "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
            (SESSION_ID, node_id, parent_id, message),
        )
    conn.commit()
    conn.close()

    text = DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))

    assert "VALID_USER_MARKER" in text
    assert "TYPE_TEST_FINAL_MARKER" in text
    assert "TYPE_ONLY_USER_EXCLUDED_MARKER" not in text


def test_devin_adapter_sees_committed_wal_rows_while_writer_is_open(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    writer = _write_devin_db(db, wal=True, keep_writer_open=True)
    try:
        text = DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))
        assert ANSWER_FINAL in text
    finally:
        writer.close()


def test_devin_adapter_requires_user_and_final_assistant(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db))
    _create_schema(conn)
    conn.execute("INSERT INTO sessions(id,main_chain_id) VALUES (?,?)", (SESSION_ID, 0))
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (SESSION_ID, 0, None, _message("user", "only user", marked=True)),
    )
    conn.commit()
    conn.close()

    with pytest.raises(ValueError, match="source_parse_failed"):
        DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))


@pytest.mark.parametrize("mode", ["cyclic", "dangling", "corrupt-json"])
def test_devin_adapter_fail_closed_for_bad_chains(tmp_path, monkeypatch, mode):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db))
    _create_schema(conn)
    head = {"cyclic": 0, "dangling": 1, "corrupt-json": 0}[mode]
    conn.execute("INSERT INTO sessions(id,main_chain_id) VALUES (?,?)", (SESSION_ID, head))
    if mode == "cyclic":
        rows = [
            (0, 1, _message("user", "cycle user", marked=True)),
            (1, 0, _message("assistant", "cycle answer", phase="final_answer")),
        ]
    elif mode == "dangling":
        rows = [(1, 99, _message("assistant", "dangling", phase="final_answer"))]
    else:
        rows = [(0, None, "{not-json")]
    for node_id, parent_id, message in rows:
        conn.execute(
            "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
            (SESSION_ID, node_id, parent_id, message),
        )
    conn.commit()
    conn.close()

    with pytest.raises(ValueError, match="source_parse_failed"):
        DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))


def test_devin_adapter_fail_closed_for_broken_db(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    db.write_text("not sqlite\n", encoding="utf-8")
    with pytest.raises(ValueError, match="source_unreadable"):
        DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))


def test_devin_adapter_rejects_untrusted_locator_even_if_request_was_tampered(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    other = tmp_path / "other.db"
    _write_devin_db(other)
    request = _capture_request(db)
    request["source_locator"]["runtime_handle"] = str(other)
    with pytest.raises(ValueError, match="source_policy_blocked"):
        DevinSqliteSourceAdapter().read_redacted_transcript(request)


def test_devin_locator_refuses_symlink_db_and_sidecars(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    real = tmp_path / "real.db"
    _write_devin_db(real)
    os_link = sessions_dir / "cli" / "sessions.db"
    os_link.parent.mkdir(parents=True, exist_ok=True)
    os_link.symlink_to(real)
    with pytest.raises(ValueError, match="source_policy_blocked"):
        resolve_devin_session_locator()
    os_link.unlink()

    db = sessions_dir / "cli" / "sessions.db"
    _write_devin_db(db)
    for suffix in ("-wal", "-shm"):
        sidecar = Path(str(db) + suffix)
        sidecar.symlink_to(tmp_path / f"sidecar-target{suffix}")
        with pytest.raises(ValueError, match="source_policy_blocked"):
            resolve_devin_session_locator()
        sidecar.unlink()


def test_devin_override_locator_refuses_symlinked_cli_parent(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    real_cli = tmp_path / "real-cli"
    real_cli.mkdir()
    _write_devin_db(real_cli / "sessions.db")
    (sessions_dir / "cli").symlink_to(real_cli, target_is_directory=True)

    with pytest.raises(ValueError, match="source_policy_blocked"):
        resolve_devin_session_locator()


def test_devin_default_xdg_locator_refuses_symlinked_store_parent(tmp_path, monkeypatch):
    monkeypatch.delenv("DEVIN_SESSIONS_DIR", raising=False)
    xdg = (tmp_path / "xdg").resolve()
    xdg.mkdir()
    real = tmp_path / "real-devin"
    (real / "cli").mkdir(parents=True)
    _write_devin_db(real / "cli" / "sessions.db")
    (xdg / "devin").symlink_to(real, target_is_directory=True)
    monkeypatch.setenv("XDG_DATA_HOME", str(xdg))

    with pytest.raises(ValueError, match="source_policy_blocked"):
        resolve_devin_session_locator()


# --- spool -> drain integration ---------------------------------------------


def test_devin_spool_to_drain_records_conversation_chunk_with_provider_and_markers(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    before = (db.stat().st_mtime_ns, db.stat().st_size)
    request = _capture_request(db)
    spool = TranscriptCaptureSpool(tmp_path / "capture-spool")
    spool.enqueue(request)
    ingress = _RecordingIngress()

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=5,
    )

    assert report["status"] == "queued"
    assert len(ingress.calls) == 1
    call = ingress.calls[0]
    assert call["source"]["provider"] == "devin"
    assert call["kind"] == "conversation_chunk"
    body = call["packed"].body
    assert USER_ONE in body
    assert ANSWER_FINAL in body
    for marker in EXCLUDED_MARKERS:
        assert marker not in body
    assert "secret-devin-123" not in body
    assert THINKING_SECRET not in body
    assert "secret-thinking-123" not in body
    assert str(db) not in body
    assert PROMPT_ID not in body
    assert spool.depth_counts()["acked"] == 1
    assert (db.stat().st_mtime_ns, db.stat().st_size) == before
    assert not Path(str(db) + "-journal").exists()


# --- phase 2: compaction summaries, project derivation, migration ----------


@pytest.mark.parametrize("metadata", ['{"summarized_from": 7}', b'{"summarized_from": 7}'])
def test_devin_summary_nodes_admitted_only_with_summarized_from(tmp_path, monkeypatch, metadata):
    db = _trusted_db(tmp_path, monkeypatch)
    conn = sqlite3.connect(db)
    conn.execute("UPDATE message_nodes SET metadata = ? WHERE session_id = ? AND node_id = 1",
                 (metadata, SESSION_ID))
    conn.commit()
    conn.close()
    text = read_devin_session_text(db, SESSION_ID)
    assert "summary: SYSTEM_EXCLUDED_MARKER" in text


@pytest.mark.parametrize("metadata", [None, '{"unrelated": 7}', "{", b"\xff"])
def test_devin_system_node_without_summarized_from_stays_excluded(tmp_path, monkeypatch, metadata):
    db = _trusted_db(tmp_path, monkeypatch)
    conn = sqlite3.connect(db)
    conn.execute("UPDATE message_nodes SET metadata = ? WHERE session_id = ? AND node_id = 1",
                 (metadata, SESSION_ID))
    conn.commit()
    conn.close()
    text = read_devin_session_text(db, SESSION_ID)
    assert "SYSTEM_EXCLUDED_MARKER" not in text
    assert "summary:" not in text


def test_derive_project_label_git_repo_worktree_nongit_and_fallback(tmp_path):
    repo = tmp_path / "projects-full" / "dendrite"
    (repo / ".git").mkdir(parents=True)
    nested = repo / "src" / "pkg"
    nested.mkdir(parents=True)
    assert derive_devin_project_label(str(nested), "devin-cli") == "dendrite"

    worktree = tmp_path / "workspace" / "dendrite-devin-backfill"
    worktree.mkdir(parents=True)
    (worktree / ".git").write_text("gitdir: /x/repos/dendrite/.git/worktrees/dendrite-devin-backfill\n")
    assert derive_devin_project_label(str(worktree), "devin-cli") == "dendrite"

    plain = tmp_path / "Downloads" / "scratch"
    plain.mkdir(parents=True)
    assert derive_devin_project_label(str(plain), "devin-cli") == "scratch"
    assert derive_devin_project_label("", "devin-cli") == "devin-cli"
    assert derive_devin_project_label("relative/path", "devin-cli") == "devin-cli"


def test_devin_migrate_enumerates_and_builds_idempotent_requests(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    sessions = enumerate_devin_sessions(db)
    ids = [sid for sid, _ in sessions]
    assert SESSION_ID in ids
    req1 = build_devin_migration_request(SESSION_ID, 10, project="devin-cli")
    req2 = build_devin_migration_request(SESSION_ID, 10, project="devin-cli")
    assert req1["request_id"] == req2["request_id"]
    req3 = build_devin_migration_request(SESSION_ID, 11, project="devin-cli")
    assert req3["request_id"] != req1["request_id"]
    assert req1["provider"] == "devin"


def test_devin_drain_derives_project_from_working_directory(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    repo = tmp_path / "repos" / "brainrepo"
    (repo / ".git").mkdir(parents=True)
    conn = sqlite3.connect(db)
    conn.execute("UPDATE sessions SET working_directory = ? WHERE id = ?", (str(repo), SESSION_ID))
    conn.commit()
    conn.close()
    request = _capture_request(db)
    doc = build_drain_document(request)
    assert doc.metadata.get("project") == "brainrepo"
    assert doc.metadata.get("project_provenance") == "provider_metadata"


def test_devin_drain_keeps_fallback_label_when_directory_missing(tmp_path, monkeypatch):
    db = _trusted_db(tmp_path, monkeypatch)
    request = _capture_request(db)
    doc = build_drain_document(request)
    assert doc.metadata.get("project") == PROJECT


def _prepare_derived_devin_spool(tmp_path, monkeypatch, *, long_answer: str, repo_name: str = "brainrepo"):
    db = _trusted_db(tmp_path, monkeypatch)
    repo = tmp_path / "repos" / repo_name
    (repo / ".git").mkdir(parents=True)
    conn = sqlite3.connect(db)
    conn.execute("UPDATE sessions SET working_directory = ? WHERE id = ?", (str(repo), SESSION_ID))
    conn.execute(
        "UPDATE message_nodes SET chat_message = ? WHERE session_id = ? AND node_id = 10",
        (_message("assistant", long_answer), SESSION_ID),
    )
    conn.commit()
    conn.close()
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(db))
    return db, repo, spool


def _write_signed_snapshot(snapshot_path: Path, snapshot: dict) -> None:
    snapshot = dict(snapshot)
    snapshot.pop("snapshot_hash", None)
    snapshot["snapshot_hash"] = "sha256:" + hashlib.sha256(
        json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    snapshot_path.write_text(json.dumps(snapshot, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")


def _sync_pending_snapshot_hash(spool: TranscriptCaptureSpool) -> None:
    snapshot_path = next((spool.root / "outbox/snapshots").glob("*.json"))
    snapshot_hash = json.loads(snapshot_path.read_text(encoding="utf-8"))["snapshot_hash"]
    pending_path = next((spool.root / "pending").glob("*.json"))
    pending = json.loads(pending_path.read_text(encoding="utf-8"))
    pending["delivery"]["snapshot_hash"] = snapshot_hash
    pending_path.write_text(json.dumps(pending), encoding="utf-8")


def _wire_fingerprint(call: dict) -> str:
    wire = build_ingress_enqueue_request_body(**call)
    serialized = json.dumps(wire, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(serialized).hexdigest()


def _rewrite_snapshot_as_legacy_v1(snapshot_path: Path, spool: TranscriptCaptureSpool) -> None:
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    snapshot.pop("source", None)
    snapshot["schema_version"] = LEGACY_SNAPSHOT_SCHEMA_VERSION
    _write_signed_snapshot(snapshot_path, snapshot)
    _sync_pending_snapshot_hash(spool)


def test_devin_transport_source_matches_derived_project_and_is_not_rederived_on_retry(tmp_path, monkeypatch):
    _db, repo, spool = _prepare_derived_devin_spool(
        tmp_path,
        monkeypatch,
        long_answer="multipart synthetic answer " * 12_000,
    )
    ingress = _RecordingIngress(fail_call=2)

    first = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert first["status"] == "retry_pending"
    assert len(ingress.calls) == 2
    assert len(ingress.accepted) == 1
    assert ingress.calls[0]["source"]["project"] == "brainrepo"
    assert ingress.calls[0]["source"]["project"] != PROJECT
    for call in ingress.calls:
        assert call["source"]["project"] == call["packed"].metadata["project"]

    snapshot_path = next((spool.root / "outbox/snapshots").glob("*.json"))
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert snapshot["schema_version"] == SNAPSHOT_SCHEMA_VERSION
    assert snapshot["source"]["project"] == "brainrepo"
    assert snapshot["source"] == ingress.calls[0]["source"]

    moved_repo = tmp_path / "repos" / "movedrepo"
    (moved_repo / ".git").mkdir(parents=True)
    conn = sqlite3.connect(_db)
    conn.execute("UPDATE sessions SET working_directory = ? WHERE id = ?", (str(moved_repo), SESSION_ID))
    conn.commit()
    conn.close()
    repo.rename(tmp_path / "repos" / "renamed-away")

    ingress.fail_call = None
    from dendrite import transcript_drain as td

    def fail_rebuild(_request):
        raise AssertionError("snapshot rebuild attempted")

    monkeypatch.setattr(td, "build_drain_documents", fail_rebuild)
    completed = False
    for _ in range(8):
        report = drain_transcript_spool_once(
            capture_spool=spool,
            ingress=ingress,
            target_profile="index-transcript-memory",
            max_items=1,
            max_parts_per_tick=2,
        )
        if report["queued_count"]:
            completed = True
            break
    assert completed
    assert spool.depth_counts()["acked"] == 1

    failed_part = ingress.calls[1]
    retried_part = ingress.calls[2]
    assert retried_part["source"] == failed_part["source"]
    assert retried_part["content_hash"] == failed_part["content_hash"]
    assert retried_part["idempotency_key"] == failed_part["idempotency_key"]
    assert retried_part["packed"].metadata == failed_part["packed"].metadata
    assert retried_part["packed"].filename == failed_part["packed"].filename
    assert retried_part["packed"].kind == failed_part["packed"].kind
    assert _wire_fingerprint(retried_part) == _wire_fingerprint(failed_part)
    for call in ingress.calls:
        wire = build_ingress_enqueue_request_body(**call)
        assert wire["source"]["project"] == "brainrepo"
        assert wire["source"]["project"] == wire["payload"]["document"]["metadata"]["project"]
    assert len({call["idempotency_key"] for call in ingress.accepted}) == len(ingress.accepted)


def test_legacy_v1_snapshot_resume_keeps_legacy_transport_source_unchanged(tmp_path, monkeypatch):
    _db, _repo, spool = _prepare_derived_devin_spool(
        tmp_path,
        monkeypatch,
        long_answer="legacy multipart synthetic answer " * 12_000,
    )
    ingress = _RecordingIngress(fail_call=1)
    first = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )
    assert first["status"] == "retry_pending"
    assert not ingress.accepted
    snapshot_path = next((spool.root / "outbox/snapshots").glob("*.json"))
    _rewrite_snapshot_as_legacy_v1(snapshot_path, spool)
    ingress.fail_call = None

    completed = False
    for _ in range(8):
        report = drain_transcript_spool_once(
            capture_spool=spool,
            ingress=ingress,
            target_profile="index-transcript-memory",
            max_items=1,
            max_parts_per_tick=2,
        )
        if report["queued_count"]:
            completed = True
            break
    assert completed

    for call in ingress.calls[1:]:
        assert call["source"]["project"] == PROJECT
        assert call["packed"].metadata["project"] == "brainrepo"
    assert ingress.accepted == ingress.calls[1:]
    assert len({call["idempotency_key"] for call in ingress.accepted}) == len(ingress.accepted)


def test_devin_project_matching_fallback_stays_v1_and_resumes(tmp_path, monkeypatch):
    _db, _repo, spool = _prepare_derived_devin_spool(
        tmp_path,
        monkeypatch,
        long_answer="matching multipart synthetic answer " * 12_000,
        repo_name=PROJECT,
    )
    ingress = _RecordingIngress()
    first = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
        max_parts_per_tick=1,
    )
    assert first["delivery_pending_count"] == 1

    snapshot_path = next((spool.root / "outbox/snapshots").glob("*.json"))
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert snapshot["schema_version"] == LEGACY_SNAPSHOT_SCHEMA_VERSION
    assert set(snapshot) == {"schema_version", "request_id", "target_profile", "documents", "snapshot_hash"}

    completed = False
    for _ in range(8):
        report = drain_transcript_spool_once(
            capture_spool=spool,
            ingress=ingress,
            target_profile="index-transcript-memory",
            max_items=1,
            max_parts_per_tick=2,
        )
        if report["queued_count"]:
            completed = True
            break
    assert completed
    for call in ingress.calls:
        assert call["source"]["project"] == PROJECT
        assert call["packed"].metadata["project"] == PROJECT


def test_v2_snapshot_transport_source_mismatch_fails_closed_before_enqueue(tmp_path, monkeypatch):
    _db, _repo, spool = _prepare_derived_devin_spool(
        tmp_path,
        monkeypatch,
        long_answer="short synthetic answer",
    )
    ingress = _RecordingIngress(fail_call=1)
    first = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )
    assert first["status"] == "retry_pending"
    assert len(ingress.calls) == 1

    snapshot_path = next((spool.root / "outbox/snapshots").glob("*.json"))
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    snapshot["source"]["project"] = PROJECT
    _write_signed_snapshot(snapshot_path, snapshot)
    _sync_pending_snapshot_hash(spool)

    ingress.fail_call = None
    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert report["quarantined_count"] == 1
    assert report["queued_part_count"] == 0
    assert len(ingress.calls) == 1
    assert spool.depth_counts()["acked"] == 0


def _write_custom_chain(db: Path, rows: list[tuple[int, int | None, str, int | None]], head: int) -> None:
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db))
    _create_schema(conn)
    conn.execute("INSERT INTO sessions(id,main_chain_id) VALUES (?,?)", (SESSION_ID, head))
    for node_id, parent_id, message, summarized_from in rows:
        metadata = json.dumps({"summarized_from": summarized_from}) if summarized_from is not None else ""
        conn.execute(
            "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message,metadata) VALUES (?,?,?,?,?)",
            (SESSION_ID, node_id, parent_id, message, metadata),
        )
    conn.commit()
    conn.close()


def test_devin_adapter_reads_compacted_chain_without_user_row(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _write_custom_chain(db, [
        (0, None, _message("assistant", "COMPACTED_CONTINUATION_ANSWER"), None),
        (1, 0, _message("system", "COMPACTION_SUMMARY_CONTEXT"), 42),
    ], 1)

    text = DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))

    assert "COMPACTED_CONTINUATION_ANSWER" in text
    assert "COMPACTION_SUMMARY_CONTEXT" in text


def test_devin_adapter_reads_terminal_phaseless_assistant_before_system_head(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _write_custom_chain(db, [
        (0, None, _message("user", "USER_CONTEXT", marked=True), None),
        (1, 0, _message("assistant", "TERMINAL_PHASELESS_ANSWER"), None),
        (2, 1, _message("system", "COMPACTION_SUMMARY_CONTEXT"), 42),
    ], 2)

    text = DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))

    assert "TERMINAL_PHASELESS_ANSWER" in text
    assert "USER_CONTEXT" in text


def test_devin_adapter_marks_missing_terminal_assistant_reason(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _write_custom_chain(db, [
        (0, None, _message("user", "USER_CONTEXT", marked=True), None),
        (1, 0, _message("system", "COMPACTION_SUMMARY_CONTEXT"), 42),
    ], 1)

    with pytest.raises(ValueError, match="source_parse_failed:missing_terminal_assistant"):
        DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))


@pytest.mark.parametrize("rows", [
    [],
    [(0, None, _message("assistant", "TOOL_ONLY", tool_calls=[{"name": "exec"}]), None)],
    [(0, None, _message("system", "SUMMARY_ONLY", ), 42)],
])
def test_devin_adapter_empty_summary_or_tool_only_chain_fails_closed(tmp_path, monkeypatch, rows):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    head = rows[-1][0] if rows else 0
    _write_custom_chain(db, rows, head)

    with pytest.raises(ValueError, match="source_parse_failed"):
        DevinSqliteSourceAdapter().read_redacted_transcript(_capture_request(db))


def test_devin_missing_terminal_assistant_retries_then_succeeds_after_flush(tmp_path, monkeypatch):
    from dendrite.capture_spool import TranscriptCaptureSpool
    from dendrite.transcript_drain import drain_transcript_spool_once

    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _write_custom_chain(db, [(0, None, _message("user", "USER_CONTEXT", marked=True), None)], 0)
    request = _capture_request(db)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(request)
    ingress = _RecordingIngress()

    first = drain_transcript_spool_once(
        capture_spool=spool, ingress=ingress, target_profile="index-transcript-memory", max_items=1,
    )

    assert first["status"] == "retry_pending"
    assert first["quarantined_count"] == 0
    pending = next((spool.root / "pending").glob("*.json"))
    failure = json.loads(pending.read_text(encoding="utf-8"))["last_failure"]
    assert failure["error_class"] == "source_parse_failed"
    assert failure["parse_failure_reason"] == "missing_terminal_assistant"
    assert failure["recoverable"] is True
    assert ingress.calls == []

    conn = sqlite3.connect(str(db))
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (SESSION_ID, 1, 0, _message("assistant", "FLUSHED_FINAL_ANSWER")),
    )
    conn.execute("UPDATE sessions SET main_chain_id = 1 WHERE id = ?", (SESSION_ID,))
    conn.commit()
    conn.close()

    second = drain_transcript_spool_once(
        capture_spool=spool, ingress=ingress, target_profile="index-transcript-memory", max_items=1,
    )

    assert second["status"] == "queued"
    assert second["queued_count"] == 1
    assert len(ingress.calls) == 1
    assert "FLUSHED_FINAL_ANSWER" in ingress.calls[0]["packed"].body
# --- incomplete-chain recovery horizon -------------------------------------


def _pending_failure(spool) -> dict:
    pending = list((spool.root / "pending").glob("*.json"))
    assert len(pending) == 1
    return json.loads(pending[0].read_text(encoding="utf-8"))


def _rewrite_pending_not_before(spool, not_before: float) -> None:
    pending = next((spool.root / "pending").glob("*.json"))
    request = json.loads(pending.read_text(encoding="utf-8"))
    request.setdefault("last_failure", {})["retry_not_before"] = not_before
    pending.write_text(json.dumps(request), encoding="utf-8")


def _mid_turn_chain(db: Path) -> None:
    # Stop hook fired while the post-compaction turn is still in flight:
    # summary + user input exist, but no terminal assistant yet.
    _write_custom_chain(db, [
        (0, None, _message("user", "IN_FLIGHT_USER_CONTEXT", marked=True), None),
        (1, 0, _message("system", "COMPACTION_SUMMARY_CONTEXT"), None),
        (2, 1, _message("assistant", "IN_FLIGHT_TOOL_WORK", tool_calls=[{"name": "exec"}]), None),
    ], 2)
    conn = sqlite3.connect(str(db))
    conn.execute("UPDATE message_nodes SET metadata = ? WHERE session_id = ? AND node_id = 1",
                 (json.dumps({"summarized_from": 42}), SESSION_ID))
    conn.commit()
    conn.close()


def _drain_once(spool, ingress):
    return drain_transcript_spool_once(
        capture_spool=spool, ingress=ingress, target_profile="index-transcript-memory", max_items=1,
    )


_RESTART_PROBE_SCRIPT = textwrap.dedent(
    """
    import json
    import sys
    from pathlib import Path

    import dendrite.transcript_drain as td
    from dendrite.capture_spool import TranscriptCaptureSpool

    class Ingress:
        def enqueue_document(self, **kwargs):
            return {"status": "queued"}

    root = Path(sys.argv[1])
    now = float(sys.argv[2])
    td.time = lambda: now
    report = td.drain_transcript_spool_once(
        capture_spool=TranscriptCaptureSpool(root),
        ingress=Ingress(),
        target_profile="index-transcript-memory",
        max_items=1,
    )
    pending = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (root / "pending").glob("*.json")
    ]
    failure = pending[0].get("last_failure") if pending else {}
    print(json.dumps({
        "status": report["status"],
        "attempted_count": report["attempted_count"],
        "retry_attempts": failure.get("retry_attempts"),
        "retry_not_before": failure.get("retry_not_before"),
    }))
    """
)


def _drain_in_fresh_process(spool_root: Path, now: float) -> dict:
    env = dict(os.environ)
    src_root = str(Path(__file__).resolve().parents[1] / "src")
    existing_pythonpath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = (
        src_root if not existing_pythonpath else src_root + os.pathsep + existing_pythonpath
    )
    completed = subprocess.run(
        [sys.executable, "-c", _RESTART_PROBE_SCRIPT, str(spool_root), str(now)],
        check=True,
        capture_output=True,
        env=env,
        text=True,
    )
    return json.loads(completed.stdout.strip().splitlines()[-1])


def test_devin_incomplete_chain_retry_is_time_deferred_after_first_immediate_retry(tmp_path, monkeypatch):
    import time as time_mod

    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _mid_turn_chain(db)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(db))
    ingress = _RecordingIngress()

    first = _drain_once(spool, ingress)
    assert first["status"] == "retry_pending"
    failure = _pending_failure(spool)["last_failure"]
    assert failure["retry_attempts"] == 1
    assert failure["parse_failure_reason"] == "missing_terminal_assistant"
    # The first retry stays immediate: the flush-race recovery contract is unchanged.
    assert failure.get("retry_not_before") is not None
    assert failure["retry_not_before"] <= time_mod.time() + 1

    second = _drain_once(spool, ingress)
    assert second["status"] == "retry_pending"
    failure = _pending_failure(spool)["last_failure"]
    assert failure["retry_attempts"] == 2
    # Later retries are time-spaced: the chain-completion timescale is minutes
    # to hours, so the horizon must not burn the budget at the drain cadence.
    assert failure["retry_not_before"] > time_mod.time() + 5

    third = _drain_once(spool, ingress)
    assert third["status"] == "idle"
    assert third["attempted_count"] == 0
    assert _pending_failure(spool)["last_failure"]["retry_attempts"] == 2


def test_devin_deferred_retry_resumes_after_due_and_recovers_on_completion(tmp_path, monkeypatch):
    import time as time_mod

    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _mid_turn_chain(db)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(db))
    ingress = _RecordingIngress()

    _drain_once(spool, ingress)
    _drain_once(spool, ingress)
    assert _pending_failure(spool)["last_failure"]["retry_attempts"] == 2

    # Wall-clock passage: the entry stays deferred until due even across many ticks.
    for _ in range(3):
        tick = _drain_once(spool, ingress)
        assert tick["status"] == "idle"
    assert _pending_failure(spool)["last_failure"]["retry_attempts"] == 2

    # The session flushes its terminal answer hours later; the entry is now due.
    conn = sqlite3.connect(str(db))
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (SESSION_ID, 3, 2, _message("assistant", "LATE_FINAL_ANSWER", phase="final_answer")),
    )
    conn.execute("UPDATE sessions SET main_chain_id = 3 WHERE id = ?", (SESSION_ID,))
    conn.commit()
    conn.close()
    _rewrite_pending_not_before(spool, time_mod.time() - 1)

    recovered = _drain_once(spool, ingress)
    assert recovered["status"] == "queued"
    assert len(ingress.calls) == 1
    assert "LATE_FINAL_ANSWER" in ingress.calls[0]["packed"].body
    assert "IN_FLIGHT_USER_CONTEXT" in ingress.calls[0]["packed"].body
    assert "IN_FLIGHT_TOOL_WORK" not in ingress.calls[0]["packed"].body


def test_devin_incomplete_chain_backoff_grows_monotonically(tmp_path, monkeypatch):
    import time as time_mod

    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _mid_turn_chain(db)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(db))
    ingress = _RecordingIngress()

    delays = []
    previous_due = 0.0
    for attempt in range(1, 5):
        _rewrite_pending_not_before(spool, 0.0) if attempt > 1 else None
        tick = _drain_once(spool, ingress)
        assert tick["status"] == "retry_pending"
        failure = _pending_failure(spool)["last_failure"]
        assert failure["retry_attempts"] == attempt
        due = float(failure["retry_not_before"])
        delays.append(due - time_mod.time())
        assert due >= previous_due
        previous_due = due
    # spacing after the immediate first retry must widen the horizon:
    # later gaps strictly larger than earlier gaps.
    assert delays[1] < delays[2] < delays[3]


def test_devin_incomplete_chain_retry_state_survives_process_restart(tmp_path, monkeypatch):
    from dendrite import transcript_drain as td

    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _mid_turn_chain(db)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(db))
    ingress = _RecordingIngress()

    start = 1_700_000_000.0
    now = [start]
    monkeypatch.setattr(td, "time", lambda: now[0])
    assert _drain_once(spool, ingress)["status"] == "retry_pending"
    assert _drain_once(spool, ingress)["status"] == "retry_pending"
    failure = _pending_failure(spool)["last_failure"]
    due = float(failure["retry_not_before"])
    assert failure["retry_attempts"] == 2

    before_due = _drain_in_fresh_process(spool.root, due - 1)
    assert before_due["status"] == "idle"
    assert before_due["attempted_count"] == 0
    assert before_due["retry_attempts"] == 2
    assert before_due["retry_not_before"] == pytest.approx(due)

    after_due = _drain_in_fresh_process(spool.root, due + 1)
    assert after_due["status"] == "retry_pending"
    assert after_due["attempted_count"] == 1
    assert after_due["retry_attempts"] == 3
    assert after_due["retry_not_before"] == pytest.approx(due + 1 + 120)


def test_devin_deferred_entry_does_not_starve_independent_pending(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _mid_turn_chain(db)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(db))
    ingress = _RecordingIngress()

    _drain_once(spool, ingress)
    _drain_once(spool, ingress)
    assert _pending_failure(spool)["last_failure"]["retry_attempts"] == 2

    # A fresh independent capture for a healthy session must flow while the
    # incomplete-chain entry sits deferred.
    other_db = sessions_dir / "cli" / "sessions.db"
    conn = sqlite3.connect(str(other_db))
    conn.execute(
        "INSERT INTO sessions(id,main_chain_id) VALUES (?,?)", ("healthy-session", 0)
    )
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        ("healthy-session", 0, None, _message("user", "HEALTHY_USER_CONTEXT", marked=True)),
    )
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        ("healthy-session", 1, 0, _message("assistant", "HEALTHY_ANSWER", phase="final_answer")),
    )
    conn.execute("UPDATE sessions SET main_chain_id = 1 WHERE id = ?", ("healthy-session",))
    conn.commit()
    conn.close()
    spool.enqueue(_capture_request(db, session_id="healthy-session"))

    tick = _drain_once(spool, ingress)
    assert tick["status"] == "queued"
    assert len(ingress.calls) == 1
    assert "HEALTHY_ANSWER" in ingress.calls[0]["packed"].body
    # The deferred entry is untouched and still pending.
    deferred = [p for p in (spool.root / "pending").glob("*.json")]
    assert len(deferred) == 1
    assert json.loads(deferred[0].read_text(encoding="utf-8"))["last_failure"]["retry_attempts"] == 2


def test_devin_older_due_capture_never_ships_before_newer_deferred_duplicate(tmp_path, monkeypatch):
    from dendrite import transcript_drain as td

    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _mid_turn_chain(db)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    ingress = _RecordingIngress()

    start = 1_700_000_000.0
    now = [start]
    monkeypatch.setattr(td, "time", lambda: now[0])

    old_request = _capture_request(db, prompt_id="prompt-old")
    old_request["observed_at"] = "2026-01-01T00:00:00+00:00"
    old_request["public_summary"]["observed_at"] = old_request["observed_at"]
    old_request_id = old_request["request_id"]
    spool.enqueue(old_request)

    assert _drain_once(spool, ingress)["status"] == "retry_pending"
    assert _drain_once(spool, ingress)["status"] == "retry_pending"
    old_pending_path = spool.root / "pending" / f"{old_request_id}.json"
    old_pending = json.loads(old_pending_path.read_text(encoding="utf-8"))
    old_due = float(old_pending["last_failure"]["retry_not_before"])
    assert old_due == pytest.approx(start + 30)

    conn = sqlite3.connect(str(db))
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (SESSION_ID, 3, 2, _message("user", "PROMPT_TWO_CONTEXT", marked=True)),
    )
    conn.execute("UPDATE sessions SET main_chain_id = 3 WHERE id = ?", (SESSION_ID,))
    conn.commit()
    conn.close()

    new_request = _capture_request(db, prompt_id="prompt-new")
    new_request["observed_at"] = "2026-01-01T00:02:00+00:00"
    new_request["public_summary"]["observed_at"] = new_request["observed_at"]
    new_request_id = new_request["request_id"]
    assert new_request_id != old_request_id
    spool.enqueue(new_request)

    now[0] = start + 1
    assert _drain_once(spool, ingress)["status"] == "retry_pending"
    now[0] = start + 2
    assert _drain_once(spool, ingress)["status"] == "retry_pending"
    new_pending_path = spool.root / "pending" / f"{new_request_id}.json"
    new_pending = json.loads(new_pending_path.read_text(encoding="utf-8"))
    new_due = float(new_pending["last_failure"]["retry_not_before"])
    assert new_due == pytest.approx(start + 32)
    assert old_due < new_due

    conn = sqlite3.connect(str(db))
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (SESSION_ID, 4, 3, _message("assistant", "PROMPT_TWO_FINAL_ANSWER", phase="final_answer")),
    )
    conn.execute("UPDATE sessions SET main_chain_id = 4 WHERE id = ?", (SESSION_ID,))
    conn.commit()
    conn.close()

    now[0] = start + 31
    before_new_due = _drain_once(spool, ingress)
    assert before_new_due["status"] == "idle"
    assert before_new_due["attempted_count"] == 0
    assert ingress.calls == []

    now[0] = start + 33
    after_new_due = _drain_once(spool, ingress)
    assert after_new_due["status"] == "queued"
    assert after_new_due["superseded_pending_count"] == 1
    assert len(ingress.calls) == 1
    assert ingress.calls[0]["packed"].metadata["capture_request_id"] == new_request_id
    assert len({call["idempotency_key"] for call in ingress.calls}) == 1

    acked_old = json.loads((spool.root / "acked" / f"{old_request_id}.json").read_text(encoding="utf-8"))
    assert acked_old["delivery_superseded"]["superseded_by_request_id"] == new_request_id


def test_devin_ingress_failure_retry_is_not_time_deferred(tmp_path, monkeypatch):
    sessions_dir = _sessions_dir(tmp_path)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    db = sessions_dir / "cli" / "sessions.db"
    _write_custom_chain(db, [
        (0, None, _message("user", "USER_CONTEXT", marked=True), None),
        (1, 0, _message("assistant", "FINAL_ANSWER_READY"), None),
    ], 1)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(db))
    ingress = _RecordingIngress(fail_call=1)

    tick = _drain_once(spool, ingress)
    assert tick["status"] == "retry_pending"
    failure = _pending_failure(spool)["last_failure"]
    assert failure["error_class"] == "ingress_unreachable"
    # Only incomplete-chain parse shapes are time-spaced; delivery retries keep
    # their existing cadence.
    assert "retry_not_before" not in failure
