from __future__ import annotations

import io
import json
import sqlite3
import stat

import pytest

from dendrite.cli import main
from dendrite.migrate_requests import build_hermes_migration_request, build_migration_request
from dendrite.providers.normalize import normalize_provider_capture_request

SESSION_ID = "hermes-session-sticky-001"


@pytest.fixture(autouse=True)
def _trusted_session_roots(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "sessions").mkdir()


def _make_store(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path):
        pass
    return path


def _hermes_payload(db, *, workspace=None, cwd=None):
    payload = {
        "hook_event_name": "on_session_end",
        "session_id": SESSION_ID,
        "transcript_path": str(db),
        "hermes_profile": "metis",
    }
    if workspace is not None:
        payload["workspacePaths"] = [workspace]
    if cwd is not None:
        payload["cwd"] = cwd
    return payload


def test_hermes_sticky_project_survives_workspace_less_profile_capture(tmp_path):
    db = _make_store(tmp_path / "state.db")
    state_path = tmp_path / "spool" / "state" / "hermes-session-projects.json"

    first = normalize_provider_capture_request(
        "hermes",
        _hermes_payload(db, workspace="/Users/example/Projects/neurons"),
        project="hermes",
        session_project_state_path=state_path,
    )

    assert first["project"] == "neurons"
    assert first["project_provenance"] == "payload_workspace"
    assert stat.S_IMODE(state_path.stat().st_mode) == 0o600

    second = normalize_provider_capture_request(
        "hermes",
        _hermes_payload(db, cwd="/Users/example/.hermes/profiles/metis"),
        project="hermes",
        session_project_state_path=state_path,
    )

    assert second["session_id_hash"] == first["session_id_hash"]
    assert second["project"] == "neurons"
    assert second["project_provenance"] == "session_sticky"
    assert second["public_summary"]["project_provenance"] == "session_sticky"


def test_hermes_sticky_project_is_first_write_wins_even_with_later_workspace(tmp_path):
    db = _make_store(tmp_path / "state.db")
    state_path = tmp_path / "spool" / "state" / "hermes-session-projects.json"
    first = normalize_provider_capture_request(
        "hermes",
        _hermes_payload(db, workspace="/Users/example/Projects/neurons"),
        project="hermes",
        session_project_state_path=state_path,
    )

    later = normalize_provider_capture_request(
        "hermes",
        _hermes_payload(db, workspace="/Users/example/Projects/other-repo"),
        project="hermes",
        session_project_state_path=state_path,
    )

    assert first["project"] == "neurons"
    assert later["project"] == "neurons"
    assert later["project_provenance"] == "session_sticky"


@pytest.mark.parametrize("fallback", ["", "hermes", "metis"])
def test_hermes_profile_cwd_classifies_agent_ops_not_self_label(tmp_path, fallback):
    """project_scope_kind.v1: `.hermes/profiles/<name>` cwds are agent_ops evidence."""
    db = _make_store(tmp_path / "state.db")
    state_path = tmp_path / "spool" / "state" / "hermes-session-projects.json"

    request = normalize_provider_capture_request(
        "hermes",
        _hermes_payload(db, cwd="/Users/example/.hermes/profiles/metis"),
        project=fallback,
        session_project_state_path=state_path,
    )

    assert request["project"] == "ops-metis"
    assert request["project_scope_kind"] == "agent_ops"
    assert request["project"] not in {"hermes", "metis"}
    assert request["public_summary"]["project"] == request["project"]


@pytest.mark.parametrize("fallback", ["", "hermes", "metis"])
def test_hermes_workspace_less_new_session_uses_profile_scoped_agent_ops_label(tmp_path, fallback):
    db = _make_store(tmp_path / "state.db")
    state_path = tmp_path / "spool" / "state" / "hermes-session-projects.json"

    request = normalize_provider_capture_request(
        "hermes",
        _hermes_payload(db),
        project=fallback,
        session_project_state_path=state_path,
    )

    assert request["project"] == "ops-metis"
    assert request["project_scope_kind"] == "agent_ops"
    assert request["project"] not in {"hermes", "metis"}
    assert request["project_provenance"] == "provider_metadata"
    assert request["public_summary"]["project"] == request["project"]


def test_cli_hermes_capture_uses_spool_scoped_sticky_state(tmp_path, monkeypatch, capsys):
    db = _make_store(tmp_path / "state.db")
    spool = tmp_path / "capture-spool"
    first_payload = _hermes_payload(db, workspace="/Users/example/Projects/neurons")
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(first_payload)))

    assert main(["transcript-capture", "--provider", "hermes", "--spool", str(spool), "--stdin-json"]) == 0
    first_output = json.loads(capsys.readouterr().out)
    assert first_output["project"] == "neurons"

    second_payload = _hermes_payload(db, cwd="/Users/example/.hermes/profiles/metis")
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(second_payload)))
    assert main([
        "transcript-capture",
        "--provider",
        "hermes",
        "--project",
        "hermes",
        "--spool",
        str(spool),
        "--stdin-json",
    ]) == 0
    second_output = json.loads(capsys.readouterr().out)

    assert second_output["project"] == "neurons"
    state_path = spool / "state" / "hermes-session-projects.json"
    assert state_path.is_file()
    assert SESSION_ID not in state_path.read_text(encoding="utf-8")


def test_hermes_migration_self_fallback_becomes_profile_scoped_agent_ops_label(tmp_path):
    db = _make_store(tmp_path / "state.db")

    request = build_hermes_migration_request(db, SESSION_ID, project="hermes", profile="metis")

    assert request["project"] == "ops-metis"
    assert request["project"] != "hermes"
    assert request["project_scope_kind"] == "agent_ops"
    assert request["project_provenance"] == "provider_metadata"
    assert request["public_summary"]["project_provenance"] == "provider_metadata"


def test_migration_empty_or_provider_fallback_becomes_unresolved_for_jsonl_provider(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")

    empty = build_migration_request("codex", transcript, project="")
    provider_self = build_migration_request("codex", transcript, project="codex")

    assert empty["project"].startswith("unresolved-codex-")
    assert empty["project_provenance"] == "migration_fallback"
    assert provider_self["project"].startswith("unresolved-codex-")
    assert provider_self["project"] != "codex"
    assert provider_self["project_provenance"] == "migration_fallback"


def test_migration_explicit_valid_project_override_is_preserved(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")

    request = build_migration_request("codex", transcript, project="dendrite")

    assert request["project"] == "dendrite"
    assert request["project_provenance"] == "migration_fallback"


def test_hermes_migration_dry_run_does_not_create_sticky_state(tmp_path):
    from dendrite.migrate_runner import migrate

    db = _make_store(tmp_path / "state.db")
    with sqlite3.connect(db) as connection:
        connection.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY, started_at INTEGER)")
        connection.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, role TEXT, content TEXT, timestamp INTEGER)"
        )
        connection.execute("INSERT INTO sessions (id, started_at) VALUES (?, ?)", (SESSION_ID, 1))
        connection.execute(
            "INSERT INTO messages (session_id, role, content, timestamp) VALUES (?, ?, ?, ?)",
            (SESSION_ID, "user", "dry run content", 1),
        )
    spool = tmp_path / "spool"

    report = migrate(spool_root=spool, roots={"hermes": db}, providers=["hermes"], limit=1, dry_run=True)

    assert report["by_provider"]["hermes"]["found"] == 1
    assert not spool.exists()


def test_devin_migration_empty_or_provider_fallback_becomes_unresolved():
    from dendrite.migrate_requests import build_devin_migration_request

    empty = build_devin_migration_request("devin-session", 10, project="")
    provider_self = build_devin_migration_request("devin-session", 10, project="devin")

    assert empty["project"].startswith("unresolved-devin-")
    assert empty["project_provenance"] == "migration_fallback"
    assert provider_self["project"].startswith("unresolved-devin-")
    assert provider_self["project"] != "devin"
    assert provider_self["project_provenance"] == "migration_fallback"
