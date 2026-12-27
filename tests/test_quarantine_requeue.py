from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
from pathlib import Path

import pytest

from dendrite.cli import main
from dendrite.providers.normalize import normalize_provider_capture_request
from dendrite.spool_maintenance import requeue_quarantine

PROJECT = "dendrite"


@pytest.fixture(autouse=True)
def _trusted_codex_root(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "sessions").mkdir()


def _make_spool(root: Path) -> None:
    for state in ("pending", "processing", "quarantine", "acked"):
        (root / state).mkdir(parents=True, exist_ok=True)
        os.chmod(root / state, 0o700)


def _codex_capture(
    source: Path,
    session: str,
    *,
    with_cwd: bool = True,
    observed_at: str = "2026-01-01T00:00:00+00:00",
    content: str = '{"role":"user","content":"hello"}\n',
) -> dict:
    if source.parent.name != "sessions":
        source = source.parent / "sessions" / source.name
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text(content, encoding="utf-8")
    payload = {
        "hook_event_name": "Stop",
        "session_id": session,
        "transcript_path": str(source),
    }
    if with_cwd:
        payload["cwd"] = "/Users/example/Projects/neurons"
    request = normalize_provider_capture_request("codex", payload, project=PROJECT)
    request["observed_at"] = observed_at
    return request


def _write_quarantine(root: Path, name: str, request: dict, *, error_class: str = "source_parse_failed") -> Path:
    record = dict(request)
    record["last_failure"] = {
        "error_class": error_class,
        "message": error_class,
        "recoverable": False,
        "retry_attempts": 7,
        "last_attempt_at": "2026-01-01T00:00:00+00:00",
    }
    record["recovery"] = {"retry_attempts": 3}
    path = root / "quarantine" / name
    path.write_text(json.dumps(record), encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def _write_identity(path: Path, provider: str, session: str) -> None:
    path.write_text(json.dumps({"provider": provider, "session_id": session}), encoding="utf-8")
    os.chmod(path, 0o600)


def _write_devin_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, session: str) -> Path:
    sessions_dir = (tmp_path / "devin-sessions").resolve()
    db = sessions_dir / "cli" / "sessions.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE sessions(id TEXT PRIMARY KEY,main_chain_id INTEGER,working_directory TEXT,created_at INTEGER)")
    conn.execute(
        "CREATE TABLE message_nodes("
        "session_id TEXT,node_id INTEGER,parent_node_id INTEGER,chat_message TEXT,metadata TEXT,"
        "UNIQUE(session_id,node_id))"
    )
    conn.execute(
        "INSERT INTO sessions(id,main_chain_id,working_directory) VALUES (?,?,?)",
        (session, 1, "/Users/example/Projects/neurons"),
    )
    user = json.dumps({"role": "user", "content": "synthetic user", "metadata": {"is_user_input": True}})
    assistant = json.dumps({"role": "assistant", "content": "synthetic answer", "phase": "final_answer"})
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (session, 0, None, user),
    )
    conn.execute(
        "INSERT INTO message_nodes(session_id,node_id,parent_node_id,chat_message) VALUES (?,?,?,?)",
        (session, 1, 0, assistant),
    )
    conn.commit()
    conn.close()
    return db


def _devin_capture(session: str) -> dict:
    return normalize_provider_capture_request(
        "devin",
        {"hook_event_name": "Stop", "session_id": session, "prompt_id": "prompt-001"},
        project=PROJECT,
    )


def test_quarantine_requeue_dry_run_does_not_mutate_spool(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    session = "session-private-id"
    request = _codex_capture(tmp_path / "source.jsonl", session)
    quarantined = _write_quarantine(root, "one.json", request)
    before_bytes = quarantined.read_bytes()

    report = requeue_quarantine(root, providers=["codex"], error_classes=["source_parse_failed"])

    assert report["mode"] == "dry_run"
    assert report["status"] == "dry_run"
    assert report["mutation_performed"] is False
    assert report["selected_count"] == 1
    assert report["eligible_count"] == 1
    assert report["network_used"] is False
    assert quarantined.read_bytes() == before_bytes
    assert len(list((root / "pending").glob("*.json"))) == 0
    assert len(list((root / "quarantine").glob("*.json"))) == 1
    assert not (root / ".transcript-drain.lock").exists()
    serialized = json.dumps(report)
    assert session not in serialized
    assert str(root) not in serialized
    assert str(tmp_path / "source.jsonl") not in serialized
    assert "hello" not in serialized


def test_quarantine_requeue_cli_rejects_dry_run_with_apply(tmp_path, capsys):
    root = tmp_path / "spool"
    _make_spool(root)

    rc = main(["quarantine-requeue", "--spool-dir", str(root), "--dry-run", "--apply"])

    assert rc == 2
    output = json.loads(capsys.readouterr().out)
    assert output["error_class"] == "dry_run_and_apply_are_mutually_exclusive"


def test_quarantine_requeue_cli_rejects_non_positive_max_items(tmp_path, capsys):
    root = tmp_path / "spool"
    _make_spool(root)

    rc = main(["quarantine-requeue", "--spool-dir", str(root), "--max-items", "0"])

    assert rc == 2
    output = json.loads(capsys.readouterr().out)
    assert output["error_class"] == "max_items_must_be_positive"


def test_quarantine_requeue_selects_only_parse_ok_and_project_evidence(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    good = _codex_capture(tmp_path / "good.jsonl", "good-session")
    missing_source = tmp_path / "sessions/missing.jsonl"
    parse_fail = _codex_capture(missing_source, "parse-fail-session")
    missing_source.unlink()
    fallback = _codex_capture(tmp_path / "fallback.jsonl", "fallback-session", with_cwd=False)
    _write_quarantine(root, "good.json", good)
    _write_quarantine(root, "parse-fail.json", parse_fail)
    _write_quarantine(root, "fallback.json", fallback)

    report = requeue_quarantine(root)

    assert report["eligible_count"] == 1
    assert report["selected_count"] == 1
    assert report["skipped_reason_counts"]["parse_failed"] == 1
    assert report["skipped_reason_counts"]["project_evidence_missing"] == 1
    assert report["parse_failure_reason_counts"] == {"source_unreadable": 1}
    assert report["project_provenance_counts"] == {"payload_cwd": 1}
    assert report["fallback_project_provenance_counts"] == {"cli_fallback": 1}


def test_quarantine_requeue_duplicate_session_selects_only_newest_for_apply(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    session = "duplicate-session"
    source = tmp_path / "source.jsonl"
    older = _codex_capture(source, session, observed_at="2025-01-01T00:00:00+00:00")
    newer = _codex_capture(source, session, observed_at="2026-01-01T00:00:00+00:00")
    _write_quarantine(root, "older.json", older)
    _write_quarantine(root, "newer.json", newer)

    report = requeue_quarantine(root, apply=True)

    assert report["requeued_count"] == 1
    assert report["duplicate_group_count"] == 1
    assert report["duplicate_skipped_count"] == 1
    assert report["skipped_reason_counts"]["superseded_quarantine_duplicate"] == 1
    pending = list((root / "pending").glob("*.json"))
    quarantine = list((root / "quarantine").glob("*.json"))
    assert [path.name for path in pending] == ["newer.json"]
    assert [path.name for path in quarantine] == ["older.json"]
    moved = json.loads(pending[0].read_text(encoding="utf-8"))
    assert moved["observed_at"] == "2026-01-01T00:00:00+00:00"


def test_quarantine_requeue_skips_pending_and_processing_identities(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    for session in ("pending-session", "processing-session"):
        request = _codex_capture(tmp_path / f"{session}.jsonl", session)
        _write_quarantine(root, f"{session}.json", request)
    _write_identity(root / "pending" / "active-pending.json", "codex", "pending-session")
    _write_identity(root / "processing" / "active-processing.json", "codex", "processing-session")

    report = requeue_quarantine(root)

    assert report["eligible_count"] == 0
    assert report["skipped_reason_counts"] == {"already_pending": 1, "already_processing": 1}


def test_quarantine_requeue_max_items_bounds_apply(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    for index in range(3):
        session = f"bounded-session-{index}"
        request = _codex_capture(tmp_path / f"source-{index}.jsonl", session)
        _write_quarantine(root, f"item-{index}.json", request)

    report = requeue_quarantine(root, apply=True, max_items=2)

    assert report["eligible_count"] == 3
    assert report["selected_count"] == 2
    assert report["requeued_count"] == 2
    assert report["deferred_by_cap_count"] == 1
    assert len(list((root / "pending").glob("*.json"))) == 2
    assert len(list((root / "quarantine").glob("*.json"))) == 1


def test_quarantine_requeue_apply_resets_failure_metadata_and_preserves_permissions(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    session = "reset-session"
    request = _codex_capture(tmp_path / "source.jsonl", session)
    request["delivery"] = {"snapshot_hash": "sha256:synthetic", "next_part": 1}
    _write_quarantine(root, "reset.json", request)

    report = requeue_quarantine(root, apply=True)

    assert report["status"] == "applied"
    assert report["mutation_performed"] is True
    assert report["requeued_count"] == 1
    assert report["failure_metadata_reset_count"] == 1
    assert report["delete_performed"] is False
    assert report["copy_performed"] is False
    assert report["dual_write_performed"] is False
    assert len(list((root / "quarantine").glob("*.json"))) == 0
    moved_path = root / "pending" / "reset.json"
    moved = json.loads(moved_path.read_text(encoding="utf-8"))
    assert "last_failure" not in moved
    assert "recovery" not in moved
    assert moved["delivery"] == {"snapshot_hash": "sha256:synthetic", "next_part": 1}
    assert stat.S_IMODE(moved_path.stat().st_mode) == 0o600
    serialized = json.dumps(report)
    assert session not in serialized
    assert str(root) not in serialized
    assert str(tmp_path / "source.jsonl") not in serialized


def test_quarantine_requeue_rejects_symlinked_spool_directories(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "pending").rmdir()
    (root / "pending").symlink_to(outside, target_is_directory=True)

    with pytest.raises(ValueError, match="symlink"):
        requeue_quarantine(root, apply=True)


def test_quarantine_requeue_devin_uses_source_working_directory_as_project_evidence(tmp_path, monkeypatch):
    root = tmp_path / "spool"
    _make_spool(root)
    session = "devin-session-001"
    _write_devin_fixture(tmp_path, monkeypatch, session)
    request = _devin_capture(session)
    _write_quarantine(root, "devin.json", request)

    report = requeue_quarantine(root, providers=["devin"], error_classes=["source_parse_failed"])

    assert report["eligible_count"] == 1
    assert report["selected_count"] == 1
    assert report["project_provenance_counts"] == {"provider_metadata": 1}
    assert report["project_evidence_basis_counts"] == {"devin_sessions_working_directory": 1}


def test_quarantine_requeue_provider_and_error_filters_are_selective(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    wanted = _codex_capture(tmp_path / "wanted.jsonl", "wanted-session")
    other_provider = _codex_capture(tmp_path / "other.jsonl", "other-session")
    other_error = _codex_capture(tmp_path / "other-error.jsonl", "other-error-session")
    _write_quarantine(root, "wanted.json", wanted, error_class="source_parse_failed")
    _write_quarantine(root, "other-error.json", other_error, error_class="ingress_rejected")

    report = requeue_quarantine(root, providers=["codex"], error_classes=["source_parse_failed"])

    assert report["matched_file_count"] == 1
    assert report["eligible_count"] == 1
    assert report["error_class_filtered_file_count"] == 1
    assert report["provider_filtered_file_count"] == 0


def test_quarantine_requeue_operator_can_disable_requirements_explicitly(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    missing_source = tmp_path / "sessions/missing.jsonl"
    request = _codex_capture(missing_source, "override-session", with_cwd=False)
    missing_source.unlink()
    _write_quarantine(root, "override.json", request)

    report = requeue_quarantine(root, require_parse_ok=False, require_project_evidence=False)

    assert report["eligible_count"] == 1
    assert report["selected_count"] == 1
    assert report["fallback_project_provenance_counts"] == {}
    assert report["project_provenance_counts"] == {"cli_fallback": 1}


def test_quarantine_requeue_apply_is_fail_closed_when_drain_lock_is_held(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    request = _codex_capture(tmp_path / "source.jsonl", "locked-session")
    _write_quarantine(root, "locked.json", request)
    lock_path = root / ".transcript-drain.lock"
    lock_path.touch(mode=0o600)
    with lock_path.open("r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = requeue_quarantine(root, apply=True)

    assert report["status"] == "locked"
    assert report["lock_unavailable"] is True
    assert report["requeued_count"] == 0
    assert report["mutation_performed"] is False
    assert len(list((root / "pending").glob("*.json"))) == 0
    assert len(list((root / "quarantine").glob("*.json"))) == 1


def test_quarantine_requeue_never_overwrites_existing_pending_filename(tmp_path):
    root = tmp_path / "spool"
    _make_spool(root)
    request = _codex_capture(tmp_path / "source.jsonl", "target-collision-session")
    _write_quarantine(root, "same-name.json", request)
    _write_identity(root / "pending" / "same-name.json", "codex", "another-session")

    report = requeue_quarantine(root, apply=True)

    assert report["requeued_count"] == 0
    assert report["skipped_reason_counts"]["move_target_exists"] == 1
    assert len(list((root / "quarantine").glob("*.json"))) == 1
    pending = json.loads((root / "pending" / "same-name.json").read_text(encoding="utf-8"))
    assert pending["session_id"] == "another-session"


def test_quarantine_requeue_cli_outputs_aggregate_json(tmp_path, capsys):
    root = tmp_path / "spool"
    _make_spool(root)
    session = "cli-private-session"
    request = _codex_capture(tmp_path / "source.jsonl", session)
    _write_quarantine(root, "one.json", request)

    rc = main([
        "quarantine-requeue", "--spool-dir", str(root), "--provider", "codex",
        "--error-class", "source_parse_failed", "--dry-run",
    ])

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "dry_run"
    assert output["selected_count"] == 1
    serialized = json.dumps(output)
    assert session not in serialized
    assert str(root) not in serialized
