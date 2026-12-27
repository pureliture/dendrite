from __future__ import annotations

import pytest

from dendrite.migrate_requests import build_migration_request
from dendrite.providers.normalize import (
    canonicalize_project,
    normalize_provider_capture_request,
    validate_capture_request,
)

PROJECT = "dendrite"


@pytest.fixture(autouse=True)
def _trusted_codex_root(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "sessions").mkdir()


def _codex_payload(transcript_path, **extra):
    return {
        "hook_event_name": "Stop",
        "session_id": "codex-session-123",
        "transcript_path": str(transcript_path),
        **extra,
    }


@pytest.mark.parametrize(
    ("raw_path", "expected"),
    [
        ("/Users/example/Projects/neurons/.worktrees/task-a", "neurons"),
        ("/Volumes/data/relocated/projects-full/neurons/.worktrees/task-a", "neurons"),
        ("/home/example/work/neurons/.worktrees/task-a", "neurons"),
        ("/home/example/work/neurons/.worktrees", "neurons"),
        ("/Users/example/Projects/neurons/.claude-worktrees/session-a", "neurons"),
        (r"C:\src\projects-full\neurons\.worktrees\task-a", "neurons"),
    ],
)
def test_canonicalize_project_generic_worktree_paths_use_repo_slug(raw_path, expected):
    assert canonicalize_project(raw_path) == expected


def test_capture_project_provenance_marks_payload_workspace(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")

    request = normalize_provider_capture_request(
        "codex",
        _codex_payload(transcript, workspacePaths=["/Users/example/Projects/neurons"]),
        project=PROJECT,
    )

    assert request["project"] == "neurons"
    assert request["project_provenance"] == "payload_workspace"
    assert request["public_summary"]["project_provenance"] == "payload_workspace"


def test_capture_project_provenance_marks_payload_cwd(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")

    request = normalize_provider_capture_request(
        "codex",
        _codex_payload(transcript, cwd="/Users/example/Projects/neurons"),
        project=PROJECT,
    )

    assert request["project"] == "neurons"
    assert request["project_provenance"] == "payload_cwd"
    assert request["public_summary"]["project_provenance"] == "payload_cwd"


def test_capture_project_provenance_marks_generic_worktree_derivation(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")

    request = normalize_provider_capture_request(
        "codex",
        _codex_payload(
            transcript,
            currentWorkingDirectory="/Volumes/data/relocated/projects-full/neurons/.worktrees/task-a",
        ),
        project=PROJECT,
    )

    assert request["project"] == "neurons"
    assert request["project_provenance"] == "derived_worktree"
    assert request["public_summary"]["project_provenance"] == "derived_worktree"


def test_capture_project_provenance_marks_cli_fallback(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")

    request = normalize_provider_capture_request("codex", _codex_payload(transcript), project=PROJECT)

    assert request["project"] == PROJECT
    assert request["project_provenance"] == "cli_fallback"
    assert request["public_summary"]["project_provenance"] == "cli_fallback"


def test_migration_request_project_provenance_marks_migration_fallback(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")

    request = build_migration_request("codex", transcript, project=PROJECT)

    assert request["project"] == PROJECT
    assert request["project_provenance"] == "migration_fallback"
    assert request["public_summary"]["project_provenance"] == "migration_fallback"


def test_validate_capture_request_accepts_legacy_requests_without_provenance(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")
    request = normalize_provider_capture_request(
        "codex",
        _codex_payload(transcript, cwd="/Users/example/Projects/neurons"),
        project=PROJECT,
    )
    request.pop("project_provenance")
    request["public_summary"] = dict(request["public_summary"])
    request["public_summary"].pop("project_provenance")

    validated = validate_capture_request(request)

    assert "project_provenance" not in validated


def test_validate_capture_request_rejects_unknown_provenance(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")
    request = normalize_provider_capture_request(
        "codex",
        _codex_payload(transcript, cwd="/Users/example/Projects/neurons"),
        project=PROJECT,
    )
    request["project_provenance"] = "operator_guess"

    with pytest.raises(ValueError, match="unsupported project_provenance"):
        validate_capture_request(request)


def test_validate_capture_request_accepts_session_sticky_provenance(tmp_path):
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.write_text("{}\n", encoding="utf-8")
    request = normalize_provider_capture_request(
        "codex",
        _codex_payload(transcript, cwd="/Users/example/Projects/neurons"),
        project=PROJECT,
    )
    request["project_provenance"] = "session_sticky"

    validated = validate_capture_request(request)

    assert validated["project_provenance"] == "session_sticky"
