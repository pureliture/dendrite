"""project_scope_kind.v1 contract tests — pure classifier + provider integration."""
from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

import pytest

from dendrite.providers.normalize import normalize_provider_capture_request
from dendrite.providers.project_scope import (
    classify_project_scope,
    project_scope_kind_for_label,
)

HOME = "/Users/example"

@pytest.fixture(autouse=True)
def _trusted_scope_roots(tmp_path, monkeypatch):
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path))
    monkeypatch.setenv("OPENCODE_HOME", str(tmp_path))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "sessions").mkdir()

EDGE_CASES = [
    ("/Volumes/AI-SSD/relocated/projects-full/neurons", ("repo", "neurons")),
    ("/Volumes/AI-SSD/relocated/projects-full/neurons/.worktrees/fix-1", ("repo", "neurons")),
    ("/Volumes/AI-SSD/relocated/projects-full/neurons/.claude-worktrees/fix-2", ("repo", "neurons")),
    ("/Volumes/AI-SSD/relocated/projects-full", ("multi_repo", "cross-project")),
    ("/Users/example/Projects", ("multi_repo", "cross-project")),
    ("/Users/example/projects", ("multi_repo", "cross-project")),
    ("/x/workspace", ("multi_repo", "cross-project")),
    (f"{HOME}/.hermes/profiles/atlas", ("agent_ops", "ops-atlas")),
    (f"{HOME}/.hermes/profiles/atlas/workspace", ("agent_ops", "ops-atlas")),
    (f"{HOME}/.hermes/profiles/daedalus/workspace/neurons", ("agent_ops", "ops-daedalus")),
    (f"{HOME}/.hermes", ("agent_ops", "ops-hermes")),
    (os.path.join(HOME, "." + "openclaw"), ("agent_ops", "ops-openclaw")),
    (os.path.join(HOME, "." + "openclaw", "sub", "dir"), ("agent_ops", "ops-openclaw")),
    (HOME, ("unscoped", "unscoped")),
    ("/tmp", ("unscoped", "unscoped")),
    ("/private/tmp", ("unscoped", "unscoped")),
    ("/x/scratch", ("unscoped", "unscoped")),
    ("", ("unscoped", "unscoped")),
    ("/Users/example/Projects/dendrite", ("repo", "dendrite")),
]


@pytest.mark.parametrize("path,want", EDGE_CASES)
def test_classify_project_scope_edge_cases(path, want):
    assert classify_project_scope(path, home_dir=HOME) == want


def test_agent_ops_wins_over_multi_repo_workspace_tail():
    kind, label = classify_project_scope(f"{HOME}/.hermes/profiles/atlas/workspace", home_dir=HOME)
    assert (kind, label) == ("agent_ops", "ops-atlas")


def test_kind_for_label_closed_vocabulary():
    assert project_scope_kind_for_label("unscoped") == "unscoped"
    assert project_scope_kind_for_label("unresolved-hermes-abcd1234") == "unscoped"
    assert project_scope_kind_for_label("cross-project") == "multi_repo"
    assert project_scope_kind_for_label("ops-atlas") == "agent_ops"
    assert project_scope_kind_for_label("neurons") == "repo"
    assert project_scope_kind_for_label("") == "unscoped"


# --- provider integration ----------------------------------------------------


def _omp_payload(path: str) -> dict:
    return {
        "hook_event_name": "agent_end",
        "transcript_path": path,
        "session_id": "scope-omp-1",
    }


def _write_omp_session(path: Path, cwd: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        {"type": "title", "v": 1},
        {"type": "session", "version": 3, "id": "scope-omp-1", "timestamp": "2026-12-09T00:00:00Z", "cwd": cwd},
        {"type": "message", "message": {"role": "user", "content": [{"type": "text", "text": "x"}]}},
    ]
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")


def test_omp_metadata_hermes_profile_cwd_classifies_agent_ops(tmp_path):
    """The 747-class problem: omp sessions running inside agent profiles."""
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session(target, f"{HOME}/.hermes/profiles/atlas")
    req = normalize_provider_capture_request("omp", _omp_payload(str(target)), project="omp")
    assert req["project"] == "ops-atlas"
    assert req["project_scope_kind"] == "agent_ops"
    assert req["project_provenance"] == "provider_metadata"


def test_omp_metadata_container_cwd_classifies_multi_repo(tmp_path):
    """The 352-class problem: omp sessions launched at the container root."""
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session(target, "/Volumes/AI-SSD/relocated/projects-full")
    req = normalize_provider_capture_request("omp", _omp_payload(str(target)), project="omp")
    assert req["project"] == "cross-project"
    assert req["project_scope_kind"] == "multi_repo"


def test_omp_metadata_repo_cwd_stays_repo(tmp_path):
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session(target, "/Volumes/AI-SSD/relocated/projects-full/dendrite")
    req = normalize_provider_capture_request("omp", _omp_payload(str(target)), project="omp")
    assert req["project"] == "dendrite"
    assert req["project_scope_kind"] == "repo"


def test_omp_self_label_fallback_becomes_unscoped(tmp_path):
    """Provider self-label cli_fallback collapses to unscoped, never 'omp'."""
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session(target, "")  # empty cwd -> metadata fail-closed
    req = normalize_provider_capture_request("omp", _omp_payload(str(target)), project="omp")
    assert req["project"] == "unscoped"
    assert req["project_scope_kind"] == "unscoped"
    assert req["project_provenance"] == "cli_fallback"


def test_opencode_metadata_hermes_profile_directory_classifies_agent_ops(tmp_path):
    db = tmp_path / "opencode.db"
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, path TEXT)")
    conn.execute("INSERT INTO session_v2 VALUES (?, ?, ?, ?)", ("ses_scope1", "p", f"{HOME}/.hermes/profiles/tyche/workspace", None))
    conn.commit()
    conn.close()
    payload = {
        "hook_event_name": "session_idle",
        "session_id": "ses_scope1",
        "opencode_db_path": str(db),
        "workspacePaths": [],
    }
    req = normalize_provider_capture_request("opencode", payload, project="opencode")
    assert req["project"] == "ops-tyche"
    assert req["project_scope_kind"] == "agent_ops"


def test_payload_workspace_container_classifies_multi_repo(tmp_path):
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session(target, "/whatever")
    payload = {**_omp_payload(str(target)), "workspacePaths": ["/Users/example/Projects"]}
    req = normalize_provider_capture_request("omp", payload, project="omp")
    assert req["project"] == "cross-project"
    assert req["project_scope_kind"] == "multi_repo"
    assert req["project_provenance"] == "payload_workspace"


def test_claude_payload_worktree_path_stays_repo_derived(tmp_path):
    transcript = tmp_path / "t.jsonl"
    transcript.write_text(json.dumps({"type": "summary"}) + "\n")
    payload = {
        "hook_event_name": "Stop",
        "transcript_path": str(transcript),
        "session_id": "cl-scope",
        "cwd": "/Users/example/Projects/neurons/.worktrees/fix-1",
    }
    req = normalize_provider_capture_request("claude", payload, project="claude")
    assert req["project"] == "neurons"
    assert req["project_scope_kind"] == "repo"
    assert req["project_provenance"] == "derived_worktree"


def test_codex_path_like_fallback_classifies_repo(tmp_path):
    rollout = tmp_path / "sessions/rollout.jsonl"
    rollout.write_text(json.dumps({"type": "session_meta", "payload": {"id": "cx-scope"}}) + "\n")
    payload = {"hook_event_name": "Stop", "transcript_path": str(rollout), "session_id": "cx-scope"}
    req = normalize_provider_capture_request(
        "codex", payload, project="/Volumes/AI-SSD/relocated/projects-full/neurons"
    )
    assert req["project"] == "neurons"
    assert req["project_scope_kind"] == "repo"
    assert req["project_provenance"] == "cli_fallback"


def test_normalize_scope_kind_in_request_and_public_summary(tmp_path):
    transcript = tmp_path / "t.jsonl"
    transcript.write_text(json.dumps({"type": "summary"}) + "\n")
    payload = {
        "hook_event_name": "Stop",
        "transcript_path": str(transcript),
        "session_id": "cl-scope-drain",
        "cwd": f"{HOME}/.hermes/profiles/atlas/workspace",
    }
    req = normalize_provider_capture_request("claude", payload, project="claude")
    assert req["project"] == "ops-atlas"
    assert req["project_scope_kind"] == "agent_ops"
    assert req["public_summary"]["project_scope_kind"] == "agent_ops"


def test_drain_metadata_carries_project_scope_kind():
    from dendrite.drain_builder import pack_part

    request = {
        "provider": "claude",
        "project": "ops-atlas",
        "project_provenance": "payload_cwd",
        "project_scope_kind": "agent_ops",
        "request_id": "req_scopetest1",
        "session_id_hash": "sha256:" + "0" * 64,
        "source_locator": {"locator_hash": "sha256:" + "1" * 64, "status": "source_locator_private_spool_only"},
    }
    doc = pack_part(
        request, source_part="chunk text", source_hash="sha256:" + "2" * 64,
        observed_at="2026-12-09T00:00:00Z", part_index=1, part_count=1,
        turn_start=0, turn_end=1, char_start=0, char_end=10,
    )
    assert doc.metadata["project_scope_kind"] == "agent_ops"
    assert "project_scope_kind: agent_ops" in doc.body
