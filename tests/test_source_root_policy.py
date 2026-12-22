from __future__ import annotations

from pathlib import Path

import pytest

from dendrite.migrate_roots import default_source_roots
from dendrite.migrate_runner import parse_source_root_overrides
from dendrite.providers.normalize import normalize_provider_capture_request
from dendrite.source_adapters.hermes import HermesSqliteSourceAdapter
from dendrite.source_adapters.jsonl_adapter import JsonlSourceAdapter, OmpJsonlSourceAdapter
from dendrite.source_adapters.opencode import OpenCodeSqliteSourceAdapter


_ROOT_ENV_VARS = (
    "CLAUDE_CONFIG_DIR",
    "CODEX_HOME",
    "GEMINI_HOME",
    "ANTIGRAVITY_BRAIN_ROOT",
    "GROK_HOME",
    "HERMES_HOME",
    "OPENCODE_DB_PATH",
    "OPENCODE_HOME",
    "PI_CODING_AGENT_DIR",
    "DEVIN_SESSIONS_DIR",
    "XDG_DATA_HOME",
    "AK_BRAIN",
)


@pytest.fixture
def isolated_provider_roots(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    for variable in _ROOT_ENV_VARS:
        monkeypatch.delenv(variable, raising=False)
    return tmp_path


def _claude_request(path: Path) -> dict:
    return normalize_provider_capture_request(
        "claude",
        {
            "hook_event_name": "Stop",
            "session_id": "sess-fixture-0001",
            "transcript_path": str(path),
        },
        project="dendrite",
    )


def test_claude_locator_outside_trusted_root_is_blocked(isolated_provider_roots):
    outside = isolated_provider_roots / ".ssh" / "id_rsa"
    outside.parent.mkdir()
    outside.write_text("fixture", encoding="utf-8")

    with pytest.raises(ValueError, match="source_policy_blocked"):
        _claude_request(outside)


def test_claude_locator_inside_trusted_root_is_accepted(isolated_provider_roots):
    transcript = isolated_provider_roots / ".claude/projects/p/s.jsonl"
    transcript.parent.mkdir(parents=True)
    transcript.write_text("fixture", encoding="utf-8")

    request = _claude_request(transcript)

    assert request["source_locator"]["runtime_handle"] == str(transcript)


def test_claude_parent_escape_is_blocked(isolated_provider_roots):
    (isolated_provider_roots / ".claude/projects").mkdir(parents=True)
    outside = isolated_provider_roots / "outside.jsonl"
    outside.write_text("fixture", encoding="utf-8")
    transcript = isolated_provider_roots / ".claude/projects/../../outside.jsonl"

    with pytest.raises(ValueError, match="source_policy_blocked"):
        _claude_request(transcript)


def test_claude_symlinked_directory_is_blocked(isolated_provider_roots):
    outside = isolated_provider_roots / "outside"
    outside.mkdir()
    (outside / "s.jsonl").write_text("fixture", encoding="utf-8")
    projects = isolated_provider_roots / ".claude/projects"
    projects.mkdir(parents=True)
    (projects / "linked").symlink_to(outside, target_is_directory=True)

    with pytest.raises(ValueError, match="source_policy_blocked"):
        _claude_request(projects / "linked/s.jsonl")


def test_claude_config_dir_is_a_trusted_custom_root(isolated_provider_roots, monkeypatch):
    custom_root = isolated_provider_roots / "custom-claude"
    transcript = custom_root / "projects/p/s.jsonl"
    transcript.parent.mkdir(parents=True)
    transcript.write_text("fixture", encoding="utf-8")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(custom_root))

    request = _claude_request(transcript)

    assert request["source_locator"]["runtime_handle"] == str(transcript)


@pytest.mark.parametrize(
    ("provider", "payload_fields"),
    [
        ("codex", {"session_id": "session-fixture-0001"}),
        ("gemini", {"session_id": "session-fixture-0001"}),
        ("antigravity", {"conversationId": "session-fixture-0001"}),
        ("grok", {"hookEventName": "stop", "sessionId": "session-fixture-0001"}),
        ("hermes", {"session_id": "session-fixture-0001"}),
        ("opencode", {"session_id": "session-fixture-0001"}),
        ("omp", {"session_id": "session-fixture-0001"}),
    ],
)
def test_provider_explicit_outside_locator_is_blocked(
    isolated_provider_roots, provider, payload_fields
):
    outside = isolated_provider_roots / f"{provider}-outside.jsonl"
    outside.write_text("fixture", encoding="utf-8")
    payload = {"transcript_path": str(outside), **payload_fields}

    with pytest.raises(ValueError, match="source_policy_blocked"):
        normalize_provider_capture_request(provider, payload, project="dendrite")


def test_antigravity_cli_default_brain_is_trusted(isolated_provider_roots):
    transcript = (
        isolated_provider_roots
        / ".gemini/antigravity-cli/brain/session-fixture-0001/.system_generated/logs/transcript.jsonl"
    )
    transcript.parent.mkdir(parents=True)
    transcript.write_text("fixture", encoding="utf-8")

    request = normalize_provider_capture_request(
        "antigravity",
        {"conversationId": "session-fixture-0001", "transcriptPath": str(transcript)},
        project="dendrite",
    )

    assert request["source_locator"]["runtime_handle"] == str(transcript)


def test_jsonl_adapter_revalidates_locator_and_reads_inside_root(isolated_provider_roots):
    outside = isolated_provider_roots / "outside.jsonl"
    outside.write_text("fixture", encoding="utf-8")
    with pytest.raises(ValueError, match="source_policy_blocked"):
        JsonlSourceAdapter().read_redacted_transcript(
            {"provider": "claude", "source_locator": {"runtime_handle": str(outside)}}
        )

    inside = isolated_provider_roots / ".claude/projects/p/s.jsonl"
    inside.parent.mkdir(parents=True)
    inside.write_text("fixture", encoding="utf-8")
    assert JsonlSourceAdapter().read_redacted_transcript(
        {"provider": "claude", "source_locator": {"runtime_handle": str(inside)}}
    ) == "fixture"


@pytest.mark.parametrize(
    ("adapter", "provider"),
    [
        (OmpJsonlSourceAdapter(), "omp"),
        (HermesSqliteSourceAdapter(), "hermes"),
        (OpenCodeSqliteSourceAdapter(), "opencode"),
    ],
)
def test_sqlite_and_omp_adapters_reject_outside_locator(
    isolated_provider_roots, adapter, provider
):
    outside = isolated_provider_roots / f"{provider}-outside.db"
    outside.write_text("fixture", encoding="utf-8")

    with pytest.raises(ValueError, match="source_policy_blocked"):
        adapter.read_redacted_transcript(
            {
                "provider": provider,
                "source_locator": {"runtime_handle": str(outside)},
                "session_id": "sess-fixture-0001",
            }
        )


def test_jsonl_adapter_rejects_missing_provider(isolated_provider_roots):
    inside = isolated_provider_roots / ".claude/projects/p/s.jsonl"
    inside.parent.mkdir(parents=True)
    inside.write_text("fixture", encoding="utf-8")

    with pytest.raises(ValueError, match="source_policy_blocked"):
        JsonlSourceAdapter().read_redacted_transcript(
            {"source_locator": {"runtime_handle": str(inside)}}
        )


def test_jsonl_source_byte_cap(isolated_provider_roots, monkeypatch):
    from dendrite.source_adapters import common

    inside = isolated_provider_roots / ".claude/projects/p/s.jsonl"
    inside.parent.mkdir(parents=True)
    inside.write_text("fixture", encoding="utf-8")
    monkeypatch.setattr(common, "MAX_SOURCE_BYTES", 4)

    with pytest.raises(ValueError, match="source_policy_blocked"):
        JsonlSourceAdapter().read_redacted_transcript(
            {"provider": "claude", "source_locator": {"runtime_handle": str(inside)}}
        )

    inside.write_text("ok", encoding="utf-8")
    assert JsonlSourceAdapter().read_redacted_transcript(
        {"provider": "claude", "source_locator": {"runtime_handle": str(inside)}}
    ) == "ok"


def test_source_root_override_must_be_within_trusted_roots(
    isolated_provider_roots, monkeypatch
):
    elsewhere = isolated_provider_roots / "elsewhere"
    with pytest.raises(ValueError) as exc_info:
        parse_source_root_overrides([f"claude={elsewhere}"])
    assert "CLAUDE_CONFIG_DIR" in str(exc_info.value)
    assert str(elsewhere) not in str(exc_info.value)

    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(elsewhere))
    assert parse_source_root_overrides([f"claude={elsewhere}"])["claude"] == elsewhere


def test_source_root_override_accepts_subdirectory_of_default_root(isolated_provider_roots):
    root = isolated_provider_roots / ".claude/projects/extra"

    assert parse_source_root_overrides([f"claude={root}"])["claude"] == root


def test_claude_migration_default_tracks_config_dir(isolated_provider_roots, monkeypatch):
    custom_root = isolated_provider_roots / "custom-claude"
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(custom_root))

    assert default_source_roots()["claude"] == custom_root / "projects"
    assert parse_source_root_overrides([])["claude"] == custom_root / "projects"


def test_gemini_migration_default_tracks_gemini_home(isolated_provider_roots, monkeypatch):
    custom_root = isolated_provider_roots / "custom-gemini"
    monkeypatch.setenv("GEMINI_HOME", str(custom_root))

    assert default_source_roots()["gemini"] == custom_root
    assert parse_source_root_overrides([])["gemini"] == custom_root
