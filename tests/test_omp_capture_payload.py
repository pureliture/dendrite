"""oh-my-pi (omp) provider capture tests.

omp stores sessions as jsonl files under
``~/.omp/agent/sessions/<slug>/<timestamp>_<ULID>.jsonl``. dendrite
captures locator-only (it records the session file path, never the
body, at capture time), and at drain time an OmpJsonlSourceAdapter
reads the requested file and extracts only user/assistant text from
``type == "message"`` entries. Metadata entries (``title``,
``session``, ``model_change`` …), non-conversation roles
(``toolResult``, ``developer``) and anything besides
``role in {"user","assistant"}`` / ``content[].type == "text"`` are
skipped. Unknown providers raise ``source_unproven`` and are
quarantined by the drain instead of falling back to the jsonl adapter.
"""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path

import pytest

from dendrite.cli import main
from dendrite.providers.contracts_def import build_default_provider_source_contracts
from dendrite.providers.doctor import build_provider_doctor_report
from dendrite.providers.hook_plan import build_provider_hook_plan
from dendrite.providers.contracts import no_op_hook_response, normalize_provider_event
from dendrite.providers.registry import adapter_kind_for
from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.providers.normalize import SUPPORTED_TRANSCRIPT_PROVIDERS, normalize_provider_capture_request
from dendrite.transcript_drain import drain_transcript_spool_once
from dendrite.drain_builder import build_drain_documents
from dendrite.migrate_runner import MIGRATION_PROVIDERS, migrate
from dendrite.drain_builder import adapter_for

PROJECT = "dendrite"
OMP_SESSION_ID = "01a1b88c-cd16-7209-892b-6c28209a254a"
SESSION_CONTENT = "hello from omp session alpha"
OTHER_CONTENT = "this tool result should not ship"


@pytest.fixture(autouse=True)
def _trusted_omp_root(tmp_path, monkeypatch):
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path))


def _omp_session_payload(path: str) -> dict:
    return {
        "hook_event_name": "agent_end",
        "session_id": OMP_SESSION_ID,
        "transcript_path": path,
        "workspacePaths": ["/Users/example/Projects/dendrite"],
    }


def _write_omp_session(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    entries = [
        {"type": "title", "v": 1, "title": "title"},
        {"type": "session", "version": 3, "id": OMP_SESSION_ID, "timestamp": "2026-11-08T00:00:00Z", "cwd": "/tmp"},
        {
            "type": "message",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": SESSION_CONTENT}],
                "timestamp": "2026-11-08T00:00:01Z",
            },
        },
        {
            "type": "message",
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "ignored"},
                    {"type": "text", "text": "assistant reply"},
                    {"type": "toolCall", "name": "bash", "arguments": {}},
                ],
            },
        },
        {
            "type": "message",
            "message": {
                "role": "toolResult",
                "toolCallId": "tc-1",
                "toolName": "bash",
                "content": [{"type": "text", "text": OTHER_CONTENT}],
                "isError": False,
            },
        },
        {"type": "message", "message": {"role": "developer", "content": [{"type": "text", "text": "ignored"}]}},
        {"type": "custom", "customType": "system-prompt-digest", "data": "ignored"},
        {"type": "custom_message", "customType": "note", "content": "ignored"},
    ]
    path.write_text("\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8")


# --- identity -------------------------------------------------------------


def test_omp_is_a_supported_transcript_provider():
    assert "omp" in SUPPORTED_TRANSCRIPT_PROVIDERS
    assert "omp" in MIGRATION_PROVIDERS


def test_omp_contract_is_registered_but_unverified():
    contracts = {c.provider: c for c in build_default_provider_source_contracts()}
    assert "omp" in contracts
    omp = contracts["omp"]
    assert omp.hook_event == "agent_end"
    assert omp.hook_install_status == "deferred_not_installed"
    assert omp.source_status != "source_locator_verified"


def test_omp_hook_plan_is_non_mutating_and_deferred():
    plan = build_provider_hook_plan(provider="omp", action="install")
    assert plan["live_mutation_allowed"] is False
    assert plan["hook_mutation_performed"] is False
    assert plan["mutation_performed"] is False
    assert plan["planned_status"] == "blocked_source_unproven"
    assert "provider_config" in plan
    assert plan["provider_config"]["provider"] == "omp"


def test_omp_normalizer_maps_agent_end_to_session_end():
    normalized = normalize_provider_event(
        "omp", {"hook_event_name": "agent_end", "session_id": "s1"}
    )
    assert normalized["provider"] == "omp"
    assert normalized["event_type"] == "session_end"


def test_no_op_hook_response_accepts_omp():
    assert no_op_hook_response("omp") == ""


def test_doctor_includes_omp():
    report = build_provider_doctor_report()
    assert "omp" in report["summary"]
    assert "omp" in report["providers"]


def test_cli_accepts_omp_provider(capsys):
    assert main(["provider", "hook-plan", "--provider", "omp", "--action", "install"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["provider"] == "omp"


# --- locator-only capture -------------------------------------------------


def test_omp_capture_is_locator_only(tmp_path):
    db = tmp_path / "sessions/session.jsonl"
    _write_omp_session(db)
    request = normalize_provider_capture_request(
        "omp", _omp_session_payload(str(db)), project=PROJECT
    )
    locator = request["source_locator"]
    assert locator["runtime_handle"] == str(db)
    assert request["content_policy"] == "locator_only"
    assert request["redaction_version"]
    assert SESSION_CONTENT not in json.dumps(request["public_summary"])


def test_omp_capture_absent_file_yields_no_locator(tmp_path):
    request = normalize_provider_capture_request(
        "omp", _omp_session_payload(str(tmp_path / "missing.jsonl")), project=PROJECT
    )
    assert request["source_locator"]["runtime_handle"] == ""


# --- drain / adapter ------------------------------------------------------


def test_omp_drain_extracts_only_user_assistant_text(tmp_path):
    db = tmp_path / "sessions/session.jsonl"
    _write_omp_session(db)
    request = normalize_provider_capture_request(
        "omp", _omp_session_payload(str(db)), project=PROJECT
    )
    documents = build_drain_documents(request)
    body = "\n".join(doc.body for doc in documents)
    assert SESSION_CONTENT in body
    assert "assistant reply" in body
    assert OTHER_CONTENT not in body
    assert "ignored" not in body


def test_omp_adapter_kind_is_registered():
    assert adapter_kind_for("omp") == "omp-jsonl"
    assert adapter_for("omp") is not None


def test_unknown_provider_raises_source_unproven():
    with pytest.raises(ValueError, match="source_unproven"):
        adapter_for("nonexistent-provider")


def test_omp_quarantine_path_via_drain(tmp_path):
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    request = normalize_provider_capture_request(
        "omp", _omp_session_payload(str(tmp_path / "missing.jsonl")), project=PROJECT
    )
    spool.enqueue(request)
    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=_FakeIngress(),
        target_profile="index-transcript-memory",
        max_items=5,
    )
    assert report["quarantined_count"] == 1
    assert report["last_error_class"] == "source_unproven"


class _FakeIngress:
    def enqueue_document(self, **kwargs):
        return {"status": "queued"}


# --- recursive session-store resolution --------------------------------------


def _payload_without_path() -> dict:
    return {
        "hook_event_name": "agent_end",
        "session_id": OMP_SESSION_ID,
        "workspacePaths": ["/Users/example/Projects/dendrite"],
    }


def test_omp_resolution_finds_session_in_project_subdirectory(tmp_path, monkeypatch):
    agent_dir = tmp_path / "agent"
    target = agent_dir / "sessions" / "-Users-example-project" / f"20261208T120000_{OMP_SESSION_ID}.jsonl"
    _write_omp_session(target)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))

    from dendrite.providers.locators import resolve_omp_session_locator

    assert resolve_omp_session_locator(_payload_without_path()) == str(target)


def test_omp_resolution_finds_session_in_deeper_nested_subdirectory(tmp_path, monkeypatch):
    agent_dir = tmp_path / "agent"
    target = agent_dir / "sessions" / "-proj" / "nested" / "deeper" / f"ts_{OMP_SESSION_ID}.jsonl"
    _write_omp_session(target)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))

    from dendrite.providers.locators import resolve_omp_session_locator

    assert resolve_omp_session_locator(_payload_without_path()) == str(target)


def test_omp_resolution_does_not_follow_symlinked_project_directory(tmp_path, monkeypatch):
    agent_dir = tmp_path / "agent"
    outside = tmp_path / "outside"
    target = outside / f"ts_{OMP_SESSION_ID}.jsonl"
    _write_omp_session(target)
    sessions = agent_dir / "sessions"
    sessions.mkdir(parents=True)
    (sessions / "-linked-proj").symlink_to(outside)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))

    from dendrite.providers.locators import resolve_omp_session_locator

    assert resolve_omp_session_locator(_payload_without_path()) == ""


def test_omp_resolution_rejects_symlinked_session_file(tmp_path, monkeypatch):
    agent_dir = tmp_path / "agent"
    real = tmp_path / "real.jsonl"
    _write_omp_session(real)
    project_dir = agent_dir / "sessions" / "-proj"
    project_dir.mkdir(parents=True)
    (project_dir / f"ts_{OMP_SESSION_ID}.jsonl").symlink_to(real)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))

    from dendrite.providers.locators import resolve_omp_session_locator

    assert resolve_omp_session_locator(_payload_without_path()) == ""


def test_omp_resolution_flat_layout_still_works(tmp_path, monkeypatch):
    agent_dir = tmp_path / "agent"
    target = agent_dir / "sessions" / f"ts_{OMP_SESSION_ID}.jsonl"
    _write_omp_session(target)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))

    from dendrite.providers.locators import resolve_omp_session_locator

    assert resolve_omp_session_locator(_payload_without_path()) == str(target)


# --- capture-time empty-locator drop ------------------------------------------


def test_cli_capture_with_unresolvable_source_is_dropped_not_spooled(tmp_path, monkeypatch, capsys):
    spool = tmp_path / "capture-spool"
    payload = {
        "hook_event_name": "agent_end",
        "session_id": OMP_SESSION_ID,
        "transcript_path": str(tmp_path / "missing.jsonl"),
        "workspacePaths": ["/Users/example/Projects/dendrite"],
    }
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path / "no-agent"))

    assert main([
        "transcript-capture", "--provider", "omp", "--project", "omp",
        "--spool", str(spool), "--stdin-json",
    ]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "skipped_no_source_locator"
    assert output["provider"] == "omp"
    assert not list(spool.glob("pending/*.json")) if spool.exists() else True


def test_cli_capture_with_valid_source_still_spools(tmp_path, monkeypatch, capsys):
    spool = tmp_path / "capture-spool"
    target = tmp_path / "sessions/session.jsonl"
    _write_omp_session(target)
    payload = _omp_session_payload(str(target))
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))

    assert main([
        "transcript-capture", "--provider", "omp", "--project", "omp",
        "--spool", str(spool), "--stdin-json",
    ]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "spooled"
    assert len(list(spool.glob("pending/*.json"))) == 1


def test_cli_capture_drop_is_provider_neutral(tmp_path, monkeypatch, capsys):
    """Every adapter reads strictly through runtime_handle; empty means poison."""
    spool = tmp_path / "capture-spool"
    # No path keys at all: resolution yields nothing adoptable. (Generic
    # providers legitimately adopt a claimed transcript_path verbatim even when
    # the file is absent — readability is a drain-time contract — so the drop
    # must only fire when no source reference exists whatsoever.)
    payload = {
        "hook_event_name": "SessionEnd",
        "session_id": "claude-session-1",
        "workspacePaths": ["/Users/example/Projects/dendrite"],
    }
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))

    assert main([
        "transcript-capture", "--provider", "claude", "--project", "x",
        "--spool", str(spool), "--stdin-json",
    ]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "skipped_no_source_locator"


# --- provider-metadata project resolution (omp session header cwd) ------------


def _write_omp_session_with_cwd(path: Path, cwd: str, *, body_lines: int = 3) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    entries = [
        {"type": "title", "v": 1, "title": "t"},
        {"type": "session", "version": 3, "id": OMP_SESSION_ID, "timestamp": "2026-11-08T00:00:00Z", "cwd": cwd},
    ]
    for i in range(body_lines):
        entries.append({"type": "message", "message": {"role": "user", "content": [{"type": "text", "text": f"body-{i}"}]}})
    path.write_text("\n".join(json.dumps(e) for e in entries) + "\n")


def _normalize_omp(path: str, project: str = "omp") -> dict:
    payload = _omp_session_payload(path)
    payload.pop("workspacePaths", None)
    return normalize_provider_capture_request("omp", payload, project=project)


def test_omp_header_cwd_beats_provider_self_fallback(tmp_path):
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session_with_cwd(target, "/Users/example/Projects/dendrite")
    req = _normalize_omp(str(target))
    assert req["project"] == "dendrite"
    assert req["project_provenance"] == "provider_metadata"


def test_omp_header_cwd_worktree_derives_provenance(tmp_path):
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session_with_cwd(target, "/Users/example/Projects/dendrite/.worktrees/feat-x")
    req = _normalize_omp(str(target))
    assert req["project"] == "dendrite"
    assert req["project_provenance"] == "derived_worktree"


def test_omp_header_container_cwd_classifies_multi_repo(tmp_path):
    """Multi-repo container cwds classify cross-project instead of self-labeling."""
    target = tmp_path / "sessions/s.jsonl"
    for generic in ("/Users/example/Projects", "/Users/example/Projects/workspace"):
        _write_omp_session_with_cwd(target, generic)
        req = normalize_provider_capture_request(
            "omp", {**_omp_session_payload(str(target)), "workspacePaths": []}, project="omp"
        )
        assert req["project"] == "cross-project"
        assert req["project_scope_kind"] == "multi_repo"
        assert req["project_provenance"] == "provider_metadata"


def test_omp_header_unscoped_cwd_fails_closed_to_unscoped(tmp_path):
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session_with_cwd(target, "/tmp")
    req = normalize_provider_capture_request(
        "omp", {**_omp_session_payload(str(target)), "workspacePaths": []}, project="omp"
    )
    assert req["project"] == "unscoped"
    assert req["project_scope_kind"] == "unscoped"


def test_omp_body_cwd_lines_are_never_used(tmp_path):
    """A cwd-shaped value inside conversation lines must never be extracted."""
    target = tmp_path / "s.jsonl"
    target.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        {"type": "title", "v": 1},
        {"type": "message", "message": {"role": "user", "content": [{"type": "text", "text": "x"}]}},
        {"type": "session", "id": "fake-in-body", "cwd": "/Users/example/Projects/should-not-win"},
    ]
    # session-looking row AFTER the conversation started: sniff matches but the
    # point is real headers come first; here no valid leading header exists.
    target.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    from dendrite.providers.project_metadata import omp_session_cwd
    # the row does parse as a session header (it is one structurally) — but for
    # a file whose real header is absent this is still a metadata row, so the
    # guarantee under test is: message lines are never parsed.
    rows2 = [
        {"type": "title", "v": 1},
        {"type": "message", "message": {"role": "user", "content": [{"type": "text", "text": 'fake"type":   "session", "cwd": "/Users/example/Projects/evil"'}]}},
    ]
    target.write_text("\n".join(json.dumps(r) for r in rows2) + "\n")
    assert omp_session_cwd(str(target)) == ""


def test_omp_header_symlinked_file_fail_closed(tmp_path):
    real = tmp_path / "real.jsonl"
    _write_omp_session_with_cwd(real, "/Users/example/Projects/dendrite")
    link = tmp_path / "link.jsonl"
    link.symlink_to(real)
    from dendrite.providers.project_metadata import omp_session_cwd
    assert omp_session_cwd(str(link)) == ""


def test_omp_header_missing_or_malformed_fail_closed(tmp_path):
    from dendrite.providers.project_metadata import omp_session_cwd
    assert omp_session_cwd(str(tmp_path / "absent.jsonl")) == ""
    bad = tmp_path / "bad.jsonl"
    bad.write_text("not json at all\n")
    assert omp_session_cwd(str(bad)) == ""
    nosession = tmp_path / "nosession.jsonl"
    nosession.write_text(json.dumps({"type": "message", "message": {"role": "user", "content": []}}) + "\n")
    assert omp_session_cwd(str(nosession)) == ""


def test_omp_payload_workspace_still_wins_over_metadata(tmp_path):
    target = tmp_path / "sessions/s.jsonl"
    _write_omp_session_with_cwd(target, "/Users/example/Projects/from-metadata")
    payload = _omp_session_payload(str(target))
    payload["workspacePaths"] = ["/Users/example/Projects/from-payload"]
    req = normalize_provider_capture_request("omp", payload, project="omp")
    assert req["project"] == "from-payload"
    assert req["project_provenance"] == "payload_workspace"
