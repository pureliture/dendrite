from __future__ import annotations

import fcntl
import json
import os
import stat
import time
from pathlib import Path

import pytest

from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.drain_builder import MAX_TRANSCRIPT_BODY_CHARS
from dendrite.cli import main
from dendrite.providers.normalize import normalize_provider_capture_request
from dendrite.spool_maintenance import build_hook_doctor_report, coalesce_spool_duplicates
from dendrite.transcript_drain import drain_transcript_spools_once


@pytest.fixture(autouse=True)
def _trusted_codex_root(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "sessions").mkdir()


def _codex_request(source: Path, session: str = "codex-session", *, content: str = '{"role":"user","content":"hello"}\n') -> dict:
    source = source.parent / "sessions" / source.name
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text(content, encoding="utf-8")
    return normalize_provider_capture_request(
        "codex",
        {
            "hook_event_name": "Stop",
            "session_id": session,
            "transcript_path": str(source),
            "cwd": "/Users/example/Projects/neurons",
        },
        project="dendrite",
    )


class _Ingress:
    def __init__(self):
        self.calls = []

    def enqueue_document(self, **kwargs):
        self.calls.append(kwargs)
        return {"status": "queued", "job_id": "job-1"}


def _write_capture(path: Path, provider: str, session: str, *, provenance=True, failure=None) -> None:
    payload = {
        "schema_version": "agent_knowledge_capture_request.v1",
        "provider": provider,
        "session_id": session,
        "request_id": f"req-{provider}-{session}-{path.name}",
        "project": "neurons",
        "source_locator": {"runtime_handle": "/private/source"},
    }
    if provenance:
        payload["project_provenance"] = "payload_cwd"
    if failure:
        payload["last_failure"] = failure
    path.write_text(json.dumps(payload), encoding="utf-8")
    os.chmod(path, 0o600)


def test_multi_spool_drain_uses_one_shared_bounded_budget(tmp_path):
    first_root = tmp_path / "first-spool"
    second_root = tmp_path / "second-spool"
    first = TranscriptCaptureSpool(first_root)
    second = TranscriptCaptureSpool(second_root)
    first.enqueue(_codex_request(tmp_path / "first.jsonl", "session-one"))
    second.enqueue(_codex_request(tmp_path / "second.jsonl", "session-two"))
    ingress = _Ingress()

    report = drain_transcript_spools_once(
        capture_spools=[first, second], ingress=ingress, target_profile="index-transcript-memory", max_items=1,
    )

    assert report["spool_count"] == 2
    assert report["attempted_count"] == 1
    assert report["queued_count"] == 1
    assert len(ingress.calls) == 1
    assert len(report["per_spool"]) == 2
    assert report["per_spool"][0]["label"] == "spool_1"
    assert report["post_attempt_count"] == 1
    assert report["delivery_snapshot_created_count"] == 1
    assert report["delivery_snapshot_resumed_count"] == 0
    assert report["per_spool"][0]["delivery_snapshot_created_count"] == 1
    assert str(first_root) not in json.dumps(report)
    assert str(second_root) not in json.dumps(report)

    second_report = drain_transcript_spools_once(
        capture_spools=[first, second], ingress=ingress, target_profile="index-transcript-memory", max_items=2,
    )
    assert second_report["queued_count"] == 1
    assert len(ingress.calls) == 2


def test_multi_spool_drain_shares_multipart_post_budget(tmp_path):
    first = TranscriptCaptureSpool(tmp_path / "first-spool")
    second = TranscriptCaptureSpool(tmp_path / "second-spool")
    for name, spool in (("first", first), ("second", second)):
        source = tmp_path / f"{name}.jsonl"
        spool.enqueue(_codex_request(
            source, f"session-{name}", content="multipart-body " * (MAX_TRANSCRIPT_BODY_CHARS // 10)
        ))
    ingress = _Ingress()

    report = drain_transcript_spools_once(
        capture_spools=[first, second], ingress=ingress, target_profile="index-transcript-memory",
        max_items=2, max_parts_per_tick=1,
    )

    assert report["post_attempt_count"] == 1
    assert report["delivery_pending_count"] == 1
    assert report["delivery_snapshot_created_count"] == 1
    assert report["delivery_snapshot_resumed_count"] == 0
    assert report["per_spool"][0]["delivery_pending_count"] == 1
    assert report["per_spool"][1] == {"label": "spool_2", "status": "budget_exhausted", "attempted_count": 0}
    assert len(ingress.calls) == 1


def test_multi_spool_drain_continues_when_another_spool_is_locked(tmp_path):
    first_root = tmp_path / "first-spool"
    second_root = tmp_path / "second-spool"
    first = TranscriptCaptureSpool(first_root)
    second = TranscriptCaptureSpool(second_root)
    first.enqueue(_codex_request(tmp_path / "first.jsonl", "session-one"))
    second.enqueue(_codex_request(tmp_path / "second.jsonl", "session-two"))
    ingress = _Ingress()

    with (first.root / ".transcript-drain.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = drain_transcript_spools_once(
            capture_spools=[first, second], ingress=ingress, target_profile="index-transcript-memory", max_items=2,
        )

    assert report["queued_count"] == 1
    assert len(ingress.calls) == 1
    assert report["per_spool"][0]["attempted_count"] == 0
    assert report["per_spool"][1]["queued_count"] == 1


def test_transcript_drain_cli_accepts_extra_spool_and_preserves_single_shape(tmp_path, monkeypatch, capsys):
    first_root = tmp_path / "first-spool"
    second_root = tmp_path / "second-spool"
    TranscriptCaptureSpool(first_root).enqueue(_codex_request(tmp_path / "first.jsonl", "session-one"))
    TranscriptCaptureSpool(second_root).enqueue(_codex_request(tmp_path / "second.jsonl", "session-two"))
    ingress = _Ingress()
    monkeypatch.setattr("dendrite.cli.IngressQueueClient", lambda **kwargs: ingress)

    rc = main([
        "transcript-drain", "--once", "--capture-spool", str(first_root),
        "--extra-spool-dir", str(second_root), "--ingress-url", "http://127.0.0.1:18080", "--max-items", "2",
    ])

    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["spool_count"] == 2
    assert report["queued_count"] == 2

    rc = main([
        "transcript-drain", "--once", "--capture-spool", str(first_root),
        "--ingress-url", "http://127.0.0.1:18080", "--max-items", "1",
    ])
    single = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert "per_spool" not in single


def test_spool_coalesce_rejects_symlinked_coalesced_directory(tmp_path):
    root = tmp_path / "spool"
    pending = root / "pending"
    pending.mkdir(parents=True)
    _write_capture(pending / "one.json", "omp", "session-private-id")
    _write_capture(pending / "two.json", "omp", "session-private-id")
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "coalesced").symlink_to(outside, target_is_directory=True)
    before = stat.S_IMODE(outside.stat().st_mode)

    try:
        coalesce_spool_duplicates(root, apply=True)
    except ValueError as exc:
        assert "symlink" in str(exc)
    else:
        raise AssertionError("symlinked coalesced directory must be rejected")
    assert stat.S_IMODE(outside.stat().st_mode) == before
    assert len(list(pending.glob("*.json"))) == 2


def test_spool_coalesce_prefers_newest_observed_at_over_file_mtime(tmp_path):
    root = tmp_path / "spool"
    pending = root / "pending"
    pending.mkdir(parents=True)
    older = pending / "mtime-newer-but-observed-older.json"
    newer = pending / "mtime-older-but-observed-newer.json"
    for path, observed in ((older, "2026-01-01T00:00:00+00:00"), (newer, "2026-01-02T00:00:00+00:00")):
        _write_capture(path, "omp", "session-private-id")
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["observed_at"] = observed
        path.write_text(json.dumps(payload), encoding="utf-8")
    now = time.time()
    os.utime(older, (now, now))
    os.utime(newer, (now - 100, now - 100))

    report = coalesce_spool_duplicates(root, apply=True)

    assert report["moved_count"] == 1
    assert newer.exists()
    assert not older.exists()


def test_spool_coalesce_dry_run_and_apply_are_non_destructive(tmp_path):
    root = tmp_path / "spool"
    pending = root / "pending"
    pending.mkdir(parents=True)
    session = "session-private-id"
    older = pending / "older.json"
    newest = pending / "newest.json"
    other = pending / "other.json"
    _write_capture(older, "omp", session)
    _write_capture(newest, "omp", session)
    _write_capture(other, "omp", "other-session")
    now = time.time()
    os.utime(older, (now - 20, now - 20))
    os.utime(newest, (now, now))
    older_content = older.read_text(encoding="utf-8")

    dry = coalesce_spool_duplicates(root, apply=False)

    assert dry["mode"] == "dry_run"
    assert dry["mutation_performed"] is False
    assert dry["coalesce_candidate_count"] == 1
    assert not (root / "coalesced").exists()
    assert len(list(pending.glob("*.json"))) == 3
    assert session not in json.dumps(dry)

    applied = coalesce_spool_duplicates(root, apply=True)

    assert applied["mode"] == "apply"
    assert applied["mutation_performed"] is True
    assert applied["moved_count"] == 1
    assert applied["delete_performed"] is False
    assert len(list(pending.glob("*.json"))) == 2
    coalesced = list((root / "coalesced").glob("*.json"))
    assert len(coalesced) == 1
    assert coalesced[0].read_text(encoding="utf-8") == older_content
    assert stat.S_IMODE((root / "coalesced").stat().st_mode) == 0o700
    assert stat.S_IMODE(coalesced[0].stat().st_mode) == 0o600
    assert session not in json.dumps(applied)


def test_transcript_drain_cli_accepts_repeated_spool_dir_without_capture_spool(tmp_path, monkeypatch, capsys):
    first_root = tmp_path / "first-spool"
    second_root = tmp_path / "second-spool"
    TranscriptCaptureSpool(first_root).enqueue(_codex_request(tmp_path / "first.jsonl", "session-one"))
    TranscriptCaptureSpool(second_root).enqueue(_codex_request(tmp_path / "second.jsonl", "session-two"))
    ingress = _Ingress()
    monkeypatch.setattr("dendrite.cli.IngressQueueClient", lambda **kwargs: ingress)

    rc = main([
        "transcript-drain", "--once", "--spool-dir", str(first_root), "--spool-dir", str(second_root),
        "--ingress-url", "http://127.0.0.1:18080", "--max-items", "2",
    ])

    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["spool_count"] == 2
    assert report["queued_count"] == 2


def test_spool_coalesce_cli_outputs_aggregate_only(tmp_path, capsys):
    root = tmp_path / "spool"
    pending = root / "pending"
    pending.mkdir(parents=True)
    session = "session-private-id"
    _write_capture(pending / "one.json", "omp", session)
    _write_capture(pending / "two.json", "omp", session)

    rc = main(["spool-coalesce", "--spool-dir", str(root), "--dry-run"])

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "dry_run"
    assert output["coalesce_candidate_count"] == 1
    serialized = json.dumps(output)
    assert session not in serialized
    assert str(root) not in serialized


def test_hook_doctor_reports_spool_aggregates_and_current_hooks_without_paths(tmp_path):
    root = tmp_path / "spool"
    for state in ("pending", "processing", "quarantine", "acked"):
        (root / state).mkdir(parents=True)
    session = "session-private-id"
    _write_capture(root / "pending" / "pending.json", "omp", session)
    _write_capture(
        root / "quarantine" / "quarantined.json", "devin", session, provenance=False,
        failure={"error_class": "source_parse_failed", "parse_failure_reason": "missing_terminal_assistant"},
    )
    home = tmp_path / "home"
    claude = home / ".claude" / "settings.json"
    claude.parent.mkdir(parents=True)
    claude.write_text(json.dumps({"hooks": {"Stop": [{"command": "dendrite transcript-capture --provider claude --project dendrite --spool <private> --stdin-json --non-fatal"}]}}), encoding="utf-8")

    report = build_hook_doctor_report([root], home=home)

    assert report["status"] == "ok"
    spool = report["spools"][0]
    assert spool["depth_counts"]["pending"] == 1
    assert spool["depth_counts"]["quarantine"] == 1
    assert spool["stale_warning_present"] is False
    assert spool["stale_count"] == 0
    assert spool["project_provenance"]["present_count"] == 1
    assert spool["project_provenance"]["missing_count"] == 1
    assert spool["quarantine"]["error_class_counts"] == {"source_parse_failed": 1}
    assert spool["quarantine"]["parse_failure_reason_counts"] == {"missing_terminal_assistant": 1}
    assert report["provider_hooks"]["claude"]["status"] == "ok"
    assert report["provider_hooks"]["omp"]["status"] == "not_configured"
    assert report["launchagent"] == {"status": "ok", "finding": "launchagent_absent_expected", "candidate_count": 0}
    serialized = json.dumps(report)
    assert str(root) not in serialized
    assert str(home) not in serialized
    assert session not in serialized
    assert "/private/source" not in serialized


def test_hook_doctor_does_not_mutate_spool_or_hook_files(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    capture = root / "pending" / "capture.json"
    _write_capture(capture, "omp", "session-private-id")
    home = tmp_path / "home"
    omp = home / ".omp" / "agent" / "extensions" / "dendrite-capture.ts"
    omp.parent.mkdir(parents=True)
    omp.write_text("dendrite transcript-capture --provider omp --spool x --stdin-json --non-fatal", encoding="utf-8")
    before = {
        path: (path.read_bytes(), path.stat().st_mtime_ns)
        for path in (capture, omp)
    }

    report = build_hook_doctor_report([root], home=home)

    assert report["mutation_performed"] is False
    assert {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in before} == before
    assert not (root / "coalesced").exists()


def test_hook_doctor_detects_project_scoped_devin_hook(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    home = tmp_path / "home"
    project = tmp_path / "project"
    hook = project / ".devin" / "hooks.v1.json"
    hook.parent.mkdir(parents=True)
    hook.write_text(json.dumps({"Stop": [{"hooks": [{"type": "command", "command": "dendrite transcript-capture --provider=devin --project dendrite --spool <private> --stdin-json --non-fatal >/dev/null"}]}]}), encoding="utf-8")

    report = build_hook_doctor_report([root], home=home, project_roots=[project])

    assert report["provider_hooks"]["devin"]["status"] == "ok"
    assert str(project) not in json.dumps(report)


def test_hook_doctor_sanitizes_untrusted_failure_counter_keys(tmp_path):
    root = tmp_path / "spool"
    (root / "quarantine").mkdir(parents=True)
    leak = "private/path/or/session-detail"
    _write_capture(
        root / "quarantine" / "bad.json", "not-a-provider", "session-private-id",
        failure={"error_class": leak, "parse_failure_reason": leak},
    )

    report = build_hook_doctor_report([root], home=tmp_path / "home")

    quarantine = report["spools"][0]["quarantine"]
    assert quarantine["error_class_counts"] == {"invalid": 1}
    assert quarantine["parse_failure_reason_counts"] == {"invalid": 1}
    assert report["spools"][0]["provider_counts"] == {"unsupported": 1}
    assert leak not in json.dumps(report)


def test_hook_doctor_ignores_capture_command_in_json_non_command_fields(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    home = tmp_path / "home"
    claude = home / ".claude" / "settings.json"
    claude.parent.mkdir(parents=True)
    claude.write_text(json.dumps({"notes": "dendrite transcript-capture --provider claude --spool x --stdin-json --non-fatal"}), encoding="utf-8")

    report = build_hook_doctor_report([root], home=home)

    assert report["provider_hooks"]["claude"] == {"status": "not_configured", "finding": "not_configured"}


def test_hook_doctor_treats_provider_config_without_capture_entry_as_not_configured(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    home = tmp_path / "home"
    codex = home / ".codex" / "config.toml"
    codex.parent.mkdir(parents=True)
    codex.write_text('model = "gpt-5"\n', encoding="utf-8")

    report = build_hook_doctor_report([root], home=home)

    assert report["provider_hooks"]["codex"] == {"status": "not_configured", "finding": "not_configured"}


def test_hook_doctor_marks_legacy_hook_degraded_without_exposing_command(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    home = tmp_path / "home"
    omp = home / ".omp" / "agent" / "extensions" / "dendrite-capture.ts"
    omp.parent.mkdir(parents=True)
    secretish = "legacy command with private token shape"
    omp.write_text(f"session-compactor transcript-capture --provider omp // {secretish}", encoding="utf-8")

    report = build_hook_doctor_report([root], home=home)

    assert report["status"] == "degraded"
    assert report["provider_hooks"]["omp"] == {"status": "degraded", "finding": "legacy_or_unmanaged_capture_entry"}
    assert secretish not in json.dumps(report)


def test_hook_doctor_skips_malformed_unrelated_launchagent_plist(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    home = tmp_path / "home"
    agents = home / "Library" / "LaunchAgents"
    agents.mkdir(parents=True)
    (agents / "unrelated.plist").write_text("<plist><dict></dict></plist>junk-after-document", encoding="utf-8")

    report = build_hook_doctor_report([root], home=home)

    assert report["launchagent"] == {"status": "ok", "finding": "launchagent_absent_expected", "candidate_count": 1}


def test_hook_doctor_marks_present_drain_launchagent_degraded(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    home = tmp_path / "home"
    agents = home / "Library" / "LaunchAgents"
    agents.mkdir(parents=True)
    legacy_spool = home / "Library" / "Application Support" / "session-compactor" / "spool"
    command = (
        "dendrite transcript-drain --once --capture-spool <private-current> "
        f"--extra-spool-dir {legacy_spool} --max-items 20"
    )
    (agents / "com.dendrite.transcript-drain.plist").write_text(
        "<plist><string>" + command + "</string></plist>", encoding="utf-8"
    )

    report = build_hook_doctor_report([root], home=home)

    assert report["status"] == "degraded"
    assert report["launchagent"] == {
        "status": "degraded",
        "finding": "deprecated_drain_launchagent_present",
        "candidate_count": 1,
    }


def test_hook_doctor_marks_kickstart_label_hook_and_stale_warning_degraded(tmp_path):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    (root / ".stale-spool-warning.json").write_text(
        json.dumps({"schema_version": "dendrite_stale_spool_warning.v1", "status": "stale_pending_detected", "stale_count": 2}),
        encoding="utf-8",
    )
    home = tmp_path / "home"
    claude = home / ".claude" / "settings.json"
    claude.parent.mkdir(parents=True)
    claude.write_text(
        json.dumps(
            {
                "hooks": {
                    "Stop": [
                        {
                            "command": (
                                "dendrite transcript-capture --provider claude --project dendrite "
                                "--spool <private> --stdin-json --non-fatal --kickstart-label com.dendrite.transcript-drain"
                            )
                        }
                    ]
                }
            }
        ),
        encoding="utf-8",
    )

    report = build_hook_doctor_report([root], home=home)

    assert report["status"] == "degraded"
    assert report["spools"][0]["stale_warning_present"] is True
    assert report["spools"][0]["stale_count"] == 2
    assert report["provider_hooks"]["claude"] == {"status": "degraded", "finding": "legacy_or_unmanaged_capture_entry"}
    codes = {item["code"] for item in report["findings"]}
    assert "stale_spool_warning" in codes
    assert "legacy_or_unmanaged_capture_entry" in codes
    assert str(root) not in json.dumps(report)


def test_quarantine_requeue_recovers_dead_pid_lock_via_shared_drain_lock(tmp_path):
    from dendrite.drain_lock import LOCK_SCHEMA_VERSION
    from dendrite.spool_maintenance import requeue_quarantine

    root = tmp_path / "spool"
    for state in ("pending", "processing", "quarantine", "acked"):
        (root / state).mkdir(parents=True)
    source = tmp_path / "session.jsonl"
    req = _codex_capture_request(source, "dead-lock-session")
    _write_capture(
        root / "quarantine" / "recover.json",
        "codex",
        "dead-lock-session",
        failure={"error_class": "ingress_unreachable"},
    )
    # Replace with valid capture request carrying source_locator
    req["last_failure"] = {"error_class": "ingress_unreachable"}
    (root / "quarantine" / "recover.json").write_text(json.dumps(req), encoding="utf-8")
    lock_path = root / ".transcript-drain.lock"
    lock_path.write_text(
        json.dumps(
            {
                "schema_version": LOCK_SCHEMA_VERSION,
                "pid": 999_999_999,
                "acquired_at": "2026-01-01T00:00:00+00:00",
                "acquired_epoch": 1_700_000_000.0,
                "ttl_seconds": 600.0,
            }
        ),
        encoding="utf-8",
    )
    os.chmod(lock_path, 0o600)

    report = requeue_quarantine(root, apply=True)

    assert report["status"] == "applied"
    assert report["requeued_count"] == 1
    assert report["lock_unavailable"] is False
    assert lock_path.read_bytes() == b""


def _codex_capture_request(source: Path, session: str) -> dict:
    return _codex_request(source, session)


def test_hook_doctor_cli_returns_aggregate_json(tmp_path, monkeypatch, capsys):
    root = tmp_path / "spool"
    (root / "pending").mkdir(parents=True)
    home = tmp_path / "home"
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: home))

    rc = main(["hook-doctor", "--spool-dir", str(root)])

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["schema_version"] == "dendrite_hook_doctor.v1"
    assert output["mutation_performed"] is False
    assert str(root) not in json.dumps(output)
