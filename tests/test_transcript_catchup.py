from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.cli import main
from dendrite.providers.normalize import normalize_provider_capture_request
from dendrite.spool_health import STALE_WARNING_FILENAME


@pytest.fixture(autouse=True)
def _trusted_codex_root(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "sessions").mkdir()


def _codex_request(source: Path, session: str = "catchup-session-1") -> dict:
    source = source.parent / "sessions" / source.name
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text('{"role":"user","content":"hello catchup"}\n', encoding="utf-8")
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
        return {"status": "queued", "job_id": "job-catchup-1"}


def test_catchup_empty_spool_fast_path_skips_spawn_and_network(tmp_path, monkeypatch, capsys) -> None:
    spool = TranscriptCaptureSpool(tmp_path / "spool")

    def fail_popen(*_args, **_kwargs):
        raise AssertionError("Popen must not be called for empty spool")

    def fail_ingress(**_kwargs):
        raise AssertionError("Ingress must not be created for empty spool")

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", fail_popen)
    monkeypatch.setattr("dendrite.cli_handlers.IngressQueueClient", fail_ingress)

    rc = main(["transcript-catchup", "--spool", str(spool.root), "--ingress-url", "http://127.0.0.1:18080"])

    assert rc == 0
    out_text = capsys.readouterr().out
    output = json.loads(out_text)
    assert output["status"] == "idle"
    assert output["drain_triggered"] is False
    assert output["network_used"] is False
    assert str(spool.root) not in out_text
    assert "http://127.0.0.1:18080" not in out_text


def test_catchup_detached_triggers_when_pending_present(tmp_path, monkeypatch, capsys) -> None:
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_codex_request(tmp_path / "s.jsonl"))
    calls = []

    def fake_popen(argv, **kwargs):
        calls.append((list(argv), dict(kwargs)))
        return object()

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", fake_popen)

    rc = main(["transcript-catchup", "--spool", str(spool.root), "--ingress-url", "http://127.0.0.1:18080"])

    assert rc == 0
    out_text = capsys.readouterr().out
    output = json.loads(out_text)
    assert output["status"] == "triggered"
    assert output["pending_count"] == 1
    assert output["drain_triggered"] is True
    assert len(calls) == 1
    assert "transcript-drain" in calls[0][0]
    assert "--once" in calls[0][0]
    assert str(spool.root) not in out_text
    assert "http://127.0.0.1:18080" not in out_text


def test_catchup_uses_dendrite_ingress_url_env_fallback(tmp_path, monkeypatch, capsys) -> None:
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_codex_request(tmp_path / "s.jsonl"))
    calls = []
    monkeypatch.setenv("DENDRITE_INGRESS_URL", "http://127.0.0.1:18080")
    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", lambda argv, **kw: calls.append(list(argv)) or object())

    rc = main(["transcript-catchup", "--spool", str(spool.root)])

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "triggered"
    assert output["drain_triggered"] is True
    assert len(calls) == 1


def test_catchup_sync_mode_drains_pending_and_clears_stale_warning(tmp_path, monkeypatch, capsys) -> None:
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    req_path = spool.enqueue(_codex_request(tmp_path / "s.jsonl"))
    payload = json.loads(req_path.read_text(encoding="utf-8"))
    old_iso = datetime.fromtimestamp(time.time() - 90000.0, tz=timezone.utc).isoformat()
    payload["observed_at"] = old_iso
    req_path.write_text(json.dumps(payload), encoding="utf-8")
    (spool.root / STALE_WARNING_FILENAME).write_text(
        json.dumps({"status": "stale_pending_detected", "stale_count": 1}),
        encoding="utf-8",
    )

    ingress = _Ingress()
    monkeypatch.setattr("dendrite.cli_handlers.IngressQueueClient", lambda **kwargs: ingress)

    rc = main(
        [
            "transcript-catchup",
            "--spool",
            str(spool.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
            "--sync",
        ]
    )

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "queued"
    assert output["queued_count"] == 1
    assert output["stale_spool_warning"] is False
    assert output["stale_spool_count"] == 0
    assert not (spool.root / STALE_WARNING_FILENAME).exists()
    assert spool.depth_counts()["acked"] == 1


def test_catchup_recovers_crash_residual_processing_entry(tmp_path, monkeypatch, capsys) -> None:
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_codex_request(tmp_path / "s.jsonl"))
    spool.claim_next()
    assert spool.depth_counts()["pending"] == 0
    assert spool.depth_counts()["processing"] == 1

    ingress = _Ingress()
    monkeypatch.setattr("dendrite.cli_handlers.IngressQueueClient", lambda **kwargs: ingress)

    rc = main(
        [
            "transcript-catchup",
            "--spool",
            str(spool.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
            "--sync",
        ]
    )

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["recovered_processing_count"] == 1
    assert output["queued_count"] == 1
    assert spool.depth_counts()["acked"] == 1


def test_catchup_dual_spool_triggers_and_drains_when_only_extra_has_pending(tmp_path, monkeypatch, capsys) -> None:
    primary = TranscriptCaptureSpool(tmp_path / "primary-spool")
    extra = TranscriptCaptureSpool(tmp_path / "extra-spool")
    extra.enqueue(_codex_request(tmp_path / "extra.jsonl", "extra-sess"))
    calls = []
    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", lambda argv, **kw: calls.append(list(argv)) or object())

    rc = main(
        [
            "transcript-catchup",
            "--spool",
            str(primary.root),
            "--extra-spool-dir",
            str(extra.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
        ]
    )

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "triggered"
    assert output["spool_count"] == 2
    assert output["pending_count"] == 1
    assert "--extra-spool-dir" in calls[0]

    ingress = _Ingress()
    monkeypatch.setattr("dendrite.cli_handlers.IngressQueueClient", lambda **kwargs: ingress)
    sync_rc = main(
        [
            "transcript-catchup",
            "--spool",
            str(primary.root),
            "--extra-spool-dir",
            str(extra.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
            "--sync",
        ]
    )
    assert sync_rc == 0
    sync_out = json.loads(capsys.readouterr().out)
    assert sync_out["spool_count"] == 2
    assert sync_out["queued_count"] == 1
    assert extra.depth_counts()["acked"] == 1


def test_catchup_requires_ingress_url_without_default_when_non_empty(tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.delenv("DENDRITE_INGRESS_URL", raising=False)
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_codex_request(tmp_path / "s.jsonl"))

    rc_strict = main(["transcript-catchup", "--spool", str(spool.root)])
    assert rc_strict == 2
    out_strict = json.loads(capsys.readouterr().out)
    assert out_strict["error_class"] == "ingress_url_required"
    assert out_strict["drain_triggered"] is False

    rc_non_fatal = main(["transcript-catchup", "--spool", str(spool.root), "--non-fatal"])
    assert rc_non_fatal == 0
    out_nf = json.loads(capsys.readouterr().out)
    assert out_nf["error_class"] == "ingress_url_required"


def test_catchup_ignores_empty_or_unreadable_stdin_without_failing(tmp_path, monkeypatch, capsys) -> None:
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    monkeypatch.setattr("sys.stdin", None)

    rc = main(["transcript-catchup", "--spool", str(spool.root)])

    assert rc == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "idle"
