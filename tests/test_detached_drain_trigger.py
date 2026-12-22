from __future__ import annotations

import subprocess
import sys

import pytest

from dendrite.drain_trigger import (
    DEFAULT_DRAIN_MAX_ITEMS,
    DEFAULT_DRAIN_TIMEOUT_SECONDS,
    DEFAULT_LOCK_TTL_SECONDS,
    DEFAULT_STALE_WARNING_SECONDS,
    DEFAULT_TARGET_PROFILE,
    build_drain_once_argv,
    spawn_detached_drain,
    validate_ingress_url,
)

INGRESS = "http://127.0.0.1:18080"


def _value_after(argv: list[str], flag: str) -> str:
    assert flag in argv
    return argv[argv.index(flag) + 1]


def _values_after(argv: list[str], flag: str) -> list[str]:
    return [argv[i + 1] for i, tok in enumerate(argv) if tok == flag]


# --- defaults ---


def test_default_constants() -> None:
    assert DEFAULT_TARGET_PROFILE == "index-transcript-memory"
    assert DEFAULT_DRAIN_MAX_ITEMS == 20
    assert DEFAULT_DRAIN_TIMEOUT_SECONDS == 10.0
    assert DEFAULT_LOCK_TTL_SECONDS == 600.0
    assert DEFAULT_STALE_WARNING_SECONDS == 86400.0


# --- validate_ingress_url ---


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("http://127.0.0.1:18080", "http://127.0.0.1:18080"),
        ("http://127.0.0.1:18080/", "http://127.0.0.1:18080"),
        ("https://example.test/ingress/", "https://example.test/ingress"),
        ("  http://127.0.0.1:18080/  ", "http://127.0.0.1:18080"),
        ("http://127.0.0.1:18080///", "http://127.0.0.1:18080"),
    ],
)
def test_validate_ingress_url_normalizes(raw: str, expected: str) -> None:
    assert validate_ingress_url(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "   ",
        "ftp://127.0.0.1:18080",
        "127.0.0.1:18080",
        "http://",
        "http:///path",
        "https://",
        "http://u:p@127.0.0.1:18080",
        "http://user@host",
        "https://user:pass@example.test/ingress",
    ],
)
def test_validate_ingress_url_rejects(raw: str) -> None:
    with pytest.raises(ValueError):
        validate_ingress_url(raw)


# --- build_drain_once_argv ---


def test_build_argv_shape_and_defaults(tmp_path) -> None:
    spool = tmp_path / "spool"
    argv = build_drain_once_argv(capture_spool=spool, ingress_url=INGRESS + "/")

    assert argv[:5] == [sys.executable, "-m", "dendrite", "transcript-drain", "--once"]
    assert _value_after(argv, "--capture-spool") == str(spool)
    assert _values_after(argv, "--extra-spool-dir") == []
    assert _value_after(argv, "--ingress-url") == INGRESS
    assert _value_after(argv, "--target-profile") == "index-transcript-memory"
    assert _value_after(argv, "--max-items") == "20"
    assert _value_after(argv, "--timeout-seconds") == "10.0"
    assert _value_after(argv, "--lock-ttl-seconds") == "600.0"
    assert _value_after(argv, "--stale-warning-seconds") == "86400.0"


def test_build_argv_extra_spool_dirs_dedup_and_skip(tmp_path) -> None:
    spool = tmp_path / "spool"
    extra_a = tmp_path / "extra-a"
    extra_b = tmp_path / "extra-b"
    argv = build_drain_once_argv(
        capture_spool=spool,
        ingress_url=INGRESS,
        extra_spool_dirs=[extra_a, str(extra_b), extra_a, str(spool), "", "   ", extra_b],
    )

    assert _values_after(argv, "--extra-spool-dir") == [str(extra_a), str(extra_b)]
    # extra dirs appear before --ingress-url
    assert argv.index("--extra-spool-dir") < argv.index("--ingress-url")


def test_build_argv_custom_values(tmp_path) -> None:
    argv = build_drain_once_argv(
        capture_spool=str(tmp_path / "s"),
        ingress_url="https://example.test/ingress/",
        target_profile="custom-profile",
        max_items=5,
        timeout_seconds=2.5,
        lock_ttl_seconds=60,
        stale_warning_seconds=0,
    )
    assert _value_after(argv, "--ingress-url") == "https://example.test/ingress"
    assert _value_after(argv, "--target-profile") == "custom-profile"
    assert _value_after(argv, "--max-items") == "5"
    assert _value_after(argv, "--timeout-seconds") == "2.5"
    assert _value_after(argv, "--lock-ttl-seconds") == "60.0"
    assert _value_after(argv, "--stale-warning-seconds") == "0.0"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"capture_spool": ""},
        {"capture_spool": "   "},
        {"target_profile": ""},
        {"target_profile": "   "},
        {"max_items": 0},
        {"max_items": -1},
        {"max_items": True},
        {"timeout_seconds": 0},
        {"timeout_seconds": -1.0},
        {"timeout_seconds": True},
        {"lock_ttl_seconds": 0},
        {"lock_ttl_seconds": -5.0},
        {"lock_ttl_seconds": False},
        {"stale_warning_seconds": -1.0},
        {"stale_warning_seconds": -0.1},
        {"stale_warning_seconds": True},
    ],
)
def test_build_argv_rejects_invalid_args(tmp_path, kwargs) -> None:
    base = {"capture_spool": tmp_path / "spool", "ingress_url": INGRESS}
    base.update(kwargs)
    with pytest.raises(ValueError):
        build_drain_once_argv(**base)


@pytest.mark.parametrize(
    "url",
    ["", "ftp://127.0.0.1:18080", "http://u:p@127.0.0.1:18080", "http://user@host"],
)
def test_build_argv_rejects_invalid_url(tmp_path, url) -> None:
    with pytest.raises(ValueError):
        build_drain_once_argv(capture_spool=tmp_path / "spool", ingress_url=url)


# --- spawn_detached_drain ---


def test_spawn_detached_drain_enforces_detached_popen_args(tmp_path, monkeypatch) -> None:
    calls: list[tuple[list[str], dict]] = []

    def fake_popen(argv, **kwargs):
        calls.append((list(argv), dict(kwargs)))
        return object()

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", fake_popen)

    result = spawn_detached_drain(
        capture_spool=tmp_path / "spool",
        ingress_url=INGRESS,
        extra_spool_dirs=[tmp_path / "extra"],
    )

    assert result is True
    assert len(calls) == 1
    argv, kwargs = calls[0]
    assert argv[:5] == [sys.executable, "-m", "dendrite", "transcript-drain", "--once"]
    assert kwargs["stdin"] == subprocess.DEVNULL
    assert kwargs["stdout"] == subprocess.DEVNULL
    assert kwargs["stderr"] == subprocess.DEVNULL
    assert kwargs["start_new_session"] is True
    assert kwargs["close_fds"] is True


@pytest.mark.parametrize(
    "url",
    [
        "",
        "   ",
        "http://u:p@127.0.0.1:18080",
        "http://user@host",
        "ftp://127.0.0.1:18080",
    ],
)
def test_spawn_detached_drain_invalid_url_returns_false_without_popen(
    tmp_path, monkeypatch, url
) -> None:
    calls: list[list[str]] = []

    def fake_popen(argv, **kwargs):
        calls.append(list(argv))
        return object()

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", fake_popen)

    assert spawn_detached_drain(capture_spool=tmp_path / "spool", ingress_url=url) is False
    assert calls == []


def test_spawn_detached_drain_popen_oserror_returns_false(tmp_path, monkeypatch) -> None:
    def failing_popen(argv, **kwargs):
        raise OSError("spawn failed")

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", failing_popen)

    assert (
        spawn_detached_drain(capture_spool=tmp_path / "spool", ingress_url=INGRESS) is False
    )


def test_spawn_detached_drain_invalid_args_return_false(tmp_path, monkeypatch) -> None:
    def fake_popen(argv, **kwargs):  # pragma: no cover - must not be called
        raise AssertionError("Popen must not be called for invalid args")

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", fake_popen)

    assert (
        spawn_detached_drain(capture_spool="", ingress_url=INGRESS) is False
    )
    assert (
        spawn_detached_drain(
            capture_spool=tmp_path / "spool", ingress_url=INGRESS, max_items=0
        )
        is False
    )


def test_cli_transcript_capture_detached_drain_options_and_skips(tmp_path, monkeypatch, capsys) -> None:
    import io
    import json
    from dendrite.cli import main

    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    transcript = tmp_path / "sessions/session.jsonl"
    transcript.parent.mkdir()
    transcript.write_text('{"role":"user","content":"hi"}\n', encoding="utf-8")
    payload = {
        "hook_event_name": "Stop",
        "session_id": "sess-detached-cli",
        "transcript_path": str(transcript),
        "cwd": "/Users/example/Projects/neurons",
    }

    calls: list[tuple[list[str], dict]] = []

    def fake_popen(argv, **kwargs):
        calls.append((list(argv), dict(kwargs)))
        return object()

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", fake_popen)

    # 1. Explicit --ingress-url triggers detached drain
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    rc = main(
        [
            "transcript-capture",
            "--provider",
            "codex",
            "--project",
            "neurons",
            "--spool",
            str(tmp_path / "spool-1"),
            "--stdin-json",
            "--ingress-url",
            INGRESS,
        ]
    )
    assert rc == 0
    out1 = json.loads(capsys.readouterr().out)
    assert out1["status"] == "spooled"
    assert out1["drain_triggered"] is True
    assert len(calls) == 1
    assert calls[0][0][:5] == [sys.executable, "-m", "dendrite", "transcript-drain", "--once"]
    assert calls[0][1]["start_new_session"] is True
    assert calls[0][1]["close_fds"] is True

    # 2. DENDRITE_INGRESS_URL fallback + --kickstart-label SUPPRESS no-op
    calls.clear()
    monkeypatch.setenv("DENDRITE_INGRESS_URL", INGRESS)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    rc = main(
        [
            "transcript-capture",
            "--provider",
            "codex",
            "--project",
            "neurons",
            "--spool",
            str(tmp_path / "spool-2"),
            "--stdin-json",
            "--kickstart-label",
            "legacy.label",
        ]
    )
    assert rc == 0
    out2 = json.loads(capsys.readouterr().out)
    assert out2["status"] == "spooled"
    assert out2["drain_triggered"] is True
    assert len(calls) == 1

    # 3. --no-drain suppresses detached drain even with env var
    calls.clear()
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    rc = main(
        [
            "transcript-capture",
            "--provider",
            "codex",
            "--project",
            "neurons",
            "--spool",
            str(tmp_path / "spool-3"),
            "--stdin-json",
            "--no-drain",
        ]
    )
    assert rc == 0
    out3 = json.loads(capsys.readouterr().out)
    assert out3["drain_triggered"] is False
    assert calls == []

    # 4. Credential URL rejected without breaking spooling
    monkeypatch.delenv("DENDRITE_INGRESS_URL", raising=False)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    rc = main(
        [
            "transcript-capture",
            "--provider",
            "codex",
            "--project",
            "neurons",
            "--spool",
            str(tmp_path / "spool-4"),
            "--stdin-json",
            "--ingress-url",
            "http://user:pass@127.0.0.1:18080",
        ]
    )
    assert rc == 0
    out4 = json.loads(capsys.readouterr().out)
    assert out4["status"] == "spooled"
    assert out4["drain_triggered"] is False
    assert calls == []

    # 5. Popen OSError stays non-fatal
    def fail_popen(argv, **kwargs):
        raise OSError("spawn error")

    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", fail_popen)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(payload)))
    rc = main(
        [
            "transcript-capture",
            "--provider",
            "codex",
            "--project",
            "neurons",
            "--spool",
            str(tmp_path / "spool-5"),
            "--stdin-json",
            "--ingress-url",
            INGRESS,
        ]
    )
    assert rc == 0
    out5 = json.loads(capsys.readouterr().out)
    assert out5["status"] == "spooled"
    assert out5["drain_triggered"] is False

    # 6. Skip branches do not trigger drain
    skip_calls: list = []
    monkeypatch.setattr("dendrite.drain_trigger.subprocess.Popen", lambda a, **k: skip_calls.append(a) or object())
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({"hook_event_name": "Stop", "session_id": "s-nowsp", "transcript_path": str(transcript)})))
    assert main(["transcript-capture", "--provider", "codex", "--project", "neurons", "--spool", str(tmp_path / "spool-6"), "--stdin-json", "--require-workspace-path", "--ingress-url", INGRESS]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "skipped_no_workspace_path"
    assert skip_calls == []

    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({"hook_event_name": "Stop", "session_id": "s-noloc", "cwd": "/Users/example/Projects/neurons"})))
    assert main(["transcript-capture", "--provider", "codex", "--project", "neurons", "--spool", str(tmp_path / "spool-7"), "--stdin-json", "--ingress-url", INGRESS]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "skipped_no_source_locator"
    assert skip_calls == []
