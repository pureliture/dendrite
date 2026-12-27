from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from dendrite.providers.hook_plan import build_provider_hook_plan
from dendrite.providers.registry import supported_names
from dendrite.raw_dispatcher import (
    build_capture_dispatch_plan,
    main,
    run_capture_dispatch,
)

SECRET_BODY = "RAW-SECRET-BODY-marker-0123456789"
SESSION_ID = "session-secret-id-12345"
PRIVATE_SPOOL_FILE = "/private/tmp/secret-spool/request.json"

@pytest.fixture(autouse=True)
def _dispatcher_argv0_without_directory(monkeypatch):
    # Sibling resolution keys off sys.argv[0]; pin it to a bare name so the
    # bare-name assertions stay hermetic wherever pytest itself lives.
    # Sibling tests below override argv[0] with a temp bin directory.
    monkeypatch.setattr(sys, "argv", ["pytest"])


def _collect_argvs(node, *, key="planned_argv"):
    found = []
    if isinstance(node, dict):
        for name, value in node.items():
            if name == key and isinstance(value, list) and value and all(
                isinstance(part, str) for part in value
            ):
                found.append(value)
            found.extend(_collect_argvs(value, key=key))
    elif isinstance(node, list):
        for item in node:
            found.extend(_collect_argvs(item, key=key))
    return found


# --- (1) hook plan boundary: redacted-only, no raw/dispatch command anywhere ---


@pytest.mark.parametrize("provider", list(supported_names()))
@pytest.mark.parametrize("action", ["install", "uninstall"])
def test_hook_plan_output_contains_no_raw_command(provider, action):
    plan = build_provider_hook_plan(
        provider=provider,
        action=action,
        project="<project>",
        capture_spool="<private-transcript-capture-spool>",
        ingress_url="<approved-ingress-url>",
    )
    serialized = json.dumps(plan, sort_keys=True).lower()
    for forbidden in (
        "raw-archive-capture",
        "raw-archive-drain",
        "raw-archive",
        "raw_archive",
        "capture-dispatch",
        "raw_dispatcher",
    ):
        assert forbidden not in serialized

    # Every planned argv anywhere (top-level, session_start_catchup,
    # provider_config managed_entry hooks) is a transcript lane command.
    argvs = _collect_argvs(plan)
    # managed_entry hooks nest argv inside a shell-joined command string;
    # the serialized check above covers those, list argvs are checked here.
    for argv in argvs:
        assert argv[1] in {"transcript-capture", "transcript-catchup"}
    if plan.get("planned_argv"):
        assert plan["planned_argv"][1] == "transcript-capture"
    catchup = plan.get("session_start_catchup") or {}
    if catchup.get("planned_argv"):
        assert catchup["planned_argv"][1] == "transcript-catchup"


def test_hook_plan_managed_entry_command_is_transcript_only():
    plan = build_provider_hook_plan(
        provider="opencode",
        action="install",
        project="<project>",
        capture_spool="<private-transcript-capture-spool>",
        ingress_url="<approved-ingress-url>",
    )
    entry = (plan.get("provider_config") or {}).get("managed_entry") or {}
    serialized = json.dumps(entry, sort_keys=True).lower()
    assert "raw" not in serialized
    assert "capture-dispatch" not in serialized
    for hook in entry.get("hooks") or []:
        assert "transcript-capture" in hook.get("command", "")


# --- (2) dispatcher plans and calls both captures ------------------------------


def _payload(**overrides):
    payload = {
        "provider": "claude",
        "session_id": SESSION_ID,
        "transcript_path": "/Users/test/.claude/projects/demo/session.jsonl",
        "cwd": "/Users/test/demo",
    }
    payload.update(overrides)
    return payload


def _plan(payload=None, **overrides):
    kwargs = {
        "project": "demo",
        "transcript_spool": "/tmp/transcript-spool",
        "raw_spool": "/tmp/raw-spool",
        "ingress_url": "http://127.0.0.1:18080",
        "allowed_roots": ["/Users/test/.claude"],
    }
    kwargs.update(overrides)
    return build_capture_dispatch_plan(payload or _payload(), **kwargs)


class _FakeRunner:
    def __init__(self, transcript_status="spooled", raw_status="spooled"):
        self.calls = []
        self.transcript_status = transcript_status
        self.raw_status = raw_status

    def __call__(self, argv, *, input_bytes, timeout_seconds):
        self.calls.append((list(argv), input_bytes))
        if "transcript-capture" in argv:
            body = {
                "schema_version": "dendrite_transcript_capture_result.v1",
                "status": self.transcript_status,
                "provider": "claude",
                "project": "demo",
                "event_type": "Stop",
                "source_locator_hash": "a" * 64,
                "spool_file": PRIVATE_SPOOL_FILE,
                "drain_triggered": True,
            }
            rc = 0 if self.transcript_status != "capture_error" else 1
        else:
            body = {
                "status": self.raw_status,
                "provider": "claude",
                "source_locator_hash": "b" * 64,
                "session_id_hash": "c" * 64,
                "entry_name": "entry.json",
            }
            rc = 0 if self.raw_status != "error" else 1
        return subprocess.CompletedProcess(
            argv, rc, stdout=(json.dumps(body) + "\n").encode(), stderr=b""
        )


def test_dispatch_plan_calls_both_captures_locator_only():
    plan = _plan()
    assert plan["source_read"] is False
    assert [call["name"] for call in plan["calls"]] == [
        "transcript-capture",
        "raw-archive-capture",
    ]
    transcript_argv, raw_argv = (call["argv"] for call in plan["calls"])
    assert transcript_argv[:2] == ["dendrite", "transcript-capture"]
    assert "--provider" in transcript_argv and "claude" in transcript_argv
    assert "--project" in transcript_argv and "demo" in transcript_argv
    assert "--spool" in transcript_argv and "/tmp/transcript-spool" in transcript_argv
    assert "--stdin-json" in transcript_argv and "--non-fatal" in transcript_argv
    assert "--ingress-url" in transcript_argv

    assert raw_argv[0] == "raw-archive-capture"
    assert "--spool" in raw_argv and "/tmp/raw-spool" in raw_argv
    assert "--stdin-json" in raw_argv and "--non-fatal" in raw_argv
    assert "--allowed-root" in raw_argv and "/Users/test/.claude" in raw_argv
    # Provider override wins over payload; project omitted for hermes path
    # stays the child's concern, but provider resolution is dispatcher-side.
    assert _plan(provider="gemini")["provider"] == "gemini"


def test_dispatch_run_calls_both_and_surfaces_only_safe_fields():
    payload_bytes = json.dumps(_payload()).encode()
    runner = _FakeRunner()
    report = run_capture_dispatch(payload_bytes, _plan(), runner=runner)

    assert [argv for argv, _ in runner.calls]
    assert len(runner.calls) == 2
    # Same original payload bytes forwarded unchanged to each lane.
    assert all(sent == payload_bytes for _, sent in runner.calls)
    assert "transcript-capture" in runner.calls[0][0]
    assert "raw-archive-capture" in runner.calls[1][0]

    assert report["status"] == "ok"
    assert [call["status"] for call in report["calls"]] == ["spooled", "spooled"]
    serialized = json.dumps(report)
    assert SECRET_BODY not in serialized
    assert SESSION_ID not in serialized
    assert PRIVATE_SPOOL_FILE not in serialized
    assert "session.jsonl" not in serialized


def test_dispatch_partial_failure_still_calls_both_lanes():
    runner = _FakeRunner(transcript_status="capture_error")
    report = run_capture_dispatch(
        json.dumps(_payload()).encode(), _plan(), runner=runner
    )
    assert len(runner.calls) == 2
    assert report["status"] == "partial"
    assert report["calls"][0]["status"] == "capture_error"
    assert report["calls"][1]["status"] == "spooled"


@pytest.mark.parametrize(
    ("stdout", "returncode", "dispatch_status", "child_status"),
    [
        (b'{"status":"skipped_event"}', 0, "ok", "skipped_event"),
        (b'{"status":"skipped_event"}', 1, "error", "skipped_event"),
        (b"", 0, "ok", "ok"),
        (b"", 1, "error", "error"),
        (b'{"status":"capture_error"}', 0, "error", "capture_error"),
    ],
)
def test_dispatch_child_status_and_exit_code(stdout, returncode, dispatch_status, child_status):
    def runner(argv, **kwargs):
        return subprocess.CompletedProcess(argv, returncode, stdout=stdout)

    report = run_capture_dispatch(json.dumps(_payload()).encode(), _plan(), runner=runner)
    assert report["status"] == dispatch_status
    assert [call["status"] for call in report["calls"]] == [child_status, child_status]


def test_dispatch_never_opens_source_file(tmp_path):
    # A FIFO blocks on open-for-read until a writer appears; if the
    # dispatcher tried to read the payload's source it would hang here.
    fifo = tmp_path / "source.jsonl"
    os.mkfifo(fifo)
    payload = _payload(transcript_path=str(fifo))
    runner = _FakeRunner()
    report = run_capture_dispatch(
        json.dumps(payload).encode(), _plan(), runner=runner, timeout_seconds=5.0
    )
    assert report["status"] == "ok"
    assert len(runner.calls) == 2


def test_dispatch_main_dry_run_calls_neither(capsys):
    runner = _FakeRunner()
    rc = main(
        [
            "--project", "demo",
            "--transcript-spool", "/tmp/transcript-spool",
            "--raw-spool", "/tmp/raw-spool",
            "--dry-run",
        ],
        stdin_bytes=json.dumps(_payload()).encode(),
        runner=runner,
    )
    assert rc == 0
    assert runner.calls == []
    out = json.loads(capsys.readouterr().out)
    assert [call["name"] for call in out["calls"]] == [
        "transcript-capture",
        "raw-archive-capture",
    ]


def test_dispatch_main_strict_exit_code_on_partial(capsys):
    runner = _FakeRunner(raw_status="error")
    rc = main(
        [
            "--project", "demo",
            "--transcript-spool", "/tmp/transcript-spool",
            "--raw-spool", "/tmp/raw-spool",
            "--strict",
        ],
        stdin_bytes=json.dumps(_payload()).encode(),
        runner=runner,
    )
    assert rc == 1
    assert len(runner.calls) == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "partial"
    assert SESSION_ID not in json.dumps(out)


def test_dispatch_main_invalid_payload_calls_neither_and_leaks_nothing(capsys):
    runner = _FakeRunner()
    rc = main(
        ["--transcript-spool", "/tmp/t", "--raw-spool", "/tmp/r"],
        stdin_bytes=b"not json " + SESSION_ID.encode(),
        runner=runner,
    )
    assert rc == 2
    assert runner.calls == []
    out = capsys.readouterr().out
    assert json.loads(out)["error_class"] == "invalid_payload_json"
    assert SESSION_ID not in out
    assert SECRET_BODY not in out


def test_dispatch_main_missing_provider_calls_neither(capsys):
    runner = _FakeRunner()
    payload = _payload()
    del payload["provider"]
    rc = main(
        ["--transcript-spool", "/tmp/t", "--raw-spool", "/tmp/r"],
        stdin_bytes=json.dumps(payload).encode(),
        runner=runner,
    )
    assert rc == 2
    assert runner.calls == []
    assert json.loads(capsys.readouterr().out)["error_class"] == "provider_required"


# --- (3) raw drain trigger: ingress-gated, opt-out, hook-safe ----------------


class _FakeSpawner:
    def __init__(self, result=True, raises=False):
        self.calls = []
        self.result = result
        self.raises = raises

    def __call__(self, argv):
        self.calls.append(list(argv))
        if self.raises:
            raise OSError("spawn failed")
        return self.result


def _main_argv(*extra):
    return [
        "--project", "demo",
        "--transcript-spool", "/tmp/transcript-spool",
        "--raw-spool", "/tmp/raw-spool",
        *extra,
    ]


def test_dispatch_plan_includes_raw_drain_when_ingress_given():
    plan = _plan(machine_id="machine-1", credential_file="/tmp/cred.json", credential_backend="keychain")
    drain = plan["raw_drain"]
    assert drain["name"] == "raw-archive-drain"
    argv = drain["argv"]
    assert argv[0] == "raw-archive-drain"
    assert "--once" in argv
    assert "--spool" in argv and "/tmp/raw-spool" in argv
    assert "--ingress-url" in argv and "http://127.0.0.1:18080" in argv
    assert "--provider" in argv and argv[argv.index("--provider") + 1] == "claude"
    assert "--credential-file" in argv and "/tmp/cred.json" in argv
    assert "--credential-backend" in argv and "keychain" in argv
    assert "--machine-id" in argv and "machine-1" in argv
    assert "--allowed-root" in argv and "/Users/test/.claude" in argv
    # Capture calls stay exactly the two lanes.
    assert [call["name"] for call in plan["calls"]] == ["transcript-capture", "raw-archive-capture"]


def test_dispatch_plan_forwards_credential_to_raw_capture_without_machine_id():
    plan = _plan(machine_id="", credential_file="/tmp/cred.json", credential_backend="keychain")
    raw_argv = plan["calls"][1]["argv"]
    assert raw_argv[0] == "raw-archive-capture"
    assert "--credential-file" in raw_argv and "/tmp/cred.json" in raw_argv
    assert "--credential-backend" in raw_argv and "keychain" in raw_argv
    assert "--machine-id" not in raw_argv


def test_dispatch_main_spawns_raw_drain_with_ingress(capsys):
    runner, spawner = _FakeRunner(), _FakeSpawner()
    rc = main(
        _main_argv("--ingress-url", "http://127.0.0.1:18080", "--machine-id", "machine-1"),
        stdin_bytes=json.dumps(_payload()).encode(),
        runner=runner,
        drain_spawner=spawner,
    )
    assert rc == 0
    assert len(runner.calls) == 2
    assert len(spawner.calls) == 1
    argv = spawner.calls[0]
    assert argv[0] == "raw-archive-drain" and "--once" in argv
    assert "--spool" in argv and "/tmp/raw-spool" in argv
    assert "--provider" in argv and argv[argv.index("--provider") + 1] == "claude"
    assert "--machine-id" in argv and "machine-1" in argv
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "ok"
    assert out["raw_drain_triggered"] is True
    # No spool path / credential / session leak in the result report.
    serialized = json.dumps(out)
    assert "/tmp/raw-spool" not in serialized
    assert SESSION_ID not in serialized


def test_dispatch_main_no_ingress_spawns_no_raw_drain(capsys):
    runner, spawner = _FakeRunner(), _FakeSpawner()
    rc = main(
        _main_argv(),
        stdin_bytes=json.dumps(_payload()).encode(),
        runner=runner,
        drain_spawner=spawner,
    )
    assert rc == 0
    assert spawner.calls == []
    out = json.loads(capsys.readouterr().out)
    assert out["raw_drain_triggered"] is False
    assert _plan(ingress_url="")["raw_drain"] is None


def test_dispatch_main_no_raw_drain_opt_out(capsys):
    runner, spawner = _FakeRunner(), _FakeSpawner()
    rc = main(
        _main_argv("--ingress-url", "http://127.0.0.1:18080", "--no-raw-drain"),
        stdin_bytes=json.dumps(_payload()).encode(),
        runner=runner,
        drain_spawner=spawner,
    )
    assert rc == 0
    assert spawner.calls == []
    out = json.loads(capsys.readouterr().out)
    assert out["raw_drain_triggered"] is False
    assert _plan(no_raw_drain=True)["raw_drain"] is None


@pytest.mark.parametrize("spawner", [_FakeSpawner(result=False), _FakeSpawner(raises=True)])
def test_dispatch_main_raw_drain_failure_never_blocks_capture(capsys, spawner):
    runner = _FakeRunner()
    rc = main(
        _main_argv("--ingress-url", "http://127.0.0.1:18080", "--strict"),
        stdin_bytes=json.dumps(_payload()).encode(),
        runner=runner,
        drain_spawner=spawner,
    )
    # Hook-safe: drain spawn failure flips only the flag; even --strict
    # exit/status still reflects capture outcomes only.
    assert rc == 0
    assert len(runner.calls) == 2
    assert len(spawner.calls) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "ok"
    assert out["raw_drain_triggered"] is False

# --- (4) sibling resolution: bare names only, explicit paths verbatim -------


def _make_bin_dir(parent, *names):
    bin_dir = parent / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    for name in names:
        (bin_dir / name).touch()
    return bin_dir


def test_dispatch_bare_names_resolve_to_dispatcher_siblings(tmp_path, monkeypatch):
    bin_dir = _make_bin_dir(
        tmp_path,
        "dendrite-capture-dispatch",
        "dendrite",
        "raw-archive-capture",
        "raw-archive-drain",
    )
    monkeypatch.setattr(sys, "argv", [str(bin_dir / "dendrite-capture-dispatch")])
    # Hook environment: PATH carries no venv bin, so resolution must come
    # from the sibling files alone, never from PATH lookup.
    monkeypatch.setenv("PATH", str(tmp_path / "no-venv-bin"))
    runner, spawner = _FakeRunner(), _FakeSpawner()
    rc = main(
        _main_argv("--ingress-url", "http://127.0.0.1:18080"),
        stdin_bytes=json.dumps(_payload()).encode(),
        runner=runner,
        drain_spawner=spawner,
    )
    assert rc == 0
    assert [argv[0] for argv, _ in runner.calls] == [
        str(bin_dir / "dendrite"),
        str(bin_dir / "raw-archive-capture"),
    ]
    assert spawner.calls[0][0] == str(bin_dir / "raw-archive-drain")
    assert _plan()["source_read"] is False


def test_dispatch_bare_names_resolve_next_to_dendrite_command(tmp_path):
    bin_dir = _make_bin_dir(tmp_path, "dendrite", "raw-archive-capture", "raw-archive-drain")
    plan = _plan(dendrite_command=str(bin_dir / "dendrite"))
    transcript_argv, raw_argv = (call["argv"] for call in plan["calls"])
    assert transcript_argv[0] == str(bin_dir / "dendrite")
    assert raw_argv[0] == str(bin_dir / "raw-archive-capture")
    assert plan["raw_drain"]["argv"][0] == str(bin_dir / "raw-archive-drain")


def test_dispatch_dendrite_command_dir_wins_over_dispatcher_dir(tmp_path, monkeypatch):
    dispatcher_dir = _make_bin_dir(
        tmp_path / "dispatcher", "dendrite-capture-dispatch", "raw-archive-capture", "raw-archive-drain"
    )
    dendrite_dir = _make_bin_dir(
        tmp_path / "venv", "dendrite", "raw-archive-capture", "raw-archive-drain"
    )
    monkeypatch.setattr(sys, "argv", [str(dispatcher_dir / "dendrite-capture-dispatch")])
    plan = _plan(dendrite_command=str(dendrite_dir / "dendrite"))
    _, raw_argv = (call["argv"] for call in plan["calls"])
    assert raw_argv[0] == str(dendrite_dir / "raw-archive-capture")
    assert plan["raw_drain"]["argv"][0] == str(dendrite_dir / "raw-archive-drain")


def test_dispatch_explicit_absolute_commands_are_respected(tmp_path, monkeypatch):
    bin_dir = _make_bin_dir(
        tmp_path,
        "dendrite-capture-dispatch",
        "dendrite",
        "raw-archive-capture",
        "raw-archive-drain",
    )
    monkeypatch.setattr(sys, "argv", [str(bin_dir / "dendrite-capture-dispatch")])
    plan = _plan(
        dendrite_command="/opt/custom/dendrite",
        raw_capture_command="/opt/custom/raw-archive-capture",
        raw_drain_command="/opt/custom/raw-archive-drain",
    )
    transcript_argv, raw_argv = (call["argv"] for call in plan["calls"])
    assert transcript_argv[0] == "/opt/custom/dendrite"
    assert raw_argv[0] == "/opt/custom/raw-archive-capture"
    assert plan["raw_drain"]["argv"][0] == "/opt/custom/raw-archive-drain"


def test_dispatch_missing_siblings_fall_back_to_bare(tmp_path, monkeypatch):
    bin_dir = _make_bin_dir(tmp_path, "dendrite-capture-dispatch")
    # A directory with the child's name is not a launchable file.
    (bin_dir / "raw-archive-capture").mkdir()
    monkeypatch.setattr(sys, "argv", [str(bin_dir / "dendrite-capture-dispatch")])
    explicit = str(tmp_path / "venv" / "bin" / "dendrite")
    plan = _plan(dendrite_command=explicit)
    transcript_argv, raw_argv = (call["argv"] for call in plan["calls"])
    assert transcript_argv[0] == explicit
    assert raw_argv[0] == "raw-archive-capture"
    assert plan["raw_drain"]["argv"][0] == "raw-archive-drain"
    # Bare dendrite-command with no sibling anywhere keeps the old behavior.
    bare_plan = _plan()
    bare_transcript_argv, bare_raw_argv = (call["argv"] for call in bare_plan["calls"])
    assert bare_transcript_argv[0] == "dendrite"
    assert bare_raw_argv[0] == "raw-archive-capture"
    assert bare_plan["raw_drain"]["argv"][0] == "raw-archive-drain"


def test_dispatch_plan_forwards_only_valid_provider_runtime_token():
    plan = _plan(provider_runtime="devin_acp")
    raw_argv = next(call["argv"] for call in plan["calls"] if call["name"] == "raw-archive-capture")
    assert "--provider-runtime" in raw_argv
    assert raw_argv[raw_argv.index("--provider-runtime") + 1] == "devin_acp"

    plan = _plan(provider_runtime="not-a-runtime")
    raw_argv = next(call["argv"] for call in plan["calls"] if call["name"] == "raw-archive-capture")
    assert "--provider-runtime" not in raw_argv
    assert "not-a-runtime" not in raw_argv
