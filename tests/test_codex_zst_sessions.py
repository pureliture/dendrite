"""codex ``rollout-*.jsonl.zst`` enumeration, redacted read, and raw capture.

codex compresses finished sessions to ``*.jsonl.zst`` next to (or instead
of) the plain ``*.jsonl``. Migration enumeration must include the
compressed copies without double-counting a stem that exists in both
forms; the redacted adapter must decompress before parsing; the raw lane
must ship the compressed bytes verbatim (its hash is over file bytes).
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from dendrite.migrate_runner import enumerate_sessions, migrate
from dendrite.raw_source_adapters import raw_adapter_for
from dendrite.redaction import redact_public_ingress_text
from dendrite.source_adapters.common import _decompress_zstd_via_cli
from dendrite.source_adapters.jsonl_adapter import JsonlSourceAdapter

PLAIN_TEXT = '{"type":"session_meta","id":"sess-zst"}\n{"type":"user","message":{"content":"hello zst"}}\n'


def _compress(data: bytes) -> bytes:
    try:
        from compression import zstd

        return zstd.compress(data)
    except ImportError:
        pass
    exe = shutil.which("zstd")
    if not exe:
        pytest.skip("no zstd compressor available (stdlib compression.zstd or zstd CLI)")
    proc = subprocess.run([exe, "-q", "-c"], input=data, capture_output=True, check=True)
    return proc.stdout


def _write_plain(path: Path, text: str = PLAIN_TEXT) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _write_zst(path: Path, text: str = PLAIN_TEXT) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(_compress(text.encode("utf-8")))
    return path


def _request(path: Path) -> dict:
    return {"provider": "codex", "source_locator": {"runtime_handle": str(path)}}


# --- enumeration --------------------------------------------------------------


def test_enumerate_includes_zst_and_dedupes_coexisting_plain(tmp_path):
    root = tmp_path / "codex"
    plain = _write_plain(root / "2026/01/rollout-a.jsonl")
    _write_zst(root / "2026/01/rollout-a.jsonl.zst")  # same stem: must not double-count
    lone_zst = _write_zst(root / "2026/01/rollout-b.jsonl.zst")
    _write_plain(root / "2026/01/notes.txt", "ignored\n")

    assert enumerate_sessions(root) == [plain, lone_zst]


def test_enumerate_prefers_plain_even_when_zst_is_newer(tmp_path):
    root = tmp_path / "codex"
    plain = _write_plain(root / "rollout-a.jsonl")
    zst = _write_zst(root / "rollout-a.jsonl.zst")
    future = plain.stat().st_mtime + 100
    os.utime(zst, (future, future))

    assert enumerate_sessions(root) == [plain]


def test_enumerate_skips_symlinked_zst(tmp_path):
    root = tmp_path / "codex"
    real = _write_zst(root / "rollout-real.jsonl.zst")
    link = root / "rollout-link.jsonl.zst"
    link.symlink_to(real)

    assert enumerate_sessions(root) == [real]


def test_migrate_dry_run_counts_deduped_zst_sessions(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    root = tmp_path / "sessions"
    _write_plain(root / "rollout-a.jsonl")
    _write_zst(root / "rollout-a.jsonl.zst")
    _write_zst(root / "rollout-b.jsonl.zst")

    report = migrate(
        spool_root=tmp_path / "spool",
        roots={"codex": root},
        providers=["codex"],
        dry_run=True,
    )

    assert report["by_provider"]["codex"]["found"] == 2
    assert report["by_provider"]["codex"]["spooled"] == 2


# --- redacted adapter ---------------------------------------------------------


def test_jsonl_adapter_reads_zst_through_existing_redaction(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    zst = _write_zst(tmp_path / "sessions/rollout-a.jsonl.zst")

    redacted = JsonlSourceAdapter().read_redacted_transcript(_request(zst))

    assert redacted == redact_public_ingress_text(PLAIN_TEXT)
    assert "hello zst" in redacted


def test_jsonl_adapter_redacts_secrets_inside_zst(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    secret = "sk-" + "a" * 32
    text = json.dumps({"type": "user", "message": {"content": f"key {secret}"}}) + "\n"
    zst = _write_zst(tmp_path / "sessions/rollout-a.jsonl.zst", text)

    redacted = JsonlSourceAdapter().read_redacted_transcript(_request(zst))

    assert secret not in redacted
    assert "key" in redacted


def test_jsonl_adapter_corrupt_zst_is_source_unreadable(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    bad = tmp_path / "sessions/rollout-bad.jsonl.zst"
    bad.parent.mkdir()
    bad.write_bytes(b"not a zstd frame")

    with pytest.raises(ValueError, match="source_unreadable"):
        JsonlSourceAdapter().read_redacted_transcript(_request(bad))


@pytest.mark.skipif(shutil.which("zstd") is None, reason="zstd CLI not installed")
def test_zstd_cli_fallback_decompresses(tmp_path):
    zst = _write_zst(tmp_path / "rollout-a.jsonl.zst")

    assert _decompress_zstd_via_cli(zst) == PLAIN_TEXT.encode("utf-8")


# --- raw lane -----------------------------------------------------------------


def test_raw_adapter_ships_zst_bytes_verbatim(tmp_path):
    root = tmp_path / "codex"
    zst = _write_zst(root / "rollout-b.jsonl.zst")
    [enumerated] = enumerate_sessions(root)
    assert enumerated == zst

    raw = raw_adapter_for("codex").read_raw_bytes({"source_path": str(enumerated)})

    assert raw == zst.read_bytes()
    # Raw contract: hash is over the stored (compressed) file bytes.
    assert hashlib.sha256(raw).hexdigest() == hashlib.sha256(zst.read_bytes()).hexdigest()
    assert raw != PLAIN_TEXT.encode("utf-8")


def test_raw_enumeration_dedupes_to_plain_when_both_exist(tmp_path):
    root = tmp_path / "codex"
    plain = _write_plain(root / "rollout-a.jsonl")
    _write_zst(root / "rollout-a.jsonl.zst")

    [enumerated] = enumerate_sessions(root)
    raw = raw_adapter_for("codex").read_raw_bytes({"source_path": str(enumerated)})

    assert enumerated == plain
    assert raw == plain.read_bytes()
