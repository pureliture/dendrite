from __future__ import annotations

import json
import re
from pathlib import Path


def _asset_text() -> str:
    return (Path(__file__).resolve().parents[1] / "assets" / "omp" / "dendrite-capture.ts").read_text(encoding="utf-8")


def test_omp_extension_asset_emits_actual_hook_event_names():
    text = _asset_text()
    assert 'dispatch("agent_end", event, ctx, true)' in text
    assert 'dispatch("session_shutdown", event, ctx, true)' in text
    shutdown_body = text.split('pi.on("session_shutdown"', 1)[1]
    assert 'hook_event_name: "agent_end"' not in shutdown_body
    assert "booleanOf(record?.isTerminal) !== true" in text


def test_omp_extension_asset_carries_only_fixed_discriminator_payload():
    text = _asset_text()
    for field in (
        "hook_event_name",
        "session_id",
        "transcript_path",
        "agent_kind",
        "invocation_mode",
        "session_persistence",
        "session_file_exists_at_emit",
        "zero_turn",
        "terminal",
        "timestamp",
    ):
        assert re.search(rf"\b{field}:", text), field
    for forbidden in ("parentId", "parent_id", "prompt", "messages:", "transcript_body", "cwd"):
        assert forbidden not in text
    assert '"--provider-runtime", "omp"' in text


def test_omp_extension_asset_uses_positive_runtime_persistence_signals():
    text = _asset_text()
    assert "isSessionConfirmedOnDisk" in text
    assert "isSessionOnDisk" in text
    assert "getEntries" in text
    assert 'return "durable"' in text
    assert 'return "in_memory"' in text
    assert 'kind === "main" || kind === "sub"' in text
    assert 'mode === "tui" || mode === "rpc" || mode === "json" || mode === "print"' in text
