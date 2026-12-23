from __future__ import annotations

import json
import os
import stat
import subprocess
from pathlib import Path

from dendrite.raw_capture_classification import (
    CLASSIFICATION_LOSS_SUSPECTED,
    CLASSIFICATION_NOISE_CONFIRMED,
    CLASSIFICATION_UNCLASSIFIED,
    build_rejection_observability,
    classify_capture_rejection,
    detect_provider_runtime,
    runtime_from_comm,
)


def _context(**overrides):
    context = {
        "provider": "omp",
        "hook_event_name": "session_shutdown",
        "agent_kind": "unknown",
        "invocation_mode": "unknown",
        "session_persistence": "unknown",
        "locator_state": "absent",
        "session_file_exists_at_emit": None,
        "zero_turn": None,
        "terminal": True,
        "provider_runtime": "omp",
    }
    context.update(overrides)
    return context


def test_omp_in_memory_session_is_noise_confirmed():
    classification, reason = classify_capture_rejection(
        _context(session_persistence="in_memory", session_file_exists_at_emit=False, locator_state="empty")
    )
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "omp_in_memory_session"


def test_omp_zero_turn_without_materialized_file_is_noise_confirmed():
    classification, reason = classify_capture_rejection(
        _context(zero_turn=True, session_file_exists_at_emit=False, locator_state="present")
    )
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "omp_zero_turn_no_file"


def test_omp_subagent_without_locator_is_noise_confirmed_but_file_absence_alone_is_not():
    classification, reason = classify_capture_rejection(
        _context(agent_kind="sub", locator_state="empty", session_file_exists_at_emit=False)
    )
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "omp_subagent_no_file"

    classification, reason = classify_capture_rejection(
        _context(agent_kind="main", locator_state="empty", session_file_exists_at_emit=False)
    )
    assert classification == CLASSIFICATION_UNCLASSIFIED
    assert reason == "insufficient_positive_evidence"

    classification, reason = classify_capture_rejection(
        _context(agent_kind="sub", locator_state="absent", session_file_exists_at_emit=False)
    )
    assert classification == CLASSIFICATION_UNCLASSIFIED
    assert reason == "insufficient_positive_evidence"


def test_claude_imported_hook_from_devin_runtime_is_noise_confirmed():
    classification, reason = classify_capture_rejection(
        _context(provider="claude", hook_event_name="stop", provider_runtime="devin_acp")
    )
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "misrouted_imported_hook"


def test_claude_nonpersistent_and_zero_turn_print_are_noise_confirmed():
    classification, reason = classify_capture_rejection(
        _context(provider="claude", provider_runtime="claude", session_persistence="disabled")
    )
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "claude_nonpersistent"

    classification, reason = classify_capture_rejection(
        _context(
            provider="claude",
            provider_runtime="claude",
            invocation_mode="print",
            zero_turn=True,
            session_file_exists_at_emit=False,
        )
    )
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "claude_zero_turn_print"


def test_existing_source_that_was_not_captured_is_loss_suspected():
    classification, reason = classify_capture_rejection(
        _context(locator_state="present", session_file_exists_at_emit=True, session_persistence="durable")
    )
    assert classification == CLASSIFICATION_LOSS_SUSPECTED
    assert reason == "existing_source_not_captured"


def test_rejection_observability_is_hash_only_and_fixed_shape(tmp_path):
    raw_path = tmp_path / "private-session.jsonl"
    raw_path.write_text("secret-body\n", encoding="utf-8")
    payload = {
        "hook_event_name": "session_shutdown",
        "session_id": "raw-session-secret",
        "transcript_path": str(raw_path),
        "agent_kind": "main",
        "invocation_mode": "print",
        "zero_turn": False,
        "terminal": True,
    }
    observability = build_rejection_observability(
        "omp",
        payload,
        source_path=str(raw_path),
        session_id="raw-session-secret",
        provider_runtime="omp",
    )
    serialized = json.dumps(observability, sort_keys=True)
    assert str(raw_path) not in serialized
    assert "raw-session-secret" not in serialized
    assert observability["capture_classification"] == CLASSIFICATION_LOSS_SUSPECTED
    assert observability["capture_classification_reason"] == "existing_source_not_captured"
    assert observability["locator_state"] == "present"
    assert observability["session_file_exists_at_emit"] is True
    assert len(observability["session_id_hash"]) == 64
    assert len(observability["source_locator_hash"]) == 64
    assert set(observability) <= {
        "hook_event_name",
        "agent_kind",
        "invocation_mode",
        "session_persistence",
        "locator_state",
        "session_file_exists_at_emit",
        "zero_turn",
        "terminal",
        "provider_runtime",
        "capture_classification",
        "capture_classification_reason",
        "session_id_hash",
        "source_locator_hash",
    }


def test_runtime_tokens_are_fixed_and_never_return_raw_process_names():
    assert runtime_from_comm("/usr/local/bin/omp") == "omp"
    assert runtime_from_comm("/private/path/with spaces/Devin Helper") == "devin_acp"
    assert runtime_from_comm("claude") == "claude"
    assert runtime_from_comm("unrelated-private-process-name") == ""


def test_detect_provider_runtime_uses_fixed_token_or_unknown():
    runtime = detect_provider_runtime(max_depth=2)
    assert runtime in {"omp", "claude", "devin_acp", "hermes", "opencode", "codex", "gemini", "antigravity", "grok", "unknown"}


def test_capture_context_sanitizer_drops_nonwhitelisted_and_invalid_private_values(tmp_path):
    raw_path = tmp_path / "private-session.jsonl"
    observability = build_rejection_observability(
        "omp",
        {
            "session_id": "raw-session-secret",
            "transcript_path": str(raw_path),
            "hook_event_name": "session_shutdown",
        },
        source_path=str(raw_path),
        session_id="raw-session-secret",
    )
    observability["source_path"] = str(raw_path)
    observability["prompt"] = "private prompt"
    observability["hook_event_name"] = "../private-event-name"
    from dendrite.raw_capture_classification import sanitize_capture_context

    sanitized = sanitize_capture_context(observability)
    serialized = json.dumps(sanitized, sort_keys=True)
    assert str(raw_path) not in serialized
    assert "private prompt" not in serialized
    assert "raw-session-secret" not in serialized
    assert "source_path" not in sanitized
    assert "prompt" not in sanitized
    assert "hook_event_name" not in sanitized
