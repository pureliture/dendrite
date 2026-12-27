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
    DEVIN_LEGACY_CONFIG_ROOT_CLASS,
    OPENCODE_LEGACY_CONFIG_ROOT_CLASS,
    OTHER_ROOT_CLASS,
    allowed_root_classes,
    build_rejection_observability,
    classify_allowed_root,
    classify_capture_rejection,
    detect_provider_runtime,
    effective_allowed_roots,
    runtime_from_comm,
    sanitize_capture_context,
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
        "allowed_root_classes",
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


# ---------------------------------------------------------------------------
# devin legacy config root transitional noise (W2)
# ---------------------------------------------------------------------------


def _devin_legacy_context(**overrides):
    context = _context(
        provider="devin",
        provider_runtime="devin_acp",
        error_class="source_outside_allowed_root",
        locator_state="present",
        session_file_exists_at_emit=True,
        session_persistence="durable",
        allowed_root_classes=[DEVIN_LEGACY_CONFIG_ROOT_CLASS],
    )
    context.update(overrides)
    return context


def test_devin_legacy_config_root_rejection_is_noise_confirmed():
    classification, reason = classify_capture_rejection(_devin_legacy_context())
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "devin_legacy_config_root"


def test_devin_legacy_noise_wins_over_existing_file_loss_signal():
    # the trusted store file exists (exists=True) — without the positive
    # legacy-root evidence this is loss_suspected, and the exact transitional
    # pattern must override it because the content is cumulative and durable.
    classification, _reason = classify_capture_rejection(_devin_legacy_context())
    assert classification == CLASSIFICATION_NOISE_CONFIRMED


def test_devin_correct_xdg_root_is_not_noise():
    classification, reason = classify_capture_rejection(
        _devin_legacy_context(allowed_root_classes=[OTHER_ROOT_CLASS])
    )
    assert classification == CLASSIFICATION_LOSS_SUSPECTED
    assert reason == "existing_source_not_captured"


def test_devin_legacy_root_with_additional_root_is_not_noise():
    classification, _reason = classify_capture_rejection(
        _devin_legacy_context(allowed_root_classes=sorted({DEVIN_LEGACY_CONFIG_ROOT_CLASS, OTHER_ROOT_CLASS}))
    )
    assert classification == CLASSIFICATION_LOSS_SUSPECTED


def test_devin_other_error_class_with_legacy_root_is_not_noise():
    classification, _reason = classify_capture_rejection(
        _devin_legacy_context(error_class="source_path_required", session_file_exists_at_emit=None)
    )
    assert classification == CLASSIFICATION_UNCLASSIFIED


def test_devin_missing_root_dimension_stays_fail_closed():
    context = _devin_legacy_context()
    del context["allowed_root_classes"]
    classification, _reason = classify_capture_rejection(context)
    assert classification == CLASSIFICATION_LOSS_SUSPECTED

    classification, _reason = classify_capture_rejection(_devin_legacy_context(allowed_root_classes=[]))
    assert classification == CLASSIFICATION_LOSS_SUSPECTED


def test_non_devin_provider_with_legacy_root_class_is_not_noise():
    classification, _reason = classify_capture_rejection(
        _devin_legacy_context(provider="claude")
    )
    assert classification == CLASSIFICATION_LOSS_SUSPECTED


def test_classify_allowed_root_exactness():
    legacy = str(Path.home() / ".devin")
    assert classify_allowed_root("~/.devin") == DEVIN_LEGACY_CONFIG_ROOT_CLASS
    assert classify_allowed_root(legacy) == DEVIN_LEGACY_CONFIG_ROOT_CLASS
    assert classify_allowed_root(legacy + "/") == DEVIN_LEGACY_CONFIG_ROOT_CLASS
    assert classify_allowed_root(str(Path.home() / ".devin" / "cli")) == OTHER_ROOT_CLASS
    assert classify_allowed_root(str(Path.home() / ".local" / "share" / "devin" / "cli")) == OTHER_ROOT_CLASS
    assert classify_allowed_root("/private/secret/path") == OTHER_ROOT_CLASS
    assert classify_allowed_root("") == OTHER_ROOT_CLASS


def test_allowed_root_classes_are_sorted_unique():
    legacy = str(Path.home() / ".devin")
    classes = allowed_root_classes(["/x", legacy, legacy, "/y"])
    assert classes == sorted({DEVIN_LEGACY_CONFIG_ROOT_CLASS, OTHER_ROOT_CLASS})


def test_effective_allowed_roots_falls_back_to_registry_default():
    # no explicit roots: the registry default applies — for devin that is the
    # XDG store, which must not classify as the legacy config root
    roots = effective_allowed_roots("devin", [])
    assert roots
    assert DEVIN_LEGACY_CONFIG_ROOT_CLASS not in allowed_root_classes(roots)


def test_sanitizer_shape_for_root_classes():
    sanitized = sanitize_capture_context(
        {"allowed_root_classes": [DEVIN_LEGACY_CONFIG_ROOT_CLASS, "Bad Token", OTHER_ROOT_CLASS, "../path"]}
    )
    assert sanitized["allowed_root_classes"] == sorted({DEVIN_LEGACY_CONFIG_ROOT_CLASS, OTHER_ROOT_CLASS})
    assert sanitize_capture_context({"allowed_root_classes": "not-a-list"}) == {}


def test_build_observability_devin_legacy_end_to_end(tmp_path, monkeypatch):
    store = tmp_path / "sessions.db"
    store.write_text("sqlite-bytes", encoding="utf-8")
    observability = build_rejection_observability(
        "devin",
        {"session_id": "raw-session-secret"},
        source_path=str(store),
        session_id="raw-session-secret",
        provider_runtime="devin_acp",
        error_class="source_outside_allowed_root",
        allowed_roots=["~/.devin"],
    )
    assert observability["capture_classification"] == CLASSIFICATION_NOISE_CONFIRMED
    assert observability["capture_classification_reason"] == "devin_legacy_config_root"
    assert observability["allowed_root_classes"] == [DEVIN_LEGACY_CONFIG_ROOT_CLASS]
    serialized = json.dumps(observability, sort_keys=True)
    assert str(store) not in serialized
    assert "raw-session-secret" not in serialized
    assert ".devin" not in serialized.replace(DEVIN_LEGACY_CONFIG_ROOT_CLASS, "")


def test_build_observability_without_error_class_stays_loss_for_existing_source(tmp_path):
    store = tmp_path / "sessions.db"
    store.write_text("sqlite-bytes", encoding="utf-8")
    observability = build_rejection_observability(
        "devin",
        {"session_id": "raw-session-secret"},
        source_path=str(store),
        session_id="raw-session-secret",
        provider_runtime="devin_acp",
        allowed_roots=["~/.devin"],
    )
    assert observability["capture_classification"] == CLASSIFICATION_LOSS_SUSPECTED


def test_capture_cli_devin_legacy_root_witness_end_to_end(tmp_path, monkeypatch, capsys):
    # full plumbing: capture CLI rejection -> witness record carries the
    # additive root-class dimension and the noise-confirmed classification
    import dendrite.raw_cli as raw_cli
    from dendrite.raw_capture_witness import witness_path

    sessions_dir = tmp_path / "devin-sessions"
    store_dir = sessions_dir / "cli"
    store_dir.mkdir(parents=True)
    store = store_dir / "sessions.db"
    store.write_bytes(b"SQLite format 3\x00" + b"\x00" * 100)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))

    spool = tmp_path / "spool"
    rc = raw_cli.capture_main(
        [
            "--provider", "devin",
            "--session-id", "raw-session-secret",
            "--spool", str(spool),
            "--allowed-root", "~/.devin",
            "--non-fatal",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["error_class"] == "source_outside_allowed_root"

    lines = [l for l in witness_path(spool).read_text().splitlines() if l.strip()]
    assert len(lines) == 1
    record = json.loads(lines[0])
    assert record["event"] == "capture_rejected"
    assert record["error_class"] == "source_outside_allowed_root"
    assert record["allowed_root_classes"] == [DEVIN_LEGACY_CONFIG_ROOT_CLASS]
    assert record["capture_classification"] == CLASSIFICATION_NOISE_CONFIRMED
    assert record["capture_classification_reason"] == "devin_legacy_config_root"
    serialized = json.dumps(record, sort_keys=True)
    assert str(store) not in serialized
    assert "raw-session-secret" not in serialized


def test_capture_cli_devin_correct_root_rejection_is_not_noise(tmp_path, monkeypatch, capsys):
    # a rejection under correctly configured roots must stay loss_suspected:
    # the refinement covers only the exact legacy pattern
    import dendrite.raw_cli as raw_cli
    from dendrite.raw_capture_witness import witness_path

    sessions_dir = tmp_path / "devin-sessions"
    store_dir = sessions_dir / "cli"
    store_dir.mkdir(parents=True)
    store = store_dir / "sessions.db"
    store.write_bytes(b"SQLite format 3\x00" + b"\x00" * 100)
    monkeypatch.setenv("DEVIN_SESSIONS_DIR", str(sessions_dir))

    spool = tmp_path / "spool"
    # root is a *different* private directory: neither the legacy config dir
    # nor the trusted store, so validation still fails — but fail-closed
    other_root = tmp_path / "some-other-root"
    rc = raw_cli.capture_main(
        [
            "--provider", "devin",
            "--session-id", "raw-session-secret",
            "--spool", str(spool),
            "--allowed-root", str(other_root),
            "--non-fatal",
        ]
    )
    assert rc == 0
    capsys.readouterr()
    record = json.loads(witness_path(spool).read_text().strip().splitlines()[-1])
    assert record["allowed_root_classes"] == [OTHER_ROOT_CLASS]
    assert record["capture_classification"] == CLASSIFICATION_LOSS_SUSPECTED
    assert str(other_root) not in json.dumps(record)


# ---------------------------------------------------------------------------
# opencode legacy config root transitional noise (W3)
# ---------------------------------------------------------------------------


def _opencode_legacy_context(**overrides):
    context = _context(
        provider="opencode",
        provider_runtime="opencode",
        error_class="source_outside_allowed_root",
        locator_state="present",
        session_file_exists_at_emit=True,
        session_persistence="durable",
        allowed_root_classes=[OPENCODE_LEGACY_CONFIG_ROOT_CLASS],
    )
    context.update(overrides)
    return context


def test_opencode_legacy_config_root_rejection_is_noise_confirmed():
    classification, reason = classify_capture_rejection(_opencode_legacy_context())
    assert classification == CLASSIFICATION_NOISE_CONFIRMED
    assert reason == "opencode_legacy_config_root"


def test_opencode_legacy_noise_wins_over_existing_file_loss_signal():
    classification, _reason = classify_capture_rejection(_opencode_legacy_context())
    assert classification == CLASSIFICATION_NOISE_CONFIRMED


def test_opencode_correct_xdg_root_is_not_noise():
    classification, reason = classify_capture_rejection(
        _opencode_legacy_context(allowed_root_classes=[OTHER_ROOT_CLASS])
    )
    assert classification == CLASSIFICATION_LOSS_SUSPECTED
    assert reason == "existing_source_not_captured"


def test_opencode_legacy_root_with_additional_root_is_not_noise():
    classification, _reason = classify_capture_rejection(
        _opencode_legacy_context(allowed_root_classes=sorted({OPENCODE_LEGACY_CONFIG_ROOT_CLASS, OTHER_ROOT_CLASS}))
    )
    assert classification == CLASSIFICATION_LOSS_SUSPECTED


def test_opencode_other_error_class_with_legacy_root_is_not_noise():
    classification, _reason = classify_capture_rejection(
        _opencode_legacy_context(error_class="source_path_required", session_file_exists_at_emit=None)
    )
    assert classification == CLASSIFICATION_UNCLASSIFIED


def test_opencode_missing_root_dimension_stays_fail_closed():
    context = _opencode_legacy_context()
    del context["allowed_root_classes"]
    classification, _reason = classify_capture_rejection(context)
    assert classification == CLASSIFICATION_LOSS_SUSPECTED

    classification, _reason = classify_capture_rejection(_opencode_legacy_context(allowed_root_classes=[]))
    assert classification == CLASSIFICATION_LOSS_SUSPECTED


def test_opencode_provider_with_devin_legacy_root_class_is_not_noise():
    # the provider must match the legacy pattern's own root: an opencode
    # rejection pinned to the devin config dir is not the opencode transitional
    # pattern and stays fail-closed
    classification, _reason = classify_capture_rejection(
        _opencode_legacy_context(allowed_root_classes=[DEVIN_LEGACY_CONFIG_ROOT_CLASS])
    )
    assert classification == CLASSIFICATION_LOSS_SUSPECTED


def test_classify_allowed_root_opencode_exactness():
    legacy = str(Path.home() / ".config" / "opencode")
    assert classify_allowed_root("~/.config/opencode") == OPENCODE_LEGACY_CONFIG_ROOT_CLASS
    assert classify_allowed_root(legacy) == OPENCODE_LEGACY_CONFIG_ROOT_CLASS
    assert classify_allowed_root(legacy + "/") == OPENCODE_LEGACY_CONFIG_ROOT_CLASS
    assert classify_allowed_root(str(Path.home() / ".config" / "opencode" / "plugins")) == OTHER_ROOT_CLASS
    assert classify_allowed_root(str(Path.home() / ".config" / "opencode2")) == OTHER_ROOT_CLASS
    assert classify_allowed_root(str(Path.home() / ".local" / "share" / "opencode")) == OTHER_ROOT_CLASS


def test_capture_cli_opencode_legacy_root_witness_end_to_end(tmp_path, monkeypatch, capsys):
    import dendrite.raw_cli as raw_cli
    from dendrite.raw_capture_witness import witness_path

    share_dir = tmp_path / "share-opencode"
    share_dir.mkdir()
    store = share_dir / "opencode.db"
    store.write_bytes(b"SQLite format 3\x00" + b"\x00" * 100)
    monkeypatch.setenv("OPENCODE_HOME", str(tmp_path / "home-never-used"))
    # OPENCODE_HOME resolution yields <home>/opencode.db; use the explicit db
    # path env so the locator resolves inside our fixture tree
    monkeypatch.setenv("OPENCODE_DB_PATH", str(store))

    spool = tmp_path / "spool"
    legacy_root = tmp_path / "legacy-config-opencode"
    rc = raw_cli.capture_main(
        [
            "--provider", "opencode",
            "--session-id", "raw-session-secret",
            "--spool", str(spool),
            "--allowed-root", str(Path.home() / ".config" / "opencode"),
            "--non-fatal",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["error_class"] == "source_outside_allowed_root"

    record = json.loads(witness_path(spool).read_text().strip().splitlines()[-1])
    assert record["event"] == "capture_rejected"
    assert record["allowed_root_classes"] == [OPENCODE_LEGACY_CONFIG_ROOT_CLASS]
    assert record["capture_classification"] == CLASSIFICATION_NOISE_CONFIRMED
    assert record["capture_classification_reason"] == "opencode_legacy_config_root"
    serialized = json.dumps(record, sort_keys=True)
    assert str(store) not in serialized
    assert "raw-session-secret" not in serialized
