from __future__ import annotations

import fcntl
import json
import os
import time
from pathlib import Path

import pytest

from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.cli import main
from dendrite.drain_lock import DRAIN_LOCK_FILENAME, DrainLock
from dendrite.providers.normalize import normalize_provider_capture_request
from dendrite.spool_retention import (
    DEFAULT_ACKED_MAX_AGE_SECONDS,
    DEFAULT_ACKED_MAX_ITEMS,
    DEFAULT_ORPHAN_SNAPSHOT_MIN_AGE_SECONDS,
    DEFAULT_REAP_MAX_ITEMS,
    SpoolRetentionPolicy,
    reap_spool_terminal_residue,
    reap_spool_terminal_residue_with_lock,
    run_spool_retention_maintenance,
)

DAY = 86400.0


def _policy(**overrides) -> SpoolRetentionPolicy:
    values = {
        "acked_max_age_seconds": 7 * DAY,
        "acked_max_items": 100,
        "orphan_snapshot_min_age_seconds": DAY,
        "max_reap_items": 50,
    }
    values.update(overrides)
    return SpoolRetentionPolicy(**values)


def _write_file(path: Path, content: str = "{}\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def _set_mtime(path: Path, when: float) -> None:
    os.utime(path, (when, when))


def _make_capture_tree(root: Path) -> None:
    for state in ("pending", "processing", "acked", "quarantine"):
        (root / state).mkdir(parents=True, exist_ok=True)


def _future_now() -> float:
    return time.time() + 10 * DAY


def test_retention_defaults_are_conservative_and_bounded() -> None:
    assert DEFAULT_ACKED_MAX_AGE_SECONDS == 7 * DAY
    assert DEFAULT_ACKED_MAX_ITEMS == 10_000
    assert DEFAULT_ORPHAN_SNAPSHOT_MIN_AGE_SECONDS == DAY
    assert 0 < DEFAULT_REAP_MAX_ITEMS <= 500


def test_acked_age_retention_reaps_only_terminal_acked_files(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    base = time.time()
    now = base + 10 * DAY
    old_one = _write_file(root / "acked" / "old-one.json", "not-json-residue\n")
    old_two = _write_file(root / "acked" / "old-two.json", "not-json-residue\n")
    young = _write_file(root / "acked" / "young.json")
    _set_mtime(old_one, base + DAY)
    _set_mtime(old_two, base + DAY + 1)
    _set_mtime(young, base + 5 * DAY)

    protected = []
    for state in ("pending", "processing", "quarantine"):
        protected.append(_write_file(root / state / f"live-{state}.json"))
        _set_mtime(protected[-1], base + DAY)

    report = reap_spool_terminal_residue(root, policy=_policy(), now=now)

    assert report["status"] == "ok"
    assert report["mutation_performed"] is True
    assert report["acked"]["scanned_count"] == 3
    assert report["acked"]["age_candidate_count"] == 2
    assert report["acked"]["candidate_count"] == 2
    assert report["acked"]["reaped_count"] == 2
    assert report["acked"]["deferred_count"] == 0
    assert not old_one.exists()
    assert not old_two.exists()
    assert young.exists()
    assert all(path.exists() for path in protected)


def test_acked_count_retention_preserves_newest_terminal_items(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    base = time.time()
    now = base + 10 * DAY
    entries = []
    for index in range(5):
        path = _write_file(root / "acked" / f"item-{index}.json")
        _set_mtime(path, base + 5 * DAY + index)
        entries.append(path)

    report = reap_spool_terminal_residue(
        root,
        policy=_policy(acked_max_items=2),
        now=now,
    )

    assert report["acked"]["age_candidate_count"] == 0
    assert report["acked"]["count_candidate_count"] == 3
    assert report["acked"]["candidate_count"] == 3
    assert report["acked"]["reaped_count"] == 3
    assert not entries[0].exists()
    assert not entries[1].exists()
    assert not entries[2].exists()
    assert entries[3].exists()
    assert entries[4].exists()


def test_retention_reap_budget_is_enforced_across_runs(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    base = time.time()
    now = base + 10 * DAY
    entries = []
    for index in range(6):
        path = _write_file(root / "acked" / f"bounded-{index}.json")
        _set_mtime(path, base + 5 * DAY + index)
        entries.append(path)
    policy = _policy(acked_max_items=1, max_reap_items=2)

    first = reap_spool_terminal_residue(root, policy=policy, now=now)

    assert first["acked"]["candidate_count"] == 5
    assert first["acked"]["reaped_count"] == 2
    assert first["acked"]["deferred_count"] == 3
    assert first["budget_exhausted"] is True
    assert sum(path.exists() for path in entries) == 4

    second = reap_spool_terminal_residue(root, policy=policy, now=now)

    assert second["acked"]["reaped_count"] == 2
    assert second["acked"]["deferred_count"] == 1
    assert sum(path.exists() for path in entries) == 2

    third = reap_spool_terminal_residue(root, policy=policy, now=now)

    assert third["acked"]["reaped_count"] == 1
    assert third["acked"]["deferred_count"] == 0
    assert entries[-1].exists()
    assert sum(path.exists() for path in entries) == 1


def test_orphan_snapshot_reaping_requires_absence_from_every_spool_state(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    snapshots = root / "outbox" / "snapshots"
    base = time.time()
    now = base + 10 * DAY
    old_mtime = base + DAY
    young_mtime = base + 9.5 * DAY

    orphan_old = _write_file(snapshots / "orphan-private-request-old.json")
    _set_mtime(orphan_old, old_mtime)
    orphan_young = _write_file(snapshots / "orphan-private-request-young.json")
    _set_mtime(orphan_young, young_mtime)

    linked_states = (
        "pending",
        "processing",
        "quarantine",
        "acked",
        "retired",
        "stuck-manual",
        "quarantine-dead",
    )
    linked_snapshots = []
    for state in linked_states:
        name = f"linked-private-request-{state}.json"
        snapshot = _write_file(snapshots / name)
        _set_mtime(snapshot, old_mtime)
        linked_snapshots.append(snapshot)
        state_file = _write_file(root / state / name)
        _set_mtime(state_file, old_mtime)

    report = reap_spool_terminal_residue(
        root,
        policy=_policy(acked_max_age_seconds=365 * DAY),
        now=now,
    )

    assert report["status"] == "ok"
    assert report["orphan_snapshots"]["scanned_count"] == 9
    assert report["orphan_snapshots"]["linked_count"] == 7
    assert report["orphan_snapshots"]["young_count"] == 1
    assert report["orphan_snapshots"]["candidate_count"] == 1
    assert report["orphan_snapshots"]["reaped_count"] == 1
    assert not orphan_old.exists()
    assert orphan_young.exists()
    assert all(path.exists() for path in linked_snapshots)

    serialized = json.dumps(report, sort_keys=True)
    assert "orphan-private-request-old" not in serialized
    assert "linked-private-request" not in serialized
    assert str(root) not in serialized
    assert report["raw_file_content_printed"] is False
    assert report["raw_identifiers_printed"] is False
    assert report["raw_paths_printed"] is False


def test_orphan_snapshot_reaping_is_bounded(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    snapshots = root / "outbox" / "snapshots"
    base = time.time()
    now = base + 10 * DAY
    orphans = []
    for index in range(4):
        path = _write_file(snapshots / f"orphan-{index}.json")
        _set_mtime(path, base + DAY + index)
        orphans.append(path)

    report = reap_spool_terminal_residue(
        root,
        policy=_policy(max_reap_items=2),
        now=now,
    )

    assert report["orphan_snapshots"]["candidate_count"] == 4
    assert report["orphan_snapshots"]["reaped_count"] == 2
    assert report["orphan_snapshots"]["deferred_count"] == 2
    assert report["budget_exhausted"] is True
    assert sum(path.exists() for path in orphans) == 2


def test_retention_never_unlinks_symlinks_or_out_of_tree_targets(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    snapshots = root / "outbox" / "snapshots"
    snapshots.mkdir(parents=True)
    target = _write_file(tmp_path / "outside-target.json", "keep\n")
    acked_link = root / "acked" / "acked-link.json"
    snapshot_link = snapshots / "snapshot-link.json"
    acked_link.symlink_to(target)
    snapshot_link.symlink_to(target)

    report = reap_spool_terminal_residue(
        root,
        policy=_policy(acked_max_items=1, orphan_snapshot_min_age_seconds=0),
        now=_future_now(),
    )

    assert report["status"] == "ok"
    assert acked_link.is_symlink()
    assert snapshot_link.is_symlink()
    assert target.exists()
    assert report["acked"]["scanned_count"] == 0
    assert report["orphan_snapshots"]["scanned_count"] == 0


def test_retention_lock_wrapper_skips_while_drain_lock_is_held(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    snapshot = _write_file(root / "outbox" / "snapshots" / "orphan.json")
    _set_mtime(snapshot, time.time() - 2 * DAY)
    lock_path = root / DRAIN_LOCK_FILENAME
    lock_path.touch()
    fd = os.open(lock_path, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = reap_spool_terminal_residue_with_lock(
            root,
            policy=_policy(orphan_snapshot_min_age_seconds=0),
        )
    finally:
        os.close(fd)

    assert report["status"] == "already_running"
    assert report["mutation_performed"] is False
    assert snapshot.exists()

    acquired = reap_spool_terminal_residue_with_lock(
        root,
        policy=_policy(orphan_snapshot_min_age_seconds=0),
    )
    assert acquired["status"] == "ok"
    assert not snapshot.exists()


def _capture_request(source: Path) -> dict:
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text('{"role":"user","content":"hello"}\n', encoding="utf-8")
    return normalize_provider_capture_request(
        "codex",
        {
            "hook_event_name": "Stop",
            "session_id": "codex-session-retention",
            "transcript_path": str(source),
            "cwd": "/Users/example/Projects/neurons",
        },
        project="dendrite",
    )


class _Ingress:
    def enqueue_document(self, **_kwargs):
        return {"status": "queued", "job_id": "job-1"}


def test_transcript_drain_cli_runs_retention_after_delivery_tick(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / ".codex"))
    source = tmp_path / ".codex" / "sessions" / "session.jsonl"
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(source))
    base = time.time()
    old_acked = []
    for index in range(2):
        path = _write_file(spool.root / "acked" / f"old-terminal-{index}.json")
        _set_mtime(path, base - 10 * DAY + index)
        old_acked.append(path)
    orphan = _write_file(spool.root / "outbox" / "snapshots" / "orphaned-private-request.json")
    monkeypatch.setattr("dendrite.cli.IngressQueueClient", lambda **kwargs: _Ingress())

    rc = main(
        [
            "transcript-drain",
            "--once",
            "--capture-spool",
            str(spool.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
            "--spool-retention-acked-max-age-seconds",
            str(365 * DAY),
            "--spool-retention-acked-max-items",
            "1",
            "--spool-retention-orphan-snapshot-min-age-seconds",
            "0",
            "--spool-retention-max-items",
            "10",
        ]
    )

    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "queued"
    assert report["spool_retention"]["status"] == "ok"
    assert report["spool_retention"]["mutation_performed"] is True
    assert report["spool_retention"]["acked_reaped_count"] == 2
    assert report["spool_retention"]["orphan_snapshot_reaped_count"] == 1
    assert not orphan.exists()
    assert all(not path.exists() for path in old_acked)
    assert len(list((spool.root / "acked").glob("*.json"))) == 1
    serialized = json.dumps(report, sort_keys=True)
    assert "orphaned-private-request" not in serialized
    assert str(spool.root) not in serialized


def test_transcript_drain_cli_can_disable_retention(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / ".codex"))
    source = tmp_path / ".codex" / "sessions" / "session.jsonl"
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    spool.enqueue(_capture_request(source))
    old_acked = _write_file(spool.root / "acked" / "old-terminal.json")
    orphan = _write_file(spool.root / "outbox" / "snapshots" / "orphaned-private-request.json")
    monkeypatch.setattr("dendrite.cli.IngressQueueClient", lambda **kwargs: _Ingress())

    rc = main(
        [
            "transcript-drain",
            "--once",
            "--capture-spool",
            str(spool.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
            "--no-spool-retention",
        ]
    )

    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["spool_retention"]["status"] == "disabled"
    assert report["spool_retention"]["mutation_performed"] is False
    assert old_acked.exists()
    assert orphan.exists()


@pytest.mark.parametrize(
    "overrides",
    [
        {"acked_max_age_seconds": -1},
        {"acked_max_age_seconds": float("nan")},
        {"acked_max_items": 0},
        {"acked_max_items": True},
        {"orphan_snapshot_min_age_seconds": -1},
        {"max_reap_items": 0},
        {"max_reap_items": True},
    ],
)
def test_retention_policy_rejects_invalid_values(overrides):
    with pytest.raises(ValueError):
        _policy(**overrides)


def test_transcript_drain_cli_retention_covers_extra_spools_even_when_idle(tmp_path, capsys):
    first = TranscriptCaptureSpool(tmp_path / "first-spool")
    second = TranscriptCaptureSpool(tmp_path / "second-spool")
    first_orphan = _write_file(first.root / "outbox" / "snapshots" / "first-orphan.json")
    second_orphan = _write_file(second.root / "outbox" / "snapshots" / "second-orphan.json")

    rc = main(
        [
            "transcript-drain",
            "--once",
            "--capture-spool",
            str(first.root),
            "--extra-spool-dir",
            str(second.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
            "--spool-retention-orphan-snapshot-min-age-seconds",
            "0",
        ]
    )

    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "idle"
    assert report["network_used"] is False
    retention = report["spool_retention"]
    assert retention["status"] == "ok"
    assert retention["spool_count"] == 2
    assert retention["orphan_snapshot_reaped_count"] == 2
    assert [entry["label"] for entry in retention["per_spool"]] == ["spool_1", "spool_2"]
    assert not first_orphan.exists()
    assert not second_orphan.exists()
    assert str(first.root) not in json.dumps(report)
    assert str(second.root) not in json.dumps(report)


def test_retention_budget_is_shared_with_orphan_snapshots_first(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    base = time.time()
    now = base + 10 * DAY
    orphans = []
    for index in range(2):
        path = _write_file(root / "outbox" / "snapshots" / f"orphan-{index}.json")
        _set_mtime(path, base + DAY + index)
        orphans.append(path)
    acked = []
    for index in range(5):
        path = _write_file(root / "acked" / f"acked-{index}.json")
        _set_mtime(path, base + 5 * DAY + index)
        acked.append(path)

    report = reap_spool_terminal_residue(
        root,
        policy=_policy(acked_max_items=1, max_reap_items=3),
        now=now,
    )

    assert report["orphan_snapshots"]["reaped_count"] == 2
    assert report["acked"]["reaped_count"] == 1
    assert report["acked"]["deferred_count"] == 3
    assert all(not path.exists() for path in orphans)
    assert sum(path.exists() for path in acked) == 4


def test_retention_does_not_follow_symlinked_residue_directories(tmp_path):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    outside = tmp_path / "outside"
    outside_acked = _write_file(outside / "acked-target" / "old.json")
    outside_snapshot = _write_file(outside / "snapshots-target" / "orphan.json")
    (root / "acked").rmdir()
    (root / "acked").symlink_to(outside_acked.parent, target_is_directory=True)
    (root / "outbox").mkdir()
    (root / "outbox" / "snapshots").symlink_to(outside_snapshot.parent, target_is_directory=True)

    report = reap_spool_terminal_residue(
        root,
        policy=_policy(orphan_snapshot_min_age_seconds=0),
        now=_future_now(),
    )

    assert report["status"] == "degraded"
    assert outside_acked.exists()
    assert outside_snapshot.exists()
    assert report["acked"]["scanned_count"] == 0
    assert report["orphan_snapshots"]["scanned_count"] == 0
    assert report["reap_error_count"] >= 2


def test_transcript_drain_cli_rejects_invalid_retention_policy_before_work(tmp_path, capsys):
    root = TranscriptCaptureSpool(tmp_path / "spool")

    rc = main(
        [
            "transcript-drain",
            "--once",
            "--capture-spool",
            str(root.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
            "--spool-retention-max-items",
            "0",
        ]
    )

    assert rc == 2
    report = json.loads(capsys.readouterr().out)
    assert report == {"status": "error", "error_class": "invalid_spool_retention_policy"}



def test_retention_failure_is_reported_without_breaking_delivery_cli(tmp_path, monkeypatch, capsys):
    root = TranscriptCaptureSpool(tmp_path / "spool")

    def fail_reap(*_args, **_kwargs):
        raise ValueError("synthetic retention failure with /private/path")

    monkeypatch.setattr("dendrite.spool_retention.reap_spool_terminal_residue", fail_reap)
    rc = main(
        [
            "transcript-drain",
            "--once",
            "--capture-spool",
            str(root.root),
            "--ingress-url",
            "http://127.0.0.1:18080",
        ]
    )

    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "idle"
    retention = report["spool_retention"]
    assert retention["status"] == "degraded"
    assert retention["reap_error_count"] == 1
    assert retention["per_spool"][0]["error_class"] == "retention_failed"
    assert "/private/path" not in json.dumps(report)


# --- PR #74 review regressions: destructive-retention safety boundaries ---


def test_symlinked_spool_root_fails_closed_with_degraded_report(tmp_path):
    """Production-path (locked wrapper): symlinked root is rejected explicitly.

    Repo-wide invariant parity with JsonFileSpool/DrainLock: retention does not
    resolve or chase symlinks. The degraded report must surface the cause so an
    operator can detect the misconfiguration; relocation is configured with the
    real path at deployment time, not with a symlink.
    """
    target = tmp_path / "real-spool"
    _make_capture_tree(target)
    link = tmp_path / "spool-link"
    link.symlink_to(target, target_is_directory=True)
    base = time.time()
    now = base + 10 * DAY
    old = _write_file(target / "acked" / "old.json")
    _set_mtime(old, base + DAY)

    report = reap_spool_terminal_residue_with_lock(link, policy=_policy(), now=now)

    assert report["status"] == "degraded"
    assert report["error_class"] == "symlinked_spool_root"
    assert report["mutation_performed"] is False
    assert report["acked"]["reaped_count"] == 0
    assert old.exists()


def test_symlinked_spool_root_degrades_aggregate_maintenance_report(tmp_path):
    """The drain-facing aggregate must surface a symlinked root, not hide it."""
    target = tmp_path / "real-spool"
    _make_capture_tree(target)
    link = tmp_path / "spool-link"
    link.symlink_to(target, target_is_directory=True)

    summary = run_spool_retention_maintenance([link], policy=_policy())

    assert summary["status"] == "degraded"
    assert summary["mutation_performed"] is False
    assert summary["per_spool"][0]["error_class"] == "symlinked_spool_root"


def test_outbox_symlink_escaping_root_suppresses_snapshot_deletion(tmp_path):
    """Intermediate-component symlink escape must never redirect deletion outside."""
    root = tmp_path / "spool"
    _make_capture_tree(root)
    outside = tmp_path / "outside-outbox"
    victim = _write_file(outside / "snapshots" / "orphan.json")
    (root / "outbox").symlink_to(outside, target_is_directory=True)

    report = reap_spool_terminal_residue_with_lock(
        root,
        policy=_policy(orphan_snapshot_min_age_seconds=0),
        now=_future_now(),
    )

    assert victim.exists()
    assert report["orphan_snapshots"]["reaped_count"] == 0
    assert report["status"] == "degraded"


def test_outbox_symlink_within_root_also_fails_closed(tmp_path):
    """Uniform policy: any symlink in the deletion path is rejected, even in-tree."""
    root = tmp_path / "spool"
    _make_capture_tree(root)
    real_outbox = root / "outbox-real"
    snapshot = _write_file(real_outbox / "snapshots" / "orphan.json")
    (root / "outbox").symlink_to(real_outbox, target_is_directory=True)

    report = reap_spool_terminal_residue_with_lock(
        root,
        policy=_policy(orphan_snapshot_min_age_seconds=0),
        now=_future_now(),
    )

    assert report["orphan_snapshots"]["reaped_count"] == 0
    assert report["status"] == "degraded"
    assert snapshot.exists()


def test_acked_scan_error_suppresses_all_acked_deletion(tmp_path, monkeypatch):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    victim = _write_file(root / "acked" / "old.json")

    real_scan = __import__("dendrite.spool_retention", fromlist=["_scan_json_files"])._scan_json_files

    def flawed_scan(directory):
        entries, scan_ok = real_scan(directory)
        if directory.name == "acked":
            return entries, False
        return entries, scan_ok

    monkeypatch.setattr("dendrite.spool_retention._scan_json_files", flawed_scan)

    report = reap_spool_terminal_residue_with_lock(root, policy=_policy(), now=_future_now())

    assert victim.exists()
    assert report["acked"]["reaped_count"] == 0
    assert report["status"] == "degraded"


def test_snapshot_scan_error_suppresses_snapshot_deletion(tmp_path, monkeypatch):
    root = tmp_path / "spool"
    _make_capture_tree(root)
    victim = _write_file(root / "outbox" / "snapshots" / "orphan.json")

    real_scan = __import__("dendrite.spool_retention", fromlist=["_scan_json_files"])._scan_json_files

    def flawed_scan(directory):
        entries, scan_ok = real_scan(directory)
        if directory.name == "snapshots":
            return entries, False
        return entries, scan_ok

    monkeypatch.setattr("dendrite.spool_retention._scan_json_files", flawed_scan)

    report = reap_spool_terminal_residue_with_lock(
        root,
        policy=_policy(orphan_snapshot_min_age_seconds=0),
        now=_future_now(),
    )

    assert victim.exists()
    assert report["orphan_snapshots"]["reaped_count"] == 0
    assert report["status"] == "degraded"


def test_symlinked_manual_state_dir_evidence_protects_snapshot(tmp_path):
    """A symlinked sibling state dir is still live evidence, not silent emptiness."""
    root = tmp_path / "spool"
    _make_capture_tree(root)
    retired_target = tmp_path / "retired-store"
    _write_file(retired_target / "req-linked.json")
    (root / "retired").symlink_to(retired_target, target_is_directory=True)
    snapshot = _write_file(root / "outbox" / "snapshots" / "req-linked.json")

    report = reap_spool_terminal_residue_with_lock(
        root,
        policy=_policy(orphan_snapshot_min_age_seconds=0),
        now=_future_now(),
    )

    assert snapshot.exists()
    assert report["orphan_snapshots"]["reaped_count"] == 0


def test_unlink_time_state_evidence_blocks_orphan_snapshot_deletion(tmp_path, monkeypatch):
    """Non-atomic scan misses are caught by the per-candidate re-probe before unlink."""
    root = tmp_path / "spool"
    _make_capture_tree(root)
    _write_file(root / "processing" / "req-live.json")
    snapshot = _write_file(root / "outbox" / "snapshots" / "req-live.json")

    monkeypatch.setattr(
        "dendrite.spool_retention._protected_capture_filenames",
        lambda _root: (set(), True),
    )

    report = reap_spool_terminal_residue_with_lock(
        root,
        policy=_policy(orphan_snapshot_min_age_seconds=0),
        now=_future_now(),
    )

    assert snapshot.exists()
    assert report["orphan_snapshots"]["reaped_count"] == 0
    assert report["orphan_snapshots"]["race_skipped_count"] == 1


def test_retention_does_not_reclaim_lock_with_live_holder_pid(tmp_path):
    """TTL-expired but live-PID lock: drains may reclaim it, destructive retention must not."""
    root = tmp_path / "spool"
    _make_capture_tree(root)
    snapshot = _write_file(root / "outbox" / "snapshots" / "orphan.json")

    lock_path = root / DRAIN_LOCK_FILENAME
    metadata = json.dumps(
        {
            "schema_version": "dendrite_drain_lock.v1",
            "pid": os.getpid(),
            "acquired_at": "2020-01-01T00:00:00+00:00",
            "acquired_epoch": time.time() - 10 * 600,
            "ttl_seconds": 600.0,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        os.write(fd, metadata)
        os.fsync(fd)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = reap_spool_terminal_residue_with_lock(
            root,
            policy=_policy(orphan_snapshot_min_age_seconds=0),
        )
    finally:
        os.close(fd)

    assert report["status"] == "already_running"
    assert report["mutation_performed"] is False
    assert snapshot.exists()


def test_retention_renews_lock_lease_during_execution(tmp_path, monkeypatch):
    """Reverse TTL race: retention renews the lease so drains cannot reclaim mid-run."""
    root = tmp_path / "spool"
    _make_capture_tree(root)
    for index in range(5):
        _write_file(root / "acked" / f"old-{index}.json")

    refreshes = []
    real_refresh = DrainLock.refresh

    def spy_refresh(self):
        refreshes.append(1)
        return real_refresh(self)

    monkeypatch.setattr(DrainLock, "refresh", spy_refresh)

    report = reap_spool_terminal_residue_with_lock(
        root,
        policy=_policy(acked_max_age_seconds=0),
        now=_future_now(),
    )

    assert report["status"] == "ok"
    assert report["acked"]["reaped_count"] == 5
    assert len(refreshes) >= 1
