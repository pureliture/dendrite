"""Hermes raw catch-up safety net: spool sessions missing from the raw spool."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from dendrite import cli as dendrite_cli
from dendrite.raw_cli import catchup_main
from dendrite.raw_spool import RawArchiveSpool, build_capture_request

MACHINE = "test-machine"


def _make_store(db_path: Path, session_ids: list[str]) -> Path:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "CREATE TABLE messages (session_id TEXT, role TEXT, content TEXT, timestamp REAL)"
        )
        for sid in session_ids:
            conn.execute(
                "INSERT INTO messages VALUES (?, 'user', 'hello', 1.0)", (sid,)
            )
        conn.commit()
    finally:
        conn.close()
    return db_path


@pytest.fixture()
def hermes_home(tmp_path):
    home = tmp_path / ".hermes"
    _make_store(home / "state.db", ["s-pending", "s-acked", "s-missed"])
    _make_store(home / "profiles" / "metis" / "state.db", ["s-metis-missed"])
    return home


@pytest.fixture()
def spool(tmp_path, hermes_home):
    root = tmp_path / "raw-spool"
    archive = RawArchiveSpool(root)
    for session_id, db in (
        ("s-pending", hermes_home / "state.db"),
        ("s-acked", hermes_home / "state.db"),
    ):
        request = build_capture_request(
            provider="hermes",
            source_path=str(db),
            session_id=session_id,
            machine_id=MACHINE,
            allowed_roots=[hermes_home],
        )
        path, _ = archive.enqueue(request)
        if session_id == "s-acked":
            archive.ack(path)
    return root


def _run(hermes_home, spool_root, *extra) -> tuple[int, dict]:
    argv = [
        "--spool", str(spool_root),
        "--hermes-home", str(hermes_home),
        "--machine-id", MACHINE,
        "--allowed-root", str(hermes_home),
        *extra,
    ]
    return catchup_main(argv)


def _pending_ids(spool_root) -> set[str]:
    archive = RawArchiveSpool(spool_root)
    return {
        archive.read_payload(p)["session_id"] for p in archive.files("pending")
    }


def test_catchup_spools_only_missing_sessions(hermes_home, spool, capsys):
    rc = _run(hermes_home, spool)
    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["status"] == "ok"
    assert report["provider"] == "hermes"
    assert report["truncated"] is False
    assert report["profiles"]["default"] == {
        "found": 3, "spooled": 1, "deduplicated": 2, "rejected": 0,
    }
    assert report["profiles"]["metis"]["spooled"] == 1
    assert _pending_ids(spool) == {"s-pending", "s-missed", "s-metis-missed"}
    # Token-only output: no raw session ids or source paths leak.
    dumped = json.dumps(report)
    assert "s-missed" not in dumped
    assert str(hermes_home) not in dumped


def test_catchup_second_run_is_fully_deduplicated(hermes_home, spool, capsys):
    assert _run(hermes_home, spool) == 0
    capsys.readouterr()
    rc = _run(hermes_home, spool)
    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["profiles"]["default"]["spooled"] == 0
    assert report["profiles"]["default"]["deduplicated"] == 3
    assert report["profiles"]["metis"]["spooled"] == 0
    assert _pending_ids(spool) == {"s-pending", "s-missed", "s-metis-missed"}


def test_catchup_dry_run_spools_nothing(hermes_home, spool, capsys):
    rc = _run(hermes_home, spool, "--dry-run")
    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["dry_run"] is True
    assert report["profiles"]["default"]["spooled"] == 1
    assert _pending_ids(spool) == {"s-pending"}


def test_catchup_limit_bounds_new_spools(hermes_home, spool, capsys):
    rc = _run(hermes_home, spool, "--limit", "1")
    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert report["truncated"] is True
    total_spooled = sum(p["spooled"] for p in report["profiles"].values())
    assert total_spooled == 1
    assert len(_pending_ids(spool)) == 2


def test_catchup_profile_filter(hermes_home, spool, capsys):
    rc = _run(hermes_home, spool, "--hermes-profile", "metis")
    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert set(report["profiles"]) == {"metis"}
    assert "s-missed" not in _pending_ids(spool)


def test_catchup_rejects_invalid_session_without_aborting(tmp_path, capsys):
    home = tmp_path / ".hermes"
    _make_store(home / "state.db", ["bad session", "s-ok"])
    spool_root = tmp_path / "raw-spool"
    rc = _run(home, spool_root)
    report = json.loads(capsys.readouterr().out)
    assert rc == 0
    default = report["profiles"]["default"]
    assert default["found"] == 2
    assert default["spooled"] == 1
    assert default["rejected"] == 1
    assert default["error_classes"] == {"session_id_invalid": 1} or (
        default["error_classes"] == {"source_unproven": 1}
    )
    assert _pending_ids(spool_root) == {"s-ok"}


def test_catchup_via_dendrite_cli(hermes_home, spool, capsys):
    argv = [
        "raw-archive-catchup",
        "--spool", str(spool),
        "--hermes-home", str(hermes_home),
        "--machine-id", MACHINE,
        "--allowed-root", str(hermes_home),
    ]
    assert dendrite_cli.main(argv) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "ok"
    assert _pending_ids(spool) == {"s-pending", "s-missed", "s-metis-missed"}
