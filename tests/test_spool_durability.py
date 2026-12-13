"""NEW-05: directory fsync after rename/link + stale-temp sweeper."""
from __future__ import annotations

import os
import time

import pytest

from dendrite.spool import JsonFileSpool, Spool

_DEAD_PID = 999_999


def _age(path, seconds: float) -> None:
    when = time.time() - seconds
    os.utime(path, (when, when))


def _counting_fsync(monkeypatch):
    calls = {"n": 0}
    real = os.fsync

    def counting(fd):
        calls["n"] += 1
        return real(fd)

    monkeypatch.setattr(os, "fsync", counting)
    return calls


def test_write_replace_and_move_fsync_directories(tmp_path, monkeypatch):
    spool = JsonFileSpool(tmp_path / "spool", subdirs=("pending", "processing", "acked"), root_label="t")
    calls = _counting_fsync(monkeypatch)

    written = spool.write_json_once("item.json", {"v": 1})
    after_write = calls["n"]
    # file fsync inside the temp write + directory fsync after link
    assert after_write >= 2

    spool.replace_json(written, {"v": 2})
    assert calls["n"] > after_write
    after_replace = calls["n"]

    claimed = spool.move_to(written, "processing")
    after_claim = calls["n"]
    # move_to does no file fsync: growth is purely directory fsync(s)
    assert after_claim > after_replace

    spool.move_to(claimed, "acked")
    assert calls["n"] > after_claim


def test_sweep_removes_only_old_dead_owner_temps(tmp_path):
    spool = JsonFileSpool(tmp_path / "spool", subdirs=("pending", "acked"), root_label="t")
    pending = tmp_path / "spool" / "pending"

    stale_dead = pending / f".item.json.{_DEAD_PID}.{'a' * 32}.tmp"
    stale_dead.write_text("crash\n", encoding="utf-8")
    _age(stale_dead, 7200)

    stale_legacy = pending / ".item.json.tmp"  # no embedded PID: age-only
    stale_legacy.write_text("crash\n", encoding="utf-8")
    _age(stale_legacy, 7200)

    fresh_dead = pending / f".fresh.json.{_DEAD_PID}.{'b' * 32}.tmp"
    fresh_dead.write_text("writing\n", encoding="utf-8")  # fresh mtime

    stale_live = pending / f".live.json.{os.getpid()}.{'c' * 32}.tmp"
    stale_live.write_text("mine\n", encoding="utf-8")
    _age(stale_live, 7200)

    keeper = pending / "keep.json"
    keeper.write_text("{}\n", encoding="utf-8")
    _age(keeper, 7200)

    target = tmp_path / "elsewhere.txt"
    target.write_text("target\n", encoding="utf-8")
    link = pending / f".link.json.{_DEAD_PID}.{'d' * 32}.tmp"
    link.symlink_to(target)

    assert spool.sweep_stale_temps() == 2
    assert not stale_dead.exists()
    assert not stale_legacy.exists()
    assert fresh_dead.exists()
    assert stale_live.exists()
    assert keeper.exists()
    assert link.is_symlink() and target.exists()


def test_sweep_respects_min_age_and_never_touches_non_temp(tmp_path):
    spool = JsonFileSpool(tmp_path / "spool", subdirs=("pending",), root_label="t")
    pending = tmp_path / "spool" / "pending"
    old = pending / f".old.json.{_DEAD_PID}.{'e' * 32}.tmp"
    old.write_text("x\n", encoding="utf-8")
    _age(old, 120)

    assert spool.sweep_stale_temps(min_age_seconds=3600) == 0
    assert old.exists()
    assert spool.sweep_stale_temps(min_age_seconds=0) == 1
    assert not old.exists()


def test_sweeper_runs_at_construction(tmp_path):
    root = tmp_path / "spool"
    JsonFileSpool(root, subdirs=("pending",), root_label="t")
    leftover = root / "pending" / f".item.json.{_DEAD_PID}.{'f' * 32}.tmp"
    leftover.write_text("crash\n", encoding="utf-8")
    _age(leftover, 7200)

    reopened = JsonFileSpool(root, subdirs=("pending",), root_label="t")
    assert not leftover.exists()
    assert reopened.last_sweep_removed == 1


def test_sweeper_can_be_disabled_and_spool_wrapper_delegates(tmp_path):
    root = tmp_path / "spool"
    spool = Spool(root)
    leftover = root / "pending" / f".item.json.{_DEAD_PID}.{'0' * 32}.tmp"
    leftover.write_text("crash\n", encoding="utf-8")
    _age(leftover, 7200)

    disabled = JsonFileSpool(root, sweep_stale_temps=False)
    assert leftover.exists()
    assert disabled.last_sweep_removed == 0

    assert spool.sweep_stale_temps() == 1
    assert not leftover.exists()


def test_sweep_rejects_negative_age(tmp_path):
    spool = JsonFileSpool(tmp_path / "spool", subdirs=("pending",), root_label="t")
    with pytest.raises(ValueError):
        spool.sweep_stale_temps(min_age_seconds=-1)
