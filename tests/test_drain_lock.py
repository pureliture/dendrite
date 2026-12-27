"""DrainLock (§2.1) 결정성 테스트: 시간/PID 생존 주입."""

from __future__ import annotations

import fcntl
import json
import os
import stat
from pathlib import Path

import pytest

from dendrite.drain_lock import (
    DRAIN_LOCK_FILENAME,
    DRAIN_RECLAIM_LOCK_FILENAME,
    DEFAULT_LOCK_TTL_SECONDS,
    DrainLock,
    LockAcquisitionResult,
)

NOW = 1_700_000_000.0


def _lock(root: Path, *, alive: bool = True, now: float = NOW, ttl: float = 600.0) -> DrainLock:
    return DrainLock(
        root,
        ttl_seconds=ttl,
        now_fn=lambda: now,
        pid_alive_fn=lambda pid: alive,
    )


def _write_metadata(path: Path, *, pid: int = 424242, epoch: float = NOW, ttl: float = 600.0) -> bytes:
    raw = json.dumps(
        {
            "schema_version": "dendrite_drain_lock.v1",
            "pid": pid,
            "acquired_at": "2023-11-14T22:13:20+00:00",
            "acquired_epoch": epoch,
            "ttl_seconds": ttl,
        },
        sort_keys=True,
    ).encode()
    path.write_bytes(raw)
    os.chmod(path, 0o600)
    return raw


def _hold_flock(path: Path) -> int:
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return fd


def _read_metadata(path: Path) -> dict:
    return json.loads(path.read_bytes())


def test_constants():
    assert DRAIN_LOCK_FILENAME == ".transcript-drain.lock"
    assert DRAIN_RECLAIM_LOCK_FILENAME == ".transcript-drain.reclaim.lock"
    assert DEFAULT_LOCK_TTL_SECONDS == 600.0


def test_acquire_writes_metadata_0600(tmp_path: Path):
    lock = _lock(tmp_path)
    result = lock.acquire()
    try:
        assert result == LockAcquisitionResult(True, False, False, "")
        meta = _read_metadata(lock.lock_path)
        assert meta["schema_version"] == "dendrite_drain_lock.v1"
        assert meta["pid"] == os.getpid()
        assert meta["acquired_epoch"] == NOW
        assert meta["ttl_seconds"] == 600.0
        assert meta["acquired_at"]
        assert stat.S_IMODE(os.stat(lock.lock_path).st_mode) == 0o600
    finally:
        lock.release()


def test_refresh_renews_lock_lease(tmp_path: Path):
    now = [NOW]
    lock = DrainLock(
        tmp_path,
        ttl_seconds=600.0,
        now_fn=lambda: now[0],
        pid_alive_fn=lambda pid: True,
    )
    assert lock.acquire().acquired
    try:
        assert _read_metadata(lock.lock_path)["acquired_epoch"] == NOW
        now[0] = NOW + 120.0
        lock.refresh()
        assert _read_metadata(lock.lock_path)["acquired_epoch"] == NOW + 120.0
    finally:
        lock.release()


def test_active_lock_already_running(tmp_path: Path):
    first = _lock(tmp_path)
    assert first.acquire().acquired
    try:
        second = _lock(tmp_path)
        result = second.acquire()
        assert result.acquired is False
        assert result.already_running is True
        assert result.stale_recovered is False
        assert result.stale_reason == ""
    finally:
        first.release()


def test_empty_recent_lock_already_running(tmp_path: Path):
    path = tmp_path / DRAIN_LOCK_FILENAME
    path.touch()
    os.utime(path, (NOW, NOW))
    fd = _hold_flock(path)
    try:
        os.utime(path, (NOW, NOW))
        result = _lock(tmp_path).acquire()
        assert result.already_running is True
        assert result.stale_recovered is False
    finally:
        os.close(fd)


def test_dead_pid_recovered_on_free_lock(tmp_path: Path):
    lock_path = tmp_path / DRAIN_LOCK_FILENAME
    _write_metadata(lock_path, pid=424242, epoch=NOW)
    lock = _lock(tmp_path, alive=False)
    result = lock.acquire()
    try:
        assert result.acquired is True
        assert result.stale_recovered is True
        assert result.stale_reason == "dead_pid"
        assert _read_metadata(lock_path)["pid"] == os.getpid()
    finally:
        lock.release()


def test_dead_pid_held_lock_reclaimed(tmp_path: Path):
    lock_path = tmp_path / DRAIN_LOCK_FILENAME
    _write_metadata(lock_path, pid=424242, epoch=NOW)
    fd = _hold_flock(lock_path)
    inode_before = os.stat(lock_path).st_ino
    try:
        lock = _lock(tmp_path, alive=False)
        result = lock.acquire()
        try:
            assert result.acquired is True
            assert result.stale_recovered is True
            assert result.stale_reason == "dead_pid"
            assert os.stat(lock_path).st_ino != inode_before
        finally:
            lock.release()
    finally:
        os.close(fd)


def test_ttl_expired_held_lock_reclaimed(tmp_path: Path):
    lock_path = tmp_path / DRAIN_LOCK_FILENAME
    _write_metadata(lock_path, pid=424242, epoch=NOW - 1000.0, ttl=600.0)
    fd = _hold_flock(lock_path)
    inode_before = os.stat(lock_path).st_ino
    try:
        lock = _lock(tmp_path, alive=True)
        result = lock.acquire()
        try:
            assert result.acquired is True
            assert result.stale_recovered is True
            assert result.stale_reason == "ttl_expired"
            assert os.stat(lock_path).st_ino != inode_before
            assert _read_metadata(lock_path)["acquired_epoch"] == NOW
        finally:
            lock.release()
    finally:
        os.close(fd)


def test_ttl_expired_on_free_lock(tmp_path: Path):
    _write_metadata(tmp_path / DRAIN_LOCK_FILENAME, epoch=NOW - 1000.0, ttl=600.0)
    lock = _lock(tmp_path, alive=True)
    result = lock.acquire()
    try:
        assert result.stale_recovered is True
        assert result.stale_reason == "ttl_expired"
    finally:
        lock.release()


def test_corrupt_metadata_recovered_on_free_lock(tmp_path: Path):
    (tmp_path / DRAIN_LOCK_FILENAME).write_bytes(b"not-json{")
    lock = _lock(tmp_path)
    result = lock.acquire()
    try:
        assert result.acquired is True
        assert result.stale_recovered is True
        assert result.stale_reason == "corrupt_metadata"
        # 복구 후 유효 메타데이터로 교체됨
        assert _read_metadata(lock.lock_path)["pid"] == os.getpid()
    finally:
        lock.release()


def test_corrupt_metadata_held_lock_reclaimed(tmp_path: Path):
    lock_path = tmp_path / DRAIN_LOCK_FILENAME
    lock_path.write_bytes(b"\xff\xfe garbage")
    fd = _hold_flock(lock_path)
    try:
        os.utime(lock_path, (NOW - 100.0, NOW - 100.0))
        lock = _lock(tmp_path)
        result = lock.acquire()
        try:
            assert result.acquired is True
            assert result.stale_recovered is True
            assert result.stale_reason == "corrupt_metadata"
        finally:
            lock.release()
    finally:
        os.close(fd)


def test_symlink_lock_rejected(tmp_path: Path):
    target = tmp_path / "target.txt"
    target.write_bytes(b"original")
    (tmp_path / DRAIN_LOCK_FILENAME).symlink_to(target)
    with pytest.raises(OSError):
        _lock(tmp_path).acquire()
    assert target.read_bytes() == b"original"


def test_release_keeps_inode_and_truncates(tmp_path: Path):
    lock = _lock(tmp_path)
    assert lock.acquire().acquired
    inode_before = os.stat(lock.lock_path).st_ino
    lock.release()
    assert lock.lock_path.exists()
    assert os.stat(lock.lock_path).st_ino == inode_before
    assert lock.lock_path.read_bytes() == b""
    # 재획득 시 빈 파일이므로 stale 복구 아님
    result = lock.acquire()
    try:
        assert result.acquired is True
        assert result.stale_recovered is False
    finally:
        lock.release()


def test_reclaim_contention_already_running(tmp_path: Path):
    lock_path = tmp_path / DRAIN_LOCK_FILENAME
    original = _write_metadata(lock_path, pid=424242, epoch=NOW)
    main_fd = _hold_flock(lock_path)
    reclaim_fd = _hold_flock(tmp_path / DRAIN_RECLAIM_LOCK_FILENAME)
    try:
        result = _lock(tmp_path, alive=False).acquire()
        assert result.acquired is False
        assert result.already_running is True
        assert result.stale_recovered is False
        # 경합 중 원본 메타데이터는 건드리지 않음
        assert lock_path.read_bytes() == original
    finally:
        os.close(reclaim_fd)
        os.close(main_fd)


def test_context_manager(tmp_path: Path):
    lock = _lock(tmp_path)
    with lock as result:
        assert result.acquired is True
        assert lock.lock_path.read_bytes()
    assert lock.lock_path.read_bytes() == b""


def test_live_held_lock_within_ttl_not_reclaimed(tmp_path: Path):
    lock_path = tmp_path / DRAIN_LOCK_FILENAME
    _write_metadata(lock_path, pid=424242, epoch=NOW - 10.0, ttl=600.0)
    fd = _hold_flock(lock_path)
    inode_before = os.stat(lock_path).st_ino
    try:
        result = _lock(tmp_path, alive=True).acquire()
        assert result.already_running is True
        assert result.stale_recovered is False
        assert os.stat(lock_path).st_ino == inode_before
    finally:
        os.close(fd)


def test_symlink_spool_root_rejected(tmp_path: Path):
    real_root = tmp_path / "real-spool"
    real_root.mkdir()
    link_root = tmp_path / "link-spool"
    link_root.symlink_to(real_root, target_is_directory=True)
    with pytest.raises(OSError, match="symlink"):
        _lock(link_root).acquire()


def test_drain_recovers_dead_pid_lock_and_quarantines_corrupt_poison_pill(tmp_path: Path):
    from dendrite.capture_spool import TranscriptCaptureSpool
    from dendrite.transcript_drain import drain_transcript_spool_once

    class _DummyIngress:
        def enqueue_document(self, **_kwargs):
            return {"status": "queued"}

    spool = TranscriptCaptureSpool(tmp_path / "spool")
    # 1. Poison-pill corrupt JSON & non-UTF8 bytes in pending must quarantine without crash loop
    corrupt_json = spool.root / "pending" / "corrupt.json"
    corrupt_json.write_bytes(b"{broken-json")
    non_utf8 = spool.root / "pending" / "binary.json"
    non_utf8.write_bytes(b"\xff\xfe\x00\x01")

    # 2. Dead PID metadata on lock file should be recovered
    _write_metadata(spool.root / DRAIN_LOCK_FILENAME, pid=999_999_999, epoch=NOW)

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=_DummyIngress(),
        target_profile="index-transcript-memory",
        max_items=20,
    )

    assert report["stale_lock_recovered"] is True
    assert report["stale_lock_reason"] == "dead_pid"
    assert report["quarantined_count"] == 2
    assert spool.depth_counts() == {"pending": 0, "processing": 0, "acked": 0, "quarantine": 2}
    assert (spool.root / "quarantine" / "corrupt.json").read_bytes() == b"{broken-json"
    assert (spool.root / "quarantine" / "binary.json").read_bytes() == b"\xff\xfe\x00\x01"

    # Next tick runs cleanly as idle without crash loop
    second = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=_DummyIngress(),
        target_profile="index-transcript-memory",
        max_items=20,
    )
    assert second["status"] == "idle"
    assert second["attempted_count"] == 0


def test_drain_teardown_race_follow_up_pass_drains_late_arrival(tmp_path: Path, monkeypatch):
    from dendrite.capture_spool import TranscriptCaptureSpool
    from dendrite.providers.normalize import normalize_provider_capture_request
    from dendrite.transcript_drain import drain_transcript_spool_once

    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    sessions = tmp_path / "sessions"
    sessions.mkdir()
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    src1 = sessions / "s1.jsonl"
    src2 = sessions / "s2.jsonl"
    src1.write_text('{"role":"user","content":"one"}\n', encoding="utf-8")
    src2.write_text('{"role":"user","content":"two"}\n', encoding="utf-8")
    req1 = normalize_provider_capture_request(
        "codex",
        {"hook_event_name": "Stop", "session_id": "s1", "transcript_path": str(src1), "cwd": "/Users/example/Projects/neurons"},
        project="dendrite",
    )
    req2 = normalize_provider_capture_request(
        "codex",
        {"hook_event_name": "Stop", "session_id": "s2", "transcript_path": str(src2), "cwd": "/Users/example/Projects/neurons"},
        project="dendrite",
    )
    spool.enqueue(req1)

    class _LateArrivalIngress:
        def __init__(self):
            self.calls = 0

        def enqueue_document(self, **_kwargs):
            self.calls += 1
            if self.calls == 1:
                spool.enqueue(req2)
            return {"status": "queued"}

    ingress = _LateArrivalIngress()
    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=20,
    )

    assert report["status"] == "queued"
    assert report["queued_count"] == 2
    assert spool.depth_counts()["acked"] == 2
    assert spool.depth_counts()["pending"] == 0
