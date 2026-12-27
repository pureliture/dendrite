"""Spool 단위 drain 락 및 stale lock 안전 회수 (§2.1 계약).

- ``flock(LOCK_EX|LOCK_NB)`` + PID/TTL JSON 메타데이터(0600).
- 정상 해제는 ``ftruncate(0)`` + ``fsync`` 후 unlock/close 하며 락 파일을
  ``unlink``하지 않는다(POSIX flock unlink-race 차단).
- 분명히 stale한(죽은 PID / TTL 만료 / 손상) held 락만 reclaim 락 +
  double-check + temp 파일 ``os.replace`` 원자 교체로 회수한다.
시간/프로세스 생존 판정은 주입 가능해 테스트 결정성을 보장한다.
"""

from __future__ import annotations

import fcntl
import json
import math
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

DRAIN_LOCK_FILENAME = ".transcript-drain.lock"
DRAIN_RECLAIM_LOCK_FILENAME = ".transcript-drain.reclaim.lock"
LOCK_SCHEMA_VERSION = "dendrite_drain_lock.v1"
DEFAULT_LOCK_TTL_SECONDS = 600.0
EMPTY_LOCK_GRACE_SECONDS = 5.0

_SCHEMA_VERSION = LOCK_SCHEMA_VERSION
_EMPTY_RECENT_SECONDS = EMPTY_LOCK_GRACE_SECONDS
_MAX_METADATA_BYTES = 65536
_LOCK_FLAGS = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)


@dataclass(frozen=True)
class LockAcquisitionResult:
    acquired: bool
    already_running: bool
    stale_recovered: bool
    stale_reason: str  # "" | "dead_pid" | "ttl_expired" | "corrupt_metadata"


def _default_pid_alive(pid: int) -> bool:
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _valid_positive_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _valid_finite_number(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


class DrainLock:
    def __init__(
        self,
        root: Path | str,
        ttl_seconds: float = DEFAULT_LOCK_TTL_SECONDS,
        *,
        now_fn: Callable[[], float] | None = None,
        pid_alive_fn: Callable[[int], bool] | None = None,
        pid: int | None = None,
    ) -> None:
        if not _valid_finite_number(ttl_seconds) or float(ttl_seconds) <= 0:
            raise ValueError("ttl_seconds must be a positive finite number")
        self.root = Path(root)
        self.ttl_seconds = float(ttl_seconds)
        self._now_fn = now_fn or time.time
        self._pid_alive_fn = pid_alive_fn or _default_pid_alive
        self._pid = pid if pid is not None else os.getpid()
        self._fd: int | None = None
        self._last_result: LockAcquisitionResult | None = None

    @property
    def lock_path(self) -> Path:
        return self.root / DRAIN_LOCK_FILENAME

    @property
    def reclaim_lock_path(self) -> Path:
        return self.root / DRAIN_RECLAIM_LOCK_FILENAME

    # -- 메타데이터 -----------------------------------------------------

    def _metadata_bytes(self, now: float) -> bytes:
        payload = {
            "schema_version": LOCK_SCHEMA_VERSION,
            "pid": self._pid,
            "acquired_at": datetime.fromtimestamp(now, tz=timezone.utc).isoformat(),
            "acquired_epoch": float(now),
            "ttl_seconds": float(self.ttl_seconds),
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")

    @staticmethod
    def _parse_metadata(raw: bytes) -> dict | None:
        """유효 메타데이터 dict를 반환. 손상이면 None."""
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return None
        if not isinstance(parsed, dict):
            return None
        if parsed.get("schema_version") != _SCHEMA_VERSION:
            return None
        if not _valid_positive_int(parsed.get("pid")):
            return None
        if not _valid_finite_number(parsed.get("acquired_epoch")):
            return None
        if not _valid_finite_number(parsed.get("ttl_seconds")):
            return None
        if float(parsed["ttl_seconds"]) <= 0:
            return None
        return parsed

    def _classify(self, meta: dict, now: float) -> str:
        """stale 사유. live면 "" (호출자가 free-flock 불일치는 별도 처리)."""
        if not self._pid_alive_fn(int(meta["pid"])):
            return "dead_pid"
        effective_ttl = min(float(meta["ttl_seconds"]), self.ttl_seconds)
        if now - float(meta["acquired_epoch"]) > effective_ttl:
            return "ttl_expired"
        return ""

    @staticmethod
    def _read_fd(fd: int) -> bytes:
        try:
            return os.pread(fd, _MAX_METADATA_BYTES, 0)
        except (OSError, AttributeError):
            os.lseek(fd, 0, os.SEEK_SET)
            return os.read(fd, _MAX_METADATA_BYTES)

    def _write_metadata(self, fd: int, now: float) -> None:
        data = self._metadata_bytes(now)
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            view = view[written:]
        os.fsync(fd)

    # -- 내부 헬퍼 ------------------------------------------------------

    def _open_lock_file(self) -> int:
        if self.lock_path.is_symlink():
            raise OSError("drain lock file must not be a symlink")
        fd = os.open(self.lock_path, _LOCK_FLAGS, 0o600)
        try:
            os.fchmod(fd, 0o600)
        except BaseException:
            os.close(fd)
            raise
        return fd

    def _held_verdict(self, fd: int, now: float, stat_result: os.stat_result) -> tuple[str, str | None]:
        """flock 경합 시 판정: ("already_running", None) | ("reclaim", reason)."""
        raw = self._read_fd(fd)
        age = now - stat_result.st_mtime
        if not raw.strip():
            if age <= _EMPTY_RECENT_SECONDS:
                return ("already_running", None)
            if age > self.ttl_seconds:
                return ("reclaim", "ttl_expired")
            # 빈 파일 + 경과 ∈ (5s, TTL]: 소유자 생존을 증명할 수 없음.
            # 활성(레거시) 소유자를 빼앗지 않도록 보수적으로 경합 처리.
            return ("already_running", None)
        meta = self._parse_metadata(raw)
        if meta is None:
            if age <= _EMPTY_RECENT_SECONDS:
                return ("already_running", None)
            return ("reclaim", "corrupt_metadata")
        reason = self._classify(meta, now)
        if reason:
            return ("reclaim", reason)
        return ("already_running", None)

    def _double_check(self, orig_fd: int, now: float) -> tuple[str, str | None]:
        """reclaim 락 획득 후 재확인. inode가 교체됐으면 새 파일을 읽는다."""
        try:
            current_stat = os.stat(self.lock_path)
        except OSError:
            return ("reclaim", "corrupt_metadata")
        orig_stat = os.fstat(orig_fd)
        if (current_stat.st_dev, current_stat.st_ino) != (orig_stat.st_dev, orig_stat.st_ino):
            # 다른 회수자가 이미 교체했을 수 있음: 현재 경로 기준으로 재판정.
            if self.lock_path.is_symlink():
                raise OSError("drain lock file must not be a symlink")
            try:
                fresh_fd = os.open(self.lock_path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
            except OSError:
                return ("already_running", None)
            try:
                return self._held_verdict(fresh_fd, now, current_stat)
            finally:
                os.close(fresh_fd)
        return self._held_verdict(orig_fd, now, current_stat)

    def _try_reclaim(self, orig_fd: int, now: float) -> LockAcquisitionResult | None:
        """reclaim 락 경유 원자 교체. 경합 시 이미 already_running 결과 반환,
        성공 시 self._fd(교체된 파일의 fd)를 세팅하고 결과 반환."""
        if self.reclaim_lock_path.is_symlink():
            raise OSError("drain reclaim lock file must not be a symlink")
        reclaim_fd = os.open(self.reclaim_lock_path, _LOCK_FLAGS, 0o600)
        try:
            try:
                os.fchmod(reclaim_fd, 0o600)
                fcntl.flock(reclaim_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return LockAcquisitionResult(False, True, False, "")
            verdict, reason = self._double_check(orig_fd, now)
            if verdict != "reclaim":
                return LockAcquisitionResult(False, True, False, "")
            assert reason is not None
            if self.lock_path.is_symlink():
                raise OSError("drain lock file must not be a symlink")
            temp_name = f".{DRAIN_LOCK_FILENAME}.{self._pid}.{uuid.uuid4().hex}.tmp"
            temp_path = self.root / temp_name
            temp_fd = os.open(
                temp_path,
                os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0),
                0o600,
            )
            try:
                os.fchmod(temp_fd, 0o600)
                fcntl.flock(temp_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self._write_metadata(temp_fd, now)
                os.replace(temp_path, self.lock_path)
            except BaseException:
                os.close(temp_fd)
                temp_path.unlink(missing_ok=True)
                raise
            self._fsync_dir()
            self._fd = temp_fd
            result = LockAcquisitionResult(True, False, True, reason)
            self._last_result = result
            return result
        finally:
            try:
                fcntl.flock(reclaim_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(reclaim_fd)

    def _fsync_dir(self) -> None:
        try:
            dir_fd = os.open(self.root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        except OSError:
            return
        try:
            os.fsync(dir_fd)
        except OSError:
            pass
        finally:
            os.close(dir_fd)

    # -- 공개 API -------------------------------------------------------

    def acquire(self) -> LockAcquisitionResult:
        if self._fd is not None and self._last_result is not None:
            return self._last_result
        if self.root.is_symlink():
            raise OSError("spool root must not be a symlink")
        self.root.mkdir(parents=True, exist_ok=True)
        now = float(self._now_fn())
        fd = self._open_lock_file()
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                verdict, _reason = self._held_verdict(fd, now, os.fstat(fd))
                if verdict != "reclaim":
                    result = LockAcquisitionResult(False, True, False, "")
                    self._last_result = result
                    return result
                reclaimed = self._try_reclaim(fd, now)
                # _try_reclaim 성공 시 self._fd 소유권 이전됨. 실패/경합 시 fd는 아래서 닫음.
                if self._fd is not None:
                    return reclaimed  # type: ignore[return-value]
                assert reclaimed is not None
                self._last_result = reclaimed
                return reclaimed
            previous_raw = self._read_fd(fd)
            stale_recovered = False
            stale_reason = ""
            if previous_raw.strip():
                meta = self._parse_metadata(previous_raw)
                if meta is None:
                    stale_recovered, stale_reason = True, "corrupt_metadata"
                else:
                    reason = self._classify(meta, now)
                    stale_recovered = True
                    # flock이 비어 있는데 메타데이터가 live로 보이는 경우
                    # (PID 재사용 등) 사유 enum 내 불일치 폴백.
                    stale_reason = reason or "corrupt_metadata"
            self._write_metadata(fd, now)
            self._fd = fd
            result = LockAcquisitionResult(True, False, stale_recovered, stale_reason)
            self._last_result = result
            return result
        finally:
            if self._fd is None or self._fd != fd:
                # reclaim 성공 시 fd는 교체된 temp fd로 이전됨; 그 외엔 내 fd 정리.
                if self._fd != fd:
                    try:
                        os.close(fd)
                    except OSError:
                        pass

    def release(self) -> None:
        fd, self._fd = self._fd, None
        self._last_result = None
        if fd is None:
            return
        try:
            # flock 유지 상태에서 truncate+fsync. 파일은 unlink하지 않는다.
            try:
                os.ftruncate(fd, 0)
                os.fsync(fd)
            except OSError:
                pass
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
        finally:
            os.close(fd)

    def refresh(self) -> None:
        """Renew the held lock lease after observed forward progress."""
        fd = self._fd
        if fd is None:
            return
        self._write_metadata(fd, float(self._now_fn()))

    def __enter__(self) -> LockAcquisitionResult:
        return self.acquire()

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.release()
        return False
