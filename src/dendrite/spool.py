"""Durable JSON file spool (NEW-05).

Writes fsync the temp file *and* the containing directory after the
atomic link/rename, so a committed entry survives power loss -- a
file fsync alone does not persist the directory entry. Moves between
subdirectories fsync both sides. On construction a conservative
sweeper removes stale ``.*.tmp`` crash leftovers (see
:meth:`JsonFileSpool.sweep_stale_temps`).
"""
from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path

from .events import validate_event

#: Default minimum age before a leftover temp file may be swept. One
#: hour is far beyond any legitimate temp-file lifetime (write+rename
#: is sub-second) yet bounds crash-leftover accumulation to a day-scale.
DEFAULT_STALE_TEMP_MIN_AGE_SECONDS = 3600.0


def _fsync_dir(path: Path) -> None:
    """Best-effort directory fsync; unsupported filesystems are tolerated."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _pid_alive(pid: int) -> bool:
    """Conservative liveness probe: any doubt means "alive"."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except (PermissionError, OverflowError):
        return True
    except OSError:
        return True
    return True


def _temp_owner_pid(name: str) -> int | None:
    """PID embedded in ``.{final}.{pid}.{uuid}.tmp``, else None (legacy)."""
    if not (name.startswith(".") and name.endswith(".tmp")):
        return None
    stem = name[1:-4]
    parts = stem.rsplit(".", 2)
    if len(parts) == 3 and parts[1].isdigit():
        try:
            return int(parts[1])
        except ValueError:  # pragma: no cover - isdigit guard
            return None
    return None


class JsonFileSpool:
    DEFAULT_SUBDIRS = ("pending", "processing", "acked", "quarantine")

    def __init__(
        self,
        root: Path | str,
        *,
        subdirs: tuple[str, ...] | None = None,
        root_label: str = "spool",
        sweep_stale_temps: bool = True,
        stale_temp_min_age_seconds: float = DEFAULT_STALE_TEMP_MIN_AGE_SECONDS,
    ):
        self.root = Path(root)
        self.subdirs = tuple(subdirs or self.DEFAULT_SUBDIRS)
        self.root_label = root_label
        if stale_temp_min_age_seconds < 0:
            raise ValueError("stale temp min age must be non-negative")
        self._stale_temp_min_age_seconds = float(stale_temp_min_age_seconds)
        #: Temp files removed by the most recent sweep (0 before any sweep).
        self.last_sweep_removed = 0
        if self.root.is_symlink():
            raise ValueError(f"{self.root_label} root must not be a symlink")
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self.root, 0o700)
        for name in self.subdirs:
            path = self.root / name
            if path.is_symlink():
                raise ValueError(f"{self.root_label} subdirectory must not be a symlink: {name}")
            path.mkdir(mode=0o700, exist_ok=True)
            os.chmod(path, 0o700)
        # Persist the directory entries just created, then clear crash
        # leftovers from previous processes. Sweep failures (races with
        # a concurrent writer) must never block spool construction.
        _fsync_dir(self.root)
        if sweep_stale_temps:
            try:
                self.sweep_stale_temps(min_age_seconds=self._stale_temp_min_age_seconds)
            except OSError:
                pass

    def write_json_once(
        self,
        filename: str,
        payload: dict,
        *,
        subdir: str = "pending",
        separators: tuple[str, str] | None = None,
    ) -> Path:
        filename = self._validated_filename(filename)
        existing = self.find_existing(filename)
        if existing is not None:
            return existing
        final_path = self._subdir_path(subdir) / filename
        temp_path = self._write_json_temp(final_path, payload, separators=separators)
        try:
            try:
                os.link(temp_path, final_path)
            except FileExistsError:
                existing = self.find_existing(filename)
                if existing is not None:
                    return existing
                raise
            os.chmod(final_path, 0o600)
            _fsync_dir(final_path.parent)
            return final_path
        finally:
            temp_path.unlink(missing_ok=True)

    def replace_json(
        self,
        path: Path | str,
        payload: dict,
        *,
        separators: tuple[str, str] | None = None,
    ) -> Path:
        final_path = Path(path)
        self._assert_managed_path(final_path)
        temp_path = self._write_json_temp(final_path, payload, separators=separators)
        try:
            os.replace(temp_path, final_path)
            os.chmod(final_path, 0o600)
            _fsync_dir(final_path.parent)
        except Exception:
            try:
                temp_path.unlink(missing_ok=True)
            finally:
                raise
        return final_path

    def _write_json_temp(
        self,
        final_path: Path,
        payload: dict,
        *,
        separators: tuple[str, str] | None = None,
    ) -> Path:
        temp_path = final_path.with_name(f".{final_path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        fd = os.open(temp_path, flags, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, sort_keys=True, separators=separators)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(temp_path, 0o600)
        except Exception:
            try:
                temp_path.unlink(missing_ok=True)
            finally:
                raise
        return temp_path

    def find_existing(self, name: str) -> Path | None:
        name = self._validated_filename(name)
        for subdir in self.subdirs:
            candidate = self.root / subdir / name
            if candidate.exists():
                return candidate
        return None

    def files(self, subdir: str) -> list[Path]:
        """Return spool files oldest-first.

        Ordering by mtime (not filename) is required for forward progress: a
        request that is requeued after a partial multipart delivery must go to
        the tail, otherwise the lexicographically-first request monopolises the
        queue head and blocks every other client's transcripts forever.
        """

        def _key(path: Path) -> tuple[float, str]:
            try:
                return (path.stat().st_mtime, path.name)
            except OSError:  # pragma: no cover - raced deletion
                return (0.0, path.name)

        return sorted(self._subdir_path(subdir).glob("*.json"), key=_key)

    def claim_next(self, *, empty_message: str = "no pending spool events") -> Path:
        pending = self.files("pending")
        if not pending:
            raise FileNotFoundError(empty_message)
        return self.move_to(pending[0], "processing")

    def ack(self, processing_path: Path | str) -> Path:
        return self.move_to(processing_path, "acked")

    def quarantine(self, processing_path: Path | str) -> Path:
        return self.move_to(processing_path, "quarantine")

    def move_to(self, source_path: Path | str, subdir: str) -> Path:
        target_dir = self._subdir_path(subdir)
        source = Path(source_path)
        self._assert_managed_path(source)
        target = target_dir / source.name
        os.replace(source, target)
        os.chmod(target, 0o600)
        _fsync_dir(target_dir)
        if source.parent != target_dir:
            _fsync_dir(source.parent)
        return target

    def sweep_stale_temps(
        self,
        *,
        min_age_seconds: float = DEFAULT_STALE_TEMP_MIN_AGE_SECONDS,
        now: float | None = None,
    ) -> int:
        """Remove crash-leftover temp files; return how many were removed.

        Conservative policy -- a file is unlinked only when *all* hold:

        - it sits directly in a managed subdirectory, is a regular
          non-symlink file, and matches the temp pattern
          (``.*.tmp``) written by :meth:`_write_json_temp`;
        - its mtime is older than ``min_age_seconds`` (default 1h);
        - if the name embeds a writer PID, that PID is dead (a live
          owner -- including this process -- is never swept, however
          old the file looks);
        - re-stat immediately before unlink shows the same
          mtime/size as the scan, i.e. nobody is still writing it.

        Anything ambiguous is kept. Non-temp files are never touched.
        """
        if min_age_seconds < 0:
            raise ValueError("stale temp min age must be non-negative")
        cutoff = (time.time() if now is None else now) - float(min_age_seconds)
        removed = 0
        for subdir in self.subdirs:
            directory = self.root / subdir
            try:
                entries = list(directory.iterdir())
            except OSError:
                continue
            swept_here = False
            for candidate in entries:
                name = candidate.name
                if not (name.startswith(".") and name.endswith(".tmp")):
                    continue
                try:
                    if candidate.is_symlink() or not candidate.is_file():
                        continue
                    scanned = candidate.stat()
                except OSError:
                    continue
                if scanned.st_mtime > cutoff:
                    continue
                owner_pid = _temp_owner_pid(name)
                if owner_pid is not None and _pid_alive(owner_pid):
                    continue
                try:
                    current = candidate.stat()
                except OSError:
                    continue
                if (current.st_mtime_ns, current.st_size) != (scanned.st_mtime_ns, scanned.st_size):
                    continue
                try:
                    candidate.unlink()
                except OSError:
                    continue
                removed += 1
                swept_here = True
            if swept_here:
                _fsync_dir(directory)
        self.last_sweep_removed = removed
        return removed

    def depth_counts(self) -> dict[str, int]:
        return {name: len(self.files(name)) for name in self.subdirs}

    def _subdir_path(self, subdir: str) -> Path:
        if subdir not in self.subdirs:
            raise ValueError(f"unsupported spool subdirectory: {subdir}")
        return self.root / subdir

    def _assert_managed_path(self, path: Path) -> None:
        if path.parent not in {self.root / subdir for subdir in self.subdirs}:
            raise ValueError("spool path must be inside a managed subdirectory")

    def _validated_filename(self, filename: str) -> str:
        name = str(filename or "")
        if not name or name in {".", ".."} or "/" in name or "\\" in name or Path(name).name != name:
            raise ValueError("spool filename must be a file name")
        return name


class Spool:
    SUBDIRS = JsonFileSpool.DEFAULT_SUBDIRS

    def __init__(self, root: Path | str):
        self._spool = JsonFileSpool(root, subdirs=self.SUBDIRS, root_label="spool")
        self.root = self._spool.root
        self.subdirs = self._spool.subdirs
        self.root_label = self._spool.root_label

    def enqueue(self, event: dict) -> Path:
        validate_event(event)
        name = f"{event['event_id']}.json"
        return self.write_json_once(name, event)

    def _find_existing(self, name: str) -> Path | None:
        return self.find_existing(name)

    def write_json_once(
        self,
        filename: str,
        payload: dict,
        *,
        subdir: str = "pending",
        separators: tuple[str, str] | None = None,
    ) -> Path:
        return self._spool.write_json_once(filename, payload, subdir=subdir, separators=separators)

    def replace_json(
        self,
        path: Path | str,
        payload: dict,
        *,
        separators: tuple[str, str] | None = None,
    ) -> Path:
        return self._spool.replace_json(path, payload, separators=separators)

    def find_existing(self, name: str) -> Path | None:
        return self._spool.find_existing(name)

    def files(self, subdir: str) -> list[Path]:
        return self._spool.files(subdir)

    def claim_next(self, *, empty_message: str = "no pending spool events") -> Path:
        return self._spool.claim_next(empty_message=empty_message)

    def ack(self, processing_path: Path | str) -> Path:
        return self._spool.ack(processing_path)

    def quarantine(self, processing_path: Path | str) -> Path:
        return self._spool.quarantine(processing_path)

    def move_to(self, source_path: Path | str, subdir: str) -> Path:
        return self._spool.move_to(source_path, subdir)

    def depth_counts(self) -> dict[str, int]:
        return self._spool.depth_counts()

    def sweep_stale_temps(self, *, min_age_seconds: float = DEFAULT_STALE_TEMP_MIN_AGE_SECONDS) -> int:
        return self._spool.sweep_stale_temps(min_age_seconds=min_age_seconds)
