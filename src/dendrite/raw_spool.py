"""Locator-only raw-archive spool, source-path policy, and spool lock.

Capture stores locators only; this module never reads a source body.
Spool files stay 0600 under a raw-only spool root, separate from the
transcript (redacted) spool.
"""
from __future__ import annotations

import fcntl
import getpass
import hashlib
import json
import os
import platform
import re
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from .providers.registry import is_known_provider
from .spool import JsonFileSpool

RAW_CAPTURE_SCHEMA_VERSION = "dendrite_raw_archive_capture.v1"
RAW_SOURCE_ID_ALIASES = ("source_path", "transcript_path", "transcriptPath", "source_locator", "runtime_handle")
LOCK_FILENAME = ".raw-archive-drain.lock"
ENQUEUE_LOCK_FILENAME = ".raw-archive-enqueue.lock"
NOTIFICATIONS_FILENAME = "notifications.jsonl"
STALE_WARNING_FILENAME = "stale-warning.json"
STALE_WARNING_AGE_SECONDS = 24 * 3600

_SAFE_TOKEN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_MACHINE_ID = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_SESSION_ID = re.compile(r"^[^\s\x00-\x1f\x7f]{1,256}$")


class RawSourceRejected(ValueError):
    """Permanent source-path policy rejection; message is a safe token."""


def safe_error_token(value: object, fallback: str = "invalid_request") -> str:
    text = str(value or "")
    return text if _SAFE_TOKEN.match(text) else fallback


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def composite_sqlite_source_id(source_locator_hash: str, session_id_hash: str) -> str:
    """Per-session source identity for SQLite-backed providers.

    A SQLite store holds many sessions, so the store locator alone would
    merge them into one source revision (and widen 409s to the whole DB).
    The raw wire identity is the locator hash bound to the session hash:
    deterministic for the same (store, session), distinct across
    sessions, and never carries the raw session id or path. File
    providers keep the plain locator hash (one file = one source).
    """
    payload = f"sqlite-session-v1\0{source_locator_hash}\0{session_id_hash}".encode("utf-8")
    return sha256_hex(payload)


def default_machine_id() -> str:
    explicit = os.environ.get("DENDRITE_MACHINE_ID") or os.environ.get("RAW_ARCHIVE_MACHINE_ID") or ""
    if explicit:
        return explicit
    seed = f"{platform.node()}\0{getpass.getuser()}".encode("utf-8", "surrogatepass")
    return hashlib.sha256(seed).hexdigest()[:32]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def default_allowed_roots(provider: str) -> list[Path]:
    home = Path.home()
    if provider == "claude":
        explicit = os.environ.get("CLAUDE_CONFIG_DIR")
        base = Path(explicit).expanduser() if explicit else home / ".claude"
        return [base / "projects", base]
    if provider == "gemini":
        return [Path(os.environ.get("GEMINI_HOME") or home / ".gemini").expanduser()]
    if provider == "omp":
        from .providers.locators import default_omp_sessions_dir

        return [default_omp_sessions_dir()]
    if provider == "hermes":
        return [Path(os.environ.get("HERMES_HOME") or home / ".hermes").expanduser()]
    if provider == "codex":
        return [Path(os.environ.get("CODEX_HOME") or home / ".codex").expanduser() / "sessions"]
    if provider == "grok":
        return [Path(os.environ.get("GROK_HOME") or home / ".grok").expanduser() / "sessions"]
    if provider == "opencode":
        explicit_db = os.environ.get("OPENCODE_DB_PATH")
        if explicit_db:
            return [Path(explicit_db).expanduser().parent]
        root = os.environ.get("OPENCODE_HOME") or home / ".local/share/opencode"
        return [Path(root).expanduser()]
    if provider == "devin":
        from .providers.locators import _devin_sessions_dir_and_anchor

        sessions_dir, _anchor = _devin_sessions_dir_and_anchor()
        return [sessions_dir]
    if provider == "antigravity":
        return [home / ".gemini" / "antigravity"]
    return []


def _absolute(path: Path) -> Path:
    raw = path.expanduser()
    return raw if raw.is_absolute() else Path.cwd() / raw


def validate_source_path(
    provider: str,
    source_path: str | Path,
    *,
    allowed_roots: list[Path | str] | None = None,
) -> Path:
    """Return the resolved source path or raise RawSourceRejected (token msg).

    Metadata only: symlink/realpath checks, never opens or reads the file.
    """
    if not str(source_path or "").strip():
        raise RawSourceRejected("source_path_required")
    raw = _absolute(Path(str(source_path)))
    if raw.is_symlink():
        raise RawSourceRejected("source_symlink")
    roots = [_absolute(Path(str(r))) for r in (allowed_roots or default_allowed_roots(provider))]
    if not roots:
        raise RawSourceRejected("source_unproven")
    # Intermediate symlink check for components below a lexically matching
    # root (the caller's stated tree). The realpath prefix check below is
    # the authority when the root itself is reached through an alias.
    for root in roots:
        if raw == root or root in raw.parents:
            current = root
            for part in raw.relative_to(root).parts:
                current = current / part
                if current.is_symlink():
                    raise RawSourceRejected("source_symlink")
            break
    resolved = raw.resolve()
    for root in roots:
        resolved_root = root.resolve()
        if resolved == resolved_root or resolved_root in resolved.parents:
            return resolved
    raise RawSourceRejected("source_outside_allowed_root")


def build_capture_request(
    *,
    provider: str,
    source_path: str | Path,
    session_id: str,
    machine_id: str | None = None,
    allowed_roots: list[Path | str] | None = None,
    observed_at: str | None = None,
    source_payload: dict | None = None,
) -> dict:
    """Build a locator-only capture payload. Never reads the source body."""
    if not is_known_provider(provider):
        raise ValueError("source_unproven")
    session = str(session_id or "")
    if not _SESSION_ID.match(session):
        raise ValueError("session_id_invalid")
    machine = str(machine_id or default_machine_id())
    if not _MACHINE_ID.match(machine):
        raise ValueError("machine_id_invalid")
    if not str(source_path or "").strip():
        # Session-only live payload (SQLite providers): resolve the
        # default store path from migrate_roots defaults; "" fails
        # closed in validate_source_path below.
        from .raw_source_adapters import resolve_default_raw_source_path

        source_path = resolve_default_raw_source_path(provider, source_payload or {})
        if not str(source_path or "").strip():
            raise ValueError("source_path_required")
    lexical = _absolute(Path(str(source_path)))
    resolved = validate_source_path(provider, lexical, allowed_roots=allowed_roots)
    return {
        "schema_version": RAW_CAPTURE_SCHEMA_VERSION,
        "provider": provider,
        "machine_id": machine,
        "session_id": session,
        "session_id_hash": sha256_hex(f"{provider}\0{session}".encode("utf-8")),
        "source_path": str(lexical),
        "source_locator_hash": sha256_hex(str(resolved).encode("utf-8")),
        "observed_at": observed_at or utc_now_iso(),
        "attempts": 0,
    }


def validate_capture_request(request: dict) -> None:
    if not isinstance(request, dict):
        raise ValueError("invalid_capture_request")
    if request.get("schema_version") != RAW_CAPTURE_SCHEMA_VERSION:
        raise ValueError("invalid_capture_request")
    provider = str(request.get("provider") or "")
    if not is_known_provider(provider):
        raise ValueError("source_unproven")
    if not _MACHINE_ID.match(str(request.get("machine_id") or "")):
        raise ValueError("machine_id_invalid")
    if not _SESSION_ID.match(str(request.get("session_id") or "") or str(request.get("session_id_hash") or "")):
        raise ValueError("session_id_invalid")
    if not str(request.get("source_path") or "").strip():
        raise ValueError("source_path_required")
    locator_hash = str(request.get("source_locator_hash") or "")
    if not re.fullmatch(r"[0-9a-f]{64}", locator_hash):
        raise ValueError("invalid_capture_request")
    try:
        attempts = int(request.get("attempts") or 0)
    except (TypeError, ValueError):
        raise ValueError("invalid_capture_request") from None
    if attempts < 0:
        raise ValueError("invalid_capture_request")


class RawArchiveSpool:
    """Raw-only JsonFileSpool wrapper with dedup, lock, and notifications."""

    SUBDIRS = ("pending", "processing", "acked", "quarantine")

    def __init__(self, root: Path | str):
        self._spool = JsonFileSpool(root, subdirs=self.SUBDIRS, root_label="raw archive spool")
        self.root = self._spool.root

    # -- capture ---------------------------------------------------------
    def enqueue(self, request: dict) -> tuple[Path, bool]:
        """Store a locator-only request; dedup within pending only.

        Returns (path, deduplicated). The same provider+machine+session+
        locator already pending is not spooled twice. A matching entry in
        processing does not dedupe: a fresh pending entry is created so
        source changes made while the claimed entry is in flight are not
        lost when it is acked. A fresh capture after ack/quarantine is
        likewise a new snapshot entry.
        """
        validate_capture_request(request)
        key = (
            request.get("provider"),
            request.get("machine_id"),
            request.get("session_id_hash") or sha256_hex(str(request.get("session_id") or "").encode()),
            request.get("source_locator_hash"),
        )
        with self.acquire_enqueue_lock():
            for subdir in ("pending",):
                for existing in self._spool.files(subdir):
                    try:
                        payload = json.loads(existing.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        continue
                    other = (
                        payload.get("provider"),
                        payload.get("machine_id"),
                        payload.get("session_id_hash"),
                        payload.get("source_locator_hash"),
                    )
                    if other == key:
                        return existing, True
            filename = (
                f"{str(key[3])[:24]}-{str(key[2])[:16]}-{uuid.uuid4().hex[:12]}.json"
            )
            return self._spool.write_json_once(filename, request), False

    # -- drain primitives --------------------------------------------------
    def files(self, subdir: str) -> list[Path]:
        return self._spool.files(subdir)

    def read_payload(self, path: Path) -> dict:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("invalid_spool_entry")
        return payload

    def update(self, path: Path, payload: dict) -> Path:
        return self._spool.replace_json(path, payload)

    def claim_next(self) -> Path:
        with self.acquire_enqueue_lock():
            return self._spool.claim_next(empty_message="no pending raw archive captures")

    def ack(self, path: Path) -> Path:
        return self._spool.ack(path)

    def claim(self, pending_path: Path) -> Path:
        with self.acquire_enqueue_lock():
            return self._spool.move_to(pending_path, "processing")

    def quarantine_with_failure(self, path: Path, failure: dict) -> Path:
        try:
            payload = self.read_payload(path)
        except (OSError, ValueError):
            # Corrupt entry: preserve bytes as-is in quarantine instead of
            # crashing the drain loop on every tick (poison entry).
            return self._spool.move_to(path, "quarantine")
        payload.update(failure)
        payload["quarantined_at"] = utc_now_iso()
        self._spool.replace_json(path, payload)
        return self._spool.move_to(path, "quarantine")

    def requeue_with_failure(self, path: Path, failure: dict) -> Path:
        payload = self.read_payload(path)
        payload.update(failure)
        self._spool.replace_json(path, payload)
        return self._spool.move_to(path, "pending")

    def recover_processing(self, *, stale_seconds: float = 0.0) -> int:
        """Return orphaned processing entries to pending (lock holder only)."""
        import time

        now = time.time()
        moved = 0
        for path in self.files("processing"):
            try:
                age = now - path.stat().st_mtime
            except OSError:
                continue
            if age >= stale_seconds:
                self._spool.move_to(path, "pending")
                moved += 1
        return moved

    def depth_counts(self) -> dict[str, int]:
        return self._spool.depth_counts()

    # -- notifications / stale warning ------------------------------------
    def notify(
        self,
        *,
        reason: str,
        source_locator_hash: str = "",
        content_sha256: str = "",
        http_status: int | None = None,
        size_bucket: str = "",
    ) -> None:
        record = {
            "at": utc_now_iso(),
            "reason": safe_error_token(reason, "notification"),
            "source_locator_hash": source_locator_hash or "",
            "content_sha256": content_sha256 or "",
            "http_status": http_status,
        }
        if size_bucket:
            record["size_bucket"] = safe_error_token(size_bucket, "unknown")
        path = self.root / NOTIFICATIONS_FILENAME
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.fchmod(fd, 0o600)
            os.write(fd, (json.dumps(record, sort_keys=True) + "\n").encode("utf-8"))
        finally:
            os.close(fd)

    def read_notifications(self) -> list[dict]:
        path = self.root / NOTIFICATIONS_FILENAME
        if not path.exists():
            return []
        records = []
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                item = json.loads(line)
            except ValueError:
                continue
            if isinstance(item, dict):
                records.append(item)
        return records

    def write_stale_warning(self, *, max_age_seconds: float = STALE_WARNING_AGE_SECONDS) -> int:
        from datetime import datetime as _dt

        now = datetime.now(timezone.utc)
        stale: list[str] = []
        for subdir in ("pending", "processing"):
            for path in self.files(subdir):
                try:
                    payload = self.read_payload(path)
                    observed = str(payload.get("observed_at") or "").replace("Z", "+00:00")
                    when = _dt.fromisoformat(observed)
                    if when.tzinfo is None:
                        when = when.replace(tzinfo=timezone.utc)
                except (OSError, ValueError):
                    continue
                if (now - when).total_seconds() >= max_age_seconds:
                    stale.append(str(payload.get("source_locator_hash") or ""))
        report = {
            "written_at": utc_now_iso(),
            "stale_count": len(stale),
            "source_locator_hashes": sorted(stale),
            "max_age_seconds": max_age_seconds,
        }
        target = self.root / STALE_WARNING_FILENAME
        tmp = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(report, handle, sort_keys=True)
                handle.write("\n")
            os.replace(tmp, target)
            os.chmod(target, 0o600)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
        return len(stale)

    # -- quarantine CLI support -------------------------------------------
    def list_quarantine(self) -> list[dict]:
        entries = []
        for path in self.files("quarantine"):
            try:
                payload = self.read_payload(path)
            except (OSError, ValueError):
                payload = {}
            entries.append(
                {
                    "entry_name": path.name,
                    "source_locator_hash": str(payload.get("source_locator_hash") or ""),
                    "content_sha256": str(payload.get("last_content_sha256") or payload.get("content_sha256") or ""),
                    "reason": safe_error_token(payload.get("last_error_class"), "quarantined"),
                    "http_status": payload.get("last_http_status"),
                    "size_bucket": safe_error_token(payload.get("size_bucket"), "unknown"),
                    "attempts": int(payload.get("attempts") or 0) if str(payload.get("attempts") or 0).isdigit() else 0,
                    "observed_at": str(payload.get("observed_at") or ""),
                }
            )
        return entries

    def requeue_quarantine(
        self, *, entry_names: set[str] | None = None, all_entries: bool = False
    ) -> list[dict]:
        """Move selected quarantine entries back to pending; attempts reset."""
        if not entry_names and not all_entries:
            return []
        moved: list[dict] = []
        for path in self.files("quarantine"):
            if not all_entries and path.name not in (entry_names or set()):
                continue
            try:
                payload = self.read_payload(path)
            except (OSError, ValueError):
                continue
            payload["attempts"] = 0
            payload.pop("last_error_class", None)
            payload.pop("last_http_status", None)
            payload.pop("quarantined_at", None)
            payload.pop("size_bucket", None)
            payload["requeued_at"] = utc_now_iso()
            self._spool.replace_json(path, payload)
            self._spool.move_to(path, "pending")
            moved.append(
                {
                    "entry_name": path.name,
                    "source_locator_hash": str(payload.get("source_locator_hash") or ""),
                }
            )
        return moved

    # -- lock --------------------------------------------------------------
    @property
    def lock_path(self) -> Path:
        return self.root / LOCK_FILENAME

    @property
    def enqueue_lock_path(self) -> Path:
        return self.root / ENQUEUE_LOCK_FILENAME

    @contextmanager
    def acquire_enqueue_lock(self) -> Iterator[None]:
        """Blocking short flock serializing enqueue scan vs claim moves.

        Separate from the drain lock: drain holds ``acquire_lock`` for the
        whole HTTP send (up to the drain timeout), while capture must stay
        within the hook timeout. Lock order is always
        drain.lock -> enqueue.lock, so no deadlock.
        """
        fd = os.open(self.enqueue_lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def lock_is_stale(self, *, ttl_seconds: float = 300.0) -> bool:
        return lock_file_is_stale(self.lock_path, ttl_seconds=ttl_seconds)

    @contextmanager
    def acquire_lock(self) -> Iterator[bool]:
        """Non-blocking flock; yields False when another drain holds it.

        A leftover lock *file* from a dead drain is not a lock: flock is
        released by the kernel on process exit, so acquisition succeeds and
        the metadata is rewritten. Orphaned processing entries are
        recovered by the lock holder (see recover_processing).
        """
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            os.fchmod(fd, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                os.ftruncate(fd, 0)
                os.lseek(fd, 0, os.SEEK_SET)
                meta = json.dumps({"pid": os.getpid(), "started_at": utc_now_iso()}, sort_keys=True)
                os.write(fd, meta.encode("utf-8"))
                yield True
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def lock_file_is_stale(lock_path: Path | str, *, ttl_seconds: float = 300.0) -> bool:
    """True when lock metadata names a dead PID or exceeds the TTL."""
    try:
        meta = json.loads(Path(lock_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    pid = meta.get("pid")
    if isinstance(pid, int) and pid > 0:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            pass  # alive, owned by another user
        except OSError:
            return True
    started = str(meta.get("started_at") or "").replace("Z", "+00:00")
    try:
        when = datetime.fromisoformat(started)
    except ValueError:
        return False
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - when).total_seconds() > ttl_seconds
