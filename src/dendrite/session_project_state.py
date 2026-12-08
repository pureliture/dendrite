"""Session-scoped canonical project state for capture normalization.

The state is private local client state. It is keyed only by the public session
hash and stores the canonical project label plus the provenance of the first
workspace-backed observation; it never stores raw session ids or paths.
"""
from __future__ import annotations

import json
import os
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

try:
    import fcntl
except ImportError:  # pragma: no cover - dendrite's supported runtime is POSIX/macOS
    fcntl = None

SESSION_PROJECT_STATE_SCHEMA = "dendrite_session_project_state.v1"


def default_hermes_session_project_state_path(spool_root: str | Path) -> Path:
    return Path(spool_root) / "state" / "hermes-session-projects.json"


class SessionProjectStore:
    """Small first-write-wins JSON map guarded by a local file lock."""

    def __init__(self, path: str | Path):
        self.path = Path(path)

    def get(self, session_id_hash: str) -> dict | None:
        # Reads are lockless and non-creating: state writes use atomic rename, so
        # a reader either sees the previous complete file or the next one.
        if not self.path.is_file() or self.path.is_symlink():
            return None
        return self._get_unlocked(session_id_hash)

    def get_or_put(
        self,
        session_id_hash: str,
        *,
        project: str,
        source_provenance: str,
        record: bool = True,
    ) -> tuple[dict | None, bool]:
        """Return ``(record, existed)`` atomically under the state lock."""
        with self._locked():
            existing = self._get_unlocked(session_id_hash)
            if existing is not None:
                return existing, True
            if not record:
                return None, False
            created = {
                "project": str(project or ""),
                "source_provenance": str(source_provenance or ""),
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
            if not created["project"]:
                return None, False
            state = self._read_unlocked()
            projects = state.setdefault("projects", {})
            projects[session_id_hash] = created
            self._write_unlocked(state)
            return created, False

    @contextmanager
    def _locked(self):
        self._validate_paths()
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self.path.parent, 0o700)
        lock_path = self.path.with_name(self.path.name + ".lock")
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            os.chmod(lock_path, 0o600)
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                if fcntl is not None:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _validate_paths(self) -> None:
        if self.path.is_symlink():
            raise ValueError("session project state path must not be a symlink")
        parent = self.path.parent
        if parent.exists() and parent.is_symlink():
            raise ValueError("session project state directory must not be a symlink")

    def _get_unlocked(self, session_id_hash: str) -> dict | None:
        if not isinstance(session_id_hash, str) or not session_id_hash.startswith("sha256:"):
            return None
        state = self._read_unlocked()
        projects = state.get("projects")
        if not isinstance(projects, dict):
            return None
        record = projects.get(session_id_hash)
        if not isinstance(record, dict):
            return None
        project = record.get("project")
        if not isinstance(project, str) or not project:
            return None
        return dict(record)

    def _read_unlocked(self) -> dict:
        try:
            with self.path.open("r", encoding="utf-8") as handle:
                state = json.load(handle)
        except FileNotFoundError:
            return {"schema_version": SESSION_PROJECT_STATE_SCHEMA, "projects": {}}
        except (OSError, json.JSONDecodeError):
            return {"schema_version": SESSION_PROJECT_STATE_SCHEMA, "projects": {}}
        if not isinstance(state, dict):
            return {"schema_version": SESSION_PROJECT_STATE_SCHEMA, "projects": {}}
        if not isinstance(state.get("projects"), dict):
            state["projects"] = {}
        state["schema_version"] = SESSION_PROJECT_STATE_SCHEMA
        return state

    def _write_unlocked(self, state: dict) -> None:
        temp_path = self.path.with_name(f".{self.path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        fd = os.open(temp_path, flags, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(state, handle, sort_keys=True, separators=(",", ":"))
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(temp_path, 0o600)
            os.replace(temp_path, self.path)
            os.chmod(self.path, 0o600)
        except Exception:
            try:
                temp_path.unlink(missing_ok=True)
            finally:
                raise
