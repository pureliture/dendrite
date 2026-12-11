"""Per-machine raw-archive ingress credential (0600 file or Keychain).

This credential authenticates only to the raw-archive ingress lane. It is
deliberately separate from any storage credential: this module never
reads storage/backend secrets from the environment or config, and the
token is never returned by status output or written to logs.
"""
from __future__ import annotations

import json
import os
import secrets
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .raw_spool import _MACHINE_ID, default_machine_id, utc_now_iso

DEFAULT_SERVICE = "dendrite-raw-archive"
ENV_CREDENTIAL_FILE = "DENDRITE_RAW_ARCHIVE_CREDENTIAL_FILE"


class CredentialMissing(RuntimeError):
    pass


@dataclass
class MachineCredential:
    machine_id: str
    token: str
    generation: int = 1
    revoked: bool = False
    created_at: str = ""
    rotated_at: str = ""


def default_credential_path() -> Path:
    explicit = os.environ.get(ENV_CREDENTIAL_FILE) or os.environ.get("RAW_ARCHIVE_CREDENTIAL_FILE") or ""
    if explicit:
        return Path(explicit).expanduser()
    return Path.home() / ".config" / "dendrite" / "raw-archive-credential.json"


def _generate_token() -> str:
    return secrets.token_urlsafe(32)


def _meta_of(record: dict) -> dict:
    return {
        "machine_id": str(record.get("machine_id") or ""),
        "generation": int(record.get("generation") or 1),
        "revoked": bool(record.get("revoked")),
        "created_at": str(record.get("created_at") or ""),
        "rotated_at": str(record.get("rotated_at") or ""),
    }


class RawCredentialStore:
    """File (0600 JSON) or Keychain token store with rotate/revoke."""

    def __init__(
        self,
        path: Path | str | None = None,
        *,
        backend: str = "file",
        service: str = DEFAULT_SERVICE,
        runner: Callable[..., subprocess.CompletedProcess] | None = None,
    ):
        if backend not in {"file", "keychain"}:
            raise ValueError("credential_backend_invalid")
        self.path = Path(path).expanduser() if path else default_credential_path()
        self.backend = backend
        self.service = service
        self._runner = runner or subprocess.run

    # -- file backend ------------------------------------------------------
    def _read_file_record(self) -> dict | None:
        if not self.path.exists():
            return None
        mode = self.path.stat().st_mode & 0o777
        if mode & 0o077:
            raise CredentialMissing("credential_file_permissions")
        try:
            record = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise CredentialMissing("credential_unreadable") from None
        return record if isinstance(record, dict) else None

    def _write_file_record(self, record: dict) -> None:
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(self.path.parent, 0o700)
        tmp = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(record, handle, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self.path)
            os.chmod(self.path, 0o600)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise

    # -- keychain backend ----------------------------------------------------
    def _meta_path(self) -> Path:
        return self.path.with_name(self.path.name + ".meta.json")

    def _read_meta(self) -> dict:
        path = self._meta_path()
        if not path.exists():
            return {}
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        return record if isinstance(record, dict) else {}

    def _write_meta(self, record: dict) -> None:
        path = self._meta_path()
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(path.parent, 0o700)
        tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(record, handle, sort_keys=True)
                handle.write("\n")
            os.replace(tmp, path)
            os.chmod(path, 0o600)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise

    def _keychain_get(self, machine_id: str) -> str:
        result = self._runner(
            ["security", "find-generic-password", "-s", self.service, "-a", machine_id, "-w"],
            capture_output=True, text=True, timeout=10, check=False,
        )
        if result.returncode != 0:
            return ""
        return str(result.stdout or "").strip()

    def _keychain_set(self, machine_id: str, token: str) -> None:
        result = self._runner(
            ["security", "add-generic-password", "-U", "-s", self.service, "-a", machine_id, "-w", token],
            capture_output=True, text=True, timeout=10, check=False,
        )
        if result.returncode != 0:
            raise CredentialMissing("credential_keychain_unavailable")

    def _keychain_delete(self, machine_id: str) -> None:
        self._runner(
            ["security", "delete-generic-password", "-s", self.service, "-a", machine_id],
            capture_output=True, text=True, timeout=10, check=False,
        )

    # -- public API ----------------------------------------------------------
    def load(self) -> MachineCredential | None:
        if self.backend == "keychain":
            meta = self._read_meta()
            if not meta:
                return None
            machine_id = str(meta.get("machine_id") or default_machine_id())
            token = "" if meta.get("revoked") else self._keychain_get(machine_id)
            base = _meta_of({**meta, "machine_id": machine_id})
            return MachineCredential(token=token, **base)
        record = self._read_file_record()
        if record is None:
            return None
        base = _meta_of(record)
        return MachineCredential(token=str(record.get("token") or ""), **base)

    def get_token(self) -> str:
        credential = self.load()
        if credential is None or credential.revoked or not credential.token:
            return ""
        return credential.token

    def peek_machine_id(self) -> str:
        """Stored machine_id for capture resolution (token never exposed).

        Empty when there is no usable credential (missing/revoked/invalid),
        so callers fall through to their existing default derivation.
        Never raises: capture resolution must not fail on credential state.
        """
        try:
            credential = self.load()
        except Exception:  # noqa: BLE001 - resolution falls back to default
            return ""
        if credential is None or credential.revoked:
            return ""
        machine_id = str(credential.machine_id or "").strip()
        return machine_id if _MACHINE_ID.match(machine_id) else ""

    def set(self, *, machine_id: str | None = None, token: str | None = None) -> MachineCredential:
        machine = str(machine_id or default_machine_id())
        now = utc_now_iso()
        existing = self.load()
        generation = (existing.generation + 1) if existing and existing.machine_id == machine else 1
        record = MachineCredential(
            machine_id=machine,
            token=str(token or _generate_token()),
            generation=generation,
            revoked=False,
            created_at=existing.created_at if existing and existing.machine_id == machine and existing.created_at else now,
            rotated_at=now if existing else "",
        )
        self._store(record)
        return record

    def rotate(self) -> MachineCredential:
        existing = self.load()
        if existing is None:
            raise CredentialMissing("credential_missing")
        record = MachineCredential(
            machine_id=existing.machine_id,
            token=_generate_token(),
            generation=existing.generation + 1,
            revoked=False,
            created_at=existing.created_at,
            rotated_at=utc_now_iso(),
        )
        self._store(record)
        return record

    def revoke(self) -> MachineCredential:
        existing = self.load()
        if existing is None:
            raise CredentialMissing("credential_missing")
        record = MachineCredential(
            machine_id=existing.machine_id,
            token="",
            generation=existing.generation,
            revoked=True,
            created_at=existing.created_at,
            rotated_at=existing.rotated_at,
        )
        self._store(record)
        return record

    def _store(self, record: MachineCredential) -> None:
        payload = {
            "machine_id": record.machine_id,
            "token": record.token,
            "generation": record.generation,
            "revoked": record.revoked,
            "created_at": record.created_at,
            "rotated_at": record.rotated_at,
        }
        if self.backend == "keychain":
            if record.token:
                self._keychain_set(record.machine_id, record.token)
            else:
                self._keychain_delete(record.machine_id)
            self._write_meta({k: v for k, v in payload.items() if k != "token"})
            return
        self._write_file_record(payload)

    def status(self) -> dict:
        """Token-free metadata for CLI output."""
        credential = self.load()
        if credential is None:
            return {
                "backend": self.backend,
                "machine_id": "",
                "generation": 0,
                "revoked": False,
                "has_token": False,
                "created_at": "",
                "rotated_at": "",
            }
        return {
            "backend": self.backend,
            "machine_id": credential.machine_id,
            "generation": credential.generation,
            "revoked": credential.revoked,
            "has_token": bool(credential.token) and not credential.revoked,
            "created_at": credential.created_at,
            "rotated_at": credential.rotated_at,
        }
