"""Provider session-store locator resolvers.

Every resolver returns a private path WITHOUT reading the file content.
An absent/symlinked explicit path yields "" (never a fabricated path).
"""
from __future__ import annotations

import os
from pathlib import Path


GENERIC_SESSION_LOCATOR_KEYS = ("transcript_path", "transcriptPath", "source_locator", "runtime_handle")
_PROVIDER_SESSION_LOCATOR_KEYS = {
    "hermes": ("hermes_db_path", "state_db_path", "session_db_path", *GENERIC_SESSION_LOCATOR_KEYS),
    "opencode": ("opencode_db_path", "state_db_path", "session_db_path", *GENERIC_SESSION_LOCATOR_KEYS),
    "omp": ("omp_state_db_path", "state_db_path", "session_db_path", *GENERIC_SESSION_LOCATOR_KEYS),
}


def explicit_provider_session_locator(provider: str, payload: dict) -> str:
    """Return the first explicit locator key value without reading or validating existence."""
    if provider == "devin":
        return ""
    keys = _PROVIDER_SESSION_LOCATOR_KEYS.get(provider, GENERIC_SESSION_LOCATOR_KEYS)
    for key in keys:
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    return ""


def _existing_non_symlink_store(candidate: Path) -> str:
    """Return the store path only if it is a real file (not a symlink); else ""."""
    if candidate.is_file() and not candidate.is_symlink():
        return str(candidate)
    return ""


def _devin_sessions_dir_and_anchor() -> tuple[Path, Path]:
    override = os.environ.get("DEVIN_SESSIONS_DIR") or ""
    if override:
        sessions_dir = Path(override)
        if not sessions_dir.is_absolute():
            raise ValueError("DEVIN_SESSIONS_DIR must be an absolute path")
        return sessions_dir / "cli", sessions_dir
    xdg_data_home = os.environ.get("XDG_DATA_HOME") or ""
    if xdg_data_home:
        data_home = Path(xdg_data_home)
        if not data_home.is_absolute():
            raise ValueError("XDG_DATA_HOME must be an absolute path")
    else:
        data_home = Path.home() / ".local/share"
    return data_home / "devin/cli", data_home


def trusted_devin_session_db_path() -> Path:
    sessions_dir, _ = _devin_sessions_dir_and_anchor()
    return sessions_dir / "sessions.db"


def validate_trusted_devin_store_path(candidate: Path) -> Path:
    """Fail closed unless *candidate* is exactly the trusted Devin store.

    Hook stdin is never a path authority for Devin.  The trusted root comes
    only from the process environment; symlinked store parents below that
    root, the DB, and its WAL/SHM sidecars are all refused.
    """
    sessions_dir, anchor = _devin_sessions_dir_and_anchor()
    expected = sessions_dir / "sessions.db"
    candidate = Path(candidate)
    if candidate != expected:
        raise ValueError("source_policy_blocked")
    if sessions_dir.is_symlink():
        raise ValueError("source_policy_blocked")
    try:
        relative = candidate.relative_to(anchor)
    except ValueError as exc:
        raise ValueError("source_policy_blocked") from exc
    current = anchor
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise ValueError("source_policy_blocked")
    for suffix in ("", "-wal", "-shm"):
        if Path(str(candidate) + suffix).is_symlink():
            raise ValueError("source_policy_blocked")
    return candidate


def resolve_devin_session_locator() -> str:
    """Devin SQLite store path from trusted process configuration only."""
    candidate = validate_trusted_devin_store_path(trusted_devin_session_db_path())
    return str(candidate) if candidate.is_file() else ""


def resolve_hermes_session_locator(payload: dict) -> str:
    """Hermes SQLite store path (read-side only, never opened here)."""
    from ..hermes_profiles import (
        DEFAULT_HERMES_PROFILE,
        default_hermes_home,
        state_db_for_profile,
    )

    explicit = explicit_provider_session_locator("hermes", payload)
    if explicit:
        return _existing_non_symlink_store(Path(explicit))
    hermes_home = os.environ.get("HERMES_HOME")
    requested = _requested_hermes_profile(payload)
    if hermes_home:
        default_store = Path(hermes_home) / "state.db"
    elif requested != DEFAULT_HERMES_PROFILE:
        default_store = state_db_for_profile(default_hermes_home(), requested)
    else:
        default_store = Path.home() / ".hermes/state.db"
    return _existing_non_symlink_store(default_store)


def _requested_hermes_profile(payload: dict) -> str:
    from ..hermes_profiles import DEFAULT_HERMES_PROFILE, hermes_profile_from_payload

    for key in ("hermes_profile", "profile", "profile_name"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return hermes_profile_from_payload({key: value})
    return DEFAULT_HERMES_PROFILE


def _default_opencode_db_path() -> Path:
    explicit = os.environ.get("OPENCODE_DB_PATH")
    if explicit:
        return Path(explicit).expanduser()
    home = os.environ.get("OPENCODE_HOME")
    if home:
        return Path(home).expanduser() / "opencode.db"
    return Path.home() / ".local/share/opencode/opencode.db"


def resolve_opencode_session_locator(payload: dict) -> str:
    explicit = explicit_provider_session_locator("opencode", payload)
    if explicit:
        return _existing_non_symlink_store(Path(explicit).expanduser())
    return _existing_non_symlink_store(_default_opencode_db_path())


def opencode_session_id(payload: dict) -> str:
    return str(
        payload.get("session_id") or payload.get("sessionId") or payload.get("sessionID") or ""
    )


def default_omp_sessions_dir() -> Path:
    explicit = os.environ.get("PI_CODING_AGENT_DIR")
    if explicit:
        return Path(explicit).expanduser() / "sessions"
    return Path.home() / ".omp/agent/sessions"


# omp stores one jsonl per session below per-project subdirectories (whose
# depth varies), never beside the sessions root. The bounded walk must not
# follow symlinked directories and must stay cheap even for adversarial trees.
_MAX_OMP_RESOLUTION_DIRS = 2048
_MAX_OMP_RESOLUTION_ENTRIES = 200000


def _iter_omp_session_candidates(sessions_dir: Path, session_id: str):
    suffix = f"_{session_id}.jsonl"
    dirs_seen = 0
    entries_seen = 0
    for root, _dirnames, filenames in os.walk(sessions_dir, followlinks=False):
        dirs_seen += 1
        if dirs_seen > _MAX_OMP_RESOLUTION_DIRS:
            return
        entries_seen += len(filenames)
        if entries_seen > _MAX_OMP_RESOLUTION_ENTRIES:
            return
        for name in filenames:
            if name.endswith(suffix):
                yield Path(root) / name


def resolve_omp_session_locator(payload: dict) -> str:
    explicit = explicit_provider_session_locator("omp", payload)
    if explicit:
        return _existing_non_symlink_store(Path(explicit).expanduser())
    session_id = omp_session_id(payload)
    sessions_dir = default_omp_sessions_dir()
    if not session_id or not sessions_dir.is_dir() or sessions_dir.is_symlink():
        return ""
    try:
        for candidate in _iter_omp_session_candidates(sessions_dir, session_id):
            if candidate.is_file() and not candidate.is_symlink():
                return str(candidate)
    except OSError:
        return ""
    return ""


def omp_session_id(payload: dict) -> str:
    for key in ("session_id", "sessionId", "sessionID"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    return ""


def grok_session_id(payload: dict) -> str:
    return str(payload.get("sessionId") or payload.get("session_id") or "")


def resolve_grok_session_locator(payload: dict) -> str:
    for key in ("transcript_path", "transcriptPath", "source_locator", "runtime_handle"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            existing = _existing_non_symlink_store(Path(value))
            if existing:
                return existing
    session_id = grok_session_id(payload)
    if not session_id or not _valid_session_id(session_id):
        return ""
    sessions_root = Path(os.environ.get("GROK_HOME") or (Path.home() / ".grok")) / "sessions"
    if not sessions_root.is_dir():
        return ""
    try:
        matches = [
            path for path in sessions_root.rglob("updates.jsonl")
            if path.is_file() and not path.is_symlink() and path.parent.name == session_id
        ]
        if not matches:
            return ""
        best: Path | None = None
        best_mtime = -1
        for path in matches:
            try:
                mtime = path.stat().st_mtime
            except OSError:
                continue
            if mtime >= best_mtime:
                best_mtime = mtime
                best = path
        return str(best) if best is not None else ""
    except OSError:
        return ""


def resolve_codex_session_locator(payload: dict) -> str:
    session_id = str(payload.get("session_id") or "")
    if not _valid_session_id(session_id):
        return ""
    sessions_root = Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex")) / "sessions"
    if not sessions_root.is_dir():
        return ""
    candidates = [p for p in sessions_root.rglob(f"*{session_id}*.jsonl") if p.is_file()]
    if not candidates:
        return ""
    return str(max(candidates, key=lambda p: p.stat().st_mtime))


def _valid_session_id(session_id: str) -> bool:
    import re

    return bool(re.fullmatch(r"^[A-Za-z0-9_.:-]{8,160}$", session_id or ""))


def gemini_session_id(payload: dict) -> str:
    for key in ("session_id", "sessionId", "sessionID"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    locator = ""
    for key in ("transcript_path", "transcriptPath", "source_locator", "runtime_handle"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            locator = value
            break
    if not locator:
        return ""
    name = Path(locator).name
    for suffix in (".zst", ".jsonl", ".json"):
        if name.endswith(suffix):
            name = name[: -len(suffix)]
            break
    if name.startswith("session-"):
        # gemini writes session-<timestamp>-<id-prefix>.jsonl; the trailing
        # token is shared by every split file of one conversation, so
        # resumed/split files converge on the same session id.
        token = name.rsplit("-", 1)[-1]
        return token if _valid_session_id(token) else ""
    import re

    return name if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{5,159}", name) else ""


def provider_session_id(provider: str, payload: dict) -> str:
    if provider == "devin":
        return str(payload.get("session_id") or "")
    if provider == "antigravity":
        return str(payload.get("conversationId") or payload.get("conversation_id") or "")
    if provider == "gemini":
        return gemini_session_id(payload)
    if provider == "grok":
        return grok_session_id(payload)
    if provider == "opencode":
        return opencode_session_id(payload)
    if provider == "omp":
        return omp_session_id(payload)
    return ""
