"""Migration request builders."""
from __future__ import annotations

from pathlib import Path

from .providers.normalize import PROJECT_PROVENANCE_MIGRATION_FALLBACK, normalize_provider_capture_request


def build_migration_request(provider: str, path: Path, *, project: str = "") -> dict:
    payload = {"transcript_path": str(path)}
    return normalize_provider_capture_request(
        provider, payload, project=project, fallback_provenance=PROJECT_PROVENANCE_MIGRATION_FALLBACK
    )


def build_hermes_migration_request(
    db_path: Path,
    session_id: str,
    *,
    project: str = "",
    profile: str = "default",
    session_project_state_path: str | Path | None = None,
    record_session_project: bool = True,
) -> dict:
    payload = {"transcript_path": str(db_path), "session_id": session_id, "hermes_profile": profile}
    return normalize_provider_capture_request(
        "hermes",
        payload,
        project=project,
        fallback_provenance=PROJECT_PROVENANCE_MIGRATION_FALLBACK,
        session_project_state_path=session_project_state_path,
        record_session_project=record_session_project,
    )


def build_grok_migration_request(path: Path, *, project: str = "") -> dict:
    path = Path(path)
    session_id = path.parent.name
    payload = {
        "hook_event_name": "Stop",
        "transcript_path": str(path),
        "session_id": session_id,
        "sessionId": session_id,
    }
    return normalize_provider_capture_request(
        "grok", payload, project=project, fallback_provenance=PROJECT_PROVENANCE_MIGRATION_FALLBACK
    )


def build_antigravity_migration_request(path: Path, session_id: str, *, project: str = "") -> dict:
    payload = {
        "transcript_path": str(path),
        "session_id": session_id,
        "sessionId": session_id,
        "conversationId": session_id,
        "conversation_id": session_id,
    }
    return normalize_provider_capture_request(
        "antigravity", payload, project=project, fallback_provenance=PROJECT_PROVENANCE_MIGRATION_FALLBACK
    )


def build_opencode_migration_request(db_path: Path, session_id: str, *, project: str = "") -> dict:
    payload = {
        "hook_event_name": "session.idle",
        "transcript_path": str(db_path),
        "session_id": session_id,
        "sessionId": session_id,
        "sessionID": session_id,
    }
    return normalize_provider_capture_request(
        "opencode", payload, project=project, fallback_provenance=PROJECT_PROVENANCE_MIGRATION_FALLBACK
    )


def build_devin_migration_request(session_id: str, main_chain_id: int, *, project: str = "") -> dict:
    payload = {
        "hook_event_name": "Stop",
        "session_id": session_id,
        "prompt_id": f"migration-{main_chain_id}",
    }
    return normalize_provider_capture_request(
        "devin", payload, project=project, fallback_provenance=PROJECT_PROVENANCE_MIGRATION_FALLBACK
    )
