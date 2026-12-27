"""Capture normalization and request validation.

`normalize_provider_capture_request` builds the locator-only capture
request from a provider hook payload. `validate_capture_request`
enforces the same schema at spool-queue entry points.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from ..capture_window import capture_window_version_digest, validate_hermes_capture_window
from ..hermes_profiles import (
    hermes_agent_id,
    hermes_profile_from_payload,
    hermes_profile_ops_project,
    hermes_session_hash_seed,
    slug_hermes_profile,
)
from ..redaction import redact_text_v2
from ..session_project_state import SessionProjectStore
from .project_metadata import home_directory_path, omp_session_cwd, opencode_session_directory
from .project_scope import (
    SCOPE_REPO,
    classify_project_scope,
    project_scope_kind_for_label,
)
from .locators import (
    explicit_provider_session_locator,
    provider_session_id,
    resolve_devin_session_locator,
    resolve_grok_session_locator,
    resolve_hermes_session_locator,
    resolve_opencode_session_locator,
    resolve_omp_session_locator,
    resolve_codex_session_locator,
)
from .registry import supported_names
from ..source_policy import validate_trusted_source_locator

CAPTURE_SCHEMA_VERSION = "agent_knowledge_capture_request.v1"
MAX_LOCATOR_CHARS = 4096
LEGACY_CAPABILITY_ALIASES = {
    "hook_called_ragflow": "hook_called_backend",
}
RAW_TRANSCRIPT_FIELDS = {
    "conversation",
    "messages",
    "raw_messages",
    "raw_transcript",
    "transcript",
    "transcript_content",
    "turns",
}
SUPPORTED_TRANSCRIPT_PROVIDERS = frozenset(supported_names())
SOURCE_UNPROVEN_PROVIDERS: set[str] = set()
PROJECT_SOURCE_PATH_KEYS = (
    "workspacePath", "workspace_path", "workspaceRoot", "workspace_root", "cwd",
    "currentWorkingDirectory", "current_working_directory",
    "workingDirectory", "working_directory",
)
PROJECT_WORKSPACE_PAYLOAD_KEYS = frozenset({
    "workspacePath", "workspace_path", "workspaceRoot", "workspace_root",
})
PROJECT_CWD_PAYLOAD_KEYS = frozenset({
    "cwd", "currentWorkingDirectory", "current_working_directory",
    "workingDirectory", "working_directory",
})
PROJECT_PROVENANCE_PAYLOAD_WORKSPACE = "payload_workspace"
PROJECT_PROVENANCE_PAYLOAD_CWD = "payload_cwd"
PROJECT_PROVENANCE_CLI_FALLBACK = "cli_fallback"
PROJECT_PROVENANCE_MIGRATION_FALLBACK = "migration_fallback"
PROJECT_PROVENANCE_PROVIDER_METADATA = "provider_metadata"
PROJECT_PROVENANCE_UNKNOWN_FALLBACK = "unknown_fallback"
PROJECT_PROVENANCE_DERIVED_WORKTREE = "derived_worktree"
PROJECT_PROVENANCE_SESSION_STICKY = "session_sticky"
PROJECT_PROVENANCE_VALUES = frozenset({
    PROJECT_PROVENANCE_PAYLOAD_WORKSPACE,
    PROJECT_PROVENANCE_PAYLOAD_CWD,
    PROJECT_PROVENANCE_CLI_FALLBACK,
    PROJECT_PROVENANCE_MIGRATION_FALLBACK,
    PROJECT_PROVENANCE_PROVIDER_METADATA,
    PROJECT_PROVENANCE_UNKNOWN_FALLBACK,
    PROJECT_PROVENANCE_DERIVED_WORKTREE,
    PROJECT_PROVENANCE_SESSION_STICKY,
})
PROJECT_FALLBACK_PROVENANCE_VALUES = frozenset({
    PROJECT_PROVENANCE_CLI_FALLBACK,
    PROJECT_PROVENANCE_MIGRATION_FALLBACK,
})
WORKTREE_PROJECT_MARKERS = (".claude-worktrees", "claude-worktrees", ".worktrees")
# Canonical results that mean "container/home", never a project: metadata
# resolution must fail closed rather than mint a fake label for them.
GENERIC_PROJECT_TOKENS = frozenset({"projects", "workspace", "users", "home"})
DEVIN_OPAQUE_TOKEN_RE = re.compile(r"[A-Za-z0-9_.:-]{1,160}")


def sha256(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def canonicalize_project(project: str) -> str:
    value = str(project or "")
    if not value:
        return ""
    if "/" not in value and "\\" not in value:
        return _canonicalize_project_slug(value) or value
    parts = [p for p in value.replace("\\", "/").split("/") if p]
    if not parts:
        return ""
    lower_parts = [p.lower() for p in parts]
    marker_indexes = [
        lower_parts.index(marker)
        for marker in WORKTREE_PROJECT_MARKERS
        if marker in lower_parts
    ]
    if marker_indexes:
        idx = min(marker_indexes)
        if idx > 0:
            parts = parts[:idx]
            lower_parts = lower_parts[:idx]
    if "projects" in lower_parts:
        idx = lower_parts.index("projects")
        if idx + 1 < len(parts):
            return parts[idx + 1]
    return parts[-1]


def _canonicalize_project_slug(value: str) -> str | None:
    import re

    normalized = re.sub(r"-+", "-", value.strip("-"))
    lower = normalized.lower()
    if not normalized:
        return ""
    marker = "projects-"
    if marker in lower and ("users-" in lower or "home-" in lower):
        tail = lower[lower.index(marker) + len(marker):]
        if tail:
            return tail
    return None


def first_workspace_path(payload: dict) -> str:
    for path, _provenance in _iter_project_source_entries(payload):
        return path
    return ""


def _iter_project_source_entries(payload: dict):
    paths = payload.get("workspacePaths")
    if isinstance(paths, list):
        for path in paths:
            usable = _usable_project_source_path(path)
            if usable:
                yield usable, PROJECT_PROVENANCE_PAYLOAD_WORKSPACE
    for key in PROJECT_SOURCE_PATH_KEYS:
        usable = _usable_project_source_path(payload.get(key))
        if usable:
            if key in PROJECT_WORKSPACE_PAYLOAD_KEYS:
                provenance = PROJECT_PROVENANCE_PAYLOAD_WORKSPACE
            elif key in PROJECT_CWD_PAYLOAD_KEYS:
                provenance = PROJECT_PROVENANCE_PAYLOAD_CWD
            else:
                provenance = PROJECT_PROVENANCE_PAYLOAD_WORKSPACE
            yield usable, provenance


def _usable_project_source_path(value) -> str:
    if not isinstance(value, str):
        return ""
    candidate = value.strip().rstrip("/")
    if not candidate or _looks_like_provider_storage_path(candidate):
        return ""
    return candidate


def _looks_like_provider_storage_path(value: str) -> bool:
    parts = [p.lower() for p in value.replace("\\", "/").split("/") if p]
    if _contains_subsequence(parts, [".codex", "sessions"]):
        return True
    if _contains_subsequence(parts, [".claude", "projects"]):
        return True
    if _contains_subsequence(parts, [".gemini", "antigravity-cli", "brain"]):
        return True
    if _contains_subsequence(parts, [".gemini", "antigravity", "brain"]):
        return True
    if _contains_subsequence(parts, [".grok", "sessions"]) or ".grok" in parts:
        return True
    if ".hermes" in parts:
        idx = parts.index(".hermes")
        rest = parts[idx + 1:]
        if not rest:
            return False
        if rest[:1] == ["profiles"]:
            if len(rest) < 2:
                return False
            tail = rest[2:]
            if not tail or tail[0] == "workspace":
                return False
        return True
    if "opencode.db" in parts or ".opencode" in parts:
        return True
    return ".system_generated" in parts


def _contains_subsequence(parts: list[str], needle: list[str]) -> bool:
    if not needle:
        return True
    pos = 0
    for part in parts:
        if part == needle[pos]:
            pos += 1
            if pos == len(needle):
                return True
    return False


def has_workspace_path(payload: dict) -> bool:
    return bool(first_workspace_path(payload))


def project_provenance_for_path(path: str, default_provenance: str) -> str:
    parts = [p.lower() for p in str(path or "").replace("\\", "/").split("/") if p]
    if any(marker in parts for marker in WORKTREE_PROJECT_MARKERS):
        return PROJECT_PROVENANCE_DERIVED_WORKTREE
    return default_provenance


def _project_token(value: str) -> str:
    return canonicalize_project(value).strip().lower()


def is_valid_explicit_project_fallback(provider: str, fallback: str, *, profile: str = "") -> bool:
    """Return whether a static fallback is an explicit project rather than a self-label."""
    token = _project_token(fallback)
    if not token:
        return False
    if provider and token == provider.lower():
        return False
    if provider == "hermes" and profile and token == slug_hermes_profile(profile):
        return False
    return True


def unresolved_provider_project(provider: str, session_id_hash: str) -> str:
    digest = session_id_hash.removeprefix("sha256:")[:8] or "noseed"
    return f"unresolved-{provider}-{digest}"


def unresolved_hermes_project(session_id_hash: str) -> str:
    return unresolved_provider_project("hermes", session_id_hash)


def resolve_hermes_project_with_provenance(
    payload: dict,
    fallback: str,
    *,
    profile: str,
    session_id_hash: str,
    fallback_provenance: str,
    session_project_state_path: str | Path | None = None,
    record_session_project: bool = True,
) -> tuple[str, str]:
    store = SessionProjectStore(session_project_state_path) if session_project_state_path else None
    if store is not None:
        sticky = store.get(session_id_hash)
        if sticky is not None:
            return sticky["project"], PROJECT_PROVENANCE_SESSION_STICKY

    for path, payload_provenance in _iter_project_source_entries(payload):
        project, provenance = scoped_or_canonical_project(path, payload_provenance)
        if store is not None and project and record_session_project:
            record, existed = store.get_or_put(
                session_id_hash,
                project=project,
                source_provenance=provenance,
                record=record_session_project,
            )
            if existed and record is not None:
                return record["project"], PROJECT_PROVENANCE_SESSION_STICKY
        return project, provenance

    if is_valid_explicit_project_fallback("hermes", fallback, profile=profile):
        return scoped_or_canonical_project(fallback, fallback_provenance)
    # Hermes profile 자체는 closed-vocabulary agent_ops evidence다. cwd가 없는
    # session을 세션별 unresolved hash로 흩뿌리기보다 profile 운영 맥락에 안정적으로
    # 모은다. 이 fallback은 sticky store에 기록하지 않으므로 이후 실제 workspace
    # evidence가 나타나면 그 project가 첫 workspace-backed sticky record가 된다.
    return hermes_profile_ops_project(profile), PROJECT_PROVENANCE_PROVIDER_METADATA


def scoped_or_canonical_project(raw_path: str, provenance: str) -> tuple[str, str]:
    """(project, provenance) for path evidence, applying project_scope_kind.v1.

    agent_ops / multi_repo / unscoped paths yield their closed-vocabulary
    scoped label; anything else keeps the canonical repo name.
    """
    kind, label = classify_project_scope(raw_path, home_dir=home_directory_path())
    if kind == SCOPE_REPO:
        return canonicalize_project(raw_path), project_provenance_for_path(raw_path, provenance)
    return label, project_provenance_for_path(raw_path, provenance)


def metadata_project_with_provenance(raw_cwd: str) -> tuple[str, str]:
    """Canonical project + provenance for a provider-metadata cwd, fail-closed.

    Empty values, provider storage paths, the home directory and unscoped
    special paths never mint a label. agent_ops / multi_repo container cwds
    yield their closed-vocabulary scoped label instead of falling through
    to a provider self-label.
    """
    usable = _usable_project_source_path(raw_cwd)
    if not usable:
        return "", ""
    if usable.rstrip("/") == home_directory_path().rstrip("/"):
        return "", ""
    kind, label = classify_project_scope(usable, home_dir=home_directory_path())
    if kind == SCOPE_REPO:
        project = canonicalize_project(usable)
        if not project or project.strip().lower() in GENERIC_PROJECT_TOKENS:
            return "", ""
        return project, project_provenance_for_path(usable, PROJECT_PROVENANCE_PROVIDER_METADATA)
    if kind in ("agent_ops", "multi_repo"):
        return label, project_provenance_for_path(usable, PROJECT_PROVENANCE_PROVIDER_METADATA)
    return "", ""


def resolve_project_with_provenance(
    payload: dict,
    fallback: str,
    *,
    provider: str = "",
    fallback_provenance: str = PROJECT_PROVENANCE_CLI_FALLBACK,
    session_id_hash: str = "",
    locator: str = "",
) -> tuple[str, str]:
    for path, payload_provenance in _iter_project_source_entries(payload):
        return scoped_or_canonical_project(path, payload_provenance)
    if provider == "omp" and locator:
        project, provenance = metadata_project_with_provenance(omp_session_cwd(locator))
        if project:
            return project, provenance
    if provider == "opencode" and locator:
        from .locators import opencode_session_id

        project, provenance = metadata_project_with_provenance(
            opencode_session_directory(locator, opencode_session_id(payload))
        )
        if project:
            return project, provenance
    if provider == "antigravity":
        conversation_id = provider_session_id(provider, payload)
        from .antigravity import resolve_antigravity_path_backed_project, session_project_fallback

        metadata_project = resolve_antigravity_path_backed_project(conversation_id)
        if metadata_project:
            return scoped_or_canonical_project(metadata_project, PROJECT_PROVENANCE_PROVIDER_METADATA)
        if is_valid_explicit_project_fallback(provider, fallback):
            return scoped_or_canonical_project(fallback, fallback_provenance)
        if fallback_provenance == PROJECT_PROVENANCE_MIGRATION_FALLBACK:
            return unresolved_provider_project(provider, session_id_hash), PROJECT_PROVENANCE_MIGRATION_FALLBACK
        if conversation_id:
            return session_project_fallback(conversation_id), PROJECT_PROVENANCE_UNKNOWN_FALLBACK
    if fallback_provenance == PROJECT_PROVENANCE_MIGRATION_FALLBACK and not is_valid_explicit_project_fallback(provider, fallback):
        return unresolved_provider_project(provider, session_id_hash), PROJECT_PROVENANCE_MIGRATION_FALLBACK
    if is_valid_explicit_project_fallback(provider, fallback):
        return scoped_or_canonical_project(fallback, fallback_provenance)
    return "unscoped", fallback_provenance


def resolve_project(payload: dict, fallback: str, *, provider: str = "") -> str:
    project, _provenance = resolve_project_with_provenance(payload, fallback, provider=provider)
    return project


def validate_devin_stop_payload(payload: dict) -> tuple[str, str]:
    if payload.get("hook_event_name") != "Stop":
        raise ValueError("devin capture accepts only Stop hook events")
    session_id = payload.get("session_id")
    prompt_id = payload.get("prompt_id")
    if not isinstance(session_id, str) or not DEVIN_OPAQUE_TOKEN_RE.fullmatch(session_id):
        raise ValueError("devin session_id must be a safe opaque token")
    if not isinstance(prompt_id, str) or not DEVIN_OPAQUE_TOKEN_RE.fullmatch(prompt_id):
        raise ValueError("devin prompt_id must be a safe opaque token")
    return session_id, prompt_id


def normalize_provider_capture_request(
    provider: str,
    payload: dict,
    *,
    project: str = "",
    fallback_provenance: str = PROJECT_PROVENANCE_CLI_FALLBACK,
    session_project_state_path: str | Path | None = None,
    record_session_project: bool = True,
) -> dict:
    if provider not in SUPPORTED_TRANSCRIPT_PROVIDERS | SOURCE_UNPROVEN_PROVIDERS:
        raise ValueError(f"unsupported provider: {provider}")
    if fallback_provenance not in PROJECT_FALLBACK_PROVENANCE_VALUES:
        raise ValueError("unsupported project fallback provenance")
    raw_fields = sorted(RAW_TRANSCRIPT_FIELDS & set(payload))
    if raw_fields:
        raise ValueError(f"transcript content fields are not allowed in hook payload: {', '.join(raw_fields)}")

    devin_prompt_id = ""
    if provider == "devin":
        session_id, devin_prompt_id = validate_devin_stop_payload(payload)
    else:
        session_id = str(payload.get("session_id") or provider_session_id(provider, payload))
    locator = extract_source_locator(provider, payload)
    if provider == "devin" and not locator:
        raise ValueError("devin source locator unavailable")
    hermes_profile = hermes_profile_from_payload(payload, locator=locator) if provider == "hermes" else ""
    session_hash_seed = (
        hermes_session_hash_seed(session_id, hermes_profile) if provider == "hermes"
        else f"{provider}:{session_id}"
    )
    session_id_hash = sha256(session_hash_seed)
    if provider == "devin":
        project_input = project
        if fallback_provenance == PROJECT_PROVENANCE_MIGRATION_FALLBACK and not is_valid_explicit_project_fallback(provider, project_input):
            project = unresolved_provider_project(provider, session_id_hash)
            project_provenance = PROJECT_PROVENANCE_MIGRATION_FALLBACK
        elif is_valid_explicit_project_fallback(provider, project_input):
            project, project_provenance = scoped_or_canonical_project(project_input, fallback_provenance)
        else:
            project = "unscoped"
            project_provenance = fallback_provenance
    elif provider == "hermes":
        project, project_provenance = resolve_hermes_project_with_provenance(
            payload,
            project,
            profile=hermes_profile,
            session_id_hash=session_id_hash,
            fallback_provenance=fallback_provenance,
            session_project_state_path=session_project_state_path,
            record_session_project=record_session_project,
        )
    else:
        project, project_provenance = resolve_project_with_provenance(
            payload,
            project,
            provider=provider,
            fallback_provenance=fallback_provenance,
            session_id_hash=session_id_hash,
            locator=locator,
        )
    agent_id = hermes_agent_id(hermes_profile) if provider == "hermes" else f"{provider}-transcript-capture"
    capture_window = None
    if "capture_window" in payload:
        if provider != "hermes":
            raise ValueError("capture_window is supported only for hermes")
        capture_window = validate_hermes_capture_window(payload["capture_window"])
    locator_hash = sha256(locator) if locator else ""
    if provider == "devin":
        locator_version_hash = sha256(f"devin-stop:{devin_prompt_id}")
    elif capture_window is not None:
        # 증분 window는 sqlite mtime:size가 아니라 선택 자체를 version으로 쓴다.
        # 그래서 같은 rowid 논리 범위의 재시도는 같은 request id로 collapse된다.
        locator_version_hash = capture_window_version_digest(capture_window)
    else:
        locator_version_hash = source_locator_version_hash(locator)
    source_status = "source_unproven" if provider in SOURCE_UNPROVEN_PROVIDERS else "source_locator_private_spool_only"
    event_type = capture_event_type(provider, payload)
    identity = ":".join([
        provider, event_type, hermes_profile, session_id or locator_hash,
        locator_hash, locator_version_hash,
    ])
    observed_at = now_iso() if provider == "devin" else str(payload.get("observed_at") or payload.get("timestamp") or now_iso())
    request_id = "req_" + hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
    project_scope_kind = project_scope_kind_for_label(project)
    public_summary = {
        "provider": provider,
        "project": project,
        "project_provenance": project_provenance,
        "project_scope_kind": project_scope_kind,
        "source_status": source_status,
        "source_locator_hash": locator_hash,
        "source_locator_version_hash": locator_version_hash,
        "observed_at": observed_at,
    }
    request_extra = {}
    if provider == "hermes":
        request_extra = {"hermes_profile": hermes_profile, "agent_id": agent_id}
        public_summary.update(request_extra)

    request = {
        "schema_version": CAPTURE_SCHEMA_VERSION,
        "request_id": request_id,
        "provider": provider,
        "project": project,
        "project_provenance": project_provenance,
        "project_scope_kind": project_scope_kind,
        "event_type": event_type,
        "observed_at": observed_at,
        "session_id_hash": session_id_hash,
        **request_extra,
        "session_id": session_id,
        "source_locator": {
            "kind": "provider_transcript_source",
            "status": source_status,
            "locator_hash": locator_hash,
            "locator_version_hash": locator_version_hash,
            "runtime_handle": locator,
            "raw_path_present": bool(locator),
        },
        "capabilities": {
            "transcript_content_in_event": False,
            "hook_called_backend": False,
            "provider_execution_mutated": False,
        },
        "redaction_version": "redaction.v2",
        "privacy_level": "private_session",
        "content_policy": "locator_only",
        "public_summary": public_summary,
    }
    if capture_window is not None:
        request["capture_window"] = capture_window
    return request


def resolve_provider_source_locator(provider: str, payload: dict) -> str:
    if provider in SOURCE_UNPROVEN_PROVIDERS:
        return ""
    if provider == "devin":
        return resolve_devin_session_locator()
    if provider in {"hermes", "grok", "opencode", "omp"}:
        if provider == "hermes":
            return resolve_hermes_session_locator(payload)
        if provider == "opencode":
            return resolve_opencode_session_locator(payload)
        if provider == "omp":
            return resolve_omp_session_locator(payload)
        return resolve_grok_session_locator(payload)
    explicit = explicit_provider_session_locator(provider, payload)
    if explicit:
        return explicit
    if provider == "codex":
        return resolve_codex_session_locator(payload)
    return ""


def extract_source_locator(provider: str, payload: dict) -> str:
    locator = resolve_provider_source_locator(provider, payload)
    if locator:
        validate_locator_value(locator)
        if provider != "devin":
            validate_trusted_source_locator(provider, locator)
    return locator


def source_locator_version_hash(locator: str) -> str:
    if not locator:
        return ""
    try:
        path = Path(locator)
        if path.is_symlink() or not path.is_file():
            return ""
        stat = path.stat()
    except OSError:
        return ""
    return sha256(f"{stat.st_mtime_ns}:{stat.st_size}")


def validate_locator_value(value: str) -> None:
    if len(value) > MAX_LOCATOR_CHARS:
        raise ValueError("source locator is too large")
    if "<redacted:secret>" in redact_text_v2(value):
        raise ValueError("source locator contains secret-shaped content")
    lowered = value.lower()
    if "\n" in value or "\r" in value:
        raise ValueError("source locator must be a single-line private handle")
    if "assistant:" in lowered or "user:" in lowered or "tool:" in lowered:
        raise ValueError("source locator looks like transcript content")
    if len(value.split()) > 1:
        raise ValueError("source locator must look like a handle, not prose")


def capture_event_type(provider: str, payload: dict) -> str:
    hook_event_name = payload.get("hook_event_name") or payload.get("hookEventName")
    if provider == "devin" and hook_event_name == "Stop":
        return "session_end"
    if provider == "gemini" and hook_event_name == "SessionEnd":
        return "session_end"
    if provider == "codex" and hook_event_name == "Stop":
        return "session_end"
    if provider == "codex" and hook_event_name == "UserPromptSubmit":
        return "user_prompt_submit"
    if provider == "claude" and hook_event_name in {"Stop", "SessionEnd"}:
        return "session_end"
    if provider == "antigravity" and (
        hook_event_name in {"Stop", "SessionEnd"} or payload.get("fullyIdle") is True or payload.get("terminationReason")
    ):
        return "session_end"
    if provider == "hermes" and hook_event_name in {"Stop", "SessionEnd", "session_end", "session:end", "on_session_end", "on_session_finalize"}:
        return "session_end"
    if provider == "grok" and hook_event_name in {"Stop", "stop", "SessionEnd", "session_end"}:
        return "session_end"
    if provider == "opencode" and hook_event_name in {"session.idle", "session_idle", "session:idle", "idle", "Stop", "stop", "SessionEnd", "session_end"}:
        return "session_end"
    if provider == "omp" and hook_event_name in {"agent_end", "agentEnd", "session_shutdown", "sessionShutdown", "Stop", "stop", "SessionEnd", "session_end"}:
        return "session_end"
    return str(payload.get("event_type") or "session_end")


def normalize_legacy_capture_request(request: dict) -> dict:
    """Return a canonical view of a legacy capture request.

    Legacy agent-knowledge emitters used ``hook_called_ragflow`` and omitted
    ``session_id``. Supply the current capability key and a non-identifying
    empty session id so old spool records stay replayable.
    """
    normalized = dict(request)
    capabilities = normalized.get("capabilities")
    if isinstance(capabilities, dict):
        canonical = dict(capabilities)
        for old_key, current_key in LEGACY_CAPABILITY_ALIASES.items():
            if old_key in canonical and current_key not in canonical:
                canonical[current_key] = canonical[old_key]
        normalized["capabilities"] = canonical
    if "session_id" not in normalized:
        normalized["session_id"] = ""
    return normalized


def validate_capture_request(request: dict) -> dict:
    request = normalize_legacy_capture_request(request)
    if "project_provenance" in request and (
        not isinstance(request["project_provenance"], str)
        or request["project_provenance"] not in PROJECT_PROVENANCE_VALUES
    ):
        raise ValueError("unsupported project_provenance")
    required = {
        "schema_version", "request_id", "provider", "project", "event_type",
        "session_id_hash", "source_locator", "redaction_version", "privacy_level", "content_policy",
    }
    missing = sorted(required - set(request))
    if missing:
        raise ValueError(f"missing required capture request fields: {', '.join(missing)}")
    if request["schema_version"] != CAPTURE_SCHEMA_VERSION:
        raise ValueError("unsupported capture request schema_version")
    if request["content_policy"] != "locator_only":
        raise ValueError("capture request content_policy must be locator_only")
    if request["provider"] not in SUPPORTED_TRANSCRIPT_PROVIDERS | SOURCE_UNPROVEN_PROVIDERS:
        raise ValueError(f"unsupported provider: {request['provider']}")
    for field in RAW_TRANSCRIPT_FIELDS:
        if field in request:
            raise ValueError(f"forbidden raw transcript field: {field}")
    source_locator = request.get("source_locator") or {}
    if not isinstance(source_locator, dict):
        raise ValueError("source_locator must be an object")
    locator_hash = str(source_locator.get("locator_hash") or "")
    if locator_hash and not locator_hash.startswith("sha256:"):
        raise ValueError("locator_hash must be sha256")
    runtime_handle = source_locator.get("runtime_handle")
    if isinstance(runtime_handle, str) and runtime_handle:
        validate_locator_value(runtime_handle)
    if "capture_window" in request:
        if request["provider"] != "hermes":
            raise ValueError("capture_window is supported only for hermes")
        validate_hermes_capture_window(request["capture_window"])
    assert_public_surfaces_are_redacted(request)
    return request


def assert_public_surfaces_are_redacted(request: dict) -> None:
    public_summary = request.get("public_summary")
    if public_summary is not None:
        public_text = json.dumps(public_summary, sort_keys=True, ensure_ascii=False)
        if redact_text_v2(public_text) != public_text:
            raise ValueError("public capture summary contains private locator or secret")
