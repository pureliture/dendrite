"""Trusted provider roots for locator-only transcript sources."""
from __future__ import annotations

from pathlib import Path

SOURCE_ROOT_ENV_HINTS: dict[str, str] = {
    "claude": "CLAUDE_CONFIG_DIR",
    "codex": "CODEX_HOME",
    "gemini": "GEMINI_HOME",
    "antigravity": "ANTIGRAVITY_BRAIN_ROOT",
    "grok": "GROK_HOME",
    "hermes": "HERMES_HOME",
    "opencode": "OPENCODE_DB_PATH",
    "omp": "PI_CODING_AGENT_DIR",
    "devin": "DEVIN_SESSIONS_DIR",
}


def validate_trusted_source_locator(provider: str, value: str) -> Path:
    if not isinstance(value, str) or not value:
        raise ValueError("source_unproven")

    from .raw_spool import RawSourceRejected, validate_source_path

    try:
        return validate_source_path(provider, value)
    except RawSourceRejected as exc:
        raise ValueError("source_policy_blocked") from exc


def validate_trusted_source_root(provider: str, root: Path) -> None:
    from .raw_spool import RawSourceRejected, validate_source_path

    try:
        validate_source_path(provider, root)
    except RawSourceRejected as exc:
        env_hint = SOURCE_ROOT_ENV_HINTS.get(provider, "provider environment variable")
        raise ValueError(
            f"--source-root for {provider} is outside the trusted {provider} source roots; "
            f"set {env_hint} to the custom location (and pass a --source-root inside it) to trust it"
        ) from exc
