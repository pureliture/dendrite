"""Provider source roots."""
from __future__ import annotations

import os
from pathlib import Path

def default_source_roots() -> dict[str, Path]:
    home = Path.home()
    codex_home = Path(os.environ.get("CODEX_HOME") or (home / ".codex"))
    hermes_home = os.environ.get("HERMES_HOME")
    hermes_root = Path(hermes_home) if hermes_home else (home / ".hermes")
    grok_home = Path(os.environ.get("GROK_HOME") or (home / ".grok"))
    opencode_home = os.environ.get("OPENCODE_HOME")
    opencode_db = Path(os.environ.get("OPENCODE_DB_PATH") or "") if os.environ.get("OPENCODE_DB_PATH") else None
    if opencode_db is None:
        opencode_db = (
            Path(opencode_home).expanduser() / "opencode.db"
            if opencode_home
            else home / ".local" / "share" / "opencode" / "opencode.db"
        )
    omp_sessions = Path(os.environ.get("PI_CODING_AGENT_DIR") or (home / ".omp" / "agent")) / "sessions"
    # antigravity 대화 데이터는 ~/.gemini/antigravity/brain 아래 대화 디렉터리에 있다.
    # ~/.antigravity는 존재하지 않고, antigravity-cli brain 트리(~/.gemini/
    # antigravity-cli/brain)는 기본 범위에서 제외한다(--source-root로만 지정).
    antigravity_brain = os.environ.get("ANTIGRAVITY_BRAIN_ROOT")
    antigravity_root = (
        Path(antigravity_brain).expanduser()
        if antigravity_brain
        else home / ".gemini" / "antigravity" / "brain"
    )
    devin_sessions_dir = os.environ.get("DEVIN_SESSIONS_DIR") or ""
    if devin_sessions_dir and Path(devin_sessions_dir).is_absolute():
        devin_db = Path(devin_sessions_dir) / "cli" / "sessions.db"
    else:
        xdg_data_home = os.environ.get("XDG_DATA_HOME") or ""
        devin_home = (
            Path(xdg_data_home)
            if xdg_data_home and Path(xdg_data_home).is_absolute()
            else home / ".local" / "share"
        )
        devin_db = devin_home / "devin" / "cli" / "sessions.db"
    return {
        "codex": codex_home / "sessions",
        "claude": home / ".claude" / "projects",
        "gemini": home / ".gemini",
        "antigravity": antigravity_root,
        "hermes": hermes_root,
        "grok": grok_home / "sessions",
        "opencode": opencode_db,
        "omp": omp_sessions,
        "devin": devin_db,
    }
