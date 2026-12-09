"""project_scope_kind.v1 — pure path-based project scope classification.

Closed vocabulary contract shared 1:1 with the neurons server side:
  - repo:        single git repository or worktree path -> canonical repo name
  - agent_ops:   agent profile/ops home (.hermes/profiles/<name>, .hermes,
                 .openclaw) -> ops-<name> / ops-hermes / ops-openclaw
  - multi_repo:  registered multi-repo container root itself (projects-full,
                 projects, workspace, relocated basename) -> cross-project
  - unscoped:    home, /tmp, /private/tmp, scratch, empty/missing -> unscoped

Pure string logic only: no filesystem or git lookups. Priority order:
agent_ops -> multi_repo -> unscoped special paths -> repo. The agent_ops
rule must win over multi_repo because e.g. `.hermes/profiles/atlas/workspace`
ends in `workspace` yet belongs to the atlas profile.

Because scoped labels are closed-vocabulary transformations, the kind is
recoverable from the final label alone (`project_scope_kind_for_label`) —
this keeps sticky/migration/drain-time derivations consistent without
threading extra state.
"""
from __future__ import annotations

SCOPE_REPO = "repo"
SCOPE_MULTI_REPO = "multi_repo"
SCOPE_AGENT_OPS = "agent_ops"
SCOPE_UNSCOPED = "unscoped"
PROJECT_SCOPE_KIND_VALUES = frozenset({
    SCOPE_REPO, SCOPE_MULTI_REPO, SCOPE_AGENT_OPS, SCOPE_UNSCOPED,
})

MULTI_REPO_CONTAINER_NAMES = frozenset({"projects-full", "projects", "workspace", "relocated"})
UNSCOPED_PROJECT = "unscoped"
CROSS_PROJECT = "cross-project"
WORKTREE_MARKERS = (".claude-worktrees", "claude-worktrees", ".worktrees")
PROVIDER_SELF_TOKENS = frozenset({
    "omp", "hermes", "antigravity", "opencode", "codex", "claude", "devin", "gemini",
})


def _parts(value: str) -> list[str]:
    return [p for p in str(value or "").replace("\\", "/").split("/") if p]


def _repo_name(parts: list[str]) -> str:
    lower = [p.lower() for p in parts]
    marker_indexes = [lower.index(m) for m in WORKTREE_MARKERS if m in lower]
    if marker_indexes:
        idx = min(marker_indexes)
        if idx > 0:
            parts = parts[:idx]
            lower = lower[:idx]
    if "projects" in lower:
        idx = lower.index("projects")
        if idx + 1 < len(parts):
            return parts[idx + 1]
    return parts[-1] if parts else ""


def classify_project_scope(raw_path: str, *, home_dir: str = "") -> tuple[str, str]:
    """Classify a raw cwd/workspace path into (scope_kind, project)."""
    value = str(raw_path or "").strip()
    while len(value) > 1 and value.endswith("/"):
        value = value[:-1]
    if not value:
        return (SCOPE_UNSCOPED, UNSCOPED_PROJECT)
    parts = _parts(value)
    if not parts:
        return (SCOPE_UNSCOPED, UNSCOPED_PROJECT)
    lower = [p.lower() for p in parts]

    # 1. agent_ops — wins over multi_repo (profile `workspace` tail).
    if ".hermes" in lower:
        idx = lower.index(".hermes")
        rest = lower[idx + 1:]
        if rest[:1] == ["profiles"] and len(rest) >= 2 and rest[1]:
            return (SCOPE_AGENT_OPS, f"ops-{rest[1]}")
        return (SCOPE_AGENT_OPS, "ops-hermes")
    if ".openclaw" in lower:
        return (SCOPE_AGENT_OPS, "ops-openclaw")

    # 2. multi_repo — the container root itself only; children are repos.
    if lower[-1] in MULTI_REPO_CONTAINER_NAMES:
        return (SCOPE_MULTI_REPO, CROSS_PROJECT)

    # 3. unscoped special paths.
    if value in ("/tmp", "/private/tmp"):
        return (SCOPE_UNSCOPED, UNSCOPED_PROJECT)
    if lower[-1] == "scratch":
        return (SCOPE_UNSCOPED, UNSCOPED_PROJECT)
    home = str(home_dir or "").strip().rstrip("/")
    if home and value == home:
        return (SCOPE_UNSCOPED, UNSCOPED_PROJECT)

    # 4. repo — default.
    name = _repo_name(parts)
    if not name:
        return (SCOPE_UNSCOPED, UNSCOPED_PROJECT)
    return (SCOPE_REPO, name)


def project_scope_kind_for_label(project: str) -> str:
    """Derive the scope kind from a final project label (closed vocabulary)."""
    token = str(project or "").strip().lower()
    if not token or token == UNSCOPED_PROJECT or token.startswith("unresolved-"):
        return SCOPE_UNSCOPED
    if token == CROSS_PROJECT:
        return SCOPE_MULTI_REPO
    if token.startswith("ops-"):
        return SCOPE_AGENT_OPS
    return SCOPE_REPO


def scoped_project_label_for_path(raw_path: str, *, home_dir: str = "") -> tuple[str, str]:
    """Return (project_label, scope_kind) for a path evidence value.

    `repo` paths yield their canonical repo name; agent_ops/multi_repo yield
    the closed-vocabulary scoped label; unscoped paths yield unscoped.
    """
    kind, label = classify_project_scope(raw_path, home_dir=home_dir)
    if kind == SCOPE_UNSCOPED:
        return (UNSCOPED_PROJECT, kind)
    return (label, kind)
