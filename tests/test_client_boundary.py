from __future__ import annotations

import ast
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = PROJECT_ROOT / "src" / "dendrite"

FORBIDDEN_IMPORT_ROOTS = {
    "agent_knowledge",
}

FORBIDDEN_SOURCE_FRAGMENTS = {
    "BACKEND_API_KEY",
    "Docker",
    "GC scheduler",
    "Ledger",
    "MemoryCard",
    "StateDBIngressSink",
    "ToolEvidenceSyncRunner",
    "TranscriptIngestWorker",
    "backend_client",
    "brain_query",
    "direct backend delete",
    "direct backend disable",
    "direct backend write",
    "docker",
    "production SSH access",
    "server_runtime",
    "session_memory_gc",
    "transcript_memory_gc",
}


def _source_files() -> list[Path]:
    return sorted(SRC_ROOT.rglob("*.py"))


def test_dendrite_source_does_not_import_source_monolith() -> None:
    violations: list[str] = []
    for path in _source_files():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".", 1)[0]
                    if root in FORBIDDEN_IMPORT_ROOTS:
                        violations.append(f"{path.relative_to(PROJECT_ROOT)}:{node.lineno}: import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                root = (node.module or "").split(".", 1)[0]
                if root in FORBIDDEN_IMPORT_ROOTS:
                    violations.append(f"{path.relative_to(PROJECT_ROOT)}:{node.lineno}: from {node.module} import ...")

    assert violations == []


def test_dendrite_source_does_not_contain_server_brain_authority_symbols() -> None:
    violations: list[str] = []
    for path in _source_files():
        text = path.read_text(encoding="utf-8")
        for fragment in FORBIDDEN_SOURCE_FRAGMENTS:
            if fragment in text:
                violations.append(f"{path.relative_to(PROJECT_ROOT)} contains {fragment}")

    assert violations == []


def test_dendrite_source_and_tests_contain_no_launchctl_calls() -> None:
    self_path = Path(__file__).resolve()
    tests_root = PROJECT_ROOT / "tests"
    violations: list[str] = []
    for base in (SRC_ROOT, tests_root):
        for path in sorted(base.rglob("*.py")):
            if path.resolve() == self_path:
                continue
            text = path.read_text(encoding="utf-8")
            lowered = text.lower()
            for marker in ("launchctl", "best_effort_kickstart_launchagent"):
                if marker in lowered:
                    violations.append(f"{path.relative_to(PROJECT_ROOT)} contains {marker}")
            tree = ast.parse(text, filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    val_lower = node.value.lower()
                    for marker in ("launchctl", "best_effort_kickstart_launchagent"):
                        if marker in val_lower:
                            violations.append(
                                f"{path.relative_to(PROJECT_ROOT)}:{node.lineno} string contains {marker}"
                            )
                elif isinstance(node, ast.Name) and node.id == "best_effort_kickstart_launchagent":
                    violations.append(f"{path.relative_to(PROJECT_ROOT)}:{node.lineno} references {node.id}")

    assert violations == []
