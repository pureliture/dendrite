"""Provider source roots.

The per-provider root hints now live in
:mod:`dendrite.providers.registry` (S3-02); this module only derives
the ``{provider: Path}`` mapping from the registry so existing
callers keep the same return shape and env-override behaviour.
"""
from __future__ import annotations

from pathlib import Path

from .providers.registry import get_registry


def default_source_roots() -> dict[str, Path]:
    roots: dict[str, Path] = {}
    for name, entry in get_registry().items():
        if entry.source_root is not None:
            roots[name] = entry.source_root()
    return roots
