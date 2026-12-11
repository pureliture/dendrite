"""Shared path validation and session-file reading."""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path


def source_path(value) -> Path:
    if not isinstance(value, str) or not value:
        raise ValueError("source_unproven")
    path = Path(value)
    if path.is_symlink():
        raise ValueError("source_policy_blocked")
    if not path.exists() or not path.is_file():
        raise ValueError("source_unreadable")
    return path


def read_source_text(path: Path) -> str:
    """Read a session file as text, decompressing ``.zst`` copies.

    codex compresses finished sessions to ``rollout-*.jsonl.zst``; the
    redacted lane must see the same text as the plain ``.jsonl``. Raises
    ``ValueError("source_unreadable")`` on any read/decompress failure,
    matching the previous plain-text behaviour.
    """
    try:
        if path.name.endswith(".zst"):
            return _decompress_zstd(path).decode("utf-8", errors="replace")
        return path.read_text(encoding="utf-8", errors="replace")
    except ValueError:
        raise
    except OSError as exc:
        raise ValueError("source_unreadable") from exc


def _decompress_zstd(path: Path) -> bytes:
    try:
        from compression import zstd  # Python 3.14+ stdlib (PEP 784)
    except ImportError:
        return _decompress_zstd_via_cli(path)
    try:
        with zstd.open(path, "rb") as reader:
            return reader.read()
    except (OSError, zstd.ZstdError) as exc:
        raise ValueError("source_unreadable") from exc


def _decompress_zstd_via_cli(path: Path) -> bytes:
    """Fallback for Python <3.14: shell out to the ``zstd`` CLI."""
    exe = shutil.which("zstd")
    if not exe:
        raise ValueError("source_unreadable")
    try:
        proc = subprocess.run(
            [exe, "-d", "-c", "-q", "--", str(path)],
            capture_output=True,
            check=False,
        )
    except OSError as exc:
        raise ValueError("source_unreadable") from exc
    if proc.returncode != 0:
        raise ValueError("source_unreadable")
    return proc.stdout
