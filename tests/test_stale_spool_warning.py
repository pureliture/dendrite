from __future__ import annotations

import json
import os
import stat
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dendrite.spool_health import (
    STALE_WARNING_FILENAME,
    evaluate_stale_spool_warning,
    read_stale_spool_warning_summary,
)

NOW = 1_800_000_000.0
HOUR = 3600.0


def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()


def _write_entry(root: Path, state: str, name: str, payload: dict) -> Path:
    state_dir = root / state
    state_dir.mkdir(parents=True, exist_ok=True)
    path = state_dir / name
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _warning(root: Path) -> Path:
    return root / STALE_WARNING_FILENAME


def _warning_payload(root: Path) -> dict:
    return json.loads(_warning(root).read_text(encoding="utf-8"))


def test_fresh_pending_no_warning(tmp_path: Path) -> None:
    root = tmp_path / "spool"
    _write_entry(
        root,
        "pending",
        "fresh.json",
        {"provider": "claude", "observed_at": _iso(NOW - HOUR)},
    )

    result = evaluate_stale_spool_warning(root, now_epoch=NOW)

    assert result == {
        "stale_spool_warning": False,
        "stale_spool_count": 0,
        "oldest_age_seconds": 0,
    }
    assert not _warning(root).exists()


def test_stale_pending_via_observed_at_warning_no_leak(tmp_path: Path) -> None:
    root = tmp_path / "spool"
    path = _write_entry(
        root,
        "pending",
        "stale.json",
        {
            "provider": "claude",
            "observed_at": _iso(NOW - 25 * HOUR),
            "runtime_handle": "SENSITIVEHANDLE",
            "session_id": "SENSITIVESESSION",
            "request_id": "SENSITIVEREQUEST",
            "transcript": "SENSITIVEBODY",
            "last_failure": {"error_class": "source_unproven"},
        },
    )
    # mtime reset to now: staleness must come from observed_at, not mtime.
    os.utime(path, (NOW, NOW))

    result = evaluate_stale_spool_warning(root, now_epoch=NOW)

    assert result["stale_spool_warning"] is True
    assert result["stale_spool_count"] == 1
    assert result["oldest_age_seconds"] == int(25 * HOUR)

    warning = _warning(root)
    assert warning.is_file()
    assert stat.S_IMODE(warning.stat().st_mode) == 0o600

    payload = _warning_payload(root)
    assert payload["schema_version"] == "dendrite_stale_spool_warning.v1"
    assert payload["status"] == "stale_pending_detected"
    assert payload["threshold_seconds"] == 86400
    assert payload["stale_count"] == 1
    assert payload["pending_stale_count"] == 1
    assert payload["processing_stale_count"] == 0
    assert payload["oldest_age_seconds"] == int(25 * HOUR)
    assert payload["oldest_observed_at"] == _iso(NOW - 25 * HOUR)
    assert payload["by_provider"] == {"claude": 1}
    assert payload["last_error_classes"] == {"source_unproven": 1}

    text = warning.read_text(encoding="utf-8")
    assert str(root) not in text
    assert str(path) not in text
    assert "SENSITIVEHANDLE" not in text
    assert "SENSITIVESESSION" not in text
    assert "SENSITIVEREQUEST" not in text
    assert "SENSITIVEBODY" not in text


def test_corrupt_json_mtime_fallback_unknown_provider(tmp_path: Path) -> None:
    root = tmp_path / "spool"
    state_dir = root / "pending"
    state_dir.mkdir(parents=True)
    path = state_dir / "broken.json"
    path.write_text("{not-json", encoding="utf-8")
    old = NOW - 25 * HOUR
    os.utime(path, (old, old))

    result = evaluate_stale_spool_warning(root, now_epoch=NOW)

    assert result == {
        "stale_spool_warning": True,
        "stale_spool_count": 1,
        "oldest_age_seconds": int(25 * HOUR),
    }
    payload = _warning_payload(root)
    assert payload["by_provider"] == {"unknown": 1}
    assert payload["last_error_classes"] == {}


def test_stale_processing_counted_separately(tmp_path: Path) -> None:
    root = tmp_path / "spool"
    _write_entry(
        root,
        "processing",
        "busy.json",
        {"provider": "codex", "observed_at": _iso(NOW - 26 * HOUR)},
    )

    result = evaluate_stale_spool_warning(root, now_epoch=NOW)

    assert result["stale_spool_count"] == 1
    payload = _warning_payload(root)
    assert payload["pending_stale_count"] == 0
    assert payload["processing_stale_count"] == 1
    assert payload["by_provider"] == {"codex": 1}


def test_unsupported_provider_and_invalid_error_class_bucketed(tmp_path: Path) -> None:
    root = tmp_path / "spool"
    _write_entry(
        root,
        "pending",
        "weird.json",
        {
            "provider": "supersecretprovider",
            "observed_at": _iso(NOW - 25 * HOUR),
            "last_failure": {"error_class": "bad class/with-secret"},
        },
    )

    evaluate_stale_spool_warning(root, now_epoch=NOW)

    payload = _warning_payload(root)
    assert payload["by_provider"] == {"unsupported": 1}
    assert payload["last_error_classes"] == {"invalid": 1}
    text = _warning(root).read_text(encoding="utf-8")
    assert "supersecretprovider" not in text
    assert "bad class/with-secret" not in text
    assert "with-secret" not in text


def test_warning_removed_after_stale_entry_gone(tmp_path: Path) -> None:
    root = tmp_path / "spool"
    path = _write_entry(
        root,
        "pending",
        "stale.json",
        {"provider": "claude", "observed_at": _iso(NOW - 25 * HOUR)},
    )
    first = evaluate_stale_spool_warning(root, now_epoch=NOW)
    assert first["stale_spool_warning"] is True
    assert _warning(root).is_file()

    path.unlink()
    second = evaluate_stale_spool_warning(root, now_epoch=NOW)

    assert second == {
        "stale_spool_warning": False,
        "stale_spool_count": 0,
        "oldest_age_seconds": 0,
    }
    assert not _warning(root).exists()


def test_symlink_warning_and_root_rejected(tmp_path: Path) -> None:
    root = tmp_path / "spool"
    root.mkdir()
    target = tmp_path / "target.json"
    target.write_text("{}", encoding="utf-8")
    _warning(root).symlink_to(target)

    with pytest.raises(ValueError, match="symlink"):
        evaluate_stale_spool_warning(root, now_epoch=NOW)

    real_root = tmp_path / "real-spool"
    real_root.mkdir()
    link_root = tmp_path / "link-spool"
    link_root.symlink_to(real_root, target_is_directory=True)

    with pytest.raises(ValueError, match="symlink"):
        evaluate_stale_spool_warning(link_root, now_epoch=NOW)


def test_read_summary_is_read_only(tmp_path: Path) -> None:
    root = tmp_path / "spool"

    # Absent: no file/dir creation.
    assert read_stale_spool_warning_summary(root) == {
        "stale_warning_present": False,
        "stale_count": 0,
    }
    assert not root.exists()

    # Present and valid: unchanged bytes/mtime listing after read.
    _write_entry(
        root,
        "pending",
        "stale.json",
        {"provider": "claude", "observed_at": _iso(NOW - 25 * HOUR)},
    )
    evaluate_stale_spool_warning(root, now_epoch=NOW)
    before_bytes = _warning(root).read_bytes()
    before_entries = sorted(p.name for p in root.iterdir())

    assert read_stale_spool_warning_summary(root) == {
        "stale_warning_present": True,
        "stale_count": 1,
    }
    assert _warning(root).read_bytes() == before_bytes
    assert sorted(p.name for p in root.iterdir()) == before_entries

    # Corrupt: false/0 and bytes unchanged.
    _warning(root).write_text("{broken", encoding="utf-8")
    corrupt_bytes = _warning(root).read_bytes()
    assert read_stale_spool_warning_summary(root) == {
        "stale_warning_present": False,
        "stale_count": 0,
    }
    assert _warning(root).read_bytes() == corrupt_bytes

    # Symlink warning: false/0, link and target unchanged.
    _warning(root).unlink()
    target = tmp_path / "elsewhere.json"
    target.write_text(
        json.dumps({"status": "stale_pending_detected", "stale_count": 3}),
        encoding="utf-8",
    )
    _warning(root).symlink_to(target)
    assert read_stale_spool_warning_summary(root) == {
        "stale_warning_present": False,
        "stale_count": 0,
    }
    assert _warning(root).is_symlink()
    assert not target.is_symlink()
