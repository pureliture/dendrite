"""S3-02: the provider registry is the single metadata source.

Covers compat (order, PROVIDER_NAMES, adapter_kind_for), factory
selection for both lanes, source-root / allowed-root hints, the raw
store-kind resolution, and migrate dispatch through migrate_kind.
"""
from __future__ import annotations

import pytest

from dendrite.drain_builder import adapter_for
from dendrite.migrate_roots import default_source_roots
from dendrite.migrate_runner import migrate
from dendrite.providers.registry import (
    ADAPTER_KINDS,
    MIGRATE_KINDS,
    PROVIDER_NAMES,
    adapter_kind_for,
    entry_for,
    get_registry,
    is_known_provider,
    supported_names,
)
from dendrite.raw_source_adapters import (
    FileRawSourceAdapter,
    is_sqlite_raw_provider,
    raw_adapter_for,
    resolve_default_raw_source_path,
)
from dendrite.raw_source_adapters.devin import DevinSqliteRawSourceAdapter
from dendrite.raw_source_adapters.hermes import HermesSqliteRawSourceAdapter
from dendrite.raw_source_adapters.opencode import OpenCodeSqliteRawSourceAdapter
from dendrite.raw_spool import default_allowed_roots
from dendrite.source_adapters.devin import DevinSqliteSourceAdapter
from dendrite.source_adapters.hermes import HermesSqliteSourceAdapter
from dendrite.source_adapters.jsonl_adapter import JsonlSourceAdapter, OmpJsonlSourceAdapter
from dendrite.source_adapters.opencode import OpenCodeSqliteSourceAdapter

_ENV_VARS = (
    "CLAUDE_CONFIG_DIR", "CODEX_HOME", "GEMINI_HOME", "ANTIGRAVITY_BRAIN_ROOT",
    "HERMES_HOME", "GROK_HOME", "OPENCODE_HOME", "OPENCODE_DB_PATH",
    "PI_CODING_AGENT_DIR", "DEVIN_SESSIONS_DIR", "XDG_DATA_HOME", "AK_BRAIN",
)


@pytest.fixture(autouse=True)
def _clean_provider_env(monkeypatch):
    for name in _ENV_VARS:
        monkeypatch.delenv(name, raising=False)


def test_registry_order_and_compat_names_preserved():
    assert supported_names() == (
        "claude", "codex", "gemini", "antigravity", "grok",
        "hermes", "opencode", "omp", "devin",
    )
    assert PROVIDER_NAMES == ("claude", "codex", "gemini", "antigravity", "grok")
    assert tuple(get_registry()) == supported_names()


def test_every_entry_is_complete_and_valid():
    for name in supported_names():
        entry = entry_for(name)
        assert entry.name == name
        assert entry.adapter_kind in ADAPTER_KINDS
        assert entry.migrate_kind in MIGRATE_KINDS
        assert entry.source_root is not None and entry.source_root().name != ""
        assert entry.allowed_roots is not None and entry.allowed_roots()
        assert entry.transcript_adapter_factory is not None
        assert entry.raw_adapter_factory is not None
        assert adapter_kind_for(name) == entry.adapter_kind


def test_sqlite_flags_match_raw_lane():
    for name, expected in {
        "hermes": True, "opencode": True, "devin": True,
        "claude": False, "codex": False, "omp": False, "grok": False,
    }.items():
        assert entry_for(name).is_sqlite is expected
        assert is_sqlite_raw_provider(name) is expected
    assert is_sqlite_raw_provider("nope") is False


def test_unknown_provider_fails_closed_everywhere():
    assert not is_known_provider("nope")
    with pytest.raises(ValueError, match="source_unproven"):
        entry_for("nope")
    with pytest.raises(ValueError, match="source_unproven"):
        adapter_kind_for("nope")
    with pytest.raises(ValueError, match="source_unproven"):
        adapter_for("nope")
    with pytest.raises(ValueError, match="source_unproven"):
        raw_adapter_for("nope")
    assert default_allowed_roots("nope") == []
    assert resolve_default_raw_source_path("nope") == ""


def test_transcript_adapter_factory_per_provider():
    expected = {
        "claude": JsonlSourceAdapter, "codex": JsonlSourceAdapter,
        "gemini": JsonlSourceAdapter, "antigravity": JsonlSourceAdapter,
        "grok": JsonlSourceAdapter, "omp": OmpJsonlSourceAdapter,
        "hermes": HermesSqliteSourceAdapter,
        "opencode": OpenCodeSqliteSourceAdapter,
        "devin": DevinSqliteSourceAdapter,
    }
    for name, cls in expected.items():
        assert isinstance(adapter_for(name), cls), name


def test_raw_adapter_factory_per_provider():
    expected = {
        "hermes": HermesSqliteRawSourceAdapter,
        "opencode": OpenCodeSqliteRawSourceAdapter,
        "devin": DevinSqliteRawSourceAdapter,
    }
    for name in supported_names():
        assert isinstance(raw_adapter_for(name), expected.get(name, FileRawSourceAdapter)), name


def test_default_source_roots_cover_registry_and_honour_env(tmp_path, monkeypatch):
    roots = default_source_roots()
    assert set(roots) == set(supported_names())

    hermes_home = tmp_path / "hermes-home"
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    db = tmp_path / "custom.db"
    monkeypatch.setenv("OPENCODE_DB_PATH", str(db))
    roots = default_source_roots()
    assert roots["hermes"] == hermes_home
    assert roots["opencode"] == db


def test_default_allowed_roots_from_registry(tmp_path, monkeypatch):
    claude_base = tmp_path / "claude-config"
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_base))
    assert default_allowed_roots("claude") == [claude_base / "projects", claude_base]

    hermes_home = tmp_path / "hermes-home"
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    assert default_allowed_roots("hermes") == [hermes_home]


def test_antigravity_allowed_roots_include_configured_brain_and_default(tmp_path, monkeypatch):
    custom_brain = tmp_path / "custom-antigravity-brain"
    ak_brain = tmp_path / "headless-antigravity-brain"
    monkeypatch.setenv("ANTIGRAVITY_BRAIN_ROOT", str(custom_brain))
    monkeypatch.setenv("AK_BRAIN", str(ak_brain))
    roots = default_allowed_roots("antigravity")
    assert custom_brain in roots
    assert ak_brain in roots
    assert any(str(root).endswith(".gemini/antigravity") for root in roots)
    assert any(str(root).endswith(".gemini/antigravity-cli/brain") for root in roots)


def test_resolve_default_raw_source_path_uses_raw_store_kind(tmp_path, monkeypatch):
    # Non-sqlite providers never fabricate a store path.
    assert resolve_default_raw_source_path("claude") == ""
    assert resolve_default_raw_source_path("omp") == ""

    # direct_file: the opencode/devin root itself is the store file.
    db = tmp_path / "opencode.db"
    db.write_text("x", encoding="utf-8")
    monkeypatch.setenv("OPENCODE_DB_PATH", str(db))
    assert resolve_default_raw_source_path("opencode") == str(db)

    # Missing store file -> "" (never fabricated), hermes profile db absent.
    monkeypatch.setenv("OPENCODE_DB_PATH", str(tmp_path / "missing.db"))
    assert resolve_default_raw_source_path("opencode") == ""
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes-home"))
    assert resolve_default_raw_source_path("hermes", {}) == ""


def test_migrate_dispatches_via_migrate_kind_on_empty_roots(tmp_path):
    empty = tmp_path / "empty"
    empty.mkdir()
    roots = {name: empty for name in supported_names()}
    result = migrate(
        spool_root=tmp_path / "spool",
        roots=roots,
        providers=["claude", "codex", "grok", "antigravity", "omp"],
        dry_run=True,
    )
    assert result["dry_run"] is True
    for name in ("claude", "codex", "grok", "antigravity", "omp"):
        assert result["by_provider"][name]["found"] == 0, name
        assert result["by_provider"][name]["errors"] == 0, name
