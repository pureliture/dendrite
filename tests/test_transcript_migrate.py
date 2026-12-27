from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from dendrite.migrate_runner import (
    build_antigravity_migration_request,
    build_migration_request,
    default_source_roots,
    enumerate_antigravity_sessions,
    enumerate_sessions,
    discover_hermes_profile_stores,
    migrate,
    parse_source_root_overrides,
)
from dendrite.source_adapters.hermes import count_hermes_sessions, enumerate_hermes_sessions


@pytest.fixture(autouse=True)
def _trusted_migration_roots(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("GEMINI_HOME", str(tmp_path))
    monkeypatch.setenv("ANTIGRAVITY_BRAIN_ROOT", str(tmp_path))
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))


def _make_session(root: Path, rel: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    # content is irrelevant: migration is locator-only and never reads it
    path.write_text('{"type":"user"}\n', encoding="utf-8")
    return path


def _roots(tmp_path: Path) -> dict[str, Path]:
    codex = tmp_path / "sessions"
    claude = tmp_path / "claude"
    _make_session(codex, "2026/06/sess-a.jsonl")
    _make_session(codex, "2026/06/sess-b.jsonl")
    _make_session(claude, "projects/neurons/sess-c.jsonl")
    _make_session(claude, "notes.txt")  # ignored (not jsonl)
    return {"codex": codex, "claude": claude}


# --- enumeration --------------------------------------------------------------


def test_enumerate_finds_jsonl_only(tmp_path):
    roots = _roots(tmp_path)
    codex_files = enumerate_sessions(roots["codex"])
    assert len(codex_files) == 2
    assert all(p.suffix == ".jsonl" for p in codex_files)
    claude_files = enumerate_sessions(roots["claude"])
    assert len(claude_files) == 1  # notes.txt excluded


def test_enumerate_missing_root_is_empty(tmp_path):
    assert enumerate_sessions(tmp_path / "nope") == []


def test_enumerate_skips_symlinks(tmp_path):
    root = tmp_path / "codex"
    real = _make_session(root, "real.jsonl")
    link = root / "link.jsonl"
    link.symlink_to(real)
    assert enumerate_sessions(root) == [real]


# --- antigravity (brain conversation dirs) ------------------------------------


def _make_antigravity_brain(root: Path) -> Path:
    _make_session(root, "conv-a/.system_generated/logs/transcript.jsonl")
    _make_session(root, "conv-a/.system_generated/logs/transcript_full.jsonl")
    _make_session(root, "conv-a/.system_generated/logs/00000000.jsonl")
    _make_session(root, "conv-a/.system_generated/logs/output.txt")
    _make_session(root, "conv-b/transcript.jsonl")
    _make_session(root, "conv-b/transcript_full.jsonl")
    _make_session(root, "conv-b/chunks/00000000.jsonl")
    _make_session(root, "conv-b/chunks/00000001.jsonl")
    _make_session(root, "conv-b/output.txt")
    _make_session(root, "conv-b/scratch/note.jsonl")
    return root


def test_enumerate_antigravity_one_per_conversation(tmp_path):
    brain = _make_antigravity_brain(tmp_path / "brain")
    files = enumerate_antigravity_sessions(brain)
    assert len(files) == 2
    assert [p.name for p in files] == ["transcript_full.jsonl", "transcript_full.jsonl"]
    conversations = {p.relative_to(brain).parts[0] for p in files}
    assert conversations == {"conv-a", "conv-b"}


def test_enumerate_antigravity_missing_root_is_empty(tmp_path):
    assert enumerate_antigravity_sessions(tmp_path / "nope") == []


def test_antigravity_migrate_spools_one_per_conversation(tmp_path):
    brain = _make_antigravity_brain(tmp_path / "brain")
    spool = tmp_path / "spool"
    report = migrate(
        spool_root=spool, roots={"antigravity": brain}, providers=["antigravity"]
    )
    assert report["by_provider"]["antigravity"]["found"] == 2
    assert report["spooled"] == 2
    assert report["errors"] == 0
    requests = [json.loads(p.read_text(encoding="utf-8")) for p in sorted((spool / "pending").glob("*.json"))]
    assert len(requests) == 2
    assert {req["session_id"] for req in requests} == {"conv-a", "conv-b"}
    assert all(req["content_policy"] == "locator_only" for req in requests)
    assert all(
        req["source_locator"]["runtime_handle"].endswith("transcript_full.jsonl") for req in requests
    )


def test_default_antigravity_root_is_brain(tmp_path, monkeypatch):
    monkeypatch.delenv("ANTIGRAVITY_BRAIN_ROOT", raising=False)
    roots = default_source_roots()
    assert roots["antigravity"] == Path.home() / ".gemini" / "antigravity" / "brain"
    cli_brain = tmp_path / "antigravity-cli" / "brain"
    monkeypatch.setenv("ANTIGRAVITY_BRAIN_ROOT", str(cli_brain))
    assert default_source_roots()["antigravity"] == cli_brain
    monkeypatch.setenv("ANTIGRAVITY_BRAIN_ROOT", str(cli_brain))
    overridden = parse_source_root_overrides([f"antigravity={cli_brain}"])
    assert overridden["antigravity"] == cli_brain


def test_build_antigravity_migration_request_is_locator_only(tmp_path):
    path = _make_session(tmp_path / "brain", "conv-x/transcript_full.jsonl")
    req = build_antigravity_migration_request(path, "conv-x", project="neurons")
    assert req["provider"] == "antigravity"
    assert req["session_id"] == "conv-x"
    assert req["content_policy"] == "locator_only"
    assert req["source_locator"]["runtime_handle"] == str(path)


# --- migrate ------------------------------------------------------------------


def test_dry_run_counts_but_spools_nothing(tmp_path):
    roots = _roots(tmp_path)
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots=roots, providers=["codex", "claude"], dry_run=True)
    assert report["dry_run"] is True
    assert report["spooled"] == 3
    assert report["by_provider"]["codex"]["found"] == 2
    assert not spool.exists() or not list((spool / "pending").glob("*.json"))


def test_migrate_spools_locator_only_requests(tmp_path):
    roots = _roots(tmp_path)
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots=roots, providers=["codex", "claude"])
    assert report["spooled"] == 3
    assert report["errors"] == 0

    pending = sorted((spool / "pending").glob("*.json"))
    assert len(pending) == 3
    for f in pending:
        req = json.loads(f.read_text(encoding="utf-8"))
        assert req["content_policy"] == "locator_only"
        assert req["source_locator"]["runtime_handle"].endswith(".jsonl")
        assert req["source_locator"]["raw_path_present"] is True
        # no raw transcript content fields leaked into the request
        for forbidden in ("conversation", "messages", "transcript", "turns"):
            assert forbidden not in req


def test_provider_filter(tmp_path):
    roots = _roots(tmp_path)
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots=roots, providers=["codex"])
    assert report["spooled"] == 2
    assert "claude" not in report["by_provider"]


def test_limit_caps_per_provider(tmp_path):
    roots = _roots(tmp_path)
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots=roots, providers=["codex"], limit=1)
    assert report["by_provider"]["codex"]["spooled"] == 1


def test_root_unavailable_reported(tmp_path):
    spool = tmp_path / "spool"
    report = migrate(
        spool_root=spool, roots={"codex": tmp_path / "missing"}, providers=["codex"], dry_run=True
    )
    assert report["by_provider"]["codex"]["status"] == "root_unavailable"
    assert report["spooled"] == 0


def test_unsupported_provider_reported(tmp_path):
    report = migrate(spool_root=tmp_path / "s", roots={}, providers=["openai"], dry_run=True)
    assert report["by_provider"]["openai"]["status"] == "unsupported_provider"


# --- request builder + overrides ---------------------------------------------


def test_build_migration_request_is_valid_locator_only(tmp_path):
    path = _make_session(tmp_path / "sessions", "s.jsonl")
    req = build_migration_request("codex", path, project="neurons")
    assert req["provider"] == "codex"
    assert req["content_policy"] == "locator_only"
    assert req["source_locator"]["runtime_handle"] == str(path)
    assert req["source_locator"]["locator_hash"].startswith("sha256:")
    assert req["project_provenance"] == "migration_fallback"


def test_gemini_migration_request_derives_session_id_from_filename(tmp_path):
    chats = tmp_path / "gemini" / "tmp" / "proj" / "chats"
    split_a = _make_session(chats, "session-2026-06-07T04-05-96373a3d.jsonl")
    split_b = _make_session(chats, "session-2026-06-07T05-11-96373a3d.jsonl")
    uuid_file = _make_session(chats, "e3e6797f-a3f4-480d-996a-6d7f9b9e570e.jsonl")
    req_a = build_migration_request("gemini", split_a, project="proj")
    req_b = build_migration_request("gemini", split_b, project="proj")
    req_uuid = build_migration_request("gemini", uuid_file, project="proj")
    # split files of one conversation share the trailing id token
    assert req_a["session_id"] == "96373a3d"
    assert req_b["session_id"] == "96373a3d"
    assert req_a["session_id_hash"] == req_b["session_id_hash"]
    assert req_uuid["session_id"] == "e3e6797f-a3f4-480d-996a-6d7f9b9e570e"
    assert req_uuid["session_id_hash"] != req_a["session_id_hash"]


def test_gemini_migrate_dry_run_has_no_errors(tmp_path):
    root = tmp_path / "gemini" / "tmp"
    _make_session(root / "proj" / "chats", "session-2026-06-07T04-05-96373a3d.jsonl")
    _make_session(root / "proj" / "chats", "e3e6797f-a3f4-480d-996a-6d7f9b9e570e.jsonl")
    report = migrate(
        spool_root=tmp_path / "spool", roots={"gemini": root}, providers=["gemini"], dry_run=True
    )
    assert report["errors"] == 0
    assert report["by_provider"]["gemini"]["found"] == 2
    assert report["by_provider"]["gemini"]["spooled"] == 2


def test_parse_source_root_overrides(tmp_path):
    roots = parse_source_root_overrides([f"gemini={tmp_path}/g", f"antigravity={tmp_path}/a"])
    assert roots["gemini"] == Path(f"{tmp_path}/g")
    assert roots["antigravity"] == Path(f"{tmp_path}/a")
    # untouched providers keep defaults
    assert roots["codex"] == default_source_roots()["codex"]


def test_parse_source_root_overrides_rejects_bad(tmp_path):
    with pytest.raises(ValueError):
        parse_source_root_overrides(["nopath"])
    with pytest.raises(ValueError):
        parse_source_root_overrides(["unknownprovider=/x"])


# --- hermes (SQLite store) migration -----------------------------------------


def _make_hermes_db(path: Path, sessions: dict[str, list[tuple[str, str]]]) -> None:
    conn = sqlite3.connect(str(path))
    try:
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "session_id TEXT, role TEXT, content TEXT, timestamp INTEGER)"
        )
        ts = 0
        for sid, msgs in sessions.items():
            for role, content in msgs:
                conn.execute(
                    "INSERT INTO messages (session_id, role, content, timestamp) VALUES (?, ?, ?, ?)",
                    (sid, role, content, ts),
                )
                ts += 1
        conn.commit()
    finally:
        conn.close()


def _make_hermes_db_no_session_col(path: Path) -> None:
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, role TEXT, content TEXT)")
        conn.execute("INSERT INTO messages (role, content) VALUES ('user', 'hi')")
        conn.commit()
    finally:
        conn.close()


def test_enumerate_hermes_sessions_limit_bounds(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"s-c": [("user", "x")], "s-a": [("user", "y")], "s-b": [("user", "z"), ("assistant", "w")]})
    assert enumerate_hermes_sessions(db, limit=0) == []
    assert enumerate_hermes_sessions(db, limit=-1) == []
    assert enumerate_hermes_sessions(db, limit=2) == ["s-a", "s-b"]
    assert enumerate_hermes_sessions(db, limit=None) == ["s-a", "s-b", "s-c"]
    assert enumerate_hermes_sessions(db) == ["s-a", "s-b", "s-c"]
    assert count_hermes_sessions(db) == 3


def test_count_hermes_sessions_no_session_col_and_unusable_db(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db_no_session_col(db)
    assert count_hermes_sessions(db) == 1
    assert enumerate_hermes_sessions(db, limit=2) == [""]
    assert enumerate_hermes_sessions(db, limit=0) == []
    bad = tmp_path / "bad.db"
    bad.write_text("not a sqlite database\n", encoding="utf-8")
    assert count_hermes_sessions(bad) == 0
    assert count_hermes_sessions(tmp_path / "missing.db") == 0


def test_enumerate_hermes_sessions_distinct_sorted(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"s-b": [("user", "x")], "s-a": [("user", "y"), ("assistant", "z")]})
    assert enumerate_hermes_sessions(db) == ["s-a", "s-b"]


def test_enumerate_hermes_single_session_when_no_session_col(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db_no_session_col(db)
    assert enumerate_hermes_sessions(db) == [""]


def test_enumerate_hermes_empty_for_non_sqlite(tmp_path):
    f = tmp_path / "state.db"
    f.write_text("not a sqlite database\n", encoding="utf-8")
    assert enumerate_hermes_sessions(f) == []


def test_enumerate_hermes_is_read_only(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"s": [("user", "x")]})
    before = db.stat()
    enumerate_hermes_sessions(db)
    after = db.stat()
    assert (after.st_mtime_ns, after.st_size) == (before.st_mtime_ns, before.st_size)


def test_hermes_migrate_dry_run_counts_sessions(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"a": [("u", "1")], "b": [("u", "2")], "c": [("u", "3")]})
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots={"hermes": db}, providers=["hermes"], dry_run=True)
    assert report["by_provider"]["hermes"]["found"] == 3
    assert not spool.exists() or not list((spool / "pending").glob("*.json"))


def test_discover_hermes_profile_stores_finds_default_and_named(tmp_path):
    hermes_home = tmp_path / ".hermes"
    default_db = hermes_home / "state.db"
    metis_db = hermes_home / "profiles" / "metis" / "state.db"
    atlas_db = hermes_home / "profiles" / "atlas" / "state.db"
    default_db.parent.mkdir()
    metis_db.parent.mkdir(parents=True)
    atlas_db.parent.mkdir(parents=True)
    _make_hermes_db(default_db, {"d": [("u", "1")]})
    _make_hermes_db(metis_db, {"m": [("u", "2")]})
    _make_hermes_db(atlas_db, {"a": [("u", "3")]})

    stores = discover_hermes_profile_stores(hermes_home)

    assert [(store.profile, store.path.name) for store in stores] == [
        ("default", "state.db"),
        ("atlas", "state.db"),
        ("metis", "state.db"),
    ]


def test_discover_hermes_profile_store_keeps_named_hermes_home_identity(tmp_path):
    metis_home = tmp_path / ".hermes" / "profiles" / "metis"
    metis_db = metis_home / "state.db"
    metis_home.mkdir(parents=True)
    _make_hermes_db(metis_db, {"m": [("u", "2")]})

    stores = discover_hermes_profile_stores(metis_home)

    assert [(store.profile, store.path.name) for store in stores] == [("metis", "state.db")]


def test_hermes_migrate_dry_run_reports_profile_aggregates_without_private_values(tmp_path):
    hermes_home = tmp_path / ".hermes"
    default_db = hermes_home / "state.db"
    metis_db = hermes_home / "profiles" / "metis" / "state.db"
    default_db.parent.mkdir()
    metis_db.parent.mkdir(parents=True)
    _make_hermes_db(default_db, {"same-session": [("u", "1")]})
    _make_hermes_db(metis_db, {"same-session": [("u", "2")], "metis-only": [("u", "3")]})

    report = migrate(spool_root=tmp_path / "spool", roots={"hermes": hermes_home}, providers=["hermes"], dry_run=True)

    hermes = report["by_provider"]["hermes"]
    assert hermes["found"] == 3
    assert hermes["profiles"]["default"]["found"] == 1
    assert hermes["profiles"]["metis"]["found"] == 2
    blob = json.dumps(report, sort_keys=True)
    assert str(default_db) not in blob
    assert str(metis_db) not in blob
    assert "same-session" not in blob


def test_hermes_migrate_spools_per_session_locator_only(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"a": [("u", "1")], "b": [("u", "2")]})
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots={"hermes": db}, providers=["hermes"], limit=2)
    assert report["by_provider"]["hermes"]["spooled"] == 2

    pending = sorted((spool / "pending").glob("*.json"))
    assert len(pending) == 2
    sids = set()
    for f in pending:
        req = json.loads(f.read_text(encoding="utf-8"))
        assert req["provider"] == "hermes"
        assert req["content_policy"] == "locator_only"
        assert req["source_locator"]["runtime_handle"] == str(db)
        sids.add(req["session_id"])
        assert str(db) not in json.dumps(req["public_summary"], sort_keys=True)
    assert sids == {"a", "b"}


def test_hermes_migrate_spools_profile_scoped_requests(tmp_path):
    hermes_home = tmp_path / ".hermes"
    default_db = hermes_home / "state.db"
    metis_db = hermes_home / "profiles" / "metis" / "state.db"
    default_db.parent.mkdir()
    metis_db.parent.mkdir(parents=True)
    _make_hermes_db(default_db, {"same-session": [("u", "1")]})
    _make_hermes_db(metis_db, {"same-session": [("u", "2")]})
    spool = tmp_path / "spool"

    report = migrate(spool_root=spool, roots={"hermes": hermes_home}, providers=["hermes"], limit=1)

    assert report["by_provider"]["hermes"]["profiles"]["default"]["spooled"] == 1
    assert report["by_provider"]["hermes"]["profiles"]["metis"]["spooled"] == 1
    pending = sorted((spool / "pending").glob("*.json"))
    requests = [json.loads(path.read_text(encoding="utf-8")) for path in pending]
    assert {request["hermes_profile"] for request in requests} == {"default", "metis"}
    assert len({request["session_id_hash"] for request in requests}) == 2


def test_hermes_migrate_can_filter_named_profile(tmp_path):
    hermes_home = tmp_path / ".hermes"
    default_db = hermes_home / "state.db"
    metis_db = hermes_home / "profiles" / "metis" / "state.db"
    default_db.parent.mkdir()
    metis_db.parent.mkdir(parents=True)
    _make_hermes_db(default_db, {"default-session": [("u", "1")]})
    _make_hermes_db(metis_db, {"metis-session": [("u", "2")]})
    spool = tmp_path / "spool"

    report = migrate(
        spool_root=spool,
        roots={"hermes": hermes_home},
        providers=["hermes"],
        hermes_profiles=["metis"],
        limit=1,
    )

    assert set(report["by_provider"]["hermes"]["profiles"]) == {"metis"}
    pending = sorted((spool / "pending").glob("*.json"))
    assert len(pending) == 1
    request = json.loads(pending[0].read_text(encoding="utf-8"))
    assert request["hermes_profile"] == "metis"
    assert request["session_id"] == "metis-session"


def test_hermes_migrate_limit(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"a": [("u", "1")], "b": [("u", "2")], "c": [("u", "3")]})
    spool = tmp_path / "spool"
    report = migrate(spool_root=spool, roots={"hermes": db}, providers=["hermes"], limit=1)
    assert report["by_provider"]["hermes"]["spooled"] == 1
    assert len(list((spool / "pending").glob("*.json"))) == 1


def test_hermes_migrate_is_idempotent(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"a": [("u", "1")], "b": [("u", "2")]})
    spool = tmp_path / "spool"
    migrate(spool_root=spool, roots={"hermes": db}, providers=["hermes"], limit=2)
    migrate(spool_root=spool, roots={"hermes": db}, providers=["hermes"], limit=2)
    # second run must not create duplicate spool files
    assert len(list((spool / "pending").glob("*.json"))) == 2


def test_hermes_migrate_report_is_path_and_session_id_free(tmp_path):
    # The migration report must carry counts only — never the raw store path or
    # session ids (guards against a future "add root for symmetry" edit).
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"sess-aaa": [("user", "1")], "sess-bbb": [("user", "2")]})
    report = migrate(spool_root=tmp_path / "spool", roots={"hermes": db}, providers=["hermes"], limit=2)
    hermes = report["by_provider"]["hermes"]
    assert "root" not in hermes
    blob = json.dumps(report)
    assert str(db) not in blob
    assert "sess-aaa" not in blob
    assert "sess-bbb" not in blob


def test_hermes_migrate_blocks_unbounded_non_dry_run(tmp_path):
    db = tmp_path / "state.db"
    _make_hermes_db(db, {"sess-aaa": [("user", "1")], "sess-bbb": [("user", "2")]})
    spool = tmp_path / "spool"

    report = migrate(spool_root=spool, roots={"hermes": db}, providers=["hermes"])

    hermes = report["by_provider"]["hermes"]
    assert hermes["status"] == "bounded_limit_required"
    assert hermes["found"] == 2
    assert hermes["spooled"] == 0
    assert not spool.exists() or not list((spool / "pending").glob("*.json"))


def test_hermes_migrate_root_unavailable(tmp_path):
    report = migrate(
        spool_root=tmp_path / "s",
        roots={"hermes": tmp_path / "missing.db"},
        providers=["hermes"],
        dry_run=True,
    )
    assert report["by_provider"]["hermes"]["status"] == "root_unavailable"
    assert report["spooled"] == 0
