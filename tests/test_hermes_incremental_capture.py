"""Hermes incremental rowid-capture regression tests.

The SQLite fixtures in this file are synthetic and tiny. They model the
upstream Hermes schema shape (sessions/messages, active/compacted flags,
display_identity clones) without copying any real transcript content.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path

from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.drain_builder import build_drain_documents
from dendrite.hermes_reconcile import reconcile_hermes_sessions
from dendrite.providers.normalize import normalize_provider_capture_request
from dendrite.source_adapters.hermes import read_hermes_session_rows
from dendrite.transcript_drain import drain_transcript_spool_once

SESSION_ID = "hermes-incremental-test-session"
OTHER_SESSION_ID = "hermes-incremental-other-session"
WINDOW_DIGEST = "sha256:" + ("a" * 64)


class _RecordingIngress:
    def __init__(self):
        self.calls = []

    def enqueue_document(self, *, source, packed, content_hash, target_profile, kind, idempotency_key):
        self.calls.append(
            {
                "source": source,
                "packed": packed,
                "content_hash": content_hash,
                "target_profile": target_profile,
                "kind": kind,
                "idempotency_key": idempotency_key,
            }
        )
        return {"status": "queued", "job_id": "job-test"}


def _row(role, content, uid, *, timestamp, active=1, compacted=0, summary=0):
    return {
        "role": role,
        "content": content,
        "uid": uid,
        "timestamp": float(timestamp),
        "active": active,
        "compacted": compacted,
        "summary": summary,
    }


def _insert_fixture_message(conn: sqlite3.Connection, session_id: str, row: dict) -> None:
    available = {str(item[1]) for item in conn.execute("PRAGMA table_info(messages)")}
    columns = [
        "session_id", "role", "content", "timestamp", "active", "compacted", "_compressed_summary",
    ]
    values = [
        session_id,
        row["role"],
        row["content"],
        row["timestamp"],
        row.get("active", 1),
        row.get("compacted", 0),
        row.get("summary", 0),
    ]
    if "message_uid" in available:
        columns.extend(["message_uid", "absorbed_message_uids"])
        values.extend([row.get("uid"), row.get("absorbed")])
    if "display_identity" in available:
        # fixture의 uid 인자는 upstream display_identity의 logical seed 역할만 한다.
        # 실제 DB처럼 digest는 BLOB로 저장하고 plaintext identity는 두지 않는다.
        identity_seed = row.get("uid") or f"{row['role']}\x00{row['content']}\x00{row['timestamp']}"
        columns.append("display_identity")
        values.append(hashlib.sha256(str(identity_seed).encode("utf-8")).digest())
    columns.append("tool_call_id")
    values.append(row.get("tool_call_id"))
    placeholders = ", ".join("?" for _ in values)
    conn.execute(
        f"INSERT INTO messages ({', '.join(columns)}) VALUES ({placeholders})",
        values,
    )


def _write_hermes_store(
    path: Path,
    rows: list[dict],
    *,
    session_id: str = SESSION_ID,
    cwd: str | None = None,
    git_repo_root: str | None = None,
    message_count: int | None = None,
    include_message_uid: bool = False,
    include_display_identity: bool = True,
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE sessions ("
            "id TEXT PRIMARY KEY, started_at REAL, ended_at REAL, message_count INTEGER, "
            "cwd TEXT, git_repo_root TEXT, last_activity_at REAL)"
        )
        optional_columns = []
        if include_message_uid:
            optional_columns.extend(["message_uid TEXT", "absorbed_message_uids TEXT"])
        if include_display_identity:
            optional_columns.append("display_identity BLOB")
        optional_sql = (", " + ", ".join(optional_columns)) if optional_columns else ""
        conn.execute(
            "CREATE TABLE messages ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT, role TEXT, content TEXT, "
            f"timestamp REAL, active INTEGER, compacted INTEGER, _compressed_summary INTEGER{optional_sql}, "
            "tool_call_id TEXT)"
        )
        conn.execute("CREATE INDEX idx_messages_session_id ON messages(session_id, id)")
        active_count = sum(1 for row in rows if row.get("active", 1) == 1)
        conn.execute(
            "INSERT INTO sessions (id, started_at, ended_at, message_count, cwd, git_repo_root, last_activity_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                session_id,
                1.0,
                None,
                active_count if message_count is None else message_count,
                cwd,
                git_repo_root,
                max((float(row["timestamp"]) for row in rows), default=1.0),
            ),
        )
        for row in rows:
            _insert_fixture_message(conn, session_id, row)
        conn.commit()
    finally:
        conn.close()
    return path


def _age_store(path: Path, *, seconds: int = 900) -> None:
    import time

    old = time.time() - seconds
    os.utime(path, (old, old))


def _default_store(home: Path, rows: list[dict], **kwargs) -> Path:
    return _write_hermes_store(home / "state.db", rows, **kwargs)


def _reconcile(home: Path, spool: Path, **overrides):
    options = {
        "spool_root": spool,
        "hermes_home": home,
        "debounce_seconds": 0,
        "max_captures": 25,
        "max_range_bytes": 1024 * 1024,
        "max_pending_bytes": 256 * 1024 * 1024,
        "max_transcript_bytes": 32 * 1024 * 1024,
    }
    options.update(overrides)
    return reconcile_hermes_sessions(**options)


def _pending_requests(spool: Path) -> list[dict]:
    return [
        json.loads(path.read_text(encoding="utf-8"))
        for path in sorted((spool / "pending").glob("*.json"), key=lambda item: item.stat().st_mtime_ns)
    ]


def _drain(spool: Path, *, max_items: int = 20, max_transcript_bytes=None):
    ingress = _RecordingIngress()
    kwargs = {
        "capture_spool": TranscriptCaptureSpool(spool),
        "ingress": ingress,
        "target_profile": "index-transcript-memory",
        "max_items": max_items,
    }
    if max_transcript_bytes is not None:
        kwargs["max_transcript_bytes"] = max_transcript_bytes
    report = drain_transcript_spool_once(**kwargs)
    return report, ingress


def test_reconcile_enqueues_rowid_window_then_only_new_rows(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic alpha", "uid-alpha", timestamp=10),
            _row("assistant", "synthetic beta", "uid-beta", timestamp=20),
        ],
        cwd="/Users/example/Projects/neurons",
    )
    _age_store(db)

    first = _reconcile(home, spool)

    assert first["status"] == "ok"
    assert first["captures_enqueued"] == 1
    requests = _pending_requests(spool)
    assert len(requests) == 1
    window = requests[0]["capture_window"]
    assert (window["rowid_start"], window["rowid_end"]) == (1, 2)
    assert window["row_count"] == 2
    assert requests[0]["project"] == "neurons"

    report, ingress = _drain(spool)
    assert report["status"] == "queued"
    body = ingress.calls[0]["packed"].body
    assert "synthetic alpha" in body
    assert "synthetic beta" in body

    conn = sqlite3.connect(db)
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic gamma", "uid-gamma", timestamp=30))
    conn.commit()
    conn.close()
    _age_store(db)

    second = _reconcile(home, spool)
    assert second["captures_enqueued"] == 1
    new_request = _pending_requests(spool)[0]
    assert (new_request["capture_window"]["rowid_start"], new_request["capture_window"]["rowid_end"]) == (3, 3)

    third = _reconcile(home, spool)
    assert third["captures_enqueued"] == 0
    assert len(_pending_requests(spool)) == 1


def test_active_row_in_place_rewrite_uses_append_only_first_seen_semantics(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic before rewrite", "uid-rewrite", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    for path in (spool / "pending").glob("*.json"):
        path.unlink()

    conn = sqlite3.connect(db)
    conn.execute(
        "UPDATE messages SET content = ? WHERE session_id = ? AND active = 1",
        ("synthetic after rewrite", SESSION_ID),
    )
    conn.commit()
    conn.close()
    _age_store(db)

    report = _reconcile(home, spool)

    # Hermes active row는 같은 rowid에서 in-place rewrite될 수 있다. 그 row를 다시
    # 읽으려면 live context를 매번 통째로 hash해야 하므로 이번 설계에서는 append-only
    # physical history를 유지한다. rewind/regenerate처럼 fresh rowid를 받는 replacement는
    # 새 window로 capture된다.
    assert report["captures_enqueued"] == 0
    assert _pending_requests(spool) == []


def test_crash_before_cursor_commit_reproduces_same_request_and_spool_dedupes(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic once", "uid-once", timestamp=10)])
    _age_store(db)

    first = _reconcile(home, spool)
    request_id = _pending_requests(spool)[0]["request_id"]
    cursor_db = spool / "state" / "hermes-incremental-cursor.sqlite3"
    assert cursor_db.is_file()
    cursor_db.unlink()

    second = _reconcile(home, spool)

    assert first["captures_enqueued"] == 1
    assert second["captures_enqueued"] == 1
    requests = _pending_requests(spool)
    assert len(requests) == 1
    assert requests[0]["request_id"] == request_id


def test_compaction_clone_with_same_display_identity_is_not_reshipped(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic original one", "uid-one", timestamp=10),
            _row("assistant", "synthetic carried tail", "uid-tail", timestamp=20),
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    for path in (spool / "pending").glob("*.json"):
        path.unlink()

    conn = sqlite3.connect(db)
    conn.execute("UPDATE messages SET active = 0, compacted = 1 WHERE session_id = ?", (SESSION_ID,))
    _insert_fixture_message(
        conn,
        SESSION_ID,
        _row("assistant", "synthetic compaction summary", "uid-summary", timestamp=30, summary=1),
    )
    _insert_fixture_message(
        conn,
        SESSION_ID,
        _row("assistant", "synthetic carried tail", "uid-tail", timestamp=20),
    )
    _insert_fixture_message(
        conn,
        SESSION_ID,
        _row("user", "synthetic post compaction", "uid-post-compaction", timestamp=40),
    )
    conn.execute("UPDATE sessions SET message_count = 3 WHERE id = ?", (SESSION_ID,))
    conn.commit()
    conn.close()
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["captures_enqueued"] == 1
    request = _pending_requests(spool)[0]
    window = request["capture_window"]
    assert window["row_count"] == 2
    assert window["skip_rowids"] == [4]
    _report, ingress = _drain(spool)
    body = ingress.calls[0]["packed"].body
    assert "synthetic compaction summary" in body
    assert "synthetic post compaction" in body
    assert "synthetic carried tail" not in body


def test_message_uid_compatibility_key_takes_precedence_over_display_identity(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [_row("user", "synthetic uid compatibility", "uid-compatible", timestamp=10)],
        include_message_uid=True,
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    for path in (spool / "pending").glob("*.json"):
        path.unlink()

    conn = sqlite3.connect(db)
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic uid compatibility", "uid-compatible", timestamp=10))
    conn.execute("UPDATE messages SET display_identity = ? WHERE id = 2", (b"different-synthetic-identity",))
    conn.commit()
    conn.close()
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["captures_enqueued"] == 0
    assert report["duplicate_rows_skipped"] == 1


def test_store_generation_regression_preserves_logical_dedupe_and_captures_only_new_uid(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            *[_row("user", f"synthetic filler {index}", f"uid-filler-{index}", timestamp=index) for index in range(1, 9)],
            _row("user", "synthetic surviving one", "uid-one", timestamp=10),
            _row("assistant", "synthetic surviving two", "uid-two", timestamp=20),
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    for path in (spool / "pending").glob("*.json"):
        path.unlink()

    db.unlink()
    db = _default_store(
        home,
        [
            _row("user", "synthetic surviving one", "uid-one", timestamp=10),
            _row("assistant", "synthetic surviving two", "uid-two", timestamp=20),
            _row("user", "synthetic imported new", "uid-new", timestamp=30),
        ],
    )
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["captures_enqueued"] == 1
    request = _pending_requests(spool)[0]
    assert request["capture_window"]["row_count"] == 1
    _report, ingress = _drain(spool)
    body = ingress.calls[0]["packed"].body
    assert "synthetic imported new" in body
    assert "synthetic surviving one" not in body
    assert "synthetic surviving two" not in body

    followup = _reconcile(home, spool)
    assert followup["captures_enqueued"] == 0
    assert followup["generation_reset_count"] == 0


def test_hybrid_migration_adopts_unreset_legacy_checkpoint_then_captures_incrementally(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    legacy = tmp_path / "legacy-checkpoint.json"
    db = _default_store(
        home,
        [
            _row("user", "synthetic legacy one", "uid-legacy-one", timestamp=10),
            _row("assistant", "synthetic legacy two", "uid-legacy-two", timestamp=20),
        ],
        message_count=2,
    )
    _age_store(db)
    legacy.write_text(json.dumps({"default": {SESSION_ID: {"messages": 2, "ended": False}}}), encoding="utf-8")

    first = _reconcile(home, spool, legacy_checkpoint_path=legacy)

    assert first["migration_adopted_count"] == 1
    assert first["captures_enqueued"] == 0
    assert _pending_requests(spool) == []

    conn = sqlite3.connect(db)
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic post migration", "uid-post", timestamp=30))
    conn.commit()
    conn.close()
    _age_store(db)

    second = _reconcile(home, spool, legacy_checkpoint_path=legacy)
    assert second["captures_enqueued"] == 1
    request = _pending_requests(spool)[0]
    assert request["capture_window"]["row_count"] == 1


def test_hybrid_migration_backfills_when_legacy_count_has_since_increased(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    legacy = tmp_path / "legacy-checkpoint.json"
    db = _default_store(
        home,
        [
            _row("user", "synthetic legacy base", "uid-legacy-base", timestamp=10),
            _row("assistant", "synthetic uncheckpointed tail", "uid-tail-after-checkpoint", timestamp=20),
            _row("user", "synthetic newest tail", "uid-newest-tail", timestamp=30),
        ],
        message_count=3,
    )
    _age_store(db)
    legacy.write_text(json.dumps({"default": {SESSION_ID: {"messages": 2, "ended": False}}}), encoding="utf-8")

    report = _reconcile(home, spool, legacy_checkpoint_path=legacy)

    # legacy checkpoint에는 rowid가 없으므로 count 증가분만 안전하게 분리할 수 없다.
    # data loss를 피하기 위해 exact equality가 아니면 one-time full backfill을 선택한다.
    assert report["migration_adopted_count"] == 0
    assert report["migration_backfill_count"] == 1
    assert report["captures_enqueued"] == 1
    assert _pending_requests(spool)[0]["capture_window"]["row_count"] == 3


def test_hybrid_migration_backfills_sessions_with_compression_reset_witness(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    legacy = tmp_path / "legacy-checkpoint.json"
    db = _default_store(
        home,
        [
            _row("user", "synthetic archived", "uid-archived", timestamp=10, active=0, compacted=1),
            _row("assistant", "synthetic live summary", "uid-summary", timestamp=20, summary=1),
        ],
        message_count=1,
    )
    _age_store(db)
    # active count가 우연히 legacy checkpoint와 같아도 compacted/summary row는
    # checkpoint 이후 압축 여부를 배제하지 못한다. 따라서 exact equality만으로 adopt하지 않는다.
    legacy.write_text(json.dumps({"default": {SESSION_ID: {"messages": 1, "ended": False}}}), encoding="utf-8")

    report = _reconcile(home, spool, legacy_checkpoint_path=legacy)

    assert report["migration_adopted_count"] == 0
    assert report["migration_backfill_count"] == 1
    assert report["captures_enqueued"] == 1
    assert _pending_requests(spool)[0]["capture_window"]["row_count"] == 2


def test_range_cap_segments_windows_and_next_run_resumes_after_cursor(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    rows = [
        _row("user", "x" * 100, f"uid-segment-{index}", timestamp=index * 10)
        for index in range(1, 5)
    ]
    db = _default_store(home, rows)
    _age_store(db)

    first = _reconcile(home, spool, max_range_bytes=300, max_captures=2)

    assert first["captures_enqueued"] == 2
    first_windows = [request["capture_window"] for request in _pending_requests(spool)]
    assert [(window["rowid_start"], window["rowid_end"]) for window in first_windows] == [(1, 1), (2, 2)]
    assert len({request["request_id"] for request in _pending_requests(spool)}) == 2
    for path in (spool / "pending").glob("*.json"):
        path.unlink()

    second = _reconcile(home, spool, max_range_bytes=300, max_captures=2)

    assert second["captures_enqueued"] == 2
    second_windows = [request["capture_window"] for request in _pending_requests(spool)]
    assert [(window["rowid_start"], window["rowid_end"]) for window in second_windows] == [(3, 3), (4, 4)]
    assert first_windows[0]["rowid_end"] < second_windows[0]["rowid_start"]


def test_store_debounce_skips_recently_written_profile(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    _default_store(home, [_row("user", "synthetic debounce", "uid-debounce", timestamp=10)])

    report = _reconcile(home, spool, debounce_seconds=240)

    assert report["profiles_scanned"] == 0
    assert report["profiles_skipped_debounce"] == 1
    assert report["captures_enqueued"] == 0
    assert _pending_requests(spool) == []


def test_large_skip_rowid_set_is_filtered_without_sql_variable_limit(tmp_path):
    home = tmp_path / "hermes-home"
    rows = [
        _row("user", f"synthetic bulk skip {index}", f"uid-bulk-skip-{index}", timestamp=index)
        for index in range(1, 1503)
    ]
    db = _default_store(home, rows)
    skip_rowids = list(range(2, 1502))
    window = _window(1, 1502, skip=skip_rowids, row_count=2)

    records = read_hermes_session_rows(db, SESSION_ID, capture_window=window)

    assert [row["rowid"] for row in records] == [1, 1502]


def test_store_debounce_uses_wal_companion_mtime(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic wal debounce", "uid-wal-debounce", timestamp=10)])
    _age_store(db)
    wal = Path(str(db) + "-wal")
    wal.write_bytes(b"synthetic wal bytes")

    report = _reconcile(home, spool, debounce_seconds=240)

    assert report["profiles_scanned"] == 0
    assert report["profiles_skipped_debounce"] == 1


def test_capture_window_row_count_mismatch_quarantines_before_post(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic mismatch", "uid-mismatch", timestamp=10)])
    request = _window_request(db, _window(1, 1, row_count=2), observed_at="2026-01-01T00:00:00+00:00")
    TranscriptCaptureSpool(spool).enqueue(request)

    report, ingress = _drain(spool)

    assert ingress.calls == []
    assert report["status"] == "quarantined"
    assert report["last_error_class"] == "capture_window_mismatch"


def test_pending_bytes_circuit_breaker_blocks_new_capture_work(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic blocked", "uid-blocked", timestamp=10)])
    _age_store(db)

    report = _reconcile(home, spool, max_pending_bytes=1)

    assert report["status"] == "circuit_open"
    assert report["circuit_open"] is True
    assert report["captures_enqueued"] == 0
    assert _pending_requests(spool) == []


def test_drain_transcript_byte_cap_quarantines_before_outbox_snapshot(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    large_content = "x" * 2048
    db = _default_store(home, [_row("user", large_content, "uid-large", timestamp=10)])
    payload = {
        "hook_event_name": "on_session_end",
        "session_id": SESSION_ID,
        "transcript_path": str(db),
        "cwd": "/Users/example/Projects/neurons",
    }
    request = normalize_provider_capture_request("hermes", payload)
    TranscriptCaptureSpool(spool).enqueue(request)

    report, ingress = _drain(spool, max_transcript_bytes=128)

    assert ingress.calls == []
    assert report["status"] == "quarantined"
    assert TranscriptCaptureSpool(spool).depth_counts()["quarantine"] == 1
    assert not (spool / "outbox" / "snapshots").exists() or not list((spool / "outbox" / "snapshots").glob("*.json"))


def _window(start: int, end: int, *, skip=(), digest: str = WINDOW_DIGEST, row_count: int | None = None) -> dict:
    return {
        "schema_version": "hermes_incremental_capture.v1",
        "mode": "rowid_range",
        "storage_generation": 1,
        "rowid_start": start,
        "rowid_end": end,
        "skip_rowids": list(skip),
        "row_count": (end - start + 1) if row_count is None else row_count,
        "estimated_transcript_bytes": 128,
        "selection_digest": digest,
    }


def _window_request(db: Path, window: dict, *, observed_at: str) -> dict:
    payload = {
        "hook_event_name": "on_session_end",
        "session_id": SESSION_ID,
        "transcript_path": str(db),
        "cwd": "/Users/example/Projects/neurons",
        "observed_at": observed_at,
        "capture_window": window,
    }
    return normalize_provider_capture_request("hermes", payload)


def test_incremental_request_identity_ignores_store_mtime_but_tracks_window(tmp_path):
    db = _default_store(tmp_path / "home", [_row("user", "synthetic stable", "uid-stable", timestamp=10)])
    first = _window_request(db, _window(1, 1), observed_at="2026-01-01T00:00:00+00:00")
    os.utime(db, None)
    second = _window_request(db, _window(1, 1), observed_at="2026-01-01T00:05:00+00:00")
    different = _window_request(db, _window(1, 1, digest="sha256:" + "b" * 64), observed_at="2026-01-01T00:05:00+00:00")

    assert first["request_id"] == second["request_id"]
    assert first["source_locator"]["locator_version_hash"] == second["source_locator"]["locator_version_hash"]
    assert first["request_id"] != different["request_id"]


def test_incremental_chunk_identity_is_content_addressed_across_request_retries(tmp_path):
    db = _default_store(tmp_path / "home", [_row("user", "synthetic stable", "uid-stable", timestamp=10)])
    first = _window_request(db, _window(1, 1), observed_at="2026-01-01T00:00:00+00:00")
    retry = dict(first)
    retry["request_id"] = "req_manual_retry"

    first_doc = build_drain_documents(first)[0]
    retry_doc = build_drain_documents(retry)[0]

    assert first_doc.metadata["chunk_id"] == retry_doc.metadata["chunk_id"]
    assert first_doc.metadata["capture_mode"] == "hermes_incremental_rowid"


def test_incremental_requests_are_not_superseded_as_disjoint_history(tmp_path):
    spool = tmp_path / "spool"
    db = _default_store(
        tmp_path / "home",
        [
            _row("user", "synthetic disjoint one", "uid-one", timestamp=10),
            _row("assistant", "synthetic disjoint two", "uid-two", timestamp=20),
        ],
    )
    digest_one = "sha256:" + hashlib.sha256(b"one").hexdigest()
    digest_two = "sha256:" + hashlib.sha256(b"two").hexdigest()
    older = _window_request(db, _window(1, 1, digest=digest_one, row_count=1), observed_at="2026-01-01T00:00:00+00:00")
    newer = _window_request(db, _window(2, 2, digest=digest_two, row_count=1), observed_at="2026-01-01T00:05:00+00:00")
    spooler = TranscriptCaptureSpool(spool)
    spooler.enqueue(older)
    spooler.enqueue(newer)

    first_report, first_ingress = _drain(spool, max_items=1)

    assert first_report["status"] == "queued"
    assert "synthetic disjoint two" in first_ingress.calls[0]["packed"].body
    remaining = _pending_requests(spool)
    assert len(remaining) == 1
    assert "delivery_superseded" not in remaining[0]

    second_report, second_ingress = _drain(spool, max_items=1)
    assert second_report["status"] == "queued"
    assert "synthetic disjoint one" in second_ingress.calls[0]["packed"].body


def test_reconcile_without_cwd_uses_profile_scoped_agent_ops_project(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    profile_db = _write_hermes_store(
        home / "profiles" / "atlas" / "state.db",
        [_row("user", "synthetic ops", "uid-ops", timestamp=10)],
        cwd=None,
    )
    _age_store(profile_db)

    report = _reconcile(home, spool)

    assert report["captures_enqueued"] == 1
    request = _pending_requests(spool)[0]
    assert request["project"] == "ops-atlas"
    assert request["project_scope_kind"] == "agent_ops"
    assert request["project_provenance"] == "provider_metadata"


def test_dry_run_reports_work_without_mutating_spool_or_cursor(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic dry", "uid-dry", timestamp=10)])
    _age_store(db)

    report = _reconcile(home, spool, dry_run=True)

    assert report["status"] == "ok"
    assert report["captures_would_enqueue"] == 1
    assert report["captures_enqueued"] == 0
    assert _pending_requests(spool) == []
    assert not (spool / "state" / "hermes-incremental-cursor.sqlite3").exists()


def test_schema_without_stable_identity_falls_back_to_physical_row_keys(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [_row("user", "synthetic old schema", "ignored", timestamp=10)],
        include_message_uid=False,
        include_display_identity=False,
    )
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["captures_enqueued"] == 1
    request = _pending_requests(spool)[0]
    assert request["capture_window"]["row_count"] == 1


def test_old_schema_generation_reset_recaptures_physical_rows_fail_closed(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic old one", "ignored-one", timestamp=10),
            _row("assistant", "synthetic old two", "ignored-two", timestamp=20),
        ],
        include_message_uid=False,
        include_display_identity=False,
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    for path in (spool / "pending").glob("*.json"):
        path.unlink()

    db.unlink()
    db = _default_store(
        home,
        [_row("user", "synthetic imported old one", "ignored-import", timestamp=10)],
        include_message_uid=False,
        include_display_identity=False,
    )
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["generation_reset_count"] == 1
    assert report["captures_enqueued"] == 1
    assert _pending_requests(spool)[0]["capture_window"]["row_count"] == 1


def test_cli_hermes_session_reconcile_outputs_counts_without_private_locators(tmp_path, capsys):
    from dendrite.cli import main

    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic cli", "uid-cli", timestamp=10)])
    _age_store(db)

    assert main([
        "hermes-session-reconcile",
        "--spool",
        str(spool),
        "--hermes-home",
        str(home),
        "--debounce-seconds",
        "0",
        "--no-drain",
    ]) == 0

    output_text = capsys.readouterr().out
    output = json.loads(output_text)
    assert output["status"] == "ok"
    assert output["captures_enqueued"] == 1
    assert str(db) not in output_text
    assert SESSION_ID not in output_text
    assert "synthetic cli" not in output_text
