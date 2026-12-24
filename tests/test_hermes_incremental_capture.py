"""Hermes incremental rowid-capture regression tests.

The SQLite fixtures in this file are synthetic and tiny. They model the
upstream Hermes schema shape (sessions/messages, active/compacted flags,
display_identity clones) without copying any real transcript content.

Architecture under test: the cursor DB is a durable delivery ledger. reconcile
only enqueues; drain writes shipped keys at the final ingress ack. Terminal
failures therefore never lose scan coverage.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path

from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.drain_builder import build_drain_documents
from dendrite.hermes_cursor import default_cursor_db_path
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


def _cursor_rows(spool: Path) -> dict:
    db = default_cursor_db_path(spool)
    if not db.exists():
        return {"sessions": [], "keys": []}
    conn = sqlite3.connect(db)
    try:
        conn.row_factory = sqlite3.Row
        sessions = [dict(row) for row in conn.execute("SELECT * FROM sessions")]
        keys = [dict(row) for row in conn.execute("SELECT * FROM shipped_messages")]
    finally:
        conn.close()
    return {"sessions": sessions, "keys": keys}


def _clear_pending(spool: Path) -> None:
    for path in (spool / "pending").glob("*.json"):
        path.unlink()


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


# ---------------------------------------------------------------------------
# delivery-ledger architecture
# ---------------------------------------------------------------------------


def test_enqueue_does_not_write_shipped_keys_or_advance_coverage_loss(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic alpha", "uid-alpha", timestamp=10)])
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["captures_enqueued"] == 1
    cursor = _cursor_rows(spool)
    # enqueue는 delivery가 아니므로 ledger에 key가 없어야 한다. session row는
    # file identity/generation 추적을 위해 존재하지만 cursor는 0이다.
    assert cursor["keys"] == []
    assert cursor["sessions"][0]["cursor_rowid"] == 0


def test_inflight_window_rows_are_not_replanned_while_pending(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic inflight", "uid-inflight", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    second = _reconcile(home, spool)

    assert second["captures_enqueued"] == 0
    assert second["inflight_rows_skipped"] == 1
    assert len(_pending_requests(spool)) == 1


def test_delivery_ack_writes_keys_and_next_reconcile_only_captures_new_rows(tmp_path):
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
    assert first["captures_enqueued"] == 1
    window = _pending_requests(spool)[0]["capture_window"]
    assert (window["rowid_start"], window["rowid_end"]) == (1, 2)

    report, ingress = _drain(spool)
    assert report["status"] == "queued"
    assert report["incremental_ledger_failed_count"] == 0
    body = ingress.calls[0]["packed"].body
    assert "synthetic alpha" in body
    assert "synthetic beta" in body

    cursor = _cursor_rows(spool)
    assert len(cursor["keys"]) == 2
    # drain은 key만 기록한다. cursor watermark의 전진은 scan-order 연속성을 아는
    # reconcile만 수행하므로 직후 reconcile 전까지는 아직 0이다.
    assert cursor["sessions"][0]["cursor_rowid"] == 0

    conn = sqlite3.connect(db)
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic gamma", "uid-gamma", timestamp=30))
    conn.commit()
    conn.close()
    _age_store(db)

    second = _reconcile(home, spool)
    assert second["captures_enqueued"] == 1
    # scan이 shipped row 1-2를 확인하고 cursor를 2까지 전진시킨다.
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 2
    new_request = _pending_requests(spool)[0]
    assert (new_request["capture_window"]["rowid_start"], new_request["capture_window"]["rowid_end"]) == (3, 3)

    # delivered row가 cursor 아래로 내려가면 scan은 더 이상 그 row를 읽지 않는다.
    third = _reconcile(home, spool)
    assert third["captures_enqueued"] == 0
    assert third["inflight_rows_skipped"] == 1


def test_crash_after_ack_before_ledger_write_is_healed_by_acked_collision_adoption(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic once", "uid-once", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"

    # drain이 ack 직전 ledger 기록에 실패/유실된 crash 상태를 시뮬레이션한다.
    default_cursor_db_path(spool).unlink()

    healed = _reconcile(home, spool)

    # row는 shipped도 inflight도 아니므로 다시 계획되지만, deterministic window는
    # acked copy와 충돌한다. selection digest 동치로 delivery 증명이 확인되므로
    # reconcile이 key를 입양해 ledger가 수렴한다.
    assert healed["acked_delivery_adopted_count"] == 1
    assert len(_cursor_rows(spool)["keys"]) == 1

    settled = _reconcile(home, spool)
    assert settled["captures_enqueued"] == 0
    assert settled["rows_scanned"] == 1
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1


def test_drain_ledger_write_failure_is_healed_by_acked_collision_adoption(tmp_path, monkeypatch):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic ledger failure", "uid-ledger-fail", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    # crash ordering의 faithful simulation: ingress ack는 모두 성공했지만 cursor ledger
    # 기록 직전에 drain이 실패하는 중간 상태다. spool ack는 일어나므로 request는 acked에 있다.
    from dendrite.hermes_cursor import HermesIncrementalCursorStore

    def _failing_record(self, profile, session_id_hash, key_rowids, *, now):
        raise OSError("synthetic ledger write failure")

    monkeypatch.setattr(HermesIncrementalCursorStore, "record_window_delivery", _failing_record)
    report, ingress = _drain(spool)
    assert report["status"] == "queued"
    assert report["incremental_ledger_failed_count"] == 1
    monkeypatch.undo()

    # delivery 자체는 일어났지만 ledger가 비어 있으므로 scan은 row를 다시 본다.
    assert _cursor_rows(spool)["keys"] == []
    healed = _reconcile(home, spool)

    # deterministic window digest가 acked copy와 충돌하고, digest 동치가 delivery 증명이므로
    # scan-time key를 입양한다. 재POST는 일어나지 않는다.
    assert healed["acked_delivery_adopted_count"] == 1
    assert len(_cursor_rows(spool)["keys"]) == 1

    settled = _reconcile(home, spool)
    assert settled["captures_enqueued"] == 0
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1


def test_rewrite_during_multipart_post_records_shipped_bytes_identity(tmp_path):
    """blocking ordering 재현: upload 도중 rewrite가 일어나도 ledger는 배송된 bytes의 key를 기록한다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic version A", "uid-version-a", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    original_identity = hashlib.sha256(b"uid-version-a").digest()
    rewritten_identity = hashlib.sha256(b"uid-version-b-rewritten").digest()

    class _MutatingIngress(_RecordingIngress):
        def enqueue_document(self, **kwargs):
            # POST가 진행되는 도중 upstream이 같은 rowid를 A→B로 rewrite한다.
            conn = sqlite3.connect(db)
            conn.execute(
                "UPDATE messages SET content = ?, display_identity = ? WHERE rowid = 1",
                ("synthetic version B", rewritten_identity),
            )
            conn.commit()
            conn.close()
            return super().enqueue_document(**kwargs)

    ingress = _MutatingIngress()
    report = drain_transcript_spool_once(
        capture_spool=TranscriptCaptureSpool(spool),
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=20,
    )
    assert report["status"] == "queued"
    assert report["incremental_ledger_failed_count"] == 0
    # server는 A를 받았다 — snapshot은 build 시점에 고정됐으므로.
    assert "synthetic version A" in ingress.calls[0]["packed"].body

    # ledger는 post-upload 시점의 현재 key(B)가 아니라 배송된 bytes의 key(A)를 기록해야 한다.
    keys = _cursor_rows(spool)["keys"]
    assert len(keys) == 1
    expected_key_a = "display:" + hashlib.sha256(original_identity).hexdigest()
    rewritten_key_b = "display:" + hashlib.sha256(rewritten_identity).hexdigest()
    assert keys[0]["message_key"] == expected_key_a

    # 다음 scan은 B를 미배송 content로 보고 정확히 한 번 capture한다.
    _age_store(db)
    followup = _reconcile(home, spool)
    assert followup["captures_enqueued"] == 1
    second_report, second_ingress = _drain(spool)
    assert second_report["status"] == "queued"
    assert "synthetic version B" in second_ingress.calls[0]["packed"].body
    ledger_keys = {row["message_key"] for row in _cursor_rows(spool)["keys"]}
    assert rewritten_key_b in ledger_keys

    # 수렴: 둘 다 delivered이므로 추가 capture는 없다.
    converged = _reconcile(home, spool)
    assert converged["captures_enqueued"] == 0


def test_crash_after_ledger_commit_before_spool_ack_converges_without_loss(tmp_path):
    """ledger commit 성공 → spool ack 전 crash ordering: processing에 남은 request가
    재처리돼도 ledger key는 이미 있고, ingress idempotency와 dedupe가 수렴시킨다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic ack crash", "uid-ack-crash", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    real_ack = TranscriptCaptureSpool.ack

    def _crashing_ack(self, claimed):
        # ledger 기록 직후, spool ack에서 crash하는 중간 상태를 만든다.
        if getattr(self, "_crash_armed", False):
            raise OSError("synthetic crash before spool ack")
        return real_ack(self, claimed)

    spooler = TranscriptCaptureSpool(spool)
    spooler._crash_armed = True
    ingress = _RecordingIngress()
    import dendrite.transcript_drain as drain_module

    original_ack = drain_module.TranscriptCaptureSpool.ack
    drain_module.TranscriptCaptureSpool.ack = _crashing_ack
    try:
        try:
            drain_transcript_spool_once(
                capture_spool=spooler,
                ingress=ingress,
                target_profile="index-transcript-memory",
                max_items=20,
            )
        except OSError:
            pass
    finally:
        drain_module.TranscriptCaptureSpool.ack = original_ack

    # ledger에는 key가 이미 기록됐다(commit이 ack보다 먼저). request는 아직 ack되지 않았다.
    assert len(_cursor_rows(spool)["keys"]) == 1

    # crash 상태에서 drain이 다시 돌면 processing 항목을 회수해 재전송한다.
    # 본문/idempotency key가 같으므로 중복이 아니라 같은 delivery의 완료다.
    second_report, second_ingress = _drain(spool)
    assert second_report["status"] in {"queued", "idle"}
    settled = _reconcile(home, spool)
    assert settled["captures_enqueued"] == 0
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1


def test_partial_inplace_repair_is_detected_by_positional_rotation(tmp_path):
    """sample의 일부만 바꾸는 partial repair도 any-mismatch 검증이 잡는다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", f"synthetic repair base {index}", f"uid-repair-{index}", timestamp=index * 10)
            for index in range(1, 9)
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    assert _reconcile(home, spool)["captures_enqueued"] == 0

    # in-place repair가 sample의 일부(8개 중 2개)만 alien content로 바꾼다.
    # 과반 규칙이라면 놓치지만 any-mismatch 편향에서는 단 하나라도 reset이다.
    conn = sqlite3.connect(db)
    for victim in (2, 5):
        conn.execute(
            "UPDATE messages SET content = ?, display_identity = ? WHERE rowid = ?",
            (f"synthetic alien repaired {victim}", hashlib.sha256(f"alien-{victim}".encode()).digest(), victim),
        )
    conn.commit()
    conn.close()
    _age_store(db)

    report = _reconcile(home, spool)
    assert report["generation_reset_count"] == 1
    # alien row는 미배송 content이므로 capture되고, surviving row는 stable key로 dedupe된다.
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    body = ingress.calls[0]["packed"].body
    assert "synthetic alien repaired" in body
    converged = _reconcile(home, spool)
    assert converged["generation_reset_count"] == 0
    assert converged["captures_enqueued"] == 0


def test_positional_evidence_reestablished_after_reset_detects_second_repair(tmp_path):
    """exact-content restore 후에도 full scan이 positional evidence를 새 generation에
    재확립하므로, 그 이후의 in-place repair도 다시 검출된다. delivery ledger와 분리된
    증거가 없으면 reset 후 surviving row는 dedupe만 되고 무방비로 남는다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    original_rows = [
        _row("user", f"synthetic evidence row {index}", f"uid-evidence-{index}", timestamp=index * 10)
        for index in range(1, 6)
    ]
    db = _default_store(home, original_rows)
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    assert _reconcile(home, spool)["captures_enqueued"] == 0

    # exact-content restore: file을 교체하지만 내용은 동일하다. reset 검출 후
    # surviving row는 stable key dedupe로 재배송되지 않는다.
    replacement = tmp_path / "replacement.db"
    _write_hermes_store(replacement, original_rows)
    os.replace(replacement, db)
    _age_store(db)
    reset = _reconcile(home, spool)
    assert reset["generation_reset_count"] == 1
    assert reset["captures_enqueued"] == 0  # stable key dedupe

    # 이 시점에서 surviving row의 positional evidence는 새 generation에 재확립됐어야 한다.
    # scan이 shipped로 분류하는 즉시 확립되므로 delivery 재발생은 필요없다.
    conn = sqlite3.connect(db)
    conn.execute(
        "UPDATE messages SET content = ?, display_identity = ? WHERE rowid = 3",
        ("synthetic second repair alien", hashlib.sha256(b"second-repair").digest()),
    )
    conn.commit()
    conn.close()
    _age_store(db)

    second = _reconcile(home, spool)
    assert second["generation_reset_count"] == 1
    # alien content는 미배송이므로 capture되고 수렴한다.
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    assert "synthetic second repair alien" in ingress.calls[0]["packed"].body


def test_old_schema_inplace_reimport_uses_length_signal_and_documents_residual(tmp_path):
    """old schema의 in-place reimport: content length가 바뀌면 positional length 신호가
    검출한다. length 보존 rewrite는 local metadata로 검출 불가 — bounded detection."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic short", "ignored-a", timestamp=10),
            _row("user", "synthetic also short", "ignored-b", timestamp=20),
        ],
        include_message_uid=False,
        include_display_identity=False,
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    assert _reconcile(home, spool)["captures_enqueued"] == 0
    inode_before = db.stat().st_ino

    # inode를 유지한 채 다른 길이의 내용으로 reimport한다.
    conn = sqlite3.connect(db)
    conn.execute(
        "UPDATE messages SET content = ? WHERE rowid = 1",
        ("synthetic much longer replacement content that differs in length",),
    )
    conn.commit()
    conn.close()
    assert db.stat().st_ino == inode_before
    _age_store(db)

    report = _reconcile(home, spool)
    # physical key는 content 검출력이 없지만 length 변화는 잡는다.
    assert report["generation_reset_count"] == 1


def test_parked_oversized_row_unparks_when_cap_raised(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    big_content = "x" * 4096
    db = _default_store(
        home,
        [
            _row("user", big_content, "uid-big", timestamp=10),
            _row("user", "synthetic small tail", "uid-small-tail", timestamp=20),
        ],
    )
    _age_store(db)

    report = _reconcile(home, spool, max_transcript_bytes=1024)
    assert report["oversized_rows_skipped"] == 1
    assert report["parked_rows_count"] == 1
    assert report["captures_enqueued"] == 1

    # small row가 delivery되면 cursor는 parked row를 지나 tail까지 settle한다.
    # 운영과 같이 cap을 일관되게 유지한다(cap이 scan 입력이므로 올리면 unpark 재평가가 발동).
    drain_report, _ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    _reconcile(home, spool, max_transcript_bytes=1024)
    settle = _reconcile(home, spool, max_transcript_bytes=1024)
    assert settle["rows_scanned"] == 0
    assert settle["captures_enqueued"] == 0
    # parked row는 명시적 상태로 남아 있다 — silent skip이 아니다.
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 2

    # operator가 cap을 올리면 tombstone 재평가가 targeted window로 capture를 재개한다.
    raised = _reconcile(home, spool, max_transcript_bytes=32 * 1024 * 1024)
    assert raised["captures_enqueued"] == 1
    window = _pending_requests(spool)[0]["capture_window"]
    assert window["row_count"] == 1
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    assert big_content[:100] in ingress.calls[0]["packed"].body

    # delivery가 끝나면 tombstone이 거둬진다.
    final = _reconcile(home, spool)
    assert final["unparked_rows_count"] == 1
    assert final["parked_rows_count"] == 0


def test_scan_backoff_skips_static_sessions_and_resumes_on_change(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic backoff", "uid-backoff", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    # drain하지 않으면 hole이 생긴다. row는 inflight라 scan은 매 run 같은 결과를 낸다.
    first = _reconcile(home, spool)
    assert first["captures_enqueued"] == 0
    assert first["inflight_rows_skipped"] == 1
    assert first["scan_backoff_skipped_count"] == 0

    # 정적 입력이 반복되면 상세 scan이 skip된다.
    skipped = _reconcile(home, spool)
    assert skipped["scan_backoff_skipped_count"] == 1
    assert skipped["rows_scanned"] == 0

    # delivery로 ledger가 바뀌면 signature가 달라져 scan이 즉시 재개된다.
    drain_report, _ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    resumed = _reconcile(home, spool)
    assert resumed["scan_backoff_skipped_count"] == 0


def test_same_logical_window_retry_collapses_to_same_request_id(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic retry", "uid-retry", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    request_id = _pending_requests(spool)[0]["request_id"]

    # drain 없이 다시 scan하면 in-flight 제외로 같은 window를 다시 만들지 않는다.
    # in-flight snapshot이 없는 외부 actor가 같은 window를 enqueue해도 write-once가 collapse한다.
    spooler = TranscriptCaptureSpool(spool)
    duplicate_path = spooler.enqueue(dict(_pending_requests(spool)[0]))
    assert duplicate_path.parent.name == "pending"
    assert len(_pending_requests(spool)) == 1
    assert _pending_requests(spool)[0]["request_id"] == request_id


# ---------------------------------------------------------------------------
# terminal failure recovery
# ---------------------------------------------------------------------------


def test_quarantined_window_does_not_lose_coverage_and_later_rows_progress(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic poison row", "uid-poison", timestamp=10),
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    # cap을 극단적으로 낮춰 drain이 terminal quarantine하도록 만든다.
    report, ingress = _drain(spool, max_transcript_bytes=16)
    assert report["status"] == "quarantined"
    assert ingress.calls == []

    # cursor는 전혀 앞으로 가지 않았으므로 scan coverage에 row가 그대로 남는다.
    cursor = _cursor_rows(spool)
    assert cursor["keys"] == []
    assert cursor["sessions"][0]["cursor_rowid"] == 0

    # 새 row가 오면 scan은 둘을 하나의 reshape window로 묶는다. 이 shape은 아직
    # quarantine에 없으므로 enqueue된다. row가 사라지지 않고 pipeline이 계속 움직인다.
    conn = sqlite3.connect(db)
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic later row", "uid-later", timestamp=20))
    conn.commit()
    conn.close()
    _age_store(db)

    followup = _reconcile(home, spool)
    assert followup["captures_enqueued"] == 1
    window = _pending_requests(spool)[0]["capture_window"]
    assert window["row_count"] == 2


def test_quarantine_collision_is_loud_and_does_not_block_other_sessions(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic stuck", "uid-stuck", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool, max_transcript_bytes=16)
    assert report["status"] == "quarantined"

    # 상태가 전혀 변하지 않았으므로 scan은 동일 window를 재생산하고 quarantine과 충돌한다.
    # collision은 세션이 stuck이라는 지속 신호다. error가 report에 남고 exit 코드와 연결된다.
    stuck = _reconcile(home, spool)
    assert stuck["quarantine_collision_count"] == 1
    assert "capture_preexisting_quarantine" in stuck["error_counts"]
    assert stuck["status"] == "degraded"


def test_oversized_single_row_is_scan_excluded_but_stays_in_coverage(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    # interleaved 배치: oversized row가 window의 rowid 범위 안에 끼는 경우가
    # skip 기록이 필요한 유일한 경우다. drain은 범위 안 row를 모두 읽으므로
    # skip이 없으면 oversized 본문이 같이 실려 나간다.
    db = _default_store(
        home,
        [
            _row("user", "synthetic normal one", "uid-normal-one", timestamp=10),
            _row("user", "x" * 4096, "uid-oversized", timestamp=20),
            _row("user", "synthetic normal two", "uid-normal-two", timestamp=30),
        ],
    )
    _age_store(db)

    report = _reconcile(home, spool, max_transcript_bytes=1024)

    # 큰 row는 어떤 window로도 drain cap을 통과할 수 없으므로 scan 시점 제외다.
    # 양쪽의 정상 row는 capture되고, oversized row는 매 run count로 보고된다(loud parking).
    assert report["oversized_rows_skipped"] == 1
    assert report["captures_enqueued"] == 1
    window = _pending_requests(spool)[0]["capture_window"]
    assert window["row_count"] == 2
    assert window["skip_rowids"] == [2]
    assert "transcript_bytes_exceeded" in report["error_counts"]

    # drain이 실제로 oversized 본문을 읽지 않고 두 정상 row만 실어 보내는지 확인한다.
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    body = ingress.calls[0]["packed"].body
    assert "synthetic normal one" in body
    assert "synthetic normal two" in body
    assert "x" * 4096 not in body


# ---------------------------------------------------------------------------
# compression and rewrite semantics
# ---------------------------------------------------------------------------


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
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"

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


def test_rewrite_race_preserves_append_only_history_through_display_identity(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic original prompt", "uid-rw", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    # scan/enqueue 후 drain 전에 active row가 같은 rowid에서 rewrite된다.
    # upstream trigger와 같이 display_identity도 새 content 기준으로 바뀐다고 가정한다.
    conn = sqlite3.connect(db)
    conn.execute(
        "UPDATE messages SET content = ?, display_identity = ? WHERE session_id = ? AND active = 1",
        (
            "synthetic rewritten prompt",
            hashlib.sha256(b"uid-rw-rewritten").digest(),
            SESSION_ID,
        ),
    )
    conn.commit()
    conn.close()

    report, ingress = _drain(spool)
    assert report["status"] == "queued"
    assert "synthetic rewritten prompt" in ingress.calls[0]["packed"].body

    # upstream replace/archive 계열은 pre-rewrite twin을 새 rowid로 남길 수 있다.
    # display-first key에서는 twin의 original identity가 shipped key와 다르므로 twin도 capture된다.
    conn = sqlite3.connect(db)
    _insert_fixture_message(
        conn,
        SESSION_ID,
        _row("user", "synthetic original prompt", "uid-rw", timestamp=10, active=0),
    )
    conn.commit()
    conn.close()
    _age_store(db)

    followup = _reconcile(home, spool)
    assert followup["captures_enqueued"] == 1
    _report, second_ingress = _drain(spool)
    assert "synthetic original prompt" in second_ingress.calls[0]["packed"].body


def test_rows_below_cursor_are_not_rescanned(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic settled", "uid-settled", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    settle = _reconcile(home, spool)
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1

    _age_store(db)
    report = _reconcile(home, spool)

    # cursor가 지나간 row는 scan 비용조차 들지 않는다. 이것이 amplification root fix의
    # 핵심 invariant다.
    assert report["captures_enqueued"] == 0
    assert report["rows_scanned"] == 0
    assert _pending_requests(spool) == []


def test_settled_row_rewrite_is_captured_once_then_converges(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic before rewrite", "uid-rewrite", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    settle = _reconcile(home, spool)
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1

    # cursor 아래 row의 in-place rewrite다. display-first 체계에서 rewritten content는
    # 미배송 content이므로 정확히 한 번 capture되는 것이 정상이다. 작은 store에서는
    # boundary spot-check mismatch가 generation reset으로도 이어질 수 있는데, 어느
    # 경로든 결과는 같다: rewritten content 1회 capture 후 수렴. amplification이 아니라
    # 실제 rewrite 활동량에 비례하는 bounded 비용이다.
    conn = sqlite3.connect(db)
    conn.execute(
        "UPDATE messages SET content = ?, display_identity = ? WHERE session_id = ? AND active = 1",
        ("synthetic after rewrite", hashlib.sha256(b"rewritten-identity").digest(), SESSION_ID),
    )
    conn.commit()
    conn.close()
    _age_store(db)

    report = _reconcile(home, spool)
    assert report["captures_enqueued"] == 1
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    assert "synthetic after rewrite" in ingress.calls[0]["packed"].body

    # 수렴: 같은 상태를 다시 scan해도 추가 capture가 없다.
    converged = _reconcile(home, spool)
    assert converged["captures_enqueued"] == 0
    assert _pending_requests(spool) == []


# ---------------------------------------------------------------------------
# generation reset detection
# ---------------------------------------------------------------------------


def test_generation_reset_on_rowid_regression_preserves_stable_dedupe(tmp_path):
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
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"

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

    assert report["generation_reset_count"] == 1
    assert report["captures_enqueued"] == 1
    request = _pending_requests(spool)[0]
    # stable display key가 generation을 넘어 유지되므로 surviving row는 dedupe되고 새 row만 capture된다.
    assert request["capture_window"]["row_count"] == 1


def test_generation_reset_detected_when_restore_recreates_file_with_equal_max(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic pre-disaster one", "uid-disaster-one", timestamp=10),
            _row("user", "synthetic pre-disaster two", "uid-disaster-two", timestamp=20),
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"

    # restore가 file을 교체하고 다음 reconcile 전에 append까지 끝나 max가 cursor 이상으로
    # 회복된 경우다. max regression만 보면 놓치지만 file identity가 바뀌었으므로 검출한다.
    replacement = tmp_path / "replacement.db"
    _write_hermes_store(
        replacement,
        [
            _row("user", "synthetic pre-disaster one", "uid-disaster-one", timestamp=10),
            _row("user", "synthetic pre-disaster two", "uid-disaster-two", timestamp=20),
            _row("user", "synthetic post-restore", "uid-post-restore", timestamp=30),
        ],
    )
    os.replace(replacement, db)
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["generation_reset_count"] == 1
    state = _cursor_rows(spool)["sessions"][0]
    assert state["storage_generation"] == 2
    # stable key dedupe로 pre-disaster row는 재전송되지 않고 post-restore row만 capture된다.
    request = _pending_requests(spool)[0]
    assert request["capture_window"]["row_count"] == 1


def test_generation_reset_detected_by_spot_check_when_file_rewritten_in_place(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic boundary one", "uid-boundary-one", timestamp=10),
            _row("user", "synthetic boundary two", "uid-boundary-two", timestamp=20),
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    # steady-state settle scan이 shipped row의 positional evidence를 확립한다.
    # evidence는 delivery ledger와 분리된 위치 기억으로, 이 scan 한 번이 검출 기반을 세운다.
    assert _reconcile(home, spool)["captures_enqueued"] == 0
    inode_before = db.stat().st_ino

    # logical import가 inode를 유지한 채 같은 file에 다른 내용을 쓰는 경우다.
    # file identity로는 검출할 수 없으므로 positional evidence rotation이 잡아야 한다.
    conn = sqlite3.connect(db)
    conn.execute("DELETE FROM messages")
    conn.execute("DELETE FROM sessions")
    conn.commit()
    conn.close()
    conn = sqlite3.connect(db)
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, message_count, cwd, git_repo_root, last_activity_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (SESSION_ID, 1.0, None, 2, None, None, 30.0),
    )
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic alien one", "uid-alien-one", timestamp=10))
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic alien two", "uid-alien-two", timestamp=20))
    conn.commit()
    conn.close()
    assert db.stat().st_ino == inode_before
    _age_store(db)

    report = _reconcile(home, spool)

    assert report["generation_reset_count"] == 1
    state = _cursor_rows(spool)["sessions"][0]
    assert state["storage_generation"] == 2
    # alien row는 새 content라 stable key도 다르므로 둘 다 capture된다.
    request = _pending_requests(spool)[0]
    assert request["capture_window"]["row_count"] == 2


def test_generation_reset_does_not_repeat_after_convergence(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    # 대형 세션이 소형 store로 교체되는 시나리오다. stale key가 live key보다 많아
    # generation 무시 sample이라면 mismatch 과반으로 reset이 매 run 반복된다.
    db = _default_store(
        home,
        [
            _row("user", f"synthetic old large {index}", f"uid-old-{index}", timestamp=index * 10)
            for index in range(1, 13)
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    assert _reconcile(home, spool)["captures_enqueued"] == 0

    replacement = tmp_path / "replacement.db"
    _write_hermes_store(
        replacement,
        [_row("user", "synthetic small survivor", "uid-survivor", timestamp=10)],
    )
    os.replace(replacement, db)
    _age_store(db)

    first = _reconcile(home, spool)
    assert first["generation_reset_count"] == 1
    assert first["captures_enqueued"] == 1
    drain_report, _ingress = _drain(spool)
    assert drain_report["status"] == "queued"

    # 수렴 후에는 reset이 반복되지 않는다. stale gen1 key는 dedupe memory로만 남고
    # spot-check의 위치 기대는 현재 generation key만 따르기 때문이다. 이것이 없으면
    # 매 run cursor가 0으로 돌아가 content length를 읽는 full-store scan이 반복되어
    # 이 PR이 없앤 read amplification이 부작동으로 부활한다.
    second = _reconcile(home, spool)
    assert second["generation_reset_count"] == 0
    assert second["captures_enqueued"] == 0
    third = _reconcile(home, spool)
    assert third["generation_reset_count"] == 0
    assert third["rows_scanned"] == 0


def test_single_row_rewrite_below_cursor_triggers_reset_but_converges(tmp_path):
    """any-mismatch 편향의 정Pinned 행동: noise와 repair를 local key로 구분할 수 없으므로
    settled row의 rewrite는 reset을 유발하지만, 비용은 rewritten content 1회 capture와
    bounded rescan뿐이고 반복되지 않는다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", f"synthetic stable {index}", f"uid-stable-{index}", timestamp=index * 10)
            for index in range(1, 7)
        ],
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    # settle scan이 positional evidence를 확립한다.
    assert _reconcile(home, spool)["captures_enqueued"] == 0

    conn = sqlite3.connect(db)
    conn.execute(
        "UPDATE messages SET content = ?, display_identity = ? WHERE rowid = 1",
        ("synthetic noise rewrite", hashlib.sha256(b"noise").digest()),
    )
    conn.commit()
    conn.close()
    _age_store(db)

    report = _reconcile(home, spool)

    # 과반이 아니라 단일 mismatch도 reset이다. quiet false-negative를 막기 위한
    # loss-방지 편향이며, rewritten content는 미배송이므로 capture 자체는 의미상 정확하다.
    assert report["generation_reset_count"] == 1
    assert report["captures_enqueued"] == 1
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    assert "synthetic noise rewrite" in ingress.calls[0]["packed"].body

    # 수렴: reset이 반복되지 않는다. 새 evidence가 현재 store 기준으로 다시 세워졌기 때문이다.
    second = _reconcile(home, spool)
    assert second["generation_reset_count"] == 0
    assert second["captures_enqueued"] == 0
    third = _reconcile(home, spool)
    assert third["generation_reset_count"] == 0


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
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"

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


# ---------------------------------------------------------------------------
# migration / first-run semantics
# ---------------------------------------------------------------------------


def test_first_run_always_backfills_without_delivery_evidence(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic legacy one", "uid-legacy-one", timestamp=10),
            _row("assistant", "synthetic legacy two", "uid-legacy-two", timestamp=20),
        ],
        message_count=2,
    )
    _age_store(db)

    # legacy checkpoint의 count equality는 delivery 증명이 아니다. enqueue 직후 기록되는
    # legacy writer 계약상 server 도달을 증명하지 못하므로, 새 cursor 체계는 항상 full
    # incremental backfill로 시작한다. 중복 비용은 감수하고 hole은 만들지 않는다.
    report = _reconcile(home, spool)

    assert report["migration_backfill_count"] == 1
    assert report["captures_enqueued"] == 1
    assert _pending_requests(spool)[0]["capture_window"]["row_count"] == 2


def test_adopt_current_is_explicit_operator_opt_in(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic adopt one", "uid-adopt-one", timestamp=10),
            _row("user", "synthetic adopt two", "uid-adopt-two", timestamp=20),
        ],
    )
    _age_store(db)

    report = _reconcile(home, spool, adopt_current=True)

    assert report["adopt_current_count"] == 1
    assert report["captures_enqueued"] == 0
    assert _pending_requests(spool) == []
    cursor = _cursor_rows(spool)
    assert len(cursor["keys"]) == 2
    assert cursor["sessions"][0]["cursor_rowid"] == 2


def test_range_cap_segments_windows_and_inflight_exclusion_resumes_remainder(tmp_path):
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

    # delivery 없이 다음 run을 돌면 in-flight row는 재계획되지 않지만, 아직 window가
    # 만들어지지 않은 뒤쪽 row는 계속 진행한다.
    second = _reconcile(home, spool, max_range_bytes=300, max_captures=2)

    assert second["captures_enqueued"] == 2
    second_windows = [request["capture_window"] for request in _pending_requests(spool)][len(first_windows):]
    assert [(window["rowid_start"], window["rowid_end"]) for window in second_windows] == [(3, 3), (4, 4)]


# ---------------------------------------------------------------------------
# unchanged drain/capture mechanics
# ---------------------------------------------------------------------------


def test_store_debounce_skips_recently_written_profile(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    _default_store(home, [_row("user", "synthetic debounce", "uid-debounce", timestamp=10)])

    report = _reconcile(home, spool, debounce_seconds=240)

    assert report["profiles_scanned"] == 0
    assert report["profiles_skipped_debounce"] == 1
    assert report["captures_enqueued"] == 0
    assert _pending_requests(spool) == []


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


def test_circuit_open_returns_monitoring_visible_exit_code(tmp_path, capsys):
    from dendrite.cli import main

    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic circuit", "uid-circuit", timestamp=10)])
    _age_store(db)

    exit_code = main([
        "hermes-session-reconcile",
        "--spool",
        str(spool),
        "--hermes-home",
        str(home),
        "--debounce-seconds",
        "0",
        "--max-pending-bytes",
        "1",
        "--no-drain",
    ])

    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "circuit_open"
    assert exit_code == 3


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


def test_message_uid_compatibility_key_used_when_display_identity_missing(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [_row("user", "synthetic uid compatibility", "uid-compatible", timestamp=10)],
        include_message_uid=True,
        include_display_identity=False,
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    assert _reconcile(home, spool)["captures_enqueued"] == 0
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1

    # compression clone처럼 같은 logical content가 fresh rowid로 다시 나타난다.
    conn = sqlite3.connect(db)
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic uid compatibility", "uid-compatible", timestamp=10))
    conn.commit()
    conn.close()
    _age_store(db)

    report = _reconcile(home, spool)

    # uid-compat key가 shipped ledger에 있으므로 clone은 recapture되지 않고,
    # content가 durably delivered됐으므로 cursor는 clone 위도 정당하게 넘는다.
    assert report["captures_enqueued"] == 0
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 2


def test_skip_rowids_overflow_degrades_by_segment_split_not_reconcile_error(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    # duplicate row가 window 하나의 skip budget(20,000)을 넘는 compression churn fixture.
    # 원본 1개 + clone 20,001개: 모두 작은 row라 byte cap에는 걸리지 않는다.
    rows = [_row("user", "synthetic churn", "uid-churn", timestamp=10)]
    rows.extend(
        _row("user", "synthetic churn", "uid-churn", timestamp=10, active=0, compacted=1)
        for _ in range(20_001)
    )
    db = _default_store(home, rows)
    _age_store(db)

    report = _reconcile(home, spool, max_captures=50)

    # reconcile 전체가 reconcile_error로 죽지 않고 bounded하게 degrade한다.
    assert report["status"] != "reconcile_error"
    windows = [request["capture_window"] for request in _pending_requests(spool)]
    assert windows
    for window in windows:
        assert len(window["skip_rowids"]) <= 20_000

    # coverage 검증: unique content row(원본 1개)가 정확히 한 번만 capture 대상이 된다.
    # 이 fixture의 clone은 모두 원본 뒤(rowid range 밖)라 skip이 아니라 미포함으로 처리되고,
    # interleaved clone만 skip에 기록된다. 어느 쪽이든 drain은 clone 본문을 읽지 않는다.
    # skip budget(20,000)이 차면 window가 닫히고 reconcile은 죽지 않는다 — bounded degradation.
    total_included = sum(window["row_count"] for window in windows)
    assert total_included == 1

    # drain이 실제로 clone 본문 없이 원본만 읽어 배송하는지 검증한다.
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    body = ingress.calls[0]["packed"].body
    assert "synthetic churn" in body
    # window가 하나뿐이므로 본문에 해당 row가 한 번만 나타난다.
    assert body.count("synthetic churn") == 1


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
