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

import pytest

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


@pytest.fixture(autouse=True)
def _trusted_hermes_home(monkeypatch, tmp_path):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes-home"))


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


def _append_store_session(path: Path, session_id: str, rows: list[dict]) -> None:
    conn = sqlite3.connect(path)
    try:
        active_count = sum(1 for row in rows if row.get("active", 1) == 1)
        conn.execute(
            "INSERT INTO sessions (id, started_at, ended_at, message_count, cwd, git_repo_root, last_activity_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                session_id,
                1.0,
                None,
                active_count,
                None,
                None,
                max((float(row["timestamp"]) for row in rows), default=1.0),
            ),
        )
        for row in rows:
            _insert_fixture_message(conn, session_id, row)
        conn.commit()
    finally:
        conn.close()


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


def _drain(spool: Path, *, max_items: int = 20, max_transcript_bytes=None, max_parts_per_tick=None):
    ingress = _RecordingIngress()
    kwargs = {
        "capture_spool": TranscriptCaptureSpool(spool),
        "ingress": ingress,
        "target_profile": "index-transcript-memory",
        "max_items": max_items,
    }
    if max_transcript_bytes is not None:
        kwargs["max_transcript_bytes"] = max_transcript_bytes
    if max_parts_per_tick is not None:
        kwargs["max_parts_per_tick"] = max_parts_per_tick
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


def test_ledger_write_failure_prevents_ack_and_retry_converges_without_repost(tmp_path, monkeypatch):
    """ledger 기록 실패 시 ack하지 않는다. retry는 checkpoint resume로 rePOST 없이 수렴한다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic ledger retry", "uid-ledger-retry", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    from dendrite.hermes_cursor import HermesIncrementalCursorStore

    def _failing_record(self, profile, session_id_hash, key_rowids, *, generation, now):
        raise OSError("synthetic ledger write failure")

    monkeypatch.setattr(HermesIncrementalCursorStore, "record_window_delivery", _failing_record)
    first_report, first_ingress = _drain(spool)
    # POST는 완료됐지만 ledger 실패로 ack하지 못해 retry 경로로 돌아간다.
    assert first_report["status"] == "retry_pending"
    assert first_report["incremental_ledger_failed_count"] == 1
    assert len(first_ingress.calls) == 1
    assert _cursor_rows(spool)["keys"] == []
    # ack되지 않았으므로 acked 디렉터리는 비어 있다.
    assert list((spool / "acked").glob("*.json")) == []
    monkeypatch.undo()

    # retry는 checkpoint resume이므로 rePOST 없이 ledger만 수렴시킨다.
    second_report, second_ingress = _drain(spool)
    assert second_report["status"] == "queued"
    assert len(second_ingress.calls) == 0
    assert len(_cursor_rows(spool)["keys"]) == 1

    settled = _reconcile(home, spool)
    assert settled["captures_enqueued"] == 0
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1


def test_cursor_loss_does_not_amplify_through_acked_windows_and_converges_on_cleanup(tmp_path):
    """cursor state 유실 후에도 acked window는 scan coverage로 제외되어 amplification이 없다.

    acked row는 delivery가 확인된 row이므로 제외해도 loss가 아니다. scan-time key
    입양 같은 미증명 추정은 하지 않는다. acked entry가 정리(retention/operator)되면
    signature가 바뀌어 재scan되고, 재배송은 server-side idempotency가 흡수한다.
    """
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic collision", "uid-collision", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"

    # cursor state 유실(외부 손상) 시뮬레이션: delivery는 됐지만 ledger가 비게 된다.
    default_cursor_db_path(spool).unlink()

    outcome = _reconcile(home, spool)
    # acked coverage가 row를 scan에서 제외하므로 재계획도 collision도 재POST도 없다.
    # scan amplification이 구조적으로 차단된다.
    assert outcome["captures_enqueued"] == 0
    assert outcome["acked_collision_count"] == 0
    assert list((spool / "pending").glob("*.json")) == []

    # acked entry가 정리되면 signature가 바뀌어 재scan되고 row는 다시 capture된다.
    # server는 idempotency로 중복을 흡수하며 ledger가 정상 경로로 재건된다.
    for acked in (spool / "acked").glob("*.json"):
        acked.unlink()
    recovered = _reconcile(home, spool)
    assert recovered["captures_enqueued"] == 1
    second_report, _ingress2 = _drain(spool)
    assert second_report["status"] == "queued"
    assert len(_cursor_rows(spool)["keys"]) == 1
    settled = _reconcile(home, spool)
    assert settled["captures_enqueued"] == 0
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 1


def test_pinless_legacy_snapshot_quarantines_before_any_post(tmp_path):
    """pin 없는 pre-upgrade legacy snapshot은 첫 POST 전에 명시적으로 quarantine된다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic legacy", "uid-legacy", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    # pre-upgrade 시대의 snapshot을 재현한다: documents는 있지만 pin이 없다.
    from dendrite.transcript_outbox import TranscriptOutbox
    from dataclasses import asdict

    request = _pending_requests(spool)[0]
    documents = build_drain_documents(request)
    stripped = []
    for part in documents:
        metadata = dict(part.metadata)
        metadata.pop("capture_key_rowids", None)
        stripped.append(asdict(part) | {"metadata": metadata})
    outbox = TranscriptOutbox(spool / "outbox")
    outbox.create(
        str(request["request_id"]),
        target_profile="index-transcript-memory",
        documents=stripped,
    )

    report, ingress = _drain(spool)
    assert report["status"] == "quarantined"
    # single byte도 POST되지 않았다.
    assert ingress.calls == []
    failure = json.loads(next((spool / "quarantine").glob("*.json")).read_text(encoding="utf-8"))["last_failure"]
    assert failure["error_class"] == "capture_pin_invalid"


def test_pin_is_not_in_server_payload_and_survives_multipart_resume(tmp_path):
    """pin은 server-bound metadata에 없고, snapshot top-level에서 multipart resume을 살아남는다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    big_content = "synthetic multipart " + ("x" * 200_000)
    db = _default_store(home, [_row("user", big_content, "uid-multipart", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    # part budget 1로 첫 part만 보내고 멈춘다. partial 진행은 queued_parts를 동반하므로
    # 최종 status가 아니라 delivery_pending_count로 본다.
    first_report, first_ingress = _drain(spool, max_parts_per_tick=1)
    assert first_report["delivery_pending_count"] == 1
    assert len(first_ingress.calls) == 1
    # server로 간 metadata에 pin이 없다 — control-plane 노출 차단.
    for call in first_ingress.calls:
        assert "capture_key_rowids" not in call["packed"].metadata

    # resume이 완료되면 ledger는 pin대로 기록된다.
    second_report, second_ingress = _drain(spool)
    assert second_report["status"] == "queued"
    assert len(_cursor_rows(spool)["keys"]) == 1
    for call in second_ingress.calls:
        assert "capture_key_rowids" not in call["packed"].metadata
    keys = _cursor_rows(spool)["keys"]
    assert len(keys) == 1
    expected_key = "display:" + hashlib.sha256(hashlib.sha256(b"uid-multipart").digest()).hexdigest()
    assert keys[0]["message_key"] == expected_key


def test_generation_reset_commit_is_not_redetected_after_scan_failure(tmp_path, monkeypatch):
    """reset은 scan보다 먼저 durable하게 commit된다. scan failure가 reset을 되돌리지 못한다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    rows = [_row("user", "synthetic reset ordering", "uid-reset-order", timestamp=10)]
    db = _default_store(home, rows)
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    assert _reconcile(home, spool)["captures_enqueued"] == 0

    # 파일 교체(export/import restore)로 structural reset을 유발한다.
    replacement = tmp_path / "replacement.db"
    _write_hermes_store(replacement, rows)
    os.replace(replacement, db)
    _age_store(db)

    import dendrite.hermes_reconcile as reconcile_module

    original_plan = reconcile_module.plan_capture_segments

    def _failing_plan(*args, **kwargs):
        raise sqlite3.Error("synthetic scan failure")

    monkeypatch.setattr(reconcile_module, "plan_capture_segments", _failing_plan)
    failed = _reconcile(home, spool)
    assert failed["generation_reset_count"] == 1
    assert "source_unreadable" in failed["error_counts"]
    monkeypatch.undo()

    # scan이 실패했지만 reset은 commit됐다. 다음 run은 reset을 다시 검출하지 않고
    # fail-closed full scan을 바로 수행한다.
    state = _cursor_rows(spool)["sessions"][0]
    assert state["storage_generation"] == 2
    assert state["cursor_rowid"] == 0
    recovered = _reconcile(home, spool)
    assert recovered["generation_reset_count"] == 0
    # stable key dedupe로 재배송은 없지만 scan은 수행된다.
    assert recovered["captures_enqueued"] == 0
    assert recovered["rows_scanned"] == 1


def test_quarantined_window_is_scan_excluded_and_backoff_engages(tmp_path):
    """dead-letter hole은 매 run 재생성되지 않는다. exclusion + backoff가 amplification을 막는다."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic poison row", "uid-poison", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, ingress = _drain(spool, max_transcript_bytes=16)
    assert report["status"] == "quarantined"
    assert ingress.calls == []

    # 새 row가 와도 quarantined row는 scan에서 제외되므로 window에 섞이지 않는다.
    # reshape-merge amplification이 구조적으로 차단된다.
    conn = sqlite3.connect(db)
    _insert_fixture_message(conn, SESSION_ID, _row("user", "synthetic later row", "uid-later", timestamp=20))
    conn.commit()
    conn.close()
    _age_store(db)

    followup = _reconcile(home, spool)
    assert followup["captures_enqueued"] == 1
    window = _pending_requests(spool)[0]["capture_window"]
    assert window["row_count"] == 1
    assert window["rowid_start"] == 2

    # 새 row는 delivery된다. cursor는 hole(row 1)에 막혀 전진하지 못하지만 system은 산다.
    second_report, _ingress2 = _drain(spool)
    assert second_report["status"] == "queued"
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 0

    # 정적 상태가 반복되면 상세 scan이 geometric하게 드물어진다.
    skipped_seen = 0
    for _ in range(6):
        outcome = _reconcile(home, spool)
        skipped_seen += int(outcome["scan_backoff_skipped_count"])
        assert outcome["captures_enqueued"] == 0
    assert skipped_seen > 0


def test_quarantined_window_does_not_suppress_compression_clone_healing(tmp_path):
    """deadletter coverage는 clone 치유를 억제하지 않는다 — round-4 blocking 2의 핵심 상호작용.

    rows 1-3이 quarantine된 뒤 compression이 active tail을 새 rowid에 clone하면,
    clone은 coverage 밖의 새 rowid라 capture될 수 있다. clone의 key는 content-scoped라
    원본 row의 key와 같으므로, clone delivery가 ledger에 기록되면 scan이 원본 row
    지점도 shipped로 분류해 cursor가 hole을 통과한다. 이 치유는 deadletter row의 key를
    optimistic하게 억제하지 않을 때만 가능하다 — 억제하면 clone이 duplicate로 영구
    skip돼 hole이 자연 치유되지 않는다.
    """
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    original_rows = [
        _row("user", "synthetic tail one", "uid-tail-1", timestamp=10),
        _row("assistant", "synthetic tail two", "uid-tail-2", timestamp=20),
        _row("user", "synthetic tail three", "uid-tail-3", timestamp=30),
    ]
    db = _default_store(home, list(original_rows))
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    # window가 terminal failure로 dead-letter된다. row 자체는 deliverable하지만
    # deterministic window는 재계획되지 않는다 (coverage).
    report, _ingress = _drain(spool, max_transcript_bytes=16)
    assert report["status"] == "quarantined"

    # compression이 active tail 전체를 새 rowid에 clone한다 (byte-exact copy —
    # 같은 display_identity seed). active flag flip은 dedupe가 key-scoped라 결과에 무관하다.
    conn = sqlite3.connect(db)
    for index, original in enumerate(original_rows):
        _insert_fixture_message(conn, SESSION_ID, _row(
            original["role"], original["content"], original["uid"], timestamp=40 + index,
        ))
    conn.commit()
    conn.close()
    _age_store(db)

    # clone은 suppress되지 않고 capture된다. deadletter 원본은 count로만 보고된다.
    second = _reconcile(home, spool)
    assert second["captures_enqueued"] == 1
    assert second["deadletter_rows_skipped"] == 3
    assert second["inflight_rows_skipped"] == 0
    clone_window = _pending_requests(spool)[0]["capture_window"]
    assert clone_window["rowid_start"] == 4
    assert clone_window["row_count"] == 3

    # clone window delivery가 ledger를 기록한다.
    second_drain, _ingress2 = _drain(spool)
    assert second_drain["status"] == "queued"

    # content-scoped key 덕분에 원본 row 지점도 shipped로 분류돼 cursor가 hole을 통과한다.
    third = _reconcile(home, spool)
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 6
    assert third["captures_enqueued"] == 0


def test_coverage_boundary_never_spans_and_partial_deletion_recovery_converges(tmp_path):
    """fresh-coverage-fresh 배열에서 window가 coverage row를 가로질러 뻗지 않는다.

    spanning window는 skip_rowids에도 없는 coverage row를 rowid 범위 안에 포함해,
    drain이 범위 전체를 읽으면 selection이 pin과 어긋나 capture_window_mismatch로
    deterministic quarantine된다. deadletter 부분 삭제(문서화된 회복 동작)가 정확히
    이 배열을 만들므로, 결함이 있으면 회복되어야 할 row가 다시 영구 deadletter가 된다.
    coverage 경계에서 segment를 닫으면 window는 fresh row의 연속 run이고 회복은 수렴한다.
    """
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    rows = [
        _row("user", "synthetic fresh before one", "uid-fb-1", timestamp=10),
        _row("user", "synthetic fresh before two", "uid-fb-2", timestamp=20),
        _row("user", "synthetic dead middle one", "uid-dm-1", timestamp=30),
        _row("user", "synthetic dead middle two", "uid-dm-2", timestamp=40),
        _row("user", "synthetic fresh after one", "uid-fa-1", timestamp=50),
        _row("user", "synthetic fresh after two", "uid-fa-2", timestamp=60),
    ]
    db = _default_store(home, rows)
    _age_store(db)

    # 작은 range cap으로 window를 2-row 단위로 쪼개 세 개의 별개 entry를 만든다.
    # row cost는 content+role+128 ≈ 157이라 pair는 ~315, triple은 ~473이다.
    first = _reconcile(home, spool, max_range_bytes=400)
    assert first["captures_enqueued"] == 3
    entries = sorted((spool / "pending").glob("*.json"))
    assert len(entries) == 3
    windows = [json.loads(entry.read_text(encoding="utf-8"))["capture_window"] for entry in entries]
    by_start = sorted(windows, key=lambda window: window["rowid_start"])

    # 가운데 window(rows 3-4)만 terminal failure로 dead-letter시키고,
    # 앞뒤 window entry는 operator가 정리한다 — 문서화된 부분 삭제 회복 경로.
    middle_entry = None
    for entry in entries:
        window = json.loads(entry.read_text(encoding="utf-8"))["capture_window"]
        if window["rowid_start"] == by_start[1]["rowid_start"]:
            middle_entry = entry
        else:
            entry.unlink()
    assert middle_entry is not None
    (spool / "quarantine").mkdir(parents=True, exist_ok=True)
    middle_entry.rename(spool / "quarantine" / middle_entry.name)

    # rows 1-2 fresh → rows 3-4 deadletter coverage → rows 5-6 fresh 배열.
    # spanning이면 한 window가 row 1부터 6까지 뻗어 drain에서 mismatch가 된다.
    second = _reconcile(home, spool)
    planned = _pending_requests(spool)
    assert len(planned) == 2
    planned_windows = sorted((req["capture_window"] for req in planned), key=lambda window: window["rowid_start"])
    before_window, after_window = planned_windows
    assert before_window["rowid_start"] == 1
    assert before_window["rowid_end"] == 2
    assert after_window["rowid_start"] == 5
    assert after_window["rowid_end"] == 6
    assert second["deadletter_rows_skipped"] == 2

    # 회복되어야 할 row가 mismatch로 다시 죽지 않고 실제로 배송된다.
    drain_report, ingress = _drain(spool)
    assert drain_report["status"] == "queued"
    # 새 mismatch quarantine이 생기지 않는다 — 원래 middle entry 1개뿐이다.
    assert len(list((spool / "quarantine").glob("*.json"))) == 1

    # cursor 전진은 scan이 소유한다 — delivery 후 scan이 rows 1-2를 넘고 row 3의
    # deadletter hole에 멈춘다. rows 5-6의 key도 ledger에 기록돼 있다.
    settle = _reconcile(home, spool)
    cursor_rows = _cursor_rows(spool)
    assert cursor_rows["sessions"][0]["cursor_rowid"] == 2
    assert len(cursor_rows["keys"]) == 4
    assert settle["deadletter_rows_skipped"] == 2

    # 나머지 deadletter entry까지 정리하면 전체 회복이 수렴한다.
    for leftover in (spool / "quarantine").glob("*.json"):
        leftover.unlink()
    third = _reconcile(home, spool)
    assert third["captures_enqueued"] >= 1
    middle_window = _pending_requests(spool)[0]["capture_window"]
    assert middle_window["rowid_start"] == 3
    assert middle_window["rowid_end"] == 4
    final_drain, _final_ingress = _drain(spool)
    assert final_drain["status"] == "queued"
    final_scan = _reconcile(home, spool)
    assert _cursor_rows(spool)["sessions"][0]["cursor_rowid"] == 6
    assert final_scan["captures_enqueued"] == 0


def test_inflight_coverage_still_suppresses_clone_duplicates(tmp_path):
    """pending/processing coverage는 delivery 진행 중이라는 전제가 성립하므로 clone 억제를 유지한다.

    in-flight row의 clone까지 capture하면 같은 content가 두 번 배송되는 duplicate다.
    억제는 inflight에만 한정되고, terminal failure로 quarantine에 가면 풀린다.
    """
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    original_rows = [
        _row("user", "synthetic inlight one", "uid-live-1", timestamp=10),
        _row("user", "synthetic inlight two", "uid-live-2", timestamp=20),
    ]
    db = _default_store(home, list(original_rows))
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    # drain하지 않는다 — window는 pending(in-flight) 상태로 남는다.

    conn = sqlite3.connect(db)
    for index, original in enumerate(original_rows):
        _insert_fixture_message(conn, SESSION_ID, _row(
            original["role"], original["content"], original["uid"], timestamp=30 + index,
        ))
    conn.commit()
    conn.close()
    _age_store(db)

    second = _reconcile(home, spool)
    # clone은 in-flight original이 곧 배송할 content라 duplicate로 skip된다.
    assert second["captures_enqueued"] == 0
    assert second["duplicate_rows_skipped"] == 2
    assert second["inflight_rows_skipped"] == 2
    assert second["deadletter_rows_skipped"] == 0


def test_parked_row_disappearance_is_counted_separately_from_delivery(tmp_path):
    """row 소실 unpark는 delivery 회수와 다른 count다 — 유실 은닉이 아니라 명시적 폐기."""
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [
            _row("user", "synthetic small a", "uid-small-a", timestamp=10),
            _row("user", "synthetic oversized " + ("y" * 2000), "uid-big", timestamp=20),
            _row("user", "synthetic small b", "uid-small-b", timestamp=30),
        ],
    )
    _age_store(db)
    low_cap = 512
    first = _reconcile(home, spool, max_transcript_bytes=low_cap)
    assert first["oversized_rows_skipped"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    # 소형 row들이 delivery되고 cursor는 oversized row 위를 지나간다.
    settled = _reconcile(home, spool, max_transcript_bytes=low_cap)
    assert settled["parked_rows_count"] == 1

    # oversized row가 store에서 사라진다(비정상 운영 이벤트). max rowid는 유지된다.
    conn = sqlite3.connect(db)
    conn.execute("DELETE FROM messages WHERE rowid = 2")
    conn.commit()
    conn.close()
    _age_store(db)

    outcome = _reconcile(home, spool, max_transcript_bytes=low_cap)
    assert outcome["parked_rows_missing_count"] == 1
    assert outcome["unparked_rows_count"] == 0
    # tombstone은 회수됐다.
    assert outcome["parked_rows_count"] == 0


def test_message_uid_column_does_not_become_content_identity(tmp_path):
    """message_uid만 있는 schema는 uid key를 쓰지 않고 physical rowid fallback으로 degrade한다.

    uid는 content identity가 아니라 message identity다. uid 아래 content가 바뀌는
    비정상 mutation에서 uid key는 rewritten 본문을 가리므로, loss 방향을 피해
    중복을 감수하는 쪽으로 degrade한다.
    """
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _write_hermes_store(
        home / "state.db",
        [_row("user", "synthetic uid schema", "uid-schema", timestamp=10)],
        include_message_uid=True,
        include_display_identity=False,
    )
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1
    report, _ingress = _drain(spool)
    assert report["status"] == "queued"
    keys = _cursor_rows(spool)["keys"]
    assert len(keys) == 1
    assert keys[0]["message_key"].startswith("rowid:")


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


def test_ledger_records_built_bytes_identity_not_post_upload_source_state(tmp_path):
    """pin provenance: upload 도중 source가 변해도 ledger는 배송된 bytes의 key를 기록한다.

    mutation 자체는 정상 세계 위협 모델 밖이다(upstream 정상 경로에 content rewrite는
    없다). 이 테스트의 고정 대상은 ordering invariant뿐이다 — ledger가 post-upload
    live source 재독이 아니라 build 시점 exact rows의 key를 기록한다는 것. mutation
    이후 rewritten content의 재capture 여부는 bounded detection residual risk다.
    """
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic version A", "uid-version-a", timestamp=10)])
    _age_store(db)
    assert _reconcile(home, spool)["captures_enqueued"] == 1

    original_identity = hashlib.sha256(b"uid-version-a").digest()
    rewritten_identity = hashlib.sha256(b"uid-version-b-rewritten").digest()

    class _MutatingIngress(_RecordingIngress):
        def enqueue_document(self, **kwargs):
            # POST가 진행되는 도중 source가 변하는 최악의 ordering을 재현한다.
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
    assert keys[0]["message_key"] == expected_key_a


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


def test_budget_exhausted_scan_does_not_idle_mark_or_starve_sessions(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(
        home,
        [_row("user", "synthetic budget first", "uid-budget-first", timestamp=10)],
        session_id="budget-session-first",
    )
    for index in range(2):
        _append_store_session(
            db,
            f"budget-session-rest-{index}",
            [_row("user", f"synthetic budget rest {index}", f"uid-budget-rest-{index}", timestamp=10)],
        )
    _age_store(db)

    # run 예산 1이면 첫 세션만 capture되고 나머지 둘은 예산 0으로 scan된다.
    # 예산 소진은 capture-worthy 판정의 근거가 될 수 없으므로 idle backoff가 걸리면 안 된다.
    first = _reconcile(home, spool, max_captures=1)
    assert first["captures_enqueued"] == 1
    idle_states = [
        (row["session_id_hash"], row["scan_idle_count"], row["scan_skip_remaining"])
        for row in _cursor_rows(spool)["sessions"]
    ]
    assert len(idle_states) == 3
    assert all(idle == 0 and skip == 0 for _hash, idle, skip in idle_states), idle_states

    # backoff 없이 due가 유지되므로 다음 run에서 예산이 나머지 세션으로 흐른다.
    second = _reconcile(home, spool, max_captures=1)
    assert second["captures_enqueued"] == 1
    assert second["scan_backoff_skipped_count"] == 0
    assert second["sessions_due"] >= 1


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

    # 수렴 후에는 reset이 반복되지 않는다. structural detection은 commit된 file
    # identity/rowid와 현재를 비교하므로, reset commit이 durable하면 같은 이벤트를
    # 두 번 검출하지 않는다. 반복 reset은 매번 full-store scan을 유발하므로 이 PR이
    # 없앤 read amplification이 부작동으로 부활하는 경로다.
    second = _reconcile(home, spool)
    assert second["generation_reset_count"] == 0
    assert second["captures_enqueued"] == 0
    third = _reconcile(home, spool)
    assert third["generation_reset_count"] == 0
    assert third["rows_scanned"] == 0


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


def test_hot_profile_debounce_starvation_is_bounded(tmp_path):
    home = tmp_path / "hermes-home"
    spool = tmp_path / "spool"
    db = _default_store(home, [_row("user", "synthetic starvation", "uid-starvation", timestamp=10)])

    # 영구 hot store를 모사한다 — 매 run 직전에 write가 일어난 것처럼 mtime을 갱신한다.
    # debounce 보호는 유지되지만, starvation 상한을 넘으면 scan이 강제로 재개돼야 한다.
    base = 1_700_000_000.0

    def _hot_run(offset: float):
        import time as _time

        now = base + offset
        os.utime(db, (now, now))
        return _reconcile(home, spool, debounce_seconds=240, starvation_seconds=900, now=now)

    first = _hot_run(0)
    assert first["profiles_skipped_debounce"] == 1
    assert first["captures_enqueued"] == 0

    # starvation window 안에서는 debounce가 계속 보호한다.
    middle = _hot_run(600)
    assert middle["profiles_skipped_debounce"] == 1
    assert middle["captures_enqueued"] == 0

    # 첫 skip 이후 starvation_seconds가 지나면 hot이어도 scan된다.
    starved = _hot_run(901)
    assert starved["profiles_scanned"] == 1
    assert starved["captures_enqueued"] == 1

    # scan됐으므로 skip streak은 리셋되고, 다시 debounce가 보호한다.
    restarted = _hot_run(1000)
    assert restarted["profiles_skipped_debounce"] == 1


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
    db = _default_store(tmp_path / "hermes-home", [_row("user", "synthetic stable", "uid-stable", timestamp=10)])
    first = _window_request(db, _window(1, 1), observed_at="2026-01-01T00:00:00+00:00")
    os.utime(db, None)
    second = _window_request(db, _window(1, 1), observed_at="2026-01-01T00:05:00+00:00")
    different = _window_request(db, _window(1, 1, digest="sha256:" + "b" * 64), observed_at="2026-01-01T00:05:00+00:00")

    assert first["request_id"] == second["request_id"]
    assert first["source_locator"]["locator_version_hash"] == second["source_locator"]["locator_version_hash"]
    assert first["request_id"] != different["request_id"]


def test_incremental_chunk_identity_is_content_addressed_across_request_retries(tmp_path):
    db = _default_store(tmp_path / "hermes-home", [_row("user", "synthetic stable", "uid-stable", timestamp=10)])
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
        tmp_path / "hermes-home",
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
