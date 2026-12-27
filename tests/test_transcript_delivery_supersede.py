from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path

import pytest

from dendrite.capture_spool import TranscriptCaptureSpool
from dendrite.transcript_drain import drain_transcript_spool_once


def _capture(request_id: str, *, observed_at: str, session_id: str = "same-session") -> dict:
    return {
        "schema_version": "agent_knowledge_capture_request.v1",
        "request_id": request_id,
        "event_type": "session_end",
        "provider": "claude",
        "project": "neurons",
        "session_id": session_id,
        "session_id_hash": "sha256:" + "a" * 64,
        "observed_at": observed_at,
        "privacy_level": "locator_only",
        "redaction_version": "redaction.v2",
        "content_policy": "locator_only",
        "capabilities": {},
        "public_summary": "",
        "source_locator": {
            "locator": f"session/{session_id}",
            "locator_hash": "sha256:" + "b" * 64,
        },
    }


def _enqueue(spool: TranscriptCaptureSpool, request_id: str, *, observed_at: str, **extra) -> Path:
    path = spool.enqueue(_capture(request_id, observed_at=observed_at))
    if extra:
        data = json.loads(path.read_text(encoding="utf-8"))
        data.update(extra)
        path.write_text(json.dumps(data), encoding="utf-8")
    return path


class _Doc:
    def __init__(self, body: str):
        self.body = body
        self.kind = "transcript"
        self.metadata = {"project": "neurons"}


class _Outbox:
    def __init__(self):
        self.discarded: list[str] = []

    def discard(self, request_id: str) -> None:
        self.discarded.append(request_id)


class _Ingress:
    def __init__(self, *, fail: bool = False):
        self.calls: list[dict] = []
        self.fail = fail

    def enqueue_document(self, **kwargs):
        self.calls.append(kwargs)
        if self.fail:
            raise RuntimeError("ingress enqueue failed: unreachable")
        return {"status": "queued"}


@pytest.fixture
def multipart_harness(monkeypatch):
    from dendrite import transcript_drain as td

    parts: dict[str, int] = {}
    outbox = _Outbox()

    def prepare(spool, claimed, request, target_profile, progress_callback=None):
        data = json.loads(claimed.read_text(encoding="utf-8"))
        next_part = int((data.get("delivery") or {}).get("next_part") or 0)
        created_snapshot = "delivery" not in data
        return (
            outbox,
            "sha256:" + "0" * 64,
            [_Doc(f'{request["request_id"]}:{i}') for i in range(parts[request["request_id"]])],
            next_part,
            {
                "host": "mac_mini",
                "producer": "dendrite-transcript-drain",
                "provider": str(request["provider"]),
                "project": str(request["project"]),
            },
            created_snapshot,
            None,
        )

    def checkpoint(spool, claimed, snapshot_hash, next_part):
        data = json.loads(claimed.read_text(encoding="utf-8"))
        data["delivery"] = {"snapshot_hash": snapshot_hash, "next_part": next_part}
        claimed.write_text(json.dumps(data), encoding="utf-8")

    monkeypatch.setattr(td, "_prepare_delivery", prepare)
    monkeypatch.setattr(td, "_checkpoint_delivery", checkpoint)
    monkeypatch.setattr(td, "_sha256", lambda body: "sha256:" + hashlib.sha256(body.encode()).hexdigest())
    return parts, outbox


def _acked_payloads(spool: TranscriptCaptureSpool) -> dict[str, dict]:
    return {
        path.name: json.loads(path.read_text(encoding="utf-8"))
        for path in (spool.root / "acked").glob("*.json")
    }


def test_newest_duplicate_is_delivered_and_older_pending_captures_are_superseded(
    tmp_path: Path, multipart_harness
) -> None:
    parts, _outbox = multipart_harness
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    for request_id, observed_at in (
        ("req-old", "2026-10-24T00:00:00+00:00"),
        ("req-middle", "2026-10-24T00:01:00+00:00"),
        ("req-new", "2026-10-24T00:02:00+00:00"),
    ):
        _enqueue(spool, request_id, observed_at=observed_at)
        parts[request_id] = 1
    ingress = _Ingress()

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert len(ingress.calls) == 1
    assert ingress.calls[0]["packed"].body == "req-new:0"
    assert report["queued_count"] == 1
    assert report["superseded_pending_count"] == 2
    assert spool.depth_counts() == {"pending": 0, "processing": 0, "acked": 3, "quarantine": 0}
    acked = _acked_payloads(spool)
    assert "delivery_superseded" not in acked["req-new.json"]
    for name in ("req-old.json", "req-middle.json"):
        assert acked[name]["delivery_superseded"]["superseded_by_request_id"] == "req-new"


def test_deferred_newest_duplicate_group_does_not_starve_independent_entry(
    tmp_path: Path, multipart_harness, monkeypatch
) -> None:
    from dendrite import transcript_drain as td

    parts, _outbox = multipart_harness
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    monkeypatch.setattr(td, "time", lambda: 75.0)
    _enqueue(
        spool,
        "req-old",
        observed_at="2026-10-24T00:00:00+00:00",
        last_failure={"retry_not_before": 50.0},
    )
    _enqueue(
        spool,
        "req-new",
        observed_at="2026-10-24T00:01:00+00:00",
        last_failure={"retry_not_before": 100.0},
    )
    _enqueue(
        spool,
        "req-independent",
        observed_at="2026-10-24T00:02:00+00:00",
        session_id="independent-session",
    )
    parts.update({"req-old": 1, "req-new": 1, "req-independent": 1})
    ingress = _Ingress()

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert report["queued_count"] == 1
    assert [call["packed"].body for call in ingress.calls] == ["req-independent:0"]
    assert spool.depth_counts() == {"pending": 2, "processing": 0, "acked": 1, "quarantine": 0}


def test_partial_delivery_continues_before_newer_duplicate(tmp_path: Path, multipart_harness) -> None:
    parts, _outbox = multipart_harness
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    old_path = _enqueue(spool, "req-old", observed_at="2026-10-24T00:00:00+00:00")
    parts["req-old"] = 3
    ingress = _Ingress()

    first = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
        max_parts_per_tick=1,
    )
    assert first["delivery_pending_count"] == 1

    new_path = _enqueue(spool, "req-new", observed_at="2026-10-24T00:01:00+00:00")
    parts["req-new"] = 1
    # Force the newer duplicate to the head of the plain FIFO queue. Delivery
    # selection must still prefer the capture that already has durable progress.
    old_pending = next((spool.root / "pending").glob("req-old.json"))
    os.utime(new_path, (time.time() - 100, time.time() - 100))
    assert min(spool.pending_files(), key=lambda path: path.stat().st_mtime) == new_path
    assert old_pending.exists()

    second = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
        max_parts_per_tick=10,
    )

    assert second["queued_count"] == 1
    assert [call["packed"].body for call in ingress.calls] == ["req-old:0", "req-old:1", "req-old:2"]
    assert second["superseded_pending_count"] == 0
    assert spool.depth_counts() == {"pending": 1, "processing": 0, "acked": 1, "quarantine": 0}


def test_failed_newest_delivery_does_not_supersede_older_pending_captures(
    tmp_path: Path, multipart_harness
) -> None:
    parts, _outbox = multipart_harness
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    for request_id, observed_at in (
        ("req-old", "2026-10-24T00:00:00+00:00"),
        ("req-new", "2026-10-24T00:01:00+00:00"),
    ):
        _enqueue(spool, request_id, observed_at=observed_at)
        parts[request_id] = 1
    ingress = _Ingress(fail=True)

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert report["status"] == "retry_pending"
    assert report["superseded_pending_count"] == 0
    assert spool.depth_counts() == {"pending": 2, "processing": 0, "acked": 0, "quarantine": 0}


def test_furthest_partial_duplicate_wins_and_supersedes_only_older_pending(
    tmp_path: Path, multipart_harness
) -> None:
    parts, _outbox = multipart_harness
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    snapshot_hash = "sha256:" + "0" * 64
    _enqueue(
        spool,
        "req-old",
        observed_at="2026-10-24T00:00:00+00:00",
        delivery={"snapshot_hash": snapshot_hash, "next_part": 1},
    )
    _enqueue(
        spool,
        "req-middle",
        observed_at="2026-10-24T00:01:00+00:00",
        delivery={"snapshot_hash": snapshot_hash, "next_part": 2},
    )
    _enqueue(spool, "req-new", observed_at="2026-10-24T00:02:00+00:00")
    parts.update({"req-old": 3, "req-middle": 3, "req-new": 1})
    ingress = _Ingress()

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=ingress,
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert [call["packed"].body for call in ingress.calls] == ["req-middle:2"]
    assert report["queued_count"] == 1
    assert report["superseded_pending_count"] == 1
    acked = _acked_payloads(spool)
    assert acked["req-old.json"]["delivery_superseded"]["superseded_by_request_id"] == "req-middle"
    assert sorted(path.name for path in (spool.root / "pending").glob("*.json")) == ["req-new.json"]


def test_supersede_never_crosses_session_identity(tmp_path: Path, multipart_harness) -> None:
    parts, _outbox = multipart_harness
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    first = _capture("req-first", observed_at="2026-10-24T00:00:00+00:00", session_id="session-a")
    second = _capture("req-second", observed_at="2026-10-24T00:01:00+00:00", session_id="session-b")
    spool.enqueue(first)
    spool.enqueue(second)
    parts.update({"req-first": 1, "req-second": 1})

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=_Ingress(),
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert report["queued_count"] == 1
    assert report["superseded_pending_count"] == 0
    assert spool.depth_counts() == {"pending": 1, "processing": 0, "acked": 1, "quarantine": 0}


def test_supersede_never_crosses_source_locator_identity(tmp_path: Path, multipart_harness) -> None:
    parts, _outbox = multipart_harness
    spool = TranscriptCaptureSpool(tmp_path / "spool")
    for request_id, observed_at, locator_hash in (
        ("req-old", "2026-10-24T00:00:00+00:00", "sha256:" + "a" * 64),
        ("req-new", "2026-10-24T00:01:00+00:00", "sha256:" + "b" * 64),
    ):
        request = _capture(request_id, observed_at=observed_at)
        request["source_locator"]["locator_hash"] = locator_hash
        spool.enqueue(request)
        parts[request_id] = 1

    report = drain_transcript_spool_once(
        capture_spool=spool,
        ingress=_Ingress(),
        target_profile="index-transcript-memory",
        max_items=1,
    )

    assert report["queued_count"] == 1
    assert report["superseded_pending_count"] == 0
    assert spool.depth_counts() == {"pending": 1, "processing": 0, "acked": 1, "quarantine": 0}
