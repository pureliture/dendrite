"""Packed transcript document builder (markdown + yaml envelope)."""
from __future__ import annotations

import hashlib
import json
from bisect import bisect_left, bisect_right
from dataclasses import dataclass

from .providers.registry import entry_for
from .redaction import redact_progress_events

MAX_TRANSCRIPT_BODY_CHARS = 180_000
PARSER_VERSION = "dendrite-thin-transcript-drain.v2"


def adapter_for(provider: str):
    """Redacted-lane adapter from the provider registry (S3-02)."""
    factory = entry_for(provider).transcript_adapter_factory
    if factory is None:  # pragma: no cover - every registry entry sets one
        raise ValueError("source_unproven")
    return factory()


@dataclass(frozen=True)
class PackedTranscriptDocument:
    kind: str
    title: str
    body: str
    metadata: dict
    filename: str


def build_drain_document(request: dict, *, max_transcript_bytes: int | None = None) -> PackedTranscriptDocument:
    documents = build_drain_documents(request, max_transcript_bytes=max_transcript_bytes)
    if len(documents) != 1:
        raise ValueError("transcript_requires_multiple_parts")
    return documents[0]


def build_drain_documents(
    request: dict,
    *,
    progress_callback=None,
    max_transcript_bytes: int | None = None,
) -> list[PackedTranscriptDocument]:
    if str(request["provider"]) == "devin":
        request = _devin_project_derived_request(request)
    capture_window = request.get("capture_window") if isinstance(request.get("capture_window"), dict) else None
    if max_transcript_bytes is not None and capture_window is not None:
        estimated = capture_window.get("estimated_transcript_bytes")
        if isinstance(estimated, int) and estimated > max_transcript_bytes:
            raise ValueError("transcript_bytes_exceeded")
    adapter = adapter_for(str(request["provider"]))
    capture_key_rowids = None
    with redact_progress_events(progress_callback):
        identity_reader = getattr(adapter, "read_redacted_transcript_with_identity", None)
        if callable(identity_reader):
            redacted_source, capture_key_rowids = identity_reader(request)
        else:  # pragma: no cover - 모든 registry adapter가 base implementation을 상속한다
            redacted_source = adapter.read_redacted_transcript(request)
    source_bytes = len(redacted_source.encode("utf-8"))
    if max_transcript_bytes is not None and source_bytes > max_transcript_bytes:
        raise ValueError("transcript_bytes_exceeded")
    observed_at = str(request.get("observed_at") or now_iso())
    source_hash = sha256(redacted_source)
    starts, ends = [], []
    offset = 0
    for line in redacted_source.splitlines(keepends=True):
        if line.strip():
            starts.append(offset)
            ends.append(offset + len(line))
        offset += len(line)
    turn_count = max(len(starts), 1)
    ceiling = max(len(redacted_source), 1)
    envelope = pack_part(
        request, "", observed_at=observed_at, source_hash=source_hash,
        char_start=len(redacted_source), char_end=len(redacted_source),
        part_index=ceiling, part_count=ceiling,
        turn_start=turn_count, turn_end=turn_count,
        source_bytes=source_bytes,
    )
    budget = MAX_TRANSCRIPT_BODY_CHARS - len(json.dumps(envelope.body, ensure_ascii=True))
    if budget < 12:
        raise ValueError("document_envelope_too_large")
    spans = split_source(redacted_source, budget, progress_callback=progress_callback)
    documents = []
    for index, (start, end) in enumerate(spans, 1):
        turn_start = min(bisect_right(ends, start) + 1, turn_count)
        turn_end = max(turn_start, bisect_left(starts, end))
        packed = pack_part(
            request, redacted_source[start:end], observed_at=observed_at, source_hash=source_hash,
            char_start=start, char_end=end, part_index=index, part_count=len(spans),
            turn_start=turn_start, turn_end=turn_end,
            source_bytes=source_bytes,
        )
        if len(json.dumps(packed.body, ensure_ascii=True)) > MAX_TRANSCRIPT_BODY_CHARS:
            raise ValueError("document_part_too_large")
        documents.append(packed)
        if progress_callback is not None:
            progress_callback()
    if capture_key_rowids and documents:
        # shipped identity는 snapshot build에 사용된 exact rows에서만 온다.
        # 첫 document의 metadata에 한 번만 실으면 outbox snapshot이 immutable하게
        # 운반하고, resume path에서도 같은 값을 복원한다.
        metadata = dict(documents[0].metadata)
        metadata["capture_key_rowids"] = [[key, int(rowid)] for key, rowid in capture_key_rowids]
        first = documents[0]
        documents[0] = PackedTranscriptDocument(
            kind=first.kind,
            title=first.title,
            body=first.body,
            metadata=metadata,
            filename=first.filename,
        )
    return documents


def _json_encoded_content_length(value: str) -> int:
    return len(json.dumps(value, ensure_ascii=True)) - 2


def split_source(text: str, budget: int, *, progress_callback=None) -> list[tuple[int, int]]:
    if not text:
        return [(0, 0)]
    spans = []
    start = 0
    while start < len(text):
        upper = min(len(text), start + budget)
        if _json_encoded_content_length(text[start:upper]) <= budget:
            end = upper
        else:
            low, high = start + 1, upper + 1
            while low < high:
                middle = (low + high) // 2
                if _json_encoded_content_length(text[start:middle]) <= budget:
                    low = middle + 1
                else:
                    high = middle
            end = low - 1
        if end == start:
            raise ValueError("document_part_too_large")
        if end < len(text):
            newline = text.rfind("\n", start, end)
            if newline >= start + (end - start) // 2:
                end = newline + 1
        spans.append((start, end))
        if progress_callback is not None:
            progress_callback()
        start = end
    return spans


def pack_part(
    request: dict, source_part: str, *, observed_at: str, source_hash: str,
    char_start: int, char_end: int, part_index: int, part_count: int,
    turn_start: int, turn_end: int, source_bytes: int | None = None,
) -> PackedTranscriptDocument:
    from .drain_utils import hash_fragment, slug, compact_utc_timestamp, sha256

    provider = str(request["provider"])
    project = str(request["project"])
    locator = request.get("source_locator") or {}
    session_id_hash = str(request["session_id_hash"])
    source_locator_hash = str(locator.get("locator_hash") or "")
    capture_window = request.get("capture_window") if isinstance(request.get("capture_window"), dict) else None
    if provider == "hermes" and capture_window is not None:
        # 증분 chunk는 request retry id가 아니라 논리 row 선택+내용으로 주소화한다.
        # compaction clone이나 crash-retry가 같은 bytes를 다시 만들어도 server-side
        # idempotency가 자연스럽게 collapse한다.
        selection_digest = str(capture_window.get("selection_digest") or "")
        identity = f"{provider}:{session_id_hash}:window:{selection_digest}:{source_hash}:{char_start}:{char_end}"
    else:
        identity = f"{session_id_hash}:{request['request_id']}:{source_hash}:{char_start}:{char_end}"
    chunk_id = f"conversation_{hash_fragment(sha256(identity), 40)}"
    agent_id = str(request.get("agent_id") or f"{slug(provider)}-transcript-capture")
    content = "\n".join([
        "# Conversation Chunk", "",
        "## Context", "",
        f"- provider: {provider}",
        f"- project: {project}",
        f"- session_id_hash: {hash_fragment(session_id_hash, 12)}",
        f"- turn_range: {turn_start}-{turn_end}",
        f"- part: {part_index}/{part_count}",
        "- currentness: historical_conversation_memory",
        "",
        "## Transcript",
        "",
        "",
    ]) + source_part
    metadata = {
        "schema_version": "agent_knowledge_document.v2",
        "result_type": "conversation_chunk",
        "knowledge_id": f"kn_{hash_fragment(sha256(chunk_id + content), 24)}",
        "provider": provider,
        "project": project,
        "agent_id": agent_id,
        "session_id_hash": session_id_hash,
        "source_locator_hash": source_locator_hash,
        "chunk_id": chunk_id,
        "turn_start_index": turn_start,
        "turn_end_index": turn_end,
        "part_index": part_index,
        "part_count": part_count,
        "char_start": char_start,
        "char_end": char_end,
        "capture_snapshot_hash": source_hash,
        "observed_at_start": observed_at,
        "observed_at_end": observed_at,
        "privacy_level": "private",
        "redaction_version": "redaction.v2",
        "parser_version": PARSER_VERSION,
        "source_status": str(locator.get("status") or "source_locator_private_spool_only"),
        "domain": "agent_memory",
        "type": "conversation_chunk",
        "capture_request_id": str(request["request_id"]),
        "provider_source_contract": f"{provider}-transcript-source.v1",
        "ledger_contract": "agent_knowledge_ledger.v3",
        "retention_policy": "private_indefinite_until_disabled",
        "supersedes": "",
    }
    if source_bytes is not None:
        metadata["capture_snapshot_bytes"] = int(source_bytes)
    if provider == "hermes" and capture_window is not None:
        metadata["capture_mode"] = "hermes_incremental_rowid"
        metadata["capture_selection_digest"] = selection_digest
    if provider == "hermes" and request.get("hermes_profile"):
        metadata["hermes_profile"] = str(request["hermes_profile"])
    if request.get("project_provenance"):
        metadata["project_provenance"] = str(request["project_provenance"])
    if request.get("project_scope_kind"):
        metadata["project_scope_kind"] = str(request["project_scope_kind"])
    body = _render_markdown(metadata, content)
    content_hash = sha256(body)
    filename = (
        f"ak-conv-{slug(provider)}-{slug(project)}-{hash_fragment(session_id_hash, 12)}"
        f"-t{turn_start:04d}-{turn_end:04d}-p{part_index:06d}-of-{part_count:06d}"
        f"-{compact_utc_timestamp(observed_at)}-{hash_fragment(content_hash, 12)}.md"
    )
    return PackedTranscriptDocument(
        kind="conversation_chunk",
        title=f"{provider} conversation chunk {part_index}/{part_count}",
        body=body,
        metadata=metadata,
        filename=filename,
    )


def _render_markdown(metadata: dict, content: str) -> str:
    return f"---\n{_render_yaml(metadata)}---\n{content}"


def _render_yaml(value: dict) -> str:
    lines = []
    for key, item in value.items():
        lines.append(f"{key}: {_yaml_scalar(item)}")
    return "\n".join(lines) + "\n"


def _yaml_scalar(value) -> str:
    if value is None:
        return '""'
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value)
    if not text:
        return '""'
    safe = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.:/@+-")
    if all(char in safe for char in text):
        return text
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def queue_source(request: dict) -> dict[str, str]:
    source = {
        "host": "mac_mini",
        "producer": "dendrite-transcript-drain",
        "provider": str(request["provider"]),
        "project": str(request["project"]),
    }
    if request.get("provider") == "hermes" and request.get("hermes_profile"):
        source["hermes_profile"] = str(request["hermes_profile"])
    return source


# Kept for internal compat
def sha256(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


def _devin_project_derived_request(request: dict) -> dict:
    """Best-effort repo-aware project label; never fails the drain."""
    try:
        from pathlib import Path

        from .providers.locators import validate_trusted_devin_store_path
        from .providers.normalize import PROJECT_PROVENANCE_PROVIDER_METADATA, project_provenance_for_path
        from .source_adapters.devin import (
            derive_devin_project_label,
            read_devin_session_working_directory,
        )

        locator = request.get("source_locator") or {}
        raw_handle = locator.get("runtime_handle")
        if not isinstance(raw_handle, str) or not raw_handle:
            return request
        trusted = validate_trusted_devin_store_path(Path(raw_handle))
        working_directory = read_devin_session_working_directory(
            Path(str(trusted)), str(request.get("session_id") or "")
        )
        derived = derive_devin_project_label(working_directory, str(request.get("project") or "devin-cli"))
        if working_directory:
            from .providers.normalize import scoped_or_canonical_project

            scoped, _prov = scoped_or_canonical_project(
                str(working_directory), PROJECT_PROVENANCE_PROVIDER_METADATA
            )
            if scoped:
                derived = scoped
        if not derived or derived == request.get("project"):
            return request
        return {
            **request,
            "project": derived,
            "project_provenance": project_provenance_for_path(
                working_directory, PROJECT_PROVENANCE_PROVIDER_METADATA
            ),
        }
    except Exception:  # noqa: BLE001
        return request
