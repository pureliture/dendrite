"""One-shot raw-archive drain: spool -> POST /v1/raw-archive/enqueue.

Reads each source once through a stable fd into a 0600 snapshot temp
file, computes SHA-256/size from exactly the bytes sent, and classifies
the ingress response per the raw-archive contract. Logs and reports
carry hashes and reason tokens only -- never source bodies, source
paths, session ids, or credential material.
"""
from __future__ import annotations

import hashlib
import json
import math
import logging
import os
import re
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from .providers.registry import is_known_provider
from .raw_credential import RawCredentialStore
from .raw_source_adapters import FileRawSourceAdapter, raw_adapter_for
from .raw_spool import (
    RawArchiveSpool,
    RawSourceRejected,
    composite_sqlite_source_id,
    safe_error_token,
    sha256_hex,
    source_path_within_allowed_roots,
    utc_now_iso,
    validate_source_path,
)

logger = logging.getLogger(__name__)

RAW_DRAIN_SCHEMA_VERSION = "dendrite_raw_archive_drain_result.v1"
RAW_ARCHIVE_ENQUEUE_PATH = "/v1/raw-archive/enqueue"
DEFAULT_MAX_BYTES = 256 * 1024 * 1024
DEFAULT_TIMEOUT_SECONDS = 360.0
DEFAULT_MAX_ATTEMPTS = 8
RAW_ARCHIVE_MAX_BYTES_ENV = "DENDRITE_RAW_ARCHIVE_MAX_BYTES"
RAW_ARCHIVE_TIMEOUT_SECONDS_ENV = "DENDRITE_RAW_ARCHIVE_TIMEOUT_SECONDS"
RAW_ARCHIVE_MAX_ATTEMPTS_ENV = "DENDRITE_RAW_ARCHIVE_MAX_ATTEMPTS"


def _env_positive_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def _env_positive_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = float(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 and math.isfinite(value) else default


def default_max_bytes() -> int:
    return _env_positive_int(RAW_ARCHIVE_MAX_BYTES_ENV, DEFAULT_MAX_BYTES)


def default_timeout_seconds() -> float:
    return _env_positive_float(RAW_ARCHIVE_TIMEOUT_SECONDS_ENV, DEFAULT_TIMEOUT_SECONDS)


def default_max_attempts() -> int:
    return _env_positive_int(RAW_ARCHIVE_MAX_ATTEMPTS_ENV, DEFAULT_MAX_ATTEMPTS)


RETRYABLE_HTTP_STATUSES = {408, 409, 425, 429}
_CHUNK = 1024 * 1024


class RawArchiveUnreachable(RuntimeError):
    pass


class RawArchiveIngressClient:
    """Streaming POST client for the raw-archive ingress lane."""

    def __init__(self, *, base_url: str, token: str, timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS):
        if not base_url:
            raise ValueError("base_url_required")
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme not in {"http", "https"}:
            raise ValueError("base_url_invalid")
        if parsed.username or parsed.password:
            raise ValueError("base_url_invalid")
        self.base_url = base_url.rstrip("/")
        self._token = token
        self.timeout_seconds = timeout_seconds

    def enqueue_stream(
        self,
        stream,
        *,
        size: int,
        content_sha256: str,
        provider: str,
        machine_id: str,
        session_id_header: str,
        source_id: str,
        observed_at: str,
    ) -> tuple[int, str]:
        """POST the snapshot stream; returns (http_status, error_token)."""
        headers = {
            "Content-Type": "application/octet-stream",
            "Content-Length": str(size),
            "Accept": "application/json",
            "Authorization": f"Bearer {self._token}",
            "X-Raw-Archive-Credential": self._token,
            "X-Provider": provider,
            "X-Machine-Id": machine_id,
            "X-Session-Id": session_id_header,
            "X-Source-Id": source_id,
            "X-Content-Sha256": content_sha256,
            "X-Content-Length": str(size),
            "X-Observed-At": observed_at,
        }
        request = urllib.request.Request(
            f"{self.base_url}{RAW_ARCHIVE_ENQUEUE_PATH}",
            data=stream,
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                status = int(response.status)
                response.read(4096)  # discard; never logged
                return status, ""
        except urllib.error.HTTPError as exc:
            return int(exc.code), _safe_error_token_from_body(exc)
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            raise RawArchiveUnreachable("ingress_unreachable") from exc


def _safe_error_token_from_body(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read(4096).decode("utf-8", "ignore")
    except Exception:
        return ""
    try:
        payload = json.loads(raw or "{}")
    except ValueError:
        return ""
    if not isinstance(payload, dict):
        return ""
    for key in ("reasons", "errors"):
        items = payload.get(key)
        if isinstance(items, list):
            for item in items:
                if isinstance(item, str):
                    token = safe_error_token(item, "")
                    if token:
                        return token
    for key in ("error", "status", "error_class"):
        token = safe_error_token(payload.get(key), "")
        if token:
            return token
    return ""


def _log_outcome(outcome: str, *, locator_hash: str, content_sha256: str, reason: str, attempts: int) -> None:
    logger.info(
        "raw_archive_drain outcome=%s source_hash=%s content_sha256=%s reason=%s attempts=%s",
        outcome, locator_hash, content_sha256, reason, attempts,
    )


def _validated_provider_scope(provider: str) -> str:
    scope = str(provider or "").strip()
    if scope and not is_known_provider(scope):
        raise ValueError("unknown_provider")
    return scope


def _source_within_roots(provider: str, payload: dict, allowed_roots) -> bool:
    return source_path_within_allowed_roots(
        provider,
        str(payload.get("source_path") or ""),
        allowed_roots=allowed_roots,
    )


def _select_pending_candidates(
    spool: RawArchiveSpool,
    pending_snapshot: list[Path],
    *,
    provider: str,
    allowed_roots,
    max_items: int,
) -> list[Path]:
    limit = max(0, max_items)
    if not provider:
        return pending_snapshot[:limit]
    selected: list[Path] = []
    if limit < 1:
        return selected
    for pending_path in pending_snapshot:
        try:
            payload = spool.read_payload(pending_path)
        except (OSError, ValueError):
            continue
        if str(payload.get("provider") or "") != provider:
            continue
        if not _source_within_roots(provider, payload, allowed_roots):
            continue
        selected.append(pending_path)
        if len(selected) >= limit:
            break
    return selected


def drain_raw_archive_spool_once(
    *,
    spool: RawArchiveSpool,
    client: RawArchiveIngressClient | None = None,
    credential_store: RawCredentialStore | None = None,
    base_url: str = "",
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    allowed_roots: list[Path | str] | None = None,
    max_items: int = 5,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    max_bytes: int = DEFAULT_MAX_BYTES,
    stale_processing_seconds: float = 0.0,
    provider: str = "",
) -> dict:
    provider = _validated_provider_scope(provider)
    store = credential_store or RawCredentialStore()
    credential = store.load()
    token = credential.token if credential is not None and not credential.revoked else ""
    credential_machine_id = (
        str(credential.machine_id or "") if credential is not None and not credential.revoked else ""
    )
    report: dict = {
        "schema_version": RAW_DRAIN_SCHEMA_VERSION,
        "status": "idle",
        "attempted": 0,
        "acked": 0,
        "retry_pending": 0,
        "quarantined": 0,
        "oversized": 0,
        "recovered_processing_count": 0,
        "stale_count": 0,
        "items": [],
    }
    if not token:
        report["status"] = "retry_pending"
        report["last_error_class"] = "credential_missing"
        report["depth_counts"] = spool.depth_counts()
        return report
    ingress = client or RawArchiveIngressClient(
        base_url=base_url, token=token, timeout_seconds=timeout_seconds
    )
    with spool.acquire_lock() as acquired:
        if not acquired:
            report["status"] = "already_running"
            report["lock_stale"] = spool.lock_is_stale()
            report["depth_counts"] = spool.depth_counts()
            return report
        report["recovered_processing_count"] = spool.recover_processing(
            stale_seconds=stale_processing_seconds
        )
        report["stale_count"] = spool.write_stale_warning()
        # Snapshot the pending queue first: a requeued retry must not be
        # claimed again within the same tick.
        pending_snapshot = _select_pending_candidates(
            spool,
            spool.files("pending"),
            provider=provider,
            allowed_roots=allowed_roots,
            max_items=max_items,
        )
        for pending_path in pending_snapshot:
            if not pending_path.exists():
                continue
            claimed = spool.claim(pending_path)
            report["attempted"] += 1
            outcome = _process_one(
                spool,
                claimed,
                ingress=ingress,
                allowed_roots=allowed_roots,
                max_attempts=max_attempts,
                max_bytes=max_bytes,
                credential_machine_id=credential_machine_id,
            )
            report["items"].append(outcome)
            bucket = outcome["outcome_class"]
            if bucket == "acked":
                report["acked"] += 1
            elif bucket == "retry_pending":
                report["retry_pending"] += 1
            elif bucket == "quarantined":
                report["quarantined"] += 1
            elif bucket == "oversized":
                report["oversized"] += 1
        report["depth_counts"] = spool.depth_counts()
    if report["attempted"] == 0:
        report["status"] = "idle"
    elif report["retry_pending"]:
        report["status"] = "retry_pending"
    elif report["quarantined"]:
        report["status"] = "quarantined"
    elif report["oversized"]:
        report["status"] = "oversized"
    else:
        report["status"] = "acked"
    return report


def _process_one(
    spool: RawArchiveSpool,
    claimed: Path,
    *,
    ingress: RawArchiveIngressClient,
    allowed_roots,
    max_attempts: int,
    max_bytes: int,
    credential_machine_id: str,
) -> dict:
    try:
        payload = spool.read_payload(claimed)
    except (OSError, ValueError):
        spool.quarantine_with_failure(
            claimed,
            {"attempts": 0, "last_error_class": "invalid_spool_entry", "last_http_status": None},
        )
        spool.notify(reason="invalid_spool_entry")
        return _item("", "", "quarantined", "invalid_spool_entry", None)
    locator_hash = str(payload.get("source_locator_hash") or "")
    attempts = _attempts(payload)

    def quota(requeue_payload: dict, reason: str, http_status) -> dict:
        """Shared retry/quarantine accounting for retryable failures."""
        new_attempts = attempts + 1
        failure = {
            "attempts": new_attempts,
            "last_error_class": reason,
            "last_http_status": http_status,
            "last_content_sha256": requeue_payload.get("_content_sha256", payload.get("last_content_sha256", "")),
            "last_content_size": requeue_payload.get("_content_size", payload.get("last_content_size")),
        }
        failure = {k: v for k, v in failure.items() if not k.startswith("_")}
        if new_attempts >= max_attempts:
            spool.quarantine_with_failure(claimed, failure)
            spool.notify(
                reason=reason,
                source_locator_hash=locator_hash,
                content_sha256=str(failure.get("last_content_sha256") or ""),
                http_status=http_status if isinstance(http_status, int) else None,
            )
            _log_outcome("quarantined", locator_hash=locator_hash,
                         content_sha256=str(failure.get("last_content_sha256") or ""),
                         reason=reason, attempts=new_attempts)
            return _item(locator_hash, str(failure.get("last_content_sha256") or ""), "quarantined", reason, http_status)
        spool.requeue_with_failure(claimed, failure)
        _log_outcome("retry_pending", locator_hash=locator_hash,
                     content_sha256=str(failure.get("last_content_sha256") or ""),
                     reason=reason, attempts=new_attempts)
        return _item(locator_hash, str(failure.get("last_content_sha256") or ""), "retry_pending", reason, http_status)

    provider = str(payload.get("provider") or "")
    source_path = str(payload.get("source_path") or "")
    if not source_path or not provider:
        spool.quarantine_with_failure(
            claimed,
            {"attempts": attempts, "last_error_class": "invalid_spool_entry", "last_http_status": None},
        )
        spool.notify(reason="invalid_spool_entry", source_locator_hash=locator_hash)
        return _item(locator_hash, "", "quarantined", "invalid_spool_entry", None)

    if str(payload.get("machine_id") or "") != credential_machine_id:
        reason = "machine_id_credential_mismatch"
        spool.quarantine_with_failure(
            claimed,
            {"attempts": attempts, "last_error_class": reason, "last_http_status": None},
        )
        spool.notify(reason=reason, source_locator_hash=locator_hash)
        _log_outcome(
            "quarantined",
            locator_hash=locator_hash,
            content_sha256="",
            reason=reason,
            attempts=attempts,
        )
        return _item(locator_hash, "", "quarantined", reason, None)

    try:
        resolved = validate_source_path(provider, source_path, allowed_roots=allowed_roots)
    except RawSourceRejected as exc:
        reason = safe_error_token(str(exc), "source_policy_blocked")
        spool.quarantine_with_failure(
            claimed,
            {"attempts": attempts, "last_error_class": reason, "last_http_status": None},
        )
        spool.notify(reason=reason, source_locator_hash=locator_hash)
        _log_outcome("quarantined", locator_hash=locator_hash, content_sha256="", reason=reason, attempts=attempts)
        return _item(locator_hash, "", "quarantined", reason, None)
    except ValueError:
        reason = "source_unproven"
        spool.quarantine_with_failure(
            claimed,
            {"attempts": attempts, "last_error_class": reason, "last_http_status": None},
        )
        spool.notify(reason=reason, source_locator_hash=locator_hash)
        return _item(locator_hash, "", "quarantined", reason, None)

    if locator_hash and sha256_hex(str(resolved).encode("utf-8")) != locator_hash:
        return quota(payload, "hash_mismatch", None)
    try:
        adapter = raw_adapter_for(provider)
    except ValueError:
        reason = "source_unproven"
        spool.quarantine_with_failure(
            claimed,
            {"attempts": attempts, "last_error_class": reason, "last_http_status": None},
        )
        spool.notify(reason=reason, source_locator_hash=locator_hash)
        return _item(locator_hash, "", "quarantined", reason, None)
    if isinstance(adapter, FileRawSourceAdapter):
        if not resolved.is_file():
            return quota(payload, "source_missing", None)
        try:
            declared_size = resolved.stat().st_size
        except OSError:
            return quota(payload, "source_missing", None)
        if declared_size > max_bytes:
            return _quarantine_oversized(
                spool, claimed, locator_hash=locator_hash, content_sha256="",
                size=declared_size, attempts=attempts,
            )
        snapshot = _snapshot_to_temp(spool, resolved)
        if snapshot is None:
            return quota(payload, "hash_mismatch", None)
    else:
        # SQLite store: extract one session's rows; the whole DB file is
        # never shipped, so its declared size is not the payload size.
        if not resolved.is_file():
            return quota(payload, "source_missing", None)
        try:
            extracted = adapter.read_raw_bytes(
                {
                    "provider": provider,
                    "session_id": str(
                        payload.get("session_id") or payload.get("sessionId") or payload.get("sessionID") or ""
                    ),
                    "source_path": Path(source_path) if provider == "devin" else resolved,
                    **({"resolved_source_path": resolved} if provider == "devin" else {}),
                }
            )
        except ValueError:
            return quota(payload, "source_unreadable", None)
        snapshot = _bytes_to_temp(spool, extracted)
    temp_path, content_sha256, size = snapshot
    enriched = dict(payload, _content_sha256=content_sha256, _content_size=size)
    try:
        if size > max_bytes:
            return _quarantine_oversized(
                spool, claimed, locator_hash=locator_hash, content_sha256=content_sha256,
                size=size, attempts=attempts,
            )
        session_header = str(payload.get("session_id_hash") or "")
        if not session_header:
            raw_session = str(payload.get("session_id") or "")
            session_header = sha256_hex(f"{provider}\0{raw_session}".encode("utf-8")) if raw_session else ""
        # SQLite stores are shared by many sessions: bind X-Session-Id
        # (already the session hash) into X-Source-Id so the worker's
        # intent/snapshot identity is per-session, not per-DB-file.
        # Legacy spool entries without a session hash keep locator_hash.
        source_id_header = locator_hash
        if (
            locator_hash
            and session_header
            and not isinstance(adapter, FileRawSourceAdapter)
        ):
            source_id_header = composite_sqlite_source_id(locator_hash, session_header)
        with open(temp_path, "rb") as stream:
            try:
                status, error_token = ingress.enqueue_stream(
                    stream,
                    size=size,
                    content_sha256=content_sha256,
                    provider=provider,
                    machine_id=str(payload.get("machine_id") or ""),
                    session_id_header=session_header,
                    source_id=source_id_header,
                    observed_at=str(payload.get("observed_at") or utc_now_iso()),
                )
            except RawArchiveUnreachable:
                return quota(enriched, "ingress_unreachable", None)
            except TimeoutError:
                return quota(enriched, "ingress_timeout", None)
    finally:
        Path(temp_path).unlink(missing_ok=True)

    if status in {200, 201}:
        payload.update(
            {
                "last_content_sha256": content_sha256,
                "content_sha256": content_sha256,
                "last_content_size": size,
                "committed_http_status": status,
                "acknowledged_at": utc_now_iso(),
            }
        )
        payload.pop("last_error_class", None)
        payload.pop("last_http_status", None)
        spool.update(claimed, payload)
        spool.ack(claimed)
        _log_outcome("acked", locator_hash=locator_hash, content_sha256=content_sha256,
                     reason=f"http_{status}", attempts=attempts)
        return _item(locator_hash, content_sha256, "acked", f"http_{status}", status)
    if status == 413:
        return _quarantine_oversized(
            spool, claimed, locator_hash=locator_hash, content_sha256=content_sha256,
            size=size, attempts=attempts,
        )
    if status == 400 and error_token == "hash_mismatch":
        return quota(enriched, "hash_mismatch", status)
    if status in RETRYABLE_HTTP_STATUSES or 500 <= status < 600 or status in {401}:
        return quota(enriched, f"http_{status}", status)
    # 403 and all other 4xx are permanent per contract.
    reason = f"http_{status}"
    failure = {
        "attempts": attempts + 1,
        "last_error_class": reason,
        "last_http_status": status,
        "last_content_sha256": content_sha256,
        "last_content_size": size,
    }
    spool.quarantine_with_failure(claimed, failure)
    spool.notify(reason=reason, source_locator_hash=locator_hash,
                 content_sha256=content_sha256, http_status=status)
    _log_outcome("quarantined", locator_hash=locator_hash, content_sha256=content_sha256,
                 reason=reason, attempts=attempts + 1)
    return _item(locator_hash, content_sha256, "quarantined", reason, status)


def _attempts(payload: dict) -> int:
    try:
        return max(0, int(payload.get("attempts") or 0))
    except (TypeError, ValueError):
        return 0


def _size_bucket(size) -> str:
    """Coarse size class for oversized reports.

    Exact byte counts stay in the private spool payload; notifications,
    result items, and quarantine listings expose only this bucket.
    """
    try:
        n = int(size)
    except (TypeError, ValueError):
        return "unknown"
    if n < 0:
        return "unknown"
    if n < 1024 * 1024:
        return "lt_1mib"
    if n < 16 * 1024 * 1024:
        return "from_1mib_to_16mib"
    if n < 64 * 1024 * 1024:
        return "from_16mib_to_64mib"
    if n < 256 * 1024 * 1024:
        return "from_64mib_to_256mib"
    if n < 1024 * 1024 * 1024:
        return "from_256mib_to_1gib"
    return "over_1gib"


def _item(locator_hash: str, content_sha256: str, outcome_class: str, reason: str, http_status, *, size_bucket: str | None = None) -> dict:
    item = {
        "source_locator_hash": locator_hash,
        "content_sha256": content_sha256,
        "outcome": outcome_class,
        "outcome_class": outcome_class,
        "reason": safe_error_token(reason, "unknown"),
        "http_status": http_status,
    }
    if size_bucket is not None:
        item["size_bucket"] = size_bucket
    return item


def _quarantine_oversized(
    spool: RawArchiveSpool,
    claimed: Path,
    *,
    locator_hash: str,
    content_sha256: str,
    size: int,
    attempts: int,
) -> dict:
    """Explicitly quarantine an over-limit entry so later drains skip it.

    Used for both the local pre-send gate and a server 413. The outcome
    class stays ``oversized`` for report accounting; the spool entry lands
    in ``quarantine/`` (listable/requeueable via the raw quarantine CLI).
    """
    bucket = _size_bucket(size)
    spool.quarantine_with_failure(
        claimed,
        {
            "attempts": attempts,
            "last_error_class": "payload_too_large",
            "last_http_status": 413,
            "last_content_sha256": content_sha256,
            "last_content_size": size,
            "size_bucket": bucket,
        },
    )
    spool.notify(
        reason="payload_too_large",
        source_locator_hash=locator_hash,
        content_sha256=content_sha256,
        http_status=413,
        size_bucket=bucket,
    )
    _log_outcome("oversized", locator_hash=locator_hash, content_sha256=content_sha256,
                 reason="payload_too_large", attempts=attempts)
    return _item(locator_hash, content_sha256, "oversized", "payload_too_large", 413, size_bucket=bucket)


def _snapshot_to_temp(spool: RawArchiveSpool, resolved: Path) -> tuple[Path, str, int] | None:
    """Hash+size+snapshot in one pass over a stable fd; None if file changed."""
    try:
        fd = os.open(resolved, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError:
        return None
    temp_path: Path | None = None
    try:
        before = os.fstat(fd)
        digest = hashlib.sha256()
        size = 0
        tmp_fd, tmp_name = tempfile.mkstemp(prefix=".raw-snapshot-", dir=spool.root / "processing")
        temp_path = Path(tmp_name)
        os.fchmod(tmp_fd, 0o600)
        with os.fdopen(tmp_fd, "wb") as out:
            while True:
                chunk = os.read(fd, _CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
                size += len(chunk)
                out.write(chunk)
        after = os.fstat(fd)
        identity = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns)  # noqa: E731
        if identity(before) != identity(after) or size != after.st_size:
            temp_path.unlink(missing_ok=True)
            return None
        return temp_path, digest.hexdigest(), size
    except OSError:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        return None
    finally:
        os.close(fd)


def _bytes_to_temp(spool: RawArchiveSpool, data: bytes) -> tuple[Path, str, int]:
    """Write extracted bytes to a 0600 snapshot temp; hash is over *data*."""
    tmp_fd, tmp_name = tempfile.mkstemp(prefix=".raw-snapshot-", dir=spool.root / "processing")
    temp_path = Path(tmp_name)
    os.fchmod(tmp_fd, 0o600)
    with os.fdopen(tmp_fd, "wb") as out:
        out.write(data)
    return temp_path, hashlib.sha256(data).hexdigest(), len(data)
