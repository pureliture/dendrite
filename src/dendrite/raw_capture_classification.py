"""Privacy-preserving capture rejection classification.

The classifier consumes only fixed-shape metadata: hook/event tokens, boolean
persistence signals, process-origin tokens, and already-hashed identities. It
never surfaces raw paths, raw session ids, prompts, transcript bodies, or
process command lines.
"""
from __future__ import annotations

import hashlib
import os
import re
import subprocess
from pathlib import Path

from .providers.locators import _PROVIDER_SESSION_LOCATOR_KEYS, GENERIC_SESSION_LOCATOR_KEYS

CLASSIFICATION_NOISE_CONFIRMED = "noise_confirmed"
CLASSIFICATION_LOSS_SUSPECTED = "loss_suspected"
CLASSIFICATION_UNCLASSIFIED = "unclassified"
CLASSIFICATION_RECOVERED = "recovered_capture"

CAPTURE_CLASSIFICATIONS = frozenset(
    {
        CLASSIFICATION_NOISE_CONFIRMED,
        CLASSIFICATION_LOSS_SUSPECTED,
        CLASSIFICATION_UNCLASSIFIED,
    }
)

REASON_INSUFFICIENT_POSITIVE_EVIDENCE = "insufficient_positive_evidence"
REASON_EXISTING_SOURCE_NOT_CAPTURED = "existing_source_not_captured"
REASON_OMP_IN_MEMORY_SESSION = "omp_in_memory_session"
REASON_OMP_ZERO_TURN_NO_FILE = "omp_zero_turn_no_file"
REASON_OMP_SUBAGENT_NO_FILE = "omp_subagent_no_file"
REASON_MISROUTED_IMPORTED_HOOK = "misrouted_imported_hook"
REASON_CLAUDE_NONPERSISTENT = "claude_nonpersistent"
REASON_CLAUDE_ZERO_TURN_PRINT = "claude_zero_turn_print"
REASON_DEVIN_LEGACY_CONFIG_ROOT = "devin_legacy_config_root"
REASON_OPENCODE_LEGACY_CONFIG_ROOT = "opencode_legacy_config_root"

#: Root class tokens for ``allowed_root_classes``. Only exact canonical
#: matches against well-known fixed locations are named; every other path
#: collapses to ``other_root`` so no private path shape is ever recorded.
DEVIN_LEGACY_CONFIG_ROOT_CLASS = "devin_legacy_config_root"
OPENCODE_LEGACY_CONFIG_ROOT_CLASS = "opencode_legacy_config_root"
OTHER_ROOT_CLASS = "other_root"
ROOT_CLASSES = frozenset({DEVIN_LEGACY_CONFIG_ROOT_CLASS, OPENCODE_LEGACY_CONFIG_ROOT_CLASS, OTHER_ROOT_CLASS})

# Exact legacy config directories that transitional misconfigurations pinned
# as the only allowed root, keyed by the home-relative path. Everything else
# collapses to ``other_root``; no path content ever leaves this dimension.
_LEGACY_CONFIG_ROOT_DIRS = {
    ".devin": DEVIN_LEGACY_CONFIG_ROOT_CLASS,
    ".config/opencode": OPENCODE_LEGACY_CONFIG_ROOT_CLASS,
}
MAX_ROOT_CLASSES = 8

_AGENT_KINDS = frozenset({"main", "sub"})
_INVOCATION_MODES = frozenset({"tui", "rpc", "json", "print", "headless", "cli"})
_SESSION_PERSISTENCE_VALUES = frozenset({"durable", "in_memory", "disabled"})
_PROVIDER_RUNTIME_VALUES = frozenset(
    {
        "omp",
        "claude",
        "devin_acp",
        "hermes",
        "opencode",
        "codex",
        "gemini",
        "antigravity",
        "grok",
    }
)

_TOKEN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_DISCRIMINATOR_STRING_KEYS = frozenset(
    {
        "hook_event_name",
        "agent_kind",
        "invocation_mode",
        "session_persistence",
        "locator_state",
        "provider_runtime",
        "capture_classification",
        "capture_classification_reason",
    }
)
_DISCRIMINATOR_BOOLEAN_KEYS = frozenset({"session_file_exists_at_emit", "zero_turn", "terminal"})
DISCRIMINATOR_KEYS = frozenset(
    set(_DISCRIMINATOR_STRING_KEYS)
    | set(_DISCRIMINATOR_BOOLEAN_KEYS)
    | {"session_id_hash", "source_locator_hash", "allowed_root_classes"}
)


def _token(value: object, fallback: str = "unknown") -> str:
    text = str(value or "")
    return text if _TOKEN.fullmatch(text) else fallback


def canonical_hook_event(value: object) -> str:
    text = str(value or "").strip()
    if not text:
        return "unknown"
    token = re.sub(r"[^A-Za-z0-9]+", "_", text).strip("_").lower()
    return _token(token)


def _choice(value: object, allowed: frozenset[str]) -> str:
    text = str(value or "").strip().lower()
    return text if text in allowed else "unknown"


def bool_or_none(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.strip().lower()
        if text == "true":
            return True
        if text == "false":
            return False
    return None


def runtime_from_comm(comm: str) -> str:
    """Map an executable name to a runtime-origin token; never returns the name."""
    basename = Path(str(comm or "").strip()).name.lower()
    name = re.sub(r"[^a-z0-9]+", "-", basename).strip("-")
    if name in {"omp", "pi"} or name.startswith("omp-"):
        return "omp"
    if name == "devin" or name.startswith("devin-"):
        return "devin_acp"
    if name == "claude" or name.startswith("claude-"):
        return "claude"
    if name in {"hermes", "opencode", "codex", "gemini", "antigravity", "grok"}:
        return name
    return ""


def detect_provider_runtime(*, max_depth: int = 8) -> str:
    """Best-effort positive runtime-origin detection from process ancestry.

    Only executable names are inspected. Command-line arguments are never
    captured because they may contain prompts, paths, or secrets. Failure or an
    unknown ancestor yields ``unknown`` rather than a negative inference.
    """
    pid = os.getppid()
    for _ in range(max(1, int(max_depth))):
        if pid <= 1:
            break
        try:
            completed = subprocess.run(
                ["/bin/ps", "-p", str(pid), "-o", "ppid=", "-o", "comm="],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=1.0,
            )
        except (OSError, subprocess.TimeoutExpired):
            break
        if completed.returncode != 0:
            break
        line = completed.stdout.decode("utf-8", errors="replace").strip()
        if not line:
            break
        parts = line.split(None, 1)
        if len(parts) != 2:
            break
        try:
            parent_pid = int(parts[0])
        except ValueError:
            break
        runtime = runtime_from_comm(parts[1])
        if runtime:
            return runtime
        if parent_pid <= 1 or parent_pid == pid:
            break
        pid = parent_pid
    return "unknown"


def normalize_provider_runtime(value: object) -> str:
    return _choice(value, _PROVIDER_RUNTIME_VALUES)


def normalize_agent_kind(value: object) -> str:
    return _choice(value, _AGENT_KINDS)


def normalize_invocation_mode(value: object) -> str:
    return _choice(value, _INVOCATION_MODES)


def normalize_session_persistence(value: object) -> str:
    return _choice(value, _SESSION_PERSISTENCE_VALUES)


def _canonical_root_token_path(root: object) -> Path | None:
    """Canonicalize a root exactly as capture validation does (expanduser,
    then absolutize against cwd); None when the value is not path-shaped."""
    try:
        raw = Path(str(root or "")).expanduser()
    except (OSError, RuntimeError, ValueError):
        return None
    if not str(raw).strip():
        return None
    if raw.is_absolute():
        return raw
    try:
        return Path.cwd() / raw
    except (OSError, RuntimeError, ValueError):
        return None


def classify_allowed_root(root: object) -> str:
    """Fixed class token for one allowed root; never any path content.

    Only the exact legacy devin config directory is named positively — it is
    the transitional misconfiguration this witness dimension exists to
    expose. Every other location, well-known or not, is ``other_root``.
    """
    canonical = _canonical_root_token_path(root)
    if canonical is None:
        return OTHER_ROOT_CLASS
    for relative, token in _LEGACY_CONFIG_ROOT_DIRS.items():
        try:
            legacy = Path.home() / relative
        except (OSError, RuntimeError, ValueError):
            continue
        if canonical == legacy:
            return token
    return OTHER_ROOT_CLASS


def allowed_root_classes(roots) -> list[str]:
    """Sorted unique class tokens for the effective allowed-root set."""
    return sorted({classify_allowed_root(root) for root in (roots or ())})


def effective_allowed_roots(provider: str, roots) -> list:
    """Mirror capture validation: explicit roots, else the registry default."""
    explicit = list(roots or ())
    if explicit:
        return explicit
    try:
        from .providers.registry import get_registry

        entry = get_registry().get(provider)
        if entry is None or entry.allowed_roots is None:
            return []
        return list(entry.allowed_roots())
    except Exception:  # noqa: BLE001 - observability must never raise
        return []


def sanitize_capture_context(context: dict) -> dict:
    """Reduce a context mapping to the fixed witness discriminator shape."""
    if not isinstance(context, dict):
        return {}
    sanitized = {}
    for key in sorted(DISCRIMINATOR_KEYS & set(context)):
        value = context.get(key)
        if key in _DISCRIMINATOR_BOOLEAN_KEYS:
            if isinstance(value, bool) or value is None:
                sanitized[key] = value
        elif key in {"session_id_hash", "source_locator_hash"}:
            text = str(value or "")
            if re.fullmatch(r"[0-9a-f]{64}", text):
                sanitized[key] = text
        elif key in _DISCRIMINATOR_STRING_KEYS:
            token = _token(value)
            if token != "unknown" or str(value or "") == "unknown":
                sanitized[key] = token
        elif key == "allowed_root_classes":
            if isinstance(value, list):
                classes = sorted(
                    {item for item in value if isinstance(item, str) and _TOKEN.fullmatch(item)}
                )
                sanitized[key] = classes[:MAX_ROOT_CLASSES]
    return sanitized


def _locator_keys(provider: str) -> tuple[str, ...]:
    keys = _PROVIDER_SESSION_LOCATOR_KEYS.get(provider, GENERIC_SESSION_LOCATOR_KEYS)
    return ("source_path", *keys)


def locator_state(provider: str, payload: dict, *, source_path: str = "") -> str:
    if str(source_path or "").strip():
        return "present"
    seen = False
    for key in _locator_keys(provider):
        if key not in payload:
            continue
        seen = True
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return "present"
    return "empty" if seen else "absent"


def first_locator_value(provider: str, payload: dict, *, source_path: str = "") -> str:
    if str(source_path or "").strip():
        return str(source_path)
    for key in _locator_keys(provider):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return ""


def source_locator_hash(locator: str) -> str:
    text = str(locator or "").strip()
    if not text:
        return ""
    try:
        path = Path(text).expanduser()
        try:
            normalized = str(path.resolve())
        except (OSError, RuntimeError, ValueError):
            normalized = str(path)
    except (OSError, RuntimeError, ValueError):
        normalized = text
    return hashlib.sha256(normalized.encode("utf-8", "surrogatepass")).hexdigest()


def session_id_hash(provider: str, session_id: str) -> str:
    session = str(session_id or "")
    if not session.strip() or len(session) > 256 or any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in session):
        return ""
    return hashlib.sha256(f"{provider}\0{session}".encode("utf-8", "surrogatepass")).hexdigest()


def _path_is_file_non_symlink(locator: str) -> bool | None:
    text = str(locator or "").strip()
    if not text:
        return None
    try:
        path = Path(text).expanduser()
        return bool(path.is_file() and not path.is_symlink())
    except (OSError, RuntimeError, ValueError):
        return None


def classify_capture_rejection(context: dict) -> tuple[str, str]:
    """Classify one rejection using positive evidence only.

    Missing evidence is never proof of noise. A concrete existing source is
    the only direct loss signal; runtime/persistence/zero-turn metadata must
    positively establish that no durable transcript contract existed before a
    rejection can be noise-confirmed.
    """
    provider = str(context.get("provider") or "")
    exists = context.get("session_file_exists_at_emit")
    persistence = str(context.get("session_persistence") or "unknown")
    zero_turn = context.get("zero_turn")
    locator = str(context.get("locator_state") or "unknown")
    agent_kind = str(context.get("agent_kind") or "unknown")
    runtime = str(context.get("provider_runtime") or "unknown")
    mode = str(context.get("invocation_mode") or "unknown")
    error_class = str(context.get("error_class") or "")

    legacy_root_patterns = {
        "devin": (DEVIN_LEGACY_CONFIG_ROOT_CLASS, REASON_DEVIN_LEGACY_CONFIG_ROOT),
        "opencode": (OPENCODE_LEGACY_CONFIG_ROOT_CLASS, REASON_OPENCODE_LEGACY_CONFIG_ROOT),
    }
    if provider in legacy_root_patterns and error_class == "source_outside_allowed_root":
        # Transitional misconfiguration positive evidence: the hook was fired
        # by a pre-fix process whose cached config still pins the legacy
        # config directory as the only allowed root, while the trusted store
        # lives in the XDG location. The rejection is fully explained by the
        # root mismatch; the transcript is cumulative in the durable store
        # and any later correctly configured hook for the same session
        # captures it. Exactness matters: a root set with anything beyond
        # the legacy directory — or a missing root dimension — stays
        # fail-closed below.
        expected, reason = legacy_root_patterns[provider]
        classes = context.get("allowed_root_classes")
        if (
            isinstance(classes, list)
            and classes
            and sorted(set(classes)) == [expected]
        ):
            return CLASSIFICATION_NOISE_CONFIRMED, reason

    if exists is True:
        return CLASSIFICATION_LOSS_SUSPECTED, REASON_EXISTING_SOURCE_NOT_CAPTURED

    if provider == "omp":
        if persistence in {"in_memory", "disabled"}:
            return CLASSIFICATION_NOISE_CONFIRMED, REASON_OMP_IN_MEMORY_SESSION
        if zero_turn is True and exists is False:
            return CLASSIFICATION_NOISE_CONFIRMED, REASON_OMP_ZERO_TURN_NO_FILE
        if agent_kind == "sub" and locator == "empty":
            return CLASSIFICATION_NOISE_CONFIRMED, REASON_OMP_SUBAGENT_NO_FILE

    if provider == "claude":
        if runtime == "devin_acp":
            return CLASSIFICATION_NOISE_CONFIRMED, REASON_MISROUTED_IMPORTED_HOOK
        if persistence in {"in_memory", "disabled"}:
            return CLASSIFICATION_NOISE_CONFIRMED, REASON_CLAUDE_NONPERSISTENT
        if mode in {"print", "headless"} and zero_turn is True and exists is False:
            return CLASSIFICATION_NOISE_CONFIRMED, REASON_CLAUDE_ZERO_TURN_PRINT

    return CLASSIFICATION_UNCLASSIFIED, REASON_INSUFFICIENT_POSITIVE_EVIDENCE


def build_rejection_observability(
    provider: str,
    payload: dict,
    *,
    source_path: str = "",
    session_id: str = "",
    provider_runtime: str = "",
    detect_runtime: bool = False,
    error_class: str = "",
    allowed_roots=(),
) -> dict:
    """Build a sanitized v2 rejection context from hook/payload metadata."""
    payload = payload if isinstance(payload, dict) else {}
    provider_token = str(provider or payload.get("provider") or "")
    locator = first_locator_value(provider_token, payload, source_path=source_path)
    runtime = normalize_provider_runtime(provider_runtime or payload.get("provider_runtime"))
    if runtime == "unknown" and detect_runtime:
        runtime = detect_provider_runtime()

    payload_exists = bool_or_none(payload.get("session_file_exists_at_emit"))
    path_exists = _path_is_file_non_symlink(locator)
    if payload_exists is True or path_exists is True:
        exists = True
    elif payload_exists is False or path_exists is False:
        exists = False
    else:
        exists = None

    persistence = normalize_session_persistence(payload.get("session_persistence"))
    if persistence == "unknown" and exists is True:
        persistence = "durable"

    context = {
        "provider": provider_token,
        "hook_event_name": canonical_hook_event(payload.get("hook_event_name") or payload.get("hookEventName")),
        "agent_kind": normalize_agent_kind(payload.get("agent_kind")),
        "invocation_mode": normalize_invocation_mode(payload.get("invocation_mode")),
        "session_persistence": persistence,
        "locator_state": locator_state(provider_token, payload, source_path=locator),
        "session_file_exists_at_emit": exists,
        "zero_turn": bool_or_none(payload.get("zero_turn")),
        "terminal": bool_or_none(payload.get("terminal")),
        "provider_runtime": runtime,
        "session_id_hash": session_id_hash(provider_token, session_id or str(payload.get("session_id") or payload.get("sessionId") or payload.get("sessionID") or "")),
        "source_locator_hash": source_locator_hash(locator),
        "error_class": str(error_class or ""),
        "allowed_root_classes": allowed_root_classes(effective_allowed_roots(provider_token, allowed_roots)),
    }
    classification, reason = classify_capture_rejection(context)
    context["capture_classification"] = classification
    context["capture_classification_reason"] = reason
    context.pop("provider", None)
    context.pop("error_class", None)
    return sanitize_capture_context(context)
