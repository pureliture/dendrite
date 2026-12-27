import re
from contextlib import contextmanager
from contextvars import ContextVar


_REDACTION_PROGRESS_CALLBACK = ContextVar("dendrite_redaction_progress_callback", default=None)


@contextmanager
def redact_progress_events(callback):
    token = _REDACTION_PROGRESS_CALLBACK.set(callback)
    try:
        yield
    finally:
        _REDACTION_PROGRESS_CALLBACK.reset(token)


def _redaction_progress() -> None:
    callback = _REDACTION_PROGRESS_CALLBACK.get()
    if callback is not None:
        callback()


PRIVATE_PATH_RE = re.compile(r"/Users/[^ \n\t'\"]+/\.[^/ \n\t'\"]+/private/[^ \n\t'\"]+")
PROVIDER_TRANSCRIPT_PATH_RE = re.compile(r"/Users/[^ \n\t'\"]+/\.(claude|gemini|codex)/[^ \n\t'\"]+", re.IGNORECASE)
AGENT_KNOWLEDGE_RUNTIME_PATH_RE = re.compile(r"/Users/[^ \n\t'\"]+/.open" + "claw/agent-knowledge/[^ \n\t'\"]+")
LOCAL_USER_PATH_RE = re.compile(r"/Users/[^\s]+", re.IGNORECASE)
LOCAL_HOME_PATH_RE = re.compile(r"~/[^\s]+", re.IGNORECASE)
LOCAL_PRIVATE_PATH_RE = re.compile(r"/private/[^\s]+", re.IGNORECASE)
LOCAL_VOLUMES_PATH_RE = re.compile(r"/Volumes/[^\s]+", re.IGNORECASE)
PRIVATE_LOCATOR_SENTINEL_RE = re.compile(
    r"(?:<private-[^>]*(?:path|locator|source)[^>]*>|\[private-[^\]]*(?:path|locator|source)[^\]]*\])",
    re.IGNORECASE,
)
PRIVATE_LOCATOR_TERM_RE = re.compile(r"\bprivate_locator\b", re.IGNORECASE)

DEFAULT_V1_PRIVATE_PATH_PATTERNS = (PRIVATE_PATH_RE,)
DEFAULT_PRIVATE_PATH_PATTERNS = (
    PRIVATE_PATH_RE,
    PROVIDER_TRANSCRIPT_PATH_RE,
    AGENT_KNOWLEDGE_RUNTIME_PATH_RE,
    PRIVATE_LOCATOR_SENTINEL_RE,
)
RAW_TRANSCRIPT_TERM_RE = re.compile(r"\braw[_-]?transcript[A-Za-z0-9_-]*\b", re.IGNORECASE)
DATASET_IDS_TERM_RE = re.compile(r"\bdataset_ids\b|\bdatasetId\b", re.IGNORECASE)
DATASET_ID_TERM_RE = re.compile(r"\bdataset_id\b", re.IGNORECASE)
DOCUMENT_IDS_TERM_RE = re.compile(r"\bdocument_ids\b|\bdocumentId\b", re.IGNORECASE)
DOCUMENT_ID_TERM_RE = re.compile(r"\bdocument_id\b", re.IGNORECASE)
AUTHORIZATION_TERM_RE = re.compile(r"\bAuthorization\b", re.IGNORECASE)
API_KEY_TERM_RE = re.compile(r"\bapi[_-]?key[A-Za-z0-9_-]*\b|\bapiKey[A-Za-z0-9_-]*\b", re.IGNORECASE)
ACCESS_TOKEN_TERM_RE = re.compile(r"\baccess[_-]?token[A-Za-z0-9_-]*\b|\btoken\b", re.IGNORECASE)
# Transcripts are JSONL, so a quoted secret is often JSON-escaped (``\\"``)
# once or more. Opening/closing quotes may carry any number of backslashes,
# and a quoted key (``"OPENAI_API_KEY": ...``) may sit before the separator.
_SECRET_KEY_SEPARATOR = r"""(?P<key_quote>\\*["'])?\s*(?P<sep>[:=])\s*"""
# A double-quoted value opened with N backslashes closes on the next quote with
# exactly N backslashes; escapes at that nesting level (an escaped backslash,
# an escaped quote, ``\n``) are consumed as single units.
_SHELL_SINGLE_QUOTED = r"'[^'\n]*'"
_ESCAPED_SINGLE_QUOTED = r"'(?:[^'\\\n]|\\[^\n])*+'"
_SECRET_VALUE = (
    r"(?P<value>"
    r'(?P<dq>\\*)"'
    r'(?:[^"\\\n]|(?P=dq)\\(?P=dq)\\|(?P=dq)\\(?P=dq)"|(?P=dq)\\[^\\"\n])*+'
    r'(?P=dq)"'
    r"|{single_quoted}"
    # A bare value ends at whitespace, a delimiter or an escaped line break.
    r"""|\\*["']?(?:[^ \n\t,'"\\]|\\\\|\\(?![nrt"'\\]))+"""
    r")"
)
_UPPER_SECRET_KEY = r"\b(?:export\s+)?(?P<key>[A-Z0-9_]*(?:TOKEN|SECRET|API[_-]?KEY|PASSWORD|PASSWD)[A-Z0-9_]*)\b"
_LOWER_SECRET_KEY = r"\b(?P<key>[A-Za-z0-9_]*?(?:password|passwd|secret|token|api[_-]?key)[A-Za-z0-9_]*)\b"


def _secret_assignment_re(key: str, single_quoted: str) -> re.Pattern:
    value = _SECRET_VALUE.replace("{single_quoted}", single_quoted)
    return re.compile(key + _SECRET_KEY_SEPARATOR + value, re.IGNORECASE)


# Whether ``\'`` escapes a single quote depends on the source (shell vs dotenv,
# Python, JS), so both readings are matched and their redactions are merged.
SECRET_ASSIGNMENT_RE = _secret_assignment_re(_UPPER_SECRET_KEY, _SHELL_SINGLE_QUOTED)
SECRET_ASSIGNMENT_ESCAPED_RE = _secret_assignment_re(_UPPER_SECRET_KEY, _ESCAPED_SINGLE_QUOTED)
BEARER_RE = re.compile(r"Bearer\s+[A-Za-z0-9][A-Za-z0-9._-]{8,}", re.IGNORECASE)
PUBLIC_BEARER_RE = re.compile(r"\bBearer\b\s*[^\s]*", re.IGNORECASE)
BASIC_AUTH_RE = re.compile(r"Basic\s+[A-Za-z0-9+/=]{8,}", re.IGNORECASE)
COOKIE_HEADER_RE = re.compile(r"\b(Cookie|Set-Cookie)\b\s*[:=]\s*[^\n\r]+", re.IGNORECASE)
SERIALIZED_COOKIE_HEADER_RE = re.compile(
    r"([\"'](?:Cookie|Set-Cookie)[\"']\s*:\s*)([\"'])(.*?)(\2)",
    re.IGNORECASE,
)
AUTH_HEADER_RE = re.compile(
    r"\b(Authorization|X-Api-Key|Api-Key|Cookie|Set-Cookie)\b\s*[:=]\s*(Bearer\s+[^ \n\t,;]+|Basic\s+[^ \n\t,;]+|[^ \n\t,;]+)",
    re.IGNORECASE,
)
# ``<`` is excluded from both user-info slots so the redaction placeholder
# ``://<redacted:secret>@`` written by this module is not a credential URL.
CREDENTIAL_URL_RE = re.compile(r"://[^/\s:@<]+:[^@\s/<]+@")
LOWER_SECRET_ASSIGNMENT_RE = _secret_assignment_re(_LOWER_SECRET_KEY, _SHELL_SINGLE_QUOTED)
LOWER_SECRET_ASSIGNMENT_ESCAPED_RE = _secret_assignment_re(_LOWER_SECRET_KEY, _ESCAPED_SINGLE_QUOTED)
SPACED_SECRET_VALUE_RE = re.compile(
    r"\b[A-Za-z0-9_]*?(?:access[_-]?token|api[_-]?key|token|secret|password|passwd)[A-Za-z0-9_]*"
    r"""["'\\:=\s]{1,8}[A-Za-z0-9._/+\-]{20,}""",
    re.IGNORECASE,
)
# Well-known credential formats that are secret regardless of the key name.
# PEM body lines follow a real or JSON-escaped line break, never a plain space,
# so prose that follows a quoted BEGIN marker on the same line is kept.
_PEM_INDENT = r"(?:[ \t]|\\+t)*+"
_PEM_LINE_BREAK = rf"{_PEM_INDENT}(?:(?:\r?\n|\\+[rn]){_PEM_INDENT})++"
PRIVATE_KEY_BLOCK_RE = re.compile(
    r"-----BEGIN[A-Z0-9 ]*PRIVATE KEY-----"
    r"(?:[\s\S]{0,20000}?-----END[A-Z0-9 ]*PRIVATE KEY-----"
    rf"|(?:{_PEM_LINE_BREAK}[A-Za-z-]+: [^\n\\]*)*"
    rf"(?:{_PEM_LINE_BREAK}[A-Za-z0-9+/=]+)*)"
)
SECRET_TOKEN_FORMAT_RES = (
    re.compile(r"\bsk-[A-Za-z0-9_-]{20,}"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{30,}"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}"),
    re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"),
    re.compile(r"\bxox[abposr]-[A-Za-z0-9-]{10,}"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{35}"),
    re.compile(r"\beyJ[A-Za-z0-9_-]{5,}\.eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]*"),
)
_SECRET_TOKEN_FORMAT_MARKERS = (
    ("sk-",),
    ("ghp_", "gho_", "ghu_", "ghs_", "ghr_"),
    ("github_pat_",),
    ("AKIA", "ASIA"),
    ("xoxa-", "xoxb-", "xoxp-", "xoxo-", "xoxs-", "xoxr-"),
    ("AIza",),
    ("eyJ",),
)
_SECRET_ASSIGNMENT_LOCATOR_RE = re.compile(
    r"(?:token|secret|api[_-]?key|password|passwd)[a-z0-9_]*(?:\\*[\"'])?\s*[:=]"
)
_SPACED_SECRET_LOCATOR_RE = re.compile(
    r"(?:access[_-]?token|api[_-]?key|token|secret|password|passwd)[a-z0-9_]*"
    r"[\"'\\:=\s]{1,8}[a-z0-9._/+\-]{20,}"
)
_TOKEN_COUNT_VALUE_RE = re.compile(r"\d+")
_JSON_LITERAL_VALUES = frozenset({"null", "true", "false"})
# Closing brackets plus trailing punctuation, Markdown, CR or closing tags
# (``}`.``, ``}**``, ``]</code>``): structure after a JSON value, never secret text.
_JSON_CLOSE = r"[\]}]+(?:[`.;:!?)\]}>*_~\r]|</[A-Za-z][A-Za-z0-9-]*>)*"
# Start of a JSON object/array value (``"token_usage": {"input": 1}``), maybe
# closed (``"ids": []</code>``).
_JSON_CONTAINER_START_RE = re.compile(
    rf"[\[{{]+(?:true|false|null|-?\d[\d.eE+-]*)?(?:{_JSON_CLOSE})?"
)
_JSON_SCALAR_TAIL_RE = re.compile(rf"(?:{_JSON_CLOSE})?")


# ``{`` or ``,`` then whitespace, quotes or JSON-escaped line breaks up to a key.
_OBJECT_MEMBER_PREFIX_RE = re.compile(r"""[{,](?:[\s"']|\\[nrt]?)*\Z""")


def _redact_secret_assignment(match: re.Match) -> str:
    value = match.group("value")
    head, brace, rest = value.partition("}")
    # Closing braces end a value only for an object member (``{key: 1}``,
    # ``, "key": 1}``), not ``KEY=1}`` or a YAML line ``key: 1}``.
    object_prefix = _OBJECT_MEMBER_PREFIX_RE.search(
        match.string, max(0, match.start() - 256), match.start()
    )
    is_object_value = match.group("sep") == ":" and bool(object_prefix)
    if (
        is_object_value
        and not match.group("key_quote")
        and object_prefix is not None
        and ("\n" in object_prefix.group(0) or "\r" in object_prefix.group(0))
    ):
        is_object_value = False
    scalar = head if is_object_value and _JSON_SCALAR_TAIL_RE.fullmatch(brace + rest) else value
    # Only a quoted key with ``:`` marks JSON: there literals and containers
    # (``"token_usage": null``) carry no secret themselves; nested keys are
    # scanned after the opener.
    if (
        match.group("key_quote")
        and match.group("sep") == ":"
        and (scalar in _JSON_LITERAL_VALUES or _JSON_CONTAINER_START_RE.fullmatch(value))
    ):
        return match.group(0)
    # ``"input_tokens": 123`` is a usage counter, not a credential.
    if match.group("key").lower().endswith("tokens") and _TOKEN_COUNT_VALUE_RE.fullmatch(scalar):
        return match.group(0)
    return "<redacted:secret>"


_SWALLOWED_KEY_WINDOW = 256


def _redact_secret_assignments(text: str, pattern: re.Pattern, escaped_pattern: re.Pattern) -> str:
    if not _SECRET_ASSIGNMENT_LOCATOR_RE.search(text.lower()):
        return text
    patterns = (pattern, escaped_pattern) if "\\'" in text else (pattern,)
    spans = []
    for pat in patterns:
        # A bare value can swallow the key of a following quoted assignment
        # (``A_TOKEN=x&&B_PASSWORD='y'``); that key ends the value, so resume
        # in a bare value's tail to count the next span (bounded, so linear).
        # Quoted values end at their own closing quote and are skipped whole.
        match = pat.search(text)
        while match:
            if _redact_secret_assignment(match) != match.group(0):
                spans.append(match.span())
            resume = match.end()
            if match.group("value")[-1] not in "\"'":
                resume = max(match.start("value"), resume - _SWALLOWED_KEY_WINDOW)
            match = pat.search(text, resume)
    spans.sort()
    parts = []
    pos = 0
    for start, end in spans:
        if start > pos:
            parts.append(text[pos:start])
            parts.append("<redacted:secret>")
        elif not parts:
            parts.append("<redacted:secret>")
        pos = max(pos, end)
    parts.append(text[pos:])
    return "".join(parts)


def _redact_secret_formats(text: str) -> str:
    redacted = text
    if "-----BEGIN" in redacted:
        redacted = PRIVATE_KEY_BLOCK_RE.sub("<redacted:secret>", redacted)
    for pat, markers in zip(SECRET_TOKEN_FORMAT_RES, _SECRET_TOKEN_FORMAT_MARKERS):
        if any(marker in redacted for marker in markers):
            redacted = pat.sub("<redacted:secret>", redacted)
    return redacted


def redact_text(text: str, *, private_path_patterns=None) -> str:
    patterns = DEFAULT_V1_PRIVATE_PATH_PATTERNS if private_path_patterns is None else private_path_patterns
    redacted = text
    for pat in patterns:
        redacted = pat.sub("<redacted:private-path>", redacted)
        _redaction_progress()
    redacted = _redact_secret_formats(redacted)
    _redaction_progress()
    redacted = BEARER_RE.sub("Bearer <redacted:secret>", redacted)
    _redaction_progress()
    redacted = _redact_secret_assignments(redacted, SECRET_ASSIGNMENT_RE, SECRET_ASSIGNMENT_ESCAPED_RE)
    _redaction_progress()
    return redacted


def redact_text_v2(text: str, *, private_path_patterns=None) -> str:
    patterns = DEFAULT_PRIVATE_PATH_PATTERNS if private_path_patterns is None else private_path_patterns
    redacted = text
    for pat in patterns:
        redacted = pat.sub("<redacted:private-path>", redacted)
        _redaction_progress()
    if "://" in redacted and "@" in redacted:
        redacted = CREDENTIAL_URL_RE.sub("://<redacted:secret>@", redacted)
    _redaction_progress()
    redacted = _redact_secret_formats(redacted)
    _redaction_progress()
    lowered = redacted.lower()
    has_cookie_header = "cookie" in lowered
    if has_cookie_header:
        redacted = SERIALIZED_COOKIE_HEADER_RE.sub(lambda match: f"{match.group(1)}{match.group(2)}<redacted:secret>{match.group(4)}", redacted)
    _redaction_progress()
    if has_cookie_header:
        redacted = COOKIE_HEADER_RE.sub(lambda match: f"{match.group(1)}: <redacted:secret>", redacted)
    _redaction_progress()
    if has_cookie_header or "authorization" in lowered or "api-key" in lowered:
        redacted = AUTH_HEADER_RE.sub(lambda match: f"{match.group(1)}: <redacted:secret>", redacted)
    _redaction_progress()
    if "bearer" in lowered:
        redacted = BEARER_RE.sub("Bearer <redacted:secret>", redacted)
    _redaction_progress()
    if "basic" in lowered:
        redacted = BASIC_AUTH_RE.sub("Basic <redacted:secret>", redacted)
    _redaction_progress()
    redacted = _redact_secret_assignments(redacted, SECRET_ASSIGNMENT_RE, SECRET_ASSIGNMENT_ESCAPED_RE)
    _redaction_progress()
    redacted = _redact_secret_assignments(redacted, LOWER_SECRET_ASSIGNMENT_RE, LOWER_SECRET_ASSIGNMENT_ESCAPED_RE)
    _redaction_progress()
    if _SPACED_SECRET_LOCATOR_RE.search(lowered):
        redacted = SPACED_SECRET_VALUE_RE.sub("<redacted:secret>", redacted)
    _redaction_progress()
    return redacted


def redact_public_ingress_text(text: str, *, private_path_patterns=None) -> str:
    """Apply the stricter public queue denylist used by rag-ingress-queue."""
    redacted = redact_text_v2(text, private_path_patterns=private_path_patterns)
    redacted = LOCAL_USER_PATH_RE.sub("[redacted_path]", redacted)
    redacted = LOCAL_HOME_PATH_RE.sub("[redacted_path]", redacted)
    redacted = LOCAL_PRIVATE_PATH_RE.sub("[redacted_path]", redacted)
    redacted = LOCAL_VOLUMES_PATH_RE.sub("[redacted_path]", redacted)
    redacted = AUTHORIZATION_TERM_RE.sub("credential_header", redacted)
    redacted = PUBLIC_BEARER_RE.sub("credential_scheme <redacted_secret>", redacted)
    redacted = API_KEY_TERM_RE.sub("credential_key", redacted)
    redacted = ACCESS_TOKEN_TERM_RE.sub("credential", redacted)
    redacted = DATASET_IDS_TERM_RE.sub("dataset_refs", redacted)
    redacted = DATASET_ID_TERM_RE.sub("dataset_ref", redacted)
    redacted = DOCUMENT_IDS_TERM_RE.sub("document_refs", redacted)
    redacted = DOCUMENT_ID_TERM_RE.sub("document_ref", redacted)
    redacted = PRIVATE_LOCATOR_TERM_RE.sub("redacted_locator", redacted)
    redacted = RAW_TRANSCRIPT_TERM_RE.sub("redacted transcript", redacted)
    _redaction_progress()
    # The term substitutions above can synthesize credential-shaped text from
    # benign prose ("Basic token" -> "Basic credential"). Re-run the credential
    # scrubs so the output is a fixed point of redact_text_v2; the worker
    # fail-closes ("quarantined_wire_redaction") on any payload that is not.
    return redact_text_v2(redacted, private_path_patterns=private_path_patterns)
