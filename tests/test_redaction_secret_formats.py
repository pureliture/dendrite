import json
import time

import pytest

from dendrite.redaction import redact_progress_events, redact_public_ingress_text, redact_text, redact_text_v2
from dendrite.source_adapters.jsonl_adapter import JsonlSourceAdapter

OPENAI_KEY = "sk-proj-" + "a1B2c3D4e5F6g7H8i9J0kLmN"
ANTHROPIC_KEY = "sk-ant-api03-" + "Zx9Yw8Vu7Ts6Rq5Po4Nm3Lk2"
GITHUB_TOKEN = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"
GITHUB_PAT = "github_pat_" + "11ABCDEFG0123456789_abcdefghijklmnop"
AWS_KEY_ID = "AKIA" + "IOSFODNN7EXAMPLE"
SLACK_TOKEN = "xoxb-" + "123456789012-abcdefGHIJKL"
JWT = (
    "eyJhbGciOiJIUzI1NiJ9"
    + ".eyJzdWIiOiIxMjM0NTY3ODkwIn0"
    + ".dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U"
)
PEM_BODY = "MIIEpAIBAAKCAQEA7bq3Xc9Yf0Zq1t2u3v4w5x6y7z8A9B0C1D2E3F4G5H6"
PEM = (
    "-----BEGIN RSA PRIVATE KEY-----\n"
    + PEM_BODY
    + "\nQk9vR2xxSm5tQmFzZTY0Qm9keUxpbmVUd28=\n"
    + "-----END RSA PRIVATE KEY-----"
)
SHORT_VALUE = "hunter2-short"


def _assert_redacted(redacted: str, *secrets: str) -> None:
    for secret in secrets:
        assert secret not in redacted
    assert "<redacted:secret>" in redacted
    assert redact_text_v2(redacted) == redacted


def test_jsonl_escaped_export_assignment_is_redacted():
    line = json.dumps(
        {"type": "tool_result", "content": f'export OPENAI_API_KEY="{OPENAI_KEY}"\nPASSWORD="{SHORT_VALUE}"'}
    )
    assert '\\"' + OPENAI_KEY in line

    _assert_redacted(redact_public_ingress_text(line), OPENAI_KEY, SHORT_VALUE)


def test_double_escaped_assignment_is_redacted():
    inner = json.dumps({"content": f'OPENAI_API_KEY="{SHORT_VALUE}"'})
    line = json.dumps({"content": inner})

    _assert_redacted(redact_public_ingress_text(line), SHORT_VALUE)


@pytest.mark.parametrize(
    "text",
    [
        json.dumps({"OPENAI_API_KEY": SHORT_VALUE}),
        json.dumps({"config": {"apiKey": SHORT_VALUE}}),
        json.dumps({"tool_output": json.dumps({"api_key": SHORT_VALUE})}),
        json.dumps({"tool_output": json.dumps({"db_password": SHORT_VALUE})}),
        "{'client_secret': '" + SHORT_VALUE + "'}",
        "x-api-key: " + SHORT_VALUE,
    ],
)
def test_json_keyed_secrets_are_redacted(text):
    _assert_redacted(redact_public_ingress_text(text), SHORT_VALUE)


@pytest.mark.parametrize(
    "secret",
    [OPENAI_KEY, ANTHROPIC_KEY, GITHUB_TOKEN, GITHUB_PAT, AWS_KEY_ID, SLACK_TOKEN, JWT],
)
def test_bare_token_formats_are_redacted(secret):
    text = f"the agent printed {secret} in a log line"

    _assert_redacted(redact_public_ingress_text(text), secret)
    _assert_redacted(redact_public_ingress_text(json.dumps({"content": text})), secret)
    assert secret not in redact_text(text)


def test_pem_private_key_block_is_redacted_raw_and_json_escaped():
    _assert_redacted(redact_public_ingress_text(PEM), PEM_BODY, "PRIVATE KEY")
    line = json.dumps({"type": "tool_result", "content": "cat id_rsa\n" + PEM + "\ndone"})
    redacted = redact_public_ingress_text(line)
    _assert_redacted(redacted, PEM_BODY, "PRIVATE KEY")
    assert "cat id_rsa" in redacted
    assert "done" in redacted


def test_truncated_pem_private_key_body_is_redacted():
    text = "-----BEGIN PRIVATE KEY-----\n" + PEM_BODY

    _assert_redacted(redact_public_ingress_text(text), PEM_BODY)


def test_usage_token_counters_and_benign_text_are_preserved():
    line = json.dumps(
        {
            "type": "assistant",
            "message": {
                "usage": {"input_tokens": 12, "output_tokens": 5, "cache_read_input_tokens": 0},
                "content": "task-runner finished; disk-usage is fine",
            },
        }
    )

    redacted = redact_public_ingress_text(line)

    assert redacted == line


def test_jsonl_adapter_redacts_env_file_tool_output(tmp_path, monkeypatch):
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    transcript = tmp_path / "session.jsonl"
    entries = [
        {"type": "user", "message": {"content": "debug my script"}},
        {
            "type": "tool_result",
            "content": f'export OPENAI_API_KEY="{OPENAI_KEY}"\nGITHUB_TOKEN={GITHUB_TOKEN}\n',
        },
        {"type": "tool_result", "content": json.dumps({"OPENAI_API_KEY": ANTHROPIC_KEY})},
    ]
    transcript.write_text("\n".join(json.dumps(entry) for entry in entries), encoding="utf-8")

    redacted = JsonlSourceAdapter().read_redacted_transcript(
        {"provider": "claude", "source_locator": {"runtime_handle": str(transcript)}}
    )

    _assert_redacted(redacted, OPENAI_KEY, GITHUB_TOKEN, ANTHROPIC_KEY)
    assert "debug my script" in redacted


@pytest.mark.parametrize(
    "text",
    [
        json.dumps({"c": json.dumps({"password": 'ab"cd' + SHORT_VALUE})}),
        '{"password": "ab\\"cd' + SHORT_VALUE + '"}',
        "password=abc\\def" + SHORT_VALUE + " next",
        'export OPENAI_API_KEY=\\"' + SHORT_VALUE,
    ],
)
def test_escaped_quotes_and_backslashes_inside_values_are_redacted(text):
    _assert_redacted(redact_public_ingress_text(text), SHORT_VALUE)


def test_credential_url_userinfo_is_redacted_when_it_contains_a_token_format():
    text = f"git clone https://{OPENAI_KEY}:{SHORT_VALUE}@github.com/x"

    redacted = redact_public_ingress_text(text)

    _assert_redacted(redacted, OPENAI_KEY, SHORT_VALUE)
    assert "github.com/x" in redacted


def test_codex_token_usage_objects_and_json_literals_are_preserved():
    line = json.dumps(
        {
            "payload": {
                "info": {
                    "total_token_usage": {"input_tokens": 5, "output_tokens": 2},
                    "last_token_usage": {"input_tokens": 1},
                    "token_usage": None,
                }
            }
        }
    )

    assert redact_public_ingress_text(line) == line


def test_pem_begin_marker_in_prose_keeps_following_text():
    text = "The -----BEGIN PRIVATE KEY----- marker starts the block and is followed by base64"

    redacted = redact_public_ingress_text(text)

    assert "marker starts the block and is followed by base64" in redacted
    assert "PRIVATE KEY" not in redacted


@pytest.mark.parametrize(
    "text",
    [
        json.dumps({"password": "a b " + SHORT_VALUE + "\\"}),
        json.dumps({"c": json.dumps({"password": "a b " + SHORT_VALUE + "\\"})}),
        json.dumps({"c": "PASSWORD={" + SHORT_VALUE + "}"}),
        "PASSWORD=[" + SHORT_VALUE,
    ],
)
def test_values_ending_in_backslash_or_starting_with_bracket_are_redacted(text):
    _assert_redacted(redact_public_ingress_text(text), SHORT_VALUE)


@pytest.mark.parametrize("literal", ["true", "false", "null"])
def test_env_style_literal_passwords_are_redacted(literal):
    redacted = redact_public_ingress_text(f"DB_PASSWORD={literal} next")

    assert redacted == "<redacted:secret> next"


def test_bare_value_stops_at_json_escaped_line_break():
    line = json.dumps({"content": "PASSWORD=" + SHORT_VALUE + "\nDEBUG=true\nPORT=8080"})

    redacted = redact_public_ingress_text(line)

    _assert_redacted(redacted, SHORT_VALUE)
    assert "DEBUG=true" in redacted
    assert "PORT=8080" in redacted


def test_truncated_pem_with_short_first_body_line_is_redacted():
    fragment = "MIIEvQIBADANBgkqhk"
    for text in (
        "-----BEGIN PRIVATE KEY-----\n" + fragment,
        json.dumps({"c": "-----BEGIN PRIVATE KEY-----\n" + fragment}),
    ):
        _assert_redacted(redact_public_ingress_text(text), fragment)


def test_bare_value_with_literal_backslash_before_n_is_fully_redacted():
    line = json.dumps({"c": "PASSWORD=ab\\n" + SHORT_VALUE + " next"})

    redacted = redact_public_ingress_text(line)

    _assert_redacted(redacted, SHORT_VALUE)
    assert "next" in redacted


def test_single_quoted_value_with_escaped_quote_is_fully_redacted():
    redacted = redact_public_ingress_text("password = 'ab\\'" + SHORT_VALUE + "' next")

    assert redacted == "<redacted:secret> next"


def test_truncated_pem_with_tab_indented_body_is_redacted():
    fragment = "MIIEvQIBADANBgkqhk"
    line = json.dumps({"c": "-----BEGIN PRIVATE KEY-----\n\t" + fragment})

    _assert_redacted(redact_public_ingress_text(line), fragment)


def test_pem_marker_followed_by_blank_indented_lines_is_linear():
    for text in (
        "-----BEGIN PRIVATE KEY-----" + "\n   " * 5000 + "\n: tail",
        json.dumps({"c": "-----BEGIN PRIVATE KEY-----" + "\n \t " * 5000 + "\n: tail"}),
    ):
        started = time.perf_counter()
        redact_public_ingress_text(text)
        assert time.perf_counter() - started < 2


def test_json_literal_arrays_under_secret_keys_are_preserved():
    line = json.dumps({"secrets_enabled": [True, False], "token_flags": [None, 1]})

    assert redact_public_ingress_text(line) == line


@pytest.mark.parametrize("prefix", ["[true]", "[null", "{1}", "[]"])
def test_unquoted_values_that_look_like_json_openers_are_redacted(prefix):
    redacted = redact_public_ingress_text("PASSWORD=" + prefix + SHORT_VALUE + " next")

    assert redacted == "<redacted:secret> next"


def test_shell_single_quoted_value_ending_in_backslash_keeps_next_assignment_redacted():
    redacted = redact_public_ingress_text("A_PASSWORD='ab\\' B_TOKEN='" + SHORT_VALUE + "'")

    _assert_redacted(redacted, SHORT_VALUE)


@pytest.mark.parametrize("tail", [" cd", ", cd", "cd"])
def test_dotenv_single_quoted_value_with_escaped_quote_is_fully_redacted(tail):
    redacted = redact_public_ingress_text("PASSWORD='ab\\'" + tail + SHORT_VALUE + "' next")

    assert redacted == "<redacted:secret> next"


def test_nested_json_containers_under_token_keys_are_preserved():
    line = json.dumps({"token_list": [{"a": 1}], "token_grid": [[1, 2], [3]]})

    assert redact_public_ingress_text(line) == line


def test_token_counter_before_inline_punctuation_is_preserved():
    text = 'see `{"input_tokens": 5}`. and {"input_tokens": 7}.'

    assert redact_public_ingress_text(text) == text


@pytest.mark.parametrize("value", ["}-" + SHORT_VALUE, "}" + SHORT_VALUE, "a}/" + SHORT_VALUE])
def test_unquoted_values_containing_closing_brace_are_redacted(value):
    assert redact_public_ingress_text("PASSWORD=" + value + " next") == "<redacted:secret> next"


@pytest.mark.parametrize("joiner", ["}&&", "&&", ";"])
def test_assignment_swallowed_by_bare_value_is_still_redacted(joiner):
    text = "A_TOKEN=x" + joiner + "B_PASSWORD='" + SHORT_VALUE + "' next"

    redacted = redact_public_ingress_text(text)

    _assert_redacted(redacted, SHORT_VALUE)
    assert redacted.endswith(" next")


def test_token_counter_before_html_tag_is_preserved():
    text = '<code>{"input_tokens": 5}</code>'

    assert redact_public_ingress_text(text) == text


def test_chained_bare_assignments_are_linear():
    text = "A_TOKEN=" + "x&&B_TOKEN=" * 50000 + "'" + SHORT_VALUE + "'"

    started = time.perf_counter()
    redacted = redact_public_ingress_text(text)

    assert time.perf_counter() - started < 2
    _assert_redacted(redacted, SHORT_VALUE)


@pytest.mark.parametrize("value", ["ab}<" + SHORT_VALUE, "ab}>" + SHORT_VALUE, "ab}." + SHORT_VALUE])
def test_unquoted_value_with_brace_before_punctuation_is_redacted(value):
    assert redact_public_ingress_text("PASSWORD=" + value + " next") == "<redacted:secret> next"


def test_quoted_value_ending_in_key_does_not_swallow_following_text():
    text = "A_TOKEN='" + SHORT_VALUE + " token=' && echo 'done here'"

    redacted = redact_public_ingress_text(text)

    _assert_redacted(redacted, SHORT_VALUE)
    assert redacted.endswith(" && echo 'done here'")


def test_unquoted_tokens_key_with_numeric_prefix_and_brace_is_redacted():
    redacted = redact_public_ingress_text("GITHUB_TOKENS=123}!" + SHORT_VALUE + " next")

    assert redacted == "<redacted:secret> next"


def test_json_containers_followed_by_markup_are_preserved():
    text = 'see `{"secret_ids": [1, 2]}` and <code>{"token_ids": []}</code>'

    assert redact_public_ingress_text(text) == text


@pytest.mark.parametrize(
    "text",
    [
        '"DB_PASSWORD"=[1]-' + SHORT_VALUE + " next",
        '"DB_PASSWORD"=null' + " next",
        '"password": [1]-' + SHORT_VALUE + " next",
        '"password": [1]</b>' + SHORT_VALUE + " next",
    ],
)
def test_container_or_literal_lookalike_secret_is_redacted(text):
    assert redact_public_ingress_text(text) == '"<redacted:secret> next'


@pytest.mark.parametrize("text", ["{input_tokens:5}", "const u = {input_tokens:5};", "{input_tokens:5}</code>"])
def test_compact_javascript_token_counts_are_preserved(text):
    assert redact_public_ingress_text(text) == text


@pytest.mark.parametrize("value", ["123}", "123})", "123}!"])
def test_env_tokens_value_with_digits_and_brace_is_redacted(value):
    assert redact_public_ingress_text("GITHUB_TOKENS=" + value + " next") == "<redacted:secret> next"


@pytest.mark.parametrize("text", ['**{"input_tokens": 5}**', '{"input_tokens": 5}\r\nnext'])
def test_token_counts_before_markdown_or_crlf_are_preserved(text):
    assert redact_public_ingress_text(text) == text


@pytest.mark.parametrize("text", ["api_tokens: 12345}~ next", '"password": true}~ next', "x\nmax_tokens: 7})* next"])
def test_yaml_values_with_brace_tail_are_redacted(text):
    assert redact_public_ingress_text(text).endswith("<redacted:secret> next")
    assert "}" not in redact_public_ingress_text(text)


def test_yaml_tokens_value_after_comma_terminated_line_is_redacted():
    text = "usage: 1,\napi_tokens: 12345} next"

    redacted = redact_public_ingress_text(text)

    assert redacted == "usage: 1,\n<redacted:secret> next"


@pytest.mark.parametrize(
    "text",
    ['{"a": 1, "input_tokens": 5}**', '{\\"input_tokens\\": 5}~', "{ input_tokens: 5 }", "{a: 1, input_tokens:5};"],
)
def test_object_member_token_counts_are_preserved(text):
    assert redact_public_ingress_text(text) == text


@pytest.mark.parametrize(
    "text",
    [
        '{\n  "a": 1,\n  "input_tokens": 5}',
        '{\n' + ' ' * 40 + '"input_tokens": 5}',
        '{\\n  \\"a\\": 1,\\n  \\"input_tokens\\": 5}',
        '{\r\n  "token_usage": null}',
    ],
)
def test_pretty_printed_last_member_keeps_closing_brace(text):
    assert redact_public_ingress_text(text) == text


def test_redaction_progress_events_do_not_change_redaction_output():
    text = "hello\n" * 100
    events = []
    with redact_progress_events(lambda: events.append("progress")):
        redacted = redact_public_ingress_text(text)
    assert redacted == redact_public_ingress_text(text)
    assert events
