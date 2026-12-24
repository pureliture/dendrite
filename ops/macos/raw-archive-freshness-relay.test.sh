#!/bin/bash
# raw-archive-freshness-relay.test.sh — self-test for
# raw-archive-freshness-relay.sh using a stub relay and synthetic fixtures
# only. Never touches the real monitor log, state file, launchd, credential,
# ingress, or shared system state.
#
# Usage: bash raw-archive-freshness-relay.test.sh
# Exit: 0 = all checks passed, 1 = at least one failure, 77 = jq missing.

set -u

here=$(cd "$(dirname "$0")" && pwd)
wrapper="$here/raw-archive-freshness-relay.sh"

if ! jq_bin=$(command -v jq); then
    printf 'SKIP: jq not found on PATH\n' >&2
    exit 77
fi

pass_count=0
fail_count=0

ok() {
    pass_count=$((pass_count + 1))
    printf 'ok - %s\n' "$1"
}

bad() {
    fail_count=$((fail_count + 1))
    printf 'FAIL - %s\n' "$1" >&2
}

check_eq() {
    if [ "$2" = "$3" ]; then ok "$1"; else
        bad "$1 (expected [$2] got [$3])"
    fi
}

check_absent() {
    if grep -qF -- "$2" "$3" 2>/dev/null; then
        bad "$1 (leaked: $2)"
    else
        ok "$1"
    fi
}

work=$(mktemp -d "${TMPDIR:-/tmp}/raw-freshness-relay-test.XXXXXX") || exit 1
trap 'rm -rf "$work"' EXIT

report_log="$work/logs/raw-archive-freshness.log"
mkdir -p "$work/logs"
printf '%s\n' '{"schema_version":"dendrite_raw_archive_freshness.v1"}' >"$report_log"
credential_file="$work/cred/raw-archive-credential.json"
mkdir -p "$work/cred"
printf '%s\n' '{"machine_id":"m","token":"t"}' >"$credential_file"
state_file="$work/state/relay-state.json"
mkdir -p "$work/state"
ingress="http://127.0.0.1:18080"
sep=$(printf '\037')

make_stub() {
    local ctrl=$1
    mkdir -p "$ctrl"
    cat >"$ctrl/stub-relay" <<EOF
#!/bin/bash
ctrl=$(printf '%q' "$ctrl")
line=""
for a in "\$@"; do line="\$line\$a$sep"; done
printf '%s\n' "\$line" >>"\$ctrl/calls.log"
if [ -f "\$ctrl/payload" ]; then cat "\$ctrl/payload"; fi
if [ -f "\$ctrl/stderr" ]; then cat "\$ctrl/stderr" >&2; fi
rc=0
if [ -f "\$ctrl/rc" ]; then rc=\$(cat "\$ctrl/rc"); fi
exit "\$rc"
EOF
    chmod +x "$ctrl/stub-relay"
    printf '%s' "$ctrl/stub-relay"
}

wrc=0
run_wrapper() {
    local stub=$1
    "$wrapper" "$stub" "$report_log" "$ingress" "$credential_file" "$state_file" "$jq_bin" >"$work/wout" 2>"$work/werr"
    wrc=$?
}

line_of() {
    sed -n "${1}p" "$2"
}

field() {
    printf '%s' "$1" | "$jq_bin" -r ".$2" 2>/dev/null
}

build_expected() {
    local out="" a
    for a in "$@"; do out="$out$a$sep"; done
    printf '%s' "$out"
}

call_count() {
    if [ -f "$1" ]; then wc -l <"$1" | tr -d ' '; else printf '0'; fi
}

# S1: exact argv, one compact line, schema-shaped output, bait fields dropped.
ctrl="$work/s1"
stub=$(make_stub "$ctrl")
cat >"$ctrl/payload" <<'EOF'
{"schema_version":"dendrite_raw_archive_freshness_relay.v1","at":"2026-01-01T00:00:00Z","outcome":"accepted","http_status":200,"report_checked_at":"2026-01-01T00:00:00Z","report_age_seconds":12,"consecutive_failures":0,"detail":"","secret_top":"BAIT_TOP_SECRET"}
EOF
printf '0\n' >"$ctrl/rc"
printf 'BAIT_STDERR_SECRET\n' >"$ctrl/stderr"

run_wrapper "$stub"
check_eq "S1 wrapper rc is 0 for accepted" "0" "$wrc"
check_eq "S1 exactly one relay call" "1" "$(call_count "$ctrl/calls.log")"
expected=$(build_expected --report-log "$report_log" --ingress-url "$ingress" --credential-file "$credential_file" --state-file "$state_file")
check_eq "S1 relay argv exact" "$expected" "$(line_of 1 "$ctrl/calls.log")"
check_eq "S1 exactly one output line" "1" "$(wc -l <"$work/wout" | tr -d ' ')"
line=$(line_of 1 "$work/wout")
check_eq "S1 outcome preserved" "accepted" "$(field "$line" outcome)"
check_eq "S1 http_status preserved" "200" "$(field "$line" http_status)"
check_eq "S1 top-level keys exactly allowlisted" \
    '["at","consecutive_failures","detail","http_status","outcome","report_age_seconds","report_checked_at","schema_version"]' \
    "$(printf '%s' "$line" | "$jq_bin" -c 'keys' 2>/dev/null)"
check_absent "S1 bait top secret absent" "BAIT_TOP_SECRET" "$work/wout"
check_absent "S1 bait stderr absent from stdout" "BAIT_STDERR_SECRET" "$work/wout"
check_absent "S1 bait stderr absent from stderr" "BAIT_STDERR_SECRET" "$work/werr"

# S2: failure outcome passes rc 1 through.
ctrl="$work/s2"
stub=$(make_stub "$ctrl")
cat >"$ctrl/payload" <<'EOF'
{"schema_version":"dendrite_raw_archive_freshness_relay.v1","at":"2026-01-01T00:00:00Z","outcome":"rejected_http","http_status":503,"report_checked_at":"2026-01-01T00:00:00Z","report_age_seconds":9,"consecutive_failures":4,"detail":"storage_unavailable"}
EOF
printf '1\n' >"$ctrl/rc"

run_wrapper "$stub"
check_eq "S2 wrapper rc is 1 for rejected_http" "1" "$wrc"
line=$(line_of 1 "$work/wout")
check_eq "S2 outcome preserved" "rejected_http" "$(field "$line" outcome)"
check_eq "S2 consecutive failures preserved" "4" "$(field "$line" consecutive_failures)"
check_eq "S2 detail token preserved" "storage_unavailable" "$(field "$line" detail)"

# S3: garbage relay output is replaced by a fallback line, rc forced to 3.
ctrl="$work/s3"
stub=$(make_stub "$ctrl")
printf 'this is not json\n' >"$ctrl/payload"
printf '0\n' >"$ctrl/rc"

run_wrapper "$stub"
check_eq "S3 wrapper rc is 3 for invalid output" "3" "$wrc"
check_eq "S3 exactly one output line" "1" "$(wc -l <"$work/wout" | tr -d ' ')"
line=$(line_of 1 "$work/wout")
check_eq "S3 fallback outcome" "internal_error" "$(field "$line" outcome)"
check_eq "S3 fallback detail" "relay_output_invalid" "$(field "$line" detail)"
check_absent "S3 raw garbage absent" "this is not json" "$work/wout"

# S4: empty relay output is replaced by a fallback line.
ctrl="$work/s4"
stub=$(make_stub "$ctrl")
printf '2\n' >"$ctrl/rc"

run_wrapper "$stub"
check_eq "S4 wrapper rc is 3 for empty output" "3" "$wrc"
line=$(line_of 1 "$work/wout")
check_eq "S4 fallback detail" "relay_output_invalid" "$(field "$line" detail)"

# S5: bait values inside outcome fields are neutralized by token coercion.
ctrl="$work/s5"
stub=$(make_stub "$ctrl")
cat >"$ctrl/payload" <<'EOF'
{"schema_version":"dendrite_raw_archive_freshness_relay.v1","at":"2026-01-01T00:00:00Z","outcome":"BAIT-OUTCOME/evil","http_status":200,"report_checked_at":"2026-01-01T00:00:00Z","report_age_seconds":9,"consecutive_failures":0,"detail":"/private/bait/path"}
EOF
printf '1\n' >"$ctrl/rc"

run_wrapper "$stub"
line=$(line_of 1 "$work/wout")
check_eq "S5 non-enum outcome coerced" "internal_error" "$(field "$line" outcome)"
check_eq "S5 free-text detail coerced empty" "" "$(field "$line" detail)"
check_absent "S5 bait outcome absent" "BAIT-OUTCOME" "$work/wout"
check_absent "S5 bait path absent" "/private/bait/path" "$work/wout"

# S6: non-approved ingress is rejected before any relay invocation.
ctrl="$work/s6"
stub=$(make_stub "$ctrl")
"$wrapper" "$stub" "$report_log" "http://127.0.0.1:9999" "$credential_file" "$state_file" "$jq_bin" >"$work/wout" 2>"$work/werr"
wrc=$?
check_eq "S6 wrong-port ingress rc 2" "2" "$wrc"
check_eq "S6 relay never invoked" "0" "$(call_count "$ctrl/calls.log")"
check_absent "S6 ingress value not echoed" "9999" "$work/wout"

"$wrapper" "$stub" "$report_log" "https://example.com" "$credential_file" "$state_file" "$jq_bin" >"$work/wout" 2>"$work/werr"
wrc=$?
check_eq "S6 external ingress rc 2" "2" "$wrc"
check_eq "S6 external relay never invoked" "0" "$(call_count "$ctrl/calls.log")"

# S7: missing arguments are a usage error, no relay invocation.
ctrl="$work/s7"
stub=$(make_stub "$ctrl")
"$wrapper" "$stub" "$report_log" "$ingress" >"$work/wout" 2>"$work/werr"
wrc=$?
check_eq "S7 missing args rc 2" "2" "$wrc"
check_eq "S7 relay never invoked" "0" "$(call_count "$ctrl/calls.log")"

# S8: relative paths are rejected.
ctrl="$work/s8"
stub=$(make_stub "$ctrl")
chmod +x "$ctrl/stub-relay"
"$wrapper" "relative/path" "$report_log" "$ingress" "$credential_file" "$state_file" "$jq_bin" >"$work/wout" 2>"$work/werr"
wrc=$?
check_eq "S8 relative exe rc 2" "2" "$wrc"

# S9: symlinked credential file is rejected before any relay invocation.
ctrl="$work/s9"
stub=$(make_stub "$ctrl")
ln -s "$credential_file" "$work/credlink.json"
"$wrapper" "$stub" "$report_log" "$ingress" "$work/credlink.json" "$state_file" "$jq_bin" >"$work/wout" 2>"$work/werr"
wrc=$?
check_eq "S9 symlink credential rc 2" "2" "$wrc"
check_eq "S9 relay never invoked" "0" "$(call_count "$ctrl/calls.log")"

# S10: stale/skip outcome passes rc 3 through with a valid line.
ctrl="$work/s10"
stub=$(make_stub "$ctrl")
cat >"$ctrl/payload" <<'EOF'
{"schema_version":"dendrite_raw_archive_freshness_relay.v1","at":"2026-01-01T00:00:00Z","outcome":"report_stale","http_status":null,"report_checked_at":"2025-12-31T23:00:00Z","report_age_seconds":4000,"consecutive_failures":7,"detail":""}
EOF
printf '3\n' >"$ctrl/rc"

run_wrapper "$stub"
check_eq "S10 wrapper rc is 3 for report_stale" "3" "$wrc"
line=$(line_of 1 "$work/wout")
check_eq "S10 outcome preserved" "report_stale" "$(field "$line" outcome)"
check_eq "S10 null http_status preserved" "null" "$(field "$line" http_status)"
check_eq "S10 consecutive failures preserved" "7" "$(field "$line" consecutive_failures)"

printf 'passes: %s, failures: %s\n' "$pass_count" "$fail_count"
[ "$fail_count" -eq 0 ]
