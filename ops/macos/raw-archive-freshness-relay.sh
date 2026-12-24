#!/bin/bash
# raw-archive-freshness-relay.sh — host-native relay tick for the freshness
# monitor's compact verdict JSON. This is an operations example, not a
# product interface.
#
# Contract (6 positional arguments, all mandatory, all absolute paths
# except the ingress URL):
#   1. raw-archive-freshness-relay executable (absolute, executable)
#   2. freshness monitor report log (absolute; parent must exist)
#   3. approved local ingress URL (http loopback on the approved port only)
#   4. credential file (absolute, existing regular file)
#   5. relay state file (absolute; parent directory must exist)
#   6. jq executable (absolute, executable)
#
# Behavior:
#   - invokes the relay exactly once per tick
#   - the relay reads the newest valid compact report from the monitor log
#     and POSTs it only when it is fresh; a dead monitor's report stops
#     being relayed within the gate window so the server-side deadman can
#     fire. There is no retry queue and no backoff.
#   - stdout is one allowlisted compact outcome JSON line; the relay's own
#     stdout/stderr are captured and never forwarded directly
#
# Exit codes:
#   0  report accepted by ingress
#   1  send attempted but failed (non-2xx or transport)
#   2  validation/usage error or missing credential
#   3  no fresh valid report available, or malformed/crashed relay output

set -u

usage_error() {
    # Never echo argument values: they may embed private paths.
    printf 'raw-archive-freshness-relay: error: %s\n' "$1" >&2
    exit 2
}

is_absolute() {
    case "$1" in
        /*) return 0 ;;
        *) return 1 ;;
    esac
}

[ "$#" -eq 6 ] || usage_error "expected 6 arguments (relay-exe report-log ingress-url credential-file state-file jq)"

relay_exe=$1
report_log=$2
ingress=$3
credential_file=$4
state_file=$5
jq_bin=$6

for value in "$relay_exe" "$report_log" "$ingress" "$credential_file" "$state_file" "$jq_bin"; do
    [ -n "$value" ] || usage_error "empty argument"
done

is_absolute "$relay_exe" || usage_error "relay executable must be an absolute path"
[ -f "$relay_exe" ] || usage_error "relay executable is not a regular file"
[ -x "$relay_exe" ] || usage_error "relay executable is not executable"
is_absolute "$jq_bin" || usage_error "jq must be an absolute path"
[ -x "$jq_bin" ] || usage_error "jq is not executable"
is_absolute "$report_log" || usage_error "report log must be an absolute path"
[ -L "$report_log" ] && usage_error "report log must not be a symlink"
if [ -e "$report_log" ] && [ ! -f "$report_log" ]; then
    usage_error "report log is not a regular file"
fi
log_parent=${report_log%/*}
[ "$log_parent" != "$report_log" ] || usage_error "report log parent is invalid"
[ -d "$log_parent" ] || usage_error "report log parent is not an existing directory"
[ -L "$log_parent" ] && usage_error "report log parent must not be a symlink"
is_absolute "$credential_file" || usage_error "credential file must be an absolute path"
[ -f "$credential_file" ] || usage_error "credential file is not an existing regular file"
[ -L "$credential_file" ] && usage_error "credential file must not be a symlink"
is_absolute "$state_file" || usage_error "state file must be an absolute path"
[ -L "$state_file" ] && usage_error "state file must not be a symlink"
if [ -e "$state_file" ] && [ ! -f "$state_file" ]; then
    usage_error "state file is not a regular file"
fi
state_parent=${state_file%/*}
[ "$state_parent" != "$state_file" ] || usage_error "state file parent is invalid"
[ -d "$state_parent" ] || usage_error "state file parent is not an existing directory"
[ -L "$state_parent" ] && usage_error "state file parent must not be a symlink"

# Loopback-only ingress on the approved port, plain HTTP, no userinfo,
# no query, no fragment, no path beyond an optional trailing slash.
# Changing the approved port is an operations review, not a config edit.
case "$ingress" in
    http://127.0.0.1:18080 | http://127.0.0.1:18080/ | http://127.1:18080 | http://127.1:18080/) ;;
    *) usage_error "ingress URL is not the approved loopback endpoint" ;;
esac

work=$(mktemp -d "${TMPDIR:-/tmp}/raw-archive-freshness-relay.XXXXXX") || usage_error "mktemp failed"
trap 'rm -rf "$work"' EXIT

out="$work/relay.stdout"
errout="$work/relay.stderr"
: >"$out"
: >"$errout"

"$relay_exe" \
    --report-log "$report_log" \
    --ingress-url "$ingress" \
    --credential-file "$credential_file" \
    --state-file "$state_file" \
    >"$out" 2>"$errout"
child_rc=$?

checked_at=$(date -u '+%Y-%m-%dT%H:%M:%SZ')

summary=$("$jq_bin" -c --arg at_fallback "$checked_at" '
    def token($value; $fallback):
        if ($value | type) == "string" and ($value | test("^[a-z0-9_]+$")) then $value else $fallback end;
    def loose_token($value):
        if ($value | type) == "string" and ($value | test("^[a-z0-9_]*$")) then $value else "" end;
    def enum_token($value; $allowed; $fallback):
        token($value; $fallback) as $token
        | if ($allowed | index($token)) != null then $token else $fallback end;
    def optional_int($value):
        if ($value | type) == "number" then ($value | floor) else null end;
    def nonnegative_int($value; $fallback):
        if ($value | type) == "number" and $value >= 0 then ($value | floor) else $fallback end;
    def iso_or_null($value):
        if ($value | type) == "string" and
           ($value | test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]+)?Z$"))
        then $value else null end;
    . as $r
    | {
        schema_version: "dendrite_raw_archive_freshness_relay.v1",
        at: (iso_or_null($r.at) // $at_fallback),
        outcome: enum_token($r.outcome; ["accepted", "rejected_http", "ingress_unreachable", "report_missing", "report_malformed", "report_stale", "credential_missing", "internal_error"]; "internal_error"),
        http_status: optional_int($r.http_status),
        report_checked_at: iso_or_null($r.report_checked_at),
        report_age_seconds: optional_int($r.report_age_seconds),
        consecutive_failures: nonnegative_int($r.consecutive_failures; 0),
        detail: loose_token($r.detail)
    }
' "$out" 2>/dev/null | head -n 1)

summary_invalid=0
if [ -z "${summary:-}" ]; then
    summary_invalid=1
    summary=$("$jq_bin" -cn --arg at "$checked_at" '{
        schema_version:"dendrite_raw_archive_freshness_relay.v1",
        at:$at,
        outcome:"internal_error",
        http_status:null,
        report_checked_at:null,
        report_age_seconds:null,
        consecutive_failures:0,
        detail:"relay_output_invalid"
    }')
fi

printf '%s\n' "$summary"

if [ "$summary_invalid" -eq 1 ]; then
    exit 3
fi
case "$child_rc" in
    0 | 1 | 2 | 3) exit "$child_rc" ;;
    *) exit 3 ;;
esac
