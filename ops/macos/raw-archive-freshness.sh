#!/bin/bash
# raw-archive-freshness.sh — host-native read-only capture→ACK freshness tick.
# This is an operations example, not a product interface.
#
# Contract (4 positional arguments, all mandatory, all absolute paths):
#   1. raw-archive-freshness executable (absolute, executable)
#   2. raw capture spool directory (absolute, existing non-symlink directory)
#   3. freshness state file (absolute; parent directory must exist)
#   4. jq executable (absolute, executable)
#
# Behavior:
#   - invokes the monitor exactly once per tick
#   - the monitor never mutates spool entries; only the caller-specified
#     monitor-private state file is written
#   - stdout is one allowlisted compact JSON line; monitor stdout/stderr are
#     captured and never forwarded directly
#
# Exit codes:
#   0  healthy
#   1  degraded or stalled
#   2  validation/usage error or reported misconfiguration
#   3  unknown observability or malformed/crashed monitor output

set -u

usage_error() {
    # Never echo argument values: they may embed private paths.
    printf 'raw-archive-freshness: error: %s\n' "$1" >&2
    exit 2
}

is_absolute() {
    case "$1" in
        /*) return 0 ;;
        *) return 1 ;;
    esac
}

[ "$#" -eq 4 ] || usage_error "expected 4 arguments (freshness-exe spool state-file jq)"

freshness_exe=$1
spool=$2
state_file=$3
jq_bin=$4

for value in "$freshness_exe" "$spool" "$state_file" "$jq_bin"; do
    [ -n "$value" ] || usage_error "empty argument"
done

is_absolute "$freshness_exe" || usage_error "freshness executable must be an absolute path"
[ -f "$freshness_exe" ] || usage_error "freshness executable is not a regular file"
[ -x "$freshness_exe" ] || usage_error "freshness executable is not executable"
is_absolute "$jq_bin" || usage_error "jq must be an absolute path"
[ -x "$jq_bin" ] || usage_error "jq is not executable"
is_absolute "$spool" || usage_error "spool must be an absolute path"
[ -d "$spool" ] || usage_error "spool is not an existing directory"
[ -L "$spool" ] && usage_error "spool must not be a symlink"
is_absolute "$state_file" || usage_error "state file must be an absolute path"
[ -L "$state_file" ] && usage_error "state file must not be a symlink"
if [ -e "$state_file" ] && [ ! -f "$state_file" ]; then
    usage_error "state file is not a regular file"
fi
state_parent=${state_file%/*}
[ "$state_parent" != "$state_file" ] || usage_error "state file parent is invalid"
[ -d "$state_parent" ] || usage_error "state file parent is not an existing directory"
[ -L "$state_parent" ] && usage_error "state file parent must not be a symlink"

work=$(mktemp -d "${TMPDIR:-/tmp}/raw-archive-freshness.XXXXXX") || usage_error "mktemp failed"
trap 'rm -rf "$work"' EXIT

out="$work/freshness.stdout"
errout="$work/freshness.stderr"
: >"$out"
: >"$errout"

"$freshness_exe" \
    --spool "$spool" \
    --state-file "$state_file" \
    >"$out" 2>"$errout"
child_rc=$?

checked_at=$(date -u '+%Y-%m-%dT%H:%M:%SZ')

summary=$("$jq_bin" -c --arg checked_at_fallback "$checked_at" '
    def token($value; $fallback):
        if ($value | type) == "string" and ($value | test("^[a-z0-9_]+$")) then $value else $fallback end;
    def enum_token($value; $allowed; $fallback):
        token($value; $fallback) as $token
        | if ($allowed | index($token)) != null then $token else $fallback end;
    def num($object; $key):
        (($object[$key] // 0) | if type == "number" then floor else 0 end);
    def optional_num($object; $key):
        (($object[$key] // null) | if type == "number" then floor else null end);
    def iso_or_null($value):
        if ($value | type) == "string" and
           ($value | test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]+)?Z$"))
        then $value else null end;
    def provider_object($provider):
        {
            state: enum_token($provider.state; ["no_debt", "within_budget", "progressing", "degraded", "stall_pending_confirmation", "stalled", "legacy_quarantined", "capture_observed"]; "no_debt"),
            live_debt: num($provider; "live_debt"),
            pending: num($provider; "pending"),
            processing: num($provider; "processing"),
            oldest_debt_age_seconds: optional_num($provider; "oldest_debt_age_seconds"),
            last_commit_age_seconds: optional_num($provider; "last_commit_age_seconds"),
            retry_hot: num($provider; "retry_hot"),
            capture_events_24h: num($provider; "capture_events_24h"),
            capture_rejected_1h: num($provider; "capture_rejected_1h"),
            capture_noise_confirmed_1h: num($provider; "capture_noise_confirmed_1h"),
            capture_unclassified_1h: num($provider; "capture_unclassified_1h"),
            capture_loss_suspected_1h: num($provider; "capture_loss_suspected_1h"),
            capture_recovered_1h: num($provider; "capture_recovered_1h"),
            drain_trigger_failed_1h: num($provider; "drain_trigger_failed_1h"),
            quarantined: num($provider; "quarantined"),
            legacy_quarantined: num($provider; "legacy_quarantined"),
            new_quarantined: num($provider; "new_quarantined")
        };
    . as $r
    | {
        schema_version: "dendrite_raw_archive_freshness.v1",
        status: enum_token($r.status; ["healthy", "degraded", "stalled", "unknown", "misconfigured"]; "unknown"),
        input_state: enum_token($r.input_state; ["no_capture_observed_24h", "capture_observed", "live_debt_present", "input_observability_unknown"]; "input_observability_unknown"),
        checked_at: (iso_or_null($r.checked_at) // $checked_at_fallback),
        coverage: {
            scan: enum_token($r.coverage.scan; ["complete", "truncated", "unknown"]; "unknown"),
            commit_time: enum_token($r.coverage.commit_time; ["acknowledged_at", "mtime_fallback", "no_recent_commit", "unknown"]; "unknown"),
            witness: enum_token($r.coverage.witness; ["present", "absent", "unreadable", "unknown"]; "unknown")
        },
        counts: {
            pending: num($r.counts; "pending"),
            processing: num($r.counts; "processing"),
            live_debt: num($r.counts; "live_debt"),
            quarantined: num($r.counts; "quarantined"),
            legacy_quarantined: num($r.counts; "legacy_quarantined"),
            new_quarantined: num($r.counts; "new_quarantined"),
            invalid: num($r.counts; "invalid"),
            capture_events_24h: num($r.counts; "capture_events_24h"),
            capture_rejected_1h: num($r.counts; "capture_rejected_1h"),
            capture_noise_confirmed_1h: num($r.counts; "capture_noise_confirmed_1h"),
            capture_unclassified_1h: num($r.counts; "capture_unclassified_1h"),
            capture_loss_suspected_1h: num($r.counts; "capture_loss_suspected_1h"),
            capture_recovered_1h: num($r.counts; "capture_recovered_1h")
        },
        providers: (
            if (($r.providers // {}) | type) == "object" then
                reduce (($r.providers // {}) | keys[]) as $key ({};
                    if ($key | test("^[a-z0-9_]{1,32}$")) and ((($r.providers // {})[$key] | type) == "object")
                    then . + {($key): provider_object(($r.providers // {})[$key])}
                    else .
                    end
                )
            else {}
            end
        ),
        problems: [
            (($r.problems // []) | if type == "array" then .[]? else empty end)
            | select(type == "object")
            | {
                code: token(.code; "unknown_problem"),
                provider: token(.provider; "unknown"),
                severity: enum_token(.severity; ["info", "warning", "degraded", "alert"]; "info"),
                capture_classification: enum_token(.capture_classification; ["noise_confirmed", "loss_suspected", "unclassified", "recovered_capture", "unknown"]; "unknown")
            }
        ],
        signals: [
            (($r.signals // []) | if type == "array" then .[]? else empty end)
            | select(type == "object")
            | {
                code: token(.code; "unknown_signal"),
                provider: token(.provider; "unknown"),
                severity: enum_token(.severity; ["info", "warning", "degraded", "alert"]; "info")
            }
        ],
        unknowns: ([
            (($r.unknowns // []) | if type == "array" then .[]? else empty end)
            | select(type == "string")
            | select(test("^[a-z0-9_]+$"))
        ] | unique),
        scan_truncated: ($r.scan_truncated == true),
        quarantine_baseline_at: iso_or_null($r.quarantine_baseline_at)
    }
' "$out" 2>/dev/null | head -n 1)

summary_invalid=0
if [ -z "${summary:-}" ]; then
    summary_invalid=1
    summary=$("$jq_bin" -cn --arg checked_at "$checked_at" '{
        schema_version:"dendrite_raw_archive_freshness.v1",
        status:"unknown",
        input_state:"input_observability_unknown",
        checked_at:$checked_at,
        coverage:{scan:"unknown",commit_time:"unknown",witness:"unknown"},
        counts:{pending:0,processing:0,live_debt:0,quarantined:0,legacy_quarantined:0,new_quarantined:0,invalid:0,capture_events_24h:0,capture_rejected_1h:0,capture_noise_confirmed_1h:0,capture_unclassified_1h:0,capture_loss_suspected_1h:0,capture_recovered_1h:0},
        providers:{},
        problems:[],
        signals:[],
        unknowns:["freshness_output_invalid"],
        scan_truncated:false,
        quarantine_baseline_at:null
    }')
fi

status=$(printf '%s\n' "$summary" | "$jq_bin" -r '.status // "unknown"' 2>/dev/null)
[ -n "$status" ] || status=unknown
case "$status" in
    healthy) expected_rc=0 ;;
    degraded | stalled) expected_rc=1 ;;
    misconfigured) expected_rc=2 ;;
    *) expected_rc=3 ;;
esac

if [ "$summary_invalid" -eq 0 ] && [ "$child_rc" -ne "$expected_rc" ]; then
    summary=$("$jq_bin" -cn --arg checked_at "$checked_at" '{
        schema_version:"dendrite_raw_archive_freshness.v1",
        status:"unknown",
        input_state:"input_observability_unknown",
        checked_at:$checked_at,
        coverage:{scan:"unknown",commit_time:"unknown",witness:"unknown"},
        counts:{pending:0,processing:0,live_debt:0,quarantined:0,legacy_quarantined:0,new_quarantined:0,invalid:0,capture_events_24h:0,capture_rejected_1h:0,capture_noise_confirmed_1h:0,capture_unclassified_1h:0,capture_loss_suspected_1h:0,capture_recovered_1h:0},
        providers:{},
        problems:[],
        signals:[],
        unknowns:["freshness_exit_status_mismatch"],
        scan_truncated:false,
        quarantine_baseline_at:null
    }')
    status=unknown
fi

printf '%s\n' "$summary"

case "$status" in
    healthy) exit 0 ;;
    degraded | stalled) exit 1 ;;
    misconfigured) exit 2 ;;
    *) exit 3 ;;
esac
