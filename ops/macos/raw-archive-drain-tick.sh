#!/bin/bash
# raw-archive-drain-tick.sh — host-native periodic fallback for the raw
# archive spool. This is an operations example, not a product interface.
#
# Contract (9 positional arguments, all mandatory, all absolute paths
# except the ingress URL):
#   1. raw-archive-drain executable (absolute, executable)
#   2. raw capture spool directory (absolute, existing directory)
#   3. approved local ingress URL (http loopback on the approved port only)
#   4. credential file (absolute, existing regular file)
#   5. jq executable (absolute, executable)
#   6. omp root (absolute; policy namespace, existence not required)
#   7. hermes root (absolute; policy namespace, existence not required)
#   8. devin root (absolute; policy namespace, existence not required)
#   9. opencode root (absolute; policy namespace, existence not required)
#
# Behavior:
#   - drains each fixed scope (omp, hermes, devin, opencode) at most once per tick, in order
#   - no timeout/retry/budget overrides: product defaults apply
#   - no curl, no retries, no hard kill of in-flight children
#   - one scope misbehaving never blocks the next scope
#   - "already_running" is benign lock contention, not a failure
#   - stdout is an allowlisted one-line JSON summary per scope; the drain's
#     own stdout/stderr are captured and discarded, never forwarded
#
# Exit codes:
#   0  every scope produced a defined non-failed status
#   1  at least one scope ended in status "failed"
#   2  validation/usage error; no drain was invoked at all

set -u

usage_error() {
    # Never echo argument values: they may embed private paths.
    printf 'raw-archive-drain-tick: error: %s\n' "$1" >&2
    exit 2
}

is_absolute() {
    case "$1" in
        /*) return 0 ;;
        *) return 1 ;;
    esac
}

[ "$#" -eq 9 ] || usage_error "expected 9 arguments (drain-exe spool ingress-url credential-file jq omp-root hermes-root devin-root opencode-root)"

drain_exe=$1
spool=$2
ingress=$3
credential_file=$4
jq_bin=$5
omp_root=$6
hermes_root=$7
devin_root=$8
opencode_root=$9

for value in "$drain_exe" "$spool" "$ingress" "$credential_file" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"; do
    [ -n "$value" ] || usage_error "empty argument"
done

is_absolute "$drain_exe" || usage_error "drain executable must be an absolute path"
[ -x "$drain_exe" ] || usage_error "drain executable is not executable"
is_absolute "$jq_bin" || usage_error "jq must be an absolute path"
[ -x "$jq_bin" ] || usage_error "jq is not executable"
is_absolute "$spool" || usage_error "spool must be an absolute path"
[ -d "$spool" ] || usage_error "spool is not an existing directory"
is_absolute "$credential_file" || usage_error "credential file must be an absolute path"
[ -f "$credential_file" ] || usage_error "credential file is not an existing regular file"
is_absolute "$omp_root" || usage_error "omp root must be an absolute path"
is_absolute "$hermes_root" || usage_error "hermes root must be an absolute path"
is_absolute "$devin_root" || usage_error "devin root must be an absolute path"
is_absolute "$opencode_root" || usage_error "opencode root must be an absolute path"

# Loopback-only ingress on the approved port, plain HTTP, no userinfo,
# no query, no fragment, no path beyond an optional trailing slash.
# Changing the approved port is an operations review, not a config edit.
case "$ingress" in
    http://127.0.0.1:18080 | http://127.0.0.1:18080/ | http://127.1:18080 | http://127.1:18080/) ;;
    *) usage_error "ingress URL is not the approved loopback endpoint" ;;
esac

work=$(mktemp -d "${TMPDIR:-/tmp}/raw-archive-drain-tick.XXXXXX") || usage_error "mktemp failed"
trap 'rm -rf "$work"' EXIT

any_failed=0

for provider in omp hermes devin opencode; do
    case "$provider" in
        omp) root=$omp_root ;;
        hermes) root=$hermes_root ;;
        devin) root=$devin_root ;;
        opencode) root=$opencode_root ;;
    esac

    out="$work/$provider.stdout"
    errout="$work/$provider.stderr"
    : >"$out"
    : >"$errout"

    # Exactly one bounded call per scope. Timeout and retry budget stay at
    # product defaults; nothing here may kill an in-flight child.
    "$drain_exe" --once \
        --spool "$spool" \
        --ingress-url "$ingress" \
        --credential-file "$credential_file" \
        --provider "$provider" \
        --allowed-root "$root" \
        --max-items 1 \
        >"$out" 2>"$errout"

    # The drain exit code is not the verdict: quarantined/retry_pending/
    # oversized exits are 1 by design. The JSON status is the verdict.
    # Only allowlisted keys survive; everything else is dropped here.
    summary=$("$jq_bin" -c --arg provider "$provider" '
        . as $r
        | ($r.status // "") as $s
        | def count($k): (($r[$k] // 0) | if type == "number" then floor else 0 end);
        {
            provider: $provider,
            status: (
                if (["idle", "acked", "already_running", "retry_pending", "quarantined", "oversized"] | index($s)) != null
                then $s
                else "failed"
                end
            ),
            attempted: count("attempted"),
            acked: count("acked"),
            retry_pending: count("retry_pending"),
            quarantined: count("quarantined"),
            oversized: count("oversized"),
            stale_count: count("stale_count")
        }
    ' "$out" 2>/dev/null | head -n 1)

    if [ -z "${summary:-}" ]; then
        summary=$("$jq_bin" -cn --arg provider "$provider" \
            '{provider:$provider,status:"failed",attempted:0,acked:0,retry_pending:0,quarantined:0,oversized:0,stale_count:0}')
    fi

    printf '%s\n' "$summary"

    status=$(printf '%s\n' "$summary" | "$jq_bin" -r '.status // "failed"' 2>/dev/null)
    [ -n "$status" ] || status=failed
    [ "$status" = "failed" ] && any_failed=1
done

if [ "$any_failed" -eq 1 ]; then
    exit 1
fi
exit 0
