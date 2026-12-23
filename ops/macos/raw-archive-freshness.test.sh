#!/bin/bash
# raw-archive-freshness.test.sh — self-test for raw-archive-freshness.sh
# using a stub monitor and synthetic fixtures only. Never touches the real
# spool, state file, launchd, credential, ingress, or shared system state.
#
# Usage: bash raw-archive-freshness.test.sh
# Exit: 0 = all checks passed, 1 = at least one failure, 77 = jq missing.

set -u

here=$(cd "$(dirname "$0")" && pwd)
wrapper="$here/raw-archive-freshness.sh"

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

work=$(mktemp -d "${TMPDIR:-/tmp}/raw-freshness-test.XXXXXX") || exit 1
trap 'rm -rf "$work"' EXIT

spool="$work/spool"
mkdir -p "$spool/pending" "$spool/processing" "$spool/acked" "$spool/quarantine"
state_file="$work/state/freshness-state.json"
mkdir -p "$work/state"
sep=$(printf '\037')

make_stub() {
    local ctrl=$1
    mkdir -p "$ctrl"
    cat >"$ctrl/stub-freshness" <<EOF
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
    chmod +x "$ctrl/stub-freshness"
    printf '%s' "$ctrl/stub-freshness"
}

wrc=0
run_wrapper() {
    local stub=$1
    "$wrapper" "$stub" "$spool" "$state_file" "$jq_bin" >"$work/wout" 2>"$work/werr"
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
{"schema_version":"dendrite_raw_archive_freshness.v1","status":"healthy","input_state":"capture_observed","checked_at":"2026-01-01T00:00:00Z","coverage":{"scan":"complete","commit_time":"acknowledged_at","witness":"present"},"counts":{"pending":0,"processing":0,"live_debt":0,"quarantined":0,"legacy_quarantined":0,"new_quarantined":0,"invalid":0,"capture_events_24h":1,"capture_rejected_1h":2,"capture_noise_confirmed_1h":2,"capture_unclassified_1h":0,"capture_loss_suspected_1h":0,"capture_recovered_1h":0},"providers":{"omp":{"state":"capture_observed","live_debt":0,"pending":0,"processing":0,"oldest_debt_age_seconds":null,"last_commit_age_seconds":5,"retry_hot":0,"capture_events_24h":1,"capture_rejected_1h":2,"capture_noise_confirmed_1h":2,"capture_unclassified_1h":0,"capture_loss_suspected_1h":0,"capture_recovered_1h":0,"drain_trigger_failed_1h":0,"quarantined":0,"legacy_quarantined":0,"new_quarantined":0,"secret":"BAIT_PROVIDER_SECRET"},"BAIT_PATH_KEY":{"state":"capture_observed"}},"problems":[{"code":"capture_input_failed","provider":"omp","severity":"alert","capture_classification":"loss_suspected","secret":"BAIT_PROBLEM_SECRET"}],"signals":[{"code":"noise_rate_anomaly","provider":"omp","severity":"warning","secret":"BAIT_SIGNAL_SECRET"}],"unknowns":["witness_malformed","BAIT-UNKNOWN"],"scan_truncated":false,"quarantine_baseline_at":"2026-01-01T00:00:00Z","secret_top":"BAIT_TOP_SECRET"}
EOF
printf '0\n' >"$ctrl/rc"
printf 'BAIT_STDERR_SECRET\n' >"$ctrl/stderr"

run_wrapper "$stub"
check_eq "S1 wrapper rc is 0 for healthy" "0" "$wrc"
check_eq "S1 exactly one monitor call" "1" "$(wc -l <"$ctrl/calls.log" | tr -d ' ')"
expected=$(build_expected --spool "$spool" --state-file "$state_file")
check_eq "S1 monitor argv exact" "$expected" "$(line_of 1 "$ctrl/calls.log")"
check_eq "S1 exactly one output line" "1" "$(wc -l <"$work/wout" | tr -d ' ')"
line=$(line_of 1 "$work/wout")
check_eq "S1 status preserved" "healthy" "$(field "$line" status)"
check_eq "S1 provider state preserved" "capture_observed" "$(printf '%s' "$line" | "$jq_bin" -r '.providers.omp.state' 2>/dev/null)"
check_eq "S1 top-level keys exactly allowlisted" \
    '["checked_at","counts","coverage","input_state","problems","providers","quarantine_baseline_at","scan_truncated","schema_version","signals","status","unknowns"]' \
    "$(printf '%s' "$line" | "$jq_bin" -c 'keys' 2>/dev/null)"
check_eq "S1 noise count preserved" "2" "$(printf '%s' "$line" | "$jq_bin" -r '.counts.capture_noise_confirmed_1h' 2>/dev/null)"
check_eq "S1 problem severity preserved" "alert" "$(printf '%s' "$line" | "$jq_bin" -r '.problems[0].severity' 2>/dev/null)"
check_eq "S1 problem classification preserved" "loss_suspected" "$(printf '%s' "$line" | "$jq_bin" -r '.problems[0].capture_classification' 2>/dev/null)"
check_eq "S1 noise anomaly signal preserved" "noise_rate_anomaly" "$(printf '%s' "$line" | "$jq_bin" -r '.signals[0].code' 2>/dev/null)"
for bait in BAIT_PROVIDER_SECRET BAIT_PATH_KEY BAIT_PROBLEM_SECRET BAIT_SIGNAL_SECRET BAIT_UNKNOWN BAIT_TOP_SECRET BAIT_STDERR_SECRET "$spool" "$state_file"; do
    check_absent "S1 bait absent: $bait" "$bait" "$work/wout"
    check_absent "S1 bait absent from stderr: $bait" "$bait" "$work/werr"
done

# S2: matching degraded rc 1 remains degraded and exits 1.
ctrl="$work/s2"
stub=$(make_stub "$ctrl")
cat >"$ctrl/payload" <<'EOF'
{"schema_version":"dendrite_raw_archive_freshness.v1","status":"degraded","input_state":"live_debt_present","checked_at":"2026-01-01T00:00:00Z","coverage":{"scan":"complete","commit_time":"no_recent_commit","witness":"present"},"counts":{"pending":1,"processing":0,"live_debt":1,"quarantined":0,"legacy_quarantined":0,"new_quarantined":0,"invalid":0,"capture_events_24h":1,"capture_rejected_1h":0},"providers":{"omp":{"state":"degraded","live_debt":1,"pending":1,"processing":0,"oldest_debt_age_seconds":1000,"last_commit_age_seconds":null,"retry_hot":0,"capture_events_24h":1,"capture_rejected_1h":0,"drain_trigger_failed_1h":0,"quarantined":0,"legacy_quarantined":0,"new_quarantined":0}},"problems":[{"code":"commit_progress_slow","provider":"omp"}],"unknowns":[],"scan_truncated":false,"quarantine_baseline_at":"2026-01-01T00:00:00Z"}
EOF
printf '1\n' >"$ctrl/rc"
run_wrapper "$stub"
check_eq "S2 degraded rc remains 1" "1" "$wrc"
check_eq "S2 degraded status preserved" "degraded" "$(field "$(line_of 1 "$work/wout")" status)"

# S3: malformed output/crash becomes compact unknown rc 3; raw text never leaks.
ctrl="$work/s3"
stub=$(make_stub "$ctrl")
printf 'not json BAIT_TOKEN_VALUE\n' >"$ctrl/payload"
printf 'traceback BAIT_PATH_VALUE\n' >"$ctrl/stderr"
printf '17\n' >"$ctrl/rc"
run_wrapper "$stub"
line=$(line_of 1 "$work/wout")
check_eq "S3 malformed output exits 3" "3" "$wrc"
check_eq "S3 malformed output becomes unknown" "unknown" "$(field "$line" status)"
check_eq "S3 malformed reason token" '["freshness_output_invalid"]' "$(printf '%s' "$line" | "$jq_bin" -c '.unknowns' 2>/dev/null)"
check_absent "S3 no stdout bait" "BAIT_TOKEN_VALUE" "$work/wout"
check_absent "S3 no traceback bait" "BAIT_PATH_VALUE" "$work/wout"
check_absent "S3 no traceback on wrapper stderr" "BAIT_PATH_VALUE" "$work/werr"

# S4: valid JSON whose rc contradicts status is not trusted.
ctrl="$work/s4"
stub=$(make_stub "$ctrl")
cp "$work/s1/payload" "$ctrl/payload"
printf '1\n' >"$ctrl/rc"
run_wrapper "$stub"
line=$(line_of 1 "$work/wout")
check_eq "S4 rc/status mismatch exits 3" "3" "$wrc"
check_eq "S4 mismatch becomes unknown" "unknown" "$(field "$line" status)"
check_eq "S4 mismatch reason token" '["freshness_exit_status_mismatch"]' "$(printf '%s' "$line" | "$jq_bin" -c '.unknowns' 2>/dev/null)"

# S5: validation failures happen before invocation.
ctrl="$work/s5"
stub=$(make_stub "$ctrl")
printf '%s\n' '{"status":"unknown"}' >"$ctrl/payload"
printf '3\n' >"$ctrl/rc"

validation_case() {
    local msg=$1
    shift
    rm -f "$ctrl/calls.log"
    "$wrapper" "$@" >"$work/vout" 2>"$work/verr"
    local rc=$?
    check_eq "$msg rc is 2" "2" "$rc"
    check_eq "$msg invokes no monitor" "0" "$(call_count "$ctrl/calls.log")"
}

validation_case "S5 relative spool rejected" "$stub" "relative-spool" "$state_file" "$jq_bin"
validation_case "S5 missing state parent rejected" "$stub" "$spool" "$work/no-such-parent/state.json" "$jq_bin"
validation_case "S5 non-executable monitor rejected" "$spool" "$spool" "$state_file" "$jq_bin"

printf 'freshness wrapper self-test: %d passed, %d failed\n' "$pass_count" "$fail_count" >&2
[ "$fail_count" -eq 0 ]
