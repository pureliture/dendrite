#!/bin/bash
# raw-archive-drain-tick.test.sh — self-test for raw-archive-drain-tick.sh
# using a stub drain executable and synthetic fixtures only. Never touches
# the real spool, credential, ingress, or any shared system state.
#
# Usage: bash raw-archive-drain-tick.test.sh
# Exit: 0 = all checks passed, 1 = at least one failure, 77 = jq missing.

set -u

here=$(cd "$(dirname "$0")" && pwd)
wrapper="$here/raw-archive-drain-tick.sh"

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
    # $1 msg, $2 expected, $3 actual
    if [ "$2" = "$3" ]; then ok "$1"; else
        bad "$1 (expected [$2] got [$3])"
    fi
}

check_absent() {
    # $1 msg, $2 needle, $3 haystack-file
    if grep -qF -- "$2" "$3" 2>/dev/null; then
        bad "$1 (leaked: $2)"
    else
        ok "$1"
    fi
}

work=$(mktemp -d "${TMPDIR:-/tmp}/raw-drain-tick-test.XXXXXX") || exit 1
trap 'rm -rf "$work"' EXIT

spool="$work/spool"
mkdir -p "$spool/pending"
cred="$work/credential.json"
printf '{"machine_id":"fixture","token":"fixture"}\n' >"$cred"
# Roots intentionally do not exist: they are policy namespaces, and
# validation must not require them.
omp_root="$work/omp-root"
hermes_root="$work/hermes-root"
devin_root="$work/devin-root"
opencode_root="$work/opencode-root"
ingress="http://127.0.0.1:18080"

sep=$(printf '\037')

build_expected() {
    local out="" a
    for a in "$@"; do out="$out$a$sep"; done
    printf '%s' "$out"
}

make_idle_fixture() {
    # $1 = control directory: devin/opencode default to a defined idle
    # outcome so scenarios can focus on omp/hermes behaviour.
    local ctrl=$1 provider
    for provider in devin opencode; do
        if [ ! -f "$ctrl/$provider.stdout" ]; then
            printf '%s\n' '{"status":"idle","attempted":0,"acked":0,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}' >"$ctrl/$provider.stdout"
        fi
        if [ ! -f "$ctrl/$provider.rc" ]; then
            printf '0\n' >"$ctrl/$provider.rc"
        fi
    done
}

make_stub() {
    # $1 = control directory; writes a fresh stub recording into it and
    # prints the stub path on stdout.
    local ctrl=$1
    mkdir -p "$ctrl"
    cat >"$ctrl/stub-drain" <<EOF
#!/bin/bash
ctrl=$(printf '%q' "$ctrl")
line=""
for a in "\$@"; do line="\$line\$a$sep"; done
printf '%s\n' "\$line" >>"\$ctrl/calls.log"
provider=""
while [ "\$#" -gt 0 ]; do
    if [ "\$1" = "--provider" ]; then
        provider="\${2:-}"
        break
    fi
    shift
done
if [ -f "\$ctrl/\$provider.stdout" ]; then cat "\$ctrl/\$provider.stdout"; fi
if [ -f "\$ctrl/\$provider.stderr" ]; then cat "\$ctrl/\$provider.stderr" >&2; fi
rc=0
if [ -f "\$ctrl/\$provider.rc" ]; then rc=\$(cat "\$ctrl/\$provider.rc"); fi
exit "\$rc"
EOF
    chmod +x "$ctrl/stub-drain"
    printf '%s' "$ctrl/stub-drain"
}

wrc=0
run_tick() {
    # $1 = stub path; remaining args are the standard valid fixture set.
    local stub=$1
    "$wrapper" "$stub" "$spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root" \
        >"$work/wout" 2>"$work/werr"
    wrc=$?
}

jqr() {
    # $1 = jq filter, $2 = input file line selector file; reads stdin.
    "$jq_bin" -r "$1" 2>/dev/null
}

line_of() {
    # $1 = line number, $2 = file
    sed -n "${1}p" "$2"
}

field() {
    # $1 = json text, $2 = key
    printf '%s' "$1" | "$jq_bin" -r ".$2" 2>/dev/null
}

# ---------------------------------------------------------------- S1 --
# Happy path: exact argv contract, two calls, allowlisted summary only.
ctrl="$work/s1"
stub=$(make_stub "$ctrl")
cat >"$ctrl/omp.stdout" <<'EOF'
{"schema_version":"fixture","status":"acked","attempted":1,"acked":1,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":2,"recovered_processing_count":0,"depth_counts":{"pending":5},"items":[{"token":"BAIT_TOKEN_VALUE","machine_id":"BAIT_MACHINE_VALUE","source_path":"BAIT_PATH_VALUE"}]}
EOF
printf '0\n' >"$ctrl/omp.rc"
cat >"$ctrl/hermes.stdout" <<'EOF'
{"schema_version":"fixture","status":"retry_pending","attempted":1,"acked":0,"retry_pending":1,"quarantined":0,"oversized":0,"stale_count":2,"items":[{"token":"BAIT_TOKEN_VALUE"}],"machine_id":"BAIT_MACHINE_VALUE"}
EOF
printf '1\n' >"$ctrl/hermes.rc"
printf 'BAIT_STDERR_SECRET\n' >"$ctrl/hermes.stderr"
printf '%s\n' '{"status":"acked","attempted":1,"acked":1,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}' >"$ctrl/devin.stdout"
printf '0\n' >"$ctrl/devin.rc"
printf '%s\n' '{"status":"quarantined","attempted":1,"acked":0,"retry_pending":0,"quarantined":1,"oversized":0,"stale_count":0}' >"$ctrl/opencode.stdout"
printf '1\n' >"$ctrl/opencode.rc"

run_tick "$stub"
check_eq "S1 wrapper rc is 0 for defined statuses" "0" "$wrc"
check_eq "S1 exactly four drain calls" "4" "$(wc -l <"$ctrl/calls.log" | tr -d ' ')"

exp1=$(build_expected --once --spool "$spool" --ingress-url "$ingress" --credential-file "$cred" --provider omp --allowed-root "$omp_root" --max-items 1)
exp2=$(build_expected --once --spool "$spool" --ingress-url "$ingress" --credential-file "$cred" --provider hermes --allowed-root "$hermes_root" --max-items 1)
exp3=$(build_expected --once --spool "$spool" --ingress-url "$ingress" --credential-file "$cred" --provider devin --allowed-root "$devin_root" --max-items 1)
exp4=$(build_expected --once --spool "$spool" --ingress-url "$ingress" --credential-file "$cred" --provider opencode --allowed-root "$opencode_root" --max-items 1)
check_eq "S1 omp argv exact" "$exp1" "$(line_of 1 "$ctrl/calls.log")"
check_eq "S1 hermes argv exact" "$exp2" "$(line_of 2 "$ctrl/calls.log")"
check_eq "S1 devin argv exact" "$exp3" "$(line_of 3 "$ctrl/calls.log")"
check_eq "S1 opencode argv exact" "$exp4" "$(line_of 4 "$ctrl/calls.log")"
if grep -q -- "--timeout-seconds" "$ctrl/calls.log"; then
    bad "S1 timeout override must not be passed"
else
    ok "S1 no timeout override (product defaults preserved)"
fi

check_eq "S1 four summary lines" "4" "$(wc -l <"$work/wout" | tr -d ' ')"
l1=$(line_of 1 "$work/wout")
l2=$(line_of 2 "$work/wout")
check_eq "S1 omp status acked" "acked" "$(field "$l1" status)"
check_eq "S1 omp attempted" "1" "$(field "$l1" attempted)"
check_eq "S1 omp acked" "1" "$(field "$l1" acked)"
check_eq "S1 omp stale_count passthrough" "2" "$(field "$l1" stale_count)"
check_eq "S1 hermes status retry_pending" "retry_pending" "$(field "$l2" status)"
check_eq "S1 hermes retry_pending count" "1" "$(field "$l2" retry_pending)"
check_eq "S1 hermes provider field" "hermes" "$(field "$l2" provider)"
l3=$(line_of 3 "$work/wout")
l4=$(line_of 4 "$work/wout")
check_eq "S1 devin provider field" "devin" "$(field "$l3" provider)"
check_eq "S1 devin status acked" "acked" "$(field "$l3" status)"
check_eq "S1 opencode provider field" "opencode" "$(field "$l4" provider)"
check_eq "S1 opencode status quarantined" "quarantined" "$(field "$l4" status)"
check_eq "S1 opencode quarantined count" "1" "$(field "$l4" quarantined)"
check_eq "S1 summary keys exactly allowlisted" \
    '["acked","attempted","oversized","provider","quarantined","retry_pending","stale_count","status"]' \
    "$(printf '%s' "$l1" | "$jq_bin" -c 'keys' 2>/dev/null)"

check_absent "S1 no token bait on stdout" "BAIT_TOKEN_VALUE" "$work/wout"
check_absent "S1 no machine bait on stdout" "BAIT_MACHINE_VALUE" "$work/wout"
check_absent "S1 no path bait on stdout" "BAIT_PATH_VALUE" "$work/wout"
check_absent "S1 no stderr bait forwarded" "BAIT_STDERR_SECRET" "$work/wout"
check_absent "S1 no stderr bait on wrapper stderr" "BAIT_STDERR_SECRET" "$work/werr"
check_absent "S1 no spool path on stdout" "$spool" "$work/wout"
check_absent "S1 no spool path on stderr" "$spool" "$work/werr"

# ---------------------------------------------------------------- S2 --
# already_running is benign and never blocks the next scope.
ctrl="$work/s2"
stub=$(make_stub "$ctrl")
make_idle_fixture "$ctrl"
printf '%s\n' '{"status":"already_running","attempted":0,"acked":0,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0,"lock_stale":false,"depth_counts":{}}' >"$ctrl/omp.stdout"
printf '0\n' >"$ctrl/omp.rc"
printf '%s\n' '{"status":"acked","attempted":1,"acked":1,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}' >"$ctrl/hermes.stdout"
printf '0\n' >"$ctrl/hermes.rc"

run_tick "$stub"
check_eq "S2 all scopes still run after already_running" "4" "$(wc -l <"$ctrl/calls.log" | tr -d ' ')"
check_eq "S2 omp status already_running" "already_running" "$(field "$(line_of 1 "$work/wout")" status)"
check_eq "S2 hermes still acked" "acked" "$(field "$(line_of 2 "$work/wout")" status)"
check_eq "S2 wrapper rc 0 for already_running" "0" "$wrc"

# ---------------------------------------------------------------- S3 --
# Hard failure of omp must not block hermes; malformed output => failed.
ctrl="$work/s3"
stub=$(make_stub "$ctrl")
make_idle_fixture "$ctrl"
printf '%s\n' 'this is not json BAIT_TOKEN_VALUE' >"$ctrl/omp.stdout"
printf '%s\n' 'crash trace BAIT_STDERR_SECRET' >"$ctrl/omp.stderr"
printf '1\n' >"$ctrl/omp.rc"
printf '%s\n' '{"status":"acked","attempted":1,"acked":1,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}' >"$ctrl/hermes.stdout"
printf '0\n' >"$ctrl/hermes.rc"

run_tick "$stub"
check_eq "S3 later scopes run after omp crash" "4" "$(wc -l <"$ctrl/calls.log" | tr -d ' ')"
l1=$(line_of 1 "$work/wout")
check_eq "S3 omp malformed becomes failed" "failed" "$(field "$l1" status)"
check_eq "S3 omp failed counts zeroed" "0" "$(field "$l1" attempted)"
check_eq "S3 hermes unaffected" "acked" "$(field "$(line_of 2 "$work/wout")" status)"
check_eq "S3 wrapper rc 1 when a scope failed" "1" "$wrc"
check_absent "S3 no raw stdout bait leaked" "BAIT_TOKEN_VALUE" "$work/wout"
check_absent "S3 no crash trace leaked" "BAIT_STDERR_SECRET" "$work/wout"
check_absent "S3 no crash trace on wrapper stderr" "BAIT_STDERR_SECRET" "$work/werr"

# ---------------------------------------------------------------- S4 --
# Wrong-typed integer fields coerce to zero; quarantined is not failure.
ctrl="$work/s4"
stub=$(make_stub "$ctrl")
make_idle_fixture "$ctrl"
printf '%s\n' '{"status":"quarantined","attempted":"9","acked":true,"retry_pending":null,"quarantined":1.7,"oversized":0,"stale_count":"x"}' >"$ctrl/omp.stdout"
printf '1\n' >"$ctrl/omp.rc"
printf '%s\n' '{"status":"idle","attempted":0,"acked":0,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}' >"$ctrl/hermes.stdout"
printf '0\n' >"$ctrl/hermes.rc"

run_tick "$stub"
l1=$(line_of 1 "$work/wout")
check_eq "S4 status quarantined preserved" "quarantined" "$(field "$l1" status)"
check_eq "S4 string attempted coerced to 0" "0" "$(field "$l1" attempted)"
check_eq "S4 bool acked coerced to 0" "0" "$(field "$l1" acked)"
check_eq "S4 null retry_pending coerced to 0" "0" "$(field "$l1" retry_pending)"
check_eq "S4 fractional quarantined floored" "1" "$(field "$l1" quarantined)"
check_eq "S4 string stale_count coerced to 0" "0" "$(field "$l1" stale_count)"
check_eq "S4 wrapper rc 0: quarantined is a defined outcome" "0" "$wrc"

# ---------------------------------------------------------------- S5 --
# Validation failures: rc 2 and zero drain invocations.
ctrl="$work/s5"
stub=$(make_stub "$ctrl")
printf '%s\n' '{"status":"idle","attempted":0,"acked":0,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}' >"$ctrl/omp.stdout"
printf '%s\n' '{"status":"idle","attempted":0,"acked":0,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}' >"$ctrl/hermes.stdout"

plain="$work/plain-file"
printf 'x\n' >"$plain"

validation_case() {
    # $1 = msg, remaining args = full argv for the wrapper
    local msg=$1
    shift
    rm -f "$ctrl/calls.log"
    "$wrapper" "$@" >"$work/vout" 2>"$work/verr"
    local rc=$?
    if [ "$rc" -eq 2 ]; then ok "$msg: rc 2"; else bad "$msg: rc $rc (expected 2)"; fi
    if [ -e "$ctrl/calls.log" ]; then
        bad "$msg: drain must not be invoked"
    else
        ok "$msg: zero drain calls"
    fi
}

validation_case "V1 wrong arg count" \
    "$stub" "$spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root"
validation_case "V2 relative spool" \
    "$stub" "relative/spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V3 empty omp root" \
    "$stub" "$spool" "$ingress" "$cred" "$jq_bin" "" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V4 drain not executable" \
    "$plain" "$spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V5 jq not executable" \
    "$stub" "$spool" "$ingress" "$cred" "$plain" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V6 https ingress rejected" \
    "$stub" "$spool" "https://127.0.0.1:18080" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V7 non-loopback ingress rejected" \
    "$stub" "$spool" "http://10.0.0.9:18080" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V8 wrong port rejected" \
    "$stub" "$spool" "http://127.0.0.1:9999" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V9 userinfo ingress rejected" \
    "$stub" "$spool" "http://user@127.0.0.1:18080" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V10 path suffix rejected" \
    "$stub" "$spool" "http://127.0.0.1:18080/path" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V11 missing spool directory" \
    "$stub" "$work/no-such-spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"
validation_case "V12 missing credential file" \
    "$stub" "$spool" "$ingress" "$work/no-such-cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root"

validation_case "V14 relative devin root rejected" \
    "$stub" "$spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "relative/devin" "$opencode_root"
validation_case "V15 relative opencode root rejected" \
    "$stub" "$spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "relative/opencode"
validation_case "V16 empty opencode root rejected" \
    "$stub" "$spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" ""

# Validation errors must not echo offending values.
rm -f "$ctrl/calls.log"
"$wrapper" "$stub" "relative/spool" "$ingress" "$cred" "$jq_bin" "$omp_root" "$hermes_root" "$devin_root" "$opencode_root" \
    >"$work/vout" 2>"$work/verr"
check_absent "V13 validation error does not echo the offending value" "relative/spool" "$work/verr"

printf '%s\n' "---"
printf 'passed: %d, failed: %d\n' "$pass_count" "$fail_count"
if [ "$fail_count" -gt 0 ]; then
    exit 1
fi
exit 0
