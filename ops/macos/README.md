# macOS raw-archive fallback drain과 freshness 감시

이 디렉터리는 Mac host-native 운영 예제다. 제품 인터페이스가 아니며,
Python 제품/서버 코드와 무관하게 배포 리뷰 단위로 관리한다. drain은
spool 상태를 바꾸는 write/network path이고, freshness는 spool entry를
바꾸지 않는 read-only observation path다. 두 launchd job은 의도적으로
분리한다.

## 목적과 범위

provider hook의 이벤트 drain이 기본 경로다. 그러나 이벤트 drain은 하나의
공용 lock을 공유하고 한 번 실행에 `max_items`만 처리한다. lock 충돌로
`already_running`이 되거나 backlog가 한도를 넘은 뒤 후속 이벤트가 없으면
pending이 무기한 남을 수 있다. `raw-archive-drain-tick.sh`는 이 공백만
메꾸는 bounded fallback이다.

- scope는 고정된 네 조합뿐이다: `omp` + `<omp root>`, `hermes` +
  `<hermes root>`, `devin` + `<devin root>`, `opencode` + `<opencode root>`.
  hook이 실제로 사용하는 custom root와 정확히 일치해야 한다. devin/opencode는
  capture 시점 kick-drain이 기본 경로지만 transient 실패로 retry_pending이
  생기면 주기적 재시도 경로가 없으므로 이 fallback이 그 공백만 메꾼다.
- Claude는 이 fallback에 포함하지 않는다. pinned 구버전 runtime의
  unscoped drain이 shared spool을 오염시킬 수 있으므로, Claude는 runtime
  교정 rollout(별도 런북)으로만 다룬다.
- spool entry의 경로는 정책으로 신뢰하지 않는다. 실제 승인은 drain 내부의
  `validate_source_path`가 그대로 담당하며, wrapper는 scope 전달만 한다.

## argv 계약

```
raw-archive-drain-tick.sh \
  <absolute raw-archive-drain executable> \
  <absolute spool dir> \
  <approved local ingress URL> \
  <absolute credential file> \
  <absolute jq executable> \
  <omp root> \
  <hermes root> \
  <devin root> \
  <opencode root>
```

시작 전 검증(실패 시 drain을 한 번도 호출하지 않고 rc 2):

- 9개 인수, 빈 값 없음
- executable/spool/credential/jq/root 인수는 절대 경로
- drain executable과 jq는 실행 가능, spool은 존재하는 디렉터리,
  credential은 존재하는 일반 파일
- ingress는 승인된 loopback endpoint만 허용:
  `http://127.0.0.1:18080` 계열(`127.1` 포함, HTTP만, userinfo/query/
  fragment/path 없음). 다른 포트나 외부 endpoint로의 widening은 이
  스크립트의 allowlist를 직접 수정하는 리뷰 대상이며, plist 인수만으로는
  열리지 않는다.

root는 존재하지 않아도 된다. root는 정책 namespace이며, 해당 provider를
쓰지 않는 host에서 디렉터리가 없는 것은 정상이다.

## 동작

- `omp` → `hermes` → `devin` → `opencode` 순서로 각 scope당 정확히 한 번씩만:
  `raw-archive-drain --once --spool ... --ingress-url ... --credential-file ...
  --provider <p> --allowed-root <root> --max-items 1`
- timeout/retry/budget은 제품 기본값을 그대로 쓴다(`--timeout-seconds`를
  넘기지 않는다). curl/추가 재시도/하드 타임아웃 kill 없음.
- 한 scope가 죽어도 다음 scope는 실행된다.
- `already_running`은 이벤트 drain과의 정상적인 직렬화 결과이므로 실패가
  아니다. 재시도하지 않고 다음 스케줄로 넘긴다.
- drain의 rc는 판정 근거가 아니다(`quarantined`/`retry_pending`도 rc 1).
  stdout JSON의 status만 판정한다.

## 출력 계약

scope당 compact JSON 한 줄, 최대 네 줄/tick:

```json
{"provider":"omp","status":"acked","attempted":1,"acked":1,"retry_pending":0,"quarantined":0,"oversized":0,"stale_count":0}
```

- 허용 status: `idle`, `acked`, `already_running`, `retry_pending`,
  `quarantined`, `oversized`. 그 외의 status, 형식 깨진 JSON, 출력 없음은
  모두 `failed`로 강제하고 정수 필드는 0으로 둔다.
- drain의 stderr/원문 JSON은 절대 전달하지 않는다.
- 정수 필드는 drain report 값을 그대로 통과시키되 타입이 깨지면 0이다.
- **`stale_count`는 provider별 값이 아니라 spool 전체 기준이다.** 두 scope의
  줄에 같은 값이 반복될 수 있다.

wrapper rc: 모든 scope가 정의된 비실패 status면 0, 하나라도 `failed`면 1,
검증 실패면 2.

## 이 로그로 판단할 수 없는 것

이 요약만으로 **무유입과 유입 후 미커밋을 완전히 구분할 수 없다.**
`idle`은 새 capture가 없는 정상 상태일 수도, capture가 spool에 도달하지
못하는 장애일 수도 있다. 이 구분은 아래 freshness monitor와 capture
witness journal이 담당한다.

## capture witness journal

raw capture와 dispatcher는 사설 spool root 아래 `capture-witness.jsonl`에
hash-only witness를 남긴다. 이 파일은 공개 출력이 아니라 freshness 판정을
위한 내부 durable evidence다.

허용 필드는 고정 토큰과 boolean/null discriminator뿐이다: `schema_version`,
`at`, `event`, `provider`, `error_class`, 필요한 경우 이미 계산된
`session_id_hash`, `source_locator_hash`. schema v2의 rejection에는 추가로
`hook_event_name`, `agent_kind`, `invocation_mode`, `session_persistence`,
`locator_state`, `session_file_exists_at_emit`, `zero_turn`, `terminal`,
`provider_runtime`, `capture_classification`, `capture_classification_reason`을
고정 shape로 기록할 수 있다. rejection에는 추가로 `allowed_root_classes`를
기록한다 — capture에 적용된 effective root 집합의 고정 클래스 토큰 목록이다.
잘 알려진 고정 위치만 이름을 가지고(현재는 legacy devin config 디렉터리
하나뿐) 나머지는 모두 `other_root`로 collapse되므로 원문 경로 형태는 절대
기록되지 않는다. 원문 경로, 원문 session id, token/credential,
transcript body, exception message는 기록하지 않는다. v1 record는 migration하지
않고 그대로 공존하며 discriminator가 없으므로 fail-closed `unclassified`로
해석한다.

이벤트는 `capture_spooled`, `capture_deduplicated`, `capture_rejected`,
`capture_spool_failed`, `dispatch_timeout`, `dispatch_launch_failed`,
`dispatch_input_invalid`, `raw_drain_trigger_failed`다. witness append 실패는
capture를 막지 않는다. 파일은 1MiB를 넘기기 직전 `capture-witness.jsonl.1`
한 세대로 원자 회전하므로 디스크 상한은 회전 직후 기준 약 2MiB+현재 record다.
mode는 0600, spool root는 0700을 유지한다.

## freshness monitor

`raw-archive-freshness`는 capture가 spool에 도달한 뒤 ACK까지의 채무를
관측한다. quiet provider의 커밋 부재 자체는 alert 조건이 아니다. 판정은
positive evidence인 live debt(`pending`+`processing`)와 provider별 relevant
commit progress를 함께 본다.

기본 임계값:

- warning 15분, stall 후보 30분
- 180초 tick에서 같은 provider가 연속 2회 stall 조건이면 `stalled` 확정
- `attempts >= 4`인 entry는 다른 entry가 commit돼도 `retry_hot`으로 `degraded`
- 최근 60분 capture/dispatcher 입력 실패 witness는 분류해 처리한다.
  `noise_confirmed`는 informational count만 남기고 freshness verdict를 바꾸지
  않으며, `unclassified`는 fail-closed `degraded`, `loss_suspected`는 alert급
  problem이다. 같은 `session_id_hash`의 늦은 capture 성공이 확인되면 이전
  rejection은 `recovered_capture`로 재분류한다.
- `noise_confirmed` 자체가 provider당 최근 60분 10건 이상이면 freshness 실패와
  분리된 `noise_rate_anomaly` warning signal을 낸다.
- rollout baseline 이후 새로 나타난 quarantine은 `terminal_uncommitted`로
  `degraded`

noise 판별은 positive evidence만 사용한다. transcript 파일이 없다는 사실만으로
noise로 분류하지 않는다. OMP에서는 runtime이 보고한 in-memory/disabled
persistence, zero-turn + 미materialization, subagent의 명시적 empty session-file
locator가 noise 근거다. Claude에서는 실제 runtime origin이 `devin_acp`로 확인된
imported hook, nonpersistent 세션, 또는 print/headless zero-turn이 noise 근거다.
devin에서는 오직 한 패턴만 noise다: rejection이 `source_outside_allowed_root`이고
effective allowed-root 집합이 정확히 legacy config 디렉터리(`~/.devin`) 하나뿐인
경우 — pre-fix 프로세스의 cached config이 낡은 root를 계속 쓰는 과도기 결함으로
완전히 설명되며, transcript는 durable XDG store에 누적되므로 이후 올바르게 설정된
hook이 같은 세션을 capture한다. root가 하나라도 다르거나 추가돼 있으면, error
class가 다르면, root dimension이 결손이면 fail-closed로 loss/unclassified를
유지한다. 정보가 부족하면 `unclassified`로 남긴다.

witness는 “hook이 호출됐는가”만 관측한다. provider runtime이 hook 자체를 호출하지
않은 invocation은 witness가 생기지 않으므로 이 monitor의 blind spot이다. 이
커버리지 공백은 capture rejection 분류와 별도 문제이며 freshness가 해결했다고
간주하지 않는다.

monitor는 `RawArchiveSpool`을 instantiate하지 않는다. `os.scandir` 기반
read-only scanner가 JSON을 메모리에서만 읽으며, spool 파일의 생성/수정/이동/
삭제/chmod를 하지 않는다. 유일한 의도된 쓰기는 호출자가 지정하는 monitor-private
state file이다. drain과 동시 실행돼 entry가 scan 도중 move되면 그 entry는
malformed가 아니라 사라진 것으로 처리하고 다음 tick의 complete scan을 기다린다.

`acked` payload에 `acknowledged_at`이 있으면 그것을 commit 시각으로 쓴다.
없는 기존 entry는 파일 mtime fallback을 쓰고 `coverage.commit_time`이
`mtime_fallback`으로 표시된다. 최근 ACK가 없으면 `no_recent_commit`이다.

### freshness argv 계약

```
raw-archive-freshness.sh \
  <absolute raw-archive-freshness executable> \
  <absolute spool dir> \
  <absolute freshness state file> \
  <absolute jq executable>
```

시작 전 검증(실패 시 monitor를 한 번도 호출하지 않고 rc 2): 4개 인수, 빈 값
없음, executable/jq는 절대 경로의 실행 가능한 일반 파일, spool은 symlink가
아닌 기존 디렉터리, state file은 절대 경로이며 parent directory가 이미
존재하고 symlink가 아니다. state file 자체는 첫 실행 전에는 없어도 된다.

### freshness 출력 계약

tick당 compact JSON 정확히 한 줄:

```json
{"schema_version":"dendrite_raw_archive_freshness.v1","status":"healthy","input_state":"no_capture_observed_24h","checked_at":"<utc>","coverage":{"scan":"complete","commit_time":"no_recent_commit","witness":"absent"},"counts":{"pending":0,"processing":0,"live_debt":0,"quarantined":0,"legacy_quarantined":0,"new_quarantined":0,"invalid":0,"capture_events_24h":0,"capture_rejected_1h":0,"capture_noise_confirmed_1h":0,"capture_unclassified_1h":0,"capture_loss_suspected_1h":0,"capture_recovered_1h":0},"providers":{},"problems":[],"signals":[],"unknowns":[],"scan_truncated":false,"quarantine_baseline_at":"<utc-or-null>"}
```

status와 wrapper rc는 `healthy`=0, `degraded`/`stalled`=1,
`misconfigured`=2, `unknown`=3이다. monitor의 rc와 JSON status가 모순되면
wrapper는 그 출력을 신뢰하지 않고 compact `unknown`으로 강제한다. malformed
JSON, crash, extra field, 원문 경로/session id/token처럼 보이는 문자열은
전달하지 않는다. provider/status/count/age/fixed token/timestamp만 allowlist로
통과한다.

`input_state`는 alert verdict와 분리된 입력 관측 라벨이다.
`no_capture_observed_24h`는 quiet provider의 정상 상태일 수 있으며 그 자체로
alert가 아니다. `live_debt_present`는 입력은 왔지만 아직 ACK되지 않은 durable
채무가 있다는 뜻이다.

### rollout baseline과 state file

첫 complete scan에서 발견한 기존 quarantine은 모두 rollout baseline에 기록하고
alert하지 않는다. 이후 새 key의 quarantine만 `new_quarantined`로 보고한다.
requeue 후 다시 quarantine되면 `quarantined_at`/mtime이 바뀌므로 새 실패
episode로 간주한다. baseline 생성 시각은 report의
`quarantine_baseline_at`이다.

state file은 두 가지를 보존한다: quarantine baseline과 provider별 stall 연속
2회 확인 후보. 이 파일을 지우면 현재 quarantine inventory가 다시 baseline으로
간주되어 신규/기존 구분이 초기화된다. 따라서 state file은 로그가 아니라
monitor-private operational state로 보존하고, 손상 시 `state_unreadable`
또는 `quarantine_baseline_unavailable` unknown으로 드러난다.

## freshness relay (Phase 2)

`raw-archive-freshness-relay`는 freshness monitor의 compact verdict JSON을
approved ingress의 `POST /v1/raw-archive/freshness-report`로 보내는 별도
launchd job이다. monitor job과 label/로그/실패 도메인을 분리하되, 독립적인
reporter가 아니다 — monitor가 만든 최신 fresh report만 전송한다.

핵심 의존관계(Phase 2 설계 §8.1): relay는 freshness gate(기본
`--max-report-age-seconds 360`)를 제품 안에서 강제한다. monitor가 죽으면
마지막 report는 gate window 안에서만 relay되고 이후 전송이 멈추므로
server-side deadman(`received_at` staleness)이 monitor 사망을 잡을 수 있다.
오래된 report를 계속 재전송하면 `received_at`이 fresh해져 monitor 사망을
숨기므로, gate를 넓혀 "전송률을 개선"하는 것은 금지다. retry queue와
backoff는 없다 — latest-only semantics이므로 다음 tick이 최신 상태를 다시
보내면 된다.

privacy: machine id는 body/header 어느 곳에도 넣지 않는다. server가
credential(`X-Raw-Archive-Credential`)에서 machine id를 유도한다. relay는
report 원문 bytes를 검증 후 그대로 전송한다(byte-transparent). 검증은
구조적이다 — schema의 모든 문자열 값이 fixed token/enum/timestamp이므로
통과하는 report에는 경로·session id·machine id·token이 들어갈 필드 자체가
없다. malformed/stale/future/oversized report는 전송하지 않는다.

### relay argv 계약

```
raw-archive-freshness-relay.sh \
  <absolute raw-archive-freshness-relay executable> \
  <absolute freshness monitor report log> \
  <approved local ingress URL> \
  <absolute credential file> \
  <absolute relay state file> \
  <absolute jq executable>
```

시작 전 검증(실패 시 relay를 한 번도 호출하지 않고 rc 2): 6개 인수, 빈 값
없음, executable/jq는 절대 경로의 실행 가능한 일반 파일, report log는
symlink가 아니며 parent가 존재, credential은 symlink가 아닌 기존 일반
파일, state file은 절대 경로이며 parent가 존재, ingress는 drain과 같은
승인 loopback endpoint만.

### relay 출력 계약

tick당 compact outcome JSON 정확히 한 줄:

```json
{"schema_version":"dendrite_raw_archive_freshness_relay.v1","at":"<utc>","outcome":"accepted","http_status":200,"report_checked_at":"<utc>","report_age_seconds":12,"consecutive_failures":0,"detail":""}
```

outcome과 wrapper rc는 `accepted`=0, `rejected_http`/`ingress_unreachable`=1,
`credential_missing`=2, `report_missing`/`report_malformed`/`report_stale`=3이다.
relay의 rc와 출력이 malformed/crash면 wrapper는 `internal_error` fallback 한
줄로 강제하고 rc 3이다. POST 실패는 outcome line과 relay state file의
`consecutive_failures`로만 식별한다 — 로컬 로그가 연속 실패의 유일한
기록이며 재시도 큐는 없다.

### relay launchd와 rollback

`com.dendrite.raw-archive-freshness-relay.plist.example`을 참고한다.

- label `com.dendrite.raw-archive-freshness-relay`
- `StartInterval=180`(monitor cadence와 동일), `RunAtLoad=true`, KeepAlive 없음
- 전용 stdout/stderr 로그, tick당 compact outcome JSON 한 줄

relay만 끄는 rollback:

```bash
launchctl bootout gui/<uid>/com.dendrite.raw-archive-freshness-relay
```

그 뒤 설치한 plist 사본만 제거한다. relay state file과 로그는 보존한다.
monitor job, spool, quarantine, credential, drain job은 relay rollback에서
절대 건드리지 않는다.

## freshness launchd와 rollback

`com.dendrite.raw-archive-freshness.plist.example`을 참고한다.

- label `com.dendrite.raw-archive-freshness`
- `StartInterval=180`, `RunAtLoad=true`, KeepAlive 없음
- 전용 stdout/stderr 로그, tick당 compact JSON 한 줄
- drain job과 별도 label/로그/실패 도메인

설치 전 `<runtimes>/<sha>/venv/bin/raw-archive-freshness --help`가 rc 0인지
확인하고, plist `/REPLACE/` 치환 사본만 설치한다. bootstrap 후 첫 tick에서
한 줄 JSON, status/coverage/count 필드, 비밀·원문 경로·session id 부재를
확인한다.

freshness만 끄는 rollback:

```bash
launchctl bootout gui/<uid>/com.dendrite.raw-archive-freshness
```

그 뒤 설치한 plist 사본만 제거한다. state file과 로그는 사후 분석용으로
보존하는 것이 기본이다. spool entry, quarantine inventory, credential,
drain plist는 freshness rollback에서 절대 건드리지 않는다. runtime 자체의
회귀가 확인된 경우에만 기존 immutable runtime rollback 절차로 current를
직전 타깃으로 되돌리고, rollback 후 drain/freshness entrypoint를 다시
실행해 확인한다.

## launchd

`com.dendrite.raw-archive-drain.plist.example`을 참고한다.

- `StartInterval=180`, `RunAtLoad=false`, KeepAlive 없음
- 같은 label은 launchd가 중첩 실행하지 않으며, 이벤트 drain과의 직렬화는
  drain 내부 공용 lock이 담당한다
- 비밀값 없음. token은 credential file에서만 읽는다
- **등록 조건: 첫 단일 OMP 실제 hook 카나리가 end-to-end로 합격한 뒤에만
  bootstrap한다.**

## 로그 정책

- drain 볼륨 상한: tick당 최대 2줄 × 180초 간격 ≈ 최대 960줄/일(한 줄 수백
  바이트). freshness는 tick당 정확히 1줄 × 180초 간격 ≈ 최대 480줄/일이다.
  무한 적재 위험은 낮지만 rotation은 둔다.
- 권장 경로: `~/Library/Logs/dendrite/raw-archive-drain.log`,
  `~/Library/Logs/dendrite/raw-archive-freshness.log`,
  `~/Library/Logs/dendrite/raw-archive-freshness-relay.log`
- newsyslog 예시(`/etc/newsyslog.d/dendrite-raw-archive.conf`):

  ```
  # logfilename                    owner:group  mode  count  size(KB)  when  flags
  /Users/OPERATOR/Library/Logs/dendrite/raw-archive-drain.log  :  600  7  512  *  NZ
  /Users/OPERATOR/Library/Logs/dendrite/raw-archive-freshness.log  :  600  7  512  *  NZ
  /Users/OPERATOR/Library/Logs/dendrite/raw-archive-freshness-relay.log  :  600  7  512  *  NZ
  ```

  newsyslog 적용과 rotation에 따른 job 재오픈은 이 문서와 분리된 운영 적용
  단계다.
- 로그에는 provider/status/정수 카운터만 있다. 경로·session id·token·
  원문이 들어가면 그 자체가 결함이므로 배포 전 stub 검증으로 차단한다.

## 배포/원복 절 (준비 문서 — 실행은 별도 승인)

이 절은 검토용 준비 문서다. 실제 rollout은 사용자 범위 승인 뒤 별도 단계에서만
실행하며, 이 repo diff만으로는 어떤 운영 변경도 일어나지 않는다. `<...>`는
host별 절대값 placeholder이고, token·machine id·원문 경로는 어디에도
출력하지 않는다.

### 1. runtime staging → current 원자적 전환

1. 병합 후 커밋 SHA로 pin하고 새 immutable runtime `<runtimes>/<sha>/` 생성.
2. 전환 전 staging 검증(후보 경로를 직접 대상으로):
   - `<runtimes>/<sha>/venv/bin/python -c "import dendrite"` rc 0
   - `<runtimes>/<sha>/venv/bin/raw-archive-drain --help` rc 0이고
     `--provider` 포함
   - `<runtimes>/<sha>/venv/bin/raw-archive-freshness --help` rc 0
   - 나머지 entrypoint `--help` rc 0
3. 전환은 current와 **같은 parent 안에서** 새 symlink를 만든 뒤 rename:

   ```bash
   ln -s "<runtimes>/<sha>" "<runtimes>/.current.new"
   /bin/mv -fh "<runtimes>/.current.new" "<runtimes>/current"
   readlink "<runtimes>/current"   # stable pointer readback 필수
   ```

   `-h` 없는 `mv`는 목적지 symlink가 가리키는 디렉터리 **안으로** 새 링크를
   옮길 수 있다(macOS fixture 대조 실험으로 확인). rollback은 직전 타깃을
   가리키는 새 symlink를 같은 방식으로 rename해 되돌리고, readback과
   entrypoint 실행을 다시 확인한다. 직전 타깃 runtime 디렉터리는 rollback이
   끝날 때까지 보존한다.

### 2. credential machine id 교정 (server binding 유지)

백업(0700 디렉터리/0600 파일, checksum만 기록) 후 아래 가드 레시피만
사용한다. parser상 `--credential-file`은 subcommand보다 **앞**에 와야 한다.
jq 실패·revoked·빈/여러 줄/비문자열 token이면 setter를 절대 실행하지 않는다
— token 없이 `set`을 부르면 새 토큰이 생성되어 기존 binding이 깨진다.

```bash
set +x
credential="<cred-file>"; canonical_id="<server-bound-id>"
credential_cli="<runtime>/venv/bin/raw-archive-credential"
token=$(jq -er 'select(.revoked != true) | .token | select(type == "string" and length > 0 and test("[\\r\\n]") == false)' "$credential") || exit 1
printf '%s\n' "$token" | "$credential_cli" --credential-file "$credential" set --machine-id "$canonical_id" --token-stdin >/dev/null
rc=$?
unset token
[ "$rc" -eq 0 ] || exit 1
```

값 echo 금지. 합성 fixture(유효/revoked/빈 값/여러 줄/비문자열/깨진 JSON)로
토큰 byte 보존과 인수 배치를 검증했다. 이어서 hook 교정: hardcoded
`--machine-id` 제거(credential store가 단일 source), Claude hook을 pinned
구버전 runtime에서 current로 교체 — 구버전 unscoped drain이 shared spool을
오염시키는 경로를 같은 rollout 안에서 닫는다. credential rollback은 분리
판단: canonical identity는 server binding과 일치하므로 runtime regression
만으로는 되돌리지 않는다.

### 3. 단일 OMP 합성 카나리

- 직접 dispatcher 호출은 실제 provider hook으로 인정하지 않는다. 실제 OMP
  hook/plugin lifecycle이 이름이 구분되는 합성 입력 1건을 처리하게 한다.
- 합성 입력은 승인된 OMP root 아래에 두고 운영 원문을 넣지 않는다.
- 기존 backlog/격리 파일의 선행 송신은 금지한다.
- 완료 판정: 로컬 ACK + 신규 격리 없음 + PG/SeaweedFS 최소 필드 확인.
- 동일 바이트 멱등 재검증은 PG+SeaweedFS 확인이 끝난 뒤 **별도 관찰**로
  구분하고, 판정이 불명확하면 POST를 반복하지 않는다.
- PG/S3 검증에 필요한 최소 read-only 대상: PG는 content hash 기준
  provider/revision/committed_at/size 1건, SeaweedFS는 해당
  content-addressed object 1개의 existence/size/hash. read-only 최소 권한
  계정만 쓰고 raw source path/session id/body는 조회·출력하지 않는다.
  쿼리 작성·실행은 별도 승인.

### 4. fallback 켜기/끄기

카나리 합격 후에만 plist `/REPLACE/` 치환 사본을 설치하고
`launchctl bootstrap gui/<uid> <plist>`. 이후 로그가 scope당 1줄 계약인지와
omp/hermes 외 scope가 없는지 확인한다. 끄기:
`launchctl bootout gui/<uid>/com.dendrite.raw-archive-drain` 후 새 plist만
제거. 기존 격리/backfill 상태는 그대로 두고 재큐는 별도 승인이다.

## 파일

- `raw-archive-drain-tick.sh` — drain wrapper 본체
- `raw-archive-drain-tick.test.sh` — drain stub 기반 자가 검증(실제 시스템 비접촉)
- `com.dendrite.raw-archive-drain.plist.example` — drain launchd 예제
- `raw-archive-freshness.sh` — freshness wrapper 본체
- `raw-archive-freshness.test.sh` — freshness stub 기반 자가 검증(실제 시스템 비접촉)
- `com.dendrite.raw-archive-freshness.plist.example` — freshness launchd 예제
- `raw-archive-freshness-relay.sh` — relay wrapper 본체
- `raw-archive-freshness-relay.test.sh` — relay stub 기반 자가 검증(실제 시스템 비접촉)
- `com.dendrite.raw-archive-freshness-relay.plist.example` — relay launchd 예제
