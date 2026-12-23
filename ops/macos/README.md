# macOS raw-archive 주기적 fallback drain

이 디렉터리는 Mac host-native 운영 예제다. 제품 인터페이스가 아니며,
Python 제품/서버 코드와 무관하게 배포 리뷰 단위로 관리한다.

## 목적과 범위

provider hook의 이벤트 drain이 기본 경로다. 그러나 이벤트 drain은 하나의
공용 lock을 공유하고 한 번 실행에 `max_items`만 처리한다. lock 충돌로
`already_running`이 되거나 backlog가 한도를 넘은 뒤 후속 이벤트가 없으면
pending이 무기한 남을 수 있다. `raw-archive-drain-tick.sh`는 이 공백만
메꾸는 bounded fallback이다.

- scope는 고정된 두 조합뿐이다: `omp` + `<omp root>`, `hermes` + `<hermes root>`.
  hook이 실제로 사용하는 custom root와 정확히 일치해야 한다.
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
  <hermes root>
```

시작 전 검증(실패 시 drain을 한 번도 호출하지 않고 rc 2):

- 7개 인수, 빈 값 없음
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

- `omp` → `hermes` 순서로 각 scope당 정확히 한 번씩만:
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

scope당 compact JSON 한 줄, 최대 두 줄/tick:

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
못하는 장애일 수도 있다. capture→enqueue→ACK를 연결하는 감시는 별도
산출(운영 관측 설계)로 다룬다.

## launchd

`com.dendrite.raw-archive-drain.plist.example`을 참고한다.

- `StartInterval=180`, `RunAtLoad=false`, KeepAlive 없음
- 같은 label은 launchd가 중첩 실행하지 않으며, 이벤트 drain과의 직렬화는
  drain 내부 공용 lock이 담당한다
- 비밀값 없음. token은 credential file에서만 읽는다
- **등록 조건: 첫 단일 OMP 실제 hook 카나리가 end-to-end로 합격한 뒤에만
  bootstrap한다.**

## 로그 정책

- 볼륨 상한: tick당 최대 2줄 × 180초 간격 ≈ 최대 960줄/일(한 줄 수백
  바이트). 무한 적재 위험은 낮지만 rotation은 둔다.
- 권장 경로: `~/Library/Logs/dendrite/raw-archive-drain.log`
- newsyslog 예시(`/etc/newsyslog.d/dendrite-raw-archive.conf`):

  ```
  # logfilename                    owner:group  mode  count  size(KB)  when  flags
  /Users/OPERATOR/Library/Logs/dendrite/raw-archive-drain.log  :  600  7  512  *  NZ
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

- `raw-archive-drain-tick.sh` — wrapper 본체
- `raw-archive-drain-tick.test.sh` — stub 기반 자가 검증(실제 시스템 비접촉)
- `com.dendrite.raw-archive-drain.plist.example` — launchd 예제
