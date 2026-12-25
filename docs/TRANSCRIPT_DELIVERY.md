# 전사 분할 전송과 재시도

긴 세션의 초과 내용을 버리지 않는다. source adapter는 capture 형태에 따라 전체 전사
또는 Hermes incremental rowid window를 읽어 비식별화하고, thin shipper가 이를 여러
`conversation_chunk`로 나누어 기존 `POST /v1/ingest/enqueue` 계약으로 보낸다.
provider별 의미 해석이나 서버 측 세션 조립·색인 책임은 Neurons에 있다.

## 분할 기준

- 기존 180,000 제한은 전체 전사를 자르는 기준에서 **조각별 JSON 직렬화 본문 예산**으로 바뀐다.
  Markdown/YAML 헤더와 JSON escape까지 예산에 포함한다. 실제 HTTP 요청에는 이 본문 외에
  기존 ingress envelope·metadata가 추가된다.
- 한글·이모지도 JSON escape 크기로 계산한다. 가능한 경우 줄 경계에서 나누고,
  한 줄이 예산보다 길면 Unicode 문자 경계에서 나눈다.
- 분할 전에 전체 전사를 비식별화한다. 따라서 조각 경계에 걸친 비밀값도 먼저 제거된다.
- `part_index`, `part_count`, `char_start`, `char_end`로 순서와 위치를 전달한다.
  문자 위치는 비식별화된 전사 기준이며 `char_end`는 포함하지 않는 끝 위치다.
- 각 조각은 같은 `capture_snapshot_hash`와 capture identity를 공유하고 별도 `chunk_id`를 갖는다.
  조각의 Transcript 부분을 순서대로 연결하면 source adapter가 반환한 전체 전사를 복원할 수 있다.
  JSONL을 읽을 때의 기존 줄바꿈 정규화와 비식별화 외에 공백·꼬리 내용을 제거하지 않는다.
  `turn_*`는 기존 opaque 전사의 비어 있지 않은 줄 위치이며 provider 의미상의 대화 턴 수가 아니다.

## 로컬 outbox, one-shot detached drain 및 잠금 회수

상시 주기 LaunchAgent 없이 `transcript-capture` 또는 세션 시작 `transcript-catchup`이
`--ingress-url`(또는 `DENDRITE_INGRESS_URL`)이 설정된 경우 백그라운드 detached
`dendrite transcript-drain --once`를 실행한다(기본 `--max-items 20`, `--no-drain`으로
비활성화 가능). 세션 시작 시 `transcript-catchup`은 `pending/`과 `processing/`이
모두 비어 있으면 서브프로세스나 네트워크 호출 없이 즉시 `idle`로 종료하고, 1건 이상
남아 있으면 primary 및 `--extra-spool-dir` spool을 함께 드레인한다.

drain은 spool별 `.transcript-drain.lock` 파일 잠금(`flock LOCK_EX | LOCK_NB`, `0600`)과
PID·시각·TTL(기본 `600s`) 메타데이터를 사용한다. 잠금을 획득한 새 tick은 중단된 이전
tick의 `processing/` 항목을 `pending/`으로 회수하고 저장된 snapshot과 진행 위치로 재개하며,
종료 경계 직전 `pending/` 재확인으로 teardown race를 완화한다. 실행 중인 유효 프로세스가
있으면 새 consumer는 `already_running`으로 건너뛰고, 죽은 PID나 TTL 초과 hang 락만
`.transcript-drain.reclaim.lock` 이중 확인 후 원자 교체(`os.replace`)로 안전 회수한다.
오래 걸리는 비식별화·분할·조각 POST에서 진행이 관측될 때는 잠금 메타데이터를 갱신해
정상 실행 중인 drain이 TTL만 오래됐다는 이유만으로 회수되지 않게 한다.
정상 해제 시에는 락 파일을 `unlink()`하지 않고 `0`바이트로 truncate한다.

손상된 JSON이나 비-UTF8 파일이 `pending/`에 유입되어 파싱·검증에 실패하더라도
`quarantine_with_failure()`/`requeue_with_failure()`는 재파싱 오류로 크래시하지 않고
원본 바이트 그대로 `quarantine/`으로 격리해 무한 재시도 루프를 차단한다.

`pending/`/`processing/` 항목이 `observed_at` 기준(파싱 불가 시 `st_mtime` fallback)
`--stale-warning-seconds`(기본 `86400s`, 24시간)를 초과하면 `<spool>/.stale-spool-warning.json`
(`0600`, raw 경로·식별자·본문 미포함 aggregate 요약)을 기록하고, 적체가 해소되면
자동 삭제한다. `hook-doctor`는 이 경고 상태 파일과 deprecated drain LaunchAgent 부재를
함께 점검한다.

전송 시작 시 비식별화된 조각 묶음을 capture spool 아래 `outbox/snapshots`에
고정한다. 디렉터리 권한은 `0700`, 파일은 `0600`이다. provider hook은 여전히
locator-only capture request만 만든다. 본문은 drain이 만든 별도 outbox에만 저장한다.

한 tick의 `--max-items`는 capture 처리 수를 제한하고, 별도 part 예산(기본 300)이
POST 시도 수를 제한한다. `--timeout-seconds`는 전체 drain process lifetime이 아니라
각 ingress HTTP 요청의 timeout이다. part 예산을 다 쓰면 다음 조각 위치를 capture request에 원자적으로 기록하고 pending으로
돌려놓는다. 전송 중 원본이 늘어나거나 삭제돼도 해당 capture의 조각은 바뀌지 않는다.

capture 형태는 둘로 나뉜다. 기존 hook capture는 그 시점의 전체 전사를 별도 snapshot으로
만든다. 반면 `hermes-session-reconcile`이 만든 Hermes incremental capture는 monotonic
rowid 범위와 logical duplicate skip set을 가진 disjoint window다. 따라서 Hermes live
세션의 성장분은 전체를 다시 읽지 않고 새 row만 delta로 보낼 수 있다. incremental chunk의
`chunk_id`는 request retry id가 아니라 window selection digest와 redacted source hash를
포함한 content-addressed identity다. 같은 window를 재생성하는 crash-retry나 acked
collision 재계획은 같은 identity로 collapse되며, 최종 중복 제거 authority는 여전히
neurons다. 단 chunk id namespace는 capture 형태 사이에서 다르다. legacy full-snapshot
chunk와 incremental window chunk는 같은 본문이어도 다른 chunk id를 가지므로 upgrade
전환기의 legacy↔incremental overlap은 `ON CONFLICT(chunk_id)`로 collapse되지 않는다.
이 방향의 실패는 loss가 아니라 bounded duplication이다.

모든 capture에는 per-capture transcript byte circuit breaker가 있다. Hermes incremental
window는 drain이 본문을 읽기 전에 scan 시점 byte 추정치로 먼저 거절할 수 있고, 모든
capture는 redacted source를 만든 뒤 exact byte 수가 cap을 넘으면 outbox snapshot을 쓰기
전에 `transcript_bytes_exceeded`로 quarantine한다. 이미 만들어진 snapshot을 재개할 때도
현재 cap을 다시 검사하므로 runtime upgrade 전 큰 snapshot을 계속 POST하지 않는다. 기본값은
32MiB이며 `--max-transcript-bytes` 또는 `DENDRITE_TRANSCRIPT_MAX_BYTES`로 조정한다.

같은 provider session이면서 같은 source locator를 가리키는 pending capture가 여러 개면
drain은 이를 하나의 중복 그룹으로 다룬다. 아직 durable progress가 없으면 가장 최신 capture를 먼저 전송하고, 이미
`delivery.next_part`가 있는 capture가 있으면 더 새로운 중복보다 그 진행 중인 전송을 먼저
끝낸다. 진행 중인 capture가 여러 개면 더 많은 조각을 보낸 capture를 우선한다. 이렇게
계속 커지는 세션의 새 capture가 부분 전송을 계속 뒤로 미는 starvation을 막는다.

time-spaced retry가 있는 capture도 먼저 중복 그룹에 배치해 대표를 고른 뒤 deferred 여부를
판단한다. 선택된 그룹 대표가 아직 due가 아니면 그룹 전체를 그 tick에서 건너뛰고, 절대
같은 그룹의 더 오래된 member로 대체하지 않는다. 이 skip은 해당 그룹에만 적용되므로 서로
독립적인 다른 그룹의 due capture는 계속 진행한다.

전체 전사 capture가 **성공적으로 끝난 뒤에만**, 그 capture보다 오래된 같은 session의
pending full-snapshot 중복은 `delivery_superseded` 메타데이터와 함께 `acked`로 정리하고
해당 stale snapshot을 제거한다. 이 superseded ack는 오래된 capture 본문을 그대로 보냈다는
뜻이 아니라, 전체 전사 capture 의미상 최신 완료본이 그 시점 capture를 대체했다는 뜻이다.
최신 전송이 실패하거나 더 새로운 pending capture가 있거나 source locator가 다르면
supersede하지 않는다. `capture_window`를 가진 Hermes incremental capture는 서로 겹치지
않는 history 조각이므로 이 supersede 규칙에서 항상 제외된다. 최신 window가 먼저 끝나도
이전 window를 대체하지 않고 각자 durable delivery를 완료해야 한다.

각 조각 수락 직후 진행 위치를 기록한다. 중간 실패는 수락되지 않은 조각부터 재시도한다.
서버 수락 뒤 응답이나 checkpoint 기록을 잃으면 같은 본문·idempotency key로 재전송해
기존 ingress 멱등 처리를 사용한다. snapshot 손실·손상, 진행 위치 오류, target 변경은
완료로 표시하지 않고 격리한다.

**모든 조각이 ingress에서 수락된 뒤에만 capture를 ack한다.** 이 ack는 서버 ingress
수락을 뜻하며 최종 색인 완료를 뜻하지 않는다. ack 후 해당 snapshot은 제거한다.
ack와 snapshot 제거 사이에서 프로세스가 죽으면 snapshot 파일이 남을 수 있다.

Hermes incremental capture에는 ack 직전 단계가 하나 더 있다. 마지막 조각이 수락되면
drain은 spool ack보다 먼저 그 window가 배송한 row의 logical key를 cursor
DB(`<spool>/state/hermes-incremental-cursor.sqlite3`, durable delivery ledger)에 기록한다.
reconcile은 enqueue 시점에 key를 쓰지 않으므로, ledger에 있는 key는 항상 server가
durable하게 확인한 row만 가리킨다. ledger 기록이 실패하면 ack하지 않고 retry로 보낸다
(`incremental_ledger_failed_count`로 보고) — acked인데 ledger가 없는 상태는 이
ordering으로 구조적으로 봉쇄된다.

key는 upload 완료 후 live source를 다시 읽은 값이 **아니라**, snapshot build에 사용된
exact rows에서 계산돼 고정(pin)된 값이다. mutable source에서 upload 도중 row가 바뀌면
post-upload 재독은 배송된 bytes가 아니라 그 시점의 현재 내용을 보게 되어 미배송 key를
shipped로 잘못 기록한다. pin은 server로 가는 document metadata가 아니라 hash로 보호되는
snapshot의 top-level local field에 둔다 — control-plane rowid/key 목록이 server에 노출되지
않고 payload도 부풀지 않으며, resume path에서도 같은 값이 복원된다.

pin 검증은 첫 POST보다 반드시 먼저다. pin이 없는 legacy snapshot이나 pin/window 불일치는
`capture_pin_invalid`로 명시적 quarantine된다 — 끝까지 upload하고 나서야 실패하는 최악의
순서를 피하기 위해서다. quarantine된 deterministic window는 scan coverage에 남아 재생성되지
않는다. cover된 row의 회복 경로는: compression clone이 새 rowid로 나타나면 coverage 밖이라
pin 있는 새 window로 capture되고 content-scoped ledger key가 원본 지점도 통과시키는 자연
치유, operator의 entry 삭제(signature 변화로 재scan), operator requeue다. pinless legacy
migration은 사실상 clone 치유나 entry 정리로 수렴한다. deadletter coverage row는 report의
`deadletter_rows_skipped`로 in-flight와 구분돼 운영자가 영구 hole를 볼 수 있다.

drain은 ledger 기록 없이 절대 ack하지 않는다. ledger 쓰기가 실패하면 ack 대신
delivery_state_unavailable retry 경로로 보내고, checkpoint resume 덕분에 재시도는
rePOST 없이 ledger만 수렴시킨다. 따라서 acked인데 ledger가 없는 상태는 발생하지 않으며,
scan-time key 추정으로 key를 입양하는 경로도 없다.

## 로컬 terminal residue retention

`dendrite transcript-drain`은 delivery tick을 마친 뒤 같은 CLI 실행 안에서 각 spool의
로컬 terminal residue만 보수적으로 회수한다. 이것은 server/brain 저장소 lifecycle을
대신하는 것이 아니라, Mac thin-client의 로컬 spool/outbox 적체를 bounded로 유지하는
client 책임이다. server 측 보존·삭제 권위는 계속 `neurons`에 있다.

기본 동작은 켜져 있으며 `--no-spool-retention`으로 끌 수 있다. 세부 상한은
`transcript-drain` flag로만 설정한다(새 환경변수 설정은 없다):

- `--spool-retention-acked-max-age-seconds`(기본 7일): `acked/` terminal 파일의
  최대 terminal-state 나이. 나이 계산은 파일 내용을 읽지 않고 metadata 시각만 사용한다.
- `--spool-retention-acked-max-items`(기본 10,000): spool당 유지할 최대 acked 수.
  age와 count는 모두 적용되므로, cap 초과 시 가장 오래된 terminal 항목부터 제거한다.
- `--spool-retention-orphan-snapshot-min-age-seconds`(기본 24시간): snapshot이
  orphan으로 판명돼도 이 나이가 지나기 전에는 지우지 않는다.
- `--spool-retention-max-items`(기본 200): 한 spool의 한 tick에서 수행하는 residue
  mutation 시도 상한. orphan snapshot을 먼저 처리하고 남은 예산으로 acked를 처리한다.

orphan snapshot 판정은 파일 내용을 읽지 않고 `<request_id>.json` 파일명만 비교한다.
해당 이름이 `pending/`, `processing/`, `quarantine/`, `acked/`뿐 아니라
`retired/`, `stuck-manual/`, `quarantine-dead/` 같은 수동/확장 sibling state 디렉터리를
포함한 어떤 spool state-like 디렉터리에 있으면 보존한다. 상태 열거가 불완전하면
그 run에서는 snapshot을 지우지 않는다. `pending/`, `processing/`, `quarantine/`의
pre-delivery 데이터는 retention 대상이 아니며 절대 삭제하지 않는다.

retention은 delivery hot path를 수정하지 않고 drain CLI 종료 경계에서 실행되며, 각
spool의 기존 `.transcript-drain.lock`을 다시 획득한다. 이미 drain이 실행 중이면
retention은 `already_running`으로 건너뛰고 다음 tick을 기다린다. 반대로 retention이
락을 잡은 동안에는 새 drain이 건너뛰므로 두 작업은 같은 spool에서 겹치지 않는다.
출력은 aggregate count와 controlled status만 포함하며 raw file content, raw path,
request id 같은 raw identifier를 포함하지 않는다.

### 삭제 안전 경계

파괴적 삭제 경계는 다음과 같이 fail-closed로 설계돼 있다.

- **symlink 일괄 거부**: retention은 symlinked spool root를 거부한다. 이는
  `JsonFileSpool`/`DrainLock`이 강제하는 repo invariant와 같은 정책이며, retention만
  예외적으로 symlink를 따라가는 반쪽 지원은 하지 않는다. 거부는 silent skip이 아니라
  `degraded` status와 `symlinked_spool_root` error class로 drain 출력에 표시돼
  운영자가 감지할 수 있다. 볼륨 이사(relocation)가 필요하면 symlink가 아니라
  real path를 배포 config의 spool 경로에 직접 설정한다 — symlink를 둘 이유가 없다.
  같은 정책으로 `outbox` 같은 중간 구성요소가 symlink이면 해당 residue class의
  scan·삭제를 전부 억제하고 `degraded`로 보고한다. in-tree symlink도 예외 없다.
- **scan fail-closed**: scan이 불완전하거나 안전하지 않으면(읽기 실패, symlinked
  residue directory) 그 residue class의 candidate는 비워진다. 부분 scan 증거로는
  아무것도 지우지 않는다. sibling state 열거가 불완전하면 snapshot 삭제 전체가
  멈춘다.
- **lock 상호배제가 race의 해법**: state scan이 non-atomic이라는 문제는 probe
  개선으로 닫지 않는다. retention은 drain lock을 실행 전체 기간 동안 보유하고
  mutation 시도마다 lease를 갱신하므로(reverse TTL race 해소 — retention이 TTL보다
  오래 걸려도 drain이 reclaim하지 못함), 유효 metadata가 live PID를 가리키는 lock은
  TTL과 무관하게 회수하지 않는다. drain은 진행 중 lease를 갱신하고(#76) state move의
  유일한 writer이므로, 이 상호배제가 성립하는 한 scan 도중의 state 전이 race는
  구조적으로 소멸한다.
- **unlink 직전 재확인은 advisory**: orphan candidate마다 unlink 직전에 live
  filesystem을 재probe하지만, 이것은 안전의 근거가 아니라 lock 없이 state를 건드리는
  contract 위반(수동 state surgery 등)에 대한 defense-in-depth다. evidence를 읽을
  수 없으면 있는 것으로 간주해 삭제를 억제한다.

### migrate idempotence tradeoff

`JsonFileSpool.write_json_once()`는 `find_existing()`로 `pending/`, `processing/`,
`acked/`, `quarantine/` 전체에서 같은 파일명(`<request_id>.json`)이 있으면 새 쓰기를
건너뛴다. request id는 provider/event/locator version 등에서 deterministic하게
계산되므로, 이 존재 확인이 `transcript-migrate` 재실행에 대한 사실상의 로컬
idempotence 역할을 해왔다.

retention이 오래된 `acked/` 파일을 지우면 이 로컬 idempotence 증거도 함께 사라진다.
따라서 retention window가 지난 뒤 `transcript-migrate`를 같은 source에 대해 다시
실행하면, 변경되지 않은 세션이 새 pending entry로 re-spool되고 재전송 비용이 발생할
수 있다. 다만 request id는 서버 측 ingress의 idempotency key로도 사용되므로 최종
저장은 중복 제거된다. 로컬 재전송 비용 자체를 없애는 것은 이 변경의 범위가 아니다.

기존 보고 필드 `queued_count`는 해당 tick에서 전체 전송을 마친 capture 수를 유지한다.
`queued_part_count`는 수락된 조각 수, `delivery_pending_count`는 POST 예산 때문에
다음 tick으로 넘긴 capture 수다. 일부 조각만 보낸 tick은 `queued_count=0`일 수 있다.
`delivery_snapshot_created_count`는 새 snapshot을 만든 capture 수,
`delivery_snapshot_resumed_count`는 기존 snapshot/checkpoint를 재사용한 capture 수,
`superseded_pending_count`는 완료된 최신 전송 뒤 정리된 오래된 pending 중복 수다.

## 적용 범위와 기존 누락

이 변경은 새 runtime으로 처리되는 capture부터 적용된다. 예전 runtime이 잘라 보낸
acked 항목을 자동으로 재전송하지 않는다. 진행 중인 세션의 다음 full-snapshot hook은
전체 전사를 다시 읽으므로 그 요청부터 꼬리까지 분할해서 보낸다. Hermes incremental
reconcile 경로는 예외로 cursor 뒤 row만 읽는다. 이미 종료된 세션의 누락 복구는 별도로
범위를 정한 재수집이 필요하다.

부분 전송 중에는 이 형식을 모르는 이전 drain과 같은 spool을 동시에 소비하게 해서는 안 된다.
새 runtime은 저장된 snapshot과 checkpoint를 함께 읽어 재개해야 한다.
