# 전사 분할 전송과 재시도

긴 세션의 초과 내용을 버리지 않는다. source adapter는 전체 전사를 읽어
비식별화하고, thin shipper가 이를 여러 `conversation_chunk`로 나누어 기존
`POST /v1/ingest/enqueue` 계약으로 보낸다. provider별 의미 해석이나 서버 측
세션 조립·색인 책임은 Neurons에 있다.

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
새 hook으로 생긴 다음 capture는 그 시점의 전체 전사를 별도 snapshot으로 만든다.
capture 사이의 delta 전송이나 서버 측 snapshot 선택 정책은 이번 변경에 포함하지 않는다.

같은 provider session이면서 같은 source locator를 가리키는 pending capture가 여러 개면
drain은 이를 하나의 중복 그룹으로 다룬다. 아직 durable progress가 없으면 가장 최신 capture를 먼저 전송하고, 이미
`delivery.next_part`가 있는 capture가 있으면 더 새로운 중복보다 그 진행 중인 전송을 먼저
끝낸다. 진행 중인 capture가 여러 개면 더 많은 조각을 보낸 capture를 우선한다. 이렇게
계속 커지는 세션의 새 capture가 부분 전송을 계속 뒤로 미는 starvation을 막는다.

전송이 **성공적으로 끝난 뒤에만**, 그 capture보다 오래된 같은 session의 pending 중복은
`delivery_superseded` 메타데이터와 함께 `acked`로 정리하고 해당 stale snapshot을 제거한다.
이 superseded ack는 오래된 capture 본문을 그대로 보냈다는 뜻이 아니라, 전체 전사 capture
의미상 최신 완료본이 그 시점 capture를 대체했다는 뜻이다. 최신 전송이 실패하거나 더
새로운 pending capture가 있거나 source locator가 다르면 supersede하지 않는다.

각 조각 수락 직후 진행 위치를 기록한다. 중간 실패는 수락되지 않은 조각부터 재시도한다.
서버 수락 뒤 응답이나 checkpoint 기록을 잃으면 같은 본문·idempotency key로 재전송해
기존 ingress 멱등 처리를 사용한다. snapshot 손실·손상, 진행 위치 오류, target 변경은
완료로 표시하지 않고 격리한다.

**모든 조각이 ingress에서 수락된 뒤에만 capture를 ack한다.** 이 ack는 서버 ingress
수락을 뜻하며 최종 색인 완료를 뜻하지 않는다. ack 후 해당 snapshot은 제거한다.
ack와 snapshot 제거 사이에서 프로세스가 죽으면 snapshot 파일이 남을 수 있다.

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

- **symlink containment**: spool root는 재배치 symlink일 수 있다(운영 배포가 이
  구성을 사용). root를 먼저 realpath로 resolve하고, `acked/`와 `outbox/snapshots/`도
  모든 중간 구성요소를 따라가 fully resolve한 뒤 resolved root 아래 containment를
  검증한다. 어느 한 구성요소라도 root 밖으로 나가면(`outbox`가 외부를 가리키는 경우
  포함) 해당 residue class의 scan과 삭제를 전부 억제하고 `degraded`로 보고한다.
  root 안에 머무는 symlink는 허용한다. unlink 직전에 parent 경로를 다시 resolve해
  scan 시점과 같은지 확인하므로, scan 이후 중간 구성요소가 symlink로 교체된 경우도
  race skip된다.
- **scan fail-closed**: scan이 불완전하거나 안전하지 않으면(읽기 실패, symlinked
  residue directory, containment 실패) 그 residue class의 candidate는 비워진다.
  부분 scan 증거로는 아무것도 지우지 않는다. sibling state 열거가 불완전하면
  snapshot 삭제 전체가 멈춘다.
- **unlink 직전 재확인**: state scan은 여러 디렉터리를 순차로 보는 non-atomic
  snapshot이므로, orphan candidate마다 unlink 직전에 live filesystem을 다시 probe해
  `<request_id>.json`이 어떤 state-like 디렉터리에도 없는지 확인한다. evidence를
  읽을 수 없으면 있는 것으로 간주해 삭제를 억제한다.
- **lock 상호배제**: drain은 진행 중 lease를 갱신하므로(#76) active drain의 lock은
  TTL이 만료되지 않는다. retention은 추가로, 유효 metadata가 live PID를 가리키는
  lock은 TTL 만료 여부와 무관하게 회수하지 않고 `already_running`으로 건너뛴다.
  hang 후 resume되는 drain과의 residual race는 위 unlink 직전 재확인이 닫는다.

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
acked 항목을 자동으로 재전송하지 않는다. 진행 중인 세션의 다음 hook은 전체 전사를
다시 읽으므로 그 요청부터 꼬리까지 분할해서 보낸다. 이미 종료된 세션의 누락 복구는
별도로 범위를 정한 재수집이 필요하다.

부분 전송 중에는 이 형식을 모르는 이전 drain과 같은 spool을 동시에 소비하게 해서는 안 된다.
새 runtime은 저장된 snapshot과 checkpoint를 함께 읽어 재개해야 한다.
