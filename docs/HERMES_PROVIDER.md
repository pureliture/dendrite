# Hermes Provider Capture

`dendrite`에서 Hermes agent 세션을 capture 대상 provider로 다루는 방법과 안전
경계를 정리한다. `dendrite`는 Mac thin-client이며 session-memory build/promote, GC,
backend write 같은 server/brain 책임은 갖지 않는다(그건 `neurons`).

## Hermes가 다른 provider와 다른 점

Hermes Agent(Nous Research)는 profile별 SQLite store에 세션을 저장한다.

- default profile 위치: `~/.hermes/state.db`
- named profile 위치: `~/.hermes/profiles/<profile>/state.db`
- override: 환경변수 `HERMES_HOME` → `$HERMES_HOME/state.db`
- 동반 파일: `state.db-wal`, `state.db-shm`
- 테이블: `sessions`, `messages` 등

codex/claude/gemini/antigravity는 세션마다 `*.jsonl` 파일을 쓰지만 Hermes는 DB 하나에
profile별 세션을 담는다. `dendrite`는 같은 `provider=hermes` 아래에서도 `hermes_profile`,
`agent_id`, `session_id_hash`를 profile별로 분리한다.

## 통합 방식: source adapter 인터페이스 1개

dendrite는 provider 소스를 읽어 redacted transcript 문서(`conversation_chunk`)로
보내는 일을 **하나의 source adapter 인터페이스**로 처리한다.

- `JsonlSourceAdapter` (codex/claude/gemini/antigravity): `.jsonl` 파일을 텍스트로 읽어 redact.
- `HermesSqliteSourceAdapter` (hermes): profile별 `state.db`를 **read-only/immutable**로 열어
  해당 세션의 메시지만 조회 → redact.

두 adapter 모두 같은 `conversation_chunk`를 만들어 보내므로, Hermes도 다른 provider와
**동일한 형태로 neurons에 전송**되고 neurons는 그대로 수용한다(별도 수정 불필요).

- capture는 다른 provider처럼 **locator-only**다(store 경로만 기록, 본문은 capture 시점에
  읽지 않음). 본문 읽기는 drain(thin shipper) 시점에 adapter가 한다.
- Hermes adapter는 store를 **read-only/immutable**로만 연다: 쓰기 없음, WAL checkpoint
  유발 없음. 읽기 불가/스키마 불일치는 quarantine(크래시 아님).

## Enable 방법

Hermes는 hook이 있다(공식 docs): shell hook을 `~/.hermes/config.yaml`에 등록해 세션종료
이벤트(`on_session_end`)에 명령을 실행할 수 있고, stdin JSON에 `session_id`/`cwd`를 준다
(transcript/DB 경로는 주지 않으므로 dendrite가 store를 해석). 다른 provider와 동일하게
hook 자동설치는 deferred(operator 수동 연결), capture는 hook 또는 explicit invocation으로 동작.

### 1) capture (locator-only spool)

```bash
echo '{"hook_event_name":"on_session_end","session_id":"<id>","transcript_path":"'$HOME'/.hermes/state.db","workspacePaths":["'$HOME'/Projects/your-project"]}' \
  | uv run python -m dendrite transcript-capture \
      --provider hermes \
      --spool "$HOME/.local/state/dendrite/capture-spool" \
      --stdin-json
```

store 경로를 payload에 주지 않으면 dendrite가 `HERMES_HOME` → `--hermes-profile` →
`~/.hermes/state.db` 순으로 해석한다(존재할 때만). locator 키 우선순위:
`hermes_db_path`/`state_db_path`/`session_db_path`/`transcript_path`/`source_locator` →
`HERMES_HOME` → `--hermes-profile` → 기본 경로.

project 라벨은 payload workspace/cwd 또는 worktree에서 먼저 결정한다. 첫 유효한
workspace-backed capture는 spool 내부 private state에 세션 정본 project로 고정되고,
이후 workspace가 없거나 profile home/provider storage에서 capture돼도 같은 세션에는 그
정본을 재사용한다. workspace 근거와 정본이 모두 없으면 `hermes`/profile명을 project로
기록하지 않는 대신 closed-vocabulary agent operations 라벨을 사용한다. default profile은
`ops-hermes`, named profile `<profile>`은 `ops-<profile>`이다. 이 fallback은 sticky state에
기록하지 않으므로 이후 실제 workspace evidence가 나타나면 그 project가 첫 workspace-backed
sticky record가 된다. `--project`는 operator가 명시적으로 유효한 프로젝트를 override할 때만
쓰고 provider/profile 자체명은 fallback으로 쓰지 않는다.

named profile hook 예시:

```bash
uv run python -m dendrite transcript-capture \
  --provider hermes \
  --hermes-profile metis \
  --spool "$HOME/.local/state/dendrite/capture-spool" \
  --stdin-json
```

### 2) drain (ship)

```bash
uv run python -m dendrite transcript-drain --once \
  --capture-spool "$HOME/.local/state/dendrite/capture-spool" \
  --ingress-url "http://<approved-ingress-host>:18080"
# hermes 항목은 state.db를 read-only로 읽어 conversation_chunk로 전송된다.
```

### 2c) 벌크 마이그레이션 (과거 세션 백필)

기존에 쌓인 Hermes 세션을 보낼 때는 `transcript-migrate`를 쓴다. jsonl provider와 달리
Hermes는 default와 named profile의 `state.db`를 read-only로 열거해 세션별 locator-only
request를 spool하고, 이후 `transcript-drain`이 세션별 `conversation_chunk`로 ship한다.
이번 scope에서 전체 live backfill은 운영 gate 밖에 두고, profile별 dry-run과 bounded smoke부터
사용한다.

```bash
# 1) 먼저 안전하게 세션 수만 확인 (read-only, 아무것도 안 보냄)
uv run python -m dendrite transcript-migrate --spool "$HOME/.local/state/dendrite/capture-spool" \
  --provider hermes --dry-run
# -> by_provider.hermes.profiles.<profile>.found = profile별 세션 수

# 2) profile별 일부만 스모크 (--limit)
uv run python -m dendrite transcript-migrate --spool "$HOME/.local/state/dendrite/capture-spool" \
  --provider hermes --hermes-profile metis --limit 1

# 3) drain으로 세션별 conversation_chunk ship
uv run python -m dendrite transcript-drain --once \
  --capture-spool "$HOME/.local/state/dendrite/capture-spool" \
  --ingress-url "http://<approved-ingress-host>:18080"
```

- store 경로 override는 `--source-root hermes=/path/to/.hermes` 또는
  `--source-root hermes=/path/to/state.db` 형식이며, 미설정 시 `HERMES_HOME` 또는
  기본 `~/.hermes`를 사용한다. 경로는 신뢰 root 안에 있어야 하고 custom 위치는
  `HERMES_HOME`을 먼저 설정해야 한다.
- `session_id_hash`는 `provider:profile:session_id` 기준으로 계산되어 서로 다른 profile의 같은
  raw session id가 충돌하지 않는다.
- drain metadata의 `agent_id`는 `hermes-<profile>-transcript-capture` 형태다.
- **멱등(주의)**: re-run 멱등은 **store 상태가 그대로일 때** 성립한다. `locator_version_hash`가
  세션별이 아니라 `state.db` 파일 전체(mtime:size) 기준이라, 마이그레이션 사이에 **아무 세션에
  턴이 추가되면 모든 세션이 다시 spool**된다(낭비지만 손상 아님; 변하지 않은 세션은 ship 단계의
  content_hash 멱등으로 흡수됨). 마이그레이션 중에는 **Hermes 동시 쓰기를 피하는** 것이 좋다.
- Hermes non-dry-run migration은 `--limit` 없는 unbounded spool을 거부한다. 대용량 store는 profile별
  bounded batch로 나눠 처리한다.
- 열거는 read-only/immutable(쓰기·checkpoint 없음), report는 카운트만(원경로/세션id/내용 미출력).
- **라이브 전송 선행조건(cross-repo)**: 자란 세션을 재전송하면 같은 `session_id_hash`에 대해
  더 긴 `conversation_chunk`가 기존 것과 겹친다(현재 `supersedes=""`). 실제 neurons로 라이브
  전송하기 전에 neurons 측 overlap/supersede 해석 규칙(latest-wins/supersede 등)을 먼저 정해야
  중복 누적을 막는다. dendrite는 client half까지만 책임진다.

### 2d) cursor/incremental reconcile (live 세션의 기본 capture 경로)

`hermes-session-reconcile`은 hook이 놓친 성장분이나 장수 live 세션을 다시 보낼 때
전체 `state.db`를 반복해 읽지 않도록 만든 canonical reconciler다. 기존 operational
스크립트는 dendrite repo 밖의 untracked 배포물이었으므로, 새 배포에서는 이 command를
canonical source로 사용하고 기존 주기 작업을 같은 schedule 자리에 교체한다.

```bash
# 먼저 카운트만 확인한다. cursor/spool 파일을 만들지 않는다.
uv run python -m dendrite hermes-session-reconcile \
  --spool "$HOME/.local/state/dendrite/capture-spool" \
  --dry-run --no-drain

# 실제 capture enqueue + approved ingress가 있으면 detached one-shot drain.
uv run python -m dendrite hermes-session-reconcile \
  --spool "$HOME/.local/state/dendrite/capture-spool" \
  --ingress-url "http://<approved-ingress-host>:18080"

# 특정 profile만 스모크.
uv run python -m dendrite hermes-session-reconcile \
  --spool "$HOME/.local/state/dendrite/capture-spool" \
  --hermes-profile metis --dry-run
```

동작 의미는 다음과 같다.

- scan은 본문을 읽지 않고 rowid, byte length 추정치, stable identity 메타데이터만 읽는다.
  본문은 기존과 동일하게 drain 시점 read-only adapter가 redaction 후 읽는다.
- **cursor DB는 durable delivery ledger다.** reconcile은 window를 enqueue만 하고 shipped
  key를 쓰지 않는다. key는 drain이 그 window의 마지막 chunk에 대한 ingress ack를 받은
  시점에만 기록되고, drain은 ledger 기록 없이 절대 ack하지 않는다. 기록이 실패하면
  ack 없이 retry 경로로 보내 checkpoint resume으로 수렴한다(rePOST 없음). 따라서
  acked인데 ledger가 없는 상태는 구조적으로 발생하지 않는다.
- cursor watermark 자체는 reconcile scan이 소유한다. scan은 rowid 순서에서 연속으로
  durably shipped인 row까지만 cursor를 전진하고, established cursor 뒤만 scan한다.
  store mtime/size는 request identity에 들어가지 않으므로 같은 논리 window를 재실행해도
  같은 request id가 되어 spool write-once dedupe가 동작한다.
- capture window는 기본 최대 4MiB 추정치로 나뉘고 한 run은 기본 최대 25개 window만 만든다.
  단, 한 row가 cap보다 크면 그 row 하나로 이루어진 초과 segment가 만들어질 수 있다
  (single-row exception). 최종 방어선은 drain의 per-capture transcript cap(기본 32MiB)이다.
- **spool coverage는 scan에서 제외하되, optimistic key 억제는 pending/processing으로
  한정한다.** 네 상태(pending/processing/quarantine/acked) 모두 window rowid 범위(같은
  storage generation 한정)를 재계획하지 않는 점은 같다 — 미배송 window의 reshape 중복과
  dead-letter/cursor 유실 상태의 재생성 amplification을 막기 위해서다. 그러나 compression
  clone을 duplicate로 skip시키는 optimistic 억제는 pending/processing row에만 적용한다.
  delivery가 실제로 진행 중이라는 전제가 성립하는 상태가 그것뿐이기 때문이다.
  quarantine(deadletter) row를 억제하면 이중 capture를 막는 것이 아니라 clone 치유를
  막는다: compression이 row를 새 rowid에 clone하면 clone은 coverage 밖이라 capture될 수
  있고, clone의 content-scoped key가 ledger에 기록되면 scan이 원본 row 지점도 shipped로
  분류해 cursor가 hole을 통과한다. 원본은 delivery된 적이 없으므로 clone의 1회 배송은
  duplicate가 아니라 정확한 회복이다.
- deadletter coverage row는 report의 `deadletter_rows_skipped`로 in-flight
  (`inflight_rows_skipped`)와 구분해 보고한다. retry_exhausted(장기 ingress 장애)처럼
  row 자체는 deliverable한 dead-letter는 operator requeue(`--requeue-recoverable-quarantine`),
  entry 삭제, 또는 clone 치유로 회복되며, 이 count가 영구적으로 0이 아니면 운영자가
  hole를 인지해야 한다는 신호다. acked row는 delivery가 확인된 row이므로 제외해도 loss가
  아니며, acked entry가 retention/operator 정리로 사라지면 signature가 바뀌어 자연스럽게
  재capture되고 server-side idempotency가 중복을 흡수한다. acked인데 ledger가 없는 충돌은
  scan-time key 추정으로 입양하지 않고 count만 남긴다(`acked_collision_count`).
- **위협 모델**: 정상 세계에는 in-place rewrite가 **존재한다**. 다만 정상 세계의
  rewrite는 대부분 scan-visible 원본을 남기거나 cursor보다 새 row에서 일어난다.
  이 조건 아래서는 cursor-at-ack + pinned identity만으로 loss-free가 구조적으로
  성립하며 detection machinery가 필요없다. upstream 정상 경로의 rewrite는 세 종류다:

  | 경로 | 발동 | pre-rewrite 원본 | loss 위험 |
  |---|---|---|---|
  | proactive tool-result prune (`rewrite_pruned_rows`) | 자동 — tool round 후/turn 시작 시 | **scan-visible**: 새 rowid에 archived twin으로 보존 | 없음 — twin이 새 rowid append라 scan이 capture |
  | `set_user_message_content`(@-file expansion 등) | 정상 turn pipeline | 없음(twin 없이 덮어씀) | 사실상 없음 — submit 직후 수 초 안의 brand-new row만 대상이라 cursor 아래일 수 없는 경우가 지배적 |
  | flush-repair(`transcript_repair` — blank assistant row 채우기, drift 교정) | 정상 write pipeline | 없음 | **있음 — 명시적 residual risk**. already-shipped row에도 닿을 수 있고 timing 보호가 없다 |

  prune rewrite는 원본을 archived twin(`active=0`)으로 새 rowid에 INSERT하고 원래
  rowid가 교정본을 가지므로, byte-exact 원본은 scan이 새 append로 capture한다 —
  append-only 세계와 동치다. prompt expansion rewrite는 cursor가 따라잡기 전의 최신
  row에서만 일어나므로 교정본이 그대로 capture된다.
- **flush-repair는 정상 세계의 유실 채널이다.** interrupted stream의 blank assistant
  row를 후속 flush가 in-place로 채우거나, live/durable drift를 교정할 때 twin 없이
  content가 바뀐다. 이 row가 이미 shipped 상태면(cursor 아래면) server는 오래된
  durable projection을 영구히 유지하고 교정본은 어떤 scan에도 보이지 않는다. 빈도는
  낮다(stream interrupt + blank flush가 reconcile scan과 경주해야 함)고 영향은
  교정 한 건의 내용 차이에 한정된다. 이 위험을 감수하는 것이 proportional한 이유:
  검출은 client-side에서 원리상 불가능하고(file identity와 rowid 순서를 보존하는
  in-place mutation이므로), 추측 검출 machinery는 상태 기계 복잡성이 crash-ordering
  결함을 더 많이 생산하며, 완전한 해결은 upstream durable generation/mutation token
  뿐이다. token이 도입되면 구조적 신호 자리에 대체할 수 있다.
- storage generation 검출은 구조적 신호 두 가지다: store file identity(inode/birthtime)
  교체와 `MAX(rowid)` 후퇴. 둘 다 metadata 비교라 비용이 0에 수렴하며, export/import,
  restore, rebuild 같은 교체형 이벤트를 잡는다. reset은 scan보다 먼저 하나의 durable
  transaction으로 commit되므로 scan failure/crash가 reset 결정을 지우지 못한다.
- **bounded detection residual risk 요약**: (a) flush-repair를 포함해 file identity와
  rowid 순서를 모두 보존하는 in-place content mutation은 client-side에서 원리상 검출할
  수 없다 — admin/recovery 급 수동 도구도 같은 채널을 쓴다. (b) `message_uid`는 content
  identity가 아니라 message identity라 key로 쓰지 않는다 — upstream schema에 존재하지만
  같은 uid 아래 content가 바뀌면 rewritten 본문을 가리므로 의도적으로 배제한다.
  uid-only schema는 rowid fallback으로 degrade한다(중복 감수, loss 회피).
- reset 시 generation을 올리고 cursor만 0으로 되돌린다. content-derived stable key는
  generation을 넘어 유지해 dedupe가 계속 동작하지만, physical fallback은 generation 간
  안정성이 없어 폐기하고 다시 capture한다(loss 방지 우선). parked 증거는
  generation-scoped라 reset 시 이전 generation 것은 정리된다.
- logical message key는 `display_identity` → physical rowid fallback 순이다.
  `display_identity`는 upstream이 content에서 유도하는 digest라 compression clone이
  byte-exact하게 복사하는 이상 clone dedupe의 primary key다. drain 시점에도
  `capture_window.skip_rowids`에 의해 clone 본문을 다시 읽지 않는다. identity 값
  자체도 cursor state에는 다시 해시해 저장한다. `message_uid`는 의도적으로 쓰지
  않는다 — uid는 content identity가 아니라 message identity라서 같은 uid 아래
  content가 바뀌는 비정상 mutation에서 rewritten 본문을 가린다. uid만 있는 schema는
  rowid fallback으로 degrade한다(중복은 감수, loss는 회피).
- 단일 row 추정치가 transcript cap을 넘으면 어떤 window로도 drain을 통과할 수 없으므로
  scan 시점에 계획에서 제외한다. 이때 silent skip이 아니라 **명시적 parked(tombstone)
  상태**로 cursor DB에 기록하고 cursor는 그 지점을 지나간다. 그래야 뒤쪽이 모두
  delivered돼도 scan이 settle하고 amplification이 없다. reconcile은 매 run tombstone을
  현재 identity 기준으로 재평가한다: cap이 올라가 통과 가능해지면 targeted single-row
  window로 capture를 재개하고, 현재 content가 delivered됐으면 tombstone을 거둔다
  (`unparked_rows_count`). row 자체가 사라진 경우는 delivery 없는 abandonment이므로
  별도 count(`parked_rows_missing_count`)로 보고해 유실 은닉과 구분한다. 추정치는
  scan과 정확히 같은 `content + role + 128`식을 쓴다. interleaved oversized row는
  window 범위에 끼면 skip_rowids에 기록해 drain이 본문을 읽지 않게 하고, skip set이
  20,000을 넘는 compression churn에서는 window를 거기서 닫아 분할할 뿐 reconcile
  전체가 죽지 않는다.
- **scan backoff**: 입력(store max rowid, shipped key 통계, spool coverage, cap 설정)이
  정적이면 상세 metadata scan을 geometric하게 드문다(최대 16 run 간격). drain 장기
  중단이나 dead-letter hole이 생겨도 매 run hole부터 tail을 재scan하지 않는다. 새 row
  append, delivery 완료, spool 상태 변화, cap 변경은 모두 signature를 바꾸므로 scan이
  즉시 재개된다. tombstone 재평가는 상세 scan과 무관하게 매 run 실행한다(point query만 쓴다).

#### compression 두 경로와 session 경계

upstream Hermes compression에는 두 경로가 있다.

1. **in-place compaction(`archive_and_compact`, 현재 기본)**: 같은 session 안에서 active
   row를 soft-archive하고 summary와 tail clone을 새 rowid로 append한다. clone은 payload
   column을 byte-exact하게 복사하므로 `display_identity`가 같고, 위 logical dedupe가
   재전송을 막는다. 이 경로가 이 설계의 primary compression 대상이다.
2. **child-session rotation(`publish_compression_child`)**: parent session을
   `end_reason='compression'`으로 닫고 tail clone을 **새 session id**에 넣는다. cursor와
   dedupe state는 session-scoped이므로 child는 새 capture session으로 취급되고, 첫 window에
   clone된 tail이 다시 포함된다. 이 중복은 의도된 보수적 선택이다: server의 session 조립은
   `session_id_hash` 단위이므로, lineage 연결 없이 cross-session dedupe를 하면 child
   session의 tail context가 통째로 빠질 수 있다. clone은 active tail만이므로 중복 크기는
   작게 bounded된다. lineage-aware dedupe(parent session id를 따라가는 논리 session 병합)가
   필요하면 neurons의 cross-session 조립 규칙과 함께 별도 설계로 다룬다.

#### migration/interop

새 cursor 체계의 첫 run은 **항상 one-time incremental full backfill**이다. legacy
checkpoint(untracked operational reconciler의 JSON)는 capture request를 spool에 enqueue한
직후 기록되므로 server 도달의 delivery 증명이 아니다. count equality로 history를 채택하면
legacy snapshot이 아직 in-flight이거나 cap에 걸려 quarantine된 세션에서 영구 hole이 생길 수
있으므로, 이 체계는 checkpoint adoption 경로를 아예 갖지 않는다. 중복 비용은 감수하고
hole은 만들지 않는 방향이다.

- `--adopt-current`는 operator가 과거 history loss를 명시적으로 수용할 때만 쓰는 opt-in이다.
  현재 row를 shipped로 채택하고 backfill을 생략한다.
- cursor DB를 삭제하면 다음 run은 delivery evidence가 없으므로 역시 full backfill로
  시작한다. acked window는 scan coverage로 제외되므로 amplification 없이 유지되고,
  acked entry가 정리되면 재capture가 진행돼 ledger가 정상 경로로 재건된다. scan-time
  key 추정 입양은 배송 증명이 아니므로 하지 않는다.
- **chunk-id namespace 주의**: incremental chunk는 `provider:session:window:<digest>...`
  namespace, legacy full-snapshot chunk는 `session:request_id...` namespace다. 같은
  본문이어도 chunk id가 다르므로 neurons ledger의 `ON CONFLICT(chunk_id)` upsert는
  legacy↔incremental overlap을 collapse하지 **않는다**. collapse가 동작하는 범위는
  incremental 내부의 deterministic retry(window digest 동일)뿐이다. 따라서 upgrade 직후
  one-time backfill은 server에 실제 중복 chunk를 만들 수 있으며, 이 비용은 배포 계획에서
  budget해야 한다. 반대로 방향은 없다: dedupe 실패는 중복이지 loss가 아니다.
- 배포 시점에 구버전 drain이 처리 중인 거대 legacy snapshot이 in-flight일 수 있다. 새
  32MiB cap은 resume path에도 적용되므로 그런 snapshot은 첫 새 drain tick에서
  `transcript_bytes_exceeded`로 quarantine된다. 이것은 loss가 아니다: incremental
  backfill이 같은 content를 rowid window로 다시 capture한다. quarantine된 거대
  snapshot은 operator가 확인 후 정리하면 된다.

### 3) hook plan (non-mutating, deferred)

```bash
uv run python -m dendrite provider hook-plan --provider hermes --action install
```

Hermes는 source contract가 아직 runtime-verified로 승격되지 않았으므로 `planned_status`는
`blocked_source_unproven`이며 어떤 config도 자동 변경하지 않는다(`mutation_performed: false`).
출력에는 profile별 readiness aggregate와 command shape가 포함되지만 raw config, raw private path,
raw session id는 포함하지 않는다.

### 원본(raw) catch-up 안전망 (`raw-archive-catchup`)

`on_session_end` hook이 놓친 hermes 세션은 원본 DB에서 지워지면 복구할 수 없다.
Hermes 자체 prune(`hermes_state_maintenance.prune_sessions`, 자동 maintenance 포함)은
기본적으로 90일 지난 종료 세션을 삭제한다. 그래서 주기적으로 profile DB를 열거해
raw spool에 아직 없는 세션만 locator-only로 spool하는 catch-up을 둔다
(설계 §5.3 "훅이 놓친 항목은 다음 세션 시작 catch-up 또는 다음 세션 종료 훅에서 복구").

```bash
# 먼저 spool할 항목 수만 확인 (아무것도 쓰지 않음)
uv run python -m dendrite raw-archive-catchup \
  --spool "$HOME/.local/state/dendrite/raw-archive-spool" \
  --hermes-home "$HOME/.hermes" --dry-run

# 실제 catch-up (기본 --limit 500: 한 번에 새로 spool하는 세션 수 상한)
uv run python -m dendrite raw-archive-catchup \
  --spool "$HOME/.local/state/dendrite/raw-archive-spool" \
  --hermes-home "$HOME/.hermes"

# 특정 profile만
uv run python -m dendrite raw-archive-catchup \
  --spool "$HOME/.local/state/dendrite/raw-archive-spool" \
  --hermes-profile metis
```

- 열거는 read-only(`enumerate_hermes_sessions`), 본문은 읽지 않고 locator만 spool한다.
  drain은 기존 `raw-archive-drain` 경로 그대로다.
- **dedupe 범위**: pending/processing뿐 아니라 acked/quarantine에 있는 세션도
  known으로 본다. `RawArchiveSpool.enqueue` 자체는 pending/processing만 dedupe하므로,
  acked를 known으로 보지 않으면 주기 실행이 이미 전송된 세션을 끝없이 재spool한다.
  주의: ack 이후 자란 세션은 catch-up이 재수집하지 않는다(세션 종료 hook이 1차 경로).
  영구 실패(quarantine) 세션은 `raw-archive-quarantine requeue` 후 pending이 되어
  known으로 잡힌다.
- `--limit`(기본 500)를 넘으면 `truncated: true`를 보고하고 중단한다. 첫 실행은
  과거 bulk와 겹칠 수 있으므로 dry-run으로 먼저 규모를 확인한다.
- report는 profile별 카운트와 safe token만 낸다(원경로·raw session id·본문 미출력).
  세션 하나가 거부돼도 전체 실행은 중단하지 않고 `rejected`로 센다.

트리거 방법 (원문 수집 LaunchAgent 금지 결정에 따라):

1. **다음 세션 시작 hook (권장)**: hermes `on_session_start` hook에 기존
   `transcript-catchup`와 함께 아래를 건다(operator 수동 승인 후 live config 반영;
   이 repo의 hook-plan은 아직 transcript lane만 계획하므로 raw argv를 직접 추가한다).

   ```yaml
   hooks:
     on_session_start:
       - matcher: ""
         command: "dendrite raw-archive-catchup --spool <private-raw-spool> --non-fatal"
         timeout: 30
   ```

2. **Paseo schedule/heartbeat**: 주기 agent prompt로 위 명령을 실행하게 한다.
   무인 실행 시 `--non-fatal` 또는 report의 `status` 확인을 전제로 한다.
3. **다음 세션 종료 hook 확장**: `dendrite-capture-dispatch`가 단일 payload만
   전달하므로, dispatcher에 catch-up 단계를 붙이는 확장은 별도 작업으로 남긴다.

## 안전 경계 (반드시 지킨다)

- Hermes DB는 **read-only/immutable**로만 연다. write/delete 금지, WAL checkpoint 유발 금지.
- raw transcript body, 원 store 경로, raw session_id, token/cookie/bearer, dataset_id/
  document_id를 stdout/report/public metadata로 출력하지 않는다(원경로·raw session_id는
  private spool에만 남는다).
- shipper는 approved ingress endpoint(`POST /v1/ingest/enqueue`)만 사용한다. URL에
  credential을 넣지 않는다.
- session-memory build/promote, GC, backend write는 dendrite가 하지 않는다(neurons 소유).

## 샘플 설정

provider hook을 직접 설치할 때 사용할 수 있는 argv 형태(예시; 실제 설치는 operator 승인 후
수동, `~/.hermes/config.yaml`의 shell hook):

```yaml
hooks:
  on_session_end:
    - matcher: ""
      command: "dendrite transcript-capture --provider hermes --hermes-profile <profile> --spool <private-capture-spool> --stdin-json --non-fatal"
      timeout: 5
```

환경변수:

```bash
# Hermes store 위치 override (기본 ~/.hermes/state.db, named profile은 ~/.hermes/profiles/<profile>/state.db)
export HERMES_HOME="$HOME/.hermes"
```

## 미검증 사항

- Hermes SQLite 스키마(테이블/컬럼명)는 공식 session-storage 문서 기준 가정이며, adapter는
  컬럼 존재에 tolerant하게 구현됐다. 실제 Hermes 설치 대상 live-smoke 후 contract를
  `source_locator_verified`로 승격할 수 있다.
