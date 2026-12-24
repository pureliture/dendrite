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

- store 경로 override: `--source-root hermes=/path/to/.hermes` 또는
  `--source-root hermes=/path/to/state.db` (없으면 `HERMES_HOME` → 기본 `~/.hermes`).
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
- cursor는 monotonic `MAX(rowid)`다. established cursor가 있으면 그 뒤의 row만 scan한다.
  store mtime/size는 request identity에 들어가지 않으므로 같은 논리 window를 재실행해도
  같은 request id가 되어 spool write-once dedupe가 동작한다.
- capture window는 기본 최대 4MiB 추정치로 나뉘고 한 run은 기본 최대 25개 window만 만든다.
  다음 run은 commit된 cursor 뒤에서 이어진다.
- logical key는 `message_uid`(미래/호환 schema) → `display_identity`(현재 upstream Hermes
  schema) → physical rowid fallback 순으로 결정한다. 현재 upstream은 compression clone에
  `display_identity` BLOB를 byte-exact하게 복사하므로, active row soft-archive 후 새 rowid로
  append된 clone은 shipped key로 제외된다. drain 시점에도 `capture_window.skip_rowids`에 의해
  clone 본문을 다시 읽지 않는다. identity 값 자체도 cursor state에는 다시 해시해 저장한다.
- active row가 같은 rowid에서 in-place rewrite돼도 재capture하지 않는다. 이는 live context를
  매번 해시하는 비용을 피하기 위한 append-only first-seen 결정이다. 반대로 replacement가 새
  rowid를 받으면 scan에 보이고, stable identity가 같으면 logical dedupe, 새 identity면 새
  window로 capture된다.
- store의 `MAX(rowid)`가 cursor보다 후퇴하면 export/import·repair·교체로 보고 storage
  generation을 올리고 cursor만 0으로 되돌린다. `message_uid`/`display_identity` key는
  generation을 넘어 유지하지만, 둘 다 없는 구 schema의 physical row fallback은 generation 간
  안정성이 없으므로 중복을 감수하고 다시 capture한다(loss 방지 우선).
- disjoint incremental window는 full snapshot이 아니므로 서로 supersede하지 않는다. 최신
  window delivery가 이전 window를 ack 처리해 transcript hole을 만들지 않는다. incremental
  chunk id는 request retry id가 아니라 window 선택 digest와 redacted source hash 기준으로
  content-addressed다.
- cursor DB는 `<spool>/state/hermes-incremental-cursor.sqlite3`에 저장되고 raw session id,
  raw store path, 본문은 저장하지 않는다(hash와 rowid/key만 저장). 파일은 `0600`, 상위 state
  디렉터리는 `0700`이다.
- pending/processing/outbox backlog와 이 run의 예약 추정치를 합산하는 pending-bytes circuit
  breaker가 기본 256MiB다. 열리면 새 capture를 멈추고 `circuit_open`을 보고하지만 보호적
  중단이므로 CLI exit은 0이다. drain은 별도 per-capture transcript cap(기본 32MiB)을 exact
  redacted bytes와 resume path에도 적용한다.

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

기본 `--migration-mode hybrid`는 legacy checkpoint와의 호환을 다음 규칙으로 처리한다.
legacy checkpoint는 dendrite repo 밖 untracked operational reconciler가 쓰던 JSON으로,
기본 경로는 `~/Library/Application Support/AgentKnowledge/hermes-session-reconciler.json`이고
`--legacy-checkpoint`로 바꿀 수 있다. 형식은 profile 이름 아래 session별 `messages` count와
`ended` flag를 가진다.

1. legacy checkpoint의 message count와 현재 active `message_count`가 정확히 같고 compacted/
   summary compression witness가 없으면 기존 history를 이미 보냈다고 보고 현재 rowid/uid를
   baseline으로 채택한다. 이후 성장분만 incremental capture한다.
2. count가 증가·감소했거나 compression witness가 있으면 checkpoint에는 rowid가 없어 안전한
   경계를 계산할 수 없으므로 one-time full backfill을 새 cursor 체계로 enqueue한다.
3. checkpoint가 없거나 읽을 수 없으면 같은 이유로 one-time full backfill이다.
4. `--migration-mode full-capture`는 checkpoint를 무시하고 항상 현재 store를 1회 백필한다.
   `--migration-mode adopt-current`는 기존 history를 보내지 않고 현재 시점만 채택하므로
   operator가 과거 history loss를 명시적으로 수용할 때만 사용한다.
5. cursor DB를 삭제하면 다음 run은 새 baseline이 없으므로 위 migration 규칙을 다시 적용한다.
   legacy checkpoint 파일은 읽기만 하고 갱신하지 않는다.

hybrid adoption은 중복 전송을 줄이기 위한 최적화이고, backfill은 data-loss avoidance를
우선한 보수적 선택이다. 이 전환기에 legacy full snapshot과 incremental window가 server에서
겹칠 수 있다. 현재 neurons worker ledger는 `transcript_chunks`를 `ON CONFLICT(chunk_id)`
upsert로 저장하므로 같은 content-addressed chunk는 collapse되지만, 실제 배포 runtime이 그
버전인지는 roll-out 전에 확인해야 한다.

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
