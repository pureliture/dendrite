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
기록하지 않고 `unresolved-hermes-<hash8>`로 격리한다. `--project`는 operator가 명시적으로
유효한 프로젝트를 override할 때만 쓰고 provider/profile 자체명은 fallback으로 쓰지 않는다.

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
