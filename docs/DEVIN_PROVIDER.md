# Devin CLI provider (phase 1, synthetic-only)

이 문서는 local Devin CLI `Stop` hook을 dendrite의 locator-only capture로 연결하기 위한
운영자 메모다. 현재 계약은 synthetic fixture 기준 Phase 1이며 실제 hook 설치나
production 사용 승인을 의미하지 않는다.

## 범위

- 지원 이벤트는 `Stop`뿐이다.
- hook stdin에서는 `session_id`와 `prompt_id`만 opaque token으로 사용한다.
  `cwd`, `text`, `last_assistant_message` 등 본문성 필드는 저장하지 않는다.
- capture는 session DB 경로를 stdin에서 받지 않는다. dendrite는 trusted process
  environment만 사용해 `sessions.db`를 찾는다.
- drain 시 `DevinSqliteSourceAdapter`가 같은 trusted 경로를 다시 검증한 뒤 read-only
  SQLite로 active main chain만 읽고, redacted `conversation_chunk`를 기존 ingress로 보낸다.
- backfill/migration과 Pi provider는 이 Phase 1 범위가 아니다.

## session DB 위치

기본 위치는 XDG data home 아래의 Devin CLI session history DB다. XDG 값이 없으면
사용자 홈의 standard data directory를 사용한다. Devin CLI 3000.16.16부터는
`DEVIN_SESSIONS_DIR`가 session history DB directory를 바꾼다.

`DEVIN_SESSIONS_DIR`를 쓰는 경우 실제 DB는 `<override>/cli/sessions.db`다.

- 값은 절대 경로여야 한다.
- hook capture 프로세스와 drain 프로세스가 같은 값을 공유해야 한다. 값이 다르면
  adapter는 trusted locator 불일치로 fail-closed 한다.
- DB, `-wal`, `-shm` 및 trusted root 아래 store parent(`cli` 포함)에 symlink가 있으면 거부한다.
- 실제 smoke는 운영자의 일반 private DB가 아니라 전용 절대 `DEVIN_SESSIONS_DIR`를
  사용해야 한다.

## hook plan

`dendrite provider hook-plan --provider devin --action install`은 non-mutating
plan만 출력한다. 계획상의 project-level 파일은 `<project>/.devin/hooks.v1.json`뿐이며,
managed entry는 `Stop` command hook에 capture argv와 stdout discard(`>/dev/null`)를
둔다. dendrite는 이 plan을 출력할 때 provider config를 쓰거나 global hook을 설치하지
않는다.

## redaction과 fail-closed 정책

- adapter는 marked user input과 `phase == "final_answer"`인 assistant message만
  `user: ...` / `assistant: ...` 형태로 만든다. 다만 최신 native evidence에 맞춰
  active chain의 head assistant가 phase label 없이 완료된 경우에만 보수적으로
  head unlabeled final response를 허용한다. 내부 chain의 unlabeled assistant는 제외한다.
- 별도 `thinking` field는 절대 출력하지 않고 `content`만 사용한다.
- unmarked user, thinking/commentary, tool/system/branch/summary 노드는 출력하지 않는다.
- cyclic/dangling/corrupt/empty chain, 과도한 node 또는 admitted text, trusted path
  불일치는 fallback 없이 실패한다.
- 출력은 ingress enqueue 전에 `redact_public_ingress_text`를 통과한다. raw DB path,
  raw prompt_id, 원문 비밀값은 public summary 또는 stdout에 쓰지 않는다.

Phase 1의 synthetic test는 client 구현을 검증한다. native Devin hook smoke와 CouchDB
smoke는 같은 Phase 1 안의 별도 validation step이며 각각 독립 evidence가 필요하다.
production 승인, 실제 개인 transcript access, backfill, server-side smoke harness는
별도 승인과 evidence가 필요하다.
