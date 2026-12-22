# Antigravity provider — 벌크 마이그레이션 (brain 열거)

## 기본 source root

antigravity 대화 데이터는 `~/.gemini/antigravity/brain` 아래 대화
디렉터리(디렉터리명이 session_id)에 있다. `~/.antigravity`는 존재하지 않는다.

- 기본값: `ANTIGRAVITY_BRAIN_ROOT` 환경변수 → 없으면 `~/.gemini/antigravity/brain`
- antigravity-cli 트리(`~/.gemini/antigravity-cli/brain`)는 벌크 migration 기본 범위에서 제외하지만, headless capture에서는 이 경로와 `AK_BRAIN` 경로를 신뢰한다.

## 대화 단위 열거 (dedupe)

대화 디렉터리 하나에는 `transcript.jsonl`과 `transcript_full.jsonl`이
함께 있고, step chunk·`output.txt`·scratch 등 부산물도 섞여 있다.
같은 대화를 두 번 spool하지 않도록 열거는 파일 기준이 아니라 대화 기준이다.

- 대화(최상위 디렉터리)당 정확히 1건만 반환한다.
- `transcript_full.jsonl`(superset 복사본)을 우선 선택하고, 없으면
  `transcript.jsonl`을 선택한다. 같은 이름이 여러 깊이에 있으면 가장 얕은 경로.
- `transcript.jsonl`/`transcript_full.jsonl`이 아닌 파일(chunk,
  `output.txt`, scratch 등)은 세션으로 세지 않는다.
- symlink 파일·디렉터리는 따라가지 않는다.
- 마이그레이션 요청의 `session_id`/`conversationId`는 대화 디렉터리명이다.

## 벌크 마이그레이션

```bash
uv run python -m dendrite transcript-migrate --spool "$HOME/.local/state/dendrite/capture-spool" \
  --provider antigravity --dry-run
```

- `--source-root antigravity=/path/to/brain`은 신뢰 root 안에서만 허용하며, custom 경로는 먼저 `ANTIGRAVITY_BRAIN_ROOT`로 설정한다.
- report는 카운트만(원경로·세션id·내용 미출력).
