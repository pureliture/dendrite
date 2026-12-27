<!-- ──────────────── HERO BANNER ──────────────── -->
<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:0b1426,50:0e7490,100:2dd4bf&height=240&section=header&text=dendrite&fontSize=54&fontColor=ffffff&animation=fadeIn&fontAlignY=36&desc=Mac%20thin-client%20·%20provider%20hook%20→%20locator%20spool%20→%20POST%2018080&descSize=14&descAlignY=58" alt="banner" width="100%" />

<br/>

<!-- Project badges -->
<img src="https://img.shields.io/badge/Python-3.13-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="python" />
<img src="https://img.shields.io/badge/uv-managed-DE5FE9?style=for-the-badge&logo=astral&logoColor=white" alt="uv" />
<img src="https://img.shields.io/badge/macOS-thin--client-000000?style=for-the-badge&logo=apple&logoColor=white" alt="macos" />
<img src="https://img.shields.io/badge/capture-locator--only-27AAE1?style=for-the-badge" alt="locator-only" />
<img src="https://img.shields.io/badge/server-→_neurons-2dd4bf?style=for-the-badge" alt="neurons" />

<br/><br/>

<!-- Tagline -->
<h3>
  <code>dendrite</code>는 LLM-brain의 <b>Mac thin-client</b>다.<br/>
  provider hook · locator-only capture · spool/outbox · thin shipper로<br/>
  redacted enqueue payload를 만들어 <code>neurons</code> ingress(<code>POST 18080</code>)로 보낸다.<br/>
  server/brain/GC 권위는 갖지 않는다.
</h3>

<br/>

<!-- Tech stack -->
<p>
  <img src="https://img.shields.io/badge/provider_hook-locator--only-818cf8?style=for-the-badge" alt="hook" />
  <img src="https://img.shields.io/badge/spool/outbox-bounded_shipper-22d3ee?style=for-the-badge" alt="spool" />
  <img src="https://img.shields.io/badge/redaction-boundary-8b5cf6?style=for-the-badge" alt="redaction" />
  <img src="https://img.shields.io/badge/pytest-uv_run-25A162?style=for-the-badge&logo=pytest&logoColor=white" alt="pytest" />
</p>

<br/>

<!-- Quick navigation -->
<p>
  <a href="#dendrite-boundary"><img src="https://img.shields.io/badge/🧭_Boundary-1e293b?style=for-the-badge" alt="Boundary" /></a>
  <a href="#-파이프라인"><img src="https://img.shields.io/badge/🛰️_Pipeline-1e293b?style=for-the-badge" alt="Pipeline" /></a>
  <a href="#-cli-command-surface"><img src="https://img.shields.io/badge/🧰_CLI-1e293b?style=for-the-badge" alt="CLI" /></a>
  <a href="#-빠른-시작"><img src="https://img.shields.io/badge/🚀_Quick_Start-1e293b?style=for-the-badge" alt="Quick Start" /></a>
</p>

</div>

<br/>

## Dendrite Boundary

`dendrite`는 LLM-brain/neurons로 transcript locator와 redacted enqueue payload를
전달하는 Mac thin-client 저장소다. 역사적 `workspace-advisor`의
provider/capture 지침 중 **client 책임만** 가져온다. server/brain/GC 권위는
`neurons`가 소유한다.

Owned here:

- provider hook payload normalization (claude · codex · gemini · antigravity · hermes · grok · opencode · omp · devin)
- locator-only local capture/spool/outbox
- bounded thin shipper enqueue to `POST 18080`
- public/redacted enqueue payload contract
- local-only diagnostics and dry-run hook plans
- `agy-headless-capture` launch-dir label plus transcript locator capture
- local `SourceRef` catalog (public metadata + private same-device index)

Not owned here (→ `neurons`):

- `Ledger` / `TranscriptIngestWorker` ownership
- direct backend write/delete/disable, backend API credential handling
- session-memory build/promote/read SoT
- brain.query, MemoryCard, native memory
- GC live execute or GC scheduler wiring
- Ubuntu runtime mutation, Docker/runtime management, production SSH access

provider hook은 locator-only를 유지한다 — private spool request를 쓰고 shipper를
깨울 수 있지만 backend·NATS·Docker·SSH·GC를 호출하지 않는다. `BACKEND_API_KEY`는
server/runtime lane의 것이며 `dendrite`의 것이 아니다.

`tests/test_client_boundary.py`가 historical `agent_knowledge` source monolith와
server/brain authority symbol의 import를 거부해 이 경계를 가드하고,
`tests/test_repo_instructions.py`가 thin-client boundary 문자열을 가드한다.

<!-- ────────────── SECTION DIVIDER ────────────── -->
<img src="https://capsule-render.vercel.app/api?type=rect&color=0:0e7490,100:2dd4bf&height=3" width="100%" />

<br/>

## 🛰️ 파이프라인

> provider hook이 만든 locator를 **redacted payload**로 묶어 bounded tick으로 `neurons`에 보낸다.
> raw transcript 본문은 읽지 않고, token·path·dataset_id는 redaction boundary에서 차단된다.

<p align="center">
  <img src="docs/images/pipeline.svg" alt="dendrite thin-client pipeline" width="100%" />
</p>

<br/>

### 🎨 핵심 설계 포인트

<table>
<tr>
<td width="50%" valign="top">

#### 🟦 Locator-only capture

provider hook payload에서 **locator만** 뽑아 spool한다.<br/>
raw transcript body는 읽지도 옮기지도 않는다. 본문 권위는
`neurons`가 source(CouchDB)에서 재해석한다.

</td>
<td width="50%" valign="top">

#### 🟪 Redaction boundary

`POST 18080` 직전에 token·private path·`dataset_id`·
`document_id`·transcript body를 차단한다.<br/>
public/redacted enqueue payload만 wire에 올린다.
JSONL escape(`\"`)/JSON key 형태의 secret 할당과 `sk-`·`ghp_`·`AKIA`·JWT·PEM private key 같은<br/>
bare credential 형식도 egress 전에 `<redacted:secret>`로 치환한다.

</td>
</tr>
<tr>
<td width="50%" valign="top">

#### 🟩 Bounded thin shipper

`transcript-drain`이 spool을 **tick 단위 bounded**로 읽어
ingress queue로 전달한다.<br/>
한 번에 큐를 쏟지 않고, 백프레셔를 client 쪽에서 존중한다.
긴 전사는 버리지 않고 여러 조각으로 보내며, `--max-items`는
tick당 capture 처리 수와 ingress POST 시도 수를 모두 제한한다.
모든 조각이 수락되기 전까지 capture는 pending에 남는다.
[분할 전송과 재시도](docs/TRANSCRIPT_DELIVERY.md)

</td>
<td width="50%" valign="top">

#### 🟧 Spool / outbox durability

capture는 먼저 로컬 spool에 durable하게 쌓이고,<br/>
shipper가 best-effort로 비운다. 전송 실패는 local outbox에
남아 재시도되며 client가 server 상태를 떠안지 않는다.

</td>
</tr>
</table>

<br/>

<img src="https://capsule-render.vercel.app/api?type=rect&color=0:0e7490,100:2dd4bf&height=3" width="100%" />

<br/>

## 🧰 CLI command surface

`transcript_ingest.py`는 thin enqueue body/client seam만 담는다. server worker,
ledger/state authority, direct backend writer, session-memory build/promote, brain
query, native memory, GC safety는 `neurons` 책임이다.

<table>
<thead>
<tr><th>command</th><th>역할</th></tr>
</thead>
<tbody>
<tr><td><code>dendrite transcript-capture</code></td><td>provider hook payload를 locator-only capture request로 spool. <code>--ingress-url</code> 또는 <code>DENDRITE_INGRESS_URL</code>이 주어지면(<code>--no-drain</code> 제외) detached one-shot <code>transcript-drain --once</code>를 실행(전환기 구 훅 호환용 <code>--kickstart-label</code>은 no-op).</td></tr>
<tr><td><code>dendrite transcript-drain</code></td><td>capture spool의 locator request를 bounded tick(기본 <code>--max-items 20</code>)으로 읽어 redacted enqueue payload를 <code>POST 18080</code> ingress queue로 전달. 반복 가능한 <code>--spool-dir</code>/<code>--extra-spool-dir</code>은 파일 복사 없이 여러 spool을 하나의 bounded 예산으로 순차 drain하며, <code>DrainLock</code>(PID/TTL)과 24시간 stale spool 경고 상태 파일을 관리. tick 후에는 로컬 terminal residue만 보수적으로 회수한다: acked는 기본 7일/최대 10,000건, orphan delivery snapshot은 24시간 age gate를 거쳐 spool당 최대 200회 mutation으로 제한(<code>--no-spool-retention</code>으로 비활성화).</td></tr>
<tr><td><code>dendrite transcript-catchup</code></td><td>세션 시작 훅에서 <code>pending/</code>·<code>processing/</code> 적체를 초저지연 확인하고, 항목이 있으면 detached(또는 <code>--sync</code>) bounded drain을 발동. dual-spool 환경의 <code>--extra-spool-dir</code> 지원.</td></tr>
<tr><td><code>dendrite spool-coalesce</code></td><td>같은 <code>(provider, session_id)</code> pending 중복을 기본 dry-run으로 집계하고, <code>--apply</code>일 때만 이전 중복을 삭제하지 않고 rollback 가능한 <code>coalesced/</code>로 보존 이동.</td></tr>
<tr><td><code>dendrite quarantine-requeue</code></td><td>quarantine capture를 기본 dry-run으로 선별하고, parser/project evidence 검증과 세션 dedupe를 통과한 최신 항목만 <code>--apply</code> 시 bounded <code>pending/</code> 복귀. 구 중복은 보수적으로 그대로 skip.</td></tr>
<tr><td><code>dendrite hook-doctor</code></td><td>spool depth/project provenance/quarantine reason 분포, 24시간 stale spool 경고 상태, provider hook 관리형 여부 및 deprecated drain LaunchAgent 부재를 읽기 전용 aggregate JSON으로 진단.</td></tr>
<tr><td><code>dendrite transcript-migrate</code></td><td>모든 historical provider session에 대해 locator-only capture request를 bulk-spool. <code>--dry-run</code>은 enumerate/count만, <code>--provider</code>/<code>--limit</code>로 범위 제한. authority는 neurons가 재해석.</td></tr>
<tr><td><code>dendrite hermes-session-reconcile</code></td><td>Hermes profile store를 monotonic rowid cursor로 scan해 새 메시지만 bounded incremental capture window로 spool. cursor는 durable delivery ledger로, shipped key는 drain의 최종 ingress ack 시점에만 기록되고 reconcile은 enqueue만 하므로 terminal delivery failure도 loss 없이 자연 재시도됨. compression clone은 content-derived logical key로 dedupe하고 disjoint window는 서로 supersede하지 않음. 첫 run은 delivery 증명 부재로 항상 1회 full backfill(<code>--adopt-current</code>는 operator opt-in). cursor state는 spool-private <code>&lt;spool&gt;/state</code>에만 기록.</td></tr>
<tr><td><code>dendrite capture-fixture</code> · <code>dendrite capture</code></td><td>JSON fixture / stdin JSON을 minimized local event로 spool.</td></tr>
<tr><td><code>dendrite source-catalog scan</code></td><td>public <code>SourceRef</code> metadata와 private local index를 작성(<code>--sync-policy</code> 기본 metadata_only).</td></tr>
<tr><td><code>dendrite source-catalog resolve</code></td><td>private <b>same-device</b> index에서 <code>SourceRef</code>를 해석. <code>--approval-ref</code>·<code>--expected-content-hash</code>·<code>--max-bytes</code>로 게이트.</td></tr>
<tr><td><code>dendrite provider doctor</code></td><td>provider source contract readiness 확인.</td></tr>
<tr><td><code>dendrite provider hook-plan</code></td><td>non-mutating provider hook plan 출력.</td></tr>
<tr><td><code>dendrite-capture-dispatch</code></td><td>hook plan 밖의 별도 1회성 dispatcher. locator-only hook payload(stdin JSON)를 그대로 <code>dendrite transcript-capture</code>와 <code>raw-archive-capture</code>에 전달해 두 lane 모두 spool. 원문 파일을 읽지 않으며, child 결과는 hash/status allowlist만 출력. <code>--dry-run</code>은 계획만 출력하고 호출하지 않음.</td></tr>
<tr><td><code>agy-headless-capture</code></td><td>headless Antigravity run 실행 후 launch-dir label과 transcript locator만 capture spool에 기록.</td></tr>
</tbody>
</table>

> 🔐 **same-device 원칙.** `source-catalog resolve`는 private index가 만들어진 **같은 기기**에서만
> 동작하고, raw 본문은 `--max-bytes`(기본 4096) 한도와 approval 게이트 안에서만 노출된다.
> private path·token·raw `dataset_id`/`document_id`는 public 출력에 쓰지 않는다.

> ⚠️ **dispatcher 설치/사용 전 승인 필요.** `dendrite provider hook-plan`은 redacted-only를 유지한다
> (`transcript-capture`만 계획하고 raw 명령을 넣지 않는다). `dendrite-capture-dispatch`를 provider hook의
> 대상으로 설치하거나 실제 payload로 사용하는 것은 별도 명시 승인과 rollback 경로가 있을 때만 한다.
> 이 저장소는 live hook 설치를 수행하지 않으며, dispatcher는 원문을 읽지 않고 locator-only payload만 전달한다.

<br/>

### 🔌 Providers

<p>
  <img src="https://img.shields.io/badge/claude-hook-D97757?style=flat-square" alt="claude" />
  <img src="https://img.shields.io/badge/codex-hook-412991?style=flat-square&logo=openai&logoColor=white" alt="codex" />
  <img src="https://img.shields.io/badge/gemini-hook-4285F4?style=flat-square&logo=googlegemini&logoColor=white" alt="gemini" />
  <img src="https://img.shields.io/badge/antigravity-hook-4B8BBE?style=flat-square" alt="antigravity" />
  <img src="https://img.shields.io/badge/hermes-sqlite-9333ea?style=flat-square" alt="hermes" />
  <img src="https://img.shields.io/badge/opencode-sqlite-22d3ee?style=flat-square" alt="opencode" />
</p>

각 provider hook은 자기 payload를 normalize해 동일한 locator-only capture request로 모은다.
hook은 backend·NATS·Docker·SSH·GC를 호출하지 않는다.

provider 소스 읽기는 **source adapter 인터페이스 1개**로 통합된다. jsonl provider는 파일
텍스트 adapter를, `hermes`는 profile별 SQLite store(`~/.hermes/state.db`,
`~/.hermes/profiles/<profile>/state.db`)를 **read-only**로 읽는 adapter를,
`opencode`는 단일 SQLite store(`~/.local/share/opencode/opencode.db`)를 **read-only**로
읽는 adapter를 쓴다. `devin`은 stdin path 없이 trusted `sessions.db`만 다시 검증해
**read-only**로 읽는다. 넷 다 동일한
`conversation_chunk`로 ship되어 `neurons`가 그대로 수용한다. Hermes는 같은 `provider=hermes`
아래에서도 `hermes_profile`, `agent_id`, `session_id_hash`를 profile별로 분리한다.
session-memory build/GC/backend write는 dendrite가 아니라 `neurons` 책임이다.
자세한 enable 방법·안전 경계·샘플 설정은 [`docs/HERMES_PROVIDER.md`](docs/HERMES_PROVIDER.md),
[`docs/OPENCODE_PROVIDER.md`](docs/OPENCODE_PROVIDER.md), [`docs/DEVIN_PROVIDER.md`](docs/DEVIN_PROVIDER.md).

<br/>

<img src="https://capsule-render.vercel.app/api?type=rect&color=0:0e7490,100:2dd4bf&height=3" width="100%" />

<br/>

## 🚀 빠른 시작

```bash
# 테스트 (client boundary + repo instruction 가드 포함)
uv run pytest -q

# CLI 표면 확인
uv run python -m dendrite --help

# headless Antigravity capture (launch-dir label + locator만 기록)
# 인자는 agy CLI로 그대로 forward됨 (--print 등은 upstream agy 측 플래그)
uv run agy-headless-capture --print "your prompt"
```

이 저장소는 Mac thin-client seam을 이미 로컬로 보유한다. capture는 먼저 로컬 spool에
쌓이고, `transcript-drain`이 bounded tick으로 비워 `neurons` ingress로 보낸다.

> 📖 server/brain 측 계약과 plane 구성은 [`neurons` README](https://github.com/pureliture/neurons)를 본다.
> `dendrite`는 그 ingress lane의 **client 끝단**만 책임진다.

<br/>

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:2dd4bf,50:0e7490,100:0b1426&height=140&section=footer" width="100%" />
