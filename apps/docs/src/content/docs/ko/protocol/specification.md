---
title: "Wire Protocol v5"
description: "TypeScript(@zwire/core/protocol)와 Rust(zwire-protocol)가 공유하는 정규 RFC-8259 JSON 데이터 모델, 무손실 64비트 정수, 하이드레이션, StatePatch/CollectionPatch, v5 세션 명세입니다."
sidebar:
  order: 1
---

> 이 사이트와 함께 배포되는 기계 판독 아티팩트: [`wire.schema.json`](/spec/v5/wire.schema.json) · [`conformance.json`](/spec/v5/conformance.json)

이 문서는 **TypeScript(`@zwire/core/protocol`)**와 **Rust(`zwire-protocol`)**가 공유하는 언어 중립적 와이어 명세의 한국어 안내입니다. 원문 규범 텍스트는 [영문 Wire Protocol v5 명세](/protocol/specification/)를 기준으로 하며, 두 구현 모두 [`conformance.json`](/spec/v5/conformance.json)과 [`wire.schema.json`](/spec/v5/wire.schema.json)으로 동일한 동작을 검증합니다.

Wire Protocol v5는 **선택적(opt-in)**이며 기존 v4 bare `StatePatch[]` 배열과 100% 공존합니다. JSON 배열(`[...]`)은 항상 v4 패치 배치로, `"v": 5`를 포함한 JSON 객체(`{ "v": 5, "type": ... }`)는 v5 엔벨로프 프레임으로 디코딩합니다.

---

## 1. 핵심 설계 목표

1. **외부 코덱 의존성 0개:** 모든 메시지는 엄격한 RFC-8259 JSON으로 인코딩되어 브라우저, Node.js, Bun, Rust 서버, Tauri, WebSocket, SSE, 엣지 워커 간 즉시 상호운용됩니다.
2. **결정적 정규 출력:** 객체 키를 UTF-8 사전순으로 직렬화해 논리적으로 같은 상태가 바이트 단위까지 동일한 JSON을 생성합니다.
3. **무손실 64비트 정수 전송:** JavaScript IEEE-754 안전 정수 범위 `±(2^53 - 1)`(`±9007199254740991`)를 벗어나는 `i64`/`u64` 값은 10진 문자열로 인코딩하고 TypeScript에서는 `BigInt`로 무손실 디코딩합니다.
4. **옵티미스틱 안전 동기화:** 원격 하이드레이션과 패치는 항상 키 시그널의 **확정(committed) 기본 값**만 갱신하며, 활성 `OptimisticLayer`들은 그 위로 자동 리베이스됩니다.

---

## 2. 하이드레이션, `StatePatch`, `CollectionPatch`

- **순서 무관 하이드레이션 (`HydratedState`):** `dehydrate()`는 활성 옵티미스틱 레이어와 드래프트를 제외한 확정 값만 스냅샷합니다. `hydrate()`가 아직 등록되지 않은 키를 만나면 버퍼에 보관했다가 최초 `hydratable(key, ...)` 등록 시 소비와 동시에 삭제합니다.
- **와이어 톰스톤 (`op: "delete"`):** `value: null`과 명확히 구분되는 명시적 키 삭제입니다. 삭제된 키는 `dehydrate()`에서 제외되지만, 이후 해당 키에 커밋된 쓰기가 발생하면 브릿지·세션 연결 여부와 무관하게 다시 스냅샷에 복원됩니다.
- **필드 델타 (`op: "fields"`):** `ObjectStore` / `MapStore`의 변경(`fields`)·삭제(`deletes`) 키만 전송해 건드리지 않은 필드 구독자를 깨우지 않습니다.
- **증분 컬렉션 동기화 (`CollectionPatch`):** 행 단위 `"upsert"`, `"delete"`, `"clear"` 변경을 배치 내 병합 규칙에 따라 스트리밍합니다.

---

## 3. Wire Protocol v5 프레임 세션 (`WireFrame`)

| `type` | 역할 |
| :--- | :--- |
| `"hello"` / `"welcome"` | 지원 기능(`ack`, `collections`, `fields`, `heartbeat`, `resume`, `retry`, `tombstone`) 교집합 협상, 헤드 LSN `seq`, 로그 식별자 `sessionId`(`log:<id>`), `resumed` 여부 통지 |
| `"patch"` | 선택적 단조 64비트 LSN `seq`를 포함한 `StatePatch[]` 및/또는 `CollectionPatch[]` 배치 |
| `"snapshot"` | 지정 LSN `seq` 기준 전체 확정 상태(`state`)와 컬렉션(`collections`) 복구 프레임 |
| `"resume"` | `afterSeq` 이후 누락된 프레임의 `ReplayLog` 리플레이 요청 |
| `"ack"` / `"nack"` | `txId` 트랜잭션 확정(`OptimisticLayer` 원자적 `settle`) 또는 거절(`revert` + 선택적 보정 `patches`/`collections`) |
| `"ping"` / `"pong"` | 하트비트 생존 확인 및 RTT 측정 |
| `"error"` | 구조화된 프로토콜/애플리케이션 오류(`UNSUPPORTED_VERSION`, `RESUME_EXPIRED`, `SEQ_GAP`, `CONFLICT` 등) |

### 로그 식별자(`log:` `sessionId`)와 서버 재시작 복구

- 서버의 `welcome.sessionId`는 `log:` 접두사로 현재 `ReplayLog`를 식별합니다(`sessionId` 옵션에 전달한 값에 자동 부착).
- 서버가 이전 로그를 이어받지 못한 채 재시작되면 새 `sessionId`를 사용해야 합니다. 클라이언트가 이전 `log:` ID로 `hello` 또는 `resume`을 보내면 서버가 다른 로그임을 감지해 `welcome(resumed: false)` + `snapshot`으로 복구하며, 클라이언트는 진행 중인 `OptimisticLayer`를 유지한 채 새 스냅샷 위로 리베이스합니다.

### `ack` / `nack` 정산 규칙

- 패치 없는 `ack`는 중간에 더 최신 로컬/원격 값이 도착하지 않았다면 `sendOptimistic`이 보낸 값을 그대로 커밋합니다. 서버가 다른 값을 저장했다면 `ack.patches`(또는 `ack.collections`)를 포함해야 합니다.
- `nack`은 단일 배치에서 레이어를 되돌리고 선택적 보정 `patches`/`collections`를 적용합니다.
- 이미 스트림에서 반영되었거나 브로드캐스트로 완료된 트랜잭션에 늦게 도착한 `ack`는 더 최신 값을 덮어쓰지 않도록 무시합니다.

### 권한 노드와 재전송 (`"retry"`)

`"retry"`는 권한 노드(`createWireAuthority`, `WireAuthority`, `SyncWireAuthority`)만 제안하는 capability입니다.

- 권한 노드는 누가 썼는지, 연결된 클라이언트가 있는지와 무관하게 모든 커밋에 하나의 로그에서 LSN을 하나씩 부여합니다. 번호 없는 `patch`는 모두 트랜잭션으로 보고 `ack` 또는 `nack`으로 응답합니다.
- 권한 노드는 결정을 `txId`로 기억합니다. 반복된 트랜잭션은 다시 적용하지 않고, 원래 결정과 해당 키의 **현재** 값으로 다시 응답합니다.
- 클라이언트는 응답받지 못한 트랜잭션을 일반 쓰기까지 모두 보관합니다. 재연결 후 `welcome.seq`까지 따라잡으면 원래 순서와 `txId`로 다시 보냅니다. 그 사이 나중에 보낸 트랜잭션이 먼저 커밋되었다면 겹치는 값은 빼고 보냅니다.
- 응답받지 못한 일반 쓰기는 먼저 커밋된 다른 값보다 우선해 보이며, `nack`을 받으면 서버 값으로 돌아갑니다.
- 권한 노드는 디코딩할 수 없거나 허용하지 않는 값이 든 트랜잭션을 `INVALID_VALUE`로 거절합니다.
- 한 연결에서 결정을 기다리는 트랜잭션이 한도에 이르면, 권한 노드는 새 트랜잭션을 내용과 관계없이 `RATE_LIMITED`(`retryable: true`)로 거절합니다.
- 체크포인트(`v`, `logId`, `seq`, `state`, `deleted`, `collections`, `decisions`)로 다른 권한 노드가 상태와 결정을 이어받습니다. JSON 형식은 TypeScript와 Rust가 같습니다.
- `txId`는 페이지를 다시 열어도 재사용하면 안 됩니다. 난수원이 없어 이를 보장할 수 없는 클라이언트는 `"retry"`를 제안하지 않아야 합니다.

관련 가이드: [와이어 프로토콜 & 교차 언어 동기화](/ko/guides/wire-and-sync/) · [서버 & 엣지 Wire Protocol v5 패턴](/ko/guides/server-and-edge-sync/)
