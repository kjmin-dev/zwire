---
title: "와이어 프로토콜 & 교차 언어 동기화"
description: "순서 무관 SSR 하이드레이션, 에코 방지 SyncBridge, Wire Protocol v5 세션·재연결·ACK/NACK, 브라우저/WASM 트랜스포트, 무손실 64비트 정수 전송을 안내합니다."
sidebar:
  order: 5
---

`@zwire/core/protocol`과 `zwire-protocol`은 하나의 정규 RFC-8259 JSON 와이어 명세([Wire Protocol v5](/ko/protocol/specification/))를 공유하므로, Rust 서버나 WASM 모듈이 별도 직렬화 글루 없이 TypeScript 클라이언트와 실시간 상태를 하이드레이션하고 동기화할 수 있습니다.

## 순서 무관 SSR 하이드레이션

`hydratable(key, initial, { scope })`(또는 `atom(initial, { key, scope })`)로 atom에 안정적인 와이어 키를 부여합니다. `hydrate(scope, snapshot)`는 atom 생성 전후 어느 시점에 호출해도 동일하게 동작합니다. 아직 등록되지 않은 키는 `scope._hydrated` 버퍼에 저장되었다가 **최초 소비 시 즉시 삭제**되어 메모리를 유한하게 유지합니다.

```ts
import { createScope } from '@zwire/core';
import { dehydrate, hydratable, hydrate } from '@zwire/core/protocol';

// 서버 (SSR)
const server = createScope({ mode: 'ssr' });
const balance = hydratable('balance', 1000, { scope: server });
balance.set(1500);
const payload = dehydrate(server); // { balance: 1500 }

// 클라이언트 (순서 무관: atom 등록 전에 hydrate 호출!)
const client = createScope();
hydrate(client, payload);
const clientBalance = hydratable('balance', 0, { scope: client });
console.log(clientBalance.get()); // 1500
```

## 배치 병합 에코 방지 `SyncBridge`와 브라우저 트랜스포트

`createSyncBridge(scope, transport)`(TS)와 `SyncBridge`(Rust)는 스코프의 `_flushHooks` 슬롯을 통해 로컬 변경을 배치 단위로 병합 전송하고, 원격 패치를 적용할 때 에코 루프를 억제합니다. 또한 원격 서버 패치는 기본 확정 값만 갱신하므로 활성 옵티미스틱 레이어가 덮어써지지 않고 최신 값 위로 자동 리베이스됩니다.

`@zwire/core/protocol/transports`는 바로 쓸 수 있는 브라우저 트랜스포트(`createWebSocketFrameAdapter`, `createEventSourceFrameAdapter`, `createBroadcastChannelFrameAdapter`, `createLocalStorageAdapter`, `createIndexedDbAdapter`)를 제공하며, `@zwire/core/protocol/wasm`은 [`zwire-wasm`](/rust/wasm-bridge/)과 결합해 브라우저 `ReactiveScope`를 인브라우저 Rust `WireScope` / `WasmWireSession`과 직접 연결합니다.

## 재연결, 서버 재시작, 그리고 ACK/NACK

`createWireSession`(TS)과 `WireSession` / `SyncWireSession`(Rust)은 마지막으로 적용한 시퀀스 번호(`lastAppliedSeq`)부터 증분 재개합니다. 서버에서는 스코프당 하나의 `createWireAuthority`(TS, `@zwire/core/protocol/authority`) 또는 `create_wire_authority` / `create_sync_wire_authority`(Rust)가 모든 클라이언트를 담당합니다. 커밋마다 한 번만 기록하고 한 번만 인코딩하며 로그에 이름을 붙이므로, 서버가 재시작된 뒤 돌아온 클라이언트는 관련 없는 프레임 리플레이 대신 스냅샷을 받습니다.

```ts
import { createWireAuthority } from '@zwire/core/protocol/authority';

const authority = createWireAuthority(scope, {
  collections: { orders },
  onTransaction(tx) {
    if (isAllowed(tx)) tx.accept();
    else tx.reject('CONFLICT', { reason: 'stale price' });
  },
});
// 연결마다 호출하고, 연결이 닫히면 반환된 peer를 dispose합니다.
const peer = authority.connect(adapter);
```

클라이언트는 일반 쓰기와 옵티미스틱 쓰기를 모두 권한 노드가 응답할 때까지 보관합니다. 재연결하면 먼저 최신 상태를 따라잡은 뒤 응답받지 못한 것을 다시 보내고, 권한 노드는 각각 한 번만 적용합니다. 그동안 클라이언트 자신의 일반 쓰기는 먼저 커밋된 다른 쓰기 위에 그대로 보입니다. 권한 노드가 거절하면 서버 값으로 돌아가고 `onRejected`가 호출됩니다.

옵티미스틱 트랜잭션 하나로 키와 행을 함께 바꿀 수 있습니다. 같은 레이어로 둘을 편집하고 같은 변경을 보내세요:

```ts
import { createOptimisticLayer } from '@zwire/core/tx';

const layer = createOptimisticLayer(scope);
layer.update(balance, (value) => value - order.price);
orders.upsert(order, layer);
session.sendOptimistic(layer, [{ key: 'balance', value: balance.get() }], {
  collections: { orders: [{ op: 'upsert', item: order }] },
});
```

Rust에서는 `send_optimistic_with_collections`를 사용합니다. 전송되는 것은 값이므로, 두 클라이언트가 같은 잔액에서 동시에 차감하면 나중 것이 먼저 것을 덮어씁니다. 이런 변경은 `onTransaction`에서 `tx.accept(write)`로 현재 값을 기준으로 계산하세요. [ADR-003](/architecture/adr-003/)은 값 대신 의도를 보내는 방식을 제안합니다.

단일 피어용 세션(`role: 'server'`)에서 직접 응답한다면 세 가지를 지키세요. `ReplayLog`와 수명을 함께하는 `sessionId`를 부여하고, 한 스코프의 여러 세션이 로그를 공유하지 않게 하고(세션마다 모든 커밋을 기록합니다), 알맞은 패치를 보내야 합니다. 패치 없는 `ack`는 중간에 같은 키의 더 최신 값이 도착하지 않았다면 `sendOptimistic`이 보낸 값을 그대로 확정합니다. 서버가 다른 값을 저장했거나 다른 피어가 같은 키를 동시에 쓸 수 있다면 결과 값을 `session.ack(txId, { patches })`로 함께 전달하세요. 직접 전송하고 `bindOptimistic(txId, layer)`(Rust: `bind_optimistic_layer`)로만 바인딩한 트랜잭션은 세션이 송신 내용을 모르므로 항상 `ack.patches` 또는 같은 `txId`의 시퀀스 브로드캐스트가 필요합니다. 자세한 규칙은 [Wire Protocol v5](/ko/protocol/specification/) 명세를 참고하세요.

## 무손실 64비트 정수 (`i64` / `u64`)

JavaScript `Number`는 `±(2^53 - 1)`(`±9,007,199,254,740,991`) 범위를 벗어나면 정수 정밀도를 잃습니다. `zwire` 와이어 프로토콜은 TypeScript(`BigInt`)와 Rust(`i64`/`u64`)가 공유하는 결정적 규칙을 따릅니다:

- `±(2^53 - 1)` 범위 안의 정수는 JSON 숫자로 인코딩합니다.
- 안전 범위를 벗어나는 정수는 조용한 반올림 없이 10진 JSON 문자열(예: `2n ** 60n` → `"1152921504606846976"`)로 무손실 인코딩합니다.
- 양쪽 구현 모두 [`conformance.json`](/spec/v5/conformance.json)의 동일한 왕복 검증 벡터를 통과합니다.

## 선택적 브릿지 (`zwire-wasm` & `zwire-serde`)

- **`zwire-wasm`** (`bridges/wasm`): `wasm-bindgen`으로 Rust `WireScope` 및 `WasmWireSession`을 JS/TS에 연결(`connectWasm`, `connectWasmSession`).
- **`zwire-serde`** (`bridges/serde`): 기존 Serde 생태계에서 `WireValue`, `StatePatch`, `CollectionPatch`, `WireFrame`을 직렬화·역직렬화하는 `#![no_std]` 브릿지.

Rust `axum` WebSocket, Cloudflare Durable Objects, SSE + HTTP POST 실전 구성은 [서버 & 엣지 Wire Protocol v5 패턴](/ko/guides/server-and-edge-sync/)을 참고하세요.
