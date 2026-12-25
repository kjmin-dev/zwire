---
title: "v0.5에서 v0.6으로 마이그레이션"
description: "v0.5에서 v0.6 업그레이드 가이드: Wire Protocol v5 ack·ReplayLog 규칙, 순수 업데이터, 최소 범위 드래프트 커밋, 캐시된 computed 오류, Rust Sync 리스너."
sidebar:
  order: 7
---

`v0.6.0`은 v0.5에서 오류 없이 상태가 유실되거나 남을 수 있던 동기화·트랜잭션·해제 경계를 안전하게 만들고, 상태 크기에 비례해 느려지던 경로를 제거했습니다. 대부분의 애플리케이션은 수정 없이 업그레이드할 수 있습니다. Wire Protocol v5 세션, 옵티미스틱 레이어, STM 드래프트, Rust `Sync` 컬렉션을 사용한다면 1절을 확인하세요.

---

## 1. 주요 변경 사항 (Breaking Changes)

| 사용 기능 | 확인할 항목 |
| :--- | :--- |
| 서버 측 `createWireSession` / `WireSession` | [서버 ReplayLog 이름 부여](#서버-replaylog-이름-부여), [패치 없는 `ack`의 커밋 규칙](#패치-없는-ack는-송신-값을-커밋합니다) |
| TypeScript `ReplayLog`, `lastAppliedSeq`, `onReady`, `onGap` | [시퀀스 번호 타입 변경](#시퀀스-번호는-number--bigint입니다) |
| 외부 상태를 읽는 `layer.update()` 업데이터 | [순수 업데이터](#업데이터는-순수해야-합니다) |
| 스토어 대상 `createDraft` / `Draft` | [드래프트 커밋 범위](#드래프트는-건드린-항목만-커밋합니다) |
| 예외를 던질 수 있는 `computed` | [오류 캐싱](#computed의-오류는-캐시됩니다) |
| Rust `Sync` 컬렉션 리스너 및 정산 | [Sync 컬렉션 리스너 및 충돌](#rust-sync-컬렉션-리스너와-충돌) |
| Rust `WireFrame::Nack` | [새 필드 추가](#rust-wireframenack-새-필드) |

### 패치 없는 `ack`는 송신 값을 커밋합니다

v0.5에서는 `ack`가 옵티미스틱 레이어만 제거했기 때문에 브로드캐스트가 먼저 오지 않았다면 클라이언트가 이전 값으로 되돌아갔습니다. 이제 패치 없는 `ack`는 *보낸 값 그대로 커밋됨*을 의미하며 `sendOptimistic`에 전달한 값이 확정 값이 됩니다.

서버가 다른 값을 저장했다면 `patches`로 명시하세요:

```ts
session.ack(txId); // 클라이언트가 보낸 값 그대로 저장한 경우
session.ack(txId, { patches: [{ key: 'balance', value: 1350, origin: 'remote', txId }] }); // 서버가 다른 값을 저장한 경우
```

직접 전송하고 `bindOptimistic(txId, layer)`(Rust: `bind_optimistic_layer`)로만 바인딩한 트랜잭션은 세션이 송신 내용을 알지 못하므로 계속해서 `ack.patches` 또는 시퀀스 브로드캐스트가 필요합니다.

### 서버 `ReplayLog` 이름 부여

시퀀스 번호는 하나의 `ReplayLog` 안에서만 의미를 갖습니다. 서버에는 로그와 함께 생성되고 해당 로그의 모든 세션이 공유하는 `sessionId`를 부여하세요. 서버 재시작 후 새 로그가 생기면 재연결한 클라이언트가 안전하게 스냅샷으로 복구됩니다.

```ts
const replayLog = new ReplayLog(256);
const sessionId = crypto.randomUUID(); // 새 로그에는 새 식별자(와이어에 `log:<sessionId>`로 전송됨)

createWireSession(scope, adapter, { role: 'server', replayLog, sessionId });
```

자세한 내용은 [와이어 프로토콜 & 교차 언어 동기화](/ko/guides/wire-and-sync/#재연결-서버-재시작-그리고-acknack)를 참고하세요.

### 시퀀스 번호는 `number | bigint`입니다

`2^53 - 1`을 넘는 시퀀스 번호를 무손실 유지하기 위해 TypeScript의 `ReplayLog`, `session.lastAppliedSeq`, `onReady`, `onGap`이 `WireSeq`(`number | bigint`) 타입을 사용합니다. `2^53 - 1` 이하 값은 런타임에 그대로 `number`이며 타입만 확장되었습니다:

```ts
const last: WireSeq = session.lastAppliedSeq; // 이전: number
const text = String(last); // number와 bigint 모두 동작
```

### 업데이터는 순수해야 합니다

`layer.update()`에 전달하는 업데이터는 인자만으로 새 값을 계산해야 하며 인자를 제자리에서 수정하면 안 됩니다. 같은 시그널에 새 업데이트를 추가할 때 이전 업데이터를 매번 다시 실행하지 않으므로, 외부 시그널을 읽는 업데이터는 다음 리베이스 시점에만 반영됩니다:

```ts
layer.update(total, (t) => t + price.get()); // 이전: 레이어 업데이트마다 재실행
const current = price.get();
layer.update(total, (t) => t + current); // 이제: 외부에서 먼저 읽기
```

### 드래프트는 건드린 항목만 커밋합니다

`draft.commit()`은 이제 드래프트가 실제로 수정한 스토어 키·atom·컬렉션 행만 기록하므로 건드리지 않은 키의 동시 쓰기를 덮어쓰지 않습니다. `commit({ verifyReads: true })` 역시 드래프트가 **읽은** 항목에 대해서만 충돌을 보고합니다.

### `computed`의 오류는 캐시됩니다

예외를 던진 `computed`는 의존성이 바뀔 때까지 오류를 캐시하며 미구독 읽기마다 재실행하지 않습니다. `NotReady`, 던져진 Promise, 순환 참조, `equals`·워치 훅·외부 소스 오류는 기존처럼 재시도됩니다.

### Rust: `Sync` 컬렉션 리스너와 충돌

- `subscribe_changes`는 멀티스레드에서도 커밋 순서대로 전달합니다. 쓰기 도중 다른 스레드의 변경을 이어서 전달할 수 있으므로, 쓰기 중 리스너가 필요로 하는 락을 점유하거나 리스너가 쓰기 스레드의 반환을 기다리지 않도록 하세요.
- `SyncOptimisticLayer` 정산은 읽은 행을 다른 스레드가 수정했다면 `DraftError::StmConflict`를 반환합니다.

### Rust: `WireFrame::Nack` 새 필드

`WireFrame::Nack`에 `collections: Option<Vec<CollectionPatch>>` 필드가 추가되었습니다. 생성 시 `collections: None`을 추가하고 패턴 매칭 시 `..`를 사용하세요.

---

## 2. v0.6의 주요 신규 기능

- **DevTools 패널:** `@zwire/core/devtools`의 `mountDevtools(container, scope)` 및 4개 어댑터의 `@zwire/<fw>/devtools`(`DevtoolsPanel`, `useDevtools`).
- **어댑터 훅 확장:** 4개 프레임워크 모두 `/protocol`에 `useWireSession`·`useCollectionSyncBridge`, `/collections`에 `useCollectionAggregate`·`useCollectionGroupBy` 추가, Svelte에 `HydrationBoundary.svelte` 추가.
- **v5 트랜스포트:** `createEventSourceFrameAdapter`, `createBroadcastChannelFrameAdapter`, 재연결 시 자동 `resume`.
- **WASM v5:** `connectWasmSession` 및 `connectWasm` 직접 배치 전달.
- **Rust `SyncScope` 동등성:** `SyncWireSession`, `SyncCollectionSyncBridge`, `SyncTransactionalCollection`, `SyncMapStore`, `SyncResource`.
- **분리된 자식 스코프:** `createChildScope(parent, { detached: true })`.
