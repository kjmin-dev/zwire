---
title: "v0.6에서 v0.7로 마이그레이션"
description: "v0.6에서 v0.7 업그레이드 가이드: 클라이언트마다 세션을 두는 대신 권한 노드 하나로, 스냅샷의 모든 행, 확장 가능한 Rust 열거형, 끊긴 연결 교체."
sidebar:
  order: 7
---

`v0.7.0`은 하나의 스코프로 클라이언트를 몇 개든 처리하는 권한 노드(authority)를 추가하고, Wire Protocol v5 세션에서 쓰기가 유실되거나 갱신이 멈출 수 있던 문제를 해결했습니다. v5 세션을 쓰지 않는 애플리케이션은 수정 없이 업그레이드할 수 있습니다. 사용한다면 1절을 확인하세요.

클라이언트와 서버는 어느 쪽을 먼저 올려도 됩니다. 두 버전은 서로 통신할 수 있습니다. 다만 유실된 쓰기를 다시 보내려면 클라이언트가 v0.7 세션이고 서버가 권한 노드여야 합니다.

---

## 1. 주요 변경 사항 (Breaking Changes)

| 사용 기능 | 확인할 항목 |
| :--- | :--- |
| Rust에서 `WireCapability`나 `WireErrorCode`를 `match` | [확장 가능한 열거형](#rust-wirecapability와-wireerrorcode는-확장-가능합니다) |
| 서버 컬렉션의 `filter` | [스냅샷의 모든 행](#스냅샷에는-커밋된-모든-행이-들어갑니다) |
| `welcome` 프레임을 직접 보내는 서버 | [`resumed: false`는 스냅샷을 예고](#resumed-false는-스냅샷을-예고합니다) |
| `onHeartbeatTimeout` | [끊긴 연결 교체](#끊긴-연결을-교체합니다) |
| `peerId`를 지정한 `createWireSession` | [트랜잭션 ID](#트랜잭션-id에-무작위-값이-들어갑니다) |
| 직접 구현한 Rust `CollectionBridgeTarget` | [사용자 정의 컬렉션](#rust-사용자-정의-컬렉션) |

### Rust: `WireCapability`와 `WireErrorCode`는 확장 가능합니다

`WireCapability`에 `Retry`가 추가되었습니다. 또한 이후 버전에서 값을 추가해도 빌드가 깨지지 않도록 두 열거형이 `#[non_exhaustive]`가 되었습니다. `match`에는 나머지를 처리하는 갈래가 필요합니다:

```rust
fn is_worth_another_try(code: &WireErrorCode) -> bool {
    match code {
        WireErrorCode::RateLimited | WireErrorCode::Internal => true,
        _ => false,
    }
}
```

### 스냅샷에는 커밋된 모든 행이 들어갑니다

이전에는 서버 컬렉션의 `filter`가 숨기는 행이 `snapshot`에서 빠졌지만, 그 행의 이후 변경은 모두 전송되었습니다. 그래서 나중에 접속한 클라이언트와 처음부터 접속해 있던 클라이언트의 행이 달랐습니다. TypeScript의 `TransactionalCollection`은 스냅샷에 행이 전혀 없었고, Rust에서는 커밋되지 않은 행까지 포함되었습니다. 이제 스냅샷에는 커밋된 행만 빠짐없이 들어갑니다.

클라이언트가 일부 행만 보여 줘야 한다면 클라이언트 컬렉션에 같은 `filter`를 지정하세요. 받아서는 안 되는 행이라면 별도의 컬렉션에 넣고 그 클라이언트에서 제외하세요: `authority.connect(adapter, { filter })`, Rust에서는 `connect_filtered`입니다. 컬렉션의 `filter`는 원래부터 클라이언트에 행을 숨기는 기능이 아닙니다.

### `resumed: false`는 스냅샷을 예고합니다

`resumed: false`인 `welcome`을 받은 세션은 첫 연결에서도 `snapshot`이 올 때까지 `resuming` 상태입니다. 이전에는 곧바로 `ready`가 되어, `snapshot`이 유실되면 서버 상태 없이 남을 수 있었습니다. 이 라이브러리의 세션과 권한 노드는 그대로 동작합니다. 서버에서 `welcome`을 직접 작성한다면, 뒤이어 `snapshot`을 보내지 않을 때는 `resumed`를 생략하세요.

### 끊긴 연결을 교체합니다

상대가 `ping`에 응답하지 않으면 세션은 지금처럼 `onHeartbeatTimeout`을 호출한 뒤 어댑터의 `reconnect()`를 호출합니다. WebSocket과 EventSource 프레임 어댑터가 이를 지원합니다. 같은 이유로 소켓을 직접 닫던 코드는 제거하세요. 직접 만든 `WireFrameAdapter`에서도 쓰려면 `reconnect()`를 추가하세요.

### 트랜잭션 ID에 무작위 값이 들어갑니다

`peerId`를 지정한 세션의 기본 ID는 `<peerId>:1`, `<peerId>:2`처럼 페이지를 열 때마다 처음부터 시작했습니다. 권한 노드는 이미 아는 ID를 재전송으로 보기 때문에, 이제 `<peerId>:<무작위>:1` 형식입니다. ID에서 정보를 읽어 내지 마세요. `createTxId`를 지정한다면 새로고침한 뒤에도 같은 ID가 다시 나오지 않아야 합니다.

### Rust: 사용자 정의 컬렉션

직접 구현한 `CollectionBridgeTarget` / `SyncCollectionBridgeTarget`의 `snapshot_wire()`는 커밋된 행만 빠짐없이 반환해야 합니다. 기본 구현이 있는 메서드 세 개가 추가되었습니다:

| 메서드 | 기본 동작 | 재정의가 필요한 경우 |
| :--- | :--- | :--- |
| `row_id` | 행의 `id` 필드 | ID 필드의 이름이 다를 때 |
| `read_row` | `snapshot_wire()`에서 검색 | 더 빠르게 찾을 수 있을 때 |
| `check_patch` | 모두 허용 | `apply_patch`가 실패할 수 있을 때(`patch.check::<T, K>()`) |

---

## 2. 클라이언트마다 세션을 두는 대신 권한 노드 하나로

클라이언트가 여럿인 서버는 지금까지 `ReplayLog`를 공유하는 `role: 'server'` 세션을 클라이언트마다 만들었습니다. 이때 세션마다 모든 커밋을 따로 기록했고, 아무도 접속하지 않은 동안의 커밋은 어느 로그에도 남지 않았습니다. 권한 노드 하나로 바꾸세요:

```ts
// 이전: 연결마다
createWireSession(scope, adapter, { role: 'server', replayLog, sessionId, collections });

// 이제: 한 번만
const authority = createWireAuthority(scope, {
  collections,
  onTransaction(tx) {
    if (isAllowed(tx)) tx.accept();
    else tx.reject('CONFLICT');
  },
});
// 그리고 연결마다
const peer = authority.connect(adapter);
```

Rust에서는 `create_wire_authority(&scope, options)`를, `SyncScope`라면 `create_sync_wire_authority`를 사용하세요. `ack`와 `nack`는 권한 노드가 보냅니다. 로그 이름도 스스로 정하므로 `sessionId`는 필요 없습니다. [서버 & 엣지 Wire Protocol v5 패턴](/ko/guides/server-and-edge-sync/)을 참고하세요.

워커나 WASM 모듈처럼 상대가 하나뿐이라면 `role: 'server'` 세션이 여전히 알맞습니다.

---

## 3. v0.7의 새 기능

- **유실되지 않는 쓰기:** 권한 노드와 연결된 클라이언트는 응답을 받을 때까지 모든 쓰기를 보관하고, 다시 연결되면 재전송합니다. 각 쓰기는 한 번만 적용됩니다. 처리 중인 개수는 `session.unansweredCount`로, 거절된 일반 쓰기는 `onRejected`로 알 수 있습니다.
- **옵티미스틱 트랜잭션의 행:** `sendOptimistic(layer, patches, { collections })`, Rust에서는 `send_optimistic_with_collections`입니다.
- **클라이언트에 대한 규칙:** TypeScript에서는 `validate`가, Rust에서는 코덱이 맞지 않는 값을 거절합니다. `maxUndecided`와 트랜잭션의 연결 정보(`tx.peer`, `tx.connection_id()`)로 [클라이언트별 제한](/ko/guides/server-and-edge-sync/#클라이언트별-제한)을 둘 수 있습니다.
- **재시작:** `authority.checkpoint()`와 `restore`로 상태, 모든 행, 결정을 다른 프로세스에 넘깁니다. 두 언어 사이에서도 가능합니다.
- **컬렉션:** `TransactionalCollection`에 `values()`, 반복, `getCommitted(id)`, `rows()`가, `QueryCollection`에 `rows()`가 추가되었습니다.
- **DevTools:** `DevtoolsPanel`과 `useDevtools`에서 `editable`을 지정할 수 있습니다.
