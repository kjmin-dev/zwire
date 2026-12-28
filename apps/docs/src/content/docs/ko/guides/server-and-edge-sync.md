---
title: "서버 & 엣지 Wire Protocol v5 패턴"
description: "Rust SyncWireAuthority(axum WebSockets), Cloudflare Durable Objects, SSE + HTTP POST 커맨드 분리를 통해 브라우저 클라이언트와 Wire Protocol v5를 연결하는 실전 패턴입니다."
sidebar:
  order: 6
---

`zwire`는 TypeScript(`@zwire/core/protocol`)와 Rust(`zwire-protocol` / `zwire`) 양쪽 모두 런타임 외부 의존성 0개를 유지하며, 실제 I/O 트랜스포트 소유권은 사용 중인 런타임(`axum`, `tokio-tungstenite`, Cloudflare Durable Objects, Deno, Bun, SSE + HTTP)에 맡깁니다. Wire Protocol v5 세션은 `WireFrame` JSON 문자열 기반의 sans-I/O 상태 머신이므로, 얇은 어댑터만으로 프로덕션 서버·엣지 권한 노드를 구성할 수 있습니다.

---

## 1. 권한 노드(Authority) 토폴로지

서버는 룸/테넌트당 하나의 **권한 노드**와 클라이언트당 하나의 연결로 구성됩니다:

1. **하나의 권한 스코프:** 멀티스레드 Rust 서버에서는 `SyncScope`, TypeScript 엣지 워커(Durable Object / 액터)에서는 인스턴스별 `ReactiveScope`.
2. **그 위의 권한 노드 하나:** Rust에서는 `create_sync_wire_authority`(단일 스레드 `Scope`는 `create_wire_authority`), TypeScript에서는 `@zwire/core/protocol/authority`의 `createWireAuthority`. 스코프와 수명을 함께하며 리플레이 로그를 소유합니다.
3. **클라이언트당 `connect(adapter)` 한 번:** 소켓이 닫힐 때 정리합니다.

연결마다 세션을 두는 방식에서 틀리기 쉬운 부분을 권한 노드가 처리합니다:

- **모든 커밋은 한 번만 기록됩니다.** 누가 썼는지, 연결된 클라이언트가 있는지와 무관합니다. 돌아온 클라이언트는 놓친 커밋만 정확히 받고, 로그에 더 이상 없으면 스냅샷을 받습니다.
- **커밋당 작업량이 클라이언트 수만큼 늘지 않습니다.** 번호 부여, 기록, 인코딩은 한 번만 하고 같은 텍스트를 모두에게 보냅니다.
- **유실된 쓰기는 다시 전송되고 한 번만 적용됩니다.** 클라이언트는 일반 쓰기와 옵티미스틱 쓰기를 응답받을 때까지 보관했다가 재연결 후 다시 보내고, 권한 노드는 `txId`로 이를 알아봅니다.

클라이언트는 기본 capability의 `createWireSession` / `create_wire_session`만 있으면 됩니다. 여러 클라이언트를 위해 `ReplayLog`를 공유하는 서버 세션(`role: 'server'`)을 한 스코프에 여러 개 붙이지 마세요. 세션마다 모든 커밋을 다시 기록합니다.

---

## 2. Rust `axum` WebSocket 권한 서버 (`SyncWireAuthority`)

`tokio::sync::mpsc` 채널 위로 `SyncWireFrameAdapter`를 구현합니다. `send`는 커밋 직후 로그 순서대로 한 번에 하나씩 호출되므로, 네트워크를 기다리지 말고 프레임을 넘기기만 해야 합니다:

```rust
use std::sync::{Arc, Mutex};
use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use tokio::{sync::mpsc, time::{Duration, timeout}};
use zwire::core::SyncCleanupFn;
use zwire::prelude::*;

type FrameCallback = Arc<dyn Fn(&WireFrame) + Send + Sync>;

struct WsFrameAdapter {
    tx: mpsc::UnboundedSender<Arc<str>>,
    inbound: Arc<Mutex<Option<FrameCallback>>>,
}

impl SyncWireFrameAdapter for WsFrameAdapter {
    fn send(&self, frame: &WireFrame) {
        let _ = self.tx.send(frame.to_json().into());
    }

    // 여러 클라이언트에 보내는 프레임: 모두 같은 텍스트를 받습니다.
    fn send_shared(&self, frame: &SharedFrame) {
        let _ = self.tx.send(frame.json());
    }

    fn subscribe(&self, on_frame: FrameCallback) -> SyncCleanupFn {
        *self.inbound.lock().unwrap_or_else(|e| e.into_inner()) = Some(on_frame);
        let slot = Arc::clone(&self.inbound);
        Box::new(move || {
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
        })
    }
}

// 룸당 한 번 생성합니다. 프로세스를 시작할 때마다 로그가 새 무작위 식별자를 갖습니다.
pub fn create_room(scope: &SyncScope, orders: Orders) -> Arc<SyncWireAuthority> {
    let options = SyncWireAuthorityOptions::new()
        .replay_size(1024)
        .heartbeat_ms(15_000)
        .bind_collection("orders", orders)
        .on_transaction(|tx| {
            if is_allowed(tx.patches(), tx.collections()) {
                tx.accept();
            } else {
                tx.reject(WireErrorCode::Conflict, Some("stale price".into()), Some(false));
            }
        });
    Arc::new(create_sync_wire_authority(scope, options))
}

// 클라이언트당 한 번 호출합니다.
pub async fn handle_socket(socket: WebSocket, room: Arc<SyncWireAuthority>) {
    let (mut ws_sink, mut ws_stream) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Arc<str>>();
    let inbound: Arc<Mutex<Option<FrameCallback>>> = Arc::default();
    // 드롭되면 연결이 해제됩니다.
    let _peer = room.connect(WsFrameAdapter { tx, inbound: Arc::clone(&inbound) });

    let writer = tokio::spawn(async move {
        while let Some(json) = rx.recv().await {
            if ws_sink.send(Message::Text((&*json).into())).await.is_err() {
                break;
            }
        }
    });

    // 끊긴 연결도 몇 분 동안 열린 것처럼 보일 수 있습니다. 클라이언트는 15초마다 핑을 보냅니다.
    while let Ok(Some(Ok(message))) = timeout(Duration::from_secs(45), ws_stream.next()).await {
        let Message::Text(text) = message else { continue };
        if let Ok(frame) = WireFrame::from_json(text.as_str()) {
            // 트랜잭션과 이펙트가 실행될 수 있으므로 호출 전에 뮤텍스를 해제합니다.
            let on_frame = inbound.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if let Some(on_frame) = on_frame {
                on_frame(&frame);
            }
        }
    }
    writer.abort();
}
```

같은 서버를 의존성 없이 TCP로 구현한 코드는 [Rust ↔ TypeScript 예제](/examples/rust-ts-sync/)에 있습니다.

클라이언트가 느려 무제한 큐가 부담된다면 유한 채널을 쓰고, 가득 차면 연결을 닫으세요. 다시 연결하면 놓친 커밋을 받습니다.

### 트랜잭션 승인과 거절

`on_transaction`이 없으면 공유된 키와 컬렉션의 변경을 모두 승인합니다. 지정하면 각 트랜잭션이 `SyncWireTransaction`으로 한 번씩 전달되며, 다른 스레드나 태스크로 옮겨 나중에 결정해도 됩니다:

- **`tx.accept()`**: 클라이언트가 보낸 그대로 커밋합니다.
- **`tx.accept_with(|| { … })`**: 대신 클로저가 스코프에 쓴 내용을 커밋합니다. 클라이언트는 최종 값을 받습니다.
- **`tx.reject(code, reason, retryable)`**: 아무것도 커밋하지 않고 클라이언트를 현재 값으로 되돌립니다. 트랜잭션을 그냥 드롭해도 같습니다.

키나 컬렉션의 Rust 타입으로 디코딩되지 않는 값과 행은 여기까지 오지 않고, 트랜잭션이 `INVALID_VALUE`로 거절됩니다. TypeScript는 런타임에 타입이 없으므로 `validate` 옵션에 검사를 지정하세요. 지정하지 않으면 클라이언트가 공유 키에 어떤 JSON 값이든 저장할 수 있습니다.

거절된 옵티미스틱 트랜잭션은 해당 레이어로, 거절된 일반 쓰기는 `on_rejected` / `onRejected`로 클라이언트에 알려집니다.

일부 키만 읽고 쓰게 하려면 `room.connect_filtered(adapter, filter)`로 연결하세요. 권한이 같은 클라이언트끼리 하나의 `filter`를 공유하면 인코딩된 프레임도 공유합니다.

### 클라이언트별 제한

- **결정을 기다리는 트랜잭션 수:** 데이터베이스 조회처럼 결정에 시간이 걸리면, 클라이언트가 결정보다 빠르게 트랜잭션을 보낼 수 있습니다. 한 연결에서 `max_undecided` / `maxUndecided`개(기본 8192개)가 결정을 기다리는 동안 새 트랜잭션은 `RATE_LIMITED`로 거절됩니다. 다른 클라이언트에는 영향이 없습니다.
- **속도:** 트랜잭션에서 어느 연결로 들어왔는지 알 수 있습니다. Rust의 `tx.connection_id()`는 `connect`가 반환한 `SyncWirePeer`의 값과 같고, TypeScript의 `tx.peer`는 그 핸들 자체입니다. 연결별로 세어 지나친 요청을 거절하세요:

```ts
import { type WirePeerHandle, type WireTransaction } from '@zwire/core/protocol/authority';

const spent = new WeakMap<WirePeerHandle, { second: number; count: number }>();

function decide(tx: WireTransaction): void {
  const second = Math.floor(Date.now() / 1000);
  let now = spent.get(tx.peer);
  if (now?.second !== second) spent.set(tx.peer, (now = { second, count: 0 }));
  if (++now.count > 100) tx.reject('RATE_LIMITED', { retryable: true });
  else tx.accept();
}
```

- **크기와 개수:** 메시지 크기는 서버가 읽는 곳에서(예: WebSocket의 `max_message_size`), 사용자별 연결 수는 인증하는 곳에서 제한하세요. 새 연결은 한도를 처음부터 다시 셉니다.

거절된 트랜잭션은 클라이언트에서 취소되며, 응답이 `retryable`이면 다시 시도하도록 안내할 수 있습니다. 오프라인에서 작업한 클라이언트는 돌아올 때 한꺼번에 보내므로 한도에 여유를 두세요.

---

## 3. Cloudflare Workers & Durable Objects (`createWireAuthority`)

Durable Object는 단일 스레드 액터이므로 `ReactiveScope`와 그 권한 노드에 1:1로 대응됩니다. `authority.checkpoint()`가 반환하는 값(상태, 커밋된 모든 행, 최근 트랜잭션에 대한 결정)을 저장하세요. 축출된 액터는 새 권한 노드, 즉 새 로그로 깨어나므로 돌아온 클라이언트가 스냅샷을 받습니다. 응답을 놓친 클라이언트가 트랜잭션을 다시 보내면 새 권한 노드가 체크포인트를 보고 이미 처리한 것임을 알아봅니다:

```ts
import { createScope, disposeScope, type ReactiveScope } from '@zwire/core';
import { decodeFrame, encodeFrame, hydratable, type WireFrame } from '@zwire/core/protocol';
import {
  createWireAuthority,
  decodeCheckpoint,
  encodeCheckpoint,
  type WireAuthorityHandle,
} from '@zwire/core/protocol/authority';

export class RoomAuthority {
  private readonly scope: ReactiveScope;
  private readonly authority: WireAuthorityHandle;

  constructor(saved?: string) {
    this.scope = createScope();
    const balance = hydratable('balance', 1000, { scope: this.scope });
    // 기본값으로 새 로그 이름을 만듭니다. 축출 후 재시작에 맞는 동작입니다.
    this.authority = createWireAuthority(this.scope, {
      ...(saved && { restore: decodeCheckpoint(saved) }),
      // 이 키에 다른 값이 오면 INVALID_VALUE로 거절합니다.
      validate: { balance: Number.isSafeInteger as (value: unknown) => boolean },
      heartbeatMs: 15_000,
      heartbeatTimeoutMs: 45_000,
      onTransaction(tx) {
        const next = tx.patches.find((p) => p.key === 'balance')?.value as number | undefined;
        if (next === undefined) tx.accept();
        else if (next < 0) tx.reject('CONFLICT', { reason: 'overdrawn' });
        else tx.accept(() => balance.set(Math.min(next, 5000)));
      },
    });
  }

  attachSocket(ws: WebSocket): void {
    let onFrame: ((frame: WireFrame) => void) | undefined;
    const peer = this.authority.connect({
      send(frame) {
        // 이 프레임을 받는 모든 클라이언트에 대해 한 번만 인코딩됩니다.
        if (ws.readyState === WebSocket.OPEN) ws.send(encodeFrame(frame));
      },
      subscribe(listener) {
        onFrame = listener;
        return () => {
          onFrame = undefined;
        };
      },
      // 응답이 끊긴 클라이언트에 대해 호출됩니다.
      close: () => ws.close(),
    });
    ws.addEventListener('message', (ev) => {
      if (typeof ev.data === 'string') onFrame?.(decodeFrame(ev.data));
    });
    ws.addEventListener('close', () => peer.dispose());
  }

  checkpoint(): string {
    return encodeCheckpoint(this.authority.checkpoint());
  }

  dispose(): void {
    this.authority.dispose();
    disposeScope(this.scope);
  }
}
```

브라우저에서는 `@zwire/core/protocol/transports`의 `createWebSocketFrameAdapter`와 `@zwire/{react,vue,solid,svelte}/protocol`의 `useWireSession`을 연결합니다. `autoResume`이 기본 `true`이므로 재연결 시 `hello(afterSeq, sessionId)`를 자동으로 보내 누락 프레임이나 스냅샷을 받고, 이어서 응답받지 못한 트랜잭션을 다시 보냅니다. `session.unansweredCount`로 아직 응답받지 못한 트랜잭션 수를 알 수 있어 "저장 중…" 표시에 쓸 수 있습니다.

---

## 4. SSE 읽기 스트림 + HTTP POST 커맨드 분리

읽기 비중이 높고 WebSocket이 불필요한 엣지/CDN 환경에서는 `createEventSourceFrameAdapter`(`@zwire/core/protocol/transports`)로 SSE 스트림과 HTTP `POST` 쓰기를 결합할 수 있습니다:

```ts
import { createWireSession } from '@zwire/core/protocol';
import { createEventSourceFrameAdapter } from '@zwire/core/protocol/transports';

const adapter = createEventSourceFrameAdapter({
  url: '/api/rooms/42/events',
  pushUrl: '/api/rooms/42/frames',
});

const session = createWireSession(scope, adapter, {
  role: 'client',
  peerId: 'browser-sse',
});
```

서버에서는 이벤트 스트림마다 어댑터를 하나씩 `connect`합니다. `send`는 `data: <WireFrame JSON>\n\n`을 쓰고, 해당 클라이언트의 `POST` 프레임은 어댑터가 `subscribe`에서 받은 리스너로 전달합니다.

---

## 5. 프로덕션 체크리스트

- **필요 없이 `logId` / `log_id`를 지정하지 않기:** 무작위 기본값 덕분에 프로세스를 시작할 때마다 새 로그가 되어 돌아온 클라이언트가 `snapshot`으로 복구됩니다. 체크포인트 이후 커밋이 하나도 없을 때만 식별자를 유지하세요. 그 체크포인트의 `logId`를 전달하면 돌아온 클라이언트가 스냅샷 없이 이어 갑니다.
- **"한 번만 적용"은 마지막 체크포인트까지 보장:** 권한 노드는 결정을 기억하며(`historySize`, 기본 8192개 트랜잭션), 체크포인트에는 상태와 결정이 함께 들어갑니다. 비정상 종료되면 체크포인트 이후의 커밋은 그 결정과 함께 사라집니다. 이때 응답을 받지 못한 클라이언트는 트랜잭션을 다시 보내고 새 권한 노드가 다시 결정하지만, 이미 응답을 받은 클라이언트는 다시 보내지 않습니다. 커밋을 하나도 잃으면 안 된다면 `tx.accept()`를 호출하기 전에 체크포인트나 변경 내용을 저장하세요.
- **체크포인트는 트랜잭션 사이에 생성:** 멀티스레드 Rust 서버에서는 그 순간 다른 스레드가 쓰거나 프레임을 전달하지 않아야 합니다.
- **끊긴 연결을 양쪽에서 감지:** `heartbeatMs`를 지정하면 클라이언트가 핑을 보냅니다. 핑에 응답이 없으면 어댑터에 `reconnect()`가 있는 클라이언트는 연결을 교체하며, `@zwire/core/protocol/transports`의 어댑터가 이를 지원합니다. TypeScript 서버에서는 `heartbeatTimeoutMs`가 응답 없는 클라이언트의 연결을 끊고, Rust에서는 읽기에 타임아웃을 두세요.
- **클라이언트 하나가 쓸 수 있는 자원 제한:** `maxUndecided`, 속도, 메시지 크기를 지정하세요([클라이언트별 제한](#클라이언트별-제한)).
- **연결 끊김 시간에 맞춘 리플레이 로그 크기 산정:** 모바일 일시 단절 시 스냅샷 재전송을 피할 만큼 `replaySize`(기본 커밋 1024개)를 크게 잡되, 윈도우 밖 `afterSeq`는 자동으로 `snapshot` 폴백됩니다.
- **64비트 `WireSeq` (`number | bigint`) 무손실 유지:** 서버가 `2^53 - 1`을 초과하는 64비트 DB/Snowflake LSN을 사용한다면 `lastAppliedSeq`를 `Number(...)`로 강제 변환하지 마세요.
- **같은 `txId`를 두 번 쓰지 않기:** 권한 노드는 이미 아는 `txId`를 재전송으로 보고 적용하지 않습니다. 기본 ID는 고유합니다. `createTxId`를 직접 지정한다면 사용자·기기 이름과 페이지를 열 때마다 처음부터 세는 카운터만으로는 부족하며, 세션마다 무작위 값을 포함해야 합니다.
- **Rust 콜백 중 뮤텍스 점유 금지:** `on_frame(&frame)` 호출이나 `SyncScope` 쓰기 전에 반드시 `Arc` 리스너를 복제하고 `MutexGuard`를 해제하세요.

관련 문서: [와이어 프로토콜 & 교차 언어 동기화](/ko/guides/wire-and-sync/), [옵티미스틱 레이어 & STM Draft](/ko/guides/optimistic-tx/), [Wire Protocol v5](/ko/protocol/specification/).
