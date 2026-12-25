---
title: "서버 & 엣지 Wire Protocol v5 패턴"
description: "Rust SyncWireSession(axum WebSockets), Cloudflare Durable Objects, SSE + HTTP POST 커맨드 분리를 통해 브라우저 클라이언트와 Wire Protocol v5를 연결하는 실전 패턴입니다."
sidebar:
  order: 6
---

`zwire`는 TypeScript(`@zwire/core/protocol`)와 Rust(`zwire-protocol` / `zwire`) 양쪽 모두 런타임 외부 의존성 0개를 유지하며, 실제 I/O 트랜스포트 소유권은 사용 중인 런타임(`axum`, `tokio-tungstenite`, Cloudflare Durable Objects, Deno, Bun, SSE + HTTP)에 맡깁니다. Wire Protocol v5 세션은 `WireFrame` JSON 문자열 기반의 sans-I/O 상태 머신이므로, 얇은 어댑터만으로 프로덕션 서버·엣지 권한 노드를 구성할 수 있습니다.

---

## 1. 권한 노드(Authority) 토폴로지

프로덕션 Wire Protocol v5 서버는 세 요소로 구성됩니다:

1. **룸/테넌트당 하나의 권한 스코프:** 멀티스레드 Rust 서버에서는 `SyncScope`, TypeScript 엣지 워커(Durable Object / 액터)에서는 인스턴스별 `ReactiveScope`.
2. **하나의 유한 `ReplayLog`와 대응하는 `sessionId`:** `session_id(...)` / `sessionId`에는 접두사 없는 식별자(`boot_id`, `crypto.randomUUID()` 등)를 전달합니다. 서버가 와이어에 자동으로 `log:<sessionId>`로 광고합니다.
3. **연결된 클라이언트당 하나의 `SyncWireSession` / `WireSession`:** 소켓이 닫힐 때 반드시 `dispose()`로 정리합니다.

프로세스가 새 인메모리 `ReplayLog`로 재시작될 때마다 새 `sessionId`를 발급하면, 재연결한 클라이언트가 다른 로그임을 즉시 인식하고 관련 없는 LSN 리플레이 대신 `welcome(resumed: false)` + `snapshot`으로 안전하게 복구됩니다.

---

## 2. Rust `axum` WebSocket 권한 서버 (`SyncScope` + `SyncWireSession`)

Rust에서는 `tokio::sync::mpsc` 채널 위로 `SyncWireFrameAdapter`를 구현해 `SyncWireSession::send`가 반응형 커밋 도중 블로킹되지 않도록 분리합니다:

```rust
use std::sync::{Arc, Mutex};
use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use zwire::core::SyncCleanupFn;
use zwire::prelude::*;

type FrameCallback = Arc<dyn Fn(&WireFrame) + Send + Sync>;

struct WsFrameAdapter {
    tx: mpsc::UnboundedSender<String>,
    inbound: Arc<Mutex<Option<FrameCallback>>>,
}

impl SyncWireFrameAdapter for WsFrameAdapter {
    fn send(&self, frame: &WireFrame) {
        let _ = self.tx.send(frame.to_json());
    }

    fn subscribe(&self, on_frame: FrameCallback) -> SyncCleanupFn {
        *self.inbound.lock().unwrap_or_else(|e| e.into_inner()) = Some(on_frame);
        let slot = Arc::clone(&self.inbound);
        Box::new(move || {
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
        })
    }
}

pub async fn handle_socket(
    socket: WebSocket,
    scope: SyncScope,
    orders: SyncReactiveCollection<Order, String, fn(&Order) -> String, fn(&Order, &Order) -> core::cmp::Ordering>,
    boot_id: String,
) {
    let (mut ws_sink, mut ws_stream) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let inbound: Arc<Mutex<Option<FrameCallback>>> = Arc::new(Mutex::new(None));

    // 재시작마다 새 `boot_id`를 발급합니다(와이어에는 `log:<boot_id>`로 전송됨).
    let mut session = create_sync_wire_session(
        &scope,
        WsFrameAdapter { tx, inbound: Arc::clone(&inbound) },
        SyncWireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("axum-authority")
            .session_id(boot_id)
            .replay_log(ReplayLog::new(512))
            .field_deltas(true)
            .bind_collection("orders", orders),
    );

    let writer = tokio::spawn(async move {
        while let Some(json) = rx.recv().await {
            if ws_sink.send(Message::Text(json.into())).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(Message::Text(text))) = ws_stream.next().await {
        if let Ok(frame) = WireFrame::from_json(text.as_str()) {
            // 데드락 방지를 위해 `cb(&frame)` 호출 전에 반드시 뮤텍스를 해제합니다.
            let cb = inbound.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if let Some(cb) = cb {
                cb(&frame);
            }
        }
    }

    session.dispose();
    writer.abort();
}
```

### 옵티미스틱 클라이언트 뮤테이션 검증

클라이언트가 `requiresAck: true`인 `patch`를 보내면 `scope` 기준으로 도메인 불변 조건을 검증한 뒤 응답합니다:

- **송신 값 그대로 승인:** 서버 상태를 커밋하고 `session.ack(tx_id, Some(seq), None, None)`으로 응답하면 클라이언트가 `OptimisticLayer`를 원자적으로 확정합니다.
- **서버 보정 값으로 승인:** 최종 확정된 `Some(patches)`(및 선택적 `Some(collections)`)를 `session.ack(...)`에 전달합니다.
- **거절:** `session.nack_with_collections(tx_id, WireErrorCode::Conflict, Some("stale price".into()), None, Some(false), corrective_patches, corrective_collections)`로 응답하면 클라이언트가 단일 배치에서 레이어를 롤백하고 보정 값을 적용합니다.

---

## 3. Cloudflare Workers & Durable Objects (`ReactiveScope` + `createWireSession`)

Cloudflare Durable Object의 단일 스레드 액터 격리는 `ReactiveScope` + `ReplayLog`와 1:1로 대응됩니다. `dehydrate(scope)`로 확정 상태를 체크포인트하고, 축출(eviction) 후 콜드 `ReplayLog`로 기동될 때마다 새 `sessionId`를 생성하세요:

```ts
import { createScope, disposeScope, type ReactiveScope } from '@zwire/core';
import {
  ReplayLog,
  createWireSession,
  decodeFrame,
  dehydrate,
  encodeFrame,
  hydratable,
  hydrate,
  type HydratedState,
  type WireFrame,
  type WireSessionHandle,
} from '@zwire/core/protocol';

export class RoomAuthority {
  private readonly scope: ReactiveScope;
  private readonly replayLog = new ReplayLog(256);
  // 새 인메모리 ReplayLog마다 새 sessionId 발급(와이어에는 `log:<id>`로 광고됨).
  private readonly logId = crypto.randomUUID();
  private readonly sessions = new Map<WebSocket, WireSessionHandle>();

  constructor(initialSnapshot?: HydratedState) {
    this.scope = createScope();
    if (initialSnapshot) hydrate(this.scope, initialSnapshot);
    hydratable('balance', 1000, { scope: this.scope });
  }

  attachSocket(ws: WebSocket): void {
    let onFrame: ((frame: WireFrame) => void) | undefined;
    const session = createWireSession(
      this.scope,
      {
        send(frame) {
          if (ws.readyState === WebSocket.OPEN) ws.send(encodeFrame(frame));
        },
        subscribe(listener) {
          onFrame = listener;
          return () => {
            onFrame = undefined;
          };
        },
      },
      {
        role: 'server',
        peerId: 'room-do',
        sessionId: this.logId,
        replayLog: this.replayLog,
        fieldDeltas: true,
      },
    );

    this.sessions.set(ws, session);
    ws.addEventListener('message', (ev) => {
      if (typeof ev.data === 'string') onFrame?.(decodeFrame(ev.data));
    });
    ws.addEventListener('close', () => {
      this.sessions.delete(ws);
      session.dispose();
    });
  }

  checkpoint(): HydratedState {
    return dehydrate(this.scope);
  }

  dispose(): void {
    for (const session of this.sessions.values()) session.dispose();
    this.sessions.clear();
    disposeScope(this.scope);
  }
}
```

브라우저에서는 `@zwire/core/protocol/transports`의 `createWebSocketFrameAdapter`와 `@zwire/{react,vue,solid,svelte}/protocol`의 `useWireSession`을 연결합니다. `autoResume`이 기본 `true`이므로 재연결 시 `hello(afterSeq, sessionId)`가 자동 전송되며, 액터가 유지된 경우 `ReplayLog`에서 누락 프레임만 증분 리플레이되고, 축출 후 재시작된 경우 진행 중인 `OptimisticLayer`를 유지한 채 `snapshot` 위로 자동 리베이스됩니다.

---

## 4. SSE 읽기 스트림 + HTTP POST 커맨드 분리

읽기 비중이 높고 WebSocket이 불필요한 엣지/CDN 환경에서는 `createEventSourceFrameAdapter`(`@zwire/core/protocol/transports`)로 SSE 스트림과 HTTP `POST` 쓰기를 결합할 수 있습니다:

```ts
import { createWireSession, encodeFrame } from '@zwire/core/protocol';
import { createEventSourceFrameAdapter } from '@zwire/core/protocol/transports';

const adapter = createEventSourceFrameAdapter({
  url: '/api/rooms/42/events',
  async send(frame) {
    await fetch('/api/rooms/42/frames', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: encodeFrame(frame),
    });
  },
});

const session = createWireSession(scope, adapter, {
  role: 'client',
  peerId: 'browser-sse',
});
```

서버는 SSE 스트림으로 `data: <WireFrame JSON>\n\n`을 전송하고, `POST` 엔드포인트에서 커맨드를 검증한 뒤 시퀀스 `patch` 또는 `ack`/`nack` 프레임을 브로드캐스트합니다.

---

## 5. 프로덕션 체크리스트

- **로그 항목을 잃은 뒤 `sessionId` 재사용 금지:** 재시작한 서버가 이미 전송한 `ReplayLog` 프레임을 그대로 복원하지 못한다면 반드시 새 `sessionId`를 발급해 클라이언트가 `snapshot`으로 복구되도록 하세요.
- **연결 끊김 시간에 맞춘 `ReplayLog` 크기 산정:** 모바일 일시 단절 시 스냅샷 재전송을 피할 만큼 충분히 크게 잡되, 윈도우 밖 `afterSeq`는 자동으로 `snapshot` 폴백됩니다.
- **64비트 `WireSeq` (`number | bigint`) 무손실 유지:** 서버가 `2^53 - 1`을 초과하는 64비트 DB/Snowflake LSN을 사용한다면 `lastAppliedSeq`를 `Number(...)`로 강제 변환하지 마세요.
- **피어별 `txId` 네임스페이스 분리:** 에코 억제가 피어 간 충돌하지 않도록 `createTxId`에 피어 고유 접두사(`cli_<peer>_<n>`, `srv_<n>`)를 부여하세요.
- **Rust 콜백 중 뮤텍스 점유 금지:** `on_frame(&frame)` 호출이나 `SyncScope` 쓰기 전에 반드시 `Arc` 리스너를 복제하고 `MutexGuard`를 해제하세요.

관련 문서: [와이어 프로토콜 & 교차 언어 동기화](/ko/guides/wire-and-sync/), [옵티미스틱 레이어 & STM Draft](/ko/guides/optimistic-tx/), [Wire Protocol v5](/ko/protocol/specification/).
