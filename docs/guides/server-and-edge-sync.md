# Server & Edge Wire Protocol v5 Patterns

`zwire` stays strictly zero-dependency in both TypeScript (`@zwire/core/protocol`) and Rust (`zwire-protocol` / `zwire`), leaving transport ownership to your runtime (`axum`, `tokio-tungstenite`, Cloudflare Durable Objects, Deno, Bun, or standard SSE + HTTP). Because every Wire Protocol v5 session is sans-I/O over `WireFrame` JSON strings, connecting a real server or edge authority takes only a thin adapter.

---

## 1. Authority Topology

A production Wire Protocol v5 authority has three pieces:

1. **One authoritative scope per room/tenant:** `SyncScope` in multi-threaded Rust servers, or one `ReactiveScope` per Durable Object / actor in TypeScript edge workers.
2. **One bounded `ReplayLog` and matching `sessionId`:** Pass an unprefixed identifier such as `boot_id` or `crypto.randomUUID()` to `session_id(...)` / `sessionId`. The server automatically advertises it on the wire as `log:<sessionId>`.
3. **One `SyncWireSession` / `WireSession` per connected client** attached to that scope (or sharing a single log broadcast fan-out), disposed cleanly when the socket closes.

When a process restarts with a fresh in-memory `ReplayLog`, generating a new `sessionId` guarantees returning clients see a foreign `log:` identity and receive `welcome(resumed: false)` + `snapshot` instead of replaying unrelated sequence numbers.

---

## 2. Rust `axum` WebSocket Authority (`SyncScope` + `SyncWireSession`)

In Rust, implement `SyncWireFrameAdapter` over a bounded/unbounded channel (`tokio::sync::mpsc`) so `SyncWireSession::send` never blocks inside a reactive commit:

```rust,ignore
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

    // Each restart allocates a new `boot_id` (emitted on the wire as `log:<boot_id>`).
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
            // Release the mutex before invoking `cb(&frame)` to stay deadlock-free.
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

### Validating optimistic client mutations

When a client sends a `patch` with `requiresAck: true`, validate the business invariant against `scope` before deciding:

- **Accepted as sent:** commit the authoritative change and reply with `session.ack(tx_id, Some(seq), None, None)` so the client settles its `OptimisticLayer` atomically.
- **Accepted with server-adjusted values:** pass the authoritative `Some(patches)` (and optional `Some(collections)`) to `session.ack(...)`.
- **Rejected:** reply with `session.nack_with_collections(tx_id, WireErrorCode::Conflict, Some("stale price".into()), None, Some(false), corrective_patches, corrective_collections)` so the client reverts its optimistic layer and converges in one batch.

---

## 3. Cloudflare Workers & Durable Objects (`ReactiveScope` + `createWireSession`)

Cloudflare Durable Objects provide single-threaded actor isolation that maps 1:1 to a `ReactiveScope` and `ReplayLog`. Persist committed state with `dehydrate(scope)` and allocate a fresh `sessionId` whenever an evicted actor wakes with a cold `ReplayLog`:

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
  // New in-memory ReplayLog => new sessionId (advertised as `log:<id>` on the wire).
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

On the browser side, pair this with `createWebSocketFrameAdapter` (`@zwire/core/protocol/transports`) and `useWireSession` (`@zwire/{react,vue,solid,svelte}/protocol`). Because `autoResume` defaults to `true`, a reconnecting client sends `hello(afterSeq, sessionId)` automatically: if the Durable Object stayed warm, missing frames replay incrementally from `ReplayLog`; if it evicted and restarted with a new `logId`, the client receives `welcome(resumed: false)` + `snapshot` while keeping in-flight `OptimisticLayer` edits rebased on top.

---

## 4. SSE Read Stream + HTTP POST Command Split

For CDN/edge architectures where inbound traffic is read-heavy and WebSockets are unnecessary, stream sequenced `patch` and `snapshot` frames over Server-Sent Events using `createEventSourceFrameAdapter` (`@zwire/core/protocol/transports`):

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

Server endpoints emit `data: <WireFrame JSON>\n\n` on the SSE stream and validate `POST` frames before broadcasting sequenced `patch` or `ack`/`nack` replies down the stream.

---

## 5. Production Checklist

- **Never reuse a `sessionId` after losing log entries:** If a restarted process cannot restore the exact `ReplayLog` frames that were already sent, generate a new `sessionId` so returning clients always recover via `snapshot`.
- **Size `ReplayLog` to your disconnect window:** A larger buffer avoids `snapshot` transfers after brief mobile drops; evicted `afterSeq` requests fall back to `snapshot` automatically.
- **Keep `WireSeq` lossless (`number | bigint`):** Do not coerce `lastAppliedSeq` or `ReplayLog` sequence numbers with `Number(...)` if your server initializes LSNs from 64-bit database/Snowflake counters above `2^53 - 1`.
- **Namespace `txId` per peer:** Configure `createTxId` with a peer-unique prefix (e.g. `cli_<peer>_<n>`, `srv_<n>`) so outbound echo suppression never collides across peers.
- **Never hold mutexes across callbacks in Rust:** Always clone `Arc` listeners and drop `MutexGuard` before invoking `on_frame(&frame)` or mutating `SyncScope`.

See also: [Wire Protocol & Cross-Language Sync](wire-and-sync.md), [Optimistic Layers & STM Drafts](optimistic-tx.md), and the [Wire Protocol v5](../../spec/protocol.md) specification.
