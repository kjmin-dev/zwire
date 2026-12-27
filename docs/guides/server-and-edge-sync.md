# Server & Edge Wire Protocol v5 Patterns

`zwire` stays strictly zero-dependency in both TypeScript (`@zwire/core/protocol`) and Rust (`zwire-protocol` / `zwire`), leaving transport ownership to your runtime (`axum`, `tokio-tungstenite`, Cloudflare Durable Objects, Deno, Bun, or standard SSE + HTTP). Because every Wire Protocol v5 session is sans-I/O over `WireFrame` JSON strings, connecting a real server or edge authority takes only a thin adapter.

---

## 1. Authority Topology

A server is one **authority** per room or tenant, and one connection per client:

1. **One authoritative scope:** a `SyncScope` in multi-threaded Rust servers, or one `ReactiveScope` per Durable Object / actor in TypeScript edge workers.
2. **One authority on it:** `create_sync_wire_authority` (`create_wire_authority` for a single-threaded `Scope`) in Rust, or `createWireAuthority` from `@zwire/core/protocol/authority` in TypeScript. It lives as long as the scope and owns the replay log.
3. **One `connect(adapter)` per client**, disposed when the socket closes.

The authority takes care of what is easy to get wrong with one session per connection:

- **Every commit is logged once**, whoever made it and whether or not anybody is connected. A client that was away gets exactly the commits it missed, or a snapshot if those are not in the log anymore.
- **The work per commit does not multiply with the clients:** it is numbered, logged, and encoded once, and the same text goes to all of them.
- **Lost writes are sent again and applied once.** Clients keep every write, plain or optimistic, until the authority has answered it, and repeat the unanswered ones after a reconnect. The authority recognizes them by `txId`.

A client needs nothing but `createWireSession` / `create_wire_session` with its default capabilities. Do not attach server sessions (`role: 'server'`) with a shared `ReplayLog` to one scope to serve several clients: each of them would log every commit again.

---

## 2. Rust `axum` WebSocket Authority (`SyncWireAuthority`)

Implement `SyncWireFrameAdapter` over a channel (`tokio::sync::mpsc`). `send` runs right after a commit, one call at a time and in the order of the log, so it has to hand the frame over and must not wait for the network:

```rust,ignore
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

    // Frames for several clients: all of them get the same text.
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

// Once per room. The log gets a new random identity with each start of the process.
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

// Once per client.
pub async fn handle_socket(socket: WebSocket, room: Arc<SyncWireAuthority>) {
    let (mut ws_sink, mut ws_stream) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Arc<str>>();
    let inbound: Arc<Mutex<Option<FrameCallback>>> = Arc::default();
    // Disconnects when it is dropped.
    let _peer = room.connect(WsFrameAdapter { tx, inbound: Arc::clone(&inbound) });

    let writer = tokio::spawn(async move {
        while let Some(json) = rx.recv().await {
            if ws_sink.send(Message::Text((&*json).into())).await.is_err() {
                break;
            }
        }
    });

    // A dead connection can look open for minutes. Clients ping every 15 seconds, see above.
    while let Ok(Some(Ok(message))) = timeout(Duration::from_secs(45), ws_stream.next()).await {
        let Message::Text(text) = message else { continue };
        if let Ok(frame) = WireFrame::from_json(text.as_str()) {
            // Release the mutex before the call: it may run transactions and effects.
            let on_frame = inbound.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if let Some(on_frame) = on_frame {
                on_frame(&frame);
            }
        }
    }
    writer.abort();
}
```

The [Rust ↔ TypeScript example](../../examples/rust-ts-sync/README.md) has the same server over plain TCP and without dependencies.

Use a bounded channel and close the connection when it is full if clients may be too slow for an unbounded queue. They get what they missed when they return.

### Deciding on transactions

Without `on_transaction` every change of a shared key or collection is accepted. With it, each transaction is handed over once as a `SyncWireTransaction`, which may be moved to another thread or task and decided later:

- **`tx.accept()`** commits what the client sent.
- **`tx.accept_with(|| { … })`** commits what the closure writes to the scope instead. The client gets the resulting values.
- **`tx.reject(code, reason, retryable)`** commits nothing, and the client goes back to the current values. Dropping the transaction does the same.

Values and rows that do not decode as the Rust type of their key or collection never get that far: the transaction is refused with `INVALID_VALUE`. TypeScript has no types at run time, so name the checks in the `validate` option. Without one, a client can store any JSON value under a shared key.

A client is told about refused optimistic transactions through their layer, and about refused plain writes through `on_rejected` / `onRejected`.

To show or accept only some keys, connect the client with `room.connect_filtered(adapter, filter)`. Share one `filter` between the clients with the same rights, so that they share the encoded frames, too.

### Limits for each client

- **Undecided transactions:** If deciding takes time, for example because of a database, a client can send transactions faster than you decide on them. While `max_undecided` / `maxUndecided` of them (8192 by default) wait on one connection, further ones are refused with `RATE_LIMITED`. Other clients are not affected.
- **Rate:** The transaction tells which connection it came from: `tx.connection_id()` in Rust is the one of the `SyncWirePeer` that `connect` returned, and `tx.peer` in TypeScript is that handle itself. Count per connection, and refuse what is too much:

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

- **Size and number:** Limit the size of a message where your server reads it, such as `max_message_size` of the WebSocket, and the number of connections of a user where you authenticate them. A new connection starts with a new allowance.

A refused transaction is undone on the client, which can offer to try again if the answer is `retryable`. Leave room for clients that worked offline: they send everything at once when they come back.

---

## 3. Cloudflare Workers & Durable Objects (`createWireAuthority`)

A Durable Object is a single-threaded actor, which maps 1:1 to a `ReactiveScope` with its authority. Persist what `authority.checkpoint()` returns: the state, all committed rows, and the decisions about the latest transactions. An evicted actor wakes up with a new authority and thereby a new log, so that returning clients get a snapshot. If one of them repeats a transaction whose answer it missed, the new authority recognizes it from the checkpoint:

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
    // Names a new log by default, which is right after an eviction.
    this.authority = createWireAuthority(this.scope, {
      ...(saved && { restore: decodeCheckpoint(saved) }),
      // Everything else for this key is refused with INVALID_VALUE.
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
        // Encoded once for all clients that get this frame.
        if (ws.readyState === WebSocket.OPEN) ws.send(encodeFrame(frame));
      },
      subscribe(listener) {
        onFrame = listener;
        return () => {
          onFrame = undefined;
        };
      },
      // Called for a client that has gone silent.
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

On the browser side, pair this with `createWebSocketFrameAdapter` (`@zwire/core/protocol/transports`) and `useWireSession` (`@zwire/{react,vue,solid,svelte}/protocol`). Because `autoResume` defaults to `true`, a reconnecting client sends `hello(afterSeq, sessionId)` by itself, gets the missing frames or a snapshot, and then repeats what was not answered. `session.unansweredCount` tells how many transactions are still on their way, for example to show "saving…".

---

## 4. SSE Read Stream + HTTP POST Command Split

For CDN/edge architectures where inbound traffic is read-heavy and WebSockets are unnecessary, stream sequenced `patch` and `snapshot` frames over Server-Sent Events using `createEventSourceFrameAdapter` (`@zwire/core/protocol/transports`):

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

On the server, `connect` one adapter per event stream whose `send` writes `data: <WireFrame JSON>\n\n`, and pass the frames of the `POST` requests of that client to the listener the adapter got in `subscribe`.

---

## 5. Production Checklist

- **Do not set `logId` / `log_id` without need:** The random default gives every start of the process a new log, so that returning clients recover by `snapshot`. Keep the identity only if you restore a checkpoint after which nothing was committed. Pass its `logId` then, and returning clients go on without a snapshot.
- **Exactly once reaches as far as your last checkpoint:** The authority remembers its decisions (`historySize`, 8192 transactions by default), and a checkpoint has them together with the state. What was committed after the checkpoint is gone after a crash, together with its decisions. A client whose answer got lost repeats its transaction then, and the new authority decides it again; a client that did get its answer does not repeat it. If no commit may be lost, save a checkpoint, or the change itself, before you call `tx.accept()`.
- **Take checkpoints between transactions:** In a multi-threaded Rust server, no other thread may write or deliver frames at that moment.
- **Notice dead connections on both sides:** `heartbeatMs` makes clients ping. A client whose ping is not answered replaces its connection if its adapter has `reconnect()`, as those of `@zwire/core/protocol/transports` do. `heartbeatTimeoutMs` drops silent clients on a TypeScript server; in Rust, put a timeout around the read.
- **Bound what one client can cost:** Set `maxUndecided`, a rate, and a message size ([limits for each client](#limits-for-each-client)).
- **Size the replay log to your disconnect window:** A larger `replaySize` (1024 commits by default) avoids `snapshot` transfers after brief mobile drops; evicted `afterSeq` requests fall back to `snapshot` automatically.
- **Keep `WireSeq` lossless (`number | bigint`):** Do not coerce `lastAppliedSeq` or `ReplayLog` sequence numbers with `Number(...)` if your server initializes LSNs from 64-bit database/Snowflake counters above `2^53 - 1`.
- **Never use a `txId` twice:** The authority takes a known one for a repeat and does not apply it. The default ids are unique. A custom `createTxId` needs something random per session, not only a user or device name and a counter that starts over with every page load.
- **Never hold mutexes across callbacks in Rust:** Always clone `Arc` listeners and drop `MutexGuard` before invoking `on_frame(&frame)` or mutating `SyncScope`.

See also: [Wire Protocol & Cross-Language Sync](wire-and-sync.md), [Optimistic Layers & STM Drafts](optimistic-tx.md), and the [Wire Protocol v5](../../spec/protocol.md) specification.
