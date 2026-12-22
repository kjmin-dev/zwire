# zwire Open Wire Protocol Specification (v5)

This document is the language-neutral specification shared by the official **TypeScript (`@zwire/core/protocol`)** and **Rust (`zwire-protocol`)** implementations of **zwire**. Both runtimes validate exact wire and behavioral parity against [`conformance.json`](./conformance.json) and [`wire.schema.json`](./wire.schema.json).

Wire Protocol v5 is **opt-in** and coexists with backwards-compatible **v4 bare `StatePatch[]` arrays**: a JSON array (`[...]`) is always decoded as a v4 patch batch, whereas a JSON object with `"v": 5` (`{ "v": 5, "type": ... }`) is decoded as a v5 envelope frame.

---

## 1. Design Goals

1. **Zero external codec dependencies:** Every message is strict RFC-8259 JSON with no binary framing requirements, enabling direct interop across browsers, Node.js, Bun, Rust servers, Tauri, WebSockets, SSE, and edge workers.
2. **Deterministic canonical output:** Object keys MUST be serialized in lexicographical UTF-8 / code-unit order (`BTreeMap` in Rust; sorted keys in JS when canonical comparison is required) so identical logical states produce byte-identical JSON.
3. **Lossless 64-bit integer transfer across JS IEEE-754 & Rust:** JavaScript `Number` loses integer precision outside `[-9007199254740991, 9007199254740991]` (`±(2^53 - 1)`). Signed (`i64`) and unsigned (`u64`) integers outside that range are encoded as base-10 decimal strings.
4. **Optimistic-safe synchronization:** Remote hydration and sync patches update the **committed base value** of keyed signals; active optimistic layers (`@zwire/core/tx`, `zwire-tx`) automatically rebase on top without losing local in-flight intents.

---

## 2. JSON Data Model & 64-Bit Integer Encoding

All wire values belong to the RFC-8259 JSON value set: `null`, `boolean`, `number`, `string`, `array`, `object`.

### 2.1 Safe-Integer Boundary Rules

| Rust Type | Value Range | Encoded JSON Representation | Decoding Rules |
| :--- | :--- | :--- | :--- |
| `i64` | `-9007199254740991 ..= 9007199254740991` | JSON number (e.g. `42`, `-9007199254740991`) | Accepts JSON integer, exact integral float in range, or decimal string in `i64` range |
| `i64` | `< -9007199254740991` or `> 9007199254740991` | Decimal JSON string (e.g. `"9007199254740992"`, `"-9223372036854775808"`) | JavaScript consumers pass directly to `BigInt(value)` |
| `u64` | `0 ..= 9007199254740991` | JSON number (e.g. `9007199254740991`) | Accepts non-negative JSON integer, exact integral float in range, or decimal string in `u64` range |
| `u64` | `> 9007199254740991` | Decimal JSON string (e.g. `"9007199254740992"`, `"18446744073709551615"`) | JavaScript consumers pass directly to `BigInt(value)` |
| `f64` | Finite IEEE-754 floats | JSON number | Non-finite values (`NaN`, `±Infinity`) MUST NOT be emitted as raw JSON tokens |

### 2.2 String & Key Safety

- Strings use standard RFC-8259 escaping (`\"`, `\\`, `\n`, `\r`, `\t`, `\b`, `\f`, `\uXXXX`) and preserve valid Unicode characters verbatim (e.g. `"한글/Ω"`).
- Implementations MUST treat object keys as plain data keys (`__proto__`, `constructor`, `prototype` MUST NOT trigger prototype pollution in JavaScript).

---

## 3. Out-of-Order Hydration (`HydratedState`)

A `HydratedState` payload is a JSON object mapping string keys to committed wire values:

```json
{
  "count": 42,
  "enabled": true,
  "user": "Ada"
}
```

### Semantics

1. **Committed base snapshot (`dehydrate`):** `dehydrate(scope)` snapshots ONLY the **committed base value** of every keyed signal registered in `scope`, ignoring active optimistic overlays (`tx` layers) and speculative drafts.
2. **Atomic batched apply (`hydrate`):** `hydrate(scope, state)` applies all entries in a single reactive batch while suppressing local `SyncBridge` outbound echo.
3. **Out-of-order delete-on-consume buffer:**
   - If `hydrate()` receives a key that has not yet been registered in `scope`, the value is stored in the scope's hydration buffer.
   - When a lazily loaded route or module subsequently calls `hydratable(key, initial)`, it immediately consumes the buffered value (deleting it from the buffer) instead of `initial`.
   - If a key is already registered when `hydrate()` runs, its committed base value is updated directly and any stale buffered entry for that key is cleared.

---

## 4. Incremental State Synchronization (`StatePatch`)

`SyncBridge` exchanges batches of `StatePatch` objects encoded as a JSON array:

```json
[
  { "key": "count", "origin": "remote", "txId": "srv_1", "value": 99 },
  { "key": "user", "origin": "remote", "txId": "srv_1", "value": "Grace" }
]
```

### Fields & Operations (`op: "set" | "delete" | "fields"`)

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `key` | `string` | Yes | Logical signal key registered in the scope or explicit bridge map |
| `op` | `"set" \| "delete" \| "fields"` | No (default `"set"`) | Operation kind. Omitted on `"set"` for byte-identical v4 wire parity |
| `value` | JSON value | `op === "set"` | Committed base value for `key` (MUST be absent for `"delete"` and `"fields"`) |
| `fields` | JSON object | `op === "fields"` (if `deletes` absent) | Shallow map of updated field keys to their new JSON values (allows `null` values) |
| `deletes` | `string[]` | `op === "fields"` (if `fields` absent) | Deduplicated, lexicographically sorted array of deleted field keys |
| `origin` | `"local" \| "remote"` | Yes | Direction of the patch relative to the emitting peer |
| `txId` | `string` | Yes | Unique transaction identifier for batch correlation and echo suppression |

- **Wire Tombstone (`op: "delete"`):** Explicitly removes `key` (tombstone), distinct from setting `value: null`. Receiving a tombstone clears any pending hydration entry, marks `key` tombstoned so `dehydrate()` omits it (whereas `value: null` is preserved in `dehydrate()`), and notifies `onDelete`. A subsequent `op: "set"` or `hydrate()` clears the tombstone and resurrects `key`.
- **Field-Level Delta (`op: "fields"`):** Transmits only mutated (`fields`) and deleted (`deletes`) keys for `ObjectStore`, `MapStore`, or keyed `WireValue::Object` / `#[derive(WireCodec)]` structs. Within a single `batch()`, multiple field writes/deletes coalesce into one minimal `op: "fields"` patch. Unrelated field subscribers MUST NOT be notified when applying a remote `op: "fields"` patch.

---

## 4.5 Incremental Collection Synchronization (`CollectionPatch`)

`CollectionPatch` streams row-level mutations (`"upsert"`, `"delete"`, `"clear"`) between Rust `ReactiveCollection` / `SyncReactiveCollection` / `TransactionalCollection` and TypeScript `QueryCollection` / `TransactionalCollection`:

```json
[
  { "collection": "orders", "item": { "id": 1, "price": 100 }, "op": "upsert", "origin": "remote", "txId": "srv_1" },
  { "collection": "orders", "id": 2, "op": "delete", "origin": "remote", "txId": "srv_1" },
  { "collection": "orders", "op": "clear", "origin": "remote", "txId": "srv_2" }
]
```

- `op: "upsert"` requires `item` and forbids `id`.
- `op: "delete"` requires `id` (any `WireValue`, including safe-int decimal strings for `u64`/`i64`) and forbids `item`.
- `op: "clear"` forbids both `item` and `id`.
- **Per-batch coalescing:** Repeated `upsert` for the same ID retains only the latest item; `upsert` followed by `delete` emits `delete`; `clear` discards earlier mutations in the same batch and preserves mutations emitted after `clear`.
- **Optimistic safety:** Applying remote `CollectionPatch`es updates the committed base of `TransactionalCollection`, automatically rebasing active optimistic overlays without echo.

### Behavioral Invariants

1. **Coalesced per-batch outbound emission:** Multiple local writes to the same key within one `batch()` coalesce into a single `StatePatch` containing the latest committed value, flushed once at batch completion via the scope's flush hook.
2. **Echo suppression:** Every outbound batch records its `txId` in a bounded ring buffer (at least 64 recent IDs; default 256 in TypeScript, configurable via `historySize`). Incoming patches whose `txId` matches a recently sent local `txId` MUST be ignored to prevent infinite sync loops. In bidirectional deployments, each peer MUST namespace its `txId` generator (e.g. `srv_<seq>`, `cli_<seq>`, or UUIDs) to prevent accidental ID collisions across peers.
3. **Remote rebase:** Applying a remote patch writes to the signal's committed base value, automatically rebasing any active optimistic layers (`OptimisticLayer`) in creation order.
4. **Unregistered remote keys:** Remote patches targeting keys not yet registered in the scope are buffered in the scope's hydration buffer so lazily initialized signals observe the latest remote state upon registration.
5. **Inbound replay window:** A delivery contains complete transactions. All patches carrying a fresh ID within that delivery apply in wire order. Record its distinct incoming IDs in first-seen order, retaining the latest 64 independently of outbound IDs. A later delivery bearing a remembered ID is ignored, even if the value has changed since the original delivery. `origin` is relative to the sender and does not identify an echo. Senders must use a new ID for every independent transaction and reuse the original ID and contents on retry.
6. **Push failures:** A rejected asynchronous push reports its error and original batch through the TypeScript bridge's `onPushError`, falling back to the scope inspector. The bridge performs one push per batch. Adapters that support retry preserve FIFO order and retry the same transaction IDs and payloads. A successful WebSocket send means the socket accepted the frame. End-to-end delivery guarantees require a transport-level acknowledgement. Acknowledgement and replay beyond the bounded history are application concerns.

---

## 5. Wire Protocol v5 Opt-In Envelope (`WireFrame`)

Peers that opt in to Wire Protocol v5 exchange structured JSON objects carrying `"v": 5` and a `"type"` discriminator. All `u64` sequence and timestamp fields (`seq`, `afterSeq`, `ts`, `heartbeatMs`) follow the Section 2.1 safe-integer boundary rules (`0 ..= 9007199254740991` as JSON integer; `> 9007199254740991` as base-10 decimal string).

### 5.1 Standard Capabilities (`WireCapability`)

| Capability | Description |
| :--- | :--- |
| `"ack"` | Authoritative `ack`/`nack` transaction settlement linked to `OptimisticLayer` settle/revert |
| `"collections"` | Incremental `CollectionPatch` streaming (`upsert`/`delete`/`clear`) |
| `"fields"` | Field-level deltas (`op: "fields"`) for `ObjectStore` / keyed object states |
| `"heartbeat"` | `ping`/`pong` keepalive and liveness timeout detection |
| `"resume"` | Monotonic `seq` (LSN), gap detection, `resume(afterSeq)` replay, and `snapshot` recovery |
| `"tombstone"` | Explicit key deletion (`op: "delete"`) distinct from `value: null` |

Capability negotiation computes the deterministic lexicographically sorted set intersection of the client's `hello.capabilities` and the server's supported capabilities, returned in `welcome.capabilities`.

### 5.2 Frame Types

| `type` | Required Fields | Optional Fields | Semantics |
| :--- | :--- | :--- | :--- |
| `"hello"` | `v`, `type`, `peerId`, `capabilities` | `afterSeq`, `sessionId` | Initiates handshake and optional immediate resume from `afterSeq` |
| `"welcome"` | `v`, `type`, `peerId`, `capabilities`, `seq` | `sessionId`, `heartbeatMs`, `resumed` | Confirms negotiated capabilities and authoritative head LSN `seq` |
| `"patch"` | `v`, `type`, `txId` | `seq`, `patches`, `collections`, `requiresAck` | Incremental `StatePatch[]` and/or `CollectionPatch[]` batch with optional monotonic LSN `seq` |
| `"snapshot"` | `v`, `type`, `seq`, `state` | `collections` | Full committed `HydratedState` (+ optional collection row snapshots) resync at LSN `seq` |
| `"resume"` | `v`, `type`, `afterSeq` | `sessionId` | Requests replay of all sequenced frames with `seq > afterSeq` |
| `"ack"` | `v`, `type`, `txId` | `seq`, `patches`, `collections` | Confirms `txId`, atomically settling bound `OptimisticLayer` (with optional authoritative `patches`/`collections`) |
| `"nack"` | `v`, `type`, `txId`, `code` | `reason`, `seq`, `retryable`, `patches`, `collections` | Rejects `txId`, reverting bound `OptimisticLayer` and applying optional corrective `patches`/`collections` |
| `"ping"` | `v`, `type` | `ts`, `seq` | Heartbeat probe; receiver MUST reply with `pong` echoing `ts` |
| `"pong"` | `v`, `type` | `ts`, `seq` | Heartbeat response echoing `ping.ts` for RTT measurement |
| `"error"` | `v`, `type`, `code`, `message`, `recoverable` | `txId`, `seq`, `details` | Structured protocol or application error |

### 5.3 Standard Error Codes (`WireErrorCode`)

`"UNSUPPORTED_VERSION"`, `"INVALID_FRAME"`, `"RESUME_EXPIRED"`, `"SEQ_GAP"`, `"UNAUTHORIZED"`, `"CONFLICT"`, `"RATE_LIMITED"`, `"INTERNAL"` (custom string codes are also permitted).

### 5.4 Sequencing, Gap Detection & Resume Semantics

1. **Monotonic LSN (`seq`):** Authoritative emitters assign strictly increasing `seq` (`1, 2, 3, ...`, lossless full `u64` range including values `> 2^53 - 1` via `BigInt` in TypeScript) to each sequenced `patch` frame and retain recent frames in a bounded `ReplayLog`.
2. **Duplicate suppression:** Receivers track `lastAppliedSeq`. Any inbound sequenced `patch` with `seq <= lastAppliedSeq` MUST be ignored idempotently.
3. **Contiguous apply:** When `seq === lastAppliedSeq + 1`, the receiver applies the batch atomically, advances `lastAppliedSeq = seq`, and immediately drains any buffered contiguous frames (`seq + 1`, `seq + 2`, ...).
4. **Gap detection & `resume(afterSeq)`:** When `seq > lastAppliedSeq + 1` on a sequenced `patch`, `ack`, or `nack`, the receiver buffers out-of-order `patch` frames (bounded by `maxGapBuffer`), transitions to `resuming`, and emits a deduplicated `{ "v": 5, "type": "resume", "afterSeq": lastAppliedSeq }`.
5. **Replay or `snapshot` fallback:** On receiving `resume(afterSeq)`, the sender replays all frames with `seq > afterSeq` from its `ReplayLog`. If `afterSeq` has been evicted from the retention window, the sender emits a `snapshot` frame at its current head `seq` (or an `error` frame with `code: "RESUME_EXPIRED"`, `recoverable: true`). Applying `snapshot` resets `lastAppliedSeq = snapshot.seq`, discards buffered frames `<= snapshot.seq`, and drains any contiguous buffered frames `> snapshot.seq`.

### 5.5 ACK/NACK Optimistic Settlement

1. Clients may bind an in-flight `txId` to an active `OptimisticLayer`.
2. On receiving `ack { txId, seq?, patches? }`, the session atomically settles the bound layer (`layer.settle(...)`), applying any authoritative `ack.patches` inside the same zero-flicker batch while suppressing outbound echo.
3. On receiving `nack { txId, code, reason?, patches?, collections? }`, the session reverts the bound layer (`layer.revert()`), then applies any corrective `nack.patches` and `nack.collections`.

---

## 6. Conformance Verification

Any change to:
- Optimistic layer rebasing, surgical rollback, or atomic `settle` rollback,
- STM `Draft` (`committed` vs `effective` reads, read-set conflict detection, and per-key commits that leave untouched keys alone),
- Deterministic collection ordering, tie-breaking, filtered range windows, and Top-K boundary pruning,
- Inbound replay, outbound echo suppression, and stable transaction IDs across retries,
- Wire Protocol v5 envelope framing, capability negotiation, LSN gap/resume, ACK/NACK settlement, or
- Wire JSON formatting (`HydratedState`, `StatePatch`, `WireFrame`, `i64`/`u64` boundaries, escaping)

MUST update [`conformance.json`](./conformance.json), synchronize the packaged Rust test copy via `mise run sync:spec`, and pass both the TypeScript (`ts/tests/conformance.test.ts`) and Rust (`rust/crates/zwire/tests/conformance.rs`) conformance suites.
