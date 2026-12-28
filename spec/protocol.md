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

- **Wire Tombstone (`op: "delete"`):** Explicitly removes `key` (tombstone), distinct from setting `value: null`. Receiving a tombstone clears any pending hydration entry, marks `key` tombstoned so `dehydrate()` omits it (whereas `value: null` is preserved in `dehydrate()`), and notifies `onDelete`. A subsequent `op: "set"`, `op: "fields"`, or `hydrate()` clears the tombstone and resurrects `key`.
- **Writing a deleted key:** A committed write to the signal of `key` after the deletion clears the tombstone as well, whether or not a bridge or session is attached. Not such a write are one that was made before the deletion, one that a failed settlement rolled back, one that leaves the committed value as it is, and registering another signal under `key` (`deletedKeyCases`).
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
2. **Echo suppression:** Every outbound batch records its `txId` in a bounded ring buffer (at least 64 recent IDs; default 256 in TypeScript, configurable via `historySize`). Incoming patches whose `txId` matches a recently sent local `txId` MUST be ignored to prevent infinite sync loops. In bidirectional deployments, each peer MUST namespace its `txId` generator (e.g. `srv_<seq>`, `cli_<seq>`, or UUIDs) to prevent accidental ID collisions across peers. In Wire Protocol v5, frames that answer a transaction, and the sequenced broadcast of a transaction that is still in flight, are not echoes (Section 5.5).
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
| `"retry"` | The authority remembers transactions by `txId` and answers every one of them, so that a client can send the unanswered ones again (Section 5.6) |
| `"tombstone"` | Explicit key deletion (`op: "delete"`) distinct from `value: null` |

Capability negotiation computes the deterministic lexicographically sorted set intersection of the client's `hello.capabilities` and the server's supported capabilities, returned in `welcome.capabilities`.

### 5.2 Frame Types

| `type` | Required Fields | Optional Fields | Semantics |
| :--- | :--- | :--- | :--- |
| `"hello"` | `v`, `type`, `peerId`, `capabilities` | `afterSeq`, `sessionId` | Initiates handshake and optional immediate resume from `afterSeq` in the log `sessionId` |
| `"welcome"` | `v`, `type`, `peerId`, `capabilities`, `seq` | `sessionId`, `heartbeatMs`, `resumed` | Confirms negotiated capabilities and authoritative head LSN `seq`, names the log it counts in (`sessionId`), and says whether frames (`resumed: true`) or a `snapshot` (`false`) follow |
| `"patch"` | `v`, `type`, `txId` | `seq`, `patches`, `collections`, `requiresAck` | Incremental `StatePatch[]` and/or `CollectionPatch[]` batch with optional monotonic LSN `seq` |
| `"snapshot"` | `v`, `type`, `seq`, `state` | `collections` | Full committed `HydratedState` (+ optional collection row snapshots) resync at LSN `seq` |
| `"resume"` | `v`, `type`, `afterSeq` | `sessionId` | Requests replay of all frames of the log `sessionId` with `seq > afterSeq` |
| `"ack"` | `v`, `type`, `txId` | `seq`, `patches`, `collections` | Confirms that `txId` was committed, at LSN `seq` if present, atomically settling bound `OptimisticLayer` (with optional authoritative `patches`/`collections`) |
| `"nack"` | `v`, `type`, `txId`, `code` | `reason`, `seq`, `retryable`, `patches`, `collections` | Rejects `txId`, reverting bound `OptimisticLayer` and applying optional corrective `patches`/`collections` |
| `"ping"` | `v`, `type` | `ts`, `seq` | Heartbeat probe; receiver MUST reply with `pong` echoing `ts` |
| `"pong"` | `v`, `type` | `ts`, `seq` | Heartbeat response echoing `ping.ts` for RTT measurement |
| `"error"` | `v`, `type`, `code`, `message`, `recoverable` | `txId`, `seq`, `details` | Structured protocol or application error |

### 5.3 Standard Error Codes (`WireErrorCode`)

`"UNSUPPORTED_VERSION"`, `"INVALID_FRAME"`, `"RESUME_EXPIRED"`, `"SEQ_GAP"`, `"UNAUTHORIZED"`, `"CONFLICT"`, `"RATE_LIMITED"`, `"INTERNAL"` (custom string codes are also permitted, such as `"UNKNOWN_KEY"` and `"INVALID_VALUE"` in Section 5.6).

### 5.4 Sequencing, Gap Detection & Resume Semantics

1. **Monotonic LSN (`seq`):** Authoritative emitters assign strictly increasing `seq` (`1, 2, 3, ...`, lossless full `u64` range including values `> 2^53 - 1` via `BigInt` in TypeScript) to each sequenced `patch` frame and retain recent frames in a bounded `ReplayLog`.
2. **Duplicate suppression:** Receivers track `lastAppliedSeq`. Any inbound sequenced `patch` with `seq <= lastAppliedSeq` MUST be ignored idempotently, except that an `ack` or `nack` which advanced `lastAppliedSeq` leaves room for the `patch` of the same `seq` (Section 5.5). The LSN identifies a sequenced frame, so the replay window of Section 4 does not apply to it, unless an `ack` or `nack` without an LSN of its own already delivered the same `txId`.
3. **Contiguous apply:** When `seq === lastAppliedSeq + 1`, the receiver applies the batch atomically, advances `lastAppliedSeq = seq`, and immediately drains any buffered contiguous frames (`seq + 1`, `seq + 2`, ...).
4. **Gap detection & `resume(afterSeq)`:** When `seq > lastAppliedSeq + 1` on a sequenced `patch`, `ack`, or `nack`, the receiver buffers out-of-order `patch` frames (bounded by `maxGapBuffer`), transitions to `resuming`, and emits a deduplicated `{ "v": 5, "type": "resume", "afterSeq": lastAppliedSeq }`. It does not do so between its `hello` and the `welcome`, whose recovery closes the gap as well.
5. **Replay or `snapshot` fallback:** On receiving `resume(afterSeq)`, the sender replays all frames with `seq > afterSeq` from its `ReplayLog`. If `afterSeq` has been evicted from the retention window, is ahead of the sender's head, or belongs to another log, the sender emits a `snapshot` frame at its current head `seq` (or, if it cannot, an `error` frame with `code: "RESUME_EXPIRED"`, `recoverable: true`, and `seq` set to that head). Applying `snapshot` resets `lastAppliedSeq = snapshot.seq`, even to a lower number, discards buffered frames `<= snapshot.seq`, and drains any contiguous buffered frames `> snapshot.seq`. If the number went down, the receiver also forgets its other buffered frames and the transaction IDs it has received. On `RESUME_EXPIRED` it continues from `error.seq` in the same way, and the application has to refetch the state it missed.
6. **Log identity (`sessionId`):** An LSN only has a meaning within one log. `welcome.sessionId` names the sender's log and starts with `log:`. A `sessionId` without that prefix is a label that older peers give to a connection or device. It says nothing about a log and MUST be ignored when comparing logs. A server MUST use a new value whenever its log does not continue the previous one, including a restored log that lost frames which were already sent, and MUST keep the value while it does. A receiver sends the last log name it learned with every `hello` and `resume`, and until then its own label, if any. When both sides name a log and the names differ, `afterSeq` is meaningless and the sender recovers the receiver by `snapshot`, answering `hello` with `resumed: false` and preceding the reply to `resume` with such a `welcome`, because a `snapshot` cannot name its log. A peer that names no log is taken at its word: only an `afterSeq` ahead of the head reveals that its log is gone, and a new log that has already caught up goes unnoticed.
7. **Changing logs:** A `welcome` that names another log, or whose `seq` is below the `afterSeq` that was sent, ends the old numbering: the receiver sets `lastAppliedSeq = 0` and forgets its buffered frames and received transaction IDs. With any other `resumed` than `false`, the peer predates log identity and is asked for its whole log with `resume(0)`. In-flight optimistic layers stay active and rebase onto the recovered state.
8. **Waiting for a `snapshot`:** After a `welcome` with `resumed: false`, whether or not it changes the log, the receiver MUST NOT apply sequenced frames until the `snapshot` arrives: their numbers may continue its old position by accident, and it does not have the state that they build on. If it has to ask again, also with the `hello` of the next connection, it resumes after `18446744073709551615`, which is ahead of every log. A client that has not received a `welcome` yet has nothing to resume from and MUST NOT send `afterSeq`.
9. **Observer failures:** A frame is applied once its writes are committed. An exception from a subscriber, effect, or session callback that runs afterwards MUST be reported but MUST NOT keep `lastAppliedSeq` from advancing, buffered frames from draining, or a transaction from settling. A frame whose writes themselves failed MUST NOT advance `lastAppliedSeq` and is requested again.

### 5.5 ACK/NACK Optimistic Settlement

A client may bind an in-flight `txId` to an active `OptimisticLayer`. The committed base does not contain the change until the authority confirms it.

1. **Answers are not echoes:** `patches` and `collections` of an `ack` or `nack` are authoritative and apply whatever their `txId`, including the one the client sent. Only the inbound replay window (Section 4) suppresses them. Applying them, and settling, MUST NOT produce outbound patches.
2. **`ack`:** The session settles the layer and, in the same zero-flicker batch, commits what the client sent for `txId`, `patches` as well as `collections`, then `ack.patches` and `ack.collections` on top. An `ack` without `patches` therefore means *committed exactly as sent*. An authority that committed something else MUST say so in `ack.patches`, or broadcast it before the `ack`. If the application sent `txId` itself and only bound its layer to the session (`bindOptimistic`, `bind_optimistic_layer`), the session never saw what was sent: a bare `ack` then settles the layer without committing anything, so the authority MUST send `ack.patches` or a sequenced broadcast.
3. **Newer values win over what was sent:** Of the values the client sent, those that became outdated after sending are not committed, per key, per field for `op: "fields"`, or per row. A `clear` that was sent spares the newer rows, and an inbound `clear` or a `snapshot` is newer than all rows. A value is newer if it is:
   - a local write, which the authority receives after the transaction. It also outlives `ack.patches`, `nack.patches`, and the transaction's own broadcast. A local write that is not sent yet outlives every inbound `patch`, `ack`, and `nack`, whoever caused it, per key, per field, or per row in the same way;
   - an inbound value of a `patch` or `snapshot`, unless `ack.seq` is above the LSN it arrived at. Without `ack.seq` every value received since sending counts as newer;
   - a value confirmed for a transaction sent later. An answer never outdates transactions sent after the one it answers.
4. **`ack.seq`:** The LSN at which `txId` was committed, not merely the current head. Answers that may overtake `patch` frames, such as the answer to a transaction that arrives before the `hello` of its connection, MUST carry it. If values for the same keys can be written concurrently, the authority SHOULD send `seq` or `patches`, because a client cannot tell whether a value it received before a bare `ack` was committed before or after its own.
   - `seq === lastAppliedSeq + 1` advances `lastAppliedSeq`. The `patch` with the same `seq`, if it still arrives, applies, since other changes may have been committed with the transaction.
   - A higher `seq` settles the layer at once and triggers gap recovery. The missing frames apply underneath, and the frame at `seq` restores the confirmed values.
5. **Broadcast before `ack`:** A *sequenced* `patch` whose `txId` is still in flight is the commit itself. It applies and settles the layer, so that losing the `ack` loses nothing. The later `ack` only completes the transaction. A client MAY complete a transaction without it once the broadcast has been applied, to bound what it keeps. An *unsequenced* patch with that `txId` may come from a relay and is suppressed as an echo.
6. **`nack`:** The session reverts the layer, then applies corrective `nack.patches` and `nack.collections`, in one batch. What was sent is not committed.
7. **Disconnect before the answer:** The transaction stays in flight, and its layer stays active across resume and snapshot recovery. The client MAY send the same `txId` and contents again, and an authority that already decided it MUST repeat its answer, with current `patches` or the original `seq`, without applying it twice. With `"retry"` the client does this by itself (Section 5.6).
8. **Late answers:** The `patches` and `collections` of an answer whose transaction is not in flight are ignored if the stream has already delivered them, because newer values may have followed. That is the case for:
   - an `ack` with `seq <= lastAppliedSeq`, unless `lastAppliedSeq` was reached by an answer and the `patch` of that `seq` has not arrived, or the sequenced `patch` with that `txId` was suppressed as an echo of a plain write;
   - any answer, with or without such a `seq`, to a transaction that the client completed after its broadcast.

   Every other answer applies as in rule 1, including one to a transaction the session never tracked. A `nack` with a low `seq` applies too, since a rejected transaction never enters the stream.

---

### 5.6 Authority & Exactly-Once Retries (`"retry"`)

An authority is the single source of truth for any number of clients. It offers `"retry"` in `welcome`. A peer that does not keep the promises of this section MUST NOT offer it; a session that serves one connection never does.

**Authority**

1. **One log:** Every commit gets one LSN in one log, whoever made it (a client, the server itself, or the effects that follow) and whether or not anyone is connected. Writes that follow from a transaction, such as those of effects, are a commit of their own after it.
2. **Delivery:** Every client that has sent `hello` gets every commit exactly once, in the order of the log. The sender of a transaction gets its `ack` in place of the `patch` if `"ack"` was negotiated. A client that is not allowed to see all of a commit gets the rest of it. If that is nothing, the `patch` has empty `patches`, so that its LSN is accounted for.
3. **Answers:** Every `patch` without `seq` from a client is a transaction. It is answered with one `ack` or `nack`, whether or not it has `requiresAck`, and even before the `hello` of its connection. An `ack` carries the LSN of the commit as `seq`, or no `seq` if nothing changed.
4. **What an answer contains:** A bare `ack` means *committed exactly as sent*. If anything else was committed, `ack.patches` and `ack.collections` have the resulting values of everything the client sent and of everything else that was written. A `nack` has the current values of what the client sent. An answer MUST NOT reveal keys that are hidden from the client.
5. **Repeats:** The authority remembers the decision for a bounded number of the latest `txId`s. A transaction that is repeated is not applied again. It gets the original decision and `seq` with the *current* values of what it names. One that is repeated while it is undecided is decided once, and answered on the connection that sent it last. The contents of a repeat MAY differ from the original (rule 9). Decisions belong to the log: an authority that starts a new one after a restart does not know the earlier decisions, unless it starts from a checkpoint (Section 5.7), and decides a repeat anew.
6. **Refusals:** A transaction that names a key or collection hidden from the client is refused with `UNAUTHORIZED`, one that names something the authority does not share with `UNKNOWN_KEY`, one with a value that the authority cannot decode or does not allow for its key or collection with `INVALID_VALUE`, and one whose processing failed with `INTERNAL`. Changed fields count as the object that they result in. It is refused as a whole. What a failed transaction has written anyway is a commit of the authority.
   - **Limit:** If deciding takes time, an authority SHOULD bound the undecided transactions of a connection. While there are that many, it refuses a new one with `RATE_LIMITED` and `retryable: true`, whatever it contains. A repeat of an undecided one is not a new one, and moves it to the connection that sent it last. This refusal is a decision like any other: rule 5 answers a repeat with it, so that a lost answer cannot let the transaction take effect after later ones of the same client. A client that wants to try again sends a new transaction.

**Client**

7. **Unanswered transactions:** A client keeps every transaction, including plain writes, until it is answered, or until the `patch` with its `txId` and an LSN arrives. It does so for plain writes only if `"retry"` was negotiated, or while its first `hello` is unanswered. Any frame but `welcome`, `ack`, or `nack` before the first `welcome` shows that the peer does not support it.
8. **Unanswered plain writes stay on top:** The authority orders them after everything it has sent so far. Until they are answered, inbound values do not replace them, per key, per field, or per row, whether they come from a `patch`, a `snapshot`, or the answer to another transaction. An `ack` ahead of the stream only announces the frame at its `seq`, which restores the outcome on top of the missing frames. If transactions were committed in another order than they were sent, the last commit wins. After a `nack`, its values replace what was refused, below the remaining unanswered writes.
9. **Sending again:** After a new `welcome` with `"retry"`, and once `lastAppliedSeq` has reached its `seq`, the client sends what it sent before that handshake and is still unanswered again: in the original order, with the original `txId`s. If a transaction that was sent later has been committed meanwhile, everything that it overwrote is left out, because the lost one is going to be committed after it now. If nothing is left, the transaction is sent with empty `patches`. Leaving out part of a plain write before a `hello` can uncover commits that rule 8 has hidden, so that `hello` MUST ask for a `snapshot` (`afterSeq: "18446744073709551615"`).
10. **Unique `txId`s:** An authority takes a known `txId` for a repeat. A `txId` MUST NOT be used for two transactions, not even by two page loads or processes that share a `peerId`. A client that cannot guarantee it, for lack of randomness, MUST NOT offer `"retry"`. If the client that sends a known `txId` has completed its handshake without `"retry"`, the authority takes it for a repeat only if the contents are the same, because the ids of older clients may start over.

`wireSessionCases` cover the client and `wireAuthorityCases` the authority.

### 5.7 Checkpoints

A checkpoint is what another authority needs to take over, for example after a restart. It never goes to a client, since it also has what is not shared. Its JSON is the same in all implementations:

| Field | Contents |
| :--- | :--- |
| `v` | `5` |
| `logId` | Name of the log, without the prefix `log:` |
| `seq` | Head LSN of the log |
| `state` | Committed values of all keys (`HydratedState`), also of those that are not shared |
| `deleted` | Keys that were deleted and not written since |
| `collections` | All committed rows by collection, also those that a filter of the collection hides |
| `decisions` | The latest decisions, oldest first: `txId` with the `seq` of the commit, if it had one, or with `code` and optionally `reason` and `retryable` of a refusal |

1. **Decisions:** Only those for clients that negotiated `"retry"` are part of it, as no other client sends a transaction again. Undecided transactions are not: their clients repeat them.
2. **A new log:** An authority that takes a checkpoint over starts a new log by default. It then answers repeats of the decisions it took over without `seq`, because the LSNs of the earlier log mean nothing in its own, and with current values.
3. **The same log:** It MAY continue the log under the same `logId` from `seq`, if the earlier authority has committed nothing after the checkpoint. Its decisions then keep their `seq`. Clients that are behind `seq` get a `snapshot`, because the frames are gone.
4. **Taking over** is not a commit. What effects write because of it is one.

`checkpoints` and `invalidCheckpoints` cover the JSON, and `wireAuthorityCases` the rest.

---

## 6. Conformance Verification

Any change to:
- Optimistic layer rebasing, surgical rollback, or atomic `settle` rollback,
- STM `Draft` (`committed` vs `effective` reads, read-set conflict detection, and per-key commits that leave untouched keys alone),
- Deterministic collection ordering, tie-breaking, filtered range windows, and Top-K boundary pruning,
- Deleted keys in snapshots and what restores them (`deletedKeyCases`),
- Inbound replay, outbound echo suppression, and stable transaction IDs across retries,
- Wire Protocol v5 envelope framing, capability negotiation, LSN gap/resume, log identity, ACK/NACK settlement, retries and checkpoints (`wireSessionCases`, `wireAuthorityCases`, `checkpoints`), or
- Wire JSON formatting (`HydratedState`, `StatePatch`, `WireFrame`, `i64`/`u64` boundaries, escaping)

MUST update [`conformance.json`](./conformance.json), synchronize the packaged Rust test copy via `mise run sync:spec`, and pass both the TypeScript (`ts/tests/conformance.test.ts`) and Rust (`rust/crates/zwire/tests/conformance.rs`) conformance suites.
