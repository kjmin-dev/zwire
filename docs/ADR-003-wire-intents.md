# Sending Intents Instead of Values over the Wire (ADR-003)

* **Status:** Proposed. Nothing in this document is implemented.
* **Date:** 2026-12-27
* **Scope:** Wire Protocol v5 between a client session and an authority (`createWireSession` ↔ `createWireAuthority`, and `WireSession` / `SyncWireSession` ↔ `WireAuthority` / `SyncWireAuthority`). Local state, stores, collections, and UI adapters keep their semantics.

---

## 1. Context

A client transaction carries **values**: `patches` say what keys are, and `collections` say what rows are. The authority puts them into one order and commits each exactly once ([protocol, section 5.6](../spec/protocol.md)). That is enough as long as the last writer may win. It is not enough for changes that depend on the value they start from:

| Step | Client A | Client B | Authority |
| :--- | :--- | :--- | ---: |
| Both read the balance | 1000 | 1000 | 1000 |
| A withdraws 150, B withdraws 100 | sends `850` | sends `900` | 1000 |
| A's transaction is committed | | | 850 |
| B's transaction is committed | | | **900** |

The right balance is 750. Nobody made a mistake, and nothing was lost on the way: the 150 disappeared because the wire has no way to say "150 less".

The parts around it are already better than that:

- **The client's own view rebases.** `layer.update(balance, (v) => v - 100)` runs again when A's commit arrives, so B sees 750 until its transaction is answered. Then it jumps to 900.
- **The authority can commit something else** with `tx.accept(write)`. But it has to guess the intent from `900`: a withdrawal of 100 and "set it to 900" look the same. It cannot subtract the difference from the current value either, because it does not know which value the client started from.
- **Retries are exact.** A transaction is applied once even if its answer is lost, also across a restart from a checkpoint. A change like "150 less" needs that, since applying it twice is wrong, while setting a value twice is not.

So the client knows the function, and the authority has the current value. The function's name and arguments have to travel.

---

## 2. Options

| | Option | For | Against |
| :--- | :--- | :--- | :--- |
| A | **Keep values.** Applications model withdrawals as rows (`upsert` a movement, sum on the server). | No protocol change. Right for ledgers. | Every read model needs an aggregation. Does not help with limits ("at most 5 per user") or moves in a list. |
| B | **Preconditions.** A patch names the value or LSN it is based on, and the authority refuses it if that has changed. | Small, general, easy to specify. | Turns a merge into a conflict that the application has to repeat. After time offline, the first queued transaction invalidates all later ones for the same key. |
| C | **Named intents.** The client sends a name and arguments. The authority runs its own code for it on the current state. | Right result under contention. Rules live in one place on the server. Small frames. | Needs code on both sides that agrees. The outcome is only known from the answer. |
| D | **Commutative operations** (`add`, `append`) in `patches`. | No code on the server. | Covers counters and little else. No limits, since `add` cannot fail. Every consumer of `patches` has to learn each operation. |

**Decision: C.** It is the only one that handles limits and several keys at once. A counter is an intent of one line, which makes D redundant. A stays the better model where the history itself matters. B can be written as an intent that compares and rejects.

---

## 3. Design

### 3.1 Wire format

A new capability `"intents"`, offered by an authority that has at least one. A client transaction then may have `intents` in place of `patches` and `collections`:

```json
{ "v": 5, "type": "patch", "txId": "b:1", "requiresAck": true,
  "intents": [{ "name": "withdraw", "args": { "amount": 100 } }] }
```

- It is a field of `patch` and not a frame of its own, so that `txId`, answers, repeats, and refusals keep their one set of rules.
- `intents` and values exclude each other. A transaction with both would need rules for which of them sees the other. Applications that need both put the values into `args`.
- `name` is a non-empty string, and `args` is any wire value. Intents run in order, all or nothing.
- It never has a `seq`. Commits stay values: other clients, the replay log, and snapshots do not change, and a client without the capability can follow an authority that has it.

### 3.2 Authority

```ts
const authority = createWireAuthority(scope, {
  intents: {
    withdraw({ amount }: { amount: number }, tx) {
      if (!(amount > 0)) return tx.reject('INVALID_VALUE');
      if (balance.peek() < amount) return tx.reject('CONFLICT', { reason: 'overdrawn' });
      balance.set((value) => value - amount);
    },
  },
});
```

- The function runs in the batch of the commit, like the function passed to `tx.accept(write)` today. It is synchronous: anything that has to wait belongs into `onTransaction`, which sees `tx.intents` before.
- **The answer always has the values.** The client cannot know what the function did, so an `ack` without `patches` and `collections` means that nothing changed. This is what `tx.accept(write)` already answers.
- `UNKNOWN_INTENT` refuses a name that is not registered. If the function throws, the answer is `INTERNAL`. In both cases, and after `tx.reject()`, nothing may stay written. Today a failed `write` stays in the scope and is logged as a commit of the authority, so intents need a rollback that `accept(write)` does not have. A `Draft` gives that for keys and transactional collections; for plain collections it is an open question (section 6).
- `filter` applies to what the client is told. An intent MAY write keys that its sender cannot see. The `ack` leaves them out, as it does today.
- In Rust, the arguments are decoded with `WireCodec` before the closure runs, and refused with `INVALID_VALUE` if they do not fit: `.intent("withdraw", |args: Withdraw, tx| { … })`.

### 3.3 Client

```ts
const layer = createOptimisticLayer(scope);
layer.update(balance, (value) => value - 100);
const { ack } = session.sendIntent(layer, 'withdraw', { amount: 100 });
```

- The layer predicts the outcome, and rebases as it does now. Its prediction may be wrong, or missing: the layer goes away in the same batch in which the values of the answer are committed.
- Nothing is committed *as sent*, so none of the bookkeeping of section 5.5 rule 3 ("newer values win over what was sent") is needed. The values of the answer follow the existing rules.
- Defining the prediction and the server function once is left to applications. Keys and rows are bound to a scope, client and server often are not written in the same language, and the server usually does more than the prediction.

### 3.4 Order and retries

Values that are sent again after a reconnect leave out what a later transaction has replaced (section 5.6 rule 9). That is not possible for intents, since the client does not know what they write. Without that rule, "rename to X" could be applied after a later "rename to Y".

A session therefore keeps the order: between the loss of a connection and the resend, it holds new transactions with intents back, and sends them after the lost ones. Plain writes and value transactions behave as before.

Applying an intent twice is wrong, so forgetting decisions gets more expensive than it is for values:

- An authority that offers `"intents"` has to restore its decisions with its state (`checkpoint()` and `restore`).
- A client that returns after more than `historySize` transactions of all clients can have its transaction applied again. A number per client ("the last transaction of `c1` that was decided is 41") would close that gap with memory per client in place of memory per transaction. This would change the format of `txId`s and is left for a later decision (section 6).

### 3.5 Peers without the capability

`sendIntent` fails with `UNSUPPORTED` if the peer did not offer `"intents"`: at once if that is known, and else with the first `welcome`. The layer is reverted. There is no fallback to values, because it would bring the lost update back without anyone noticing.

---

## 4. Consequences

- **Better:** concurrent changes of the same key add up. Rules are checked against the state that they apply to. Clients do not need to be trusted with results, only with requests.
- **Worse:** a second kind of transaction has to be learned, and its outcome depends on code that the client cannot see. A wrong prediction is visible as a jump when the answer arrives.
- **Unchanged:** commits, logs, snapshots, `role: 'server'` sessions, bridges, and everything that does not use intents.
- **Size:** the client side is one method and one queue. It has to stay within the bundle budgets that `run_precision_bench.ts --check-bundles` enforces.

## 5. Conformance and delivery

Shared cases to add, before any implementation:

| Suite | Cases |
| :--- | :--- |
| `v5WireFixtures`, `invalidWireFrames` | Round trip. Refused: `intents` with `patches`, `intents` with `seq`, an empty name, an empty list. |
| `wireAuthorityCases` | Two withdrawals at the same time add up. A refusal or a failure leaves nothing written. An unknown name. A repeat is answered with the current values and not applied again, also after `restore`. An intent that writes a hidden key. |
| `wireSessionCases` | The prediction rebases on a newer value and is replaced by the answer. A lost intent is sent again before a new one. A peer without the capability. |

The random convergence tests of both languages get counters that only intents change. The sum of all accepted changes has to be the final value, which also catches anything that is applied twice.

Delivery in three pull requests: specification, schema, and codecs in both languages; authorities; sessions with `useWireSession` in the UI adapters and the guides.

## 6. Open questions

1. **Rollback for collections without drafts.** Restrict intents to signals and transactional collections, or record undo changes for the others?
2. **Results.** Should an `ack` be able to return a value, such as the id of a created row? It can be written into a key or row that the client reads, so this is left out for now.
3. **Numbers per client** instead of remembered `txId`s (section 3.4).
4. **Batching.** Is one `txId` per intent enough, or do real applications need several intents in one transaction? The format allows it. The first version could require exactly one.
