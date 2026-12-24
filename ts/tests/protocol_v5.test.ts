import assert from 'node:assert/strict';
import { batch, createScope, disposeScope, effect, subscribe } from '../packages/core/src/index.ts';
import {
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import {
  ReplayLog,
  WIRE_PROTOCOL_VERSION,
  WireNackError,
  coalesceCollectionDeltas,
  createCollectionSyncBridge,
  createSyncBridge,
  createWireSession,
  decodeCollectionPatches,
  decodeFrame,
  decodeWireMessage,
  dehydrate,
  deleteKeyed,
  encodeCollectionPatches,
  encodeFrame,
  hydratable,
  negotiateCapabilities,
  type CollectionPatch,
  type ErrorFrame,
  type StatePatch,
  type WireFrame,
  type WireFrameAdapter,
  type WireSeq,
} from '../packages/core/src/protocol/index.ts';
import {
  createBroadcastChannelFrameAdapter,
  createEventSourceFrameAdapter,
  createWebSocketFrameAdapter,
} from '../packages/core/src/protocol/transports/index.ts';
import {
  connectWasmSession,
  createWasmFrameAdapter,
  inspectWasmGraph,
  type WasmFramePeer,
} from '../packages/core/src/protocol/wasm.ts';
import type { ScopeImpl } from '../packages/core/src/core/internal.ts';
import { focus } from '../packages/core/src/optics/index.ts';
import { createDeepStore, createObjectStore } from '../packages/core/src/store/index.ts';
import { createOptimisticLayer } from '../packages/core/src/tx/index.ts';

const observed = (scope: object): boolean => (scope as ScopeImpl)._inst !== undefined;

function createMemoryFramePair(): {
  clientAdapter: WireFrameAdapter;
  serverAdapter: WireFrameAdapter;
  clientSent: WireFrame[];
  serverSent: WireFrame[];
  deliverToClient: (frame: WireFrame) => void;
  deliverToServer: (frame: WireFrame) => void;
} {
  let clientCb: ((frame: WireFrame) => void) | undefined;
  let serverCb: ((frame: WireFrame) => void) | undefined;
  const clientSent: WireFrame[] = [];
  const serverSent: WireFrame[] = [];

  const clientAdapter: WireFrameAdapter = {
    send(frame) {
      const roundTripped = decodeFrame(encodeFrame(frame));
      clientSent.push(roundTripped);
      serverCb?.(roundTripped);
    },
    subscribe(onFrame) {
      clientCb = onFrame;
      return () => {
        clientCb = undefined;
      };
    },
  };

  const serverAdapter: WireFrameAdapter = {
    send(frame) {
      const roundTripped = decodeFrame(encodeFrame(frame));
      serverSent.push(roundTripped);
      clientCb?.(roundTripped);
    },
    subscribe(onFrame) {
      serverCb = onFrame;
      return () => {
        serverCb = undefined;
      };
    },
  };

  return {
    clientAdapter,
    serverAdapter,
    clientSent,
    serverSent,
    deliverToClient(frame) {
      clientCb?.(decodeFrame(encodeFrame(frame)));
    },
    deliverToServer(frame) {
      serverCb?.(decodeFrame(encodeFrame(frame)));
    },
  };
}

/** Text of `value` as both encoders write it. */
function canonicalText(value: unknown): string {
  const patch = { key: 'k', value, origin: 'local', txId: 't' } as const;
  const frame = encodeFrame({ v: 5, type: 'patch', txId: 't', patches: [patch] });
  const item = encodeCollectionPatches([
    { collection: 'c', op: 'upsert', item: value, origin: 'local', txId: 't' },
  ]);
  const start = item.indexOf('"item":') + 7;
  const out = item.slice(start, item.indexOf(',"op"', start));
  assert.ok(frame.includes(`"value":${out}}`), `${frame} and ${item} disagree`);
  return out;
}

/** An enumerable toJSON() is applied to the canonical copy; any other one is not data. */
function testEncodeCustomJson(): void {
  const hidden = Object.defineProperty({ a: 1 }, 'toJSON', { value: () => 'hidden' });
  const list = Object.assign([1, 2], { toJSON: () => 'list' });
  assert.equal(canonicalText({ units: 5, toJSON: () => '5.00' }), '"5.00"');
  assert.equal(canonicalText([{ a: 1, toJSON: () => ({ z: 1n, y: 2 }) }]), '[{"z":1,"y":2}]');
  assert.throws(() => canonicalText({ toJSON: () => ({ z: NaN }) }), /JSON wire value/);
  assert.equal(canonicalText({ b: 1, toJSON: 5 }), '{"b":1,"toJSON":5}');
  assert.equal(canonicalText(hidden), '{"a":1}');
  assert.equal(canonicalText({ b: hidden, a: list }), '{"a":[1,2],"b":{"a":1}}');
}

export async function test28WireProtocolV5(): Promise<void> {
  testEncodeCustomJson();
  // 1. Frame codec, v4/v5 auto-detection, capability negotiation
  assert.strictEqual(WIRE_PROTOCOL_VERSION, 5);
  assert.deepStrictEqual(
    negotiateCapabilities(['resume', 'ack', 'custom-a'], ['heartbeat', 'ack', 'resume']),
    ['ack', 'resume'],
  );

  const v4Msg = decodeWireMessage('[{"key":"a","origin":"remote","txId":"t1","value":1}]');
  assert.strictEqual(v4Msg.version, 4);
  assert.strictEqual(v4Msg.patches.length, 1);

  const v5Msg = decodeWireMessage(
    encodeFrame({ v: 5, type: 'ping', ts: 123, seq: 9007199254740992n }),
  );
  assert.strictEqual(v5Msg.version, 5);
  assert.strictEqual(v5Msg.frame.type, 'ping');
  if (v5Msg.frame.type === 'ping') {
    assert.strictEqual(v5Msg.frame.seq, 9007199254740992n);
  }

  // 2. Client <-> Server hello/welcome capability negotiation + sequenced patch + gap/resume + snapshot fallback
  {
    const serverScope = createScope();
    const clientScope = createScope();
    const srvCount = hydratable('count', 1, { scope: serverScope });
    const cliCount = hydratable('count', 0, { scope: clientScope });

    const replayLog = new ReplayLog(3);
    const pair = createMemoryFramePair();
    const gaps: [WireSeq, WireSeq][] = [];
    const errors: ErrorFrame[] = [];

    const server = createWireSession(serverScope, pair.serverAdapter, {
      role: 'server',
      peerId: 'srv_1',
      capabilities: ['ack', 'heartbeat', 'resume'],
      replayLog,
    });
    const client = createWireSession(clientScope, pair.clientAdapter, {
      role: 'client',
      peerId: 'cli_1',
      capabilities: ['resume', 'ack', 'fields'],
      onGap: (expected, received) => gaps.push([expected, received]),
      onProtocolError: (frame) => errors.push(frame),
    });

    assert.strictEqual(client.state, 'ready');
    assert.strictEqual(server.state, 'ready');
    assert.deepStrictEqual(client.negotiatedCapabilities, ['ack', 'resume']);
    assert.deepStrictEqual(server.negotiatedCapabilities, ['ack', 'resume']);

    // Sequenced server writes flow to client
    srvCount.set(10);
    assert.strictEqual(cliCount.get(), 10);
    assert.strictEqual(client.lastAppliedSeq, 1);

    // Duplicate seq is ignored idempotently
    pair.deliverToClient({
      v: 5,
      type: 'patch',
      seq: 1,
      txId: 'dup_1',
      patches: [{ key: 'count', value: 999, origin: 'remote', txId: 'dup_1' }],
    });
    assert.strictEqual(cliCount.get(), 10);

    // Simulate gap: append seq=2 and seq=3 to server replayLog, deliver seq=3 directly out of order
    const f2 = replayLog.append('srv_1:gap2', [
      { key: 'count', value: 20, origin: 'local', txId: 'srv_1:gap2' },
    ]);
    const f3 = replayLog.append('srv_1:gap3', [
      { key: 'count', value: 30, origin: 'local', txId: 'srv_1:gap3' },
    ]);
    assert.strictEqual(f2.seq, 2);
    assert.strictEqual(f3.seq, 3);

    // Delivering seq=3 while client is at seq=1 triggers gap detection -> resume(afterSeq=1) -> server replays seq=2,3 -> client drains contiguously
    pair.deliverToClient(f3);
    assert.deepStrictEqual(gaps, [[2, 3]]);
    assert.strictEqual(cliCount.get(), 30);
    assert.strictEqual(client.lastAppliedSeq, 3);
    assert.strictEqual(client.state, 'ready');

    // Evict replayLog past client's afterSeq -> resume falls back to snapshot
    srvCount.set(40); // seq 4
    replayLog.append('srv_1:evict5', [
      { key: 'count', value: 50, origin: 'local', txId: 'srv_1:evict5' },
    ]);
    replayLog.append('srv_1:evict6', [
      { key: 'count', value: 60, origin: 'local', txId: 'srv_1:evict6' },
    ]);
    replayLog.append('srv_1:evict7', [
      { key: 'count', value: 70, origin: 'local', txId: 'srv_1:evict7' },
    ]);
    client.resume(1);
    assert.strictEqual(client.lastAppliedSeq, 7);
    assert.strictEqual(cliCount.get(), 40); // dehydrated server committed state

    // Heartbeat ping -> auto pong + RTT measurement
    client.ping();
    assert.ok(client.lastRttMs !== undefined && client.lastRttMs >= 0);

    // Structured error frame routing
    server.sendError('RATE_LIMITED', 'slow down', { recoverable: true, seq: 7 });
    assert.strictEqual(errors.length, 1);
    assert.strictEqual(errors[0]!.code, 'RATE_LIMITED');
    assert.strictEqual(errors[0]!.recoverable, true);

    client.dispose();
    server.dispose();
    disposeScope(clientScope);
    disposeScope(serverScope);
  }

  // 3. ACK/NACK linked to OptimisticLayer settle & revert
  {
    const clientScope = createScope();
    const balance = hydratable('balance', 1000, { scope: clientScope });
    const sent: WireFrame[] = [];
    let deliver!: (frame: WireFrame) => void;

    const client = createWireSession(
      clientScope,
      {
        send(frame) {
          sent.push(frame);
        },
        subscribe(onFrame) {
          deliver = onFrame;
          return () => {};
        },
      },
      { role: 'client', peerId: 'cli_opt', autoHandshake: false },
    );

    // Case A: ACK with authoritative server patches settles layer atomically
    const hold1 = createOptimisticLayer(clientScope);
    hold1.update(balance, (b) => b - 150);
    assert.strictEqual(balance.get(), 850);

    const { txId: tx1, ack: ack1 } = client.sendOptimistic(hold1, [{ key: 'balance', value: 850 }]);
    assert.strictEqual(sent.at(-1)?.type, 'patch');

    deliver({
      v: 5,
      type: 'ack',
      txId: tx1,
      seq: 1,
      patches: [{ key: 'balance', value: 845, origin: 'remote', txId: 'srv_settle_1' }],
    });
    const ackFrame = await ack1;
    assert.strictEqual(ackFrame.txId, tx1);
    assert.strictEqual(hold1.active, false);
    assert.strictEqual(balance.get(), 845);

    // Case B: NACK reverts active optimistic layer and rejects with WireNackError
    const hold2 = createOptimisticLayer(clientScope);
    hold2.update(balance, (b) => b - 500);
    assert.strictEqual(balance.get(), 345);

    const { txId: tx2, ack: ack2 } = client.sendOptimistic(hold2, [{ key: 'balance', value: 345 }]);
    deliver({
      v: 5,
      type: 'nack',
      txId: tx2,
      code: 'CONFLICT',
      reason: 'insufficient funds',
      retryable: false,
    });
    await assert.rejects(ack2, (err: unknown) => {
      assert.ok(err instanceof WireNackError);
      assert.strictEqual(err.code, 'CONFLICT');
      assert.strictEqual(err.txId, tx2);
      assert.strictEqual(err.reason, 'insufficient funds');
      return true;
    });
    assert.strictEqual(hold2.active, false);
    assert.strictEqual(balance.get(), 845);

    client.dispose();
    disposeScope(clientScope);
  }

  // 4. WebSocketFrameAdapter send/receive + reconnect callback
  {
    const sentTexts: string[] = [];
    const receivedFrames: WireFrame[] = [];
    let reconnects = 0;
    const listeners = new Map<string, Set<(e: any) => void>>();
    const mockWs = {
      readyState: 0,
      addEventListener(type: string, fn: (e: any) => void) {
        let set = listeners.get(type);
        if (!set) listeners.set(type, (set = new Set()));
        set.add(fn);
      },
      send(text: string) {
        sentTexts.push(text);
      },
      close() {
        this.readyState = 3;
      },
    };
    const emit = (type: string, ev: any = {}): void => {
      for (const fn of listeners.get(type) ?? []) fn(ev);
    };

    const adapter = createWebSocketFrameAdapter({
      url: 'ws://localhost:9999',
      initialDelayMs: 0,
      maxDelayMs: 0,
      open: () => {
        listeners.clear();
        mockWs.readyState = 0;
        return mockWs as unknown as WebSocket;
      },
      onReconnect: () => {
        reconnects++;
      },
    });

    const unsub = adapter.subscribe((frame) => receivedFrames.push(frame));
    const sendPromise = adapter.send({ v: 5, type: 'ping', ts: 42 });
    mockWs.readyState = 1;
    emit('open');
    await sendPromise;
    assert.strictEqual(sentTexts.length, 1);
    assert.strictEqual(decodeFrame(sentTexts[0]!).type, 'ping');

    emit('message', { data: encodeFrame({ v: 5, type: 'pong', ts: 42 }) });
    assert.strictEqual(receivedFrames.length, 1);
    assert.strictEqual(receivedFrames[0]!.type, 'pong');

    // Trigger close -> reconnect -> open
    emit('close');
    await new Promise((r) => setTimeout(r, 10));
    mockWs.readyState = 1;
    emit('open');
    assert.strictEqual(reconnects, 1);

    unsub();
  }

  // 5. Issue #65: Tombstone (op: 'delete') vs value: null + resurrection
  {
    const scA = createScope();
    const scB = createScope();
    const aToken = hydratable<string | null | undefined>('token', 'abc', { scope: scA });
    const aNullable = hydratable<string | null>('nullable', 'x', { scope: scA });
    const bToken = hydratable<string | null | undefined>('token', 'abc', { scope: scB });
    const bNullable = hydratable<string | null>('nullable', 'x', { scope: scB });

    const deletedKeys: string[] = [];
    let deliverB!: (patches: readonly StatePatch[]) => void;
    let txSeq = 0;
    const bridgeA = createSyncBridge(
      scA,
      {
        push(patches) {
          deliverB(patches);
        },
        subscribe() {
          return () => {};
        },
      },
      { createTxId: () => `a_tx_${++txSeq}` },
    );
    const bridgeB = createSyncBridge(
      scB,
      {
        push() {},
        subscribe(onRemote) {
          deliverB = onRemote;
          return () => {};
        },
      },
      { onDelete: (key) => deletedKeys.push(key) },
    );

    // Setting to null keeps key in dehydrate() with value: null
    aNullable.set(null);
    assert.strictEqual(bNullable.get(), null);
    assert.strictEqual(Object.hasOwn(dehydrate(scB), 'nullable'), true);
    assert.strictEqual(dehydrate(scB).nullable, null);

    // Tombstone delete removes key from dehydrate() and triggers onDelete
    bridgeA.deleteKey('token');
    assert.deepStrictEqual(deletedKeys, ['token']);
    assert.strictEqual(bToken.get(), undefined);
    assert.strictEqual(Object.hasOwn(dehydrate(scB), 'token'), false);

    // Subsequent set resurrects the key cleanly
    aToken.set('resurrected');
    deleteKeyed(scA, 'nonexistent');
    assert.strictEqual(bToken.get(), 'resurrected');
    assert.strictEqual(dehydrate(scB).token, 'resurrected');

    bridgeA.dispose();
    bridgeB.dispose();
    disposeScope(scA);
    disposeScope(scB);
  }

  // 6. Issue #65: ObjectStore field-level deltas (op: 'fields') without waking untouched fields
  {
    const scA = createScope();
    const scB = createScope();
    const storeA = hydratable(
      createObjectStore<{ name: string; score: number; bio?: string | null }>(scA, {
        name: 'Ada',
        score: 10,
        bio: 'hi',
      }),
      'profile',
    );
    const storeB = hydratable(
      createObjectStore<{ name: string; score: number; bio?: string | null }>(scB, {
        name: 'Ada',
        score: 10,
        bio: 'hi',
      }),
      'profile',
    );

    const untouchedCalls: string[] = [];
    const scoreCalls: number[] = [];
    const unsubName = subscribe(storeB.field('name'), (v) => untouchedCalls.push(v), scB);
    const unsubScore = subscribe(storeB.field('score'), (v) => scoreCalls.push(v), scB);

    const pushed: (readonly StatePatch[])[] = [];
    let deliverB!: (patches: readonly StatePatch[]) => void;
    const bridgeA = createSyncBridge(
      scA,
      {
        push(patches) {
          pushed.push(patches);
          deliverB(patches);
        },
        subscribe() {
          return () => {};
        },
      },
      { fieldDeltas: true },
    );
    const bridgeB = createSyncBridge(scB, {
      push() {},
      subscribe(onRemote) {
        deliverB = onRemote;
        return () => {};
      },
    });

    // Coalesce multiple field mutations + field delete into one op: 'fields' patch
    batch(() => {
      storeA.setKey('score', 42);
      storeA.deleteKey('bio');
    }, scA);

    assert.strictEqual(pushed.length, 1);
    assert.strictEqual(pushed[0]![0]!.op, 'fields');
    assert.deepStrictEqual(pushed[0]![0]!.fields, { score: 42 });
    assert.deepStrictEqual(pushed[0]![0]!.deletes, ['bio']);

    // Remote ObjectStore updated score & deleted bio WITHOUT waking untouched 'name' field!
    assert.strictEqual(storeB.get().score, 42);
    assert.strictEqual(Object.hasOwn(storeB.get(), 'bio'), false);
    assert.strictEqual(storeB.get().name, 'Ada');
    assert.deepStrictEqual(scoreCalls, [42]);
    assert.deepStrictEqual(untouchedCalls, []);

    unsubName();
    unsubScore();
    bridgeA.dispose();
    bridgeB.dispose();
    disposeScope(scA);
    disposeScope(scB);
  }

  // 7. Issue #65: CollectionPatch coalescing, standalone bridge & WireSession integrated collections
  {
    type Order = { id: number; price: number };
    const coalesced = coalesceCollectionDeltas([
      { op: 'upsert', item: { id: 1, price: 10 } },
      { op: 'upsert', item: { id: 1, price: 20 } },
      { op: 'upsert', item: { id: 2, price: 30 } },
      { op: 'delete', id: 2 },
    ]);
    assert.deepStrictEqual(coalesced, [
      { op: 'upsert', item: { id: 1, price: 20 } },
      { op: 'delete', id: 2 },
    ]);

    const scSrv = createScope();
    const scCli = createScope();
    const srvCol = createQueryCollection<Order, number>({
      scope: scSrv,
      getId: (o) => o.id,
      compare: (a, b) => b.price - a.price,
    });
    const cliCol = createTransactionalCollection<Order, number>({
      scope: scCli,
      getId: (o) => o.id,
      compare: (a, b) => b.price - a.price,
    });

    const pair = createMemoryFramePair();
    const server = createWireSession(scSrv, pair.serverAdapter, {
      role: 'server',
      peerId: 'srv_col',
      replayLog: new ReplayLog(16),
      collections: { orders: srvCol },
    });
    const client = createWireSession(scCli, pair.clientAdapter, {
      role: 'client',
      peerId: 'cli_col',
      collections: { orders: cliCol },
    });

    // Stage an optimistic row on client TransactionalCollection before authoritative server push
    const optLayer = createOptimisticLayer(scCli);
    cliCol.upsert({ id: 99, price: 500 }, optLayer);
    assert.deepStrictEqual(
      cliCol.getTopK(5).map((o) => o.id),
      [99],
    );

    // Server upserts & deletes in a single batch -> streamed as CollectionPatch[] in v5 PatchFrame
    batch(() => {
      srvCol.upsert({ id: 1, price: 100 });
      srvCol.upsert({ id: 2, price: 250 });
      srvCol.upsert({ id: 3, price: 50 });
      srvCol.delete(3);
    }, scSrv);

    // Client TransactionalCollection rebases optimistic row 99 on top of authoritative [2, 1]
    assert.deepStrictEqual(
      cliCol.getTopK(5).map((o) => o.id),
      [99, 2, 1],
    );
    optLayer.revert();
    assert.deepStrictEqual(
      cliCol.getTopK(5).map((o) => o.id),
      [2, 1],
    );

    // Standalone createCollectionSyncBridge round-trip & clear
    const pushedCols: (readonly CollectionPatch[])[] = [];
    let deliverCol!: (patches: readonly CollectionPatch[]) => void;
    const standaloneA = createQueryCollection<Order, number>({
      scope: scSrv,
      getId: (o) => o.id,
      compare: (a, b) => b.price - a.price,
    });
    const standaloneB = createQueryCollection<Order, number>({
      scope: scCli,
      getId: (o) => o.id,
      compare: (a, b) => b.price - a.price,
    });
    const cBridgeA = createCollectionSyncBridge(
      scSrv,
      {
        push(patches) {
          const round = decodeCollectionPatches(encodeCollectionPatches(patches));
          pushedCols.push(round);
          deliverCol(round);
        },
        subscribe() {
          return () => {};
        },
      },
      { collections: { book: standaloneA } },
    );
    const cBridgeB = createCollectionSyncBridge(
      scCli,
      {
        push() {},
        subscribe(onRemote) {
          deliverCol = onRemote;
          return () => {};
        },
      },
      { collections: { book: standaloneB } },
    );

    standaloneA.upsert({ id: 7, price: 77 });
    assert.strictEqual(standaloneB.get(7)?.price, 77);
    standaloneA.clear();
    assert.strictEqual(standaloneB.size, 0);
    assert.strictEqual(pushedCols.at(-1)?.[0]?.op, 'clear');

    cBridgeA.dispose();
    cBridgeB.dispose();
    client.dispose();
    server.dispose();
    disposeScope(scCli);
    disposeScope(scSrv);
  }

  // 9. Lossless 64-bit bigint WireSeq (> 2^53 - 1) in ReplayLog & WireSession + ack/nack gaps & nack.collections
  {
    const base = 9007199254740992n; // 2^53
    const log = new ReplayLog(8, base);
    assert.strictEqual(log.headSeq, base);
    const f1 = log.append('srv:1', [{ key: 'count', value: 1, origin: 'local', txId: 'srv:1' }]);
    const f2 = log.append('srv:2', [{ key: 'count', value: 2, origin: 'local', txId: 'srv:2' }]);
    assert.strictEqual(f1.seq, base + 1n);
    assert.strictEqual(f2.seq, base + 2n);
    assert.strictEqual(log.headSeq, base + 2n);
    assert.strictEqual(log.oldestSeq, base + 1n);
    const since = log.since(base + 1n);
    assert.strictEqual(since.kind, 'patches');
    assert.strictEqual(since.frames.length, 1);
    assert.strictEqual(since.frames[0]!.seq, base + 2n);

    const scCli = createScope();
    const count = hydratable('count', 0, { scope: scCli });
    type Order = { id: number; price: number };
    const orders = createQueryCollection<Order, number>({
      scope: scCli,
      getId: (o) => o.id,
      compare: (a, b) => b.price - a.price,
    });
    orders.upsert({ id: 1, price: 100 });

    const sent: WireFrame[] = [];
    let deliver!: (frame: WireFrame) => void;
    let triggerReconnect!: () => void;
    const gaps: Array<[WireSeq, WireSeq]> = [];
    const cli = createWireSession(
      scCli,
      {
        send(frame) {
          sent.push(decodeFrame(encodeFrame(frame)));
        },
        subscribe(onFrame) {
          deliver = onFrame;
          return () => {};
        },
        onReconnect(cb) {
          triggerReconnect = cb;
          return () => {};
        },
      },
      {
        role: 'client',
        peerId: 'cli_big',
        initialSeq: base,
        collections: { orders },
        onGap(expected, received) {
          gaps.push([expected, received]);
        },
      },
    );

    // Deliver out-of-order 64-bit seq (base + 2n before base + 1n)
    deliver(f2);
    assert.strictEqual(cli.state, 'resuming');
    assert.strictEqual(cli.lastAppliedSeq, base);
    assert.deepStrictEqual(gaps, [[base + 1n, base + 2n]]);
    assert.strictEqual(sent.at(-1)?.type, 'resume');
    assert.strictEqual((sent.at(-1) as { afterSeq?: WireSeq }).afterSeq, base);

    // Fill missing base + 1n -> drains base + 2n contiguously
    deliver(f1);
    assert.strictEqual(cli.state, 'ready');
    assert.strictEqual(cli.lastAppliedSeq, base + 2n);
    assert.strictEqual(count.get(), 2);

    // NACK with corrective collections patch + out-of-order seq gap triggers resume
    const layer = createOptimisticLayer(scCli);
    layer.update(count, (v) => v + 50);
    const ackPromise = cli.bindOptimistic('cli:tx1', layer);
    let rejected: unknown;
    ackPromise.catch((err) => {
      rejected = err;
    });
    deliver({
      v: 5,
      type: 'nack',
      txId: 'cli:tx1',
      code: 'CONFLICT',
      reason: 'rejected',
      seq: base + 5n,
      collections: [
        { collection: 'orders', id: 1, op: 'delete', origin: 'remote', txId: 'srv:n1' },
      ],
    });
    await Promise.resolve();
    assert.ok(rejected instanceof WireNackError);
    assert.strictEqual(count.get(), 2);
    assert.strictEqual(orders.size, 0);
    assert.strictEqual(cli.state, 'resuming');
    assert.strictEqual(sent.at(-1)?.type, 'resume');

    // Auto-resume on adapter reconnect sends hello with lastAppliedSeq
    sent.length = 0;
    triggerReconnect();
    assert.strictEqual(sent.length, 1);
    assert.strictEqual(sent[0]!.type, 'hello');
    assert.strictEqual((sent[0]! as { afterSeq?: WireSeq }).afterSeq, base + 2n);

    cli.dispose();
    disposeScope(scCli);
  }

  // 10. BroadcastChannelFrameAdapter & EventSourceFrameAdapter v5 transports
  {
    const bcListeners: Array<(e: MessageEvent) => void> = [];
    const bcPosted: string[] = [];
    const bcAdapter = createBroadcastChannelFrameAdapter({
      name: 'zwire-v5-test',
      open() {
        return {
          addEventListener(type: string, fn: (e: MessageEvent) => void) {
            if (type === 'message') bcListeners.push(fn);
          },
          postMessage(data: string) {
            bcPosted.push(data);
          },
          close() {},
        } as unknown as BroadcastChannel;
      },
    });
    const receivedBc: WireFrame[] = [];
    const unsubBc = bcAdapter.subscribe((f) => receivedBc.push(f));
    await bcAdapter.send({ v: 5, type: 'ping', ts: 123 });
    assert.strictEqual(bcPosted.length, 1);
    bcListeners[0]!({ data: bcPosted[0]! } as MessageEvent);
    assert.strictEqual(receivedBc.length, 1);
    assert.strictEqual(receivedBc[0]!.type, 'ping');
    unsubBc();

    // EventSourceFrameAdapter
    const esListeners = new Map<string, Array<(e: Event) => void>>();
    const postedUrls: string[] = [];
    const postedBodies: string[] = [];
    const esAdapter = createEventSourceFrameAdapter({
      url: 'https://example.test/events',
      pushUrl: 'https://example.test/push',
      open() {
        return {
          addEventListener(type: string, fn: (e: Event) => void) {
            const list = esListeners.get(type) ?? [];
            list.push(fn);
            esListeners.set(type, list);
          },
          close() {},
        } as unknown as EventSource;
      },
      async fetch(input, init) {
        postedUrls.push(typeof input === 'string' ? input : '');
        postedBodies.push(typeof init?.body === 'string' ? init.body : '');
        return new Response(null, { status: 200 });
      },
    });
    const receivedEs: WireFrame[] = [];
    const unsubEs = esAdapter.subscribe((f) => receivedEs.push(f));
    for (const fn of esListeners.get('open') ?? []) fn(new Event('open'));
    await esAdapter.send({ v: 5, type: 'pong', ts: 456 });
    assert.strictEqual(postedUrls[0], 'https://example.test/push');
    assert.strictEqual(decodeFrame(postedBodies[0]!).type, 'pong');
    for (const fn of esListeners.get('message') ?? []) {
      fn({
        data: encodeFrame({ v: 5, type: 'ping', ts: 789 }),
        lastEventId: 'ev1',
      } as unknown as Event);
    }
    assert.strictEqual(receivedEs.length, 1);
    assert.strictEqual(receivedEs[0]!.type, 'ping');
    unsubEs();
  }

  // 10. WASM Wire Protocol v5 adapter/session & inspectWasmGraph
  {
    assert.deepStrictEqual(inspectWasmGraph({}), []);
    const graphNodes = inspectWasmGraph({
      inspectGraph: () =>
        JSON.stringify([
          {
            id: 1,
            kind: 'atom',
            label: 'count',
            state: 'clean',
            version: 2,
            dependencies: [],
            subscribers: [2],
            optimisticLayers: [],
          },
        ]),
    });
    assert.strictEqual(graphNodes.length, 1);
    assert.strictEqual(graphNodes[0]?.label, 'count');
    assert.strictEqual(graphNodes[0]?.kind, 'atom');

    // Direct setFrameSink push mode
    {
      const scSrv = createScope();
      const scCli = createScope();
      const srvCount = hydratable('count', 10, { scope: scSrv });
      const cliCount = hydratable('count', 0, { scope: scCli });

      let srvOnFrame: ((frame: WireFrame) => void) | undefined;
      let sink: ((json: string) => void) | undefined;
      const queued: string[] = [];
      let disconnected = false;

      const server = createWireSession(
        scSrv,
        {
          send(frame) {
            const json = encodeFrame(frame);
            if (sink) sink(json);
            else queued.push(json);
          },
          subscribe(onFrame) {
            srvOnFrame = onFrame;
            return () => {
              srvOnFrame = undefined;
            };
          },
        },
        { role: 'server', peerId: 'wasm-srv' },
      );

      const peer: WasmFramePeer = {
        applyFrame(json) {
          srvOnFrame?.(decodeFrame(json));
        },
        takeFrame() {
          return queued.shift();
        },
        setFrameSink(cb) {
          sink = cb;
        },
        disconnect() {
          disconnected = true;
        },
      };

      const conn = connectWasmSession(scCli, peer, { role: 'client', peerId: 'ts-cli' });
      conn.session.handshake();
      assert.strictEqual(conn.session.state, 'ready');
      server.sendSnapshot();
      assert.strictEqual(cliCount.get(), 10);

      srvCount.set(25);
      assert.strictEqual(cliCount.get(), 25);

      cliCount.set(42);
      assert.strictEqual(srvCount.get(), 42);

      conn.dispose();
      assert.strictEqual(disconnected, true);
      server.dispose();
      disposeScope(scCli);
      disposeScope(scSrv);
    }

    // Fallback setNotify + takeAllFrames pull mode
    {
      const scSrv = createScope();
      const scCli = createScope();
      const srvPrice = hydratable('price', 100, { scope: scSrv });
      const cliPrice = hydratable('price', 0, { scope: scCli });

      let srvOnFrame: ((frame: WireFrame) => void) | undefined;
      let notify: (() => void) | undefined;
      const queued: string[] = [];

      const server = createWireSession(
        scSrv,
        {
          send(frame) {
            queued.push(encodeFrame(frame));
            notify?.();
          },
          subscribe(onFrame) {
            srvOnFrame = onFrame;
            return () => {
              srvOnFrame = undefined;
            };
          },
        },
        { role: 'server', peerId: 'wasm-srv-pull' },
      );

      const peer: WasmFramePeer = {
        applyFrame(json) {
          srvOnFrame?.(decodeFrame(json));
        },
        takeFrame() {
          return queued.shift();
        },
        takeAllFrames() {
          if (queued.length === 0) return undefined;
          const out = '[' + queued.splice(0, queued.length).join(',') + ']';
          return out;
        },
        setNotify(cb) {
          notify = cb;
        },
      };

      const adapter = createWasmFrameAdapter(peer);
      const session = createWireSession(scCli, adapter, {
        role: 'client',
        peerId: 'ts-cli-pull',
      });
      session.handshake();
      assert.strictEqual(session.state, 'ready');
      server.sendSnapshot();
      assert.strictEqual(cliPrice.get(), 100);

      // Pause notify to verify manual pull() drains queued frames
      notify = undefined;
      srvPrice.set(250);
      assert.strictEqual(cliPrice.get(), 100);
      adapter.pull();
      assert.strictEqual(cliPrice.get(), 250);

      session.dispose();
      server.dispose();
      disposeScope(scCli);
      disposeScope(scSrv);
    }
  }

  // 9. A committed write restores a deleted key without a bridge (shared rules: deletedKeyCases)
  {
    // Whole stores and lenses, whose signals keep their value when the key is deleted
    for (const deep of [false, true]) {
      const scope = createScope({ mode: 'ssr' });
      const initial = { name: 'Ada', score: 1 };
      const profile = hydratable(
        deep ? createDeepStore(scope, initial) : createObjectStore(scope, initial),
        'profile',
      );
      const name = hydratable(focus(profile, 'name'), 'name');
      deleteKeyed(scope, 'profile');
      deleteKeyed(scope, 'name');
      assert.deepStrictEqual(dehydrate(scope), {});
      profile.setKey('score', 2);
      assert.deepStrictEqual(
        dehydrate(scope),
        { profile: { name: 'Ada', score: 2 } },
        'a lens over another field was not written',
      );
      name.set('Grace');
      assert.deepStrictEqual(dehydrate(scope), {
        profile: { name: 'Grace', score: 2 },
        name: 'Grace',
      });
      assert.strictEqual(observed(scope), false, 'writes are observed only while keys are deleted');
    }

    // The order of a write and a deletion counts, not when a settlement announces the write
    for (const deleteLast of [true, false]) {
      const scope = createScope();
      const store = hydratable(createObjectStore(scope, { n: 1 }), 'store');
      const count = hydratable('count', 1, { scope });
      deleteKeyed(scope, 'other');
      createOptimisticLayer(scope).settle(() => {
        if (!deleteLast) deleteKeyed(scope, 'store');
        if (!deleteLast) deleteKeyed(scope, 'count');
        store.setKey('n', 2);
        count.set(2);
        if (deleteLast) deleteKeyed(scope, 'store');
        if (deleteLast) deleteKeyed(scope, 'count');
      });
      assert.deepStrictEqual(dehydrate(scope), deleteLast ? {} : { store: { n: 2 }, count: 2 });
    }

    // An effect that answers the deletion with a new value
    {
      const scope = createScope();
      const token = hydratable<string | undefined>('token', 'abc', { scope });
      effect(
        () => {
          if (token.get() === undefined) token.set('guest');
        },
        { scope },
      );
      deleteKeyed(scope, 'token');
      assert.deepStrictEqual(dehydrate(scope), { token: 'guest' });
      assert.strictEqual(observed(scope), false);
    }

    // A key that the attached bridge does not sync, and a write after the bridge is gone
    {
      const scope = createScope();
      const local = hydratable('local', 1, { scope });
      const shared = hydratable('shared', 1, { scope });
      const bridge = createSyncBridge(
        scope,
        { push() {}, subscribe: () => () => {} },
        { filter: (key) => key !== 'local' },
      );
      deleteKeyed(scope, 'local');
      local.set(2);
      assert.strictEqual(dehydrate(scope).local, 2);
      bridge.deleteKey('shared');
      bridge.dispose();
      assert.strictEqual(Object.hasOwn(dehydrate(scope), 'shared'), false);
      shared.set(2);
      assert.deepStrictEqual(dehydrate(scope), { local: 2, shared: 2 });
      assert.strictEqual(observed(scope), false);
      deleteKeyed(scope, 'local');
      disposeScope(scope);
    }
  }
}
