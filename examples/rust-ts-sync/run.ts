import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';

import {
  computed,
  createScope,
  disposeScope,
  subscribe,
  type ReactiveScope,
} from '../../ts/packages/core/src/index.ts';
import { createTransactionalCollection } from '../../ts/packages/core/src/collections/index.ts';
import {
  createSyncBridge,
  createWireSession,
  decodeFrame,
  dehydrate,
  encodeFrame,
  hydratable,
  hydrate,
  type HydratedState,
  type StatePatch,
  type WireFrame,
} from '../../ts/packages/core/src/protocol/index.ts';
import { createObjectStore } from '../../ts/packages/core/src/store/index.ts';
import { createOptimisticLayer } from '../../ts/packages/core/src/tx/index.ts';

const EXAMPLE_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(EXAMPLE_DIR, '..', '..');
const RUST_DIR = path.join(REPO_ROOT, 'rust');
const SERVER_MANIFEST = path.join(EXAMPLE_DIR, 'server', 'Cargo.toml');

async function main(): Promise<void> {
  const child = spawn('cargo', ['run', '--quiet', '--manifest-path', SERVER_MANIFEST], {
    cwd: RUST_DIR,
    stdio: ['pipe', 'pipe', 'inherit'],
  });

  const lines = readline.createInterface({ input: child.stdout });
  const lineQueue: string[] = [];
  let closed = false;
  let waiting: { resolve: (line: string) => void; reject: (err: Error) => void } | undefined;

  lines.on('line', (line) => {
    if (waiting !== undefined) {
      const pending = waiting;
      waiting = undefined;
      pending.resolve(line);
    } else {
      lineQueue.push(line);
    }
  });

  lines.on('close', () => {
    closed = true;
    if (waiting !== undefined) {
      const pending = waiting;
      waiting = undefined;
      pending.reject(new Error('Rust server closed stdout unexpectedly'));
    }
  });

  const nextLine = (): Promise<string> => {
    const queued = lineQueue.shift();
    if (queued !== undefined) return Promise.resolve(queued);
    if (closed) return Promise.reject(new Error('Rust server closed stdout unexpectedly'));
    return new Promise((resolve, reject) => {
      waiting = { resolve, reject };
    });
  };

  let clientScope: ReactiveScope | undefined;
  try {
    // 1. Receive dehydrated snapshot from Rust and hydrate client scope OUT OF ORDER
    const hydrateLine = await nextLine();
    assert.ok(hydrateLine.startsWith('HYDRATE:'), `Expected HYDRATE line, got: ${hydrateLine}`);
    const payload = JSON.parse(hydrateLine.slice('HYDRATE:'.length)) as HydratedState;

    clientScope = createScope();
    hydrate(clientScope, payload);

    // Lazily register signals AFTER hydrate() — each consumes its buffered server value
    const balance = hydratable<number>('balance', 0, { scope: clientScope });
    const sequence = hydratable<string>('sequence', '0', { scope: clientScope });
    const topBid = hydratable<number>('top_bid', 0, { scope: clientScope });
    const note = hydratable<string>('note', '', { scope: clientScope });
    const summary = computed(
      () => `bal=${balance.get()} bid=${topBid.get()} seq=${BigInt(sequence.get())}`,
      { scope: clientScope },
    );

    assert.strictEqual(balance.get(), 1000);
    assert.strictEqual(topBid.get(), 110);
    assert.strictEqual(BigInt(sequence.get()), 9_007_199_254_740_995n);
    assert.strictEqual(note.get(), 'initial');
    assert.strictEqual(summary.get(), 'bal=1000 bid=110 seq=9007199254740995');

    // 2. Attach TypeScript SyncBridge to stream patches to/from Rust (peer-namespaced txId)
    let cliTxSeq = 0;
    let deliverRemote: ((patches: readonly StatePatch[]) => void) | undefined;
    const bridge = createSyncBridge(
      clientScope,
      {
        push(patches) {
          const wire: StatePatch[] = patches.map((p) => ({
            key: p.key,
            value: p.value,
            origin: 'remote',
            txId: p.txId,
          }));
          child.stdin.write(`CLIENT_PATCH:${JSON.stringify(wire)}\n`);
        },
        subscribe(onRemote) {
          deliverRemote = onRemote;
          return () => {
            deliverRemote = undefined;
          };
        },
      },
      { createTxId: () => `cli_${++cliTxSeq}` },
    );

    // 3. Stage two overlapping optimistic layers locally before authoritative server push arrives
    const orderHold = createOptimisticLayer(clientScope);
    orderHold.update(balance, (b) => b - 150); // UI: 850
    const feeHold = createOptimisticLayer(clientScope);
    feeHold.update(balance, (b) => b - 50); // UI: 800
    assert.strictEqual(balance.get(), 800);

    // 4. Ask Rust server to emit an authoritative deposit (+500) + new orderbook top bid (125)
    child.stdin.write('CMD:SERVER_PUSH\n');
    const patchLine = await nextLine();
    assert.ok(patchLine.startsWith('PATCH:'), `Expected PATCH line, got: ${patchLine}`);
    const serverPatches = JSON.parse(patchLine.slice('PATCH:'.length)) as StatePatch[];
    deliverRemote!(serverPatches);

    // Active TS optimistic layers auto-rebase onto Rust's committed 1500 -> 1500 - 150 - 50 = 1300
    assert.strictEqual(balance.get(), 1300);
    assert.strictEqual(topBid.get(), 125);
    assert.strictEqual(BigInt(sequence.get()), 9_007_199_254_740_996n);

    // 5. Surgical rollback of orderHold preserves feeHold, then atomic settle
    orderHold.revert();
    assert.strictEqual(balance.get(), 1450);
    feeHold.settle(() => balance.set(1450));
    assert.strictEqual(balance.get(), 1450);

    // The committed settle write flushes to Rust via SyncBridge
    const settleAck = await nextLine();
    assert.strictEqual(settleAck, 'ACK:balance=1450,note=initial');

    // 6. Send another committed client patch back to Rust and verify Rust decoded & applied it
    note.set('synced-from-ts');
    const noteAck = await nextLine();
    assert.strictEqual(noteAck, 'ACK:balance=1450,note=synced-from-ts');

    bridge.dispose();

    // 7. Live Wire Protocol v5 phase: capability negotiation, ping/pong, gap/resume,
    //    ACK/NACK optimistic settle, tombstone vs null, ObjectStore op:'fields', and CollectionPatch
    child.stdin.write('CMD:START_V5\n');
    const readyLine = await nextLine();
    assert.strictEqual(readyLine, 'V5_READY');

    const v5Scope = createScope();
    let v5Session: ReturnType<typeof createWireSession> | undefined;
    try {
      const v5Balance = hydratable<number>('balance', 1000, { scope: v5Scope });
      const v5Token = hydratable<string | undefined>('token', 'secret-1', { scope: v5Scope });
      const v5Nullable = hydratable<string | null>('nullable', 'keep', { scope: v5Scope });
      const v5Prefs = hydratable(
        createObjectStore<{ theme: string; lang: string }>(v5Scope, {
          theme: 'light',
          lang: 'en',
        }),
        'prefs',
      );

      let themeCalls = 0;
      let langCalls = 0;
      const unsubTheme = subscribe(v5Prefs.field('theme'), () => themeCalls++, v5Scope);
      const unsubLang = subscribe(v5Prefs.field('lang'), () => langCalls++, v5Scope);

      interface V5Order {
        id: string;
        price: number;
      }
      const v5Orders = createTransactionalCollection<V5Order, string>({
        scope: v5Scope,
        getId: (o) => o.id,
        compare: (a, b) => b.price - a.price,
      });

      const deletedKeys: string[] = [];
      const sentV5Frames: WireFrame[] = [];
      let deliverV5: ((frame: WireFrame) => void) | undefined;

      v5Session = createWireSession(
        v5Scope,
        {
          send(frame) {
            sentV5Frames.push(frame);
            child.stdin.write(`V5:${encodeFrame(frame)}\n`);
          },
          subscribe(onFrame) {
            deliverV5 = onFrame;
            return () => {
              deliverV5 = undefined;
            };
          },
        },
        {
          role: 'client',
          fieldDeltas: true,
          collections: { orders: v5Orders },
          onDelete: (key) => deletedKeys.push(key),
        },
      );

      const nextV5Frame = async (): Promise<WireFrame> => {
        const line = await nextLine();
        assert.ok(line.startsWith('V5:'), `Expected V5 line, got: ${line}`);
        return decodeFrame(line.slice('V5:'.length));
      };

      // 7a. hello -> welcome capability negotiation (hello was sent automatically on connect)
      const welcome = await nextV5Frame();
      assert.strictEqual(welcome.type, 'welcome');
      deliverV5!(welcome);
      assert.strictEqual(v5Session.state, 'ready');
      assert.ok(v5Session.negotiatedCapabilities.includes('resume'));
      assert.ok(v5Session.negotiatedCapabilities.includes('ack'));
      assert.ok(v5Session.negotiatedCapabilities.includes('heartbeat'));
      assert.ok(v5Session.negotiatedCapabilities.includes('tombstone'));
      assert.ok(v5Session.negotiatedCapabilities.includes('fields'));
      assert.ok(v5Session.negotiatedCapabilities.includes('collections'));

      // 7b. ping -> pong heartbeat
      v5Session.ping();
      const pong = await nextV5Frame();
      assert.strictEqual(pong.type, 'pong');
      deliverV5!(pong);

      // 7c. Gap simulation -> resume(afterSeq: 0) replay from Rust ReplayLog
      child.stdin.write('V5_CMD:EMIT_GAP_PAIR\n');
      const droppedSeq1 = await nextV5Frame();
      const seq2 = await nextV5Frame();
      assert.strictEqual(droppedSeq1.type, 'patch');
      assert.strictEqual(seq2.type, 'patch');
      assert.strictEqual(droppedSeq1.seq, 1);
      assert.strictEqual(seq2.seq, 2);

      // Deliver seq 2 while dropping seq 1 -> TS emits resume(afterSeq: 0)
      deliverV5!(seq2);
      assert.strictEqual(sentV5Frames.at(-1)?.type, 'resume');
      const replay1 = await nextV5Frame();
      const replay2 = await nextV5Frame();
      deliverV5!(replay1);
      deliverV5!(replay2);
      assert.strictEqual(v5Balance.get(), 1200);
      assert.strictEqual(v5Session.lastAppliedSeq, 2);

      // 7d. ACK zero-flicker settle + NACK revert on bound OptimisticLayers
      const optOk = createOptimisticLayer(v5Scope);
      optOk.update(v5Balance, (b) => b + 150); // UI: 1350
      const { txId: okTxId, ack: okAck } = v5Session.sendOptimistic(optOk, [
        { key: 'balance', value: 1350 },
      ]);

      const optFail = createOptimisticLayer(v5Scope);
      optFail.update(v5Balance, (b) => b - 500); // UI: 850
      const { txId: failTxId, ack: failAck } = v5Session.sendOptimistic(optFail, [
        { key: 'balance', value: 850 },
      ]);
      assert.strictEqual(v5Balance.get(), 850);

      child.stdin.write(`V5_CMD:ACK_TX:${okTxId}\n`);
      const ackFrame = await nextV5Frame();
      assert.strictEqual(ackFrame.type, 'ack');
      deliverV5!(ackFrame);
      assert.strictEqual((await okAck).type, 'ack');
      // optOk settled to 1350, optFail still active (-500 -> 850)
      assert.strictEqual(v5Balance.get(), 850);

      child.stdin.write(`V5_CMD:NACK_TX:${failTxId}\n`);
      const nackFrame = await nextV5Frame();
      assert.strictEqual(nackFrame.type, 'nack');
      const failAckAssertion = assert.rejects(failAck, { code: 'CONFLICT' });
      deliverV5!(nackFrame);
      await failAckAssertion;
      assert.strictEqual(v5Balance.get(), 1350);

      // 7e. Tombstone op:'delete' vs null
      child.stdin.write('V5_CMD:TOMBSTONE_AND_NULL\n');
      const nullFrame = await nextV5Frame();
      const tombstoneFrame = await nextV5Frame();
      deliverV5!(nullFrame);
      deliverV5!(tombstoneFrame);
      assert.strictEqual(v5Nullable.get(), null);
      assert.strictEqual(Object.hasOwn(dehydrate(v5Scope), 'nullable'), true);
      assert.strictEqual(dehydrate(v5Scope).nullable, null);
      assert.deepStrictEqual(deletedKeys, ['token']);
      assert.strictEqual(v5Token.get(), undefined);
      assert.strictEqual(Object.hasOwn(dehydrate(v5Scope), 'token'), false);

      // 7f. ObjectStore field-level delta (op: 'fields') without waking untouched 'lang'
      child.stdin.write('V5_CMD:FIELD_DELTA\n');
      const fieldsFrame = await nextV5Frame();
      assert.strictEqual(fieldsFrame.type, 'patch');
      assert.strictEqual(fieldsFrame.patches?.[0]?.op, 'fields');
      deliverV5!(fieldsFrame);
      assert.strictEqual(v5Prefs.field('theme').get(), 'dark');
      assert.strictEqual(v5Prefs.field('lang').get(), 'en');
      assert.strictEqual(themeCalls, 1);
      assert.strictEqual(langCalls, 0);

      // 7g. Rust ReactiveCollection -> TS TransactionalCollection CollectionPatch + optimistic rebase
      const colLayer = createOptimisticLayer(v5Scope);
      v5Orders.upsert({ id: 'o_local', price: 150 }, colLayer);
      child.stdin.write('V5_CMD:COLLECTION_UPSERT_DELETE\n');
      const colFrame = await nextV5Frame();
      assert.strictEqual(colFrame.type, 'patch');
      assert.ok((colFrame.collections?.length ?? 0) >= 1);
      deliverV5!(colFrame);
      assert.deepStrictEqual(
        v5Orders.getTopK(5).map((o) => o.id),
        ['o_local', 'o2'],
      );
      colLayer.revert();
      assert.deepStrictEqual(
        v5Orders.getTopK(5).map((o) => o.id),
        ['o2'],
      );

      unsubTheme();
      unsubLang();
    } finally {
      v5Session?.dispose();
      disposeScope(v5Scope);
    }

    // 8. Multi-threaded Rust SyncScope + SyncWireSession phase:
    //    64-bit WireSeq (> Number.MAX_SAFE_INTEGER), bare ack commit, nack_with_collections,
    //    deleted-key resurrection, and log: sessionId restart snapshot recovery with active layer
    child.stdin.write('CMD:START_V5_SYNC\n');
    const syncReadyLine = await nextLine();
    assert.strictEqual(syncReadyLine, 'V5_SYNC_READY');

    const v5SyncScope = createScope();
    let v5SyncSession: ReturnType<typeof createWireSession> | undefined;
    try {
      const syncBalance = hydratable<number>('balance', 1000, { scope: v5SyncScope });
      const syncDeskTag = hydratable<string | undefined>('desk_tag', 'open', {
        scope: v5SyncScope,
      });
      interface SyncOrder {
        id: string;
        price: number;
      }
      const syncOrders = createTransactionalCollection<SyncOrder, string>({
        scope: v5SyncScope,
        getId: (o) => o.id,
        compare: (a, b) => b.price - a.price || a.id.localeCompare(b.id),
      });

      const syncDeleted: string[] = [];
      let deliverV5Sync: ((frame: WireFrame) => void) | undefined;

      v5SyncSession = createWireSession(
        v5SyncScope,
        {
          send(frame) {
            child.stdin.write(`V5_SYNC:${encodeFrame(frame)}\n`);
          },
          subscribe(onFrame) {
            deliverV5Sync = onFrame;
            return () => {
              deliverV5Sync = undefined;
            };
          },
        },
        {
          role: 'client',
          collections: { orders: syncOrders },
          onDelete: (key) => syncDeleted.push(key),
        },
      );

      const nextV5SyncFrame = async (): Promise<WireFrame> => {
        const line = await nextLine();
        assert.ok(line.startsWith('V5_SYNC:'), `Expected V5_SYNC line, got: ${line}`);
        return decodeFrame(line.slice('V5_SYNC:'.length));
      };

      // 8a. Handshake with log:rust-sync-epoch-1 and 64-bit BigInt head seq
      const syncWelcome = await nextV5SyncFrame();
      assert.strictEqual(syncWelcome.type, 'welcome');
      assert.strictEqual(syncWelcome.sessionId, 'log:rust-sync-epoch-1');
      assert.strictEqual(syncWelcome.seq, 9_007_199_254_740_995n);
      deliverV5Sync!(syncWelcome);
      assert.strictEqual(v5SyncSession.state, 'ready');
      assert.strictEqual(v5SyncSession.lastAppliedSeq, 9_007_199_254_740_995n);

      // 8b. Multi-threaded Rust SyncScope + SyncReactiveCollection commits with 64-bit WireSeq
      child.stdin.write('V5_SYNC_CMD:MT_COMMIT\n');
      const mtFrame1 = await nextV5SyncFrame();
      const mtFrame2 = await nextV5SyncFrame();
      assert.strictEqual(mtFrame1.type, 'patch');
      assert.strictEqual(mtFrame2.type, 'patch');
      assert.strictEqual(mtFrame1.seq, 9_007_199_254_740_996n);
      assert.strictEqual(mtFrame2.seq, 9_007_199_254_740_997n);
      deliverV5Sync!(mtFrame1);
      deliverV5Sync!(mtFrame2);
      assert.strictEqual(syncBalance.get(), 1600);
      assert.deepStrictEqual(
        syncOrders.getTopK(5).map((o) => o.id),
        ['mt_1'],
      );
      assert.strictEqual(v5SyncSession.lastAppliedSeq, 9_007_199_254_740_997n);

      // 8c. Bare ack (no patches) commits client-sent optimistic values at 64-bit ack.seq
      const optBare = createOptimisticLayer(v5SyncScope);
      optBare.update(syncBalance, (b) => b + 200); // 1600 -> 1800
      const { txId: bareTxId, ack: bareAck } = v5SyncSession.sendOptimistic(optBare, [
        { key: 'balance', value: 1800 },
      ]);
      child.stdin.write(`V5_SYNC_CMD:BARE_ACK:${bareTxId}\n`);
      const bareAckFrame = await nextV5SyncFrame();
      assert.strictEqual(bareAckFrame.type, 'ack');
      assert.strictEqual(bareAckFrame.patches, undefined);
      assert.strictEqual(bareAckFrame.seq, 9_007_199_254_740_998n);
      deliverV5Sync!(bareAckFrame);
      assert.strictEqual((await bareAck).type, 'ack');
      assert.strictEqual(syncBalance.get(), 1800);
      assert.strictEqual(dehydrate(v5SyncScope).balance, 1800);
      assert.strictEqual(v5SyncSession.lastAppliedSeq, 9_007_199_254_740_998n);

      // 8d. nack_with_collections reverts local optimistic layer and applies corrective collection
      const optReject = createOptimisticLayer(v5SyncScope);
      optReject.update(syncBalance, () => 500);
      syncOrders.upsert({ id: 'bad_order', price: 999 }, optReject);
      const { txId: rejectTxId, ack: rejectAck } = v5SyncSession.sendOptimistic(optReject, [
        { key: 'balance', value: 500 },
      ]);
      assert.strictEqual(syncBalance.get(), 500);
      assert.deepStrictEqual(
        syncOrders.getTopK(5).map((o) => o.id),
        ['bad_order', 'mt_1'],
      );
      child.stdin.write(`V5_SYNC_CMD:NACK_COL:${rejectTxId}\n`);
      const nackColFrame = await nextV5SyncFrame();
      assert.strictEqual(nackColFrame.type, 'nack');
      const rejectAssert = assert.rejects(rejectAck, { code: 'CONFLICT' });
      deliverV5Sync!(nackColFrame);
      await rejectAssert;
      assert.strictEqual(syncBalance.get(), 1800);
      assert.deepStrictEqual(
        syncOrders.getTopK(5).map((o) => o.id),
        ['auth_1', 'mt_1'],
      );

      // 8e. Deleted-key tombstone followed by write resurrection in dehydrate()
      child.stdin.write('V5_SYNC_CMD:DELETE_THEN_RESURRECT\n');
      const delFrame = await nextV5SyncFrame();
      const resFrame = await nextV5SyncFrame();
      deliverV5Sync!(delFrame);
      assert.deepStrictEqual(syncDeleted, ['desk_tag']);
      assert.strictEqual(Object.hasOwn(dehydrate(v5SyncScope), 'desk_tag'), false);
      deliverV5Sync!(resFrame);
      assert.strictEqual(syncDeskTag.get(), 'reopened');
      assert.strictEqual(dehydrate(v5SyncScope).desk_tag, 'reopened');

      // 8f. Server restarts with new log: sessionId -> snapshot recovery rebases active client layer
      const inflightHold = createOptimisticLayer(v5SyncScope);
      inflightHold.update(syncBalance, (b) => b - 75); // 1800 -> 1725
      assert.strictEqual(syncBalance.get(), 1725);

      child.stdin.write('V5_SYNC_CMD:RESTART_EPOCH_2\n');
      const epoch2Ready = await nextLine();
      assert.strictEqual(epoch2Ready, 'V5_SYNC_EPOCH2_READY');

      // Client reconnects with its old high 64-bit lastAppliedSeq and old log:rust-sync-epoch-1
      v5SyncSession.handshake(v5SyncSession.lastAppliedSeq);
      const e2Welcome = await nextV5SyncFrame();
      const e2Snapshot = await nextV5SyncFrame();
      assert.strictEqual(e2Welcome.type, 'welcome');
      assert.strictEqual(e2Welcome.sessionId, 'log:rust-sync-epoch-2');
      assert.strictEqual(e2Welcome.resumed, false);
      assert.strictEqual(e2Snapshot.type, 'snapshot');
      deliverV5Sync!(e2Welcome);
      deliverV5Sync!(e2Snapshot);

      assert.strictEqual(v5SyncSession.lastAppliedSeq, 0);
      assert.strictEqual(syncBalance.get(), 2425); // 2500 - 75 rebased cleanly!
      assert.strictEqual(syncDeskTag.get(), 'epoch2');
      assert.deepStrictEqual(
        syncOrders.getTopK(5).map((o) => o.id),
        ['e2_1'],
      );
      inflightHold.revert();
      assert.strictEqual(syncBalance.get(), 2500);
    } finally {
      v5SyncSession?.dispose();
      disposeScope(v5SyncScope);
    }

    child.stdin.write('CMD:QUIT\n');
    child.stdin.end();

    const exitCode = await new Promise<number | null>((resolve) => {
      child.once('exit', resolve);
    });
    assert.strictEqual(exitCode, 0, `Rust server exited with code ${String(exitCode)}`);
    console.log(
      `examples/rust-ts-sync passed: Rust zwire <-> TS @zwire/core v4 + v5 + SyncWireSession (64-bit WireSeq, bare ack, nack collections, resurrection, log: restart recovery) verified (${summary.get()}).`,
    );
  } finally {
    if (clientScope !== undefined) {
      disposeScope(clientScope);
    }
    lines.close();
    if (child.exitCode === null) {
      child.kill();
    }
  }
}

await main();
// Many clients of one Rust authority, over TCP.
await import('./authority.ts');
