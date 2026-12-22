import assert from 'node:assert/strict';
import { testBrowserSyncAdapters } from './transports.test.ts';
import {
  createScope,
  type Unsubscribe,
  atom,
  batch,
  computed,
  disposeScope,
} from '../packages/core/src/index.ts';
import type { AtomNode, Link, ScopeImpl } from '../packages/core/src/core/internal.ts';
import {
  StmConflictError,
  createDraft,
  createOptimisticLayer,
  runOptimistic,
} from '../packages/core/src/tx/index.ts';
import { focus } from '../packages/core/src/optics/index.ts';
import { createQueryCollection } from '../packages/core/src/collections/index.ts';
import { createDeepStore, createObjectStore } from '../packages/core/src/store/index.ts';
import { connectWasm, type WasmWirePeer } from '../packages/core/src/protocol/wasm.ts';
import {
  attachInspector,
  createSyncBridge,
  fromExternalSource,
  hydratable,
  hydrate,
  type ComputeTraceEvent,
  type ExternalSource,
  type FlushTraceEvent,
  type StatePatch,
  type SyncAdapter,
  type WriteTraceEvent,
} from '../packages/core/src/protocol/index.ts';

function subLinkCount(node: unknown): number {
  let n = 0;
  for (let l: Link | undefined = (node as AtomNode<unknown>)._subs; l; l = l.b) n++;
  return n;
}

function createMockExternalSource<T>(initial: T): {
  source: ExternalSource<T>;
  set: (next: T, notify?: boolean) => void;
  pushRaw: (next: T) => void;
  readonly subscribeCalls: number;
  readonly unsubscribeCalls: number;
  readonly activeListeners: number;
} {
  let current = initial;
  const listeners = new Set<(next: T) => void>();
  let subscribeCalls = 0;
  let unsubscribeCalls = 0;

  return {
    source: {
      getSnapshot: () => current,
      subscribe(onUpdate) {
        subscribeCalls++;
        listeners.add(onUpdate);
        return () => {
          unsubscribeCalls++;
          listeners.delete(onUpdate);
        };
      },
    },
    set(next: T, notify = true) {
      current = next;
      if (notify) {
        for (const fn of Array.from(listeners)) fn(next);
      }
    },
    pushRaw(next: T) {
      current = next;
      for (const fn of Array.from(listeners)) fn(next);
    },
    get subscribeCalls(): number {
      return subscribeCalls;
    },
    get unsubscribeCalls(): number {
      return unsubscribeCalls;
    },
    get activeListeners(): number {
      return listeners.size;
    },
  };
}

function testFromExternalSource(): void {
  const scope = createScope();
  let snapshot = 1;
  let fail = true;
  const transport: { send?: (value: number) => void } = {};
  const recovering = fromExternalSource(
    {
      getSnapshot: () => snapshot,
      subscribe: (cb: (value: number) => void) => {
        transport.send = cb;
        if (fail) throw new Error('connect failed');
        return () => {};
      },
    },
    scope,
  );
  assert.throws(() => recovering.subscribe(() => {}), /connect failed/);
  snapshot = 2;
  assert.strictEqual(recovering.get(), 2);
  const stalePush = transport.send;
  assert.ok(stalePush);
  fail = false;
  const received: number[] = [];
  const disconnect = recovering.subscribe((v) => received.push(v));
  stalePush(9);
  transport.send!(3);
  assert.deepStrictEqual(received, [3]);
  disconnect();

  const mock = createMockExternalSource({ id: 1, tag: 'a' });
  const ext = fromExternalSource(mock.source, {
    scope,
    equals: (x, y) => x.id === y.id,
  });

  // Unwatched reads poll getSnapshot() fresh without subscribing
  assert.deepStrictEqual(ext.get(), { id: 1, tag: 'a' });
  assert.strictEqual(mock.subscribeCalls, 0);

  // Unwatched computed propagates F_EXTERNAL and observes fresh external mutations
  // even across unrelated atom writes
  const unrelated = atom(0, { scope: scope });
  let compRuns = 0;
  const derived = computed(
    () => {
      compRuns++;
      return `${ext.get().id}:${ext.get().tag}`;
    },
    { scope: scope },
  );
  assert.strictEqual(derived.get(), '1:a');
  assert.strictEqual(compRuns, 1);

  unrelated.set(1);
  assert.strictEqual(derived.get(), '1:a');
  assert.strictEqual(compRuns, 1);

  mock.set({ id: 2, tag: 'b' }, false);
  assert.strictEqual(derived.get(), '2:b');
  assert.strictEqual(compRuns, 2);

  // Subscribing lazily attaches external listener & honors custom equals
  const seen: string[] = [];
  const unsub = derived.subscribe((v) => seen.push(v));
  assert.strictEqual(mock.subscribeCalls, 1);
  assert.strictEqual(mock.activeListeners, 1);

  mock.set({ id: 2, tag: 'b-same-id' }); // equal by custom equals -> suppressed
  assert.deepStrictEqual(seen, []);

  mock.set({ id: 3, tag: 'c' });
  assert.deepStrictEqual(seen, ['3:c']);

  // Unsubscribing cleans up external listener and resumes unwatched polling
  unsub();
  assert.strictEqual(mock.unsubscribeCalls, 1);
  assert.strictEqual(mock.activeListeners, 0);

  mock.set({ id: 4, tag: 'd' }, false);
  assert.strictEqual(ext.get().id, 4);
  assert.strictEqual(derived.get(), '4:d');

  // Stale callback emitted by buggy external source after unsubscribe is ignored
  let leakedCallback: ((v: number) => void) | undefined;
  let extVal = 10;
  const leakySource: ExternalSource<number> = {
    getSnapshot: () => extVal,
    subscribe(cb) {
      leakedCallback = cb;
      return () => {};
    },
  };
  const leakySig = fromExternalSource(leakySource, scope);
  const leakySeen: number[] = [];
  const stopLeaky = leakySig.subscribe((v) => leakySeen.push(v));
  extVal = 20;
  leakedCallback!(20);
  assert.deepStrictEqual(leakySeen, [20]);
  stopLeaky();
  extVal = 30;
  leakedCallback!(30); // must be ignored after unsubscribe
  assert.deepStrictEqual(leakySeen, [20]);

  // SSR mode never subscribes to external source, but reads fresh snapshots
  const ssrScope = createScope({ mode: 'ssr' });
  const ssrMock = createMockExternalSource('ssr-0');
  const ssrExt = fromExternalSource(ssrMock.source, ssrScope);
  assert.strictEqual(ssrExt.get(), 'ssr-0');
  const ssrUnsub = ssrExt.subscribe(() => {
    assert.fail('SSR subscription should never fire');
  });
  assert.strictEqual(ssrMock.subscribeCalls, 0);
  ssrMock.set('ssr-1', false);
  assert.strictEqual(ssrExt.get(), 'ssr-1');
  ssrUnsub();

  // Regression (Bug 1): ExternalSourceNode inside Draft (direct get, draft.run, computed)
  // records STM read-set & commit({ verifyReads: true }) detects both watched and unwatched changes
  const extNum = createMockExternalSource(100);
  const extSig = fromExternalSource(extNum.source, scope);
  const extComp = computed(() => extSig.get() + 1, { scope: scope });
  const target = atom(0, { scope: scope });

  // 1) Unwatched external read via draft.run() + unwatched mutation before commit -> StmConflictError
  const d1 = createDraft(scope);
  const v1 = d1.run(() => extSig.get());
  assert.strictEqual(v1, 100);
  d1.set(target, v1 + 5);
  extNum.set(101, false); // mutated while unwatched
  assert.throws(() => d1.commit({ verifyReads: true }), StmConflictError);
  assert.strictEqual(target.get(), 0);

  // 2) Unwatched external read via computed inside draft -> StmConflictError on mutation
  const d2 = createDraft(scope);
  assert.strictEqual(d2.get(extComp), 102);
  d2.set(target, 42);
  extNum.set(102, false);
  assert.throws(() => d2.commit({ verifyReads: true }), StmConflictError);
  assert.strictEqual(target.get(), 0);

  // 3) No external change -> verifyReads succeeds
  const d3 = createDraft(scope);
  assert.strictEqual(
    d3.run(() => extSig.get()),
    102,
  );
  d3.set(target, 77);
  d3.commit({ verifyReads: true });
  assert.strictEqual(target.get(), 77);

  // 4) Watched external source change -> verifyReads throws StmConflictError
  const stopWatch = extSig.subscribe(() => {});
  const d4 = createDraft(scope);
  assert.strictEqual(d4.get(extSig), 102);
  d4.set(target, 88);
  extNum.set(200, true);
  assert.throws(() => d4.commit({ verifyReads: true }), StmConflictError);
  assert.strictEqual(target.get(), 77);
  stopWatch();
  assert.strictEqual(subLinkCount(extSig), 0);
}

function testCreateSyncBridge(): void {
  const scope = createScope();
  const pushedBatches: (readonly StatePatch[])[] = [];
  let remoteListener: ((patches: readonly StatePatch[]) => void) | undefined;
  let remoteUnsubCount = 0;

  const adapter: SyncAdapter = {
    push(patches) {
      pushedBatches.push(patches);
    },
    subscribe(onRemotePatches) {
      remoteListener = onRemotePatches;
      return () => {
        remoteUnsubCount++;
        remoteListener = undefined;
      };
    },
  };

  const user = hydratable('user', 'Ada', { scope });
  const secret = hydratable('internal.secret', 'hidden', { scope });
  const explicitAtom = atom(1, { scope: scope });
  const rootObj = atom({ title: 'v1', nested: { tag: 't1' }, unrelated: 0 }, { scope: scope });
  const titleLens = focus(rootObj, 'title');
  const nestedTagLens = focus(focus(rootObj, 'nested'), 'tag');
  const objStore = createObjectStore(scope, { user: { name: 'Ada' }, count: 1, extra: 'x' });
  const objNameLens = focus(objStore, 'user', 'name');
  const deepStore = createDeepStore(scope, { nested: { flag: false }, label: 'init' });
  const deepFlagLens = focus(deepStore, 'nested', 'flag');
  const keyedObj = hydratable(createObjectStore(scope, { k: 1 }), 'keyedObj');
  const keyedLensRoot = atom({ alias: 'a1' }, { scope: scope });
  const keyedLens = hydratable(focus(keyedLensRoot, 'alias'), 'keyedAlias');

  let txCount = 0;
  const bridge = createSyncBridge(scope, adapter, {
    atoms: {
      explicit: explicitAtom,
      title: titleLens,
      nestedTag: nestedTagLens,
      obj: objStore,
      objName: objNameLens,
      deep: deepStore,
      deepFlag: deepFlagLens,
    },
    filter: (k) => !k.startsWith('internal.'),
    createTxId: () => `custom_${++txCount}`,
  });

  // Batched local writes coalesce into a single push with one txId; filtered keys excluded
  batch(() => {
    user.set('Grace');
    user.set('Linus'); // last write wins within batch
    secret.set('still-hidden');
    explicitAtom.set(2);
    assert.strictEqual(bridge.pendingCount, 2);
  }, scope);

  assert.strictEqual(bridge.pendingCount, 0);
  assert.strictEqual(pushedBatches.length, 1);
  assert.deepStrictEqual(pushedBatches[0], [
    { key: 'user', value: 'Linus', origin: 'local', txId: 'custom_1' },
    { key: 'explicit', value: 2, origin: 'local', txId: 'custom_1' },
  ]);

  // Outbound local writes for focus() lenses (direct, nested, keyed) & ObjectStore/DeepStore
  batch(() => {
    titleLens.set('v1-local');
    nestedTagLens.set('t2');
    objStore.setKey('user', { name: 'Grace' });
    objStore.setKey('count', 2); // coalesces obj patch; objName stays 'Grace'
    deepFlagLens.set(true);
    keyedObj.setKey('k', 2);
    keyedLens.set('a2');
  }, scope);
  assert.strictEqual(pushedBatches.length, 2);
  assert.deepStrictEqual(pushedBatches[1], [
    { key: 'title', value: 'v1-local', origin: 'local', txId: 'custom_2' },
    { key: 'nestedTag', value: 't2', origin: 'local', txId: 'custom_2' },
    {
      key: 'obj',
      value: { user: { name: 'Grace' }, count: 2, extra: 'x' },
      origin: 'local',
      txId: 'custom_2',
    },
    { key: 'objName', value: 'Grace', origin: 'local', txId: 'custom_2' },
    {
      key: 'deep',
      value: { nested: { flag: true }, label: 'init' },
      origin: 'local',
      txId: 'custom_2',
    },
    { key: 'deepFlag', value: true, origin: 'local', txId: 'custom_2' },
    { key: 'keyedObj', value: { k: 2 }, origin: 'local', txId: 'custom_2' },
    { key: 'keyedAlias', value: 'a2', origin: 'local', txId: 'custom_2' },
  ]);

  // Unrelated field writes on root atom / ObjectStore must NOT push spurious focus() lens patches
  rootObj.set((prev) => ({ ...prev, unrelated: prev.unrelated + 1 }));
  assert.strictEqual(pushedBatches.length, 2);
  objStore.setKey('extra', 'y');
  assert.strictEqual(pushedBatches.length, 3);
  assert.deepStrictEqual(pushedBatches[2], [
    {
      key: 'obj',
      value: { user: { name: 'Grace' }, count: 2, extra: 'y' },
      origin: 'local',
      txId: 'custom_3',
    },
  ]);

  // Manual flush() inside a batch pushes immediately
  batch(() => {
    user.set('Margaret');
    assert.strictEqual(bridge.pendingCount, 1);
    bridge.flush();
    assert.strictEqual(bridge.pendingCount, 0);
  }, scope);
  assert.strictEqual(pushedBatches.length, 4);
  assert.deepStrictEqual(pushedBatches[3], [
    { key: 'user', value: 'Margaret', origin: 'local', txId: 'custom_4' },
  ]);

  // Optimistic layer updates on atom, focus lens, and ObjectStore.field() must NOT trigger pushes
  const objCountField = objStore.field('count');
  const layer = createOptimisticLayer(scope);
  layer.update(explicitAtom, (n) => n + 10);
  layer.update(titleLens, () => 'optimistic-title');
  layer.update(objCountField, (n) => n + 100);
  assert.strictEqual(explicitAtom.get(), 12);
  assert.strictEqual(titleLens.get(), 'optimistic-title');
  assert.strictEqual(objStore.get().count, 102);
  assert.strictEqual(pushedBatches.length, 4);

  // Committed write via ObjectStore.field() pushes committed snapshot without leaking optimistic value
  objCountField.set(3);
  assert.strictEqual(objStore.get().count, 103); // effective still rebased (+100)
  assert.strictEqual(pushedBatches.length, 5);
  assert.deepStrictEqual(pushedBatches[4], [
    {
      key: 'obj',
      value: { user: { name: 'Grace' }, count: 3, extra: 'y' },
      origin: 'local',
      txId: 'custom_5',
    },
  ]);

  // Remote patches update keyed, explicit, lens, stores, and late atoms without echoing back
  const userSeen: string[] = [];
  const uUser = user.subscribe((v) => userSeen.push(v));
  remoteListener!([
    { key: 'user', value: 'Katherine', origin: 'remote', txId: 'r1' },
    { key: 'explicit', value: 5, origin: 'remote', txId: 'r1' },
    { key: 'title', value: 'v2', origin: 'remote', txId: 'r1' },
    {
      key: 'obj',
      value: { user: { name: 'RemoteAda' }, count: 7, extra: 'z' },
      origin: 'remote',
      txId: 'r1',
    },
    { key: 'deepFlag', value: false, origin: 'remote', txId: 'r1' },
    { key: 'internal.secret', value: 'blocked', origin: 'remote', txId: 'r1' },
    { key: 'lateKey', value: 999, origin: 'remote', txId: 'r1' },
  ]);

  assert.strictEqual(pushedBatches.length, 5); // zero echo loop
  assert.strictEqual(user.get(), 'Katherine');
  assert.deepStrictEqual(userSeen, ['Katherine']);
  assert.strictEqual(explicitAtom.get(), 15); // rebased: remote base 5 + optimistic +10
  assert.strictEqual(objStore.get().user.name, 'RemoteAda');
  assert.strictEqual(objStore.get().count, 107); // rebased: remote base 7 + optimistic +100
  assert.strictEqual(deepStore.get().nested.flag, false);
  assert.strictEqual(secret.get(), 'still-hidden'); // filtered out

  // Out-of-order remote patch buffered in _hydrated and consumed by late atom
  const lateAtom = hydratable('lateKey', 0, { scope });
  assert.strictEqual(lateAtom.get(), 999);
  assert.strictEqual((scope as ScopeImpl)._hydrated, undefined);

  layer.revert();
  assert.strictEqual(explicitAtom.get(), 5);
  assert.strictEqual(rootObj.get().title, 'v2');
  assert.strictEqual(objStore.get().count, 7);
  uUser();

  // dispose() cancels pending pushes and tears down instrumentation + remote subscription
  batch(() => {
    user.set('AfterDisposePending');
    assert.strictEqual(bridge.pendingCount, 1);
    bridge.dispose();
    assert.strictEqual(bridge.pendingCount, 0);
  }, scope);
  bridge.dispose(); // idempotent
  assert.strictEqual(pushedBatches.length, 5);
  assert.strictEqual(remoteUnsubCount, 1);
  assert.strictEqual((scope as ScopeImpl)._inst, undefined);
}

function testAttachInspectorAndErrorSources(): void {
  const scope = createScope();
  const scImpl = scope as ScopeImpl;
  const writes: WriteTraceEvent[] = [];
  const computes: ComputeTraceEvent[] = [];
  const flushes: FlushTraceEvent[] = [];
  const errors: { err: unknown; source: 'compute' | 'effect' | 'flushHook' }[] = [];

  const unsub1 = attachInspector(scope, {
    onWrite: (e) => writes.push(e),
    onCompute: (e) => computes.push(e),
    onFlush: (e) => flushes.push(e),
    onError: (err, source) => errors.push({ err, source }),
  });

  // Second concurrent inspector composes cleanly via InstHub
  const writes2: WriteTraceEvent[] = [];
  const unsub2 = attachInspector(scope, {
    onWrite: (e) => writes2.push(e),
  });

  const a = hydratable('count', 1, { scope });
  const parity = computed(() => a.get() & 1, { scope: scope });
  const seen: number[] = [];
  const uParity = parity.subscribe((v) => seen.push(v));

  assert.strictEqual(computes.length, 1);
  assert.strictEqual(computes[0]!.changed, true);
  assert.ok(computes[0]!.durationMs >= 0);

  // Same parity -> write + compute(changed: false) + flush(effectCount: 0)
  a.set(3);
  assert.strictEqual(writes.length, 1);
  assert.strictEqual(writes[0]!.key, 'count');
  assert.strictEqual(writes[0]!.prevValue, 1);
  assert.strictEqual(writes[0]!.nextValue, 3);
  assert.strictEqual(writes[0]!.version, 1);
  assert.strictEqual(writes2.length, 1);
  assert.strictEqual(computes.length, 2);
  assert.strictEqual(computes[1]!.changed, false);
  assert.strictEqual(flushes.length, 1);
  assert.strictEqual(flushes[0]!.effectCount, 0);

  // Different parity -> flush(effectCount: 1)
  a.set(4);
  assert.strictEqual(seen.length, 1);
  assert.strictEqual(flushes[1]!.effectCount, 1);
  uParity();

  // Regression (Bug 2): accurate onError source classification ('compute' vs 'effect' vs 'flushHook')
  // 1) Throwing computed during watched flush -> reported ONCE as 'compute' (NOT duplicated as 'effect')
  const boomFlag = atom(false, { scope: scope });
  const boomComp = computed(
    () => {
      if (boomFlag.get()) throw new Error('comp-boom');
      return 1;
    },
    { scope: scope },
  );
  const uBoomComp = boomComp.subscribe(() => {});
  assert.throws(() => boomFlag.set(true), /comp-boom/);
  assert.strictEqual(errors.length, 1);
  assert.strictEqual(errors[0]!.source, 'compute');
  assert.match((errors[0]!.err as Error).message, /comp-boom/);
  uBoomComp();

  // 2) Throwing subscriber listener -> reported as 'effect'
  const effAtom = atom(0, { scope: scope });
  const uEffBoom = effAtom.subscribe((v) => {
    if (v === 1) throw new Error('eff-boom');
  });
  assert.throws(() => effAtom.set(1), /eff-boom/);
  assert.strictEqual(errors.length, 2);
  assert.strictEqual(errors[1]!.source, 'effect');
  assert.match((errors[1]!.err as Error).message, /eff-boom/);
  uEffBoom();

  // 3) Throwing flush hook (e.g. SyncAdapter.push throwing synchronously) -> reported as 'flushHook'
  const hookAtom = hydratable('hookKey', 0, { scope });
  const throwingBridge = createSyncBridge(scope, {
    push() {
      throw new Error('hook-boom');
    },
    subscribe: () => () => {},
  });
  assert.throws(() => hookAtom.set(1), /hook-boom/);
  assert.strictEqual(errors.length, 3);
  assert.strictEqual(errors[2]!.source, 'flushHook');
  assert.match((errors[2]!.err as Error).message, /hook-boom/);
  throwingBridge.dispose();

  // 4) attachInspector observes ObjectStore / DeepStore writes via onStoreWrite
  const objStore = createObjectStore(scope, { a: 1, b: 2 });
  const deepStore = createDeepStore(scope, { nested: { x: 1 } });
  const prevWriteCount = writes.length;
  objStore.setKey('a', 10);
  deepStore.setKey('nested', { x: 2 });
  assert.strictEqual(writes.length, prevWriteCount + 2);
  assert.strictEqual(writes[prevWriteCount]!.target, objStore);
  assert.strictEqual((writes[prevWriteCount]!.nextValue as { a: number }).a, 10);
  assert.strictEqual(writes[prevWriteCount + 1]!.target, deepStore);

  const storeWrites: WriteTraceEvent[] = [];
  const phases: string[] = [];
  const stopTrace = attachInspector(scope, {
    onStoreWrite: (event) => storeWrites.push(event),
    onOptimisticLayer: (event) => {
      assert.strictEqual(event.scope, scope);
      if (event.phase === 'update') assert.strictEqual(event.target, a);
      phases.push(`${event.layerId}/${event.phase}`);
    },
  });
  const layer = createOptimisticLayer(scope);
  layer.update(a, (v) => v + 2);
  layer.settle(() => {
    objStore.setKey('b', 5);
    createOptimisticLayer(scope).revert();
  });
  deepStore.setKey('nested', { x: 4 });
  assert.deepStrictEqual(
    storeWrites.map((e) => e.target),
    [objStore, deepStore],
  );
  const failed = createOptimisticLayer(scope);
  assert.throws(
    () =>
      failed.settle(() => {
        throw new Error('abort');
      }),
    /abort/,
  );
  assert.deepStrictEqual(phases, [
    '1/create',
    '1/update',
    '2/create',
    '2/revert',
    '1/settle',
    '3/create',
    '3/error',
  ]);
  stopTrace();
  createOptimisticLayer(scope).settle();
  assert.strictEqual(phases.length, 7);

  // 5) Async rejection from SyncAdapter.push routes to onError('flushHook') without unhandled rejection
  const asyncAtom = hydratable('asyncKey', 0, { scope });
  let rejectPush!: (err: Error) => void;
  const asyncBridge = createSyncBridge(scope, {
    push() {
      return new Promise<void>((_resolve, reject) => {
        rejectPush = reject;
      });
    },
    subscribe: () => () => {},
  });
  asyncAtom.set(1);
  rejectPush(new Error('async-push-boom'));
  asyncBridge.dispose();

  // Detaching both inspectors clears sc._inst completely (zero-cost fast path)
  unsub1();
  unsub1(); // idempotent
  assert.ok(scImpl._inst !== undefined); // unsub2 still attached
  unsub2();
  assert.strictEqual(scImpl._inst, undefined);
}

function testKeyReplacementAndInstrumentationDisposal(): void {
  const sc = createScope();
  const original = atom(0, { key: 'slot', scope: sc });
  const keys: (string | undefined)[] = [];
  const pushed: unknown[] = [];
  const detach = attachInspector(sc, { onWrite: (event) => keys.push(event.key) });
  let disconnected = 0;
  const bridge = createSyncBridge(sc, {
    subscribe: () => () => {
      disconnected++;
    },
    push: (patches) => {
      for (const patch of patches) pushed.push(patch.value);
    },
  });
  original.set(1);
  const replacement = atom(2, { key: 'slot', scope: sc });
  original.set(3);
  replacement.set(4);
  const store = hydratable(createObjectStore(sc, { n: 0 }), 'slot');
  replacement.set(5);
  store.setKey('n', 6);

  assert.deepEqual(keys, ['slot', undefined, 'slot', undefined, 'slot']);
  assert.deepEqual(pushed, [1, 4, { n: 6 }]);
  disposeScope(sc);
  detach();
  bridge.dispose();
  store.setKey('n', 7);
  assert.equal((sc as ScopeImpl)._inst, undefined);
  assert.equal((sc as ScopeImpl)._keyed, undefined);
  assert.equal(disconnected, 1);
  assert.equal(keys.length, 5);
  assert.equal(pushed.length, 3);
}

function testSettleInstrumentationPreservation(): void {
  // Regression (Bug 3): attachInspector / createSyncBridge lifecycle inside OptimisticLayer.settle()
  // Case A: inspector attached BEFORE settle() sees writes ONLY on success, never on rollback
  const scA = createScope();
  const atomA = atom(1, { scope: scA });
  const writesA: number[] = [];
  const unsubA = attachInspector(scA, {
    onWrite: (e) => writesA.push(e.nextValue as number),
  });

  const lFail = createOptimisticLayer(scA);
  lFail.update(atomA, (n) => n + 10);
  assert.throws(() => {
    lFail.settle(() => {
      atomA.set(99);
      throw new Error('rollback-me');
    });
  }, /rollback-me/);
  assert.strictEqual(atomA.get(), 1);
  assert.deepStrictEqual(writesA, []);

  const lOk = createOptimisticLayer(scA);
  lOk.update(atomA, (n) => n + 5);
  lOk.settle(() => {
    atomA.set(6);
  });
  assert.deepStrictEqual(writesA, [6]);
  unsubA();
  assert.strictEqual((scA as ScopeImpl)._inst, undefined);

  // Case B: inspector attached INSIDE serverUpdate() stays attached AND writes still roll back on throw
  const scB = createScope();
  const atomB1 = atom(10, { scope: scB });
  const atomB2 = atom(20, { scope: scB });
  const writesB: number[] = [];
  let unsubLate: Unsubscribe | undefined;

  const lAttachFail = createOptimisticLayer(scB);
  lAttachFail.update(atomB1, (n) => n + 1);
  assert.throws(() => {
    lAttachFail.settle(() => {
      atomB1.set(11);
      unsubLate = attachInspector(scB, {
        onWrite: (e) => writesB.push(e.nextValue as number),
      });
      atomB2.set(22); // must still be captured in undo and rolled back!
      throw new Error('fail-after-attach');
    });
  }, /fail-after-attach/);

  assert.strictEqual(atomB1.get(), 10);
  assert.strictEqual(atomB2.get(), 20);
  assert.deepStrictEqual(writesB, []); // rolled back writes never leaked
  assert.ok((scB as ScopeImpl)._inst !== undefined); // late inspector remained attached!

  atomB2.set(25);
  assert.deepStrictEqual(writesB, [25]); // late inspector is live after settle!
  unsubLate!();
  assert.strictEqual((scB as ScopeImpl)._inst, undefined);

  // Case C: inspector attached INSIDE succeeding serverUpdate() stays attached & sees post-attach writes
  const writesC: number[] = [];
  let unsubLateOk: Unsubscribe | undefined;
  const lAttachOk = createOptimisticLayer(scB);
  lAttachOk.update(atomB1, (n) => n + 2);
  lAttachOk.settle(() => {
    atomB1.set(12); // before attach -> not forwarded to late inspector
    unsubLateOk = attachInspector(scB, {
      onWrite: (e) => writesC.push(e.nextValue as number),
    });
    atomB2.set(30); // after attach -> forwarded on settle success
  });
  assert.deepStrictEqual(writesC, [30]);
  atomB2.set(31);
  assert.deepStrictEqual(writesC, [30, 31]);

  // Case D: inspector detached INSIDE serverUpdate() clears sc._inst cleanly after settle()
  const lDetach = createOptimisticLayer(scB);
  lDetach.update(atomB1, (n) => n + 1);
  lDetach.settle(() => {
    unsubLateOk!();
    atomB1.set(13);
  });
  assert.strictEqual((scB as ScopeImpl)._inst, undefined);
  assert.deepStrictEqual(writesC, [30, 31]);

  // Case E: nested settle() rollback & success propagation
  const scE = createScope();
  const e1 = atom(1, { scope: scE });
  const e2 = atom(10, { scope: scE });
  const writesE: unknown[] = [];
  const unsubE = attachInspector(scE, {
    onWrite: (ev) => writesE.push([ev.prevValue, ev.nextValue]),
  });

  const outerFail = createOptimisticLayer(scE);
  const innerOk = createOptimisticLayer(scE);
  outerFail.update(e1, (v) => v + 1);
  innerOk.update(e2, (v) => v + 1);

  assert.throws(() => {
    outerFail.settle(() => {
      e1.set(2);
      innerOk.settle(() => {
        e2.set(11);
      });
      throw new Error('outer-boom');
    });
  }, /outer-boom/);

  assert.strictEqual(e1.get(), 1);
  assert.strictEqual(e2.get(), 10); // inner settle write was captured & rolled back by outer!
  assert.deepStrictEqual(writesE, []);

  const outerOk = createOptimisticLayer(scE);
  const innerOk2 = createOptimisticLayer(scE);
  outerOk.update(e1, (v) => v + 1);
  innerOk2.update(e2, (v) => v + 1);
  outerOk.settle(() => {
    e1.set(2);
    innerOk2.settle(() => {
      e2.set(11);
    });
  });
  assert.strictEqual(e1.get(), 2);
  assert.strictEqual(e2.get(), 11);
  assert.deepStrictEqual(writesE, [
    [1, 2],
    [10, 11],
  ]);

  unsubE();
  assert.strictEqual((scE as ScopeImpl)._inst, undefined);
}

async function testP0ProtocolRegressions(): Promise<void> {
  // 1) fromExternalSource signal rejects runtime writes
  {
    const sc = createScope();
    const ext = fromExternalSource(
      { getSnapshot: () => 1, subscribe: () => () => {} },
      { scope: sc },
    ) as unknown as { set(v: number): void; setValue(v: number): void };
    assert.throws(() => ext.set(2), TypeError);
    assert.throws(() => ext.setValue(2), TypeError);
  }

  // 2) createSyncBridge cleans up instrumentation if adapter.subscribe throws
  {
    const sc = createScope();
    assert.throws(() => {
      createSyncBridge(sc, {
        push: () => {},
        subscribe: () => {
          throw new Error('sub-init-boom');
        },
      });
    }, /sub-init-boom/);
    assert.strictEqual((sc as ScopeImpl)._inst, undefined);
  }

  // 3) hydrate() does NOT echo through SyncBridge, txId loopback echo is deduped,
  //    async push rejection routes to onPushError (no unhandled rejection),
  //    and attachInspector observes ObjectStore & DeepStore writes.
  {
    const sc = createScope();
    const a = hydratable('a', 1, { scope: sc });
    const obj = hydratable(createObjectStore(sc, { n: 1 }), 'obj');
    const deep = hydratable(createDeepStore(sc, { nested: { k: 'x' } }), 'deep');

    const pushed: StatePatch[][] = [];
    const pushErrors: unknown[] = [];
    let remoteCb: ((patches: readonly StatePatch[]) => void) | undefined;
    let failPush = false;

    const bridge = createSyncBridge(
      sc,
      {
        push(patches) {
          pushed.push([...patches]);
          if (failPush) return Promise.reject(new Error('push-net-fail'));
          return undefined;
        },
        subscribe(cb) {
          remoteCb = cb;
          return () => {
            remoteCb = undefined;
          };
        },
      },
      {
        onPushError: (err) => pushErrors.push(err),
      },
    );

    const inspectorKeys: (string | undefined)[] = [];
    const stopInsp = attachInspector(sc, {
      onWrite: (ev) => inspectorKeys.push(ev.key),
    });

    // hydrate() must NOT push local patches through SyncBridge
    hydrate(sc, { a: 5, obj: { n: 2 } });
    assert.strictEqual(a.get(), 5);
    assert.strictEqual(obj.get().n, 2);
    assert.strictEqual(pushed.length, 0);

    // attachInspector observes ObjectStore & DeepStore writes
    obj.setKey('n', 3);
    deep.setKey('nested', { k: 'y' });
    assert.ok(inspectorKeys.includes('obj'));
    assert.ok(inspectorKeys.includes('deep'));

    // Loopback echo with same txId is ignored even after local overwrite
    const lastBatch = pushed[pushed.length - 1]!;
    const echoedTxId = lastBatch[0]!.txId;
    a.set(10);
    const aTxId = pushed[pushed.length - 1]![0]!.txId;
    a.set(20);
    remoteCb!([{ key: 'a', value: 10, origin: 'remote', txId: aTxId }]);
    assert.strictEqual(a.get(), 20);
    assert.ok(echoedTxId.length > 0);

    // Async push rejection routed to onPushError cleanly
    failPush = true;
    a.set(30);
    await new Promise((r) => setTimeout(r, 0));
    assert.strictEqual(pushErrors.length, 1);
    assert.match(String(pushErrors[0]), /push-net-fail/);

    stopInsp();
    bridge.dispose();
  }
}

const wasmState = (value: number): string =>
  JSON.stringify([{ key: 'count', value, origin: 'remote', txId: 's' + value }]);
const wasmRow = (score: number): string =>
  JSON.stringify([
    {
      collection: 'rows',
      op: 'upsert',
      item: { id: 1, score },
      origin: 'remote',
      txId: 'c' + score,
    },
  ]);

function testDirectWasmDelivery(): void {
  const scope = createScope();
  let sink: ((json: string, collection: boolean) => void) | undefined;
  let drains = 0;
  let writes = 0;
  let disconnects = 0;
  const errors: unknown[] = [];
  const backlog = ['[' + wasmRow(1) + ',' + wasmRow(2) + ']'];
  const peer: WasmWirePeer = {
    snapshot: () => '{"count":10}',
    applyPatches: () => {
      writes++;
    },
    takePatchBatch: () => {
      drains++;
      return undefined;
    },
    takeAllCollectionPatchBatches: () => {
      drains++;
      return backlog.shift();
    },
    setNotify: () => assert.fail('legacy callback registered on direct peer'),
    setBatchSink: (cb, collections) => {
      assert.equal(collections, !!cb);
      sink = cb;
    },
    disconnect: () => {
      disconnects++;
    },
  };
  const rows = createQueryCollection<{ id: number; score: number }, number>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => b.score - a.score,
  });
  const connection = connectWasm(scope, peer, {
    collections: { rows },
    onPullError: (e) => errors.push(e),
  });
  const count = hydratable('count', 0, { scope });
  assert.equal(count.get(), 10);
  assert.equal(rows.get(1)?.score, 2);
  const startup = drains;
  const seen: number[] = [];
  count.subscribe((value) => {
    seen.push(value);
    if (value === 20) {
      sink!(wasmRow(3), true);
      sink!(wasmState(30), false);
      assert.equal(rows.get(1)?.score, 2);
    }
    if (value === 30) assert.equal(rows.get(1)?.score, 3);
  });
  assert.ok(sink);
  sink(wasmState(20), false);
  assert.deepEqual(seen, [20, 30]);
  sink('[{}]', false);
  sink('invalid', true);
  assert.equal(errors.length, 2);
  sink(wasmState(40), false);
  assert.equal(count.get(), 40);
  count.set(41);
  assert.equal(writes, 1);
  assert.equal(drains, startup);
  const stale = sink;
  connection.dispose();
  connection.dispose();
  stale(wasmState(50), false);
  connection.pull();
  assert.equal(drains, startup);
  assert.equal(count.get(), 41);
  assert.equal(sink, undefined);
  assert.equal(disconnects, 1);
  disposeScope(scope);
}

function testConnectWasmPushBatchesAndCollections(): void {
  const sc = createScope();
  const stateQueue: string[] = [
    JSON.stringify([{ key: 'count', value: 1, origin: 'remote', txId: 'pre_1' }]),
  ];
  const colQueue: string[] = [];
  const appliedState: string[] = [];
  const appliedCollections: string[] = [];
  let notifyCb: (() => void) | undefined;
  let disconnected = false;

  const peer: WasmWirePeer = {
    snapshot: () => JSON.stringify({ count: 10 }),
    applyPatches: (json) => {
      appliedState.push(json);
    },
    takePatchBatch: () => stateQueue.shift(),
    takeAllPatchBatches: () => {
      if (stateQueue.length === 0) return undefined;
      const out = `[${stateQueue.join(',')}]`;
      stateQueue.length = 0;
      return out;
    },
    setNotify: (cb) => {
      notifyCb = cb;
    },
    applyCollectionPatches: (json) => {
      appliedCollections.push(json);
    },
    takeAllCollectionPatchBatches: () => {
      if (colQueue.length === 0) return undefined;
      const out = `[${colQueue.join(',')}]`;
      colQueue.length = 0;
      return out;
    },
    disconnect: () => {
      disconnected = true;
    },
  };

  interface Row {
    id: number;
    score: number;
  }
  const rows = createQueryCollection<Row, number>({
    scope: sc,
    getId: (r) => r.id,
    compare: (a, b) => b.score - a.score,
  });

  const conn = connectWasm(sc, peer, { collections: { rows } });
  // Pre-snapshot queue drained via takeAllPatchBatches()
  assert.strictEqual(stateQueue.length, 0);
  assert.ok(notifyCb !== undefined);

  const count = hydratable('count', 0, { scope: sc });
  assert.strictEqual(count.get(), 10);

  // Re-entrant push notification fired while draining an earlier batch must not be lost
  const seen: number[] = [];
  let injectedMidPull = false;
  count.subscribe((v) => {
    seen.push(v);
    if (v === 20 && !injectedMidPull) {
      injectedMidPull = true;
      stateQueue.push(
        JSON.stringify([{ key: 'count', value: 30, origin: 'remote', txId: 'reentrant_3' }]),
      );
      notifyCb?.();
    }
  });
  stateQueue.push(
    JSON.stringify([{ key: 'count', value: 20, origin: 'remote', txId: 'batch_1' }]),
    JSON.stringify([{ key: 'count', value: 25, origin: 'remote', txId: 'batch_2' }]),
  );
  notifyCb();
  assert.deepStrictEqual(seen, [20, 25, 30]);
  assert.strictEqual(count.get(), 30);

  // Collection incremental sync (remote -> local via push notify, and local -> remote)
  colQueue.push(
    JSON.stringify([
      {
        collection: 'rows',
        op: 'upsert',
        item: { id: 1, score: 50 },
        origin: 'remote',
        txId: 'col_r1',
      },
    ]),
  );
  notifyCb();
  assert.strictEqual(rows.get(1)?.score, 50);

  rows.upsert({ id: 2, score: 90 });
  assert.strictEqual(appliedCollections.length, 1);
  assert.ok(appliedCollections[0]!.includes('"collection":"rows"'));

  conn.dispose();
  assert.strictEqual(notifyCb, undefined);
  assert.strictEqual(disconnected, true);
  disposeScope(sc);
}

/** JSON has no undefined, so a field that holds it is an absent one: nothing to delete again. */
function testFieldDeltasOfUndefinedFields(): void {
  for (const whole of [false, true]) {
    const scope = createScope();
    const store = createObjectStore<Record<string, number | undefined>>(scope, { a: 1, b: 0 });
    hydratable(store, 's');
    const pushed: StatePatch[] = [];
    let receive!: (patches: readonly StatePatch[]) => void;
    createSyncBridge(
      scope,
      { push: (p) => void pushed.push(...p), subscribe: (cb) => ((receive = cb), () => {}) },
      { fieldDeltas: true },
    );
    store.setKey('a', undefined);
    assert.deepEqual(pushed.splice(0)[0]!.deletes, ['a']);
    batch(() => {
      if (whole) store.set((s) => ({ ...s, b: 1 }));
      else store.setKey('b', 1);
      receive([{ key: 's', op: 'fields', fields: { a: 5 }, origin: 'remote', txId: 'r' }]);
    }, scope);
    assert.deepEqual(store.get(), { a: 5, b: 1 });
    assert.equal(pushed.length, 1);
    assert.deepEqual(pushed[0]!.fields, { b: 1 });
    assert.equal(pushed[0]!.deletes, undefined, 'the remote value of a must not be deleted');
  }
}

export async function test17ProtocolAndInstrumentation(): Promise<void> {
  testFromExternalSource();
  testCreateSyncBridge();
  testFieldDeltasOfUndefinedFields();
  testConnectWasmPushBatchesAndCollections();
  testDirectWasmDelivery();
  const inspected = createScope();
  const stop = attachInspector(inspected, {
    onOptimisticLayer: ({ phase }) => {
      if (phase === 'revert') throw new Error('rollback observer failed');
    },
  });
  await assert.rejects(
    runOptimistic(inspected, () => Promise.reject(new Error('request failed'))),
    /rollback observer failed/,
  );
  stop();
  testKeyReplacementAndInstrumentationDisposal();
  testAttachInspectorAndErrorSources();
  testSettleInstrumentationPreservation();
  await testP0ProtocolRegressions();
  await testBrowserSyncAdapters();
}
