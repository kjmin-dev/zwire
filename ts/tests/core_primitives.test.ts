import { testDevtoolsPanel } from './devtools_panel.test.ts';
import assert from 'node:assert/strict';
import {
  NotReady,
  catchError,
  createChildScope,
  createRoot,
  createScope,
  effect,
  getOwner,
  isNotReady,
  onCleanup,
  runWithOwner,
  scoped,
  shallowEqual,
  watch,
  atom,
  computed,
  flush,
  subscribe,
  disposeScope,
} from '../packages/core/src/index.ts';
import { attachDevtools, createInspectableScope } from '../packages/core/src/devtools/index.ts';
import {
  createAggregate,
  createGroupBy,
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import { focus, lens } from '../packages/core/src/optics/index.ts';
import {
  attachInspector,
  createSyncBridge,
  dehydrate,
  hydratable,
  hydrate,
  type StatePatch,
} from '../packages/core/src/protocol/index.ts';
import { createLocalStorageAdapter } from '../packages/core/src/protocol/transports/persistence.ts';
import {
  isPending,
  resolve as resolveAsync,
  resource,
} from '../packages/core/src/resource/index.ts';
import {
  createDeepStore,
  createObjectStore,
  createProjection,
  createSelector,
  reconcile,
} from '../packages/core/src/store/index.ts';
import { createDraft, createOptimisticLayer } from '../packages/core/src/tx/index.ts';

function testHierarchyAndPeek(): void {
  const parent = createScope();
  const child = createChildScope(parent);
  const grandchild = createChildScope(child);
  const early = createChildScope(parent);
  const outside = atom(1, { scope: parent });
  const watched: number[] = [];
  subscribe(outside, (value) => watched.push(value), early);
  outside.set(2);
  disposeScope(early);
  outside.set(3);
  assert.deepEqual(watched, [2]);

  const a = atom(1, { scope: child });
  const d = computed(() => a.get() * 2, { scope: child });
  const s = createObjectStore({ n: 1 }, child);
  const deep = createDeepStore({ n: 2 }, child);
  const tick = atom(0, { scope: child });
  const seen: number[] = [];
  effect(
    () => {
      seen.push(tick.get() + a.peek() + d.peek() + s.peek().n + deep.peek().n);
    },
    { scope: child },
  );
  a.set(5);
  s.setKey('n', 3);
  deep.setKey('n', 4);
  assert.deepEqual(seen, [6]);
  tick.set(1);
  assert.deepEqual(seen, [6, 23]);
  disposeScope(parent);
  assert.equal(child.disposed && grandchild.disposed, true);
  assert.throws(() => createChildScope(parent), /disposed/);
  tick.set(2);
  assert.deepEqual(seen, [6, 23]);

  const ssr = createScope({ mode: 'ssr' });
  assert.equal(createChildScope(ssr).mode, 'ssr');
  disposeScope(ssr);
}

function testLensAndGraph(): void {
  const scope = createInspectableScope();
  const source = atom({ nested: { n: 1 }, other: true }, { label: 'source', scope: scope });
  const nested = lens(source, {
    get: (root) => root.nested,
    set: (root, value) => ({ ...root, nested: value }),
  });
  const n = lens(nested, { get: (v) => v.n, set: (v, next) => ({ ...v, n: next }) });
  const plus = computed(() => n.get() + 1, { label: 'next', scope: scope });
  const stop = plus.subscribe(() => {});
  const snapshot = scope.inspectGraph();
  const raw = snapshot.find((v) => v.label === 'source')!;
  const derived = snapshot.find((v) => v.label === 'next')!;
  assert.equal(raw.kind, 'atom');
  assert.equal(derived.kind, 'computed');
  assert.equal(derived.dependencies.length, 1);
  assert.deepEqual(snapshot.find((v) => v.id === derived.dependencies[0])?.subscribers, [
    derived.id,
  ]);
  assert.equal(snapshot.find((v) => v.id === derived.subscribers[0])?.kind, 'subscription');

  const detachInspector = attachInspector(scope, { onWrite: () => {} });
  const operations: StatePatch[] = [];
  const bridge = createSyncBridge(scope, {
    push(patches) {
      operations.push(...patches);
    },
    subscribe() {
      return () => {};
    },
  });
  hydratable(n, 'n', { scope });
  const overlay = createOptimisticLayer(scope);
  overlay.update(n, (value) => value + 7);
  assert.equal(plus.get(), 9);
  assert.equal(scope.inspectGraph().find((v) => v.id === raw.id)?.optimisticLayers.length, 1);
  assert.deepEqual(dehydrate(scope), { n: 1 });
  hydrate(scope, { n: 2 });
  assert.deepEqual(source.get(), { nested: { n: 9 }, other: true });
  const draft = createDraft(scope, { base: 'committed' });
  draft.set(n, (value) => value + 10);
  assert.equal(draft.get(n), 12);
  draft.commit({ verifyReads: true });
  assert.equal(n.peek(), 19);
  overlay.revert();
  assert.equal(n.peek(), 12);
  assert.equal(operations.at(-1)?.key, 'n');
  assert.equal(operations.at(-1)?.value, 12);
  bridge.dispose();
  detachInspector();
  atom(0, { label: 'after detach', scope: scope });
  assert.ok(scope.inspectGraph().some((node) => node.label === 'after detach'));
  assert.equal(scope.inspectGraph().find((v) => v.id === raw.id)?.optimisticLayers.length, 0);
  stop();
  assert.equal(
    scope.inspectGraph().some((v) => v.kind === 'subscription'),
    false,
  );
  disposeScope(scope);
  const late: unknown[] = [];
  attachInspector(scope, { onWrite: (event) => late.push(event) });
  source.set({ nested: { n: 0 }, other: false });
  assert.deepEqual(late, []);
  assert.deepEqual(scope.inspectGraph(), []);
}

async function testResource(): Promise<void> {
  const scope = createScope();
  const key = atom('first', { scope: scope });
  const ignored = atom(0, { scope: scope });
  const requests: {
    key: string;
    signal: AbortSignal;
    resolve: (value: string) => void;
    reject: (error: Error) => void;
  }[] = [];
  const user = resource(
    (signal) => {
      ignored.peek();
      signal.addEventListener('abort', () => {
        ignored.get();
      });
      const id = key.get();
      return new Promise<string>((resolve, reject) => {
        requests.push({ key: id, signal, resolve, reject });
      });
    },
    { scope },
  );
  const initial = user.state.peek();
  assert.ok(initial.status === 'pending');
  assert.throws(
    () => user.read(),
    (e) => e === initial.promise,
  );
  ignored.set(1);
  assert.equal(requests.length, 1);
  key.set('second');
  assert.equal(requests[0]!.signal.aborted, true);
  ignored.set(2);
  assert.equal(requests.length, 2);
  await initial.promise;
  const second = user.state.peek();
  assert.ok(second.status === 'pending');
  requests[0]!.resolve('obsolete');
  requests[1]!.resolve('current');
  await second.promise;
  assert.equal(user.read(), 'current');
  key.set('third');
  assert.deepEqual(user.state.get(), { status: 'refreshing', value: 'current' });
  assert.equal(user.read(), 'current');
  const failure = Error('failed');
  requests[2]!.reject(failure);
  await Promise.resolve();
  assert.deepEqual(user.state.get(), { status: 'error', error: failure, value: 'current' });
  assert.throws(
    () => user.read(),
    (e) => e === failure,
  );
  key.set('fourth');
  assert.equal(user.read(), 'current');
  disposeScope(scope);
  assert.equal(requests[3]!.signal.aborted, true);
  requests[3]!.resolve('disposed');
  await Promise.resolve();
  assert.deepEqual(user.state.get(), { status: 'disposed' });
  assert.throws(() => user.read(), /disposed/);

  const ssr = createScope({ mode: 'ssr' });
  const count = atom(1, { scope: ssr });
  const once = resource(() => Promise.resolve(count.get()), { scope: ssr });
  const waiting = once.state.peek();
  assert.ok(waiting.status === 'pending');
  await waiting.promise;
  count.set(2);
  assert.equal(once.read(), 1);
  once.refetch();
  await Promise.resolve();
  assert.equal(once.read(), 2);
  once.dispose();
  disposeScope(ssr);

  // initialValue (defined & undefined), refetch(), and mutate()
  const sc2 = createScope();
  const tag = atom('v1', { scope: sc2 });
  const pending: {
    tag: string;
    signal: AbortSignal;
    resolve: (value: string) => void;
    reject: (error: Error) => void;
  }[] = [];
  const seeded = resource(
    (signal) => {
      const t = tag.get();
      return new Promise<string>((resolve, reject) => {
        pending.push({ tag: t, signal, resolve, reject });
      });
    },
    { scope: sc2, initialValue: 'hydrated' },
  );
  // Starts in 'refreshing' without Suspense throw
  assert.deepEqual(seeded.state.peek(), { status: 'refreshing', value: 'hydrated' });
  assert.equal(seeded.read(), 'hydrated');
  assert.equal(pending.length, 1);

  // mutate() aborts in-flight request and immediately updates to 'ready'
  seeded.mutate((prev) => `${prev}:local`);
  assert.equal(pending[0]!.signal.aborted, true);
  assert.deepEqual(seeded.state.peek(), { status: 'ready', value: 'hydrated:local' });
  assert.equal(seeded.read(), 'hydrated:local');

  // refetch() starts a fresh load preserving mutated previous value and reactive deps
  seeded.refetch();
  assert.equal(pending.length, 2);
  assert.deepEqual(seeded.state.peek(), { status: 'refreshing', value: 'hydrated:local' });
  pending[1]!.reject(new Error('boom'));
  await Promise.resolve();
  assert.equal(seeded.state.peek().status, 'error');

  // refetch() recovers from error state
  seeded.refetch();
  assert.equal(pending.length, 3);
  pending[2]!.resolve('recovered');
  await Promise.resolve();
  assert.deepEqual(seeded.state.peek(), { status: 'ready', value: 'recovered' });

  // Reactive dependency still tracked after refetch
  tag.set('v2');
  assert.equal(pending.length, 4);
  assert.equal(pending[3]!.tag, 'v2');
  seeded.mutate('direct');
  assert.equal(pending[3]!.signal.aborted, true);
  assert.equal(seeded.read(), 'direct');

  // Post-dispose refetch & mutate are safe no-ops
  seeded.dispose();
  seeded.refetch();
  seeded.mutate('ignored');
  assert.equal(pending.length, 4);
  assert.deepEqual(seeded.state.peek(), { status: 'disposed' });

  // initialValue: undefined is respected via `'initialValue' in options`
  const undefSeed = resource<string | undefined>(() => new Promise(() => {}), {
    scope: sc2,
    initialValue: undefined,
  });
  assert.deepEqual(undefSeed.state.peek(), { status: 'refreshing', value: undefined });
  assert.equal(undefSeed.read(), undefined);
  undefSeed.dispose();
  disposeScope(sc2);
}

function testShallowEqual(): void {
  // Primitives, NaN, -0/+0
  assert.equal(shallowEqual(1, 1), true);
  assert.equal(shallowEqual(1, 2), false);
  assert.equal(shallowEqual(NaN, NaN), true);
  assert.equal(shallowEqual(-0, 0), false);
  assert.equal(shallowEqual(null, null), true);
  assert.equal(shallowEqual(null, {}), false);
  assert.equal(shallowEqual(undefined, {}), false);

  // Date
  assert.equal(shallowEqual(new Date(1000), new Date(1000)), true);
  assert.equal(shallowEqual(new Date(1000), new Date(2000)), false);
  assert.equal(shallowEqual(new Date(NaN), new Date(NaN)), true);

  // RegExp
  assert.equal(shallowEqual(/abc/gi, /abc/gi), true);
  assert.equal(shallowEqual(/abc/g, /abc/i), false);

  // Map
  assert.equal(
    shallowEqual(
      new Map([
        ['a', 1],
        ['b', 2],
      ]),
      new Map([
        ['a', 1],
        ['b', 2],
      ]),
    ),
    true,
  );
  assert.equal(shallowEqual(new Map([['a', 1]]), new Map([['a', 2]])), false);
  assert.equal(shallowEqual(new Map([['a', undefined]]), new Map([['b', undefined]])), false);
  assert.equal(shallowEqual(new Map([['a', 1]]), new Map()), false);

  // Set
  assert.equal(shallowEqual(new Set([1, 2]), new Set([2, 1])), true);
  assert.equal(shallowEqual(new Set([1, 2]), new Set([1, 3])), false);
  assert.equal(shallowEqual(new Set([1]), new Set([1, 2])), false);

  // Prototype mismatch
  const nullProto = Object.create(null) as Record<string, number>;
  nullProto.a = 1;
  assert.equal(shallowEqual(nullProto, { a: 1 }), false);
  class Box {
    x: number;
    constructor(x: number) {
      this.x = x;
    }
  }
  assert.equal(shallowEqual(new Box(1), { x: 1 }), false);
  assert.equal(shallowEqual(new Box(1), new Box(1)), true);

  // Plain objects & symbol keys
  assert.equal(shallowEqual({ a: 1, b: 2 }, { a: 1, b: 2 }), true);
  assert.equal(shallowEqual({ a: 1 }, { a: 1, b: 2 }), false);
  const sym = Symbol('k');
  const hidden = Symbol('h');
  assert.equal(shallowEqual({ a: 1, [sym]: 2 }, { a: 1, [sym]: 2 }), true);
  assert.equal(shallowEqual({ a: 1, [sym]: 2 }, { a: 1, [sym]: 3 }), false);
  assert.equal(shallowEqual({ a: 1, [sym]: 2 }, { a: 1 }), false);
  const o1 = { a: 1 };
  const o2 = { a: 1 };
  Object.defineProperty(o1, hidden, { value: 1, enumerable: false });
  Object.defineProperty(o2, hidden, { value: 2, enumerable: false });
  assert.equal(shallowEqual(o1, o2), true);

  // .equals() protocol
  const v1 = { id: 1, equals: (o: { id: number }) => o.id === 1 };
  const v2 = { id: 1, equals: (o: { id: number }) => o.id === 1 };
  const v3 = { id: 2, equals: (o: { id: number }) => o.id === 2 };
  assert.equal(shallowEqual(v1, v2), true);
  assert.equal(shallowEqual(v1, v3), false);
}

function testCreateSelector(): void {
  const scope = createScope();
  let sourceWatched = 0;
  let sourceUnwatched = 0;
  const selected = atom<number>(0, {
    onWatched: () => {
      sourceWatched++;
    },
    onUnwatched: () => {
      sourceUnwatched++;
    },
    scope: scope,
  });
  const isSelected = createSelector(selected, scope);
  assert.equal(sourceWatched, 0);

  // Untracked read works without subscribing to source
  assert.equal(isSelected(0).get(), true);
  assert.equal(isSelected(1).get(), false);
  assert.equal(sourceWatched, 0);

  // Watch 50 keys; only old and new key should notify on change
  const counts = Array.from({ length: 50 }, () => 0);
  const unsubs = counts.map((_, idx) =>
    isSelected(idx).subscribe(() => {
      counts[idx]!++;
    }),
  );
  assert.equal(sourceWatched, 1);
  assert.strictEqual(isSelected(0), isSelected(0));

  selected.set(7);
  assert.equal(counts[0], 1);
  assert.equal(counts[7], 1);
  for (let i = 0; i < 50; i++) {
    if (i !== 0 && i !== 7) assert.equal(counts[i], 0);
  }
  assert.equal(isSelected(0).peek(), false);
  assert.equal(isSelected(7).peek(), true);

  // Unwatching all keys prunes map and unsubscribes from source
  for (const stop of unsubs) stop();
  assert.equal(sourceUnwatched, 1);

  // Source changes while unwatched; re-watching picks up latest value
  const key7 = isSelected(7);
  selected.set(12);
  const seen: boolean[] = [];
  const stopRewatch = effect(
    () => {
      seen.push(key7.get());
    },
    { scope: scope },
  );
  assert.deepEqual(seen, [false]);
  selected.set(7);
  assert.deepEqual(seen, [false, true]);
  stopRewatch();
  assert.equal(sourceUnwatched, 2);

  // Overload createSelector(scope, source)
  const isSelected2 = createSelector(scope, selected);
  assert.equal(isSelected2(7).get(), true);
  disposeScope(scope);
}

function testFocusTrieAndSetValue(): void {
  const scope = createScope();
  const root = atom<{ a: { b: number }; arr: number[]; '0': string }>(
    {
      a: { b: 1 },
      arr: [10, 20],
      '0': 'str-key',
    },
    { scope: scope },
  );
  const ab1 = focus(root, 'a', 'b');
  const ab2 = focus(root, 'a', 'b');
  assert.strictEqual(ab1, ab2);

  // String '0' vs number 0 are distinct in trie
  const strKey = focus(root, '0');
  const numKey = focus(root, 'arr', 0);
  assert.notStrictEqual(strKey, numKey);
  assert.equal(strKey.get(), 'str-key');
  assert.equal(numKey.get(), 10);

  // Zero-closure setValue fast path
  ab1.setValue(42);
  assert.equal(root.get().a.b, 42);
  assert.equal(ab1.get(), 42);

  // Fallback path during draft and optimistic layer
  const draft = createDraft(scope);
  draft.set(ab1, 99);
  assert.equal(draft.get(ab1), 99);
  draft.commit();
  assert.equal(root.get().a.b, 99);

  const layer = createOptimisticLayer(scope);
  layer.update(ab1, (v) => v + 1);
  assert.equal(ab1.get(), 100);
  ab1.setValue(50);
  assert.equal(ab1.get(), 51);
  layer.revert();
  assert.equal(ab1.get(), 50);

  // Pruning when cache exceeds 256 unwatched paths
  const wide = atom<Record<string, number>>({}, { scope: scope });
  for (let i = 0; i < 270; i++) {
    focus(wide, `k${i}`);
  }
  const f = focus(wide, 'k269');
  f.setValue(7);
  assert.equal(wide.get().k269, 7);
  disposeScope(scope);
}

async function testSplitEffectWatchAndScheduler(): Promise<void> {
  // 1. Split effect: pure tracked compute with equality cutoff -> untracked apply + cleanup
  const scope = createScope();
  const count = atom(1, { scope: scope });
  const side = atom(100, { scope: scope });
  let computeRuns = 0;
  const applyLog: [number, number | undefined, number][] = [];
  const cleanLog: number[] = [];

  const stopSplit = effect<number>(
    (prev) => {
      computeRuns++;
      return prev === undefined ? count.get() & 1 : count.get() & 1;
    },
    (val, prev) => {
      // Reading `side.get()` inside apply must be untracked
      applyLog.push([val, prev, side.get()]);
      return () => {
        cleanLog.push(val);
      };
    },
    { scope: scope },
  );
  assert.equal(computeRuns, 1);
  assert.deepEqual(applyLog, [[1, undefined, 100]]);
  assert.deepEqual(cleanLog, []);

  // Untracked read in apply does not re-trigger compute or apply
  side.set(200);
  assert.equal(computeRuns, 1);
  assert.equal(applyLog.length, 1);

  // Same parity -> early cutoff skips apply & preserves previous cleanup
  count.set(3);
  assert.equal(computeRuns, 2);
  assert.equal(applyLog.length, 1);
  assert.deepEqual(cleanLog, []);

  // Parity flips -> runs previous cleanup, then apply with (0, 1)
  count.set(4);
  assert.equal(computeRuns, 3);
  assert.deepEqual(cleanLog, [1]);
  assert.deepEqual(applyLog, [
    [1, undefined, 100],
    [0, 1, 200],
  ]);

  stopSplit();
  assert.deepEqual(cleanLog, [1, 0]);
  count.set(5);
  assert.equal(computeRuns, 3);

  // Split effect custom equals + standalone effect overload
  const obj = atom({ id: 1, label: 'a' }, { scope: scope });
  const ids: number[] = [];
  const stopStandalone = effect(
    () => ({ id: obj.get().id, label: obj.get().label }),
    (v) => {
      ids.push(v.id);
    },
    { equals: (a, b) => a.id === b.id, scope },
  );
  assert.deepEqual(ids, [1]);
  obj.set({ id: 1, label: 'b' });
  assert.deepEqual(ids, [1]);
  obj.set({ id: 2, label: 'c' });
  assert.deepEqual(ids, [1, 2]);
  stopStandalone();

  // 2. watch(): lazy by default, immediate option, equals option, onCleanup
  const val = atom(10, { scope: scope });
  const watchLog: [number, number | undefined][] = [];
  const watchCleans: number[] = [];
  const stopW1 = watch(
    val,
    (next, prev, onClean) => {
      watchLog.push([next, prev]);
      onClean(() => watchCleans.push(next));
    },
    { scope: scope },
  );
  assert.deepEqual(watchLog, []);
  val.set(20);
  assert.deepEqual(watchLog, [[20, 10]]);
  val.set(30);
  assert.deepEqual(watchLog, [
    [20, 10],
    [30, 20],
  ]);
  assert.deepEqual(watchCleans, [20]);
  stopW1();
  assert.deepEqual(watchCleans, [20, 30]);

  const immLog: [number, number | undefined][] = [];
  const stopW2 = watch(
    val,
    (next, prev) => {
      immLog.push([next, prev]);
    },
    { immediate: true, equals: (a, b) => Math.abs(a - b) < 5, scope },
  );
  assert.deepEqual(immLog, [[30, undefined]]);
  val.set(32); // within tolerance -> suppressed
  assert.deepEqual(immLog, [[30, undefined]]);
  val.set(40);
  assert.deepEqual(immLog, [
    [30, undefined],
    [40, 30],
  ]);
  stopW2();
  disposeScope(scope);

  // 3. scheduler: 'microtask' + scope.flush() + custom scheduler
  const microScope = createScope({ scheduler: 'microtask' });
  const ma = atom(0, { scope: microScope });
  const mSeen: number[] = [];
  subscribe(ma, (v) => mSeen.push(v), microScope);

  ma.set(1);
  ma.set(2);
  assert.deepEqual(mSeen, []); // deferred
  await Promise.resolve();
  assert.deepEqual(mSeen, [2]); // coalesced in microtask

  // Explicit flush() drains immediately; subsequent microtask is a no-op
  ma.set(3);
  assert.deepEqual(mSeen, [2]);
  flush(microScope);
  assert.deepEqual(mSeen, [2, 3]);
  await Promise.resolve();
  assert.deepEqual(mSeen, [2, 3]);
  disposeScope(microScope);

  // Custom scheduler
  const pendingFlushes: (() => void)[] = [];
  const customScope = createScope({
    scheduler: (runFlush) => {
      pendingFlushes.push(runFlush);
    },
  });
  const ca = atom('init', { scope: customScope });
  const cSeen: string[] = [];
  subscribe(ca, (v) => cSeen.push(v), customScope);
  ca.set('a');
  ca.set('b');
  assert.equal(pendingFlushes.length, 1);
  assert.deepEqual(cSeen, []);
  pendingFlushes.shift()!();
  assert.deepEqual(cSeen, ['b']);
  disposeScope(customScope);
}

function testOwnershipTree(): void {
  const scope = createScope();
  const events: string[] = [];
  const outer = atom(1, { scope: scope });
  const inner = atom(10, { scope: scope });

  // onCleanup outside any owner is a safe no-op
  onCleanup(() => events.push('should-not-run'), scope);
  assert.equal(getOwner(scope), undefined);

  let capturedOwner: ReturnType<typeof getOwner>;
  const rootRet = createRoot((dispose) => {
    capturedOwner = getOwner();
    assert.ok(capturedOwner !== undefined);
    assert.equal(capturedOwner.scope, scope);
    assert.equal(capturedOwner.disposed, false);

    onCleanup(() => events.push('root-1'));
    onCleanup(() => events.push('root-2'));

    effect(
      () => {
        const o = outer.get();
        onCleanup(() => events.push(`outer-${o}`));
        effect(
          () => {
            const i = inner.get();
            onCleanup(() => events.push(`inner-${o}-${i}`));
          },
          { scope: scope },
        );
      },
      { scope: scope },
    );

    return { dispose };
  }, scope);

  assert.equal(events.length, 0);

  // Re-running outer effect disposes nested inner effect first (bottom-up), then outer cleanup
  outer.set(2);
  assert.deepEqual(events, ['inner-1-10', 'outer-1']);

  // runWithOwner attaches cleanup to captured root owner
  runWithOwner(capturedOwner, () => {
    onCleanup(() => {
      events.push('late-attached');
    });
  });

  // Disposing root cascades bottom-up: inner -> outer -> root cleanups LIFO
  events.length = 0;
  rootRet.dispose();
  assert.equal(capturedOwner!.disposed, true);
  assert.deepEqual(events, ['inner-2-10', 'outer-2', 'late-attached', 'root-2', 'root-1']);

  // Effects are dead after root disposal
  outer.set(3);
  inner.set(20);
  assert.deepEqual(events, ['inner-2-10', 'outer-2', 'late-attached', 'root-2', 'root-1']);

  // catchError handles both sync and reactive errors
  const caught: string[] = [];
  const syncRes = catchError(
    () => {
      throw new Error('sync-err');
    },
    (err) => caught.push((err as Error).message),
    scope,
  );
  assert.equal(syncRes, undefined);
  assert.deepEqual(caught, ['sync-err']);

  const trigger = atom(0, { scope: scope });
  createRoot((dispose) => {
    catchError(
      () => {
        effect(
          () => {
            if (trigger.get() === 1) throw new Error('reactive-err');
          },
          { scope: scope },
        );
      },
      (err) => caught.push((err as Error).message),
      scope,
    );
    trigger.set(1);
    dispose();
  }, scope);
  assert.deepEqual(caught, ['sync-err', 'reactive-err']);

  // createRoot(scope, fn) overload
  const val = createRoot(scope, (dispose) => {
    dispose();
    return 42;
  });
  assert.equal(val, 42);
  disposeScope(scope);
}

function testProjectionAndReconcile(): void {
  const scope = createScope();

  // 1. createProjection O(changed) per-key notifications
  const a = atom(1, { scope: scope });
  const b = atom(10, { scope: scope });
  const flag = atom(true, { scope: scope });
  const proj = createProjection<{ x: number; y: number; extra?: string }>(
    (draft) => {
      draft.x = a.get() * 2;
      draft.y = b.get();
      if (flag.get()) draft.extra = 'on';
      else delete draft.extra;
    },
    { x: 0, y: 0 },
    scope,
  );

  // Unwatched pull
  assert.deepEqual(proj.get(), { x: 2, y: 10, extra: 'on' });

  const xSeen: number[] = [];
  const ySeen: number[] = [];
  const extraSeen: (string | undefined)[] = [];
  const uX = proj.subscribeField(
    (s) => s.x,
    (v) => xSeen.push(v),
  );
  const uY = proj.subscribeField(
    (s) => s.y,
    (v) => ySeen.push(v),
  );
  const uExtra = proj.subscribeField(
    (s) => s.extra,
    (v) => extraSeen.push(v),
  );

  // Mutating `a` only notifies `x` subscriber, not `y` or `extra`
  a.set(5);
  assert.deepEqual(xSeen, [10]);
  assert.deepEqual(ySeen, []);
  assert.deepEqual(extraSeen, []);

  // Mutating `flag` deletes `extra` without notifying `x` or `y`
  flag.set(false);
  assert.deepEqual(xSeen, [10]);
  assert.deepEqual(ySeen, []);
  assert.deepEqual(extraSeen, [undefined]);
  assert.equal('extra' in proj.peek!(), false);

  uX();
  uY();
  uExtra();

  // 2. reconcile(): minimal diff + keyed array reconciliation
  const store = createObjectStore<{
    title: string;
    meta: { version: number; tag: string };
    items: { id: number; text: string; done: boolean }[];
    obsolete?: number;
  }>(
    {
      title: 'Tasks',
      meta: { version: 1, tag: 'v1' },
      items: [
        { id: 1, text: 'A', done: false },
        { id: 2, text: 'B', done: false },
      ],
      obsolete: 99,
    },
    scope,
  );

  let titleNotifies = 0;
  let metaNotifies = 0;
  let itemsNotifies = 0;
  const sT = store.subscribeField(
    (s) => s.title,
    () => titleNotifies++,
  );
  const sM = store.subscribeField(
    (s) => s.meta,
    () => metaNotifies++,
  );
  const sI = store.subscribeField(
    (s) => s.items,
    () => itemsNotifies++,
  );

  const origItem1 = store.peek().items[0]!;
  const origMeta = store.peek().meta;

  reconcile(
    store,
    {
      title: 'Tasks',
      meta: { version: 1, tag: 'v1' },
      items: [
        { id: 2, text: 'B', done: true },
        { id: 1, text: 'A', done: false },
      ],
    },
    { key: 'id' },
  );

  assert.equal(titleNotifies, 0);
  assert.equal(metaNotifies, 0);
  assert.strictEqual(store.peek().meta, origMeta); // unchanged nested object preserved
  assert.equal(itemsNotifies, 1);
  assert.strictEqual(store.peek().items[1], origItem1); // unchanged keyed item preserved by reference
  assert.equal(store.peek().items[0]!.done, true);
  assert.equal('obsolete' in store.peek(), false);

  // Reconciling with structurally identical fresh objects produces 0 notifications
  reconcile(
    store,
    {
      title: 'Tasks',
      meta: { version: 1, tag: 'v1' },
      items: [
        { id: 2, text: 'B', done: true },
        { id: 1, text: 'A', done: false },
      ],
    },
    { key: 'id' },
  );
  assert.equal(titleNotifies, 0);
  assert.equal(metaNotifies, 0);
  assert.equal(itemsNotifies, 1);

  sT();
  sM();
  sI();
  disposeScope(scope);
}

async function testAsyncErgonomics(): Promise<void> {
  // A lazy resource's state stays observable through a scope other than its own
  {
    const owner = createScope();
    const observer = createScope();
    let finish!: (value: number) => void;
    const lazy = resource(
      () =>
        new Promise<number>((res) => {
          finish = res;
        }),
      { scope: owner, lazy: true },
    );
    const statuses: string[] = [];
    const stop = subscribe(lazy.state, (st) => statuses.push(st.status), observer);
    assert.strictEqual(lazy.state.peek().status, 'pending');
    finish(1);
    await new Promise((res) => setTimeout(res, 0));
    assert.deepStrictEqual(statuses, ['ready']);
    lazy.refetch();
    assert.deepStrictEqual(statuses, ['ready', 'refreshing']);
    stop();
    disposeScope(owner);
    disposeScope(observer);
  }
  const scope = createScope();

  // 1. NotReady / isNotReady does NOT trigger onError
  const errors: unknown[] = [];
  const detach = attachInspector(scope, {
    onError: (err) => errors.push(err),
  });

  const ready = atom(false, { scope: scope });
  const data = computed(
    () => {
      if (!ready.get()) throw new NotReady();
      return 'loaded';
    },
    { scope: scope },
  );
  assert.throws(
    () => data.get(),
    (e) => isNotReady(e),
  );
  assert.equal(errors.length, 0); // NotReady must NOT pollute onError!
  assert.equal(isPending(data), true);

  ready.set(true);
  assert.equal(isPending(data), false);
  assert.equal(data.get(), 'loaded');

  // Real errors STILL trigger onError
  const failing = computed(
    () => {
      throw new Error('real-failure');
    },
    { scope: scope },
  );
  assert.throws(() => failing.get(), /real-failure/);
  assert.equal(errors.length, 1);
  detach();

  // 2. resolve() with reactive NotReady (no promise) and NotReady(promise)
  const gate = atom<string | undefined>(undefined, { scope: scope });
  const resolvedPromise = resolveAsync(() => {
    const v = gate.get();
    if (v === undefined) throw new NotReady();
    return v.toUpperCase();
  }, scope);
  gate.set('hello');
  assert.equal(await resolvedPromise, 'HELLO');

  // resolve() with NotReady(promise)
  let done = false;
  let wake!: () => void;
  const p = new Promise<void>((r) => {
    wake = () => {
      done = true;
      r();
    };
  });
  const pRes = resolveAsync(() => {
    if (!done) throw new NotReady(p);
    return 123;
  }, scope);
  wake();
  assert.equal(await pRes, 123);

  // resolve() rejects on real errors
  await assert.rejects(
    () =>
      resolveAsync(() => {
        throw new Error('resolve-boom');
      }, scope),
    /resolve-boom/,
  );

  // 3. Lazy resource defers load() until first read / state.get / state.subscribe / refetch
  let lazyLoads = 0;
  const lazy1 = resource(
    () => {
      lazyLoads++;
      return Promise.resolve('lazy-read');
    },
    { scope, lazy: true },
  );
  assert.equal(lazyLoads, 0);
  assert.equal(await resolveAsync(() => lazy1.read(), scope), 'lazy-read');
  assert.equal(lazyLoads, 1);

  let lazy2Loads = 0;
  const lazy2 = resource(
    () => {
      lazy2Loads++;
      return Promise.resolve('lazy-sub');
    },
    { scope, lazy: true },
  );
  assert.equal(lazy2Loads, 0);
  const stopLazy2 = lazy2.state.subscribe(() => {});
  assert.equal(lazy2Loads, 1);
  await Promise.resolve();
  assert.equal(lazy2.read(), 'lazy-sub');
  stopLazy2();

  let lazy3Loads = 0;
  const lazy3 = resource(
    () => {
      lazy3Loads++;
      return Promise.resolve('lazy-refetch');
    },
    { scope, lazy: true },
  );
  assert.equal(lazy3Loads, 0);
  lazy3.refetch();
  assert.equal(lazy3Loads, 1);
  await Promise.resolve();
  assert.equal(lazy3.read(), 'lazy-refetch');

  // 4. Resource 'pending' ordering hazard: reactive deps captured even when subscriber reacts synchronously
  const query = atom('q1', { scope: scope });
  const seenQueries: string[] = [];
  const resOrd = resource(
    () => {
      seenQueries.push(query.get());
      return new Promise<string>(() => {});
    },
    { scope, lazy: true },
  );
  let mutatedOnce = false;
  const stopOrd = resOrd.state.subscribe((st) => {
    if (st.status === 'pending' && !mutatedOnce) {
      mutatedOnce = true;
      // Reacting synchronously to 'pending' via mutate() aborts the initial load
      resOrd.mutate('local-override');
    }
  });
  assert.equal(mutatedOnce, true);
  assert.deepEqual(seenQueries, ['q1']);
  assert.equal(isPending(resOrd), false);
  // Reactive dep `query` must still be tracked!
  query.set('q2');
  assert.deepEqual(seenQueries, ['q1', 'q2']);
  assert.equal(isPending(resOrd), true);
  stopOrd();

  disposeScope(scope);
}

function testScopedDefinitions(): void {
  let builds = 0;
  const counter = scoped((scope) => {
    builds++;
    const count = atom(1, { scope: scope });
    return { scope, count, doubled: computed(() => count.get() * 2, { scope: scope }) };
  });

  // One instance per scope, built on first use; omitting the scope resolves the default scope
  const a = createScope();
  const b = createScope();
  assert.strictEqual(builds, 0);
  assert.strictEqual(counter(a), counter(a));
  assert.notStrictEqual(counter(a), counter(b));
  assert.strictEqual(counter(a).scope, a);
  assert.strictEqual(builds, 2);
  counter(a).count.set(5);
  assert.strictEqual(counter(a).doubled.get(), 10);
  assert.strictEqual(counter(b).doubled.get(), 2);
  assert.strictEqual(counter(), counter());
  assert.strictEqual(builds, 3);

  // A child scope resolves its own instance
  const child = createChildScope(a);
  assert.notStrictEqual(counter(child), counter(a));

  // First use inside a computation is untracked and detached from that computation's owner
  const c = createScope();
  const trigger = atom(0, { scope: c });
  let ticks = 0;
  let cleaned = 0;
  const ticking = scoped((scope) => {
    const source = atom(0, { scope: scope });
    effect(
      () => {
        source.get();
        ticks++;
        return () => {
          cleaned++;
        };
      },
      { scope: scope },
    );
    return source;
  });
  let runs = 0;
  const stop = effect(
    () => {
      trigger.get();
      ticking(c).peek();
      runs++;
    },
    { scope: c },
  );
  assert.strictEqual(runs, 1);
  assert.strictEqual(ticks, 1);
  ticking(c).set(1);
  assert.strictEqual(ticks, 2);
  assert.strictEqual(runs, 1, 'reads inside the factory are not tracked by the caller');
  const cleanedBeforeRerun = cleaned;
  trigger.set(1);
  assert.strictEqual(runs, 2);
  assert.strictEqual(cleaned, cleanedBeforeRerun, 'the factory effect outlives the caller');
  ticking(c).set(2);
  assert.strictEqual(ticks, 3);
  stop();
  ticking(c).set(3);
  assert.strictEqual(ticks, 4);
  disposeScope(c);

  // Disposed scopes, self re-entry and a failing factory
  assert.throws(() => counter(c), /\[@zwire\/core\] scoped\(\): scope is disposed/);
  const loop: (scope?: ReturnType<typeof createScope>) => number = scoped(
    (scope): number => loop(scope) + 1,
  );
  assert.throws(() => loop(a), /re-entered itself/);
  let attempts = 0;
  const flaky = scoped(() => {
    if (++attempts === 1) throw new Error('boom');
    return attempts;
  });
  assert.throws(() => flaky(a), /boom/);
  assert.strictEqual(flaky(a), 2);
  assert.strictEqual(flaky(a), 2);

  disposeScope(a);
  disposeScope(b);
}

function testFreeFunctionScopeHandle(): void {
  const sc = createScope({ scheduler: 'microtask' });
  for (const method of [
    'atom',
    'computed',
    'subscribe',
    'effect',
    'watch',
    'batch',
    'untracked',
    'flush',
    'dispose',
  ]) {
    assert.strictEqual(
      method in sc,
      false,
      `ReactiveScope must not expose prototype method ${method}`,
    );
  }
  const a = atom(1, { scope: sc });
  const seen: number[] = [];
  subscribe(a, (v) => seen.push(v), sc);
  a.set(2);
  assert.deepStrictEqual(seen, []);
  flush(sc);
  assert.deepStrictEqual(seen, [2]);
  disposeScope(sc);
  assert.strictEqual(sc.disposed, true);
  a.set(3);
  flush(sc);
  assert.deepStrictEqual(seen, [2]);
}

function testDevtoolsV2(): void {
  const scope = createScope();
  const dt = attachDevtools(scope, { maxEvents: 4, includeValues: true });
  const a = atom(1, { label: 'count "a"', scope });
  const b = computed(() => a.get() * 2, { label: 'doubled', scope });
  let seen = 0;
  const stopEffect = effect(
    () => {
      seen = b.get();
    },
    { scope },
  );
  assert.equal(seen, 2);

  const g1 = dt.inspectGraph();
  const atomNode = g1.find((n) => n.label === 'count "a"')!;
  const compNode = g1.find((n) => n.label === 'doubled')!;
  const effNodes = g1.filter((n) => n.kind === 'effect');
  const subNodes = g1.filter((n) => n.kind === 'subscription');
  assert.equal(atomNode.state, 'clean');
  assert.equal(atomNode.value, 1);
  assert.equal(atomNode.committedValue, 1);
  assert.equal(compNode.state, 'clean');
  assert.equal(compNode.value, 2);
  assert.equal(compNode.computeCount, 1);
  assert.equal(effNodes.length, 1);
  // Internal effect backing subscription must NOT be duplicated as a subscription node.
  assert.equal(subNodes.length, 0);
  assert.deepEqual(effNodes[0]!.subscribers, []);

  // Optimistic layer value vs committedValue
  const layer = createOptimisticLayer(scope);
  layer.update(a, (v) => v + 10);
  const gOpt = dt.inspectGraph();
  const atomOpt = gOpt.find((n) => n.id === atomNode.id)!;
  assert.equal(atomOpt.value, 11);
  assert.equal(atomOpt.committedValue, 1);
  assert.equal(atomOpt.optimisticLayers.length, 1);
  layer.revert();

  // Ring buffer capacity (maxEvents = 4)
  for (let i = 2; i <= 7; i++) a.set(i);
  const evs = dt.events();
  assert.equal(evs.length, 4);
  assert.ok(evs.some((e) => e.type === 'write' || e.type === 'compute' || e.type === 'flush'));
  dt.clearEvents();
  assert.deepEqual(dt.events(), []);

  // Mermaid & DOT exports
  const mermaid = dt.toMermaid();
  assert.ok(mermaid.startsWith('graph LR\n'));
  assert.ok(mermaid.includes('#quot;a#quot;'));
  assert.ok(mermaid.includes(`n${atomNode.id} --> n${compNode.id}`));

  const dot = dt.toDot();
  assert.ok(dot.startsWith('digraph zwire {\n'));
  assert.ok(dot.includes('count \\"a\\"\\n(atom)'));
  assert.ok(dot.includes(`n${atomNode.id} -> n${compNode.id};`));

  stopEffect();
  dt.dispose();
  assert.deepEqual(dt.inspectGraph(), []);
  assert.deepEqual(dt.events(), []);
  disposeScope(scope);
}

async function testM2Ergonomics(): Promise<void> {
  const scope = createScope();

  // 1. Collections createAggregate & createGroupBy on QueryCollection + TransactionalCollection
  interface Order {
    id: number;
    side: 'bid' | 'ask';
    qty: number;
  }
  const qc = createQueryCollection<Order, number>({
    getId: (o) => o.id,
    compare: (a, b) => a.id - b.id,
    scope,
  });
  const totalQty = createAggregate(qc, (rows) => rows.reduce((s, r) => s + r.qty, 0));
  const bySide = createGroupBy(qc, (r) => r.side);
  let aggChanges = 0;
  let groupChanges = 0;
  const stopAgg = totalQty.subscribe(() => aggChanges++);
  const stopGrp = bySide.subscribe(() => groupChanges++);
  assert.equal(totalQty.get(), 0);
  assert.equal(bySide.get().size, 0);

  qc.upsertMany([
    { id: 1, side: 'bid', qty: 10 },
    { id: 2, side: 'ask', qty: 5 },
    { id: 3, side: 'bid', qty: 7 },
  ]);
  assert.equal(totalQty.get(), 22);
  assert.equal(bySide.get().get('bid')?.length, 2);
  assert.equal(bySide.get().get('ask')?.length, 1);
  assert.equal(aggChanges, 1);
  assert.equal(groupChanges, 1);

  // TransactionalCollection with optimistic layer
  const tc = createTransactionalCollection<Order, number>({
    getId: (o) => o.id,
    compare: (a, b) => a.id - b.id,
    scope,
  });
  tc.upsert({ id: 1, side: 'bid', qty: 4 });
  const tcTotal = createAggregate(tc, (rows) => rows.reduce((s, r) => s + r.qty, 0));
  const tcGroups = createGroupBy(tc, (r) => r.side);
  assert.equal(tcTotal.get(), 4);
  const layer = createOptimisticLayer(scope);
  tc.upsert({ id: 2, side: 'ask', qty: 6 }, layer);
  assert.equal(tcTotal.get(), 10);
  assert.equal(tcGroups.get().get('ask')?.length, 1);
  layer.revert();
  assert.equal(tcTotal.get(), 4);
  assert.equal(tcGroups.get().has('ask'), false);
  stopAgg();
  stopGrp();

  // 2. Resource retry (eventual success + abort cancellation) & keepPreviousData: false
  let tries = 0;
  const retryRes = resource<string>(
    async () => {
      tries++;
      if (tries < 3) throw new Error(`fail-${tries}`);
      return 'recovered';
    },
    { scope, retry: { count: 3, delayMs: 5 } },
  );
  // Poll instead of one fixed sleep: a busy machine can delay the two retry timers for longer.
  for (const end = Date.now() + 5000; retryRes.state.get().status !== 'ready';) {
    assert.ok(Date.now() < end, `retry did not recover after ${tries} attempts`);
    await new Promise((r) => setTimeout(r, 5));
  }
  assert.equal(tries, 3);
  assert.deepEqual(retryRes.state.get(), { status: 'ready', value: 'recovered' });
  retryRes.dispose();

  const keyAtom = atom(1, { scope });
  let resolveSecond!: (v: string) => void;
  const noKeep = resource<string>(
    () => {
      const k = keyAtom.get();
      if (k === 1) return Promise.resolve('v1');
      return new Promise<string>((r) => {
        resolveSecond = r;
      });
    },
    { scope, keepPreviousData: false },
  );
  await Promise.resolve();
  await Promise.resolve();
  assert.deepEqual(noKeep.state.get(), { status: 'ready', value: 'v1' });
  keyAtom.set(2);
  assert.equal(noKeep.state.get().status, 'pending');
  resolveSecond('v2');
  await Promise.resolve();
  await Promise.resolve();
  assert.deepEqual(noKeep.state.get(), { status: 'ready', value: 'v2' });
  noKeep.dispose();

  // 3. LocalStorageAdapter syncTabs
  const backing = new Map<string, string>();
  const fakeStorage = {
    getItem: (k: string) => backing.get(k) ?? null,
    setItem: (k: string, v: string) => {
      backing.set(k, v);
    },
  };
  const adapter = createLocalStorageAdapter({
    key: 'app-state',
    storage: fakeStorage,
    syncTabs: true,
  });
  const received: StatePatch[][] = [];
  const listeners = new Set<(e: Event) => void>();
  const origAdd = globalThis.addEventListener;
  const origRemove = globalThis.removeEventListener;
  (globalThis as { addEventListener: unknown }).addEventListener = (
    type: string,
    fn: (e: Event) => void,
  ) => {
    if (type === 'storage') listeners.add(fn);
  };
  (globalThis as { removeEventListener: unknown }).removeEventListener = (
    type: string,
    fn: (e: Event) => void,
  ) => {
    if (type === 'storage') listeners.delete(fn);
  };
  try {
    const unsub = adapter.subscribe((patches) => received.push([...patches]));
    assert.equal(listeners.size, 1);
    const payload = JSON.stringify({
      version: 1,
      patches: [{ key: 'theme', value: 'dark', txId: 'tx-1', origin: 'local' }],
    });
    for (const fn of listeners) {
      fn({ key: 'app-state', newValue: payload, storageArea: fakeStorage } as unknown as Event);
    }
    assert.equal(received.length, 1);
    assert.equal(received[0]![0]!.key, 'theme');
    assert.equal(received[0]![0]!.value, 'dark');
    unsub();
    assert.equal(listeners.size, 0);
  } finally {
    (globalThis as { addEventListener: unknown }).addEventListener = origAdd;
    (globalThis as { removeEventListener: unknown }).removeEventListener = origRemove;
  }

  // 4. lens() with ComputedOptions (custom equals & label)
  const root = atom({ a: 1, b: 1 }, { scope });
  let lensNotifications = 0;
  const sumLens = lens(
    root,
    {
      get: (s) => ({ total: s.a + s.b }),
      set: (s, next) => ({ ...s, a: next.total - s.b }),
    },
    { equals: (x, y) => x.total === y.total, label: 'sumLens' },
  );
  const stopLens = sumLens.subscribe(() => lensNotifications++);
  root.set({ a: 2, b: 0 }); // total unchanged (2)
  assert.equal(lensNotifications, 0);
  root.set({ a: 3, b: 0 }); // total changed (3)
  assert.equal(lensNotifications, 1);
  stopLens();

  // 5. createSelector with custom matcher
  const activeSet = atom<ReadonlySet<string>>(new Set(['a', 'b']), { scope });
  const isSelected = createSelector(
    activeSet,
    (key: string, set: ReadonlySet<string>) => set.has(key),
    scope,
  );
  const aSel = isSelected('a');
  const bSel = isSelected('b');
  const cSel = isSelected('c');
  let aHits = 0;
  let bHits = 0;
  let cHits = 0;
  const sA = aSel.subscribe(() => aHits++);
  const sB = bSel.subscribe(() => bHits++);
  const sC = cSel.subscribe(() => cHits++);
  assert.equal(aSel.get(), true);
  assert.equal(bSel.get(), true);
  assert.equal(cSel.get(), false);

  activeSet.set(new Set(['b', 'c']));
  assert.equal(aSel.get(), false);
  assert.equal(bSel.get(), true);
  assert.equal(cSel.get(), true);
  assert.equal(aHits, 1);
  assert.equal(bHits, 0); // stayed true
  assert.equal(cHits, 1);
  sA();
  sB();
  sC();

  disposeScope(scope);
}

export async function testCorePrimitives(): Promise<void> {
  testFreeFunctionScopeHandle();
  testScopedDefinitions();
  testHierarchyAndPeek();
  testLensAndGraph();
  testDevtoolsV2();
  await testDevtoolsPanel();
  await testM2Ergonomics();
  testShallowEqual();
  testCreateSelector();
  testFocusTrieAndSetValue();
  await testResource();
  await testSplitEffectWatchAndScheduler();
  testOwnershipTree();
  testProjectionAndReconcile();
  await testAsyncErgonomics();
}
