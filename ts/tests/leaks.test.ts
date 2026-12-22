import assert from 'node:assert/strict';
import {
  atom,
  catchError,
  computed,
  createChildScope,
  createRoot,
  createScope,
  disposeScope,
  effect,
  getOwner,
  onCleanup,
  runWithOwner,
  scoped,
  subscribe,
  watch,
  type Owner,
  type ReactiveScope,
} from '../packages/core/src/index.ts';
import type { ScopeImpl } from '../packages/core/src/core/internal.ts';
import { createCollection } from '../packages/core/src/collections/index.ts';
import { createAtomMap } from '../packages/core/src/optics/index.ts';
import {
  createDeepStore,
  createObjectStore,
  createProjection,
  createSelector,
} from '../packages/core/src/store/index.ts';
import { createOptimisticLayer } from '../packages/core/src/tx/index.ts';

const N = 2_000;
const noop = (): void => {};
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

function gc(): void {
  const g = globalThis as { gc?: () => void; Bun?: { gc(sync: boolean): void } };
  if (g.Bun) g.Bun.gc(true);
  else g.gc!();
}

/** WeakRef targets survive the turn that touched them, so collect across several turns. */
async function collect(): Promise<void> {
  for (let i = 0; i < 2; i++) {
    await sleep(0);
    gc();
  }
}

/** Everything an owner holds on to, whatever arrays it uses for it. */
const held = (owner: Owner): number =>
  Object.values(owner).reduce((n, v) => n + (Array.isArray(v) ? v.length : 0), 0);
const cleanups = (scope: ReactiveScope): number => (scope as ScopeImpl)._cleanups?.size ?? 0;

function longLived(scope: ReactiveScope): { owner: Owner; dispose: () => void } {
  return createRoot((dispose) => ({ owner: getOwner(scope)!, dispose }), scope);
}

function testOwnerChurn(): void {
  const scope = createScope();
  const other = createScope();
  const a = atom(0, { scope });
  const far = atom(0, { scope: other });
  const projection = createProjection<{ x: number }>((d) => void (d.x = a.get()), { x: 0 }, scope);
  const kinds: Record<string, () => () => void> = {
    subscribe: () => a.subscribe(noop),
    'computed subscribe': () => computed(() => a.get(), { scope }).subscribe(noop),
    'cross-scope subscribe': () => subscribe(far, noop, scope),
    'projection field': () => projection.subscribeField((s) => s.x, noop),
    effect: () => effect(() => void a.get(), { scope }),
    watch: () => watch(a, noop, { scope }),
  };
  for (const [name, start] of Object.entries(kinds)) {
    const { owner, dispose } = longLived(scope);
    const base = [cleanups(scope), cleanups(other)];
    const run = (fn: () => void): void => runWithOwner(owner, fn);

    for (let i = 0; i < N; i++) run(() => start()());
    assert.strictEqual(held(owner), 0, `${name}: stopped at once`);

    // A sliding window: the oldest ends first, so nothing is ever at the end of the list.
    const live: (() => void)[] = [];
    for (let i = 0; i < N; i++) {
      run(() => live.push(start()));
      if (live.length > 10) live.shift()!();
      assert.ok(held(owner) <= 2 * live.length + 1, `${name}: ${held(owner)} held at ${i}`);
    }
    for (const stop of live) stop();
    assert.strictEqual(held(owner), 0, `${name}: all stopped`);
    assert.deepStrictEqual([cleanups(scope), cleanups(other)], base, `${name}: scope cleanups`);
    dispose();
  }
  disposeScope(scope);
  disposeScope(other);
}

function testOwnerOrderAndReentrancy(): void {
  const scope = createScope();
  const a = atom(0, { scope });
  const log: string[] = [];
  const stops: (() => void)[] = [];
  const { dispose } = createRoot((end) => {
    for (let i = 0; i < 40; i++) {
      stops.push(a.subscribe(() => log.push(`s${i}`)));
      if (i % 10 === 0) onCleanup(() => log.push(`c${i}`), scope);
      if (i % 10 === 5) effect(() => () => log.push(`e${i}`), { scope });
    }
    // Ends other entries, and itself, while the owner is being cleaned.
    onCleanup(() => {
      log.push('reentrant');
      stops[39]!();
      stops[0]!();
      end();
    }, scope);
    return { dispose: end };
  }, scope);
  // Enough early stops to sweep several times, twice each: neither order nor live entries change.
  for (let i = 0; i < 39; i += i % 3 === 2 ? 2 : 1) {
    stops[i]!();
    stops[i]!();
  }
  a.set(1);
  assert.deepStrictEqual(
    log,
    Array.from({ length: 13 }, (_, i) => `s${3 * i + 3}`),
  );
  log.length = 0;
  dispose();
  const order = ['e35', 'e25', 'e15', 'e5', 'reentrant', 'c30', 'c20', 'c10', 'c0'];
  assert.deepStrictEqual(log, order);
  for (const stop of stops) stop();
  dispose();
  a.set(2);
  assert.deepStrictEqual(log, order, 'nothing runs twice, or after disposal');

  // Work attached to an owner that already ended is released at once.
  const ended = longLived(scope);
  ended.dispose();
  const b = atom(0, { scope });
  runWithOwner(ended.owner, () => b.subscribe(noop)());
  assert.strictEqual((b as unknown as { _subs: unknown })._subs, undefined);
  disposeScope(scope);
}

function testCatchError(): void {
  const scope = createScope();
  const a = atom(0, { scope });
  const { owner } = longLived(scope);
  const base = cleanups(scope);
  const bodies: Record<string, () => (() => void) | undefined> = {
    returns: () => undefined,
    throws: () => {
      throw new Error('handled');
    },
    'effect stopped later': () => effect(() => void a.get(), { scope }),
    'subscription stopped later': () => a.subscribe(noop),
    nested: () => catchError(() => a.subscribe(noop), noop, scope),
  };
  for (const [name, body] of Object.entries(bodies)) {
    for (let i = 0; i < N; i++) {
      catchError(body, noop, scope)?.();
      runWithOwner(owner, () => catchError(body, noop, scope))?.();
    }
    assert.strictEqual(cleanups(scope), base, `${name}: no owner`);
    assert.strictEqual(held(owner), 0, `${name}: inside an owner`);
  }

  // What is still alive keeps its handler and ends with the scope.
  const log: string[] = [];
  const stopSelf = atom(false, { scope });
  let stop: () => void = noop;
  catchError(
    () => {
      onCleanup(() => log.push('cleanup'), scope);
      effect(
        () => {
          if (a.get() > 0) throw new Error(`a${a.get()}`);
        },
        { scope },
      );
    },
    (err) => log.push((err as Error).message),
    scope,
  );
  catchError(
    () => {
      stop = effect(
        () => {
          if (!stopSelf.get()) return;
          stop();
          throw new Error('after stop');
        },
        { scope },
      );
    },
    (err) => log.push((err as Error).message),
    scope,
  );
  a.set(1);
  stopSelf.set(true);
  // An owner the caller kept can receive work later.
  let kept: Owner | undefined;
  catchError(() => void (kept = getOwner(scope)), noop, scope);
  runWithOwner(kept, () => onCleanup(() => log.push('late'), scope));
  assert.deepStrictEqual(log, ['a1', 'after stop']);
  disposeScope(scope);
  assert.deepStrictEqual(log, ['a1', 'after stop', 'late', 'cleanup']);
}

interface FieldAtoms {
  _ks: unknown[];
  _pin?: Set<unknown>;
  _wk?: Map<unknown, WeakRef<object>>;
}

async function testObjectStoreFields(): Promise<void> {
  const scope = createScope();
  const uses: Record<string, (s: ReturnType<typeof store>, k: string) => void> = {
    'watched, then deleted': (s, k) => {
      s.setKey(k, 1);
      const stop = s.field(k).subscribe(noop);
      s.deleteKey(k);
      stop();
    },
    'deleted while unwatched': (s, k) => {
      s.setKey(k, 1);
      s.field(k).subscribe(noop)();
      s.deleteKey(k);
    },
    'never set': (s, k) => void s.field(k).get(),
    'replaced by set()': (s, k) => {
      s.set({ [k]: 1 });
      s.field(k).set(2);
      s.set({});
    },
    'optimistic only': (s, k) => {
      const layer = createOptimisticLayer(scope);
      layer.update(s.field(k), () => 5);
      layer.revert();
    },
    'failed subscribeField': (s, k) => {
      const read = (): unknown =>
        s.subscribeField((v) => {
          if (v[k] === undefined) throw new Error('missing');
        }, noop);
      assert.throws(read, /missing/);
    },
  };
  const store = () => createObjectStore<Record<string, number>>(scope, {});
  for (const [name, use] of Object.entries(uses)) {
    const s = store();
    const at = s as unknown as FieldAtoms;
    for (let i = 0; i < 500; i++) use(s, `k${i}`);
    assert.strictEqual(at._ks.length, 0, `${name}: atoms`);
    assert.strictEqual(at._pin?.size ?? 0, 0, `${name}: pins`);
    await collect();
    const alive = [...(at._wk?.values() ?? [])].filter((r) => r.deref() !== undefined).length;
    assert.ok(alive <= 5, `${name}: ${alive} atoms survive a collection`);
    s.set({ x: 1 });
  }

  // A handle the caller kept is still the key's atom, whichever way the key comes back.
  const back: Record<string, (s: ReturnType<typeof store>) => void> = {
    setKey: (s) => s.setKey('k', 7),
    set: (s) => s.set({ k: 7 }),
    handle: (s) => s.field('k').set(7),
    layer: (s) => createOptimisticLayer(scope).update(s.field('k'), () => 7),
  };
  for (const [name, write] of Object.entries(back)) {
    const s = store();
    s.setKey('k', 1);
    const handle = s.field('k');
    s.deleteKey('k');
    await collect();
    assert.strictEqual(s.field('k'), handle, `${name}: identity`);
    assert.strictEqual(handle.get(), undefined);
    const seen: unknown[] = [];
    const stop = handle.subscribe((v) => seen.push(v));
    write(s);
    stop();
    assert.deepStrictEqual(seen, [7], name);
    assert.strictEqual(handle.get(), 7, name);
    assert.deepStrictEqual(s.get(), { k: 7 }, name);
    assert.strictEqual((s as unknown as FieldAtoms)._ks.length, 1, `${name}: tracked again`);
  }
  disposeScope(scope);
}

interface Trie {
  _ch?: Map<unknown, Trie | WeakRef<Trie>>;
}

function trieSize(node: Trie): number {
  let n = 1;
  for (const entry of node._ch?.values() ?? []) {
    const child = entry instanceof WeakRef ? entry.deref() : entry;
    if (child !== undefined) n += trieSize(child);
  }
  return n;
}

async function testDeepStorePaths(): Promise<void> {
  type Items = { items: Record<string, { n: number } | undefined> };
  const scope = createScope();
  const s = createDeepStore<Items>(scope, { items: {} });
  const root = (s as unknown as { _rt: Trie })._rt;
  const read = (k: string): void => {
    s.setKey('items', { [k]: { n: 1 } });
    s.select((v) => v.items[k]!.n).subscribe(noop)();
  };
  for (let i = 0; i < N; i++) read(`k${i}`);
  assert.strictEqual(trieSize(root), 1, 'watched paths go with their last subscriber');

  // Selectors that are only read never become unwatched.
  let evals = 0;
  const kept = s.select((v) => {
    evals++;
    return v.items.kept?.n;
  });
  s.setKey('items', { kept: { n: 1 } });
  kept.get();
  const id = atom(0, { scope });
  const moving = s.select((v) => v.items[`m${id.get()}`]?.n);
  for (let round = 0; round < 6; round++) {
    for (let i = 0; i < N; i++) {
      s.select((v) => v.items[`${round}-${i}`]?.n).get();
      id.set((n) => n + 1);
      moving.get();
    }
    await collect();
  }
  const size = trieSize(root);
  assert.ok(size < 2 * N, `${size} trie nodes after ${12 * N} reads`);
  // ...and one that is still referenced keeps its cache and its invalidation.
  assert.strictEqual(kept.get(), 1);
  assert.strictEqual(evals, 1);
  s.setKey('items', { kept: { n: 2 } });
  assert.strictEqual(kept.get(), 2);
  const seen: unknown[] = [];
  const stop = kept.subscribe((v) => seen.push(v));
  s.setKey('items', { kept: { n: 3 } });
  stop();
  assert.deepStrictEqual(seen, [3]);
  disposeScope(scope);
}

function testSelectors(): void {
  const scope = createScope();
  const other = createScope();
  const source = atom(1, { scope: other });
  const base = [cleanups(scope), cleanups(other)];
  for (let i = 0; i < N; i++) {
    const selected = createSelector(source, scope);
    selected(1).get();
    selected(1).subscribe(noop)();
  }
  assert.deepStrictEqual([cleanups(scope), cleanups(other)], base);
  const seen: boolean[] = [];
  createSelector(source, scope)(2).subscribe((v) => seen.push(v));
  source.set(2);
  disposeScope(scope);
  source.set(3);
  assert.deepStrictEqual(seen, [true]);
  assert.strictEqual((source as unknown as { _subs: unknown })._subs, undefined);
  disposeScope(other);
}

function testDenseCollection(): void {
  const scope = createScope();
  const c = createCollection<{ id: number }>({
    scope,
    getId: (r) => r.id,
    compare: (x, y) => x.id - y.id,
    initial: Array.from({ length: 100 }, (_, id) => ({ id })),
  });
  let top: readonly { id: number }[] = [];
  c.topK(2).subscribe((rows) => (top = rows));
  for (let i = 0; i < N; i++) {
    c.upsert({ id: i + 100 });
    assert.strictEqual(c.delete(i), true);
    assert.strictEqual(c.size, 100);
  }
  const slots = (c as unknown as { _dense?: unknown[] })._dense?.length ?? c.size;
  assert.ok(slots <= 400, `${slots} slots for 100 rows`);
  assert.deepStrictEqual(top, [{ id: N }, { id: N + 1 }]);
  assert.deepStrictEqual([c.has(N - 1), c.has(N), c.get(N + 99)], [false, true, { id: N + 99 }]);
  disposeScope(scope);
}

function testAtomMapTtl(): void {
  const real = { setTimeout, clearTimeout };
  const timers = new Map<number, { at: number; fn: () => void }>();
  let now = 0;
  let ids = 0;
  const advance = (ms: number): void => {
    now += ms;
    for (const [id, t] of timers) {
      if (t.at <= now && timers.delete(id)) t.fn();
    }
  };
  Object.assign(globalThis, {
    setTimeout: (fn: () => void, ms: number) => (timers.set(++ids, { at: now + ms, fn }), ids),
    clearTimeout: (id: number) => timers.delete(id),
  });
  try {
    const scope = createScope();
    const base = cleanups(scope);
    const make = (eviction: 'unwatched' | 'unchanged') =>
      createAtomMap<string, number>(scope, () => 0, { eviction, ttl: 100 });
    for (let i = 0; i < N; i++) make('unwatched');
    assert.strictEqual(cleanups(scope), base, 'a map with no pending timer holds nothing');

    const m = make('unwatched');
    m.get('read after unwatch').subscribe(noop)();
    m.get('read after unwatch').get();
    m.get('only read').get();
    m.set('only written', 1);
    const stop = m.get('watched').subscribe(noop);
    const deleted = m.get('deleted');
    m.delete('deleted');
    for (let i = 0; i < 5; i++) {
      advance(60);
      m.get('in use');
    }
    assert.deepStrictEqual([...m.keys()], ['watched', 'in use'], 'use postpones expiry');
    assert.strictEqual(timers.size, 1);
    stop();
    deleted.subscribe(noop)();
    advance(100);
    advance(100);
    assert.deepStrictEqual([m.size, timers.size, cleanups(scope)], [0, 0, base]);

    // 'unchanged' still keeps a changed value, and an active layer keeps its atom.
    const kept = make('unchanged');
    kept.set('changed', 1);
    kept.get('same');
    const layer = createOptimisticLayer(scope);
    layer.update(m.get('pinned'), (v) => v + 1);
    advance(100);
    advance(100);
    assert.deepStrictEqual([[...kept.keys()], [...m.keys()]], [['changed'], ['pinned']]);
    layer.revert();
    advance(100);
    assert.strictEqual(m.size, 0);

    // Pending timers still end with the scope.
    m.get('pending');
    assert.strictEqual(cleanups(scope), base + 1);
    disposeScope(scope);
    assert.deepStrictEqual([m.size, timers.size], [0, 0]);
  } finally {
    Object.assign(globalThis, real);
  }
}

function testDetachedChildScope(): void {
  const flushes: (() => void)[] = [];
  const parent = createScope({ scheduler: (flush) => void flushes.push(flush) });
  const base = cleanups(parent);
  const shared = scoped((sc) => atom(1, { scope: sc }), { inherit: true });
  const inherited = shared(parent);
  const child = createChildScope(parent, { detached: true });
  assert.strictEqual(cleanups(parent), base, 'nothing is reachable from the parent');
  assert.strictEqual(shared(child), inherited);
  const a = atom(0, { scope: child });
  a.subscribe(noop);
  a.set(1);
  assert.strictEqual(flushes.length, 1, 'inherits the scheduler');
  disposeScope(parent);
  assert.strictEqual(child.disposed, false);
  disposeScope(child);
}

/** Retained heap must not grow with the number of operations. V8 only: JSC reports no exact size. */
async function testRetainedHeap(): Promise<void> {
  if ((globalThis as { Bun?: unknown }).Bun) return;
  const scope = createScope();
  const a = atom(0, { scope });
  const { owner } = longLived(scope);
  const objects = createObjectStore<Record<string, number>>(scope, {});
  const deep = createDeepStore<Record<string, number>>(scope, {});
  const ops: Record<string, (i: number) => void> = {
    'subscribe in owner': () => runWithOwner(owner, () => a.subscribe(noop)()),
    catchError: () => catchError(noop, noop, scope),
    'dead field()': (i) => void objects.field(`k${i}`).get(),
    'deep read': (i) => void deep.select((s) => s[`k${i}`]).get(),
  };
  for (const [name, op] of Object.entries(ops)) {
    let i = 0;
    const grow = async (n: number): Promise<number> => {
      await collect();
      const before = process.memoryUsage().heapUsed;
      for (const end = i + n; i < end; i++) {
        op(i);
        if (i % 1000 === 0) {
          await sleep(0);
          if (i % 5000 === 0) gc();
        }
      }
      await collect();
      return process.memoryUsage().heapUsed - before;
    };
    await grow(2_000);
    // Each of these cost 280 bytes or more per operation when it leaked.
    const first = await grow(5_000);
    const second = await grow(10_000);
    const perOp = Math.min(first / 5_000, second / 10_000);
    assert.ok(perOp < 60, `${name}: ${perOp.toFixed(0)} bytes per operation`);
  }
  disposeScope(scope);
}

export async function test34Leaks(): Promise<void> {
  testOwnerChurn();
  testOwnerOrderAndReentrancy();
  testCatchError();
  await testObjectStoreFields();
  await testDeepStorePaths();
  testSelectors();
  testDenseCollection();
  testAtomMapTtl();
  testDetachedChildScope();
  await testRetainedHeap();
}
