import assert from 'node:assert/strict';
import {
  NotReady,
  atom,
  batch,
  computed,
  createChildScope,
  createScope,
  disposeScope,
  subscribe,
  type Atom,
  type Computed,
  type ReactiveScope,
} from '../packages/core/src/index.ts';
import type { ComputedNode, ScopeImpl } from '../packages/core/src/core/internal.ts';
import { createCollection } from '../packages/core/src/collections/index.ts';
import { fromExternalSource } from '../packages/core/src/protocol/index.ts';
import {
  createDeepStore,
  createObjectStore,
  createSelector,
} from '../packages/core/src/store/index.ts';
import { createDraft, createOptimisticLayer } from '../packages/core/src/tx/index.ts';

/** Reads `c` until only the scope's version stands between it and a cached answer. */
function settle<T>(c: Computed<T>): T {
  c.get();
  const v = c.get();
  const node = c as unknown as ComputedNode<T>;
  assert.equal(node._r, node._scope, 'an unwatched value over several atoms relies on the scope');
  assert.equal(node._rv, node._scope._version, 'and is current');
  return v;
}

const relies = (c: Computed<any>): boolean => {
  const node = c as unknown as ComputedNode;
  return node._r === node._scope && node._rv === node._scope._version;
};

/**
 * One case per place that moves a node's `_version`. Each fails when that place stops moving the
 * scope's version with it: the settled reader would answer from its cache.
 */
const SITES: Record<string, (scope: ReactiveScope, pad: Atom<number>) => void> = {
  'atom.set'(scope, pad) {
    const a = atom(1, { scope });
    const c = computed(() => a.get() + pad.get(), { scope });
    assert.equal(settle(c), 1);
    a.set(2);
    assert.equal(c.get(), 2);
  },
  'atom.setValue'(scope, pad) {
    const a = atom(1, { scope });
    const c = computed(() => a.get() + pad.get(), { scope });
    assert.equal(settle(c), 1);
    a.setValue(2);
    assert.equal(c.get(), 2);
  },
  'atom.set with equals'(scope, pad) {
    const a = atom(1, { scope, equals: (x, y) => x === y });
    const c = computed(() => a.get() + pad.get(), { scope });
    assert.equal(settle(c), 1);
    a.set(2);
    assert.equal(c.get(), 2);
  },
  'emitAtom, by a layer'(scope, pad) {
    const a = atom(1, { scope });
    const c = computed(() => a.get() + pad.get(), { scope });
    assert.equal(settle(c), 1);
    const layer = createOptimisticLayer(scope);
    layer.update(a, (v) => v + 1);
    assert.equal(settle(c), 2);
    layer.revert();
    assert.equal(c.get(), 1);
  },
  'publishEffective, by a layer on a store field'(scope, pad) {
    const store = createObjectStore(scope, { a: 1 });
    const field = store.field('a');
    const c = computed(() => field.get() + pad.get(), { scope });
    const layer = createOptimisticLayer(scope);
    layer.update(field, (v) => v + 1);
    assert.equal(settle(c), 2);
    const root = (store as unknown as { _rv: { _version: number } })._rv;
    const sc = scope as ScopeImpl;
    const before = sc._version;
    const rootBefore = root._version;
    layer.revert();
    assert.equal(c.get(), 1);
    // The field and the store's root moved, and both were counted.
    assert.equal(root._version, rootBefore + 1);
    assert.equal(sc._version, before + 2);
  },
  'restoreAtomBase, by a failed settle'(scope, pad) {
    const a = atom(1, { scope });
    const c = computed(() => a.get() + pad.get(), { scope });
    const layer = createOptimisticLayer(scope);
    assert.throws(() =>
      layer.settle(() => {
        a.set(2);
        assert.equal(settle(c), 2);
        throw new Error('rejected');
      }),
    );
    assert.equal(c.get(), 1);
  },
  'rollbackAtom, by a failed settle under another layer'(scope, pad) {
    const a = atom(1, { scope });
    const c = computed(() => a.get() + pad.get(), { scope });
    createOptimisticLayer(scope).update(a, (v) => v * 10);
    const layer = createOptimisticLayer(scope);
    assert.throws(() =>
      layer.settle(() => {
        a.set(2);
        assert.equal(settle(c), 20);
        throw new Error('rejected');
      }),
    );
    assert.equal(c.get(), 10);
  },
  'object store: unwatched root'(scope, pad) {
    const store = createObjectStore<Record<string, number>>(scope, { a: 1 });
    const c = computed(() => (store.get().a ?? 0) + pad.get(), { scope });
    assert.equal(settle(c), 1);
    store.setKey('a', 2);
    assert.equal(settle(c), 2);
    store.deleteKey('a');
    assert.equal(c.get(), 0);
  },
  'object store: pruned key'(scope) {
    const store = createObjectStore(scope, { a: 1 });
    const stop = store.subscribeField(
      (s) => s.a,
      () => {},
    );
    const before = (scope as ScopeImpl)._version;
    stop();
    assert.ok((scope as ScopeImpl)._version > before);
  },
  'deep store: whole value'(scope, pad) {
    const store = createDeepStore(scope, { a: { b: 1 } });
    const c = computed(() => store.get().a.b + pad.get(), { scope });
    assert.equal(settle(c), 1);
    store.set({ a: { b: 2 } });
    assert.equal(c.get(), 2);
  },
  'deep store: setKey'(scope, pad) {
    const store = createDeepStore(scope, { a: 1 });
    const c = computed(() => store.get().a + pad.get(), { scope });
    assert.equal(settle(c), 1);
    store.setKey('a', 2);
    assert.equal(c.get(), 2);
  },
  'deep store: deleteKey'(scope, pad) {
    const store = createDeepStore<Record<string, number>>(scope, { a: 1 });
    const c = computed(() => (store.get().a ?? 0) + pad.get(), { scope });
    assert.equal(settle(c), 1);
    store.deleteKey('a');
    assert.equal(c.get(), 0);
  },
  'deep store: watched paths and pruned ones'(scope) {
    const store = createDeepStore(scope, { a: { b: 1 }, z: 0 });
    const sc = scope as ScopeImpl;
    const root = (store as unknown as { _rt: { _sig: { _version: number } } })._rt._sig;
    const stop = store.subscribeField(
      (s) => s.a.b,
      () => {},
    );
    // Only the root is touched by this one.
    const before = sc._version;
    const rootBefore = root._version;
    store.setKey('z', 1);
    assert.equal(sc._version - before, root._version - rootBefore);
    assert.ok(sc._version > before);
    const pruned = sc._version;
    stop();
    assert.ok(sc._version > pruned);
  },
  'deep store: unwatched nodes above a watched path'(scope, pad) {
    const store = createDeepStore<{ a: { b: number; n?: number } }>(scope, { a: { b: 1 } });
    store.subscribeField(
      (s) => s.a.b,
      () => {},
    );
    const c = computed(() => (store.get().a.n ?? 0) + pad.get(), { scope });
    assert.equal(settle(c), 0);
    store.setKey('a', { b: 1, n: 5 });
    assert.equal(settle(c), 5);
    store.set({ a: { b: 1, n: 6 } });
    assert.equal(c.get(), 6);
  },
  'selector: unwatched handle'(scope, pad) {
    // The source lives elsewhere, so its own write does not move this scope.
    const src = atom('x', { scope: createScope() });
    const is = createSelector(src, scope)('x');
    const c = computed(() => Number(is.get()) + pad.get(), { scope });
    assert.equal(settle(c), 1);
    src.set('y');
    assert.equal(is.get(), false);
    assert.equal(c.get(), 0);
  },
  'selector: handle that becomes watched'(scope, pad) {
    const src = atom('x', { scope: createScope() });
    const is = createSelector(src, scope)('x');
    const dep = (is as unknown as { _dep: Computed<boolean> })._dep;
    const c = computed(() => Number(dep.get()) + pad.get(), { scope });
    assert.equal(settle(c), 1);
    src.set('y');
    // Not through the handle, which would sync first.
    dep.subscribe(() => {});
    assert.equal(c.get(), 0);
  },
  'a failure that recovers without a write'(scope, pad) {
    let ready = false;
    const flaky = computed(
      () => {
        if (!ready) throw new NotReady();
        return pad.get() + 1;
      },
      { scope },
    );
    const caught = computed(
      () => {
        try {
          return flaky.get();
        } catch {
          return -1;
        }
      },
      { scope },
    );
    // Reads `caught` twice in one pull: the second time the failure is not retried.
    const top = computed(() => caught.get() + caught.get() + pad.get(), { scope });
    assert.equal(top.get(), -2);
    assert.equal(top.get(), -2);
    ready = true;
    assert.equal(top.get(), 2);
    assert.equal(caught.get(), 1);
  },
};

function testEverySite(): void {
  for (const [name, run] of Object.entries(SITES)) {
    const scope = createScope();
    try {
      run(scope, atom(0, { scope }));
    } catch (err) {
      throw new Error(`scope version: ${name}`, { cause: err });
    }
    disposeScope(scope);
  }
}

/** External nodes move without the scope, so nothing over one may rely on it. */
function testExternalSources(): void {
  const scope = createScope();
  let snap = 1;
  const ext = fromExternalSource({ getSnapshot: () => snap, subscribe: () => () => {} }, scope);
  const rows = createCollection<{ id: number; v: number }, number>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => b.v - a.v,
    initial: [{ id: 1, v: 1 }],
  });
  const top = rows.topK(1);
  const pad = atom(0, { scope });
  const five = atom(5, { scope });
  const pure = computed(() => pad.get() + five.get(), { scope });
  const c1 = computed(() => ext.get() + pad.get(), { scope });
  const c2 = computed(() => top.get()[0]!.v + pad.get(), { scope });
  const both = computed(() => c1.get() + c2.get() + pure.get(), { scope });
  for (let i = 0; i < 3; i++) both.get();
  assert.ok(!relies(c1) && !relies(c2) && !relies(both));
  // A pure sibling visited after an external one is not dragged along.
  assert.ok(relies(pure));
  snap = 2;
  assert.equal(both.get(), 2 + 1 + 5);
  rows.upsert({ id: 1, v: 7 });
  assert.equal(both.get(), 2 + 7 + 5);

  // Becomes external without changing its value: its consumers do not re-run, but must notice.
  const via = atom(false, { scope });
  const late = computed(() => (via.get() ? Math.min(ext.get(), 2) : 2), { scope });
  const over = computed(() => late.get() + pad.get(), { scope });
  const outer = computed(() => over.get() + pad.get(), { scope });
  assert.equal(settle(outer), 2);
  via.set(true);
  assert.equal(outer.get(), 2);
  assert.equal(outer.get(), 2);
  assert.ok(!relies(over) && !relies(outer));
  snap = 0;
  assert.equal(outer.get(), 0);
  disposeScope(scope);
}

function testReadsStayFlat(): void {
  const scope = createScope({ mode: 'ssr' });
  const atoms = Array.from({ length: 50 }, (_, i) => atom(i, { scope }));
  let runs = 0;
  const sum = computed(() => (runs++, atoms.reduce((n, a) => n + a.get(), 0)), { scope });
  const views = Array.from({ length: 20 }, (_, i) => computed(() => sum.get() + i, { scope }));
  for (const v of views) v.get();
  for (const v of views) assert.ok(v.get() >= 0);
  // From here on no read may look at an atom.
  for (const a of atoms) Object.defineProperty(a, 'flags', { get: () => assert.fail('walked') });
  views.forEach((v, i) => assert.equal(v.get(), 1225 + i));
  assert.equal(runs, 1);
}

/** Reading again what a nested evaluation has read must not search the links once per read. */
function testInterleavedReads(): void {
  const scope = createScope();
  const N = 2_000;
  const atoms = Array.from({ length: N }, (_, i) => atom(i, { scope }));
  const total = (): number => atoms.reduce((n, a) => n + a.get(), 0);
  const inner = computed(total, { scope });
  const outer = computed(() => total() + inner.get() + total(), { scope });
  outer.subscribe(() => {});
  let steps = 0;
  let links = 0;
  for (let l = (outer as unknown as ComputedNode)._deps; l !== undefined; l = l.n) {
    links++;
    let p = l.p;
    Object.defineProperty(l, 'p', {
      get: () => (steps++, p),
      set: (v) => {
        p = v;
      },
    });
  }
  assert.equal(links, N + 1, 'one link per dependency');
  atoms[0]!.set(1);
  assert.ok(steps < 40 * N, `${steps} steps back over ${N} links`);
  assert.equal(outer.get(), 3 * ((N * (N - 1)) / 2 + 1));
  links = 0;
  for (let l = (outer as unknown as ComputedNode)._deps; l !== undefined; l = l.n) links++;
  assert.equal(links, N + 1, 'still one link per dependency');
  disposeScope(scope);
}

const attempt = (f: () => number): number | string => {
  try {
    return f();
  } catch (err) {
    return (err as Error).message;
  }
};

const quiet = (f: () => void): void => {
  try {
    f();
  } catch (err) {
    if (!/^E\d+$/.test((err as Error).message)) throw err;
  }
};

/** Random graphs against a model that recomputes everything on each read. */
function testAgainstModel(): void {
  for (let g = 0; g < 250; g++) {
    let seed = (g + 1) * 2654435761;
    const R = (n: number): number => {
      seed = (Math.imul(seed, 1664525) + 1013904223) | 0;
      return ((seed >>> 8) & 0xffff) % n;
    };
    const parent = createScope();
    const scope = g % 3 ? createChildScope(parent, { mode: g % 2 ? 'ssr' : 'client' }) : parent;
    const watches = scope.mode === 'client';
    let ext = 1;
    const sources = Array.from({ length: 6 }, () => atom(R(5), { scope }));
    const nodes: { get(): number }[] = [
      ...sources,
      fromExternalSource({ getSnapshot: () => ext, subscribe: () => () => {} }, scope),
    ];
    const model: (() => number)[] = [...sources.map((a) => () => a.peek()), () => ext];
    const first = nodes.length;
    // An external source that never notifies is only current for unwatched readers.
    const usesExt: boolean[] = nodes.map((_, i) => i === first - 1);
    for (let i = 0; i < 14; i++) {
      const [a, b, c] = [R(nodes.length), R(nodes.length), R(nodes.length)] as const;
      const [kind, bad] = [R(6), R(5)];
      const calc = (get: (i: number) => number): number => {
        if (kind === 0) return get(a) % 2 ? get(b) : get(c);
        if (kind === 1) return Math.min(get(a) + get(b), 3);
        if (kind === 2 && get(a) % 5 === bad) throw new Error(`E${i}`);
        if (kind === 3) {
          try {
            return get(a) + get(b);
          } catch {
            return 9;
          }
        }
        return (get(a) + get(b) + get(c)) % 11;
      };
      nodes.push(computed(() => calc((j) => nodes[j]!.get()), { scope }));
      model.push(() => calc((j) => model[j]!()));
      usesExt.push(usesExt[a]! || usesExt[b]! || usesExt[c]!);
    }
    const check = (): void => {
      for (let n = 1 + R(4); n--;) {
        const i = R(nodes.length);
        for (let twice = 0; twice < 2; twice++) {
          assert.equal(
            attempt(() => nodes[i]!.get()),
            attempt(model[i]!),
            `graph ${g}, node ${i}`,
          );
        }
      }
    };
    const stops = new Map<number, () => void>();
    for (let step = 0; step < 60; step++) {
      const a = sources[R(6)]!;
      const v = R(5);
      const op = R(8);
      if (op < 2) quiet(() => a.set(v));
      else if (op === 2) {
        quiet(() =>
          batch(() => {
            a.set(v);
            check();
            sources[R(6)]!.set(R(5));
          }, scope),
        );
      } else if (op === 3 && watches) {
        const i = first + R(14);
        if (stops.has(i)) {
          stops.get(i)!();
          stops.delete(i);
        } else if (!usesExt[i])
          quiet(() =>
            stops.set(
              i,
              subscribe(nodes[i]!, () => {}),
            ),
          );
      } else if (op === 4) ext = v;
      else if (op === 5) {
        const layer = createOptimisticLayer(scope);
        quiet(() => layer.update(a, (n) => (n + 1) % 5));
        check();
        quiet(() => layer.revert());
      } else if (op === 6) {
        const draft = createDraft(scope);
        draft.set(a, v);
        check();
        quiet(() => draft.commit());
      } else if (op === 7) {
        assert.throws(() =>
          createOptimisticLayer(scope).settle(() => {
            a.set(v);
            check();
            throw new Error('rejected');
          }),
        );
      }
      check();
    }
    disposeScope(parent);
    check();
  }
}

/** A watched computed can start to read a polled source without a change of its value. */
function testLateExternalSource(): void {
  const scope = createScope();
  let polled = 0;
  const ext = fromExternalSource({ getSnapshot: () => polled, subscribe: () => () => {} }, scope);
  const on = atom(false, { scope });
  const other = atom(0, { scope });
  const inner = computed(() => (on.get() ? ext.get() : 0), { scope });
  const outer = computed(() => inner.get(), { scope });
  const stop = subscribe(outer, () => {});
  const reader = computed(() => outer.get() + other.get(), { scope });
  reader.get();
  on.set(true);
  assert.deepEqual([reader.get(), reader.get()], [0, 0]);
  stop();
  for (polled of [5, 6]) assert.deepEqual([reader.get(), reader.get()], [polled, polled]);
}

/** Clearing a collection changes its views even while nobody watches them. */
function testClearedView(): void {
  const scope = createScope();
  const rows = createCollection<{ id: number }>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => a.id - b.id,
  });
  const top = rows.topK(3);
  const count = computed(() => top.get().length, { scope });
  rows.upsert({ id: 1 });
  assert.equal(count.get(), 1);
  rows.clear();
  assert.equal(count.get(), 0);
}

export function test36ScopeVersion(): void {
  testEverySite();
  testExternalSources();
  testLateExternalSource();
  testClearedView();
  testReadsStayFlat();
  testInterleavedReads();
  testAgainstModel();
}
