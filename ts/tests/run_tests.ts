import assert from 'node:assert/strict';
import { types as utilTypes } from 'node:util';
import {
  atom,
  batch,
  computed,
  createScope,
  onUnwatched,
  onWatched,
  subscribe,
  untracked,
  type Atom,
  type Computed,
  type ReactiveScope,
} from '../packages/core/src/index.ts';
import type {
  AtomNode,
  ComputedNode,
  Link,
  ScopeImpl,
} from '../packages/core/src/core/internal.ts';
import { dehydrate, hydratable, hydrate } from '../packages/core/src/protocol/index.ts';
import {
  StmConflictError,
  createDraft,
  createOptimisticLayer,
  runOptimistic,
} from '../packages/core/src/tx/index.ts';
import { createAtomMap, focus } from '../packages/core/src/optics/index.ts';
import { createDeepStore, createObjectStore } from '../packages/core/src/store/index.ts';
import { createCollection } from '../packages/core/src/collections/index.ts';
import { SelectorStabilizer } from '@zwire/react';
import { test17ProtocolAndInstrumentation } from './protocol.test.ts';
import { test18React19RuntimeHooks } from './react.test.ts';
import { test19OpticsCollectionsObjectCompatEdgeCases } from './edge_cases.test.ts';
import { test20CrossLanguageConformanceSpec } from './conformance.test.ts';
import {
  test21DifferentialReactiveGraphFuzz,
  test26ExceptionDiamondFuzz,
  test27CompositeStoreTxFuzz,
} from './fuzz.test.ts';
import { test22Vue3Adapter } from './vue.test.ts';
import { test23Solid2Adapter } from './solid.test.ts';
import { testCorePrimitives } from './core_primitives.test.ts';
import { test24Svelte5Adapter } from './svelte.test.ts';
import { test28WireProtocolV5 } from './protocol_v5.test.ts';
import { test29WsFaultInjectionChaos } from './ws_chaos.test.ts';
import { test30ApiFreezeAndSoak } from './soak.test.ts';
import { test31ComputedErrors } from './computed_errors.test.ts';
import { test34Leaks } from './leaks.test.ts';
import { test35Scaling } from './scaling.test.ts';
import { test36ScopeVersion } from './scope_version.test.ts';
import { test37WireAuthority } from './wire_authority.test.ts';
import { test32ProtocolRecovery, test33RecoverySimulation } from './protocol_recovery.test.ts';

const IS_BUN = typeof (globalThis as { Bun?: unknown }).Bun !== 'undefined';
const noop = (): void => {};

function forceGC(): void {
  const bunObj = (globalThis as { Bun?: { gc?: (sync?: boolean) => void } }).Bun;
  if (bunObj && typeof bunObj.gc === 'function') {
    bunObj.gc(true);
    bunObj.gc(true);
    return;
  }
  const gcFn = (globalThis as { gc?: () => void }).gc;
  if (typeof gcFn === 'function') {
    gcFn();
    gcFn();
    return;
  }
  throw new Error('GC unavailable: run Node with --expose-gc or run under Bun');
}

// V8 ECMA-262 §9.9 [[KeptAlive]] retains WeakRef targets until end of turn;
// crossing two macrotask turns with forced GC is reliable on both V8 and JSC.
async function flushKeptObjectsAndGC(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 0));
  forceGC();
  await new Promise((resolve) => setTimeout(resolve, 0));
  forceGC();
}

function depLinkCount(node: unknown): number {
  let n = 0;
  for (let l: Link | undefined = (node as ComputedNode<unknown>)._deps; l; l = l.n) n++;
  return n;
}

function subLinkCount(node: unknown): number {
  let n = 0;
  for (let l: Link | undefined = (node as AtomNode<unknown>)._subs; l; l = l.b) n++;
  return n;
}

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// ---------------------------------------------------------------------------
// Suite 1: Basic atom/computed/subscribe/batch + return value + setValue(fn)
// ---------------------------------------------------------------------------
function test01BasicCore(): void {
  const scope = createScope();
  const a = atom(1, { scope: scope });
  const b = atom(10, { scope: scope });
  const prevSeen: (number | undefined)[] = [];
  const sum = computed<number>(
    (prev) => {
      prevSeen.push(prev);
      return a.get() + b.get();
    },
    { scope: scope },
  );

  assert.strictEqual(a.get(), 1);
  assert.strictEqual(sum.get(), 11);
  assert.deepStrictEqual(prevSeen, [undefined]);

  const seen: number[] = [];
  const unsub = subscribe(sum, (v) => seen.push(v), scope);
  assert.deepStrictEqual(seen, []); // subscribe does not fire eagerly

  a.set(2);
  assert.strictEqual(sum.get(), 12);
  assert.deepStrictEqual(seen, [12]);
  assert.deepStrictEqual(prevSeen, [undefined, 11]);

  a.set((prev) => prev + 3);
  assert.strictEqual(a.get(), 5);
  assert.strictEqual(sum.get(), 15);
  assert.deepStrictEqual(seen, [12, 15]);

  // batch coalesces and returns inner return value
  const ret = batch(() => {
    a.set(10);
    b.set(20);
    return 'batch-result';
  }, scope);
  assert.strictEqual(ret, 'batch-result');
  assert.strictEqual(sum.get(), 30);
  assert.deepStrictEqual(seen, [12, 15, 30]);

  unsub();
  unsub(); // idempotent
  a.set(100);
  assert.deepStrictEqual(seen, [12, 15, 30]);

  // untracked read does not create dependency
  const u = atom(1, { scope: scope });
  let uRuns = 0;
  const cu = computed(
    () => {
      uRuns++;
      return a.get() + untracked(() => u.get(), scope);
    },
    { scope: scope },
  );
  const unsubU = subscribe(cu, noop, scope);
  assert.strictEqual(cu.get(), 101);
  assert.strictEqual(uRuns, 1);
  u.set(999);
  assert.strictEqual(uRuns, 1);
  assert.strictEqual(subLinkCount(u), 0);
  unsubU();

  // Each removal handle owns one registration, even for identical callbacks.
  const hooks = atom(0, { scope: scope });
  const order: number[] = [];
  const record = (): void => {
    order.push(1);
  };
  const stale = onWatched(hooks, record);
  stale();
  const first = onWatched(hooks, record);
  const second = onWatched(hooks, () => {
    order.push(2);
  });
  const third = onWatched(hooks, record);
  stale();
  third();
  third();
  hooks.subscribe(noop)();
  assert.deepStrictEqual(order, [1, 2]);
  first();
  second();

  let starts = 0;
  let stops = 0;
  const resource = atom(1, {
    onWatched: () => {
      starts++;
      return () => {
        stops++;
      };
    },
    scope: scope,
  });
  let fail = true;
  const flaky = atom(2, {
    onWatched: () => {
      if (fail) throw new Error('startup');
    },
    scope: scope,
  });
  const watchedSum = computed(() => resource.get() + flaky.get(), { scope: scope });
  const badCleanup = onWatched(watchedSum, () => () => {
    throw new Error('cleanup failed');
  });
  const values: number[] = [];
  assert.throws(() => watchedSum.subscribe((v) => values.push(v)), /startup/);
  badCleanup();
  assert.strictEqual(subLinkCount(resource), 0);
  assert.strictEqual(subLinkCount(flaky), 0);
  assert.deepStrictEqual([starts, stops], [1, 1]);
  resource.set(3);
  fail = false;
  const stop = watchedSum.subscribe((v) => values.push(v));
  flaky.set(4);
  stop();
  assert.deepStrictEqual(values, [7]);
  assert.deepStrictEqual([starts, stops], [2, 2]);

  // onWatched (with cleanup) and onUnwatched lifecycle hooks
  const lifecycle: string[] = [];
  const hAtom = atom(0, { scope: scope });
  const rmW = onWatched(hAtom, () => {
    lifecycle.push('watched');
    return () => lifecycle.push('cleanup');
  });
  const rmU = onUnwatched(hAtom, () => {
    lifecycle.push('unwatched');
  });
  const s1 = hAtom.subscribe(noop);
  const s2 = hAtom.subscribe(noop);
  assert.deepStrictEqual(lifecycle, ['watched']);
  s1();
  assert.deepStrictEqual(lifecycle, ['watched']);
  s2();
  assert.deepStrictEqual(lifecycle, ['watched', 'cleanup', 'unwatched']);
  rmW();
  rmU();

  // setValue(fn): stores function value directly without invoking it as updater
  let f1Calls = 0;
  let f2Calls = 0;
  const f1 = (): number => {
    f1Calls++;
    return 42;
  };
  const f2 = (): number => {
    f2Calls++;
    return 99;
  };
  const fnAtom = atom<() => number>(f1, { scope });
  assert.strictEqual(fnAtom.get(), f1);
  fnAtom.setValue(f2);
  assert.strictEqual(f1Calls, 0);
  assert.strictEqual(f2Calls, 0);
  assert.strictEqual(fnAtom.get(), f2);
  assert.strictEqual(fnAtom.get()(), 99);
  assert.strictEqual(f2Calls, 1);

  // setValue(fn) also works when _ext is active (optimistic layer) & inside draft
  const layer = createOptimisticLayer(scope);
  layer.update(fnAtom, (cur) => cur);
  fnAtom.setValue(f1);
  assert.strictEqual(f1Calls, 0);
  assert.strictEqual(fnAtom.get(), f1);
  layer.revert();
  assert.strictEqual(fnAtom.get(), f1);

  // Top-level default-scope wrappers work cleanly
  const topA = atom(3);
  const topC = computed(() => topA.get() * 2 + untracked(() => 1));
  const topSeen: number[] = [];
  const topUnsub = subscribe(topC, (v) => topSeen.push(v));
  const topRet = batch(() => {
    topA.set(4);
    topA.set(5);
    return 123;
  });
  assert.strictEqual(topRet, 123);
  assert.deepStrictEqual(topSeen, [11]);
  topUnsub();
}

// ---------------------------------------------------------------------------
// Suite 2: Deep diamond glitch-freedom
// ---------------------------------------------------------------------------
function test02DeepDiamondGlitchFree(): void {
  const scope = createScope();

  // Classic 4-node diamond
  const root = atom(1, { scope: scope });
  const left = computed(() => root.get() * 2, { scope: scope });
  const right = computed(() => root.get() * 3, { scope: scope });
  let joinRuns = 0;
  const join = computed(
    () => {
      joinRuns++;
      const l = left.get();
      const r = right.get();
      assert.strictEqual(l * 3, r * 2, 'glitch observed in 4-node diamond');
      return l + r;
    },
    { scope: scope },
  );
  const seen4: number[] = [];
  const unsub4 = subscribe(join, (v) => seen4.push(v), scope);
  assert.strictEqual(join.get(), 5);
  assert.strictEqual(joinRuns, 1);

  root.set(2);
  root.set(3);
  assert.deepStrictEqual(seen4, [10, 15]);
  assert.strictEqual(joinRuns, 3);
  unsub4();

  // Deep 50-layer diamond
  const dRoot = atom(1, { scope: scope });
  let curL: Computed<number> = computed(() => dRoot.get() + 1, { scope: scope });
  let curR: Computed<number> = computed(() => dRoot.get() + 1, { scope: scope });
  for (let i = 0; i < 49; i++) {
    const pL = curL;
    const pR = curR;
    const nextL = computed(
      () => {
        const lv = pL.get();
        const rv = pR.get();
        assert.strictEqual(lv, rv, `glitch at layer ${i}L`);
        return lv + 1;
      },
      { scope: scope },
    );
    const nextR = computed(
      () => {
        const lv = pL.get();
        const rv = pR.get();
        assert.strictEqual(lv, rv, `glitch at layer ${i}R`);
        return rv + 1;
      },
      { scope: scope },
    );
    curL = nextL;
    curR = nextR;
  }
  let leafRuns = 0;
  const leaf = computed(
    () => {
      leafRuns++;
      const lv = curL.get();
      const rv = curR.get();
      assert.strictEqual(lv, rv, 'glitch at leaf');
      return lv + rv;
    },
    { scope: scope },
  );
  const leafSeen: number[] = [];
  const unsubDeep = subscribe(leaf, (v) => leafSeen.push(v), scope);
  assert.strictEqual(leaf.get(), 102); // (1 + 50) * 2
  assert.strictEqual(leafRuns, 1);

  dRoot.set(5);
  dRoot.set(10);
  assert.deepStrictEqual(leafSeen, [110, 120]);
  assert.strictEqual(leafRuns, 3);
  unsubDeep();
}

// ---------------------------------------------------------------------------
// Suite 3: Multi-level Early Cutoff + mid-batch sync pull before watcher flush
// ---------------------------------------------------------------------------
function test03EarlyCutoffAndMidBatchPull(): void {
  const scope = createScope();
  const a = atom(1, { scope: scope });
  let parityRuns = 0;
  let midRuns = 0;
  let leafRuns = 0;

  const parity = computed(
    () => {
      parityRuns++;
      return a.get() & 1;
    },
    { scope: scope },
  );
  const mid = computed(
    () => {
      midRuns++;
      return parity.get() * 10;
    },
    { scope: scope },
  );
  const leaf = computed(
    () => {
      leafRuns++;
      return mid.get() + 1;
    },
    { scope: scope },
  );

  const seen: number[] = [];
  const unsub = subscribe(leaf, (v) => seen.push(v), scope);
  assert.strictEqual(leaf.get(), 11);
  assert.deepStrictEqual([parityRuns, midRuns, leafRuns], [1, 1, 1]);

  // Same parity: early cutoff stops mid & leaf
  a.set(3);
  a.set(5);
  assert.deepStrictEqual([parityRuns, midRuns, leafRuns], [3, 1, 1]);
  assert.deepStrictEqual(seen, []);

  // Parity flips: propagates once
  a.set(4);
  assert.deepStrictEqual([parityRuns, midRuns, leafRuns], [4, 2, 2]);
  assert.deepStrictEqual(seen, [1]);
  unsub();

  // Mid-batch sync pull before watcher flush (0 swallowed updates)
  const x = atom(1, { scope: scope });
  const y = computed(() => x.get() * 2, { scope: scope });
  const z = computed(() => y.get() + 1, { scope: scope });
  const zSeen: number[] = [];
  const unsubZ = subscribe(z, (v) => zSeen.push(v), scope);

  // Case A: pull leaf mid-batch
  batch(() => {
    x.set(2);
    assert.strictEqual(z.get(), 5);
    assert.deepStrictEqual(zSeen, []); // watcher has not flushed yet
  }, scope);
  assert.deepStrictEqual(zSeen, [5]); // 0 swallowed updates

  // Case B: pull intermediate node mid-batch
  batch(() => {
    x.set(3);
    assert.strictEqual(y.get(), 6);
    assert.deepStrictEqual(zSeen, [5]);
  }, scope);
  assert.deepStrictEqual(zSeen, [5, 7]);

  // Case C: write -> mid-batch pull -> second write inside same batch
  batch(() => {
    x.set(4);
    assert.strictEqual(z.get(), 9);
    x.set(5);
  }, scope);
  assert.deepStrictEqual(zSeen, [5, 7, 11]);

  // Case D: write -> mid-batch pull -> revert back to pre-batch value
  batch(() => {
    x.set(99);
    assert.strictEqual(y.get(), 198);
    x.set(5);
  }, scope);
  assert.deepStrictEqual(zSeen, [5, 7, 11]); // unchanged net value
  assert.strictEqual(z.get(), 11);
  unsubZ();
}

// ---------------------------------------------------------------------------
// Suite 4: Dynamic branch switching (cond ? a : b)
// ---------------------------------------------------------------------------
function test04DynamicBranchSwitching(): void {
  const scope = createScope();
  const cond = atom(true, { scope: scope });
  const a = atom(1, { scope: scope });
  const b = atom(100, { scope: scope });
  let runs = 0;
  const branch = computed(
    () => {
      runs++;
      return cond.get() ? a.get() : b.get();
    },
    { scope: scope },
  );

  const seen: number[] = [];
  const unsub = subscribe(branch, (v) => seen.push(v), scope);
  assert.strictEqual(branch.get(), 1);
  assert.strictEqual(runs, 1);
  assert.strictEqual(subLinkCount(a), 1);
  assert.strictEqual(subLinkCount(b), 0);

  // Inactive branch b does not trigger recompute
  b.set(200);
  assert.strictEqual(runs, 1);
  assert.deepStrictEqual(seen, []);

  // Active branch a triggers recompute
  a.set(2);
  assert.strictEqual(runs, 2);
  assert.deepStrictEqual(seen, [2]);

  // Switch to branch b; a must be unlinked
  cond.set(false);
  assert.strictEqual(runs, 3);
  assert.deepStrictEqual(seen, [2, 200]);
  assert.strictEqual(subLinkCount(a), 0);
  assert.strictEqual(subLinkCount(b), 1);

  a.set(999);
  assert.strictEqual(runs, 3);
  assert.deepStrictEqual(seen, [2, 200]);

  b.set(201);
  assert.strictEqual(runs, 4);
  assert.deepStrictEqual(seen, [2, 200, 201]);

  // Switch back to a; b must be unlinked
  cond.set(true);
  assert.strictEqual(runs, 5);
  assert.deepStrictEqual(seen, [2, 200, 201, 999]);
  assert.strictEqual(subLinkCount(a), 1);
  assert.strictEqual(subLinkCount(b), 0);
  unsub();
}

// ---------------------------------------------------------------------------
// Suite 5: set(undefined), NaN, -0/+0, custom equals
// ---------------------------------------------------------------------------
function test05EdgeValuesAndCustomEquals(): void {
  for (const watched of [false, true]) {
    const sc = createScope();
    const input = atom(1, { scope: sc });
    let fail = false;
    const result = computed(() => input.get() * 2, {
      equals: (a, b) => {
        if (fail) {
          fail = false;
          throw new Error('comparison failed');
        }
        return a === b;
      },
      scope: sc,
    });
    assert.strictEqual(result.get(), 2);
    const stop = watched ? result.subscribe(noop) : noop;
    fail = true;
    assert.throws(() => {
      input.set(2);
      result.get();
    }, /comparison failed/);
    assert.strictEqual(result.get(), 4);
    input.set(3);
    assert.strictEqual(result.get(), 6);
    stop();
  }

  const scope = createScope();

  // set(undefined)
  const undefAtom = atom<number | undefined>(1, { scope: scope });
  const undefSeen: (number | undefined)[] = [];
  const u1 = subscribe(undefAtom, (v) => undefSeen.push(v), scope);
  undefAtom.set(undefined);
  undefAtom.set(undefined); // duplicate undefined ignored
  assert.strictEqual(undefAtom.get(), undefined);
  assert.deepStrictEqual(undefSeen, [undefined]);
  undefAtom.set(5);
  assert.deepStrictEqual(undefSeen, [undefined, 5]);
  u1();

  // NaN (Object.is(NaN, NaN) === true)
  const nanAtom = atom<number>(Number.NaN, { scope: scope });
  const nanSeen: number[] = [];
  const u2 = subscribe(nanAtom, (v) => nanSeen.push(v), scope);
  nanAtom.set(Number.NaN);
  assert.strictEqual(nanSeen.length, 0);
  nanAtom.set(1);
  nanAtom.set(Number.NaN);
  nanAtom.set(Number.NaN);
  assert.strictEqual(nanSeen.length, 2);
  assert.strictEqual(nanSeen[0], 1);
  assert.ok(Number.isNaN(nanSeen[1]!));
  u2();

  // -0 vs +0 (Object.is(+0, -0) === false)
  const zeroAtom = atom(0, { scope: scope });
  const zeroSeen: number[] = [];
  const u3 = subscribe(zeroAtom, (v) => zeroSeen.push(v), scope);
  zeroAtom.set(-0);
  zeroAtom.set(-0);
  zeroAtom.set(0);
  assert.strictEqual(zeroSeen.length, 2);
  assert.ok(Object.is(zeroSeen[0], -0));
  assert.ok(Object.is(zeroSeen[1], 0));
  u3();

  // Custom equals on atom and computed
  const epsAtom = atom(1.0, { equals: (x, y) => Math.abs(x - y) < 0.5, scope: scope });
  const epsSeen: number[] = [];
  const u4 = subscribe(epsAtom, (v) => epsSeen.push(v), scope);
  epsAtom.set(1.2); // equal under epsilon
  assert.deepStrictEqual(epsSeen, []);
  epsAtom.set(2.0); // unequal
  assert.deepStrictEqual(epsSeen, [2.0]);
  u4();

  const src = atom({ id: 1, tag: 'a' }, { scope: scope });
  const idComp = computed(() => ({ id: src.get().id, tag: src.get().tag }), {
    equals: (x, y) => x.id === y.id,
    scope: scope,
  });
  const idSeen: { id: number; tag: string }[] = [];
  const u5 = subscribe(idComp, (v) => idSeen.push(v), scope);
  src.set({ id: 1, tag: 'b' }); // same id -> suppressed
  assert.deepStrictEqual(idSeen, []);
  src.set({ id: 2, tag: 'c' }); // different id -> notified
  assert.deepStrictEqual(idSeen, [{ id: 2, tag: 'c' }]);
  u5();
}

// ---------------------------------------------------------------------------
// Suite 6: Cycle detection (A -> B -> A throws and recovers)
// ---------------------------------------------------------------------------
function test06CycleDetectionAndRecovery(): void {
  const scope = createScope();

  // Unwatched cycle + recovery
  const cyclic = atom(true, { scope: scope });
  const baseVal = atom(10, { scope: scope });
  let b!: Computed<number>;
  const a: Computed<number> = computed(() => (cyclic.get() ? b.get() + 1 : baseVal.get()), {
    scope: scope,
  });
  b = computed(() => a.get() + 1, { scope: scope });

  assert.throws(() => a.get(), /Cycle/);
  assert.throws(() => b.get(), /Cycle/);

  cyclic.set(false);
  assert.strictEqual(a.get(), 10);
  assert.strictEqual(b.get(), 11);

  // Watched cycle + recovery
  const seen: number[] = [];
  const unsub = subscribe(b, (v) => seen.push(v), scope);
  assert.throws(() => cyclic.set(true), /Cycle/);
  assert.strictEqual((scope as ScopeImpl)._batchDepth, 0);

  cyclic.set(false);
  assert.strictEqual(a.get(), 10);
  assert.strictEqual(b.get(), 11);

  baseVal.set(20);
  assert.strictEqual(b.get(), 21);
  assert.strictEqual(seen[seen.length - 1], 21);
  unsub();
}

// ---------------------------------------------------------------------------
// Suite 7: Exception-safe flush recovery
// ---------------------------------------------------------------------------
function test07ExceptionSafeFlushRecovery(): void {
  const scope = createScope();
  const a = atom(0, { scope: scope });
  const seen1: number[] = [];
  const seen2: number[] = [];
  const seen3: number[] = [];

  const u1 = subscribe(a, (v) => seen1.push(v), scope);
  const u2 = subscribe(
    a,
    (v) => {
      if (v === 1) throw new Error('listener-boom');
      seen2.push(v);
    },
    scope,
  );
  const u3 = subscribe(a, (v) => seen3.push(v), scope);

  assert.throws(() => a.set(1), /listener-boom/);
  // Sibling L3 must NOT be skipped, and queue / batchDepth must remain unpoisoned
  assert.deepStrictEqual(seen1, [1]);
  assert.deepStrictEqual(seen2, []);
  assert.deepStrictEqual(seen3, [1]);
  assert.strictEqual((scope as ScopeImpl)._batchDepth, 0);
  assert.strictEqual((scope as ScopeImpl)._qh, undefined);

  a.set(2);
  assert.deepStrictEqual(seen1, [1, 2]);
  assert.deepStrictEqual(seen2, [2]);
  assert.deepStrictEqual(seen3, [1, 2]);

  // Exception thrown directly inside batch() still restores batchDepth & flushes cleanly
  assert.throws(() => {
    batch(() => {
      a.set(3);
      throw new Error('batch-boom');
    }, scope);
  }, /batch-boom/);
  assert.strictEqual((scope as ScopeImpl)._batchDepth, 0);
  assert.deepStrictEqual(seen1, [1, 2, 3]);
  assert.deepStrictEqual(seen2, [2, 3]);
  assert.deepStrictEqual(seen3, [1, 2, 3]);

  a.set(4);
  assert.deepStrictEqual(seen1, [1, 2, 3, 4]);
  assert.deepStrictEqual(seen3, [1, 2, 3, 4]);

  u1();
  u2();
  u3();
}

// ---------------------------------------------------------------------------
// Suite 8: SSR multi-scope concurrency + out-of-order hydrate/dehydrate + pending key deletion
// ---------------------------------------------------------------------------
async function runSsrRequest(reqId: number): Promise<Record<string, unknown>> {
  const ssrScope = createScope({ mode: 'ssr' });
  assert.strictEqual(ssrScope.mode, 'ssr');
  const user = hydratable('user', `init-${reqId}`, { scope: ssrScope });
  const count = hydratable('count', reqId * 10, { scope: ssrScope });
  const summary = computed(() => `${user.get()}:${count.get()}`, { scope: ssrScope });

  let effectFired = 0;
  const unsub = subscribe(
    summary,
    () => {
      effectFired++;
    },
    ssrScope,
  );

  await new Promise((r) => setTimeout(r, (3 - reqId) * 2));
  user.set(`req-${reqId}`);
  await new Promise((r) => setTimeout(r, reqId * 2));
  count.set((c) => c + 1);

  assert.strictEqual(summary.get(), `req-${reqId}:${reqId * 10 + 1}`);
  assert.strictEqual(effectFired, 0); // SSR subscriptions are strict no-ops
  assert.strictEqual(subLinkCount(user), 0);
  unsub();
  return dehydrate(ssrScope);
}

async function test08SsrIsolationAndHydration(): Promise<void> {
  // Concurrent SSR requests across interleaved async ticks
  const [d1, d2, d3] = await Promise.all([runSsrRequest(1), runSsrRequest(2), runSsrRequest(3)]);
  assert.deepStrictEqual(d1, { user: 'req-1', count: 11 });
  assert.deepStrictEqual(d2, { user: 'req-2', count: 21 });
  assert.deepStrictEqual(d3, { user: 'req-3', count: 31 });

  // Out-of-order hydrate / dehydrate + pending key deletion
  const sc = createScope();
  const early = hydratable('early', 'E0', { scope: sc });
  const earlySeen: string[] = [];
  const unsubEarly = subscribe(early, (v) => earlySeen.push(v), sc);

  hydrate(sc, { early: 'E1', late: 'L1', attached: 'A1' });
  assert.strictEqual(early.get(), 'E1');
  assert.deepStrictEqual(earlySeen, ['E1']);

  const scImpl = sc as ScopeImpl;
  assert.ok(scImpl._hydrated !== undefined);
  assert.strictEqual(scImpl._hydrated.has('early'), false); // consumed immediately
  assert.strictEqual(scImpl._hydrated.has('late'), true);
  assert.strictEqual(scImpl._hydrated.has('attached'), true);

  // Late atom picks up pending hydrated value and deletes its pending key
  const late = hydratable('late', 'L0', { scope: sc });
  assert.strictEqual(late.get(), 'L1');
  assert.strictEqual(scImpl._hydrated?.has('late'), false);
  assert.strictEqual(scImpl._hydrated?.has('attached'), true);

  // Existing atom attached via hydratable(atom, key) consumes last pending key & clears Map
  const attached = atom('A0', { scope: sc });
  hydratable(attached, 'attached');
  assert.strictEqual(attached.get(), 'A1');
  assert.strictEqual(scImpl._hydrated, undefined);

  // Re-hydrating already-registered key updates atom and never recreates pending entry
  hydrate(sc, { late: 'L2' });
  assert.strictEqual(late.get(), 'L2');
  assert.strictEqual(scImpl._hydrated, undefined);

  // dehydrate() reads committed base (ignores uncommitted OptimisticLayer) & stays __proto__-safe
  const layer = createOptimisticLayer(sc);
  layer.update(late, (v) => `${v}-optimistic`);
  assert.strictEqual(late.get(), 'L2-optimistic');
  const protoAtom = hydratable('__proto__', 'safe-proto', { scope: sc });
  assert.strictEqual(protoAtom.get(), 'safe-proto');
  const snap = dehydrate(sc);
  assert.strictEqual(snap.early, 'E1');
  assert.strictEqual(snap.late, 'L2'); // committed base, not optimistic
  assert.strictEqual(snap.attached, 'A1');
  assert.strictEqual(Object.hasOwn(snap, '__proto__'), true);
  assert.strictEqual(Object.getOwnPropertyDescriptor(snap, '__proto__')?.value, 'safe-proto');
  layer.revert();
  unsubEarly();
}

// ---------------------------------------------------------------------------
// Suite 9 (Gate 10): 3-hop computed chain unsubscribe WeakRef closure-token GC
// ---------------------------------------------------------------------------
function allocate3HopChains(
  scope: ReactiveScope,
  live: Atom<number>,
  batchSize: number,
): { refs1: WeakRef<{ i: number }>[]; refs3: WeakRef<{ i: number }>[] } {
  const refs1: WeakRef<{ i: number }>[] = [];
  const refs3: WeakRef<{ i: number }>[] = [];
  for (let i = 0; i < batchSize; i++) {
    const tok1 = { i };
    const tok3 = { i };
    const c1 = computed(() => live.get() + tok1.i, { scope: scope });
    const c2 = computed(() => c1.get() * 2, { scope: scope });
    const c3 = computed(() => c2.get() + tok3.i, { scope: scope });
    const unsub = subscribe(c3, noop, scope);
    assert.strictEqual(c3.get(), (1 + i) * 2 + i);
    unsub();
    refs1.push(new WeakRef(tok1));
    refs3.push(new WeakRef(tok3));
  }
  return { refs1, refs3 };
}

async function test09Gate10ComputedChainUnsubGC(): Promise<void> {
  const scope = createScope();
  const live = atom(1, { scope: scope });
  const BATCH = 64;

  const { refs1, refs3 } = allocate3HopChains(scope, live, BATCH);
  assert.strictEqual(subLinkCount(live), 0, 'root atom must have 0 remaining subs after unsub');

  live.set(2);
  await flushKeptObjectsAndGC();
  live.set(3);
  await flushKeptObjectsAndGC();

  let collectedC1 = 0;
  let collectedC3 = 0;
  for (let i = 0; i < BATCH; i++) {
    if (refs1[i]!.deref() === undefined) collectedC1++;
    if (refs3[i]!.deref() === undefined) collectedC3++;
  }

  assert.ok(
    collectedC1 >= 52,
    `Gate 10 C1 GC failed: collected ${collectedC1}/${BATCH} (expected >= 52)`,
  );
  assert.ok(
    collectedC3 >= 52,
    `Gate 10 C3 GC failed: collected ${collectedC3}/${BATCH} (expected >= 52)`,
  );
  assert.strictEqual(subLinkCount(live), 0);
}

// ---------------------------------------------------------------------------
// Suite 10 (Gate 11): Unwatched computed WeakRef closure-token GC + live accuracy
// ---------------------------------------------------------------------------
function allocateUnwatchedComputeds(
  scope: ReactiveScope,
  live: Atom<number>,
  batchSize: number,
): WeakRef<{ i: number }>[] {
  const refs: WeakRef<{ i: number }>[] = [];
  for (let i = 0; i < batchSize; i++) {
    const tok = { i };
    const c = computed(() => live.get() * 3 + tok.i, { scope: scope });
    assert.strictEqual(c.get(), 30 + i);
    refs.push(new WeakRef(tok));
  }
  return refs;
}

async function test10Gate11UnwatchedComputedGC(): Promise<void> {
  const scope = createScope();
  const live = atom(10, { scope: scope });
  const unrelated = atom(0, { scope: scope });
  const BATCH = 64;

  const refs = allocateUnwatchedComputeds(scope, live, BATCH);
  assert.strictEqual(subLinkCount(live), 0, 'unwatched computeds must attach 0 subs on root atom');

  let keptRuns = 0;
  const kept = computed(
    () => {
      keptRuns++;
      return live.get() * 5;
    },
    { scope: scope },
  );
  assert.strictEqual(kept.get(), 50);
  assert.strictEqual(keptRuns, 1);

  // Unrelated writes must not invalidate single-root unwatched memoization
  for (let i = 1; i <= 10; i++) {
    unrelated.set(i);
    assert.strictEqual(kept.get(), 50);
  }
  assert.strictEqual(keptRuns, 1);

  live.set(20);
  assert.strictEqual(kept.get(), 100);
  assert.strictEqual(keptRuns, 2);

  await flushKeptObjectsAndGC();
  live.set(30);
  await flushKeptObjectsAndGC();

  assert.strictEqual(kept.get(), 150);
  assert.strictEqual(subLinkCount(live), 0);

  let collected = 0;
  for (let i = 0; i < BATCH; i++) {
    if (refs[i]!.deref() === undefined) collected++;
  }
  assert.ok(
    collected >= 52,
    `Gate 11 unwatched GC failed: collected ${collected}/${BATCH} (expected >= 52)`,
  );
}

// ---------------------------------------------------------------------------
// Suite 11 (Gate 12): C1 -> a -> C2(a) -> a & 20-item loop zero duplicate links
// ---------------------------------------------------------------------------
function test11Gate12ZeroDuplicateLinks(): void {
  const scope = createScope();
  const a = atom(1, { scope: scope });
  const c2 = computed(() => a.get() * 10, { scope: scope });
  let c1Runs = 0;
  const c1 = computed(
    () => {
      c1Runs++;
      return a.get() + c2.get() + a.get();
    },
    { scope: scope },
  );

  const u1 = subscribe(c1, noop, scope);
  assert.strictEqual(c1.get(), 12);
  assert.strictEqual(c1Runs, 1);
  assert.strictEqual(depLinkCount(c1), 2);
  assert.strictEqual(subLinkCount(a), 2);

  a.set(2);
  assert.strictEqual(c1.get(), 24);
  assert.strictEqual(c1Runs, 2);
  assert.strictEqual(depLinkCount(c1), 2);
  assert.strictEqual(subLinkCount(a), 2);
  u1();

  // 20-item fan-in loop
  const aLoop = atom(1, { scope: scope });
  const items = Array.from({ length: 20 }, (_, i) =>
    computed(() => aLoop.get() + i, { scope: scope }),
  );
  const cLoop = computed(() => items.reduce((acc, it) => acc + aLoop.get() + it.get(), 0), {
    scope: scope,
  });
  const uLoop = subscribe(cLoop, noop, scope);
  // sum_{i=0..19} (1 + (1 + i)) = 40 + 190 = 230
  assert.strictEqual(cLoop.get(), 230);
  assert.strictEqual(depLinkCount(cLoop), 21);
  assert.strictEqual(subLinkCount(aLoop), 21);

  aLoop.set(2);
  // sum_{i=0..19} (2 + (2 + i)) = 80 + 190 = 270
  assert.strictEqual(cLoop.get(), 270);
  assert.strictEqual(depLinkCount(cLoop), 21);
  assert.strictEqual(subLinkCount(aLoop), 21);
  uLoop();

  // Dynamic branch drop removes all links cleanly
  const cond = atom(true, { scope: scope });
  let dynRuns = 0;
  const cDyn = computed(
    () => {
      dynRuns++;
      return cond.get() ? a.get() + c2.get() + a.get() : 0;
    },
    { scope: scope },
  );
  const uDyn = subscribe(cDyn, noop, scope);
  assert.strictEqual(cDyn.get(), 24);
  assert.strictEqual(dynRuns, 1);
  cond.set(false);
  assert.strictEqual(cDyn.get(), 0);
  assert.strictEqual(dynRuns, 2);
  a.set(99);
  assert.strictEqual(dynRuns, 2); // 0 re-evaluations after branch drop
  uDyn();
}

// ---------------------------------------------------------------------------
// Suite 12 (Gate 13): ObjectStore setKey() + get() immutability + field(k) w/ OptimisticLayer
// ---------------------------------------------------------------------------
function test12Gate13ObjectStoreImmutabilityAndFieldOptimistic(): void {
  const scope = createScope();
  const store = createObjectStore(scope, { f0: 0, f42: 42, f99: 99 });

  const s0 = store.get();
  store.setKey('f42', 1000);
  const s1 = store.get();
  store.setKey('f42', 2000);
  const s2 = store.get();

  assert.strictEqual(Object.is(s0, s1), false);
  assert.strictEqual(Object.is(s1, s2), false);
  assert.strictEqual(Object.is(s0, s2), false);
  assert.strictEqual(s0.f42, 42);
  assert.strictEqual(s1.f42, 1000);
  assert.strictEqual(s2.f42, 2000);
  assert.strictEqual(s2.f0, 0);
  assert.strictEqual(s2.f99, 99);

  // store.field(k) + OptimisticLayer (rebase, zero-flicker settle, revert, throwing settle rollback)
  const f42 = store.field('f42');
  const rootSeen: number[] = [];
  const fieldSeen: number[] = [];
  const selSeen: number[] = [];

  const uRoot = store.subscribe((snap) => rootSeen.push(snap.f42));
  const uField = f42.subscribe((v) => fieldSeen.push(v));
  const uSel = store.subscribeField(
    (s) => s.f42,
    (v) => selSeen.push(v),
  );

  const l1 = createOptimisticLayer(scope);
  l1.update(f42, (v) => v + 50);
  const sOpt = store.get();
  assert.strictEqual(Object.is(s2, sOpt), false);
  assert.strictEqual(s2.f42, 2000); // old snapshot never mutated
  assert.strictEqual(sOpt.f42, 2050);
  assert.strictEqual(f42.get(), 2050);
  assert.deepStrictEqual(rootSeen, [2050]);
  assert.deepStrictEqual(fieldSeen, [2050]);
  assert.deepStrictEqual(selSeen, [2050]);

  // Base setKey rebases active optimistic intent
  store.setKey('f42', 3000);
  assert.strictEqual(f42.get(), 3050);
  assert.strictEqual(store.get().f42, 3050);

  // Full store.set() rebases active optimistic intent without mutating input object
  const incoming = { f0: 1, f42: 4000, f99: 99 };
  store.set(incoming);
  assert.strictEqual(incoming.f42, 4000);
  assert.strictEqual(f42.get(), 4050);
  assert.strictEqual(store.get().f42, 4050);

  // Zero-flicker settle when server confirms effective value
  const preRootLen = rootSeen.length;
  const preFieldLen = fieldSeen.length;
  const preSelLen = selSeen.length;
  l1.settle(() => {
    store.setKey('f42', 4050);
  });
  assert.strictEqual(f42.get(), 4050);
  assert.strictEqual(store.get().f42, 4050);
  assert.strictEqual(rootSeen.length, preRootLen);
  assert.strictEqual(fieldSeen.length, preFieldLen);
  assert.strictEqual(selSeen.length, preSelLen);

  // Revert on store.field
  const l2 = createOptimisticLayer(scope);
  l2.update(f42, (v) => v + 10);
  assert.strictEqual(store.get().f42, 4060);
  l2.revert();
  assert.strictEqual(f42.get(), 4050);
  assert.strictEqual(store.get().f42, 4050);

  // Atomic rollback when settle throws
  const l3 = createOptimisticLayer(scope);
  l3.update(f42, (v) => v + 5);
  assert.strictEqual(store.get().f42, 4055);
  assert.throws(() => {
    l3.settle(() => {
      store.setKey('f42', 9999);
      throw new Error('field-settle-fail');
    });
  }, /field-settle-fail/);
  assert.strictEqual(f42.get(), 4050);
  assert.strictEqual(store.get().f42, 4050);

  uRoot();
  uField();
  uSel();
}

// ---------------------------------------------------------------------------
// Suite 13 (Gate 14): subscribe(focus(...)) + early cutoff + createAtomMap eviction
// ---------------------------------------------------------------------------
async function test13Gate14OpticsFocusAndAtomMapEviction(): Promise<void> {
  const scope = createScope();
  const initialMeta = { version: 1 };
  const root = atom(
    {
      user: { profile: { name: 'Ada', age: 30 } },
      meta: initialMeta,
    },
    { scope: scope },
  );

  const nameLens = focus(root, 'user', 'profile', 'name');
  assert.strictEqual(nameLens.get(), 'Ada');

  const seen: string[] = [];
  const unsub = subscribe(nameLens, (v) => seen.push(v), scope);

  // Direct write through focused lens
  nameLens.set('Grace');
  assert.deepStrictEqual(seen, ['Grace']);
  assert.strictEqual(root.get().user.profile.name, 'Grace');
  assert.strictEqual(root.get().meta, initialMeta); // structural sharing preserved

  // Sibling mutation triggers early cutoff (0 notifications)
  root.set((prev) => ({
    ...prev,
    user: { ...prev.user, profile: { ...prev.user.profile, age: 31 } },
  }));
  assert.deepStrictEqual(seen, ['Grace']);

  // Root update to focused leaf notifies subscriber
  root.set((prev) => ({
    ...prev,
    user: { ...prev.user, profile: { ...prev.user.profile, name: 'Linus' } },
  }));
  assert.deepStrictEqual(seen, ['Grace', 'Linus']);
  assert.strictEqual(nameLens.get(), 'Linus');

  // Optimistic layer works through focused lens (_lift)
  const layer = createOptimisticLayer(scope);
  layer.update(nameLens, (n) => `${n}!`);
  assert.strictEqual(nameLens.get(), 'Linus!');
  assert.strictEqual(root.get().user.profile.name, 'Linus!');
  layer.revert();
  assert.strictEqual(nameLens.get(), 'Linus');
  unsub();

  // createAtomMap eviction policies
  // 1) 'unchanged' (default)
  const mUnchanged = createAtomMap(scope, (k: string) => k.length);
  const ua = mUnchanged.get('abc').subscribe(noop);
  assert.strictEqual(mUnchanged.size, 1);
  ua();
  assert.strictEqual(mUnchanged.size, 0); // unchanged entry evicted on unwatch

  const ub = mUnchanged.get('xyz').subscribe(noop);
  mUnchanged.set('xyz', 99);
  ub();
  assert.strictEqual(mUnchanged.size, 1); // modified entry retained
  assert.strictEqual(mUnchanged.get('xyz').get(), 99);

  // Resetting to initial + unwatching evicts it
  const ub2 = mUnchanged.get('xyz').subscribe(noop);
  mUnchanged.set('xyz', 3);
  ub2();
  assert.strictEqual(mUnchanged.size, 0);

  // 2) 'unwatched'
  const mUnwatched = createAtomMap(scope, (_k: string) => 0, { eviction: 'unwatched' });
  const uw = mUnwatched.get('k1').subscribe(noop);
  mUnwatched.set('k1', 42);
  uw();
  assert.strictEqual(mUnwatched.size, 0);

  // 3) 'none'
  const mNone = createAtomMap(scope, (_k: string) => 0, { eviction: 'none' });
  const un = mNone.get('k1').subscribe(noop);
  un();
  assert.strictEqual(mNone.size, 1);

  // 4) ttl eviction + re-watch timer cancellation
  const mTtl = createAtomMap(scope, (_k: string) => 0, { eviction: 'unwatched', ttl: 20 });
  const ut1 = mTtl.get('t').subscribe(noop);
  ut1();
  assert.strictEqual(mTtl.size, 1); // still present before ttl
  const ut2 = mTtl.get('t').subscribe(noop); // cancels timer
  await new Promise((r) => setTimeout(r, 35));
  assert.strictEqual(mTtl.size, 1); // still watched, not evicted
  ut2();
  await new Promise((r) => setTimeout(r, 45));
  assert.strictEqual(mTtl.size, 0); // evicted after ttl
}

// ---------------------------------------------------------------------------
// Suite 14 (Gate 15): Sparse 5/1,000 ObjectStore lazy key allocation & O(1) swap-remove prune
// ---------------------------------------------------------------------------
function test14Gate15SparseObjectStoreLazyKeys(): void {
  const scope = createScope();
  const initial: Record<string, number> = {};
  for (let i = 0; i < 1000; i++) initial[`f${i}`] = i;

  const store = createObjectStore(scope, initial);
  const internal = store as unknown as {
    _ks: (string | symbol)[];
    _as: AtomNode<unknown>[];
    _ki: Map<string | symbol, number>;
  };

  const atomCount = (): number => internal._ks.length;
  assert.strictEqual(atomCount(), 0);

  const seen: Record<string, number[]> = { f0: [], f1: [], f2: [], f3: [], f4: [] };
  const unsubs = (['f0', 'f1', 'f2', 'f3', 'f4'] as const).map((k) =>
    store.subscribeField(
      (s) => s[k]!,
      (v) => seen[k]!.push(v),
    ),
  );

  assert.ok(atomCount() <= 5, `expected <= 5 atoms, got ${atomCount()}`);
  assert.strictEqual(atomCount(), 5);
  assert.strictEqual(internal._as.length, 5);
  assert.strictEqual(internal._ki.size, 5);

  // Unsubscribe 3 fields -> O(1) swap-remove prune drops allocated atoms to <= 2
  unsubs[0]!();
  unsubs[1]!();
  unsubs[2]!();

  assert.ok(atomCount() <= 2, `expected <= 2 atoms after prune, got ${atomCount()}`);
  assert.strictEqual(atomCount(), 2);
  assert.strictEqual(internal._as.length, 2);
  assert.strictEqual(internal._ki.size, 2);

  // Verify swap-remove kept _ki/_ks/_as consistent and remaining subscribers live
  for (let i = 0; i < internal._ks.length; i++) {
    assert.strictEqual(internal._ki.get(internal._ks[i]!), i);
  }
  store.setKey('f3', 303);
  store.set({ ...store.get(), f4: 404 });
  assert.strictEqual(atomCount(), 2);
  assert.deepStrictEqual(seen.f0, []);
  assert.deepStrictEqual(seen.f3, [303]);
  assert.deepStrictEqual(seen.f4, [404]);

  unsubs[3]!();
  unsubs[4]!();
  assert.strictEqual(atomCount(), 0);
}

// ---------------------------------------------------------------------------
// Suite 15 (Gate 16a): createDeepStore zero leaked Proxies + Date/Map/Set/frozen + SelectorStabilizer
// ---------------------------------------------------------------------------
async function test15Gate16aDeepStoreAndSelectorStabilizer(): Promise<void> {
  const scope = createScope();
  const ds = createDeepStore(scope, {
    user: { name: 'Ada', nested: { x: 1 } },
    other: 10,
  });

  // Nested { u: s.user } returns ZERO leaked Proxies
  let selRuns = 0;
  const sel = ds.select((s) => {
    selRuns++;
    return { u: s.user, arr: [s.user.nested] };
  });
  const selSeen: { u: { name: string; nested: { x: number } }; arr: { x: number }[] }[] = [];
  const uSel = sel.subscribe((v) => selSeen.push(v));

  const out = sel.get();
  assert.strictEqual(utilTypes.isProxy(out), false);
  assert.strictEqual(utilTypes.isProxy(out.u), false);
  assert.strictEqual(utilTypes.isProxy(out.arr), false);
  assert.strictEqual(utilTypes.isProxy(out.arr[0]), false);
  assert.strictEqual(out.u, ds.get().user);
  assert.strictEqual(out.arr[0], ds.get().user.nested);

  // Direct return and cyclic return also leak zero Proxies
  const directUser = ds.select((s) => s.user).get();
  assert.strictEqual(utilTypes.isProxy(directUser), false);
  assert.strictEqual(directUser, ds.get().user);

  const cyclicOut = ds
    .select((s) => {
      const box: { u: typeof s.user; self?: unknown } = { u: s.user };
      box.self = box;
      return box;
    })
    .get();
  assert.strictEqual(utilTypes.isProxy(cyclicOut), false);
  assert.strictEqual(utilTypes.isProxy(cyclicOut.u), false);
  assert.strictEqual(cyclicOut.self, cyclicOut);

  // Fine-grained reactivity: unrelated key mutation does not re-run selector
  const runsBeforeOther = selRuns;
  ds.setKey('other', 20);
  assert.strictEqual(selRuns, runsBeforeOther);
  assert.strictEqual(selSeen.length, 0);

  // Relevant update notifies with unwrapped raw objects
  ds.set((prev) => ({ ...prev, user: { ...prev.user, name: 'Grace' } }));
  assert.strictEqual(selSeen.length, 1);
  assert.strictEqual(selSeen[0]!.u.name, 'Grace');
  assert.strictEqual(utilTypes.isProxy(selSeen[0]!.u), false);
  assert.strictEqual(utilTypes.isProxy(selSeen[0]!.arr[0]), false);
  uSel();

  // Date / Map / Set / deeply frozen objects safety
  const d0 = new Date('2026-12-05T00:00:00.000Z');
  const m0 = new Map<string, number>([['k', 7]]);
  const set0 = new Set<string>(['alpha']);
  type FrozenObj = Readonly<{ a: number; inner: Readonly<{ b: number }> }>;
  const frozen0: FrozenObj = Object.freeze({ a: 1, inner: Object.freeze({ b: 2 }) });

  const builtins = createDeepStore(scope, { d: d0, m: m0, st: set0, frozen: frozen0 });
  const tsSel = builtins.select((s) => s.d.getTime());
  const mapSel = builtins.select((s) => s.m.get('k'));
  const setSel = builtins.select((s) => s.st.has('alpha'));
  const frozenSel = builtins.select((s) => ({
    b: s.frozen.inner.b,
    hasA: 'a' in s.frozen,
    keys: Object.keys(s.frozen),
    innerRef: s.frozen.inner,
  }));

  assert.strictEqual(tsSel.get(), d0.getTime());
  assert.strictEqual(mapSel.get(), 7);
  assert.strictEqual(setSel.get(), true);
  const fOut = frozenSel.get();
  assert.strictEqual(fOut.b, 2);
  assert.strictEqual(fOut.hasA, true);
  assert.deepStrictEqual(fOut.keys, ['a', 'inner']);
  assert.strictEqual(utilTypes.isProxy(fOut.innerRef), false);

  const frozenSeen: number[] = [];
  const uFrozen = builtins.subscribeField(
    (s) => s.frozen.inner.b,
    (v) => frozenSeen.push(v),
  );
  builtins.setKey('frozen', Object.freeze({ a: 1, inner: Object.freeze({ b: 3 }) }));
  assert.deepStrictEqual(frozenSeen, [3]);
  uFrozen();

  // SelectorStabilizer concurrent abort safety
  type State = { a: number; b: number };
  type Selected = { a: number };
  let calls = 0;
  const selector = (s: State): Selected => {
    calls++;
    return { a: s.a };
  };
  const eq = (x: Selected, y: Selected): boolean => x.a === y.a;
  const stab = new SelectorStabilizer<State, Selected>(eq);

  const st0: State = { a: 1, b: 10 };
  const snap0 = stab.getSnapshot(st0, selector);
  assert.deepStrictEqual(snap0, { a: 1 });
  assert.strictEqual(calls, 1);

  // Repeated getSnapshot with same (input, selector) is memoized for useSyncExternalStore
  assert.strictEqual(stab.getSnapshot(st0, selector), snap0);
  assert.strictEqual(calls, 1);

  // Commit snap0
  stab.syncCommitted(selector, snap0);
  assert.strictEqual(stab.shouldNotify({ a: 1, b: 11 }), false);

  // Concurrent render computes { a: 2 } then ABORTS (syncCommitted NOT called!)
  const snapAborted = stab.getSnapshot({ a: 2, b: 10 }, selector);
  assert.deepStrictEqual(snapAborted, { a: 2 });

  // Store updates to { a: 2, b: 20 }: must compare against committed snap0 ({ a: 1 }), NOT aborted render!
  assert.strictEqual(stab.shouldNotify({ a: 2, b: 20 }), true);

  // If store reverts back to { a: 1, b: 99 }, stabilizer restores exact committed reference snap0
  const snapReverted = stab.getSnapshot({ a: 1, b: 99 }, selector);
  assert.strictEqual(Object.is(snapReverted, snap0), true);
  assert.strictEqual(stab.shouldNotify({ a: 1, b: 99 }), false);

  // Throwing selector in shouldNotify safely forces notification
  stab.syncCommitted(() => {
    throw new Error('selector-err');
  }, snap0);
  assert.strictEqual(stab.shouldNotify({ a: 1, b: 99 }), true);

  // Confirm @zwire/react re-exports the same SelectorStabilizer class on both Node and Bun
  const reactEntry = await import('@zwire/react');
  assert.strictEqual(reactEntry.SelectorStabilizer, SelectorStabilizer);
}

// ---------------------------------------------------------------------------
// Suite 16 (Gate 16b): OptimisticLayer + runOptimistic AbortSignal + createDraft STM + createCollection 500-step fuzz
// ---------------------------------------------------------------------------
async function test16Gate16bTransactionsAndCollectionFuzz(): Promise<void> {
  const scope = createScope();

  // 1) OptimisticLayer: L1 + L2 rebase + L1.revert + zero-flicker L2.settle
  const count = atom(10, { scope: scope });
  const l1 = createOptimisticLayer(scope);
  l1.update(count, (n) => n + 5);
  assert.strictEqual(count.get(), 15);

  const l2 = createOptimisticLayer(scope);
  l2.update(count, (n) => n * 2);
  assert.strictEqual(count.get(), 30); // (10 + 5) * 2

  // Concurrent base push rebases both layers in sequence order
  count.set(20);
  assert.strictEqual(count.get(), 50); // (20 + 5) * 2

  // L1.revert() rebases remaining L2 over committed base 20
  l1.revert();
  assert.strictEqual(l1.active, false);
  assert.strictEqual(l2.active, true);
  assert.strictEqual(count.get(), 40); // 20 * 2

  // Zero-flicker L2.settle
  let countFires = 0;
  const uCount = subscribe(count, () => countFires++, scope);
  l2.settle(() => {
    count.set(40);
  });
  assert.strictEqual(l2.active, false);
  assert.strictEqual(count.get(), 40);
  assert.strictEqual(countFires, 0);
  uCount();

  // 2) Atomic rollback when settle() throws
  const txA = atom(1, { scope: scope });
  const txB = atom(100, { scope: scope });
  let bFires = 0;
  const uTxB = subscribe(txB, () => bFires++, scope);
  const lFail = createOptimisticLayer(scope);
  lFail.update(txA, (v) => v + 10);
  assert.strictEqual(txA.get(), 11);

  assert.throws(() => {
    lFail.settle(() => {
      txA.set(50);
      txB.set(200);
      throw new Error('server-boom');
    });
  }, /server-boom/);

  assert.strictEqual(lFail.active, false);
  assert.strictEqual(txA.get(), 1);
  assert.strictEqual(txB.get(), 100);
  assert.strictEqual(bFires, 0); // no leaked notification on rolled-back unrelated atom
  uTxB();

  // 3) runOptimistic AbortSignal cleanup (mid-flight abort, pre-aborted, post-settle abort immunity)
  const item = atom('idle', { scope: scope });

  // Pre-aborted signal rejects without running fn
  const preAc = new AbortController();
  preAc.abort(new Error('pre-aborted'));
  let preRan = false;
  await assert.rejects(
    runOptimistic(
      scope,
      () => {
        preRan = true;
      },
      { signal: preAc.signal },
    ),
    /pre-aborted/,
  );
  assert.strictEqual(preRan, false);

  // Mid-flight abort reverts layer and aborts tx.signal
  const ac1 = new AbortController();
  let capturedTxSignal: AbortSignal | undefined;
  const pAbort = runOptimistic(
    scope,
    async (tx) => {
      capturedTxSignal = tx.signal;
      tx.update(item, () => 'optimistic');
      assert.strictEqual(item.get(), 'optimistic');
      await new Promise((r) => setTimeout(r, 50));
      return 'never';
    },
    { signal: ac1.signal },
  );
  await new Promise((r) => setTimeout(r, 5));
  ac1.abort(new Error('user-cancel'));
  await assert.rejects(pAbort, /user-cancel/);
  assert.strictEqual(item.get(), 'idle');
  assert.strictEqual(capturedTxSignal?.aborted, true);

  // Post-completion abort listener cleanup: aborting after settle does nothing
  const ac2 = new AbortController();
  const res = await runOptimistic(
    scope,
    async (tx) => {
      tx.update(item, () => 'saving');
      await Promise.resolve();
      return 'saved';
    },
    {
      signal: ac2.signal,
      settle(val) {
        item.set(val);
      },
    },
  );
  assert.strictEqual(res, 'saved');
  assert.strictEqual(item.get(), 'saved');
  ac2.abort(new Error('too-late'));
  assert.strictEqual(item.get(), 'saved');

  // 4) createDraft STM verifyReads conflict & isolation
  const da = atom(10, { scope: scope });
  const db = atom(20, { scope: scope });
  const dsum = computed(() => da.get() + db.get(), { scope: scope });

  const d1 = createDraft(scope);
  d1.set(da, 15);
  assert.strictEqual(d1.get(da), 15);
  assert.strictEqual(d1.get(dsum), 35);
  assert.strictEqual(da.get(), 10); // isolated before commit
  assert.strictEqual(dsum.get(), 30);
  d1.commit({ verifyReads: true });
  assert.strictEqual(d1.closed, true);
  assert.strictEqual(da.get(), 15);
  assert.strictEqual(dsum.get(), 35);

  // Read-set conflict aborts commit with StmConflictError
  const d2 = createDraft(scope);
  const snapA = d2.get(da);
  d2.set(db, snapA + 100);
  da.set(99); // external concurrent modification
  assert.throws(
    () => d2.commit({ verifyReads: true }),
    (err: unknown) => err instanceof StmConflictError && err.code === 'ERR_STM_CONFLICT',
  );
  assert.strictEqual(d2.closed, true);
  assert.strictEqual(db.get(), 20); // live db untouched
  assert.throws(() => d2.get(da), /Closed draft/);

  // Draft discard + base: 'committed' vs 'effective'
  const dOptLayer = createOptimisticLayer(scope);
  dOptLayer.update(da, (v) => v + 1); // effective 100, committed 99
  const dCommitted = createDraft(scope, { base: 'committed' });
  const dEffective = createDraft(scope, { base: 'effective' });
  assert.strictEqual(dCommitted.get(da), 99);
  assert.strictEqual(dEffective.get(da), 100);
  dCommitted.discard();
  dEffective.discard();
  dOptLayer.revert();

  // 5) createCollection 500-step randomized fuzz vs brute-force filter+sort+slice + reactive computed(topK(25)[0])
  interface Row {
    id: number;
    score: number;
    active: boolean;
    tag: string;
  }

  const rng = mulberry32(0x20261205);
  const ref = new Map<number, Row>();
  const initialRows: Row[] = [];
  for (let i = 0; i < 80; i++) {
    const row: Row = {
      id: i,
      score: Math.floor(rng() * 100),
      active: rng() < 0.7,
      tag: `init-${i}`,
    };
    ref.set(row.id, row);
    initialRows.push(row);
  }

  const compare = (a: Row, b: Row): number => b.score - a.score;
  const filter = (r: Row): boolean => r.active;
  const col = createCollection<Row, number>({
    scope,
    getId: (r) => r.id,
    compare,
    filter,
    initial: initialRows,
  });

  const top25 = col.topK(25);
  const leaderWatched = computed(() => col.topK(25).get()[0], { scope: scope });
  const leaderUnwatched = computed(() => col.topK(25).get()[0], { scope: scope });
  const topHigh = col.topK(10, { filter: (r) => r.score >= 60 });

  let lastTop25: readonly Row[] = top25.get();
  let lastLeader: Row | undefined = leaderWatched.get();
  const uTop25 = top25.subscribe((v) => {
    lastTop25 = v;
  });
  const uLeader = leaderWatched.subscribe((v) => {
    lastLeader = v;
  });

  const bruteTopK = (k: number, extra?: (r: Row) => boolean): Row[] => {
    const arr: Row[] = [];
    for (const r of ref.values()) {
      if (r.active && (extra === undefined || extra(r))) arr.push(r);
    }
    arr.sort((a, b) => b.score - a.score || a.id - b.id);
    return arr.slice(0, k);
  };

  const assertCollectionMatches = (step: number): void => {
    let activeCount = 0;
    for (const r of ref.values()) if (r.active) activeCount++;
    assert.strictEqual(col.size, ref.size, `step ${step}: size mismatch`);
    assert.strictEqual(col.indexedSize, activeCount, `step ${step}: indexedSize mismatch`);

    const exp25 = bruteTopK(25);
    assert.deepStrictEqual(col.getTopK(25), exp25, `step ${step}: getTopK(25) mismatch`);
    assert.deepStrictEqual(top25.get(), exp25, `step ${step}: top25.get() mismatch`);
    assert.deepStrictEqual(lastTop25, exp25, `step ${step}: subscribed top25 mismatch`);

    assert.strictEqual(
      Object.is(leaderWatched.get(), exp25[0]),
      true,
      `step ${step}: watched leader mismatch`,
    );
    assert.strictEqual(
      Object.is(leaderUnwatched.get(), exp25[0]),
      true,
      `step ${step}: unwatched leader mismatch`,
    );
    assert.strictEqual(
      Object.is(lastLeader, exp25[0]),
      true,
      `step ${step}: subscribed leader mismatch`,
    );

    if (step % 25 === 0) {
      const expHigh = bruteTopK(10, (r) => r.score >= 60);
      assert.deepStrictEqual(topHigh.get(), expHigh, `step ${step}: filtered topHigh mismatch`);
    }
  };

  assertCollectionMatches(0);

  const MAX_ID = 140;
  for (let step = 1; step <= 500; step++) {
    const op = rng();
    if (step === 250) {
      // Clear and verify empty state mid-fuzz
      ref.clear();
      col.clear();
    } else if (op < 0.25) {
      // upsert (new or existing ID, frequent score ties in [0..99])
      const id = Math.floor(rng() * MAX_ID);
      const row: Row = {
        id,
        score: Math.floor(rng() * 100),
        active: rng() < 0.65,
        tag: `u-${step}`,
      };
      ref.set(id, row);
      col.upsert(row);
    } else if (op < 0.55) {
      // update existing or non-existing ID (score change, active toggle, or metadata-only tie replace)
      const id = Math.floor(rng() * MAX_ID);
      const prev = ref.get(id);
      const mode = rng();
      if (mode < 0.34) {
        const patch = { score: Math.floor(rng() * 100) };
        const ok = col.update(id, patch);
        assert.strictEqual(ok, prev !== undefined);
        if (prev !== undefined) ref.set(id, { ...prev, ...patch });
      } else if (mode < 0.67) {
        const ok = col.update(id, (p) => ({ ...p, active: !p.active }));
        assert.strictEqual(ok, prev !== undefined);
        if (prev !== undefined) ref.set(id, { ...prev, active: !prev.active });
      } else {
        const patch = { tag: `m-${step}` }; // same score, in-place replace
        const ok = col.update(id, patch);
        assert.strictEqual(ok, prev !== undefined);
        if (prev !== undefined) ref.set(id, { ...prev, ...patch });
      }
    } else if (op < 0.72) {
      // delete
      const id = Math.floor(rng() * MAX_ID);
      const existed = ref.delete(id);
      assert.strictEqual(col.delete(id), existed);
    } else if (op < 0.86) {
      // upsertMany
      const countMany = 1 + Math.floor(rng() * 10);
      const rows: Row[] = [];
      for (let j = 0; j < countMany; j++) {
        const id = Math.floor(rng() * MAX_ID);
        const row: Row = {
          id,
          score: Math.floor(rng() * 100),
          active: rng() < 0.7,
          tag: `b-${step}-${j}`,
        };
        ref.set(id, row);
        rows.push(row);
      }
      col.upsertMany(rows);
    } else {
      // batched mixed mutations (including mid-batch topK pull)
      batch(() => {
        for (let j = 0; j < 4; j++) {
          const id = Math.floor(rng() * MAX_ID);
          if (j === 2) {
            // Pull mid-batch to exercise syncSilent + subsequent write in same batch
            top25.get();
          }
          if (rng() < 0.5) {
            const row: Row = {
              id,
              score: Math.floor(rng() * 100),
              active: rng() < 0.7,
              tag: `bt-${step}-${j}`,
            };
            ref.set(id, row);
            col.insert(row);
          } else {
            const existed = ref.delete(id);
            assert.strictEqual(col.delete(id), existed);
          }
        }
      }, scope);
    }

    assertCollectionMatches(step);
  }

  uTop25();
  uLeader();
}

// ---------------------------------------------------------------------------
// Runner
// ---------------------------------------------------------------------------
interface Suite {
  readonly id: number;
  readonly name: string;
  readonly fn: () => void | Promise<void>;
}

const SUITES: readonly Suite[] = [
  {
    id: 1,
    name: 'Basic atom/computed/subscribe/batch + return + setValue(fn)',
    fn: test01BasicCore,
  },
  { id: 2, name: 'Deep diamond glitch-freedom', fn: test02DeepDiamondGlitchFree },
  {
    id: 3,
    name: 'Multi-level Early Cutoff + mid-batch sync pull (0 swallowed)',
    fn: test03EarlyCutoffAndMidBatchPull,
  },
  { id: 4, name: 'Dynamic branch switching (cond ? a : b)', fn: test04DynamicBranchSwitching },
  { id: 5, name: 'set(undefined), NaN, -0/+0, custom equals', fn: test05EdgeValuesAndCustomEquals },
  {
    id: 6,
    name: 'Cycle detection (A -> B -> A throws & recovers)',
    fn: test06CycleDetectionAndRecovery,
  },
  { id: 7, name: 'Exception-safe flush recovery', fn: test07ExceptionSafeFlushRecovery },
  {
    id: 8,
    name: 'SSR multi-scope isolation + out-of-order hydrate/dehydrate + pending delete',
    fn: test08SsrIsolationAndHydration,
  },
  {
    id: 9,
    name: 'Gate 10: 3-hop computed chain unsub WeakRef closure-token GC',
    fn: test09Gate10ComputedChainUnsubGC,
  },
  {
    id: 10,
    name: 'Gate 11: Unwatched computed WeakRef closure-token GC + live accuracy',
    fn: test10Gate11UnwatchedComputedGC,
  },
  {
    id: 11,
    name: 'Gate 12: C1->a->C2(a)->a & 20-item loop zero duplicate links',
    fn: test11Gate12ZeroDuplicateLinks,
  },
  {
    id: 12,
    name: 'Gate 13: ObjectStore setKey+get immutability + field(k) w/ OptimisticLayer',
    fn: test12Gate13ObjectStoreImmutabilityAndFieldOptimistic,
  },
  {
    id: 13,
    name: 'Gate 14: subscribe(focus(...)) + early cutoff + createAtomMap eviction',
    fn: test13Gate14OpticsFocusAndAtomMapEviction,
  },
  {
    id: 14,
    name: 'Gate 15: Sparse 5/1,000 ObjectStore lazy keys & O(1) swap-remove prune',
    fn: test14Gate15SparseObjectStoreLazyKeys,
  },
  {
    id: 15,
    name: 'Gate 16a: createDeepStore zero Proxies + Date/Map/Set/frozen + SelectorStabilizer',
    fn: test15Gate16aDeepStoreAndSelectorStabilizer,
  },
  {
    id: 16,
    name: 'Gate 16b: OptimisticLayer + runOptimistic AbortSignal + createDraft STM + Collection 500-step fuzz',
    fn: test16Gate16bTransactionsAndCollectionFuzz,
  },
  {
    id: 17,
    name: 'Protocol: fromExternalSource + createSyncBridge + attachInspector + error/settle regressions',
    fn: test17ProtocolAndInstrumentation,
  },
  {
    id: 18,
    name: 'React 19: ScopeProvider + useSignal + useDeferredSignal + useSelector (SSR + client DOM)',
    fn: test18React19RuntimeHooks,
  },
  {
    id: 19,
    name: 'Edge cases: optics DeepPath/arrays/_lift + collections ID/keys/STM + object/compat traps',
    fn: test19OpticsCollectionsObjectCompatEdgeCases,
  },
  {
    id: 20,
    name: 'Conformance: shared spec/conformance.json cross-language parity with Rust zwire',
    fn: test20CrossLanguageConformanceSpec,
  },
  {
    id: 21,
    name: 'Fuzz: 400-step differential 1-dep<->N-dep DAG + batch + optimistic rebase/settle + sub churn oracle',
    fn: test21DifferentialReactiveGraphFuzz,
  },
  {
    id: 22,
    name: 'Vue 3: ScopeProvider + useSignal + useAtom + useSelector (SSR + hydration + client DOM)',
    fn: test22Vue3Adapter,
  },
  {
    id: 23,
    name: 'Solid 2: ScopeProvider + useSignal + useSelector (SSR + client DOM, dev diagnostics)',
    fn: test23Solid2Adapter,
  },
  {
    id: 24,
    name: 'Svelte 5: provideScope + useSignal + useAtom + useSelector + stores (SSR + hydration + client DOM)',
    fn: test24Svelte5Adapter,
  },
  {
    id: 25,
    name: 'Core child scopes, peek, lenses, resources and graph snapshots',
    fn: testCorePrimitives,
  },
  {
    id: 26,
    name: 'Fuzz: 28-layer exception-injecting deep diamond O(V+E) recovery + hook/subscriber isolation',
    fn: test26ExceptionDiamondFuzz,
  },
  {
    id: 27,
    name: 'Fuzz: 400-step composite ObjectStore + field + deleteKey + OptimisticLayer + STM Draft oracle',
    fn: test27CompositeStoreTxFuzz,
  },
  {
    id: 28,
    name: 'Wire Protocol v5: opt-in envelope, capability negotiation, seq/resume, ACK/NACK settle, heartbeat & WS frame adapter',
    fn: test28WireProtocolV5,
  },
  {
    id: 29,
    name: 'Chaos: WebSocket fault-injection (drop, reorder, duplicate, eviction snapshot, reconnect storm, ACK/NACK, heartbeat)',
    fn: test29WsFaultInjectionChaos,
  },
  {
    id: 30,
    name: 'Soak: v0.5.0 API freeze export verification + rapid scope/tx/collection/session create-dispose GC soak',
    fn: test30ApiFreezeAndSoak,
  },
  {
    id: 31,
    name: 'Computed errors: consumer catch, caching, transient retry, surfacing + 160-graph differential fuzz',
    fn: test31ComputedErrors,
  },
  {
    id: 32,
    name: 'Protocol recovery: server restart & log identity, ack/nack commit rules, throwing observers',
    fn: test32ProtocolRecovery,
  },
  {
    id: 33,
    name: 'Protocol simulation: 60 seeds of drops, reordering, reconnects, restarts, acks/nacks & throwing observers',
    fn: test33RecoverySimulation,
  },
  {
    id: 34,
    name: 'Leaks: early disposal releases owner, scope, store, selector, collection & AtomMap entries',
    fn: test34Leaks,
  },
  {
    id: 35,
    name: 'Scaling: bounded work per write, layer update, settle, row mount and sync lookup',
    fn: test35Scaling,
  },
  {
    id: 36,
    name: 'Scope version: every change site is counted, external sources stay out, model fuzz',
    fn: test36ScopeVersion,
  },
  {
    id: 37,
    name: 'Wire authority: one log for all clients, exactly-once retries, refusals, model fuzz',
    fn: test37WireAuthority,
  },
];

async function main(): Promise<void> {
  const runtime = IS_BUN
    ? `Bun ${(globalThis as unknown as { Bun: { version: string } }).Bun.version} (JSC)`
    : `Node ${process.version} (V8 ${process.versions.v8})`;
  console.log(`\nRunning @zwire/core ${SUITES.length}-suite test suite on ${runtime}...\n`);

  let passed = 0;
  const failures: { suite: Suite; err: unknown }[] = [];

  for (const suite of SUITES) {
    const t0 = performance.now();
    try {
      await suite.fn();
      const dt = (performance.now() - t0).toFixed(1);
      passed++;
      console.log(
        `  PASS [${String(suite.id).padStart(2, ' ')}/${SUITES.length}] ${suite.name} (${dt}ms)`,
      );
    } catch (err) {
      const dt = (performance.now() - t0).toFixed(1);
      failures.push({ suite, err });
      console.error(
        `  FAIL [${String(suite.id).padStart(2, ' ')}/${SUITES.length}] ${suite.name} (${dt}ms)`,
      );
      console.error(err);
    }
  }

  console.log(`\nSummary (${runtime}): ${passed}/${SUITES.length} passed.`);
  if (failures.length > 0) {
    process.exitCode = 1;
  }
}

await main();
