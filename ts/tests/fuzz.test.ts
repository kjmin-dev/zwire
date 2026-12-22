import assert from 'node:assert/strict';
import {
  createScope,
  onUnwatched,
  onWatched,
  type Atom,
  type Computed,
  type Unsubscribe,
  atom,
  batch,
  computed,
} from '../packages/core/src/index.ts';
import {
  StmConflictError,
  createDraft,
  createOptimisticLayer,
  type OptimisticLayer,
} from '../packages/core/src/tx/index.ts';
import { createObjectStore } from '../packages/core/src/store/index.ts';

function createRng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
}

interface OracleIntent {
  atomIdx: number;
  kind: 'add' | 'mul';
  arg: number;
}

interface ActiveLayer {
  layer: OptimisticLayer;
  intents: OracleIntent[];
}

interface SubState {
  unsub: Unsubscribe;
  lastSeen: number;
  calls: number;
}

export function test21DifferentialReactiveGraphFuzz(): void {
  const rng = createRng(0x5eed_cafe);
  const scope = createScope();

  // 6 base atoms (0..3 numeric values, 4..5 dynamic branch selectors)
  const committed = [1, 2, 3, 4, 0, 1];
  const atoms: Atom<number>[] = committed.map((v) => atom(v, { scope: scope }));

  const layers: ActiveLayer[] = [];

  function oracleEffective(idx: number): number {
    let val = committed[idx]!;
    for (let i = 0; i < layers.length; i++) {
      const intents = layers[i]!.intents;
      for (let j = 0; j < intents.length; j++) {
        const it = intents[j]!;
        if (it.atomIdx === idx) {
          val = it.kind === 'add' ? val + it.arg : val * it.arg;
        }
      }
    }
    return val;
  }

  // Multi-layer DAG mixing diamonds, early-cutoff modulo nodes, and dynamic branches:
  // Layer 1 (4 nodes)
  const c0 = computed(() => atoms[0]!.get() + atoms[1]!.get(), { scope: scope });
  const c1 = computed(() => atoms[1]!.get() * 2 - atoms[2]!.get(), { scope: scope });
  const c2 = computed(() => (atoms[2]!.get() + atoms[3]!.get()) & 3, { scope: scope }); // frequent early cutoff
  const c3 = computed(() => (atoms[4]!.get() % 2 === 0 ? atoms[0]!.get() : atoms[3]!.get()), {
    scope: scope,
  });

  // Layer 2 (4 nodes: diamonds + dynamic branch switching over Layer 1)
  const c4 = computed(() => c0.get() + c1.get(), { scope: scope });
  const c5 = computed(
    () => (atoms[5]!.get() % 2 === 0 ? c0.get() + c2.get() : c1.get() + c3.get()),
    { scope: scope },
  );
  const c6 = computed(() => (c2.get() >= 2 ? c3.get() * 3 : c0.get() - c3.get()), { scope: scope });
  const c7 = computed(() => (c4.get() + c5.get()) % 7, { scope: scope }); // early cutoff diamond join

  // Layer 3 (4 top-level outputs)
  const c8 = computed(() => c4.get() + c6.get() + c7.get(), { scope: scope });
  const c9 = computed(() => (atoms[4]!.get() % 3 === 0 ? c5.get() : c6.get()) + c7.get(), {
    scope: scope,
  });
  const c10 = computed(() => c8.get() - c9.get(), { scope: scope });
  const c11 = computed(() => (c7.get() === 0 ? atoms[2]!.get() : c8.get() + c10.get()), {
    scope: scope,
  });

  // Layer 4 (4 single-root fast-path & 1-dep <-> N-dep dynamic branch computeds)
  const c12 = computed(() => atoms[0]!.get() * 3, { scope: scope });
  const c13 = computed(() => c12.get() + 7, { scope: scope });
  const c14 = computed(
    () => {
      const sel = atoms[4]!.get();
      return sel % 3 === 0 ? sel : sel + atoms[0]!.get() + c13.get();
    },
    { scope: scope },
  );
  const c15 = computed(() => (c13.get() % 2 === 0 ? c13.get() : c13.get() + c14.get()), {
    scope: scope,
  });

  const computeds: Computed<number>[] = [
    c0,
    c1,
    c2,
    c3,
    c4,
    c5,
    c6,
    c7,
    c8,
    c9,
    c10,
    c11,
    c12,
    c13,
    c14,
    c15,
  ];

  function computeOracle(): number[] {
    const a0 = oracleEffective(0);
    const a1 = oracleEffective(1);
    const a2 = oracleEffective(2);
    const a3 = oracleEffective(3);
    const a4 = oracleEffective(4);
    const a5 = oracleEffective(5);

    const o0 = a0 + a1;
    const o1 = a1 * 2 - a2;
    const o2 = (a2 + a3) & 3;
    const o3 = a4 % 2 === 0 ? a0 : a3;

    const o4 = o0 + o1;
    const o5 = a5 % 2 === 0 ? o0 + o2 : o1 + o3;
    const o6 = o2 >= 2 ? o3 * 3 : o0 - o3;
    const o7 = (o4 + o5) % 7;

    const o8 = o4 + o6 + o7;
    const o9 = (a4 % 3 === 0 ? o5 : o6) + o7;
    const o10 = o8 - o9;
    const o11 = o7 === 0 ? a2 : o8 + o10;

    const o12 = a0 * 3;
    const o13 = o12 + 7;
    const o14 = a4 % 3 === 0 ? a4 : a4 + a0 + o13;
    const o15 = o13 % 2 === 0 ? o13 : o13 + o14;

    return [o0, o1, o2, o3, o4, o5, o6, o7, o8, o9, o10, o11, o12, o13, o14, o15];
  }

  // Active subscriptions keyed by computed index
  const subs = new Map<number, SubState>();

  function verifyAll(step: number): void {
    const expected = computeOracle();
    // Verify all active subscribers observed the exact oracle value without missing notifications
    for (const [idx, sub] of subs) {
      assert.strictEqual(
        sub.lastSeen,
        expected[idx],
        `step ${step}: subscriber on c${idx} saw ${sub.lastSeen}, expected ${expected[idx]}`,
      );
    }
    // Verify all watched AND unwatched computeds match oracle
    for (let i = 0; i < computeds.length; i++) {
      assert.strictEqual(
        computeds[i]!.get(),
        expected[i],
        `step ${step}: computed c${i}.get() drifted from oracle`,
      );
    }
  }

  for (let step = 0; step < 400; step++) {
    const action = rng() % 10;

    if (action <= 2) {
      // Single committed atom write
      const idx = rng() % atoms.length;
      const nextVal = (rng() % 21) - 10;
      committed[idx] = nextVal;
      atoms[idx]!.set(nextVal);
    } else if (action <= 4) {
      // Batched multi-atom writes (glitch-freedom check: each subscriber fires at most once per batch)
      const beforeCalls = new Map<number, number>();
      for (const [idx, s] of subs) beforeCalls.set(idx, s.calls);

      const writes = 2 + (rng() % 4);
      batch(() => {
        for (let w = 0; w < writes; w++) {
          const idx = rng() % atoms.length;
          const nextVal = (rng() % 21) - 10;
          committed[idx] = nextVal;
          atoms[idx]!.set(nextVal);
        }
      }, scope);

      for (const [idx, s] of subs) {
        const delta = s.calls - (beforeCalls.get(idx) ?? 0);
        assert.ok(
          delta <= 1,
          `step ${step}: glitch detected on c${idx} (${delta} notifications in one batch)`,
        );
      }
    } else if (action <= 6) {
      // Toggle subscription on a computed node (watched <-> unwatched churn)
      const idx = rng() % computeds.length;
      const existing = subs.get(idx);
      if (existing !== undefined) {
        existing.unsub();
        subs.delete(idx);
      } else {
        const currentVal = computeds[idx]!.get();
        const state: SubState = {
          unsub: () => {},
          lastSeen: currentVal,
          calls: 0,
        };
        state.unsub = computeds[idx]!.subscribe((v) => {
          state.lastSeen = v;
          state.calls++;
        });
        subs.set(idx, state);
      }
    } else if (action === 7 && layers.length < 4) {
      // Push a new optimistic layer with 1-2 intents
      const layer = createOptimisticLayer(scope);
      const intents: OracleIntent[] = [];
      const n = 1 + (rng() % 2);
      for (let i = 0; i < n; i++) {
        const atomIdx = rng() % 4; // numeric atoms 0..3
        if ((rng() & 1) === 0) {
          const arg = (rng() % 7) - 3;
          intents.push({ atomIdx, kind: 'add', arg });
          layer.update(atoms[atomIdx]!, (v) => v + arg);
        } else {
          const arg = (rng() % 3) - 1; // -1, 0, 1 (bounded growth)
          intents.push({ atomIdx, kind: 'mul', arg });
          layer.update(atoms[atomIdx]!, (v) => v * arg);
        }
      }
      layers.push({ layer, intents });
    } else if (action === 8 && layers.length > 0) {
      // Surgical revert of an arbitrary active optimistic layer
      const pick = rng() % layers.length;
      const removed = layers.splice(pick, 1)[0]!;
      removed.layer.revert();
    } else if (action === 9 && layers.length > 0) {
      // Atomic settle of an active optimistic layer with new committed server values
      const pick = rng() % layers.length;
      const target = layers.splice(pick, 1)[0]!;
      const updates: [number, number][] = [];
      const seenIdx = new Set<number>();
      for (const it of target.intents) {
        if (!seenIdx.has(it.atomIdx)) {
          seenIdx.add(it.atomIdx);
          updates.push([it.atomIdx, (rng() % 15) - 7]);
        }
      }
      target.layer.settle(() => {
        for (const [idx, val] of updates) {
          committed[idx] = val;
          atoms[idx]!.set(val);
        }
      });
    }

    verifyAll(step);
  }

  // Clean teardown
  while (layers.length > 0) {
    layers.pop()!.layer.revert();
  }
  verifyAll(400);
  for (const sub of subs.values()) sub.unsub();
  subs.clear();
  verifyAll(401);
}

export function test26ExceptionDiamondFuzz(): void {
  const rng = createRng(0xbad_d1a0);
  const scope = createScope();
  const MOD = 1_000_003;
  const DEPTH = 28;
  const TOTAL_COMPUTEDS = 1 + DEPTH * 3; // 85 nodes -> 2^28 paths

  const root = atom(1, { scope: scope });
  let failCompute = false;
  let failEquals = false;
  let failWatch = false;
  let failUnwatch = false;
  let failSub = false;
  let evals = 0;

  const gate = computed(
    () => {
      evals++;
      const v = root.get();
      if (failCompute) throw new Error('fuzz-compute-boom');
      return v;
    },
    {
      equals(a, b) {
        if (failEquals) throw new Error('fuzz-equals-boom');
        return Object.is(a, b);
      },
      scope: scope,
    },
  );

  let prev: Computed<number> = gate;
  for (let i = 0; i < DEPTH; i++) {
    const p = prev;
    const left = computed(
      () => {
        evals++;
        return (p.get() + 1) % MOD;
      },
      { scope: scope },
    );
    const right = computed(
      () => {
        evals++;
        return (p.get() + 2) % MOD;
      },
      { scope: scope },
    );
    prev = computed(
      () => {
        evals++;
        return (left.get() + right.get()) % MOD;
      },
      { scope: scope },
    );
  }

  function oracleDiamond(base: number): number {
    let cur = base;
    for (let i = 0; i < DEPTH; i++) {
      const l = (cur + 1) % MOD;
      const r = (cur + 2) % MOD;
      cur = (l + r) % MOD;
    }
    return cur;
  }

  let healthyVal = prev.get();
  let healthyCalls = 0;
  let unsubHealthy: Unsubscribe | undefined = prev.subscribe((v) => {
    healthyVal = v;
    healthyCalls++;
  });
  let unsubThrowing: Unsubscribe | undefined = prev.subscribe(() => {
    if (failSub) throw new Error('fuzz-sub-boom');
  });

  // Watch/unwatch hook target
  const hookAtom = atom(10, { scope: scope });
  const stopW = onWatched(hookAtom, () => {
    if (failWatch) throw new Error('fuzz-watch-boom');
  });
  const stopU = onUnwatched(hookAtom, () => {
    if (failUnwatch) throw new Error('fuzz-unwatch-boom');
  });
  const hookComputed = computed(() => hookAtom.get() * 2, { scope: scope });

  let expectedRoot = 1;
  let poisoned = false;

  for (let step = 0; step < 120; step++) {
    const mode = rng() % 6;

    if (mode === 0) {
      // Inject computed failure over 28-layer diamond, then verify O(V+E) recovery
      expectedRoot++;
      failCompute = true;
      assert.throws(() => root.set(expectedRoot), /fuzz-compute-boom/);
      poisoned = true;

      failCompute = false;
      expectedRoot++;
      evals = 0;
      const beforeHealthy = healthyCalls;
      const t0 = performance.now();
      root.set(expectedRoot);
      const dt = performance.now() - t0;
      const expected = oracleDiamond(expectedRoot);
      assert.strictEqual(
        evals <= TOTAL_COMPUTEDS,
        true,
        `step ${step}: O(2^D) blowup evals=${evals}`,
      );
      assert.strictEqual(dt < 100, true, `step ${step}: recovery took ${dt.toFixed(1)}ms`);
      assert.strictEqual(prev.get(), expected);
      assert.strictEqual(healthyVal, expected);
      assert.strictEqual(healthyCalls, beforeHealthy + 1);
      poisoned = false;
    } else if (mode === 1) {
      // Inject custom equals failure and recover cleanly
      expectedRoot++;
      failEquals = true;
      assert.throws(() => root.set(expectedRoot), /fuzz-equals-boom/);
      failEquals = false;
      expectedRoot++;
      evals = 0;
      root.set(expectedRoot);
      assert.strictEqual(evals <= TOTAL_COMPUTEDS, true);
      assert.strictEqual(healthyVal, oracleDiamond(expectedRoot));
    } else if (mode === 2) {
      // Throwing subscriber must never poison sibling subscribers or subsequent flushes
      expectedRoot++;
      failSub = true;
      const beforeHealthy = healthyCalls;
      assert.throws(() => root.set(expectedRoot), /fuzz-sub-boom/);
      assert.strictEqual(healthyCalls, beforeHealthy + 1);
      assert.strictEqual(healthyVal, oracleDiamond(expectedRoot));
      failSub = false;
    } else if (mode === 3) {
      // Toggle onWatched/onUnwatched failure with rollback check
      failWatch = true;
      assert.throws(() => hookComputed.subscribe(() => {}), /fuzz-watch-boom/);
      failWatch = false;
      const stopOk = hookComputed.subscribe(() => {});
      failUnwatch = true;
      assert.throws(() => stopOk(), /fuzz-unwatch-boom/);
      failUnwatch = false;
    } else if (mode === 4) {
      // Unwatch & re-watch diamond root under churn
      if (unsubHealthy !== undefined) {
        unsubHealthy();
        unsubHealthy = undefined;
      }
      if (unsubThrowing !== undefined) {
        unsubThrowing();
        unsubThrowing = undefined;
      }
      expectedRoot++;
      root.set(expectedRoot);
      const expected = oracleDiamond(expectedRoot);
      assert.strictEqual(prev.get(), expected);
      healthyVal = prev.get();
      unsubHealthy = prev.subscribe((v) => {
        healthyVal = v;
        healthyCalls++;
      });
      unsubThrowing = prev.subscribe(() => {
        if (failSub) throw new Error('fuzz-sub-boom');
      });
    } else {
      // Normal batch progression verifying no residual poisoned state
      assert.strictEqual(poisoned, false);
      expectedRoot += 1 + (rng() % 5);
      const beforeHealthy = healthyCalls;
      evals = 0;
      root.set(expectedRoot);
      const expected = oracleDiamond(expectedRoot);
      assert.strictEqual(evals <= TOTAL_COMPUTEDS, true);
      assert.strictEqual(prev.get(), expected);
      assert.strictEqual(healthyVal, expected);
      assert.strictEqual(healthyCalls, beforeHealthy + 1);
    }
  }

  unsubHealthy?.();
  unsubThrowing?.();
  stopW();
  stopU();
}

type StoreKey = 'k0' | 'k1' | 'k2' | 'k3';
const STORE_KEYS: readonly StoreKey[] = ['k0', 'k1', 'k2', 'k3'];

interface StoreOracleIntent {
  key: StoreKey;
  kind: 'add' | 'mul';
  arg: number;
  rejectOnUndefined?: boolean;
}

interface ActiveStoreLayer {
  layer: OptimisticLayer;
  intents: StoreOracleIntent[];
}

export function test27CompositeStoreTxFuzz(): void {
  const rng = createRng(0x5704_ec0d);
  const scope = createScope();

  let oracleCommitted: Record<string, number> = { k0: 1, k1: 2, k2: 3, k3: 4 };
  const store = createObjectStore<Record<string, number | undefined>>(scope, {
    ...oracleCommitted,
  });
  const fields: Record<StoreKey, Atom<number | undefined>> = {
    k0: store.field('k0'),
    k1: store.field('k1'),
    k2: store.field('k2'),
    k3: store.field('k3'),
  };
  const layers: ActiveStoreLayer[] = [];

  function oracleEffectiveSnapshot(): Record<string, number | undefined> {
    const out: Record<string, number | undefined> = { ...oracleCommitted };
    for (let i = 0; i < layers.length; i++) {
      const intents = layers[i]!.intents;
      for (let j = 0; j < intents.length; j++) {
        const it = intents[j]!;
        const base = out[it.key] ?? 0;
        out[it.key] = it.kind === 'add' ? base + it.arg : base * it.arg;
      }
    }
    return out;
  }

  let rootSnap = store.get();
  const unsubRoot = store.subscribe((s) => {
    rootSnap = s;
  });
  const presenceSeen: Record<StoreKey, boolean> = {
    k0: 'k0' in store.get(),
    k1: 'k1' in store.get(),
    k2: 'k2' in store.get(),
    k3: 'k3' in store.get(),
  };
  const unsubPresence = STORE_KEYS.map((k) =>
    store.subscribeField(
      (s) => k in s,
      (v) => {
        presenceSeen[k] = v;
      },
    ),
  );

  function verifyAll(step: number): void {
    const eff = oracleEffectiveSnapshot();
    const cur = store.get();
    for (const k of STORE_KEYS) {
      const expHas = Object.hasOwn(eff, k);
      assert.strictEqual(
        Object.hasOwn(cur, k),
        expHas,
        `step ${step}: store.get() hasOwn(${k}) mismatch`,
      );
      assert.strictEqual(cur[k], eff[k], `step ${step}: store.get().${k} mismatch`);
      assert.strictEqual(fields[k].get(), eff[k], `step ${step}: field(${k}).get() mismatch`);
      assert.strictEqual(
        Object.hasOwn(rootSnap, k),
        expHas,
        `step ${step}: root subscriber snapshot hasOwn(${k}) mismatch`,
      );
      assert.strictEqual(
        rootSnap[k],
        eff[k],
        `step ${step}: root subscriber snapshot.${k} mismatch`,
      );
      assert.strictEqual(
        presenceSeen[k],
        expHas,
        `step ${step}: subscribeField presence(${k}) mismatch`,
      );
    }

    // Verify committed snapshot via committed-base Draft
    const d = createDraft(scope, { base: 'committed' });
    const comm = d.get(store);
    d.discard();
    for (const k of STORE_KEYS) {
      assert.strictEqual(
        Object.hasOwn(comm, k),
        Object.hasOwn(oracleCommitted, k),
        `step ${step}: committed snapshot hasOwn(${k}) mismatch`,
      );
      assert.strictEqual(
        comm[k],
        oracleCommitted[k],
        `step ${step}: committed snapshot.${k} mismatch`,
      );
    }
  }

  for (let step = 0; step < 400; step++) {
    const op = rng() % 11;
    const key = STORE_KEYS[rng() % STORE_KEYS.length]!;
    const val = (rng() % 21) - 10;

    if (op <= 1) {
      // setKey
      const nextCommitted = { ...oracleCommitted, [key]: val };
      try {
        store.setKey(key, val);
        oracleCommitted = nextCommitted;
      } catch (err) {
        assert.match((err as Error).message, /reject-undefined/);
      }
    } else if (op === 2) {
      // deleteKey (including rejecting optimistic updater case!)
      const hasReject = layers.some((l) =>
        l.intents.some((it) => it.key === key && it.rejectOnUndefined),
      );
      if (hasReject && Object.hasOwn(oracleCommitted, key)) {
        assert.throws(() => store.deleteKey(key), /reject-undefined/);
      } else {
        store.deleteKey(key);
        delete oracleCommitted[key];
      }
    } else if (op === 3) {
      // direct field(key).set(val)
      const nextCommitted = { ...oracleCommitted, [key]: val };
      try {
        fields[key].set(val);
        oracleCommitted = nextCommitted;
      } catch (err) {
        assert.match((err as Error).message, /reject-undefined/);
      }
    } else if (op === 4) {
      // full store.set() replace
      const nextObj: Record<string, number> = {};
      for (const k of STORE_KEYS) {
        if ((rng() & 3) !== 0) nextObj[k] = (rng() % 19) - 9;
      }
      const blocksDelete = layers.some((l) =>
        l.intents.some((it) => it.rejectOnUndefined && !Object.hasOwn(nextObj, it.key)),
      );
      if (!blocksDelete) {
        store.set(nextObj);
        oracleCommitted = nextObj;
      }
    } else if (op <= 6 && layers.length < 3) {
      // Push OptimisticLayer with 1-2 intents on store.field()
      const layer = createOptimisticLayer(scope);
      const intents: StoreOracleIntent[] = [];
      const count = 1 + (rng() % 2);
      for (let i = 0; i < count; i++) {
        const tk = STORE_KEYS[rng() % STORE_KEYS.length]!;
        const kind = (rng() & 1) === 0 ? 'add' : 'mul';
        const arg = kind === 'add' ? (rng() % 7) - 3 : (rng() % 3) - 1;
        const rejectOnUndefined = rng() % 5 === 0 && Object.hasOwn(oracleCommitted, tk);
        intents.push({ key: tk, kind, arg, rejectOnUndefined });
        layer.update(fields[tk], (prev) => {
          if (rejectOnUndefined && prev === undefined) throw new Error('reject-undefined');
          const b = prev ?? 0;
          return kind === 'add' ? b + arg : b * arg;
        });
      }
      layers.push({ layer, intents });
    } else if (op === 7 && layers.length > 0) {
      // Surgical revert
      const pick = rng() % layers.length;
      const removed = layers.splice(pick, 1)[0]!;
      removed.layer.revert();
    } else if (op === 8 && layers.length > 0) {
      // Settle (25% failing rollback check, 75% clean atomic settle)
      const pick = rng() % layers.length;
      const target = layers.splice(pick, 1)[0]!;
      const shouldFail = (rng() & 3) === 0;
      const patchKey = STORE_KEYS[rng() % STORE_KEYS.length]!;
      const patchVal = (rng() % 15) - 7;
      const hasReject = layers.some((l) =>
        l.intents.some((it) => it.key === patchKey && it.rejectOnUndefined),
      );
      if (shouldFail) {
        assert.throws(() => {
          target.layer.settle(() => {
            if (!hasReject) store.setKey(patchKey, patchVal);
            throw new Error('store-fuzz-settle-fail');
          });
        }, /store-fuzz-settle-fail/);
      } else if (!hasReject) {
        target.layer.settle(() => {
          store.setKey(patchKey, patchVal);
        });
        oracleCommitted = { ...oracleCommitted, [patchKey]: patchVal };
      } else {
        target.layer.revert();
      }
    } else {
      // STM Draft: committed vs effective, verifyReads conflict & clean commit
      const baseMode = (rng() & 1) === 0 ? 'committed' : 'effective';
      const draft = createDraft(scope, { base: baseMode });
      const readKey = STORE_KEYS[rng() % STORE_KEYS.length]!;
      const beforeEff = oracleEffectiveSnapshot();
      const draftRead = draft.get(store)[readKey];
      const expectedRead = baseMode === 'committed' ? oracleCommitted[readKey] : beforeEff[readKey];
      assert.strictEqual(draftRead, expectedRead, `step ${step}: draft(${baseMode}) read mismatch`);

      const writeKey = STORE_KEYS[rng() % STORE_KEYS.length]!;
      const doDelete = (rng() & 3) === 0;
      if (doDelete) {
        draft.run(() => store.deleteKey(writeKey));
      } else {
        draft.run(() => store.setKey(writeKey, val));
      }

      const conflict = (rng() & 3) === 0;
      const zeroedByLayer = layers.some((l) =>
        l.intents.some((it) => it.key === readKey && it.kind === 'mul' && it.arg === 0),
      );
      if (
        conflict &&
        !(baseMode === 'effective' && zeroedByLayer) &&
        !layers.some((l) => l.intents.some((it) => it.rejectOnUndefined))
      ) {
        const bump = (oracleCommitted[readKey] ?? 0) + 1;
        store.setKey(readKey, bump);
        oracleCommitted = { ...oracleCommitted, [readKey]: bump };
        assert.throws(() => draft.commit({ verifyReads: true }), StmConflictError);
      } else if ((rng() & 7) === 0) {
        draft.discard();
      } else {
        const blocksReject =
          doDelete &&
          layers.some((l) => l.intents.some((it) => it.key === writeKey && it.rejectOnUndefined));
        if (blocksReject) {
          draft.discard();
        } else {
          draft.commit({ verifyReads: true });
          // Only the staged key is committed; other keys keep their own committed base.
          const nextBase = { ...oracleCommitted };
          if (doDelete) delete nextBase[writeKey];
          else nextBase[writeKey] = val;
          oracleCommitted = nextBase;
        }
      }
    }

    verifyAll(step);
  }

  while (layers.length > 0) layers.pop()!.layer.revert();
  verifyAll(400);
  unsubRoot();
  for (const stop of unsubPresence) stop();
}
