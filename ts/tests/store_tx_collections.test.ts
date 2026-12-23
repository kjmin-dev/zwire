import assert from 'node:assert/strict';
import {
  atom,
  batch,
  computed,
  createScope,
  disposeScope,
  type ReactiveScope,
} from '../packages/core/src/index.ts';
import { attachInspector, type WriteTraceEvent } from '../packages/core/src/protocol/index.ts';
import {
  StmConflictError,
  createDraft,
  createOptimisticLayer,
  type DraftBaseMode,
} from '../packages/core/src/tx/index.ts';
import {
  createDeepStore,
  createObjectStore,
  createSelector,
  reconcile,
  type DeepStore,
  type ObjectStore,
} from '../packages/core/src/store/index.ts';
import { createAtomMap, focus, lens } from '../packages/core/src/optics/index.ts';
import {
  createQueryCollection,
  createTransactionalCollection,
  type CollectionChange,
} from '../packages/core/src/collections/index.ts';

interface Fields {
  a: number;
  b: number;
  c?: number;
  nest: { x: number; y: number };
}
type Store = ObjectStore<Fields> | DeepStore<Fields>;
interface Row {
  id: number;
  v: number;
}

const initial = (): Fields => ({ a: 1, b: 1, nest: { x: 1, y: 1 } });
const STORES: [string, (sc: ReactiveScope) => Store][] = [
  ['ObjectStore', (sc) => createObjectStore(sc, initial())],
  ['DeepStore', (sc) => createDeepStore(sc, initial())],
];
const BASES: DraftBaseMode[] = ['committed', 'effective'];

function makeRng(seed: number): (n: number) => number {
  let s = seed;
  return (n) => {
    s = (Math.imul(s, 1103515245) + 12345) & 0x7fffffff;
    return (s >>> 8) % n;
  };
}

export function testDraftStoreKeys(): void {
  for (const [name, make] of STORES) {
    for (const base of BASES) {
      const msg = `${name}/${base}`;
      const open = () => {
        const sc = createScope();
        return { sc, s: make(sc), d: createDraft(sc, { base }) };
      };

      // Untouched keys keep concurrent external writes, and blind key writes read nothing
      {
        const { s, d } = open();
        const seen: number[] = [];
        s.subscribeField(
          (x) => x.b,
          (v) => seen.push(v),
        );
        d.run(() => s.setKey('a', 2));
        s.setKey('b', 99);
        assert.deepStrictEqual(d.get(s), { ...initial(), a: 2, b: 99 }, msg);
        d.commit();
        assert.deepStrictEqual(s.get(), { ...initial(), a: 2, b: 99 }, msg);
        assert.deepStrictEqual(seen, [99], msg);
      }
      {
        const { s, d } = open();
        d.run(() => s.setKey('a', 2));
        s.setKey('b', 99);
        s.setKey('a', 7);
        d.commit({ verifyReads: true });
        assert.deepStrictEqual(s.get(), { ...initial(), a: 2, b: 99 }, msg);
      }
      // Staging the current value is still a write
      {
        const { s, d } = open();
        d.run(() => s.setKey('a', 1));
        s.setKey('a', 7);
        d.commit();
        assert.strictEqual(s.get().a, 1, msg);
      }
      // Deletion, deletion of an absent key, and re-adding
      {
        const { sc, s, d } = open();
        d.run(() => {
          s.deleteKey('a');
          s.deleteKey('c');
        });
        s.setKey('b', 99);
        s.setKey('c', 5);
        assert.strictEqual(Object.hasOwn(d.get(s), 'a'), false, msg);
        d.commit();
        assert.deepStrictEqual(s.get(), { b: 99, nest: { x: 1, y: 1 } }, msg);

        const d2 = createDraft(sc, { base });
        d2.run(() => {
          s.deleteKey('b');
          s.setKey('b', 3);
        });
        s.setKey('a', 4);
        d2.commit();
        assert.deepStrictEqual(s.get(), { a: 4, b: 3, nest: { x: 1, y: 1 } }, msg);
      }
      // An external delete of an untouched key is kept as well
      {
        const { s, d } = open();
        d.run(() => s.setKey('a', 2));
        s.deleteKey('b');
        d.commit();
        assert.strictEqual(Object.hasOwn(s.get(), 'b'), false, msg);
      }
      // Whole-object set() stays a full overwrite, also when keys are staged around it
      {
        const { s, d } = open();
        d.run(() => {
          s.setKey('b', 5);
          s.set({ a: 2, b: 1, nest: { x: 0, y: 0 } });
          s.setKey('c', 3);
        });
        s.setKey('b', 99);
        assert.deepStrictEqual(d.get(s), { a: 2, b: 1, c: 3, nest: { x: 0, y: 0 } }, msg);
        d.commit({ verifyReads: true });
        assert.deepStrictEqual(s.get(), { a: 2, b: 1, c: 3, nest: { x: 0, y: 0 } }, msg);
      }
      // A functional set() reads the whole object
      {
        const { s, d } = open();
        d.set(s, (prev) => ({ ...prev, a: prev.a + 1 }));
        s.setKey('b', 99);
        assert.throws(() => d.commit({ verifyReads: true }), StmConflictError, msg);
        assert.strictEqual(s.get().a, 1, msg);
      }
      // So does an explicit whole-store read, before or after a key write
      for (const readFirst of [true, false]) {
        const { s, d } = open();
        if (readFirst) d.get(s);
        d.run(() => s.setKey('a', 2));
        if (!readFirst) d.get(s);
        s.setKey('b', 99);
        assert.throws(() => d.commit({ verifyReads: true }), StmConflictError, msg);
      }
      // reconcile() makes the draft equal the payload, over staged and concurrent writes
      {
        const { s, d } = open();
        const nest = s.get().nest;
        d.run(() => {
          s.setKey('a', 2);
          reconcile(s as ObjectStore<Fields>, { a: 1, b: 3, nest: { x: 1, y: 1 } });
        });
        assert.deepStrictEqual(d.get(s), { a: 1, b: 3, nest: { x: 1, y: 1 } }, msg);
        s.setKey('c', 7);
        d.commit({ verifyReads: true });
        assert.deepStrictEqual(s.get(), { a: 1, b: 3, nest: { x: 1, y: 1 } }, msg);
        assert.strictEqual(s.get().nest, nest, `${msg} keeps unchanged references`);
      }
      // focus() and lens() stage and read only the keys they address
      {
        const { sc, s, d } = open();
        const root = s as ObjectStore<Fields>;
        d.set(focus(root, 'a'), 2);
        d.set(focus(root, 'nest', 'x'), (x) => x + 1);
        assert.strictEqual(d.get(focus(root, 'a')), 2, msg);
        s.setKey('b', 99);
        assert.deepStrictEqual(d.get(focus(focus(root, 'nest'), 'x')), 2, msg);
        d.commit({ verifyReads: true });
        assert.deepStrictEqual(s.get(), { a: 2, b: 99, nest: { x: 2, y: 1 } }, msg);

        const d2 = createDraft(sc, { base });
        d2.set(focus(root, 'nest', 'x'), 5);
        s.setKey('nest', { x: 8, y: 8 });
        assert.throws(() => d2.commit({ verifyReads: true }), StmConflictError, msg);
        assert.deepStrictEqual(s.get().nest, { x: 8, y: 8 }, msg);

        const d3 = createDraft(sc, { base });
        const viaLens = lens<Fields, number>(root, {
          get: (o) => o.a,
          set: (o, a) => {
            const { c: _c, ...rest } = o;
            return { ...rest, a };
          },
        });
        s.setKey('c', 1);
        d3.set(viaLens, 10);
        s.setKey('b', 7);
        d3.commit();
        assert.deepStrictEqual(s.get(), { a: 10, b: 7, nest: { x: 8, y: 8 } }, msg);
      }
      // Committing no net change notifies nobody
      {
        const { s, d } = open();
        let runs = 0;
        s.subscribe(() => runs++);
        d.run(() => {
          s.setKey('a', 1);
          s.deleteKey('c');
        });
        d.commit();
        assert.strictEqual(runs, 0, msg);
      }
    }
  }

  // field() signals: per-key writes, reads, and conflicts
  for (const base of BASES) {
    const sc = createScope();
    const s = createObjectStore(sc, initial());
    const a = s.field('a');
    const b = s.field('b');
    const d = createDraft(sc, { base });
    d.set(a, (v) => v + 1);
    assert.strictEqual(d.get(b), 1);
    d.set(b, 5);
    s.setKey('nest', { x: 9, y: 9 });
    d.commit({ verifyReads: true });
    assert.deepStrictEqual(s.get(), { a: 2, b: 5, nest: { x: 9, y: 9 } });

    const d2 = createDraft(sc, { base });
    d2.set(a, (v) => v + 1);
    b.set(6);
    d2.run(() => s.setKey('nest', { x: 0, y: 0 }));
    assert.strictEqual(d2.get(s).b, 6);
    s.setKey('a', 50);
    assert.throws(() => d2.commit({ verifyReads: true }), StmConflictError);
    assert.strictEqual(a.get(), 50);
  }

  // An effective draft must not bake another key's optimistic overlay into the committed base
  {
    const sc = createScope();
    const s = createObjectStore(sc, initial());
    const layer = createOptimisticLayer(sc);
    layer.update(s.field('a'), (v) => v + 100);
    const d = createDraft(sc, { base: 'effective' });
    d.run(() => s.setKey('b', 2));
    assert.strictEqual(d.get(s).a, 101);
    d.commit();
    assert.deepStrictEqual(s.get(), { ...initial(), a: 101, b: 2 });
    layer.revert();
    assert.deepStrictEqual(s.get(), { ...initial(), b: 2 });
  }

  // AtomMap entries and transactional rows are independent per key too
  {
    const sc = createScope();
    const map = createAtomMap<string, number>(sc, () => 0, { eviction: 'none' });
    const col = rowsOf(sc);
    const d = createDraft(sc);
    d.run(() => {
      map.set('a', 1);
      col.upsert({ id: 1, v: 1 });
    });
    map.set('b', 9);
    col.upsert({ id: 2, v: 9 });
    d.commit();
    assert.deepStrictEqual([map.get('a').get(), map.get('b').get()], [1, 9]);
    assert.deepStrictEqual([col.get(1)?.v, col.get(2)?.v], [1, 9]);
  }
}

export function testDraftStoreFuzz(): void {
  const KEYS = ['a', 'b', 'c', 'd'] as const;
  type Rec = Record<string, number>;
  for (let run = 0; run < 240; run++) {
    const rnd = makeRng(run * 7919 + 1);
    const sc = createScope();
    const isObject = run % 2 === 0;
    const store = isObject
      ? createObjectStore<Rec>(sc, { a: 0, b: 0 })
      : createDeepStore<Rec>(sc, { a: 0, b: 0 });
    const obj = store as ObjectStore<Rec>;
    const base = BASES[rnd(2)]!;
    let live: Rec = { a: 0, b: 0 };
    const seen: Record<string, number | undefined> = {};
    for (const k of KEYS) {
      if (rnd(2))
        store.subscribeField(
          (s) => s[k]!,
          (v) => (seen[k] = v),
        );
      else delete seen[k];
    }
    const layered = new Map<string, number>();
    const layer = createOptimisticLayer(sc);
    if (isObject && rnd(2)) {
      layer.update(obj.field('a'), (v) => (v ?? 0) + 1000);
      layered.set('a', 1000);
    }
    const eff = (rec: Rec): Rec => {
      const out = { ...rec };
      for (const [k, n] of layered) out[k] = (out[k] ?? 0) + n;
      return out;
    };
    for (let round = 0; round < 6; round++) {
      const d = createDraft(sc, { base });
      let full: Rec | undefined;
      const staged = new Map<string, number | undefined>();
      const reads = new Map<string, number | undefined>();
      let readAll: Rec | undefined;
      const view = (): Rec => {
        const out = { ...(full ?? (base === 'effective' ? eff(live) : live)) };
        for (const [k, v] of staged) {
          if (v === undefined) delete out[k];
          else out[k] = v;
        }
        return out;
      };
      for (let i = 0; i < 8; i++) {
        const k = KEYS[rnd(4)]!;
        const v = rnd(5);
        const how = rnd(12);
        if (how < 3) {
          store.setKey(k, v);
          live[k] = v;
        } else if (how < 4) {
          store.deleteKey(k);
          delete live[k];
        } else if (how < 6) {
          d.run(() => store.setKey(k, v));
          staged.set(k, v);
        } else if (how < 7) {
          d.run(() => store.deleteKey(k));
          staged.set(k, undefined);
        } else if (how < 8) {
          const sig = isObject && rnd(2) ? obj.field(k) : focus(obj, k);
          d.set(sig, v);
          staged.set(k, v);
        } else if (how < 9 && rnd(3) === 0) {
          d.set(store, { a: v });
          full = { a: v };
          staged.clear();
        } else if (how < 11) {
          const sig = isObject && rnd(2) ? obj.field(k) : focus(obj, k);
          if (full === undefined && !staged.has(k) && !reads.has(k)) reads.set(k, view()[k]);
          assert.strictEqual(d.get(sig), view()[k]);
        } else {
          if (full === undefined) readAll ??= base === 'effective' ? eff(live) : { ...live };
          assert.deepStrictEqual({ ...d.get(store) }, view());
        }
      }
      const now = base === 'effective' ? eff(live) : live;
      const changed =
        [...reads].some(([k, v]) => now[k] !== v) ||
        (readAll !== undefined && KEYS.some((k) => now[k] !== readAll[k]));
      const verify = rnd(2) === 0;
      let committed = true;
      try {
        d.commit({ verifyReads: verify });
      } catch (err) {
        assert.ok(err instanceof StmConflictError);
        committed = false;
      }
      if (changed && verify) assert.strictEqual(committed, false, `run ${run}: missed conflict`);
      // Versions, not values, decide: A-B-A may conflict, but an unread key never does.
      if (reads.size === 0 && readAll === undefined) assert.strictEqual(committed, true);
      if (committed) {
        if (full !== undefined) live = { ...full };
        for (const [k, v] of staged) {
          if (v === undefined) delete live[k];
          else live[k] = v;
        }
      }
      assert.deepStrictEqual({ ...store.get() }, eff(live), `run ${run} round ${round}`);
      for (const k of Object.keys(seen)) assert.strictEqual(seen[k], eff(live)[k]);
    }
    layer.revert();
    assert.deepStrictEqual({ ...store.get() }, live, `run ${run} after revert`);
  }
}

function rowsOf(sc: ReactiveScope, init: Row[] = []) {
  return createTransactionalCollection<Row>({
    scope: sc,
    getId: (r) => r.id,
    compare: (x, y) => x.v - y.v,
    initial: init,
  });
}

const settle = (sc: ReactiveScope, fn: () => void, fail: boolean) => {
  const run = () =>
    createOptimisticLayer(sc).settle(() => {
      fn();
      if (fail) throw new Error('settle-fail');
    });
  if (fail) assert.throws(run, /settle-fail/);
  else run();
};
const ids = (c: ReturnType<typeof rowsOf>) => c.getRange(0, 100).map((r) => `${r.id}:${r.v}`);
const want = (m: Map<number, number>) =>
  [...m].toSorted((x, y) => x[1] - y[1] || x[0] - y[0]).map(([id, v]) => `${id}:${v}`);

/** A subscriber that saw the value of the failed layer has to learn that it is gone. */
function testSettleRollbackNotifies(): void {
  const cases = Array.from({ length: 48 }, (_, i) => i);
  for (const n of cases) {
    const [batched, optimistic, reverted, writes] = [n & 1, n & 2, (n >> 2) % 3, (n / 12) | 0];
    const scope = createScope();
    const a = atom(2, { scope });
    const doubled = computed(() => a.get() * 2, { scope });
    const layer = createOptimisticLayer(scope);
    if (optimistic) layer.update(a, () => 100);
    let seen = a.get();
    let seenDouble = doubled.get();
    a.subscribe((v) => (seen = v));
    doubled.subscribe((v) => (seenDouble = v));
    const run = (): void => {
      for (let i = 0; i < reverted; i++) {
        const gone = createOptimisticLayer(scope);
        gone.update(a, (v) => v + 1000);
        gone.revert();
      }
      for (let i = 0; i < writes; i++) a.set(3 + i);
      assert.throws(() =>
        layer.settle(() => {
          a.set(50);
          throw new Error('rejected');
        }),
      );
    };
    if (batched) batch(run, scope);
    else run();
    const value = 2 + writes;
    assert.deepEqual([a.get(), seen, seenDouble], [value, value, value * 2], `case ${n}`);
  }
}

export function testSettleRollback(): void {
  testSettleRollbackNotifies();
  // Every order of outcomes, flat and nested in an inner batch, with sibling collections and atoms
  for (let mask = 0; mask < 8; mask++) {
    for (const nested of [false, true]) {
      const sc = createScope();
      const c1 = rowsOf(sc, [
        { id: 1, v: 1 },
        { id: 2, v: 2 },
      ]);
      const c2 = rowsOf(sc);
      const n = atom(0, { scope: sc });
      const top = c1.topK(10);
      let last = top.get();
      top.subscribe((rows) => (last = rows));
      const m1 = new Map([
        [1, 1],
        [2, 2],
      ]);
      const m2 = new Map<number, number>();
      let mn = 0;
      batch(() => {
        for (let i = 0; i < 3; i++) {
          const fail = (mask & (1 << i)) !== 0;
          const step = () =>
            settle(
              sc,
              () => {
                c1.upsert({ id: 1, v: 10 + i });
                c1.upsert({ id: 10 + i, v: 20 + i });
                c1.delete(2);
                if (i === 2) c1.clear();
                c2.upsertMany([{ id: i, v: i }]);
                c2.update(0, (r) => ({ ...r, v: r.v + 5 }));
                n.set(i + 1);
              },
              fail,
            );
          if (nested) batch(step, sc);
          else step();
          if (fail) continue;
          m1.set(1, 10 + i).set(10 + i, 20 + i);
          m1.delete(2);
          if (i === 2) m1.clear();
          m2.set(i, i);
          if (m2.has(0)) m2.set(0, m2.get(0)! + 5);
          mn = i + 1;
        }
      }, sc);
      const msg = `mask ${mask} nested ${nested}`;
      assert.deepStrictEqual(ids(c1), want(m1), msg);
      assert.deepStrictEqual(ids(c2), want(m2), msg);
      assert.deepStrictEqual(last, top.get(), msg);
      assert.strictEqual(n.get(), mn, msg);
    }
  }

  // Settle inside settle: the inner failure is undone alone, the outer failure undoes both
  for (const outerFails of [false, true]) {
    const sc = createScope();
    const c = rowsOf(sc, [{ id: 1, v: 1 }]);
    settle(
      sc,
      () => {
        c.upsert({ id: 1, v: 5 });
        settle(sc, () => c.upsert({ id: 2, v: 2 }), true);
        settle(sc, () => c.upsert({ id: 3, v: 3 }), false);
        c.delete(1);
      },
      outerFails,
    );
    assert.deepStrictEqual(ids(c), outerFails ? ['1:1'] : ['3:3']);
  }

  // Outside a batch, on an SSR scope, and after a draft commit
  {
    const sc = createScope({ mode: 'ssr' });
    const c = rowsOf(sc);
    settle(sc, () => c.upsert({ id: 1, v: 1 }), false);
    settle(sc, () => c.upsert({ id: 2, v: 2 }), true);
    assert.deepStrictEqual(ids(c), ['1:1']);
    batch(() => {
      const d = createDraft(sc);
      d.run(() => c.upsert({ id: 3, v: 3 }));
      d.commit();
      settle(sc, () => c.clear(), true);
    }, sc);
    assert.deepStrictEqual(ids(c), ['1:1', '3:3']);
  }

  // A failing change listener reports its error but cannot interrupt a rollback
  {
    const sc = createScope();
    const c = rowsOf(sc, [{ id: 1, v: 1 }]);
    const replica = new Map([[1, 1]]);
    c.subscribeChanges(() => {
      throw new Error('listener');
    });
    c.subscribeChanges((changes) => applyChanges(replica, changes));
    assert.throws(() =>
      createOptimisticLayer(sc).settle(() => {
        c.upsertMany([
          { id: 2, v: 2 },
          { id: 3, v: 3 },
        ]);
        c.delete(1);
        throw new Error('settle-fail');
      }),
    );
    assert.deepStrictEqual(ids(c), ['1:1']);
    assert.deepStrictEqual([...replica], [[1, 1]]);
  }

  // A second call to an unsubscribe leaves listeners added in between alone
  {
    const c = rowsOf(createScope());
    const stop = c.subscribeChanges(() => {});
    stop();
    let heard = 0;
    c.subscribeChanges(() => heard++);
    stop();
    c.upsert({ id: 1, v: 1 });
    assert.strictEqual(heard, 1);
  }

  // An inspector still sees each committed collection write once
  {
    const sc = createScope();
    const events: WriteTraceEvent[] = [];
    attachInspector(sc, { onStoreWrite: (e) => events.push(e) });
    const c = rowsOf(sc);
    settle(sc, () => c.upsert({ id: 1, v: 1 }), false);
    settle(sc, () => c.upsert({ id: 2, v: 2 }), true);
    assert.strictEqual(events.length, 1);
  }
}

export function testSelectorHandles(): void {
  for (const predicate of [false, true]) {
    const sc = createScope();
    const src = atom('x', { scope: sc });
    const is = predicate
      ? createSelector(src, (k: string, v: string) => k === v, sc)
      : createSelector(src, sc);
    const h = [is('x'), is('x'), is('x'), is('y')];
    const log: string[] = [];
    const subs = h.map((sig, i) => sig.subscribe((v) => log.push(`${i}:${v}`)));
    const idle = is('x');
    const check = (label: string) => {
      const cur = src.get();
      assert.deepStrictEqual(
        [...h, idle, is('x'), is('y')].map((sig) => sig.get()),
        ['x', 'x', 'x', 'y', 'x', 'x', 'y'].map((k) => k === cur),
        `${label} predicate=${predicate}`,
      );
    };
    const move = (to: string, events: string[]) => {
      log.length = 0;
      src.set(to);
      assert.deepStrictEqual([...log].toSorted(), events, `-> ${to} predicate=${predicate}`);
      check(`-> ${to}`);
    };
    check('initial');
    move('y', ['0:false', '1:false', '2:false', '3:true']);
    move('x', ['0:true', '1:true', '2:true', '3:false']);
    // Drop handles from the middle, the head and the tail in turn
    subs[1]!();
    move('y', ['0:false', '2:false', '3:true']);
    subs[2]!();
    move('x', ['0:true', '3:false']);
    subs[1] = h[1]!.subscribe((v) => log.push(`1:${v}`));
    subs[0]!();
    move('z', ['1:false']);
    move('y', ['3:true']);
    subs[1]();
    subs[3]!();
    move('x', []);
    // Everything released: re-watching starts from the live value
    subs[0] = h[0]!.subscribe((v) => log.push(`0:${v}`));
    subs[1] = h[1]!.subscribe((v) => log.push(`1:${v}`));
    move('y', ['0:false', '1:false']);
    disposeScope(sc);
    src.set('x');
    assert.strictEqual(is('x').get(), true);
  }
}

function applyChanges(
  replica: Map<number, number>,
  changes: readonly CollectionChange<Row, number>[],
): void {
  for (const c of changes) {
    if (c.op === 'clear') replica.clear();
    else if (c.op === 'delete') replica.delete(c.id);
    else replica.set(c.item.id, c.item.v);
  }
}

const KINDS = ['query', 'transactional'] as const;
function changeSource(kind: (typeof KINDS)[number], sc: ReactiveScope, init: Row[] = []) {
  return kind === 'transactional'
    ? rowsOf(sc, init)
    : createQueryCollection<Row>({
        scope: sc,
        getId: (r) => r.id,
        compare: (x, y) => x.v - y.v,
        initial: init,
      });
}

const text = (changes: readonly CollectionChange<Row, number>[]) =>
  changes
    .map((c) =>
      c.op === 'upsert' ? `${c.item.id}=${c.item.v}` : c.op === 'delete' ? `-${c.id}` : '*',
    )
    .join();

export function testChangeFeedOrder(): void {
  for (const kind of KINDS) {
    for (const batched of [false, true]) {
      const go = (sc: ReactiveScope, fn: () => void) => (batched ? batch(fn, sc) : fn());
      const msg = `${kind} batched=${batched}`;

      // Write-back from a view subscriber
      {
        const sc = createScope();
        const c = changeSource(kind, sc);
        const log: string[] = [];
        c.subscribeChanges((ch) => log.push(text(ch)));
        c.topK(1).subscribe((rows) => {
          if (rows[0] && rows[0].v > 100) c.upsert({ id: 1, v: 100 });
        });
        go(sc, () => c.upsert({ id: 1, v: 500 }));
        assert.deepStrictEqual(log, ['1=500', '1=100'], msg);
        assert.strictEqual(c.get(1)?.v, 100, msg);
      }

      // Nested write-back from change subscribers, for listeners on both sides of the writers
      {
        const sc = createScope();
        const c = changeSource(kind, sc, [{ id: 9, v: 9 }]);
        const logs: string[][] = [[], [], []];
        c.subscribeChanges((ch) => logs[0]!.push(text(ch)));
        c.subscribeChanges((ch) => {
          if (text(ch) === '1=500') c.upsert({ id: 1, v: 100 });
          if (text(ch) === '*') c.upsertMany([{ id: 4, v: 4 }]);
        });
        c.subscribeChanges((ch) => logs[1]!.push(text(ch)));
        c.subscribeChanges((ch) => {
          if (text(ch) === '1=100') c.delete(1);
          if (text(ch) === '-1') c.clear();
        });
        c.subscribeChanges((ch) => logs[2]!.push(text(ch)));
        go(sc, () => c.upsert({ id: 1, v: 500 }));
        for (const log of logs) {
          assert.deepStrictEqual(log, ['1=500', '1=100', '-1', '*', '4=4'], msg);
        }
        assert.deepStrictEqual([c.size, c.get(4)?.v], [1, 4], msg);
      }

      // Throwing listener: siblings still run, state is committed, the error surfaces once
      {
        const sc = createScope();
        const c = changeSource(kind, sc);
        const log: string[] = [];
        let views = 0;
        c.subscribeChanges((ch) => {
          if (text(ch) === '1=1') c.upsert({ id: 2, v: 2 });
          throw new Error('listener');
        });
        c.subscribeChanges((ch) => log.push(text(ch)));
        c.topK(5).subscribe(() => views++);
        assert.throws(() => go(sc, () => c.upsert({ id: 1, v: 1 })), /listener/, msg);
        assert.deepStrictEqual(log, ['1=1', '2=2'], msg);
        assert.deepStrictEqual([c.size, c.topK(5).get().length, views > 0], [2, 2, true], msg);
        assert.throws(() => c.delete(1), /listener/);
        assert.deepStrictEqual(log, ['1=1', '2=2', '-1'], msg);
      }

      // An SSR scope never flushes, so there the write itself reports it
      {
        const sc = createScope({ mode: 'ssr' });
        const c = changeSource(kind, sc);
        const log: string[] = [];
        c.subscribeChanges((ch) => {
          if (text(ch) === '1=1') c.upsert({ id: 2, v: 2 });
          throw new Error(text(ch));
        });
        c.subscribeChanges((ch) => log.push(text(ch)));
        // A transactional collection tracks its plain reads
        const view =
          kind === 'transactional' ? computed(() => c.size, { scope: sc }) : c.sizeSignal;
        const count = (): number => view.get();
        assert.equal(count(), 0);
        assert.throws(() => go(sc, () => c.upsert({ id: 1, v: 1 })), /1=1/, msg);
        assert.deepStrictEqual(log, ['1=1', '2=2'], msg);
        assert.deepStrictEqual([c.size, count()], [2, 2], msg);
        assert.throws(() => c.delete(1), /-1/);
        assert.deepStrictEqual([c.size, count()], [1, 1], msg);
      }

      // Joining or leaving mid-delivery
      {
        const sc = createScope();
        const c = changeSource(kind, sc);
        const late: string[] = [];
        const gone: string[] = [];
        let stop: (() => void) | undefined;
        c.subscribeChanges((ch) => {
          if (text(ch) !== '1=1') return;
          c.upsert({ id: 1, v: 2 });
          c.subscribeChanges((x) => late.push(text(x)));
          stop?.();
          c.upsert({ id: 1, v: 3 });
        });
        stop = c.subscribeChanges((ch) => gone.push(text(ch)));
        go(sc, () => c.upsert({ id: 1, v: 1 }));
        assert.deepStrictEqual(late, ['1=3'], msg);
        assert.deepStrictEqual(gone, [], msg);
      }
    }

    // A throwing view subscriber no longer hides the committed change from the feed
    {
      const sc = createScope();
      const c = changeSource(kind, sc);
      const log: string[] = [];
      c.subscribeChanges((ch) => log.push(text(ch)));
      c.topK(1).subscribe(() => {
        throw new Error('view');
      });
      assert.throws(() => c.upsert({ id: 1, v: 1 }), /view/);
      assert.deepStrictEqual(log, ['1=1']);
    }
  }
}

export function testChangeFeedFuzz(): void {
  for (let run = 0; run < 160; run++) {
    const rnd = makeRng(run * 104729 + 5);
    const sc = createScope();
    const kind = KINDS[run % 2]!;
    const c = changeSource(kind, sc, [{ id: 0, v: 0 }]);
    const replicas = [0, 1, 2].map(() => new Map([[0, 0]]));
    let fuel = 0;
    const mutate = () => {
      const id = rnd(8);
      const v = rnd(50);
      const how = rnd(12);
      if (how < 5) c.upsert({ id, v });
      else if (how < 7) c.delete(id);
      else if (how < 9) c.update(id, (r) => ({ ...r, id: rnd(3) ? r.id : v % 8, v: r.v + 1 }));
      else if (how < 11) c.upsertMany(Array.from({ length: rnd(4) }, () => ({ id: rnd(8), v })));
      else c.clear();
    };
    const writeBack = () => {
      for (let n = rnd(3); n > 0 && fuel > 0; n--) {
        fuel--;
        mutate();
      }
      if (rnd(12) === 0) throw new Error('fuzz-listener');
    };
    c.subscribeChanges((ch) => applyChanges(replicas[0]!, ch));
    c.subscribeChanges(writeBack);
    c.subscribeChanges((ch) => applyChanges(replicas[1]!, ch));
    c.topK(3).subscribe(writeBack);
    c.subscribeChanges(writeBack);
    c.subscribeChanges((ch) => applyChanges(replicas[2]!, ch));
    for (let step = 0; step < 40; step++) {
      fuel = rnd(6);
      try {
        const how = rnd(kind === 'transactional' ? 4 : 2);
        if (how === 0) mutate();
        else if (how === 1) {
          batch(() => {
            for (let n = rnd(4); n >= 0; n--) mutate();
          }, sc);
        } else if (how === 2) {
          const before = new Map(c.getRange(0, 100).map((r) => [r.id, r.v]));
          fuel = 0;
          assert.throws(() =>
            createOptimisticLayer(sc).settle(() => {
              mutate();
              mutate();
              throw new Error('fuzz-settle');
            }),
          );
          assert.deepStrictEqual(new Map(c.getRange(0, 100).map((r) => [r.id, r.v])), before);
        } else {
          const d = createDraft(sc);
          d.run(() => {
            mutate();
            mutate();
          });
          d.commit();
        }
      } catch (err) {
        if (!/fuzz-listener/.test(String(err))) throw err;
      }
      const live = new Map(
        c
          .getRange(0, 100)
          .map((r): [number, number] => [r.id, r.v])
          .toSorted((x, y) => x[0] - y[0]),
      );
      for (const r of replicas) {
        assert.deepStrictEqual(new Map([...r].toSorted((x, y) => x[0] - y[0])), live, `run ${run}`);
      }
    }
  }
}
