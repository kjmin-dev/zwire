import assert from 'node:assert/strict';
import {
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import { registerInstrumentation } from '../packages/core/src/core/instrumentation.ts';
import type { ScopeImpl } from '../packages/core/src/core/internal.ts';
import { atom, batch, createScope, type ReactiveScope } from '../packages/core/src/index.ts';
import { createAtomMap } from '../packages/core/src/optics/index.ts';
import {
  attachInspector,
  ReplayLog,
  createSyncBridge,
  createWireSession,
  hydratable,
  type StatePatch,
  type WireFrame,
} from '../packages/core/src/protocol/index.ts';
import {
  createDeepStore,
  createObjectStore,
  type DeepStore,
  type ObjectStore,
} from '../packages/core/src/store/index.ts';
import { createOptimisticLayer } from '../packages/core/src/tx/index.ts';

interface Row {
  id: number;
  v: number;
}
type Fields = Record<string, number>;

const stores: ((
  scope: ReactiveScope,
  initial: Fields,
) => ObjectStore<Fields> | DeepStore<Fields>)[] = [createObjectStore, createDeepStore];

const rowOptions = (n: number) => ({
  scope: createScope(),
  getId: (r: Row) => r.id,
  compare: (a: Row, b: Row) => a.v - b.v,
  initial: Array.from({ length: n }, (_, id) => ({ id, v: id })),
});
const fields = (n: number): Fields =>
  Object.fromEntries(Array.from({ length: n }, (_, i) => [`k${i}`, 0]));

/** Calls of `target[method]` while `fn` runs. */
function countCalls(target: any, method: string, fn: () => void): number {
  const original = target[method];
  let calls = 0;
  target[method] = function counted(this: unknown, ...args: unknown[]) {
    calls++;
    return original.apply(this, args);
  };
  try {
    fn();
  } finally {
    target[method] = original;
  }
  return calls;
}

/** Bounds work with counters: every case below was at least quadratic once. */
export function test35Scaling(): void {
  // 1) Mounting rows does not rescan the rows mounted before.
  {
    const n = 4000;
    const col = createQueryCollection(rowOptions(n));
    const derefs = countCalls(WeakRef.prototype, 'deref', () => {
      for (let i = 0; i < n; i++) col.getSignal(i).subscribe(() => {});
    });
    assert.ok(derefs < n * 6, `mounting ${n} rows dereferenced ${derefs} refs`);
  }

  // 2) An update on top of a layer applies its own intent only; a rebase replays all, in order.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    let runs = 0;
    const below = createOptimisticLayer(scope);
    const above = createOptimisticLayer(scope);
    for (let i = 0; i < 1000; i++) {
      above.update(a, (x) => {
        runs++;
        return x + 1;
      });
    }
    assert.equal(runs, 1000);
    assert.equal(a.get(), 1001);
    below.update(a, (x) => x * 10);
    assert.equal(runs, 2000, 'an update below other intents has to replay them');
    assert.equal(a.get(), 1010);
    above.update(a, (x) => x * 2);
    assert.equal(runs, 2000);
    a.set(2);
    assert.equal(a.get(), 2040);
    below.revert();
    assert.equal(a.get(), 2004);
    above.revert();
    assert.equal(a.get(), 2);
  }

  // An updater that changes its argument in place is still seen, by replaying the layer.
  {
    const scope = createScope();
    const list = atom<number[]>([], { scope });
    const heard: number[][] = [];
    list.subscribe((v) => heard.push([...v]));
    const layer = createOptimisticLayer(scope);
    layer.update(list, (v) => [...v, 1]);
    for (const n of [2, 3]) {
      layer.update(list, (v) => {
        v.push(n);
        return v;
      });
    }
    assert.deepEqual(heard, [[1], [1, 2], [1, 2, 3]]);
    assert.deepEqual(list.get(), [1, 2, 3]);
    layer.revert();
    assert.deepEqual(list.get(), []);
  }

  // 3) A settle copies a store once, whatever it writes, and still undoes all of it.
  for (const create of stores) {
    const scope = createScope();
    const store = create(scope, fields(500));
    const before = store.get();
    const write = (fail: boolean): void =>
      createOptimisticLayer(scope).settle(() => {
        for (let i = 0; i < 500; i++) store.setKey(`k${i}`, i + 1);
        if (fail) throw new Error('rejected');
      });
    const copies = countCalls(Object, 'assign', () => assert.throws(() => write(true), /rejected/));
    assert.ok(copies < 5, `one settle made ${copies} copies of ${create.name}`);
    assert.equal(store.get(), before);
    assert.ok(Object.values(before).every((v) => v === 0));
    write(false);
    assert.equal(store.get().k499, 500);
  }

  // 4) A write to a transactional collection only reaches the rows it changes.
  {
    const options = rowOptions(500);
    const col = createTransactionalCollection(options);
    for (let i = 0; i < 500; i++) {
      col.getSignal(i).subscribe(() => {});
      col.hasSignal(i).subscribe(() => {});
    }
    let computes = 0;
    registerInstrumentation(options.scope as ScopeImpl, { onCompute: () => computes++ });
    const layer = createOptimisticLayer(options.scope);
    col.upsert({ id: 1, v: 9 });
    col.upsert({ id: 2, v: 9 }, layer);
    layer.revert();
    assert.ok(computes <= 8, `three single-row changes ran ${computes} computeds`);
  }

  // 5) A deep page next to a pending edit reads the page, not everything above it.
  {
    const options = rowOptions(5000);
    let compares = 0;
    const { compare } = options;
    options.compare = (a, b) => {
      compares++;
      return compare(a, b);
    };
    const col = createTransactionalCollection(options);
    const layer = createOptimisticLayer(options.scope);
    col.upsert({ id: 5, v: 4990.5 }, layer);
    col.delete(7, layer);
    col.getRange(4980, 20);
    compares = 0;
    const page = col.getRange(4980, 20);
    assert.ok(compares < 500, `one page took ${compares} comparisons`);
    const all = col.getRange(0, 5000);
    assert.deepEqual(page, all.slice(4980, 5000));
    for (const offset of [0, 1, 2, 3, 4, 6, 8, 4985, 4990, 4998, 4999, 5000]) {
      assert.deepEqual(col.getRange(offset, 3), all.slice(offset, offset + 3), `at ${offset}`);
    }
  }

  // 6) A write looks its key up instead of scanning every keyed signal, also while keys register.
  {
    const scope = createScope();
    let scans = 0;
    const root = atom(0, { scope });
    const pushed: StatePatch[][] = [];
    createSyncBridge(scope, {
      push: (patches) => void pushed.push([...patches]),
      subscribe: () => () => {},
    });
    for (let i = 0; i < 300; i++) {
      const lens = {
        get: () => root.get() + i,
        set: () => {},
        _rootSignal: () => (scans++, root),
        _readFromRoot: (value: unknown) => (value as number) + i,
      };
      hydratable(lens as any, `lens${i}`, { scope });
      hydratable(`k${i}`, 0, { scope }).set(1);
    }
    assert.ok(scans <= 900, `300 registrations and writes resolved ${scans} roots`);
    assert.equal(pushed.length, 300);
    batch(() => root.set(5), scope);
    assert.equal(pushed.at(-1)!.length, 300);
    // A key that gets another signal follows that one only.
    const old = hydratable('k0', 1, { scope });
    const next = hydratable('k0', 1, { scope });
    old.set(7);
    assert.equal(pushed.length, 301);
    next.set(8);
    assert.deepEqual([pushed.at(-1)![0]!.key, pushed.at(-1)![0]!.value], ['k0', 8]);
  }

  // 7) With field deltas, a batch of field writes does not copy the store per write.
  for (const create of stores) {
    const scope = createScope();
    const store = hydratable(create(scope, fields(300)), 's');
    const pushed: StatePatch[] = [];
    createSyncBridge(
      scope,
      { push: (patches) => void pushed.push(...patches), subscribe: () => () => {} },
      { fieldDeltas: true },
    );
    const copies = countCalls(Object, 'assign', () =>
      batch(() => {
        for (let i = 0; i < 300; i++) store.setKey(`k${i}`, i + 1);
        store.deleteKey('k0');
        store.setKey('k1', 0);
      }, scope),
    );
    assert.ok(copies < 5, `one batch made ${copies} copies`);
    assert.equal(pushed.length, 1);
    assert.deepEqual(pushed[0]!.deletes, ['k0']);
    assert.equal(Object.keys(pushed[0]!.fields!).length, 299);
    assert.equal(pushed[0]!.fields!.k1, 0);
  }

  // 8) Watched entries over maxEntries are not rescanned by every mount and unmount.
  {
    const n = 1000;
    const map = createAtomMap(createScope(), (k: number) => k, { maxEntries: 10 });
    const proto: any = Map.prototype;
    const iterate = Map.prototype[Symbol.iterator];
    let steps = 0;
    proto[Symbol.iterator] = function* counted(this: Map<unknown, unknown>) {
      for (const entry of { [Symbol.iterator]: () => iterate.call(this) }) {
        steps++;
        yield entry;
      }
    };
    try {
      const stops = Array.from({ length: n }, (_, i) => map.get(i).subscribe(() => {}));
      for (let i = 0; i < 100; i++) map.get(n + i);
      assert.equal(map.size, n + 1);
      for (const stop of stops.toReversed()) stop();
    } finally {
      proto[Symbol.iterator] = iterate;
    }
    assert.ok(steps < n * 5, `${n} mounts and unmounts visited ${steps} entries`);
    assert.ok(map.size <= 10);
  }

  // 9) A snapshot replaces a collection in one step, so its listeners hear of it once.
  {
    const scope = createScope();
    const rows = createQueryCollection<Row>({ ...rowOptions(3), scope });
    let receive!: (frame: WireFrame) => void;
    const session = createWireSession(
      scope,
      { send() {}, subscribe: (cb) => ((receive = cb), () => {}) },
      { autoHandshake: false, collections: { rows } },
    );
    const heard: string[][] = [];
    rows.subscribeChanges((changes) => heard.push(changes.map((c) => c.op)));
    receive({
      v: 5,
      type: 'snapshot',
      seq: 4,
      state: {},
      collections: {
        rows: [
          { id: 1, v: 5 },
          { id: 9, v: 1 },
        ],
      },
    });
    assert.deepEqual(heard, [['clear'], ['upsert', 'upsert']]);
    assert.deepEqual(rows.getRange(0, 9), [
      { id: 9, v: 1 },
      { id: 1, v: 5 },
    ]);
    session.dispose();
  }

  // 10) A suffix of a replay log is cut out, whatever came before it.
  {
    const log = new ReplayLog(5, 2n ** 60n);
    for (let i = 0; i < 8; i++) log.append(`t${i}`, []);
    const head = 2n ** 60n + 8n;
    for (const back of [1, 2, 5]) {
      const res = log.since(head - BigInt(back));
      assert.equal(res.kind === 'patches' && res.frames.length, back);
    }
    assert.equal(log.since(head - 6n).kind, 'expired');
  }

  storeObservers();
}

/** Observers that do not opt out get full snapshots, whoever else is attached and since when. */
function storeObservers(): void {
  for (const create of stores) {
    const scope = createScope();
    const store = create(scope, { a: 1, b: 2 });
    const seen: [unknown, unknown][] = [];
    const copies: string[] = [];
    const record = (prev: unknown, next: unknown): void => {
      seen.push([prev, next]);
      copies.push(JSON.stringify([prev, next]));
    };
    const last = (): unknown => seen.at(-1);

    let keyWrites = 0;
    const optedOut = registerInstrumentation(scope as ScopeImpl, {
      onStoreWrite: () => keyWrites++,
      needsSnapshot: () => false,
    });
    const handedOut = store.get();
    store.setKey('a', 2);
    const plain = registerInstrumentation(scope as ScopeImpl, {
      onStoreWrite: (_s, prev, next) => record(prev, next),
    });
    store.setKey('a', 3);
    assert.deepEqual(last(), [
      { a: 2, b: 2 },
      { a: 3, b: 2 },
    ]);
    store.deleteKey('b');
    assert.deepEqual(last(), [{ a: 3, b: 2 }, { a: 3 }]);
    plain();
    const inspect = (): (() => void) =>
      attachInspector(scope, { onStoreWrite: (e) => record(e.prevValue, e.nextValue) });

    // Attached between two writes of a batch.
    let stop!: () => void;
    batch(() => {
      store.setKey('a', 4);
      stop = inspect();
      store.setKey('b', 5);
    }, scope);
    assert.deepEqual(last(), [{ a: 4 }, { a: 4, b: 5 }]);
    stop();

    // Attached inside a settle, whose earlier writes are reported once it succeeds.
    const from = seen.length;
    createOptimisticLayer(scope).settle(() => {
      store.setKey('a', 6);
      store.deleteKey('b');
      createOptimisticLayer(scope).settle(() => store.setKey('c', 7));
      stop = inspect();
      store.setKey('a', 8);
    });
    assert.deepEqual(seen.slice(from), [
      [
        { a: 4, b: 5 },
        { a: 6, b: 5 },
      ],
      [{ a: 6, b: 5 }, { a: 6 }],
      [{ a: 6 }, { a: 6, c: 7 }],
      [
        { a: 6, c: 7 },
        { a: 8, c: 7 },
      ],
    ]);

    // An observer that opted out and one that did not, both attached after the first write.
    stop();
    optedOut();
    const late = seen.length;
    const written: unknown[] = [];
    let stopFields!: () => void;
    createOptimisticLayer(scope).settle(() => {
      store.setKey('a', 9);
      stopFields = registerInstrumentation(scope as ScopeImpl, {
        onStoreWrite: (_s, _p, _n, key) => written.push(key?.k),
        needsSnapshot: () => false,
      });
      store.setKey('a', 10);
      stop = inspect();
    });
    assert.deepEqual(seen.slice(late), [
      [
        { a: 9, c: 7 },
        { a: 10, c: 7 },
      ],
    ]);
    stop();
    store.setKey('a', 8);
    assert.deepEqual(written, [undefined, 'a'], 'the key comes with a write without snapshots');
    stopFields();

    // Undo of nested atomic blocks after writes that skipped their snapshots.
    stop();
    const base = store.get();
    const count = seen.length;
    assert.throws(() =>
      createOptimisticLayer(scope).settle(() => {
        store.setKey('a', 20);
        store.setKey('a', 21);
        const outer = store.get();
        assert.throws(() =>
          createOptimisticLayer(scope).settle(() => {
            store.setKey('a', 22);
            store.deleteKey('c');
            throw new Error('inner');
          }),
        );
        assert.deepEqual(store.get(), outer);
        assert.deepEqual(outer, { a: 21, c: 7 });
        store.setKey('d', 23);
        throw new Error('outer');
      }),
    );
    assert.equal(store.get(), base);
    store.setKey('a', 9);
    assert.deepEqual(base, { a: 8, c: 7 });
    assert.deepEqual(handedOut, { a: 1, b: 2 });
    assert.equal(seen.length, count);
    assert.deepEqual(
      seen.map((s) => JSON.stringify(s)),
      copies,
      'a snapshot changed later',
    );
    assert.ok(keyWrites > 5);
  }
}
