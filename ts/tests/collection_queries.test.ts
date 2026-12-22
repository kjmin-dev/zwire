import assert from 'node:assert/strict';
import { testCollectionAtomicity } from './collection_atomicity.test.ts';
import { createScope, batch, computed, type WritableSignal } from '../packages/core/src/index.ts';
import {
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import {
  createDraft,
  createOptimisticLayer,
  StmConflictError,
} from '../packages/core/src/tx/index.ts';

export function testCollectionQueries(): void {
  testCollectionAtomicity();
  type Row = { id: number; rank: number };
  const scope = createScope();
  const options = {
    scope,
    getId: (row: Row) => row.id,
    compare: (a: Row, b: Row) => a.rank - b.rank,
    filter: (row: Row) => row.rank >= 0,
    initial: Array.from({ length: 400 }, (_, i) => ({ id: i, rank: 399 - i })),
  };
  const col = createQueryCollection(options);
  const ids = (rows: readonly Row[]): number[] => rows.map((row) => row.id);
  assert.deepEqual(ids(col.getRange(127, 3)), [272, 271, 270]);
  assert.deepEqual(ids(col.getRange(1, 2, { filter: (r) => r.id % 50 === 0 })), [300, 250]);
  const view = col.range(1, 2);
  const changes: number[][] = [];
  const stop = view.subscribe((rows) => changes.push(ids(rows)));
  col.upsert({ id: 5, rank: 500 });
  assert.equal(changes.length, 0);
  const size = col.sizeSignal;
  const indexed = col.indexedSizeSignal;
  const item = col.getSignal(400);
  const has = col.hasSignal(400);
  batch(() => {
    col.upsert({ id: 400, rank: -1 });
    assert.ok(has.get());
    assert.equal(item.get()?.rank, -1);
    assert.equal(size.get(), 401);
    assert.equal(indexed.get(), 400);
    col.delete(399);
    assert.deepEqual(ids(view.get()), [397, 396]);
  }, scope);
  assert.deepEqual(changes, [[397, 396]]);
  col.setFilter();
  col.setCompare((a, b) => b.rank - a.rank);
  assert.equal([...col][0]!.id, 5);
  assert.equal(indexed.get(), 400);
  assert.throws(() =>
    col.setFilter(() => {
      throw new Error('invalid filter');
    }),
  );
  assert.equal([...col.values()].length, 400);
  col.clear();
  assert.equal(indexed.get(), 0);
  assert.equal(size.get(), 0);
  assert.equal(has.get(), false);
  stop();

  // Verify upsertMany preserves O(1) Top-K boundary pruning and per-key O(1) getSignal/hasSignal isolation.
  const fineCol = createQueryCollection<Row, number>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => a.rank - b.rank,
    initial: Array.from({ length: 200 }, (_, i) => ({ id: i, rank: i })),
  });
  let topCalls = 0;
  const top5 = fineCol.topK(5);
  const stopTop = top5.subscribe(() => {
    topCalls++;
  });
  let k1Evals = 0;
  const k1Sig = fineCol.getSignal(1);
  const k1Derived = computed(
    () => {
      k1Evals++;
      return k1Sig.get()?.rank;
    },
    { scope: scope },
  );
  const stopK1 = k1Derived.subscribe(() => {});
  assert.equal(k1Derived.get(), 1);
  assert.equal(k1Evals, 1);

  // Small upsertMany strictly outside Top-5 and unrelated to key 1 -> 0 Top-K & 0 key-1 notifications.
  fineCol.upsertMany([
    { id: 150, rank: 155 },
    { id: 160, rank: 165 },
    { id: 250, rank: 250 },
  ]);
  assert.equal(topCalls, 0);
  assert.equal(k1Evals, 1);

  // Mutating key 1 triggers only key 1 (and Top-5 since rank 1 is inside Top-5).
  fineCol.upsert({ id: 1, rank: 2 });
  assert.equal(k1Derived.get(), 2);
  assert.equal(k1Evals, 2);
  assert.equal(topCalls, 1);
  stopK1();
  stopTop();

  const rows = createTransactionalCollection({ ...options, initial: [{ id: 1, rank: 4 }] });
  const optimistic = createOptimisticLayer(scope);
  rows.update(1, (r) => ({ ...r, rank: r.rank + 5 }), optimistic);
  rows.upsert({ id: 2, rank: 8 }, optimistic);
  assert.deepEqual(ids(rows.getRange(0, 5)), [2, 1]);
  rows.upsert({ id: 1, rank: 20 });
  assert.equal(rows.get(1)?.rank, 25);
  const draft = createDraft(scope);
  draft.run(() => {
    rows.delete(1);
    rows.upsert({ id: 3, rank: 3 });
    assert.deepEqual(ids(rows.getRange(0, 5)), [3]);
  });
  assert.deepEqual(ids(rows.getRange(0, 5)), [2, 1]);
  rows.upsert({ id: 4, rank: 99 });
  assert.throws(() => draft.commit({ verifyReads: true }), StmConflictError);
  optimistic.revert();
  assert.deepEqual(ids(rows.getRange(0, 5)), [1, 4]);
  const commit = createDraft(scope);
  commit.run(() => rows.update(1, (r) => ({ ...r, id: 7 })));
  commit.commit();
  assert.deepEqual(ids(rows.getRange(0, 5)), [7, 4]);
  const clearing = createDraft(scope);
  clearing.run(() => {
    rows.upsert({ id: 8, rank: 1 });
    rows.clear();
    assert.equal(rows.size, 0, 'a draft clear() must also drop rows staged before it');
    rows.upsert({ id: 9, rank: 2 });
  });
  clearing.commit();
  assert.deepEqual(ids(rows.getRange(0, 5)), [9]);

  // Row signals follow edits that reach the overlay through any writer, whenever it applies them.
  {
    const edited = createTransactionalCollection({ ...options, initial: [{ id: 1, rank: 0 }] });
    const sig = edited.getSignal(1);
    const seen: (number | undefined)[] = [];
    const stopRow = sig.subscribe((r) => seen.push(r?.rank));
    const hasTwo = edited.hasSignal(2);
    assert.equal(hasTwo.get(), false);
    const direct: { update<V>(t: WritableSignal<V>, f: (p: V) => V): void } = {
      update: (t, f) => t.set(f),
    };
    edited.upsert({ id: 1, rank: 5 }, direct);
    edited.upsert({ id: 2, rank: 1 }, direct);
    assert.deepEqual([sig.get()?.rank, hasTwo.get(), seen], [5, true, [5]]);
    const held = createOptimisticLayer(scope);
    const queue: (() => void)[] = [];
    edited.upsert({ id: 1, rank: 6 }, { update: (t, f) => queue.push(() => held.update(t, f)) });
    for (const apply of queue) apply();
    assert.deepEqual([sig.get()?.rank, seen], [6, [5, 6]]);
    held.revert();
    assert.deepEqual([sig.get()?.rank, seen], [5, [5, 6, 5]]);
    stopRow();
  }

  // The size signals agree with the collection after an intent rejected a write.
  {
    const strict = createTransactionalCollection({ ...options, initial: [{ id: 1, rank: 9 }] });
    const sizes = [strict.sizeSignal, strict.indexedSizeSignal];
    const check = (r: Row): Row => {
      if (r.rank < 9) throw new Error('rejected');
      return r;
    };
    strict.update(1, check, createOptimisticLayer(scope));
    assert.deepEqual(
      sizes.map((s) => s.get()),
      [1, 1],
    );
    assert.throws(() => {
      strict.upsertMany([
        { id: 1, rank: 1 },
        { id: 2, rank: 2 },
      ]);
    }, /rejected/);
    assert.deepEqual(
      sizes.map((s) => s.get()),
      [strict.size, strict.indexedSize],
    );
  }

  // Frontier build (W=256) -> topK -> frontier depletion refill -> promotion on range()/values() -> dense-to-Map migration.
  {
    const N = 600;
    const makeDense = (): Row[] =>
      Array.from({ length: N }, (_, i) => ({ id: i, rank: (i * 97) % N }));
    const cmp = (a: Row, b: Row): number => a.rank - b.rank || a.id - b.id;

    // 1. Frontier build + topK + reactive boundary pruning + depletion refill.
    const fCol = createQueryCollection<Row, number>({
      scope,
      getId: (r) => r.id,
      compare: (a, b) => a.rank - b.rank,
      initial: makeDense(),
    });
    const oracle = new Map<number, Row>(makeDense().map((r) => [r.id, r]));
    const oracleSorted = (): Row[] => [...oracle.values()].toSorted(cmp);

    assert.equal(fCol.size, N);
    assert.equal(fCol.indexedSize, N);
    assert.equal(fCol.has(0), true);
    assert.equal(fCol.has(N - 1), true);
    assert.equal(fCol.has(N), false);
    assert.equal(fCol.has(-1), false);
    assert.equal(fCol.has(1.5), false);
    assert.deepEqual(fCol.getTopK(10), oracleSorted().slice(0, 10));

    let fTopCalls = 0;
    const fTop5 = fCol.topK(5);
    const stopFTop = fTop5.subscribe(() => {
      fTopCalls++;
    });
    assert.deepEqual(fTop5.get(), oracleSorted().slice(0, 5));

    // Upsert outside frontier (> W=256) -> 0 top-5 notifications.
    const farId = oracleSorted()[500]!.id;
    const farNext = { id: farId, rank: 9999 };
    fCol.upsert(farNext);
    oracle.set(farId, farNext);
    assert.equal(fTopCalls, 0);

    // Upsert inside top-5 -> triggers 1 notification.
    const topNext = { id: farId, rank: -10 };
    fCol.upsert(topNext);
    oracle.set(farId, topNext);
    assert.equal(fTopCalls, 1);
    assert.deepEqual(fTop5.get(), oracleSorted().slice(0, 5));

    // Deplete entire initial frontier (> 256 deletes from front) to force automatic frontier refill.
    const toDelete = oracleSorted().slice(0, 270);
    for (const row of toDelete) {
      assert.equal(fCol.delete(row.id), true);
      oracle.delete(row.id);
    }
    assert.equal(fCol.size, oracle.size);
    assert.equal(fCol.indexedSize, oracle.size);
    assert.deepEqual(fTop5.get(), oracleSorted().slice(0, 5));
    assert.deepEqual(fCol.getTopK(20), oracleSorted().slice(0, 20));
    stopFTop();

    // 2. Promotion on range() past frontier (offset + limit > W=256) and custom filter past frontier.
    const rCol = createQueryCollection<Row, number>({
      scope,
      getId: (r) => r.id,
      compare: (a, b) => a.rank - b.rank,
      initial: makeDense(),
    });
    const fullExpected = makeDense().toSorted(cmp);
    assert.deepEqual(rCol.getRange(300, 10), fullExpected.slice(300, 310));
    assert.deepEqual(
      rCol.getRange(0, 5, { filter: (r) => r.rank >= 400 }),
      fullExpected.filter((r) => r.rank >= 400).slice(0, 5),
    );

    // 3. Promotion on values() / [Symbol.iterator]().
    const vCol = createQueryCollection<Row, number>({
      scope,
      getId: (r) => r.id,
      compare: (a, b) => a.rank - b.rank,
      initial: makeDense(),
    });
    assert.deepEqual([...vCol.values()], fullExpected);

    // 4. Dense array sequential append + non-dense key upgrade (Map migration).
    const mCol = createQueryCollection<Row, number>({
      scope,
      getId: (r) => r.id,
      compare: (a, b) => a.rank - b.rank,
      initial: makeDense(),
    });
    // Sequential append (id === dense.length) stays dense.
    mCol.upsert({ id: N, rank: -1 });
    assert.equal(mCol.size, N + 1);
    assert.equal(mCol.get(N)?.rank, -1);
    // Gap key triggers Map migration; negative key also works cleanly.
    mCol.upsert({ id: 5000, rank: -2 });
    mCol.upsert({ id: -5, rank: -3 });
    assert.equal(mCol.size, N + 3);
    assert.equal(mCol.get(0)?.id, 0);
    assert.equal(mCol.get(N - 1)?.id, N - 1);
    assert.equal(mCol.get(N)?.rank, -1);
    assert.equal(mCol.get(5000)?.rank, -2);
    assert.equal(mCol.get(-5)?.rank, -3);
    assert.equal(mCol.has(2500), false);
    assert.deepEqual(ids(mCol.getTopK(3)), [-5, 5000, N]);
    assert.equal(mCol.delete(5000), true);
    assert.equal(mCol.size, N + 2);
    assert.deepEqual(ids(mCol.getTopK(2)), [-5, N]);
  }

  // Incremental TransactionalCollection: single-row upsert/delete, concurrent OptimisticLayer rebase/revert/settle, Draft isolation.
  {
    const N = 500;
    const init: Row[] = Array.from({ length: N }, (_, i) => ({ id: i, rank: i * 10 }));
    const txCol = createTransactionalCollection<Row, number>({
      scope,
      getId: (r) => r.id,
      compare: (a, b) => a.rank - b.rank,
      initial: init,
    });
    const txTop5 = txCol.range(0, 5);
    const seen: number[][] = [];
    const stopTx = txTop5.subscribe((val) => seen.push(ids(val)));
    assert.deepEqual(ids(txTop5.get()), [0, 1, 2, 3, 4]);

    // Authoritative upsert strictly outside Top-5 -> 0 notifications.
    txCol.upsert({ id: 400, rank: 4005 });
    assert.equal(seen.length, 0);
    assert.equal(txCol.get(400)?.rank, 4005);
    assert.equal(txCol.size, N);

    // Authoritative upsert inside Top-5 -> 1 notification.
    txCol.upsert({ id: 400, rank: -5 });
    assert.deepEqual(seen, [[400, 0, 1, 2, 3]]);

    // Authoritative delete inside Top-5 -> 1 notification.
    txCol.delete(400);
    assert.equal(txCol.get(400), undefined);
    assert.equal(txCol.size, N - 1);
    assert.deepEqual(seen[seen.length - 1], [0, 1, 2, 3, 4]);

    // Concurrent OptimisticLayers + authoritative rebase + revert + settle.
    const layerA = createOptimisticLayer(scope);
    const layerB = createOptimisticLayer(scope);
    txCol.update(0, (r) => ({ ...r, rank: r.rank + 15 }), layerA);
    txCol.upsert({ id: 900, rank: -2 }, layerA);
    txCol.update(0, (r) => ({ ...r, rank: r.rank + 10 }), layerB);
    txCol.delete(1, layerB);
    assert.equal(txCol.size, N - 1);
    assert.equal(txCol.get(0)?.rank, 25);
    assert.equal(txCol.get(1), undefined);
    assert.deepEqual(ids(txTop5.get()), [900, 2, 0, 3, 4]);

    // Authoritative write on id 0 rebases both layerA (+15) and layerB (+10).
    txCol.upsert({ id: 0, rank: 100 });
    assert.equal(txCol.get(0)?.rank, 125);

    // Revert layerA -> layerB still applies (+10 on committed 100 -> 110, id 1 deleted).
    layerA.revert();
    assert.equal(txCol.get(900), undefined);
    assert.equal(txCol.get(0)?.rank, 110);
    assert.equal(txCol.get(1), undefined);
    assert.equal(txCol.size, N - 2);

    // Throwing settle rolls back base mutations atomically.
    assert.throws(() => {
      layerB.settle(() => {
        txCol.upsert({ id: 901, rank: -50 });
        txCol.delete(2);
        throw new Error('server rejected');
      });
    }, /server rejected/);
    assert.equal(txCol.get(901), undefined);
    assert.equal(txCol.get(2)?.rank, 20);
    assert.equal(txCol.get(0)?.rank, 100);
    assert.equal(txCol.get(1)?.rank, 10);
    assert.equal(txCol.size, N - 1);

    // Successful settle commits authoritative row and clears overlay.
    const layerC = createOptimisticLayer(scope);
    txCol.upsert({ id: 902, rank: -20 }, layerC);
    assert.equal(txTop5.get()[0]!.id, 902);
    layerC.settle(() => {
      txCol.upsert({ id: 902, rank: -15 });
    });
    assert.equal(txCol.get(902)?.rank, -15);
    assert.equal(txTop5.get()[0]!.id, 902);
    assert.equal(txCol.size, N);

    // Draft isolation: committed vs effective base + discard + commit + verifyReads conflict.
    const layerD = createOptimisticLayer(scope);
    txCol.upsert({ id: 903, rank: -30 }, layerD);
    const dCommitted = createDraft(scope, { base: 'committed' });
    dCommitted.run(() => {
      assert.equal(txCol.get(903), undefined);
      txCol.upsert({ id: 904, rank: -40 });
      txCol.delete(902);
      assert.equal(txCol.get(904)?.rank, -40);
      assert.equal(txCol.get(902), undefined);
      assert.equal(txCol.getRange(0, 2)[0]!.id, 904);
    });
    // Draft is isolated from outer scope.
    assert.equal(txCol.get(904), undefined);
    assert.equal(txCol.get(902)?.rank, -15);
    assert.equal(txCol.get(903)?.rank, -30);
    dCommitted.discard();

    const dEffective = createDraft(scope, { base: 'effective' });
    dEffective.run(() => {
      assert.equal(txCol.get(903)?.rank, -30);
      txCol.update(903, (r) => ({ ...r, rank: -35 }));
    });
    dEffective.commit();
    layerD.revert();
    assert.equal(txCol.get(903)?.rank, -35);

    const dConflict = createDraft(scope);
    dConflict.run(() => {
      assert.equal(txCol.get(903)?.rank, -35);
      txCol.upsert({ id: 905, rank: -1 });
    });
    txCol.upsert({ id: 906, rank: 9999 });
    assert.throws(() => dConflict.commit({ verifyReads: true }), StmConflictError);
    assert.equal(txCol.get(905), undefined);
    stopTx();
  }
}
