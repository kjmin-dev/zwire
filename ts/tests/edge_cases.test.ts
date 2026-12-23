import assert from 'node:assert/strict';
import { testCollectionQueries } from './collection_queries.test.ts';
import {
  testChangeFeedFuzz,
  testChangeFeedOrder,
  testDraftStoreFuzz,
  testDraftStoreKeys,
  testSelectorHandles,
  testSettleRollback,
} from './store_tx_collections.test.ts';
import {
  createChildScope,
  createRoot,
  createScope,
  effect,
  onScopeDispose,
  onUnwatched,
  onWatched,
  scoped,
  shallowEqual,
  subscribe,
  type Atom,
  type WritableSignal,
  atom,
  batch,
  computed,
  untracked,
  disposeScope,
  watch,
} from '../packages/core/src/index.ts';
import {
  scheduleFlushHook,
  type AtomNode,
  type Link,
  type ScopeImpl,
} from '../packages/core/src/core/internal.ts';
import {
  StmConflictError,
  createDraft,
  createOptimisticLayer,
} from '../packages/core/src/tx/index.ts';
import {
  createAtomMap,
  focus,
  type DeepPath,
  type DeepValue,
} from '../packages/core/src/optics/index.ts';
import {
  createDeepStore,
  createObjectStore,
  createProjection,
  createSelector,
  reconcile,
} from '../packages/core/src/store/index.ts';
import {
  createCollection,
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import { resource } from '../packages/core/src/resource/index.ts';
import {
  attachInspector,
  createSyncBridge,
  dehydrate,
  hydratable,
  hydrate,
} from '../packages/core/src/protocol/index.ts';

function subLinkCount(node: unknown): number {
  let n = 0;
  for (let l: Link | undefined = (node as AtomNode<unknown>)._subs; l; l = l.b) n++;
  return n;
}

type AssertExact<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

const returnOne = (): number => 1;
const returnTwo = (): number => 2;

function testOpticsEdgeCasesAndTypes(): void {
  // Compile-time DeepPath / DeepValue assertions (objects, tuples, arrays, optional, builtins)
  interface ComplexState {
    user: {
      name: string;
      profile?: { bio: string };
      createdAt: Date;
    };
    pair: [number, { label: string }];
    items: { id: number; tags: string[] }[];
  }

  type UserNamePath = DeepPath<ComplexState>;
  const validPaths: UserNamePath[] = [
    ['user'],
    ['user', 'name'],
    ['user', 'profile', 'bio'],
    ['user', 'createdAt'],
    ['pair', 0],
    ['pair', 1, 'label'],
    ['items', 0, 'tags', 0],
  ];
  assert.strictEqual(validPaths.length, 7);

  const typeChecks: [
    AssertExact<DeepValue<ComplexState, readonly ['user', 'name']>, string>,
    AssertExact<DeepValue<ComplexState, readonly ['user', 'profile', 'bio']>, string | undefined>,
    AssertExact<DeepValue<ComplexState, readonly ['pair', 1, 'label']>, string>,
    AssertExact<DeepValue<ComplexState, readonly ['items', number, 'tags', number]>, string>,
    AssertExact<DeepValue<ComplexState, readonly ['user', 'createdAt']>, Date>,
  ] = [true, true, true, true, true];
  assert.deepStrictEqual(typeChecks, [true, true, true, true, true]);

  const scope = createScope();

  // Array focus: in-bounds Array.with, out-of-bounds append, structural sharing, equal no-op
  const listRoot = atom(
    {
      rows: [
        { id: 1, title: 'a' },
        { id: 2, title: 'b' },
      ],
      untouched: { keep: true },
    },
    { scope: scope },
  );
  const row0Title = focus(listRoot, 'rows', 0, 'title');
  const prevRow1 = listRoot.get().rows[1];
  const prevUntouched = listRoot.get().untouched;

  // Equal write is a referential no-op
  const snapBefore = listRoot.get();
  row0Title.set('a');
  assert.strictEqual(listRoot.get(), snapBefore);

  row0Title.set('alpha');
  assert.strictEqual(row0Title.get(), 'alpha');
  assert.strictEqual(listRoot.get().rows[1], prevRow1);
  assert.strictEqual(listRoot.get().untouched, prevUntouched);

  // Out-of-bounds index write & nested intermediate auto-vivification
  const sparseRoot = atom<{ nested?: { arr?: string[] } }>({}, { scope: scope });
  const item2Lens = focus(sparseRoot, 'nested', 'arr', 2);
  assert.strictEqual(item2Lens.get(), undefined);
  item2Lens.set('hello');
  assert.strictEqual(item2Lens.get(), 'hello');
  assert.strictEqual(sparseRoot.get().nested?.arr?.[2], 'hello');

  // Null-prototype & __proto__ safety
  const nullProto: Record<string, unknown> = Object.assign(
    Object.create(null) as Record<string, unknown>,
    { a: 1 },
  );
  const nullRoot = atom<Record<string, unknown>>(nullProto, { scope: scope });
  const protoLens = focus<Record<string, unknown>, string>(nullRoot, '__proto__');
  protoLens.set('safe');
  assert.strictEqual(Object.getPrototypeOf(nullRoot.get()), null);
  assert.strictEqual(Object.hasOwn(nullRoot.get(), '__proto__'), true);
  assert.strictEqual(protoLens.get(), 'safe');

  // Nested focus(focus(...)) + setValue(fn) + chained _lift with OptimisticLayer
  const deep = atom({ a: { b: { fn: returnOne, count: 10 } } }, { scope: scope });
  const aLens = focus(deep, 'a');
  const bLens = focus(aLens, 'b');
  const countLens = focus(bLens, 'count');
  const fnLens = focus(bLens, 'fn');

  fnLens.setValue(returnTwo);
  assert.strictEqual(fnLens.get()(), 2);

  const layer = createOptimisticLayer(scope);
  layer.update(countLens, (n) => n + 5);
  assert.strictEqual(countLens.get(), 15);
  assert.strictEqual(deep.get().a.b.count, 15);
  deep.set((prev) => ({ a: { b: { ...prev.a.b, count: 20 } } }));
  assert.strictEqual(countLens.get(), 25); // rebased through chained _lift!
  layer.settle(() => {
    countLens.set(25);
  });
  assert.strictEqual(countLens.get(), 25);

  // Focus cache eviction beyond MAX_FOCUS_CACHE (256) preserves watched lenses
  const wide = atom<Record<string, number>>({ watched: 1 }, { scope: scope });
  const watchedLens = focus(wide, 'watched');
  const stopWatched = watchedLens.subscribe(() => {});
  const unwatchedFirst = focus(wide, 'k0');
  for (let i = 1; i <= 270; i++) {
    focus(wide, `k${i}`);
  }
  assert.strictEqual(focus(wide, 'watched'), watchedLens); // watched lens retained
  assert.notStrictEqual(focus(wide, 'k0'), unwatchedFirst); // early unwatched lens evicted
  stopWatched();

  // AtomMap full API: peek, has, delete, clear, keys, optimistic retention guard
  const map = createAtomMap(scope, (k: string) => k.length, { eviction: 'unwatched' });
  assert.strictEqual(map.peek('abc'), undefined);
  assert.strictEqual(map.has('abc'), false);
  const abc: Atom<number> = map.get('abc');
  assert.strictEqual(map.peek('abc'), abc);
  assert.strictEqual(map.has('abc'), true);
  assert.deepStrictEqual([...map.keys()], ['abc']);

  // Active optimistic intent prevents eviction on unwatch
  const mapLayer = createOptimisticLayer(scope);
  const stopAbc = abc.subscribe(() => {});
  mapLayer.update(abc, (n) => n + 10);
  stopAbc();
  assert.strictEqual(map.has('abc'), true); // retained while intent active
  mapLayer.revert();
  assert.strictEqual(map.delete('abc'), true);
  assert.strictEqual(map.delete('abc'), false);
  assert.strictEqual(map.size, 0);

  map.set('x', 1);
  map.set('y', 2);
  assert.strictEqual(map.size, 2);
  map.clear();
  assert.strictEqual(map.size, 0);
}

function testCollectionsEdgeCases(): void {
  const scope = createScope();

  // 1) update() changing item ID (both clean rename and displacing an existing ID)
  interface Item {
    id: string;
    score: number;
    active: boolean;
  }
  const col = createCollection<Item, string>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => b.score - a.score,
    filter: (r) => r.active,
    initial: [
      { id: 'a', score: 10, active: true },
      { id: 'b', score: 20, active: true },
      { id: 'c', score: 20, active: true },
    ],
  });

  const subSnapshots: (readonly Item[])[] = [];
  const unsubSub = col.subscribeTopK(2, (rows) => subSnapshots.push(rows));

  // String key deterministic tie-break: 'b' < 'c' at score 20
  assert.deepStrictEqual(
    col.getTopK(3).map((r) => r.id),
    ['b', 'c', 'a'],
  );

  // Rename 'a' -> 'd' with higher score
  assert.strictEqual(
    col.update('a', (prev) => ({ ...prev, id: 'd', score: 30 })),
    true,
  );
  assert.strictEqual(col.has('a'), false);
  assert.strictEqual(col.has('d'), true);
  assert.deepStrictEqual(
    col.getTopK(2).map((r) => r.id),
    ['d', 'b'],
  );
  assert.strictEqual(subSnapshots.length, 1);

  // Rename 'c' -> 'b' displacing existing 'b'
  assert.strictEqual(
    col.update('c', (prev) => ({ ...prev, id: 'b', score: 5 })),
    true,
  );
  assert.strictEqual(col.size, 2);
  assert.strictEqual(col.indexedSize, 2);
  assert.deepStrictEqual(
    col.getTopK(5).map((r) => `${r.id}:${r.score}`),
    ['d:30', 'b:5'],
  );
  unsubSub();

  // Edge k values: 0, negative, fractional
  assert.deepStrictEqual(col.getTopK(0), []);
  assert.deepStrictEqual(col.getTopK(-3), []);
  assert.deepStrictEqual(col.topK(0).get(), []);
  assert.strictEqual(col.getTopK(1.9).length, 1);

  // Unwatched topK read inside Draft with STM verifyReads detects collection mutation!
  const top1 = col.topK(1);
  const sink = atom('none', { scope: scope });
  const draft = createDraft(scope);
  const currentLeader = draft.run(() => top1.get()[0]?.id ?? '');
  assert.strictEqual(currentLeader, 'd');
  draft.set(sink, currentLeader);
  col.upsert({ id: 'z', score: 100, active: true }); // mutates top1 while unwatched
  assert.throws(() => draft.commit({ verifyReads: true }), StmConflictError);
  assert.strictEqual(sink.get(), 'none');

  // 2) BigInt keys, object keys (_ko fallback), and NaN numeric key tie-breaking
  const bigCol = createCollection<{ id: bigint; v: number }, bigint>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => a.v - b.v,
    initial: [
      { id: 20n, v: 1 },
      { id: 10n, v: 1 },
    ],
  });
  assert.deepStrictEqual(
    bigCol.getTopK(2).map((r) => r.id),
    [10n, 20n],
  );

  const k1 = { name: 'first' };
  const k2 = { name: 'second' };
  const objKeyCol = createCollection<{ id: { name: string }; v: number }, { name: string }>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => a.v - b.v,
    initial: [
      { id: k1, v: 5 },
      { id: k2, v: 5 },
    ],
  });
  assert.strictEqual(objKeyCol.getTopK(2).length, 2);
  assert.strictEqual(objKeyCol.delete(k1), true);
  assert.deepStrictEqual(
    objKeyCol.getTopK(2).map((r) => r.id),
    [k2],
  );

  const nanCol = createCollection<{ id: number; v: number }, number>({
    scope,
    getId: (r) => r.id,
    compare: (a, b) => a.v - b.v,
    initial: [
      { id: Number.NaN, v: 1 },
      { id: 1, v: 1 },
    ],
  });
  assert.strictEqual(nanCol.getTopK(2)[0]!.id, 1);
  assert.ok(Number.isNaN(nanCol.getTopK(2)[1]!.id));
}

function testObjectAndCompatEdgeCases(): void {
  const scope = createScope();

  // ObjectStore: symbol keys, __proto__, 'key' in state, Object.keys(state), setKey(undefined) on missing key, field + Draft
  const sym = Symbol('tag');
  const obj = createObjectStore<Record<PropertyKey, unknown>>(scope, { a: 1, [sym]: 's0' });

  const hasSeen: boolean[] = [];
  const valSeen: unknown[] = [];
  const keysSeen: PropertyKey[][] = [];
  const uHas = obj.subscribeField(
    (s) => 'opt' in s,
    (v) => hasSeen.push(v),
  );
  const uVal = obj.subscribeField(
    (s) => s.opt,
    (v) => valSeen.push(v),
  );
  const uKeys = obj.subscribeField(
    (s) => Reflect.ownKeys(s),
    (v) => keysSeen.push(v),
  );

  // Pinning field('opt') then setting undefined on previously absent key notifies 'in' trap
  // while s => s.opt still early-cutoffs (undefined -> undefined)
  const optField = obj.field('opt');
  obj.setKey('opt', undefined);
  assert.strictEqual(Object.hasOwn(obj.get(), 'opt'), true);
  assert.strictEqual(optField.get(), undefined);
  assert.deepStrictEqual(hasSeen, [true]);
  assert.deepStrictEqual(valSeen, []);
  assert.strictEqual(keysSeen.length, 1);

  // Removing undefined-valued key via full set() notifies 'in' trap (true -> false)
  obj.set({ a: 1, [sym]: 's0' });
  assert.deepStrictEqual(hasSeen, [true, false]);
  assert.deepStrictEqual(valSeen, []);

  // Unpinned absent key setKey('opt2', undefined) also notifies 'in' trap
  const has2Seen: boolean[] = [];
  const uHas2 = obj.subscribeField(
    (s) => 'opt2' in s,
    (v) => has2Seen.push(v),
  );
  obj.setKey('opt2', undefined);
  assert.deepStrictEqual(has2Seen, [true]);
  uHas2();
  uVal();

  // Symbol key & __proto__ safety
  obj.setKey(sym, 's1');
  assert.strictEqual(obj.get()[sym], 's1');
  obj.setKey('__proto__', 'safe-proto');
  assert.strictEqual(Object.hasOwn(obj.get(), '__proto__'), true);
  assert.strictEqual(Object.getOwnPropertyDescriptor(obj.get(), '__proto__')?.value, 'safe-proto');

  // field(k) + Draft STM isolation & commit
  const aField = obj.field('a');
  const draft = createDraft(scope);
  assert.strictEqual(draft.get(aField), 1);
  draft.set(aField, 42);
  assert.strictEqual(obj.get().a, 1);
  draft.commit({ verifyReads: true });
  assert.strictEqual(obj.get().a, 42);
  uHas();
  uKeys();

  // DeepStore: 'in' trap, ownKeys trap, symbol keys, __proto__, null-prototype, array mutation, trie pruning
  const dsSym = Symbol('ds');
  const ds = createDeepStore<Record<PropertyKey, any>>(scope, {
    box: Object.assign(Object.create(null) as Record<string, unknown>, { x: 1 }),
    list: [10, 20],
    [dsSym]: 'init',
  });

  const boxHas: boolean[] = [];
  const boxKeys: string[][] = [];
  const symSeen: string[] = [];
  const list0Seen: number[] = [];

  const uBoxHas = ds.subscribeField(
    (s) => 'y' in s.box,
    (v) => boxHas.push(v),
  );
  const uBoxKeys = ds.subscribeField(
    (s) => Object.keys(s.box),
    (v) => boxKeys.push(v),
  );
  const uSym = ds.subscribeField(
    (s) => s[dsSym] as string,
    (v) => symSeen.push(v),
  );
  const uList0 = ds.subscribeField(
    (s) => s.list[0] as number,
    (v) => list0Seen.push(v),
  );

  ds.setKey(dsSym, 'updated');
  assert.deepStrictEqual(symSeen, ['updated']);

  ds.setKey('box', Object.assign(Object.create(null) as Record<string, unknown>, { x: 1, y: 2 }));
  assert.deepStrictEqual(boxHas, [true]);
  assert.deepStrictEqual(boxKeys, [['x', 'y']]);

  ds.setKey('list', [10, 99]); // index 0 unchanged -> no notification
  assert.deepStrictEqual(list0Seen, []);
  ds.setKey('list', [11, 99]); // index 0 changed
  assert.deepStrictEqual(list0Seen, [11]);

  ds.setKey('__proto__', 'safe-deep');
  assert.strictEqual(Object.hasOwn(ds.get(), '__proto__'), true);

  // Unsubscribing all selectors prunes PathTrie children cleanly
  uBoxHas();
  uBoxKeys();
  uSym();
  uList0();
  const rootNode = (ds as unknown as { _rt: { _ch: Map<unknown, unknown> | undefined } })._rt;
  assert.strictEqual(rootNode._ch, undefined);
}

function testScopedStoreInteropDraftAndHydratable(): void {
  // 1) Scoped ObjectStore & DeepStore with focus(), top-level subscribe(), onWatched/onUnwatched
  const sc = createScope();
  const obj = createObjectStore(sc, { user: { name: 'Ada' }, count: 1 });
  const deep = createDeepStore(sc, { user: { name: 'Ada' }, count: 1 });

  const objDep = (obj as unknown as { _dep: AtomNode<number> })._dep;
  const deepDep = (deep as unknown as { _dep: AtomNode<number> })._dep;

  const objHookEvents: string[] = [];
  const deepHookEvents: string[] = [];
  const uObjW = onWatched(obj, () => {
    objHookEvents.push('watched');
    return () => {
      objHookEvents.push('cleanup');
    };
  });
  const uObjU = onUnwatched(obj, () => {
    objHookEvents.push('unwatched');
  });
  const uDeepW = onWatched(deep, () => {
    deepHookEvents.push('watched');
    return () => {
      deepHookEvents.push('cleanup');
    };
  });
  const uDeepU = onUnwatched(deep, () => {
    deepHookEvents.push('unwatched');
  });

  const objLens = focus(obj, 'user', 'name');
  const nestedObjLens = focus(focus(obj, 'user'), 'name');
  const deepLens = focus(deep, 'user', 'name');
  assert.strictEqual(objLens.get(), 'Ada');
  assert.strictEqual(nestedObjLens.get(), 'Ada');
  assert.strictEqual(deepLens.get(), 'Ada');

  const objLensSeen: string[] = [];
  const nestedObjLensSeen: string[] = [];
  const objTopSeen: { user: { name: string }; count: number }[] = [];
  const deepLensSeen: string[] = [];
  const deepTopSeen: { user: { name: string }; count: number }[] = [];

  const uObjLens = objLens.subscribe((v) => objLensSeen.push(v));
  const uNestedObjLens = nestedObjLens.subscribe((v) => nestedObjLensSeen.push(v));
  const uObjTop = subscribe(obj, (v) => objTopSeen.push(v));
  const uDeepLens = deepLens.subscribe((v) => deepLensSeen.push(v));
  const uDeepTop = subscribe(deep, (v) => deepTopSeen.push(v));

  assert.deepStrictEqual(objHookEvents, ['watched']);
  assert.deepStrictEqual(deepHookEvents, ['watched']);

  // Unrelated field update triggers root subscribe but early-cuts off focus lens
  obj.setKey('count', 2);
  deep.setKey('count', 2);
  assert.deepStrictEqual(objLensSeen, []);
  assert.deepStrictEqual(nestedObjLensSeen, []);
  assert.deepStrictEqual(deepLensSeen, []);
  assert.strictEqual(objTopSeen.length, 1);
  assert.strictEqual(objTopSeen[0]!.count, 2);
  assert.strictEqual(deepTopSeen.length, 1);
  assert.strictEqual(deepTopSeen[0]!.count, 2);

  // Relevant update notifies focus lens + root subscribe with immutable prior snapshots
  obj.setKey('user', { name: 'Grace' });
  deep.setKey('user', { name: 'Grace' });
  assert.strictEqual(objLens.get(), 'Grace');
  assert.strictEqual(nestedObjLens.get(), 'Grace');
  assert.strictEqual(deepLens.get(), 'Grace');
  assert.deepStrictEqual(objLensSeen, ['Grace']);
  assert.deepStrictEqual(nestedObjLensSeen, ['Grace']);
  assert.deepStrictEqual(deepLensSeen, ['Grace']);
  assert.strictEqual(objTopSeen[0]!.user.name, 'Ada'); // prior snapshot stayed immutable
  assert.strictEqual(objTopSeen[1]!.user.name, 'Grace');

  // Writeback through lens updates backing scoped store
  objLens.set('Linus');
  deepLens.set('Linus');
  assert.strictEqual(obj.get().user.name, 'Linus');
  assert.strictEqual(deep.get().user.name, 'Linus');
  assert.deepStrictEqual(objLensSeen, ['Grace', 'Linus']);
  assert.deepStrictEqual(nestedObjLensSeen, ['Grace', 'Linus']);
  assert.deepStrictEqual(deepLensSeen, ['Grace', 'Linus']);

  uObjLens();
  uNestedObjLens();
  uObjTop();
  uDeepLens();
  uDeepTop();
  assert.strictEqual(subLinkCount(objDep), 0);
  assert.strictEqual(subLinkCount(deepDep), 0);
  assert.deepStrictEqual(objHookEvents, ['watched', 'cleanup', 'unwatched']);
  assert.deepStrictEqual(deepHookEvents, ['watched', 'cleanup', 'unwatched']);
  uObjW();
  uObjU();
  uDeepW();
  uDeepU();

  // Top-level subscribe() on SSR-scoped stores must remain strict no-ops
  const ssrScope = createScope({ mode: 'ssr' });
  const ssrObj = createObjectStore(ssrScope, { a: 1 });
  const ssrDeep = createDeepStore(ssrScope, { a: 1 });
  let ssrCalls = 0;
  const uSsrObj = subscribe(ssrObj, () => {
    ssrCalls++;
  });
  const uSsrDeep = subscribe(ssrDeep, () => {
    ssrCalls++;
  });
  ssrObj.setKey('a', 2);
  ssrDeep.setKey('a', 2);
  assert.strictEqual(ssrCalls, 0);
  assert.strictEqual(subLinkCount((ssrObj as unknown as { _dep: AtomNode<number> })._dep), 0);
  assert.strictEqual(subLinkCount((ssrDeep as unknown as { _dep: AtomNode<number> })._dep), 0);
  uSsrObj();
  uSsrDeep();

  // 2) createDraft() isolation, discard, commit, and STM verifyReads for ObjectStore & DeepStore
  const draftObj = createObjectStore(sc, { user: { name: 'Ada' }, count: 10 });
  const draftDeep = createDeepStore(sc, { user: { name: 'Ada' }, count: 10 });
  const draftObjLens = focus(draftObj, 'user', 'name');
  const draftDeepSel = draftDeep.select((s) => `${s.user.name}:${s.count}`);

  // Discard isolates all store mutations (set, setKey, focus lens)
  const d1 = createDraft(sc);
  d1.set(draftObj, { user: { name: 'DraftObj' }, count: 99 });
  d1.run(() => {
    draftObj.setKey('count', 100);
    draftDeep.setKey('count', 200);
  });
  d1.set(draftObjLens, 'LensDraft');
  assert.deepStrictEqual(d1.get(draftObj), { user: { name: 'LensDraft' }, count: 100 });
  assert.strictEqual(d1.get(draftObjLens), 'LensDraft');
  assert.strictEqual(d1.get(draftDeep).count, 200);
  assert.strictEqual(d1.get(draftDeepSel), 'Ada:200');
  // Live stores remain completely untouched while draft is open
  assert.deepStrictEqual(draftObj.get(), { user: { name: 'Ada' }, count: 10 });
  assert.deepStrictEqual(draftDeep.get(), { user: { name: 'Ada' }, count: 10 });
  d1.discard();
  assert.deepStrictEqual(draftObj.get(), { user: { name: 'Ada' }, count: 10 });
  assert.deepStrictEqual(draftDeep.get(), { user: { name: 'Ada' }, count: 10 });

  // Commit applies atomically and notifies subscribers
  const dObjNotifs: number[] = [];
  const dDeepNotifs: number[] = [];
  const uDObj = draftObj.subscribeField(
    (s) => s.count,
    (v) => dObjNotifs.push(v),
  );
  const uDDeep = draftDeep.subscribeField(
    (s) => s.count,
    (v) => dDeepNotifs.push(v),
  );

  const d2 = createDraft(sc);
  assert.strictEqual(d2.get(draftObj).count, 10);
  assert.strictEqual(d2.get(draftDeep).count, 10);
  d2.run(() => {
    draftObj.setKey('count', 11);
    draftDeep.setKey('count', 12);
  });
  d2.commit({ verifyReads: true });
  assert.strictEqual(draftObj.get().count, 11);
  assert.strictEqual(draftDeep.get().count, 12);
  assert.deepStrictEqual(dObjNotifs, [11]);
  assert.deepStrictEqual(dDeepNotifs, [12]);

  // STM verifyReads detects concurrent live mutation on ObjectStore and DeepStore
  const d3 = createDraft(sc);
  assert.strictEqual(d3.get(draftObj).count, 11);
  d3.set(draftObj, { user: { name: 'Conflicted' }, count: 999 });
  draftObj.setKey('count', 15);
  assert.throws(() => d3.commit({ verifyReads: true }), StmConflictError);
  assert.strictEqual(draftObj.get().count, 15);

  const d4 = createDraft(sc);
  assert.strictEqual(d4.get(draftDeepSel), 'Ada:12');
  d4.set(draftDeep, { user: { name: 'Conflicted' }, count: 999 });
  draftDeep.setKey('count', 25);
  assert.throws(() => d4.commit({ verifyReads: true }), StmConflictError);
  assert.strictEqual(draftDeep.get().count, 25);

  // Committed vs effective Draft base with active OptimisticLayer on ObjectStore.field()
  const countField = draftObj.field('count');
  const optLayer = createOptimisticLayer(sc);
  optLayer.update(countField, (n) => n + 100); // committed: 15, effective: 115
  assert.strictEqual(draftObj.get().count, 115);

  const dCommitted = createDraft(sc, { base: 'committed' });
  const dEffective = createDraft(sc, { base: 'effective' });
  assert.strictEqual(dCommitted.get(draftObj).count, 15);
  assert.strictEqual(dEffective.get(draftObj).count, 115);

  dCommitted.run(() => draftObj.setKey('user', { name: 'Grace' }));
  dEffective.run(() => draftObj.setKey('user', { name: 'StaleEffective' }));

  // Reverting ONLY the optimistic layer must conflict effective draft, NOT committed draft
  optLayer.revert();
  assert.strictEqual(draftObj.get().count, 15);
  assert.throws(() => dEffective.commit({ verifyReads: true }), StmConflictError);
  dCommitted.commit({ verifyReads: true });
  assert.strictEqual(draftObj.get().user.name, 'Grace');
  assert.strictEqual(draftObj.get().count, 15);

  uDObj();
  uDDeep();

  // 3) hydratable(signal, key) with ObjectStore, DeepStore, focus(), and custom WritableSignal
  const srv = createScope({ mode: 'ssr' });
  const srvObj = hydratable(createObjectStore(srv, { theme: 'light', n: 1 }), 'obj');
  const srvDeep = hydratable(createDeepStore(srv, { nested: { flag: false } }), 'deep');
  const srvRoot = atom({ profile: { name: 'Init' } }, { scope: srv });
  const srvLens = hydratable(focus(srvRoot, 'profile', 'name'), 'userName');

  let customSrvVal = 'srv-0';
  const srvCustom: WritableSignal<string> = {
    get: () => customSrvVal,
    set: (next) => {
      customSrvVal = typeof next === 'function' ? next(customSrvVal) : next;
    },
  };
  hydratable(srvCustom, 'custom', { scope: srv });

  srvObj.setKey('theme', 'dark');
  srvDeep.setKey('nested', { flag: true });
  srvLens.set('Ada');
  srvCustom.set('srv-1');

  const payload = dehydrate(srv);
  assert.deepStrictEqual(payload, {
    obj: { theme: 'dark', n: 1 },
    deep: { nested: { flag: true } },
    userName: 'Ada',
    custom: 'srv-1',
  });

  // Out-of-order client hydration BEFORE registering stores/lenses
  const cli = createScope();
  hydrate(cli, payload);
  assert.strictEqual((cli as ScopeImpl)._hydrated?.size, 4);

  const cliObj = hydratable(createObjectStore(cli, { theme: 'light', n: 0 }), 'obj');
  const cliDeep = hydratable(createDeepStore(cli, { nested: { flag: false } }), 'deep');
  const cliRoot = atom({ profile: { name: '' } }, { scope: cli });
  const cliLens = hydratable(focus(cliRoot, 'profile', 'name'), 'userName');
  let customCliVal = 'cli-0';
  const cliCustom: WritableSignal<string> = {
    get: () => customCliVal,
    set: (next) => {
      customCliVal = typeof next === 'function' ? next(customCliVal) : next;
    },
  };
  hydratable(cliCustom, 'custom', { scope: cli });

  assert.strictEqual((cli as ScopeImpl)._hydrated, undefined);
  assert.deepStrictEqual(cliObj.get(), { theme: 'dark', n: 1 });
  assert.deepStrictEqual(cliDeep.get(), { nested: { flag: true } });
  assert.strictEqual(cliLens.get(), 'Ada');
  assert.strictEqual(cliRoot.get().profile.name, 'Ada');
  assert.strictEqual(cliCustom.get(), 'srv-1');

  // dehydrate() excludes active optimistic overlays on both ObjectStore.field() and focus()
  const cliLayer = createOptimisticLayer(cli);
  cliLayer.update(cliObj.field('n'), (n) => n + 50);
  cliLayer.update(cliLens, () => 'OptimisticName');
  assert.strictEqual(cliObj.get().n, 51);
  assert.strictEqual(cliLens.get(), 'OptimisticName');
  assert.deepStrictEqual(dehydrate(cli), {
    obj: { theme: 'dark', n: 1 },
    deep: { nested: { flag: true } },
    userName: 'Ada',
    custom: 'srv-1',
  });

  // In-order hydrate() updates committed base and rebases active optimistic overlays
  hydrate(cli, {
    obj: { theme: 'solarized', n: 10 },
    deep: { nested: { flag: false } },
    userName: 'Grace',
  });
  assert.strictEqual(cliObj.get().theme, 'solarized');
  assert.strictEqual(cliObj.get().n, 60); // 10 + 50 optimistic rebase
  assert.strictEqual(cliDeep.get().nested.flag, false);
  assert.strictEqual(cliLens.get(), 'OptimisticName'); // optimistic intent still layered
  cliLayer.revert();
  assert.strictEqual(cliObj.get().n, 10);
  assert.strictEqual(cliLens.get(), 'Grace');

  // Invalid non-signal still throws TypeError
  assert.throws(() => hydratable({} as unknown as WritableSignal<number>, 'bad'), TypeError);
}

function testThrowingErrorReporterIsolation(): void {
  // 1. Throwing onError reporter during effect flush must still drain sibling effects
  //    and rethrow the original effect error.
  {
    const scope = createScope();
    const a = atom(1, { scope: scope });
    const seen: number[] = [];
    const reported: string[] = [];

    const stopInspector = attachInspector(scope, {
      onError(err, source) {
        reported.push(`${source}:${err instanceof Error ? err.message : String(err)}`);
        throw new Error('reporter-boom');
      },
    });

    const stop1 = subscribe(
      a,
      (v) => {
        if (v === 2) throw new Error('effect-boom');
      },
      scope,
    );
    const stop2 = subscribe(
      a,
      (v) => {
        seen.push(v);
      },
      scope,
    );

    assert.throws(() => a.set(2), /effect-boom/);
    assert.deepStrictEqual(seen, [2]);
    assert.deepStrictEqual(reported, ['effect:effect-boom']);

    // Scope remains healthy for subsequent writes
    a.set(3);
    assert.deepStrictEqual(seen, [2, 3]);

    stop1();
    stop2();
    stopInspector();
  }

  // 2. Throwing onError reporter during computed evaluation & custom comparator failure
  //    (both standalone read and inside flushScope with sibling effects).
  {
    const scope = createScope();
    const a = atom(1, { scope: scope });
    let failEq = false;
    const derived = computed(
      () => {
        const v = a.get();
        if (v === 0) throw new Error('compute-boom');
        return v * 10;
      },
      {
        equals(prev, next) {
          if (failEq) throw new Error('eq-boom');
          return Object.is(prev, next);
        },
        scope: scope,
      },
    );
    assert.strictEqual(derived.get(), 10);

    const siblingSeen: number[] = [];
    const derivedSeen: number[] = [];
    const reported: string[] = [];
    const stopInspector = attachInspector(scope, {
      onError(err, source) {
        reported.push(`${source}:${err instanceof Error ? err.message : String(err)}`);
        throw new Error('reporter-boom');
      },
    });

    const stopD = subscribe(derived, (v) => derivedSeen.push(v), scope);
    const stopS = subscribe(a, (v) => siblingSeen.push(v), scope);

    // Compute throws during flush while reporter also throws
    assert.throws(() => a.set(0), /compute-boom/);
    assert.deepStrictEqual(siblingSeen, [0]);
    assert.deepStrictEqual(reported, ['compute:compute-boom']);

    // Recovers cleanly when upstream returns to valid input
    a.set(2);
    assert.deepStrictEqual(derivedSeen, [20]);
    assert.deepStrictEqual(siblingSeen, [0, 2]);

    // Comparator throws during flush while reporter also throws
    failEq = true;
    assert.throws(() => a.set(3), /eq-boom/);
    assert.deepStrictEqual(siblingSeen, [0, 2, 3]);
    assert.deepStrictEqual(reported, ['compute:compute-boom', 'compute:eq-boom']);

    // Recovers cleanly once comparator stops throwing
    failEq = false;
    assert.strictEqual(derived.get(), 30);
    a.set(4);
    assert.deepStrictEqual(derivedSeen, [20, 40]);

    stopD();
    stopS();
    stopInspector();
  }

  // 3. Throwing onError reporter during flushHook failure must still drain queued effects.
  {
    const scope = createScope();
    const a = atom(1, { scope: scope });
    const seen: number[] = [];
    const reported: string[] = [];
    const stopInspector = attachInspector(scope, {
      onError(err, source) {
        reported.push(`${source}:${err instanceof Error ? err.message : String(err)}`);
        throw new Error('reporter-boom');
      },
    });
    const stopSub = subscribe(a, (v) => seen.push(v), scope);

    assert.throws(() => {
      batch(() => {
        scheduleFlushHook(scope as ScopeImpl, () => {
          throw new Error('hook-boom');
        });
        a.set(2);
      }, scope);
    }, /hook-boom/);

    assert.deepStrictEqual(seen, [2]);
    assert.deepStrictEqual(reported, ['flushHook:hook-boom']);

    stopSub();
    stopInspector();
  }
}

function testP0CoreAndSubpathDefectRegressions(): void {
  // 1. Unwatched single-root cache (_r) must clear across watched -> unwatched dynamic dep expansion
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    const b = atom(10, { scope: sc });
    const c = computed(() => (a.get() === 1 ? 100 : b.get()), { scope: sc });
    assert.strictEqual(c.get(), 100); // caches _r = a
    const stop = c.subscribe(() => {});
    a.set(2); // watched recompute expands deps to [a, b]
    stop(); // becomes unwatched
    assert.strictEqual(c.get(), 10);
    b.set(999);
    assert.strictEqual(c.get(), 999);
  }

  // 2. propagate() error recovery over a deep diamond DAG stays O(V+E) linear (no 2^D blowup)
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    let fail = false;
    const errNode = computed(
      () => {
        const v = a.get();
        if (fail) throw new Error('diamond-boom');
        return v;
      },
      { scope: sc },
    );
    let prev: ReturnType<typeof computed<number>> = errNode;
    for (let i = 0; i < 30; i++) {
      const p = prev;
      const l = computed(() => p.get() + 1, { scope: sc });
      const r = computed(() => p.get() + 2, { scope: sc });
      prev = computed(() => l.get() + r.get(), { scope: sc });
    }
    const seen: number[] = [];
    const stop = prev.subscribe((v) => seen.push(v));
    fail = true;
    assert.throws(() => a.set(2), /diamond-boom/);
    fail = false;
    const t0 = performance.now();
    a.set(3);
    const dt = performance.now() - t0;
    stop();
    assert.strictEqual(seen.length, 1);
    assert.ok(dt < 100, `Expected linear diamond recovery, took ${dt.toFixed(1)}ms`);
  }

  // 3. OptimisticLayer.update() remains revertible when a subscriber throws during flush
  {
    const sc = createScope();
    const a = atom(0, { scope: sc });
    let throwSub = true;
    const stop = a.subscribe((v) => {
      if (throwSub && v === 1) throw new Error('opt-sub-boom');
    });
    const l = createOptimisticLayer(sc);
    assert.throws(() => l.update(a, (x) => x + 1), /opt-sub-boom/);
    assert.strictEqual(a.get(), 1);
    throwSub = false;
    l.revert();
    assert.strictEqual(a.get(), 0);
    stop();
  }

  // 4. ObjectStore.set(fn) receives committed snapshot and never bakes optimistic field overlays
  {
    const sc = createScope();
    const store = createObjectStore(sc, { name: 'Ada', count: 10 });
    const countField = store.field('count');
    const l = createOptimisticLayer(sc);
    l.update(countField, (n) => n + 5); // base=10, effective=15
    store.set((prev) => {
      assert.strictEqual(prev.count, 10);
      return { ...prev, name: 'Grace' };
    });
    assert.strictEqual(store.get().name, 'Grace');
    assert.strictEqual(store.get().count, 15);
    l.revert();
    assert.strictEqual(store.get().count, 10);
  }

  // 5. linkSub attaches subscriber before firing onWatched hooks; self-removing onWatched does not skip siblings
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    const c = computed(() => a.get() * 10, { scope: sc });
    const events: string[] = [];
    let rmSelf: (() => void) | undefined;
    rmSelf = onWatched(c, () => {
      events.push('w1');
      rmSelf?.();
      const tmp = c.subscribe(() => {});
      tmp();
    });
    const rmW2 = onWatched(c, () => {
      events.push('w2');
    });
    const rmU = onUnwatched(c, () => {
      events.push('unwatched');
    });
    const seen: number[] = [];
    const stop = c.subscribe((v) => seen.push(v));
    assert.deepStrictEqual(events, ['w1', 'w2']);
    a.set(2);
    assert.deepStrictEqual(seen, [20]);
    stop();
    assert.deepStrictEqual(events, ['w1', 'w2', 'unwatched']);
    rmW2();
    rmU();
  }

  // 6. syncFieldChange updates atom._version before flushing store subscribers under OptimisticLayer
  {
    const sc = createScope();
    const store = createObjectStore(sc, { a: 1 });
    const fieldA = store.field('a');
    const unwatchedComp = computed(() => fieldA.get() * 10, { scope: sc });
    assert.strictEqual(unwatchedComp.get(), 10);
    let observed = -1;
    const stop = store.subscribe(() => {
      observed = unwatchedComp.get();
    });
    const layer = createOptimisticLayer(sc);
    layer.update(fieldA, (x) => x + 1);
    assert.strictEqual(observed, 20);
    stop();
    layer.revert();
  }

  // 7. OptimisticLayer.settle() rolls back ObjectStore writes & Draft.commit() rolls back atomically on throw
  {
    const sc = createScope();
    const store = createObjectStore(sc, { a: 1, b: 2 });
    const aField = store.field('a');
    const layer = createOptimisticLayer(sc);
    layer.update(aField, (n) => n + 10);
    assert.throws(() => {
      layer.settle(() => {
        store.setKey('b', 99);
        throw new Error('store-settle-boom');
      });
    }, /store-settle-boom/);
    assert.strictEqual(store.get().a, 1);
    assert.strictEqual(store.get().b, 2);

    const x = atom(1, { scope: sc });
    let failEq = false;
    const y = atom(10, {
      equals(prev, next) {
        if (failEq) throw new Error('draft-eq-boom');
        return Object.is(prev, next);
      },
      scope: sc,
    });
    const draft = createDraft(sc);
    draft.set(x, 2);
    draft.set(y, 20);
    failEq = true;
    assert.throws(() => draft.commit(), /draft-eq-boom/);
    failEq = false;
    assert.strictEqual(x.get(), 1);
    assert.strictEqual(y.get(), 10);
  }

  // 8. Collection TopKSignal cache evicts unwatched views beyond bound & clears F_MUTABLE
  {
    const sc = createScope();
    const col = createCollection<{ id: number; score: number }, number>({
      scope: sc,
      getId: (r) => r.id,
      compare: (a, b) => b.score - a.score,
      initial: [{ id: 1, score: 10 }],
    });
    const top1 = col.topK(1);
    assert.strictEqual(((top1 as unknown as { flags: number }).flags & 1) === 0, true);
    const stopTop1 = top1.subscribe(() => {});
    const unwatched2 = col.topK(2);
    for (let k = 3; k <= 90; k++) {
      col.topK(k);
    }
    assert.strictEqual(col.topK(1), top1);
    assert.notStrictEqual(col.topK(2), unwatched2);
    stopTop1();
  }
}

function testP1LifecycleEffectsAndGuards(): void {
  // 1. effect() & scope.effect(): eager execution, dynamic deps, LIFO cleanups, batch coalescing,
  //    early cutoff, self-disposal, SSR no-op, and instrumentation classification ('effect', no onCompute)
  {
    const sc = createScope();
    const flag = atom(true, { scope: sc });
    const a = atom(1, { scope: sc });
    const b = atom(10, { scope: sc });
    const parity = computed(() => a.get() % 2, { scope: sc });
    const events: string[] = [];
    const computes: unknown[] = [];
    const errors: Array<{ source: string; msg: string }> = [];
    const stopInsp = attachInspector(sc, {
      onCompute(e) {
        computes.push(e.target);
      },
      onError(err, source) {
        errors.push({ source, msg: err instanceof Error ? err.message : String(err) });
      },
    });

    const stopEff = effect(
      (onCleanup) => {
        const useA = flag.get();
        const v = useA ? parity.get() : b.get();
        events.push(`run:${useA ? 'A' : 'B'}:${v}`);
        onCleanup(() => events.push(`c1:${v}`));
        onCleanup(() => events.push(`c2:${v}`));
        return () => events.push(`ret:${v}`);
      },
      { scope: sc },
    );

    assert.deepStrictEqual(events, ['run:A:1']);
    // Only `parity` computed should have triggered onCompute (NOT the internal effect runner)
    assert.strictEqual(computes.length, 1);
    assert.strictEqual(computes[0], parity);

    // Early cutoff: a=1 -> a=3 keeps parity=1, so effect must NOT re-run
    a.set(3);
    assert.deepStrictEqual(events, ['run:A:1']);

    // Batch coalescing + LIFO cleanup order (returned cleanup runs first, then c2, then c1)
    batch(() => {
      a.set(4);
      a.set(6);
    }, sc);
    assert.deepStrictEqual(events, ['run:A:1', 'ret:1', 'c2:1', 'c1:1', 'run:A:0']);

    // Dynamic dependency switch: switch to `b`; mutating `a` must no longer re-run effect
    flag.set(false);
    assert.deepStrictEqual(events.slice(-4), ['ret:0', 'c2:0', 'c1:0', 'run:B:10']);
    assert.strictEqual(subLinkCount(a), 0);
    a.set(7);
    assert.strictEqual(events[events.length - 1], 'run:B:10');

    // Manual dispose runs final cleanups in LIFO order and is idempotent
    stopEff();
    stopEff();
    assert.deepStrictEqual(events.slice(-3), ['ret:10', 'c2:10', 'c1:10']);
    b.set(20);
    assert.strictEqual(events[events.length - 1], 'c1:10');

    // Self-disposal inside effect run + immediate cleanup execution
    const trig = atom(0, { scope: sc });
    const selfLog: string[] = [];
    let stopSelf!: () => void;
    stopSelf = effect(
      (onCleanup) => {
        const v = trig.get();
        selfLog.push(`self:${v}`);
        if (v === 1) {
          stopSelf();
          onCleanup(() => selfLog.push('immediate-after-stop'));
        }
        return () => selfLog.push(`ret:${v}`);
      },
      { scope: sc },
    );
    trig.set(1);
    trig.set(2);
    assert.deepStrictEqual(selfLog, ['self:0', 'ret:0', 'self:1', 'immediate-after-stop', 'ret:1']);

    // Effect error classification is 'effect' (not 'compute')
    const boom = atom(false, { scope: sc });
    const stopBoom = effect(
      () => {
        if (boom.get()) throw new Error('user-effect-boom');
      },
      { scope: sc },
    );
    assert.throws(() => boom.set(true), /user-effect-boom/);
    assert.deepStrictEqual(errors, [{ source: 'effect', msg: 'user-effect-boom' }]);
    stopBoom();
    stopInsp();

    // SSR mode effect is a silent no-op
    const ssr = createScope({ mode: 'ssr' });
    let ssrRuns = 0;
    const stopSsr = effect(
      () => {
        ssrRuns++;
      },
      { scope: ssr },
    );
    assert.strictEqual(ssrRuns, 0);
    stopSsr();
  }

  // 2. scope.dispose() tears down subscriptions, hooks, effects, AtomMap TTLs, SyncBridge, and Inspector
  {
    const sc = createScope();
    const scImpl = sc as ScopeImpl;
    const a = hydratable('dispose-k', 1, { scope: sc });
    const log: string[] = [];
    const rmW = onWatched(a, () => {
      log.push('watched');
      return () => log.push('watch-cleanup');
    });
    const rmU = onUnwatched(a, () => log.push('unwatched'));
    const subSeen: number[] = [];
    subscribe(a, (v) => subSeen.push(v), sc);
    effect(
      (onCleanup) => {
        const v = a.get();
        log.push(`eff:${v}`);
        onCleanup(() => log.push(`eff-clean:${v}`));
      },
      { scope: sc },
    );

    // AtomMap with TTL, SyncBridge, and Inspector should all detach on scope.dispose()
    const map = createAtomMap(sc, () => 0, { ttl: 60_000 });
    map.set('k', 42);
    let bridgeUnsubCount = 0;
    createSyncBridge(sc, {
      push: () => {},
      subscribe: () => () => {
        bridgeUnsubCount++;
      },
    });
    attachInspector(sc, {
      onWrite: () => {},
    });
    assert.ok(scImpl._inst !== undefined);
    assert.strictEqual(sc.disposed, false);

    disposeScope(sc);
    disposeScope(sc); // idempotent
    assert.strictEqual(sc.disposed, true);
    assert.strictEqual(scImpl._inst, undefined);
    assert.strictEqual(bridgeUnsubCount, 1);
    assert.strictEqual(subLinkCount(a), 0);
    assert.ok(log.includes('eff-clean:1'));
    assert.ok(log.includes('watch-cleanup'));
    assert.ok(log.includes('unwatched'));

    // Subsequent writes and subscriptions after dispose are silent no-ops
    let postSubCalls = 0;
    const postStop = subscribe(a, () => postSubCalls++, sc);
    let postEffCalls = 0;
    const postEffStop = effect(
      () => {
        postEffCalls++;
      },
      { scope: sc },
    );
    a.set(99);
    assert.deepStrictEqual(subSeen, []);
    assert.strictEqual(postSubCalls, 0);
    assert.strictEqual(postEffCalls, 0);
    postStop();
    postEffStop();
    rmW();
    rmU();

    // Disposing scope during initial effect run must not leave orphan subscription
    const sc2 = createScope();
    const x = atom(1, { scope: sc2 });
    const cleaned: string[] = [];
    effect(
      (onCleanup) => {
        void x.get();
        onCleanup(() => cleaned.push('ran'));
        disposeScope(sc2);
      },
      { scope: sc2 },
    );
    assert.strictEqual(sc2.disposed, true);
    assert.strictEqual(subLinkCount(x), 0);
    assert.deepStrictEqual(cleaned, ['ran']);
  }

  // 3. Cross-scope safety guards for OptimisticLayer, Draft, and SyncBridge
  {
    const scA = createScope();
    const scB = createScope();
    const atomB = atom(1, { scope: scB });
    const compB = computed(() => atomB.get() * 2, { scope: scB });
    const storeB = createObjectStore(scB, { k: 1 });

    const layerA = createOptimisticLayer(scA);
    assert.throws(() => layerA.update(atomB, (v) => v + 1), /different scope/);

    const draftA = createDraft(scA);
    assert.throws(() => draftA.get(atomB), /different scope/);
    assert.throws(() => draftA.set(atomB, 2), /different scope/);
    assert.throws(() => draftA.get(compB), /different scope/);
    assert.throws(() => draftA.get(storeB), /different scope/);
    assert.throws(() => draftA.set(storeB, { k: 2 }), /different scope/);
    draftA.discard();

    assert.throws(
      () =>
        createSyncBridge(
          scA,
          { push: () => {}, subscribe: () => () => {} },
          { atoms: { foreign: atomB } },
        ),
      /different scope/,
    );
  }

  // 4. Nested scope flush error attribution must not leak across scopes
  {
    const outer = createScope();
    const inner = createScope();
    const outerA = atom(0, { scope: outer });
    const innerA = atom(0, { scope: inner });
    const outerErrors: string[] = [];
    const innerErrors: string[] = [];

    const stopOuterInsp = attachInspector(outer, {
      onError(_err, source) {
        outerErrors.push(source);
      },
    });
    const stopInnerInsp = attachInspector(inner, {
      onError(_err, source) {
        innerErrors.push(source);
      },
    });

    const stopInnerSub = subscribe(innerA, () => {}, inner);
    const stopOuterSub = subscribe(
      outerA,
      (v) => {
        if (v === 1) {
          // Trigger a flushHook error in inner scope inside outer's effect
          try {
            batch(() => {
              scheduleFlushHook(inner as ScopeImpl, () => {
                throw new Error('inner-hook-boom');
              });
              innerA.set(1);
            }, inner);
          } catch {
            // swallow inner error
          }
          throw new Error('outer-effect-boom');
        }
      },
      outer,
    );

    assert.throws(() => outerA.set(1), /outer-effect-boom/);
    assert.deepStrictEqual(innerErrors, ['flushHook']);
    assert.deepStrictEqual(outerErrors, ['effect']);

    stopOuterSub();
    stopInnerSub();
    stopOuterInsp();
    stopInnerInsp();
  }
}

function testP0CoreStoreAndTxRegressions(): void {
  // 1) Single-root `_r` / `_rv` stale-read regression (Path 1: watched -> unwatched dep expansion)
  {
    const sc = createScope();
    const flag = atom(true, { scope: sc });
    const b = atom(10, { scope: sc });
    const c = computed(() => (flag.get() ? 1 : b.get()), { scope: sc });
    assert.strictEqual(c.get(), 1); // unwatched: caches _r = flag
    const stop = c.subscribe(() => {});
    flag.set(false); // watched: expands deps to [flag, b]
    assert.strictEqual(c.get(), 10);
    stop(); // unwatched: must clear stale _r
    assert.strictEqual(c.get(), 10);
    b.set(999);
    assert.strictEqual(c.get(), 999);
  }

  // 2) Single-root `_r` / `_rv` stale-read regression (Path 2: pure unwatched transitive multi-root)
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    const b = atom(1, { scope: sc });
    const c1 = computed(() => (a.get() > 0 ? 1 : b.get()), { scope: sc });
    const c2 = computed(() => c1.get(), { scope: sc });
    assert.strictEqual(c2.get(), 1); // c1._r = a, c2._r = a
    a.set(0);
    assert.strictEqual(c1.get(), 1); // c1 expands to [a, b] with early cutoff (version unchanged)
    assert.strictEqual(c2.get(), 1); // pullSlow must NOT refresh stale c2._r = a
    b.set(999);
    assert.strictEqual(c2.get(), 999);
  }

  // 3) Rollback ABA version collision: unwatched computed read mid-failed-settle must never go stale
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    const b = atom(10, { scope: sc });
    const cb = computed(() => b.get() * 2, { scope: sc });
    const seenB: number[] = [];
    const stopB = b.subscribe((v) => seenB.push(v));

    const layer = createOptimisticLayer(sc);
    layer.update(a, (v) => v + 1);
    assert.throws(() => {
      layer.settle(() => {
        b.set(30);
        assert.strictEqual(cb.get(), 60); // reads speculative value at bumped version
        throw new Error('settle-abort');
      });
    }, /settle-abort/);

    // Direct subscriber must observe zero flicker on rollback
    assert.deepStrictEqual(seenB, []);
    assert.strictEqual(b.get(), 10);
    assert.strictEqual(cb.get(), 20);

    // Subsequent normal write must advance past all prior versions (zero ABA collision)
    b.set(99);
    assert.strictEqual(cb.get(), 198);
    assert.deepStrictEqual(seenB, [99]);
    stopB();
  }

  // 4) propagate() F_ERROR diamond recovery stays O(V+E), never exponential O(2^D)
  {
    const sc = createScope();
    const src = atom(1, { scope: sc });
    const flaky = computed(
      () => {
        const v = src.get();
        if (v === 0) throw new Error('boom');
        return v;
      },
      { scope: sc },
    );
    let left = flaky;
    let right = flaky;
    for (let i = 0; i < 32; i++) {
      const l = left;
      const r = right;
      left = computed(() => l.get() + r.get() - r.get(), { scope: sc });
      right = computed(() => r.get() + l.get() - l.get(), { scope: sc });
    }
    const tail = computed(() => left.get() + right.get(), { scope: sc });
    const seen: number[] = [];
    const stop = tail.subscribe((v) => seen.push(v));
    assert.throws(() => src.set(0), /boom/);
    src.set(5);
    assert.strictEqual(tail.get(), 10);
    assert.deepStrictEqual(seen, [10]);
    stop();
  }

  // 5) Throwing onUnwatched hooks & self-unregistering onWatched hooks never corrupt/leak links
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    const b = atom(2, { scope: sc });
    let watchedOrder: string[] = [];
    let stopW1!: () => void;
    stopW1 = onWatched(a, () => {
      watchedOrder.push('w1');
      stopW1();
    });
    const stopW2 = onWatched(a, () => {
      watchedOrder.push('w2');
    });
    const stopA = a.subscribe(() => {});
    assert.deepStrictEqual(watchedOrder, ['w1', 'w2']);
    stopA();
    stopW2();

    // Throwing onUnwatched on dep `a` must still unlink sibling dep `b` and fire comp's own hook
    const flag = atom(true, { scope: sc });
    let compUnwatched = false;
    const stopBadA = onUnwatched(a, () => {
      throw new Error('unwatch-a-boom');
    });
    const c = computed(() => (flag.get() ? a.get() + b.get() : 42), {
      onUnwatched: () => {
        compUnwatched = true;
      },
      scope: sc,
    });
    const stopC = c.subscribe(() => {});
    assert.throws(() => stopC(), /unwatch-a-boom/);
    assert.strictEqual(subLinkCount(a), 0);
    assert.strictEqual(subLinkCount(b), 0);
    assert.strictEqual(compUnwatched, true);

    // Dynamic dep drop throwing onUnwatched must still commit new value & unlink remaining stale deps
    const stopC2 = c.subscribe(() => {});
    assert.throws(() => flag.set(false), /unwatch-a-boom/);
    assert.strictEqual(c.get(), 42);
    assert.strictEqual(subLinkCount(a), 0);
    assert.strictEqual(subLinkCount(b), 0);
    stopC2();
    stopBadA();
  }

  // 6) ObjectStore.set(updater) passes committed base & syncFieldChange re-entrancy stays consistent
  {
    const sc = createScope();
    const store = createObjectStore(sc, { count: 1, name: 'ada' });
    const countField = store.field('count');
    const layer = createOptimisticLayer(sc);
    layer.update(countField, (n) => n + 10);
    assert.strictEqual(store.get().count, 11);

    // Functional store.set(prev => ...) must read committed base (count=1), not optimistic 11
    store.set((prev) => ({ ...prev, name: 'grace' }));
    assert.strictEqual(store.get().name, 'grace');
    assert.strictEqual(store.get().count, 11); // rebased: 1 + 10
    layer.revert();
    assert.strictEqual(store.get().count, 1);

    // Re-entrant write to field inside store.subscribe() during optimistic layer update must win
    let reentered = false;
    const stopStore = store.subscribe((snap) => {
      if (!reentered && snap.count === 6) {
        reentered = true;
        countField.set(99);
      }
    });
    const layer2 = createOptimisticLayer(sc);
    layer2.update(countField, (n) => n + 5);
    assert.strictEqual(reentered, true);
    assert.strictEqual(store.get().count, 104); // base 99 + optimistic +5
    assert.strictEqual(countField.get(), 104);
    layer2.revert();
    assert.strictEqual(store.get().count, 99);
    assert.strictEqual(countField.get(), 99);
    stopStore();
  }

  // 7) Draft + ObjectStore / field() interop, diamond memoization, atomic rollback & cross-scope rejection
  {
    const sc = createScope();
    const other = createScope();
    const foreign = atom(1, { scope: other });
    const store = createObjectStore(sc, { a: 1, b: 2 });
    const aField = store.field('a');

    // Cross-scope target rejected by both OptimisticLayer and Draft
    const layer = createOptimisticLayer(sc);
    assert.throws(() => layer.update(foreign, (v) => v + 1), /different scope/);
    const dForeign = createDraft(sc);
    assert.throws(() => dForeign.get(foreign), /different scope/);
    dForeign.discard();

    // Draft sees cross-reads and preserves chronological write order between store and field()
    const d1 = createDraft(sc);
    d1.set(aField, 10);
    assert.strictEqual(d1.get(store).a, 10);
    d1.run(() => store.setKey('a', 20));
    assert.strictEqual(d1.get(aField), 20);
    d1.commit({ verifyReads: true });
    assert.strictEqual(store.get().a, 20);
    assert.strictEqual(aField.get(), 20);

    // STM conflict across store.field() read vs store.setKey() write
    const d2 = createDraft(sc);
    assert.strictEqual(d2.get(aField), 20);
    store.setKey('a', 30);
    assert.throws(() => d2.commit({ verifyReads: true }), StmConflictError);

    // Diamond computed inside Draft evaluates each node once (not O(2^D))
    const root = atom(1, { scope: sc });
    let evals = 0;
    let cur = computed(
      () => {
        evals++;
        return root.get();
      },
      { scope: sc },
    );
    for (let i = 0; i < 20; i++) {
      const prev = cur;
      cur = computed(
        () => {
          evals++;
          return prev.get() + prev.get() - prev.get();
        },
        { scope: sc },
      );
    }
    const dDia = createDraft(sc);
    dDia.set(root, 7);
    evals = 0;
    assert.strictEqual(dDia.get(cur), 7);
    assert.strictEqual(evals, 21);
    dDia.discard();

    // Draft commit rolls back atomically if a mid-commit write throws
    const okAtom = atom(1, { scope: sc });
    let boomEq = false;
    const badAtom = atom(1, {
      equals(x, y) {
        if (boomEq) throw new Error('commit-eq-boom');
        return Object.is(x, y);
      },
      scope: sc,
    });
    const dRollback = createDraft(sc);
    dRollback.set(okAtom, 100);
    dRollback.set(badAtom, 200);
    boomEq = true;
    assert.throws(() => dRollback.commit(), /commit-eq-boom/);
    boomEq = false;
    assert.strictEqual(okAtom.get(), 1);
    assert.strictEqual(badAtom.get(), 1);
  }

  // 8) OptimisticLayer.settle() rolls back ObjectStore & DeepStore writes on failure
  {
    const sc = createScope();
    const obj = createObjectStore(sc, { v: 1 });
    const deep = createDeepStore(sc, { nested: { v: 10 } });
    const flag = atom(0, { scope: sc });
    const layer = createOptimisticLayer(sc);
    layer.update(flag, (n) => n + 1);
    assert.throws(() => {
      layer.settle(() => {
        obj.setKey('v', 99);
        deep.setKey('nested', { v: 999 });
        throw new Error('store-settle-boom');
      });
    }, /store-settle-boom/);
    assert.strictEqual(obj.get().v, 1);
    assert.strictEqual(deep.get().nested.v, 10);
    assert.strictEqual(flag.get(), 0);
  }

  // 9) DeepStore.select() honors untracked(), Collection TopKSignal is read-only & throws atomically,
  //    AtomMap handles NaN delete & focus() guards array __proto__
  {
    const sc = createScope();
    const deep = createDeepStore(sc, { tracked: { x: 1 }, ignored: { y: 2 } });
    let runs = 0;
    const sel = deep.select((s) => {
      runs++;
      const y = untracked(() => s.ignored.y, sc);
      return s.tracked.x + y;
    });
    const stop = sel.subscribe(() => {});
    assert.strictEqual(sel.get(), 3);
    assert.strictEqual(runs, 1);
    deep.setKey('ignored', { y: 99 });
    assert.strictEqual(runs, 1); // untracked object access must NOT trigger recompute
    deep.setKey('tracked', { x: 2 });
    assert.strictEqual(runs, 2);
    assert.strictEqual(sel.get(), 101);
    stop();

    let throwCmp = false;
    const col = createCollection<{ id: number; score: number }, number>({
      scope: sc,
      getId: (r) => r.id,
      compare: (a, b) => {
        if (throwCmp) throw new Error('cmp-boom');
        return b.score - a.score;
      },
    });
    col.upsert({ id: 1, score: 10 });
    const top1 = col.topK(1) as unknown as WritableSignal<unknown>;
    assert.throws(() => top1.set([]), TypeError);
    assert.throws(() => top1.setValue?.([]), TypeError);
    throwCmp = true;
    assert.throws(() => col.upsert({ id: 2, score: 20 }), /cmp-boom/);
    throwCmp = false;
    assert.strictEqual(col.has(2), false);
    assert.strictEqual(col.size, 1);
    assert.strictEqual(col.indexedSize, 1);

    const map = createAtomMap<number, number>(sc, () => 0);
    const nanAtom = map.get(Number.NaN);
    nanAtom.set(42);
    assert.strictEqual(map.delete(Number.NaN), true);
    assert.strictEqual(map.has(Number.NaN), false);
    assert.notStrictEqual(map.get(Number.NaN), nanAtom);

    const arrAtom = atom<unknown[]>([1, 2], { scope: sc });
    const protoLens = focus(arrAtom, '__proto__' as unknown as number);
    protoLens.set({ polluted: true });
    assert.strictEqual(Array.isArray(arrAtom.get()), true);
    assert.strictEqual(({} as Record<string, unknown>).polluted, undefined);
  }
}

function testStoreDeleteKeyAndAtomMapMaxEntries(): void {
  // 1) ObjectStore.deleteKey: missing no-op, undefined key, presence selector, Draft, OptimisticLayer, onStoreWrite
  {
    const sc = createScope();
    const writes: Array<{ prevHasA: boolean; nextHasA: boolean; nextVal: unknown }> = [];
    const unsubInsp = attachInspector(sc, {
      onStoreWrite(event) {
        const p = event.prevValue as Record<string, unknown>;
        const n = event.nextValue as Record<string, unknown>;
        writes.push({
          prevHasA: Object.hasOwn(p, 'a'),
          nextHasA: Object.hasOwn(n, 'a'),
          nextVal: n.a,
        });
      },
    });
    const store = createObjectStore<Record<string, number | undefined>>(sc, {
      a: 1,
      b: undefined,
    });
    const hasAEvents: boolean[] = [];
    const hasBEvents: boolean[] = [];
    const stopHasA = store.subscribeField(
      (s) => 'a' in s,
      (v) => hasAEvents.push(v),
    );
    const stopHasB = store.subscribeField(
      (s) => Object.hasOwn(s, 'b'),
      (v) => hasBEvents.push(v),
    );

    // Missing key is a complete no-op
    let rootEvents = 0;
    const stopRoot = store.subscribe(() => rootEvents++);
    store.deleteKey('missing');
    assert.strictEqual(rootEvents, 0);
    assert.strictEqual(writes.length, 0);

    // Deleting a defined key and an explicit `undefined` key both trigger presence selectors
    store.deleteKey('a');
    assert.strictEqual(Object.hasOwn(store.get(), 'a'), false);
    assert.deepStrictEqual(hasAEvents, [false]);
    store.deleteKey('b');
    assert.strictEqual(Object.hasOwn(store.get(), 'b'), false);
    assert.deepStrictEqual(hasBEvents, [false]);
    assert.strictEqual(rootEvents, 2);
    assert.strictEqual(writes.length, 2);

    // Re-adding with `undefined` restores presence
    store.setKey('b', undefined);
    assert.strictEqual(Object.hasOwn(store.get(), 'b'), true);
    assert.deepStrictEqual(hasBEvents, [false, true]);

    // Draft deleteKey isolation, discard, verifyReads conflict, and clean commit
    store.setKey('a', 10);
    const dDiscard = createDraft(sc);
    dDiscard.run(() => store.deleteKey('a'));
    assert.strictEqual(Object.hasOwn(dDiscard.get(store), 'a'), false);
    assert.strictEqual(Object.hasOwn(store.get(), 'a'), true);
    dDiscard.discard();

    const dConflict = createDraft(sc);
    assert.strictEqual(dConflict.get(store).a, 10);
    dConflict.run(() => store.deleteKey('a'));
    store.setKey('a', 20);
    assert.throws(() => dConflict.commit({ verifyReads: true }), StmConflictError);
    assert.strictEqual(store.get().a, 20);

    const dClean = createDraft(sc);
    assert.strictEqual(dClean.get(store).a, 20);
    dClean.run(() => store.deleteKey('a'));
    dClean.commit({ verifyReads: true });
    assert.strictEqual(Object.hasOwn(store.get(), 'a'), false);

    // OptimisticLayer + deleteKey: rebase, rejecting updater atomic rollback, revert restores absence, settle rollback
    store.setKey('a', 5);
    const aField = store.field('a');
    const layer = createOptimisticLayer(sc);
    let rejectUndefined = false;
    layer.update(aField, (v) => {
      if (rejectUndefined && v === undefined) throw new Error('cannot-delete-a');
      return (v ?? 0) + 10;
    });
    assert.strictEqual(store.get().a, 15);
    assert.strictEqual(aField.get(), 15);

    // Rejecting updater preserves both committed (5) and effective (15)
    rejectUndefined = true;
    assert.throws(() => store.deleteKey('a'), /cannot-delete-a/);
    assert.strictEqual(aField.get(), 15);
    assert.strictEqual(store.get().a, 15);
    const checkCommitted = createDraft(sc, { base: 'committed' });
    assert.strictEqual(checkCommitted.get(store).a, 5);
    checkCommitted.discard();

    // Non-rejecting deleteKey while layer active: committed lacks 'a', effective keeps 10; revert removes 'a'!
    rejectUndefined = false;
    store.deleteKey('a');
    assert.strictEqual(store.get().a, 10);
    assert.strictEqual(aField.get(), 10);
    const checkCommitted2 = createDraft(sc, { base: 'committed' });
    assert.strictEqual(Object.hasOwn(checkCommitted2.get(store), 'a'), false);
    checkCommitted2.discard();

    // Failing settle rolls back store and sibling layers cleanly
    const sibling = createOptimisticLayer(sc);
    sibling.update(aField, (v) => (v ?? 0) + 1);
    assert.throws(() => {
      sibling.settle(() => {
        store.setKey('a', 99);
        throw new Error('fail-settle');
      });
    }, /fail-settle/);
    const checkCommitted3 = createDraft(sc, { base: 'committed' });
    assert.strictEqual(Object.hasOwn(checkCommitted3.get(store), 'a'), false);
    checkCommitted3.discard();

    // Reverting remaining layer restores true property absence (not { a: undefined })
    layer.revert();
    assert.strictEqual(Object.hasOwn(store.get(), 'a'), false);
    assert.strictEqual(aField.get(), undefined);

    // Setting undefined explicitly after deleted-under-layer restores key presence
    store.setKey('a', 1);
    const l2 = createOptimisticLayer(sc);
    l2.update(aField, (v) => (v ?? 0) + 3);
    store.deleteKey('a');
    store.setKey('a', undefined);
    l2.revert();
    assert.strictEqual(Object.hasOwn(store.get(), 'a'), true);
    assert.strictEqual(store.get().a, undefined);

    // store.set(store.get()) while optimistic layer is active must still commit effective snapshot
    store.setKey('a', 1);
    const l3 = createOptimisticLayer(sc);
    l3.update(aField, (v) => (v ?? 0) + 10);
    store.set(store.get());
    l3.revert();
    assert.strictEqual(store.get().a, 11);

    stopHasA();
    stopHasB();
    stopRoot();
    unsubInsp();
  }

  // 2) DeepStore.deleteKey: missing no-op, PathTrie nested selectors, Draft, onStoreWrite
  {
    const sc = createScope();
    let writes = 0;
    const unsubInsp = attachInspector(sc, {
      onStoreWrite() {
        writes++;
      },
    });
    const deep = createDeepStore<{ user?: { name: string }; other?: number }>(sc, {
      user: { name: 'Ada' },
      other: 1,
    });
    const names: Array<string | undefined> = [];
    const hasUser: boolean[] = [];
    const s1 = deep.subscribeField(
      (s) => s.user?.name,
      (v) => names.push(v),
    );
    const s2 = deep.subscribeField(
      (s) => 'user' in s,
      (v) => hasUser.push(v),
    );

    deep.deleteKey('other');
    assert.strictEqual(names.length, 0);
    assert.strictEqual(hasUser.length, 0);
    assert.strictEqual(writes, 1);

    // Missing key is a no-op
    deep.deleteKey('other');
    assert.strictEqual(writes, 1);

    deep.deleteKey('user');
    assert.strictEqual(Object.hasOwn(deep.get(), 'user'), false);
    assert.deepStrictEqual(names, [undefined]);
    assert.deepStrictEqual(hasUser, [false]);
    assert.strictEqual(writes, 2);

    // Draft deleteKey
    deep.setKey('other', 7);
    const d = createDraft(sc);
    d.run(() => deep.deleteKey('other'));
    assert.strictEqual(Object.hasOwn(d.get(deep), 'other'), false);
    assert.strictEqual(deep.get().other, 7);
    d.commit({ verifyReads: true });
    assert.strictEqual(Object.hasOwn(deep.get(), 'other'), false);

    s1();
    s2();
    unsubInsp();
  }

  // 3) AtomMapOptions.maxEntries: LRU order, peek non-promotion, watched/intent protection, unwatch shrink
  {
    const sc = createScope();
    const map = createAtomMap<string, number>(sc, () => 0, {
      eviction: 'none',
      maxEntries: 2,
    });
    map.get('a').set(1);
    map.get('b').set(2);
    assert.strictEqual(map.size, 2);

    // peek() must NOT promote 'a' in LRU order; get('a') DOES promote 'a'
    assert.strictEqual(map.peek('a')?.get(), 1);
    map.get('c'); // evicts 'a' (still LRU)
    assert.strictEqual(map.has('a'), false);
    assert.strictEqual(map.has('b'), true);
    assert.strictEqual(map.has('c'), true);

    // Promote 'b' via get(), then insert 'd' -> evicts 'c'
    map.get('b');
    map.get('d');
    assert.strictEqual(map.has('b'), true);
    assert.strictEqual(map.has('c'), false);
    assert.strictEqual(map.has('d'), true);

    // Watched atoms and atoms with active optimistic intents are protected from eviction
    const unsubB = map.get('b').subscribe(() => {});
    const layer = createOptimisticLayer(sc);
    layer.update(map.get('d'), (v) => v + 10);
    map.get('e'); // cannot evict 'b' (watched) or 'd' (active intent), so size temporarily exceeds 2
    assert.strictEqual(map.size, 3);
    assert.strictEqual(map.has('b'), true);
    assert.strictEqual(map.has('d'), true);
    assert.strictEqual(map.has('e'), true);

    // Unwatching shrinks back to maxEntries (evicting oldest unprotected unwatched entry 'b')
    unsubB();
    assert.strictEqual(map.size, 2);
    assert.strictEqual(map.has('b'), false);
    assert.strictEqual(map.has('d'), true);
    assert.strictEqual(map.has('e'), true);

    layer.revert();
    assert.strictEqual(map.size, 2);
  }
}

function testM1CoreHardeningRegressions(): void {
  // 1. resource({ lazy: true }) activated inside effect/createRoot survives caller disposal
  {
    const sc = createScope();
    const key = atom(1, { scope: sc });
    let loads = 0;
    const res = resource(
      () => {
        loads++;
        const k = key.get();
        return Promise.resolve(k * 10);
      },
      { scope: sc, lazy: true },
    );
    const stopRoot = createRoot((dispose) => {
      effect(
        () => {
          res.state.get();
        },
        { scope: sc },
      );
      return dispose;
    }, sc);
    assert.strictEqual(loads, 1);
    stopRoot();
    key.set(2);
    assert.strictEqual(loads, 2);
    res.refetch();
    assert.strictEqual(loads, 3);
    disposeScope(sc);
  }

  // 2. createSelector inside createRoot: Row 1 unmount does not kill Row 2
  {
    const sc = createScope();
    const active = atom(1, { scope: sc });
    const isSelected = createSelector(active, sc);
    const row2Seen: boolean[] = [];
    const disposeRow1 = createRoot((dispose) => {
      subscribe(isSelected(1), () => {}, sc);
      return dispose;
    }, sc);
    const disposeRow2 = createRoot((dispose) => {
      subscribe(isSelected(2), (v) => row2Seen.push(v), sc);
      return dispose;
    }, sc);
    disposeRow1();
    active.set(2);
    assert.deepStrictEqual(row2Seen, [true]);
    active.set(3);
    assert.deepStrictEqual(row2Seen, [true, false]);
    disposeRow2();
    disposeScope(sc);
  }

  // 3. linkSub throwing onWatched rolls back sub._deps so later recovery still tracks dep
  {
    const sc = createScope();
    const flag = atom(false, { scope: sc });
    const a = atom(1, { scope: sc });
    let shouldThrow = true;
    onWatched(a, () => {
      if (shouldThrow) {
        shouldThrow = false;
        throw new Error('transient-watch-fail');
      }
    });
    const c = computed(() => (flag.get() ? a.get() : 0), { scope: sc });
    const seen: number[] = [];
    const stop = subscribe(c, (v) => seen.push(v), sc);
    assert.throws(() => flag.set(true), /transient-watch-fail/);
    assert.strictEqual(c.get(), 1);
    a.set(2);
    assert.deepStrictEqual(seen, [2]);
    stop();
    disposeScope(sc);
  }

  // 4. runAtomic rollback on ObjectStore emits zero phantom SyncBridge patches
  {
    const sc = createScope();
    const obj = hydratable(createObjectStore({ count: 1 }, sc), 'obj', { scope: sc });
    const pushed: unknown[] = [];
    const bridge = createSyncBridge(sc, {
      push(patches) {
        pushed.push(patches);
      },
      subscribe() {
        return () => {};
      },
    });
    const layer = createOptimisticLayer(sc);
    layer.update(obj.field('count'), (v) => v + 5);
    assert.throws(
      () =>
        layer.settle(() => {
          obj.setKey('count', 99);
          throw new Error('settle-fail');
        }),
      /settle-fail/,
    );
    assert.strictEqual(obj.get().count, 1);
    assert.strictEqual(pushed.length, 0);
    bridge.dispose();
    disposeScope(sc);
  }

  // 5. setValue() inside STM Draft is a blind write (no spurious StmConflictError)
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    const draft = createDraft(sc);
    draft.run(() => {
      a.setValue(10);
    });
    a.set(2);
    draft.commit({ verifyReads: true });
    assert.strictEqual(a.get(), 10);
    disposeScope(sc);
  }

  // 6. QueryCollection.clear() notifies getSignal/hasSignal when size > 0 && indexedSize === 0
  {
    const sc = createScope();
    const col = createQueryCollection<{ id: number; ok: boolean }, number>({
      scope: sc,
      getId: (r) => r.id,
      compare: (a, b) => a.id - b.id,
      filter: (r) => r.ok,
      initial: [{ id: 1, ok: false }],
    });
    assert.strictEqual(col.size, 1);
    assert.strictEqual(col.indexedSize, 0);
    const has1 = col.hasSignal(1);
    const get1 = col.getSignal(1);
    assert.strictEqual(has1.get(), true);
    assert.deepStrictEqual(get1.get(), { id: 1, ok: false });
    col.clear();
    assert.strictEqual(has1.get(), false);
    assert.strictEqual(get1.get(), undefined);
    disposeScope(sc);
  }

  // 7. TransactionalCollection effective draft commits only draft-written keys
  {
    const sc = createScope();
    const col = createTransactionalCollection<{ id: number; v: number }, number>({
      scope: sc,
      getId: (r) => r.id,
      compare: (a, b) => a.id - b.id,
      initial: [
        { id: 1, v: 10 },
        { id: 2, v: 20 },
      ],
    });
    const layer = createOptimisticLayer(sc);
    col.upsert({ id: 1, v: 99 }, layer);
    const draft = createDraft(sc, { base: 'effective' });
    draft.run(() => {
      assert.strictEqual(col.get(1)?.v, 99);
      col.upsert({ id: 2, v: 200 });
    });
    draft.commit();
    layer.revert();
    assert.strictEqual(col.get(1)?.v, 10);
    assert.strictEqual(col.get(2)?.v, 200);
    disposeScope(sc);
  }

  // 8. reconcile() updates committed base even when server matches optimistic overlay
  {
    const sc = createScope();
    const store = createObjectStore({ name: 'old', count: 1 }, sc);
    const layer = createOptimisticLayer(sc);
    layer.update(store.field('count'), () => 5);
    reconcile(store, { name: 'old', count: 5 });
    layer.revert();
    assert.strictEqual(store.get().count, 5);
    disposeScope(sc);
  }

  // 9. createProjection exposes _dep (cross-scope subscribe works) and recovers after initial throw
  {
    const sc = createScope();
    const other = createScope();
    const src = atom(1, { scope: sc });
    let fail = true;
    const proj = createProjection(
      (draft) => {
        const v = src.get();
        if (fail) {
          fail = false;
          throw new Error('init-proj-fail');
        }
        draft.v = v;
      },
      { v: 0 },
      sc,
    );
    assert.throws(
      () =>
        proj.subscribeField(
          (s) => s.v,
          () => {},
        ),
      /init-proj-fail/,
    );
    const seen: number[] = [];
    const stop = proj.subscribeField(
      (s) => s.v,
      (v) => seen.push(v),
    );
    const crossSeen: number[] = [];
    const stopCross = subscribe(proj, (s) => crossSeen.push(s.v), other);
    src.set(2);
    assert.deepStrictEqual(seen, [2]);
    assert.deepStrictEqual(crossSeen, [2]);
    stop();
    stopCross();
    disposeScope(sc);
    disposeScope(other);
  }

  // 10. shallowEqual sparse arrays and non-enumerable properties
  const sparse: unknown[] = [];
  sparse.length = 2;
  assert.strictEqual(shallowEqual(sparse, []), false);
  const nonEnum = Object.defineProperty({ y: 2 }, 'x', { value: 1, enumerable: false });
  assert.strictEqual(shallowEqual({ x: 1 }, nonEnum), false);

  // 11. watch() cleans up subscription if source.get() throws
  {
    const sc = createScope();
    const a = atom(1, { scope: sc });
    const badSig = {
      get(): number {
        throw new Error('bad-get');
      },
      subscribe: (l: (v: number) => void) => a.subscribe(l),
    };
    assert.throws(() => watch(badSig, () => {}, { scope: sc }), /bad-get/);
    assert.strictEqual(subLinkCount(a), 0);
    disposeScope(sc);
  }

  // 12. onScopeDispose LIFO, detach, already-disposed immediate call, and scoped({ inherit: true })
  {
    const parent = createScope();
    const child = createChildScope(parent);
    const order: string[] = [];
    onScopeDispose(() => order.push('first'), child);
    const detach = onScopeDispose(() => order.push('detached'), child);
    onScopeDispose(() => order.push('second'), child);
    detach();

    const shared = scoped((s) => atom(1, { scope: s }), { inherit: true });
    const isolated = scoped((s) => atom(1, { scope: s }));
    const pShared = shared(parent);
    assert.strictEqual(shared(child), pShared);
    assert.notStrictEqual(isolated(child), isolated(parent));

    disposeScope(child);
    assert.deepStrictEqual(order, ['second', 'first']);
    let immediate = false;
    onScopeDispose(() => {
      immediate = true;
    }, child);
    assert.strictEqual(immediate, true);
    disposeScope(parent);
  }

  // 13. TransactionalCollection O3 full queries (has, indexedSize, topK, signals, upsertMany, clear, setFilter/setCompare)
  {
    const sc = createScope();
    interface Item {
      id: number;
      score: number;
      active: boolean;
    }
    const tc = createTransactionalCollection<Item, number>({
      scope: sc,
      getId: (x) => x.id,
      compare: (a, b) => b.score - a.score || a.id - b.id,
      filter: (x) => x.active,
      initial: [
        { id: 1, score: 10, active: true },
        { id: 2, score: 20, active: false },
      ],
    });
    assert.strictEqual(tc.has(1), true);
    assert.strictEqual(tc.has(99), false);
    assert.strictEqual(tc.size, 2);
    assert.strictEqual(tc.indexedSize, 1);
    assert.strictEqual(tc.sizeSignal.get(), 2);
    assert.strictEqual(tc.indexedSizeSignal.get(), 1);
    assert.strictEqual(tc.hasSignal(1).get(), true);
    assert.strictEqual(tc.getSignal(1).get()?.score, 10);
    assert.deepStrictEqual(
      tc.getTopK(2).map((r) => r.id),
      [1],
    );

    const topSig = tc.topK(2);
    const layer = createOptimisticLayer(sc);
    tc.upsertMany(
      [
        { id: 3, score: 30, active: true },
        { id: 4, score: 5, active: false },
      ],
      layer,
    );
    assert.strictEqual(tc.sizeSignal.get(), 4);
    assert.strictEqual(tc.indexedSizeSignal.get(), 2);
    assert.strictEqual(tc.hasSignal(3).get(), true);
    assert.deepStrictEqual(
      topSig.get().map((r) => r.id),
      [3, 1],
    );
    tc.clear(layer);
    assert.strictEqual(tc.sizeSignal.get(), 0);
    assert.strictEqual(tc.indexedSizeSignal.get(), 0);
    layer.revert();
    assert.strictEqual(tc.sizeSignal.get(), 2);

    tc.setFilter(undefined);
    assert.strictEqual(tc.indexedSizeSignal.get(), 2);
    assert.deepStrictEqual(
      topSig.get().map((r) => r.id),
      [2, 1],
    );
    tc.setCompare((a, b) => a.score - b.score || a.id - b.id);
    assert.deepStrictEqual(
      topSig.get().map((r) => r.id),
      [1, 2],
    );
    disposeScope(sc);
  }
}

export function test19OpticsCollectionsObjectCompatEdgeCases(): void {
  testOpticsEdgeCasesAndTypes();
  testCollectionsEdgeCases();
  testCollectionQueries();
  testDraftStoreKeys();
  testDraftStoreFuzz();
  testSettleRollback();
  testSelectorHandles();
  testChangeFeedOrder();
  testChangeFeedFuzz();
  testObjectAndCompatEdgeCases();
  testScopedStoreInteropDraftAndHydratable();
  testThrowingErrorReporterIsolation();
  testP0CoreAndSubpathDefectRegressions();
  testP1LifecycleEffectsAndGuards();
  testP0CoreStoreAndTxRegressions();
  testStoreDeleteKeyAndAtomMapMaxEntries();
  testM1CoreHardeningRegressions();
}
