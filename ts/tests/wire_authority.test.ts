import assert from 'node:assert/strict';
import {
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import { batch, createScope, effect, type WritableSignal } from '../packages/core/src/index.ts';
import {
  createWireAuthority,
  decodeCheckpoint,
  encodeCheckpoint,
  type WireAuthorityHandle,
  type WireAuthorityOptions,
  type WirePeerHandle,
  type WirePeerOptions,
  type WireTransaction,
} from '../packages/core/src/protocol/authority.ts';
import {
  createWireSession,
  decodeFrame,
  dehydrate,
  encodeFrame,
  hydratable,
  ReplayLog,
  type NackFrame,
  type StatePatch,
  type WireCapability,
  type WireFrame,
  type WireSessionOptions,
} from '../packages/core/src/protocol/index.ts';
import { createObjectStore } from '../packages/core/src/store/index.ts';
import { createOptimisticLayer } from '../packages/core/src/tx/index.ts';

interface Row {
  id: number;
  v: number;
}

const createRows = (scope: ReturnType<typeof createScope>) =>
  createTransactionalCollection<Row, number>({
    scope,
    getId: (row) => row.id,
    compare: (a, b) => a.id - b.id,
  });

/** A client of `authority` whose frames the test delivers by hand. */
function rawPeer(authority: WireAuthorityHandle, options?: WirePeerOptions) {
  const sent: WireFrame[] = [];
  let receive: ((frame: WireFrame) => void) | undefined;
  const peer = authority.connect(
    {
      send: (frame) => void sent.push(frame),
      subscribe(listener) {
        receive = listener;
        return () => (receive = undefined);
      },
    },
    options,
  );
  return {
    peer,
    take: () => sent.splice(0),
    raw: (frame: WireFrame) => receive?.(frame),
    hello: (afterSeq?: number, sessionId?: string) =>
      receive?.({
        v: 5,
        type: 'hello',
        peerId: 'raw',
        capabilities: ['ack', 'collections', 'resume', 'retry'],
        ...(afterSeq === undefined ? {} : { afterSeq }),
        ...(sessionId === undefined ? {} : { sessionId }),
      }),
    patch: (txId: string, values: Record<string, unknown>, collections?: any[]) =>
      receive?.({
        v: 5,
        type: 'patch',
        txId,
        patches: Object.entries(values).map(([key, value]): StatePatch => ({
          key,
          value,
          origin: 'local',
          txId,
        })),
        ...(collections && {
          collections: collections.map((c) => ({ ...c, origin: 'local', txId })),
        }),
      }),
  };
}

function testLog(): void {
  const log = new ReplayLog(3, 10);
  const seqs = (after: number) => {
    const result = log.since(after);
    return result.kind === 'patches' ? result.frames.map((f) => Number(f.seq)) : result.kind;
  };
  assert.deepEqual(seqs(10), []);
  assert.equal(seqs(9), 'expired');
  for (let i = 11; i <= 18; i++) {
    log.append(`t${i}`, []);
    assert.equal(log.headSeq, i);
    const kept = Math.min(3, i - 10);
    for (let missed = 0; missed <= kept; missed++) {
      const expected = Array.from({ length: missed }, (_, n) => i - missed + 1 + n);
      assert.deepEqual(seqs(i - missed), expected);
    }
    assert.equal(seqs(i - kept - 1), 'expired');
    assert.equal(seqs(i + 1), 'expired', 'ahead of the head');
  }
}

/** The work of the server depends on the number of writes and not on that times the clients. */
function testOneLog(): void {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const authority = createWireAuthority(scope);
  x.set(1);
  assert.equal(authority.headSeq, 1, 'also while nobody is connected');
  const peers = Array.from({ length: 50 }, () => rawPeer(authority));
  for (const p of peers) p.hello();
  assert.equal(authority.peers.size, 50);
  const first = peers.map((p) => p.take());
  for (const [welcome, snapshot] of first) {
    assert.ok(welcome?.type === 'welcome' && welcome.seq === 1 && !welcome.resumed);
    assert.equal(snapshot, first[0]![1], 'the snapshot is shared');
  }
  for (let i = 2; i <= 21; i++) x.set(i);
  assert.equal(authority.headSeq, 21, 'one entry per write');
  const frames = peers.map((p) => p.take());
  for (const own of frames) {
    assert.equal(own.length, 20, 'one frame per write');
    own.forEach((frame, i) => assert.equal(frame, frames[0]![i], 'the same for all'));
  }
  // Encoded once, whoever asks first.
  const { stringify } = JSON;
  let encodes = 0;
  JSON.stringify = ((...args: Parameters<typeof stringify>) => {
    encodes++;
    return stringify(...args);
  }) as typeof stringify;
  try {
    for (const own of frames) for (const frame of own) encodeFrame(frame);
  } finally {
    JSON.stringify = stringify;
  }
  assert.ok(encodes <= 20, `${encodes} encodes for 20 frames`);
  authority.dispose();
  assert.equal(authority.peers.size, 0);
  x.set(99);
  assert.ok(peers.every((p) => p.take().length === 0));
}

function testResume(): void {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const authority = createWireAuthority(scope, { replaySize: 4 });
  const a = rawPeer(authority);
  a.hello();
  const welcome = a.take()[0]!;
  assert.ok(welcome.type === 'welcome');
  a.peer.dispose();
  for (let i = 1; i <= 3; i++) x.set(i);
  const back = rawPeer(authority);
  back.hello(0, welcome.sessionId);
  const [again, ...missed] = back.take();
  assert.ok(again?.type === 'welcome' && again.resumed && again.seq === 3);
  assert.deepEqual(
    missed.map((f) => f.type === 'patch' && f.seq),
    [1, 2, 3],
  );
  for (let i = 4; i <= 9; i++) x.set(i);
  for (const [after, log] of [
    [0, welcome.sessionId],
    [9, 'log:other'],
  ] as const) {
    const late = rawPeer(authority);
    late.hello(after, log);
    const [hi, snapshot, ...rest] = late.take();
    assert.ok(hi?.type === 'welcome' && !hi.resumed);
    assert.ok(snapshot?.type === 'snapshot' && snapshot.seq === 9 && snapshot.state.x === 9);
    assert.equal(rest.length, 0);
  }
}

function testDecisions(): void {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const y = hydratable('y', 0, { scope });
  const rows = createRows(scope);
  const seen: string[] = [];
  const errors: unknown[] = [];
  const open = new Map<string, WireTransaction>();
  const authority = createWireAuthority(scope, {
    collections: { rows },
    onError: (error) => errors.push(error),
    onTransaction(tx) {
      seen.push(tx.txId);
      if (tx.txId.startsWith('later')) open.set(tx.txId, tx);
      else if (tx.txId.startsWith('no')) tx.reject('CONFLICT', { reason: 'taken' });
      else if (tx.txId.startsWith('clamp')) tx.accept(() => (x.set(10), y.set(1)));
      else if (tx.txId.startsWith('throw')) {
        tx.accept(() => {
          x.set(-1);
          throw new Error('storage is down');
        });
      } else tx.accept();
    },
  });
  const [a, b] = [rawPeer(authority), rawPeer(authority)];
  for (const p of [a, b]) {
    p.hello();
    p.take();
  }

  a.patch('t1', { x: 5 }, [{ collection: 'rows', op: 'upsert', item: { id: 1, v: 1 } }]);
  assert.deepEqual(a.take(), [{ v: 5, type: 'ack', txId: 't1', seq: 1 }], 'committed as sent');
  const [commit] = b.take();
  assert.ok(commit?.type === 'patch' && commit.seq === 1 && commit.collections?.length === 1);

  // Repeated: answered with what is there now, and neither applied nor logged again.
  x.set(6);
  a.take();
  b.take();
  a.patch('t1', { x: 5 }, [{ collection: 'rows', op: 'delete', id: 1 }]);
  const [again] = a.take();
  assert.ok(again?.type === 'ack' && again.seq === 1);
  assert.equal(again.patches?.[0]?.value, 6);
  const [row] = again.collections ?? [];
  assert.deepEqual(row?.op === 'upsert' && row.item, { id: 1, v: 1 });
  assert.equal(x.get(), 6);
  assert.equal(b.take().length, 0);
  assert.deepEqual(seen, ['t1']);

  // Refused, now and when repeated.
  for (let i = 0; i < 2; i++) {
    a.patch('no1', { x: 7 });
    const [no] = a.take() as NackFrame[];
    assert.ok(no?.type === 'nack' && no.code === 'CONFLICT' && no.reason === 'taken');
    assert.equal(no.patches?.[0]?.value, 6);
  }
  assert.deepEqual(seen, ['t1', 'no1']);

  // Something else was committed than was sent.
  a.patch('clamp1', { x: 99 });
  const [clamped] = a.take();
  assert.ok(clamped?.type === 'ack' && clamped.seq === 3);
  assert.deepEqual(
    clamped.patches?.map((p) => [p.key, p.value]),
    [
      ['x', 10],
      ['y', 1],
    ],
  );
  b.take();

  // Undecided while others commit, repeated meanwhile, and answered on the latest connection.
  a.patch('later1', { x: 20 });
  y.set(2);
  a.peer.dispose();
  const c = rawPeer(authority);
  c.hello();
  c.take();
  c.patch('later1', { x: 20 });
  assert.equal(c.take().length, 0);
  assert.equal(open.get('later1')!.accept(), true);
  assert.equal(open.get('later1')!.accept(), false, 'decided once');
  assert.equal(open.get('later1')!.reject('CONFLICT'), false);
  const [late] = c.take();
  assert.ok(late?.type === 'ack' && late.seq === 5 && late.patches?.[0]?.value === 20);
  assert.equal(seen.filter((id) => id === 'later1').length, 1);
  b.take();

  // A failure is reported, and what it left behind goes to everyone.
  c.patch('throw1', { x: 30 });
  assert.equal(errors.length, 1);
  assert.equal(x.get(), -1);
  assert.ok(b.take().some((f) => f.type === 'patch' && f.patches?.[0]?.value === -1));
  const failed = c.take().at(-1);
  assert.ok(failed?.type === 'nack' && failed.code === 'INTERNAL');
  assert.equal(failed.patches?.[0]?.value, -1);

  // Keys that are not registered do not enter the log.
  c.patch('t2', { nope: 1 });
  const [unknown] = c.take();
  assert.ok(unknown?.type === 'nack' && unknown.code === 'UNKNOWN_KEY');
}

/** A snapshot replaces the rows of a client, so none of the committed ones may be missing. */
function testSnapshotRows(): void {
  const options = {
    getId: (row: Row) => row.id,
    compare: (a: Row, b: Row) => a.id - b.id,
    filter: (row: Row) => row.v > 0,
  };
  const shown = [2, 1].map((id) => ({ id, v: 1 }));
  const hidden = { id: 0, v: 0 };
  for (const create of [
    createQueryCollection<Row, number>,
    createTransactionalCollection<Row, number>,
  ]) {
    const scope = createScope();
    const rows = create({ ...options, scope, initial: [hidden, ...shown] });
    assert.deepEqual(
      [...rows].map((row) => row.id),
      [1, 2],
    );
    assert.deepEqual(
      [...rows.rows()].map((row) => row.id),
      [1, 2, 0],
    );
    const authority = createWireAuthority(scope, { collections: { rows } });
    // What is not committed is not in the log either.
    const layer = createOptimisticLayer(scope);
    if ('getTopK' in rows && create === (createTransactionalCollection as unknown)) {
      rows.upsert({ id: 3, v: 1 }, layer as never);
      assert.deepEqual(
        [...rows].map((row) => row.id),
        [1, 2, 3],
      );
    }
    const peer = rawPeer(authority);
    peer.hello();
    const snapshot = peer.take()[1];
    assert.ok(snapshot?.type === 'snapshot');
    assert.deepEqual(snapshot.collections, { rows: [{ id: 1, v: 1 }, { id: 2, v: 1 }, hidden] });
  }
  const {
    rows: _,
    values: __,
    ...opaque
  } = {
    values: undefined,
    rows: undefined,
    upsert() {},
    delete() {},
    clear() {},
    subscribeChanges: () => () => {},
  };
  assert.throws(
    () => createWireAuthority(createScope(), { collections: { opaque: opaque as never } }),
    /'opaque' cannot be shared without values\(\)/,
  );
}

async function testSilentClients(): Promise<void> {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const authority = createWireAuthority(scope, { heartbeatMs: 10, heartbeatTimeoutMs: 40 });
  const closed: string[] = [];
  const connect = (name: string, capabilities?: WireCapability[]) => {
    let receive!: (frame: WireFrame) => void;
    authority.connect({
      send() {},
      subscribe(listener) {
        receive = listener;
        return () => {};
      },
      close: () => closed.push(name),
    });
    if (capabilities) receive({ v: 5, type: 'hello', peerId: name, capabilities });
    return () => receive({ v: 5, type: 'ping' });
  };
  connect('never says hello');
  connect('stopped', ['heartbeat']);
  connect('has no heartbeat', ['ack']);
  const alive = connect('alive', ['heartbeat']);
  const timer = setInterval(alive, 5);
  const start = Date.now();
  while (closed.length < 2 && Date.now() - start < 5000) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.ok(Date.now() - start >= 35, 'not before the time is over');
  await new Promise((resolve) => setTimeout(resolve, 60));
  clearInterval(timer);
  assert.deepEqual(closed, ['never says hello', 'stopped']);
  assert.equal(authority.peers.size, 2);
  x.set(1);
  authority.dispose();
}

/** The effects of a deletion come after it, and it is one commit. */
function testDeletion(): void {
  const scope = createScope();
  const x = hydratable<string | undefined>('x', 'set', { scope });
  hydratable('y', 1, { scope });
  effect(
    () => {
      if (x.get() === undefined) x.set('default');
    },
    { scope },
  );
  const authority = createWireAuthority(scope);
  const p = rawPeer(authority);
  p.hello();
  p.take();
  authority.deleteKey('y');
  assert.equal(authority.headSeq, 1);
  assert.equal(p.take().length, 1);
  authority.deleteKey('x');
  const state = new Map<string, unknown>([['x', 'set']]);
  for (const frame of p.take()) {
    assert.ok(frame.type === 'patch');
    for (const { key, op, value } of frame.patches ?? []) {
      if (op === 'delete') state.delete(key);
      else state.set(key, value);
    }
  }
  assert.equal(x.get(), 'default');
  assert.deepEqual([...state], [['x', 'default']], 'clients have what the authority has');
  authority.dispose();
}

/** Clients cannot commit values that the application does not allow, in any form. */
function testValidation(): void {
  const scope = createScope();
  const count = hydratable('count', 1, { scope });
  const point = hydratable<Record<string, number>>('point', { x: 1, y: 1 }, { scope });
  const free = hydratable<unknown>('free', 0, { scope });
  const rows = createRows(scope);
  rows.upsert({ id: 1, v: 1 });
  const errors: unknown[] = [];
  const seen: WireTransaction[] = [];
  const validate = {
    count: (value: unknown) => typeof value === 'number',
    point(value: unknown) {
      const { x, y } = value as { x: number; y: number };
      if (x > y) throw new RangeError('x > y');
      return true;
    },
    rows: (value: unknown) => typeof (value as Row).v === 'number',
    toString: () => true,
  };
  for (const onTransaction of [undefined, (tx: WireTransaction) => void seen.push(tx)]) {
    const authority = createWireAuthority(scope, {
      collections: { rows },
      validate,
      onError: (error) => errors.push(error),
      ...(onTransaction && { onTransaction }),
    });
    const a = rawPeer(authority);
    const b = rawPeer(authority);
    a.hello();
    b.hello();
    a.take();
    b.take();
    const refused = (id: string, name: string) => {
      const [nack, ...rest] = a.take();
      assert.ok(nack?.type === 'nack' && nack.txId === id, id);
      assert.equal(nack.code, 'INVALID_VALUE', id);
      assert.equal(nack.reason, `invalid value for '${name}'`, id);
      assert.deepEqual(rest, [], id);
      return nack;
    };
    a.patch('t1', { free: 5, count: 'x' });
    assert.deepEqual(
      refused('t1', 'count').patches?.map((p) => [p.key, p.value]),
      [
        ['free', 0],
        ['count', 1],
      ],
      'it gets the present values back, and nothing is written',
    );
    a.patch('t2', {}, [
      { collection: 'rows', op: 'upsert', item: { id: 2, v: 2 } },
      { collection: 'rows', op: 'upsert', item: { id: 1, v: 'x' } },
    ]);
    assert.deepEqual(
      refused('t2', 'rows').collections?.map((c) => [c.op, c.op === 'upsert' ? c.item : c.id]),
      [
        ['delete', 2],
        ['upsert', { id: 1, v: 1 }],
      ],
    );
    a.patch('t3', {}, [{ collection: 'rows', op: 'delete', id: 1 }]);
    if (seen.length) assert.ok(seen.pop()!.reject('CONFLICT'));
    else assert.equal(rows.get(1), undefined, 'deletions have no value to check');
    batch(() => rows.upsert({ id: 1, v: 1 }), scope);
    a.take();
    // Fields are checked together with those that stay.
    a.peer.dispose();
    const c = rawPeer(authority);
    c.hello();
    c.take();
    const fields = (txId: string, ...changes: Record<string, number>[]) =>
      c.raw({
        v: 5,
        type: 'patch',
        txId,
        patches: changes.map((change) => {
          return { key: 'point', op: 'fields', fields: change, origin: 'local', txId };
        }),
      });
    fields('t4', { x: 2 });
    const [nack] = c.take();
    assert.ok(nack?.type === 'nack' && nack.code === 'INVALID_VALUE');
    assert.ok(errors.pop() instanceof RangeError, 'what a check throws is reported');
    fields('t5', { y: 5 }, { x: 5 });
    if (seen.length) seen.pop()!.accept();
    assert.deepEqual(point.get(), { x: 5, y: 5 }, 'later changes build on earlier ones');
    c.patch('t6', { point: 1 });
    c.take();
    b.take();
    if (onTransaction) {
      seen.length = 0;
      // It was right when it came, and is not anymore.
      fields('t7', { x: 4 });
      point.set({ x: 1, y: 2 });
      b.take();
      assert.ok(seen.pop()!.accept());
      const last = c.take().at(-1);
      assert.ok(last?.type === 'nack' && last.code === 'INVALID_VALUE');
      assert.deepEqual(point.get(), { x: 1, y: 2 });
      fields('t8', { x: 9 });
      assert.equal(seen.length, 0, 'the application never sees it');
      // The application itself may write what it wants.
      c.patch('t9', { count: 3 });
      assert.ok(seen.pop()!.accept(() => count.set(-1)));
      assert.equal(count.get(), -1);
      count.set(1);
    }
    point.set({ x: 1, y: 1 });
    assert.equal(free.get(), 0);
    authority.dispose();
  }
}

function createRestorable(options: WireAuthorityOptions = {}) {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const gone = hydratable<string | undefined>('gone', 'here', { scope });
  const own = hydratable<unknown>('own', 0, { scope });
  const rows = createRows(scope);
  const hidden = createQueryCollection<Row, number>({
    scope,
    getId: (row) => row.id,
    compare: (a, b) => a.id - b.id,
    filter: (row) => row.v > 0,
    initial: [{ id: 99, v: 99 }],
  });
  const seen: number[] = [];
  effect(() => void seen.push(x.get()), { scope });
  const authority = createWireAuthority(scope, {
    collections: { rows, hidden },
    filter: (key) => key !== 'own',
    ...options,
  });
  return { scope, x, gone, own, rows, hidden, seen, authority };
}

/** Another authority goes on where one stopped, for example in another process. */
function testCheckpoint(): void {
  const first = createRestorable({ logId: 'one' });
  const raw = rawPeer(first.authority);
  const plain = rawPeer(first.authority);
  raw.hello();
  plain.raw({ v: 5, type: 'hello', peerId: 'plain', capabilities: ['ack', 'collections'] });
  raw.patch('t1', { x: 1 }, [{ collection: 'rows', op: 'upsert', item: { id: 1, v: 1 } }]);
  raw.patch('t2', { nobody: 1 });
  raw.patch('t3', {});
  plain.patch('t4', { x: 2 });
  first.hidden.upsert({ id: 1, v: -1 });
  first.own.set({ secret: 1 });
  first.authority.deleteKey('gone');
  const taken = first.authority.checkpoint();
  assert.deepEqual(taken, {
    logId: 'one',
    seq: 4,
    state: { x: 2, own: { secret: 1 } },
    deleted: ['gone'],
    collections: {
      rows: [{ id: 1, v: 1 }],
      hidden: [
        { id: 99, v: 99 },
        { id: 1, v: -1 },
      ],
    },
    decisions: [{ txId: 't1', seq: 1 }, { txId: 't2', code: 'UNKNOWN_KEY' }, { txId: 't3' }],
  });
  // A write that is not committed to the log yet is part of it.
  batch(() => {
    first.x.set(3);
    assert.equal(first.authority.checkpoint().seq, 5);
  }, first.scope);
  const saved = encodeCheckpoint(first.authority.checkpoint());
  first.authority.dispose();
  assert.throws(() => first.authority.checkpoint(), /disposed/);
  const restore = decodeCheckpoint(saved);
  assert.equal(encodeCheckpoint(restore), saved);
  assert.deepEqual(
    encodeCheckpoint(decodeCheckpoint(encodeCheckpoint(taken))),
    encodeCheckpoint(taken),
  );

  for (const logId of [undefined, 'one']) {
    const next = createRestorable({ restore, ...(logId && { logId }) });
    const at = `logId: ${logId}`;
    assert.equal(next.authority.headSeq, logId ? 5 : 0, `restoring commits nothing, ${at}`);
    assert.deepEqual(next.seen, [0, 3], at);
    assert.deepEqual(next.own.get(), { secret: 1 }, at);
    assert.deepEqual([...next.rows], [{ id: 1, v: 1 }], at);
    assert.deepEqual([...next.hidden.rows()].length, 2, at);
    const again = rawPeer(next.authority);
    again.hello(5, 'log:one');
    const [welcome, snapshot] = again.take();
    assert.ok(welcome?.type === 'welcome', at);
    assert.equal(welcome.resumed, logId !== undefined, at);
    if (logId) assert.equal(snapshot, undefined, at);
    else {
      assert.ok(snapshot?.type === 'snapshot', at);
      assert.deepEqual(snapshot.state, { x: 3 }, at);
      assert.deepEqual(snapshot.collections?.rows, [{ id: 1, v: 1 }], at);
      assert.equal(snapshot.collections?.hidden?.length, 2, at);
    }
    // What was decided is not decided again.
    again.patch('t1', { x: 1 }, [{ collection: 'rows', op: 'upsert', item: { id: 1, v: 1 } }]);
    again.patch('t2', { nobody: 1 });
    const [ack, nack] = again.take();
    assert.ok(ack?.type === 'ack' && nack?.type === 'nack', at);
    assert.equal(ack.seq, logId ? 1 : undefined, at);
    assert.equal(ack.patches?.[0]?.value, 3, at);
    assert.equal(nack.code, 'UNKNOWN_KEY', at);
    assert.equal(next.x.get(), 3, at);
    assert.equal(next.authority.headSeq, logId ? 5 : 0, at);
    // It can be passed on again.
    const later = next.authority.checkpoint();
    assert.deepEqual(later.deleted, ['gone'], at);
    assert.equal(later.decisions.length, 3, at);
    next.gone.set('back');
    assert.deepEqual(next.authority.checkpoint().deleted, [], at);
    next.authority.dispose();
  }
  // What the scope had before does not survive, and keys may be registered later.
  const late = createScope();
  const authority = createWireAuthority(late, { restore });
  assert.deepEqual(authority.checkpoint().state, { own: { secret: 1 }, x: 3 });
  assert.equal(hydratable('x', 0, { scope: late }).get(), 3);
  authority.dispose();
  const store = createObjectStore(late, { n: 1 });
  const stores = createWireAuthority(late, { atoms: { store } });
  store.setKey('n', 7);
  const withStore = stores.checkpoint();
  stores.dispose();
  store.setKey('n', 1);
  createWireAuthority(late, { atoms: { store }, restore: withStore }).dispose();
  assert.equal(store.get().n, 7);
  // Nothing but a checkpoint is one.
  for (const change of [
    { v: 4 },
    { seq: -1 },
    { logId: '' },
    { state: [] },
    { deleted: [1] },
    { collections: { rows: {} } },
    { decisions: [{}] },
    { decisions: [{ txId: 't', reason: 'no code' }] },
    { decisions: [{ txId: 't', seq: 1, code: 'CONFLICT' }] },
    { more: 1 },
  ]) {
    const json = JSON.stringify({ ...(JSON.parse(saved) as object), ...change });
    assert.throws(() => decodeCheckpoint(json), TypeError, json);
  }
}

const onlyOpen: WirePeerOptions = { filter: (key) => key === 'open' };

function testFilter(): void {
  const scope = createScope();
  const open = hydratable('open', 0, { scope });
  const secret = hydratable('secret', 7, { scope });
  const authority = createWireAuthority(scope);
  const [a, b] = [rawPeer(authority, onlyOpen), rawPeer(authority, onlyOpen)];
  a.hello();
  b.hello();
  const snapshot = a.take()[1];
  assert.ok(snapshot?.type === 'snapshot');
  assert.deepEqual(snapshot.state, { open: 0 });
  assert.equal(b.take()[1], snapshot, 'peers with one filter share it');
  secret.set(8);
  open.set(1);
  const [hidden, shown] = a.take();
  assert.ok(hidden?.type === 'patch' && hidden.seq === 1 && hidden.patches?.length === 0);
  assert.ok(shown?.type === 'patch' && shown.seq === 2 && shown.patches?.length === 1);
  assert.equal(b.take()[0], hidden);
  a.patch('t1', { open: 2, secret: 0 });
  const [no] = a.take();
  assert.ok(no?.type === 'nack' && no.code === 'UNAUTHORIZED');
  assert.deepEqual(
    no.patches?.map((p) => p.key),
    ['open'],
  );
  assert.equal(secret.get(), 8);
}

/** One client cannot make the server keep any number of transactions, nor keep others from working. */
function testLimits(): void {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const open: WireTransaction[] = [];
  const authority = createWireAuthority(scope, { onTransaction: (tx) => void open.push(tx) });
  const [flood, other] = [rawPeer(authority), rawPeer(authority)];
  for (const p of [flood, other]) {
    p.hello();
    p.take();
  }
  for (let i = 0; i < 20_000; i++) flood.patch(`f${i}`, { x: i });
  assert.equal(open.length, 8192, 'the default');
  const refused = flood.take() as NackFrame[];
  assert.equal(refused.length, 20_000 - 8192);
  assert.ok(refused.every((f) => f.code === 'RATE_LIMITED' && f.retryable));
  other.patch('o1', { x: -1 });
  assert.equal(open.at(-1)!.peer, other.peer, 'a transaction names its connection');
  open.pop()!.accept();
  assert.ok(other.take().at(-1)?.type === 'ack');
  assert.equal(x.get(), -1);
  // Every decision makes room for one more.
  for (const [i, tx] of open.splice(0, 3).entries()) {
    if (i) tx.accept();
    else tx.reject('CONFLICT');
  }
  for (let i = 0; i < 5; i++) flood.patch(`g${i}`, { x: i });
  assert.equal(open.length, 8192);
  // A decision that was there before does not make room again.
  flood.patch('f0', { x: 0 });
  flood.patch('g5', { x: 0 });
  assert.equal(open.length, 8192);
  authority.dispose();
}

/** Effects of the server run after the commit that caused them and get the next number. */
function testServerEffects(): void {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const twice = hydratable('twice', 0, { scope });
  effect(() => twice.set(x.get() * 2), { scope });
  const authority = createWireAuthority(scope);
  const [a, b] = [rawPeer(authority), rawPeer(authority)];
  for (const p of [a, b]) {
    p.hello();
    p.take();
  }
  a.patch('t1', { x: 4 });
  const [ack, derived] = a.take();
  assert.ok(ack?.type === 'ack' && ack.seq === 1 && !ack.patches);
  assert.ok(derived?.type === 'patch' && derived.seq === 2 && derived.patches?.[0]?.value === 8);
  assert.deepEqual(
    b.take().map((f) => f.type === 'patch' && [f.seq, f.patches?.[0]?.key]),
    [
      [1, 'x'],
      [2, 'twice'],
    ],
  );
}

function random(seed: number): (n: number) => number {
  let state = seed | 0;
  return (n) => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return Math.floor((((t ^ (t >>> 14)) >>> 0) / 4294967296) * n);
  };
}

const KEYS = ['a', 'b', 'c'] as const;

function createNode() {
  const scope = createScope();
  return {
    scope,
    atoms: Object.fromEntries(KEYS.map((key) => [key, hydratable(key, 0, { scope })])) as Record<
      string,
      WritableSignal<number>
    >,
    object: hydratable(createObjectStore<Record<string, number>>(scope, { p: 0, q: 0 }), 'obj'),
    rows: createRows(scope),
  };
}
type Node = ReturnType<typeof createNode>;
const stateOf = (node: Node) => [dehydrate(node.scope), [...node.rows.rows()]];

interface Clear {
  op: 'clear';
}

/** A client over a transport that loses frames when it is closed. */
function createClient(
  authority: () => WireAuthorityHandle,
  below: (n: number) => number,
  options: WireSessionOptions,
) {
  const node = createNode();
  const up: string[] = [];
  const down: string[] = [];
  const queued: string[] = [];
  const reconnected = new Set<() => void>();
  let toServer: ((frame: WireFrame) => void) | undefined;
  let toClient!: (frame: WireFrame) => void;
  let peer: WirePeerHandle | undefined;
  let opened = false;
  const session = createWireSession(
    node.scope,
    {
      send(frame) {
        const text = encodeFrame(frame);
        if (peer) up.push(text);
        else if (!opened || below(2)) queued.push(text);
      },
      subscribe(listener) {
        toClient = listener;
        return () => {};
      },
      onReconnect(callback) {
        reconnected.add(callback);
        return () => reconnected.delete(callback);
      },
    },
    { ...options, collections: { rows: node.rows } },
  );
  const client = {
    node,
    session,
    optimistic: 0,
    answered: 0,
    get isOpen() {
      return peer !== undefined;
    },
    get isIdle() {
      return up.length === 0 && down.length === 0;
    },
    open() {
      peer = authority().connect({
        send: (frame) => void down.push(encodeFrame(frame)),
        subscribe(listener) {
          toServer = listener;
          return () => (toServer = undefined);
        },
      });
      if (opened) for (const callback of reconnected) callback();
      opened = true;
      up.push(...queued.splice(0));
    },
    close() {
      up.length = 0;
      down.length = 0;
      peer?.dispose();
      peer = undefined;
    },
    step() {
      if (down.length && (!up.length || below(2))) toClient(decodeFrame(down.shift()!));
      else if (up.length) toServer?.(decodeFrame(up.shift()!));
    },
    settle() {
      while (!client.isIdle) client.step();
    },
  };
  return client;
}

/** The two losses that a session cannot repair without an authority. */
async function testLostWrites(): Promise<void> {
  const server = createNode();
  const authority = createWireAuthority(server.scope, { collections: { rows: server.rows } });
  const refused: NackFrame[] = [];
  const client = createClient(
    () => authority,
    () => 0,
    {
      peerId: 'c',
      onRejected: (frame) => refused.push(frame),
    },
  );
  client.open();
  client.settle();
  assert.ok(client.session.negotiatedCapabilities.includes('retry'));

  // The connection breaks before the server gets them.
  client.node.atoms.a!.set(1);
  client.node.rows.upsert({ id: 1, v: 1 });
  const layer = createOptimisticLayer(client.node.scope);
  layer.update(client.node.atoms.b!, () => 2);
  const { ack } = client.session.sendOptimistic(layer, [{ key: 'b', value: 2 }]);
  assert.equal(client.session.unansweredCount, 3);
  client.close();
  // Meanwhile the server goes on, and is overwritten: the client's write is the later one.
  server.atoms.a!.set(50);
  server.atoms.c!.set(3);
  client.open();
  client.settle();
  assert.equal(client.session.unansweredCount, 0);
  assert.equal(Number((await ack).seq), 5);
  assert.equal(layer.active, false);
  assert.deepEqual(stateOf(client.node), stateOf(server));
  assert.deepEqual(stateOf(server), [{ a: 1, b: 2, c: 3, obj: { p: 0, q: 0 } }, [{ id: 1, v: 1 }]]);

  // The answers get lost instead: they are applied once.
  const before = authority.headSeq;
  client.node.atoms.a!.set(4);
  client.step();
  client.close();
  server.atoms.a!.set(5);
  client.open();
  client.settle();
  assert.equal(Number(authority.headSeq) - Number(before), 2);
  assert.deepEqual([client.node.atoms.a!.get(), server.atoms.a!.get()], [5, 5]);
  assert.equal(client.session.unansweredCount, 0);
  assert.equal(refused.length, 0);
}

async function testConvergence(seed: number, steps: number, decides: boolean): Promise<void> {
  const below = random(seed);
  let server = createNode();
  /** How often each transaction was decided. */
  let decided = new Map<string, number>();
  const errors: unknown[] = [];
  const later: (() => void)[] = [];
  /** Undecided, with the connection that each counts for. */
  const open = new Set<WireTransaction>();
  let maxUndecided = Infinity;
  const onTransaction = (tx: WireTransaction): void => {
    open.add(tx);
    const own = [...open].filter(({ peer }) => peer === tx.peer);
    assert.ok(own.length <= maxUndecided, `seed ${seed}: ${own.length} of ${maxUndecided}`);
    const decide = (): void => {
      open.delete(tx);
      const choice = below(10);
      if (choice < 2) tx.reject('CONFLICT');
      else if (choice < 4) {
        tx.accept(() => {
          server.atoms.c!.set((v) => v + 1000);
          if (below(2)) server.object.setKey('q', 77 + below(9));
          if (below(2)) server.rows.upsert({ id: below(5), v: -1 - below(99) });
        });
      } else tx.accept();
      decided.set(tx.txId, (decided.get(tx.txId) ?? 0) + 1);
    };
    if (below(3)) decide();
    else later.push(decide);
  };
  let logs = 1;
  const start = (options?: WireAuthorityOptions): WireAuthorityHandle => {
    maxUndecided = below(2) ? 1 + below(3) : Infinity;
    return createWireAuthority(server.scope, {
      logId: `${logs++}`,
      replaySize: 1 + below(12),
      collections: { rows: server.rows },
      onError: (error) => errors.push(error),
      maxUndecided,
      ...(decides && { onTransaction }),
      ...options,
    });
  };
  let authority = start();
  const save = () => {
    return { checkpoint: encodeCheckpoint(authority.checkpoint()), decided: new Map(decided) };
  };
  let saved = save();
  const clients = Array.from({ length: 3 }, (_, i) =>
    createClient(() => authority, below, {
      peerId: `c${i}`,
      maxGapBuffer: 1 + below(8),
      onRejected() {},
    }),
  );
  for (const client of clients) client.open();
  /** Another process takes over, either in time or after a crash that loses some commits. */
  const restart = (): void => {
    const crashed = below(3) === 0;
    if (!crashed) saved = save();
    decided = new Map(saved.decided);
    authority.dispose();
    for (const client of clients) client.close();
    later.length = 0;
    open.clear();
    server = createNode();
    const restore = decodeCheckpoint(saved.checkpoint);
    authority = start({ restore, ...(!crashed && below(2) && { logId: restore.logId }) });
  };
  const write = (node: Node, value: number): void => {
    const row = { id: below(5), v: value };
    const choice = below(6);
    if (choice < 2) node.atoms[KEYS[below(3)]!]!.set(value);
    else if (choice === 2) node.object.setKey(['p', 'q', 'r'][below(3)]!, value);
    else if (choice === 3) node.rows.upsert(row);
    else if (choice === 4) node.rows.delete(row.id);
    else if (below(4) === 0) node.rows.clear();
    else {
      batch(() => {
        node.atoms.a!.set(value);
        node.atoms.b!.set(-value);
        node.rows.upsert(row);
      }, node.scope);
    }
  };
  for (let clock = 1; clock <= steps; clock++) {
    const client = clients[below(3)]!;
    const choice = below(20);
    if (choice < 3) write(server, clock);
    else if (choice < 7) write(client.node, clock);
    else if (choice === 7) {
      const key = KEYS[below(3)]!;
      const layer = createOptimisticLayer(client.node.scope);
      layer.update(client.node.atoms[key]!, () => clock);
      client.optimistic++;
      const count = (): void => {
        client.answered++;
      };
      client.session.sendOptimistic(layer, [{ key, value: clock }]).ack.then(count, count);
    } else if (choice === 18) {
      // Rows and a key in one transaction.
      const { rows, scope, atoms } = client.node;
      const layer = createOptimisticLayer(scope);
      const changes: ({ op: 'upsert'; item: Row } | { op: 'delete'; id: number } | Clear)[] = [];
      if (below(6) === 0) {
        changes.push({ op: 'clear' });
        rows.clear(layer);
      }
      for (let i = below(3); i >= 0; i--) {
        const item = { id: below(5), v: clock };
        if (below(3)) {
          changes.push({ op: 'upsert', item });
          rows.upsert(item, layer);
        } else {
          changes.push({ op: 'delete', id: item.id });
          rows.delete(item.id, layer);
        }
      }
      const patches = below(2) ? [{ key: 'a', value: clock }] : [];
      if (patches.length) layer.update(atoms.a!, () => clock);
      client.optimistic++;
      const count = (): void => {
        client.answered++;
      };
      const options = { collections: { rows: changes } };
      client.session.sendOptimistic(layer, patches, options).ack.then(count, count);
    } else if (choice === 8 && below(3) === 0) client.close();
    else if (choice === 9 && !client.isOpen) client.open();
    else if (choice === 11 && below(4) === 0) restart();
    else if (choice === 12 && below(4) === 0) {
      saved = save();
    } else if (choice === 10 && later.length) later.splice(below(later.length), 1)[0]!();
    else client.step();
  }
  for (const client of clients) if (!client.isOpen) client.open();
  while (later.length || clients.some((c) => !c.isIdle)) {
    later.shift()?.();
    for (const client of clients) client.step();
  }
  await new Promise((resolve) => setImmediate(resolve));
  const at = `seed ${seed}, ${steps} steps, decides: ${decides}`;
  assert.deepEqual(errors, [], at);
  for (const { node, session, answered, optimistic } of clients) {
    assert.deepEqual(stateOf(node), stateOf(server), at);
    for (const key of KEYS) assert.equal(node.atoms[key]!.get(), server.atoms[key]!.get(), at);
    assert.deepEqual([...node.rows], [...server.rows], `${at}: no layer is left`);
    assert.equal(session.unansweredCount, 0, at);
    assert.equal(session.state, 'ready', at);
    assert.equal(session.lastAppliedSeq, authority.headSeq, at);
    assert.equal(answered, optimistic, at);
  }
  for (const [txId, times] of decided) assert.equal(times, 1, `${at}: ${txId} decided again`);
}

export async function test37WireAuthority(): Promise<void> {
  testLog();
  testOneLog();
  testResume();
  testDecisions();
  testLimits();
  testFilter();
  testServerEffects();
  testSnapshotRows();
  testDeletion();
  testValidation();
  testCheckpoint();
  await testSilentClients();
  await testLostWrites();
  const seeds = Number(process.env.ZWIRE_FUZZ_SEEDS ?? 60);
  const first = Number(process.env.ZWIRE_FUZZ_FIRST ?? 1);
  for (let seed = first; seed < first + seeds; seed++) {
    for (const steps of [15, 60, 250]) {
      await testConvergence(seed, steps, false);
      await testConvergence(seed, steps, true);
    }
  }
}
