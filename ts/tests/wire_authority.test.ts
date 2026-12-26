import assert from 'node:assert/strict';
import { createQueryCollection } from '../packages/core/src/collections/index.ts';
import { batch, createScope, effect, type WritableSignal } from '../packages/core/src/index.ts';
import {
  createWireAuthority,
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
  createQueryCollection<Row, number>({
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
const stateOf = (node: Node) => [dehydrate(node.scope), [...node.rows.values()]];

/** A client over a transport that loses frames when it is closed. */
function createClient(
  authority: WireAuthorityHandle,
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
      peer = authority.connect({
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
  const client = createClient(authority, () => 0, {
    peerId: 'c',
    onRejected: (frame) => refused.push(frame),
  });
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
  const server = createNode();
  const seen = new Map<string, number>();
  const errors: unknown[] = [];
  const later: (() => void)[] = [];
  const onTransaction = (tx: WireTransaction): void => {
    seen.set(tx.txId, (seen.get(tx.txId) ?? 0) + 1);
    const decide = (): void => {
      const choice = below(10);
      if (choice < 2) tx.reject('CONFLICT');
      else if (choice < 4) {
        tx.accept(() => {
          server.atoms.c!.set((v) => v + 1000);
          if (below(2)) server.object.setKey('q', 77 + below(9));
          if (below(2)) server.rows.upsert({ id: below(5), v: -1 - below(99) });
        });
      } else tx.accept();
    };
    if (below(3)) decide();
    else later.push(decide);
  };
  const options: WireAuthorityOptions = {
    replaySize: 1 + below(12),
    collections: { rows: server.rows },
    onError: (error) => errors.push(error),
    ...(decides && { onTransaction }),
  };
  const authority = createWireAuthority(server.scope, options);
  const clients = Array.from({ length: 3 }, (_, i) =>
    createClient(authority, below, {
      peerId: `c${i}`,
      maxGapBuffer: 1 + below(8),
      onRejected() {},
    }),
  );
  for (const client of clients) client.open();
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
    } else if (choice === 8 && below(3) === 0) client.close();
    else if (choice === 9 && !client.isOpen) client.open();
    else if (choice === 10 && later.length) later.splice(below(later.length), 1)[0]!();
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
    assert.equal(session.unansweredCount, 0, at);
    assert.equal(session.state, 'ready', at);
    assert.equal(session.lastAppliedSeq, authority.headSeq, at);
    assert.equal(answered, optimistic, at);
  }
  for (const [txId, times] of seen) assert.equal(times, 1, `${at}: ${txId} decided again`);
}

export async function test37WireAuthority(): Promise<void> {
  testLog();
  testOneLog();
  testResume();
  testDecisions();
  testFilter();
  testServerEffects();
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
