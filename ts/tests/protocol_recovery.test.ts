import assert from 'node:assert/strict';
import {
  batch,
  createScope,
  subscribe,
  type Atom,
  type ReactiveScope,
} from '../packages/core/src/index.ts';
import { createQueryCollection } from '../packages/core/src/collections/index.ts';
import {
  ReplayLog,
  attachInspector,
  createWireSession,
  decodeFrame,
  dehydrate,
  encodeFrame,
  hydratable,
  hydrate,
  type AckFrame,
  type PatchFrame,
  type StatePatch,
  type WireFrame,
  type WireFrameAdapter,
  type WireSessionHandle,
  type WireSessionOptions,
} from '../packages/core/src/protocol/index.ts';
import { createObjectStore } from '../packages/core/src/store/index.ts';
import { createOptimisticLayer, type OptimisticLayer } from '../packages/core/src/tx/index.ts';

type Frame<T extends WireFrame['type']> = Extract<WireFrame, { type: T }>;

/** Synchronous link that can be cut, and whose server side can be replaced. */
class Link {
  up = true;
  readonly toClient: WireFrame[] = [];
  readonly toServer: WireFrame[] = [];
  readonly errors: unknown[] = [];
  private onClient: ((f: WireFrame) => void) | undefined;
  private onServer: ((f: WireFrame) => void) | undefined;
  private readonly reconnects = new Set<() => void>();

  readonly client: WireFrameAdapter = {
    send: (f) => {
      const frame = decodeFrame(encodeFrame(f));
      this.toServer.push(frame);
      if (this.up) this.onServer?.(frame);
    },
    subscribe: (cb) => {
      this.onClient = cb;
      return () => {
        this.onClient = undefined;
      };
    },
    onReconnect: (cb) => {
      this.reconnects.add(cb);
      return () => this.reconnects.delete(cb);
    },
  };
  readonly server: WireFrameAdapter = {
    send: (f) => {
      const frame = decodeFrame(encodeFrame(f));
      this.toClient.push(frame);
      if (this.up) this.deliver(frame);
    },
    subscribe: (cb) => {
      this.onServer = cb;
      return () => {
        if (this.onServer === cb) this.onServer = undefined;
      };
    },
  };

  /** Hands a frame to the client the way a transport does: errors go to its error channel. */
  deliver(frame: WireFrame): void {
    try {
      this.onClient?.(frame);
    } catch (err) {
      this.errors.push(err);
    }
  }
  deliverToServer(frame: WireFrame): void {
    this.onServer?.(frame);
  }
  reconnect(): void {
    this.up = true;
    for (const cb of this.reconnects) cb();
  }
  sent<T extends WireFrame['type']>(type: T): Frame<T>[] {
    return this.toServer.filter((f): f is Frame<T> => f.type === type);
  }
}

function serve(
  link: Link,
  x: number,
  options: Omit<WireSessionOptions, 'scope' | 'role'> = {},
): {
  x: { set(v: number): void; get(): number };
  scope: ReactiveScope;
  session: WireSessionHandle;
} {
  const scope = createScope();
  const atom = hydratable('x', x, { scope });
  const session = createWireSession(scope, link.server, {
    role: 'server',
    // A fixed peer id reuses transaction ids after a restart.
    peerId: 'srv',
    replayLog: new ReplayLog(64),
    ...options,
  });
  return { x: atom, scope, session };
}

function connect(link: Link, options: Omit<WireSessionOptions, 'scope' | 'role'> = {}) {
  const scope = createScope();
  const x = hydratable('x', 0, { scope });
  const session = createWireSession(scope, link.client, {
    role: 'client',
    peerId: 'cli',
    ...options,
  });
  return { x, scope, session };
}

/** Frame `seq` of a stream, changing `x` unless the patches say otherwise. */
function sequenced(seq: number, ...patches: Partial<StatePatch>[]): PatchFrame {
  const txId = `srv:${seq}`;
  return { v: 5, type: 'patch', seq, txId, patches: patches.map((p) => remote('x', txId, p)) };
}

function remote(key: string, txId: string, patch: Partial<StatePatch>): StatePatch {
  return Object.assign({ key, origin: 'remote', txId } as const, patch);
}

const own = (txId: string, value: number): Partial<StatePatch>[] => [
  { key: 'b', value, origin: 'remote', txId },
];

const row = (seq: number): PatchFrame => ({
  v: 5,
  type: 'patch',
  seq,
  txId: `s${seq}`,
  collections: [
    { collection: 'rows', op: 'upsert', item: { id: seq }, origin: 'remote', txId: `s${seq}` },
  ],
});

const boom = (): never => {
  throw new Error('callback bug');
};

function testServerRestart(): void {
  for (const sessions of [
    [undefined, undefined],
    ['log-1', 'log-2'],
  ] as const) {
    for (const viaResume of [false, true]) {
      // The new log is empty while the client is at 5.
      const link = new Link();
      const old = serve(link, 0, { sessionId: sessions[0] });
      const cli = connect(link, { autoResume: !viaResume });
      for (let i = 1; i <= 5; i++) old.x.set(i);
      assert.equal(cli.session.lastAppliedSeq, 5);

      link.up = false;
      old.session.dispose();
      const layer = createOptimisticLayer(cli.scope);
      layer.update(cli.x, (v) => v + 1000);
      link.toClient.length = 0;
      const next = serve(link, 100, { sessionId: sessions[1] });
      link.reconnect();
      if (viaResume) cli.session.resume();

      const name = `${sessions[1]} resume=${viaResume}`;
      assert.equal(link.toClient.at(-1)?.type, 'snapshot', name);
      if (!viaResume) assert.equal((link.toClient[0] as Frame<'welcome'>).resumed, false, name);
      assert.equal(cli.session.lastAppliedSeq, 0, name);
      assert.equal(cli.session.state, 'ready', name);
      assert.equal(cli.x.get(), 1100, 'in-flight layer rebases onto the snapshot');
      for (let i = 101; i <= 107; i++) {
        next.x.set(i);
        assert.equal(cli.x.get(), i + 1000, name);
      }
      layer.revert();
      assert.equal(cli.x.get(), 107);
      cli.session.dispose();
      next.session.dispose();
    }
  }

  // The new log has caught up with, or passed, the client: same numbers, other history.
  for (const head of [5, 8]) {
    for (const viaResume of [false, true]) {
      const link = new Link();
      const old = serve(link, 0, { sessionId: 'log-1' });
      const cli = connect(link, { autoResume: !viaResume });
      for (let i = 1; i <= 5; i++) old.x.set(i);
      link.up = false;
      old.session.dispose();
      const next = serve(link, 100, { sessionId: 'log-2' });
      const y = hydratable('y', 0, { scope: next.scope });
      y.set(1);
      for (let i = 1; i < head; i++) next.x.set(100 + i);
      const clientY = hydratable('y', 0, { scope: cli.scope });
      link.reconnect();
      if (viaResume) cli.session.resume();
      assert.equal(cli.session.lastAppliedSeq, head);
      assert.deepEqual([cli.x.get(), clientY.get()], [99 + head, 1]);

      // The new log is known by now, so a second interruption replays.
      link.up = false;
      next.x.set(500);
      link.toClient.length = 0;
      link.reconnect();
      if (viaResume) cli.session.resume();
      assert.equal(cli.x.get(), 500);
      assert.ok(!link.toClient.some((f) => f.type === 'snapshot'));
      cli.session.dispose();
      next.session.dispose();
    }
  }

  // A log that outlives the restart still replays, with or without an identity.
  for (const sessionId of [undefined, 'log-1']) {
    const link = new Link();
    const replayLog = new ReplayLog(64);
    const old = serve(link, 0, { sessionId, replayLog });
    const cli = connect(link);
    old.x.set(1);
    link.up = false;
    old.x.set(2);
    old.session.dispose();
    const next = serve(link, 2, { sessionId, replayLog });
    next.x.set(3);
    link.toClient.length = 0;
    link.reconnect();
    assert.deepEqual(
      link.toClient.map((f) => f.type),
      ['welcome', 'patch', 'patch'],
    );
    assert.equal(cli.x.get(), 3);
    cli.session.dispose();
    next.session.dispose();
  }
}

function testLostSnapshot(): void {
  for (const sessions of [
    [undefined, undefined],
    ['log-1', 'log-2'],
  ] as const) {
    for (const again of ['reconnect', 'live'] as const) {
      const link = new Link();
      const old = serve(link, 0, { sessionId: sessions[0] });
      const cli = connect(link);
      for (let i = 1; i <= 3; i++) old.x.set(i);
      old.session.dispose();
      const next = serve(link, 100, { sessionId: sessions[1] });
      const y = hydratable('y', 0, { scope: next.scope });
      const clientY = hydratable('y', 7, { scope: cli.scope });
      link.up = false;
      link.toClient.length = 0;
      link.toServer.length = 0;
      cli.session.handshake(cli.session.lastAppliedSeq);
      link.deliverToServer(link.toServer[0]!);
      // The welcome arrives, its snapshot does not.
      link.deliver(link.toClient[0]!);
      assert.equal(cli.session.state, 'resuming');
      for (let i = 1; i <= 4; i++) y.set(i);
      if (again === 'reconnect') {
        link.reconnect();
      } else {
        link.up = true;
        y.set(5);
      }
      assert.equal(cli.session.state, 'ready');
      assert.deepEqual([cli.x.get(), clientY.get()], [100, y.get()], again);
      cli.session.dispose();
      next.session.dispose();
    }
  }
}

function testOldPeers(): void {
  // An old server claims to have resumed although its log is behind, or is another one.
  for (const sessionId of [undefined, 'log-2']) {
    const link = new Link();
    const cli = connect(link, sessionId === undefined ? {} : { sessionId: 'log-1' });
    const caps = { v: 5, type: 'welcome', peerId: 'srv', capabilities: ['resume'] } as const;
    link.deliver({ ...caps, seq: 0 });
    for (let i = 1; i <= 5; i++) link.deliver(sequenced(i, { value: i }));
    link.toServer.length = 0;
    link.reconnect();
    const head = sessionId === undefined ? 2 : 6;
    link.deliver({ ...caps, seq: head, resumed: true, ...(sessionId ? { sessionId } : {}) });
    if (head === 6) link.deliver(sequenced(6, { value: 106 }));
    assert.equal(link.sent('resume').at(-1)?.afterSeq, 0);
    for (let i = 1; i <= head; i++) link.deliver(sequenced(i, { value: 100 + i }));
    assert.equal(cli.session.state, 'ready');
    link.deliver(sequenced(head + 1, { value: 200 }));
    assert.equal(cli.x.get(), 200);
    assert.equal(cli.session.lastAppliedSeq, head + 1);
    cli.session.dispose();
  }

  // An old client sends no identity, or its own one.
  for (const sessionId of [undefined, 'device-7']) {
    const link = new Link();
    const srv = serve(link, 0, { sessionId: 'log-1' });
    srv.x.set(1);
    srv.x.set(2);
    link.toClient.length = 0;
    link.deliverToServer({
      v: 5,
      type: 'hello',
      peerId: 'old',
      capabilities: [],
      afterSeq: 1,
      ...(sessionId ? { sessionId } : {}),
    });
    assert.deepEqual(
      link.toClient.map((f) => f.type),
      ['welcome', sessionId ? 'snapshot' : 'patch'],
    );
    srv.session.dispose();
  }

  // A server without snapshots reports RESUME_EXPIRED; the client goes on from its head.
  const link = new Link();
  const seen: string[] = [];
  const cli = connect(link, { initialSeq: 5, onProtocolError: (f) => seen.push(f.code) });
  link.deliver({
    v: 5,
    type: 'error',
    code: 'RESUME_EXPIRED',
    message: 'gone',
    recoverable: true,
    seq: 2,
  });
  link.deliver(sequenced(3, { value: 33 }));
  assert.equal(cli.x.get(), 33);
  assert.deepEqual(seen, ['RESUME_EXPIRED']);
  cli.session.dispose();
}

interface AckSetup {
  link: Link;
  scope: ReactiveScope;
  b: Atom<number>;
  prefs: { get(): Record<string, unknown> };
  session: WireSessionHandle;
  /** Sends an optimistic change of `b` and returns its transaction. */
  send(
    delta: number,
    patches?: Omit<StatePatch, 'txId' | 'origin'>[],
  ): {
    txId: string;
    layer: OptimisticLayer;
    ack: Promise<AckFrame>;
  };
  patch(seq: number | undefined, txId: string, ...patches: Partial<StatePatch>[]): void;
  answer(type: 'ack' | 'nack', txId: string, more?: object): void;
}

function ackSetup(): AckSetup {
  const link = new Link();
  const scope = createScope();
  const b = hydratable('b', 100, { scope });
  const prefs = hydratable(
    createObjectStore<Record<string, unknown>>(scope, { theme: 'light', size: 1 }),
    'prefs',
  );
  const session = createWireSession(scope, link.client, { peerId: 'cli', autoHandshake: false });
  return {
    link,
    scope,
    b,
    prefs,
    session,
    send(delta, patches) {
      const layer = createOptimisticLayer(scope);
      layer.update(b, (v) => v + delta);
      const { txId, ack } = session.sendOptimistic(
        layer,
        patches ?? [{ key: 'b', value: b.get() }],
      );
      ack.catch(() => {});
      return { txId, layer, ack };
    },
    patch(seq, txId, ...patches) {
      link.deliver({
        v: 5,
        type: 'patch',
        txId,
        ...(seq !== undefined ? { seq } : {}),
        patches: patches.map((p) => remote('b', txId, p)),
      });
    },
    answer(type, txId, more = {}) {
      link.deliver({
        v: 5,
        type,
        txId,
        ...(type === 'nack' ? { code: 'CONFLICT' } : {}),
        ...more,
      } as WireFrame);
      assert.deepEqual(link.errors, []);
    },
  };
}

async function testAckCommits(): Promise<void> {
  // Plain, echoing our id, and adjusted; none of them goes back out as a local write.
  for (const [adjust, expected] of [
    [undefined, 90],
    [90, 90],
    [88, 88],
  ] as const) {
    for (const seq of [undefined, 1]) {
      const t = ackSetup();
      const tx = t.send(-10);
      const seen: number[] = [];
      subscribe(t.b, (v) => seen.push(v), t.scope);
      t.answer('ack', tx.txId, {
        ...(seq !== undefined ? { seq } : {}),
        ...(adjust !== undefined ? { patches: own(tx.txId, adjust) } : {}),
      });
      await tx.ack;
      assert.equal(t.b.get(), expected);
      assert.equal(dehydrate(t.scope).b, expected);
      assert.deepEqual(seen, expected === 90 ? [] : [expected], 'no intermediate value');
      assert.equal(t.link.sent('patch').length, 1, 'the confirmed value is not echoed');
      assert.equal(t.session.lastAppliedSeq, seq ?? 0);
    }
  }

  // A newer value wins over a plain ack, unless the ack says it was committed later.
  for (const [seq, ackSeq, expected] of [
    [1, undefined, 50],
    [1, 2, 90],
    [2, 1, 50],
    [undefined, 1, 90],
  ] as const) {
    const t = ackSetup();
    const tx = t.send(-10);
    if (seq === 2) t.patch(1, 'srv:1', { key: 'z', value: 0 });
    t.patch(seq, 'srv:n', { value: 50 });
    t.answer('ack', tx.txId, ackSeq === undefined ? {} : { seq: ackSeq });
    assert.equal(t.b.get(), expected, `patch ${seq}, ack ${ackSeq}`);
  }
  // Whatever arrives after the ack applies normally.
  {
    const t = ackSetup();
    const tx = t.send(-10);
    t.answer('ack', tx.txId);
    t.patch(1, 'srv:1', { value: 50 });
    assert.equal(t.b.get(), 50);
  }

  // The sequenced broadcast of the transaction commits it, so a lost ack loses nothing.
  {
    const t = ackSetup();
    const tx = t.send(-10);
    t.patch(1, tx.txId, { value: 88 });
    assert.deepEqual([t.b.get(), tx.layer.active, t.session.lastAppliedSeq], [88, false, 1]);
    t.patch(2, 'srv:2', { value: 40 });
    t.answer('ack', tx.txId, { seq: 1 });
    assert.equal(t.b.get(), 40);
    assert.equal((await tx.ack).seq, 1);
  }
  // An unsequenced echo only proves that a relay saw it.
  {
    const t = ackSetup();
    const tx = t.send(-10);
    t.patch(undefined, tx.txId, { value: 90 });
    assert.equal(tx.layer.active, true);
    t.answer('nack', tx.txId);
    assert.equal(t.b.get(), 100);
  }

  // An ack that overtakes frames is ordered by its sequence number.
  for (const payload of [false, true]) {
    const t = ackSetup();
    const tx = t.send(-10);
    t.answer('ack', tx.txId, { seq: 2, ...(payload ? { patches: own(tx.txId, 90) } : {}) });
    assert.deepEqual([t.b.get(), t.session.state], [90, 'resuming']);
    t.patch(1, 'srv:1', { value: 50 });
    t.patch(2, tx.txId, { value: 90 });
    assert.deepEqual([t.b.get(), t.session.state], [90, 'ready']);
    t.patch(3, 'srv:3', { value: 7 });
    assert.equal(t.b.get(), 7);
  }

  // Its own frame still arrives, with whatever else was committed there.
  for (const id of ['cli', 'srv']) {
    const t = ackSetup();
    const other = hydratable('other', 0, { scope: t.scope });
    const tx = t.send(-10);
    t.answer('ack', tx.txId, { seq: 1 });
    assert.equal(t.session.lastAppliedSeq, 1);
    const broadcast = [{ value: 88 }, { key: 'other', value: 1 }];
    t.patch(1, id === 'cli' ? tx.txId : 'srv:1', ...broadcast);
    assert.deepEqual([t.b.get(), other.get()], [88, 1]);
    t.patch(2, 'srv:2', { value: 7 });
    t.patch(1, 'srv:x', { value: 0 });
    assert.equal(t.b.get(), 7);
    assert.notEqual(t.session.state, 'resuming');
  }

  // Several transactions on one key, settled in and out of order.
  for (const order of [
    [0, 1, 2],
    [2, 0, 1],
    [1, 2, 0],
  ]) {
    const t = ackSetup();
    const txs = [t.send(-10), t.send(-20), t.send(-30)];
    for (const i of order) t.answer('ack', txs[i]!.txId);
    assert.equal(t.b.get(), 40, order.join());
  }
  {
    const t = ackSetup();
    const [first, second] = [t.send(-10), t.send(-20)];
    t.answer('nack', first.txId, { patches: own(first.txId, 95) });
    assert.equal(t.b.get(), 75);
    t.answer('ack', second.txId);
    assert.equal(t.b.get(), 70);
    await assert.rejects(first.ack);
  }

  // A plain write made since is newer than anything the ack or the broadcast can say.
  for (const how of ['plain', 'payload', 'broadcast']) {
    const t = ackSetup();
    const tx = t.send(-10);
    t.b.set(500);
    if (how === 'broadcast') t.patch(1, tx.txId, { value: 90 });
    t.answer('ack', tx.txId, how === 'payload' ? { patches: own(tx.txId, 90) } : {});
    assert.equal(t.b.get(), 500, how);
  }

  // Field deltas merge per field.
  {
    const t = ackSetup();
    const tx = t.send(0, [{ key: 'prefs', op: 'fields', fields: { size: 2, theme: 'dark' } }]);
    t.patch(1, 'srv:1', { key: 'prefs', op: 'fields', fields: { theme: 'blue', lang: 'en' } });
    t.answer('ack', tx.txId);
    assert.deepEqual(t.prefs.get(), { theme: 'blue', size: 2, lang: 'en' });
    const full = t.send(0, [{ key: 'prefs', value: { theme: 'red', size: 3, lang: 'en' } }]);
    t.patch(2, 'srv:2', { key: 'prefs', op: 'fields', fields: { size: 9 }, deletes: ['lang'] });
    t.answer('ack', full.txId);
    assert.deepEqual(t.prefs.get(), { theme: 'red', size: 9 });
    const partly = t.send(0, [{ key: 'prefs', value: { theme: 'x', size: 1 } }]);
    t.answer('ack', partly.txId, {
      patches: [
        { key: 'prefs', op: 'fields', fields: { size: 5 }, origin: 'remote', txId: partly.txId },
      ],
    });
    assert.deepEqual(t.prefs.get(), { theme: 'x', size: 5 });
  }

  // A snapshot counts as newer, and a duplicated ack changes nothing.
  {
    const t = ackSetup();
    const tx = t.send(-10);
    t.link.deliver({ v: 5, type: 'snapshot', seq: 4, state: { b: 60 } });
    assert.equal(t.b.get(), 50);
    t.answer('ack', tx.txId);
    assert.equal(t.b.get(), 60);
    const again = t.send(-5);
    t.answer('ack', again.txId, { patches: own(again.txId, 55) });
    t.patch(5, 'srv:5', { value: 1 });
    t.answer('ack', again.txId, { patches: own(again.txId, 55) });
    assert.equal(t.b.get(), 1);
  }

  // Collections in an answer are authoritative too.
  {
    const link = new Link();
    const scope = createScope();
    const rows = createQueryCollection<{ id: number }, number>({
      scope,
      getId: (r) => r.id,
      compare: (l, r) => l.id - r.id,
    });
    const session = createWireSession(scope, link.client, {
      autoHandshake: false,
      collections: { rows },
    });
    for (const type of ['ack', 'nack'] as const) {
      const layer = createOptimisticLayer(scope);
      const { txId, ack } = session.sendOptimistic(layer, []);
      ack.catch(() => {});
      const id = type === 'ack' ? 1 : 2;
      link.deliver({
        v: 5,
        type,
        txId,
        ...(type === 'nack' ? { code: 'CONFLICT' } : {}),
        collections: [{ collection: 'rows', op: 'upsert', item: { id }, origin: 'remote', txId }],
      } as WireFrame);
      assert.ok(rows.get(id), type);
    }
    // One transaction may carry state and rows.
    const a = hydratable('a', 0, { scope });
    link.deliver({
      v: 5,
      type: 'patch',
      txId: 's',
      patches: [{ key: 'a', value: 1, origin: 'remote', txId: 's' }],
      collections: [
        { collection: 'rows', op: 'upsert', item: { id: 3 }, origin: 'remote', txId: 's' },
      ],
    });
    assert.equal(a.get(), 1);
    assert.ok(rows.get(3));
  }
}

async function testThrowingObservers(): Promise<void> {
  // An observer that always throws costs one report per frame, not the stream.
  for (const kind of ['patch', 'snapshot'] as const) {
    const link = new Link();
    const srv = serve(link, 0);
    const y = hydratable('y', 0, { scope: srv.scope });
    const cli = connect(link);
    const clientY = hydratable('y', 0, { scope: cli.scope });
    const reported: unknown[] = [];
    attachInspector(cli.scope, { onError: (err) => reported.push(err) });
    subscribe(
      cli.x,
      () => {
        throw new Error('render bug');
      },
      cli.scope,
    );
    if (kind === 'snapshot') {
      link.up = false;
      srv.x.set(1);
      link.up = true;
      srv.session.sendSnapshot();
    } else {
      srv.x.set(1);
    }
    assert.equal(cli.session.lastAppliedSeq, 1, kind);
    for (let i = 1; i <= 20; i++) y.set(i);
    assert.deepEqual([cli.x.get(), clientY.get(), cli.session.state], [1, 20, 'ready']);
    assert.equal(link.sent('resume').length, 0);
    assert.match(String(link.errors[0]), /render bug/);
    assert.match(String(reported[0]), /render bug/);
    cli.session.dispose();
  }

  // Buffered frames drain past it, and an ack still settles and resolves.
  {
    const t = ackSetup();
    let throwing = false;
    subscribe(
      t.b,
      () => {
        if (throwing) throw new Error('render bug');
      },
      t.scope,
    );
    const tx = t.send(-10);
    throwing = true;
    t.patch(2, 'srv:2', { value: 2 });
    t.patch(3, 'srv:3', { value: 3 });
    t.patch(1, 'srv:1', { value: 1 });
    assert.deepEqual([t.session.lastAppliedSeq, t.session.state], [3, 'ready']);
    assert.equal(t.link.errors.length, 1);
    t.link.deliver({ v: 5, type: 'ack', txId: tx.txId, seq: 4 });
    assert.equal(t.link.errors.length, 2);
    assert.equal((await tx.ack).seq, 4);
    assert.deepEqual([t.b.get(), t.session.lastAppliedSeq], [90, 4]);
  }

  // Session callbacks are observers as well.
  {
    const link = new Link();
    const cli = connect(link, { onGap: boom, onDelete: boom, onReady: boom, autoHandshake: false });
    link.deliver(sequenced(2, { op: 'delete' }));
    assert.equal(link.sent('resume').length, 1, 'recovery starts even if onGap throws');
    link.deliver(sequenced(1, { value: 1 }));
    assert.equal(cli.session.lastAppliedSeq, 2);
    assert.equal(link.errors.length, 2);
  }

  // A frame that could not be applied is not skipped: it is requested and applied again.
  {
    const link = new Link();
    const scope = createScope();
    const rows = createQueryCollection<{ id: number }, number>({
      scope,
      getId: (r) => r.id,
      compare: (l, r) => l.id - r.id,
    });
    let broken = true;
    const session = createWireSession(scope, link.client, {
      autoHandshake: false,
      collections: {
        rows: {
          collection: rows,
          decodeItem(wire: unknown) {
            if (broken) throw new Error('bad row');
            return wire as { id: number };
          },
        },
      },
    });
    link.deliver(row(1));
    assert.match(String(link.errors[0]), /bad row/);
    assert.equal(session.lastAppliedSeq, 0);
    broken = false;
    link.deliver(row(2));
    assert.equal(link.sent('resume').at(-1)?.afterSeq, 0);
    link.deliver(row(1));
    assert.deepEqual([session.lastAppliedSeq, rows.size], [2, 2]);
  }
}

function random(seed: number): () => number {
  let x = (seed * 0x9e3779b1) >>> 0 || 1;
  return () => {
    x ^= x << 13;
    x ^= x >>> 17;
    x ^= x << 5;
    return (x >>> 0) / 0x1_0000_0000;
  };
}

/** Runs `fn` and tells whether the faulty observer interrupted its caller. */
const observed = (fn: () => void): boolean => {
  try {
    fn();
    return false;
  } catch (err) {
    assert.equal((err as Error).message, 'observer');
    return true;
  }
};

interface Row {
  id: number;
  v: number;
}

const makeState = (scope: ReactiveScope, base: number) => ({
  n: [0, 1, 2].map((i) => hydratable(`n${i}`, base, { scope })),
  mine: hydratable('mine', base, { scope }),
  prefs: hydratable(
    createObjectStore<Record<string, number>>(scope, { a: base, b: base }),
    'prefs',
  ),
  rows: createQueryCollection<Row, number>({
    scope,
    getId: (r) => r.id,
    compare: (l, r) => l.id - r.id,
  }),
});

const wire = (f: WireFrame): WireFrame => decodeFrame(encodeFrame(f));

/**
 * One client and an authority that restarts, over a link that disconnects. A `lossy` link also
 * drops, repeats and reorders sequenced frames, so there an answer always carries its LSN.
 */
export async function simulateRecovery(seed: number, steps = 90): Promise<void> {
  const rand = random(seed);
  const int = (n: number): number => Math.floor(rand() * n);
  const lossy = seed % 2 === 1;
  /**
   * Whether an answer is in order with the stream. If not, it has to name its LSN: on a lossy link,
   * for a retransmission, and before the client asked for the frames it missed.
   */
  let ordered = !lossy;
  const explicitResume = seed % 3 === 0;

  let up = true;
  let toClient: WireFrame[] = [];
  let toServer: WireFrame[] = [];
  let onClient!: (f: WireFrame) => void;
  let onServer: ((f: WireFrame) => void) | undefined;
  let reconnect!: () => void;

  const clientScope = createScope();
  const client = makeState(clientScope, 0);
  let observerErrors = 0;
  subscribe(
    client.n[0]!,
    (v) => {
      if (v % 3 === 0) {
        observerErrors++;
        throw new Error('observer');
      }
    },
    clientScope,
  );

  let epoch = 0;
  let serverScope!: ReactiveScope;
  let server!: ReturnType<typeof makeState>;
  let session!: WireSessionHandle;
  let log!: ReplayLog;
  let answered = new Map<string, boolean>();
  const send = (f: WireFrame): void => {
    if (up) toClient.push(wire(f));
  };
  const attach = (): void => {
    session = createWireSession(
      serverScope,
      {
        send,
        subscribe(cb) {
          onServer = cb;
          return () => {
            if (onServer === cb) onServer = undefined;
          };
        },
      },
      {
        role: 'server',
        peerId: 'srv',
        sessionId: `log-${epoch}`,
        // Transaction ids repeat after a restart, as they do with a fixed peer id.
        createTxId: () => `srv:${Number(log.headSeq) + 1}`,
        replayLog: log,
        collections: { rows: server.rows },
      },
    );
  };
  const boot = (): void => {
    epoch++;
    serverScope = createScope();
    server = makeState(serverScope, 1000 * epoch);
    log = new ReplayLog(8);
    answered = new Map();
    attach();
  };
  const restart = (): void => {
    session.dispose();
    // Either the log survives with its state, or both are new.
    if (rand() < 0.4) attach();
    else boot();
  };

  const committed = (patches: readonly StatePatch[]): StatePatch[] =>
    patches.map(({ key }) => ({
      key,
      value: dehydrate(serverScope)[key],
      origin: 'remote',
      txId: `val:${epoch}:${answered.size}:${int(1e9)}`,
    }));

  /** Decides a transaction the way an application would, in one of several styles. */
  const decide = (frame: PatchFrame): void => {
    const { txId } = frame;
    const patches = frame.patches!;
    const known = answered.get(txId);
    if (known !== undefined) {
      if (known) session.ack(txId, { patches: committed(patches) });
      else session.nack(txId, 'CONFLICT');
      return;
    }
    if (rand() < 0.25) {
      answered.set(txId, false);
      session.nack(
        txId,
        'CONFLICT',
        ordered && rand() < 0.5 ? { patches: committed(patches) } : {},
      );
      return;
    }
    answered.set(txId, true);
    const style = ordered ? int(4) : int(2);
    if (style === 0) {
      // Broadcast under the client's transaction id, answered before or after.
      hydrate(serverScope, Object.fromEntries(patches.map((p) => [p.key, p.value])));
      const broadcast = log.append(txId, patches);
      const seq = broadcast.seq!;
      const early = rand() < 0.5;
      if (early) session.ack(txId, { seq });
      send(broadcast);
      if (!early) session.ack(txId, !ordered || rand() < 0.5 ? { seq } : {});
    } else if (style === 1) {
      // Committed as a write of the authority, possibly adjusted, then confirmed.
      const adjust = int(3) === 0 ? 1 : 0;
      const before = log.headSeq;
      batch(() => {
        for (const p of patches) {
          server.n[Number(p.key.slice(1))]!.set((p.value as number) + adjust);
        }
      }, serverScope);
      if (log.headSeq === before) session.ack(txId, { patches: committed(patches) });
      else if (ordered) session.ack(txId, rand() < 0.5 ? { seq: log.headSeq } : {});
      // The broadcast may get lost, so the answer has to say what was adjusted.
      else session.ack(txId, { seq: log.headSeq, patches: committed(patches) });
    } else {
      // Applied by the session itself, answered with the resulting values.
      onServer!(frame);
      session.ack(txId, { patches: committed(patches) });
    }
  };

  boot();
  const cli = createWireSession(
    clientScope,
    {
      send: (f) => void toServer.push(wire(f)),
      subscribe(cb) {
        onClient = cb;
        return () => {};
      },
      onReconnect(cb) {
        reconnect = cb;
        return () => {};
      },
    },
    { peerId: 'cli', collections: { rows: client.rows }, autoResume: !explicitResume },
  );

  const stepServer = (): void => {
    const f = toServer.shift();
    if (!f || !onServer) return;
    if (f.type === 'patch' && f.requiresAck) decide(f);
    else {
      if (f.type === 'hello' || f.type === 'resume') ordered = !lossy;
      onServer(f);
    }
  };
  let faults = lossy;
  const stepClient = (): void => {
    if (!toClient.length) return;
    let at = 0;
    if (faults && toClient[0]!.type === 'patch') {
      const roll = rand();
      if (roll < 0.15) {
        toClient.shift();
        return;
      }
      if (roll < 0.3) at = Math.min(toClient.length - 1, int(3));
      // Only patches may be overtaken.
      if (toClient.slice(0, at).some((f) => f.type !== 'patch')) at = 0;
    }
    const [f] = toClient.splice(at, 1);
    for (let i = faults && f!.type === 'patch' && rand() < 0.2 ? 2 : 1; i > 0; i--) {
      const before = observerErrors;
      assert.equal(
        observed(() => onClient(f!)),
        observerErrors > before,
        'an observer error reaches the transport',
      );
    }
  };
  const pump = (): void => {
    if (!up) return;
    while (toServer.length || toClient.length) {
      if (toServer.length) stepServer();
      stepClient();
    }
  };

  const inFlight = new Map<string, { layer: OptimisticLayer; frame: PatchFrame }>();
  const optimistic = (): void => {
    const layer = createOptimisticLayer(clientScope);
    const keys = rand() < 0.3 ? [0, 1] : [int(3)];
    const d = 1 + int(9);
    for (const k of keys) observed(() => layer.update(client.n[k]!, (v) => v + d));
    const { txId, ack } = cli.sendOptimistic(
      layer,
      keys.map((k) => ({ key: `n${k}`, value: client.n[k]!.get() })),
    );
    inFlight.set(txId, { layer, frame: toServer.at(-1) as PatchFrame });
    void ack.then(
      () => inFlight.delete(txId),
      () => inFlight.delete(txId),
    );
  };
  const disconnect = (): void => {
    up = false;
    toClient = [];
    // A transport retries plain writes; a transaction may be lost.
    toServer = toServer.filter((f) => f.type === 'patch' && (!f.requiresAck || rand() < 0.5));
  };
  const connectAgain = (): void => {
    up = true;
    ordered = false;
    if (explicitResume) cli.resume();
    else reconnect();
  };

  pump();
  if (explicitResume) cli.resume();
  session.sendSnapshot();
  pump();
  for (let i = 0; i < steps; i++) {
    const roll = rand();
    if (roll < 0.25) server.n[int(3)]!.set(int(500));
    else if (roll < 0.33) server.prefs.setKey(['a', 'b', 'c'][int(3)]!, int(500));
    else if (roll < 0.43) {
      batch(() => {
        if (rand() < 0.3) server.rows.delete(int(6));
        else server.rows.upsert({ id: int(6), v: int(500) });
        if (rand() < 0.3) server.n[1]!.set(int(500));
      }, serverScope);
    } else if (roll < 0.58) optimistic();
    else if (roll < 0.62) {
      // Plain writes have no order against a snapshot, so they only happen on a quiet link.
      if (up && !toClient.length && !toServer.length && cli.state === 'ready') {
        client.mine.set(int(500));
      }
    } else if (roll < 0.67) {
      if (up) disconnect();
      else connectAgain();
    } else if (roll < 0.7) {
      disconnect();
      restart();
    } else if (up) {
      stepServer();
      stepClient();
      if (rand() < 0.2) pump();
    }
    if (rand() < 0.1) await Promise.resolve();
  }

  faults = false;
  disconnect();
  connectAgain();
  pump();
  await Promise.resolve();
  ordered = false;
  // Whatever was never answered is retransmitted under its original id.
  for (const { frame } of inFlight.values()) {
    toServer.push(frame);
  }
  pump();
  // The stream is still live.
  server.n[2]!.set(-1);
  pump();
  await new Promise((resolve) => setTimeout(resolve, 0));

  const label = `seed ${seed}`;
  assert.equal(cli.state, 'ready', label);
  assert.equal(String(cli.lastAppliedSeq), String(log.headSeq), label);
  assert.deepEqual({ ...dehydrate(clientScope) }, { ...dehydrate(serverScope) }, label);
  assert.deepEqual(
    client.n.map((a) => a.get()),
    server.n.map((a) => a.get()),
    `${label}: no layer is left behind`,
  );
  assert.deepEqual(client.prefs.get(), server.prefs.get(), label);
  assert.deepEqual([...client.rows.values()], [...server.rows.values()], label);
  cli.dispose();
  session.dispose();
}

export async function test32ProtocolRecovery(): Promise<void> {
  testServerRestart();
  testLostSnapshot();
  testOldPeers();
  await testAckCommits();
  await testThrowingObservers();
}

export async function test33RecoverySimulation(): Promise<void> {
  for (let seed = 1; seed <= 60; seed++) await simulateRecovery(seed);
}
