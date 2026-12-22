import assert from 'node:assert/strict';
import {
  batch,
  createScope,
  subscribe,
  type Atom,
  type ReactiveScope,
} from '../packages/core/src/index.ts';
import {
  createQueryCollection,
  createTransactionalCollection,
  type QueryCollection,
} from '../packages/core/src/collections/index.ts';
import {
  ReplayLog,
  attachInspector,
  createCollectionSyncBridge,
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
  // A server that does not compare identities claims to have resumed, although its log is behind or
  // is another one.
  for (const sessionId of [undefined, 'log:2']) {
    const link = new Link();
    const cli = connect(link);
    const caps = { v: 5, type: 'welcome', peerId: 'srv', capabilities: ['resume'] } as const;
    link.deliver({ ...caps, seq: 0, ...(sessionId ? { sessionId: 'log:1' } : {}) });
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

  // An old server labels its connections; the label says nothing about its log.
  {
    const link = new Link();
    const cli = connect(link, { sessionId: 'device-7' });
    const caps = { v: 5, type: 'welcome', peerId: 'srv', capabilities: ['resume'] } as const;
    link.deliver({ ...caps, seq: 0, sessionId: 'conn-1' });
    for (let i = 1; i <= 3; i++) link.deliver(sequenced(i, { value: i }));
    link.reconnect();
    link.deliver({ ...caps, seq: 4, sessionId: 'conn-2', resumed: true });
    link.deliver(sequenced(4, { value: 4 }));
    link.deliver(sequenced(6, { value: 6 }));
    assert.deepEqual(
      [...link.sent('hello'), ...link.sent('resume')].map((f) => [f.afterSeq, f.sessionId]),
      [
        [undefined, 'device-7'],
        [3, 'device-7'],
        [4, 'device-7'],
      ],
    );
    cli.session.dispose();
  }

  // An old client sends no identity, or its own one, and still gets a replay.
  for (const sessionId of [undefined, 'device-7']) {
    const link = new Link();
    const srv = serve(link, 0, { sessionId: 'log-1' });
    srv.x.set(1);
    srv.x.set(2);
    link.toClient.length = 0;
    const from = { afterSeq: 1, ...(sessionId ? { sessionId } : {}) };
    link.deliverToServer({ v: 5, type: 'resume', ...from });
    link.deliverToServer({ v: 5, type: 'hello', peerId: 'old', capabilities: [], ...from });
    link.deliverToServer({ v: 5, type: 'resume', ...from });
    assert.deepEqual(
      link.toClient.map((f) => f.type),
      ['patch', 'welcome', 'patch', 'patch'],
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

function ackSetup(options: Omit<WireSessionOptions, 'scope'> = {}): AckSetup {
  const link = new Link();
  const scope = createScope();
  const b = hydratable('b', 100, { scope });
  const prefs = hydratable(
    createObjectStore<Record<string, unknown>>(scope, { theme: 'light', size: 1 }),
    'prefs',
  );
  const session = createWireSession(scope, link.client, {
    peerId: 'cli',
    autoHandshake: false,
    ...options,
  });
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

function testUnflushedWrites(): void {
  type Prefs = Record<string, unknown>;
  const fields = (f: Prefs): Partial<StatePatch> => ({ op: 'fields', fields: f });
  const setup = (scheduler?: (flush: () => void) => void) => {
    const link = new Link();
    const scope = createScope(scheduler ? { scheduler } : {});
    const store = createObjectStore<Prefs>(scope, { a: 0, b: 0, c: 0 });
    const session = createWireSession(scope, link.client, {
      peerId: 'cli',
      autoHandshake: false,
      fieldDeltas: true,
      atoms: { store },
    });
    const layer = createOptimisticLayer(scope);
    layer.update(store.field('a'), () => 1);
    const { txId, ack } = session.sendOptimistic(layer, [
      { key: 'store', op: 'fields', fields: { a: 1 } },
    ]);
    ack.catch(() => {});
    return { link, scope, store, session, txId };
  };
  const answers: Record<string, (txId: string) => WireFrame> = {
    plain: (txId) => ({ v: 5, type: 'ack', txId }),
    fields: (txId) => ({
      v: 5,
      type: 'ack',
      txId,
      patches: [remote('store', 's', fields({ a: 1 }))],
    }),
    whole: (txId) => ({
      v: 5,
      type: 'ack',
      txId,
      patches: [remote('store', 's', { value: { a: 1, b: 0, c: 0 } })],
    }),
    nack: (txId) => ({
      v: 5,
      type: 'nack',
      txId,
      code: 'CONFLICT',
      patches: [remote('store', 's', fields({ a: 1 }))],
    }),
    broadcast: (txId) => ({
      v: 5,
      type: 'patch',
      seq: 1,
      txId,
      patches: [remote('store', txId, fields({ a: 1 }))],
    }),
  };
  for (const [name, answer] of Object.entries(answers)) {
    for (const how of ['batch', 'scheduler'] as const) {
      const queue: (() => void)[] = [];
      const t = setup(how === 'scheduler' ? (flush) => queue.push(flush) : undefined);
      const msg = `${name}, ${how}`;
      const step = (): void => {
        t.store.setKey('b', 5);
        t.store.deleteKey('c');
        t.link.deliver(answer(t.txId));
      };
      if (how === 'batch') batch(step, t.scope);
      else step();
      for (const flush of queue.splice(0)) flush();
      assert.deepEqual(t.link.errors, [], msg);
      assert.deepEqual({ ...t.store.get() }, { a: 1, b: 5 }, msg);
      const [, ...sent] = t.link.sent('patch');
      assert.deepEqual(
        sent.map((f) => f.patches!.map((p) => [p.fields, p.deletes])),
        [[[{ b: 5 }, ['c']]]],
        msg,
      );
      t.session.dispose();
    }
  }

  // The unflushed write of the same field, or of the whole value, is the newer one.
  for (const whole of [false, true]) {
    const t = setup();
    batch(() => {
      if (whole) t.store.set({ a: 7, b: 7, c: 7 });
      else t.store.setKey('a', 7);
      t.link.deliver(answers.fields!(t.txId));
      // This also holds against a change of somebody else, which was committed before ours.
      t.link.deliver({
        v: 5,
        type: 'patch',
        seq: 1,
        txId: 'srv:1',
        patches: [remote('store', 'srv:1', { value: { a: 3, b: 7, c: 7 } })],
      });
    }, t.scope);
    assert.deepEqual({ ...t.store.get() }, { a: 7, b: 7, c: 7 });
    assert.equal(t.link.sent('patch').at(-1)!.patches![0]!.fields!.a, 7);
    t.session.dispose();
  }
  // What an answer brings back is the current value, whichever transaction it came from.
  for (const whole of [false, true]) {
    const t = ackSetup();
    const send = (change: Record<string, unknown>) =>
      t.send(0, [
        whole
          ? { key: 'prefs', value: { theme: 'light', size: 1, ...change } }
          : { key: 'prefs', op: 'fields', fields: change },
      ]);
    const prefs = (txId: string, patch: Partial<StatePatch>, seq: number): void =>
      t.link.deliver({ v: 5, type: 'patch', seq, txId, patches: [remote('prefs', txId, patch)] });
    const first = send({ size: 2 });
    const second = send({ theme: 'dark' });
    prefs('srv:1', { op: 'fields', fields: { size: 3 } }, 1);
    // The first transaction is committed late, after a retransmission.
    prefs(
      first.txId,
      whole ? { value: { theme: 'light', size: 2 } } : { op: 'fields', fields: { size: 2 } },
      2,
    );
    t.answer('ack', second.txId);
    assert.deepEqual({ ...t.prefs.get() }, { theme: 'dark', size: 2 });
    // It is also still awaiting its answer, and sees a snapshot.
    t.link.deliver({ v: 5, type: 'snapshot', seq: 3, state: { prefs: { theme: 'x', size: 9 } } });
    t.answer('ack', first.txId, {
      patches: [remote('prefs', 's', { value: { theme: 'x', size: 9 } })],
    });
    assert.deepEqual({ ...t.prefs.get() }, { theme: 'x', size: 9 });
  }
  // A local write stops being the current value once somebody else's change replaces it, even if the
  // transaction was broadcast in between.
  {
    const t = setup();
    t.store.setKey('b', 5);
    t.link.deliver(answers.broadcast!(t.txId));
    t.link.deliver({ v: 5, type: 'snapshot', seq: 2, state: {} });
    t.link.deliver({
      v: 5,
      type: 'patch',
      seq: 3,
      txId: 'srv:3',
      patches: [remote('store', 'srv:3', { value: { a: 1, b: 9, c: 0 } })],
    });
    t.link.deliver({
      ...answers.whole!(t.txId),
      patches: [remote('store', 's', { value: { a: 1, b: 9, c: 0 } })],
    } as WireFrame);
    assert.deepEqual({ ...t.store.get() }, { a: 1, b: 9, c: 0 });
    t.session.dispose();
  }
  // Two transactions that replace the value leave a later local write of one field alone.
  {
    const t = setup();
    const base = { a: 1, b: 0, c: 0 };
    const later = createOptimisticLayer(t.scope);
    later.update(t.store.field('a'), () => 2);
    const second = t.session.sendOptimistic(later, [{ key: 'store', value: { ...base, a: 2 } }]);
    second.ack.catch(() => {});
    t.store.setKey('b', 5);
    const whole = (seq: number, txId: string, a: number): void =>
      t.link.deliver({
        v: 5,
        type: 'patch',
        seq,
        txId,
        patches: [remote('store', txId, { value: { ...base, a } })],
      });
    whole(1, second.txId, 2);
    whole(2, t.txId, 1);
    assert.deepEqual({ ...t.store.get() }, { ...base, b: 5 });
    t.session.dispose();
  }
  {
    const t = ackSetup();
    batch(() => {
      t.b.set(5);
      t.patch(1, 'srv:1', { value: 50 });
    }, t.scope);
    assert.equal(t.b.get(), 5);
    assert.equal(t.link.sent('patch').at(-1)!.patches![0]!.value, 5);
  }
}

function testChangeOrigin(): void {
  type Item = { id: number };
  const ids = (list: readonly { op: string; item?: unknown }[] = []): unknown[] =>
    list.map((c) => (c.op === 'upsert' ? (c.item as Item).id : c.op));
  const remoteRow: PatchFrame = {
    v: 5,
    type: 'patch',
    txId: 's1',
    collections: [
      { collection: 'rows', op: 'upsert', item: { id: 9 }, origin: 'remote', txId: 's1' },
    ],
  };
  const snapshot: WireFrame = {
    v: 5,
    type: 'snapshot',
    seq: 3,
    state: {},
    collections: { rows: [{ id: 7 }] },
  };
  const listen = (
    rows: ReturnType<typeof createQueryCollection<Item, number>>,
    react: (() => void) | undefined,
  ): void => {
    rows.subscribeChanges((changes) => {
      if (ids(changes)[0] === 1) react?.();
    });
  };

  for (const create of [createQueryCollection, createTransactionalCollection]) {
    for (const via of ['session', 'bridge'] as const) {
      for (const first of [true, false]) {
        // What reaches the client, or what it does, while its own row 1 is being delivered
        const run = (react: (link: Link, rows: { upsert(item: Item): void }) => void) => {
          const scope = createScope();
          const link = new Link();
          const rows = create<Item, number>({
            scope,
            getId: (r) => r.id,
            compare: (l, r) => l.id - r.id,
          });
          const onRow1 = (): void => react(link, rows);
          if (first) listen(rows as never, onRow1);
          if (via === 'session') {
            createWireSession(scope, link.client, { autoHandshake: false, collections: { rows } });
          } else {
            createCollectionSyncBridge(
              scope,
              {
                push: (collections) =>
                  void link.client.send({ v: 5, type: 'patch', txId: 'c', collections }),
                subscribe: (cb) => link.client.subscribe((f) => cb((f as PatchFrame).collections!)),
              },
              { collections: { rows } },
            );
          }
          if (!first) listen(rows as never, onRow1);
          rows.upsert({ id: 1 });
          assert.deepEqual(link.errors, []);
          rows.upsert({ id: 5 });
          return [
            rows.getRange(0, 9).map((r) => r.id),
            link.sent('patch').map((f) => ids(f.collections)),
          ];
        };
        const msg = `${create.name}, ${via}, ${first ? 'before' : 'after'}`;
        assert.deepEqual(
          run((link) => link.deliver(remoteRow)),
          [
            [1, 5, 9],
            [[1], [5]],
          ],
          msg,
        );
        assert.deepEqual(
          run((link, rows) => {
            link.deliver(remoteRow);
            rows.upsert({ id: 2 });
          }),
          [
            [1, 2, 5, 9],
            [[1, 2], [5]],
          ],
          msg,
        );
        // Echoing a snapshot would wipe the rows of the authority.
        if (via === 'session') {
          assert.deepEqual(
            run((link) => link.deliver(snapshot)),
            [
              [5, 7],
              [[1], [5]],
            ],
            msg,
          );
        }
      }
    }
  }

  // A listener that reacts to a remote change makes local writes, to rows as well as to atoms.
  {
    const scope = createScope();
    const link = new Link();
    const x = hydratable('x', 0, { scope });
    const [rows, others] = [1, 2].map(() =>
      createQueryCollection<Item, number>({
        scope,
        getId: (r) => r.id,
        compare: (l, r) => l.id - r.id,
      }),
    ) as [QueryCollection<Item, number>, QueryCollection<Item, number>];
    others.subscribeChanges(() => {});
    rows.subscribeChanges((changes) => {
      if (ids(changes)[0] !== 9) return;
      others.upsert({ id: 3 });
      rows.upsert({ id: 2 });
      x.set(1);
    });
    createWireSession(scope, link.client, { autoHandshake: false, collections: { rows } });
    link.deliver(remoteRow);
    assert.deepEqual(
      link.sent('patch').map((f) => [ids(f.collections), f.patches?.map((p) => p.key)]),
      [[[2], ['x']]],
    );
  }

  // To the second session of a relay, what the first one applied is a change like any other.
  const scope = createScope();
  const rows = createQueryCollection<Item, number>({
    scope,
    getId: (r) => r.id,
    compare: (l, r) => l.id - r.id,
  });
  const links = [new Link(), new Link()];
  listen(rows, () => links[0]!.deliver(remoteRow));
  for (const link of links) {
    createWireSession(scope, link.client, { autoHandshake: false, collections: { rows } });
  }
  rows.upsert({ id: 1 });
  assert.deepEqual(
    links.map((l) => l.sent('patch').map((f) => ids(f.collections))),
    [[[1]], [[1, 9]]],
  );
}

const collectGarbage = async (): Promise<void> => {
  const { gc, Bun } = globalThis as { gc?: () => void; Bun?: { gc(sync: boolean): void } };
  for (let i = 0; i < 4; i++) {
    await new Promise((resolve) => setTimeout(resolve, 1));
    if (Bun) Bun.gc(true);
    else gc!();
  }
};

async function testSettledRelease(): Promise<void> {
  // Without a broadcast in between, each confirmed LSN still releases the ones before it.
  const rounds = 40;
  const run = (
    settle: (t: AckSetup, txId: string, i: number) => void,
  ): { t: AckSetup; refs: WeakRef<OptimisticLayer>[] } => {
    const t = ackSetup();
    const refs: WeakRef<OptimisticLayer>[] = [];
    for (let i = 1; i <= rounds; i++) {
      const { txId, layer } = t.send(1);
      refs.push(new WeakRef(layer));
      settle(t, txId, i);
      t.link.toServer.length = 0;
    }
    return { t, refs };
  };
  const acked = run((t, txId, seq) => t.answer('ack', txId, { seq, patches: own(txId, seq) }));
  assert.deepEqual([acked.t.b.get(), acked.t.session.lastAppliedSeq], [rounds, rounds]);
  // An answer that could not be applied releases its transaction as well.
  const failed = run((t, txId) => {
    const patch = remote('prefs', txId, { op: 'fields' });
    Object.defineProperty(patch, 'fields', { get: boom, enumerable: true });
    t.link.deliver({ v: 5, type: 'ack', txId, patches: [patch] });
    // An error keeps the frames it was thrown through alive.
    assert.match(String(t.link.errors.pop()), /callback bug/);
  });
  await collectGarbage();
  for (const { refs } of [acked, failed]) {
    const kept = refs.filter((r) => r.deref()).length;
    assert.ok(kept < rounds / 4, `${kept} of ${rounds} layers are retained`);
  }

  // The broadcast of such a transaction is then an ordinary change.
  const { t } = failed;
  t.patch(1, 'cli:1', { value: 5 });
  assert.deepEqual([t.b.get(), t.session.lastAppliedSeq], [5, 1]);
}

async function testLostAnswers(): Promise<void> {
  // The broadcast commits a transaction whose answer never comes, so only the latest ones wait.
  const limit = 8;
  const rounds = 400;
  const t = ackSetup({ historySize: limit });
  const mine = hydratable('mine', 0, { scope: t.scope });
  const refs: WeakRef<OptimisticLayer>[] = [];
  const sent: string[] = [];
  const acks: AckFrame[] = [];
  let resolved = 0;
  const open = t.send(1000, [{ key: 'b', value: 1100 }]);
  for (let i = 1; i <= rounds; i++) {
    const layer = createOptimisticLayer(t.scope);
    layer.update(t.b, (v) => v + 1);
    refs.push(new WeakRef(layer));
    const { txId, ack } = t.session.sendOptimistic(layer, [{ key: 'b', value: i }], {
      onAck(frame) {
        acks.push(frame);
        // As after a real answer, what the callback writes is a local write.
        if (i === 1) mine.set(1);
      },
    });
    sent.push(txId);
    void ack.then(
      () => resolved++,
      () => {},
    );
    t.patch(i, txId, { value: i });
  }
  await collectGarbage();
  const kept = refs.filter((r) => r.deref()).length;
  // JSC may leave some garbage uncollected; the exact limit is what `resolved` checks below.
  assert.ok(kept < rounds / 4, `${kept} of ${rounds} layers are retained`);
  assert.equal(resolved, rounds - limit);
  assert.deepEqual(
    acks.map((f) => [f.txId, f.seq]),
    sent.slice(0, rounds - limit).map((txId, i) => [txId, i + 1]),
  );
  assert.equal(t.link.sent('patch').filter((f) => f.patches![0]!.key === 'mine').length, 1);
  // Its real answer, if it does come, completes nothing twice.
  t.answer('ack', sent[0]!, { seq: 1 });
  assert.equal(acks.length, rounds - limit);

  // A transaction that is not confirmed keeps waiting, with its layer.
  assert.deepEqual([open.layer.active, t.b.get()], [true, rounds + 1000]);
  t.answer('nack', open.txId);
  assert.deepEqual([open.layer.active, t.b.get()], [false, rounds]);

  // Nor does it bring back old values, even without an LSN.
  const last = rounds - limit;
  t.b.set(999);
  t.answer('ack', sent[last - 1]!, { seq: last, patches: own('v1', last) });
  t.answer('ack', sent[last - 2]!, { patches: own('v2', last - 1) });
  t.answer('nack', sent[last - 3]!, { patches: own('v3', last - 2) });
  assert.equal(t.b.get(), 999);
  // The transactions that still wait know the newer write.
  t.answer('ack', sent[last]!, { patches: own('v4', last + 1) });
  assert.deepEqual([t.b.get(), acks.length], [999, last + 1]);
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
    createObjectStore<Record<string, number>>(scope, { a: base, b: base, own: base }),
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

  let hold = false;
  let flush: (() => void) | undefined;
  const clientScope = createScope({
    // Flushes right away, or once the client is done with what it is doing.
    scheduler(fn) {
      if (hold) {
        flush = () => {
          flush = undefined;
          fn();
        };
      } else fn();
    },
  });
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
        // A whole value would carry the client's own field from before its last write.
        fieldDeltas: true,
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
    patches.map(({ key, fields }) => {
      const value = dehydrate(serverScope)[key] as Record<string, unknown>;
      const names = Object.keys(fields ?? {});
      return {
        key,
        ...(names.length && rand() < 0.5
          ? { op: 'fields', fields: Object.fromEntries(names.map((f) => [f, value[f]])) }
          : { value }),
        origin: 'remote',
        txId: `val:${epoch}:${answered.size}:${int(1e9)}`,
      };
    });
  const write = ({ key, value, fields }: StatePatch, adjust = 0): void => {
    if (!fields) server.n[Number(key.slice(1))]!.set((value as number) + adjust);
    for (const f in fields) server.prefs.setKey(f, (fields[f] as number) + adjust);
  };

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
      const { prefs } = dehydrate(serverScope);
      const next = patches.map((p) => [
        p.key,
        p.fields ? { ...(prefs as object), ...p.fields } : p.value,
      ]);
      hydrate(serverScope, Object.fromEntries(next));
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
        for (const p of patches) write(p, adjust);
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
  const receive = (f: WireFrame): void => {
    const before = observerErrors;
    assert.equal(
      observed(() => onClient(f)),
      observerErrors > before,
      'an observer error reaches the transport',
    );
  };
  /**
   * Changes a field that only the client writes and lets a frame arrive before the change is sent.
   * Plain writes have no order against a snapshot, so none may be under way or be asked for.
   */
  const writeUnflushed = (): void => {
    const [f] = toClient;
    if (
      !up ||
      cli.state !== 'ready' ||
      !f ||
      (f.type !== 'patch' && f.type !== 'ack' && f.type !== 'nack')
    )
      return;
    if (f.seq !== undefined && BigInt(f.seq) > BigInt(cli.lastAppliedSeq) + 1n) return;
    if (toClient.some((x) => x.type === 'snapshot' || x.type === 'welcome')) return;
    if (toServer.some((x) => x.type === 'hello' || x.type === 'resume')) return;
    toClient.shift();
    hold = true;
    client.prefs.setKey('own', int(500));
    receive(f);
    hold = false;
    observed(() => flush?.());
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
    for (let i = faults && f!.type === 'patch' && rand() < 0.2 ? 2 : 1; i > 0; i--) receive(f!);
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
    const d = 1 + int(9);
    if (rand() < 0.4) {
      const field = ['a', 'b'][int(2)]!;
      layer.update(client.prefs.field(field), (v) => v + d);
      const fields = { [field]: client.prefs.get()[field] };
      submit(layer, [{ key: 'prefs', op: 'fields', fields }]);
      return;
    }
    const keys = rand() < 0.3 ? [0, 1] : [int(3)];
    for (const k of keys) observed(() => layer.update(client.n[k]!, (v) => v + d));
    submit(
      layer,
      keys.map((k) => ({ key: `n${k}`, value: client.n[k]!.get() })),
    );
  };
  const submit = (layer: OptimisticLayer, patches: Omit<StatePatch, 'txId' | 'origin'>[]): void => {
    const { txId, ack } = cli.sendOptimistic(layer, patches);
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
    else if (roll < 0.6) writeUnflushed();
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
      if (rand() < 0.3) writeUnflushed();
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
  assert.deepEqual(client.prefs.get(), server.prefs.get(), label);
  assert.equal(String(cli.lastAppliedSeq), String(log.headSeq), label);
  assert.deepEqual({ ...dehydrate(clientScope) }, { ...dehydrate(serverScope) }, label);
  assert.deepEqual(
    client.n.map((a) => a.get()),
    server.n.map((a) => a.get()),
    `${label}: no layer is left behind`,
  );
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
  testUnflushedWrites();
  testChangeOrigin();
  await testSettledRelease();
  await testLostAnswers();
}

export async function test33RecoverySimulation(): Promise<void> {
  for (let seed = 1; seed <= 60; seed++) await simulateRecovery(seed);
}
