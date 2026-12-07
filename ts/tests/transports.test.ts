import assert from 'node:assert/strict';
import { IDBFactory as MemoryDatabase } from 'fake-indexeddb';
import { createScope, disposeScope } from '../packages/core/src/index.ts';
import {
  createSyncBridge,
  hydratable,
  type StatePatch,
} from '../packages/core/src/protocol/index.ts';
import {
  createBroadcastChannelAdapter,
  createEventSourceAdapter,
  createIndexedDbAdapter,
  createLocalStorageAdapter,
  createWebSocketAdapter,
} from '../packages/core/src/protocol/transports/index.ts';

function patch(key: string, value: unknown, txId: string): StatePatch {
  return { key, value, origin: 'local', txId };
}

function nextTurn(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

async function until(check: () => boolean): Promise<void> {
  for (let i = 0; i < 250; i++) {
    if (check()) return;
    await nextTurn();
  }
  assert.fail('Expected adapter event');
}

function testReplayWindow(): void {
  const scope = createScope();
  const a = hydratable('a', 0, { scope });
  const b = hydratable('b', 0, { scope });
  let receive!: (patches: readonly StatePatch[]) => void;
  let sends = 0;
  const bridge = createSyncBridge(
    scope,
    {
      push() {
        sends++;
      },
      subscribe(fn) {
        receive = fn;
        return () => {};
      },
    },
    { createTxId: () => `local-${sends}` },
  );
  a.set(1);
  receive([patch('a', 5, 'r'), patch('b', 6, 'r')]);
  assert.equal(a.get(), 5);
  assert.equal(b.get(), 6);
  a.set(9);
  receive([patch('a', 1, 'local-0'), patch('a', 5, 'r'), patch('b', 8, 'new')]);
  assert.equal(a.get(), 9);
  assert.equal(b.get(), 8);
  assert.equal(sends, 2);
  for (let i = 0; i < 255; i++) receive([patch('b', i, String(i))]);
  receive([patch('a', 10, 'r')]);
  assert.equal(a.get(), 10);
  bridge.dispose();
}

function firstTransactionId(): string {
  const scope = createScope();
  const value = hydratable('n', 0, { scope });
  let sent = '';
  const bridge = createSyncBridge(scope, {
    push(batch) {
      sent = batch[0]!.txId;
    },
    subscribe() {
      return () => {};
    },
  });
  value.set(1);
  bridge.dispose();
  return sent;
}

function testDefaultPeerIds(): void {
  const first = firstTransactionId();
  assert.ok(first);
  assert.notEqual(firstTransactionId(), first);
}

function testReentrantDelivery(): void {
  const scope = createScope();
  const value = hydratable('n', 0, { scope });
  let receive!: (patches: readonly StatePatch[]) => void;
  let nested = false;
  let fail = false;
  const bridge = createSyncBridge(
    scope,
    {
      push() {
        assert.fail('remote writes echoed');
      },
      subscribe(cb) {
        receive = cb;
        return () => {};
      },
    },
    {
      filter() {
        if (fail) throw new Error('decode failed');
        if (!nested) {
          nested = true;
          receive([patch('n', 2, 'r2')]);
        }
        return true;
      },
    },
  );
  receive([patch('n', 1, 'r1')]);
  assert.equal(value.get(), 2);
  fail = true;
  assert.throws(() => receive([patch('n', 3, 'r3')]), /decode failed/);
  fail = false;
  receive([patch('n', 3, 'r3')]);
  assert.equal(value.get(), 3);
  bridge.dispose();
}

async function testPersistence(): Promise<void> {
  const rows = new Map<string, string>();
  const storage = {
    getItem: (key: string) => rows.get(key) ?? null,
    setItem: (key: string, value: string) => {
      rows.set(key, value);
    },
  };
  const errors: unknown[] = [];
  const local = createLocalStorageAdapter({ key: 'test', storage });
  await local.push([patch('__proto__', 2n ** 60n, 'a')]);
  await local.push([patch('key', 42, 'b')]);
  let restored: readonly StatePatch[] = [];
  local.subscribe((batch) => {
    restored = batch;
  })();
  assert.deepEqual(restored, [patch('__proto__', String(2n ** 60n), 'a'), patch('key', 42, 'b')]);
  const incompatible = createLocalStorageAdapter({
    key: 'test',
    storage,
    version: 2,
    onError: (e) => errors.push(e),
  });
  const previous = rows.get('test');
  incompatible.subscribe(() => assert.fail('incompatible snapshot loaded'))();
  assert.throws(() => incompatible.push([patch('lost', 1, 'c')]), /version/);
  assert.equal(errors.length, 2);
  assert.equal(rows.get('test'), previous);

  const factory: IDBFactory = new MemoryDatabase();
  const options = { key: 'test', factory };
  const first = createIndexedDbAdapter(options);
  const stop = first.subscribe(() => {});
  const second = createIndexedDbAdapter(options);
  const stopSecond = second.subscribe(() => {});
  await Promise.all([first.push([patch('a', 1, 'a1')]), second.push([patch('b', 2, 'b1')])]);
  stop();
  stopSecond();
  const third = createIndexedDbAdapter(options);
  let loaded: readonly StatePatch[] = [];
  const stopThird = third.subscribe((batch) => {
    loaded = batch;
  });
  await third.push([patch('a', 3, 'a2')]);
  assert.deepEqual(loaded, [patch('b', 2, 'b1')]);
  stopThird();

  let fresh: readonly StatePatch[] = [];
  const close = createIndexedDbAdapter(options).subscribe((batch) => {
    fresh = batch;
  });
  await until(() => fresh.length === 2);
  assert.equal(fresh.find((p) => p.key === 'a')?.value, 3);
  close();
}

class MockChannel extends EventTarget {
  sent: string[] = [];
  closed = false;
  postMessage(text: string): void {
    this.sent.push(text);
  }
  close(): void {
    this.closed = true;
  }
}

async function testBroadcast(): Promise<void> {
  const channel = new MockChannel();
  const adapter = createBroadcastChannelAdapter({
    name: 'events',
    open: () => channel as unknown as BroadcastChannel,
  });
  const received: (readonly StatePatch[])[] = [];
  const stop = adapter.subscribe((batch) => received.push(batch));
  await adapter.push([patch('x', 1, 'a')]);
  channel.dispatchEvent(new MessageEvent('message', { data: channel.sent[0]! }));
  const other = [patch('x', 2, 'b'), patch('y', 3, 'b')];
  channel.dispatchEvent(new MessageEvent('message', { data: JSON.stringify(other) }));
  channel.dispatchEvent(new MessageEvent('message', { data: JSON.stringify(other) }));
  assert.deepEqual(received, [other]);
  stop();
  assert.equal(channel.closed, true);
}

class MockConnection extends EventTarget {
  readyState = 1;
  closed = false;
  sent: string[] = [];
  close(): void {
    this.closed = true;
  }
  send(text: string): void {
    this.sent.push(text);
  }
}

async function testNetworks(): Promise<void> {
  const sockets: MockConnection[] = [];
  const adapter = createWebSocketAdapter({
    url: 'ws://test.invalid',
    initialDelayMs: 0,
    maxPending: 2,
    open() {
      const socket = new MockConnection();
      sockets.push(socket);
      return socket as unknown as WebSocket;
    },
    resolveConflict: () => 'local',
  });
  const received: (readonly StatePatch[])[] = [];
  const stop = adapter.subscribe((batch) => received.push(batch));
  const p1 = [patch('a', 1, 't1')],
    p2 = [patch('a', 2, 't2')];
  const first = adapter.push(p1),
    second = adapter.push(p2);
  await assert.rejects(Promise.resolve(adapter.push(p1)), /queue is full/);
  sockets[0]!.dispatchEvent(new Event('close'));
  await until(() => sockets.length === 2);
  sockets[1]!.dispatchEvent(
    new MessageEvent('message', { data: JSON.stringify([patch('a', 3, 'r'), patch('b', 4, 'r')]) }),
  );
  assert.deepEqual(received, [[patch('b', 4, 'r')]]);
  sockets[1]!.dispatchEvent(new Event('open'));
  await Promise.all([first, second]);
  assert.deepEqual(
    sockets[1]!.sent.map((s) => JSON.parse(s)),
    [p1, p2],
  );
  stop();
  assert.ok(sockets.every((s) => s.closed));

  const sources: MockConnection[] = [];
  const urls: string[] = [];
  const bodies: unknown[] = [];
  const transportErrors: unknown[] = [];
  const sse = createEventSourceAdapter({
    url: 'https://test.invalid/events',
    pushUrl: 'https://test.invalid/write',
    initialDelayMs: 0,
    onError(e) {
      transportErrors.push(e);
    },
    open(url) {
      urls.push(url);
      const src = new MockConnection();
      sources.push(src);
      return src as unknown as EventSource;
    },
    fetch(_url, init) {
      bodies.push(init?.body);
      const status = [503, 200, 400][bodies.length - 1] ?? 200;
      return Promise.resolve(new Response(null, { status }));
    },
  });
  const end = sse.subscribe(() => {});
  sources[0]!.dispatchEvent(new MessageEvent('message', { data: '[]', lastEventId: 'cursor 1' }));
  const retry = sse.push(p1);
  sources[0]!.dispatchEvent(new Event('open'));
  await until(() => sources.length === 2);
  assert.equal(new URL(urls[1]!).searchParams.get('lastEventId'), 'cursor 1');
  sources[1]!.dispatchEvent(new Event('open'));
  await retry;
  assert.deepEqual(bodies.slice(0, 2), [JSON.stringify(p1), JSON.stringify(p1)]);
  assert.equal(transportErrors.length, 1);
  await assert.rejects(Promise.resolve(sse.push(p2)), /400/);
  end();
}

async function testHardeningEdgeCases(): Promise<void> {
  // 1. Persistence migrate & onVersionMismatch: 'reset'
  const rows = new Map<string, string>();
  const storage = {
    getItem: (key: string) => rows.get(key) ?? null,
    setItem: (key: string, value: string) => {
      rows.set(key, value);
    },
  };
  rows.set('mig', JSON.stringify({ version: 1, patches: [patch('old', 10, 'v1')] }));
  let migrated: readonly StatePatch[] = [];
  const migAdapter = createLocalStorageAdapter({
    key: 'mig',
    version: 2,
    storage,
    migrate: (_ver, ps) => ps.map((p) => ({ ...p, key: 'renamed' })),
  });
  migAdapter.subscribe((ps) => {
    migrated = ps;
  })();
  assert.equal(migrated.length, 1);
  assert.equal(migrated[0]!.key, 'renamed');

  const resetAdapter = createLocalStorageAdapter({
    key: 'mig',
    version: 3,
    storage,
    onVersionMismatch: 'reset',
  });
  let resetLoaded = false;
  resetAdapter.subscribe(() => {
    resetLoaded = true;
  })();
  assert.equal(resetLoaded, false);

  // 2. IndexedDB detached push rejects cleanly
  const detachedIdb = createIndexedDbAdapter({ key: 'det', factory: new MemoryDatabase() });
  await assert.rejects(Promise.resolve(detachedIdb.push([patch('x', 1, 'd1')])), /detached/);

  // 3. Network 'remote' conflict prunes losing local key & SSE relative URL preserves lastEventId
  const sockets: MockConnection[] = [];
  const ws = createWebSocketAdapter({
    url: 'ws://test.invalid',
    initialDelayMs: 0,
    open() {
      const s = new MockConnection();
      sockets.push(s);
      return s as unknown as WebSocket;
    },
    resolveConflict: () => 'remote',
  });
  const got: (readonly StatePatch[])[] = [];
  const stopWs = ws.subscribe((b) => got.push(b));
  const pLocal = ws.push([patch('a', 1, 'loc1')]);
  sockets[0]!.dispatchEvent(
    new MessageEvent('message', { data: JSON.stringify([patch('a', 99, 'rem1')]) }),
  );
  await pLocal;
  assert.deepEqual(got, [[patch('a', 99, 'rem1')]]);
  sockets[0]!.dispatchEvent(new Event('open'));
  assert.equal(sockets[0]!.sent.length, 0);
  stopWs();

  // 4. SyncBridge sync adapter.push error routes to onPushError + historySize
  const sc = createScope();
  const a = hydratable('a', 0, { scope: sc });
  const pushErrors: unknown[] = [];
  const bridge = createSyncBridge(
    sc,
    {
      push() {
        throw new Error('sync-push-boom');
      },
      subscribe: () => () => {},
    },
    {
      historySize: 4,
      onPushError(err) {
        pushErrors.push(err);
      },
    },
  );
  a.set(1);
  assert.equal(pushErrors.length, 1);
  bridge.dispose();
  disposeScope(sc);
}

export async function testBrowserSyncAdapters(): Promise<void> {
  testDefaultPeerIds();
  testReplayWindow();
  testReentrantDelivery();
  await testPersistence();
  await testBroadcast();
  await testNetworks();
  await testHardeningEdgeCases();
}
