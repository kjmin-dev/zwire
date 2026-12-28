/**
 * TypeScript clients of a Rust `SyncWireAuthority` over TCP. Connections break, answers get lost, and
 * the server is replaced by another process, and still every client ends up with the state of the
 * server, and every transaction is applied once.
 *
 *   node ./examples/rust-ts-sync/authority.ts
 */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { connect, type Socket } from 'node:net';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

import { createTransactionalCollection } from '../../ts/packages/core/src/collections/index.ts';
import { batch, createScope, disposeScope } from '../../ts/packages/core/src/index.ts';
import {
  createWireAuthority,
  decodeCheckpoint,
  encodeCheckpoint,
  type WireCheckpoint,
} from '../../ts/packages/core/src/protocol/authority.ts';
import {
  createWireSession,
  dehydrate,
  hydratable,
  type NackFrame,
} from '../../ts/packages/core/src/protocol/index.ts';
import { createWebSocketFrameAdapter } from '../../ts/packages/core/src/protocol/transports/index.ts';
import { createOptimisticLayer } from '../../ts/packages/core/src/tx/index.ts';

const EXAMPLE_DIR = path.dirname(fileURLToPath(import.meta.url));
const SERVER = path.join(EXAMPLE_DIR, 'server', 'Cargo.toml');
/** Has the pinned toolchain. */
const RUST_DIR = path.join(EXAMPLE_DIR, '..', '..', 'rust');

interface Order {
  id: string;
  price: number;
}
const byId = (a: Order, b: Order): number => (a.id < b.id ? -1 : Number(a.id > b.id));

/** Waits until `check` holds. Everything here is over in milliseconds unless something is wrong. */
async function until(check: () => boolean, what: string): Promise<void> {
  const start = performance.now();
  while (!check()) {
    if (performance.now() - start > 10_000) assert.fail(`timed out: ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
}

/** Starts the Rust process, which takes over from `checkpoint` if there is one. */
async function startServer(checkpoint?: string) {
  const child = spawn('cargo', ['run', '--quiet', '--manifest-path', SERVER, '--bin', 'authority'], {
    cwd: RUST_DIR,
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const ask = async (command: string, answer: string): Promise<string> => {
    child.stdin.write(`${command}\n`);
    const { value: line, done } = await lines.next();
    assert.ok(!done, `the server ended instead of answering ${command}`);
    assert.ok(line.startsWith(answer), `expected ${answer}, got ${line}`);
    return line.slice(answer.length);
  };
  return {
    port: Number(await ask(checkpoint ? `RESTORE:${checkpoint}` : 'START', 'LISTENING:')),
    ask,
    checkpoint: () => ask('CHECKPOINT', 'CHECKPOINT:'),
    async stop(): Promise<void> {
      child.stdin.end();
      const [code] = child.exitCode === null ? await once(child, 'exit') : [child.exitCode];
      assert.equal(code, 0, 'the server failed');
    },
  };
}

let server = await startServer();

/** What the WebSocket adapter needs of a socket, over TCP with one frame per line. */
class LineSocket extends EventTarget {
  readyState = 0;
  readonly #tcp: Socket;

  constructor(role: string, isLost: (line: string) => boolean) {
    super();
    this.#tcp = connect({ port: server.port, host: '127.0.0.1', noDelay: true });
    this.#tcp.write(`${role}\n`);
    this.#tcp.on('connect', () => {
      this.readyState = 1;
      this.dispatchEvent(new Event('open'));
    });
    createInterface({ input: this.#tcp }).on('line', (data) => {
      if (this.readyState !== 1) return;
      if (isLost(data)) this.#tcp.destroy();
      else this.dispatchEvent(new MessageEvent('message', { data }));
    });
    this.#tcp.on('error', () => {}).on('close', () => this.#end());
  }

  #end(): void {
    if (this.readyState === 3) return;
    this.readyState = 3;
    this.dispatchEvent(new Event('close'));
  }

  send(text: string): void {
    this.#tcp.write(`${text}\n`);
  }

  close(): void {
    this.#end();
    this.#tcp.destroy();
  }
}

function createClient(name: string, role: 'trader' | 'guest' = 'trader') {
  const scope = createScope();
  const orders = createTransactionalCollection<Order, string>({
    scope,
    getId: (order) => order.id,
    compare: byId,
  });
  let socket: LineSocket | undefined;
  let offline = false;
  let loses: 'nothing' | 'answer' | 'answer and stays away' = 'nothing';
  const refused: NackFrame[] = [];
  const client = {
    name,
    scope,
    orders,
    refused,
    balance: hydratable('balance', 0, { scope }),
    ticks: hydratable('ticks', 0, { scope }),
    note: hydratable<unknown>('note', '', { scope }),
    audit: hydratable<string | undefined>('audit', undefined, { scope }),
    /** Finished handshakes. */
    joined: 0,
    session: undefined as unknown as ReturnType<typeof createWireSession>,
    /** Breaks the connection. The adapter opens another one by itself, unless this is to last. */
    cut(lasting = false): void {
      offline = lasting;
      socket?.close();
    },
    back(): void {
      offline = false;
    },
    /** The next answer gets lost, and the connection with it. */
    loseAnswer(lasting = false): void {
      loses = lasting ? 'answer and stays away' : 'answer';
    },
    get isOffline(): boolean {
      return offline;
    },
    /** Asks the server for money. The layer shows the result until the server has answered. */
    withdraw(amount: number): Promise<unknown> {
      const layer = createOptimisticLayer(scope);
      layer.update(client.balance, (now) => now - amount);
      return client.session.sendOptimistic(layer, [{ key: 'withdraw', value: amount }]).ack;
    },
    order(order: Order, note?: string): Promise<unknown> {
      const layer = createOptimisticLayer(scope);
      orders.upsert(order, layer);
      if (note !== undefined) layer.update(client.note, () => note);
      return client.session.sendOptimistic(
        layer,
        note === undefined ? [] : [{ key: 'note', value: note }],
        { collections: { orders: [{ op: 'upsert', item: order }] } },
      ).ack;
    },
  };
  const adapter = createWebSocketFrameAdapter({
    url: name,
    initialDelayMs: 1,
    maxDelayMs: 20,
    open() {
      if (offline) throw new Error('offline');
      socket = new LineSocket(role, (line) => {
        const isAnswer = line.includes('"type":"ack"') || line.includes('"type":"nack"');
        if (loses === 'nothing' || !isAnswer) return false;
        offline ||= loses === 'answer and stays away';
        loses = 'nothing';
        return true;
      });
      return socket as unknown as WebSocket;
    },
    // Broken connections are the point here.
    onError() {},
  });
  client.session = createWireSession(scope, adapter, {
    role: 'client',
    peerId: name,
    collections: { orders },
    onRejected: (frame) => refused.push(frame),
    onReady: () => client.joined++,
  });
  return client;
}
type Client = ReturnType<typeof createClient>;

const alice = createClient('alice');
const bob = createClient('bob');
const guest = createClient('guest', 'guest');
const clients = [alice, bob, guest];

/** Waits until nothing is on its way anymore, and compares every client with the server. */
async function settle(): Promise<WireCheckpoint> {
  await until(
    () => clients.every((c) => c.session.state === 'ready' && c.session.unansweredCount === 0),
    'every transaction is answered',
  );
  const { seq } = decodeCheckpoint(await server.checkpoint());
  await until(
    () => clients.every((c) => c.session.lastAppliedSeq === seq),
    `every client has commit ${seq}`,
  );
  const now = decodeCheckpoint(await server.checkpoint());
  assert.equal(now.seq, seq);
  const rows = [...(now.collections.orders as readonly Order[])].toSorted(byId);
  for (const { name, scope, orders } of clients) {
    const { audit, withdraw: _, ...state } = now.state;
    const own = { ...dehydrate(scope) };
    if (name === 'guest') assert.equal(own.audit, undefined, 'a guest does not see everything');
    else assert.equal(own.audit, audit);
    delete own.audit;
    delete own.withdraw;
    assert.deepEqual(own, { ...state }, name);
    assert.deepEqual([...orders], rows, name);
  }
  return now;
}

const codeOf = (result: Promise<unknown>): Promise<unknown> =>
  result.then(
    () => 'committed',
    (error: { code?: string }) => error.code,
  );

async function testTransactions(): Promise<void> {
  await settle();
  assert.equal(alice.balance.get(), 1000);
  assert.equal(alice.audit.get(), 'secret');

  // Keys and rows in one transaction, for everyone.
  await alice.order({ id: 'a1', price: 120 }, 'first order');
  await until(() => guest.note.get() === 'first order', 'the guest sees the order');
  assert.deepEqual(guest.orders.get('a1'), { id: 'a1', price: 120 });

  // The server says no, and nothing of the transaction stays.
  assert.equal(await codeOf(alice.order({ id: 'a2', price: 0 }, 'for free')), 'CONFLICT');
  assert.equal(alice.orders.get('a2'), undefined);
  assert.equal(alice.note.get(), 'first order');

  // Rust has types, and a guest has fewer rights.
  bob.note.set(42);
  bob.orders.upsert({ id: 'b1', price: 'cheap' as unknown as number });
  const layer = createOptimisticLayer(guest.scope);
  layer.update(guest.audit, () => 'nothing to see here');
  const patches = [{ key: 'audit', value: 'nothing to see here' }];
  assert.equal(await codeOf(guest.session.sendOptimistic(layer, patches).ack), 'UNAUTHORIZED');
  await settle();
  assert.deepEqual(
    bob.refused.splice(0).map((frame) => [frame.code, frame.reason]),
    [
      ['INVALID_VALUE', "invalid value for 'note'"],
      ['INVALID_VALUE', "invalid value for 'orders'"],
    ],
  );
  assert.equal(bob.note.get(), 'first order');
  assert.equal(alice.audit.get(), 'secret');
}

async function testLosses(): Promise<void> {
  // Both start from 1000.
  await Promise.all([alice.withdraw(150), bob.withdraw(100)]);
  await settle();
  assert.equal(alice.balance.get(), 750);

  // The server has committed it, but the answer gets lost. Bob asks again, and pays once.
  const before = bob.joined;
  bob.loseAnswer();
  await bob.withdraw(50);
  assert.equal(bob.joined, before + 1);
  await settle();
  assert.equal(bob.balance.get(), 700);

  // Without a connection, work goes on. More than a transport would queue, and in order.
  alice.cut(true);
  await until(() => alice.session.unansweredCount === 0, 'nothing is left');
  for (let i = 1; i <= 300; i++) alice.note.set(`offline ${i}`);
  const paid = alice.withdraw(10);
  assert.equal(alice.balance.get(), 690);
  bob.note.set('meanwhile');
  await until(() => guest.note.get() === 'meanwhile', 'the others go on');
  alice.back();
  await paid;
  await settle();
  assert.equal(bob.note.get(), 'offline 300');
  assert.equal(bob.balance.get(), 690);
}

/** Decisions take their time. One client cannot make the server keep any number of transactions. */
async function testLimit(): Promise<void> {
  await server.ask('PAUSE', 'PAUSED');
  const results = Array.from({ length: 11 }, () => codeOf(alice.withdraw(1)));
  await until(() => alice.session.unansweredCount === 8, 'three are refused at once');
  // Others have a limit of their own, and coming back does not change what counts.
  const other = codeOf(bob.withdraw(1));
  const before = alice.joined;
  alice.cut();
  await until(() => alice.joined > before, 'alice is back');
  results.push(codeOf(alice.withdraw(1)));
  await until(() => alice.session.unansweredCount === 8, 'one more is refused');
  assert.equal(await server.ask('DECIDE', 'DECIDING:'), '9');
  const codes = await Promise.all(results);
  assert.deepEqual(codes, [
    ...Array<string>(8).fill('committed'),
    ...Array<string>(4).fill('RATE_LIMITED'),
  ]);
  assert.equal(await other, 'committed');
  await settle();
  assert.equal(alice.balance.get(), 681);
  assert.equal(await codeOf(alice.withdraw(1)), 'committed', 'there is room again');
}

/** Threads of the server and all clients write at once, while connections break at any moment. */
async function testChaos(): Promise<void> {
  const { state } = await settle();
  let withdrawn = 0;
  let running = true;
  const results: Promise<unknown>[] = [];
  const work = async (client: Client): Promise<void> => {
    for (let i = 0; i < 120 || running; i++) {
      const choice = Math.random() * 10;
      if (choice < 2) client.cut();
      else if (choice < 3) client.loseAnswer();
      else if (choice < 5) {
        results.push(
          codeOf(client.withdraw(1)).then((code) => {
            if (code === 'committed') withdrawn++;
            else assert.equal(code, 'RATE_LIMITED');
          }),
        );
      } else if (choice < 7) client.note.set(`${client.name} ${i}`);
      else if (choice < 8) client.orders.delete(`srv-${i % 3}-${i % 5}`);
      else {
        batch(() => {
          client.orders.upsert({ id: `${client.name}-${i % 7}`, price: 1 + i });
          client.note.set(`${client.name} bought ${i}`);
        }, client.scope);
      }
      await new Promise((resolve) => setTimeout(resolve, Math.random() * 3));
    }
  };
  const all = Promise.all(clients.map(work));
  for (let i = 0; i < 5; i++) await server.ask('WORK:100', 'WORKED');
  running = false;
  await all;
  const after = await settle();
  await Promise.all(results);
  assert.equal(after.state.ticks, Number(state.ticks) + 1500, 'no commit of the server is lost');
  assert.equal(after.state.balance, Number(state.balance) - withdrawn, 'everything is paid once');
  assert.ok(withdrawn > 0);
}

/** Another process takes over, by way of an authority in TypeScript. Clients only see a reconnect. */
async function testRestart(): Promise<void> {
  const before = await settle();
  // It is committed, but Alice does not learn that until the next process tells her.
  alice.loseAnswer(true);
  const paid = codeOf(alice.withdraw(5));
  await until(() => alice.isOffline, 'the answer is lost');
  bob.cut(true);
  guest.cut(true);
  bob.note.set('written while the server is away');
  let checkpoint = await server.checkpoint();
  await server.stop();

  const scope = createScope();
  const ticks = hydratable('ticks', 0, { scope });
  const rows = createTransactionalCollection<Order, string>({
    scope,
    getId: (order) => order.id,
    compare: byId,
  });
  const between = createWireAuthority(scope, {
    restore: decodeCheckpoint(checkpoint),
    collections: { orders: rows },
  });
  const same = decodeCheckpoint(encodeCheckpoint(between.checkpoint()));
  const from = decodeCheckpoint(checkpoint);
  assert.deepEqual({ ...same.state }, { ...from.state });
  assert.deepEqual(same.collections, from.collections);
  assert.deepEqual(
    same.decisions.map((decision) => decision.txId),
    from.decisions.map((decision) => decision.txId),
  );
  ticks.set((now) => now + 1);
  checkpoint = encodeCheckpoint(between.checkpoint());
  disposeScope(scope);

  server = await startServer(checkpoint);
  for (const client of clients) client.back();
  assert.equal(await paid, 'committed');
  const after = await settle();
  assert.notEqual(after.logId, before.logId);
  assert.equal(after.state.balance, Number(before.state.balance) - 5, 'paid once');
  assert.equal(after.state.ticks, Number(before.state.ticks) + 1);
  assert.equal(guest.note.get(), 'written while the server is away');
}

await testTransactions();
await testLosses();
await testLimit();
await testChaos();
await testRestart();
for (const { session, scope } of clients) {
  session.dispose();
  disposeScope(scope);
}
await server.stop();
console.log(
  'examples/rust-ts-sync/authority passed: TypeScript clients <-> Rust SyncWireAuthority over TCP (rows, rights, types, lost answers, limits, concurrent writers, restart by way of TypeScript).',
);
