import assert from 'node:assert/strict';
import { createScope, disposeScope } from '../packages/core/src/index.ts';
import { createQueryCollection } from '../packages/core/src/collections/index.ts';
import {
  ReplayLog,
  createWireSession,
  decodeFrame,
  dehydrate,
  encodeFrame,
  hydratable,
  type WireFrame,
} from '../packages/core/src/protocol/index.ts';
import { createWebSocketFrameAdapter } from '../packages/core/src/protocol/transports/index.ts';
import { createOptimisticLayer } from '../packages/core/src/tx/index.ts';

function xorshift32(seed: number): () => number {
  let x = seed >>> 0;
  return () => {
    x ^= x << 13;
    x ^= x >>> 17;
    x ^= x << 5;
    return (x >>> 0) / 0x1_0000_0000;
  };
}

class FakeWebSocket extends EventTarget {
  readyState = 0; // CONNECTING
  readonly sent: string[] = [];
  private readonly onClientSend: (text: string) => void;
  private readonly onClientClose: () => void;

  constructor(onSend: (text: string) => void, onClose: () => void) {
    super();
    this.onClientSend = onSend;
    this.onClientClose = onClose;
  }

  open(): void {
    if (this.readyState !== 0) return;
    this.readyState = 1;
    this.dispatchEvent(new Event('open'));
  }

  send(data: string): void {
    if (this.readyState !== 1) throw new Error('WebSocket is not open');
    this.sent.push(data);
    this.onClientSend(data);
  }

  receive(data: string): void {
    if (this.readyState !== 1) return;
    this.dispatchEvent(new MessageEvent('message', { data }));
  }

  dropConnection(): void {
    if (this.readyState === 3) return;
    this.readyState = 3;
    this.dispatchEvent(new Event('close'));
  }

  close(): void {
    if (this.readyState === 3) return;
    this.readyState = 3;
    this.onClientClose();
  }
}

interface FaultPolicy {
  dropProb: number;
  dupProb: number;
  reorderProb: number;
}

function createChaosBroker(seed: number) {
  const rand = xorshift32(seed);
  let activeSocket: FakeWebSocket | undefined;
  let serverListener: ((frame: WireFrame) => void) | undefined;
  const heldToClient: string[] = [];
  const policy: FaultPolicy = { dropProb: 0, dupProb: 0, reorderProb: 0 };
  let socketsOpened = 0;

  const deliverTextToClient = (text: string): void => {
    const ws = activeSocket;
    if (!ws || ws.readyState !== 1) return;
    ws.receive(text);
  };

  const serverAdapter = {
    send(frame: WireFrame): void {
      const text = encodeFrame(frame);
      // Only inject faults on patch frames; control frames (welcome/snapshot/ack/nack/pong) can
      // optionally be tested separately without stalling initial handshake.
      const isPatch = frame.type === 'patch';
      if (isPatch && rand() < policy.dropProb) {
        return; // dropped on the wire
      }
      if (isPatch && rand() < policy.reorderProb) {
        heldToClient.push(text);
        return;
      }
      deliverTextToClient(text);
      if (isPatch && rand() < policy.dupProb) {
        deliverTextToClient(text); // duplicate delivery
      }
      if (heldToClient.length > 0 && rand() < 0.5) {
        const idx = Math.floor(rand() * heldToClient.length);
        const [delayed] = heldToClient.splice(idx, 1);
        if (delayed !== undefined) deliverTextToClient(delayed);
      }
    },
    subscribe(onFrame: (frame: WireFrame) => void): () => void {
      serverListener = onFrame;
      return () => {
        if (serverListener === onFrame) serverListener = undefined;
      };
    },
  };

  const openSocket = (): WebSocket => {
    socketsOpened++;
    const ws = new FakeWebSocket(
      (text) => {
        serverListener?.(decodeFrame(text));
      },
      () => {
        if (activeSocket === ws) activeSocket = undefined;
      },
    );
    activeSocket = ws;
    queueMicrotask(() => ws.open());
    return ws as unknown as WebSocket;
  };

  return {
    serverAdapter,
    openSocket,
    policy,
    get socketsOpened() {
      return socketsOpened;
    },
    get activeSocket() {
      return activeSocket;
    },
    flushHeld(): void {
      while (heldToClient.length > 0) {
        const text = heldToClient.shift();
        if (text !== undefined) deliverTextToClient(text);
      }
    },
    dropSocket(): void {
      activeSocket?.dropConnection();
    },
    injectRawToClient(text: string): void {
      activeSocket?.receive(text);
    },
  };
}

/** Waits for a state instead of a time, which is too short where timers are coarse (Windows). */
async function until(reached: () => boolean, what: string): Promise<void> {
  const deadline = performance.now() + 5_000;
  while (!reached()) {
    assert.ok(performance.now() < deadline, `timed out waiting for ${what}`);
    await tick(1);
  }
}

async function tick(ms = 5): Promise<void> {
  await new Promise((r) => setTimeout(r, ms));
}

export async function test29WsFaultInjectionChaos(): Promise<void> {
  // 1. Drop + reorder + duplicate frames over state & collection mutations -> exact convergence
  {
    const srvScope = createScope();
    const cliScope = createScope();
    const srvCount = hydratable('count', 0, { scope: srvScope });
    const srvLabel = hydratable('label', 'init', { scope: srvScope });
    const cliCount = hydratable('count', 0, { scope: cliScope });
    const cliLabel = hydratable('label', '', { scope: cliScope });

    interface Row {
      id: number;
      score: number;
    }
    const srvRows = createQueryCollection<Row, number>({
      scope: srvScope,
      getId: (r) => r.id,
      compare: (a, b) => b.score - a.score || a.id - b.id,
    });
    const cliRows = createQueryCollection<Row, number>({
      scope: cliScope,
      getId: (r) => r.id,
      compare: (a, b) => b.score - a.score || a.id - b.id,
    });

    const broker = createChaosBroker(0xdeadbeef);
    let cliSession!: ReturnType<typeof createWireSession>;
    const wsAdapter = createWebSocketFrameAdapter({
      url: 'ws://chaos.test/sync',
      initialDelayMs: 2,
      maxDelayMs: 10,
      open: broker.openSocket,
      onReconnect: () => {
        cliSession.resume();
      },
    });

    const replayLog = new ReplayLog(512);
    const srvSession = createWireSession(srvScope, broker.serverAdapter, {
      role: 'server',
      peerId: 'srv',
      replayLog,
      collections: { rows: srvRows },
    });
    cliSession = createWireSession(cliScope, wsAdapter, {
      role: 'client',
      peerId: 'cli',
      collections: { rows: cliRows },
    });

    await tick(10);
    assert.strictEqual(cliSession.state, 'ready');

    // Enable chaotic network: 25% drop, 25% reorder, 25% duplicate
    broker.policy.dropProb = 0.25;
    broker.policy.reorderProb = 0.25;
    broker.policy.dupProb = 0.25;

    for (let i = 1; i <= 60; i++) {
      srvCount.set(i);
      if (i % 3 === 0) srvLabel.set(`step-${i}`);
      if (i % 5 === 0) {
        srvRows.delete((i / 5) % 8);
      } else {
        srvRows.upsert({ id: i % 8, score: i * 10 });
      }
    }

    // Clear faults, drain held out-of-order frames, trigger final resume
    broker.policy.dropProb = 0;
    broker.policy.reorderProb = 0;
    broker.policy.dupProb = 0;
    broker.flushHeld();
    cliSession.resume();
    await tick(15);

    assert.strictEqual(cliCount.get(), 60);
    assert.strictEqual(cliLabel.get(), 'step-60');
    assert.deepStrictEqual(dehydrate(cliScope), dehydrate(srvScope));
    assert.deepStrictEqual(cliRows.range(0, 100).get(), srvRows.range(0, 100).get());

    cliSession.dispose();
    srvSession.dispose();
    disposeScope(cliScope);
    disposeScope(srvScope);
  }

  // 2. ReplayLog eviction overflow -> automatic snapshot fallback recovery
  {
    const srvScope = createScope();
    const cliScope = createScope();
    const srvVal = hydratable('val', 0, { scope: srvScope });
    const cliVal = hydratable('val', 0, { scope: cliScope });

    const broker = createChaosBroker(0x12345678);
    let cliSession!: ReturnType<typeof createWireSession>;
    const wsAdapter = createWebSocketFrameAdapter({
      url: 'ws://chaos.test/evict',
      initialDelayMs: 2,
      maxDelayMs: 10,
      open: broker.openSocket,
      onReconnect: () => cliSession.resume(),
    });
    const evictReplay = new ReplayLog(5); // tiny window to force eviction
    const srvSession = createWireSession(srvScope, broker.serverAdapter, {
      role: 'server',
      peerId: 'srv',
      replayLog: evictReplay,
    });
    cliSession = createWireSession(cliScope, wsAdapter, {
      role: 'client',
      peerId: 'cli',
    });

    await tick(10);
    // Drop everything while server advances 20 commits (evicting ReplayLog)
    broker.policy.dropProb = 1;
    for (let i = 1; i <= 20; i++) srvVal.set(i);
    assert.strictEqual(cliVal.get(), 0);

    // Restore network and request resume -> server falls back to snapshot
    broker.policy.dropProb = 0;
    cliSession.resume();
    await tick(15);

    assert.strictEqual(cliVal.get(), 20);
    assert.strictEqual(cliSession.lastAppliedSeq, evictReplay.headSeq);

    cliSession.dispose();
    srvSession.dispose();
    disposeScope(cliScope);
    disposeScope(srvScope);
  }

  // 3. Disconnect/reconnect storm + delayed ACK/NACK optimistic layers + malformed JSON + heartbeat
  {
    const srvScope = createScope();
    const cliScope = createScope();
    const srvBal = hydratable('balance', 1000, { scope: srvScope });
    const cliBal = hydratable('balance', 1000, { scope: cliScope });

    const broker = createChaosBroker(0xabcdef01);
    const transportErrors: unknown[] = [];
    let cliSession!: ReturnType<typeof createWireSession>;
    const wsAdapter = createWebSocketFrameAdapter({
      url: 'ws://chaos.test/storm',
      initialDelayMs: 2,
      maxDelayMs: 8,
      open: broker.openSocket,
      onReconnect: () => cliSession.resume(),
      onError: (err) => transportErrors.push(err),
    });

    const srvSession = createWireSession(srvScope, broker.serverAdapter, {
      role: 'server',
      peerId: 'srv',
      replayLog: new ReplayLog(128),
    });
    let heartbeatTimeouts = 0;
    cliSession = createWireSession(cliScope, wsAdapter, {
      role: 'client',
      peerId: 'cli',
      heartbeatMs: 15,
      heartbeatTimeoutMs: 150,
      onHeartbeatTimeout: () => {
        heartbeatTimeouts++;
      },
    });

    await tick(10);
    // Malformed JSON frame should report via onError without breaking session
    broker.injectRawToClient('{not valid json');
    assert.strictEqual(transportErrors.length, 1);

    // Force 3 disconnect/reconnect cycles while server mutates
    for (let r = 1; r <= 3; r++) {
      broker.dropSocket();
      srvBal.set(1000 + r * 100);
      await until(
        () => broker.socketsOpened > r && cliBal.get() === 1000 + r * 100,
        `reconnect ${r} and its recovery`,
      );
    }
    assert.strictEqual(cliBal.get(), 1300);

    // Concurrent optimistic layers settled via ACK and reverted via NACK
    const l1 = createOptimisticLayer(cliScope);
    l1.update(cliBal, (b) => b - 50);
    const l2 = createOptimisticLayer(cliScope);
    l2.update(cliBal, (b) => b - 25);
    assert.strictEqual(cliBal.get(), 1225);

    const p1 = cliSession.sendOptimistic(l1, [{ key: 'balance', value: 1250 }]);
    const p2 = cliSession.sendOptimistic(l2, [{ key: 'balance', value: 1225 }]);

    // NACK l2 first (out-of-order), then ACK l1 with authoritative server value
    srvSession.nack(p2.txId, 'CONFLICT', { reason: 'stale' });
    await assert.rejects(() => p2.ack, /stale/);
    assert.strictEqual(l2.active, false);
    assert.strictEqual(l1.active, true);
    assert.strictEqual(cliBal.get(), 1250);

    srvSession.ack(p1.txId, {
      patches: [{ key: 'balance', value: 1240, origin: 'remote', txId: 'srv_auth_1' }],
    });
    await p1.ack;
    assert.strictEqual(l1.active, false);
    assert.strictEqual(cliBal.get(), 1240);

    // Heartbeat ping/pong succeeds while connected, and triggers onHeartbeatTimeout when stalled
    cliSession.ping();
    await tick(10);
    assert.strictEqual(heartbeatTimeouts, 0);
    // Drop server responsiveness by severing socket without reopening (override drop)
    broker.policy.dropProb = 1;
    // Also swallow pong by detaching server session while client keeps pinging
    srvSession.dispose();
    await until(
      () => heartbeatTimeouts >= 1,
      'the heartbeat timeout when the peer stops answering',
    );

    cliSession.dispose();
    disposeScope(cliScope);
    disposeScope(srvScope);
  }
}
