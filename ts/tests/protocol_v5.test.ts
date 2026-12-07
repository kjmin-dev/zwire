import assert from 'node:assert/strict';
import { createScope, disposeScope } from '../packages/core/src/index.ts';
import {
  ReplayLog,
  WIRE_PROTOCOL_VERSION,
  WireNackError,
  createWireSession,
  decodeFrame,
  decodeWireMessage,
  encodeFrame,
  hydratable,
  negotiateCapabilities,
  type ErrorFrame,
  type WireFrame,
  type WireFrameAdapter,
} from '../packages/core/src/protocol/index.ts';
import { createWebSocketFrameAdapter } from '../packages/core/src/protocol/transports/index.ts';
import { createOptimisticLayer } from '../packages/core/src/tx/index.ts';

function createMemoryFramePair(): {
  clientAdapter: WireFrameAdapter;
  serverAdapter: WireFrameAdapter;
  clientSent: WireFrame[];
  serverSent: WireFrame[];
  deliverToClient: (frame: WireFrame) => void;
  deliverToServer: (frame: WireFrame) => void;
} {
  let clientCb: ((frame: WireFrame) => void) | undefined;
  let serverCb: ((frame: WireFrame) => void) | undefined;
  const clientSent: WireFrame[] = [];
  const serverSent: WireFrame[] = [];

  const clientAdapter: WireFrameAdapter = {
    send(frame) {
      const roundTripped = decodeFrame(encodeFrame(frame));
      clientSent.push(roundTripped);
      serverCb?.(roundTripped);
    },
    subscribe(onFrame) {
      clientCb = onFrame;
      return () => {
        clientCb = undefined;
      };
    },
  };

  const serverAdapter: WireFrameAdapter = {
    send(frame) {
      const roundTripped = decodeFrame(encodeFrame(frame));
      serverSent.push(roundTripped);
      clientCb?.(roundTripped);
    },
    subscribe(onFrame) {
      serverCb = onFrame;
      return () => {
        serverCb = undefined;
      };
    },
  };

  return {
    clientAdapter,
    serverAdapter,
    clientSent,
    serverSent,
    deliverToClient(frame) {
      clientCb?.(decodeFrame(encodeFrame(frame)));
    },
    deliverToServer(frame) {
      serverCb?.(decodeFrame(encodeFrame(frame)));
    },
  };
}

export async function test28WireProtocolV5(): Promise<void> {
  // 1. Frame codec, v4/v5 auto-detection, capability negotiation
  assert.strictEqual(WIRE_PROTOCOL_VERSION, 5);
  assert.deepStrictEqual(
    negotiateCapabilities(['resume', 'ack', 'custom-a'], ['heartbeat', 'ack', 'resume']),
    ['ack', 'resume'],
  );

  const v4Msg = decodeWireMessage('[{"key":"a","origin":"remote","txId":"t1","value":1}]');
  assert.strictEqual(v4Msg.version, 4);
  assert.strictEqual(v4Msg.patches.length, 1);

  const v5Msg = decodeWireMessage(
    encodeFrame({ v: 5, type: 'ping', ts: 123, seq: 9007199254740992n }),
  );
  assert.strictEqual(v5Msg.version, 5);
  assert.strictEqual(v5Msg.frame.type, 'ping');
  if (v5Msg.frame.type === 'ping') {
    assert.strictEqual(v5Msg.frame.seq, 9007199254740992n);
  }

  // 2. Client <-> Server hello/welcome capability negotiation + sequenced patch + gap/resume + snapshot fallback
  {
    const serverScope = createScope();
    const clientScope = createScope();
    const srvCount = hydratable('count', 1, { scope: serverScope });
    const cliCount = hydratable('count', 0, { scope: clientScope });

    const replayLog = new ReplayLog(3);
    const pair = createMemoryFramePair();
    const gaps: [number, number][] = [];
    const errors: ErrorFrame[] = [];

    const server = createWireSession(serverScope, pair.serverAdapter, {
      role: 'server',
      peerId: 'srv_1',
      capabilities: ['ack', 'heartbeat', 'resume'],
      replayLog,
    });
    const client = createWireSession(clientScope, pair.clientAdapter, {
      role: 'client',
      peerId: 'cli_1',
      capabilities: ['resume', 'ack', 'fields'],
      onGap: (expected, received) => gaps.push([expected, received]),
      onProtocolError: (frame) => errors.push(frame),
    });

    assert.strictEqual(client.state, 'ready');
    assert.strictEqual(server.state, 'ready');
    assert.deepStrictEqual(client.negotiatedCapabilities, ['ack', 'resume']);
    assert.deepStrictEqual(server.negotiatedCapabilities, ['ack', 'resume']);

    // Sequenced server writes flow to client
    srvCount.set(10);
    assert.strictEqual(cliCount.get(), 10);
    assert.strictEqual(client.lastAppliedSeq, 1);

    // Duplicate seq is ignored idempotently
    pair.deliverToClient({
      v: 5,
      type: 'patch',
      seq: 1,
      txId: 'dup_1',
      patches: [{ key: 'count', value: 999, origin: 'remote', txId: 'dup_1' }],
    });
    assert.strictEqual(cliCount.get(), 10);

    // Simulate gap: append seq=2 and seq=3 to server replayLog, deliver seq=3 directly out of order
    const f2 = replayLog.append('srv_1:gap2', [
      { key: 'count', value: 20, origin: 'local', txId: 'srv_1:gap2' },
    ]);
    const f3 = replayLog.append('srv_1:gap3', [
      { key: 'count', value: 30, origin: 'local', txId: 'srv_1:gap3' },
    ]);
    assert.strictEqual(f2.seq, 2);
    assert.strictEqual(f3.seq, 3);

    // Delivering seq=3 while client is at seq=1 triggers gap detection -> resume(afterSeq=1) -> server replays seq=2,3 -> client drains contiguously
    pair.deliverToClient(f3);
    assert.deepStrictEqual(gaps, [[2, 3]]);
    assert.strictEqual(cliCount.get(), 30);
    assert.strictEqual(client.lastAppliedSeq, 3);
    assert.strictEqual(client.state, 'ready');

    // Evict replayLog past client's afterSeq -> resume falls back to snapshot
    srvCount.set(40); // seq 4
    replayLog.append('srv_1:evict5', [
      { key: 'count', value: 50, origin: 'local', txId: 'srv_1:evict5' },
    ]);
    replayLog.append('srv_1:evict6', [
      { key: 'count', value: 60, origin: 'local', txId: 'srv_1:evict6' },
    ]);
    replayLog.append('srv_1:evict7', [
      { key: 'count', value: 70, origin: 'local', txId: 'srv_1:evict7' },
    ]);
    client.resume(1);
    assert.strictEqual(client.lastAppliedSeq, 7);
    assert.strictEqual(cliCount.get(), 40); // dehydrated server committed state

    // Heartbeat ping -> auto pong + RTT measurement
    client.ping();
    assert.ok(client.lastRttMs !== undefined && client.lastRttMs >= 0);

    // Structured error frame routing
    server.sendError('RATE_LIMITED', 'slow down', { recoverable: true, seq: 7 });
    assert.strictEqual(errors.length, 1);
    assert.strictEqual(errors[0]!.code, 'RATE_LIMITED');
    assert.strictEqual(errors[0]!.recoverable, true);

    client.dispose();
    server.dispose();
    disposeScope(clientScope);
    disposeScope(serverScope);
  }

  // 3. ACK/NACK linked to OptimisticLayer settle & revert
  {
    const clientScope = createScope();
    const balance = hydratable('balance', 1000, { scope: clientScope });
    const sent: WireFrame[] = [];
    let deliver!: (frame: WireFrame) => void;

    const client = createWireSession(
      clientScope,
      {
        send(frame) {
          sent.push(frame);
        },
        subscribe(onFrame) {
          deliver = onFrame;
          return () => {};
        },
      },
      { role: 'client', peerId: 'cli_opt', autoHandshake: false },
    );

    // Case A: ACK with authoritative server patches settles layer atomically
    const hold1 = createOptimisticLayer(clientScope);
    hold1.update(balance, (b) => b - 150);
    assert.strictEqual(balance.get(), 850);

    const { txId: tx1, ack: ack1 } = client.sendOptimistic(hold1, [{ key: 'balance', value: 850 }]);
    assert.strictEqual(sent.at(-1)?.type, 'patch');

    deliver({
      v: 5,
      type: 'ack',
      txId: tx1,
      seq: 1,
      patches: [{ key: 'balance', value: 845, origin: 'remote', txId: 'srv_settle_1' }],
    });
    const ackFrame = await ack1;
    assert.strictEqual(ackFrame.txId, tx1);
    assert.strictEqual(hold1.active, false);
    assert.strictEqual(balance.get(), 845);

    // Case B: NACK reverts active optimistic layer and rejects with WireNackError
    const hold2 = createOptimisticLayer(clientScope);
    hold2.update(balance, (b) => b - 500);
    assert.strictEqual(balance.get(), 345);

    const { txId: tx2, ack: ack2 } = client.sendOptimistic(hold2, [{ key: 'balance', value: 345 }]);
    deliver({
      v: 5,
      type: 'nack',
      txId: tx2,
      code: 'CONFLICT',
      reason: 'insufficient funds',
      retryable: false,
    });
    await assert.rejects(ack2, (err: unknown) => {
      assert.ok(err instanceof WireNackError);
      assert.strictEqual(err.code, 'CONFLICT');
      assert.strictEqual(err.txId, tx2);
      assert.strictEqual(err.reason, 'insufficient funds');
      return true;
    });
    assert.strictEqual(hold2.active, false);
    assert.strictEqual(balance.get(), 845);

    client.dispose();
    disposeScope(clientScope);
  }

  // 4. WebSocketFrameAdapter send/receive + reconnect callback
  {
    const sentTexts: string[] = [];
    const receivedFrames: WireFrame[] = [];
    let reconnects = 0;
    const listeners = new Map<string, Set<(e: any) => void>>();
    const mockWs = {
      readyState: 0,
      addEventListener(type: string, fn: (e: any) => void) {
        let set = listeners.get(type);
        if (!set) listeners.set(type, (set = new Set()));
        set.add(fn);
      },
      send(text: string) {
        sentTexts.push(text);
      },
      close() {
        this.readyState = 3;
      },
    };
    const emit = (type: string, ev: any = {}): void => {
      for (const fn of listeners.get(type) ?? []) fn(ev);
    };

    const adapter = createWebSocketFrameAdapter({
      url: 'ws://localhost:9999',
      initialDelayMs: 0,
      maxDelayMs: 0,
      open: () => {
        listeners.clear();
        mockWs.readyState = 0;
        return mockWs as unknown as WebSocket;
      },
      onReconnect: () => {
        reconnects++;
      },
    });

    const unsub = adapter.subscribe((frame) => receivedFrames.push(frame));
    const sendPromise = adapter.send({ v: 5, type: 'ping', ts: 42 });
    mockWs.readyState = 1;
    emit('open');
    await sendPromise;
    assert.strictEqual(sentTexts.length, 1);
    assert.strictEqual(decodeFrame(sentTexts[0]!).type, 'ping');

    emit('message', { data: encodeFrame({ v: 5, type: 'pong', ts: 42 }) });
    assert.strictEqual(receivedFrames.length, 1);
    assert.strictEqual(receivedFrames[0]!.type, 'pong');

    // Trigger close -> reconnect -> open
    emit('close');
    await new Promise((r) => setTimeout(r, 10));
    mockWs.readyState = 1;
    emit('open');
    assert.strictEqual(reconnects, 1);

    unsub();
  }
}
