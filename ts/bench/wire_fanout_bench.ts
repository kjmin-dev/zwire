/**
 * Cost of one server commit by number of clients: `createWireAuthority` against one server session
 * per client on a shared `ReplayLog`. Run with `node ./bench/wire_fanout_bench.ts` from `ts/`.
 *
 * Reports CPU time of the process, the best of several rounds, so that other load on the machine
 * matters less. Transports encode every frame and drop the text.
 */
import { createScope } from '../packages/core/src/index.ts';
import { createWireAuthority } from '../packages/core/src/protocol/authority.ts';
import {
  createWireSession,
  encodeFrame,
  hydratable,
  ReplayLog,
  type WireFrame,
  type WireFrameAdapter,
} from '../packages/core/src/protocol/index.ts';

const ROUNDS = 9;
const HELLO: WireFrame = {
  v: 5,
  type: 'hello',
  peerId: 'client',
  capabilities: ['ack', 'collections', 'fields', 'heartbeat', 'resume', 'retry', 'tombstone'],
};

function createServer(kind: 'sessions' | 'authority', clients: number) {
  const scope = createScope();
  const row = hydratable('row', { id: 0, v: 0, name: 'row' }, { scope });
  const log = new ReplayLog(1024);
  const authority = kind === 'authority' ? createWireAuthority(scope) : undefined;
  const server = { row, frames: 0, bytes: 0, entries: () => Number((authority ?? log).headSeq) };
  const listeners: ((frame: WireFrame) => void)[] = [];
  for (let i = 0; i < clients; i++) {
    const adapter: WireFrameAdapter = {
      send(frame) {
        server.frames++;
        server.bytes += encodeFrame(frame).length;
      },
      subscribe(listener) {
        listeners.push(listener);
        return () => {};
      },
    };
    if (authority) authority.connect(adapter);
    else createWireSession(scope, adapter, { role: 'server', replayLog: log, sessionId: '1' });
  }
  for (const listener of listeners) listener(HELLO);
  server.frames = 0;
  return server;
}

const cpuMicros = (): number => {
  const { user, system } = process.cpuUsage();
  return user + system;
};

console.log('| Clients | Server | Log entries per commit | Frames per commit | CPU per commit |');
console.log('| ---: | :--- | ---: | ---: | ---: |');
for (const clients of [1, 50, 1000]) {
  const commits = clients === 1000 ? 30 : 2000;
  for (const kind of ['sessions', 'authority'] as const) {
    let best = Infinity;
    let server!: ReturnType<typeof createServer>;
    for (let round = 0; round < ROUNDS; round++) {
      server = createServer(kind, clients);
      const start = cpuMicros();
      for (let v = 1; v <= commits; v++) server.row.set({ id: 0, v, name: 'row' });
      best = Math.min(best, (cpuMicros() - start) / commits);
    }
    const label = kind === 'authority' ? '`createWireAuthority`' : 'session per client';
    const perCommit = (n: number): string => (n / commits).toLocaleString('en-US');
    console.log(
      `| ${clients.toLocaleString('en-US')} | ${label} | ${perCommit(server.entries())} | ` +
        `${perCommit(server.frames)} | ${best.toFixed(best < 100 ? 2 : 0)} µs |`,
    );
  }
}
