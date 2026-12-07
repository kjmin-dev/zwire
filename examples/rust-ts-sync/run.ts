import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';

import {
  computed,
  createScope,
  disposeScope,
  type ReactiveScope,
} from '../../ts/packages/core/src/index.ts';
import {
  createSyncBridge,
  hydratable,
  hydrate,
  type HydratedState,
  type StatePatch,
} from '../../ts/packages/core/src/protocol/index.ts';
import { createOptimisticLayer } from '../../ts/packages/core/src/tx/index.ts';

const EXAMPLE_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(EXAMPLE_DIR, '..', '..');
const RUST_DIR = path.join(REPO_ROOT, 'rust');
const SERVER_MANIFEST = path.join(EXAMPLE_DIR, 'server', 'Cargo.toml');

async function main(): Promise<void> {
  const child = spawn('cargo', ['run', '--quiet', '--manifest-path', SERVER_MANIFEST], {
    cwd: RUST_DIR,
    stdio: ['pipe', 'pipe', 'inherit'],
  });

  const lines = readline.createInterface({ input: child.stdout });
  const lineQueue: string[] = [];
  let closed = false;
  let waiting: { resolve: (line: string) => void; reject: (err: Error) => void } | undefined;

  lines.on('line', (line) => {
    if (waiting !== undefined) {
      const pending = waiting;
      waiting = undefined;
      pending.resolve(line);
    } else {
      lineQueue.push(line);
    }
  });

  lines.on('close', () => {
    closed = true;
    if (waiting !== undefined) {
      const pending = waiting;
      waiting = undefined;
      pending.reject(new Error('Rust server closed stdout unexpectedly'));
    }
  });

  const nextLine = (): Promise<string> => {
    const queued = lineQueue.shift();
    if (queued !== undefined) return Promise.resolve(queued);
    if (closed) return Promise.reject(new Error('Rust server closed stdout unexpectedly'));
    return new Promise((resolve, reject) => {
      waiting = { resolve, reject };
    });
  };

  let clientScope: ReactiveScope | undefined;
  try {
    // 1. Receive dehydrated snapshot from Rust and hydrate client scope OUT OF ORDER
    const hydrateLine = await nextLine();
    assert.ok(hydrateLine.startsWith('HYDRATE:'), `Expected HYDRATE line, got: ${hydrateLine}`);
    const payload = JSON.parse(hydrateLine.slice('HYDRATE:'.length)) as HydratedState;

    clientScope = createScope();
    hydrate(clientScope, payload);

    // Lazily register signals AFTER hydrate() — each consumes its buffered server value
    const balance = hydratable<number>('balance', 0, { scope: clientScope });
    const sequence = hydratable<string>('sequence', '0', { scope: clientScope });
    const topBid = hydratable<number>('top_bid', 0, { scope: clientScope });
    const note = hydratable<string>('note', '', { scope: clientScope });
    const summary = computed(
      () => `bal=${balance.get()} bid=${topBid.get()} seq=${BigInt(sequence.get())}`,
      { scope: clientScope },
    );

    assert.strictEqual(balance.get(), 1000);
    assert.strictEqual(topBid.get(), 110);
    assert.strictEqual(BigInt(sequence.get()), 9_007_199_254_740_995n);
    assert.strictEqual(note.get(), 'initial');
    assert.strictEqual(summary.get(), 'bal=1000 bid=110 seq=9007199254740995');

    // 2. Attach TypeScript SyncBridge to stream patches to/from Rust (peer-namespaced txId)
    let cliTxSeq = 0;
    let deliverRemote: ((patches: readonly StatePatch[]) => void) | undefined;
    const bridge = createSyncBridge(
      clientScope,
      {
        push(patches) {
          const wire: StatePatch[] = patches.map((p) => ({
            key: p.key,
            value: p.value,
            origin: 'remote',
            txId: p.txId,
          }));
          child.stdin.write(`CLIENT_PATCH:${JSON.stringify(wire)}\n`);
        },
        subscribe(onRemote) {
          deliverRemote = onRemote;
          return () => {
            deliverRemote = undefined;
          };
        },
      },
      { createTxId: () => `cli_${++cliTxSeq}` },
    );

    // 3. Stage two overlapping optimistic layers locally before authoritative server push arrives
    const orderHold = createOptimisticLayer(clientScope);
    orderHold.update(balance, (b) => b - 150); // UI: 850
    const feeHold = createOptimisticLayer(clientScope);
    feeHold.update(balance, (b) => b - 50); // UI: 800
    assert.strictEqual(balance.get(), 800);

    // 4. Ask Rust server to emit an authoritative deposit (+500) + new orderbook top bid (125)
    child.stdin.write('CMD:SERVER_PUSH\n');
    const patchLine = await nextLine();
    assert.ok(patchLine.startsWith('PATCH:'), `Expected PATCH line, got: ${patchLine}`);
    const serverPatches = JSON.parse(patchLine.slice('PATCH:'.length)) as StatePatch[];
    deliverRemote!(serverPatches);

    // Active TS optimistic layers auto-rebase onto Rust's committed 1500 -> 1500 - 150 - 50 = 1300
    assert.strictEqual(balance.get(), 1300);
    assert.strictEqual(topBid.get(), 125);
    assert.strictEqual(BigInt(sequence.get()), 9_007_199_254_740_996n);

    // 5. Surgical rollback of orderHold preserves feeHold, then atomic settle
    orderHold.revert();
    assert.strictEqual(balance.get(), 1450);
    feeHold.settle(() => balance.set(1450));
    assert.strictEqual(balance.get(), 1450);

    // The committed settle write flushes to Rust via SyncBridge
    const settleAck = await nextLine();
    assert.strictEqual(settleAck, 'ACK:balance=1450,note=initial');

    // 6. Send another committed client patch back to Rust and verify Rust decoded & applied it
    note.set('synced-from-ts');
    const noteAck = await nextLine();
    assert.strictEqual(noteAck, 'ACK:balance=1450,note=synced-from-ts');

    bridge.dispose();
    child.stdin.write('CMD:QUIT\n');
    child.stdin.end();

    const exitCode = await new Promise<number | null>((resolve) => {
      child.once('exit', resolve);
    });
    assert.strictEqual(exitCode, 0, `Rust server exited with code ${String(exitCode)}`);
    console.log(
      `examples/rust-ts-sync passed: Rust zwire <-> TS @zwire/core hydration, BigInt u64, ReactiveCollection Top-K, SyncBridge, and optimistic rebase verified (${summary.get()}).`,
    );
  } finally {
    if (clientScope !== undefined) {
      disposeScope(clientScope);
    }
    lines.close();
    if (child.exitCode === null) {
      child.kill();
    }
  }
}

await main();
