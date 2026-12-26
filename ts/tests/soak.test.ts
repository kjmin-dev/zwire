import assert from 'node:assert/strict';
import * as core from '../packages/core/src/index.ts';
import * as tx from '../packages/core/src/tx/index.ts';
import * as collections from '../packages/core/src/collections/index.ts';
import * as protocol from '../packages/core/src/protocol/index.ts';
import * as authority from '../packages/core/src/protocol/authority.ts';
import * as transports from '../packages/core/src/protocol/transports/index.ts';
import * as wasm from '../packages/core/src/protocol/wasm.ts';
import * as store from '../packages/core/src/store/index.ts';
import * as optics from '../packages/core/src/optics/index.ts';
import * as asyncReads from '../packages/core/src/resource/index.ts';
import * as devtools from '../packages/core/src/devtools/index.ts';

function assertExports(
  label: string,
  mod: Record<string, unknown>,
  names: readonly string[],
): void {
  for (const name of names) {
    assert.ok(
      Object.hasOwn(mod, name) && mod[name] !== undefined,
      `API freeze violation: ${label} is missing export '${name}'`,
    );
  }
}

export async function test30ApiFreezeAndSoak(): Promise<void> {
  // 1. API Freeze surface verification for v0.5.0
  assertExports('@zwire/core', core, [
    'atom',
    'batch',
    'computed',
    'createChildScope',
    'createScope',
    'defaultScope',
    'disposeScope',
    'effect',
    'flush',
    'onScopeDispose',
    'onUnwatched',
    'onWatched',
    'scoped',
    'subscribe',
    'untracked',
    'watch',
  ]);
  assertExports('@zwire/core/tx', tx, [
    'StmConflictError',
    'createDraft',
    'createOptimisticLayer',
    'runOptimistic',
  ]);
  assertExports('@zwire/core/collections', collections, [
    'createAggregate',
    'createCollection',
    'createGroupBy',
    'createQueryCollection',
    'createTransactionalCollection',
  ]);
  assertExports('@zwire/core/protocol', protocol, [
    'ReplayLog',
    'WIRE_PROTOCOL_VERSION',
    'WireNackError',
    'attachInspector',
    'coalesceCollectionDeltas',
    'createCollectionSyncBridge',
    'createSyncBridge',
    'createWireSession',
    'decodeCollectionPatches',
    'decodeFrame',
    'decodeWireMessage',
    'dehydrate',
    'deleteKeyed',
    'encodeCollectionPatches',
    'encodeFrame',
    'fromExternalSource',
    'hydratable',
    'hydrate',
    'negotiateCapabilities',
  ]);
  assertExports('@zwire/core/protocol/authority', authority, ['createWireAuthority']);
  assertExports('@zwire/core/protocol/transports', transports, [
    'createBroadcastChannelAdapter',
    'createBroadcastChannelFrameAdapter',
    'createEventSourceAdapter',
    'createEventSourceFrameAdapter',
    'createIndexedDbAdapter',
    'createLocalStorageAdapter',
    'createWebSocketAdapter',
    'createWebSocketFrameAdapter',
  ]);
  assertExports('@zwire/core/protocol/wasm', wasm, [
    'connectWasm',
    'connectWasmSession',
    'createWasmFrameAdapter',
    'inspectWasmGraph',
  ]);
  assertExports('@zwire/core/store', store, [
    'createDeepStore',
    'createObjectStore',
    'createSelector',
  ]);
  assertExports('@zwire/core/optics', optics, ['createAtomMap', 'focus', 'lens']);
  assertExports('@zwire/core/resource', asyncReads, ['resource']);
  assertExports('@zwire/core/devtools', devtools, ['attachDevtools', 'createInspectableScope']);

  // 2. Rapid create / mutate / dispose soak loop
  const cycles = process.env.ZWIRE_SOAK === '1' ? 1500 : 200;
  const gc = (globalThis as { gc?: () => void }).gc;
  gc?.();
  const heapStart = process.memoryUsage().heapUsed;

  for (let i = 0; i < cycles; i++) {
    const scope = core.createScope();
    const count = protocol.hydratable('count', i, { scope });
    const doubled = core.computed(() => count.get() * 2, { scope });
    const col = collections.createQueryCollection<{ id: number; v: number }, number>({
      scope,
      getId: (r) => r.id,
      compare: (a, b) => b.v - a.v,
    });
    const top2 = col.topK(2);
    const stopSub = doubled.subscribe(() => {});
    const stopTop = top2.subscribe(() => {});

    const layer = tx.createOptimisticLayer(scope);
    layer.update(count, (v) => v + 5);
    assert.strictEqual(doubled.get(), (i + 5) * 2);
    layer.settle(() => count.set(i + 5));

    const draft = tx.createDraft(scope);
    const prev = draft.get(count);
    draft.set(count, prev + 1);
    draft.commit({ verifyReads: true });
    assert.strictEqual(count.get(), i + 6);

    col.upsert({ id: 1, v: i });
    col.upsert({ id: 2, v: i + 10 });
    assert.strictEqual(top2.get().length, 2);

    const bridge = protocol.createSyncBridge(scope, {
      push() {},
      subscribe: () => () => {},
    });
    count.set(i + 7);
    bridge.dispose();

    const session = protocol.createWireSession(
      scope,
      { send() {}, subscribe: () => () => {} },
      { role: 'client', peerId: `soak_${i}` },
    );
    session.dispose();

    stopSub();
    stopTop();
    core.disposeScope(scope);
    assert.strictEqual(scope.disposed, true);
  }

  gc?.();
  if (gc) {
    const heapDeltaMb = (process.memoryUsage().heapUsed - heapStart) / (1024 * 1024);
    // Generous ceiling to prevent flaky CI while still catching unbounded leaks
    assert.ok(
      heapDeltaMb < 48,
      `Soak heap growth exceeded 48MB (${heapDeltaMb.toFixed(1)}MB over ${cycles} cycles)`,
    );
  }
}
