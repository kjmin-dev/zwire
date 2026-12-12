// Run after mise run test:wasm. Alternate the two delivery paths against the
// same optimized WASM module, without React, rendering or callback counters.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { atom, createScope, disposeScope } from '../../ts/packages/core/dist/index.js';
import { createQueryCollection } from '../../ts/packages/core/dist/collections/index.js';
import { connectWasm } from '../../ts/packages/core/dist/protocol/wasm.js';
import init, { OrderBook } from './dist/engine.js';

await init({ module_or_path: await readFile(new URL('./dist/engine_bg.wasm', import.meta.url)) });
const iterations = 5000;
function measure(direct) {
  const engine = new OrderBook();
  const peer = engine.connect('bench');
  assert.equal(typeof peer.setBatchSink, 'function');
  if (!direct) peer.setBatchSink = undefined;
  const scope = createScope();
  const bids = createQueryCollection({
    scope,
    getId: (b) => b.id,
    compare: (a, b) => b.price - a.price,
  });
  const connection = connectWasm(scope, peer, { collections: { bids } });
  const balance = atom(0, { scope, key: 'balance' });
  try {
    const start = performance.now();
    for (let i = 0; i < iterations; i++) engine.updateMarket();
    const elapsed = performance.now() - start;
    assert.equal(balance.get(), 1000 + 500 * iterations);
    assert.equal(bids.get(3).price, 110 + 15 * iterations);
    return (elapsed * 1000) / iterations;
  } finally {
    connection.dispose();
    disposeScope(scope);
    peer.free();
    engine.free();
  }
}

const results = { queued: [], direct: [] };
for (let i = -4; i < 15; i++) {
  for (const direct of i % 2 ? [true, false] : [false, true]) {
    const time = measure(direct);
    if (i >= 0) results[direct ? 'direct' : 'queued'].push(time);
  }
}
console.log(
  process.version,
  process.platform,
  process.arch,
  iterations,
  'updates/sample, µs/update',
);
for (const [mode, samples] of Object.entries(results)) {
  samples.sort((a, b) => a - b);
  console.log(mode, { median: samples[7], q1: samples[3], q3: samples[11], n: samples.length });
}
