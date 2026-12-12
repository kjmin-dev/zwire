import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { setTimeout } from 'node:timers/promises';
import init, { OrderBook } from './dist/engine.js';

const require = createRequire(new URL('../../ts/package.json', import.meta.url));
const { Window } = await import(pathToFileURL(require.resolve('happy-dom')).href);
const window = new Window();
Object.assign(globalThis, { window, document: window.document });
await init({ module_or_path: await readFile(new URL('./dist/engine_bg.wasm', import.meta.url)) });
const { mountBook } = await import('./dist/view.js');
const engine = new OrderBook();
const container = document.createElement('div');
const inspector = document.createElement('div');
document.body.append(container, inspector);
const close = mountBook(container, engine, inspector);

async function expectText(selector, value) {
  for (let i = 0; i < 100; i++) {
    if (document.querySelector(selector)?.textContent === value) return;
    await setTimeout(10);
  }
  assert.equal(document.querySelector(selector)?.textContent, value, selector);
}

try {
  await expectText('#balance', '1000');
  await expectText('#best', '110');
  document.querySelector('#hold').click();
  await expectText('#balance', '850');
  document.querySelector('#market').click();
  await expectText('#balance', '1350');
  await expectText('#best', '125');
  await expectText('#power', '10');
  await new Promise((resolve) => window.requestAnimationFrame(resolve));
  const panel = inspector.firstElementChild.shadowRoot;
  assert.equal(panel.querySelector('.node.computed b').textContent, 'Buying power');
  assert.match(panel.querySelector('aside').textContent, /Value1350Committed1500/);
  assert.ok(panel.querySelector('.row.compute'));
  assert.ok(panel.querySelector('.row.write'));
  document.querySelector('#hold').click();
  await expectText('#balance', '1500');
  document.querySelector('input').value = 'desk B';
  document.querySelector('form').requestSubmit();
  await expectText('#ack', 'desk B');
  assert.equal(engine.note(), 'desk B');
  const { atom, createScope, disposeScope, subscribe } = await import(
    pathToFileURL(require.resolve('@zwire/core')).href
  );
  const { createQueryCollection } = await import(
    pathToFileURL(require.resolve('@zwire/core/collections')).href
  );
  const { connectWasm } = await import(
    pathToFileURL(require.resolve('@zwire/core/protocol/wasm')).href
  );
  // Count public delivery callbacks and queue drains, excluding setup and domain commands.
  for (const direct of [false, true]) {
    const probe = new OrderBook();
    const wire = probe.connect('probe');
    const scope = createScope();
    const bids = createQueryCollection({
      scope,
      getId: (b) => b.id,
      compare: (a, b) => b.price - a.price,
    });
    let callbacks = 0;
    let drains = 0;
    if (!direct) wire.setBatchSink = undefined;
    const register = direct ? 'setBatchSink' : 'setNotify';
    const original = wire[register].bind(wire);
    wire[register] = (cb, ...args) =>
      original(
        cb &&
          ((...data) => {
            callbacks++;
            cb(...data);
          }),
        ...args,
      );
    for (const key of ['takeAllPatchBatches', 'takeAllCollectionPatchBatches']) {
      const drain = wire[key].bind(wire);
      wire[key] = () => {
        drains++;
        return drain();
      };
    }
    const connection = connectWasm(scope, wire, { collections: { bids } });
    const amount = atom(0, { key: 'balance', scope });
    try {
      drains = 0;
      probe.updateMarket();
      assert.equal(amount.get(), 1500);
      assert.equal(bids.get(3).price, 125);
      assert.equal(callbacks, 2);
      assert.equal(drains, direct ? 0 : 4);
      drains = 0;
      amount.set(1550);
      assert.equal(probe.effectiveBalance(), 1550);
      assert.equal(drains, direct ? 0 : 2);
    } finally {
      connection.dispose();
      disposeScope(scope);
      wire.free();
      probe.free();
    }
  }
  const checkpoint = createScope();
  const peer = engine.connect(crypto.randomUUID());
  try {
    engine.updateMarket();
    engine.updateMarket();
    // Verify batched transfer preserves both pre-connect transaction batches when called directly.
    const batchedJson = peer.takeAllPatchBatches();
    assert.ok(batchedJson !== undefined);
    assert.equal(JSON.parse(batchedJson).length, 2);
    assert.equal(peer.takeAllPatchBatches(), undefined);

    const bids = createQueryCollection({
      scope: checkpoint,
      getId: (b) => b.id,
      compare: (a, b) => b.price - a.price,
    });
    const connection = connectWasm(checkpoint, peer, { collections: { bids } });
    assert.equal(bids.get(3)?.price, 155); // Queued before the direct sink was installed.
    const amount = atom(0, { key: 'balance', scope: checkpoint });
    const ticket = atom(0n, { key: 'ticket', scope: checkpoint });
    const observed = [];
    subscribe(amount, (value) => observed.push(value), checkpoint);
    connection.pull();
    assert.equal(amount.get(), 2500);
    assert.deepEqual(observed, []);

    // Push notification delivers Rust commits automatically without calling connection.pull().
    engine.updateMarket();
    assert.equal(amount.get(), 3000);
    assert.deepEqual(observed, [3000]);
    assert.equal(bids.get(3)?.price, 170);

    // JS -> Rust collection sync via CollectionPatch.
    bids.upsert({ id: 9, price: 250 });
    assert.equal(engine.bidCount(), 4);

    // Rust WASM OptimisticLayer + STM Draft bindings.
    const opt = peer.beginOptimistic();
    assert.equal(opt.active(), true);
    opt.setKey('balance', '2800');
    assert.equal(engine.effectiveBalance(), 2800);
    opt.revert();
    assert.equal(opt.active(), false);
    assert.equal(engine.effectiveBalance(), 3000);
    opt.free();

    const optSettle = peer.beginOptimistic();
    optSettle.setKey('balance', '2900');
    assert.equal(engine.effectiveBalance(), 2900);
    optSettle.settleWithPatches(
      JSON.stringify([{ key: 'balance', value: 3100, origin: 'remote', txId: 'wasm_settle_1' }]),
    );
    assert.equal(optSettle.active(), false);
    assert.equal(engine.effectiveBalance(), 3100);
    optSettle.free();

    const draft = peer.beginDraft(false);
    assert.equal(draft.open(), true);
    assert.equal(draft.getKey('balance'), '3100');
    draft.setKey('balance', '3200');
    assert.equal(draft.getKey('balance'), '3200');
    assert.equal(engine.effectiveBalance(), 3100);
    draft.commit(true);
    assert.equal(draft.open(), false);
    assert.equal(engine.effectiveBalance(), 3200);
    draft.free();

    // STM conflict detection on concurrent write.
    const conflictDraft = peer.beginDraft(false);
    assert.equal(conflictDraft.getKey('balance'), '3200');
    conflictDraft.setKey('balance', '3300');
    engine.updateMarket();
    assert.throws(() => conflictDraft.commit(true));
    assert.equal(conflictDraft.open(), false);
    conflictDraft.free();

    ticket.set(2n ** 60n);
    assert.equal(JSON.parse(peer.snapshot()).ticket, String(2n ** 60n));
    assert.throws(() => peer.applyPatches('[{"key":"ticket"}]'));
    assert.equal(JSON.parse(peer.snapshot()).ticket, String(2n ** 60n));
    connection.dispose();
  } finally {
    disposeScope(checkpoint);
    peer.free();
  }
  console.log(
    'WASM order book passed push notify, batched transfer, collection sync, optimistic/draft bindings, and React-to-Rust write.',
  );
} finally {
  close();
  assert.equal(inspector.childElementCount, 0);
  engine.free();
  await window.happyDOM.close();
}
