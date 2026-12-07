import assert from 'node:assert/strict';
import { createScope, atom, disposeScope } from '@zwire/core';
import type { OptimisticTx } from '@zwire/core/tx';
import {
  actionController,
  type OptimisticActionOptions,
} from '../../packages/adapters/react/src/tx-controller.ts';

interface Gate {
  readonly signal: AbortSignal;
  resolve(value: number): void;
}

function rejected(call: Promise<number>): Promise<unknown> {
  return call.then(
    () => assert.fail('expected the call to reject'),
    (err: unknown) => err,
  );
}

/** Concurrency, abort and disposal rules of the action controller every adapter copies. */
export async function testTxControllers(): Promise<void> {
  const scope = createScope();
  const count = atom(0, { scope: scope });
  const gates: Gate[] = [];
  const fn = (tx: OptimisticTx, add: number): Promise<number> => {
    tx.update(count, (n) => n + add);
    return new Promise<number>((resolve, reject) => {
      tx.signal.addEventListener('abort', () => reject(tx.signal.reason));
      gates.push({ signal: tx.signal, resolve });
    });
  };
  const make = (options: OptimisticActionOptions<number>) => {
    const ctl = actionController<[number], number>(() => options.scope ?? scope, fn, options);
    const states: string[] = [];
    ctl.subscribe(() => {
      const { pending, error } = ctl.state();
      states.push(`${pending ? 'pending' : 'idle'}:${error === undefined ? 'ok' : 'error'}`);
    });
    return { ctl, states };
  };
  // latest: a new call aborts the one in flight, whose layer reverts without setting `error`
  const latest = make({ concurrency: 'latest', settle: (n) => count.set(n) });
  const superseded = latest.ctl.runAsync(1);
  const winner = latest.ctl.runAsync(10);
  assert.strictEqual(gates[0]!.signal.aborted, true);
  assert.strictEqual(((await rejected(superseded)) as Error).name, 'AbortError');
  assert.strictEqual(count.get(), 10);
  assert.deepStrictEqual(latest.ctl.state(), {
    pending: true,
    pendingCount: 1,
    error: undefined,
  });
  gates[1]!.resolve(7);
  assert.strictEqual(await winner, 7);
  assert.strictEqual(count.get(), 7);
  assert.strictEqual(latest.ctl.state().pending, false);
  assert.strictEqual(latest.states.includes('idle:error'), false);
  gates.length = 0;

  // drop: calls made while one is in flight join it instead of starting another
  const drop = make({ concurrency: 'drop' });
  const original = drop.ctl.runAsync(1);
  assert.strictEqual(drop.ctl.runAsync(100), original);
  drop.ctl.run(100);
  assert.strictEqual(gates.length, 1);
  assert.strictEqual(count.get(), 8);
  gates[0]!.resolve(0);
  await original;
  assert.strictEqual(count.get(), 7, 'without settle the layer is simply removed');
  const next = drop.ctl.runAsync(1);
  assert.notStrictEqual(next, original);
  gates[1]!.resolve(0);
  await next;
  gates.length = 0;

  // abortOnUnmount: unmounting aborts in-flight calls; listeners stay quiet afterwards
  const aborting = make({ abortOnUnmount: true });
  const doomed = aborting.ctl.runAsync(5);
  assert.strictEqual(count.get(), 12);
  const seen = aborting.states.length;
  aborting.ctl.unmount();
  assert.strictEqual(((await rejected(doomed)) as Error).name, 'AbortError');
  assert.strictEqual(count.get(), 7);
  assert.strictEqual(aborting.states.length, seen);
  assert.deepStrictEqual(aborting.ctl.state(), {
    pending: false,
    pendingCount: 0,
    error: undefined,
  });
  gates.length = 0;

  // abort() cancels all in-flight parallel calls and resets pendingCount to 0 without error
  const parallel = make({ concurrency: 'parallel' });
  const pA = parallel.ctl.runAsync(2);
  const pB = parallel.ctl.runAsync(3);
  assert.strictEqual(parallel.ctl.state().pendingCount, 2);
  assert.strictEqual(count.get(), 12);
  parallel.ctl.abort();
  assert.strictEqual(((await rejected(pA)) as Error).name, 'AbortError');
  assert.strictEqual(((await rejected(pB)) as Error).name, 'AbortError');
  assert.strictEqual(parallel.ctl.state().pendingCount, 0);
  assert.strictEqual(parallel.ctl.state().pending, false);
  assert.strictEqual(parallel.ctl.state().error, undefined);
  assert.strictEqual(count.get(), 7);
  gates.length = 0;

  // Without abortOnUnmount a remount sees the state the call reached meanwhile
  const kept = make({});
  const survivor = kept.ctl.runAsync(1);
  kept.ctl.unmount();
  kept.ctl.mount();
  assert.strictEqual(kept.ctl.state().pending, true);
  gates[0]!.resolve(0);
  await survivor;
  assert.strictEqual(kept.ctl.state().pending, false);
  gates.length = 0;

  // configure() swaps the function and options used by later calls
  const swapped: number[] = [];
  kept.ctl.configure((_tx, n) => Promise.resolve(n * 2), { settle: (n) => swapped.push(n) });
  assert.strictEqual(await kept.ctl.runAsync(4), 8);
  assert.deepStrictEqual(swapped, [8]);

  // A synchronous throw is a failure like any other: reverted and reported
  const failing = actionController<[], never>(
    () => scope,
    (tx) => {
      tx.update(count, (n) => n + 1);
      throw new Error('sync failure');
    },
    undefined,
  );
  failing.run();
  await Promise.resolve();
  await Promise.resolve();
  assert.strictEqual(count.get(), 7);
  assert.strictEqual((failing.state().error as Error).message, 'sync failure');
  failing.reset();
  assert.strictEqual(failing.state().error, undefined);

  // Disposing the scope aborts whatever is still in flight
  const doomedScope = createScope();
  const other = atom(0, { scope: doomedScope });
  const scoped = actionController<[], number>(
    () => doomedScope,
    (tx) => {
      tx.update(other, (n) => n + 1);
      return new Promise<number>((resolve, reject) => {
        tx.signal.addEventListener('abort', () => reject(tx.signal.reason));
        gates.push({ signal: tx.signal, resolve });
      });
    },
    undefined,
  );
  const orphan = scoped.runAsync();
  assert.strictEqual(other.get(), 1);
  assert.strictEqual(gates[0]!.signal.aborted, false);
  disposeScope(doomedScope);
  assert.strictEqual(gates[0]!.signal.aborted, true);
  assert.strictEqual(((await rejected(orphan)) as Error).name, 'AbortError');
  disposeScope(scope);
}
