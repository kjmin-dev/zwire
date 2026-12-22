import assert from 'node:assert/strict';
import {
  NotReady,
  atom,
  batch,
  catchError,
  computed,
  createRoot,
  createScope,
  disposeScope,
  effect,
  flush,
  isNotReady,
  onUnwatched,
  onWatched,
  subscribe,
  untracked,
  watch,
  type Atom,
  type Computed,
  type ReactiveScope,
  type Unsubscribe,
} from '../packages/core/src/index.ts';
import type { AtomNode, ComputedNode } from '../packages/core/src/core/internal.ts';
import { createCollection } from '../packages/core/src/collections/index.ts';
import { attachDevtools } from '../packages/core/src/devtools/index.ts';
import { attachInspector, fromExternalSource } from '../packages/core/src/protocol/index.ts';
import { isPending } from '../packages/core/src/resource/index.ts';
import { createDeepStore, createObjectStore } from '../packages/core/src/store/index.ts';
import { createDraft } from '../packages/core/src/tx/index.ts';

const msg = (err: unknown): string => (err instanceof Error ? err.message : String(err));

/** `src`, except that `bad` throws. */
function guarded(src: Atom<number>, bad: number, scope: ReactiveScope): Computed<number> {
  return computed(
    () => {
      const v = src.get();
      if (v === bad) throw new Error(`bad:${v}`);
      return v;
    },
    { scope },
  );
}

function caught<T>(sig: Computed<T>, scope: ReactiveScope): Computed<T | string> {
  return computed(
    () => {
      try {
        return sig.get();
      } catch (err) {
        return msg(err);
      }
    },
    { scope },
  );
}

function subCount(sig: unknown): number {
  let n = 0;
  for (let l = (sig as AtomNode)._subs; l !== undefined; l = l.b) n++;
  return n;
}

function testConsumersCatchUpstreamErrors(): void {
  // Upstream turns ok -> error -> ok under a live consumer: the consumer's own catch sees it.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const d = caught(guarded(a, 0, scope), scope);
    const seen: (number | string)[] = [];
    d.subscribe((v) => seen.push(v));
    const log: (number | string)[] = [];
    effect(
      () => {
        log.push(d.get());
      },
      { scope },
    );
    a.set(0);
    assert.strictEqual(d.get(), 'bad:0');
    a.set(1);
    a.set(2);
    assert.deepStrictEqual(seen, ['bad:0', 1, 2]);
    assert.deepStrictEqual(log, [1, 'bad:0', 1, 2]);
  }

  // Same transition for an unwatched consumer.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const d = caught(guarded(a, 0, scope), scope);
    const reads = [d.get()];
    for (const v of [0, 1, 0, 7]) {
      a.set(v);
      reads.push(d.get(), d.get());
    }
    assert.deepStrictEqual(reads, [1, 'bad:0', 'bad:0', 1, 1, 'bad:0', 'bad:0', 7, 7]);
  }

  // Consumers that mount while the upstream is already errored are linked and follow recovery.
  {
    const scope = createScope();
    const a = atom(0, { scope });
    const c = guarded(a, 0, scope);
    const d = caught(c, scope);
    const seen: (number | string)[] = [];
    assert.strictEqual(d.get(), 'bad:0');
    d.subscribe((v) => seen.push(v));
    const log: (number | string)[] = [];
    const stop = effect(
      () => {
        try {
          log.push(c.get());
        } catch (err) {
          log.push(msg(err));
        }
      },
      { scope },
    );
    a.set(5);
    a.set(0);
    a.set(5);
    assert.deepStrictEqual(seen, [5, 'bad:0', 5]);
    assert.deepStrictEqual(log, ['bad:0', 5, 'bad:0', 5]);
    stop();
    a.set(6);
    assert.strictEqual(log.length, 4);
  }

  // Nested chain: the error crosses uncaught levels, is wrapped on the way, and recovers.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const c1 = guarded(a, 0, scope);
    const c2 = computed(() => c1.get() + 1, { scope });
    const c3 = computed(
      () => {
        try {
          return c2.get() + 1;
        } catch (err) {
          throw new Error(`wrapped ${msg(err)}`, { cause: err });
        }
      },
      { scope },
    );
    const d = caught(
      computed(() => c3.get() + 1, { scope }),
      scope,
    );
    const seen: (number | string)[] = [];
    d.subscribe((v) => seen.push(v));
    a.set(0);
    a.set(1);
    a.set(3);
    assert.deepStrictEqual(seen, ['wrapped bad:0', 4, 6]);
  }

  // A guard keeps an already linked dependency from failing the run that no longer reads it.
  {
    const scope = createScope();
    const user = atom<{ n: number } | null>({ n: 1 }, { scope });
    const has = computed(() => user.get() !== null, { scope });
    const name = computed(() => user.get()!.n, { scope });
    const log: (number | string)[] = [];
    effect(
      () => {
        log.push(has.get() ? name.get() : 'none');
      },
      { scope },
    );
    user.set(null);
    user.set({ n: 2 });
    assert.deepStrictEqual(log, [1, 'none', 2]);
  }

  // Dynamic deps: an errored upstream that is dropped and picked up again.
  {
    const scope = createScope();
    const a = atom(0, { scope });
    const on = atom(true, { scope });
    const c = guarded(a, 0, scope);
    const d = computed(() => (on.get() ? caughtValue(c) : -1), { scope });
    const seen: (number | string)[] = [];
    const stop = d.subscribe((v) => seen.push(v));
    assert.strictEqual(subCount(c), 1);
    on.set(false);
    assert.strictEqual(subCount(c), 0);
    assert.strictEqual(subCount(a), 0);
    on.set(true);
    assert.strictEqual(subCount(c), 1);
    on.set(false);
    a.set(4);
    on.set(true);
    a.set(0);
    assert.deepStrictEqual(seen, [-1, 'bad:0', -1, 4, 'bad:0']);
    stop();
    assert.strictEqual(subCount(c), 0);
    // Unwatched, then rewatched while errored.
    const stop2 = d.subscribe((v) => seen.push(v));
    a.set(9);
    assert.strictEqual(seen[seen.length - 1], 9);
    stop2();
  }

  // An errored sibling must not swallow an invalidation that arrives through the same consumer.
  {
    const scope = createScope();
    const a = atom(0, { scope });
    const b = atom(1, { scope });
    const c = guarded(a, 0, scope);
    const d = computed(() => `${caughtValue(c)}/${b.get()}`, { scope });
    const top = computed(() => d.get(), { scope });
    const seen: string[] = [];
    top.subscribe((v) => seen.push(v));
    b.set(2);
    a.set(3);
    b.set(4);
    assert.deepStrictEqual(seen, ['bad:0/2', '3/2', '3/4']);
  }
}

function caughtValue<T>(sig: Computed<T>): T | string {
  try {
    return sig.get();
  } catch (err) {
    return msg(err);
  }
}

function testErrorsAreCachedUntilADependencyChanges(): void {
  // One evaluation per dependency change, watched or not, however many readers there are.
  for (const watched of [false, true]) {
    const scope = createScope();
    const a = atom(1, { scope });
    const other = atom(0, { scope });
    let evals = 0;
    const c = computed(
      () => {
        evals++;
        if (a.get() === 0) throw new Error('boom');
        return a.get();
      },
      { scope },
    );
    const readers = [1, 2, 3].map(() => caught(c, scope));
    if (watched) for (const r of readers) r.subscribe(() => {});
    for (const r of readers) r.get();
    evals = 0;
    a.set(0);
    const errs = new Set<unknown>();
    for (let i = 0; i < 5; i++) {
      other.set(i + 1);
      for (const read of [() => c.get(), () => c.peek(), () => untracked(() => c.get(), scope)]) {
        try {
          read();
        } catch (err) {
          errs.add(err);
        }
      }
      for (const r of readers) assert.strictEqual(r.get(), 'boom');
    }
    assert.strictEqual(evals, 1);
    assert.strictEqual(errs.size, 1);
    a.set(2);
    assert.strictEqual(c.get(), 2);
    assert.strictEqual(evals, 2);
  }

  // No dependencies: nothing can invalidate the error, exactly like a constant value.
  {
    const scope = createScope();
    let evals = 0;
    const c = computed(
      (): number => {
        evals++;
        throw new Error('constant');
      },
      { scope },
    );
    for (let i = 0; i < 5; i++) assert.throws(() => c.get(), /constant/);
    assert.strictEqual(evals, 1);
    // An explicit subscribe is a fresh attempt, and still throws and links nothing.
    assert.throws(() => c.subscribe(() => {}), /constant/);
    assert.strictEqual(evals, 2);
    assert.strictEqual(subCount(c), 0);
  }

  // An upstream cutoff leaves the cached error alone.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const sign = computed(() => Math.sign(a.get()), { scope });
    let evals = 0;
    const c = computed(
      (): number => {
        evals++;
        throw new Error(`sign:${sign.get()}`);
      },
      { scope },
    );
    const d = caught(c, scope);
    const seen: (number | string)[] = [];
    d.subscribe((v) => seen.push(v));
    a.set(2);
    a.set(3);
    assert.strictEqual(evals, 1);
    assert.strictEqual(d.get(), 'sign:1');
    a.set(-3);
    assert.deepStrictEqual(seen, ['sign:-1']);
    assert.strictEqual(evals, 2);
  }

  // The same error object thrown again after a dependency change still surfaces.
  {
    const scope = createScope();
    const shared = new Error('shared');
    const a = atom(1, { scope });
    const c = computed(
      () => {
        if (a.get() < 0) throw shared;
        return a.get();
      },
      { scope },
    );
    c.subscribe(() => {});
    assert.throws(() => a.set(-1), /shared/);
    assert.throws(() => a.set(-2), /shared/);
    a.set(1);
  }

  // `prev` keeps its last good value across a failure, and `equals` compares against it.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const prevs: (number | undefined)[] = [];
    const c = computed<number>(
      (prev) => {
        prevs.push(prev);
        if (a.get() === 0) throw new Error('boom');
        return a.get();
      },
      { scope },
    );
    const seen: number[] = [];
    c.subscribe((v) => seen.push(v));
    assert.throws(() => a.set(0), /boom/);
    a.set(1);
    assert.throws(() => a.set(0), /boom/);
    a.set(2);
    assert.deepStrictEqual(prevs, [undefined, 1, 1, 1, 1]);
    // Recovering to the value subscribers already have is not a change for them.
    assert.deepStrictEqual(seen, [2]);
  }
}

function testTransientErrorsStayRetryable(): void {
  // NotReady, thrown thenables and errors wrapping them, watched and unwatched.
  for (const watched of [false, true]) {
    for (const make of [() => new NotReady(), () => Promise.resolve() as unknown as Error]) {
      const scope = createScope();
      const reported: unknown[] = [];
      attachInspector(scope, { onError: (err) => reported.push(err) });
      let ready = true;
      const kick = atom(0, { scope });
      const c = computed(
        () => {
          kick.get();
          if (!ready) throw make();
          return 'loaded';
        },
        { scope },
      );
      const wrap = computed(
        () => {
          try {
            return c.get();
          } catch (err) {
            throw new Error('wrapped', { cause: err });
          }
        },
        { scope },
      );
      const shown = caught(wrap, scope);
      const seen: string[] = [];
      if (watched) shown.subscribe((v) => seen.push(v));
      ready = false;
      kick.set(1);
      assert.strictEqual(shown.get(), 'wrapped');
      assert.throws(() => wrap.get(), /wrapped/);
      assert.strictEqual(isPending(c), true);
      ready = true;
      assert.strictEqual(wrap.get(), 'loaded');
      assert.strictEqual(shown.get(), 'loaded');
      kick.set(2);
      if (watched) assert.deepStrictEqual(seen, ['wrapped', 'loaded']);
      assert.strictEqual(reported.filter(isNotReady).length, 0);
    }
  }

  // `equals` that throws: the consumer catches it, and the next read retries.
  for (const watched of [false, true]) {
    const scope = createScope();
    const a = atom(1, { scope });
    let failEq = false;
    const c = computed(() => a.get(), {
      scope,
      equals(x, y) {
        if (failEq) throw new Error('eq');
        return x === y;
      },
    });
    const next = computed(() => c.get() * 10, { scope });
    const d = caught(c, scope);
    const seen: (number | string)[] = [];
    if (watched) d.subscribe((v) => seen.push(v));
    assert.strictEqual(next.get(), 10);
    d.get();
    failEq = true;
    a.set(2);
    assert.strictEqual(d.get(), 'eq');
    assert.throws(() => next.get(), /eq/);
    failEq = false;
    assert.strictEqual(next.get(), 20);
    assert.strictEqual(d.get(), 2);
    a.set(3);
    assert.strictEqual(d.get(), 3);
    if (watched) assert.deepStrictEqual(seen, ['eq', 3]);
  }

  // A dep left in the retryable state must not cost its consumer other invalidations.
  {
    const scope = createScope();
    const on = atom(false, { scope });
    const z = atom(1, { scope });
    const c: Computed<number> = computed(
      () => {
        throw new NotReady();
      },
      { scope },
    );
    const d = computed(() => `${caughtValue(c)}/${z.get()}`, { scope });
    const top = computed(() => (on.get() ? d.get() : 'off'), { scope });
    const seen: string[] = [];
    top.subscribe((v) => seen.push(v));
    on.set(true);
    z.set(2);
    z.set(3);
    assert.deepStrictEqual(seen, ['Not ready/1', 'Not ready/2', 'Not ready/3']);
  }

  // One retry per read, not one per consumer: deep and wide graphs stay linear.
  {
    const scope = createScope();
    const a = atom(0, { scope });
    let pending = false;
    let evals = 0;
    let prev: Computed<number> = computed(
      () => {
        evals++;
        if (a.get() >= 0 && pending) throw new NotReady();
        return a.get();
      },
      { scope },
    );
    for (let i = 0; i < 40; i++) {
      const p = prev;
      const half = (): Computed<number> =>
        computed(
          () => {
            evals++;
            return p.get();
          },
          { scope },
        );
      const [l, r] = [half(), half()];
      prev = computed(
        () => {
          evals++;
          let bad: unknown;
          let sum = 0;
          for (const x of [l, r]) {
            try {
              sum += x.get();
            } catch (err) {
              bad = err;
            }
          }
          if (bad !== undefined) throw bad;
          return sum % 1000;
        },
        { scope },
      );
    }
    const top = prev;
    top.subscribe(() => {});
    pending = true;
    evals = 0;
    assert.throws(() => a.set(1), isNotReady);
    assert.ok(evals <= 121, `failing walk ran ${evals} evaluations`);
    evals = 0;
    assert.throws(() => top.get(), isNotReady);
    assert.ok(evals <= 121, `retry ran ${evals} evaluations`);
    pending = false;
    evals = 0;
    assert.strictEqual(typeof top.get(), 'number');
    assert.ok(evals <= 121, `recovery ran ${evals} evaluations`);
  }

  // Throwing onWatched / onUnwatched hooks reach the consumer's catch and do not strand it.
  {
    const scope = createScope();
    const pick = atom(0, { scope });
    const a = atom(1, { scope });
    let failWatch = true;
    onWatched(a, () => {
      if (failWatch) throw new Error('watch-hook');
    });
    const c = computed(() => (pick.get() === 1 ? a.get() : 0), { scope });
    const d = caught(c, scope);
    const seen: (number | string)[] = [];
    d.subscribe((v) => seen.push(v));
    pick.set(1);
    assert.deepStrictEqual(seen, ['watch-hook']);
    failWatch = false;
    assert.strictEqual(c.get(), 1);
    a.set(2);
    assert.deepStrictEqual(seen, ['watch-hook', 2]);
  }
  {
    const scope = createScope();
    const on = atom(true, { scope });
    const a = atom(1, { scope });
    let failUnwatch = true;
    onUnwatched(a, () => {
      if (failUnwatch) throw new Error('unwatch-hook');
    });
    const c = computed(() => (on.get() ? a.get() : 42), { scope });
    const next = computed(() => c.get(), { scope });
    const seen: number[] = [];
    next.subscribe((v) => seen.push(v));
    assert.throws(() => on.set(false), /unwatch-hook/);
    failUnwatch = false;
    // Writes alone have to revive the subscription; no read helps it along.
    on.set(true);
    a.set(5);
    assert.deepStrictEqual(seen, [5]);
    assert.strictEqual(next.get(), 5);
  }

  // Cycle stays an error of the moment.
  {
    const scope = createScope();
    let cyclic = true;
    let b!: Computed<number>;
    const a: Computed<number> = computed(() => (cyclic ? b.get() + 1 : 1), { scope });
    b = computed(() => a.get() + 1, { scope });
    assert.throws(() => a.get(), /Cycle/);
    assert.throws(() => b.get(), /Cycle/);
    cyclic = false;
    assert.strictEqual(b.get(), 2);
    assert.strictEqual(a.get(), 1);
  }
}

function testSurfacingOfUncaughtErrors(): void {
  // Inspector and thrower: one report per failure per flush, the first error escapes `set`.
  {
    const scope = createScope();
    const reported: string[] = [];
    attachInspector(scope, { onError: (err, source) => reported.push(`${source}:${msg(err)}`) });
    const a = atom(1, { scope });
    const c = guarded(a, 0, scope);
    const next = computed(() => c.get(), { scope });
    const ok: number[] = [];
    next.subscribe(() => {});
    c.subscribe(() => {});
    effect(
      () => {
        c.get();
      },
      { scope },
    );
    a.subscribe((v) => ok.push(v));
    assert.throws(() => a.set(0), /bad:0/);
    assert.deepStrictEqual(reported, ['compute:bad:0']);
    assert.deepStrictEqual(ok, [0]);
    a.set(1);
    assert.strictEqual(reported.length, 1);
  }

  // One report per failure: consumers that rethrow it add none, whoever they are.
  {
    const scope = createScope();
    const reported: string[] = [];
    attachInspector(scope, { onError: (err, source) => reported.push(`${source}:${msg(err)}`) });
    const shared = new Error('shared');
    const a = atom(1, { scope });
    const c = computed(
      () => {
        if (a.get() !== 0) throw shared;
        return 0;
      },
      { scope },
    );
    const next = computed(() => c.get(), { scope });
    // A batch that flushes nothing leaves nothing behind that hides later failures.
    batch(() => assert.throws(() => next.get(), /shared/), scope);
    assert.deepStrictEqual(reported, ['compute:shared']);
    for (let i = 2; i < 5; i++) {
      a.set(0);
      next.get();
      a.set(i);
      assert.throws(() => next.get(), /shared/);
      assert.strictEqual(reported.length, i);
    }
    // The same object thrown by a listener is that listener's own failure.
    const trigger = atom(0, { scope });
    trigger.subscribe(() => {
      throw shared;
    });
    batch(() => assert.throws(() => c.get(), /shared/), scope);
    assert.throws(() => trigger.set(1), /shared/);
    assert.strictEqual(reported.length, 5);
    assert.strictEqual(reported[4], 'effect:shared');
  }

  // Equal values thrown by unrelated computeds are separate failures.
  {
    const scope = createScope();
    const reported: unknown[] = [];
    attachInspector(scope, { onError: (err) => reported.push(err) });
    const a = atom(0, { scope });
    for (let i = 0; i < 2; i++) {
      const c = computed(
        () => {
          if (a.get() === 1) throw 'offline';
          return 0;
        },
        { scope },
      );
      c.subscribe(() => {});
      c.subscribe(() => {});
    }
    assert.throws(
      () => a.set(1),
      (err) => err === 'offline',
    );
    assert.deepStrictEqual(reported, ['offline', 'offline']);
  }

  // Split effect under catchError: a handled compute error skips its own apply, never a later one.
  for (const upstream of [true, false]) {
    for (const [writes, expected] of [
      [
        [1, 2, 3],
        [0, 'bad:1', 2, 3],
      ],
      [
        [1, 0, 2],
        [0, 'bad:1', 2],
      ],
      [
        [2, 1, 1.5, 1, 2],
        [0, 2, 'bad:1', 1.5, 'bad:1', 2],
      ],
    ] as const) {
      const scope = createScope();
      const a = atom(0, { scope });
      const c = guarded(a, 1, scope);
      const log: (number | string)[] = [];
      createRoot(() => {
        catchError(
          () => {
            effect(
              () => {
                if (upstream) return c.get();
                if (a.get() === 1) throw new Error('bad:1');
                return a.get();
              },
              (v) => {
                log.push(v);
              },
              { scope },
            );
          },
          (err) => log.push(msg(err)),
        );
      }, scope);
      for (const v of writes) a.set(v);
      assert.deepStrictEqual(log, expected);
    }
  }

  // Recovery through a read reaches subscribers with the next flush, never from inside the read.
  {
    const scope = createScope();
    let ready = true;
    const a = atom(0, { scope });
    const c = computed(
      () => {
        const v = a.get();
        if (!ready) throw new NotReady();
        return v;
      },
      { scope },
    );
    const seen: number[] = [];
    c.subscribe((v) => seen.push(v));
    ready = false;
    assert.throws(() => a.set(1), isNotReady);
    ready = true;
    assert.strictEqual(c.get(), 1);
    assert.deepStrictEqual(seen, []);
    flush(scope);
    assert.deepStrictEqual(seen, [1]);
  }

  // A read inside a batch caches the error; the flush still surfaces it to subscribers.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const c = guarded(a, 0, scope);
    const seen: number[] = [];
    c.subscribe((v) => seen.push(v));
    assert.throws(
      () =>
        batch(() => {
          a.set(0);
          assert.throws(() => c.get(), /bad:0/);
        }, scope),
      /bad:0/,
    );
    batch(() => {
      a.set(1);
      a.set(0);
      assert.throws(() => c.get(), /bad:0/);
      a.set(3);
    }, scope);
    assert.deepStrictEqual(seen, [3]);
  }

  // subscribe / watch / effect on an errored computed throw, leave no link, and work later.
  {
    const scope = createScope();
    const a = atom(0, { scope });
    const c = guarded(a, 0, scope);
    const hold = caught(c, scope).subscribe(() => {});
    assert.strictEqual(subCount(c), 1);
    assert.throws(() => c.subscribe(() => {}), /bad:0/);
    assert.throws(() => subscribe(c, () => {}, scope), /bad:0/);
    assert.throws(() => watch(c, () => {}, { scope }), /bad:0/);
    assert.throws(
      () =>
        effect(
          () => {
            c.get();
          },
          { scope },
        ),
      /bad:0/,
    );
    assert.strictEqual(subCount(c), 1);
    hold();
    a.set(1);
    const seen: number[] = [];
    c.subscribe((v) => seen.push(v));
    a.set(2);
    assert.deepStrictEqual(seen, [2]);
  }

  // An effect whose own body failed re-runs on the next dependency change.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const log: number[] = [];
    effect(
      () => {
        if (a.get() === 0) throw new Error('effect');
        log.push(a.get());
      },
      { scope },
    );
    assert.throws(() => a.set(0), /effect/);
    a.set(2);
    assert.deepStrictEqual(log, [1, 2]);
  }

  // Disposal while errored detaches everything.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const c = guarded(a, 0, scope);
    const d = caught(c, scope);
    d.subscribe(() => {});
    a.set(0);
    disposeScope(scope);
    assert.strictEqual(subCount(a), 0);
    assert.strictEqual(subCount(c), 0);
    assert.strictEqual(d.get(), 'bad:0');
    a.set(3);
    assert.strictEqual(d.get(), 3);
  }

  // Graph snapshots and drafts keep seeing the last good value of an errored node.
  {
    const scope = createScope();
    const a = atom(1, { scope });
    const prevs: unknown[] = [];
    const c = computed<number>(
      (prev) => {
        prevs.push(prev);
        if (a.get() === 0) throw new Error('boom');
        return a.get();
      },
      { scope, label: 'c' },
    );
    const tools = attachDevtools(scope, { includeValues: true });
    const seenByTools = caught(c, scope);
    seenByTools.subscribe(() => {});
    a.set(0);
    const draft = createDraft(scope);
    draft.set(a, 5);
    assert.strictEqual(draft.get(c), 5);
    draft.discard();
    assert.deepStrictEqual(prevs, [undefined, 1, 1]);
    const failed = tools.inspectGraph().filter((n) => n.state === 'error');
    assert.deepStrictEqual(
      failed.map((n) => n.value),
      [1],
    );
    assert.strictEqual((c as ComputedNode<number>)._subs !== undefined, true);
    tools.dispose();
  }
}

function testCompanionSourcesThatThrow(): void {
  // External source: getSnapshot throws, then recovers to the value it had before.
  {
    const scope = createScope();
    let fail = false;
    let snap = 1;
    const ext = fromExternalSource(
      {
        getSnapshot() {
          if (fail) throw new Error('source');
          return snap;
        },
        subscribe: () => () => {},
      },
      scope,
    );
    const plain = computed(() => ext.get() * 10, { scope });
    const d = caught(ext, scope);
    assert.strictEqual(d.get(), 1);
    assert.strictEqual(plain.get(), 10);
    fail = true;
    assert.strictEqual(d.get(), 'source');
    assert.throws(() => plain.get(), /source/);
    fail = false;
    assert.strictEqual(d.get(), 1);
    assert.strictEqual(plain.get(), 10);
    fail = true;
    const late = caught(ext, scope);
    assert.strictEqual(late.get(), 'source');
    fail = false;
    snap = 2;
    assert.strictEqual(late.get(), 2);
    assert.strictEqual(plain.get(), 20);
  }

  // TopK view whose filter throws.
  {
    const scope = createScope();
    const col = createCollection<{ id: number; s: number }>({
      scope,
      getId: (r) => r.id,
      compare: (x, y) => x.s - y.s,
      initial: [{ id: 1, s: 1 }],
    });
    let fail = false;
    const top = col.topK(5, {
      filter: () => {
        if (fail) throw new Error('filter');
        return true;
      },
    });
    const n = computed(() => top.get().length, { scope });
    assert.strictEqual(n.get(), 1);
    fail = true;
    col.upsert({ id: 2, s: 2 });
    assert.throws(() => n.get(), /filter/);
    fail = false;
    assert.strictEqual(n.get(), 2);
  }

  // Store selectors that throw still depend on what they read before throwing.
  for (const watched of [false, true]) {
    const scope = createScope();
    const init = { user: { name: 'ada' } as { name: string } | null };
    for (const store of [createDeepStore({ ...init }, scope), createObjectStore(init, scope)]) {
      const name =
        'select' in store
          ? store.select((s) => s.user!.name)
          : computed(() => store.field('user').get()!.name, { scope });
      const d = caught(name, scope);
      const seen: string[] = [];
      if (watched) d.subscribe((v) => seen.push(v));
      assert.strictEqual(d.get(), 'ada');
      store.setKey('user', null);
      assert.match(d.get(), /null/);
      assert.throws(() => name.get(), TypeError);
      store.setKey('user', { name: 'grace' });
      assert.strictEqual(name.get(), 'grace');
      assert.strictEqual(d.get(), 'grace');
      if (watched) assert.strictEqual(seen.length, 2);
    }
  }
}

type Outcome = { ok: true; v: number } | { ok: false; e: string };

const run = (fn: () => number): Outcome => {
  try {
    return { ok: true, v: fn() };
  } catch (err) {
    return { ok: false, e: msg(err) };
  }
};

function hash(e: string): number {
  let h = 7;
  for (let i = 0; i < e.length; i++) h = (h * 31 + e.charCodeAt(i)) % 997;
  return h;
}

/** Differential fuzz: throwing, wrapping, catching and branching nodes against a cache-free model. */
function testDifferentialErrorFuzz(): void {
  let state = 0x2f6e_2b1d;
  const rnd = (n: number): number => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) % n;
  };
  const ATOMS = 5;
  const NODES = 14;

  for (let g = 0; g < 160; g++) {
    const scope = createScope({ mode: g % 4 === 3 ? 'ssr' : 'client' });
    const atoms = Array.from({ length: ATOMS }, () => atom(rnd(9), { scope }));
    const nodes: Computed<number>[] = [...atoms];
    const model: (() => number)[] = atoms.map((a) => () => a.peek());
    const evals: number[] = Array.from({ length: ATOMS + NODES }, () => 0);

    for (let i = ATOMS; i < ATOMS + NODES; i++) {
      const [p, q, r] = [rnd(i), rnd(i), rnd(i)];
      const kind = rnd(7);
      const calc = (get: (j: number) => number): number => {
        switch (kind) {
          case 0:
            return (get(p) + get(q)) % 1000;
          case 1:
            return get(p) % 2 === 1 ? get(q) : get(r);
          case 2:
            return Math.min(get(p), 4);
          case 3: {
            const v = get(p);
            if (v % 3 === 0) throw new Error(`n${i}:${v}`);
            return v + get(q);
          }
          case 4:
            try {
              return get(p);
            } catch (err) {
              return hash(msg(err));
            }
          case 5:
            try {
              return get(p) + get(q);
            } catch (err) {
              if (get(r) % 2 === 0)
                throw new Error(`${i}>${msg(err).slice(0, 40)}`, { cause: err });
              return get(r);
            }
          default: {
            let sum = 0;
            for (const j of [p, q, r]) {
              try {
                sum += get(j);
              } catch {
                sum -= 1;
              }
            }
            return sum % 1000;
          }
        }
      };
      nodes.push(
        computed(
          () => {
            evals[i]!++;
            return calc((j) => nodes[j]!.get());
          },
          { scope, ...(rnd(4) === 0 ? { equals: (x: number, y: number) => x === y } : {}) },
        ),
      );
      model.push(() => calc((j) => model[j]!()));
    }

    interface Live {
      stop: Unsubscribe;
      last: Outcome;
      value: number;
      effect: boolean;
    }
    const live = new Map<number, Live>();
    const write = (fn: () => void): void => {
      const before = new Map([...live].map(([j, s]) => [j, s.last]));
      evals.fill(0);
      const res = run(() => {
        fn();
        return 0;
      });
      for (let i = ATOMS; i < evals.length; i++) {
        assert.ok(evals[i]! <= 1, `g${g} node ${i} ran ${evals[i]} times in one flush`);
      }
      let mustThrow = false;
      let mayThrow = false;
      for (const [j, s] of live) {
        if (s.effect) continue;
        const now = run(model[j]!);
        if (!now.ok) {
          mayThrow = true;
          const was = before.get(j)!;
          if (was.ok || was.e !== now.e) mustThrow = true;
        }
        s.last = now;
      }
      if (mustThrow) assert.strictEqual(res.ok, false, `g${g}: error was swallowed`);
      if (!mayThrow) assert.deepStrictEqual(res, { ok: true, v: 0 }, `g${g}: spurious throw`);
    };
    const check = (label: string): void => {
      for (const [j, s] of live) {
        const now = run(model[j]!);
        if (s.effect) assert.deepStrictEqual(s.last, now, `${label} effect ${j}`);
        // Subscribers are not called for errors, nor on recovery to the value they already have.
        else if (now.ok) assert.strictEqual(s.value, now.v, `${label} subscriber ${j}`);
      }
    };

    for (let step = 0; step < 50; step++) {
      const label = `g${g} s${step}`;
      const op = rnd(6);
      if (op < 2) {
        write(() => atoms[rnd(ATOMS)]!.set(rnd(9)));
      } else if (op === 2) {
        write(() =>
          batch(() => {
            atoms[rnd(ATOMS)]!.set(rnd(9));
            atoms[rnd(ATOMS)]!.set(rnd(9));
          }, scope),
        );
      } else if (op === 3 && scope.mode === 'client') {
        const j = ATOMS + rnd(NODES);
        const cur = live.get(j);
        if (cur !== undefined) {
          cur.stop();
          live.delete(j);
        } else {
          const expected = run(model[j]!);
          const s: Live = {
            stop: () => {},
            last: expected,
            value: expected.ok ? expected.v : NaN,
            effect: rnd(2) === 0,
          };
          if (s.effect) {
            s.stop = effect(
              () => {
                s.last = run(() => nodes[j]!.get());
              },
              { scope },
            );
            live.set(j, s);
          } else {
            const res = run(() => {
              s.stop = nodes[j]!.subscribe((v) => {
                s.value = v;
              });
              return 0;
            });
            assert.strictEqual(res.ok, expected.ok, `${label} subscribe ${j}`);
            if (res.ok) live.set(j, s);
          }
        }
      }
      check(label);
      const j = rnd(ATOMS + NODES);
      assert.deepStrictEqual(
        run(() => (step % 2 === 0 ? nodes[j]!.get() : nodes[j]!.peek())),
        run(model[j]!),
        `${label} read ${j}`,
      );
    }
    for (const s of live.values()) s.stop();
    for (const a of atoms) assert.strictEqual(subCount(a), 0);
  }
}

export function test31ComputedErrors(): void {
  testConsumersCatchUpstreamErrors();
  testErrorsAreCachedUntilADependencyChanges();
  testTransientErrorsStayRetryable();
  testSurfacingOfUncaughtErrors();
  testCompanionSourcesThatThrow();
  testDifferentialErrorFuzz();
}
