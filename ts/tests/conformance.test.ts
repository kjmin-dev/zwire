import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import {
  createScope,
  atom,
  batch,
  computed,
  type WritableSignal,
} from '../packages/core/src/index.ts';
import {
  StmConflictError,
  createDraft,
  createOptimisticLayer,
  type OptimisticLayer,
} from '../packages/core/src/tx/index.ts';
import { focus } from '../packages/core/src/optics/index.ts';
import { createDeepStore, createObjectStore } from '../packages/core/src/store/index.ts';
import {
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import {
  createWireAuthority,
  decodeCheckpoint,
  encodeCheckpoint,
  type WireTransaction,
} from '../packages/core/src/protocol/authority.ts';
import { decodePatches } from '../packages/core/src/protocol/transports/wire.ts';
import {
  ReplayLog,
  createSyncBridge,
  createWireSession,
  decodeCollectionPatches,
  decodeFrame,
  decodeWireMessage,
  dehydrate,
  deleteKeyed,
  encodeCollectionPatches,
  encodeFrame,
  hydratable,
  hydrate,
  type StatePatch,
  type WireCapability,
  type WireFrame,
} from '../packages/core/src/protocol/index.ts';

interface OptimisticOp {
  op:
    | 'layer_add'
    | 'server_set'
    | 'server_set_fail'
    | 'layer_revert'
    | 'layer_settle'
    | 'layer_settle_fail'
    | 'assert';
  layer?: string;
  delta?: number;
  reject?: number;
  mul?: number;
  value?: number;
  serverValue?: number;
  expected?: number;
}

interface OptimisticCase {
  name: string;
  initial: number;
  ops: OptimisticOp[];
}

interface StmDraftCase {
  name: string;
  initial: number;
  optimisticDelta: number;
  expectedCommittedRead: number;
  expectedEffectiveRead: number;
  draftWriteDelta: number;
  concurrentServerWrite: number;
  expectedAfterConflictEffective: number;
  expectedAfterCleanCommitEffective: number;
}

interface CollectionRow {
  id: number;
  score: number;
  active: boolean;
}

interface CollectionMutation {
  op: 'upsert' | 'delete';
  item?: CollectionRow;
  id?: number;
}

interface CollectionCase {
  name: string;
  k: number;
  window: { offset: number; limit: number; initialIds: number[]; finalIds: number[] };
  minScore: number;
  initial: CollectionRow[];
  expectedInitialTopK: number[];
  mutations: CollectionMutation[];
  expectedFinalTopK: number[];
}

type ScoredRow = [number, number];
interface ConformanceSpec {
  collectionTransaction: {
    initial: ScoredRow[];
    optimisticDelete: number;
    optimisticInsert: ScoredRow;
    authoritativeUpsert: ScoredRow;
    draftDelete: number;
    speculativeIds: number[];
    revertedIds: number[];
    committedIds: number[];
  };
  version: number;
  optimisticRebaseCases: OptimisticCase[];
  stmDraftCases: StmDraftCase[];
  stmKeyedDraftCases: {
    name: string;
    initial: Record<string, number>;
    draftReads: string[];
    draftWrites: Record<string, number>;
    concurrentWrites: Record<string, number>;
    expectedConflict: boolean;
    expected: Record<string, number>;
  }[];
  collectionSettleBatchCases: {
    name: string;
    initial: ScoredRow[];
    settles: { upsert: ScoredRow[]; delete: number[]; fail: boolean }[];
    expected: ScoredRow[];
  }[];
  collectionTopKCases: CollectionCase[];
  deletedKeyCases: {
    name: string;
    initial: Record<string, number>;
    steps: {
      delete?: string;
      write?: { key: string; value: number };
      register?: { key: string; value: number };
      failedSettle?: { key: string; value: number };
      hydrate?: Record<string, number>;
      expect?: Record<string, number>;
    }[];
  }[];
  bridgeReplay: {
    initial: Record<string, number>;
    steps: (
      | { write: { key: string; value: number } }
      | { deliver: StatePatch[] }
      | { expect: Record<string, number> }
    )[];
    expectedPushIds: string[];
  };
  wireFixtures: {
    unsignedJson: string;
    signedJson: string;
    hydratedJson: string;
    statePatchesJson: string;
    nestedEscapedJson: string;
    protoKeyJson: string;
  };
  v5WireFixtures: Record<string, string>;
  v5DeltaFixtures: {
    deletePatchJson: string;
    fieldsPatchJson: string;
    collectionPatchesJson: string;
  };
  invalidStatePatches: string[];
  invalidWireFrames: string[];
  invalidCollectionPatches: string[];
  wireSessionCases: WireSessionCase[];
  wireAuthorityCases: WireAuthorityCase[];
  checkpoints: string[];
  invalidCheckpoints: string[];
  errorRecoveryDiamond: {
    depth: number;
    initial: number;
    failValue: number;
    recoverValue: number;
    modulo: number;
    expectedInitialValue: number;
    expectedRecoveredValue: number;
    expectedRecoveredNodeEvals: number;
    expectedNotifications: number;
  };
  differentialFuzz: {
    seed: number;
    steps: number;
    expectedFinalAtoms: number[];
    expectedFinalComputeds: number[];
    expectedFinalCommitted: number[];
    expectedTotalNotifications: number;
    expectedTraceHash: string;
  };
}

interface CaseRow {
  id: number;
  v: number;
}
type CaseRowChange =
  | { op: 'upsert'; item: CaseRow }
  | { op: 'delete'; id: number }
  | { op: 'clear' };

function createCaseRows(scope: ReturnType<typeof createScope>, initial: CaseRow[]) {
  const rows = createTransactionalCollection<CaseRow, number>({
    scope,
    getId: (row) => row.id,
    compare: (a, b) => a.id - b.id,
    initial,
  });
  return {
    rows,
    change(changes: CaseRowChange[] = [], layer?: ReturnType<typeof createOptimisticLayer>): void {
      for (const change of changes) {
        if (change.op === 'upsert') rows.upsert(change.item, layer);
        else if (change.op === 'delete') rows.delete(change.id, layer);
        else rows.clear(layer);
      }
    },
  };
}

interface WireSessionCase {
  name: string;
  role: 'client' | 'server';
  initial: Record<string, unknown>;
  /** Initial rows of the collection `rows`, if there is one. */
  rows?: CaseRow[];
  sessionId?: string;
  /** What the peer supports, `ack` and `resume` by default. */
  capabilities?: WireCapability[];
  /** Capacity of the replay log, if there is one. */
  replayLog?: number;
  /** Sends changes of an object as `op: "fields"`. */
  fieldDeltas?: boolean;
  steps: {
    handshake?: true;
    resume?: true;
    write?: { key: string; value: unknown };
    /** Changes committed in one batch. */
    writeRows?: CaseRowChange[];
    /** Starts a layer adding to integers and sends `patches` and `rows` as its transaction. */
    optimistic?: {
      add: Record<string, number>;
      patches: { key: string; value: unknown }[];
      rows?: CaseRowChange[];
    };
    deliver?: object;
    /** Writes `value`, and delivers a frame before the write is sent. */
    unsent?: { key: string; value: unknown; deliver: object };
    /** `sent` lists the frames since it was last checked. */
    expect?: {
      state?: Record<string, unknown>;
      committed?: Record<string, unknown>;
      rows?: CaseRow[];
      committedRows?: CaseRow[];
      seq?: number;
      status?: string;
      sent?: object[];
    };
  }[];
}

function runWireSessionCase(tc: WireSessionCase): void {
  const scope = createScope();
  const atoms = new Map(
    Object.entries(tc.initial).map(([key, value]): [string, WritableSignal<unknown>] => [
      key,
      tc.fieldDeltas && typeof value === 'object'
        ? hydratable(createObjectStore(scope, value as Record<string, unknown>), key)
        : hydratable(key, value, { scope }),
    ]),
  );
  const table = createCaseRows(scope, tc.rows ?? []);
  const id = tc.role === 'client' ? 'cli' : 'srv';
  const sent: unknown[] = [];
  let deliver!: (frame: WireFrame) => void;
  let txSeq = 0;
  const session = createWireSession(
    scope,
    {
      send: (frame) => void sent.push(JSON.parse(encodeFrame(frame))),
      subscribe(onFrame) {
        deliver = onFrame;
        return () => {};
      },
    },
    {
      role: tc.role,
      peerId: id,
      createTxId: () => `${id}:${++txSeq}`,
      capabilities: tc.capabilities ?? ['ack', 'resume'],
      autoHandshake: false,
      ...(tc.sessionId !== undefined ? { sessionId: tc.sessionId } : {}),
      ...(tc.replayLog !== undefined ? { replayLog: new ReplayLog(tc.replayLog) } : {}),
      ...(tc.fieldDeltas !== undefined ? { fieldDeltas: tc.fieldDeltas } : {}),
      ...(tc.rows !== undefined ? { collections: { rows: table.rows } } : {}),
    },
  );
  tc.steps.forEach((step, i) => {
    const at = `${tc.name}, step ${i}`;
    if (step.handshake) session.handshake();
    if (step.resume) session.resume();
    if (step.write) atoms.get(step.write.key)!.set(step.write.value);
    if (step.optimistic) {
      const layer = createOptimisticLayer(scope);
      for (const [key, add] of Object.entries(step.optimistic.add)) {
        layer.update(atoms.get(key)!, (v) => (v as number) + add);
      }
      const { patches, rows } = step.optimistic;
      table.change(rows, layer);
      const options = rows && { collections: { rows } };
      session.sendOptimistic(layer, patches, options).ack.catch(() => {});
    }
    if (step.writeRows) batch(() => table.change(step.writeRows), scope);
    if (step.deliver) deliver(decodeFrame(JSON.stringify(step.deliver)));
    if (step.unsent) {
      const { key, value, deliver: frame } = step.unsent;
      batch(() => {
        atoms.get(key)!.set(value);
        deliver(decodeFrame(JSON.stringify(frame)));
      }, scope);
    }
    const expected = step.expect;
    if (!expected) return;
    if (expected.state) {
      const state = Object.fromEntries([...atoms].map(([key, a]) => [key, a.get()]));
      assert.deepStrictEqual(state, expected.state, at);
    }
    if (expected.committed) {
      assert.deepStrictEqual({ ...dehydrate(scope) }, expected.committed, at);
    }
    if (expected.rows) assert.deepStrictEqual([...table.rows], expected.rows, at);
    if (expected.committedRows) {
      assert.deepStrictEqual([...table.rows.rows()], expected.committedRows, at);
    }
    if (expected.seq !== undefined) assert.strictEqual(session.lastAppliedSeq, expected.seq, at);
    if (expected.status) assert.strictEqual(session.state, expected.status, at);
    if (expected.sent) assert.deepStrictEqual(sent.splice(0), expected.sent, at);
  });
  session.dispose();
}

interface WireAuthorityCase {
  name: string;
  initial: Record<string, unknown>;
  replaySize?: number;
  /** Name of the log, `1` by default. */
  logId?: string;
  /** What to start from, in the wire form. */
  restore?: object;
  /** Initial rows of the collection `rows`, if there is one. Its rows need an integer `v`. */
  rows?: CaseRow[];
  /** Keys that only take integers. */
  integers?: string[];
  /** Transactions to refuse, with the code. */
  reject?: Record<string, string>;
  /** Transactions for which something else is written. */
  commit?: Record<string, Record<string, unknown>>;
  /** Transactions that stay undecided until a step with `accept`. */
  hold?: string[];
  /** Undecided transactions that a connection may have. */
  maxUndecided?: number;
  steps: {
    write?: { key: string; value: unknown };
    /** `keys` are those that the peer may read and write, all by default. */
    connect?: { peer: string; keys?: string[] };
    disconnect?: string;
    deliver?: { peer: string; frame: object };
    /** Accepts a transaction of `hold` as it was sent. */
    accept?: string;
    /** What another authority would start from now, in the wire form. */
    checkpoint?: object;
    /** `sent` lists the frames for each peer since the last step with `sent`. */
    expect?: {
      seq?: number;
      state?: Record<string, unknown>;
      rows?: CaseRow[];
      sent?: Record<string, object[]>;
    };
  }[];
}

function decodeCaseRow(wire: unknown): CaseRow {
  if (!Number.isInteger((wire as CaseRow).v)) throw new TypeError('Expected an integer');
  return wire as CaseRow;
}

function runWireAuthorityCase(tc: WireAuthorityCase): void {
  const scope = createScope();
  const atoms = new Map(
    Object.entries(tc.initial).map(([key, value]) => [key, hydratable(key, value, { scope })]),
  );
  const { rows } = createCaseRows(scope, tc.rows ?? []);
  let txSeq = 0;
  const held = new Map<string, WireTransaction>();
  const authority = createWireAuthority(scope, {
    logId: tc.logId ?? '1',
    onError() {},
    validate: Object.fromEntries((tc.integers ?? []).map((key) => [key, Number.isInteger])),
    ...(tc.rows ? { collections: { rows: { collection: rows, decodeItem: decodeCaseRow } } } : {}),
    ...(tc.restore ? { restore: decodeCheckpoint(JSON.stringify(tc.restore)) } : {}),
    peerId: 'srv',
    capabilities: ['ack', 'resume', 'retry'],
    createTxId: () => `srv:${++txSeq}`,
    ...(tc.replaySize !== undefined ? { replaySize: tc.replaySize } : {}),
    ...(tc.maxUndecided !== undefined ? { maxUndecided: tc.maxUndecided } : {}),
    onTransaction(tx) {
      if (tc.hold?.includes(tx.txId)) {
        held.set(tx.txId, tx);
        return;
      }
      const code = tc.reject?.[tx.txId];
      const values = tc.commit?.[tx.txId];
      if (code !== undefined) tx.reject(code);
      else if (values) {
        tx.accept(() => {
          for (const [key, value] of Object.entries(values)) atoms.get(key)!.set(value);
        });
      } else tx.accept();
    },
  });
  const sent = new Map<string, unknown[]>();
  const peers = new Map<string, { dispose(): void; deliver(frame: WireFrame): void }>();
  tc.steps.forEach((step, i) => {
    const at = `${tc.name}, step ${i}`;
    if (step.write) atoms.get(step.write.key)!.set(step.write.value);
    if (step.connect) {
      const { peer: name, keys } = step.connect;
      let deliver!: (frame: WireFrame) => void;
      const handle = authority.connect(
        {
          send(frame) {
            const frames = sent.get(name) ?? [];
            sent.set(name, frames);
            frames.push(JSON.parse(encodeFrame(frame)));
          },
          subscribe(onFrame) {
            deliver = onFrame;
            return () => {};
          },
        },
        keys && { filter: (key) => keys.includes(key) },
      );
      peers.set(name, { dispose: () => handle.dispose(), deliver });
    }
    if (step.disconnect) peers.get(step.disconnect)!.dispose();
    if (step.deliver) {
      const { peer, frame } = step.deliver;
      peers.get(peer)!.deliver(decodeFrame(JSON.stringify(frame)));
    }
    if (step.accept) assert.ok(held.get(step.accept)!.accept(), at);
    if (step.checkpoint) {
      const taken: unknown = JSON.parse(encodeCheckpoint(authority.checkpoint()));
      assert.deepStrictEqual(taken, step.checkpoint, at);
    }
    const expected = step.expect;
    if (!expected) return;
    if (expected.seq !== undefined) assert.strictEqual(authority.headSeq, expected.seq, at);
    if (expected.state) assert.deepStrictEqual({ ...dehydrate(scope) }, expected.state, at);
    if (expected.rows) assert.deepStrictEqual([...rows], expected.rows, at);
    if (expected.sent) {
      for (const [name, frames] of Object.entries(expected.sent)) {
        assert.deepStrictEqual(sent.get(name) ?? [], frames, `${at}, ${name}`);
      }
      sent.clear();
    }
  });
  authority.dispose();
}

function modE(x: number, m: number): number {
  return ((x % m) + m) % m;
}

export function test20CrossLanguageConformanceSpec(): void {
  const specRaw = readFileSync(new URL('../../spec/conformance.json', import.meta.url), 'utf8');
  const crateCopyRaw = readFileSync(
    new URL('../../rust/crates/zwire/tests/conformance.json', import.meta.url),
    'utf8',
  );
  assert.strictEqual(
    crateCopyRaw.replace(/\r\n/g, '\n'),
    specRaw.replace(/\r\n/g, '\n'),
    'rust/crates/zwire/tests/conformance.json drifted from spec/conformance.json',
  );
  const spec = JSON.parse(specRaw) as ConformanceSpec;

  // 1. Optimistic Rebase & Surgical Rollback vectors
  for (const tc of spec.optimisticRebaseCases) {
    const scope = createScope();
    const a = atom(tc.initial, { scope: scope });
    const layers = new Map<string, OptimisticLayer>();

    for (const op of tc.ops) {
      if (op.op === 'layer_add') {
        const name = op.layer!;
        let layer = layers.get(name);
        if (layer === undefined) {
          layer = createOptimisticLayer(scope);
          layers.set(name, layer);
        }
        if (op.delta !== undefined) {
          const d = op.delta;
          layer.update(a, (v) => {
            if (v === op.reject) throw new Error('Rejected rebase');
            return v + d;
          });
        } else if (op.mul !== undefined) {
          const m = op.mul;
          layer.update(a, (v) => v * m);
        }
      } else if (op.op === 'server_set_fail') {
        assert.throws(() => a.set(op.value!), /Rejected rebase/);
      } else if (op.op === 'server_set') {
        a.set(op.value!);
      } else if (op.op === 'layer_revert') {
        layers.get(op.layer!)!.revert();
      } else if (op.op === 'layer_settle') {
        const sv = op.serverValue!;
        layers.get(op.layer!)!.settle(() => a.set(sv));
      } else if (op.op === 'layer_settle_fail') {
        const sv = op.serverValue!;
        assert.throws(() => {
          layers.get(op.layer!)!.settle(() => {
            a.set(sv);
            throw new Error('simulated server failure');
          });
        }, /simulated server failure/);
      } else if (op.op === 'assert') {
        assert.strictEqual(a.get(), op.expected, `conformance optimistic case '${tc.name}'`);
      }
    }
  }

  // 2. STM Draft Base Modes & Read-Set Conflict Detection vectors
  for (const tc of spec.stmDraftCases) {
    const scope = createScope();
    const a = atom(tc.initial, { scope: scope });
    const layer = createOptimisticLayer(scope);
    layer.update(a, (v) => v + tc.optimisticDelta);

    const committedDraft = createDraft(scope, { base: 'committed' });
    const effectiveDraft = createDraft(scope, { base: 'effective' });
    assert.strictEqual(
      committedDraft.get(a),
      tc.expectedCommittedRead,
      `conformance stm '${tc.name}' committed read`,
    );
    assert.strictEqual(
      effectiveDraft.get(a),
      tc.expectedEffectiveRead,
      `conformance stm '${tc.name}' effective read`,
    );
    effectiveDraft.discard();

    committedDraft.set(a, committedDraft.get(a) + tc.draftWriteDelta);
    // Concurrent server write invalidates committedDraft's read-set
    a.set(tc.concurrentServerWrite);
    assert.throws(
      () => committedDraft.commit({ verifyReads: true }),
      StmConflictError,
      `conformance stm '${tc.name}' conflict`,
    );
    assert.strictEqual(
      a.get(),
      tc.expectedAfterConflictEffective,
      `conformance stm '${tc.name}' effective value after conflict`,
    );

    // Clean verified commit succeeds and rebases active optimistic layer on top
    const cleanDraft = createDraft(scope, { base: 'committed' });
    cleanDraft.set(a, cleanDraft.get(a) + tc.draftWriteDelta);
    cleanDraft.commit({ verifyReads: true });
    assert.strictEqual(
      a.get(),
      tc.expectedAfterCleanCommitEffective,
      `conformance stm '${tc.name}' effective value after clean commit`,
    );
  }

  // Keyed drafts: only staged keys are committed, only keys that were read can conflict
  for (const tc of spec.stmKeyedDraftCases) {
    for (const kind of ['atoms', 'fields', 'object', 'deep'] as const) {
      const scope = createScope();
      const init = { ...tc.initial };
      const store = kind === 'deep' ? createDeepStore(scope, init) : createObjectStore(scope, init);
      const atoms = new Map(
        Object.entries(tc.initial).map(([k, v]) => [
          k,
          kind === 'atoms'
            ? atom(v, { scope })
            : 'field' in store && kind === 'fields'
              ? store.field(k)
              : focus(store, k),
        ]),
      );
      const draft = createDraft(scope);
      for (const k of tc.draftReads) assert.strictEqual(draft.get(atoms.get(k)!), tc.initial[k]);
      for (const [k, v] of Object.entries(tc.draftWrites)) {
        if (kind === 'atoms' || kind === 'fields') draft.set(atoms.get(k)!, v);
        else draft.run(() => store.setKey(k, v));
      }
      for (const [k, v] of Object.entries(tc.concurrentWrites)) atoms.get(k)!.set(v);
      const commit = () => draft.commit({ verifyReads: true });
      if (tc.expectedConflict) assert.throws(commit, StmConflictError, `${tc.name} (${kind})`);
      else commit();
      for (const [k, v] of Object.entries(tc.expected)) {
        assert.strictEqual(atoms.get(k)!.get(), v, `conformance stm keyed '${tc.name}' (${kind})`);
      }
    }
  }

  // 3. Deterministic Filtered + Sorted Top-K Collection vectors
  for (const tc of spec.collectionTopKCases) {
    const scope = createScope();
    const col = createQueryCollection<CollectionRow, number>({
      scope,
      getId: (r) => r.id,
      compare: (x, y) => y.score - x.score,
      filter: (r) => r.active && r.score >= tc.minScore,
      initial: tc.initial,
    });
    const topK = col.topK(tc.k);
    const window = col.range(tc.window.offset, tc.window.limit);
    assert.deepEqual(
      window.get().map((row) => row.id),
      tc.window.initialIds,
    );
    assert.deepStrictEqual(
      topK.get().map((r) => r.id),
      tc.expectedInitialTopK,
      `conformance collection '${tc.name}' initial topK`,
    );

    for (const m of tc.mutations) {
      if (m.op === 'upsert') col.upsert(m.item!);
      else if (m.op === 'delete') col.delete(m.id!);
    }

    assert.deepEqual(
      window.get().map((row) => row.id),
      tc.window.finalIds,
    );
    assert.deepStrictEqual(
      topK.get().map((r) => r.id),
      tc.expectedFinalTopK,
      `conformance collection '${tc.name}' final topK`,
    );
  }

  const scenario = spec.collectionTransaction;
  const market = createScope();
  const rows = createTransactionalCollection<ScoredRow>({
    scope: market,
    getId: ([id]) => id,
    compare: (a, b) => b[1] - a[1],
    initial: scenario.initial,
  });
  const ids = () => rows.getRange(0, 10).map(([id]) => id);
  const reservation = createOptimisticLayer(market);
  rows.delete(scenario.optimisticDelete, reservation);
  rows.upsert(scenario.optimisticInsert, reservation);
  assert.deepEqual(ids(), scenario.speculativeIds);
  const pending = createDraft(market);
  pending.run(() => rows.delete(scenario.draftDelete));
  rows.upsert(scenario.authoritativeUpsert);
  assert.throws(() => pending.commit({ verifyReads: true }), StmConflictError);
  assert.deepEqual(ids(), scenario.speculativeIds);
  reservation.revert();
  assert.deepEqual(ids(), scenario.revertedIds);
  const clean = createDraft(market);
  clean.run(() => rows.delete(scenario.draftDelete));
  clean.commit({ verifyReads: true });
  assert.deepEqual(ids(), scenario.committedIds);

  // Each settle in a batch commits or rolls back on its own
  for (const tc of spec.collectionSettleBatchCases) {
    const settleScope = createScope();
    const table = createTransactionalCollection<ScoredRow>({
      scope: settleScope,
      getId: ([id]) => id,
      compare: (a, b) => b[1] - a[1],
      initial: tc.initial,
    });
    batch(() => {
      for (const step of tc.settles) {
        const run = () =>
          createOptimisticLayer(settleScope).settle(() => {
            for (const row of step.upsert) table.upsert(row);
            for (const id of step.delete) table.delete(id);
            if (step.fail) throw new Error('settle rejected');
          });
        if (step.fail) assert.throws(run, /settle rejected/);
        else run();
      }
    }, settleScope);
    assert.deepEqual(table.getRange(0, 10), tc.expected, `conformance settle batch '${tc.name}'`);
  }

  // Deleted keys stay out of snapshots until they are written again, with or without a bridge
  for (const tc of spec.deletedKeyCases) {
    for (const mode of ['client', 'ssr'] as const) {
      for (const bridged of [false, true]) {
        for (const kind of ['atom', 'field'] as const) {
          const scope = createScope({ mode });
          const store = createObjectStore<Record<string, number | undefined>>(scope, {});
          const signals = new Map<string, WritableSignal<any>>();
          const register = (key: string, value: number): void => {
            if (kind === 'field') store.setKey(key, value);
            signals.set(
              key,
              kind === 'atom'
                ? hydratable(key, value, { scope })
                : hydratable(store.field(key), key),
            );
          };
          for (const [key, value] of Object.entries(tc.initial)) register(key, value);
          const link = bridged
            ? createSyncBridge(scope, { push() {}, subscribe: () => () => {} })
            : undefined;
          for (const step of tc.steps) {
            if (step.delete !== undefined) deleteKeyed(scope, step.delete);
            if (step.write) signals.get(step.write.key)!.set(step.write.value);
            if (step.register) register(step.register.key, step.register.value);
            if (step.hydrate) hydrate(scope, step.hydrate);
            if (step.failedSettle) {
              const { key, value } = step.failedSettle;
              assert.throws(
                () =>
                  createOptimisticLayer(scope).settle(() => {
                    signals.get(key)!.set(value);
                    throw new Error('settle rejected');
                  }),
                /settle rejected/,
              );
            }
            if (step.expect) {
              const label = `conformance deleted key '${tc.name}' (${kind}, ${mode}, ${bridged ? 'bridge' : 'no bridge'})`;
              assert.deepEqual(dehydrate(scope), step.expect, label);
            }
          }
          link?.dispose();
        }
      }
    }
  }

  const replayScope = createScope();
  const replay = spec.bridgeReplay;
  const atoms = new Map(
    Object.entries(replay.initial).map(([key, value]) => [
      key,
      hydratable(key, value, { scope: replayScope }),
    ]),
  );
  const pushed: string[] = [];
  let deliver!: (batch: readonly StatePatch[]) => void;
  let sequence = 0;
  const bridge = createSyncBridge(
    replayScope,
    {
      push(patches) {
        pushed.push(patches[0]!.txId);
      },
      subscribe(callback) {
        deliver = callback;
        return () => {};
      },
    },
    { createTxId: () => `client:${++sequence}` },
  );
  for (const step of replay.steps) {
    if ('write' in step) atoms.get(step.write.key)!.set(step.write.value);
    else if ('deliver' in step) deliver(step.deliver);
    else assert.deepEqual({ ...dehydrate(replayScope) }, step.expect);
  }
  assert.deepEqual(pushed, replay.expectedPushIds);
  bridge.dispose();

  // 4. Wire JSON fixtures parity with Rust `zwire-protocol`
  const scope = createScope();
  hydrate(scope, JSON.parse(spec.wireFixtures.hydratedJson) as Record<string, unknown>);
  const count = hydratable('count', 0, { scope });
  const enabled = hydratable('enabled', false, { scope });
  const user = hydratable('user', '', { scope });
  assert.strictEqual(count.get(), 42);
  assert.strictEqual(enabled.get(), true);
  assert.strictEqual(user.get(), 'Ada');

  // Sort keys to match Rust deterministic JSON output
  const dehydrated = dehydrate(scope);
  const sortedKeys = Object.keys(dehydrated).toSorted();
  const normalized: Record<string, unknown> = {};
  for (const k of sortedKeys) normalized[k] = dehydrated[k];
  assert.strictEqual(JSON.stringify(normalized), spec.wireFixtures.hydratedJson);

  const unsignedScope = createScope();
  hydrate(unsignedScope, JSON.parse(spec.wireFixtures.unsignedJson) as Record<string, unknown>);
  const firstString = hydratable('firstString', '', { scope: unsignedScope });
  const max = hydratable('max', '', { scope: unsignedScope });
  const safe = hydratable('safe', 0, { scope: unsignedScope });
  const upper = hydratable('upper', '', { scope: unsignedScope });
  assert.strictEqual(BigInt(firstString.get()), 2n ** 53n);
  assert.strictEqual(BigInt(max.get()), 2n ** 64n - 1n);
  assert.strictEqual(safe.get(), Number.MAX_SAFE_INTEGER);
  assert.strictEqual(BigInt(upper.get()), 2n ** 63n);
  assert.strictEqual(JSON.stringify(dehydrate(unsignedScope)), spec.wireFixtures.unsignedJson);

  const signedScope = createScope();
  hydrate(signedScope, JSON.parse(spec.wireFixtures.signedJson) as Record<string, unknown>);
  const aboveSafe = hydratable('aboveSafe', '', { scope: signedScope });
  const belowSafe = hydratable('belowSafe', '', { scope: signedScope });
  const sMax = hydratable('max', '', { scope: signedScope });
  const maxSafe = hydratable('maxSafe', 0, { scope: signedScope });
  const sMin = hydratable('min', '', { scope: signedScope });
  const minSafe = hydratable('minSafe', 0, { scope: signedScope });
  assert.strictEqual(BigInt(aboveSafe.get()), 2n ** 53n);
  assert.strictEqual(BigInt(belowSafe.get()), -(2n ** 53n));
  assert.strictEqual(BigInt(sMax.get()), (1n << 63n) - 1n);
  assert.strictEqual(maxSafe.get(), Number.MAX_SAFE_INTEGER);
  assert.strictEqual(BigInt(sMin.get()), -(1n << 63n));
  assert.strictEqual(minSafe.get(), Number.MIN_SAFE_INTEGER);
  assert.strictEqual(JSON.stringify(dehydrate(signedScope)), spec.wireFixtures.signedJson);

  const patches = JSON.parse(spec.wireFixtures.statePatchesJson) as StatePatch[];
  assert.strictEqual(patches.length, 2);
  assert.strictEqual(patches[0]!.key, 'count');
  assert.strictEqual(patches[0]!.origin, 'remote');
  assert.strictEqual(patches[0]!.txId, 'srv_1');
  assert.strictEqual(patches[0]!.value, 99);
  assert.strictEqual(patches[1]!.key, 'user');
  assert.strictEqual(patches[1]!.value, 'Grace');

  // Nested escaped & unicode JSON wire round-trip parity
  const nestedScope = createScope();
  hydrate(nestedScope, JSON.parse(spec.wireFixtures.nestedEscapedJson) as Record<string, unknown>);
  const arr = hydratable<unknown[]>('arr', [], { scope: nestedScope });
  const meta = hydratable<Record<string, unknown>>('meta', {}, { scope: nestedScope });
  const unicode = hydratable('unicode', '', { scope: nestedScope });
  assert.deepStrictEqual(arr.get(), [0, -7, true, false, null, 'line\n"q"']);
  assert.deepStrictEqual(meta.get(), { empty: {}, ok: true });
  assert.strictEqual(unicode.get(), '한글/Ω');
  const nestedOut = dehydrate(nestedScope);
  const nestedNorm: Record<string, unknown> = {};
  for (const k of Object.keys(nestedOut).toSorted()) nestedNorm[k] = nestedOut[k];
  assert.strictEqual(JSON.stringify(nestedNorm), spec.wireFixtures.nestedEscapedJson);

  // __proto__ key safety & negative StatePatch schema rejection
  {
    const protoScope = createScope();
    hydrate(protoScope, JSON.parse(spec.wireFixtures.protoKeyJson) as Record<string, unknown>);
    const safeAtom = hydratable('safe', 0, { scope: protoScope });
    const protoAtom = hydratable<Record<string, unknown>>('__proto__', {}, { scope: protoScope });
    assert.strictEqual(safeAtom.get(), 1);
    assert.deepStrictEqual(protoAtom.get(), { polluted: true });
    assert.strictEqual(({} as Record<string, unknown>).polluted, undefined);
    const out = dehydrate(protoScope);
    assert.strictEqual(Object.hasOwn(out, '__proto__'), true);
    assert.strictEqual(Object.getPrototypeOf(out), Object.prototype);
  }
  for (const bad of spec.invalidStatePatches) {
    assert.throws(() => decodePatches(JSON.parse(bad)));
  }

  // v5 WireFrame canonical round-trip & negative validation
  for (const [name, json] of Object.entries(spec.v5WireFixtures)) {
    const decoded = decodeFrame(json);
    assert.strictEqual(encodeFrame(decoded), json, `v5 fixture round-trip mismatch for '${name}'`);
    const auto = decodeWireMessage(json);
    assert.strictEqual(auto.version, 5);
  }
  for (const bad of spec.invalidWireFrames) {
    assert.throws(() => decodeFrame(bad), `expected invalid v5 WireFrame to be rejected: ${bad}`);
  }

  // v5 session recovery and settlement
  for (const tc of spec.wireSessionCases) runWireSessionCase(tc);
  for (const tc of spec.wireAuthorityCases) runWireAuthorityCase(tc);
  for (const json of spec.checkpoints) {
    assert.strictEqual(encodeCheckpoint(decodeCheckpoint(json)), json);
  }
  for (const json of spec.invalidCheckpoints) assert.throws(() => decodeCheckpoint(json), json);

  // v5 Delta & CollectionPatch canonical round-trip & negative validation
  {
    const delDecoded = decodePatches(JSON.parse(spec.v5DeltaFixtures.deletePatchJson));
    assert.strictEqual(delDecoded.length, 1);
    assert.strictEqual(delDecoded[0]!.op, 'delete');

    const fieldsDecoded = decodePatches(JSON.parse(spec.v5DeltaFixtures.fieldsPatchJson));
    assert.strictEqual(fieldsDecoded.length, 1);
    assert.strictEqual(fieldsDecoded[0]!.op, 'fields');
    assert.deepStrictEqual(fieldsDecoded[0]!.deletes, ['nickname']);
    assert.deepStrictEqual(fieldsDecoded[0]!.fields, { bio: null, score: 42 });

    const colDecoded = decodeCollectionPatches(spec.v5DeltaFixtures.collectionPatchesJson);
    assert.strictEqual(
      encodeCollectionPatches(colDecoded),
      spec.v5DeltaFixtures.collectionPatchesJson,
    );
    for (const badCol of spec.invalidCollectionPatches) {
      assert.throws(
        () => decodeCollectionPatches(badCol),
        `expected invalid CollectionPatch to be rejected: ${badCol}`,
      );
    }
  }

  // 5. Error-Recovery Deep Diamond Conformance (v4)
  {
    const dia = spec.errorRecoveryDiamond;
    const diaScope = createScope();
    const root = atom(dia.initial, { scope: diaScope });
    let evals = 0;
    const errNode = computed(
      () => {
        evals++;
        const v = root.get();
        if (v === dia.failValue) throw new Error('conformance-diamond-boom');
        return v;
      },
      { scope: diaScope },
    );
    let prev = errNode;
    for (let i = 0; i < dia.depth; i++) {
      const p = prev;
      const left = computed(
        () => {
          evals++;
          return (p.get() + 1) % dia.modulo;
        },
        { scope: diaScope },
      );
      const right = computed(
        () => {
          evals++;
          return (p.get() + 2) % dia.modulo;
        },
        { scope: diaScope },
      );
      prev = computed(
        () => {
          evals++;
          return (left.get() + right.get()) % dia.modulo;
        },
        { scope: diaScope },
      );
    }
    assert.strictEqual(prev.get(), dia.expectedInitialValue);
    let notifications = 0;
    let lastNotified = prev.get();
    const stop = prev.subscribe((v) => {
      notifications++;
      lastNotified = v;
    });
    assert.throws(() => root.set(dia.failValue), /conformance-diamond-boom/);
    evals = 0;
    notifications = 0;
    root.set(dia.recoverValue);
    assert.strictEqual(evals, dia.expectedRecoveredNodeEvals);
    assert.strictEqual(prev.get(), dia.expectedRecoveredValue);
    assert.strictEqual(lastNotified, dia.expectedRecoveredValue);
    assert.strictEqual(notifications, dia.expectedNotifications);
    stop();
  }

  // 6. Cross-Language Shared-Seed Differential Fuzz Conformance (v4)
  {
    const fuzz = spec.differentialFuzz;
    let state = fuzz.seed >>> 0;
    const rng = (): number => {
      state ^= state << 13;
      state ^= state >>> 17;
      state ^= state << 5;
      return state >>> 0;
    };
    let traceHash = 0xcbf29ce484222325n;
    const mix = (v: number): void => {
      const u = BigInt.asUintN(64, BigInt(v));
      traceHash = ((traceHash ^ u) * 0x100000001b3n) & 0xffffffffffffffffn;
    };

    const fuzzScope = createScope();
    const committed = [1, 2, 3, 4, 0, 1];
    const fAtoms = committed.map((v) => atom(v, { scope: fuzzScope }));
    const layers: Array<{
      layer: OptimisticLayer;
      intents: Array<{ atomIdx: number; kind: 'add' | 'mul'; arg: number }>;
    }> = [];
    const oracleEff = (idx: number): number => {
      let val = committed[idx]!;
      for (const l of layers) {
        for (const it of l.intents) {
          if (it.atomIdx === idx) val = it.kind === 'add' ? val + it.arg : val * it.arg || 0;
        }
      }
      return val;
    };

    const c0 = computed(() => fAtoms[0]!.get() + fAtoms[1]!.get(), { scope: fuzzScope });
    const c1 = computed(() => fAtoms[1]!.get() * 2 - fAtoms[2]!.get(), { scope: fuzzScope });
    const c2 = computed(() => (fAtoms[2]!.get() + fAtoms[3]!.get()) & 3, { scope: fuzzScope });
    const c3 = computed(
      () => (modE(fAtoms[4]!.get(), 2) === 0 ? fAtoms[0]!.get() : fAtoms[3]!.get()),
      { scope: fuzzScope },
    );
    const c4 = computed(() => c0.get() + c1.get(), { scope: fuzzScope });
    const c5 = computed(
      () => (modE(fAtoms[5]!.get(), 2) === 0 ? c0.get() + c2.get() : c1.get() + c3.get()),
      { scope: fuzzScope },
    );
    const c6 = computed(() => (c2.get() >= 2 ? c3.get() * 3 : c0.get() - c3.get()), {
      scope: fuzzScope,
    });
    const c7 = computed(() => modE(c4.get() + c5.get(), 7), { scope: fuzzScope });
    const c8 = computed(() => fAtoms[0]!.get() * 3, { scope: fuzzScope });
    const c9 = computed(() => c8.get() + 7, { scope: fuzzScope });
    const c10 = computed(
      () => {
        const sel = fAtoms[4]!.get();
        return modE(sel, 3) === 0 ? sel : sel + fAtoms[0]!.get() + c9.get();
      },
      { scope: fuzzScope },
    );
    const c11 = computed(() => (modE(c9.get(), 2) === 0 ? c9.get() : c9.get() + c10.get()), {
      scope: fuzzScope,
    });
    const fComputeds = [c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11];

    const oracleComputeds = (): number[] => {
      const a0 = oracleEff(0);
      const a1 = oracleEff(1);
      const a2 = oracleEff(2);
      const a3 = oracleEff(3);
      const a4 = oracleEff(4);
      const a5 = oracleEff(5);
      const o0 = a0 + a1;
      const o1 = a1 * 2 - a2;
      const o2 = (a2 + a3) & 3;
      const o3 = modE(a4, 2) === 0 ? a0 : a3;
      const o4 = o0 + o1;
      const o5 = modE(a5, 2) === 0 ? o0 + o2 : o1 + o3;
      const o6 = o2 >= 2 ? o3 * 3 : o0 - o3;
      const o7 = modE(o4 + o5, 7);
      const o8 = a0 * 3;
      const o9 = o8 + 7;
      const o10 = modE(a4, 3) === 0 ? a4 : a4 + a0 + o9;
      const o11 = modE(o9, 2) === 0 ? o9 : o9 + o10;
      return [o0, o1, o2, o3, o4, o5, o6, o7, o8, o9, o10, o11];
    };

    const subs: Array<{ unsub: () => void; lastSeen: number } | undefined> = Array.from(
      { length: 12 },
      () => undefined,
    );
    const subCalls: number[] = Array.from({ length: 12 }, () => 0);

    const verifyStep = (step: number): void => {
      const exp = oracleComputeds();
      mix(step);
      for (let i = 0; i < 6; i++) {
        const av = fAtoms[i]!.get();
        assert.strictEqual(av, oracleEff(i));
        mix(av);
      }
      for (let i = 0; i < 12; i++) {
        const cv = fComputeds[i]!.get();
        assert.strictEqual(cv, exp[i]);
        const sub = subs[i];
        if (sub !== undefined) assert.strictEqual(sub.lastSeen, exp[i]);
        mix(cv);
      }
      const cd = createDraft(fuzzScope, { base: 'committed' });
      for (let i = 0; i < 6; i++) {
        const commVal = cd.get(fAtoms[i]!);
        assert.strictEqual(commVal, committed[i]);
        mix(commVal);
      }
      cd.discard();
      for (let i = 0; i < 12; i++) mix(subCalls[i]!);
    };

    for (let step = 0; step < fuzz.steps; step++) {
      const action = rng() % 12;
      if (action <= 2) {
        const idx = rng() % 6;
        const val = (rng() % 21) - 10;
        committed[idx] = val;
        fAtoms[idx]!.set(val);
      } else if (action <= 4) {
        const before = subCalls.slice();
        const writes = 2 + (rng() % 4);
        batch(() => {
          for (let w = 0; w < writes; w++) {
            const idx = rng() % 6;
            const val = (rng() % 21) - 10;
            committed[idx] = val;
            fAtoms[idx]!.set(val);
          }
        }, fuzzScope);
        for (let i = 0; i < 12; i++) {
          if (subs[i] !== undefined) assert.ok(subCalls[i]! - before[i]! <= 1);
        }
      } else if (action <= 6) {
        const idx = rng() % 12;
        const curSub = subs[idx];
        if (curSub !== undefined) {
          curSub.unsub();
          subs[idx] = undefined;
        } else {
          const stateSub = { unsub: (): void => {}, lastSeen: fComputeds[idx]!.get() };
          stateSub.unsub = fComputeds[idx]!.subscribe((v) => {
            stateSub.lastSeen = v;
            subCalls[idx] = subCalls[idx]! + 1;
          });
          subs[idx] = stateSub;
        }
      } else if (action === 7 && layers.length < 4) {
        const layer = createOptimisticLayer(fuzzScope);
        const intents: Array<{ atomIdx: number; kind: 'add' | 'mul'; arg: number }> = [];
        const n = 1 + (rng() % 2);
        for (let i = 0; i < n; i++) {
          const atomIdx = rng() % 4;
          if ((rng() & 1) === 0) {
            const arg = (rng() % 7) - 3;
            intents.push({ atomIdx, kind: 'add', arg });
            layer.update(fAtoms[atomIdx]!, (v) => v + arg);
          } else {
            const arg = (rng() % 3) - 1;
            intents.push({ atomIdx, kind: 'mul', arg });
            layer.update(fAtoms[atomIdx]!, (v) => v * arg || 0);
          }
        }
        layers.push({ layer, intents });
      } else if (action === 8 && layers.length > 0) {
        const pick = rng() % layers.length;
        layers.splice(pick, 1)[0]!.layer.revert();
      } else if (action === 9 && layers.length > 0) {
        const pick = rng() % layers.length;
        const target = layers.splice(pick, 1)[0]!;
        const shouldFail = (rng() & 3) === 0;
        const updates: Array<[number, number]> = [];
        const seen = new Set<number>();
        for (const it of target.intents) {
          if (!seen.has(it.atomIdx)) {
            seen.add(it.atomIdx);
            updates.push([it.atomIdx, (rng() % 15) - 7]);
          }
        }
        if (shouldFail) {
          assert.throws(() => {
            target.layer.settle(() => {
              for (const [idx, val] of updates) fAtoms[idx]!.set(val);
              throw new Error('fuzz-settle-fail');
            });
          }, /fuzz-settle-fail/);
        } else {
          target.layer.settle(() => {
            for (const [idx, val] of updates) {
              committed[idx] = val;
              fAtoms[idx]!.set(val);
            }
          });
        }
      } else {
        const baseMode = (rng() & 1) === 0 ? 'committed' : 'effective';
        const readIdx = rng() % 6;
        const writeIdx = rng() % 4;
        const nextVal = (rng() % 21) - 10;
        const d = createDraft(fuzzScope, { base: baseMode });
        assert.strictEqual(
          d.get(fAtoms[readIdx]!),
          baseMode === 'committed' ? committed[readIdx] : oracleEff(readIdx),
        );
        d.set(fAtoms[writeIdx]!, nextVal);
        const conflict = (rng() & 3) === 0;
        const zeroed = layers.some((l) =>
          l.intents.some((it) => it.atomIdx === readIdx && it.kind === 'mul' && it.arg === 0),
        );
        if (conflict && !(baseMode === 'effective' && zeroed)) {
          const nv = committed[readIdx]! + 1;
          committed[readIdx] = nv;
          fAtoms[readIdx]!.set(nv);
          assert.throws(() => d.commit({ verifyReads: true }), StmConflictError);
        } else if ((rng() & 7) === 0) {
          d.discard();
        } else {
          d.commit({ verifyReads: true });
          committed[writeIdx] = nextVal;
        }
      }
      verifyStep(step);
    }

    while (layers.length > 0) layers.pop()!.layer.revert();
    verifyStep(fuzz.steps);
    for (let i = 0; i < 12; i++) {
      subs[i]?.unsub();
      subs[i] = undefined;
    }
    verifyStep(fuzz.steps + 1);

    assert.deepStrictEqual(
      fAtoms.map((a) => a.get()),
      fuzz.expectedFinalAtoms,
    );
    assert.deepStrictEqual(
      fComputeds.map((c) => c.get()),
      fuzz.expectedFinalComputeds,
    );
    assert.deepStrictEqual(committed, fuzz.expectedFinalCommitted);
    assert.strictEqual(
      subCalls.reduce((acc, n) => acc + n, 0),
      fuzz.expectedTotalNotifications,
    );
    assert.strictEqual(`0x${traceHash.toString(16).padStart(16, '0')}`, fuzz.expectedTraceHash);
  }
}
