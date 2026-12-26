import { execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';
import zlib from 'node:zlib';
import { rolldown } from 'rolldown';

import {
  createCollection,
  createQueryCollection,
  createTransactionalCollection,
} from '../packages/core/src/collections/index.ts';
import {
  atom as zwireAtom,
  batch as zwireBatch,
  computed as zwireComputed,
  createScope as createZwireScope,
  subscribe as zwireSubscribe,
} from '../packages/core/src/index.ts';
import { createObjectStore as createZwireObjectStore } from '../packages/core/src/store/index.ts';
import {
  createAtomMap as createZwireAtomMap,
  focus as zwireFocus,
} from '../packages/core/src/optics/index.ts';
import {
  createSyncBridge,
  dehydrate as zwireDehydrate,
  encodeFrame,
  hydratable,
  hydrate as zwireHydrate,
} from '../packages/core/src/protocol/index.ts';
import {
  createDraft as createZwireDraft,
  createOptimisticLayer as createZwireOptimisticLayer,
} from '../packages/core/src/tx/index.ts';
import type { AtomMap } from '../packages/core/src/optics/index.ts';
import type { ReactiveScope } from '../packages/core/src/index.ts';
import type {
  BenchScope,
  CandidateCapabilities,
  CandidateModule,
  CollectionHandle,
  ObjectStoreHandle,
  OptimisticLayerHandle,
  ReadableSignal,
  RowRecord,
  WritableSignal,
} from './contract.ts';

const __filename = fileURLToPath(import.meta.url);
const BENCH_DIR = path.dirname(__filename);
const ROOT_DIR = path.resolve(BENCH_DIR, '..');

// ============================================================================
// Cross-Engine Runtime, GC & Heap Primitives (V8 + JSC Safe)
// ============================================================================

interface BunGlobal {
  version?: string;
  revision?: string;
  gc?: (sync?: boolean) => void;
}

interface JscHeapStats {
  heapSize: number;
  objectCount: number;
}

const BUN_OBJ = (globalThis as { Bun?: BunGlobal }).Bun;
const IS_BUN = BUN_OBJ !== undefined;

let jscHeapStats: (() => JscHeapStats) | undefined;
if (IS_BUN) {
  const jscModName = 'bun:jsc';
  const jscMod = (await import(jscModName)) as { heapStats: () => JscHeapStats };
  jscHeapStats = jscMod.heapStats;
}

export function forceGC(): void {
  if (BUN_OBJ !== undefined && typeof BUN_OBJ.gc === 'function') {
    BUN_OBJ.gc(true);
    BUN_OBJ.gc(true);
    return;
  }
  const gcFn = (globalThis as { gc?: () => void }).gc;
  if (typeof gcFn === 'function') {
    gcFn();
    gcFn();
  } else {
    throw new Error('GC unavailable: run Node with --expose-gc or run under Bun');
  }
}

// On Bun 1.3.x, process.memoryUsage().heapUsed returns stale 0 delta across Bun.gc(true).
// Must read bun:jsc heapStats().heapSize (and objectCount) under JavaScriptCore.
export function getLiveHeapBytes(): number {
  return jscHeapStats !== undefined ? jscHeapStats().heapSize : process.memoryUsage().heapUsed;
}

export function getLiveObjectCount(): number | undefined {
  return jscHeapStats !== undefined ? jscHeapStats().objectCount : undefined;
}

// V8 ECMA-262 §9.9 [[KeptAlive]] prevents WeakRef collection in the same turn.
// Cross macrotask boundary twice with double forceGC().
export async function flushKeptObjectsAndGC(): Promise<void> {
  await new Promise<void>((resolve) => setTimeout(resolve, 0));
  forceGC();
  await new Promise<void>((resolve) => setTimeout(resolve, 0));
  forceGC();
}

// ============================================================================
// Extended Precision Scope & Target Adapters
// ============================================================================

interface PrecisionScope extends BenchScope {
  createAtomMap?<K, V>(createInitial: (key: K) => V): AtomMap<K, V>;
  focus?<T extends object, V = unknown>(
    root: WritableSignal<T>,
    ...path: readonly (string | number)[]
  ): WritableSignal<V>;
}

interface PrecisionCandidateModule extends CandidateModule {
  createScope(options?: { mode?: 'client' | 'ssr' }): PrecisionScope;
}

function compareRowsDesc(a: RowRecord, b: RowRecord): number {
  const diff = b.score - a.score;
  return diff !== 0 ? diff : a.id - b.id;
}

class ZwireCollectionAdapter implements CollectionHandle {
  readonly _col: ReturnType<typeof createCollection<RowRecord, number>>;

  constructor(scope: ReactiveScope, initial: RowRecord[]) {
    this._col = createCollection<RowRecord, number>({
      scope,
      getId: (r) => r.id,
      compare: compareRowsDesc,
      filter: (r) => r.active,
      initial,
    });
  }

  updateRow(id: number, patch: Partial<RowRecord>): void {
    this._col.update(id, (prev) => {
      const nextScore = patch.score !== undefined ? patch.score : prev.score;
      const nextActive = patch.active !== undefined ? patch.active : prev.active;
      if (nextScore === prev.score && nextActive === prev.active) return prev;
      return { id: prev.id, score: nextScore, active: nextActive };
    });
  }

  insertRow(row: RowRecord): void {
    this._col.insert(row);
  }

  getTopK(threshold: number, k: number): RowRecord[] {
    return this._col.getTopK(k, { filter: (r) => r.score >= threshold }) as RowRecord[];
  }

  subscribeTopK(threshold: number, k: number, listener: (rows: RowRecord[]) => void): () => void {
    return this._col.subscribeTopK(
      k,
      (rows) => {
        listener(rows as RowRecord[]);
      },
      { filter: (r) => r.score >= threshold },
    );
  }
}

class ZwireBenchScope implements PrecisionScope {
  readonly _sc: ReactiveScope;

  constructor(options?: { mode?: 'client' | 'ssr' }) {
    this._sc = createZwireScope(options);
  }

  atom<T>(
    initial: T,
    options?: { equals?: (a: T, b: T) => boolean; key?: string },
  ): WritableSignal<T> {
    return zwireAtom(initial, options ? { ...options, scope: this._sc } : { scope: this._sc });
  }

  computed<T>(
    fn: (prev?: T) => T,
    options?: { equals?: (a: T, b: T) => boolean },
  ): ReadableSignal<T> {
    return zwireComputed(fn, options ? { ...options, scope: this._sc } : { scope: this._sc });
  }

  subscribe<T>(sig: ReadableSignal<T>, listener: (val: T) => void): () => void {
    return zwireSubscribe(sig, listener, this._sc);
  }

  batch<R>(fn: () => R): R {
    return zwireBatch(fn, this._sc);
  }

  createObjectStore<T extends Record<string, any>>(initial: T): ObjectStoreHandle<T> {
    return createZwireObjectStore(this._sc, initial);
  }

  createAtomMap<K, V>(createInitial: (key: K) => V): AtomMap<K, V> {
    return createZwireAtomMap(this._sc, createInitial);
  }

  focus<T extends object, V = unknown>(
    root: WritableSignal<T>,
    ...path: readonly (string | number)[]
  ): WritableSignal<V> {
    return zwireFocus<T, V>(root, ...path);
  }

  createOptimisticLayer(): OptimisticLayerHandle {
    return createZwireOptimisticLayer(this._sc);
  }

  createDraft() {
    return createZwireDraft(this._sc);
  }

  dehydrate(): Record<string, unknown> {
    return zwireDehydrate(this._sc);
  }

  hydrate(data: Record<string, unknown>): void {
    zwireHydrate(this._sc, data);
  }

  createCollection(initial: RowRecord[]): CollectionHandle {
    return new ZwireCollectionAdapter(this._sc, initial);
  }
}

const ZWIRE_CAPABILITIES: CandidateCapabilities = {
  ssrIsolated: true,
  exceptionSafeFlush: true,
  undefinedSetSafe: true,
  fineGrainedObjectStore: true,
  optimisticRebase: true,
  stmReadVerify: true,
  incrementalCollection: true,
  tc39Aligned: true,
};

const zwireCandidate: PrecisionCandidateModule = {
  id: 'zwire',
  name: '@zwire/core (Modular Scoped Core)',
  architecture: 'Scoped intrusive push-pull core + modular subpaths (tx/collections/protocol/store/optics)',
  coreEntryFile: '../packages/core/src/index.ts',
  capabilities: ZWIRE_CAPABILITIES,
  createScope(options?: { mode?: 'client' | 'ssr' }): PrecisionScope {
    return new ZwireBenchScope(options);
  },
};

interface TargetEntry {
  id: string;
  file?: string;
  exportName?: string;
}

const DEFAULT_TARGETS: TargetEntry[] = [
  { id: 'zwire' },
  { id: 'tanstack-atom', file: './tanstack.ts', exportName: 'tanstackAtomCandidate' },
  { id: 'tanstack-store', file: './tanstack.ts', exportName: 'tanstackStoreCandidate' },
];

const ALL_TARGETS: TargetEntry[] = [...DEFAULT_TARGETS];

async function loadTarget(id: string): Promise<PrecisionCandidateModule> {
  if (id === 'zwire') return zwireCandidate;
  const entry = ALL_TARGETS.find((c) => c.id === id);
  if (!entry || !entry.file || !entry.exportName) {
    throw new Error(`Unknown target id: ${id}`);
  }
  const mod = (await import(entry.file)) as Record<string, unknown>;
  const cand = mod[entry.exportName] as PrecisionCandidateModule | undefined;
  if (!cand) throw new Error(`Export ${entry.exportName} missing in ${entry.file}`);
  return cand;
}

// ============================================================================
// Utilities: Deterministic PRNG, Quantile Stats, 15-Run Precision Harness
// ============================================================================

let GLOBAL_SINK = 0;

function makeRng(seed: number): () => number {
  let s = seed | 0;
  return () => {
    s = (s + 0x6d2b79f5) | 0;
    let t = Math.imul(s ^ (s >>> 15), 1 | s);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function round(n: number, digits = 2): number {
  const p = 10 ** digits;
  return Math.round(n * p) / p;
}

function quantile(sorted: number[], q: number): number {
  if (sorted.length === 0) return 0;
  if (sorted.length === 1) return sorted[0]!;
  const pos = (sorted.length - 1) * q;
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  const frac = pos - lo;
  return sorted[lo]! + (sorted[hi]! - sorted[lo]!) * frac;
}

function mean(values: number[]): number {
  let sum = 0;
  for (let i = 0; i < values.length; i++) sum += values[i]!;
  return sum / values.length;
}

function stddev(values: number[], avg: number): number {
  if (values.length <= 1) return 0;
  let acc = 0;
  for (let i = 0; i < values.length; i++) {
    const d = values[i]! - avg;
    acc += d * d;
  }
  return Math.sqrt(acc / (values.length - 1));
}

interface PrecisionTimingResult {
  runs: number;
  opsPerRun: number;
  warmupRuns: number;
  warmupMs: number;
  runsMs: number[];
  medianNs: number;
  p95Ns: number;
  p25Ns: number;
  p75Ns: number;
  iqrNs: number;
  minNs: number;
  maxNs: number;
  meanNs: number;
  stddevNs: number;
  covPct: number;
  medianUs: number;
  p95Us: number;
  iqrUs: number;
  medianMs: number;
  p95Ms: number;
  iqrMs: number;
  opsPerSec: number;
}

function measurePrecision(
  opsPerRun: number,
  runOnce: () => number,
  options?: { minWarmupMs?: number; minWarmupRuns?: number; measuredRuns?: number },
): PrecisionTimingResult {
  const minWarmupMs = options?.minWarmupMs ?? 150;
  const minWarmupRuns = options?.minWarmupRuns ?? 5;
  const measuredRuns = options?.measuredRuns ?? 15;

  let warmupRuns = 0;
  const warmStart = performance.now();
  while (warmupRuns < minWarmupRuns || performance.now() - warmStart < minWarmupMs) {
    GLOBAL_SINK = (GLOBAL_SINK + (runOnce() | 0)) | 0;
    warmupRuns++;
  }
  const warmupMs = performance.now() - warmStart;

  const runsMsRaw: number[] = new Array(measuredRuns);
  const nsPerOpRaw: number[] = new Array(measuredRuns);
  for (let r = 0; r < measuredRuns; r++) {
    const t0 = process.hrtime.bigint();
    GLOBAL_SINK = (GLOBAL_SINK + (runOnce() | 0)) | 0;
    const dtNs = Number(process.hrtime.bigint() - t0);
    runsMsRaw[r] = dtNs / 1e6;
    nsPerOpRaw[r] = dtNs / opsPerRun;
  }

  const sortedNs = nsPerOpRaw.slice().sort((a, b) => a - b);
  const sortedMs = runsMsRaw.slice().sort((a, b) => a - b);

  const medNs = quantile(sortedNs, 0.5);
  const p25Ns = quantile(sortedNs, 0.25);
  const p75Ns = quantile(sortedNs, 0.75);
  const p95Ns = quantile(sortedNs, 0.95);
  const iqrNs = p75Ns - p25Ns;
  const avgNs = mean(nsPerOpRaw);
  const sdNs = stddev(nsPerOpRaw, avgNs);
  const covPct = avgNs > 0 ? (sdNs / avgNs) * 100 : 0;

  const medMs = quantile(sortedMs, 0.5);
  const p95Ms = quantile(sortedMs, 0.95);
  const iqrMs = quantile(sortedMs, 0.75) - quantile(sortedMs, 0.25);
  const opsPerSec = medNs > 0 ? Math.round(1e9 / medNs) : 0;

  return {
    runs: measuredRuns,
    opsPerRun,
    warmupRuns,
    warmupMs: round(warmupMs, 2),
    runsMs: runsMsRaw.map((x) => round(x, 4)),
    medianNs: round(medNs, 2),
    p95Ns: round(p95Ns, 2),
    p25Ns: round(p25Ns, 2),
    p75Ns: round(p75Ns, 2),
    iqrNs: round(iqrNs, 2),
    minNs: round(sortedNs[0]!, 2),
    maxNs: round(sortedNs[sortedNs.length - 1]!, 2),
    meanNs: round(avgNs, 2),
    stddevNs: round(sdNs, 2),
    covPct: round(covPct, 2),
    medianUs: round(medNs / 1e3, 4),
    p95Us: round(p95Ns / 1e3, 4),
    iqrUs: round(iqrNs / 1e3, 4),
    medianMs: round(medMs, 4),
    p95Ms: round(p95Ms, 4),
    iqrMs: round(iqrMs, 4),
    opsPerSec,
  };
}

// ============================================================================
// Reference Helpers & Graph Inspection for Correctness Gates (1..15)
// ============================================================================

function refTopK(rows: RowRecord[], threshold: number, k: number): RowRecord[] {
  const filtered: RowRecord[] = [];
  for (let i = 0; i < rows.length; i++) {
    const r = rows[i]!;
    if (r.active && r.score >= threshold) filtered.push(r);
  }
  filtered.sort(compareRowsDesc);
  return filtered.length > k ? filtered.slice(0, k) : filtered;
}

function rowsExactEqual(a: RowRecord[], b: RowRecord[]): string | null {
  if (a.length !== b.length) {
    return `length mismatch: got ${a.length}, expected ${b.length}`;
  }
  for (let i = 0; i < a.length; i++) {
    const ra = a[i]!;
    const rb = b[i]!;
    if (ra.id !== rb.id || ra.score !== rb.score || ra.active !== rb.active) {
      return `row[${i}] mismatch: got {id:${ra.id},score:${ra.score},active:${ra.active}}, expected {id:${rb.id},score:${rb.score},active:${rb.active}}`;
    }
  }
  return null;
}

function unwrapInternalNode(sig: unknown): Record<string, any> {
  const s = sig as Record<string, any>;
  if (s._store && s._store.atom) return s._store.atom as Record<string, any>;
  if (s.atom) return s.atom as Record<string, any>;
  return s;
}

function countDepLinks(sig: unknown): number {
  const n = unwrapInternalNode(sig);
  if ('_deps' in n) {
    let count = 0;
    for (let l = n._deps; l !== undefined; l = l.n ?? l.nextDep) count++;
    return count;
  }
  if ('deps' in n) {
    let count = 0;
    for (let l = n.deps; l !== undefined; l = l.nextDep ?? l.n) count++;
    return count;
  }
  return -1;
}

function countSubLinks(sig: unknown): number {
  const n = unwrapInternalNode(sig);
  if ('_subs' in n) {
    let count = 0;
    for (let l = n._subs; l !== undefined; l = l.b ?? l.nextSub) count++;
    return count;
  }
  if ('subs' in n) {
    let count = 0;
    for (let l = n.subs; l !== undefined; l = l.nextSub ?? l.b) count++;
    return count;
  }
  return -1;
}

function inspectObjectStoreFieldAtomCount(store: unknown): number | null {
  const s = store as Record<string, any>;
  if (Array.isArray(s._ks)) return s._ks.length;
  if (s._ki instanceof Map) return s._ki.size;
  if (s._fieldAtoms instanceof Map) return s._fieldAtoms.size;
  if (s._fields instanceof Map) return s._fields.size;
  if (s._fieldIds instanceof Map) return s._fieldIds.size;
  return null;
}

// ============================================================================
// 15 Correctness & GC Regression Gates (isolated async worker per target)
// ============================================================================

interface CorrectnessTestResult {
  passed: boolean;
  skipped?: boolean;
  detail: string;
  metrics?: Record<string, number | string | boolean>;
}

type CorrectnessReport = Record<string, CorrectnessTestResult>;

function assert(cond: boolean, msg: string): void {
  if (!cond) throw new Error(msg);
}

function safeTest(fn: () => CorrectnessTestResult): CorrectnessTestResult {
  try {
    return fn();
  } catch (err) {
    return { passed: false, detail: err instanceof Error ? err.message : String(err) };
  }
}

async function safeAsyncTest(
  fn: () => Promise<CorrectnessTestResult>,
): Promise<CorrectnessTestResult> {
  try {
    return await fn();
  } catch (err) {
    return { passed: false, detail: err instanceof Error ? err.message : String(err) };
  }
}

function testBasicAndDiamond(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    const a = scope.atom(1);
    const b = scope.computed(() => a.get() * 2);
    const c = scope.computed(() => a.get() * 3);
    let dRuns = 0;
    const d = scope.computed(() => {
      dRuns++;
      return b.get() + c.get();
    });
    const received: number[] = [];
    const unsub = scope.subscribe(d, (v) => received.push(v));

    try {
      assert(d.get() === 5, `initial d.get()=${d.get()}, expected 5`);
      assert(dRuns === 1, `initial dRuns=${dRuns}, expected 1`);
      assert(received.length === 0, `subscribe fired on init (${received.length}x)`);

      a.set(2);
      assert(d.get() === 10 && dRuns === 2, `after a=2: d=${d.get()}, dRuns=${dRuns}`);
      assert(received.length === 1 && received[0] === 10, `received=${JSON.stringify(received)}`);

      a.set(10);
      assert(d.get() === 50 && dRuns === 3, `after a=10: d=${d.get()}, dRuns=${dRuns}`);
      assert(received.length === 2 && received[1] === 50, `received=${JSON.stringify(received)}`);

      a.set(10);
      assert(dRuns === 3 && received.length === 2, `no-op write triggered update`);

      a.set((prev) => prev + 1);
      assert(a.get() === 11 && d.get() === 55 && dRuns === 4, `functional updater failed`);
      assert(received.length === 3 && received[2] === 55, `received=${JSON.stringify(received)}`);

      unsub();
      a.set(20);
      assert(received.length === 3 && d.get() === 100, `unsubscribe failed`);
      return { passed: true, detail: 'Glitch-free diamond verified' };
    } finally {
      unsub();
    }
  });
}

function testEarlyCutoff(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    const a = scope.atom(10);
    let bucketRuns = 0;
    const bucket = scope.computed(() => {
      bucketRuns++;
      return Math.floor(a.get() / 10);
    });
    let downRuns = 0;
    const downstream = scope.computed(() => {
      downRuns++;
      return bucket.get() * 100;
    });
    let subCalls = 0;
    let lastVal = -1;
    const unsub = scope.subscribe(downstream, (v) => {
      subCalls++;
      lastVal = v;
    });

    try {
      assert(downstream.get() === 100 && bucketRuns === 1 && downRuns === 1 && subCalls === 0, 'init failed');
      a.set(11);
      a.set(15);
      a.set(19);
      assert(downRuns === 1 && subCalls === 0 && downstream.get() === 100, `early cutoff failed (downRuns=${downRuns})`);
      a.set(20);
      assert(downstream.get() === 200 && downRuns === 2 && subCalls === 1 && lastVal === 200, 'post-cutoff update failed');
      return { passed: true, detail: `Cutoff verified (bucketRuns=${bucketRuns}, downRuns=${downRuns})` };
    } finally {
      unsub();
    }
  });
}

function testDynamicDeps(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    const cond = scope.atom(true);
    const a = scope.atom(1);
    const b = scope.atom(100);
    let cRuns = 0;
    const c = scope.computed(() => {
      cRuns++;
      return cond.get() ? a.get() : b.get();
    });
    const seen: number[] = [];
    const unsub = scope.subscribe(c, (v) => seen.push(v));

    try {
      assert(c.get() === 1 && cRuns === 1, 'init failed');
      b.set(101);
      assert(cRuns === 1 && seen.length === 0, 'inactive branch b triggered c');
      a.set(2);
      assert(c.get() === 2 && cRuns === 2 && seen.length === 1 && seen[0] === 2, 'active branch a failed');
      cond.set(false);
      assert(c.get() === 101 && cRuns === 3 && seen.length === 2 && seen[1] === 101, 'branch flip failed');
      a.set(3);
      assert(cRuns === 3 && seen.length === 2, 'stale dep a still triggered c');
      b.set(102);
      assert(c.get() === 102 && cRuns === 4 && seen.length === 3 && seen[2] === 102, 'new active branch b failed');
      return { passed: true, detail: 'Dynamic branch switching drops inactive deps cleanly' };
    } finally {
      unsub();
    }
  });
}

function testUndefinedSet(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    const a = scope.atom<number | undefined>(1);
    const calls: (number | undefined)[] = [];
    const unsub = scope.subscribe(a, (v) => calls.push(v));

    try {
      a.set(undefined);
      assert(a.get() === undefined, `atom.set(undefined) failed: ${String(a.get())}`);
      assert(calls.length === 1 && calls[0] === undefined, `calls=${JSON.stringify(calls)}`);
      a.set(undefined);
      assert(a.get() === undefined && calls.length === 1, `repeat set(undefined) spuriously notified`);
      a.set(42);
      assert(a.get() === 42 && calls.length === 2 && calls[1] === 42, `recovery after undefined failed`);
      return { passed: true, detail: 'set(undefined) notifies once and recovers cleanly' };
    } finally {
      unsub();
    }
  });
}

function testSsrIsolation(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const s1 = cand.createScope();
    const s2 = cand.createScope();
    const a1 = s1.atom(1);
    const a2 = s2.atom(1);
    let s1Notifs = 0;
    let s2Notifs = 0;
    const u1 = s1.subscribe(a1, () => { s1Notifs++; });
    const u2 = s2.subscribe(a2, () => { s2Notifs++; });

    let s2NotifsInsideS1Batch = -1;
    let s1NotifsInsideS1Batch = -1;
    try {
      a1.set(2);
      assert(s1Notifs === 1 && s2Notifs === 0, 'Scope 1 write leaked to Scope 2');
      s1.batch(() => {
        a1.set(3);
        s1NotifsInsideS1Batch = s1Notifs;
        a2.set(2);
        s2NotifsInsideS1Batch = s2Notifs;
      });
      assert(s1NotifsInsideS1Batch === 1 && s1Notifs === 2, 'Scope 1 batch did not defer Scope 1');
      assert(
        s2NotifsInsideS1Batch === 1,
        `Global batchDepth leak: s2NotifsInsideS1Batch=${s2NotifsInsideS1Batch}, expected 1`,
      );

      const ssrScope = cand.createScope({ mode: 'ssr' });
      const sa = ssrScope.atom(10, { key: 'counter' });
      const sb = ssrScope.atom('init', { key: 'label' });
      const unkeyed = ssrScope.atom(999);
      const sc = ssrScope.computed(() => sa.get() * 3);
      let ssrWatchFired = 0;
      const uSsr = ssrScope.subscribe(sc, () => { ssrWatchFired++; });
      sa.set(42);
      sb.set('hydrated');
      unkeyed.set(1001);
      uSsr();

      assert(sc.get() === 126, `SSR computed pull failed: ${sc.get()}`);
      assert(ssrWatchFired === 0, `SSR mode fired watcher ${ssrWatchFired}x`);

      let hydrateDetail = 'dehydrate/hydrate not implemented';
      if (typeof ssrScope.dehydrate === 'function' && typeof s1.hydrate === 'function') {
        const snap = ssrScope.dehydrate();
        assert(snap['counter'] === 42 && snap['label'] === 'hydrated', `dehydrate mismatch`);
        assert(Object.keys(snap).length === 2, `dehydrate included unkeyed atoms`);
        const clientScope = cand.createScope({ mode: 'client' });
        const ca = clientScope.atom(0, { key: 'counter' });
        const cb = clientScope.atom('', { key: 'label' });
        const cc = clientScope.computed(() => `${cb.get()}:${ca.get()}`);
        clientScope.hydrate!(snap);
        assert(ca.get() === 42 && cb.get() === 'hydrated' && cc.get() === 'hydrated:42', 'hydrate mismatch');
        hydrateDetail = 'dehydrate/hydrate round-trip exact';
      }
      return { passed: true, detail: `Isolated scopes + silent SSR mode verified; ${hydrateDetail}` };
    } finally {
      u1();
      u2();
    }
  });
}

function testObjectStoreFanout(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    if (typeof scope.createObjectStore !== 'function') {
      return { passed: true, skipped: true, detail: 'createObjectStore not implemented' };
    }
    const N = 100;
    const initial: Record<string, number> = {};
    for (let i = 0; i < N; i++) initial[`f${i}`] = i;
    const store = scope.createObjectStore(initial);
    let selectorEvals = 0;
    const notifCounts = new Int32Array(N);
    const lastVals = new Array<number>(N).fill(-1);
    const unsubs: (() => void)[] = [];

    for (let i = 0; i < N; i++) {
      const k = `f${i}`;
      const idx = i;
      unsubs.push(
        store.subscribeField(
          (s) => {
            selectorEvals++;
            return s[k] as number;
          },
          (v) => {
            notifCounts[idx]!++;
            lastVals[idx] = v;
          },
        ),
      );
    }

    try {
      const initEvals = selectorEvals;
      selectorEvals = 0;
      store.set((prev) => ({ ...prev, f42: 9999 }));
      const evalsSetImmutable = selectorEvals;
      assert(store.get()['f42'] === 9999 && store.get()['f0'] === 0, 'store.set state mismatch');
      assert(notifCounts[42] === 1 && lastVals[42] === 9999, 'f42 sub not notified');
      for (let i = 0; i < N; i++) {
        if (i !== 42) assert(notifCounts[i] === 0, `spurious notif on f${i}`);
      }

      let evalsSetKey = -1;
      if (typeof store.setKey === 'function') {
        selectorEvals = 0;
        store.setKey('f77', 8888);
        evalsSetKey = selectorEvals;
        assert(store.get()['f77'] === 8888 && store.get()['f42'] === 9999, 'setKey state mismatch');
        assert(notifCounts[77] === 1 && lastVals[77] === 8888, 'f77 sub not notified');
        for (let i = 0; i < N; i++) {
          if (i !== 42 && i !== 77) assert(notifCounts[i] === 0, `spurious notif on f${i}`);
        }
      }
      return {
        passed: true,
        detail: `1/100 notified; evals: set()=${evalsSetImmutable}, setKey()=${evalsSetKey}`,
        metrics: { initEvals, selectorEvalsSetImmutable: evalsSetImmutable, selectorEvalsSetKey: evalsSetKey },
      };
    } finally {
      for (let i = 0; i < unsubs.length; i++) unsubs[i]!();
    }
  });
}

function testOptimisticRebase(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    if (typeof scope.createOptimisticLayer !== 'function') {
      return { passed: true, skipped: true, detail: 'createOptimisticLayer not implemented' };
    }
    const details: string[] = [];
    const likes = scope.atom(10);
    const derivedLikes = scope.computed(() => likes.get() * 1);
    const seen: number[] = [];
    const unsub = scope.subscribe(likes, (v) => seen.push(v));

    try {
      const l1 = scope.createOptimisticLayer();
      l1.update(likes, (n) => n + 1);
      assert(likes.get() === 11 && derivedLikes.get() === 11, 'After L1 failed');
      const l2 = scope.createOptimisticLayer();
      l2.update(likes, (n) => n + 1);
      assert(likes.get() === 12 && derivedLikes.get() === 12, 'After L2 failed');
      likes.set(15);
      assert(likes.get() === 17 && derivedLikes.get() === 17, 'Server push rebase failed');
      l1.revert();
      assert(likes.get() === 16 && derivedLikes.get() === 16, 'L1.revert failed');
      const beforeSettle = seen.length;
      l2.settle(() => likes.set(16));
      assert(likes.get() === 16 && derivedLikes.get() === 16, 'L2.settle failed');
      assert(seen.length === beforeSettle, `L2.settle flickered: ${JSON.stringify(seen)}`);
      assert(JSON.stringify(seen) === JSON.stringify([11, 12, 17, 16]), `trace=${JSON.stringify(seen)}`);
      details.push('Rebase+Revert+ZeroFlickerSettle PASS');
    } finally {
      unsub();
    }

    if (typeof scope.createDraft === 'function') {
      const x = scope.atom(10);
      const y = scope.computed(() => x.get() * 2);
      const d1 = scope.createDraft();
      d1.set(x, 25);
      assert(d1.get(x) === 25 && d1.get(y) === 50 && x.get() === 10 && y.get() === 20, 'Draft isolation failed');
      d1.discard();
      assert(x.get() === 10, 'Draft discard failed');

      const d2 = scope.createDraft();
      const v = d2.get(x);
      d2.set(x, v + 5);
      d2.commit({ verifyReads: true });
      assert(x.get() === 15 && y.get() === 30, 'Draft commit failed');

      if (cand.capabilities.stmReadVerify) {
        const d3 = scope.createDraft();
        const snap = d3.get(x);
        x.set(99);
        d3.set(x, snap + 1);
        let conflicted = false;
        try {
          d3.commit({ verifyReads: true });
        } catch {
          conflicted = true;
        }
        assert(conflicted && x.get() === 99, 'STM verifyReads conflict check failed');
        details.push('Draft+STM(verifyReads) PASS');
      }
    }
    return { passed: true, detail: details.join('; ') };
  });
}

function testCollectionAccuracy(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    if (typeof scope.createCollection !== 'function') {
      return { passed: true, skipped: true, detail: 'createCollection not implemented' };
    }
    const rng = makeRng(20261205);
    const INITIAL_ROWS = 5_000;
    const refRows: RowRecord[] = [];
    const colInput: RowRecord[] = [];
    for (let i = 0; i < INITIAL_ROWS; i++) {
      const score = Math.floor(rng() * 1000);
      const active = rng() < 0.75;
      refRows.push({ id: i, score, active });
      colInput.push({ id: i, score, active });
    }
    const col = scope.createCollection(colInput);
    const THRESHOLD = 500;
    const K = 20;
    let lastSubRows: RowRecord[] | null = null;
    let subNotifs = 0;
    const unsub = col.subscribeTopK(THRESHOLD, K, (rows) => {
      lastSubRows = rows;
      subNotifs++;
    });

    try {
      let expected = refTopK(refRows, THRESHOLD, K);
      let actual = col.getTopK(THRESHOLD, K);
      let diff = rowsExactEqual(actual, expected);
      assert(diff === null, `Initial getTopK mismatch: ${diff}`);

      let nextId = INITIAL_ROWS;
      let updateOps = 0;
      let insertOps = 0;
      for (let step = 0; step < 200; step++) {
        if (rng() < 0.8) {
          const idx = Math.floor(rng() * refRows.length);
          const target = refRows[idx]!;
          const patch: Partial<RowRecord> = {};
          const mode = rng();
          if (mode < 0.5) patch.score = Math.floor(rng() * 1050);
          else if (mode < 0.8) patch.active = !target.active;
          else {
            patch.score = Math.floor(rng() * 1050);
            patch.active = !target.active;
          }
          refRows[idx] = {
            id: target.id,
            score: patch.score !== undefined ? patch.score : target.score,
            active: patch.active !== undefined ? patch.active : target.active,
          };
          col.updateRow(target.id, patch);
          updateOps++;
        } else {
          const row: RowRecord = { id: nextId++, score: Math.floor(rng() * 1050), active: rng() < 0.8 };
          refRows.push({ ...row });
          col.insertRow({ ...row });
          insertOps++;
        }
        expected = refTopK(refRows, THRESHOLD, K);
        actual = col.getTopK(THRESHOLD, K);
        diff = rowsExactEqual(actual, expected);
        assert(diff === null, `Step ${step} getTopK mismatch: ${diff}`);
      }
      if (lastSubRows !== null) {
        diff = rowsExactEqual(lastSubRows, expected);
        assert(diff === null, `Final subscribeTopK payload mismatch: ${diff}`);
      }
      return {
        passed: true,
        detail: `5k rows + ${updateOps} updates + ${insertOps} inserts -> 100% exact Top-20 (subNotifs=${subNotifs})`,
        metrics: { updateOps, insertOps, subNotifs },
      };
    } finally {
      unsub();
    }
  });
}

// Gate 10: Computed chain unsubscribe GC (WeakRef closure tokens + flushKeptObjectsAndGC)
function allocGate10Chains(
  scope: PrecisionScope,
  live: WritableSignal<number>,
  batch: number,
  refs1: WeakRef<{ i: number }>[],
  refs3: WeakRef<{ i: number }>[],
): number {
  const noop = () => {};
  let sink = 0;
  for (let i = 0; i < batch; i++) {
    const tok1 = { i };
    const tok3 = { i };
    const c1 = scope.computed(() => live.get() + tok1.i);
    const c2 = scope.computed(() => c1.get() * 2);
    const c3 = scope.computed(() => c2.get() + tok3.i);
    const unsub = scope.subscribe(c3, noop);
    sink = (sink + (c3.get() | 0)) | 0;
    unsub();
    refs1.push(new WeakRef(tok1));
    refs3.push(new WeakRef(tok3));
  }
  return sink;
}

async function testGate10ComputedChainUnsubGC(
  cand: PrecisionCandidateModule,
): Promise<CorrectnessTestResult> {
  return safeAsyncTest(async () => {
    const BATCH = 64;
    const MIN_COLLECTED = 52;
    const scope = cand.createScope();
    const live = scope.atom(1);
    const refs1: WeakRef<{ i: number }>[] = [];
    const refs3: WeakRef<{ i: number }>[] = [];

    GLOBAL_SINK = (GLOBAL_SINK + allocGate10Chains(scope, live, BATCH, refs1, refs3)) | 0;

    live.set(2);
    await flushKeptObjectsAndGC();
    live.set(3);
    await flushKeptObjectsAndGC();

    let collectedC1 = 0;
    let collectedC3 = 0;
    for (let i = 0; i < BATCH; i++) {
      if (refs1[i]!.deref() === undefined) collectedC1++;
      if (refs3[i]!.deref() === undefined) collectedC3++;
    }
    const subsOnLive = countSubLinks(live);
    const passed = collectedC1 >= MIN_COLLECTED && collectedC3 >= MIN_COLLECTED && subsOnLive === 0;
    return {
      passed,
      detail: `collectedC1=${collectedC1}/${BATCH}, collectedC3=${collectedC3}/${BATCH}, subsOnLive=${subsOnLive}`,
      metrics: { collectedC1, collectedC3, batch: BATCH, subsOnLive },
    };
  });
}

// Gate 11: Unwatched computed GC (WeakRef closure tokens + live accuracy)
function allocGate11Unwatched(
  scope: PrecisionScope,
  live: WritableSignal<number>,
  batch: number,
  refs: WeakRef<{ i: number }>[],
): number {
  let sink = 0;
  for (let i = 0; i < batch; i++) {
    const tok = { i };
    const c = scope.computed(() => live.get() * 3 + tok.i);
    sink = (sink + (c.get() | 0)) | 0;
    refs.push(new WeakRef(tok));
  }
  return sink;
}

async function testGate11UnwatchedComputedGC(
  cand: PrecisionCandidateModule,
): Promise<CorrectnessTestResult> {
  return safeAsyncTest(async () => {
    const BATCH = 64;
    const MIN_COLLECTED = 52;
    const scope = cand.createScope();
    const live = scope.atom(10);
    const refs: WeakRef<{ i: number }>[] = [];

    GLOBAL_SINK = (GLOBAL_SINK + allocGate11Unwatched(scope, live, BATCH, refs)) | 0;

    const kept = scope.computed(() => live.get() * 5);
    assert(kept.get() === 50, `kept initial=${kept.get()}, expected 50`);
    live.set(20);
    assert(kept.get() === 100, `kept after 20=${kept.get()}, expected 100`);

    await flushKeptObjectsAndGC();
    live.set(30);
    await flushKeptObjectsAndGC();
    assert(kept.get() === 150, `kept after 30=${kept.get()}, expected 150`);

    let collected = 0;
    for (let i = 0; i < BATCH; i++) {
      if (refs[i]!.deref() === undefined) collected++;
    }
    const subsOnLive = countSubLinks(live);
    const passed = collected >= MIN_COLLECTED && subsOnLive === 0;
    return {
      passed,
      detail: `collected=${collected}/${BATCH}, subsOnLive=${subsOnLive}, keptAccuracy=150`,
      metrics: { collected, batch: BATCH, subsOnLive },
    };
  });
}

// Gate 12: Nested computed evaluation deduplication (C1 -> a -> C2(a) -> a + K=20 loop + branch drop)
function testGate12NestedComputedNoDupLink(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    const noop = () => {};

    const a = scope.atom(1);
    const c2 = scope.computed(() => a.get() * 10);
    let c1Runs = 0;
    const c1 = scope.computed(() => {
      c1Runs++;
      return a.get() + c2.get() + a.get();
    });
    const u1 = scope.subscribe(c1, noop);

    const aLoop = scope.atom(1);
    const items: ReadableSignal<number>[] = [];
    for (let i = 0; i < 20; i++) {
      const idx = i;
      items.push(scope.computed(() => aLoop.get() + idx));
    }
    const cLoop = scope.computed(() => {
      let sum = 0;
      for (let i = 0; i < items.length; i++) {
        sum += aLoop.get() + items[i]!.get();
      }
      return sum;
    });
    const uLoop = scope.subscribe(cLoop, noop);

    const cond = scope.atom(true);
    const aDyn = scope.atom(1);
    const c2Dyn = scope.computed(() => aDyn.get() * 10);
    let dynRuns = 0;
    const cDyn = scope.computed(() => {
      dynRuns++;
      return cond.get() ? aDyn.get() + c2Dyn.get() + aDyn.get() : 0;
    });
    const uDyn = scope.subscribe(cDyn, noop);

    try {
      assert(c1.get() === 12 && c1Runs === 1, `init c1=${c1.get()}, c1Runs=${c1Runs}`);
      a.set(2);
      assert(c1.get() === 24 && c1Runs === 2, `after a=2: c1=${c1.get()}, c1Runs=${c1Runs}`);

      const c1Deps = countDepLinks(c1);
      const aSubs = countSubLinks(a);
      const loopDeps = countDepLinks(cLoop);
      const aLoopSubs = countSubLinks(aLoop);

      assert(cDyn.get() === 12 && dynRuns === 1, `cDyn init failed`);
      cond.set(false);
      assert(cDyn.get() === 0 && dynRuns === 2, `cDyn flip failed`);
      aDyn.set(99);
      const branchDropClean = dynRuns === 2;

      const exactLinks = c1Deps === 2 && aSubs === 2 && loopDeps === 21 && aLoopSubs === 21;
      const passed = exactLinks && branchDropClean;
      return {
        passed,
        detail: `c1Deps=${c1Deps}(exp 2), aSubs=${aSubs}(exp 2), loopDeps=${loopDeps}(exp 21), aLoopSubs=${aLoopSubs}(exp 21), branchDropClean=${branchDropClean}`,
        metrics: { c1Deps, aSubs, loopDeps, aLoopSubs, branchDropClean },
      };
    } finally {
      u1();
      uLoop();
      uDyn();
    }
  });
}

// Gate 13: ObjectStore setKey() + get() immutability contract (useSyncExternalStore)
function testGate13ObjectStoreSetKeyImmutability(
  cand: PrecisionCandidateModule,
): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    if (typeof scope.createObjectStore !== 'function') {
      return { passed: true, skipped: true, detail: 'createObjectStore not implemented' };
    }
    const store = scope.createObjectStore({ f0: 0, f42: 42, f99: 99 });
    if (typeof store.setKey !== 'function') {
      return { passed: true, skipped: true, detail: 'setKey not implemented' };
    }
    const s0 = store.get();
    store.setKey('f42', 1000);
    const s1 = store.get();
    store.setKey('f42', 2000);
    const s2 = store.get();

    const distinctRefs = !Object.is(s0, s1) && !Object.is(s1, s2);
    const valuesIntact =
      s0.f42 === 42 && s1.f42 === 1000 && s2.f42 === 2000 && s2.f0 === 0 && s2.f99 === 99;
    const passed = distinctRefs && valuesIntact;
    return {
      passed,
      detail: `distinctRefs=${distinctRefs}, s0.f42=${s0.f42}, s1.f42=${s1.f42}, s2.f42=${s2.f42}`,
      metrics: { distinctRefs, valuesIntact },
    };
  });
}

// Gate 14: Subscribable optics focus() lens signal with sibling early cutoff
function testGate14OpticsSubscribeFocus(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    if (typeof scope.focus !== 'function') {
      return { passed: true, skipped: true, detail: 'optics focus() not implemented' };
    }
    const root = scope.atom({ user: { profile: { name: 'Ada', age: 30 } } });
    const nameLens = scope.focus<
      { user: { profile: { name: string; age: number } } },
      string
    >(root, 'user', 'profile', 'name');
    const seen: string[] = [];
    const unsub = scope.subscribe(nameLens, (v) => seen.push(v));

    try {
      nameLens.set('Grace');
      assert(
        seen.length === 1 && seen[0] === 'Grace' && root.get().user.profile.name === 'Grace',
        `after lens.set('Grace'): seen=${JSON.stringify(seen)}`,
      );
      root.set((prev) => ({
        ...prev,
        user: { ...prev.user, profile: { ...prev.user.profile, age: 31 } },
      }));
      assert(
        seen.length === 1 && seen[0] === 'Grace',
        `sibling mutation spuriously notified nameLens: seen=${JSON.stringify(seen)}`,
      );
      root.set((prev) => ({
        ...prev,
        user: { ...prev.user, profile: { ...prev.user.profile, name: 'Linus' } },
      }));
      assert(
        seen.length === 2 && seen[1] === 'Linus' && nameLens.get() === 'Linus',
        `root update to focused path failed: seen=${JSON.stringify(seen)}, val=${nameLens.get()}`,
      );
      return {
        passed: true,
        detail: `focus() subscribe + write + sibling early cutoff PASS (seen=${JSON.stringify(seen)})`,
      };
    } finally {
      unsub();
    }
  });
}

// Gate 15: Sparse ObjectStore lazy key allocation + unsub pruning (5/1000 keys)
function testGate15SparseObjectStoreLazyKeys(
  cand: PrecisionCandidateModule,
): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    if (typeof scope.createObjectStore !== 'function') {
      return { passed: true, skipped: true, detail: 'createObjectStore not implemented' };
    }
    if (!cand.capabilities.fineGrainedObjectStore) {
      return {
        passed: true,
        skipped: true,
        detail: 'coarse whole-object store (no per-field atom table)',
      };
    }
    const FIELDS = 1_000;
    const initial: Record<string, number> = {};
    for (let i = 0; i < FIELDS; i++) initial[`f${i}`] = i;
    const store = scope.createObjectStore(initial);
    const unsubs: (() => void)[] = [];
    for (let i = 0; i < 5; i++) {
      const k = `f${i}`;
      unsubs.push(store.subscribeField((s) => s[k] as number, () => {}));
    }
    try {
      const countAt5 = inspectObjectStoreFieldAtomCount(store);
      if (countAt5 === null) throw new Error('Could not inspect internal field atom count');
      assert(countAt5 <= 5, `Eager key allocation detected: ${countAt5} field atoms for 5 subs`);

      for (let i = 0; i < 3; i++) unsubs[i]!();
      store.set((prev) => ({ ...prev, f3: 777 }));
      const countAt2 = inspectObjectStoreFieldAtomCount(store)!;
      assert(countAt2 <= 2, `Unsubscribed keys not pruned: ${countAt2} remaining (expected <= 2)`);

      return {
        passed: true,
        detail: `Lazy O(subscribed) keys verified: ${countAt5} atoms for 5/1000 subs -> pruned to ${countAt2} after 3 unsubs`,
        metrics: { countAt5, countAt2 },
      };
    } finally {
      for (let i = 0; i < unsubs.length; i++) unsubs[i]!();
    }
  });
}

// Gate 9 (RUN LAST): Exception recovery (prevents @tanstack/store global queue poisoning)
function testExceptionRecovery(cand: PrecisionCandidateModule): CorrectnessTestResult {
  return safeTest(() => {
    const scope = cand.createScope();
    const a = scope.atom(0);
    const b = scope.atom(0);
    const c = scope.computed(() => a.get() * 10);
    const sub2Vals: number[] = [];
    const bVals: number[] = [];
    const unsub1 = scope.subscribe(c, () => {
      throw new Error('SUB1_BOOM');
    });
    const unsub2 = scope.subscribe(c, (v) => sub2Vals.push(v));
    const unsubB = scope.subscribe(b, (v) => bVals.push(v));

    try {
      let threw = false;
      try {
        a.set(1);
      } catch (err) {
        if (err instanceof Error && err.message === 'SUB1_BOOM') threw = true;
        else throw err;
      }
      assert(threw, '1st subscriber exception swallowed');
      const sub2CountAfterCrash = sub2Vals.length;
      const drainedDuringCrash = sub2CountAfterCrash === 1 && sub2Vals[0] === 10;

      unsub1();
      b.set(99);
      assert(bVals.length === 1 && bVals[0] === 99, `unrelated atom write failed after crash`);
      assert(
        sub2Vals.length === sub2CountAfterCrash,
        `flush queue poisoned: sub2Vals=${JSON.stringify(sub2Vals)}`,
      );

      a.set(2);
      a.set(3);
      const tail2 = sub2Vals.slice(-2);
      assert(
        tail2.length === 2 && tail2[0] === 20 && tail2[1] === 30,
        `subsequent writes failed: sub2Vals=${JSON.stringify(sub2Vals)}`,
      );

      const x = scope.atom(0);
      const y = scope.computed(() => x.get() + 100);
      const yVals: number[] = [];
      const uX1 = scope.subscribe(x, () => {
        throw new Error('X_BOOM');
      });
      const uY = scope.subscribe(y, (v) => yVals.push(v));
      let threw2 = false;
      try {
        x.set(1);
      } catch {
        threw2 = true;
      }
      assert(threw2, 'X_BOOM not thrown');
      uX1();
      b.set(100);
      x.set(2);
      x.set(3);
      uY();
      const yTail = yVals.slice(-2);
      assert(
        yTail.length === 2 && yTail[0] === 102 && yTail[1] === 103,
        `downstream computed poisoned after upstream crash: yVals=${JSON.stringify(yVals)}`,
      );
      return {
        passed: true,
        detail: `Recovered cleanly without queue leakage (drainedDuringCrash=${drainedDuringCrash})`,
        metrics: { drainedDuringCrash },
      };
    } finally {
      unsub1();
      unsub2();
      unsubB();
    }
  });
}

async function runCorrectnessGateForTarget(
  cand: PrecisionCandidateModule,
): Promise<CorrectnessReport> {
  const basic_and_diamond = testBasicAndDiamond(cand);
  const early_cutoff = testEarlyCutoff(cand);
  const dynamic_deps = testDynamicDeps(cand);
  const undefined_set = testUndefinedSet(cand);
  const ssr_isolation = testSsrIsolation(cand);
  const object_store_fanout = testObjectStoreFanout(cand);
  const optimistic_rebase = testOptimisticRebase(cand);
  const collection_accuracy = testCollectionAccuracy(cand);
  const computed_chain_unsub_gc = await testGate10ComputedChainUnsubGC(cand);
  const unwatched_computed_gc = await testGate11UnwatchedComputedGC(cand);
  const nested_computed_no_dup_link = testGate12NestedComputedNoDupLink(cand);
  const object_store_setkey_immutability = testGate13ObjectStoreSetKeyImmutability(cand);
  const optics_subscribe_focus = testGate14OpticsSubscribeFocus(cand);
  const sparse_object_store_lazy_keys = testGate15SparseObjectStoreLazyKeys(cand);
  // MUST RUN LAST so @tanstack/store global queue poisoning cannot contaminate other gates.
  const exception_recovery = testExceptionRecovery(cand);

  return {
    basic_and_diamond,
    early_cutoff,
    dynamic_deps,
    undefined_set,
    exception_recovery,
    ssr_isolation,
    object_store_fanout,
    optimistic_rebase,
    collection_accuracy,
    computed_chain_unsub_gc,
    unwatched_computed_gc,
    nested_computed_no_dup_link,
    object_store_setkey_immutability,
    optics_subscribe_focus,
    sparse_object_store_lazy_keys,
  };
}

// ============================================================================
// Worker Mode 2: Pristine-Heap Popped-Frame Memory Suite (--worker-memory)
// ============================================================================

interface PoppedHeapSample {
  bytes: number;
  objects?: number;
}

function sample10kAtomsSubsOnce(cand: PrecisionCandidateModule, count: number): PoppedHeapSample {
  const atoms: WritableSignal<number>[] = new Array(count).fill(undefined as unknown as WritableSignal<number>);
  const unsubs: (() => void)[] = new Array(count).fill(undefined as unknown as () => void);
  let memSink = 0;
  const sharedListener = (v: number) => {
    memSink = (memSink + (v | 0)) | 0;
  };

  forceGC();
  const h0 = getLiveHeapBytes();
  const o0 = getLiveObjectCount();

  const scope = cand.createScope();
  for (let i = 0; i < count; i++) {
    const a = scope.atom(i);
    atoms[i] = a;
    unsubs[i] = scope.subscribe(a, sharedListener);
  }

  forceGC();
  const h1 = getLiveHeapBytes();
  const o1 = getLiveObjectCount();

  atoms[0]!.set(123456);
  GLOBAL_SINK = (GLOBAL_SINK + memSink + (atoms[count - 1]!.get() | 0)) | 0;

  for (let i = 0; i < count; i++) unsubs[i]!();
  return {
    bytes: Math.max(0, h1 - h0),
    objects: o0 !== undefined && o1 !== undefined ? Math.max(0, o1 - o0) : undefined,
  };
}

function sampleB9aCollection50kHeapOnce(
  cand: PrecisionCandidateModule,
  initialRows: RowRecord[],
): PoppedHeapSample {
  let sink = 0;
  const listener = (rows: RowRecord[]) => {
    if (rows.length > 0) sink = (sink + rows[0]!.score) | 0;
  };

  forceGC();
  const h0 = getLiveHeapBytes();
  const o0 = getLiveObjectCount();

  const scope = cand.createScope();
  const col = scope.createCollection!(initialRows);
  const unsub = col.subscribeTopK(700, 50, listener);
  const top = col.getTopK(700, 50);

  forceGC();
  const h1 = getLiveHeapBytes();
  const o1 = getLiveObjectCount();

  GLOBAL_SINK = (GLOBAL_SINK + sink + top.length) | 0;
  unsub();
  return {
    bytes: Math.max(0, h1 - h0),
    objects: o0 !== undefined && o1 !== undefined ? Math.max(0, o1 - o0) : undefined,
  };
}

function sampleSparseObjectStoreHeapOnce(
  cand: PrecisionCandidateModule,
  initial: Record<string, number>,
  subscribedKeys: string[],
): PoppedHeapSample {
  const unsubs: (() => void)[] = new Array(subscribedKeys.length).fill(undefined as unknown as () => void);
  let sink = 0;
  const listener = (v: number) => {
    sink = (sink + (v | 0)) | 0;
  };

  forceGC();
  const h0 = getLiveHeapBytes();
  const o0 = getLiveObjectCount();

  const scope = cand.createScope();
  const store = scope.createObjectStore!(initial);
  for (let i = 0; i < subscribedKeys.length; i++) {
    const k = subscribedKeys[i]!;
    unsubs[i] = store.subscribeField((s) => s[k] as number, listener);
  }

  forceGC();
  const h1 = getLiveHeapBytes();
  const o1 = getLiveObjectCount();

  store.setKey?.('f0', 9999);
  GLOBAL_SINK = (GLOBAL_SINK + sink + (store.get()['f0'] as number)) | 0;
  for (let i = 0; i < unsubs.length; i++) unsubs[i]!();
  return {
    bytes: Math.max(0, h1 - h0),
    objects: o0 !== undefined && o1 !== undefined ? Math.max(0, o1 - o0) : undefined,
  };
}

function sampleSubChurnRetainedOnce(cand: PrecisionCandidateModule): number {
  const ATOMS = 1_000;
  const SUBS = 10_000;
  const scope = cand.createScope();
  const atoms: WritableSignal<number>[] = new Array(ATOMS);
  for (let i = 0; i < ATOMS; i++) atoms[i] = scope.atom(i);

  let acc = 0;
  const listener = (v: number) => {
    acc = (acc + (v | 0)) | 0;
  };
  const unsubs: (() => void)[] = new Array(SUBS);

  // 3 warmup churn cycles so JIT code/ICs stabilize before baseline snapshot
  for (let w = 0; w < 3; w++) {
    for (let i = 0; i < SUBS; i++) unsubs[i] = scope.subscribe(atoms[i % ATOMS]!, listener);
    for (let i = 0; i < SUBS; i++) {
      unsubs[i]!();
      unsubs[i] = undefined as unknown as () => void;
    }
  }

  forceGC();
  const h0 = getLiveHeapBytes();
  for (let i = 0; i < SUBS; i++) unsubs[i] = scope.subscribe(atoms[i % ATOMS]!, listener);
  for (let i = 0; i < SUBS; i++) {
    unsubs[i]!();
    unsubs[i] = undefined as unknown as () => void;
  }
  forceGC();
  const h1 = getLiveHeapBytes();
  atoms[0]!.set(1);
  GLOBAL_SINK = (GLOBAL_SINK + acc + (atoms[0]!.get() | 0)) | 0;
  return h1 - h0;
}

function sampleDepFlipRetainedOnce(cand: PrecisionCandidateModule): number {
  const OPS = 50_000;
  const scope = cand.createScope();
  const cond = scope.atom(true);
  const a = scope.atom(0);
  const b = scope.atom(0);
  const c = scope.computed(() => (cond.get() ? a.get() : b.get()));
  let subAcc = 0;
  const unsub = scope.subscribe(c, (v) => {
    subAcc = (subAcc + (v | 0)) | 0;
  });
  let seq = 0;
  try {
    // 3 warmup flips so JIT stabilizes
    for (let w = 0; w < 3; w++) {
      for (let i = 0; i < 10_000; i++) {
        const useA = (i & 1) === 0;
        cond.set(useA);
        if (useA) a.set(++seq);
        else b.set(++seq);
      }
    }
    forceGC();
    const h0 = getLiveHeapBytes();
    for (let i = 0; i < OPS; i++) {
      const useA = (i & 1) === 0;
      cond.set(useA);
      if (useA) a.set(++seq);
      else b.set(++seq);
    }
    forceGC();
    const h1 = getLiveHeapBytes();
    GLOBAL_SINK = (GLOBAL_SINK + subAcc + (c.get() | 0)) | 0;
    return h1 - h0;
  } finally {
    unsub();
  }
}

function makeInitial50kRows(): RowRecord[] {
  const ROW_COUNT = 50_000;
  const rng = makeRng(987654321);
  const rows: RowRecord[] = new Array(ROW_COUNT);
  for (let i = 0; i < ROW_COUNT; i++) {
    rows[i] = {
      id: i,
      score: Math.floor(rng() * 1000),
      active: rng() < 0.75,
    };
  }
  return rows;
}

interface MemoryWorkerResult {
  checksumSink: number;
  B10_mem_10k_atoms_subs: {
    atomsAndSubsCount: number;
    retainedHeapBytes: number;
    retainedHeapKB: number;
    bytesPerAtomSub: number;
    objectsPerAtomSub?: number;
    heapSamplesBytes: number[];
    objectSamples?: number[];
  };
  B9a_collection_50k_heap: {
    supported: boolean;
    rowCount: number;
    retainedHeapBytes?: number;
    retainedHeapKB?: number;
    bytesPerRow?: number;
    objectsPerRow?: number;
    heapSamplesBytes?: number[];
  };
  B15_sparse_object_store_heap: {
    supported: boolean;
    totalKeys: number;
    subscribedKeys: number;
    retainedHeapBytes?: number;
    retainedHeapKB?: number;
    bytesPerSubscribedField?: number;
    heapSamplesBytes?: number[];
  };
  B4_dep_flip_heap_delta: {
    retainedHeapBytes: number;
    retainedHeapKB: number;
    samplesBytes: number[];
  };
  B5_sub_churn_10k_retained: {
    retainedHeapBytes: number;
    retainedHeapKB: number;
    samplesBytes: number[];
  };
}

function runMemorySuiteForTarget(cand: PrecisionCandidateModule): MemoryWorkerResult {
  // 1. B10: 10,000 atoms + 10,000 subs (6 popped-frame samples, drop sample 0)
  const COUNT = 10_000;
  const b10Bytes: number[] = [];
  const b10Objs: number[] = [];
  for (let r = 0; r < 6; r++) {
    forceGC();
    const s = sample10kAtomsSubsOnce(cand, COUNT);
    if (r >= 1) {
      b10Bytes.push(s.bytes);
      if (s.objects !== undefined) b10Objs.push(s.objects);
    }
  }
  const b10Sorted = b10Bytes.slice().sort((a, b) => a - b);
  const b10MedBytes = Math.round(quantile(b10Sorted, 0.5));
  const b10ObjMed =
    b10Objs.length > 0
      ? round(quantile(b10Objs.slice().sort((a, b) => a - b), 0.5) / COUNT, 2)
      : undefined;

  // 2. B15: Sparse 5/1000 ObjectStore heap (5 popped-frame samples, drop sample 0)
  const probeScope = cand.createScope();
  const hasObjStore = typeof probeScope.createObjectStore === 'function';
  let b15Out: MemoryWorkerResult['B15_sparse_object_store_heap'] = {
    supported: false,
    totalKeys: 1_000,
    subscribedKeys: 5,
  };
  if (hasObjStore) {
    const initialObj: Record<string, number> = {};
    for (let i = 0; i < 1_000; i++) initialObj[`f${i}`] = i;
    const subKeys = ['f0', 'f1', 'f2', 'f3', 'f4'];
    const b15Bytes: number[] = [];
    for (let r = 0; r < 5; r++) {
      forceGC();
      const s = sampleSparseObjectStoreHeapOnce(cand, initialObj, subKeys);
      if (r >= 1) b15Bytes.push(s.bytes);
    }
    const med = Math.round(quantile(b15Bytes.slice().sort((a, b) => a - b), 0.5));
    b15Out = {
      supported: true,
      totalKeys: 1_000,
      subscribedKeys: 5,
      retainedHeapBytes: med,
      retainedHeapKB: round(med / 1024, 2),
      bytesPerSubscribedField: round(med / 5, 1),
      heapSamplesBytes: b15Bytes,
    };
  }

  // 3. B9a: 50,000-row collection retained heap (5 popped-frame samples, drop sample 0)
  const hasCol = typeof probeScope.createCollection === 'function';
  let b9aOut: MemoryWorkerResult['B9a_collection_50k_heap'] = {
    supported: false,
    rowCount: 50_000,
  };
  if (hasCol) {
    const initialRows = makeInitial50kRows();
    const b9aBytes: number[] = [];
    const b9aObjs: number[] = [];
    for (let r = 0; r < 5; r++) {
      forceGC();
      const s = sampleB9aCollection50kHeapOnce(cand, initialRows);
      if (r >= 1) {
        b9aBytes.push(s.bytes);
        if (s.objects !== undefined) b9aObjs.push(s.objects);
      }
    }
    const med = Math.round(quantile(b9aBytes.slice().sort((a, b) => a - b), 0.5));
    const objPerRow =
      b9aObjs.length > 0
        ? round(quantile(b9aObjs.slice().sort((a, b) => a - b), 0.5) / 50_000, 2)
        : undefined;
    b9aOut = {
      supported: true,
      rowCount: 50_000,
      retainedHeapBytes: med,
      retainedHeapKB: round(med / 1024, 2),
      bytesPerRow: round(med / 50_000, 2),
      ...(objPerRow !== undefined ? { objectsPerRow: objPerRow } : {}),
      heapSamplesBytes: b9aBytes,
    };
  }

  // 4. B4 & B5 popped-frame steady-state retained heap deltas (3 samples, median)
  const b4Samples: number[] = [];
  for (let r = 0; r < 3; r++) {
    forceGC();
    b4Samples.push(sampleDepFlipRetainedOnce(cand));
  }
  const b4Med = Math.round(quantile(b4Samples.slice().sort((a, b) => a - b), 0.5));

  const b5Samples: number[] = [];
  for (let r = 0; r < 3; r++) {
    forceGC();
    b5Samples.push(sampleSubChurnRetainedOnce(cand));
  }
  const b5Med = Math.round(quantile(b5Samples.slice().sort((a, b) => a - b), 0.5));

  return {
    checksumSink: GLOBAL_SINK,
    B10_mem_10k_atoms_subs: {
      atomsAndSubsCount: COUNT,
      retainedHeapBytes: b10MedBytes,
      retainedHeapKB: round(b10MedBytes / 1024, 2),
      bytesPerAtomSub: round(b10MedBytes / COUNT, 1),
      ...(b10ObjMed !== undefined ? { objectsPerAtomSub: b10ObjMed } : {}),
      heapSamplesBytes: b10Bytes,
      ...(b10Objs.length > 0 ? { objectSamples: b10Objs } : {}),
    },
    B9a_collection_50k_heap: b9aOut,
    B15_sparse_object_store_heap: b15Out,
    B4_dep_flip_heap_delta: {
      retainedHeapBytes: b4Med,
      retainedHeapKB: round(b4Med / 1024, 2),
      samplesBytes: b4Samples,
    },
    B5_sub_churn_10k_retained: {
      retainedHeapBytes: b5Med,
      retainedHeapKB: round(b5Med / 1024, 2),
      samplesBytes: b5Samples,
    },
  };
}

// ============================================================================
// Worker Mode 3: Pure CPU/Latency Precision Benchmarks (--worker-bench)
// ============================================================================

function buildDiamondDepth50(scope: PrecisionScope, earlyCutoff: boolean) {
  const root = scope.atom(0);
  const entry = earlyCutoff
    ? scope.computed(() => root.get() & 0)
    : scope.computed(() => root.get() + 1);

  let left = scope.computed(() => entry.get() + 1);
  let right = scope.computed(() => entry.get() + 2);

  for (let depth = 2; depth <= 49; depth++) {
    const prevL = left;
    const prevR = right;
    left = scope.computed(() => ((prevL.get() + prevR.get()) >> 1) + 1);
    right = scope.computed(() => ((prevL.get() + prevR.get()) >> 1) + 2);
  }

  const finalL = left;
  const finalR = right;
  const leaf = scope.computed(() => ((finalL.get() + finalR.get()) >> 1) + 1);
  return { root, leaf };
}

function benchB1(cand: PrecisionCandidateModule): PrecisionTimingResult {
  const OPS = 100_000;
  const scope = cand.createScope();
  const a = scope.atom(0);
  const c = scope.computed(() => a.get() + 1);
  let last = 0;
  const unsub = scope.subscribe(c, (v) => {
    last = v;
  });
  let counter = 0;
  try {
    return measurePrecision(OPS, () => {
      let acc = 0;
      for (let i = 0; i < OPS; i++) {
        a.set(++counter);
        acc = (acc + c.get() + last) | 0;
      }
      return acc;
    });
  } finally {
    unsub();
  }
}

function benchB3a(cand: PrecisionCandidateModule): PrecisionTimingResult {
  const OPS = 2_000;
  const scope = cand.createScope();
  const { root, leaf } = buildDiamondDepth50(scope, false);
  let last = 0;
  const unsub = scope.subscribe(leaf, (v) => {
    last = v;
  });
  let seq = 0;
  try {
    return measurePrecision(OPS, () => {
      let acc = 0;
      for (let i = 0; i < OPS; i++) {
        root.set(++seq);
        acc = (acc + last) | 0;
      }
      return acc;
    });
  } finally {
    unsub();
  }
}

function benchB3b(cand: PrecisionCandidateModule): PrecisionTimingResult {
  const OPS = 5_000;
  const scope = cand.createScope();
  const { root, leaf } = buildDiamondDepth50(scope, true);
  let calls = 0;
  const unsub = scope.subscribe(leaf, () => {
    calls++;
  });
  let seq = 0;
  try {
    const timing = measurePrecision(OPS, () => {
      for (let i = 0; i < OPS; i++) {
        root.set(++seq);
      }
      return (leaf.get() + calls) | 0;
    });
    if (calls !== 0) {
      throw new Error(`B3b early cutoff violated for ${cand.id}: calls=${calls}`);
    }
    return timing;
  } finally {
    unsub();
  }
}

function benchB3cUnwatchedUnrelated50k(cand: PrecisionCandidateModule): PrecisionTimingResult {
  const OPS = 50_000;
  const scope = cand.createScope();
  const { root: idleRoot, leaf } = buildDiamondDepth50(scope, false);
  idleRoot.set(1);
  // Prime unwatched diamond leaf ONCE without subscribing
  GLOBAL_SINK = (GLOBAL_SINK + (leaf.get() | 0)) | 0;

  const unrelated = scope.atom(0);
  let uLast = 0;
  const unsub = scope.subscribe(unrelated, (v) => {
    uLast = v;
  });

  let seq = 0;
  try {
    return measurePrecision(OPS, () => {
      let acc = 0;
      for (let i = 0; i < OPS; i++) {
        unrelated.set(++seq);
        acc = (acc + (leaf.get() | 0) + (uLast & 7)) | 0;
      }
      return acc;
    });
  } finally {
    unsub();
  }
}

/** Repeated reads of a computed nobody watches, as in server rendering, over many atoms. */
function benchB3dUnwatchedWide(
  cand: PrecisionCandidateModule,
  unrelatedWrites: boolean,
): PrecisionTimingResult {
  const OPS = 50_000;
  const ATOMS = 16;
  const scope = cand.createScope();
  const atoms: WritableSignal<number>[] = new Array(ATOMS);
  for (let i = 0; i < ATOMS; i++) atoms[i] = scope.atom(i);
  const unrelated = scope.atom(0);
  let evals = 0;
  const sum = scope.computed(() => {
    evals++;
    let acc = 0;
    for (let i = 0; i < ATOMS; i++) acc += atoms[i]!.get();
    return acc;
  });
  GLOBAL_SINK = (GLOBAL_SINK + sum.get()) | 0;

  let seq = 0;
  const timing = measurePrecision(OPS, () => {
    let acc = 0;
    for (let i = 0; i < OPS; i++) {
      if (unrelatedWrites) unrelated.set(++seq);
      acc = (acc + sum.get()) | 0;
    }
    return acc;
  });
  if (evals !== 1) throw new Error(`B3d recomputed for ${cand.id}: evals=${evals}`);
  return timing;
}

function benchB4(cand: PrecisionCandidateModule): PrecisionTimingResult {
  const OPS = 50_000;
  const scope = cand.createScope();
  const cond = scope.atom(true);
  const a = scope.atom(0);
  const b = scope.atom(0);
  const c = scope.computed(() => (cond.get() ? a.get() : b.get()));
  let subAcc = 0;
  const unsub = scope.subscribe(c, (v) => {
    subAcc = (subAcc + (v | 0)) | 0;
  });
  let seq = 0;
  try {
    return measurePrecision(OPS, () => {
      subAcc = 0;
      for (let i = 0; i < OPS; i++) {
        const useA = (i & 1) === 0;
        cond.set(useA);
        if (useA) a.set(++seq);
        else b.set(++seq);
      }
      return subAcc;
    });
  } finally {
    unsub();
  }
}

function benchB5(cand: PrecisionCandidateModule): PrecisionTimingResult {
  const ATOMS = 1_000;
  const SUBS = 10_000;
  const scope = cand.createScope();
  const atoms: WritableSignal<number>[] = new Array(ATOMS);
  for (let i = 0; i < ATOMS; i++) atoms[i] = scope.atom(i);

  let acc = 0;
  const listener = (v: number) => {
    acc = (acc + (v | 0)) | 0;
  };
  const unsubs: (() => void)[] = new Array(SUBS);

  return measurePrecision(SUBS, () => {
    for (let i = 0; i < SUBS; i++) {
      unsubs[i] = scope.subscribe(atoms[i % ATOMS]!, listener);
    }
    for (let i = 0; i < SUBS; i++) {
      unsubs[i]!();
      unsubs[i] = undefined as unknown as () => void;
    }
    return (acc + ATOMS) | 0;
  });
}

function benchB6(cand: PrecisionCandidateModule) {
  const ATOMS = 100;
  const COMPUTEDS = 50;
  const WRITES_PER_BATCH = 1_000;
  const BATCHES_PER_RUN = 300;

  const scope = cand.createScope();
  const atoms: WritableSignal<number>[] = new Array(ATOMS);
  for (let i = 0; i < ATOMS; i++) atoms[i] = scope.atom(i);

  let subAcc = 0;
  const unsubs: (() => void)[] = new Array(COMPUTEDS);
  for (let j = 0; j < COMPUTEDS; j++) {
    const a1 = atoms[j * 2]!;
    const a2 = atoms[j * 2 + 1]!;
    const comp = scope.computed(() => a1.get() + a2.get());
    unsubs[j] = scope.subscribe(comp, (v) => {
      subAcc = (subAcc + (v | 0)) | 0;
    });
  }

  let seq = 0;
  try {
    const timing = measurePrecision(BATCHES_PER_RUN, () => {
      subAcc = 0;
      for (let b = 0; b < BATCHES_PER_RUN; b++) {
        const base = (++seq & 0xffff) * 1000;
        scope.batch(() => {
          for (let w = 0; w < WRITES_PER_BATCH; w++) {
            atoms[w % ATOMS]!.set(base + w);
          }
        });
      }
      return subAcc;
    });
    return {
      ...timing,
      writesPerBatch: WRITES_PER_BATCH,
      usPerBatch: round(timing.medianUs, 2),
      p95UsPerBatch: round(timing.p95Us, 2),
      iqrUsPerBatch: round(timing.iqrUs, 2),
      nsPerWrite: round(timing.medianNs / WRITES_PER_BATCH, 2),
    };
  } finally {
    for (let j = 0; j < COMPUTEDS; j++) unsubs[j]!();
  }
}

function benchB7(cand: PrecisionCandidateModule) {
  const probe = cand.createScope();
  if (typeof probe.createOptimisticLayer !== 'function') {
    return { supported: false as const };
  }
  const CYCLES = 2_000;
  const scope = cand.createScope();
  const likes = scope.atom(10);
  const derived = scope.computed(() => likes.get() * 2);
  let subAcc = 0;
  const unsub = scope.subscribe(likes, (v) => {
    subAcc = (subAcc + (v | 0)) | 0;
  });
  let base = 10;
  try {
    const timing = measurePrecision(CYCLES, () => {
      subAcc = 0;
      let acc = 0;
      for (let i = 0; i < CYCLES; i++) {
        const l1 = scope.createOptimisticLayer!();
        l1.update(likes, (n) => n + 1);
        const l2 = scope.createOptimisticLayer!();
        l2.update(likes, (n) => n + 1);
        base = (base + 5) & 0x3fffffff;
        likes.set(base);
        acc = (acc + derived.get()) | 0;
        l1.revert();
        base = (base + 1) & 0x3fffffff;
        l2.settle(() => likes.set(base));
        acc = (acc + likes.get()) | 0;
      }
      return (acc + subAcc) | 0;
    });
    return {
      supported: true as const,
      ...timing,
      usPerCycle: round(timing.medianUs, 3),
      p95UsPerCycle: round(timing.p95Us, 3),
      iqrUsPerCycle: round(timing.iqrUs, 3),
    };
  } finally {
    unsub();
  }
}

function benchB8(cand: PrecisionCandidateModule) {
  if (!cand.capabilities.ssrIsolated) {
    return { supported: false as const };
  }
  const SCOPES = 500;
  const ATOMS = 20;
  const COMPUTEDS = 10;
  const keys = Array.from({ length: ATOMS }, (_, i) => `k${i}`);

  const timing = measurePrecision(SCOPES, () => {
    let acc = 0;
    for (let s = 0; s < SCOPES; s++) {
      const ssrScope = cand.createScope({ mode: 'ssr' });
      const ssrAtoms: WritableSignal<number>[] = new Array(ATOMS);
      for (let i = 0; i < ATOMS; i++) {
        ssrAtoms[i] = ssrScope.atom(s + i, { key: keys[i]! });
      }
      for (let j = 0; j < COMPUTEDS; j++) {
        const a1 = ssrAtoms[j * 2]!;
        const a2 = ssrAtoms[j * 2 + 1]!;
        const c = ssrScope.computed(() => a1.get() + a2.get());
        acc = (acc + c.get()) | 0;
      }
      const snap = ssrScope.dehydrate!();

      const clientScope = cand.createScope({ mode: 'client' });
      const clientAtoms: WritableSignal<number>[] = new Array(ATOMS);
      for (let i = 0; i < ATOMS; i++) {
        clientAtoms[i] = clientScope.atom(0, { key: keys[i]! });
      }
      clientScope.hydrate!(snap);
      for (let j = 0; j < COMPUTEDS; j++) {
        const a1 = clientAtoms[j * 2]!;
        const a2 = clientAtoms[j * 2 + 1]!;
        const c = clientScope.computed(() => a1.get() + a2.get());
        acc = (acc + c.get()) | 0;
      }
    }
    return acc;
  });

  return {
    supported: true as const,
    ...timing,
    msFor500Scopes: timing.medianMs,
    p95MsFor500Scopes: timing.p95Ms,
    iqrMsFor500Scopes: timing.iqrMs,
    usPerScope: round(timing.medianUs, 2),
  };
}

function benchB2cAtomMapRot(cand: PrecisionCandidateModule) {
  const FIELDS = 1_000;
  const keys = Array.from({ length: FIELDS }, (_, i) => `f${i}`);

  // 1. Keyed AtomMap (first-class AtomMap on @zwire/core, Map<string, Atom<number>> on TanStack/others)
  const MAP_OPS = 100_000;
  const mapScope = cand.createScope();
  let mapSubAcc = 0;
  const mapUnsubs: (() => void)[] = new Array(FIELDS);
  let atomMapTiming: PrecisionTimingResult;
  let atomMapMode: 'first-class-AtomMap' | 'keyed-Map-of-atoms';

  if (typeof mapScope.createAtomMap === 'function') {
    atomMapMode = 'first-class-AtomMap';
    const amap = mapScope.createAtomMap<string, number>(() => 0);
    for (let i = 0; i < FIELDS; i++) {
      const a = amap.get(keys[i]!);
      a.set(i);
      mapUnsubs[i] = mapScope.subscribe(a, (v) => {
        mapSubAcc = (mapSubAcc + (v | 0)) | 0;
      });
    }
    let seq = 0;
    try {
      atomMapTiming = measurePrecision(MAP_OPS, () => {
        mapSubAcc = 0;
        for (let i = 0; i < MAP_OPS; i++) {
          amap.get(keys[i % FIELDS]!).set(++seq);
        }
        return mapSubAcc;
      });
    } finally {
      for (let i = 0; i < FIELDS; i++) mapUnsubs[i]!();
    }
  } else {
    atomMapMode = 'keyed-Map-of-atoms';
    const map = new Map<string, WritableSignal<number>>();
    for (let i = 0; i < FIELDS; i++) {
      const k = keys[i]!;
      const a = mapScope.atom(i);
      map.set(k, a);
      mapUnsubs[i] = mapScope.subscribe(a, (v) => {
        mapSubAcc = (mapSubAcc + (v | 0)) | 0;
      });
    }
    let seq = 0;
    try {
      atomMapTiming = measurePrecision(MAP_OPS, () => {
        mapSubAcc = 0;
        for (let i = 0; i < MAP_OPS; i++) {
          map.get(keys[i % FIELDS]!)!.set(++seq);
        }
        return mapSubAcc;
      });
    } finally {
      for (let i = 0; i < FIELDS; i++) mapUnsubs[i]!();
    }
  }

  // 2. Pre-indexed decomposed array ceiling (atoms[i % 1000].set(++seq))
  const ARR_OPS = 150_000;
  const arrScope = cand.createScope();
  const atoms: WritableSignal<number>[] = new Array(FIELDS);
  const arrUnsubs: (() => void)[] = new Array(FIELDS);
  let arrSubAcc = 0;
  for (let i = 0; i < FIELDS; i++) {
    const a = arrScope.atom(i);
    atoms[i] = a;
    arrUnsubs[i] = arrScope.subscribe(a, (v) => {
      arrSubAcc = (arrSubAcc + (v | 0)) | 0;
    });
  }
  let arrSeq = 0;
  let decomposedArrayTiming: PrecisionTimingResult;
  try {
    decomposedArrayTiming = measurePrecision(ARR_OPS, () => {
      arrSubAcc = 0;
      for (let i = 0; i < ARR_OPS; i++) {
        atoms[i % FIELDS]!.set(++arrSeq);
      }
      return arrSubAcc;
    });
  } finally {
    for (let i = 0; i < FIELDS; i++) arrUnsubs[i]!();
  }

  return {
    mode: atomMapMode,
    ...atomMapTiming,
    atomMap: atomMapTiming,
    decomposedArray: decomposedArrayTiming,
  };
}

function benchB2bRotatingVariants(cand: PrecisionCandidateModule) {
  const FIELDS = 1_000;
  const keys = Array.from({ length: FIELDS }, (_, i) => `f${i}`);
  const initial: Record<string, number> = {};
  for (let i = 0; i < FIELDS; i++) initial[keys[i]!] = i;

  // Measure selector evaluations per rotating setKey
  let selectorEvalsPerUpdate = 0;
  {
    const probeScope = cand.createScope();
    const probeStore = probeScope.createObjectStore!({ ...initial });
    let evals = 0;
    const probeUnsubs: (() => void)[] = [];
    for (let i = 0; i < FIELDS; i++) {
      const k = keys[i]!;
      probeUnsubs.push(
        probeStore.subscribeField(
          (s) => {
            evals++;
            return s[k];
          },
          () => {},
        ),
      );
    }
    evals = 0;
    for (let u = 0; u < 10; u++) {
      probeStore.setKey!(keys[(u * 97) % FIELDS]!, (u + 1) * 17);
    }
    selectorEvalsPerUpdate = evals / 10;
    for (let i = 0; i < probeUnsubs.length; i++) probeUnsubs[i]!();
  }

  const isFine = cand.capabilities.fineGrainedObjectStore;

  // Variant 1: B2b_rot (Pure fine-grained selector workload, rotating keys f0..f999)
  let B2b_rot: PrecisionTimingResult & { selectorEvalsPerUpdate: number };
  {
    const OPS = isFine ? 25_000 : 200;
    const scope = cand.createScope();
    const store = scope.createObjectStore!({ ...initial });
    let subAcc = 0;
    const unsubs: (() => void)[] = new Array(FIELDS);
    for (let i = 0; i < FIELDS; i++) {
      const k = keys[i]!;
      unsubs[i] = store.subscribeField(
        (s) => s[k] as number,
        (v) => {
          subAcc = (subAcc + (v | 0)) | 0;
        },
      );
    }
    let seq = 0;
    try {
      const timing = measurePrecision(OPS, () => {
        subAcc = 0;
        for (let i = 0; i < OPS; i++) {
          const n = ++seq;
          store.setKey!(keys[n % FIELDS]!, n);
        }
        return subAcc;
      });
      B2b_rot = { ...timing, selectorEvalsPerUpdate };
    } finally {
      for (let i = 0; i < FIELDS; i++) unsubs[i]!();
    }
  }

  // Variant 2: B2b_rot_snap16 (React 60fps frame snapshot: store.get() every 16th write)
  let B2b_rot_snap16: PrecisionTimingResult & {
    selectorEvalsPerUpdate: number;
    snapshotImmutable: boolean;
  };
  {
    const OPS = isFine ? 8_000 : 160;
    const scope = cand.createScope();
    const store = scope.createObjectStore!({ ...initial });
    let subAcc = 0;
    const unsubs: (() => void)[] = new Array(FIELDS);
    for (let i = 0; i < FIELDS; i++) {
      const k = keys[i]!;
      unsubs[i] = store.subscribeField(
        (s) => s[k] as number,
        (v) => {
          subAcc = (subAcc + (v | 0)) | 0;
        },
      );
    }
    let seq = 0;
    let prevSnap = store.get();
    let immutable = true;
    try {
      const timing = measurePrecision(OPS, () => {
        subAcc = 0;
        let snapAcc = 0;
        for (let i = 0; i < OPS; i++) {
          const n = ++seq;
          const k = keys[n % FIELDS]!;
          store.setKey!(k, n);
          if ((i & 15) === 15) {
            const snap = store.get();
            if (Object.is(snap, prevSnap)) immutable = false;
            prevSnap = snap;
            snapAcc = (snapAcc + (snap[k] as number)) | 0;
          }
        }
        return (subAcc + snapAcc) | 0;
      });
      B2b_rot_snap16 = { ...timing, selectorEvalsPerUpdate, snapshotImmutable: immutable };
    } finally {
      for (let i = 0; i < FIELDS; i++) unsubs[i]!();
    }
  }

  // Variant 3: B2b_rot_snap1 (Worst-case per-write useSyncExternalStore: store.get() every write)
  let B2b_rot_snap1: PrecisionTimingResult & {
    selectorEvalsPerUpdate: number;
    snapshotImmutable: boolean;
  };
  {
    const OPS = isFine ? 1_000 : 100;
    const scope = cand.createScope();
    const store = scope.createObjectStore!({ ...initial });
    let subAcc = 0;
    const unsubs: (() => void)[] = new Array(FIELDS);
    for (let i = 0; i < FIELDS; i++) {
      const k = keys[i]!;
      unsubs[i] = store.subscribeField(
        (s) => s[k] as number,
        (v) => {
          subAcc = (subAcc + (v | 0)) | 0;
        },
      );
    }
    let seq = 0;
    let prevSnap = store.get();
    let immutable = true;
    try {
      const timing = measurePrecision(OPS, () => {
        subAcc = 0;
        let snapAcc = 0;
        for (let i = 0; i < OPS; i++) {
          const n = ++seq;
          const k = keys[n % FIELDS]!;
          store.setKey!(k, n);
          const snap = store.get();
          if (Object.is(snap, prevSnap)) immutable = false;
          prevSnap = snap;
          snapAcc = (snapAcc + (snap[k] as number)) | 0;
        }
        return (subAcc + snapAcc) | 0;
      });
      B2b_rot_snap1 = { ...timing, selectorEvalsPerUpdate, snapshotImmutable: immutable };
    } finally {
      for (let i = 0; i < FIELDS; i++) unsubs[i]!();
    }
  }

  return { B2b_rot, B2b_rot_snap16, B2b_rot_snap1 };
}

function benchB2aRot(cand: PrecisionCandidateModule) {
  const FIELDS = 1_000;
  const OPS = 200;
  const keys = Array.from({ length: FIELDS }, (_, i) => `f${i}`);
  const initial: Record<string, number> = {};
  for (let i = 0; i < FIELDS; i++) initial[keys[i]!] = i;

  let selectorEvalsPerUpdate = 0;
  {
    const probeScope = cand.createScope();
    const probeStore = probeScope.createObjectStore!({ ...initial });
    let evals = 0;
    const probeUnsubs: (() => void)[] = [];
    for (let i = 0; i < FIELDS; i++) {
      const k = keys[i]!;
      probeUnsubs.push(
        probeStore.subscribeField(
          (s) => {
            evals++;
            return s[k];
          },
          () => {},
        ),
      );
    }
    evals = 0;
    for (let u = 0; u < 10; u++) {
      const k = keys[(u * 97) % FIELDS]!;
      probeStore.set((prev) => ({ ...prev, [k]: (u + 1) * 17 }));
    }
    selectorEvalsPerUpdate = evals / 10;
    for (let i = 0; i < probeUnsubs.length; i++) probeUnsubs[i]!();
  }

  const scope = cand.createScope();
  const store = scope.createObjectStore!({ ...initial });
  let subAcc = 0;
  const unsubs: (() => void)[] = new Array(FIELDS);
  for (let i = 0; i < FIELDS; i++) {
    const k = keys[i]!;
    unsubs[i] = store.subscribeField(
      (s) => s[k] as number,
      (v) => {
        subAcc = (subAcc + (v | 0)) | 0;
      },
    );
  }

  let seq = 0;
  try {
    const timing = measurePrecision(OPS, () => {
      subAcc = 0;
      for (let i = 0; i < OPS; i++) {
        const n = ++seq;
        const k = keys[n % FIELDS]!;
        store.set((prev) => ({ ...prev, [k]: n }));
      }
      return subAcc;
    });
    return { ...timing, selectorEvalsPerUpdate };
  } finally {
    for (let i = 0; i < FIELDS; i++) unsubs[i]!();
  }
}

function benchB9aBuild(cand: PrecisionCandidateModule) {
  const probe = cand.createScope();
  if (typeof probe.createCollection !== 'function') {
    return { supported: false as const };
  }
  const initialRows = makeInitial50kRows();
  const noop = () => {};
  const timing = measurePrecision(
    1,
    () => {
      const s = cand.createScope();
      const col = s.createCollection!(initialRows);
      const u = col.subscribeTopK(700, 50, noop);
      const top = col.getTopK(700, 50);
      u();
      return top.length;
    },
    { minWarmupMs: 120, minWarmupRuns: 3, measuredRuns: 15 },
  );
  return {
    supported: true as const,
    rowCount: initialRows.length,
    ...timing,
  };
}

function benchB9bRand50k(cand: PrecisionCandidateModule) {
  const probe = cand.createScope();
  if (typeof probe.createCollection !== 'function') {
    return { supported: false as const };
  }
  const ROW_COUNT = 50_000;
  const RING = 32_768;
  const RING_MASK = RING - 1;
  const initialRows = makeInitial50kRows();

  // Deterministic full-50k stationary workload: uniform IDs [0..49999], scores [0..999], 20% active toggle
  const rng = makeRng(20261205);
  const randIds = new Int32Array(RING);
  const randScores = new Int32Array(RING);
  const randToggle = new Uint8Array(RING);
  for (let i = 0; i < RING; i++) {
    randIds[i] = Math.floor(rng() * ROW_COUNT);
    randScores[i] = Math.floor(rng() * 1_000);
    randToggle[i] = rng() < 0.2 ? 1 : 0;
  }

  const activeState = new Uint8Array(ROW_COUNT);
  for (let i = 0; i < ROW_COUNT; i++) {
    activeState[i] = initialRows[i]!.active ? 1 : 0;
  }

  const OPS = cand.capabilities.incrementalCollection ? 5_000 : 20;
  const scope = cand.createScope();
  const col = scope.createCollection!(initialRows);
  let subAcc = 0;
  const unsub = col.subscribeTopK(700, 50, (rows) => {
    if (rows.length > 0) subAcc = (subAcc + rows[0]!.score + rows[rows.length - 1]!.id) | 0;
  });

  let cursor = 0;
  try {
    const timing = measurePrecision(
      OPS,
      () => {
        subAcc = 0;
        for (let u = 0; u < OPS; u++) {
          const idx = cursor & RING_MASK;
          cursor = (cursor + 1) & 0x3fffffff;
          const id = randIds[idx]!;
          if (randToggle[idx] === 1) {
            const nextActive = (activeState[id]! ^ 1) as 0 | 1;
            activeState[id] = nextActive;
            col.updateRow(id, { active: nextActive === 1 });
          } else {
            col.updateRow(id, { score: randScores[idx]! });
          }
        }
        return subAcc;
      },
      {
        minWarmupMs: 150,
        minWarmupRuns: cand.capabilities.incrementalCollection ? 5 : 3,
        measuredRuns: 15,
      },
    );
    return {
      supported: true as const,
      ringSize: RING,
      rowCount: ROW_COUNT,
      ...timing,
      usPerUpdate: round(timing.medianUs, 3),
      p95UsPerUpdate: round(timing.p95Us, 3),
      iqrUsPerUpdate: round(timing.iqrUs, 3),
    };
  } finally {
    unsub();
  }
}

interface ScalingResult {
  id: string;
  label: string;
  sizes: [number, number];
  /** Best of five fresh runs, per operation, at each size. */
  nsPerOp: [number, number];
  /** 1 when the cost of an operation does not depend on the size. */
  growth: number;
}

/** Costs that must not grow with the amount of state around an operation. */
function benchScaling(): ScalingResult[] {
  const ROW_OPS = 200;
  const collection = {
    getId: (r: RowRecord) => r.id,
    compare: (a: RowRecord, b: RowRecord) => a.score - b.score,
  };
  const row = (id: number, score = id): RowRecord => ({ id, score, active: true });
  const rows = (n: number): RowRecord[] => Array.from({ length: n }, (_, i) => row(i));
  // [id, label, small, large, operations per run (0: the size), setup]
  const cases: [string, string, number, number, number, (n: number) => () => void][] = [
    ['S1_row_mount', 'Mount n rows with getSignal()', 1_000, 8_000, 0, (n) => {
      const scope = createZwireScope();
      const col = createQueryCollection({ ...collection, scope, initial: rows(n) });
      return () => {
        for (let i = 0; i < n; i++) col.getSignal(i).subscribe(() => {});
      };
    }],
    ['S2_layer_updates', 'n updates of one atom in a layer', 500, 4_000, 0, (n) => {
      const scope = createZwireScope();
      const a = zwireAtom(0, { scope });
      const layer = createZwireOptimisticLayer(scope);
      return () => {
        for (let i = 0; i < n; i++) layer.update(a, (v) => v + 1);
      };
    }],
    ['S3_settle_set_key', 'n setKey() in settle()', 500, 4_000, 0, (n) => {
      const scope = createZwireScope();
      const keys = Array.from({ length: n }, (_, i) => `k${i}`);
      const initial = Object.fromEntries(keys.map((k) => [k, 0]));
      const store = createZwireObjectStore<Record<string, number>>(scope, initial);
      const layer = createZwireOptimisticLayer(scope);
      return () => {
        layer.settle(() => {
          for (let i = 0; i < n; i++) store.setKey(keys[i]!, 1);
        });
      };
    }],
    ['S4_upsert_mounted', 'Upsert with n rows mounted', 1_000, 8_000, ROW_OPS, (n) => {
      const scope = createZwireScope();
      const col = createTransactionalCollection({ ...collection, scope, initial: rows(n) });
      for (let i = 0; i < n; i++) col.getSignal(i).subscribe(() => {});
      return () => {
        for (let i = 0; i < ROW_OPS; i++) col.upsert(row(1, i + 0.5));
      };
    }],
    ['S5_bridged_write', 'Atom write with a sync bridge, n keys', 1_000, 8_000, ROW_OPS, (n) => {
      const scope = createZwireScope();
      const atoms = Array.from({ length: n }, (_, i) => hydratable(`k${i}`, 0, { scope }));
      createSyncBridge(scope, { push() {}, subscribe: () => () => {} });
      let v = 0;
      // Builds the key index.
      atoms[0]!.set(++v);
      return () => {
        for (let i = 0; i < ROW_OPS; i++) atoms[i & 7]!.set(++v);
      };
    }],
    ['S6_encode_frame', 'encodeFrame() with n rows', 200, 1_600, 0, (n) => {
      const frame = {
        v: 5,
        type: 'patch',
        txId: 't',
        seq: 1,
        collections: Array.from({ length: n }, (_, i) => ({
          collection: 'o',
          op: 'upsert',
          item: { id: i, price: i * 1.5, qty: 3, side: 'buy', user: { name: 'a', tier: 2 } },
          origin: 'local',
          txId: 't',
        })),
      } as unknown as Parameters<typeof encodeFrame>[0];
      return () => {
        encodeFrame(frame);
      };
    }],
  ];
  return cases.map(([id, label, small, large, ops, setup]) => {
    const best = (n: number): number => {
      let ns = Infinity;
      for (let i = 0; i < 6; i++) {
        const run = setup(n);
        const t0 = process.hrtime.bigint();
        run();
        // The first run only warms up.
        if (i > 0) ns = Math.min(ns, Number(process.hrtime.bigint() - t0) / (ops || n));
      }
      return ns;
    };
    best(small);
    const [a, b] = [best(small), best(large)];
    return {
      id,
      label,
      sizes: [small, large],
      nsPerOp: [round(a, 1), round(b, 1)],
      growth: round(b / a, 2),
    };
  });
}

function runBenchSuiteForTarget(cand: PrecisionCandidateModule) {
  // Brief CPU frequency spin-up inside fresh worker process
  {
    const t0 = performance.now();
    let spin = 0;
    while (performance.now() - t0 < 50) {
      for (let i = 0; i < 40_000; i++) spin = (spin + i * 3) | 0;
    }
    GLOBAL_SINK = (GLOBAL_SINK + spin) | 0;
  }

  // Order pure scalar graph benchmarks FIRST before megamorphic object/collection workloads
  const B1 = benchB1(cand);
  forceGC();

  const B3a = benchB3a(cand);
  forceGC();

  const B3b = benchB3b(cand);
  forceGC();

  const B3c_unwatched_unrelated_50k = benchB3cUnwatchedUnrelated50k(cand);
  forceGC();

  const B4 = benchB4(cand);
  forceGC();

  const B5 = benchB5(cand);
  forceGC();

  const B6 = benchB6(cand);
  forceGC();

  const B7 = benchB7(cand);
  forceGC();

  const B8 = benchB8(cand);
  forceGC();

  const B3d_unwatched_16_atoms = benchB3dUnwatchedWide(cand, false);
  forceGC();

  const B3d_unwatched_16_atoms_unrelated = benchB3dUnwatchedWide(cand, true);
  forceGC();

  const B2c_atom_map_rot = benchB2cAtomMapRot(cand);
  forceGC();

  const { B2b_rot, B2b_rot_snap16, B2b_rot_snap1 } = benchB2bRotatingVariants(cand);
  forceGC();

  const B2a_rot = benchB2aRot(cand);
  forceGC();

  const B9a_build = benchB9aBuild(cand);
  forceGC();

  const B9b_rand_50k = benchB9bRand50k(cand);
  forceGC();

  const scaling = cand.id === 'zwire' ? benchScaling() : undefined;

  return {
    checksumSink: GLOBAL_SINK,
    benchmarks: {
      B1,
      B2a_rot,
      B2b_rot,
      B2b_rot_snap16,
      B2b_rot_snap1,
      B2c_atom_map_rot,
      B3a,
      B3b,
      B3c_unwatched_unrelated_50k,
      B3d_unwatched_16_atoms,
      B3d_unwatched_16_atoms_unrelated,
      B4,
      B5,
      B6,
      B7,
      B8,
      B9a_build,
      B9b_rand_50k,
      scaling,
    },
  };
}

// ============================================================================
// Worker Mode 4: Tree-Shaken Virtual-Entrypoint Bundle Matrix (--worker-bundles)
// ============================================================================

interface BundleMeasure {
  minifiedBytes: number;
  minifiedKB: number;
  gzippedBytes: number;
  gzippedKB: number;
}

interface SubpathBundleEntry {
  id: string;
  label: string;
  standalone: BundleMeasure;
  combinedWithCore?: BundleMeasure;
  incrementalDeltaGzipBytes?: number;
  incrementalDeltaMinBytes?: number;
  budgetGzipBytes?: number;
  budgetKind?: 'standalone' | 'delta';
  budgetPass?: boolean;
}

async function bundleVirtual(contents: string): Promise<BundleMeasure> {
  const virtualId = path.join(ROOT_DIR, '__zwire_virtual_entry__.ts');
  const bundle = await rolldown({
    input: virtualId,
    cwd: ROOT_DIR,
    // UI frameworks are peer dependencies of their adapter subpaths and never bundled
    external: [/^(?:react|vue|solid-js|svelte)(?:\/|$)/],
    treeshake: true,
    resolve: {
      modules: [path.join(BENCH_DIR, 'node_modules'), 'node_modules'],
    },
    plugins: [
      {
        name: 'zwire-virtual-entry',
        resolveId(id) {
          if (id === virtualId) return id;
          if (id === '@zwire/core') {
            return path.join(ROOT_DIR, 'packages', 'core', 'src', 'index.ts');
          }
          // Adapter subpaths import their mirror core subpath; measure it from source too.
          const sub = /^@zwire\/core\/([a-z]+)$/.exec(id);
          if (sub !== null) {
            return path.join(ROOT_DIR, 'packages', 'core', 'src', sub[1]!, 'index.ts');
          }
          return null;
        },
        load(id) {
          return id === virtualId ? contents : null;
        },
      },
    ],
  });
  try {
    const generated = await bundle.generate({
      format: 'esm',
      minify: true,
      comments: false,
    });
    const code = Buffer.from(generated.output[0]!.code, 'utf8');
    const minifiedBytes = code.byteLength;
    const gzippedBytes = zlib.gzipSync(code, { level: 9 }).byteLength;
    return {
      minifiedBytes,
      minifiedKB: round(minifiedBytes / 1024, 2),
      gzippedBytes,
      gzippedKB: round(gzippedBytes / 1024, 2),
    };
  } finally {
    await bundle.close();
  }
}

async function runBundleMatrix(): Promise<{ entries: SubpathBundleEntry[] }> {
  const entries: SubpathBundleEntry[] = [];

  // @tanstack/store baselines
  entries.push({
    id: 'tanstack_minimal',
    label: '@tanstack/store { createAtom, batch }',
    standalone: await bundleVirtual(`export { createAtom, batch } from '@tanstack/store';`),
  });
  entries.push({
    id: 'tanstack_store',
    label: '@tanstack/store { createStore, createAtom, batch }',
    standalone: await bundleVirtual(
      `export { createStore, createAtom, batch } from '@tanstack/store';`,
    ),
  });
  entries.push({
    id: 'tanstack_full',
    label: '@tanstack/store (export *)',
    standalone: await bundleVirtual(`export * from '@tanstack/store';`),
  });

  // @zwire/core atom-only, minimal & full
  const zwireAtomOnly = await bundleVirtual(
    `export { atom, batch } from './packages/core/src/index.ts';`,
  );
  entries.push({
    id: 'zwire_core_atom_only',
    label: '@zwire/core { atom, batch }',
    standalone: zwireAtomOnly,
    budgetGzipBytes: 3150,
    budgetKind: 'standalone',
    budgetPass: zwireAtomOnly.gzippedBytes <= 3150,
  });

  const zwireMin = await bundleVirtual(
    `export { atom, computed, subscribe, batch } from './packages/core/src/index.ts';`,
  );
  entries.push({
    id: 'zwire_core_minimal',
    label: '@zwire/core { atom, computed, subscribe, batch }',
    standalone: zwireMin,
    budgetGzipBytes: 4750,
    budgetKind: 'standalone',
    budgetPass: zwireMin.gzippedBytes <= 4750,
  });

  const zwireFull = await bundleVirtual(`export * from './packages/core/src/index.ts';`);
  entries.push({
    id: 'zwire_core_full',
    label: '@zwire/core (export *)',
    standalone: zwireFull,
    budgetGzipBytes: 6950,
    budgetKind: 'standalone',
    budgetPass: zwireFull.gzippedBytes <= 6950,
  });

  // Every @zwire/core subpath (including tree-shaken slices) + @zwire/* framework adapter:
  // standalone + incremental delta over core full
  const subpaths: Array<{
    id: string;
    label: string;
    exportExpr: string;
    budgetGzipBytes: number;
    budgetKind: 'standalone' | 'delta';
    /** Extra entry already paid for by the baseline (an adapter subpath's mirror core subpath). */
    deltaBaseExpr?: string;
  }> = [
    {
      id: 'zwire_tx',
      label: '@zwire/core/tx',
      exportExpr: `export * from './packages/core/src/tx/index.ts';`,
      budgetGzipBytes: 4500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_collections',
      label: '@zwire/core/collections { createCollection }',
      exportExpr: `export { createCollection } from './packages/core/src/collections/index.ts';`,
      budgetGzipBytes: 4500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_collections_full',
      label: '@zwire/core/collections (export *)',
      exportExpr: `export * from './packages/core/src/collections/index.ts';`,
      budgetGzipBytes: 7000,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_protocol_hydration',
      label: '@zwire/core/protocol { hydratable, dehydrate, hydrate }',
      exportExpr: `export { hydratable, dehydrate, hydrate } from './packages/core/src/protocol/index.ts';`,
      budgetGzipBytes: 1500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_protocol_sync_v4',
      label: '@zwire/core/protocol { createSyncBridge }',
      exportExpr: `export { createSyncBridge } from './packages/core/src/protocol/index.ts';`,
      budgetGzipBytes: 3500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_protocol',
      label: '@zwire/core/protocol (export *)',
      exportExpr: `export * from './packages/core/src/protocol/index.ts';`,
      budgetGzipBytes: 12400,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_protocol_authority',
      label: '@zwire/core/protocol/authority',
      exportExpr: `export * from './packages/core/src/protocol/authority.ts';`,
      budgetGzipBytes: 8000,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_store_object',
      label: '@zwire/core/store { createObjectStore }',
      exportExpr: `export { createObjectStore } from './packages/core/src/store/index.ts';`,
      budgetGzipBytes: 3500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_store_deep',
      label: '@zwire/core/store { createDeepStore }',
      exportExpr: `export { createDeepStore } from './packages/core/src/store/index.ts';`,
      budgetGzipBytes: 3500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_optics',
      label: '@zwire/core/optics',
      exportExpr: `export * from './packages/core/src/optics/index.ts';`,
      budgetGzipBytes: 2500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_react',
      label: '@zwire/react',
      exportExpr: `export * from './packages/adapters/react/src/index.ts';`,
      budgetGzipBytes: 1500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_vue',
      label: '@zwire/vue',
      exportExpr: `export * from './packages/adapters/vue/src/index.ts';`,
      budgetGzipBytes: 1500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_solid',
      label: '@zwire/solid',
      exportExpr: `export * from './packages/adapters/solid/src/index.ts';`,
      budgetGzipBytes: 1500,
      budgetKind: 'delta',
    },
    {
      id: 'zwire_svelte',
      label: '@zwire/svelte',
      exportExpr: `export * from './packages/adapters/svelte/src/index.ts';`,
      budgetGzipBytes: 1500,
      budgetKind: 'delta',
    },
    // Adapter subpaths are measured over core plus the core subpath they mirror.
    ...(
      [
        ['tx', 1500, 'tx'],
        ['collections', 800, 'collections'],
        ['resource', 650, 'resource'],
        ['protocol', 1200, 'protocol'],
        ['devtools', 700, 'devtools'],
      ] as const
    ).flatMap(([sub, budgetGzipBytes, mirror]) =>
      ['react', 'vue', 'solid', 'svelte'].map((name) => ({
        id: `zwire_${name}_${sub}`,
        label: `@zwire/${name}/${sub}`,
        exportExpr: `export * from './packages/adapters/${name}/src/${sub}.ts';`,
        budgetGzipBytes,
        budgetKind: 'delta' as const,
        deltaBaseExpr: `export * from './packages/core/src/${mirror}/index.ts';`,
      })),
    ),
  ];

  for (const sp of subpaths) {
    const standalone = await bundleVirtual(sp.exportExpr);
    const baseExpr =
      sp.deltaBaseExpr === undefined
        ? `export * from './packages/core/src/index.ts';`
        : `export * from './packages/core/src/index.ts';\n${sp.deltaBaseExpr}`;
    const baseline = sp.deltaBaseExpr === undefined ? zwireFull : await bundleVirtual(baseExpr);
    const combinedWithCore = await bundleVirtual(`${baseExpr}\n${sp.exportExpr}`);
    const incrementalDeltaGzipBytes = combinedWithCore.gzippedBytes - baseline.gzippedBytes;
    const incrementalDeltaMinBytes = combinedWithCore.minifiedBytes - baseline.minifiedBytes;
    const measuredForBudget =
      sp.budgetKind === 'standalone' ? standalone.gzippedBytes : incrementalDeltaGzipBytes;
    entries.push({
      id: sp.id,
      label: sp.label,
      standalone,
      combinedWithCore,
      incrementalDeltaGzipBytes,
      incrementalDeltaMinBytes,
      budgetGzipBytes: sp.budgetGzipBytes,
      budgetKind: sp.budgetKind,
      budgetPass: measuredForBudget <= sp.budgetGzipBytes,
    });
  }

  return { entries };
}

// ============================================================================
// Subprocess Isolation Dispatcher & Formatting
// ============================================================================

function invokeWorker<T>(
  flag: '--worker-correctness' | '--worker-memory' | '--worker-bench' | '--worker-bundles',
  targetId?: string,
): T {
  const args = IS_BUN
    ? targetId !== undefined
      ? [__filename, flag, targetId]
      : [__filename, flag]
    : targetId !== undefined
      ? ['--expose-gc', __filename, flag, targetId]
      : ['--expose-gc', __filename, flag];

  const stdout = execFileSync(process.execPath, args, {
    encoding: 'utf8',
    maxBuffer: 32 * 1024 * 1024,
    timeout: 180_000,
  });
  const marker = '__PRECISION_BENCH_JSON__';
  const idx = stdout.lastIndexOf(marker);
  if (idx === -1) {
    throw new Error(`Worker (${flag} ${targetId ?? ''}) produced no JSON marker:\n${stdout}`);
  }
  return JSON.parse(stdout.slice(idx + marker.length).trim()) as T;
}

function pad(str: string, len: number, right = false): string {
  if (str.length >= len) return str.slice(0, len);
  const gap = ' '.repeat(len - str.length);
  return right ? gap + str : str + gap;
}

function printTable(
  title: string,
  headers: string[],
  rows: string[][],
  rightAlignCols: Set<number>,
): void {
  const widths = headers.map((h, i) => {
    let w = h.length;
    for (const r of rows) w = Math.max(w, (r[i] ?? '').length);
    return w;
  });
  console.log(`\n=== ${title} ===`);
  console.log(headers.map((h, i) => pad(h, widths[i]!, rightAlignCols.has(i))).join(' | '));
  console.log(widths.map((w) => '-'.repeat(w)).join('-+-'));
  for (const r of rows) {
    console.log(r.map((cell, i) => pad(cell, widths[i]!, rightAlignCols.has(i))).join(' | '));
  }
}

function resolveOutPath(): string {
  const outIdx = process.argv.indexOf('--out');
  if (outIdx !== -1 && process.argv[outIdx + 1]) {
    return path.resolve(process.argv[outIdx + 1]!);
  }
  return path.join(BENCH_DIR, IS_BUN ? 'results_jsc.json' : 'results_v8.json');
}

/** Replaces the bundle table in docs/BENCHMARKS.md with the one just measured. */
function writeBundleDocs(entries: SubpathBundleEntry[]): void {
  const docPath = path.resolve(ROOT_DIR, '..', 'docs', 'BENCHMARKS.md');
  const n = (bytes: number): string => bytes.toLocaleString('en-US');
  const rows = entries.map((e) => {
    const combined = e.combinedWithCore ? n(e.combinedWithCore.gzippedBytes) : '—';
    const delta =
      e.incrementalDeltaGzipBytes !== undefined ? `+${n(e.incrementalDeltaGzipBytes)}` : '—';
    const budget =
      e.budgetGzipBytes !== undefined ? `${n(e.budgetGzipBytes)} ${e.budgetKind}` : '—';
    return `| \`${e.label}\` | ${n(e.standalone.minifiedBytes)} | ${n(e.standalone.gzippedBytes)} | ${combined} | ${delta} | ${budget} |`;
  });
  const doc = readFileSync(docPath, 'utf8');
  const table = /(\| Entrypoint \| Minified \(B\) .*\n\|[ :|-]+\|\n)(?:\|.*\n)+/;
  if (!table.test(doc)) throw new Error(`No bundle table in ${docPath}`);
  writeFileSync(docPath, doc.replace(table, (_, head: string) => `${head}${rows.join('\n')}\n`));
  console.log(`\nUpdated the bundle table in ${docPath}`);
}

// ============================================================================
// Main Entrypoint
// ============================================================================

async function main(): Promise<void> {
  // Worker Mode 1: Isolated async correctness & GC regression gates (1..15)
  const corrIdx = process.argv.indexOf('--worker-correctness');
  if (corrIdx !== -1) {
    const id = process.argv[corrIdx + 1]!;
    const cand = await loadTarget(id);
    const correctness = await runCorrectnessGateForTarget(cand);
    process.stdout.write(
      `__PRECISION_BENCH_JSON__${JSON.stringify({
        id: cand.id,
        name: cand.name,
        architecture: cand.architecture,
        coreEntryFile: cand.coreEntryFile,
        capabilities: cand.capabilities,
        correctness,
      })}\n`,
    );
    return;
  }

  // Worker Mode 2: Isolated pristine-heap popped-frame memory suite
  const memIdx = process.argv.indexOf('--worker-memory');
  if (memIdx !== -1) {
    const id = process.argv[memIdx + 1]!;
    const cand = await loadTarget(id);
    const mem = runMemorySuiteForTarget(cand);
    process.stdout.write(`__PRECISION_BENCH_JSON__${JSON.stringify(mem)}\n`);
    return;
  }

  // Worker Mode 3: Isolated 15-run CPU/latency benchmarks
  const benchIdx = process.argv.indexOf('--worker-bench');
  if (benchIdx !== -1) {
    const id = process.argv[benchIdx + 1]!;
    const cand = await loadTarget(id);
    const res = runBenchSuiteForTarget(cand);
    process.stdout.write(`__PRECISION_BENCH_JSON__${JSON.stringify(res)}\n`);
    return;
  }

  // Worker Mode 4: Virtual tree-shaken Rolldown + level-9 gzip bundle matrix
  if (process.argv.includes('--worker-bundles')) {
    const res = await runBundleMatrix();
    process.stdout.write(`__PRECISION_BENCH_JSON__${JSON.stringify(res)}\n`);
    return;
  }

  // Standalone bundle budget verification gate (--check-bundles)
  if (process.argv.includes('--check-bundles')) {
    const bundleMatrix = await runBundleMatrix();
    printTable(
      'B10: VIRTUAL TREE-SHAKEN BUNDLE MATRIX (ROLLDOWN MIN + GZIP LEVEL 9)',
      ['Bundle', 'Min (B)', 'Gzip (B)', 'Core+Sub (B gz)', 'Delta (B gz)', 'Budget'],
      bundleMatrix.entries.map((e) => [
        e.label,
        `${e.standalone.minifiedBytes}`,
        `${e.standalone.gzippedBytes}`,
        e.combinedWithCore ? `${e.combinedWithCore.gzippedBytes}` : '-',
        e.incrementalDeltaGzipBytes !== undefined ? `+${e.incrementalDeltaGzipBytes}` : '-',
        e.budgetGzipBytes !== undefined
          ? `${e.budgetPass ? 'PASS' : 'FAIL'} (<=${e.budgetGzipBytes}B ${e.budgetKind})`
          : '-',
      ]),
      new Set([1, 2, 3, 4]),
    );
    if (process.argv.includes('--write-docs')) writeBundleDocs(bundleMatrix.entries);
    const failed = bundleMatrix.entries.filter((e) => e.budgetPass === false);
    if (failed.length > 0) {
      console.error(
        `\nBundle budget check FAILED (${failed.length} over budget): ${failed.map((e) => e.id).join(', ')}`,
      );
      process.exit(1);
    }
    const budgeted = bundleMatrix.entries.filter((e) => e.budgetPass !== undefined).length;
    console.log(`\nAll ${budgeted} @zwire/core bundle budgets PASSED.`);
    return;
  }

  // Orchestrator Mode
  const suiteStart = performance.now();
  const outPath = resolveOutPath();
  const includeCandidates = process.argv.includes('--include-candidates');
  const onlyCorrectness = process.argv.includes('--correctness-only');
  const manifest = includeCandidates ? ALL_TARGETS : DEFAULT_TARGETS;

  const engine = IS_BUN ? 'JavaScriptCore' : 'V8';
  const runtime = IS_BUN ? 'bun' : 'node';
  const runtimeVersion = IS_BUN ? (BUN_OBJ?.version ?? 'unknown') : process.version;
  const engineVersion = IS_BUN ? (BUN_OBJ?.revision ?? 'unknown') : (process.versions.v8 ?? 'unknown');
  const cpuModel = os.cpus()[0]?.model ?? 'unknown';

  console.log(
    `Precision Benchmark | engine=${engine} (${runtime} ${runtimeVersion}, rev=${engineVersion}) | ${process.platform}/${process.arch} | ${cpuModel}`,
  );
  console.log(`Targets (${manifest.length}): ${manifest.map((t) => t.id).join(', ')} | out=${outPath}`);

  // Phase 1: Isolated Correctness & GC Gates (15 checks)
  interface TargetMetaAndCorrectness {
    id: string;
    name: string;
    architecture: string;
    coreEntryFile: string;
    capabilities: CandidateCapabilities;
    correctness: CorrectnessReport;
  }

  const targetMetaList: TargetMetaAndCorrectness[] = [];
  for (const entry of manifest) {
    targetMetaList.push(
      invokeWorker<TargetMetaAndCorrectness>('--worker-correctness', entry.id),
    );
  }

  const gateNames = [
    'basic_and_diamond',
    'early_cutoff',
    'dynamic_deps',
    'undefined_set',
    'exception_recovery',
    'ssr_isolation',
    'object_store_fanout',
    'optimistic_rebase',
    'collection_accuracy',
    'computed_chain_unsub_gc',
    'unwatched_computed_gc',
    'nested_computed_no_dup_link',
    'object_store_setkey_immutability',
    'optics_subscribe_focus',
    'sparse_object_store_lazy_keys',
  ];

  const gateShort = [
    'Target',
    'G1',
    'G2',
    'G3',
    'G4',
    'G5',
    'G6',
    'G7',
    'G8',
    'G9',
    'G10',
    'G11',
    'G12',
    'G13',
    'G14',
    'G15',
  ];
  const gateRows = targetMetaList.map((tm) => [
    tm.id,
    ...gateNames.map((g) => {
      const r = tm.correctness[g]!;
      if (r.skipped) return 'N/A';
      return r.passed ? 'PASS' : 'FAIL';
    }),
  ]);
  printTable('CORRECTNESS & GC REGRESSION GATES (15 CHECKS, PROCESS-ISOLATED)', gateShort, gateRows, new Set());

  for (const tm of targetMetaList) {
    for (const g of gateNames) {
      const r = tm.correctness[g]!;
      if (!r.passed) {
        console.log(`  [FAIL] ${tm.id} :: ${g} -> ${r.detail}`);
      }
    }
  }

  if (onlyCorrectness) return;

  // Phase 2: Isolated Pristine-Heap Popped-Frame Memory Suite
  const memoryByTarget: Record<string, MemoryWorkerResult> = {};
  let totalChecksumSink = 0;
  for (const tm of targetMetaList) {
    const mem = invokeWorker<MemoryWorkerResult>('--worker-memory', tm.id);
    memoryByTarget[tm.id] = mem;
    totalChecksumSink = (totalChecksumSink + (mem.checksumSink | 0)) | 0;
  }

  // Phase 3: Isolated 15-Run Precision CPU/Latency Benchmarks
  const benchByTarget: Record<string, Record<string, any>> = {};
  for (const tm of targetMetaList) {
    console.log(`Running 15-run isolated benchmarks for [${tm.id}] ${tm.name}...`);
    const bOut = invokeWorker<{ checksumSink: number; benchmarks: Record<string, any> }>(
      '--worker-bench',
      tm.id,
    );
    totalChecksumSink = (totalChecksumSink + (bOut.checksumSink | 0)) | 0;
    const mem = memoryByTarget[tm.id]!;
    const b = bOut.benchmarks;

    // Compose canonical upgraded workloads (merging popped-frame memory into B4, B5, B9a, B10)
    benchByTarget[tm.id] = {
      B1: b.B1,
      B2a_rot: b.B2a_rot,
      B2b_rot: b.B2b_rot,
      B2b_rot_snap16: b.B2b_rot_snap16,
      B2b_rot_snap1: b.B2b_rot_snap1,
      B2c_atom_map_rot: b.B2c_atom_map_rot,
      B3a: b.B3a,
      B3b: b.B3b,
      B3c_unwatched_unrelated_50k: b.B3c_unwatched_unrelated_50k,
      B3d_unwatched_16_atoms: b.B3d_unwatched_16_atoms,
      B3d_unwatched_16_atoms_unrelated: b.B3d_unwatched_16_atoms_unrelated,
      B4: {
        ...b.B4,
        heapDeltaBytes: mem.B4_dep_flip_heap_delta.retainedHeapBytes,
        heapDeltaKB: mem.B4_dep_flip_heap_delta.retainedHeapKB,
      },
      B5: {
        ...b.B5,
        retainedHeapBytes: mem.B5_sub_churn_10k_retained.retainedHeapBytes,
        retainedHeapKB: mem.B5_sub_churn_10k_retained.retainedHeapKB,
      },
      B6: b.B6,
      B7: b.B7,
      B8: b.B8,
      B9a_build_and_heap: {
        ...b.B9a_build,
        heap: mem.B9a_collection_50k_heap,
      },
      B9b_rand_50k: b.B9b_rand_50k,
      scaling: b.scaling,
      B10_bundles_and_popped_heap: {
        mem_10k_atoms_subs: mem.B10_mem_10k_atoms_subs,
        sparse_object_store_heap: mem.B15_sparse_object_store_heap,
      },
    };
  }

  // Phase 4: Virtual Tree-Shaken Rolldown + Level-9 Gzip Bundle Matrix
  const bundleMatrix = invokeWorker<{ entries: SubpathBundleEntry[] }>('--worker-bundles');

  // Attach primary target bundle summary onto each target's B10_bundles_and_popped_heap
  const bundleById = new Map(bundleMatrix.entries.map((e) => [e.id, e]));
  for (const tm of targetMetaList) {
    const b10 = benchByTarget[tm.id]!.B10_bundles_and_popped_heap;
    if (tm.id === 'zwire') {
      b10.coreMinimal = bundleById.get('zwire_core_minimal')?.standalone;
      b10.coreFull = bundleById.get('zwire_core_full')?.standalone;
    } else if (tm.id === 'tanstack-atom') {
      b10.coreMinimal = bundleById.get('tanstack_minimal')?.standalone;
      b10.coreFull = bundleById.get('tanstack_full')?.standalone;
    } else if (tm.id === 'tanstack-store') {
      b10.coreMinimal = bundleById.get('tanstack_store')?.standalone;
      b10.coreFull = bundleById.get('tanstack_full')?.standalone;
    }
  }

  // Print Concise Headline Tables
  const fmtNs = (t: PrecisionTimingResult) => `${t.medianNs} [p95:${t.p95Ns} iqr:${t.iqrNs}]`;
  const fmtUs = (t: PrecisionTimingResult) => `${t.medianUs} [p95:${t.p95Us} iqr:${t.iqrUs}]`;

  printTable(
    `CORE & GRAPH BENCHMARKS (${engine}, 15 RUNS, LOWER = BETTER)`,
    [
      'Target',
      'B1 (ns)',
      'B3a (us)',
      'B3b (ns)',
      'B3c unw (ns)',
      'B3d unw16 (ns)',
      'B3d +write (ns)',
      'B4 flip (ns)',
      'B5 10k (ns)',
    ],
    targetMetaList.map((tm) => {
      const b = benchByTarget[tm.id]!;
      return [
        tm.id,
        fmtNs(b.B1),
        fmtUs(b.B3a),
        fmtNs(b.B3b),
        fmtNs(b.B3c_unwatched_unrelated_50k),
        fmtNs(b.B3d_unwatched_16_atoms),
        fmtNs(b.B3d_unwatched_16_atoms_unrelated),
        fmtNs(b.B4),
        fmtNs(b.B5),
      ];
    }),
    new Set([1, 2, 3, 4, 5, 6, 7, 8]),
  );

  printTable(
    `OBJECT STORE & ATOMMAP ROTATING-KEY BENCHMARKS (${engine}, 15 RUNS)`,
    ['Target', 'B2a rot (us)', 'B2b rot (ns)', 'B2b snap16 (ns)', 'B2b snap1 (ns)', 'B2c map (ns)', 'B2c arr (ns)'],
    targetMetaList.map((tm) => {
      const b = benchByTarget[tm.id]!;
      return [
        tm.id,
        fmtUs(b.B2a_rot),
        fmtNs(b.B2b_rot),
        fmtNs(b.B2b_rot_snap16),
        fmtNs(b.B2b_rot_snap1),
        fmtNs(b.B2c_atom_map_rot.atomMap),
        fmtNs(b.B2c_atom_map_rot.decomposedArray),
      ];
    }),
    new Set([1, 2, 3, 4, 5, 6]),
  );

  printTable(
    `BATCH, OPTIMISTIC, SSR, COLLECTIONS & POPPED-FRAME MEMORY (${engine})`,
    ['Target', 'B6 batch (us)', 'B7 opt (us)', 'B8 SSR (ms)', 'B9a build/heap', 'B9b rand50k (us)', 'B10 mem (B/pair)'],
    targetMetaList.map((tm) => {
      const b = benchByTarget[tm.id]!;
      const b9a = b.B9a_build_and_heap;
      const b9b = b.B9b_rand_50k;
      const m10 = b.B10_bundles_and_popped_heap.mem_10k_atoms_subs;
      return [
        tm.id,
        `${b.B6.usPerBatch} [p95:${b.B6.p95UsPerBatch}]`,
        b.B7.supported ? `${b.B7.usPerCycle} [p95:${b.B7.p95UsPerCycle}]` : 'N/A',
        b.B8.supported ? `${b.B8.msFor500Scopes}ms` : 'N/A',
        b9a.supported ? `${b9a.medianMs}ms / ${b9a.heap.retainedHeapKB}KB` : 'N/A',
        b9b.supported ? `${b9b.usPerUpdate} [p95:${b9b.p95UsPerUpdate}]` : 'N/A',
        `${m10.bytesPerAtomSub}B${m10.objectsPerAtomSub !== undefined ? ` (${m10.objectsPerAtomSub} obj)` : ''}`,
      ];
    }),
    new Set([1, 2, 3, 4, 5, 6]),
  );

  const scaling = targetMetaList.flatMap(
    (tm) => (benchByTarget[tm.id]!.scaling as ScalingResult[] | undefined) ?? [],
  );
  printTable(
    `SCALING: COST OF ONE OPERATION AS THE STATE AROUND IT GROWS (${engine})`,
    ['Case', 'n', 'ns/op', 'n (large)', 'ns/op (large)', 'Growth'],
    scaling.map((c) => [
      c.label,
      `${c.sizes[0]}`,
      `${c.nsPerOp[0]}`,
      `${c.sizes[1]}`,
      `${c.nsPerOp[1]}`,
      `${c.growth}x`,
    ]),
    new Set([1, 2, 3, 4, 5]),
  );

  printTable(
    'B10: VIRTUAL TREE-SHAKEN BUNDLE MATRIX (ROLLDOWN MIN + GZIP LEVEL 9)',
    ['Bundle', 'Min (B)', 'Gzip (B)', 'Core+Sub (B gz)', 'Delta (B gz)', 'Budget'],
    bundleMatrix.entries.map((e) => [
      e.label,
      `${e.standalone.minifiedBytes}`,
      `${e.standalone.gzippedBytes}`,
      e.combinedWithCore ? `${e.combinedWithCore.gzippedBytes}` : '-',
      e.incrementalDeltaGzipBytes !== undefined ? `+${e.incrementalDeltaGzipBytes}` : '-',
      e.budgetGzipBytes !== undefined
        ? `${e.budgetPass ? 'PASS' : 'FAIL'} (<=${e.budgetGzipBytes}B ${e.budgetKind})`
        : '-',
    ]),
    new Set([1, 2, 3, 4]),
  );

  const wallTimeSec = round((performance.now() - suiteStart) / 1000, 2);

  const output = {
    meta: {
      timestamp: new Date().toISOString(),
      engine,
      runtime,
      runtimeVersion,
      engineVersion,
      platform: process.platform,
      arch: process.arch,
      cpuModel,
      measuredRuns: 15,
      isolationMode: '4-mode-process-isolated-per-target',
      wallTimeSec,
      checksumSink: totalChecksumSink,
    },
    bundles: bundleMatrix.entries,
    targets: targetMetaList.map((tm) => ({
      id: tm.id,
      name: tm.name,
      architecture: tm.architecture,
      coreEntryFile: tm.coreEntryFile,
      capabilities: tm.capabilities,
      correctness: tm.correctness,
      memory: memoryByTarget[tm.id],
      benchmarks: benchByTarget[tm.id],
    })),
  };

  writeFileSync(outPath, JSON.stringify(output, null, 2) + '\n', 'utf8');
  console.log(`\nWrote precision benchmark results to ${outPath} in ${wallTimeSec}s (checksum=${totalChecksumSink})`);
}

main().catch((err) => {
  console.error('Fatal precision benchmark error:', err);
  process.exit(1);
});
