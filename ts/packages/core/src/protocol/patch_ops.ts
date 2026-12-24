import { registerInstrumentation } from '../core/instrumentation.ts';
import {
  AtomNode,
  ScopeImpl,
  defineProp,
  getBaseInstrumentation,
  getCommittedValue,
  getCommittedVersion,
  isDraftStoreTarget,
  isLiftedSignal,
  resolveDepNode,
  writeSignalBase,
  type DraftStoreTarget,
  type LiftedWritableSignal,
  type StoreKeyWrite,
} from '../core/internal.ts';
import type { Unsubscribe, WritableSignal } from '../core/types.ts';
import type { StatePatch } from './index.ts';
import { isPlainRecord } from './wire.ts';

export type PendingOp =
  | { readonly kind: 'set'; readonly value: unknown }
  | { readonly kind: 'delete' }
  | {
      readonly kind: 'fields';
      readonly fields: Map<string, unknown>;
      readonly deletes: Set<string>;
    };

/** Lenses by the root they project. */
type Roots = Map<object, { key: string; sig: LiftedWritableSignal<any> }[]>;

function addLens(roots: Roots, key: string, sig: WritableSignal<any>): void {
  if (!isLiftedSignal(sig)) return;
  const root = sig._rootSignal();
  const list = roots.get(root);
  if (list) list.push({ key, sig });
  else roots.set(root, [{ key, sig }]);
}

interface KeyIndex {
  readonly keys: WeakMap<object, string>;
  readonly roots: Roots;
  add(key: string, sig: WritableSignal<any>): void;
}

function keyIndex(sc: ScopeImpl): KeyIndex | undefined {
  const keyed = sc._keyed;
  if (!keyed || keyed.reverse) return keyed?.reverse as KeyIndex | undefined;
  const keys: KeyIndex['keys'] = new WeakMap();
  const roots: Roots = new Map();
  const put = (key: string, sig: WritableSignal<any>): void => {
    keys.set(sig, key);
    addLens(roots, key, sig);
  };
  for (const [key, sig] of keyed) put(key, sig);
  const index: KeyIndex = {
    keys,
    roots,
    add(key, sig) {
      // The signal that had the key loses it: start over.
      if (keyed.has(key)) keyed.reverse = undefined;
      else put(key, sig);
    },
  };
  keyed.reverse = index;
  return index;
}

export function findSignalKey(sc: ScopeImpl, target: object): string | undefined {
  return keyIndex(sc)?.keys.get(target);
}

/** Returns `base` with the fields of an `op: 'fields'` patch applied. */
export function mergeFields(
  base: unknown,
  patch: Pick<StatePatch, 'fields' | 'deletes'>,
): Record<string, unknown> {
  const next: Record<string, unknown> = isPlainRecord(base) ? { ...base } : {};
  for (const f of patch.deletes ?? []) delete next[f];
  for (const f of Object.keys(patch.fields ?? {})) defineProp(next, f, patch.fields![f]);
  return next;
}

export function enqueueSetOrDelete(
  pending: Map<string, PendingOp>,
  key: string,
  value: unknown,
): void {
  if (value === undefined) {
    pending.set(key, { kind: 'delete' });
  } else {
    pending.set(key, { kind: 'set', value });
  }
}

/** Queues what a store write changed. False if that is nothing a peer can see. */
export function enqueueStoreDiff(
  pending: Map<string, PendingOp>,
  key: string,
  prevBase: unknown,
  readNext: () => unknown,
  kw?: StoreKeyWrite,
): boolean {
  /** Undefined for a deleted field, as JSON has no such value. */
  const changed: [string, unknown][] = [];
  const compare = (k: string, had: boolean, prev: unknown, next: unknown): void => {
    if (!Object.is(had ? prev : undefined, next)) changed.push([k, next]);
  };
  if (kw !== undefined) {
    if (typeof kw.k === 'string') compare(kw.k, kw.had, kw.prev, kw.next);
  } else {
    const next = readNext();
    if (!isPlainRecord(prevBase) || !isPlainRecord(next)) {
      enqueueSetOrDelete(pending, key, next);
      return true;
    }
    for (const k of Object.keys(next)) compare(k, Object.hasOwn(prevBase, k), prevBase[k], next[k]);
    for (const k of Object.keys(prevBase)) {
      if (!Object.hasOwn(next, k)) compare(k, true, prevBase[k], undefined);
    }
  }
  if (changed.length === 0) return false;

  let op = pending.get(key);
  if (op === undefined) {
    pending.set(key, (op = { kind: 'fields', fields: new Map(), deletes: new Set() }));
  } else if (op.kind !== 'fields') {
    // If a full set or delete was already queued in this batch, keep a full set with latest snapshot.
    pending.set(key, { kind: 'set', value: readNext() });
    return true;
  }
  for (const [k, v] of changed) {
    if (v === undefined) {
      op.fields.delete(k);
      op.deletes.add(k);
    } else {
      op.deletes.delete(k);
      op.fields.set(k, v);
    }
  }
  return true;
}

export function materializePendingPatches(
  pending: Map<string, PendingOp>,
  txId: string,
): StatePatch[] {
  const patches: StatePatch[] = [];
  for (const [key, entry] of pending) {
    if (entry.kind === 'set') {
      patches.push({ key, value: entry.value, origin: 'local', txId });
    } else if (entry.kind === 'delete') {
      patches.push({ key, op: 'delete', origin: 'local', txId });
    } else {
      const hasFields = entry.fields.size > 0;
      const hasDeletes = entry.deletes.size > 0;
      if (!hasFields && !hasDeletes) continue;
      let fieldsObj: Record<string, unknown> | undefined;
      if (hasFields) {
        fieldsObj = {};
        for (const fk of [...entry.fields.keys()].toSorted()) {
          defineProp(fieldsObj, fk, entry.fields.get(fk));
        }
      }
      const deletesArr = hasDeletes ? [...entry.deletes].toSorted() : undefined;
      patches.push({
        key,
        op: 'fields',
        ...(fieldsObj !== undefined ? { fields: fieldsObj } : {}),
        ...(deletesArr !== undefined ? { deletes: deletesArr } : {}),
        origin: 'local',
        txId,
      });
    }
  }
  return patches;
}

export function clearTombstone(sc: ScopeImpl, key: string): void {
  const ts = sc._tombstones;
  if (ts !== undefined && ts.delete(key) && ts.size === 0) {
    sc._tombstones = undefined;
    ts.stop?.();
  }
}

function dropHydrated(sc: ScopeImpl, key: string): void {
  const hyd = sc._hydrated;
  if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) sc._hydrated = undefined;
}

function committedVersion(target: unknown): number | undefined {
  if (target instanceof AtomNode) return getCommittedVersion(target);
  return isDraftStoreTarget(target) ? target._draftVersion('committed') : undefined;
}

/**
 * Hides `key` from snapshots until it is written again. Call after resetting its signal, in the
 * same batch. Writes are observed only while there are deleted keys.
 */
export function markTombstone(sc: ScopeImpl, key: string): void {
  dropHydrated(sc, key);
  let deleted = sc._tombstones;
  if (deleted === undefined) {
    const onWrite = (target: object, prev: unknown, next: unknown): void => {
      const index = keyIndex(sc);
      const written = index?.keys.get(target);
      if (written !== undefined) {
        // A write from before the deletion can be announced after it, at the end of a settle.
        const at = sc._tombstones?.get(written) as readonly unknown[] | undefined;
        if (at?.[0] !== target || at[1] !== committedVersion(target)) clearTombstone(sc, written);
      }
      for (const { key: k, sig } of index?.roots.get(target) ?? []) {
        if (!Object.is(sig._readFromRoot!(prev), sig._readFromRoot!(next))) clearTombstone(sc, k);
      }
    };
    deleted = sc._tombstones = new Map();
    deleted.stop = registerInstrumentation(sc, {
      onWrite,
      onStoreWrite: onWrite,
      needsSnapshot: (t) => keyIndex(sc)?.roots.has(t) === true,
    });
  }
  const sig = sc._keyed?.get(key);
  deleted.set(key, [sig, committedVersion(sig)]);
}

export function applyRemoteStatePatch(
  sc: ScopeImpl,
  patch: StatePatch,
  target: WritableSignal<any> | undefined,
  onDelete?: (key: string) => void,
): void {
  const key = patch.key;
  const op = patch.op ?? 'set';

  if (op === 'delete') {
    if (target instanceof AtomNode) {
      writeSignalBase(sc, target, undefined);
    }
    markTombstone(sc, key);
    onDelete?.(key);
    return;
  }

  clearTombstone(sc, key);

  if (op === 'fields') {
    if (target !== undefined) {
      dropHydrated(sc, key);
      if (isDraftStoreTarget(target) && typeof target._applyFields === 'function') {
        target._applyFields(patch.fields, patch.deletes);
      } else if (target instanceof AtomNode) {
        writeSignalBase(sc, target, mergeFields(getCommittedValue(target), patch));
      }
    } else {
      const hyd = (sc._hydrated ??= new Map());
      hyd.set(key, mergeFields(hyd.get(key), patch));
    }
    return;
  }

  // op === 'set'
  if (target !== undefined) {
    dropHydrated(sc, key);
    writeSignalBase(sc, target, patch.value);
  } else {
    (sc._hydrated ??= new Map()).set(key, patch.value);
  }
}

export interface LocalWrites {
  /** Signal bound to `key`, explicitly or by its scope key. */
  resolve(key: string): WritableSignal<any> | undefined;
  stop: Unsubscribe;
}

/** The whole committed value after a write that may have come without snapshots. */
function valueOf(target: object, next: unknown, kw: StoreKeyWrite | undefined): unknown {
  return next === undefined && kw !== undefined
    ? (target as DraftStoreTarget)._draftRead('committed')
    : next;
}

/** Queues committed local writes of explicit and keyed signals into `pending`. */
export function trackLocalWrites(
  sc: ScopeImpl,
  atoms: Record<string, WritableSignal<any>> | undefined,
  pending: Map<string, PendingOp>,
  isSynced: (key: string) => boolean,
  useFieldDeltas: () => boolean,
  isLocal: () => boolean,
  schedule: () => void,
): LocalWrites {
  const byKey = new Map<string, WritableSignal<any>>();
  const byTarget = new Map<object, string>();
  const byRoot: Roots = new Map();
  for (const [key, sig] of Object.entries(atoms ?? {})) {
    const dep = resolveDepNode(sig);
    if (dep && dep._scope !== sc) throw new Error('different scope');
    byKey.set(key, sig);
    if (sig instanceof AtomNode || isDraftStoreTarget(sig)) {
      byTarget.set(sig, key);
    } else addLens(byRoot, key, sig);
  }

  const enqueue = (key: string, value: unknown): void => {
    if (!isSynced(key)) return;
    if (value !== undefined) clearTombstone(sc, key);
    enqueueSetOrDelete(pending, key, value);
    schedule();
  };
  const enqueueDerived = (
    key: string,
    sig: LiftedWritableSignal<any>,
    prevBase: unknown,
    nextBase: unknown,
  ): void => {
    const value = sig._readFromRoot!(nextBase);
    if (!Object.is(sig._readFromRoot!(prevBase), value)) enqueue(key, value);
  };
  const onWrite = (
    target: object,
    prev: unknown,
    next: unknown,
    fields: boolean,
    kw?: StoreKeyWrite,
  ): void => {
    if (!isLocal()) return;
    const key = byTarget.get(target) ?? findSignalKey(sc, target);
    if (key !== undefined) {
      if (!fields) {
        enqueue(key, valueOf(target, next, kw));
      } else if (isSynced(key)) {
        clearTombstone(sc, key);
        const readNext = (): unknown => valueOf(target, next, kw);
        if (enqueueStoreDiff(pending, key, prev, readNext, kw)) schedule();
      }
    }
    for (const e of byRoot.get(target) ?? []) enqueueDerived(e.key, e.sig, prev, next);
    for (const e of keyIndex(sc)?.roots.get(target) ?? []) {
      if (!byKey.has(e.key)) enqueueDerived(e.key, e.sig, prev, next);
    }
  };
  return {
    resolve: (key) => byKey.get(key) ?? sc._keyed?.get(key),
    stop: registerInstrumentation(sc, {
      onWrite: (t, p, n) => onWrite(t, p, n, false),
      onStoreWrite: (t, p, n, kw) => onWrite(t, p, n, useFieldDeltas(), kw),
      // A whole value is a copy per write anyway, except within a settle.
      needsSnapshot: (t) =>
        (!useFieldDeltas() && sc._inst === getBaseInstrumentation(sc)) ||
        byRoot.has(t) ||
        keyIndex(sc)?.roots.has(t) === true,
    }),
  };
}
