import { registerInstrumentation } from '../core/instrumentation.ts';
import {
  AtomNode,
  ScopeImpl,
  defineProp,
  getCommittedValue,
  isDraftStoreTarget,
  isLiftedSignal,
  resolveDepNode,
  writeSignalBase,
  type LiftedWritableSignal,
} from '../core/internal.ts';
import type { Unsubscribe, WritableSignal } from '../core/types.ts';
import type { StatePatch } from './index.ts';

export type PendingOp =
  | { readonly kind: 'set'; readonly value: unknown }
  | { readonly kind: 'delete' }
  | {
      readonly kind: 'fields';
      readonly fields: Map<string, unknown>;
      readonly deletes: Set<string>;
    };

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value) as unknown;
  return proto === Object.prototype || proto === null;
}

export function findSignalKey(sc: ScopeImpl, target: object): string | undefined {
  const keyed = sc._keyed;
  if (!keyed) return undefined;
  let reverse = keyed.reverse;
  if (!reverse) {
    reverse = keyed.reverse = new WeakMap();
    for (const [key, signal] of keyed) reverse.set(signal, key);
  }
  return reverse.get(target);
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

export function enqueueStoreDiff(
  pending: Map<string, PendingOp>,
  key: string,
  prevBase: unknown,
  nextBase: unknown,
): boolean {
  if (!isPlainRecord(prevBase) || !isPlainRecord(nextBase)) {
    enqueueSetOrDelete(pending, key, nextBase);
    return true;
  }

  const prevKeys = Object.keys(prevBase);
  const nextKeys = Object.keys(nextBase);
  const changed = new Map<string, unknown>();
  const deleted = new Set<string>();

  for (let i = 0; i < nextKeys.length; i++) {
    const k = nextKeys[i]!;
    const nv = nextBase[k];
    if (nv === undefined) {
      if (Object.hasOwn(prevBase, k)) deleted.add(k);
    } else if (!Object.hasOwn(prevBase, k) || !Object.is(prevBase[k], nv)) {
      changed.set(k, nv);
    }
  }
  for (let i = 0; i < prevKeys.length; i++) {
    const k = prevKeys[i]!;
    if (!Object.hasOwn(nextBase, k)) deleted.add(k);
  }
  if (changed.size === 0 && deleted.size === 0) return false;

  const existing = pending.get(key);
  if (existing === undefined) {
    pending.set(key, { kind: 'fields', fields: changed, deletes: deleted });
    return true;
  }
  if (existing.kind === 'fields') {
    for (const [fk, fv] of changed) {
      existing.deletes.delete(fk);
      existing.fields.set(fk, fv);
    }
    for (const dk of deleted) {
      existing.fields.delete(dk);
      existing.deletes.add(dk);
    }
    return true;
  }
  // If a full set or delete was already queued in this batch, keep a full set with latest snapshot.
  pending.set(key, { kind: 'set', value: nextBase });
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
  }
}

function dropHydrated(sc: ScopeImpl, key: string): void {
  const hyd = sc._hydrated;
  if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) sc._hydrated = undefined;
}

export function markTombstone(sc: ScopeImpl, key: string): void {
  dropHydrated(sc, key);
  (sc._tombstones ??= new Set()).add(key);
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
    markTombstone(sc, key);
    if (target instanceof AtomNode) {
      writeSignalBase(sc, target, undefined);
    }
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
  const byRoot = new Map<object, { key: string; sig: LiftedWritableSignal<any> }[]>();
  for (const [key, sig] of Object.entries(atoms ?? {})) {
    const dep = resolveDepNode(sig);
    if (dep && dep._scope !== sc) throw new Error('different scope');
    byKey.set(key, sig);
    if (sig instanceof AtomNode || isDraftStoreTarget(sig)) {
      byTarget.set(sig, key);
    } else if (isLiftedSignal(sig)) {
      const root = sig._rootSignal();
      const list = byRoot.get(root);
      if (list) list.push({ key, sig });
      else byRoot.set(root, [{ key, sig }]);
    }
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
  const onWrite = (target: object, prev: unknown, next: unknown, fields: boolean): void => {
    if (!isLocal()) return;
    const key = byTarget.get(target) ?? findSignalKey(sc, target);
    if (key !== undefined) {
      if (!fields) {
        enqueue(key, next);
      } else if (isSynced(key)) {
        clearTombstone(sc, key);
        if (enqueueStoreDiff(pending, key, prev, next)) schedule();
      }
    }
    const derived = byRoot.get(target);
    if (derived) for (const e of derived) enqueueDerived(e.key, e.sig, prev, next);
    if (!sc._keyed) return;
    for (const [k, sig] of sc._keyed) {
      if (sig instanceof AtomNode || isDraftStoreTarget(sig) || byKey.has(k)) continue;
      if (isLiftedSignal(sig) && sig._rootSignal() === target) enqueueDerived(k, sig, prev, next);
    }
  };
  return {
    resolve: (key) => byKey.get(key) ?? sc._keyed?.get(key),
    stop: registerInstrumentation(sc, {
      onWrite: (t, p, n) => onWrite(t, p, n, false),
      onStoreWrite: (t, p, n) => onWrite(t, p, n, useFieldDeltas()),
    }),
  };
}
