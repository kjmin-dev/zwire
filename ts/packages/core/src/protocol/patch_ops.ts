import {
  AtomNode,
  ScopeImpl,
  defineProp,
  getCommittedValue,
  isDraftStoreTarget,
  writeSignalBase,
} from '../core/internal.ts';
import type { WritableSignal } from '../core/types.ts';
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

function clearTombstone(sc: ScopeImpl, key: string): void {
  const ts = sc._tombstones;
  if (ts !== undefined && ts.delete(key) && ts.size === 0) {
    sc._tombstones = undefined;
  }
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
    const hyd = sc._hydrated;
    if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) {
      sc._hydrated = undefined;
    }
    (sc._tombstones ??= new Set()).add(key);
    if (target instanceof AtomNode) {
      writeSignalBase(sc, target, undefined);
    }
    onDelete?.(key);
    return;
  }

  clearTombstone(sc, key);

  if (op === 'fields') {
    if (target !== undefined) {
      const hyd = sc._hydrated;
      if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) {
        sc._hydrated = undefined;
      }
      if (isDraftStoreTarget(target) && typeof target._applyFields === 'function') {
        target._applyFields(patch.fields, patch.deletes);
      } else if (target instanceof AtomNode) {
        const cur = getCommittedValue(target);
        const nextObj: Record<string, unknown> = isPlainRecord(cur) ? { ...cur } : {};
        if (patch.deletes !== undefined) {
          for (let i = 0; i < patch.deletes.length; i++) {
            delete nextObj[patch.deletes[i]!];
          }
        }
        if (patch.fields !== undefined) {
          const fkeys = Object.keys(patch.fields);
          for (let i = 0; i < fkeys.length; i++) {
            const fk = fkeys[i]!;
            defineProp(nextObj, fk, patch.fields[fk]);
          }
        }
        writeSignalBase(sc, target, nextObj);
      }
    } else {
      const hyd = (sc._hydrated ??= new Map());
      const existing = hyd.get(key);
      const nextObj: Record<string, unknown> = isPlainRecord(existing) ? { ...existing } : {};
      if (patch.deletes !== undefined) {
        for (let i = 0; i < patch.deletes.length; i++) {
          delete nextObj[patch.deletes[i]!];
        }
      }
      if (patch.fields !== undefined) {
        const fkeys = Object.keys(patch.fields);
        for (let i = 0; i < fkeys.length; i++) {
          const fk = fkeys[i]!;
          defineProp(nextObj, fk, patch.fields[fk]);
        }
      }
      hyd.set(key, nextObj);
    }
    return;
  }

  // op === 'set'
  if (target !== undefined) {
    const hyd = sc._hydrated;
    if (hyd !== undefined && hyd.delete(key) && hyd.size === 0) {
      sc._hydrated = undefined;
    }
    writeSignalBase(sc, target, patch.value);
  } else {
    (sc._hydrated ??= new Map()).set(key, patch.value);
  }
}
