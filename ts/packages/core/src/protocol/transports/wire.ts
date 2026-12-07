import type { StatePatch } from '../index.ts';

export type PatchListener = (patches: readonly StatePatch[]) => void;
export type ErrorReporter = (error: unknown) => void;

export function report(onError: ErrorReporter | undefined, error: unknown): void {
  if (onError) onError(error);
  else console.error(error);
}

export function decodePatches(input: unknown): StatePatch[] {
  if (!Array.isArray(input)) throw new TypeError('Expected a StatePatch array');
  for (const value of input as unknown[]) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      throw new TypeError('Invalid StatePatch');
    }
    const rec = value as Record<string, unknown>;
    if (
      !Object.hasOwn(rec, 'key') ||
      typeof rec.key !== 'string' ||
      !rec.key ||
      !Object.hasOwn(rec, 'txId') ||
      typeof rec.txId !== 'string' ||
      !rec.txId ||
      !Object.hasOwn(rec, 'origin') ||
      (rec.origin !== 'local' && rec.origin !== 'remote')
    ) {
      throw new TypeError('Invalid StatePatch');
    }
    const hasOp = Object.hasOwn(rec, 'op');
    const op = hasOp ? rec.op : 'set';
    const keyCount = Object.keys(rec).length;
    if (op === 'set') {
      if (keyCount !== (hasOp ? 5 : 4) || !Object.hasOwn(rec, 'value')) {
        throw new TypeError('Invalid StatePatch');
      }
    } else if (op === 'delete') {
      if (keyCount !== 4) {
        throw new TypeError('Invalid StatePatch');
      }
    } else if (op === 'fields') {
      const hasFields = Object.hasOwn(rec, 'fields');
      const hasDeletes = Object.hasOwn(rec, 'deletes');
      if (!hasFields && !hasDeletes) throw new TypeError('Invalid StatePatch');
      const expectedKeys = 4 + (hasFields ? 1 : 0) + (hasDeletes ? 1 : 0);
      if (keyCount !== expectedKeys) throw new TypeError('Invalid StatePatch');
      let nonEmpty = false;
      if (hasFields) {
        if (rec.fields === null || typeof rec.fields !== 'object' || Array.isArray(rec.fields)) {
          throw new TypeError('Invalid StatePatch');
        }
        if (Object.keys(rec.fields).length > 0) nonEmpty = true;
      }
      if (hasDeletes) {
        if (
          !Array.isArray(rec.deletes) ||
          rec.deletes.length === 0 ||
          !rec.deletes.every((d) => typeof d === 'string' && d.length > 0)
        ) {
          throw new TypeError('Invalid StatePatch');
        }
        nonEmpty = true;
      }
      if (!nonEmpty) throw new TypeError('Invalid StatePatch');
    } else {
      throw new TypeError('Invalid StatePatch');
    }
  }
  return input as StatePatch[];
}

export { encode } from '../wire.ts';
