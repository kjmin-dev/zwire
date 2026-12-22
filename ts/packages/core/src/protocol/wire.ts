import { defineProp } from '../core/internal.ts';

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value) as unknown;
  return proto === Object.prototype || proto === null;
}

export function encode(value: unknown): string {
  return JSON.stringify(value, (_key, v: unknown) => {
    if (typeof v === 'bigint') {
      const num = Number(v);
      return Number.isSafeInteger(num) ? num : String(v);
    }
    if (
      (typeof v === 'number' && !Number.isFinite(v)) ||
      typeof v === 'undefined' ||
      typeof v === 'symbol' ||
      typeof v === 'function'
    ) {
      throw new TypeError('Expected a JSON wire value');
    }
    return v;
  });
}

/** Encodes with sorted keys, so that equal values give equal text. */
export function encodeCanonical(value: unknown): string {
  /** Whether JSON.stringify() needs no help from `encode()`. */
  let native = true;
  // Copies only what is not canonical. An own toJSON() applies to the copy, any other one is lost.
  const visit = (v: unknown): unknown => {
    if (v === null || typeof v === 'string' || typeof v === 'boolean') return v;
    if (typeof v !== 'object') {
      if (!Number.isFinite(v)) native = false;
      return v;
    }
    let same = !('toJSON' in v);
    if (!same) native = false;
    if (Array.isArray(v)) {
      let copy = same ? undefined : v.slice();
      for (let i = 0; i < v.length; i++) {
        const next = visit(v[i]);
        if (next !== v[i]) (copy ??= v.slice())[i] = next;
      }
      return copy ?? v;
    }
    const source = v as Record<string, unknown>;
    const keys = Object.keys(source);
    if (same) same = isPlainRecord(v);
    for (let i = 1; same && i < keys.length; i++) same = keys[i - 1]! < keys[i]!;
    if (!same) keys.sort();
    const items: unknown[] = [];
    for (const k of keys) {
      const item = source[k];
      const next = item === undefined ? item : visit(item);
      if (item === undefined || next !== item) same = false;
      items.push(next);
    }
    if (same) return v;
    const out: Record<string, unknown> = {};
    for (let i = 0; i < keys.length; i++) {
      if (items[i] !== undefined) defineProp(out, keys[i]!, items[i]);
    }
    return out;
  };
  const canonical = visit(value);
  return native ? JSON.stringify(canonical) : encode(canonical);
}
