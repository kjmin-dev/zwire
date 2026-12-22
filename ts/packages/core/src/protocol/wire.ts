import { defineProp } from '../core/internal.ts';

const invalid = (): TypeError => new TypeError('Expected a JSON wire value');

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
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
      throw invalid();
    }
    return v;
  });
}

/** `value` as JSON.stringify() has to see it, copying only what differs from that. */
function canonicalize(value: unknown): unknown {
  if (typeof value === 'string' || typeof value === 'boolean' || value === null) return value;
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'bigint') {
    const num = Number(value);
    return Number.isSafeInteger(num) ? num : String(value);
  }
  if (Array.isArray(value)) {
    let copy: unknown[] | undefined;
    for (let i = 0; i < value.length; i++) {
      const next = canonicalize(value[i]);
      if (next !== value[i]) (copy ??= value.slice())[i] = next;
    }
    return copy ?? value;
  }
  if (!isPlainObject(value)) throw invalid();
  const proto: unknown = Object.getPrototypeOf(value);
  let same = proto === Object.prototype || proto === null;
  const keys = Object.keys(value);
  for (let i = 1; same && i < keys.length; i++) same = keys[i - 1]! < keys[i]!;
  if (!same) keys.sort();
  const items: unknown[] = [];
  for (const k of keys) {
    const v = value[k];
    const next = v === undefined ? v : canonicalize(v);
    if (v === undefined || next !== v) same = false;
    items.push(next);
  }
  if (same) return value;
  const out: Record<string, unknown> = {};
  for (let i = 0; i < keys.length; i++) {
    if (items[i] !== undefined) defineProp(out, keys[i]!, items[i]);
  }
  return out;
}

/** Encodes with sorted keys, so that equal values give equal text. */
export function encodeCanonical(value: unknown): string {
  return JSON.stringify(canonicalize(value));
}
