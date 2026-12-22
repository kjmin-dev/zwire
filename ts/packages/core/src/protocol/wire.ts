import { defineProp } from '../core/internal.ts';

/** A value that is not an object as JSON has to see it. */
function scalar(v: unknown): unknown {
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
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value) as unknown;
  return proto === Object.prototype || proto === null;
}

export function encode(value: unknown): string {
  return JSON.stringify(value, (_key, v: unknown) => scalar(v));
}

/** `value` as JSON.stringify() has to see it, copying only what differs from that. */
function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) {
    let copy: unknown[] | undefined;
    for (let i = 0; i < value.length; i++) {
      const next = canonicalize(value[i]);
      if (next !== value[i]) (copy ??= value.slice())[i] = next;
    }
    return copy ?? value;
  }
  if (!isPlainObject(value)) return scalar(value);
  let same = isPlainRecord(value);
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
