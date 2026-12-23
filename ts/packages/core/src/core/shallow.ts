const hasOwn = (o: object, k: PropertyKey): boolean => Object.hasOwn(o, k);

interface EqualsProtocol {
  equals(other: unknown): unknown;
}

function isEnumerable(obj: object, key: PropertyKey): boolean {
  return Object.prototype.propertyIsEnumerable.call(obj, key);
}

/**
 * Zero-allocation shallow equality helper for primitives, Dates, RegExps, Maps, Sets,
 * custom `.equals()` value objects, arrays, and plain objects (including enumerable symbol keys).
 */
export function shallowEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (typeof a !== 'object' || a === null || typeof b !== 'object' || b === null) {
    return false;
  }

  if (
    typeof (a as Partial<EqualsProtocol>).equals === 'function' &&
    typeof (b as Partial<EqualsProtocol>).equals === 'function'
  ) {
    return Boolean((a as EqualsProtocol).equals(b));
  }

  if (Object.getPrototypeOf(a) !== Object.getPrototypeOf(b)) {
    return false;
  }

  if (a instanceof Date) {
    return b instanceof Date && Object.is(a.getTime(), b.getTime());
  }
  if (a instanceof RegExp) {
    return b instanceof RegExp && a.source === b.source && a.flags === b.flags;
  }
  if (a instanceof Map) {
    if (!(b instanceof Map) || a.size !== b.size) return false;
    for (const [k, v] of a) {
      if (!b.has(k) || !Object.is(v, b.get(k))) return false;
    }
    return true;
  }
  if (a instanceof Set) {
    if (!(b instanceof Set) || a.size !== b.size) return false;
    for (const v of a) {
      if (!b.has(v)) return false;
    }
    return true;
  }

  if (Array.isArray(a)) {
    if (!Array.isArray(b) || a.length !== b.length) return false;
  }

  let countA = 0;
  for (const k in a) {
    if (!hasOwn(a, k)) continue;
    countA++;
    if (
      !isEnumerable(b, k) ||
      !Object.is((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k])
    ) {
      return false;
    }
  }
  let countB = 0;
  for (const k in b) {
    if (hasOwn(b, k)) countB++;
  }
  if (countA !== countB) return false;

  const symsA = Object.getOwnPropertySymbols(a);
  const symsB = Object.getOwnPropertySymbols(b);
  if (symsA.length !== 0 || symsB.length !== 0) {
    let enumA = 0;
    for (let i = 0; i < symsA.length; i++) {
      const sym = symsA[i]!;
      if (!isEnumerable(a, sym)) continue;
      enumA++;
      if (
        !isEnumerable(b, sym) ||
        !Object.is((a as Record<symbol, unknown>)[sym], (b as Record<symbol, unknown>)[sym])
      ) {
        return false;
      }
    }
    let enumB = 0;
    for (let i = 0; i < symsB.length; i++) {
      if (isEnumerable(b, symsB[i]!)) enumB++;
    }
    if (enumA !== enumB) return false;
  }

  return true;
}
