import type { CollectionPatch } from './collections.ts';
import { WIRE_PROTOCOL_VERSION, type PatchFrame, type WireSeq } from './frame.ts';
import type { StatePatch } from './index.ts';

const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
export const MAX_U64_BIGINT = 18446744073709551615n;

export function toSeqBigInt(seq: WireSeq): bigint {
  if (typeof seq === 'bigint') {
    if (seq < 0n || seq > MAX_U64_BIGINT) {
      throw new RangeError(`WireSeq out of u64 range: ${seq}`);
    }
    return seq;
  }
  if (!Number.isSafeInteger(seq) || seq < 0) {
    throw new RangeError(`WireSeq must be a non-negative safe integer or u64 bigint: ${seq}`);
  }
  return BigInt(seq);
}

export function toWireSeq(seq: bigint): WireSeq {
  return seq <= MAX_SAFE_BIGINT ? Number(seq) : seq;
}

/** Tells a `sessionId` that names a log from the label older peers give to a connection. */
export const LOG_PREFIX = 'log:';
export const isLogId = (id?: string): boolean => !!id?.startsWith(LOG_PREFIX);

export type ReplaySinceResult =
  | { readonly kind: 'patches'; readonly frames: readonly PatchFrame[] }
  | { readonly kind: 'expired'; readonly headSeq: WireSeq };

export class ReplayLog {
  readonly maxEntries: number;
  private _headSeq: bigint;
  /** Ring of the latest frames, which are numbered without gaps up to the head. */
  private readonly _ring: PatchFrame[];
  /** Slot of the next frame. */
  private _next: number;

  constructor(maxEntries = 256, initialSeq: WireSeq = 0) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) {
      throw new RangeError('ReplayLog maxEntries must be a positive safe integer');
    }
    this.maxEntries = maxEntries;
    this._headSeq = toSeqBigInt(initialSeq);
    this._ring = [];
    this._next = 0;
  }

  get headSeq(): WireSeq {
    return toWireSeq(this._headSeq);
  }

  get oldestSeq(): WireSeq | undefined {
    const { length } = this._ring;
    return length > 0 ? toWireSeq(this._headSeq - BigInt(length - 1)) : undefined;
  }

  get size(): number {
    return this._ring.length;
  }

  append(
    txId: string,
    patches: readonly StatePatch[],
    collections?: readonly CollectionPatch[],
  ): PatchFrame {
    return this._add(
      txId,
      patches.map((p) => ({ ...p })),
      collections?.map((c) => ({ ...c })),
    );
  }

  /** `append()` that keeps the given arrays. */
  _add(
    txId: string,
    patches: readonly StatePatch[],
    collections?: readonly CollectionPatch[],
  ): PatchFrame {
    this._headSeq += 1n;
    const frame: PatchFrame = {
      v: WIRE_PROTOCOL_VERSION,
      type: 'patch',
      seq: toWireSeq(this._headSeq),
      txId,
      ...(patches.length > 0 ? { patches } : {}),
      ...(collections && collections.length > 0 ? { collections } : {}),
    };
    this._ring[this._next] = frame;
    this._next = (this._next + 1) % this.maxEntries;
    return frame;
  }

  since(afterSeq: WireSeq): ReplaySinceResult {
    const missed = this._headSeq - toSeqBigInt(afterSeq);
    const { length } = this._ring;
    // Ahead of the head means the receiver followed another log.
    if (missed < 0n || missed > BigInt(length)) return { kind: 'expired', headSeq: this.headSeq };
    const from = this._next - Number(missed);
    const frames =
      from < 0
        ? this._ring.slice(from).concat(this._ring.slice(0, this._next))
        : this._ring.slice(from, this._next);
    return { kind: 'patches', frames };
  }
}
