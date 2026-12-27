import {
  WIRE_PROTOCOL_VERSION,
  checkFields,
  parseWireSeqValue,
  readNonEmptyString,
  readOptionalBoolean,
  readOptionalString,
  readOptionalWireSeq,
  type WireErrorCode,
  type WireSeq,
} from './frame.ts';
import type { HydratedState } from './ssr.ts';
import { encodeCanonical, isPlainObject } from './wire.ts';

/** What an authority has answered to a transaction. */
export interface WireDecision {
  readonly txId: string;
  /** LSN of the commit, unless the transaction changed nothing or was refused. */
  readonly seq?: WireSeq;
  /** Why it was refused. */
  readonly code?: WireErrorCode;
  readonly reason?: string;
  readonly retryable?: boolean;
}

/** What an authority needs to take over from another one, for example after a restart. */
export interface WireCheckpoint {
  readonly logId: string;
  /** Head of the log. */
  readonly seq: WireSeq;
  /** Committed values of all keys, whether or not they are shared. */
  readonly state: HydratedState;
  /** Keys that were deleted and not written since. */
  readonly deleted: readonly string[];
  /** Committed rows as they go on the wire. */
  readonly collections: Readonly<Record<string, readonly unknown[]>>;
  /** The latest ones for clients that send transactions again, oldest first. */
  readonly decisions: readonly WireDecision[];
}

/** Encodes a checkpoint as canonical JSON, which `zwire-protocol` reads as well. */
export function encodeCheckpoint(checkpoint: WireCheckpoint): string {
  return encodeCanonical({ ...checkpoint, v: WIRE_PROTOCOL_VERSION });
}

function readList(raw: Record<string, unknown>, field: string): readonly unknown[] {
  const list = Object.hasOwn(raw, field) ? raw[field] : undefined;
  if (!Array.isArray(list)) throw new TypeError(`Expected an array for '${field}'`);
  return list;
}

function readObject(raw: Record<string, unknown>, field: string): Record<string, unknown> {
  const object = Object.hasOwn(raw, field) ? raw[field] : undefined;
  if (!isPlainObject(object)) throw new TypeError(`Expected an object for '${field}'`);
  return object;
}

function readDecision(raw: unknown): WireDecision {
  if (!isPlainObject(raw)) throw new TypeError("Expected objects in 'decisions'");
  const txId = readNonEmptyString(raw, 'txId');
  const seq = readOptionalWireSeq(raw, 'seq');
  if (!Object.hasOwn(raw, 'code')) {
    checkFields(raw, { txId, seq });
    return { txId, ...(seq !== undefined && { seq }) };
  }
  const code = readNonEmptyString(raw, 'code');
  const reason = readOptionalString(raw, 'reason');
  const retryable = readOptionalBoolean(raw, 'retryable');
  checkFields(raw, { txId, code, reason, retryable });
  return {
    txId,
    code,
    ...(reason !== undefined && { reason }),
    ...(retryable !== undefined && { retryable }),
  };
}

/** Reads the JSON of `encodeCheckpoint()`. Throws if it is anything else. */
export function decodeCheckpoint(json: string): WireCheckpoint {
  const raw: unknown = JSON.parse(json);
  if (!isPlainObject(raw) || raw.v !== WIRE_PROTOCOL_VERSION) {
    throw new TypeError('Expected a v5 checkpoint');
  }
  const collections = readObject(raw, 'collections');
  const checkpoint = {
    logId: readNonEmptyString(raw, 'logId'),
    seq: parseWireSeqValue(raw.seq, 'seq'),
    state: readObject(raw, 'state'),
    deleted: readList(raw, 'deleted').map((key) => {
      if (typeof key !== 'string') throw new TypeError("Expected strings in 'deleted'");
      return key;
    }),
    collections: Object.fromEntries(
      Object.keys(collections).map((name) => [name, readList(collections, name)]),
    ),
    decisions: readList(raw, 'decisions').map(readDecision),
  };
  checkFields(raw, { ...checkpoint, v: raw.v });
  return checkpoint;
}
