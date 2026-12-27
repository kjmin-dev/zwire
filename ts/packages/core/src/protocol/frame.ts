import type { HydratedState } from './ssr.ts';
import type { StatePatch } from './index.ts';
import { decodeCollectionPatches, type CollectionPatch } from './collections.ts';
import { decodePatches } from './transports/wire.ts';
import { encodeCanonical, isPlainObject } from './wire.ts';

export const WIRE_PROTOCOL_VERSION = 5 as const;

export type WireCapability =
  | 'ack'
  | 'collections'
  | 'fields'
  | 'heartbeat'
  | 'resume'
  | 'tombstone'
  | (string & {});

export type WireErrorCode =
  | 'UNSUPPORTED_VERSION'
  | 'INVALID_FRAME'
  | 'RESUME_EXPIRED'
  | 'SEQ_GAP'
  | 'UNAUTHORIZED'
  | 'CONFLICT'
  | 'RATE_LIMITED'
  | 'INTERNAL'
  | (string & {});

export type WireSeq = number | bigint;

export interface HelloFrame {
  readonly v: 5;
  readonly type: 'hello';
  readonly peerId: string;
  readonly capabilities: readonly WireCapability[];
  readonly afterSeq?: WireSeq;
  readonly sessionId?: string;
}

export interface WelcomeFrame {
  readonly v: 5;
  readonly type: 'welcome';
  readonly peerId: string;
  readonly capabilities: readonly WireCapability[];
  readonly seq: WireSeq;
  readonly sessionId?: string;
  readonly heartbeatMs?: WireSeq;
  readonly resumed?: boolean;
}

export interface PatchFrame {
  readonly v: 5;
  readonly type: 'patch';
  readonly txId: string;
  readonly seq?: WireSeq;
  readonly patches?: readonly StatePatch[];
  readonly collections?: readonly CollectionPatch[];
  readonly requiresAck?: boolean;
}

export interface SnapshotFrame {
  readonly v: 5;
  readonly type: 'snapshot';
  readonly seq: WireSeq;
  readonly state: HydratedState;
  readonly collections?: Record<string, readonly unknown[]>;
}

export interface ResumeFrame {
  readonly v: 5;
  readonly type: 'resume';
  readonly afterSeq: WireSeq;
  readonly sessionId?: string;
}

export interface AckFrame {
  readonly v: 5;
  readonly type: 'ack';
  readonly txId: string;
  readonly seq?: WireSeq;
  readonly patches?: readonly StatePatch[];
  readonly collections?: readonly CollectionPatch[];
}

export interface NackFrame {
  readonly v: 5;
  readonly type: 'nack';
  readonly txId: string;
  readonly code: WireErrorCode;
  readonly reason?: string;
  readonly seq?: WireSeq;
  readonly retryable?: boolean;
  readonly patches?: readonly StatePatch[];
  readonly collections?: readonly CollectionPatch[];
}

export interface PingFrame {
  readonly v: 5;
  readonly type: 'ping';
  readonly ts?: WireSeq;
  readonly seq?: WireSeq;
}

export interface PongFrame {
  readonly v: 5;
  readonly type: 'pong';
  readonly ts?: WireSeq;
  readonly seq?: WireSeq;
}

export interface ErrorFrame {
  readonly v: 5;
  readonly type: 'error';
  readonly code: WireErrorCode;
  readonly message: string;
  readonly recoverable: boolean;
  readonly txId?: string;
  readonly seq?: WireSeq;
  readonly details?: unknown;
}

export type WireFrame =
  | HelloFrame
  | WelcomeFrame
  | PatchFrame
  | SnapshotFrame
  | ResumeFrame
  | AckFrame
  | NackFrame
  | PingFrame
  | PongFrame
  | ErrorFrame;

export type WireMessage =
  | { readonly version: 4; readonly patches: StatePatch[] }
  | { readonly version: 5; readonly frame: WireFrame };

export class WireNackError extends Error {
  declare readonly code: WireErrorCode;
  declare readonly txId: string;
  declare readonly reason: string | undefined;
  declare readonly retryable: boolean | undefined;

  constructor(frame: NackFrame) {
    super(
      frame.reason
        ? `Wire NACK (${frame.code}) for tx '${frame.txId}': ${frame.reason}`
        : `Wire NACK (${frame.code}) for tx '${frame.txId}'`,
    );
    this.name = 'WireNackError';
    this.code = frame.code;
    this.txId = frame.txId;
    this.reason = frame.reason;
    this.retryable = frame.retryable;
  }
}

const MAX_U64: bigint = (1n << 64n) - 1n;
const MAX_SAFE_BIGINT: bigint = BigInt(Number.MAX_SAFE_INTEGER);

/** A frame of the defined entries of `body`. */
export function frameOf(body: Record<string, unknown>): WireFrame {
  const out: Record<string, unknown> = {};
  for (const k in body) if (body[k] !== undefined) out[k] = body[k];
  return out as unknown as WireFrame;
}

/** `frame` names every field that `raw` may have. */
export function checkFields(raw: Record<string, unknown>, frame: Record<string, unknown>): void {
  for (const k of Object.keys(raw)) {
    if (!Object.hasOwn(frame, k)) throw new TypeError(`Unexpected field '${k}'`);
  }
}

function finish(raw: Record<string, unknown>, frame: Record<string, unknown>): WireFrame {
  checkFields(raw, frame);
  return frameOf(frame);
}

export function readNonEmptyString(obj: Record<string, unknown>, field: string): string {
  if (!Object.hasOwn(obj, field)) throw new TypeError(`Missing required field '${field}'`);
  const val = obj[field];
  if (typeof val !== 'string' || val.length === 0) {
    throw new TypeError(`Expected non-empty string for '${field}'`);
  }
  return val;
}

function readOptionalNonEmptyString(
  obj: Record<string, unknown>,
  field: string,
): string | undefined {
  if (!Object.hasOwn(obj, field) || obj[field] === undefined) return undefined;
  const val = obj[field];
  if (typeof val !== 'string' || val.length === 0) {
    throw new TypeError(`Expected non-empty string for '${field}'`);
  }
  return val;
}

export function readOptionalString(
  obj: Record<string, unknown>,
  field: string,
): string | undefined {
  if (!Object.hasOwn(obj, field) || obj[field] === undefined) return undefined;
  const val = obj[field];
  if (typeof val !== 'string') {
    throw new TypeError(`Expected string for '${field}'`);
  }
  return val;
}

export function readOptionalBoolean(
  obj: Record<string, unknown>,
  field: string,
): boolean | undefined {
  if (!Object.hasOwn(obj, field) || obj[field] === undefined) return undefined;
  const val = obj[field];
  if (typeof val !== 'boolean') {
    throw new TypeError(`Expected boolean for '${field}'`);
  }
  return val;
}

export function parseWireSeqValue(val: unknown, field: string): WireSeq {
  if (typeof val === 'number') {
    if (!Number.isSafeInteger(val) || val < 0) {
      throw new TypeError(`Expected non-negative safe integer for '${field}'`);
    }
    return val;
  }
  if (typeof val === 'bigint') {
    if (val < 0n || val > MAX_U64) {
      throw new TypeError(`Expected u64 integer for '${field}'`);
    }
    return val <= MAX_SAFE_BIGINT ? Number(val) : val;
  }
  if (typeof val === 'string' && /^[0-9]+$/.test(val)) {
    const big = BigInt(val);
    if (big > MAX_U64) {
      throw new TypeError(`u64 overflow for '${field}'`);
    }
    return big <= MAX_SAFE_BIGINT ? Number(big) : big;
  }
  throw new TypeError(`Expected u64 sequence value for '${field}'`);
}

function readWireSeq(obj: Record<string, unknown>, field: string): WireSeq {
  if (!Object.hasOwn(obj, field)) throw new TypeError(`Missing required field '${field}'`);
  return parseWireSeqValue(obj[field], field);
}

export function readOptionalWireSeq(
  obj: Record<string, unknown>,
  field: string,
): WireSeq | undefined {
  if (!Object.hasOwn(obj, field) || obj[field] === undefined) return undefined;
  return parseWireSeqValue(obj[field], field);
}

function readPatches(obj: Record<string, unknown>): StatePatch[] | undefined {
  return Object.hasOwn(obj, 'patches') && obj.patches !== undefined
    ? decodePatches(obj.patches)
    : undefined;
}

function readCollections(obj: Record<string, unknown>): CollectionPatch[] | undefined {
  return Object.hasOwn(obj, 'collections') && obj.collections !== undefined
    ? decodeCollectionPatches(obj.collections)
    : undefined;
}

function readCapabilities(obj: Record<string, unknown>): WireCapability[] {
  if (!Object.hasOwn(obj, 'capabilities') || !Array.isArray(obj.capabilities)) {
    throw new TypeError("Expected string array for 'capabilities'");
  }
  const out: WireCapability[] = [];
  for (const cap of obj.capabilities as unknown[]) {
    if (typeof cap !== 'string' || cap.length === 0) {
      throw new TypeError("Expected non-empty capability string in 'capabilities'");
    }
    out.push(cap);
  }
  return out;
}

export function negotiateCapabilities(
  local: readonly WireCapability[],
  remote: readonly WireCapability[],
): WireCapability[] {
  const remoteSet = new Set<string>(remote);
  const common = new Set<WireCapability>();
  for (let i = 0; i < local.length; i++) {
    const cap = local[i]!;
    if (remoteSet.has(cap)) common.add(cap);
  }
  return [...common].toSorted();
}

export function decodeFrame(input: unknown): WireFrame {
  const raw: unknown = typeof input === 'string' ? JSON.parse(input) : input;
  if (!isPlainObject(raw)) {
    throw new TypeError('Expected a WireFrame JSON object');
  }
  if (!Object.hasOwn(raw, 'v') || raw.v !== WIRE_PROTOCOL_VERSION) {
    throw new TypeError(`Unsupported wire protocol version: ${String(raw.v)}`);
  }
  const type = readNonEmptyString(raw, 'type');

  switch (type) {
    case 'hello': {
      return finish(raw, {
        v: 5,
        type: 'hello',
        peerId: readNonEmptyString(raw, 'peerId'),
        capabilities: readCapabilities(raw),
        afterSeq: readOptionalWireSeq(raw, 'afterSeq'),
        sessionId: readOptionalNonEmptyString(raw, 'sessionId'),
      });
    }
    case 'welcome': {
      const sessionId = readOptionalNonEmptyString(raw, 'sessionId');
      const heartbeatMs = readOptionalWireSeq(raw, 'heartbeatMs');
      const resumed = readOptionalBoolean(raw, 'resumed');
      return finish(raw, {
        v: 5,
        type: 'welcome',
        peerId: readNonEmptyString(raw, 'peerId'),
        capabilities: readCapabilities(raw),
        seq: readWireSeq(raw, 'seq'),
        sessionId,
        heartbeatMs,
        resumed,
      });
    }
    case 'patch': {
      const patches = readPatches(raw);
      const collections = readCollections(raw);
      if (!patches && !collections) {
        throw new TypeError("PatchFrame requires 'patches' or 'collections'");
      }
      const seq = readOptionalWireSeq(raw, 'seq');
      const requiresAck = readOptionalBoolean(raw, 'requiresAck');
      const txId = readNonEmptyString(raw, 'txId');
      checkFields(raw, { v: 5, type, txId, seq, patches, collections, requiresAck });
      // Decoded for every change, so not worth a loop.
      return {
        v: 5,
        type,
        txId,
        ...(seq !== undefined && { seq }),
        ...(patches && { patches }),
        ...(collections && { collections }),
        ...(requiresAck !== undefined && { requiresAck }),
      };
    }
    case 'snapshot': {
      if (!Object.hasOwn(raw, 'state') || !isPlainObject(raw.state)) {
        throw new TypeError("Expected HydratedState object for 'state'");
      }
      let collections: Record<string, readonly unknown[]> | undefined;
      if (Object.hasOwn(raw, 'collections') && raw.collections !== undefined) {
        if (!isPlainObject(raw.collections)) {
          throw new TypeError("Expected object map for 'collections'");
        }
        collections = {};
        for (const k of Object.keys(raw.collections)) {
          const rows = raw.collections[k];
          if (!Array.isArray(rows)) {
            throw new TypeError(`Expected row array for snapshot collection '${k}'`);
          }
          collections[k] = rows as readonly unknown[];
        }
      }
      return finish(raw, {
        v: 5,
        type: 'snapshot',
        seq: readWireSeq(raw, 'seq'),
        state: raw.state,
        collections,
      });
    }
    case 'resume': {
      const sessionId = readOptionalNonEmptyString(raw, 'sessionId');
      return finish(raw, {
        v: 5,
        type: 'resume',
        afterSeq: readWireSeq(raw, 'afterSeq'),
        sessionId,
      });
    }
    case 'ack': {
      const seq = readOptionalWireSeq(raw, 'seq');
      const patches = readPatches(raw);
      const collections = readCollections(raw);
      return finish(raw, {
        v: 5,
        type: 'ack',
        txId: readNonEmptyString(raw, 'txId'),
        seq,
        patches,
        collections,
      });
    }
    case 'nack': {
      const reason = readOptionalString(raw, 'reason');
      const seq = readOptionalWireSeq(raw, 'seq');
      const retryable = readOptionalBoolean(raw, 'retryable');
      const patches = readPatches(raw);
      const collections = readCollections(raw);
      return finish(raw, {
        v: 5,
        type: 'nack',
        txId: readNonEmptyString(raw, 'txId'),
        code: readNonEmptyString(raw, 'code'),
        reason,
        seq,
        retryable,
        patches,
        collections,
      });
    }
    case 'ping':
    case 'pong':
      return finish(raw, {
        v: 5,
        type,
        ts: readOptionalWireSeq(raw, 'ts'),
        seq: readOptionalWireSeq(raw, 'seq'),
      });
    case 'error': {
      if (!Object.hasOwn(raw, 'message') || typeof raw.message !== 'string') {
        throw new TypeError("Expected string for 'message'");
      }
      if (!Object.hasOwn(raw, 'recoverable') || typeof raw.recoverable !== 'boolean') {
        throw new TypeError("Expected boolean for 'recoverable'");
      }
      const txId = readOptionalNonEmptyString(raw, 'txId');
      const seq = readOptionalWireSeq(raw, 'seq');
      return finish(raw, {
        v: 5,
        type: 'error',
        code: readNonEmptyString(raw, 'code'),
        message: raw.message,
        recoverable: raw.recoverable,
        txId,
        seq,
        details: Object.hasOwn(raw, 'details') ? raw.details : undefined,
      });
    }
    default:
      throw new TypeError(`Unknown WireFrame type '${type}'`);
  }
}

/** Holds the text of a frame that goes to many peers, which is encoded for the first one only. */
const TEXT = /* @__PURE__ */ Symbol();

/** Lets `encodeFrame()` keep the text of `frame`, which must not change anymore. */
export function shareFrame<F extends WireFrame>(frame: F): F {
  return Object.defineProperty(frame, TEXT, { value: '', writable: true });
}

export function encodeFrame(frame: WireFrame): string {
  const shared = frame as { [TEXT]?: string };
  const known = shared[TEXT];
  if (known) return known;
  const text = encodeCanonical(decodeFrame(frame));
  if (known !== undefined) shared[TEXT] = text;
  return text;
}

export function decodeWireMessage(input: unknown): WireMessage {
  const raw: unknown = typeof input === 'string' ? JSON.parse(input) : input;
  if (Array.isArray(raw)) {
    return { version: 4, patches: decodePatches(raw) };
  }
  return { version: 5, frame: decodeFrame(raw) };
}
