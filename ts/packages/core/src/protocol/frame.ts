import type { HydratedState } from './ssr.ts';
import type { StatePatch } from './index.ts';
import { decodeCollectionPatches, type CollectionPatch } from './collections.ts';
import { decodePatches } from './transports/wire.ts';
import { encode } from './wire.ts';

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

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function assertAllowedKeys(obj: Record<string, unknown>, allowed: readonly string[]): void {
  const keys = Object.keys(obj);
  for (let i = 0; i < keys.length; i++) {
    if (!allowed.includes(keys[i]!)) {
      throw new TypeError(`Unexpected field '${keys[i]!}' in WireFrame`);
    }
  }
}

function readNonEmptyString(obj: Record<string, unknown>, field: string): string {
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

function readOptionalString(obj: Record<string, unknown>, field: string): string | undefined {
  if (!Object.hasOwn(obj, field) || obj[field] === undefined) return undefined;
  const val = obj[field];
  if (typeof val !== 'string') {
    throw new TypeError(`Expected string for '${field}'`);
  }
  return val;
}

function readOptionalBoolean(obj: Record<string, unknown>, field: string): boolean | undefined {
  if (!Object.hasOwn(obj, field) || obj[field] === undefined) return undefined;
  const val = obj[field];
  if (typeof val !== 'boolean') {
    throw new TypeError(`Expected boolean for '${field}'`);
  }
  return val;
}

function parseWireSeqValue(val: unknown, field: string): WireSeq {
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

function readOptionalWireSeq(obj: Record<string, unknown>, field: string): WireSeq | undefined {
  if (!Object.hasOwn(obj, field) || obj[field] === undefined) return undefined;
  return parseWireSeqValue(obj[field], field);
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

function canonicalizeObject(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeObject);
  }
  if (isPlainObject(value)) {
    const sorted: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    const keys = Object.keys(value).toSorted();
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!;
      const v = value[k];
      if (v === undefined) continue;
      Object.defineProperty(sorted, k, {
        value: canonicalizeObject(v),
        enumerable: true,
        writable: true,
        configurable: true,
      });
    }
    return sorted;
  }
  return value;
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
      assertAllowedKeys(raw, ['v', 'type', 'peerId', 'capabilities', 'afterSeq', 'sessionId']);
      const frame: HelloFrame = {
        v: 5,
        type: 'hello',
        peerId: readNonEmptyString(raw, 'peerId'),
        capabilities: readCapabilities(raw),
        ...(Object.hasOwn(raw, 'afterSeq') && raw.afterSeq !== undefined
          ? { afterSeq: readWireSeq(raw, 'afterSeq') }
          : {}),
        ...(Object.hasOwn(raw, 'sessionId') && raw.sessionId !== undefined
          ? { sessionId: readNonEmptyString(raw, 'sessionId') }
          : {}),
      };
      return frame;
    }
    case 'welcome': {
      assertAllowedKeys(raw, [
        'v',
        'type',
        'peerId',
        'capabilities',
        'seq',
        'sessionId',
        'heartbeatMs',
        'resumed',
      ]);
      const sessionId = readOptionalNonEmptyString(raw, 'sessionId');
      const heartbeatMs = readOptionalWireSeq(raw, 'heartbeatMs');
      const resumed = readOptionalBoolean(raw, 'resumed');
      return {
        v: 5,
        type: 'welcome',
        peerId: readNonEmptyString(raw, 'peerId'),
        capabilities: readCapabilities(raw),
        seq: readWireSeq(raw, 'seq'),
        ...(sessionId !== undefined ? { sessionId } : {}),
        ...(heartbeatMs !== undefined ? { heartbeatMs } : {}),
        ...(resumed !== undefined ? { resumed } : {}),
      };
    }
    case 'patch': {
      assertAllowedKeys(raw, ['v', 'type', 'txId', 'seq', 'patches', 'collections', 'requiresAck']);
      const hasPatches = Object.hasOwn(raw, 'patches') && raw.patches !== undefined;
      const hasCollections = Object.hasOwn(raw, 'collections') && raw.collections !== undefined;
      if (!hasPatches && !hasCollections) {
        throw new TypeError("PatchFrame requires 'patches' or 'collections'");
      }
      const seq = readOptionalWireSeq(raw, 'seq');
      const requiresAck = readOptionalBoolean(raw, 'requiresAck');
      return {
        v: 5,
        type: 'patch',
        txId: readNonEmptyString(raw, 'txId'),
        ...(seq !== undefined ? { seq } : {}),
        ...(hasPatches ? { patches: decodePatches(raw.patches) } : {}),
        ...(hasCollections ? { collections: decodeCollectionPatches(raw.collections) } : {}),
        ...(requiresAck !== undefined ? { requiresAck } : {}),
      };
    }
    case 'snapshot': {
      assertAllowedKeys(raw, ['v', 'type', 'seq', 'state', 'collections']);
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
      return {
        v: 5,
        type: 'snapshot',
        seq: readWireSeq(raw, 'seq'),
        state: raw.state,
        ...(collections !== undefined ? { collections } : {}),
      };
    }
    case 'resume': {
      assertAllowedKeys(raw, ['v', 'type', 'afterSeq', 'sessionId']);
      const sessionId = readOptionalNonEmptyString(raw, 'sessionId');
      return {
        v: 5,
        type: 'resume',
        afterSeq: readWireSeq(raw, 'afterSeq'),
        ...(sessionId !== undefined ? { sessionId } : {}),
      };
    }
    case 'ack': {
      assertAllowedKeys(raw, ['v', 'type', 'txId', 'seq', 'patches', 'collections']);
      const seq = readOptionalWireSeq(raw, 'seq');
      const patches =
        Object.hasOwn(raw, 'patches') && raw.patches !== undefined
          ? decodePatches(raw.patches)
          : undefined;
      const collections =
        Object.hasOwn(raw, 'collections') && raw.collections !== undefined
          ? decodeCollectionPatches(raw.collections)
          : undefined;
      return {
        v: 5,
        type: 'ack',
        txId: readNonEmptyString(raw, 'txId'),
        ...(seq !== undefined ? { seq } : {}),
        ...(patches !== undefined ? { patches } : {}),
        ...(collections !== undefined ? { collections } : {}),
      };
    }
    case 'nack': {
      assertAllowedKeys(raw, [
        'v',
        'type',
        'txId',
        'code',
        'reason',
        'seq',
        'retryable',
        'patches',
        'collections',
      ]);
      const reason = readOptionalString(raw, 'reason');
      const seq = readOptionalWireSeq(raw, 'seq');
      const retryable = readOptionalBoolean(raw, 'retryable');
      const patches =
        Object.hasOwn(raw, 'patches') && raw.patches !== undefined
          ? decodePatches(raw.patches)
          : undefined;
      const collections =
        Object.hasOwn(raw, 'collections') && raw.collections !== undefined
          ? decodeCollectionPatches(raw.collections)
          : undefined;
      return {
        v: 5,
        type: 'nack',
        txId: readNonEmptyString(raw, 'txId'),
        code: readNonEmptyString(raw, 'code'),
        ...(reason !== undefined ? { reason } : {}),
        ...(seq !== undefined ? { seq } : {}),
        ...(retryable !== undefined ? { retryable } : {}),
        ...(patches !== undefined ? { patches } : {}),
        ...(collections !== undefined ? { collections } : {}),
      };
    }
    case 'ping': {
      assertAllowedKeys(raw, ['v', 'type', 'ts', 'seq']);
      const ts = readOptionalWireSeq(raw, 'ts');
      const seq = readOptionalWireSeq(raw, 'seq');
      return {
        v: 5,
        type: 'ping',
        ...(ts !== undefined ? { ts } : {}),
        ...(seq !== undefined ? { seq } : {}),
      };
    }
    case 'pong': {
      assertAllowedKeys(raw, ['v', 'type', 'ts', 'seq']);
      const ts = readOptionalWireSeq(raw, 'ts');
      const seq = readOptionalWireSeq(raw, 'seq');
      return {
        v: 5,
        type: 'pong',
        ...(ts !== undefined ? { ts } : {}),
        ...(seq !== undefined ? { seq } : {}),
      };
    }
    case 'error': {
      assertAllowedKeys(raw, [
        'v',
        'type',
        'code',
        'message',
        'recoverable',
        'txId',
        'seq',
        'details',
      ]);
      if (!Object.hasOwn(raw, 'message') || typeof raw.message !== 'string') {
        throw new TypeError("Expected string for 'message'");
      }
      if (!Object.hasOwn(raw, 'recoverable') || typeof raw.recoverable !== 'boolean') {
        throw new TypeError("Expected boolean for 'recoverable'");
      }
      const txId = readOptionalNonEmptyString(raw, 'txId');
      const seq = readOptionalWireSeq(raw, 'seq');
      return {
        v: 5,
        type: 'error',
        code: readNonEmptyString(raw, 'code'),
        message: raw.message,
        recoverable: raw.recoverable,
        ...(txId !== undefined ? { txId } : {}),
        ...(seq !== undefined ? { seq } : {}),
        ...(Object.hasOwn(raw, 'details') && raw.details !== undefined
          ? { details: raw.details }
          : {}),
      };
    }
    default:
      throw new TypeError(`Unknown WireFrame type '${type}'`);
  }
}

export function encodeFrame(frame: WireFrame): string {
  const validated = decodeFrame(frame);
  return encode(canonicalizeObject(validated));
}

export function decodeWireMessage(input: unknown): WireMessage {
  const raw: unknown = typeof input === 'string' ? JSON.parse(input) : input;
  if (Array.isArray(raw)) {
    return { version: 4, patches: decodePatches(raw) };
  }
  return { version: 5, frame: decodeFrame(raw) };
}
