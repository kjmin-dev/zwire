import type { StatePatch, SyncAdapter } from '../index.ts';
import { decodeFrame, encodeFrame, type WireFrame } from '../frame.ts';
import type { WireFrameAdapter } from '../session.ts';
import { decodePatches, encode, report, type ErrorReporter, type PatchListener } from './wire.ts';

export interface NetworkOptions {
  /** Reconnect interval grows exponentially to maxDelayMs. */
  initialDelayMs?: number;
  maxDelayMs?: number;
  /** In-memory outbound queue, in transaction batches. Defaults to 256. */
  maxPending?: number;
  /** Select which incoming key writes reach the scope while a local write awaits delivery. */
  resolveConflict?: (local: StatePatch, remote: StatePatch) => 'local' | 'remote';
  onError?: ErrorReporter;
}

export interface WebSocketOptions extends NetworkOptions {
  url: string;
  open?: (url: string) => WebSocket;
}

export interface WebSocketFrameOptions {
  url: string;
  initialDelayMs?: number;
  maxDelayMs?: number;
  maxPending?: number;
  open?: (url: string) => WebSocket;
  onReconnect?: () => void;
  onError?: ErrorReporter;
}

export interface EventSourceOptions extends NetworkOptions {
  url: string;
  /** POST endpoint for outbound StatePatch[] batches. */
  pushUrl: string;
  /** Reconnect URI for an SSE event ID. Defaults to the lastEventId query parameter. */
  resumeUrl?: (url: string, lastEventId: string) => string;
  open?: (url: string) => EventSource;
  fetch?: typeof globalThis.fetch;
}

export interface EventSourceFrameOptions {
  url: string;
  /** POST endpoint for outbound v5 WireFrame messages. */
  pushUrl: string;
  /** Reconnect URI for an SSE event ID. Defaults to the lastEventId query parameter. */
  resumeUrl?: (url: string, lastEventId: string) => string;
  initialDelayMs?: number;
  maxDelayMs?: number;
  maxPending?: number;
  open?: (url: string) => EventSource;
  fetch?: typeof globalThis.fetch;
  onReconnect?: () => void;
  onError?: ErrorReporter;
}

interface Connection {
  close(): void;
  send(text: string): void | Promise<void>;
}

interface ConnectionEvents {
  ready: () => void;
  receive: (text: unknown) => void;
  disconnected: () => void;
}

interface Outbound {
  text: string;
  patches: StatePatch[];
  resolve(): void;
  reject(error: unknown): void;
}

class PermanentPushError extends Error {}

function network(
  options: NetworkOptions,
  open: (events: ConnectionEvents) => Connection,
): SyncAdapter {
  const initial = options.initialDelayMs ?? 250;
  const maxDelay = options.maxDelayMs ?? 30_000;
  const maxPending = options.maxPending ?? 256;
  if (
    !Number.isFinite(initial) ||
    initial < 0 ||
    !Number.isFinite(maxDelay) ||
    maxDelay < initial ||
    !Number.isSafeInteger(maxPending) ||
    maxPending < 1
  ) {
    throw new RangeError('Invalid network retry settings');
  }
  let delay = initial;
  let generation = 0;
  let listener: PatchListener | undefined;
  let connection: Connection | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let ready = false;
  let sending = false;
  const queue: Outbound[] = [];

  function disconnect(): void {
    ++generation;
    ready = sending = false;
    const previous = connection;
    connection = undefined;
    previous?.close();
  }

  function reconnect(): void {
    disconnect();
    if (!listener || timer !== undefined) return;
    const jittered =
      delay === 0 ? 0 : Math.max(1, Math.round(delay * (0.75 + Math.random() * 0.5)));
    timer = setTimeout(() => {
      timer = undefined;
      connect();
    }, jittered);
    (timer as { unref?: () => void }).unref?.();
    delay = Math.min(maxDelay, Math.max(1, delay * 2));
  }

  async function drain(): Promise<void> {
    const item = queue[0];
    if (!item || !ready || sending || !connection) return;
    const active = generation;
    sending = true;
    try {
      await connection.send(item.text);
      if (active !== generation) return;
      delay = initial;
      queue.shift();
      item.resolve();
    } catch (error) {
      if (active !== generation) return;
      if (!(error instanceof PermanentPushError)) {
        reconnect();
        report(options.onError, error);
        return;
      }
      queue.shift();
      item.reject(error);
    } finally {
      if (active === generation) {
        sending = false;
        void drain();
      }
    }
  }

  function receive(input: unknown): void {
    try {
      if (typeof input !== 'string') throw new TypeError('Expected StatePatch[] JSON text');
      let patches = decodePatches(JSON.parse(input));
      const resolve = options.resolveConflict;
      if (resolve && queue.length) {
        const local = new Map<string, StatePatch>();
        const queuedTxIds = new Set<string>();
        for (const batch of queue) {
          for (const patch of batch.patches) {
            local.set(patch.key, patch);
            queuedTxIds.add(patch.txId);
          }
        }
        const remoteWins = new Set<string>();
        patches = patches.filter((patch) => {
          if (queuedTxIds.has(patch.txId)) return false;
          const pending = local.get(patch.key);
          if (!pending) return true;
          const winner = resolve(pending, patch);
          if (winner === 'remote') {
            remoteWins.add(patch.key);
            return true;
          }
          return false;
        });
        if (remoteWins.size > 0) {
          for (let i = queue.length - 1; i >= 0; i--) {
            const entry = queue[i]!;
            // Do not mutate an in-flight batch (index 0 when sending).
            if (i === 0 && sending) continue;
            const remaining = entry.patches.filter((p) => !remoteWins.has(p.key));
            if (remaining.length === entry.patches.length) continue;
            if (remaining.length === 0) {
              queue.splice(i, 1);
              entry.resolve();
            } else {
              entry.patches = remaining;
              entry.text = encode(remaining);
            }
          }
        }
      }
      if (patches.length) listener?.(patches);
    } catch (error) {
      report(options.onError, error);
    }
  }

  function connect(): void {
    const active = ++generation;
    try {
      connection = open({
        ready() {
          if (active !== generation) return;
          ready = true;
          // Constructors schedule their open event asynchronously.
          if (!queue.length) delay = initial;
          void drain();
        },
        receive(text) {
          if (active === generation) receive(text);
        },
        disconnected() {
          if (active === generation) reconnect();
        },
      });
    } catch (error) {
      reconnect();
      report(options.onError, error);
    }
  }

  return {
    subscribe(fn) {
      if (listener) throw new Error('Network adapter already subscribed');
      listener = fn;
      connect();
      let subscribed = true;
      return () => {
        if (!subscribed) return;
        subscribed = false;
        listener = undefined;
        clearTimeout(timer);
        timer = undefined;
        disconnect();
        delay = initial;
        for (const item of queue.splice(0)) item.reject(new Error('Network adapter detached'));
      };
    },
    async push(patches) {
      if (!listener) throw new Error('Network adapter is detached');
      if (queue.length >= maxPending) throw new RangeError('Network adapter queue is full');
      const text = encode(patches);
      const snapshot = decodePatches(JSON.parse(text));
      return new Promise<void>((resolve, reject) => {
        queue.push({ text, patches: snapshot, resolve, reject });
        void drain();
      });
    },
  };
}

/** Resolves a push when the socket accepts its JSON frame. */
export function createWebSocketAdapter(options: WebSocketOptions): SyncAdapter {
  return network(options, (events) => {
    const socket = options.open?.(options.url) ?? new WebSocket(options.url);
    const abort = new AbortController();
    const { signal } = abort;
    socket.addEventListener('open', events.ready, { signal });
    socket.addEventListener('close', events.disconnected, { signal });
    socket.addEventListener('error', events.disconnected, { signal });
    socket.addEventListener('message', (e: MessageEvent<unknown>) => events.receive(e.data), {
      signal,
    });
    return {
      send(text) {
        // The platform silently drops frames sent while CLOSING or CLOSED.
        if (socket.readyState !== 1) throw new Error('WebSocket is disconnected');
        socket.send(text);
      },
      close() {
        abort.abort();
        socket.close();
      },
    };
  });
}

function resumeUrl(url: string, id: string): string {
  const base = globalThis.location?.href;
  if (!base && !/^[a-zA-Z][a-zA-Z\d+\-.]*:/.test(url)) {
    const hashIdx = url.indexOf('#');
    const withoutHash = hashIdx === -1 ? url : url.slice(0, hashIdx);
    const hash = hashIdx === -1 ? '' : url.slice(hashIdx);
    const qIdx = withoutHash.indexOf('?');
    const path = qIdx === -1 ? withoutHash : withoutHash.slice(0, qIdx);
    const params = new URLSearchParams(qIdx === -1 ? '' : withoutHash.slice(qIdx + 1));
    params.set('lastEventId', id);
    return `${path}?${params.toString()}${hash}`;
  }
  const target = new URL(url, base);
  target.searchParams.set('lastEventId', id);
  return target.href;
}

/** Receives SSE message events and POSTs each outbound batch until HTTP acceptance. */
export function createEventSourceAdapter(options: EventSourceOptions): SyncAdapter {
  const send = options.fetch ?? globalThis.fetch;
  let lastEventId = '';
  return network(options, (events) => {
    const url = lastEventId
      ? (options.resumeUrl ?? resumeUrl)(options.url, lastEventId)
      : options.url;
    const source = options.open?.(url) ?? new EventSource(url);
    const abort = new AbortController();
    const { signal } = abort;
    source.addEventListener('open', events.ready, { signal });
    source.addEventListener('error', events.disconnected, { signal });
    source.addEventListener(
      'message',
      (e: MessageEvent<unknown>) => {
        events.receive(e.data);
        if (e.lastEventId) lastEventId = e.lastEventId;
      },
      { signal },
    );
    return {
      async send(body) {
        const response = await send(options.pushUrl, {
          method: 'POST',
          body,
          signal: abort.signal,
          headers: { 'Content-Type': 'application/json' },
        });
        if (response.ok) return;
        const message = `Patch POST returned HTTP ${response.status}`;
        if (
          response.status >= 400 &&
          response.status < 500 &&
          response.status !== 408 &&
          response.status !== 429
        ) {
          throw new PermanentPushError(message);
        }
        throw new Error(message);
      },
      close() {
        abort.abort();
        source.close();
      },
    };
  });
}

interface OutboundFrame {
  readonly type: WireFrame['type'];
  text: string;
  resolve(): void;
  reject(error: unknown): void;
}

/** Frames about the connection, of which only the latest one says anything. */
const CONTROL: ReadonlySet<WireFrame['type']> = /* @__PURE__ */ new Set([
  'hello',
  'ping',
  'pong',
  'resume',
]);

/** Queues a frame to be sent in its turn. `inFlight` tells whether the first one already is. */
function enqueueFrame(
  queue: OutboundFrame[],
  frame: WireFrame,
  maxPending: number,
  inFlight: boolean,
): Promise<void> {
  const { type } = frame;
  if (CONTROL.has(type)) {
    // They always fit in, as nothing works without a handshake.
    for (let i = queue.length - 1; i >= (inFlight ? 1 : 0); i--) {
      const old = queue[i]!;
      if (old.type === type || (old.type === 'resume' && type === 'hello')) {
        queue.splice(i, 1);
        old.resolve();
      }
    }
  } else if (queue.length >= maxPending) {
    throw new RangeError('Frame adapter queue is full');
  }
  const text = encodeFrame(frame);
  return new Promise<void>((resolve, reject) => {
    queue.push({ type, text, resolve, reject });
  });
}

/** WebSocket transport exchanging Wire Protocol v5 JSON envelope frames with reconnect backoff. */
export function createWebSocketFrameAdapter(options: WebSocketFrameOptions): WireFrameAdapter {
  const initial = options.initialDelayMs ?? 250;
  const maxDelay = options.maxDelayMs ?? 30_000;
  const maxPending = options.maxPending ?? 256;
  if (
    !Number.isFinite(initial) ||
    initial < 0 ||
    !Number.isFinite(maxDelay) ||
    maxDelay < initial ||
    !Number.isSafeInteger(maxPending) ||
    maxPending < 1
  ) {
    throw new RangeError('Invalid network retry settings');
  }
  let delay = initial;
  let generation = 0;
  let connectedOnce = false;
  let listener: ((frame: WireFrame) => void) | undefined;
  let socket: WebSocket | undefined;
  let abort: AbortController | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let ready = false;
  const queue: OutboundFrame[] = [];
  const reconnectListeners = new Set<() => void>();

  function disconnect(): void {
    ++generation;
    ready = false;
    const prevAbort = abort;
    const prevSocket = socket;
    abort = undefined;
    socket = undefined;
    prevAbort?.abort();
    prevSocket?.close();
  }

  function drain(): void {
    if (!ready || !socket) return;
    while (queue.length > 0) {
      const ws = socket;
      if (!ready || !ws) return;
      const item = queue[0]!;
      try {
        if (ws.readyState !== 1) throw new Error('WebSocket is disconnected');
        ws.send(item.text);
        delay = initial;
        queue.shift();
        item.resolve();
      } catch (error) {
        reconnect();
        report(options.onError, error);
        return;
      }
    }
  }

  function reconnect(): void {
    disconnect();
    if (!listener || timer !== undefined) return;
    const jittered =
      delay === 0 ? 0 : Math.max(1, Math.round(delay * (0.75 + Math.random() * 0.5)));
    timer = setTimeout(() => {
      timer = undefined;
      connect();
    }, jittered);
    (timer as { unref?: () => void }).unref?.();
    delay = Math.min(maxDelay, Math.max(1, delay * 2));
  }

  function connect(): void {
    const active = ++generation;
    try {
      const ws = options.open?.(options.url) ?? new WebSocket(options.url);
      const ac = new AbortController();
      socket = ws;
      abort = ac;
      const { signal } = ac;
      ws.addEventListener(
        'open',
        () => {
          if (active !== generation) return;
          ready = true;
          if (!queue.length) delay = initial;
          if (connectedOnce) {
            options.onReconnect?.();
            for (const cb of reconnectListeners) cb();
          }
          connectedOnce = true;
          drain();
        },
        { signal },
      );
      ws.addEventListener(
        'close',
        () => {
          if (active === generation) reconnect();
        },
        { signal },
      );
      ws.addEventListener(
        'error',
        () => {
          if (active === generation) reconnect();
        },
        { signal },
      );
      ws.addEventListener(
        'message',
        (event: MessageEvent<unknown>) => {
          if (active !== generation) return;
          try {
            if (typeof event.data !== 'string') {
              throw new TypeError('Expected WireFrame JSON text');
            }
            const frame = decodeFrame(event.data);
            listener?.(frame);
          } catch (error) {
            report(options.onError, error);
          }
        },
        { signal },
      );
    } catch (error) {
      reconnect();
      report(options.onError, error);
    }
  }

  return {
    subscribe(onFrame) {
      if (listener) throw new Error('WebSocket frame adapter already subscribed');
      listener = onFrame;
      connect();
      let subscribed = true;
      return () => {
        if (!subscribed) return;
        subscribed = false;
        listener = undefined;
        clearTimeout(timer);
        timer = undefined;
        disconnect();
        delay = initial;
        connectedOnce = false;
        for (const item of queue.splice(0)) {
          item.reject(new Error('WebSocket frame adapter detached'));
        }
      };
    },
    onReconnect(callback) {
      reconnectListeners.add(callback);
      return () => {
        reconnectListeners.delete(callback);
      };
    },
    send(frame) {
      if (!listener) throw new Error('WebSocket frame adapter is detached');
      if (ready && socket && socket.readyState === 1 && queue.length === 0) {
        socket.send(encodeFrame(frame));
        return undefined;
      }
      const sent = enqueueFrame(queue, frame, maxPending, false);
      drain();
      return sent;
    },
    reconnect() {
      if (ready) reconnect();
    },
  };
}

/** Receives v5 WireFrames over SSE and POSTs outbound WireFrames with backoff retry. */
export function createEventSourceFrameAdapter(options: EventSourceFrameOptions): WireFrameAdapter {
  const initial = options.initialDelayMs ?? 250;
  const maxDelay = options.maxDelayMs ?? 30_000;
  const maxPending = options.maxPending ?? 256;
  if (
    !Number.isFinite(initial) ||
    initial < 0 ||
    !Number.isFinite(maxDelay) ||
    maxDelay < initial ||
    !Number.isSafeInteger(maxPending) ||
    maxPending < 1
  ) {
    throw new RangeError('Invalid network retry settings');
  }
  const fetchFn = options.fetch ?? globalThis.fetch;
  let delay = initial;
  let generation = 0;
  let connectedOnce = false;
  let lastEventId = '';
  let listener: ((frame: WireFrame) => void) | undefined;
  let source: EventSource | undefined;
  let abort: AbortController | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let ready = false;
  let sending = false;
  const queue: OutboundFrame[] = [];
  const reconnectListeners = new Set<() => void>();

  function disconnect(): void {
    ++generation;
    ready = sending = false;
    const prevAbort = abort;
    const prevSource = source;
    abort = undefined;
    source = undefined;
    prevAbort?.abort();
    prevSource?.close();
  }

  function reconnect(): void {
    disconnect();
    if (!listener || timer !== undefined) return;
    const jittered =
      delay === 0 ? 0 : Math.max(1, Math.round(delay * (0.75 + Math.random() * 0.5)));
    timer = setTimeout(() => {
      timer = undefined;
      connect();
    }, jittered);
    (timer as { unref?: () => void }).unref?.();
    delay = Math.min(maxDelay, Math.max(1, delay * 2));
  }

  async function drain(): Promise<void> {
    const item = queue[0];
    if (!item || !ready || sending || !abort) return;
    const active = generation;
    sending = true;
    try {
      const response = await fetchFn(options.pushUrl, {
        method: 'POST',
        body: item.text,
        signal: abort.signal,
        headers: { 'Content-Type': 'application/json' },
      });
      if (active !== generation) return;
      if (!response.ok) {
        const message = `WireFrame POST returned HTTP ${response.status}`;
        if (
          response.status >= 400 &&
          response.status < 500 &&
          response.status !== 408 &&
          response.status !== 429
        ) {
          throw new PermanentPushError(message);
        }
        throw new Error(message);
      }
      delay = initial;
      queue.shift();
      item.resolve();
    } catch (error) {
      if (active !== generation) return;
      if (!(error instanceof PermanentPushError)) {
        reconnect();
        report(options.onError, error);
        return;
      }
      queue.shift();
      item.reject(error);
    } finally {
      if (active === generation) {
        sending = false;
        void drain();
      }
    }
  }

  function connect(): void {
    const active = ++generation;
    try {
      const url = lastEventId
        ? (options.resumeUrl ?? resumeUrl)(options.url, lastEventId)
        : options.url;
      const es = options.open?.(url) ?? new EventSource(url);
      const ac = new AbortController();
      source = es;
      abort = ac;
      const { signal } = ac;
      es.addEventListener(
        'open',
        () => {
          if (active !== generation) return;
          ready = true;
          if (!queue.length) delay = initial;
          if (connectedOnce) {
            options.onReconnect?.();
            for (const cb of reconnectListeners) cb();
          }
          connectedOnce = true;
          void drain();
        },
        { signal },
      );
      es.addEventListener(
        'error',
        () => {
          if (active === generation) reconnect();
        },
        { signal },
      );
      es.addEventListener(
        'message',
        (event: MessageEvent<unknown>) => {
          if (active !== generation) return;
          try {
            if (typeof event.data !== 'string') {
              throw new TypeError('Expected WireFrame JSON text');
            }
            const frame = decodeFrame(event.data);
            if (event.lastEventId) lastEventId = event.lastEventId;
            listener?.(frame);
          } catch (error) {
            report(options.onError, error);
          }
        },
        { signal },
      );
    } catch (error) {
      reconnect();
      report(options.onError, error);
    }
  }

  return {
    subscribe(onFrame) {
      if (listener) throw new Error('EventSource frame adapter already subscribed');
      listener = onFrame;
      connect();
      let subscribed = true;
      return () => {
        if (!subscribed) return;
        subscribed = false;
        listener = undefined;
        clearTimeout(timer);
        timer = undefined;
        disconnect();
        delay = initial;
        connectedOnce = false;
        for (const item of queue.splice(0)) {
          item.reject(new Error('EventSource frame adapter detached'));
        }
      };
    },
    onReconnect(callback) {
      reconnectListeners.add(callback);
      return () => {
        reconnectListeners.delete(callback);
      };
    },
    send(frame) {
      if (!listener) throw new Error('EventSource frame adapter is detached');
      const sent = enqueueFrame(queue, frame, maxPending, sending);
      void drain();
      return sent;
    },
    reconnect() {
      if (ready) reconnect();
    },
  };
}
