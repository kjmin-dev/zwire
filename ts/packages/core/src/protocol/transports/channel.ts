import { TransactionHistory, remember } from '../history.ts';
import type { SyncAdapter } from '../index.ts';
import { decodeFrame, encodeFrame, type WireFrame } from '../frame.ts';
import type { WireFrameAdapter } from '../session.ts';
import { decodePatches, encode, report, type ErrorReporter } from './wire.ts';

export interface BroadcastChannelOptions {
  name: string;
  open?: (name: string) => BroadcastChannel;
  onError?: ErrorReporter;
}

export interface BroadcastChannelFrameOptions {
  name: string;
  open?: (name: string) => BroadcastChannel;
  onError?: ErrorReporter;
}

/** Multi-tab patch exchange with the same bounded replay window as a SyncBridge. */
export function createBroadcastChannelAdapter(options: BroadcastChannelOptions): SyncAdapter {
  let channel: BroadcastChannel | undefined;
  let history: TransactionHistory;
  return {
    subscribe(listener) {
      if (channel) throw new Error('BroadcastChannel adapter already subscribed');
      const active = options.open?.(options.name) ?? new BroadcastChannel(options.name);
      channel = active;
      history = new TransactionHistory();
      const abort = new AbortController();
      const { signal } = abort;
      active.addEventListener(
        'message',
        (event: MessageEvent<unknown>) => {
          try {
            if (typeof event.data !== 'string') throw new TypeError('Expected JSON text');
            const fresh = history.accept(decodePatches(JSON.parse(event.data)));
            try {
              if (fresh.length) listener(fresh);
            } catch (error) {
              for (const patch of fresh) history.received.delete(patch.txId);
              throw error;
            }
          } catch (error) {
            report(options.onError, error);
          }
        },
        { signal },
      );
      active.addEventListener('messageerror', (error) => report(options.onError, error), {
        signal,
      });
      return () => {
        abort.abort();
        active.close();
        if (channel === active) channel = undefined;
      };
    },
    push(patches) {
      if (!channel) throw new Error('BroadcastChannel adapter is detached');
      const text = encode(patches);
      for (const patch of patches) remember(history.sent, patch.txId);
      // BroadcastChannel.postMessage accepts only the payload.
      // oxlint-disable-next-line unicorn/require-post-message-target-origin
      channel.postMessage(text);
    },
  };
}

/** Multi-tab Wire Protocol v5 JSON envelope exchange over BroadcastChannel. */
export function createBroadcastChannelFrameAdapter(
  options: BroadcastChannelFrameOptions,
): WireFrameAdapter {
  let channel: BroadcastChannel | undefined;
  return {
    subscribe(onFrame) {
      if (channel) throw new Error('BroadcastChannel frame adapter already subscribed');
      const active = options.open?.(options.name) ?? new BroadcastChannel(options.name);
      channel = active;
      const abort = new AbortController();
      const { signal } = abort;
      active.addEventListener(
        'message',
        (event: MessageEvent<unknown>) => {
          try {
            if (typeof event.data !== 'string') {
              throw new TypeError('Expected WireFrame JSON text');
            }
            const frame = decodeFrame(event.data);
            onFrame(frame);
          } catch (error) {
            report(options.onError, error);
          }
        },
        { signal },
      );
      active.addEventListener('messageerror', (error) => report(options.onError, error), {
        signal,
      });
      return () => {
        abort.abort();
        active.close();
        if (channel === active) channel = undefined;
      };
    },
    send(frame: WireFrame) {
      if (!channel) throw new Error('BroadcastChannel frame adapter is detached');
      const text = encodeFrame(frame);
      // BroadcastChannel.postMessage accepts only the payload.
      // oxlint-disable-next-line unicorn/require-post-message-target-origin
      channel.postMessage(text);
    },
  };
}
