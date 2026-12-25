import { createScope, disposeScope, onScopeDispose, scoped } from '@zwire/core';
import { createQueryCollection } from '@zwire/core/collections';
import {
  ReplayLog,
  createWireSession,
  hydratable,
  type WireFrame,
  type WireFrameAdapter,
} from '@zwire/core/protocol';
import { resource } from '@zwire/core/resource';

export type Desk = 'alpha' | 'beta';

export interface Order {
  id: number;
  item: string;
  qty: number;
  desk: Desk;
}

/** The backend each view talks to. The smoke test swaps in its own to control timing. */
export interface Server {
  /** Reserves funds and resolves with the new authoritative balance. */
  reserve(amount: number, signal: AbortSignal): Promise<number>;
  /** Applies an authoritative market credit and returns the new balance. */
  credit(amount: number): number;
  loadProfile(signal: AbortSignal): Promise<string>;
}

/** An in-memory server with a little latency; reservations beyond the balance are refused. */
export function createServer(balance: number, latencyMs = 300): Server {
  const wait = (signal: AbortSignal): Promise<void> =>
    new Promise((resolve, reject) => {
      if (signal.aborted) {
        reject(signal.reason);
        return;
      }
      const onAbort = (): void => {
        clearTimeout(timer);
        reject(signal.reason);
      };
      const timer = setTimeout(() => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      }, latencyMs);
      signal.addEventListener('abort', onAbort, { once: true });
    });
  return {
    async reserve(amount, signal) {
      await wait(signal);
      if (amount > balance) throw new Error('Insufficient funds');
      balance -= amount;
      return balance;
    },
    credit(amount) {
      balance += amount;
      return balance;
    },
    async loadProfile(signal) {
      await wait(signal);
      return 'Ada';
    },
  };
}

/**
 * State is defined once and instantiated per scope: every `ScopeProvider` (or server request)
 * gets its own balance, order list, profile, and loopback Wire Protocol v5 authority.
 */
export function defineBoard(server: Server) {
  return scoped((scope) => {
    let nextId = 4;
    const orders = createQueryCollection<Order, number>({
      scope,
      getId: (order) => order.id,
      compare: (a, b) => b.qty - a.qty || a.id - b.id,
      initial: [
        { id: 1, item: 'Bolts', qty: 40, desk: 'alpha' },
        { id: 2, item: 'Nuts', qty: 25, desk: 'beta' },
        { id: 3, item: 'Washers', qty: 60, desk: 'alpha' },
      ],
    });

    // In-memory Wire Protocol v5 server peer so browser views exercise live sequenced sync
    // and optimistic rebase with zero backend dependencies.
    const peerScope = createScope();
    const serverBalance = hydratable('balance', 0, { scope: peerScope });
    let toServer: ((frame: WireFrame) => void) | undefined;
    let toClient: ((frame: WireFrame) => void) | undefined;
    const serverAdapter: WireFrameAdapter = {
      send(frame) {
        toClient?.(frame);
      },
      subscribe(onFrame) {
        toServer = onFrame;
        return () => {
          if (toServer === onFrame) toServer = undefined;
        };
      },
    };
    const frameAdapter: WireFrameAdapter = {
      send(frame) {
        toServer?.(frame);
      },
      subscribe(onFrame) {
        toClient = onFrame;
        return () => {
          if (toClient === onFrame) toClient = undefined;
        };
      },
    };
    const serverSession = createWireSession(peerScope, serverAdapter, {
      role: 'server',
      peerId: 'board-authority',
      sessionId: 'board-1',
      replayLog: new ReplayLog(32),
    });
    onScopeDispose(() => {
      serverSession.dispose();
      disposeScope(peerScope);
    }, scope);

    return {
      server,
      // Keyed, so a dehydrated snapshot and Wire v5 patches fill it before/after mount.
      balance: hydratable('balance', 0, { scope, label: 'Balance' }),
      orders,
      frameAdapter,
      /** Emits a sequenced Wire Protocol v5 credit from the in-memory authority. */
      marketCredit(amount = 250): void {
        const next = server.credit(amount);
        serverBalance.set(next);
      },
      /** Adds an order with a quantity high enough to enter the top of the list. */
      addOrder(): void {
        const id = nextId++;
        orders.insert({
          id,
          item: `Order ${id}`,
          qty: 50 + id,
          desk: id % 2 === 0 ? 'beta' : 'alpha',
        });
      },
      // Lazy: the request starts when the first component reads it.
      profile: resource((signal) => server.loadProfile(signal), { scope, lazy: true }),
    };
  });
}

export type Board = ReturnType<typeof defineBoard>;

/** What every framework entry point exports. */
export interface MountOptions {
  board: Board;
  /** Dehydrated state, as a server would send it. */
  state: Record<string, unknown>;
}
