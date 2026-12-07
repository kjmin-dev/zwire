import { scoped } from '@zwire/core';
import { createQueryCollection } from '@zwire/core/collections';
import { hydratable } from '@zwire/core/protocol';
import { resource } from '@zwire/core/resource';

export interface Order {
  id: number;
  item: string;
  qty: number;
}

/** The backend each view talks to. The smoke test swaps in its own to control timing. */
export interface Server {
  /** Reserves funds and resolves with the new authoritative balance. */
  reserve(amount: number, signal: AbortSignal): Promise<number>;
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
    async loadProfile(signal) {
      await wait(signal);
      return 'Ada';
    },
  };
}

/**
 * State is defined once and instantiated per scope: every `ScopeProvider` (or server request)
 * gets its own balance, order list and profile.
 */
export function defineBoard(server: Server) {
  return scoped((scope) => {
    let nextId = 4;
    const orders = createQueryCollection<Order, number>({
      scope,
      getId: (order) => order.id,
      compare: (a, b) => b.qty - a.qty || a.id - b.id,
      initial: [
        { id: 1, item: 'Bolts', qty: 40 },
        { id: 2, item: 'Nuts', qty: 25 },
        { id: 3, item: 'Washers', qty: 60 },
      ],
    });
    return {
      server,
      // Keyed, so a dehydrated snapshot fills it before the first read.
      balance: hydratable('balance', 0, { scope }),
      orders,
      /** Adds an order with a quantity high enough to enter the top of the list. */
      addOrder(): void {
        const id = nextId++;
        orders.insert({ id, item: `Order ${id}`, qty: 50 + id });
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
