import type { ScopeImpl } from '../core/internal.ts';
import type { StatePatch } from './index.ts';

export function remember(ids: Set<string>, txId: string, limit = 256): void {
  ids.add(txId);
  if (ids.size > limit) ids.delete(ids.values().next().value!);
}

export class TransactionHistory {
  readonly sent: Set<string> = new Set();
  readonly received: Set<string> = new Set();
  readonly limit: number;

  constructor(limit = 256) {
    this.limit = Math.max(1, Math.floor(limit));
  }

  accept(patches: readonly StatePatch[]): readonly StatePatch[] {
    const fresh = patches.filter(({ txId }) => !this.sent.has(txId) && !this.received.has(txId));
    for (const txId of new Set(fresh.map((p) => p.txId))) remember(this.received, txId, this.limit);
    return fresh;
  }
}

/** Whether the write or change at hand is neither hydration nor made by the session or bridge that keeps `history`. */
export function isLocalWrite(sc: ScopeImpl, history: TransactionHistory): boolean {
  return sc._origin !== true && sc._origin !== history;
}
