import { createElement as h, useState, type SubmitEvent } from 'react';
import { createRoot } from 'react-dom/client';
import { createScope, disposeScope } from '@zwire/core';
import { ScopeProvider, useSignal } from '@zwire/react';
import { useOptimisticLayer } from '@zwire/react/tx';
import { hydratable } from '@zwire/core/protocol';
import { connectWasm } from '@zwire/core/protocol/wasm';

import type { OrderBook } from './dist/engine.js';

export function mountBook(container: Element, engine: OrderBook): () => void {
  const scope = createScope();
  const peer = engine.connect(crypto.randomUUID());
  let connection: ReturnType<typeof connectWasm> | undefined;
  try {
    connection = connectWasm(scope, peer);
    const balance = hydratable('balance', 0, { scope });
    const best = hydratable('best', 0, { scope });
    const note = hydratable('note', '', { scope });

    function Book() {
      const available = useSignal(balance);
      const bid = useSignal(best);
      // One optimistic layer owned by this component; unmounting reverts it.
      const reservation = useOptimisticLayer();
      const [ack, setAck] = useState('');
      return h(
        'main',
        null,
        h('h1', null, 'Live order book'),
        h(
          'dl',
          null,
          h('dt', null, 'Best bid'),
          h('dd', { id: 'best' }, bid),
          h('dt', null, 'Available balance'),
          h('dd', { id: 'balance' }, available),
        ),
        h(
          'button',
          {
            id: 'hold',
            onClick() {
              if (reservation.active) reservation.revert();
              else reservation.update(balance, (value) => value - 150);
            },
          },
          reservation.active ? 'Release reservation' : 'Reserve 150',
        ),
        h(
          'button',
          {
            id: 'market',
            onClick() {
              // Push notification registered by connectWasm delivers commits automatically.
              engine.updateMarket();
            },
          },
          'Apply market update',
        ),
        h(
          'form',
          {
            onSubmit(event: SubmitEvent<HTMLFormElement>) {
              event.preventDefault();
              const input = event.currentTarget.elements.namedItem('note') as HTMLInputElement;
              note.set(input.value);
              setAck(engine.note());
            },
          },
          h('label', null, 'Desk note ', h('input', { name: 'note' })),
          h('button', { type: 'submit' }, 'Save in Rust'),
        ),
        h('output', { id: 'ack' }, ack),
      );
    }

    const root = createRoot(container);
    root.render(h(ScopeProvider, { scope }, h(Book)));
    return () => {
      root.unmount();
      connection?.dispose();
      disposeScope(scope);
      peer.free();
    };
  } catch (err) {
    connection?.dispose();
    disposeScope(scope);
    peer.free();
    throw err;
  }
}
