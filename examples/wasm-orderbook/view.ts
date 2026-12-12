import { createElement as h, useState, type SubmitEvent } from 'react';
import { createRoot } from 'react-dom/client';
import { computed, createScope, disposeScope } from '@zwire/core';
import { mountDevtools } from '@zwire/core/devtools';
import { ScopeProvider, useSignal } from '@zwire/react';
import { useOptimisticLayer } from '@zwire/react/tx';
import { hydratable } from '@zwire/core/protocol';
import { connectWasm } from '@zwire/core/protocol/wasm';

import type { OrderBook } from './dist/engine.js';

export function mountBook(
  container: Element,
  engine: OrderBook,
  inspector?: HTMLElement,
): () => void {
  const scope = createScope();
  const peer = engine.connect(crypto.randomUUID());
  let connection: ReturnType<typeof connectWasm> | undefined;
  try {
    if (inspector) mountDevtools(inspector, scope, { includeValues: true, maxEvents: 128 });
    connection = connectWasm(scope, peer);
    const balance = hydratable('balance', 0, { scope, label: 'Balance' });
    const best = hydratable('best', 0, { scope, label: 'Best bid' });
    const note = hydratable('note', '', { scope, label: 'Desk note' });
    const lots = computed(() => Math.floor(balance.get() / best.get()), {
      scope,
      label: 'Buying power',
    });

    function Book() {
      const available = useSignal(balance);
      const bid = useSignal(best);
      const power = useSignal(lots);
      // One optimistic layer owned by this component; unmounting reverts it.
      const reservation = useOptimisticLayer();
      const [ack, setAck] = useState('');
      return h(
        'main',
        null,
        h('div', { className: 'eyebrow' }, 'ZWIRE   /   RUST WASM + REACT'),
        h('h1', null, 'Live order book'),
        h(
          'dl',
          null,
          h('dt', null, 'Best bid'),
          h('dd', { id: 'best' }, bid),
          h('dt', null, 'Available balance'),
          h('dd', { id: 'balance' }, available),
          h('dt', null, 'Buying power · lots'),
          h('dd', { id: 'power' }, power),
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
          h('label', null, 'Desk note ', h('input', { name: 'note', placeholder: 'e.g. Desk A' })),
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
