import { createComponent, createSignal, type Element as SolidElement } from 'solid-js';
import { insert, render } from '@solidjs/web';
import { ScopeProvider, useScoped, useSignal } from '@zwire/solid';
import {
  useCollectionAggregate,
  useCollectionGroupBy,
  useCollectionSize,
  useCollectionTopK,
} from '@zwire/solid/collections';
import { DevtoolsPanel } from '@zwire/solid/devtools';
import { HydrationBoundary, useWireSession } from '@zwire/solid/protocol';
import { useResource } from '@zwire/solid/resource';
import { useOptimisticAction } from '@zwire/solid/tx';
import { type Board, type MountOptions } from '../shared/model.ts';

type Child = string | Node | (() => unknown);

/** A minimal element helper so the example needs no JSX compiler: function children are reactive. */
function el(
  tag: string,
  props: Record<string, unknown> | null,
  ...children: Child[]
): HTMLElement {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(props ?? {})) {
    if (name === 'onClick') node.addEventListener('click', value as EventListener);
    else if (typeof value === 'function') {
      // Reactive attribute: an inserted effect keeps the property in sync.
      insert(node, () => {
        (node as unknown as Record<string, unknown>)[name] = (value as () => unknown)();
        return undefined;
      });
    } else node.setAttribute(name, String(value));
  }
  // One insert owns the element's content, so several children go in as a single array.
  insert(node, children.length === 1 ? children[0] : children);
  return node;
}

function App(props: { board: Board }): SolidElement {
  // The instance for the scope provided above this component.
  const { server, balance, orders, profile, frameAdapter, marketCredit, addOrder } = useScoped(
    props.board,
  );

  const available = useSignal(balance);
  const top = useCollectionTopK(orders, 3);
  const size = useCollectionSize(orders);
  const totalQty = useCollectionAggregate(orders, (items) =>
    items.reduce((sum, order) => sum + order.qty, 0),
  );
  const byDesk = useCollectionGroupBy(orders, (order) => order.desk);
  const session = useWireSession(frameAdapter, { role: 'client' });
  const user = useResource(profile);
  const [showDevtools, setShowDevtools] = createSignal(false);

  // One optimistic layer per call: reverted if the server refuses, settled with its answer.
  const reserve = useOptimisticAction(
    (tx, amount: number) => {
      tx.update(balance, (value) => value - amount);
      return server.reserve(amount, tx.signal);
    },
    { settle: (next) => balance.set(next) },
  );

  return el(
    'main',
    null,
    el('h1', null, 'Orders'),
    el(
      'p',
      null,
      'Signed in as ',
      el('b', { id: 'profile' }, () => (user.status() === 'pending' ? 'loading' : user.data())),
      ' · Wire v5: ',
      el('b', { id: 'session-state' }, session.state),
      ' (seq ',
      el('span', { id: 'session-seq' }, () => String(session.lastAppliedSeq())),
      ')',
    ),
    el('dl', null, el('dt', null, 'Available balance'), el('dd', { id: 'balance' }, available)),
    el(
      'button',
      { id: 'reserve', disabled: reserve.pending, onClick: () => reserve.run(150) },
      'Reserve 150',
    ),
    el('button', { id: 'overdraw', onClick: () => reserve.run(100000) }, 'Reserve 100000'),
    el('button', { id: 'market-push', onClick: () => marketCredit(250) }, 'Market +250'),
    el('output', { id: 'status' }, () =>
      reserve.pending() ? 'pending' : ((reserve.error() as Error | undefined)?.message ?? 'ok'),
    ),
    el('h2', null, 'Top orders (', el('span', { id: 'size' }, size), ' total)'),
    el(
      'p',
      null,
      'Units: ',
      el('span', { id: 'total-qty' }, () => String(totalQty())),
      ' · Desks: ',
      el(
        'span',
        { id: 'desks' },
        () =>
          `alpha:${byDesk().get('alpha')?.length ?? 0}|beta:${byDesk().get('beta')?.length ?? 0}`,
      ),
    ),
    el('ol', { id: 'top' }, () =>
      top().map((order) => el('li', null, `${order.item} × ${order.qty}`)),
    ),
    el('button', { id: 'add', onClick: () => addOrder() }, 'Add order'),
    el(
      'button',
      { id: 'toggle-devtools', onClick: () => setShowDevtools((open) => !open) },
      'Toggle DevTools',
    ),
    el('section', { id: 'devtools-host' }, () =>
      showDevtools() ? createComponent(DevtoolsPanel, { includeValues: true, editable: true }) : '',
    ),
  );
}

export function mount(container: Element, { board, state }: MountOptions): () => void {
  // Without a `scope` prop the provider creates a scope and disposes it with its owner.
  return render(
    () =>
      createComponent(ScopeProvider, {
        get children() {
          return createComponent(HydrationBoundary, {
            state,
            get children() {
              return createComponent(App, { board });
            },
          });
        },
      }),
    container,
  );
}

export { createServer, defineBoard } from '../shared/model.ts';
