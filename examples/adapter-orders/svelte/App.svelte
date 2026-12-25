<script>
  import { useScoped, useSignal } from '@zwire/svelte';
  import {
    useCollectionAggregate,
    useCollectionGroupBy,
    useCollectionSize,
    useCollectionTopK,
  } from '@zwire/svelte/collections';
  import DevtoolsPanel from '@zwire/svelte/DevtoolsPanel.svelte';
  import { useWireSession } from '@zwire/svelte/protocol';
  import { useResource } from '@zwire/svelte/resource';
  import { useOptimisticAction } from '@zwire/svelte/tx';

  let { board } = $props();

  // The instance for the scope provided above this component.
  const { server, balance, orders, profile, frameAdapter, marketCredit, addOrder } =
    useScoped(board);

  const available = useSignal(balance);
  const top = useCollectionTopK(orders, 3);
  const size = useCollectionSize(orders);
  const totalQty = useCollectionAggregate(orders, (items) =>
    items.reduce((sum, order) => sum + order.qty, 0),
  );
  const byDesk = useCollectionGroupBy(orders, (order) => order.desk);
  const session = useWireSession(frameAdapter, { role: 'client' });
  const user = useResource(profile);
  let showDevtools = $state(false);

  // One optimistic layer per call: reverted if the server refuses, settled with its answer.
  const reserve = useOptimisticAction(
    (tx, amount) => {
      tx.update(balance, (value) => value - amount);
      return server.reserve(amount, tx.signal);
    },
    { settle: (next) => balance.set(next) },
  );
</script>

<main>
  <h1>Orders</h1>
  <p>
    Signed in as <b id="profile">{user.status === 'pending' ? 'loading' : user.data}</b>
    · Wire v5: <b id="session-state">{session.state}</b> (seq
    <span id="session-seq">{String(session.lastAppliedSeq)}</span>)
  </p>
  <dl>
    <dt>Available balance</dt>
    <dd id="balance">{available.current}</dd>
  </dl>
  <button id="reserve" disabled={reserve.pending} onclick={() => reserve.run(150)}>
    Reserve 150
  </button>
  <button id="overdraw" onclick={() => reserve.run(100000)}>Reserve 100000</button>
  <button id="market-push" onclick={() => marketCredit(250)}>Market +250</button>
  <output id="status">{reserve.pending ? 'pending' : (reserve.error?.message ?? 'ok')}</output>
  <h2>Top orders (<span id="size">{size.current}</span> total)</h2>
  <p>
    Units: <span id="total-qty">{totalQty.current}</span> · Desks:
    <span id="desks">
      alpha:{byDesk.current.get('alpha')?.length ?? 0}|beta:{byDesk.current.get('beta')?.length ??
        0}
    </span>
  </p>
  <ol id="top">
    {#each top.current as order (order.id)}
      <li>{order.item} × {order.qty}</li>
    {/each}
  </ol>
  <button id="add" onclick={() => addOrder()}>Add order</button>
  <button id="toggle-devtools" onclick={() => (showDevtools = !showDevtools)}>
    Toggle DevTools
  </button>
  <section id="devtools-host">
    {#if showDevtools}
      <DevtoolsPanel includeValues editable />
    {/if}
  </section>
</main>
