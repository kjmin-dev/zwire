<script>
  import { useScoped, useSignal } from '@zwire/svelte';
  import { useCollectionSize, useCollectionTopK } from '@zwire/svelte/collections';
  import { useResource } from '@zwire/svelte/resource';
  import { useOptimisticAction } from '@zwire/svelte/tx';

  let { board } = $props();

  // The instance for the scope provided above this component.
  const { server, balance, orders, profile, addOrder } = useScoped(board);

  const available = useSignal(balance);
  const top = useCollectionTopK(orders, 3);
  const size = useCollectionSize(orders);
  const user = useResource(profile);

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
  <p>Signed in as <b id="profile">{user.status === 'pending' ? 'loading' : user.data}</b></p>
  <dl>
    <dt>Available balance</dt>
    <dd id="balance">{available.current}</dd>
  </dl>
  <button id="reserve" disabled={reserve.pending} onclick={() => reserve.run(150)}>
    Reserve 150
  </button>
  <button id="overdraw" onclick={() => reserve.run(100000)}>Reserve 100000</button>
  <output id="status">{reserve.pending ? 'pending' : (reserve.error?.message ?? 'ok')}</output>
  <h2>Top orders (<span id="size">{size.current}</span> total)</h2>
  <ol id="top">
    {#each top.current as order (order.id)}
      <li>{order.item} × {order.qty}</li>
    {/each}
  </ol>
  <button id="add" onclick={() => addOrder()}>Add order</button>
</main>
