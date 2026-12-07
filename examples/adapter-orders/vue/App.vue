<script setup>
import { useScoped, useSignal } from '@zwire/vue';
import { useCollectionSize, useCollectionTopK } from '@zwire/vue/collections';
import { useResource } from '@zwire/vue/resource';
import { useOptimisticAction } from '@zwire/vue/tx';

const props = defineProps({ board: { type: Function, required: true } });

// The instance for the scope provided above this component.
const { server, balance, orders, profile, addOrder } = useScoped(props.board);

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

<template>
  <main>
    <h1>Orders</h1>
    <p>
      Signed in as
      <b id="profile">{{ user.status.value === 'pending' ? 'loading' : user.data.value }}</b>
    </p>
    <dl>
      <dt>Available balance</dt>
      <dd id="balance">{{ available }}</dd>
    </dl>
    <button id="reserve" :disabled="reserve.pending.value" @click="reserve.run(150)">
      Reserve 150
    </button>
    <button id="overdraw" @click="reserve.run(100000)">Reserve 100000</button>
    <output id="status">
      {{ reserve.pending.value ? 'pending' : (reserve.error.value?.message ?? 'ok') }}
    </output>
    <h2>Top orders (<span id="size">{{ size }}</span> total)</h2>
    <ol id="top">
      <li v-for="order in top" :key="order.id">{{ order.item }} × {{ order.qty }}</li>
    </ol>
    <button id="add" @click="addOrder()">Add order</button>
  </main>
</template>
