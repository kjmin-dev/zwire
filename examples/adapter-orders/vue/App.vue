<script setup>
import { ref } from 'vue';
import { useScoped, useSignal } from '@zwire/vue';
import {
  useCollectionAggregate,
  useCollectionGroupBy,
  useCollectionSize,
  useCollectionTopK,
} from '@zwire/vue/collections';
import { DevtoolsPanel } from '@zwire/vue/devtools';
import { useWireSession } from '@zwire/vue/protocol';
import { useResource } from '@zwire/vue/resource';
import { useOptimisticAction } from '@zwire/vue/tx';

const props = defineProps({ board: { type: Function, required: true } });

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
const showDevtools = ref(false);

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
      · Wire v5: <b id="session-state">{{ session.state.value }}</b> (seq
      <span id="session-seq">{{ String(session.lastAppliedSeq.value) }}</span
      >)
    </p>
    <dl>
      <dt>Available balance</dt>
      <dd id="balance">{{ available }}</dd>
    </dl>
    <button id="reserve" :disabled="reserve.pending.value" @click="reserve.run(150)">
      Reserve 150
    </button>
    <button id="overdraw" @click="reserve.run(100000)">Reserve 100000</button>
    <button id="market-push" @click="marketCredit(250)">Market +250</button>
    <output id="status">
      {{ reserve.pending.value ? 'pending' : (reserve.error.value?.message ?? 'ok') }}
    </output>
    <h2>Top orders (<span id="size">{{ size }}</span> total)</h2>
    <p>
      Units: <span id="total-qty">{{ totalQty }}</span> · Desks:
      <span id="desks"
        >alpha:{{ byDesk.get('alpha')?.length ?? 0 }}|beta:{{
          byDesk.get('beta')?.length ?? 0
        }}</span
      >
    </p>
    <ol id="top">
      <li v-for="order in top" :key="order.id">{{ order.item }} × {{ order.qty }}</li>
    </ol>
    <button id="add" @click="addOrder()">Add order</button>
    <button id="toggle-devtools" @click="showDevtools = !showDevtools">Toggle DevTools</button>
    <section id="devtools-host">
      <DevtoolsPanel v-if="showDevtools" include-values editable />
    </section>
  </main>
</template>
