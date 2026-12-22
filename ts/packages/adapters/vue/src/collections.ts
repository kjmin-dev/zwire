import { computed, toRaw, toValue, type MaybeRefOrGetter, type Ref } from 'vue';
import type { ReadableSignal } from '@zwire/core';
import {
  createAggregate,
  createGroupBy,
  type AggregateOptions,
  type GroupByOptions,
  type QueryCollection,
} from '@zwire/core/collections';
import { useSignal } from './index.ts';
import { assertEffectScope, type HookOptions } from './context.ts';

export interface CollectionViewOptions<T> extends HookOptions {
  /** Per-view filter, fixed for the lifetime of the composable. */
  filter?: (item: T) => boolean;
}

/** Any collection with a reactive Top-K view (`Collection`, `QueryCollection`). */
export interface TopKSource<T> {
  topK(k: number, options?: { filter?: (item: T) => boolean }): ReadableSignal<readonly T[]>;
}

/** Any collection with reactive windows (`QueryCollection`, `TransactionalCollection`). */
export interface RangeSource<T> {
  range(
    offset: number,
    limit: number,
    options?: { filter?: (item: T) => boolean },
  ): ReadableSignal<readonly T[]>;
}

/** Any collection with per-key signals (`QueryCollection`). */
export interface ItemSource<T, K> {
  getSignal(id: K): ReadableSignal<T | undefined>;
}

/** Any collection with per-key membership signals (`QueryCollection`, `TransactionalCollection`). */
export interface HasSource<K> {
  hasSignal(id: K): ReadableSignal<boolean>;
}

/** Any collection with a reactive size (`QueryCollection`, `TransactionalCollection`). */
export interface SizeSource {
  readonly sizeSignal: ReadableSignal<number>;
}

/** Any collection with a reactive indexed size (`QueryCollection`, `TransactionalCollection`). */
export interface IndexedSizeSource {
  readonly indexedSizeSignal: ReadableSignal<number>;
}

/** The first `k` rows in sort order. */
export function useCollectionTopK<T>(
  collection: MaybeRefOrGetter<TopKSource<T>>,
  k: MaybeRefOrGetter<number>,
  options?: CollectionViewOptions<T>,
): Readonly<Ref<readonly T[]>> {
  assertEffectScope('useCollectionTopK');
  const view = options?.filter === undefined ? undefined : { filter: options.filter };
  // Views are built once per argument change: only unfiltered Top-K views are cached by core.
  const signal = computed(() => toRaw(toValue(collection)).topK(toValue(k), view));
  return useSignal(signal, options);
}

/** The window of `limit` rows starting at `offset` in sort order. */
export function useCollectionRange<T>(
  collection: MaybeRefOrGetter<RangeSource<T>>,
  offset: MaybeRefOrGetter<number>,
  limit: MaybeRefOrGetter<number>,
  options?: CollectionViewOptions<T>,
): Readonly<Ref<readonly T[]>> {
  assertEffectScope('useCollectionRange');
  const view = options?.filter === undefined ? undefined : { filter: options.filter };
  const signal = computed(() =>
    toRaw(toValue(collection)).range(toValue(offset), toValue(limit), view),
  );
  return useSignal(signal, options);
}

/** One row by id; updates only when that row changes. */
export function useCollectionItem<T, K>(
  collection: MaybeRefOrGetter<ItemSource<T, K>>,
  id: MaybeRefOrGetter<K>,
  options?: HookOptions,
): Readonly<Ref<T | undefined>> {
  assertEffectScope('useCollectionItem');
  const signal = computed(() => toRaw(toValue(collection)).getSignal(toValue(id)));
  return useSignal(signal, options);
}

/** Whether a row with `id` exists; updates only when membership changes. */
export function useCollectionHas<K>(
  collection: MaybeRefOrGetter<HasSource<K>>,
  id: MaybeRefOrGetter<K>,
  options?: HookOptions,
): Readonly<Ref<boolean>> {
  assertEffectScope('useCollectionHas');
  const signal = computed(() => toRaw(toValue(collection)).hasSignal(toValue(id)));
  return useSignal(signal, options);
}

/** The number of rows. */
export function useCollectionSize(
  collection: MaybeRefOrGetter<SizeSource>,
  options?: HookOptions,
): Readonly<Ref<number>> {
  assertEffectScope('useCollectionSize');
  return useSignal(() => toRaw(toValue(collection)).sizeSignal, options);
}

/** The number of rows matching the collection's index filter. */
export function useCollectionIndexedSize(
  collection: MaybeRefOrGetter<IndexedSizeSource>,
  options?: HookOptions,
): Readonly<Ref<number>> {
  assertEffectScope('useCollectionIndexedSize');
  return useSignal(() => toRaw(toValue(collection)).indexedSizeSignal, options);
}

/** Any collection supporting `createAggregate` / `createGroupBy` (`QueryCollection`, `TransactionalCollection`). */
export type AggregateSource<T> = Pick<QueryCollection<T, any>, 'range'>;

/** Reactive aggregate derived over all indexed rows of a collection. */
export function useCollectionAggregate<T, A>(
  collection: MaybeRefOrGetter<AggregateSource<T>>,
  reducer: (items: readonly T[]) => A,
  options?: AggregateOptions<A>,
): Readonly<Ref<A>> {
  assertEffectScope('useCollectionAggregate');
  const signal = computed(() => createAggregate(toRaw(toValue(collection)), reducer, options));
  return useSignal(signal, options);
}

/** Reactive grouping of all indexed rows of a collection, preserving sort order per group. */
export function useCollectionGroupBy<T, G>(
  collection: MaybeRefOrGetter<AggregateSource<T>>,
  keyOf: (item: T) => G,
  options?: GroupByOptions<T, G>,
): Readonly<Ref<ReadonlyMap<G, readonly T[]>>> {
  assertEffectScope('useCollectionGroupBy');
  const signal = computed(() => createGroupBy(toRaw(toValue(collection)), keyOf, options));
  return useSignal(signal, options);
}
