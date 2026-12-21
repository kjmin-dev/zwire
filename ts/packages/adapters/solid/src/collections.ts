import type { Accessor } from 'solid-js';
import type { ReadableSignal } from '@zwire/core';
import {
  createAggregate,
  createGroupBy,
  type AggregateOptions,
  type GroupByOptions,
  type QueryCollection,
} from '@zwire/core/collections';
import { useSignal, type HookOptions, type MaybeAccessor } from './index.ts';

export interface CollectionViewOptions<T> extends HookOptions {
  /** Per-view filter, fixed for the lifetime of the primitive. */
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

function read<V>(value: MaybeAccessor<V>): V {
  return typeof value === 'function' ? (value as Accessor<V>)() : value;
}

/** The first `k` rows in sort order. */
export function useCollectionTopK<T>(
  collection: MaybeAccessor<TopKSource<T>>,
  k: MaybeAccessor<number>,
  options?: CollectionViewOptions<T>,
): Accessor<readonly T[]> {
  const view = options?.filter === undefined ? undefined : { filter: options.filter };
  return useSignal(() => read(collection).topK(read(k), view), options);
}

/** The window of `limit` rows starting at `offset` in sort order. */
export function useCollectionRange<T>(
  collection: MaybeAccessor<RangeSource<T>>,
  offset: MaybeAccessor<number>,
  limit: MaybeAccessor<number>,
  options?: CollectionViewOptions<T>,
): Accessor<readonly T[]> {
  const view = options?.filter === undefined ? undefined : { filter: options.filter };
  return useSignal(() => read(collection).range(read(offset), read(limit), view), options);
}

/** One row by id; updates only when that row changes. Pass an accessor for a changing id. */
export function useCollectionItem<T, K>(
  collection: MaybeAccessor<ItemSource<T, K>>,
  id: K | Accessor<K>,
  options?: HookOptions,
): Accessor<T | undefined> {
  return useSignal(
    () => read(collection).getSignal(typeof id === 'function' ? (id as Accessor<K>)() : id),
    options,
  );
}

/** Whether a row with `id` exists; updates only when membership changes. */
export function useCollectionHas<K>(
  collection: MaybeAccessor<HasSource<K>>,
  id: K | Accessor<K>,
  options?: HookOptions,
): Accessor<boolean> {
  return useSignal(
    () => read(collection).hasSignal(typeof id === 'function' ? (id as Accessor<K>)() : id),
    options,
  );
}

/** The number of rows. */
export function useCollectionSize(
  collection: MaybeAccessor<SizeSource>,
  options?: HookOptions,
): Accessor<number> {
  return useSignal(() => read(collection).sizeSignal, options);
}

/** The number of rows matching the collection's index filter. */
export function useCollectionIndexedSize(
  collection: MaybeAccessor<IndexedSizeSource>,
  options?: HookOptions,
): Accessor<number> {
  return useSignal(() => read(collection).indexedSizeSignal, options);
}

/** Any collection supporting `createAggregate` / `createGroupBy` (`QueryCollection`, `TransactionalCollection`). */
export type AggregateSource<T> = Pick<QueryCollection<T, any>, 'range'>;

/** Reactive aggregate derived over all indexed rows of a collection. */
export function useCollectionAggregate<T, A>(
  collection: MaybeAccessor<AggregateSource<T>>,
  reducer: (items: readonly T[]) => A,
  options?: AggregateOptions<A>,
): Accessor<A> {
  return useSignal(() => createAggregate(read(collection), reducer, options), options);
}

/** Reactive grouping of all indexed rows of a collection, preserving sort order per group. */
export function useCollectionGroupBy<T, G>(
  collection: MaybeAccessor<AggregateSource<T>>,
  keyOf: (item: T) => G,
  options?: GroupByOptions<T, G>,
): Accessor<ReadonlyMap<G, readonly T[]>> {
  return useSignal(() => createGroupBy(read(collection), keyOf, options), options);
}
