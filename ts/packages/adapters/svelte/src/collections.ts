import type { ReadableSignal } from '@zwire/core';
import {
  createAggregate,
  createGroupBy,
  type AggregateOptions,
  type GroupByOptions,
  type QueryCollection,
} from '@zwire/core/collections';
import { useSignal, type HookOptions, type MaybeGetter, type SignalRef } from './index.ts';

export interface CollectionViewOptions<T> extends HookOptions {
  /** Per-view filter, fixed for the lifetime of the hook. */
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

function read<V>(value: MaybeGetter<V>): V {
  return typeof value === 'function' ? (value as () => V)() : value;
}

/**
 * Keeps the view built for the latest arguments. The ref resolves its source on every read, and
 * only unfiltered Top-K views are cached by core, so without this each read would build a view.
 */
function latest<A extends readonly unknown[], S>(build: (...args: A) => S): (...args: A) => S {
  let lastArgs: A | undefined;
  let lastView: S;
  return (...args) => {
    if (lastArgs === undefined || args.some((arg, i) => !Object.is(arg, lastArgs![i]))) {
      lastView = build(...args);
      lastArgs = args;
    }
    return lastView;
  };
}

/** The first `k` rows in sort order. */
export function useCollectionTopK<T>(
  collection: MaybeGetter<TopKSource<T>>,
  k: MaybeGetter<number>,
  options?: CollectionViewOptions<T>,
): SignalRef<readonly T[]> {
  const view = options?.filter === undefined ? undefined : { filter: options.filter };
  const build = latest((source: TopKSource<T>, count: number) => source.topK(count, view));
  return useSignal(() => build(read(collection), read(k)), options);
}

/** The window of `limit` rows starting at `offset` in sort order. */
export function useCollectionRange<T>(
  collection: MaybeGetter<RangeSource<T>>,
  offset: MaybeGetter<number>,
  limit: MaybeGetter<number>,
  options?: CollectionViewOptions<T>,
): SignalRef<readonly T[]> {
  const view = options?.filter === undefined ? undefined : { filter: options.filter };
  const build = latest((source: RangeSource<T>, from: number, count: number) =>
    source.range(from, count, view),
  );
  return useSignal(() => build(read(collection), read(offset), read(limit)), options);
}

/** One row by id; updates only when that row changes. Pass a getter for a changing id. */
export function useCollectionItem<T, K>(
  collection: MaybeGetter<ItemSource<T, K>>,
  id: K | (() => K),
  options?: HookOptions,
): SignalRef<T | undefined> {
  const build = latest((source: ItemSource<T, K>, key: K) => source.getSignal(key));
  return useSignal(
    () => build(read(collection), typeof id === 'function' ? (id as () => K)() : id),
    options,
  );
}

/** Whether a row with `id` exists; updates only when membership changes. */
export function useCollectionHas<K>(
  collection: MaybeGetter<HasSource<K>>,
  id: K | (() => K),
  options?: HookOptions,
): SignalRef<boolean> {
  const build = latest((source: HasSource<K>, key: K) => source.hasSignal(key));
  return useSignal(
    () => build(read(collection), typeof id === 'function' ? (id as () => K)() : id),
    options,
  );
}

/** The number of rows. */
export function useCollectionSize(
  collection: MaybeGetter<SizeSource>,
  options?: HookOptions,
): SignalRef<number> {
  return useSignal(() => read(collection).sizeSignal, options);
}

/** The number of rows matching the collection's index filter. */
export function useCollectionIndexedSize(
  collection: MaybeGetter<IndexedSizeSource>,
  options?: HookOptions,
): SignalRef<number> {
  return useSignal(() => read(collection).indexedSizeSignal, options);
}

/** Any collection supporting `createAggregate` / `createGroupBy` (`QueryCollection`, `TransactionalCollection`). */
export type AggregateSource<T> = Pick<QueryCollection<T, any>, 'range'>;

/** Reactive aggregate derived over all indexed rows of a collection. */
export function useCollectionAggregate<T, A>(
  collection: MaybeGetter<AggregateSource<T>>,
  reducer: (items: readonly T[]) => A,
  options?: AggregateOptions<A>,
): SignalRef<A> {
  const build = latest((source: AggregateSource<T>) => createAggregate(source, reducer, options));
  return useSignal(() => build(read(collection)), options);
}

/** Reactive grouping of all indexed rows of a collection, preserving sort order per group. */
export function useCollectionGroupBy<T, G>(
  collection: MaybeGetter<AggregateSource<T>>,
  keyOf: (item: T) => G,
  options?: GroupByOptions<T, G>,
): SignalRef<ReadonlyMap<G, readonly T[]>> {
  const build = latest((source: AggregateSource<T>) => createGroupBy(source, keyOf, options));
  return useSignal(() => build(read(collection)), options);
}
