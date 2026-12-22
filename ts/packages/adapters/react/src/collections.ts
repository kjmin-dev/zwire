'use client';

import { useMemo } from 'react';
import type { ReadableSignal } from '@zwire/core';
import {
  createAggregate,
  createGroupBy,
  type AggregateOptions,
  type GroupByOptions,
  type QueryCollection,
} from '@zwire/core/collections';
import { useSignal, type HookOptions } from './index.ts';

export interface CollectionViewOptions<T> extends HookOptions {
  /** Per-view filter. Keep it referentially stable: a new function builds a new view. */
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
  collection: TopKSource<T>,
  k: number,
  options?: CollectionViewOptions<T>,
): readonly T[] {
  const filter = options?.filter;
  const signal = useMemo(
    () => collection.topK(k, filter === undefined ? undefined : { filter }),
    [collection, k, filter],
  );
  return useSignal(signal, options);
}

/** The window of `limit` rows starting at `offset` in sort order. */
export function useCollectionRange<T>(
  collection: RangeSource<T>,
  offset: number,
  limit: number,
  options?: CollectionViewOptions<T>,
): readonly T[] {
  const filter = options?.filter;
  const signal = useMemo(
    () => collection.range(offset, limit, filter === undefined ? undefined : { filter }),
    [collection, offset, limit, filter],
  );
  return useSignal(signal, options);
}

/** One row by id; re-renders only when that row changes. */
export function useCollectionItem<T, K>(
  collection: ItemSource<T, K>,
  id: K,
  options?: HookOptions,
): T | undefined {
  const signal = useMemo(() => collection.getSignal(id), [collection, id]);
  return useSignal(signal, options);
}

/** Whether a row with `id` exists; re-renders only when membership changes. */
export function useCollectionHas<K>(
  collection: HasSource<K>,
  id: K,
  options?: HookOptions,
): boolean {
  const signal = useMemo(() => collection.hasSignal(id), [collection, id]);
  return useSignal(signal, options);
}

/** The number of rows. */
export function useCollectionSize(collection: SizeSource, options?: HookOptions): number {
  return useSignal(collection.sizeSignal, options);
}

/** The number of rows matching the collection's index filter. */
export function useCollectionIndexedSize(
  collection: IndexedSizeSource,
  options?: HookOptions,
): number {
  return useSignal(collection.indexedSizeSignal, options);
}

/** Any collection supporting `createAggregate` / `createGroupBy` (`QueryCollection`, `TransactionalCollection`). */
export type AggregateSource<T> = Pick<QueryCollection<T, any>, 'range'>;

/** Reactive aggregate derived over all indexed rows of a collection. */
export function useCollectionAggregate<T, A>(
  collection: AggregateSource<T>,
  reducer: (items: readonly T[]) => A,
  options?: AggregateOptions<A>,
): A {
  const equals = options?.equals;
  const scope = options?.scope;
  const signal = useMemo(
    () =>
      createAggregate(
        collection,
        reducer,
        equals !== undefined || scope !== undefined ? { equals, scope } : undefined,
      ),
    [collection, reducer, equals, scope],
  );
  return useSignal(signal, options);
}

/** Reactive grouping of all indexed rows of a collection, preserving sort order per group. */
export function useCollectionGroupBy<T, G>(
  collection: AggregateSource<T>,
  keyOf: (item: T) => G,
  options?: GroupByOptions<T, G>,
): ReadonlyMap<G, readonly T[]> {
  const equals = options?.equals;
  const scope = options?.scope;
  const signal = useMemo(
    () =>
      createGroupBy(
        collection,
        keyOf,
        equals !== undefined || scope !== undefined ? { equals, scope } : undefined,
      ),
    [collection, keyOf, equals, scope],
  );
  return useSignal(signal, options);
}
