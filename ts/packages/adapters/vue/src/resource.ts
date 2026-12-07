import { computed, toRaw, toValue, type ComputedRef, type MaybeRefOrGetter } from 'vue';
import type { Resource } from '@zwire/core/resource';
import { useSignal } from './index.ts';
import { assertEffectScope, type HookOptions } from './context.ts';
import { snapshot, type ResourceSnapshot } from './resource-view.ts';

export type { ResourceSnapshot } from './resource-view.ts';

/** A resource's current state as refs, plus its actions. */
export interface ResourceView<T> {
  readonly status: ComputedRef<ResourceSnapshot<T>['status']>;
  /** The last successful value; kept while refreshing and after an error. */
  readonly data: ComputedRef<T | undefined>;
  readonly error: ComputedRef<unknown>;
  /** True while the first load or a refresh is in flight. */
  readonly pending: ComputedRef<boolean>;
  readonly refetch: () => void;
  readonly mutate: (next: T | ((prev: T | undefined) => T)) => void;
}

/** Reads a resource as refs. Pass a getter to follow a resource that changes. */
export function useResource<T>(
  resource: MaybeRefOrGetter<Resource<T>>,
  options?: HookOptions,
): ResourceView<T> {
  assertEffectScope('useResource');
  const state = useSignal(() => toRaw(toValue(resource)).state, options);
  const view = computed(() => snapshot(state.value));
  return {
    status: computed(() => view.value.status),
    data: computed(() => view.value.data),
    error: computed(() => view.value.error),
    pending: computed(() => view.value.pending),
    refetch: () => toRaw(toValue(resource)).refetch(),
    mutate: (next) => toRaw(toValue(resource)).mutate(next),
  };
}
