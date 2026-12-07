import { createMemo, type Accessor } from 'solid-js';
import type { Resource } from '@zwire/core/resource';
import { useSignal, type HookOptions, type MaybeAccessor } from './index.ts';
import { snapshot, type ResourceSnapshot } from './resource-view.ts';

export type { ResourceSnapshot } from './resource-view.ts';

/** A resource's current state as accessors, plus its actions. */
export interface ResourceView<T> {
  readonly status: Accessor<ResourceSnapshot<T>['status']>;
  /** The last successful value; kept while refreshing and after an error. */
  readonly data: Accessor<T | undefined>;
  readonly error: Accessor<unknown>;
  /** True while the first load or a refresh is in flight. */
  readonly pending: Accessor<boolean>;
  readonly refetch: () => void;
  readonly mutate: (next: T | ((prev: T | undefined) => T)) => void;
}

function read<T>(resource: MaybeAccessor<Resource<T>>): Resource<T> {
  return typeof resource === 'function' ? resource() : resource;
}

/** Reads a resource without suspending. Pass an accessor to follow a resource that changes. */
export function useResource<T>(
  resource: MaybeAccessor<Resource<T>>,
  options?: HookOptions,
): ResourceView<T> {
  const state = useSignal(() => read(resource).state, options);
  const view = createMemo(() => snapshot(state()));
  const status = createMemo(() => view().status);
  const data = createMemo(() => view().data);
  const error = createMemo(() => view().error);
  const pending = createMemo(() => view().pending);
  return {
    status,
    data,
    error,
    pending,
    refetch: () => read(resource).refetch(),
    mutate: (next) => read(resource).mutate(next),
  };
}

/**
 * Reads a resource through Solid's async boundaries: readers under `<Loading>` show its fallback
 * during the initial load, a load error reaches the nearest `<Errored>`, and the last value stays
 * visible while refreshing.
 */
export function useSuspenseResource<T>(
  resource: MaybeAccessor<Resource<T>>,
  options?: HookOptions,
): Accessor<T> {
  const state = useSignal(() => read(resource).state, options);
  return createMemo<T>(() => {
    const current = state();
    switch (current.status) {
      case 'pending': {
        const active = read(resource);
        // Solid treats a promise-returning memo as not ready until it settles.
        return current.promise.then(() => active.read());
      }
      case 'error':
        throw current.error;
      case 'disposed':
        throw new Error('[@zwire/solid] useSuspenseResource() received a disposed resource');
      default:
        return current.value;
    }
  });
}
