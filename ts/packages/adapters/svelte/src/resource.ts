import type { Resource, ResourceState } from '@zwire/core/resource';
import { useSelector, type HookOptions, type MaybeGetter, type SignalRef } from './index.ts';
import { snapshot, type ResourceSnapshot } from './resource-view.ts';

export type { ResourceSnapshot } from './resource-view.ts';

const DISPOSED_MSG = '[@zwire/svelte] useSuspenseResource() received a disposed resource';

/** A resource's current state as reactive getters, plus its actions. */
export interface ResourceView<T> {
  readonly status: ResourceSnapshot<T>['status'];
  /** The last successful value; kept while refreshing and after an error. */
  readonly data: T | undefined;
  readonly error: unknown;
  /** True while the first load or a refresh is in flight. */
  readonly pending: boolean;
  readonly refetch: () => void;
  readonly mutate: (next: T | ((prev: T | undefined) => T)) => void;
}

function read<T>(resource: MaybeGetter<Resource<T>>): Resource<T> {
  return typeof resource === 'function' ? resource() : resource;
}

function unwrap<T>(state: ResourceState<T>): T {
  if (state.status === 'error') throw state.error;
  if (state.status === 'disposed') throw new Error(DISPOSED_MSG);
  if (state.status === 'pending') throw state.promise;
  return state.value;
}

/** Reads a resource from runes code. Pass a getter to follow a resource that changes. */
export function useResource<T>(
  resource: MaybeGetter<Resource<T>>,
  options?: HookOptions,
): ResourceView<T> {
  const source = () => read(resource).state;
  const status = useSelector(source, (s) => s.status, options);
  const data = useSelector(source, (s) => snapshot(s).data, options);
  const error = useSelector(source, (s) => snapshot(s).error, options);
  const pending = useSelector(source, (s) => snapshot(s).pending, options);
  return {
    get status(): ResourceSnapshot<T>['status'] {
      return status.current;
    },
    get data(): T | undefined {
      return data.current;
    },
    get error(): unknown {
      return error.current;
    },
    get pending(): boolean {
      return pending.current;
    },
    refetch: () => read(resource).refetch(),
    mutate: (next) => read(resource).mutate(next),
  };
}

/**
 * Reads a resource for Svelte `{#await}` or async component `await`: resolves to a live
 * `SignalRef<T>` once the initial load succeeds, rejects on load failure or disposal, and retains
 * the last value while refreshing.
 */
export function useSuspenseResource<T>(
  resource: MaybeGetter<Resource<T>>,
  options?: HookOptions,
): Promise<SignalRef<T>> {
  const state = useSelector(
    () => read(resource).state,
    (s) => s,
    options,
  );
  const ref: SignalRef<T> = {
    get current(): T {
      return unwrap(state.current);
    },
  };
  const initial = read(resource).state.get();
  if (initial.status === 'pending') {
    return initial.promise.then(() => {
      unwrap(read(resource).state.get());
      return ref;
    });
  }
  return Promise.resolve().then(() => {
    unwrap(initial);
    return ref;
  });
}
