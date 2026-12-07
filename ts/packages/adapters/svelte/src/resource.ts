import type { Resource } from '@zwire/core/resource';
import { useSelector, type HookOptions, type MaybeGetter } from './index.ts';
import { snapshot, type ResourceSnapshot } from './resource-view.ts';

export type { ResourceSnapshot } from './resource-view.ts';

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
