'use client';

import {
  Fragment,
  createElement,
  useEffect,
  useState,
  type ReactElement,
  type ReactNode,
} from 'react';
import type { ReactiveScope } from '@zwire/core';
import { hydrate, type HydratedState } from '@zwire/core/protocol';
import { useScope, type HookOptions } from './index.ts';

export interface HydrationBoundaryProps {
  state: HydratedState | undefined;
  children?: ReactNode;
}

const APPLIED = /* @__PURE__ */ new WeakMap<ReactiveScope, WeakSet<HydratedState>>();

/** Applies `state` to `scope` unless that exact object was applied to it before. */
function hydrateOnce(scope: ReactiveScope, state: HydratedState | undefined): void {
  if (state === undefined) return;
  let seen = APPLIED.get(scope);
  if (seen === undefined) APPLIED.set(scope, (seen = new WeakSet()));
  if (seen.has(state)) return;
  seen.add(state);
  hydrate(scope, state);
}

/**
 * Hydrates the active scope from a dehydrated snapshot. The state present on the first render is
 * applied during that render, before descendants read, so the first client render matches the
 * server HTML. A different `state` object passed later is applied after commit.
 */
export function useHydrate(state: HydratedState | undefined, options?: HookOptions): void {
  const provided = useScope();
  const scope = options?.scope ?? provided;
  const [hydratedScope, setHydratedScope] = useState<ReactiveScope>(() => {
    hydrateOnce(scope, state);
    return scope;
  });
  if (hydratedScope !== scope) {
    hydrateOnce(scope, state);
    setHydratedScope(scope);
  }
  useEffect(() => {
    hydrateOnce(scope, state);
  }, [scope, state]);
}

/** Hydrates the scope provided by the enclosing `ScopeProvider` before rendering its children. */
export function HydrationBoundary(props: HydrationBoundaryProps): ReactElement {
  useHydrate(props.state);
  return createElement(Fragment, null, props.children);
}
