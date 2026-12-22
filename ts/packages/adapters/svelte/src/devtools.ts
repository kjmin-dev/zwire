import { onDestroy } from 'svelte';
import { effect, type ReactiveScope } from '@zwire/core';
import {
  attachDevtools,
  mountDevtools,
  type DevtoolsEvent,
  type DevtoolsHandle,
  type DevtoolsOptions,
  type GraphNode,
} from '@zwire/core/devtools';
import { useScope, type MaybeGetter } from './index.ts';

export interface UseDevtoolsOptions extends DevtoolsOptions {
  scope?: ReactiveScope;
  /** When `false`, DevTools stays detached. Defaults to `true`. */
  enabled?: MaybeGetter<boolean>;
}

export interface DevtoolsControl {
  inspectGraph(): readonly GraphNode[];
  events(): readonly DevtoolsEvent[];
  clearEvents(): void;
  toMermaid(): string;
  toDot(): string;
}

export interface DevtoolsActionOptions extends DevtoolsOptions {
  scope?: ReactiveScope;
}

/** Attaches `attachDevtools` to the active scope during component initialization. */
export function useDevtools(options?: UseDevtoolsOptions): DevtoolsControl {
  const scope = options?.scope ?? useScope();
  let active: DevtoolsHandle | undefined;
  let currentEnabled = false;

  const sync = (): void => {
    const enabled =
      options?.enabled === undefined
        ? true
        : typeof options.enabled === 'function'
          ? options.enabled()
          : options.enabled;
    if (enabled === currentEnabled) return;
    currentEnabled = enabled;
    active?.dispose();
    active = undefined;
    if (enabled) {
      active = attachDevtools(scope, options);
    }
  };

  const stop = effect(sync, { scope });
  try {
    onDestroy(() => {
      stop();
      active?.dispose();
      active = undefined;
    });
  } catch {
    stop();
    active?.dispose();
    active = undefined;
    throw new Error('[@zwire/svelte] useDevtools() must be called during component initialization');
  }

  return {
    inspectGraph: () => active?.inspectGraph() ?? [],
    events: () => active?.events() ?? [],
    clearEvents: () => active?.clearEvents(),
    toMermaid: () => active?.toMermaid() ?? 'graph LR',
    toDot: () => active?.toDot() ?? 'digraph zwire {\n}',
  };
}

/** Svelte action (`use:devtoolsAction={options}`) mounting `mountDevtools` into an element. */
export function devtoolsAction(
  node: HTMLElement,
  options?: DevtoolsActionOptions,
): { update(next?: DevtoolsActionOptions): void; destroy(): void } {
  let opts = options;
  let panel = mountDevtools(node, opts?.scope ?? useScope(), opts);
  return {
    update(next?: DevtoolsActionOptions) {
      panel.dispose();
      opts = next;
      panel = mountDevtools(node, opts?.scope ?? useScope(), opts);
    },
    destroy() {
      panel.dispose();
    },
  };
}
