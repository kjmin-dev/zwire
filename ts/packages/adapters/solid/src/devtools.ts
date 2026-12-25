import { createEffect, getOwner, onCleanup, type Accessor } from 'solid-js';
import type { ReactiveScope } from '@zwire/core';
import {
  attachDevtools,
  mountDevtools,
  type DevtoolsEvent,
  type DevtoolsHandle,
  type DevtoolsOptions,
  type GraphNode,
} from '@zwire/core/devtools';
import { useScope } from './index.ts';

export interface UseDevtoolsOptions extends DevtoolsOptions {
  scope?: ReactiveScope;
  /** When `false`, DevTools stays detached until enabled. Defaults to `true`. */
  enabled?: boolean | Accessor<boolean>;
}

export interface DevtoolsControl {
  inspectGraph(): readonly GraphNode[];
  events(): readonly DevtoolsEvent[];
  clearEvents(): void;
  toMermaid(): string;
  toDot(): string;
}

export interface DevtoolsPanelProps extends DevtoolsOptions {
  scope?: ReactiveScope;
  class?: string;
}

/** Attaches `attachDevtools` to the active scope inside a Solid reactive owner. */
export function useDevtools(options?: UseDevtoolsOptions): DevtoolsControl {
  if (!getOwner()) {
    throw new Error('[@zwire/solid] useDevtools() must be called inside a reactive owner');
  }
  const scope = options?.scope ?? useScope();
  let active: DevtoolsHandle | undefined;

  createEffect(
    () =>
      options?.enabled === undefined
        ? true
        : typeof options.enabled === 'function'
          ? options.enabled()
          : options.enabled,
    (enabled) => {
      if (!enabled) return undefined;
      const handle = attachDevtools(scope, options);
      active = handle;
      return () => {
        active = undefined;
        handle.dispose();
      };
    },
  );

  return {
    inspectGraph: () => active?.inspectGraph() ?? [],
    events: () => active?.events() ?? [],
    clearEvents: () => active?.clearEvents(),
    toMermaid: () => active?.toMermaid() ?? 'graph LR',
    toDot: () => active?.toDot() ?? 'digraph zwire {\n}',
  };
}

/** Mounts the interactive `mountDevtools` graph and event timeline panel for the active scope. */
export function DevtoolsPanel(props: DevtoolsPanelProps): HTMLDivElement {
  const scope = props.scope ?? useScope();
  const host = document.createElement('div');
  if (props.class) host.className = props.class;
  const panel = mountDevtools(host, scope, {
    maxEvents: props.maxEvents,
    includeValues: props.includeValues,
    editable: props.editable,
  });
  onCleanup(() => {
    panel.dispose();
  });
  return host;
}
