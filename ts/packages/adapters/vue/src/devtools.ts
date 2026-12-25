import {
  defineComponent,
  h,
  ref,
  toRaw,
  toValue,
  watchEffect,
  type DefineSetupFnComponent,
  type MaybeRefOrGetter,
} from 'vue';
import type { ReactiveScope } from '@zwire/core';
import {
  attachDevtools,
  mountDevtools,
  type DevtoolsEvent,
  type DevtoolsHandle,
  type DevtoolsOptions,
  type GraphNode,
} from '@zwire/core/devtools';
import { assertEffectScope, scopeSource } from './context.ts';

export interface UseDevtoolsOptions extends DevtoolsOptions {
  scope?: ReactiveScope;
  /** When `false`, DevTools stays detached until enabled. Defaults to `true`. */
  enabled?: MaybeRefOrGetter<boolean>;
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
}

/** Attaches `attachDevtools` to the active scope inside `setup()` or an effect scope. */
export function useDevtools(options?: UseDevtoolsOptions): DevtoolsControl {
  assertEffectScope('useDevtools');
  const source = scopeSource(options?.scope);
  let active: DevtoolsHandle | undefined;

  watchEffect((onCleanup) => {
    const enabled = options?.enabled !== undefined ? toValue(options.enabled) : true;
    if (!enabled) return;
    const handle = attachDevtools(toRaw(toValue(source)), options);
    active = handle;
    onCleanup(() => {
      active = undefined;
      handle.dispose();
    });
  });

  return {
    inspectGraph: () => active?.inspectGraph() ?? [],
    events: () => active?.events() ?? [],
    clearEvents: () => active?.clearEvents(),
    toMermaid: () => active?.toMermaid() ?? 'graph LR',
    toDot: () => active?.toDot() ?? 'digraph zwire {\n}',
  };
}

/** Mounts the interactive `mountDevtools` graph and event timeline panel for the active scope. */
export const DevtoolsPanel: DefineSetupFnComponent<DevtoolsPanelProps> =
  /* @__PURE__ */ defineComponent(
    (props: DevtoolsPanelProps) => {
      const source = scopeSource(props.scope);
      const host = ref<HTMLElement | null>(null);
      watchEffect((onCleanup) => {
        const el = host.value;
        if (!el) return;
        const panel = mountDevtools(el, toRaw(toValue(source)), {
          maxEvents: props.maxEvents,
          includeValues: props.includeValues,
          editable: props.editable,
        });
        onCleanup(() => {
          panel.dispose();
        });
      });
      return () => h('div', { ref: host });
    },
    {
      name: 'DevtoolsPanel',
      props: { scope: null, maxEvents: Number, includeValues: Boolean, editable: Boolean },
    },
  );
