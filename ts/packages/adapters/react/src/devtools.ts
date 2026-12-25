'use client';

import {
  createElement,
  useEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type ReactElement,
} from 'react';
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
  enabled?: boolean;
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
  className?: string;
  style?: CSSProperties;
}

/** Attaches `attachDevtools` to the active scope while this component is mounted. */
export function useDevtools(options?: UseDevtoolsOptions): DevtoolsControl {
  const provided = useScope();
  const scope = options?.scope ?? provided;
  const enabled = options?.enabled ?? true;
  const maxEvents = options?.maxEvents;
  const includeValues = options?.includeValues;
  const editable = options?.editable;
  const activeRef = useRef<DevtoolsHandle | undefined>(undefined);

  useEffect(() => {
    if (!enabled) return undefined;
    const handle = attachDevtools(scope, { maxEvents, includeValues, editable });
    activeRef.current = handle;
    return () => {
      activeRef.current = undefined;
      handle.dispose();
    };
  }, [scope, enabled, maxEvents, includeValues, editable]);

  return useMemo<DevtoolsControl>(
    () => ({
      inspectGraph: () => activeRef.current?.inspectGraph() ?? [],
      events: () => activeRef.current?.events() ?? [],
      clearEvents: () => activeRef.current?.clearEvents(),
      toMermaid: () => activeRef.current?.toMermaid() ?? 'graph LR',
      toDot: () => activeRef.current?.toDot() ?? 'digraph zwire {\n}',
    }),
    [],
  );
}

/** Mounts the interactive `mountDevtools` graph and event timeline panel for the active scope. */
export function DevtoolsPanel(props: DevtoolsPanelProps): ReactElement {
  const provided = useScope();
  const scope = props.scope ?? provided;
  const [host, setHost] = useState<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!host) return undefined;
    const panel = mountDevtools(host, scope, {
      maxEvents: props.maxEvents,
      includeValues: props.includeValues,
      editable: props.editable,
    });
    return () => {
      panel.dispose();
    };
  }, [host, scope, props.maxEvents, props.includeValues, props.editable]);

  return createElement('div', {
    ref: setHost,
    className: props.className,
    style: props.style,
  });
}
