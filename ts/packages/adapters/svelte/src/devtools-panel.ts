import type { ReactiveScope } from '@zwire/core';
import type { DevtoolsOptions } from '@zwire/core/devtools';
import type { Component } from 'svelte';
import Panel from './DevtoolsPanel.svelte';

export interface DevtoolsPanelProps extends DevtoolsOptions {
  scope?: ReactiveScope;
  class?: string;
}

const DevtoolsPanel: Component<DevtoolsPanelProps> = Panel;
export default DevtoolsPanel;
