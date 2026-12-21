import type { ReactiveScope } from '@zwire/core';
import type { HydratedState } from '@zwire/core/protocol';
import type { Component, Snippet } from 'svelte';
import Boundary from './HydrationBoundary.svelte';

export interface HydrationBoundaryProps {
  state: HydratedState | undefined;
  scope?: ReactiveScope;
  children?: Snippet;
}

const HydrationBoundary: Component<HydrationBoundaryProps> = Boundary;
export default HydrationBoundary;
