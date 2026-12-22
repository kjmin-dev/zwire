import {
  defineComponent,
  getCurrentInstance,
  getCurrentScope,
  hasInjectionContext,
  inject,
  onMounted,
  onScopeDispose,
  provide,
  toRaw,
  toValue,
  type DefineSetupFnComponent,
  type InjectionKey,
  type MaybeRefOrGetter,
} from 'vue';
import {
  createChildScope,
  createScope,
  defaultScope,
  disposeScope,
  onScopeDispose as onParentDispose,
  type ReactiveScope,
  type ScopeMode,
  type Scoped,
} from '@zwire/core';

/** Options shared by every composable; `scope` overrides the provided scope. */
export interface HookOptions {
  scope?: ReactiveScope;
}

export interface ScopeProviderProps {
  /** Scope to provide. When omitted the provider creates one and disposes it on unmount. */
  scope?: ReactiveScope;
  /** Mode of the scope the provider creates; defaults to the mode of the enclosing scope. */
  mode?: ScopeMode;
}

/** Injection key carrying the active `ReactiveScope`; usable with `app.provide(ScopeKey, scope)`. */
export const ScopeKey: InjectionKey<ReactiveScope> = /* @__PURE__ */ Symbol('zwire.scope');

const SCOPE_GET: InjectionKey<(() => ReactiveScope) | undefined> = /* @__PURE__ */ Symbol();

/** Throws unless a Vue effect scope is active, so reactivity can never be silently lost. */
export function assertEffectScope(name: string): void {
  if (!getCurrentScope()) {
    throw new Error(`[@zwire/vue] ${name}() must be called inside setup() or an effect scope`);
  }
}

function ownScope(parent: ReactiveScope, mode: ScopeMode | undefined): ReactiveScope {
  const effectiveMode = mode ?? parent.mode;
  if (effectiveMode === 'ssr' && parent === defaultScope) {
    // Vue SSR does not run onScopeDispose(); keep top-level SSR scopes detached from defaultScope.
    return createScope({ mode: 'ssr' });
  }
  const child = createChildScope(parent, { mode: effectiveMode, detached: true });
  let unlink: (() => void) | undefined;
  const link = (): void => {
    unlink = onParentDispose(() => disposeScope(child), parent);
  };
  // Server rendering never mounts or disposes, so the parent must not hold the child until then.
  const instance = getCurrentInstance();
  if (instance !== null && !instance.isMounted) onMounted(link);
  else link();
  onScopeDispose(() => {
    unlink?.();
    disposeScope(child);
  });
  return child;
}

/**
 * Provides `scope` to every descendant of the current component (call inside `setup()`). Without
 * a scope it creates one bound to the enclosing scope and disposes it with the component.
 */
export function provideScope(scope?: ReactiveScope, options?: { mode?: ScopeMode }): ReactiveScope {
  assertEffectScope('provideScope');
  const raw = scope !== undefined ? toRaw(scope) : undefined;
  if (raw?.disposed) throw new Error('[@zwire/vue] provideScope() received a disposed scope');
  const active = raw ?? ownScope(useScope(), options?.mode);
  provide(ScopeKey, active);
  provide(SCOPE_GET, undefined);
  return active;
}

export const ScopeProvider: DefineSetupFnComponent<ScopeProviderProps> =
  /* @__PURE__ */ defineComponent(
    (props: ScopeProviderProps, { slots }) => {
      const parent = useScope();
      let owned: ReactiveScope | undefined;
      onScopeDispose(() => {
        if (owned) disposeScope(owned);
      });
      const active = (): ReactiveScope => {
        const given = props.scope !== undefined ? toRaw(props.scope) : undefined;
        if (given === undefined) {
          if (owned === undefined || owned.disposed) {
            owned = ownScope(parent, props.mode);
          }
          return owned;
        }
        if (owned !== undefined) {
          const old = owned;
          owned = undefined;
          disposeScope(old);
        }
        if (given.disposed) throw new Error('[@zwire/vue] ScopeProvider received a disposed scope');
        return given;
      };
      provide(ScopeKey, active());
      provide(SCOPE_GET, active);
      return () => slots.default?.();
    },
    { name: 'ScopeProvider', props: ['scope', 'mode'] },
  );

export function scopeSource(override?: ReactiveScope): MaybeRefOrGetter<ReactiveScope> {
  if (override !== undefined) return toRaw(override);
  if (!hasInjectionContext()) return defaultScope;
  const getter = inject(SCOPE_GET, undefined);
  if (getter !== undefined) return () => toRaw(getter());
  return toRaw(inject(ScopeKey, defaultScope));
}

/** The provided scope, or `defaultScope` outside an injection context. */
export function useScope(): ReactiveScope {
  return toRaw(toValue(scopeSource()));
}

/** The instance of a `scoped()` definition for the active scope. */
export function useScoped<T>(definition: Scoped<T>, options?: HookOptions): T {
  return definition(toRaw(toValue(scopeSource(options?.scope))));
}
