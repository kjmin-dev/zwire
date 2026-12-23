import {
  getBaseInstrumentation,
  needsSnapshot,
  registerScopeCleanup,
  setBaseInstrumentation,
  type ScopeImpl,
  type ScopeInstrumentation,
} from './internal.ts';
import type { Unsubscribe } from './types.ts';

const HOOK_KEYS = [
  'onCreate',
  'onWrite',
  'onStoreWrite',
  'onOptimisticLayer',
  'onCompute',
  'onFlush',
  'onError',
] as const;
type HookKey = (typeof HOOK_KEYS)[number];
type AnyFn = (...args: any[]) => void;

interface InstHub extends ScopeInstrumentation {
  readonly handlers: Record<HookKey, AnyFn[]>;
  readonly observers: ScopeInstrumentation[];
}

function syncHub(sc: ScopeImpl, hub: InstHub): void {
  let active = false;
  for (const key of HOOK_KEYS) {
    const fns = hub.handlers[key];
    if (fns.length > 0) {
      active = true;
      (hub as Record<HookKey, AnyFn | undefined>)[key] = (...args: unknown[]) => {
        for (const fn of fns.slice()) fn(...args);
      };
    } else {
      hub[key] = undefined;
    }
  }
  setBaseInstrumentation(sc, active ? hub : undefined);
}

export function registerInstrumentation(sc: ScopeImpl, hooks: ScopeInstrumentation): Unsubscribe {
  if (sc.disposed) return () => {};
  let hub = getBaseInstrumentation(sc) as InstHub | undefined;
  if (!hub) {
    const h = {} as Record<HookKey, AnyFn[]>;
    for (const k of HOOK_KEYS) h[k] = [];
    const observers: ScopeInstrumentation[] = [];
    hub = {
      handlers: h,
      observers,
      needsSnapshot(s) {
        for (const o of observers) if (needsSnapshot(o, s)) return true;
        return false;
      },
    };
  }
  hub.observers.push(hooks);
  for (const key of HOOK_KEYS) {
    const fn = hooks[key] as AnyFn | undefined;
    if (fn) hub.handlers[key].push(fn);
  }
  syncHub(sc, hub);

  let active = true;
  const detach = (): void => {
    if (!active) return;
    active = false;
    unregScope();
    const cur = getBaseInstrumentation(sc) as InstHub | undefined;
    if (cur !== hub) return;
    cur.observers.splice(cur.observers.indexOf(hooks), 1);
    for (const key of HOOK_KEYS) {
      const fn = hooks[key] as AnyFn | undefined;
      if (fn) {
        const fns = cur.handlers[key];
        const i = fns.indexOf(fn);
        if (i >= 0) fns.splice(i, 1);
      }
    }
    syncHub(sc, cur);
  };
  const unregScope = registerScopeCleanup(sc, detach);
  return detach;
}
