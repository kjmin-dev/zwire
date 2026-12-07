import type { StatePatch } from '../index.ts';

export type PatchListener = (patches: readonly StatePatch[]) => void;
export type ErrorReporter = (error: unknown) => void;

export function report(onError: ErrorReporter | undefined, error: unknown): void {
  if (onError) onError(error);
  else console.error(error);
}

export function decodePatches(input: unknown): StatePatch[] {
  if (!Array.isArray(input)) throw new TypeError('Expected a StatePatch array');
  for (const value of input as unknown[]) {
    if (
      !value ||
      typeof value !== 'object' ||
      Array.isArray(value) ||
      Object.keys(value).length !== 4 ||
      !Object.hasOwn(value, 'key') ||
      typeof (value as Record<string, unknown>).key !== 'string' ||
      !(value as Record<string, unknown>).key ||
      !Object.hasOwn(value, 'txId') ||
      typeof (value as Record<string, unknown>).txId !== 'string' ||
      !(value as Record<string, unknown>).txId ||
      !Object.hasOwn(value, 'origin') ||
      ((value as Record<string, unknown>).origin !== 'local' &&
        (value as Record<string, unknown>).origin !== 'remote') ||
      !Object.hasOwn(value, 'value')
    )
      throw new TypeError('Invalid StatePatch');
  }
  return input as StatePatch[];
}

export { encode } from '../wire.ts';
