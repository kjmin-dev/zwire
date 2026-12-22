import type { StatePatch, SyncAdapter } from '../index.ts';
import { mergeFields } from '../patch_ops.ts';
import { decodePatches, encode, report, type ErrorReporter } from './wire.ts';

export interface PersistenceOptions {
  /** Name of this application's snapshot in the store. */
  key: string;
  /** Application data version, independent of the IndexedDB structural version. Defaults to 1. */
  version?: number;
  /** Optional migration hook invoked when a stored snapshot has a different version. */
  migrate?: (storedVersion: number, patches: readonly StatePatch[]) => readonly StatePatch[];
  /** Policy when stored version mismatches and no `migrate` hook is supplied. Defaults to `'error'`. */
  onVersionMismatch?: 'error' | 'reset';
  onError?: ErrorReporter;
}

export interface LocalStorageOptions extends PersistenceOptions {
  storage?: Pick<Storage, 'getItem' | 'setItem'>;
  /** Listen to `storage` events on `globalThis` to synchronize across browser tabs (default: false). */
  syncTabs?: boolean;
}

export interface IndexedDbOptions extends PersistenceOptions {
  database?: string;
  factory?: IDBFactory;
}

function load(raw: unknown, version: number, options: PersistenceOptions): StatePatch[] {
  if (raw === null || raw === undefined) return [];
  if (typeof raw !== 'string') throw new TypeError('Invalid stored snapshot');
  const snapshot: unknown = JSON.parse(raw);
  if (
    !snapshot ||
    typeof snapshot !== 'object' ||
    !('version' in snapshot) ||
    typeof snapshot.version !== 'number' ||
    !('patches' in snapshot)
  ) {
    throw new Error('Incompatible stored snapshot version');
  }
  const patches = decodePatches(snapshot.patches);
  if (snapshot.version !== version) {
    if (options.migrate) return [...options.migrate(snapshot.version, patches)];
    if (options.onVersionMismatch === 'reset') return [];
    throw new Error('Incompatible stored snapshot version');
  }
  return patches;
}

/** Folds a field delta into what is stored, which may itself be a delta over an unseen record. */
function foldFields(stored: StatePatch | undefined, patch: StatePatch): StatePatch {
  const { key, origin, txId } = patch;
  if (stored && stored.op !== 'fields') {
    return { key, value: mergeFields(stored.value, patch), origin, txId };
  }
  const fields = mergeFields(stored?.fields, patch);
  const deletes = new Set([...(stored?.deletes ?? []), ...(patch.deletes ?? [])]);
  for (const field of Object.keys(patch.fields ?? {})) deletes.delete(field);
  return {
    key,
    op: 'fields',
    ...(Object.keys(fields).length ? { fields } : {}),
    ...(deletes.size ? { deletes: [...deletes].toSorted() } : {}),
    origin,
    txId,
  };
}

function merge(
  raw: unknown,
  version: number,
  patches: readonly StatePatch[],
  options: PersistenceOptions,
): string {
  const values = new Map(load(raw, version, options).map((p) => [p.key, p]));
  for (const patch of patches) {
    if (patch.op === 'delete') values.delete(patch.key);
    else {
      values.set(
        patch.key,
        patch.op === 'fields' ? foldFields(values.get(patch.key), patch) : patch,
      );
    }
  }
  return encode({ version, patches: [...values.values()] });
}

/** A version mismatch leaves the previous snapshot intact and raises an error unless migrated or reset. */
export function createLocalStorageAdapter(options: LocalStorageOptions): SyncAdapter {
  const storage = (): Pick<Storage, 'getItem' | 'setItem'> =>
    options.storage ?? globalThis.localStorage;
  const version = options.version ?? 1;
  return {
    subscribe(listener) {
      let snapshot: StatePatch[];
      try {
        snapshot = load(storage().getItem(options.key), version, options);
      } catch (error) {
        report(options.onError, error);
        return () => {};
      }
      if (snapshot.length) listener(snapshot);
      if (options.syncTabs !== true || typeof globalThis.addEventListener !== 'function') {
        return () => {};
      }
      const expectedStorage = options.storage;
      const onStorage = (event: Event): void => {
        const se = event as StorageEvent;
        if (se.key !== options.key) return;
        if (
          expectedStorage !== undefined &&
          se.storageArea != null &&
          se.storageArea !== expectedStorage
        ) {
          return;
        }
        if (se.newValue === null || se.newValue === undefined) return;
        let patches: StatePatch[];
        try {
          patches = load(se.newValue, version, options);
        } catch (error) {
          report(options.onError, error);
          return;
        }
        if (patches.length) listener(patches);
      };
      globalThis.addEventListener('storage', onStorage);
      return () => {
        globalThis.removeEventListener('storage', onStorage);
      };
    },
    push(patches) {
      try {
        const target = storage();
        target.setItem(options.key, merge(target.getItem(options.key), version, patches, options));
      } catch (error) {
        options.onError?.(error);
        throw error;
      }
    },
  };
}

const STORE = 'snapshots';

/** Independent read/write transactions merge with the latest committed snapshot. */
export function createIndexedDbAdapter(options: IndexedDbOptions): SyncAdapter {
  const version = options.version ?? 1;
  let connection: Promise<IDBDatabase> | undefined;
  /** Writes made before the initial snapshot was read, folded by key. */
  let waiting: Map<string, StatePatch> | undefined;
  let subscribed = false;

  function database(): Promise<IDBDatabase> {
    if (connection) return connection;
    const opening = new Promise<IDBDatabase>((resolve, reject) => {
      const open = (options.factory ?? globalThis.indexedDB).open(options.database ?? 'zwire', 1);
      open.addEventListener('upgradeneeded', () => open.result.createObjectStore(STORE));
      open.addEventListener('blocked', () => reject(new Error('IndexedDB open blocked')));
      open.addEventListener('error', () => reject(open.error));
      open.addEventListener('success', () => {
        const db = open.result;
        db.addEventListener('versionchange', () => {
          db.close();
          if (connection === opening) connection = undefined;
        });
        db.addEventListener('close', () => {
          if (connection === opening) connection = undefined;
        });
        resolve(db);
      });
    }).catch((error: unknown) => {
      if (connection === opening) connection = undefined;
      throw error;
    });
    connection = opening;
    return opening;
  }

  async function transact(patches?: readonly StatePatch[]): Promise<StatePatch[]> {
    const db = await database();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE, patches ? 'readwrite' : 'readonly');
      const store = tx.objectStore(STORE);
      const request = store.get(options.key);
      let snapshot: StatePatch[] = [];
      let failure: unknown;
      request.addEventListener('success', () => {
        try {
          if (patches) store.put(merge(request.result, version, patches, options), options.key);
          else snapshot = load(request.result, version, options);
        } catch (error) {
          failure = error;
          tx.abort();
        }
      });
      tx.addEventListener('complete', () => resolve(snapshot));
      tx.addEventListener('abort', () =>
        reject(failure ?? tx.error ?? new Error('IndexedDB transaction aborted')),
      );
    });
  }

  return {
    subscribe(listener) {
      if (subscribed) throw new Error('IndexedDB adapter already subscribed');
      subscribed = true;
      const touched = new Map<string, StatePatch>();
      waiting = touched;
      let active = true;
      async function restore(): Promise<void> {
        try {
          const snapshot = await transact();
          if (!active) return;
          waiting = undefined;
          const fresh = snapshot.flatMap((p) => {
            const local = touched.get(p.key);
            if (!local) return [p];
            // Only some fields were written since, so the stored ones are still missing.
            return local.op === 'fields' ? [{ ...foldFields(p, local), txId: p.txId }] : [];
          });
          if (fresh.length) listener(fresh);
        } catch (error) {
          if (active) {
            waiting = undefined;
            report(options.onError, error);
          }
        }
      }
      void restore();
      return () => {
        if (!active) return;
        active = subscribed = false;
        waiting = undefined;
        // Already requested transactions retain the connection until completion.
        const current = connection;
        connection = undefined;
        void current?.then(
          (db) => db.close(),
          () => {},
        );
      };
    },
    async push(patches) {
      if (!subscribed) throw new Error('IndexedDB adapter is detached');
      for (const p of patches) {
        waiting?.set(p.key, p.op === 'fields' ? foldFields(waiting.get(p.key), p) : p);
      }
      try {
        // Freeze caller-owned mutable values before yielding to the database.
        await transact(decodePatches(JSON.parse(encode(patches))));
      } catch (error) {
        options.onError?.(error);
        throw error;
      }
    },
  };
}
