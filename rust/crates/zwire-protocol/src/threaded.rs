//! Thread-safe protocol adapters backed by per-scope registries and atomic publication.
use crate::inspector::{DevtoolsEvent, push_bounded};
use crate::sync_bridge::{
    MAX_SENT_TX_IDS, PatchOp, PendingLocalPatch, accept_transactions, diff_object_into_pending,
    materialize_pending_patches,
};
use crate::{HydratedState, JsonError, StatePatch, WireCodec, WireError, WireValue};
use alloc::{
    boxed::Box,
    collections::{BTreeMap, BTreeSet, VecDeque, btree_map::Entry},
    format,
    string::String,
    sync::Arc,
    vec::Vec,
};
use core::{
    fmt,
    hash::BuildHasher,
    mem::DropGuard,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::{
    collections::HashMap,
    hash::RandomState,
    sync::{Mutex, MutexGuard, PoisonError},
    thread::{self, ThreadId},
};
use zwire_core::internal::{SyncCommitEvent, SyncVal, sync_publish_external_versioned};
use zwire_core::{
    ErrorSource, NodeId, SyncAtom, SyncAtomOptions, SyncCleanupFn, SyncHookGuard, SyncScope,
    SyncSignal,
};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Copy)]
struct Codec {
    encode: fn(&SyncVal) -> WireValue,
    decode: fn(&WireValue) -> Result<SyncVal, WireError>,
}

#[derive(Default)]
struct Registry {
    codecs: BTreeMap<NodeId, Codec>,
    pending: HydratedState,
    /// Deleted keys, each with its atom and the base version of that when it was deleted. A newer
    /// version means that the key was written again.
    tombstones: BTreeMap<String, Option<(NodeId, u64)>>,
    /// Removes the tombstones of written keys. Attached only while there are tombstones.
    tombstone_watch: Option<SyncHookGuard>,
}

impl Registry {
    /// Returns the watch if this was the last tombstone. Drop it after releasing the lock.
    #[must_use = "drop the watch after releasing the lock"]
    fn clear_tombstone(&mut self, key: &str) -> Option<SyncHookGuard> {
        if self.tombstones.remove(key).is_some() && self.tombstones.is_empty() {
            return self.tombstone_watch.take();
        }
        None
    }

    fn is_deleted(&self, key: &str, id: NodeId, version: u64) -> bool {
        self.tombstones
            .get(key)
            .is_some_and(|at| at.is_none_or(|at| at == (id, version)))
    }
}

/// Marks `key` as deleted (tombstoned) in a [`SyncScope`], omitting it from [`sync_dehydrate`]
/// until a subsequent write or [`sync_hydrate`] resurrects it.
///
/// The atom keeps its value, so writing that same value again changes nothing and leaves the key
/// deleted.
pub fn sync_delete_keyed(scope: &SyncScope, key: &str) {
    let reg = registry(scope);
    let mut state = lock(&reg);
    state.pending.remove(key);
    let deleted_at = scope
        .keyed_atom(key)
        .and_then(|id| Some((id, scope.keyed_base_version(key, id)?)));
    state.tombstones.insert(String::from(key), deleted_at);
    if state.tombstone_watch.is_none() {
        let weak = scope.downgrade();
        state.tombstone_watch = Some(scope.observe_commits(move |event| {
            if let Some(scope) = weak.upgrade() {
                forget_written_tombstone(&scope, event);
            }
        }));
    }
}

/// Keeps a deletion that has ended from applying to an atom that takes over the key later.
fn forget_written_tombstone(scope: &SyncScope, event: &SyncCommitEvent) {
    let Some(key) = scope.atom_key(event.target) else {
        return;
    };
    let reg = registry(scope);
    let watch = {
        let mut state = lock(&reg);
        // Commits can be observed late: one from before the deletion does not end it.
        let written = matches!(
            state.tombstones.get(&key),
            Some(Some((id, version))) if *id == event.target && *version < event.version
        );
        if written {
            state.clear_tombstone(&key)
        } else {
            None
        }
    };
    drop(watch);
}

fn registry(scope: &SyncScope) -> Arc<Mutex<Registry>> {
    scope.extension(Mutex::<Registry>::default)
}

pub(crate) fn sync_encode_committed(
    scope: &SyncScope,
    id: NodeId,
    val: &SyncVal,
) -> Option<WireValue> {
    let reg = registry(scope);
    let codec = lock(&reg).codecs.get(&id).copied()?;
    Some((codec.encode)(val))
}

/// Whether `key` is deleted right now.
pub(crate) fn sync_is_deleted(scope: &SyncScope, key: &str) -> bool {
    let reg = registry(scope);
    let deleted_at = lock(&reg).tombstones.get(key).copied();
    let still = |(id, at)| {
        scope.keyed_atom(key) == Some(id) && scope.keyed_base_version(key, id) == Some(at)
    };
    deleted_at.is_some_and(|at| at.is_none_or(still))
}

/// Hydrated values of keys that nobody has registered yet.
pub(crate) fn sync_all_pending(scope: &SyncScope) -> HydratedState {
    lock(&registry(scope)).pending.clone()
}

/// Keys that are deleted.
pub(crate) fn sync_deleted(scope: &SyncScope) -> Vec<String> {
    let mut keys: Vec<_> = lock(&registry(scope)).tombstones.keys().cloned().collect();
    keys.retain(|key| sync_is_deleted(scope, key));
    keys
}

/// Whether `wire` decodes as the type of `key`.
pub(crate) fn sync_check_keyed(
    scope: &SyncScope,
    key: &str,
    wire: &WireValue,
) -> Result<(), WireError> {
    let codec = scope
        .keyed_atom(key)
        .and_then(|id| lock(&registry(scope)).codecs.get(&id).copied());
    codec.map_or(Ok(()), |codec| (codec.decode)(wire).map(drop))
}

/// Encodes the committed value of `key`, unless it is unknown or deleted.
pub(crate) fn sync_read_keyed(scope: &SyncScope, key: &str) -> Option<WireValue> {
    let id = scope
        .keyed_atom(key)
        .filter(|_| !sync_is_deleted(scope, key))?;
    let latest = scope.atom_snapshot(id).ok()?;
    sync_encode_committed(scope, id, latest.committed())
}

/// Unsent write of an atom. Threads can observe their commits in a different order than they made
/// them, so the value is checked against the atom when it is sent.
#[derive(Clone)]
pub(crate) struct QueuedPatch {
    /// The atom, and the oldest version that `patch` includes. `None` for a deleted key.
    source: Option<(NodeId, u64)>,
    pub(crate) patch: PendingLocalPatch,
}

pub(crate) type StateBatch = BTreeMap<String, QueuedPatch>;

impl QueuedPatch {
    pub(crate) const fn delete() -> Self {
        Self {
            source: None,
            patch: PendingLocalPatch::Delete,
        }
    }

    /// Adds a commit to the batch of the current thread: as field deltas if `previous` is given,
    /// or else as a whole value. Returns `false` if there is nothing new to send.
    pub(crate) fn queue(
        pending: &mut HashMap<ThreadId, StateBatch>,
        key: String,
        event: &SyncCommitEvent,
        previous: Option<&WireValue>,
        next: WireValue,
    ) -> bool {
        let thread = thread::current().id();
        let batch = pending.entry(thread).or_default();
        let (atom, version) = (event.target, event.version);
        let Some(previous) = previous else {
            let queued = batch.get(&key).and_then(|queued| queued.source);
            if queued.is_some_and(|(id, newest)| id == atom && newest >= version) {
                return false;
            }
            let patch = PendingLocalPatch::Set(next);
            let source = Some((atom, version));
            batch.insert(key, Self { source, patch });
            return true;
        };
        let mut patches = BTreeMap::new();
        let mut oldest = version;
        if let Some(queued) = batch.remove(&key) {
            oldest = queued
                .source
                .map_or(version, |(_, queued)| queued.min(version));
            patches.insert(key.clone(), queued.patch);
        }
        let changed = diff_object_into_pending(&mut patches, key, previous, &next);
        let source = Some((atom, oldest));
        batch.extend(
            patches
                .into_iter()
                .map(|(key, patch)| (key, Self { source, patch })),
        );
        if batch.is_empty() {
            pending.remove(&thread);
        }
        changed
    }

    /// Makes sure that the patch does not take the peer back to an older value. Call where the
    /// order of sending is settled.
    pub(crate) fn refresh(&mut self, scope: &SyncScope, key: &str) -> Freshness {
        let Some((atom, version)) = self.source else {
            return Freshness::Latest;
        };
        match scope.keyed_base_version(key, atom) {
            None => Freshness::Detached,
            Some(latest) if latest == version => Freshness::Latest,
            Some(_) => {
                if let Ok(latest) = scope.atom_snapshot(atom)
                    && let Some(value) = sync_encode_committed(scope, atom, latest.committed())
                {
                    self.patch.refresh(value);
                }
                Freshness::Superseded
            }
        }
    }
}

/// What [`QueuedPatch::refresh`] found.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Freshness {
    Latest,
    /// There were later commits, and the patch has their values now.
    Superseded,
    /// The key does not belong to the atom anymore.
    Detached,
}

/// Threads that are writing inbound changes right now. Other threads may write local ones meanwhile.
#[derive(Default)]
pub(crate) struct ApplyingThreads(Mutex<Vec<ThreadId>>);

impl ApplyingThreads {
    /// Counts the current thread in until the guard is dropped.
    pub(crate) fn enter(&self) -> impl Drop {
        lock(&self.0).push(thread::current().id());
        DropGuard::new((), |()| {
            let mut threads = lock(&self.0);
            let id = thread::current().id();
            if let Some(at) = threads.iter().position(|t| *t == id) {
                threads.swap_remove(at);
            }
        })
    }

    pub(crate) fn is_current(&self) -> bool {
        lock(&self.0).contains(&thread::current().id())
    }
}

pub(crate) fn apply_remote_sync_state_patches<'a>(
    sc: &SyncScope,
    batch: impl IntoIterator<Item = &'a StatePatch>,
    on_delete: Option<&Arc<dyn Fn(&str) + Send + Sync>>,
) {
    // One value per key: atoms are published together, and later patches build on earlier ones.
    let mut sets: BTreeMap<String, WireValue> = BTreeMap::new();
    let mut deletes: Vec<String> = Vec::new();
    let reg = registry(sc);
    for patch in batch {
        match patch.op {
            PatchOp::Set => {
                sets.insert(patch.key.clone(), patch.value.clone());
            }
            PatchOp::Delete => {
                sets.remove(&patch.key);
                sync_delete_keyed(sc, &patch.key);
                deletes.push(patch.key.clone());
            }
            PatchOp::Fields => {
                let base = sets.remove(&patch.key).or_else(|| {
                    let target = sc.keyed_atom(&patch.key).and_then(|id| {
                        let codec = lock(&reg).codecs.get(&id).copied()?;
                        Some((codec, sc.atom_snapshot(id).ok()?))
                    });
                    target.map_or_else(
                        || lock(&reg).pending.get(&patch.key).cloned(),
                        |(codec, snap)| Some((codec.encode)(snap.committed())),
                    )
                });
                let mut map = match base {
                    Some(WireValue::Object(m)) => m,
                    _ => BTreeMap::new(),
                };
                for dk in &patch.deletes {
                    map.remove(dk);
                }
                for (fk, fv) in &patch.fields {
                    map.insert(fk.clone(), fv.clone());
                }
                sets.insert(patch.key.clone(), WireValue::Object(map));
            }
        }
    }
    if !sets.is_empty() {
        sync_hydrate(sc, sets);
    }
    if let Some(cb) = on_delete {
        for key in deletes {
            cb(&key);
        }
    }
}

fn apply(scope: &SyncScope, values: &[(NodeId, SyncVal)]) {
    loop {
        let mut changes = Vec::with_capacity(values.len());
        for (id, next) in values {
            if let Ok(snapshot) = scope.atom_snapshot(*id)
                && let Ok(change) = snapshot.with_base(Arc::clone(next))
            {
                changes.push(change);
            }
        }
        if !matches!(scope.publish_atoms(&changes, &[], true), Ok(Some(_))) {
            return;
        }
    }
}

/// Registers an existing sync atom for typed hydration and wire transport.
pub fn register_sync_hydratable<T: WireCodec + Send + Sync + 'static>(
    scope: &SyncScope,
    atom: SyncAtom<T>,
    key: impl Into<String>,
) {
    let reg = registry(scope);
    let key = key.into();
    let pending = {
        let mut state = lock(&reg);
        if scope.register_atom_key(atom, key.clone()).is_err() {
            return;
        }
        // Taking over a deleted key is not a write: the key stays deleted until the atom changes.
        if let Entry::Occupied(mut deleted) = state.tombstones.entry(key.clone())
            && deleted.get().is_none_or(|(id, _)| id != atom.id())
            && let Some(version) = scope.keyed_base_version(&key, atom.id())
        {
            deleted.insert(Some((atom.id(), version)));
        }
        if state.codecs.len() >= 64 {
            state.codecs.retain(|id, _| scope.contains_node(*id));
        }
        state.codecs.insert(
            atom.id(),
            Codec {
                encode: |value| {
                    value
                        .downcast_ref::<T>()
                        .expect("registered type")
                        .to_wire()
                },
                decode: |value| Ok(Arc::new(T::from_wire(value)?)),
            },
        );
        state
            .pending
            .remove(&key)
            .zip(scope.atom_snapshot(atom.id()).ok())
    };
    if let Some((value, snapshot)) = pending {
        match T::from_wire(&value) {
            Ok(typed) => {
                let next: SyncVal = Arc::new(typed);
                // A later local/remote write to this key wins over the buffered payload.
                // Optimistic-only changes race independently, so retry those against the new stack.
                let version = snapshot.read_version(false);
                let mut prepared = Some(snapshot);
                loop {
                    let Some(current) = prepared
                        .take()
                        .or_else(|| scope.atom_snapshot(atom.id()).ok())
                    else {
                        break;
                    };
                    let Ok(change) = current.with_base(Arc::clone(&next)) else {
                        break;
                    };
                    if !matches!(
                        scope.publish_atoms(core::slice::from_ref(&change), &[version], true),
                        Ok(Some(_))
                    ) || !matches!(scope.publish_atoms(&[], &[version], true), Ok(None))
                    {
                        break;
                    }
                }
            }
            Err(error) => scope.report_extension_error(
                &format!("invalid hydrated value for {key}: {error}"),
                ErrorSource::Effect,
            ),
        }
    }
}

/// Creates a keyed thread-safe atom, consuming a previously buffered remote value.
pub fn sync_hydratable<T: WireCodec + PartialEq + Send + Sync + 'static>(
    scope: &SyncScope,
    key: impl Into<String>,
    initial: T,
) -> SyncAtom<T> {
    let atom = scope.atom(initial);
    register_sync_hydratable(scope, atom, key);
    atom
}

/// Encodes committed base values of all registered live atoms.
pub fn sync_dehydrate(scope: &SyncScope) -> HydratedState {
    let reg = registry(scope);
    let entries: Vec<_> = {
        let state = lock(&reg);
        scope
            .keyed_committed_entries()
            .into_iter()
            .filter(|(key, id, version, _)| !state.is_deleted(key, *id, *version))
            .filter_map(|(key, id, _, value)| Some((key, state.codecs.get(&id)?.encode, value)))
            .collect()
    };
    entries
        .into_iter()
        .map(|(key, encode, snapshot)| (key, encode(&snapshot)))
        .collect()
}

/// Encodes a sync scope into canonical wire JSON.
pub fn sync_dehydrate_json(scope: &SyncScope) -> String {
    WireValue::Object(sync_dehydrate(scope)).to_json()
}

/// Applies registered keys in one atomic commit, buffering unknown keys until registration.
pub fn sync_hydrate(scope: &SyncScope, state: HydratedState) {
    sync_hydrate_ordered(scope, state.into_iter().collect());
}

fn sync_hydrate_ordered(scope: &SyncScope, state: Vec<(String, WireValue)>) {
    let reg = registry(scope);
    let mut watch = None;
    let entries: Vec<_> = {
        let mut registry = lock(&reg);
        state
            .into_iter()
            .filter_map(|(key, wire)| {
                if let Some(unused) = registry.clear_tombstone(&key) {
                    watch = Some(unused);
                }
                if let Some(id) = scope.keyed_atom(&key)
                    && let Some(codec) = registry.codecs.get(&id).copied()
                {
                    registry.pending.remove(&key);
                    Some((key, id, wire, codec.decode))
                } else {
                    registry.pending.insert(key, wire);
                    None
                }
            })
            .collect()
    };
    drop(watch);
    let mut updates = Vec::new();
    for (key, id, wire, decode) in entries {
        match decode(&wire) {
            Ok(val) => updates.push((id, val)),
            Err(err) => scope.report_extension_error(
                &format!("invalid hydrated value for {key}: {err}"),
                ErrorSource::Effect,
            ),
        }
    }
    apply(scope, &updates);
}

/// Parses and hydrates an object encoded in canonical wire JSON.
pub fn sync_hydrate_json(scope: &SyncScope, json: &str) -> Result<(), JsonError> {
    let WireValue::Object(state) = WireValue::from_json(json)? else {
        return Err(JsonError {
            offset: 0,
            message: String::from("hydrated state must be an object"),
        });
    };
    sync_hydrate(scope, state);
    Ok(())
}

/// A thread-safe external snapshot source. Notifications invalidate the snapshot.
pub trait SyncExternalSource<T>: Send + Sync + 'static {
    /// Reads the current snapshot.
    fn get_snapshot(&self) -> T;
    /// Installs a change notification and returns its cleanup.
    fn subscribe(&self, notify: Arc<dyn Fn() + Send + Sync>) -> SyncCleanupFn;
}

struct ExternalListener {
    active: Arc<AtomicBool>,
    cleanup: Option<SyncCleanupFn>,
}
impl Drop for ExternalListener {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
        if let Some(cleanup) = self.cleanup.take() {
            cleanup();
        }
    }
}

/// Connects an external thread-safe source to a read-only signal. Unwatched and SSR reads
/// poll the source, while observed signals attach a single shared source subscription.
pub fn from_sync_external_source<T: PartialEq + Send + Sync + 'static, S: SyncExternalSource<T>>(
    scope: &SyncScope,
    source: S,
) -> SyncSignal<T> {
    from_sync_external_source_with_eq(scope, source, PartialEq::eq)
}

/// Connects an external thread-safe source to a read-only signal with a custom equality predicate.
pub fn from_sync_external_source_with_eq<
    T: Send + Sync + 'static,
    S: SyncExternalSource<T>,
    Eq: Fn(&T, &T) -> bool + Send + Sync + 'static,
>(
    scope: &SyncScope,
    source: S,
    eq: Eq,
) -> SyncSignal<T> {
    let source = Arc::new(source);
    let atom = scope.atom_with(source.get_snapshot(), SyncAtomOptions::new().equals(eq));
    let weak = scope.downgrade();
    let pull_source = Arc::downgrade(&source);
    let seq = Arc::new(AtomicU64::new(0));
    let gate = Arc::new(AtomicU64::new(0));
    let refresh: Arc<dyn Fn(bool) + Send + Sync> = Arc::new(move |quiet| {
        if let (Some(scope), Some(source)) = (weak.upgrade(), pull_source.upgrade()) {
            let ver = seq.fetch_add(1, Ordering::AcqRel) + 1;
            let _ = sync_publish_external_versioned(
                &scope,
                atom,
                &gate,
                ver,
                source.get_snapshot(),
                quiet,
            );
        }
    });
    let poll = Arc::clone(&refresh);
    scope.set_external_poller(atom, move || poll(true));
    scope
        .on_watched(atom, move || {
            let active = Arc::new(AtomicBool::new(true));
            let gate = Arc::clone(&active);
            let notify = Arc::clone(&refresh);
            let mut lease = ExternalListener {
                active,
                cleanup: None,
            };
            lease.cleanup = Some(source.subscribe(Arc::new(move || {
                if gate.load(Ordering::Acquire) {
                    notify(false);
                }
            })));
            refresh(true);
            Some(Box::new(move || drop(lease)))
        })
        .detach();
    atom.as_signal()
}

/// Transport receiving and sending sync patches on arbitrary threads.
pub trait ThreadSyncAdapter: Send + Sync + 'static {
    /// Sends a coalesced batch.
    fn push(&self, patches: &[StatePatch]);
    /// Subscribes to inbound batches and returns a cleanup.
    fn subscribe(&self, receive: Arc<dyn Fn(&[StatePatch]) + Send + Sync>) -> SyncCleanupFn;
}

#[derive(Default)]
struct History {
    sent: VecDeque<String>,
    received: VecDeque<String>,
    inbound: VecDeque<(BTreeSet<String>, Vec<StatePatch>)>,
    applying: bool,
}

#[derive(Default)]
struct Outgoing {
    pending: HashMap<ThreadId, StateBatch>,
    ready: VecDeque<StateBatch>,
    pushing: bool,
}

/// Configuration options for [`create_thread_sync_bridge_with`].
#[derive(Default)]
pub struct ThreadSyncBridgeOptions {
    filter: Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>,
    create_tx_id: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    history_size: Option<usize>,
    field_deltas: bool,
    on_delete: Option<Arc<dyn Fn(&str) + Send + Sync>>,
}

impl fmt::Debug for ThreadSyncBridgeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThreadSyncBridgeOptions")
            .field("has_filter", &self.filter.is_some())
            .field("has_tx_id_fn", &self.create_tx_id.is_some())
            .field("history_size", &self.history_size)
            .field("field_deltas", &self.field_deltas)
            .field("has_on_delete", &self.on_delete.is_some())
            .finish_non_exhaustive()
    }
}

impl ThreadSyncBridgeOptions {
    /// Creates default thread sync bridge options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Filters which keys are synchronized in both local and remote directions.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(f));
        self
    }

    /// Customizes transaction ID generation for outgoing local patch batches.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + Send + Sync + 'static) -> Self {
        self.create_tx_id = Some(Arc::new(f));
        self
    }

    /// Sets the bounded sent/received transaction ID ring-buffer size (defaults to 64).
    pub fn history_size(mut self, size: usize) -> Self {
        self.history_size = Some(size.max(1));
        self
    }

    /// Enables shallow `op: "fields"` delta emission when object-encoded atoms change.
    pub const fn field_deltas(mut self, enabled: bool) -> Self {
        self.field_deltas = enabled;
        self
    }

    /// Registers a callback invoked when an inbound `op: "delete"` tombstone arrives.
    pub fn on_delete(mut self, f: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.on_delete = Some(Arc::new(f));
        self
    }
}

/// RAII transport connection to a sync scope. Drop unsubscribes both directions.
#[must_use = "bind the bridge to keep its adapter connected"]
pub struct ThreadSyncBridge {
    disposed: Arc<AtomicBool>,
    outgoing: Arc<Mutex<Outgoing>>,
    flush_fn: Arc<dyn Fn() + Send + Sync>,
    observer: SyncHookGuard,
    cleanup: Option<SyncCleanupFn>,
}

impl fmt::Debug for ThreadSyncBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThreadSyncBridge")
            .field("disposed", &self.disposed.load(Ordering::Acquire))
            .field("pending_count", &self.pending_count())
            .finish_non_exhaustive()
    }
}

impl ThreadSyncBridge {
    /// Returns the total number of coalesced pending key writes awaiting flush across all threads.
    pub fn pending_count(&self) -> usize {
        lock(&self.outgoing)
            .pending
            .values()
            .map(BTreeMap::len)
            .sum()
    }

    /// Flushes any pending local key writes queued by the current thread immediately.
    pub fn flush(&self) {
        if !self.disposed.load(Ordering::Acquire) {
            (self.flush_fn)();
        }
    }

    /// Disconnects both directions and invalidates pending flush callbacks.
    pub fn dispose(&mut self) {
        self.disposed.store(true, Ordering::Release);
        self.observer.unregister();
        if let Some(cleanup) = self.cleanup.take() {
            cleanup();
        }
    }
}

impl Drop for ThreadSyncBridge {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Attaches a transport to a sync scope. Local writes coalesce at the writing thread's
/// outermost batch. Sent and received transaction IDs have independent bounded histories.
pub fn create_thread_sync_bridge<A: ThreadSyncAdapter>(
    scope: &SyncScope,
    adapter: A,
) -> ThreadSyncBridge {
    create_thread_sync_bridge_with(scope, adapter, ThreadSyncBridgeOptions::new())
}

/// Attaches a transport to a sync scope with custom [`ThreadSyncBridgeOptions`].
pub fn create_thread_sync_bridge_with<A: ThreadSyncAdapter>(
    scope: &SyncScope,
    adapter: A,
    options: ThreadSyncBridgeOptions,
) -> ThreadSyncBridge {
    let adapter = Arc::new(adapter);
    let history = Arc::new(Mutex::new(History::default()));
    let outgoing = Arc::new(Mutex::new(Outgoing::default()));
    let disposed = Arc::new(AtomicBool::new(false));
    let token = scope.extension_token();
    let filter = options.filter;
    let field_deltas = options.field_deltas;
    let on_delete = options.on_delete;
    let history_limit = options.history_size.unwrap_or(MAX_SENT_TX_IDS);
    let mk_tx_id: Arc<dyn Fn() -> String + Send + Sync> =
        options.create_tx_id.unwrap_or_else(|| {
            let prefix = RandomState::new().hash_one(());
            let seq = AtomicU64::new(1);
            Arc::new(move || format!("rs_{prefix:016x}_{}", seq.fetch_add(1, Ordering::Relaxed)))
        });
    let flush: Arc<dyn Fn() + Send + Sync> = {
        let history = Arc::clone(&history);
        let outgoing = Arc::clone(&outgoing);
        let weak = scope.downgrade();
        let disposed = Arc::clone(&disposed);
        let adapter = Arc::clone(&adapter);
        Arc::new(move || {
            if disposed.load(Ordering::Acquire) {
                return;
            }
            let Some(scope) = weak.upgrade() else { return };
            {
                let mut out = lock(&outgoing);
                let Some(entries) = out.pending.remove(&thread::current().id()) else {
                    return;
                };
                out.ready.push_back(entries);
                if out.pushing {
                    return;
                }
                out.pushing = true;
            }
            let mut first_panic = None;
            loop {
                let next = {
                    let mut out = lock(&outgoing);
                    let next = out.ready.pop_front();
                    if next.is_none() {
                        out.pushing = false;
                    }
                    next
                };
                let Some(batch) = next else { break };
                let push = || {
                    let mut live = BTreeMap::new();
                    for (key, mut queued) in batch {
                        // In whole values, the later commit gets a patch of its own.
                        let keep = match queued.refresh(&scope, &key) {
                            Freshness::Latest => true,
                            Freshness::Superseded => field_deltas,
                            Freshness::Detached => false,
                        };
                        if keep {
                            live.insert(key, queued.patch);
                        }
                    }
                    if live.is_empty() || disposed.load(Ordering::Acquire) {
                        return;
                    }
                    let tx_id = mk_tx_id();
                    let patches = materialize_pending_patches(live, &tx_id);
                    if patches.is_empty() {
                        return;
                    }
                    let mut records = lock(&history);
                    if records.sent.len() >= history_limit {
                        records.sent.pop_front();
                    }
                    records.sent.push_back(tx_id);
                    drop(records);
                    adapter.push(&patches);
                };
                if let Err(payload) = std::panic::catch_unwind(core::panic::AssertUnwindSafe(push))
                    && first_panic.is_none()
                {
                    first_panic = Some(payload);
                }
            }
            if let Some(payload) = first_panic {
                std::panic::resume_unwind(payload);
            }
        })
    };
    let observer = {
        let weak = scope.downgrade();
        let reg = registry(scope);
        let disposed = Arc::clone(&disposed);
        let filter = filter.clone();
        let outgoing = Arc::clone(&outgoing);
        let flush = Arc::clone(&flush);
        scope.observe_commits(move |event| {
            if event.remote || disposed.load(Ordering::Acquire) {
                return;
            }
            let Some(sc) = weak.upgrade() else { return };
            let Some(key) = sc.atom_key(event.target) else {
                return;
            };
            if let Some(f) = &filter
                && !f(&key)
            {
                return;
            }
            let Some(codec) = lock(&reg).codecs.get(&event.target).copied() else {
                return;
            };
            let value = (codec.encode)(&event.next);
            let prev_wire = field_deltas.then(|| (codec.encode)(&event.previous));
            {
                let mut out = lock(&outgoing);
                if !QueuedPatch::queue(&mut out.pending, key, event, prev_wire.as_ref(), value) {
                    return;
                }
            }
            sc.after_batch(token, Arc::clone(&flush));
        })
    };
    let cleanup = {
        let weak = scope.downgrade();
        let disposed = Arc::clone(&disposed);
        adapter.subscribe(Arc::new(move |patches| {
            if disposed.load(Ordering::Acquire) {
                return;
            }
            let Some(sc) = weak.upgrade() else { return };
            {
                let mut state = lock(&history);
                let History { sent, received, .. } = &mut *state;
                let accepted = accept_transactions(received, sent, patches);
                let writes: Vec<StatePatch> = patches
                    .iter()
                    .filter(|p| {
                        accepted.contains(&p.tx_id) && filter.as_ref().is_none_or(|f| f(&p.key))
                    })
                    .cloned()
                    .collect();
                if writes.is_empty() {
                    return;
                }
                state.inbound.push_back((accepted, writes));
                if state.applying {
                    return;
                }
                state.applying = true;
            }
            let mut first_panic = None;
            loop {
                let next = {
                    let mut state = lock(&history);
                    let next = state.inbound.pop_front();
                    if next.is_none() {
                        state.applying = false;
                    }
                    next
                };
                let Some((accepted, batch)) = next else { break };
                if disposed.load(Ordering::Acquire) {
                    continue;
                }
                if let Err(payload) =
                    std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                        apply_remote_sync_state_patches(&sc, &batch, on_delete.as_ref());
                    }))
                {
                    lock(&history).received.retain(|id| !accepted.contains(id));
                    if first_panic.is_none() {
                        first_panic = Some(payload);
                    }
                }
            }
            if let Some(payload) = first_panic {
                std::panic::resume_unwind(payload);
            }
        }))
    };
    ThreadSyncBridge {
        disposed,
        outgoing,
        flush_fn: flush,
        observer,
        cleanup: Some(cleanup),
    }
}

/// Thread-safe debug callbacks. All listeners execute outside arena and registry locks.
#[derive(Default)]
pub struct SyncInspectorHook {
    /// Called after committed atom writes, including remote hydration.
    pub on_write: Option<Arc<dyn Fn(&SyncCommitEvent) + Send + Sync>>,
    /// Called after a computed evaluation is committed.
    pub on_compute: Option<Arc<dyn Fn(NodeId, &SyncVal, bool, u64) + Send + Sync>>,
    /// Called after each flush, with its delivered effect count.
    pub on_flush: Option<Arc<dyn Fn(usize) + Send + Sync>>,
    /// Called on errors reported by the graph or protocol.
    pub on_error: Option<Arc<dyn Fn(&str, ErrorSource) + Send + Sync>>,
}
impl fmt::Debug for SyncInspectorHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncInspectorHook")
            .field("writes", &self.on_write.is_some())
            .field("computes", &self.on_compute.is_some())
            .field("flushes", &self.on_flush.is_some())
            .field("errors", &self.on_error.is_some())
            .finish()
    }
}

/// Attached inspection hooks. Dropping the guard unregisters every callback.
#[derive(Debug)]
#[must_use = "bind the guard to keep the inspector attached"]
pub struct SyncInspectorGuard(Vec<SyncHookGuard>);
impl SyncInspectorGuard {
    /// Detaches all registered hooks.
    pub fn dispose(&mut self) {
        self.0.clear();
    }
}
impl Drop for SyncInspectorGuard {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Attaches an inspector to a sync scope.
pub fn attach_sync_inspector(scope: &SyncScope, hooks: SyncInspectorHook) -> SyncInspectorGuard {
    let mut guards = Vec::new();
    if let Some(cb) = hooks.on_write {
        guards.push(scope.observe_commits(move |event| cb(event)));
    }
    if let Some(cb) = hooks.on_compute {
        guards.push(scope.observe_computes(move |id, v, changed, ver| cb(id, v, changed, ver)));
    }
    if let Some(cb) = hooks.on_flush {
        guards.push(scope.observe_flushes(move |count| cb(count)));
    }
    if let Some(cb) = hooks.on_error {
        guards.push(scope.on_error(move |msg, source| cb(msg, source)));
    }
    SyncInspectorGuard(guards)
}

/// Thread-safe bounded ring-buffer `DevTools` event recorder for [`SyncScope`].
///
/// Detaches automatically on [`Drop`].
#[derive(Debug)]
#[must_use = "bind the recorder to keep recording events"]
pub struct SyncDevtoolsRecorder {
    events: Arc<Mutex<VecDeque<DevtoolsEvent>>>,
    guard: Option<SyncInspectorGuard>,
}

impl SyncDevtoolsRecorder {
    /// Returns a chronological snapshot of recorded [`DevtoolsEvent`] entries.
    #[must_use]
    pub fn events(&self) -> Vec<DevtoolsEvent> {
        let buf = lock(&self.events);
        buf.iter().cloned().collect()
    }

    /// Clears all buffered events while keeping the recorder attached.
    pub fn clear_events(&self) {
        lock(&self.events).clear();
    }

    /// Detaches all registered inspector hooks immediately.
    pub fn dispose(&mut self) {
        drop(self.guard.take());
    }
}

impl Drop for SyncDevtoolsRecorder {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Attaches a bounded [`SyncDevtoolsRecorder`] to `scope`, retaining up to `max_events` recent
/// [`DevtoolsEvent`] entries in chronological order.
pub fn attach_sync_devtools_recorder(scope: &SyncScope, max_events: usize) -> SyncDevtoolsRecorder {
    let events = Arc::new(Mutex::new(VecDeque::with_capacity(max_events.min(256))));
    let weak = scope.downgrade();
    let on_write = {
        let buf = Arc::clone(&events);
        Arc::new(move |ev: &SyncCommitEvent| {
            let key = weak.upgrade().and_then(|sc| sc.atom_key(ev.target));
            let mut guard = lock(&buf);
            push_bounded(
                &mut guard,
                max_events,
                DevtoolsEvent::Write {
                    target: ev.target,
                    key,
                    version: ev.version,
                },
            );
        })
    };
    let on_compute = {
        let buf = Arc::clone(&events);
        Arc::new(
            move |target: NodeId, _val: &SyncVal, changed: bool, version: u64| {
                let mut guard = lock(&buf);
                push_bounded(
                    &mut guard,
                    max_events,
                    DevtoolsEvent::Compute {
                        target,
                        changed,
                        version,
                    },
                );
            },
        )
    };
    let on_flush = {
        let buf = Arc::clone(&events);
        Arc::new(move |effect_count: usize| {
            let mut guard = lock(&buf);
            push_bounded(
                &mut guard,
                max_events,
                DevtoolsEvent::Flush { effect_count },
            );
        })
    };
    let on_error = {
        let buf = Arc::clone(&events);
        Arc::new(move |msg: &str, source: ErrorSource| {
            let mut guard = lock(&buf);
            push_bounded(
                &mut guard,
                max_events,
                DevtoolsEvent::Error {
                    source,
                    message: String::from(msg),
                },
            );
        })
    };

    let guard = attach_sync_inspector(
        scope,
        SyncInspectorHook {
            on_write: Some(on_write),
            on_compute: Some(on_compute),
            on_flush: Some(on_flush),
            on_error: Some(on_error),
        },
    );

    SyncDevtoolsRecorder {
        events,
        guard: Some(guard),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_that_changes_nothing_on_the_wire_leaves_no_batch_behind() {
        let scope = SyncScope::new();
        let atom = scope.atom(1i64);
        let pending = Arc::new(Mutex::new(HashMap::new()));
        let queued = Arc::clone(&pending);
        let same = WireValue::Object(BTreeMap::new());
        let _observer = scope.observe_commits(move |event| {
            let key = String::from("x");
            let mut pending = lock(&queued);
            let changed = QueuedPatch::queue(&mut pending, key, event, Some(&same), same.clone());
            assert!(!changed);
        });
        scope.set(atom, 2);
        assert!(
            lock(&pending).is_empty(),
            "nothing would ever flush the batch of a thread that has ended"
        );
    }
}
