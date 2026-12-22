//! Thread-safe incremental `CollectionPatch` (`upsert`/`delete`/`clear`) bridge for [`SyncScope`].

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;
use core::hash::BuildHasher;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::collections::HashMap;
use std::hash::RandomState;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};

use zwire_core::{ErrorSource, SyncCleanupFn, SyncScope};

use crate::collection::{
    CollectionPatch, CollectionWireDelta, SyncCollectionBridgeTarget, coalesce_collection_deltas,
};
use crate::sync_bridge::{MAX_SENT_TX_IDS, PatchOrigin};
use crate::threaded::ApplyingThreads;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Thread-safe transport adapter exchanging [`CollectionPatch`] batches on arbitrary threads.
pub trait SyncCollectionSyncAdapter: Send + Sync + 'static {
    /// Pushes a coalesced batch of local collection patches.
    fn push(&self, patches: &[CollectionPatch]);
    /// Subscribes to inbound remote collection patch batches and returns a cleanup.
    fn subscribe(&self, on_remote: Arc<dyn Fn(&[CollectionPatch]) + Send + Sync>) -> SyncCleanupFn;
}

/// Configuration options for [`create_sync_collection_sync_bridge`].
#[derive(Default)]
pub struct SyncCollectionSyncBridgeOptions {
    targets: BTreeMap<String, Arc<dyn SyncCollectionBridgeTarget>>,
    filter: Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>,
    create_tx_id: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    history_size: Option<usize>,
}

impl fmt::Debug for SyncCollectionSyncBridgeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncCollectionSyncBridgeOptions")
            .field("collection_count", &self.targets.len())
            .field("has_filter", &self.filter.is_some())
            .field("has_tx_id_fn", &self.create_tx_id.is_some())
            .field("history_size", &self.history_size)
            .finish_non_exhaustive()
    }
}

impl SyncCollectionSyncBridgeOptions {
    /// Creates default thread-safe collection sync bridge options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Binds a [`SyncCollectionBridgeTarget`] under `name`.
    pub fn bind_collection<C: SyncCollectionBridgeTarget>(
        mut self,
        name: impl Into<String>,
        collection: C,
    ) -> Self {
        self.targets.insert(name.into(), Arc::new(collection));
        self
    }

    /// Filters which collection names are synchronized in both directions.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(f));
        self
    }

    /// Customizes transaction ID generation for outgoing batches.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + Send + Sync + 'static) -> Self {
        self.create_tx_id = Some(Arc::new(f));
        self
    }

    /// Sets the bounded sent/received transaction ID ring-buffer size (defaults to 64).
    pub fn history_size(mut self, size: usize) -> Self {
        self.history_size = Some(size.max(1));
        self
    }
}

#[derive(Default)]
struct OutgoingState {
    pending: HashMap<ThreadId, BTreeMap<String, Vec<CollectionWireDelta>>>,
    ready: VecDeque<Vec<CollectionPatch>>,
    pushing: bool,
}

#[derive(Default)]
struct HistoryState {
    sent: VecDeque<String>,
    received: VecDeque<String>,
}

/// Active handle to a thread-safe [`SyncCollectionSyncBridge`] (disposes on `Drop`).
#[must_use = "dropping a SyncCollectionSyncBridge immediately disposes it; keep the handle alive"]
pub struct SyncCollectionSyncBridge {
    disposed: Arc<AtomicBool>,
    outgoing: Arc<Mutex<OutgoingState>>,
    flush_fn: Arc<dyn Fn() + Send + Sync>,
    local_cleanups: Vec<SyncCleanupFn>,
    remote_cleanup: Option<SyncCleanupFn>,
}

impl fmt::Debug for SyncCollectionSyncBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncCollectionSyncBridge")
            .field("disposed", &self.disposed.load(Ordering::Acquire))
            .field("pending_count", &self.pending_count())
            .finish_non_exhaustive()
    }
}

impl SyncCollectionSyncBridge {
    /// Total number of queued collection delta operations awaiting flush across all threads.
    pub fn pending_count(&self) -> usize {
        lock(&self.outgoing)
            .pending
            .values()
            .flat_map(BTreeMap::values)
            .map(Vec::len)
            .sum()
    }

    /// Immediately flushes all pending collection deltas queued by the current thread.
    pub fn flush(&self) {
        if !self.disposed.load(Ordering::Acquire) {
            (self.flush_fn)();
        }
    }

    /// Disposes this bridge, detaching all local collection listeners and remote transport hooks.
    pub fn dispose(&mut self) {
        if self.disposed.swap(true, Ordering::AcqRel) {
            return;
        }
        lock(&self.outgoing).pending.clear();
        for cleanup in self.local_cleanups.drain(..) {
            cleanup();
        }
        if let Some(cleanup) = self.remote_cleanup.take() {
            cleanup();
        }
    }
}

impl Drop for SyncCollectionSyncBridge {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Connects one or more [`SyncCollectionBridgeTarget`] instances in `scope` to a
/// [`SyncCollectionSyncAdapter`] for thread-safe batched [`CollectionPatch`] streaming.
pub fn create_sync_collection_sync_bridge<A: SyncCollectionSyncAdapter>(
    scope: &SyncScope,
    adapter: A,
    options: SyncCollectionSyncBridgeOptions,
) -> SyncCollectionSyncBridge {
    let adapter = Arc::new(adapter);
    let targets = Arc::new(options.targets);
    let filter = options.filter;
    let history_limit = options.history_size.unwrap_or(MAX_SENT_TX_IDS);
    let mk_tx_id: Arc<dyn Fn() -> String + Send + Sync> =
        options.create_tx_id.unwrap_or_else(|| {
            let prefix = RandomState::new().hash_one(());
            let seq = AtomicU64::new(1);
            Arc::new(move || format!("rssc_{prefix:016x}_{}", seq.fetch_add(1, Ordering::Relaxed)))
        });

    let outgoing = Arc::new(Mutex::new(OutgoingState::default()));
    let history = Arc::new(Mutex::new(HistoryState::default()));
    let applying_remote = Arc::new(ApplyingThreads::default());
    let disposed = Arc::new(AtomicBool::new(false));
    let token = scope.extension_token();

    let flush_fn: Arc<dyn Fn() + Send + Sync> = {
        let disposed = Arc::clone(&disposed);
        let outgoing = Arc::clone(&outgoing);
        let history = Arc::clone(&history);
        let adapter = Arc::clone(&adapter);
        let mk_tx_id = Arc::clone(&mk_tx_id);
        Arc::new(move || {
            if disposed.load(Ordering::Acquire) {
                return;
            }
            {
                let mut out = lock(&outgoing);
                let Some(entries) = out.pending.remove(&thread::current().id()) else {
                    return;
                };
                let tx_id = mk_tx_id();
                let mut patches = Vec::new();
                for (name, deltas) in entries {
                    for delta in coalesce_collection_deltas(&deltas) {
                        match delta {
                            CollectionWireDelta::Upsert { item, .. } => {
                                patches.push(CollectionPatch::upsert(
                                    name.clone(),
                                    item,
                                    PatchOrigin::Local,
                                    tx_id.clone(),
                                ));
                            }
                            CollectionWireDelta::Delete(id) => {
                                patches.push(CollectionPatch::delete(
                                    name.clone(),
                                    id,
                                    PatchOrigin::Local,
                                    tx_id.clone(),
                                ));
                            }
                            CollectionWireDelta::Clear => {
                                patches.push(CollectionPatch::clear(
                                    name.clone(),
                                    PatchOrigin::Local,
                                    tx_id.clone(),
                                ));
                            }
                        }
                    }
                }
                if patches.is_empty() {
                    return;
                }
                out.ready.push_back(patches);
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
                if disposed.load(Ordering::Acquire) {
                    continue;
                }
                {
                    let mut h = lock(&history);
                    if h.sent.len() >= history_limit {
                        h.sent.pop_front();
                    }
                    h.sent.push_back(batch[0].tx_id.clone());
                }
                if let Err(payload) =
                    std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| adapter.push(&batch)))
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

    let mut local_cleanups = Vec::with_capacity(targets.len());
    for (name, target) in targets.iter() {
        let weak_sc = scope.downgrade();
        let disposed = Arc::clone(&disposed);
        let applying_remote = Arc::clone(&applying_remote);
        let filter = filter.clone();
        let outgoing = Arc::clone(&outgoing);
        let flush_fn = Arc::clone(&flush_fn);
        let col_name = name.clone();
        let tracks_origin = target.tracks_origin();
        let cleanup =
            target.subscribe_changes(Arc::new(move |deltas: &[CollectionWireDelta]| {
                if disposed.load(Ordering::Acquire)
                    || (!tracks_origin && applying_remote.is_current())
                    || deltas.is_empty()
                {
                    return;
                }
                let Some(sc) = weak_sc.upgrade() else {
                    return;
                };
                if let Some(f) = &filter
                    && !f(&col_name)
                {
                    return;
                }
                {
                    let mut out = lock(&outgoing);
                    out.pending
                        .entry(thread::current().id())
                        .or_default()
                        .entry(col_name.clone())
                        .or_default()
                        .extend_from_slice(deltas);
                }
                sc.after_batch(token, Arc::clone(&flush_fn));
            }));
        local_cleanups.push(cleanup);
    }

    let remote_cleanup = {
        let weak_sc = scope.downgrade();
        let disposed = Arc::clone(&disposed);
        let applying_remote = Arc::clone(&applying_remote);
        let history = Arc::clone(&history);
        let targets = Arc::clone(&targets);
        let filter = filter.clone();
        adapter.subscribe(Arc::new(move |patches: &[CollectionPatch]| {
            if disposed.load(Ordering::Acquire) || patches.is_empty() {
                return;
            }
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let accepted: BTreeSet<String> = {
                let mut h = lock(&history);
                let mut acc = BTreeSet::new();
                for p in patches {
                    if !h.sent.contains(&p.tx_id)
                        && !h.received.contains(&p.tx_id)
                        && acc.insert(p.tx_id.clone())
                    {
                        if h.received.len() >= history_limit {
                            h.received.pop_front();
                        }
                        h.received.push_back(p.tx_id.clone());
                    }
                }
                acc
            };
            if accepted.is_empty() {
                return;
            }
            let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                let _applying = applying_remote.enter();
                sc.batch(|| {
                    for patch in patches {
                        if !accepted.contains(&patch.tx_id) {
                            continue;
                        }
                        if let Some(f) = &filter
                            && !f(&patch.collection)
                        {
                            continue;
                        }
                        if let Some(target) = targets.get(&patch.collection)
                            && let Err(err) = target.apply_patch(patch)
                        {
                            sc.report_extension_error(
                                &format!(
                                    "zwire-protocol: sync collection patch error for '{}': {err}",
                                    patch.collection
                                ),
                                ErrorSource::Effect,
                            );
                        }
                    }
                });
            }));
            if let Err(payload) = res {
                lock(&history).received.retain(|id| !accepted.contains(id));
                std::panic::resume_unwind(payload);
            }
        }))
    };

    SyncCollectionSyncBridge {
        disposed,
        outgoing,
        flush_fn,
        local_cleanups,
        remote_cleanup: Some(remote_cleanup),
    }
}
