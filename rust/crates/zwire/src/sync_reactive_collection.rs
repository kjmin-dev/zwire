//! Thread-safe incremental reactive collection backed by [`zwire_collections::Collection`]
//! (2-level Chunked Sorted Block Index with `O(1)` Top-K boundary pruning).
//!
//! User `update` callbacks and all [`SyncScope`] calls execute strictly outside the collection's
//! `RwLock` guards; pure index predicates (`id`, `cmp`, `filter`) run under the index lock
//! without ever acquiring [`SyncScope`]'s lock.
//!
//! Signals are refreshed with versioned publications (see `sync_top_k`): each Top-K view and
//! the range revision is published as an immutable `(version, value)` pair that the arena
//! accepts only if it is newer than what the signal already holds, so racing writers, unwatched
//! readers, and new subscribers can never regress a signal or miss a committed write.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;
use core::marker::PhantomData;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{OnceLock, PoisonError, RwLock};

use zwire_collections::{AcceptAll, Collection, ItemFilter};
use zwire_core::internal::{CallbackPanics, sync_publish_external_versioned};
use zwire_core::{
    SyncAtom, SyncAtomOptions, SyncCleanupFn, SyncComputed, SyncScope, WeakSyncScope,
};

use crate::CollectionChange;
use crate::change_feed::{Changes, Source, SyncChangeFeed};
use crate::key_revisions::{SyncKeyRevisions, SyncTouched};
use crate::sync_top_k::{DirtyView, TopKView};

type ArcIdFn<T, K> = Box<dyn Fn(&Arc<T>) -> K + Send + Sync>;
type ArcCmpFn<T> = Box<dyn Fn(&Arc<T>, &Arc<T>) -> Ordering + Send + Sync>;
type ArcFltFn<T> = Box<dyn Fn(&Arc<T>) -> bool + Send + Sync>;
type SyncIndex<T, K> = Collection<Arc<T>, K, ArcIdFn<T, K>, ArcCmpFn<T>, ArcFltFn<T>>;

/// Queued changes share the stored rows, so committing them clones no row under the lock.
pub(crate) type SharedChanges<T, K> = Changes<CollectionChange<Arc<T>, K>>;
type SyncFeed<T, K> = SyncChangeFeed<CollectionChange<T, K>, SharedChanges<T, K>>;

/// Clones queued rows for listeners, outside every lock.
pub(crate) fn expand_shared<T: Clone, K>(
    changes: SharedChanges<T, K>,
) -> Changes<CollectionChange<T, K>> {
    changes.map(|change| match change {
        CollectionChange::Upsert(row) => CollectionChange::Upsert((*row).clone()),
        CollectionChange::Delete(id) => CollectionChange::Delete(id),
        CollectionChange::Clear => CollectionChange::Clear,
    })
}

struct SyncColState<T: Send + Sync + 'static, K: Send + Sync + 'static> {
    index: SyncIndex<T, K>,
    views: Vec<Arc<TopKView<T>>>,
}

/// Revision signal that invalidates [`SyncReactiveCollection::range_signal`] windows.
struct RevClock {
    atom: OnceLock<SyncAtom<u64>>,
    /// Number of committed index mutations, advanced under the index write lock.
    counter: AtomicU64,
    /// Highest revision stored in `atom`, advanced only together with the write.
    published: AtomicU64,
    /// `on_watched` minus `on_unwatched` deliveries for `atom`.
    watchers: AtomicUsize,
}

impl RevClock {
    /// Publishes `rev` unless the atom already stores it or a newer revision, and returns
    /// whether this call advanced the atom.
    fn publish(&self, scope: &SyncScope, rev: u64, quiet: bool) -> bool {
        self.atom.get().is_some_and(|&atom| {
            sync_publish_external_versioned(scope, atom, &self.published, rev, rev, quiet)
        })
    }
}

struct SyncColInner<T: Send + Sync + 'static, K: Send + Sync + 'static> {
    scope: WeakSyncScope,
    state: RwLock<SyncColState<T, K>>,
    rev: SyncAtom<u64>,
    clock: Arc<RevClock>,
    keys: Arc<SyncKeyRevisions<K>>,
    feed: Arc<SyncFeed<T, K>>,
    id_fn: Arc<dyn Fn(&T) -> K + Send + Sync>,
}

impl<T: Send + Sync + 'static, K: Send + Sync + 'static> Drop for SyncColInner<T, K> {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.upgrade() {
            scope.dispose(self.rev);
        }
    }
}

impl<T, K> SyncColInner<T, K>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
{
    /// Returns the view's current `(version, rows)` unless its atom already holds them.
    fn pending_view(&self, view: &TopKView<T>) -> Option<(u64, Vec<T>)> {
        let id = view.view_id();
        {
            let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
            let version = state.index.view_version(id)?;
            if !state.index.is_view_dirty(id) && view.holds(version) {
                return None;
            }
        }
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        state.index.sync_view(id);
        let version = state.index.view_version(id)?;
        (!view.holds(version)).then(|| (version, state.index.view_mapped(id, |r| (**r).clone())))
    }
}

struct ViewAtomGuard<
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
> {
    inner: Arc<SyncColInner<T, K>>,
    view: Arc<TopKView<T>>,
}

impl<T: Clone + PartialEq + Send + Sync + 'static, K: Ord + Clone + Send + Sync + 'static> Drop
    for ViewAtomGuard<T, K>
{
    fn drop(&mut self) {
        {
            let mut state = self
                .inner
                .state
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            state.views.retain(|v| !Arc::ptr_eq(v, &self.view));
            state.index.unwatch_top_k(self.view.view_id());
        }
        if let Some(scope) = self.inner.scope.upgrade() {
            scope.dispose(self.view.atom());
        }
    }
}

/// Thread-safe incremental reactive collection backed by a 2-level Chunked Sorted Block Index
/// with `O(log N)` mutations and `O(1)` Top-K boundary pruning.
pub struct SyncReactiveCollection<T, K, Id, Cmp, Flt = AcceptAll>
where
    T: Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    scope: SyncScope,
    inner: Arc<SyncColInner<T, K>>,
    _marker: PhantomData<(Id, Cmp, Flt)>,
}

impl<T, K, Id, Cmp, Flt> Clone for SyncReactiveCollection<T, K, Id, Cmp, Flt>
where
    T: Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            inner: Arc::clone(&self.inner),
            _marker: PhantomData,
        }
    }
}

impl<T, K, Id, Cmp, Flt> fmt::Debug for SyncReactiveCollection<T, K, Id, Cmp, Flt>
where
    T: Send + Sync + 'static,
    K: Send + Sync + 'static,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncReactiveCollection")
            .field("rev", &self.inner.rev.id())
            .finish_non_exhaustive()
    }
}

impl<T, K, Id, Cmp> SyncReactiveCollection<T, K, Id, Cmp>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    Id: Fn(&T) -> K + Send + Sync + 'static,
    Cmp: Fn(&T, &T) -> Ordering + Send + Sync + 'static,
{
    /// Creates a collection with every row indexed.
    pub fn new(scope: &SyncScope, id: Id, cmp: Cmp) -> Self {
        Self::with_filter(scope, id, cmp, AcceptAll)
    }
}

impl<T, K, Id, Cmp, Flt> SyncReactiveCollection<T, K, Id, Cmp, Flt>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    Id: Fn(&T) -> K + Send + Sync + 'static,
    Cmp: Fn(&T, &T) -> Ordering + Send + Sync + 'static,
    Flt: ItemFilter<T> + Send + Sync + 'static,
{
    /// Creates a filtered collection. Ties are broken by the extracted key.
    pub fn with_filter(scope: &SyncScope, id: Id, cmp: Cmp, filter: Flt) -> Self {
        let id_fn_arc: Arc<dyn Fn(&T) -> K + Send + Sync> = Arc::new(id);
        let id_fn: ArcIdFn<T, K> = {
            let f = Arc::clone(&id_fn_arc);
            Box::new(move |item: &Arc<T>| f(item))
        };
        let cmp_fn: ArcCmpFn<T> = Box::new(move |a: &Arc<T>, b: &Arc<T>| cmp(a, b));
        let flt_fn: ArcFltFn<T> = Box::new(move |item: &Arc<T>| filter.matches(item));
        let index = Collection::from_parts(id_fn, cmp_fn, flt_fn);

        let clock = Arc::new(RevClock {
            atom: OnceLock::new(),
            counter: AtomicU64::new(0),
            published: AtomicU64::new(0),
            watchers: AtomicUsize::new(0),
        });

        let watch_clock = Arc::clone(&clock);
        let watch_scope = scope.downgrade();
        let unwatch_clock = Arc::clone(&clock);
        let rev = scope.atom_with(
            0u64,
            SyncAtomOptions::new()
                .on_watched(move || {
                    watch_clock.watchers.fetch_add(1, AtomicOrdering::SeqCst);
                    let rev = watch_clock.counter.load(AtomicOrdering::SeqCst);
                    if let Some(sc) = watch_scope.upgrade() {
                        let _ = watch_clock.publish(&sc, rev, false);
                    }
                    None
                })
                .on_unwatched(move || {
                    unwatch_clock.watchers.fetch_sub(1, AtomicOrdering::SeqCst);
                }),
        );
        let _ = clock.atom.set(rev);

        let poll_clock = Arc::clone(&clock);
        let poll_scope = scope.downgrade();
        scope.set_external_poller(rev, move || {
            let rev = poll_clock.counter.load(AtomicOrdering::SeqCst);
            if poll_clock.published.load(AtomicOrdering::Acquire) < rev
                && let Some(sc) = poll_scope.upgrade()
            {
                let _ = poll_clock.publish(&sc, rev, true);
            }
        });

        let inner = Arc::new(SyncColInner {
            scope: scope.downgrade(),
            state: RwLock::new(SyncColState {
                index,
                views: Vec::new(),
            }),
            rev,
            clock,
            keys: SyncKeyRevisions::new(true),
            feed: SyncChangeFeed::new(),
            id_fn: id_fn_arc,
        });

        Self {
            scope: scope.clone(),
            inner,
            _marker: PhantomData,
        }
    }

    /// Returns a zero-copy snapshot of an individual row.
    pub fn get(&self, key: &K) -> Option<Arc<T>> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        state.index.get(key).cloned()
    }

    /// Returns `true` if a row with `key` exists.
    pub fn contains_key(&self, key: &K) -> bool {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .contains_key(key)
    }

    /// Returns a snapshot of the first `k` indexed rows in sort order.
    pub fn get_top_k(&self, k: usize) -> Vec<T> {
        self.get_range(0, k)
    }

    /// Returns a snapshot of `limit` indexed rows starting at `offset` in sort order.
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        state
            .index
            .range(offset, limit)
            .into_iter()
            .map(|r| (**r).clone())
            .collect()
    }

    /// Returns the total number of rows.
    pub fn len(&self) -> usize {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .len()
    }

    /// Whether the collection has any rows.
    pub fn is_empty(&self) -> bool {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .is_empty()
    }

    /// Returns the number of rows matching the index filter.
    pub fn indexed_len(&self) -> usize {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .indexed_len()
    }

    /// Subscribes to committed row-level changes (`Upsert`, `Delete`, `Clear`).
    ///
    /// Listeners run strictly outside the collection's `RwLock` guard.
    ///
    /// Every listener sees changes in commit order, across threads as well: a change committed
    /// while another one is being delivered is queued behind it, and the thread that is already
    /// delivering passes it on. A panicking listener does not stop the others.
    pub fn subscribe_changes(
        &self,
        listener: impl Fn(&[CollectionChange<T, K>]) + Send + Sync + 'static,
    ) -> SyncCleanupFn {
        self.inner.feed.subscribe(&self.scope, listener)
    }

    /// Inserts or replaces a row.
    pub fn upsert(&self, item: T) {
        let row = Arc::new(item);
        let displaced = self.mutate(|index, changes, touched| {
            if let Some(changes) = changes {
                changes.push(CollectionChange::Upsert(Arc::clone(&row)));
            }
            touched.row(|| (self.inner.id_fn)(&row));
            Some(index.replace(row))
        });
        drop(displaced);
    }

    /// Atomically inserts or replaces a batch of rows.
    pub fn upsert_many(&self, items: impl IntoIterator<Item = T>) {
        let batch: Vec<Arc<T>> = items.into_iter().map(Arc::new).collect();
        if batch.is_empty() {
            return;
        }
        let displaced = self.mutate(|index, changes, touched| {
            if let Some(changes) = changes {
                *changes = Changes::Many(
                    batch
                        .iter()
                        .cloned()
                        .map(CollectionChange::Upsert)
                        .collect(),
                );
            }
            for row in &batch {
                touched.row(|| (self.inner.id_fn)(row));
            }
            Some(index.replace_many(batch))
        });
        drop(displaced);
    }

    /// Updates a detached snapshot and migrates changed keys. Returns `false` if the
    /// original row was removed or replaced before publication.
    pub fn update(&self, key: &K, f: impl FnOnce(&T) -> T) -> bool {
        let Some(original) = self.get(key) else {
            return false;
        };
        let next = Arc::new(f(&original));
        let next_id = (self.inner.id_fn)(&next);
        let migrates = next_id != *key;
        // Rows that leave the index, or never enter it, are dropped after the lock is released.
        let row = Arc::clone(&next);
        let displaced = self.mutate(|index, changes, touched| {
            if !index
                .get(key)
                .is_some_and(|cur| Arc::ptr_eq(cur, &original))
            {
                return None;
            }
            if let Some(changes) = changes {
                if migrates {
                    changes.push(CollectionChange::Delete(key.clone()));
                }
                changes.push(CollectionChange::Upsert(Arc::clone(&next)));
            }
            touched.row(|| key.clone());
            let migrated = if migrates {
                touched.row(|| next_id);
                index.delete(key)
            } else {
                None
            };
            Some((migrated, index.replace(row)))
        });
        displaced.is_some()
    }

    /// Deletes a row, returning the removed payload.
    pub fn delete(&self, key: &K) -> Option<Arc<T>> {
        self.mutate(|index, changes, touched| {
            let removed = index.delete(key)?;
            if let Some(changes) = changes {
                changes.push(CollectionChange::Delete(key.clone()));
            }
            touched.row(|| key.clone());
            Some(removed)
        })
    }

    /// Clears all rows and the sorted index.
    pub fn clear(&self) {
        let removed = self.mutate(|index, changes, touched| {
            if index.is_empty() {
                return None;
            }
            if let Some(changes) = changes {
                changes.push(CollectionChange::Clear);
            }
            touched.all();
            Some(index.take_all())
        });
        drop(removed);
    }

    /// An exact, deterministically sorted Top-K signal with `O(1)` boundary pruning and
    /// equality cutoff.
    ///
    /// Every call registers a new view, which writes keep up to date until its signal is passed
    /// to [`SyncScope::dispose`]. Reuse the handle instead of calling this per read.
    pub fn top_k_signal(&self, k: usize) -> SyncComputed<Vec<T>> {
        let (view_id, rows, version) = {
            let mut state = self
                .inner
                .state
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let view_id = state.index.watch_top_k(k);
            let rows = state.index.view_mapped(view_id, |r| (**r).clone());
            let version = state.index.view_version(view_id).unwrap_or(0);
            (view_id, rows, version)
        };

        let weak = Arc::downgrade(&self.inner);
        let view = TopKView::create(&self.scope, view_id, version, rows, move |view| {
            let inner = weak.upgrade()?;
            let scope = inner.scope.upgrade()?;
            let (version, rows) = inner.pending_view(view)?;
            Some((scope, version, rows))
        });
        self.inner
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .views
            .push(Arc::clone(&view));

        let guard = ViewAtomGuard {
            inner: Arc::clone(&self.inner),
            view,
        };
        self.scope.computed(move |cx| {
            let guard = &guard;
            cx.get(guard.view.atom())
        })
    }

    /// A sorted offset/limit window signal.
    pub fn range_signal(&self, offset: usize, limit: usize) -> SyncComputed<Vec<T>> {
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(inner.rev);
            let state = inner.state.read().unwrap_or_else(PoisonError::into_inner);
            state
                .index
                .range(offset, limit)
                .into_iter()
                .map(|r| (**r).clone())
                .collect()
        })
    }

    /// Derives a thread-safe reactive aggregate over all indexed rows in sort order.
    pub fn aggregate_signal<R>(
        &self,
        reducer: impl Fn(&[T]) -> R + Send + Sync + 'static,
    ) -> SyncComputed<R>
    where
        R: PartialEq + Send + Sync + 'static,
    {
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(inner.rev);
            let rows: Vec<T> = {
                let state = inner.state.read().unwrap_or_else(PoisonError::into_inner);
                let total = state.index.indexed_len();
                state
                    .index
                    .range(0, total)
                    .into_iter()
                    .map(|r| (**r).clone())
                    .collect()
            };
            reducer(&rows)
        })
    }

    /// Groups all indexed rows into a sorted [`BTreeMap<G, Vec<T>>`] preserving index order within
    /// each group.
    pub fn group_by_signal<G>(
        &self,
        key_of: impl Fn(&T) -> G + Send + Sync + 'static,
    ) -> SyncComputed<BTreeMap<G, Vec<T>>>
    where
        G: Ord + Send + Sync + 'static,
    {
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(inner.rev);
            let rows: Vec<T> = {
                let state = inner.state.read().unwrap_or_else(PoisonError::into_inner);
                let total = state.index.indexed_len();
                state
                    .index
                    .range(0, total)
                    .into_iter()
                    .map(|r| (**r).clone())
                    .collect()
            };
            let mut groups: BTreeMap<G, Vec<T>> = BTreeMap::new();
            for row in rows {
                let key = key_of(&row);
                groups.entry(key).or_default().push(row);
            }
            groups
        })
    }

    /// A reactive signal tracking total row count.
    pub fn len_signal(&self) -> SyncComputed<usize> {
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(inner.rev);
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .len()
        })
    }

    /// A reactive signal tracking indexed (filter-matching) row count.
    pub fn indexed_len_signal(&self) -> SyncComputed<usize> {
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(inner.rev);
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .indexed_len()
        })
    }

    /// A reactive signal tracking one row by key. Only writes to this key wake it.
    pub fn get_signal(&self, key: K) -> SyncComputed<Option<T>> {
        let rev = self.inner.keys.of(&self.scope, &key);
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(rev.atom());
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .get(&key)
                .map(|r| (**r).clone())
        })
    }

    /// A reactive signal tracking membership of one key. Only writes to this key wake it.
    pub fn has_signal(&self, key: K) -> SyncComputed<bool> {
        let rev = self.inner.keys.of(&self.scope, &key);
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(rev.atom());
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .contains_key(&key)
        })
    }

    /// A reactive filtered Top-K signal.
    pub fn top_k_filtered_signal(
        &self,
        k: usize,
        predicate: impl Fn(&T) -> bool + Send + Sync + 'static,
    ) -> SyncComputed<Vec<T>> {
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(inner.rev);
            let state = inner.state.read().unwrap_or_else(PoisonError::into_inner);
            let total = state.index.indexed_len();
            if k == 0 || total == 0 {
                return Vec::new();
            }
            let mut out = Vec::with_capacity(k.min(total));
            for row in state.index.range(0, total) {
                if predicate(row) {
                    out.push((**row).clone());
                    if out.len() >= k {
                        break;
                    }
                }
            }
            out
        })
    }

    /// Applies `mutate` under the index write lock. When it reports a change (`Some`), stamps
    /// the next revision and queues the row changes under the same lock, then publishes every
    /// affected signal and delivers the queue after the lock is released.
    ///
    /// `mutate` records row changes only if it is given a buffer, and returns every row it
    /// removes so that the caller drops them unlocked. It reports the keys of the rows it changes.
    fn mutate<R>(
        &self,
        mutate: impl FnOnce(
            &mut SyncIndex<T, K>,
            Option<&mut SharedChanges<T, K>>,
            &mut SyncTouched<'_, K>,
        ) -> Option<R>,
    ) -> Option<R> {
        let feed = &self.inner.feed;
        let (out, rev, dirty, keys) = {
            let mut state = self
                .inner
                .state
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let mut changes = feed.is_active().then(Changes::default);
            let mut touched = self.inner.keys.commit();
            let out = mutate(&mut state.index, changes.as_mut(), &mut touched)?;
            if let Some(changes) = changes {
                feed.push(Source::current(), changes);
            }
            let rev = self
                .inner
                .clock
                .counter
                .fetch_add(1, AtomicOrdering::SeqCst)
                + 1;
            let keys = touched.finish(rev);
            (out, rev, collect_dirty_watched(&mut state), keys)
        };
        let is_unseen = dirty.is_empty() && keys.is_empty();
        let clock = &self.inner.clock;
        let wants_revision =
            || self.scope.has_commit_observers() || clock.watchers.load(AtomicOrdering::SeqCst) > 0;
        let views_and_revision = || {
            for (view, version, rows) in dirty {
                view.publish(&self.scope, version, rows, false);
            }
            if wants_revision() {
                let advanced = clock.publish(&self.scope, rev, false);
                if self.scope.has_commit_observers() && !advanced {
                    // A racing writer already published a newer revision, which also invalidates
                    // every window for this write. Re-commit that revision unchanged so commit
                    // observers still receive exactly one revision event per write.
                    self.scope.update(self.inner.rev, |current| *current);
                }
            }
        };
        let publish = || {
            if is_unseen && !wants_revision() {
                return;
            }
            self.scope.batch(|| {
                if keys.is_empty() {
                    views_and_revision();
                    return;
                }
                // A later write only repairs the signals of its own keys, so a panicking commit
                // observer must not keep these from being told.
                let mut panics = CallbackPanics::default();
                panics.run(views_and_revision);
                panics.run(|| keys.publish(&self.scope));
                panics.finish();
            });
        };
        feed.deliver_after(publish, expand_shared);
        Some(out)
    }
}

fn collect_dirty_watched<T, K>(state: &mut SyncColState<T, K>) -> Vec<DirtyView<T>>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
{
    let mut dirty = Vec::new();
    for view in &state.views {
        let id = view.view_id();
        if view.is_watched() && state.index.sync_view(id) {
            let version = state.index.view_version(id).unwrap_or(0);
            let rows = state.index.view_mapped(id, |r| (**r).clone());
            dirty.push((Arc::clone(view), version, rows));
        }
    }
    dirty
}

#[cfg(feature = "protocol")]
impl<T, K, Id, Cmp, Flt> zwire_protocol::SyncCollectionBridgeTarget
    for SyncReactiveCollection<T, K, Id, Cmp, Flt>
where
    T: zwire_protocol::WireCodec + Clone + PartialEq + Send + Sync + 'static,
    K: zwire_protocol::WireCodec + Ord + Clone + Send + Sync + 'static,
    Id: Fn(&T) -> K + Send + Sync + 'static,
    Cmp: Fn(&T, &T) -> Ordering + Send + Sync + 'static,
    Flt: ItemFilter<T> + Send + Sync + 'static,
{
    fn tracks_origin(&self) -> bool {
        true
    }

    fn check_patch(
        &self,
        patch: &zwire_protocol::CollectionPatch,
    ) -> Result<(), zwire_protocol::WireError> {
        patch.check::<T, K>()
    }

    fn apply_patch(
        &self,
        patch: &zwire_protocol::CollectionPatch,
    ) -> Result<(), zwire_protocol::WireError> {
        match patch.op {
            zwire_protocol::CollectionPatchOp::Upsert => {
                let wire = patch
                    .item
                    .as_ref()
                    .ok_or(zwire_protocol::WireError::MissingField("item"))?;
                self.upsert(T::from_wire(wire)?);
                Ok(())
            }
            zwire_protocol::CollectionPatchOp::Delete => {
                let wire = patch
                    .id
                    .as_ref()
                    .ok_or(zwire_protocol::WireError::MissingField("id"))?;
                let id = K::from_wire(wire)?;
                drop(self.delete(&id));
                Ok(())
            }
            zwire_protocol::CollectionPatchOp::Clear => {
                self.clear();
                Ok(())
            }
        }
    }

    fn subscribe_changes(
        &self,
        listener: Arc<dyn Fn(&[zwire_protocol::CollectionWireDelta]) + Send + Sync>,
    ) -> SyncCleanupFn {
        let id_fn = Arc::clone(&self.inner.id_fn);
        self.inner
            .feed
            .subscribe(&self.scope, move |changes: &[CollectionChange<T, K>]| {
                let wire_deltas: Vec<zwire_protocol::CollectionWireDelta> = changes
                    .iter()
                    .map(|c| match c {
                        CollectionChange::Upsert(item) => {
                            zwire_protocol::CollectionWireDelta::Upsert {
                                id: id_fn(item).to_wire(),
                                item: item.to_wire(),
                            }
                        }
                        CollectionChange::Delete(id) => {
                            zwire_protocol::CollectionWireDelta::Delete(id.to_wire())
                        }
                        CollectionChange::Clear => zwire_protocol::CollectionWireDelta::Clear,
                    })
                    .collect();
                listener(&wire_deltas);
            })
    }

    fn row_id(&self, item: &zwire_protocol::WireValue) -> Option<zwire_protocol::WireValue> {
        let row = T::from_wire(item).ok()?;
        Some((self.inner.id_fn)(&row).to_wire())
    }

    fn read_row(&self, id: &zwire_protocol::WireValue) -> Option<zwire_protocol::WireValue> {
        Some(self.get(&K::from_wire(id).ok()?)?.to_wire())
    }

    fn snapshot_wire(&self) -> Vec<zwire_protocol::WireValue> {
        let rows: Vec<Arc<T>> = {
            let state = self
                .inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            state.index.iter_all().cloned().collect()
        };
        rows.into_iter().map(|r| (*r).to_wire()).collect()
    }

    fn replace_snapshot(
        &self,
        rows: &[zwire_protocol::WireValue],
    ) -> Result<(), zwire_protocol::WireError> {
        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            decoded.push(T::from_wire(row)?);
        }
        self.clear();
        self.upsert_many(decoded);
        Ok(())
    }
}
