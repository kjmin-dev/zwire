//! High-throughput thread-safe reactive collection backed directly by
//! [`zwire_collections::KeyedCollection`] (`BTreeSet<(S, K, u32)>` ordered index with cached
//! `(S, K)` Top-K boundary pruning).
//!
//! Mirrors [`crate::PureReactiveCollection`] 1:1 on [`SyncScope`]: user `update` callbacks and
//! all [`SyncScope`] calls execute strictly outside the collection's `RwLock` guards (pure index
//! predicates `id`, `sort_key`, and `filter` run under the index lock without ever acquiring
//! [`SyncScope`]'s lock), and `top_k_signal` returns a direct [`SyncSignal<Vec<T>>`] without an
//! intermediate `SyncComputed` wrapper.
//!
//! Top-K signals are refreshed with versioned publications (see `sync_top_k`): each refresh is
//! an immutable `(view version, rows)` pair that the arena accepts only if it is newer than what
//! the signal already holds, so racing writers, unwatched readers, and new subscribers can never
//! regress a signal or miss a committed write.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use std::sync::{PoisonError, RwLock};

use zwire_collections::{AcceptAll, ItemFilter, KeyedCollection, TopKViewId};
use zwire_core::internal::CallbackPanics;
use zwire_core::{SyncAtom, SyncCleanupFn, SyncComputed, SyncScope, SyncSignal, WeakSyncScope};

use crate::CollectionChange;
use crate::change_feed::{Changes, Source, SyncChangeFeed};
use crate::key_revisions::{SyncKeyRevisions, SyncTouched};
use crate::owned::SyncOwned;
use crate::sync_reactive_collection::{SharedChanges, expand_shared};
use crate::sync_top_k::{DirtyView, TopKView};

type ArcIdFn<T, K> = Box<dyn Fn(&Arc<T>) -> K + Send + Sync>;
type ArcSkFn<T, S> = Box<dyn Fn(&Arc<T>) -> S + Send + Sync>;
type ArcFltFn<T> = Box<dyn Fn(&Arc<T>) -> bool + Send + Sync>;
type SyncPureIndex<T, K, S> =
    KeyedCollection<Arc<T>, K, S, ArcIdFn<T, K>, ArcSkFn<T, S>, ArcFltFn<T>>;

struct SyncPureState<T, K, S>
where
    T: Send + Sync + 'static,
    K: Send + Sync + 'static,
    S: Send + Sync + 'static,
{
    index: SyncPureIndex<T, K, S>,
    views: Vec<Arc<TopKView<T>>>,
    cached_top_k: BTreeMap<usize, SyncAtom<Vec<T>>>,
    revision: Option<SyncAtom<u64>>,
}

struct SyncPureInner<T, K, S>
where
    T: Send + Sync + 'static,
    K: Send + Sync + 'static,
    S: Send + Sync + 'static,
{
    scope: WeakSyncScope,
    state: RwLock<SyncPureState<T, K, S>>,
    keys: Arc<SyncKeyRevisions<K>>,
    feed: Arc<SyncChangeFeed<CollectionChange<T, K>, SharedChanges<T, K>>>,
}

impl<T, K, S> Drop for SyncPureInner<T, K, S>
where
    T: Send + Sync + 'static,
    K: Send + Sync + 'static,
    S: Send + Sync + 'static,
{
    fn drop(&mut self) {
        let state = self.state.get_mut();
        let revision = state.unwrap_or_else(PoisonError::into_inner).revision;
        if let Some(revision) = revision
            && let Some(scope) = self.scope.upgrade()
        {
            scope.dispose(revision);
        }
    }
}

impl<T, K, S> SyncPureInner<T, K, S>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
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

/// Thread-safe high-throughput reactive collection backed directly by
/// [`zwire_collections::KeyedCollection`] (`BTreeSet<(S, K, u32)>` with cached `(S, K)` Top-K
/// boundary pruning).
pub struct SyncPureReactiveCollection<T, K, S, IdFn, SkFn, Flt = AcceptAll>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
    IdFn: Fn(&T) -> K + Send + Sync + 'static,
    SkFn: Fn(&T) -> S + Send + Sync + 'static,
    Flt: ItemFilter<T> + Send + Sync + 'static,
{
    scope: SyncScope,
    id: Arc<IdFn>,
    inner: Arc<SyncPureInner<T, K, S>>,
    _marker: PhantomData<(SkFn, Flt)>,
}

impl<T, K, S, IdFn, SkFn, Flt> fmt::Debug for SyncPureReactiveCollection<T, K, S, IdFn, SkFn, Flt>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
    IdFn: Fn(&T) -> K + Send + Sync + 'static,
    SkFn: Fn(&T) -> S + Send + Sync + 'static,
    Flt: ItemFilter<T> + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("SyncPureReactiveCollection");
        if let Ok(state) = self.inner.state.try_read() {
            s.field("len", &state.index.len())
                .field("indexed_len", &state.index.indexed_len())
                .field("version", &state.index.version());
        } else {
            s.field("state", &"<locked>");
        }
        s.finish_non_exhaustive()
    }
}

impl<T, K, S, IdFn, SkFn> SyncPureReactiveCollection<T, K, S, IdFn, SkFn, AcceptAll>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
    IdFn: Fn(&T) -> K + Send + Sync + 'static,
    SkFn: Fn(&T) -> S + Send + Sync + 'static,
{
    /// Creates an unfiltered thread-safe sort-key reactive collection bound to `scope`.
    pub fn new(scope: &SyncScope, get_id: IdFn, sort_key: SkFn) -> Self {
        Self::from_parts(scope, get_id, sort_key, AcceptAll)
    }
}

impl<T, K, S, IdFn, SkFn, Flt> SyncPureReactiveCollection<T, K, S, IdFn, SkFn, Flt>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
    IdFn: Fn(&T) -> K + Send + Sync + 'static,
    SkFn: Fn(&T) -> S + Send + Sync + 'static,
    Flt: Fn(&T) -> bool + Send + Sync + 'static,
{
    /// Creates a filtered thread-safe sort-key reactive collection bound to `scope`.
    pub fn with_filter(scope: &SyncScope, get_id: IdFn, sort_key: SkFn, filter: Flt) -> Self {
        Self::from_parts(scope, get_id, sort_key, filter)
    }
}

impl<T, K, S, IdFn, SkFn, Flt> SyncPureReactiveCollection<T, K, S, IdFn, SkFn, Flt>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
    IdFn: Fn(&T) -> K + Send + Sync + 'static,
    SkFn: Fn(&T) -> S + Send + Sync + 'static,
    Flt: ItemFilter<T> + Send + Sync + 'static,
{
    /// Creates a thread-safe sort-key reactive collection with any [`ItemFilter<T>`]
    /// implementation.
    pub fn from_parts(scope: &SyncScope, get_id: IdFn, sort_key: SkFn, filter: Flt) -> Self {
        let id = Arc::new(get_id);
        let id_for_col = Arc::clone(&id);
        let id_fn: ArcIdFn<T, K> = Box::new(move |item: &Arc<T>| id_for_col(item));
        let sk_fn: ArcSkFn<T, S> = Box::new(move |item: &Arc<T>| sort_key(item));
        let flt_fn: ArcFltFn<T> = Box::new(move |item: &Arc<T>| filter.matches(item));
        let index = KeyedCollection::from_parts(id_fn, sk_fn, flt_fn);

        Self {
            scope: scope.clone(),
            id,
            inner: Arc::new(SyncPureInner {
                scope: scope.downgrade(),
                state: RwLock::new(SyncPureState {
                    index,
                    views: Vec::new(),
                    cached_top_k: BTreeMap::new(),
                    revision: None,
                }),
                keys: SyncKeyRevisions::new(false),
                feed: SyncChangeFeed::new(),
            }),
            _marker: PhantomData,
        }
    }

    /// Total number of stored items (including items excluded by the filter).
    #[inline]
    pub fn len(&self) -> usize {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .len()
    }

    /// Returns `true` if the collection stores no items.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .is_empty()
    }

    /// Number of items currently passing the filter and present in the sorted index.
    #[inline]
    pub fn indexed_len(&self) -> usize {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .indexed_len()
    }

    /// Returns a zero-copy `Arc<T>` snapshot of the stored item for `id`, if present.
    #[inline]
    pub fn get(&self, id: &K) -> Option<Arc<T>> {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .get(id)
            .cloned()
    }

    /// Returns `true` if `id` exists in the collection.
    #[inline]
    pub fn contains_key(&self, id: &K) -> bool {
        self.inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .contains_key(id)
    }

    /// Returns a cloned snapshot of the current top `k` indexed items.
    #[inline]
    pub fn get_top_k(&self, k: usize) -> Vec<T> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        state
            .index
            .top_k_refs(k)
            .into_iter()
            .map(|r| (**r).clone())
            .collect()
    }

    /// Returns a cloned snapshot of the sorted window `[offset, offset + limit)`.
    #[inline]
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        state
            .index
            .range_refs(offset, limit)
            .into_iter()
            .map(|r| (**r).clone())
            .collect()
    }

    fn rev_atom(&self) -> SyncAtom<u64> {
        {
            let state = self
                .inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(atom) = state.revision {
                return atom;
            }
        }
        let ver = self
            .inner
            .state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .index
            .version();
        let candidate = self.scope.atom(ver);
        let existing = {
            let mut state = self
                .inner
                .state
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(prev) = state.revision {
                Some(prev)
            } else {
                state.revision = Some(candidate);
                None
            }
        };
        if let Some(prev) = existing {
            let _ = self.scope.dispose(candidate);
            prev
        } else {
            candidate
        }
    }

    /// Subscribes to local row mutations (`Upsert`, `Delete`, `Clear`) invoked outside locks.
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

    /// Reactive sorted window signal `[offset, offset + limit)`.
    pub fn range_signal(&self, offset: usize, limit: usize) -> SyncComputed<Vec<T>> {
        let rev = self.rev_atom();
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(rev);
            let state = inner.state.read().unwrap_or_else(PoisonError::into_inner);
            state
                .index
                .range_refs(offset, limit)
                .into_iter()
                .map(|r| (**r).clone())
                .collect()
        })
    }

    /// Reactive per-key row signal (`Option<T>`). Only writes to this key wake it.
    pub fn get_signal(&self, id: K) -> SyncComputed<Option<T>> {
        let rev = self.inner.keys.of(&self.scope, &id);
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(rev.atom());
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .get(&id)
                .map(|r| (**r).clone())
        })
    }

    /// Reactive per-key membership signal. Only writes to this key wake it.
    pub fn has_signal(&self, id: K) -> SyncComputed<bool> {
        let rev = self.inner.keys.of(&self.scope, &id);
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(rev.atom());
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .contains_key(&id)
        })
    }

    /// Reactive total row count signal.
    pub fn len_signal(&self) -> SyncComputed<usize> {
        let rev = self.rev_atom();
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(rev);
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .len()
        })
    }

    /// Reactive indexed (filter-passing) row count signal.
    pub fn indexed_len_signal(&self) -> SyncComputed<usize> {
        let rev = self.rev_atom();
        let inner = Arc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(rev);
            inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .index
                .indexed_len()
        })
    }

    /// Derives a reactive aggregate value over all indexed rows.
    pub fn aggregate_signal<R>(
        &self,
        reducer: impl Fn(&[T]) -> R + Send + Sync + 'static,
    ) -> SyncComputed<R>
    where
        R: PartialEq + Send + Sync + 'static,
    {
        let rows = SyncOwned::new(&self.scope, self.range_signal(0, usize::MAX));
        self.scope
            .computed(move |cx| cx.with(rows.handle(), |slice| reducer(slice)))
    }

    /// Groups all indexed rows by `key_of` in collection sort order.
    pub fn group_by_signal<G>(
        &self,
        key_of: impl Fn(&T) -> G + Send + Sync + 'static,
    ) -> SyncComputed<BTreeMap<G, Vec<T>>>
    where
        G: Ord + Send + Sync + 'static,
    {
        let rows = SyncOwned::new(&self.scope, self.range_signal(0, usize::MAX));
        self.scope.computed(move |cx| {
            cx.with(rows.handle(), |slice| {
                let mut map: BTreeMap<G, Vec<T>> = BTreeMap::new();
                for item in slice {
                    map.entry(key_of(item)).or_default().push(item.clone());
                }
                map
            })
        })
    }

    /// Inserts or replaces an item and incrementally updates any affected watched Top-K signals.
    pub fn upsert(&self, item: T) {
        let row = Arc::new(item);
        let displaced = self.mutate(|index, changes, touched| {
            if let Some(changes) = changes {
                changes.push(CollectionChange::Upsert(Arc::clone(&row)));
            }
            touched.row(|| (self.id)(&row));
            Some(index.replace(row))
        });
        drop(displaced);
    }

    /// Inserts or replaces a batch of items and updates any affected watched Top-K signals.
    pub fn upsert_many<I>(&self, items: I)
    where
        I: IntoIterator<Item = T>,
    {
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
                touched.row(|| (self.id)(row));
            }
            Some(index.replace_many(batch))
        });
        drop(displaced);
    }

    /// Updates a detached snapshot and migrates changed keys. Returns `false` if the
    /// original row was removed or replaced before publication.
    pub fn update(&self, id: &K, f: impl FnOnce(&T) -> T) -> bool {
        let Some(original) = self.get(id) else {
            return false;
        };
        let next = Arc::new(f(&original));
        let next_id = (self.id)(&next);
        let migrates = next_id != *id;
        // Rows that leave the index, or never enter it, are dropped after the lock is released.
        let row = Arc::clone(&next);
        let displaced = self.mutate(|index, changes, touched| {
            if !index.get(id).is_some_and(|cur| Arc::ptr_eq(cur, &original)) {
                return None;
            }
            if let Some(changes) = changes {
                if migrates {
                    changes.push(CollectionChange::Delete(id.clone()));
                }
                changes.push(CollectionChange::Upsert(Arc::clone(&next)));
            }
            touched.row(|| id.clone());
            let migrated = if migrates {
                touched.row(|| next_id);
                index.delete(id)
            } else {
                None
            };
            Some((migrated, index.replace(row)))
        });
        displaced.is_some()
    }

    /// Deletes an item by key, returning the removed `Arc<T>` payload if present.
    pub fn delete(&self, id: &K) -> Option<Arc<T>> {
        self.mutate(|index, changes, touched| {
            let removed = index.delete(id)?;
            if let Some(changes) = changes {
                changes.push(CollectionChange::Delete(id.clone()));
            }
            touched.row(|| id.clone());
            Some(removed)
        })
    }

    /// Removes all items from the collection.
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

    /// Creates (or returns a cached live) first-class reactive [`SyncSignal<Vec<T>>`] tracking
    /// the exact top `k` items.
    ///
    /// Mutations strictly outside the K-th boundary skip materialization and propagation in `O(1)`.
    pub fn top_k_signal(&self, k: usize) -> SyncSignal<Vec<T>> {
        self.prune_disposed_views();
        loop {
            let cached = {
                let state = self
                    .inner
                    .state
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                state.cached_top_k.get(&k).copied()
            };
            if let Some(atom) = cached
                && self.scope.contains_node(atom.id())
            {
                return atom.as_signal();
            }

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
            let view_atom = view.atom();

            let existing = {
                let mut state = self
                    .inner
                    .state
                    .write()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(&prev) = state.cached_top_k.get(&k) {
                    state.index.unwatch_top_k(view_id);
                    Some(prev)
                } else {
                    state.views.push(view);
                    state.cached_top_k.insert(k, view_atom);
                    None
                }
            };

            if let Some(prev) = existing {
                self.scope.dispose(view_atom);
                if self.scope.contains_node(prev.id()) {
                    return prev.as_signal();
                }
                self.prune_disposed_views();
                continue;
            }

            return view_atom.as_signal();
        }
    }

    /// Unregisters a previously created Top-K signal view and disposes its reactive node in the
    /// owning [`SyncScope`].
    pub fn dispose_top_k_signal(&self, sig: SyncSignal<Vec<T>>) -> bool {
        let target = sig.id();
        let removed_view = {
            let mut state = self
                .inner
                .state
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            state.cached_top_k.retain(|_, atom| atom.id() != target);
            let removed = state
                .views
                .iter()
                .position(|v| v.atom().id() == target)
                .map(|idx| state.views.swap_remove(idx).view_id());
            if let Some(view_id) = removed {
                state.index.unwatch_top_k(view_id);
            }
            removed
        };
        let disposed = self.scope.dispose(sig);
        removed_view.is_some() || disposed
    }

    fn prune_disposed_views(&self) {
        let candidate_ids: Vec<zwire_core::NodeId> = {
            let state = self
                .inner
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            state.views.iter().map(|v| v.atom().id()).collect()
        };
        let dead_ids: Vec<zwire_core::NodeId> = candidate_ids
            .into_iter()
            .filter(|&id| !self.scope.contains_node(id))
            .collect();
        if dead_ids.is_empty() {
            return;
        }
        let mut state = self
            .inner
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let removed: Vec<TopKViewId> = state
            .views
            .extract_if(.., |v| dead_ids.contains(&v.atom().id()))
            .map(|v| v.view_id())
            .collect();
        for vid in removed {
            state.index.unwatch_top_k(vid);
        }
        state
            .cached_top_k
            .retain(|_, atom| !dead_ids.contains(&atom.id()));
    }

    /// Applies `mutate` under the index write lock. When it reports a change (`Some`), queues the
    /// row changes under the same lock, then publishes every affected watched view and delivers
    /// the queue after the lock is released.
    ///
    /// `mutate` records row changes only if it is given a buffer, and returns every row it
    /// removes so that the caller drops them unlocked. It reports the keys of the rows it changes.
    fn mutate<R>(
        &self,
        mutate: impl FnOnce(
            &mut SyncPureIndex<T, K, S>,
            Option<&mut SharedChanges<T, K>>,
            &mut SyncTouched<'_, K>,
        ) -> Option<R>,
    ) -> Option<R> {
        let feed = &self.inner.feed;
        let (out, dirty, rev_update, keys) = {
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
            let rev_update = state.revision.map(|atom| (atom, state.index.version()));
            let keys = touched.finish(state.index.version());
            (out, collect_dirty_watched(&mut state), rev_update, keys)
        };
        let publish = || {
            let views = || {
                for (view, version, rows) in dirty {
                    view.publish(&self.scope, version, rows, false);
                }
            };
            let revision = || {
                if let Some((atom, ver)) = rev_update {
                    self.scope.set(atom, ver);
                }
            };
            if keys.is_empty() {
                views();
                revision();
                return;
            }
            // A later write only repairs the signals of its own keys, so a panicking effect must
            // not keep these from being told.
            let mut panics = CallbackPanics::default();
            panics.run(views);
            panics.run(|| {
                self.scope.batch(|| {
                    revision();
                    keys.publish(&self.scope);
                });
            });
            panics.finish();
        };
        feed.deliver_after(publish, expand_shared);
        Some(out)
    }
}

#[cfg(feature = "protocol")]
impl<T, K, S, IdFn, SkFn, Flt> zwire_protocol::SyncCollectionBridgeTarget
    for SyncPureReactiveCollection<T, K, S, IdFn, SkFn, Flt>
where
    T: zwire_protocol::WireCodec + Clone + PartialEq + Send + Sync + 'static,
    K: zwire_protocol::WireCodec + Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
    IdFn: Fn(&T) -> K + Send + Sync + 'static,
    SkFn: Fn(&T) -> S + Send + Sync + 'static,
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
        let get_id = Arc::clone(&self.id);
        self.inner
            .feed
            .subscribe(&self.scope, move |changes: &[CollectionChange<T, K>]| {
                let wire_deltas: Vec<zwire_protocol::CollectionWireDelta> = changes
                    .iter()
                    .map(|c| match c {
                        CollectionChange::Upsert(item) => {
                            zwire_protocol::CollectionWireDelta::Upsert {
                                id: get_id(item).to_wire(),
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
        Some((self.id)(&row).to_wire())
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
        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            items.push(T::from_wire(row)?);
        }
        self.clear();
        self.upsert_many(items);
        Ok(())
    }
}

impl<T, K, S, IdFn, SkFn, Flt> Drop for SyncPureReactiveCollection<T, K, S, IdFn, SkFn, Flt>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
    IdFn: Fn(&T) -> K + Send + Sync + 'static,
    SkFn: Fn(&T) -> S + Send + Sync + 'static,
    Flt: ItemFilter<T> + Send + Sync + 'static,
{
    /// Leaves every surviving Top-K signal holding the final rows: once the index is gone, an
    /// unwatched signal can no longer be refreshed on read.
    fn drop(&mut self) {
        let pending: Vec<DirtyView<T>> = {
            let mut state = self
                .inner
                .state
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let state = &mut *state;
            let mut out = Vec::new();
            for view in &state.views {
                let id = view.view_id();
                state.index.sync_view(id);
                let version = state.index.view_version(id).unwrap_or(0);
                if !view.holds(version) {
                    let rows = state.index.view_mapped(id, |r| (**r).clone());
                    out.push((Arc::clone(view), version, rows));
                }
            }
            out
        };
        for (view, version, rows) in pending {
            view.publish(&self.scope, version, rows, true);
        }
    }
}

fn collect_dirty_watched<T, K, S>(state: &mut SyncPureState<T, K, S>) -> Vec<DirtyView<T>>
where
    T: Clone + PartialEq + Send + Sync + 'static,
    K: Ord + Clone + Send + Sync + 'static,
    S: Ord + Copy + Send + Sync + 'static,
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
