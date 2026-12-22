use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::{Rc, Weak};
use alloc::vec::Vec;
use core::cell::{Cell, OnceCell, RefCell};
use core::cmp::Ordering;
use core::marker::PhantomData;
#[path = "reactive_index.rs"]
mod reactive_index;
use reactive_index::{BulkOutcome, Index, RowDelta};

use zwire_collections::{AcceptAll, ItemFilter, TopKViewId};
use zwire_core::internal::{
    alloc_token, batch_depth, create_external_signal, emit_external, is_node_alive,
    propagate_external, remove_flush_hook, schedule_flush_hook, update_external_silent,
};
use zwire_core::{Atom, CleanupFn, Computed, NodeId, Scope, WeakScope};

use crate::change_feed::{ChangeFeed, LOCAL};
use crate::owned::Owned;

/// Row-level change emitted by [`ReactiveCollection::subscribe_changes`],
/// [`crate::SyncReactiveCollection::subscribe_changes`], and
/// [`crate::TransactionalCollection::subscribe_changes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollectionChange<T, K> {
    /// A row was inserted or replaced.
    Upsert(T),
    /// A row was removed by key.
    Delete(K),
    /// All rows were cleared.
    Clear,
}

struct FlushTokenGuard {
    scope: WeakScope,
    token: u64,
}

impl Drop for FlushTokenGuard {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.upgrade() {
            remove_flush_hook(&scope, self.token);
        }
    }
}

type KeyRevisions<K> = RefCell<BTreeMap<K, (Atom<u64>, Weak<KeyRevision<K>>)>>;

/// Revision of one row, shared by the signals of its key and listed while any of them lives.
struct KeyRevision<K: Ord + 'static> {
    atom: Owned<Atom<u64>>,
    id: K,
    listed: Weak<KeyRevisions<K>>,
}

impl<K: Ord + 'static> Drop for KeyRevision<K> {
    fn drop(&mut self) {
        let Some(listed) = self.listed.upgrade() else {
            return;
        };
        let removed = listed.borrow_mut().remove_entry(&self.id);
        drop(removed);
    }
}

struct WatchedTopK {
    view_id: TopKViewId,
    signal_id: NodeId,
    watched: Rc<Cell<bool>>,
    dirty_notified: Rc<Cell<bool>>,
}

struct WatchedFilteredTopK<T, K> {
    k: usize,
    predicate: Rc<dyn Fn(&T) -> bool>,
    signal_id: NodeId,
    watched: Rc<Cell<bool>>,
    dirty: Rc<Cell<bool>>,
    dirty_notified: Rc<Cell<bool>>,
    boundary: Rc<RefCell<(usize, Option<(u128, K)>)>>,
}

impl<T, K> Clone for WatchedFilteredTopK<T, K> {
    fn clone(&self) -> Self {
        Self {
            k: self.k,
            predicate: Rc::clone(&self.predicate),
            signal_id: self.signal_id,
            watched: Rc::clone(&self.watched),
            dirty: Rc::clone(&self.dirty),
            dirty_notified: Rc::clone(&self.dirty_notified),
            boundary: Rc::clone(&self.boundary),
        }
    }
}

enum DirtyTarget<T, K> {
    TopK(TopKViewId, NodeId),
    Filtered(WatchedFilteredTopK<T, K>),
}

/// Reactive bridge wrapping [`zwire_collections::Collection`] with [`zwire_core::Scope`].
///
/// Exposes [`Self::top_k_signal`] and [`Self::top_k_filtered_signal`] as first-class `F_EXTERNAL`
/// reactive [`Computed<Vec<T>>`] signals with `O(1)` Top-K boundary pruning, batched single-pass
/// materialization via core flush hooks, `O(1)` per-key [`Self::get_signal`]/[`Self::has_signal`],
/// and STM `Draft` compatibility.
pub struct ReactiveCollection<T, K, IdFn, Cmp, Flt = AcceptAll>
where
    T: Clone + PartialEq + 'static,
    K: Ord + Clone + 'static,
    IdFn: Fn(&T) -> K + 'static,
    Cmp: Fn(&T, &T) -> Ordering + 'static,
    Flt: ItemFilter<T> + 'static,
{
    scope: Scope,
    inner: Rc<Index<T, K>>,
    policy_type: PhantomData<(IdFn, Cmp, Flt)>,
    views: Rc<RefCell<Vec<WatchedTopK>>>,
    filtered_views: Rc<RefCell<Vec<WatchedFilteredTopK<T, K>>>>,
    cached_top_k: Rc<RefCell<BTreeMap<usize, Computed<Vec<T>>>>>,
    /// Shared with the signals that read it.
    query_revision: Rc<OnceCell<Rc<Owned<Atom<u64>>>>>,
    key_revisions: Rc<KeyRevisions<K>>,
    feed: Rc<ChangeFeed<CollectionChange<T, K>>>,
    flush_guard: Rc<FlushTokenGuard>,
    flush_scheduled: Rc<Cell<bool>>,
}

impl<T, K, IdFn, Cmp, Flt> Clone for ReactiveCollection<T, K, IdFn, Cmp, Flt>
where
    T: Clone + PartialEq + 'static,
    K: Ord + Clone + 'static,
    IdFn: Fn(&T) -> K + 'static,
    Cmp: Fn(&T, &T) -> Ordering + 'static,
    Flt: ItemFilter<T> + 'static,
{
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            inner: Rc::clone(&self.inner),
            policy_type: PhantomData,
            views: Rc::clone(&self.views),
            filtered_views: Rc::clone(&self.filtered_views),
            cached_top_k: Rc::clone(&self.cached_top_k),
            query_revision: Rc::clone(&self.query_revision),
            key_revisions: Rc::clone(&self.key_revisions),
            feed: Rc::clone(&self.feed),
            flush_guard: Rc::clone(&self.flush_guard),
            flush_scheduled: Rc::clone(&self.flush_scheduled),
        }
    }
}

impl<T, K, IdFn, Cmp, Flt> core::fmt::Debug for ReactiveCollection<T, K, IdFn, Cmp, Flt>
where
    T: Clone + PartialEq + 'static,
    K: Ord + Clone + 'static,
    IdFn: Fn(&T) -> K + 'static,
    Cmp: Fn(&T, &T) -> Ordering + 'static,
    Flt: ItemFilter<T> + 'static,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let mut s = f.debug_struct("ReactiveCollection");
        if let Ok(inner) = self.inner.data.try_borrow() {
            s.field("len", &inner.len())
                .field("indexed_len", &inner.indexed_len())
                .field("version", &inner.version());
        } else {
            s.field("state", &"<borrowed>");
        }
        s.field("flush_scheduled", &self.flush_scheduled.get())
            .finish_non_exhaustive()
    }
}

impl<T, K, IdFn, Cmp> ReactiveCollection<T, K, IdFn, Cmp, AcceptAll>
where
    T: Clone + PartialEq + 'static,
    K: Ord + Clone + 'static,
    IdFn: Fn(&T) -> K + 'static,
    Cmp: Fn(&T, &T) -> Ordering + 'static,
{
    /// Creates an unfiltered reactive incremental collection bound to `scope`.
    pub fn new(scope: &Scope, get_id: IdFn, compare: Cmp) -> Self {
        Self::from_parts(scope, get_id, compare, AcceptAll)
    }
}

impl<T, K, IdFn, Cmp, Flt> ReactiveCollection<T, K, IdFn, Cmp, Flt>
where
    T: Clone + PartialEq + 'static,
    K: Ord + Clone + 'static,
    IdFn: Fn(&T) -> K + 'static,
    Cmp: Fn(&T, &T) -> Ordering + 'static,
    Flt: Fn(&T) -> bool + 'static,
{
    /// Creates a filtered reactive incremental collection bound to `scope`.
    pub fn with_filter(scope: &Scope, get_id: IdFn, compare: Cmp, filter: Flt) -> Self {
        Self::from_parts(scope, get_id, compare, filter)
    }
}

impl<T, K, IdFn, Cmp, Flt> ReactiveCollection<T, K, IdFn, Cmp, Flt>
where
    T: Clone + PartialEq + 'static,
    K: Ord + Clone + 'static,
    IdFn: Fn(&T) -> K + 'static,
    Cmp: Fn(&T, &T) -> Ordering + 'static,
    Flt: ItemFilter<T> + 'static,
{
    /// Creates a reactive incremental collection with any [`ItemFilter<T>`] implementation.
    pub fn from_parts(scope: &Scope, get_id: IdFn, compare: Cmp, filter: Flt) -> Self {
        let flush_token = alloc_token(scope);
        Self {
            scope: scope.clone(),
            inner: Rc::new(Index::new(get_id, compare, filter)),
            policy_type: PhantomData,
            views: Rc::new(RefCell::new(Vec::new())),
            filtered_views: Rc::new(RefCell::new(Vec::new())),
            cached_top_k: Rc::new(RefCell::new(BTreeMap::new())),
            query_revision: Rc::new(OnceCell::new()),
            key_revisions: Rc::new(RefCell::new(BTreeMap::new())),
            feed: ChangeFeed::new(),
            flush_guard: Rc::new(FlushTokenGuard {
                scope: scope.downgrade(),
                token: flush_token,
            }),
            flush_scheduled: Rc::new(Cell::new(false)),
        }
    }

    /// Subscribes to committed row-level mutations (`Upsert`, `Delete`, `Clear`).
    ///
    /// Listeners run strictly outside internal `RefCell` borrows.
    ///
    /// Every listener sees changes in commit order: a write made while a change is being
    /// delivered is queued behind it. A panicking listener does not stop the others.
    pub fn subscribe_changes(
        &self,
        listener: impl Fn(&[CollectionChange<T, K>]) + 'static,
    ) -> CleanupFn {
        let token = alloc_token(&self.scope);
        self.feed.subscribe(token, LOCAL, Rc::new(listener))
    }

    fn push_row_deltas(&self, deltas: &[RowDelta<T, K>]) {
        if deltas.is_empty() || !self.feed.is_active() {
            return;
        }
        let mut changes = Vec::with_capacity(deltas.len());
        for d in deltas {
            match (&d.old, &d.new) {
                (Some(old), Some(new)) if old.id != new.id => {
                    changes.push(CollectionChange::Delete(old.id.clone()));
                    changes.push(CollectionChange::Upsert((*new.item).clone()));
                }
                (_, Some(new)) => {
                    changes.push(CollectionChange::Upsert((*new.item).clone()));
                }
                (Some(old), None) => {
                    changes.push(CollectionChange::Delete(old.id.clone()));
                }
                (None, None) => {}
            }
        }
        self.feed.push(changes);
    }

    /// Total number of stored items.
    #[inline]
    pub fn len(&self) -> usize {
        self.inner.data.borrow().len()
    }

    /// Returns `true` if the collection stores no items.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.data.borrow().is_empty()
    }

    /// Number of items currently passing the filter and present in the sorted block index.
    #[inline]
    pub fn indexed_len(&self) -> usize {
        self.inner.data.borrow().indexed_len()
    }

    /// Clones the stored item for `id`, if present.
    #[inline]
    pub fn get(&self, id: &K) -> Option<T> {
        self.inner.get(id)
    }

    /// Returns `true` if `id` exists in the collection.
    #[inline]
    pub fn contains_key(&self, id: &K) -> bool {
        self.inner.data.borrow().contains_key(id)
    }

    /// Returns a cloned snapshot of the current top `k` indexed items.
    #[inline]
    pub fn get_top_k(&self, k: usize) -> Vec<T> {
        self.inner.window(0, k)
    }

    /// Returns a sorted window, measured after filtering.
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        self.inner.window(offset, limit)
    }

    /// Iterates over a detached snapshot in exact index order.
    pub fn iter_sorted(&self) -> alloc::vec::IntoIter<T> {
        self.get_range(0, usize::MAX).into_iter()
    }

    fn query<R>(&self, read: impl Fn(&Index<T, K>) -> R + 'static) -> Computed<R>
    where
        R: PartialEq + 'static,
    {
        let revision = Rc::clone(self.query_revision.get_or_init(|| {
            let atom = self.scope.atom(self.inner.data.borrow().version());
            Rc::new(Owned::new(&self.scope, atom))
        }));
        let inner = Rc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(revision.handle());
            read(&inner)
        })
    }

    /// Tracks a sorted window and suppresses equal snapshots.
    pub fn range_signal(&self, offset: usize, limit: usize) -> Computed<Vec<T>> {
        self.query(move |col| col.window(offset, limit))
    }

    /// Derives a reactive aggregate over all indexed rows in sort order.
    pub fn aggregate_signal<R>(&self, reducer: impl Fn(&[T]) -> R + 'static) -> Computed<R>
    where
        R: PartialEq + 'static,
    {
        self.query(move |col| {
            let rows = col.window(0, usize::MAX);
            reducer(&rows)
        })
    }

    /// Groups all indexed rows into a sorted [`BTreeMap<G, Vec<T>>`] preserving index order within
    /// each group.
    pub fn group_by_signal<G>(
        &self,
        key_of: impl Fn(&T) -> G + 'static,
    ) -> Computed<BTreeMap<G, Vec<T>>>
    where
        G: Ord + 'static,
    {
        self.query(move |col| {
            let mut groups: BTreeMap<G, Vec<T>> = BTreeMap::new();
            for row in col.window(0, usize::MAX) {
                let key = key_of(&row);
                groups.entry(key).or_default().push(row);
            }
            groups
        })
    }

    /// Tracks the number of stored rows.
    pub fn len_signal(&self) -> Computed<usize> {
        self.query(|index| index.data.borrow().len())
    }

    /// Tracks the number of indexed rows.
    pub fn indexed_len_signal(&self) -> Computed<usize> {
        self.query(|index| index.data.borrow().indexed_len())
    }

    fn key_revision(&self, id: &K) -> Rc<KeyRevision<K>> {
        let listed = {
            let listed = self.key_revisions.borrow();
            listed.get(id).and_then(|(_, revision)| revision.upgrade())
        };
        if let Some(revision) = listed {
            return revision;
        }
        let atom = self.scope.atom(0u64);
        let revision = Rc::new(KeyRevision {
            atom: Owned::new(&self.scope, atom),
            id: id.clone(),
            listed: Rc::downgrade(&self.key_revisions),
        });
        let entry = (atom, Rc::downgrade(&revision));
        self.key_revisions.borrow_mut().insert(id.clone(), entry);
        revision
    }

    /// Tracks one row in `O(1)` per write, including insertions and deletions.
    pub fn get_signal(&self, id: K) -> Computed<Option<T>> {
        let key_rev = self.key_revision(&id);
        let inner = Rc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(key_rev.atom.handle());
            inner.get(&id)
        })
    }

    /// Tracks membership in `O(1)` per write independently of the current index filter.
    pub fn has_signal(&self, id: K) -> Computed<bool> {
        let key_rev = self.key_revision(&id);
        let inner = Rc::clone(&self.inner);
        self.scope.computed(move |cx| {
            let _ = cx.get(key_rev.atom.handle());
            inner.data.borrow().contains_key(&id)
        })
    }

    /// Rebuilds under a new comparator and filter. Returns false when a callback changed the
    /// collection while building the replacement.
    pub fn set_ordering(
        &self,
        compare: impl Fn(&T, &T) -> Ordering + 'static,
        filter: impl Fn(&T) -> bool + 'static,
    ) -> bool {
        if self.inner.reorder(compare, filter) {
            self.mark_all_filtered_dirty();
            self.notify_views_all();
            true
        } else {
            false
        }
    }

    /// Creates (or returns a cached live) first-class reactive [`Computed<Vec<T>>`] tracking the
    /// exact top `k` items.
    ///
    /// Mutations strictly outside the K-th boundary skip materialization and propagation in `O(1)`.
    pub fn top_k_signal(&self, k: usize) -> Computed<Vec<T>> {
        self.prune_disposed_views();
        if let Some(&sig) = self.cached_top_k.borrow().get(&k)
            && is_node_alive(&self.scope, sig.id())
        {
            return sig;
        }
        let view_id = self.inner.data.borrow_mut().watch_top_k(k);
        let initial = self
            .inner
            .materialize(view_id, false)
            .expect("registered view");
        let sig = self.build_top_k_signal(view_id, initial);
        self.cached_top_k.borrow_mut().insert(k, sig);
        sig
    }

    /// Creates a first-class reactive [`Computed<Vec<T>>`] with an additional per-view predicate
    /// and re-entrancy-safe `O(1)` Top-K boundary pruning.
    pub fn top_k_filtered_signal<P>(&self, k: usize, predicate: P) -> Computed<Vec<T>>
    where
        P: Fn(&T) -> bool + 'static,
    {
        self.prune_disposed_views();
        let predicate: Rc<dyn Fn(&T) -> bool> = Rc::new(predicate);
        let (initial, initial_boundary) = self.inner.filtered_snapshot(k, &*predicate);
        let initial_len = initial.len();

        let watched = Rc::new(Cell::new(false));
        let dirty = Rc::new(Cell::new(false));
        let dirty_notified = Rc::new(Cell::new(false));
        let boundary = Rc::new(RefCell::new((initial_len, initial_boundary)));
        let signal_id_cell: Rc<Cell<Option<NodeId>>> = Rc::new(Cell::new(None));

        let poll_inner = Rc::clone(&self.inner);
        let poll_pred = Rc::clone(&predicate);
        let poll_dirty = Rc::clone(&dirty);
        let poll_notified = Rc::clone(&dirty_notified);
        let poll_boundary = Rc::clone(&boundary);
        let poll_id = Rc::clone(&signal_id_cell);
        let poll = Rc::new(move |sc: &Scope| {
            if !poll_dirty.get() {
                return;
            }
            let Some(sid) = poll_id.get() else {
                return;
            };
            poll_dirty.set(false);
            poll_notified.set(false);
            let (next, next_boundary) = poll_inner.filtered_snapshot(k, &*poll_pred);
            *poll_boundary.borrow_mut() = (next.len(), next_boundary);
            update_external_silent(sc, sid, next);
        });

        let watch_inner = Rc::clone(&self.inner);
        let watch_pred = Rc::clone(&predicate);
        let watch_flag = Rc::clone(&watched);
        let watch_dirty = Rc::clone(&dirty);
        let watch_notified = Rc::clone(&dirty_notified);
        let watch_boundary = Rc::clone(&boundary);
        let watch_id = Rc::clone(&signal_id_cell);
        let weak_sc = self.scope.downgrade();
        let on_watched = Rc::new(move || -> Option<CleanupFn> {
            watch_flag.set(true);
            if watch_dirty.get()
                && let (Some(sid), Some(sc_watch)) = (watch_id.get(), weak_sc.upgrade())
            {
                watch_dirty.set(false);
                watch_notified.set(false);
                let (next, next_boundary) = watch_inner.filtered_snapshot(k, &*watch_pred);
                *watch_boundary.borrow_mut() = (next.len(), next_boundary);
                update_external_silent(&sc_watch, sid, next);
            }
            let unw = Rc::clone(&watch_flag);
            let unw_notified = Rc::clone(&watch_notified);
            Some(Box::new(move || {
                unw.set(false);
                unw_notified.set(false);
            }))
        });

        let eq: Rc<dyn Fn(&Vec<T>, &Vec<T>) -> bool> = Rc::new(|a, b| a == b);
        let sig =
            create_external_signal(&self.scope, initial, Some(eq), poll, Some(on_watched), None);
        signal_id_cell.set(Some(sig.id()));

        self.filtered_views.borrow_mut().push(WatchedFilteredTopK {
            k,
            predicate,
            signal_id: sig.id(),
            watched,
            dirty,
            dirty_notified,
            boundary,
        });

        sig
    }

    /// Unregisters a previously created Top-K signal view and disposes its reactive node in the
    /// owning [`Scope`].
    pub fn dispose_top_k_signal(&self, sig: Computed<Vec<T>>) -> bool {
        let target = sig.id();
        self.cached_top_k
            .borrow_mut()
            .retain(|_, cached| cached.id() != target);
        let removed_view = {
            let mut views = self.views.borrow_mut();
            views
                .iter()
                .position(|v| v.signal_id == target)
                .map(|idx| views.swap_remove(idx).view_id)
        };
        if let Some(view_id) = removed_view {
            self.inner.data.borrow_mut().unwatch_top_k(view_id);
        }
        let removed_filtered = {
            let mut fviews = self.filtered_views.borrow_mut();
            fviews
                .iter()
                .position(|v| v.signal_id == target)
                .map(|idx| fviews.swap_remove(idx))
        };
        let disposed = self.scope.dispose(sig);
        removed_view.is_some() || removed_filtered.is_some() || disposed
    }

    fn prune_disposed_views(&self) {
        let dead: Vec<TopKViewId> = {
            let mut views = self.views.borrow_mut();
            views
                .extract_if(.., |v| !is_node_alive(&self.scope, v.signal_id))
                .map(|v| v.view_id)
                .collect()
        };
        if !dead.is_empty() {
            let mut col = self.inner.data.borrow_mut();
            for vid in dead {
                col.unwatch_top_k(vid);
            }
            self.cached_top_k
                .borrow_mut()
                .retain(|_, sig| is_node_alive(&self.scope, sig.id()));
        }
        let dead_filtered: Vec<_> = self
            .filtered_views
            .borrow_mut()
            .extract_if(.., |v| !is_node_alive(&self.scope, v.signal_id))
            .collect();
        drop(dead_filtered);
    }

    fn build_top_k_signal(&self, view_id: TopKViewId, initial: Vec<T>) -> Computed<Vec<T>> {
        let watched = Rc::new(Cell::new(false));
        let dirty_notified = Rc::new(Cell::new(false));
        let signal_id_cell: Rc<Cell<Option<NodeId>>> = Rc::new(Cell::new(None));

        let poll_inner = Rc::clone(&self.inner);
        let poll_id = Rc::clone(&signal_id_cell);
        let poll_dirty = Rc::clone(&dirty_notified);
        let poll = Rc::new(move |sc: &Scope| {
            let Some(sid) = poll_id.get() else {
                return;
            };
            let maybe_next = poll_inner.materialize(view_id, true);
            poll_dirty.set(false);
            if let Some(next) = maybe_next {
                update_external_silent(sc, sid, next);
            }
        });

        let watch_inner = Rc::clone(&self.inner);
        let watch_flag = Rc::clone(&watched);
        let watch_dirty = Rc::clone(&dirty_notified);
        let watch_id = Rc::clone(&signal_id_cell);
        let weak_sc = self.scope.downgrade();
        let on_watched = Rc::new(move || -> Option<CleanupFn> {
            watch_flag.set(true);
            if let (Some(sid), Some(sc_watch)) = (watch_id.get(), weak_sc.upgrade()) {
                let maybe_next = watch_inner.materialize(view_id, true);
                watch_dirty.set(false);
                if let Some(next) = maybe_next {
                    update_external_silent(&sc_watch, sid, next);
                }
            }
            let unw = Rc::clone(&watch_flag);
            let unw_dirty = Rc::clone(&watch_dirty);
            Some(Box::new(move || {
                unw.set(false);
                unw_dirty.set(false);
            }))
        });

        let eq: Rc<dyn Fn(&Vec<T>, &Vec<T>) -> bool> = Rc::new(|a, b| a == b);
        let sig =
            create_external_signal(&self.scope, initial, Some(eq), poll, Some(on_watched), None);
        signal_id_cell.set(Some(sig.id()));

        self.views.borrow_mut().push(WatchedTopK {
            view_id,
            signal_id: sig.id(),
            watched,
            dirty_notified,
        });

        sig
    }

    /// Inserts or replaces an item and incrementally updates any affected watched Top-K signals.
    pub fn upsert(&self, item: T) {
        self.try_upsert(item);
    }

    #[inline]
    fn needs_delta(&self) -> bool {
        !self.filtered_views.borrow().is_empty()
            || !self.key_revisions.borrow().is_empty()
            || self.feed.is_active()
    }

    fn publish_put(&self, delta: Option<&RowDelta<T, K>>, rebuilt: bool) {
        if let Some(delta) = delta {
            let deltas = core::slice::from_ref(delta);
            self.push_row_deltas(deltas);
            self.feed.deliver_after(|| {
                if rebuilt {
                    self.mark_all_filtered_dirty();
                } else {
                    self.mark_filtered_delta(delta);
                }
                self.notify_views_delta(deltas);
            });
        } else if self.needs_delta() {
            self.mark_all_filtered_dirty();
            self.notify_views_all();
        } else {
            self.notify_views_no_key_deltas();
        }
    }

    /// Returns false if a reentrant policy callback changed the index during this edit.
    pub fn try_upsert(&self, item: T) -> bool {
        let version = self.inner.data.borrow().version();
        let need_delta = self.needs_delta();
        let Some((delta, rebuilt)) = self.inner.put(item, None, version, need_delta) else {
            return false;
        };
        self.publish_put(delta.as_ref(), rebuilt);
        true
    }

    /// Inserts or replaces a batch of items.
    pub fn upsert_many<I>(&self, items: I)
    where
        I: IntoIterator<Item = T>,
    {
        self.try_upsert_many(items);
    }

    /// Atomically applies all rows. A competing reentrant edit supersedes this batch.
    pub fn try_upsert_many(&self, items: impl IntoIterator<Item = T>) -> bool {
        let mut items: Vec<_> = items.into_iter().collect();
        if items.is_empty() {
            return true;
        }
        if items.len() == 1 {
            return self.try_upsert(items.pop().expect("one item"));
        }
        let track_changes = self.feed.is_active();
        let changes_for_rebuild = track_changes.then(|| {
            items
                .iter()
                .cloned()
                .map(CollectionChange::Upsert)
                .collect::<Vec<_>>()
        });
        match self.inner.bulk(items) {
            BulkOutcome::Aborted => false,
            BulkOutcome::Incremental(deltas) => {
                if track_changes {
                    self.push_row_deltas(&deltas);
                }
                self.feed.deliver_after(|| {
                    for delta in &deltas {
                        self.mark_filtered_delta(delta);
                    }
                    self.notify_views_delta(&deltas);
                });
                true
            }
            BulkOutcome::Rebuilt => {
                self.feed.push(changes_for_rebuild.unwrap_or_default());
                self.feed.deliver_after(|| {
                    self.mark_all_filtered_dirty();
                    self.notify_views_all();
                });
                true
            }
        }
    }

    /// Updates a snapshot of the item. Returns false if the key was absent or
    /// the callback replaced or deleted it before the edit could be applied.
    pub fn update(&self, id: &K, updater: impl FnOnce(&T) -> T) -> bool {
        self.edit(id, |current| updater(&current))
    }

    /// Mutates a detached copy with the same conflict semantics as [`Self::update`].
    pub fn mutate(&self, id: &K, mutator: impl FnOnce(&mut T)) -> bool {
        self.edit(id, |mut current| {
            mutator(&mut current);
            current
        })
    }

    fn edit(&self, id: &K, edit: impl FnOnce(T) -> T) -> bool {
        let Some((current, revision)) = self
            .inner
            .data
            .borrow()
            .get_with_revision(id)
            .map(|(row, rev)| (Rc::clone(&row.item), rev))
        else {
            return false;
        };
        let next = edit((*current).clone());
        let version = {
            let collection = self.inner.data.borrow();
            if collection.get_with_revision(id).map(|(_, rev)| rev) != Some(revision) {
                return false;
            }
            collection.version()
        };
        let need_delta = self.needs_delta();
        if let Some((delta, rebuilt)) = self.inner.put(next, Some(id), version, need_delta) {
            self.publish_put(delta.as_ref(), rebuilt);
            true
        } else {
            false
        }
    }

    /// Deletes an item by key.
    pub fn delete(&self, id: &K) -> Option<T> {
        let (removed, delta) = self.inner.delete(id)?;
        let deltas = core::slice::from_ref(&delta);
        self.push_row_deltas(deltas);
        self.feed.deliver_after(|| {
            self.mark_filtered_delta(&delta);
            self.notify_views_delta(deltas);
        });
        Some(removed)
    }

    /// Removes all items from the collection.
    pub fn clear(&self) {
        let was_empty = self.inner.data.borrow().is_empty();
        if !was_empty {
            self.inner.clear();
            if self.feed.is_active() {
                self.feed.push(alloc::vec![CollectionChange::Clear]);
            }
            self.feed.deliver_after(|| {
                self.mark_all_filtered_dirty();
                self.notify_views_all();
            });
        }
    }

    fn mark_all_filtered_dirty(&self) {
        for v in self.filtered_views.borrow().iter() {
            if v.k > 0 {
                v.dirty.set(true);
            }
        }
    }

    fn mark_filtered_delta(&self, delta: &RowDelta<T, K>) {
        if self.filtered_views.borrow().is_empty() {
            return;
        }
        // Snapshot view handles outside any borrow so reentrant predicates never panic.
        let snapshot: Vec<WatchedFilteredTopK<T, K>> = self.filtered_views.borrow().clone();
        for view in snapshot {
            if view.dirty.get() || view.k == 0 {
                continue;
            }
            let old_match = delta
                .old
                .as_ref()
                .is_some_and(|r| r.indexed && (view.predicate)(&r.item));
            let displaced_match = delta
                .displaced
                .as_ref()
                .is_some_and(|r| r.indexed && (view.predicate)(&r.item));
            let new_match = delta
                .new
                .as_ref()
                .is_some_and(|r| r.indexed && (view.predicate)(&r.item));
            if !old_match && !displaced_match && !new_match {
                continue;
            }
            let (len, boundary) = view.boundary.borrow().clone();
            if len < view.k {
                view.dirty.set(true);
                continue;
            }
            let Some((b_rank, b_id)) = boundary else {
                view.dirty.set(true);
                continue;
            };
            let affects_old = old_match
                && delta.old.as_ref().is_some_and(|r| {
                    r.rank.cmp(&b_rank).then_with(|| r.id.cmp(&b_id)) != Ordering::Greater
                });
            let affects_displaced = displaced_match
                && delta.displaced.as_ref().is_some_and(|r| {
                    r.rank.cmp(&b_rank).then_with(|| r.id.cmp(&b_id)) != Ordering::Greater
                });
            let affects_new = new_match
                && delta.new.as_ref().is_some_and(|r| {
                    r.rank.cmp(&b_rank).then_with(|| r.id.cmp(&b_id)) == Ordering::Less
                });
            if affects_old || affects_displaced || affects_new {
                view.dirty.set(true);
            }
        }
    }

    fn collect_key_atoms_for_deltas(&self, deltas: &[RowDelta<T, K>]) -> Vec<Atom<u64>> {
        let key_revs = self.key_revisions.borrow();
        if key_revs.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for delta in deltas {
            if let Some(old) = &delta.old
                && let Some(&(atom, _)) = key_revs.get(&old.id)
                && !out.contains(&atom)
            {
                out.push(atom);
            }
            if let Some(new) = &delta.new
                && let Some(&(atom, _)) = key_revs.get(&new.id)
                && !out.contains(&atom)
            {
                out.push(atom);
            }
        }
        out
    }

    fn notify_views_no_key_deltas(&self) {
        let Some(rev) = self.query_revision.get().map(|rev| rev.handle()) else {
            self.notify_top_k();
            return;
        };
        let version = self.inner.data.borrow().version();
        self.scope.batch(|| {
            self.scope.set(rev, version);
            self.notify_top_k();
        });
    }

    fn notify_views_delta(&self, deltas: &[RowDelta<T, K>]) {
        let revision = self.query_revision.get().map(|rev| rev.handle());
        let key_atoms = self.collect_key_atoms_for_deltas(deltas);
        if revision.is_none() && key_atoms.is_empty() {
            self.notify_top_k();
            return;
        }
        let version = self.inner.data.borrow().version();
        self.scope.batch(|| {
            if let Some(rev) = revision {
                self.scope.set(rev, version);
            }
            for atom in key_atoms {
                self.scope.set(atom, version);
            }
            self.notify_top_k();
        });
    }

    fn notify_views_all(&self) {
        let revision = self.query_revision.get().map(|rev| rev.handle());
        let key_atoms: Vec<Atom<u64>> = {
            let key_revs = self.key_revisions.borrow();
            if key_revs.is_empty() {
                Vec::new()
            } else {
                key_revs.values().map(|&(atom, _)| atom).collect()
            }
        };
        if revision.is_none() && key_atoms.is_empty() {
            self.notify_top_k();
            return;
        }
        let version = self.inner.data.borrow().version();
        self.scope.batch(|| {
            if let Some(rev) = revision {
                self.scope.set(rev, version);
            }
            for atom in key_atoms {
                self.scope.set(atom, version);
            }
            self.notify_top_k();
        });
    }

    fn materialize_target(&self, target: DirtyTarget<T, K>) -> Option<(NodeId, Vec<T>)> {
        match target {
            DirtyTarget::TopK(vid, sid) => {
                self.inner.materialize(vid, true).map(|rows| (sid, rows))
            }
            DirtyTarget::Filtered(view) => {
                if !view.dirty.get() {
                    return None;
                }
                view.dirty.set(false);
                view.dirty_notified.set(false);
                let (next, next_boundary) = self.inner.filtered_snapshot(view.k, &*view.predicate);
                *view.boundary.borrow_mut() = (next.len(), next_boundary);
                Some((view.signal_id, next))
            }
        }
    }

    fn notify_top_k(&self) {
        let mut first: Option<DirtyTarget<T, K>> = None;
        let mut rest: Vec<DirtyTarget<T, K>> = Vec::new();
        {
            let views = self.views.borrow();
            if !views.is_empty() {
                let col = self.inner.data.borrow();
                for v in views.iter() {
                    if v.watched.get() && col.is_view_dirty(v.view_id) {
                        let t = DirtyTarget::TopK(v.view_id, v.signal_id);
                        if first.is_none() {
                            first = Some(t);
                        } else {
                            rest.push(t);
                        }
                    }
                }
            }
        }
        {
            let fviews = self.filtered_views.borrow();
            for v in fviews.iter() {
                if v.watched.get() && v.dirty.get() {
                    let t = DirtyTarget::Filtered(v.clone());
                    if first.is_none() {
                        first = Some(t);
                    } else {
                        rest.push(t);
                    }
                }
            }
        }

        let Some(first_target) = first else {
            return;
        };

        if batch_depth(&self.scope) == 0 {
            if rest.is_empty() {
                if let Some((sid, next)) = self.materialize_target(first_target) {
                    emit_external(&self.scope, sid, next);
                }
                return;
            }
            let mut updates = Vec::with_capacity(1 + rest.len());
            if let Some(u) = self.materialize_target(first_target) {
                updates.push(u);
            }
            for t in rest {
                if let Some(u) = self.materialize_target(t) {
                    updates.push(u);
                }
            }
            if updates.len() == 1 {
                let (sid, next) = updates.into_iter().next().expect("len == 1");
                emit_external(&self.scope, sid, next);
            } else if !updates.is_empty() {
                self.scope.batch(|| {
                    for (sid, next) in updates {
                        emit_external(&self.scope, sid, next);
                    }
                });
            }
            return;
        }

        // Inside an active batch: mark downstream pending once and coalesce materialization to
        // a single flush hook at batch end!
        let mut to_propagate: Vec<NodeId> = Vec::new();
        {
            let col = self.inner.data.borrow();
            let views = self.views.borrow();
            for v in views.iter() {
                if v.watched.get() && !v.dirty_notified.get() && col.is_view_dirty(v.view_id) {
                    v.dirty_notified.set(true);
                    to_propagate.push(v.signal_id);
                }
            }
        }
        {
            let fviews = self.filtered_views.borrow();
            for v in fviews.iter() {
                if v.watched.get() && !v.dirty_notified.get() && v.dirty.get() {
                    v.dirty_notified.set(true);
                    to_propagate.push(v.signal_id);
                }
            }
        }
        for sid in to_propagate {
            propagate_external(&self.scope, sid);
        }

        if !self.flush_scheduled.get() {
            self.flush_scheduled.set(true);
            let inner = Rc::clone(&self.inner);
            let views = Rc::clone(&self.views);
            let fviews = Rc::clone(&self.filtered_views);
            let scheduled = Rc::clone(&self.flush_scheduled);
            let weak_sc = self.scope.downgrade();
            schedule_flush_hook(
                &self.scope,
                self.flush_guard.token,
                Rc::new(move || {
                    scheduled.set(false);
                    let Some(sc) = weak_sc.upgrade() else {
                        return;
                    };
                    let watched: Vec<_> = {
                        let views = views.borrow();
                        views
                            .iter()
                            .filter_map(|v| {
                                v.dirty_notified.set(false);
                                v.watched.get().then_some((v.signal_id, v.view_id))
                            })
                            .collect()
                    };
                    let fwatched: Vec<WatchedFilteredTopK<T, K>> = {
                        let fviews = fviews.borrow();
                        fviews
                            .iter()
                            .filter_map(|v| {
                                v.dirty_notified.set(false);
                                (v.watched.get() && v.dirty.get()).then(|| v.clone())
                            })
                            .collect()
                    };
                    let mut updates: Vec<_> = watched
                        .into_iter()
                        .filter_map(|(sid, vid)| {
                            inner.materialize(vid, true).map(|rows| (sid, rows))
                        })
                        .collect();
                    for fv in fwatched {
                        if fv.dirty.get() {
                            fv.dirty.set(false);
                            let (next, next_boundary) =
                                inner.filtered_snapshot(fv.k, &*fv.predicate);
                            *fv.boundary.borrow_mut() = (next.len(), next_boundary);
                            updates.push((fv.signal_id, next));
                        }
                    }
                    for (sid, next) in updates {
                        emit_external(&sc, sid, next);
                    }
                }),
            );
        }
    }
}

#[cfg(feature = "protocol")]
use crate::change_feed::origin_of;
#[cfg(feature = "protocol")]
impl<T, K, IdFn, Cmp, Flt> zwire_protocol::CollectionBridgeTarget
    for ReactiveCollection<T, K, IdFn, Cmp, Flt>
where
    T: zwire_protocol::WireCodec + Clone + PartialEq + 'static,
    K: zwire_protocol::WireCodec + Ord + Clone + 'static,
    IdFn: Fn(&T) -> K + 'static,
    Cmp: Fn(&T, &T) -> Ordering + 'static,
    Flt: ItemFilter<T> + 'static,
{
    fn apply_patch(
        &self,
        patch: &zwire_protocol::CollectionPatch,
    ) -> Result<(), zwire_protocol::WireError> {
        self.feed.with_origin(origin_of(self), || match patch.op {
            zwire_protocol::CollectionPatchOp::Upsert => {
                let wire = patch
                    .item
                    .as_ref()
                    .ok_or(zwire_protocol::WireError::MissingField("item"))?;
                let item = T::from_wire(wire)?;
                self.upsert(item);
                Ok(())
            }
            zwire_protocol::CollectionPatchOp::Delete => {
                let wire = patch
                    .id
                    .as_ref()
                    .ok_or(zwire_protocol::WireError::MissingField("id"))?;
                let id = K::from_wire(wire)?;
                self.delete(&id);
                Ok(())
            }
            zwire_protocol::CollectionPatchOp::Clear => {
                self.clear();
                Ok(())
            }
        })
    }

    fn subscribe_changes(
        &self,
        listener: Rc<dyn Fn(&[zwire_protocol::CollectionWireDelta])>,
    ) -> CleanupFn {
        let inner = Rc::clone(&self.inner);
        let token = alloc_token(&self.scope);
        self.feed.subscribe(
            token,
            origin_of(self),
            Rc::new(move |changes: &[CollectionChange<T, K>]| {
                let wire_deltas: Vec<zwire_protocol::CollectionWireDelta> = changes
                    .iter()
                    .map(|c| match c {
                        CollectionChange::Upsert(item) => {
                            zwire_protocol::CollectionWireDelta::Upsert {
                                id: inner.id_of(item).to_wire(),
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
            }),
        )
    }

    fn snapshot_wire(&self) -> Vec<zwire_protocol::WireValue> {
        self.iter_sorted().map(|item| item.to_wire()).collect()
    }

    fn replace_snapshot(
        &self,
        rows: &[zwire_protocol::WireValue],
    ) -> Result<(), zwire_protocol::WireError> {
        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            decoded.push(T::from_wire(row)?);
        }
        self.feed.with_origin(origin_of(self), || {
            self.clear();
            self.upsert_many(decoded);
        });
        Ok(())
    }
}
