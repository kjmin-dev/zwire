use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::cmp::Ordering;
use core::fmt;

use zwire_core::internal::{
    CallbackPanics, alloc_token, change_origin, get_committed_val, has_active_draft,
    is_capturing_writes, retain_in_draft, set_draft_commit,
};
use zwire_core::{Atom, CleanupFn, Computed, Scope};
use zwire_tx::{OptimisticLayer, on_settled};

use crate::CollectionChange;
use crate::change_feed::ChangeFeed;
use crate::owned::Owned;
use crate::row_log::{Commit, Index, Policy, Rows, State};

type DynIdFn<T, K> = Rc<dyn Fn(&T) -> K>;
type DynCmpFn<T> = Rc<dyn Fn(&T, &T) -> Ordering>;
type DynFltFn<T> = Rc<dyn Fn(&T) -> bool>;

struct LocalCommit<T, K: Ord> {
    origin: usize,
    rows: RefCell<Option<Rows<T, K>>>,
}

impl<T, K: Ord> Commit<T, K> for Rc<LocalCommit<T, K>> {
    fn read<R>(&self, read: impl FnOnce(&Rows<T, K>) -> R) -> Option<R> {
        self.rows.borrow().as_ref().map(read)
    }

    fn take(&self) -> Option<Rows<T, K>> {
        self.rows.take()
    }
}

/// Rows staged by a draft. They keep the collection's atom alive until the draft has finished.
struct StagedRows<T: 'static, K: Ord + 'static> {
    rows: Rows<T, K>,
    shared: Rc<Shared<T, K>>,
}

impl<T: Clone, K: Ord + Clone> Clone for StagedRows<T, K> {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            shared: Rc::clone(&self.shared),
        }
    }
}

impl<T: PartialEq, K: Ord> PartialEq for StagedRows<T, K> {
    fn eq(&self, other: &Self) -> bool {
        self.rows == other.rows
    }
}

type LocalState<T, K> = State<T, K, Rc<LocalCommit<T, K>>, StagedRows<T, K>>;
type LocalIndex<T, K> =
    Index<T, K, Box<dyn Fn(&T) -> K>, Box<dyn Fn(&T, &T) -> Ordering>, Box<dyn Fn(&T) -> bool>>;

/// State shared by every handle, signal, and hook of a collection.
struct Shared<T: 'static, K: Ord + 'static> {
    index: RefCell<LocalIndex<T, K>>,
    overlay: Owned<Atom<LocalState<T, K>>>,
    feed: Rc<ChangeFeed<CollectionChange<T, K>>>,
    /// Highest revision ever used. A rolled back commit does not free its revision.
    last_rev: Cell<u64>,
    token: u64,
}

impl<T: Clone + PartialEq + 'static, K: Clone + Ord + 'static> Shared<T, K> {
    /// Runs `read` with the committed state, unless the scope is disposed.
    fn with_committed<R>(
        &self,
        scope: &Scope,
        read: impl FnOnce(&LocalState<T, K>) -> R,
    ) -> Option<R> {
        let state = get_committed_val(scope, self.overlay.handle().id()).ok()?;
        state.downcast_ref().map(read)
    }

    /// Commits `rows` by passing the next state to `write`, and delivers the change unless an
    /// enclosing atomic write can still roll it back.
    fn commit(
        self: &Rc<Self>,
        scope: &Scope,
        rows: Rows<T, K>,
        write: impl FnOnce(LocalState<T, K>),
    ) {
        let commit = Rc::new(LocalCommit {
            origin: change_origin(scope),
            rows: RefCell::new(Some(rows)),
        });
        self.last_rev.update(|rev| rev + 1);
        let next = self
            .with_committed(scope, |state| {
                let absorbed = self.index.borrow().absorbed;
                state.committed_with(absorbed, self.last_rev.get(), &[commit])
            })
            .unwrap_or_default();
        let mut panics = CallbackPanics::default();
        // The batch makes signals wait until the index has absorbed the rows.
        panics.run(|| {
            scope.batch(|| {
                write(next);
                self.absorb(scope);
            });
        });
        if !is_capturing_writes(scope) {
            panics.run(|| self.feed.drain());
        }
        panics.finish();
    }

    /// Moves committed rows into the index once they can no longer be rolled back.
    fn absorb(self: &Rc<Self>, scope: &Scope) {
        if is_capturing_writes(scope) {
            let this = Rc::clone(self);
            let weak = scope.downgrade();
            on_settled(scope, self.token, move || {
                if let Some(scope) = weak.upgrade() {
                    this.absorb(&scope);
                    this.feed.drain();
                }
            });
            return;
        }
        let mut removed = Vec::new();
        self.with_committed(scope, |state| {
            self.index.borrow_mut().absorb(
                state,
                self.feed.is_active(),
                &mut removed,
                |commit, changes| self.feed.push_from(commit.origin, changes),
            );
        });
    }
}

/// A detached edit of a keyed collection. Updating an item's key replaces any displaced row.
pub struct RowEdit<'a, T, K: Ord> {
    /// Reads a row this edit has not touched.
    lookup: &'a dyn Fn(&K) -> Option<T>,
    rows: &'a mut Rows<T, K>,
    get_id: &'a dyn Fn(&T) -> K,
}

impl<T, K: Ord> fmt::Debug for RowEdit<'_, T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowEdit")
            .field("edits", &self.rows.edits.len())
            .field("cleared", &self.rows.cleared)
            .finish_non_exhaustive()
    }
}

impl<T: Clone, K: Clone + Ord> RowEdit<'_, T, K> {
    /// Reads a row within this edit, returning a cloned copy if present.
    pub fn get(&self, id: &K) -> Option<T> {
        self.rows
            .row(id)
            .cloned()
            .unwrap_or_else(|| (self.lookup)(id))
    }

    /// Inserts or replaces a row.
    pub fn upsert(&mut self, item: T) {
        let key = (self.get_id)(&item);
        self.rows.edits.insert(key, Some(item));
    }

    /// Updates the row, returning `false` when it was absent at replay time.
    pub fn update(&mut self, id: &K, change: impl FnOnce(&T) -> T) -> bool {
        let Some(prev) = self.get(id) else {
            return false;
        };
        let next = change(&prev);
        let next_id = (self.get_id)(&next);
        if &next_id != id {
            self.rows.edits.insert(id.clone(), None);
        }
        self.rows.edits.insert(next_id, Some(next));
        true
    }

    /// Removes a row and returns its previous value.
    pub fn delete(&mut self, id: &K) -> Option<T> {
        let prev = self.get(id);
        if prev.is_some() {
            self.rows.edits.insert(id.clone(), None);
        }
        prev
    }

    /// Clears all rows within this edit.
    pub fn clear(&mut self) {
        self.rows.cleared = true;
        self.rows.edits.clear();
    }

    /// Removes a row without reading it.
    #[cfg(feature = "protocol")]
    fn remove(&mut self, id: K) {
        self.rows.edits.insert(id, None);
    }
}

/// Incremental-overlay transactional collection supporting draft isolation, replayable
/// optimistic edits, and `O(log N)` committed updates with `O(1)` Top-K fast paths.
///
/// Committed edits update an internal 2-level sorted block index in `O(log N)` without cloning
/// the full row map, while active optimistic layers and STM drafts store only touched-key deltas.
pub struct TransactionalCollection<T: 'static, K: Ord + 'static> {
    scope: Scope,
    shared: Rc<Shared<T, K>>,
    get_id: DynIdFn<T, K>,
    compare: DynCmpFn<T>,
    filter: DynFltFn<T>,
}

impl<T: 'static, K: Ord + 'static> Clone for TransactionalCollection<T, K> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            shared: Rc::clone(&self.shared),
            get_id: Rc::clone(&self.get_id),
            compare: Rc::clone(&self.compare),
            filter: Rc::clone(&self.filter),
        }
    }
}

impl<T, K: Clone + Ord> fmt::Debug for TransactionalCollection<T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("TransactionalCollection");
        if let Ok(index) = self.shared.index.try_borrow() {
            s.field("base_len", &index.col.len())
                .field("base_rev", &index.absorbed);
        } else {
            s.field("state", &"<borrowed>");
        }
        s.field("overlay", &self.shared.overlay.handle().id())
            .finish_non_exhaustive()
    }
}

impl<T: Clone + PartialEq + 'static, K: Clone + Ord + 'static> TransactionalCollection<T, K> {
    /// Creates an empty collection indexed by comparator then key.
    pub fn new(
        scope: &Scope,
        get_id: impl Fn(&T) -> K + 'static,
        compare: impl Fn(&T, &T) -> Ordering + 'static,
    ) -> Self {
        Self::with_filter(scope, get_id, compare, |_| true)
    }

    /// Creates an empty collection tracking a filtered, sorted index.
    pub fn with_filter(
        scope: &Scope,
        get_id: impl Fn(&T) -> K + 'static,
        compare: impl Fn(&T, &T) -> Ordering + 'static,
        filter: impl Fn(&T) -> bool + 'static,
    ) -> Self {
        let get_id: DynIdFn<T, K> = Rc::new(get_id);
        let compare: DynCmpFn<T> = Rc::new(compare);
        let filter: DynFltFn<T> = Rc::new(filter);

        let id_box: Box<dyn Fn(&T) -> K> = {
            let f = Rc::clone(&get_id);
            Box::new(move |t| f(t))
        };
        let cmp_box: Box<dyn Fn(&T, &T) -> Ordering> = {
            let f = Rc::clone(&compare);
            Box::new(move |a, b| f(a, b))
        };
        let flt_box: Box<dyn Fn(&T) -> bool> = {
            let f = Rc::clone(&filter);
            Box::new(move |t| f(t))
        };
        Self {
            scope: scope.clone(),
            shared: Rc::new(Shared {
                index: RefCell::new(Index::new(id_box, cmp_box, flt_box)),
                overlay: Owned::new(scope, scope.atom(State::default())),
                feed: ChangeFeed::new(scope),
                last_rev: Cell::new(0),
                token: alloc_token(scope),
            }),
            get_id,
            compare,
            filter,
        }
    }

    /// Subscribes to committed base changes (excluding optimistic overlays and uncommitted drafts).
    ///
    /// Every listener sees changes in commit order: a write made while a change is being
    /// delivered is queued behind it. A panicking listener does not stop the others. Edits made
    /// in a settlement are delivered once the outermost one has succeeded, and not at all if it
    /// fails.
    pub fn subscribe_changes(
        &self,
        listener: impl Fn(&[CollectionChange<T, K>]) + 'static,
    ) -> CleanupFn {
        self.shared.feed.subscribe(&self.scope, listener)
    }

    /// Reads the rows visible in the current transaction context.
    fn read<R>(&self, read: impl FnOnce(&LocalIndex<T, K>, &Rows<T, K>) -> R) -> R {
        let atom = self.shared.overlay.handle().id();
        retain_in_draft(&self.scope, atom, || Rc::new(Rc::clone(&self.shared)));
        self.scope.with(self.shared.overlay.handle(), |state| {
            let index = self.shared.index.borrow();
            read(&index, &state.view(index.absorbed, &mut Vec::new()))
        })
    }

    /// Derives a signal from the same view as [`Self::read`].
    fn derive<R: PartialEq + 'static>(
        &self,
        read: impl Fn(&LocalIndex<T, K>, &Rows<T, K>) -> R + 'static,
    ) -> Computed<R> {
        let shared = Rc::clone(&self.shared);
        self.scope.computed(move |cx| {
            cx.with(shared.overlay.handle(), |state| {
                let index = shared.index.borrow();
                read(&index, &state.view(index.absorbed, &mut Vec::new()))
            })
        })
    }

    /// Reads a row, including filtered rows, from the current transaction context.
    pub fn get(&self, id: &K) -> Option<T> {
        self.read(|index, view| index.row(view, id))
    }

    /// Returns `true` if `id` exists in the current transaction context.
    pub fn contains_key(&self, id: &K) -> bool {
        self.get(id).is_some()
    }

    /// Total number of rows in the current transaction context.
    pub fn len(&self) -> usize {
        self.read(LocalIndex::len)
    }

    /// Returns `true` when there are no rows in the current transaction context.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of indexed (filter-passing) rows in the current transaction context.
    pub fn indexed_len(&self) -> usize {
        self.read(|index, view| index.indexed_len(view, &*self.filter))
    }

    /// Returns a snapshot of the top `k` sorted rows.
    pub fn get_top_k(&self, k: usize) -> Vec<T> {
        self.get_range(0, k)
    }

    /// Returns a snapshot of a sorted window.
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        let policy = Policy {
            get_id: &*self.get_id,
            compare: &*self.compare,
            filter: &*self.filter,
        };
        self.read(|index, view| index.range(view, &policy, offset, limit))
    }

    /// Tracks the top `k` sorted rows, including optimistic and draft changes.
    pub fn top_k_signal(&self, k: usize) -> Computed<Vec<T>> {
        self.range_signal(0, k)
    }

    /// Tracks an ordered window, including optimistic and draft changes.
    pub fn range_signal(&self, offset: usize, limit: usize) -> Computed<Vec<T>> {
        let get_id = Rc::clone(&self.get_id);
        let compare = Rc::clone(&self.compare);
        let filter = Rc::clone(&self.filter);
        self.derive(move |index, view| {
            let policy = Policy {
                get_id: &*get_id,
                compare: &*compare,
                filter: &*filter,
            };
            index.range(view, &policy, offset, limit)
        })
    }

    /// Reactive signal tracking one row by key (`Option<T>`).
    pub fn get_signal(&self, id: K) -> Computed<Option<T>> {
        self.derive(move |index, view| index.row(view, &id))
    }

    /// Reactive signal tracking whether `id` exists.
    pub fn has_signal(&self, id: K) -> Computed<bool> {
        self.derive(move |index, view| index.row(view, &id).is_some())
    }

    /// Reactive signal tracking total row count.
    pub fn len_signal(&self) -> Computed<usize> {
        self.derive(LocalIndex::len)
    }

    /// Reactive signal tracking indexed (filter-passing) row count.
    pub fn indexed_len_signal(&self) -> Computed<usize> {
        let filter = Rc::clone(&self.filter);
        self.derive(move |index, view| index.indexed_len(view, &*filter))
    }

    /// Derives a reactive aggregate value over all indexed rows.
    pub fn aggregate_signal<R>(&self, reducer: impl Fn(&[T]) -> R + 'static) -> Computed<R>
    where
        R: PartialEq + 'static,
    {
        let rows = Owned::new(&self.scope, self.range_signal(0, usize::MAX));
        self.scope
            .computed(move |cx| cx.with(rows.handle(), |slice| reducer(slice)))
    }

    /// Groups all indexed rows by `key_of` in collection sort order.
    pub fn group_by_signal<G>(
        &self,
        key_of: impl Fn(&T) -> G + 'static,
    ) -> Computed<BTreeMap<G, Vec<T>>>
    where
        G: Ord + 'static,
    {
        let rows = Owned::new(&self.scope, self.range_signal(0, usize::MAX));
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

    /// Clears all rows in the committed or active draft context.
    pub fn clear(&self) {
        #[expect(
            clippy::redundant_closure_for_method_calls,
            reason = "RowEdit::clear fn pointer cannot unify higher-ranked RowEdit<'_, T, K> lifetime"
        )]
        self.edit(|e| e.clear());
    }

    /// Applies a batch of row changes to the committed or active draft snapshot.
    pub fn edit(&self, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
        if has_active_draft(&self.scope) {
            self.stage(edit);
            return;
        }
        let shared = &self.shared;
        let mut rows = Rows::default();
        edit(&mut RowEdit {
            lookup: &|id| {
                let read = |state: &_| shared.index.borrow().committed_row(state, id);
                shared.with_committed(&self.scope, read).flatten()
            },
            rows: &mut rows,
            get_id: &*self.get_id,
        });
        shared.commit(&self.scope, rows, |next| {
            self.scope.set(shared.overlay.handle(), next);
        });
    }

    /// Adds an edit to the active draft, which commits only the rows its own edits touched.
    fn stage(&self, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
        let shared = &self.shared;
        set_draft_commit(
            &self.scope,
            shared.overlay.handle().id(),
            Rc::new(|scope, value, write| {
                let staged = value
                    .downcast_ref::<LocalState<T, K>>()
                    .and_then(|state| state.staged.clone());
                if let Some(StagedRows { rows, shared }) = staged {
                    shared.commit(scope, rows, |next| write(Rc::new(next)));
                } else {
                    write(Rc::clone(value));
                }
            }),
        );
        self.scope.update(shared.overlay.handle(), |state| {
            let mut own = Rows::default();
            edit(&mut RowEdit {
                lookup: &|id| {
                    let index = shared.index.borrow();
                    let row = state.rows.row(id).cloned();
                    row.unwrap_or_else(|| index.committed_row(state, id))
                },
                rows: &mut own,
                get_id: &*self.get_id,
            });
            let mut next = state.clone();
            drop(next.rows.apply(own.clone()));
            let staged = next.staged.get_or_insert_with(|| StagedRows {
                rows: Rows::default(),
                shared: Rc::clone(shared),
            });
            drop(staged.rows.apply(own));
            next
        });
    }

    /// Records a replayable row mutation on an existing optimistic layer.
    pub fn optimistic(
        &self,
        layer: &mut OptimisticLayer,
        edit: impl Fn(&mut RowEdit<'_, T, K>) + 'static,
    ) {
        let shared = Rc::clone(&self.shared);
        let get_id = Rc::clone(&self.get_id);
        layer.update(self.shared.overlay.handle(), move |state| {
            let mut next = state.clone();
            edit(&mut RowEdit {
                lookup: &|id| shared.index.borrow().committed_row(state, id),
                rows: &mut next.rows,
                get_id: &*get_id,
            });
            next
        });
    }
}

#[cfg(feature = "protocol")]
impl<T, K> zwire_protocol::CollectionBridgeTarget for TransactionalCollection<T, K>
where
    T: zwire_protocol::WireCodec + Clone + PartialEq + 'static,
    K: zwire_protocol::WireCodec + Clone + Ord + 'static,
{
    fn tracks_origin(&self) -> bool {
        true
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
                let item = T::from_wire(wire)?;
                self.edit(|e| e.upsert(item));
                Ok(())
            }
            zwire_protocol::CollectionPatchOp::Delete => {
                let wire = patch
                    .id
                    .as_ref()
                    .ok_or(zwire_protocol::WireError::MissingField("id"))?;
                let id = K::from_wire(wire)?;
                self.edit(|e| e.remove(id));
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
        listener: Rc<dyn Fn(&[zwire_protocol::CollectionWireDelta])>,
    ) -> CleanupFn {
        let get_id = Rc::clone(&self.get_id);
        self.shared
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

    fn snapshot_wire(&self) -> Vec<zwire_protocol::WireValue> {
        self.get_range(0, usize::MAX)
            .into_iter()
            .map(|item| item.to_wire())
            .collect()
    }

    fn replace_snapshot(
        &self,
        rows: &[zwire_protocol::WireValue],
    ) -> Result<(), zwire_protocol::WireError> {
        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            decoded.push(T::from_wire(row)?);
        }
        self.edit(|e| {
            e.clear();
            for item in decoded {
                e.upsert(item);
            }
        });
        Ok(())
    }
}

#[cfg(feature = "sync")]
mod sync_tx_collection {
    use alloc::boxed::Box;
    use alloc::collections::BTreeMap;
    use alloc::sync::Arc;
    use alloc::vec::Vec;
    use core::cmp::Ordering;
    use core::fmt;
    use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard};

    use zwire_core::internal::{CallbackPanics, SyncVal};
    use zwire_core::{SyncAtom, SyncCleanupFn, SyncComputed, SyncScope};
    use zwire_tx::{SyncOptimisticLayer, SyncStagedWrite, SyncStages};

    use super::RowEdit;
    use crate::CollectionChange;
    use crate::change_feed::{Changes, Source, SyncChangeFeed};
    use crate::owned::SyncOwned;
    use crate::row_log::{Commit, Index, Policy, Rows, State};

    type SyncIdFn<T, K> = Arc<dyn Fn(&T) -> K + Send + Sync>;
    type SyncCmpFn<T> = Arc<dyn Fn(&T, &T) -> Ordering + Send + Sync>;
    type SyncFltFn<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;

    struct SyncCommit<T, K: Ord> {
        source: Source,
        rows: Mutex<Option<Rows<T, K>>>,
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    impl<T, K: Ord> Commit<T, K> for Arc<SyncCommit<T, K>> {
        fn read<R>(&self, read: impl FnOnce(&Rows<T, K>) -> R) -> Option<R> {
            lock(&self.rows).as_ref().map(read)
        }

        fn take(&self) -> Option<Rows<T, K>> {
            lock(&self.rows).take()
        }
    }

    type SyncState<T, K> = State<T, K, Arc<SyncCommit<T, K>>>;
    type SyncIndex<T, K> = Index<
        T,
        K,
        Box<dyn Fn(&T) -> K + Send + Sync>,
        Box<dyn Fn(&T, &T) -> Ordering + Send + Sync>,
        Box<dyn Fn(&T) -> bool + Send + Sync>,
    >;

    struct Shared<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        index: RwLock<SyncIndex<T, K>>,
        overlay: SyncOwned<SyncAtom<SyncState<T, K>>>,
        feed: Arc<SyncChangeFeed<CollectionChange<T, K>, Changes<CollectionChange<T, K>>>>,
        stages: Arc<SyncStages>,
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        Shared<T, K>
    {
        fn index(&self) -> RwLockReadGuard<'_, SyncIndex<T, K>> {
            self.index.read().unwrap_or_else(PoisonError::into_inner)
        }

        /// Runs `read` on the rows of `state`, plus those staged by the current settlement.
        fn read<R>(
            &self,
            state: &SyncState<T, K>,
            staged: Option<&StagedRows<T, K>>,
            read: impl FnOnce(&SyncIndex<T, K>, &Rows<T, K>) -> R,
        ) -> R {
            // Cloned rows are declared before the guard, so they are dropped after it.
            let mut displaced = Vec::new();
            let mut view;
            let index = self.index();
            view = state.view(index.absorbed, &mut displaced);
            if let Some(staged) = staged {
                staged.overlay(view.to_mut(), &mut displaced);
            }
            read(&index, &view)
        }

        fn committed_row(&self, scope: &SyncScope, id: &K) -> Option<T> {
            let snapshot = scope.atom_snapshot(self.overlay.handle().id()).ok()?;
            let state: &SyncState<T, K> = snapshot.committed().downcast_ref()?;
            self.index().committed_row(state, id)
        }

        /// The state that appends `commits` to `committed`.
        fn next(&self, committed: &SyncVal, commits: &[Arc<SyncCommit<T, K>>]) -> Option<SyncVal> {
            let state: &SyncState<T, K> = committed.downcast_ref()?;
            let absorbed = self.index().absorbed;
            Some(Arc::new(state.committed_with(absorbed, 0, commits)))
        }

        /// Moves the commits of a published state into the index and queues their changes.
        /// Every state lists all commits that are not in the index yet, so the order in which
        /// writers get here does not matter.
        fn absorb(&self, published: &SyncVal) {
            let Some(state) = published.downcast_ref::<SyncState<T, K>>() else {
                return;
            };
            let mut removed = Vec::new();
            let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
            let track = self.feed.is_active();
            index.absorb(state, track, &mut removed, |commit, changes| {
                self.feed.push(commit.source, changes);
            });
            drop(index);
        }

        fn commit(&self, scope: &SyncScope, rows: Rows<T, K>) {
            let commit = Arc::new(SyncCommit {
                source: Source::current(),
                rows: Mutex::new(Some(rows)),
            });
            let mut installed = false;
            let mut panics = CallbackPanics::default();
            panics.run(|| {
                while !installed {
                    let Ok(snapshot) = scope.atom_snapshot(self.overlay.handle().id()) else {
                        return;
                    };
                    let next = self.next(snapshot.committed(), core::slice::from_ref(&commit));
                    let Some(next) = next else { return };
                    let Ok(change) = snapshot.with_base(Arc::clone(&next)) else {
                        return;
                    };
                    let published = scope.publish_atoms_with(
                        core::slice::from_ref(&change),
                        &[],
                        false,
                        || {
                            installed = true;
                            self.absorb(&next);
                        },
                    );
                    if published.is_err() {
                        return;
                    }
                }
            });
            if installed && self.feed.is_active() {
                panics.run(|| self.feed.drain(|changes| changes));
            }
            panics.finish();
        }
    }

    /// Edits made by a settlement that has not published yet.
    struct StagedRows<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        shared: Arc<Shared<T, K>>,
        log: Mutex<StagedLog<T, K>>,
    }

    struct StagedLog<T, K: Ord> {
        /// Committed rows the edits depend on.
        reads: BTreeMap<K, Option<T>>,
        /// One commit for each run of edits from the same source.
        commits: Vec<Arc<SyncCommit<T, K>>>,
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        StagedRows<T, K>
    {
        fn overlay(&self, view: &mut Rows<T, K>, displaced: &mut Vec<Option<T>>) {
            for commit in &lock(&self.log).commits {
                if let Some(rows) = commit.read(Rows::clone) {
                    displaced.extend(view.apply(rows));
                }
            }
        }

        /// Reads a row for an edit, whose outcome then depends on it.
        fn row(&self, scope: &SyncScope, id: &K) -> Option<T> {
            {
                let log = lock(&self.log);
                let staged = log.commits.iter().rev();
                let mut staged =
                    staged.filter_map(|c| c.read(|rows| rows.row(id).cloned()).flatten());
                if let Some(row) = staged.next().or_else(|| log.reads.get(id).cloned()) {
                    return row;
                }
            }
            let row = self.shared.committed_row(scope, id);
            let replaced = lock(&self.log).reads.insert(id.clone(), row.clone());
            drop(replaced);
            row
        }

        fn push(&self, rows: Rows<T, K>) {
            let source = Source::current();
            let mut log = lock(&self.log);
            let last = log.commits.last().filter(|c| c.source == source);
            let displaced = if let Some(last) = last {
                lock(&last.rows).as_mut().map(|own| own.apply(rows))
            } else {
                log.commits.push(Arc::new(SyncCommit {
                    source,
                    rows: Mutex::new(Some(rows)),
                }));
                None
            };
            drop(log);
            drop(displaced);
        }
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        SyncStagedWrite for StagedRows<T, K>
    {
        fn merge(&self, committed: &SyncVal) -> Option<SyncVal> {
            let reads = core::mem::take(&mut lock(&self.log).reads);
            let state: &SyncState<T, K> = committed.downcast_ref()?;
            let valid = reads.iter().all(|(id, read)| {
                let row = self.shared.index().committed_row(state, id);
                row == *read
            });
            let commits = {
                let mut log = lock(&self.log);
                log.reads = reads;
                log.commits.clone()
            };
            if valid {
                self.shared.next(committed, &commits)
            } else {
                None
            }
        }

        fn installed(&self, value: &SyncVal) {
            self.shared.absorb(value);
        }

        fn settled(&self) {
            self.shared.feed.drain(|changes| changes);
        }
    }

    /// Thread-safe incremental-overlay transactional collection for [`SyncScope`] and
    /// [`SyncOptimisticLayer`].
    pub struct SyncTransactionalCollection<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        scope: SyncScope,
        shared: Arc<Shared<T, K>>,
        get_id: SyncIdFn<T, K>,
        compare: SyncCmpFn<T>,
        filter: SyncFltFn<T>,
    }

    impl<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> Clone
        for SyncTransactionalCollection<T, K>
    {
        fn clone(&self) -> Self {
            Self {
                scope: self.scope.clone(),
                shared: Arc::clone(&self.shared),
                get_id: Arc::clone(&self.get_id),
                compare: Arc::clone(&self.compare),
                filter: Arc::clone(&self.filter),
            }
        }
    }

    impl<T: Send + Sync, K: Clone + Ord + Send + Sync> fmt::Debug
        for SyncTransactionalCollection<T, K>
    {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let mut s = f.debug_struct("SyncTransactionalCollection");
            if let Ok(index) = self.shared.index.try_read() {
                s.field("base_len", &index.col.len())
                    .field("base_rev", &index.absorbed);
            } else {
                s.field("state", &"<locked>");
            }
            s.field("overlay", &self.shared.overlay.handle().id())
                .finish_non_exhaustive()
        }
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        SyncTransactionalCollection<T, K>
    {
        /// Creates an empty thread-safe transactional collection.
        pub fn new(
            scope: &SyncScope,
            get_id: impl Fn(&T) -> K + Send + Sync + 'static,
            compare: impl Fn(&T, &T) -> Ordering + Send + Sync + 'static,
        ) -> Self {
            Self::with_filter(scope, get_id, compare, |_| true)
        }

        /// Creates an empty filtered thread-safe transactional collection.
        pub fn with_filter(
            scope: &SyncScope,
            get_id: impl Fn(&T) -> K + Send + Sync + 'static,
            compare: impl Fn(&T, &T) -> Ordering + Send + Sync + 'static,
            filter: impl Fn(&T) -> bool + Send + Sync + 'static,
        ) -> Self {
            let get_id: SyncIdFn<T, K> = Arc::new(get_id);
            let compare: SyncCmpFn<T> = Arc::new(compare);
            let filter: SyncFltFn<T> = Arc::new(filter);

            let id_box: Box<dyn Fn(&T) -> K + Send + Sync> = {
                let f = Arc::clone(&get_id);
                Box::new(move |t| f(t))
            };
            let cmp_box: Box<dyn Fn(&T, &T) -> Ordering + Send + Sync> = {
                let f = Arc::clone(&compare);
                Box::new(move |a, b| f(a, b))
            };
            let flt_box: Box<dyn Fn(&T) -> bool + Send + Sync> = {
                let f = Arc::clone(&filter);
                Box::new(move |t| f(t))
            };
            Self {
                scope: scope.clone(),
                shared: Arc::new(Shared {
                    index: RwLock::new(Index::new(id_box, cmp_box, flt_box)),
                    overlay: SyncOwned::new(scope, scope.atom(State::default())),
                    feed: SyncChangeFeed::new(),
                    stages: SyncStages::of(scope),
                }),
                get_id,
                compare,
                filter,
            }
        }

        /// Subscribes to committed base changes (invoked outside all internal locks).
        ///
        /// Every listener sees changes in commit order, across threads as well: a change
        /// committed while another one is being delivered is queued behind it, and the thread
        /// that is already delivering passes it on. Once that thread has done its share, or too
        /// many changes are waiting, the writer waits for its turn to deliver instead, so do not
        /// hold a lock that a listener needs while writing. A panicking listener does not stop
        /// the others. Edits staged in a settlement are delivered only if it publishes.
        pub fn subscribe_changes(
            &self,
            listener: impl Fn(&[CollectionChange<T, K>]) + Send + Sync + 'static,
        ) -> SyncCleanupFn {
            self.shared.feed.subscribe(&self.scope, listener)
        }

        fn staged(&self) -> Option<Arc<StagedRows<T, K>>> {
            let stage = self.shared.stages.current()?;
            stage.get(self.shared.overlay.handle().id())
        }

        /// Reads the visible rows. Inside a settlement they include what it has staged.
        fn read<R>(&self, read: impl FnOnce(&SyncIndex<T, K>, &Rows<T, K>) -> R) -> R {
            let staged = self.staged();
            self.scope.with(self.shared.overlay.handle(), |state| {
                self.shared.read(state, staged.as_deref(), read)
            })
        }

        /// Derives a signal from the published rows.
        fn derive<R: PartialEq + Send + Sync + 'static>(
            &self,
            read: impl Fn(&SyncIndex<T, K>, &Rows<T, K>) -> R + Send + Sync + 'static,
        ) -> SyncComputed<R> {
            let shared = Arc::clone(&self.shared);
            self.scope.computed(move |cx| {
                cx.with(shared.overlay.handle(), |state| {
                    shared.read(state, None, &read)
                })
            })
        }

        /// Reads a row from the current effective view.
        pub fn get(&self, id: &K) -> Option<T> {
            self.read(|index, view| index.row(view, id))
        }

        /// Returns `true` if `id` exists in the current effective view.
        pub fn contains_key(&self, id: &K) -> bool {
            self.get(id).is_some()
        }

        /// Total number of rows in the current effective view.
        pub fn len(&self) -> usize {
            self.read(SyncIndex::len)
        }

        /// Returns `true` if there are no rows in the current effective view.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Number of indexed (filter-passing) rows in the current effective view.
        pub fn indexed_len(&self) -> usize {
            self.read(|index, view| index.indexed_len(view, &*self.filter))
        }

        /// Returns a snapshot of the top `k` sorted rows.
        pub fn get_top_k(&self, k: usize) -> Vec<T> {
            self.get_range(0, k)
        }

        /// Returns a snapshot of a sorted window.
        pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
            let policy = Policy {
                get_id: &*self.get_id,
                compare: &*self.compare,
                filter: &*self.filter,
            };
            self.read(|index, view| index.range(view, &policy, offset, limit))
        }

        /// Tracks the top `k` sorted rows, including optimistic overlays.
        pub fn top_k_signal(&self, k: usize) -> SyncComputed<Vec<T>> {
            self.range_signal(0, k)
        }

        /// Tracks an ordered window, including optimistic overlays.
        pub fn range_signal(&self, offset: usize, limit: usize) -> SyncComputed<Vec<T>> {
            let get_id = Arc::clone(&self.get_id);
            let compare = Arc::clone(&self.compare);
            let filter = Arc::clone(&self.filter);
            self.derive(move |index, view| {
                let policy = Policy {
                    get_id: &*get_id,
                    compare: &*compare,
                    filter: &*filter,
                };
                index.range(view, &policy, offset, limit)
            })
        }

        /// Reactive signal tracking one row by key.
        pub fn get_signal(&self, id: K) -> SyncComputed<Option<T>> {
            self.derive(move |index, view| index.row(view, &id))
        }

        /// Reactive signal tracking whether `id` exists.
        pub fn has_signal(&self, id: K) -> SyncComputed<bool> {
            self.derive(move |index, view| index.row(view, &id).is_some())
        }

        /// Reactive signal tracking total row count.
        pub fn len_signal(&self) -> SyncComputed<usize> {
            self.derive(SyncIndex::len)
        }

        /// Reactive signal tracking indexed (filter-passing) row count.
        pub fn indexed_len_signal(&self) -> SyncComputed<usize> {
            let filter = Arc::clone(&self.filter);
            self.derive(move |index, view| index.indexed_len(view, &*filter))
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

        /// Clears all committed rows.
        pub fn clear(&self) {
            #[expect(
                clippy::redundant_closure_for_method_calls,
                reason = "RowEdit::clear fn pointer cannot unify higher-ranked RowEdit<'_, T, K> lifetime"
            )]
            self.edit(|e| e.clear());
        }

        /// Applies a committed batch of row changes, rebasing any active optimistic layers.
        ///
        /// Inside [`SyncOptimisticLayer::settle_with`] the edit is staged: this thread reads it
        /// through the collection's getters, and it commits together with the settlement or not
        /// at all. If another thread meanwhile changes a row that [`RowEdit::get`],
        /// [`RowEdit::update`], or [`RowEdit::delete`] has read, the settlement returns
        /// [`StmConflict`](zwire_tx::DraftError::StmConflict). Effects and listeners that run
        /// during the closure are not part of it, and their edits commit at once.
        pub fn edit(&self, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
            let shared = &self.shared;
            let staged = shared.stages.current().map(|stage| {
                stage.get_or_stage(shared.overlay.handle().id(), || StagedRows {
                    shared: Arc::clone(shared),
                    log: Mutex::new(StagedLog {
                        reads: BTreeMap::new(),
                        commits: Vec::new(),
                    }),
                })
            });
            let mut rows = Rows::default();
            edit(&mut RowEdit {
                lookup: &|id| match &staged {
                    Some(staged) => staged.row(&self.scope, id),
                    None => shared.committed_row(&self.scope, id),
                },
                rows: &mut rows,
                get_id: &*self.get_id,
            });
            match staged {
                Some(staged) => staged.push(rows),
                None => shared.commit(&self.scope, rows),
            }
        }

        /// Records a replayable row mutation on an existing [`SyncOptimisticLayer`].
        pub fn optimistic(
            &self,
            layer: &mut SyncOptimisticLayer,
            edit: impl Fn(&mut RowEdit<'_, T, K>) + Send + Sync + 'static,
        ) {
            let shared = Arc::clone(&self.shared);
            let get_id = Arc::clone(&self.get_id);
            layer.update(self.shared.overlay.handle(), move |state| {
                let mut next = state.clone();
                edit(&mut RowEdit {
                    lookup: &|id| shared.index().committed_row(state, id),
                    rows: &mut next.rows,
                    get_id: &*get_id,
                });
                next
            });
        }
    }

    #[cfg(feature = "protocol")]
    impl<T, K> zwire_protocol::SyncCollectionBridgeTarget for SyncTransactionalCollection<T, K>
    where
        T: zwire_protocol::WireCodec + Clone + PartialEq + Send + Sync + 'static,
        K: zwire_protocol::WireCodec + Clone + Ord + Send + Sync + 'static,
    {
        fn tracks_origin(&self) -> bool {
            true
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
                    let item = T::from_wire(wire)?;
                    self.edit(|e| e.upsert(item));
                    Ok(())
                }
                zwire_protocol::CollectionPatchOp::Delete => {
                    let wire = patch
                        .id
                        .as_ref()
                        .ok_or(zwire_protocol::WireError::MissingField("id"))?;
                    let id = K::from_wire(wire)?;
                    self.edit(|e| e.remove(id));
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
            let get_id = Arc::clone(&self.get_id);
            self.shared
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

        fn snapshot_wire(&self) -> Vec<zwire_protocol::WireValue> {
            self.get_range(0, usize::MAX)
                .into_iter()
                .map(|item| item.to_wire())
                .collect()
        }

        fn replace_snapshot(
            &self,
            rows: &[zwire_protocol::WireValue],
        ) -> Result<(), zwire_protocol::WireError> {
            let mut decoded = Vec::with_capacity(rows.len());
            for row in rows {
                decoded.push(T::from_wire(row)?);
            }
            self.edit(|e| {
                e.clear();
                for item in decoded {
                    e.upsert(item);
                }
            });
            Ok(())
        }
    }
}

#[cfg(feature = "sync")]
pub use sync_tx_collection::SyncTransactionalCollection;
