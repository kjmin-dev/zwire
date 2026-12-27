use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::cmp::Ordering;
use core::fmt;

use zwire_collections::Collection;
use zwire_core::internal::{
    CallbackPanics, alloc_token, change_in_draft, change_origin, get_committed_val,
    has_active_draft, has_atom_ext, is_capturing_writes, retain_in_draft, set_draft_commit,
};
use zwire_core::{Atom, CleanupFn, Computed, Scope};
use zwire_tx::{OptimisticLayer, on_settled};

use crate::CollectionChange;
use crate::change_feed::ChangeFeed;
use crate::owned::Owned;
use crate::row_log::{Counts, Edited, Index, Journal, Overlay, Policy, Removed, Rows, State};

type DynIdFn<T, K> = Rc<dyn Fn(&T) -> K>;
type DynCmpFn<T> = Rc<dyn Fn(&T, &T) -> Ordering>;
type DynFltFn<T> = Rc<dyn Fn(&T) -> bool>;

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

type LocalState<T, K> = State<T, K, (), StagedRows<T, K>>;
type LocalRows<T, K> = Collection<
    T,
    K,
    Box<dyn Fn(&T) -> K>,
    Box<dyn Fn(&T, &T) -> Ordering>,
    Box<dyn Fn(&T) -> bool>,
>;
type LocalIndex<T, K> =
    Index<T, K, Box<dyn Fn(&T) -> K>, Box<dyn Fn(&T, &T) -> Ordering>, Box<dyn Fn(&T) -> bool>>;

/// Committed rows: the index, and the edits that can still be rolled back.
struct Store<T: 'static, K: Ord + 'static> {
    index: LocalIndex<T, K>,
    /// Each commit with the bridge it came from.
    journal: Journal<T, K, usize, LocalRows<T, K>>,
}

impl<T: Clone, K: Clone + Ord> Store<T, K> {
    /// The committed row at `rev`, without the edits of layers and drafts.
    fn row(&self, rev: u64, id: &K) -> Option<&T> {
        let edited = self.journal.row_at(rev, id);
        edited.map_or_else(|| self.index.col.get(id), Edited::row)
    }
}

/// State shared by every handle, signal, and hook of a collection.
struct Shared<T: 'static, K: Ord + 'static> {
    store: RefCell<Store<T, K>>,
    overlay: Owned<Atom<LocalState<T, K>>>,
    feed: Rc<ChangeFeed<CollectionChange<T, K>>>,
    /// Highest revision ever used. A rolled back commit does not free its revision.
    last_rev: Cell<u64>,
    token: u64,
    get_id: DynIdFn<T, K>,
    compare: DynCmpFn<T>,
    filter: DynFltFn<T>,
}

impl<T: Clone + PartialEq + 'static, K: Clone + Ord + 'static> Shared<T, K> {
    /// An empty collection with the same order and filter as the index.
    fn empty_rows(
        get_id: &DynIdFn<T, K>,
        compare: &DynCmpFn<T>,
        filter: &DynFltFn<T>,
    ) -> LocalRows<T, K> {
        let (get_id, compare, filter) = (Rc::clone(get_id), Rc::clone(compare), Rc::clone(filter));
        Collection::with_filter(
            Box::new(move |row| get_id(row)),
            Box::new(move |a, b| compare(a, b)),
            Box::new(move |row| filter(row)),
        )
    }

    /// Reads the row as seen in `state`.
    fn with_row<R>(
        &self,
        state: &LocalState<T, K>,
        id: &K,
        read: impl FnOnce(Option<&T>) -> R,
    ) -> R {
        let store = self.store.borrow();
        let journal = store.journal.at(state.rev);
        read(store.index.row(&[&journal, &state.rows], id))
    }

    fn row(&self, state: &LocalState<T, K>, id: &K) -> Option<T> {
        self.with_row(state, id, |row| Some(row?.clone()))
    }

    fn has(&self, state: &LocalState<T, K>, id: &K) -> bool {
        self.with_row(state, id, |row| row.is_some())
    }

    fn count(&self, state: &LocalState<T, K>) -> Counts {
        if !self.store.borrow().journal.is_empty() {
            let mut store = self.store.borrow_mut();
            let Store { index, journal } = &mut *store;
            let row_below = |id: &K| index.col.get(id);
            journal.count_at(state.rev, index.counts(), &row_below, &*self.filter);
        }
        let store = self.store.borrow();
        let journal = store.journal.at(state.rev);
        store.index.count(&[&journal, &state.rows], &*self.filter)
    }

    /// Prepares the journal for reading more than single rows at `rev`.
    fn prepare_sorted(&self, rev: u64) {
        if self.store.borrow().journal.is_empty() {
            return;
        }
        // Dropped after the borrow, since rows may read the collection while being dropped.
        let mut removed = Removed::default();
        let create = || Self::empty_rows(&self.get_id, &self.compare, &self.filter);
        let mut store = self.store.borrow_mut();
        store.journal.prepare_sorted(rev, create, &mut removed);
        drop(store);
        drop(removed);
    }

    fn range(&self, state: &LocalState<T, K>, offset: usize, limit: usize) -> Vec<T> {
        self.prepare_sorted(state.rev);
        let store = self.store.borrow();
        let journal = store.journal.at(state.rev);
        store
            .index
            .range(&[&journal, &state.rows], &self.policy(), offset, limit)
    }

    fn policy(&self) -> Policy<'_, T, K> {
        Policy {
            get_id: &*self.get_id,
            compare: &*self.compare,
            filter: &*self.filter,
        }
    }

    /// Revision of the committed state, unless the scope is disposed.
    fn committed_rev(&self, scope: &Scope) -> Option<u64> {
        let state = get_committed_val(scope, self.overlay.handle().id()).ok()?;
        state
            .downcast_ref()
            .map(|state: &LocalState<T, K>| state.rev)
    }

    #[cfg(feature = "protocol")]
    fn committed_row(&self, scope: &Scope, id: &K) -> Option<T> {
        let rev = self.committed_rev(scope);
        let rev = rev.unwrap_or_else(|| self.last_rev.get());
        self.store.borrow().row(rev, id).cloned()
    }

    /// Every committed row, also those that the filter leaves out.
    #[cfg(feature = "protocol")]
    fn committed_rows(&self, scope: &Scope) -> Vec<T> {
        let rev = self.committed_rev(scope);
        let rev = rev.unwrap_or_else(|| self.last_rev.get());
        self.prepare_sorted(rev);
        let store = self.store.borrow();
        let journal = store.journal.at(rev);
        store.index.all(&[&journal], &self.policy())
    }

    /// Commits `rows` by passing the next state to `write`, and delivers the change unless an
    /// enclosing atomic write can still roll it back.
    fn commit(
        self: &Rc<Self>,
        scope: &Scope,
        rows: Rows<T, K>,
        write: impl FnOnce(LocalState<T, K>),
    ) {
        let mut removed = Removed::default();
        let rev = self.last_rev.get() + 1;
        self.last_rev.set(rev);
        let origin = change_origin(scope);
        // The index can take the rows at once unless they can be rolled back, layers read them
        // while the state is written, or it has not absorbed earlier commits yet.
        let staged = is_capturing_writes(scope)
            || has_atom_ext(scope, self.overlay.handle().id())
            || !self.store.borrow().journal.is_empty();
        if staged {
            let base = self.committed_rev(scope).unwrap_or_default();
            let mut store = self.store.borrow_mut();
            store.journal.append(base, rev, origin, rows, &mut removed);
        } else {
            let track = self.feed.is_active();
            let changes = self
                .store
                .borrow_mut()
                .index
                .absorb(rev, rows, track, &mut removed);
            self.feed.push_from(origin, changes);
        }
        let mut panics = CallbackPanics::default();
        // The batch makes signals wait until the index has absorbed the rows.
        panics.run(|| {
            scope.batch(|| {
                write(State::committed(rev, ()));
                if staged {
                    self.absorb(scope);
                }
            });
        });
        // Dropping rows can run user code, which has to find this commit complete.
        panics.run(|| drop(removed));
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
        let rev = self.committed_rev(scope).unwrap_or_default();
        let track = self.feed.is_active();
        let mut removed = Removed::default();
        let mut store = self.store.borrow_mut();
        let Store { index, journal } = &mut *store;
        // Nothing can bring back what is newer than the committed state.
        let mut journal = core::mem::take(journal);
        journal.take_commits(rev, |rev, origin, rows| {
            let changes = index.absorb(rev, rows, track, &mut removed);
            self.feed.push_from(origin, changes);
        });
        // The journal still holds what has been rolled back.
        drop(store);
        drop((journal, removed));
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
        match self.rows.row(id) {
            Some(edited) => edited.row().cloned(),
            None => (self.lookup)(id),
        }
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
}

impl<T: 'static, K: Ord + 'static> Clone for TransactionalCollection<T, K> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            shared: Rc::clone(&self.shared),
        }
    }
}

impl<T, K: Clone + Ord> fmt::Debug for TransactionalCollection<T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("TransactionalCollection");
        if let Ok(store) = self.shared.store.try_borrow() {
            s.field("base_len", &store.index.col.len())
                .field("base_rev", &store.index.absorbed);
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

        let rows = Shared::empty_rows(&get_id, &compare, &filter);
        Self {
            scope: scope.clone(),
            shared: Rc::new(Shared {
                store: RefCell::new(Store {
                    index: Index::new(rows),
                    journal: Journal::default(),
                }),
                overlay: Owned::new(scope, scope.atom(State::committed(0, ()))),
                feed: ChangeFeed::new(scope),
                last_rev: Cell::new(0),
                token: alloc_token(scope),
                get_id,
                compare,
                filter,
            }),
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

    /// Reads the state visible in the current transaction context.
    fn read<R>(&self, read: impl FnOnce(&Shared<T, K>, &LocalState<T, K>) -> R) -> R {
        let shared = &self.shared;
        let atom = shared.overlay.handle();
        retain_in_draft(&self.scope, atom.id(), || Rc::new(Rc::clone(shared)));
        self.scope.with(atom, |state| read(shared, state))
    }

    /// Derives a signal from the rows visible in the current transaction context.
    fn derive<R: PartialEq + 'static>(
        &self,
        read: impl Fn(&Shared<T, K>, &LocalState<T, K>) -> R + 'static,
    ) -> Computed<R> {
        let shared = Rc::clone(&self.shared);
        self.scope
            .computed(move |cx| cx.with(shared.overlay.handle(), |state| read(&shared, state)))
    }

    /// Reads a row, including filtered rows, from the current transaction context.
    pub fn get(&self, id: &K) -> Option<T> {
        self.read(|shared, state| shared.row(state, id))
    }

    /// Returns `true` if `id` exists in the current transaction context.
    pub fn contains_key(&self, id: &K) -> bool {
        self.read(|shared, state| shared.has(state, id))
    }

    /// Total number of rows in the current transaction context.
    pub fn len(&self) -> usize {
        self.read(|shared, state| shared.count(state).all)
    }

    /// Returns `true` when there are no rows in the current transaction context.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of indexed (filter-passing) rows in the current transaction context.
    pub fn indexed_len(&self) -> usize {
        self.read(|shared, state| shared.count(state).indexed)
    }

    /// Returns a snapshot of the top `k` sorted rows.
    pub fn get_top_k(&self, k: usize) -> Vec<T> {
        self.get_range(0, k)
    }

    /// Returns a snapshot of a sorted window.
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        self.read(|shared, state| shared.range(state, offset, limit))
    }

    /// Tracks the top `k` sorted rows, including optimistic and draft changes.
    pub fn top_k_signal(&self, k: usize) -> Computed<Vec<T>> {
        self.range_signal(0, k)
    }

    /// Tracks an ordered window, including optimistic and draft changes.
    pub fn range_signal(&self, offset: usize, limit: usize) -> Computed<Vec<T>> {
        self.derive(move |shared, state| shared.range(state, offset, limit))
    }

    /// Reactive signal tracking one row by key (`Option<T>`).
    pub fn get_signal(&self, id: K) -> Computed<Option<T>> {
        self.derive(move |shared, state| shared.row(state, &id))
    }

    /// Reactive signal tracking whether `id` exists.
    pub fn has_signal(&self, id: K) -> Computed<bool> {
        self.derive(move |shared, state| shared.has(state, &id))
    }

    /// Reactive signal tracking total row count.
    pub fn len_signal(&self) -> Computed<usize> {
        self.derive(|shared, state| shared.count(state).all)
    }

    /// Reactive signal tracking indexed (filter-passing) row count.
    pub fn indexed_len_signal(&self) -> Computed<usize> {
        self.derive(|shared, state| shared.count(state).indexed)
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
                let rev = shared.committed_rev(&self.scope)?;
                shared.store.borrow().row(rev, id).cloned()
            },
            rows: &mut rows,
            get_id: &*shared.get_id,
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
        let atom = shared.overlay.handle();
        let own = self.scope.try_with(atom, |state| {
            let mut own = Rows::default();
            edit(&mut RowEdit {
                lookup: &|id| shared.row(state, id),
                rows: &mut own,
                get_id: &*shared.get_id,
            });
            own
        });
        let Ok(own) = own else {
            return;
        };
        let both = (own.clone(), own);
        let displaced = change_in_draft(&self.scope, atom.id(), |state: &mut LocalState<T, K>| {
            let staged = state.staged.get_or_insert_with(|| StagedRows {
                rows: Rows::default(),
                shared: Rc::clone(shared),
            });
            (state.rows.apply(both.0), staged.rows.apply(both.1))
        });
        drop(displaced);
    }

    /// Records a replayable row mutation on an existing optimistic layer.
    pub fn optimistic(
        &self,
        layer: &mut OptimisticLayer,
        edit: impl Fn(&mut RowEdit<'_, T, K>) + 'static,
    ) {
        let shared = Rc::clone(&self.shared);
        layer.update(self.shared.overlay.handle(), move |state| {
            let mut next = state.clone();
            edit(&mut RowEdit {
                lookup: &|id| shared.store.borrow().row(state.rev, id).cloned(),
                rows: &mut next.rows,
                get_id: &*shared.get_id,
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
        let get_id = Rc::clone(&self.shared.get_id);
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

    fn row_id(&self, item: &zwire_protocol::WireValue) -> Option<zwire_protocol::WireValue> {
        let row = T::from_wire(item).ok()?;
        Some((self.shared.get_id)(&row).to_wire())
    }

    fn read_row(&self, id: &zwire_protocol::WireValue) -> Option<zwire_protocol::WireValue> {
        let id = K::from_wire(id).ok()?;
        Some(self.shared.committed_row(&self.scope, &id)?.to_wire())
    }

    fn snapshot_wire(&self) -> Vec<zwire_protocol::WireValue> {
        let rows = self.shared.committed_rows(&self.scope);
        rows.iter().map(T::to_wire).collect()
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

    use zwire_collections::Collection;
    use zwire_core::internal::{CallbackPanics, SyncVal};
    use zwire_core::{SyncAtom, SyncCleanupFn, SyncComputed, SyncScope};
    use zwire_tx::{SyncOptimisticLayer, SyncStagedWrite, SyncStages};

    use super::RowEdit;
    use crate::CollectionChange;
    use crate::change_feed::{Changes, Source, SyncChangeFeed};
    use crate::owned::SyncOwned;
    use crate::row_log::{Counts, Index, Journal, Overlay, Policy, Removed, Rows, State};

    type SyncIdFn<T, K> = Arc<dyn Fn(&T) -> K + Send + Sync>;
    type SyncCmpFn<T> = Arc<dyn Fn(&T, &T) -> Ordering + Send + Sync>;
    type SyncFltFn<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;

    struct SyncCommit<T, K: Ord> {
        source: Source,
        /// Empty once the index has absorbed them.
        rows: RwLock<Option<Rows<T, K>>>,
    }

    impl<T, K: Ord> SyncCommit<T, K> {
        const fn new(source: Source, rows: Rows<T, K>) -> Self {
            Self {
                source,
                rows: RwLock::new(Some(rows)),
            }
        }

        fn rows(&self) -> RwLockReadGuard<'_, Option<Rows<T, K>>> {
            self.rows.read().unwrap_or_else(PoisonError::into_inner)
        }

        fn take(&self) -> Option<Rows<T, K>> {
            self.rows
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        }
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Commits that the index had not absorbed yet when a state was committed, oldest first.
    /// There is only more than one if writers overlap.
    struct Log<T, K: Ord> {
        earlier: Vec<(u64, Arc<SyncCommit<T, K>>)>,
        last: Option<(u64, Arc<SyncCommit<T, K>>)>,
    }

    impl<T, K: Ord> Clone for Log<T, K> {
        fn clone(&self) -> Self {
            Self {
                earlier: self.earlier.clone(),
                last: self.last.clone(),
            }
        }
    }

    impl<T, K: Ord> Log<T, K> {
        const fn new() -> Self {
            Self {
                earlier: Vec::new(),
                last: None,
            }
        }

        /// Commits that an index which has absorbed `absorbed` is missing.
        fn after(
            &self,
            absorbed: u64,
        ) -> impl DoubleEndedIterator<Item = &(u64, Arc<SyncCommit<T, K>>)> {
            let all = self.earlier.iter().chain(&self.last);
            all.filter(move |(rev, _)| *rev > absorbed)
        }
    }

    type SyncState<T, K> = State<T, K, Log<T, K>>;
    type SyncRows<T, K> = Collection<
        T,
        K,
        Box<dyn Fn(&T) -> K + Send + Sync>,
        Box<dyn Fn(&T, &T) -> Ordering + Send + Sync>,
        Box<dyn Fn(&T) -> bool + Send + Sync>,
    >;
    type SyncIndex<T, K> = Index<
        T,
        K,
        Box<dyn Fn(&T) -> K + Send + Sync>,
        Box<dyn Fn(&T, &T) -> Ordering + Send + Sync>,
        Box<dyn Fn(&T) -> bool + Send + Sync>,
    >;
    type SyncJournal<T, K> = Journal<T, K, Source, SyncRows<T, K>>;

    /// What a reader has to prepare in a journal.
    #[derive(Clone, Copy)]
    enum Read {
        Row,
        Count,
        Range,
    }

    struct Shared<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        index: RwLock<SyncIndex<T, K>>,
        overlay: SyncOwned<SyncAtom<SyncState<T, K>>>,
        feed: Arc<SyncChangeFeed<CollectionChange<T, K>, Changes<CollectionChange<T, K>>>>,
        stages: Arc<SyncStages>,
        get_id: SyncIdFn<T, K>,
        compare: SyncCmpFn<T>,
        filter: SyncFltFn<T>,
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        Shared<T, K>
    {
        /// An empty collection with the same order and filter as the index.
        fn empty_rows(
            get_id: &SyncIdFn<T, K>,
            compare: &SyncCmpFn<T>,
            filter: &SyncFltFn<T>,
        ) -> SyncRows<T, K> {
            let (get_id, compare, filter) =
                (Arc::clone(get_id), Arc::clone(compare), Arc::clone(filter));
            Collection::with_filter(
                Box::new(move |row| get_id(row)),
                Box::new(move |a, b| compare(a, b)),
                Box::new(move |row| filter(row)),
            )
        }

        fn index(&self) -> RwLockReadGuard<'_, SyncIndex<T, K>> {
            self.index.read().unwrap_or_else(PoisonError::into_inner)
        }

        /// Reads the index through what `state` has on top of it.
        fn read<R>(
            &self,
            state: &SyncState<T, K>,
            read: impl FnOnce(&SyncIndex<T, K>, &[&dyn Overlay<T, K>]) -> R,
        ) -> R {
            let index = self.index();
            if state.rev <= index.absorbed {
                return read(&index, &[&state.rows]);
            }
            // The index cannot absorb these commits while it is locked.
            let log = state.log.after(index.absorbed);
            let commits: Vec<_> = log.map(|(_, commit)| commit.rows()).collect();
            let mut overlays: Vec<&dyn Overlay<T, K>> = Vec::with_capacity(commits.len() + 1);
            for rows in commits.iter().filter_map(|rows| rows.as_ref()) {
                overlays.push(rows);
            }
            overlays.push(&state.rows);
            read(&index, &overlays)
        }

        fn with_row<R>(
            &self,
            state: &SyncState<T, K>,
            id: &K,
            read: impl FnOnce(Option<&T>) -> R,
        ) -> R {
            self.read(state, |index, overlays| read(index.row(overlays, id)))
        }

        fn count(&self, state: &SyncState<T, K>) -> Counts {
            self.read(state, |index, overlays| {
                index.count(overlays, &*self.filter)
            })
        }

        fn range(&self, state: &SyncState<T, K>, offset: usize, limit: usize) -> Vec<T> {
            self.read(state, |index, overlays| {
                index.range(overlays, &self.policy(), offset, limit)
            })
        }

        fn policy(&self) -> Policy<'_, T, K> {
            Policy {
                get_id: &*self.get_id,
                compare: &*self.compare,
                filter: &*self.filter,
            }
        }

        /// The committed row, without the edits of layers.
        fn row_in(&self, state: &SyncState<T, K>, id: &K) -> Option<T> {
            let index = self.index();
            for (_, commit) in state.log.after(index.absorbed).rev() {
                if let Some(row) = commit.rows().as_ref().and_then(|rows| rows.row(id)) {
                    return row.row().cloned();
                }
            }
            index.col.get(id).cloned()
        }

        /// Every committed row, also those that the filter leaves out.
        #[cfg(feature = "protocol")]
        fn committed_rows(&self, scope: &SyncScope) -> Vec<T> {
            let Ok(snapshot) = scope.atom_snapshot(self.overlay.handle().id()) else {
                return self.index().col.iter_all().cloned().collect();
            };
            let Some(state) = snapshot.committed().downcast_ref::<SyncState<T, K>>() else {
                return Vec::new();
            };
            // Its rows are edits of layers, if there are any.
            let state = SyncState::committed(state.rev, state.log.clone());
            self.read(&state, |index, overlays| {
                index.all(overlays, &self.policy())
            })
        }

        fn committed_row(&self, scope: &SyncScope, id: &K) -> Option<T> {
            let snapshot = scope.atom_snapshot(self.overlay.handle().id()).ok()?;
            self.row_in(snapshot.committed().downcast_ref()?, id)
        }

        /// The state that appends `commits` to `committed`.
        fn next(&self, committed: &SyncVal, commits: &[Arc<SyncCommit<T, K>>]) -> Option<SyncVal> {
            let state: &SyncState<T, K> = committed.downcast_ref()?;
            let mut rev = state.rev;
            let mut log = Log::new();
            let absorbed = self.index().absorbed;
            if rev > absorbed {
                log.earlier.extend(state.log.after(absorbed).cloned());
            }
            for commit in commits {
                rev += 1;
                log.earlier
                    .extend(log.last.replace((rev, Arc::clone(commit))));
            }
            Some(Arc::new(SyncState::<T, K>::committed(rev, log)))
        }

        /// Moves the commits of a published state into the index and queues their changes.
        /// Every state lists all commits that are not in the index yet, so the order in which
        /// writers get here does not matter.
        fn absorb(&self, published: &SyncVal) {
            let Some(state) = published.downcast_ref::<SyncState<T, K>>() else {
                return;
            };
            let mut removed = Removed::default();
            let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
            for (rev, commit) in state.log.after(index.absorbed) {
                let rows = commit.take();
                if let Some(rows) = rows {
                    self.absorb_rows(&mut index, *rev, commit.source, rows, &mut removed);
                }
            }
            drop(index);
        }

        /// Queues the changes under the lock of the index, which orders the commits.
        fn absorb_rows(
            &self,
            index: &mut SyncIndex<T, K>,
            rev: u64,
            source: Source,
            rows: Rows<T, K>,
            removed: &mut Removed<T>,
        ) {
            let changes = index.absorb(rev, rows, self.feed.is_active(), removed);
            if !changes.as_slice().is_empty() {
                self.feed.push(source, changes);
            }
        }

        fn commit(&self, scope: &SyncScope, rows: Rows<T, K>) {
            let commit = Arc::new(SyncCommit::new(Source::current(), rows));
            let mut installed = false;
            let mut panics = CallbackPanics::default();
            panics.run(|| {
                while !installed {
                    installed = self.try_commit(scope, &commit);
                }
            });
            if self.feed.is_active() {
                panics.run(|| self.feed.drain(|changes| changes));
            }
            panics.finish();
        }

        /// Returns `false` if a concurrent commit won.
        fn try_commit(&self, scope: &SyncScope, commit: &Arc<SyncCommit<T, K>>) -> bool {
            let Ok(snapshot) = scope.atom_snapshot(self.overlay.handle().id()) else {
                // The scope is disposed. Change listeners outlive it, like those of the other
                // collections.
                let mut removed = Removed::default();
                let mut index = self.index.write().unwrap_or_else(PoisonError::into_inner);
                let rows = commit.take();
                if let Some(rows) = rows {
                    let rev = index.absorbed + 1;
                    self.absorb_rows(&mut index, rev, commit.source, rows, &mut removed);
                }
                drop(index);
                return true;
            };
            let next = self
                .next(snapshot.committed(), core::slice::from_ref(commit))
                .expect("typed state");
            let change = snapshot.with_base(Arc::clone(&next)).expect("typed state");
            let mut installed = false;
            // A disposed scope is dealt with by the next attempt.
            let _ = scope.publish_atoms_with(core::slice::from_ref(&change), &[], false, || {
                installed = true;
                self.absorb(&next);
            });
            installed
        }
    }

    /// Edits made by a settlement that has not published yet.
    struct StagedRows<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        shared: Arc<Shared<T, K>>,
        log: Mutex<StagedLog<T, K>>,
    }

    struct StagedLog<T: 'static, K: Ord + 'static> {
        /// Committed rows the edits depend on.
        reads: BTreeMap<K, Option<T>>,
        journal: SyncJournal<T, K>,
        /// State the rows were last counted over.
        counted: Option<Arc<SyncState<T, K>>>,
        /// The edits in the form to be committed, once the settlement publishes.
        commits: Vec<Arc<SyncCommit<T, K>>>,
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        StagedRows<T, K>
    {
        fn new(shared: Arc<Shared<T, K>>) -> Self {
            Self {
                shared,
                log: Mutex::new(StagedLog {
                    reads: BTreeMap::new(),
                    journal: Journal::default(),
                    counted: None,
                    commits: Vec::new(),
                }),
            }
        }

        /// Reads the index through `state` and the staged edits.
        fn read<R>(
            &self,
            state: &Arc<SyncState<T, K>>,
            needs: Read,
            read: impl FnOnce(&SyncIndex<T, K>, &[&dyn Overlay<T, K>]) -> R,
        ) -> R {
            // Dropped after the locks.
            let mut removed = Removed::default();
            let shared = &self.shared;
            shared.read(state, |index, below| {
                let mut log = lock(&self.log);
                let StagedLog {
                    journal, counted, ..
                } = &mut *log;
                let rev = journal.last_rev();
                match needs {
                    Read::Row => {}
                    Read::Count => {
                        if counted
                            .as_ref()
                            .is_none_or(|over| !Arc::ptr_eq(over, state))
                        {
                            journal.forget_counts();
                            *counted = Some(Arc::clone(state));
                        }
                        let filter = &*shared.filter;
                        let row_below = |id: &K| index.row(below, id);
                        journal.count_at(rev, index.count(below, filter), &row_below, filter);
                    }
                    Read::Range => {
                        let create =
                            || Shared::empty_rows(&shared.get_id, &shared.compare, &shared.filter);
                        journal.prepare_sorted(rev, create, &mut removed);
                    }
                }
                let staged = journal.at(rev);
                let mut overlays = Vec::with_capacity(below.len() + 1);
                overlays.extend_from_slice(below);
                overlays.push(&staged);
                read(index, &overlays)
            })
        }

        /// Reads a row for an edit, whose outcome then depends on it.
        fn row(&self, scope: &SyncScope, id: &K) -> Option<T> {
            {
                let log = lock(&self.log);
                let staged = log.journal.row_at(log.journal.last_rev(), id);
                if let Some(edited) = staged {
                    return edited.row().cloned();
                }
                if let Some(read) = log.reads.get(id) {
                    return read.clone();
                }
            }
            let row = self.shared.committed_row(scope, id);
            let replaced = lock(&self.log).reads.insert(id.clone(), row.clone());
            drop(replaced);
            row
        }

        fn push(&self, rows: Rows<T, K>) {
            let mut removed = Removed::default();
            let mut log = lock(&self.log);
            let base = log.journal.last_rev();
            let source = Source::current();
            log.journal
                .append(base, base + 1, source, rows, &mut removed);
        }

        /// Turns the edits into commits, one for each run of edits from the same source.
        fn commits(&self) -> Vec<Arc<SyncCommit<T, K>>> {
            let mut journal = core::mem::take(&mut lock(&self.log).journal);
            if !journal.is_empty() {
                let mut runs: Vec<(Source, Rows<T, K>)> = Vec::new();
                journal.take_commits(u64::MAX, |_, source, rows| match runs.last_mut() {
                    Some((last, run)) if *last == source => drop(run.apply(rows)),
                    _ => runs.push((source, rows)),
                });
                let commits = runs
                    .into_iter()
                    .map(|(source, rows)| Arc::new(SyncCommit::new(source, rows)));
                lock(&self.log).commits.extend(commits);
            }
            lock(&self.log).commits.clone()
        }
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        SyncStagedWrite for StagedRows<T, K>
    {
        fn merge(&self, committed: &SyncVal) -> Option<SyncVal> {
            let reads = core::mem::take(&mut lock(&self.log).reads);
            let state: &SyncState<T, K> = committed.downcast_ref()?;
            let valid = reads
                .iter()
                .all(|(id, read)| self.shared.row_in(state, id) == *read);
            lock(&self.log).reads = reads;
            valid
                .then(|| self.shared.next(committed, &self.commits()))
                .flatten()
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
    }

    impl<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> Clone
        for SyncTransactionalCollection<T, K>
    {
        fn clone(&self) -> Self {
            Self {
                scope: self.scope.clone(),
                shared: Arc::clone(&self.shared),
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

            let rows = Shared::empty_rows(&get_id, &compare, &filter);
            Self {
                scope: scope.clone(),
                shared: Arc::new(Shared {
                    index: RwLock::new(Index::new(rows)),
                    overlay: SyncOwned::new(scope, scope.atom(State::committed(0, Log::new()))),
                    feed: SyncChangeFeed::new(),
                    stages: SyncStages::of(scope),
                    get_id,
                    compare,
                    filter,
                }),
            }
        }

        /// Subscribes to committed base changes (invoked outside all internal locks).
        ///
        /// Every listener sees changes in commit order, across threads as well: a change
        /// committed while another one is being delivered is queued behind it, and the thread
        /// that is already delivering passes it on. If listeners fall behind, a write waits for
        /// a short time for them to catch up, or takes over the delivery. A panicking listener
        /// does not stop the others. Edits staged in a settlement are delivered only if it
        /// publishes.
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
        fn read<R>(
            &self,
            needs: Read,
            read: impl FnOnce(&SyncIndex<T, K>, &[&dyn Overlay<T, K>]) -> R,
        ) -> R {
            if let Some(staged) = self.staged() {
                let state = self.scope.get_arc(self.shared.overlay.handle());
                return staged.read(&state, needs, read);
            }
            self.scope.with(self.shared.overlay.handle(), |state| {
                self.shared.read(state, read)
            })
        }

        /// Derives a signal from the published rows.
        fn derive<R: PartialEq + Send + Sync + 'static>(
            &self,
            read: impl Fn(&Shared<T, K>, &SyncState<T, K>) -> R + Send + Sync + 'static,
        ) -> SyncComputed<R> {
            let shared = Arc::clone(&self.shared);
            self.scope
                .computed(move |cx| cx.with(shared.overlay.handle(), |state| read(&shared, state)))
        }

        /// Reads a row from the current effective view.
        pub fn get(&self, id: &K) -> Option<T> {
            self.read(Read::Row, |index, overlays| {
                index.row(overlays, id).cloned()
            })
        }

        /// Returns `true` if `id` exists in the current effective view.
        pub fn contains_key(&self, id: &K) -> bool {
            self.read(Read::Row, |index, overlays| {
                index.row(overlays, id).is_some()
            })
        }

        /// Total number of rows in the current effective view.
        pub fn len(&self) -> usize {
            let filter = &*self.shared.filter;
            self.read(Read::Count, |index, overlays| index.count(overlays, filter))
                .all
        }

        /// Returns `true` if there are no rows in the current effective view.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Number of indexed (filter-passing) rows in the current effective view.
        pub fn indexed_len(&self) -> usize {
            let filter = &*self.shared.filter;
            self.read(Read::Count, |index, overlays| index.count(overlays, filter))
                .indexed
        }

        /// Returns a snapshot of the top `k` sorted rows.
        pub fn get_top_k(&self, k: usize) -> Vec<T> {
            self.get_range(0, k)
        }

        /// Returns a snapshot of a sorted window.
        pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
            let policy = self.shared.policy();
            self.read(Read::Range, |index, overlays| {
                index.range(overlays, &policy, offset, limit)
            })
        }

        /// Tracks the top `k` sorted rows, including optimistic overlays.
        pub fn top_k_signal(&self, k: usize) -> SyncComputed<Vec<T>> {
            self.range_signal(0, k)
        }

        /// Tracks an ordered window, including optimistic overlays.
        pub fn range_signal(&self, offset: usize, limit: usize) -> SyncComputed<Vec<T>> {
            self.derive(move |shared, state| shared.range(state, offset, limit))
        }

        /// Reactive signal tracking one row by key.
        pub fn get_signal(&self, id: K) -> SyncComputed<Option<T>> {
            self.derive(move |shared, state| shared.with_row(state, &id, |row| Some(row?.clone())))
        }

        /// Reactive signal tracking whether `id` exists.
        pub fn has_signal(&self, id: K) -> SyncComputed<bool> {
            self.derive(move |shared, state| shared.with_row(state, &id, |row| row.is_some()))
        }

        /// Reactive signal tracking total row count.
        pub fn len_signal(&self) -> SyncComputed<usize> {
            self.derive(|shared, state| shared.count(state).all)
        }

        /// Reactive signal tracking indexed (filter-passing) row count.
        pub fn indexed_len_signal(&self) -> SyncComputed<usize> {
            self.derive(|shared, state| shared.count(state).indexed)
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
                stage.get_or_stage(shared.overlay.handle().id(), || {
                    StagedRows::new(Arc::clone(shared))
                })
            });
            let mut rows = Rows::default();
            edit(&mut RowEdit {
                lookup: &|id| match &staged {
                    Some(staged) => staged.row(&self.scope, id),
                    None => shared.committed_row(&self.scope, id),
                },
                rows: &mut rows,
                get_id: &*shared.get_id,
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
            layer.update(self.shared.overlay.handle(), move |state| {
                let mut next = state.clone();
                edit(&mut RowEdit {
                    lookup: &|id| shared.row_in(state, id),
                    rows: &mut next.rows,
                    get_id: &*shared.get_id,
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
            let get_id = Arc::clone(&self.shared.get_id);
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

        fn row_id(&self, item: &zwire_protocol::WireValue) -> Option<zwire_protocol::WireValue> {
            let row = T::from_wire(item).ok()?;
            Some((self.shared.get_id)(&row).to_wire())
        }

        fn read_row(&self, id: &zwire_protocol::WireValue) -> Option<zwire_protocol::WireValue> {
            let id = K::from_wire(id).ok()?;
            Some(self.shared.committed_row(&self.scope, &id)?.to_wire())
        }

        fn snapshot_wire(&self) -> Vec<zwire_protocol::WireValue> {
            let rows = self.shared.committed_rows(&self.scope);
            rows.iter().map(T::to_wire).collect()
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
