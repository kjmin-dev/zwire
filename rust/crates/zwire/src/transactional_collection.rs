use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::any::Any;
use core::cell::{Cell, RefCell};
use core::cmp::Ordering;
use core::fmt;
use core::mem::DropGuard;

use zwire_collections::Collection;
use zwire_core::internal::{
    CallbackPanics, alloc_token, get_committed_val, has_active_draft, is_capturing_writes,
    schedule_flush_hook, set_draft_commit,
};
use zwire_core::{Atom, CleanupFn, Computed, Scope};
use zwire_tx::OptimisticLayer;

use crate::CollectionChange;
use crate::change_feed::{ChangeFeed, LOCAL, Origin};
use crate::owned::Owned;

type DynIdFn<T, K> = Rc<dyn Fn(&T) -> K>;
type DynCmpFn<T> = Rc<dyn Fn(&T, &T) -> Ordering>;
type DynFltFn<T> = Rc<dyn Fn(&T) -> bool>;
type BaseCol<T, K> = Collection<
    T,
    K,
    Box<dyn Fn(&T) -> K>,
    Box<dyn Fn(&T, &T) -> Ordering>,
    Box<dyn Fn(&T) -> bool>,
>;

/// Row edits by key. `None` deletes the row.
type Edits<T, K> = BTreeMap<K, Option<T>>;

/// Value of the overlay atom. The committed value never holds edits: `rev` names the state of
/// the base index it belongs to. Optimistic layers and drafts add their edits on top.
#[derive(Clone, PartialEq)]
struct OverlayState<T, K: Ord, G = ()> {
    rev: u64,
    cleared: bool,
    edits: Edits<T, K>,
    /// The part of `edits` a draft made itself, which is all that its commit applies.
    staged: Option<(bool, Edits<T, K>, G)>,
}

/// Keeps the overlay atom alive until a draft that staged edits has finished.
#[derive(Clone)]
struct KeepAlive(#[expect(dead_code, reason = "held for its destructor")] Rc<dyn Any>);

impl PartialEq for KeepAlive {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

type LocalOverlay<T, K> = OverlayState<T, K, KeepAlive>;

impl<T, K: Ord, G> OverlayState<T, K, G> {
    const fn committed(rev: u64) -> Self {
        Self {
            rev,
            cleared: false,
            edits: BTreeMap::new(),
            staged: None,
        }
    }
}

/// How to take one committed edit back out of the base index.
struct Undo<T, K> {
    rev: u64,
    prev_rev: u64,
    cleared: Vec<T>,
    rows: Vec<(K, Option<T>)>,
    origin: Origin,
    changes: Vec<CollectionChange<T, K>>,
}

struct BaseIndex<T: 'static, K: Ord + 'static> {
    col: BaseCol<T, K>,
    /// Revision of the rows in `col`.
    rev: u64,
    /// Highest revision ever assigned. Revisions of rolled back edits are not reused.
    last_rev: u64,
    /// `col` is ahead of the overlay atom, which is being written right now.
    in_flight: bool,
    /// Edits an enclosing atomic write can still roll back, oldest first.
    journal: Vec<Undo<T, K>>,
}

impl<T: Clone + PartialEq + 'static, K: Clone + Ord + 'static> BaseIndex<T, K> {
    /// Applies `edits` and journals how to undo them. Returns the new revision.
    fn apply(&mut self, cleared: bool, edits: Edits<T, K>, track: bool, origin: Origin) -> u64 {
        let mut undo = Undo {
            rev: self.last_rev + 1,
            prev_rev: self.rev,
            cleared: Vec::new(),
            rows: Vec::with_capacity(edits.len()),
            origin,
            changes: Vec::new(),
        };
        if cleared && !self.col.is_empty() {
            undo.cleared.extend(self.col.take_all());
            if track {
                undo.changes.push(CollectionChange::Clear);
            }
        }
        for (id, row) in edits {
            let previous = if let Some(row) = row {
                if track && self.col.get(&id) != Some(&row) {
                    undo.changes.push(CollectionChange::Upsert(row.clone()));
                }
                self.col.replace(row)
            } else {
                let Some(removed) = self.col.delete(&id) else {
                    continue;
                };
                if track {
                    undo.changes.push(CollectionChange::Delete(id.clone()));
                }
                Some(removed)
            };
            undo.rows.push((id, previous));
        }
        self.rev = undo.rev;
        self.last_rev = undo.rev;
        self.in_flight = true;
        self.journal.push(undo);
        self.rev
    }

    /// Rolls back every journaled edit newer than `rev`. Returns the discarded rows.
    fn roll_back_to(&mut self, rev: u64) -> Vec<T> {
        let mut discarded = Vec::new();
        while let Some(undo) = self.journal.pop_if(|undo| undo.rev > rev) {
            for (id, previous) in undo.rows.into_iter().rev() {
                discarded.extend(match previous {
                    Some(row) => self.col.replace(row),
                    None => self.col.delete(&id),
                });
            }
            if !undo.cleared.is_empty() {
                self.col.upsert_many(undo.cleared);
            }
            discarded.extend(undo.changes.into_iter().filter_map(|change| match change {
                CollectionChange::Upsert(row) => Some(row),
                CollectionChange::Delete(_) | CollectionChange::Clear => None,
            }));
            self.rev = undo.prev_rev;
        }
        discarded
    }
}

/// Committed rows and the change feed, shared by every handle, signal, and hook.
struct Shared<T: 'static, K: Ord + 'static> {
    base: RefCell<BaseIndex<T, K>>,
    overlay: Owned<Atom<LocalOverlay<T, K>>>,
    feed: Rc<ChangeFeed<CollectionChange<T, K>>>,
    flush_token: u64,
}

impl<T: Clone + PartialEq + 'static, K: Clone + Ord + 'static> Shared<T, K> {
    /// Rolls the base index back if an atomic write that edited it has failed since.
    fn reconcile(&self, scope: &Scope) {
        let Ok(committed) = get_committed_val(scope, self.overlay.handle().id()) else {
            return;
        };
        let Some(committed) = committed.downcast_ref::<LocalOverlay<T, K>>() else {
            return;
        };
        let rev = {
            let base = self.base.borrow();
            if base.rev == committed.rev && !base.in_flight {
                return;
            }
            base.rev
        };
        let mut base = self.base.borrow_mut();
        if rev == committed.rev {
            base.in_flight = false;
        } else if !base.in_flight {
            let discarded = base.roll_back_to(committed.rev);
            drop(base);
            drop(discarded);
        }
    }

    fn row(&self, id: &K) -> Option<T> {
        self.base.borrow().col.get(id).cloned()
    }

    /// Applies `edits` to the base index and commits the matching overlay state with `write`.
    ///
    /// The index changes first so that optimistic layers rebase over the new rows. It follows
    /// the overlay atom back if `write` fails or an enclosing atomic write rolls back.
    fn commit(
        self: &Rc<Self>,
        scope: &Scope,
        cleared: bool,
        edits: Edits<T, K>,
        write: impl FnOnce(LocalOverlay<T, K>),
    ) {
        let track = self.feed.is_active();
        let origin = self.feed.origin();
        let rev = self.base.borrow_mut().apply(cleared, edits, track, origin);
        let landed = Cell::new(false);
        let mut panics = CallbackPanics::default();
        panics.run(|| {
            let _landed = DropGuard::new(self, |this| this.base.borrow_mut().in_flight = false);
            self.feed
                .with_origin(LOCAL, || write(OverlayState::committed(rev)));
            landed.set(true);
        });
        if !landed.get() {
            // `write` may have failed before it reached the overlay atom.
            self.reconcile(scope);
        }
        panics.run(|| self.settle(scope));
        panics.finish();
    }

    /// Delivers journaled changes once no enclosing atomic write can roll them back.
    fn settle(self: &Rc<Self>, scope: &Scope) {
        if is_capturing_writes(scope) {
            let this = Rc::clone(self);
            let weak = scope.downgrade();
            schedule_flush_hook(
                scope,
                self.flush_token,
                Rc::new(move || {
                    if let Some(scope) = weak.upgrade() {
                        this.reconcile(&scope);
                        this.settle(&scope);
                    }
                }),
            );
            return;
        }
        let mut settled = core::mem::take(&mut self.base.borrow_mut().journal);
        for undo in &mut settled {
            self.feed
                .push_from(undo.origin, core::mem::take(&mut undo.changes));
        }
        drop(settled);
        self.feed.drain();
    }
}

/// A detached edit of a keyed collection. Updating an item's key replaces any displaced row.
pub struct RowEdit<'a, T, K: Ord> {
    base_lookup: &'a dyn Fn(&K) -> Option<T>,
    cleared: &'a mut bool,
    edits: &'a mut Edits<T, K>,
    get_id: &'a dyn Fn(&T) -> K,
}

impl<T, K: Ord> fmt::Debug for RowEdit<'_, T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowEdit")
            .field("edits", &self.edits.len())
            .field("cleared", &self.cleared)
            .finish_non_exhaustive()
    }
}

impl<T: Clone, K: Clone + Ord> RowEdit<'_, T, K> {
    /// Reads a row within this edit, returning a cloned copy if present.
    pub fn get(&self, id: &K) -> Option<T> {
        if let Some(entry) = self.edits.get(id) {
            return entry.clone();
        }
        if *self.cleared {
            return None;
        }
        (self.base_lookup)(id)
    }

    /// Inserts or replaces a row.
    pub fn upsert(&mut self, item: T) {
        let key = (self.get_id)(&item);
        self.edits.insert(key, Some(item));
    }

    /// Updates the row, returning `false` when it was absent at replay time.
    pub fn update(&mut self, id: &K, change: impl FnOnce(&T) -> T) -> bool {
        let Some(prev) = self.get(id) else {
            return false;
        };
        let next = change(&prev);
        let next_id = (self.get_id)(&next);
        if &next_id != id {
            self.edits.insert(id.clone(), None);
        }
        self.edits.insert(next_id, Some(next));
        true
    }

    /// Removes a row and returns its previous value.
    pub fn delete(&mut self, id: &K) -> Option<T> {
        let prev = self.get(id);
        if prev.is_some() {
            self.edits.insert(id.clone(), None);
        }
        prev
    }

    /// Clears all rows within this edit.
    pub fn clear(&mut self) {
        *self.cleared = true;
        self.edits.clear();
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
        if let Ok(base) = self.shared.base.try_borrow() {
            s.field("base_len", &base.col.len())
                .field("base_rev", &base.rev);
        } else {
            s.field("state", &"<borrowed>");
        }
        s.field("overlay", &self.shared.overlay.handle().id())
            .finish_non_exhaustive()
    }
}

fn read_effective_row<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
    ov: &LocalOverlay<T, K>,
    id: &K,
) -> Option<T> {
    if let Some(entry) = ov.edits.get(id) {
        return entry.clone();
    }
    if ov.cleared {
        return None;
    }
    base.col.get(id).cloned()
}

fn compute_effective_len<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
    ov: &LocalOverlay<T, K>,
) -> usize {
    if ov.cleared {
        return ov.edits.values().filter(|v| v.is_some()).count();
    }
    if ov.edits.is_empty() {
        return base.col.len();
    }
    let mut len = base.col.len();
    for (k, v) in &ov.edits {
        let existed = base.col.contains_key(k);
        match (existed, v.is_some()) {
            (false, true) => len += 1,
            (true, false) => len = len.saturating_sub(1),
            _ => {}
        }
    }
    len
}

fn compute_effective_indexed_len<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
    ov: &LocalOverlay<T, K>,
    filter: &dyn Fn(&T) -> bool,
) -> usize {
    if ov.cleared {
        return ov
            .edits
            .values()
            .filter(|v| v.as_ref().is_some_and(filter))
            .count();
    }
    if ov.edits.is_empty() {
        return base.col.indexed_len();
    }
    let mut len = base.col.indexed_len();
    for (k, v) in &ov.edits {
        let was_indexed = base.col.get(k).is_some_and(filter);
        let now_indexed = v.as_ref().is_some_and(filter);
        match (was_indexed, now_indexed) {
            (false, true) => len += 1,
            (true, false) => len = len.saturating_sub(1),
            _ => {}
        }
    }
    len
}

fn compute_effective_range<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
    ov: &LocalOverlay<T, K>,
    get_id: &dyn Fn(&T) -> K,
    compare: &dyn Fn(&T, &T) -> Ordering,
    filter: &dyn Fn(&T) -> bool,
    offset: usize,
    limit: usize,
) -> Vec<T> {
    if limit == 0 {
        return Vec::new();
    }
    if ov.edits.is_empty() && !ov.cleared {
        return if offset == 0 {
            base.col.top_k(limit)
        } else {
            base.col.range(offset, limit).into_iter().cloned().collect()
        };
    }
    let mut rows: Vec<(K, T)> = Vec::new();
    if !ov.cleared {
        for item in base.col.iter_sorted() {
            let key = get_id(item);
            if !ov.edits.contains_key(&key) {
                rows.push((key, item.clone()));
            }
        }
    }
    for (k, v) in &ov.edits {
        if let Some(item) = v
            && filter(item)
        {
            rows.push((k.clone(), item.clone()));
        }
    }
    rows.sort_unstable_by(|(ka, a), (kb, b)| compare(a, b).then_with(|| ka.cmp(kb)));
    let start = offset.min(rows.len());
    let end = start.saturating_add(limit).min(rows.len());
    rows[start..end]
        .iter()
        .map(|(_, item)| item.clone())
        .collect()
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
        let col = Collection::with_filter(id_box, cmp_box, flt_box);
        let overlay = scope.atom(LocalOverlay::<T, K>::committed(0));
        Self {
            scope: scope.clone(),
            shared: Rc::new(Shared {
                base: RefCell::new(BaseIndex {
                    col,
                    rev: 0,
                    last_rev: 0,
                    in_flight: false,
                    journal: Vec::new(),
                }),
                overlay: Owned::new(scope, overlay),
                feed: ChangeFeed::new(),
                flush_token: alloc_token(scope),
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
    /// by a settlement or a draft commit are delivered when the enclosing batch ends, and not at
    /// all if the settlement fails.
    pub fn subscribe_changes(
        &self,
        listener: impl Fn(&[CollectionChange<T, K>]) + 'static,
    ) -> CleanupFn {
        let token = alloc_token(&self.scope);
        self.shared.feed.subscribe(token, LOCAL, Rc::new(listener))
    }

    /// Reads the overlay visible in the current transaction context over the committed rows.
    fn read<R>(&self, read: impl FnOnce(&BaseIndex<T, K>, &LocalOverlay<T, K>) -> R) -> R {
        self.shared.reconcile(&self.scope);
        self.scope.with(self.shared.overlay.handle(), |ov| {
            read(&self.shared.base.borrow(), ov)
        })
    }

    /// Derives a signal from the same view as [`Self::read`].
    fn derive<R: PartialEq + 'static>(
        &self,
        read: impl Fn(&BaseIndex<T, K>, &LocalOverlay<T, K>) -> R + 'static,
    ) -> Computed<R> {
        let shared = Rc::clone(&self.shared);
        self.scope.computed(move |cx| {
            shared.reconcile(cx.scope());
            cx.with(shared.overlay.handle(), |ov| {
                read(&shared.base.borrow(), ov)
            })
        })
    }

    /// Reads a row, including filtered rows, from the current transaction context.
    pub fn get(&self, id: &K) -> Option<T> {
        self.read(|base, ov| read_effective_row(base, ov, id))
    }

    /// Returns `true` if `id` exists in the current transaction context.
    pub fn contains_key(&self, id: &K) -> bool {
        self.get(id).is_some()
    }

    /// Total number of rows in the current transaction context.
    pub fn len(&self) -> usize {
        self.read(compute_effective_len)
    }

    /// Returns `true` when there are no rows in the current transaction context.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of indexed (filter-passing) rows in the current transaction context.
    pub fn indexed_len(&self) -> usize {
        self.read(|base, ov| compute_effective_indexed_len(base, ov, &*self.filter))
    }

    /// Returns a snapshot of the top `k` sorted rows.
    pub fn get_top_k(&self, k: usize) -> Vec<T> {
        self.get_range(0, k)
    }

    /// Returns a snapshot of a sorted window.
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        self.read(|base, ov| {
            compute_effective_range(
                base,
                ov,
                &*self.get_id,
                &*self.compare,
                &*self.filter,
                offset,
                limit,
            )
        })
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
        self.derive(move |base, ov| {
            compute_effective_range(base, ov, &*get_id, &*compare, &*filter, offset, limit)
        })
    }

    /// Reactive signal tracking one row by key (`Option<T>`).
    pub fn get_signal(&self, id: K) -> Computed<Option<T>> {
        self.derive(move |base, ov| read_effective_row(base, ov, &id))
    }

    /// Reactive signal tracking whether `id` exists.
    pub fn has_signal(&self, id: K) -> Computed<bool> {
        self.derive(move |base, ov| read_effective_row(base, ov, &id).is_some())
    }

    /// Reactive signal tracking total row count.
    pub fn len_signal(&self) -> Computed<usize> {
        self.derive(compute_effective_len)
    }

    /// Reactive signal tracking indexed (filter-passing) row count.
    pub fn indexed_len_signal(&self) -> Computed<usize> {
        let filter = Rc::clone(&self.filter);
        self.derive(move |base, ov| compute_effective_indexed_len(base, ov, &*filter))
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
        self.shared.reconcile(&self.scope);
        if has_active_draft(&self.scope) {
            self.stage(edit);
            return;
        }

        let mut cleared = false;
        let mut edits = BTreeMap::new();
        edit(&mut RowEdit {
            base_lookup: &|id| self.shared.row(id),
            cleared: &mut cleared,
            edits: &mut edits,
            get_id: &*self.get_id,
        });
        let overlay = self.shared.overlay.handle();
        self.shared.commit(&self.scope, cleared, edits, |next| {
            self.scope.set(overlay, next);
        });
    }

    /// Adds an edit to the active draft, which commits only the rows its own edits touched.
    fn stage(&self, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
        let shared = &self.shared;
        let weak = Rc::downgrade(shared);
        set_draft_commit(
            &self.scope,
            shared.overlay.handle().id(),
            Rc::new(move |scope, value, write| {
                let staged = value
                    .downcast_ref::<LocalOverlay<T, K>>()
                    .and_then(|ov| ov.staged.clone());
                let (Some(shared), Some((cleared, edits, _))) = (weak.upgrade(), staged) else {
                    write(Rc::clone(value));
                    return;
                };
                shared.reconcile(scope);
                shared.commit(scope, cleared, edits, |next| write(Rc::new(next)));
            }),
        );
        self.scope.update(shared.overlay.handle(), |ov| {
            let (mut cleared, mut edits) = ov
                .staged
                .as_ref()
                .map_or_default(|(cleared, edits, _)| (*cleared, edits.clone()));
            edit(&mut RowEdit {
                base_lookup: &|id| read_effective_row(&shared.base.borrow(), ov, id),
                cleared: &mut cleared,
                edits: &mut edits,
                get_id: &*self.get_id,
            });
            let mut visible = if cleared {
                BTreeMap::new()
            } else {
                ov.edits.clone()
            };
            visible.extend(edits.iter().map(|(id, row)| (id.clone(), row.clone())));
            OverlayState {
                rev: ov.rev,
                cleared: cleared || ov.cleared,
                edits: visible,
                staged: Some((cleared, edits, KeepAlive(Rc::<Shared<T, K>>::clone(shared)))),
            }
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
        layer.update(self.shared.overlay.handle(), move |ov| {
            let mut next = ov.clone();
            edit(&mut RowEdit {
                base_lookup: &|id| shared.row(id),
                cleared: &mut next.cleared,
                edits: &mut next.edits,
                get_id: &*get_id,
            });
            next
        });
    }
}

#[cfg(feature = "protocol")]
use crate::change_feed::origin_of;
#[cfg(feature = "protocol")]
impl<T, K> zwire_protocol::CollectionBridgeTarget for TransactionalCollection<T, K>
where
    T: zwire_protocol::WireCodec + Clone + PartialEq + 'static,
    K: zwire_protocol::WireCodec + Clone + Ord + 'static,
{
    fn apply_patch(
        &self,
        patch: &zwire_protocol::CollectionPatch,
    ) -> Result<(), zwire_protocol::WireError> {
        self.shared
            .feed
            .with_origin(origin_of(self), || match patch.op {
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
                    self.edit(|e| {
                        e.delete(&id);
                    });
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
        let get_id = Rc::clone(&self.get_id);
        let token = alloc_token(&self.scope);
        self.shared.feed.subscribe(
            token,
            origin_of(self),
            Rc::new(move |changes: &[CollectionChange<T, K>]| {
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
            }),
        )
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
        self.shared.feed.with_origin(origin_of(self), || {
            self.edit(|e| {
                e.clear();
                for item in decoded {
                    e.upsert(item);
                }
            });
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
    use core::mem::DropGuard;
    use core::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard};

    use zwire_collections::Collection;
    use zwire_core::{SyncAtom, SyncCleanupFn, SyncComputed, SyncScope};
    use zwire_tx::{SyncOptimisticLayer, on_settled, settlement_stack};

    use super::{Edits, OverlayState, RowEdit};
    use crate::CollectionChange;
    use crate::change_feed::{LOCAL, Origin, SyncChangeFeed};
    use crate::owned::SyncOwned;

    type SyncIdFn<T, K> = Arc<dyn Fn(&T) -> K + Send + Sync>;
    type SyncCmpFn<T> = Arc<dyn Fn(&T, &T) -> Ordering + Send + Sync>;
    type SyncFltFn<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;
    type SyncBaseCol<T, K> = Collection<
        T,
        K,
        Box<dyn Fn(&T) -> K + Send + Sync>,
        Box<dyn Fn(&T, &T) -> Ordering + Send + Sync>,
        Box<dyn Fn(&T) -> bool + Send + Sync>,
    >;

    struct SyncBaseIndex<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        col: SyncBaseCol<T, K>,
        rev: u64,
    }

    /// Edits made while a settlement is being staged, applied when it publishes.
    struct Staged<T, K: Ord> {
        settlement: u64,
        cleared: bool,
        edits: Edits<T, K>,
        origin: Origin,
    }

    struct Shared<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        base: RwLock<SyncBaseIndex<T, K>>,
        overlay: SyncOwned<SyncAtom<OverlayState<T, K>>>,
        feed: Arc<SyncChangeFeed<CollectionChange<T, K>, Vec<CollectionChange<T, K>>>>,
        staged: Mutex<Vec<Staged<T, K>>>,
        /// Length of `staged`, so that reads outside a settlement skip the lookup.
        staging: AtomicUsize,
    }

    impl<T: Clone + PartialEq + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>
        Shared<T, K>
    {
        fn base(&self) -> RwLockReadGuard<'_, SyncBaseIndex<T, K>> {
            self.base.read().unwrap_or_else(PoisonError::into_inner)
        }

        fn staged(&self) -> MutexGuard<'_, Vec<Staged<T, K>>> {
            self.staged.lock().unwrap_or_else(PoisonError::into_inner)
        }

        fn take_staged(&self, settlement: u64) -> Option<Staged<T, K>> {
            let mut staged = self.staged();
            let at = staged.iter().position(|s| s.settlement == settlement)?;
            self.staging.fetch_sub(1, AtomicOrdering::SeqCst);
            Some(staged.swap_remove(at))
        }

        /// Adds the edits staged by the current thread's settlements to `ov`.
        fn with_staged(
            &self,
            scope: &SyncScope,
            ov: &OverlayState<T, K>,
        ) -> Option<OverlayState<T, K>> {
            if self.staging.load(AtomicOrdering::SeqCst) == 0 {
                return None;
            }
            let settlements = settlement_stack(scope);
            let mut view: Option<OverlayState<T, K>> = None;
            for settlement in settlements {
                let own = self
                    .staged()
                    .iter()
                    .find(|s| s.settlement == settlement)
                    .map(|s| (s.cleared, s.edits.clone()));
                if let Some((cleared, edits)) = own {
                    let view = view.get_or_insert_with(|| ov.clone());
                    if cleared {
                        view.cleared = true;
                        view.edits.clear();
                    }
                    view.edits.extend(edits);
                }
            }
            view
        }

        /// Commits `edits` to the rows, then to the overlay atom, and delivers the changes.
        fn commit(&self, scope: &SyncScope, origin: Origin, cleared: bool, edits: Edits<T, K>) {
            // Rows that leave the index are dropped after the lock is released.
            let mut removed = Vec::new();
            let rev = {
                let mut base = self.base.write().unwrap_or_else(PoisonError::into_inner);
                let track = self.feed.is_active();
                let mut changes = Vec::new();
                if cleared && !base.col.is_empty() {
                    removed.extend(base.col.take_all());
                    if track {
                        changes.push(CollectionChange::Clear);
                    }
                }
                for (id, row) in edits {
                    if let Some(row) = row {
                        if track && base.col.get(&id) != Some(&row) {
                            changes.push(CollectionChange::Upsert(row.clone()));
                        }
                        removed.extend(base.col.replace(row));
                    } else if let Some(row) = base.col.delete(&id) {
                        removed.push(row);
                        if track {
                            changes.push(CollectionChange::Delete(id));
                        }
                    }
                }
                if !changes.is_empty() {
                    self.feed.push(origin, changes);
                }
                base.rev += 1;
                base.rev
            };
            drop(removed);
            self.feed.deliver_after(
                || scope.set(self.overlay.handle(), OverlayState::committed(rev)),
                |changes| changes,
            );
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
            if let Ok(base) = self.shared.base.try_read() {
                s.field("base_len", &base.col.len())
                    .field("base_rev", &base.rev);
            } else {
                s.field("state", &"<locked>");
            }
            s.field("overlay", &self.shared.overlay.handle().id())
                .finish_non_exhaustive()
        }
    }

    fn read_row<T: Clone + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>(
        base: &SyncBaseIndex<T, K>,
        ov: &OverlayState<T, K>,
        id: &K,
    ) -> Option<T> {
        if let Some(entry) = ov.edits.get(id) {
            return entry.clone();
        }
        if ov.cleared {
            return None;
        }
        base.col.get(id).cloned()
    }

    fn effective_len<T: Clone + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>(
        base: &SyncBaseIndex<T, K>,
        ov: &OverlayState<T, K>,
    ) -> usize {
        if ov.cleared {
            return ov.edits.values().filter(|v| v.is_some()).count();
        }
        if ov.edits.is_empty() {
            return base.col.len();
        }
        let mut len = base.col.len();
        for (k, v) in &ov.edits {
            let existed = base.col.contains_key(k);
            match (existed, v.is_some()) {
                (false, true) => len += 1,
                (true, false) => len = len.saturating_sub(1),
                _ => {}
            }
        }
        len
    }

    fn effective_indexed_len<
        T: Clone + Send + Sync + 'static,
        K: Clone + Ord + Send + Sync + 'static,
    >(
        base: &SyncBaseIndex<T, K>,
        ov: &OverlayState<T, K>,
        filter: &dyn Fn(&T) -> bool,
    ) -> usize {
        if ov.cleared {
            return ov
                .edits
                .values()
                .filter(|v| v.as_ref().is_some_and(filter))
                .count();
        }
        if ov.edits.is_empty() {
            return base.col.indexed_len();
        }
        let mut len = base.col.indexed_len();
        for (k, v) in &ov.edits {
            let was_indexed = base.col.get(k).is_some_and(filter);
            let now_indexed = v.as_ref().is_some_and(filter);
            match (was_indexed, now_indexed) {
                (false, true) => len += 1,
                (true, false) => len = len.saturating_sub(1),
                _ => {}
            }
        }
        len
    }

    fn effective_range<T: Clone + Send + Sync + 'static, K: Clone + Ord + Send + Sync + 'static>(
        base: &SyncBaseIndex<T, K>,
        ov: &OverlayState<T, K>,
        get_id: &dyn Fn(&T) -> K,
        compare: &dyn Fn(&T, &T) -> Ordering,
        filter: &dyn Fn(&T) -> bool,
        offset: usize,
        limit: usize,
    ) -> Vec<T> {
        if limit == 0 {
            return Vec::new();
        }
        if ov.edits.is_empty() && !ov.cleared {
            return if offset == 0 {
                base.col.top_k(limit)
            } else {
                base.col.range(offset, limit).into_iter().cloned().collect()
            };
        }
        let mut rows: Vec<(K, T)> = Vec::new();
        if !ov.cleared {
            for item in base.col.iter_sorted() {
                let key = get_id(item);
                if !ov.edits.contains_key(&key) {
                    rows.push((key, item.clone()));
                }
            }
        }
        for (k, v) in &ov.edits {
            if let Some(item) = v
                && filter(item)
            {
                rows.push((k.clone(), item.clone()));
            }
        }
        rows.sort_unstable_by(|(ka, a), (kb, b)| compare(a, b).then_with(|| ka.cmp(kb)));
        let start = offset.min(rows.len());
        let end = start.saturating_add(limit).min(rows.len());
        rows[start..end]
            .iter()
            .map(|(_, item)| item.clone())
            .collect()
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
            let col = Collection::with_filter(id_box, cmp_box, flt_box);
            let overlay = scope.atom(OverlayState::<T, K>::committed(0));
            Self {
                scope: scope.clone(),
                shared: Arc::new(Shared {
                    base: RwLock::new(SyncBaseIndex { col, rev: 0 }),
                    overlay: SyncOwned::new(scope, overlay),
                    feed: SyncChangeFeed::new(),
                    staged: Mutex::new(Vec::new()),
                    staging: AtomicUsize::new(0),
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
        /// that is already delivering passes it on. A panicking listener does not stop the
        /// others. Edits staged in a settlement are delivered only if it publishes.
        pub fn subscribe_changes(
            &self,
            listener: impl Fn(&[CollectionChange<T, K>]) + Send + Sync + 'static,
        ) -> SyncCleanupFn {
            let token = self.scope.extension_token();
            self.shared.feed.subscribe(token, LOCAL, Arc::new(listener))
        }

        /// Reads the visible overlay over the committed rows. Inside a settlement this includes
        /// the edits the current thread has staged.
        fn read<R>(&self, read: impl FnOnce(&SyncBaseIndex<T, K>, &OverlayState<T, K>) -> R) -> R {
            self.scope.with(self.shared.overlay.handle(), |ov| {
                let staged = self.shared.with_staged(&self.scope, ov);
                read(&self.shared.base(), staged.as_ref().unwrap_or(ov))
            })
        }

        /// Derives a signal from the published view.
        fn derive<R: PartialEq + Send + Sync + 'static>(
            &self,
            read: impl Fn(&SyncBaseIndex<T, K>, &OverlayState<T, K>) -> R + Send + Sync + 'static,
        ) -> SyncComputed<R> {
            let shared = Arc::clone(&self.shared);
            self.scope
                .computed(move |cx| cx.with(shared.overlay.handle(), |ov| read(&shared.base(), ov)))
        }

        /// Reads a row from the current effective view.
        pub fn get(&self, id: &K) -> Option<T> {
            self.read(|base, ov| read_row(base, ov, id))
        }

        /// Returns `true` if `id` exists in the current effective view.
        pub fn contains_key(&self, id: &K) -> bool {
            self.get(id).is_some()
        }

        /// Total number of rows in the current effective view.
        pub fn len(&self) -> usize {
            self.read(effective_len)
        }

        /// Returns `true` if there are no rows in the current effective view.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Number of indexed (filter-passing) rows in the current effective view.
        pub fn indexed_len(&self) -> usize {
            self.read(|base, ov| effective_indexed_len(base, ov, &*self.filter))
        }

        /// Returns a snapshot of the top `k` sorted rows.
        pub fn get_top_k(&self, k: usize) -> Vec<T> {
            self.get_range(0, k)
        }

        /// Returns a snapshot of a sorted window.
        pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
            self.read(|base, ov| {
                effective_range(
                    base,
                    ov,
                    &*self.get_id,
                    &*self.compare,
                    &*self.filter,
                    offset,
                    limit,
                )
            })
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
            self.derive(move |base, ov| {
                effective_range(base, ov, &*get_id, &*compare, &*filter, offset, limit)
            })
        }

        /// Reactive signal tracking one row by key.
        pub fn get_signal(&self, id: K) -> SyncComputed<Option<T>> {
            self.derive(move |base, ov| read_row(base, ov, &id))
        }

        /// Reactive signal tracking whether `id` exists.
        pub fn has_signal(&self, id: K) -> SyncComputed<bool> {
            self.derive(move |base, ov| read_row(base, ov, &id).is_some())
        }

        /// Reactive signal tracking total row count.
        pub fn len_signal(&self) -> SyncComputed<usize> {
            self.derive(effective_len)
        }

        /// Reactive signal tracking indexed (filter-passing) row count.
        pub fn indexed_len_signal(&self) -> SyncComputed<usize> {
            let filter = Arc::clone(&self.filter);
            self.derive(move |base, ov| effective_indexed_len(base, ov, &*filter))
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
        /// at all.
        pub fn edit(&self, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
            self.edit_from(LOCAL, edit);
        }

        fn edit_from(&self, origin: Origin, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
            let shared = &self.shared;
            let settlement = settlement_stack(&self.scope).last().copied();
            let mut cleared = false;
            let mut edits = BTreeMap::new();
            let earlier = settlement.and_then(|token| {
                let staged = shared.staged();
                let own = staged.iter().find(|s| s.settlement == token)?;
                Some((own.cleared, own.edits.clone()))
            });
            let first = earlier.is_none();
            if let Some(earlier) = earlier {
                (cleared, edits) = earlier;
            }
            edit(&mut RowEdit {
                base_lookup: &|id| shared.base().col.get(id).cloned(),
                cleared: &mut cleared,
                edits: &mut edits,
                get_id: &*self.get_id,
            });
            let Some(settlement) = settlement else {
                shared.commit(&self.scope, origin, cleared, edits);
                return;
            };
            let replaced = if first {
                None
            } else {
                shared.take_staged(settlement)
            };
            shared.staged().push(Staged {
                settlement,
                cleared,
                edits,
                origin,
            });
            shared.staging.fetch_add(1, AtomicOrdering::SeqCst);
            drop(replaced);
            if first {
                let pending = DropGuard::new(Arc::clone(shared), move |shared| {
                    drop(shared.take_staged(settlement));
                });
                let weak = self.scope.downgrade();
                on_settled(&self.scope, move || {
                    let staged = pending.take_staged(settlement);
                    if let (Some(scope), Some(staged)) = (weak.upgrade(), staged) {
                        pending.commit(&scope, staged.origin, staged.cleared, staged.edits);
                    }
                });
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
            layer.update(self.shared.overlay.handle(), move |ov| {
                let mut next = ov.clone();
                edit(&mut RowEdit {
                    base_lookup: &|id| shared.base().col.get(id).cloned(),
                    cleared: &mut next.cleared,
                    edits: &mut next.edits,
                    get_id: &*get_id,
                });
                next
            });
        }
    }

    #[cfg(feature = "protocol")]
    use crate::change_feed::origin_of;
    #[cfg(feature = "protocol")]
    impl<T, K> zwire_protocol::SyncCollectionBridgeTarget for SyncTransactionalCollection<T, K>
    where
        T: zwire_protocol::WireCodec + Clone + PartialEq + Send + Sync + 'static,
        K: zwire_protocol::WireCodec + Clone + Ord + Send + Sync + 'static,
    {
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
                    self.edit_from(origin_of(self), |e| e.upsert(item));
                    Ok(())
                }
                zwire_protocol::CollectionPatchOp::Delete => {
                    let wire = patch
                        .id
                        .as_ref()
                        .ok_or(zwire_protocol::WireError::MissingField("id"))?;
                    let id = K::from_wire(wire)?;
                    self.edit_from(origin_of(self), |e| {
                        e.delete(&id);
                    });
                    Ok(())
                }
                zwire_protocol::CollectionPatchOp::Clear => {
                    self.edit_from(origin_of(self), |e| {
                        e.clear();
                    });
                    Ok(())
                }
            }
        }

        fn subscribe_changes(
            &self,
            listener: Arc<dyn Fn(&[zwire_protocol::CollectionWireDelta]) + Send + Sync>,
        ) -> SyncCleanupFn {
            let get_id = Arc::clone(&self.get_id);
            let token = self.scope.extension_token();
            self.shared.feed.subscribe(
                token,
                origin_of(self),
                Arc::new(move |changes: &[CollectionChange<T, K>]| {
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
                }),
            )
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
            self.edit_from(origin_of(self), |e| {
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
