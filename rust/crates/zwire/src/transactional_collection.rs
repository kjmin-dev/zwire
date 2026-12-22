use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::RefCell;
use core::cmp::Ordering;
use core::fmt;

use zwire_collections::Collection;
use zwire_core::internal::{alloc_token, get_committed_val, has_active_draft};
use zwire_core::{Atom, CleanupFn, Computed, Scope};
use zwire_tx::OptimisticLayer;

use crate::CollectionChange;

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

#[derive(Clone, PartialEq)]
struct OverlayState<T, K: Ord> {
    rev: u64,
    cleared: bool,
    edits: BTreeMap<K, Option<T>>,
}

impl<T, K: Ord> Default for OverlayState<T, K> {
    fn default() -> Self {
        Self {
            rev: 0,
            cleared: false,
            edits: BTreeMap::new(),
        }
    }
}

struct BaseIndex<T: 'static, K: Ord + 'static> {
    col: BaseCol<T, K>,
    rev: u64,
}

/// A detached edit of a keyed collection. Updating an item's key replaces any displaced row.
pub struct RowEdit<'a, T, K: Ord> {
    base_lookup: &'a dyn Fn(&K) -> Option<T>,
    cleared: &'a mut bool,
    edits: &'a mut BTreeMap<K, Option<T>>,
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

type TxChangeListener<T, K> = (u64, Rc<dyn Fn(&[CollectionChange<T, K>])>);

/// Incremental-overlay transactional collection supporting draft isolation, replayable
/// optimistic edits, and `O(log N)` committed updates with `O(1)` Top-K fast paths.
///
/// Committed edits update an internal 2-level sorted block index in `O(log N)` without cloning
/// the full row map, while active optimistic layers and STM drafts store only touched-key deltas.
pub struct TransactionalCollection<T: 'static, K: Ord + 'static> {
    scope: Scope,
    base: Rc<RefCell<BaseIndex<T, K>>>,
    overlay: Atom<OverlayState<T, K>>,
    get_id: DynIdFn<T, K>,
    compare: DynCmpFn<T>,
    filter: DynFltFn<T>,
    change_listeners: Rc<RefCell<Vec<TxChangeListener<T, K>>>>,
}

impl<T: 'static, K: Ord + 'static> Clone for TransactionalCollection<T, K> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            base: Rc::clone(&self.base),
            overlay: self.overlay,
            get_id: Rc::clone(&self.get_id),
            compare: Rc::clone(&self.compare),
            filter: Rc::clone(&self.filter),
            change_listeners: Rc::clone(&self.change_listeners),
        }
    }
}

impl<T, K: Clone + Ord> fmt::Debug for TransactionalCollection<T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("TransactionalCollection");
        if let Ok(base) = self.base.try_borrow() {
            s.field("base_len", &base.col.len())
                .field("base_rev", &base.rev);
        } else {
            s.field("state", &"<borrowed>");
        }
        s.field("overlay", &self.overlay.id())
            .finish_non_exhaustive()
    }
}

fn fold_overlay_into_base<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &mut BaseIndex<T, K>,
    ov: &OverlayState<T, K>,
) {
    if ov.rev <= base.rev {
        return;
    }
    if ov.cleared {
        base.col.clear();
    }
    for (k, v) in &ov.edits {
        match v {
            Some(item) => base.col.upsert(item.clone()),
            None => {
                drop(base.col.delete(k));
            }
        }
    }
    base.rev = ov.rev;
}

fn sync_base_from_committed<T: Clone + PartialEq + 'static, K: Clone + Ord + 'static>(
    scope: &Scope,
    overlay: Atom<OverlayState<T, K>>,
    base: &RefCell<BaseIndex<T, K>>,
) {
    if let Ok(committed) = get_committed_val(scope, overlay.id())
        && let Some(ov) = committed.downcast_ref::<OverlayState<T, K>>()
        && (!ov.edits.is_empty() || ov.cleared)
    {
        let mut b = base.borrow_mut();
        fold_overlay_into_base(&mut b, ov);
    }
}

fn read_effective_row<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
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

fn compute_effective_len<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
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

fn compute_effective_indexed_len<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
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

fn compute_effective_range<T: Clone + 'static, K: Clone + Ord + 'static>(
    base: &BaseIndex<T, K>,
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
        let overlay = scope.atom(OverlayState::<T, K>::default());
        Self {
            scope: scope.clone(),
            base: Rc::new(RefCell::new(BaseIndex { col, rev: 0 })),
            overlay,
            get_id,
            compare,
            filter,
            change_listeners: Rc::new(RefCell::new(Vec::new())),
        }
    }

    /// Subscribes to committed base changes (excluding optimistic overlays and uncommitted drafts).
    pub fn subscribe_changes(
        &self,
        listener: impl Fn(&[CollectionChange<T, K>]) + 'static,
    ) -> CleanupFn {
        let token = alloc_token(&self.scope);
        self.change_listeners
            .borrow_mut()
            .push((token, Rc::new(listener)));
        let listeners = Rc::downgrade(&self.change_listeners);
        Box::new(move || {
            if let Some(list) = listeners.upgrade() {
                list.borrow_mut().retain(|(id, _)| *id != token);
            }
        })
    }

    fn emit_changes(&self, changes: &[CollectionChange<T, K>]) {
        if changes.is_empty() {
            return;
        }
        let snapshot: Vec<_> = {
            let list = self.change_listeners.borrow();
            if list.is_empty() {
                return;
            }
            list.iter().map(|(_, cb)| Rc::clone(cb)).collect()
        };
        for cb in snapshot {
            cb(changes);
        }
    }

    /// Reads a row, including filtered rows, from the current transaction context.
    pub fn get(&self, id: &K) -> Option<T> {
        sync_base_from_committed(&self.scope, self.overlay, &self.base);
        self.scope.with(self.overlay, |ov| {
            read_effective_row(&self.base.borrow(), ov, id)
        })
    }

    /// Returns `true` if `id` exists in the current transaction context.
    pub fn contains_key(&self, id: &K) -> bool {
        self.get(id).is_some()
    }

    /// Total number of rows in the current transaction context.
    pub fn len(&self) -> usize {
        sync_base_from_committed(&self.scope, self.overlay, &self.base);
        self.scope.with(self.overlay, |ov| {
            compute_effective_len(&self.base.borrow(), ov)
        })
    }

    /// Returns `true` when there are no rows in the current transaction context.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of indexed (filter-passing) rows in the current transaction context.
    pub fn indexed_len(&self) -> usize {
        sync_base_from_committed(&self.scope, self.overlay, &self.base);
        self.scope.with(self.overlay, |ov| {
            compute_effective_indexed_len(&self.base.borrow(), ov, &*self.filter)
        })
    }

    /// Returns a snapshot of the top `k` sorted rows.
    pub fn get_top_k(&self, k: usize) -> Vec<T> {
        self.get_range(0, k)
    }

    /// Returns a snapshot of a sorted window.
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        sync_base_from_committed(&self.scope, self.overlay, &self.base);
        self.scope.with(self.overlay, |ov| {
            compute_effective_range(
                &self.base.borrow(),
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
        let base = Rc::clone(&self.base);
        let overlay = self.overlay;
        let get_id = Rc::clone(&self.get_id);
        let compare = Rc::clone(&self.compare);
        let filter = Rc::clone(&self.filter);
        let weak = self.scope.downgrade();
        self.scope.computed(move |cx| {
            if let Some(sc) = weak.upgrade() {
                sync_base_from_committed(&sc, overlay, &base);
            }
            cx.with(overlay, |ov| {
                compute_effective_range(
                    &base.borrow(),
                    ov,
                    &*get_id,
                    &*compare,
                    &*filter,
                    offset,
                    limit,
                )
            })
        })
    }

    /// Reactive signal tracking one row by key (`Option<T>`).
    pub fn get_signal(&self, id: K) -> Computed<Option<T>> {
        let base = Rc::clone(&self.base);
        let overlay = self.overlay;
        let weak = self.scope.downgrade();
        self.scope.computed(move |cx| {
            if let Some(sc) = weak.upgrade() {
                sync_base_from_committed(&sc, overlay, &base);
            }
            cx.with(overlay, |ov| read_effective_row(&base.borrow(), ov, &id))
        })
    }

    /// Reactive signal tracking whether `id` exists.
    pub fn has_signal(&self, id: K) -> Computed<bool> {
        let base = Rc::clone(&self.base);
        let overlay = self.overlay;
        let weak = self.scope.downgrade();
        self.scope.computed(move |cx| {
            if let Some(sc) = weak.upgrade() {
                sync_base_from_committed(&sc, overlay, &base);
            }
            cx.with(overlay, |ov| {
                read_effective_row(&base.borrow(), ov, &id).is_some()
            })
        })
    }

    /// Reactive signal tracking total row count.
    pub fn len_signal(&self) -> Computed<usize> {
        let base = Rc::clone(&self.base);
        let overlay = self.overlay;
        let weak = self.scope.downgrade();
        self.scope.computed(move |cx| {
            if let Some(sc) = weak.upgrade() {
                sync_base_from_committed(&sc, overlay, &base);
            }
            cx.with(overlay, |ov| compute_effective_len(&base.borrow(), ov))
        })
    }

    /// Reactive signal tracking indexed (filter-passing) row count.
    pub fn indexed_len_signal(&self) -> Computed<usize> {
        let base = Rc::clone(&self.base);
        let overlay = self.overlay;
        let filter = Rc::clone(&self.filter);
        let weak = self.scope.downgrade();
        self.scope.computed(move |cx| {
            if let Some(sc) = weak.upgrade() {
                sync_base_from_committed(&sc, overlay, &base);
            }
            cx.with(overlay, |ov| {
                compute_effective_indexed_len(&base.borrow(), ov, &*filter)
            })
        })
    }

    /// Derives a reactive aggregate value over all indexed rows.
    pub fn aggregate_signal<R>(&self, reducer: impl Fn(&[T]) -> R + 'static) -> Computed<R>
    where
        R: PartialEq + 'static,
    {
        let rows = self.range_signal(0, usize::MAX);
        self.scope
            .computed(move |cx| cx.with(rows, |slice| reducer(slice)))
    }

    /// Groups all indexed rows by `key_of` in collection sort order.
    pub fn group_by_signal<G>(
        &self,
        key_of: impl Fn(&T) -> G + 'static,
    ) -> Computed<BTreeMap<G, Vec<T>>>
    where
        G: Ord + 'static,
    {
        let rows = self.range_signal(0, usize::MAX);
        self.scope.computed(move |cx| {
            cx.with(rows, |slice| {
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
        sync_base_from_committed(&self.scope, self.overlay, &self.base);
        if has_active_draft(&self.scope) {
            let base = Rc::clone(&self.base);
            let get_id = Rc::clone(&self.get_id);
            self.scope.update(self.overlay, |ov| {
                let mut next = ov.clone();
                next.rev = next.rev.saturating_add(1);
                let base_ref = base.borrow();
                let lookup = |k: &K| base_ref.col.get(k).cloned();
                let mut row_edit = RowEdit {
                    base_lookup: &lookup,
                    cleared: &mut next.cleared,
                    edits: &mut next.edits,
                    get_id: &*get_id,
                };
                edit(&mut row_edit);
                next
            });
            return;
        }

        let mut cleared = false;
        let mut edits = BTreeMap::new();
        {
            let base_ref = self.base.borrow();
            let lookup = |k: &K| base_ref.col.get(k).cloned();
            let mut row_edit = RowEdit {
                base_lookup: &lookup,
                cleared: &mut cleared,
                edits: &mut edits,
                get_id: &*self.get_id,
            };
            edit(&mut row_edit);
        }

        let mut changes = Vec::new();
        let track = !self.change_listeners.borrow().is_empty();
        let next_rev = {
            let mut base_mut = self.base.borrow_mut();
            let was_non_empty = !base_mut.col.is_empty();
            if cleared && was_non_empty {
                base_mut.col.clear();
                if track {
                    changes.push(CollectionChange::Clear);
                }
            }
            for (k, v) in edits {
                match v {
                    Some(item) => {
                        let changed = !track || base_mut.col.get(&k) != Some(&item);
                        base_mut.col.upsert(item.clone());
                        if track && changed {
                            changes.push(CollectionChange::Upsert(item));
                        }
                    }
                    None => {
                        if base_mut.col.delete(&k).is_some() && track {
                            changes.push(CollectionChange::Delete(k));
                        }
                    }
                }
            }
            base_mut.rev = base_mut.rev.saturating_add(1);
            base_mut.rev
        };

        self.scope.set(
            self.overlay,
            OverlayState {
                rev: next_rev,
                cleared: false,
                edits: BTreeMap::new(),
            },
        );
        self.emit_changes(&changes);
    }

    /// Records a replayable row mutation on an existing optimistic layer.
    pub fn optimistic(
        &self,
        layer: &mut OptimisticLayer,
        edit: impl Fn(&mut RowEdit<'_, T, K>) + 'static,
    ) {
        let base = Rc::clone(&self.base);
        let get_id = Rc::clone(&self.get_id);
        let weak = self.scope.downgrade();
        let overlay = self.overlay;
        layer.update(self.overlay, move |ov| {
            if let Some(sc) = weak.upgrade() {
                sync_base_from_committed(&sc, overlay, &base);
            }
            let mut next = ov.clone();
            next.rev = next.rev.saturating_add(1);
            let base_ref = base.borrow();
            let lookup = |k: &K| base_ref.col.get(k).cloned();
            let mut row_edit = RowEdit {
                base_lookup: &lookup,
                cleared: &mut next.cleared,
                edits: &mut next.edits,
                get_id: &*get_id,
            };
            edit(&mut row_edit);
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
                self.edit(|e| {
                    e.delete(&id);
                });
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
        Self::subscribe_changes(self, move |changes| {
            let wire_deltas: Vec<zwire_protocol::CollectionWireDelta> = changes
                .iter()
                .map(|c| match c {
                    CollectionChange::Upsert(item) => zwire_protocol::CollectionWireDelta::Upsert {
                        id: get_id(item).to_wire(),
                        item: item.to_wire(),
                    },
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
    use std::sync::{PoisonError, RwLock};

    use zwire_collections::Collection;
    use zwire_core::{SyncAtom, SyncCleanupFn, SyncComputed, SyncScope};
    use zwire_tx::SyncOptimisticLayer;

    use super::{OverlayState, RowEdit};
    use crate::CollectionChange;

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
    type SyncTxChangeListener<T, K> = (u64, Arc<dyn Fn(&[CollectionChange<T, K>]) + Send + Sync>);

    struct SyncBaseIndex<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        col: SyncBaseCol<T, K>,
        rev: u64,
    }

    /// Thread-safe incremental-overlay transactional collection for [`SyncScope`] and
    /// [`SyncOptimisticLayer`].
    pub struct SyncTransactionalCollection<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> {
        scope: SyncScope,
        base: Arc<RwLock<SyncBaseIndex<T, K>>>,
        overlay: SyncAtom<OverlayState<T, K>>,
        get_id: SyncIdFn<T, K>,
        compare: SyncCmpFn<T>,
        filter: SyncFltFn<T>,
        change_listeners: Arc<RwLock<Vec<SyncTxChangeListener<T, K>>>>,
    }

    impl<T: Send + Sync + 'static, K: Ord + Send + Sync + 'static> Clone
        for SyncTransactionalCollection<T, K>
    {
        fn clone(&self) -> Self {
            Self {
                scope: self.scope.clone(),
                base: Arc::clone(&self.base),
                overlay: self.overlay,
                get_id: Arc::clone(&self.get_id),
                compare: Arc::clone(&self.compare),
                filter: Arc::clone(&self.filter),
                change_listeners: Arc::clone(&self.change_listeners),
            }
        }
    }

    impl<T: Send + Sync, K: Clone + Ord + Send + Sync> fmt::Debug
        for SyncTransactionalCollection<T, K>
    {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let mut s = f.debug_struct("SyncTransactionalCollection");
            if let Ok(base) = self.base.try_read() {
                s.field("base_len", &base.col.len())
                    .field("base_rev", &base.rev);
            } else {
                s.field("state", &"<locked>");
            }
            s.field("overlay", &self.overlay.id())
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
            let overlay = scope.atom(OverlayState::<T, K>::default());
            Self {
                scope: scope.clone(),
                base: Arc::new(RwLock::new(SyncBaseIndex { col, rev: 0 })),
                overlay,
                get_id,
                compare,
                filter,
                change_listeners: Arc::new(RwLock::new(Vec::new())),
            }
        }

        /// Subscribes to committed base changes (invoked outside all internal locks).
        pub fn subscribe_changes(
            &self,
            listener: impl Fn(&[CollectionChange<T, K>]) + Send + Sync + 'static,
        ) -> SyncCleanupFn {
            let token = self.scope.extension_token();
            self.change_listeners
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .push((token, Arc::new(listener)));
            let weak = Arc::downgrade(&self.change_listeners);
            Box::new(move || {
                if let Some(list) = weak.upgrade() {
                    list.write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .retain(|(id, _)| *id != token);
                }
            })
        }

        fn emit_changes(&self, changes: &[CollectionChange<T, K>]) {
            if changes.is_empty() {
                return;
            }
            let snapshot: Vec<_> = {
                let list = self
                    .change_listeners
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                if list.is_empty() {
                    return;
                }
                list.iter().map(|(_, cb)| Arc::clone(cb)).collect()
            };
            for cb in snapshot {
                cb(changes);
            }
        }

        /// Reads a row from the current effective view.
        pub fn get(&self, id: &K) -> Option<T> {
            self.scope.with(self.overlay, |ov| {
                let base = self.base.read().unwrap_or_else(PoisonError::into_inner);
                read_row(&base, ov, id)
            })
        }

        /// Returns `true` if `id` exists in the current effective view.
        pub fn contains_key(&self, id: &K) -> bool {
            self.get(id).is_some()
        }

        /// Total number of rows in the current effective view.
        pub fn len(&self) -> usize {
            self.scope.with(self.overlay, |ov| {
                let base = self.base.read().unwrap_or_else(PoisonError::into_inner);
                effective_len(&base, ov)
            })
        }

        /// Returns `true` if there are no rows in the current effective view.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Number of indexed (filter-passing) rows in the current effective view.
        pub fn indexed_len(&self) -> usize {
            self.scope.with(self.overlay, |ov| {
                let base = self.base.read().unwrap_or_else(PoisonError::into_inner);
                effective_indexed_len(&base, ov, &*self.filter)
            })
        }

        /// Returns a snapshot of the top `k` sorted rows.
        pub fn get_top_k(&self, k: usize) -> Vec<T> {
            self.get_range(0, k)
        }

        /// Returns a snapshot of a sorted window.
        pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
            self.scope.with(self.overlay, |ov| {
                let base = self.base.read().unwrap_or_else(PoisonError::into_inner);
                effective_range(
                    &base,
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
            let base = Arc::clone(&self.base);
            let overlay = self.overlay;
            let get_id = Arc::clone(&self.get_id);
            let compare = Arc::clone(&self.compare);
            let filter = Arc::clone(&self.filter);
            self.scope.computed(move |cx| {
                cx.with(overlay, |ov| {
                    let b = base.read().unwrap_or_else(PoisonError::into_inner);
                    effective_range(&b, ov, &*get_id, &*compare, &*filter, offset, limit)
                })
            })
        }

        /// Reactive signal tracking one row by key.
        pub fn get_signal(&self, id: K) -> SyncComputed<Option<T>> {
            let base = Arc::clone(&self.base);
            let overlay = self.overlay;
            self.scope.computed(move |cx| {
                cx.with(overlay, |ov| {
                    let b = base.read().unwrap_or_else(PoisonError::into_inner);
                    read_row(&b, ov, &id)
                })
            })
        }

        /// Reactive signal tracking whether `id` exists.
        pub fn has_signal(&self, id: K) -> SyncComputed<bool> {
            let base = Arc::clone(&self.base);
            let overlay = self.overlay;
            self.scope.computed(move |cx| {
                cx.with(overlay, |ov| {
                    let b = base.read().unwrap_or_else(PoisonError::into_inner);
                    read_row(&b, ov, &id).is_some()
                })
            })
        }

        /// Reactive signal tracking total row count.
        pub fn len_signal(&self) -> SyncComputed<usize> {
            let base = Arc::clone(&self.base);
            let overlay = self.overlay;
            self.scope.computed(move |cx| {
                cx.with(overlay, |ov| {
                    let b = base.read().unwrap_or_else(PoisonError::into_inner);
                    effective_len(&b, ov)
                })
            })
        }

        /// Reactive signal tracking indexed (filter-passing) row count.
        pub fn indexed_len_signal(&self) -> SyncComputed<usize> {
            let base = Arc::clone(&self.base);
            let overlay = self.overlay;
            let filter = Arc::clone(&self.filter);
            self.scope.computed(move |cx| {
                cx.with(overlay, |ov| {
                    let b = base.read().unwrap_or_else(PoisonError::into_inner);
                    effective_indexed_len(&b, ov, &*filter)
                })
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
            let rows = self.range_signal(0, usize::MAX);
            self.scope
                .computed(move |cx| cx.with(rows, |slice| reducer(slice)))
        }

        /// Groups all indexed rows by `key_of` in collection sort order.
        pub fn group_by_signal<G>(
            &self,
            key_of: impl Fn(&T) -> G + Send + Sync + 'static,
        ) -> SyncComputed<BTreeMap<G, Vec<T>>>
        where
            G: Ord + Send + Sync + 'static,
        {
            let rows = self.range_signal(0, usize::MAX);
            self.scope.computed(move |cx| {
                cx.with(rows, |slice| {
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
        pub fn edit(&self, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
            let mut cleared = false;
            let mut edits = BTreeMap::new();
            let lookup = |k: &K| {
                self.base
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .col
                    .get(k)
                    .cloned()
            };
            {
                let mut row_edit = RowEdit {
                    base_lookup: &lookup,
                    cleared: &mut cleared,
                    edits: &mut edits,
                    get_id: &*self.get_id,
                };
                edit(&mut row_edit);
            }

            let track = !self
                .change_listeners
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty();
            let mut changes = Vec::new();
            let next_rev = {
                let mut base_mut = self.base.write().unwrap_or_else(PoisonError::into_inner);
                let was_non_empty = !base_mut.col.is_empty();
                if cleared && was_non_empty {
                    base_mut.col.clear();
                    if track {
                        changes.push(CollectionChange::Clear);
                    }
                }
                for (k, v) in edits {
                    match v {
                        Some(item) => {
                            let changed = !track || base_mut.col.get(&k) != Some(&item);
                            base_mut.col.upsert(item.clone());
                            if track && changed {
                                changes.push(CollectionChange::Upsert(item));
                            }
                        }
                        None => {
                            if base_mut.col.delete(&k).is_some() && track {
                                changes.push(CollectionChange::Delete(k));
                            }
                        }
                    }
                }
                base_mut.rev = base_mut.rev.saturating_add(1);
                base_mut.rev
            };

            self.scope.set(
                self.overlay,
                OverlayState {
                    rev: next_rev,
                    cleared: false,
                    edits: BTreeMap::new(),
                },
            );
            self.emit_changes(&changes);
        }

        /// Records a replayable row mutation on an existing [`SyncOptimisticLayer`].
        pub fn optimistic(
            &self,
            layer: &mut SyncOptimisticLayer,
            edit: impl Fn(&mut RowEdit<'_, T, K>) + Send + Sync + 'static,
        ) {
            let base = Arc::clone(&self.base);
            let get_id = Arc::clone(&self.get_id);
            layer.update(self.overlay, move |ov| {
                let mut next = ov.clone();
                next.rev = next.rev.saturating_add(1);
                let lookup = |k: &K| {
                    base.read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .col
                        .get(k)
                        .cloned()
                };
                let mut row_edit = RowEdit {
                    base_lookup: &lookup,
                    cleared: &mut next.cleared,
                    edits: &mut next.edits,
                    get_id: &*get_id,
                };
                edit(&mut row_edit);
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
                    self.edit(|e| {
                        e.delete(&id);
                    });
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
            Self::subscribe_changes(self, move |changes| {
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
