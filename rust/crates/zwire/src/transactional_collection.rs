use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::RefCell;
use core::cmp::Ordering;
use core::fmt;

use zwire_core::internal::alloc_token;
use zwire_core::{Atom, CleanupFn, Computed, Scope};
use zwire_tx::OptimisticLayer;

use crate::CollectionChange;

/// A detached edit of a keyed collection. Updating an item's key replaces any displaced row.
pub struct RowEdit<'a, T, K> {
    rows: &'a mut BTreeMap<K, T>,
    get_id: &'a dyn Fn(&T) -> K,
}

impl<T, K> fmt::Debug for RowEdit<'_, T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowEdit")
            .field("len", &self.rows.len())
            .finish_non_exhaustive()
    }
}

impl<T, K: Ord> RowEdit<'_, T, K> {
    /// Borrows a row within this edit.
    pub fn get(&self, id: &K) -> Option<&T> {
        self.rows.get(id)
    }

    /// Inserts or replaces a row.
    pub fn upsert(&mut self, item: T) {
        self.rows.insert((self.get_id)(&item), item);
    }

    /// Updates the row, returning false when it was absent at replay time.
    pub fn update(&mut self, id: &K, change: impl FnOnce(&T) -> T) -> bool {
        let Some(prev) = self.rows.get(id) else {
            return false;
        };
        let next = change(prev);
        self.rows.remove(id);
        self.upsert(next);
        true
    }

    /// Removes a row and returns its previous value.
    pub fn delete(&mut self, id: &K) -> Option<T> {
        self.rows.remove(id)
    }
}

type TxChangeListener<T, K> = (u64, Rc<dyn Fn(&[CollectionChange<T, K>])>);

/// Copy-on-write collection snapshots for draft isolation and replayable optimistic edits.
///
/// Normal edits rebase existing intents. A draft intercepts edits made inside
/// `Draft::run`. Each edit copies the row map once, independently of the number of row changes.
pub struct TransactionalCollection<T: 'static, K: 'static> {
    scope: Scope,
    rows: Atom<BTreeMap<K, T>>,
    sorted: Computed<Vec<T>>,
    get_id: Rc<dyn Fn(&T) -> K>,
    change_listeners: Rc<RefCell<Vec<TxChangeListener<T, K>>>>,
}

impl<T: 'static, K: 'static> Clone for TransactionalCollection<T, K> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            rows: self.rows,
            sorted: self.sorted,
            get_id: Rc::clone(&self.get_id),
            change_listeners: Rc::clone(&self.change_listeners),
        }
    }
}

impl<T, K> fmt::Debug for TransactionalCollection<T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransactionalCollection")
            .field("rows", &self.rows.id())
            .field("sorted", &self.sorted.id())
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
        let rows = scope.atom(BTreeMap::<K, T>::new());
        let sorted = scope.computed(move |cx| {
            cx.with(rows, |map| {
                let mut rows: Vec<_> = map.iter().filter(|(_, row)| filter(row)).collect();
                rows.sort_unstable_by(|(ka, a), (kb, b)| compare(a, b).then_with(|| ka.cmp(kb)));
                rows.into_iter().map(|(_, item)| item.clone()).collect()
            })
        });
        Self {
            scope: scope.clone(),
            rows,
            sorted,
            get_id: Rc::new(get_id),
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

    fn emit_diff(&self, prev: &BTreeMap<K, T>, next: &BTreeMap<K, T>) {
        if self.change_listeners.borrow().is_empty() {
            return;
        }
        let mut changes = Vec::new();
        if next.is_empty() && !prev.is_empty() {
            changes.push(CollectionChange::Clear);
        } else {
            for k in prev.keys() {
                if !next.contains_key(k) {
                    changes.push(CollectionChange::Delete(k.clone()));
                }
            }
            for (k, v) in next {
                if prev.get(k) != Some(v) {
                    changes.push(CollectionChange::Upsert(v.clone()));
                }
            }
        }
        if changes.is_empty() {
            return;
        }
        let snapshot: Vec<_> = self
            .change_listeners
            .borrow()
            .iter()
            .map(|(_, cb)| Rc::clone(cb))
            .collect();
        for cb in snapshot {
            cb(&changes);
        }
    }

    /// Reads a row, including filtered rows, from the current transaction context.
    pub fn get(&self, id: &K) -> Option<T> {
        self.scope.with(self.rows, |map| map.get(id).cloned())
    }

    /// Returns a snapshot of a sorted window.
    pub fn get_range(&self, offset: usize, limit: usize) -> Vec<T> {
        self.scope
            .with(self.sorted, |sorted| window(sorted, offset, limit))
    }

    /// Tracks an ordered window, including optimistic and draft changes.
    pub fn range_signal(&self, offset: usize, limit: usize) -> Computed<Vec<T>> {
        let sorted = self.sorted;
        self.scope
            .computed(move |cx| cx.with(sorted, |sorted| window(sorted, offset, limit)))
    }

    /// Applies a batch of row changes to the committed or active draft snapshot.
    pub fn edit(&self, edit: impl FnOnce(&mut RowEdit<'_, T, K>)) {
        let track = !self.change_listeners.borrow().is_empty();
        let mut diff_pair: Option<(BTreeMap<K, T>, BTreeMap<K, T>)> = None;
        self.scope.update(self.rows, |rows| {
            let mut next = rows.clone();
            edit(&mut RowEdit {
                rows: &mut next,
                get_id: &*self.get_id,
            });
            if track {
                diff_pair = Some((rows.clone(), next.clone()));
            }
            next
        });
        if let Some((prev, next)) = diff_pair {
            self.emit_diff(&prev, &next);
        }
    }

    /// Records a replayable row mutation on an existing optimistic layer.
    pub fn optimistic(
        &self,
        layer: &mut OptimisticLayer,
        edit: impl Fn(&mut RowEdit<'_, T, K>) + 'static,
    ) {
        let get_id = Rc::clone(&self.get_id);
        layer.update(self.rows, move |rows| {
            let mut next = rows.clone();
            edit(&mut RowEdit {
                rows: &mut next,
                get_id: &*get_id,
            });
            next
        });
    }
}

fn window<T: Clone>(sorted: &[T], offset: usize, limit: usize) -> Vec<T> {
    let start = offset.min(sorted.len());
    let end = start.saturating_add(limit).min(sorted.len());
    sorted[start..end].to_vec()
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
                self.scope.set(self.rows, BTreeMap::new());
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
        let mut next = BTreeMap::new();
        for row in rows {
            let item = T::from_wire(row)?;
            let id = (self.get_id)(&item);
            next.insert(id, item);
        }
        self.scope.set(self.rows, next);
        Ok(())
    }
}
