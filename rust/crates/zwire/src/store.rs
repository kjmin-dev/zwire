//! Fine-grained reactive key-value stores and mutable-draft projections (`#![no_std]`).
use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::RefCell;
use core::fmt;

use zwire_core::internal::alloc_token;
use zwire_core::{Atom, CleanupFn, Computed, EvalContext, HookGuard, Scope, Signal};

/// Per-key change emitted by [`MapStore::subscribe_changes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MapStoreChange<K, V> {
    /// A key was inserted or updated.
    Set(K, V),
    /// A key was removed.
    Delete(K),
}

type MapChangeListener<K, V> = (u64, Rc<dyn Fn(&MapStoreChange<K, V>)>);

struct MapStoreInner<K: Ord + 'static, V: 'static> {
    values: BTreeMap<K, V>,
    fields: BTreeMap<K, (Atom<Option<V>>, HookGuard)>,
    listeners: Vec<MapChangeListener<K, V>>,
}

/// Fine-grained reactive key-value map backed by lazy per-key [`Atom<Option<V>>`] handles.
///
/// Field atoms are allocated on demand by [`Self::field`] and automatically pruned from the
/// internal map (and disposed in the [`Scope`]) via `on_unwatched` once their last subscriber
/// detaches.
pub struct MapStore<K: Ord + Clone + 'static, V: Clone + PartialEq + 'static> {
    scope: Scope,
    len_atom: Atom<usize>,
    inner: Rc<RefCell<MapStoreInner<K, V>>>,
}

impl<K: Ord + Clone + 'static, V: Clone + PartialEq + 'static> Clone for MapStore<K, V> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            len_atom: self.len_atom,
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<K: Ord + Clone + fmt::Debug + 'static, V: Clone + PartialEq + fmt::Debug + 'static> fmt::Debug
    for MapStore<K, V>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("MapStore");
        if let Ok(inner) = self.inner.try_borrow() {
            s.field("len", &inner.values.len())
                .field("live_fields", &inner.fields.len())
                .finish_non_exhaustive()
        } else {
            s.field("state", &"<borrowed>").finish_non_exhaustive()
        }
    }
}

impl<K: Ord + Clone + 'static, V: Clone + PartialEq + 'static> MapStore<K, V> {
    /// Creates an empty [`MapStore`] bound to `scope`.
    pub fn new(scope: &Scope) -> Self {
        Self {
            scope: scope.clone(),
            len_atom: scope.atom(0usize),
            inner: Rc::new(RefCell::new(MapStoreInner {
                values: BTreeMap::new(),
                fields: BTreeMap::new(),
                listeners: Vec::new(),
            })),
        }
    }

    /// Creates a [`MapStore`] pre-populated with entries from `iter`.
    pub fn from_entries(scope: &Scope, iter: impl IntoIterator<Item = (K, V)>) -> Self {
        let values: BTreeMap<K, V> = iter.into_iter().collect();
        let len = values.len();
        Self {
            scope: scope.clone(),
            len_atom: scope.atom(len),
            inner: Rc::new(RefCell::new(MapStoreInner {
                values,
                fields: BTreeMap::new(),
                listeners: Vec::new(),
            })),
        }
    }

    /// Returns a lazy read-only per-key [`Signal<Option<V>>`] that automatically prunes and
    /// disposes itself when its subscriber count transitions `1 -> 0`.
    pub fn field(&self, key: K) -> Signal<Option<V>> {
        if let Some((atom, _)) = self.inner.borrow().fields.get(&key) {
            return Signal::from(*atom);
        }
        let initial = self.inner.borrow().values.get(&key).cloned();
        let atom = self.scope.atom(initial);
        let weak_inner = Rc::downgrade(&self.inner);
        let weak_scope = self.scope.downgrade();
        let prune_key = key.clone();
        let guard = self.scope.on_unwatched(atom, move || {
            let Some(rc_inner) = weak_inner.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = rc_inner.borrow_mut();
                if inner
                    .fields
                    .get(&prune_key)
                    .is_some_and(|(stored, _)| *stored == atom)
                {
                    inner.fields.remove(&prune_key)
                } else {
                    None
                }
            };
            if let Some((pruned_atom, pruned_guard)) = removed {
                drop(pruned_guard);
                if let Some(sc) = weak_scope.upgrade() {
                    let _ = sc.dispose(pruned_atom);
                }
            }
        });

        let mut inner = self.inner.borrow_mut();
        if let Some((existing, _)) = inner.fields.get(&key) {
            let existing = *existing;
            drop(inner);
            drop(guard);
            let _ = self.scope.dispose(atom);
            return Signal::from(existing);
        }
        inner.fields.insert(key, (atom, guard));
        Signal::from(atom)
    }

    /// Reads and clones the current value associated with `key`, if present.
    pub fn get(&self, key: &K) -> Option<V> {
        self.inner.borrow().values.get(key).cloned()
    }

    /// Subscribes to per-key `Set`/`Delete` mutations (invoked outside internal `RefCell` borrows).
    pub fn subscribe_changes(
        &self,
        listener: impl Fn(&MapStoreChange<K, V>) + 'static,
    ) -> CleanupFn {
        let token = alloc_token(&self.scope);
        self.inner
            .borrow_mut()
            .listeners
            .push((token, Rc::new(listener)));
        let weak = Rc::downgrade(&self.inner);
        Box::new(move || {
            if let Some(rc) = weak.upgrade() {
                rc.borrow_mut().listeners.retain(|(id, _)| *id != token);
            }
        })
    }

    fn emit_change(&self, change: &MapStoreChange<K, V>) {
        let listeners: Vec<Rc<dyn Fn(&MapStoreChange<K, V>)>> = {
            let inner = self.inner.borrow();
            if inner.listeners.is_empty() {
                return;
            }
            inner
                .listeners
                .iter()
                .map(|(_, cb)| Rc::clone(cb))
                .collect()
        };
        for cb in listeners {
            cb(change);
        }
    }

    /// Inserts or updates `key` with `value`, notifying only subscribers of `key` and length.
    pub fn set_key(&self, key: K, value: V) {
        let (field_atom, new_len, changed) = {
            let mut inner = self.inner.borrow_mut();
            let same = inner.values.get(&key).is_some_and(|v| v == &value);
            if same {
                return;
            }
            let atom = inner.fields.get(&key).map(|(a, _)| *a);
            inner.values.insert(key.clone(), value.clone());
            (atom, inner.values.len(), true)
        };
        if changed {
            self.scope.batch(|| {
                if let Some(atom) = field_atom {
                    self.scope.set(atom, Some(value.clone()));
                }
                self.scope.set(self.len_atom, new_len);
            });
            self.emit_change(&MapStoreChange::Set(key, value));
        }
    }

    /// Removes `key` from the map, returning its previous value if present and notifying any
    /// subscribers watching that key or the map length.
    pub fn delete_key(&self, key: &K) -> Option<V> {
        let (removed, field_atom, new_len) = {
            let mut inner = self.inner.borrow_mut();
            let removed = inner.values.remove(key);
            let atom = inner.fields.get(key).map(|(a, _)| *a);
            (removed, atom, inner.values.len())
        };
        if removed.is_some() {
            self.scope.batch(|| {
                if let Some(atom) = field_atom {
                    self.scope.set(atom, None);
                }
                self.scope.set(self.len_atom, new_len);
            });
            self.emit_change(&MapStoreChange::Delete(key.clone()));
        }
        removed
    }

    /// Returns a cloned [`BTreeMap`] snapshot of all current key-value pairs.
    pub fn snapshot(&self) -> BTreeMap<K, V> {
        self.inner.borrow().values.clone()
    }

    /// Returns the number of entries currently stored in the map.
    pub fn len(&self) -> usize {
        self.inner.borrow().values.len()
    }

    /// Returns `true` if the map contains no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns a reactive [`Signal<usize>`] tracking the number of entries in the map.
    pub const fn len_signal(&self) -> Signal<usize> {
        self.len_atom.as_signal()
    }

    /// Returns the number of currently allocated per-key field atoms (useful for diagnostics).
    pub fn live_field_count(&self) -> usize {
        self.inner.borrow().fields.len()
    }
}

/// Creates an incremental derived [`Computed<T>`] backed by a mutable draft `&mut T`.
///
/// `f` mutates the draft in place and returns `true` when downstream subscribers should be
/// notified, or `false` to suppress propagation without requiring `T: PartialEq`.
pub fn projection<T: Clone + 'static>(
    scope: &Scope,
    initial: T,
    f: impl Fn(&EvalContext<'_>, &mut T) -> bool + 'static,
) -> Computed<T> {
    scope.projection(initial, f)
}

#[cfg(feature = "sync")]
mod sync_store {
    use alloc::boxed::Box;
    use alloc::collections::BTreeMap;
    use alloc::sync::Arc;
    use alloc::vec::Vec;
    use core::fmt;
    use std::sync::{PoisonError, RwLock};

    use zwire_core::{SyncAtom, SyncCleanupFn, SyncHookGuard, SyncScope, SyncSignal};

    use super::MapStoreChange;

    type SyncMapChangeListener<K, V> = (u64, Arc<dyn Fn(&MapStoreChange<K, V>) + Send + Sync>);

    struct SyncMapStoreInner<K: Ord + Send + Sync + 'static, V: Send + Sync + 'static> {
        values: BTreeMap<K, V>,
        fields: BTreeMap<K, (SyncAtom<Option<V>>, SyncHookGuard)>,
        listeners: Vec<SyncMapChangeListener<K, V>>,
    }

    /// Thread-safe fine-grained reactive key-value map backed by lazy per-key
    /// [`SyncAtom<Option<V>>`] handles on a [`SyncScope`].
    ///
    /// Releases all internal `RwLock` guards before writing to [`SyncScope`] or invoking user
    /// change listeners, and automatically prunes unwatched field atoms via `on_unwatched`.
    pub struct SyncMapStore<
        K: Ord + Clone + Send + Sync + 'static,
        V: Clone + PartialEq + Send + Sync + 'static,
    > {
        scope: SyncScope,
        len_atom: SyncAtom<usize>,
        inner: Arc<RwLock<SyncMapStoreInner<K, V>>>,
    }

    impl<K: Ord + Clone + Send + Sync + 'static, V: Clone + PartialEq + Send + Sync + 'static> Clone
        for SyncMapStore<K, V>
    {
        fn clone(&self) -> Self {
            Self {
                scope: self.scope.clone(),
                len_atom: self.len_atom,
                inner: Arc::clone(&self.inner),
            }
        }
    }

    impl<
        K: Ord + Clone + fmt::Debug + Send + Sync + 'static,
        V: Clone + PartialEq + fmt::Debug + Send + Sync + 'static,
    > fmt::Debug for SyncMapStore<K, V>
    {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let mut s = f.debug_struct("SyncMapStore");
            if let Ok(inner) = self.inner.try_read() {
                s.field("len", &inner.values.len())
                    .field("live_fields", &inner.fields.len())
                    .finish_non_exhaustive()
            } else {
                s.field("state", &"<locked>").finish_non_exhaustive()
            }
        }
    }

    impl<K: Ord + Clone + Send + Sync + 'static, V: Clone + PartialEq + Send + Sync + 'static>
        SyncMapStore<K, V>
    {
        /// Creates an empty [`SyncMapStore`] bound to `scope`.
        pub fn new(scope: &SyncScope) -> Self {
            Self {
                scope: scope.clone(),
                len_atom: scope.atom(0usize),
                inner: Arc::new(RwLock::new(SyncMapStoreInner {
                    values: BTreeMap::new(),
                    fields: BTreeMap::new(),
                    listeners: Vec::new(),
                })),
            }
        }

        /// Creates a [`SyncMapStore`] pre-populated with entries from `iter`.
        pub fn from_entries(scope: &SyncScope, iter: impl IntoIterator<Item = (K, V)>) -> Self {
            let values: BTreeMap<K, V> = iter.into_iter().collect();
            let len = values.len();
            Self {
                scope: scope.clone(),
                len_atom: scope.atom(len),
                inner: Arc::new(RwLock::new(SyncMapStoreInner {
                    values,
                    fields: BTreeMap::new(),
                    listeners: Vec::new(),
                })),
            }
        }

        /// Returns a lazy read-only per-key [`SyncSignal<Option<V>>`] that automatically prunes
        /// and disposes itself when its subscriber count transitions `1 -> 0`.
        pub fn field(&self, key: K) -> SyncSignal<Option<V>> {
            {
                let inner = self.inner.read().unwrap_or_else(PoisonError::into_inner);
                if let Some((atom, _)) = inner.fields.get(&key) {
                    return atom.as_signal();
                }
            }
            let initial = self
                .inner
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .values
                .get(&key)
                .cloned();
            let atom = self.scope.atom(initial);
            let weak_inner = Arc::downgrade(&self.inner);
            let weak_scope = self.scope.downgrade();
            let prune_key = key.clone();
            let guard = self.scope.on_unwatched(atom, move || {
                let Some(arc_inner) = weak_inner.upgrade() else {
                    return;
                };
                let removed = {
                    let mut inner = arc_inner.write().unwrap_or_else(PoisonError::into_inner);
                    if inner
                        .fields
                        .get(&prune_key)
                        .is_some_and(|(stored, _)| *stored == atom)
                    {
                        inner.fields.remove(&prune_key)
                    } else {
                        None
                    }
                };
                if let Some((pruned_atom, pruned_guard)) = removed {
                    drop(pruned_guard);
                    if let Some(sc) = weak_scope.upgrade() {
                        let _ = sc.dispose(pruned_atom);
                    }
                }
            });

            let mut inner = self.inner.write().unwrap_or_else(PoisonError::into_inner);
            if let Some((existing, _)) = inner.fields.get(&key) {
                let existing = *existing;
                drop(inner);
                drop(guard);
                let _ = self.scope.dispose(atom);
                return existing.as_signal();
            }
            let latest = inner.values.get(&key).cloned();
            inner.fields.insert(key, (atom, guard));
            drop(inner);
            self.scope.set(atom, latest);
            atom.as_signal()
        }

        /// Reads and clones the current value associated with `key`, if present.
        pub fn get(&self, key: &K) -> Option<V> {
            self.inner
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .values
                .get(key)
                .cloned()
        }

        /// Subscribes to per-key `Set`/`Delete` mutations (invoked outside internal locks).
        pub fn subscribe_changes(
            &self,
            listener: impl Fn(&MapStoreChange<K, V>) + Send + Sync + 'static,
        ) -> SyncCleanupFn {
            let token = self.scope.extension_token();
            self.inner
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .listeners
                .push((token, Arc::new(listener)));
            let weak = Arc::downgrade(&self.inner);
            Box::new(move || {
                if let Some(arc) = weak.upgrade() {
                    arc.write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .listeners
                        .retain(|(id, _)| *id != token);
                }
            })
        }

        fn emit_change(&self, change: &MapStoreChange<K, V>) {
            let listeners: Vec<Arc<dyn Fn(&MapStoreChange<K, V>) + Send + Sync>> = {
                let inner = self.inner.read().unwrap_or_else(PoisonError::into_inner);
                if inner.listeners.is_empty() {
                    return;
                }
                inner
                    .listeners
                    .iter()
                    .map(|(_, cb)| Arc::clone(cb))
                    .collect()
            };
            for cb in listeners {
                cb(change);
            }
        }

        /// Inserts or updates `key` with `value`, notifying only subscribers of `key` and length.
        pub fn set_key(&self, key: K, value: V) {
            let (field_atom, new_len, changed) = {
                let mut inner = self.inner.write().unwrap_or_else(PoisonError::into_inner);
                if inner.values.get(&key).is_some_and(|v| v == &value) {
                    return;
                }
                let atom = inner.fields.get(&key).map(|(a, _)| *a);
                inner.values.insert(key.clone(), value.clone());
                (atom, inner.values.len(), true)
            };
            if changed {
                self.scope.batch(|| {
                    if let Some(atom) = field_atom {
                        self.scope.set(atom, Some(value.clone()));
                    }
                    self.scope.set(self.len_atom, new_len);
                });
                self.emit_change(&MapStoreChange::Set(key, value));
            }
        }

        /// Removes `key` from the map, returning its previous value if present and notifying any
        /// subscribers watching that key or the map length.
        pub fn delete_key(&self, key: &K) -> Option<V> {
            let (removed, field_atom, new_len) = {
                let mut inner = self.inner.write().unwrap_or_else(PoisonError::into_inner);
                let removed = inner.values.remove(key);
                let atom = inner.fields.get(key).map(|(a, _)| *a);
                (removed, atom, inner.values.len())
            };
            if removed.is_some() {
                self.scope.batch(|| {
                    if let Some(atom) = field_atom {
                        self.scope.set(atom, None);
                    }
                    self.scope.set(self.len_atom, new_len);
                });
                self.emit_change(&MapStoreChange::Delete(key.clone()));
            }
            removed
        }

        /// Returns a cloned [`BTreeMap`] snapshot of all current key-value pairs.
        pub fn snapshot(&self) -> BTreeMap<K, V> {
            self.inner
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .values
                .clone()
        }

        /// Returns the number of entries currently stored in the map.
        pub fn len(&self) -> usize {
            self.inner
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .values
                .len()
        }

        /// Returns `true` if the map contains no entries.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Returns a reactive [`SyncSignal<usize>`] tracking the number of entries in the map.
        pub const fn len_signal(&self) -> SyncSignal<usize> {
            self.len_atom.as_signal()
        }

        /// Returns the number of currently allocated per-key field atoms (useful for diagnostics).
        pub fn live_field_count(&self) -> usize {
            self.inner
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .fields
                .len()
        }
    }
}

#[cfg(feature = "sync")]
pub use sync_store::SyncMapStore;
