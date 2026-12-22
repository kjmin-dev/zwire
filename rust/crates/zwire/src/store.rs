//! Fine-grained reactive key-value stores and mutable-draft projections (`#![no_std]`).
use alloc::collections::BTreeMap;
use alloc::rc::{Rc, Weak};
use core::cell::RefCell;
use core::fmt;

use zwire_core::internal::alloc_token;
use zwire_core::{Atom, CleanupFn, Computed, EvalContext, Scope, Signal};

use crate::change_feed::{ChangeFeed, LOCAL};

/// Per-key change emitted by [`MapStore::subscribe_changes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MapStoreChange<K, V> {
    /// A key was inserted or updated.
    Set(K, V),
    /// A key was removed.
    Delete(K),
}

struct MapStoreInner<K: Ord + 'static, V: 'static> {
    values: BTreeMap<K, V>,
    fields: BTreeMap<K, Atom<Option<V>>>,
}

/// Entry of a field atom, held by the atom's own hook so that it goes away with the atom.
struct FieldEntry<K: Ord + 'static, V: 'static> {
    store: Weak<RefCell<MapStoreInner<K, V>>>,
    key: K,
    atom: Atom<Option<V>>,
}

impl<K: Ord + 'static, V: 'static> FieldEntry<K, V> {
    fn remove(&self) {
        let Some(store) = self.store.upgrade() else {
            return;
        };
        let removed = {
            let fields = &mut store.borrow_mut().fields;
            if fields.get(&self.key) == Some(&self.atom) {
                fields.remove_entry(&self.key)
            } else {
                None
            }
        };
        drop(removed);
    }
}

impl<K: Ord + 'static, V: 'static> Drop for FieldEntry<K, V> {
    fn drop(&mut self) {
        self.remove();
    }
}

/// Fine-grained reactive key-value map backed by lazy per-key [`Atom<Option<V>>`] handles.
///
/// Field atoms are allocated on demand by [`Self::field`] and automatically pruned from the
/// internal map (and disposed in the [`Scope`]) via `on_unwatched` once their last subscriber
/// detaches. A field that never had a subscriber stays until [`Scope::dispose`] releases it.
pub struct MapStore<K: Ord + Clone + 'static, V: Clone + PartialEq + 'static> {
    scope: Scope,
    len_atom: Atom<usize>,
    inner: Rc<RefCell<MapStoreInner<K, V>>>,
    feed: Rc<ChangeFeed<MapStoreChange<K, V>>>,
}

impl<K: Ord + Clone + 'static, V: Clone + PartialEq + 'static> Clone for MapStore<K, V> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            len_atom: self.len_atom,
            inner: Rc::clone(&self.inner),
            feed: Rc::clone(&self.feed),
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
            })),
            feed: ChangeFeed::new(),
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
            })),
            feed: ChangeFeed::new(),
        }
    }

    /// Returns a lazy read-only per-key [`Signal<Option<V>>`] that automatically prunes and
    /// disposes itself when its subscriber count transitions `1 -> 0`.
    ///
    /// For a one-off read use [`Self::get`]: a field that is never subscribed stays allocated
    /// until it is passed to [`Scope::dispose`].
    pub fn field(&self, key: K) -> Signal<Option<V>> {
        if let Some(atom) = self.inner.borrow().fields.get(&key) {
            return Signal::from(*atom);
        }
        let initial = self.inner.borrow().values.get(&key).cloned();
        let atom = self.scope.atom(initial);
        let entry = FieldEntry {
            store: Rc::downgrade(&self.inner),
            key: key.clone(),
            atom,
        };
        let weak_scope = self.scope.downgrade();
        self.scope
            .on_unwatched(atom, move || {
                entry.remove();
                if let Some(sc) = weak_scope.upgrade() {
                    let _ = sc.dispose(atom);
                }
            })
            .detach();

        let mut inner = self.inner.borrow_mut();
        // Cloning the key or the value may have created the field meanwhile.
        if let Some(existing) = inner.fields.get(&key).copied() {
            drop(inner);
            let _ = self.scope.dispose(atom);
            return Signal::from(existing);
        }
        inner.fields.insert(key, atom);
        Signal::from(atom)
    }

    /// Reads and clones the current value associated with `key`, if present.
    pub fn get(&self, key: &K) -> Option<V> {
        self.inner.borrow().values.get(key).cloned()
    }

    /// Subscribes to per-key `Set`/`Delete` mutations (invoked outside internal `RefCell` borrows).
    ///
    /// Every listener sees changes in commit order: a write made while a change is being
    /// delivered is queued behind it. A panicking listener does not stop the others.
    pub fn subscribe_changes(
        &self,
        listener: impl Fn(&MapStoreChange<K, V>) + 'static,
    ) -> CleanupFn {
        let token = alloc_token(&self.scope);
        self.feed.subscribe(
            token,
            LOCAL,
            Rc::new(move |changes: &[MapStoreChange<K, V>]| changes.iter().for_each(&listener)),
        )
    }

    fn publish(
        &self,
        field: Option<Atom<Option<V>>>,
        value: Option<V>,
        len: usize,
        change: MapStoreChange<K, V>,
    ) {
        if self.feed.is_active() {
            self.feed.push(alloc::vec![change]);
        }
        self.feed.deliver_after(|| {
            self.scope.batch(|| {
                if let Some(atom) = field {
                    self.scope.set(atom, value);
                }
                self.scope.set(self.len_atom, len);
            });
        });
    }

    /// Inserts or updates `key` with `value`, notifying only subscribers of `key` and length.
    pub fn set_key(&self, key: K, value: V) {
        let (displaced, field_atom, new_len) = {
            let mut inner = self.inner.borrow_mut();
            if inner.values.get(&key).is_some_and(|v| v == &value) {
                return;
            }
            let displaced = inner.values.insert(key.clone(), value.clone());
            let atom = inner.fields.get(&key).copied();
            (displaced, atom, inner.values.len())
        };
        let change = MapStoreChange::Set(key, value.clone());
        self.publish(field_atom, Some(value), new_len, change);
        drop(displaced);
    }

    /// Removes `key` from the map, returning its previous value if present and notifying any
    /// subscribers watching that key or the map length.
    pub fn delete_key(&self, key: &K) -> Option<V> {
        let (removed, field_atom, new_len) = {
            let mut inner = self.inner.borrow_mut();
            let removed = inner.values.remove(key)?;
            let atom = inner.fields.get(key).copied();
            (removed, atom, inner.values.len())
        };
        self.publish(
            field_atom,
            None,
            new_len,
            MapStoreChange::Delete(key.clone()),
        );
        Some(removed)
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
    ///
    /// It belongs to the scope and outlives the store unless passed to [`Scope::dispose`].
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
    use alloc::collections::BTreeMap;
    use alloc::sync::{Arc, Weak};
    use core::fmt;
    use core::sync::atomic::AtomicU64;
    use std::sync::{PoisonError, RwLock, RwLockWriteGuard};

    use zwire_core::{SyncAtom, SyncCleanupFn, SyncScope, SyncSignal};

    use zwire_core::internal::sync_publish_external_versioned;

    use super::MapStoreChange;
    use crate::change_feed::{LOCAL, SyncChangeFeed};

    /// Lazy per-key atom. `published` is the store revision whose value the atom holds, so a
    /// slower writer can never overwrite a newer value.
    struct Field<V: Send + Sync + 'static> {
        atom: SyncAtom<Option<V>>,
        published: Arc<AtomicU64>,
    }

    /// Signal updates captured by a write under the store lock.
    struct Update<V: Send + Sync + 'static> {
        rev: u64,
        field: Option<(SyncAtom<Option<V>>, Arc<AtomicU64>)>,
        value: Option<V>,
        /// New length, if this write changed it.
        len: Option<usize>,
    }

    struct SyncMapStoreInner<K: Ord + Send + Sync + 'static, V: Send + Sync + 'static> {
        values: BTreeMap<K, V>,
        fields: BTreeMap<K, Field<V>>,
        /// Advances with every committed write. Starts above the initial `published` gates.
        rev: u64,
    }

    /// Entry of a field atom, held by the atom's own hook so that it goes away with the atom.
    struct FieldEntry<K: Ord + Send + Sync + 'static, V: Send + Sync + 'static> {
        store: Weak<RwLock<SyncMapStoreInner<K, V>>>,
        key: K,
        atom: SyncAtom<Option<V>>,
    }

    impl<K: Ord + Send + Sync + 'static, V: Send + Sync + 'static> FieldEntry<K, V> {
        fn remove(&self) {
            let Some(store) = self.store.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = store.write().unwrap_or_else(PoisonError::into_inner);
                let own = |field: &Field<V>| field.atom == self.atom;
                if inner.fields.get(&self.key).is_some_and(own) {
                    inner.fields.remove_entry(&self.key)
                } else {
                    None
                }
            };
            drop(removed);
        }
    }

    impl<K: Ord + Send + Sync + 'static, V: Send + Sync + 'static> Drop for FieldEntry<K, V> {
        fn drop(&mut self) {
            self.remove();
        }
    }

    /// Thread-safe fine-grained reactive key-value map backed by lazy per-key
    /// [`SyncAtom<Option<V>>`] handles on a [`SyncScope`].
    ///
    /// Releases all internal `RwLock` guards before writing to [`SyncScope`] or invoking user
    /// change listeners, and automatically prunes unwatched field atoms via `on_unwatched`. A
    /// field that never had a subscriber stays until [`SyncScope::dispose`] releases it.
    pub struct SyncMapStore<
        K: Ord + Clone + Send + Sync + 'static,
        V: Clone + PartialEq + Send + Sync + 'static,
    > {
        scope: SyncScope,
        len_atom: SyncAtom<usize>,
        /// Store revision whose length `len_atom` holds.
        len_published: Arc<AtomicU64>,
        inner: Arc<RwLock<SyncMapStoreInner<K, V>>>,
        feed: Arc<SyncChangeFeed<MapStoreChange<K, V>, MapStoreChange<K, V>>>,
    }

    impl<K: Ord + Clone + Send + Sync + 'static, V: Clone + PartialEq + Send + Sync + 'static> Clone
        for SyncMapStore<K, V>
    {
        fn clone(&self) -> Self {
            Self {
                scope: self.scope.clone(),
                len_atom: self.len_atom,
                len_published: Arc::clone(&self.len_published),
                inner: Arc::clone(&self.inner),
                feed: Arc::clone(&self.feed),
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
                    rev: 1,
                })),
                len_published: Arc::new(AtomicU64::new(0)),
                feed: SyncChangeFeed::new(),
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
                    rev: 1,
                })),
                len_published: Arc::new(AtomicU64::new(0)),
                feed: SyncChangeFeed::new(),
            }
        }

        /// Returns a lazy read-only per-key [`SyncSignal<Option<V>>`] that automatically prunes
        /// and disposes itself when its subscriber count transitions `1 -> 0`.
        ///
        /// For a one-off read use [`Self::get`]: a field that is never subscribed stays
        /// allocated until it is passed to [`SyncScope::dispose`].
        pub fn field(&self, key: K) -> SyncSignal<Option<V>> {
            {
                let inner = self.inner.read().unwrap_or_else(PoisonError::into_inner);
                if let Some(field) = inner.fields.get(&key) {
                    return field.atom.as_signal();
                }
            }
            let atom = self.scope.atom(self.get(&key));
            let entry = FieldEntry {
                store: Arc::downgrade(&self.inner),
                key: key.clone(),
                atom,
            };
            let weak_scope = self.scope.downgrade();
            self.scope
                .on_unwatched(atom, move || {
                    entry.remove();
                    if let Some(sc) = weak_scope.upgrade() {
                        let _ = sc.dispose(atom);
                    }
                })
                .detach();

            let published = Arc::new(AtomicU64::new(0));
            let update = {
                let mut inner = self.write();
                if let Some(field) = inner.fields.get(&key) {
                    let existing = field.atom;
                    drop(inner);
                    let _ = self.scope.dispose(atom);
                    return existing.as_signal();
                }
                let update = Update {
                    rev: inner.rev,
                    field: Some((atom, Arc::clone(&published))),
                    value: inner.values.get(&key).cloned(),
                    len: None,
                };
                inner.fields.insert(key, Field { atom, published });
                update
            };
            self.publish(update);
            atom.as_signal()
        }

        fn write(&self) -> RwLockWriteGuard<'_, SyncMapStoreInner<K, V>> {
            self.inner.write().unwrap_or_else(PoisonError::into_inner)
        }

        fn publish(&self, update: Update<V>) {
            let Update {
                rev,
                field,
                value,
                len,
            } = update;
            let scope = &self.scope;
            scope.batch(|| {
                if let Some((atom, published)) = field {
                    sync_publish_external_versioned(scope, atom, &published, rev, value, false);
                }
                if let Some(len) = len {
                    let published = &self.len_published;
                    sync_publish_external_versioned(
                        scope,
                        self.len_atom,
                        published,
                        rev,
                        len,
                        false,
                    );
                }
            });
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
        ///
        /// Every listener sees changes in commit order, across threads as well: a change
        /// committed while another one is being delivered is queued behind it, and the thread
        /// that is already delivering passes it on. A panicking listener does not stop the
        /// others.
        pub fn subscribe_changes(
            &self,
            listener: impl Fn(&MapStoreChange<K, V>) + Send + Sync + 'static,
        ) -> SyncCleanupFn {
            let token = self.scope.extension_token();
            let listener =
                move |changes: &[MapStoreChange<K, V>]| changes.iter().for_each(&listener);
            self.feed.subscribe(token, LOCAL, Arc::new(listener))
        }

        /// Captures the signal updates of a write and queues its change. Runs under the lock.
        fn commit(
            &self,
            inner: &mut SyncMapStoreInner<K, V>,
            key: K,
            value: Option<V>,
            len_changed: bool,
        ) -> Update<V> {
            inner.rev += 1;
            let field = inner
                .fields
                .get(&key)
                .map(|f| (f.atom, Arc::clone(&f.published)));
            if self.feed.is_active() {
                let change = match &value {
                    Some(value) => MapStoreChange::Set(key, value.clone()),
                    None => MapStoreChange::Delete(key),
                };
                self.feed.push(LOCAL, change);
            }
            Update {
                rev: inner.rev,
                field,
                value,
                len: len_changed.then_some(inner.values.len()),
            }
        }

        fn deliver(&self, update: Update<V>) {
            self.feed
                .deliver_after(|| self.publish(update), |change| alloc::vec![change]);
        }

        /// Inserts or updates `key` with `value`, notifying only subscribers of `key` and length.
        pub fn set_key(&self, key: K, value: V) {
            let (displaced, update) = {
                let mut inner = self.write();
                if inner.values.get(&key).is_some_and(|v| v == &value) {
                    return;
                }
                let displaced = inner.values.insert(key.clone(), value.clone());
                let inserted = displaced.is_none();
                (
                    displaced,
                    self.commit(&mut inner, key, Some(value), inserted),
                )
            };
            self.deliver(update);
            drop(displaced);
        }

        /// Removes `key` from the map, returning its previous value if present and notifying any
        /// subscribers watching that key or the map length.
        pub fn delete_key(&self, key: &K) -> Option<V> {
            let (removed, update) = {
                let mut inner = self.write();
                let removed = inner.values.remove(key)?;
                (removed, self.commit(&mut inner, key.clone(), None, true))
            };
            self.deliver(update);
            Some(removed)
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
        ///
        /// It belongs to the scope and outlives the store unless passed to
        /// [`SyncScope::dispose`].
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
