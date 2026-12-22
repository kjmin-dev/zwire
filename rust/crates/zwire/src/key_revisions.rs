//! Revisions of single rows, so that a write only wakes the signals of the keys it touched.
use alloc::collections::BTreeMap;
use alloc::rc::{Rc, Weak};
use alloc::vec::Vec;
use core::cell::RefCell;

use zwire_core::{Atom, Scope};

use crate::owned::Owned;

/// Revision of one row, shared by the signals of its key and listed while any of them lives.
pub(crate) struct KeyRevision<K: Ord + 'static> {
    atom: Owned<Atom<u64>>,
    id: K,
    listed: Weak<KeyRevisions<K>>,
}

impl<K: Ord + 'static> KeyRevision<K> {
    pub(crate) const fn atom(&self) -> Atom<u64> {
        self.atom.handle()
    }
}

impl<K: Ord + 'static> Drop for KeyRevision<K> {
    fn drop(&mut self) {
        let Some(listed) = self.listed.upgrade() else {
            return;
        };
        let removed = listed.0.borrow_mut().remove_entry(&self.id);
        drop(removed);
    }
}

type Listed<K> = BTreeMap<K, (Atom<u64>, Weak<KeyRevision<K>>)>;

/// The revisions a collection has to move when it changes a row.
pub(crate) struct KeyRevisions<K: Ord + 'static>(RefCell<Listed<K>>);

impl<K: Ord + Clone + 'static> KeyRevisions<K> {
    pub(crate) const fn new() -> Self {
        Self(RefCell::new(BTreeMap::new()))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }

    pub(crate) fn of(self: &Rc<Self>, scope: &Scope, id: &K) -> Rc<KeyRevision<K>> {
        let listed = {
            let listed = self.0.borrow();
            listed.get(id).and_then(|(_, revision)| revision.upgrade())
        };
        if let Some(revision) = listed {
            return revision;
        }
        let atom = scope.atom(0u64);
        let revision = Rc::new(KeyRevision {
            atom: Owned::new(scope, atom),
            id: id.clone(),
            listed: Rc::downgrade(self),
        });
        let entry = (atom, Rc::downgrade(&revision));
        self.0.borrow_mut().insert(id.clone(), entry);
        revision
    }

    /// The revisions of those `ids` that a signal reads.
    pub(crate) fn listed<'a>(&self, ids: impl Iterator<Item = &'a K>) -> Touched {
        let listed = self.0.borrow();
        if listed.is_empty() {
            return Touched::default();
        }
        Touched::collect(ids.filter_map(|id| Some(listed.get(id)?.0)))
    }

    pub(crate) fn all(&self) -> Touched {
        Touched::collect(self.0.borrow().values().map(|&(atom, _)| atom))
    }
}

/// The revisions a write has to move, usually none or one.
#[derive(Default)]
pub(crate) struct Touched {
    first: Option<Atom<u64>>,
    rest: Vec<Atom<u64>>,
}

impl Touched {
    fn collect(mut atoms: impl Iterator<Item = Atom<u64>>) -> Self {
        Self {
            first: atoms.next(),
            rest: atoms.collect(),
        }
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.first.is_none()
    }

    /// Moves `whole`, the revision of the collection, and these to `version` in one step.
    pub(crate) fn bump(self, scope: &Scope, whole: Option<Atom<u64>>, version: u64) {
        let atoms = whole.into_iter().chain(self.first).chain(self.rest);
        let _batch = (atoms.size_hint().0 > 1).then(|| scope.batch_guard());
        for atom in atoms {
            scope.set(atom, version);
        }
    }
}

#[cfg(feature = "sync")]
mod sync_keys {
    use alloc::collections::BTreeMap;
    use alloc::sync::{Arc, Weak};
    use alloc::vec::Vec;
    use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Mutex, MutexGuard, PoisonError};

    use zwire_core::internal::{CallbackPanics, sync_publish_external_versioned};
    use zwire_core::{SyncAtom, SyncScope};

    use crate::owned::SyncOwned;

    /// Thread-safe counterpart of [`super::KeyRevision`].
    pub(crate) struct SyncKeyRevision<K: 'static> {
        atom: SyncOwned<SyncAtom<u64>>,
        id: K,
        state: Arc<RevisionState>,
        listed: Weak<SyncKeyRevisions<K>>,
        /// Known where the revision is made, so that the collection types need no `K: Ord`.
        unlist: fn(&Self),
    }

    #[derive(Default)]
    struct RevisionState {
        /// Revision of the last commit that touched the row, stored under the index lock.
        committed: AtomicU64,
        /// Highest revision in the atom, advanced only together with the write.
        published: AtomicU64,
    }

    impl RevisionState {
        fn publish(&self, scope: &SyncScope, atom: SyncAtom<u64>, quiet: bool) {
            let rev = self.committed.load(Ordering::SeqCst);
            if self.published.load(Ordering::Acquire) < rev {
                sync_publish_external_versioned(scope, atom, &self.published, rev, rev, quiet);
            }
        }
    }

    impl<K: 'static> SyncKeyRevision<K> {
        pub(crate) const fn atom(&self) -> SyncAtom<u64> {
            self.atom.handle()
        }
    }

    impl<K: 'static> Drop for SyncKeyRevision<K> {
        fn drop(&mut self) {
            (self.unlist)(self);
        }
    }

    fn unlist<K: Ord + 'static>(revision: &SyncKeyRevision<K>) {
        let Some(keys) = revision.listed.upgrade() else {
            return;
        };
        let mut listed = keys.lock();
        // Another thread may have listed a successor since the last reference went away.
        let removed = if listed
            .get(&revision.id)
            .is_some_and(|(atom, _)| *atom == revision.atom())
        {
            listed.remove_entry(&revision.id)
        } else {
            None
        };
        keys.len.store(listed.len(), Ordering::SeqCst);
        drop(listed);
        drop(removed);
    }

    type Listed<K> = BTreeMap<K, (SyncAtom<u64>, Weak<SyncKeyRevision<K>>)>;

    /// The revisions a commit has to move. Its lock may be taken while holding the index lock, and
    /// nothing else is locked under it.
    pub(crate) struct SyncKeyRevisions<K: 'static> {
        listed: Mutex<Listed<K>>,
        /// Size of `listed`. A commit reads it under the index lock: if it misses an entry, the
        /// signal that made the entry reads the index after the commit.
        len: AtomicUsize,
        /// Whether unwatched signals look for commits that are not published yet.
        polled: bool,
    }

    impl<K: Ord + Clone + Send + Sync + 'static> SyncKeyRevisions<K> {
        pub(crate) fn new(polled: bool) -> Arc<Self> {
            Arc::new(Self {
                listed: Mutex::new(BTreeMap::new()),
                len: AtomicUsize::new(0),
                polled,
            })
        }

        pub(crate) fn of(self: &Arc<Self>, scope: &SyncScope, id: &K) -> Arc<SyncKeyRevision<K>> {
            if let Some(revision) = self.find(id) {
                return revision;
            }
            let atom = scope.atom(0u64);
            let state = Arc::new(RevisionState::default());
            if self.polled {
                let (state, scope) = (Arc::clone(&state), scope.downgrade());
                let source = scope.upgrade();
                let poll = move || {
                    if let Some(scope) = scope.upgrade() {
                        state.publish(&scope, atom, true);
                    }
                };
                if let Some(source) = source {
                    source.set_external_poller(atom, poll);
                }
            }
            let candidate = Arc::new(SyncKeyRevision {
                atom: SyncOwned::new(scope, atom),
                id: id.clone(),
                state,
                listed: Arc::downgrade(self),
                unlist: unlist::<K>,
            });
            let entry = (atom, Arc::downgrade(&candidate));
            let mut listed = self.lock();
            // Another thread may have been faster. The candidate then goes away unlocked.
            if let Some(revision) = listed.get(id).and_then(|(_, revision)| revision.upgrade()) {
                drop(listed);
                return revision;
            }
            let previous = listed.insert(id.clone(), entry);
            self.len.store(listed.len(), Ordering::SeqCst);
            drop(listed);
            drop(previous);
            candidate
        }

        fn find(&self, id: &K) -> Option<Arc<SyncKeyRevision<K>>> {
            self.lock()
                .get(id)
                .and_then(|(_, revision)| revision.upgrade())
        }

        /// Whether commits have to report the keys they touch.
        pub(crate) fn is_empty(&self) -> bool {
            self.len.load(Ordering::SeqCst) == 0
        }

        /// Starts to collect what a commit touches. Call under the index lock.
        pub(crate) const fn commit(&self) -> SyncTouched<'_, K> {
            SyncTouched {
                keys: self,
                revisions: Vec::new(),
            }
        }
    }

    impl<K: 'static> SyncKeyRevisions<K> {
        fn lock(&self) -> MutexGuard<'_, Listed<K>> {
            self.listed.lock().unwrap_or_else(PoisonError::into_inner)
        }
    }

    /// Revisions of the rows that a commit touches.
    pub(crate) struct SyncTouched<'a, K: 'static> {
        keys: &'a SyncKeyRevisions<K>,
        revisions: Vec<Arc<SyncKeyRevision<K>>>,
    }

    impl<K: Ord + Clone + Send + Sync + 'static> SyncTouched<'_, K> {
        pub(crate) fn row(&mut self, id: impl FnOnce() -> K) {
            if !self.keys.is_empty() {
                let id = id();
                self.revisions.extend(self.keys.find(&id));
            }
        }

        pub(crate) fn all(&mut self) {
            if !self.keys.is_empty() {
                let listed = self.keys.lock();
                let live = listed
                    .values()
                    .filter_map(|(_, revision)| revision.upgrade());
                self.revisions.extend(live);
            }
        }

        /// Marks the revisions as committed. Call under the index lock, and publish the result
        /// after releasing it.
        pub(crate) fn finish(self, rev: u64) -> SyncUnpublished<K> {
            for revision in &self.revisions {
                revision.state.committed.store(rev, Ordering::SeqCst);
            }
            SyncUnpublished(self.revisions)
        }
    }

    /// Revisions of committed rows whose signals do not know yet.
    pub(crate) struct SyncUnpublished<K: 'static>(Vec<Arc<SyncKeyRevision<K>>>);

    impl<K: 'static> SyncUnpublished<K> {
        pub(crate) const fn is_empty(&self) -> bool {
            self.0.is_empty()
        }

        pub(crate) fn publish(self, scope: &SyncScope) {
            // Commit observers run in here and may panic.
            let mut panics = CallbackPanics::default();
            for revision in self.0 {
                panics.run(|| revision.state.publish(scope, revision.atom(), false));
            }
            panics.finish();
        }
    }
}
#[cfg(feature = "sync")]
pub(crate) use sync_keys::{SyncKeyRevisions, SyncTouched};
