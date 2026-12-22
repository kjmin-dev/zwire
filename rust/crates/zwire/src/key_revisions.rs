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
