//! Shared core of the transactional collections.
//!
//! The atom of a collection holds the truth: a log of committed edits, plus the rows changed by
//! optimistic layers or a draft. The scope thus treats rows like any other value: a failed
//! settlement restores them, layers rebase over them, and one publication commits them together
//! with other atoms. The sorted index only absorbs edits that can no longer be rolled back.
//! Until it has, readers apply the rest of the log themselves, so it makes no difference to them
//! when that happens.
use alloc::borrow::Cow;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::cmp::Ordering;

use zwire_collections::Collection;

use crate::CollectionChange;
use crate::change_feed::Changes;

/// Changed rows by key. `None` deletes the row.
pub(crate) struct Rows<T, K: Ord> {
    /// The rows below are deleted first.
    pub(crate) cleared: bool,
    pub(crate) edits: BTreeMap<K, Option<T>>,
}

impl<T, K: Ord> Default for Rows<T, K> {
    fn default() -> Self {
        Self {
            cleared: false,
            edits: BTreeMap::new(),
        }
    }
}

impl<T: Clone, K: Ord + Clone> Clone for Rows<T, K> {
    fn clone(&self) -> Self {
        Self {
            cleared: self.cleared,
            edits: self.edits.clone(),
        }
    }
}

impl<T: PartialEq, K: Ord> PartialEq for Rows<T, K> {
    fn eq(&self, other: &Self) -> bool {
        self.cleared == other.cleared && self.edits == other.edits
    }
}

impl<T: Clone, K: Ord> Rows<T, K> {
    pub(crate) fn is_empty(&self) -> bool {
        !self.cleared && self.edits.is_empty()
    }

    /// The row as these edits leave it, or `None` if they do not touch it.
    pub(crate) fn row(&self, id: &K) -> Option<&Option<T>> {
        self.edits.get(id).or_else(|| self.cleared.then_some(&None))
    }

    /// Applies `later` edits on top. Returns the replaced rows, to be dropped outside of locks.
    #[must_use = "drop the rows after releasing the lock"]
    pub(crate) fn apply(&mut self, later: Self) -> Vec<Option<T>> {
        let mut displaced = Vec::new();
        if later.cleared {
            let previous = core::mem::replace(self, later);
            displaced.extend(previous.edits.into_values());
        } else {
            for (id, row) in later.edits {
                displaced.extend(self.edits.insert(id, row));
            }
        }
        displaced
    }
}

/// Edits committed as one unit. The index takes them out when it absorbs them.
pub(crate) trait Commit<T, K: Ord>: Clone {
    fn read<R>(&self, read: impl FnOnce(&Rows<T, K>) -> R) -> Option<R>;
    fn take(&self) -> Option<Rows<T, K>>;
}

/// Value of a collection's atom.
pub(crate) struct State<T, K: Ord, C, S = ()> {
    /// Revision of the newest commit.
    rev: u64,
    /// Commits the index had not absorbed when this state was committed, oldest first. Usually
    /// there is just the last one.
    earlier: Vec<(u64, C)>,
    last: Option<(u64, C)>,
    /// Edits on top of the committed rows, made by optimistic layers and drafts.
    pub(crate) rows: Rows<T, K>,
    /// The part of `rows` a draft made itself, which is all that its commit applies.
    pub(crate) staged: Option<S>,
}

impl<T, K: Ord, C, S> Default for State<T, K, C, S> {
    fn default() -> Self {
        Self {
            rev: 0,
            earlier: Vec::new(),
            last: None,
            rows: Rows::default(),
            staged: None,
        }
    }
}

impl<T: Clone, K: Ord + Clone, C: Clone, S: Clone> Clone for State<T, K, C, S> {
    fn clone(&self) -> Self {
        Self {
            rev: self.rev,
            earlier: self.earlier.clone(),
            last: self.last.clone(),
            rows: self.rows.clone(),
            staged: self.staged.clone(),
        }
    }
}

impl<T: PartialEq, K: Ord, C, S: PartialEq> PartialEq for State<T, K, C, S> {
    fn eq(&self, other: &Self) -> bool {
        self.rev == other.rev && self.rows == other.rows && self.staged == other.staged
    }
}

impl<T: Clone, K: Ord + Clone, C: Commit<T, K>, S> State<T, K, C, S> {
    fn pending(&self, absorbed: u64) -> impl DoubleEndedIterator<Item = &C> {
        self.log(absorbed).map(|(_, commit)| commit)
    }

    fn log(&self, absorbed: u64) -> impl DoubleEndedIterator<Item = &(u64, C)> {
        let log = self.earlier.iter().chain(&self.last);
        log.filter(move |(rev, _)| *rev > absorbed)
    }

    /// The next committed state, for an index that has absorbed `absorbed`. The first of
    /// `commits` gets revision `rev`, or a higher one if that has been used.
    pub(crate) fn committed_with(&self, absorbed: u64, rev: u64, commits: &[C]) -> Self {
        let rev = rev.max(self.rev + 1);
        let mut earlier = Vec::new();
        if self.rev > absorbed {
            earlier.extend(self.log(absorbed).cloned());
        }
        let mut last = None;
        for commit in (rev..).zip(commits.iter().cloned()) {
            earlier.extend(last.replace(commit));
        }
        Self {
            rev: last.as_ref().map_or(self.rev, |(rev, _)| *rev),
            earlier,
            last,
            rows: Rows::default(),
            staged: None,
        }
    }

    /// Everything a reader has to apply on top of an index that has absorbed `absorbed`.
    /// Replaced rows go to `displaced`, to be dropped outside of locks.
    pub(crate) fn view(
        &self,
        absorbed: u64,
        displaced: &mut Vec<Option<T>>,
    ) -> Cow<'_, Rows<T, K>> {
        if self.rev <= absorbed {
            return Cow::Borrowed(&self.rows);
        }
        let mut view = Rows::default();
        let pending = self.pending(absorbed);
        for rows in pending.filter_map(|commit| commit.read(Rows::clone)) {
            displaced.extend(view.apply(rows));
        }
        displaced.extend(view.apply(self.rows.clone()));
        Cow::Owned(view)
    }
}

/// User callbacks that define a collection's keys and order.
pub(crate) struct Policy<'a, T, K> {
    pub(crate) get_id: &'a dyn Fn(&T) -> K,
    pub(crate) compare: &'a dyn Fn(&T, &T) -> Ordering,
    pub(crate) filter: &'a dyn Fn(&T) -> bool,
}

/// Sorted index over the committed rows.
pub(crate) struct Index<T, K, Id, Cmp, Flt>
where
    Cmp: Fn(&T, &T) -> Ordering,
{
    pub(crate) col: Collection<T, K, Id, Cmp, Flt>,
    /// Newest commit the index has absorbed.
    pub(crate) absorbed: u64,
}

impl<T, K, Id, Cmp, Flt> Index<T, K, Id, Cmp, Flt>
where
    T: Clone,
    K: Ord + Clone,
    Id: Fn(&T) -> K,
    Cmp: Fn(&T, &T) -> Ordering,
    Flt: Fn(&T) -> bool,
{
    pub(crate) const fn new(get_id: Id, compare: Cmp, filter: Flt) -> Self {
        Self {
            col: Collection::with_filter(get_id, compare, filter),
            absorbed: 0,
        }
    }

    /// Moves the commits of `state` into the index and reports the changes of each to `record`.
    /// Rows that leave the index are added to `removed`, to be dropped outside of locks.
    pub(crate) fn absorb<C: Commit<T, K>, S>(
        &mut self,
        state: &State<T, K, C, S>,
        track: bool,
        removed: &mut Vec<T>,
        mut record: impl FnMut(&C, Changes<CollectionChange<T, K>>),
    ) where
        T: PartialEq,
    {
        for (rev, commit) in state.log(self.absorbed) {
            self.absorbed = *rev;
            let Some(rows) = commit.take() else {
                continue;
            };
            let mut changes = Changes::default();
            if rows.cleared && !self.col.is_empty() {
                removed.extend(self.col.take_all());
                if track {
                    changes.push(CollectionChange::Clear);
                }
            }
            for (id, row) in rows.edits {
                if let Some(row) = row {
                    if track && self.col.get(&id) != Some(&row) {
                        changes.push(CollectionChange::Upsert(row.clone()));
                    }
                    removed.extend(self.col.replace(row));
                } else if let Some(row) = self.col.delete(&id) {
                    removed.push(row);
                    if track {
                        changes.push(CollectionChange::Delete(id));
                    }
                }
            }
            if !changes.as_slice().is_empty() {
                record(commit, changes);
            }
        }
    }

    /// The committed row, without the edits of layers and drafts.
    pub(crate) fn committed_row<C: Commit<T, K>, S>(
        &self,
        state: &State<T, K, C, S>,
        id: &K,
    ) -> Option<T> {
        state
            .pending(self.absorbed)
            .rev()
            .find_map(|commit| commit.read(|rows| rows.row(id).cloned()).flatten())
            .unwrap_or_else(|| self.col.get(id).cloned())
    }

    pub(crate) fn row(&self, view: &Rows<T, K>, id: &K) -> Option<T> {
        view.row(id)
            .cloned()
            .unwrap_or_else(|| self.col.get(id).cloned())
    }

    pub(crate) fn len(&self, view: &Rows<T, K>) -> usize {
        self.count(view, self.col.len(), |_| true)
    }

    pub(crate) fn indexed_len(&self, view: &Rows<T, K>, filter: &dyn Fn(&T) -> bool) -> usize {
        self.count(view, self.col.indexed_len(), filter)
    }

    fn count(&self, view: &Rows<T, K>, below: usize, counts: impl Fn(&T) -> bool) -> usize {
        let now = view.edits.values().flatten().filter(|r| counts(r)).count();
        if view.cleared {
            return now;
        }
        let edited = view.edits.keys().filter_map(|id| self.col.get(id));
        below + now - edited.filter(|r| counts(r)).count()
    }

    pub(crate) fn range(
        &self,
        view: &Rows<T, K>,
        policy: &Policy<'_, T, K>,
        offset: usize,
        limit: usize,
    ) -> Vec<T> {
        if limit == 0 {
            return Vec::new();
        }
        if view.is_empty() {
            return if offset == 0 {
                self.col.top_k(limit)
            } else {
                self.col.range(offset, limit).into_iter().cloned().collect()
            };
        }
        let order = |(ka, a): &(Cow<'_, K>, &T), (kb, b): &(Cow<'_, K>, &T)| {
            (policy.compare)(a, b).then_with(|| ka.cmp(kb))
        };
        let mut edited: Vec<(Cow<'_, K>, &T)> = view
            .edits
            .iter()
            .filter_map(|(id, row)| Some((Cow::Borrowed(id), row.as_ref()?)))
            .filter(|(_, row)| (policy.filter)(row))
            .collect();
        edited.sort_unstable_by(order);
        let mut edited = edited.into_iter().peekable();
        let mut kept = (!view.cleared)
            .then(|| self.col.iter_sorted())
            .into_iter()
            .flatten()
            .map(|row| (Cow::Owned((policy.get_id)(row)), row))
            .filter(|(id, _)| !view.edits.contains_key(id))
            .peekable();
        core::iter::from_fn(|| match (edited.peek(), kept.peek()) {
            (Some(a), Some(b)) if order(a, b).is_gt() => kept.next(),
            (Some(_), _) => edited.next(),
            (None, _) => kept.next(),
        })
        .skip(offset)
        .take(limit)
        .map(|(_, row)| row.clone())
        .collect()
    }
}
