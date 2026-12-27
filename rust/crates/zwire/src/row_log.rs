//! Shared core of the transactional collections.
//!
//! The atom of a collection holds the truth: which committed edits are in effect, plus the rows
//! changed by optimistic layers or a draft. The scope thus treats rows like any other value: a
//! failed settlement restores them, layers rebase over them, and one publication commits them
//! together with other atoms. The sorted index only absorbs edits that can no longer be rolled
//! back. Until it has, readers look at the edits first, so it makes no difference to them when
//! that happens.
//!
//! A reader sees the index through a stack of [`Overlay`]s. Looking up a row or counting them
//! clones no row but the result.
use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::cmp::Ordering;

use zwire_collections::Collection;

use crate::CollectionChange;
use crate::change_feed::Changes;

/// Rows a commit displaced, usually none or one, to be dropped outside of locks.
pub(crate) type Removed<T> = Changes<T>;

/// User callbacks that define a collection's keys and order.
pub(crate) struct Policy<'a, T, K> {
    pub(crate) get_id: &'a dyn Fn(&T) -> K,
    pub(crate) compare: &'a dyn Fn(&T, &T) -> Ordering,
    pub(crate) filter: &'a dyn Fn(&T) -> bool,
}

/// Value of a collection's atom. `L` holds what a thread-safe collection needs besides, and `S` the
/// part of `rows` a draft staged.
pub(crate) struct State<T, K: Ord, L, S = ()> {
    /// Revision of the newest commit that is in effect.
    pub(crate) rev: u64,
    pub(crate) log: L,
    /// Edits on top of the committed rows, made by optimistic layers and drafts.
    pub(crate) rows: Rows<T, K>,
    /// The part of `rows` a draft made itself, which is all that its commit applies.
    pub(crate) staged: Option<S>,
}

impl<T, K: Ord, L, S> State<T, K, L, S> {
    pub(crate) const fn committed(rev: u64, log: L) -> Self {
        Self {
            rev,
            log,
            rows: Rows {
                cleared: false,
                edits: BTreeMap::new(),
            },
            staged: None,
        }
    }
}

impl<T: Clone, K: Ord + Clone, L: Clone, S: Clone> Clone for State<T, K, L, S> {
    fn clone(&self) -> Self {
        Self {
            rev: self.rev,
            log: self.log.clone(),
            rows: self.rows.clone(),
            staged: self.staged.clone(),
        }
    }
}

impl<T: PartialEq, K: Ord, L, S: PartialEq> PartialEq for State<T, K, L, S> {
    fn eq(&self, other: &Self) -> bool {
        self.rev == other.rev && self.rows == other.rows && self.staged == other.staged
    }
}

/// Number of rows, and of those that pass the filter.
#[derive(Clone, Copy, Default)]
pub(crate) struct Counts {
    pub(crate) all: usize,
    pub(crate) indexed: usize,
}

impl Counts {
    /// Replaces one row in the counts.
    fn swap<T>(&mut self, before: Option<&T>, after: Option<&T>, filter: &dyn Fn(&T) -> bool) {
        if let Some(row) = after {
            self.all += 1;
            self.indexed += usize::from(filter(row));
        }
        if let Some(row) = before {
            self.all -= 1;
            self.indexed -= usize::from(filter(row));
        }
    }
}

/// A row as an edit left it.
pub(crate) enum Edited<'a, T> {
    Row(&'a T),
    Deleted,
}

impl<'a, T> Edited<'a, T> {
    fn new(row: Option<&'a T>) -> Self {
        row.map_or(Self::Deleted, Self::Row)
    }

    pub(crate) const fn row(self) -> Option<&'a T> {
        match self {
            Self::Row(row) => Some(row),
            Self::Deleted => None,
        }
    }
}

/// Edited rows that hide those below.
pub(crate) trait Overlay<T, K: Ord> {
    /// The row as the edits leave it, or `None` if they do not touch it.
    fn row(&self, id: &K) -> Option<Edited<'_, T>>;
    fn is_empty(&self) -> bool;
    /// Whether every row below is deleted.
    fn cleared(&self) -> bool;
    /// Keys of the rows that may be edited.
    #[cfg(feature = "protocol")]
    fn keys<'a>(&'a self) -> Box<dyn Iterator<Item = &'a K> + 'a>;
    /// Edited rows that pass the filter, in order.
    fn sorted<'a>(&'a self, policy: &Policy<'_, T, K>) -> Box<dyn Iterator<Item = &'a T> + 'a>;
    /// Counts the rows seen through the edits, given those `below`.
    fn count<'b>(
        &self,
        below: Counts,
        row_below: &dyn Fn(&K) -> Option<&'b T>,
        filter: &dyn Fn(&T) -> bool,
    ) -> Counts
    where
        T: 'b;
}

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

impl<T, K: Ord> Rows<T, K> {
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

impl<T, K: Ord + Clone> Overlay<T, K> for Rows<T, K> {
    fn row(&self, id: &K) -> Option<Edited<'_, T>> {
        match self.edits.get(id) {
            Some(row) => Some(Edited::new(row.as_ref())),
            None => self.cleared.then_some(Edited::Deleted),
        }
    }

    fn is_empty(&self) -> bool {
        !self.cleared && self.edits.is_empty()
    }

    fn cleared(&self) -> bool {
        self.cleared
    }

    #[cfg(feature = "protocol")]
    fn keys<'a>(&'a self) -> Box<dyn Iterator<Item = &'a K> + 'a> {
        Box::new(self.edits.keys())
    }

    fn sorted<'a>(&'a self, policy: &Policy<'_, T, K>) -> Box<dyn Iterator<Item = &'a T> + 'a> {
        let rows = self
            .edits
            .iter()
            .filter_map(|(id, row)| Some((id, row.as_ref()?)));
        let mut rows: Vec<(&K, &T)> = rows.filter(|(_, row)| (policy.filter)(row)).collect();
        rows.sort_unstable_by(|(ka, a), (kb, b)| (policy.compare)(a, b).then_with(|| ka.cmp(kb)));
        Box::new(rows.into_iter().map(|(_, row)| row))
    }

    fn count<'b>(
        &self,
        below: Counts,
        row_below: &dyn Fn(&K) -> Option<&'b T>,
        filter: &dyn Fn(&T) -> bool,
    ) -> Counts
    where
        T: 'b,
    {
        let mut counts = if self.cleared {
            Counts::default()
        } else {
            below
        };
        for (id, row) in &self.edits {
            let before = if self.cleared { None } else { row_below(id) };
            counts.swap(before, row.as_ref(), filter);
        }
        counts
    }
}

/// One entry of a [`Journal`].
struct Entry<K, S> {
    rev: u64,
    source: S,
    cleared: bool,
    keys: Vec<K>,
    /// Counts of the rows seen after this commit, once somebody asked.
    counts: Option<Counts>,
}

/// Every edit of one row, by revision.
type Versions<T> = Vec<(u64, Option<T>)>;

/// Commits of one transaction, in order, which readers can see at any revision.
///
/// Appending, looking up a row, and counting take logarithmic time however many commits there
/// are. `C` is a sorted collection of the edited rows, which is only kept once somebody reads a
/// range, and then follows the commits.
pub(crate) struct Journal<T, K: Ord, S, C> {
    commits: Vec<Entry<K, S>>,
    rows: BTreeMap<K, Versions<T>>,
    /// Revisions that deleted every row before applying their edits.
    clears: Vec<u64>,
    /// The edited rows at a revision.
    sorted: Option<(u64, C)>,
}

impl<T, K: Ord, S, C> Default for Journal<T, K, S, C> {
    fn default() -> Self {
        Self {
            commits: Vec::new(),
            rows: BTreeMap::new(),
            clears: Vec::new(),
            sorted: None,
        }
    }
}

/// Finds the last entry of a sorted list that is not newer than `rev`.
fn up_to<E>(list: &[E], rev: u64, rev_of: impl Fn(&E) -> u64) -> Option<&E> {
    list[..list.partition_point(|entry| rev_of(entry) <= rev)].last()
}

impl<T: Clone, K: Ord + Clone, S, Id, Cmp, Flt> Journal<T, K, S, Collection<T, K, Id, Cmp, Flt>>
where
    Id: Fn(&T) -> K,
    Cmp: Fn(&T, &T) -> Ordering,
    Flt: Fn(&T) -> bool,
{
    pub(crate) const fn is_empty(&self) -> bool {
        self.commits.is_empty()
    }

    /// Revision of the newest commit, including rolled back ones.
    pub(crate) fn last_rev(&self) -> u64 {
        self.commits.last().map_or(0, |commit| commit.rev)
    }

    /// Adds a commit after those up to `base`. Newer ones have been rolled back and are removed.
    /// Rows that are not needed anymore go to `removed`, to be dropped outside of locks.
    pub(crate) fn append(
        &mut self,
        base: u64,
        rev: u64,
        source: S,
        rows: Rows<T, K>,
        removed: &mut Removed<T>,
    ) {
        self.truncate(base, removed);
        if rows.cleared {
            self.clears.push(rev);
        }
        let mut keys = Vec::with_capacity(rows.edits.len());
        for (id, row) in rows.edits {
            if let Some(versions) = self.rows.get_mut(&id) {
                versions.push((rev, row));
            } else {
                self.rows.insert(id.clone(), alloc::vec![(rev, row)]);
            }
            keys.push(id);
        }
        self.commits.push(Entry {
            rev,
            source,
            cleared: rows.cleared,
            keys,
            counts: None,
        });
    }

    fn truncate(&mut self, base: u64, removed: &mut Removed<T>) {
        if self.last_rev() <= base {
            return;
        }
        if self.sorted.as_ref().is_some_and(|(rev, _)| *rev > base) {
            self.sort_at(base, removed);
        }
        while let Some(commit) = self.commits.pop_if(|commit| commit.rev > base) {
            for id in &commit.keys {
                if let Some(versions) = self.rows.get_mut(id) {
                    let newer = versions.extract_if(.., |(rev, _)| *rev > base);
                    removed.extend(newer.filter_map(|(_, row)| row));
                    if versions.is_empty() {
                        self.rows.remove(id);
                    }
                }
            }
        }
        while self.clears.pop_if(|rev| *rev > base).is_some() {}
    }

    /// Edited row at `rev`: see [`Overlay::row`].
    pub(crate) fn row_at(&self, rev: u64, id: &K) -> Option<Edited<'_, T>> {
        let clear = up_to(&self.clears, rev, |clear| *clear).copied();
        let version = self
            .rows
            .get(id)
            .and_then(|versions| up_to(versions, rev, |v| v.0));
        match version {
            Some((at, row)) if clear.is_none_or(|clear| clear <= *at) => {
                Some(Edited::new(row.as_ref()))
            }
            _ => clear.map(|_| Edited::Deleted),
        }
    }

    /// Prepares the counts at `rev` for [`At`], given the rows below.
    pub(crate) fn count_at<'b>(
        &mut self,
        rev: u64,
        below: Counts,
        row_below: &dyn Fn(&K) -> Option<&'b T>,
        filter: &dyn Fn(&T) -> bool,
    ) where
        T: 'b,
    {
        let end = self.commits.partition_point(|commit| commit.rev <= rev);
        let known = self.commits[..end].iter().rposition(|c| c.counts.is_some());
        let mut counts = known
            .and_then(|at| self.commits[at].counts)
            .unwrap_or(below);
        for at in known.map_or(0, |at| at + 1)..end {
            let commit = &self.commits[at];
            if commit.cleared {
                counts = Counts::default();
            }
            for id in &commit.keys {
                let before = if commit.cleared {
                    None
                } else {
                    let edited = self.row_at(commit.rev - 1, id);
                    edited.map_or_else(|| row_below(id), Edited::row)
                };
                let after = self.row_at(commit.rev, id).and_then(Edited::row);
                counts.swap(before, after, filter);
            }
            self.commits[at].counts = Some(counts);
        }
    }

    /// Forgets the counts, because the rows below have changed.
    #[cfg(feature = "sync")]
    pub(crate) fn forget_counts(&mut self) {
        for commit in &mut self.commits {
            commit.counts = None;
        }
    }

    /// Prepares the sorted rows at `rev` for [`At`]. `create` makes an empty collection.
    pub(crate) fn prepare_sorted(
        &mut self,
        rev: u64,
        create: impl FnOnce() -> Collection<T, K, Id, Cmp, Flt>,
        removed: &mut Removed<T>,
    ) {
        if self.sorted.is_none() {
            self.sorted = Some((0, create()));
        }
        self.sort_at(rev, removed);
    }

    /// Moves the sorted rows forward or back to `rev`.
    fn sort_at(&mut self, rev: u64, removed: &mut Removed<T>) {
        let Some((from, mut col)) = self.sorted.take() else {
            return;
        };
        let (low, high) = (from.min(rev), from.max(rev));
        let start = self.commits.partition_point(|commit| commit.rev <= low);
        let end = self.commits.partition_point(|commit| commit.rev <= high);
        let mut update = |id: &K| match self.row_at(rev, id).and_then(Edited::row) {
            Some(row) => removed.extend(col.replace(row.clone())),
            None => removed.extend(col.delete(id)),
        };
        if self.commits[start..end].iter().any(|commit| commit.cleared) {
            // Rare enough to look at every row again.
            self.rows.keys().for_each(&mut update);
        } else {
            let changed = self.commits[start..end]
                .iter()
                .flat_map(|commit| &commit.keys);
            changed.for_each(&mut update);
        }
        self.sorted = Some((rev, col));
    }

    /// Takes the commits up to `rev` out, oldest first, and passes their rows to `each`. What is
    /// left in the journal afterwards is only fit to be dropped, outside of locks.
    pub(crate) fn take_commits(&mut self, rev: u64, mut each: impl FnMut(u64, S, Rows<T, K>)) {
        for commit in core::mem::take(&mut self.commits) {
            if commit.rev > rev {
                break;
            }
            let rows = &mut self.rows;
            let take = |id: K| {
                let versions = rows.get_mut(&id)?;
                let at = versions.binary_search_by_key(&commit.rev, |v| v.0).ok()?;
                Some((id, versions[at].1.take()))
            };
            let edits = commit.keys.into_iter().filter_map(take).collect();
            let rows = Rows {
                cleared: commit.cleared,
                edits,
            };
            each(commit.rev, commit.source, rows);
        }
    }

    /// What readers see at `rev`.
    pub(crate) const fn at(&self, rev: u64) -> At<'_, T, K, S, Collection<T, K, Id, Cmp, Flt>> {
        At { journal: self, rev }
    }
}

/// A [`Journal`] at one revision. Counting and sorting must have been prepared for it.
pub(crate) struct At<'a, T, K: Ord, S, C> {
    journal: &'a Journal<T, K, S, C>,
    rev: u64,
}

impl<T: Clone, K: Ord + Clone, S, Id, Cmp, Flt> Overlay<T, K>
    for At<'_, T, K, S, Collection<T, K, Id, Cmp, Flt>>
where
    Id: Fn(&T) -> K,
    Cmp: Fn(&T, &T) -> Ordering,
    Flt: Fn(&T) -> bool,
{
    fn row(&self, id: &K) -> Option<Edited<'_, T>> {
        self.journal.row_at(self.rev, id)
    }

    fn is_empty(&self) -> bool {
        up_to(&self.journal.commits, self.rev, |commit| commit.rev).is_none()
    }

    fn cleared(&self) -> bool {
        up_to(&self.journal.clears, self.rev, |clear| *clear).is_some()
    }

    #[cfg(feature = "protocol")]
    fn keys<'a>(&'a self) -> Box<dyn Iterator<Item = &'a K> + 'a> {
        Box::new(self.journal.rows.keys())
    }

    fn sorted<'a>(&'a self, _: &Policy<'_, T, K>) -> Box<dyn Iterator<Item = &'a T> + 'a> {
        let sorted = self.journal.sorted.iter();
        Box::new(sorted.flat_map(|(_, col)| col.iter_sorted()))
    }

    fn count<'b>(
        &self,
        below: Counts,
        _: &dyn Fn(&K) -> Option<&'b T>,
        _: &dyn Fn(&T) -> bool,
    ) -> Counts
    where
        T: 'b,
    {
        let last = up_to(&self.journal.commits, self.rev, |commit| commit.rev);
        last.and_then(|commit| commit.counts).unwrap_or(below)
    }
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
    pub(crate) const fn new(col: Collection<T, K, Id, Cmp, Flt>) -> Self {
        Self { col, absorbed: 0 }
    }

    /// Applies a commit for good and returns its changes if `track` is set. Rows that leave the
    /// index are added to `removed`, to be dropped outside of locks.
    pub(crate) fn absorb(
        &mut self,
        rev: u64,
        rows: Rows<T, K>,
        track: bool,
        removed: &mut Removed<T>,
    ) -> Changes<CollectionChange<T, K>>
    where
        T: PartialEq,
    {
        self.absorbed = rev;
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
        changes
    }

    pub(crate) fn counts(&self) -> Counts {
        Counts {
            all: self.col.len(),
            indexed: self.col.indexed_len(),
        }
    }

    /// The row seen through `overlays`, listed from bottom to top.
    pub(crate) fn row<'a>(&'a self, overlays: &[&'a dyn Overlay<T, K>], id: &K) -> Option<&'a T> {
        let edited = overlays.iter().rev().find_map(|overlay| overlay.row(id));
        edited.map_or_else(|| self.col.get(id), Edited::row)
    }

    pub(crate) fn count(
        &self,
        overlays: &[&dyn Overlay<T, K>],
        filter: &dyn Fn(&T) -> bool,
    ) -> Counts {
        let mut counts = self.counts();
        for (at, overlay) in overlays.iter().enumerate() {
            if !overlay.is_empty() {
                counts = overlay.count(counts, &|id| self.row(&overlays[..at], id), filter);
            }
        }
        counts
    }

    /// Every row seen through `overlays`: the ones that pass the filter in order, then the others
    /// by key.
    #[cfg(feature = "protocol")]
    pub(crate) fn all(&self, overlays: &[&dyn Overlay<T, K>], policy: &Policy<'_, T, K>) -> Vec<T> {
        if overlays.iter().all(|overlay| overlay.is_empty()) {
            return self.col.iter_all().cloned().collect();
        }
        let mut rows = self.range(overlays, policy, 0, usize::MAX);
        let mut keys: alloc::collections::BTreeSet<K> = overlays
            .iter()
            .flat_map(|overlay| overlay.keys())
            .cloned()
            .collect();
        let others = self.col.iter_all().skip(self.col.indexed_len());
        keys.extend(others.map(policy.get_id));
        let hidden = keys.iter().filter_map(|id| self.row(overlays, id));
        rows.extend(hidden.filter(|row| !(policy.filter)(row)).cloned());
        rows
    }

    pub(crate) fn range(
        &self,
        overlays: &[&dyn Overlay<T, K>],
        policy: &Policy<'_, T, K>,
        offset: usize,
        limit: usize,
    ) -> Vec<T> {
        if limit == 0 {
            return Vec::new();
        }
        if overlays.iter().all(|overlay| overlay.is_empty()) {
            return if offset == 0 {
                self.col.top_k(limit)
            } else {
                self.col.range(offset, limit).into_iter().cloned().collect()
            };
        }
        // Merges the index and the overlays, leaving out of each what a higher one hides. That is
        // only checked once a row is next, or every read would skip all edited rows of the index.
        let mut sources = Vec::with_capacity(overlays.len() + 1);
        for at in 0..=overlays.len() {
            let above = &overlays[at..];
            if above.iter().any(|overlay| overlay.cleared()) {
                continue;
            }
            let rows: Box<dyn Iterator<Item = &T> + '_> = match at.checked_sub(1) {
                Some(own) => overlays[own].sorted(policy),
                None => Box::new(self.col.iter_sorted()),
            };
            let rows = rows.map(|row| ((policy.get_id)(row), row));
            sources.push((above, rows.peekable()));
        }
        core::iter::from_fn(|| {
            loop {
                let mut first: Option<(usize, &K, &T)> = None;
                for (at, (_, rows)) in sources.iter_mut().enumerate() {
                    if let Some((id, row)) = rows.peek()
                        && first.is_none_or(|(_, first_id, first_row)| {
                            (policy.compare)(row, first_row)
                                .then_with(|| id.cmp(first_id))
                                .is_lt()
                        })
                    {
                        first = Some((at, id, row));
                    }
                }
                let at = first?.0;
                let (above, rows) = &mut sources[at];
                let (id, row) = rows.next()?;
                if above.iter().all(|overlay| overlay.row(&id).is_none()) {
                    return Some(row);
                }
            }
        })
        .skip(offset)
        .take(limit)
        .cloned()
        .collect()
    }
}
