//! Evaluate user callbacks before editing the live index. Cached numeric ranks let the
//! incremental index perform its comparisons while all user code is detached.
use alloc::{collections::BTreeMap, rc::Rc, vec::Vec};
use core::{cell::RefCell, cmp::Ordering};
use zwire_collections::{Collection, ItemFilter, TopKViewId};

#[derive(Clone)]
pub(super) struct Row<T, K> {
    pub(super) item: Rc<T>,
    pub(super) id: K,
    pub(super) rank: u128,
    pub(super) indexed: bool,
}

#[derive(Clone)]
pub(super) struct RowDelta<T, K> {
    pub(super) old: Option<Row<T, K>>,
    pub(super) displaced: Option<Row<T, K>>,
    pub(super) new: Option<Row<T, K>>,
}

pub(super) enum BulkOutcome<T, K> {
    Aborted,
    Incremental(Vec<RowDelta<T, K>>),
    Rebuilt,
}

enum RankGap {
    Existing(u128),
    Between(u128, u128),
    Stale,
}

pub(super) type Rows<T, K> = Collection<
    Row<T, K>,
    K,
    fn(&Row<T, K>) -> K,
    fn(&Row<T, K>, &Row<T, K>) -> Ordering,
    fn(&Row<T, K>) -> bool,
>;
type Compare<T> = Rc<dyn Fn(&T, &T) -> Ordering>;
type Filter<T> = Rc<dyn Fn(&T) -> bool>;

pub(super) struct Index<T, K> {
    pub(super) data: RefCell<Rows<T, K>>,
    id: Rc<dyn Fn(&T) -> K>,
    order: RefCell<(Compare<T>, Filter<T>)>,
}

fn empty<T, K: Ord + Clone>() -> Rows<T, K> {
    Collection::with_filter(
        |r: &Row<T, K>| r.id.clone(),
        |a, b| a.rank.cmp(&b.rank),
        |r| r.indexed,
    )
}

impl<T: Clone + 'static, K: Ord + Clone + 'static> Index<T, K> {
    pub(super) fn new(
        id: impl Fn(&T) -> K + 'static,
        cmp: impl Fn(&T, &T) -> Ordering + 'static,
        filter: impl ItemFilter<T> + 'static,
    ) -> Self {
        Self {
            data: RefCell::new(empty()),
            id: Rc::new(id),
            order: RefCell::new((Rc::new(cmp), Rc::new(move |r| filter.matches(r)))),
        }
    }

    pub(super) fn window(&self, offset: usize, limit: usize) -> Vec<T> {
        let values: Vec<_> = self
            .data
            .borrow()
            .range(offset, limit)
            .into_iter()
            .map(|r| Rc::clone(&r.item))
            .collect();
        values.into_iter().map(|v| (*v).clone()).collect()
    }

    /// Every row, also those that the filter leaves out.
    #[cfg(feature = "protocol")]
    pub(super) fn all(&self) -> Vec<Rc<T>> {
        let data = self.data.borrow();
        data.iter_all().map(|r| Rc::clone(&r.item)).collect()
    }

    /// Block-chunked detached scan returning top `k` items matching `filter` plus the K-th
    /// `(rank, id)` boundary. Releases the `RefCell` borrow before invoking `filter`.
    pub(super) fn filtered_snapshot(
        &self,
        k: usize,
        filter: &dyn Fn(&T) -> bool,
    ) -> (Vec<T>, Option<(u128, K)>) {
        if k == 0 {
            return (Vec::new(), None);
        }
        let mut out = Vec::with_capacity(k.min(64));
        let mut boundary = None;
        let mut block_idx = 0usize;
        loop {
            let chunk: Vec<(Rc<T>, u128, K)> = {
                let col = self.data.borrow();
                if block_idx >= col.block_count() {
                    break;
                }
                col.block_rows(block_idx)
                    .map(|r| (Rc::clone(&r.item), r.rank, r.id.clone()))
                    .collect()
            };
            block_idx += 1;
            for (item, rank, id) in chunk {
                if filter(&item) {
                    out.push((*item).clone());
                    if out.len() == k {
                        boundary = Some((rank, id));
                        return (out, boundary);
                    }
                }
            }
        }
        (out, boundary)
    }

    pub(super) fn clear(&self) {
        let previous = self.data.borrow_mut().replace_contents(empty());
        drop(previous);
    }

    pub(super) fn get(&self, id: &K) -> Option<T> {
        let item = self.data.borrow().get(id).map(|r| Rc::clone(&r.item))?;
        Some((*item).clone())
    }

    #[cfg(feature = "protocol")]
    pub(super) fn id_of(&self, item: &T) -> K {
        (self.id)(item)
    }

    pub(super) fn materialize(&self, view: TopKViewId, refresh: bool) -> Option<Vec<T>> {
        if refresh && !self.data.borrow_mut().sync_view(view) {
            return None;
        }
        Some(self.data.borrow().view_mapped(view, |r| (*r.item).clone()))
    }

    fn snapshot(&self) -> BTreeMap<K, Row<T, K>> {
        self.data
            .borrow()
            .values_by_key()
            .map(|row| (row.id.clone(), row.clone()))
            .collect()
    }

    /// Orders the row at `pos` of `leaf` against `row`, with the rank to reuse if it is the same
    /// row. `None` if the index is no longer at `version`.
    fn probe(
        &self,
        (leaf, pos): (usize, usize),
        row: &Row<T, K>,
        compare: &Compare<T>,
        version: u64,
    ) -> Option<(Ordering, u128)> {
        let item = Rc::clone(&self.data.borrow().block_row(leaf, pos)?.item);
        let by_value = compare(&item, &row.item);
        let col = self.data.borrow();
        if col.version() != version {
            return None;
        }
        let at = col.block_row(leaf, pos)?;
        Some((by_value.then_with(|| at.id.cmp(&row.id)), at.rank))
    }

    /// Look up the rank gap `(low, high)` between adjacent indexed rows, releasing each borrow
    /// before comparisons.
    fn rank_gap(&self, row: &Row<T, K>, compare: &Compare<T>, version: u64) -> RankGap {
        let mut lo = 0;
        let mut hi = self.data.borrow().block_count();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.probe((mid, 0), row, compare, version) {
                None => return RankGap::Stale,
                Some((Ordering::Equal, rank)) => return RankGap::Existing(rank),
                Some((Ordering::Less, _)) => lo = mid + 1,
                Some((Ordering::Greater, _)) => hi = mid,
            }
        }
        let leaf = lo.saturating_sub(1);
        let mut lo = 0;
        let mut hi = self.data.borrow().block_rows(leaf).len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.probe((leaf, mid), row, compare, version) {
                None => return RankGap::Stale,
                Some((Ordering::Equal, rank)) => return RankGap::Existing(rank),
                Some((Ordering::Less, _)) => lo = mid + 1,
                Some((Ordering::Greater, _)) => hi = mid,
            }
        }
        let col = self.data.borrow();
        if col.version() != version {
            return RankGap::Stale;
        }
        let low = lo
            .checked_sub(1)
            .and_then(|i| col.block_row(leaf, i))
            .map_or(0, |r| r.rank);
        let high = col
            .block_row(leaf, lo)
            .or_else(|| col.block_row(leaf + 1, 0))
            .map_or(u128::MAX, |r| r.rank);
        RankGap::Between(low, high)
    }

    #[inline]
    fn assign_single_gap_rank(low: u128, high: u128) -> Option<u128> {
        let gap = high.checked_sub(low)?;
        if gap < 2 {
            return None;
        }
        let half = gap / 2;
        let stride = (1u128 << 64).min(half);
        let r = if low == 0 && high == u128::MAX {
            half
        } else if low == 0 {
            high - stride
        } else if high == u128::MAX {
            low + stride
        } else {
            low + half
        };
        Some(r)
    }

    fn assign_gap_ranks(low: u128, high: u128, count: usize) -> Option<Vec<u128>> {
        if count == 1 {
            return Self::assign_single_gap_rank(low, high).map(|r| alloc::vec![r]);
        }
        let gap = high.checked_sub(low)?;
        let slots = (count as u128) + 1;
        if gap < slots {
            return None;
        }
        let step = gap / slots;
        let mut out = Vec::with_capacity(count);
        for i in 1..=count {
            out.push(low + step * (i as u128));
        }
        Some(out)
    }

    fn rank(&self, row: &Row<T, K>, compare: &Compare<T>, version: u64) -> Option<u128> {
        match self.rank_gap(row, compare, version) {
            RankGap::Existing(r) => Some(r),
            RankGap::Between(low, high) => Self::assign_single_gap_rank(low, high),
            RankGap::Stale => None,
        }
    }

    fn sorted(rows: BTreeMap<K, Row<T, K>>, compare: &Compare<T>) -> Rows<T, K> {
        let mut rows: Vec<_> = rows.into_values().collect();
        rows.sort_unstable_by(|a, b| match (a.indexed, b.indexed) {
            (true, true) => compare(&a.item, &b.item).then_with(|| a.id.cmp(&b.id)),
            _ => b.indexed.cmp(&a.indexed),
        });
        let step = u128::MAX / (rows.len() as u128 + 1);
        for (i, r) in rows.iter_mut().enumerate() {
            r.rank = step * (i as u128 + 1);
        }
        let mut next = empty();
        next.upsert_many(rows);
        next
    }

    pub(super) fn put(
        &self,
        item: T,
        old_id: Option<&K>,
        version: u64,
        need_delta: bool,
    ) -> Option<(Option<RowDelta<T, K>>, bool)> {
        let (cmp, filter) = self.order.borrow().clone();
        let mut row = Row {
            id: (self.id)(&item),
            indexed: filter(&item),
            item: Rc::new(item),
            rank: 0,
        };
        if self.data.borrow().version() != version {
            return None;
        }
        let rank = if row.indexed {
            self.rank(&row, &cmp, version)
        } else {
            Some(0)
        };
        if self.data.borrow().version() != version {
            return None;
        }
        if let Some(rank) = rank {
            row.rank = rank;
            let delta = if need_delta {
                let (old_target, old_migrated) = {
                    let col = self.data.borrow();
                    let old_t = col.get(&row.id).cloned();
                    let old_m = old_id
                        .filter(|&o| o != &row.id)
                        .and_then(|o| col.get(o).cloned());
                    (old_t, old_m)
                };
                Some(RowDelta {
                    old: old_migrated.or_else(|| old_target.clone()),
                    displaced: if old_id.is_some_and(|o| o != &row.id) {
                        old_target
                    } else {
                        None
                    },
                    new: Some(row.clone()),
                })
            } else {
                None
            };
            let mut col = self.data.borrow_mut();
            let removed = if let Some(old) = old_id
                && old != &row.id
            {
                col.delete(old)
            } else {
                None
            };
            let displaced = col.replace(row);
            drop(col);
            drop((removed, displaced));
            Some((delta, false))
        } else {
            // Repeated insertions between the same neighbors can exhaust their numeric gap.
            let mut rows = self.snapshot();
            let old_row = if need_delta {
                old_id
                    .and_then(|old| rows.remove(old))
                    .or_else(|| rows.get(&row.id).cloned())
            } else {
                if let Some(old) = old_id {
                    rows.remove(old);
                }
                None
            };
            let new_meta = need_delta.then(|| row.clone());
            rows.insert(row.id.clone(), row);
            let next = Self::sorted(rows, &cmp);
            if self.data.borrow().version() != version {
                return None;
            }
            let previous = self.data.borrow_mut().replace_contents(next);
            drop(previous);
            let delta = need_delta.then(|| RowDelta {
                old: old_row,
                displaced: None,
                new: new_meta,
            });
            Some((delta, true))
        }
    }

    pub(super) fn delete(&self, id: &K) -> Option<(T, RowDelta<T, K>)> {
        let removed = self.data.borrow_mut().delete(id)?;
        let delta = RowDelta {
            old: Some(removed.clone()),
            displaced: None,
            new: None,
        };
        let value = Rc::unwrap_or_clone(removed.item);
        Some((value, delta))
    }

    pub(super) fn bulk(&self, items: Vec<T>) -> BulkOutcome<T, K> {
        let (version, current_len) = {
            let col = self.data.borrow();
            (col.version(), col.len())
        };
        let (compare, filter) = self.order.borrow().clone();

        // Small incremental batch on non-empty index: compute ranks detached and apply via
        // `upsert_many` to avoid O(N log N) rebuild and preserve O(1) Top-K boundary pruning.
        if current_len > 0 && items.len() <= 32.max(current_len / 8) {
            let mut dedup: BTreeMap<K, Row<T, K>> = BTreeMap::new();
            for item in items {
                let id = (self.id)(&item);
                let indexed = filter(&item);
                dedup.insert(
                    id.clone(),
                    Row {
                        id,
                        indexed,
                        item: Rc::new(item),
                        rank: 0,
                    },
                );
            }
            if self.data.borrow().version() != version {
                return BulkOutcome::Aborted;
            }
            let mut indexed_rows = Vec::new();
            let mut unindexed_rows = Vec::new();
            for row in dedup.into_values() {
                if row.indexed {
                    indexed_rows.push(row);
                } else {
                    unindexed_rows.push(row);
                }
            }
            indexed_rows
                .sort_unstable_by(|a, b| compare(&a.item, &b.item).then_with(|| a.id.cmp(&b.id)));
            if self.data.borrow().version() != version {
                return BulkOutcome::Aborted;
            }

            let mut gaps: Vec<(usize, RankGap)> = Vec::with_capacity(indexed_rows.len());
            for (idx, row) in indexed_rows.iter().enumerate() {
                let gap = self.rank_gap(row, &compare, version);
                if matches!(gap, RankGap::Stale) {
                    return BulkOutcome::Aborted;
                }
                gaps.push((idx, gap));
            }

            let mut needs_rebuild = false;
            let mut i = 0;
            while i < gaps.len() {
                match gaps[i].1 {
                    RankGap::Existing(r) => {
                        indexed_rows[gaps[i].0].rank = r;
                        i += 1;
                    }
                    RankGap::Between(low, high) => {
                        let start = i;
                        while i < gaps.len()
                            && matches!(gaps[i].1, RankGap::Between(l, h) if l == low && h == high)
                        {
                            i += 1;
                        }
                        let run = i - start;
                        if run == 1 {
                            if let Some(r) = Self::assign_single_gap_rank(low, high) {
                                indexed_rows[gaps[start].0].rank = r;
                            } else {
                                needs_rebuild = true;
                                break;
                            }
                        } else if let Some(ranks) = Self::assign_gap_ranks(low, high, run) {
                            for (slot, r) in gaps[start..i].iter().zip(ranks) {
                                indexed_rows[slot.0].rank = r;
                            }
                        } else {
                            needs_rebuild = true;
                            break;
                        }
                    }
                    RankGap::Stale => return BulkOutcome::Aborted,
                }
            }

            if !needs_rebuild {
                let mut prepared = indexed_rows;
                prepared.extend(unindexed_rows);
                let deltas: Vec<RowDelta<T, K>> = {
                    let col = self.data.borrow();
                    if col.version() != version {
                        return BulkOutcome::Aborted;
                    }
                    prepared
                        .iter()
                        .map(|r| RowDelta {
                            old: col.get(&r.id).cloned(),
                            displaced: None,
                            new: Some(r.clone()),
                        })
                        .collect()
                };
                let displaced = self.data.borrow_mut().replace_many(prepared);
                drop(displaced);
                return BulkOutcome::Incremental(deltas);
            }

            // Gap exhausted: fall through to full sorted rebuild using already-extracted rows.
            let mut rows = self.snapshot();
            for row in indexed_rows.into_iter().chain(unindexed_rows) {
                rows.insert(row.id.clone(), row);
            }
            let next = Self::sorted(rows, &compare);
            if self.data.borrow().version() != version {
                return BulkOutcome::Aborted;
            }
            let previous = self.data.borrow_mut().replace_contents(next);
            drop(previous);
            return BulkOutcome::Rebuilt;
        }

        let mut rows = self.snapshot();
        for item in items {
            let id = (self.id)(&item);
            rows.insert(
                id.clone(),
                Row {
                    id,
                    indexed: filter(&item),
                    item: Rc::new(item),
                    rank: 0,
                },
            );
        }
        let next = Self::sorted(rows, &compare);
        if self.data.borrow().version() != version {
            return BulkOutcome::Aborted;
        }
        let previous = self.data.borrow_mut().replace_contents(next);
        drop(previous);
        BulkOutcome::Rebuilt
    }

    pub(super) fn reorder(
        &self,
        compare: impl Fn(&T, &T) -> Ordering + 'static,
        filter: impl ItemFilter<T> + 'static,
    ) -> bool {
        let version = self.data.borrow().version();
        let compare: Compare<T> = Rc::new(compare);
        let filter: Filter<T> = Rc::new(move |r| filter.matches(r));
        let mut rows = self.snapshot();
        for row in rows.values_mut() {
            row.indexed = filter(&row.item);
        }
        let next = Self::sorted(rows, &compare);
        if self.data.borrow().version() != version {
            return false;
        }
        self.order.replace((compare, filter));
        let previous = self.data.borrow_mut().replace_contents(next);
        drop(previous);
        true
    }
}
