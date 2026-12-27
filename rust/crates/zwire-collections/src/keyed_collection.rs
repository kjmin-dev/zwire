use alloc::collections::btree_map::Entry as MapEntry;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::marker::PhantomData;
use core::num::NonZeroU64;

use crate::collection::{AcceptAll, ItemFilter, TopKViewId};

struct Entry<T, K> {
    key: K,
    value: T,
    rev: NonZeroU64,
}

struct TopKWatch<K, S> {
    generation: u32,
    k: usize,
    /// Cached `(slot_idx, entry_rev)` pairs for exact membership + payload change detection.
    slots: Vec<(u32, NonZeroU64)>,
    /// Cached `(sort_key, key)` of the K-th item when `slots.len() == k`, for `O(1)` boundary
    /// pruning without arena indirection.
    boundary: Option<(S, K)>,
    dirty: bool,
    version: u64,
}

#[inline]
fn next_nonzero_rev(next_rev: &mut u64) -> NonZeroU64 {
    *next_rev = next_rev.wrapping_add(1).max(1);
    NonZeroU64::new(*next_rev).expect("nonzero rev")
}

#[inline]
fn alloc_slot_parts<T, K>(
    entries: &mut Vec<Option<Entry<T, K>>>,
    free_slots: &mut Vec<u32>,
    next_rev: &mut u64,
    key: K,
    value: T,
) -> u32 {
    let entry = Entry {
        key,
        value,
        rev: next_nonzero_rev(next_rev),
    };
    if let Some(slot) = free_slots.pop() {
        entries[slot as usize] = Some(entry);
        slot
    } else {
        let slot = entries.len() as u32;
        entries.push(Some(entry));
        slot
    }
}

#[inline]
fn replace_entry_value_parts<T, K>(
    entries: &mut [Option<Entry<T, K>>],
    next_rev: &mut u64,
    slot: u32,
    value: T,
) -> T {
    let rev = next_nonzero_rev(next_rev);
    let entry = entries[slot as usize]
        .as_mut()
        .expect("replacing live slot");
    entry.rev = rev;
    core::mem::replace(&mut entry.value, value)
}

/// Exact incremental filtered + sorted collection backed directly by a `BTreeSet<(S, K, u32)>`
/// ordered index and a slot arena.
///
/// - Stores each `T` once in `entries: Vec<Option<Entry<T, K>>>` with `NonZeroU64` revision
///   niche optimization.
/// - Maintains deterministic total order `(S, K)` via `BTreeSet<(S, K, u32)>`.
/// - Supports `O(log N)` incremental updates and `O(1)` Top-K boundary pruning using cached
///   `(S, K)` boundaries per watched view.
pub struct KeyedCollection<T, K, S, IdFn, SkFn, Flt = AcceptAll> {
    get_id: IdFn,
    sort_key: SkFn,
    filter: Flt,
    entries: Vec<Option<Entry<T, K>>>,
    free_slots: Vec<u32>,
    by_id: BTreeMap<K, u32>,
    sorted: BTreeSet<(S, K, u32)>,
    version: u64,
    next_rev: u64,
    views: Vec<Option<TopKWatch<K, S>>>,
    view_gens: Vec<u32>,
    free_views: Vec<u32>,
    _marker: PhantomData<T>,
}

impl<T, K, S, IdFn, SkFn, Flt> core::fmt::Debug for KeyedCollection<T, K, S, IdFn, SkFn, Flt> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("KeyedCollection")
            .field("len", &self.by_id.len())
            .field("indexed_len", &self.sorted.len())
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl<T, K, S, IdFn, SkFn> KeyedCollection<T, K, S, IdFn, SkFn, AcceptAll>
where
    K: Ord + Clone,
    S: Ord + Copy,
    IdFn: Fn(&T) -> K,
    SkFn: Fn(&T) -> S,
{
    /// Creates an unfiltered `KeyedCollection` ordered by `sort_key` with deterministic `K`
    /// tie-breaking.
    pub const fn new(get_id: IdFn, sort_key: SkFn) -> Self {
        Self::from_parts(get_id, sort_key, AcceptAll)
    }
}

impl<T, K, S, IdFn, SkFn, Flt> KeyedCollection<T, K, S, IdFn, SkFn, Flt>
where
    K: Ord + Clone,
    S: Ord + Copy,
    IdFn: Fn(&T) -> K,
    SkFn: Fn(&T) -> S,
    Flt: Fn(&T) -> bool,
{
    /// Creates a filtered `KeyedCollection` ordered by `sort_key` with deterministic `K`
    /// tie-breaking.
    pub const fn with_filter(get_id: IdFn, sort_key: SkFn, filter: Flt) -> Self {
        Self::from_parts(get_id, sort_key, filter)
    }
}

impl<T, K, S, IdFn, SkFn, Flt> KeyedCollection<T, K, S, IdFn, SkFn, Flt>
where
    K: Ord + Clone,
    S: Ord + Copy,
    IdFn: Fn(&T) -> K,
    SkFn: Fn(&T) -> S,
    Flt: ItemFilter<T>,
{
    /// Creates a `KeyedCollection` with any [`ItemFilter<T>`] implementation.
    pub const fn from_parts(get_id: IdFn, sort_key: SkFn, filter: Flt) -> Self {
        Self {
            get_id,
            sort_key,
            filter,
            entries: Vec::new(),
            free_slots: Vec::new(),
            by_id: BTreeMap::new(),
            sorted: BTreeSet::new(),
            version: 0,
            next_rev: 0,
            views: Vec::new(),
            view_gens: Vec::new(),
            free_views: Vec::new(),
            _marker: PhantomData,
        }
    }

    /// Total number of stored items (including items excluded by the filter).
    #[inline]
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Returns `true` if no items are stored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    /// Number of items currently passing the filter and present in the sorted index.
    #[inline]
    pub fn indexed_len(&self) -> usize {
        self.sorted.len()
    }

    /// Monotonic collection mutation counter.
    #[inline]
    pub const fn version(&self) -> u64 {
        self.version
    }

    /// Looks up a stored item by key.
    #[inline]
    pub fn get(&self, id: &K) -> Option<&T> {
        let &slot = self.by_id.get(id)?;
        Some(&self.entry(slot).value)
    }

    /// Returns `true` if `id` exists in the collection.
    #[inline]
    pub fn contains_key(&self, id: &K) -> bool {
        self.by_id.contains_key(id)
    }

    /// Inserts or replaces an item in `O(log N)` with `O(1)` Top-K boundary pruning.
    pub fn upsert(&mut self, item: T) {
        drop(self.replace(item));
    }

    /// Like [`Self::upsert`], but hands back the item it displaced.
    ///
    /// Lets a caller that guards the collection run the displaced item's destructor after
    /// releasing the guard.
    pub fn replace(&mut self, item: T) -> Option<T> {
        let id = (self.get_id)(&item);
        if let Some(&slot) = self.by_id.get(&id) {
            let old_entry = self.entry(slot);
            let old_in = self.filter.matches(&old_entry.value);
            let old_sk = old_in.then(|| (self.sort_key)(&old_entry.value));
            let new_in = self.filter.matches(&item);
            let new_sk = new_in.then(|| (self.sort_key)(&item));

            // Mark views and drop the old index key before the entry is overwritten.
            match (old_sk, new_sk) {
                (Some(old_s), Some(new_s)) if old_s == new_s => {
                    self.mark_views_for_point(old_s, &id);
                }
                (Some(old_s), Some(new_s)) => {
                    self.mark_views_for_two_points(old_s, new_s, &id);
                    self.sorted.remove(&(old_s, id.clone(), slot));
                    self.sorted.insert((new_s, id, slot));
                }
                (Some(old_s), None) => {
                    self.mark_views_for_point(old_s, &id);
                    self.sorted.remove(&(old_s, id, slot));
                }
                (None, Some(new_s)) => {
                    self.mark_views_for_point(new_s, &id);
                    self.sorted.insert((new_s, id, slot));
                }
                (None, None) => {}
            }
            let displaced =
                replace_entry_value_parts(&mut self.entries, &mut self.next_rev, slot, item);
            self.version += 1;
            return Some(displaced);
        }

        let new_in = self.filter.matches(&item);
        let new_sk = new_in.then(|| (self.sort_key)(&item));
        let slot = alloc_slot_parts(
            &mut self.entries,
            &mut self.free_slots,
            &mut self.next_rev,
            id.clone(),
            item,
        );
        self.by_id.insert(id.clone(), slot);
        if let Some(new_s) = new_sk {
            self.mark_views_for_point(new_s, &id);
            self.sorted.insert((new_s, id, slot));
        }
        self.version += 1;
        None
    }

    /// Inserts or replaces a batch of items.
    pub fn upsert_many<I>(&mut self, items: I)
    where
        I: IntoIterator<Item = T>,
    {
        self.upsert_batch(items, &mut drop);
    }

    /// Like [`Self::upsert_many`], but hands back every item it displaced.
    pub fn replace_many<I>(&mut self, items: I) -> Vec<T>
    where
        I: IntoIterator<Item = T>,
    {
        let mut displaced = Vec::new();
        self.upsert_batch(items, &mut |item| displaced.push(item));
        displaced
    }

    fn upsert_batch<I>(&mut self, items: I, displaced: &mut impl FnMut(T))
    where
        I: IntoIterator<Item = T>,
    {
        let mut iter = items.into_iter();
        let Some(first) = iter.next() else {
            return;
        };
        let Some(second) = iter.next() else {
            self.replace(first).into_iter().for_each(displaced);
            return;
        };

        if self.by_id.is_empty() {
            let (lower_bound, _) = iter.size_hint();
            self.entries.reserve(lower_bound.saturating_add(2));
            for item in core::iter::once(first)
                .chain(core::iter::once(second))
                .chain(iter)
            {
                let id = (self.get_id)(&item);
                match self.by_id.entry(id) {
                    MapEntry::Occupied(occ) => {
                        let slot = *occ.get();
                        displaced(replace_entry_value_parts(
                            &mut self.entries,
                            &mut self.next_rev,
                            slot,
                            item,
                        ));
                    }
                    MapEntry::Vacant(vac) => {
                        let key = vac.key().clone();
                        let slot = alloc_slot_parts(
                            &mut self.entries,
                            &mut self.free_slots,
                            &mut self.next_rev,
                            key,
                            item,
                        );
                        vac.insert(slot);
                    }
                }
            }

            let filter = &self.filter;
            let sort_key = &self.sort_key;
            let entries = &self.entries;
            self.sorted = self
                .by_id
                .values()
                .copied()
                .filter_map(|slot| {
                    let entry = entries[slot as usize]
                        .as_ref()
                        .expect("indexed slot must be occupied");
                    filter
                        .matches(&entry.value)
                        .then(|| ((sort_key)(&entry.value), entry.key.clone(), slot))
                })
                .collect();
            self.version += 1;
            if !self.sorted.is_empty() {
                self.mark_all_views_dirty();
            }
            return;
        }

        for item in core::iter::once(first)
            .chain(core::iter::once(second))
            .chain(iter)
        {
            self.replace(item).into_iter().for_each(&mut *displaced);
        }
    }

    /// Removes an item by key, returning the owned value if present.
    pub fn delete(&mut self, id: &K) -> Option<T> {
        let slot = self.by_id.remove(id)?;
        let old_entry = self.entry(slot);
        let old_in = self.filter.matches(&old_entry.value);
        if old_in {
            let old_s = (self.sort_key)(&old_entry.value);
            self.mark_views_for_point(old_s, id);
            self.sorted.remove(&(old_s, id.clone(), slot));
        }
        let removed = self.free_slot(slot);
        self.version += 1;
        removed.map(|e| e.value)
    }

    /// Removes all items from the collection and marks active Top-K views dirty if the index was
    /// non-empty.
    pub fn clear(&mut self) {
        if self.by_id.is_empty() {
            return;
        }
        let had_indexed = !self.sorted.is_empty();
        self.by_id.clear();
        self.entries.clear();
        self.free_slots.clear();
        self.sorted.clear();
        self.version += 1;
        if had_indexed {
            self.mark_all_views_dirty();
        }
    }

    /// Removes all items like [`Self::clear`] and returns them unordered.
    ///
    /// Dropping the iterator drops the items, so a caller that guards the collection can run
    /// their destructors after releasing the guard.
    pub fn take_all(&mut self) -> impl Iterator<Item = T> + use<T, K, S, IdFn, SkFn, Flt> {
        let entries = core::mem::take(&mut self.entries);
        // `clear` returns early when only vacant slots are left.
        self.free_slots.clear();
        self.clear();
        entries.into_iter().flatten().map(|e| e.value)
    }

    /// Extracts references to the first `k` indexed items.
    pub fn top_k_refs(&self, k: usize) -> Vec<&T> {
        if k == 0 || self.sorted.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(k.min(self.sorted.len()));
        for &(_, _, slot) in self.sorted.iter().take(k) {
            out.push(&self.entry(slot).value);
        }
        out
    }

    /// Extracts cloned copies of the top `k` indexed items in `O(k)`.
    pub fn top_k(&self, k: usize) -> Vec<T>
    where
        T: Clone,
    {
        if k == 0 || self.sorted.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(k.min(self.sorted.len()));
        for &(_, _, slot) in self.sorted.iter().take(k) {
            out.push(self.entry(slot).value.clone());
        }
        out
    }

    /// Extracts references to the sorted window `[offset, offset + limit)`.
    pub fn range_refs(&self, offset: usize, limit: usize) -> Vec<&T> {
        if limit == 0 || offset >= self.sorted.len() {
            return Vec::new();
        }
        let take = limit.min(self.sorted.len() - offset);
        let mut out = Vec::with_capacity(take);
        for &(_, _, slot) in self.sorted.iter().skip(offset).take(take) {
            out.push(&self.entry(slot).value);
        }
        out
    }

    /// Extracts cloned copies of the sorted window `[offset, offset + limit)`.
    pub fn range(&self, offset: usize, limit: usize) -> Vec<T>
    where
        T: Clone,
    {
        if limit == 0 || offset >= self.sorted.len() {
            return Vec::new();
        }
        let take = limit.min(self.sorted.len() - offset);
        let mut out = Vec::with_capacity(take);
        for &(_, _, slot) in self.sorted.iter().skip(offset).take(take) {
            out.push(self.entry(slot).value.clone());
        }
        out
    }

    /// Iterates over every stored item: the indexed ones in sorted order, then those that the
    /// filter leaves out in key order.
    pub fn iter_all(&self) -> impl Iterator<Item = &T> {
        let hidden = self.by_id.len() - self.sorted.len();
        let mut indexed = Vec::new();
        if hidden > 0 {
            indexed.resize(self.entries.len(), false);
            for &(_, _, slot) in &self.sorted {
                indexed[slot as usize] = true;
            }
        }
        let others = self.by_id.values();
        let others = others.filter(move |&&slot| !indexed[slot as usize]);
        let slots = self.sorted.iter().map(|&(_, _, slot)| slot);
        let slots = slots.chain(others.take(hidden).copied());
        slots.map(|slot| &self.entry(slot).value)
    }

    /// Registers an incremental Top-K view with `O(1)` boundary pruning.
    pub fn watch_top_k(&mut self, k: usize) -> TopKViewId {
        let (slots, boundary) = self.extract_slots_and_boundary(k);
        let (index, generation) = if let Some(idx) = self.free_views.pop() {
            let generation = self.view_gens[idx as usize];
            (idx, generation)
        } else {
            let idx = self.views.len() as u32;
            self.views.push(None);
            self.view_gens.push(1);
            (idx, 1)
        };

        self.views[index as usize] = Some(TopKWatch {
            generation,
            k,
            slots,
            boundary,
            dirty: false,
            version: 0,
        });

        TopKViewId { index, generation }
    }

    /// Unregisters a previously created Top-K view. Returns `false` if already removed.
    pub fn unwatch_top_k(&mut self, id: TopKViewId) -> bool {
        let idx = id.index as usize;
        if let Some(Some(view)) = self.views.get(idx)
            && view.generation == id.generation
        {
            self.views[idx] = None;
            self.view_gens[idx] = self.view_gens[idx].wrapping_add(1).max(1);
            self.free_views.push(id.index);
            return true;
        }
        false
    }

    /// Returns `true` if a registered Top-K view might have changed since its last sync.
    #[inline]
    pub fn is_view_dirty(&self, id: TopKViewId) -> bool {
        self.get_view(id).is_some_and(|v| v.dirty)
    }

    /// Returns the monotonic version of a registered Top-K view.
    #[inline]
    pub fn view_version(&self, id: TopKViewId) -> Option<u64> {
        self.get_view(id).map(|v| v.version)
    }

    /// Re-materializes a dirty Top-K view and returns `true` iff the view's contents or item
    /// revisions actually changed.
    pub fn sync_view(&mut self, id: TopKViewId) -> bool {
        let idx = id.index as usize;
        let (k, dirty) = match self.views.get(idx) {
            Some(Some(v)) if v.generation == id.generation => (v.k, v.dirty),
            _ => return false,
        };
        if !dirty {
            return false;
        }

        let (next_slots, next_boundary) = self.extract_slots_and_boundary(k);
        let view = self.views[idx].as_mut().expect("checked above");
        view.dirty = false;
        view.boundary = next_boundary;
        let changed = view.slots != next_slots;
        if changed {
            view.slots = next_slots;
            view.version += 1;
        }
        changed
    }

    /// Maps each currently materialized item of a Top-K view directly into a single `Vec`.
    pub fn view_mapped<U, F>(&self, id: TopKViewId, mut f: F) -> Vec<U>
    where
        F: FnMut(&T) -> U,
    {
        let Some(view) = self.get_view(id) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(view.slots.len());
        for &(slot, rev) in &view.slots {
            if let Some(e) = self.entries.get(slot as usize).and_then(Option::as_ref)
                && e.rev == rev
            {
                out.push(f(&e.value));
            }
        }
        out
    }

    /// Returns references to the currently materialized items of a Top-K view.
    pub fn view_items(&self, id: TopKViewId) -> Vec<&T> {
        let Some(view) = self.get_view(id) else {
            return Vec::new();
        };
        view.slots
            .iter()
            .filter_map(|&(slot, rev)| {
                self.entries
                    .get(slot as usize)
                    .and_then(Option::as_ref)
                    .filter(|e| e.rev == rev)
                    .map(|e| &e.value)
            })
            .collect()
    }

    /// Returns cloned copies of the currently materialized items of a Top-K view.
    pub fn view_cloned(&self, id: TopKViewId) -> Vec<T>
    where
        T: Clone,
    {
        self.view_mapped(id, T::clone)
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    #[inline]
    fn entry(&self, slot: u32) -> &Entry<T, K> {
        self.entries[slot as usize]
            .as_ref()
            .expect("indexed slot must be occupied")
    }

    #[inline]
    fn get_view(&self, id: TopKViewId) -> Option<&TopKWatch<K, S>> {
        self.views
            .get(id.index as usize)?
            .as_ref()
            .filter(|v| v.generation == id.generation)
    }

    fn free_slot(&mut self, slot: u32) -> Option<Entry<T, K>> {
        let prev = self.entries[slot as usize].take();
        if prev.is_some() {
            self.free_slots.push(slot);
        }
        prev
    }

    fn extract_slots_and_boundary(&self, k: usize) -> (Vec<(u32, NonZeroU64)>, Option<(S, K)>) {
        if k == 0 || self.sorted.is_empty() {
            return (Vec::new(), None);
        }
        let mut slots = Vec::with_capacity(k.min(self.sorted.len()));
        let mut last: Option<(S, &K)> = None;
        for (s, key, slot) in self.sorted.iter().take(k) {
            slots.push((*slot, self.entry(*slot).rev));
            last = Some((*s, key));
        }
        let boundary = if slots.len() == k {
            last.map(|(s, key)| (s, key.clone()))
        } else {
            None
        };
        (slots, boundary)
    }

    #[inline]
    fn le_boundary(s: S, k: &K, boundary: &(S, K)) -> bool {
        match s.cmp(&boundary.0) {
            Ordering::Less => true,
            Ordering::Equal => k <= &boundary.1,
            Ordering::Greater => false,
        }
    }

    #[inline]
    fn mark_views_for_point(&mut self, s: S, key: &K) {
        if self.views.is_empty() {
            return;
        }
        for view in self.views.iter_mut().flatten() {
            if view.dirty || view.k == 0 {
                continue;
            }
            match &view.boundary {
                None => view.dirty = true,
                Some(b) if Self::le_boundary(s, key, b) => view.dirty = true,
                Some(_) => {}
            }
        }
    }

    #[inline]
    fn mark_views_for_two_points(&mut self, s1: S, s2: S, key: &K) {
        if self.views.is_empty() {
            return;
        }
        let min_s = if s1 < s2 { s1 } else { s2 };
        for view in self.views.iter_mut().flatten() {
            if view.dirty || view.k == 0 {
                continue;
            }
            match &view.boundary {
                None => view.dirty = true,
                Some(b) if Self::le_boundary(min_s, key, b) => view.dirty = true,
                Some(_) => {}
            }
        }
    }

    fn mark_all_views_dirty(&mut self) {
        for view in self.views.iter_mut().flatten() {
            if view.k > 0 {
                view.dirty = true;
            }
        }
    }
}
