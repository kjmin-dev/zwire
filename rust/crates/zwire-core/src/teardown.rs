//! Ordered teardown callbacks that can be withdrawn before the scope is disposed.
use alloc::vec::Vec;

const NONE: u32 = u32::MAX;

struct Slot<T> {
    item: Option<T>,
    prev: u32,
    next: u32,
}

/// Items in registration order. The key returned by [`Self::push`] removes one in `O(1)`, and
/// freed slots are reused, so the memory follows the number of live items.
pub(crate) struct Teardowns<T> {
    slots: Vec<Slot<T>>,
    /// Head of the free slots, linked through `next`.
    free: u32,
    tail: u32,
}

impl<T> Default for Teardowns<T> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            free: NONE,
            tail: NONE,
        }
    }
}

impl<T> Teardowns<T> {
    pub(crate) fn push(&mut self, item: T) -> u32 {
        let slot = Slot {
            item: Some(item),
            prev: self.tail,
            next: NONE,
        };
        let key = if self.free == NONE {
            self.slots.push(slot);
            (self.slots.len() - 1) as u32
        } else {
            let key = self.free;
            self.free = core::mem::replace(&mut self.slots[key as usize], slot).next;
            key
        };
        if let Some(prev) = self.slots.get_mut(self.tail as usize) {
            prev.next = key;
        }
        self.tail = key;
        key
    }

    /// Removes an item, which the caller drops after releasing the scope's guard. A key must not
    /// be used again after its item is gone.
    pub(crate) fn remove(&mut self, key: u32) -> Option<T> {
        let slot = self.slots.get_mut(key as usize)?;
        let item = slot.item.take()?;
        let (prev, next) = (slot.prev, core::mem::replace(&mut slot.next, self.free));
        self.free = key;
        if let Some(prev) = self.slots.get_mut(prev as usize) {
            prev.next = next;
        }
        if let Some(next) = self.slots.get_mut(next as usize) {
            next.prev = prev;
        } else {
            self.tail = prev;
        }
        Some(item)
    }

    /// Removes the most recently registered item.
    pub(crate) fn pop(&mut self) -> Option<T> {
        self.remove(self.tail)
    }

    #[cfg(test)]
    pub(crate) const fn slot_count(&self) -> usize {
        self.slots.len()
    }
}

/// Whether to [`sweep`] a list before pushing to it. Small lists are left alone.
pub(crate) const fn is_sweep_due<T>(list: &Vec<T>) -> bool {
    list.len() == list.capacity() && list.len() >= 32
}

/// Removes entries that are no longer `live` from a full `list`, so that a long-lived owner does
/// not grow with every resource it ever tracked. Returns them, and the caller drops them after
/// releasing the scope's guard.
pub(crate) fn sweep<T>(list: &mut Vec<T>, live: impl Fn(&T) -> bool) -> Vec<T> {
    let visited = list.len();
    let dead = list.extract_if(.., |entry| !live(entry)).collect();
    if list.len() > visited / 2 {
        // Leave room for as many pushes as this sweep visited entries.
        list.reserve(visited);
    }
    dead
}
