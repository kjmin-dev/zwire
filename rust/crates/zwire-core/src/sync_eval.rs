//! What one evaluation has read so far: its dependencies in order, and the snapshot that keeps
//! nested evaluations from seeing torn state. Both start on the stack and hash once they grow.
use super::SyncValSlot;
use crate::types::NodeId;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::hash::{BuildHasherDefault, Hasher};
use std::collections::{HashMap, HashSet};

/// Entries kept on the stack.
const INLINE: usize = 4;
/// Entries searched one by one before hashing pays off.
const LINEAR: usize = 16;

/// Multiplicative hash for ids of nodes and threads, which need no protection from collisions.
#[derive(Default)]
pub(super) struct IdHasher(u64);

impl Hasher for IdHasher {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_u64(u64::from(byte));
        }
    }

    #[inline]
    fn write_u32(&mut self, n: u32) {
        self.write_u64(u64::from(n));
    }

    #[inline]
    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0.rotate_left(5) ^ n).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    #[inline]
    fn write_usize(&mut self, n: usize) {
        self.write_u64(n as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0.rotate_left(26)
    }
}

pub(super) type ById = BuildHasherDefault<IdHasher>;

/// Dependencies of a running evaluation in the order of their first read.
#[derive(Default)]
pub(super) struct Recorded {
    first: [Option<(NodeId, u64)>; INLINE],
    rest: Vec<(NodeId, u64)>,
    /// Every recorded id, once there are too many to search.
    seen: HashSet<NodeId, ById>,
}

impl Recorded {
    #[inline]
    pub(super) fn iter(&self) -> impl Iterator<Item = (NodeId, u64)> + '_ {
        self.first
            .iter()
            .map_while(|entry| *entry)
            .chain(self.rest.iter().copied())
    }

    #[inline]
    pub(super) fn record(&mut self, id: NodeId, ver: u64) {
        for entry in &mut self.first {
            match entry {
                Some((known, _)) if *known == id => return,
                Some(_) => {}
                None => {
                    *entry = Some((id, ver));
                    return;
                }
            }
        }
        self.record_rest(id, ver);
    }

    fn record_rest(&mut self, id: NodeId, ver: u64) {
        if self.rest.len() < LINEAR {
            if self.rest.iter().any(|(known, _)| *known == id) {
                return;
            }
        } else {
            if self.seen.is_empty() {
                self.seen.extend(self.rest.iter().map(|(known, _)| *known));
            }
            if !self.seen.insert(id) {
                return;
            }
        }
        self.rest.push((id, ver));
    }
}

type Entry = (NodeId, SyncValSlot, u64);

#[derive(Default)]
struct Values {
    first: [Option<Entry>; INLINE],
    rest: HashMap<NodeId, (SyncValSlot, u64), ById>,
}

/// Values already read by an evaluation and everything nested in it.
pub(super) struct EvalSnapshot {
    pub(super) epoch: Cell<u64>,
    values: RefCell<Values>,
}

impl EvalSnapshot {
    pub(super) fn new(epoch: u64) -> Self {
        Self {
            epoch: Cell::new(epoch),
            values: RefCell::default(),
        }
    }

    pub(super) const fn epoch(&self) -> u64 {
        self.epoch.get()
    }

    /// Starts over at `next_epoch`.
    pub(super) fn reset(&self, next_epoch: u64) {
        self.epoch.set(next_epoch);
        let outdated = self.values.take();
        drop(outdated);
    }

    #[inline]
    pub(super) fn get(&self, id: NodeId) -> Option<(SyncValSlot, u64)> {
        let values = self.values.borrow();
        for entry in &values.first {
            match entry {
                Some((known, val, ver)) if *known == id => return Some((val.clone(), *ver)),
                Some(_) => {}
                None => return None,
            }
        }
        values.rest.get(&id).cloned()
    }

    #[inline]
    pub(super) fn insert(&self, id: NodeId, val: SyncValSlot, ver: u64) {
        let mut values = self.values.borrow_mut();
        for entry in &mut values.first {
            if entry.as_ref().is_none_or(|(known, ..)| *known == id) {
                let replaced = entry.replace((id, val, ver));
                drop(values);
                drop(replaced);
                return;
            }
        }
        let replaced = values.rest.insert(id, (val, ver));
        drop(values);
        drop(replaced);
    }
}
