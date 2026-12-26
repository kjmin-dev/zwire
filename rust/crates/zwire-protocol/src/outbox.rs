//! Sent transactions that are not answered yet. A lost connection may have swallowed them, so they
//! are kept to be sent again, and the plain writes among them outlive what the peer has ordered
//! before them. Nothing here runs user code, so callers may hold their borrow or lock.

use alloc::borrow::ToOwned;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;

use crate::collection::{CollectionPatch, CollectionPatchOp};
use crate::sync_bridge::{PatchOp, PatchOrigin, StatePatch};
use crate::wire::WireValue;

/// A change of a collection with the id of its row in canonical JSON, if something tells it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Row {
    pub(crate) id: Option<String>,
    pub(crate) patch: CollectionPatch,
}

/// Contents of a transaction.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Sent {
    pub(crate) patches: Vec<StatePatch>,
    pub(crate) rows: Vec<Row>,
}

struct Entry {
    tx_id: String,
    sent: Arc<Sent>,
    /// Made by plain writes, whose values are committed here already.
    plain: bool,
    /// Handshake after which it was sent last.
    epoch: u64,
    /// Committed at this LSN, whose own frame is still missing.
    at: Option<u64>,
    /// Transactions that were sent later but committed earlier, or before this one got lost.
    overtaken_by: Option<Vec<Arc<Sent>>>,
    /// Another thread was writing inbound values meanwhile, which may have replaced these.
    contended: bool,
}

/// A transaction that is not waiting anymore.
pub(crate) struct Released {
    pub(crate) sent: Arc<Sent>,
    pub(crate) plain: bool,
    /// Whether something else may have replaced its values here.
    pub(crate) overtaken: bool,
}

/// In the order they were sent.
#[derive(Default)]
pub(crate) struct Outbox {
    entries: VecDeque<Entry>,
    /// How many patches of plain writes there are, by key.
    keys: BTreeMap<String, usize>,
    /// Same for rows, by collection and id. `None` counts `clear`.
    rows: BTreeMap<String, BTreeMap<Option<String>, usize>>,
    epoch: u64,
    /// Whether several threads use the session.
    pub(crate) is_shared: bool,
    /// Threads that write inbound values right now.
    writing: usize,
    /// How often one has finished.
    #[cfg(feature = "sync")]
    written: u64,
    /// Entries that were there before any of these threads began.
    settled: usize,
}

fn count<K: Ord>(counts: &mut BTreeMap<K, usize>, key: K, more: bool) {
    let n = counts.entry(key);
    if more {
        *n.or_default() += 1;
    } else if let alloc::collections::btree_map::Entry::Occupied(mut n) = n {
        *n.get_mut() -= 1;
        if *n.get() == 0 {
            n.remove();
        }
    }
}

impl Outbox {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether unanswered plain writes changed any row.
    pub(crate) fn holds_rows(&self) -> bool {
        !self.rows.is_empty()
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.settled = 0;
        self.keys.clear();
        self.rows.clear();
    }

    fn hold(&mut self, sent: &Sent, more: bool) {
        for patch in &sent.patches {
            count(&mut self.keys, patch.key.clone(), more);
        }
        for Row { id, patch } in &sent.rows {
            if id.is_none() && patch.op != CollectionPatchOp::Clear {
                continue;
            }
            let rows = self.rows.entry(patch.collection.clone()).or_default();
            count(rows, id.clone(), more);
            if rows.is_empty() {
                self.rows.remove(&patch.collection);
            }
        }
    }

    pub(crate) fn push(&mut self, tx_id: &str, sent: Sent, plain: bool) {
        if plain {
            self.hold(&sent, true);
        }
        self.entries.push_back(Entry {
            tx_id: tx_id.to_owned(),
            sent: Arc::new(sent),
            plain,
            epoch: self.epoch,
            at: None,
            overtaken_by: None,
            contended: self.writing > 0,
        });
    }

    #[cfg(feature = "sync")]
    /// Notes that a thread is going to write inbound values. Call before planning what to write.
    pub(crate) fn begin_writing(&mut self) {
        if self.writing == 0 {
            self.settled = self.entries.len();
        }
        self.writing += 1;
    }

    #[cfg(feature = "sync")]
    /// Notes that it is done. Whatever was sent meanwhile may have been replaced.
    pub(crate) fn end_writing(&mut self) {
        self.writing -= 1;
        self.written += 1;
        for entry in self.entries.iter_mut().skip(self.settled) {
            entry.contended = true;
        }
    }

    #[cfg(feature = "sync")]
    /// Changes whenever a thread has written inbound values.
    pub(crate) const fn written(&self) -> u64 {
        self.written
    }

    #[cfg(feature = "sync")]
    /// Notes that the values of the last entry were read before inbound ones were written.
    pub(crate) fn contend_last(&mut self) {
        if let Some(entry) = self.entries.back_mut() {
            entry.contended = true;
        }
    }

    fn position(&self, tx_id: &str) -> Option<usize> {
        self.entries.iter().position(|entry| entry.tx_id == tx_id)
    }

    /// Notes that a plain write was committed at `seq`, if it is one. Returns whether it is.
    pub(crate) fn commits_at(&mut self, tx_id: &str, seq: u64) -> bool {
        let entry = self
            .entries
            .iter_mut()
            .find(|e| e.plain && e.tx_id == tx_id);
        entry.map(|entry| entry.at = Some(seq)).is_some()
    }

    /// Ends the wait of `tx_id` for an answer.
    pub(crate) fn release(&mut self, tx_id: &str, committed: bool) -> Option<Released> {
        let at = self.position(tx_id)?;
        let entry = self.entries.remove(at)?;
        self.settled -= usize::from(at < self.settled);
        if entry.plain {
            self.hold(&entry.sent, false);
        }
        if committed {
            let mut lost = false;
            for older in self.entries.range_mut(..at) {
                let newer = older.overtaken_by.get_or_insert_default();
                newer.push(Arc::clone(&entry.sent));
                lost |= older.epoch != self.epoch;
            }
            if lost {
                self.rebase_lost();
            }
        }
        Some(Released {
            sent: entry.sent,
            plain: entry.plain,
            overtaken: entry.contended || entry.overtaken_by.is_some(),
        })
    }

    /// Ends the wait of plain writes that a snapshot at `seq` includes.
    pub(crate) fn release_until(&mut self, seq: u64) {
        while let Some(entry) = self
            .entries
            .iter()
            .find(|e| e.at.is_some_and(|at| at <= seq))
        {
            let tx_id = entry.tx_id.clone();
            self.release(&tx_id, true);
        }
        self.rebase_lost();
    }

    /// Forgets plain writes, which this peer does not confirm.
    pub(crate) fn drop_plain(&mut self) {
        self.entries.retain(|entry| !entry.plain);
        self.settled = 0;
        self.keys.clear();
        self.rows.clear();
    }

    /// What was sent up to now may have been lost with the connection. Returns whether plain writes
    /// do not hide some values of the peer anymore, which only it knows.
    pub(crate) fn begin_handshake(&mut self) -> bool {
        self.epoch += 1;
        self.rebase_lost()
    }

    /// Rebases what will be sent again: applying it now must not undo transactions that were sent
    /// after it and got through, and it must not hide what the peer has by now either.
    fn rebase_lost(&mut self) -> bool {
        let mut changed = false;
        for entry in &mut self.entries {
            if entry.epoch == self.epoch {
                continue;
            }
            for newer in entry.overtaken_by.iter_mut().flat_map(core::mem::take) {
                let rebased = entry.sent.under(&newer, &entry.tx_id);
                if rebased != *entry.sent {
                    entry.sent = Arc::new(rebased);
                    changed |= entry.plain;
                }
            }
        }
        if !changed {
            return false;
        }
        self.keys.clear();
        self.rows.clear();
        let plain = self.entries.iter().filter(|e| e.plain);
        let plain: Vec<_> = plain.map(|e| Arc::clone(&e.sent)).collect();
        for sent in plain {
            self.hold(&sent, true);
        }
        true
    }

    /// Transactions to send again: all of them, or those sent before the last handshake.
    pub(crate) fn resend(&mut self, all: bool) -> Vec<(String, Arc<Sent>, bool)> {
        self.rebase_lost();
        let epoch = self.epoch;
        self.entries
            .iter_mut()
            .filter(|e| e.at.is_none() && (all || e.epoch != epoch))
            .map(|e| {
                e.epoch = epoch;
                (e.tx_id.clone(), Arc::clone(&e.sent), e.plain)
            })
            .collect()
    }

    /// Patches of unanswered plain writes for `key`, oldest first.
    pub(crate) fn over<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a StatePatch> {
        let entries = self.keys.contains_key(key).then_some(&self.entries);
        entries
            .into_iter()
            .flatten()
            .filter(|entry| entry.plain)
            .flat_map(|entry| &entry.sent.patches)
            .filter(move |patch| patch.key == key)
    }

    pub(crate) fn holds_keys(&self) -> bool {
        !self.keys.is_empty()
    }

    /// Keys with unanswered plain writes.
    pub(crate) fn held_keys(&self) -> impl Iterator<Item = &String> {
        self.keys.keys()
    }

    /// Whether the peer orders an unanswered change after an inbound one of row `id`.
    pub(crate) fn hides_row(&self, collection: &str, id: Option<&String>) -> bool {
        self.rows.get(collection).is_some_and(|rows| {
            rows.contains_key(&None) || (id.is_some() && rows.contains_key(&id.cloned()))
        })
    }

    /// Unanswered changes to put back into a collection that was replaced.
    pub(crate) fn held_rows(&self, collection: &str) -> Vec<CollectionPatch> {
        if !self.rows.contains_key(collection) {
            return Vec::new();
        }
        self.entries
            .iter()
            .filter(|entry| entry.plain)
            .flat_map(|entry| &entry.sent.rows)
            .filter(|row| row.patch.collection == collection)
            .map(|row| row.patch.clone())
            .collect()
    }

    /// `patch` with the unanswered plain writes of its key on top.
    pub(crate) fn under_held(&self, patch: &StatePatch) -> StatePatch {
        let mut out = patch.clone();
        for over in self.over(&patch.key) {
            if over.op == PatchOp::Fields {
                let value = with_fields(&out.value, over);
                out = StatePatch::set(&*patch.key, value, PatchOrigin::Remote, &*patch.tx_id);
            } else {
                out = over.clone();
                out.tx_id.clone_from(&patch.tx_id);
            }
        }
        out
    }
}

/// `base` with the changes of an `op: "fields"` patch.
fn with_fields(base: &WireValue, patch: &StatePatch) -> WireValue {
    let mut object = base.as_object().cloned().unwrap_or_default();
    for field in &patch.deletes {
        object.remove(field);
    }
    let changed = patch.fields.iter().map(|(f, v)| (f.clone(), v.clone()));
    object.extend(changed);
    WireValue::Object(object)
}

impl Sent {
    /// What is left of this transaction once `newer` has been applied after it.
    fn under(&self, newer: &Self, tx_id: &str) -> Self {
        let mut patches = Vec::with_capacity(self.patches.len());
        for patch in &self.patches {
            let mut kept = Some(patch.clone());
            for over in newer.patches.iter().filter(|p| p.key == patch.key) {
                let Some(old) = &mut kept else { break };
                if over.op != PatchOp::Fields {
                    kept = None;
                } else if old.op == PatchOp::Fields {
                    old.fields
                        .retain(|f, _| !over.fields.contains_key(f) && !over.deletes.contains(f));
                    old.deletes
                        .retain(|f| !over.fields.contains_key(f) && !over.deletes.contains(f));
                    if old.fields.is_empty() && old.deletes.is_empty() {
                        kept = None;
                    }
                } else {
                    let value = with_fields(&old.value, over);
                    kept = Some(StatePatch::set(&*old.key, value, PatchOrigin::Local, tx_id));
                }
            }
            patches.extend(kept);
        }
        let mut rows = self.rows.clone();
        for over in &newer.rows {
            let same = |row: &Row| row.patch.collection == over.patch.collection;
            let clears = over.patch.op == CollectionPatchOp::Clear;
            let cleared = rows
                .iter()
                .any(|row| same(row) && row.patch.op == CollectionPatchOp::Clear);
            rows.retain(|row| {
                !same(row)
                    || (!clears
                        && (row.patch.op == CollectionPatchOp::Clear
                            || row.id.is_none()
                            || row.id != over.id))
            });
            if cleared && !clears {
                let mut row = over.clone();
                tx_id.clone_into(&mut row.patch.tx_id);
                rows.push(row);
            }
        }
        Self { patches, rows }
    }
}
