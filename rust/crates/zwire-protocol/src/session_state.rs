//! Sequencing, log identity, and settlement bookkeeping shared by the single-threaded and the
//! thread-safe v5 sessions. Nothing here runs user code, so callers may hold their borrow or lock.

use alloc::borrow::{Cow, ToOwned};
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::string::String;
use alloc::vec::Vec;

use crate::collection::CollectionPatch;
use crate::frame::{WireCapability, WireFrame};
use crate::session::{ReplayLog, ReplayResult, WireSessionState};
use crate::sync_bridge::{MAX_SENT_TX_IDS, PatchOp, PatchOrigin, PendingLocalPatch, StatePatch};
use crate::wire::WireValue;

/// A value that reached a key, or one of its fields, after an in-flight transaction was sent.
struct NewerMark {
    /// Its LSN, or the last one applied before it arrived.
    seq: u64,
    local: bool,
    /// Committed by a transaction sent earlier, so it only counts if the LSNs say so.
    early: bool,
    /// Current value of the field, or `None` if it was deleted.
    value: Option<WireValue>,
}

#[derive(Default)]
struct NewerValues {
    whole: Option<NewerMark>,
    fields: BTreeMap<String, NewerMark>,
}

/// A transaction awaiting its `ack`/`nack`, or the frame of the LSN it was settled at.
struct InFlight<S: ?Sized> {
    order: u64,
    settlement: Option<Box<S>>,
    /// Confirmed as sent by a plain ack; emptied once the sequenced broadcast has been applied.
    patches: Vec<StatePatch>,
    keys: BTreeSet<String>,
    newer: BTreeMap<String, NewerValues>,
    /// Settled at this LSN, whose own frame may still arrive.
    settled_at: Option<u64>,
    /// Settled by its broadcast. The answer, which may be lost, only completes it.
    broadcast: bool,
}

/// What to write for one inbound `patch`, `ack`, or `nack`.
pub(crate) struct Delivery<'a, S: ?Sized> {
    pub(crate) patches: Vec<Cow<'a, StatePatch>>,
    pub(crate) collections: Vec<&'a CollectionPatch>,
    pub(crate) settlement: Option<Box<S>>,
    /// Send order of the transaction being settled.
    order: Option<u64>,
    /// Transaction ids to remember as received.
    accepted: BTreeSet<&'a str>,
}

impl<S: ?Sized> Delivery<'_, S> {
    pub(crate) const fn is_empty(&self) -> bool {
        self.patches.is_empty() && self.collections.is_empty()
    }
}

/// How a sequenced `patch` relates to the stream.
#[derive(Clone, Copy)]
pub(crate) enum Position {
    Duplicate,
    Next,
    Gap,
}

/// A sequence gap to report, with the resume point to request unless one is outstanding.
#[derive(Clone, Copy)]
pub(crate) struct Gap {
    pub(crate) expected: u64,
    pub(crate) resume: Option<u64>,
}

pub(crate) struct SessionState<S: ?Sized> {
    pub(crate) state: WireSessionState,
    pub(crate) negotiated: Vec<WireCapability>,
    pub(crate) last_applied_seq: u64,
    resume_requested_for: Option<u64>,
    gap_buffer: BTreeMap<u64, WireFrame>,
    /// Log that `last_applied_seq` counts in, once the peer has named it. Our own label until then.
    log_id: Option<String>,
    /// Applied LSN that only an ack or nack has accounted for.
    acked_seq: Option<u64>,
    hello_seq: u64,
    /// Head the peer last announced; `None` before the first `welcome`.
    head_seq: Option<u64>,
    /// The peer's log is not the one we followed: no sequenced frame applies before a snapshot.
    awaiting_snapshot: bool,
    in_flight: BTreeMap<String, InFlight<S>>,
    next_order: u64,
    sent_tx_ids: VecDeque<String>,
    received_tx_ids: VecDeque<String>,
    /// Received transactions that came in an ack or nack.
    answered_tx_ids: VecDeque<String>,
    /// Transactions completed without their answer.
    completed_tx_ids: VecDeque<String>,
    /// Own transactions whose sequenced broadcast was not applied, being an echo.
    echoed_tx_ids: VecDeque<String>,
    pub(crate) last_ping_sent_ms: Option<u64>,
    pub(crate) last_pong_ms: Option<u64>,
    pub(crate) last_rtt_ms: Option<u64>,
}

fn remember(ids: &mut VecDeque<String>, id: &str) {
    if ids.iter().any(|known| known == id) {
        return;
    }
    if ids.len() >= MAX_SENT_TX_IDS {
        ids.pop_front();
    }
    ids.push_back(id.to_owned());
}

fn contains(ids: &VecDeque<String>, id: &str) -> bool {
    ids.iter().any(|known| known == id)
}

/// Local writes of one key that are not sent yet: some fields (`None` if deleted), or all of it.
pub(crate) enum Unsent {
    Whole,
    Fields(BTreeMap<String, Option<WireValue>>),
}

/// Copies what `pending` holds, so that it can be read under another borrow or lock.
pub(crate) fn unsent<'p>(
    pending: impl IntoIterator<Item = (&'p String, &'p PendingLocalPatch)>,
) -> BTreeMap<String, Unsent> {
    let mut out = BTreeMap::new();
    for (key, patch) in pending {
        let PendingLocalPatch::Fields { fields, deletes } = patch else {
            out.insert(key.clone(), Unsent::Whole);
            continue;
        };
        let entry = out
            .entry(key.clone())
            .or_insert_with(|| Unsent::Fields(BTreeMap::new()));
        if let Unsent::Fields(known) = entry {
            known.extend(fields.iter().map(|(f, v)| (f.clone(), Some(v.clone()))));
            known.extend(deletes.iter().map(|f| (f.clone(), None)));
        }
    }
    out
}

/// Leaves out of `patches` what is unsent, or `newer` according to `is_newer`.
fn under_newer<'a>(
    newer: Option<&BTreeMap<String, NewerValues>>,
    patches: impl IntoIterator<Item = Cow<'a, StatePatch>>,
    unsent: &BTreeMap<String, Unsent>,
    is_newer: impl Fn(&NewerMark) -> bool,
) -> Vec<Cow<'a, StatePatch>> {
    let mut out = Vec::new();
    for mut patch in patches {
        let marks = newer.and_then(|n| n.get(&patch.key));
        if marks.and_then(|m| m.whole.as_ref()).is_some_and(&is_newer) {
            continue;
        }
        let mut over: BTreeMap<&String, Option<&WireValue>> = marks
            .into_iter()
            .flat_map(|m| &m.fields)
            .filter(|(_, mark)| is_newer(mark))
            .map(|(f, mark)| (f, mark.value.as_ref()))
            .collect();
        match unsent.get(&patch.key) {
            Some(Unsent::Whole) => continue,
            Some(Unsent::Fields(fields)) => {
                over.extend(fields.iter().map(|(f, v)| (f, v.as_ref())));
            }
            None => {}
        }
        if !over.is_empty() {
            let patch = patch.to_mut();
            if patch.op == PatchOp::Fields {
                patch.fields.retain(|f, _| !over.contains_key(f));
                patch.deletes.retain(|f| !over.contains_key(f));
            } else {
                patch.op = PatchOp::Set;
                let mut object = match core::mem::replace(&mut patch.value, WireValue::Null) {
                    WireValue::Object(object) => object,
                    _ => BTreeMap::new(),
                };
                for (field, value) in over {
                    match value {
                        Some(value) => object.insert(field.clone(), value.clone()),
                        None => object.remove(field),
                    };
                }
                patch.value = WireValue::Object(object);
            }
        }
        out.push(patch);
    }
    out
}

impl<S: ?Sized> SessionState<S> {
    pub(crate) const fn new(initial_seq: u64, log_id: Option<String>) -> Self {
        Self {
            state: WireSessionState::Idle,
            negotiated: Vec::new(),
            last_applied_seq: initial_seq,
            resume_requested_for: None,
            gap_buffer: BTreeMap::new(),
            log_id,
            acked_seq: None,
            hello_seq: 0,
            head_seq: None,
            awaiting_snapshot: false,
            in_flight: BTreeMap::new(),
            next_order: 0,
            sent_tx_ids: VecDeque::new(),
            received_tx_ids: VecDeque::new(),
            answered_tx_ids: VecDeque::new(),
            completed_tx_ids: VecDeque::new(),
            echoed_tx_ids: VecDeque::new(),
            last_ping_sent_ms: None,
            last_pong_ms: None,
            last_rtt_ms: None,
        }
    }

    /// Closes the session and returns the settlements to drop outside the borrow or lock.
    pub(crate) fn close(&mut self) -> impl Sized + use<S> {
        self.state = WireSessionState::Closed;
        self.gap_buffer.clear();
        core::mem::take(&mut self.in_flight)
    }

    /// LSN to resume after. The highest one is ahead of every log, which always asks for a
    /// snapshot.
    const fn resume_point(&self) -> u64 {
        if self.awaiting_snapshot {
            u64::MAX
        } else {
            self.last_applied_seq
        }
    }

    /// Starts a handshake and returns the `hello`'s `afterSeq` and `sessionId`.
    pub(crate) fn begin_handshake(
        &mut self,
        after_seq: Option<u64>,
    ) -> (Option<u64>, Option<String>) {
        self.state = WireSessionState::Handshaking;
        // A request made on the previous connection may never be answered.
        self.resume_requested_for = None;
        self.hello_seq = after_seq.unwrap_or_else(|| self.resume_point());
        // Only a client that never followed a log has nothing to resume from.
        let resumes = after_seq.is_some() || self.hello_seq > 0 || self.head_seq.is_some();
        let after = resumes.then_some(self.hello_seq);
        (after, self.log_id.clone())
    }

    /// Starts an explicit resume and returns the frame to send.
    pub(crate) fn begin_resume(&mut self, after_seq: Option<u64>) -> WireFrame {
        let after_seq = after_seq.unwrap_or_else(|| self.resume_point());
        self.state = WireSessionState::Resuming;
        self.resume_requested_for = Some(after_seq);
        self.resume_frame(after_seq)
    }

    pub(crate) fn resume_frame(&self, after_seq: u64) -> WireFrame {
        WireFrame::Resume {
            after_seq,
            session_id: self.log_id.clone(),
        }
    }

    /// Adopts a `welcome` and returns a `resume` to send, if any.
    pub(crate) fn on_welcome(
        &mut self,
        negotiated: Vec<WireCapability>,
        seq: u64,
        session_id: Option<&str>,
        resumed: Option<bool>,
    ) -> Option<WireFrame> {
        self.negotiated = negotiated;
        self.head_seq = Some(seq);
        let known = self.log_id.as_deref().filter(|id| is_log(id));
        let named = session_id.filter(|id| is_log(id));
        let moved = named.is_some_and(|id| known.is_some_and(|known| known != id));
        if let Some(id) = named {
            self.log_id = Some(id.to_owned());
        }
        self.state = WireSessionState::Ready;
        if moved || (resumed.is_some() && seq < self.hello_seq) {
            self.forget_log();
            self.last_applied_seq = 0;
            self.awaiting_snapshot = resumed == Some(false);
            if self.awaiting_snapshot {
                self.state = WireSessionState::Resuming;
            } else if self.hello_seq > 0 && (seq > 0 || resumed.is_none()) {
                // This peer ignores log identity, so its whole log is the most it can be asked for.
                return Some(self.begin_resume(Some(0)));
            }
        }
        if resumed.is_none() && self.last_applied_seq == 0 {
            self.last_applied_seq = seq;
        }
        None
    }

    /// Drops everything keyed by the numbering of a log that is no longer followed.
    fn forget_log(&mut self) {
        self.acked_seq = None;
        self.received_tx_ids.clear();
        self.answered_tx_ids.clear();
        self.gap_buffer.clear();
        self.in_flight.retain(|_, tx| tx.settled_at.is_none());
    }

    /// Continues from `seq`, which may be behind what was applied from a previous log.
    fn continue_from(&mut self, seq: u64) {
        if seq < self.last_applied_seq {
            self.forget_log();
        }
        self.last_applied_seq = seq;
        self.advance(seq);
        self.gap_buffer.retain(|&buffered, _| buffered > seq);
        self.awaiting_snapshot = false;
        self.resume_requested_for = None;
        self.state = WireSessionState::Ready;
    }

    /// Records an applied snapshot of `keys` at `seq`.
    pub(crate) fn commit_snapshot<'k>(
        &mut self,
        seq: u64,
        keys: impl IntoIterator<Item = &'k String>,
    ) {
        self.continue_from(seq);
        for key in keys {
            let gone = StatePatch::delete(key, PatchOrigin::Remote, "");
            self.supersede([&gone], seq, false, None);
        }
    }

    /// Follows the live stream after `RESUME_EXPIRED`. Returns whether anything changed.
    pub(crate) fn on_resume_expired(&mut self, seq: Option<u64>) -> bool {
        let head = seq.or_else(|| self.head_seq.filter(|_| self.awaiting_snapshot));
        if let Some(head) = head {
            self.continue_from(head);
        }
        head.is_some()
    }

    fn advance(&mut self, seq: u64) {
        self.last_applied_seq = self.last_applied_seq.max(seq);
        let last = self.last_applied_seq;
        self.in_flight
            .retain(|_, tx| tx.settled_at.is_none_or(|at| at > last));
    }

    /// Places a sequenced `patch`, claiming an LSN that so far only an ack accounted for.
    pub(crate) fn place(&mut self, seq: u64) -> Position {
        if self.awaiting_snapshot || seq > self.last_applied_seq.saturating_add(1) {
            Position::Gap
        } else if seq > self.last_applied_seq
            || (seq == self.last_applied_seq && self.acked_seq == Some(seq))
        {
            self.acked_seq = None;
            Position::Next
        } else {
            Position::Duplicate
        }
    }

    pub(crate) fn buffer(&mut self, seq: u64, frame: &WireFrame, limit: usize) {
        if self.gap_buffer.len() < limit {
            self.gap_buffer.insert(seq, frame.clone());
        }
    }

    pub(crate) fn open_gap(&mut self) -> Gap {
        self.state = WireSessionState::Resuming;
        let target = self.resume_point();
        let resume = (self.resume_requested_for != Some(target)).then_some(target);
        self.resume_requested_for = Some(target);
        Gap {
            expected: self.last_applied_seq.saturating_add(1),
            resume,
        }
    }

    /// Takes the next contiguous buffered frame, or leaves recovery once none is left.
    pub(crate) fn next_buffered(&mut self) -> Option<WireFrame> {
        if self.awaiting_snapshot {
            return None;
        }
        let next = self
            .gap_buffer
            .remove(&self.last_applied_seq.saturating_add(1));
        if next.is_none() && self.gap_buffer.is_empty() && self.state == WireSessionState::Resuming
        {
            self.state = WireSessionState::Ready;
            self.resume_requested_for = None;
        }
        next
    }

    /// Registers an outbound transaction of plain local writes.
    pub(crate) fn sent_local(&mut self, tx_id: &str, patches: &[StatePatch]) {
        remember(&mut self.sent_tx_ids, tx_id);
        let seq = self.last_applied_seq;
        self.supersede(patches, seq, true, None);
    }

    /// Records the LSN a local replay log gave to an outbound batch.
    pub(crate) fn sent_at(&mut self, frame: &WireFrame) {
        if let WireFrame::Patch { seq: Some(seq), .. } = frame {
            self.advance(*seq);
        }
    }

    /// Registers an in-flight transaction. `patches` is empty if the caller sent it elsewhere.
    pub(crate) fn track(
        &mut self,
        tx_id: String,
        patches: Vec<StatePatch>,
        settlement: Box<S>,
    ) -> Option<impl Sized + use<S>> {
        if !patches.is_empty() {
            remember(&mut self.sent_tx_ids, &tx_id);
        }
        self.next_order += 1;
        self.in_flight.insert(
            tx_id,
            InFlight {
                order: self.next_order,
                settlement: Some(settlement),
                keys: patches.iter().map(|p| p.key.clone()).collect(),
                patches,
                newer: BTreeMap::new(),
                settled_at: None,
                broadcast: false,
            },
        )
    }

    /// Records written values as newer than the other in-flight transactions, if `by` one of them.
    fn supersede<'p>(
        &mut self,
        patches: impl IntoIterator<Item = &'p StatePatch>,
        seq: u64,
        local: bool,
        by: Option<u64>,
    ) {
        if self.in_flight.is_empty() {
            return;
        }
        for patch in patches {
            // Local writes that outlived a transaction which replaced the value.
            let kept: BTreeSet<String> = self
                .in_flight
                .values()
                .find(|tx| Some(tx.order) == by)
                .filter(|_| patch.op != PatchOp::Fields)
                .and_then(|tx| tx.newer.get(&patch.key))
                .into_iter()
                .flat_map(|marks| &marks.fields)
                .filter(|(_, mark)| mark.local)
                .map(|(field, _)| field.clone())
                .collect();
            for tx in self.in_flight.values_mut() {
                if Some(tx.order) == by || !tx.keys.contains(&patch.key) {
                    continue;
                }
                let sent_later = by.is_some_and(|order| tx.order > order);
                let mark = |old: Option<&NewerMark>, value: Option<&WireValue>| NewerMark {
                    seq,
                    local,
                    early: sent_later && old.is_none_or(|old| old.early),
                    value: value.cloned(),
                };
                let marks = tx.newer.entry(patch.key.clone()).or_default();
                if patch.op == PatchOp::Fields {
                    let deleted = patch.deletes.iter().map(|f| (f, None));
                    let changed = patch.fields.iter().map(|(f, v)| (f, Some(v)));
                    for (field, value) in deleted.chain(changed) {
                        let new = mark(marks.fields.get(field), value);
                        marks.fields.insert(field.clone(), new);
                    }
                    continue;
                }
                let object = patch.value.as_object();
                marks.fields.retain(|field, old| {
                    if kept.contains(field) {
                        return true;
                    }
                    *old = mark(Some(old), object.and_then(|o| o.get(field)));
                    sent_later
                });
                marks.whole = Some(mark(marks.whole.as_ref(), None));
            }
        }
    }

    /// Plans an inbound `patch`. A sequenced broadcast of an in-flight transaction is its commit,
    /// not an echo, and settles it.
    pub(crate) fn plan_patch<'a>(
        &mut self,
        tx_id: &str,
        seq: Option<u64>,
        patches: &'a [StatePatch],
        collections: &'a [CollectionPatch],
        unsent: &BTreeMap<String, Unsent>,
    ) -> Delivery<'a, S> {
        // The LSN already identifies a sequenced frame, and a restarted peer may repeat its ids.
        // Only what an ack or nack delivered ahead of the broadcast is a replay.
        if seq.is_some()
            && !self.in_flight.contains_key(tx_id)
            && contains(&self.sent_tx_ids, tx_id)
        {
            remember(&mut self.echoed_tx_ids, tx_id);
        }
        let seen = if seq.is_some() {
            &self.answered_tx_ids
        } else {
            &self.received_tx_ids
        };
        let mut entry = if seq.is_some() {
            self.in_flight.get_mut(tx_id)
        } else {
            None
        };
        let commits = entry.is_some();
        let fresh = |id: &str| !contains(seen, id) && (commits || !contains(&self.sent_tx_ids, id));
        let accepted: BTreeSet<&str> = patches
            .iter()
            .map(|p| &*p.tx_id)
            .chain(collections.iter().map(|c| &*c.tx_id))
            .filter(|id| fresh(id))
            .collect();
        let state = patches
            .iter()
            .filter(|p| accepted.contains(&*p.tx_id))
            .map(Cow::Borrowed);
        Delivery {
            patches: under_newer(entry.as_ref().map(|tx| &tx.newer), state, unsent, |mark| {
                mark.local
            }),
            collections: collections
                .iter()
                .filter(|c| accepted.contains(&*c.tx_id))
                .collect(),
            settlement: entry.as_mut().and_then(|tx| tx.settlement.take()),
            order: entry.map(|tx| tx.order),
            accepted,
        }
    }

    /// Records a `patch` whose writes succeeded.
    pub(crate) fn commit_patch(&mut self, tx_id: &str, seq: Option<u64>, plan: &Delivery<'_, S>) {
        for id in &plan.accepted {
            remember(&mut self.received_tx_ids, id);
        }
        if plan.order.is_some()
            && let Some(tx) = self.in_flight.get_mut(tx_id)
        {
            tx.patches.clear();
            tx.broadcast = true;
            self.complete_unanswered();
        }
        let at = seq.unwrap_or(self.last_applied_seq);
        self.supersede(plan.patches.iter().map(|p| &**p), at, false, plan.order);
        if let Some(seq) = seq {
            self.advance(seq);
        }
    }

    /// Bounds the transactions that wait for an answer although their broadcast settled them.
    fn complete_unanswered(&mut self) {
        let settled = || self.in_flight.iter().filter(|(_, tx)| tx.broadcast);
        if settled().count() > MAX_SENT_TX_IDS
            && let Some((oldest, _)) = settled().min_by_key(|(_, tx)| tx.order)
        {
            let oldest = oldest.clone();
            self.in_flight.remove(&oldest);
            remember(&mut self.completed_tx_ids, &oldest);
        }
    }

    /// Whether the stream has already brought what an answer brings, and maybe newer values since.
    /// It has not for an echo, for a rejected transaction, or while the frame at `seq` is missing.
    fn is_late(&self, confirms: bool, tx_id: &str, seq: Option<u64>) -> bool {
        if self.in_flight.contains_key(tx_id) {
            return false;
        }
        let completed = || contains(&self.completed_tx_ids, tx_id);
        seq.map_or_else(completed, |s| {
            s <= self.last_applied_seq
                && (completed()
                    || (confirms
                        && self.acked_seq != Some(s)
                        && !contains(&self.echoed_tx_ids, tx_id)))
        })
    }

    /// Whether an answer at `seq` overtook frames that still have to be applied.
    pub(crate) fn is_ahead(&self, seq: Option<u64>) -> bool {
        seq.is_some_and(|s| self.awaiting_snapshot || s > self.last_applied_seq.saturating_add(1))
    }

    /// Plans an `ack` (`confirms`) or `nack`: what the client sent, unless something newer
    /// arrived, then the authoritative payload.
    pub(crate) fn plan_answer<'a>(
        &mut self,
        confirms: bool,
        tx_id: &str,
        seq: Option<u64>,
        patches: &'a [StatePatch],
        collections: &'a [CollectionPatch],
        unsent: &BTreeMap<String, Unsent>,
    ) -> Delivery<'a, S> {
        let (patches, collections) = if self.is_late(confirms, tx_id, seq) {
            (&[][..], &[][..])
        } else {
            (patches, collections)
        };
        let accepted: BTreeSet<&str> = patches
            .iter()
            .map(|p| &*p.tx_id)
            .chain(collections.iter().map(|c| &*c.tx_id))
            .filter(|id| !contains(&self.received_tx_ids, id))
            .collect();
        let payload = patches
            .iter()
            .filter(|p| accepted.contains(&*p.tx_id))
            .map(Cow::Borrowed);
        let mut entry = self.in_flight.get_mut(tx_id);
        let newer = entry.as_ref().map(|tx| &tx.newer);
        let as_sent = entry
            .iter()
            .filter(|_| confirms)
            .flat_map(|tx| &tx.patches)
            .filter(|sent| {
                !patches
                    .iter()
                    .any(|p| p.key == sent.key && p.op != PatchOp::Fields)
            })
            .map(|p| Cow::Owned(p.clone()));
        let mut out = under_newer(newer, as_sent, unsent, |mark| {
            mark.local || seq.map_or(!mark.early, |s| mark.seq >= s)
        });
        out.extend(under_newer(newer, payload, unsent, |mark| mark.local));
        Delivery {
            patches: out,
            collections: collections
                .iter()
                .filter(|c| accepted.contains(&*c.tx_id))
                .collect(),
            settlement: entry.as_mut().and_then(|tx| tx.settlement.take()),
            order: entry.map(|tx| tx.order),
            accepted,
        }
    }

    /// Ends a transaction whose answer could not be written, so that its broadcast is no longer an
    /// echo.
    pub(crate) fn abandon(&mut self, tx_id: &str) {
        self.in_flight.remove(tx_id);
        self.sent_tx_ids.retain(|id| id != tx_id);
    }

    /// Records an answer whose writes succeeded.
    pub(crate) fn commit_answer(&mut self, tx_id: &str, seq: Option<u64>, plan: &Delivery<'_, S>) {
        let at = seq.unwrap_or(self.last_applied_seq);
        self.supersede(plan.patches.iter().map(|p| &**p), at, false, plan.order);
        match seq {
            Some(s) if self.awaiting_snapshot || s > self.last_applied_seq => {
                // The frame at `s`, if there is one, still brings whatever else was committed there.
                if let Some(tx) = self.in_flight.get_mut(tx_id) {
                    tx.settled_at = Some(s);
                }
                if !self.is_ahead(seq) {
                    self.last_applied_seq = s;
                    self.acked_seq = Some(s);
                    self.in_flight
                        .retain(|_, tx| tx.settled_at.is_none_or(|at| at >= s));
                }
            }
            _ => {
                for id in &plan.accepted {
                    remember(&mut self.received_tx_ids, id);
                    remember(&mut self.answered_tx_ids, id);
                }
                self.in_flight.remove(tx_id);
            }
        }
    }
}

/// Tells a `sessionId` that names a log from the label older peers give to a connection.
const LOG_PREFIX: &str = "log:";

/// The name a session gives to its own log on the wire.
pub(crate) fn log_name(session_id: &str) -> String {
    let mut name = String::from(LOG_PREFIX);
    name.push_str(session_id);
    name
}

fn is_log(id: &str) -> bool {
    id.starts_with(LOG_PREFIX)
}

/// Whether a peer follows a log other than `ours`. One that does not name a log is trusted.
pub(crate) fn is_foreign_log(theirs: Option<&String>, ours: Option<&String>) -> bool {
    matches!((theirs, ours), (Some(a), Some(b)) if is_log(a) && a != b)
}

/// Frames that bring a peer at `after_seq` up to date, or `None` if only a snapshot can.
pub(crate) fn replay_after(log: &ReplayLog, after_seq: u64) -> Option<Vec<WireFrame>> {
    match log.since(after_seq) {
        ReplayResult::Patches(frames) => Some(frames),
        ReplayResult::Expired { .. } => None,
    }
}

/// First panic of user code that ran after its frame was committed. It resumes once the frame is
/// fully processed, so that it can neither stall the stream nor pass for a failed apply.
///
/// Without `std` a panic cannot be caught and unwinds right away; the state it leaves behind has
/// already moved past the frame.
#[derive(Default)]
pub(crate) struct HeldPanic(Option<Payload>);

type Payload = Box<dyn core::any::Any + Send>;

impl HeldPanic {
    pub(crate) fn guard<R>(&mut self, f: impl FnOnce() -> R) -> Option<R> {
        core::cfg_select! {
            feature = "std" => {
                let result = std::panic::catch_unwind(core::panic::AssertUnwindSafe(f));
            }
            _ => {
                let result: Result<R, Payload> = Ok(f());
            }
        }
        result.map_err(|payload| self.hold(payload)).ok()
    }

    pub(crate) fn absorb(&mut self, other: Self) {
        if let Some(payload) = other.0 {
            self.hold(payload);
        }
    }

    fn hold(&mut self, payload: Payload) {
        self.0.get_or_insert(payload);
    }

    pub(crate) fn release(self) {
        if let Some(payload) = self.0 {
            core::cfg_select! {
                feature = "std" => {
                    std::panic::resume_unwind(payload);
                }
                _ => {
                    drop(payload);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::format;

    use super::*;

    #[test]
    fn answers_release_their_transactions_without_a_broadcast() {
        let none = BTreeMap::new();
        let mut state = SessionState::<()>::new(0, None);
        for seq in 1..=50 {
            let tx_id = format!("cli:{seq}");
            let sent = StatePatch::set("x", WireValue::Int(1), PatchOrigin::Local, &*tx_id);
            drop(state.track(tx_id.clone(), vec![sent], Box::new(())));
            let plan = state.plan_answer(true, &tx_id, Some(seq), &[], &[], &none);
            state.commit_answer(&tx_id, Some(seq), &plan);
            assert_eq!(state.last_applied_seq, seq);
            assert!(
                state.in_flight.len() <= 1,
                "only the last one may be broadcast"
            );
        }

        let sent = StatePatch::set("x", WireValue::Int(1), PatchOrigin::Local, "cli:51");
        drop(state.track("cli:51".to_owned(), vec![sent], Box::new(())));
        state.abandon("cli:51");
        assert!(!state.in_flight.contains_key("cli:51"));
        assert!(!contains(&state.sent_tx_ids, "cli:51"));
    }

    #[test]
    fn transactions_whose_answer_is_lost_after_the_broadcast_are_bounded() {
        let none = BTreeMap::new();
        let mut state = SessionState::<()>::new(0, None);
        let open = StatePatch::set("y", WireValue::Int(1), PatchOrigin::Local, "open");
        drop(state.track("open".to_owned(), vec![open], Box::new(())));
        for seq in 1..=200 {
            let tx_id = format!("cli:{seq}");
            let sent = [StatePatch::set(
                "x",
                WireValue::Int(1),
                PatchOrigin::Local,
                &*tx_id,
            )];
            drop(state.track(tx_id.clone(), sent.to_vec(), Box::new(())));
            let plan = state.plan_patch(&tx_id, Some(seq), &sent, &[], &none);
            assert!(plan.settlement.is_some());
            state.commit_patch(&tx_id, Some(seq), &plan);
        }
        assert!(
            state.in_flight.len() <= MAX_SENT_TX_IDS + 1,
            "{} transactions wait for an answer",
            state.in_flight.len()
        );
        assert!(state.in_flight.contains_key("cli:200"));
        assert!(
            state.in_flight["open"].settlement.is_some(),
            "a transaction that is not confirmed yet must keep its layer"
        );
    }

    /// Confirms `count` transactions on `x` by their broadcasts at LSN 1, 2, ...
    fn confirmed_by_broadcast(count: u64) -> SessionState<()> {
        let none = BTreeMap::new();
        let mut state = SessionState::<()>::new(0, None);
        for seq in 1..=count {
            let tx_id = format!("cli:{seq}");
            let sent = [x_patch(&tx_id)];
            drop(state.track(tx_id.clone(), sent.to_vec(), Box::new(())));
            let plan = state.plan_patch(&tx_id, Some(seq), &sent, &[], &none);
            state.commit_patch(&tx_id, Some(seq), &plan);
        }
        state
    }

    fn x_patch(tx_id: &str) -> StatePatch {
        StatePatch::set("x", WireValue::Int(1), PatchOrigin::Remote, tx_id)
    }

    /// Whether an answer that brings a state patch and a row applies them.
    fn applies(state: &mut SessionState<()>, ack: bool, tx_id: &str, seq: Option<u64>) -> bool {
        let patches = [x_patch("srv:answer")];
        let rows = [CollectionPatch::clear(
            "rows",
            PatchOrigin::Remote,
            "srv:answer",
        )];
        let none = BTreeMap::new();
        let plan = state.plan_answer(ack, tx_id, seq, &patches, &rows, &none);
        assert_eq!(plan.patches.is_empty(), plan.collections.is_empty());
        !plan.is_empty()
    }

    #[test]
    fn a_late_answer_to_a_completed_transaction_brings_nothing() {
        let limit = MAX_SENT_TX_IDS as u64;
        let mut state = confirmed_by_broadcast(3 * limit);
        // Completed, and their ids are still known.
        for tx in [limit + 1, 2 * limit] {
            let tx_id = format!("cli:{tx}");
            assert!(!state.in_flight.contains_key(&tx_id));
            for ack in [true, false] {
                assert!(!applies(&mut state, ack, &tx_id, None));
                assert!(!applies(&mut state, ack, &tx_id, Some(tx)));
                assert!(applies(&mut state, ack, &tx_id, Some(3 * limit + 1)));
            }
        }
        // Past the history the LSN of an ack still tells, but nothing else does.
        assert!(!applies(&mut state, true, "cli:1", Some(1)));
        assert!(applies(&mut state, true, "cli:1", None));
        assert!(applies(&mut state, false, "cli:1", Some(1)));
    }

    #[test]
    fn an_answer_applies_unless_the_stream_has_delivered_it() {
        let none = BTreeMap::new();
        let mut state = confirmed_by_broadcast(3);
        assert!(!applies(&mut state, true, "other", Some(3)));
        assert!(applies(&mut state, true, "other", None));
        assert!(applies(&mut state, true, "other", Some(4)));
        assert!(applies(&mut state, false, "other", Some(1)));

        // Only an answer has accounted for LSN 4, until its frame arrives.
        let plan = state.plan_answer(true, "other", Some(4), &[], &[], &none);
        state.commit_answer("other", Some(4), &plan);
        assert!(applies(&mut state, true, "another", Some(4)));
        assert!(matches!(state.place(4), Position::Next));
        let frame = [x_patch("srv:4")];
        let plan = state.plan_patch("srv:4", Some(4), &frame, &[], &none);
        state.commit_patch("srv:4", Some(4), &plan);
        assert!(!applies(&mut state, true, "another", Some(4)));

        // The broadcast of a plain write is an echo, so what the server changed is in the ack.
        let sent = [x_patch("cli:plain")];
        state.sent_local("cli:plain", &sent);
        let plan = state.plan_patch("cli:plain", Some(5), &sent, &[], &none);
        assert!(plan.is_empty());
        state.commit_patch("cli:plain", Some(5), &plan);
        assert!(applies(&mut state, true, "cli:plain", Some(5)));
    }
}
