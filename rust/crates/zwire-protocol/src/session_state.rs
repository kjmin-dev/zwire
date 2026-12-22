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
use crate::sync_bridge::{MAX_SENT_TX_IDS, PatchOp, PatchOrigin, StatePatch};
use crate::wire::WireValue;

/// A value that reached a key, or one of its fields, after an in-flight transaction was sent.
struct NewerMark {
    /// Its LSN, or the last one applied before it arrived.
    seq: u64,
    local: bool,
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
    newer: BTreeMap<String, NewerValues>,
    /// Settled at this LSN, whose own frame may still arrive.
    settled_at: Option<u64>,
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
    /// Log that `last_applied_seq` counts in, once the peer has named it.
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

/// Rebases confirmed `patches` under the values that are newer.
fn under_newer<'a>(
    newer: &BTreeMap<String, NewerValues>,
    patches: impl IntoIterator<Item = Cow<'a, StatePatch>>,
    is_pending: &dyn Fn(&str) -> bool,
    is_newer: impl Fn(&NewerMark) -> bool,
) -> Vec<Cow<'a, StatePatch>> {
    let mut out = Vec::new();
    for patch in patches {
        let marks = newer.get(&patch.key);
        if is_pending(&patch.key) || marks.and_then(|m| m.whole.as_ref()).is_some_and(&is_newer) {
            continue;
        }
        let mut fields = BTreeMap::new();
        let mut deletes = Vec::new();
        for (field, mark) in marks.into_iter().flat_map(|m| &m.fields) {
            if !is_newer(mark) {
                continue;
            }
            match &mark.value {
                Some(value) => {
                    fields.insert(field.clone(), value.clone());
                }
                None => deletes.push(field.clone()),
            }
        }
        let key = patch.key.clone();
        out.push(patch);
        if !fields.is_empty() || !deletes.is_empty() {
            out.push(Cow::Owned(StatePatch::fields(
                key,
                fields,
                deletes,
                PatchOrigin::Remote,
                "",
            )));
        }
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
        let moved = session_id.is_some_and(|id| self.log_id.as_deref().is_some_and(|l| l != id));
        if let Some(id) = session_id {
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
            self.mark_whole(key, seq, false, None);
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
                patches,
                newer: BTreeMap::new(),
                settled_at: None,
            },
        )
    }

    fn mark_whole(&mut self, key: &str, seq: u64, local: bool, before: Option<u64>) {
        for tx in self.sent_before(before, key) {
            tx.newer.insert(
                key.to_owned(),
                NewerValues {
                    whole: Some(NewerMark {
                        seq,
                        local,
                        value: None,
                    }),
                    fields: BTreeMap::new(),
                },
            );
        }
    }

    fn sent_before(
        &mut self,
        before: Option<u64>,
        key: &str,
    ) -> impl Iterator<Item = &mut InFlight<S>> {
        self.in_flight.values_mut().filter(move |tx| {
            before.is_none_or(|order| tx.order < order) && tx.patches.iter().any(|p| p.key == key)
        })
    }

    /// Records values newer than the in-flight transactions sent `before` a given one.
    fn supersede(&mut self, patches: &[StatePatch], seq: u64, local: bool, before: Option<u64>) {
        if self.in_flight.is_empty() {
            return;
        }
        for patch in patches {
            if patch.op != PatchOp::Fields {
                self.mark_whole(&patch.key, seq, local, before);
                continue;
            }
            for tx in self.sent_before(before, &patch.key) {
                let marks = tx.newer.entry(patch.key.clone()).or_default();
                let deleted = patch.deletes.iter().map(|f| (f, None));
                for (field, value) in deleted.chain(patch.fields.iter().map(|(f, v)| (f, Some(v))))
                {
                    marks.fields.insert(
                        field.clone(),
                        NewerMark {
                            seq,
                            local,
                            value: value.cloned(),
                        },
                    );
                }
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
        is_pending: &dyn Fn(&str) -> bool,
    ) -> Delivery<'a, S> {
        // The LSN already identifies a sequenced frame, and a restarted peer may repeat its ids.
        // Only what an ack or nack delivered ahead of the broadcast is a replay.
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
            patches: match &entry {
                Some(tx) => under_newer(&tx.newer, state, is_pending, |mark| mark.local),
                None => state.collect(),
            },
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
    pub(crate) fn commit_patch(
        &mut self,
        tx_id: &str,
        seq: Option<u64>,
        patches: &[StatePatch],
        plan: &Delivery<'_, S>,
    ) {
        for id in &plan.accepted {
            remember(&mut self.received_tx_ids, id);
        }
        if plan.order.is_some()
            && let Some(tx) = self.in_flight.get_mut(tx_id)
        {
            tx.patches.clear();
        }
        self.supersede_accepted(patches, seq, plan);
        if let Some(seq) = seq {
            self.advance(seq);
        }
    }

    fn supersede_accepted(
        &mut self,
        patches: &[StatePatch],
        seq: Option<u64>,
        plan: &Delivery<'_, S>,
    ) {
        let at = seq.unwrap_or(self.last_applied_seq);
        for patch in patches {
            if plan.accepted.contains(&*patch.tx_id) {
                self.supersede(core::slice::from_ref(patch), at, false, plan.order);
            }
        }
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
        is_pending: &dyn Fn(&str) -> bool,
    ) -> Delivery<'a, S> {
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
        let mut out = Vec::new();
        match &entry {
            Some(tx) => {
                if confirms {
                    let as_sent = tx.patches.iter().filter(|sent| {
                        !patches
                            .iter()
                            .any(|p| p.key == sent.key && p.op != PatchOp::Fields)
                    });
                    out = under_newer(
                        &tx.newer,
                        as_sent.map(|p| Cow::Owned(p.clone())),
                        is_pending,
                        |mark| mark.local || seq.is_none_or(|s| mark.seq >= s),
                    );
                }
                out.extend(under_newer(&tx.newer, payload, is_pending, |mark| {
                    mark.local
                }));
            }
            None => out.extend(payload),
        }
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

    /// Records an answer whose writes succeeded.
    pub(crate) fn commit_answer(&mut self, tx_id: &str, seq: Option<u64>, plan: &Delivery<'_, S>) {
        let at = seq.unwrap_or(self.last_applied_seq);
        for patch in &plan.patches {
            self.supersede(core::slice::from_ref(&**patch), at, false, plan.order);
        }
        match seq {
            Some(s) if self.awaiting_snapshot || s > self.last_applied_seq => {
                // The frame at `s`, if there is one, still brings whatever else was committed there.
                if let Some(tx) = self.in_flight.get_mut(tx_id) {
                    tx.settled_at = Some(s);
                }
                if !self.is_ahead(seq) {
                    self.last_applied_seq = s;
                    self.acked_seq = Some(s);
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

/// Whether two peers name different logs. A peer that omits the identity is taken at its word.
pub(crate) fn is_foreign_log(theirs: Option<&String>, ours: Option<&String>) -> bool {
    matches!((theirs, ours), (Some(a), Some(b)) if a != b)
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
