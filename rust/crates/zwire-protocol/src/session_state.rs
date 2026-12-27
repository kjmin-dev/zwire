//! Sequencing, log identity, and settlement bookkeeping shared by the single-threaded and the
//! thread-safe v5 sessions. Nothing here runs user code, so callers may hold their borrow or lock.

use alloc::borrow::{Cow, ToOwned};
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;

use crate::collection::{CollectionPatch, CollectionPatchOp};
use crate::frame::{WireCapability, WireFrame, negotiate_capabilities};
use crate::outbox::{Outbox, Released, Row, Sent};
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

/// A change of a row that is newer than a transaction.
struct RowMark {
    mark: NewerMark,
    /// The change, if a `clear` of the transaction has to spare the row.
    patch: Option<CollectionPatch>,
}

/// Rows of one collection that a transaction changes, and what reached them since it was sent.
#[derive(Default)]
struct SentRows {
    /// The transaction clears the collection, which concerns all rows.
    clears: bool,
    ids: BTreeSet<String>,
    /// The collection was cleared or replaced.
    whole: Option<NewerMark>,
    newer: BTreeMap<String, RowMark>,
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
    keys: BTreeSet<String>,
    newer: BTreeMap<String, NewerValues>,
    rows: BTreeMap<String, SentRows>,
    /// Settled at this LSN, whose own frame may still arrive.
    settled_at: Option<u64>,
    /// Settled by its broadcast. The answer, which may be lost, only completes it.
    broadcast: bool,
}

/// A change of a row to write.
pub(crate) struct RowWrite<'a> {
    patch: Cow<'a, CollectionPatch>,
    /// Id of the row in canonical JSON, if it matters to anything in flight.
    id: Option<String>,
    /// Whether this only puts back what has outlived a `clear`. It stays as new as it is.
    is_back: bool,
}

impl core::ops::Deref for RowWrite<'_> {
    type Target = CollectionPatch;
    fn deref(&self) -> &CollectionPatch {
        &self.patch
    }
}

impl RowWrite<'_> {
    fn owned(row: &Row) -> Self {
        Self {
            patch: Cow::Owned(row.patch.clone()),
            id: row.id.clone(),
            is_back: false,
        }
    }

    /// Puts an unanswered change back, which has been accounted for when it was made.
    const fn kept(patch: CollectionPatch) -> Self {
        Self {
            patch: Cow::Owned(patch),
            id: None,
            is_back: false,
        }
    }
}

/// What to write for one inbound `patch`, `ack`, or `nack`.
pub(crate) struct Delivery<'a, S: ?Sized> {
    pub(crate) patches: Vec<Cow<'a, StatePatch>>,
    pub(crate) collections: Vec<RowWrite<'a>>,
    pub(crate) settlement: Option<Box<S>>,
    /// Plain writes that are settled by it, and whether they were refused.
    pub(crate) plain: Option<(Arc<Sent>, bool)>,
    /// Send order of the transaction being settled.
    order: Option<u64>,
    /// Transaction ids to remember as received.
    accepted: BTreeSet<&'a str>,
}

impl<S: ?Sized> Delivery<'_, S> {
    pub(crate) const fn is_empty(&self) -> bool {
        self.patches.is_empty() && self.collections.is_empty()
    }

    fn rows(&self) -> impl Iterator<Item = RowChange<'_>> {
        self.collections.iter().map(|row| RowChange {
            patch: &row.patch,
            id: row.id.as_ref(),
            is_back: row.is_back,
        })
    }
}

/// A change of a row that was written, see [`RowWrite`].
struct RowChange<'a> {
    patch: &'a CollectionPatch,
    id: Option<&'a String>,
    is_back: bool,
}

fn rows_of(sent: &Sent) -> impl Iterator<Item = RowChange<'_>> {
    sent.rows.iter().map(|row| RowChange {
        patch: &row.patch,
        id: row.id.as_ref(),
        is_back: false,
    })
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
    outbox: Outbox,
    offers_retry: bool,
    /// Whether the peer confirms plain writes, once it is known.
    confirms: Option<bool>,
    /// What was sent before the last handshake waits for the stream to catch up.
    resend_due: bool,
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

/// Leaves out of `patches` what is unsent, unanswered plain writes in `held`, or `newer` according
/// to `is_newer`.
fn under_newer<'a>(
    newer: Option<&BTreeMap<String, NewerValues>>,
    patches: impl IntoIterator<Item = Cow<'a, StatePatch>>,
    unsent: &BTreeMap<String, Unsent>,
    held: Option<&Outbox>,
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
        let key = patch.key.clone();
        let mut hidden = false;
        for sent in held.into_iter().flat_map(|held| held.over(&key)) {
            hidden |= sent.op != PatchOp::Fields;
            over.extend(sent.fields.iter().map(|(f, v)| (f, Some(v))));
            over.extend(sent.deletes.iter().map(|f| (f, None)));
        }
        if hidden {
            continue;
        }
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

/// Leaves out inbound changes of rows that unanswered plain writes changed.
fn rows_under<'a>(
    held: &Outbox,
    rows: impl IntoIterator<Item = RowWrite<'a>>,
) -> Vec<RowWrite<'a>> {
    let mut out = Vec::new();
    for row in rows {
        if held.hides_row(&row.collection, row.id.as_ref()) {
            continue;
        }
        let clears = (row.op == CollectionPatchOp::Clear).then(|| row.collection.clone());
        out.push(row);
        if let Some(name) = clears {
            let kept = held.held_rows(&name);
            out.extend(kept.into_iter().map(RowWrite::kept));
        }
    }
    out
}

/// Leaves out changes of rows that `sent` has something newer for according to `is_newer`.
fn rows_under_newer<'a>(
    sent: Option<&BTreeMap<String, SentRows>>,
    rows: impl IntoIterator<Item = RowWrite<'a>>,
    is_newer: impl Fn(&NewerMark) -> bool,
) -> Vec<RowWrite<'a>> {
    let mut out = Vec::new();
    for row in rows {
        let Some(marks) = sent.and_then(|sent| sent.get(&row.collection)) else {
            out.push(row);
            continue;
        };
        if marks.whole.as_ref().is_some_and(&is_newer) {
            continue;
        }
        if row.op != CollectionPatchOp::Clear {
            let own = row.id.as_ref().and_then(|id| marks.newer.get(id));
            if !own.is_some_and(|own| is_newer(&own.mark)) {
                out.push(row);
            }
            continue;
        }
        out.push(row);
        // Rows that were written since outlive it.
        for (id, RowMark { mark, patch }) in &marks.newer {
            if let Some(patch) = patch
                && patch.op == CollectionPatchOp::Upsert
                && is_newer(mark)
            {
                out.push(RowWrite {
                    patch: Cow::Owned(patch.clone()),
                    id: Some(id.clone()),
                    is_back: true,
                });
            }
        }
    }
    out
}

/// Pairs inbound row changes with their ids, which are only known if they matter.
fn with_ids<'a>(
    rows: &'a [CollectionPatch],
    ids: &'a [Option<String>],
) -> impl Iterator<Item = RowWrite<'a>> {
    let ids = ids.iter().cloned().chain(core::iter::repeat(None));
    rows.iter().zip(ids).map(|(patch, id)| RowWrite {
        patch: Cow::Borrowed(patch),
        id,
        is_back: false,
    })
}

impl<S: ?Sized> SessionState<S> {
    pub(crate) fn new(initial_seq: u64, log_id: Option<String>, offers_retry: bool) -> Self {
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
            outbox: Outbox::default(),
            offers_retry,
            confirms: None,
            resend_due: false,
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
        self.outbox.clear();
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
        mut after_seq: Option<u64>,
    ) -> (Option<u64>, Option<String>) {
        self.state = WireSessionState::Handshaking;
        // A request made on the previous connection may never be answered.
        self.resume_requested_for = None;
        if self.outbox.begin_handshake() {
            self.awaiting_snapshot = true;
            after_seq = None;
        }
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
        self.resend_due = negotiated.contains(&WireCapability::Retry);
        self.set_confirms(self.resend_due);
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
            self.awaiting_snapshot = false;
            let is_answered = resumed == Some(false);
            if !is_answered && self.hello_seq > 0 && (seq > 0 || resumed.is_none()) {
                // This peer ignores log identity, so its whole log is the most it can be asked for.
                return Some(self.begin_resume(Some(0)));
            }
        }
        if resumed == Some(false) {
            // Should the snapshot get lost, there is still nothing to resume from.
            self.awaiting_snapshot = true;
            self.state = WireSessionState::Resuming;
        }
        if resumed.is_none() && self.last_applied_seq == 0 {
            self.last_applied_seq = seq;
        }
        None
    }

    fn set_confirms(&mut self, confirms: bool) {
        self.confirms = Some(confirms);
        if !confirms {
            self.outbox.drop_plain();
        }
    }

    #[cfg(feature = "sync")]
    /// Prepares for threads that write while another one applies a frame.
    pub(crate) const fn shared(mut self) -> Self {
        self.outbox.is_shared = true;
        self
    }

    /// Notices a peer that does not confirm plain writes. An authority introduces itself before it
    /// sends anything but answers.
    pub(crate) fn hear(&mut self, frame: &WireFrame) {
        use WireFrame::{Ack, Nack, Welcome};
        if self.confirms.is_none() && !matches!(frame, Welcome { .. } | Ack { .. } | Nack { .. }) {
            self.set_confirms(false);
        }
    }

    /// Whether to keep plain writes until they are confirmed. Assumed while the peer may still
    /// introduce itself.
    fn retries(&self) -> bool {
        self.confirms
            .unwrap_or(self.offers_retry && self.state == WireSessionState::Handshaking)
    }

    /// Whether the ids of inbound rows matter.
    pub(crate) fn needs_row_ids(&self) -> bool {
        self.outbox.holds_rows() || self.in_flight.values().any(|tx| !tx.rows.is_empty())
    }

    pub(crate) fn unanswered_count(&self) -> usize {
        self.outbox.len()
    }

    /// What was sent before the last handshake, once the stream has caught up with the head that the
    /// peer announced.
    pub(crate) fn due_resends(&mut self) -> Vec<WireFrame> {
        if self.resend_due
            && self.state == WireSessionState::Ready
            && self
                .head_seq
                .is_none_or(|head| self.last_applied_seq >= head)
        {
            self.resend(false)
        } else {
            Vec::new()
        }
    }

    /// Frames of unanswered transactions to send again.
    pub(crate) fn resend(&mut self, all: bool) -> Vec<WireFrame> {
        self.resend_due = false;
        // The broadcast was the commit, and the answer that would have followed is lost.
        let completed = &mut self.completed_tx_ids;
        self.in_flight.retain(|tx_id, tx| {
            if tx.broadcast {
                remember(completed, tx_id);
            }
            !tx.broadcast
        });
        let again = self.outbox.resend(all).into_iter();
        again
            .map(|(tx_id, sent, plain)| WireFrame::Patch {
                tx_id,
                seq: None,
                patches: sent.patches.clone(),
                collections: sent.rows.iter().map(|row| row.patch.clone()).collect(),
                requires_ack: (!plain).then_some(true),
            })
            .collect()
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

    /// The state of a snapshot at `seq` below the unsent and unanswered plain writes.
    pub(crate) fn plan_snapshot(
        &mut self,
        seq: u64,
        state: &BTreeMap<String, WireValue>,
        unsent: &BTreeMap<String, Unsent>,
    ) -> BTreeMap<String, WireValue> {
        self.outbox.release_until(seq);
        let mut out = state.clone();
        if unsent.is_empty() && !self.outbox.holds_keys() {
            return out;
        }
        let keys = self.outbox.held_keys().chain(unsent.keys());
        for key in keys {
            let Some(value) = state.get(key) else {
                continue;
            };
            let patch = StatePatch::set(&**key, value.clone(), PatchOrigin::Remote, "");
            let held = Some(&self.outbox);
            let kept = under_newer(None, [Cow::Owned(patch)], unsent, held, |_| false);
            match kept.into_iter().next() {
                Some(patch) => out.insert(key.clone(), patch.into_owned().value),
                None => out.remove(key),
            };
        }
        out
    }

    /// Rows of unanswered plain writes to put back into a collection that was replaced.
    pub(crate) fn held_rows(&self, collection: &str) -> Vec<CollectionPatch> {
        self.outbox.held_rows(collection)
    }

    /// Records an applied snapshot of `keys` and `collections` at `seq`.
    pub(crate) fn commit_snapshot<'k>(
        &mut self,
        seq: u64,
        keys: impl IntoIterator<Item = &'k String>,
        collections: impl IntoIterator<Item = &'k String>,
    ) {
        self.continue_from(seq);
        if self.in_flight.is_empty() {
            return;
        }
        for key in keys {
            let gone = StatePatch::delete(key, PatchOrigin::Remote, "");
            self.supersede([&gone], seq, false, None);
        }
        for name in collections {
            let gone = CollectionPatch::clear(name, PatchOrigin::Remote, "");
            let gone = RowChange {
                patch: &gone,
                id: None,
                is_back: false,
            };
            self.supersede_rows([gone], seq, false, None);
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

    #[cfg(feature = "sync")]
    pub(crate) fn begin_writing(&mut self) {
        self.outbox.begin_writing();
    }

    #[cfg(feature = "sync")]
    pub(crate) fn end_writing(&mut self) {
        self.outbox.end_writing();
    }

    #[cfg(feature = "sync")]
    pub(crate) const fn written(&self) -> u64 {
        self.outbox.written()
    }

    #[cfg(feature = "sync")]
    /// Same as [`Self::sent_local`] for contents that were read when `written` was the count of
    /// inbound writes.
    pub(crate) fn sent_since(&mut self, tx_id: &str, sent: Sent, answerable: bool, written: u64) {
        let before = self.outbox.len();
        self.sent_local(tx_id, sent, answerable);
        if self.outbox.written() != written && self.outbox.len() > before {
            self.outbox.contend_last();
        }
    }

    /// Registers an outbound transaction of plain local writes, which a log of our own numbers
    /// unless `answerable`.
    pub(crate) fn sent_local(&mut self, tx_id: &str, sent: Sent, answerable: bool) {
        remember(&mut self.sent_tx_ids, tx_id);
        let seq = self.last_applied_seq;
        self.supersede(&sent.patches, seq, true, None);
        self.supersede_rows(rows_of(&sent), seq, true, None);
        if answerable && self.retries() {
            self.outbox.push(tx_id, sent, true);
        }
    }

    /// Records the LSN a local replay log gave to an outbound batch.
    pub(crate) fn sent_at(&mut self, frame: &WireFrame) {
        if let WireFrame::Patch { seq: Some(seq), .. } = frame {
            self.advance(*seq);
        }
    }

    /// Registers an in-flight transaction. `sent` is `None` if the caller sent it elsewhere.
    pub(crate) fn track(
        &mut self,
        tx_id: String,
        sent: Option<Sent>,
        settlement: Box<S>,
    ) -> Option<impl Sized + use<S>> {
        let mut keys = BTreeSet::new();
        let mut rows: BTreeMap<String, SentRows> = BTreeMap::new();
        if let Some(sent) = sent {
            keys.extend(sent.patches.iter().map(|p| p.key.clone()));
            for Row { id, patch } in &sent.rows {
                let own = rows.entry(patch.collection.clone()).or_default();
                own.clears |= patch.op == CollectionPatchOp::Clear;
                own.ids.extend(id.clone());
            }
            remember(&mut self.sent_tx_ids, &tx_id);
            self.outbox.push(&tx_id, sent, false);
        }
        self.next_order += 1;
        self.in_flight.insert(
            tx_id,
            InFlight {
                order: self.next_order,
                settlement: Some(settlement),
                keys,
                newer: BTreeMap::new(),
                rows,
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

    /// Same as [`Self::supersede`] for rows.
    fn supersede_rows<'p>(
        &mut self,
        rows: impl IntoIterator<Item = RowChange<'p>>,
        seq: u64,
        local: bool,
        by: Option<u64>,
    ) {
        if self.in_flight.values().all(|tx| tx.rows.is_empty()) {
            return;
        }
        let rows: Vec<_> = rows.into_iter().collect();
        let back: BTreeSet<_> = rows
            .iter()
            .filter(|row| row.is_back)
            .filter_map(|row| Some((&*row.patch.collection, row.id?)))
            .collect();
        for RowChange { patch, id, is_back } in &rows {
            let name = &*patch.collection;
            for tx in self.in_flight.values_mut() {
                if Some(tx.order) == by || *is_back {
                    continue;
                }
                let Some(sent) = tx.rows.get_mut(name) else {
                    continue;
                };
                let sent_later = by.is_some_and(|order| tx.order > order);
                let mark = |old: Option<&NewerMark>| NewerMark {
                    seq,
                    local,
                    early: sent_later && old.is_none_or(|old| old.early),
                    value: None,
                };
                if patch.op == CollectionPatchOp::Clear {
                    sent.newer.retain(|id, old| {
                        if back.contains(&(name, id)) {
                            return true;
                        }
                        old.mark = mark(Some(&old.mark));
                        old.patch = None;
                        sent_later
                    });
                    sent.whole = Some(mark(sent.whole.as_ref()));
                } else if let Some(id) = id.filter(|id| sent.clears || sent.ids.contains(*id)) {
                    let new = RowMark {
                        mark: mark(sent.newer.get(id).map(|old| &old.mark)),
                        patch: sent.clears.then(|| (*patch).clone()),
                    };
                    sent.newer.insert(id.clone(), new);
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
        ids: &'a [Option<String>],
        unsent: &BTreeMap<String, Unsent>,
    ) -> Delivery<'a, S> {
        let plain = seq
            .and_then(|_| self.outbox.release(tx_id, true))
            .filter(|released| released.plain);
        // The LSN already identifies a sequenced frame, and a restarted peer may repeat its ids.
        // Only what an ack or nack delivered ahead of the broadcast is a replay.
        if seq.is_some()
            && plain.is_none()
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
        let commits = entry.is_some() || plain.is_some();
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
            patches: under_newer(
                entry.as_ref().map(|tx| &tx.newer),
                state,
                unsent,
                Some(&self.outbox),
                |mark| mark.local,
            ),
            collections: rows_under(
                &self.outbox,
                rows_under_newer(
                    entry.as_ref().map(|tx| &tx.rows),
                    with_ids(collections, ids).filter(|row| accepted.contains(&*row.tx_id)),
                    |mark| mark.local,
                ),
            ),
            settlement: entry.as_mut().and_then(|tx| tx.settlement.take()),
            plain: plain.map(|released| (released.sent, false)),
            order: entry.map(|tx| tx.order),
            accepted,
        }
    }

    /// Lets a `patch` whose writes failed come again, which is not an echo then.
    pub(crate) fn abandon_patch(&mut self, tx_id: &str) {
        self.sent_tx_ids.retain(|id| id != tx_id);
    }

    /// Records a `patch` whose writes succeeded.
    pub(crate) fn commit_patch(&mut self, tx_id: &str, seq: Option<u64>, plan: &Delivery<'_, S>) {
        for id in &plan.accepted {
            remember(&mut self.received_tx_ids, id);
        }
        if plan.order.is_some()
            && let Some(tx) = self.in_flight.get_mut(tx_id)
        {
            tx.broadcast = true;
            self.complete_unanswered();
        }
        let at = seq.unwrap_or(self.last_applied_seq);
        self.supersede(plan.patches.iter().map(|p| &**p), at, false, plan.order);
        self.supersede_rows(plan.rows(), at, false, plan.order);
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
    fn is_late(&self, confirms: bool, tx_id: &str, seq: Option<u64>, plain: bool) -> bool {
        if plain || self.in_flight.contains_key(tx_id) {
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

    /// Whether an `ack` of plain writes overtook frames that are still missing. Its own frame brings
    /// the outcome then, on top of the older ones.
    pub(crate) fn defers_answer(&mut self, confirms: bool, tx_id: &str, seq: Option<u64>) -> bool {
        confirms && self.is_ahead(seq) && seq.is_some_and(|seq| self.outbox.commits_at(tx_id, seq))
    }

    /// Plans an `ack` (`confirms`) or `nack`: what the client sent, unless something newer
    /// arrived, then the authoritative payload.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the fields of the answer frames"
    )]
    pub(crate) fn plan_answer<'a>(
        &mut self,
        confirms: bool,
        tx_id: &str,
        seq: Option<u64>,
        patches: &'a [StatePatch],
        collections: &'a [CollectionPatch],
        ids: &'a [Option<String>],
        unsent: &BTreeMap<String, Unsent>,
    ) -> Delivery<'a, S> {
        let released = self.outbox.release(tx_id, confirms);
        let plain = released.as_ref().filter(|released| released.plain);
        let (patches, collections) = if self.is_late(confirms, tx_id, seq, plain.is_some()) {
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
        let rows = with_ids(collections, ids).filter(|row| accepted.contains(&*row.tx_id));
        let mut entry = self.in_flight.get_mut(tx_id);
        let newer = entry.as_ref().map(|tx| &tx.newer);
        let sent_rows = entry.as_ref().map(|tx| &tx.rows);
        let is_local = |mark: &NewerMark| mark.local;
        let held = Some(&self.outbox);
        let unnamed = |sent: &&StatePatch| {
            !patches
                .iter()
                .any(|p| p.key == sent.key && p.op != PatchOp::Fields)
        };
        let unnamed_row = |sent: &&Row| {
            !with_ids(collections, ids).any(|row| {
                row.collection == sent.patch.collection
                    && (row.op == CollectionPatchOp::Clear
                        || (sent.id.is_some() && row.id == sent.id))
            })
        };
        let mut out = Vec::new();
        let mut out_rows = Vec::new();
        match &released {
            // Refused, so what it hid shows again, with the other unanswered writes on top.
            Some(Released { plain: true, .. }) if !confirms => {
                let undone = payload.map(|p| Cow::Owned(self.outbox.under_held(&p)));
                out = under_newer(None, undone, unsent, None, is_local);
                let mut names = BTreeSet::new();
                for row in rows {
                    names.insert(row.collection.clone());
                    out_rows.push(row);
                }
                for name in names {
                    let kept = self.outbox.held_rows(&name);
                    out_rows.extend(kept.into_iter().map(RowWrite::kept));
                }
            }
            released => {
                if let Some(Released {
                    sent,
                    plain,
                    overtaken,
                }) = released
                    && confirms
                {
                    if !plain {
                        let outlives = |mark: &NewerMark| {
                            mark.local || seq.map_or(!mark.early, |s| mark.seq >= s)
                        };
                        let as_sent = sent.patches.iter().filter(unnamed).cloned();
                        let as_sent = as_sent.map(Cow::Owned);
                        out = under_newer(newer, as_sent, unsent, held, outlives);
                        let as_sent = sent.rows.iter().filter(unnamed_row).map(RowWrite::owned);
                        let as_sent = rows_under_newer(sent_rows, as_sent, outlives);
                        out_rows = rows_under(&self.outbox, as_sent);
                    } else if *overtaken || self.outbox.is_shared {
                        // A later write was committed first, and this one has replaced it.
                        if *overtaken {
                            let as_sent = sent.patches.iter().filter(unnamed).cloned();
                            let as_sent = as_sent.map(Cow::Owned);
                            out = under_newer(None, as_sent, unsent, held, is_local);
                        }
                        // Rows are sent as they were written, so inbound ones that another thread
                        // wrote before that can be in their place.
                        let as_sent = sent.rows.iter().map(RowWrite::owned);
                        out_rows = rows_under(&self.outbox, as_sent);
                    }
                }
                out.extend(under_newer(newer, payload, unsent, held, is_local));
                let rows = rows_under_newer(sent_rows, rows, is_local);
                out_rows.extend(rows_under(&self.outbox, rows));
            }
        }
        Delivery {
            patches: out,
            collections: out_rows,
            settlement: entry.as_mut().and_then(|tx| tx.settlement.take()),
            order: entry.map(|tx| tx.order),
            plain: released
                .filter(|released| released.plain)
                .map(|released| (released.sent, !confirms)),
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
        self.supersede_rows(plan.rows(), at, false, plan.order);
        if let Some((sent, false)) = &plan.plain {
            // Transactions committed after these writes replace them now, and older ones do not.
            self.supersede(&sent.patches, at, false, None);
            self.supersede_rows(rows_of(sent), at, false, None);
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

/// Whether default transaction ids differ between runs of the program.
const HAS_RANDOM_IDS: bool = cfg!(all(
    feature = "std",
    not(all(target_family = "wasm", target_os = "unknown"))
));

/// Capabilities of a session. An authority takes known transaction ids for repeats, so they must
/// not start over: `named` tells whether the application makes them.
pub(crate) fn own_capabilities(mut ours: Vec<WireCapability>, named: bool) -> Vec<WireCapability> {
    if !named && !HAS_RANDOM_IDS {
        ours.retain(|c| *c != WireCapability::Retry);
    }
    ours
}

/// Capabilities to answer a `hello` with. A session does not remember what it has decided.
pub(crate) fn answer_capabilities(
    ours: &[WireCapability],
    theirs: &[WireCapability],
) -> Vec<WireCapability> {
    let mut common = negotiate_capabilities(ours, theirs);
    common.retain(|c| *c != WireCapability::Retry);
    common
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

    fn only(patches: Vec<StatePatch>) -> Sent {
        let rows = Vec::new();
        Sent { patches, rows }
    }

    #[test]
    fn answers_release_their_transactions_without_a_broadcast() {
        let none = BTreeMap::new();
        let mut state = SessionState::<()>::new(0, None, false);
        for seq in 1..=50 {
            let tx_id = format!("cli:{seq}");
            let sent = StatePatch::set("x", WireValue::Int(1), PatchOrigin::Local, &*tx_id);
            drop(state.track(tx_id.clone(), Some(only(vec![sent])), Box::new(())));
            let plan = state.plan_answer(true, &tx_id, Some(seq), &[], &[], &[], &none);
            state.commit_answer(&tx_id, Some(seq), &plan);
            assert_eq!(state.last_applied_seq, seq);
            assert!(
                state.in_flight.len() <= 1,
                "only the last one may be broadcast"
            );
        }

        let sent = StatePatch::set("x", WireValue::Int(1), PatchOrigin::Local, "cli:51");
        drop(state.track("cli:51".to_owned(), Some(only(vec![sent])), Box::new(())));
        state.abandon("cli:51");
        assert!(!state.in_flight.contains_key("cli:51"));
        assert!(!contains(&state.sent_tx_ids, "cli:51"));
    }

    #[test]
    fn transactions_whose_answer_is_lost_after_the_broadcast_are_bounded() {
        let none = BTreeMap::new();
        let mut state = SessionState::<()>::new(0, None, false);
        let open = StatePatch::set("y", WireValue::Int(1), PatchOrigin::Local, "open");
        drop(state.track("open".to_owned(), Some(only(vec![open])), Box::new(())));
        for seq in 1..=200 {
            let tx_id = format!("cli:{seq}");
            let sent = [StatePatch::set(
                "x",
                WireValue::Int(1),
                PatchOrigin::Local,
                &*tx_id,
            )];
            drop(state.track(tx_id.clone(), Some(only(sent.to_vec())), Box::new(())));
            let plan = state.plan_patch(&tx_id, Some(seq), &sent, &[], &[], &none);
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
        let mut state = SessionState::<()>::new(0, None, false);
        for seq in 1..=count {
            let tx_id = format!("cli:{seq}");
            let sent = [x_patch(&tx_id)];
            drop(state.track(tx_id.clone(), Some(only(sent.to_vec())), Box::new(())));
            let plan = state.plan_patch(&tx_id, Some(seq), &sent, &[], &[], &none);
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
        let plan = state.plan_answer(ack, tx_id, seq, &patches, &rows, &[], &none);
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
        let plan = state.plan_answer(true, "other", Some(4), &[], &[], &[], &none);
        state.commit_answer("other", Some(4), &plan);
        assert!(applies(&mut state, true, "another", Some(4)));
        assert!(matches!(state.place(4), Position::Next));
        let frame = [x_patch("srv:4")];
        let plan = state.plan_patch("srv:4", Some(4), &frame, &[], &[], &none);
        state.commit_patch("srv:4", Some(4), &plan);
        assert!(!applies(&mut state, true, "another", Some(4)));

        // The broadcast of a plain write is an echo, so what the server changed is in the ack.
        let sent = [x_patch("cli:plain")];
        let patches = sent.to_vec();
        let rows = Vec::new();
        state.sent_local("cli:plain", Sent { patches, rows }, true);
        let plan = state.plan_patch("cli:plain", Some(5), &sent, &[], &[], &none);
        assert!(plan.is_empty());
        state.commit_patch("cli:plain", Some(5), &plan);
        assert!(applies(&mut state, true, "cli:plain", Some(5)));
    }
}
