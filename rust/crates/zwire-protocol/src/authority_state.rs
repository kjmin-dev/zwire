//! Log, decisions, and wire forms shared by the single-threaded and the thread-safe authority.
//! Nothing here runs user code, so callers may hold their borrow or lock.

use alloc::borrow::{Cow, ToOwned};
use alloc::collections::{BTreeMap, VecDeque};
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;

use crate::checkpoint::WireDecision;
use crate::collection::{CollectionPatch, CollectionPatchOp};
use crate::frame::{WireCapability, WireErrorCode, WireFrame};
use crate::sync_bridge::{PatchOp, PatchOrigin, StatePatch};
use crate::wire::{WireError, WireValue};

core::cfg_select! {
    feature = "std" => {
        use std::sync::OnceLock as OnceText;
        /// Shares a frame between the log and what is on its way to the peers.
        pub(crate) type FrameRef = Arc<SharedFrame>;
    }
    _ => {
        use core::cell::OnceCell as OnceText;
        /// Shares a frame between the log and what is on its way to the peers.
        pub(crate) type FrameRef = alloc::rc::Rc<SharedFrame>;
    }
}

/// A frame that goes to many peers and is encoded for the first one only.
pub struct SharedFrame {
    frame: WireFrame,
    json: OnceText<Arc<str>>,
}

impl fmt::Debug for SharedFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.frame.fmt(f)
    }
}

impl SharedFrame {
    pub(crate) const fn new(frame: WireFrame) -> Self {
        let json = OnceText::new();
        Self { frame, json }
    }

    /// The frame itself.
    #[inline]
    pub const fn frame(&self) -> &WireFrame {
        &self.frame
    }

    /// Same as [`WireFrame::to_json`], but every peer gets the same text.
    pub fn json(&self) -> Arc<str> {
        let text = self.json.get_or_init(|| Arc::from(self.frame.to_json()));
        Arc::clone(text)
    }
}

/// What a client sent.
#[derive(PartialEq)]
pub(crate) struct SentTx {
    pub(crate) tx_id: String,
    pub(crate) patches: Vec<StatePatch>,
    pub(crate) rows: Vec<CollectionPatch>,
}

#[derive(Clone)]
pub(crate) enum Decision {
    /// At this LSN, if it changed anything.
    Committed(Option<u64>),
    Refused {
        code: WireErrorCode,
        reason: Option<String>,
        retryable: Option<bool>,
    },
}

impl Decision {
    pub(crate) fn invalid(name: &str) -> Self {
        Self::Refused {
            code: WireErrorCode::invalid_value(),
            reason: Some(format!("invalid value for '{name}'")),
            retryable: None,
        }
    }

    /// For a client that already has as many undecided transactions as it may have.
    pub(crate) fn too_many() -> Self {
        Self::Refused {
            code: WireErrorCode::RateLimited,
            reason: Some("too many undecided transactions".to_owned()),
            retryable: Some(true),
        }
    }

    fn to_public(&self, tx_id: &str) -> WireDecision {
        let tx_id = tx_id.to_owned();
        match self.clone() {
            Self::Committed(seq) => WireDecision::Committed { tx_id, seq },
            Self::Refused {
                code,
                reason,
                retryable,
            } => WireDecision::Refused {
                tx_id,
                code,
                reason,
                retryable,
            },
        }
    }
}

/// Name of the first key or collection of `sent` with a value that does not decode, and why.
///
/// `read` gives the present value of a key, and `check` tells whether a value of it decodes.
pub(crate) fn find_invalid(
    sent: &SentTx,
    read: impl Fn(&str) -> Option<WireValue>,
    check: impl Fn(&str, &WireValue) -> Result<(), WireError>,
    check_row: impl Fn(&CollectionPatch) -> Result<(), WireError>,
) -> Option<(&str, WireError)> {
    // Later changes of a key build on earlier ones.
    let mut values: BTreeMap<&str, Option<Cow<'_, WireValue>>> = BTreeMap::new();
    for patch in &sent.patches {
        let key = &*patch.key;
        let value = match patch.op {
            PatchOp::Delete => None,
            PatchOp::Set => Some(Cow::Borrowed(&patch.value)),
            PatchOp::Fields => {
                let now = values.remove(key);
                let now = now.unwrap_or_else(|| read(key).map(Cow::Owned));
                let mut object = match now.map(Cow::into_owned) {
                    Some(WireValue::Object(object)) => object,
                    _ => BTreeMap::new(),
                };
                object.retain(|field, _| !patch.deletes.contains(field));
                object.extend(patch.fields.clone());
                Some(Cow::Owned(WireValue::Object(object)))
            }
        };
        if let Some(value) = &value
            && let Err(error) = check(key, value)
        {
            return Some((key, error));
        }
        values.insert(key, value);
    }
    sent.rows.iter().find_map(|row| {
        let error = check_row(row).err()?;
        Some((&*row.collection, error))
    })
}

/// What to tell the sender of a decided transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// It was committed as it is.
    AsSent,
    /// The frame has what became of it.
    Frame,
    /// What is there now, as it may be newer.
    Now,
}

/// A client that the authority serves.
pub(crate) struct Link {
    pub(crate) name: Option<String>,
    pub(crate) capabilities: Vec<WireCapability>,
    /// Head of the log that it was brought up to when it introduced itself.
    pub(crate) joined: Option<u64>,
    /// Number of its transactions that wait for a decision.
    pub(crate) undecided: usize,
}

impl Link {
    pub(crate) const fn new() -> Self {
        Self {
            name: None,
            capabilities: Vec::new(),
            joined: None,
            undecided: 0,
        }
    }

    pub(crate) fn retries(&self) -> bool {
        self.capabilities.contains(&WireCapability::Retry)
    }

    /// Whether an id that it sends again is a repeat, whatever the contents. Before its `hello` it
    /// may be a client that retries.
    pub(crate) fn repeats(&self) -> bool {
        self.joined.is_none() || self.retries()
    }

    /// Whether it still needs the commit at `seq`.
    pub(crate) fn needs(&self, seq: u64) -> bool {
        self.joined.is_some_and(|joined| joined < seq)
    }
}

pub(crate) struct AuthorityLog {
    head_seq: u64,
    size: usize,
    frames: VecDeque<FrameRef>,
    /// With the contents for clients whose ids may start over, which only these can tell from a
    /// repeat.
    decided: BTreeMap<Arc<str>, (Decision, Option<Arc<SentTx>>)>,
    order: VecDeque<Arc<str>>,
    history_size: usize,
}

impl AuthorityLog {
    pub(crate) fn new(initial_seq: u64, size: usize, history_size: usize) -> Self {
        Self {
            head_seq: initial_seq,
            size: size.max(1),
            frames: VecDeque::new(),
            decided: BTreeMap::new(),
            order: VecDeque::new(),
            history_size: history_size.max(1),
        }
    }

    pub(crate) const fn head_seq(&self) -> u64 {
        self.head_seq
    }

    pub(crate) fn append(
        &mut self,
        tx_id: String,
        patches: Vec<StatePatch>,
        collections: Vec<CollectionPatch>,
    ) -> FrameRef {
        self.head_seq += 1;
        let frame = FrameRef::new(SharedFrame::new(WireFrame::Patch {
            tx_id,
            seq: Some(self.head_seq),
            patches,
            collections,
            requires_ack: None,
        }));
        if self.frames.len() == self.size {
            self.frames.pop_front();
        }
        self.frames.push_back(FrameRef::clone(&frame));
        frame
    }

    /// Frames after `seq`, or `None` if only a snapshot can replace them.
    pub(crate) fn since(&self, seq: u64) -> Option<Vec<FrameRef>> {
        let missed = usize::try_from(self.head_seq.checked_sub(seq)?).ok()?;
        let from = self.frames.len().checked_sub(missed)?;
        Some(self.frames.range(from..).cloned().collect())
    }

    /// Remembers a decision. `retries` tells whether the client never uses an id twice.
    pub(crate) fn decide(&mut self, sent: &Arc<SentTx>, retries: bool, decision: Decision) {
        let tx_id: Arc<str> = Arc::from(&*sent.tx_id);
        let decided = (decision, (!retries).then(|| Arc::clone(sent)));
        if self.decided.insert(Arc::clone(&tx_id), decided).is_some() {
            return;
        }
        if self.order.len() == self.history_size
            && let Some(oldest) = self.order.pop_front()
        {
            self.decided.remove(&oldest);
        }
        self.order.push_back(tx_id);
    }

    pub(crate) fn decision(&self, tx_id: &str) -> Option<&Decision> {
        self.decided.get(tx_id).map(|(decision, _)| decision)
    }

    /// Decisions for clients that never use an id twice. Only the contents tell a repeat of the
    /// others, and those do not send them again.
    pub(crate) fn decisions(&self) -> Vec<WireDecision> {
        let decided = self.order.iter().filter_map(|tx_id| {
            let (decision, sent) = self.decided.get(tx_id)?;
            sent.is_none().then(|| decision.to_public(tx_id))
        });
        decided.collect()
    }

    /// Takes the decisions of another log over, or of this one if `is_same`. Only then do its
    /// numbers mean something; clients take the values that are there now for the outcome otherwise.
    pub(crate) fn restore(&mut self, decisions: Vec<WireDecision>, is_same: bool) {
        for decision in decisions {
            let (tx_id, decision) = match decision {
                WireDecision::Committed { tx_id, seq } => {
                    (tx_id, Decision::Committed(seq.filter(|_| is_same)))
                }
                WireDecision::Refused {
                    tx_id,
                    code,
                    reason,
                    retryable,
                } => (
                    tx_id,
                    Decision::Refused {
                        code,
                        reason,
                        retryable,
                    },
                ),
            };
            self.decide(&Arc::new(sent_tx(&tx_id, &[], &[])), true, decision);
        }
    }

    /// Whether `sent` has been decided before. `trusted` tells whether the id alone proves it.
    pub(crate) fn is_repeat(&self, sent: &SentTx, trusted: bool) -> bool {
        self.decided.get(&*sent.tx_id).is_some_and(|(_, known)| {
            trusted || known.as_ref().is_none_or(|known| **known == *sent)
        })
    }
}

/// Takes a frame without an LSN apart. Peers tell transactions apart by the ids inside, too.
pub(crate) fn sent_tx(
    tx_id: &str,
    patches: &[StatePatch],
    collections: &[CollectionPatch],
) -> SentTx {
    let mut sent = SentTx {
        tx_id: tx_id.to_owned(),
        patches: patches.to_vec(),
        rows: collections.to_vec(),
    };
    for patch in &mut sent.patches {
        patch.origin = PatchOrigin::Local;
        tx_id.clone_into(&mut patch.tx_id);
    }
    for row in &mut sent.rows {
        row.origin = PatchOrigin::Local;
        tx_id.clone_into(&mut row.tx_id);
    }
    sent
}

/// Whether `patch` leaves a key at the value it has `now`.
pub(crate) fn has_taken(patch: &StatePatch, now: Option<&WireValue>) -> bool {
    match patch.op {
        PatchOp::Set => now == Some(&patch.value),
        PatchOp::Delete => now.is_none(),
        PatchOp::Fields => now.and_then(WireValue::as_object).is_some_and(|object| {
            let mut fields = patch.fields.iter();
            fields.all(|(f, v)| object.get(f) == Some(v))
                && !patch.deletes.iter().any(|f| object.contains_key(f))
        }),
    }
}

/// Whether both make the same changes, whoever sent them.
pub(crate) fn same_rows(a: &[CollectionPatch], b: &[CollectionPatch]) -> bool {
    let same = |(a, b): (&CollectionPatch, &CollectionPatch)| {
        a.op == b.op && a.collection == b.collection && a.item == b.item && a.id == b.id
    };
    a.len() == b.len() && a.iter().zip(b).all(same)
}

/// The value of `key` as a patch.
pub(crate) fn value_patch(key: &str, now: Option<WireValue>, tx_id: &str) -> StatePatch {
    match now {
        Some(value) => StatePatch::set(key, value, PatchOrigin::Local, tx_id),
        None => StatePatch::delete(key, PatchOrigin::Local, tx_id),
    }
}

/// Answers a decided transaction with `patches` and `rows` on top of its decision.
pub(crate) fn answer_frame(
    tx_id: &str,
    decision: Decision,
    patches: Vec<StatePatch>,
    rows: Vec<CollectionPatch>,
) -> WireFrame {
    let tx_id = tx_id.to_owned();
    let patches = (!patches.is_empty()).then_some(patches);
    let collections = (!rows.is_empty()).then_some(rows);
    match decision {
        Decision::Committed(seq) => WireFrame::Ack {
            tx_id,
            seq,
            patches,
            collections,
        },
        Decision::Refused {
            code,
            reason,
            retryable,
        } => WireFrame::Nack {
            tx_id,
            code,
            reason,
            seq: None,
            retryable,
            patches,
            collections,
        },
    }
}

/// `frame` without what `see` hides, or `None` if that is nothing. An empty frame still accounts
/// for its LSN.
pub(crate) fn view_of(frame: &WireFrame, see: &dyn Fn(&str) -> bool) -> Option<WireFrame> {
    match frame {
        WireFrame::Patch {
            tx_id,
            seq,
            patches,
            collections,
            requires_ack,
        } => {
            if patches.iter().all(|p| see(&p.key)) && collections.iter().all(|c| see(&c.collection))
            {
                return None;
            }
            let patches = patches.iter().filter(|p| see(&p.key)).cloned().collect();
            let rows = collections.iter().filter(|c| see(&c.collection));
            Some(WireFrame::Patch {
                tx_id: tx_id.clone(),
                seq: *seq,
                patches,
                collections: rows.cloned().collect(),
                requires_ack: *requires_ack,
            })
        }
        WireFrame::Snapshot {
            seq,
            state,
            collections,
        } => {
            let mut state = state.clone();
            let mut collections = collections.clone();
            state.retain(|key, _| see(key));
            collections.retain(|name, _| see(name));
            Some(WireFrame::Snapshot {
                seq: *seq,
                state,
                collections,
            })
        }
        _ => None,
    }
}

/// Changes that bring the rows named by `patches` to what they are now. `read_row` gives the wire
/// id of the row a patch is about and that row, and `read_all` every row of a collection.
pub(crate) fn rows_now(
    patches: &[CollectionPatch],
    tx_id: &str,
    read_row: impl Fn(&CollectionPatch) -> Option<(WireValue, Option<WireValue>)>,
    read_all: impl Fn(&str) -> Option<Vec<WireValue>>,
) -> Vec<CollectionPatch> {
    let mut whole: Vec<&str> = Vec::new();
    let mut seen: Vec<(&str, WireValue)> = Vec::new();
    let mut rows = Vec::new();
    let is_whole = |patch: &CollectionPatch| patch.op == CollectionPatchOp::Clear;
    for name in patches
        .iter()
        .filter(|p| is_whole(p))
        .map(|p| &*p.collection)
    {
        if !whole.contains(&name) {
            whole.push(name);
        }
    }
    for patch in patches {
        let name = &*patch.collection;
        if whole.contains(&name) {
            continue;
        }
        let Some((id, row)) = read_row(patch) else {
            whole.push(name);
            continue;
        };
        if seen.contains(&(name, id.clone())) {
            continue;
        }
        rows.push(match row {
            Some(row) => CollectionPatch::upsert(name, row, PatchOrigin::Local, tx_id),
            None => CollectionPatch::delete(name, id.clone(), PatchOrigin::Local, tx_id),
        });
        seen.push((name, id));
    }
    for name in whole {
        rows.retain(|row| row.collection != name);
        rows.push(CollectionPatch::clear(name, PatchOrigin::Local, tx_id));
        for row in read_all(name).unwrap_or_default() {
            rows.push(CollectionPatch::upsert(
                name,
                row,
                PatchOrigin::Local,
                tx_id,
            ));
        }
    }
    rows
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::*;

    #[test]
    fn the_log_keeps_the_latest_frames_and_forgets_the_oldest_decisions() {
        let sent = |id: &str| Arc::new(sent_tx(id, &[], &[]));
        let mut log = AuthorityLog::new(10, 3, 2);
        assert_eq!(log.since(10).map(|frames| frames.len()), Some(0));
        assert!(log.since(9).is_none(), "nothing is known about LSN 10");
        for seq in 11..=15 {
            let frame = log.append(format!("srv:{seq}"), Vec::new(), Vec::new());
            assert!(matches!(frame.frame(), WireFrame::Patch { seq: Some(s), .. } if *s == seq));
            let decision = Decision::Committed(Some(seq));
            log.decide(&sent(&format!("cli:{seq}")), true, decision);
        }
        assert_eq!(log.head_seq(), 15);
        assert_eq!(log.since(12).map(|frames| frames.len()), Some(3));
        assert!(log.since(11).is_none(), "evicted");
        assert!(log.since(16).is_none(), "ahead of the head");
        assert!(log.decision("cli:13").is_none());
        assert!(log.decision("cli:14").is_some());
        // Deciding again does not count twice.
        log.decide(&sent("cli:14"), true, Decision::Committed(None));
        log.decide(&sent("cli:16"), true, Decision::Committed(None));
        assert!(log.decision("cli:14").is_none());
        assert!(log.decision("cli:15").is_some());
    }

    #[test]
    fn the_text_of_a_shared_frame_is_encoded_once() {
        let mut log = AuthorityLog::new(0, 1, 1);
        let patch = StatePatch::set("x", WireValue::Int(1), PatchOrigin::Local, "t");
        let frame = log.append("t".to_owned(), vec![patch], Vec::new());
        assert_eq!(&*frame.json(), frame.frame().to_json());
        assert!(Arc::ptr_eq(&frame.json(), &frame.json()));
    }
}
