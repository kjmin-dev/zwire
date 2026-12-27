//! Single source of truth for any number of v5 clients of a [`Scope`].

use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::format;
use alloc::rc::{Rc, Weak};
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::fmt;
use core::mem::DropGuard;

use zwire_core::internal::{
    ScopeInstrumentation, alloc_token, find_atom_key, find_keyed_atom, get_committed_val,
    keyed_atoms, register_instrumentation, remove_flush_hook, report_error, schedule_flush_hook,
};
use zwire_core::{CleanupFn, ErrorSource, HookGuard, NodeId, Scope, WeakScope};

use crate::authority_state::{
    AuthorityLog, Decision, FrameRef, Link, Outcome, SentTx, SharedFrame, answer_frame,
    find_invalid, has_taken, rows_now, same_rows, sent_tx, value_patch, view_of,
};
use crate::checkpoint::WireCheckpoint;
use crate::collection::{
    CollectionBridgeTarget, CollectionPatch, CollectionWireDelta, local_patches,
};
use crate::frame::{WireCapability, WireErrorCode, WireFrame, negotiate_capabilities};
use crate::session::{WireFrameAdapter, random_name};
use crate::session_state::{HeldPanic, is_foreign_log, log_name};
use crate::ssr::{WireRegistry, dehydrate, delete_keyed, hydrate};
use crate::sync_bridge::{
    PendingLocalPatch, StatePatch, apply_remote_state_patch, diff_object_into_pending,
    latest_committed, materialize_pending_patches,
};
use crate::wire::{WireError, WireValue};

type Filter = Rc<dyn Fn(&str) -> bool>;
type WriteFn = Box<dyn FnOnce()>;
type OnTransaction = Rc<dyn Fn(WireTransaction)>;

/// Configuration of a [`WireAuthority`].
pub struct WireAuthorityOptions {
    log_id: Option<String>,
    initial_seq: Option<u64>,
    restore: Option<WireCheckpoint>,
    replay_size: usize,
    history_size: usize,
    max_undecided: usize,
    peer_id: Option<String>,
    capabilities: Vec<WireCapability>,
    collections: BTreeMap<String, Rc<dyn CollectionBridgeTarget>>,
    filter: Option<Filter>,
    field_deltas: bool,
    create_tx_id: Option<Rc<dyn Fn() -> String>>,
    heartbeat_ms: Option<u64>,
    on_transaction: Option<OnTransaction>,
}

impl Default for WireAuthorityOptions {
    fn default() -> Self {
        Self {
            log_id: None,
            initial_seq: None,
            restore: None,
            replay_size: 1024,
            history_size: 8192,
            max_undecided: 8192,
            peer_id: None,
            capabilities: vec![
                WireCapability::Ack,
                WireCapability::Collections,
                WireCapability::Fields,
                WireCapability::Heartbeat,
                WireCapability::Resume,
                WireCapability::Retry,
                WireCapability::Tombstone,
            ],
            collections: BTreeMap::new(),
            filter: None,
            field_deltas: true,
            create_tx_id: None,
            heartbeat_ms: None,
            on_transaction: None,
        }
    }
}

impl fmt::Debug for WireAuthorityOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WireAuthorityOptions")
            .field("log_id", &self.log_id)
            .field("initial_seq", &self.initial_seq)
            .field("replay_size", &self.replay_size)
            .field("history_size", &self.history_size)
            .field("max_undecided", &self.max_undecided)
            .finish_non_exhaustive()
    }
}

impl WireAuthorityOptions {
    /// Creates default options: a new log, and every transaction of a client is accepted.
    pub fn new() -> Self {
        Self::default()
    }

    /// Names the log on the wire. The default is random with the `std` feature, which is right
    /// unless the state and [`Self::initial_seq`] of an earlier authority are restored without
    /// losing a frame it has sent. Where there is no randomness, without `std` or on
    /// `wasm32-unknown-unknown`, every start has to set a new name.
    pub fn log_id(mut self, id: impl Into<String>) -> Self {
        self.log_id = Some(id.into());
        self
    }

    /// Head LSN of the log that is continued.
    pub const fn initial_seq(mut self, seq: u64) -> Self {
        self.initial_seq = Some(seq);
        self
    }

    /// Takes over the state, the rows, and the decisions of an earlier authority.
    ///
    /// This one starts a new log, so clients get a snapshot. To continue the earlier log, pass its
    /// `log_id` to [`Self::log_id`]. That requires that not a single commit was made after the
    /// checkpoint. Values that do not decode are reported to the scope and left out, and so are all
    /// rows of a collection with a row that does not decode.
    pub fn restore(mut self, checkpoint: WireCheckpoint) -> Self {
        self.restore = Some(checkpoint);
        self
    }

    /// Frames kept for clients that reconnect (1024 by default). Older ones get a snapshot.
    pub const fn replay_size(mut self, frames: usize) -> Self {
        self.replay_size = frames;
        self
    }

    /// Decided transactions kept to recognize repeated ones (8192 by default).
    pub const fn history_size(mut self, transactions: usize) -> Self {
        self.history_size = transactions;
        self
    }

    /// Transactions of one connection that may wait for the decision of [`Self::on_transaction`]
    /// (8192 by default). While there are that many, further ones are refused with
    /// [`WireErrorCode::RateLimited`].
    pub const fn max_undecided(mut self, transactions: usize) -> Self {
        self.max_undecided = transactions;
        self
    }

    /// Name of this peer in `welcome`.
    pub fn peer_id(mut self, id: impl Into<String>) -> Self {
        self.peer_id = Some(id.into());
        self
    }

    /// Capabilities to offer.
    pub fn capabilities(mut self, capabilities: Vec<WireCapability>) -> Self {
        self.capabilities = capabilities;
        self
    }

    /// Shares `collection` as `name`.
    pub fn bind_collection<C: CollectionBridgeTarget>(
        mut self,
        name: impl Into<String>,
        collection: C,
    ) -> Self {
        self.collections.insert(name.into(), Rc::new(collection));
        self
    }

    /// Selects the keys and collections to share.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + 'static) -> Self {
        self.filter = Some(Rc::new(f));
        self
    }

    /// Whether changes of an object are sent as `op: "fields"` (true by default).
    pub const fn field_deltas(mut self, enabled: bool) -> Self {
        self.field_deltas = enabled;
        self
    }

    /// Customizes the ids of transactions made by the server itself.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + 'static) -> Self {
        self.create_tx_id = Some(Rc::new(f));
        self
    }

    /// Heartbeat interval to recommend in `welcome`.
    pub const fn heartbeat_ms(mut self, ms: u64) -> Self {
        self.heartbeat_ms = Some(ms);
        self
    }

    /// Decides on the transactions of clients, now or later. Without it, all are accepted.
    pub fn on_transaction(mut self, f: impl Fn(WireTransaction) + 'static) -> Self {
        self.on_transaction = Some(Rc::new(f));
        self
    }
}

struct Peer {
    id: u64,
    adapter: Box<dyn WireFrameAdapter>,
    filter: Option<Filter>,
    link: RefCell<Link>,
    cleanup: RefCell<Option<CleanupFn>>,
    closed: Cell<bool>,
}

impl Peer {
    fn sees(&self, key: &str) -> bool {
        self.filter.as_ref().is_none_or(|see| see(key))
    }

    fn view(&self, frame: &FrameRef) -> FrameRef {
        let see = self.filter.as_ref();
        let view = see.and_then(|see| view_of(frame.frame(), &**see));
        view.map_or_else(
            || FrameRef::clone(frame),
            |v| FrameRef::new(SharedFrame::new(v)),
        )
    }
}

struct Open {
    peer: Rc<Peer>,
    sent: Arc<SentTx>,
    /// Sent more than once, and maybe not with the same contents.
    repeated: bool,
}

/// A frame for all peers, or an answer to one, in the order of the log.
struct Outgoing {
    /// Head of the log when it was queued.
    head: u64,
    frame: Option<FrameRef>,
    answer: Option<(Rc<Peer>, Arc<SentTx>, Outcome)>,
}

type Captured = (BTreeMap<String, PendingLocalPatch>, Vec<CollectionPatch>);

struct Inner {
    scope: WeakScope,
    reg: Rc<WireRegistry>,
    log_id: String,
    log_name: String,
    peer_id: String,
    capabilities: Vec<WireCapability>,
    collections: BTreeMap<String, Rc<dyn CollectionBridgeTarget>>,
    /// Bound collections that are not shared.
    hidden: BTreeMap<String, Rc<dyn CollectionBridgeTarget>>,
    filter: Option<Filter>,
    field_deltas: bool,
    heartbeat_ms: Option<u64>,
    mk_tx_id: Rc<dyn Fn() -> String>,
    on_transaction: Option<OnTransaction>,
    max_undecided: usize,
    /// Number of connections so far.
    connections: Cell<u64>,
    log: RefCell<AuthorityLog>,
    open: RefCell<BTreeMap<String, Open>>,
    /// Replaced when it changes, so that sending needs no copy.
    peers: RefCell<Rc<[Rc<Peer>]>>,
    pending: RefCell<BTreeMap<String, PendingLocalPatch>>,
    pending_rows: RefCell<BTreeMap<String, Vec<CollectionWireDelta>>>,
    /// Whether the states of a transaction are being written, which are logged as they were sent.
    applying: Cell<bool>,
    /// Snapshot at the head of the log, and the keys it was made of.
    snapshot: RefCell<Option<(Vec<(String, NodeId)>, FrameRef)>>,
    outgoing: RefCell<VecDeque<Outgoing>>,
    sending: Cell<bool>,
    disposed: Cell<bool>,
    flush_token: u64,
}

impl Inner {
    fn is_shared(&self, key: &str) -> bool {
        self.filter.as_ref().is_none_or(|f| f(key))
    }

    fn read_key(&self, scope: &Scope, key: &str) -> Option<WireValue> {
        let id = find_keyed_atom(scope, key).filter(|_| !self.reg.is_tombstone(key))?;
        self.reg.encode(id, &get_committed_val(scope, id).ok()?)
    }

    fn read_rows(&self, patches: &[CollectionPatch], tx_id: &str) -> Vec<CollectionPatch> {
        let row = |patch: &CollectionPatch| {
            let target = self.collections.get(&patch.collection)?;
            let id = match &patch.item {
                Some(item) => target.row_id(item)?,
                None => patch.id.clone()?,
            };
            let row = target.read_row(&id);
            Some((id, row))
        };
        rows_now(patches, tx_id, row, |name| {
            Some(self.collections.get(name)?.snapshot_wire())
        })
    }

    fn append(
        &self,
        tx_id: &str,
        patches: Vec<StatePatch>,
        rows: Vec<CollectionPatch>,
    ) -> Option<FrameRef> {
        if patches.is_empty() && rows.is_empty() {
            return None;
        }
        self.snapshot.take();
        let mut log = self.log.borrow_mut();
        Some(log.append(tx_id.to_owned(), patches, rows))
    }

    fn take(&self, tx_id: &str) -> Captured {
        let states = self.pending.take();
        (states, local_patches(self.pending_rows.take(), tx_id))
    }

    /// Logs what was written since the last call.
    fn flush(&self) {
        if self.disposed.get()
            || (self.pending.borrow().is_empty() && self.pending_rows.borrow().is_empty())
        {
            return;
        }
        let tx_id = (self.mk_tx_id)();
        let (states, rows) = self.take(&tx_id);
        let patches = materialize_pending_patches(states, &tx_id);
        let frame = self.append(&tx_id, patches, rows);
        if frame.is_some() {
            self.emit(frame, None);
        }
    }

    /// Sends in the order of the log, also if a transport delivers at once and causes more commits.
    fn emit(&self, frame: Option<FrameRef>, answer: Option<(Rc<Peer>, Arc<SentTx>, Outcome)>) {
        let head = self.log.borrow().head_seq();
        self.outgoing.borrow_mut().push_back(Outgoing {
            head,
            frame,
            answer,
        });
        if self.sending.replace(true) {
            return;
        }
        let mut held = HeldPanic::default();
        {
            let _guard = DropGuard::new((), |()| self.sending.set(false));
            loop {
                let next = self.outgoing.borrow_mut().pop_front();
                let Some(item) = next else { break };
                self.deliver(&item, &mut held);
            }
        }
        held.release();
    }

    fn deliver(&self, item: &Outgoing, held: &mut HeldPanic) {
        let sender = item.answer.as_ref().map(|(peer, ..)| peer);
        if let Some(frame) = &item.frame {
            // Peers that share a filter share what it leaves of the frame.
            let mut views: Vec<(&Filter, FrameRef)> = Vec::new();
            let peers = Rc::clone(&*self.peers.borrow());
            for peer in peers.iter() {
                let answered = sender.is_some_and(|sender| Rc::ptr_eq(sender, peer));
                let wanted = {
                    let link = peer.link.borrow();
                    link.needs(item.head)
                        && !(answered && link.capabilities.contains(&WireCapability::Ack))
                };
                if !wanted || peer.closed.get() {
                    continue;
                }
                // One broken transport must not keep the others from getting it.
                held.guard(|| {
                    let Some(see) = &peer.filter else {
                        peer.adapter.send_shared(frame);
                        return;
                    };
                    let known = views.iter().position(|(f, _)| Rc::ptr_eq(f, see));
                    let at = known.unwrap_or_else(|| {
                        views.push((see, peer.view(frame)));
                        views.len() - 1
                    });
                    peer.adapter.send_shared(&views[at].1);
                });
            }
        }
        if let Some((peer, sent, outcome)) = &item.answer {
            held.guard(|| self.answer(item, peer, sent, *outcome));
        }
    }

    fn answer(&self, item: &Outgoing, peer: &Rc<Peer>, sent: &SentTx, outcome: Outcome) {
        if peer.closed.get() {
            return;
        }
        let (Some(scope), Some(decision)) = (
            self.scope.upgrade(),
            self.log.borrow().decision(&sent.tx_id).cloned(),
        ) else {
            return;
        };
        // A peer that has joined since got a state which may be newer than the outcome.
        let joined = peer.link.borrow().joined;
        let outcome = if joined.is_some_and(|joined| joined >= item.head) {
            Outcome::Now
        } else {
            outcome
        };
        let (patches, rows) = match (outcome, &item.frame) {
            (Outcome::AsSent, _) => (Vec::new(), Vec::new()),
            (Outcome::Frame, Some(frame)) => match peer.view(frame).frame() {
                WireFrame::Patch {
                    patches,
                    collections,
                    ..
                } => (patches.clone(), collections.clone()),
                _ => (Vec::new(), Vec::new()),
            },
            _ => {
                let sees = |key: &str| peer.sees(key) && self.is_shared(key);
                let keys: BTreeSet<&str> = sent.patches.iter().map(|p| &*p.key).collect();
                let patches = keys
                    .into_iter()
                    .filter(|key| sees(key))
                    .map(|key| value_patch(key, self.read_key(&scope, key), &sent.tx_id))
                    .collect();
                let mut rows = sent.rows.clone();
                rows.retain(|r| {
                    sees(&r.collection) && self.collections.contains_key(&r.collection)
                });
                (patches, self.read_rows(&rows, &sent.tx_id))
            }
        };
        peer.adapter
            .send(&answer_frame(&sent.tx_id, decision, patches, rows));
    }

    fn decide(&self, peer: &Peer, sent: &Arc<SentTx>, decision: Decision) {
        let retries = peer.link.borrow().retries();
        self.log.borrow_mut().decide(sent, retries, decision);
    }

    fn refuse(
        &self,
        peer: Rc<Peer>,
        sent: Arc<SentTx>,
        code: WireErrorCode,
        reason: Option<String>,
        retryable: Option<bool>,
    ) {
        let decision = Decision::Refused {
            code,
            reason,
            retryable,
        };
        self.refuse_with(peer, sent, decision);
    }

    fn refuse_with(&self, peer: Rc<Peer>, sent: Arc<SentTx>, decision: Decision) {
        self.decide(&peer, &sent, decision);
        self.emit(None, Some((peer, sent, Outcome::Now)));
    }

    fn write_as_sent(&self, scope: &Scope, sent: &SentTx) -> Result<(), WireError> {
        {
            let _guard = DropGuard::new(self.applying.replace(true), |was| self.applying.set(was));
            for patch in &sent.patches {
                apply_remote_state_patch(scope, &self.reg, &BTreeMap::new(), None, patch);
            }
        }
        sent.rows.iter().try_for_each(|row| {
            let target = self.collections.get(&row.collection);
            target.map_or(Ok(()), |target| target.apply_patch(row))
        })
    }

    fn commit(&self, open: Open, write: Option<WriteFn>) {
        let Some(scope) = self.scope.upgrade() else {
            return;
        };
        let Open {
            peer,
            sent,
            repeated,
        } = open;
        // Values written before this transaction get the lower numbers.
        self.flush();
        // What was sent may not fit anymore if others have written since.
        if write.is_none()
            && let Some(decision) = self.invalid(&scope, &sent)
        {
            self.refuse_with(peer, sent, decision);
            return;
        }
        let mut held = HeldPanic::default();
        let mut failed = HeldPanic::default();
        held.guard(|| {
            // What follows from the commit, such as the writes of effects, is logged after it.
            scope.batch(|| {
                let as_sent = write.is_none();
                let written = failed.guard(|| match write {
                    Some(write) => {
                        write();
                        Ok(())
                    }
                    None => self.write_as_sent(&scope, &sent),
                });
                let tx_id = &*sent.tx_id;
                let (states, rows) = self.take(tx_id);
                let as_sent = as_sent
                    && matches!(written, Some(Ok(())))
                    && states.is_empty()
                    && same_rows(&rows, &sent.rows)
                    && sent
                        .patches
                        .iter()
                        .all(|p| has_taken(p, self.read_key(&scope, &p.key).as_ref()));
                let (patches, rows) = if as_sent {
                    (sent.patches.clone(), rows)
                } else {
                    // The frame has to tell the sender what became of everything that it wrote.
                    let own: BTreeSet<&str> = sent.patches.iter().map(|p| &*p.key).collect();
                    let now = own.iter();
                    let mut patches: Vec<_> = now
                        .map(|key| value_patch(key, self.read_key(&scope, key), tx_id))
                        .collect();
                    let mut others = materialize_pending_patches(states, tx_id);
                    others.retain(|p| !own.contains(&*p.key));
                    patches.extend(others);
                    let named: Vec<_> = sent.rows.iter().cloned().chain(rows).collect();
                    (patches, self.read_rows(&named, tx_id))
                };
                if written == Some(Ok(())) {
                    let frame = self.append(tx_id, patches, rows);
                    let seq = frame.as_ref().map(|_| self.log.borrow().head_seq());
                    let outcome = match frame {
                        None => Outcome::Now,
                        Some(_) if as_sent && !repeated => Outcome::AsSent,
                        Some(_) => Outcome::Frame,
                    };
                    self.decide(&peer, &sent, Decision::Committed(seq));
                    self.emit(frame, Some((peer, sent, outcome)));
                    return;
                }
                // Whatever was written before it failed is part of the scope, so clients have to
                // get it.
                let own = (self.mk_tx_id)();
                let relabel = |mut p: StatePatch| {
                    p.tx_id.clone_from(&own);
                    p
                };
                let relabel_row = |mut p: CollectionPatch| {
                    p.tx_id.clone_from(&own);
                    p
                };
                let patches = patches.into_iter().map(relabel).collect();
                let rows = rows.into_iter().map(relabel_row).collect();
                let frame = self.append(&own, patches, rows);
                if frame.is_some() {
                    self.emit(frame, None);
                }
                if let Some(Err(err)) = written {
                    let message = format!("zwire-protocol: invalid row in '{tx_id}': {err}");
                    report_error(&scope, &message, ErrorSource::Effect);
                    self.refuse(peer, sent, WireErrorCode::invalid_value(), None, None);
                } else {
                    self.refuse(peer, sent, WireErrorCode::Internal, None, None);
                }
            });
        });
        failed.absorb(held);
        failed.release();
    }

    /// Refuses a transaction with a value that does not decode.
    fn invalid(&self, scope: &Scope, sent: &SentTx) -> Option<Decision> {
        let row = |row: &CollectionPatch| {
            let target = self.collections.get(&row.collection);
            target.map_or(Ok(()), |target| target.check_patch(row))
        };
        let (name, error) = find_invalid(
            sent,
            |key| self.read_key(scope, key),
            |key, value| {
                let id = find_keyed_atom(scope, key);
                id.map_or(Ok(()), |id| self.reg.decode(id, value).map(drop))
            },
            row,
        )?;
        let tx_id = &sent.tx_id;
        let message = format!("zwire-protocol: invalid value for '{name}' in '{tx_id}': {error}");
        report_error(scope, &message, ErrorSource::Effect);
        Some(Decision::invalid(name))
    }

    /// Why a transaction cannot be committed, whatever the application thinks of it.
    fn refusal_of(&self, scope: &Scope, peer: &Peer, sent: &SentTx) -> Option<WireErrorCode> {
        let check = |key: &str, known: bool| {
            if !peer.sees(key) {
                Some(WireErrorCode::Unauthorized)
            } else if known && self.is_shared(key) {
                None
            } else {
                Some(WireErrorCode::Custom("UNKNOWN_KEY".to_owned()))
            }
        };
        let keys = sent.patches.iter().map(|p| &p.key);
        let names = sent.rows.iter().map(|r| &r.collection);
        keys.map(|key| check(key, find_keyed_atom(scope, key).is_some()))
            .chain(names.map(|name| check(name, self.collections.contains_key(name))))
            .find_map(|code| code)
    }

    fn receive(self: &Rc<Self>, peer: &Rc<Peer>, sent: SentTx) {
        let Some(scope) = self.scope.upgrade() else {
            return;
        };
        let trusted = peer.link.borrow().repeats();
        let is_repeat = self.log.borrow().is_repeat(&sent, trusted);
        if is_repeat {
            self.emit(None, Some((Rc::clone(peer), Arc::new(sent), Outcome::Now)));
            return;
        }
        let earlier = self.open.borrow_mut().get_mut(&sent.tx_id).map(|open| {
            open.repeated = true;
            open.peer.link.borrow_mut().undecided -= 1;
            peer.link.borrow_mut().undecided += 1;
            core::mem::replace(&mut open.peer, Rc::clone(peer))
        });
        if earlier.is_some() {
            return;
        }
        let peer = Rc::clone(peer);
        let sent = Arc::new(sent);
        let undecided = peer.link.borrow().undecided;
        if undecided >= self.max_undecided {
            self.refuse_with(peer, sent, Decision::too_many());
            return;
        }
        if let Some(code) = self.refusal_of(&scope, &peer, &sent) {
            self.refuse(peer, sent, code, None, None);
            return;
        }
        let open = Open {
            peer,
            sent: Arc::clone(&sent),
            repeated: false,
        };
        let Some(on_transaction) = &self.on_transaction else {
            self.commit(open, None);
            return;
        };
        if let Some(decision) = self.invalid(&scope, &sent) {
            self.refuse_with(open.peer, sent, decision);
            return;
        }
        let connection = open.peer.id;
        open.peer.link.borrow_mut().undecided += 1;
        self.open.borrow_mut().insert(sent.tx_id.clone(), open);
        on_transaction(WireTransaction {
            sent,
            connection,
            authority: Rc::downgrade(self),
            decided: false,
        });
    }

    fn snapshot(&self, scope: &Scope) -> FrameRef {
        // It describes the head of the log, so it stays right until the next commit or a new key.
        let keys = keyed_atoms(scope);
        if let Some((known, frame)) = &*self.snapshot.borrow()
            && *known == keys
        {
            return FrameRef::clone(frame);
        }
        let seq = self.log.borrow().head_seq();
        let mut state = dehydrate(scope);
        state.retain(|key, _| self.is_shared(key));
        let rows = self.collections.iter();
        let frame = FrameRef::new(SharedFrame::new(WireFrame::Snapshot {
            seq,
            state,
            collections: rows
                .map(|(name, target)| (name.clone(), target.snapshot_wire()))
                .collect(),
        }));
        self.snapshot.replace(Some((keys, FrameRef::clone(&frame))));
        frame
    }

    /// Brings `peer` to the head of the log, and keeps it there from now on.
    fn join(&self, peer: &Peer, after_seq: Option<u64>, session_id: Option<&String>, greet: bool) {
        let Some(scope) = self.scope.upgrade() else {
            return;
        };
        self.flush();
        let foreign = is_foreign_log(session_id, Some(&self.log_name));
        let (head, missed) = {
            let log = self.log.borrow();
            let after = after_seq.filter(|_| !foreign);
            (log.head_seq(), after.and_then(|after| log.since(after)))
        };
        let capabilities = {
            let mut link = peer.link.borrow_mut();
            link.joined = Some(head);
            link.capabilities.clone()
        };
        // A snapshot cannot name its log, so introduce a new one first.
        if greet || foreign {
            peer.adapter.send(&WireFrame::Welcome {
                peer_id: self.peer_id.clone(),
                capabilities,
                seq: head,
                session_id: Some(self.log_name.clone()),
                heartbeat_ms: self.heartbeat_ms,
                resumed: Some(missed.is_some()),
            });
        }
        let frames = missed.unwrap_or_else(|| vec![self.snapshot(&scope)]);
        for frame in &frames {
            peer.adapter.send_shared(&peer.view(frame));
        }
    }

    fn on_frame(self: &Rc<Self>, peer: &Rc<Peer>, frame: &WireFrame) {
        if self.disposed.get() || peer.closed.get() {
            return;
        }
        match frame {
            WireFrame::Hello {
                peer_id,
                capabilities,
                after_seq,
                session_id,
            } => {
                {
                    let mut link = peer.link.borrow_mut();
                    link.name = Some(peer_id.clone());
                    link.capabilities = negotiate_capabilities(&self.capabilities, capabilities);
                }
                self.join(peer, *after_seq, session_id.as_ref(), true);
            }
            WireFrame::Resume {
                after_seq,
                session_id,
            } => self.join(peer, Some(*after_seq), session_id.as_ref(), false),
            // Only the authority numbers frames.
            WireFrame::Patch {
                tx_id,
                seq: None,
                patches,
                collections,
                ..
            } => self.receive(peer, sent_tx(tx_id, patches, collections)),
            WireFrame::Ping { ts, .. } => {
                let seq = Some(self.log.borrow().head_seq());
                peer.adapter.send(&WireFrame::Pong { ts: *ts, seq });
            }
            _ => {}
        }
    }

    fn disconnect(&self, peer: &Rc<Peer>) {
        if peer.closed.replace(true) {
            return;
        }
        let mut peers = self.peers.borrow_mut();
        let left = peers.iter().filter(|p| !Rc::ptr_eq(p, peer));
        *peers = left.cloned().collect();
        drop(peers);
        let cleanup = peer.cleanup.take();
        if let Some(cleanup) = cleanup {
            cleanup();
        }
    }

    fn dispose(&self) {
        if self.disposed.replace(true) {
            return;
        }
        if let Some(scope) = self.scope.upgrade() {
            remove_flush_hook(&scope, self.flush_token);
        }
        let peers = Rc::clone(&*self.peers.borrow());
        for peer in peers.iter() {
            self.disconnect(peer);
        }
        let open = self.open.take();
        drop(open);
        self.pending.take();
        self.pending_rows.take();
        self.snapshot.take();
    }
}

/// A transaction that a client sent and that is not decided yet. Dropping it rejects it.
#[must_use = "accept or reject the transaction; dropping it rejects it"]
pub struct WireTransaction {
    sent: Arc<SentTx>,
    connection: u64,
    authority: Weak<Inner>,
    decided: bool,
}

impl fmt::Debug for WireTransaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WireTransaction")
            .field("tx_id", &self.sent.tx_id)
            .finish_non_exhaustive()
    }
}

impl WireTransaction {
    /// Id that the client gave it.
    pub fn tx_id(&self) -> &str {
        &self.sent.tx_id
    }

    /// Connection that it came from: the [`WirePeer::connection_id`] of its client. If the client
    /// comes back and repeats it before it is decided, its new connection gets the answer.
    pub const fn connection_id(&self) -> u64 {
        self.connection
    }

    /// Changes of keys to commit.
    pub fn patches(&self) -> &[StatePatch] {
        &self.sent.patches
    }

    /// Changes of rows to commit.
    pub fn collections(&self) -> &[CollectionPatch] {
        &self.sent.rows
    }

    fn take(&mut self) -> Option<(Rc<Inner>, Open)> {
        self.decided = true;
        let authority = self.authority.upgrade()?;
        let open = authority.open.borrow_mut().remove(&self.sent.tx_id)?;
        open.peer.link.borrow_mut().undecided -= 1;
        Some((authority, open))
    }

    /// Commits what the client sent.
    pub fn accept(mut self) {
        if let Some((authority, open)) = self.take() {
            authority.commit(open, None);
        }
    }

    /// Commits whatever `write` writes instead of what the client sent.
    pub fn accept_with(mut self, write: impl FnOnce() + 'static) {
        if let Some((authority, open)) = self.take() {
            authority.commit(open, Some(Box::new(write)));
        }
    }

    /// Commits nothing. The client gets back the values that the transaction would have changed.
    pub fn reject(mut self, code: WireErrorCode, reason: Option<String>, retryable: Option<bool>) {
        self.refuse(code, reason, retryable);
    }

    fn refuse(&mut self, code: WireErrorCode, reason: Option<String>, retryable: Option<bool>) {
        if let Some((authority, Open { peer, sent, .. })) = self.take() {
            authority.flush();
            authority.refuse(peer, sent, code, reason, retryable);
        }
    }
}

impl Drop for WireTransaction {
    fn drop(&mut self) {
        if !self.decided {
            self.refuse(WireErrorCode::Internal, None, None);
        }
    }
}

/// A client connected to a [`WireAuthority`]. Dropping it disconnects the client.
#[must_use = "dropping a WirePeer immediately disconnects it; keep the handle alive"]
pub struct WirePeer {
    peer: Rc<Peer>,
    authority: Weak<Inner>,
}

impl fmt::Debug for WirePeer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WirePeer")
            .field("peer_id", &self.peer_id())
            .field("ready", &self.is_ready())
            .finish_non_exhaustive()
    }
}

impl WirePeer {
    /// Tells the connections of one authority apart. A client that comes back gets a new one.
    pub fn connection_id(&self) -> u64 {
        self.peer.id
    }

    /// Name the client gave itself, once it said `hello`.
    pub fn peer_id(&self) -> Option<String> {
        self.peer.link.borrow().name.clone()
    }

    /// Whether the client has introduced itself and gets every commit.
    pub fn is_ready(&self) -> bool {
        !self.peer.closed.get() && self.peer.link.borrow().joined.is_some()
    }

    /// Capabilities that both sides support.
    pub fn negotiated_capabilities(&self) -> Vec<WireCapability> {
        self.peer.link.borrow().capabilities.clone()
    }

    /// Disconnects the client.
    pub fn dispose(&mut self) {
        if let Some(authority) = self.authority.upgrade() {
            authority.disconnect(&self.peer);
        }
    }
}

impl Drop for WirePeer {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Makes a [`Scope`] the source of truth for any number of clients.
///
/// Every commit gets one number in one log, whoever made it and whether or not anybody is connected,
/// and goes to all clients as one frame that is encoded once. Clients repeat transactions whose
/// answer they missed, and each is applied once. Disposes on `Drop`.
#[must_use = "dropping a WireAuthority immediately disposes it; keep the handle alive"]
pub struct WireAuthority {
    scope: Scope,
    inner: Rc<Inner>,
    hooks: Option<HookGuard>,
    cleanups: Vec<CleanupFn>,
}

impl fmt::Debug for WireAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WireAuthority")
            .field("log_id", &self.inner.log_id)
            .field("head_seq", &self.head_seq())
            .field("peers", &self.peer_count())
            .finish_non_exhaustive()
    }
}

impl WireAuthority {
    /// Name of the log.
    pub fn log_id(&self) -> &str {
        &self.inner.log_id
    }

    /// LSN of the last commit.
    pub fn head_seq(&self) -> u64 {
        self.inner.log.borrow().head_seq()
    }

    /// Number of connected clients.
    pub fn peer_count(&self) -> usize {
        self.inner.peers.borrow().len()
    }

    /// Serves the client at the other end of `adapter` as long as the returned handle lives.
    pub fn connect<A: WireFrameAdapter>(&self, adapter: A) -> WirePeer {
        self.serve(Box::new(adapter), None)
    }

    /// Same as [`Self::connect`] for a client that may only read and write the keys and collections
    /// that `filter` selects. Clients that share one `Rc` also share the frames encoded for them.
    pub fn connect_filtered<A: WireFrameAdapter>(
        &self,
        adapter: A,
        filter: Rc<dyn Fn(&str) -> bool>,
    ) -> WirePeer {
        self.serve(Box::new(adapter), Some(filter))
    }

    fn serve(&self, adapter: Box<dyn WireFrameAdapter>, filter: Option<Filter>) -> WirePeer {
        self.inner.connections.update(|n| n + 1);
        let peer = Rc::new(Peer {
            id: self.inner.connections.get(),
            adapter,
            filter,
            link: RefCell::new(Link::new()),
            cleanup: RefCell::new(None),
            closed: Cell::new(self.inner.disposed.get()),
        });
        if !peer.closed.get() {
            let mut peers = self.inner.peers.borrow_mut();
            let all = peers.iter().chain([&peer]).cloned().collect();
            *peers = all;
        }
        let (authority, weak_peer) = (Rc::downgrade(&self.inner), Rc::downgrade(&peer));
        let cleanup = peer.adapter.subscribe(Box::new(move |frame: &WireFrame| {
            if let (Some(authority), Some(peer)) = (authority.upgrade(), weak_peer.upgrade()) {
                authority.on_frame(&peer, frame);
            }
        }));
        if peer.closed.get() {
            cleanup();
        } else {
            peer.cleanup.replace(Some(cleanup));
        }
        WirePeer {
            peer,
            authority: Rc::downgrade(&self.inner),
        }
    }

    /// Deletes `key` here and for all clients.
    pub fn delete_key(&self, key: &str) {
        if self.inner.disposed.get() || !self.inner.is_shared(key) {
            return;
        }
        delete_keyed(&self.scope, key);
        let deleted = PendingLocalPatch::Delete;
        let mut pending = self.inner.pending.borrow_mut();
        pending.insert(key.to_owned(), deleted);
        drop(pending);
        self.inner.schedule(&self.scope);
    }

    /// Commits what was written in the running batch so far to the log.
    pub fn flush(&self) {
        self.inner.flush();
    }

    /// Everything that [`WireAuthorityOptions::restore`] needs. Transactions that are not decided yet
    /// are not part of it: clients send them again. Do not call it from within a transaction.
    pub fn checkpoint(&self) -> WireCheckpoint {
        self.inner.flush();
        // Values of keys that nobody has registered yet are still waiting.
        let mut state = self.inner.reg.all_pending();
        state.extend(dehydrate(&self.scope));
        let rows = self.inner.collections.iter().chain(&self.inner.hidden);
        let log = self.inner.log.borrow();
        WireCheckpoint {
            log_id: self.inner.log_id.clone(),
            seq: log.head_seq(),
            state,
            deleted: self.inner.reg.deleted(),
            collections: rows
                .map(|(name, target)| (name.clone(), target.snapshot_wire()))
                .collect(),
            decisions: log.decisions(),
        }
    }

    /// Disconnects all clients and stops following the scope.
    pub fn dispose(&mut self) {
        self.inner.dispose();
        self.hooks.take();
        for cleanup in self.cleanups.drain(..) {
            cleanup();
        }
    }
}

impl Drop for WireAuthority {
    fn drop(&mut self) {
        self.dispose();
    }
}

impl Inner {
    fn take_over(&self, scope: &Scope, from: WireCheckpoint, is_same: bool) {
        hydrate(scope, from.state);
        for key in &from.deleted {
            delete_keyed(scope, key);
        }
        for (name, rows) in &from.collections {
            let target = self.collections.get(name).or_else(|| self.hidden.get(name));
            if let Some(Err(error)) = target.map(|target| target.replace_snapshot(rows)) {
                let message = format!("zwire-protocol: invalid row in '{name}': {error}");
                report_error(scope, &message, ErrorSource::Effect);
            }
        }
        self.log.borrow_mut().restore(from.decisions, is_same);
    }

    fn schedule(self: &Rc<Self>, scope: &Scope) {
        let weak = Rc::downgrade(self);
        let flush = move || {
            if let Some(authority) = weak.upgrade() {
                authority.flush();
            }
        };
        schedule_flush_hook(scope, self.flush_token, Rc::new(flush));
    }

    /// Queues a committed write. Hydration counts, too: clients follow the scope wherever it goes.
    fn capture(
        self: &Rc<Self>,
        id: NodeId,
        prev: &zwire_core::internal::AnyVal,
        next: &zwire_core::internal::AnyVal,
    ) {
        if self.disposed.get() || self.applying.get() {
            return;
        }
        let Some(scope) = self.scope.upgrade() else {
            return;
        };
        let Some(key) = find_atom_key(&scope, id).filter(|key| self.is_shared(key)) else {
            return;
        };
        let next = latest_committed(&scope, id, next);
        let Some(next) = self.reg.encode(id, &next) else {
            return;
        };
        self.reg.clear_tombstone(&key);
        let previous = self
            .field_deltas
            .then(|| self.reg.encode(id, prev))
            .flatten();
        let mut pending = self.pending.borrow_mut();
        let queued = if let Some(previous) = previous {
            diff_object_into_pending(&mut pending, key, &previous, &next)
        } else {
            pending.insert(key, PendingLocalPatch::Set(next));
            true
        };
        drop(pending);
        if queued {
            self.schedule(&scope);
        }
    }
}

/// Creates a [`WireAuthority`] over `scope`. Register its keys with
/// [`hydratable`](crate::hydratable) before clients connect: only registered ones are shared.
pub fn create_wire_authority(scope: &Scope, options: WireAuthorityOptions) -> WireAuthority {
    let peer_id = options.peer_id.unwrap_or_else(|| random_name("rs"));
    let log_id = options.log_id.unwrap_or_else(|| random_name("log"));
    let mk_tx_id = options.create_tx_id.unwrap_or_else(|| {
        let (prefix, seq) = (peer_id.clone(), Cell::new(0u64));
        Rc::new(move || {
            seq.update(|n| n + 1);
            format!("{prefix}:{}", seq.get())
        })
    });
    let is_shared = |name: &str| options.filter.as_ref().is_none_or(|f| f(name));
    let (collections, hidden) = options
        .collections
        .into_iter()
        .partition(|(name, _)| is_shared(name));
    let restore = options.restore;
    let is_same = restore.as_ref().is_some_and(|from| from.log_id == log_id);
    let head = restore.as_ref().filter(|_| is_same).map(|from| from.seq);
    let inner = Rc::new(Inner {
        scope: scope.downgrade(),
        reg: WireRegistry::for_scope(scope),
        log_name: log_name(&log_id),
        log_id,
        peer_id,
        capabilities: options.capabilities,
        collections,
        hidden,
        filter: options.filter,
        field_deltas: options.field_deltas,
        heartbeat_ms: options.heartbeat_ms,
        mk_tx_id,
        on_transaction: options.on_transaction,
        max_undecided: options.max_undecided.max(1),
        connections: Cell::new(0),
        log: RefCell::new(AuthorityLog::new(
            options.initial_seq.or(head).unwrap_or(0),
            options.replay_size,
            options.history_size,
        )),
        open: RefCell::default(),
        peers: RefCell::default(),
        pending: RefCell::default(),
        pending_rows: RefCell::default(),
        applying: Cell::new(false),
        snapshot: RefCell::default(),
        outgoing: RefCell::default(),
        sending: Cell::new(false),
        disposed: Cell::new(false),
        flush_token: alloc_token(scope),
    });
    // Effects run once their writes are captured, but what is restored is not a commit.
    scope.batch(|| {
        if let Some(restore) = restore {
            inner.take_over(scope, restore, is_same);
        }
        follow(scope, inner)
    })
}

/// Logs what is written to `scope` from now on.
fn follow(scope: &Scope, inner: Rc<Inner>) -> WireAuthority {
    let weak = Rc::downgrade(&inner);
    let hooks = register_instrumentation(
        scope,
        ScopeInstrumentation {
            on_write: Some(Rc::new(move |id, prev, next, _| {
                if let Some(authority) = weak.upgrade() {
                    authority.capture(id, prev, next);
                }
            })),
            ..ScopeInstrumentation::default()
        },
    );
    let mut cleanups = Vec::with_capacity(inner.collections.len());
    for (name, target) in &inner.collections {
        let (weak, name) = (Rc::downgrade(&inner), name.clone());
        cleanups.push(target.subscribe_changes(Rc::new(
            move |deltas: &[CollectionWireDelta]| {
                let Some(authority) = weak.upgrade().filter(|a| !a.disposed.get()) else {
                    return;
                };
                let Some(scope) = authority.scope.upgrade() else {
                    return;
                };
                let mut pending = authority.pending_rows.borrow_mut();
                let rows = pending.entry(name.clone()).or_default();
                rows.extend_from_slice(deltas);
                drop(pending);
                authority.schedule(&scope);
            },
        )));
    }
    let on_dispose = Rc::downgrade(&inner);
    scope.on_dispose(move || {
        if let Some(authority) = on_dispose.upgrade() {
            authority.dispose();
        }
    });
    WireAuthority {
        scope: scope.clone(),
        inner,
        hooks: Some(hooks),
        cleanups,
    }
}
