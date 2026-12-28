//! Single source of truth for any number of v5 clients of a [`SyncScope`].
//!
//! Any thread may commit, deliver frames, and decide on transactions. Whatever has to follow the
//! order of the log goes through one queue, which a single thread at a time works off outside every
//! lock: numbering commits, sending them, answering, and bringing clients up to date. Values are
//! read when they are numbered, so the last frame that has a key always has its latest value.

use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use alloc::sync::{Arc, Weak};
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};

use zwire_core::internal::{SyncCommitEvent, SyncOutbox, change_writer};
use zwire_core::{ErrorSource, NodeId, SyncCleanupFn, SyncHookGuard, SyncScope, WeakSyncScope};

use crate::authority_state::{
    AuthorityLog, Decision, FrameRef, Link, Outcome, SentTx, SharedFrame, answer_frame,
    find_invalid, has_taken, rows_now, same_rows, sent_tx, value_patch, view_of,
};
use crate::checkpoint::WireCheckpoint;
use crate::collection::{
    CollectionPatch, CollectionWireDelta, SyncCollectionBridgeTarget, local_patches,
};
use crate::frame::{WireCapability, WireErrorCode, WireFrame, negotiate_capabilities};
use crate::session::random_name;
use crate::session_state::{HeldPanic, is_foreign_log, log_name};
use crate::sync_bridge::{PendingLocalPatch, StatePatch, materialize_pending_patches};
use crate::sync_collection::{DeltaBatch, UnsentDeltas, flush_after_batch};
use crate::sync_session::SyncWireFrameAdapter;
use crate::threaded::{
    ApplyingThreads, Freshness, QueuedPatch, StateBatch, apply_remote_sync_state_patches,
    sync_all_pending, sync_check_keyed, sync_dehydrate, sync_delete_keyed, sync_deleted,
    sync_encode_committed, sync_hydrate, sync_is_deleted, sync_read_keyed,
};
use crate::wire::WireError;

type Filter = Arc<dyn Fn(&str) -> bool + Send + Sync>;
type WriteFn = Box<dyn FnOnce() + Send>;
type OnTransaction = Arc<dyn Fn(SyncWireTransaction) + Send + Sync>;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Configuration of a [`SyncWireAuthority`].
pub struct SyncWireAuthorityOptions {
    log_id: Option<String>,
    initial_seq: Option<u64>,
    restore: Option<WireCheckpoint>,
    replay_size: usize,
    history_size: usize,
    max_undecided: usize,
    peer_id: Option<String>,
    capabilities: Vec<WireCapability>,
    collections: BTreeMap<String, Arc<dyn SyncCollectionBridgeTarget>>,
    filter: Option<Filter>,
    field_deltas: bool,
    create_tx_id: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    heartbeat_ms: Option<u64>,
    on_transaction: Option<OnTransaction>,
}

impl Default for SyncWireAuthorityOptions {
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

impl fmt::Debug for SyncWireAuthorityOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncWireAuthorityOptions")
            .field("log_id", &self.log_id)
            .field("initial_seq", &self.initial_seq)
            .field("replay_size", &self.replay_size)
            .field("history_size", &self.history_size)
            .field("max_undecided", &self.max_undecided)
            .finish_non_exhaustive()
    }
}

impl SyncWireAuthorityOptions {
    /// Creates default options: a new log, and every transaction of a client is accepted.
    pub fn new() -> Self {
        Self::default()
    }

    /// Names the log on the wire. The default is random, which is right unless the state and
    /// [`Self::initial_seq`] of an earlier authority are restored without losing a frame it has
    /// sent.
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
    pub fn bind_collection<C: SyncCollectionBridgeTarget>(
        mut self,
        name: impl Into<String>,
        collection: C,
    ) -> Self {
        self.collections.insert(name.into(), Arc::new(collection));
        self
    }

    /// Selects the keys and collections to share.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(f));
        self
    }

    /// Whether changes of an object are sent as `op: "fields"` (true by default).
    pub const fn field_deltas(mut self, enabled: bool) -> Self {
        self.field_deltas = enabled;
        self
    }

    /// Customizes the ids of transactions made by the server itself.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + Send + Sync + 'static) -> Self {
        self.create_tx_id = Some(Arc::new(f));
        self
    }

    /// Heartbeat interval to recommend in `welcome`.
    pub const fn heartbeat_ms(mut self, ms: u64) -> Self {
        self.heartbeat_ms = Some(ms);
        self
    }

    /// Decides on the transactions of clients, now or later and on any thread. Without it, all are
    /// accepted.
    pub fn on_transaction(
        mut self,
        f: impl Fn(SyncWireTransaction) + Send + Sync + 'static,
    ) -> Self {
        self.on_transaction = Some(Arc::new(f));
        self
    }
}

struct Peer {
    id: u64,
    adapter: Box<dyn SyncWireFrameAdapter>,
    filter: Option<Filter>,
    link: Mutex<Link>,
    cleanup: Mutex<Option<SyncCleanupFn>>,
    closed: AtomicBool,
}

impl Peer {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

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
    peer: Arc<Peer>,
    sent: Arc<SentTx>,
    /// Sent more than once, and maybe not with the same contents.
    repeated: bool,
    /// Whether it waits for the application, and counts for `peer`.
    undecided: bool,
}

/// How the transaction of a client was written.
struct Written {
    sent: Arc<SentTx>,
    as_sent: bool,
    failed: Option<WireErrorCode>,
}

/// What has to follow the order of the log.
enum Task {
    Commit {
        states: StateBatch,
        rows: DeltaBatch,
        tx: Option<Written>,
    },
    Refuse {
        tx_id: String,
        decision: Decision,
    },
    Repeat {
        peer: Arc<Peer>,
        sent: Arc<SentTx>,
    },
    Join {
        peer: Arc<Peer>,
        after_seq: Option<u64>,
        session_id: Option<String>,
        greet: bool,
    },
}

#[derive(Default)]
struct Pending {
    states: HashMap<ThreadId, StateBatch>,
    rows: UnsentDeltas,
}

/// Transactions stay open until they are decided in the log.
struct Ledger {
    log: AuthorityLog,
    open: BTreeMap<String, Open>,
}

impl Ledger {
    /// The application has decided on a transaction, or will not be asked. It may take until its turn
    /// in the log before it is closed.
    fn stop_waiting(&mut self, tx_id: &str) {
        if let Some(open) = self.open.get_mut(tx_id)
            && core::mem::take(&mut open.undecided)
        {
            lock(&open.peer.link).undecided -= 1;
        }
    }

    /// Closes a transaction, if it is still open.
    fn decide(&mut self, tx_id: &str, decision: Decision) -> Option<Open> {
        let open = self.open.remove(tx_id)?;
        let retries = lock(&open.peer.link).retries();
        self.log.decide(&open.sent, retries, decision);
        Some(open)
    }
}

struct Inner {
    scope: WeakSyncScope,
    log_id: String,
    log_name: String,
    peer_id: String,
    capabilities: Vec<WireCapability>,
    collections: BTreeMap<String, Arc<dyn SyncCollectionBridgeTarget>>,
    /// Bound collections that are not shared.
    hidden: BTreeMap<String, Arc<dyn SyncCollectionBridgeTarget>>,
    filter: Option<Filter>,
    field_deltas: bool,
    heartbeat_ms: Option<u64>,
    mk_tx_id: Arc<dyn Fn() -> String + Send + Sync>,
    on_transaction: Option<OnTransaction>,
    max_undecided: usize,
    /// Number of connections so far.
    connections: AtomicU64,
    ledger: Mutex<Ledger>,
    /// Replaced when it changes, so that sending needs no copy.
    peers: Mutex<Arc<[Arc<Peer>]>>,
    pending: Mutex<Pending>,
    /// Threads that write the states of a transaction, which are logged as they were sent.
    applying: ApplyingThreads,
    /// Snapshot at the head of the log, and the keys it was made of.
    snapshot: Mutex<Option<(BTreeMap<String, NodeId>, FrameRef)>>,
    tasks: SyncOutbox<Task>,
    disposed: AtomicBool,
    flush_token: u64,
}

impl Inner {
    fn take_over(&self, scope: &SyncScope, from: WireCheckpoint, is_same: bool) {
        sync_hydrate(scope, from.state);
        for key in &from.deleted {
            sync_delete_keyed(scope, key);
        }
        for (name, rows) in &from.collections {
            let target = self.collections.get(name).or_else(|| self.hidden.get(name));
            if let Some(Err(error)) = target.map(|target| target.replace_snapshot(rows)) {
                let message = format!("zwire-protocol: invalid row in '{name}': {error}");
                scope.report_extension_error(&message, ErrorSource::Effect);
            }
        }
        lock(&self.ledger).log.restore(from.decisions, is_same);
    }

    fn is_disposed(&self) -> bool {
        self.disposed.load(Ordering::Acquire)
    }

    fn is_shared(&self, key: &str) -> bool {
        self.filter.as_ref().is_none_or(|f| f(key))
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

    /// Queues what `writer` wrote and, with `tx`, the transaction that it was written for.
    fn queue(&self, writer: ThreadId, tx: Option<Written>) {
        // Under the lock that orders the commits.
        let mut pending = lock(&self.pending);
        let states = pending.states.remove(&writer).unwrap_or_default();
        let rows = pending.rows.take(writer);
        if tx.is_some() || !states.is_empty() || !rows.is_empty() {
            self.tasks.push(Task::Commit { states, rows, tx });
        }
    }

    fn flush(&self, writer: ThreadId) {
        if !self.is_disposed() {
            self.queue(writer, None);
            self.work();
        }
    }

    fn run(&self, task: Task) {
        self.tasks.push(task);
        self.work();
    }

    /// Works off the queue, unless another thread does. No lock may be held.
    fn work(&self) {
        self.tasks.drain(|task| {
            let Some(scope) = self.scope.upgrade().filter(|_| !self.is_disposed()) else {
                return;
            };
            let mut held = HeldPanic::default();
            match task {
                Task::Commit { states, rows, tx } => {
                    self.log_commit(&scope, &mut held, states, rows, tx);
                }
                Task::Refuse { tx_id, decision } => {
                    self.refuse(&scope, &mut held, &tx_id, decision);
                }
                Task::Repeat { peer, sent } => {
                    self.answer(&scope, &mut held, &peer, &sent, Outcome::Now, None);
                }
                Task::Join {
                    peer,
                    after_seq,
                    session_id,
                    greet,
                } => self.join(
                    &scope,
                    &mut held,
                    &peer,
                    after_seq,
                    session_id.as_ref(),
                    greet,
                ),
            }
            held.release();
        });
    }

    /// What to log for a write now. Threads can get here in another order than they committed.
    fn latest(scope: &SyncScope, key: &str, mut queued: QueuedPatch) -> PendingLocalPatch {
        let detached = queued.refresh(scope, key) == Freshness::Detached;
        if sync_is_deleted(scope, key) {
            return PendingLocalPatch::Delete;
        }
        if detached || matches!(queued.patch, PendingLocalPatch::Delete) {
            let now = sync_read_keyed(scope, key);
            return now.map_or(PendingLocalPatch::Delete, PendingLocalPatch::Set);
        }
        queued.patch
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
        let stale = lock(&self.snapshot).take();
        drop(stale);
        let mut ledger = lock(&self.ledger);
        Some(ledger.log.append(tx_id.to_owned(), patches, rows))
    }

    fn log_commit(
        &self,
        scope: &SyncScope,
        held: &mut HeldPanic,
        states: StateBatch,
        rows: DeltaBatch,
        tx: Option<Written>,
    ) {
        let own_id = match &tx {
            Some(Written {
                sent, failed: None, ..
            }) => sent.tx_id.clone(),
            _ => (self.mk_tx_id)(),
        };
        let states = states
            .into_iter()
            .map(|(key, queued)| {
                let patch = Self::latest(scope, &key, queued);
                (key, patch)
            })
            .collect();
        let mut others = materialize_pending_patches(states, &own_id);
        let rows = local_patches(rows, &own_id);
        let Some(Written {
            sent,
            as_sent,
            failed,
        }) = tx
        else {
            if let Some(frame) = self.append(&own_id, others, rows) {
                self.broadcast(held, &frame, None);
            }
            return;
        };
        let as_sent = as_sent
            && others.is_empty()
            && same_rows(&rows, &sent.rows)
            && sent
                .patches
                .iter()
                .all(|p| has_taken(p, sync_read_keyed(scope, &p.key).as_ref()));
        let (patches, rows) = if as_sent {
            (sent.patches.clone(), rows)
        } else {
            // The frame has to tell the sender what became of everything that it wrote.
            let own: BTreeSet<&str> = sent.patches.iter().map(|p| &*p.key).collect();
            let now = own.iter();
            let mut patches: Vec<_> = now
                .map(|key| value_patch(key, sync_read_keyed(scope, key), &own_id))
                .collect();
            others.retain(|p| !own.contains(&*p.key));
            patches.append(&mut others);
            let named: Vec<_> = sent.rows.iter().cloned().chain(rows).collect();
            (patches, self.read_rows(&named, &own_id))
        };
        let frame = self.append(&own_id, patches, rows);
        if let Some(code) = failed {
            // Whatever was written before it failed is part of the scope, so clients have to get it.
            if let Some(frame) = &frame {
                self.broadcast(held, frame, None);
            }
            let decision = Decision::Refused {
                code,
                reason: None,
                retryable: None,
            };
            self.refuse(scope, held, &sent.tx_id, decision);
            return;
        }
        let open = {
            let mut ledger = lock(&self.ledger);
            let seq = frame.as_ref().map(|_| ledger.log.head_seq());
            ledger.decide(&sent.tx_id, Decision::Committed(seq))
        };
        let peer = open.as_ref().map(|open| &open.peer);
        if let Some(frame) = &frame {
            self.broadcast(held, frame, peer);
        }
        if let Some(open) = &open {
            let outcome = match frame {
                None => Outcome::Now,
                Some(_) if as_sent && !open.repeated => Outcome::AsSent,
                Some(_) => Outcome::Frame,
            };
            self.answer(scope, held, &open.peer, &sent, outcome, frame.as_ref());
        }
    }

    /// Sends a commit to all clients but the one that gets an answer with it.
    fn broadcast(&self, held: &mut HeldPanic, frame: &FrameRef, answered: Option<&Arc<Peer>>) {
        // Peers that share a filter share what it leaves of the frame.
        let mut views: Vec<(&Filter, FrameRef)> = Vec::new();
        let peers = Arc::clone(&*lock(&self.peers));
        for peer in peers.iter() {
            let answered = answered.is_some_and(|answered| Arc::ptr_eq(answered, peer));
            let wanted = {
                let link = lock(&peer.link);
                link.joined.is_some()
                    && !(answered && link.capabilities.contains(&WireCapability::Ack))
            };
            if !wanted || peer.is_closed() {
                continue;
            }
            // One broken transport must not keep the others from getting it.
            held.guard(|| {
                let Some(see) = &peer.filter else {
                    peer.adapter.send_shared(frame);
                    return;
                };
                let known = views.iter().position(|(f, _)| Arc::ptr_eq(f, see));
                let at = known.unwrap_or_else(|| {
                    views.push((see, peer.view(frame)));
                    views.len() - 1
                });
                peer.adapter.send_shared(&views[at].1);
            });
        }
    }

    fn answer(
        &self,
        scope: &SyncScope,
        held: &mut HeldPanic,
        peer: &Peer,
        sent: &SentTx,
        outcome: Outcome,
        frame: Option<&FrameRef>,
    ) {
        if peer.is_closed() {
            return;
        }
        let decision = lock(&self.ledger).log.decision(&sent.tx_id).cloned();
        let Some(decision) = decision else {
            return;
        };
        held.guard(|| {
            let (patches, rows) = match (outcome, frame) {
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
                        .map(|key| value_patch(key, sync_read_keyed(scope, key), &sent.tx_id))
                        .collect();
                    let mut rows = sent.rows.clone();
                    rows.retain(|r| {
                        sees(&r.collection) && self.collections.contains_key(&r.collection)
                    });
                    (patches, self.read_rows(&rows, &sent.tx_id))
                }
            };
            let answer = answer_frame(&sent.tx_id, decision, patches, rows);
            peer.adapter.send(&answer);
        });
    }

    fn refuse(&self, scope: &SyncScope, held: &mut HeldPanic, tx_id: &str, decision: Decision) {
        let open = {
            let mut ledger = lock(&self.ledger);
            ledger.decide(tx_id, decision)
        };
        if let Some(Open { peer, sent, .. }) = open {
            self.answer(scope, held, &peer, &sent, Outcome::Now, None);
        }
    }

    fn snapshot(&self, scope: &SyncScope) -> FrameRef {
        // It describes the head of the log, so it stays right until the next commit or a new key.
        // Commits that are not numbered yet may be in it, too, and come again with their number.
        let keys = scope.atom_keys();
        if let Some((known, frame)) = &*lock(&self.snapshot)
            && *known == keys
        {
            return FrameRef::clone(frame);
        }
        let seq = lock(&self.ledger).log.head_seq();
        let mut state = sync_dehydrate(scope);
        state.retain(|key, _| self.is_shared(key));
        let rows = self.collections.iter();
        let frame = FrameRef::new(SharedFrame::new(WireFrame::Snapshot {
            seq,
            state,
            collections: rows
                .map(|(name, target)| (name.clone(), target.snapshot_wire()))
                .collect(),
        }));
        let stale = lock(&self.snapshot).replace((keys, FrameRef::clone(&frame)));
        drop(stale);
        frame
    }

    /// Brings `peer` to the head of the log, and keeps it there from now on.
    fn join(
        &self,
        scope: &SyncScope,
        held: &mut HeldPanic,
        peer: &Peer,
        after_seq: Option<u64>,
        session_id: Option<&String>,
        greet: bool,
    ) {
        if peer.is_closed() {
            return;
        }
        let foreign = is_foreign_log(session_id, Some(&self.log_name));
        let (head, missed) = {
            let log = &lock(&self.ledger).log;
            let after = after_seq.filter(|_| !foreign);
            (log.head_seq(), after.and_then(|after| log.since(after)))
        };
        let capabilities = {
            let mut link = lock(&peer.link);
            link.joined = Some(head);
            link.capabilities.clone()
        };
        held.guard(|| {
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
            let frames = missed.unwrap_or_else(|| vec![self.snapshot(scope)]);
            for frame in &frames {
                peer.adapter.send_shared(&peer.view(frame));
            }
        });
    }

    fn write_as_sent(&self, scope: &SyncScope, sent: &SentTx) -> Result<(), WireError> {
        {
            let _applying = self.applying.enter();
            apply_remote_sync_state_patches(scope, &sent.patches, None);
        }
        sent.rows.iter().try_for_each(|row| {
            let target = self.collections.get(&row.collection);
            target.map_or(Ok(()), |target| target.apply_patch(row))
        })
    }

    /// Writes an open transaction and queues it for the log.
    fn commit(&self, sent: Arc<SentTx>, write: Option<WriteFn>) {
        let Some(scope) = self.scope.upgrade().filter(|_| !self.is_disposed()) else {
            return;
        };
        let writer = thread::current().id();
        // Values written before this transaction get the lower numbers.
        self.queue(writer, None);
        // What was sent may not fit anymore if others have written since.
        if write.is_none()
            && let Some(decision) = self.invalid(&scope, &sent)
        {
            let tx_id = sent.tx_id.clone();
            self.run(Task::Refuse { tx_id, decision });
            return;
        }
        let mut failed = HeldPanic::default();
        let mut held = HeldPanic::default();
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
                let failed = match written {
                    Some(Ok(())) => None,
                    Some(Err(err)) => {
                        let tx_id = &sent.tx_id;
                        let message = format!("zwire-protocol: invalid row in '{tx_id}': {err}");
                        scope.report_extension_error(&message, ErrorSource::Effect);
                        Some(WireErrorCode::invalid_value())
                    }
                    None => Some(WireErrorCode::Internal),
                };
                let tx = Written {
                    sent,
                    as_sent,
                    failed,
                };
                self.queue(writer, Some(tx));
            });
        });
        held.guard(|| self.work());
        failed.absorb(held);
        failed.release();
    }

    /// Refuses a transaction with a value that does not decode.
    fn invalid(&self, scope: &SyncScope, sent: &SentTx) -> Option<Decision> {
        let row = |row: &CollectionPatch| {
            let target = self.collections.get(&row.collection);
            target.map_or(Ok(()), |target| target.check_patch(row))
        };
        let (name, error) = find_invalid(
            sent,
            |key| sync_read_keyed(scope, key),
            |key, value| sync_check_keyed(scope, key, value),
            row,
        )?;
        let tx_id = &sent.tx_id;
        let message = format!("zwire-protocol: invalid value for '{name}' in '{tx_id}': {error}");
        scope.report_extension_error(&message, ErrorSource::Effect);
        Some(Decision::invalid(name))
    }

    /// Why a transaction cannot be committed, whatever the application thinks of it.
    fn refusal_of(&self, scope: &SyncScope, peer: &Peer, sent: &SentTx) -> Option<WireErrorCode> {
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
        keys.map(|key| check(key, scope.keyed_atom(key).is_some()))
            .chain(names.map(|name| check(name, self.collections.contains_key(name))))
            .find_map(|code| code)
    }

    fn receive(self: &Arc<Self>, peer: &Arc<Peer>, sent: SentTx) {
        let Some(scope) = self.scope.upgrade() else {
            return;
        };
        let sent = Arc::new(sent);
        let trusted = lock(&peer.link).repeats();
        let is_full = {
            let mut ledger = lock(&self.ledger);
            if ledger.log.is_repeat(&sent, trusted) {
                drop(ledger);
                let peer = Arc::clone(peer);
                self.run(Task::Repeat { peer, sent });
                return;
            }
            if let Some(open) = ledger.open.get_mut(&sent.tx_id) {
                open.repeated = true;
                if open.undecided {
                    lock(&open.peer.link).undecided -= 1;
                    lock(&peer.link).undecided += 1;
                }
                let earlier = core::mem::replace(&mut open.peer, Arc::clone(peer));
                drop(ledger);
                drop(earlier);
                return;
            }
            let open = Open {
                peer: Arc::clone(peer),
                sent: Arc::clone(&sent),
                repeated: false,
                undecided: self.on_transaction.is_some(),
            };
            let mut link = lock(&peer.link);
            link.undecided += usize::from(open.undecided);
            ledger.open.insert(sent.tx_id.clone(), open);
            link.undecided > self.max_undecided
        };
        let refuse = |decision| {
            let tx_id = sent.tx_id.clone();
            lock(&self.ledger).stop_waiting(&tx_id);
            self.run(Task::Refuse { tx_id, decision });
        };
        if is_full {
            refuse(Decision::too_many());
        } else if let Some(code) = self.refusal_of(&scope, peer, &sent) {
            refuse(Decision::Refused {
                code,
                reason: None,
                retryable: None,
            });
        } else if let Some(on_transaction) = &self.on_transaction {
            if let Some(decision) = self.invalid(&scope, &sent) {
                refuse(decision);
                return;
            }
            on_transaction(SyncWireTransaction {
                sent,
                connection: peer.id,
                authority: Some(Arc::downgrade(self)),
            });
        } else {
            self.commit(sent, None);
        }
    }

    fn on_frame(self: &Arc<Self>, peer: &Arc<Peer>, frame: &WireFrame) {
        if self.is_disposed() || peer.is_closed() {
            return;
        }
        let join = |after_seq, session_id: &Option<String>, greet| {
            self.queue(thread::current().id(), None);
            self.run(Task::Join {
                peer: Arc::clone(peer),
                after_seq,
                session_id: session_id.clone(),
                greet,
            });
        };
        match frame {
            WireFrame::Hello {
                peer_id,
                capabilities,
                after_seq,
                session_id,
            } => {
                {
                    let mut link = lock(&peer.link);
                    link.name = Some(peer_id.clone());
                    link.capabilities = negotiate_capabilities(&self.capabilities, capabilities);
                }
                join(*after_seq, session_id, true);
            }
            WireFrame::Resume {
                after_seq,
                session_id,
            } => join(Some(*after_seq), session_id, false),
            // Only the authority numbers frames.
            WireFrame::Patch {
                tx_id,
                seq: None,
                patches,
                collections,
                ..
            } => self.receive(peer, sent_tx(tx_id, patches, collections)),
            WireFrame::Ping { ts, .. } => {
                let seq = Some(lock(&self.ledger).log.head_seq());
                peer.adapter.send(&WireFrame::Pong { ts: *ts, seq });
            }
            _ => {}
        }
    }

    fn disconnect(&self, peer: &Arc<Peer>) {
        if peer.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let gone = {
            let mut peers = lock(&self.peers);
            let left = peers.iter().filter(|p| !Arc::ptr_eq(p, peer));
            let left = left.cloned().collect();
            core::mem::replace(&mut *peers, left)
        };
        drop(gone);
        let cleanup = lock(&peer.cleanup).take();
        if let Some(cleanup) = cleanup {
            cleanup();
        }
    }

    fn dispose(&self) {
        if self.disposed.swap(true, Ordering::AcqRel) {
            return;
        }
        let peers = Arc::clone(&*lock(&self.peers));
        for peer in peers.iter() {
            self.disconnect(peer);
        }
        let open = core::mem::take(&mut lock(&self.ledger).open);
        drop(open);
        let pending = core::mem::take(&mut *lock(&self.pending));
        drop(pending);
        let snapshot = lock(&self.snapshot).take();
        drop(snapshot);
        // Drops what is still queued.
        self.work();
    }

    fn flush_later(self: &Arc<Self>, scope: &SyncScope, writer: ThreadId) {
        let weak = Arc::downgrade(self);
        let flush: Arc<dyn Fn(ThreadId) + Send + Sync> = Arc::new(move |writer| {
            if let Some(authority) = weak.upgrade() {
                authority.flush(writer);
            }
        });
        flush_after_batch(scope, self.flush_token, writer, &flush);
    }

    /// Queues a committed write. Hydration counts, too: clients follow the scope wherever it goes.
    fn capture(self: &Arc<Self>, event: &SyncCommitEvent) {
        if self.is_disposed() || self.applying.is_current() {
            return;
        }
        let Some(scope) = self.scope.upgrade() else {
            return;
        };
        let key = scope.atom_key(event.target);
        let Some(key) = key.filter(|key| self.is_shared(key)) else {
            return;
        };
        let Some(next) = sync_encode_committed(&scope, event.target, &event.next) else {
            return;
        };
        let previous = self
            .field_deltas
            .then(|| sync_encode_committed(&scope, event.target, &event.previous))
            .flatten();
        let queued = {
            let mut pending = lock(&self.pending);
            QueuedPatch::queue(&mut pending.states, key, event, previous.as_ref(), next)
        };
        if queued {
            self.flush_later(&scope, thread::current().id());
        }
    }
}

/// A transaction that a client sent and that is not decided yet. Dropping it rejects it.
#[must_use = "accept or reject the transaction; dropping it rejects it"]
pub struct SyncWireTransaction {
    sent: Arc<SentTx>,
    connection: u64,
    /// `None` once it is decided.
    authority: Option<Weak<Inner>>,
}

impl fmt::Debug for SyncWireTransaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncWireTransaction")
            .field("tx_id", &self.sent.tx_id)
            .finish_non_exhaustive()
    }
}

impl SyncWireTransaction {
    /// Id that the client gave it.
    pub fn tx_id(&self) -> &str {
        &self.sent.tx_id
    }

    /// Connection that it came from: the [`SyncWirePeer::connection_id`] of its client. If the client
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

    fn take(&mut self) -> Option<Arc<Inner>> {
        let authority = self.authority.take()?.upgrade()?;
        lock(&authority.ledger).stop_waiting(&self.sent.tx_id);
        Some(authority)
    }

    /// Commits what the client sent.
    pub fn accept(mut self) {
        if let Some(authority) = self.take() {
            authority.commit(Arc::clone(&self.sent), None);
        }
    }

    /// Commits whatever `write` writes on this thread instead of what the client sent.
    pub fn accept_with(mut self, write: impl FnOnce() + Send + 'static) {
        if let Some(authority) = self.take() {
            authority.commit(Arc::clone(&self.sent), Some(Box::new(write)));
        }
    }

    /// Commits nothing. The client gets back the values that the transaction would have changed.
    pub fn reject(mut self, code: WireErrorCode, reason: Option<String>, retryable: Option<bool>) {
        self.refuse(code, reason, retryable);
    }

    fn refuse(&mut self, code: WireErrorCode, reason: Option<String>, retryable: Option<bool>) {
        if let Some(authority) = self.take() {
            authority.queue(thread::current().id(), None);
            authority.run(Task::Refuse {
                tx_id: self.sent.tx_id.clone(),
                decision: Decision::Refused {
                    code,
                    reason,
                    retryable,
                },
            });
        }
    }
}

impl Drop for SyncWireTransaction {
    fn drop(&mut self) {
        self.refuse(WireErrorCode::Internal, None, None);
    }
}

/// A client connected to a [`SyncWireAuthority`]. Dropping it disconnects the client.
#[must_use = "dropping a SyncWirePeer immediately disconnects it; keep the handle alive"]
pub struct SyncWirePeer {
    peer: Arc<Peer>,
    authority: Weak<Inner>,
}

impl fmt::Debug for SyncWirePeer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncWirePeer")
            .field("peer_id", &self.peer_id())
            .field("ready", &self.is_ready())
            .finish_non_exhaustive()
    }
}

impl SyncWirePeer {
    /// Tells the connections of one authority apart. A client that comes back gets a new one.
    pub fn connection_id(&self) -> u64 {
        self.peer.id
    }

    /// Name the client gave itself, once it said `hello`.
    pub fn peer_id(&self) -> Option<String> {
        lock(&self.peer.link).name.clone()
    }

    /// Whether the client has introduced itself and gets every commit.
    pub fn is_ready(&self) -> bool {
        !self.peer.is_closed() && lock(&self.peer.link).joined.is_some()
    }

    /// Capabilities that both sides support.
    pub fn negotiated_capabilities(&self) -> Vec<WireCapability> {
        lock(&self.peer.link).capabilities.clone()
    }

    /// Disconnects the client.
    pub fn dispose(&mut self) {
        if let Some(authority) = self.authority.upgrade() {
            authority.disconnect(&self.peer);
        }
    }
}

impl Drop for SyncWirePeer {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Makes a [`SyncScope`] the source of truth for any number of clients.
///
/// Every commit gets one number in one log, whichever thread made it and whether or not anybody is
/// connected, and goes to all clients as one frame that is encoded once. Clients repeat
/// transactions whose answer they missed, and each is applied once. Disposes on `Drop`.
///
/// [`SyncWireFrameAdapter::send`] is called by one thread at a time, in the order of the log, and
/// should hand the frame over instead of waiting for the network.
#[must_use = "dropping a SyncWireAuthority immediately disposes it; keep the handle alive"]
pub struct SyncWireAuthority {
    scope: SyncScope,
    inner: Arc<Inner>,
    observer: Option<SyncHookGuard>,
    cleanups: Vec<SyncCleanupFn>,
}

impl fmt::Debug for SyncWireAuthority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncWireAuthority")
            .field("log_id", &self.inner.log_id)
            .field("head_seq", &self.head_seq())
            .field("peers", &self.peer_count())
            .finish_non_exhaustive()
    }
}

impl SyncWireAuthority {
    /// Name of the log.
    pub fn log_id(&self) -> &str {
        &self.inner.log_id
    }

    /// LSN of the last commit that was numbered.
    pub fn head_seq(&self) -> u64 {
        lock(&self.inner.ledger).log.head_seq()
    }

    /// Number of connected clients.
    pub fn peer_count(&self) -> usize {
        lock(&self.inner.peers).len()
    }

    /// Serves the client at the other end of `adapter` as long as the returned handle lives.
    pub fn connect<A: SyncWireFrameAdapter>(&self, adapter: A) -> SyncWirePeer {
        self.serve(Box::new(adapter), None)
    }

    /// Same as [`Self::connect`] for a client that may only read and write the keys and collections
    /// that `filter` selects. Clients that share one `Arc` also share the frames encoded for them.
    pub fn connect_filtered<A: SyncWireFrameAdapter>(
        &self,
        adapter: A,
        filter: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    ) -> SyncWirePeer {
        self.serve(Box::new(adapter), Some(filter))
    }

    fn serve(
        &self,
        adapter: Box<dyn SyncWireFrameAdapter>,
        filter: Option<Filter>,
    ) -> SyncWirePeer {
        let peer = Arc::new(Peer {
            id: self.inner.connections.fetch_add(1, Ordering::Relaxed) + 1,
            adapter,
            filter,
            link: Mutex::new(Link::new()),
            cleanup: Mutex::new(None),
            closed: AtomicBool::new(false),
        });
        let gone = {
            let mut peers = lock(&self.inner.peers);
            let all = peers.iter().chain([&peer]).cloned().collect();
            core::mem::replace(&mut *peers, all)
        };
        drop(gone);
        let (authority, weak_peer) = (Arc::downgrade(&self.inner), Arc::downgrade(&peer));
        let cleanup = peer.adapter.subscribe(Arc::new(move |frame: &WireFrame| {
            if let (Some(authority), Some(peer)) = (authority.upgrade(), weak_peer.upgrade()) {
                authority.on_frame(&peer, frame);
            }
        }));
        let previous = lock(&peer.cleanup).replace(cleanup);
        drop(previous);
        if self.inner.is_disposed() {
            self.inner.disconnect(&peer);
        }
        // It may have been closed before there was a cleanup to run.
        let late = peer.is_closed().then(|| lock(&peer.cleanup).take());
        if let Some(cleanup) = late.flatten() {
            cleanup();
        }
        SyncWirePeer {
            peer,
            authority: Arc::downgrade(&self.inner),
        }
    }

    /// Deletes `key` here and for all clients.
    pub fn delete_key(&self, key: &str) {
        if self.inner.is_disposed() || !self.inner.is_shared(key) {
            return;
        }
        sync_delete_keyed(&self.scope, key);
        let writer = thread::current().id();
        {
            let mut pending = lock(&self.inner.pending);
            let states = pending.states.entry(writer).or_default();
            states.insert(key.to_owned(), QueuedPatch::delete());
        }
        self.inner.flush_later(&self.scope, writer);
    }

    /// Commits what this thread wrote in its running batch so far to the log.
    pub fn flush(&self) {
        self.inner.flush(thread::current().id());
    }

    /// Everything that [`SyncWireAuthorityOptions::restore`] needs. Transactions that are not decided
    /// yet are not part of it: clients send them again.
    ///
    /// Do not call it from within a transaction, or while another thread writes or delivers frames:
    /// what is being committed at that moment can be in it without its decision or number.
    pub fn checkpoint(&self) -> WireCheckpoint {
        self.flush();
        // First, so that a commit from now on is missing here rather than in the state.
        let (seq, decisions) = {
            let log = &lock(&self.inner.ledger).log;
            (log.head_seq(), log.decisions())
        };
        // Values of keys that nobody has registered yet are still waiting.
        let mut state = sync_all_pending(&self.scope);
        state.extend(sync_dehydrate(&self.scope));
        let rows = self.inner.collections.iter().chain(&self.inner.hidden);
        WireCheckpoint {
            log_id: self.inner.log_id.clone(),
            seq,
            state,
            deleted: sync_deleted(&self.scope),
            collections: rows
                .map(|(name, target)| (name.clone(), target.snapshot_wire()))
                .collect(),
            decisions,
        }
    }

    /// Disconnects all clients and stops following the scope.
    pub fn dispose(&mut self) {
        self.inner.dispose();
        self.observer.take();
        for cleanup in self.cleanups.drain(..) {
            cleanup();
        }
    }
}

impl Drop for SyncWireAuthority {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Creates a [`SyncWireAuthority`] over `scope`. Register its keys with
/// [`sync_hydratable`](crate::sync_hydratable) before clients connect: only registered ones are
/// shared.
pub fn create_sync_wire_authority(
    scope: &SyncScope,
    options: SyncWireAuthorityOptions,
) -> SyncWireAuthority {
    let peer_id = options.peer_id.unwrap_or_else(|| random_name("rs_sync"));
    let log_id = options.log_id.unwrap_or_else(|| random_name("log"));
    let mk_tx_id = options.create_tx_id.unwrap_or_else(|| {
        let (prefix, seq) = (peer_id.clone(), AtomicU64::new(1));
        Arc::new(move || format!("{prefix}:{}", seq.fetch_add(1, Ordering::Relaxed)))
    });
    let is_shared = |name: &str| options.filter.as_ref().is_none_or(|f| f(name));
    let (collections, hidden) = options
        .collections
        .into_iter()
        .partition(|(name, _)| is_shared(name));
    let restore = options.restore;
    let is_same = restore.as_ref().is_some_and(|from| from.log_id == log_id);
    let head = restore.as_ref().filter(|_| is_same).map(|from| from.seq);
    let inner = Arc::new(Inner {
        scope: scope.downgrade(),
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
        connections: AtomicU64::new(0),
        ledger: Mutex::new(Ledger {
            log: AuthorityLog::new(
                options.initial_seq.or(head).unwrap_or(0),
                options.replay_size,
                options.history_size,
            ),
            open: BTreeMap::new(),
        }),
        peers: Mutex::default(),
        pending: Mutex::default(),
        applying: ApplyingThreads::default(),
        snapshot: Mutex::default(),
        tasks: SyncOutbox::default(),
        disposed: AtomicBool::new(false),
        flush_token: scope.extension_token(),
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
fn follow(scope: &SyncScope, inner: Arc<Inner>) -> SyncWireAuthority {
    let weak = Arc::downgrade(&inner);
    let observer = scope.observe_commits(move |event| {
        if let Some(authority) = weak.upgrade() {
            authority.capture(event);
        }
    });
    let mut cleanups = Vec::with_capacity(inner.collections.len());
    for (name, target) in &inner.collections {
        let (weak, name) = (Arc::downgrade(&inner), name.clone());
        cleanups.push(target.subscribe_changes(Arc::new(
            move |deltas: &[CollectionWireDelta]| {
                let Some(authority) = weak.upgrade().filter(|a| !a.is_disposed()) else {
                    return;
                };
                let Some(scope) = authority.scope.upgrade().filter(|_| !deltas.is_empty()) else {
                    return;
                };
                let writer = change_writer();
                lock(&authority.pending).rows.push(writer, &name, deltas);
                authority.flush_later(&scope, writer);
            },
        )));
    }
    let on_dispose = Arc::downgrade(&inner);
    scope.on_dispose(move || {
        if let Some(authority) = on_dispose.upgrade() {
            authority.dispose();
        }
    });
    SyncWireAuthority {
        scope: scope.clone(),
        inner,
        observer: Some(observer),
        cleanups,
    }
}
