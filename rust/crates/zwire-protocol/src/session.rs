//! Wire Protocol v5 session state machine (`#![no_std]` + `alloc`): capability negotiation,
//! bounded [`ReplayLog`], monotonic LSN gap detection & `resume(afterSeq)`, ACK/NACK optimistic
//! settlement callbacks, sans-I/O heartbeat probing, and structured error routing.

use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::format;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::fmt;
use core::mem::DropGuard;

use zwire_core::internal::{
    ScopeInstrumentation, alloc_token, find_atom_key, is_hydrating, register_instrumentation,
    remove_flush_hook, report_error, schedule_flush_hook,
};
use zwire_core::{Atom, CleanupFn, ErrorSource, HookGuard, NodeId, Scope};

use crate::collection::{
    CollectionBridgeTarget, CollectionPatch, CollectionWireDelta, coalesce_collection_deltas,
};
use crate::frame::{WireCapability, WireErrorCode, WireFrame, negotiate_capabilities};
use crate::ssr::{WireRegistry, dehydrate, delete_keyed, hydrate};
use crate::sync_bridge::{
    MAX_SENT_TX_IDS, PatchOrigin, PendingLocalPatch, StatePatch, accept_transactions,
    apply_remote_state_patch, diff_object_into_pending, materialize_pending_patches,
};
use crate::wire::{WireCodec, WireValue};

/// Result of querying a [`ReplayLog`] for sequenced frames after a given LSN.
#[derive(Debug, Clone, PartialEq)]
pub enum ReplayResult {
    /// Contiguous sequenced `patch` frames with `seq > after_seq`.
    Patches(Vec<WireFrame>),
    /// Requested `after_seq` is older than the retention window; caller should send a `snapshot`.
    Expired {
        /// Current authoritative head LSN.
        head_seq: u64,
    },
}

/// Bounded ring buffer of sequenced v5 `patch` frames supporting `resume(afterSeq)`.
#[derive(Debug, Clone)]
pub struct ReplayLog {
    max_entries: usize,
    head_seq: u64,
    entries: VecDeque<(u64, WireFrame)>,
}

impl ReplayLog {
    /// Creates a new replay log retaining up to `max_entries` sequenced frames (clamped to >= 1).
    pub fn new(max_entries: usize) -> Self {
        Self::with_initial_seq(max_entries, 0)
    }

    /// Creates a replay log starting at `initial_seq`.
    pub fn with_initial_seq(max_entries: usize, initial_seq: u64) -> Self {
        Self {
            max_entries: max_entries.max(1),
            head_seq: initial_seq,
            entries: VecDeque::new(),
        }
    }

    /// Highest LSN recorded so far.
    #[inline]
    pub const fn head_seq(&self) -> u64 {
        self.head_seq
    }

    /// Lowest LSN currently retained in the buffer, if any.
    #[inline]
    pub fn oldest_seq(&self) -> Option<u64> {
        self.entries.front().map(|(seq, _)| *seq)
    }

    /// Number of retained frames.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if no frames are retained.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Appends a new patch batch, assigning the next monotonic LSN and returning the `WireFrame::Patch`.
    pub fn append(&mut self, tx_id: String, patches: Vec<StatePatch>) -> WireFrame {
        self.append_with_collections(tx_id, patches, Vec::new())
    }

    /// Appends a new state + collection patch batch, assigning the next monotonic LSN.
    pub fn append_with_collections(
        &mut self,
        tx_id: String,
        patches: Vec<StatePatch>,
        collections: Vec<CollectionPatch>,
    ) -> WireFrame {
        self.head_seq = self.head_seq.saturating_add(1);
        let seq = self.head_seq;
        let frame = WireFrame::Patch {
            tx_id,
            seq: Some(seq),
            patches,
            collections,
            requires_ack: None,
        };
        self.entries.push_back((seq, frame.clone()));
        while self.entries.len() > self.max_entries {
            self.entries.pop_front();
        }
        frame
    }

    /// Returns all retained frames with `seq > after_seq`, or [`ReplayResult::Expired`] if
    /// `after_seq` has been evicted.
    pub fn since(&self, after_seq: u64) -> ReplayResult {
        if after_seq >= self.head_seq {
            return ReplayResult::Patches(Vec::new());
        }
        let Some(oldest) = self.oldest_seq() else {
            return ReplayResult::Expired {
                head_seq: self.head_seq,
            };
        };
        if after_seq.saturating_add(1) < oldest {
            return ReplayResult::Expired {
                head_seq: self.head_seq,
            };
        }
        let frames = self
            .entries
            .iter()
            .filter(|(seq, _)| *seq > after_seq)
            .map(|(_, frame)| frame.clone())
            .collect();
        ReplayResult::Patches(frames)
    }
}

/// Lifecycle state of a [`WireSession`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireSessionState {
    /// Created, handshake not yet sent.
    Idle,
    /// `hello` sent; awaiting `welcome`.
    Handshaking,
    /// Handshake complete and in-sync.
    Ready,
    /// Sequence gap detected; awaiting `resume` replay or `snapshot`.
    Resuming,
    /// Disposed / disconnected.
    Closed,
}

/// Role of a peer in v5 capability negotiation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WireSessionRole {
    /// Initiates `hello` and accepts `welcome`.
    #[default]
    Client,
    /// Accepts `hello` and responds with `welcome`.
    Server,
}

/// Result of a sans-I/O heartbeat check via [`WireSession::check_heartbeat`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatStatus {
    /// Connection is healthy; no action required.
    Ok,
    /// Heartbeat interval elapsed; caller should send a `ping`.
    SendPing,
    /// Pong timeout exceeded; connection should be considered stale.
    TimedOut,
}

/// Settlement hooks linking an in-flight `txId` to an optimistic layer (keeping `zwire-protocol`
/// free of any `zwire-tx` dependency per the 2-tier star topology).
pub trait OptimisticSettlement: 'static {
    /// Called on `ack` to settle the optimistic layer, applying any authoritative server updates
    /// atomically inside `apply_server`.
    fn settle_with(&mut self, apply_server: &mut dyn FnMut());
    /// Called on `nack` to revert the optimistic layer.
    fn revert(&mut self);
}

/// Closure-backed [`OptimisticSettlement`] implementation.
pub struct SettlementCallbacks {
    on_settle: Option<Box<dyn FnOnce(&mut dyn FnMut())>>,
    on_revert: Option<Box<dyn FnOnce()>>,
}

impl fmt::Debug for SettlementCallbacks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SettlementCallbacks")
            .field("pending", &self.on_settle.is_some())
            .finish_non_exhaustive()
    }
}

impl SettlementCallbacks {
    /// Creates a settlement handler from `on_settle` and `on_revert` closures.
    pub fn new(
        on_settle: impl FnOnce(&mut dyn FnMut()) + 'static,
        on_revert: impl FnOnce() + 'static,
    ) -> Self {
        Self {
            on_settle: Some(Box::new(on_settle)),
            on_revert: Some(Box::new(on_revert)),
        }
    }
}

impl OptimisticSettlement for SettlementCallbacks {
    fn settle_with(&mut self, apply_server: &mut dyn FnMut()) {
        self.on_revert = None;
        if let Some(f) = self.on_settle.take() {
            f(apply_server);
        }
    }

    fn revert(&mut self) {
        self.on_settle = None;
        if let Some(f) = self.on_revert.take() {
            f();
        }
    }
}

/// Transport adapter exchanging v5 [`WireFrame`] messages on a single-threaded [`Scope`].
pub trait WireFrameAdapter: 'static {
    /// Sends a single v5 [`WireFrame`] to the remote peer.
    fn send(&self, frame: &WireFrame);
    /// Subscribes to inbound v5 [`WireFrame`] messages and returns a teardown closure.
    fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> CleanupFn;
}

/// Configuration options for [`create_wire_session`].
pub struct WireSessionOptions {
    role: WireSessionRole,
    peer_id: Option<String>,
    session_id: Option<String>,
    capabilities: Vec<WireCapability>,
    auto_handshake: bool,
    explicit_by_key: BTreeMap<String, NodeId>,
    explicit_by_id: BTreeMap<NodeId, String>,
    explicit_codecs: Vec<(NodeId, Box<dyn Fn(&WireRegistry)>)>,
    collections: BTreeMap<String, Rc<dyn CollectionBridgeTarget>>,
    field_deltas: Option<bool>,
    on_delete: Option<Rc<dyn Fn(&str)>>,
    filter: Option<Rc<dyn Fn(&str) -> bool>>,
    create_tx_id: Option<Rc<dyn Fn() -> String>>,
    replay_log: Option<Rc<RefCell<ReplayLog>>>,
    initial_seq: u64,
    max_gap_buffer: usize,
    heartbeat_ms: Option<u64>,
    on_gap: Option<Rc<dyn Fn(u64, u64)>>,
    on_protocol_error: Option<Rc<dyn Fn(&WireFrame)>>,
}

impl Default for WireSessionOptions {
    fn default() -> Self {
        Self {
            role: WireSessionRole::Client,
            peer_id: None,
            session_id: None,
            capabilities: vec![
                WireCapability::Ack,
                WireCapability::Collections,
                WireCapability::Fields,
                WireCapability::Heartbeat,
                WireCapability::Resume,
                WireCapability::Tombstone,
            ],
            auto_handshake: true,
            explicit_by_key: BTreeMap::new(),
            explicit_by_id: BTreeMap::new(),
            explicit_codecs: Vec::new(),
            collections: BTreeMap::new(),
            field_deltas: None,
            on_delete: None,
            filter: None,
            create_tx_id: None,
            replay_log: None,
            initial_seq: 0,
            max_gap_buffer: 64,
            heartbeat_ms: None,
            on_gap: None,
            on_protocol_error: None,
        }
    }
}

impl fmt::Debug for WireSessionOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WireSessionOptions")
            .field("role", &self.role)
            .field("peer_id", &self.peer_id)
            .field("capabilities", &self.capabilities)
            .field("auto_handshake", &self.auto_handshake)
            .field("initial_seq", &self.initial_seq)
            .field("max_gap_buffer", &self.max_gap_buffer)
            .finish_non_exhaustive()
    }
}

impl WireSessionOptions {
    /// Creates default v5 session options (client role, `ack`/`heartbeat`/`resume` capabilities).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets whether this peer initiates (`Client`) or accepts (`Server`) handshakes.
    pub const fn role(mut self, role: WireSessionRole) -> Self {
        self.role = role;
        self
    }

    /// Sets the peer identifier advertised in `hello`/`welcome`.
    pub fn peer_id(mut self, id: impl Into<String>) -> Self {
        self.peer_id = Some(id.into());
        self
    }

    /// Sets an optional logical session identifier.
    pub fn session_id(mut self, id: impl Into<String>) -> Self {
        self.session_id = Some(id.into());
        self
    }

    /// Sets the local capability list advertised during negotiation.
    pub fn capabilities(mut self, capabilities: Vec<WireCapability>) -> Self {
        self.capabilities = capabilities;
        self
    }

    /// Controls whether a client session automatically sends `hello` on creation.
    pub const fn auto_handshake(mut self, enabled: bool) -> Self {
        self.auto_handshake = enabled;
        self
    }

    /// Explicitly binds `atom` to `key` in addition to keyed [`crate::hydratable`] atoms.
    pub fn bind_atom<T: WireCodec + 'static>(
        mut self,
        key: impl Into<String>,
        atom: Atom<T>,
    ) -> Self {
        let k = key.into();
        let id = atom.id();
        self.explicit_by_key.insert(k.clone(), id);
        self.explicit_by_id.insert(id, k);
        self.explicit_codecs
            .push((id, Box::new(move |reg| reg.register_codec::<T>(id))));
        self
    }

    /// Binds a [`CollectionBridgeTarget`] under `name` for v5 `CollectionPatch` & `snapshot` sync.
    pub fn bind_collection<C: CollectionBridgeTarget>(
        mut self,
        name: impl Into<String>,
        collection: C,
    ) -> Self {
        self.collections.insert(name.into(), Rc::new(collection));
        self
    }

    /// Explicitly enables or disables `op: "fields"` delta emission (defaults to negotiated
    /// `WireCapability::Fields`).
    pub const fn field_deltas(mut self, enabled: bool) -> Self {
        self.field_deltas = Some(enabled);
        self
    }

    /// Registers a callback invoked when an inbound `op: "delete"` tombstone arrives.
    pub fn on_delete(mut self, f: impl Fn(&str) + 'static) -> Self {
        self.on_delete = Some(Rc::new(f));
        self
    }

    /// Filters which keys are synchronized in both directions.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + 'static) -> Self {
        self.filter = Some(Rc::new(f));
        self
    }

    /// Customizes transaction ID generation.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + 'static) -> Self {
        self.create_tx_id = Some(Rc::new(f));
        self
    }

    /// Attaches a bounded [`ReplayLog`] for serving `resume(afterSeq)` and assigning monotonic LSNs.
    pub fn replay_log(mut self, log: ReplayLog) -> Self {
        self.replay_log = Some(Rc::new(RefCell::new(log)));
        self
    }

    /// Sets the initial applied LSN watermark.
    pub const fn initial_seq(mut self, seq: u64) -> Self {
        self.initial_seq = seq;
        self
    }

    /// Sets the maximum number of out-of-order frames buffered during gap recovery.
    pub fn max_gap_buffer(mut self, max: usize) -> Self {
        self.max_gap_buffer = max.max(1);
        self
    }

    /// Sets the recommended heartbeat interval advertised in `welcome`.
    pub const fn heartbeat_ms(mut self, ms: u64) -> Self {
        self.heartbeat_ms = Some(ms);
        self
    }

    /// Callback invoked when a sequence gap is detected (`expected_seq`, `received_seq`).
    pub fn on_gap(mut self, f: impl Fn(u64, u64) + 'static) -> Self {
        self.on_gap = Some(Rc::new(f));
        self
    }

    /// Callback invoked on inbound `WireFrame::Error` frames.
    pub fn on_protocol_error(mut self, f: impl Fn(&WireFrame) + 'static) -> Self {
        self.on_protocol_error = Some(Rc::new(f));
        self
    }
}

struct SessionShared {
    state: WireSessionState,
    negotiated: Vec<WireCapability>,
    last_applied_seq: u64,
    resume_requested_for: Option<u64>,
    gap_buffer: BTreeMap<u64, WireFrame>,
    pending_settlements: BTreeMap<String, Box<dyn OptimisticSettlement>>,
    sent_tx_ids: VecDeque<String>,
    received_tx_ids: VecDeque<String>,
    last_ping_sent_ms: Option<u64>,
    last_pong_ms: Option<u64>,
    last_rtt_ms: Option<u64>,
}

/// Active Wire Protocol v5 session handle (automatically disposes on `Drop`).
#[must_use = "dropping a WireSession immediately disposes it; keep the handle alive"]
pub struct WireSession {
    scope: Scope,
    peer_id: String,
    session_id: Option<String>,
    local_capabilities: Vec<WireCapability>,
    filter: Option<Rc<dyn Fn(&str) -> bool>>,
    collections: Rc<BTreeMap<String, Rc<dyn CollectionBridgeTarget>>>,
    adapter: Rc<dyn WireFrameAdapter>,
    shared: Rc<RefCell<SessionShared>>,
    replay_log: Option<Rc<RefCell<ReplayLog>>>,
    mk_tx_id: Rc<dyn Fn() -> String>,
    pending: Rc<RefCell<BTreeMap<String, PendingLocalPatch>>>,
    pending_collections: Rc<RefCell<BTreeMap<String, Vec<CollectionWireDelta>>>>,
    flush_token: u64,
    flush_fn: Rc<dyn Fn()>,
    disposed: Rc<Cell<bool>>,
    inst_guard: HookGuard,
    col_cleanups: Vec<CleanupFn>,
    remote_cleanup: Rc<RefCell<Option<CleanupFn>>>,
}

impl fmt::Debug for WireSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.try_borrow().map(|s| s.state).ok();
        let seq = self.shared.try_borrow().map(|s| s.last_applied_seq).ok();
        f.debug_struct("WireSession")
            .field("peer_id", &self.peer_id)
            .field("state", &state)
            .field("last_applied_seq", &seq)
            .field("disposed", &self.disposed.get())
            .finish_non_exhaustive()
    }
}

impl WireSession {
    /// Current session lifecycle state.
    pub fn state(&self) -> WireSessionState {
        self.shared.borrow().state
    }

    /// Peer identifier for this session.
    pub fn peer_id(&self) -> &str {
        &self.peer_id
    }

    /// Capabilities negotiated during `hello`/`welcome`.
    pub fn negotiated_capabilities(&self) -> Vec<WireCapability> {
        self.shared.borrow().negotiated.clone()
    }

    /// Last contiguously applied sequence number (LSN).
    pub fn last_applied_seq(&self) -> u64 {
        self.shared.borrow().last_applied_seq
    }

    /// Most recent measured heartbeat round-trip time in milliseconds, if any.
    pub fn last_rtt_ms(&self) -> Option<u64> {
        self.shared.borrow().last_rtt_ms
    }

    /// Number of coalesced local key writes and collection deltas awaiting flush.
    pub fn pending_count(&self) -> usize {
        let cols: usize = self
            .pending_collections
            .borrow()
            .values()
            .map(Vec::len)
            .sum();
        self.pending.borrow().len() + cols
    }

    /// Initiates a v5 `hello` handshake, optionally requesting immediate resume from `after_seq`.
    pub fn handshake(&self, after_seq: Option<u64>) {
        if self.disposed.get() {
            return;
        }
        let seq_arg = {
            let mut st = self.shared.borrow_mut();
            st.state = WireSessionState::Handshaking;
            after_seq.or_else(|| (st.last_applied_seq > 0).then_some(st.last_applied_seq))
        };
        let mut caps = self.local_capabilities.clone();
        caps.sort();
        caps.dedup();
        let frame = WireFrame::Hello {
            peer_id: self.peer_id.clone(),
            capabilities: caps,
            after_seq: seq_arg,
            session_id: self.session_id.clone(),
        };
        self.adapter.send(&frame);
    }

    /// Sends an explicit `resume` request for all frames with `seq > after_seq`.
    pub fn resume(&self, after_seq: Option<u64>) {
        if self.disposed.get() {
            return;
        }
        let target = {
            let mut st = self.shared.borrow_mut();
            let target = after_seq.unwrap_or(st.last_applied_seq);
            st.state = WireSessionState::Resuming;
            st.resume_requested_for = Some(target);
            target
        };
        let frame = WireFrame::Resume {
            after_seq: target,
            session_id: self.session_id.clone(),
        };
        self.adapter.send(&frame);
    }

    /// Sends a `ping` frame stamped with `now_ms`.
    pub fn ping(&self, now_ms: u64) {
        if self.disposed.get() {
            return;
        }
        let seq = {
            let mut st = self.shared.borrow_mut();
            st.last_ping_sent_ms = Some(now_ms);
            (st.last_applied_seq > 0).then_some(st.last_applied_seq)
        };
        let frame = WireFrame::Ping {
            ts: Some(now_ms),
            seq,
        };
        self.adapter.send(&frame);
    }

    /// Sans-I/O heartbeat evaluator for `#![no_std]` callers.
    pub fn check_heartbeat(
        &self,
        now_ms: u64,
        interval_ms: u64,
        timeout_ms: u64,
    ) -> HeartbeatStatus {
        let st = self.shared.borrow();
        if let Some(sent) = st.last_ping_sent_ms {
            let awaiting_pong = st.last_pong_ms.is_none_or(|pong| pong < sent);
            if awaiting_pong && now_ms.saturating_sub(sent) >= timeout_ms {
                return HeartbeatStatus::TimedOut;
            }
            if now_ms.saturating_sub(sent) >= interval_ms {
                return HeartbeatStatus::SendPing;
            }
            HeartbeatStatus::Ok
        } else {
            HeartbeatStatus::SendPing
        }
    }

    /// Sends a full `snapshot` frame of the current committed scope state and bound collections.
    pub fn send_snapshot(&self) {
        if self.disposed.get() {
            return;
        }
        let seq = self.replay_log.as_ref().map_or_else(
            || self.shared.borrow().last_applied_seq,
            |log| log.borrow().head_seq(),
        );
        let mut state = dehydrate(&self.scope);
        if let Some(f) = &self.filter {
            state.retain(|k, _| f(k));
        }
        let mut collections = BTreeMap::new();
        for (name, target) in self.collections.iter() {
            if let Some(f) = &self.filter
                && !f(name)
            {
                continue;
            }
            collections.insert(name.clone(), target.snapshot_wire());
        }
        let frame = WireFrame::Snapshot {
            seq,
            state,
            collections,
        };
        self.adapter.send(&frame);
    }

    /// Marks `key` tombstoned in the scope and queues an outbound `op: "delete"` patch.
    pub fn delete_key(&self, key: &str) {
        if self.disposed.get() {
            return;
        }
        if let Some(f) = &self.filter
            && !f(key)
        {
            return;
        }
        delete_keyed(&self.scope, key);
        self.pending
            .borrow_mut()
            .insert(key.to_owned(), PendingLocalPatch::Delete);
        schedule_flush_hook(&self.scope, self.flush_token, Rc::clone(&self.flush_fn));
    }

    /// Binds an [`OptimisticSettlement`] handler to `tx_id` so incoming `ack`/`nack` settles or
    /// reverts the corresponding optimistic layer.
    pub fn bind_settlement(&self, tx_id: impl Into<String>, settlement: impl OptimisticSettlement) {
        if self.disposed.get() {
            return;
        }
        self.shared
            .borrow_mut()
            .pending_settlements
            .insert(tx_id.into(), Box::new(settlement));
    }

    /// Sends an optimistic patch batch with `requires_ack = true`, binding `settlement` to the
    /// generated `tx_id`, and returns that `tx_id`.
    pub fn send_optimistic(
        &self,
        entries: Vec<(String, WireValue)>,
        settlement: impl OptimisticSettlement,
    ) -> String {
        let tx_id = (self.mk_tx_id)();
        if self.disposed.get() {
            return tx_id;
        }
        {
            let mut st = self.shared.borrow_mut();
            if st.sent_tx_ids.len() >= MAX_SENT_TX_IDS {
                st.sent_tx_ids.pop_front();
            }
            st.sent_tx_ids.push_back(tx_id.clone());
            st.pending_settlements
                .insert(tx_id.clone(), Box::new(settlement));
        }
        let patches: Vec<StatePatch> = entries
            .into_iter()
            .map(|(key, value)| StatePatch::set(key, value, PatchOrigin::Local, tx_id.clone()))
            .collect();
        let frame = WireFrame::Patch {
            tx_id: tx_id.clone(),
            seq: None,
            patches,
            collections: Vec::new(),
            requires_ack: Some(true),
        };
        self.adapter.send(&frame);
        tx_id
    }

    /// Sends an authoritative `ack` frame for `tx_id`.
    pub fn ack(
        &self,
        tx_id: impl Into<String>,
        seq: Option<u64>,
        patches: Option<Vec<StatePatch>>,
    ) {
        self.ack_with_collections(tx_id, seq, patches, None);
    }

    /// Sends an authoritative `ack` frame with optional state and collection patches.
    pub fn ack_with_collections(
        &self,
        tx_id: impl Into<String>,
        seq: Option<u64>,
        patches: Option<Vec<StatePatch>>,
        collections: Option<Vec<CollectionPatch>>,
    ) {
        if self.disposed.get() {
            return;
        }
        let frame = WireFrame::Ack {
            tx_id: tx_id.into(),
            seq,
            patches,
            collections,
        };
        self.adapter.send(&frame);
    }

    /// Sends an authoritative `nack` frame for `tx_id`.
    pub fn nack(
        &self,
        tx_id: impl Into<String>,
        code: WireErrorCode,
        reason: Option<String>,
        seq: Option<u64>,
        retryable: Option<bool>,
        patches: Option<Vec<StatePatch>>,
    ) {
        self.nack_with_collections(tx_id, code, reason, seq, retryable, patches, None);
    }

    /// Sends an authoritative `nack` frame for `tx_id` with optional corrective collection patches.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors all optional WireFrame::Nack fields"
    )]
    pub fn nack_with_collections(
        &self,
        tx_id: impl Into<String>,
        code: WireErrorCode,
        reason: Option<String>,
        seq: Option<u64>,
        retryable: Option<bool>,
        patches: Option<Vec<StatePatch>>,
        collections: Option<Vec<CollectionPatch>>,
    ) {
        if self.disposed.get() {
            return;
        }
        let frame = WireFrame::Nack {
            tx_id: tx_id.into(),
            code,
            reason,
            seq,
            retryable,
            patches,
            collections,
        };
        self.adapter.send(&frame);
    }

    /// Sends a structured `error` frame.
    pub fn send_error(
        &self,
        code: WireErrorCode,
        message: impl Into<String>,
        recoverable: bool,
        tx_id: Option<String>,
        seq: Option<u64>,
        details: Option<WireValue>,
    ) {
        if self.disposed.get() {
            return;
        }
        let frame = WireFrame::Error {
            code,
            message: message.into(),
            recoverable,
            tx_id,
            seq,
            details,
        };
        self.adapter.send(&frame);
    }

    /// Immediately flushes all pending local key writes as a v5 `patch` frame.
    pub fn flush(&self) {
        if self.disposed.get() {
            return;
        }
        remove_flush_hook(&self.scope, self.flush_token);
        (self.flush_fn)();
    }

    /// Disposes this session, detaching local hooks and remote subscriptions.
    pub fn dispose(&mut self) {
        if self.disposed.get() {
            return;
        }
        self.disposed.set(true);
        {
            let mut st = self.shared.borrow_mut();
            st.state = WireSessionState::Closed;
            st.gap_buffer.clear();
            st.pending_settlements.clear();
        }
        self.pending.borrow_mut().clear();
        self.pending_collections.borrow_mut().clear();
        remove_flush_hook(&self.scope, self.flush_token);
        self.inst_guard.unregister();
        for cleanup in self.col_cleanups.drain(..) {
            cleanup();
        }
        if let Some(cleanup) = self.remote_cleanup.borrow_mut().take() {
            cleanup();
        }
    }
}

impl Drop for WireSession {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Connects `scope` to a v5 [`WireFrameAdapter`] with capability negotiation, monotonic `seq` +
/// gap detection + `resume(afterSeq)`, `ack`/`nack` optimistic settlement, `ping`/`pong`, and
/// structured `error` handling.
#[expect(
    clippy::too_many_lines,
    reason = "session wiring shares local closures over a single scope without extra allocations"
)]
pub fn create_wire_session<A: WireFrameAdapter>(
    scope: &Scope,
    adapter: A,
    options: WireSessionOptions,
) -> WireSession {
    let reg = WireRegistry::for_scope(scope);
    for (_id, register) in options.explicit_codecs {
        register(&reg);
    }

    let peer_id = options.peer_id.unwrap_or_else(|| {
        #[cfg(feature = "std")]
        {
            use core::hash::BuildHasher;
            use std::hash::RandomState;
            format!("rs_{:016x}", RandomState::new().hash_one(()))
        }
        #[cfg(not(feature = "std"))]
        {
            String::from("rs_peer")
        }
    });

    let adapter: Rc<dyn WireFrameAdapter> = Rc::new(adapter);
    let filter = options.filter;
    let explicit_by_key = Rc::new(options.explicit_by_key);
    let explicit_by_id = Rc::new(options.explicit_by_id);
    let collections = Rc::new(options.collections);
    let field_deltas_override = options.field_deltas;
    let on_delete = options.on_delete;
    let local_capabilities = options.capabilities;
    let session_id = options.session_id;
    let replay_log = options.replay_log;
    let max_gap_buffer = options.max_gap_buffer;
    let heartbeat_ms = options.heartbeat_ms;
    let on_gap = options.on_gap;
    let on_protocol_error = options.on_protocol_error;

    let tx_seq = Rc::new(Cell::new(0u64));
    let mk_tx_id: Rc<dyn Fn() -> String> = if let Some(f) = options.create_tx_id {
        f
    } else {
        let seq = Rc::clone(&tx_seq);
        let prefix = peer_id.clone();
        Rc::new(move || {
            seq.update(|n| n + 1);
            format!("{prefix}:{}", seq.get())
        })
    };

    let shared = Rc::new(RefCell::new(SessionShared {
        state: WireSessionState::Idle,
        negotiated: Vec::new(),
        last_applied_seq: options.initial_seq,
        resume_requested_for: None,
        gap_buffer: BTreeMap::new(),
        pending_settlements: BTreeMap::new(),
        sent_tx_ids: VecDeque::new(),
        received_tx_ids: VecDeque::new(),
        last_ping_sent_ms: None,
        last_pong_ms: None,
        last_rtt_ms: None,
    }));

    let pending: Rc<RefCell<BTreeMap<String, PendingLocalPatch>>> =
        Rc::new(RefCell::new(BTreeMap::new()));
    let pending_collections: Rc<RefCell<BTreeMap<String, Vec<CollectionWireDelta>>>> =
        Rc::new(RefCell::new(BTreeMap::new()));
    let applying_remote = Rc::new(Cell::new(false));
    let disposed = Rc::new(Cell::new(false));
    let flush_token = alloc_token(scope);

    let flush_fn: Rc<dyn Fn()> = {
        let disposed = Rc::clone(&disposed);
        let pending = Rc::clone(&pending);
        let pending_collections = Rc::clone(&pending_collections);
        let shared = Rc::clone(&shared);
        let replay_log = replay_log.clone();
        let adapter = Rc::clone(&adapter);
        let mk_tx_id = Rc::clone(&mk_tx_id);
        Rc::new(move || {
            if disposed.get()
                || (pending.borrow().is_empty() && pending_collections.borrow().is_empty())
            {
                return;
            }
            let entries = core::mem::take(&mut *pending.borrow_mut());
            let col_entries = core::mem::take(&mut *pending_collections.borrow_mut());
            let tx_id = mk_tx_id();
            let patches = materialize_pending_patches(entries, &tx_id);
            let mut col_patches = Vec::new();
            for (name, deltas) in col_entries {
                for delta in coalesce_collection_deltas(&deltas) {
                    match delta {
                        CollectionWireDelta::Upsert { item, .. } => {
                            col_patches.push(CollectionPatch::upsert(
                                name.clone(),
                                item,
                                PatchOrigin::Local,
                                tx_id.clone(),
                            ));
                        }
                        CollectionWireDelta::Delete(id) => {
                            col_patches.push(CollectionPatch::delete(
                                name.clone(),
                                id,
                                PatchOrigin::Local,
                                tx_id.clone(),
                            ));
                        }
                        CollectionWireDelta::Clear => {
                            col_patches.push(CollectionPatch::clear(
                                name.clone(),
                                PatchOrigin::Local,
                                tx_id.clone(),
                            ));
                        }
                    }
                }
            }
            if patches.is_empty() && col_patches.is_empty() {
                return;
            }
            {
                let mut st = shared.borrow_mut();
                if st.sent_tx_ids.len() >= MAX_SENT_TX_IDS {
                    st.sent_tx_ids.pop_front();
                }
                st.sent_tx_ids.push_back(tx_id.clone());
            }
            let frame = if let Some(log) = &replay_log {
                let frame = log
                    .borrow_mut()
                    .append_with_collections(tx_id, patches, col_patches);
                if let WireFrame::Patch { seq: Some(s), .. } = &frame {
                    let mut st = shared.borrow_mut();
                    if *s > st.last_applied_seq {
                        st.last_applied_seq = *s;
                    }
                }
                frame
            } else {
                WireFrame::Patch {
                    tx_id,
                    seq: None,
                    patches,
                    collections: col_patches,
                    requires_ack: None,
                }
            };
            adapter.send(&frame);
        })
    };

    let remote_cleanup: Rc<RefCell<Option<CleanupFn>>> = Rc::new(RefCell::new(None));
    let inst_guard = {
        struct DetachOnDrop {
            disposed: Rc<Cell<bool>>,
            pending: Rc<RefCell<BTreeMap<String, PendingLocalPatch>>>,
            pending_collections: Rc<RefCell<BTreeMap<String, Vec<CollectionWireDelta>>>>,
            remote_cleanup: Rc<RefCell<Option<CleanupFn>>>,
        }
        impl Drop for DetachOnDrop {
            fn drop(&mut self) {
                self.disposed.set(true);
                self.pending.borrow_mut().clear();
                self.pending_collections.borrow_mut().clear();
                if let Some(cleanup) = self.remote_cleanup.borrow_mut().take() {
                    cleanup();
                }
            }
        }
        let detach_on_scope_dispose = DetachOnDrop {
            disposed: Rc::clone(&disposed),
            pending: Rc::clone(&pending),
            pending_collections: Rc::clone(&pending_collections),
            remote_cleanup: Rc::clone(&remote_cleanup),
        };
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let explicit_by_id = Rc::clone(&explicit_by_id);
        let filter = filter.clone();
        let reg = Rc::clone(&reg);
        let pending = Rc::clone(&pending);
        let shared = Rc::clone(&shared);
        let flush_fn = Rc::clone(&flush_fn);

        register_instrumentation(
            scope,
            ScopeInstrumentation {
                on_write: Some(Rc::new(move |id, prev_base, next_base, _prev_ver| {
                    let _ = &detach_on_scope_dispose;
                    if disposed.get() || applying_remote.get() {
                        return;
                    }
                    let Some(sc) = weak_sc.upgrade() else {
                        return;
                    };
                    if is_hydrating(&sc) {
                        return;
                    }
                    let Some(key) = explicit_by_id
                        .get(&id)
                        .cloned()
                        .or_else(|| find_atom_key(&sc, id))
                    else {
                        return;
                    };
                    if let Some(f) = &filter
                        && !f(&key)
                    {
                        return;
                    }
                    let Some(next_wire) = reg.encode(id, next_base) else {
                        return;
                    };
                    reg.clear_tombstone(&key);
                    let use_fields = field_deltas_override.unwrap_or_else(|| {
                        shared.borrow().negotiated.contains(&WireCapability::Fields)
                    });
                    let queued = if use_fields && let Some(prev_wire) = reg.encode(id, prev_base) {
                        diff_object_into_pending(
                            &mut pending.borrow_mut(),
                            key,
                            &prev_wire,
                            &next_wire,
                        )
                    } else {
                        pending
                            .borrow_mut()
                            .insert(key, PendingLocalPatch::Set(next_wire));
                        true
                    };
                    if queued {
                        schedule_flush_hook(&sc, flush_token, Rc::clone(&flush_fn));
                    }
                })),
                ..ScopeInstrumentation::default()
            },
        )
    };

    let mut col_cleanups = Vec::with_capacity(collections.len());
    for (name, target) in collections.iter() {
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let filter = filter.clone();
        let pending_collections = Rc::clone(&pending_collections);
        let flush_fn = Rc::clone(&flush_fn);
        let col_name = name.clone();
        col_cleanups.push(target.subscribe_changes(Rc::new(
            move |deltas: &[CollectionWireDelta]| {
                if disposed.get() || applying_remote.get() || deltas.is_empty() {
                    return;
                }
                let Some(sc) = weak_sc.upgrade() else {
                    return;
                };
                if is_hydrating(&sc) {
                    return;
                }
                if let Some(f) = &filter
                    && !f(&col_name)
                {
                    return;
                }
                pending_collections
                    .borrow_mut()
                    .entry(col_name.clone())
                    .or_default()
                    .extend_from_slice(deltas);
                schedule_flush_hook(&sc, flush_token, Rc::clone(&flush_fn));
            },
        )));
    }

    let apply_patches_batch = {
        let applying_remote = Rc::clone(&applying_remote);
        let explicit_by_key = Rc::clone(&explicit_by_key);
        let collections = Rc::clone(&collections);
        let filter = filter.clone();
        let on_delete = on_delete.clone();
        let reg = Rc::clone(&reg);
        let shared = Rc::clone(&shared);

        Rc::new(
            move |sc: &Scope, patches: &[StatePatch], col_patches: &[CollectionPatch]| {
                if patches.is_empty() && col_patches.is_empty() {
                    return;
                }
                let accepted: BTreeSet<String> = {
                    let mut st = shared.borrow_mut();
                    let SessionShared {
                        received_tx_ids,
                        sent_tx_ids,
                        ..
                    } = &mut *st;
                    let mut acc = accept_transactions(received_tx_ids, sent_tx_ids, patches);
                    for cp in col_patches {
                        if !sent_tx_ids.contains(&cp.tx_id)
                            && !received_tx_ids.contains(&cp.tx_id)
                            && acc.insert(cp.tx_id.clone())
                        {
                            if received_tx_ids.len() == MAX_SENT_TX_IDS {
                                received_tx_ids.pop_front();
                            }
                            received_tx_ids.push_back(cp.tx_id.clone());
                        }
                    }
                    acc
                };
                if accepted.is_empty() {
                    return;
                }
                let failed = DropGuard::new(&accepted, |ids| {
                    shared
                        .borrow_mut()
                        .received_tx_ids
                        .retain(|id| !ids.contains(id));
                });
                sc.batch(|| {
                    let prev_applying = applying_remote.replace(true);
                    let _guard = DropGuard::new(prev_applying, |p| applying_remote.set(p));

                    for patch in patches {
                        if !accepted.contains(&patch.tx_id) {
                            continue;
                        }
                        if let Some(f) = &filter
                            && !f(&patch.key)
                        {
                            continue;
                        }
                        apply_remote_state_patch(
                            sc,
                            &reg,
                            &explicit_by_key,
                            on_delete.as_ref(),
                            patch,
                        );
                    }
                    for cp in col_patches {
                        if !accepted.contains(&cp.tx_id) {
                            continue;
                        }
                        if let Some(f) = &filter
                            && !f(&cp.collection)
                        {
                            continue;
                        }
                        if let Some(target) = collections.get(&cp.collection)
                            && let Err(err) = target.apply_patch(cp)
                        {
                            report_error(
                                sc,
                                &format!(
                                    "zwire-protocol: collection patch error for '{}': {err}",
                                    cp.collection
                                ),
                                ErrorSource::Effect,
                            );
                        }
                    }
                });
                DropGuard::dismiss(failed);
            },
        )
    };

    let cleanup = {
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let shared = Rc::clone(&shared);
        let adapter = Rc::clone(&adapter);
        let replay_log = replay_log.clone();
        let filter = filter.clone();
        let collections = Rc::clone(&collections);
        let local_caps = local_capabilities.clone();
        let peer_id = peer_id.clone();
        let session_id = session_id.clone();
        let apply_patches_batch = Rc::clone(&apply_patches_batch);

        let drain_gap = {
            let shared = Rc::clone(&shared);
            let apply_patches_batch = Rc::clone(&apply_patches_batch);
            move |sc: &Scope| {
                loop {
                    let next = {
                        let mut st = shared.borrow_mut();
                        let next_seq = st.last_applied_seq.saturating_add(1);
                        st.gap_buffer.remove(&next_seq)
                    };
                    let Some(buffered) = next else { break };
                    if let WireFrame::Patch {
                        seq,
                        patches,
                        collections: col_patches,
                        ..
                    } = buffered
                    {
                        apply_patches_batch(sc, &patches, &col_patches);
                        if let Some(s) = seq {
                            let mut st = shared.borrow_mut();
                            if s > st.last_applied_seq {
                                st.last_applied_seq = s;
                            }
                        }
                    }
                }
                let mut st = shared.borrow_mut();
                if st.gap_buffer.is_empty() && st.state == WireSessionState::Resuming {
                    st.state = WireSessionState::Ready;
                    st.resume_requested_for = None;
                }
            }
        };

        let send_snapshot_inner = {
            let adapter = Rc::clone(&adapter);
            let replay_log = replay_log.clone();
            let shared = Rc::clone(&shared);
            let filter = filter.clone();
            let collections = Rc::clone(&collections);
            move |sc: &Scope| {
                let seq = replay_log.as_ref().map_or_else(
                    || shared.borrow().last_applied_seq,
                    |log| log.borrow().head_seq(),
                );
                let mut state = dehydrate(sc);
                if let Some(f) = &filter {
                    state.retain(|k, _| f(k));
                }
                let mut cols = BTreeMap::new();
                for (name, target) in collections.iter() {
                    if let Some(f) = &filter
                        && !f(name)
                    {
                        continue;
                    }
                    cols.insert(name.clone(), target.snapshot_wire());
                }
                adapter.send(&WireFrame::Snapshot {
                    seq,
                    state,
                    collections: cols,
                });
            }
        };

        let adapter_for_cb = Rc::clone(&adapter);
        adapter.subscribe(Box::new(move |frame: &WireFrame| {
            let adapter = &adapter_for_cb;
            if disposed.get() {
                return;
            }
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            match frame {
                WireFrame::Hello {
                    capabilities,
                    after_seq,
                    ..
                } => {
                    let negotiated = negotiate_capabilities(&local_caps, capabilities);
                    let head_seq = replay_log.as_ref().map_or_else(
                        || shared.borrow().last_applied_seq,
                        |log| log.borrow().head_seq(),
                    );
                    let mut resumed = None;
                    let mut replay_frames = Vec::new();
                    let mut need_snapshot = false;
                    if let Some(after) = after_seq
                        && let Some(log) = &replay_log
                    {
                        match log.borrow().since(*after) {
                            ReplayResult::Patches(frames) => {
                                resumed = Some(true);
                                replay_frames = frames;
                            }
                            ReplayResult::Expired { .. } => {
                                resumed = Some(false);
                                need_snapshot = true;
                            }
                        }
                    }
                    {
                        let mut st = shared.borrow_mut();
                        st.negotiated.clone_from(&negotiated);
                        st.state = WireSessionState::Ready;
                    }
                    adapter.send(&WireFrame::Welcome {
                        peer_id: peer_id.clone(),
                        capabilities: negotiated,
                        seq: head_seq,
                        session_id: session_id.clone(),
                        heartbeat_ms,
                        resumed,
                    });
                    for pf in replay_frames {
                        adapter.send(&pf);
                    }
                    if need_snapshot {
                        send_snapshot_inner(&sc);
                    }
                }
                WireFrame::Welcome {
                    capabilities,
                    seq,
                    resumed,
                    ..
                } => {
                    let negotiated = negotiate_capabilities(&local_caps, capabilities);
                    let mut st = shared.borrow_mut();
                    st.negotiated = negotiated;
                    if *resumed != Some(true) && st.last_applied_seq == 0 && *seq > 0 {
                        st.last_applied_seq = *seq;
                    }
                    st.state = WireSessionState::Ready;
                }
                WireFrame::Patch {
                    seq,
                    patches,
                    collections: col_patches,
                    ..
                } => {
                    let Some(seq_num) = *seq else {
                        apply_patches_batch(&sc, patches, col_patches);
                        return;
                    };
                    let (last, should_request_resume) = {
                        let mut st = shared.borrow_mut();
                        let last = st.last_applied_seq;
                        if seq_num <= last {
                            return;
                        }
                        if seq_num == last.saturating_add(1) {
                            (last, None)
                        } else {
                            if st.gap_buffer.len() < max_gap_buffer {
                                st.gap_buffer.insert(seq_num, frame.clone());
                            }
                            st.state = WireSessionState::Resuming;
                            let req = if st.resume_requested_for == Some(last) {
                                None
                            } else {
                                st.resume_requested_for = Some(last);
                                Some(last)
                            };
                            (last, Some(req))
                        }
                    };
                    if let Some(maybe_req) = should_request_resume {
                        if let Some(cb) = &on_gap {
                            cb(last.saturating_add(1), seq_num);
                        }
                        if let Some(after_seq) = maybe_req {
                            adapter.send(&WireFrame::Resume {
                                after_seq,
                                session_id: session_id.clone(),
                            });
                        }
                        return;
                    }
                    apply_patches_batch(&sc, patches, col_patches);
                    {
                        let mut st = shared.borrow_mut();
                        if seq_num > st.last_applied_seq {
                            st.last_applied_seq = seq_num;
                        }
                    }
                    drain_gap(&sc);
                }
                WireFrame::Snapshot {
                    seq,
                    state,
                    collections: snap_cols,
                } => {
                    {
                        let prev = applying_remote.replace(true);
                        let _guard = DropGuard::new(prev, |p| applying_remote.set(p));
                        hydrate(&sc, state.clone());
                        if !snap_cols.is_empty() {
                            sc.batch(|| {
                                for (name, rows) in snap_cols {
                                    if let Some(f) = &filter
                                        && !f(name)
                                    {
                                        continue;
                                    }
                                    if let Some(target) = collections.get(name)
                                        && let Err(err) = target.replace_snapshot(rows)
                                    {
                                        report_error(
                                            &sc,
                                            &format!(
                                                "zwire-protocol: snapshot collection decode error for '{name}': {err}"
                                            ),
                                            ErrorSource::Effect,
                                        );
                                    }
                                }
                            });
                        }
                    }
                    {
                        let mut st = shared.borrow_mut();
                        st.last_applied_seq = *seq;
                        st.gap_buffer.retain(|&s, _| s > *seq);
                        st.resume_requested_for = None;
                        st.state = WireSessionState::Ready;
                    }
                    drain_gap(&sc);
                }
                WireFrame::Resume { after_seq, .. } => {
                    if let Some(log) = &replay_log {
                        let result = log.borrow().since(*after_seq);
                        match result {
                            ReplayResult::Patches(frames) => {
                                for pf in frames {
                                    adapter.send(&pf);
                                }
                            }
                            ReplayResult::Expired { .. } => {
                                send_snapshot_inner(&sc);
                            }
                        }
                    } else {
                        send_snapshot_inner(&sc);
                    }
                }
                WireFrame::Ack {
                    tx_id,
                    seq,
                    patches,
                    collections: col_patches,
                } => {
                    let (settlement, gap_info) = {
                        let mut st = shared.borrow_mut();
                        let mut gap: Option<(u64, u64, Option<u64>)> = None;
                        if let Some(s) = *seq {
                            let last = st.last_applied_seq;
                            if s == last.saturating_add(1) {
                                st.last_applied_seq = s;
                            } else if s > last.saturating_add(1) {
                                st.state = WireSessionState::Resuming;
                                let req = if st.resume_requested_for == Some(last) {
                                    None
                                } else {
                                    st.resume_requested_for = Some(last);
                                    Some(last)
                                };
                                gap = Some((last.saturating_add(1), s, req));
                            }
                        }
                        (st.pending_settlements.remove(tx_id), gap)
                    };
                    let ps = patches.as_deref().unwrap_or(&[]);
                    let cs = col_patches.as_deref().unwrap_or(&[]);
                    if let Some(mut s) = settlement {
                        if !ps.is_empty() || !cs.is_empty() {
                            s.settle_with(&mut || apply_patches_batch(&sc, ps, cs));
                        } else {
                            s.settle_with(&mut || {});
                        }
                    } else if !ps.is_empty() || !cs.is_empty() {
                        apply_patches_batch(&sc, ps, cs);
                    }
                    if let Some((expected, received, maybe_req)) = gap_info {
                        if let Some(cb) = &on_gap {
                            cb(expected, received);
                        }
                        if let Some(after_seq) = maybe_req {
                            adapter.send(&WireFrame::Resume {
                                after_seq,
                                session_id: session_id.clone(),
                            });
                        }
                    } else {
                        drain_gap(&sc);
                    }
                }
                WireFrame::Nack {
                    tx_id,
                    seq,
                    patches,
                    collections: col_patches,
                    ..
                } => {
                    let (settlement, gap_info) = {
                        let mut st = shared.borrow_mut();
                        let mut gap: Option<(u64, u64, Option<u64>)> = None;
                        if let Some(s) = *seq {
                            let last = st.last_applied_seq;
                            if s == last.saturating_add(1) {
                                st.last_applied_seq = s;
                            } else if s > last.saturating_add(1) {
                                st.state = WireSessionState::Resuming;
                                let req = if st.resume_requested_for == Some(last) {
                                    None
                                } else {
                                    st.resume_requested_for = Some(last);
                                    Some(last)
                                };
                                gap = Some((last.saturating_add(1), s, req));
                            }
                        }
                        (st.pending_settlements.remove(tx_id), gap)
                    };
                    if let Some(mut s) = settlement {
                        s.revert();
                    }
                    let ps = patches.as_deref().unwrap_or(&[]);
                    let cs = col_patches.as_deref().unwrap_or(&[]);
                    if !ps.is_empty() || !cs.is_empty() {
                        apply_patches_batch(&sc, ps, cs);
                    }
                    if let Some((expected, received, maybe_req)) = gap_info {
                        if let Some(cb) = &on_gap {
                            cb(expected, received);
                        }
                        if let Some(after_seq) = maybe_req {
                            adapter.send(&WireFrame::Resume {
                                after_seq,
                                session_id: session_id.clone(),
                            });
                        }
                    } else {
                        drain_gap(&sc);
                    }
                }
                WireFrame::Ping { ts, .. } => {
                    let seq = {
                        let last = shared.borrow().last_applied_seq;
                        (last > 0).then_some(last)
                    };
                    adapter.send(&WireFrame::Pong { ts: *ts, seq });
                }
                WireFrame::Pong { ts, .. } => {
                    let mut st = shared.borrow_mut();
                    if let Some(pong_ts) = *ts {
                        st.last_pong_ms = Some(pong_ts);
                        if let Some(sent) = st.last_ping_sent_ms {
                            st.last_rtt_ms = Some(pong_ts.saturating_sub(sent));
                        }
                    } else if let Some(sent) = st.last_ping_sent_ms {
                        st.last_pong_ms = Some(sent);
                        st.last_rtt_ms = Some(0);
                    }
                }
                WireFrame::Error { code, message, .. } => {
                    if let Some(cb) = &on_protocol_error {
                        cb(frame);
                    } else {
                        report_error(
                            &sc,
                            &format!("zwire-protocol v5 error [{code}]: {message}"),
                            ErrorSource::Effect,
                        );
                    }
                }
            }
        }))
    };

    *remote_cleanup.borrow_mut() = Some(cleanup);
    if disposed.get()
        && let Some(c) = remote_cleanup.borrow_mut().take()
    {
        c();
    }

    let session = WireSession {
        scope: scope.clone(),
        peer_id,
        session_id,
        local_capabilities,
        filter,
        collections,
        adapter,
        shared,
        replay_log,
        mk_tx_id,
        pending,
        pending_collections,
        flush_token,
        flush_fn,
        disposed,
        inst_guard,
        col_cleanups,
        remote_cleanup,
    };

    if options.role == WireSessionRole::Client && options.auto_handshake {
        session.handshake(None);
    }

    session
}
