//! Thread-safe Wire Protocol v5 session state machine on [`SyncScope`].
//!
//! Mirrors [`crate::WireSession`] for multi-threaded scopes: capability negotiation, bounded
//! [`ReplayLog`], monotonic LSN gap detection & `resume(afterSeq)`, `snapshot` recovery (state +
//! [`SyncCollectionBridgeTarget`] collections), `ack`/`nack` optimistic settlement callbacks,
//! sans-I/O heartbeat probing, `field_deltas`, and tombstones. Every internal mutex guard is
//! released before invoking user callbacks or mutating [`SyncScope`].

use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use core::hash::BuildHasher;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::collections::HashMap;
use std::hash::RandomState;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};

use zwire_core::{ErrorSource, SyncCleanupFn, SyncHookGuard, SyncScope};

use crate::collection::{
    CollectionPatch, CollectionWireDelta, SyncCollectionBridgeTarget, coalesce_collection_deltas,
};
use crate::frame::{WireCapability, WireErrorCode, WireFrame, negotiate_capabilities};
use crate::session::{HeartbeatStatus, ReplayLog, ReplayResult, WireSessionRole, WireSessionState};
use crate::sync_bridge::{
    MAX_SENT_TX_IDS, PatchOrigin, PendingLocalPatch, StatePatch, accept_transactions,
    diff_object_into_pending, materialize_pending_patches,
};
use crate::threaded::{
    apply_remote_sync_state_patches, sync_dehydrate, sync_delete_keyed, sync_encode_committed,
    sync_hydrate,
};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Thread-safe settlement hooks linking an in-flight `txId` to a `SyncOptimisticLayer`.
pub trait SyncOptimisticSettlement: Send + Sync + 'static {
    /// Called on `ack` to atomically settle the optimistic layer with authoritative server updates.
    fn settle_with(&mut self, apply_server: &mut dyn FnMut());
    /// Called on `nack` to revert the optimistic layer.
    fn revert(&mut self);
}

/// Closure-backed [`SyncOptimisticSettlement`] implementation.
pub struct SyncSettlementCallbacks {
    on_settle: Option<Box<dyn FnOnce(&mut dyn FnMut()) + Send + Sync>>,
    on_revert: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl fmt::Debug for SyncSettlementCallbacks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncSettlementCallbacks")
            .field("pending", &self.on_settle.is_some())
            .finish_non_exhaustive()
    }
}

impl SyncSettlementCallbacks {
    /// Creates a thread-safe settlement handler from `on_settle` and `on_revert` closures.
    pub fn new(
        on_settle: impl FnOnce(&mut dyn FnMut()) + Send + Sync + 'static,
        on_revert: impl FnOnce() + Send + Sync + 'static,
    ) -> Self {
        Self {
            on_settle: Some(Box::new(on_settle)),
            on_revert: Some(Box::new(on_revert)),
        }
    }
}

impl SyncOptimisticSettlement for SyncSettlementCallbacks {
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

/// Thread-safe transport adapter exchanging v5 [`WireFrame`] messages on arbitrary threads.
pub trait SyncWireFrameAdapter: Send + Sync + 'static {
    /// Sends a single v5 [`WireFrame`] to the remote peer.
    fn send(&self, frame: &WireFrame);
    /// Subscribes to inbound v5 [`WireFrame`] messages and returns a teardown closure.
    fn subscribe(&self, on_frame: Arc<dyn Fn(&WireFrame) + Send + Sync>) -> SyncCleanupFn;
}

/// Configuration options for [`create_sync_wire_session`].
pub struct SyncWireSessionOptions {
    role: WireSessionRole,
    peer_id: Option<String>,
    session_id: Option<String>,
    capabilities: Vec<WireCapability>,
    auto_handshake: bool,
    collections: BTreeMap<String, Arc<dyn SyncCollectionBridgeTarget>>,
    field_deltas: Option<bool>,
    on_delete: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    filter: Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>,
    create_tx_id: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    replay_log: Option<Arc<Mutex<ReplayLog>>>,
    initial_seq: u64,
    max_gap_buffer: usize,
    heartbeat_ms: Option<u64>,
    on_gap: Option<Arc<dyn Fn(u64, u64) + Send + Sync>>,
    on_protocol_error: Option<Arc<dyn Fn(&WireFrame) + Send + Sync>>,
}

impl Default for SyncWireSessionOptions {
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

impl fmt::Debug for SyncWireSessionOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncWireSessionOptions")
            .field("role", &self.role)
            .field("peer_id", &self.peer_id)
            .field("capabilities", &self.capabilities)
            .field("auto_handshake", &self.auto_handshake)
            .field("initial_seq", &self.initial_seq)
            .field("max_gap_buffer", &self.max_gap_buffer)
            .finish_non_exhaustive()
    }
}

impl SyncWireSessionOptions {
    /// Creates default thread-safe v5 session options.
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

    /// Binds a [`SyncCollectionBridgeTarget`] under `name` for v5 `CollectionPatch` & `snapshot` sync.
    pub fn bind_collection<C: SyncCollectionBridgeTarget>(
        mut self,
        name: impl Into<String>,
        collection: C,
    ) -> Self {
        self.collections.insert(name.into(), Arc::new(collection));
        self
    }

    /// Explicitly enables or disables `op: "fields"` delta emission (defaults to negotiated
    /// `WireCapability::Fields`).
    pub const fn field_deltas(mut self, enabled: bool) -> Self {
        self.field_deltas = Some(enabled);
        self
    }

    /// Registers a callback invoked when an inbound `op: "delete"` tombstone arrives.
    pub fn on_delete(mut self, f: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.on_delete = Some(Arc::new(f));
        self
    }

    /// Filters which keys/collections are synchronized in both directions.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(f));
        self
    }

    /// Customizes transaction ID generation.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + Send + Sync + 'static) -> Self {
        self.create_tx_id = Some(Arc::new(f));
        self
    }

    /// Attaches a bounded [`ReplayLog`] for serving `resume(afterSeq)` and assigning monotonic LSNs.
    pub fn replay_log(mut self, log: ReplayLog) -> Self {
        self.replay_log = Some(Arc::new(Mutex::new(log)));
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
    pub fn on_gap(mut self, f: impl Fn(u64, u64) + Send + Sync + 'static) -> Self {
        self.on_gap = Some(Arc::new(f));
        self
    }

    /// Callback invoked on inbound `WireFrame::Error` frames.
    pub fn on_protocol_error(mut self, f: impl Fn(&WireFrame) + Send + Sync + 'static) -> Self {
        self.on_protocol_error = Some(Arc::new(f));
        self
    }
}

struct SyncSessionShared {
    state: WireSessionState,
    negotiated: Vec<WireCapability>,
    last_applied_seq: u64,
    resume_requested_for: Option<u64>,
    gap_buffer: BTreeMap<u64, WireFrame>,
    pending_settlements: BTreeMap<String, Box<dyn SyncOptimisticSettlement>>,
    sent_tx_ids: VecDeque<String>,
    received_tx_ids: VecDeque<String>,
    last_ping_sent_ms: Option<u64>,
    last_pong_ms: Option<u64>,
    last_rtt_ms: Option<u64>,
}

#[derive(Default)]
struct SyncSessionPending {
    states: HashMap<ThreadId, BTreeMap<String, PendingLocalPatch>>,
    collections: HashMap<ThreadId, BTreeMap<String, Vec<CollectionWireDelta>>>,
}

/// Active thread-safe Wire Protocol v5 session handle (automatically disposes on `Drop`).
#[must_use = "dropping a SyncWireSession immediately disposes it; keep the handle alive"]
pub struct SyncWireSession {
    scope: SyncScope,
    peer_id: String,
    session_id: Option<String>,
    local_capabilities: Vec<WireCapability>,
    filter: Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>,
    collections: Arc<BTreeMap<String, Arc<dyn SyncCollectionBridgeTarget>>>,
    adapter: Arc<dyn SyncWireFrameAdapter>,
    shared: Arc<Mutex<SyncSessionShared>>,
    replay_log: Option<Arc<Mutex<ReplayLog>>>,
    mk_tx_id: Arc<dyn Fn() -> String + Send + Sync>,
    pending: Arc<Mutex<SyncSessionPending>>,
    token: u64,
    flush_fn: Arc<dyn Fn() + Send + Sync>,
    disposed: Arc<AtomicBool>,
    observer: SyncHookGuard,
    col_cleanups: Vec<SyncCleanupFn>,
    remote_cleanup: Option<SyncCleanupFn>,
}

impl fmt::Debug for SyncWireSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (state, seq) = self
            .shared
            .try_lock()
            .map_or((None, None), |s| (Some(s.state), Some(s.last_applied_seq)));
        f.debug_struct("SyncWireSession")
            .field("peer_id", &self.peer_id)
            .field("state", &state)
            .field("last_applied_seq", &seq)
            .field("disposed", &self.disposed.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl SyncWireSession {
    /// Current session lifecycle state.
    pub fn state(&self) -> WireSessionState {
        lock(&self.shared).state
    }

    /// Peer identifier for this session.
    pub fn peer_id(&self) -> &str {
        &self.peer_id
    }

    /// Capabilities negotiated during `hello`/`welcome`.
    pub fn negotiated_capabilities(&self) -> Vec<WireCapability> {
        lock(&self.shared).negotiated.clone()
    }

    /// Last contiguously applied sequence number (LSN).
    pub fn last_applied_seq(&self) -> u64 {
        lock(&self.shared).last_applied_seq
    }

    /// Most recent measured heartbeat round-trip time in milliseconds, if any.
    pub fn last_rtt_ms(&self) -> Option<u64> {
        lock(&self.shared).last_rtt_ms
    }

    /// Total number of coalesced local key writes and collection deltas awaiting flush across all threads.
    pub fn pending_count(&self) -> usize {
        let p = lock(&self.pending);
        let state_count: usize = p.states.values().map(BTreeMap::len).sum();
        let col_count: usize = p
            .collections
            .values()
            .flat_map(BTreeMap::values)
            .map(Vec::len)
            .sum();
        state_count + col_count
    }

    /// Initiates a v5 `hello` handshake, optionally requesting immediate resume from `after_seq`.
    pub fn handshake(&self, after_seq: Option<u64>) {
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        let seq_arg = {
            let mut st = lock(&self.shared);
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
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        let target = {
            let mut st = lock(&self.shared);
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
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        let seq = {
            let mut st = lock(&self.shared);
            st.last_ping_sent_ms = Some(now_ms);
            (st.last_applied_seq > 0).then_some(st.last_applied_seq)
        };
        let frame = WireFrame::Ping {
            ts: Some(now_ms),
            seq,
        };
        self.adapter.send(&frame);
    }

    /// Sans-I/O heartbeat evaluator.
    pub fn check_heartbeat(
        &self,
        now_ms: u64,
        interval_ms: u64,
        timeout_ms: u64,
    ) -> HeartbeatStatus {
        let st = lock(&self.shared);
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
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        let seq = self.replay_log.as_ref().map_or_else(
            || lock(&self.shared).last_applied_seq,
            |log| lock(log).head_seq(),
        );
        let mut state = sync_dehydrate(&self.scope);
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
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        if let Some(f) = &self.filter
            && !f(key)
        {
            return;
        }
        sync_delete_keyed(&self.scope, key);
        {
            let mut p = lock(&self.pending);
            p.states
                .entry(thread::current().id())
                .or_default()
                .insert(key.to_owned(), PendingLocalPatch::Delete);
        }
        self.scope
            .after_batch(self.token, Arc::clone(&self.flush_fn));
    }

    /// Binds a [`SyncOptimisticSettlement`] handler to `tx_id` so incoming `ack`/`nack` settles
    /// or reverts the corresponding optimistic layer.
    pub fn bind_settlement(
        &self,
        tx_id: impl Into<String>,
        handler: impl SyncOptimisticSettlement,
    ) {
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        lock(&self.shared)
            .pending_settlements
            .insert(tx_id.into(), Box::new(handler));
    }

    /// Sends an explicit optimistic `patch` frame with `requires_ack: true` and binds its
    /// settlement handler, returning the generated `tx_id`.
    pub fn send_optimistic(
        &self,
        mut patches: Vec<StatePatch>,
        handler: impl SyncOptimisticSettlement,
    ) -> String {
        let tx_id = (self.mk_tx_id)();
        for p in &mut patches {
            p.origin = PatchOrigin::Local;
            p.tx_id.clone_from(&tx_id);
        }
        if self.disposed.load(Ordering::Acquire) {
            return tx_id;
        }
        {
            let mut st = lock(&self.shared);
            if st.sent_tx_ids.len() >= MAX_SENT_TX_IDS {
                st.sent_tx_ids.pop_front();
            }
            st.sent_tx_ids.push_back(tx_id.clone());
            st.pending_settlements
                .insert(tx_id.clone(), Box::new(handler));
        }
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
        collections: Option<Vec<CollectionPatch>>,
    ) {
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        self.adapter.send(&WireFrame::Ack {
            tx_id: tx_id.into(),
            seq,
            patches,
            collections,
        });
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

    /// Sends an authoritative `nack` frame for `tx_id`, optionally carrying corrective collection
    /// patches alongside state patches.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the wire protocol Nack frame fields directly"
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
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        self.adapter.send(&WireFrame::Nack {
            tx_id: tx_id.into(),
            code,
            reason,
            seq,
            retryable,
            patches,
            collections,
        });
    }

    /// Sends a structured `error` frame.
    pub fn send_error(
        &self,
        code: WireErrorCode,
        message: impl Into<String>,
        recoverable: bool,
        tx_id: Option<String>,
        seq: Option<u64>,
    ) {
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        self.adapter.send(&WireFrame::Error {
            code,
            message: message.into(),
            recoverable,
            tx_id,
            seq,
            details: None,
        });
    }

    /// Immediately flushes all pending local state and collection deltas queued by the current thread.
    pub fn flush(&self) {
        if !self.disposed.load(Ordering::Acquire) {
            (self.flush_fn)();
        }
    }

    /// Disposes this session, detaching all scope hooks and transport subscriptions.
    pub fn dispose(&mut self) {
        if self.disposed.swap(true, Ordering::AcqRel) {
            return;
        }
        {
            let mut st = lock(&self.shared);
            st.state = WireSessionState::Closed;
            st.gap_buffer.clear();
            st.pending_settlements.clear();
        }
        {
            let mut p = lock(&self.pending);
            p.states.clear();
            p.collections.clear();
        }
        self.observer.unregister();
        for cleanup in self.col_cleanups.drain(..) {
            cleanup();
        }
        if let Some(cleanup) = self.remote_cleanup.take() {
            cleanup();
        }
    }
}

impl Drop for SyncWireSession {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Attaches a thread-safe Wire Protocol v5 [`SyncWireSession`] to `scope`.
#[expect(
    clippy::too_many_lines,
    reason = "v5 session wires handshake, replay, gap recovery, ACK/NACK, collections, and heartbeat in one cohesive factory"
)]
pub fn create_sync_wire_session<A: SyncWireFrameAdapter>(
    scope: &SyncScope,
    adapter: A,
    options: SyncWireSessionOptions,
) -> SyncWireSession {
    let adapter: Arc<dyn SyncWireFrameAdapter> = Arc::new(adapter);
    let peer_id = options.peer_id.unwrap_or_else(|| {
        let prefix = RandomState::new().hash_one(());
        format!("rs_sync_{prefix:016x}")
    });
    let session_id = options.session_id;
    let local_capabilities = options.capabilities;
    let role = options.role;
    let auto_handshake = options.auto_handshake;
    let filter = options.filter;
    let on_delete = options.on_delete;
    let on_gap = options.on_gap;
    let on_protocol_error = options.on_protocol_error;
    let heartbeat_ms = options.heartbeat_ms;
    let max_gap_buffer = options.max_gap_buffer;
    let field_deltas_override = options.field_deltas;
    let collections = Arc::new(options.collections);
    let replay_log = options.replay_log;

    let mk_tx_id: Arc<dyn Fn() -> String + Send + Sync> =
        options.create_tx_id.unwrap_or_else(|| {
            let p = peer_id.clone();
            let seq = AtomicU64::new(1);
            Arc::new(move || format!("{p}:{}", seq.fetch_add(1, Ordering::Relaxed)))
        });

    let shared = Arc::new(Mutex::new(SyncSessionShared {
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
    let pending = Arc::new(Mutex::new(SyncSessionPending::default()));
    let disposed = Arc::new(AtomicBool::new(false));
    let applying_remote = Arc::new(AtomicBool::new(false));
    let token = scope.extension_token();

    let flush_fn: Arc<dyn Fn() + Send + Sync> = {
        let disposed = Arc::clone(&disposed);
        let pending = Arc::clone(&pending);
        let shared = Arc::clone(&shared);
        let replay_log = replay_log.clone();
        let adapter = Arc::clone(&adapter);
        let mk_tx_id = Arc::clone(&mk_tx_id);
        Arc::new(move || {
            if disposed.load(Ordering::Acquire) {
                return;
            }
            let tid = thread::current().id();
            let (state_entries, col_entries) = {
                let mut p = lock(&pending);
                (
                    p.states.remove(&tid).unwrap_or_default(),
                    p.collections.remove(&tid).unwrap_or_default(),
                )
            };
            if state_entries.is_empty() && col_entries.is_empty() {
                return;
            }
            let tx_id = mk_tx_id();
            let patches = materialize_pending_patches(state_entries, &tx_id);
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
                let mut st = lock(&shared);
                if st.sent_tx_ids.len() >= MAX_SENT_TX_IDS {
                    st.sent_tx_ids.pop_front();
                }
                st.sent_tx_ids.push_back(tx_id.clone());
            }
            let frame = replay_log.as_ref().map_or_else(
                || WireFrame::Patch {
                    tx_id: tx_id.clone(),
                    seq: None,
                    patches: patches.clone(),
                    collections: col_patches.clone(),
                    requires_ack: None,
                },
                |log| {
                    lock(log).append_with_collections(
                        tx_id.clone(),
                        patches.clone(),
                        col_patches.clone(),
                    )
                },
            );
            adapter.send(&frame);
        })
    };

    let observer = {
        let weak_sc = scope.downgrade();
        let disposed = Arc::clone(&disposed);
        let applying_remote = Arc::clone(&applying_remote);
        let shared = Arc::clone(&shared);
        let filter = filter.clone();
        let pending = Arc::clone(&pending);
        let flush_fn = Arc::clone(&flush_fn);
        scope.observe_commits(move |event| {
            if event.remote
                || disposed.load(Ordering::Acquire)
                || applying_remote.load(Ordering::Acquire)
            {
                return;
            }
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let Some(key) = sc.atom_key(event.target) else {
                return;
            };
            if let Some(f) = &filter
                && !f(&key)
            {
                return;
            }
            let Some(next_wire) = sync_encode_committed(&sc, event.target, &event.next) else {
                return;
            };
            let use_fields = field_deltas_override
                .unwrap_or_else(|| lock(&shared).negotiated.contains(&WireCapability::Fields));
            let queued = {
                let mut p = lock(&pending);
                let map = p.states.entry(thread::current().id()).or_default();
                if use_fields
                    && let Some(prev_wire) =
                        sync_encode_committed(&sc, event.target, &event.previous)
                {
                    diff_object_into_pending(map, key, &prev_wire, &next_wire)
                } else {
                    map.insert(key, PendingLocalPatch::Set(next_wire));
                    true
                }
            };
            if queued {
                sc.after_batch(token, Arc::clone(&flush_fn));
            }
        })
    };

    let mut col_cleanups = Vec::with_capacity(collections.len());
    for (name, target) in collections.iter() {
        let weak_sc = scope.downgrade();
        let disposed = Arc::clone(&disposed);
        let applying_remote = Arc::clone(&applying_remote);
        let filter = filter.clone();
        let pending = Arc::clone(&pending);
        let flush_fn = Arc::clone(&flush_fn);
        let col_name = name.clone();
        let cleanup =
            target.subscribe_changes(Arc::new(move |deltas: &[CollectionWireDelta]| {
                if disposed.load(Ordering::Acquire)
                    || applying_remote.load(Ordering::Acquire)
                    || deltas.is_empty()
                {
                    return;
                }
                let Some(sc) = weak_sc.upgrade() else {
                    return;
                };
                if let Some(f) = &filter
                    && !f(&col_name)
                {
                    return;
                }
                {
                    let mut p = lock(&pending);
                    p.collections
                        .entry(thread::current().id())
                        .or_default()
                        .entry(col_name.clone())
                        .or_default()
                        .extend_from_slice(deltas);
                }
                sc.after_batch(token, Arc::clone(&flush_fn));
            }));
        col_cleanups.push(cleanup);
    }

    let send_snapshot_inner: Arc<dyn Fn(&SyncScope) + Send + Sync> = {
        let shared = Arc::clone(&shared);
        let replay_log = replay_log.clone();
        let filter = filter.clone();
        let collections = Arc::clone(&collections);
        let adapter = Arc::clone(&adapter);
        Arc::new(move |sc: &SyncScope| {
            let seq = replay_log.as_ref().map_or_else(
                || lock(&shared).last_applied_seq,
                |log| lock(log).head_seq(),
            );
            let mut state = sync_dehydrate(sc);
            if let Some(f) = &filter {
                state.retain(|k, _| f(k));
            }
            let mut col_snap = BTreeMap::new();
            for (name, target) in collections.iter() {
                if let Some(f) = &filter
                    && !f(name)
                {
                    continue;
                }
                col_snap.insert(name.clone(), target.snapshot_wire());
            }
            adapter.send(&WireFrame::Snapshot {
                seq,
                state,
                collections: col_snap,
            });
        })
    };

    let apply_payloads: Arc<dyn Fn(&SyncScope, &[StatePatch], &[CollectionPatch]) + Send + Sync> = {
        let shared = Arc::clone(&shared);
        let applying_remote = Arc::clone(&applying_remote);
        let filter = filter.clone();
        let on_delete = on_delete.clone();
        let collections = Arc::clone(&collections);
        Arc::new(
            move |sc: &SyncScope, patches: &[StatePatch], col_patches: &[CollectionPatch]| {
                let accepted_state = if patches.is_empty() {
                    BTreeSet::new()
                } else {
                    let mut st = lock(&shared);
                    let SyncSessionShared {
                        sent_tx_ids,
                        received_tx_ids,
                        ..
                    } = &mut *st;
                    accept_transactions(received_tx_ids, sent_tx_ids, patches)
                };
                let accepted_cols: BTreeSet<String> = if col_patches.is_empty() {
                    BTreeSet::new()
                } else {
                    let mut st = lock(&shared);
                    let mut acc = BTreeSet::new();
                    for cp in col_patches {
                        if !st.sent_tx_ids.contains(&cp.tx_id)
                            && !st.received_tx_ids.contains(&cp.tx_id)
                            && acc.insert(cp.tx_id.clone())
                        {
                            if st.received_tx_ids.len() >= MAX_SENT_TX_IDS {
                                st.received_tx_ids.pop_front();
                            }
                            st.received_tx_ids.push_back(cp.tx_id.clone());
                        }
                    }
                    acc
                };
                if accepted_state.is_empty() && accepted_cols.is_empty() {
                    return;
                }
                let state_batch: Vec<StatePatch> = patches
                    .iter()
                    .filter(|p| {
                        accepted_state.contains(&p.tx_id)
                            && filter.as_ref().is_none_or(|f| f(&p.key))
                    })
                    .cloned()
                    .collect();
                let prev = applying_remote.swap(true, Ordering::AcqRel);
                let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                    sc.batch(|| {
                        if !state_batch.is_empty() {
                            apply_remote_sync_state_patches(sc, &state_batch, on_delete.as_ref());
                        }
                        for cp in col_patches {
                            if !accepted_cols.contains(&cp.tx_id) {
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
                                sc.report_extension_error(
                                    &format!(
                                        "zwire-protocol: sync collection patch error for '{}': {err}",
                                        cp.collection
                                    ),
                                    ErrorSource::Effect,
                                );
                            }
                        }
                    });
                }));
                applying_remote.store(prev, Ordering::Release);
                if let Err(payload) = res {
                    std::panic::resume_unwind(payload);
                }
            },
        )
    };

    let drain_gap_buffer: Arc<dyn Fn(&SyncScope) + Send + Sync> = {
        let shared = Arc::clone(&shared);
        let apply_payloads = Arc::clone(&apply_payloads);
        Arc::new(move |sc: &SyncScope| {
            loop {
                let next_frame = {
                    let mut st = lock(&shared);
                    let next_seq = st.last_applied_seq.saturating_add(1);
                    st.gap_buffer.remove(&next_seq)
                };
                let Some(WireFrame::Patch {
                    seq,
                    patches,
                    collections,
                    ..
                }) = next_frame
                else {
                    break;
                };
                apply_payloads(sc, &patches, &collections);
                if let Some(s) = seq {
                    let mut st = lock(&shared);
                    st.last_applied_seq = s;
                    st.resume_requested_for = None;
                    if st.gap_buffer.is_empty() && st.state == WireSessionState::Resuming {
                        st.state = WireSessionState::Ready;
                    }
                }
            }
        })
    };

    let remote_cleanup = {
        let weak_sc = scope.downgrade();
        let disposed = Arc::clone(&disposed);
        let shared = Arc::clone(&shared);
        let sub_adapter = Arc::clone(&adapter);
        let adapter = Arc::clone(&adapter);
        let replay_log = replay_log.clone();
        let local_caps = local_capabilities.clone();
        let local_peer = peer_id.clone();
        let local_session_id = session_id.clone();
        let filter = filter.clone();
        let collections = Arc::clone(&collections);
        let applying_remote = Arc::clone(&applying_remote);
        let send_snapshot_inner = Arc::clone(&send_snapshot_inner);
        let apply_payloads = Arc::clone(&apply_payloads);
        let drain_gap_buffer = Arc::clone(&drain_gap_buffer);

        sub_adapter.subscribe(Arc::new(move |frame: &WireFrame| {
            if disposed.load(Ordering::Acquire) {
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
                        || lock(&shared).last_applied_seq,
                        |log| lock(log).head_seq(),
                    );
                    let mut resumed = None;
                    let mut replay_frames = Vec::new();
                    let mut need_snapshot = false;
                    if let (Some(req_seq), Some(log)) = (after_seq, &replay_log) {
                        let replay_res = lock(log).since(*req_seq);
                        match replay_res {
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
                        let mut st = lock(&shared);
                        st.negotiated.clone_from(&negotiated);
                        st.state = WireSessionState::Ready;
                    }
                    adapter.send(&WireFrame::Welcome {
                        peer_id: local_peer.clone(),
                        capabilities: negotiated,
                        seq: head_seq,
                        session_id: local_session_id.clone(),
                        heartbeat_ms,
                        resumed,
                    });
                    for rf in &replay_frames {
                        adapter.send(rf);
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
                    let mut st = lock(&shared);
                    st.negotiated = negotiated;
                    if *resumed != Some(true) && st.last_applied_seq == 0 && *seq > 0 {
                        st.last_applied_seq = *seq;
                    }
                    st.state = WireSessionState::Ready;
                }

                WireFrame::Patch {
                    seq,
                    patches,
                    collections,
                    ..
                } => {
                    let Some(s) = *seq else {
                        apply_payloads(&sc, patches, collections);
                        return;
                    };
                    let (action, expected) = {
                        let mut st = lock(&shared);
                        if s <= st.last_applied_seq {
                            (0u8, st.last_applied_seq)
                        } else if s == st.last_applied_seq.saturating_add(1) {
                            (1u8, st.last_applied_seq)
                        } else {
                            let expected = st.last_applied_seq.saturating_add(1);
                            if st.gap_buffer.len() < max_gap_buffer {
                                st.gap_buffer.insert(s, frame.clone());
                            }
                            st.state = WireSessionState::Resuming;
                            let should_request = st.resume_requested_for != Some(st.last_applied_seq);
                            if should_request {
                                st.resume_requested_for = Some(st.last_applied_seq);
                            }
                            (if should_request { 2u8 } else { 3u8 }, expected)
                        }
                    };
                    match action {
                        0 => {}
                        1 => {
                            apply_payloads(&sc, patches, collections);
                            {
                                let mut st = lock(&shared);
                                st.last_applied_seq = s;
                                st.resume_requested_for = None;
                                if st.gap_buffer.is_empty() && st.state == WireSessionState::Resuming
                                {
                                    st.state = WireSessionState::Ready;
                                }
                            }
                            drain_gap_buffer(&sc);
                        }
                        2 => {
                            if let Some(cb) = &on_gap {
                                cb(expected, s);
                            }
                            let after = expected.saturating_sub(1);
                            adapter.send(&WireFrame::Resume {
                                after_seq: after,
                                session_id: local_session_id.clone(),
                            });
                        }
                        _ => {
                            if let Some(cb) = &on_gap {
                                cb(expected, s);
                            }
                        }
                    }
                }

                WireFrame::Snapshot {
                    seq,
                    state,
                    collections: snap_cols,
                } => {
                    let prev = applying_remote.swap(true, Ordering::AcqRel);
                    let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                        sc.batch(|| {
                            let mut filtered = state.clone();
                            if let Some(f) = &filter {
                                filtered.retain(|k, _| f(k));
                            }
                            sync_hydrate(&sc, filtered);
                            for (name, rows) in snap_cols {
                                if let Some(f) = &filter
                                    && !f(name)
                                {
                                    continue;
                                }
                                if let Some(target) = collections.get(name)
                                    && let Err(err) = target.replace_snapshot(rows)
                                {
                                    sc.report_extension_error(
                                        &format!(
                                            "zwire-protocol: sync snapshot error for '{name}': {err}"
                                        ),
                                        ErrorSource::Effect,
                                    );
                                }
                            }
                        });
                    }));
                    applying_remote.store(prev, Ordering::Release);
                    if let Err(payload) = res {
                        std::panic::resume_unwind(payload);
                    }
                    {
                        let mut st = lock(&shared);
                        st.last_applied_seq = *seq;
                        st.gap_buffer.retain(|k, _| *k > *seq);
                        st.resume_requested_for = None;
                        st.state = WireSessionState::Ready;
                    }
                    drain_gap_buffer(&sc);
                }

                WireFrame::Resume { after_seq, .. } => {
                    let replay = replay_log
                        .as_ref()
                        .map(|log| lock(log).since(*after_seq));
                    match replay {
                        Some(ReplayResult::Patches(frames)) => {
                            for rf in &frames {
                                adapter.send(rf);
                            }
                        }
                        _ => send_snapshot_inner(&sc),
                    }
                }

                WireFrame::Ack {
                    tx_id,
                    seq,
                    patches,
                    collections: ack_cols,
                } => {
                    let (settlement, gap_info) = {
                        let mut st = lock(&shared);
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
                    let p_slice = patches.as_deref().unwrap_or(&[]);
                    let c_slice = ack_cols.as_deref().unwrap_or(&[]);
                    if let Some(mut handler) = settlement {
                        sc.batch(|| {
                            let mut apply_fn = || {
                                if !p_slice.is_empty() || !c_slice.is_empty() {
                                    apply_payloads(&sc, p_slice, c_slice);
                                }
                            };
                            handler.settle_with(&mut apply_fn);
                        });
                    } else if !p_slice.is_empty() || !c_slice.is_empty() {
                        apply_payloads(&sc, p_slice, c_slice);
                    }
                    if let Some((expected, received, maybe_req)) = gap_info {
                        if let Some(cb) = &on_gap {
                            cb(expected, received);
                        }
                        if let Some(after_seq) = maybe_req {
                            adapter.send(&WireFrame::Resume {
                                after_seq,
                                session_id: local_session_id.clone(),
                            });
                        }
                    } else {
                        drain_gap_buffer(&sc);
                    }
                }

                WireFrame::Nack {
                    tx_id,
                    seq,
                    patches,
                    collections: nack_cols,
                    ..
                } => {
                    let (settlement, gap_info) = {
                        let mut st = lock(&shared);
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
                    if let Some(mut handler) = settlement {
                        handler.revert();
                    }
                    let p_slice = patches.as_deref().unwrap_or(&[]);
                    let c_slice = nack_cols.as_deref().unwrap_or(&[]);
                    if !p_slice.is_empty() || !c_slice.is_empty() {
                        apply_payloads(&sc, p_slice, c_slice);
                    }
                    if let Some((expected, received, maybe_req)) = gap_info {
                        if let Some(cb) = &on_gap {
                            cb(expected, received);
                        }
                        if let Some(after_seq) = maybe_req {
                            adapter.send(&WireFrame::Resume {
                                after_seq,
                                session_id: local_session_id.clone(),
                            });
                        }
                    } else {
                        drain_gap_buffer(&sc);
                    }
                }

                WireFrame::Ping { ts, .. } => {
                    let seq = {
                        let st = lock(&shared);
                        (st.last_applied_seq > 0).then_some(st.last_applied_seq)
                    };
                    adapter.send(&WireFrame::Pong { ts: *ts, seq });
                }

                WireFrame::Pong { ts, .. } => {
                    let mut st = lock(&shared);
                    if let Some(pong_ts) = *ts {
                        st.last_pong_ms = Some(pong_ts);
                        if let Some(sent_ts) = st.last_ping_sent_ms {
                            st.last_rtt_ms = Some(pong_ts.saturating_sub(sent_ts));
                        }
                    }
                }

                WireFrame::Error { code, message, .. } => {
                    if let Some(cb) = &on_protocol_error {
                        cb(frame);
                    } else {
                        sc.report_extension_error(
                            &format!("zwire-protocol: sync wire error [{code}]: {message}"),
                            ErrorSource::Effect,
                        );
                    }
                }
            }
        }))
    };

    let session = SyncWireSession {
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
        token,
        flush_fn,
        disposed,
        observer,
        col_cleanups,
        remote_cleanup: Some(remote_cleanup),
    };

    if role == WireSessionRole::Client && auto_handshake {
        session.handshake(None);
    }
    session
}
