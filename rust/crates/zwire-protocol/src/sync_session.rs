//! Thread-safe Wire Protocol v5 session state machine on [`SyncScope`].
//!
//! Mirrors [`crate::WireSession`] for multi-threaded scopes: capability negotiation, bounded
//! [`ReplayLog`], monotonic LSN gap detection & `resume(afterSeq)`, `snapshot` recovery (state +
//! [`SyncCollectionBridgeTarget`] collections), `ack`/`nack` optimistic settlement callbacks,
//! sans-I/O heartbeat probing, `field_deltas`, and tombstones. Every internal mutex guard is
//! released before invoking user callbacks or mutating [`SyncScope`].

use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use core::hash::BuildHasher;
use core::mem::DropGuard;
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
use crate::session::{HeartbeatStatus, ReplayLog, WireSessionRole, WireSessionState};
use crate::session_state::{
    Delivery, HeldPanic, Position, SessionState, Unsent, is_foreign_log, log_name, replay_after,
    unsent,
};
use crate::sync_bridge::{
    PatchOp, PatchOrigin, PendingLocalPatch, StatePatch, diff_object_into_pending,
    materialize_pending_patches,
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
    /// Called on `ack` to settle the optimistic layer. `apply_server` commits the confirmed values
    /// and any authoritative server updates; call it even if the `ack` carried none.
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

    /// On a server, names the log that sequence numbers count in, sent as `log:<id>`. It must
    /// change whenever the [`ReplayLog`] does not continue the previous one, so that returning
    /// clients get a snapshot instead of a replay. On a client, it is a label sent to servers that
    /// do not name their log.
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

type SyncSessionShared = SessionState<dyn SyncOptimisticSettlement>;

#[derive(Default)]
struct SyncSessionPending {
    states: HashMap<ThreadId, BTreeMap<String, PendingLocalPatch>>,
    collections: HashMap<ThreadId, BTreeMap<String, Vec<CollectionWireDelta>>>,
}

impl SyncSessionPending {
    /// Values written locally, on any thread, whose patches are not sent yet.
    fn unsent(&self) -> BTreeMap<String, Unsent> {
        unsent(self.states.values().flatten())
    }
}

/// Active thread-safe Wire Protocol v5 session handle (automatically disposes on `Drop`).
#[must_use = "dropping a SyncWireSession immediately disposes it; keep the handle alive"]
pub struct SyncWireSession {
    scope: SyncScope,
    peer_id: String,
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
        let (after_seq, session_id) = lock(&self.shared).begin_handshake(after_seq);
        let mut caps = self.local_capabilities.clone();
        caps.sort();
        caps.dedup();
        let frame = WireFrame::Hello {
            peer_id: self.peer_id.clone(),
            capabilities: caps,
            after_seq,
            session_id,
        };
        self.adapter.send(&frame);
    }

    /// Sends an explicit `resume` request for all frames with `seq > after_seq`.
    pub fn resume(&self, after_seq: Option<u64>) {
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        let frame = lock(&self.shared).begin_resume(after_seq);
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
    ///
    /// The session does not know what was sent under `tx_id`, so only [`Self::send_optimistic`]
    /// lets an `ack` without patches commit the confirmed values.
    pub fn bind_settlement(
        &self,
        tx_id: impl Into<String>,
        handler: impl SyncOptimisticSettlement,
    ) {
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        let replaced = lock(&self.shared).track(tx_id.into(), Vec::new(), Box::new(handler));
        drop(replaced);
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
        let replaced = lock(&self.shared).track(tx_id.clone(), patches.clone(), Box::new(handler));
        drop(replaced);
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
        let closed = lock(&self.shared).close();
        drop(closed);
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
    let own_log = options.session_id.as_deref().map(log_name);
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

    let shared = Arc::new(Mutex::new(SyncSessionShared::new(
        options.initial_seq,
        options.session_id,
    )));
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
            lock(&shared).sent_local(&tx_id, &patches);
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

    // Writes one delivery and returns the deleted keys.
    let write = {
        let applying_remote = Arc::clone(&applying_remote);
        let filter = filter.clone();
        let collections = Arc::clone(&collections);
        move |sc: &SyncScope, delivery: &Delivery<'_, dyn SyncOptimisticSettlement>| {
            let prev = applying_remote.swap(true, Ordering::AcqRel);
            let _guard = DropGuard::new(prev, |p| applying_remote.store(p, Ordering::Release));
            let synced = |key: &str| filter.as_ref().is_none_or(|f| f(key));
            let state = || {
                delivery
                    .patches
                    .iter()
                    .map(|p| &**p)
                    .filter(|p| synced(&p.key))
            };
            apply_remote_sync_state_patches(sc, state(), None);
            for cp in delivery
                .collections
                .iter()
                .filter(|c| synced(&c.collection))
            {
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
            state()
                .filter(|p| p.op == PatchOp::Delete)
                .map(|p| p.key.clone())
                .collect::<Vec<_>>()
        }
    };

    // Writes one delivery as a batch, settling or reverting its layer. `commit` records it once it
    // is written and before observers run, and gets nothing if writing panicked.
    let transact =
        move |sc: &SyncScope,
              held: &mut HeldPanic,
              mut delivery: Delivery<'_, dyn SyncOptimisticSettlement>,
              confirms: bool,
              commit: &dyn Fn(Option<&Delivery<'_, dyn SyncOptimisticSettlement>>)| {
            let settlement = delivery.settlement.take();
            let mut callbacks = HeldPanic::default();
            let mut committed = false;
            held.guard(|| {
                sc.batch(|| {
                    let mut deleted = None;
                    match settlement {
                        Some(mut layer) if confirms => {
                            layer.settle_with(&mut || deleted = Some(write(sc, &delivery)));
                        }
                        Some(mut layer) => layer.revert(),
                        None => {}
                    }
                    let deleted = deleted.unwrap_or_else(|| write(sc, &delivery));
                    commit(Some(&delivery));
                    committed = true;
                    if let Some(cb) = &on_delete {
                        for key in &deleted {
                            callbacks.guard(|| cb(key));
                        }
                    }
                });
            });
            held.absorb(callbacks);
            if !committed {
                commit(None);
                core::mem::take(held).release();
            }
        };

    let apply_patch = {
        let shared = Arc::clone(&shared);
        let pending = Arc::clone(&pending);
        let transact = transact.clone();
        move |sc: &SyncScope, held: &mut HeldPanic, frame: &WireFrame| {
            let WireFrame::Patch {
                tx_id,
                seq,
                patches,
                collections,
                ..
            } = frame
            else {
                return;
            };
            let unsent = lock(&pending).unsent();
            let plan = lock(&shared).plan_patch(tx_id, *seq, patches, collections, &unsent);
            if plan.is_empty() && plan.settlement.is_none() {
                lock(&shared).commit_patch(tx_id, *seq, &plan);
                return;
            }
            transact(sc, held, plan, true, &|plan| {
                if let Some(plan) = plan {
                    lock(&shared).commit_patch(tx_id, *seq, plan);
                }
            });
        }
    };

    let drain_gap = {
        let shared = Arc::clone(&shared);
        let apply_patch = apply_patch.clone();
        move |sc: &SyncScope, held: &mut HeldPanic| {
            loop {
                let next = lock(&shared).next_buffered();
                let Some(frame) = next else { break };
                apply_patch(sc, held, &frame);
            }
        }
    };

    let recover_gap = {
        let shared = Arc::clone(&shared);
        let adapter = Arc::clone(&adapter);
        move |held: &mut HeldPanic, seq: u64| {
            let (gap, frame) = {
                let mut st = lock(&shared);
                let gap = st.open_gap();
                (gap, gap.resume.map(|after| st.resume_frame(after)))
            };
            if let Some(cb) = &on_gap {
                held.guard(|| cb(gap.expected, seq));
            }
            if let Some(frame) = frame {
                adapter.send(&frame);
            }
        }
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
        let filter = filter.clone();
        let collections = Arc::clone(&collections);
        let applying_remote = Arc::clone(&applying_remote);
        let pending = Arc::clone(&pending);
        let send_snapshot_inner = Arc::clone(&send_snapshot_inner);

        sub_adapter.subscribe(Arc::new(move |frame: &WireFrame| {
            if disposed.load(Ordering::Acquire) {
                return;
            }
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let mut held = HeldPanic::default();
            let send_welcome = |capabilities: Vec<WireCapability>, resumed: Option<bool>| {
                let seq = replay_log.as_ref().map_or_else(
                    || lock(&shared).last_applied_seq,
                    |log| lock(log).head_seq(),
                );
                adapter.send(&WireFrame::Welcome {
                    peer_id: local_peer.clone(),
                    capabilities,
                    seq,
                    session_id: own_log.clone(),
                    heartbeat_ms,
                    resumed,
                });
            };
            match frame {
                WireFrame::Hello {
                    capabilities,
                    after_seq,
                    session_id: theirs,
                    ..
                } => {
                    let negotiated = negotiate_capabilities(&local_caps, capabilities);
                    let foreign = is_foreign_log(theirs.as_ref(), own_log.as_ref());
                    let replay = after_seq.and_then(|after| {
                        if foreign {
                            return Some(None);
                        }
                        let log = lock(replay_log.as_ref()?);
                        Some(replay_after(&log, after))
                    });
                    {
                        let mut st = lock(&shared);
                        st.negotiated.clone_from(&negotiated);
                        st.state = WireSessionState::Ready;
                    }
                    send_welcome(negotiated, replay.as_ref().map(Option::is_some));
                    match replay {
                        Some(Some(frames)) => {
                            for frame in &frames {
                                adapter.send(frame);
                            }
                        }
                        Some(None) => send_snapshot_inner(&sc),
                        None => {}
                    }
                }

                WireFrame::Welcome {
                    capabilities,
                    seq,
                    session_id: theirs,
                    resumed,
                    ..
                } => {
                    let negotiated = negotiate_capabilities(&local_caps, capabilities);
                    let resume =
                        lock(&shared).on_welcome(negotiated, *seq, theirs.as_deref(), *resumed);
                    if let Some(frame) = resume {
                        adapter.send(&frame);
                    }
                }

                WireFrame::Patch { seq: None, .. } => apply_patch(&sc, &mut held, frame),

                WireFrame::Patch { seq: Some(seq), .. } => {
                    let position = lock(&shared).place(*seq);
                    match position {
                        Position::Duplicate => {}
                        Position::Next => {
                            apply_patch(&sc, &mut held, frame);
                            drain_gap(&sc, &mut held);
                        }
                        Position::Gap => {
                            lock(&shared).buffer(*seq, frame, max_gap_buffer);
                            recover_gap(&mut held, *seq);
                        }
                    }
                }

                WireFrame::Snapshot {
                    seq,
                    state,
                    collections: snap_cols,
                } => {
                    let mut committed = false;
                    held.guard(|| {
                        let prev = applying_remote.swap(true, Ordering::AcqRel);
                        let _guard =
                            DropGuard::new(prev, |p| applying_remote.store(p, Ordering::Release));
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
                            lock(&shared).commit_snapshot(*seq, state.keys());
                            committed = true;
                        });
                    });
                    if committed {
                        drain_gap(&sc, &mut held);
                    }
                }

                WireFrame::Resume {
                    after_seq,
                    session_id: theirs,
                } => {
                    let foreign = is_foreign_log(theirs.as_ref(), own_log.as_ref());
                    let replay = if foreign {
                        None
                    } else {
                        replay_log
                            .as_ref()
                            .and_then(|log| replay_after(&lock(log), *after_seq))
                    };
                    if let Some(frames) = replay {
                        for frame in &frames {
                            adapter.send(frame);
                        }
                    } else {
                        if foreign {
                            // A snapshot cannot name its log, so introduce the new one first.
                            let mut caps = lock(&shared).negotiated.clone();
                            if caps.is_empty() {
                                caps = negotiate_capabilities(&local_caps, &local_caps);
                            }
                            send_welcome(caps, Some(false));
                        }
                        send_snapshot_inner(&sc);
                    }
                }

                WireFrame::Ack {
                    tx_id,
                    seq,
                    patches,
                    collections,
                }
                | WireFrame::Nack {
                    tx_id,
                    seq,
                    patches,
                    collections,
                    ..
                } => {
                    let confirms = matches!(frame, WireFrame::Ack { .. });
                    let unsent = lock(&pending).unsent();
                    let (ahead, plan) = {
                        let mut st = lock(&shared);
                        let plan = st.plan_answer(
                            confirms,
                            tx_id,
                            *seq,
                            patches.as_deref().unwrap_or(&[]),
                            collections.as_deref().unwrap_or(&[]),
                            &unsent,
                        );
                        (st.is_ahead(*seq), plan)
                    };
                    transact(&sc, &mut held, plan, confirms, &|plan| {
                        let mut st = lock(&shared);
                        match plan {
                            Some(plan) => st.commit_answer(tx_id, *seq, plan),
                            None => st.abandon(tx_id),
                        }
                    });
                    match seq {
                        Some(seq) if ahead => recover_gap(&mut held, *seq),
                        _ => drain_gap(&sc, &mut held),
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

                WireFrame::Error {
                    code, message, seq, ..
                } => {
                    // No snapshot will come. Follow the live stream; refetching is up to the
                    // application.
                    if *code == WireErrorCode::ResumeExpired {
                        let follows = lock(&shared).on_resume_expired(*seq);
                        if follows {
                            drain_gap(&sc, &mut held);
                        }
                    }
                    if let Some(cb) = &on_protocol_error {
                        held.guard(|| cb(frame));
                    } else {
                        sc.report_extension_error(
                            &format!("zwire-protocol: sync wire error [{code}]: {message}"),
                            ErrorSource::Effect,
                        );
                    }
                }
            }
            held.release();
        }))
    };

    let session = SyncWireSession {
        scope: scope.clone(),
        peer_id,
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
