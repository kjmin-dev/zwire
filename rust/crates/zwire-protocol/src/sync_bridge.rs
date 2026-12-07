use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::format;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::mem::DropGuard;

use zwire_core::internal::{
    ScopeInstrumentation, alloc_token, delete_hydrated_key, find_atom_key, find_keyed_atom,
    is_hydrating, register_instrumentation, remove_flush_hook, report_error, schedule_flush_hook,
    write_atom_base_raw,
};
use zwire_core::{Atom, CleanupFn, ErrorSource, HookGuard, NodeId, Scope};

use crate::ssr::WireRegistry;
use crate::wire::{JsonError, WireCodec, WireError, WireValue};

pub(crate) const MAX_SENT_TX_IDS: usize = 64;

/// Select distinct new transaction IDs before applying any patch from a delivery.
pub(crate) fn accept_transactions(
    received: &mut VecDeque<String>,
    sent: &VecDeque<String>,
    patches: &[StatePatch],
) -> BTreeSet<String> {
    let fresh: Vec<_> = patches
        .iter()
        .map(|patch| &patch.tx_id)
        .filter(|id| !sent.contains(id) && !received.contains(id))
        .collect();
    let mut accepted = BTreeSet::new();
    for id in fresh {
        if accepted.insert(id.clone()) {
            if received.len() == MAX_SENT_TX_IDS {
                received.pop_front();
            }
            received.push_back(id.clone());
        }
    }
    accepted
}

/// Origin of a [`StatePatch`], wire-compatible with `@zwire/core/protocol`'s `'local' | 'remote'`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatchOrigin {
    /// Produced by a local write in this scope.
    Local,
    /// Received from a remote peer / server / host.
    Remote,
}

impl PatchOrigin {
    /// Wire string representation (`"local"` or `"remote"`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }
}

/// Wire patch emitted and consumed by [`SyncBridge`], identical in schema to
/// `@zwire/core/protocol`'s `StatePatch`.
#[derive(Debug, Clone, PartialEq)]
pub struct StatePatch {
    /// Registered state key.
    pub key: String,
    /// JSON-compatible value payload.
    pub value: WireValue,
    /// Patch origin (`local` or `remote`).
    pub origin: PatchOrigin,
    /// Coalesced transaction identifier shared across patches in one batch.
    pub tx_id: String,
}

impl StatePatch {
    /// Encodes this patch as a [`WireValue::Object`] matching `@zwire/core/protocol`.
    pub fn to_wire(&self) -> WireValue {
        let mut map = BTreeMap::new();
        map.insert("key".to_owned(), WireValue::String(self.key.clone()));
        map.insert("value".to_owned(), self.value.clone());
        map.insert(
            "origin".to_owned(),
            WireValue::String(self.origin.as_str().to_owned()),
        );
        map.insert("txId".to_owned(), WireValue::String(self.tx_id.clone()));
        WireValue::Object(map)
    }

    /// Decodes a [`WireValue::Object`] produced by `@zwire/core/protocol` into a [`StatePatch`].
    pub fn from_wire(val: &WireValue) -> Result<Self, WireError> {
        let obj = val
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        for k in obj.keys() {
            if !matches!(k.as_str(), "key" | "value" | "origin" | "txId") {
                return Err(WireError::TypeMismatch {
                    expected: "StatePatch fields (key, value, origin, txId)",
                });
            }
        }
        let key_val = obj.get("key").ok_or(WireError::MissingField("key"))?;
        let key = key_val
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(WireError::TypeMismatch {
                expected: "non-empty String for key",
            })?
            .to_owned();
        let value = obj
            .get("value")
            .ok_or(WireError::MissingField("value"))?
            .clone();
        let origin_val = obj.get("origin").ok_or(WireError::MissingField("origin"))?;
        let origin_str = origin_val.as_str().ok_or(WireError::TypeMismatch {
            expected: "'local' | 'remote'",
        })?;
        let origin = match origin_str {
            "local" => PatchOrigin::Local,
            "remote" => PatchOrigin::Remote,
            _ => {
                return Err(WireError::TypeMismatch {
                    expected: "'local' | 'remote'",
                });
            }
        };
        let tx_id_val = obj.get("txId").ok_or(WireError::MissingField("txId"))?;
        let tx_id = tx_id_val
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(WireError::TypeMismatch {
                expected: "non-empty String for txId",
            })?
            .to_owned();
        Ok(Self {
            key,
            value,
            origin,
            tx_id,
        })
    }

    /// Serializes a slice of patches to compact JSON (`StatePatch[]`).
    pub fn slice_to_json(patches: &[Self]) -> String {
        WireValue::Array(patches.iter().map(Self::to_wire).collect()).to_json()
    }

    /// Parses a JSON array (`StatePatch[]`) from `@zwire/core/protocol`.
    pub fn vec_from_json(json: &str) -> Result<Vec<Self>, JsonError> {
        let val = WireValue::from_json(json)?;
        let arr = val.as_array().ok_or_else(|| JsonError {
            offset: 0,
            message: "expected JSON array of StatePatch".to_owned(),
        })?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let patch = Self::from_wire(item).map_err(|e| JsonError {
                offset: 0,
                message: format!("{e}"),
            })?;
            out.push(patch);
        }
        Ok(out)
    }
}

/// Transport adapter connecting a [`SyncBridge`] to `WebSockets`, Tauri IPC, `BroadcastChannel`,
/// CRDTs, or databases.
pub trait SyncAdapter: 'static {
    /// Pushes a coalesced batch of local patches to the remote transport.
    fn push(&self, patches: &[StatePatch]);

    /// Subscribes to incoming remote patch batches, returning a teardown closure.
    fn subscribe(&self, on_remote: Box<dyn Fn(&[StatePatch])>) -> CleanupFn;
}

/// Configuration options for [`create_sync_bridge`].
#[derive(Default)]
pub struct SyncBridgeOptions {
    explicit_by_key: BTreeMap<String, NodeId>,
    explicit_by_id: BTreeMap<NodeId, String>,
    explicit_codecs: Vec<(NodeId, Box<dyn Fn(&WireRegistry)>)>,
    filter: Option<Rc<dyn Fn(&str) -> bool>>,
    create_tx_id: Option<Rc<dyn Fn() -> String>>,
}

impl core::fmt::Debug for SyncBridgeOptions {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SyncBridgeOptions")
            .field("explicit_keys", &self.explicit_by_key.len())
            .field("has_filter", &self.filter.is_some())
            .field("has_tx_id_fn", &self.create_tx_id.is_some())
            .finish_non_exhaustive()
    }
}

impl SyncBridgeOptions {
    /// Creates default sync bridge options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Explicitly binds `atom` to `key` (in addition to keyed [`crate::hydratable`] atoms).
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

    /// Filters which keys are synchronized in both local and remote directions.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + 'static) -> Self {
        self.filter = Some(Rc::new(f));
        self
    }

    /// Customizes transaction ID generation for outgoing local patch batches.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + 'static) -> Self {
        self.create_tx_id = Some(Rc::new(f));
        self
    }
}

/// Handle to an active [`SyncBridge`] (automatically disposes on `Drop`).
#[must_use = "dropping a SyncBridge immediately disposes it; keep the handle alive"]
pub struct SyncBridge {
    scope: Scope,
    flush_token: u64,
    pending: Rc<RefCell<BTreeMap<String, WireValue>>>,
    flush_fn: Rc<dyn Fn()>,
    disposed: Rc<Cell<bool>>,
    inst_guard: HookGuard,
    remote_cleanup: Rc<RefCell<Option<CleanupFn>>>,
}

impl core::fmt::Debug for SyncBridge {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SyncBridge")
            .field("disposed", &self.disposed.get())
            .field(
                "pending_count",
                &self.pending.try_borrow().map_or(0, |p| p.len()),
            )
            .finish_non_exhaustive()
    }
}

impl SyncBridge {
    /// Number of coalesced local key writes awaiting flush.
    #[inline]
    pub fn pending_count(&self) -> usize {
        self.pending.borrow().len()
    }

    /// Immediately flushes all pending local patches to the adapter.
    pub fn flush(&self) {
        if self.disposed.get() {
            return;
        }
        remove_flush_hook(&self.scope, self.flush_token);
        (self.flush_fn)();
    }

    /// Disposes this bridge, detaching both local write hooks and remote transport subscriptions.
    pub fn dispose(&mut self) {
        if self.disposed.get() {
            return;
        }
        self.disposed.set(true);
        self.pending.borrow_mut().clear();
        remove_flush_hook(&self.scope, self.flush_token);
        self.inst_guard.unregister();
        if let Some(cleanup) = self.remote_cleanup.borrow_mut().take() {
            cleanup();
        }
    }
}

impl Drop for SyncBridge {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Connects `scope` to a [`SyncAdapter`] for bidirectional batched state synchronization.
///
/// - Local writes coalesce per batch into one `adapter.push(&patches)` call with a shared `tx_id`.
/// - Remote patches apply atomically in a batch to committed base values (auto-rebasing active
///   optimistic layers) without triggering echo pushes.
/// - Remote patches for unregistered keys are buffered out-of-order until [`crate::hydratable`]
///   registers them.
pub fn create_sync_bridge<A: SyncAdapter>(
    scope: &Scope,
    adapter: A,
    options: SyncBridgeOptions,
) -> SyncBridge {
    let reg = WireRegistry::for_scope(scope);
    for (_id, register) in options.explicit_codecs {
        register(&reg);
    }

    let adapter = Rc::new(adapter);
    let filter = options.filter;
    let explicit_by_key = Rc::new(options.explicit_by_key);
    let explicit_by_id = Rc::new(options.explicit_by_id);

    let tx_seq = Rc::new(Cell::new(0u64));
    let mk_tx_id: Rc<dyn Fn() -> String> = if let Some(f) = options.create_tx_id {
        f
    } else {
        let seq = Rc::clone(&tx_seq);
        #[cfg(feature = "std")]
        let prefix = {
            use core::hash::BuildHasher;
            use std::hash::RandomState;
            format!("rs_{:016x}", RandomState::new().hash_one(()))
        };
        // Embedded callers supply create_tx_id with a stable peer namespace.
        #[cfg(not(feature = "std"))]
        let prefix = "tx";
        Rc::new(move || {
            seq.update(|n| n + 1);
            format!("{prefix}_{}", seq.get())
        })
    };

    let pending: Rc<RefCell<BTreeMap<String, WireValue>>> = Rc::new(RefCell::new(BTreeMap::new()));
    let sent_tx_ids: Rc<RefCell<VecDeque<String>>> = Rc::new(RefCell::new(VecDeque::new()));
    let applying_remote = Rc::new(Cell::new(false));
    let disposed = Rc::new(Cell::new(false));
    let flush_token = alloc_token(scope);

    let flush_fn: Rc<dyn Fn()> = {
        let disposed = Rc::clone(&disposed);
        let pending = Rc::clone(&pending);
        let sent_tx_ids = Rc::clone(&sent_tx_ids);
        let adapter = Rc::clone(&adapter);
        let mk_tx_id = Rc::clone(&mk_tx_id);
        Rc::new(move || {
            if disposed.get() || pending.borrow().is_empty() {
                return;
            }
            let entries = core::mem::take(&mut *pending.borrow_mut());
            let tx_id = mk_tx_id();
            {
                let mut recent = sent_tx_ids.borrow_mut();
                if recent.len() >= MAX_SENT_TX_IDS {
                    recent.pop_front();
                }
                recent.push_back(tx_id.clone());
            }
            let patches: Vec<StatePatch> = entries
                .into_iter()
                .map(|(key, value)| StatePatch {
                    key,
                    value,
                    origin: PatchOrigin::Local,
                    tx_id: tx_id.clone(),
                })
                .collect();
            adapter.push(&patches);
        })
    };

    let remote_cleanup: Rc<RefCell<Option<CleanupFn>>> = Rc::new(RefCell::new(None));
    let inst_guard = {
        struct DetachOnDrop {
            disposed: Rc<Cell<bool>>,
            pending: Rc<RefCell<BTreeMap<String, WireValue>>>,
            remote_cleanup: Rc<RefCell<Option<CleanupFn>>>,
        }
        impl Drop for DetachOnDrop {
            fn drop(&mut self) {
                self.disposed.set(true);
                self.pending.borrow_mut().clear();
                if let Some(cleanup) = self.remote_cleanup.borrow_mut().take() {
                    cleanup();
                }
            }
        }
        let detach_on_scope_dispose = DetachOnDrop {
            disposed: Rc::clone(&disposed),
            pending: Rc::clone(&pending),
            remote_cleanup: Rc::clone(&remote_cleanup),
        };
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let explicit_by_id = Rc::clone(&explicit_by_id);
        let filter = filter.clone();
        let reg = Rc::clone(&reg);
        let pending = Rc::clone(&pending);
        let flush_fn = Rc::clone(&flush_fn);

        register_instrumentation(
            scope,
            ScopeInstrumentation {
                on_write: Some(Rc::new(move |id, _prev_base, next_base, _prev_ver| {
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
                    let Some(wire_val) = reg.encode(id, next_base) else {
                        return;
                    };
                    pending.borrow_mut().insert(key, wire_val);
                    schedule_flush_hook(&sc, flush_token, Rc::clone(&flush_fn));
                })),
                ..ScopeInstrumentation::default()
            },
        )
    };

    let cleanup = {
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let explicit_by_key = Rc::clone(&explicit_by_key);
        let filter = filter.clone();
        let sent_tx_ids = Rc::clone(&sent_tx_ids);
        let reg = Rc::clone(&reg);

        let received = RefCell::new(VecDeque::new());
        let apply = move |sc: &Scope, patches: &[StatePatch]| {
            let accepted =
                accept_transactions(&mut received.borrow_mut(), &sent_tx_ids.borrow(), patches);
            if accepted.is_empty() {
                return;
            }
            let failed = DropGuard::new(&accepted, |ids| {
                received.borrow_mut().retain(|id| !ids.contains(id));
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
                    let target = explicit_by_key
                        .get(&patch.key)
                        .copied()
                        .or_else(|| find_keyed_atom(sc, &patch.key));
                    if let Some(id) = target {
                        reg.remove_pending(&patch.key);
                        delete_hydrated_key(sc, &patch.key);
                        match reg.decode(id, &patch.value) {
                            Ok(Some(typed_val)) => write_atom_base_raw(sc, id, typed_val),
                            Ok(None) => {}
                            Err(err) => {
                                report_error(
                                    sc,
                                    &format!(
                                        "zwire-protocol: remote patch decode error for key '{}': {err}",
                                        patch.key
                                    ),
                                    ErrorSource::Effect,
                                );
                            }
                        }
                    } else {
                        reg.put_pending(patch.key.clone(), patch.value.clone());
                    }
                }
            });
            DropGuard::dismiss(failed);
        };
        let receiving = Cell::new(false);
        let inbox = RefCell::new(VecDeque::new());
        adapter.subscribe(Box::new(move |patches: &[StatePatch]| {
            if disposed.get() || patches.is_empty() {
                return;
            }
            let Some(sc) = weak_sc.upgrade() else { return };
            if receiving.replace(true) {
                inbox.borrow_mut().push_back(patches.to_vec());
                return;
            }
            let _guard = DropGuard::new((), |()| receiving.set(false));
            if inbox.borrow().is_empty() {
                apply(&sc, patches);
            } else {
                // A previous user callback unwound with further deliveries queued.
                inbox.borrow_mut().push_back(patches.to_vec());
            }
            while !disposed.get() {
                let Some(batch) = inbox.borrow_mut().pop_front() else {
                    break;
                };
                apply(&sc, &batch);
            }
        }))
    };

    *remote_cleanup.borrow_mut() = Some(cleanup);
    if disposed.get()
        && let Some(c) = remote_cleanup.borrow_mut().take()
    {
        c();
    }

    SyncBridge {
        scope: scope.clone(),
        flush_token,
        pending,
        flush_fn,
        disposed,
        inst_guard,
        remote_cleanup,
    }
}
