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
    AnyVal, ScopeInstrumentation, alloc_token, delete_hydrated_key, find_atom_key, find_keyed_atom,
    get_committed_val, is_hydrating, register_instrumentation, remove_flush_hook, report_error,
    schedule_flush_hook, write_atom_base_raw,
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

/// Operation kind for a [`StatePatch`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum PatchOp {
    /// Full key replacement (default; omitted on wire for byte-identical v4 compatibility).
    #[default]
    Set,
    /// Explicit key deletion (tombstone), distinct from `WireValue::Null`.
    Delete,
    /// Shallow field-level delta (`fields` updates and/or sorted `deletes`) for object states.
    Fields,
}

impl PatchOp {
    /// Canonical wire string representation (`"set"`, `"delete"`, or `"fields"`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Set => "set",
            Self::Delete => "delete",
            Self::Fields => "fields",
        }
    }
}

/// Wire patch emitted and consumed by [`SyncBridge`], identical in schema to
/// `@zwire/core/protocol`'s `StatePatch`.
#[derive(Debug, Clone, PartialEq)]
pub struct StatePatch {
    /// Registered state key.
    pub key: String,
    /// Patch operation (`Set`, `Delete`, or `Fields`).
    pub op: PatchOp,
    /// JSON-compatible value payload (used when `op == PatchOp::Set`).
    pub value: WireValue,
    /// Updated object fields (used when `op == PatchOp::Fields`).
    pub fields: BTreeMap<String, WireValue>,
    /// Deleted object field keys (used when `op == PatchOp::Fields`).
    pub deletes: Vec<String>,
    /// Patch origin (`local` or `remote`).
    pub origin: PatchOrigin,
    /// Coalesced transaction identifier shared across patches in one batch.
    pub tx_id: String,
}

impl StatePatch {
    /// Constructs a `set` patch.
    pub fn set(
        key: impl Into<String>,
        value: WireValue,
        origin: PatchOrigin,
        tx_id: impl Into<String>,
    ) -> Self {
        Self {
            key: key.into(),
            op: PatchOp::Set,
            value,
            fields: BTreeMap::new(),
            deletes: Vec::new(),
            origin,
            tx_id: tx_id.into(),
        }
    }

    /// Constructs a tombstone `delete` patch.
    pub fn delete(key: impl Into<String>, origin: PatchOrigin, tx_id: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            op: PatchOp::Delete,
            value: WireValue::Null,
            fields: BTreeMap::new(),
            deletes: Vec::new(),
            origin,
            tx_id: tx_id.into(),
        }
    }

    /// Constructs a shallow field-level delta `fields` patch.
    pub fn fields(
        key: impl Into<String>,
        fields: BTreeMap<String, WireValue>,
        mut deletes: Vec<String>,
        origin: PatchOrigin,
        tx_id: impl Into<String>,
    ) -> Self {
        deletes.sort();
        deletes.dedup();
        Self {
            key: key.into(),
            op: PatchOp::Fields,
            value: WireValue::Null,
            fields,
            deletes,
            origin,
            tx_id: tx_id.into(),
        }
    }

    /// Encodes this patch as a [`WireValue::Object`] matching `@zwire/core/protocol`.
    pub fn to_wire(&self) -> WireValue {
        let mut map = BTreeMap::new();
        map.insert("key".to_owned(), WireValue::String(self.key.clone()));
        match self.op {
            PatchOp::Set => {
                map.insert("value".to_owned(), self.value.clone());
            }
            PatchOp::Delete => {
                map.insert("op".to_owned(), WireValue::String("delete".to_owned()));
            }
            PatchOp::Fields => {
                map.insert("op".to_owned(), WireValue::String("fields".to_owned()));
                if !self.fields.is_empty() {
                    map.insert("fields".to_owned(), WireValue::Object(self.fields.clone()));
                }
                if !self.deletes.is_empty() {
                    let mut sorted = self.deletes.clone();
                    sorted.sort();
                    sorted.dedup();
                    map.insert(
                        "deletes".to_owned(),
                        WireValue::Array(sorted.into_iter().map(WireValue::String).collect()),
                    );
                }
            }
        }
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
        let key_val = obj.get("key").ok_or(WireError::MissingField("key"))?;
        let key = key_val
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(WireError::TypeMismatch {
                expected: "non-empty String for key",
            })?
            .to_owned();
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

        let op_str = match obj.get("op") {
            None => "set",
            Some(v) => v.as_str().ok_or(WireError::TypeMismatch {
                expected: "'set' | 'delete' | 'fields'",
            })?,
        };

        match op_str {
            "set" => {
                for k in obj.keys() {
                    if !matches!(k.as_str(), "key" | "op" | "value" | "origin" | "txId") {
                        return Err(WireError::TypeMismatch {
                            expected: "StatePatch set fields (key, op?, value, origin, txId)",
                        });
                    }
                }
                let value = obj
                    .get("value")
                    .ok_or(WireError::MissingField("value"))?
                    .clone();
                Ok(Self::set(key, value, origin, tx_id))
            }
            "delete" => {
                for k in obj.keys() {
                    if !matches!(k.as_str(), "key" | "op" | "origin" | "txId") {
                        return Err(WireError::TypeMismatch {
                            expected: "StatePatch delete fields (key, op, origin, txId)",
                        });
                    }
                }
                Ok(Self::delete(key, origin, tx_id))
            }
            "fields" => {
                for k in obj.keys() {
                    if !matches!(
                        k.as_str(),
                        "key" | "op" | "fields" | "deletes" | "origin" | "txId"
                    ) {
                        return Err(WireError::TypeMismatch {
                            expected: "StatePatch fields delta (key, op, fields?, deletes?, origin, txId)",
                        });
                    }
                }
                let fields = match obj.get("fields") {
                    Some(v) => v
                        .as_object()
                        .ok_or(WireError::TypeMismatch { expected: "Object" })?
                        .clone(),
                    None => BTreeMap::new(),
                };
                let mut deletes = Vec::new();
                if let Some(v) = obj.get("deletes") {
                    let arr = v.as_array().ok_or(WireError::TypeMismatch {
                        expected: "Array of non-empty field names",
                    })?;
                    if arr.is_empty() {
                        return Err(WireError::TypeMismatch {
                            expected: "non-empty deletes array",
                        });
                    }
                    for item in arr {
                        let s = item.as_str().filter(|s| !s.is_empty()).ok_or(
                            WireError::TypeMismatch {
                                expected: "non-empty String in deletes",
                            },
                        )?;
                        deletes.push(s.to_owned());
                    }
                }
                if fields.is_empty() && deletes.is_empty() {
                    return Err(WireError::TypeMismatch {
                        expected: "non-empty fields or deletes",
                    });
                }
                Ok(Self::fields(key, fields, deletes, origin, tx_id))
            }
            _ => Err(WireError::TypeMismatch {
                expected: "'set' | 'delete' | 'fields'",
            }),
        }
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
    field_deltas: bool,
    on_delete: Option<Rc<dyn Fn(&str)>>,
}

impl core::fmt::Debug for SyncBridgeOptions {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SyncBridgeOptions")
            .field("explicit_keys", &self.explicit_by_key.len())
            .field("has_filter", &self.filter.is_some())
            .field("has_tx_id_fn", &self.create_tx_id.is_some())
            .field("field_deltas", &self.field_deltas)
            .field("has_on_delete", &self.on_delete.is_some())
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

    /// Enables shallow `op: "fields"` delta emission when object-encoded atoms change.
    pub const fn field_deltas(mut self, enabled: bool) -> Self {
        self.field_deltas = enabled;
        self
    }

    /// Registers a callback invoked when an inbound `op: "delete"` tombstone arrives.
    pub fn on_delete(mut self, f: impl Fn(&str) + 'static) -> Self {
        self.on_delete = Some(Rc::new(f));
        self
    }
}

#[derive(Clone)]
pub(crate) enum PendingLocalPatch {
    Set(WireValue),
    Delete,
    Fields {
        fields: BTreeMap<String, WireValue>,
        deletes: BTreeSet<String>,
    },
}

pub(crate) fn diff_object_into_pending(
    pending: &mut BTreeMap<String, PendingLocalPatch>,
    key: String,
    prev: &WireValue,
    next: &WireValue,
) -> bool {
    let (Some(prev_obj), Some(next_obj)) = (prev.as_object(), next.as_object()) else {
        pending.insert(key, PendingLocalPatch::Set(next.clone()));
        return true;
    };
    let mut changed = BTreeMap::new();
    let mut deleted = BTreeSet::new();
    for (fk, nv) in next_obj {
        if prev_obj.get(fk) != Some(nv) {
            changed.insert(fk.clone(), nv.clone());
        }
    }
    for fk in prev_obj.keys() {
        if !next_obj.contains_key(fk) {
            deleted.insert(fk.clone());
        }
    }
    if changed.is_empty() && deleted.is_empty() {
        return false;
    }
    match pending.get_mut(&key) {
        None => {
            pending.insert(
                key,
                PendingLocalPatch::Fields {
                    fields: changed,
                    deletes: deleted,
                },
            );
        }
        Some(PendingLocalPatch::Fields { fields, deletes }) => {
            for (fk, fv) in changed {
                deletes.remove(&fk);
                fields.insert(fk, fv);
            }
            for dk in deleted {
                fields.remove(&dk);
                deletes.insert(dk);
            }
        }
        Some(slot) => {
            *slot = PendingLocalPatch::Set(next.clone());
        }
    }
    true
}

impl PendingLocalPatch {
    /// Replaces the values to send with those in `current`.
    #[cfg(feature = "sync")]
    pub(crate) fn refresh(&mut self, current: WireValue) {
        match self {
            Self::Delete => {}
            Self::Fields { fields, deletes } if let Some(object) = current.as_object() => {
                let mut names = core::mem::take(deletes);
                names.extend(core::mem::take(fields).into_keys());
                for name in names {
                    if let Some(value) = object.get(&name) {
                        fields.insert(name, value.clone());
                    } else {
                        deletes.insert(name);
                    }
                }
            }
            Self::Set(_) | Self::Fields { .. } => *self = Self::Set(current),
        }
    }
}

/// The value to send for a write of `next`. It is a later one if an earlier observer has already
/// written again, since that write is then observed first.
pub(crate) fn latest_committed(sc: &Scope, id: NodeId, next: &AnyVal) -> AnyVal {
    get_committed_val(sc, id).unwrap_or_else(|_| Rc::clone(next))
}

pub(crate) fn materialize_pending_patches(
    entries: BTreeMap<String, PendingLocalPatch>,
    tx_id: &str,
) -> Vec<StatePatch> {
    let mut out = Vec::with_capacity(entries.len());
    for (key, entry) in entries {
        match entry {
            PendingLocalPatch::Set(value) => {
                out.push(StatePatch::set(key, value, PatchOrigin::Local, tx_id));
            }
            PendingLocalPatch::Delete => {
                out.push(StatePatch::delete(key, PatchOrigin::Local, tx_id));
            }
            PendingLocalPatch::Fields { fields, deletes } => {
                if fields.is_empty() && deletes.is_empty() {
                    continue;
                }
                out.push(StatePatch::fields(
                    key,
                    fields,
                    deletes.into_iter().collect(),
                    PatchOrigin::Local,
                    tx_id,
                ));
            }
        }
    }
    out
}

pub(crate) fn apply_remote_state_patch(
    sc: &Scope,
    reg: &WireRegistry,
    explicit_by_key: &BTreeMap<String, NodeId>,
    on_delete: Option<&Rc<dyn Fn(&str)>>,
    patch: &StatePatch,
) {
    match patch.op {
        PatchOp::Delete => {
            delete_hydrated_key(sc, &patch.key);
            reg.mark_tombstone(sc, patch.key.clone());
            if let Some(cb) = on_delete {
                cb(&patch.key);
            }
        }
        PatchOp::Fields => {
            reg.clear_tombstone(&patch.key);
            let target = explicit_by_key
                .get(&patch.key)
                .copied()
                .or_else(|| find_keyed_atom(sc, &patch.key));
            if let Some(id) = target {
                reg.remove_pending(&patch.key);
                delete_hydrated_key(sc, &patch.key);
                let mut map = get_committed_val(sc, id)
                    .ok()
                    .and_then(|cur| reg.encode(id, &cur))
                    .and_then(|w| match w {
                        WireValue::Object(m) => Some(m),
                        _ => None,
                    })
                    .unwrap_or_default();
                for dk in &patch.deletes {
                    map.remove(dk);
                }
                for (fk, fv) in &patch.fields {
                    map.insert(fk.clone(), fv.clone());
                }
                let merged = WireValue::Object(map);
                match reg.decode(id, &merged) {
                    Ok(Some(typed_val)) => write_atom_base_raw(sc, id, typed_val),
                    Ok(None) => {}
                    Err(err) => {
                        report_error(
                            sc,
                            &format!(
                                "zwire-protocol: remote fields patch decode error for key '{}': {err}",
                                patch.key
                            ),
                            ErrorSource::Effect,
                        );
                    }
                }
            } else {
                let mut map = match reg.get_pending(&patch.key) {
                    Some(WireValue::Object(m)) => m,
                    _ => BTreeMap::new(),
                };
                for dk in &patch.deletes {
                    map.remove(dk);
                }
                for (fk, fv) in &patch.fields {
                    map.insert(fk.clone(), fv.clone());
                }
                reg.put_pending(patch.key.clone(), WireValue::Object(map));
            }
        }
        PatchOp::Set => {
            reg.clear_tombstone(&patch.key);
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
    }
}

/// Handle to an active [`SyncBridge`] (automatically disposes on `Drop`).
#[must_use = "dropping a SyncBridge immediately disposes it; keep the handle alive"]
pub struct SyncBridge {
    scope: Scope,
    flush_token: u64,
    pending: Rc<RefCell<BTreeMap<String, PendingLocalPatch>>>,
    filter: Option<Rc<dyn Fn(&str) -> bool>>,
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
        crate::ssr::delete_keyed(&self.scope, key);
        self.pending
            .borrow_mut()
            .insert(key.to_owned(), PendingLocalPatch::Delete);
        schedule_flush_hook(&self.scope, self.flush_token, Rc::clone(&self.flush_fn));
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
    let field_deltas = options.field_deltas;
    let on_delete = options.on_delete;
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

    let pending: Rc<RefCell<BTreeMap<String, PendingLocalPatch>>> =
        Rc::new(RefCell::new(BTreeMap::new()));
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
            let patches = materialize_pending_patches(entries, &tx_id);
            if patches.is_empty() {
                return;
            }
            {
                let mut recent = sent_tx_ids.borrow_mut();
                if recent.len() >= MAX_SENT_TX_IDS {
                    recent.pop_front();
                }
                recent.push_back(tx_id);
            }
            adapter.push(&patches);
        })
    };

    let remote_cleanup: Rc<RefCell<Option<CleanupFn>>> = Rc::new(RefCell::new(None));
    let inst_guard = {
        struct DetachOnDrop {
            disposed: Rc<Cell<bool>>,
            pending: Rc<RefCell<BTreeMap<String, PendingLocalPatch>>>,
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
                    let next_base = latest_committed(&sc, id, next_base);
                    let Some(next_wire) = reg.encode(id, &next_base) else {
                        return;
                    };
                    reg.clear_tombstone(&key);
                    let queued = if field_deltas && let Some(prev_wire) = reg.encode(id, prev_base)
                    {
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

    let cleanup = {
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let explicit_by_key = Rc::clone(&explicit_by_key);
        let filter = filter.clone();
        let on_delete = on_delete.clone();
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
                    apply_remote_state_patch(sc, &reg, &explicit_by_key, on_delete.as_ref(), patch);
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
        filter,
        flush_fn,
        disposed,
        inst_guard,
        remote_cleanup,
    }
}
