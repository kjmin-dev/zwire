//! Incremental `CollectionPatch` (`upsert`/`delete`/`clear`) wire codec, per-batch coalescing,
//! and bridge traits for streaming collections across Rust and TypeScript (`#![no_std]` + `alloc`).

use alloc::borrow::ToOwned;
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::format;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::fmt;
use core::mem::DropGuard;

use zwire_core::internal::{
    alloc_token, is_hydrating, remove_flush_hook, report_error, schedule_flush_hook,
    with_change_origin,
};
use zwire_core::{CleanupFn, ErrorSource, Scope};

use crate::outbox::Row;
use crate::sync_bridge::{MAX_SENT_TX_IDS, PatchOrigin};
use crate::wire::{JsonError, WireCodec, WireError, WireValue};

/// Operation kind for a [`CollectionPatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectionPatchOp {
    /// Insert or replace a row item.
    Upsert,
    /// Remove a row by its wire-encoded ID.
    Delete,
    /// Remove all rows from the collection.
    Clear,
}

impl CollectionPatchOp {
    /// Canonical wire string representation (`"upsert"`, `"delete"`, or `"clear"`).
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Delete => "delete",
            Self::Clear => "clear",
        }
    }
}

/// Wire patch representing an incremental row-level mutation on a named collection.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectionPatch {
    /// Logical collection key.
    pub collection: String,
    /// Mutation operation (`upsert`, `delete`, or `clear`).
    pub op: CollectionPatchOp,
    /// Wire-encoded row item (present iff `op == CollectionPatchOp::Upsert`).
    pub item: Option<WireValue>,
    /// Wire-encoded row identifier (present iff `op == CollectionPatchOp::Delete`).
    pub id: Option<WireValue>,
    /// Patch origin (`local` or `remote`).
    pub origin: PatchOrigin,
    /// Coalesced transaction identifier shared across patches in one batch.
    pub tx_id: String,
}

impl CollectionPatch {
    /// Whether the row decodes as `T`, or the id of a deleted one as `K`.
    pub fn check<T: WireCodec, K: WireCodec>(&self) -> Result<(), WireError> {
        match self.op {
            CollectionPatchOp::Upsert => {
                let item = self.item.as_ref().ok_or(WireError::MissingField("item"))?;
                T::from_wire(item).map(drop)
            }
            CollectionPatchOp::Delete => {
                let id = self.id.as_ref().ok_or(WireError::MissingField("id"))?;
                K::from_wire(id).map(drop)
            }
            CollectionPatchOp::Clear => Ok(()),
        }
    }

    /// Constructs an `upsert` collection patch.
    pub fn upsert(
        collection: impl Into<String>,
        item: WireValue,
        origin: PatchOrigin,
        tx_id: impl Into<String>,
    ) -> Self {
        Self {
            collection: collection.into(),
            op: CollectionPatchOp::Upsert,
            item: Some(item),
            id: None,
            origin,
            tx_id: tx_id.into(),
        }
    }

    /// Constructs a `delete` collection patch.
    pub fn delete(
        collection: impl Into<String>,
        id: WireValue,
        origin: PatchOrigin,
        tx_id: impl Into<String>,
    ) -> Self {
        Self {
            collection: collection.into(),
            op: CollectionPatchOp::Delete,
            item: None,
            id: Some(id),
            origin,
            tx_id: tx_id.into(),
        }
    }

    /// Constructs a `clear` collection patch.
    pub fn clear(
        collection: impl Into<String>,
        origin: PatchOrigin,
        tx_id: impl Into<String>,
    ) -> Self {
        Self {
            collection: collection.into(),
            op: CollectionPatchOp::Clear,
            item: None,
            id: None,
            origin,
            tx_id: tx_id.into(),
        }
    }

    /// Encodes this patch as a deterministic [`WireValue::Object`].
    pub fn to_wire(&self) -> WireValue {
        let mut map = BTreeMap::new();
        map.insert(
            "collection".to_owned(),
            WireValue::String(self.collection.clone()),
        );
        map.insert(
            "op".to_owned(),
            WireValue::String(self.op.as_str().to_owned()),
        );
        match self.op {
            CollectionPatchOp::Upsert => {
                map.insert(
                    "item".to_owned(),
                    self.item.clone().unwrap_or(WireValue::Null),
                );
            }
            CollectionPatchOp::Delete => {
                map.insert("id".to_owned(), self.id.clone().unwrap_or(WireValue::Null));
            }
            CollectionPatchOp::Clear => {}
        }
        map.insert(
            "origin".to_owned(),
            WireValue::String(self.origin.as_str().to_owned()),
        );
        map.insert("txId".to_owned(), WireValue::String(self.tx_id.clone()));
        WireValue::Object(map)
    }

    /// Decodes and strictly validates a [`WireValue::Object`] into a [`CollectionPatch`].
    pub fn from_wire(val: &WireValue) -> Result<Self, WireError> {
        let obj = val
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        let collection = obj
            .get("collection")
            .ok_or(WireError::MissingField("collection"))?
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(WireError::TypeMismatch {
                expected: "non-empty String for collection",
            })?
            .to_owned();
        let origin_str = obj
            .get("origin")
            .ok_or(WireError::MissingField("origin"))?
            .as_str()
            .ok_or(WireError::TypeMismatch {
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
        let tx_id = obj
            .get("txId")
            .ok_or(WireError::MissingField("txId"))?
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(WireError::TypeMismatch {
                expected: "non-empty String for txId",
            })?
            .to_owned();
        let op_str = obj
            .get("op")
            .ok_or(WireError::MissingField("op"))?
            .as_str()
            .ok_or(WireError::TypeMismatch {
                expected: "'upsert' | 'delete' | 'clear'",
            })?;

        match op_str {
            "upsert" => {
                for k in obj.keys() {
                    if !matches!(k.as_str(), "collection" | "op" | "item" | "origin" | "txId") {
                        return Err(WireError::TypeMismatch {
                            expected: "CollectionPatch upsert fields",
                        });
                    }
                }
                let item = obj
                    .get("item")
                    .ok_or(WireError::MissingField("item"))?
                    .clone();
                Ok(Self {
                    collection,
                    op: CollectionPatchOp::Upsert,
                    item: Some(item),
                    id: None,
                    origin,
                    tx_id,
                })
            }
            "delete" => {
                for k in obj.keys() {
                    if !matches!(k.as_str(), "collection" | "op" | "id" | "origin" | "txId") {
                        return Err(WireError::TypeMismatch {
                            expected: "CollectionPatch delete fields",
                        });
                    }
                }
                let id = obj.get("id").ok_or(WireError::MissingField("id"))?.clone();
                Ok(Self {
                    collection,
                    op: CollectionPatchOp::Delete,
                    item: None,
                    id: Some(id),
                    origin,
                    tx_id,
                })
            }
            "clear" => {
                for k in obj.keys() {
                    if !matches!(k.as_str(), "collection" | "op" | "origin" | "txId") {
                        return Err(WireError::TypeMismatch {
                            expected: "CollectionPatch clear fields",
                        });
                    }
                }
                Ok(Self {
                    collection,
                    op: CollectionPatchOp::Clear,
                    item: None,
                    id: None,
                    origin,
                    tx_id,
                })
            }
            _ => Err(WireError::TypeMismatch {
                expected: "'upsert' | 'delete' | 'clear'",
            }),
        }
    }

    /// Serializes a slice of collection patches into canonical compact JSON (`CollectionPatch[]`).
    pub fn slice_to_json(patches: &[Self]) -> String {
        WireValue::Array(patches.iter().map(Self::to_wire).collect()).to_json()
    }

    /// Parses a JSON array (`CollectionPatch[]`) into a `Vec<CollectionPatch>`.
    pub fn vec_from_json(json: &str) -> Result<Vec<Self>, JsonError> {
        let val = WireValue::from_json(json)?;
        let arr = val.as_array().ok_or_else(|| JsonError {
            offset: 0,
            message: "expected JSON array of CollectionPatch".to_owned(),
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

/// Wire-encoded collection change emitted by a [`CollectionBridgeTarget`].
#[derive(Debug, Clone, PartialEq)]
pub enum CollectionWireDelta {
    /// Row upserted with its wire-encoded `(id, item)`.
    Upsert {
        /// Wire-encoded row ID (used for batch coalescing).
        id: WireValue,
        /// Wire-encoded row item.
        item: WireValue,
    },
    /// Row deleted with its wire-encoded ID.
    Delete(WireValue),
    /// Entire collection cleared.
    Clear,
}

/// Coalesces a batch of [`CollectionWireDelta`] operations in wire order.
///
/// - Repeated upserts for the same ID retain only the latest item.
/// - `Upsert(id)` followed by `Delete(id)` emits only `Delete(id)`.
/// - `Clear` discards all earlier deltas in the batch and preserves subsequent ones.
pub fn coalesce_collection_deltas(deltas: &[CollectionWireDelta]) -> Vec<CollectionWireDelta> {
    let mut cleared = false;
    let mut order: Vec<String> = Vec::new();
    let mut by_key: BTreeMap<String, CollectionWireDelta> = BTreeMap::new();

    for delta in deltas {
        match delta {
            CollectionWireDelta::Clear => {
                cleared = true;
                order.clear();
                by_key.clear();
            }
            CollectionWireDelta::Upsert { id, .. } => {
                let k = id.to_json();
                if by_key.contains_key(&k) {
                    order.retain(|existing| existing != &k);
                }
                order.push(k.clone());
                by_key.insert(k, delta.clone());
            }
            CollectionWireDelta::Delete(id) => {
                let k = id.to_json();
                if by_key.contains_key(&k) {
                    order.retain(|existing| existing != &k);
                }
                order.push(k.clone());
                by_key.insert(k, delta.clone());
            }
        }
    }

    let mut out = Vec::with_capacity(usize::from(cleared) + order.len());
    if cleared {
        out.push(CollectionWireDelta::Clear);
    }
    for k in order {
        if let Some(d) = by_key.remove(&k) {
            out.push(d);
        }
    }
    out
}

/// Trait implemented by reactive collections (in `zwire`) to participate in incremental
/// [`CollectionPatch`] streaming without `zwire-protocol` depending on `zwire-collections`.
pub trait CollectionBridgeTarget: 'static {
    /// Applies a single inbound [`CollectionPatch`] to the collection's committed base.
    fn apply_patch(&self, patch: &CollectionPatch) -> Result<(), WireError>;
    /// Subscribes to committed local changes emitted as [`CollectionWireDelta`] batches.
    fn subscribe_changes(&self, listener: Rc<dyn Fn(&[CollectionWireDelta])>) -> CleanupFn;
    /// Encodes all committed rows into a deterministic snapshot array, also those that a filter of
    /// the collection leaves out.
    fn snapshot_wire(&self) -> Vec<WireValue>;
    /// Checks what a client sent before anything of its transaction is applied. Accepts everything by
    /// default; see [`CollectionPatch::check`].
    fn check_patch(&self, _patch: &CollectionPatch) -> Result<(), WireError> {
        Ok(())
    }
    /// Replaces all rows from a `snapshot` frame payload.
    fn replace_snapshot(&self, rows: &[WireValue]) -> Result<(), WireError>;
    /// Wire id of the row that `item` encodes. By default its field `id`.
    fn row_id(&self, item: &WireValue) -> Option<WireValue> {
        item.as_object()?.get("id").cloned()
    }
    /// The committed row that has the wire id `id` now. Searches a snapshot by default.
    fn read_row(&self, id: &WireValue) -> Option<WireValue> {
        let mut rows = self.snapshot_wire().into_iter();
        rows.find(|row| self.row_id(row).as_ref() == Some(id))
    }
    /// Whether `subscribe_changes` itself leaves out what the subscribing bridge wrote through
    /// `apply_patch` and `replace_snapshot` (see `change_origin` in `zwire_core::internal`), no
    /// matter when it delivers the change.
    ///
    /// Otherwise a bridge ignores every change it is told about while it applies a patch,
    /// which also drops local changes that are delivered at that moment.
    fn tracks_origin(&self) -> bool {
        false
    }
}

/// Thread-safe counterpart of [`CollectionBridgeTarget`] for `SyncScope` collections.
#[cfg(feature = "sync")]
pub trait SyncCollectionBridgeTarget: Send + Sync + 'static {
    /// Applies a single inbound [`CollectionPatch`] to the collection.
    fn apply_patch(&self, patch: &CollectionPatch) -> Result<(), WireError>;
    /// Subscribes to local changes emitted as [`CollectionWireDelta`] batches.
    fn subscribe_changes(
        &self,
        listener: alloc::sync::Arc<dyn Fn(&[CollectionWireDelta]) + Send + Sync>,
    ) -> zwire_core::SyncCleanupFn;
    /// Encodes all committed rows into a snapshot array, also those that a filter of the
    /// collection leaves out.
    fn snapshot_wire(&self) -> Vec<WireValue>;
    /// Checks what a client sent before anything of its transaction is applied. Accepts everything by
    /// default; see [`CollectionPatch::check`].
    fn check_patch(&self, _patch: &CollectionPatch) -> Result<(), WireError> {
        Ok(())
    }
    /// Replaces all rows from a `snapshot` frame payload.
    fn replace_snapshot(&self, rows: &[WireValue]) -> Result<(), WireError>;
    /// Wire id of the row that `item` encodes. By default its field `id`.
    fn row_id(&self, item: &WireValue) -> Option<WireValue> {
        item.as_object()?.get("id").cloned()
    }
    /// The committed row that has the wire id `id` now. Searches a snapshot by default.
    fn read_row(&self, id: &WireValue) -> Option<WireValue> {
        let mut rows = self.snapshot_wire().into_iter();
        rows.find(|row| self.row_id(row).as_ref() == Some(id))
    }
    /// Whether `subscribe_changes` itself leaves out what the subscribing bridge wrote through
    /// `apply_patch` and `replace_snapshot` (see `change_origin` in `zwire_core::internal`), no
    /// matter when and on which thread it delivers the change.
    ///
    /// Otherwise a bridge ignores every change it is told about while it applies a patch on the same thread,
    /// which also drops local changes that are delivered at that moment.
    fn tracks_origin(&self) -> bool {
        false
    }
}

/// Coalesced changes of one transaction with the ids of their rows.
pub(crate) fn local_rows(
    entries: BTreeMap<String, Vec<CollectionWireDelta>>,
    tx_id: &str,
) -> Vec<Row> {
    let mut rows = Vec::new();
    for (name, deltas) in entries {
        for delta in coalesce_collection_deltas(&deltas) {
            let (name, origin, tx_id) = (name.clone(), PatchOrigin::Local, tx_id.to_owned());
            rows.push(match delta {
                CollectionWireDelta::Upsert { id, item } => Row {
                    id: Some(id.to_json()),
                    patch: CollectionPatch::upsert(name, item, origin, tx_id),
                },
                CollectionWireDelta::Delete(id) => Row {
                    id: Some(id.to_json()),
                    patch: CollectionPatch::delete(name, id, origin, tx_id),
                },
                CollectionWireDelta::Clear => Row {
                    id: None,
                    patch: CollectionPatch::clear(name, origin, tx_id),
                },
            });
        }
    }
    rows
}

/// Same as [`local_rows`] for changes that the application lists itself.
pub(crate) fn given_rows(
    patches: Vec<CollectionPatch>,
    tx_id: &str,
    row_id: impl Fn(&CollectionPatch) -> Option<String>,
) -> Vec<Row> {
    let mut rows: Vec<Option<Row>> = Vec::with_capacity(patches.len());
    let mut latest: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
    for mut patch in patches {
        patch.origin = PatchOrigin::Local;
        tx_id.clone_into(&mut patch.tx_id);
        let id = row_id(&patch);
        let known = latest.entry(patch.collection.clone()).or_default();
        if patch.op == CollectionPatchOp::Clear {
            known.clear();
            for row in &mut rows {
                row.take_if(|row| row.patch.collection == patch.collection);
            }
        } else if let Some(id) = &id
            && let Some(at) = known.insert(id.clone(), rows.len())
        {
            rows[at] = None;
        }
        rows.push(Some(Row { id, patch }));
    }
    rows.into_iter().flatten().collect()
}

/// Coalesced patches for the local changes of one transaction.
pub(crate) fn local_patches(
    entries: BTreeMap<String, Vec<CollectionWireDelta>>,
    tx_id: &str,
) -> Vec<CollectionPatch> {
    let rows = local_rows(entries, tx_id).into_iter();
    rows.map(|row| row.patch).collect()
}

/// Id of the row that `patch` changes, in canonical JSON. `row_id` finds the one of an item.
pub(crate) fn patch_row_id(
    patch: &CollectionPatch,
    row_id: impl FnOnce(&WireValue) -> Option<WireValue>,
) -> Option<String> {
    let id = match patch.op {
        CollectionPatchOp::Upsert => row_id(patch.item.as_ref()?)?,
        CollectionPatchOp::Delete => return Some(patch.id.as_ref()?.to_json()),
        CollectionPatchOp::Clear => return None,
    };
    Some(id.to_json())
}

/// Transport adapter exchanging [`CollectionPatch`] batches on a single-threaded [`Scope`].
pub trait CollectionSyncAdapter: 'static {
    /// Pushes a coalesced batch of local collection patches.
    fn push(&self, patches: &[CollectionPatch]);
    /// Subscribes to inbound remote collection patch batches.
    fn subscribe(&self, on_remote: Box<dyn Fn(&[CollectionPatch])>) -> CleanupFn;
}

/// Configuration options for [`create_collection_sync_bridge`].
#[derive(Default)]
pub struct CollectionSyncBridgeOptions {
    targets: BTreeMap<String, Rc<dyn CollectionBridgeTarget>>,
    filter: Option<Rc<dyn Fn(&str) -> bool>>,
    create_tx_id: Option<Rc<dyn Fn() -> String>>,
}

impl fmt::Debug for CollectionSyncBridgeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollectionSyncBridgeOptions")
            .field("collection_count", &self.targets.len())
            .field("has_filter", &self.filter.is_some())
            .field("has_tx_id_fn", &self.create_tx_id.is_some())
            .finish_non_exhaustive()
    }
}

impl CollectionSyncBridgeOptions {
    /// Creates default collection sync bridge options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Binds a [`CollectionBridgeTarget`] under `name`.
    pub fn bind_collection<C: CollectionBridgeTarget>(
        mut self,
        name: impl Into<String>,
        collection: C,
    ) -> Self {
        self.targets.insert(name.into(), Rc::new(collection));
        self
    }

    /// Filters which collection names are synchronized.
    pub fn filter(mut self, f: impl Fn(&str) -> bool + 'static) -> Self {
        self.filter = Some(Rc::new(f));
        self
    }

    /// Customizes transaction ID generation.
    pub fn create_tx_id(mut self, f: impl Fn() -> String + 'static) -> Self {
        self.create_tx_id = Some(Rc::new(f));
        self
    }
}

/// Active handle to a standalone [`CollectionSyncBridge`] (disposes on `Drop`).
#[must_use = "dropping a CollectionSyncBridge immediately disposes it; keep the handle alive"]
pub struct CollectionSyncBridge {
    scope: Scope,
    flush_token: u64,
    pending: Rc<RefCell<BTreeMap<String, Vec<CollectionWireDelta>>>>,
    flush_fn: Rc<dyn Fn()>,
    disposed: Rc<Cell<bool>>,
    local_cleanups: Vec<CleanupFn>,
    remote_cleanup: Option<CleanupFn>,
}

impl fmt::Debug for CollectionSyncBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollectionSyncBridge")
            .field("disposed", &self.disposed.get())
            .field("pending_count", &self.pending_count())
            .finish_non_exhaustive()
    }
}

impl CollectionSyncBridge {
    /// Number of queued collection delta operations awaiting flush.
    pub fn pending_count(&self) -> usize {
        self.pending
            .try_borrow()
            .map_or(0, |p| p.values().map(Vec::len).sum())
    }

    /// Immediately flushes all pending collection deltas to the adapter.
    pub fn flush(&self) {
        if self.disposed.get() {
            return;
        }
        remove_flush_hook(&self.scope, self.flush_token);
        (self.flush_fn)();
    }

    /// Disposes this bridge, detaching all local collection listeners and remote transport hooks.
    pub fn dispose(&mut self) {
        if self.disposed.get() {
            return;
        }
        self.disposed.set(true);
        self.pending.borrow_mut().clear();
        remove_flush_hook(&self.scope, self.flush_token);
        for cleanup in self.local_cleanups.drain(..) {
            cleanup();
        }
        if let Some(cleanup) = self.remote_cleanup.take() {
            cleanup();
        }
    }
}

impl Drop for CollectionSyncBridge {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Connects one or more [`CollectionBridgeTarget`] instances in `scope` to a
/// [`CollectionSyncAdapter`] for bidirectional batched [`CollectionPatch`] streaming.
pub fn create_collection_sync_bridge<A: CollectionSyncAdapter>(
    scope: &Scope,
    adapter: A,
    options: CollectionSyncBridgeOptions,
) -> CollectionSyncBridge {
    let adapter = Rc::new(adapter);
    let targets = Rc::new(options.targets);
    let filter = options.filter;

    let tx_seq = Rc::new(Cell::new(0u64));
    let mk_tx_id: Rc<dyn Fn() -> String> = options.create_tx_id.unwrap_or_else(|| {
        let seq = Rc::clone(&tx_seq);
        #[cfg(feature = "std")]
        let prefix = {
            use core::hash::BuildHasher;
            use std::hash::RandomState;
            format!("rsc_{:016x}", RandomState::new().hash_one(()))
        };
        #[cfg(not(feature = "std"))]
        let prefix = "ctx";
        Rc::new(move || {
            seq.update(|n| n + 1);
            format!("{prefix}_{}", seq.get())
        })
    });

    let pending: Rc<RefCell<BTreeMap<String, Vec<CollectionWireDelta>>>> =
        Rc::new(RefCell::new(BTreeMap::new()));
    let sent_tx_ids: Rc<RefCell<VecDeque<String>>> = Rc::new(RefCell::new(VecDeque::new()));
    let applying_remote = Rc::new(Cell::new(false));
    let disposed = Rc::new(Cell::new(false));
    let flush_token = alloc_token(scope);
    let origin = Rc::as_ptr(&disposed).addr();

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
            let patches = local_patches(entries, &tx_id);
            if patches.is_empty() {
                return;
            }
            {
                let mut sent = sent_tx_ids.borrow_mut();
                if sent.len() >= MAX_SENT_TX_IDS {
                    sent.pop_front();
                }
                sent.push_back(tx_id);
            }
            adapter.push(&patches);
        })
    };

    let mut local_cleanups = Vec::with_capacity(targets.len());
    for (name, target) in targets.iter() {
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let filter = filter.clone();
        let pending = Rc::clone(&pending);
        let flush_fn = Rc::clone(&flush_fn);
        let col_name = name.clone();
        let tracks_origin = target.tracks_origin();
        let listener = Rc::new(move |deltas: &[CollectionWireDelta]| {
            if disposed.get() || (!tracks_origin && applying_remote.get()) || deltas.is_empty() {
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
            pending
                .borrow_mut()
                .entry(col_name.clone())
                .or_default()
                .extend_from_slice(deltas);
            schedule_flush_hook(&sc, flush_token, Rc::clone(&flush_fn));
        });
        let cleanup = with_change_origin(scope, origin, || target.subscribe_changes(listener));
        local_cleanups.push(cleanup);
    }

    let remote_cleanup = {
        let weak_sc = scope.downgrade();
        let disposed = Rc::clone(&disposed);
        let applying_remote = Rc::clone(&applying_remote);
        let sent_tx_ids = Rc::clone(&sent_tx_ids);
        let targets = Rc::clone(&targets);
        let filter = filter.clone();
        let received: RefCell<VecDeque<String>> = RefCell::new(VecDeque::new());

        adapter.subscribe(Box::new(move |patches: &[CollectionPatch]| {
            if disposed.get() || patches.is_empty() {
                return;
            }
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let accepted: BTreeSet<String> = {
                let sent = sent_tx_ids.borrow();
                let mut rec = received.borrow_mut();
                let mut acc = BTreeSet::new();
                for p in patches {
                    if !sent.contains(&p.tx_id)
                        && !rec.contains(&p.tx_id)
                        && acc.insert(p.tx_id.clone())
                    {
                        if rec.len() >= MAX_SENT_TX_IDS {
                            rec.pop_front();
                        }
                        rec.push_back(p.tx_id.clone());
                    }
                }
                acc
            };
            if accepted.is_empty() {
                return;
            }
            sc.batch(|| {
                let prev = applying_remote.replace(true);
                let _guard = DropGuard::new(prev, |p| applying_remote.set(p));
                for patch in patches {
                    if !accepted.contains(&patch.tx_id) {
                        continue;
                    }
                    if let Some(f) = &filter
                        && !f(&patch.collection)
                    {
                        continue;
                    }
                    if let Some(target) = targets.get(&patch.collection)
                        && let Err(err) =
                            with_change_origin(&sc, origin, || target.apply_patch(patch))
                    {
                        report_error(
                            &sc,
                            &format!(
                                "zwire-protocol: collection patch error for '{}': {err}",
                                patch.collection
                            ),
                            ErrorSource::Effect,
                        );
                    }
                }
            });
        }))
    };

    CollectionSyncBridge {
        scope: scope.clone(),
        flush_token,
        pending,
        flush_fn,
        disposed,
        local_cleanups,
        remote_cleanup: Some(remote_cleanup),
    }
}
