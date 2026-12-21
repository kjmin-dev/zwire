//! Bind a Rust application's scope to a JavaScript peer over the zwire JSON protocol.
#![forbid(unsafe_code)]

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use zwire::core::internal::{find_keyed_atom, report_error};
use zwire::prelude::*;
use zwire::protocol::encode_keyed_wire_ref;

type Listener = Rc<dyn Fn(&[StatePatch])>;
type CollectionListener = Rc<dyn Fn(&[CollectionPatch])>;

const MAX_OUTGOING_BATCHES: usize = 1024;

#[derive(Clone)]
enum Delivery {
    Notify(js_sys::Function),
    Sink {
        callback: js_sys::Function,
        collections: bool,
    },
}

#[derive(Clone, Default)]
struct Mailbox {
    outgoing: Rc<RefCell<VecDeque<String>>>,
    incoming: Rc<RefCell<Option<Listener>>>,
    collection_outgoing: Rc<RefCell<VecDeque<String>>>,
    collection_incoming: Rc<RefCell<Vec<(u64, CollectionListener)>>>,
    next_listener_id: Rc<Cell<u64>>,
    delivery: Rc<RefCell<Option<Delivery>>>,
}

impl Mailbox {
    fn send(&self, json: String, collection: bool) {
        // Both kinds of callback may synchronously re-enter this mailbox.
        let delivery = self.delivery.borrow().clone();
        if let Some(Delivery::Sink {
            callback,
            collections,
        }) = &delivery
            && (!collection || *collections)
        {
            // The sink consumes the batch, just like takePatchBatch. Never replay a
            // partially applied transaction if a JS subscriber throws.
            let _ = callback.call2(
                &JsValue::NULL,
                &JsValue::from_str(&json),
                &JsValue::from_bool(collection),
            );
            return;
        }
        {
            let channel = if collection {
                &self.collection_outgoing
            } else {
                &self.outgoing
            };
            let mut queue = channel.borrow_mut();
            if queue.len() >= MAX_OUTGOING_BATCHES {
                queue.pop_front();
            }
            queue.push_back(json);
        }
        if let Some(Delivery::Notify(callback)) = delivery {
            let _ = callback.call0(&JsValue::NULL);
        }
    }

    fn set_notify(&self, callback: Option<js_sys::Function>) {
        self.delivery.replace(callback.map(Delivery::Notify));
    }

    fn deliver_state_patches(&self, scope: &Scope, patches: &[StatePatch]) -> Result<(), String> {
        let listener = self.incoming.borrow().as_ref().cloned();
        if let Some(deliver) = listener {
            let decode_err: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
            let err_slot = Rc::clone(&decode_err);
            let _guard = attach_inspector(
                scope,
                InspectorHook {
                    on_error: Some(Rc::new(move |msg, _| {
                        let mut slot = err_slot.borrow_mut();
                        if slot.is_none() {
                            *slot = Some(msg.to_owned());
                        }
                    })),
                    ..InspectorHook::default()
                },
            );
            deliver(patches);
            if let Some(msg) = decode_err.borrow_mut().take() {
                return Err(msg);
            }
        }
        Ok(())
    }
}

impl SyncAdapter for Mailbox {
    fn push(&self, patches: &[StatePatch]) {
        self.send(StatePatch::slice_to_json(patches), false);
    }

    fn subscribe(&self, callback: Box<dyn Fn(&[StatePatch])>) -> Box<dyn FnOnce()> {
        self.incoming.replace(Some(Rc::from(callback)));
        let slot = Rc::clone(&self.incoming);
        Box::new(move || {
            slot.take();
        })
    }
}

#[derive(Clone)]
struct CollectionMailbox {
    mailbox: Mailbox,
}

impl CollectionSyncAdapter for CollectionMailbox {
    fn push(&self, patches: &[CollectionPatch]) {
        self.mailbox
            .send(CollectionPatch::slice_to_json(patches), true);
    }

    fn subscribe(&self, callback: Box<dyn Fn(&[CollectionPatch])>) -> Box<dyn FnOnce()> {
        let id = self.mailbox.next_listener_id.get() + 1;
        self.mailbox.next_listener_id.set(id);
        self.mailbox
            .collection_incoming
            .borrow_mut()
            .push((id, Rc::from(callback)));
        let slot = Rc::clone(&self.mailbox.collection_incoming);
        Box::new(move || {
            slot.borrow_mut().retain(|(entry_id, _)| *entry_id != id);
        })
    }
}

fn drain_json_batches(queue: &RefCell<VecDeque<String>>) -> Option<String> {
    let mut guard = queue.borrow_mut();
    if guard.is_empty() {
        return None;
    }
    let count = guard.len();
    let total_bytes: usize = guard.iter().map(String::len).sum();
    let mut out = String::with_capacity(2 + total_bytes + count.saturating_sub(1));
    out.push('[');
    let mut first = true;
    while let Some(batch) = guard.pop_front() {
        if !first {
            out.push(',');
        }
        first = false;
        out.push_str(&batch);
    }
    out.push(']');
    Some(out)
}

/// A JS-owned connection. Generated bindings expose `free()` to disconnect immediately.
#[wasm_bindgen]
pub struct WireScope {
    scope: Scope,
    peer: String,
    col_sequence: Cell<u64>,
    mailbox: Mailbox,
    bridge: Option<SyncBridge>,
    collection_bridges: RefCell<Vec<CollectionSyncBridge>>,
}

impl WireScope {
    /// Connect an existing Rust scope, including its keyed domain state and active layers.
    /// Supply a unique namespace for the lifetime of this connection.
    pub fn connect(scope: &Scope, peer: String) -> Self {
        Self::connect_inner(scope, peer, None)
    }

    /// Connect an existing Rust scope with an optional JS push callback invoked whenever
    /// outbound state or collection patch batches are queued.
    pub fn connect_with_notify(scope: &Scope, peer: String, on_notify: js_sys::Function) -> Self {
        Self::connect_inner(scope, peer, Some(on_notify))
    }

    fn connect_inner(scope: &Scope, peer: String, on_notify: Option<js_sys::Function>) -> Self {
        let mailbox = Mailbox::default();
        mailbox.set_notify(on_notify);
        let sequence = Cell::new(0_u64);
        let tx_peer = peer.clone();
        let options = SyncBridgeOptions::new().create_tx_id(move || {
            let next = sequence.get() + 1;
            sequence.set(next);
            format!("{tx_peer}:{next}")
        });
        let bridge = create_sync_bridge(scope, mailbox.clone(), options);
        Self {
            scope: scope.clone(),
            peer,
            col_sequence: Cell::new(0),
            mailbox,
            bridge: Some(bridge),
            collection_bridges: RefCell::new(Vec::new()),
        }
    }

    /// Attach a reactive collection under `name` to exchange incremental `CollectionPatch`
    /// batches over this connection.
    pub fn attach_collection<C: CollectionBridgeTarget>(&self, name: impl Into<String>, target: C) {
        let col_idx = self.col_sequence.get() + 1;
        self.col_sequence.set(col_idx);
        let seq = Cell::new(0_u64);
        let prefix = format!("{}:col{col_idx}", self.peer);
        let options = CollectionSyncBridgeOptions::new()
            .bind_collection(name, target)
            .create_tx_id(move || {
                let next = seq.get() + 1;
                seq.set(next);
                format!("{prefix}:{next}")
            });
        let adapter = CollectionMailbox {
            mailbox: self.mailbox.clone(),
        };
        let bridge = create_collection_sync_bridge(&self.scope, adapter, options);
        self.collection_bridges.borrow_mut().push(bridge);
    }
}

#[wasm_bindgen]
impl WireScope {
    /// Read committed state as a JSON object, including lossless 64-bit encodings.
    pub fn snapshot(&self) -> String {
        dehydrate_json(&self.scope)
    }

    /// Register or clear a JS callback invoked whenever outbound state or collection batches
    /// are queued.
    #[wasm_bindgen(js_name = setNotify)]
    pub fn set_notify(&self, callback: Option<js_sys::Function>) {
        self.mailbox.set_notify(callback);
    }

    /// Replace the notification handler with direct delivery of new batches as
    /// `callback(json, isCollection)`. Previously queued batches remain pullable.
    /// With collections disabled, collection batches still enter the bounded queue.
    #[wasm_bindgen(js_name = setBatchSink)]
    pub fn set_batch_sink(&self, callback: Option<js_sys::Function>, collections: bool) {
        self.mailbox
            .delivery
            .replace(callback.map(|callback| Delivery::Sink {
                callback,
                collections,
            }));
    }

    /// Apply a complete batch from JS. Malformed JSON leaves the scope untouched.
    #[wasm_bindgen(js_name = applyPatches)]
    pub fn apply_patches(&self, json: &str) -> Result<(), String> {
        let patches = StatePatch::vec_from_json(json).map_err(|error| error.to_string())?;
        self.mailbox.deliver_state_patches(&self.scope, &patches)
    }

    /// Peek at the oldest coalesced batch without removing it.
    #[wasm_bindgen(js_name = peekPatchBatch)]
    pub fn peek_patch_batch(&self) -> Option<String> {
        self.mailbox.outgoing.borrow().front().cloned()
    }

    /// Drop the oldest coalesced batch after JS has processed it.
    #[wasm_bindgen(js_name = dropPatchBatch)]
    pub fn drop_patch_batch(&self) -> bool {
        self.mailbox.outgoing.borrow_mut().pop_front().is_some()
    }

    /// Take the oldest coalesced batch, retaining boundaries between Rust transactions.
    #[wasm_bindgen(js_name = takePatchBatch)]
    pub fn take_patch_batch(&self) -> Option<String> {
        self.mailbox.outgoing.borrow_mut().pop_front()
    }

    /// Drain all queued state patch batches in a single WASM-to-JS boundary crossing as a JSON
    /// array of batch arrays (`StatePatch[][]`), returning `undefined` when empty.
    #[wasm_bindgen(js_name = takeAllPatchBatches)]
    pub fn take_all_patch_batches(&self) -> Option<String> {
        drain_json_batches(&self.mailbox.outgoing)
    }

    /// Apply a batch of incremental `CollectionPatch`es from JS.
    #[wasm_bindgen(js_name = applyCollectionPatches)]
    pub fn apply_collection_patches(&self, json: &str) -> Result<(), String> {
        let patches = CollectionPatch::vec_from_json(json).map_err(|error| error.to_string())?;
        let listeners: Vec<CollectionListener> = self
            .mailbox
            .collection_incoming
            .borrow()
            .iter()
            .map(|(_, cb)| Rc::clone(cb))
            .collect();
        if listeners.is_empty() {
            return Ok(());
        }
        let decode_err: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
        let err_slot = Rc::clone(&decode_err);
        let _guard = attach_inspector(
            &self.scope,
            InspectorHook {
                on_error: Some(Rc::new(move |msg, _| {
                    let mut slot = err_slot.borrow_mut();
                    if slot.is_none() {
                        *slot = Some(msg.to_owned());
                    }
                })),
                ..InspectorHook::default()
            },
        );
        for deliver in listeners {
            deliver(&patches);
        }
        if let Some(msg) = decode_err.borrow_mut().take() {
            return Err(msg);
        }
        Ok(())
    }

    /// Take the oldest coalesced `CollectionPatch[]` batch.
    #[wasm_bindgen(js_name = takeCollectionPatchBatch)]
    pub fn take_collection_patch_batch(&self) -> Option<String> {
        self.mailbox.collection_outgoing.borrow_mut().pop_front()
    }

    /// Drain all queued `CollectionPatch[]` batches in a single boundary crossing as a JSON
    /// array of batch arrays (`CollectionPatch[][]`), returning `undefined` when empty.
    #[wasm_bindgen(js_name = takeAllCollectionPatchBatches)]
    pub fn take_all_collection_patch_batches(&self) -> Option<String> {
        drain_json_batches(&self.mailbox.collection_outgoing)
    }

    /// Returns a JSON array snapshot of all live reactive graph nodes in the connected Rust scope.
    #[wasm_bindgen(js_name = inspectGraph)]
    pub fn inspect_graph(&self) -> String {
        serialize_graph_nodes(&self.scope.inspect_graph())
    }

    /// Open a rebaseable optimistic layer on the connected Rust scope.
    #[wasm_bindgen(js_name = beginOptimistic)]
    pub fn begin_optimistic(&self) -> WasmOptimisticLayer {
        WasmOptimisticLayer {
            scope: self.scope.clone(),
            layer: OptimisticLayer::new(&self.scope),
            mailbox: self.mailbox.clone(),
        }
    }

    /// Open a speculative STM draft on the connected Rust scope (`effective = false` reads
    /// committed base values; `effective = true` reads effective UI values).
    #[wasm_bindgen(js_name = beginDraft)]
    pub fn begin_draft(&self, effective: bool) -> WasmDraft {
        let base = if effective {
            DraftBase::Effective
        } else {
            DraftBase::Committed
        };
        WasmDraft {
            scope: self.scope.clone(),
            draft: Draft::with_base(&self.scope, base),
        }
    }

    /// Disconnects this peer from the Rust scope and clears queued batches and callbacks.
    pub fn disconnect(&mut self) {
        self.bridge.take();
        self.collection_bridges.borrow_mut().clear();
        self.mailbox.incoming.take();
        self.mailbox.collection_incoming.borrow_mut().clear();
        self.mailbox.outgoing.borrow_mut().clear();
        self.mailbox.collection_outgoing.borrow_mut().clear();
        self.mailbox.set_notify(None);
    }
}

/// JS-owned handle to a rebaseable Rust [`OptimisticLayer`] operating on keyed wire atoms.
///
/// Automatically reverts if freed while still active.
#[wasm_bindgen]
pub struct WasmOptimisticLayer {
    scope: Scope,
    layer: OptimisticLayer,
    mailbox: Mailbox,
}

#[wasm_bindgen]
impl WasmOptimisticLayer {
    /// Returns `true` while this optimistic layer is still active.
    pub fn active(&self) -> bool {
        self.layer.is_active()
    }

    /// Stage an optimistic replacement value (as JSON) for a registered keyed atom.
    #[wasm_bindgen(js_name = setKey)]
    pub fn set_key(&mut self, key: &str, json_value: &str) -> Result<(), String> {
        let wire = WireValue::from_json(json_value).map_err(|error| error.to_string())?;
        let Some((id, typed)) =
            decode_keyed_wire(&self.scope, key, &wire).map_err(|error| error.to_string())?
        else {
            return Err(format!("zwire-wasm: unknown keyed atom '{key}'"));
        };
        self.layer
            .set_raw(id, typed)
            .map_err(|error| error.to_string())
    }

    /// Stage a rebaseable functional optimistic update on a registered keyed atom.
    ///
    /// On every initial application and authoritative rebase, invokes `updater(prevJson)` in JS
    /// and decodes the returned JSON string back into the atom's typed value.
    #[wasm_bindgen(js_name = updateKey)]
    pub fn update_key(&mut self, key: &str, updater: js_sys::Function) -> Result<(), String> {
        let Some(id) = find_keyed_atom(&self.scope, key) else {
            return Err(format!("zwire-wasm: unknown keyed atom '{key}'"));
        };
        let weak_scope = self.scope.downgrade();
        let key_owned = key.to_owned();
        let func = Rc::new(updater);
        self.layer
            .update_raw(
                id,
                Rc::new(move |prev_any| {
                    let Some(sc) = weak_scope.upgrade() else {
                        return Rc::new(());
                    };
                    let Some(prev_wire) = encode_keyed_wire_ref(&sc, id, prev_any) else {
                        return Rc::new(());
                    };
                    let prev_json = prev_wire.to_json();
                    let next_js = match func.call1(&JsValue::NULL, &JsValue::from_str(&prev_json)) {
                        Ok(v) => v,
                        Err(_) => {
                            report_error(
                                &sc,
                                &format!("zwire-wasm: updateKey('{key_owned}') JS callback threw"),
                                zwire::core::ErrorSource::Effect,
                            );
                            return decode_keyed_wire(&sc, &key_owned, &prev_wire)
                                .ok()
                                .flatten()
                                .map_or_else(
                                    || Rc::new(()) as zwire::core::internal::AnyVal,
                                    |(_, v)| v,
                                );
                        }
                    };
                    let next_json = next_js.as_string().unwrap_or(prev_json);
                    match WireValue::from_json(&next_json)
                        .ok()
                        .and_then(|w| decode_keyed_wire(&sc, &key_owned, &w).ok().flatten())
                    {
                        Some((_, typed)) => typed,
                        None => {
                            report_error(
                                &sc,
                                &format!(
                                    "zwire-wasm: updateKey('{key_owned}') returned invalid JSON"
                                ),
                                zwire::core::ErrorSource::Effect,
                            );
                            decode_keyed_wire(&sc, &key_owned, &prev_wire)
                                .ok()
                                .flatten()
                                .map_or_else(
                                    || Rc::new(()) as zwire::core::internal::AnyVal,
                                    |(_, v)| v,
                                )
                        }
                    }
                }),
            )
            .map_err(|error| error.to_string())
    }

    /// Close the layer without applying a server update.
    pub fn settle(&mut self) {
        self.layer.settle();
    }

    /// Atomically close the layer and apply authoritative `StatePatch[]` JSON in one zero-flicker
    /// batch. Malformed or decode-failing patches roll back atomically.
    #[wasm_bindgen(js_name = settleWithPatches)]
    pub fn settle_with_patches(&mut self, json: &str) -> Result<(), String> {
        let patches = StatePatch::vec_from_json(json).map_err(|error| error.to_string())?;
        let scope = self.scope.clone();
        let mailbox = self.mailbox.clone();
        self.layer
            .try_settle(|| mailbox.deliver_state_patches(&scope, &patches))
    }

    /// Surgically revert only this layer's intents.
    pub fn revert(&mut self) {
        self.layer.revert();
    }
}

impl Drop for WasmOptimisticLayer {
    fn drop(&mut self) {
        if self.layer.is_active() {
            self.layer.revert();
        }
    }
}

/// JS-owned handle to a speculative Rust [`Draft`] with STM read-set verification over keyed
/// wire atoms.
#[wasm_bindgen]
pub struct WasmDraft {
    scope: Scope,
    draft: Draft,
}

#[wasm_bindgen]
impl WasmDraft {
    /// Returns `true` while this draft is open (neither committed nor discarded).
    pub fn open(&self) -> bool {
        self.draft.is_open()
    }

    /// Read the draft-visible JSON value of a registered keyed atom, recording it in the STM
    /// read-set. Returns `undefined` if `key` is not registered.
    #[wasm_bindgen(js_name = getKey)]
    pub fn get_key(&self, key: &str) -> Result<Option<String>, String> {
        let Some(id) = find_keyed_atom(&self.scope, key) else {
            return Ok(None);
        };
        let val = self.draft.get_raw(id).map_err(|error| error.to_string())?;
        Ok(encode_keyed_wire(&self.scope, id, &val).map(|wire| wire.to_json()))
    }

    /// Stage a JSON value write to a registered keyed atom inside this draft.
    #[wasm_bindgen(js_name = setKey)]
    pub fn set_key(&mut self, key: &str, json_value: &str) -> Result<(), String> {
        let wire = WireValue::from_json(json_value).map_err(|error| error.to_string())?;
        let Some((id, typed)) =
            decode_keyed_wire(&self.scope, key, &wire).map_err(|error| error.to_string())?
        else {
            return Err(format!("zwire-wasm: unknown keyed atom '{key}'"));
        };
        self.draft
            .set_raw(id, typed)
            .map_err(|error| error.to_string())
    }

    /// Commit staged writes atomically. When `verify_reads` is `true`, verifies that no read atom
    /// changed concurrently, returning an error on STM conflict.
    pub fn commit(&mut self, verify_reads: bool) -> Result<(), String> {
        let res = if verify_reads {
            self.draft.commit_verified()
        } else {
            self.draft.commit()
        };
        res.map_err(|error| error.to_string())
    }

    /// Discard staged writes and close this draft.
    pub fn discard(&mut self) {
        self.draft.discard();
    }
}

fn serialize_graph_nodes(nodes: &[GraphNodeInfo]) -> String {
    let arr: Vec<WireValue> = nodes
        .iter()
        .map(|n| {
            let mut m = BTreeMap::new();
            m.insert("id".to_owned(), u64::from(n.id.index()).to_wire());
            let kind = match n.kind {
                GraphNodeKind::Atom => "atom",
                GraphNodeKind::Computed => "computed",
                GraphNodeKind::Effect => "effect",
                GraphNodeKind::Subscription => "subscription",
            };
            m.insert("kind".to_owned(), WireValue::String(kind.to_owned()));
            if let Some(label) = &n.label {
                m.insert("label".to_owned(), WireValue::String(label.clone()));
            }
            let state = match n.state {
                GraphNodeState::Clean => "clean",
                GraphNodeState::Pending => "pending",
                GraphNodeState::Dirty => "dirty",
                GraphNodeState::Error => "error",
                GraphNodeState::Disposed => "disposed",
            };
            m.insert("state".to_owned(), WireValue::String(state.to_owned()));
            m.insert("version".to_owned(), n.version.to_wire());
            m.insert(
                "dependencies".to_owned(),
                WireValue::Array(
                    n.dependencies
                        .iter()
                        .map(|d| u64::from(d.index()).to_wire())
                        .collect(),
                ),
            );
            m.insert(
                "subscribers".to_owned(),
                WireValue::Array(
                    n.subscribers
                        .iter()
                        .map(|s| u64::from(s.index()).to_wire())
                        .collect(),
                ),
            );
            m.insert(
                "optimisticLayers".to_owned(),
                WireValue::Array(
                    n.optimistic_layers
                        .iter()
                        .map(|seq| (*seq).to_wire())
                        .collect(),
                ),
            );
            WireValue::Object(m)
        })
        .collect();
    WireValue::Array(arr).to_json()
}

type FrameListener = Rc<dyn Fn(&WireFrame)>;

#[derive(Clone)]
enum FrameDelivery {
    Notify(js_sys::Function),
    Sink(js_sys::Function),
}

#[derive(Clone, Default)]
struct FrameMailbox {
    outgoing: Rc<RefCell<VecDeque<String>>>,
    incoming: Rc<RefCell<Option<FrameListener>>>,
    delivery: Rc<RefCell<Option<FrameDelivery>>>,
}

impl FrameMailbox {
    fn push_frame(&self, json: String) {
        let delivery = self.delivery.borrow().clone();
        if let Some(FrameDelivery::Sink(cb)) = &delivery {
            let _ = cb.call1(&JsValue::NULL, &JsValue::from_str(&json));
            return;
        }
        {
            let mut q = self.outgoing.borrow_mut();
            if q.len() >= MAX_OUTGOING_BATCHES {
                q.pop_front();
            }
            q.push_back(json);
        }
        if let Some(FrameDelivery::Notify(cb)) = delivery {
            let _ = cb.call0(&JsValue::NULL);
        }
    }
}

impl WireFrameAdapter for FrameMailbox {
    fn send(&self, frame: &WireFrame) {
        self.push_frame(frame.to_json());
    }

    fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> zwire::core::CleanupFn {
        self.incoming.replace(Some(Rc::from(on_frame)));
        let slot = Rc::clone(&self.incoming);
        Box::new(move || {
            slot.take();
        })
    }
}

/// Wire Protocol v5 session bound to a Rust [`Scope`] for bidirectional `WireFrame` exchange
/// with JavaScript (`createWasmFrameAdapter` / `connectWasmSession`).
#[wasm_bindgen]
pub struct WasmWireSession {
    scope: Scope,
    mailbox: FrameMailbox,
    session: Option<WireSession>,
}

impl WasmWireSession {
    /// Connects a Rust [`Scope`] as a v5 `Server` session with a bounded [`ReplayLog`].
    pub fn connect_server(
        scope: &Scope,
        peer_id: impl Into<String>,
        replay_capacity: usize,
    ) -> Self {
        Self::connect_with_options(
            scope,
            WireSessionOptions::new()
                .role(WireSessionRole::Server)
                .peer_id(peer_id)
                .replay_log(ReplayLog::new(replay_capacity)),
        )
    }

    /// Connects a Rust [`Scope`] with custom [`WireSessionOptions`].
    pub fn connect_with_options(scope: &Scope, options: WireSessionOptions) -> Self {
        let mailbox = FrameMailbox::default();
        let session = create_wire_session(scope, mailbox.clone(), options);
        Self {
            scope: scope.clone(),
            mailbox,
            session: Some(session),
        }
    }
}

#[wasm_bindgen]
impl WasmWireSession {
    /// Applies a single inbound v5 `WireFrame` JSON string from JS.
    #[wasm_bindgen(js_name = applyFrame)]
    pub fn apply_frame(&self, json: &str) -> Result<(), String> {
        let frame = WireFrame::from_json(json).map_err(|e| e.to_string())?;
        let listener = self.mailbox.incoming.borrow().as_ref().cloned();
        if let Some(deliver) = listener {
            deliver(&frame);
        }
        Ok(())
    }

    /// Takes the oldest queued outbound v5 `WireFrame` JSON string.
    #[wasm_bindgen(js_name = takeFrame)]
    pub fn take_frame(&self) -> Option<String> {
        self.mailbox.outgoing.borrow_mut().pop_front()
    }

    /// Drains all queued outbound v5 `WireFrame` JSON strings as a JSON array in one crossing.
    #[wasm_bindgen(js_name = takeAllFrames)]
    pub fn take_all_frames(&self) -> Option<String> {
        drain_json_batches(&self.mailbox.outgoing)
    }

    /// Delivers new outbound v5 `WireFrame` JSON strings directly to `callback(json)`.
    #[wasm_bindgen(js_name = setFrameSink)]
    pub fn set_frame_sink(&self, callback: Option<js_sys::Function>) {
        self.mailbox
            .delivery
            .replace(callback.map(FrameDelivery::Sink));
    }

    /// Registers or clears a notification callback invoked when outbound v5 frames are queued.
    #[wasm_bindgen(js_name = setNotify)]
    pub fn set_notify(&self, callback: Option<js_sys::Function>) {
        self.mailbox
            .delivery
            .replace(callback.map(FrameDelivery::Notify));
    }

    /// Sends a v5 `hello` handshake frame.
    pub fn handshake(&self, after_seq: Option<u64>) {
        if let Some(s) = &self.session {
            s.handshake(after_seq);
        }
    }

    /// Sends an explicit v5 `resume` frame.
    pub fn resume(&self, after_seq: Option<u64>) {
        if let Some(s) = &self.session {
            s.resume(after_seq);
        }
    }

    /// Sends a v5 `ping` frame stamped with `now_ms`.
    pub fn ping(&self, now_ms: u64) {
        if let Some(s) = &self.session {
            s.ping(now_ms);
        }
    }

    /// Sends a full v5 `snapshot` frame.
    #[wasm_bindgen(js_name = sendSnapshot)]
    pub fn send_snapshot(&self) {
        if let Some(s) = &self.session {
            s.send_snapshot();
        }
    }

    /// Returns the current session state (`"idle"`, `"handshaking"`, `"ready"`, `"resuming"`, `"closed"`).
    pub fn state(&self) -> String {
        let st = self
            .session
            .as_ref()
            .map_or(WireSessionState::Closed, WireSession::state);
        match st {
            WireSessionState::Idle => "idle",
            WireSessionState::Handshaking => "handshaking",
            WireSessionState::Ready => "ready",
            WireSessionState::Resuming => "resuming",
            WireSessionState::Closed => "closed",
        }
        .to_owned()
    }

    /// Returns the last contiguously applied LSN as a decimal string (lossless u64).
    #[wasm_bindgen(js_name = lastAppliedSeq)]
    pub fn last_applied_seq(&self) -> String {
        self.session
            .as_ref()
            .map_or(0, WireSession::last_applied_seq)
            .to_string()
    }

    /// Returns a JSON array snapshot of all live reactive graph nodes in this session's Rust scope.
    #[wasm_bindgen(js_name = inspectGraph)]
    pub fn inspect_graph(&self) -> String {
        serialize_graph_nodes(&self.scope.inspect_graph())
    }

    /// Disconnects this v5 session and clears queued frames and callbacks.
    pub fn disconnect(&mut self) {
        self.session.take();
        self.mailbox.incoming.take();
        self.mailbox.outgoing.borrow_mut().clear();
        self.mailbox.delivery.replace(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zwire::prelude::{AtomOptions, ComputedOptions};

    #[test]
    fn serialize_graph_nodes_emits_valid_json_with_labels() {
        let scope = Scope::new();
        let count = scope.atom_with(1_i64, AtomOptions::new().label("count \"a\""));
        let doubled = scope.computed_with(
            move |ctx, _prev| ctx.get(count) * 2,
            ComputedOptions::new().label("doubled"),
        );
        assert_eq!(scope.get(doubled), 2);

        let json = serialize_graph_nodes(&scope.inspect_graph());
        let parsed = WireValue::from_json(&json).expect("valid json");
        let WireValue::Array(items) = parsed else {
            panic!("expected array");
        };
        assert!(items.len() >= 2);
        let has_count = items.iter().any(|v| {
            matches!(
                v,
                WireValue::Object(map)
                    if map.get("kind") == Some(&WireValue::String("atom".to_owned()))
                    && map.get("label") == Some(&WireValue::String("count \"a\"".to_owned()))
            )
        });
        assert!(has_count);
    }
}
