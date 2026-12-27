use alloc::borrow::ToOwned;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::cell::RefCell;

use zwire_core::internal::{
    AnyVal, ScopeInstrumentation, delete_hydrated_key, find_atom_key, find_keyed_atom,
    get_committed_val, get_committed_ver, get_or_init_scope_ext, is_node_alive, keyed_atoms,
    register_instrumentation, register_keyed_atom, report_error, with_hydrating,
    write_atom_base_raw,
};
use zwire_core::{Atom, ErrorSource, HookGuard, NodeId, Scope};

use crate::wire::{JsonError, WireCodec, WireError, WireValue};

/// Deterministic JSON-compatible hydration payload (`Record<string, unknown>` in `@zwire/core/protocol`).
pub type HydratedState = BTreeMap<String, WireValue>;

type EncodeFn = Rc<dyn Fn(&dyn Any) -> WireValue>;
type DecodeFn = Rc<dyn Fn(&WireValue) -> Result<AnyVal, WireError>>;

pub(crate) struct WireRegistry {
    encoders: RefCell<BTreeMap<NodeId, EncodeFn>>,
    decoders: RefCell<BTreeMap<NodeId, DecodeFn>>,
    pending_wire: RefCell<BTreeMap<String, WireValue>>,
    /// Deleted keys, each with its atom and the committed version of that when it was deleted.
    tombstones: RefCell<BTreeMap<String, Option<(NodeId, u64)>>>,
    /// Looks for writes that end a deletion. Attached only while there are tombstones.
    tombstone_watch: RefCell<Option<HookGuard>>,
}

impl WireRegistry {
    pub(crate) fn for_scope(scope: &Scope) -> Rc<Self> {
        get_or_init_scope_ext(scope, || Self {
            encoders: RefCell::new(BTreeMap::new()),
            decoders: RefCell::new(BTreeMap::new()),
            pending_wire: RefCell::new(BTreeMap::new()),
            tombstones: RefCell::new(BTreeMap::new()),
            tombstone_watch: RefCell::new(None),
        })
    }

    pub(crate) fn register_codec<T: WireCodec>(&self, id: NodeId) {
        self.encoders.borrow_mut().insert(
            id,
            Rc::new(|any: &dyn Any| {
                any.downcast_ref::<T>()
                    .map_or(WireValue::Null, WireCodec::to_wire)
            }),
        );
        self.decoders.borrow_mut().insert(
            id,
            Rc::new(|wire: &WireValue| {
                let typed = T::from_wire(wire)?;
                let val: AnyVal = Rc::new(typed);
                Ok(val)
            }),
        );
    }

    pub(crate) fn encode(&self, id: NodeId, val: &AnyVal) -> Option<WireValue> {
        self.encode_ref(id, &**val)
    }

    pub(crate) fn encode_ref(&self, id: NodeId, val: &dyn Any) -> Option<WireValue> {
        let enc = self.encoders.borrow().get(&id).map(Rc::clone)?;
        Some(enc(val))
    }

    pub(crate) fn decode(&self, id: NodeId, wire: &WireValue) -> Result<Option<AnyVal>, WireError> {
        let Some(dec) = self.decoders.borrow().get(&id).map(Rc::clone) else {
            return Ok(None);
        };
        dec(wire).map(Some)
    }

    pub(crate) fn prune_disposed(&self, scope: &Scope) {
        self.encoders
            .borrow_mut()
            .retain(|&id, _| is_node_alive(scope, id));
        self.decoders
            .borrow_mut()
            .retain(|&id, _| is_node_alive(scope, id));
    }

    pub(crate) fn take_pending(&self, key: &str) -> Option<WireValue> {
        self.pending_wire.borrow_mut().remove(key)
    }

    pub(crate) fn put_pending(&self, key: String, val: WireValue) {
        self.pending_wire.borrow_mut().insert(key, val);
    }

    pub(crate) fn remove_pending(&self, key: &str) {
        self.pending_wire.borrow_mut().remove(key);
    }

    pub(crate) fn mark_tombstone(&self, scope: &Scope, key: String) {
        self.pending_wire.borrow_mut().remove(&key);
        let deleted_at = find_keyed_atom(scope, &key).and_then(|id| committed_at(scope, id));
        self.tombstones.borrow_mut().insert(key, deleted_at);
        if self.tombstone_watch.borrow().is_some() {
            return;
        }
        let weak = scope.downgrade();
        let watch = register_instrumentation(
            scope,
            ScopeInstrumentation {
                on_write: Some(Rc::new(move |id, _, _, _| {
                    if let Some(scope) = weak.upgrade() {
                        Self::for_scope(&scope).revive_written(&scope, id);
                    }
                })),
                ..ScopeInstrumentation::default()
            },
        );
        self.tombstone_watch.replace(Some(watch));
    }

    /// Ends the deletion of the key of `id` after a committed write. A write that was made before
    /// the deletion can be announced after it, at the end of a settlement, and does not count.
    fn revive_written(&self, scope: &Scope, id: NodeId) {
        let Some(key) = find_atom_key(scope, id) else {
            return;
        };
        let deleted_at = self.tombstones.borrow().get(&key).copied();
        if deleted_at.is_some_and(|at| at != committed_at(scope, id)) {
            self.clear_tombstone(&key);
        }
    }

    pub(crate) fn clear_tombstone(&self, key: &str) {
        let last = {
            let mut tombstones = self.tombstones.borrow_mut();
            tombstones.remove(key).is_some() && tombstones.is_empty()
        };
        if last {
            drop(self.tombstone_watch.take());
        }
    }

    pub(crate) fn is_tombstone(&self, key: &str) -> bool {
        self.tombstones.borrow().contains_key(key)
    }

    /// Hydrated values of keys that nobody has registered yet.
    pub(crate) fn all_pending(&self) -> HydratedState {
        self.pending_wire.borrow().clone()
    }

    /// Keys that are deleted.
    pub(crate) fn deleted(&self) -> Vec<String> {
        self.tombstones.borrow().keys().cloned().collect()
    }

    pub(crate) fn get_pending(&self, key: &str) -> Option<WireValue> {
        self.pending_wire.borrow().get(key).cloned()
    }
}

fn committed_at(scope: &Scope, id: NodeId) -> Option<(NodeId, u64)> {
    Some((id, get_committed_ver(scope, id).ok()?))
}

/// Marks `key` as deleted (tombstoned) in `scope` and clears any pending hydrated value.
///
/// Unlike setting a key to `WireValue::Null`, tombstoned keys are omitted from [`dehydrate`]
/// until a subsequent [`hydrate`] or committed write resurrects them. The atom keeps its value, so
/// writing that same value again changes nothing and leaves the key deleted.
pub fn delete_keyed(scope: &Scope, key: &str) {
    let reg = WireRegistry::for_scope(scope);
    delete_hydrated_key(scope, key);
    reg.mark_tombstone(scope, key.to_owned());
}

/// Creates a keyed, hydratable [`Atom<T>`] bound to `key` inside `scope`.
///
/// If [`hydrate`] was already called with a payload containing `key`, the buffered value is
/// immediately decoded and consumed (delete-on-consume), overriding `initial`.
pub fn hydratable<T: WireCodec + PartialEq + 'static>(
    scope: &Scope,
    key: impl Into<String>,
    initial: T,
) -> Atom<T> {
    let key = key.into();
    let reg = WireRegistry::for_scope(scope);
    let init_val = match reg.take_pending(&key) {
        Some(wire) => match T::from_wire(&wire) {
            Ok(decoded) => decoded,
            Err(err) => {
                report_error(
                    scope,
                    &format!("zwire-protocol: hydration decode error for key '{key}': {err}"),
                    ErrorSource::Effect,
                );
                initial
            }
        },
        None => initial,
    };
    let atom = scope.atom(init_val);
    reg.prune_disposed(scope);
    reg.register_codec::<T>(atom.id());
    register_keyed_atom(scope, &key, atom.id());
    atom
}

/// Registers an existing [`Atom<T>`] under `key` for hydration and sync protocols.
pub fn register_hydratable<T: WireCodec + 'static>(
    scope: &Scope,
    atom: Atom<T>,
    key: impl Into<String>,
) {
    if get_committed_val(scope, atom.id()).is_err() {
        return;
    }
    let key = key.into();
    let reg = WireRegistry::for_scope(scope);
    reg.prune_disposed(scope);
    reg.register_codec::<T>(atom.id());
    if let Some(wire) = reg.take_pending(&key) {
        match T::from_wire(&wire) {
            Ok(decoded) => {
                with_hydrating(scope, || {
                    write_atom_base_raw(scope, atom.id(), Rc::new(decoded));
                });
            }
            Err(err) => {
                report_error(
                    scope,
                    &format!("zwire-protocol: hydration decode error for key '{key}': {err}"),
                    ErrorSource::Effect,
                );
            }
        }
    }
    register_keyed_atom(scope, &key, atom.id());
}

/// Serializes all keyed atoms' committed base values into a deterministic [`HydratedState`] map
/// wire-compatible with `@zwire/core/protocol`'s `dehydrate()`.
pub fn dehydrate(scope: &Scope) -> HydratedState {
    let reg = WireRegistry::for_scope(scope);
    reg.prune_disposed(scope);
    let mut out = HydratedState::new();
    for (key, id) in keyed_atoms(scope) {
        if reg.is_tombstone(&key) {
            continue;
        }
        if let Ok(committed) = get_committed_val(scope, id)
            && let Some(wire) = reg.encode(id, &committed)
        {
            out.insert(key, wire);
        }
    }
    out
}

/// Serializes [`dehydrate`] directly into compact JSON compatible with `@zwire/core/protocol`.
pub fn dehydrate_json(scope: &Scope) -> String {
    WireValue::Object(dehydrate(scope)).to_json()
}

/// Hydrates `scope` from a [`HydratedState`] snapshot inside a single batch.
///
/// Keys whose atoms are already registered update their committed base immediately (auto-rebasing
/// any active optimistic layers). Unregistered keys are buffered out-of-order until
/// [`hydratable`] registers them.
pub fn hydrate(scope: &Scope, state: HydratedState) {
    let reg = WireRegistry::for_scope(scope);
    scope.batch(|| {
        with_hydrating(scope, || {
            for (key, wire) in state {
                reg.clear_tombstone(&key);
                if let Some(id) = find_keyed_atom(scope, &key) {
                    reg.remove_pending(&key);
                    delete_hydrated_key(scope, &key);
                    match reg.decode(id, &wire) {
                        Ok(Some(typed_val)) => write_atom_base_raw(scope, id, typed_val),
                        Ok(None) => {}
                        Err(err) => {
                            report_error(
                                scope,
                                &format!(
                                    "zwire-protocol: hydration decode error for key '{key}': {err}"
                                ),
                                ErrorSource::Effect,
                            );
                        }
                    }
                } else {
                    reg.put_pending(key, wire);
                }
            }
        });
    });
}

/// Parses a JSON object produced by `@zwire/core/protocol` (or [`dehydrate_json`]) and hydrates
/// `scope`.
pub fn hydrate_json(scope: &Scope, json: &str) -> Result<(), JsonError> {
    let parsed = WireValue::from_json(json)?;
    match parsed {
        WireValue::Object(map) => {
            hydrate(scope, map);
            Ok(())
        }
        _ => Err(JsonError {
            offset: 0,
            message: "hydrated state JSON must be an object".to_owned(),
        }),
    }
}

/// Decodes a [`WireValue`] using the registered [`WireCodec`] for keyed atom `key` in `scope`.
///
/// Returns `Ok(None)` when `key` is not registered in `scope` or has no registered wire codec.
pub fn decode_keyed_wire(
    scope: &Scope,
    key: &str,
    wire: &WireValue,
) -> Result<Option<(NodeId, AnyVal)>, WireError> {
    let Some(id) = find_keyed_atom(scope, key) else {
        return Ok(None);
    };
    let reg = WireRegistry::for_scope(scope);
    reg.decode(id, wire).map(|opt| opt.map(|val| (id, val)))
}

/// Encodes a type-erased atom value `val` using the registered [`WireCodec`] for `id` in `scope`.
///
/// Returns `None` if `id` has no registered wire codec.
pub fn encode_keyed_wire(scope: &Scope, id: NodeId, val: &AnyVal) -> Option<WireValue> {
    WireRegistry::for_scope(scope).encode(id, val)
}

/// Encodes a borrowed `&dyn Any` atom value using the registered [`WireCodec`] for `id` in `scope`.
///
/// Returns `None` if `id` has no registered wire codec.
pub fn encode_keyed_wire_ref(scope: &Scope, id: NodeId, val: &dyn Any) -> Option<WireValue> {
    WireRegistry::for_scope(scope).encode_ref(id, val)
}
