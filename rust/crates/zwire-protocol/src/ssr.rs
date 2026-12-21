use alloc::borrow::ToOwned;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::rc::Rc;
use alloc::string::String;
use core::any::Any;
use core::cell::RefCell;

use zwire_core::internal::{
    AnyVal, delete_hydrated_key, find_keyed_atom, get_committed_val, get_or_init_scope_ext,
    is_node_alive, keyed_atoms, register_keyed_atom, report_error, with_hydrating,
    write_atom_base_raw,
};
use zwire_core::{Atom, ErrorSource, NodeId, Scope};

use crate::wire::{JsonError, WireCodec, WireError, WireValue};

/// Deterministic JSON-compatible hydration payload (`Record<string, unknown>` in `@zwire/core/protocol`).
pub type HydratedState = BTreeMap<String, WireValue>;

type EncodeFn = Rc<dyn Fn(&dyn Any) -> WireValue>;
type DecodeFn = Rc<dyn Fn(&WireValue) -> Result<AnyVal, WireError>>;

pub(crate) struct WireRegistry {
    encoders: RefCell<BTreeMap<NodeId, EncodeFn>>,
    decoders: RefCell<BTreeMap<NodeId, DecodeFn>>,
    pending_wire: RefCell<BTreeMap<String, WireValue>>,
    tombstones: RefCell<BTreeSet<String>>,
}

impl WireRegistry {
    pub(crate) fn for_scope(scope: &Scope) -> Rc<Self> {
        get_or_init_scope_ext(scope, || Self {
            encoders: RefCell::new(BTreeMap::new()),
            decoders: RefCell::new(BTreeMap::new()),
            pending_wire: RefCell::new(BTreeMap::new()),
            tombstones: RefCell::new(BTreeSet::new()),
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

    pub(crate) fn mark_tombstone(&self, key: String) {
        self.pending_wire.borrow_mut().remove(&key);
        self.tombstones.borrow_mut().insert(key);
    }

    pub(crate) fn clear_tombstone(&self, key: &str) {
        self.tombstones.borrow_mut().remove(key);
    }

    pub(crate) fn is_tombstone(&self, key: &str) -> bool {
        self.tombstones.borrow().contains(key)
    }

    pub(crate) fn get_pending(&self, key: &str) -> Option<WireValue> {
        self.pending_wire.borrow().get(key).cloned()
    }
}

/// Marks `key` as deleted (tombstoned) in `scope` and clears any pending hydrated value.
///
/// Unlike setting a key to `WireValue::Null`, tombstoned keys are omitted from [`dehydrate`]
/// until a subsequent [`hydrate`] or committed write resurrects them.
pub fn delete_keyed(scope: &Scope, key: &str) {
    let reg = WireRegistry::for_scope(scope);
    delete_hydrated_key(scope, key);
    reg.mark_tombstone(key.to_owned());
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
