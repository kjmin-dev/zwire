//! Ergonomic glue between `zwire-tx` / `zwire::store` and `zwire-protocol` v5 sessions,
//! preserving the strict 2-tier star topology (`zwire-protocol` never depends on `zwire-tx`).

use alloc::string::String;
use alloc::vec::Vec;

use zwire_protocol::{PatchOp, StatePatch, WireCodec, WireError};
#[cfg(feature = "tx")]
use zwire_protocol::{SettlementCallbacks, WireSession};
#[cfg(feature = "tx")]
use zwire_tx::OptimisticLayer;

use crate::store::MapStore;

/// Binds an active [`OptimisticLayer`] to an in-flight v5 `tx_id` on `session`.
///
/// - On `WireFrame::Ack`, atomically settles the layer via [`OptimisticLayer::settle_with`],
///   applying any authoritative `ack.patches` inside the same zero-flicker batch.
/// - On `WireFrame::Nack`, reverts the layer via [`OptimisticLayer::revert`].
#[cfg(feature = "tx")]
pub fn bind_optimistic_layer(
    session: &WireSession,
    tx_id: impl Into<String>,
    layer: OptimisticLayer,
) {
    let settle_cell = alloc::rc::Rc::new(core::cell::RefCell::new(Some(layer)));
    let revert_cell = alloc::rc::Rc::clone(&settle_cell);
    let callbacks = SettlementCallbacks::new(
        move |apply_server| {
            if let Some(mut l) = settle_cell.borrow_mut().take() {
                l.settle_with(apply_server);
            }
        },
        move || {
            if let Some(mut l) = revert_cell.borrow_mut().take() {
                l.revert();
            }
        },
    );
    session.bind_settlement(tx_id, callbacks);
}

/// Applies an inbound [`StatePatch`] (`set`, `delete`, or `fields`) directly to a
/// [`MapStore<String, V>`] without waking subscribers of untouched fields.
pub fn apply_map_store_patch<V: WireCodec + Clone + PartialEq + 'static>(
    store: &MapStore<String, V>,
    patch: &StatePatch,
) -> Result<(), WireError> {
    match patch.op {
        PatchOp::Fields => {
            for dk in &patch.deletes {
                store.delete_key(dk);
            }
            for (fk, fv) in &patch.fields {
                let decoded = V::from_wire(fv)?;
                store.set_key(fk.clone(), decoded);
            }
        }
        PatchOp::Delete => {
            let existing: Vec<String> = store.snapshot().into_keys().collect();
            for k in existing {
                store.delete_key(&k);
            }
        }
        PatchOp::Set => {
            let obj = patch
                .value
                .as_object()
                .ok_or(WireError::TypeMismatch { expected: "Object" })?;
            let existing: Vec<String> = store.snapshot().into_keys().collect();
            for k in existing {
                if !obj.contains_key(&k) {
                    store.delete_key(&k);
                }
            }
            for (fk, fv) in obj {
                let decoded = V::from_wire(fv)?;
                store.set_key(fk.clone(), decoded);
            }
        }
    }
    Ok(())
}

/// Binds an active [`zwire_tx::SyncOptimisticLayer`] to an in-flight v5 `tx_id` on a
/// [`zwire_protocol::SyncWireSession`].
#[cfg(all(feature = "sync", feature = "tx", feature = "protocol"))]
pub fn bind_sync_optimistic_layer(
    session: &zwire_protocol::SyncWireSession,
    tx_id: impl Into<String>,
    layer: zwire_tx::SyncOptimisticLayer,
) {
    let settle_cell = alloc::sync::Arc::new(std::sync::Mutex::new(Some(layer)));
    let revert_cell = alloc::sync::Arc::clone(&settle_cell);
    let callbacks = zwire_protocol::SyncSettlementCallbacks::new(
        move |apply_server| {
            let taken = settle_cell
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(mut l) = taken {
                l.settle();
                apply_server();
            }
        },
        move || {
            let taken = revert_cell
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(mut l) = taken {
                l.revert();
            }
        },
    );
    session.bind_settlement(tx_id, callbacks);
}

/// Applies an inbound [`StatePatch`] (`set`, `delete`, or `fields`) directly to a
/// [`crate::store::SyncMapStore<String, V>`] without waking subscribers of untouched fields.
#[cfg(all(feature = "sync", feature = "protocol"))]
pub fn apply_sync_map_store_patch<V: WireCodec + Clone + PartialEq + Send + Sync + 'static>(
    store: &crate::store::SyncMapStore<String, V>,
    patch: &StatePatch,
) -> Result<(), WireError> {
    match patch.op {
        PatchOp::Fields => {
            for dk in &patch.deletes {
                store.delete_key(dk);
            }
            for (fk, fv) in &patch.fields {
                let decoded = V::from_wire(fv)?;
                store.set_key(fk.clone(), decoded);
            }
        }
        PatchOp::Delete => {
            let existing: Vec<String> = store.snapshot().into_keys().collect();
            for k in existing {
                store.delete_key(&k);
            }
        }
        PatchOp::Set => {
            let obj = patch
                .value
                .as_object()
                .ok_or(WireError::TypeMismatch { expected: "Object" })?;
            let existing: Vec<String> = store.snapshot().into_keys().collect();
            for k in existing {
                if !obj.contains_key(&k) {
                    store.delete_key(&k);
                }
            }
            for (fk, fv) in obj {
                let decoded = V::from_wire(fv)?;
                store.set_key(fk.clone(), decoded);
            }
        }
    }
    Ok(())
}
