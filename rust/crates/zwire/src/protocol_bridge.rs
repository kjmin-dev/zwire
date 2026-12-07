//! Ergonomic glue between `zwire-tx` optimistic layers and `zwire-protocol` v5 sessions,
//! preserving the strict 2-tier star topology (`zwire-protocol` never depends on `zwire-tx`).

use alloc::string::String;

use zwire_protocol::{SettlementCallbacks, WireSession};
use zwire_tx::OptimisticLayer;

/// Binds an active [`OptimisticLayer`] to an in-flight v5 `tx_id` on `session`.
///
/// - On `WireFrame::Ack`, atomically settles the layer via [`OptimisticLayer::settle_with`],
///   applying any authoritative `ack.patches` inside the same zero-flicker batch.
/// - On `WireFrame::Nack`, reverts the layer via [`OptimisticLayer::revert`].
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
