//! Bind a Rust application's scope to a JavaScript peer over the zwire JSON protocol.
#![forbid(unsafe_code)]

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;
use wasm_bindgen::prelude::*;
use zwire::prelude::*;

type Listener = Rc<dyn Fn(&[StatePatch])>;

const MAX_OUTGOING_BATCHES: usize = 1024;

#[derive(Clone, Default)]
struct Mailbox {
    outgoing: Rc<RefCell<VecDeque<String>>>,
    incoming: Rc<RefCell<Option<Listener>>>,
}

impl SyncAdapter for Mailbox {
    fn push(&self, patches: &[StatePatch]) {
        let mut queue = self.outgoing.borrow_mut();
        if queue.len() >= MAX_OUTGOING_BATCHES {
            queue.pop_front();
        }
        queue.push_back(StatePatch::slice_to_json(patches));
    }

    fn subscribe(&self, callback: Box<dyn Fn(&[StatePatch])>) -> Box<dyn FnOnce()> {
        self.incoming.replace(Some(Rc::from(callback)));
        let slot = Rc::clone(&self.incoming);
        Box::new(move || {
            slot.take();
        })
    }
}

/// A JS-owned connection. Generated bindings expose `free()` to disconnect immediately.
#[wasm_bindgen]
pub struct WireScope {
    scope: Scope,
    mailbox: Mailbox,
    bridge: Option<SyncBridge>,
}

impl WireScope {
    /// Connect an existing Rust scope, including its keyed domain state and active layers.
    /// Supply a unique namespace for the lifetime of this connection.
    pub fn connect(scope: &Scope, peer: String) -> Self {
        let mailbox = Mailbox::default();
        let sequence = Cell::new(0_u64);
        let options = SyncBridgeOptions::new().create_tx_id(move || {
            let next = sequence.get() + 1;
            sequence.set(next);
            format!("{peer}:{next}")
        });
        let bridge = create_sync_bridge(scope, mailbox.clone(), options);
        Self {
            scope: scope.clone(),
            mailbox,
            bridge: Some(bridge),
        }
    }
}

#[wasm_bindgen]
impl WireScope {
    /// Read committed state as a JSON object, including lossless 64-bit encodings.
    pub fn snapshot(&self) -> String {
        dehydrate_json(&self.scope)
    }

    /// Apply a complete batch from JS. Malformed JSON leaves the scope untouched.
    #[wasm_bindgen(js_name = applyPatches)]
    pub fn apply_patches(&self, json: &str) -> Result<(), String> {
        let patches = StatePatch::vec_from_json(json).map_err(|error| error.to_string())?;
        let listener = self.mailbox.incoming.borrow().as_ref().cloned();
        if let Some(deliver) = listener {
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
            deliver(&patches);
            if let Some(msg) = decode_err.borrow_mut().take() {
                return Err(msg);
            }
        }
        Ok(())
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

    /// Disconnects this peer from the Rust scope and clears queued batches immediately.
    pub fn disconnect(&mut self) {
        self.bridge.take();
        self.mailbox.incoming.take();
        self.mailbox.outgoing.borrow_mut().clear();
    }
}
