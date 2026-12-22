//! Bridges leave a peer with the latest value, whichever order they observe the commits in.
#![cfg(feature = "sync")]

use core::cell::{Cell, RefCell};
use core::sync::atomic::{AtomicBool, Ordering};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread;

use zwire::core::{CleanupFn, SyncCleanupFn};
use zwire::prelude::*;

type Fields = BTreeMap<String, i64>;

fn fields(values: &[(&str, i64)]) -> Fields {
    values.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

/// Applies patches the way a peer does.
fn merge(peer: &mut WireValue, patch: &StatePatch) {
    if patch.op != PatchOp::Fields {
        *peer = patch.value.clone();
        return;
    }
    let mut object = peer.as_object().cloned().unwrap_or_default();
    object.retain(|name, _| !patch.deletes.contains(name));
    object.extend(patch.fields.clone());
    *peer = WireValue::Object(object);
}

/// The value of one key as a peer has it, for every kind of bridge.
#[derive(Clone, Default)]
struct Peer(Arc<Mutex<Option<WireValue>>>);

impl Peer {
    fn receive(&self, patches: &[StatePatch]) {
        let mut value = self.0.lock().unwrap();
        for patch in patches {
            merge(value.get_or_insert(WireValue::Null), patch);
        }
    }

    fn receive_frame(&self, frame: &WireFrame) {
        if let WireFrame::Patch { patches, .. } = frame {
            self.receive(patches);
        }
    }

    fn assert_has<T: WireCodec>(&self, value: &T, case: &str) {
        assert_eq!(*self.0.lock().unwrap(), Some(value.to_wire()), "{case}");
    }
}

impl ThreadSyncAdapter for Peer {
    fn push(&self, patches: &[StatePatch]) {
        self.receive(patches);
    }
    fn subscribe(&self, _: Arc<dyn Fn(&[StatePatch]) + Send + Sync>) -> SyncCleanupFn {
        Box::new(|| {})
    }
}

impl SyncWireFrameAdapter for Peer {
    fn send(&self, frame: &WireFrame) {
        self.receive_frame(frame);
    }
    fn subscribe(&self, _: Arc<dyn Fn(&WireFrame) + Send + Sync>) -> SyncCleanupFn {
        Box::new(|| {})
    }
}

impl SyncAdapter for Peer {
    fn push(&self, patches: &[StatePatch]) {
        self.receive(patches);
    }
    fn subscribe(&self, _: Box<dyn Fn(&[StatePatch])>) -> CleanupFn {
        Box::new(|| {})
    }
}

impl WireFrameAdapter for Peer {
    fn send(&self, frame: &WireFrame) {
        self.receive_frame(frame);
    }
    fn subscribe(&self, _: Box<dyn Fn(&WireFrame)>) -> CleanupFn {
        Box::new(|| {})
    }
}

/// Connects a session if `session` is set, or else a plain bridge.
fn connect_sync(
    scope: &SyncScope,
    peer: &Peer,
    session: bool,
    field_deltas: bool,
) -> (Option<SyncWireSession>, Option<ThreadSyncBridge>) {
    let peer = peer.clone();
    if session {
        let options = SyncWireSessionOptions::new().role(WireSessionRole::Server);
        let options = options.field_deltas(field_deltas);
        (Some(create_sync_wire_session(scope, peer, options)), None)
    } else {
        let options = ThreadSyncBridgeOptions::new().field_deltas(field_deltas);
        (
            None,
            Some(create_thread_sync_bridge_with(scope, peer, options)),
        )
    }
}

const MODES: [(bool, bool); 4] = [(false, false), (false, true), (true, false), (true, true)];

#[test]
fn a_peer_ends_with_the_last_commit_even_if_it_is_observed_first() {
    for (session, field_deltas) in MODES {
        let case = format!("session: {session}, field deltas: {field_deltas}");
        let scope = SyncScope::new();
        let start = fields(&[("a", 0), ("b", 0), ("c", 0)]);
        let doc = sync_hydratable(&scope, "doc", start.clone());
        let (paused, go_on) = (AtomicBool::new(false), Arc::new(AtomicBool::new(false)));
        let (paused, resume) = (Arc::new(paused), Arc::clone(&go_on));
        let (is_paused, first) = (Arc::clone(&paused), AtomicBool::new(true));
        // Registered before the bridge, so it holds up the first commit's event.
        let _delay = scope.observe_commits(move |_| {
            if first.swap(false, Ordering::SeqCst) {
                is_paused.store(true, Ordering::SeqCst);
                while !resume.load(Ordering::SeqCst) {
                    thread::yield_now();
                }
            }
        });
        let peer = Peer(Arc::new(Mutex::new(Some(start.to_wire()))));
        let _bridge = connect_sync(&scope, &peer, session, field_deltas);
        thread::scope(|s| {
            s.spawn(|| scope.set(doc, fields(&[("a", 1), ("b", 1), ("c", 0)])));
            while !paused.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            scope.set(doc, fields(&[("a", 2), ("b", 1)]));
            go_on.store(true, Ordering::SeqCst);
        });
        peer.assert_has(&scope.get(doc), &case);
    }
}

#[test]
fn a_batch_that_another_thread_interrupts_sends_the_last_value_of_each_field() {
    for (session, field_deltas) in MODES {
        let case = format!("session: {session}, field deltas: {field_deltas}");
        let scope = SyncScope::new();
        let start = fields(&[("a", 0), ("b", 0)]);
        let doc = sync_hydratable(&scope, "doc", start.clone());
        let peer = Peer(Arc::new(Mutex::new(Some(start.to_wire()))));
        let _bridge = connect_sync(&scope, &peer, session, field_deltas);
        scope.batch(|| {
            scope.set(doc, fields(&[("a", 1), ("b", 0)]));
            thread::scope(|s| {
                s.spawn(|| scope.set(doc, fields(&[("a", 2), ("b", 0)])));
            });
            scope.set(doc, fields(&[("a", 2), ("b", 3)]));
        });
        peer.assert_has(&scope.get(doc), &case);
    }
}

#[test]
fn a_write_made_while_another_is_observed_is_the_one_a_peer_keeps() {
    for (session, field_deltas) in MODES {
        let case = format!("session: {session}, field deltas: {field_deltas}");
        let start = fields(&[("a", 0), ("b", 0), ("c", 0)]);
        let peer = || Peer(Arc::new(Mutex::new(Some(start.to_wire()))));
        let reply = || fields(&[("a", 1), ("b", 2)]);

        let scope = Scope::new();
        let doc = hydratable(&scope, "doc", start.clone());
        let weak = scope.downgrade();
        let replied = Cell::new(false);
        // Registered before the bridge, so its write is announced before the one it reacts to.
        let hook = InspectorHook {
            on_write: Some(Rc::new(move |_: &_| {
                if !replied.replace(true) {
                    weak.upgrade().unwrap().set(doc, reply());
                }
            })),
            ..InspectorHook::default()
        };
        let _hook = attach_inspector(&scope, hook);
        let local = peer();
        let bridges = RefCell::new((None, None));
        if session {
            let options = WireSessionOptions::new().role(WireSessionRole::Server);
            let options = options.field_deltas(field_deltas);
            bridges.borrow_mut().0 = Some(create_wire_session(&scope, local.clone(), options));
        } else {
            let options = SyncBridgeOptions::new().field_deltas(field_deltas);
            bridges.borrow_mut().1 = Some(create_sync_bridge(&scope, local.clone(), options));
        }
        scope.set(doc, fields(&[("a", 1), ("b", 1), ("c", 1)]));
        assert_eq!(scope.get(doc), reply());
        local.assert_has(&reply(), &format!("local, {case}"));

        let scope = SyncScope::new();
        let doc = sync_hydratable(&scope, "doc", start.clone());
        let weak = scope.downgrade();
        let replied = AtomicBool::new(false);
        let _hook = scope.observe_commits(move |_| {
            if !replied.swap(true, Ordering::SeqCst) {
                weak.upgrade().unwrap().set(doc, reply());
            }
        });
        let shared = peer();
        let _bridge = connect_sync(&scope, &shared, session, field_deltas);
        scope.set(doc, fields(&[("a", 1), ("b", 1), ("c", 1)]));
        shared.assert_has(&reply(), &format!("thread-safe, {case}"));
    }
}
