//! Which committed changes the sync sessions and bridges send: every local one, whenever and on
//! whichever thread it is delivered, and none that they applied themselves.

use core::cell::{Cell, RefCell};
use core::cmp::Ordering;
use std::collections::BTreeMap;
use std::rc::Rc;

use zwire::prelude::*;

type Rows = ReactiveCollection<i64, i64, fn(&i64) -> i64, fn(&i64, &i64) -> Ordering>;

fn ids(patches: &[CollectionPatch]) -> Vec<String> {
    let id = |p: &CollectionPatch| {
        p.item
            .as_ref()
            .map_or_else(|| "-".to_owned(), WireValue::to_json)
    };
    patches.iter().map(id).collect()
}

fn row(id: i64) -> CollectionPatch {
    let tx_id = format!("srv:{id}");
    CollectionPatch::upsert("rows", WireValue::Int(id), PatchOrigin::Remote, tx_id)
}

fn frame(id: i64) -> WireFrame {
    WireFrame::Patch {
        tx_id: format!("srv:{id}"),
        seq: None,
        patches: Vec::new(),
        collections: vec![row(id)],
        requires_ack: None,
    }
}

#[derive(Clone, Default)]
struct Link {
    sent: Rc<RefCell<Vec<Vec<String>>>>,
    receive: Rc<RefCell<Option<Rc<dyn Fn(i64)>>>>,
}

impl WireFrameAdapter for Link {
    fn send(&self, frame: &WireFrame) {
        if let WireFrame::Patch { collections, .. } = frame {
            self.sent.borrow_mut().push(ids(collections));
        }
    }
    fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> zwire::core::CleanupFn {
        *self.receive.borrow_mut() = Some(Rc::new(move |id| on_frame(&frame(id))));
        Box::new(|| {})
    }
}

impl CollectionSyncAdapter for Link {
    fn push(&self, patches: &[CollectionPatch]) {
        self.sent.borrow_mut().push(ids(patches));
    }
    fn subscribe(&self, on_remote: Box<dyn Fn(&[CollectionPatch])>) -> zwire::core::CleanupFn {
        *self.receive.borrow_mut() = Some(Rc::new(move |id| on_remote(&[row(id)])));
        Box::new(|| {})
    }
}

impl Link {
    fn receive(&self, id: i64) {
        let receive = self.receive.borrow().clone().unwrap();
        receive(id);
    }
}

/// Runs `test` with a session and with a standalone bridge attached.
fn with_each(test: impl Fn(&Scope, &Rows, &Link)) {
    for session in [true, false] {
        let scope = Scope::new();
        let rows: Rows = ReactiveCollection::new(&scope, |id| *id, i64::cmp);
        let link = Link::default();
        let _attached: (Option<WireSession>, Option<CollectionSyncBridge>) = if session {
            let options = WireSessionOptions::new()
                .auto_handshake(false)
                .bind_collection("rows", rows.clone());
            (
                Some(create_wire_session(&scope, link.clone(), options)),
                None,
            )
        } else {
            let options = CollectionSyncBridgeOptions::new().bind_collection("rows", rows.clone());
            (
                None,
                Some(create_collection_sync_bridge(&scope, link.clone(), options)),
            )
        };
        test(&scope, &rows, &link);
    }
}

#[test]
fn a_local_change_is_sent_even_if_a_remote_one_arrives_before_its_delivery() {
    with_each(|scope, rows, link| {
        // The view is notified before the change feed.
        let top = rows.top_k_signal(8);
        let inner = link.clone();
        let _sub = scope.subscribe(top, move |rows: &Vec<i64>| {
            if !rows.contains(&9) {
                inner.receive(9);
            }
        });
        rows.upsert(1);
        assert_eq!(rows.len(), 2);
        assert_eq!(*link.sent.borrow(), [["1"]]);
    });
}

#[test]
fn a_reaction_of_a_listener_to_a_remote_change_is_sent() {
    with_each(|_, rows, link| {
        let inner = rows.clone();
        let _cleanup = rows.subscribe_changes(move |changes| {
            if matches!(changes, [CollectionChange::Upsert(9)]) {
                inner.upsert(2);
            }
        });
        link.receive(9);
        assert_eq!(*link.sent.borrow(), [["2"]]);
    });
}

#[test]
fn a_target_that_does_not_track_origins_is_not_echoed() {
    /// Tells its listener about every change right away.
    #[derive(Clone, Default)]
    struct Plain(Rc<RefCell<Option<Rc<dyn Fn(&[CollectionWireDelta])>>>>);
    impl CollectionBridgeTarget for Plain {
        fn apply_patch(&self, _: &CollectionPatch) -> Result<(), zwire::protocol::WireError> {
            self.change(9);
            Ok(())
        }
        fn replace_snapshot(&self, _: &[WireValue]) -> Result<(), zwire::protocol::WireError> {
            Ok(())
        }
        fn snapshot_wire(&self) -> Vec<WireValue> {
            Vec::new()
        }
        fn subscribe_changes(
            &self,
            listener: Rc<dyn Fn(&[CollectionWireDelta])>,
        ) -> zwire::core::CleanupFn {
            *self.0.borrow_mut() = Some(listener);
            Box::new(|| {})
        }
    }
    impl Plain {
        fn change(&self, id: i64) {
            let (id, item) = (WireValue::Int(id), WireValue::Int(id));
            self.0.borrow().as_ref().unwrap()(&[CollectionWireDelta::Upsert { id, item }]);
        }
    }
    let scope = Scope::new();
    let (link, plain) = (Link::default(), Plain::default());
    let options = WireSessionOptions::new()
        .auto_handshake(false)
        .bind_collection("rows", plain.clone());
    let _session = create_wire_session(&scope, link.clone(), options);
    link.receive(9);
    scope.batch(|| plain.change(1));
    assert_eq!(*link.sent.borrow(), [["1"]]);
}

#[cfg(feature = "sync")]
mod threads {
    use super::*;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::sync::{Arc, Mutex};
    use std::thread;

    /// Blocks while `13` is decoded, so that a remote patch stays half applied.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Slow(i64);

    type Gate = Mutex<Option<(Sender<()>, Receiver<()>)>>;
    std::thread_local! {
        static GATE: Cell<Option<&'static Gate>> = const { Cell::new(None) };
    }

    impl WireCodec for Slow {
        fn to_wire(&self) -> WireValue {
            WireValue::Int(self.0)
        }
        fn from_wire(value: &WireValue) -> Result<Self, zwire::protocol::WireError> {
            let value = i64::from_wire(value)?;
            if let Some(gate) = GATE.get().filter(|_| value == 13)
                && let Some((entered, resume)) = gate.lock().unwrap().take()
            {
                entered.send(()).unwrap();
                resume.recv().unwrap();
            }
            Ok(Self(value))
        }
    }

    type Receive = Arc<dyn Fn(WireFrame) + Send + Sync>;

    #[derive(Clone, Default)]
    struct SyncLink {
        sent: Arc<Mutex<Vec<String>>>,
        receive: Arc<Mutex<Option<Receive>>>,
    }
    impl SyncWireFrameAdapter for SyncLink {
        fn send(&self, frame: &WireFrame) {
            if let WireFrame::Patch {
                patches,
                collections,
                ..
            } = frame
            {
                let mut sent = self.sent.lock().unwrap();
                sent.extend(patches.iter().map(|p| p.value.to_json()));
                sent.extend(ids(collections));
            }
        }
        fn subscribe(&self, on_frame: Arc<dyn Fn(&WireFrame) + Send + Sync>) -> SyncCleanupFn {
            *self.receive.lock().unwrap() = Some(Arc::new(move |f| on_frame(&f)));
            Box::new(|| {})
        }
    }
    impl SyncCollectionSyncAdapter for SyncLink {
        fn push(&self, patches: &[CollectionPatch]) {
            self.sent.lock().unwrap().extend(ids(patches));
        }
        fn subscribe(
            &self,
            on_remote: Arc<dyn Fn(&[CollectionPatch]) + Send + Sync>,
        ) -> SyncCleanupFn {
            let receive = move |f| match f {
                WireFrame::Patch { collections, .. } => on_remote(&collections),
                _ => unreachable!(),
            };
            *self.receive.lock().unwrap() = Some(Arc::new(receive));
            Box::new(|| {})
        }
    }
    impl SyncLink {
        /// Runs `write` while another thread is in the middle of applying `frame`.
        fn during(&self, frame: WireFrame, write: impl FnOnce()) -> Vec<String> {
            let receive = self.receive.lock().unwrap().clone().unwrap();
            let (entered, on_entered) = channel();
            let (resume, on_resume) = channel();
            let gate: &'static Gate = Box::leak(Box::new(Mutex::new(Some((entered, on_resume)))));
            let applying = thread::spawn(move || {
                GATE.set(Some(gate));
                receive(frame);
            });
            on_entered.recv().unwrap();
            write();
            resume.send(()).unwrap();
            applying.join().unwrap();
            core::mem::take(&mut *self.sent.lock().unwrap())
        }
    }

    fn state(value: i64) -> WireFrame {
        let patch = StatePatch::set("x", WireValue::Int(value), PatchOrigin::Remote, "srv:s");
        WireFrame::Patch {
            tx_id: "srv:s".to_owned(),
            seq: None,
            patches: vec![patch],
            collections: Vec::new(),
            requires_ack: None,
        }
    }

    #[test]
    fn a_change_made_while_another_thread_applies_a_patch_is_sent() {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, |r: &Slow| r.0, Slow::cmp);
        let x = sync_hydratable(&scope, "x", Slow(0));
        let y = sync_hydratable(&scope, "y", 0_i64);
        let link = SyncLink::default();
        let session = create_sync_wire_session(
            &scope,
            link.clone(),
            SyncWireSessionOptions::new()
                .auto_handshake(false)
                .bind_collection("rows", rows.clone()),
        );
        assert_eq!(link.during(frame(13), || rows.upsert(Slow(1))), ["1"]);
        assert_eq!(link.during(state(13), || scope.set(y, 5)), ["5"]);
        let snapshot = WireFrame::Snapshot {
            seq: 3,
            state: BTreeMap::from([("x".to_owned(), WireValue::Int(13))]),
            collections: BTreeMap::new(),
        };
        let write = || {
            rows.upsert(Slow(2));
            scope.set(y, 6);
        };
        assert_eq!(link.during(snapshot, write), ["2", "6"]);
        assert_eq!((scope.get(x), rows.len()), (Slow(13), 3));
        drop(session);

        let link = SyncLink::default();
        let options = SyncCollectionSyncBridgeOptions::new().bind_collection("rows", rows.clone());
        let _bridge = create_sync_collection_sync_bridge(&scope, link.clone(), options);
        assert_eq!(link.during(frame(13), || rows.upsert(Slow(3))), ["3"]);
    }

    #[test]
    fn a_change_delivered_by_the_thread_that_applies_a_patch_is_sent() {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, |id: &i64| *id, i64::cmp);
        // The thread that applies the patch delivers it; meanwhile another one commits a row.
        let writer = rows.clone();
        let _cleanup = rows.subscribe_changes(move |changes| {
            if matches!(changes, [CollectionChange::Upsert(9)]) {
                let writer = writer.clone();
                thread::spawn(move || writer.upsert(1)).join().unwrap();
            }
        });
        let link = SyncLink::default();
        let _session = create_sync_wire_session(
            &scope,
            link.clone(),
            SyncWireSessionOptions::new()
                .auto_handshake(false)
                .bind_collection("rows", rows.clone()),
        );
        let receive = link.receive.lock().unwrap().clone().unwrap();
        receive(frame(9));
        assert_eq!(*link.sent.lock().unwrap(), ["1"]);
    }
}
