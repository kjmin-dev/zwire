//! What bridges send, in which order, and how settlements treat the rows of a collection.
#![cfg(feature = "sync")]

use core::cell::{Cell, RefCell};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;

use zwire::RowEdit;
use zwire::core::CleanupFn;
use zwire::prelude::*;
use zwire::protocol::WireError;

type Row = (u32, i64);

const fn id(row: &Row) -> u32 {
    row.0
}

fn by_score(a: &Row, b: &Row) -> core::cmp::Ordering {
    b.1.cmp(&a.1)
}

/// Fails instead of hanging the suite when `body` deadlocks.
fn with_watchdog(body: impl FnOnce() + Send + 'static) {
    let (tx, rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        body();
        let _ = tx.send(());
    });
    match rx.recv_timeout(Duration::from_secs(60)) {
        Ok(()) | Err(RecvTimeoutError::Disconnected) => worker.join().expect("test body panicked"),
        Err(RecvTimeoutError::Timeout) => panic!("the test body never finished"),
    }
}

// ---------------------------------------------------------------------------
// Peers
// ---------------------------------------------------------------------------

fn rows_of(patches: &[CollectionPatch]) -> Vec<Row> {
    let items = patches.iter().filter_map(|p| p.item.as_ref());
    items.map(|item| Row::from_wire(item).unwrap()).collect()
}

fn remote(row: Row) -> CollectionPatch {
    let tx_id = format!("remote-{row:?}");
    CollectionPatch::upsert("rows", row.to_wire(), PatchOrigin::Remote, tx_id)
}

fn frame(row: Row) -> WireFrame {
    WireFrame::Patch {
        tx_id: format!("remote-{row:?}"),
        seq: None,
        patches: Vec::new(),
        collections: vec![remote(row)],
        requires_ack: None,
    }
}

type LocalReceive = Rc<dyn Fn(Row)>;

#[derive(Clone, Default)]
struct Peer {
    sent: Rc<RefCell<Vec<Row>>>,
    receive: Rc<RefCell<Option<LocalReceive>>>,
}

impl CollectionSyncAdapter for Peer {
    fn push(&self, patches: &[CollectionPatch]) {
        self.sent.borrow_mut().extend(rows_of(patches));
    }
    fn subscribe(&self, on_remote: Box<dyn Fn(&[CollectionPatch])>) -> CleanupFn {
        *self.receive.borrow_mut() = Some(Rc::new(move |row| on_remote(&[remote(row)])));
        Box::new(|| {})
    }
}

impl WireFrameAdapter for Peer {
    fn send(&self, frame: &WireFrame) {
        if let WireFrame::Patch { collections, .. } = frame {
            self.sent.borrow_mut().extend(rows_of(collections));
        }
    }
    fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> CleanupFn {
        *self.receive.borrow_mut() = Some(Rc::new(move |row| on_frame(&frame(row))));
        Box::new(|| {})
    }
}

impl Peer {
    fn receive(&self, row: Row) {
        let receive = self.receive.borrow().clone().unwrap();
        receive(row);
    }
}

type SyncReceive = Arc<dyn Fn(Row) + Send + Sync>;

#[derive(Clone, Default)]
struct SyncPeer {
    sent: Arc<Mutex<Vec<Row>>>,
    receive: Arc<Mutex<Option<SyncReceive>>>,
}

impl SyncCollectionSyncAdapter for SyncPeer {
    fn push(&self, patches: &[CollectionPatch]) {
        self.sent.lock().unwrap().extend(rows_of(patches));
    }
    fn subscribe(&self, on_remote: Arc<dyn Fn(&[CollectionPatch]) + Send + Sync>) -> SyncCleanupFn {
        *self.receive.lock().unwrap() = Some(Arc::new(move |row| on_remote(&[remote(row)])));
        Box::new(|| {})
    }
}

impl SyncWireFrameAdapter for SyncPeer {
    fn send(&self, frame: &WireFrame) {
        if let WireFrame::Patch { collections, .. } = frame {
            self.sent.lock().unwrap().extend(rows_of(collections));
        }
    }
    fn subscribe(&self, on_frame: Arc<dyn Fn(&WireFrame) + Send + Sync>) -> SyncCleanupFn {
        *self.receive.lock().unwrap() = Some(Arc::new(move |row| on_frame(&frame(row))));
        Box::new(|| {})
    }
}

impl SyncPeer {
    fn receive(&self, row: Row) {
        let receive = self.receive.lock().unwrap().clone().unwrap();
        receive(row);
    }
    fn sent(&self) -> Vec<Row> {
        self.sent.lock().unwrap().clone()
    }
}

/// Forwards the required methods only, like a target written against the first version of the
/// trait. Several bridges can share one.
struct Shared<C>(C);

impl<C: CollectionBridgeTarget> CollectionBridgeTarget for Shared<Rc<C>> {
    fn apply_patch(&self, patch: &CollectionPatch) -> Result<(), WireError> {
        self.0.apply_patch(patch)
    }
    fn subscribe_changes(&self, f: Rc<dyn Fn(&[CollectionWireDelta])>) -> CleanupFn {
        self.0.subscribe_changes(f)
    }
    fn snapshot_wire(&self) -> Vec<WireValue> {
        self.0.snapshot_wire()
    }
    fn replace_snapshot(&self, rows: &[WireValue]) -> Result<(), WireError> {
        self.0.replace_snapshot(rows)
    }
}

impl<C: SyncCollectionBridgeTarget> SyncCollectionBridgeTarget for Shared<Arc<C>> {
    fn apply_patch(&self, patch: &CollectionPatch) -> Result<(), WireError> {
        self.0.apply_patch(patch)
    }
    fn subscribe_changes(
        &self,
        f: Arc<dyn Fn(&[CollectionWireDelta]) + Send + Sync>,
    ) -> SyncCleanupFn {
        self.0.subscribe_changes(f)
    }
    fn snapshot_wire(&self) -> Vec<WireValue> {
        self.0.snapshot_wire()
    }
    fn replace_snapshot(&self, rows: &[WireValue]) -> Result<(), WireError> {
        self.0.replace_snapshot(rows)
    }
}

/// Keeps a bridge or a session attached.
type Attached = Box<dyn core::any::Any>;

fn attach(
    scope: &Scope,
    peer: &Peer,
    session: bool,
    target: impl CollectionBridgeTarget,
) -> Attached {
    if session {
        let options = WireSessionOptions::new().auto_handshake(false);
        let options = options.bind_collection("rows", target);
        Box::new(create_wire_session(scope, peer.clone(), options))
    } else {
        let options = CollectionSyncBridgeOptions::new().bind_collection("rows", target);
        Box::new(create_collection_sync_bridge(scope, peer.clone(), options))
    }
}

fn attach_sync(
    scope: &SyncScope,
    peer: &SyncPeer,
    session: bool,
    target: impl SyncCollectionBridgeTarget,
) -> Attached {
    if session {
        let options = SyncWireSessionOptions::new().auto_handshake(false);
        let options = options.bind_collection("rows", target);
        Box::new(create_sync_wire_session(scope, peer.clone(), options))
    } else {
        let options = SyncCollectionSyncBridgeOptions::new().bind_collection("rows", target);
        Box::new(create_sync_collection_sync_bridge(
            scope,
            peer.clone(),
            options,
        ))
    }
}

// ---------------------------------------------------------------------------
// Bridges
// ---------------------------------------------------------------------------

#[test]
fn patches_leave_in_commit_order_whichever_thread_delivers_them() {
    with_watchdog(|| {
        for session in [false, true] {
            let scope = SyncScope::new();
            let rows = SyncReactiveCollection::new(&scope, id, by_score);
            let (delivering, on_delivering) = mpsc::channel();
            let (resume, on_resume) = mpsc::channel::<()>();
            let gate = Mutex::new((delivering, on_resume));
            // Holds up the thread that delivers row 9.
            let _slow = rows.subscribe_changes(move |changes| {
                if matches!(changes, [CollectionChange::Upsert((9, _))]) {
                    let gate = gate.lock().unwrap();
                    gate.0.send(()).unwrap();
                    gate.1.recv().unwrap();
                }
            });
            let peer = SyncPeer::default();
            let _attached = attach_sync(&scope, &peer, session, rows.clone());
            let (batching, on_batching) = mpsc::channel();
            thread::scope(|s| {
                let writer = rows.clone();
                s.spawn(move || {
                    on_delivering.recv().unwrap();
                    writer.upsert((1, 1));
                    resume.send(()).unwrap();
                    on_batching.recv().unwrap();
                    writer.upsert((1, 2));
                });
                scope.batch(|| {
                    // Also delivers (1, 1), which the other thread commits meanwhile.
                    rows.upsert((9, 0));
                    batching.send(()).unwrap();
                    while rows.get(&1).is_none_or(|row| row.1 != 2) {
                        thread::yield_now();
                    }
                });
            });
            assert_eq!(peer.sent(), [(9, 0), (1, 1), (1, 2)], "session: {session}");
        }
    });
}

#[test]
fn a_replica_fed_by_batching_writers_converges() {
    with_watchdog(|| {
        for session in [false, true] {
            for _ in 0..10 {
                let scope = SyncScope::new();
                let rows = SyncReactiveCollection::new(&scope, id, by_score);
                let peer = SyncPeer::default();
                let _attached = attach_sync(&scope, &peer, session, rows.clone());
                thread::scope(|s| {
                    for t in 0..4i64 {
                        let (scope, rows) = (&scope, &rows);
                        s.spawn(move || {
                            for i in 0..50 {
                                scope.batch(|| {
                                    rows.upsert((1, t * 1000 + i));
                                    rows.upsert((2, t * 1000 + i));
                                });
                            }
                        });
                    }
                });
                let replica: BTreeMap<u32, i64> = peer.sent().into_iter().collect();
                let source: BTreeMap<u32, i64> = rows.get_top_k(9).into_iter().collect();
                assert_eq!(replica, source, "session: {session}");
            }
        }
    });
}

#[test]
fn a_batch_is_sent_as_one_transaction_even_if_another_thread_delivers_it() {
    #[derive(Clone, Default)]
    struct Batches(Arc<Mutex<Vec<Vec<Row>>>>);
    impl SyncCollectionSyncAdapter for Batches {
        fn push(&self, patches: &[CollectionPatch]) {
            self.0.lock().unwrap().push(rows_of(patches));
        }
        fn subscribe(&self, _: Arc<dyn Fn(&[CollectionPatch]) + Send + Sync>) -> SyncCleanupFn {
            Box::new(|| {})
        }
    }
    with_watchdog(|| {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, id, by_score);
        let (delivering, on_delivering) = mpsc::channel();
        let (resume, on_resume) = mpsc::channel::<()>();
        let gate = Mutex::new((delivering, on_resume));
        let _slow = rows.subscribe_changes(move |changes| {
            if matches!(changes, [CollectionChange::Upsert((9, _))]) {
                let gate = gate.lock().unwrap();
                gate.0.send(()).unwrap();
                gate.1.recv().unwrap();
            }
        });
        let peer = Batches::default();
        let options = SyncCollectionSyncBridgeOptions::new().bind_collection("rows", rows.clone());
        let _bridge = create_sync_collection_sync_bridge(&scope, peer.clone(), options);
        thread::scope(|s| {
            let slow = s.spawn(|| rows.upsert((9, 0)));
            on_delivering.recv().unwrap();
            scope.batch(|| {
                rows.upsert((1, 1));
                rows.upsert((2, 2));
                resume.send(()).unwrap();
                slow.join().unwrap();
                rows.upsert((3, 3));
            });
        });
        let sent = peer.0.lock().unwrap().clone();
        assert_eq!(sent, [vec![(9, 0)], vec![(1, 1), (2, 2), (3, 3)]]);
    });
}

#[test]
fn a_collection_relays_between_the_bridges_that_share_it() {
    for (first, second) in [(false, false), (true, false), (true, true)] {
        let scope = Scope::new();
        let rows = Rc::new(ReactiveCollection::new(&scope, id, by_score));
        let (a, b) = (Peer::default(), Peer::default());
        let _a = attach(&scope, &a, first, Shared(Rc::clone(&rows)));
        let _b = attach(&scope, &b, second, Shared(Rc::clone(&rows)));
        a.receive((1, 7));
        b.receive((2, 8));
        assert_eq!(*b.sent.borrow(), [(1, 7)]);
        assert_eq!(*a.sent.borrow(), [(2, 8)]);

        let scope = SyncScope::new();
        let rows = Arc::new(SyncReactiveCollection::new(&scope, id, by_score));
        let (a, b) = (SyncPeer::default(), SyncPeer::default());
        let _a = attach_sync(&scope, &a, first, Shared(Arc::clone(&rows)));
        let _b = attach_sync(&scope, &b, second, Shared(Arc::clone(&rows)));
        a.receive((1, 7));
        b.receive((2, 8));
        assert_eq!(b.sent(), [(1, 7)]);
        assert_eq!(a.sent(), [(2, 8)]);
    }
}

#[test]
fn a_settled_write_is_sent_if_a_remote_patch_arrives_in_the_same_batch() {
    for session in [false, true] {
        let scope = Scope::new();
        let rows = Rc::new(TransactionalCollection::new(&scope, id, by_score));
        let peer = Peer::default();
        let _attached = attach(&scope, &peer, session, Shared(Rc::clone(&rows)));
        scope.batch(|| {
            OptimisticLayer::new(&scope).settle_with(|| rows.edit(|e| e.upsert((1, 1))));
            peer.receive((9, 7));
        });
        assert_eq!(rows.get_top_k(9), [(9, 7), (1, 1)]);
        assert_eq!(*peer.sent.borrow(), [(1, 1)], "session: {session}");
    }
}

#[test]
fn a_settlement_keeps_local_edits_and_remote_patches_apart() {
    let scope = Scope::new();
    let rows = TransactionalCollection::new(&scope, id, by_score);
    let peer = Peer::default();
    let _attached = attach(&scope, &peer, false, rows.clone());
    OptimisticLayer::new(&scope).settle_with(|| {
        rows.edit(|e| e.upsert((1, 1)));
        peer.receive((9, 7));
        rows.edit(|e| e.upsert((2, 2)));
    });
    assert_eq!(rows.get_top_k(9), [(9, 7), (2, 2), (1, 1)]);
    assert_eq!(*peer.sent.borrow(), [(1, 1), (2, 2)]);

    let scope = SyncScope::new();
    let rows = SyncTransactionalCollection::new(&scope, id, by_score);
    let peer = SyncPeer::default();
    let _attached = attach_sync(&scope, &peer, false, rows.clone());
    let settled = SyncOptimisticLayer::new(&scope).settle_with(|_| {
        rows.edit(|e| e.upsert((1, 1)));
        peer.receive((9, 7));
        rows.edit(|e| e.upsert((2, 2)));
        Ok(())
    });
    assert_eq!(settled, Ok(()));
    assert_eq!(rows.get_top_k(9), [(9, 7), (2, 2), (1, 1)]);
    assert_eq!(peer.sent(), [(1, 1), (2, 2)]);
}

// ---------------------------------------------------------------------------
// Back-pressure
// ---------------------------------------------------------------------------

#[test]
fn a_slow_listener_bounds_the_backlog_and_what_a_write_waits_for() {
    const WRITES: usize = 600;
    const BOUND: usize = 200;
    std::thread_local!(static DELIVERED_HERE: Cell<usize> = const { Cell::new(0) });
    with_watchdog(|| {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, id, by_score);
        let (committed, delivered) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
        let count = Arc::clone(&delivered);
        let _slow = rows.subscribe_changes(move |_| {
            DELIVERED_HERE.set(DELIVERED_HERE.get() + 1);
            count.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_micros(50));
        });
        thread::scope(|s| {
            for t in 0..4u32 {
                let (rows, committed, delivered) = (&rows, &committed, &delivered);
                s.spawn(move || {
                    for i in (0..).take(WRITES) {
                        DELIVERED_HERE.set(0);
                        let before = delivered.load(Ordering::SeqCst);
                        rows.upsert((t, i));
                        let committed = committed.fetch_add(1, Ordering::SeqCst) + 1;
                        assert!(DELIVERED_HERE.get() <= BOUND, "one write did all the work");
                        let now = delivered.load(Ordering::SeqCst);
                        assert!(now - before <= BOUND, "a writer was overtaken");
                        let backlog = committed.saturating_sub(now);
                        assert!(backlog <= BOUND, "{backlog} changes are waiting");
                    }
                });
            }
        });
        assert_eq!(delivered.load(Ordering::SeqCst), 4 * WRITES);
    });
}

#[test]
fn listeners_that_write_to_each_others_collection_do_not_deadlock_under_load() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let make = || SyncReactiveCollection::new(&scope, id, by_score);
        let (a, b) = (make(), make());
        let _copying = [(&a, &b), (&b, &a)].map(|(from, to)| {
            let to = to.clone();
            from.subscribe_changes(move |changes| {
                for change in changes {
                    if let CollectionChange::Upsert((id @ 0..100, score)) = change {
                        for copy in 1..4 {
                            to.upsert((id + copy * 100, *score));
                        }
                    }
                }
            })
        });
        thread::scope(|s| {
            for t in 0..4u32 {
                let rows = if t % 2 == 0 { &a } else { &b };
                s.spawn(move || (0..500).for_each(|i| rows.upsert((t, i))));
            }
        });
        assert_eq!((a.len(), b.len()), (8, 8));
        for rows in [&a, &b] {
            assert!(rows.get_top_k(8).iter().all(|row| row.1 == 499));
        }
    });
}

// ---------------------------------------------------------------------------
// Settlements
// ---------------------------------------------------------------------------

#[test]
fn a_failed_settle_leaves_sibling_layers_over_the_old_rows() {
    let scope = Scope::new();
    let rows = TransactionalCollection::new(&scope, id, by_score);
    rows.edit(|e| e.upsert((1, 10)));
    let (row, len) = (rows.get_signal(1), rows.len_signal());
    let (mut failing, mut sibling) = (OptimisticLayer::new(&scope), OptimisticLayer::new(&scope));
    rows.optimistic(&mut failing, |e| e.upsert((2, 1)));
    rows.optimistic(&mut sibling, |e| {
        e.update(&1, |r| (1, r.1 + 1));
    });
    let settled = failing.try_settle(|| {
        rows.edit(|e| e.upsert((1, 100)));
        assert_eq!(rows.get(&1), Some((1, 101)));
        Err::<(), ()>(())
    });
    assert!(settled.is_err());
    assert_eq!(rows.get(&1), Some((1, 11)));
    assert_eq!(scope.get(row), Some((1, 11)));
    assert_eq!(scope.get(len), 1);
    sibling.revert();
    assert_eq!(scope.get(row), Some((1, 10)));
}

#[test]
fn an_ssr_scope_delivers_settled_rows_and_frees_the_collection() {
    struct Freed(Rc<Cell<bool>>);
    impl Drop for Freed {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let freed = Rc::new(Cell::new(false));
    let seen = Rc::new(RefCell::new(Vec::new()));
    {
        let scope = Scope::ssr();
        let rows = TransactionalCollection::new(&scope, id, by_score);
        let (canary, sink) = (Freed(Rc::clone(&freed)), Rc::clone(&seen));
        let cleanup = rows.subscribe_changes(move |changes| {
            let _ = &canary;
            sink.borrow_mut().push(changes.len());
        });
        // Keeps the listener subscribed.
        let _subscribed = core::mem::ManuallyDrop::new(cleanup);
        for score in 0..3 {
            OptimisticLayer::new(&scope).settle_with(|| rows.edit(|e| e.upsert((1, score))));
        }
        assert_eq!(rows.get(&1), Some((1, 2)));
        assert_eq!(*seen.borrow(), [1, 1, 1]);
    }
    assert!(freed.get());
}

#[test]
fn a_row_that_settles_is_visible_all_along() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let rows = SyncTransactionalCollection::new(&scope, id, by_score);
        let (stop, phase) = (AtomicBool::new(false), AtomicUsize::new(0));
        thread::scope(|s| {
            let reader = s.spawn(|| {
                let mut missing = 0;
                while !stop.load(Ordering::SeqCst) {
                    // The row exists, optimistic or settled, during every odd phase.
                    let before = phase.load(Ordering::SeqCst);
                    let gone = rows.get(&1).is_none();
                    if before % 2 == 1 && phase.load(Ordering::SeqCst) == before && gone {
                        missing += 1;
                    }
                }
                missing
            });
            for _ in 0..3000 {
                let mut layer = SyncOptimisticLayer::new(&scope);
                rows.optimistic(&mut layer, |e| e.upsert((1, 5)));
                phase.fetch_add(1, Ordering::SeqCst);
                layer
                    .settle_with(|_| {
                        rows.edit(|e| e.upsert((1, 5)));
                        Ok(())
                    })
                    .unwrap();
                phase.fetch_add(1, Ordering::SeqCst);
                rows.clear();
            }
            stop.store(true, Ordering::SeqCst);
            assert_eq!(reader.join().unwrap(), 0);
        });
    });
}

#[test]
fn a_settlement_that_depends_on_a_changed_row_conflicts() {
    type Depend = fn(&mut RowEdit<'_, Row, u32>);
    let cases: [(Depend, bool); 5] = [
        (|e| assert!(e.update(&1, |r| (1, r.1 + 1))), true),
        (
            |e| {
                let score = e.get(&1).unwrap().1;
                e.upsert((2, score));
            },
            true,
        ),
        (|e| assert!(e.delete(&1).is_some()), true),
        (|e| assert!(e.get(&7).is_none()), false),
        (|e| e.upsert((1, 1)), false),
    ];
    for (edit, conflicts) in cases {
        let scope = SyncScope::new();
        let rows = SyncTransactionalCollection::new(&scope, id, by_score);
        rows.edit(|e| e.upsert((1, 0)));
        let settled = SyncOptimisticLayer::new(&scope).settle_with(|_| {
            rows.edit(edit);
            thread::scope(|s| {
                s.spawn(|| rows.edit(|e| assert!(e.update(&1, |r| (1, r.1 + 10)))));
            });
            Ok(())
        });
        if conflicts {
            assert!(matches!(settled, Err(DraftError::StmConflict { .. })));
            assert_eq!(rows.get_top_k(9), [(1, 10)]);
        } else {
            assert_eq!(settled, Ok(()));
        }
    }
}

#[test]
fn an_edit_nested_in_a_staged_edit_is_kept() {
    let scope = SyncScope::new();
    let rows = SyncTransactionalCollection::new(&scope, id, by_score);
    let settled = SyncOptimisticLayer::new(&scope).settle_with(|_| {
        rows.edit(|e| e.upsert((1, 1)));
        rows.edit(|e| {
            rows.edit(|e| e.upsert((2, 2)));
            assert_eq!(e.get(&2), Some((2, 2)));
            e.upsert((3, 3));
        });
        Ok(())
    });
    assert_eq!(settled, Ok(()));
    assert_eq!(rows.get_top_k(9), [(3, 3), (2, 2), (1, 1)]);
}

#[test]
fn what_effects_and_listeners_write_during_a_settlement_is_not_part_of_it() {
    let scope = SyncScope::new();
    let rows = SyncTransactionalCollection::new(&scope, id, by_score);
    let source = SyncReactiveCollection::new(&scope, id, by_score);
    let atom = scope.atom(0i64);
    let target = rows.clone();
    let _effect = scope.subscribe(atom, move |v| target.edit(|e| e.upsert((7, *v))));
    let target = rows.clone();
    let _listener = source.subscribe_changes(move |changes| {
        for change in changes {
            if let CollectionChange::Upsert(row) = change {
                target.edit(|e| e.upsert(*row));
            }
        }
    });
    let settled = SyncOptimisticLayer::new(&scope).settle_with(|_| {
        scope.set(atom, 5);
        source.upsert((8, 8));
        rows.edit(|e| e.upsert((1, 1)));
        Err(DraftError::Closed)
    });
    assert_eq!(settled, Err(DraftError::Closed));
    assert_eq!(scope.get(atom), 5);
    assert_eq!(rows.get_top_k(9), [(8, 8), (7, 5)]);
}

#[test]
fn an_atom_and_a_row_settled_together_agree() {
    with_watchdog(|| {
        for _ in 0..150 {
            let scope = SyncScope::new();
            let rows = SyncTransactionalCollection::new(&scope, id, by_score);
            let atom = scope.atom(0i64);
            thread::scope(|s| {
                for t in 0..3i64 {
                    let (scope, rows) = (&scope, &rows);
                    s.spawn(move || {
                        for i in 0..20i64 {
                            let value = t * 100 + i;
                            let mut layer = SyncOptimisticLayer::new(scope);
                            rows.optimistic(&mut layer, |e| e.upsert((1, -1)));
                            layer
                                .settle_with(|stage| {
                                    rows.edit(|e| e.upsert((1, value)));
                                    stage.set(atom, value)
                                })
                                .unwrap();
                        }
                    });
                }
            });
            assert_eq!(rows.get(&1), Some((1, scope.get(atom))));
        }
    });
}
