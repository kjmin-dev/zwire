//! Regression tests for change-feed ordering, transactional rollback, per-row draft commits,
//! stale store signals, and rows whose destructor re-enters their collection.

use core::cell::{Cell, RefCell};
use core::cmp::Reverse;
use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::panic::catch_unwind;
use std::rc::Rc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Barrier, Mutex, OnceLock};
use std::thread;

use zwire::prelude::*;
use zwire::store::{MapStore, MapStoreChange, SyncMapStore};

/// Fails instead of hanging the suite when `body` deadlocks.
fn with_watchdog(body: impl FnOnce() + Send + 'static) {
    let (tx, rx) = mpsc::channel();
    let worker = thread::spawn(move || {
        body();
        let _ = tx.send(());
    });
    match rx.recv_timeout(Duration::from_secs(20)) {
        Ok(()) | Err(RecvTimeoutError::Disconnected) => worker.join().expect("test body panicked"),
        Err(RecvTimeoutError::Timeout) => panic!("deadlock: the test body never finished"),
    }
}

type Row = (u32, i64);

const fn id(row: &Row) -> u32 {
    row.0
}

fn by_score(a: &Row, b: &Row) -> core::cmp::Ordering {
    b.1.cmp(&a.1)
}

fn scores(changes: &[CollectionChange<Row, u32>]) -> Vec<i64> {
    changes
        .iter()
        .map(|c| match c {
            CollectionChange::Upsert(row) => row.1,
            CollectionChange::Delete(_) => -1,
            CollectionChange::Clear => -2,
        })
        .collect()
}

const fn map_scores(change: &MapStoreChange<u32, i64>) -> i64 {
    match change {
        MapStoreChange::Set(_, v) => *v,
        MapStoreChange::Delete(_) => -1,
    }
}

// ---------------------------------------------------------------------------
// Change feeds
// ---------------------------------------------------------------------------

type LocalListener = Rc<dyn Fn(&[i64])>;
type SyncListener = Arc<dyn Fn(&[i64]) + Send + Sync>;

struct LocalFeed {
    name: &'static str,
    write: Rc<dyn Fn(i64)>,
    listen: Box<dyn Fn(LocalListener) -> zwire::core::CleanupFn>,
    signal: NodeId,
    watch: Box<dyn Fn(Rc<dyn Fn()>) -> Subscription>,
}

fn local_feeds(scope: &Scope) -> Vec<LocalFeed> {
    macro_rules! collection {
        ($name:literal, $col:expr, $write:expr) => {{
            let col = Rc::new($col);
            let (w, l, s) = (Rc::clone(&col), Rc::clone(&col), scope.clone());
            let len = col.top_k_signal(1);
            LocalFeed {
                name: $name,
                write: Rc::new(move |v| $write(&*w, (1, v))),
                listen: Box::new(move |f| l.subscribe_changes(move |c| f(&scores(c)))),
                signal: len.id(),
                watch: Box::new(move |f| s.subscribe(len, move |_| f())),
            }
        }};
    }
    let map = MapStore::<u32, i64>::new(scope);
    let field = map.field(1);
    let (w, l, s) = (map.clone(), map, scope.clone());
    vec![
        collection!(
            "ReactiveCollection",
            ReactiveCollection::new(scope, id, by_score),
            |c: &ReactiveCollection<_, _, _, _>, row| c.upsert(row)
        ),
        collection!(
            "PureReactiveCollection",
            PureReactiveCollection::new(scope, id, |r: &Row| Reverse(r.1)),
            |c: &PureReactiveCollection<_, _, _, _, _>, row| c.upsert(row)
        ),
        collection!(
            "TransactionalCollection",
            TransactionalCollection::new(scope, id, by_score),
            |c: &TransactionalCollection<Row, u32>, row| c.edit(|e| e.upsert(row))
        ),
        LocalFeed {
            name: "MapStore",
            write: Rc::new(move |v| w.set_key(1, v)),
            listen: Box::new(move |f| l.subscribe_changes(move |c| f(&[map_scores(c)]))),
            signal: field.id(),
            watch: Box::new(move |f| s.subscribe(field, move |_| f())),
        },
    ]
}

struct SyncFeed {
    name: &'static str,
    write: Arc<dyn Fn(i64) + Send + Sync>,
    read: Arc<dyn Fn() -> i64 + Send + Sync>,
    listen: Box<dyn Fn(SyncListener) -> SyncCleanupFn>,
    watch: Box<dyn Fn(Arc<dyn Fn() + Send + Sync>) -> SyncSubscription>,
}

fn sync_feeds(scope: &SyncScope) -> Vec<SyncFeed> {
    macro_rules! collection {
        ($name:literal, $col:expr, $write:expr, $score:expr) => {{
            let col = Arc::new($col);
            let (w, r) = (Arc::clone(&col), Arc::clone(&col));
            let (l, s) = (Arc::clone(&col), scope.clone());
            let top = col.top_k_signal(1);
            SyncFeed {
                name: $name,
                write: Arc::new(move |v| $write(&*w, (1, v))),
                read: Arc::new(move || r.get(&1).map_or(0, $score)),
                listen: Box::new(move |f| l.subscribe_changes(move |c| f(&scores(c)))),
                watch: Box::new(move |f| s.subscribe(top, move |_| f())),
            }
        }};
    }
    let map = SyncMapStore::<u32, i64>::new(scope);
    let field = map.field(1);
    let (w, r, l, s) = (map.clone(), map.clone(), map, scope.clone());
    vec![
        collection!(
            "SyncReactiveCollection",
            SyncReactiveCollection::new(scope, id, by_score),
            |c: &SyncReactiveCollection<_, _, _, _>, row| c.upsert(row),
            |row: Arc<Row>| row.1
        ),
        collection!(
            "SyncPureReactiveCollection",
            SyncPureReactiveCollection::new(scope, id, |r: &Row| Reverse(r.1)),
            |c: &SyncPureReactiveCollection<_, _, _, _, _>, row| c.upsert(row),
            |row: Arc<Row>| row.1
        ),
        collection!(
            "SyncTransactionalCollection",
            SyncTransactionalCollection::new(scope, id, by_score),
            |c: &SyncTransactionalCollection<Row, u32>, row| c.edit(|e| e.upsert(row)),
            |row: Row| row.1
        ),
        SyncFeed {
            name: "SyncMapStore",
            write: Arc::new(move |v| w.set_key(1, v)),
            read: Arc::new(move || r.get(&1).unwrap_or(0)),
            listen: Box::new(move |f| l.subscribe_changes(move |c| f(&[map_scores(c)]))),
            watch: Box::new(move |f| s.subscribe(field, move |_| f())),
        },
    ]
}

#[test]
fn a_listener_that_writes_back_queues_behind_the_change_being_delivered() {
    let scope = Scope::new();
    for feed in local_feeds(&scope) {
        let log = Rc::new(RefCell::new(Vec::new()));
        let write = Rc::clone(&feed.write);
        let _writer = (feed.listen)(Rc::new(move |c| {
            if c == [1] {
                write(2);
                write(3);
            }
        }));
        let sink = Rc::clone(&log);
        let _replica = (feed.listen)(Rc::new(move |c| sink.borrow_mut().extend_from_slice(c)));
        (feed.write)(1);
        assert_eq!(*log.borrow(), [1, 2, 3], "{}", feed.name);
    }

    let scope = SyncScope::new();
    for feed in sync_feeds(&scope) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let write = Arc::clone(&feed.write);
        let _writer = (feed.listen)(Arc::new(move |c| {
            if c == [1] {
                write(2);
                write(3);
            }
        }));
        let sink = Arc::clone(&log);
        let _replica = (feed.listen)(Arc::new(move |c| sink.lock().unwrap().extend_from_slice(c)));
        (feed.write)(1);
        assert_eq!(*log.lock().unwrap(), [1, 2, 3], "{}", feed.name);
    }
}

#[test]
fn an_effect_that_writes_back_queues_behind_the_change_that_woke_it() {
    let scope = Scope::new();
    for feed in local_feeds(&scope) {
        let log = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&log);
        let _replica = (feed.listen)(Rc::new(move |c| sink.borrow_mut().extend_from_slice(c)));
        let (write, once) = (Rc::clone(&feed.write), Cell::new(true));
        let _effect = (feed.watch)(Rc::new(move || {
            if once.replace(false) {
                write(2);
            }
        }));
        assert!(zwire::core::internal::is_node_alive(&scope, feed.signal));
        (feed.write)(1);
        assert_eq!(*log.borrow(), [1, 2], "{}", feed.name);
    }

    let scope = SyncScope::new();
    for feed in sync_feeds(&scope) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&log);
        let _replica = (feed.listen)(Arc::new(move |c| sink.lock().unwrap().extend_from_slice(c)));
        let (write, once) = (Arc::clone(&feed.write), AtomicBool::new(true));
        let _effect = (feed.watch)(Arc::new(move || {
            if once.swap(false, Ordering::SeqCst) {
                write(2);
            }
        }));
        (feed.write)(1);
        assert_eq!(*log.lock().unwrap(), [1, 2], "{}", feed.name);
    }
}

#[test]
fn a_panicking_listener_neither_starves_the_others_nor_wedges_the_feed() {
    let scope = Scope::new();
    for feed in local_feeds(&scope) {
        let log = Rc::new(RefCell::new(Vec::new()));
        let _bad = (feed.listen)(Rc::new(|c| assert!(c != [1], "listener")));
        let sink = Rc::clone(&log);
        let _good = (feed.listen)(Rc::new(move |c| sink.borrow_mut().extend_from_slice(c)));
        assert!(catch_unwind(AssertUnwindSafe(|| (feed.write)(1))).is_err());
        (feed.write)(2);
        assert_eq!(*log.borrow(), [1, 2], "{}", feed.name);
    }
    let scope = SyncScope::new();
    for feed in sync_feeds(&scope) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let _bad = (feed.listen)(Arc::new(|c| assert!(c != [1], "listener")));
        let sink = Arc::clone(&log);
        let _good = (feed.listen)(Arc::new(move |c| sink.lock().unwrap().extend_from_slice(c)));
        assert!(catch_unwind(AssertUnwindSafe(|| (feed.write)(1))).is_err());
        (feed.write)(2);
        assert_eq!(*log.lock().unwrap(), [1, 2], "{}", feed.name);
    }
}

#[test]
fn a_change_reaches_the_feed_even_if_a_signal_subscriber_panics() {
    let scope = Scope::new();
    for feed in local_feeds(&scope) {
        let log = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&log);
        let _replica = (feed.listen)(Rc::new(move |c| sink.borrow_mut().extend_from_slice(c)));
        let _effect = (feed.watch)(Rc::new(|| panic!("subscriber")));
        assert!(catch_unwind(AssertUnwindSafe(|| (feed.write)(1))).is_err());
        assert_eq!(*log.borrow(), [1], "{}", feed.name);
    }
}

#[test]
fn a_new_listener_does_not_receive_changes_committed_before_it_subscribed() {
    let scope = Scope::new();
    for feed in local_feeds(&scope) {
        let feed = Rc::new(feed);
        let log = Rc::new(RefCell::new(Vec::new()));
        let late = Rc::new(RefCell::new(None));
        let (inner, slot, sink) = (Rc::clone(&feed), Rc::clone(&late), Rc::clone(&log));
        let _first = (feed.listen)(Rc::new(move |c| {
            if c == [1] {
                (inner.write)(2);
                let sink = Rc::clone(&sink);
                *slot.borrow_mut() = Some((inner.listen)(Rc::new(move |c| {
                    sink.borrow_mut().extend_from_slice(c);
                })));
                (inner.write)(3);
            }
        }));
        (feed.write)(1);
        assert_eq!(*log.borrow(), [3], "{}", feed.name);
        assert!(late.borrow().is_some());
    }
}

#[test]
fn concurrent_writers_deliver_in_commit_order_when_one_is_delayed() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        for feed in sync_feeds(&scope) {
            let log = Arc::new(Mutex::new(Vec::new()));
            let sink = Arc::clone(&log);
            let _replica =
                (feed.listen)(Arc::new(move |c| sink.lock().unwrap().extend_from_slice(c)));
            let (entered_tx, entered_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel::<()>();
            let (entered_tx, resume_rx) = (Mutex::new(entered_tx), Mutex::new(resume_rx));
            let first = AtomicBool::new(true);
            // Suspends the first writer after its commit and before its delivery.
            let _slow = (feed.watch)(Arc::new(move || {
                if first.swap(false, Ordering::SeqCst) {
                    entered_tx.lock().unwrap().send(()).unwrap();
                    resume_rx.lock().unwrap().recv().unwrap();
                }
            }));
            let write = Arc::clone(&feed.write);
            let slow = thread::spawn(move || write(1));
            entered_rx.recv().unwrap();
            (feed.write)(2);
            resume_tx.send(()).unwrap();
            slow.join().unwrap();
            assert_eq!(*log.lock().unwrap(), [1, 2], "{}", feed.name);
        }
    });
}

#[test]
fn replicas_built_from_concurrent_feeds_converge() {
    const WRITERS: i64 = 4;
    const WRITES: i64 = 100;
    with_watchdog(|| {
        for _ in 0..15 {
            let scope = SyncScope::new();
            for feed in sync_feeds(&scope) {
                let logs = [(); 2].map(|()| Arc::new(Mutex::new(Vec::new())));
                let _replicas = logs.clone().map(|log| {
                    (feed.listen)(Arc::new(move |c| log.lock().unwrap().extend_from_slice(c)))
                });
                let barrier = Barrier::new(WRITERS as usize);
                thread::scope(|s| {
                    for t in 0..WRITERS {
                        let (write, barrier) = (&feed.write, &barrier);
                        s.spawn(move || {
                            barrier.wait();
                            for i in 1..=WRITES {
                                write(t * 1000 + i);
                            }
                        });
                    }
                });
                let [a, b] = logs.map(|log| log.lock().unwrap().clone());
                assert_eq!(a, b, "{}", feed.name);
                assert_eq!(
                    i64::try_from(a.len()),
                    Ok(WRITERS * WRITES),
                    "{}",
                    feed.name
                );
                assert_eq!(a.last(), Some(&(feed.read)()), "{}", feed.name);
                for t in 0..WRITERS {
                    let own: Vec<_> = a.iter().filter(|v| *v / 1000 == t).collect();
                    assert!(own.is_sorted(), "{}", feed.name);
                }
            }
        }
    });
}

#[test]
fn a_remote_patch_applied_while_the_feed_is_busy_is_not_echoed() {
    type OnRemote = Rc<RefCell<Option<Box<dyn Fn(&[CollectionPatch])>>>>;

    /// Peer that answers the first push synchronously, from inside the delivery.
    #[derive(Clone, Default)]
    struct Peer {
        on_remote: OnRemote,
        pushed: Rc<RefCell<Vec<Vec<i64>>>>,
    }
    impl CollectionSyncAdapter for Peer {
        fn push(&self, patches: &[CollectionPatch]) {
            let scores = patches
                .iter()
                .map(|p| <(u32, i64)>::from_wire(p.item.as_ref().unwrap()).unwrap().1)
                .collect();
            self.pushed.borrow_mut().push(scores);
            if self.pushed.borrow().len() < 5 {
                let answer = CollectionPatch::upsert(
                    "rows",
                    (2u32, 20i64).to_wire(),
                    PatchOrigin::Remote,
                    format!("remote-{}", self.pushed.borrow().len()),
                );
                (self.on_remote.borrow().as_ref().unwrap())(&[answer]);
            }
        }
        fn subscribe(&self, f: Box<dyn Fn(&[CollectionPatch])>) -> zwire::core::CleanupFn {
            *self.on_remote.borrow_mut() = Some(f);
            Box::new(|| {})
        }
    }

    fn check<C: CollectionBridgeTarget>(
        scope: &Scope,
        handle: C,
        write: impl Fn(Row),
        read: impl Fn() -> Option<Row>,
    ) {
        let peer = Peer::default();
        let _bridge = create_collection_sync_bridge(
            scope,
            peer.clone(),
            CollectionSyncBridgeOptions::new().bind_collection("rows", handle),
        );
        write((1, 10));
        assert_eq!(read(), Some((2, 20)));
        assert_eq!(*peer.pushed.borrow(), [[10]]);
    }

    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, id, by_score);
    check(&scope, col.clone(), |r| col.upsert(r), || col.get(&2));
    let col = TransactionalCollection::new(&scope, id, by_score);
    check(
        &scope,
        col.clone(),
        |r| col.edit(|e| e.upsert(r)),
        || col.get(&2),
    );
}

// ---------------------------------------------------------------------------
// Transactional collections
// ---------------------------------------------------------------------------

fn table(scope: &Scope, rows: &[Row]) -> TransactionalCollection<Row, u32> {
    let table = TransactionalCollection::new(scope, id, by_score);
    table.edit(|e| rows.iter().for_each(|r| e.upsert(*r)));
    table
}

fn sync_table(scope: &SyncScope, rows: &[Row]) -> SyncTransactionalCollection<Row, u32> {
    let table = SyncTransactionalCollection::new(scope, id, by_score);
    table.edit(|e| rows.iter().for_each(|r| e.upsert(*r)));
    table
}

#[test]
fn a_failed_settle_restores_rows_signals_and_feed() {
    for panics in [false, true] {
        for clears in [false, true] {
            let scope = Scope::new();
            let rows = table(&scope, &[(1, 10), (2, 20)]);
            let window = rows.range_signal(0, 9);
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            let _sub = scope.subscribe(window, move |v| sink.borrow_mut().push(v.clone()));
            let log = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&log);
            let _feed = rows.subscribe_changes(move |c| sink.borrow_mut().extend(scores(c)));

            let mut layer = OptimisticLayer::new(&scope);
            let result = catch_unwind(AssertUnwindSafe(|| {
                layer.try_settle(|| -> Result<(), ()> {
                    rows.edit(|e| {
                        if clears {
                            e.clear();
                        }
                        e.upsert((1, 99));
                        e.delete(&2);
                        e.upsert((3, 30));
                    });
                    rows.edit(|e| assert!(e.update(&3, |r| (4, r.1 + 1))));
                    assert_eq!(rows.get_range(0, 9), [(1, 99), (4, 31)]);
                    assert_eq!(scope.get(window), [(1, 99), (4, 31)]);
                    assert!(!panics, "server");
                    Err(())
                })
            }));
            assert_eq!(result.is_err(), panics);

            assert_eq!(rows.get_range(0, 9), [(2, 20), (1, 10)]);
            assert_eq!(rows.len(), 2);
            assert_eq!(scope.get(window), [(2, 20), (1, 10)]);
            assert!(log.borrow().is_empty(), "rolled back edits were announced");
            // The read inside the settlement refreshed the signal, so it can report the old rows.
            assert!(seen.borrow().iter().all(|rows| *rows == [(2, 20), (1, 10)]));

            rows.edit(|e| e.upsert((5, 5)));
            assert_eq!(scope.get(window), [(2, 20), (1, 10), (5, 5)]);
            assert_eq!(*log.borrow(), [5]);
        }
    }
}

#[test]
fn nested_settles_roll_back_and_announce_as_a_unit() {
    let scope = Scope::new();
    let rows = table(&scope, &[(1, 10)]);
    let log = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&log);
    let _feed = rows.subscribe_changes(move |c| sink.borrow_mut().extend(scores(c)));
    let settle = |fail: bool, body: &dyn Fn()| {
        let result = OptimisticLayer::new(&scope).try_settle(|| {
            body();
            if fail { Err(()) } else { Ok(()) }
        });
        assert_eq!(result.is_err(), fail);
    };

    settle(true, &|| {
        settle(false, &|| rows.edit(|e| e.upsert((1, 11))));
        assert_eq!(rows.get(&1), Some((1, 11)));
    });
    assert_eq!(rows.get(&1), Some((1, 10)));
    assert!(log.borrow().is_empty());

    scope.batch(|| {
        settle(false, &|| {
            rows.edit(|e| e.upsert((1, 12)));
            settle(true, &|| rows.edit(|e| e.upsert((1, 13))));
            assert_eq!(rows.get(&1), Some((1, 12)));
        });
        // A direct edit announces the settled change ahead of its own.
        rows.edit(|e| e.upsert((1, 14)));
        assert_eq!(*log.borrow(), [12, 14]);
        settle(true, &|| rows.edit(|e| e.upsert((1, 15))));
        settle(false, &|| rows.edit(|e| e.upsert((1, 16))));
    });
    assert_eq!(*log.borrow(), [12, 14, 16]);
    assert_eq!(rows.get(&1), Some((1, 16)));
}

#[test]
fn draft_commits_touch_only_the_rows_the_draft_edited() {
    let scope = Scope::new();
    let rows = table(&scope, &[(1, 1), (2, 2), (3, 3)]);
    let log = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&log);
    let _feed = rows.subscribe_changes(move |c| sink.borrow_mut().extend(scores(c)));

    let (mut a, mut b) = (Draft::new(&scope), Draft::new(&scope));
    a.run(|| rows.edit(|e| e.upsert((1, 10)))).unwrap();
    b.run(|| rows.edit(|e| e.upsert((2, 20)))).unwrap();
    assert!(log.borrow().is_empty());
    rows.edit(|e| e.upsert((3, 30)));
    a.commit().unwrap();
    b.commit().unwrap();
    assert_eq!(rows.get_range(0, 9), [(3, 30), (2, 20), (1, 10)]);
    rows.edit(|e| e.upsert((4, 4)));
    assert_eq!(rows.get_range(0, 9), [(3, 30), (2, 20), (1, 10), (4, 4)]);
    assert_eq!(*log.borrow(), [30, 10, 20, 4]);

    // A draft that starts after another commit must not carry that commit's rows along.
    let mut c = Draft::new(&scope);
    c.run(|| {
        rows.edit(|e| e.upsert((4, 40)));
        rows.edit(|e| assert_eq!(e.get(&4), Some((4, 40))));
    })
    .unwrap();
    rows.edit(|e| e.upsert((1, 11)));
    c.commit().unwrap();
    assert_eq!(rows.get(&1), Some((1, 11)));
    assert_eq!(rows.get(&4), Some((4, 40)));
}

#[test]
fn an_effective_draft_does_not_commit_optimistic_rows() {
    let scope = Scope::new();
    let rows = table(&scope, &[(1, 1)]);
    let mut layer = OptimisticLayer::new(&scope);
    rows.optimistic(&mut layer, |e| e.upsert((9, 9)));
    let mut draft = Draft::with_base(&scope, DraftBase::Effective);
    draft
        .run(|| {
            rows.edit(|e| {
                assert_eq!(e.get(&9), Some((9, 9)));
                e.upsert((1, 5));
            });
            assert_eq!(rows.get_range(0, 9), [(9, 9), (1, 5)]);
        })
        .unwrap();
    draft.commit().unwrap();
    assert_eq!(rows.get_range(0, 9), [(9, 9), (1, 5)]);
    layer.revert();
    assert_eq!(rows.get_range(0, 9), [(1, 5)]);
}

#[test]
fn an_optimistic_edit_without_effect_does_not_mask_the_next_commit() {
    let scope = Scope::new();
    let rows = table(&scope, &[(1, 1)]);
    let window = rows.range_signal(0, 9);
    let mut layer = OptimisticLayer::new(&scope);
    rows.optimistic(&mut layer, |e| {
        e.delete(&7);
    });
    assert_eq!(scope.get(window), [(1, 1)]);
    layer.settle_with(|| rows.edit(|e| e.upsert((1, 2))));
    assert_eq!(scope.get(window), [(1, 2)]);

    let scope = SyncScope::new();
    let rows = sync_table(&scope, &[(1, 1)]);
    let window = rows.range_signal(0, 9);
    let mut layer = SyncOptimisticLayer::new(&scope);
    rows.optimistic(&mut layer, |e| {
        e.delete(&7);
    });
    assert_eq!(scope.get(window), [(1, 1)]);
    layer
        .settle_with(|_| {
            rows.edit(|e| e.upsert((1, 2)));
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.get(window), [(1, 2)]);
}

#[test]
fn sync_collection_edits_commit_with_their_settlement_or_not_at_all() {
    let scope = SyncScope::new();
    let total = scope.atom(0i64);
    let rows = sync_table(&scope, &[(1, 10), (2, 20)]);
    let window = rows.range_signal(0, 9);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let _sub = scope.subscribe(window, move |v| sink.lock().unwrap().push(v.clone()));
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&log);
    let _feed = rows.subscribe_changes(move |c| sink.lock().unwrap().extend(scores(c)));
    let start = [(2, 20), (1, 10)];

    let edit = |stage: &mut SyncSettlement<'_>| {
        stage.update(total, |t| t + 1).unwrap();
        rows.edit(|e| {
            e.upsert((1, 99));
            e.delete(&2);
        });
        rows.edit(|e| assert!(e.update(&1, |r| (3, r.1 + 1))));
        assert_eq!(
            rows.get_range(0, 9),
            [(3, 100)],
            "the stage reads its own edits"
        );
        assert_eq!(rows.len(), 1);
        thread::scope(|s| {
            s.spawn(|| assert_eq!(rows.get_range(0, 9), start, "other threads do not"));
        });
    };

    let failed = SyncOptimisticLayer::new(&scope).settle_with(|stage| {
        edit(stage);
        Err(DraftError::Closed)
    });
    assert_eq!(failed, Err(DraftError::Closed));
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        SyncOptimisticLayer::new(&scope).settle_with(|stage| {
            edit(stage);
            panic!("server");
        })
    }));
    assert!(panicked.is_err());
    let conflicted = SyncOptimisticLayer::new(&scope).settle_with(|stage| {
        edit(stage);
        scope.set(total, 50);
        Ok(())
    });
    assert!(matches!(conflicted, Err(DraftError::StmConflict { .. })));
    assert_eq!(rows.get_range(0, 9), start);
    assert_eq!(scope.get(window), start);
    assert!(log.lock().unwrap().is_empty());
    assert!(seen.lock().unwrap().is_empty());

    let mut layer = SyncOptimisticLayer::new(&scope);
    rows.optimistic(&mut layer, |e| e.upsert((3, 100)));
    seen.lock().unwrap().clear();
    layer
        .settle_with(|stage| {
            stage.update(total, |t| t + 1)?;
            rows.edit(|e| e.upsert((3, 100)));
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.get(total), 51);
    assert_eq!(rows.get_range(0, 9), [(3, 100), (2, 20), (1, 10)]);
    assert_eq!(*log.lock().unwrap(), [100]);
    assert!(seen.lock().unwrap().is_empty(), "the settled row flickered");
}

#[test]
fn a_batch_of_sync_settles_rolls_back_only_the_failed_ones() {
    let scope = SyncScope::new();
    let rows = sync_table(&scope, &[(1, 10)]);
    scope.batch(|| {
        for (score, fail) in [(11, false), (12, true), (13, false), (14, true)] {
            let result = SyncOptimisticLayer::new(&scope).settle_with(|_| {
                rows.edit(|e| e.upsert((1, score)));
                if fail {
                    Err(DraftError::Closed)
                } else {
                    Ok(())
                }
            });
            assert_eq!(result.is_err(), fail);
            assert_eq!(
                rows.get(&1).unwrap().1,
                if fail { score - 1 } else { score }
            );
        }
    });
    assert_eq!(rows.get(&1), Some((1, 13)));
}

// ---------------------------------------------------------------------------
// Stores and re-entrant destructors
// ---------------------------------------------------------------------------

#[test]
fn a_delayed_map_store_write_cannot_overwrite_a_newer_field_value() {
    /// Pauses the second comparison of 0 with 1: the first one runs under the store lock, the
    /// second one while the field atom is written.
    struct Pause {
        hits: AtomicUsize,
        entered: Mutex<mpsc::Sender<()>>,
        resume: Mutex<mpsc::Receiver<()>>,
    }
    #[derive(Clone)]
    struct Val(i64, Arc<Pause>);
    impl PartialEq for Val {
        fn eq(&self, other: &Self) -> bool {
            if self.0 + other.0 == 1 && self.1.hits.fetch_add(1, Ordering::SeqCst) == 1 {
                self.1.entered.lock().unwrap().send(()).unwrap();
                self.1.resume.lock().unwrap().recv().unwrap();
            }
            self.0 == other.0
        }
    }

    with_watchdog(|| {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let pause = Arc::new(Pause {
            hits: AtomicUsize::new(0),
            entered: Mutex::new(entered_tx),
            resume: Mutex::new(resume_rx),
        });
        let val = |v| Val(v, Arc::clone(&pause));
        let scope = SyncScope::new();
        let store = SyncMapStore::from_entries(&scope, [(1u32, val(0))]);
        let field = store.field(1);
        let _sub = scope.subscribe(field, |_| {});

        let (slow_store, first) = (store.clone(), val(1));
        let slow = thread::spawn(move || slow_store.set_key(1, first));
        entered_rx.recv().unwrap();
        store.set_key(1, val(2));
        resume_tx.send(()).unwrap();
        slow.join().unwrap();

        assert_eq!(store.get(&1).unwrap().0, 2);
        assert_eq!(scope.with(field, |v| v.as_ref().unwrap().0), 2);
    });
}

#[test]
fn map_store_signals_match_the_map_after_concurrent_writes() {
    for _ in 0..200 {
        let scope = SyncScope::new();
        let store = SyncMapStore::<u32, i64>::new(&scope);
        let field = store.field(1);
        let _sub = scope.subscribe(field, |_| {});
        let barrier = Barrier::new(3);
        thread::scope(|s| {
            for t in 0..3u32 {
                let (store, barrier) = (&store, &barrier);
                s.spawn(move || {
                    barrier.wait();
                    for i in 0..20u32 {
                        store.set_key(1, i64::from(t * 1000 + i));
                        store.set_key(10 + t * 100 + i, 0);
                        if i % 3 == 0 {
                            store.delete_key(&(10 + t * 100 + i));
                        }
                    }
                });
            }
        });
        assert_eq!(scope.get(field), store.get(&1));
        assert_eq!(scope.get(store.len_signal()), store.len());
    }
}

/// Runs a probe that reads the owning collection whenever a row is dropped.
#[derive(Clone, Default)]
struct Probe(Arc<OnceLock<Box<dyn Fn() + Send + Sync>>>);

#[derive(Clone)]
struct Droppy(u32, i64, Probe);

impl PartialEq for Droppy {
    fn eq(&self, other: &Self) -> bool {
        (self.0, self.1) == (other.0, other.1)
    }
}

impl Drop for Droppy {
    fn drop(&mut self) {
        if let Some(probe) = self.2.0.get() {
            probe();
        }
    }
}

#[test]
fn rows_may_read_their_thread_safe_collection_while_being_dropped() {
    macro_rules! exercise {
        ($scope:ident, $col:expr, $edit:expr, $read:expr) => {{
            let probe = Probe::default();
            let col = Arc::new($col);
            let _top = $scope.subscribe(col.top_k_signal(2), |_| {});
            let weak = Arc::downgrade(&col);
            let drops = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&drops);
            assert!(
                probe
                    .0
                    .set(Box::new(move || {
                        if let Some(col) = weak.upgrade() {
                            let _ = $read(&*col);
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                    }))
                    .is_ok()
            );
            for round in 0..3 {
                $edit(&*col, &|id, score| Droppy(id, score + round, probe.clone()));
            }
            assert!(drops.load(Ordering::SeqCst) > 0);
        }};
    }
    type Make<'a> = &'a dyn Fn(u32, i64) -> Droppy;

    with_watchdog(|| {
        let scope = SyncScope::new();
        exercise!(
            scope,
            SyncReactiveCollection::new(
                &scope,
                |r: &Droppy| r.0,
                |a: &Droppy, b: &Droppy| { b.1.cmp(&a.1) }
            ),
            |c: &SyncReactiveCollection<_, u32, _, _>, row: Make<'_>| {
                c.upsert(row(1, 1));
                c.upsert(row(1, 2));
                c.upsert_many([row(1, 3), row(2, 4)]);
                assert!(c.update(&1, |r| Droppy(2, r.1, r.2.clone())));
                drop(c.delete(&2));
                c.upsert_many([row(1, 3), row(1, 4)]);
                c.clear();
            },
            |c: &SyncReactiveCollection<_, u32, _, _>| c.len()
        );
        exercise!(
            scope,
            SyncPureReactiveCollection::new(&scope, |r: &Droppy| r.0, |r: &Droppy| r.1),
            |c: &SyncPureReactiveCollection<_, u32, _, _, _>, row: Make<'_>| {
                c.upsert(row(1, 1));
                c.upsert(row(1, 2));
                c.upsert_many([row(1, 3), row(2, 4)]);
                assert!(c.update(&1, |r| Droppy(2, r.1, r.2.clone())));
                drop(c.delete(&2));
                c.upsert_many([row(1, 3), row(1, 4)]);
                c.clear();
            },
            |c: &SyncPureReactiveCollection<_, u32, _, _, _>| c.len()
        );
        exercise!(
            scope,
            SyncTransactionalCollection::new(
                &scope,
                |r: &Droppy| r.0,
                |a: &Droppy, b| { b.1.cmp(&a.1) }
            ),
            |c: &SyncTransactionalCollection<_, u32>, row: Make<'_>| {
                c.edit(|e| e.upsert(row(1, 1)));
                c.edit(|e| e.upsert(row(1, 2)));
                c.edit(|e| {
                    e.delete(&1);
                    e.upsert(row(2, 3));
                });
                c.clear();
            },
            |c: &SyncTransactionalCollection<_, u32>| c.len()
        );

        let probe = Probe::default();
        let store = SyncMapStore::<u32, Droppy>::new(&scope);
        let reader = store.clone();
        assert!(
            probe
                .0
                .set(Box::new(move || assert!(reader.len() < 9)))
                .is_ok()
        );
        store.set_key(1, Droppy(1, 1, probe.clone()));
        store.set_key(1, Droppy(1, 2, probe));
        drop(store.delete_key(&1));
    });
}

#[test]
fn rows_may_read_their_collection_while_being_dropped() {
    thread_local!(static PROBE: RefCell<Option<Rc<dyn Fn()>>> = const { RefCell::new(None) });

    #[derive(Clone, PartialEq)]
    struct Local(u32, i64);
    impl Drop for Local {
        fn drop(&mut self) {
            let probe = PROBE.with(|p| p.borrow().clone());
            if let Some(probe) = probe {
                probe();
            }
        }
    }
    fn run(probe: impl Fn() + 'static, body: impl FnOnce()) {
        PROBE.set(Some(Rc::new(probe)));
        body();
        PROBE.set(None);
    }

    let scope = Scope::new();
    let col = Rc::new(ReactiveCollection::new(
        &scope,
        |r: &Local| r.0,
        |a: &Local, b: &Local| b.1.cmp(&a.1),
    ));
    let reader = Rc::clone(&col);
    run(
        move || assert!(reader.len() < 9),
        || {
            col.upsert(Local(1, 1));
            col.upsert(Local(1, 2));
            col.upsert_many([Local(1, 3), Local(2, 4)]);
            col.delete(&2);
            col.clear();
        },
    );

    let col = Rc::new(PureReactiveCollection::new(
        &scope,
        |r: &Local| r.0,
        |r: &Local| r.1,
    ));
    let reader = Rc::clone(&col);
    run(
        move || assert!(reader.len() < 9),
        || {
            col.upsert(Local(1, 1));
            col.upsert(Local(1, 2));
            col.upsert_many([Local(1, 3), Local(2, 4)]);
            assert!(col.update(&1, |r| Local(2, r.1)));
            col.upsert_many([Local(1, 3), Local(1, 4)]);
            col.clear();
        },
    );

    let col = TransactionalCollection::new(&scope, |r: &Local| r.0, |a, b| b.1.cmp(&a.1));
    let reader = col.clone();
    run(
        move || assert!(reader.len() < 9),
        || {
            col.edit(|e| e.upsert(Local(1, 1)));
            col.edit(|e| e.upsert(Local(1, 2)));
            let failed = OptimisticLayer::new(&scope).try_settle(|| {
                col.edit(|e| {
                    e.clear();
                    e.upsert(Local(2, 2));
                });
                Err::<(), ()>(())
            });
            assert!(failed.is_err());
            assert_eq!(col.len(), 1);
            col.clear();
        },
    );

    let store = MapStore::<u32, Local>::new(&scope);
    let reader = store.clone();
    run(
        move || assert!(reader.len() < 9),
        || {
            store.set_key(1, Local(1, 1));
            store.set_key(1, Local(1, 2));
            drop(store.delete_key(&1));
        },
    );
}

#[test]
fn optimistic_updaters_may_touch_the_scope_while_being_dropped() {
    struct Touch(Scope, Atom<i64>);
    impl Drop for Touch {
        fn drop(&mut self) {
            self.0.update(self.1, |n| n + 1);
        }
    }
    let scope = Scope::new();
    let (target, drops) = (scope.atom(1i64), scope.atom(0i64));
    for settles in [false, true] {
        let mut layer = OptimisticLayer::new(&scope);
        let touch = Touch(scope.clone(), drops);
        layer.update(target, move |v| {
            let _ = &touch;
            v + 1
        });
        assert_eq!(scope.get(target), 2);
        if settles {
            layer.settle_with(|| {});
        } else {
            layer.revert();
        }
        assert_eq!(scope.get(target), 1);
    }
    assert_eq!(scope.get(drops), 2);
}

#[test]
fn listeners_and_predicates_may_touch_the_collection_while_being_dropped() {
    struct OnDrop<F: Fn()>(F);
    impl<F: Fn()> Drop for OnDrop<F> {
        fn drop(&mut self) {
            (self.0)();
        }
    }

    with_watchdog(|| {
        let scope = SyncScope::new();
        for feed in sync_feeds(&scope) {
            let read = Arc::clone(&feed.read);
            let touch = OnDrop(move || assert_eq!(read(), 0));
            let cancel = (feed.listen)(Arc::new(move |_| {
                let _ = &touch;
            }));
            cancel();
        }
    });

    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, id, by_score);
    let predicate = || {
        let col = col.clone();
        let touch = OnDrop(move || {
            let _ = col.top_k_filtered_signal(1, |_| true);
        });
        move |_: &Row| {
            let _ = &touch;
            true
        }
    };
    let sig = col.top_k_filtered_signal(3, predicate());
    assert!(col.dispose_top_k_signal(sig));
    let sig = col.top_k_filtered_signal(3, predicate());
    scope.dispose(sig);
    let _ = col.top_k_signal(1);
}

// ---------------------------------------------------------------------------
// Nothing internal outlives the last handle and signal that can reach it
// ---------------------------------------------------------------------------

/// Runs the same body for the local and the thread-safe flavour of a type.
macro_rules! on_both {
    ($local:ident, $sync:ident, |$scope:ident, $Kind:ident = $LocalKind:ident / $SyncKind:ident| $body:block) => {
        #[test]
        fn $local() {
            use zwire::prelude::$LocalKind as $Kind;
            let $scope = Scope::new();
            $body
        }

        #[test]
        fn $sync() {
            use zwire::prelude::$SyncKind as $Kind;
            let $scope = SyncScope::new();
            $body
        }
    };
}

/// Creates and disposes one signal of every kind, then checks that the collection holds no node
/// for them.
macro_rules! assert_signals_release {
    ($scope:ident, $rows:ident) => {
        let cycle = |key: u32| {
            let row = $rows.get_signal(key);
            let member = $rows.has_signal(key);
            let window = $rows.range_signal(0, 2);
            let top = $rows.top_k_signal(2);
            let len = $rows.len_signal();
            let sum = $rows.aggregate_signal(|rows: &[Row]| rows.iter().map(|r| r.1).sum::<i64>());
            let groups = $rows.group_by_signal(|row: &Row| row.0);
            let sub = $scope.subscribe(sum, |_| {});
            $scope.with(row, |r| assert_eq!(r.is_some(), key == 1));
            assert_eq!($scope.get(member), key == 1);
            assert_eq!($scope.with(window, Vec::len), 1);
            assert_eq!($scope.with(top, Vec::len), 1);
            assert_eq!($scope.get(len), 1);
            assert_eq!($scope.get(sum), 10);
            assert_eq!($scope.with(groups, |g| g.len()), 1);
            drop(sub);
            $scope.dispose(row);
            $scope.dispose(member);
            $scope.dispose(window);
            $scope.dispose(top);
            $scope.dispose(len);
            $scope.dispose(sum);
            $scope.dispose(groups);
        };
        cycle(1);
        let baseline = $scope.live_node_count();
        for key in 0..50 {
            cycle(key);
        }
        assert_eq!($scope.live_node_count(), baseline, "nodes per signal");
    };
}

/// The collection's own nodes go away with its last handle, or with the last signal reading them.
macro_rules! assert_drop_releases {
    ($scope:ident, $make:expr) => {
        let before = $scope.live_node_count();
        let rows = $make;
        let window = rows.range_signal(0, 2);
        let row = rows.get_signal(1);
        assert_eq!($scope.with(window, Vec::len), 1);
        drop(rows);
        assert_eq!($scope.with(window, Vec::len), 1);
        $scope.with(row, |r| assert_eq!(*r, Some((1, 10))));
        $scope.dispose(window);
        $scope.dispose(row);
        assert_eq!($scope.live_node_count(), before, "nodes per collection");
    };
}

on_both!(
    reactive_collection_nodes_follow_their_readers,
    sync_reactive_collection_nodes_follow_their_readers,
    |scope, Rows = ReactiveCollection / SyncReactiveCollection| {
        let make = || {
            let rows = Rows::new(&scope, id, by_score);
            rows.upsert((1, 10));
            rows
        };
        let rows = make();
        assert_signals_release!(scope, rows);
        assert_drop_releases!(scope, make());

        // Signals of one key share its revision, which must survive the first of them.
        let first = rows.get_signal(1);
        let second = rows.get_signal(1);
        scope.with(first, |r| assert_eq!(*r, Some((1, 10))));
        scope.with(second, |r| assert_eq!(*r, Some((1, 10))));
        scope.dispose(first);
        rows.upsert((1, 11));
        scope.with(second, |r| assert_eq!(*r, Some((1, 11))));
    }
);

on_both!(
    pure_collection_nodes_follow_their_readers,
    sync_pure_collection_nodes_follow_their_readers,
    |scope, Rows = PureReactiveCollection / SyncPureReactiveCollection| {
        let make = || {
            let rows = Rows::new(&scope, id, |row: &Row| Reverse(row.1));
            rows.upsert((1, 10));
            rows
        };
        let rows = make();
        assert_signals_release!(scope, rows);
        assert_drop_releases!(scope, make());
    }
);

on_both!(
    transactional_collection_nodes_follow_their_readers,
    sync_transactional_collection_nodes_follow_their_readers,
    |scope, Rows = TransactionalCollection / SyncTransactionalCollection| {
        let make = || {
            let rows = Rows::new(&scope, id, by_score);
            rows.edit(|e| e.upsert((1, 10)));
            rows
        };
        let rows = make();
        assert_signals_release!(scope, rows);
        assert_drop_releases!(scope, make());
    }
);

#[test]
fn draft_commits_after_its_transactional_collection_is_dropped() {
    let scope = Scope::new();
    let total = scope.atom(0i64);
    let before = scope.live_node_count();
    let rows = TransactionalCollection::new(&scope, id, by_score);
    let mut draft = Draft::new(&scope);
    draft
        .run(|| {
            rows.edit(|e| e.upsert((1, 10)));
            scope.set(total, 10);
        })
        .unwrap();
    drop(rows);
    draft.commit_verified().unwrap();
    assert_eq!(scope.get(total), 10);
    drop(draft);
    assert_eq!(scope.live_node_count(), before);
}

#[test]
fn optimistic_edit_outlives_its_transactional_collection_until_it_settles() {
    let scope = Scope::new();
    let mut layer = OptimisticLayer::new(&scope);
    let rows = TransactionalCollection::new(&scope, id, by_score);
    rows.optimistic(&mut layer, |e| e.upsert((1, 10)));
    let top = rows.top_k_signal(1);
    drop(rows);
    assert_eq!(scope.with(top, Vec::len), 1);
    scope.dispose(top);
    layer.revert();
    assert_eq!(scope.live_node_count(), 0);

    let scope = SyncScope::new();
    let mut layer = SyncOptimisticLayer::new(&scope);
    let rows = SyncTransactionalCollection::new(&scope, id, by_score);
    rows.optimistic(&mut layer, |e| e.upsert((1, 10)));
    drop(rows);
    layer.settle_with(|_| Ok(())).unwrap();
    assert_eq!(scope.live_node_count(), 0);
}

on_both!(
    map_store_fields_go_away_with_their_atoms,
    sync_map_store_fields_go_away_with_their_atoms,
    |scope, Store = MapStore / SyncMapStore| {
        let store = Store::<u32, i64>::new(&scope);
        let baseline = scope.live_node_count();
        for key in 0..50 {
            let field = store.field(key);
            assert_eq!(scope.get(field), None);
            assert!(scope.dispose(field));
        }
        assert_eq!(store.live_field_count(), 0);
        assert_eq!(scope.live_node_count(), baseline);

        // A key whose field was disposed gets a working one again.
        scope.dispose(store.field(1));
        store.set_key(1, 7);
        assert_eq!(scope.get(store.field(1)), Some(7));

        // An effect that runs because its field was disposed already finds the new one.
        let handle = store.clone();
        let effect = scope.effect(move |cx| {
            assert_eq!(cx.try_get(handle.field(1)), Ok(Some(7)));
            None
        });
        scope.dispose(store.field(1));
        drop(effect);

        // A field still prunes itself after the last store handle is gone.
        let watched = scope.subscribe(store.field(2), |_| {});
        let unwatched = store.field(1);
        let before = scope.live_node_count();
        drop(store);
        assert_eq!(scope.get(unwatched), Some(7));
        drop(watched);
        assert_eq!(scope.live_node_count(), before - 2);
    }
);

on_both!(
    dropped_resource_keeps_only_its_state_signal,
    dropped_sync_resource_keeps_only_its_state_signal,
    |scope, Load = Resource / SyncResource| {
        let resource = Load::<i64, i64>::stateless(&scope);
        let clone = resource.clone();
        resource.mutate(1);
        drop(resource);
        clone.refetch();
        let state = clone.state();
        drop(clone);
        assert_eq!(scope.live_node_count(), 1);
        scope.with(state, |s| assert_eq!(s.latest(), Some(&1)));
    }
);

on_both!(
    scope_drops_with_every_companion_attached,
    sync_scope_drops_with_every_companion_attached,
    |scope, Rows = ReactiveCollection / SyncReactiveCollection| {
        let rows = Rows::new(&scope, id, by_score);
        rows.upsert((1, 10));
        scope.subscribe(rows.top_k_signal(1), |_| {}).detach();
        scope.subscribe(rows.get_signal(1), |_| {}).detach();
        let sum = rows.aggregate_signal(|rows: &[Row]| rows.len());
        scope.subscribe(sum, |_| {}).detach();
        let child = scope.child_scope();
        let weak = scope.downgrade();
        drop((rows, scope));
        assert!(weak.upgrade().is_none(), "reference cycle");
        assert!(!child.is_disposed(), "a dropped parent disposes nothing");
    }
);

on_both!(
    scope_drops_with_a_store_attached,
    sync_scope_drops_with_a_store_attached,
    |scope, Store = MapStore / SyncMapStore| {
        let store = Store::<u32, i64>::new(&scope);
        scope.subscribe(store.field(1), |_| {}).detach();
        let _ = scope.get(store.field(2));
        let weak = scope.downgrade();
        drop((store, scope));
        assert!(weak.upgrade().is_none(), "reference cycle");
    }
);

on_both!(
    scope_drops_with_a_transactional_collection_attached,
    sync_scope_drops_with_a_transactional_collection_attached,
    |scope, Rows = TransactionalCollection / SyncTransactionalCollection| {
        let rows = Rows::new(&scope, id, by_score);
        rows.edit(|e| e.upsert((1, 10)));
        scope.subscribe(rows.top_k_signal(1), |_| {}).detach();
        let sum = rows.aggregate_signal(|rows: &[Row]| rows.len());
        scope.subscribe(sum, |_| {}).detach();
        let weak = scope.downgrade();
        drop((rows, scope));
        assert!(weak.upgrade().is_none(), "reference cycle");
    }
);

macro_rules! draft_reads {
    ($test:ident, $Scope:ident, $Draft:ident, $Reactive:ident, $Pure:ident, $Tx:ident) => {
        #[test]
        fn $test() {
            let scope = $Scope::new();
            let total = scope.atom(0i64);
            let nodes = scope.live_node_count();

            // The signal a draft read is gone, but what it showed has not changed.
            let rows = $Reactive::new(&scope, id, by_score);
            rows.upsert((1, 10));
            let mut draft = $Draft::new(&scope);
            let row = rows.get_signal(1);
            let score = draft.get(row).unwrap().unwrap().1;
            scope.dispose(row);
            draft.set(total, score).unwrap();
            draft.commit_verified().unwrap();
            assert_eq!(scope.get(total), 10);
            drop(draft);

            // A change is still a conflict.
            let mut draft = $Draft::new(&scope);
            let row = rows.get_signal(1);
            draft.get(row).unwrap();
            scope.dispose(row);
            rows.upsert((1, 11));
            draft.set(total, 0).unwrap();
            assert!(matches!(
                draft.commit_verified(),
                Err(DraftError::StmConflict { .. })
            ));
            drop((draft, rows));

            // The whole collection is gone.
            let pure = $Pure::new(&scope, id, |r: &Row| Reverse(r.1));
            let tx = $Tx::new(&scope, id, by_score);
            pure.upsert((1, 20));
            tx.edit(|e| e.upsert((1, 30)));
            let sum = |rows: &[Row]| rows.iter().map(|r| r.1).sum::<i64>();
            let (a, b) = (pure.aggregate_signal(sum), tx.aggregate_signal(sum));
            let mut draft = $Draft::new(&scope);
            let read = draft.get(a).unwrap() + draft.get(b).unwrap();
            scope.dispose(a);
            scope.dispose(b);
            drop((pure, tx));
            draft.set(total, read).unwrap();
            draft.commit_verified().unwrap();
            assert_eq!(scope.get(total), 50);
            assert_eq!(
                scope.live_node_count(),
                nodes,
                "a closed draft holds nothing"
            );

            // A draft that never commits releases what it read, too.
            let tx = $Tx::new(&scope, id, by_score);
            let len = tx.len_signal();
            let mut draft = $Draft::new(&scope);
            draft.get(len).unwrap();
            scope.dispose(len);
            drop(tx);
            draft.discard();
            assert_eq!(scope.live_node_count(), nodes);
        }
    };
}
draft_reads!(
    a_draft_verifies_reads_whose_signal_or_collection_is_gone,
    Scope,
    Draft,
    ReactiveCollection,
    PureReactiveCollection,
    TransactionalCollection
);
draft_reads!(
    a_sync_draft_verifies_reads_whose_signal_or_collection_is_gone,
    SyncScope,
    SyncDraft,
    SyncReactiveCollection,
    SyncPureReactiveCollection,
    SyncTransactionalCollection
);

#[test]
fn a_draft_verifies_direct_reads_of_a_dropped_transactional_collection() {
    let scope = Scope::new();
    let total = scope.atom(0i64);
    let rows = TransactionalCollection::new(&scope, id, by_score);
    rows.edit(|e| e.upsert((1, 10)));

    let mut draft = Draft::new(&scope);
    draft
        .run(|| scope.set(total, rows.get(&1).unwrap().1))
        .unwrap();
    let other = rows.clone();
    drop(rows);
    other.edit(|e| e.upsert((1, 11)));
    drop(other);
    assert!(matches!(
        draft.commit_verified(),
        Err(DraftError::StmConflict { .. })
    ));

    let rows = TransactionalCollection::new(&scope, id, by_score);
    let mut draft = Draft::new(&scope);
    draft
        .run(|| scope.set(total, i64::try_from(rows.len()).unwrap() + 7))
        .unwrap();
    drop(rows);
    draft.commit_verified().unwrap();
    assert_eq!(scope.get(total), 7);
    drop(draft);
    assert_eq!(scope.live_node_count(), 1);
}

/// The version of the base value and the version that effects saw count separately, and a rollback
/// used to mix them up where they happened to be equal.
#[test]
fn a_failed_settle_tells_subscribers_that_the_optimistic_value_is_gone() {
    for base_writes in 0..4i64 {
        for batched in [false, true] {
            let scope = Scope::new();
            let a = scope.atom(2i64);
            let mut layer = OptimisticLayer::new(&scope);
            layer.update(a, |_| 100);
            let seen = Rc::new(Cell::new(0));
            let last = Rc::clone(&seen);
            let _sub = scope.subscribe(a, move |v| last.set(*v));
            seen.set(scope.get(a));
            for i in 0..base_writes {
                scope.set(a, 3 + i);
            }
            let mut settle = || {
                let failed: Result<(), ()> = layer.try_settle(|| {
                    scope.set(a, 50);
                    Err(())
                });
                assert!(failed.is_err());
            };
            if batched {
                scope.batch(settle);
            } else {
                settle();
            }
            assert_eq!(
                (scope.get(a), seen.get()),
                (
                    if base_writes == 0 { 2 } else { 2 + base_writes },
                    scope.get(a)
                ),
                "{base_writes} base writes, batched: {batched}"
            );
        }
    }
}

/// A layer that is gone has moved the version that effects see, but not the one of the base value.
#[test]
fn a_failed_settle_does_not_swallow_a_pending_change() {
    for earlier_layers in 0..3 {
        let scope = Scope::new();
        let a = scope.atom(1i64);
        let seen = Rc::new(RefCell::new(Vec::new()));
        let log = Rc::clone(&seen);
        let _sub = scope.subscribe(a, move |v| log.borrow_mut().push(*v));
        for writes in 1..4 {
            scope.batch(|| {
                for _ in 0..earlier_layers {
                    let mut gone = OptimisticLayer::new(&scope);
                    gone.update(a, |v| v + 100);
                    gone.revert();
                }
                (0..writes).for_each(|_| scope.update(a, |v| v + 1));
                let failed: Result<(), ()> = OptimisticLayer::new(&scope).try_settle(|| {
                    scope.set(a, 50);
                    Err(())
                });
                assert!(failed.is_err());
            });
            assert_eq!(seen.borrow().last(), Some(&scope.get(a)));
        }
        let runs = seen.borrow().len();
        let failed: Result<(), ()> = OptimisticLayer::new(&scope).try_settle(|| {
            scope.set(a, 50);
            Err(())
        });
        assert!(failed.is_err());
        assert_eq!(seen.borrow().len(), runs, "nothing changed in the end");
    }
}

#[test]
fn a_second_panic_while_a_settle_rolls_back_does_not_abort() {
    let scope = Scope::new();
    let (a, b) = (scope.atom(1i64), scope.atom(1i64));
    let armed = Rc::new(Cell::new(false));
    let explode = Rc::clone(&armed);
    let mut sibling = OptimisticLayer::new(&scope);
    sibling.update(a, move |v| {
        assert!(!explode.get(), "sibling intent");
        v + 10
    });
    let mut layer = OptimisticLayer::new(&scope);
    layer.update(a, |v| v + 100);
    let payload = catch_unwind(AssertUnwindSafe(|| {
        layer.settle_with(|| {
            scope.set(a, 5);
            scope.set(b, 5);
            armed.set(true);
            panic!("settle");
        });
    }))
    .unwrap_err();
    assert_eq!(payload.downcast_ref::<&str>(), Some(&"settle"));
    armed.set(false);
    assert_eq!(scope.get(b), 1);
    scope.set(a, 7);
    assert_eq!(scope.get(a), 17);
}
