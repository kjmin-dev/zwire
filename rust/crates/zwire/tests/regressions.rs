//! Regression tests for change-feed ordering, stale store signals, and rows whose destructor re-enters their collection.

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
