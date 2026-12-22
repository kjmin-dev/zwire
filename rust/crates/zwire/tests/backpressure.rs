//! What writers and slow or blocked listeners of a thread-safe collection cost each other.
#![cfg(feature = "sync")]

use core::cell::Cell;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;

use zwire::prelude::*;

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

#[test]
fn a_listener_may_wait_for_other_writers() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, id, by_score);
        let delivered = Arc::new(AtomicUsize::new(0));
        let (count, target) = (Arc::clone(&delivered), rows.clone());
        let _fan_out = rows.subscribe_changes(move |changes| {
            if changes == [CollectionChange::Upsert((0, 0))] {
                thread::scope(|s| {
                    for t in 1..3u32 {
                        let target = &target;
                        s.spawn(move || (0..100).for_each(|i| target.upsert((t * 1000 + i, 1))));
                    }
                });
            }
            count.fetch_add(1, Ordering::SeqCst);
        });
        rows.upsert((0, 0));
        assert_eq!(rows.len(), 201);
        assert_eq!(delivered.load(Ordering::SeqCst), 201);
    });
}

#[test]
fn a_writer_may_hold_a_lock_that_a_listener_needs() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, id, by_score);
        let guarded = Arc::new(Mutex::new(0u32));
        let in_listener = Arc::clone(&guarded);
        let _slow = rows.subscribe_changes(move |changes| {
            if let [CollectionChange::Upsert((0..1000, _))] = changes {
                thread::sleep(Duration::from_micros(20));
                *in_listener.lock().unwrap() += 1;
            }
        });
        thread::scope(|s| {
            s.spawn(|| (0..1000).for_each(|i| rows.upsert((i, 0))));
            s.spawn(|| {
                for i in 0..1000 {
                    let _held = guarded.lock().unwrap();
                    rows.upsert((1000 + i, 0));
                }
            });
        });
        assert_eq!(rows.len(), 2000);
        assert_eq!(*guarded.lock().unwrap(), 1000);
    });
}

#[test]
fn a_stuck_listener_neither_stops_other_writers_nor_loses_their_changes() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, id, by_score);
        let (stuck, stuck_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let order = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&order);
        let _listener = rows.subscribe_changes(move |changes| {
            if let [CollectionChange::Upsert((row, _))] = changes {
                seen.lock().unwrap().push(*row);
                if *row == 0 {
                    stuck.send(()).unwrap();
                    release_rx.lock().unwrap().recv().unwrap();
                }
            }
        });
        thread::scope(|s| {
            s.spawn(|| rows.upsert((0, 0)));
            stuck_rx.recv().unwrap();
            (1..1000).for_each(|i| rows.upsert((i, 0)));
            assert_eq!(*order.lock().unwrap(), [0]);
            release.send(()).unwrap();
        });
        assert_eq!(*order.lock().unwrap(), (0..1000).collect::<Vec<_>>());
    });
}

#[test]
fn writes_made_by_effects_return_while_others_keep_writing() {
    const BOUND: usize = 200;
    std::thread_local!(static DELIVERED_HERE: Cell<usize> = const { Cell::new(0) });
    with_watchdog(|| {
        let scope = SyncScope::new();
        let rows = SyncReactiveCollection::new(&scope, id, by_score);
        let delivered = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&delivered);
        let _slow = rows.subscribe_changes(move |_| {
            DELIVERED_HERE.set(DELIVERED_HERE.get() + 1);
            count.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_micros(50));
        });
        let write =
            move |rows: &SyncReactiveCollection<Row, u32, _, _>, row, written: &AtomicUsize| {
                DELIVERED_HERE.set(0);
                rows.upsert(row);
                written.fetch_add(1, Ordering::SeqCst);
                assert!(DELIVERED_HERE.get() <= BOUND, "one write did all the work");
            };
        let written = Arc::new(AtomicUsize::new(0));
        let tick = scope.atom(0i64);
        let (target, count) = (rows.clone(), Arc::clone(&written));
        let _effect = scope.subscribe(tick, move |tick| write(&target, (1, *tick), &count));
        thread::scope(|s| {
            s.spawn(|| (1..2000).for_each(|i| scope.set(tick, i)));
            s.spawn(|| (0..500).for_each(|i| write(&rows, (2, i), &written)));
        });
        assert_eq!(
            delivered.load(Ordering::SeqCst),
            written.load(Ordering::SeqCst)
        );
    });
}
