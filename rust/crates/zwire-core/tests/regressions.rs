//! Regression tests for overlapping evaluations, user drops under internal guards, and panics
//! that overlap an unwind.
#![cfg(feature = "sync")]

use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::panic::catch_unwind;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use zwire_core::{Scope, SyncScope};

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

// ---------------------------------------------------------------------------
// Projections
// ---------------------------------------------------------------------------

#[test]
fn sync_projection_attempt_discarded_by_a_concurrent_write_is_not_recorded_as_current() {
    let scope = SyncScope::new();
    let a = scope.atom(0i64);
    let b = scope.atom(0i64);
    let weak = scope.downgrade();
    let interfered = AtomicBool::new(false);
    let projection = scope.projection(0i64, move |cx, draft| {
        let next = cx.get(a);
        let _ = cx.get(b);
        if next == 1 && !interfered.swap(true, Ordering::SeqCst) {
            // Stands in for another thread writing while this evaluation is in flight.
            weak.upgrade().unwrap().set(b, 7);
        }
        let changed = *draft != next;
        *draft = next;
        changed
    });
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let _sub = scope.subscribe(projection, move |v| sink.lock().unwrap().push(*v));

    scope.set(a, 1);

    assert_eq!(scope.get(projection), 1);
    assert_eq!(*seen.lock().unwrap(), [1]);
}

#[test]
fn sync_projection_overlapping_evaluation_from_older_inputs_cannot_win() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let a = scope.atom(1i64);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let resume_rx = Mutex::new(resume_rx);
        let first = AtomicBool::new(true);
        let projection = scope.projection(0i64, move |cx, draft| {
            let next = cx.get(a);
            if first.swap(false, Ordering::SeqCst) {
                entered_tx.send(()).unwrap();
                // A second evaluation must be able to finish while this one is suspended.
                resume_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .expect("a lock was held across the user closure");
            }
            let changed = *draft != next;
            *draft = next;
            changed
        });

        let slow = {
            let scope = scope.clone();
            thread::spawn(move || scope.get(projection))
        };
        entered_rx.recv().unwrap();
        scope.set(a, 2);
        assert_eq!(scope.get(projection), 2);
        resume_tx.send(()).unwrap();

        assert_eq!(slow.join().unwrap(), 2);
        assert_eq!(scope.get(projection), 2);
    });
}

#[test]
fn sync_projection_never_goes_stale_under_concurrent_readers() {
    for round in 0..400i64 {
        let scope = SyncScope::new();
        let a = scope.atom(0i64);
        let projection = scope.projection(0i64, move |cx, draft| {
            let next = cx.get(a);
            for i in 0..200u64 {
                core::hint::black_box(i);
            }
            let changed = *draft != next;
            *draft = next;
            changed
        });
        assert_eq!(scope.get(projection), 0);
        scope.set(a, round + 1);
        let barrier = Barrier::new(4);
        thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    barrier.wait();
                    assert_eq!(scope.get(projection), round + 1);
                });
            }
        });
        assert_eq!(scope.get(projection), round + 1, "round {round}");
    }
}

#[test]
fn unpublished_projection_mutations_stay_in_the_draft() {
    // Publishes only every third step; the steps in between still accumulate.
    let step = |tick: i64, draft: &mut (i64, i64)| {
        draft.0 += tick;
        let publish = draft.0 - draft.1 >= 3;
        if publish {
            draft.1 = draft.0;
        }
        publish
    };

    let scope = Scope::new();
    let tick = scope.atom(0i64);
    let local = scope.projection((0i64, 0i64), move |cx, draft| step(cx.get(tick), draft));
    let sync = SyncScope::new();
    let sync_tick = sync.atom(0i64);
    let shared = sync.projection((0i64, 0i64), move |cx, draft| {
        step(cx.get(sync_tick), draft)
    });
    let _a = scope.subscribe(local, |_| {});
    let _b = sync.subscribe(shared, |_| {});

    for (next, published) in [(1, 0), (2, 3), (1, 3), (2, 6)] {
        scope.set(tick, next);
        sync.set(sync_tick, next);
        assert_eq!(scope.get(local).1, published);
        assert_eq!(sync.get(shared).1, published);
    }
}

#[test]
fn projection_publishes_after_a_panic_left_the_draft_ahead_of_the_value() {
    fn check(get: impl Fn() -> i64, write: impl Fn(i64)) {
        assert_eq!(get(), 0);
        write(1);
        assert!(catch_unwind(AssertUnwindSafe(&get)).is_err());
        assert_eq!(get(), 1);
    }
    let panicked = Arc::new(AtomicBool::new(false));
    let step = move |next: i64, draft: &mut i64| {
        let changed = *draft != next;
        *draft = next;
        assert!(next != 1 || panicked.swap(true, Ordering::SeqCst), "once");
        changed
    };

    let scope = Scope::new();
    let a = scope.atom(0i64);
    let local_step = step.clone();
    let p = scope.projection(0i64, move |cx, draft| local_step(cx.get(a), draft));
    check(|| scope.get(p), |v| scope.set(a, v));

    // The clone shared `panicked`, so give the thread-safe variant its own flag.
    let panicked = AtomicBool::new(false);
    let scope = SyncScope::new();
    let a = scope.atom(0i64);
    let p = scope.projection(0i64, move |cx, draft| {
        let next = cx.get(a);
        let changed = *draft != next;
        *draft = next;
        assert!(next != 1 || panicked.swap(true, Ordering::SeqCst), "once");
        changed
    });
    check(|| scope.get(p), |v| scope.set(a, v));
    drop(step);
}

#[test]
fn a_sustained_write_storm_does_not_trap_a_reader() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let a = scope.atom(0i64);
        let weak = scope.downgrade();
        let storm = Arc::new(AtomicBool::new(false));
        let raging = Arc::clone(&storm);
        // Every evaluation invalidates its own input without changing its result, so the reader
        // never finds a clean dependency.
        let inner = scope.computed(move |cx| {
            let v = cx.get(a);
            if raging.load(Ordering::SeqCst) {
                weak.upgrade().unwrap().set(a, v + 1);
            }
            0i64
        });
        let outer = scope.computed(move |cx| cx.get(inner));
        assert_eq!(scope.get(outer), 0);
        storm.store(true, Ordering::SeqCst);
        scope.set(a, -1);
        assert_eq!(scope.get(outer), 0);
    });
}
