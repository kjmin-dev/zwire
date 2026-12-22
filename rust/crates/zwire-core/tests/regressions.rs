//! Regression tests for overlapping evaluations, user drops under internal guards, and panics
//! that overlap an unwind.
#![cfg(feature = "sync")]

use core::cell::{Cell, RefCell};
use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::panic::catch_unwind;
use std::rc::Rc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use zwire_core::{
    Atom, AtomOptions, Computed, NodeId, Scope, Scoped, Subscription, SyncAtom, SyncCleanupFn,
    SyncComputed, SyncComputedOptions, SyncScope, SyncSubscription, WatchOptions, WeakScope,
    WeakSyncScope,
};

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

/// Runs `body` in a child process so that an abort fails one test instead of the whole suite.
fn in_child(test: &str, body: impl FnOnce()) {
    const KEY: &str = "ZWIRE_REGRESSION_CHILD";
    if std::env::var(KEY).as_deref() == Ok(test) {
        body();
        return;
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--nocapture"])
        .env(KEY, test)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{test} failed in a child process ({}):\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
}

fn message(payload: &(dyn core::any::Any + Send)) -> &str {
    payload.downcast_ref::<&str>().copied().unwrap_or("?")
}

/// Payload whose destructor reads and writes its own scope.
struct TouchOnDrop {
    scope: WeakSyncScope,
    drops: SyncAtom<i64>,
}

impl Drop for TouchOnDrop {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.upgrade() {
            scope.update(self.drops, |n| n + 1);
        }
    }
}

struct LocalTouch {
    scope: WeakScope,
    drops: Atom<i64>,
}

impl LocalTouch {
    fn new(scope: &Scope, drops: Atom<i64>) -> Self {
        Self {
            scope: scope.downgrade(),
            drops,
        }
    }
}

impl Drop for LocalTouch {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.upgrade() {
            scope.update(self.drops, |n| n + 1);
        }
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

// ---------------------------------------------------------------------------
// User values and closures dropped by the engine
// ---------------------------------------------------------------------------

#[test]
fn sync_equal_recomputation_drops_the_discarded_value_unlocked() {
    struct Keyed(
        i64,
        #[expect(dead_code, reason = "dropped for effect")] TouchOnDrop,
    );

    with_watchdog(|| {
        let scope = SyncScope::new();
        let a = scope.atom(1i64);
        let drops = scope.atom(0i64);
        let weak = scope.downgrade();
        let c = scope.computed_with(
            move |cx, _| {
                let touch = TouchOnDrop {
                    scope: weak.clone(),
                    drops,
                };
                Keyed(cx.get(a) / 10, touch)
            },
            SyncComputedOptions::new().equals(|x: &Keyed, y: &Keyed| x.0 == y.0),
        );
        assert_eq!(scope.with(c, |k| k.0), 0);
        scope.set(a, 2);
        assert_eq!(scope.with(c, |k| k.0), 0);
        assert_eq!(scope.get(drops), 1);
        scope.set(a, 10);
        assert_eq!(scope.with(c, |k| k.0), 1);
        assert_eq!(scope.get(drops), 2);
        assert!(scope.dispose(c));
        assert_eq!(scope.get(drops), 3);
    });
}

#[test]
fn hooks_on_a_disposed_signal_are_dropped_outside_the_guard() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let drops = scope.atom(0i64);
        let gone = scope.atom(0i64);
        scope.dispose(gone);
        let touch = || TouchOnDrop {
            scope: scope.downgrade(),
            drops,
        };
        let (watched, unwatched) = (touch(), touch());
        drop(scope.on_watched(gone, move || {
            let _ = &watched;
            None
        }));
        drop(scope.on_unwatched(gone, move || {
            let _ = &unwatched;
        }));
        assert_eq!(scope.get(drops), 2);
    });

    let scope = Scope::new();
    let drops = scope.atom(0i64);
    let gone = scope.atom(0i64);
    scope.dispose(gone);
    let (watched, unwatched) = (
        LocalTouch::new(&scope, drops),
        LocalTouch::new(&scope, drops),
    );
    drop(scope.on_watched(gone, move || {
        let _ = &watched;
        None
    }));
    drop(scope.on_unwatched(gone, move || {
        let _ = &unwatched;
    }));
    assert_eq!(scope.get(drops), 2);
}

#[test]
fn replaced_buffers_and_flush_hooks_are_dropped_outside_the_guard() {
    use zwire_core::internal::{
        alloc_token, buffer_hydrated_value, delete_hydrated_key, remove_flush_hook,
        schedule_flush_hook,
    };
    let scope = Scope::new();
    let drops = scope.atom(0i64);
    let buffer =
        || buffer_hydrated_value(&scope, "k".into(), Rc::new(LocalTouch::new(&scope, drops)));
    buffer();
    buffer();
    assert_eq!(scope.get(drops), 1);
    delete_hydrated_key(&scope, "k");
    assert_eq!(scope.get(drops), 2);

    let token = alloc_token(&scope);
    let touch = LocalTouch::new(&scope, drops);
    scope.batch(|| {
        schedule_flush_hook(
            &scope,
            token,
            Rc::new(move || {
                let _ = &touch;
            }),
        );
        remove_flush_hook(&scope, token);
    });
    assert_eq!(scope.get(drops), 3);
}

#[test]
fn an_effect_cleanup_may_dispose_its_own_effect() {
    type Slot = Rc<RefCell<Option<Subscription>>>;
    let scope = Scope::new();
    let a = scope.atom(0i64);
    let runs = Rc::new(Cell::new(0));
    for kind in 0..3 {
        let slot = Slot::default();
        let (cleanup_slot, count) = (Rc::clone(&slot), Rc::clone(&runs));
        let body = move || -> Option<zwire_core::CleanupFn> {
            count.update(|n| n + 1);
            let slot = Rc::clone(&cleanup_slot);
            Some(Box::new(move || drop(slot.borrow_mut().take())))
        };
        let sub = match kind {
            0 => scope.effect(move |cx| {
                let _ = cx.get(a);
                body()
            }),
            1 => scope.split_effect(move |cx| cx.get(a), move |_, _| body()),
            _ => scope.watch(a, move |_, _| body(), WatchOptions { immediate: true }),
        };
        *slot.borrow_mut() = Some(sub);
        runs.set(0);
        scope.update(a, |v| v + 1);
        scope.update(a, |v| v + 1);
        assert_eq!(runs.get(), 0, "variant {kind} ran after disposing itself");
        assert!(slot.borrow().is_none());
    }
}

// ---------------------------------------------------------------------------
// Panics overlapping an unwind
// ---------------------------------------------------------------------------

#[test]
fn batch_panic_survives_panicking_subscribers() {
    in_child("batch_panic_survives_panicking_subscribers", || {
        let scope = Scope::new();
        let a = scope.atom(0i64);
        let armed = Rc::new(Cell::new(true));
        let trip = Rc::clone(&armed);
        let _bad = scope.subscribe(a, move |_| assert!(!trip.get(), "subscriber"));
        let trip = Rc::clone(&armed);
        let _worse = scope.effect(move |cx| {
            assert!(cx.get(a) == 0 || !trip.get(), "effect");
            None
        });
        let seen = Rc::new(Cell::new(0));
        let sink = Rc::clone(&seen);
        let _good = scope.subscribe(a, move |v| sink.set(*v));

        let payload = catch_unwind(AssertUnwindSafe(|| {
            scope.batch(|| {
                scope.batch(|| {
                    scope.set(a, 1);
                    panic!("body");
                });
            });
        }))
        .unwrap_err();
        assert_eq!(message(&*payload), "body");
        assert_eq!(seen.get(), 1, "sibling effects still drain");

        armed.set(false);
        scope.set(a, 2);
        assert_eq!(seen.get(), 2, "the scope stays usable");
        // Outside an unwind the subscriber panic still reaches the writer.
        armed.set(true);
        let payload = catch_unwind(AssertUnwindSafe(|| scope.set(a, 3))).unwrap_err();
        assert_eq!(message(&*payload), "subscriber");
        assert_eq!(seen.get(), 3);
    });
}

#[test]
fn sync_batch_panic_survives_panicking_subscribers() {
    in_child("sync_batch_panic_survives_panicking_subscribers", || {
        let scope = SyncScope::new();
        let a = scope.atom(0i64);
        let _bad = scope.subscribe(a, |v| assert!(*v != 1, "subscriber"));
        let seen = Arc::new(AtomicUsize::new(0));
        let sink = Arc::clone(&seen);
        let _good = scope.subscribe(a, move |v| {
            sink.store(usize::try_from(*v).unwrap(), Ordering::SeqCst);
        });
        let payload = catch_unwind(AssertUnwindSafe(|| {
            scope.batch(|| {
                scope.set(a, 1);
                panic!("body");
            });
        }))
        .unwrap_err();
        assert_eq!(message(&*payload), "body");
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        scope.set(a, 2);
        assert_eq!(seen.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn disposal_during_an_unwind_contains_subscriber_panics() {
    struct DisposeOnDrop(Scope, Computed<i64>);
    impl Drop for DisposeOnDrop {
        fn drop(&mut self) {
            self.0.dispose(self.1);
        }
    }
    struct SyncDisposeOnDrop(SyncScope, SyncComputed<i64>);
    impl Drop for SyncDisposeOnDrop {
        fn drop(&mut self) {
            self.0.dispose(self.1);
        }
    }

    in_child(
        "disposal_during_an_unwind_contains_subscriber_panics",
        || {
            let scope = Scope::new();
            let inner = scope.computed(|_| 1i64);
            let outer = scope.computed(move |cx| cx.try_get(inner).unwrap_or(-1));
            let _sub = scope.subscribe(outer, |_| panic!("subscriber"));
            let payload = catch_unwind(AssertUnwindSafe(|| {
                let _guard = DisposeOnDrop(scope.clone(), inner);
                panic!("body");
            }))
            .unwrap_err();
            assert_eq!(message(&*payload), "body");

            let scope = SyncScope::new();
            let inner = scope.computed(|_| 1i64);
            let outer = scope.computed(move |cx| cx.try_get(inner).unwrap_or(-1));
            let _sub = scope.subscribe(outer, |_| panic!("subscriber"));
            let payload = catch_unwind(AssertUnwindSafe(|| {
                let _guard = SyncDisposeOnDrop(scope.clone(), inner);
                panic!("body");
            }))
            .unwrap_err();
            assert_eq!(message(&*payload), "body");
        },
    );
}

#[test]
fn dispose_scope_finishes_after_panicking_cleanups_and_reports_the_first() {
    in_child(
        "dispose_scope_finishes_after_panicking_cleanups_and_reports_the_first",
        || {
            let scope = Scope::new();
            let order = Rc::new(RefCell::new(Vec::new()));
            let log = |name: &'static str| {
                let order = Rc::clone(&order);
                move || order.borrow_mut().push(name)
            };
            let _live = scope.atom(1i64);
            scope.on_dispose(log("scope"));
            scope.on_dispose(|| panic!("scope cleanup"));

            let payload = catch_unwind(AssertUnwindSafe(|| {
                let mut root = scope.owner();
                root.on_cleanup(log("root"));
                let mut left = root.child_root();
                left.on_cleanup(log("left"));
                let mut right = root.child_root();
                right.on_cleanup(log("right"));
                right.on_cleanup(|| panic!("right cleanup"));
                let mut other = scope.owner();
                other.on_cleanup(|| panic!("other cleanup"));
                scope.dispose_scope();
            }))
            .unwrap_err();

            assert_eq!(message(&*payload), "other cleanup");
            assert_eq!(*order.borrow(), ["right", "left", "root", "scope"]);
            assert_eq!(scope.live_node_count(), 0);
            assert!(scope.is_disposed());
        },
    );
}

#[test]
fn dropping_a_scoped_value_during_an_unwind_contains_cleanup_panics() {
    in_child(
        "dropping_a_scoped_value_during_an_unwind_contains_cleanup_panics",
        || {
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let payload = catch_unwind(AssertUnwindSafe(|| {
                let _scoped = Scoped::new(|scope| {
                    scope.on_dispose(move || flag.set(true));
                    scope.on_dispose(|| panic!("cleanup"));
                });
                panic!("body");
            }))
            .unwrap_err();
            assert_eq!(message(&*payload), "body");
            assert!(ran.get());
        },
    );
}

#[test]
fn sync_dispose_scope_finishes_when_a_value_panics_on_drop() {
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            assert!(thread::panicking(), "bomb");
        }
    }
    in_child(
        "sync_dispose_scope_finishes_when_a_value_panics_on_drop",
        || {
            let scope = SyncScope::new();
            let _live = scope.atom(1i64);
            let _bomb: SyncAtom<Bomb> =
                scope.atom_with(Bomb, zwire_core::SyncAtomOptions::new().label("bomb"));
            let ran = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&ran);
            scope.on_dispose(move || flag.store(true, Ordering::SeqCst));
            assert!(catch_unwind(AssertUnwindSafe(|| scope.dispose_scope())).is_err());
            assert!(ran.load(Ordering::SeqCst));
            assert_eq!(scope.live_node_count(), 0);

            let scope = Scope::new();
            let live: Atom<i64> = scope.atom(1i64);
            let _bomb = scope.atom_with(Bomb, AtomOptions::new());
            let id: NodeId = live.id();
            assert!(catch_unwind(AssertUnwindSafe(|| scope.dispose_scope())).is_err());
            assert!(!scope.dispose_id(id));
        },
    );
}

/// Records its drop, then panics.
struct Bomb(&'static str, Arc<Mutex<Vec<&'static str>>>);

impl PartialEq for Bomb {
    fn eq(&self, _: &Self) -> bool {
        false
    }
}

impl Drop for Bomb {
    fn drop(&mut self) {
        self.1.lock().unwrap().push(self.0);
        panic!("{}", self.0);
    }
}

#[test]
fn sync_owner_disposal_finishes_when_values_panic_on_drop() {
    in_child(
        "sync_owner_disposal_finishes_when_values_panic_on_drop",
        || {
            let log = Arc::new(Mutex::new(Vec::new()));
            let scope = SyncScope::new();
            let mut parent = scope.create_root();
            let sink = Arc::clone(&log);
            parent.on_cleanup(move || sink.lock().unwrap().push("parent"));
            // Left for its parent to dispose.
            let mut child = core::mem::ManuallyDrop::new(parent.child());
            child.atom(Bomb("a", Arc::clone(&log)));
            child.atom(Bomb("b", Arc::clone(&log)));
            let panic = catch_unwind(AssertUnwindSafe(|| parent.dispose())).unwrap_err();
            assert_eq!(panic.downcast_ref::<String>().unwrap(), "b");
            assert_eq!(*log.lock().unwrap(), ["b", "a", "parent"]);
            assert_eq!(scope.live_node_count(), 0);
        },
    );
}

#[test]
fn sync_cleanup_panics_surface_after_the_teardown() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let scope = SyncScope::new();
    for name in ["first", "second"] {
        let sink = Arc::clone(&log);
        scope.on_dispose(move || {
            sink.lock().unwrap().push(name);
            panic!("{name}");
        });
    }
    let panic = catch_unwind(AssertUnwindSafe(|| scope.dispose_scope())).unwrap_err();
    assert_eq!(panic.downcast_ref::<String>().unwrap(), "second");
    assert_eq!(*log.lock().unwrap(), ["second", "first"]);
    assert!(scope.is_disposed());
}

// ---------------------------------------------------------------------------
// Overlapping runs of one effect
// ---------------------------------------------------------------------------

#[test]
fn an_effect_whose_run_was_overtaken_runs_again() {
    with_watchdog(|| {
        let scope = SyncScope::new();
        let a = scope.atom(0i64);
        let b = scope.atom(0i64);
        // Changing `a` once the effect is linked makes `effect` run the body a second time. The
        // batch keeps that run out of a flush, so that another thread can flush meanwhile.
        let weak = scope.downgrade();
        let _hook = scope.on_watched(a, move || {
            weak.upgrade().unwrap().set(a, 1);
            None
        });
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let resume_rx = Mutex::new(resume_rx);
        let suspended = AtomicBool::new(false);
        let seen = Arc::new(Mutex::new((0, 0)));
        let sink = Arc::clone(&seen);
        let starting = {
            let scope = scope.clone();
            thread::spawn(move || {
                scope.batch(|| {
                    scope.effect(move |cx| {
                        let inputs = (cx.get(a), cx.get(b));
                        if inputs.0 == 1 && !suspended.swap(true, Ordering::SeqCst) {
                            entered_tx.send(()).unwrap();
                            resume_rx.lock().unwrap().recv().unwrap();
                        }
                        *sink.lock().unwrap() = inputs;
                        None
                    })
                })
            })
        };
        entered_rx.recv().unwrap();
        // This thread runs the whole effect while the earlier run is still suspended.
        scope.set(b, 7);
        assert_eq!(*seen.lock().unwrap(), (1, 7));
        resume_tx.send(()).unwrap();
        let _effect = starting.join().unwrap();
        assert_eq!(*seen.lock().unwrap(), (1, 7));
    });
}

/// Starts an effect whose first run is suspended while another thread changes the signal, and
/// returns what the runs saw, in the order in which they finished. Every run but the last must
/// have been cleaned up.
fn runs_of_an_overtaken_start(
    start: impl FnOnce(&SyncScope, SyncAtom<i64>, EffectBody) -> SyncSubscription + Send + 'static,
) -> Vec<i64> {
    let scope = SyncScope::new();
    let a = scope.atom(0i64);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let resume_rx = Mutex::new(resume_rx);
    let first = AtomicBool::new(true);
    let runs = Arc::new(Mutex::new(Vec::new()));
    let live = Arc::new(Mutex::new(Vec::new()));
    let (record, active) = (Arc::clone(&runs), Arc::clone(&live));
    let body: EffectBody = Arc::new(move |v| {
        if first.swap(false, Ordering::SeqCst) {
            entered_tx.send(()).unwrap();
            resume_rx.lock().unwrap().recv().unwrap();
        }
        record.lock().unwrap().push(v);
        active.lock().unwrap().push(v);
        let active = Arc::clone(&active);
        Some(Box::new(move || {
            let mut active = active.lock().unwrap();
            let at = active.iter().position(|run| *run == v).unwrap();
            active.remove(at);
        }))
    });
    let starting = {
        let scope = scope.clone();
        thread::spawn(move || start(&scope, a, body))
    };
    entered_rx.recv().unwrap();
    scope.set(a, 1);
    resume_tx.send(()).unwrap();
    let effect = starting.join().unwrap();
    assert_eq!(*live.lock().unwrap(), [1], "resources of the last run");
    drop(effect);
    assert!(live.lock().unwrap().is_empty());
    let runs = runs.lock().unwrap();
    runs.clone()
}

type EffectBody = Arc<dyn Fn(i64) -> Option<SyncCleanupFn> + Send + Sync>;

#[test]
fn an_initial_run_that_was_overtaken_is_followed_by_one_with_the_latest_value() {
    with_watchdog(|| {
        let split = runs_of_an_overtaken_start(|scope, a, body| {
            scope.split_effect(move |cx| cx.get(a), move |v, _| body(*v))
        });
        assert_eq!(split, [1, 0, 1]);
        let watched = runs_of_an_overtaken_start(|scope, a, body| {
            let options = WatchOptions { immediate: true };
            scope.watch(a, move |_, v| body(*v), options)
        });
        assert_eq!(watched, [1, 0, 1]);
        let effect =
            runs_of_an_overtaken_start(|scope, a, body| scope.effect(move |cx| body(cx.get(a))));
        assert_eq!(effect, [0, 1]);
    });
}

#[test]
fn a_change_made_while_an_effect_subscribes_is_not_missed() {
    let starts: [fn(&SyncScope, SyncAtom<i64>, EffectBody) -> SyncSubscription; 3] = [
        |scope, a, body| scope.effect(move |cx| body(cx.get(a))),
        |scope, a, body| scope.split_effect(move |cx| cx.get(a), move |v, _| body(*v)),
        |scope, a, body| {
            let options = WatchOptions { immediate: true };
            scope.watch(a, move |_, v| body(*v), options)
        },
    ];
    for (kind, start) in starts.into_iter().enumerate() {
        let scope = SyncScope::new();
        let a = scope.atom(0i64);
        // Runs after the effect has read its first value and before it hears about changes.
        let weak = scope.downgrade();
        let _hook = scope.on_watched(a, move || {
            weak.upgrade().unwrap().set(a, 1);
            None
        });
        let seen = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&seen);
        let body: EffectBody = Arc::new(move |v| {
            *sink.lock().unwrap() = Some(v);
            None
        });
        let _effect = start(&scope, a, body);
        assert_eq!(*seen.lock().unwrap(), Some(1), "effect kind {kind}");
    }
}
