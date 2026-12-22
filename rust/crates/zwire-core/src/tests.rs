use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::Cell;
use core::cell::RefCell;

use crate::internal::{dep_link_count, is_unwatched, is_watching, sub_link_count};
use crate::{AtomOptions, Computed, CoreError, Scope};

#[test]
fn basic_atom_computed_subscribe_batch_and_untracked() {
    let scope = Scope::new();
    let a = scope.atom(1);
    let b = scope.atom(10);
    let prev_seen = Rc::new(RefCell::new(Vec::<Option<i32>>::new()));
    let prev_seen_c = Rc::clone(&prev_seen);

    let sum = scope.computed_with_prev(move |cx, prev: Option<&i32>| {
        prev_seen_c.borrow_mut().push(prev.copied());
        cx.get(a) + cx.get(b)
    });

    assert_eq!(scope.get(a), 1);
    assert_eq!(scope.get(sum), 11);
    assert_eq!(*prev_seen.borrow(), vec![None]);

    let seen = Rc::new(RefCell::new(Vec::<i32>::new()));
    let seen_c = Rc::clone(&seen);
    let mut sub = scope.subscribe(sum, move |v| seen_c.borrow_mut().push(*v));
    assert!(seen.borrow().is_empty(), "subscribe must not fire eagerly");

    scope.set(a, 2);
    assert_eq!(scope.get(sum), 12);
    assert_eq!(*seen.borrow(), vec![12]);
    assert_eq!(*prev_seen.borrow(), vec![None, Some(11)]);

    scope.update(a, |prev| prev + 3);
    assert_eq!(scope.get(a), 5);
    assert_eq!(scope.get(sum), 15);
    assert_eq!(*seen.borrow(), vec![12, 15]);

    // batch coalesces and returns inner value
    let ret = scope.batch(|| {
        scope.set(a, 10);
        scope.set(b, 20);
        "batch-result"
    });
    assert_eq!(ret, "batch-result");
    assert_eq!(scope.get(sum), 30);
    assert_eq!(*seen.borrow(), vec![12, 15, 30]);

    sub.unsubscribe();
    sub.unsubscribe(); // idempotent
    scope.set(a, 100);
    assert_eq!(*seen.borrow(), vec![12, 15, 30]);

    // untracked read does not create dependency
    let u = scope.atom(1);
    let u_runs = Rc::new(Cell::new(0usize));
    let u_runs_c = Rc::clone(&u_runs);
    let cu = scope.computed(move |cx| {
        u_runs_c.set(u_runs_c.get() + 1);
        cx.get(a) + cx.untracked(|ucx| ucx.get(u))
    });
    let _sub_u = scope.subscribe(cu, |_| {});
    assert_eq!(scope.get(cu), 101);
    assert_eq!(u_runs.get(), 1);
    scope.set(u, 999);
    assert_eq!(u_runs.get(), 1);
    assert_eq!(sub_link_count(&scope, u.id()), 0);
}

#[test]
fn non_clone_zero_copy_with_and_rc_reads() {
    struct Payload {
        label: String,
        count: usize,
    }

    let scope = Scope::new();
    let atom = scope.atom_with(
        Payload {
            label: String::from("alpha"),
            count: 3,
        },
        AtomOptions::new()
            .equals(|a: &Payload, b: &Payload| a.label == b.label && a.count == b.count),
    );
    let len = scope.computed(move |cx| cx.with(atom, |p| p.label.len() + p.count));
    assert_eq!(scope.get(len), 8);

    // Re-entrant read inside `.with(...)` never panics with BorrowMutError
    let combined = scope.with(atom, |p| p.count + scope.get(len));
    assert_eq!(combined, 11);

    let rc1 = scope.get_rc(atom);
    let rc2 = scope.get_rc(atom);
    assert!(Rc::ptr_eq(&rc1, &rc2));
}

#[test]
fn deep_50_layer_diamond_glitch_free() {
    let scope = Scope::new();
    let root = scope.atom(1i64);
    let mut cur_l: Computed<i64> = scope.computed(move |cx| cx.get(root) + 1);
    let mut cur_r: Computed<i64> = scope.computed(move |cx| cx.get(root) + 1);

    for _ in 0..49 {
        let pl = cur_l;
        let pr = cur_r;
        let next_l = scope.computed(move |cx| {
            let lv = cx.get(pl);
            let rv = cx.get(pr);
            assert_eq!(lv, rv, "glitch observed on left branch");
            lv + 1
        });
        let next_r = scope.computed(move |cx| {
            let lv = cx.get(pl);
            let rv = cx.get(pr);
            assert_eq!(lv, rv, "glitch observed on right branch");
            rv + 1
        });
        cur_l = next_l;
        cur_r = next_r;
    }

    let join = scope.computed(move |cx| {
        let lv = cx.get(cur_l);
        let rv = cx.get(cur_r);
        assert_eq!(lv, rv, "glitch observed at join");
        lv + rv
    });

    let seen = Rc::new(RefCell::new(Vec::new()));
    let seen_c = Rc::clone(&seen);
    let _sub = scope.subscribe(join, move |v| seen_c.borrow_mut().push(*v));
    assert_eq!(scope.get(join), 102);

    scope.set(root, 2);
    scope.set(root, 10);
    assert_eq!(*seen.borrow(), vec![104, 120]);
}

#[test]
fn early_cutoff_suppresses_downstream_recomputation() {
    let scope = Scope::new();
    let n = scope.atom(1);
    let parity = scope.computed(move |cx| cx.get(n) % 2);
    let downstream_runs = Rc::new(Cell::new(0usize));
    let dr = Rc::clone(&downstream_runs);
    let label = scope.computed(move |cx| {
        dr.set(dr.get() + 1);
        if cx.get(parity) == 0 { "even" } else { "odd" }
    });

    let seen = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let seen_c = Rc::clone(&seen);
    let _sub = scope.subscribe(label, move |v| seen_c.borrow_mut().push(*v));
    assert_eq!(scope.get(label), "odd");
    assert_eq!(downstream_runs.get(), 1);

    // Same parity (1 -> 3 -> 5): downstream must NOT recompute!
    scope.set(n, 3);
    scope.set(n, 5);
    assert_eq!(downstream_runs.get(), 1);
    assert!(seen.borrow().is_empty());

    // Parity changes (5 -> 6): downstream recomputes once!
    scope.set(n, 6);
    assert_eq!(downstream_runs.get(), 2);
    assert_eq!(*seen.borrow(), vec!["even"]);
}

#[test]
fn forward_only_unwatched_links_lazy_promotion_and_cascading_unwatch() {
    let scope = Scope::new();
    let a = scope.atom(1);
    let c1 = scope.computed(move |cx| cx.get(a) * 2);
    let c2 = scope.computed(move |cx| cx.get(c1) + 1);

    // Unwatched reads create forward-only links (0 upstream sub links!)
    assert_eq!(scope.get(c2), 3);
    assert!(is_unwatched(&scope, c1.id()));
    assert!(is_unwatched(&scope, c2.id()));
    assert_eq!(sub_link_count(&scope, a.id()), 0);
    assert_eq!(sub_link_count(&scope, c1.id()), 0);

    // Subscribing lazily promotes the entire chain to bidirectional watched links
    let sub = scope.subscribe(c2, |_| {});
    assert!(is_watching(&scope, a.id()));
    assert!(is_watching(&scope, c1.id()));
    assert!(is_watching(&scope, c2.id()));
    assert_eq!(sub_link_count(&scope, a.id()), 1);
    assert_eq!(sub_link_count(&scope, c1.id()), 1);

    // Dropping subscription cascades unwatch all the way upstream
    drop(sub);
    assert!(!is_watching(&scope, a.id()));
    assert!(is_unwatched(&scope, c1.id()));
    assert!(is_unwatched(&scope, c2.id()));
    assert_eq!(sub_link_count(&scope, a.id()), 0);
    assert_eq!(sub_link_count(&scope, c1.id()), 0);

    // Still reads fresh while unwatched
    scope.set(a, 10);
    assert_eq!(scope.get(c2), 21);
    assert_eq!(sub_link_count(&scope, a.id()), 0);
}

#[test]
fn nested_reread_c1_a_c2_a_has_zero_duplicate_links() {
    let scope = Scope::new();
    let a = scope.atom(5);
    let c2 = scope.computed(move |cx| cx.get(a) * 10);
    let c1 = scope.computed(move |cx| cx.get(a) + cx.get(c2) + cx.get(a));

    let _sub = scope.subscribe(c1, |_| {});
    assert_eq!(scope.get(c1), 60);
    assert_eq!(
        dep_link_count(&scope, c1.id()),
        2,
        "C1 must have exactly 2 deps (a, c2)"
    );
    assert_eq!(
        sub_link_count(&scope, a.id()),
        2,
        "a must have exactly 2 subs (c1, c2)"
    );
}

#[test]
fn dynamic_dependency_switching_trims_stale_links() {
    let scope = Scope::new();
    let toggle = scope.atom(true);
    let left = scope.atom(10);
    let right = scope.atom(20);
    let derived = scope.computed(move |cx| {
        if cx.get(toggle) {
            cx.get(left)
        } else {
            cx.get(right)
        }
    });

    let _sub = scope.subscribe(derived, |_| {});
    assert_eq!(scope.get(derived), 10);
    assert_eq!(sub_link_count(&scope, left.id()), 1);
    assert_eq!(sub_link_count(&scope, right.id()), 0);

    scope.set(toggle, false);
    assert_eq!(scope.get(derived), 20);
    assert_eq!(sub_link_count(&scope, left.id()), 0);
    assert_eq!(sub_link_count(&scope, right.id()), 1);
}

#[test]
fn cycle_detection_returns_err_and_recovers_cleanly() {
    let scope = Scope::new();
    let cell: Rc<RefCell<Option<Computed<i32>>>> = Rc::new(RefCell::new(None));
    let cell_c = Rc::clone(&cell);

    let cyclic = scope.computed(move |cx| {
        let me = cell_c.borrow().expect("set before read");
        match cx.try_get(me) {
            Ok(v) => v + 1,
            Err(CoreError::Cycle) => -999,
            Err(_) => -1,
        }
    });
    *cell.borrow_mut() = Some(cyclic);
    assert_eq!(scope.get(cyclic), -999);

    // Direct fallible cycle error check
    let cell2: Rc<RefCell<Option<Computed<Result<i32, CoreError>>>>> = Rc::new(RefCell::new(None));
    let cell2_c = Rc::clone(&cell2);
    let direct_cycle = scope.computed(move |cx| {
        let me = cell2_c.borrow().expect("set");
        cx.try_get(me)?
    });
    *cell2.borrow_mut() = Some(direct_cycle);
    assert_eq!(scope.get(direct_cycle), Err(CoreError::Cycle));
}

#[cfg(feature = "std")]
#[test]
fn failed_watch_runs_prior_cleanups_and_removes_the_provisional_effect() {
    let scope = Scope::new();
    let input = scope.atom(1);
    let events = Rc::new(RefCell::new(Vec::new()));
    let trace = Rc::clone(&events);
    let cleanup_failure = scope.on_watched(input, || Some(Box::new(|| panic!("cleanup failed"))));
    let _resource = scope.on_watched(input, move || {
        trace.borrow_mut().push("start");
        let trace = Rc::clone(&trace);
        Some(Box::new(move || trace.borrow_mut().push("stop")))
    });
    let weak = scope.downgrade();
    let failure = scope.on_watched(input, move || {
        weak.upgrade().unwrap().set(input, 2);
        panic!("startup failed");
    });
    let seen = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&seen);
    let result = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.subscribe(input, move |v| sink.borrow_mut().push(*v))
    }));
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"startup failed")
    );
    drop(cleanup_failure);
    assert_eq!(scope.live_node_count(), 1);
    assert_eq!(sub_link_count(&scope, input.id()), 0);
    scope.set(input, 3);
    assert!(seen.borrow().is_empty());
    drop(failure);
    let sink = Rc::clone(&seen);
    let sub = scope.subscribe(input, move |v| sink.borrow_mut().push(*v));
    scope.set(input, 4);
    drop(sub);
    assert_eq!(&*seen.borrow(), &[4]);
    assert_eq!(&*events.borrow(), &["start", "stop", "start", "stop"]);
}

#[test]
fn watched_and_unwatched_lifecycle_hooks_with_cleanup() {
    let scope = Scope::new();
    let events = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let e1 = Rc::clone(&events);
    let e2 = Rc::clone(&events);

    let a = scope.atom(0);
    let _g1 = scope.on_watched(a, move || {
        e1.borrow_mut().push("watched");
        let e1_clean = Rc::clone(&e1);
        Some(Box::new(move || {
            e1_clean.borrow_mut().push("cleanup");
        }))
    });
    let _g2 = scope.on_unwatched(a, move || {
        e2.borrow_mut().push("unwatched");
    });

    let mut s1 = scope.subscribe(a, |_| {});
    let mut s2 = scope.subscribe(a, |_| {});
    assert_eq!(*events.borrow(), vec!["watched"]);
    s1.unsubscribe();
    assert_eq!(*events.borrow(), vec!["watched"]);
    s2.unsubscribe();
    assert_eq!(*events.borrow(), vec!["watched", "cleanup", "unwatched"]);
}

#[test]
fn ssr_mode_isolates_scopes_and_silences_subscriptions() {
    let ssr1 = Scope::ssr();
    let ssr2 = Scope::ssr();
    let a1 = ssr1.atom(1);
    let a2 = ssr2.atom(2);
    let fired = Rc::new(Cell::new(false));
    let f_c = Rc::clone(&fired);
    let _sub = ssr1.subscribe(a1, move |_| f_c.set(true));

    ssr1.set(a1, 10);
    assert_eq!(ssr1.get(a1), 10);
    assert_eq!(ssr2.get(a2), 2);
    assert!(!fired.get(), "SSR scope must never invoke subscribers");
}

#[cfg(feature = "std")]
#[test]
fn equality_panic_retries_the_current_input() {
    for watched in [false, true] {
        let scope = Scope::new();
        let a = scope.atom(1);
        let fail = Rc::new(Cell::new(false));
        let flag = Rc::clone(&fail);
        let c = scope.computed_with(
            move |cx, _| cx.get(a) * 2,
            crate::ComputedOptions::new().equals(move |x, y| {
                assert!(!flag.replace(false), "comparison failed");
                x == y
            }),
        );
        assert_eq!(scope.get(c), 2);
        let _sub = watched.then(|| scope.subscribe(c, |_| {}));
        fail.set(true);
        let error = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            scope.set(a, 2);
            scope.get(c)
        }));
        assert!(error.is_err());
        assert_eq!(scope.get(c), 4);
        scope.set(a, 3);
        assert_eq!(scope.get(c), 6);
    }
}

#[cfg(feature = "std")]
#[test]
fn panicking_error_reporter_preserves_the_first_error_and_drains_siblings() {
    use crate::internal::{ScopeInstrumentation, register_instrumentation};
    let scope = Scope::new();
    let source = scope.atom(0);
    let other = scope.atom(0);
    let seen = Rc::new(RefCell::new(Vec::new()));
    let values = Rc::clone(&seen);
    let _bad = scope.subscribe(source, |_| panic!("listener failed"));
    let _good = scope.subscribe(other, move |v| values.borrow_mut().push(*v));
    let _inspector = register_instrumentation(
        &scope,
        ScopeInstrumentation {
            on_error: Some(Rc::new(|_, _| panic!("reporter failed"))),
            ..Default::default()
        },
    );
    let error = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.batch(|| {
            scope.set(source, 1);
            scope.set(other, 1);
        });
    }))
    .unwrap_err();
    assert_eq!(error.downcast_ref::<&str>(), Some(&"listener failed"));
    assert_eq!(&*seen.borrow(), &[1]);
    scope.set(other, 2);
    assert_eq!(&*seen.borrow(), &[1, 2]);
}

#[cfg(feature = "std")]
#[test]
fn panicking_subscriber_does_not_poison_queue_or_skip_siblings() {
    let scope = Scope::new();
    let a = scope.atom(0);
    let sibling_seen = Rc::new(RefCell::new(Vec::<i32>::new()));
    let s_c = Rc::clone(&sibling_seen);

    let _bad = scope.subscribe(a, |v| {
        assert!(*v != 1, "boom in subscriber 1");
    });
    let _good = scope.subscribe(a, move |v| {
        s_c.borrow_mut().push(*v);
    });

    let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.set(a, 1);
    }));
    assert!(res.is_err());
    // Sibling subscriber STILL received 1!
    assert_eq!(*sibling_seen.borrow(), vec![1]);

    // Subsequent writes work cleanly (queue not poisoned!)
    scope.set(a, 2);
    assert_eq!(*sibling_seen.borrow(), vec![1, 2]);
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_multithreaded_concurrent_updates_and_reentrant_subscribers() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;

    use crate::SyncScope;

    let scope = SyncScope::new();
    let a = scope.atom(0i64);
    let b = scope.atom(0i64);
    let sum = scope.computed(move |cx| cx.get(a) + cx.get(b));
    let doubled = scope.computed(move |cx| cx.get(sum) * 2);

    // Re-entrant subscriber reading `sum` inside callback must NEVER deadlock!
    let notifications = Arc::new(AtomicUsize::new(0));
    let notif_c = Arc::clone(&notifications);
    let sc_sub = scope.clone();
    let _sub = scope.subscribe(doubled, move |v| {
        assert_eq!(*v % 2, 0);
        let _reentrant = sc_sub.get(sum);
        notif_c.fetch_add(1, Ordering::Relaxed);
    });

    let mut handles = Vec::new();
    for t in 0..4 {
        let sc = scope.clone();
        handles.push(thread::spawn(move || {
            for i in 1..=100 {
                if t % 2 == 0 {
                    sc.set(a, i);
                } else {
                    sc.set(b, i);
                }
                let d = sc.get(doubled);
                assert_eq!(d % 2, 0);
            }
        }));
    }
    for h in handles {
        h.join().expect("worker thread panicked");
    }

    assert!(notifications.load(Ordering::Relaxed) > 0);
    // Once writers quiesce, derived graph must be 100% consistent with final atom values!
    let final_sum = scope.get(a) + scope.get(b);
    assert_eq!(scope.get(sum), final_sum);
    assert_eq!(scope.get(doubled), final_sum * 2);
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_high_contention_diamond_and_dynamic_deps_never_stale() {
    use core::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use crate::SyncScope;

    for round in 0..25 {
        let scope = SyncScope::new();
        let a = scope.atom(0i64);
        let b = scope.atom(0i64);
        let cond = scope.atom(true);

        let left = scope.computed(move |cx| cx.get(a) + cx.get(b));
        let right = scope.computed(move |cx| cx.get(a) * 2 + cx.get(b));
        let join = scope.computed(move |cx| cx.get(left) + cx.get(right));
        let leaf = scope.computed(move |cx| cx.get(join) * 2);

        // Dynamic branch switches between a watched node (`left`) and a previously unwatched
        // computed (`alt`) while writers mutate `a` and `b` concurrently.
        let alt = scope.computed(move |cx| cx.get(b) * 3 + 1);
        let dyn_out = scope.computed(move |cx| {
            if cx.get(cond) {
                cx.get(left)
            } else {
                cx.get(alt)
            }
        });

        let last_leaf = Arc::new(AtomicI64::new(-1));
        let last_leaf_c = Arc::clone(&last_leaf);
        let sc_sub = scope.clone();
        let _sub_leaf = scope.subscribe(leaf, move |&v| {
            let _ = sc_sub.get(join);
            last_leaf_c.store(v, Ordering::SeqCst);
        });

        let last_dyn = Arc::new(AtomicI64::new(-1));
        let last_dyn_c = Arc::clone(&last_dyn);
        let _sub_dyn = scope.subscribe(dyn_out, move |&v| {
            last_dyn_c.store(v, Ordering::SeqCst);
        });

        let barrier = Arc::new(Barrier::new(6));
        let mut handles = Vec::new();
        for t in 0..6 {
            let sc = scope.clone();
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                for i in 1..=80i64 {
                    match t {
                        0 | 1 => sc.set(a, round * 100 + i + t),
                        2 | 3 => sc.set(b, round * 100 + i + t),
                        4 => {
                            sc.set(cond, (i & 1) == 0);
                            let _ = sc.get(dyn_out);
                        }
                        _ => {
                            let _ = sc.get(leaf);
                            let _ = sc.get(join);
                            let _ = sc.get(dyn_out);
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("worker thread panicked");
        }

        let fa = scope.get(a);
        let fb = scope.get(b);
        let fc = scope.get(cond);
        let exp_left = fa + fb;
        let exp_right = fa * 2 + fb;
        let exp_join = exp_left + exp_right;
        let exp_leaf = exp_join * 2;
        let exp_dyn = if fc { exp_left } else { fb * 3 + 1 };

        assert_eq!(scope.get(left), exp_left, "round {round}: stale left");
        assert_eq!(scope.get(right), exp_right, "round {round}: stale right");
        assert_eq!(scope.get(join), exp_join, "round {round}: stale join");
        assert_eq!(scope.get(leaf), exp_leaf, "round {round}: stale leaf");
        assert_eq!(scope.get(dyn_out), exp_dyn, "round {round}: stale dyn_out");
        assert_eq!(
            last_leaf.load(Ordering::SeqCst),
            exp_leaf,
            "round {round}: stranded leaf subscriber notification"
        );
        assert_eq!(
            last_dyn.load(Ordering::SeqCst),
            exp_dyn,
            "round {round}: stranded dyn_out subscriber notification"
        );
    }
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_concurrent_sets_never_strand_queued_effects() {
    use core::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use crate::SyncScope;

    for round in 0..20 {
        let scope = SyncScope::new();
        let a = scope.atom(0i64);
        let doubled = scope.computed(move |cx| cx.get(a) * 2);

        let last_seen = Arc::new(AtomicI64::new(-1));
        let last_seen_c = Arc::clone(&last_seen);
        let _sub = scope.subscribe(doubled, move |&v| {
            // Yield inside the subscriber to widen the flush_scope exit window.
            thread::yield_now();
            last_seen_c.store(v, Ordering::SeqCst);
        });

        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for t in 0..4i64 {
            let sc = scope.clone();
            let bar = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                bar.wait();
                for i in 1..=60i64 {
                    sc.set(a, round * 1000 + i * 10 + t);
                }
            }));
        }
        for h in handles {
            h.join().expect("worker thread panicked");
        }

        let expected = scope.get(a) * 2;
        assert_eq!(scope.get(doubled), expected, "round {round}: stale doubled");
        assert_eq!(
            last_seen.load(Ordering::SeqCst),
            expected,
            "round {round}: subscriber missed final notification"
        );
    }
}

#[test]
fn handles_reject_foreign_and_retired_arenas() {
    let other = Scope::new();
    let foreign = other.atom(3);
    let s = Scope::new();
    let own = s.atom(7);
    assert_ne!(foreign, own);
    assert_eq!(s.try_get(foreign), Err(CoreError::Disposed));
    s.set(foreign, 42);
    assert!(!s.dispose(foreign));
    assert_eq!(s.get(own), 7);
    drop(other);
    assert_eq!(Scope::new().try_get(foreign), Err(CoreError::Disposed));
    assert!(s.dispose(own));
    let replacement = s.atom(9);
    assert_eq!(replacement.id().index(), own.id().index());
    assert_eq!(s.try_get(own), Err(CoreError::Disposed));
}

#[cfg(feature = "sync")]
#[test]
fn sync_updates_retry_both_writers_without_losing_increments() {
    use crate::SyncScope;
    use std::sync::Barrier;
    let s = SyncScope::new();
    let a = s.atom(0);
    let other = SyncScope::new();
    let foreign = other.atom(9);
    s.set(foreign, 7);
    assert_eq!(s.try_get(foreign), Err(CoreError::Disposed));
    assert_eq!(s.get(a), 0);
    let barrier = Barrier::new(2);
    std::thread::scope(|threads| {
        for _ in 0..2 {
            threads.spawn(|| {
                let mut first = true;
                s.update(a, |value| {
                    if first {
                        first = false;
                        barrier.wait();
                    }
                    value + 1
                });
            });
        }
    });
    assert_eq!(s.get(a), 2);
    assert_eq!(
        s.try_update_once(a, |value| {
            s.set(a, 4);
            value + 1
        }),
        Ok(false)
    );
    assert_eq!(s.get(a), 4);
}

#[test]
fn disposing_a_watched_computed_unlinks_and_runs_reentrant_cleanup_once() {
    let s = Scope::new();
    let a = s.atom(0);
    let c = s.computed(move |cx| cx.get(a) + 1);
    let weak = s.downgrade();
    let _hook = s.on_watched(c, move || {
        let scope = weak.clone();
        Some(Box::new(move || {
            scope.upgrade().unwrap().update(a, |n| n + 1);
        }))
    });
    let sub = s.subscribe(c, |_| {});
    assert!(s.dispose(c));
    assert!(!s.dispose(c));
    drop(sub);
    assert_eq!(s.get(a), 1);
    assert_eq!(sub_link_count(&s, a.id()), 0);
}

#[test]
fn dropping_a_subscription_can_drop_another_in_the_same_scope() {
    for queued in [false, true] {
        let scope = Scope::new();
        let atom = scope.atom(0);
        let inner = scope.subscribe(atom, |_| {});
        let outer = scope.subscribe(atom, move |_| {
            let _keep_alive = &inner;
        });
        scope.batch(|| {
            if queued {
                scope.set(atom, 1);
            }
            drop(outer);
        });
        assert_eq!(scope.live_node_count(), 1);
        assert_eq!(sub_link_count(&scope, atom.id()), 0);
    }
}

#[cfg(feature = "sync")]
#[test]
fn sync_subscription_drops_captures_outside_the_mutex() {
    use core::time::Duration;
    use std::sync::mpsc;
    let (done, completion) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        for queued in [false, true] {
            let scope = crate::SyncScope::new();
            let atom = scope.atom(0);
            let inner = scope.subscribe(atom, |_| {});
            let outer = scope.subscribe(atom, move |_| {
                let _keep_alive = &inner;
            });
            scope.batch(|| {
                if queued {
                    scope.set(atom, 1);
                }
                drop(outer);
            });
        }
        done.send(()).unwrap();
    });
    completion
        .recv_timeout(Duration::from_secs(5))
        .expect("nested cleanup blocked");
    worker.join().unwrap();
}

#[test]
fn disposal_invalidates_watched_and_unwatched_derivations() {
    for batched in [false, true] {
        let s = Scope::new();
        let a = s.atom(5);
        let mid = s.computed(move |cx| cx.get(a));
        let watched = s.computed(move |cx| cx.try_get(mid).unwrap_or(-1));
        let unwatched = s.computed(move |cx| cx.try_get(mid).unwrap_or(-1));
        let seen = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&seen);
        assert_eq!(s.get(unwatched), 5);
        let _sub = s.subscribe(watched, move |v| sink.borrow_mut().push(*v));
        if batched {
            s.batch(|| {
                assert!(s.dispose(mid));
                assert_eq!(s.get(watched), -1);
                assert!(seen.borrow().is_empty());
            });
        } else {
            assert!(s.dispose(mid));
        }
        assert_eq!((s.get(watched), s.get(unwatched)), (-1, -1));
        assert_eq!(&*seen.borrow(), &[-1]);
    }

    let s = Scope::new();
    let atom = s.atom(1);
    let c = s.computed(move |cx| cx.try_get(atom).ok());
    let _sub = s.subscribe(c, |_| {});
    assert!(s.dispose(atom));
    assert_eq!(s.get(c), None);
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_recovers_from_compute_and_eq_panics() {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::SyncScope;

    #[derive(Clone, Debug)]
    struct FlakyEq {
        val: i64,
        fail: Arc<AtomicBool>,
    }
    impl PartialEq for FlakyEq {
        fn eq(&self, other: &Self) -> bool {
            assert!(!self.fail.load(Ordering::SeqCst), "sync eq boom");
            self.val == other.val
        }
    }

    // 1. Multi-hop chain a -> b -> c -> subscriber: compute panic marks F_DIRTY | F_ERROR
    //    so downstream subscriber recovers and receives the next valid update.
    let scope = SyncScope::new();
    let a = scope.atom(1i64);
    let b = scope.computed(move |cx| {
        let v = cx.get(a);
        assert!(v != 0, "sync compute boom");
        v * 2
    });
    let c = scope.computed(move |cx| cx.get(b) + 1);
    assert_eq!(scope.get(c), 3);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let _sub = scope.subscribe(c, move |v| sink.lock().unwrap().push(*v));

    let err = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.set(a, 0);
    }));
    assert!(err.is_err());
    assert!(seen.lock().unwrap().is_empty());

    // Subsequent valid write must propagate through b -> c -> subscriber.
    scope.set(a, 5);
    assert_eq!(scope.get(c), 11);
    assert_eq!(&*seen.lock().unwrap(), &[11]);

    // 2. Custom PartialEq panic during SyncComputed update_computed and SyncAtom set.
    let fail_atom_eq = Arc::new(AtomicBool::new(false));
    let atom_flaky = scope.atom(FlakyEq {
        val: 1,
        fail: Arc::clone(&fail_atom_eq),
    });
    fail_atom_eq.store(true, Ordering::SeqCst);
    let atom_err = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.set(
            atom_flaky,
            FlakyEq {
                val: 2,
                fail: Arc::clone(&fail_atom_eq),
            },
        );
    }));
    assert!(atom_err.is_err());
    assert_eq!(scope.get(atom_flaky).val, 1);
    fail_atom_eq.store(false, Ordering::SeqCst);
    scope.set(
        atom_flaky,
        FlakyEq {
            val: 2,
            fail: Arc::clone(&fail_atom_eq),
        },
    );
    assert_eq!(scope.get(atom_flaky).val, 2);

    let fail_comp_eq = Arc::new(AtomicBool::new(false));
    let fail_flag = Arc::clone(&fail_comp_eq);
    let src = scope.atom(10i64);
    let comp = scope.computed(move |cx| FlakyEq {
        val: cx.get(src) * 3,
        fail: Arc::clone(&fail_flag),
    });
    assert_eq!(scope.get(comp).val, 30);

    let comp_seen = Arc::new(Mutex::new(Vec::new()));
    let comp_sink = Arc::clone(&comp_seen);
    let _comp_sub = scope.subscribe(comp, move |v| comp_sink.lock().unwrap().push(v.val));

    fail_comp_eq.store(true, Ordering::SeqCst);
    let comp_err = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.set(src, 20);
    }));
    assert!(comp_err.is_err());
    assert!(comp_seen.lock().unwrap().is_empty());

    fail_comp_eq.store(false, Ordering::SeqCst);
    scope.set(src, 30);
    assert_eq!(scope.get(comp).val, 90);
    assert_eq!(&*comp_seen.lock().unwrap(), &[90]);
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_rolls_back_failed_watch_activation() {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;

    use crate::{SyncComputed, SyncScope};

    // 1. Subscribing to a cyclic or panicking SyncComputed rolls back without leaking nodes/links.
    {
        let scope = SyncScope::new();
        let holder: Arc<Mutex<Option<SyncComputed<i64>>>> = Arc::new(Mutex::new(None));
        let holder_c = Arc::clone(&holder);
        let cyclic = scope.computed(move |cx| {
            let self_handle = holder_c.lock().unwrap().expect("handle set");
            cx.get(self_handle)
        });
        *holder.lock().unwrap() = Some(cyclic);
        let base_nodes_cyclic = scope.live_node_count();
        let cyc_res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            let _sub = scope.subscribe(cyclic, |_| {});
        }));
        assert!(cyc_res.is_err());
        assert_eq!(scope.live_node_count(), base_nodes_cyclic);
        assert_eq!(scope.sub_link_count(cyclic.id()), 0);

        // Foreign handle returns noop without allocating an effect node.
        let other = SyncScope::new();
        let foreign = other.atom(42i64);
        let _foreign_sub = scope.subscribe(foreign, |_| {});
        assert_eq!(scope.live_node_count(), base_nodes_cyclic);

        let boom_a = scope.atom(0i64);
        let boom_c = scope.computed(move |cx| {
            let v = cx.get(boom_a);
            assert!(v != 0, "activation boom");
            v * 2
        });
        let base_nodes = scope.live_node_count();
        let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            let _sub = scope.subscribe(boom_c, |_| {});
        }));
        assert!(res.is_err());
        assert_eq!(scope.live_node_count(), base_nodes);
        assert_eq!(scope.sub_link_count(boom_a.id()), 0);
        assert_eq!(scope.sub_link_count(boom_c.id()), 0);
    }

    // 2. Concurrent post-link pull panic during subscribe rolls back the effect and
    //    demotes the unwatched computed cleanly with zero leaked nodes/links.
    {
        let scope = SyncScope::new();
        let a = scope.atom(1i64);
        let c = scope.computed(move |cx| {
            let v = cx.get(a);
            assert!(v != 0, "post-link pull boom");
            v * 10
        });
        assert_eq!(scope.get(c), 10);
        let base_nodes = scope.live_node_count();

        let done = Arc::new(AtomicBool::new(false));
        let done_w = Arc::clone(&done);
        let sc_w = scope.clone();
        let bar = Arc::new(Barrier::new(2));
        let bar_w = Arc::clone(&bar);

        let writer = thread::spawn(move || {
            bar_w.wait();
            let mut flip = 0i64;
            while !done_w.load(Ordering::Relaxed) {
                drop(std::panic::catch_unwind(core::panic::AssertUnwindSafe(
                    || {
                        sc_w.set(a, flip);
                    },
                )));
                flip = 1 - flip;
                thread::yield_now();
            }
        });

        bar.wait();
        for _ in 0..80 {
            drop(std::panic::catch_unwind(core::panic::AssertUnwindSafe(
                || {
                    let sub = scope.subscribe(c, |_| {});
                    drop(sub);
                },
            )));
        }
        done.store(true, Ordering::Relaxed);
        writer.join().unwrap();

        assert_eq!(scope.live_node_count(), base_nodes);
        assert_eq!(scope.sub_link_count(a.id()), 0);
        assert_eq!(scope.sub_link_count(c.id()), 0);

        // Recovery works cleanly after all failed activations
        scope.set(a, 7);
        assert_eq!(scope.get(c), 70);
    }
}

#[test]
fn unwatched_single_root_clears_across_watched_dynamic_dep_expansion() {
    let scope = Scope::new();
    let a = scope.atom(1i32);
    let b = scope.atom(10i32);
    let c = scope.computed(move |cx| if cx.get(a) == 1 { 100 } else { cx.get(b) });

    // Unwatched 1-dep read caches root_dep = a
    assert_eq!(scope.get(c), 100);
    // Subscribing then changing `a` expands deps to [a, b] while watched
    let sub = scope.subscribe(c, |_| {});
    scope.set(a, 2);
    assert_eq!(scope.get(c), 10);
    drop(sub);

    // Unwatched read followed by mutating `b` must not return stale value
    assert_eq!(scope.get(c), 10);
    scope.set(b, 999);
    assert_eq!(scope.get(c), 999);
}

#[test]
fn single_root_fast_path_invalidation_paths() {
    let scope = Scope::new();

    // Path 1: Watched computed transitions from single-dep to multi-dep, then becomes unwatched.
    let src_a = scope.atom(1i32);
    let src_b = scope.atom(10i32);
    let mid = scope.computed(move |cx| {
        if cx.get(src_a) == 1 {
            100
        } else {
            cx.get(src_b)
        }
    });
    assert_eq!(scope.get(mid), 100);
    let sub = scope.subscribe(mid, |_| {});
    scope.set(src_a, 2);
    assert_eq!(scope.get(mid), 10);
    drop(sub);
    scope.set(src_b, 20);
    assert_eq!(
        scope.get(mid),
        20,
        "stale root_dep must not suppress unwatched read after dep expansion"
    );

    // Path 2: Pure unwatched transitive multi-root chain.
    let left_x = scope.atom(1i32);
    let right_y = scope.atom(10i32);
    let sum_xy = scope.computed(move |cx| cx.get(left_x) + cx.get(right_y));
    let top = scope.computed(move |cx| cx.get(sum_xy) * 2);
    assert_eq!(scope.get(top), 22);
    scope.set(right_y, 20);
    assert_eq!(scope.get(top), 42);

    // Path 2b: Transitive single-root expands dynamically to two roots while unwatched.
    let a2 = scope.atom(1i32);
    let b2 = scope.atom(10i32);
    let m2 = scope.computed(move |cx| if cx.get(a2) == 1 { 1 } else { cx.get(b2) });
    let top2 = scope.computed(move |cx| cx.get(m2) + 1);
    assert_eq!(scope.get(top2), 2);
    scope.set(a2, 2);
    assert_eq!(scope.get(top2), 11);
    scope.set(b2, 50);
    assert_eq!(scope.get(top2), 51);
}

#[test]
fn scope_drop_runs_active_on_watched_cleanups() {
    let started = Rc::new(Cell::new(0usize));
    let cleaned = Rc::new(Cell::new(0usize));
    {
        let scope = Scope::new();
        let start_c = Rc::clone(&started);
        let clean_c = Rc::clone(&cleaned);
        let atom = scope.atom_with(
            0i32,
            AtomOptions::new().on_watched(move || {
                start_c.set(start_c.get() + 1);
                let clean_inner = Rc::clone(&clean_c);
                Some(Box::new(move || {
                    clean_inner.set(clean_inner.get() + 1);
                }))
            }),
        );
        scope.subscribe(atom, |_| {}).detach();
        assert_eq!(started.get(), 1);
        assert_eq!(cleaned.get(), 0);
    }
    assert_eq!(
        cleaned.get(),
        1,
        "dropping a Scope with detached subscriptions must invoke active cleanups"
    );
}

#[cfg(feature = "sync")]
#[test]
fn sync_keys_name_one_live_atom_each() {
    use crate::{SyncAtom, SyncAtomOptions, SyncScope};
    let scope = SyncScope::new();
    let keyed = |key: &str| scope.atom_with_eq(0i64, SyncAtomOptions::new().key(key.to_owned()));
    let (a, b) = (keyed("a"), keyed("shared"));
    let key_of = |atom: SyncAtom<i64>| scope.atom_key(atom.id());

    scope.register_atom_key(a, "shared".to_owned()).unwrap();
    assert_eq!((key_of(a).as_deref(), key_of(b)), (Some("shared"), None));
    assert_eq!(scope.keyed_atom("a"), None, "an atom has one key");

    // The atom that lost its key must not take it from the new holder.
    scope.dispose(b);
    assert_eq!(scope.keyed_atom("shared"), Some(a.id()));
    scope.dispose(a);
    assert_eq!((scope.keyed_atom("shared"), key_of(a)), (None, None));
    let reused = keyed("again");
    assert_eq!(key_of(reused).as_deref(), Some("again"));
    assert_eq!(scope.atom_keys().len(), 1);
}

/// Dependencies are searched, then hashed, as they grow. Every size has to keep the first read of
/// each one, in order.
#[cfg(feature = "sync")]
#[test]
fn sync_computeds_track_any_number_of_repeated_reads() {
    use crate::SyncScope;

    for n in [1usize, 4, 5, 20, 21, 22, 100] {
        let scope = SyncScope::new();
        let atoms: Vec<_> = (0..n).map(|i| scope.atom(i as u64)).collect();
        let reads = atoms.clone();
        let sum = scope.computed(move |cx| {
            let twice = reads.iter().chain(reads.iter().rev());
            twice.map(|&a| cx.get(a)).sum::<u64>()
        });
        let _sub = scope.subscribe(sum, |_| {});
        let mut expected = (0..n as u64).sum::<u64>() * 2;
        assert_eq!(scope.get(sum), expected);
        for &atom in &atoms {
            assert_eq!(scope.sub_link_count(atom.id()), 1, "{n} dependencies");
            scope.update(atom, |v| v + 1);
            expected += 2;
            assert_eq!(scope.get(sum), expected, "{n} dependencies");
        }
    }
}

#[test]
fn register_keyed_atom_rebind_clears_previous_owner_key() {
    let scope = Scope::new();
    let a = scope.atom(1i32);
    let b = scope.atom(2i32);
    crate::internal::register_keyed_atom(&scope, "shared", a.id());
    assert_eq!(
        crate::internal::find_atom_key(&scope, a.id()).as_deref(),
        Some("shared")
    );
    crate::internal::register_keyed_atom(&scope, "shared", b.id());
    assert_eq!(crate::internal::find_atom_key(&scope, a.id()), None);
    assert_eq!(
        crate::internal::find_atom_key(&scope, b.id()).as_deref(),
        Some("shared")
    );
}

#[cfg(feature = "std")]
#[test]
fn error_recovery_over_deep_diamond_stays_linear() {
    use core::cell::Cell;

    let scope = Scope::new();
    let a = scope.atom(1i64);
    let fail = Rc::new(Cell::new(false));
    let fail_c = Rc::clone(&fail);
    let err_node = scope.computed(move |cx| {
        let v = cx.get(a);
        assert!(!fail_c.get(), "diamond-boom");
        v
    });
    let mut prev = err_node;
    for _ in 0..30 {
        let p = prev;
        let l = scope.computed(move |cx| cx.get(p) + 1);
        let r = scope.computed(move |cx| cx.get(p) + 2);
        prev = scope.computed(move |cx| cx.get(l) + cx.get(r));
    }
    let seen = Rc::new(Cell::new(0usize));
    let seen_c = Rc::clone(&seen);
    let _sub = scope.subscribe(prev, move |_| seen_c.set(seen_c.get() + 1));

    fail.set(true);
    assert!(std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| scope.set(a, 2))).is_err());
    fail.set(false);
    let start = std::time::Instant::now();
    scope.set(a, 3);
    assert_eq!(seen.get(), 1);
    assert!(start.elapsed().as_millis() < 200);
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_error_recovery_over_deep_diamond_stays_linear() {
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::SyncScope;

    let scope = SyncScope::new();
    let a = scope.atom(1i64);
    let fail = Arc::new(AtomicBool::new(false));
    let fail_c = Arc::clone(&fail);
    let err_node = scope.computed(move |cx| {
        let v = cx.get(a);
        assert!(!fail_c.load(Ordering::SeqCst), "sync-diamond-boom");
        v
    });
    let mut prev = err_node;
    for _ in 0..30 {
        let p = prev;
        let l = scope.computed(move |cx| cx.get(p) + 1);
        let r = scope.computed(move |cx| cx.get(p) + 2);
        prev = scope.computed(move |cx| cx.get(l) + cx.get(r));
    }
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_c = Arc::clone(&seen);
    let _sub = scope.subscribe(prev, move |_| {
        seen_c.fetch_add(1, Ordering::SeqCst);
    });

    fail.store(true, Ordering::SeqCst);
    assert!(std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| scope.set(a, 2))).is_err());
    fail.store(false, Ordering::SeqCst);
    let start = std::time::Instant::now();
    scope.set(a, 3);
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert!(start.elapsed().as_millis() < 200);
}

#[test]
fn scope_effect_auto_tracks_cleans_up_and_drops_without_cycles() {
    use alloc::string::String;
    use alloc::vec::Vec;
    use core::cell::RefCell;

    let log: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let weak = {
        let scope = Scope::new();
        let flag = scope.atom(true);
        let a = scope.atom(1i32);
        let b = scope.atom(10i32);

        let log_eff = Rc::clone(&log);
        let mut sub = scope.effect(move |cx| {
            let val = if cx.get(flag) { cx.get(a) } else { cx.get(b) };
            log_eff.borrow_mut().push(alloc::format!("run:{val}"));
            let log_clean = Rc::clone(&log_eff);
            Some(Box::new(move || {
                log_clean.borrow_mut().push(alloc::format!("clean:{val}"));
            }))
        });

        assert_eq!(*log.borrow(), ["run:1"]);
        scope.batch(|| {
            a.id();
            scope.set(a, 2);
            scope.set(a, 3);
        });
        assert_eq!(*log.borrow(), ["run:1", "clean:1", "run:3"]);

        // Switch dependency to `b`
        scope.set(flag, false);
        assert_eq!(
            *log.borrow(),
            ["run:1", "clean:1", "run:3", "clean:3", "run:10"]
        );
        // Changing `a` must not re-run effect
        scope.set(a, 99);
        assert_eq!(log.borrow().len(), 5);

        sub.unsubscribe();
        assert_eq!(
            *log.borrow(),
            ["run:1", "clean:1", "run:3", "clean:3", "run:10", "clean:10"]
        );

        // SSR scope effect is a no-op
        let ssr = Scope::ssr();
        let ssr_runs = Rc::new(Cell::new(0usize));
        let sr = Rc::clone(&ssr_runs);
        let _ssr_sub = ssr.effect(move |_| {
            sr.set(sr.get() + 1);
            None
        });
        assert_eq!(ssr_runs.get(), 0);

        // Detached effect must not leak the Scope via an Rc cycle
        scope
            .effect(move |cx| {
                let _ = cx.get(b);
                None
            })
            .detach();
        scope.downgrade()
    };

    assert!(
        weak.upgrade().is_none(),
        "Scope leaked with detached effect"
    );
}

#[cfg(feature = "std")]
#[test]
fn deep_32_layer_diamond_error_recovery_is_linear() {
    let scope = Scope::new();
    let root = scope.atom(1i64);
    let gate = scope.computed(move |cx| {
        let v = cx.get(root);
        assert!(v != 0, "gate boom");
        v
    });
    let evals = Rc::new(Cell::new(0usize));
    let mut cur_l = gate;
    let mut cur_r = gate;
    for _ in 0..32 {
        let pl = cur_l;
        let pr = cur_r;
        let el = Rc::clone(&evals);
        let er = Rc::clone(&evals);
        cur_l = scope.computed(move |cx| {
            el.set(el.get() + 1);
            let l = cx.get(pl);
            let r = cx.get(pr);
            assert_eq!(l, r);
            l + 1
        });
        cur_r = scope.computed(move |cx| {
            er.set(er.get() + 1);
            let l = cx.get(pl);
            let r = cx.get(pr);
            assert_eq!(l, r);
            r + 1
        });
    }
    let leaf = scope.computed(move |cx| cx.get(cur_l) + cx.get(cur_r));
    let seen = Rc::new(RefCell::new(Vec::<i64>::new()));
    let seen_c = Rc::clone(&seen);
    let _sub = scope.subscribe(leaf, move |v| seen_c.borrow_mut().push(*v));
    assert_eq!(scope.get(leaf), 66);

    let err = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.set(root, 0);
    }));
    assert!(err.is_err());

    evals.set(0);
    scope.set(root, 5);
    assert_eq!(scope.get(leaf), 74);
    assert_eq!(*seen.borrow(), vec![74]);
    assert_eq!(
        evals.get(),
        64,
        "error recovery must visit each node linearly without exponential blowup"
    );
}

#[cfg(feature = "std")]
#[test]
fn reentrant_equals_and_unwatch_panic_preserve_core_invariants() {
    // 1. Re-entrant write / AtomExt attachment inside atom custom equals stays consistent.
    {
        let scope = Scope::new();
        let holder: Rc<RefCell<Option<crate::Atom<i32>>>> = Rc::new(RefCell::new(None));
        let holder_c = Rc::clone(&holder);
        let weak = scope.downgrade();
        let seen = Rc::new(RefCell::new(Vec::<i32>::new()));
        let seen_c = Rc::clone(&seen);
        let did_reenter = Rc::new(Cell::new(false));
        let did_reenter_c = Rc::clone(&did_reenter);
        let did_attach = Rc::new(Cell::new(false));
        let did_attach_c = Rc::clone(&did_attach);
        let a = scope.atom_with(
            1i32,
            AtomOptions::new().equals(move |prev, next| {
                if *prev == 1
                    && *next == 2
                    && !did_reenter_c.replace(true)
                    && let (Some(sc), Some(handle)) = (weak.upgrade(), *holder_c.borrow())
                {
                    sc.set(handle, 2);
                } else if *prev == 2
                    && *next == 3
                    && !did_attach_c.replace(true)
                    && let (Some(sc), Some(handle)) = (weak.upgrade(), *holder_c.borrow())
                {
                    crate::internal::register_keyed_atom(&sc, "reentrant_ext", handle.id());
                }
                prev == next
            }),
        );
        *holder.borrow_mut() = Some(a);
        let _sub = scope.subscribe(a, move |v| seen_c.borrow_mut().push(*v));
        scope.set(a, 2);
        assert_eq!(scope.get(a), 2);
        assert_eq!(
            *seen.borrow(),
            vec![2],
            "re-entrant same-value set during equals must not fire duplicate notification"
        );

        scope.set(a, 3);
        assert_eq!(scope.get(a), 3);
        let committed = crate::internal::get_committed_val(&scope, a.id())
            .expect("committed val")
            .downcast::<i32>()
            .expect("i32");
        assert_eq!(
            *committed, 3,
            "AtomExt attached mid-equals must receive the committed base write"
        );
    }

    // 2. Re-entrant dependency mutation inside computed equals keeps computed dirty.
    {
        let scope = Scope::new();
        let src = scope.atom(1i32);
        let weak = scope.downgrade();
        let triggered = Rc::new(Cell::new(false));
        let trig_c = Rc::clone(&triggered);
        let c = scope.computed_with(
            move |cx, _prev: Option<&i32>| cx.get(src) * 10,
            crate::ComputedOptions::new().equals(move |prev, next| {
                if *next == 20
                    && !trig_c.replace(true)
                    && let Some(sc) = weak.upgrade()
                {
                    sc.set(src, 3);
                }
                prev == next
            }),
        );
        assert_eq!(scope.get(c), 10);
        scope.set(src, 2);
        assert_eq!(scope.get(c), 30);
    }

    // 3. Panic in on_unwatched during dynamic dep pruning leaves computed value committed.
    {
        let scope = Scope::new();
        let cond = scope.atom(true);
        let a = scope.atom_with(
            1i32,
            AtomOptions::new().on_unwatched(|| {
                panic!("unwatch boom");
            }),
        );
        let b = scope.atom(20i32);
        let c = scope.computed(move |cx| if cx.get(cond) { cx.get(a) } else { cx.get(b) });
        let _sub = scope.subscribe(c, |_| {});
        assert_eq!(scope.get(c), 1);
        let err = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            scope.set(cond, false);
        }));
        assert!(err.is_err());
        assert_eq!(scope.get(c), 20);
        scope.set(b, 30);
        assert_eq!(scope.get(c), 30);
    }
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_parity_lifecycle_options_effect_dispose_and_weak_drop() {
    use alloc::string::String;
    use alloc::vec::Vec;
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::{ErrorSource, SyncAtomOptions, SyncComputedOptions, SyncScope};

    struct Custom(i32);

    let events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let weak = {
        let scope = SyncScope::new();
        let w = scope.downgrade();

        let ev_w = Arc::clone(&events);
        let ev_u = Arc::clone(&events);
        let a = scope.atom_with_eq(
            10i32,
            SyncAtomOptions::new()
                .on_watched(move || {
                    ev_w.lock().unwrap().push(String::from("a:watched"));
                    let ev_c = Arc::clone(&ev_w);
                    Some(Box::new(move || {
                        ev_c.lock().unwrap().push(String::from("a:cleanup"));
                    }))
                })
                .on_unwatched(move || {
                    ev_u.lock().unwrap().push(String::from("a:unwatched"));
                }),
        );

        // Non-PartialEq type with custom equality via atom_with
        let custom = scope.atom_with(
            Custom(1),
            SyncAtomOptions::new().equals(|x: &Custom, y: &Custom| x.0 == y.0),
        );
        let custom_hits = Arc::new(AtomicUsize::new(0));
        let ch = Arc::clone(&custom_hits);
        let custom_sub = scope.subscribe(custom, move |_| {
            ch.fetch_add(1, Ordering::SeqCst);
        });
        scope.set(custom, Custom(1)); // equal -> suppressed
        scope.set(custom, Custom(2)); // changed -> notifies
        assert_eq!(custom_hits.load(Ordering::SeqCst), 1);
        drop(custom_sub);

        // computed_with_prev + computed_with + try_with + mutate + untracked
        let sum = scope.computed_with_prev(move |cx, prev| cx.get(a) + prev.copied().unwrap_or(0));
        assert_eq!(scope.try_with(sum, |v| *v).unwrap(), 10);
        scope.mutate(a, |v| *v += 5);
        assert_eq!(scope.get(sum), 25);
        assert_eq!(scope.untracked(|| scope.get(a)), 15);

        let ev_cw = Arc::clone(&events);
        let doubled = scope.computed_with(
            move |cx, _| cx.get(a) * 2,
            SyncComputedOptions::new()
                .equals(|x, y| x == y)
                .on_watched(move || {
                    ev_cw.lock().unwrap().push(String::from("d:watched"));
                    None
                }),
        );

        // Effect auto-tracking + cleanup + disposal
        let ev_eff = Arc::clone(&events);
        let mut eff_sub = scope.effect(move |cx| {
            let v = cx.get(doubled);
            ev_eff.lock().unwrap().push(alloc::format!("eff:{v}"));
            let ev_cl = Arc::clone(&ev_eff);
            Some(Box::new(move || {
                ev_cl.lock().unwrap().push(alloc::format!("eff-clean:{v}"));
            }))
        });

        scope.set(a, 20);
        // Kept dependency `a` must NOT flicker unwatched/watched across recompute
        assert_eq!(
            events
                .lock()
                .unwrap()
                .iter()
                .filter(|s| s.as_str() == "a:watched")
                .count(),
            1
        );

        eff_sub.unsubscribe();
        let evs = events.lock().unwrap().clone();
        assert!(evs.contains(&String::from("eff:30")));
        assert!(evs.contains(&String::from("eff-clean:30")));
        assert!(evs.contains(&String::from("eff:40")));
        assert!(evs.contains(&String::from("eff-clean:40")));
        assert!(evs.contains(&String::from("a:cleanup")));
        assert!(evs.contains(&String::from("a:unwatched")));

        // on_error reports panic source (Compute vs Effect)
        let err_sources: Arc<Mutex<Vec<(String, ErrorSource)>>> = Arc::new(Mutex::new(Vec::new()));
        let es = Arc::clone(&err_sources);
        let _err_guard = scope.on_error(move |msg, src| {
            es.lock().unwrap().push((String::from(msg), src));
        });
        let boom_flag = scope.atom(false);
        let boom_eff = scope.effect(move |cx| {
            assert!(!cx.get(boom_flag), "sync-eff-boom");
            None
        });
        assert!(
            std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                scope.set(boom_flag, true);
            }))
            .is_err()
        );
        drop(boom_eff);
        let recorded = err_sources.lock().unwrap().clone();
        assert_eq!(
            recorded,
            [(String::from("sync-eff-boom"), ErrorSource::Effect)]
        );

        // dispose() frees slots and prevents reads
        let temp = scope.atom(1i32);
        let before = scope.live_node_count();
        assert!(scope.dispose(temp));
        assert!(!scope.dispose(temp));
        assert_eq!(scope.live_node_count(), before - 1);
        assert_eq!(scope.try_get(temp), Err(CoreError::Disposed));

        // Detached effect + hooks must not create Arc cycles preventing SyncScope drop
        let flag = Arc::new(AtomicBool::new(false));
        let flag_c = Arc::clone(&flag);
        scope
            .effect(move |cx| {
                let _ = cx.get(a);
                flag_c.store(true, Ordering::SeqCst);
                None
            })
            .detach();
        scope.on_watched(a, || None).detach();
        scope.on_unwatched(a, || {}).detach();

        assert!(w.upgrade().is_some());
        w
    };

    assert!(
        weak.upgrade().is_none(),
        "SyncScope leaked via an internal Arc reference cycle"
    );
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_per_thread_batch_does_not_block_unrelated_threads() {
    use core::sync::atomic::{AtomicI32, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use crate::SyncScope;

    let scope = SyncScope::new();
    let a = scope.atom(0i32);
    let b = scope.atom(0i32);
    let shared_comp = scope.computed(move |cx| cx.get(a) + cx.get(b));

    let seen_a = Arc::new(AtomicI32::new(-1));
    let seen_b = Arc::new(AtomicI32::new(-1));
    let seen_shared = Arc::new(AtomicI32::new(-1));
    let sa = Arc::clone(&seen_a);
    let sb = Arc::clone(&seen_b);
    let ss = Arc::clone(&seen_shared);

    let _sub_a = scope.subscribe(a, move |&v| {
        sa.store(v, Ordering::SeqCst);
    });
    let _sub_b = scope.subscribe(b, move |&v| {
        sb.store(v, Ordering::SeqCst);
    });
    let _sub_shared = scope.subscribe(shared_comp, move |&v| {
        ss.store(v, Ordering::SeqCst);
    });

    let entered_batch = Arc::new(Barrier::new(2));
    let release_batch = Arc::new(Barrier::new(2));

    let sc_t = scope.clone();
    let eb_t = Arc::clone(&entered_batch);
    let rb_t = Arc::clone(&release_batch);
    let holder = thread::spawn(move || {
        sc_t.batch(|| {
            sc_t.set(a, 10);
            // Signal main thread that Thread A is inside an open batch having dirtied `a` & `shared_comp`
            eb_t.wait();
            // Wait until main thread proves its unbatched write flushed immediately
            rb_t.wait();
            sc_t.set(a, 20);
        });
    });

    entered_batch.wait();
    // Thread A's batched `a` subscriber must NOT have flushed yet
    assert_eq!(seen_a.load(Ordering::SeqCst), -1);

    // Main thread writes `b` OUTSIDE any batch — must flush immediately without waiting on Thread A!
    scope.set(b, 5);
    assert_eq!(seen_b.load(Ordering::SeqCst), 5);
    // Even `shared_comp` (already dirtied by Thread A's batch) must flush immediately for Thread B!
    assert_eq!(seen_shared.load(Ordering::SeqCst), 15);
    // Thread A's private `a` subscriber is still deferred in Thread A's batch
    assert_eq!(seen_a.load(Ordering::SeqCst), -1);

    release_batch.wait();
    holder.join().unwrap();

    // After Thread A exits its batch, both `a` and `shared_comp` reflect the final coalesced values
    assert_eq!(seen_a.load(Ordering::SeqCst), 20);
    assert_eq!(seen_shared.load(Ordering::SeqCst), 25);
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_p0_concurrency_and_algorithm_regressions() {
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;

    use crate::SyncScope;

    // 1. Serialized flush_scope: subscriber never executes concurrently across writer threads.
    {
        let scope = SyncScope::new();
        let a = scope.atom(0usize);
        let in_callback = Arc::new(AtomicUsize::new(0));
        let max_concurrent = Arc::new(AtomicUsize::new(0));
        let in_cb = Arc::clone(&in_callback);
        let max_c = Arc::clone(&max_concurrent);
        let _sub = scope.subscribe(a, move |_| {
            let cur = in_cb.fetch_add(1, Ordering::SeqCst) + 1;
            max_c.fetch_max(cur, Ordering::SeqCst);
            thread::yield_now();
            in_cb.fetch_sub(1, Ordering::SeqCst);
        });

        let bar = Arc::new(Barrier::new(2));
        let handles: Vec<_> = (0..2usize)
            .map(|tid| {
                let sc = scope.clone();
                let b = Arc::clone(&bar);
                thread::spawn(move || {
                    b.wait();
                    for i in 1..=100usize {
                        sc.set(a, tid * 1000 + i);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(
            max_concurrent.load(Ordering::SeqCst),
            1,
            "SyncScope flush must serialize subscriber callbacks"
        );
    }

    // 2. 32-layer unwatched diamond pull runs in linear time (EvalSnapshot memoization).
    {
        let scope = SyncScope::new();
        let root = scope.atom(1i64);
        let evals = Arc::new(AtomicUsize::new(0));
        let mut cur_l = scope.computed(move |cx| cx.get(root) + 1);
        let mut cur_r = scope.computed(move |cx| cx.get(root) + 1);
        for _ in 0..31 {
            let pl = cur_l;
            let pr = cur_r;
            let el = Arc::clone(&evals);
            let er = Arc::clone(&evals);
            cur_l = scope.computed(move |cx| {
                el.fetch_add(1, Ordering::Relaxed);
                let l = cx.get(pl);
                let r = cx.get(pr);
                assert_eq!(l, r);
                l + 1
            });
            cur_r = scope.computed(move |cx| {
                er.fetch_add(1, Ordering::Relaxed);
                let l = cx.get(pl);
                let r = cx.get(pr);
                assert_eq!(l, r);
                r + 1
            });
        }
        let leaf = scope.computed(move |cx| cx.get(cur_l) + cx.get(cur_r));
        assert_eq!(scope.get(leaf), 66);
        assert_eq!(evals.load(Ordering::Relaxed), 62);
        scope.set(root, 10);
        assert_eq!(scope.get(leaf), 84);
        assert_eq!(evals.load(Ordering::Relaxed), 124);
    }

    // 3. Unwatched diamond reads remain glitch-free under concurrent writes.
    {
        let scope = SyncScope::new();
        let root = scope.atom(1i64);
        let left = scope.computed(move |cx| cx.get(root) * 2);
        let right = scope.computed(move |cx| cx.get(root) * 3);
        let join = scope.computed(move |cx| {
            let l = cx.get(left);
            let r = cx.get(right);
            assert_eq!(l * 3, r * 2, "unwatched diamond torn read detected");
            l + r
        });

        let stop = Arc::new(AtomicBool::new(false));
        let stop_w = Arc::clone(&stop);
        let sc_w = scope.clone();
        let writer = thread::spawn(move || {
            let mut v = 2i64;
            while !stop_w.load(Ordering::Relaxed) {
                sc_w.set(root, v);
                v += 1;
            }
        });
        for _ in 0..400 {
            let val = scope.get(join);
            assert_eq!(val % 5, 0);
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
    }

    // 4. Per-thread batch() on Thread A must not block Thread B from flushing immediately.
    {
        let scope = SyncScope::new();
        let a = scope.atom(0i32);
        let b = scope.atom(0i32);
        let a_seen = Arc::new(Mutex::new(Vec::<i32>::new()));
        let b_seen = Arc::new(Mutex::new(Vec::<i32>::new()));
        let a_s = Arc::clone(&a_seen);
        let b_s = Arc::clone(&b_seen);
        let _sa = scope.subscribe(a, move |v| a_s.lock().unwrap().push(*v));
        let _sb = scope.subscribe(b, move |v| b_s.lock().unwrap().push(*v));

        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let sc_a = scope.clone();
        let ent_a = Arc::clone(&entered);
        let rel_a = Arc::clone(&release);
        let t_a = thread::spawn(move || {
            sc_a.batch(|| {
                sc_a.set(a, 1);
                ent_a.wait();
                rel_a.wait();
            });
        });

        entered.wait();
        scope.set(b, 42);
        assert_eq!(
            *b_seen.lock().unwrap(),
            vec![42],
            "unbatched write on another thread must flush immediately"
        );
        assert!(
            a_seen.lock().unwrap().is_empty(),
            "batched write on Thread A must remain deferred until Thread A exits batch"
        );
        release.wait();
        t_a.join().unwrap();
        assert_eq!(*a_seen.lock().unwrap(), vec![1]);
    }

    // 5. Self-mutating SyncComputed terminates at the bounded retry limit instead of livelocking.
    {
        let scope = SyncScope::new();
        let counter = scope.atom(0i64);
        let sc_c = scope.clone();
        let self_mutating = scope.computed(move |cx| {
            let v = cx.get(counter);
            sc_c.set(counter, v + 1);
            v
        });
        let val = scope.get(self_mutating);
        assert_eq!(val, 127);
        assert_eq!(scope.get(counter), 128);
    }

    // 6. SyncScope::update on foreign or disposed handle is a clean no-op.
    {
        let scope = SyncScope::new();
        let other = SyncScope::new();
        let foreign = other.atom(10i32);
        scope.update(foreign, |v| v + 1);
        assert_eq!(other.get(foreign), 10);

        let local = scope.atom(5i32);
        assert!(scope.dispose(local));
        scope.update(local, |v| v + 1);
    }
}

#[cfg(feature = "sync")]
#[test]
fn sync_versioned_external_publish_is_monotonic_and_never_skips_subscribers() {
    use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::internal::sync_publish_external_versioned as publish;
    use crate::{SyncAtomOptions, SyncScope};

    let scope = SyncScope::new();
    let atom = scope.atom_with_eq(vec![0], SyncAtomOptions::new());
    let gate = AtomicU64::new(0);
    let commits = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&commits);
    let _observer = scope.observe_commits(move |_| {
        counted.fetch_add(1, Ordering::Relaxed);
    });
    let base_version = || scope.atom_snapshot(atom.id()).unwrap().base_version();

    // A quiet refresh of an unwatched atom installs a committed revision without reporting it.
    assert!(publish(&scope, atom, &gate, 2, vec![2], true));
    assert_eq!((scope.get(atom), base_version()), (vec![2], 1));
    assert_eq!(commits.load(Ordering::Relaxed), 0);

    // An older or repeated version never overwrites the newer snapshot.
    assert!(!publish(&scope, atom, &gate, 1, vec![1], false));
    assert!(!publish(&scope, atom, &gate, 2, vec![9], false));
    assert_eq!(scope.get(atom), vec![2]);

    // A quiet refresh that finds a subscriber notifies it like a regular write.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let _sub = scope.subscribe(atom, move |v: &Vec<i32>| {
        sink.lock().unwrap().push(v.clone());
    });
    assert!(publish(&scope, atom, &gate, 3, vec![3], true));
    assert_eq!(*seen.lock().unwrap(), [vec![3]]);
    assert_eq!(commits.load(Ordering::Relaxed), 1);

    // An equal value advances the gate without a write or a notification.
    assert!(publish(&scope, atom, &gate, 4, vec![3], false));
    assert!(!publish(&scope, atom, &gate, 4, vec![4], false));
    assert_eq!((scope.get(atom), base_version()), (vec![3], 2));
    assert_eq!(seen.lock().unwrap().len(), 1);

    assert!(scope.dispose(atom));
    assert!(!publish(&scope, atom, &gate, 5, vec![5], false));
    assert_eq!(gate.load(Ordering::Relaxed), 4);
}

#[cfg(feature = "sync")]
#[test]
fn sync_nested_stale_evaluation_never_validates_an_uncommitted_value() {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use crate::SyncScope;

    let scope = SyncScope::new();
    let atom = scope.atom(1);
    let inner = scope.computed(move |cx| cx.get(atom));
    assert_eq!(scope.get(inner), 1);

    let interleave = Arc::new(AtomicBool::new(true));
    let armed = Arc::clone(&interleave);
    let weak = scope.downgrade();
    let outer = scope.computed(move |cx| {
        // An untracked read pins the atom's current value in this evaluation's snapshot.
        let _pinned = cx.peek(atom);
        if armed.swap(false, Ordering::SeqCst) {
            // Another thread then commits `inner` against a newer atom value.
            let scope = weak.upgrade().expect("scope alive");
            std::thread::scope(|s| {
                s.spawn(|| {
                    scope.set(atom, 2);
                    assert_eq!(scope.get(inner), 2);
                });
            });
        }
        // Re-evaluating `inner` against the pinned snapshot yields 1 without committing it;
        // accepting that value under the version the other thread committed would cache it.
        cx.get(inner)
    });

    assert_eq!(scope.get(outer), 2);
    assert_eq!(scope.get(outer), 2);
    assert!(!interleave.load(Ordering::SeqCst));
}

#[test]
fn pure_scalar_self_mutating_computed_does_not_cache_stale_value() {
    let scope = Scope::new();
    let count = scope.atom(0i64);
    let weak = scope.downgrade();
    let derived = scope.computed(move |cx| {
        let v = cx.get(count);
        if v == 0
            && let Some(sc) = weak.upgrade()
        {
            sc.set(count, 1);
        }
        v * 10
    });
    assert_eq!(scope.get(derived), 10);
    assert_eq!(scope.get(derived), 10);
}

#[test]
fn dropping_hook_closure_reentrantly_does_not_panic() {
    struct ReentrantDrop {
        weak: crate::WeakScope,
        atom: crate::Atom<i32>,
    }
    impl Drop for ReentrantDrop {
        fn drop(&mut self) {
            if let Some(sc) = self.weak.upgrade() {
                let _ = sc.get(self.atom);
            }
        }
    }

    let scope = Scope::new();
    let a = scope.atom(1i32);
    let payload = ReentrantDrop {
        weak: scope.downgrade(),
        atom: a,
    };
    let guard = scope.on_watched(a, move || {
        let _ = &payload;
        None
    });
    drop(guard);
    assert_eq!(scope.get(a), 1);
}

#[cfg(feature = "sync")]
#[test]
fn sync_watched_self_mutating_computed_terminates_without_livelock() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::SyncScope;

    let scope = SyncScope::new();
    let counter = scope.atom(0i64);
    let errors = Arc::new(AtomicUsize::new(0));
    let errs_c = Arc::clone(&errors);
    let _err_guard = scope.on_error(move |_, _| {
        errs_c.fetch_add(1, Ordering::Relaxed);
    });
    let weak = scope.downgrade();
    let self_mutating = scope.computed(move |cx| {
        let v = cx.get(counter);
        if v >= 1000
            && let Some(sc) = weak.upgrade()
        {
            sc.set(counter, v + 1);
        }
        v
    });
    let _sub = scope.subscribe(self_mutating, |_| {});
    scope.set(counter, 1000);
    assert!(errors.load(Ordering::Relaxed) >= 1 || scope.get(counter) > 1000);
}

#[test]
fn scope_child_scoped_scheduler_and_owner_catch_error() {
    use alloc::rc::Rc;
    use core::cell::{Cell, RefCell};

    // 1. child_scope + on_dispose LIFO cascade
    let parent = Scope::new();
    let child = parent.child_scope();
    let order = Rc::new(RefCell::new(Vec::<&'static str>::new()));
    let o1 = Rc::clone(&order);
    child.on_dispose(move || o1.borrow_mut().push("child-1"));
    let o2 = Rc::clone(&order);
    child.on_dispose(move || o2.borrow_mut().push("child-2"));
    parent.dispose_scope();
    assert!(child.is_disposed());
    assert_eq!(*order.borrow(), vec!["child-2", "child-1"]);

    // 2. Scoped<T> RAII drop disposes scope
    let disposed = Rc::new(Cell::new(false));
    let d_flag = Rc::clone(&disposed);
    {
        let s = crate::Scoped::new(|sc| {
            let a = sc.atom(42i32);
            sc.on_dispose(move || d_flag.set(true));
            a
        });
        assert_eq!(s.scope().get(*s), 42);
    }
    assert!(disposed.get());

    // 3. with_scheduler defers flush until flush() or thunk runs
    let pending: Rc<RefCell<Vec<Box<dyn FnOnce()>>>> = Rc::new(RefCell::new(Vec::new()));
    let q = Rc::clone(&pending);
    let sched_scope = Scope::with_scheduler(crate::ScopeMode::Client, move |thunk| {
        q.borrow_mut().push(thunk);
    });
    let a = sched_scope.atom(0i32);
    let seen = Rc::new(RefCell::new(Vec::<i32>::new()));
    let s_c = Rc::clone(&seen);
    let _sub = sched_scope.subscribe(a, move |v| s_c.borrow_mut().push(*v));
    sched_scope.set(a, 1);
    assert!(seen.borrow().is_empty(), "deferred by scheduler");
    assert_eq!(pending.borrow().len(), 1);
    let thunk = pending.borrow_mut().pop().unwrap();
    thunk();
    assert_eq!(*seen.borrow(), vec![1]);

    // 4. Owner::catch_error under std
    #[cfg(feature = "std")]
    {
        let sc = Scope::new();
        let mut owner = sc.owner();
        let caught = Rc::new(RefCell::new(String::new()));
        let c_ref = Rc::clone(&caught);
        let res = owner.catch_error(
            |_| -> i32 {
                panic!("owner-boom");
            },
            move |msg| *c_ref.borrow_mut() = msg.to_owned(),
        );
        assert!(res.is_none());
        assert_eq!(*caught.borrow(), "owner-boom");
    }
}

#[cfg(feature = "sync")]
#[test]
fn sync_scope_child_scoped_scheduler_projection_and_catch_error() {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::{ScopeMode, SyncScope, SyncScoped};

    // 1. child_scope + on_dispose
    let parent = SyncScope::new();
    let child = parent.child_scope();
    let hit = Arc::new(AtomicBool::new(false));
    let hit_c = Arc::clone(&hit);
    child.on_dispose(move || hit_c.store(true, Ordering::SeqCst));
    parent.dispose_scope();
    assert!(child.is_disposed());
    assert!(hit.load(Ordering::SeqCst));

    // 2. SyncScoped RAII drop
    let dropped = Arc::new(AtomicBool::new(false));
    let d_c = Arc::clone(&dropped);
    {
        let s = SyncScoped::new(|sc| {
            let a = sc.atom(7i32);
            sc.on_dispose(move || d_c.store(true, Ordering::SeqCst));
            a
        });
        assert_eq!(s.scope().get(*s), 7);
    }
    assert!(dropped.load(Ordering::SeqCst));

    // 3. SyncScope::with_scheduler + flush()
    let tasks: Arc<Mutex<Vec<Box<dyn FnOnce() + Send>>>> = Arc::new(Mutex::new(Vec::new()));
    let t_q = Arc::clone(&tasks);
    let sched = SyncScope::with_scheduler(ScopeMode::Client, move |thunk| {
        t_q.lock().unwrap().push(thunk);
    });
    let a = sched.atom(0i32);
    let seen = Arc::new(Mutex::new(Vec::<i32>::new()));
    let s_c = Arc::clone(&seen);
    let _sub = sched.subscribe(a, move |v| s_c.lock().unwrap().push(*v));
    sched.set(a, 5);
    assert!(seen.lock().unwrap().is_empty());
    sched.flush();
    assert_eq!(*seen.lock().unwrap(), vec![5]);

    // 4. SyncScope::projection
    let sc = SyncScope::new();
    let n = sc.atom(2i32);
    let proj = sc.projection(Vec::<i32>::new(), move |cx, draft| {
        let v = cx.get(n);
        if draft.last() == Some(&v) {
            return false;
        }
        draft.push(v);
        true
    });
    assert_eq!(sc.get(proj), vec![2]);
    sc.set(n, 3);
    assert_eq!(sc.get(proj), vec![2, 3]);
}

#[test]
fn scope_and_sync_scope_inspect_graph_v2() {
    use crate::{ComputedOptions, GraphNodeKind, GraphNodeState};

    let scope = Scope::new();
    let a = scope.atom_with_eq(10i32, AtomOptions::new().label("price"));
    let b = scope.computed_with(
        move |cx, _| cx.get(a) * 2,
        ComputedOptions::new()
            .label("doubled")
            .equals(|x, y| x == y),
    );
    let seen = Rc::new(Cell::new(0i32));
    let seen_c = Rc::clone(&seen);
    let _eff = scope.effect(move |cx| {
        seen_c.set(cx.get(b));
        None
    });
    assert_eq!(seen.get(), 20);

    let snap = scope.inspect_graph();
    let a_info = snap.iter().find(|n| n.id == a.id()).expect("atom");
    let b_info = snap.iter().find(|n| n.id == b.id()).expect("computed");
    assert_eq!(a_info.kind, GraphNodeKind::Atom);
    assert_eq!(a_info.label.as_deref(), Some("price"));
    assert_eq!(a_info.state, GraphNodeState::Clean);
    assert_eq!(b_info.kind, GraphNodeKind::Computed);
    assert_eq!(b_info.label.as_deref(), Some("doubled"));
    assert_eq!(b_info.dependencies, vec![a.id()]);
    assert!(a_info.subscribers.contains(&b.id()));
    let effects: Vec<_> = snap
        .iter()
        .filter(|n| n.kind == GraphNodeKind::Effect)
        .collect();
    assert_eq!(effects.len(), 1);
    assert_eq!(
        snap.iter()
            .filter(|n| n.kind == GraphNodeKind::Subscription)
            .count(),
        0
    );
    assert_eq!(effects[0].subscribers, Vec::new());

    scope.dispose_scope();
    assert_eq!(scope.inspect_graph(), Vec::new());

    #[cfg(feature = "sync")]
    {
        use crate::{SyncAtomOptions, SyncComputedOptions, SyncScope};
        use alloc::sync::Arc;
        use core::sync::atomic::{AtomicI32, Ordering};

        let sync = SyncScope::new();
        let sa = sync.atom_with_eq(5i32, SyncAtomOptions::new().label("sync_price"));
        let sb = sync.computed_with(
            move |cx, _| cx.get(sa) + 1,
            SyncComputedOptions::new()
                .label("sync_next")
                .equals(|x, y| x == y),
        );
        let s_seen = Arc::new(AtomicI32::new(0));
        let s_seen_c = Arc::clone(&s_seen);
        let _seff = sync.effect(move |cx| {
            s_seen_c.store(cx.get(sb), Ordering::SeqCst);
            None
        });
        assert_eq!(s_seen.load(Ordering::SeqCst), 6);

        let ssnap = sync.inspect_graph();
        let sa_info = ssnap.iter().find(|n| n.id == sa.id()).expect("sync atom");
        let sb_info = ssnap
            .iter()
            .find(|n| n.id == sb.id())
            .expect("sync computed");
        assert_eq!(sa_info.kind, GraphNodeKind::Atom);
        assert_eq!(sa_info.label.as_deref(), Some("sync_price"));
        assert_eq!(sb_info.kind, GraphNodeKind::Computed);
        assert_eq!(sb_info.label.as_deref(), Some("sync_next"));
        assert_eq!(sb_info.dependencies, vec![sa.id()]);
        assert_eq!(
            ssnap
                .iter()
                .filter(|n| n.kind == GraphNodeKind::Effect)
                .count(),
            1
        );
        assert_eq!(
            ssnap
                .iter()
                .filter(|n| n.kind == GraphNodeKind::Subscription)
                .count(),
            0
        );

        sync.dispose_scope();
        assert_eq!(sync.inspect_graph(), Vec::new());
    }
}

#[test]
fn graph_export_mermaid_and_dot_for_scope_and_sync_scope() {
    let scope = Scope::new();
    let count = scope.atom_with(1i32, AtomOptions::new().label("count \"x\"\nline"));
    let doubled = scope.computed_with(
        move |ctx, _| ctx.get(count) * 2,
        crate::ComputedOptions::new().label("doubled"),
    );
    assert_eq!(scope.get(doubled), 2);

    let mermaid = scope.to_mermaid();
    assert!(mermaid.starts_with("graph LR"));
    assert!(mermaid.contains("count #quot;x#quot; line (atom)"));
    assert!(mermaid.contains("doubled (computed)"));
    assert!(mermaid.contains(&format!(
        "n{} --> n{}",
        count.id().index(),
        doubled.id().index()
    )));

    let dot = scope.to_dot();
    assert!(dot.starts_with("digraph zwire {"));
    assert!(dot.ends_with('}'));
    assert!(dot.contains("shape=box"));
    assert!(dot.contains("shape=ellipse"));
    assert!(dot.contains("count \\\"x\\\"\\nline\\n(atom)"));
    assert!(dot.contains(&format!(
        "n{} -> n{};",
        count.id().index(),
        doubled.id().index()
    )));

    let snap = scope.inspect_graph();
    assert_eq!(crate::format_graph_mermaid(&snap), mermaid);
    assert_eq!(crate::format_graph_dot(&snap), dot);

    #[cfg(feature = "sync")]
    {
        let sync = crate::SyncScope::new();
        let sa = sync.atom_with(3i32, crate::SyncAtomOptions::new().label("sa"));
        let sb = sync.computed_with(
            move |ctx, _| ctx.get(sa) + 1,
            crate::SyncComputedOptions::new().label("sb"),
        );
        assert_eq!(sync.get(sb), 4);
        let sm = sync.to_mermaid();
        let sd = sync.to_dot();
        assert!(sm.contains("sa (atom)"));
        assert!(sm.contains(&format!("n{} --> n{}", sa.id().index(), sb.id().index())));
        assert!(sd.contains("sb\\n(computed)"));
        assert!(sd.contains(&format!("n{} -> n{};", sa.id().index(), sb.id().index())));
    }
}

/// Runs the same body against [`Scope`] and `SyncScope`.
macro_rules! on_both_scopes {
    ($local:ident, $sync:ident, |$scope:ident| $body:block) => {
        #[test]
        fn $local() {
            let $scope = Scope::new();
            $body
        }

        #[cfg(feature = "sync")]
        #[test]
        fn $sync() {
            let $scope = crate::SyncScope::new();
            $body
        }
    };
}

on_both_scopes!(
    ended_children_leave_no_trace_in_the_parent,
    ended_sync_children_leave_no_trace_in_the_parent,
    |parent| {
        let kept = parent.child_scope();
        for _ in 0..200 {
            let disposed = parent.child_scope();
            disposed.dispose_scope();
            drop(parent.child_scope());
            let nested = parent.child_scope();
            let grandchild = nested.child_scope();
            drop(nested);
            drop(grandchild);
            drop(disposed);
        }
        assert!(
            parent.teardown_slot_count() <= 4,
            "{} registrations left for one live child",
            parent.teardown_slot_count()
        );
        parent.dispose_scope();
        assert!(kept.is_disposed());
        assert!(parent.child_scope().is_disposed());
    }
);

on_both_scopes!(
    withdrawing_children_keeps_teardown_order,
    withdrawing_sync_children_keeps_teardown_order,
    |parent| {
        use std::sync::{Arc, Mutex};

        let order = Arc::new(Mutex::new(Vec::new()));
        let log = |name: &'static str| {
            let order = Arc::clone(&order);
            move || order.lock().unwrap().push(name)
        };
        let first = parent.child_scope();
        first.on_dispose(log("first child"));
        parent.on_dispose(log("a"));
        let gone = parent.child_scope();
        gone.on_dispose(log("gone"));
        parent.on_dispose(log("b"));
        let tail = parent.child_scope();
        gone.dispose_scope();
        drop(tail);
        parent.on_dispose(log("c"));
        // Reuses a freed slot, which must not change its place in the order.
        let last = parent.child_scope();
        last.on_dispose(log("last child"));
        parent.on_dispose(log("d"));

        parent.dispose_scope();
        assert_eq!(
            *order.lock().unwrap(),
            vec!["gone", "d", "last child", "c", "b", "a", "first child"]
        );
    }
);

on_both_scopes!(
    long_lived_owner_forgets_what_ended_early,
    long_lived_sync_owner_forgets_what_ended_early,
    |scope| {
        let mut owner = scope.owner();
        let kept = owner.atom(0i32);
        owner.subscribe(kept, |_| {});
        for _ in 0..500 {
            let atom = owner.atom(1i32);
            owner.subscribe(atom, |_| {});
            assert!(scope.dispose(atom));
            owner.subscribe(atom, |_| {});
        }
        let entries = scope.owned_entry_count(owner.id());
        assert!(entries <= 64, "{entries} entries for two live resources");
        assert_eq!(scope.live_node_count(), 2);

        // Entries that are still live survive every sweep.
        let live: Vec<_> = (0..100).map(|i| owner.atom(i)).collect();
        owner.dispose();
        assert_eq!(scope.live_node_count(), 0);
        assert!(!scope.dispose(live[0]));
    }
);

on_both_scopes!(
    disposing_a_signal_releases_its_subscriptions,
    disposing_a_sync_signal_releases_its_subscriptions,
    |scope| {
        use std::sync::Arc;

        let capture = Arc::new(());
        let held = Arc::clone(&capture);
        let atom = scope.atom(1i32);
        let sub = scope.subscribe(atom, move |_| {
            let _ = &held;
        });
        assert!(scope.dispose(atom));
        assert_eq!(Arc::strong_count(&capture), 1, "the listener was dropped");
        assert_eq!(scope.live_node_count(), 0);

        // The handle is inert now, even if its slots are in use again.
        let reused = scope.atom(2i32);
        let next = scope.subscribe(reused, |_| {});
        drop(sub);
        assert_eq!(scope.live_node_count(), 2);
        drop(next);
    }
);

on_both_scopes!(
    disposing_a_subscription_node_releases_its_link,
    disposing_a_sync_subscription_node_releases_its_link,
    |scope| {
        use core::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let unwatched = Arc::new(AtomicUsize::new(0));
        let runs = Arc::new(AtomicUsize::new(0));
        let atom = scope.atom(1i32);
        let count = Arc::clone(&unwatched);
        let _hook = scope.on_unwatched(atom, move || {
            count.fetch_add(1, Ordering::SeqCst);
        });
        let sub = scope.subscribe(atom, |_| {});
        let id = scope.inspect_graph()[0].subscribers[0];
        assert!(scope.dispose_id(id));
        assert!(!scope.dispose_id(id));
        assert_eq!(scope.inspect_graph()[0].subscribers.len(), 0);
        assert_eq!(unwatched.load(Ordering::SeqCst), 1);
        drop(sub);
        assert_eq!(unwatched.load(Ordering::SeqCst), 1);

        // Disposing a queued subscription keeps the ones queued behind it.
        let first = scope.subscribe(atom, |_| {});
        let count = Arc::clone(&runs);
        let _second = scope.subscribe(atom, move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        });
        scope.batch(|| {
            scope.set(atom, 2);
            let id = scope.inspect_graph()[0].subscribers[0];
            assert!(scope.dispose_id(id));
        });
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(scope.live_node_count(), 2);
        drop(first);
    }
);

#[test]
fn disposed_scope_releases_companion_state() {
    let scope = Scope::new();
    let state = crate::internal::get_or_init_scope_ext(&scope, || ());
    let weak = Rc::downgrade(&state);
    drop(state);
    assert!(weak.upgrade().is_some());
    scope.dispose_scope();
    assert!(weak.upgrade().is_none());
}

#[cfg(feature = "sync")]
#[test]
fn children_end_on_other_threads_while_the_parent_is_disposed() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use crate::SyncScope;

    for round in 0..200 {
        let parent = SyncScope::new();
        let torn_down = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(Barrier::new(4));
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let start = Arc::clone(&start);
                let children: Vec<_> = (0..16)
                    .map(|_| {
                        let child = parent.child_scope();
                        let count = Arc::clone(&torn_down);
                        child.on_dispose(move || {
                            count.fetch_add(1, Ordering::SeqCst);
                        });
                        child
                    })
                    .collect();
                let parent = parent.downgrade();
                thread::spawn(move || {
                    start.wait();
                    for (i, child) in children.into_iter().enumerate() {
                        if i % 2 == 0 {
                            child.dispose_scope();
                        }
                        drop(child);
                        // Briefly keeps the parent alive, so it can also end on this thread.
                        if let Some(parent) = parent.upgrade() {
                            drop(parent.child_scope());
                        }
                    }
                })
            })
            .collect();
        start.wait();
        if round % 2 == 0 {
            parent.dispose_scope();
            assert_eq!(parent.teardown_slot_count(), 0);
        }
        drop(parent);
        for worker in workers {
            worker.join().unwrap();
        }
        // Every other child was disposed explicitly. The parent may have reached the rest first.
        assert!((24..=48).contains(&torn_down.load(Ordering::SeqCst)));
    }
}

#[cfg(feature = "sync")]
#[test]
fn concurrent_children_do_not_accumulate_in_a_live_parent() {
    use crate::SyncScope;

    let parent = SyncScope::new();
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for i in 0..500 {
                    let child = parent.child_scope();
                    if i % 2 == 0 {
                        child.dispose_scope();
                    }
                }
            });
        }
    });
    // At most one child per thread was alive at any time.
    assert!(parent.teardown_slot_count() <= 4);
}

#[test]
fn child_scope_held_by_a_parent_value_can_end_with_it() {
    let parent = Scope::new();
    let holder = parent.atom_with(Some(parent.child_scope()), AtomOptions::new());
    parent.set(holder, None);
    parent.set(holder, Some(parent.child_scope()));
    assert!(parent.dispose(holder));
    assert!(parent.teardown_slot_count() <= 2);

    #[cfg(feature = "sync")]
    {
        let parent = crate::SyncScope::new();
        let options = crate::SyncAtomOptions::new();
        let holder = parent.atom_with(Some(parent.child_scope()), options);
        parent.set(holder, None);
        parent.set(holder, Some(parent.child_scope()));
        assert!(parent.dispose(holder));
        assert!(parent.teardown_slot_count() <= 2);
    }
}
