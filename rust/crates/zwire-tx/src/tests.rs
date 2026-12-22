use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::RefCell;

use zwire_core::internal::LayerIntentRecord;
use zwire_core::{NodeId, Scope};

use crate::{Draft, DraftBase, DraftError, OptimisticGuard, OptimisticLayer};

#[test]
fn overlapping_optimistic_layers_auto_rebase_surgical_revert_and_zero_flicker_settle() {
    let scope = Scope::new();
    let likes = scope.atom(10i32);
    let doubled = scope.computed(move |cx| cx.get(likes) * 2);

    let seen = Rc::new(RefCell::new(Vec::<i32>::new()));
    let seen_c = Rc::clone(&seen);
    let _sub = scope.subscribe(doubled, move |v| seen_c.borrow_mut().push(*v));

    let mut l1 = OptimisticLayer::new(&scope);
    l1.update(likes, |n| n + 1);
    assert_eq!(scope.get(likes), 11);

    let mut l2 = OptimisticLayer::new(&scope);
    l2.update(likes, |n| n + 1);
    assert_eq!(scope.get(likes), 12);

    // Concurrent server push updates committed base -> active intents auto-rebase!
    scope.set(likes, 15);
    assert_eq!(scope.get(likes), 17);
    assert_eq!(scope.get(doubled), 34);

    // First request fails -> surgical rollback preserves l2
    l1.revert();
    assert_eq!(scope.get(likes), 16);
    assert_eq!(scope.get(doubled), 32);

    // Second request succeeds -> atomic zero-flicker settle (value stays 16, NO extra notification!)
    let notifications_before = seen.borrow().len();
    l2.settle_with(|| scope.set(likes, 16));
    assert_eq!(scope.get(likes), 16);
    assert_eq!(
        seen.borrow().len(),
        notifications_before,
        "atomic settle with matching effective value must emit zero flicker"
    );
}

#[test]
fn try_settle_err_rolls_back_all_touched_and_newly_written_atoms_atomically() {
    let scope = Scope::new();
    let balance = scope.atom(100i32);
    let audit_seq = scope.atom(0i32);

    let mut layer = OptimisticLayer::new(&scope);
    layer.update(balance, |b| b - 30); // UI: 70
    assert_eq!(scope.get(balance), 70);

    let res: Result<(), &'static str> = layer.try_settle(|| {
        // Partially writes BOTH touched atom AND an untouched atom before failing!
        scope.set(balance, 70);
        scope.set(audit_seq, 1);
        Err("db commit failed")
    });
    assert_eq!(res, Err("db commit failed"));

    // Both balance AND audit_seq must be atomically restored to pre-settle base!
    assert_eq!(scope.get(balance), 100);
    assert_eq!(scope.get(audit_seq), 0);
    assert!(!layer.is_active());
}

#[cfg(feature = "std")]
#[test]
fn settle_panic_rolls_back_atomically() {
    let scope = Scope::new();
    let x = scope.atom(10i32);
    let y = scope.atom(20i32);

    let mut layer = OptimisticLayer::new(&scope);
    layer.update(x, |v| v + 5);
    assert_eq!(scope.get(x), 15);

    let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        layer.settle_with(|| {
            scope.set(x, 15);
            scope.set(y, 999);
            panic!("unexpected panic during settle");
        });
    }));
    assert!(res.is_err());
    assert_eq!(scope.get(x), 10);
    assert_eq!(scope.get(y), 20);
}

#[test]
fn optimistic_guard_auto_reverts_on_early_question_mark_return() {
    fn attempt_add(
        scope: &Scope,
        cart_count: zwire_core::Atom<usize>,
        fail: bool,
    ) -> Result<(), &'static str> {
        let mut guard = OptimisticGuard::new(scope);
        guard.update(cart_count, |n| n + 1);
        assert_eq!(scope.get(cart_count), 3);

        if fail {
            return Err("network timeout"); // Drop automatically reverts!
        }

        guard.settle_with(|| scope.set(cart_count, 3));
        Ok(())
    }

    let scope = Scope::new();
    let cart_count = scope.atom(2usize);

    assert_eq!(
        attempt_add(&scope, cart_count, true),
        Err("network timeout")
    );
    assert_eq!(
        scope.get(cart_count),
        2,
        "RAII guard must auto-revert on Err"
    );

    assert_eq!(attempt_add(&scope, cart_count, false), Ok(()));
    assert_eq!(scope.get(cart_count), 3);
}

#[test]
fn stm_draft_speculative_computed_and_read_set_conflict_verification() {
    let scope = Scope::new();
    let a = scope.atom(10i32);
    let b = scope.atom(20i32);
    let sum = scope.computed(move |cx| cx.get(a) + cx.get(b));

    // Speculative draft reads computed with staged writes without mutating live scope
    let mut d1 = Draft::new(&scope);
    assert_eq!(d1.get(sum), Ok(30));
    d1.set(a, 100).unwrap();
    assert_eq!(d1.get(sum), Ok(120));
    assert_eq!(scope.get(a), 10);
    assert_eq!(scope.get(sum), 30);

    // Concurrent write to `b` (which was read through `sum`!) triggers STM conflict
    scope.set(b, 25);
    assert_eq!(
        d1.commit_verified(),
        Err(DraftError::StmConflict { node: b.id() })
    );
    assert_eq!(
        scope.get(a),
        10,
        "conflicted draft must not commit staged writes"
    );
    assert!(d1.is_closed());
    assert_eq!(d1.set(a, 50), Err(DraftError::Closed));

    // Fresh draft without concurrent conflict commits cleanly
    let mut d2 = Draft::new(&scope);
    let cur = d2.get(a).unwrap();
    d2.set(a, cur + 40).unwrap();
    d2.commit_verified().unwrap();
    assert_eq!(scope.get(a), 50);
    assert_eq!(scope.get(sum), 75);
}

#[test]
fn draft_committed_vs_effective_base_mode_with_active_optimistic_layer() {
    let scope = Scope::new();
    let counter = scope.atom(10i32);

    let mut layer = OptimisticLayer::new(&scope);
    layer.update(counter, |v| v + 5); // committed = 10, effective = 15

    let d_committed = Draft::with_base(&scope, DraftBase::Committed);
    assert_eq!(d_committed.get(counter), Ok(10));

    let d_effective = Draft::with_base(&scope, DraftBase::Effective);
    assert_eq!(d_effective.get(counter), Ok(15));

    // Committing a draft writes to committed base, rebasing active optimistic layer!
    let mut d_write = Draft::new(&scope);
    d_write.set(counter, 100).unwrap();
    d_write.commit().unwrap();
    assert_eq!(scope.get(counter), 105); // 100 + 5 rebased!

    layer.revert();
    assert_eq!(scope.get(counter), 100);
}

#[test]
fn disposed_write_target_aborts_entire_draft() {
    for verified in [false, true] {
        let s = Scope::new();
        let a = s.atom(0);
        let b = s.atom(0);
        let mut draft = Draft::new(&s);
        draft.set(a, 1).unwrap();
        draft.set(b, 2).unwrap();
        assert!(s.dispose(b));
        let replacement = s.atom(10);
        let result = if verified {
            draft.commit_verified()
        } else {
            draft.commit()
        };
        assert_eq!(
            result,
            Err(DraftError::Core(zwire_core::CoreError::Disposed))
        );
        assert!(draft.is_closed());
        assert_eq!((s.get(a), s.get(replacement)), (0, 10));
    }
}

#[test]
fn disposal_during_draft_commit_rolls_back_without_notification() {
    let scope = Scope::new();
    let b = scope.atom(0);
    let weak = scope.downgrade();
    let a = scope.atom_with_eq(
        0,
        zwire_core::AtomOptions::new().equals(move |old, new| {
            if *new == 1 {
                weak.upgrade().unwrap().dispose(b);
            }
            old == new
        }),
    );
    let _sub = scope.subscribe(a, |_| panic!("subscriber saw a rolled back write"));
    let mut draft = Draft::new(&scope);
    draft.set(b, 2).unwrap();
    draft.set(a, 1).unwrap();
    assert_eq!(
        draft.commit(),
        Err(DraftError::Core(zwire_core::CoreError::Disposed))
    );
    assert_eq!(scope.get(a), 0);
}

#[cfg(feature = "std")]
#[test]
fn optimistic_layer_update_reverts_cleanly_after_subscriber_panic() {
    use core::cell::Cell;
    use std::rc::Rc;

    let scope = Scope::new();
    let a = scope.atom(0i32);
    let should_panic = Rc::new(Cell::new(true));
    let p_flag = Rc::clone(&should_panic);
    let _sub = scope.subscribe(a, move |v| {
        assert!(!(p_flag.get() && *v == 1), "subscriber panic");
    });

    let mut layer = OptimisticLayer::new(&scope);
    let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        layer.update(a, |n| n + 1);
    }));
    assert!(res.is_err());
    assert_eq!(scope.get(a), 1);

    should_panic.set(false);
    layer.revert();
    assert_eq!(scope.get(a), 0);
}

#[test]
fn failed_try_settle_rollback_avoids_aba_collision_and_preserves_zero_flicker() {
    let scope = Scope::new();
    let x = scope.atom(10i32);
    let other = scope.atom(1i32);
    let derived = scope.computed(move |cx| cx.get(x) * 2);
    assert_eq!(scope.get(derived), 20);

    let x_seen = Rc::new(RefCell::new(Vec::<i32>::new()));
    let x_seen_c = Rc::clone(&x_seen);
    let _sub = scope.subscribe(x, move |v| x_seen_c.borrow_mut().push(*v));

    let mut layer = OptimisticLayer::new(&scope);
    layer.update(other, |v| v + 1);

    let res: Result<(), &'static str> = layer.try_settle(|| {
        scope.set(x, 999);
        assert_eq!(scope.get(derived), 1998);
        Err("abort")
    });
    assert_eq!(res, Err("abort"));
    assert_eq!(scope.get(x), 10);
    assert_eq!(
        scope.get(derived),
        20,
        "rollback version must remain strictly monotonic to prevent ABA stale reads"
    );
    assert!(
        x_seen.borrow().is_empty(),
        "direct subscriber on rolled-back atom must see zero flicker"
    );
}

#[test]
fn inactive_layer_settle_with_is_noop_and_try_settle_rolls_back_atomically() {
    let scope = Scope::new();
    let a = scope.atom(10i32);
    let mut layer = OptimisticLayer::new(&scope);
    layer.update(a, |v| v + 5);
    layer.revert();
    assert!(!layer.is_active());

    let mut ran = false;
    layer.settle_with(|| {
        ran = true;
        scope.set(a, 99);
    });
    assert!(!ran, "settle_with on inactive layer must be a no-op");
    assert_eq!(scope.get(a), 10);

    let res: Result<(), &'static str> = layer.try_settle(|| {
        scope.set(a, 99);
        Err("inactive-boom")
    });
    assert_eq!(res, Err("inactive-boom"));
    assert_eq!(
        scope.get(a),
        10,
        "try_settle on inactive layer must still roll back atomically on Err"
    );
}

#[test]
fn try_settle_rolls_back_plain_atom_attached_to_optimistic_layer_mid_closure() {
    let scope = Scope::new();
    let plain = scope.atom(10i32);
    let other = scope.atom(1i32);

    let mut l1 = OptimisticLayer::new(&scope);
    l1.update(other, |v| v + 1);
    let mut l2 = OptimisticLayer::new(&scope);

    let res: Result<(), &'static str> = l1.try_settle(|| {
        scope.set(plain, 20);
        l2.update(plain, |v| v + 5);
        Err("rollback-plain")
    });
    assert_eq!(res, Err("rollback-plain"));
    assert_eq!(scope.get(plain), 15);
    l2.revert();
    assert_eq!(scope.get(plain), 10);
}

#[test]
fn draft_repeatable_reads_and_diamond_memoization() {
    use core::cell::Cell;

    let scope = Scope::new();
    let root = scope.atom(1i32);
    let evals = Rc::new(Cell::new(0usize));
    let evals_c = Rc::clone(&evals);
    let mid = scope.computed(move |cx| {
        evals_c.set(evals_c.get() + 1);
        cx.get(root) * 2
    });
    let left = scope.computed(move |cx| cx.get(mid) + 1);
    let right = scope.computed(move |cx| cx.get(mid) + 2);
    let top = scope.computed(move |cx| cx.get(left) + cx.get(right));

    let mut draft = Draft::new(&scope);
    assert_eq!(draft.get(root).unwrap(), 1);
    // Concurrent mutation outside the draft must not change repeatable reads inside the draft.
    scope.set(root, 99);
    assert_eq!(draft.get(root).unwrap(), 1);

    evals.set(0);
    assert_eq!(draft.get(top).unwrap(), 7);
    assert_eq!(
        evals.get(),
        1,
        "diamond computed must evaluate once per draft read"
    );
    assert!(matches!(
        draft.commit_verified(),
        Err(DraftError::StmConflict { .. })
    ));
}

#[cfg(feature = "sync")]
#[test]
fn sync_draft_diamond_memoization() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use zwire_core::SyncScope;

    let scope = SyncScope::new();
    let root = scope.atom(3i32);
    let evals = Arc::new(AtomicUsize::new(0));
    let evals_c = Arc::clone(&evals);
    let mid = scope.computed(move |cx| {
        evals_c.fetch_add(1, Ordering::Relaxed);
        cx.get(root) * 2
    });
    let left = scope.computed(move |cx| cx.get(mid) + 1);
    let right = scope.computed(move |cx| cx.get(mid) + 2);
    let top = scope.computed(move |cx| cx.get(left) + cx.get(right));

    let mut draft = crate::SyncDraft::new(&scope);
    evals.store(0, Ordering::Relaxed);
    assert_eq!(draft.get(top).unwrap(), 15);
    assert_eq!(
        evals.load(Ordering::Relaxed),
        1,
        "SyncDraft diamond computed must evaluate once"
    );
}

#[test]
fn raw_optimistic_and_draft_helpers() {
    use alloc::rc::Rc;

    let scope = Scope::new();
    let count = scope.atom(10i32);

    let mut layer = OptimisticLayer::new(&scope);
    layer.set_raw(count.id(), Rc::new(42i32)).unwrap();
    assert_eq!(scope.get(count), 42);
    layer.revert();
    assert_eq!(scope.get(count), 10);

    let mut draft = Draft::new(&scope);
    assert!(draft.is_open());
    let read_val = draft.get_raw(count.id()).unwrap();
    assert_eq!(*read_val.downcast_ref::<i32>().unwrap(), 10);
    draft.set_raw(count.id(), Rc::new(99i32)).unwrap();
    let staged = draft.get_raw(count.id()).unwrap();
    assert_eq!(*staged.downcast_ref::<i32>().unwrap(), 99);
    draft.commit_verified().unwrap();
    assert!(!draft.is_open());
    assert_eq!(scope.get(count), 99);
}

/// Touched atoms are searched while there are few and indexed beyond that. Neither may lose one or
/// list it twice.
#[test]
fn layers_and_settlements_track_any_number_of_atoms() {
    for n in [1i64, 16, 17, 18, 60] {
        let scope = Scope::new();
        let atoms: Vec<_> = (0..n).map(|i| scope.atom(i)).collect();
        let values = || atoms.iter().map(|&a| scope.get(a)).collect::<Vec<_>>();
        let initial = values();

        let mut layer = OptimisticLayer::new(&scope);
        for round in 0..2 {
            for &atom in &atoms {
                layer.update(atom, move |v| v + 100 + round);
            }
        }
        assert_eq!(values(), (0..n).map(|v| v + 201).collect::<Vec<_>>());
        assert!(
            layer
                .push_raw_intent(gone(&scope), raw_intent(layer.seq))
                .is_err()
        );
        let failed: Result<(), ()> = layer.try_settle(|| {
            for &atom in atoms.iter().chain(&atoms) {
                scope.update(atom, |v| v * 2 + 1);
            }
            Err(())
        });
        assert!(failed.is_err());
        assert_eq!(values(), initial, "{n} atoms");

        // Without a layer every atom is first seen by the capture.
        let failed: Result<(), ()> = layer.try_settle(|| {
            for &atom in atoms.iter().rev().chain(&atoms) {
                scope.update(atom, |v| v * 2 + 1);
            }
            Err(())
        });
        assert!(failed.is_err());
        assert_eq!(values(), initial, "{n} atoms");
    }
}

fn gone(scope: &Scope) -> NodeId {
    let atom = scope.atom(0i64);
    scope.dispose(atom);
    atom.id()
}

fn raw_intent(layer_seq: u64) -> LayerIntentRecord {
    LayerIntentRecord {
        layer_seq,
        updater: Rc::new(|_| Rc::new(0i64)),
    }
}
