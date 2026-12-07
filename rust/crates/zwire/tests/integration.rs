//! Cross-crate integration tests verifying composition of `zwire-core`, `zwire-tx`,
//! `zwire-collections`, and `zwire-protocol` through the 5 zero-cost extension slots.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use zwire::prelude::*;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    id: u32,
    score: i32,
}

#[test]
fn reactive_collection_batch_coalesces_materialization_and_works_with_stm_draft() {
    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |e: &Entry| e.id, |a, b| b.score.cmp(&a.score));
    let top3 = col.top_k_signal(3);
    let leader_id = scope.computed(move |cx| cx.with(top3, |rows| rows.first().map(|e| e.id)));

    let notifications = Rc::new(Cell::new(0usize));
    let n_c = Rc::clone(&notifications);
    let _sub = scope.subscribe(leader_id, move |_| n_c.set(n_c.get() + 1));

    // Batch 100 inserts -> flush hook coalesces into exactly 1 subscriber notification!
    scope.batch(|| {
        for i in 1..=100u32 {
            col.upsert(Entry {
                id: i,
                score: i32::try_from(i).unwrap() * 10,
            });
        }
    });
    assert_eq!(scope.get(leader_id), Some(100));
    assert_eq!(notifications.get(), 1);

    // Off-top update is O(1) pruned -> 0 notifications
    col.upsert(Entry { id: 1, score: 15 });
    assert_eq!(notifications.get(), 1);

    // STM Draft reads reactive top3 and detects conflict if top3 changes before commit
    let target = scope.atom(0u32);
    let mut draft = Draft::new(&scope);
    let best = draft.get(top3).unwrap()[0].id;
    assert_eq!(best, 100);
    draft.set(target, best).unwrap();

    // New leader arrives -> invalidates top3 -> STM commit_verified rejects!
    col.upsert(Entry {
        id: 999,
        score: 99_999,
    });
    assert_eq!(
        draft.commit_verified(),
        Err(DraftError::StmConflict { node: top3.id() })
    );
    assert_eq!(scope.get(target), 0);
}

#[test]
fn end_to_end_hydrate_optimistic_settle_and_inspector() {
    let scope = Scope::new();
    let writes = Rc::new(RefCell::new(Vec::<String>::new()));
    let w_c = Rc::clone(&writes);
    let _insp = attach_inspector(
        &scope,
        InspectorHook {
            on_write: Some(Rc::new(move |ev| {
                if let Some(k) = &ev.key {
                    w_c.borrow_mut().push(k.clone());
                }
            })),
            ..InspectorHook::default()
        },
    );

    hydrate_json(&scope, r#"{"credits":500}"#).unwrap();
    let credits = hydratable(&scope, "credits", 0i64);
    assert_eq!(scope.get(credits), 500);

    let mut guard = OptimisticGuard::new(&scope);
    guard.update(credits, |c| c - 100);
    assert_eq!(scope.get(credits), 400);

    // Settling atomically forwards committed base write to inspector
    guard.settle_with(|| scope.set(credits, 400));
    assert_eq!(scope.get(credits), 400);
    assert_eq!(dehydrate_json(&scope), r#"{"credits":400}"#);
    assert_eq!(*writes.borrow(), vec![String::from("credits")]);
}

#[test]
fn scope_drops_without_rc_reference_cycles_across_all_layers() {
    struct DropCounter(Rc<Cell<usize>>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    struct DummySource(Rc<Cell<usize>>);
    impl ExternalSource<i32> for DummySource {
        fn get_snapshot(&self) -> i32 {
            7
        }
        fn subscribe(&self, _on_update: Box<dyn Fn(i32)>) -> zwire::core::CleanupFn {
            Box::new(|| {})
        }
    }
    impl Drop for DummySource {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    let drops = Rc::new(Cell::new(0usize));
    let weak = {
        let scope = Scope::new();
        let w = scope.downgrade();

        let _atom = scope.atom_with(DropCounter(Rc::clone(&drops)), AtomOptions::new());
        let a = hydratable(&scope, "n", 1i64);
        let d_comp = DropCounter(Rc::clone(&drops));
        let comp = scope.computed(move |cx| {
            let _keep = &d_comp;
            cx.get(a) * 2
        });
        scope.subscribe(comp, |_| {}).detach();
        scope
            .effect(move |cx| {
                let _ = cx.get(comp);
                None
            })
            .detach();

        attach_inspector(
            &scope,
            InspectorHook {
                on_write: Some(Rc::new(|_| {})),
                ..InspectorHook::default()
            },
        )
        .detach();

        let ext = from_external_source(&scope, DummySource(Rc::clone(&drops)));
        scope.subscribe(ext, |_| {}).detach();

        let col = ReactiveCollection::new(&scope, |e: &Entry| e.id, |x, y| y.score.cmp(&x.score));
        let top2 = col.top_k_signal(2);
        scope.subscribe(top2, |_| {}).detach();
        col.upsert(Entry { id: 1, score: 10 });

        assert!(w.upgrade().is_some());
        w
    };

    assert!(
        weak.upgrade().is_none(),
        "Scope leaked via an internal Rc reference cycle"
    );
    assert_eq!(
        drops.get(),
        3,
        "atom value, computed closure, and ExternalSource must all drop with Scope"
    );
}

#[test]
fn collection_edits_can_read_reenter_and_migrate_keys() {
    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |item: &(i32, i32)| item.0, Ord::cmp);
    col.upsert((1, 1));
    assert!(col.update(&1, |current| {
        assert_eq!(col.get(&1), Some(*current));
        col.upsert((3, 3));
        (2, 2)
    }));
    assert!(!col.contains_key(&1));
    assert!(!col.mutate(&2, |item| {
        assert!(col.contains_key(&2));
        col.delete(&2);
        col.upsert((2, 4));
        item.1 = 9;
    }));
    assert_eq!(col.get_top_k(2), [(2, 4), (3, 3)]);
}

#[test]
fn reactive_collection_disposes_and_prunes_top_k_signals() {
    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |e: &Entry| e.id, |a, b| b.score.cmp(&a.score));
    col.upsert(Entry { id: 1, score: 10 });

    let top1 = col.top_k_signal(1);
    let top2 = col.top_k_signal(2);
    assert_eq!(scope.get(top1).len(), 1);

    assert!(col.dispose_top_k_signal(top1));
    assert!(!col.dispose_top_k_signal(top1));
    assert!(scope.try_get(top1).is_err());

    // Disposing top2 directly via Scope::dispose must also prune cleanly on next collection write
    assert!(scope.dispose(top2));
    col.upsert(Entry { id: 2, score: 20 });
    assert!(scope.try_get(top2).is_err());
}

#[test]
fn reactive_collection_mid_batch_read_sees_subsequent_same_batch_writes() {
    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |e: &Entry| e.id, |a, b| b.score.cmp(&a.score));
    let top2 = col.top_k_signal(2);

    let seen = Rc::new(RefCell::new(Vec::<Vec<u32>>::new()));
    let seen_c = Rc::clone(&seen);
    let _sub = scope.subscribe(top2, move |rows| {
        seen_c
            .borrow_mut()
            .push(rows.iter().map(|e| e.id).collect());
    });

    scope.batch(|| {
        col.upsert(Entry { id: 1, score: 10 });
        assert_eq!(
            scope
                .get(top2)
                .into_iter()
                .map(|e| e.id)
                .collect::<Vec<_>>(),
            vec![1]
        );
        col.upsert(Entry { id: 2, score: 20 });
        assert_eq!(
            scope
                .get(top2)
                .into_iter()
                .map(|e| e.id)
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
    });

    assert_eq!(*seen.borrow(), vec![vec![2, 1]]);
}

#[test]
fn reactive_collection_caches_top_k_signal_and_prunes_disposed_views() {
    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |e: &Entry| e.id, |a, b| b.score.cmp(&a.score));
    col.upsert(Entry { id: 1, score: 10 });

    let s1 = col.top_k_signal(3);
    let s2 = col.top_k_signal(3);
    assert_eq!(s1.id(), s2.id(), "top_k_signal(k) should cache live signal");
    assert_eq!(scope.get(s1).len(), 1);

    assert!(scope.dispose(s1));
    col.upsert(Entry { id: 2, score: 20 });

    let s3 = col.top_k_signal(3);
    assert_ne!(
        s3.id(),
        s1.id(),
        "disposed cached top_k_signal must be replaced with a fresh signal"
    );
    assert_eq!(
        scope.get(s3).into_iter().map(|e| e.id).collect::<Vec<_>>(),
        vec![2, 1]
    );
}

#[test]
fn reactive_windows_follow_reconfiguration_and_keep_top_k_handles() {
    type Compare = fn(&Entry, &Entry) -> core::cmp::Ordering;
    type Filter = fn(&Entry) -> bool;
    let scope = Scope::new();
    let ascending: Compare = |a, b| a.score.cmp(&b.score);
    let positive: Filter = |r| r.score > 0;
    let col = ReactiveCollection::with_filter(&scope, |e: &Entry| e.id, ascending, positive);
    let window = col.range_signal(1, 2);
    let item = col.get_signal(2);
    let has = col.has_signal(5);
    let size = col.len_signal();
    let count = col.indexed_len_signal();
    let top = col.top_k_signal(1);
    let changes = Rc::new(Cell::new(0));
    let seen = Rc::clone(&changes);
    let _subscription = scope.subscribe(window, move |_| seen.set(seen.get() + 1));
    col.upsert_many((0..400).map(|id| Entry {
        id,
        score: i32::try_from(id).unwrap(),
    }));
    assert_eq!(col.get_range(126, 3)[2].id, 129);
    assert_eq!(scope.get(count), 399);
    assert_eq!(scope.get(size), 400);
    assert!(scope.get(has));
    assert_eq!(scope.get(item).unwrap().id, 2);
    assert_eq!(scope.get(top)[0].id, 1);
    assert_eq!(col.get_range(usize::MAX, usize::MAX), []);
    assert_eq!(col.get_range(0, 0), []);
    assert!(col.set_ordering(|a, b| b.score.cmp(&a.score), |_| true));
    assert_eq!(scope.get(window)[0].id, 398);
    assert_eq!(scope.get(top)[0].id, 399);
    assert_eq!(col.iter_sorted().next().unwrap().id, 399);
    assert_eq!(changes.get(), 2);
    col.clear();
    assert_eq!(scope.get(top), []);
    assert_eq!(scope.get(item), None);
    assert!(!scope.get(has));
    assert_eq!(scope.get(count), 0);
}

#[test]
fn transactional_rows_rebase_restore_and_verify_draft_reads() {
    let scope = Scope::new();
    let col = TransactionalCollection::new(&scope, |e: &Entry| e.id, |a, b| a.score.cmp(&b.score));
    col.edit(|rows| rows.upsert(Entry { id: 1, score: 4 }));
    let window = col.range_signal(0, 4);
    let mut layer = OptimisticLayer::new(&scope);
    col.optimistic(&mut layer, |rows| {
        rows.update(&1, |r| Entry {
            id: 1,
            score: r.score + 5,
        });
        rows.upsert(Entry { id: 2, score: 8 });
    });
    assert_eq!(scope.get(window)[0].id, 2);
    col.edit(|rows| rows.upsert(Entry { id: 1, score: 20 }));
    assert_eq!(col.get(&1).unwrap().score, 25);
    let mut draft = Draft::new(&scope);
    draft
        .run(|| {
            col.edit(|rows| {
                rows.delete(&1);
                rows.upsert(Entry { id: 3, score: 3 });
            });
            assert_eq!(col.get_range(0, 10), [Entry { id: 3, score: 3 }]);
        })
        .unwrap();
    assert!(col.get(&3).is_none());
    col.edit(|rows| rows.upsert(Entry { id: 4, score: 99 }));
    assert!(matches!(
        draft.commit_verified(),
        Err(DraftError::StmConflict { .. })
    ));
    layer.revert();
    assert!(col.get(&2).is_none());
    assert_eq!(col.get(&1).unwrap().score, 20);
    let mut committed = Draft::new(&scope);
    committed
        .run(|| {
            col.edit(|rows| {
                rows.update(&1, |r| Entry {
                    id: 7,
                    score: r.score,
                });
            });
        })
        .unwrap();
    committed.commit().unwrap();
    assert_eq!(col.get_range(0, 1)[0].id, 7);
}

#[test]
fn policy_callbacks_can_reenter_and_throw_without_partially_publishing_rows() {
    use core::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;

    type Hook = Rc<RefCell<Option<Box<dyn FnOnce()>>>>;
    fn run(hook: &Hook) {
        let callback = hook.borrow_mut().take();
        if let Some(callback) = callback {
            callback();
        }
    }
    let scope = Scope::new();
    let id_hook = Hook::default();
    let cmp_hook = Hook::default();
    let filter_hook = Hook::default();
    let (id, cmp, filter) = (
        Rc::clone(&id_hook),
        Rc::clone(&cmp_hook),
        Rc::clone(&filter_hook),
    );
    let col = Rc::new(ReactiveCollection::with_filter(
        &scope,
        move |r: &i32| {
            run(&id);
            *r
        },
        move |a, b| {
            run(&cmp);
            a.cmp(b)
        },
        move |_| {
            run(&filter);
            true
        },
    ));
    col.upsert_many([1, 3, 5]);
    let window = col.range_signal(0, 3);
    for hook in [&id_hook, &filter_hook, &cmp_hook] {
        let inner = Rc::clone(&col);
        hook.replace(Some(Box::new(move || {
            assert_eq!(inner.get(&3), Some(3));
            inner.upsert(4);
        })));
        assert!(!col.try_upsert(2));
        assert_eq!(scope.get(window), [1, 3, 4]);
        col.delete(&4);
    }
    cmp_hook.replace(Some(Box::new(|| panic!("invalid order"))));
    assert!(catch_unwind(AssertUnwindSafe(|| col.upsert_many([7, 9]))).is_err());
    assert_eq!(scope.get(window), [1, 3, 5]);
    assert_eq!(col.len(), 3);
    let only = 2;
    assert!(col.set_ordering(|a, b| b.cmp(a), move |v| *v > only));
    let inner = Rc::downgrade(&col);
    let filtered = col.top_k_filtered_signal(1, move |r| inner.upgrade().unwrap().contains_key(r));
    assert_eq!(scope.get(filtered), [5]);
}

#[test]
fn detached_rank_search_preserves_order_across_splits_and_dense_gaps() {
    // Inserting at an interior boundary repeatedly exhausts its fractional rank space.
    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |r: &(i32, i32)| r.0, |a, b| a.1.cmp(&b.1));
    let mut expected = std::collections::BTreeMap::new();
    for id in [0, 1, 2].into_iter().chain((3..800).rev()) {
        let score = if id == 1 { 801 } else { id };
        col.upsert((id, score));
        expected.insert(id, score);
    }
    for id in (2..800).step_by(3) {
        let score = (id * 7) % 31;
        col.upsert((id, score));
        expected.insert(id, score);
    }
    for id in (1..800).step_by(7) {
        col.delete(&id);
        expected.remove(&id);
    }
    let mut expected: Vec<_> = expected.into_iter().collect();
    expected.sort_by_key(|&(id, score)| (score, id));
    assert_eq!(col.get_range(0, usize::MAX), expected);
}

#[test]
fn reactive_collection_per_key_signals_and_filtered_top_k_prune_in_o1() {
    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |e: &Entry| e.id, |a, b| a.score.cmp(&b.score));
    col.upsert_many((0..200u32).map(|id| Entry {
        id,
        score: i32::try_from(id).unwrap() * 10,
    }));

    // Per-key O(1) get_signal & has_signal isolation
    let k1_evals = Rc::new(Cell::new(0usize));
    let k1_evals_c = Rc::clone(&k1_evals);
    let k1_sig = col.get_signal(1);
    let k1_has = col.has_signal(1);
    let k1_derived = scope.computed(move |cx| {
        k1_evals_c.set(k1_evals_c.get() + 1);
        (cx.get(k1_sig).map(|e| e.score), cx.get(k1_has))
    });
    let _k1_sub = scope.subscribe(k1_derived, |_| {});
    assert_eq!(scope.get(k1_derived), (Some(10), true));
    assert_eq!(k1_evals.get(), 1);

    // Filtered Top-3 (even IDs only) with O(1) boundary pruning
    let pred_evals = Rc::new(Cell::new(0usize));
    let pred_evals_c = Rc::clone(&pred_evals);
    let ftop_calls = Rc::new(Cell::new(0usize));
    let ftop_calls_c = Rc::clone(&ftop_calls);
    let ftop = col.top_k_filtered_signal(3, move |e| {
        pred_evals_c.set(pred_evals_c.get() + 1);
        e.id % 2 == 0
    });
    let _ftop_sub = scope.subscribe(ftop, move |_| {
        ftop_calls_c.set(ftop_calls_c.get() + 1);
    });
    assert_eq!(
        scope
            .get(ftop)
            .into_iter()
            .map(|e| e.id)
            .collect::<Vec<_>>(),
        vec![0, 2, 4]
    );
    let initial_pred_evals = pred_evals.get();

    // Mutate unrelated high-score rows via upsert & small upsert_many ->
    // 0 k1_derived evals, 0 ftop notifications, and O(1) predicate checks (no full scan).
    col.upsert(Entry {
        id: 150,
        score: 1505,
    });
    col.upsert_many([
        Entry {
            id: 160,
            score: 1605,
        },
        Entry {
            id: 170,
            score: 1705,
        },
    ]);
    assert_eq!(k1_evals.get(), 1);
    assert_eq!(ftop_calls.get(), 0);
    assert!(
        pred_evals.get() - initial_pred_evals <= 8,
        "boundary pruning should only evaluate predicate on touched rows, not full scan"
    );

    // Mutate key 1 (odd ID -> rejected by even predicate, but triggers key 1 signal)
    col.upsert(Entry { id: 1, score: 15 });
    assert_eq!(scope.get(k1_derived), (Some(15), true));
    assert_eq!(k1_evals.get(), 2);
    assert_eq!(ftop_calls.get(), 0);

    // Move an even ID inside Top-3 -> triggers ftop once!
    col.upsert(Entry { id: 100, score: 5 });
    assert_eq!(ftop_calls.get(), 1);
    assert_eq!(
        scope
            .get(ftop)
            .into_iter()
            .map(|e| e.id)
            .collect::<Vec<_>>(),
        vec![0, 100, 2]
    );
    assert!(col.dispose_top_k_signal(ftop));
}

#[test]
fn reactive_collection_key_migration_displacing_target_updates_filtered_top_k() {
    #[derive(Clone, Debug, PartialEq)]
    struct Row {
        id: u32,
        score: i32,
        active: bool,
    }

    let scope = Scope::new();
    let col = ReactiveCollection::new(&scope, |r: &Row| r.id, |a, b| a.score.cmp(&b.score));
    col.upsert_many([
        Row {
            id: 1,
            score: 50,
            active: false,
        },
        Row {
            id: 2,
            score: 10,
            active: true,
        },
        Row {
            id: 3,
            score: 20,
            active: true,
        },
    ]);

    let ftop = col.top_k_filtered_signal(2, |r| r.active);
    let _sub = scope.subscribe(ftop, |_| {});
    assert_eq!(
        scope
            .get(ftop)
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );

    // Migrate inactive row id=1 onto active row id=2 (displacing id=2 while remaining inactive).
    col.mutate(&1, |r| {
        r.id = 2;
        r.score = 100;
        r.active = false;
    });

    assert_eq!(
        scope
            .get(ftop)
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![3]
    );
}
