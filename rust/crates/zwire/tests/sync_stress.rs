//! Multi-threaded `SyncScope` stress tests covering concurrent optimistic layers,
//! STM drafts, `SyncReactiveCollection` aggregates/group-by, `ThreadSyncBridge`,
//! re-entrant subscriptions, and concurrent disposal.

use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use zwire::prelude::*;

fn soak_multiplier() -> usize {
    if std::env::var("ZWIRE_SOAK").as_deref() == Ok("1") {
        5
    } else {
        1
    }
}

#[test]
fn sync_scope_multi_thread_tx_and_draft_contention() {
    let scope = SyncScope::new();
    let counter = scope.atom(0_i64);
    let mirror = scope.atom(0_i64);
    let doubled = scope.computed(move |cx| cx.get(counter) * 2 + cx.get(mirror));

    let threads = 8_usize;
    let iters = 80 * soak_multiplier();
    let barrier = Arc::new(Barrier::new(threads));
    let settled_writes = Arc::new(AtomicUsize::new(0));
    let draft_commits = Arc::new(AtomicUsize::new(0));
    let draft_conflicts = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let sc = scope.clone();
        let b = Arc::clone(&barrier);
        let sw = Arc::clone(&settled_writes);
        let dc = Arc::clone(&draft_commits);
        let df = Arc::clone(&draft_conflicts);
        handles.push(thread::spawn(move || {
            b.wait();
            for i in 0..iters {
                match (tid + i) % 4 {
                    0 => {
                        let mut layer = SyncOptimisticLayer::new(&sc);
                        layer.update(counter, |v| v + 1);
                        let _ = sc.get(doubled);
                        if i % 2 == 0 {
                            let _ = layer.settle_with(|s| s.update(counter, |v| v + 1));
                            sw.fetch_add(1, Ordering::Relaxed);
                        } else {
                            layer.revert();
                        }
                    }
                    1 => {
                        let mut draft = SyncDraft::new(&sc);
                        let cur = draft.get(counter).unwrap();
                        draft.set(counter, cur + 1).unwrap();
                        draft.set(mirror, cur).unwrap();
                        match draft.commit_verified() {
                            Ok(()) => {
                                dc.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(DraftError::StmConflict { .. }) => {
                                df.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(other) => panic!("unexpected draft error: {other:?}"),
                        }
                    }
                    2 => {
                        sc.batch(|| {
                            sc.update(counter, |v| v + 1);
                            sc.update(mirror, |v| v + 1);
                        });
                        sw.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        let v1 = sc.get(counter);
                        let v2 = sc.get(doubled);
                        let _ = (v1, v2);
                    }
                }
            }
        }));
    }

    for h in handles {
        h.join().expect("worker thread panicked");
    }

    // All optimistic layers have closed; derived computed must match exact committed state.
    let final_counter = scope.get(counter);
    let final_mirror = scope.get(mirror);
    assert_eq!(scope.get(doubled), final_counter * 2 + final_mirror);
    assert!(settled_writes.load(Ordering::Relaxed) > 0);
    assert!(draft_commits.load(Ordering::Relaxed) + draft_conflicts.load(Ordering::Relaxed) > 0);
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct StressOrder {
    id: u32,
    bucket: u8,
    qty: i64,
}

struct CollectingAdapter(Arc<Mutex<Vec<Vec<StatePatch>>>>);

impl ThreadSyncAdapter for CollectingAdapter {
    fn push(&self, patches: &[StatePatch]) {
        self.0.lock().unwrap().push(patches.to_vec());
    }
    fn subscribe(
        &self,
        _on_remote: Arc<dyn Fn(&[StatePatch]) + Send + Sync>,
    ) -> Box<dyn FnOnce() + Send + Sync> {
        Box::new(|| {})
    }
}

#[test]
fn sync_collection_and_bridge_stress() {
    let scope = SyncScope::new();
    let total_atom = sync_hydratable(&scope, "total", 0_i64);
    let orders: SyncReactiveCollection<
        StressOrder,
        u32,
        fn(&StressOrder) -> u32,
        fn(&StressOrder, &StressOrder) -> core::cmp::Ordering,
    > = SyncReactiveCollection::new(
        &scope,
        |o| o.id,
        |a, b| b.qty.cmp(&a.qty).then_with(|| a.id.cmp(&b.id)),
    );

    let top5 = orders.top_k_signal(5);
    let agg_sum = orders.aggregate_signal(|rows| rows.iter().map(|r| r.qty).sum::<i64>());
    let grouped = orders.group_by_signal(|o| o.bucket);

    let pushed_batches = Arc::new(Mutex::new(Vec::<Vec<StatePatch>>::new()));
    let pushed_ref = Arc::clone(&pushed_batches);
    let bridge = create_thread_sync_bridge(&scope, CollectingAdapter(pushed_ref));

    let writers = 4_usize;
    let readers = 4_usize;
    let iters = 60 * soak_multiplier();
    let barrier = Arc::new(Barrier::new(writers + readers));
    let mut handles = Vec::with_capacity(writers + readers);

    for wid in 0..writers {
        let sc = scope.clone();
        let col = orders.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            for i in 0..iters {
                let id = u32::try_from((wid * 31 + i) % 40).unwrap();
                let qty = i64::try_from((wid + i) % 17 + 1).unwrap();
                if i % 5 == 0 {
                    col.delete(&id);
                } else {
                    col.upsert(StressOrder {
                        id,
                        bucket: u8::try_from(id % 4).unwrap(),
                        qty,
                    });
                }
                sc.set(total_atom, i64::try_from(wid * iters + i).unwrap());
            }
        }));
    }

    for _ in 0..readers {
        let sc = scope.clone();
        let top = top5;
        let sum = agg_sum;
        let grp = grouped;
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            for _ in 0..iters {
                drop(sc.get(top));
                let _ = sc.get(sum);
                drop(sc.get(grp));
            }
        }));
    }

    for h in handles {
        h.join().expect("collection stress thread panicked");
    }

    bridge.flush();
    // Verify aggregate sum and group counts match exact final snapshot of collection.
    let all_rows = orders.get_range(0, 1000);
    let expected_sum: i64 = all_rows.iter().map(|r| r.qty).sum();
    assert_eq!(scope.get(agg_sum), expected_sum);
    let groups = scope.get(grouped);
    let grouped_count: usize = groups.values().map(Vec::len).sum();
    assert_eq!(grouped_count, all_rows.len());
    assert!(!pushed_batches.lock().unwrap().is_empty());
    drop(bridge);
}

#[test]
fn sync_scope_reentrant_subscribe_and_concurrent_dispose() {
    let rounds = 15 * soak_multiplier();
    for _ in 0..rounds {
        let scope = SyncScope::new();
        let a = scope.atom(0_i32);
        let b = scope.atom(0_i32);
        let weak = scope.downgrade();

        let _sub = scope.subscribe(a, move |val| {
            if let Some(sc) = weak.upgrade()
                && *val < 5
            {
                sc.set(b, *val * 10);
            }
        });

        let barrier = Arc::new(Barrier::new(3));
        let sc_w = scope.clone();
        let b1 = Arc::clone(&barrier);
        let writer = thread::spawn(move || {
            b1.wait();
            for v in 1..=20 {
                sc_w.set(a, v);
            }
        });

        let sc_r = scope.clone();
        let b2 = Arc::clone(&barrier);
        let reader = thread::spawn(move || {
            b2.wait();
            for _ in 0..20 {
                let _ = sc_r.try_get(a);
                let _ = sc_r.try_get(b);
            }
        });

        barrier.wait();
        scope.dispose_scope();
        writer.join().expect("writer panicked during dispose");
        reader.join().expect("reader panicked during dispose");
        assert!(scope.is_disposed());
    }
}
