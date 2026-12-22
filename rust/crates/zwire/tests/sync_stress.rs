//! Multi-threaded `SyncScope` stress tests covering concurrent optimistic layers,
//! STM drafts, `SyncReactiveCollection` aggregates/group-by, `ThreadSyncBridge`,
//! re-entrant subscriptions, and concurrent disposal.

use core::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread;
use std::time::Instant;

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

type Body = Arc<dyn Fn(i64) + Send + Sync>;
type Start = fn(&SyncScope, SyncSignal<i64>, Body) -> SyncSubscription;
type Write = Box<dyn Fn(i64) + Send + Sync>;

/// A signal over every kind of source, and how to write to it.
fn sources(scope: &SyncScope) -> Vec<(&'static str, SyncSignal<i64>, Write)> {
    let id = |row: &(u32, i64)| row.0;
    let by_value = |a: &(u32, i64), b: &(u32, i64)| b.1.cmp(&a.1);
    let first = |rows: &[(u32, i64)]| rows.first().map_or(0, |row| row.1);

    let atom = scope.atom(0i64);
    let input = scope.atom(0i64);
    let doubled = scope.computed(move |cx| cx.get(input) * 2);
    let halved = scope.computed(move |cx| cx.get(doubled) / 2);
    let tracked = scope.atom(0i64);
    let projection = scope.projection(0i64, move |cx, draft| {
        let next = cx.get(tracked);
        core::mem::replace(draft, next) != next
    });
    let rows = SyncReactiveCollection::new(scope, id, by_value);
    let top = rows.top_k_signal(1);
    let top = scope.computed(move |cx| cx.get(top).first().map_or(0, |row| row.1));
    let pure = SyncPureReactiveCollection::new(scope, id, |row| core::cmp::Reverse(row.1));
    let pure_top = pure.top_k_signal(1);
    let pure_top = scope.computed(move |cx| cx.with(pure_top, |rows| first(rows)));
    let tx_rows = SyncTransactionalCollection::new(scope, id, by_value);
    let tx_top = tx_rows.top_k_signal(1);
    let tx_top = scope.computed(move |cx| cx.with(tx_top, |rows| first(rows)));
    let map = SyncMapStore::<u32, i64>::new(scope);
    let field = map.field(1);
    // A field disposes itself when its last subscriber leaves.
    let keep = scope.subscribe(field, |_| {});
    let field = scope.computed(move |cx| cx.get(field).unwrap_or(0));

    let write = |atom: SyncAtom<i64>| -> Write {
        let scope = scope.clone();
        Box::new(move |v| scope.set(atom, v))
    };
    vec![
        ("atom", atom.into(), write(atom)),
        ("computed", halved.into(), write(input)),
        ("projection", projection.into(), write(tracked)),
        (
            "collection",
            top.into(),
            Box::new(move |v| rows.upsert((1, v))),
        ),
        (
            "pure collection",
            pure_top.into(),
            Box::new(move |v| pure.upsert((1, v))),
        ),
        (
            "transactional collection",
            tx_top.into(),
            Box::new(move |v| tx_rows.edit(|e| e.upsert((1, v)))),
        ),
        (
            "map store",
            field.into(),
            Box::new(move |v| {
                let _ = &keep;
                map.set_key(1, v);
            }),
        ),
    ]
}

/// Every kind of effect that runs once when it starts.
const STARTS: [(&str, Start); 3] = [
    ("effect", |scope, signal, body| {
        scope.effect(move |cx| {
            body(cx.get(signal));
            None
        })
    }),
    ("split_effect", |scope, signal, body| {
        let run = move |v: &i64, _: Option<&i64>| {
            body(*v);
            None
        };
        scope.split_effect(move |cx| cx.get(signal), run)
    }),
    ("watch", |scope, signal, body| {
        let run = move |_: Option<&i64>, v: &i64| {
            body(*v);
            None
        };
        scope.watch(signal, run, WatchOptions { immediate: true })
    }),
];

/// The value changes while the effect subscribes, and again during the run that follows, which
/// another thread then overtakes with a newer one.
#[test]
fn an_effect_that_is_overtaken_while_it_starts_ends_with_the_last_value() {
    let scope = SyncScope::new();
    for (source, signal, write) in sources(&scope) {
        let write: Arc<dyn Fn(i64) + Send + Sync> = write.into();
        for (kind, start) in STARTS {
            // A new signal, so that the hook runs for every effect.
            let own = scope.computed(move |cx| cx.get(signal));
            let changed = Arc::new(AtomicBool::new(false));
            let (in_hook, change) = (Arc::clone(&changed), Arc::clone(&write));
            let _hook = scope.on_watched(own, move || {
                change(1);
                in_hook.store(true, Ordering::SeqCst);
                None
            });
            let (entered_tx, entered_rx) = mpsc::channel();
            let (written_tx, written_rx) = mpsc::channel::<()>();
            let written_rx = Mutex::new(written_rx);
            let seen = Arc::new(AtomicI64::new(-1));
            let sink = Arc::clone(&seen);
            let starter = thread::current().id();
            let body: Body = Arc::new(move |value| {
                if thread::current().id() == starter && changed.swap(false, Ordering::SeqCst) {
                    entered_tx.send(()).unwrap();
                    written_rx.lock().unwrap().recv().unwrap();
                }
                sink.store(value, Ordering::SeqCst);
            });
            let _effect = thread::scope(|s| {
                let write = &write;
                s.spawn(move || {
                    entered_rx.recv().unwrap();
                    write(2);
                    written_tx.send(()).unwrap();
                });
                // In a batch, the starting thread does not flush what the hook has written.
                scope.batch(|| start(&scope, own.into(), body))
            });
            let seen = seen.load(Ordering::SeqCst);
            assert_eq!(seen, 2, "stale {kind} over a {source}");
        }
        write(0);
    }
}

/// Starts an effect while another thread writes. It must be left with the last value.
#[test]
fn effects_started_during_writes_end_with_the_last_value() {
    let budget = Duration::from_secs(2) * u32::try_from(soak_multiplier()).unwrap();
    let begin = Instant::now();
    let mut seed = 1u64;
    let mut jitter = move || {
        seed = seed.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
        Duration::from_micros((seed >> 33) % 150)
    };
    let mut round = 0;
    while round < 20 || begin.elapsed() < budget {
        round += 1;
        let scope = SyncScope::new();
        for (source, signal, write) in sources(&scope) {
            for (kind, start) in STARTS {
                // The hook widens the gap between reading the signal and hearing about changes.
                let own = scope.computed(move |cx| cx.get(signal));
                let _gap = scope.on_watched(own, || {
                    thread::sleep(Duration::from_micros(50));
                    None
                });
                let seen = Arc::new(AtomicI64::new(0));
                let sink = Arc::clone(&seen);
                let starter = thread::current().id();
                let body: Body = Arc::new(move |value| {
                    // Lets the runs of the writing thread overtake those of this one.
                    if thread::current().id() == starter {
                        thread::sleep(Duration::from_micros(50));
                    }
                    sink.store(value, Ordering::SeqCst);
                });
                let writing = AtomicBool::new(false);
                let pauses = [jitter(), jitter()];
                let _effect = thread::scope(|s| {
                    s.spawn(|| {
                        write(round);
                        writing.store(true, Ordering::SeqCst);
                        for (pause, value) in pauses.into_iter().zip([-round, 0]) {
                            thread::sleep(pause);
                            write(value);
                        }
                    });
                    while !writing.load(Ordering::SeqCst) {
                        thread::yield_now();
                    }
                    start(&scope, own.into(), body)
                });
                assert_eq!(scope.get(signal), 0);
                let seen = seen.load(Ordering::SeqCst);
                assert_eq!(seen, 0, "stale {kind} over a {source} on round {round}");
            }
        }
    }
}
