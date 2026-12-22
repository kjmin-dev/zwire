//! Signals of single rows: every write reaches the signals of its keys and no others.
#![cfg(feature = "collections")]

use core::cell::Cell;
use core::panic::AssertUnwindSafe;
use std::collections::BTreeMap;
use std::panic::catch_unwind;
use std::rc::Rc;

use zwire::prelude::*;

#[derive(Debug, Clone, PartialEq)]
struct Row {
    id: u32,
    score: i64,
}

const KEYS: u32 = 8;

macro_rules! key_signal_tests {
    ($name:ident, $scope:ident, $new:expr) => {
        mod $name {
            use super::*;

            #[test]
            fn rows_stay_current_through_every_kind_of_write() {
                for seed in 1..=20u64 {
                    let scope = $scope::new();
                    let col = $new(&scope);
                    let mut model: BTreeMap<u32, Row> = BTreeMap::new();
                    let rows: Vec<_> = (0..KEYS).map(|id| col.get_signal(id)).collect();
                    let present: Vec<_> = (0..KEYS).map(|id| col.has_signal(id)).collect();
                    let len = col.len_signal();
                    // Even keys are watched, odd ones are only read.
                    let subs: Vec<_> = rows
                        .iter()
                        .step_by(2)
                        .map(|&row| scope.subscribe(row, |_| {}))
                        .collect();
                    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                    let mut below = |n: u64| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        (state >> 20) % n
                    };
                    for step in 0..300 {
                        let id = u32::try_from(below(u64::from(KEYS))).unwrap();
                        let to = u32::try_from(below(u64::from(KEYS))).unwrap();
                        let score = i64::try_from(below(5)).unwrap();
                        let row = Row { id, score };
                        match below(8) {
                            0..=2 => {
                                col.upsert(row.clone());
                                model.insert(id, row);
                            }
                            3 => {
                                // The row may move to the key of another one.
                                let moved = col.update(&id, |r| Row {
                                    id: to,
                                    score: r.score + 1,
                                });
                                let old = model.remove(&id);
                                assert_eq!(moved, old.is_some());
                                if let Some(old) = old {
                                    let score = old.score + 1;
                                    model.insert(to, Row { id: to, score });
                                }
                            }
                            4 => {
                                let batch = vec![row, Row { id: to, score: 9 }];
                                col.upsert_many(batch.clone());
                                model.extend(batch.into_iter().map(|r| (r.id, r)));
                            }
                            5 => {
                                assert_eq!(col.delete(&id).is_some(), model.remove(&id).is_some());
                            }
                            6 => scope.batch(|| {
                                col.upsert(row.clone());
                                model.insert(id, row);
                                assert_eq!(col.delete(&to).is_some(), model.remove(&to).is_some());
                            }),
                            _ if below(4) == 0 => {
                                col.clear();
                                model.clear();
                            }
                            _ => {}
                        }
                        for key in 0..KEYS {
                            let at = key as usize;
                            let expected = model.get(&key);
                            assert_eq!(scope.get(rows[at]).as_ref(), expected, "{seed} {step}");
                            assert_eq!(scope.get(present[at]), expected.is_some());
                        }
                        assert_eq!(scope.get(len), model.len());
                    }
                    drop(subs);
                }
            }

            #[test]
            fn a_panicking_effect_does_not_hide_a_write_from_a_row() {
                let scope = $scope::new();
                let col = $new(&scope);
                let top = scope.subscribe(col.top_k_signal(1), |_| panic!("effect"));
                let row = col.get_signal(1);
                assert_eq!(scope.get(row), None);
                let write = || col.upsert(Row { id: 1, score: 1 });
                assert!(catch_unwind(AssertUnwindSafe(write)).is_err());
                assert_eq!(scope.get(row), Some(Row { id: 1, score: 1 }));
                drop(top);
            }
        }
    };
}

key_signal_tests!(reactive, Scope, |scope: &Scope| ReactiveCollection::new(
    scope,
    |r: &Row| r.id,
    |a: &Row, b: &Row| b.score.cmp(&a.score)
));
key_signal_tests!(pure, Scope, |scope: &Scope| PureReactiveCollection::new(
    scope,
    |r: &Row| r.id,
    |r: &Row| -r.score
));

#[cfg(feature = "sync")]
key_signal_tests!(sync_reactive, SyncScope, |scope: &SyncScope| {
    SyncReactiveCollection::new(
        scope,
        |r: &Row| r.id,
        |a: &Row, b: &Row| b.score.cmp(&a.score),
    )
});
#[cfg(feature = "sync")]
key_signal_tests!(sync_pure, SyncScope, |scope: &SyncScope| {
    SyncPureReactiveCollection::new(scope, |r: &Row| r.id, |r: &Row| -r.score)
});

#[cfg(feature = "sync")]
mod threads {
    use core::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;

    use super::{KEYS, Row};
    use zwire::prelude::*;

    macro_rules! converges {
        ($name:ident, $new:expr) => {
            /// Writers share all keys, while signals of the same keys come and go.
            #[test]
            fn $name() {
                for _ in 0..15 {
                    let scope = SyncScope::new();
                    let col = $new(&scope);
                    let seen: Vec<_> = (0..KEYS).map(|_| Arc::new(AtomicI64::new(-1))).collect();
                    let rows: Vec<_> = (0..KEYS).map(|id| col.get_signal(id)).collect();
                    let unwatched: Vec<_> = (0..KEYS).map(|id| col.get_signal(id)).collect();
                    let subs: Vec<_> = rows
                        .iter()
                        .zip(&seen)
                        .map(|(&row, seen)| {
                            let seen = Arc::clone(seen);
                            scope.subscribe(row, move |row: &Option<Row>| {
                                let score = row.as_ref().map_or(-1, |r| r.score);
                                seen.store(score, Ordering::SeqCst);
                            })
                        })
                        .collect();
                    thread::scope(|threads| {
                        for t in 0..3i64 {
                            let (col, scope) = (&col, &scope);
                            threads.spawn(move || {
                                for i in 0..150i64 {
                                    let id = u32::try_from((i * 5 + t) % i64::from(KEYS)).unwrap();
                                    let score = i * 3 + t;
                                    if i % 11 == 0 {
                                        drop(col.delete(&id));
                                    } else {
                                        col.upsert(Row { id, score });
                                    }
                                    let mine = col.get_signal(id);
                                    let _ = scope.get(mine);
                                    scope.dispose(mine);
                                }
                            });
                        }
                    });
                    for id in 0..KEYS {
                        let at = id as usize;
                        let expected = col.get(&id).map(|row| (*row).clone());
                        assert_eq!(scope.get(rows[at]), expected);
                        assert_eq!(scope.get(unwatched[at]), expected);
                        let score = expected.map_or(-1, |r| r.score);
                        assert_eq!(seen[at].load(Ordering::SeqCst), score);
                    }
                    drop(subs);
                }
            }
        };
    }

    converges!(row_signals_converge, |scope: &SyncScope| {
        SyncReactiveCollection::new(
            scope,
            |r: &Row| r.id,
            |a: &Row, b: &Row| b.score.cmp(&a.score),
        )
    });
    converges!(pure_row_signals_converge, |scope: &SyncScope| {
        SyncPureReactiveCollection::new(scope, |r: &Row| r.id, |r: &Row| -r.score)
    });

    #[test]
    fn a_write_leaves_the_signals_of_other_rows_alone() {
        #[derive(Debug)]
        struct Counted(u32, Arc<AtomicUsize>);
        impl Clone for Counted {
            fn clone(&self) -> Self {
                self.1.fetch_add(1, Ordering::Relaxed);
                Self(self.0, Arc::clone(&self.1))
            }
        }
        impl PartialEq for Counted {
            fn eq(&self, _: &Self) -> bool {
                false
            }
        }
        let scope = SyncScope::new();
        let clones = Arc::new(AtomicUsize::new(0));
        let row = |id| Counted(id, Arc::clone(&clones));
        let pure = SyncPureReactiveCollection::new(&scope, |r: &Counted| r.0, |r: &Counted| r.0);
        let ranked =
            SyncReactiveCollection::new(&scope, |r: &Counted| r.0, |a: &Counted, b| a.0.cmp(&b.0));
        pure.upsert_many((0..100).map(row));
        ranked.upsert_many((0..100).map(row));
        let nodes = scope.live_node_count();
        let signals: Vec<_> = (0..99)
            .flat_map(|id| [pure.get_signal(id), ranked.get_signal(id)])
            .collect();
        let subs: Vec<_> = signals
            .iter()
            .map(|&sig| scope.subscribe(sig, |_| {}))
            .collect();
        clones.store(0, Ordering::Relaxed);
        pure.upsert(row(99));
        ranked.upsert(row(99));
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        pure.upsert(row(0));
        assert!(clones.swap(0, Ordering::Relaxed) > 0);
        ranked.upsert(row(0));
        assert!(clones.load(Ordering::Relaxed) > 0);
        drop(subs);
        for sig in signals {
            scope.dispose(sig);
        }
        assert_eq!(
            scope.live_node_count(),
            nodes,
            "revisions go with their signals"
        );
    }
}

/// Counts how often rows are cloned, which is what a signal does when it runs.
struct Counted {
    id: u32,
    clones: Rc<Cell<u32>>,
}

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.clones.update(|n| n + 1);
        Self {
            id: self.id,
            clones: Rc::clone(&self.clones),
        }
    }
}

impl PartialEq for Counted {
    fn eq(&self, _: &Self) -> bool {
        false
    }
}

#[test]
fn a_write_leaves_the_signals_of_other_rows_alone() {
    let scope = Scope::new();
    let clones = Rc::new(Cell::new(0));
    let row = |id| Counted {
        id,
        clones: Rc::clone(&clones),
    };
    let pure = PureReactiveCollection::new(&scope, |r: &Counted| r.id, |r: &Counted| r.id);
    let ranked =
        ReactiveCollection::new(&scope, |r: &Counted| r.id, |a: &Counted, b| a.id.cmp(&b.id));
    pure.upsert_many((0..100).map(row));
    ranked.upsert_many((0..100).map(row));
    let subs: Vec<_> = (0..99)
        .flat_map(|id| [pure.get_signal(id), ranked.get_signal(id)])
        .map(|sig| scope.subscribe(sig, |_| {}))
        .collect();

    clones.set(0);
    pure.upsert(row(99));
    ranked.upsert(row(99));
    assert_eq!(clones.get(), 0);
    pure.upsert(row(0));
    ranked.upsert(row(0));
    assert_eq!(clones.get(), 2, "one signal each");
    drop(subs);
}
