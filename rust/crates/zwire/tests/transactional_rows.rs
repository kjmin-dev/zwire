//! What reading inside a settlement costs, and edits after the scope is gone.
#![cfg(feature = "sync")]

use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::panic::catch_unwind;
use std::sync::{Arc, Mutex};

use zwire::prelude::*;

/// Counts how often rows are cloned.
struct Counted {
    id: u32,
    score: i64,
    clones: Arc<AtomicUsize>,
}

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.clones.fetch_add(1, Ordering::Relaxed);
        Self {
            clones: Arc::clone(&self.clones),
            ..*self
        }
    }
}

impl PartialEq for Counted {
    fn eq(&self, other: &Self) -> bool {
        (self.id, self.score) == (other.id, other.score)
    }
}

/// Settles `N` edits, with reads after each one, and checks how many rows that clones.
macro_rules! settlement_clones_few_rows {
    ($scope:ident, $collection:ident, $layer:ident) => {{
        const N: usize = 1000;
        const K: usize = 10;
        let scope = $scope::new();
        let clones = Arc::new(AtomicUsize::new(0));
        let row = |id: u32, score: i64| Counted {
            id,
            score,
            clones: Arc::clone(&clones),
        };
        let by_score = |a: &Counted, b: &Counted| b.score.cmp(&a.score);
        let rows = $collection::new(&scope, |row: &Counted| row.id, by_score);
        rows.edit(|e| (0..500).for_each(|id| e.upsert(row(id, 0))));
        let cost = |work: &mut dyn FnMut()| {
            clones.store(0, Ordering::Relaxed);
            work();
            clones.load(Ordering::Relaxed)
        };
        let settled = $layer::new(&scope).settle_with(|_| {
            let by_key = cost(&mut || {
                for id in (0..).take(N) {
                    rows.edit(|e| e.upsert(row(id, i64::from(id))));
                    assert_eq!(rows.get(&id).map(|row| row.score), Some(i64::from(id)));
                    assert!(rows.contains_key(&id));
                    assert_eq!(rows.len(), 500.max(id as usize + 1));
                }
            });
            assert!(by_key <= 4 * N, "{by_key} clones for {N} edits and reads");
            drop(rows.get_top_k(K));
            let repeated = cost(&mut || (0..100).for_each(|_| drop(rows.get_top_k(K))));
            assert!(
                repeated <= 100 * K,
                "{repeated} clones for 100 reads of {K} rows"
            );
            let alternating = cost(&mut || {
                for score in 0..100 {
                    rows.edit(|e| e.upsert(row(3, score)));
                    assert_eq!(rows.get_top_k(K).len(), K);
                }
            });
            assert!(
                alternating <= 100 * (K + 4),
                "{alternating} clones for 100 changes"
            );
            Ok(())
        });
        settled.unwrap();
        assert_eq!(rows.len(), N);
        assert_eq!(rows.get(&3).map(|row| row.score), Some(99));
    }};
}

/// Gives the local layer the signature of the thread-safe one.
struct LocalLayer(OptimisticLayer);

impl LocalLayer {
    fn new(scope: &Scope) -> Self {
        Self(OptimisticLayer::new(scope))
    }

    fn settle_with(
        &mut self,
        settle: impl FnOnce(()) -> Result<(), DraftError>,
    ) -> Result<(), DraftError> {
        self.0.try_settle(|| settle(()))
    }
}

#[test]
fn reading_inside_a_settlement_does_not_clone_the_other_rows() {
    settlement_clones_few_rows!(Scope, TransactionalCollection, LocalLayer);
    settlement_clones_few_rows!(SyncScope, SyncTransactionalCollection, SyncOptimisticLayer);
}

type Row = (u32, i64);

const fn id(row: &Row) -> u32 {
    row.0
}

fn by_score(a: &Row, b: &Row) -> core::cmp::Ordering {
    b.1.cmp(&a.1)
}

#[test]
fn edits_still_reach_listeners_after_the_scope_is_disposed() {
    let (scope, sync_scope) = (Scope::new(), SyncScope::new());
    let rows = TransactionalCollection::new(&scope, id, by_score);
    let sync_rows = SyncTransactionalCollection::new(&sync_scope, id, by_score);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (record, sync_record) = (Arc::clone(&seen), Arc::clone(&seen));
    let _changes = rows.subscribe_changes(move |c| record.lock().unwrap().extend_from_slice(c));
    let _sync_changes =
        sync_rows.subscribe_changes(move |c| sync_record.lock().unwrap().extend_from_slice(c));
    scope.dispose_scope();
    sync_scope.dispose_scope();
    rows.edit(|e| e.upsert((1, 1)));
    sync_rows.edit(|e| e.upsert((1, 1)));
    let change = CollectionChange::Upsert((1, 1));
    assert_eq!(*seen.lock().unwrap(), [change.clone(), change]);
}

/// A draft changes its staged rows in place. Readers must not notice, whatever they hold on to.
#[test]
fn edits_in_one_draft_build_on_each_other() {
    let scope = Scope::new();
    let rows = TransactionalCollection::new(&scope, |r: &(u32, i64)| r.0, |a, b| a.1.cmp(&b.1));
    rows.edit(|e| (0..5).for_each(|id| e.upsert((id, 0))));
    let top = rows.top_k_signal(100);
    let mut model: BTreeMap<u32, i64> = (0..5).map(|id| (id, 0)).collect();
    let mut draft = Draft::new(&scope);
    let mut held = Vec::new();
    draft
        .run(|| {
            for i in 0..60u32 {
                let (id, score) = (i * 7 % 11, i64::from(i));
                match i % 5 {
                    0..=2 => {
                        rows.edit(|e| e.upsert((id, score)));
                        model.insert(id, score);
                    }
                    3 => {
                        rows.edit(|e| {
                            assert_eq!(e.delete(&id).map(|r| r.1), model.remove(&id));
                        });
                    }
                    _ if i == 29 => {
                        rows.clear();
                        model.clear();
                    }
                    _ => {
                        // Nothing of an edit that fails is kept.
                        let failed = catch_unwind(AssertUnwindSafe(|| {
                            rows.edit(|e| {
                                e.upsert((99, 99));
                                panic!("edit");
                            });
                        }));
                        assert!(failed.is_err());
                    }
                }
                let mut expected: Vec<_> = model.iter().map(|(&id, &score)| (id, score)).collect();
                expected.sort_by_key(|&(id, score)| (score, id));
                assert_eq!(scope.get(top), expected);
                assert_eq!(rows.get(&id), model.get(&id).map(|&score| (id, score)));
                held.push((scope.get_rc(top), expected));
            }
        })
        .unwrap();
    for (seen, expected) in &held {
        assert_eq!(&**seen, expected);
    }
    assert_eq!(rows.len(), 5, "the draft is still open");
    draft.commit_verified().unwrap();
    let expected = &held.last().unwrap().1;
    assert_eq!(&scope.get(top), expected);
}
