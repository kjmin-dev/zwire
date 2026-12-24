//! Deleted keys in snapshots: what counts as a later write, and what does not. The rules shared
//! with TypeScript are in `deletedKeyCases` of the conformance suite.
#![cfg(all(feature = "sync", feature = "tx", feature = "protocol"))]

use core::mem::DropGuard;
use core::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use zwire::prelude::*;

#[test]
fn the_order_of_write_and_deletion_counts_not_when_a_settle_announces_the_write() {
    for delete_last in [true, false] {
        let scope = Scope::new();
        let atom = hydratable(&scope, "k", 1_i64);
        // Attaches the watch before the settlement, so that it hears of every write in it.
        delete_keyed(&scope, "other");
        OptimisticLayer::new(&scope).settle_with(|| {
            if !delete_last {
                delete_keyed(&scope, "k");
            }
            scope.set(atom, 2);
            if delete_last {
                delete_keyed(&scope, "k");
            }
        });
        let expected = if delete_last { "{}" } else { r#"{"k":2}"# };
        assert_eq!(dehydrate_json(&scope), expected);
    }
}

#[test]
fn a_new_atom_takes_over_a_deleted_key_but_not_a_deletion_that_has_ended() {
    let scope = Scope::new();
    let old = hydratable(&scope, "k", 1_i64);
    delete_keyed(&scope, "k");
    let new = hydratable(&scope, "k", 1_i64);
    scope.set(old, 5);
    assert_eq!(dehydrate_json(&scope), "{}", "the old atom lost the key");
    scope.set(new, 2);
    assert_eq!(dehydrate_json(&scope), r#"{"k":2}"#);
    let _newest = hydratable(&scope, "k", 3_i64);
    assert_eq!(dehydrate_json(&scope), r#"{"k":3}"#);

    let scope = SyncScope::new();
    let old = sync_hydratable(&scope, "k", 1_i64);
    // The first write of the new atom gets the version that the old one had when it was deleted.
    scope.set(old, 4);
    sync_delete_keyed(&scope, "k");
    let new = sync_hydratable(&scope, "k", 1_i64);
    scope.set(old, 5);
    assert_eq!(
        sync_dehydrate_json(&scope),
        "{}",
        "the old atom lost the key"
    );
    scope.set(new, 2);
    assert_eq!(sync_dehydrate_json(&scope), r#"{"k":2}"#);
    let _newest = sync_hydratable(&scope, "k", 3_i64);
    assert_eq!(sync_dehydrate_json(&scope), r#"{"k":3}"#);
}

#[test]
fn a_sync_scope_observes_commits_only_while_keys_are_deleted() {
    let scope = SyncScope::new();
    let atom = sync_hydratable(&scope, "k", 1_i64);
    assert!(!scope.has_commit_observers());
    sync_delete_keyed(&scope, "k");
    sync_delete_keyed(&scope, "unknown");
    assert!(scope.has_commit_observers());
    scope.set(atom, 2);
    assert!(scope.has_commit_observers());
    sync_hydrate_json(&scope, r#"{"unknown":1}"#).unwrap();
    assert!(!scope.has_commit_observers());
    assert_eq!(sync_dehydrate_json(&scope), r#"{"k":2}"#);
}

#[test]
fn a_scope_with_deleted_keys_can_be_disposed_and_dropped() {
    let scope = Scope::new();
    let _atom = hydratable(&scope, "k", 1_i64);
    delete_keyed(&scope, "k");
    scope.dispose_scope();
    assert_eq!(dehydrate_json(&scope), "{}");
    let scope = Scope::new();
    let _atom = hydratable(&scope, "k", 1_i64);
    delete_keyed(&scope, "k");
    drop(scope);
    let scope = SyncScope::new();
    let _atom = sync_hydratable(&scope, "k", 1_i64);
    sync_delete_keyed(&scope, "k");
    drop(scope);
}

#[test]
fn snapshots_never_show_a_deleted_value_while_other_threads_write() {
    let scope = SyncScope::new();
    let atom = sync_hydratable(&scope, "k", 0_i64);
    let done = AtomicBool::new(false);
    thread::scope(|threads| {
        threads.spawn(|| {
            // Also if an assertion fails, or else the readers never stop.
            let _done = DropGuard::new((), |()| done.store(true, Ordering::Release));
            for round in 1..=2_000_i64 {
                // Odd values are always deleted before the next write.
                scope.set(atom, 2 * round - 1);
                sync_delete_keyed(&scope, "k");
                scope.set(atom, 2 * round);
                let snapshot = sync_dehydrate(&scope);
                assert_eq!(snapshot.get("k"), Some(&WireValue::Int(2 * round)));
            }
        });
        for _ in 0..2 {
            threads.spawn(|| {
                let mut newest = 0;
                while !done.load(Ordering::Acquire) {
                    if let Some(value) = sync_dehydrate(&scope).get("k") {
                        let value = value.as_i64().unwrap();
                        assert!(value >= newest, "{value} came back after {newest}");
                        newest = value;
                    }
                }
            });
        }
    });
    assert_eq!(sync_dehydrate_json(&scope), r#"{"k":4000}"#);
}
