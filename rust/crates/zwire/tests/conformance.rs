//! Shared cross-language conformance tests verifying exact behavioral and wire-format parity
//! between Rust `zwire` and TypeScript `@zwire/core` via `spec/conformance.json`.

use core::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use zwire::prelude::*;
use zwire::protocol::WireError;

const SPEC_JSON: &str = include_str!("conformance.json");

mod local_transactions {
    use super::*;
    fn settle(
        layer: &mut OptimisticLayer,
        scope: &Scope,
        atom: Atom<i64>,
        server: i64,
        fail: bool,
    ) {
        let result = layer.try_settle(|| {
            scope.set(atom, server);
            if fail { Err(()) } else { Ok(()) }
        });
        assert_eq!(result.is_err(), fail);
    }
    fn connect(scope: &Scope) -> SyncBridge {
        struct Offline;
        impl SyncAdapter for Offline {
            fn push(&self, _: &[StatePatch]) {}
            fn subscribe(&self, _: Box<dyn Fn(&[StatePatch])>) -> Box<dyn FnOnce()> {
                Box::new(|| {})
            }
        }
        create_sync_bridge(scope, Offline, SyncBridgeOptions::new())
    }
    include!("support/tx_vectors.rs");
    include!("support/deleted_key_vectors.rs");
}

#[cfg(feature = "sync")]
mod concurrent_transactions {
    use super::*;
    use zwire::prelude::{
        SyncDraft as Draft, SyncOptimisticLayer as OptimisticLayer, SyncScope as Scope,
        sync_dehydrate as dehydrate, sync_delete_keyed as delete_keyed,
        sync_hydratable as hydratable, sync_hydrate as hydrate,
    };
    fn settle(
        layer: &mut OptimisticLayer,
        _scope: &Scope,
        atom: SyncAtom<i64>,
        server: i64,
        fail: bool,
    ) {
        let result = layer.settle_with(|draft| {
            draft.set(atom, server)?;
            if fail {
                Err(DraftError::Closed)
            } else {
                Ok(())
            }
        });
        assert_eq!(result.is_err(), fail);
    }
    fn connect(scope: &Scope) -> ThreadSyncBridge {
        type Receive = std::sync::Arc<dyn Fn(&[StatePatch]) + Send + Sync>;
        struct Offline;
        impl ThreadSyncAdapter for Offline {
            fn push(&self, _: &[StatePatch]) {}
            fn subscribe(&self, _: Receive) -> SyncCleanupFn {
                Box::new(|| {})
            }
        }
        create_thread_sync_bridge(scope, Offline)
    }
    include!("support/tx_vectors.rs");
    include!("support/deleted_key_vectors.rs");
}

#[test]
fn conformance_collection_top_k_vectors() {
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Item {
        id: i64,
        score: i64,
        active: bool,
    }

    fn parse_item(v: &WireValue) -> Item {
        let obj = v.as_object().unwrap();
        Item {
            id: obj.get("id").unwrap().as_i64().unwrap(),
            score: obj.get("score").unwrap().as_i64().unwrap(),
            active: obj.get("active").unwrap().as_bool().unwrap(),
        }
    }

    let root = WireValue::from_json(SPEC_JSON).expect("valid conformance.json");
    let cases = root
        .as_object()
        .unwrap()
        .get("collectionTopKCases")
        .unwrap()
        .as_array()
        .unwrap();

    for case in cases {
        let obj = case.as_object().unwrap();
        let name = obj.get("name").unwrap().as_str().unwrap();
        let k = usize::try_from(obj.get("k").unwrap().as_i64().unwrap()).unwrap();
        let min_score = obj.get("minScore").unwrap().as_i64().unwrap();

        let scope = Scope::new();
        let col = ReactiveCollection::with_filter(
            &scope,
            |r: &Item| r.id,
            |a, b| b.score.cmp(&a.score),
            move |r| r.active && r.score >= min_score,
        );
        let top_k_sig = col.top_k_signal(k);

        let initial: Vec<Item> = obj
            .get("initial")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(parse_item)
            .collect();
        col.upsert_many(initial);

        let window = obj["window"].as_object().unwrap();
        let page = col.range_signal(
            usize::try_from(window["offset"].as_i64().unwrap()).unwrap(),
            usize::try_from(window["limit"].as_i64().unwrap()).unwrap(),
        );
        let assert_page = |field: &str| {
            let expected: Vec<_> = window[field]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_i64().unwrap())
                .collect();
            assert_eq!(
                scope.get(page).iter().map(|r| r.id).collect::<Vec<_>>(),
                expected,
                "{name} {field}"
            );
        };
        assert_page("initialIds");
        let expected_init: Vec<i64> = obj
            .get("expectedInitialTopK")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect();
        let got_init: Vec<i64> = scope.get(top_k_sig).into_iter().map(|r| r.id).collect();
        assert_eq!(
            got_init, expected_init,
            "case '{name}' initial topK mismatch"
        );

        for m in obj.get("mutations").unwrap().as_array().unwrap() {
            let mo = m.as_object().unwrap();
            match mo.get("op").unwrap().as_str().unwrap() {
                "upsert" => col.upsert(parse_item(mo.get("item").unwrap())),
                "delete" => {
                    let id = mo.get("id").unwrap().as_i64().unwrap();
                    col.delete(&id);
                }
                other => panic!("unknown collection mutation '{other}'"),
            }
        }

        assert_page("finalIds");
        let expected_final: Vec<i64> = obj
            .get("expectedFinalTopK")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect();
        let got_final: Vec<i64> = scope.get(top_k_sig).into_iter().map(|r| r.id).collect();
        assert_eq!(
            got_final, expected_final,
            "case '{name}' final topK mismatch"
        );
    }
}

#[test]
fn conformance_wire_json_fixtures() {
    let root = WireValue::from_json(SPEC_JSON).expect("valid conformance.json");
    let fixtures = root
        .as_object()
        .unwrap()
        .get("wireFixtures")
        .unwrap()
        .as_object()
        .unwrap();

    let hydrated_json = fixtures.get("hydratedJson").unwrap().as_str().unwrap();
    let patches_json = fixtures.get("statePatchesJson").unwrap().as_str().unwrap();

    // Out-of-order hydrate from shared JSON fixture -> exact dehydrate JSON parity
    let scope = Scope::new();
    hydrate_json(&scope, hydrated_json).unwrap();
    let count = hydratable(&scope, "count", 0i64);
    let enabled = hydratable(&scope, "enabled", false);
    let user = hydratable(&scope, "user", String::new());
    assert_eq!(scope.get(count), 42);
    assert!(scope.get(enabled));
    assert_eq!(scope.get(user), "Ada");
    assert_eq!(dehydrate_json(&scope), hydrated_json);

    // StatePatch[] JSON fixture round-trip parity
    let patches = StatePatch::vec_from_json(patches_json).unwrap();
    assert_eq!(patches.len(), 2);
    assert_eq!(patches[0].key, "count");
    assert_eq!(patches[0].origin, PatchOrigin::Remote);
    assert_eq!(patches[0].value, WireValue::Int(99));
    assert_eq!(patches[1].key, "user");
    assert_eq!(patches[1].value, WireValue::String("Grace".into()));
    assert_eq!(StatePatch::slice_to_json(&patches), patches_json);

    // Nested escaped & unicode JSON wire round-trip parity
    let nested_json = fixtures.get("nestedEscapedJson").unwrap().as_str().unwrap();
    let nested_scope = Scope::new();
    hydrate_json(&nested_scope, nested_json).unwrap();
    let arr = hydratable(&nested_scope, "arr", WireValue::Array(Vec::new()));
    let meta = hydratable(&nested_scope, "meta", WireValue::Object(BTreeMap::new()));
    let unicode = hydratable(&nested_scope, "unicode", String::new());
    assert_eq!(
        nested_scope.get(arr),
        WireValue::Array(vec![
            WireValue::Int(0),
            WireValue::Int(-7),
            WireValue::Bool(true),
            WireValue::Bool(false),
            WireValue::Null,
            WireValue::String("line\n\"q\"".into()),
        ])
    );
    assert!(nested_scope.get(meta).as_object().is_some());
    assert_eq!(nested_scope.get(unicode), "한글/Ω");
    assert_eq!(dehydrate_json(&nested_scope), nested_json);

    // __proto__ key safety & negative StatePatch schema rejection
    let proto_json = fixtures.get("protoKeyJson").unwrap().as_str().unwrap();
    let proto_scope = Scope::new();
    hydrate_json(&proto_scope, proto_json).unwrap();
    let safe_atom = hydratable(&proto_scope, "safe", 0_i64);
    let proto_atom = hydratable(&proto_scope, "__proto__", WireValue::Null);
    assert_eq!(proto_scope.get(safe_atom), 1);
    assert!(proto_scope.get(proto_atom).as_object().is_some());
    assert_eq!(dehydrate_json(&proto_scope), proto_json);

    let invalid = root
        .as_object()
        .unwrap()
        .get("invalidStatePatches")
        .unwrap()
        .as_array()
        .unwrap();
    for bad in invalid {
        let bad_json = bad.as_str().unwrap();
        assert!(
            StatePatch::vec_from_json(bad_json).is_err(),
            "expected invalid StatePatch to be rejected: {bad_json}"
        );
    }

    // v5 WireFrame canonical round-trip & negative validation
    let v5_fixtures = root
        .as_object()
        .unwrap()
        .get("v5WireFixtures")
        .unwrap()
        .as_object()
        .unwrap();
    for (name, val) in v5_fixtures {
        let json = val.as_str().unwrap();
        let frame = WireFrame::from_json(json)
            .unwrap_or_else(|e| panic!("failed to decode v5 fixture '{name}': {e}"));
        assert_eq!(
            frame.to_json(),
            json,
            "v5 fixture canonical round-trip mismatch for '{name}'"
        );
        let msg = WireMessage::from_json(json).unwrap();
        assert!(matches!(msg, WireMessage::V5(_)));
    }
    let invalid_frames = root
        .as_object()
        .unwrap()
        .get("invalidWireFrames")
        .unwrap()
        .as_array()
        .unwrap();
    for bad in invalid_frames {
        let bad_json = bad.as_str().unwrap();
        assert!(
            WireFrame::from_json(bad_json).is_err(),
            "expected invalid v5 WireFrame to be rejected: {bad_json}"
        );
    }

    // v5 Delta & CollectionPatch canonical round-trip & negative validation
    let delta_fixtures = root
        .as_object()
        .unwrap()
        .get("v5DeltaFixtures")
        .unwrap()
        .as_object()
        .unwrap();
    let del_json = delta_fixtures["deletePatchJson"].as_str().unwrap();
    let del_patches = StatePatch::vec_from_json(del_json).unwrap();
    assert_eq!(del_patches.len(), 1);
    assert_eq!(del_patches[0].op, PatchOp::Delete);
    assert_eq!(StatePatch::slice_to_json(&del_patches), del_json);

    let fields_json = delta_fixtures["fieldsPatchJson"].as_str().unwrap();
    let fields_patches = StatePatch::vec_from_json(fields_json).unwrap();
    assert_eq!(fields_patches.len(), 1);
    assert_eq!(fields_patches[0].op, PatchOp::Fields);
    assert_eq!(StatePatch::slice_to_json(&fields_patches), fields_json);

    let col_json = delta_fixtures["collectionPatchesJson"].as_str().unwrap();
    let col_patches = CollectionPatch::vec_from_json(col_json).unwrap();
    assert_eq!(CollectionPatch::slice_to_json(&col_patches), col_json);

    let invalid_cols = root
        .as_object()
        .unwrap()
        .get("invalidCollectionPatches")
        .unwrap()
        .as_array()
        .unwrap();
    for bad in invalid_cols {
        let bad_json = bad.as_str().unwrap();
        assert!(
            CollectionPatch::vec_from_json(bad_json).is_err(),
            "expected invalid CollectionPatch to be rejected: {bad_json}"
        );
    }
}

#[test]
fn conformance_unsigned_hydration_is_lossless() {
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    let fixtures = root.as_object().unwrap()["wireFixtures"]
        .as_object()
        .unwrap();
    let json = fixtures["unsignedJson"].as_str().unwrap();
    let scope = Scope::new();
    let upper = hydratable(&scope, "upper", 0u64);
    hydrate_json(&scope, json).unwrap();
    assert_eq!(scope.get(upper), 1 << 63);
    for (key, expected) in [
        ("safe", (1 << 53) - 1),
        ("firstString", 1 << 53),
        ("max", u64::MAX),
    ] {
        let atom = hydratable(&scope, key, 0u64);
        assert_eq!(scope.get(atom), expected);
    }
    assert_eq!(dehydrate_json(&scope), json);
}

#[test]
fn conformance_signed_hydration_is_lossless() {
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    let fixtures = root.as_object().unwrap()["wireFixtures"]
        .as_object()
        .unwrap();
    let json = fixtures["signedJson"].as_str().unwrap();
    let scope = Scope::new();
    hydrate_json(&scope, json).unwrap();
    for (key, expected) in [
        ("aboveSafe", 1i64 << 53),
        ("belowSafe", -(1i64 << 53)),
        ("max", i64::MAX),
        ("maxSafe", (1i64 << 53) - 1),
        ("min", i64::MIN),
        ("minSafe", -((1i64 << 53) - 1)),
    ] {
        let atom = hydratable(&scope, key, 0i64);
        assert_eq!(scope.get(atom), expected);
    }
    assert_eq!(dehydrate_json(&scope), json);
}

#[test]
fn conformance_remote_replay_and_local_echo() {
    type Remote = Rc<dyn Fn(&[StatePatch])>;
    #[derive(Clone, Default)]
    struct Peer {
        incoming: Rc<RefCell<Option<Remote>>>,
        pushed: Rc<RefCell<Vec<String>>>,
    }
    impl SyncAdapter for Peer {
        fn push(&self, patches: &[StatePatch]) {
            self.pushed.borrow_mut().push(patches[0].tx_id.clone());
        }
        fn subscribe(&self, listener: Box<dyn Fn(&[StatePatch])>) -> Box<dyn FnOnce()> {
            self.incoming.replace(Some(Rc::from(listener)));
            let incoming = Rc::clone(&self.incoming);
            Box::new(move || {
                incoming.take();
            })
        }
    }
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    let replay = root.as_object().unwrap()["bridgeReplay"]
        .as_object()
        .unwrap();
    let scope = Scope::new();
    let atoms: BTreeMap<_, _> = replay["initial"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| (key.as_str(), hydratable(&scope, key.clone(), value.clone())))
        .collect();
    let peer = Peer::default();
    let seq = Cell::new(0usize);
    let _bridge = create_sync_bridge(
        &scope,
        peer.clone(),
        SyncBridgeOptions::new().create_tx_id(move || {
            seq.set(seq.get() + 1);
            format!("client:{}", seq.get())
        }),
    );
    for step in replay["steps"].as_array().unwrap() {
        let step = step.as_object().unwrap();
        if let Some(write) = step.get("write") {
            let write = write.as_object().unwrap();
            scope.set(
                atoms[write["key"].as_str().unwrap()],
                write["value"].clone(),
            );
        } else if let Some(batch) = step.get("deliver") {
            let deliver = peer.incoming.borrow().as_ref().cloned().unwrap();
            deliver(&StatePatch::vec_from_json(&batch.to_json()).unwrap());
        } else {
            assert_eq!(dehydrate(&scope), *step["expect"].as_object().unwrap());
        }
    }
    let expected: Vec<_> = replay["expectedPushIds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(*peer.pushed.borrow(), expected);
}

#[test]
fn conformance_collection_transaction() {
    fn row(v: &WireValue) -> (i64, i64) {
        let parts = v.as_array().unwrap();
        (parts[0].as_i64().unwrap(), parts[1].as_i64().unwrap())
    }
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    let case = root.as_object().unwrap()["collectionTransaction"]
        .as_object()
        .unwrap();
    let scope = Scope::new();
    let rows = TransactionalCollection::new(&scope, |r: &(i64, i64)| r.0, |a, b| b.1.cmp(&a.1));
    rows.edit(|edit| {
        for v in case["initial"].as_array().unwrap() {
            edit.upsert(row(v));
        }
    });
    let assert_ids = |field: &str| {
        let expected: Vec<_> = case[field]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect();
        let actual: Vec<_> = rows
            .get_range(0, 10)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(actual, expected, "{field}");
    };
    let optimistic_delete = case["optimisticDelete"].as_i64().unwrap();
    let optimistic_insert = row(&case["optimisticInsert"]);
    let draft_delete = case["draftDelete"].as_i64().unwrap();
    let mut layer = OptimisticLayer::new(&scope);
    rows.optimistic(&mut layer, move |edit| {
        edit.delete(&optimistic_delete);
        edit.upsert(optimistic_insert);
    });
    assert_ids("speculativeIds");
    let mut pending = Draft::new(&scope);
    pending
        .run(|| {
            rows.edit(|edit| {
                edit.delete(&draft_delete);
            });
        })
        .unwrap();
    rows.edit(|edit| edit.upsert(row(&case["authoritativeUpsert"])));
    assert!(matches!(
        pending.commit_verified(),
        Err(DraftError::StmConflict { .. })
    ));
    assert_ids("speculativeIds");
    layer.revert();
    assert_ids("revertedIds");
    let mut clean = Draft::new(&scope);
    clean
        .run(|| {
            rows.edit(|edit| {
                edit.delete(&draft_delete);
            });
        })
        .unwrap();
    clean.commit_verified().unwrap();
    assert_ids("committedIds");
}

#[test]
fn conformance_collection_settle_batch_vectors() {
    fn rows(v: &WireValue) -> Vec<(i64, i64)> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let row = row.as_array().unwrap();
                (row[0].as_i64().unwrap(), row[1].as_i64().unwrap())
            })
            .collect()
    }
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    for case in root.as_object().unwrap()["collectionSettleBatchCases"]
        .as_array()
        .unwrap()
    {
        let case = case.as_object().unwrap();
        let name = case["name"].as_str().unwrap();
        let scope = Scope::new();
        let table =
            TransactionalCollection::new(&scope, |r: &(i64, i64)| r.0, |a, b| b.1.cmp(&a.1));
        table.edit(|edit| {
            for row in rows(&case["initial"]) {
                edit.upsert(row);
            }
        });
        scope.batch(|| {
            for step in case["settles"].as_array().unwrap() {
                let step = step.as_object().unwrap();
                let fail = step["fail"].as_bool().unwrap();
                let result = OptimisticLayer::new(&scope).try_settle(|| {
                    table.edit(|edit| {
                        for row in rows(&step["upsert"]) {
                            edit.upsert(row);
                        }
                        for id in step["delete"].as_array().unwrap() {
                            edit.delete(&id.as_i64().unwrap());
                        }
                    });
                    if fail { Err(()) } else { Ok(()) }
                });
                assert_eq!(result.is_err(), fail, "case '{name}'");
            }
        });
        assert_eq!(
            table.get_range(0, 10),
            rows(&case["expected"]),
            "case '{name}'"
        );
    }
}

#[test]
fn conformance_error_recovery_diamond() {
    let root_json = WireValue::from_json(SPEC_JSON).expect("valid conformance.json");
    let dia = root_json.as_object().unwrap()["errorRecoveryDiamond"]
        .as_object()
        .unwrap();
    let depth = usize::try_from(dia["depth"].as_i64().unwrap()).unwrap();
    let initial = dia["initial"].as_i64().unwrap();
    let fail_value = dia["failValue"].as_i64().unwrap();
    let recover_value = dia["recoverValue"].as_i64().unwrap();
    let modulo = dia["modulo"].as_i64().unwrap();
    let exp_init = dia["expectedInitialValue"].as_i64().unwrap();
    let exp_rec = dia["expectedRecoveredValue"].as_i64().unwrap();
    let exp_evals = usize::try_from(dia["expectedRecoveredNodeEvals"].as_i64().unwrap()).unwrap();
    let exp_notif = usize::try_from(dia["expectedNotifications"].as_i64().unwrap()).unwrap();

    // Local Scope
    {
        let scope = Scope::new();
        let atom = scope.atom(initial);
        let evals = Rc::new(Cell::new(0usize));
        let evals_c = Rc::clone(&evals);
        let err_node = scope.computed(move |cx| {
            evals_c.set(evals_c.get() + 1);
            let v = cx.get(atom);
            assert_ne!(v, fail_value, "conformance-diamond-boom");
            v
        });
        let mut prev = err_node;
        for _ in 0..depth {
            let p = prev;
            let e_l = Rc::clone(&evals);
            let left = scope.computed(move |cx| {
                e_l.set(e_l.get() + 1);
                (cx.get(p) + 1) % modulo
            });
            let e_r = Rc::clone(&evals);
            let right = scope.computed(move |cx| {
                e_r.set(e_r.get() + 1);
                (cx.get(p) + 2) % modulo
            });
            let e_j = Rc::clone(&evals);
            prev = scope.computed(move |cx| {
                e_j.set(e_j.get() + 1);
                (cx.get(left) + cx.get(right)) % modulo
            });
        }
        assert_eq!(scope.get(prev), exp_init);
        let notif = Rc::new(Cell::new(0usize));
        let notif_c = Rc::clone(&notif);
        let last = Rc::new(Cell::new(0i64));
        let last_c = Rc::clone(&last);
        let _sub = scope.subscribe(prev, move |&v| {
            notif_c.set(notif_c.get() + 1);
            last_c.set(v);
        });
        assert!(
            std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                scope.set(atom, fail_value);
            }))
            .is_err()
        );
        evals.set(0);
        notif.set(0);
        scope.set(atom, recover_value);
        assert_eq!(evals.get(), exp_evals);
        assert_eq!(scope.get(prev), exp_rec);
        assert_eq!(last.get(), exp_rec);
        assert_eq!(notif.get(), exp_notif);
    }

    // Thread-safe SyncScope
    #[cfg(feature = "sync")]
    {
        use core::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
        use std::sync::Arc;

        let scope = SyncScope::new();
        let atom = scope.atom(initial);
        let evals = Arc::new(AtomicUsize::new(0));
        let evals_c = Arc::clone(&evals);
        let err_node = scope.computed(move |cx| {
            evals_c.fetch_add(1, Ordering::SeqCst);
            let v = cx.get(atom);
            assert_ne!(v, fail_value, "conformance-sync-diamond-boom");
            v
        });
        let mut prev = err_node;
        for _ in 0..depth {
            let p = prev;
            let e_l = Arc::clone(&evals);
            let left = scope.computed(move |cx| {
                e_l.fetch_add(1, Ordering::SeqCst);
                (cx.get(p) + 1) % modulo
            });
            let e_r = Arc::clone(&evals);
            let right = scope.computed(move |cx| {
                e_r.fetch_add(1, Ordering::SeqCst);
                (cx.get(p) + 2) % modulo
            });
            let e_j = Arc::clone(&evals);
            prev = scope.computed(move |cx| {
                e_j.fetch_add(1, Ordering::SeqCst);
                (cx.get(left) + cx.get(right)) % modulo
            });
        }
        assert_eq!(scope.get(prev), exp_init);
        let notif = Arc::new(AtomicUsize::new(0));
        let notif_c = Arc::clone(&notif);
        let last = Arc::new(AtomicI64::new(0));
        let last_c = Arc::clone(&last);
        let _sub = scope.subscribe(prev, move |v| {
            notif_c.fetch_add(1, Ordering::SeqCst);
            last_c.store(*v, Ordering::SeqCst);
        });
        assert!(
            std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                scope.set(atom, fail_value);
            }))
            .is_err()
        );
        evals.store(0, Ordering::SeqCst);
        notif.store(0, Ordering::SeqCst);
        scope.set(atom, recover_value);
        assert_eq!(evals.load(Ordering::SeqCst), exp_evals);
        assert_eq!(scope.get(prev), exp_rec);
        assert_eq!(last.load(Ordering::SeqCst), exp_rec);
        assert_eq!(notif.load(Ordering::SeqCst), exp_notif);
    }
}

#[derive(Clone)]
enum RowChange {
    Upsert(WireValue),
    Delete(i64),
    Clear,
}

fn row_changes(changes: &WireValue) -> Vec<RowChange> {
    let changes = changes.as_array().unwrap().iter();
    changes
        .map(|change| {
            let change = change.as_object().unwrap();
            match change["op"].as_str().unwrap() {
                "upsert" => RowChange::Upsert(change["item"].clone()),
                "delete" => RowChange::Delete(change["id"].as_i64().unwrap()),
                _ => RowChange::Clear,
            }
        })
        .collect()
}

fn row_patches(changes: &[RowChange]) -> Vec<CollectionPatch> {
    let changes = changes.iter().cloned();
    changes
        .map(|change| match change {
            RowChange::Upsert(row) => CollectionPatch::upsert("rows", row, PatchOrigin::Local, ""),
            RowChange::Delete(id) => {
                CollectionPatch::delete("rows", WireValue::Int(id), PatchOrigin::Local, "")
            }
            RowChange::Clear => CollectionPatch::clear("rows", PatchOrigin::Local, ""),
        })
        .collect()
}

fn edit_rows(rows: &mut zwire::RowEdit<'_, WireValue, i64>, changes: &[RowChange]) {
    for change in changes {
        match change {
            RowChange::Upsert(row) => rows.upsert(row.clone()),
            RowChange::Delete(id) => drop(rows.delete(id)),
            RowChange::Clear => rows.clear(),
        }
    }
}

fn case_row_id(row: &WireValue) -> i64 {
    row.as_object().unwrap()["id"].as_i64().unwrap()
}

fn by_row_id(a: &WireValue, b: &WireValue) -> core::cmp::Ordering {
    case_row_id(a).cmp(&case_row_id(b))
}

fn initial_rows(case: &BTreeMap<String, WireValue>) -> Vec<RowChange> {
    let rows = case.get("rows").and_then(WireValue::as_array);
    let rows = rows.into_iter().flatten().cloned();
    rows.map(RowChange::Upsert).collect()
}

/// One session under test, driven by `wireSessionCases`.
trait SessionPeer {
    fn handshake(&self);
    fn resume(&self);
    fn write(&self, key: &str, value: WireValue);
    fn batch(&self, f: &dyn Fn());
    /// Commits changes of rows in one batch.
    fn write_rows(&self, changes: &[RowChange]);
    /// Starts a layer adding to integers and changing rows, and sends `patches` and `rows` as its
    /// transaction.
    fn optimistic(
        &self,
        add: &BTreeMap<String, WireValue>,
        patches: Vec<(String, WireValue)>,
        rows: Vec<RowChange>,
    );
    fn deliver(&self, frame: &WireFrame);
    fn state(&self) -> BTreeMap<String, WireValue>;
    fn committed(&self) -> BTreeMap<String, WireValue>;
    fn rows(&self) -> Vec<WireValue>;
    fn committed_rows(&self) -> Vec<WireValue>;
    fn seq(&self) -> u64;
    fn status(&self) -> WireSessionState;
    fn take_sent(&self) -> Vec<WireValue>;
}

fn run_session_cases<P: SessionPeer>(new_peer: impl Fn(&BTreeMap<String, WireValue>) -> P) {
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    for case in root.as_object().unwrap()["wireSessionCases"]
        .as_array()
        .unwrap()
    {
        let case = case.as_object().unwrap();
        let name = case["name"].as_str().unwrap();
        let peer = new_peer(case);
        for (i, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let step = step.as_object().unwrap();
            if step.contains_key("handshake") {
                peer.handshake();
            }
            if step.contains_key("resume") {
                peer.resume();
            }
            if let Some(write) = step.get("write") {
                let write = write.as_object().unwrap();
                peer.write(write["key"].as_str().unwrap(), write["value"].clone());
            }
            if let Some(tx) = step.get("optimistic") {
                let tx = tx.as_object().unwrap();
                let patches = tx["patches"].as_array().unwrap().iter().map(|p| {
                    let p = p.as_object().unwrap();
                    (p["key"].as_str().unwrap().to_owned(), p["value"].clone())
                });
                let rows = tx.get("rows").map_or_else(Vec::new, row_changes);
                peer.optimistic(tx["add"].as_object().unwrap(), patches.collect(), rows);
            }
            if let Some(changes) = step.get("writeRows") {
                peer.write_rows(&row_changes(changes));
            }
            if let Some(frame) = step.get("deliver") {
                peer.deliver(&WireFrame::from_json(&frame.to_json()).unwrap());
            }
            if let Some(write) = step.get("unsent") {
                let write = write.as_object().unwrap();
                peer.batch(&|| {
                    peer.write(write["key"].as_str().unwrap(), write["value"].clone());
                    peer.deliver(&WireFrame::from_json(&write["deliver"].to_json()).unwrap());
                });
            }
            let Some(expected) = step.get("expect") else {
                continue;
            };
            let expected = expected.as_object().unwrap();
            if let Some(state) = expected.get("state") {
                assert_eq!(
                    &peer.state(),
                    state.as_object().unwrap(),
                    "{name}, step {i}"
                );
            }
            if let Some(committed) = expected.get("committed") {
                let committed = committed.as_object().unwrap();
                assert_eq!(&peer.committed(), committed, "{name}, step {i}");
            }
            if let Some(rows) = expected.get("rows") {
                assert_eq!(peer.rows(), rows.as_array().unwrap(), "{name}, step {i}");
            }
            if let Some(rows) = expected.get("committedRows") {
                let committed = peer.committed_rows();
                assert_eq!(committed, rows.as_array().unwrap(), "{name}, step {i}");
            }
            if let Some(seq) = expected.get("seq") {
                assert_eq!(peer.seq(), u64::from_wire(seq).unwrap(), "{name}, step {i}");
            }
            if let Some(status) = expected.get("status") {
                let status = match status.as_str().unwrap() {
                    "ready" => WireSessionState::Ready,
                    "resuming" => WireSessionState::Resuming,
                    other => panic!("unknown status {other}"),
                };
                assert_eq!(peer.status(), status, "{name}, step {i}");
            }
            if let Some(sent) = expected.get("sent") {
                assert_eq!(
                    peer.take_sent(),
                    sent.as_array().unwrap(),
                    "{name}, step {i}"
                );
            }
        }
    }
}

/// What the peer of a session case supports.
fn capabilities(case: &BTreeMap<String, WireValue>) -> Vec<WireCapability> {
    let Some(names) = case.get("capabilities") else {
        return vec![WireCapability::Ack, WireCapability::Resume];
    };
    let names = names.as_array().unwrap().iter();
    names
        .map(|name| WireCapability::parse(name.as_str().unwrap()).unwrap())
        .collect()
}

/// A row that only takes integers.
#[derive(Clone, Debug, PartialEq)]
struct IntRow {
    id: i64,
    v: i64,
}

impl WireCodec for IntRow {
    fn to_wire(&self) -> WireValue {
        let fields = [("id", self.id), ("v", self.v)];
        let fields = fields.map(|(name, value)| (name.to_owned(), WireValue::Int(value)));
        WireValue::Object(fields.into())
    }
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let row = value.as_object();
        let field = |name| {
            let value = row.and_then(|row| row.get(name));
            i64::from_wire(value.ok_or(WireError::MissingField(name))?)
        };
        Ok(Self {
            id: field("id")?,
            v: field("v")?,
        })
    }
}

/// Initial values of the keys that take integers, or of the others.
fn initial(case: &BTreeMap<String, WireValue>, integers: bool) -> BTreeMap<String, WireValue> {
    let typed = case.get("integers").and_then(WireValue::as_array);
    let typed: Vec<_> = typed.into_iter().flatten().collect();
    let mut state = case["initial"].as_object().unwrap().clone();
    state.retain(|key, _| typed.iter().any(|t| t.as_str() == Some(key)) == integers);
    state
}

/// One authority under test, driven by `wireAuthorityCases`.
trait AuthorityUnderTest {
    fn write(&self, key: &str, value: WireValue);
    fn connect(&mut self, peer: &str, keys: Option<Vec<String>>);
    fn disconnect(&mut self, peer: &str);
    fn deliver(&self, peer: &str, frame: &WireFrame);
    fn accept(&self, tx_id: &str);
    fn state(&self) -> BTreeMap<String, WireValue>;
    fn rows(&self) -> Vec<IntRow>;
    fn checkpoint(&self) -> WireCheckpoint;
    fn seq(&self) -> u64;
    fn take_sent(&self) -> BTreeMap<String, Vec<WireValue>>;
}

fn run_authority_cases<A: AuthorityUnderTest>(new: impl Fn(&BTreeMap<String, WireValue>) -> A) {
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    for case in root.as_object().unwrap()["wireAuthorityCases"]
        .as_array()
        .unwrap()
    {
        let case = case.as_object().unwrap();
        let name = case["name"].as_str().unwrap();
        let mut authority = new(case);
        for (i, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let at = format!("{name}, step {i}");
            let step = step.as_object().unwrap();
            let part = |name| step.get(name).map(|part| part.as_object().unwrap());
            if let Some(write) = part("write") {
                authority.write(write["key"].as_str().unwrap(), write["value"].clone());
            }
            if let Some(connect) = part("connect") {
                let keys = connect.get("keys").map(|keys| {
                    let keys = keys.as_array().unwrap().iter();
                    keys.map(|key| key.as_str().unwrap().to_owned()).collect()
                });
                authority.connect(connect["peer"].as_str().unwrap(), keys);
            }
            if let Some(peer) = step.get("disconnect") {
                authority.disconnect(peer.as_str().unwrap());
            }
            if let Some(deliver) = part("deliver") {
                let frame = WireFrame::from_json(&deliver["frame"].to_json()).unwrap();
                authority.deliver(deliver["peer"].as_str().unwrap(), &frame);
            }
            if let Some(tx_id) = step.get("accept") {
                authority.accept(tx_id.as_str().unwrap());
            }
            if let Some(expected) = step.get("checkpoint") {
                assert_eq!(&authority.checkpoint().to_wire(), expected, "{at}");
            }
            let Some(expected) = part("expect") else {
                continue;
            };
            if let Some(rows) = expected.get("rows") {
                assert_eq!(authority.rows().to_wire(), *rows, "{at}");
            }
            if let Some(seq) = expected.get("seq") {
                assert_eq!(authority.seq(), u64::from_wire(seq).unwrap(), "{at}");
            }
            if let Some(state) = expected.get("state") {
                assert_eq!(&authority.state(), state.as_object().unwrap(), "{at}");
            }
            if let Some(expected) = expected.get("sent") {
                let mut sent = authority.take_sent();
                for (peer, frames) in expected.as_object().unwrap() {
                    let sent = sent.remove(peer).unwrap_or_default();
                    assert_eq!(sent, frames.as_array().unwrap(), "{at}, {peer}");
                }
            }
        }
    }
}

const fn add_int(value: &WireValue, add: i64) -> WireValue {
    WireValue::Int(value.as_i64().unwrap() + add)
}

mod local_session {
    use super::*;
    use std::sync::{Arc, Mutex};

    type OnFrame = Rc<dyn Fn(&WireFrame)>;

    #[derive(Clone, Default)]
    struct Link {
        sent: Rc<RefCell<Vec<WireValue>>>,
        on_frame: Rc<RefCell<Option<OnFrame>>>,
    }
    impl WireFrameAdapter for Link {
        fn send(&self, frame: &WireFrame) {
            let json = WireValue::from_json(&frame.to_json()).unwrap();
            self.sent.borrow_mut().push(json);
        }
        fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> zwire::core::CleanupFn {
            *self.on_frame.borrow_mut() = Some(Rc::from(on_frame));
            Box::new(|| {})
        }
    }

    struct Peer {
        scope: Scope,
        atoms: BTreeMap<String, Atom<WireValue>>,
        rows: TransactionalCollection<WireValue, i64>,
        link: Link,
        session: WireSession,
    }

    fn new_peer(case: &BTreeMap<String, WireValue>) -> Peer {
        let scope = Scope::new();
        let atoms = case["initial"].as_object().unwrap().iter();
        let atoms = atoms
            .map(|(key, value)| (key.clone(), hydratable(&scope, key.clone(), value.clone())))
            .collect();
        let is_client = case["role"].as_str() == Some("client");
        let id = if is_client { "cli" } else { "srv" };
        let tx_seq = Cell::new(0);
        let mut options = WireSessionOptions::new()
            .role(if is_client {
                WireSessionRole::Client
            } else {
                WireSessionRole::Server
            })
            .peer_id(id)
            .capabilities(capabilities(case))
            .auto_handshake(false)
            .create_tx_id(move || {
                tx_seq.set(tx_seq.get() + 1);
                format!("{id}:{}", tx_seq.get())
            });
        if let Some(session_id) = case.get("sessionId") {
            options = options.session_id(session_id.as_str().unwrap());
        }
        if let Some(size) = case.get("replayLog") {
            let size = usize::try_from(size.as_i64().unwrap()).unwrap();
            options = options.replay_log(ReplayLog::new(size));
        }
        if let Some(field_deltas) = case.get("fieldDeltas") {
            options = options.field_deltas(field_deltas.as_bool().unwrap());
        }
        let rows = TransactionalCollection::new(&scope, case_row_id, by_row_id);
        rows.edit(|edit| edit_rows(edit, &initial_rows(case)));
        if case.contains_key("rows") {
            options = options.bind_collection("rows", rows.clone());
        }
        let link = Link::default();
        Peer {
            session: create_wire_session(&scope, link.clone(), options),
            scope,
            atoms,
            rows,
            link,
        }
    }

    impl SessionPeer for Peer {
        fn handshake(&self) {
            self.session.handshake(None);
        }
        fn resume(&self) {
            self.session.resume(None);
        }
        fn write(&self, key: &str, value: WireValue) {
            self.scope.set(self.atoms[key], value);
        }
        fn batch(&self, f: &dyn Fn()) {
            self.scope.batch(f);
        }
        fn write_rows(&self, changes: &[RowChange]) {
            self.rows.edit(|edit| edit_rows(edit, changes));
        }
        fn optimistic(
            &self,
            add: &BTreeMap<String, WireValue>,
            patches: Vec<(String, WireValue)>,
            rows: Vec<RowChange>,
        ) {
            let mut layer = OptimisticLayer::new(&self.scope);
            for (key, add) in add {
                let add = add.as_i64().unwrap();
                layer.update(self.atoms[key], move |v| add_int(v, add));
            }
            let row_patches = row_patches(&rows);
            if !rows.is_empty() {
                self.rows
                    .optimistic(&mut layer, move |edit| edit_rows(edit, &rows));
            }
            let settled = Rc::new(RefCell::new(layer));
            let reverted = Rc::clone(&settled);
            self.session.send_optimistic_with_collections(
                patches,
                row_patches,
                SettlementCallbacks::new(
                    move |apply| settled.borrow_mut().settle_with(apply),
                    move || reverted.borrow_mut().revert(),
                ),
            );
        }
        fn deliver(&self, frame: &WireFrame) {
            let on_frame = self.link.on_frame.borrow().clone().unwrap();
            on_frame(frame);
        }
        fn state(&self) -> BTreeMap<String, WireValue> {
            let atoms = self.atoms.iter();
            atoms
                .map(|(key, &atom)| (key.clone(), self.scope.get(atom)))
                .collect()
        }
        fn committed(&self) -> BTreeMap<String, WireValue> {
            dehydrate(&self.scope)
        }
        fn rows(&self) -> Vec<WireValue> {
            self.rows.get_range(0, usize::MAX)
        }
        fn committed_rows(&self) -> Vec<WireValue> {
            CollectionBridgeTarget::snapshot_wire(&self.rows)
        }
        fn seq(&self) -> u64 {
            self.session.last_applied_seq()
        }
        fn status(&self) -> WireSessionState {
            self.session.state()
        }
        fn take_sent(&self) -> Vec<WireValue> {
            self.link.sent.take()
        }
    }

    #[test]
    fn conformance_wire_session_cases() {
        run_session_cases(new_peer);
    }

    #[derive(Clone)]
    struct Line {
        peer: String,
        sent: Arc<Mutex<BTreeMap<String, Vec<WireValue>>>>,
        on_frame: Rc<RefCell<Option<OnFrame>>>,
    }
    impl WireFrameAdapter for Line {
        fn send(&self, frame: &WireFrame) {
            let json = WireValue::from_json(&frame.to_json()).unwrap();
            let mut sent = self.sent.lock().unwrap();
            sent.entry(self.peer.clone()).or_default().push(json);
        }
        fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> zwire::core::CleanupFn {
            *self.on_frame.borrow_mut() = Some(Rc::from(on_frame));
            Box::new(|| {})
        }
    }

    struct Server {
        scope: Scope,
        atoms: BTreeMap<String, Atom<WireValue>>,
        rows: TransactionalCollection<IntRow, i64>,
        authority: WireAuthority,
        peers: BTreeMap<String, (WirePeer, Line)>,
        sent: Arc<Mutex<BTreeMap<String, Vec<WireValue>>>>,
        held: Rc<RefCell<Vec<WireTransaction>>>,
    }

    fn new_server(case: &BTreeMap<String, WireValue>) -> Server {
        let scope = Scope::new();
        let atoms: BTreeMap<String, _> = initial(case, false)
            .into_iter()
            .map(|(key, value)| (key.clone(), hydratable(&scope, key, value)))
            .collect();
        for (key, value) in initial(case, true) {
            let _ = hydratable(&scope, key, value.as_i64().unwrap());
        }
        let rows =
            TransactionalCollection::new(&scope, |row: &IntRow| row.id, |a, b| a.id.cmp(&b.id));
        for row in case
            .get("rows")
            .and_then(WireValue::as_array)
            .into_iter()
            .flatten()
        {
            rows.edit(|rows| rows.upsert(IntRow::from_wire(row).unwrap()));
        }
        let part = |name| case.get(name).and_then(WireValue::as_object).cloned();
        let reject = part("reject").unwrap_or_default();
        let commit = part("commit").unwrap_or_default();
        let hold = case.get("hold").and_then(WireValue::as_array);
        let hold = hold.map_or_default(<[_]>::to_vec);
        let held = Rc::<RefCell<Vec<WireTransaction>>>::default();
        let keep = Rc::clone(&held);
        let (writer, targets) = (scope.clone(), atoms.clone());
        let tx_seq = Cell::new(0);
        let mut options = WireAuthorityOptions::new()
            .log_id(case.get("logId").map_or("1", |id| id.as_str().unwrap()))
            .peer_id("srv")
            .capabilities(vec![
                WireCapability::Ack,
                WireCapability::Resume,
                WireCapability::Retry,
            ])
            .create_tx_id(move || {
                tx_seq.set(tx_seq.get() + 1);
                format!("srv:{}", tx_seq.get())
            })
            .on_transaction(move |tx| {
                let is_held = |id: &WireValue| id.as_str() == Some(tx.tx_id());
                if hold.iter().any(is_held) {
                    keep.borrow_mut().push(tx);
                } else if let Some(code) = reject.get(tx.tx_id()) {
                    let code = WireErrorCode::parse(code.as_str().unwrap()).unwrap();
                    tx.reject(code, None, None);
                } else if let Some(values) = commit.get(tx.tx_id()) {
                    let values = values.as_object().unwrap().clone();
                    let (scope, atoms) = (writer.clone(), targets.clone());
                    tx.accept_with(move || {
                        for (key, value) in values {
                            scope.set(atoms[&key], value);
                        }
                    });
                } else {
                    tx.accept();
                }
            });
        if case.contains_key("rows") {
            options = options.bind_collection("rows", rows.clone());
        }
        if let Some(from) = case.get("restore") {
            options = options.restore(WireCheckpoint::from_wire(from).unwrap());
        }
        if let Some(size) = case.get("replaySize") {
            options = options.replay_size(usize::try_from(size.as_i64().unwrap()).unwrap());
        }
        if let Some(max) = case.get("maxUndecided") {
            options = options.max_undecided(usize::try_from(max.as_i64().unwrap()).unwrap());
        }
        Server {
            authority: create_wire_authority(&scope, options),
            scope,
            atoms,
            rows,
            peers: BTreeMap::new(),
            sent: Arc::default(),
            held,
        }
    }

    impl AuthorityUnderTest for Server {
        fn write(&self, key: &str, value: WireValue) {
            self.scope.set(self.atoms[key], value);
        }
        fn connect(&mut self, peer: &str, keys: Option<Vec<String>>) {
            let line = Line {
                peer: peer.to_owned(),
                sent: Arc::clone(&self.sent),
                on_frame: Rc::default(),
            };
            let handle = match keys {
                None => self.authority.connect(line.clone()),
                Some(keys) => {
                    let sees = move |key: &str| keys.iter().any(|k| k == key);
                    self.authority.connect_filtered(line.clone(), Rc::new(sees))
                }
            };
            self.peers.insert(peer.to_owned(), (handle, line));
        }
        fn disconnect(&mut self, peer: &str) {
            self.peers.remove(peer);
        }
        fn deliver(&self, peer: &str, frame: &WireFrame) {
            let on_frame = self.peers[peer].1.on_frame.borrow().clone().unwrap();
            on_frame(frame);
        }
        fn accept(&self, tx_id: &str) {
            let mut held = self.held.borrow_mut();
            let at = held.iter().position(|tx| tx.tx_id() == tx_id).unwrap();
            let tx = held.remove(at);
            drop(held);
            tx.accept();
        }
        fn state(&self) -> BTreeMap<String, WireValue> {
            dehydrate(&self.scope)
        }
        fn rows(&self) -> Vec<IntRow> {
            self.rows.get_range(0, usize::MAX)
        }
        fn checkpoint(&self) -> WireCheckpoint {
            self.authority.checkpoint()
        }
        fn seq(&self) -> u64 {
            self.authority.head_seq()
        }
        fn take_sent(&self) -> BTreeMap<String, Vec<WireValue>> {
            core::mem::take(&mut *self.sent.lock().unwrap())
        }
    }

    #[test]
    fn follows_the_shared_authority_cases() {
        run_authority_cases(new_server);
    }
}

#[cfg(feature = "sync")]
mod concurrent_session {
    use super::*;
    use core::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    type OnFrame = Arc<dyn Fn(&WireFrame) + Send + Sync>;

    #[derive(Clone, Default)]
    struct Link {
        sent: Arc<Mutex<Vec<WireValue>>>,
        on_frame: Arc<Mutex<Option<OnFrame>>>,
    }
    impl SyncWireFrameAdapter for Link {
        fn send(&self, frame: &WireFrame) {
            let json = WireValue::from_json(&frame.to_json()).unwrap();
            self.sent.lock().unwrap().push(json);
        }
        fn subscribe(&self, on_frame: OnFrame) -> SyncCleanupFn {
            *self.on_frame.lock().unwrap() = Some(on_frame);
            Box::new(|| {})
        }
    }

    struct Peer {
        scope: SyncScope,
        atoms: BTreeMap<String, SyncAtom<WireValue>>,
        rows: SyncTransactionalCollection<WireValue, i64>,
        link: Link,
        session: SyncWireSession,
    }

    fn new_peer(case: &BTreeMap<String, WireValue>) -> Peer {
        let scope = SyncScope::new();
        let atoms = case["initial"].as_object().unwrap().iter();
        let atoms = atoms
            .map(|(key, value)| {
                let atom = sync_hydratable(&scope, key.clone(), value.clone());
                (key.clone(), atom)
            })
            .collect();
        let is_client = case["role"].as_str() == Some("client");
        let id = if is_client { "cli" } else { "srv" };
        let tx_seq = AtomicU64::new(0);
        let mut options = SyncWireSessionOptions::new()
            .role(if is_client {
                WireSessionRole::Client
            } else {
                WireSessionRole::Server
            })
            .peer_id(id)
            .capabilities(capabilities(case))
            .auto_handshake(false)
            .create_tx_id(move || format!("{id}:{}", tx_seq.fetch_add(1, Ordering::Relaxed) + 1));
        if let Some(session_id) = case.get("sessionId") {
            options = options.session_id(session_id.as_str().unwrap());
        }
        if let Some(size) = case.get("replayLog") {
            let size = usize::try_from(size.as_i64().unwrap()).unwrap();
            options = options.replay_log(ReplayLog::new(size));
        }
        if let Some(field_deltas) = case.get("fieldDeltas") {
            options = options.field_deltas(field_deltas.as_bool().unwrap());
        }
        let rows = SyncTransactionalCollection::new(&scope, case_row_id, by_row_id);
        rows.edit(|edit| edit_rows(edit, &initial_rows(case)));
        if case.contains_key("rows") {
            options = options.bind_collection("rows", rows.clone());
        }
        let link = Link::default();
        Peer {
            session: create_sync_wire_session(&scope, link.clone(), options),
            scope,
            atoms,
            rows,
            link,
        }
    }

    impl SessionPeer for Peer {
        fn handshake(&self) {
            self.session.handshake(None);
        }
        fn resume(&self) {
            self.session.resume(None);
        }
        fn write(&self, key: &str, value: WireValue) {
            self.scope.set(self.atoms[key], value);
        }
        fn batch(&self, f: &dyn Fn()) {
            self.scope.batch(f);
        }
        fn write_rows(&self, changes: &[RowChange]) {
            self.rows.edit(|edit| edit_rows(edit, changes));
        }
        fn optimistic(
            &self,
            add: &BTreeMap<String, WireValue>,
            patches: Vec<(String, WireValue)>,
            rows: Vec<RowChange>,
        ) {
            let mut layer = SyncOptimisticLayer::new(&self.scope);
            for (key, add) in add {
                let add = add.as_i64().unwrap();
                layer.update(self.atoms[key], move |v| add_int(v, add));
            }
            let row_patches = row_patches(&rows);
            if !rows.is_empty() {
                self.rows
                    .optimistic(&mut layer, move |edit| edit_rows(edit, &rows));
            }
            let settled = Arc::new(Mutex::new(layer));
            let reverted = Arc::clone(&settled);
            let patches = patches.into_iter();
            self.session.send_optimistic_with_collections(
                patches
                    .map(|(key, value)| StatePatch::set(key, value, PatchOrigin::Local, ""))
                    .collect(),
                row_patches,
                SyncSettlementCallbacks::new(
                    move |apply| {
                        settled.lock().unwrap().settle();
                        apply();
                    },
                    move || reverted.lock().unwrap().revert(),
                ),
            );
        }
        fn deliver(&self, frame: &WireFrame) {
            let on_frame = self.link.on_frame.lock().unwrap().clone().unwrap();
            on_frame(frame);
        }
        fn state(&self) -> BTreeMap<String, WireValue> {
            let atoms = self.atoms.iter();
            atoms
                .map(|(key, &atom)| (key.clone(), self.scope.get(atom)))
                .collect()
        }
        fn committed(&self) -> BTreeMap<String, WireValue> {
            sync_dehydrate(&self.scope)
        }
        fn rows(&self) -> Vec<WireValue> {
            self.rows.get_range(0, usize::MAX)
        }
        fn committed_rows(&self) -> Vec<WireValue> {
            SyncCollectionBridgeTarget::snapshot_wire(&self.rows)
        }
        fn seq(&self) -> u64 {
            self.session.last_applied_seq()
        }
        fn status(&self) -> WireSessionState {
            self.session.state()
        }
        fn take_sent(&self) -> Vec<WireValue> {
            core::mem::take(&mut *self.link.sent.lock().unwrap())
        }
    }

    #[test]
    fn conformance_wire_session_cases() {
        run_session_cases(new_peer);
    }

    #[derive(Clone)]
    struct Line {
        peer: String,
        sent: Arc<Mutex<BTreeMap<String, Vec<WireValue>>>>,
        on_frame: Arc<Mutex<Option<OnFrame>>>,
    }
    impl SyncWireFrameAdapter for Line {
        fn send(&self, frame: &WireFrame) {
            let json = WireValue::from_json(&frame.to_json()).unwrap();
            let mut sent = self.sent.lock().unwrap();
            sent.entry(self.peer.clone()).or_default().push(json);
        }
        fn subscribe(&self, on_frame: OnFrame) -> SyncCleanupFn {
            *self.on_frame.lock().unwrap() = Some(on_frame);
            Box::new(|| {})
        }
    }

    struct Server {
        scope: SyncScope,
        atoms: BTreeMap<String, SyncAtom<WireValue>>,
        rows: SyncTransactionalCollection<IntRow, i64>,
        authority: SyncWireAuthority,
        peers: BTreeMap<String, (SyncWirePeer, Line)>,
        sent: Arc<Mutex<BTreeMap<String, Vec<WireValue>>>>,
        held: Arc<Mutex<Vec<SyncWireTransaction>>>,
    }

    fn new_server(case: &BTreeMap<String, WireValue>) -> Server {
        let scope = SyncScope::new();
        let atoms: BTreeMap<String, _> = initial(case, false)
            .into_iter()
            .map(|(key, value)| (key.clone(), sync_hydratable(&scope, key, value)))
            .collect();
        for (key, value) in initial(case, true) {
            let _ = sync_hydratable(&scope, key, value.as_i64().unwrap());
        }
        let rows =
            SyncTransactionalCollection::new(&scope, |row: &IntRow| row.id, |a, b| a.id.cmp(&b.id));
        for row in case
            .get("rows")
            .and_then(WireValue::as_array)
            .into_iter()
            .flatten()
        {
            rows.edit(|rows| rows.upsert(IntRow::from_wire(row).unwrap()));
        }
        let part = |name| case.get(name).and_then(WireValue::as_object).cloned();
        let reject = part("reject").unwrap_or_default();
        let commit = part("commit").unwrap_or_default();
        let hold = case.get("hold").and_then(WireValue::as_array);
        let hold = hold.map_or_default(<[_]>::to_vec);
        let held = Arc::<Mutex<Vec<SyncWireTransaction>>>::default();
        let keep = Arc::clone(&held);
        let (writer, targets) = (scope.clone(), atoms.clone());
        let tx_seq = AtomicU64::new(0);
        let mut options = SyncWireAuthorityOptions::new()
            .log_id(case.get("logId").map_or("1", |id| id.as_str().unwrap()))
            .peer_id("srv")
            .capabilities(vec![
                WireCapability::Ack,
                WireCapability::Resume,
                WireCapability::Retry,
            ])
            .create_tx_id(move || format!("srv:{}", tx_seq.fetch_add(1, Ordering::Relaxed) + 1))
            .on_transaction(move |tx| {
                let is_held = |id: &WireValue| id.as_str() == Some(tx.tx_id());
                if hold.iter().any(is_held) {
                    keep.lock().unwrap().push(tx);
                } else if let Some(code) = reject.get(tx.tx_id()) {
                    let code = WireErrorCode::parse(code.as_str().unwrap()).unwrap();
                    tx.reject(code, None, None);
                } else if let Some(values) = commit.get(tx.tx_id()) {
                    let values = values.as_object().unwrap().clone();
                    let (scope, atoms) = (writer.clone(), targets.clone());
                    tx.accept_with(move || {
                        for (key, value) in values {
                            scope.set(atoms[&key], value);
                        }
                    });
                } else {
                    tx.accept();
                }
            });
        if case.contains_key("rows") {
            options = options.bind_collection("rows", rows.clone());
        }
        if let Some(from) = case.get("restore") {
            options = options.restore(WireCheckpoint::from_wire(from).unwrap());
        }
        if let Some(size) = case.get("replaySize") {
            options = options.replay_size(usize::try_from(size.as_i64().unwrap()).unwrap());
        }
        if let Some(max) = case.get("maxUndecided") {
            options = options.max_undecided(usize::try_from(max.as_i64().unwrap()).unwrap());
        }
        Server {
            authority: create_sync_wire_authority(&scope, options),
            scope,
            atoms,
            rows,
            peers: BTreeMap::new(),
            sent: Arc::default(),
            held,
        }
    }

    impl AuthorityUnderTest for Server {
        fn write(&self, key: &str, value: WireValue) {
            self.scope.set(self.atoms[key], value);
        }
        fn connect(&mut self, peer: &str, keys: Option<Vec<String>>) {
            let line = Line {
                peer: peer.to_owned(),
                sent: Arc::clone(&self.sent),
                on_frame: Arc::default(),
            };
            let handle = match keys {
                None => self.authority.connect(line.clone()),
                Some(keys) => {
                    let sees = move |key: &str| keys.iter().any(|k| k == key);
                    self.authority
                        .connect_filtered(line.clone(), Arc::new(sees))
                }
            };
            self.peers.insert(peer.to_owned(), (handle, line));
        }
        fn disconnect(&mut self, peer: &str) {
            self.peers.remove(peer);
        }
        fn deliver(&self, peer: &str, frame: &WireFrame) {
            let on_frame = self.peers[peer].1.on_frame.lock().unwrap().clone().unwrap();
            on_frame(frame);
        }
        fn accept(&self, tx_id: &str) {
            let mut held = self.held.lock().unwrap();
            let at = held.iter().position(|tx| tx.tx_id() == tx_id).unwrap();
            let tx = held.remove(at);
            drop(held);
            tx.accept();
        }
        fn state(&self) -> BTreeMap<String, WireValue> {
            sync_dehydrate(&self.scope)
        }
        fn rows(&self) -> Vec<IntRow> {
            self.rows.get_range(0, usize::MAX)
        }
        fn checkpoint(&self) -> WireCheckpoint {
            self.authority.checkpoint()
        }
        fn seq(&self) -> u64 {
            self.authority.head_seq()
        }
        fn take_sent(&self) -> BTreeMap<String, Vec<WireValue>> {
            core::mem::take(&mut *self.sent.lock().unwrap())
        }
    }

    #[test]
    fn follows_the_shared_authority_cases() {
        run_authority_cases(new_server);
    }
}

#[test]
fn conformance_checkpoint_json() {
    let root = WireValue::from_json(SPEC_JSON).unwrap();
    let texts = |name: &str| {
        let texts = root.as_object().unwrap()[name].as_array().unwrap().iter();
        texts.map(|text| text.as_str().unwrap())
    };
    for json in texts("checkpoints") {
        assert_eq!(WireCheckpoint::from_json(json).unwrap().to_json(), json);
    }
    for json in texts("invalidCheckpoints") {
        assert!(WireCheckpoint::from_json(json).is_err(), "{json}");
    }
}
