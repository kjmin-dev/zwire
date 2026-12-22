#[test]
fn conformance_optimistic_rebase_vectors() {
    let root = WireValue::from_json(SPEC_JSON).expect("valid conformance.json");
    let cases = root
        .as_object()
        .unwrap()
        .get("optimisticRebaseCases")
        .unwrap()
        .as_array()
        .unwrap();

    for case in cases {
        let obj = case.as_object().unwrap();
        let name = obj.get("name").unwrap().as_str().unwrap();
        let initial = obj.get("initial").unwrap().as_i64().unwrap();
        let ops = obj.get("ops").unwrap().as_array().unwrap();

        let scope = Scope::new();
        let atom = scope.atom(initial);
        let mut layers: BTreeMap<String, OptimisticLayer> = BTreeMap::new();

        for op_val in ops {
            let op = op_val.as_object().unwrap();
            match op.get("op").unwrap().as_str().unwrap() {
                "layer_add" => {
                    let lname = op.get("layer").unwrap().as_str().unwrap().to_owned();
                    let layer = layers
                        .entry(lname)
                        .or_insert_with(|| OptimisticLayer::new(&scope));
                    if let Some(delta) = op.get("delta").and_then(WireValue::as_i64) {
                        let reject = op.get("reject").and_then(WireValue::as_i64);
                        layer.update(atom, move |v| {
                            assert_ne!(Some(*v), reject, "rejected rebase");
                            v + delta
                        });
                    } else if let Some(mul) = op.get("mul").and_then(WireValue::as_i64) {
                        layer.update(atom, move |v| v * mul);
                    }
                }
                "server_set_fail" => {
                    let value = op["value"].as_i64().unwrap();
                    assert!(std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                        scope.set(atom, value);
                    })).is_err());
                }
                "server_set" => {
                    let v = op.get("value").unwrap().as_i64().unwrap();
                    scope.set(atom, v);
                }
                "layer_revert" => {
                    let lname = op.get("layer").unwrap().as_str().unwrap();
                    layers.get_mut(lname).unwrap().revert();
                }
                action @ ("layer_settle" | "layer_settle_fail") => {
                    let name = op["layer"].as_str().unwrap();
                    let server = op["serverValue"].as_i64().unwrap();
                    settle(
                        layers.get_mut(name).unwrap(),
                        &scope,
                        atom,
                        server,
                        action == "layer_settle_fail",
                    );
                }
                "assert" => {
                    let expected = op.get("expected").unwrap().as_i64().unwrap();
                    assert_eq!(scope.get(atom), expected, "case '{name}' mismatch");
                }
                other => panic!("unknown op '{other}' in conformance.json"),
            }
        }
    }
}

#[test]
fn conformance_stm_draft_vectors() {
    let root = WireValue::from_json(SPEC_JSON).expect("valid conformance.json");
    let cases = root
        .as_object()
        .unwrap()
        .get("stmDraftCases")
        .unwrap()
        .as_array()
        .unwrap();

    for case in cases {
        let obj = case.as_object().unwrap();
        let name = obj.get("name").unwrap().as_str().unwrap();
        let initial = obj.get("initial").unwrap().as_i64().unwrap();
        let opt_delta = obj.get("optimisticDelta").unwrap().as_i64().unwrap();
        let exp_committed = obj.get("expectedCommittedRead").unwrap().as_i64().unwrap();
        let exp_effective = obj.get("expectedEffectiveRead").unwrap().as_i64().unwrap();
        let write_delta = obj.get("draftWriteDelta").unwrap().as_i64().unwrap();
        let concurrent_srv = obj.get("concurrentServerWrite").unwrap().as_i64().unwrap();
        let exp_after_conflict = obj
            .get("expectedAfterConflictEffective")
            .unwrap()
            .as_i64()
            .unwrap();
        let exp_after_clean = obj
            .get("expectedAfterCleanCommitEffective")
            .unwrap()
            .as_i64()
            .unwrap();

        let scope = Scope::new();
        let atom = scope.atom(initial);
        let mut layer = OptimisticLayer::new(&scope);
        layer.update(atom, move |v| v + opt_delta);

        let mut committed_draft = Draft::with_base(&scope, DraftBase::Committed);
        let mut effective_draft = Draft::with_base(&scope, DraftBase::Effective);
        assert_eq!(
            committed_draft.get(atom).unwrap(),
            exp_committed,
            "case '{name}' committed read"
        );
        assert_eq!(
            effective_draft.get(atom).unwrap(),
            exp_effective,
            "case '{name}' effective read"
        );
        effective_draft.discard();

        let cur = committed_draft.get(atom).unwrap();
        committed_draft.set(atom, cur + write_delta).unwrap();
        scope.set(atom, concurrent_srv);
        assert!(
            matches!(
                committed_draft.commit_verified(),
                Err(DraftError::StmConflict { .. })
            ),
            "case '{name}' expected STM conflict"
        );
        assert_eq!(
            scope.get(atom),
            exp_after_conflict,
            "case '{name}' effective after conflict"
        );

        let mut clean_draft = Draft::with_base(&scope, DraftBase::Committed);
        let cur2 = clean_draft.get(atom).unwrap();
        clean_draft.set(atom, cur2 + write_delta).unwrap();
        clean_draft.commit_verified().unwrap();
        assert_eq!(
            scope.get(atom),
            exp_after_clean,
            "case '{name}' effective after clean commit"
        );
    }
}

#[test]
fn conformance_keyed_draft_vectors() {
    let root = WireValue::from_json(SPEC_JSON).expect("valid conformance.json");
    for case in root.as_object().unwrap()["stmKeyedDraftCases"]
        .as_array()
        .unwrap()
    {
        let case = case.as_object().unwrap();
        let name = case["name"].as_str().unwrap();
        let entries = |field: &str| -> Vec<(String, i64)> {
            case[field]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), v.as_i64().unwrap()))
                .collect()
        };
        let scope = Scope::new();
        let atoms: BTreeMap<String, _> = entries("initial")
            .into_iter()
            .map(|(k, v)| (k, scope.atom(v)))
            .collect();
        let mut draft = Draft::new(&scope);
        for key in case["draftReads"].as_array().unwrap() {
            draft.get(atoms[key.as_str().unwrap()]).unwrap();
        }
        for (key, value) in entries("draftWrites") {
            draft.set(atoms[&key], value).unwrap();
        }
        for (key, value) in entries("concurrentWrites") {
            scope.set(atoms[&key], value);
        }
        let conflict = matches!(
            draft.commit_verified(),
            Err(DraftError::StmConflict { .. })
        );
        assert_eq!(
            conflict,
            case["expectedConflict"].as_bool().unwrap(),
            "case '{name}' conflict"
        );
        for (key, value) in entries("expected") {
            assert_eq!(scope.get(atoms[&key]), value, "case '{name}' key {key}");
        }
    }
}
