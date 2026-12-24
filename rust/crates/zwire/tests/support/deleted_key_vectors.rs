#[test]
fn conformance_deleted_key_vectors() {
    let root = WireValue::from_json(SPEC_JSON).expect("valid conformance.json");
    let write = |step: &WireValue| {
        let write = step.as_object().unwrap();
        (
            write["key"].as_str().unwrap().to_owned(),
            write["value"].as_i64().unwrap(),
        )
    };
    for case in root.as_object().unwrap()["deletedKeyCases"]
        .as_array()
        .unwrap()
    {
        let case = case.as_object().unwrap();
        let name = case["name"].as_str().unwrap();
        for bridged in [false, true] {
            let scope = Scope::new();
            let mut atoms = BTreeMap::new();
            for (key, value) in case["initial"].as_object().unwrap() {
                let atom = hydratable(&scope, key.clone(), value.as_i64().unwrap());
                atoms.insert(key.clone(), atom);
            }
            let _bridge = bridged.then(|| connect(&scope));
            for step in case["steps"].as_array().unwrap() {
                let (op, step) = step.as_object().unwrap().first_key_value().unwrap();
                match op.as_str() {
                    "delete" => delete_keyed(&scope, step.as_str().unwrap()),
                    "write" => {
                        let (key, value) = write(step);
                        scope.set(atoms[&key], value);
                    }
                    "register" => {
                        let (key, value) = write(step);
                        atoms.insert(key.clone(), hydratable(&scope, key, value));
                    }
                    "failedSettle" => {
                        let (key, value) = write(step);
                        let mut layer = OptimisticLayer::new(&scope);
                        settle(&mut layer, &scope, atoms[&key], value, true);
                    }
                    "hydrate" => hydrate(&scope, step.as_object().unwrap().clone()),
                    "expect" => assert_eq!(
                        dehydrate(&scope),
                        *step.as_object().unwrap(),
                        "case '{name}' (bridged: {bridged})"
                    ),
                    other => panic!("unknown step '{other}'"),
                }
            }
        }
    }
}
