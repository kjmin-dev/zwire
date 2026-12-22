use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};

use zwire_core::{CleanupFn, Scope};
use zwire_tx::{Draft, DraftError, OptimisticLayer};

use crate::{
    ExternalSource, InspectorHook, PatchOrigin, StatePatch, SyncAdapter, SyncBridgeOptions,
    WireValue, attach_inspector, create_sync_bridge, dehydrate, dehydrate_json,
    from_external_source, from_external_source_with_eq, hydratable, hydrate_json,
};

#[derive(Clone)]
struct MockSource<T: Clone + 'static> {
    current: Rc<RefCell<T>>,
    listeners: Rc<RefCell<Vec<(usize, Box<dyn Fn(T)>)>>>,
    next_id: Rc<Cell<usize>>,
    sub_calls: Rc<Cell<usize>>,
    unsub_calls: Rc<Cell<usize>>,
}

impl<T: Clone + 'static> MockSource<T> {
    fn new(initial: T) -> Self {
        Self {
            current: Rc::new(RefCell::new(initial)),
            listeners: Rc::new(RefCell::new(Vec::new())),
            next_id: Rc::new(Cell::new(0)),
            sub_calls: Rc::new(Cell::new(0)),
            unsub_calls: Rc::new(Cell::new(0)),
        }
    }

    fn set(&self, val: T, notify: bool) {
        *self.current.borrow_mut() = val.clone();
        if notify {
            let count = self.listeners.borrow().len();
            for i in 0..count {
                // invoke safely without holding borrow across re-entrant callbacks
                let is_valid = i < self.listeners.borrow().len();
                if is_valid {
                    let cb_ref = self.listeners.borrow();
                    (cb_ref[i].1)(val.clone());
                }
            }
        }
    }
}

impl<T: Clone + 'static> ExternalSource<T> for MockSource<T> {
    fn get_snapshot(&self) -> T {
        self.current.borrow().clone()
    }

    fn subscribe(&self, on_update: Box<dyn Fn(T)>) -> CleanupFn {
        self.sub_calls.set(self.sub_calls.get() + 1);
        let id = self.next_id.get() + 1;
        self.next_id.set(id);
        self.listeners.borrow_mut().push((id, on_update));
        let listeners = Rc::clone(&self.listeners);
        let unsub_calls = Rc::clone(&self.unsub_calls);
        Box::new(move || {
            unsub_calls.set(unsub_calls.get() + 1);
            listeners.borrow_mut().retain(|(lid, _)| *lid != id);
        })
    }
}

#[test]
fn wire_value_json_roundtrip_and_unicode_escapes() {
    let raw =
        r#"{"active":true,"arr":[1,-42,3.5,null],"msg":"hello\n\"world\" \u2603 \uD83D\uDE80"}"#;
    let parsed = WireValue::from_json(raw).expect("valid JSON");
    let obj = parsed.as_object().unwrap();
    assert_eq!(obj.get("active"), Some(&WireValue::Bool(true)));
    assert_eq!(
        obj.get("msg").and_then(WireValue::as_str),
        Some("hello\n\"world\" ☃ 🚀")
    );
    let roundtrip = WireValue::from_json(&parsed.to_json()).expect("roundtrip JSON");
    assert_eq!(parsed, roundtrip);

    // Span-copy edge cases: empty string, long unescaped UTF-8, mixed UTF-8 + escapes + control chars.
    let edge = WireValue::object([
        ("ctrl", WireValue::from("a\x00\x08\x0c\n\r\t\x1fb")),
        ("empty", WireValue::from("")),
        ("mixed", WireValue::from("한글\"중간\\경로\nΩ🚀끝")),
        ("plain", WireValue::from("plain-ascii-and-한글-Ω-🚀")),
    ]);
    let encoded = edge.to_json();
    assert!(encoded.contains(r"\u0000"));
    assert!(encoded.contains(r"\u001f"));
    assert_eq!(WireValue::from_json(&encoded).unwrap(), edge);
    assert!(WireValue::from_json("\"bad\x01ctrl\"").is_err());
    assert!(WireValue::from_json("\"unterminated").is_err());
}

#[test]
fn out_of_order_hydration_and_json_compat() {
    // Server scope dehydrates committed state
    let ssr = Scope::ssr();
    let s_user = hydratable(&ssr, "user", String::from("Ada"));
    let s_count = hydratable(&ssr, "count", 42i64);
    ssr.set(s_count, 99);
    assert_eq!(ssr.get(s_user), "Ada");

    let json = dehydrate_json(&ssr);
    assert_eq!(json, r#"{"count":99,"user":"Ada"}"#);

    // Client hydrates BEFORE lazy routes register atoms!
    let client = Scope::new();
    hydrate_json(&client, &json).unwrap();

    let c_user = hydratable(&client, "user", String::from("guest"));
    let c_count = hydratable(&client, "count", 0i64);
    assert_eq!(client.get(c_user), "Ada");
    assert_eq!(client.get(c_count), 99);

    // Re-dehydrate matches exactly
    assert_eq!(dehydrate(&client), dehydrate(&ssr));
}

#[test]
fn external_source_unwatched_polling_lazy_watch_and_stm_draft_conflict() {
    let scope = Scope::new();
    let mock = MockSource::new((1u32, String::from("a")));
    let ext = from_external_source_with_eq(&scope, mock.clone(), |x, y| x.0 == y.0);

    // Unwatched reads poll fresh without subscribing
    assert_eq!(scope.get(ext), (1, String::from("a")));
    assert_eq!(mock.sub_calls.get(), 0);

    // Unwatched computed inherits F_EXTERNAL and observes fresh external mutations
    let derived = scope.computed(move |cx| {
        let (id, tag) = cx.get(ext);
        alloc::format!("{id}:{tag}")
    });
    assert_eq!(scope.get(derived), "1:a");

    mock.set((2, String::from("b")), false);
    assert_eq!(scope.get(derived), "2:b");

    // Subscribing lazily attaches listener and honors custom equals
    let seen = Rc::new(RefCell::new(Vec::<String>::new()));
    let seen_c = Rc::clone(&seen);
    let mut sub = scope.subscribe(derived, move |v| seen_c.borrow_mut().push(v.clone()));
    assert_eq!(mock.sub_calls.get(), 1);

    mock.set((2, String::from("same-id")), true); // suppressed by eq
    assert!(seen.borrow().is_empty());

    mock.set((3, String::from("c")), true);
    assert_eq!(*seen.borrow(), vec![String::from("3:c")]);

    sub.unsubscribe();
    assert_eq!(mock.unsub_calls.get(), 1);

    // Regression: ExternalSource inside STM Draft detects unwatched external mutation!
    let num_src = MockSource::new(100i64);
    let ext_num = from_external_source(&scope, num_src.clone());
    let target = scope.atom(0i64);

    let mut d = Draft::new(&scope);
    let v = d.get(ext_num).unwrap();
    assert_eq!(v, 100);
    d.set(target, v + 5).unwrap();
    num_src.set(101, false);
    assert_eq!(
        d.commit_verified(),
        Err(DraftError::StmConflict { node: ext_num.id() })
    );
    assert_eq!(scope.get(target), 0);
}

#[derive(Clone)]
struct MockSyncAdapter {
    pushed: Rc<RefCell<Vec<Vec<StatePatch>>>>,
    remote_cb: Rc<RefCell<Option<Box<dyn Fn(&[StatePatch])>>>>,
}

impl MockSyncAdapter {
    fn new() -> Self {
        Self {
            pushed: Rc::new(RefCell::new(Vec::new())),
            remote_cb: Rc::new(RefCell::new(None)),
        }
    }

    fn emit_remote(&self, patches: &[StatePatch]) {
        if let Some(cb) = self.remote_cb.borrow().as_ref() {
            cb(patches);
        }
    }
}

impl SyncAdapter for MockSyncAdapter {
    fn push(&self, patches: &[StatePatch]) {
        self.pushed.borrow_mut().push(patches.to_vec());
    }

    fn subscribe(&self, on_remote: Box<dyn Fn(&[StatePatch])>) -> CleanupFn {
        *self.remote_cb.borrow_mut() = Some(on_remote);
        let slot = Rc::clone(&self.remote_cb);
        Box::new(move || {
            *slot.borrow_mut() = None;
        })
    }
}

#[test]
fn sync_bridge_batches_local_writes_and_rebases_active_optimistic_layers_on_remote_push() {
    let scope = Scope::new();
    let adapter = MockSyncAdapter::new();

    let user = hydratable(&scope, "user", String::from("Ada"));
    let secret = hydratable(&scope, "internal.secret", String::from("hidden"));
    let likes = scope.atom(10i64);

    let bridge = create_sync_bridge(
        &scope,
        adapter.clone(),
        SyncBridgeOptions::new()
            .bind_atom("likes", likes)
            .filter(|k| !k.starts_with("internal.")),
    );

    // Batched local writes coalesce into 1 push with 1 tx_id; filtered keys excluded
    scope.batch(|| {
        scope.set(user, String::from("Grace"));
        scope.set(user, String::from("Linus"));
        scope.set(secret, String::from("still-hidden"));
        scope.set(likes, 12);
        assert_eq!(bridge.pending_count(), 2);
    });

    assert_eq!(bridge.pending_count(), 0);
    assert_eq!(adapter.pushed.borrow().len(), 1);
    let batch = &adapter.pushed.borrow()[0];
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].key, "likes");
    assert_eq!(batch[0].value, WireValue::Int(12));
    assert_eq!(batch[0].origin, PatchOrigin::Local);
    assert_eq!(batch[1].key, "user");
    assert_eq!(batch[1].value, WireValue::String("Linus".into()));
    assert_eq!(batch[0].tx_id, batch[1].tx_id);

    // JSON round-trip of StatePatch[] matches @zwire/core/protocol wire schema
    let json = StatePatch::slice_to_json(batch);
    let decoded = StatePatch::vec_from_json(&json).unwrap();
    assert_eq!(decoded, *batch);

    // Active optimistic layer auto-rebases when remote patch arrives via SyncBridge (zero echo!)
    let mut layer = OptimisticLayer::new(&scope);
    layer.update(likes, |n| n + 1); // UI: 13
    assert_eq!(scope.get(likes), 13);

    adapter.emit_remote(&[
        StatePatch::set("likes", WireValue::Int(20), PatchOrigin::Remote, "srv_1"),
        StatePatch::set(
            "lazy.title",
            WireValue::String("Buffered".into()),
            PatchOrigin::Remote,
            "srv_1",
        ),
    ]);

    assert_eq!(
        scope.get(likes),
        21,
        "remote push must rebase active optimistic intent"
    );
    assert_eq!(
        adapter.pushed.borrow().len(),
        1,
        "remote push must not echo back"
    );

    // Late-registered atom consumes buffered remote patch
    let lazy_title = hydratable(&scope, "lazy.title", String::from("default"));
    assert_eq!(scope.get(lazy_title), "Buffered");

    layer.revert();
    assert_eq!(scope.get(likes), 20);
}

#[test]
fn inspector_traces_writes_computes_and_flushes() {
    let scope = Scope::new();
    let a = hydratable(&scope, "a", 1i64);
    let doubled = scope.computed(move |cx| cx.get(a) * 2);

    let write_keys = Rc::new(RefCell::new(Vec::<Option<String>>::new()));
    let compute_changes = Rc::new(RefCell::new(Vec::<bool>::new()));
    let flush_counts = Rc::new(RefCell::new(Vec::<usize>::new()));

    let wk = Rc::clone(&write_keys);
    let cc = Rc::clone(&compute_changes);
    let fc = Rc::clone(&flush_counts);

    let mut guard = attach_inspector(
        &scope,
        InspectorHook {
            on_write: Some(Rc::new(move |ev| wk.borrow_mut().push(ev.key.clone()))),
            on_compute: Some(Rc::new(move |ev| cc.borrow_mut().push(ev.changed))),
            on_flush: Some(Rc::new(move |ev| fc.borrow_mut().push(ev.effect_count))),
            on_error: None,
        },
    );

    let _sub = scope.subscribe(doubled, |_| {});
    scope.set(a, 5);
    assert_eq!(*write_keys.borrow(), vec![Some(String::from("a"))]);
    assert_eq!(*compute_changes.borrow(), vec![true, true]);
    assert_eq!(*flush_counts.borrow(), vec![1]);

    guard.unregister();
    scope.set(a, 6);
    assert_eq!(write_keys.borrow().len(), 1);
}

#[test]
fn disposing_a_watched_external_source_unsubscribes_once() {
    let scope = Scope::new();
    let source = MockSource::new(1);
    let external = from_external_source(&scope, source.clone());
    let sub = scope.subscribe(external, |_| {});
    assert_eq!(source.sub_calls.get(), 1);
    assert!(scope.dispose(external));
    drop(sub);
    assert_eq!(source.unsub_calls.get(), 1);
    assert!(source.listeners.borrow().is_empty());
}

#[test]
fn unsigned_codec_reads_legacy_values_and_rejects_overflow() {
    use crate::WireCodec;
    assert_eq!(
        u64::from_wire(&WireValue::Int(i64::MAX)),
        Ok(i64::MAX as u64)
    );
    assert_eq!(
        u64::from_wire(&WireValue::Float(2f64.powi(63))),
        Ok(1u64 << 63)
    );
    for invalid in [
        WireValue::Float(2f64.powi(64)),
        WireValue::Float(1.5),
        WireValue::Int(-1),
        WireValue::String("18446744073709551616".into()),
    ] {
        assert!(u64::from_wire(&invalid).is_err());
    }
}

#[test]
fn registering_a_foreign_handle_preserves_pending_hydration() {
    let scope = Scope::new();
    let other = Scope::new();
    let foreign = other.atom(1);
    hydrate_json(&scope, r#"{"value":12}"#).unwrap();
    crate::register_hydratable(&scope, foreign, "value");
    let own = hydratable(&scope, "value", 0);
    assert_eq!(scope.get(own), 12);
    assert_eq!(other.get(foreign), 1);
}

#[cfg(feature = "std")]
#[test]
fn external_source_reverts_to_polling_after_failed_startup() {
    struct FailingSource(Rc<Cell<i32>>);
    impl ExternalSource<i32> for FailingSource {
        fn get_snapshot(&self) -> i32 {
            self.0.get()
        }
        fn subscribe(&self, _: Box<dyn Fn(i32)>) -> CleanupFn {
            panic!("connect failed");
        }
    }
    let scope = Scope::new();
    let value = Rc::new(Cell::new(1));
    let external = from_external_source(&scope, FailingSource(Rc::clone(&value)));
    assert!(
        std::panic::catch_unwind(core::panic::AssertUnwindSafe(
            || scope.subscribe(external, |_| {})
        ))
        .is_err()
    );
    value.set(2);
    assert_eq!(scope.get(external), 2);
    assert_eq!(scope.live_node_count(), 1);
}

#[test]
fn wire_value_json_depth_limit_non_finite_and_float_roundtrip() {
    // Nesting beyond MAX_JSON_DEPTH (128) returns Err instead of overflowing stack.
    let too_deep = alloc::format!("{}{}", "[".repeat(129), "]".repeat(129));
    assert!(WireValue::from_json(&too_deep).is_err());

    // Exactly 128 levels parses and round-trips iteratively.
    let ok_deep = alloc::format!("{}{}", "[".repeat(128), "]".repeat(128));
    let parsed = WireValue::from_json(&ok_deep).expect("depth 128 should parse");
    assert_eq!(parsed.to_json(), ok_deep);

    // Iterative serializer handles arbitrarily deep programmatic trees (200 levels).
    let mut tree = WireValue::Null;
    for _ in 0..200 {
        tree = WireValue::Array(vec![tree]);
    }
    let serialized = tree.to_json();
    assert_eq!(serialized.len(), 404); // 200 '[' + "null" + 200 ']'

    // Non-finite numbers are rejected.
    assert!(WireValue::from_json("1e400").is_err());
    assert!(WireValue::from_json("-1e400").is_err());

    // Float round-trip preserves Float variant and normalizes -0.0.
    assert_eq!(WireValue::Float(1.0).to_json(), "1.0");
    assert_eq!(
        WireValue::from_json(&WireValue::Float(1.0).to_json()),
        Ok(WireValue::Float(1.0))
    );
    assert_eq!(WireValue::Float(-0.0).to_json(), "0.0");
}

#[test]
fn signed_and_unsigned_64bit_wire_codec_boundaries() {
    use crate::{WireCodec, WireError};

    let safe_max = (1i64 << 53) - 1;
    assert_eq!(safe_max.to_wire(), WireValue::Int(safe_max));
    assert_eq!(i64::from_wire(&safe_max.to_wire()), Ok(safe_max));

    let safe_min = -safe_max;
    assert_eq!(safe_min.to_wire(), WireValue::Int(safe_min));
    assert_eq!(i64::from_wire(&safe_min.to_wire()), Ok(safe_min));

    for boundary in [safe_max + 1, safe_min - 1, i64::MAX, i64::MIN] {
        let encoded = boundary.to_wire();
        assert!(
            matches!(encoded, WireValue::String(_)),
            "unsafe JS i64 {boundary} must encode as string"
        );
        assert_eq!(i64::from_wire(&encoded), Ok(boundary));
    }

    assert!(matches!(
        u64::from_wire(&WireValue::String(String::new())),
        Err(WireError::TypeMismatch { .. })
    ));
}

#[test]
fn sync_bridge_pushes_subscriber_writes_skips_hydrate_dedups_echo_and_reports_decode_errors() {
    let scope = Scope::new();
    let adapter = MockSyncAdapter::new();
    let a = hydratable(&scope, "a", 1i64);
    let b = hydratable(&scope, "b", 0i64);

    let errors = Rc::new(RefCell::new(Vec::<String>::new()));
    let errors_c = Rc::clone(&errors);
    let _insp = attach_inspector(
        &scope,
        InspectorHook {
            on_error: Some(Rc::new(move |msg, _| {
                errors_c.borrow_mut().push(String::from(msg));
            })),
            ..InspectorHook::default()
        },
    );

    let sc_sub = scope.clone();
    let _sub = scope.subscribe(a, move |v| {
        if *v == 10 {
            sc_sub.set(b, 20);
        }
    });

    let _bridge = create_sync_bridge(&scope, adapter.clone(), SyncBridgeOptions::new());

    // 1. hydrate_json must NOT push local patches through SyncBridge.
    hydrate_json(&scope, r#"{"a":5}"#).unwrap();
    assert_eq!(scope.get(a), 5);
    assert!(adapter.pushed.borrow().is_empty());

    // 2. Remote patch triggers subscriber write -> subscriber write MUST be pushed!
    adapter.emit_remote(&[StatePatch::set(
        "a",
        WireValue::Int(10),
        PatchOrigin::Remote,
        "srv_10",
    )]);
    assert_eq!(scope.get(a), 10);
    assert_eq!(scope.get(b), 20);
    assert_eq!(adapter.pushed.borrow().len(), 1);
    let echoed_batch = adapter.pushed.borrow()[0].clone();
    assert_eq!(echoed_batch.len(), 1);
    assert_eq!(echoed_batch[0].key, "b");
    assert_eq!(echoed_batch[0].value, WireValue::Int(20));

    // 3. Loopback echo of our own tx_id is deduplicated; foreign Local peer relay still applies!
    scope.set(b, 25);
    assert_eq!(adapter.pushed.borrow().len(), 2);
    adapter.emit_remote(&echoed_batch);
    assert_eq!(scope.get(b), 25, "loopback echo must be ignored");

    adapter.emit_remote(&[StatePatch::set(
        "b",
        WireValue::Int(30),
        PatchOrigin::Local,
        "peer_tx_99",
    )]);
    assert_eq!(
        scope.get(b),
        30,
        "peer patch with unseen tx_id must still be applied"
    );

    // A repeated peer transaction cannot restore an obsolete committed value.
    scope.set(b, 45);
    adapter.emit_remote(&[
        StatePatch::set("b", WireValue::Int(30), PatchOrigin::Local, "peer_tx_99"),
        StatePatch::set("a", WireValue::Int(10), PatchOrigin::Remote, "fresh"),
        StatePatch::set("other", WireValue::Int(7), PatchOrigin::Remote, "fresh"),
    ]);
    assert_eq!(scope.get(b), 45);
    assert_eq!(scope.get(hydratable(&scope, "other", 0_i64)), 7);

    // 4. Decode failures in both SyncBridge remote patch and hydrate_json report via on_error.
    adapter.emit_remote(&[StatePatch::set(
        "a",
        WireValue::String("not-an-int".into()),
        PatchOrigin::Remote,
        "srv_bad",
    )]);
    assert_eq!(scope.get(a), 10);

    hydrate_json(&scope, r#"{"a":"still-bad"}"#).unwrap();
    assert_eq!(scope.get(a), 10);
    assert_eq!(errors.borrow().len(), 2);
}

#[cfg(feature = "std")]
#[test]
fn inspector_on_flush_preserves_effect_count_across_panicking_subscriber() {
    let scope = Scope::new();
    let a = scope.atom(1i64);
    let counts = Rc::new(RefCell::new(Vec::<usize>::new()));
    let counts_c = Rc::clone(&counts);
    let _insp = attach_inspector(
        &scope,
        InspectorHook {
            on_flush: Some(Rc::new(move |ev| {
                counts_c.borrow_mut().push(ev.effect_count);
            })),
            ..InspectorHook::default()
        },
    );

    let seen = Rc::new(RefCell::new(Vec::<i64>::new()));
    let seen_c = Rc::clone(&seen);
    let _s1 = scope.subscribe(a, |v| {
        assert!(*v != 2, "first subscriber boom");
    });
    let _s2 = scope.subscribe(a, move |v| seen_c.borrow_mut().push(*v));

    let err = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        scope.set(a, 2);
    }));
    assert!(err.is_err());
    assert_eq!(*seen.borrow(), vec![2]);
    assert_eq!(*counts.borrow(), vec![2]);
}

#[test]
fn reentrant_remote_filters_preserve_arrival_order() {
    let scope = Scope::new();
    let atom = hydratable(&scope, "n", 0_i64);
    let adapter = MockSyncAdapter::new();
    let nested = adapter.clone();
    let delivered = Cell::new(false);
    let patch = |n| {
        StatePatch::set(
            "n",
            WireValue::Int(n),
            PatchOrigin::Remote,
            alloc::format!("r{n}"),
        )
    };
    let _bridge = create_sync_bridge(
        &scope,
        adapter.clone(),
        SyncBridgeOptions::new().filter(move |_| {
            if !delivered.replace(true) {
                nested.emit_remote(&[patch(2)]);
            }
            true
        }),
    );
    adapter.emit_remote(&[patch(1)]);
    assert_eq!(scope.get(atom), 2);
}

#[cfg(feature = "std")]
#[test]
fn independently_created_bridges_have_distinct_transaction_ids() {
    let first_id = || {
        let scope = Scope::new();
        let atom = hydratable(&scope, "n", 0_i64);
        let adapter = MockSyncAdapter::new();
        let _bridge = create_sync_bridge(&scope, adapter.clone(), SyncBridgeOptions::new());
        scope.set(atom, 1);
        adapter.pushed.borrow()[0][0].tx_id.clone()
    };
    assert_ne!(first_id(), first_id());
}

#[test]
fn wire_safe_int_quoting_integral_floats_and_strict_state_patch() {
    use crate::{WireCodec, WireError};

    assert_eq!(
        WireValue::Int(i64::MAX).to_json(),
        alloc::format!("\"{}\"", i64::MAX)
    );
    assert_eq!(i32::from_wire(&WireValue::Float(42.0)), Ok(42));
    assert_eq!(
        u64::from_wire(&WireValue::String(String::from("-1"))),
        Err(WireError::OutOfRange)
    );

    let extra =
        WireValue::from_json(r#"{"key":"a","value":1,"origin":"local","txId":"t1","extra":true}"#)
            .unwrap();
    assert!(matches!(
        StatePatch::from_wire(&extra),
        Err(WireError::TypeMismatch { .. })
    ));

    let empty_key =
        WireValue::from_json(r#"{"key":"","value":1,"origin":"local","txId":"t1"}"#).unwrap();
    assert!(matches!(
        StatePatch::from_wire(&empty_key),
        Err(WireError::TypeMismatch { .. })
    ));

    let missing = WireValue::from_json(r#"{"value":1,"origin":"local","txId":"t1"}"#).unwrap();
    assert_eq!(
        StatePatch::from_wire(&missing),
        Err(WireError::MissingField("key"))
    );

    let bad_type =
        WireValue::from_json(r#"{"key":123,"value":1,"origin":"local","txId":"t1"}"#).unwrap();
    assert!(matches!(
        StatePatch::from_wire(&bad_type),
        Err(WireError::TypeMismatch { .. })
    ));
}

#[test]
fn sync_bridge_detaches_on_scope_dispose() {
    let scope = Scope::new();
    let _atom = hydratable(&scope, "k", 0_i64);
    let adapter = MockSyncAdapter::new();
    let _bridge = create_sync_bridge(&scope, adapter.clone(), SyncBridgeOptions::new());
    assert!(adapter.remote_cb.borrow().is_some());
    scope.dispose_scope();
    assert!(
        adapter.remote_cb.borrow().is_none(),
        "SyncBridge must detach remote listener when its scope is disposed"
    );
}

#[test]
fn wire_v5_session_handshake_gap_resume_ack_nack_and_heartbeat() {
    use crate::{
        HeartbeatStatus, ReplayLog, SettlementCallbacks, WireCapability, WireErrorCode, WireFrame,
        WireFrameAdapter, WireSessionOptions, WireSessionRole, WireSessionState,
        create_wire_session,
    };

    type FrameCb = Rc<dyn Fn(&WireFrame)>;
    #[derive(Clone, Default)]
    struct PairEndpoint {
        sent: Rc<RefCell<Vec<WireFrame>>>,
        local_cb: Rc<RefCell<Option<FrameCb>>>,
        peer_cb: Rc<RefCell<Option<FrameCb>>>,
    }
    impl WireFrameAdapter for PairEndpoint {
        fn send(&self, frame: &WireFrame) {
            let round = WireFrame::from_json(&frame.to_json()).unwrap();
            self.sent.borrow_mut().push(round.clone());
            let cb = self.peer_cb.borrow().clone();
            if let Some(f) = cb {
                f(&round);
            }
        }
        fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> CleanupFn {
            *self.local_cb.borrow_mut() = Some(Rc::from(on_frame));
            let slot = Rc::clone(&self.local_cb);
            Box::new(move || {
                *slot.borrow_mut() = None;
            })
        }
    }

    let c_cb: Rc<RefCell<Option<FrameCb>>> = Rc::new(RefCell::new(None));
    let s_cb: Rc<RefCell<Option<FrameCb>>> = Rc::new(RefCell::new(None));
    let client_ep = PairEndpoint {
        sent: Rc::new(RefCell::new(Vec::new())),
        local_cb: Rc::clone(&c_cb),
        peer_cb: Rc::clone(&s_cb),
    };
    let server_ep = PairEndpoint {
        sent: Rc::new(RefCell::new(Vec::new())),
        local_cb: Rc::clone(&s_cb),
        peer_cb: Rc::clone(&c_cb),
    };

    let srv_scope = Scope::new();
    let cli_scope = Scope::new();
    let srv_count = hydratable(&srv_scope, "count", 1_i64);
    let cli_count = hydratable(&cli_scope, "count", 0_i64);

    let gaps: Rc<RefCell<Vec<(u64, u64)>>> = Rc::new(RefCell::new(Vec::new()));
    let gaps_ref = Rc::clone(&gaps);
    let proto_errs: Rc<RefCell<Vec<WireFrame>>> = Rc::new(RefCell::new(Vec::new()));
    let errs_ref = Rc::clone(&proto_errs);

    let mut server = create_wire_session(
        &srv_scope,
        server_ep,
        WireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("srv_1")
            .replay_log(ReplayLog::new(4))
            .capabilities(vec![
                WireCapability::Ack,
                WireCapability::Heartbeat,
                WireCapability::Resume,
            ]),
    );
    let mut client = create_wire_session(
        &cli_scope,
        client_ep,
        WireSessionOptions::new()
            .role(WireSessionRole::Client)
            .peer_id("cli_1")
            .capabilities(vec![
                WireCapability::Resume,
                WireCapability::Ack,
                WireCapability::Fields,
            ])
            .on_gap(move |exp, got| gaps_ref.borrow_mut().push((exp, got)))
            .on_protocol_error(move |frame| errs_ref.borrow_mut().push(frame.clone())),
    );

    assert_eq!(client.state(), WireSessionState::Ready);
    assert_eq!(server.state(), WireSessionState::Ready);
    assert_eq!(
        client.negotiated_capabilities(),
        vec![WireCapability::Ack, WireCapability::Resume]
    );

    // Sequenced push from server -> client
    srv_scope.set(srv_count, 10);
    assert_eq!(cli_scope.get(cli_count), 10);
    assert_eq!(client.last_applied_seq(), 1);

    // Heartbeat sans-I/O check + ping/pong
    assert_eq!(
        client.check_heartbeat(1000, 500, 1500),
        HeartbeatStatus::SendPing
    );
    client.ping(1000);
    assert_eq!(client.last_rtt_ms(), Some(0));
    assert_eq!(client.check_heartbeat(1200, 500, 1500), HeartbeatStatus::Ok);

    // Error frame routing
    server.send_error(
        WireErrorCode::RateLimited,
        "slow down",
        true,
        None,
        Some(1),
        None,
    );
    assert_eq!(proto_errs.borrow().len(), 1);

    // ACK / NACK optimistic settlement callbacks
    let settled = Rc::new(Cell::new(false));
    let reverted = Rc::new(Cell::new(false));
    let s_flag = Rc::clone(&settled);
    let r_flag = Rc::clone(&reverted);
    let tx_ok = client.send_optimistic(
        vec![(String::from("count"), WireValue::Int(20))],
        SettlementCallbacks::new(
            move |apply_server| {
                apply_server();
                s_flag.set(true);
            },
            move || r_flag.set(true),
        ),
    );
    server.ack(
        tx_ok,
        Some(2),
        Some(vec![StatePatch::set(
            "count",
            WireValue::Int(22),
            PatchOrigin::Remote,
            "srv_ack_2",
        )]),
    );
    assert!(settled.get());
    assert!(!reverted.get());
    assert_eq!(cli_scope.get(cli_count), 22);

    let s2 = Rc::new(Cell::new(false));
    let r2 = Rc::new(Cell::new(false));
    let s2_flag = Rc::clone(&s2);
    let r2_flag = Rc::clone(&r2);
    let tx_bad = client.send_optimistic(
        vec![(String::from("count"), WireValue::Int(999))],
        SettlementCallbacks::new(move |_| s2_flag.set(true), move || r2_flag.set(true)),
    );
    server.nack(
        tx_bad,
        WireErrorCode::Conflict,
        Some(String::from("rejected")),
        None,
        Some(false),
        None,
    );
    assert!(!s2.get());
    assert!(r2.get());

    // Gap detection -> resume -> snapshot fallback
    let cb = c_cb.borrow().clone().unwrap();
    cb(&WireFrame::Patch {
        tx_id: String::from("future_5"),
        seq: Some(5),
        patches: vec![StatePatch::set(
            "count",
            WireValue::Int(55),
            PatchOrigin::Remote,
            "future_5",
        )],
        collections: Vec::new(),
        requires_ack: None,
    });
    assert_eq!(*gaps.borrow(), vec![(3, 5)]);

    client.dispose();
    server.dispose();
}

#[test]
fn decode_and_encode_keyed_wire_roundtrip() {
    let scope = Scope::new();
    let count = hydratable(&scope, "count", 7i32);

    let (id, decoded) = crate::decode_keyed_wire(&scope, "count", &WireValue::Int(42))
        .unwrap()
        .expect("key must exist");
    assert_eq!(id, count.id());
    assert_eq!(*decoded.downcast_ref::<i32>().unwrap(), 42);
    assert_eq!(
        crate::encode_keyed_wire(&scope, id, &decoded),
        Some(WireValue::Int(42))
    );
    assert!(
        crate::decode_keyed_wire(&scope, "missing", &WireValue::Int(1))
            .unwrap()
            .is_none()
    );
    assert!(crate::decode_keyed_wire(&scope, "count", &WireValue::Bool(true)).is_err());
}

#[test]
fn wire_v5_nack_collections_and_ack_nack_gap_detection() {
    use crate::{
        CollectionPatch, WireErrorCode, WireFrame, WireFrameAdapter, WireSessionOptions,
        WireSessionRole, WireSessionState, create_wire_session,
    };

    struct CapturingAdapter {
        sent: Rc<RefCell<Vec<WireFrame>>>,
        deliver: Rc<RefCell<Option<Box<dyn Fn(&WireFrame)>>>>,
    }
    impl WireFrameAdapter for CapturingAdapter {
        fn send(&self, frame: &WireFrame) {
            self.sent.borrow_mut().push(frame.clone());
        }
        fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> CleanupFn {
            *self.deliver.borrow_mut() = Some(on_frame);
            Box::new(|| {})
        }
    }

    let nack = WireFrame::Nack {
        tx_id: "cli:1".to_owned(),
        code: WireErrorCode::Conflict,
        reason: Some("rejected".to_owned()),
        seq: Some(9_007_199_254_740_995),
        retryable: Some(false),
        patches: None,
        collections: Some(vec![CollectionPatch::delete(
            "orders",
            WireValue::Int(1),
            PatchOrigin::Remote,
            "srv:n1",
        )]),
    };
    let json = nack.to_json();
    let decoded = WireFrame::from_json(&json).unwrap();
    assert_eq!(decoded, nack);

    // Out-of-order seq on Ack triggers on_gap and transitions to Resuming
    let scope = Scope::new();
    let sent: Rc<RefCell<Vec<WireFrame>>> = Rc::new(RefCell::new(Vec::new()));
    let deliver: Rc<RefCell<Option<Box<dyn Fn(&WireFrame)>>>> = Rc::new(RefCell::new(None));
    let gaps: Rc<RefCell<Vec<(u64, u64)>>> = Rc::new(RefCell::new(Vec::new()));
    let gaps_cb = Rc::clone(&gaps);
    let mut session = create_wire_session(
        &scope,
        CapturingAdapter {
            sent: Rc::clone(&sent),
            deliver: Rc::clone(&deliver),
        },
        WireSessionOptions::new()
            .role(WireSessionRole::Client)
            .auto_handshake(false)
            .initial_seq(10)
            .on_gap(move |expected, received| gaps_cb.borrow_mut().push((expected, received))),
    );
    (deliver.borrow().as_ref().unwrap())(&WireFrame::Ack {
        tx_id: "cli:2".to_owned(),
        seq: Some(15),
        patches: None,
        collections: None,
    });
    assert_eq!(session.state(), WireSessionState::Resuming);
    assert_eq!(*gaps.borrow(), vec![(11, 15)]);
    assert!(matches!(
        sent.borrow().last(),
        Some(WireFrame::Resume { after_seq: 10, .. })
    ));
    session.dispose();
}

#[test]
fn devtools_recorder_ring_buffer_clear_and_dispose() {
    let scope = Scope::new();
    let count = hydratable(&scope, "count", 0i32);
    let doubled = scope.computed(move |ctx| ctx.get(count) * 2);
    let _sub = scope.subscribe(doubled, |_| {});

    let mut recorder = crate::attach_devtools_recorder(&scope, 3);
    scope.set(count, 1);
    scope.set(count, 2);
    let evs = recorder.events();
    assert_eq!(evs.len(), 3);
    assert!(
        evs.iter()
            .any(|e| matches!(e, crate::DevtoolsEvent::Write { key: Some(k), .. } if k == "count"))
    );
    assert!(
        evs.iter()
            .any(|e| matches!(e, crate::DevtoolsEvent::Flush { .. }))
    );

    recorder.clear_events();
    assert_eq!(recorder.events(), Vec::new());

    recorder.dispose();
    scope.set(count, 3);
    assert_eq!(recorder.events(), Vec::new());

    // max_events == 0 records nothing
    let zero = crate::attach_devtools_recorder(&scope, 0);
    scope.set(count, 4);
    assert_eq!(zero.events(), Vec::new());
}

#[cfg(feature = "sync")]
#[test]
fn sync_devtools_recorder_ring_buffer_clear_and_dispose() {
    let scope = zwire_core::SyncScope::new();
    let count = crate::sync_hydratable(&scope, "count", 0i32);
    let doubled = scope.computed(move |ctx| ctx.get(count) * 2);
    let _sub = scope.subscribe(doubled, |_| {});

    let mut recorder = crate::attach_sync_devtools_recorder(&scope, 3);
    scope.set(count, 1);
    scope.set(count, 2);
    let evs = recorder.events();
    assert_eq!(evs.len(), 3);
    assert!(
        evs.iter()
            .any(|e| matches!(e, crate::DevtoolsEvent::Write { key: Some(k), .. } if k == "count"))
    );
    assert!(
        evs.iter()
            .any(|e| matches!(e, crate::DevtoolsEvent::Flush { .. }))
    );

    recorder.clear_events();
    assert_eq!(recorder.events(), Vec::new());

    recorder.dispose();
    scope.set(count, 3);
    assert_eq!(recorder.events(), Vec::new());
}
