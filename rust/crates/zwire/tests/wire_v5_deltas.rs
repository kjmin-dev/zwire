//! Integration tests for Wire Protocol v5 (#64) and Tombstone / Field Delta / `CollectionPatch`
//! incremental sync (#65) across `zwire-protocol`, `zwire-tx`, `zwire::store`, and
//! `ReactiveCollection` / `SyncReactiveCollection` / `TransactionalCollection`.

use core::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use zwire::prelude::*;

type FrameCb = Rc<dyn Fn(&WireFrame)>;

#[derive(Clone, Default)]
struct PairEndpoint {
    local_cb: Rc<RefCell<Option<FrameCb>>>,
    peer_cb: Rc<RefCell<Option<FrameCb>>>,
}

impl WireFrameAdapter for PairEndpoint {
    fn send(&self, frame: &WireFrame) {
        let round = WireFrame::from_json(&frame.to_json()).expect("valid v5 frame JSON");
        let cb = self.peer_cb.borrow().clone();
        if let Some(f) = cb {
            f(&round);
        }
    }

    fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> zwire::core::CleanupFn {
        *self.local_cb.borrow_mut() = Some(Rc::from(on_frame));
        let slot = Rc::clone(&self.local_cb);
        Box::new(move || {
            *slot.borrow_mut() = None;
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OrderRow {
    id: i64,
    price: i64,
}

impl WireCodec for OrderRow {
    fn to_wire(&self) -> WireValue {
        WireValue::object([
            ("id", WireValue::Int(self.id)),
            ("price", WireValue::Int(self.price)),
        ])
    }

    fn from_wire(value: &WireValue) -> Result<Self, zwire::protocol::WireError> {
        let obj = value
            .as_object()
            .ok_or(zwire::protocol::WireError::TypeMismatch { expected: "Object" })?;
        let id = i64::from_wire(
            obj.get("id")
                .ok_or(zwire::protocol::WireError::MissingField("id"))?,
        )?;
        let price = i64::from_wire(
            obj.get("price")
                .ok_or(zwire::protocol::WireError::MissingField("price"))?,
        )?;
        Ok(Self { id, price })
    }
}

#[test]
fn bind_optimistic_layer_settles_on_ack_and_reverts_on_nack() {
    let c_cb: Rc<RefCell<Option<FrameCb>>> = Rc::new(RefCell::new(None));
    let s_cb: Rc<RefCell<Option<FrameCb>>> = Rc::new(RefCell::new(None));
    let client_ep = PairEndpoint {
        local_cb: Rc::clone(&c_cb),
        peer_cb: Rc::clone(&s_cb),
    };
    let server_ep = PairEndpoint {
        local_cb: Rc::clone(&s_cb),
        peer_cb: Rc::clone(&c_cb),
    };

    let srv_scope = Scope::new();
    let cli_scope = Scope::new();
    let cli_balance = hydratable(&cli_scope, "balance", 1_000_i64);

    let mut server = create_wire_session(
        &srv_scope,
        server_ep,
        WireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("srv"),
    );
    let mut client = create_wire_session(
        &cli_scope,
        client_ep,
        WireSessionOptions::new()
            .role(WireSessionRole::Client)
            .peer_id("cli"),
    );

    // 1. ACK atomically settles OptimisticLayer with authoritative balance
    let mut layer1 = OptimisticLayer::new(&cli_scope);
    layer1.update(cli_balance, |b| b - 150);
    assert_eq!(cli_scope.get(cli_balance), 850);
    bind_optimistic_layer(&client, "tx_ack_1", layer1);
    server.ack(
        "tx_ack_1",
        Some(1),
        Some(vec![StatePatch::set(
            "balance",
            WireValue::Int(840),
            PatchOrigin::Remote,
            "srv_1",
        )]),
    );
    assert_eq!(cli_scope.get(cli_balance), 840);

    // 2. NACK reverts OptimisticLayer cleanly
    let mut layer2 = OptimisticLayer::new(&cli_scope);
    layer2.update(cli_balance, |b| b - 500);
    assert_eq!(cli_scope.get(cli_balance), 340);
    bind_optimistic_layer(&client, "tx_nack_2", layer2);
    server.nack(
        "tx_nack_2",
        WireErrorCode::Conflict,
        Some(String::from("insufficient balance")),
        None,
        Some(false),
        None,
    );
    assert_eq!(cli_scope.get(cli_balance), 840);

    client.dispose();
    server.dispose();
}

#[test]
fn tombstone_vs_null_field_deltas_and_collection_patch_streaming() {
    let c_cb: Rc<RefCell<Option<FrameCb>>> = Rc::new(RefCell::new(None));
    let s_cb: Rc<RefCell<Option<FrameCb>>> = Rc::new(RefCell::new(None));
    let client_ep = PairEndpoint {
        local_cb: Rc::clone(&c_cb),
        peer_cb: Rc::clone(&s_cb),
    };
    let server_ep = PairEndpoint {
        local_cb: Rc::clone(&s_cb),
        peer_cb: Rc::clone(&c_cb),
    };

    let srv_scope = Scope::new();
    let cli_scope = Scope::new();

    let srv_nullable = hydratable(&srv_scope, "nullable", Some(String::from("ok")));
    let cli_nullable = hydratable(&cli_scope, "nullable", Some(String::from("ok")));
    let _srv_session = hydratable(&srv_scope, "session", String::from("s1"));
    let _cli_session = hydratable(&cli_scope, "session", String::from("s1"));

    let mut init_profile = BTreeMap::new();
    init_profile.insert(String::from("name"), WireValue::String(String::from("Ada")));
    init_profile.insert(String::from("score"), WireValue::Int(10));
    init_profile.insert(String::from("bio"), WireValue::String(String::from("old")));
    let srv_profile = hydratable(
        &srv_scope,
        "profile",
        WireValue::Object(init_profile.clone()),
    );
    let cli_profile = hydratable(&cli_scope, "profile", WireValue::Object(init_profile));

    let srv_orders = ReactiveCollection::new(
        &srv_scope,
        |o: &OrderRow| o.id,
        |a, b| b.price.cmp(&a.price),
    );
    let cli_orders = TransactionalCollection::new(
        &cli_scope,
        |o: &OrderRow| o.id,
        |a, b| b.price.cmp(&a.price),
    );

    let deleted_keys: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let del_ref = Rc::clone(&deleted_keys);

    let mut server = create_wire_session(
        &srv_scope,
        server_ep,
        WireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("srv")
            .replay_log(ReplayLog::new(16))
            .bind_collection("orders", srv_orders.clone()),
    );
    let mut client = create_wire_session(
        &cli_scope,
        client_ep,
        WireSessionOptions::new()
            .role(WireSessionRole::Client)
            .peer_id("cli")
            .bind_collection("orders", cli_orders.clone())
            .on_delete(move |k| del_ref.borrow_mut().push(String::from(k))),
    );

    // 1. null stays present in dehydrate(), tombstone delete removes it
    srv_scope.set(srv_nullable, None);
    assert_eq!(cli_scope.get(cli_nullable), None);
    assert_eq!(
        dehydrate(&cli_scope).get("nullable"),
        Some(&WireValue::Null)
    );

    server.delete_key("session");
    assert_eq!(*deleted_keys.borrow(), vec![String::from("session")]);
    assert!(!dehydrate(&cli_scope).contains_key("session"));

    // 2. Field-level delta updates only modified/deleted fields
    let mut next_profile = BTreeMap::new();
    next_profile.insert(String::from("name"), WireValue::String(String::from("Ada")));
    next_profile.insert(String::from("score"), WireValue::Int(99));
    srv_scope.set(srv_profile, WireValue::Object(next_profile));

    let got_profile = cli_scope.get(cli_profile);
    let obj = got_profile.as_object().unwrap();
    assert_eq!(obj.get("score"), Some(&WireValue::Int(99)));
    assert_eq!(
        obj.get("name"),
        Some(&WireValue::String(String::from("Ada")))
    );
    assert!(!obj.contains_key("bio"));

    // 3. CollectionPatch streaming: ReactiveCollection -> TransactionalCollection with optimistic rebase
    let mut opt = OptimisticLayer::new(&cli_scope);
    cli_orders.optimistic(&mut opt, |e| e.upsert(OrderRow { id: 99, price: 500 }));
    assert_eq!(
        cli_orders
            .get_range(0, 10)
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![99]
    );

    srv_scope.batch(|| {
        srv_orders.upsert(OrderRow { id: 1, price: 100 });
        srv_orders.upsert(OrderRow { id: 2, price: 250 });
        srv_orders.upsert(OrderRow { id: 3, price: 50 });
        srv_orders.delete(&3);
    });
    assert_eq!(
        cli_orders
            .get_range(0, 10)
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![99, 2, 1]
    );
    opt.revert();
    assert_eq!(
        cli_orders
            .get_range(0, 10)
            .into_iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![2, 1]
    );

    // 4. MapStore apply_map_store_patch updates touched fields without waking untouched fields
    let map = MapStore::from_entries(
        &cli_scope,
        [(String::from("a"), 1_i64), (String::from("b"), 2_i64)],
    );
    let untouched = Rc::new(Cell::new(0usize));
    let u_ref = Rc::clone(&untouched);
    let _sub = cli_scope.subscribe(map.field(String::from("a")), move |_| {
        u_ref.set(u_ref.get() + 1);
    });
    let mut f = BTreeMap::new();
    f.insert(String::from("b"), WireValue::Int(20));
    let patch = StatePatch::fields("map", f, Vec::new(), PatchOrigin::Remote, "m1");
    apply_map_store_patch(&map, &patch).unwrap();
    assert_eq!(map.get(&String::from("b")), Some(20));
    assert_eq!(untouched.get(), 0, "untouched MapStore field must not fire");

    client.dispose();
    server.dispose();
}
