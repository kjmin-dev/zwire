//! Integration and concurrency tests for `SyncScope` protocol/companion parity,
//! incremental `TransactionalCollection` / `SyncTransactionalCollection`, and
//! `PureReactiveCollection` / `SyncPureReactiveCollection` query parity.

use core::cmp::Reverse;
use core::future::Future;
use core::pin::pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::thread;

use zwire::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Order {
    id: i64,
    price: i64,
    side: &'static str,
}

impl WireCodec for Order {
    fn to_wire(&self) -> WireValue {
        let mut map = BTreeMap::new();
        map.insert("id".to_owned(), self.id.to_wire());
        map.insert("price".to_owned(), self.price.to_wire());
        WireValue::Object(map)
    }

    fn from_wire(val: &WireValue) -> Result<Self, zwire::protocol::WireError> {
        let obj = val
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
        Ok(Self {
            id,
            price,
            side: "buy",
        })
    }
}

struct PairedFrameAdapter {
    out_listeners: Arc<Mutex<Vec<Arc<dyn Fn(&WireFrame) + Send + Sync>>>>,
    in_listeners: Arc<Mutex<Vec<Arc<dyn Fn(&WireFrame) + Send + Sync>>>>,
    sent: Arc<Mutex<Vec<WireFrame>>>,
}

impl PairedFrameAdapter {
    fn pair() -> (Self, Self) {
        let a_in = Arc::new(Mutex::new(Vec::new()));
        let b_in = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                out_listeners: Arc::clone(&b_in),
                in_listeners: Arc::clone(&a_in),
                sent: Arc::new(Mutex::new(Vec::new())),
            },
            Self {
                out_listeners: a_in,
                in_listeners: b_in,
                sent: Arc::new(Mutex::new(Vec::new())),
            },
        )
    }
}

impl SyncWireFrameAdapter for PairedFrameAdapter {
    fn send(&self, frame: &WireFrame) {
        self.sent.lock().unwrap().push(frame.clone());
        let listeners: Vec<_> = self.out_listeners.lock().unwrap().clone();
        for cb in listeners {
            cb(frame);
        }
    }

    fn subscribe(&self, on_frame: Arc<dyn Fn(&WireFrame) + Send + Sync>) -> SyncCleanupFn {
        self.in_listeners.lock().unwrap().push(on_frame);
        let in_listeners = Arc::clone(&self.in_listeners);
        Box::new(move || {
            in_listeners.lock().unwrap().clear();
        })
    }
}

struct PairedColAdapter {
    out_listeners: Arc<Mutex<Vec<Arc<dyn Fn(&[CollectionPatch]) + Send + Sync>>>>,
    in_listeners: Arc<Mutex<Vec<Arc<dyn Fn(&[CollectionPatch]) + Send + Sync>>>>,
}

impl PairedColAdapter {
    fn pair() -> (Self, Self) {
        let a_in = Arc::new(Mutex::new(Vec::new()));
        let b_in = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                out_listeners: Arc::clone(&b_in),
                in_listeners: Arc::clone(&a_in),
            },
            Self {
                out_listeners: a_in,
                in_listeners: b_in,
            },
        )
    }
}

impl SyncCollectionSyncAdapter for PairedColAdapter {
    fn push(&self, patches: &[CollectionPatch]) {
        let listeners: Vec<_> = self.out_listeners.lock().unwrap().clone();
        for cb in listeners {
            cb(patches);
        }
    }

    fn subscribe(&self, on_remote: Arc<dyn Fn(&[CollectionPatch]) + Send + Sync>) -> SyncCleanupFn {
        self.in_listeners.lock().unwrap().push(on_remote);
        let in_listeners = Arc::clone(&self.in_listeners);
        Box::new(move || {
            in_listeners.lock().unwrap().clear();
        })
    }
}

#[test]
fn sync_collection_sync_bridge_streams_between_sync_scopes() {
    let srv_scope = SyncScope::new();
    let cli_scope = SyncScope::new();
    let srv_col =
        SyncReactiveCollection::new(&srv_scope, |o: &Order| o.id, |a, b| b.price.cmp(&a.price));
    let cli_col = SyncTransactionalCollection::new(
        &cli_scope,
        |o: &Order| o.id,
        |a, b| b.price.cmp(&a.price),
    );
    let (srv_adapter, cli_adapter) = PairedColAdapter::pair();
    let _srv_bridge = create_sync_collection_sync_bridge(
        &srv_scope,
        srv_adapter,
        SyncCollectionSyncBridgeOptions::new().bind_collection("orders", srv_col.clone()),
    );
    let _cli_bridge = create_sync_collection_sync_bridge(
        &cli_scope,
        cli_adapter,
        SyncCollectionSyncBridgeOptions::new().bind_collection("orders", cli_col.clone()),
    );

    srv_scope.batch(|| {
        srv_col.upsert(Order {
            id: 1,
            price: 100,
            side: "buy",
        });
        srv_col.upsert(Order {
            id: 2,
            price: 250,
            side: "buy",
        });
    });

    assert_eq!(cli_col.len(), 2);
    assert_eq!(cli_col.get_top_k(1)[0].id, 2);

    // Optimistic layer on client rebases on incoming server patch
    let mut layer = SyncOptimisticLayer::new(&cli_scope);
    cli_col.optimistic(&mut layer, |rows| {
        rows.update(&1, |o| Order {
            id: o.id,
            price: o.price + 200,
            side: o.side,
        });
    });
    assert_eq!(cli_col.get(&1).unwrap().price, 300);

    srv_col.upsert(Order {
        id: 1,
        price: 120,
        side: "buy",
    });
    assert_eq!(cli_col.get(&1).unwrap().price, 320);

    layer.revert();
    assert_eq!(cli_col.get(&1).unwrap().price, 120);
}

#[test]
fn sync_wire_session_handshake_resume_ack_nack_and_collections() {
    let srv_scope = SyncScope::new();
    let cli_scope = SyncScope::new();

    let srv_bal = sync_hydratable(&srv_scope, "balance", 1_000i64);
    let cli_bal = sync_hydratable(&cli_scope, "balance", 1_000i64);
    let srv_orders =
        SyncReactiveCollection::new(&srv_scope, |o: &Order| o.id, |a, b| b.price.cmp(&a.price));
    let cli_orders =
        SyncReactiveCollection::new(&cli_scope, |o: &Order| o.id, |a, b| b.price.cmp(&a.price));

    let (srv_adapter, cli_adapter) = PairedFrameAdapter::pair();
    let srv = create_sync_wire_session(
        &srv_scope,
        srv_adapter,
        SyncWireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("srv")
            .replay_log(ReplayLog::new(32))
            .bind_collection("orders", srv_orders.clone()),
    );
    let cli = create_sync_wire_session(
        &cli_scope,
        cli_adapter,
        SyncWireSessionOptions::new()
            .role(WireSessionRole::Client)
            .peer_id("cli")
            .bind_collection("orders", cli_orders.clone()),
    );

    assert_eq!(cli.state(), WireSessionState::Ready);
    assert_eq!(srv.state(), WireSessionState::Ready);

    // Server commit flows to client with LSN 1
    srv_scope.set(srv_bal, 1_500);
    assert_eq!(cli_scope.get(cli_bal), 1_500);
    assert_eq!(cli.last_applied_seq(), 1);

    // Collection commit flows with LSN 2
    srv_orders.upsert(Order {
        id: 10,
        price: 500,
        side: "buy",
    });
    assert_eq!(cli_orders.len(), 1);
    assert_eq!(cli.last_applied_seq(), 2);

    // Optimistic layer bound to tx_id settles atomically on ACK
    let mut layer = SyncOptimisticLayer::new(&cli_scope);
    layer.update(cli_bal, |b| b - 200);
    assert_eq!(cli_scope.get(cli_bal), 1_300);
    bind_sync_optimistic_layer(&cli, "tx_ack_1", layer);
    srv.ack(
        "tx_ack_1",
        Some(3),
        Some(vec![StatePatch::set(
            "balance",
            1_300i64.to_wire(),
            PatchOrigin::Remote,
            "srv_ack_1",
        )]),
        None,
    );
    assert_eq!(cli_scope.get(cli_bal), 1_300);
    assert_eq!(cli.last_applied_seq(), 3);

    // NACK reverts bound optimistic layer
    let mut layer2 = SyncOptimisticLayer::new(&cli_scope);
    layer2.update(cli_bal, |b| b - 999);
    assert_eq!(cli_scope.get(cli_bal), 301);
    bind_sync_optimistic_layer(&cli, "tx_nack_1", layer2);
    srv.nack(
        "tx_nack_1",
        WireErrorCode::Conflict,
        None,
        Some(4),
        None,
        None,
    );
    assert_eq!(cli_scope.get(cli_bal), 1_300);
    assert_eq!(cli.last_applied_seq(), 4);

    // Heartbeat ping/pong
    cli.ping(1_000);
    assert_eq!(cli.last_rtt_ms(), Some(0));
    assert_eq!(
        cli.check_heartbeat(1_500, 5_000, 10_000),
        HeartbeatStatus::Ok
    );
}

#[test]
fn thread_sync_bridge_field_deltas_and_sync_map_store() {
    struct CaptureAdapter(Arc<Mutex<Vec<Vec<StatePatch>>>>);
    impl ThreadSyncAdapter for CaptureAdapter {
        fn push(&self, patches: &[StatePatch]) {
            self.0.lock().unwrap().push(patches.to_vec());
        }
        fn subscribe(&self, _receive: Arc<dyn Fn(&[StatePatch]) + Send + Sync>) -> SyncCleanupFn {
            Box::new(|| {})
        }
    }

    let scope = SyncScope::new();
    let mut init = BTreeMap::new();
    init.insert("a".to_owned(), WireValue::Int(1));
    init.insert("b".to_owned(), WireValue::Int(2));
    let obj_atom = sync_hydratable(&scope, "profile", WireValue::Object(init));

    let emitted: Arc<Mutex<Vec<Vec<StatePatch>>>> = Arc::new(Mutex::new(Vec::new()));

    let _bridge = create_thread_sync_bridge_with(
        &scope,
        CaptureAdapter(Arc::clone(&emitted)),
        ThreadSyncBridgeOptions::new().field_deltas(true),
    );

    let mut next = BTreeMap::new();
    next.insert("a".to_owned(), WireValue::Int(1));
    next.insert("b".to_owned(), WireValue::Int(20));
    next.insert("c".to_owned(), WireValue::Int(30));
    scope.set(obj_atom, WireValue::Object(next));

    let batches = emitted.lock().unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0][0].op, PatchOp::Fields);
    assert_eq!(batches[0][0].fields.get("b"), Some(&WireValue::Int(20)));
    assert_eq!(batches[0][0].fields.get("c"), Some(&WireValue::Int(30)));
    assert!(!batches[0][0].fields.contains_key("a"));

    // SyncMapStore + apply_sync_map_store_patch
    let map = SyncMapStore::<String, i64>::from_entries(
        &scope,
        [("a".to_owned(), 1i64), ("b".to_owned(), 2i64)],
    );
    let a_sig = map.field("a".to_owned());
    let b_sig = map.field("b".to_owned());
    let a_hits = Arc::new(AtomicUsize::new(0));
    let a_hits_cb = Arc::clone(&a_hits);
    let _sub_a = scope.subscribe(a_sig, move |_| {
        a_hits_cb.fetch_add(1, Ordering::Relaxed);
    });
    apply_sync_map_store_patch(&map, &batches[0][0]).unwrap();
    assert_eq!(scope.get(b_sig), Some(20));
    assert_eq!(map.get(&"c".to_owned()), Some(30));
    assert_eq!(a_hits.load(Ordering::Relaxed), 0);
}

#[test]
fn sync_lens_and_sync_resource_work_across_threads() {
    #[derive(Clone, PartialEq)]
    struct Profile {
        score: i32,
    }
    struct ScoreLens;
    impl Lens<Profile, i32> for ScoreLens {
        fn view<'a>(&self, source: &'a Profile) -> &'a i32 {
            &source.score
        }
        fn view_mut<'a>(&self, source: &'a mut Profile) -> &'a mut i32 {
            &mut source.score
        }
    }

    let scope = SyncScope::new();
    let atom = scope.atom(Profile { score: 10 });
    let sig = ScoreLens.sync_signal(&scope, atom);
    assert_eq!(scope.get(sig), 10);
    ScoreLens.sync_update(&scope, atom, |s| *s += 5);
    assert_eq!(ScoreLens.sync_with(&scope, atom, |s| *s), 15);
    assert_eq!(scope.get(sig), 15);

    // SyncResource load + mutate + dispose
    let key = scope.atom(1u32);
    let res = SyncResource::<u32, &'static str, u32>::new(&scope, key);
    assert!(res.is_pending());

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let fut = pin!(res.load(async |k| Ok(k * 10)));
    assert_eq!(fut.poll(&mut cx), Poll::Ready(()));
    assert_eq!(res.latest(), Some(10));
    assert!(!res.is_pending());

    res.mutate(42);
    assert_eq!(res.latest(), Some(42));
    res.dispose();
    assert!(scope.get(res.state()).is_disposed());
}

#[test]
fn transactional_and_pure_collections_full_query_parity() {
    let scope = Scope::new();
    let tx = TransactionalCollection::with_filter(
        &scope,
        |o: &Order| o.id,
        |a, b| b.price.cmp(&a.price),
        |o| o.price >= 50,
    );
    let top2 = tx.top_k_signal(2);
    let item1 = tx.get_signal(1);
    let has2 = tx.has_signal(2);
    let len_sig = tx.len_signal();
    let idx_len_sig = tx.indexed_len_signal();
    let sum_sig = tx.aggregate_signal(|rows| rows.iter().map(|r| r.price).sum::<i64>());
    let grp_sig = tx.group_by_signal(|r| r.side);

    tx.edit(|e| {
        e.upsert(Order {
            id: 1,
            price: 100,
            side: "buy",
        });
        e.upsert(Order {
            id: 2,
            price: 20,
            side: "sell",
        });
        e.upsert(Order {
            id: 3,
            price: 200,
            side: "buy",
        });
    });

    assert_eq!(scope.get(len_sig), 3);
    assert_eq!(scope.get(idx_len_sig), 2);
    assert_eq!(
        scope.get(top2).iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![3, 1]
    );
    assert_eq!(scope.get(item1).unwrap().price, 100);
    assert!(scope.get(has2));
    assert_eq!(scope.get(sum_sig), 300);
    assert_eq!(scope.get(grp_sig).get("buy").unwrap().len(), 2);

    tx.clear();
    assert!(tx.is_empty());
    assert_eq!(scope.get(len_sig), 0);

    // PureReactiveCollection query parity
    let pure = PureReactiveCollection::new(&scope, |o: &Order| o.id, |o: &Order| Reverse(o.price));
    let p_range = pure.range_signal(1, 2);
    let p_item = pure.get_signal(2);
    let p_has = pure.has_signal(2);
    let p_len = pure.len_signal();
    let p_sum = pure.aggregate_signal(|rows| rows.iter().map(|r| r.price).sum::<i64>());
    pure.upsert_many([
        Order {
            id: 1,
            price: 10,
            side: "buy",
        },
        Order {
            id: 2,
            price: 30,
            side: "buy",
        },
        Order {
            id: 3,
            price: 20,
            side: "sell",
        },
    ]);
    assert_eq!(
        scope.get(p_range).iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![3, 1]
    );
    assert_eq!(scope.get(p_item).unwrap().price, 30);
    assert!(scope.get(p_has));
    assert_eq!(scope.get(p_len), 3);
    assert_eq!(scope.get(p_sum), 60);
    assert!(pure.update(&1, |o| Order {
        id: o.id,
        price: 50,
        side: o.side
    }));
    assert_eq!(scope.get(p_sum), 100);

    // SyncPureReactiveCollection query parity across threads
    let sscope = SyncScope::new();
    let spure =
        SyncPureReactiveCollection::new(&sscope, |o: &Order| o.id, |o: &Order| Reverse(o.price));
    let sp_len = spure.len_signal();
    let sp_sum = spure.aggregate_signal(|rows| rows.iter().map(|r| r.price).sum::<i64>());
    thread::scope(|s| {
        for t in 0..4i64 {
            let col = &spure;
            s.spawn(move || {
                for i in 0..5i64 {
                    let id = t * 5 + i;
                    col.upsert(Order {
                        id,
                        price: id + 1,
                        side: "buy",
                    });
                }
            });
        }
    });
    assert_eq!(sscope.get(sp_len), 20);
    assert_eq!(sscope.get(sp_sum), 210);
    assert_eq!(spure.get_range(0, 2).len(), 2);
}
