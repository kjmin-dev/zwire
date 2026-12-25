//! Multi-threaded fault-injection and epoch-restart chaos tests for `SyncWireSession`,
//! `SyncTransactionalCollection`, `SyncMapStore`, and `ReplayLog`.

use core::cmp::Ordering;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::collections::BTreeMap;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use zwire::core::SyncCleanupFn;
use zwire::prelude::*;
use zwire::protocol::WireError;

type FrameCb = Arc<dyn Fn(&WireFrame) + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ChaosOrder {
    id: i64,
    price: i64,
}

impl WireCodec for ChaosOrder {
    fn to_wire(&self) -> WireValue {
        let mut map = BTreeMap::new();
        map.insert("id".to_owned(), self.id.to_wire());
        map.insert("price".to_owned(), self.price.to_wire());
        WireValue::Object(map)
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let obj = value
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        let id = i64::from_wire(obj.get("id").ok_or(WireError::MissingField("id"))?)?;
        let price = i64::from_wire(obj.get("price").ok_or(WireError::MissingField("price"))?)?;
        Ok(Self { id, price })
    }
}

struct XorShift64(AtomicU64);

impl XorShift64 {
    const fn new(seed: u64) -> Self {
        Self(AtomicU64::new(seed))
    }

    fn next(&self) -> u64 {
        let mut cur = self.0.load(AtomicOrdering::Relaxed);
        loop {
            let mut x = cur;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            match self.0.compare_exchange_weak(
                cur,
                x,
                AtomicOrdering::Relaxed,
                AtomicOrdering::Relaxed,
            ) {
                Ok(_) => return x,
                Err(actual) => cur = actual,
            }
        }
    }
}

struct ChaosLinkState {
    server_cb: Mutex<Option<FrameCb>>,
    client_cb: Mutex<Option<FrameCb>>,
    held_to_client: Mutex<Vec<WireFrame>>,
    faults_enabled: AtomicBool,
    rng: XorShift64,
}

impl ChaosLinkState {
    fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self {
            server_cb: Mutex::new(None),
            client_cb: Mutex::new(None),
            held_to_client: Mutex::new(Vec::new()),
            faults_enabled: AtomicBool::new(true),
            rng: XorShift64::new(seed),
        })
    }

    fn deliver_to_client(&self, frame: &WireFrame) {
        let cb = self.client_cb.lock().unwrap().clone();
        if let Some(cb) = cb {
            cb(frame);
        }
    }

    fn deliver_to_server(&self, frame: &WireFrame) {
        let cb = self.server_cb.lock().unwrap().clone();
        if let Some(cb) = cb {
            cb(frame);
        }
    }

    fn flush_held(&self) {
        let drained: Vec<WireFrame> = {
            let mut guard = self.held_to_client.lock().unwrap();
            core::mem::take(&mut *guard)
        };
        for frame in drained {
            self.deliver_to_client(&frame);
        }
    }
}

struct ServerChaosAdapter(Arc<ChaosLinkState>);

impl SyncWireFrameAdapter for ServerChaosAdapter {
    fn send(&self, frame: &WireFrame) {
        // Round-trip through canonical RFC-8259 JSON on every frame.
        let decoded = WireFrame::from_json(&frame.to_json()).expect("valid server frame JSON");
        let is_patch = matches!(decoded, WireFrame::Patch { .. });
        if is_patch && self.0.faults_enabled.load(AtomicOrdering::Acquire) {
            let roll = self.0.rng.next() % 100;
            if roll < 18 {
                // Drop packet on the wire; gap detection + resume(afterSeq) must recover it.
                return;
            }
            if roll < 38 {
                // Hold packet for delayed out-of-order delivery.
                self.0.held_to_client.lock().unwrap().push(decoded);
                return;
            }
            self.0.deliver_to_client(&decoded);
            if roll < 52 {
                // Duplicate delivery; idempotent LSN suppression must ignore it.
                self.0.deliver_to_client(&decoded);
            }
            let maybe_delayed = {
                let mut held = self.0.held_to_client.lock().unwrap();
                if held.is_empty() {
                    None
                } else {
                    Some(held.remove(0))
                }
            };
            if let Some(delayed) = maybe_delayed {
                self.0.deliver_to_client(&delayed);
            }
            return;
        }
        self.0.deliver_to_client(&decoded);
    }

    fn subscribe(&self, on_frame: FrameCb) -> SyncCleanupFn {
        *self.0.server_cb.lock().unwrap() = Some(on_frame);
        let state = Arc::clone(&self.0);
        Box::new(move || {
            *state.server_cb.lock().unwrap() = None;
        })
    }
}

struct ClientChaosAdapter(Arc<ChaosLinkState>);

impl SyncWireFrameAdapter for ClientChaosAdapter {
    fn send(&self, frame: &WireFrame) {
        let decoded = WireFrame::from_json(&frame.to_json()).expect("valid client frame JSON");
        self.0.deliver_to_server(&decoded);
    }

    fn subscribe(&self, on_frame: FrameCb) -> SyncCleanupFn {
        *self.0.client_cb.lock().unwrap() = Some(on_frame);
        let state = Arc::clone(&self.0);
        Box::new(move || {
            *state.client_cb.lock().unwrap() = None;
        })
    }
}

fn order_cmp(a: &ChaosOrder, b: &ChaosOrder) -> Ordering {
    b.price.cmp(&a.price).then_with(|| a.id.cmp(&b.id))
}

#[test]
fn sync_wire_session_multithreaded_fault_injection_converges() {
    let srv_scope = SyncScope::new();
    let srv_balance = sync_hydratable(&srv_scope, "balance", 1_000_i64);
    let srv_prefs = SyncMapStore::<&'static str, i64>::new(&srv_scope);
    srv_prefs.set_key("limit", 100);
    srv_prefs.set_key("tier", 1);
    let srv_prefs_wire = sync_hydratable(&srv_scope, "prefs", {
        let mut m = BTreeMap::new();
        m.insert("limit".to_owned(), WireValue::Int(100));
        m.insert("tier".to_owned(), WireValue::Int(1));
        WireValue::Object(m)
    });
    let srv_orders = SyncTransactionalCollection::new(&srv_scope, |o: &ChaosOrder| o.id, order_cmp);

    let mut clients = Vec::new();
    for idx in 0..2_usize {
        let link = ChaosLinkState::new(0x9e37_79b9_7f4a_7c15 ^ ((idx as u64 + 1) * 0x517c_c1b7));
        let cli_scope = SyncScope::new();
        let cli_balance = sync_hydratable(&cli_scope, "balance", 1_000_i64);
        let cli_prefs = sync_hydratable(&cli_scope, "prefs", WireValue::Object(BTreeMap::new()));
        let cli_orders =
            SyncTransactionalCollection::new(&cli_scope, |o: &ChaosOrder| o.id, order_cmp);

        let srv_session = create_sync_wire_session(
            &srv_scope,
            ServerChaosAdapter(Arc::clone(&link)),
            SyncWireSessionOptions::new()
                .role(WireSessionRole::Server)
                .peer_id(format!("srv-{idx}"))
                .session_id(format!("chaos-log-{idx}"))
                .replay_log(ReplayLog::new(256))
                .field_deltas(true)
                .bind_collection("orders", srv_orders.clone()),
        );
        let cli_session = create_sync_wire_session(
            &cli_scope,
            ClientChaosAdapter(Arc::clone(&link)),
            SyncWireSessionOptions::new()
                .role(WireSessionRole::Client)
                .peer_id(format!("cli-{idx}"))
                .field_deltas(true)
                .bind_collection("orders", cli_orders.clone()),
        );
        assert_eq!(cli_session.state(), WireSessionState::Ready);
        clients.push((
            link,
            cli_scope,
            cli_balance,
            cli_prefs,
            cli_orders,
            srv_session,
            cli_session,
        ));
    }

    // 3 concurrent server writer threads mutate atoms, field-delta objects, and transactional rows
    let writers = 3_usize;
    let barrier = Arc::new(Barrier::new(writers));
    let mut handles = Vec::with_capacity(writers);
    for tid in 0..writers {
        let sc = srv_scope.clone();
        let col = srv_orders.clone();
        let prefs = srv_prefs.clone();
        let b = Arc::clone(&barrier);
        let tid_i64 = i64::try_from(tid).expect("small thread index");
        handles.push(thread::spawn(move || {
            b.wait();
            for step in 0..24_i64 {
                let row_id = tid_i64 * 100 + (step % 8);
                sc.batch(|| {
                    sc.update(srv_balance, |v| v + 1);
                    if step % 3 == 0 {
                        prefs.set_key("limit", 100 + step + tid_i64 * 10);
                        let mut map = BTreeMap::new();
                        map.insert(
                            "limit".to_owned(),
                            WireValue::Int(100 + step + tid_i64 * 10),
                        );
                        map.insert("tier".to_owned(), WireValue::Int(tid_i64 + 1));
                        sc.set(srv_prefs_wire, WireValue::Object(map));
                    }
                    if step % 5 == 4 {
                        col.edit(|rows| {
                            rows.delete(&row_id);
                        });
                    } else {
                        col.edit(|rows| {
                            rows.upsert(ChaosOrder {
                                id: row_id,
                                price: 200 + step * 7 + tid_i64,
                            });
                        });
                    }
                });
            }
        }));
    }

    for h in handles {
        h.join().expect("server writer thread panicked");
    }

    // Stop injecting faults, flush held frames, and ensure both clients catch up completely.
    for (link, _, _, _, _, _, cli_session) in &clients {
        link.faults_enabled.store(false, AtomicOrdering::Release);
        link.flush_held();
        cli_session.resume(None);
    }

    // Exercise client optimistic transactions settled with ack and rejected with nack_with_collections
    for (idx, (_, cli_scope, cli_balance, _, cli_orders, srv_session, cli_session)) in
        clients.iter().enumerate()
    {
        let settled_before = cli_scope.get(*cli_balance);
        let mut opt_reject = SyncOptimisticLayer::new(cli_scope);
        opt_reject.update(*cli_balance, |v| v - 500);
        cli_orders.optimistic(&mut opt_reject, |rows| {
            rows.upsert(ChaosOrder {
                id: 9_999,
                price: 99_999,
            });
        });
        let tx_reject = format!("cli_{idx}_rej");
        bind_sync_optimistic_layer(cli_session, tx_reject.clone(), opt_reject);
        srv_session.nack_with_collections(
            tx_reject,
            WireErrorCode::Conflict,
            Some("rejected under chaos".to_owned()),
            None,
            Some(false),
            None,
            None,
        );
        assert_eq!(cli_scope.get(*cli_balance), settled_before);
        assert!(cli_orders.get(&9_999).is_none());

        let mut opt_ok = SyncOptimisticLayer::new(cli_scope);
        opt_ok.update(*cli_balance, |v| v + 10);
        let tx_ok = format!("cli_{idx}_ok");
        bind_sync_optimistic_layer(cli_session, tx_ok.clone(), opt_ok);
        srv_session.ack(
            tx_ok,
            None,
            Some(vec![StatePatch::set(
                "balance",
                WireValue::Int(settled_before),
                PatchOrigin::Remote,
                format!("srv_ack_restore_{idx}"),
            )]),
            None,
        );
        assert_eq!(cli_scope.get(*cli_balance), settled_before);
    }

    // Verify exact committed state & Top-20 collection convergence between server and every client.
    let expected_state = sync_dehydrate(&srv_scope);
    let expected_top = srv_orders.get_top_k(20);
    for (idx, (_, cli_scope, _, _, cli_orders, mut srv_session, mut cli_session)) in
        clients.into_iter().enumerate()
    {
        assert_eq!(
            cli_session.state(),
            WireSessionState::Ready,
            "client {idx} should be Ready"
        );
        assert_eq!(
            sync_dehydrate(&cli_scope),
            expected_state,
            "client {idx} committed state diverged"
        );
        assert_eq!(
            cli_orders.get_top_k(20),
            expected_top,
            "client {idx} Top-20 collection diverged"
        );
        cli_session.dispose();
        srv_session.dispose();
    }
}

#[test]
fn sync_wire_session_epoch_restart_rebases_active_client_layers() {
    let link = ChaosLinkState::new(0x1234_5678_9abc_def0);
    link.faults_enabled.store(false, AtomicOrdering::Release);

    let cli_scope = SyncScope::new();
    let cli_balance = sync_hydratable(&cli_scope, "balance", 1_000_i64);
    let cli_orders = SyncTransactionalCollection::new(&cli_scope, |o: &ChaosOrder| o.id, order_cmp);

    // Epoch 1 starts above 2^53 - 1 so all LSNs exercise 64-bit string encoding on the wire.
    let high_base = (1_u64 << 54) + 10;
    let srv_scope_1 = SyncScope::new();
    let srv_bal_1 = sync_hydratable(&srv_scope_1, "balance", 1_000_i64);
    let srv_orders_1 =
        SyncTransactionalCollection::new(&srv_scope_1, |o: &ChaosOrder| o.id, order_cmp);

    let mut srv_session_1 = create_sync_wire_session(
        &srv_scope_1,
        ServerChaosAdapter(Arc::clone(&link)),
        SyncWireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("srv-auth")
            .session_id("epoch-1")
            .replay_log(ReplayLog::with_initial_seq(16, high_base))
            .bind_collection("orders", srv_orders_1.clone()),
    );
    let mut cli_session = create_sync_wire_session(
        &cli_scope,
        ClientChaosAdapter(Arc::clone(&link)),
        SyncWireSessionOptions::new()
            .role(WireSessionRole::Client)
            .peer_id("cli-1")
            .bind_collection("orders", cli_orders.clone()),
    );

    assert_eq!(cli_session.state(), WireSessionState::Ready);
    assert_eq!(cli_session.last_applied_seq(), high_base);

    srv_scope_1.batch(|| {
        srv_scope_1.set(srv_bal_1, 1_400);
        srv_orders_1.edit(|rows| {
            rows.upsert(ChaosOrder { id: 1, price: 120 });
        });
    });
    assert_eq!(cli_scope.get(cli_balance), 1_400);
    assert_eq!(cli_session.last_applied_seq(), high_base + 1);

    // Client holds an active optimistic layer when the server restarts with a new ReplayLog.
    let mut hold = SyncOptimisticLayer::new(&cli_scope);
    hold.update(cli_balance, |b| b - 125);
    assert_eq!(cli_scope.get(cli_balance), 1_275);

    srv_session_1.dispose();

    // Epoch 2 starts from a clean scope and ReplayLog at seq = 0 with a new session_id.
    let srv_scope_2 = SyncScope::new();
    let _srv_bal_2 = sync_hydratable(&srv_scope_2, "balance", 2_200_i64);
    let srv_orders_2 =
        SyncTransactionalCollection::new(&srv_scope_2, |o: &ChaosOrder| o.id, order_cmp);
    srv_orders_2.edit(|rows| {
        rows.upsert(ChaosOrder { id: 42, price: 700 });
    });

    let mut srv_session_2 = create_sync_wire_session(
        &srv_scope_2,
        ServerChaosAdapter(Arc::clone(&link)),
        SyncWireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("srv-auth")
            .session_id("epoch-2")
            .replay_log(ReplayLog::new(16))
            .bind_collection("orders", srv_orders_2),
    );

    // Client reconnects with its stale high 64-bit seq -> foreign log triggers snapshot recovery.
    cli_session.handshake(Some(cli_session.last_applied_seq()));
    assert_eq!(cli_session.state(), WireSessionState::Ready);
    assert_eq!(cli_session.last_applied_seq(), 0);
    // In-flight optimistic layer survives restart and rebases onto the new snapshot (2200 - 125).
    assert_eq!(cli_scope.get(cli_balance), 2_075);
    assert_eq!(
        cli_orders.get_top_k(5),
        vec![ChaosOrder { id: 42, price: 700 }]
    );

    // Settle or revert cleanly after recovery.
    hold.revert();
    assert_eq!(cli_scope.get(cli_balance), 2_200);
    assert_eq!(sync_dehydrate(&cli_scope), sync_dehydrate(&srv_scope_2));

    cli_session.dispose();
    srv_session_2.dispose();
}
