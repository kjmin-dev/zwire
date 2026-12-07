//! Zero-dependency Rust peer for the `examples/rust-ts-sync` cross-language demo.
//!
//! Communicates with `examples/rust-ts-sync/run.ts` over line-delimited JSON on stdin/stdout
//! using `zwire`'s native `dehydrate_json`, `SyncBridge`, `WireSession` (v5), and `ReactiveCollection`.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::rc::Rc;

use zwire::prelude::*;
use zwire::protocol::WireError;

type RemoteListener = Rc<dyn Fn(&[StatePatch])>;
type FrameListener = Rc<dyn Fn(&WireFrame)>;

struct StdoutSyncAdapter {
    remote_listener: Rc<RefCell<Option<RemoteListener>>>,
}

impl SyncAdapter for StdoutSyncAdapter {
    fn push(&self, patches: &[StatePatch]) {
        let json = StatePatch::slice_to_json(patches);
        println!("PATCH:{json}");
        let _ = io::stdout().flush();
    }

    fn subscribe(&self, on_remote_patches: Box<dyn Fn(&[StatePatch])>) -> Box<dyn FnOnce()> {
        *self.remote_listener.borrow_mut() = Some(Rc::from(on_remote_patches));
        let slot = Rc::clone(&self.remote_listener);
        Box::new(move || {
            *slot.borrow_mut() = None;
        })
    }
}

struct StdoutFrameAdapter {
    listener: Rc<RefCell<Option<FrameListener>>>,
}

impl WireFrameAdapter for StdoutFrameAdapter {
    fn send(&self, frame: &WireFrame) {
        println!("V5:{}", frame.to_json());
        let _ = io::stdout().flush();
    }

    fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> Box<dyn FnOnce()> {
        *self.listener.borrow_mut() = Some(Rc::from(on_frame));
        let slot = Rc::clone(&self.listener);
        Box::new(move || {
            *slot.borrow_mut() = None;
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
struct V5Order {
    id: String,
    price: i64,
}

impl WireCodec for V5Order {
    fn to_wire(&self) -> WireValue {
        let mut m = BTreeMap::new();
        m.insert("id".to_owned(), WireValue::String(self.id.clone()));
        m.insert("price".to_owned(), WireValue::Int(self.price));
        WireValue::Object(m)
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let obj = value
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        let id = obj
            .get("id")
            .and_then(WireValue::as_str)
            .ok_or(WireError::MissingField("id"))?
            .to_owned();
        let price = obj
            .get("price")
            .and_then(WireValue::as_i64)
            .ok_or(WireError::MissingField("price"))?;
        Ok(Self { id, price })
    }
}

fn main() {
    let scope = Scope::new();

    // 1. Keyed committed server state (including a u64 above JS Number.MAX_SAFE_INTEGER)
    let balance = hydratable(&scope, "balance", 1_000_i64);
    let sequence = hydratable(&scope, "sequence", 9_007_199_254_740_995_u64);
    let top_bid = hydratable(&scope, "top_bid", 0_i64);
    let note = hydratable(&scope, "note", String::from("initial"));

    // 2. Reactive Top-K orderbook bridged to a keyed wire atom
    let book = ReactiveCollection::with_filter(
        &scope,
        |o: &(u64, i64, bool)| o.0,
        |a, b| b.1.cmp(&a.1),
        |o| o.2,
    );
    book.upsert_many([(1, 100, true), (2, 110, true), (3, 95, false)]);
    let best = book.top_k_signal(2);
    let initial_best = scope.with(best, |rows| rows.first().map_or(0, |r| r.1));
    scope.set(top_bid, initial_best);

    // Send initial dehydrated snapshot to TypeScript client
    let snapshot = dehydrate_json(&scope);
    println!("HYDRATE:{snapshot}");
    let _ = io::stdout().flush();

    // 3. Attach SyncBridge for incremental bidirectional StatePatch[] sync
    let remote_listener: Rc<RefCell<Option<RemoteListener>>> = Rc::new(RefCell::new(None));
    let mut bridge = create_sync_bridge(
        &scope,
        StdoutSyncAdapter {
            remote_listener: Rc::clone(&remote_listener),
        },
        SyncBridgeOptions::default(),
    );

    // 4. Process commands from the TypeScript client over stdin
    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();
    while let Some(line) = lines.next() {
        let line = line.expect("stdin read failed");
        if line == "CMD:SERVER_PUSH" {
            // Authoritative deposit (+500) + new highest bid (125) coalesced in a single batch
            scope.batch(|| {
                scope.set(balance, 1_500_i64);
                scope.set(sequence, 9_007_199_254_740_996_u64);
                book.upsert((4, 125, true));
                let next_best = scope.with(best, |rows| rows.first().map_or(0, |r| r.1));
                scope.set(top_bid, next_best);
            });
        } else if let Some(patch_json) = line.strip_prefix("CLIENT_PATCH:") {
            let patches = StatePatch::vec_from_json(patch_json).expect("valid client StatePatch[]");
            let listener = remote_listener.borrow().as_ref().cloned();
            if let Some(cb) = listener {
                cb(&patches);
            }
            let current_balance = scope.get(balance);
            let current_note = scope.get(note);
            println!("ACK:balance={current_balance},note={current_note}");
            let _ = io::stdout().flush();
        } else if line == "CMD:START_V5" {
            run_v5_phase(&mut lines);
            break;
        } else if line == "CMD:QUIT" {
            break;
        }
    }

    bridge.dispose();
}

fn run_v5_phase(lines: &mut io::Lines<io::StdinLock<'_>>) {
    let scope = Scope::new();
    let balance = hydratable(&scope, "balance", 1_000_i64);
    let token = hydratable(&scope, "token", String::from("secret-1"));
    let nullable = hydratable(&scope, "nullable", WireValue::String("keep".to_owned()));
    let mut init_prefs = BTreeMap::new();
    init_prefs.insert("theme".to_owned(), WireValue::String("light".to_owned()));
    init_prefs.insert("lang".to_owned(), WireValue::String("en".to_owned()));
    let prefs = hydratable(&scope, "prefs", WireValue::Object(init_prefs));

    let orders = ReactiveCollection::new(
        &scope,
        |o: &V5Order| o.id.clone(),
        |a, b| b.price.cmp(&a.price),
    );

    let frame_listener: Rc<RefCell<Option<FrameListener>>> = Rc::new(RefCell::new(None));
    let mut session = create_wire_session(
        &scope,
        StdoutFrameAdapter {
            listener: Rc::clone(&frame_listener),
        },
        WireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("rust-v5-demo")
            .replay_log(ReplayLog::new(32))
            .field_deltas(true)
            .bind_collection("orders", orders.clone()),
    );

    println!("V5_READY");
    let _ = io::stdout().flush();

    for line in lines.by_ref() {
        let line = line.expect("stdin read failed in v5 phase");
        if let Some(frame_json) = line.strip_prefix("V5:") {
            let frame = WireFrame::from_json(frame_json).expect("valid v5 WireFrame");
            let listener = frame_listener.borrow().as_ref().cloned();
            if let Some(cb) = listener {
                cb(&frame);
            }
        } else if line == "V5_CMD:EMIT_GAP_PAIR" {
            // Emit two sequenced frames so TS can drop seq 1 and test resume(afterSeq)
            scope.set(balance, 1_100_i64);
            scope.set(balance, 1_200_i64);
        } else if let Some(tx_id) = line.strip_prefix("V5_CMD:ACK_TX:") {
            session.ack(
                tx_id,
                None,
                Some(vec![StatePatch::set(
                    "balance",
                    WireValue::Int(1_350),
                    PatchOrigin::Remote,
                    "srv_ack_1",
                )]),
            );
        } else if let Some(tx_id) = line.strip_prefix("V5_CMD:NACK_TX:") {
            session.nack(
                tx_id,
                WireErrorCode::Conflict,
                Some("stale balance".to_owned()),
                None,
                Some(false),
                None,
            );
        } else if line == "V5_CMD:TOMBSTONE_AND_NULL" {
            scope.set(nullable, WireValue::Null);
            let _ = scope.get(token);
            session.delete_key("token");
        } else if line == "V5_CMD:FIELD_DELTA" {
            let mut next_prefs = BTreeMap::new();
            next_prefs.insert("theme".to_owned(), WireValue::String("dark".to_owned()));
            next_prefs.insert("lang".to_owned(), WireValue::String("en".to_owned()));
            scope.set(prefs, WireValue::Object(next_prefs));
        } else if line == "V5_CMD:COLLECTION_UPSERT_DELETE" {
            scope.batch(|| {
                orders.upsert(V5Order {
                    id: "o1".to_owned(),
                    price: 100,
                });
                orders.upsert(V5Order {
                    id: "o2".to_owned(),
                    price: 120,
                });
                orders.delete(&"o1".to_owned());
            });
        } else if line == "CMD:QUIT" {
            break;
        }
    }

    session.dispose();
}
