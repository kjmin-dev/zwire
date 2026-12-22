//! Recovery of v5 sessions: panicking observers, frames that fail to apply, and a randomized
//! client/server simulation with restarts.

use core::cell::{Cell, RefCell};
use core::panic::AssertUnwindSafe;
use std::collections::{BTreeMap, VecDeque};
use std::panic::catch_unwind;
use std::rc::Rc;

use zwire::prelude::*;

type OnFrame = Rc<dyn Fn(&WireFrame)>;

/// One end of a link: queues what the session sends, hands it what arrives.
#[derive(Clone, Default)]
struct End {
    sent: Rc<RefCell<VecDeque<WireFrame>>>,
    on_frame: Rc<RefCell<Option<OnFrame>>>,
}

impl WireFrameAdapter for End {
    fn send(&self, frame: &WireFrame) {
        let frame = WireFrame::from_json(&frame.to_json()).unwrap();
        self.sent.borrow_mut().push_back(frame);
    }
    fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> zwire::core::CleanupFn {
        *self.on_frame.borrow_mut() = Some(Rc::from(on_frame));
        Box::new(|| {})
    }
}

impl End {
    fn deliver(&self, frame: &WireFrame) {
        let on_frame = self.on_frame.borrow().clone().unwrap();
        on_frame(frame);
    }
    /// Delivers and returns the message of the panic that reached the transport.
    fn try_deliver(&self, frame: &WireFrame) -> Option<String> {
        catch_unwind(AssertUnwindSafe(|| self.deliver(frame)))
            .err()
            .map(|p| (*p.downcast_ref::<&str>().unwrap()).to_owned())
    }
}

fn set(seq: u64, key: &str, value: i64) -> WireFrame {
    let tx_id = format!("srv:{seq}");
    WireFrame::Patch {
        seq: Some(seq),
        patches: vec![StatePatch::set(
            key,
            WireValue::Int(value),
            PatchOrigin::Remote,
            tx_id.clone(),
        )],
        tx_id,
        collections: Vec::new(),
        requires_ack: None,
    }
}

fn layer_callbacks(layer: OptimisticLayer) -> SettlementCallbacks {
    let settled = Rc::new(RefCell::new(layer));
    let reverted = Rc::clone(&settled);
    SettlementCallbacks::new(
        move |apply| settled.borrow_mut().settle_with(apply),
        move || reverted.borrow_mut().revert(),
    )
}

fn client() -> WireSessionOptions {
    WireSessionOptions::new()
        .peer_id("cli")
        .auto_handshake(false)
}

#[test]
fn a_panicking_observer_does_not_stall_the_stream() {
    let scope = Scope::new();
    let x = hydratable(&scope, "x", 0_i64);
    let y = hydratable(&scope, "y", 0_i64);
    let end = End::default();
    let session = create_wire_session(
        &scope,
        end.clone(),
        client()
            .on_gap(|_, _| panic!("gap bug"))
            .on_delete(|_| panic!("delete bug")),
    );
    let _sub = scope.subscribe(x, |_| panic!("render bug"));

    assert_eq!(end.try_deliver(&set(1, "x", 1)).unwrap(), "render bug");
    assert_eq!(session.last_applied_seq(), 1);
    assert_eq!(end.try_deliver(&set(2, "y", 2)), None);
    // A snapshot commits as well.
    let snapshot = WireFrame::Snapshot {
        seq: 5,
        state: BTreeMap::from([("x".to_owned(), WireValue::Int(5))]),
        collections: BTreeMap::new(),
    };
    assert_eq!(end.try_deliver(&snapshot).unwrap(), "render bug");
    assert_eq!(session.last_applied_seq(), 5);

    // Recovery starts even if `on_gap` panics, and buffered frames drain past the observer.
    assert_eq!(end.try_deliver(&set(7, "y", 7)).unwrap(), "gap bug");
    assert!(matches!(
        end.sent.borrow().back(),
        Some(WireFrame::Resume { after_seq: 5, .. })
    ));
    assert_eq!(end.try_deliver(&set(6, "x", 6)).unwrap(), "render bug");
    assert_eq!((scope.get(x), scope.get(y)), (6, 7));
    assert_eq!(
        (session.last_applied_seq(), session.state()),
        (7, WireSessionState::Ready)
    );

    let mut delete = set(8, "y", 0);
    if let WireFrame::Patch { patches, .. } = &mut delete {
        *patches = vec![StatePatch::delete("y", PatchOrigin::Remote, "srv:8")];
    }
    assert_eq!(end.try_deliver(&delete).unwrap(), "delete bug");
    assert_eq!(session.last_applied_seq(), 8);

    // An ack settles its layer and moves on.
    let mut layer = OptimisticLayer::new(&scope);
    layer.update(y, |v| v + 1);
    let tx_id = session.send_optimistic(
        vec![("x".to_owned(), WireValue::Int(50))],
        layer_callbacks(layer),
    );
    let ack = WireFrame::Ack {
        tx_id,
        seq: Some(9),
        patches: None,
        collections: None,
    };
    assert_eq!(end.try_deliver(&ack).unwrap(), "render bug");
    assert_eq!((scope.get(x), scope.get(y)), (50, 7));
    assert_eq!(session.last_applied_seq(), 9);
}

#[test]
fn a_frame_that_fails_to_apply_is_requested_again() {
    #[derive(Clone)]
    struct Rows {
        broken: Rc<Cell<bool>>,
        applied: Rc<Cell<usize>>,
    }
    impl CollectionBridgeTarget for Rows {
        fn apply_patch(&self, _: &CollectionPatch) -> Result<(), zwire::protocol::WireError> {
            assert!(!self.broken.get(), "bad row");
            self.applied.update(|n| n + 1);
            Ok(())
        }
        fn replace_snapshot(&self, _: &[WireValue]) -> Result<(), zwire::protocol::WireError> {
            Ok(())
        }
        fn snapshot_wire(&self) -> Vec<WireValue> {
            Vec::new()
        }
        fn subscribe_changes(
            &self,
            _: Rc<dyn Fn(&[CollectionWireDelta])>,
        ) -> zwire::core::CleanupFn {
            Box::new(|| {})
        }
    }
    let row = |seq: u64| {
        let tx_id = format!("srv:{seq}");
        WireFrame::Patch {
            seq: Some(seq),
            patches: Vec::new(),
            collections: vec![CollectionPatch::clear(
                "rows",
                PatchOrigin::Remote,
                tx_id.clone(),
            )],
            tx_id,
            requires_ack: None,
        }
    };
    let rows = Rows {
        broken: Rc::new(Cell::new(true)),
        applied: Rc::default(),
    };
    let scope = Scope::new();
    let end = End::default();
    let session = create_wire_session(
        &scope,
        end.clone(),
        client().bind_collection("rows", rows.clone()),
    );
    assert_eq!(end.try_deliver(&row(1)).unwrap(), "bad row");
    assert_eq!(session.last_applied_seq(), 0);
    rows.broken.set(false);
    end.deliver(&row(2));
    assert!(matches!(
        end.sent.borrow().back(),
        Some(WireFrame::Resume { after_seq: 0, .. })
    ));
    end.deliver(&row(1));
    assert_eq!((session.last_applied_seq(), rows.applied.get()), (2, 2));
}

#[cfg(feature = "sync")]
#[test]
fn a_sync_session_survives_panics_and_keeps_every_part_of_a_transaction() {
    use std::sync::{Arc, Mutex};

    type SyncOnFrame = Arc<dyn Fn(&WireFrame) + Send + Sync>;
    #[derive(Clone, Default)]
    struct SyncEnd(Arc<Mutex<Option<SyncOnFrame>>>);
    impl SyncWireFrameAdapter for SyncEnd {
        fn send(&self, _: &WireFrame) {}
        fn subscribe(&self, on_frame: SyncOnFrame) -> SyncCleanupFn {
            *self.0.lock().unwrap() = Some(on_frame);
            Box::new(|| {})
        }
    }

    let scope = SyncScope::new();
    let x = sync_hydratable(&scope, "x", 0_i64);
    let p = sync_hydratable(&scope, "p", WireValue::Object(BTreeMap::new()));
    let ids = SyncReactiveCollection::new(&scope, |id: &i64| *id, i64::cmp);
    let end = SyncEnd::default();
    let session = create_sync_wire_session(
        &scope,
        end.clone(),
        SyncWireSessionOptions::new()
            .auto_handshake(false)
            .bind_collection("ids", ids.clone()),
    );
    let _sub = scope.subscribe(x, |_| panic!("render bug"));
    let deliver = |frame: &WireFrame| {
        let on_frame = end.0.lock().unwrap().clone().unwrap();
        catch_unwind(AssertUnwindSafe(|| on_frame(frame))).is_err()
    };

    // One transaction carries several patches of a key next to a collection row.
    let field = |name: &str, value| BTreeMap::from([(name.to_owned(), WireValue::Int(value))]);
    let remote = PatchOrigin::Remote;
    let frame = WireFrame::Patch {
        tx_id: "srv:1".to_owned(),
        seq: Some(1),
        patches: vec![
            StatePatch::set("x", WireValue::Int(1), remote, "srv:1"),
            StatePatch::set("p", WireValue::Object(field("a", 1)), remote, "srv:1"),
            StatePatch::fields("p", field("b", 2), Vec::new(), remote, "srv:1"),
        ],
        collections: vec![CollectionPatch::upsert(
            "ids",
            WireValue::Int(7),
            remote,
            "srv:1",
        )],
        requires_ack: None,
    };
    assert!(deliver(&frame), "the panic reaches the transport");
    assert_eq!(session.last_applied_seq(), 1);
    assert_eq!(ids.len(), 1);
    let expected = field("a", 1).into_iter().chain(field("b", 2)).collect();
    assert_eq!(scope.get(p), WireValue::Object(expected));
    assert!(deliver(&set(2, "x", 2)));
    assert_eq!((scope.get(x), session.last_applied_seq()), (2, 2));
}

fn answer(tx_id: &str, seq: Option<u64>, patches: Vec<StatePatch>) -> WireFrame {
    WireFrame::Ack {
        tx_id: tx_id.to_owned(),
        seq,
        patches: Some(patches),
        collections: None,
    }
}

#[test]
fn an_answer_that_fails_to_apply_ends_its_transaction() {
    /// Decodes everything but `13`, on which it panics.
    #[derive(Clone, PartialEq, Debug)]
    struct Picky(i64);
    impl WireCodec for Picky {
        fn to_wire(&self) -> WireValue {
            WireValue::Int(self.0)
        }
        fn from_wire(value: &WireValue) -> Result<Self, zwire::protocol::WireError> {
            let value = i64::from_wire(value)?;
            assert!(value != 13, "bad value");
            Ok(Self(value))
        }
    }
    let scope = Scope::new();
    let x = hydratable(&scope, "x", Picky(0));
    let end = End::default();
    let session = create_wire_session(&scope, end.clone(), client());
    let tx_id = session.send_optimistic(
        vec![("x".to_owned(), WireValue::Int(1))],
        SettlementCallbacks::new(|apply| apply(), || {}),
    );
    let bad = StatePatch::set("x", WireValue::Int(13), PatchOrigin::Remote, "s");
    let failed = end.try_deliver(&answer(&tx_id, Some(1), vec![bad]));
    assert_eq!(failed.unwrap(), "bad value");
    assert_eq!(session.last_applied_seq(), 0);

    // Its broadcast is then an ordinary change rather than an echo.
    let mut broadcast = set(1, "x", 1);
    if let WireFrame::Patch {
        tx_id: id, patches, ..
    } = &mut broadcast
    {
        id.clone_from(&tx_id);
        patches[0].tx_id = tx_id;
    }
    end.deliver(&broadcast);
    assert_eq!((scope.get(x), session.last_applied_seq()), (Picky(1), 1));
}

struct Random(u32);

impl Random {
    const fn below(&mut self, n: u32) -> u32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 17;
        self.0 ^= self.0 << 5;
        self.0 % n
    }
    const fn percent(&mut self, p: u32) -> bool {
        self.below(100) < p
    }
}

const KEYS: [&str; 3] = ["n0", "n1", "n2"];

struct Server {
    scope: Scope,
    atoms: Vec<Atom<i64>>,
    prefs: Atom<WireValue>,
    end: End,
    log_id: u32,
    _session: WireSession,
}

/// The authority writes `a` and `b`, the client only `own`.
fn prefs(base: i64) -> WireValue {
    let fields = ["a", "b", "own"].map(|f| (f.to_owned(), WireValue::Int(base)));
    WireValue::Object(BTreeMap::from(fields))
}

fn set_field(scope: &Scope, prefs: Atom<WireValue>, field: &str, value: u32) {
    let mut next = scope.get(prefs).as_object().unwrap().clone();
    next.insert(field.to_owned(), WireValue::Int(value.into()));
    scope.set(prefs, WireValue::Object(next));
}

/// The authority owns the log, so it commits each transaction itself and passes the rest on.
fn boot(log_id: u32) -> Server {
    let scope = Scope::new();
    let base = i64::from(log_id) * 1000;
    let atoms = KEYS.map(|k| hydratable(&scope, k, base)).to_vec();
    let prefs = hydratable(&scope, "prefs", prefs(base));
    let end = End::default();
    let tx_seq = Cell::new(0);
    let session = create_wire_session(
        &scope,
        end.clone(),
        WireSessionOptions::new()
            .role(WireSessionRole::Server)
            .peer_id("srv")
            .session_id(format!("log-{log_id}"))
            // Transaction ids repeat after a restart, as they do with a fixed peer id.
            .create_tx_id(move || {
                tx_seq.set(tx_seq.get() + 1);
                format!("srv:{}", tx_seq.get())
            })
            // A whole value would carry the client's own field from before its last write.
            .field_deltas(true)
            .replay_log(ReplayLog::new(8)),
    );
    Server {
        scope,
        atoms,
        prefs,
        end,
        log_id,
        _session: session,
    }
}

fn simulate(seed: u32) {
    let mut rand = Random(seed.wrapping_mul(0x9e37_79b1) | 1);
    let lossy = seed % 2 == 1;
    let explicit_resume = seed.is_multiple_of(3);

    let scope = Scope::new();
    let atoms = KEYS.map(|k| hydratable(&scope, k, 0_i64));
    let client_prefs = hydratable(&scope, "prefs", prefs(0));
    let end = End::default();
    let session = create_wire_session(&scope, end.clone(), client().field_deltas(true));
    let _sub = scope.subscribe(atoms[0], |v| assert!(v % 3 != 0, "observer"));
    let quiet = |f: &dyn Fn()| drop(catch_unwind(AssertUnwindSafe(f)));

    let mut server = boot(1);
    let mut up = true;
    let mut in_flight: Vec<(String, Rc<Cell<bool>>, WireFrame)> = Vec::new();
    let mut to_client: VecDeque<WireFrame> = VecDeque::new();

    // Commits as a write of the authority: the broadcast carries the result, the answer its LSN.
    let decide = |server: &Server, rand: &mut Random, frame: &WireFrame| {
        let WireFrame::Patch { tx_id, patches, .. } = frame else {
            return;
        };
        if rand.percent(25) {
            server.end.send(&WireFrame::Nack {
                tx_id: tx_id.clone(),
                code: WireErrorCode::Conflict,
                reason: None,
                seq: None,
                retryable: None,
                patches: None,
                collections: None,
            });
            return;
        }
        let adjust = i64::from(rand.percent(30));
        let before = server.end.sent.borrow().len();
        server.scope.batch(|| {
            for p in patches {
                let i = KEYS.iter().position(|k| *k == p.key).unwrap();
                let value = p.value.as_i64().unwrap() + adjust;
                server.scope.set(server.atoms[i], value);
            }
        });
        let broadcast = server.end.sent.borrow().get(before).cloned();
        let seq = match &broadcast {
            Some(WireFrame::Patch { seq, .. }) => *seq,
            _ => None,
        };
        let state = dehydrate(&server.scope);
        let answers = patches.iter().map(|p| {
            let id = format!("val:{tx_id}");
            StatePatch::set(
                p.key.clone(),
                state[&p.key].clone(),
                PatchOrigin::Remote,
                id,
            )
        });
        server.end.send(&WireFrame::Ack {
            tx_id: tx_id.clone(),
            seq,
            patches: (lossy || seq.is_none() || rand.percent(50)).then(|| answers.collect()),
            collections: None,
        });
    };

    let handshake = || {
        // A client that was never welcomed does not know which log it follows.
        if explicit_resume && !session.negotiated_capabilities().is_empty() {
            session.resume(None);
        } else {
            session.handshake(None);
        }
    };
    session.handshake(None);
    server
        .end
        .deliver(&end.sent.borrow_mut().pop_front().unwrap());

    for step in 0..160 {
        let last = step == 159;
        if last {
            up = true;
            to_client.clear();
            server.end.sent.borrow_mut().clear();
            handshake();
        }
        let roll = if last { 99 } else { rand.below(100) };
        match roll {
            0..5 => {
                let field = ["a", "b"][rand.below(2) as usize];
                set_field(&server.scope, server.prefs, field, rand.below(500));
            }
            5..25 => {
                let i = rand.below(3) as usize;
                let value = i64::from(rand.below(500));
                server.scope.set(server.atoms[i], value);
            }
            25..40 if up => {
                let i = rand.below(3) as usize;
                let add = i64::from(rand.below(9) + 1);
                let layer = Rc::new(RefCell::new(OptimisticLayer::new(&scope)));
                quiet(&|| layer.borrow_mut().update(atoms[i], move |v| v + add));
                let done = Rc::new(Cell::new(false));
                let (acked, nacked) = (Rc::clone(&done), Rc::clone(&done));
                let reverted = Rc::clone(&layer);
                let value = WireValue::Int(scope.get(atoms[i]));
                let tx_id = session.send_optimistic(
                    vec![(KEYS[i].to_owned(), value)],
                    SettlementCallbacks::new(
                        move |apply| {
                            acked.set(true);
                            layer.borrow_mut().settle_with(apply);
                        },
                        move || {
                            nacked.set(true);
                            reverted.borrow_mut().revert();
                        },
                    ),
                );
                let frame = end.sent.borrow().back().cloned().unwrap();
                in_flight.push((tx_id, done, frame));
            }
            40..46 => {
                if up {
                    // Transactions in transit are lost; the final retransmission covers them.
                    up = false;
                    to_client.clear();
                    end.sent.borrow_mut().clear();
                } else {
                    up = true;
                    server.end.sent.borrow_mut().clear();
                    handshake();
                }
            }
            46..49 => {
                up = false;
                to_client.clear();
                end.sent.borrow_mut().clear();
                server = boot(server.log_id + 1);
            }
            _ => {}
        }
        if !up {
            server.end.sent.borrow_mut().clear();
            continue;
        }
        let mut budget = if last {
            usize::MAX
        } else {
            rand.below(5) as usize
        };
        let mut retransmitted = false;
        loop {
            to_client.extend(server.end.sent.borrow_mut().drain(..));
            let outbound = end.sent.borrow_mut().pop_front();
            if let Some(frame) = outbound {
                if matches!(&frame, WireFrame::Patch { requires_ack, .. } if *requires_ack == Some(true))
                {
                    decide(&server, &mut rand, &frame);
                } else {
                    server.end.deliver(&frame);
                }
                continue;
            }
            if budget == 0 {
                break;
            }
            budget -= 1;
            if let Some(frame) = to_client.pop_front() {
                let patch = matches!(frame, WireFrame::Patch { .. });
                if patch && lossy && !last && rand.percent(15) {
                    continue;
                }
                // A local write waits until the frame is applied. Plain writes have no order against
                // a snapshot, so none may be under way or be asked for.
                let in_order = match &frame {
                    WireFrame::Patch { seq, .. }
                    | WireFrame::Ack { seq, .. }
                    | WireFrame::Nack { seq, .. } => {
                        seq.is_none_or(|s| s <= session.last_applied_seq() + 1)
                    }
                    _ => false,
                };
                let writes = in_order
                    && session.state() == WireSessionState::Ready
                    && !to_client.iter().any(|f| {
                        matches!(f, WireFrame::Snapshot { .. } | WireFrame::Welcome { .. })
                    })
                    && rand.percent(30);
                // The authority gets a shared key last if it has nothing else on its way.
                let caught_up =
                    to_client.is_empty() && in_flight.iter().all(|(_, done, _)| done.get());
                let shared = (caught_up && rand.percent(50)).then(|| atoms[rand.below(3) as usize]);
                let own = rand.below(500);
                let panicked = catch_unwind(AssertUnwindSafe(|| {
                    scope.batch(|| {
                        if writes {
                            set_field(&scope, client_prefs, "own", own);
                            if let Some(atom) = shared {
                                scope.set(atom, own.into());
                            }
                        }
                        end.deliver(&frame);
                    });
                }));
                assert!(
                    panicked.is_ok() || scope.get(atoms[0]) % 3 == 0 || !to_client.is_empty(),
                    "seed {seed}: only the observer panics"
                );
                continue;
            }
            if !last || retransmitted {
                break;
            }
            retransmitted = true;
            for (_, done, frame) in &in_flight {
                if !done.get() {
                    end.sent.borrow_mut().push_back(frame.clone());
                }
            }
            server.scope.set(server.atoms[2], -1);
        }
    }

    assert_eq!(session.state(), WireSessionState::Ready, "seed {seed}");
    assert_eq!(dehydrate(&scope), dehydrate(&server.scope), "seed {seed}");
    let effective = atoms.map(|a| scope.get(a)).to_vec();
    let expected: Vec<_> = server.atoms.iter().map(|&a| server.scope.get(a)).collect();
    assert_eq!(effective, expected, "seed {seed}: no layer is left behind");
}

#[test]
fn simulated_client_converges_on_a_restarting_server() {
    // Panics of the simulated observer are expected.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let failed = (1..=200)
        .filter_map(|seed| catch_unwind(|| simulate(seed)).err())
        .map(|p| p.downcast_ref::<String>().cloned().unwrap_or_default())
        .collect::<Vec<_>>();
    std::panic::set_hook(hook);
    assert_eq!(failed, Vec::<String>::new());
}
