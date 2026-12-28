//! `WireAuthority` and `SyncWireAuthority`: whatever gets lost, repeated, or refused, every client
//! ends up with the state of the server, and every transaction is decided once.

use core::cell::{Cell, RefCell};
use core::sync::atomic::{AtomicU64, Ordering};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use zwire::RowEdit;
use zwire::core::{CleanupFn, SyncCleanupFn};
use zwire::prelude::*;
use zwire::protocol::{WireError, sync_dehydrate};

const KEYS: [&str; 3] = ["a", "b", "c"];

#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    id: i64,
    v: i64,
}

impl WireCodec for Row {
    fn to_wire(&self) -> WireValue {
        object(&[("id", self.id), ("v", self.v)])
    }
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let row = value
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        let field = |name| i64::from_wire(row.get(name).ok_or(WireError::MissingField(name))?);
        Ok(Self {
            id: field("id")?,
            v: field("v")?,
        })
    }
}

fn object(fields: &[(&str, i64)]) -> WireValue {
    let fields = fields.iter();
    WireValue::Object(
        fields
            .map(|(k, v)| ((*k).to_owned(), WireValue::Int(*v)))
            .collect(),
    )
}

fn with_field(value: &WireValue, field: &str, to: i64) -> WireValue {
    let mut fields = value.as_object().cloned().unwrap_or_default();
    fields.insert(field.to_owned(), WireValue::Int(to));
    WireValue::Object(fields)
}

struct Rng(AtomicU64);

impl Rng {
    fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(
            seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
        )))
    }
    fn below(&self, n: u64) -> u64 {
        let mut x = self.0.load(Ordering::Relaxed);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.store(x, Ordering::Relaxed);
        (x >> 11) % n
    }
    fn index(&self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).unwrap()
    }
    fn small(&self, n: u64) -> i64 {
        i64::try_from(self.below(n)).unwrap()
    }
}

/// Changes of the transactional collection `table`.
#[derive(Clone)]
enum Change {
    Upsert(Row),
    Delete(i64),
    Clear,
}

impl Change {
    fn random(rng: &Rng, v: i64) -> Vec<Self> {
        let mut changes = Vec::new();
        if rng.below(6) == 0 {
            changes.push(Self::Clear);
        }
        for _ in 0..=rng.below(3) {
            let id = rng.small(5);
            changes.push(if rng.below(3) == 0 {
                Self::Delete(id)
            } else {
                Self::Upsert(Row { id, v })
            });
        }
        changes
    }
    fn apply(changes: &[Self], table: &mut RowEdit<'_, Row, i64>) {
        for change in changes {
            match change {
                Self::Upsert(row) => table.upsert(row.clone()),
                Self::Delete(id) => drop(table.delete(id)),
                Self::Clear => table.clear(),
            }
        }
    }
    fn patches(changes: &[Self]) -> Vec<CollectionPatch> {
        let origin = PatchOrigin::Local;
        let patch = |change: &Self| match change {
            Self::Upsert(row) => CollectionPatch::upsert("table", row.to_wire(), origin, ""),
            Self::Delete(id) => CollectionPatch::delete("table", WireValue::Int(*id), origin, ""),
            Self::Clear => CollectionPatch::clear("table", origin, ""),
        };
        changes.iter().map(patch).collect()
    }
}

/// How often to repeat a random test. More with `ZWIRE_FUZZ_SEEDS`.
fn seeds(default: u64) -> core::ops::Range<u64> {
    let var = |name| std::env::var(name).ok()?.parse().ok();
    let first = var("ZWIRE_FUZZ_FIRST").unwrap_or(1);
    first..first + var("ZWIRE_FUZZ_SEEDS").unwrap_or(default)
}

type Frames = Arc<Mutex<VecDeque<String>>>;

/// One direction of a connection, as text.
fn push(frames: &Frames, frame: &WireFrame) {
    frames.lock().unwrap().push_back(frame.to_json());
}
fn pop(frames: &Frames) -> Option<WireFrame> {
    let json = frames.lock().unwrap().pop_front()?;
    Some(WireFrame::from_json(&json).unwrap())
}
fn is_empty(frames: &Frames) -> bool {
    frames.lock().unwrap().is_empty()
}

/// What the client's transport does with a frame right now.
#[derive(Default)]
struct Line {
    up: Frames,
    down: Frames,
    waiting: Frames,
    connected: Mutex<bool>,
    opened: Mutex<bool>,
}

impl Line {
    fn send_up(&self, rng: &Rng, frame: &WireFrame) {
        // Nobody may open the line in between, or the frame would be left waiting.
        let connected = self.connected.lock().unwrap();
        if *connected {
            push(&self.up, frame);
        } else if !*self.opened.lock().unwrap() || rng.below(2) == 0 {
            push(&self.waiting, frame);
        }
    }
    fn is_idle(&self) -> bool {
        is_empty(&self.up) && is_empty(&self.down)
    }
}

mod local_types {
    use super::*;

    type OnFrame = Rc<dyn Fn(&WireFrame)>;

    #[derive(Clone, Default)]
    pub(super) struct Slot(Rc<RefCell<Option<OnFrame>>>);

    impl Slot {
        pub(super) fn deliver(&self, frame: &WireFrame) {
            let on_frame = self.0.borrow().clone();
            if let Some(on_frame) = on_frame {
                on_frame(frame);
            }
        }
    }

    pub(super) struct ClientEnd(pub(super) Arc<Line>, pub(super) Arc<Rng>, pub(super) Slot);
    impl WireFrameAdapter for ClientEnd {
        fn send(&self, frame: &WireFrame) {
            self.0.send_up(&self.1, frame);
        }
        fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> CleanupFn {
            *self.2.0.borrow_mut() = Some(Rc::from(on_frame));
            Box::new(|| {})
        }
    }

    pub(super) struct ServerEnd(pub(super) Arc<Line>, pub(super) Slot);
    impl WireFrameAdapter for ServerEnd {
        fn send(&self, frame: &WireFrame) {
            push(&self.0.down, frame);
        }
        fn subscribe(&self, on_frame: Box<dyn Fn(&WireFrame)>) -> CleanupFn {
            *self.1.0.borrow_mut() = Some(Rc::from(on_frame));
            let slot = Rc::clone(&self.1.0);
            Box::new(move || drop(slot.take()))
        }
    }

    pub(super) type Rows =
        ReactiveCollection<Row, i64, fn(&Row) -> i64, fn(&Row, &Row) -> core::cmp::Ordering>;
    pub(super) type Table = TransactionalCollection<Row, i64>;
    pub(super) type Counter = Rc<RefCell<BTreeMap<String, u32>>>;
    pub(super) type Later = Rc<RefCell<Vec<WireTransaction>>>;

    pub(super) fn count(counter: &Counter, id: &str) {
        *counter.borrow_mut().entry(id.to_owned()).or_default() += 1;
    }
    pub(super) fn counts(counter: &Counter) -> BTreeMap<String, u32> {
        counter.borrow().clone()
    }
    pub(super) fn keep(later: &Later, tx: WireTransaction) {
        later.borrow_mut().push(tx);
    }
    pub(super) fn take(later: &Later, at: usize) -> WireTransaction {
        later.borrow_mut().remove(at)
    }
    pub(super) fn waiting(later: &Later) -> usize {
        later.borrow().len()
    }

    pub(super) fn send_optimistic(
        scope: &Scope,
        session: &WireSession,
        key: &str,
        atom: Atom<WireValue>,
        value: i64,
        (table, changes): (&Table, Vec<Change>),
        answered: &Counter,
    ) {
        let mut layer = OptimisticLayer::new(scope);
        layer.update(atom, move |_| WireValue::Int(value));
        let rows = Change::patches(&changes);
        table.optimistic(&mut layer, move |table| Change::apply(&changes, table));
        let settled = Rc::new(RefCell::new(layer));
        let reverted = Rc::clone(&settled);
        let (done, undone) = (Rc::clone(answered), Rc::clone(answered));
        session.send_optimistic_with_collections(
            vec![(key.to_owned(), WireValue::Int(value))],
            rows,
            SettlementCallbacks::new(
                move |apply| {
                    count(&done, "answers");
                    settled.borrow_mut().settle_with(apply);
                },
                move || {
                    count(&undone, "answers");
                    reverted.borrow_mut().revert();
                },
            ),
        );
    }
}

mod sync_types {
    use super::*;

    type OnFrame = Arc<dyn Fn(&WireFrame) + Send + Sync>;

    #[derive(Clone, Default)]
    pub(super) struct Slot(Arc<Mutex<Option<OnFrame>>>);

    impl Slot {
        pub(super) fn set(&self, on_frame: OnFrame) {
            *self.0.lock().unwrap() = Some(on_frame);
        }
        pub(super) fn deliver(&self, frame: &WireFrame) {
            let on_frame = self.0.lock().unwrap().clone();
            if let Some(on_frame) = on_frame {
                on_frame(frame);
            }
        }
    }

    pub(super) struct ClientEnd(pub(super) Arc<Line>, pub(super) Arc<Rng>, pub(super) Slot);
    impl SyncWireFrameAdapter for ClientEnd {
        fn send(&self, frame: &WireFrame) {
            self.0.send_up(&self.1, frame);
        }
        fn subscribe(&self, on_frame: OnFrame) -> SyncCleanupFn {
            *self.2.0.lock().unwrap() = Some(on_frame);
            Box::new(|| {})
        }
    }

    pub(super) struct ServerEnd(pub(super) Arc<Line>, pub(super) Slot);
    impl SyncWireFrameAdapter for ServerEnd {
        fn send(&self, frame: &WireFrame) {
            push(&self.0.down, frame);
        }
        fn subscribe(&self, on_frame: OnFrame) -> SyncCleanupFn {
            *self.1.0.lock().unwrap() = Some(on_frame);
            let slot = Arc::clone(&self.1.0);
            Box::new(move || {
                let gone = slot.lock().unwrap().take();
                drop(gone);
            })
        }
    }

    pub(super) type Rows =
        SyncReactiveCollection<Row, i64, fn(&Row) -> i64, fn(&Row, &Row) -> core::cmp::Ordering>;
    pub(super) type Table = SyncTransactionalCollection<Row, i64>;
    pub(super) type Counter = Arc<Mutex<BTreeMap<String, u32>>>;
    pub(super) type Later = Arc<Mutex<Vec<SyncWireTransaction>>>;

    pub(super) fn count(counter: &Counter, id: &str) {
        *counter.lock().unwrap().entry(id.to_owned()).or_default() += 1;
    }
    pub(super) fn counts(counter: &Counter) -> BTreeMap<String, u32> {
        counter.lock().unwrap().clone()
    }
    pub(super) fn keep(later: &Later, tx: SyncWireTransaction) {
        later.lock().unwrap().push(tx);
    }
    pub(super) fn take(later: &Later, at: usize) -> SyncWireTransaction {
        later.lock().unwrap().remove(at)
    }
    pub(super) fn waiting(later: &Later) -> usize {
        later.lock().unwrap().len()
    }

    pub(super) fn send_optimistic(
        scope: &SyncScope,
        session: &SyncWireSession,
        key: &str,
        atom: SyncAtom<WireValue>,
        value: i64,
        (table, changes): (&Table, Vec<Change>),
        answered: &Counter,
    ) {
        let mut layer = SyncOptimisticLayer::new(scope);
        layer.update(atom, move |_| WireValue::Int(value));
        let rows = Change::patches(&changes);
        table.optimistic(&mut layer, move |table| Change::apply(&changes, table));
        let settled = Arc::new(Mutex::new(layer));
        let reverted = Arc::clone(&settled);
        let (done, undone) = (Arc::clone(answered), Arc::clone(answered));
        session.send_optimistic_with_collections(
            vec![StatePatch::set(
                key,
                WireValue::Int(value),
                PatchOrigin::Local,
                "",
            )],
            rows,
            SyncSettlementCallbacks::new(
                move |apply| {
                    count(&done, "answers");
                    settled.lock().unwrap().settle();
                    apply();
                },
                move || {
                    count(&undone, "answers");
                    reverted.lock().unwrap().revert();
                },
            ),
        );
    }
}

macro_rules! random_runs {
    ($name:ident, $types:ident, $scope:ident, $atom:ident, $hydratable:ident, $dehydrate:ident,
     $session:ident, $session_options:ident, $create_session:ident, $authority:ident,
     $authority_options:ident, $create_authority:ident, $tx:ident, $peer:ident) => {
        mod $name {
            use super::$types::*;
            use super::*;

            struct Node {
                scope: $scope,
                atoms: [$atom<WireValue>; 3],
                object: $atom<WireValue>,
                rows: Rows,
                table: Table,
            }

            impl Node {
                fn new() -> Self {
                    let scope = $scope::new();
                    Self {
                        atoms: KEYS.map(|key| $hydratable(&scope, key, WireValue::Int(0))),
                        object: $hydratable(&scope, "obj", object(&[("p", 0), ("q", 0)])),
                        rows: Rows::new(&scope, |row| row.id, |a, b| a.id.cmp(&b.id)),
                        table: Table::new(&scope, |row| row.id, |a, b| a.id.cmp(&b.id)),
                        scope,
                    }
                }
                fn state(&self) -> (BTreeMap<String, WireValue>, Vec<Row>, Vec<Row>) {
                    let rows = self.rows.get_range(0, usize::MAX);
                    let table = self.table.get_range(0, usize::MAX);
                    ($dehydrate(&self.scope), rows, table)
                }
                fn write(&self, rng: &Rng, clock: i64) {
                    let row = |rng: &Rng| Row {
                        id: rng.small(5),
                        v: clock,
                    };
                    match rng.below(8) {
                        6 | 7 => {
                            let changes = Change::random(rng, clock);
                            self.table.edit(|table| Change::apply(&changes, table));
                        }
                        0 | 1 => self
                            .scope
                            .set(self.atoms[rng.index(3)], WireValue::Int(clock)),
                        2 => {
                            let field = ["p", "q", "r"][rng.index(3)];
                            let next = with_field(&self.scope.get(self.object), field, clock);
                            self.scope.set(self.object, next);
                        }
                        3 => self.rows.upsert(row(rng)),
                        4 => drop(self.rows.delete(&rng.small(5))),
                        _ if rng.below(4) == 0 => self.rows.clear(),
                        _ => self.scope.batch(|| {
                            self.scope.set(self.atoms[0], WireValue::Int(clock));
                            self.scope.set(self.atoms[1], WireValue::Int(-clock));
                            self.rows.upsert(row(rng));
                        }),
                    }
                }
            }

            struct Client {
                node: Node,
                session: $session,
                line: Arc<Line>,
                inbox: Slot,
                outlet: Slot,
                peer: RefCell<Option<$peer>>,
                optimistic: Cell<u32>,
                answered: Counter,
            }

            impl Client {
                fn open(&self, authority: &$authority) {
                    let first = !self.line.opened.lock().unwrap().clone();
                    let end = ServerEnd(Arc::clone(&self.line), self.outlet.clone());
                    self.peer.replace(Some(authority.connect(end)));
                    *self.line.connected.lock().unwrap() = true;
                    *self.line.opened.lock().unwrap() = true;
                    if !first {
                        self.session.handshake(None);
                    }
                    let waiting = core::mem::take(&mut *self.line.waiting.lock().unwrap());
                    self.line.up.lock().unwrap().extend(waiting);
                }
                fn close(&self) {
                    *self.line.connected.lock().unwrap() = false;
                    self.line.up.lock().unwrap().clear();
                    self.line.down.lock().unwrap().clear();
                    self.peer.take();
                }
                fn is_open(&self) -> bool {
                    *self.line.connected.lock().unwrap()
                }
                fn step(&self, rng: &Rng) {
                    if rng.below(2) == 0
                        && let Some(frame) = pop(&self.line.up)
                    {
                        self.outlet.deliver(&frame);
                    } else if let Some(frame) = pop(&self.line.down) {
                        self.inbox.deliver(&frame);
                    } else if let Some(frame) = pop(&self.line.up) {
                        self.outlet.deliver(&frame);
                    }
                }
            }

            fn decide(node: &Rc<Node>, rng: &Arc<Rng>, tx: $tx) {
                match rng.below(10) {
                    0 | 1 => tx.reject(WireErrorCode::Conflict, Some("no".to_owned()), None),
                    2 | 3 => {
                        let scope = node.scope.clone();
                        let (c, object, rows) = (node.atoms[2], node.object, node.rows.clone());
                        let table = node.table.clone();
                        let rng = Arc::clone(rng);
                        tx.accept_with(move || {
                            let next = scope.get(c).as_i64().unwrap() + 1000;
                            scope.set(c, WireValue::Int(next));
                            if rng.below(2) == 0 {
                                let next = with_field(&scope.get(object), "q", 77 + rng.small(9));
                                scope.set(object, next);
                            }
                            if rng.below(2) == 0 {
                                rows.upsert(Row {
                                    id: rng.small(5),
                                    v: -rng.small(99),
                                });
                            }
                            if rng.below(2) == 0 {
                                let changes = Change::random(&rng, -rng.small(99));
                                table.edit(|table| Change::apply(&changes, table));
                            }
                        });
                    }
                    _ => tx.accept(),
                }
            }

            fn run(seed: u64, steps: u32, decides: bool) {
                let rng = Rng::new(seed);
                let mut server = Rc::new(Node::new());
                let (now, later) = (Later::default(), Later::default());
                // How often each transaction was decided.
                let mut decided = BTreeMap::<String, u32>::new();
                let start = |server: &Node, restore: Option<(WireCheckpoint, bool)>| {
                    let mut options = $authority_options::new()
                        .replay_size(1 + rng.index(12))
                        .bind_collection("rows", server.rows.clone())
                        .bind_collection("table", server.table.clone());
                    if let Some((from, same_log)) = restore {
                        if same_log {
                            options = options.log_id(&from.log_id);
                        }
                        options = options.restore(from);
                    }
                    if decides {
                        let (later, now, rng) = (later.clone(), now.clone(), Arc::clone(&rng));
                        if rng.below(2) == 0 {
                            options = options.max_undecided(1 + rng.index(3));
                        }
                        options = options.on_transaction(move |tx| {
                            keep(if rng.below(3) == 0 { &later } else { &now }, tx);
                        });
                    }
                    $create_authority(&server.scope, options)
                };
                let mut authority = start(&server, None);
                let mut saved = (authority.checkpoint().to_json(), decided.clone());
                let clients: Vec<Client> = (0..3)
                    .map(|i| {
                        let node = Node::new();
                        let line = Arc::<Line>::default();
                        let inbox = Slot::default();
                        let end = ClientEnd(Arc::clone(&line), Arc::clone(&rng), inbox.clone());
                        let options = $session_options::new()
                            .peer_id(format!("c{i}"))
                            .bind_collection("rows", node.rows.clone())
                            .bind_collection("table", node.table.clone())
                            .on_rejected(|_| {})
                            .max_gap_buffer(1 + rng.index(8));
                        Client {
                            session: $create_session(&node.scope, end, options),
                            node,
                            line,
                            inbox,
                            outlet: Slot::default(),
                            peer: RefCell::default(),
                            optimistic: Cell::new(0),
                            answered: Counter::default(),
                        }
                    })
                    .collect();
                for client in &clients {
                    client.open(&authority);
                }
                let decide_at = |server: &Rc<Node>,
                                 from: &Later,
                                 at: usize,
                                 decided: &mut BTreeMap<String, u32>| {
                    let tx = take(from, at);
                    *decided.entry(tx.tx_id().to_owned()).or_default() += 1;
                    decide(server, &rng, tx);
                };
                for clock in 1..=i64::from(steps) {
                    let client = &clients[rng.index(3)];
                    match rng.below(20) {
                        0..3 => server.write(&rng, clock),
                        3..7 => client.node.write(&rng, clock),
                        7 => {
                            let at = rng.index(3);
                            client.optimistic.update(|n| n + 1);
                            let node = &client.node;
                            let answered = &client.answered;
                            send_optimistic(
                                &node.scope,
                                &client.session,
                                KEYS[at],
                                node.atoms[at],
                                clock,
                                (&node.table, Change::random(&rng, clock)),
                                answered,
                            );
                        }
                        8 if rng.below(3) == 0 => client.close(),
                        9 if !client.is_open() => client.open(&authority),
                        10 if waiting(&later) > 0 => {
                            let at = rng.index(waiting(&later));
                            decide_at(&server, &later, at, &mut decided);
                        }
                        11 if rng.below(4) == 0 => {
                            // Another process takes over, in time or after a crash that loses
                            // some commits.
                            let crashed = rng.below(3) == 0;
                            if !crashed {
                                saved = (authority.checkpoint().to_json(), decided);
                            }
                            decided = saved.1.clone();
                            authority.dispose();
                            for client in &clients {
                                client.close();
                            }
                            while waiting(&later) > 0 {
                                drop(take(&later, 0));
                            }
                            server = Rc::new(Node::new());
                            let from = WireCheckpoint::from_json(&saved.0).unwrap();
                            let same_log = !crashed && rng.below(2) == 0;
                            authority = start(&server, Some((from, same_log)));
                        }
                        12 if rng.below(4) == 0 => {
                            saved = (authority.checkpoint().to_json(), decided.clone());
                        }
                        _ => client.step(&rng),
                    }
                    while waiting(&now) > 0 {
                        decide_at(&server, &now, 0, &mut decided);
                    }
                }
                for client in clients.iter().filter(|c| !c.is_open()) {
                    client.open(&authority);
                }
                let mut left = 100_000;
                while waiting(&later) > 0 || clients.iter().any(|c| !c.line.is_idle()) {
                    if waiting(&later) > 0 {
                        decide_at(&server, &later, 0, &mut decided);
                    }
                    for client in &clients {
                        client.step(&rng);
                    }
                    while waiting(&now) > 0 {
                        decide_at(&server, &now, 0, &mut decided);
                    }
                    left -= 1;
                    assert!(left > 0, "seed {seed}: never settles");
                }
                for (i, client) in clients.iter().enumerate() {
                    let at = format!("seed {seed}, decides: {decides}, client {i}");
                    assert_eq!(client.node.state(), server.state(), "{at}");
                    for atom in 0..3 {
                        assert_eq!(
                            client.node.scope.get(client.node.atoms[atom]),
                            server.scope.get(server.atoms[atom]),
                            "{at}: a layer is left"
                        );
                    }
                    assert_eq!(client.session.unanswered_count(), 0, "{at}");
                    assert_eq!(client.session.state(), WireSessionState::Ready, "{at}");
                    assert_eq!(
                        client.session.last_applied_seq(),
                        authority.head_seq(),
                        "{at}"
                    );
                    let answers = counts(&client.answered).remove("answers").unwrap_or(0);
                    assert_eq!(answers, client.optimistic.get(), "{at}");
                }
                for (tx_id, times) in decided {
                    assert_eq!(times, 1, "seed {seed}: {tx_id} was decided {times} times");
                }
            }

            #[test]
            fn clients_converge_whatever_gets_lost() {
                for seed in seeds(40) {
                    for steps in [15, 60, 250] {
                        run(seed, steps, false);
                        run(seed, steps, true);
                    }
                }
            }
        }
    };
}

random_runs!(
    local,
    local_types,
    Scope,
    Atom,
    hydratable,
    dehydrate,
    WireSession,
    WireSessionOptions,
    create_wire_session,
    WireAuthority,
    WireAuthorityOptions,
    create_wire_authority,
    WireTransaction,
    WirePeer
);
random_runs!(
    sync,
    sync_types,
    SyncScope,
    SyncAtom,
    sync_hydratable,
    sync_dehydrate,
    SyncWireSession,
    SyncWireSessionOptions,
    create_sync_wire_session,
    SyncWireAuthority,
    SyncWireAuthorityOptions,
    create_sync_wire_authority,
    SyncWireTransaction,
    SyncWirePeer
);

/// A transport for one client whose frames a test delivers by hand.
#[derive(Clone, Default)]
struct Wire {
    sent: Arc<Mutex<Vec<WireFrame>>>,
    texts: Arc<Mutex<Vec<Arc<str>>>>,
    slot: sync_types::Slot,
}

impl SyncWireFrameAdapter for Wire {
    fn send(&self, frame: &WireFrame) {
        self.sent.lock().unwrap().push(frame.clone());
    }
    fn send_shared(&self, frame: &SharedFrame) {
        self.send(frame.frame());
        self.texts.lock().unwrap().push(frame.json());
    }
    fn subscribe(&self, on_frame: Arc<dyn Fn(&WireFrame) + Send + Sync>) -> SyncCleanupFn {
        self.slot.set(on_frame);
        Box::new(|| {})
    }
}

impl Wire {
    fn hello(&self, after_seq: Option<u64>, session_id: Option<&str>) {
        self.slot.deliver(&WireFrame::Hello {
            peer_id: "cli".to_owned(),
            capabilities: vec![WireCapability::Ack, WireCapability::Retry],
            after_seq,
            session_id: session_id.map(str::to_owned),
        });
    }
    fn patch(&self, tx_id: &str, patches: Vec<StatePatch>) {
        self.slot.deliver(&WireFrame::Patch {
            tx_id: tx_id.to_owned(),
            seq: None,
            patches,
            collections: Vec::new(),
            requires_ack: None,
        });
    }
    fn take(&self) -> Vec<WireFrame> {
        core::mem::take(&mut *self.sent.lock().unwrap())
    }
}

fn set(key: &str, value: i64) -> StatePatch {
    StatePatch::set(key, WireValue::Int(value), PatchOrigin::Local, "t")
}

#[test]
fn every_commit_is_logged_once_and_encoded_once() {
    let scope = SyncScope::new();
    let x = sync_hydratable(&scope, "x", 0i64);
    let authority = create_sync_wire_authority(&scope, SyncWireAuthorityOptions::new());
    // Nobody is connected, and the log goes on.
    scope.set(x, 1);
    assert_eq!(authority.head_seq(), 1);

    let wires: Vec<Wire> = (0..50).map(|_| Wire::default()).collect();
    let peers: Vec<_> = wires.iter().map(|w| authority.connect(w.clone())).collect();
    for wire in &wires {
        wire.hello(None, None);
    }
    assert!(peers.iter().all(SyncWirePeer::is_ready));
    let snapshot = Arc::clone(&wires[0].texts.lock().unwrap()[0]);
    for wire in &wires {
        assert!(Arc::ptr_eq(&wire.texts.lock().unwrap()[0], &snapshot));
        wire.take();
        wire.texts.lock().unwrap().clear();
    }
    for value in 2..=21 {
        scope.set(x, value);
    }
    assert_eq!(authority.head_seq(), 21, "one entry per write");
    let first = wires[0].texts.lock().unwrap().clone();
    for wire in &wires {
        assert_eq!(wire.take().len(), 20, "one frame per write");
        let texts = wire.texts.lock().unwrap();
        assert!(texts.iter().zip(&first).all(|(a, b)| Arc::ptr_eq(a, b)));
    }
}

#[test]
fn a_client_that_was_away_gets_what_it_missed() {
    let scope = SyncScope::new();
    let x = sync_hydratable(&scope, "x", 0i64);
    let options = SyncWireAuthorityOptions::new().log_id("log").replay_size(4);
    let authority = create_sync_wire_authority(&scope, options);
    let wire = Wire::default();
    let mut peer = authority.connect(wire.clone());
    wire.hello(None, None);
    let WireFrame::Welcome {
        session_id, seq: 0, ..
    } = &wire.take()[0]
    else {
        panic!("no welcome");
    };
    let log = session_id.clone().unwrap();
    peer.dispose();
    assert_eq!(authority.peer_count(), 0);
    for value in 1..=3 {
        scope.set(x, value);
    }

    let wire = Wire::default();
    let _peer = authority.connect(wire.clone());
    wire.hello(Some(0), Some(&log));
    let frames = wire.take();
    assert!(matches!(
        frames[0],
        WireFrame::Welcome {
            seq: 3,
            resumed: Some(true),
            ..
        }
    ));
    assert_eq!(frames.len(), 4, "three missed commits");

    // Too long ago, or another log: a snapshot.
    for value in 4..=9 {
        scope.set(x, value);
    }
    for (after, log) in [(0, &*log), (9, "log:other")] {
        let wire = Wire::default();
        let _peer = authority.connect(wire.clone());
        wire.hello(Some(after), Some(log));
        let frames = wire.take();
        assert!(matches!(
            frames[0],
            WireFrame::Welcome {
                seq: 9,
                resumed: Some(false),
                ..
            }
        ));
        assert!(matches!(&frames[1..], [WireFrame::Snapshot { seq: 9, .. }]));
    }
}

#[test]
fn a_repeated_transaction_is_answered_again_and_applied_once() {
    let scope = SyncScope::new();
    let x = sync_hydratable(&scope, "x", 0i64);
    let runs = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&runs);
    let options = SyncWireAuthorityOptions::new().on_transaction(move |tx| {
        counted.fetch_add(1, Ordering::Relaxed);
        if tx.patches()[0].value == WireValue::Int(13) {
            tx.reject(WireErrorCode::Conflict, Some("unlucky".to_owned()), None);
        } else {
            tx.accept();
        }
    });
    let authority = create_sync_wire_authority(&scope, options);
    let (wire, other) = (Wire::default(), Wire::default());
    let _peers = [
        authority.connect(wire.clone()),
        authority.connect(other.clone()),
    ];
    wire.hello(None, None);
    other.hello(None, None);
    wire.take();
    other.take();

    wire.patch("t1", vec![set("x", 5)]);
    assert!(matches!(
        &wire.take()[..],
        [WireFrame::Ack { tx_id, seq: Some(1), patches: None, .. }] if tx_id == "t1"
    ));
    assert!(matches!(
        &other.take()[..],
        [WireFrame::Patch { seq: Some(1), .. }]
    ));
    scope.set(x, 6);
    wire.take();
    other.take();
    wire.patch("t1", vec![set("x", 5)]);
    assert_eq!(scope.get(x), 6, "it is not applied again");
    let [
        WireFrame::Ack {
            seq: Some(1),
            patches: Some(patches),
            ..
        },
    ] = &wire.take()[..]
    else {
        panic!("not answered again");
    };
    assert_eq!(patches[0].value, WireValue::Int(6), "what is there now");
    assert_eq!(other.take(), []);

    for _ in 0..2 {
        wire.patch("t2", vec![set("x", 13)]);
        let [
            WireFrame::Nack {
                code: WireErrorCode::Conflict,
                patches: Some(patches),
                reason: Some(_),
                ..
            },
        ] = &wire.take()[..]
        else {
            panic!("not refused");
        };
        assert_eq!(patches[0].value, WireValue::Int(6));
    }
    assert_eq!(runs.load(Ordering::Relaxed), 2);
    assert_eq!(authority.head_seq(), 2);
}

/// The answer goes to the latest connection, and says what was committed: a repeat can differ from
/// what was sent first.
#[test]
fn a_transaction_repeated_while_undecided_is_decided_once() {
    let scope = SyncScope::new();
    let x = sync_hydratable(&scope, "x", 0i64);
    let y = sync_hydratable(&scope, "y", 0i64);
    let open = Arc::new(Mutex::new(Vec::new()));
    let undecided = Arc::clone(&open);
    let options = SyncWireAuthorityOptions::new().on_transaction(move |tx| {
        undecided.lock().unwrap().push(tx);
    });
    let authority = create_sync_wire_authority(&scope, options);
    let wire = Wire::default();
    let mut peer = authority.connect(wire.clone());
    wire.hello(None, None);
    wire.take();
    wire.patch("t1", vec![set("x", 1), set("y", 1)]);
    peer.dispose();
    let again = Wire::default();
    let _peer = authority.connect(again.clone());
    again.hello(None, None);
    again.take();
    again.patch("t1", vec![set("x", 1)]);
    assert_eq!(again.take(), []);
    let tx = open.lock().unwrap().pop().unwrap();
    assert!(open.lock().unwrap().is_empty(), "handed over once");
    // On another thread.
    std::thread::spawn(move || tx.accept()).join().unwrap();
    assert_eq!((scope.get(x), scope.get(y)), (1, 1));
    let [
        WireFrame::Ack {
            seq: Some(1),
            patches: Some(patches),
            ..
        },
    ] = &again.take()[..]
    else {
        panic!("not told what was committed");
    };
    assert_eq!(patches.len(), 2);
    assert_eq!(wire.take(), []);
}

/// The application can tell who sent what, for example to limit each client on its own.
#[test]
fn a_transaction_names_the_connection_it_came_from() {
    let seen = Arc::new(Mutex::new(Vec::new()));

    let scope = Scope::new();
    let _x = hydratable(&scope, "x", 0i64);
    let log = Arc::clone(&seen);
    let options = WireAuthorityOptions::new()
        .on_transaction(move |tx| log.lock().unwrap().push(tx.connection_id()));
    let authority = create_wire_authority(&scope, options);
    let ends = [(), (), ()].map(|()| local_types::Slot::default());
    let peers = ends.each_ref().map(|slot| {
        authority.connect(local_types::ServerEnd(Arc::<Line>::default(), slot.clone()))
    });
    let patch = |tx_id: &str| WireFrame::Patch {
        tx_id: tx_id.to_owned(),
        seq: None,
        patches: vec![set("x", 1)],
        collections: Vec::new(),
        requires_ack: None,
    };
    for (at, slot) in ends.iter().enumerate().rev() {
        slot.deliver(&patch(&format!("t{at}")));
    }
    let ids = peers.each_ref().map(WirePeer::connection_id);
    assert!(ids[0] != ids[1] && ids[1] != ids[2] && ids[0] != ids[2]);
    let seen_ids = core::mem::take(&mut *seen.lock().unwrap());
    assert_eq!(seen_ids, [ids[2], ids[1], ids[0]]);

    let scope = SyncScope::new();
    let _x = sync_hydratable(&scope, "x", 0i64);
    let log = Arc::clone(&seen);
    let options = SyncWireAuthorityOptions::new()
        .on_transaction(move |tx| log.lock().unwrap().push(tx.connection_id()));
    let authority = create_sync_wire_authority(&scope, options);
    let wires = [Wire::default(), Wire::default()];
    let peers = wires.each_ref().map(|wire| authority.connect(wire.clone()));
    wires[1].patch("t1", vec![set("x", 1)]);
    wires[0].patch("t0", vec![set("x", 1)]);
    let ids = peers.each_ref().map(SyncWirePeer::connection_id);
    assert_ne!(ids[0], ids[1]);
    assert_eq!(*seen.lock().unwrap(), [ids[1], ids[0]]);
}

/// While the log is being sent, accepted transactions have to wait for their number. The client has
/// done nothing wrong, so they do not count for it anymore.
#[test]
fn a_transaction_that_waits_for_the_log_is_not_undecided() {
    struct Reacts(Wire);
    impl SyncWireFrameAdapter for Reacts {
        fn send(&self, frame: &WireFrame) {
            self.0.send(frame);
            // Sends two transactions of its own as soon as it gets a commit of the server.
            if let WireFrame::Patch { seq: Some(1), .. } = frame {
                self.0.patch("t1", vec![set("x", 1)]);
                self.0.patch("t2", vec![set("x", 2)]);
            }
        }
        fn subscribe(&self, on_frame: Arc<dyn Fn(&WireFrame) + Send + Sync>) -> SyncCleanupFn {
            self.0.subscribe(on_frame)
        }
    }
    let scope = SyncScope::new();
    let x = sync_hydratable(&scope, "x", 0i64);
    let options = SyncWireAuthorityOptions::new()
        .max_undecided(1)
        .on_transaction(SyncWireTransaction::accept);
    let authority = create_sync_wire_authority(&scope, options);
    let wire = Wire::default();
    let _peer = authority.connect(Reacts(wire.clone()));
    wire.hello(None, None);
    wire.take();
    scope.set(x, 9);
    assert!(matches!(
        &wire.take()[..],
        [
            WireFrame::Patch { seq: Some(1), .. },
            WireFrame::Ack { seq: Some(2), .. },
            WireFrame::Ack { seq: Some(3), .. },
        ]
    ));
    assert_eq!(scope.get(x), 2);
}

#[test]
fn a_filtered_client_neither_sees_nor_writes_the_rest() {
    let scope = SyncScope::new();
    let open = sync_hydratable(&scope, "open", 0i64);
    let secret = sync_hydratable(&scope, "secret", 7i64);
    let authority = create_sync_wire_authority(&scope, SyncWireAuthorityOptions::new());
    let wire = Wire::default();
    let see: Arc<dyn Fn(&str) -> bool + Send + Sync> = Arc::new(|key| key == "open");
    let _peer = authority.connect_filtered(wire.clone(), see);
    wire.hello(None, None);
    let WireFrame::Snapshot { state, .. } = &wire.take()[1] else {
        panic!("no snapshot");
    };
    assert_eq!(state.keys().collect::<Vec<_>>(), ["open"]);

    scope.set(secret, 8);
    scope.set(open, 1);
    let frames = wire.take();
    // The hidden commit still accounts for its LSN.
    assert!(matches!(
        &frames[0],
        WireFrame::Patch { seq: Some(1), patches, .. } if patches.is_empty()
    ));
    assert!(matches!(
        &frames[1],
        WireFrame::Patch { seq: Some(2), patches, .. } if patches.len() == 1
    ));

    wire.patch("t1", vec![set("open", 2), set("secret", 0)]);
    let [
        WireFrame::Nack {
            code: WireErrorCode::Unauthorized,
            patches: Some(patches),
            ..
        },
    ] = &wire.take()[..]
    else {
        panic!("not refused");
    };
    assert_eq!(patches.len(), 1, "the refusal does not tell the secret");
    assert_eq!((scope.get(open), scope.get(secret)), (1, 8));

    wire.patch("t2", vec![set("open", 2), set("unknown", 0)]);
    assert!(matches!(
        &wire.take()[..],
        [WireFrame::Nack {
            code: WireErrorCode::Unauthorized,
            ..
        }]
    ));
    let all = Wire::default();
    let _peer = authority.connect(all.clone());
    all.patch("t3", vec![set("unknown", 0)]);
    assert!(matches!(
        &all.take()[..],
        [WireFrame::Nack { code: WireErrorCode::Custom(code), .. }] if code == "UNKNOWN_KEY"
    ));
}

/// A snapshot replaces the rows of a client, so none of the committed ones may be missing.
#[test]
fn a_snapshot_has_every_committed_row_and_no_other() {
    const fn row(id: i64, v: i64) -> Row {
        Row { id, v }
    }
    let stored = || [row(0, 0), row(2, 1), row(1, 1)];
    let expected = [row(1, 1), row(2, 1), row(0, 0)].map(|r| r.to_wire());
    let by_id = |a: &Row, b: &Row| a.id.cmp(&b.id);
    let shown = |r: &Row| r.v > 0;

    let scope = Scope::new();
    let incremental = ReactiveCollection::with_filter(&scope, |r: &Row| r.id, by_id, shown);
    let pure = PureReactiveCollection::with_filter(&scope, |r: &Row| r.id, |r: &Row| r.id, shown);
    let edited = TransactionalCollection::with_filter(&scope, |r: &Row| r.id, by_id, shown);
    incremental.upsert_many(stored());
    pure.upsert_many(stored());
    edited.edit(|rows| stored().into_iter().for_each(|r| rows.upsert(r)));
    let mut layer = OptimisticLayer::new(&scope);
    edited.optimistic(&mut layer, |rows| {
        rows.upsert(row(3, 1));
        rows.delete(&1);
    });
    assert_eq!(edited.get_range(0, 9), [row(2, 1), row(3, 1)]);
    assert_eq!(
        CollectionBridgeTarget::snapshot_wire(&incremental),
        expected
    );
    assert_eq!(CollectionBridgeTarget::snapshot_wire(&pure), expected);
    assert_eq!(CollectionBridgeTarget::snapshot_wire(&edited), expected);
    // Also while the index is behind, as it is during a settlement.
    let read = edited.clone();
    layer.settle_with(|| {
        edited.edit(|rows| {
            rows.upsert(row(0, 9));
            rows.upsert(row(4, 0));
            rows.delete(&2);
        });
        let now = [row(0, 9), row(1, 1), row(4, 0)].map(|r| r.to_wire());
        assert_eq!(CollectionBridgeTarget::snapshot_wire(&read), now);
    });

    let scope = SyncScope::new();
    let incremental = SyncReactiveCollection::with_filter(&scope, |r: &Row| r.id, by_id, shown);
    let pure =
        SyncPureReactiveCollection::with_filter(&scope, |r: &Row| r.id, |r: &Row| r.id, shown);
    let edited = SyncTransactionalCollection::with_filter(&scope, |r: &Row| r.id, by_id, shown);
    incremental.upsert_many(stored());
    pure.upsert_many(stored());
    edited.edit(|rows| stored().into_iter().for_each(|r| rows.upsert(r)));
    let mut layer = SyncOptimisticLayer::new(&scope);
    edited.optimistic(&mut layer, |rows| rows.upsert(row(3, 1)));
    assert_eq!(edited.len(), 4);
    let snapshots = [
        SyncCollectionBridgeTarget::snapshot_wire(&incremental),
        SyncCollectionBridgeTarget::snapshot_wire(&pure),
        SyncCollectionBridgeTarget::snapshot_wire(&edited),
    ];
    assert_eq!(snapshots, [expected.clone(), expected.clone(), expected]);
    layer.revert();
}

#[test]
fn a_dropped_or_panicking_decision_refuses_the_transaction() {
    let scope = SyncScope::new();
    let x = sync_hydratable(&scope, "x", 0i64);
    let writer = scope.clone();
    let options = SyncWireAuthorityOptions::new().on_transaction(move |tx| {
        if tx.tx_id() == "panics" {
            let scope = writer.clone();
            tx.accept_with(move || {
                scope.set(x, 3);
                panic!("handler failed");
            });
        }
    });
    let authority = create_sync_wire_authority(&scope, options);
    let (wire, other) = (Wire::default(), Wire::default());
    let _peers = [
        authority.connect(wire.clone()),
        authority.connect(other.clone()),
    ];
    wire.hello(None, None);
    other.hello(None, None);
    wire.take();
    other.take();
    wire.patch("dropped", vec![set("x", 1)]);
    assert!(matches!(
        &wire.take()[..],
        [WireFrame::Nack {
            code: WireErrorCode::Internal,
            ..
        }]
    ));
    let deliver = || wire.patch("panics", vec![set("x", 2)]);
    std::panic::catch_unwind(core::panic::AssertUnwindSafe(deliver)).unwrap_err();
    // What it had written is there, so both have to know.
    assert_eq!(scope.get(x), 3);
    assert!(matches!(
        &other.take()[..],
        [WireFrame::Patch { seq: Some(1), patches, .. }] if patches[0].value == WireValue::Int(3)
    ));
    let frames = wire.take();
    assert!(matches!(
        frames.last(),
        Some(WireFrame::Nack { patches: Some(patches), .. }) if patches[0].value == WireValue::Int(3)
    ));
}

/// Threads of the server and of the clients write, while connections come and go.
#[test]
fn concurrent_writers_and_clients_converge() {
    use core::sync::atomic::AtomicBool;
    use std::thread;
    use std::time::Instant;
    use sync_types::{ClientEnd, Rows, ServerEnd, Slot};

    struct Node {
        scope: SyncScope,
        atoms: [SyncAtom<WireValue>; 3],
        object: SyncAtom<WireValue>,
        rows: Rows,
    }
    impl Node {
        fn new() -> Self {
            let scope = SyncScope::new();
            Self {
                atoms: KEYS.map(|key| sync_hydratable(&scope, key, WireValue::Int(0))),
                object: sync_hydratable(&scope, "obj", object(&[("p", 0)])),
                rows: Rows::new(&scope, |row| row.id, |a, b| a.id.cmp(&b.id)),
                scope,
            }
        }
        fn write(&self, rng: &Rng, value: i64) {
            let row = Row {
                id: rng.small(6),
                v: value,
            };
            match rng.below(5) {
                0 | 1 => self
                    .scope
                    .set(self.atoms[rng.index(3)], WireValue::Int(value)),
                2 => {
                    let field = ["p", "q", "r"][rng.index(3)];
                    self.scope
                        .update(self.object, |now| with_field(now, field, value));
                }
                3 => self.rows.upsert(row),
                _ => self.scope.batch(|| {
                    self.scope.set(self.atoms[0], WireValue::Int(value));
                    self.rows.upsert(row.clone());
                    drop(self.rows.delete(&((row.id + 1) % 6)));
                }),
            }
        }
        fn state(&self) -> (BTreeMap<String, WireValue>, Vec<Row>) {
            (
                sync_dehydrate(&self.scope),
                self.rows.get_range(0, usize::MAX),
            )
        }
    }

    for seed in seeds(6) {
        let server = Node::new();
        let options = SyncWireAuthorityOptions::new()
            .replay_size(64)
            .bind_collection("rows", server.rows.clone());
        let authority = create_sync_wire_authority(&server.scope, options);
        let clients: Vec<_> = (0..3u64)
            .map(|i| {
                let node = Node::new();
                let line = Arc::<Line>::default();
                let rng = Rng::new(seed * 100 + i);
                let slot = Slot::default();
                let end = ClientEnd(Arc::clone(&line), Arc::clone(&rng), slot.clone());
                let options = SyncWireSessionOptions::new()
                    .bind_collection("rows", node.rows.clone())
                    .max_gap_buffer(8);
                let session = create_sync_wire_session(&node.scope, end, options);
                (node, session, line, slot, rng)
            })
            .collect();
        let writing = AtomicBool::new(true);
        thread::scope(|threads| {
            let servers = (0..3u64).map(|i| {
                let (server, rng) = (&server, Rng::new(seed * 1000 + i));
                threads.spawn(move || {
                    for n in 0..150 {
                        server.write(&rng, n * 10 + rng.small(10));
                    }
                })
            });
            let writers: Vec<_> = servers
                .chain(clients.iter().map(|(node, _, _, _, rng)| {
                    threads.spawn(move || {
                        for n in 0..100 {
                            node.write(rng, -(n * 10 + rng.small(10)));
                        }
                    })
                }))
                .collect();
            for (i, (_, session, line, inbox, _)) in clients.iter().enumerate() {
                let (authority, writing) = (&authority, &writing);
                let rng = Rng::new(seed * 7 + i as u64);
                threads.spawn(move || {
                    let outlet = Slot::default();
                    let connect = |again: bool| {
                        let end = ServerEnd(Arc::clone(line), outlet.clone());
                        let peer = authority.connect(end);
                        *line.connected.lock().unwrap() = true;
                        *line.opened.lock().unwrap() = true;
                        if again {
                            session.handshake(None);
                        }
                        let waiting = core::mem::take(&mut *line.waiting.lock().unwrap());
                        line.up.lock().unwrap().extend(waiting);
                        peer
                    };
                    let mut peer = Some(connect(false));
                    let mut progress = Instant::now();
                    loop {
                        let running = writing.load(Ordering::Acquire);
                        let mut idle = true;
                        while let Some(frame) = pop(&line.up) {
                            outlet.deliver(&frame);
                            idle = false;
                        }
                        while let Some(frame) = pop(&line.down) {
                            inbox.deliver(&frame);
                            idle = false;
                        }
                        if running && rng.below(8) == 0 {
                            *line.connected.lock().unwrap() = false;
                            drop(peer.take());
                            line.up.lock().unwrap().clear();
                            line.down.lock().unwrap().clear();
                            thread::yield_now();
                            peer = Some(connect(true));
                        } else if !running
                            && idle
                            && line.is_idle()
                            && session.unanswered_count() == 0
                            && session.last_applied_seq() == authority.head_seq()
                        {
                            break;
                        }
                        if running || !idle {
                            progress = Instant::now();
                        }
                        assert!(
                            progress.elapsed().as_secs() < 10,
                            "seed {seed}, client {i} is stuck: {session:?}, {} waiting, {} unanswered, at {} of {}",
                            line.waiting.lock().unwrap().len(),
                            session.unanswered_count(),
                            session.last_applied_seq(),
                            authority.head_seq(),
                        );
                        thread::yield_now();
                    }
                    drop(peer);
                });
            }
            for writer in writers {
                writer.join().unwrap();
            }
            writing.store(false, Ordering::Release);
        });
        // The last answers of one client may have been commits for the others.
        for (i, (node, session, line, inbox, _)) in clients.iter().enumerate() {
            let outlet = Slot::default();
            let _peer = authority.connect(ServerEnd(Arc::clone(line), outlet.clone()));
            session.handshake(None);
            while !line.is_idle() {
                while let Some(frame) = pop(&line.up) {
                    outlet.deliver(&frame);
                }
                while let Some(frame) = pop(&line.down) {
                    inbox.deliver(&frame);
                }
            }
            assert_eq!(node.state(), server.state(), "seed {seed}, client {i}");
            assert_eq!(session.unanswered_count(), 0, "seed {seed}, client {i}");
            for (atom, own) in server.atoms.iter().zip(&node.atoms) {
                assert_eq!(node.scope.get(*own), server.scope.get(*atom));
            }
        }
    }
}

type Errors = Arc<Mutex<Vec<String>>>;

fn watch_errors(scope: &Scope, errors: Errors) -> HookGuard {
    use zwire::core::internal::{ScopeInstrumentation, register_instrumentation};
    let on_error = move |error: &str, _| errors.lock().unwrap().push(error.to_owned());
    register_instrumentation(
        scope,
        ScopeInstrumentation {
            on_error: Some(Rc::new(on_error)),
            ..ScopeInstrumentation::default()
        },
    )
}

fn watch_sync_errors(scope: &SyncScope, errors: Errors) -> SyncHookGuard {
    scope.on_error(move |error, _| errors.lock().unwrap().push(error.to_owned()))
}

/// What a restored authority shares, hides, and makes of it all, and what it refuses.
macro_rules! restarts {
    ($name:ident, $scope:ident, $hydratable:ident, $table:ident, $rows:ident, $create:ident,
     $options:ident, $dehydrate:ident, $watch:ident) => {
        #[test]
        fn $name() {
            let node = || {
                let scope = $scope::new();
                let x = $hydratable(&scope, "x", 0i64);
                let doubled = $hydratable(&scope, "doubled", 0i64);
                let secret = $hydratable(&scope, "secret", 0i64);
                let gone = $hydratable(&scope, "gone", 1i64);
                let table = $table::new(&scope, |r: &Row| r.id, |a, b| a.id.cmp(&b.id));
                let rows: $rows<Row, i64, _, _, _> = $rows::with_filter(
                    &scope,
                    |r: &Row| r.id,
                    |a: &Row, b: &Row| a.id.cmp(&b.id),
                    |r: &Row| r.v > 0,
                );
                rows.upsert(Row { id: 9, v: 9 });
                (scope, x, doubled, secret, gone, table, rows)
            };
            let options = |table: &$table<Row, i64>| {
                $options::new()
                    .filter(|key| key != "secret" && key != "table")
                    .bind_collection("table", table.clone())
            };
            let (scope, x, doubled, secret, _, table, rows) = node();
            let first = $create(
                &scope,
                options(&table)
                    .log_id("one")
                    .bind_collection("rows", rows.clone()),
            );
            scope.set(x, 1);
            scope.set(secret, 7);
            table.edit(|rows| rows.upsert(Row { id: 1, v: 1 }));
            rows.upsert(Row { id: 2, v: -2 });
            first.delete_key("gone");
            assert_eq!(first.head_seq(), 3, "what is hidden has no number");
            // What was just written is part of it.
            let taken = scope.batch(|| {
                scope.set(x, 2);
                first.checkpoint()
            });
            assert_eq!(taken.seq, 4);
            assert_eq!(taken.state["x"], WireValue::Int(2));
            assert_eq!(taken.state["secret"], WireValue::Int(7));
            assert_eq!(taken.deleted, ["gone"]);
            assert_eq!(taken.collections["table"].len(), 1);
            assert_eq!(taken.collections["rows"].len(), 2, "also the filtered row");
            drop(first);
            let _ = doubled;

            for log_id in [None, Some("one")] {
                let (scope, x, doubled, secret, _, table, rows) = node();
                let writer = scope.downgrade();
                let _effect = scope.effect(move |cx| {
                    let x = cx.get(x);
                    writer.upgrade()?.set(doubled, x * 2);
                    None
                });
                let mut options = options(&table)
                    .bind_collection("rows", rows.clone())
                    .restore(taken.clone());
                if let Some(log_id) = log_id {
                    options = options.log_id(log_id);
                }
                let next = $create(&scope, options);
                next.flush();
                let before = if log_id.is_some() { 4 } else { 0 };
                // Restoring is no commit, but clients have to learn what effects make of it.
                assert_eq!(next.head_seq(), before + 1, "{log_id:?}");
                assert_eq!((scope.get(x), scope.get(doubled)), (2, 4));
                assert_eq!(scope.get(secret), 7);
                assert!(!$dehydrate(&scope).contains_key("gone"));
                assert_eq!(table.get_range(0, 9), [Row { id: 1, v: 1 }]);
                assert_eq!(rows.get_range(0, 9), [Row { id: 9, v: 9 }]);
                let again = next.checkpoint();
                assert_eq!(again.collections, taken.collections);
                assert_eq!(again.deleted, taken.deleted);
            }

            // Keys may be registered later, and what does not decode is left out and reported.
            let scope = $scope::new();
            let mut broken = taken.clone();
            let row = WireValue::from_json(r#"{"id":1}"#).unwrap();
            broken.collections.insert("table".to_owned(), vec![row]);
            let table = $table::new(&scope, |r: &Row| r.id, |a, b| a.id.cmp(&b.id));
            table.edit(|rows| rows.upsert(Row { id: 5, v: 5 }));
            let errors = Arc::new(Mutex::new(Vec::new()));
            let _watch = $watch(&scope, Arc::clone(&errors));
            let next = $create(&scope, options(&table).restore(broken));
            assert_eq!(table.get_range(0, 9), [Row { id: 5, v: 5 }]);
            let errors = core::mem::take(&mut *errors.lock().unwrap());
            assert!(
                errors.len() == 1 && errors[0].contains("'table'"),
                "{errors:?}"
            );
            assert_eq!(next.checkpoint().state, taken.state);
            assert_eq!(scope.get($hydratable(&scope, "x", 0i64)), 2);
        }
    };
}

restarts!(
    a_restored_authority_goes_on,
    Scope,
    hydratable,
    TransactionalCollection,
    ReactiveCollection,
    create_wire_authority,
    WireAuthorityOptions,
    dehydrate,
    watch_errors
);
restarts!(
    a_restored_sync_authority_goes_on,
    SyncScope,
    sync_hydratable,
    SyncTransactionalCollection,
    SyncReactiveCollection,
    create_sync_wire_authority,
    SyncWireAuthorityOptions,
    sync_dehydrate,
    watch_sync_errors
);
