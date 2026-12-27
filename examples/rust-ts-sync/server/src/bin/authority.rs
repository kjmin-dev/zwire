//! A `SyncWireAuthority` for any number of TypeScript clients, with two threads for each connection.
//!
//! `examples/rust-ts-sync/authority.ts` starts it, connects the clients, and tells it what to do
//! next over stdin. Clients send one line with their role, and then one `WireFrame` per line in both
//! directions. The process keeps nothing on its own: `CHECKPOINT` prints what `RESTORE` needs.

use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;

use zwire::core::SyncCleanupFn;
use zwire::prelude::*;

#[path = "../order.rs"]
mod order;
use order::V5Order;

type OnFrame = Arc<dyn Fn(&WireFrame) + Send + Sync>;
type Filter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Decides on transactions, at once or when it is told to.
struct Desk {
    scope: SyncScope,
    balance: SyncAtom<i64>,
    /// While decisions are paused, the transactions that wait for them.
    waiting: Mutex<Option<Vec<SyncWireTransaction>>>,
}

impl Desk {
    fn receive(&self, tx: SyncWireTransaction) {
        let mut waiting = lock(&self.waiting);
        if let Some(waiting) = &mut *waiting {
            waiting.push(tx);
            return;
        }
        drop(waiting);
        self.decide(tx);
    }

    fn decide(&self, tx: SyncWireTransaction) {
        let request = tx.patches().iter().find(|p| p.key == "withdraw");
        let is_free = |row: &CollectionPatch| {
            let item = row.item.as_ref().map(V5Order::from_wire);
            item.is_some_and(|order| order.is_ok_and(|order| order.price <= 0))
        };
        if let Some(amount) = request.and_then(|p| p.value.as_i64()) {
            // "100 less" and not "900", so that the withdrawals of two clients add up. Doing it
            // twice would be wrong: the authority has to recognize a transaction that comes again.
            let (scope, balance) = (self.scope.clone(), self.balance);
            tx.accept_with(move || scope.update(balance, move |now| now - amount));
        } else if tx.collections().iter().any(is_free) {
            let reason = Some("an order needs a price".to_owned());
            tx.reject(WireErrorCode::Conflict, reason, Some(false));
        } else {
            tx.accept();
        }
    }
}

struct Room {
    scope: SyncScope,
    ticks: SyncAtom<i64>,
    orders: SyncTransactionalCollection<V5Order, String>,
    desk: Arc<Desk>,
    authority: SyncWireAuthority,
    /// Shared by all guests, and with it the frames that are encoded for them.
    guests: Filter,
}

impl Room {
    fn open(restore: Option<WireCheckpoint>) -> Self {
        let scope = SyncScope::new();
        let balance = sync_hydratable(&scope, "balance", 1_000_i64);
        // Clients write here what they want to withdraw. The server never does.
        let _ = sync_hydratable(&scope, "withdraw", 0_i64);
        let _ = sync_hydratable(&scope, "note", String::new());
        let _ = sync_hydratable(&scope, "audit", String::from("secret"));
        let ticks = sync_hydratable(&scope, "ticks", 0_i64);
        let orders = SyncTransactionalCollection::new(
            &scope,
            |order: &V5Order| order.id.clone(),
            |a, b| a.id.cmp(&b.id),
        );
        let desk = Arc::new(Desk {
            scope: scope.clone(),
            balance,
            waiting: Mutex::default(),
        });
        let on_transaction = Arc::clone(&desk);
        let mut options = SyncWireAuthorityOptions::new()
            .max_undecided(8)
            .heartbeat_ms(1_000)
            .bind_collection("orders", orders.clone())
            .on_transaction(move |tx| on_transaction.receive(tx));
        if let Some(checkpoint) = restore {
            options = options.restore(checkpoint);
        }
        Self {
            authority: create_sync_wire_authority(&scope, options),
            guests: Arc::new(|key| key != "audit"),
            scope,
            ticks,
            orders,
            desk,
        }
    }

    /// Serves one client until its connection ends.
    fn serve(&self, stream: TcpStream) -> io::Result<()> {
        stream.set_nodelay(true)?;
        let mut lines = BufReader::new(stream.try_clone()?).lines();
        // A real server would check a token here.
        let Some(role) = lines.next().transpose()? else {
            return Ok(());
        };
        let (outbox, frames) = mpsc::channel::<Arc<str>>();
        let inbox = Arc::<Mutex<Option<OnFrame>>>::default();
        let line = Line {
            outbox,
            inbox: Arc::clone(&inbox),
        };
        // Disconnects the client when it is dropped.
        let _peer = if role == "guest" {
            self.authority
                .connect_filtered(line, Arc::clone(&self.guests))
        } else {
            self.authority.connect(line)
        };
        thread::spawn(move || {
            let mut stream = stream;
            for json in frames {
                if stream.write_all(format!("{json}\n").as_bytes()).is_err() {
                    break;
                }
            }
        });
        for text in lines {
            let Ok(frame) = WireFrame::from_json(&text?) else {
                break;
            };
            // Release the lock before the call, which runs transactions and effects.
            let on_frame = lock(&inbox).clone();
            if let Some(on_frame) = on_frame {
                on_frame(&frame);
            }
        }
        Ok(())
    }

    /// Commits of the server itself, by several threads at once.
    fn work(&self, commits: i64) {
        thread::scope(|threads| {
            for worker in 0..3 {
                threads.spawn(move || {
                    for n in 0..commits {
                        self.scope.batch(|| {
                            self.scope.update(self.ticks, |ticks| ticks + 1);
                            self.orders.edit(|orders| {
                                orders.upsert(V5Order {
                                    id: format!("srv-{worker}-{}", n % 5),
                                    price: 1 + n,
                                });
                            });
                        });
                    }
                });
            }
        });
    }
}

/// One connection. `send` only hands the text over and never waits for the network.
struct Line {
    outbox: Sender<Arc<str>>,
    inbox: Arc<Mutex<Option<OnFrame>>>,
}

impl SyncWireFrameAdapter for Line {
    fn send(&self, frame: &WireFrame) {
        let _ = self.outbox.send(frame.to_json().into());
    }

    fn send_shared(&self, frame: &SharedFrame) {
        let _ = self.outbox.send(frame.json());
    }

    fn subscribe(&self, on_frame: OnFrame) -> SyncCleanupFn {
        *lock(&self.inbox) = Some(on_frame);
        let inbox = Arc::clone(&self.inbox);
        Box::new(move || {
            let gone = lock(&inbox).take();
            drop(gone);
        })
    }
}

fn say(text: &str) {
    println!("{text}");
    let _ = io::stdout().flush();
}

fn main() -> io::Result<()> {
    let mut commands = io::stdin().lines();
    let first = commands.next().transpose()?.unwrap_or_default();
    let restore = first
        .strip_prefix("RESTORE:")
        .map(|json| WireCheckpoint::from_json(json).expect("a checkpoint of an earlier authority"));
    let room = Arc::new(Room::open(restore));

    let listener = TcpListener::bind("127.0.0.1:0")?;
    say(&format!("LISTENING:{}", listener.local_addr()?.port()));
    let clients = Arc::clone(&room);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let room = Arc::clone(&clients);
            thread::spawn(move || room.serve(stream));
        }
    });

    for command in commands {
        let command = command?;
        if let Some(commits) = command.strip_prefix("WORK:") {
            room.work(commits.parse().expect("number of commits"));
            say("WORKED");
        } else if command == "PAUSE" {
            lock(&room.desk.waiting).get_or_insert_default();
            say("PAUSED");
        } else if command == "DECIDE" {
            let waiting = lock(&room.desk.waiting).take().unwrap_or_default();
            say(&format!("DECIDING:{}", waiting.len()));
            for tx in waiting {
                room.desk.decide(tx);
            }
        } else if command == "CHECKPOINT" {
            say(&format!(
                "CHECKPOINT:{}",
                room.authority.checkpoint().to_json()
            ));
        }
    }
    // The end of stdin ends the process, whatever the connections are doing.
    Ok(())
}
