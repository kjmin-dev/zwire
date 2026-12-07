//! Zero-dependency Rust peer for the `examples/rust-ts-sync` cross-language demo.
//!
//! Communicates with `examples/rust-ts-sync/run.ts` over line-delimited JSON on stdin/stdout
//! using `zwire`'s native `dehydrate_json`, `SyncBridge`, and `ReactiveCollection`.

use std::cell::RefCell;
use std::io::{self, BufRead, Write};
use std::rc::Rc;

use zwire::prelude::*;

type RemoteListener = Rc<dyn Fn(&[StatePatch])>;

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
    for line in stdin.lock().lines() {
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
        } else if line == "CMD:QUIT" {
            break;
        }
    }

    bridge.dispose();
}
