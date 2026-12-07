//! The authoritative order book used by the React web client.
#![forbid(unsafe_code)]

use std::cmp::Ordering;
use wasm_bindgen::prelude::*;
use zwire::prelude::*;
use zwire_wasm::WireScope;

type Bid = (u32, u32);
type Bids = ReactiveCollection<Bid, u32, fn(&Bid) -> u32, fn(&Bid, &Bid) -> Ordering>;

#[wasm_bindgen]
pub struct OrderBook {
    scope: Scope,
    bids: Bids,
    best: Atom<u32>,
    balance: Atom<u32>,
    note: Atom<String>,
}

#[wasm_bindgen]
impl OrderBook {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        let scope = Scope::new();
        let bids: Bids = ReactiveCollection::new(&scope, |bid| bid.0, |a, b| b.1.cmp(&a.1));
        bids.upsert_many([(1, 100), (2, 110)]);
        let best = hydratable(&scope, "best", bids.get_top_k(1).first().map_or(0, |b| b.1));
        let balance = hydratable(&scope, "balance", 1_000);
        hydratable(&scope, "ticket", 0_u64);
        let note = hydratable(&scope, "note", String::new());
        Self {
            scope,
            bids,
            best,
            balance,
            note,
        }
    }

    pub fn connect(&self, namespace: String) -> WireScope {
        WireScope::connect(&self.scope, namespace)
    }

    #[wasm_bindgen(js_name = updateMarket)]
    pub fn update_market(&self) {
        self.scope.batch(|| {
            let next_bid = self.scope.get(self.best).saturating_add(15);
            self.bids.upsert((3, next_bid));
            self.scope
                .set(self.best, self.bids.get_top_k(1).first().map_or(0, |b| b.1));
            self.scope.set(
                self.balance,
                self.scope.get(self.balance).saturating_add(500),
            );
        });
    }

    pub fn note(&self) -> String {
        self.scope.get(self.note)
    }
}

impl Default for OrderBook {
    fn default() -> Self {
        Self::new()
    }
}
