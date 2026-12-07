//! The authoritative order book used by the React web client.
#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::BTreeMap;
use wasm_bindgen::prelude::*;
use zwire::prelude::*;
use zwire::protocol::WireError;
use zwire_wasm::WireScope;

#[derive(Clone, PartialEq, Eq)]
struct Bid {
    id: u32,
    price: u32,
}

impl WireCodec for Bid {
    fn to_wire(&self) -> WireValue {
        let mut map = BTreeMap::new();
        map.insert("id".to_owned(), self.id.to_wire());
        map.insert("price".to_owned(), self.price.to_wire());
        WireValue::Object(map)
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let obj = value
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "object" })?;
        let id = obj
            .get("id")
            .ok_or(WireError::MissingField("id"))
            .and_then(u32::from_wire)?;
        let price = obj
            .get("price")
            .ok_or(WireError::MissingField("price"))
            .and_then(u32::from_wire)?;
        Ok(Self { id, price })
    }
}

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
        let bids: Bids =
            ReactiveCollection::new(&scope, |bid| bid.id, |a, b| b.price.cmp(&a.price));
        bids.upsert_many([Bid { id: 1, price: 100 }, Bid { id: 2, price: 110 }]);
        let best = hydratable(
            &scope,
            "best",
            bids.get_top_k(1).first().map_or(0, |b| b.price),
        );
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
        let wire = WireScope::connect(&self.scope, namespace);
        wire.attach_collection("bids", self.bids.clone());
        wire
    }

    #[wasm_bindgen(js_name = updateMarket)]
    pub fn update_market(&self) {
        self.scope.batch(|| {
            let next_bid = self.scope.get(self.best).saturating_add(15);
            self.bids.upsert(Bid {
                id: 3,
                price: next_bid,
            });
            self.scope.set(
                self.best,
                self.bids.get_top_k(1).first().map_or(0, |b| b.price),
            );
            self.scope.set(
                self.balance,
                self.scope.get(self.balance).saturating_add(500),
            );
        });
    }

    pub fn note(&self) -> String {
        self.scope.get(self.note)
    }

    #[wasm_bindgen(js_name = effectiveBalance)]
    pub fn effective_balance(&self) -> u32 {
        self.scope.get(self.balance)
    }

    #[wasm_bindgen(js_name = bidCount)]
    pub fn bid_count(&self) -> usize {
        self.bids.len()
    }
}

impl Default for OrderBook {
    fn default() -> Self {
        Self::new()
    }
}
