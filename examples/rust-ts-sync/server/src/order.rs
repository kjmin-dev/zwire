//! A row that both languages know.

use std::collections::BTreeMap;

use zwire::prelude::{WireCodec, WireValue};
use zwire::protocol::WireError;

#[derive(Clone, Debug, PartialEq)]
pub struct V5Order {
    pub id: String,
    pub price: i64,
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
