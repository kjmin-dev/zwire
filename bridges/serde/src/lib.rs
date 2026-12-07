//! Optional `serde` serialization and deserialization bridge for [`zwire_protocol`].
//!
//! Converts `serde::{Serialize, Deserialize}` domain types to and from [`WireValue`] using
//! `zwire`'s canonical wire format (lossless decimal strings for `i64` / `u64` values outside
//! `±(2^53 - 1)`), and provides [`SerdeWire<T>`] to plug any `serde` type directly into
//! `zwire-protocol`'s [`WireCodec`]-based hydration and [`SyncBridge`](zwire_protocol::SyncBridge)
//! without adding any dependencies to the core `zwire` workspace.
#![forbid(unsafe_code)]
#![cfg_attr(not(feature = "std"), no_std)]
#![warn(missing_docs, missing_debug_implementations)]

extern crate alloc;

mod de;
mod ser;

use alloc::string::{String, ToString};
use core::fmt;
use core::ops::{Deref, DerefMut};
use serde::Serialize;
use serde::de::DeserializeOwned;
use zwire_protocol::{JsonError, WireCodec, WireError, WireValue};

pub use de::from_wire;
pub use ser::to_wire;

/// Serializes any [`serde::Serialize`] value directly into canonical compact RFC-8259 JSON.
pub fn to_wire_json<T: Serialize + ?Sized>(value: &T) -> Result<String, SerdeWireError> {
    to_wire(value).map(|wire| wire.to_json())
}

/// Parses canonical RFC-8259 JSON and deserializes it into `T` via [`WireValue`].
pub fn from_wire_json<T: DeserializeOwned>(json: &str) -> Result<T, SerdeWireError> {
    let wire = WireValue::from_json(json)?;
    from_wire(&wire)
}

/// Error returned when converting between `serde` types and [`WireValue`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerdeWireError {
    message: String,
    wire: Option<WireError>,
}

impl SerdeWireError {
    /// Creates a custom error message.
    pub fn custom(message: impl fmt::Display) -> Self {
        Self {
            message: message.to_string(),
            wire: None,
        }
    }

    /// Returns the underlying [`WireError`] when the failure originated from wire decoding.
    pub const fn wire_error(&self) -> Option<&WireError> {
        self.wire.as_ref()
    }
}

impl fmt::Display for SerdeWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl core::error::Error for SerdeWireError {}

impl From<WireError> for SerdeWireError {
    fn from(value: WireError) -> Self {
        Self {
            message: value.to_string(),
            wire: Some(value),
        }
    }
}

impl From<JsonError> for SerdeWireError {
    fn from(value: JsonError) -> Self {
        Self {
            message: value.to_string(),
            wire: None,
        }
    }
}

impl serde::ser::Error for SerdeWireError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::custom(msg)
    }
}

impl serde::de::Error for SerdeWireError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::custom(msg)
    }
}

/// Wrapper implementing [`WireCodec`] for any `T: Serialize + DeserializeOwned + 'static`.
///
/// This lets `serde`-derived domain types participate directly in `hydratable`, `sync_hydratable`,
/// and `SyncBridge` without manually implementing [`WireCodec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SerdeWire<T>(pub T);

impl<T> SerdeWire<T> {
    /// Wraps `value` in a [`SerdeWire`] adapter.
    pub const fn new(value: T) -> Self {
        Self(value)
    }

    /// Extracts the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T: Serialize> SerdeWire<T> {
    /// Fallibly encodes the wrapped value into a [`WireValue`].
    ///
    /// Prefer this over [`WireCodec::to_wire`] when you want to observe serialization errors
    /// instead of falling back to [`WireValue::Null`].
    pub fn try_to_wire(&self) -> Result<WireValue, SerdeWireError> {
        to_wire(&self.0)
    }
}

impl<T: DeserializeOwned> SerdeWire<T> {
    /// Fallibly decodes a [`WireValue`] into `SerdeWire<T>`, preserving full [`SerdeWireError`].
    pub fn try_from_wire(value: &WireValue) -> Result<Self, SerdeWireError> {
        from_wire::<T>(value).map(Self)
    }
}

impl<T: Serialize> Serialize for SerdeWire<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for SerdeWire<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self)
    }
}

impl<T> Deref for SerdeWire<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for SerdeWire<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T> From<T> for SerdeWire<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

/// [`WireCodec::to_wire`] is infallible and falls back to [`WireValue::Null`] if serialization
/// fails; call [`SerdeWire::try_to_wire`] or [`to_wire`] when fallible validation is required.
impl<T: Serialize + DeserializeOwned + 'static> WireCodec for SerdeWire<T> {
    fn to_wire(&self) -> WireValue {
        to_wire(&self.0).unwrap_or(WireValue::Null)
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        from_wire::<T>(value).map(Self).map_err(|err| {
            err.wire_error()
                .cloned()
                .unwrap_or(WireError::TypeMismatch {
                    expected: "serde wire value",
                })
        })
    }
}

/// `#[serde(with = "zwire_serde::wire_value")]` helper module for [`WireValue`].
pub mod wire_value {
    use alloc::string::ToString;
    use serde::ser::{self, SerializeMap, SerializeSeq};
    use serde::{Deserializer, Serializer};
    use zwire_protocol::WireValue;

    use crate::de::deserialize_wire_value;

    const MAX_SAFE_JSON_ABS: u64 = 1 << 53;

    /// Serializes a [`WireValue`] to any `serde::Serializer` preserving canonical 64-bit integer rules.
    pub fn serialize<S: Serializer>(value: &WireValue, serializer: S) -> Result<S::Ok, S::Error> {
        match value {
            WireValue::Null => serializer.serialize_unit(),
            WireValue::Bool(b) => serializer.serialize_bool(*b),
            WireValue::Int(i) => {
                if i.unsigned_abs() < MAX_SAFE_JSON_ABS {
                    serializer.serialize_i64(*i)
                } else {
                    serializer.serialize_str(&i.to_string())
                }
            }
            WireValue::Float(f) => {
                if !f.is_finite() {
                    return Err(ser::Error::custom("non-finite float cannot be serialized"));
                }
                serializer.serialize_f64(*f)
            }
            WireValue::String(s) => serializer.serialize_str(s),
            WireValue::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(&WireValueRef(item))?;
                }
                seq.end()
            }
            WireValue::Object(map) => {
                let mut m = serializer.serialize_map(Some(map.len()))?;
                for (k, v) in map {
                    m.serialize_entry(k, &WireValueRef(v))?;
                }
                m.end()
            }
        }
    }

    /// Deserializes a [`WireValue`] from any `serde::Deserializer`.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<WireValue, D::Error> {
        deserialize_wire_value(deserializer)
    }

    pub(super) struct WireValueRef<'a>(pub(super) &'a WireValue);

    impl serde::Serialize for WireValueRef<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serialize(self.0, serializer)
        }
    }
}

/// `#[serde(with = "zwire_serde::state_patch")]` helper module for [`StatePatch`](zwire_protocol::StatePatch).
pub mod state_patch {
    use serde::de::Error as _;
    use serde::{Deserializer, Serializer};
    use zwire_protocol::StatePatch;

    use super::wire_value;

    /// Serializes a [`StatePatch`] (`set`, `delete`, or `fields`) in canonical key order.
    pub fn serialize<S: Serializer>(patch: &StatePatch, serializer: S) -> Result<S::Ok, S::Error> {
        wire_value::serialize(&patch.to_wire(), serializer)
    }

    /// Deserializes and strictly validates a [`StatePatch`] (`set`, `delete`, or `fields`).
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<StatePatch, D::Error> {
        let wire = wire_value::deserialize(deserializer)?;
        StatePatch::from_wire(&wire).map_err(D::Error::custom)
    }
}

/// `#[serde(with = "zwire_serde::state_patch_batch")]` helper module for `Vec<StatePatch>`.
pub mod state_patch_batch {
    use alloc::vec::Vec;
    use core::fmt;
    use serde::de::{DeserializeSeed, SeqAccess, Visitor};
    use serde::ser::SerializeSeq;
    use serde::{Deserializer, Serializer};
    use zwire_protocol::StatePatch;

    use super::state_patch;

    struct PatchRef<'a>(&'a StatePatch);

    impl serde::Serialize for PatchRef<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            state_patch::serialize(self.0, serializer)
        }
    }

    struct PatchSeed;

    impl<'de> DeserializeSeed<'de> for PatchSeed {
        type Value = StatePatch;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<StatePatch, D::Error> {
            state_patch::deserialize(deserializer)
        }
    }

    /// Serializes a slice of [`StatePatch`] values as a JSON array in canonical key order.
    pub fn serialize<S: Serializer>(
        patches: &[StatePatch],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(patches.len()))?;
        for patch in patches {
            seq.serialize_element(&PatchRef(patch))?;
        }
        seq.end()
    }

    /// Deserializes a `Vec<StatePatch>` strictly validating every element.
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<StatePatch>, D::Error> {
        struct BatchVisitor;

        impl<'de> Visitor<'de> for BatchVisitor {
            type Value = Vec<StatePatch>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a sequence of StatePatch objects")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<StatePatch>, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1024));
                while let Some(patch) = seq.next_element_seed(PatchSeed)? {
                    out.push(patch);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_seq(BatchVisitor)
    }
}

/// `#[serde(with = "zwire_serde::hydrated_state")]` helper module for [`HydratedState`](zwire_protocol::HydratedState).
pub mod hydrated_state {
    use alloc::collections::BTreeMap;
    use alloc::string::String;
    use core::fmt;
    use serde::de::{DeserializeSeed, MapAccess, Visitor};
    use serde::ser::SerializeMap;
    use serde::{Deserializer, Serializer};
    use zwire_protocol::{HydratedState, WireValue};

    use super::wire_value::{WireValueRef, deserialize as deserialize_wire};

    struct WireSeed;

    impl<'de> DeserializeSeed<'de> for WireSeed {
        type Value = WireValue;

        fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<WireValue, D::Error> {
            deserialize_wire(deserializer)
        }
    }

    /// Serializes a [`HydratedState`] map with canonical wire integer rules.
    pub fn serialize<S: Serializer>(
        state: &HydratedState,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(state.len()))?;
        for (k, v) in state {
            map.serialize_entry(k, &WireValueRef(v))?;
        }
        map.end()
    }

    /// Deserializes a [`HydratedState`] map.
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<HydratedState, D::Error> {
        struct StateVisitor;

        impl<'de> Visitor<'de> for StateVisitor {
            type Value = HydratedState;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a HydratedState object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<HydratedState, A::Error> {
                let mut out = BTreeMap::new();
                while let Some(key) = map.next_key::<String>()? {
                    let value = map.next_value_seed(WireSeed)?;
                    out.insert(key, value);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_map(StateVisitor)
    }
}

/// `#[serde(with = "zwire_serde::wire_frame")]` helper module for [`WireFrame`](zwire_protocol::WireFrame).
pub mod wire_frame {
    use serde::de::Error as _;
    use serde::{Deserializer, Serializer};
    use zwire_protocol::WireFrame;

    use super::wire_value;

    /// Serializes a v5 [`WireFrame`] in canonical key order with lossless safe-integer rules.
    pub fn serialize<S: Serializer>(frame: &WireFrame, serializer: S) -> Result<S::Ok, S::Error> {
        wire_value::serialize(&frame.to_wire(), serializer)
    }

    /// Deserializes and strictly validates a v5 [`WireFrame`].
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<WireFrame, D::Error> {
        let wire = wire_value::deserialize(deserializer)?;
        WireFrame::from_wire(&wire).map_err(D::Error::custom)
    }
}

/// `#[serde(with = "zwire_serde::collection_patch")]` helper module for
/// [`CollectionPatch`](zwire_protocol::CollectionPatch).
pub mod collection_patch {
    use serde::de::Error as _;
    use serde::{Deserializer, Serializer};
    use zwire_protocol::CollectionPatch;

    use super::wire_value;

    /// Serializes a [`CollectionPatch`] in canonical key order.
    pub fn serialize<S: Serializer>(
        patch: &CollectionPatch,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        wire_value::serialize(&patch.to_wire(), serializer)
    }

    /// Deserializes and strictly validates a [`CollectionPatch`].
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<CollectionPatch, D::Error> {
        let wire = wire_value::deserialize(deserializer)?;
        CollectionPatch::from_wire(&wire).map_err(D::Error::custom)
    }
}

/// `#[serde(with = "zwire_serde::collection_patch_batch")]` helper module for `Vec<CollectionPatch>`.
pub mod collection_patch_batch {
    use alloc::vec::Vec;
    use core::fmt;
    use serde::de::{DeserializeSeed, SeqAccess, Visitor};
    use serde::ser::SerializeSeq;
    use serde::{Deserializer, Serialize, Serializer};
    use zwire_protocol::CollectionPatch;

    struct PatchRef<'a>(&'a CollectionPatch);

    impl Serialize for PatchRef<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            super::collection_patch::serialize(self.0, serializer)
        }
    }

    struct PatchSeed;

    impl<'de> DeserializeSeed<'de> for PatchSeed {
        type Value = CollectionPatch;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<CollectionPatch, D::Error> {
            super::collection_patch::deserialize(deserializer)
        }
    }

    /// Serializes a slice of [`CollectionPatch`] values as a JSON array in canonical key order.
    pub fn serialize<S: Serializer>(
        patches: &[CollectionPatch],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(patches.len()))?;
        for patch in patches {
            seq.serialize_element(&PatchRef(patch))?;
        }
        seq.end()
    }

    /// Deserializes a `Vec<CollectionPatch>` strictly validating every element.
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<CollectionPatch>, D::Error> {
        struct BatchVisitor;

        impl<'de> Visitor<'de> for BatchVisitor {
            type Value = Vec<CollectionPatch>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a sequence of CollectionPatch objects")
            }

            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Vec<CollectionPatch>, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1024));
                while let Some(patch) = seq.next_element_seed(PatchSeed)? {
                    out.push(patch);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_seq(BatchVisitor)
    }
}

#[cfg(test)]
mod tests {
    use alloc::collections::BTreeMap;
    use alloc::format;
    use alloc::vec;
    use serde::{Deserialize, Serialize};
    use zwire::prelude::*;
    use zwire_protocol::WireError;

    use super::{
        SerdeWire, SerdeWireError, from_wire, from_wire_json, state_patch, to_wire, to_wire_json,
        wire_value,
    };

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum Kind {
        Empty,
        Tag(String),
        Pair(i32, bool),
        Detail { score: u64, note: Option<String> },
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Record {
        id: i64,
        seq: u64,
        small: i16,
        ratio: f32,
        flags: (bool, u8),
        tags: Vec<String>,
        meta: BTreeMap<String, i32>,
        kind: Kind,
    }

    #[test]
    fn roundtrips_structs_enums_maps_tuples_and_lossless_64bit_integers() {
        let mut meta = BTreeMap::new();
        meta.insert("alpha".to_owned(), -7);
        meta.insert("beta".to_owned(), 42);
        let original = Record {
            id: i64::MIN,
            seq: u64::MAX,
            small: -321,
            ratio: 2.5,
            flags: (true, 250),
            tags: vec!["one".to_owned(), "한글/Ω".to_owned()],
            meta,
            kind: Kind::Detail {
                score: (1_u64 << 53) + 5,
                note: Some("ok".to_owned()),
            },
        };

        let wire = to_wire(&original).expect("serialize to WireValue");
        let obj = wire.as_object().expect("WireValue::Object");
        assert_eq!(obj["id"], WireValue::String(i64::MIN.to_string()));
        assert_eq!(obj["seq"], WireValue::String(u64::MAX.to_string()));
        let detail = obj["kind"].as_object().unwrap()["Detail"]
            .as_object()
            .unwrap();
        assert_eq!(
            detail["score"],
            WireValue::String(((1_u64 << 53) + 5).to_string())
        );

        let decoded: Record = from_wire(&wire).expect("deserialize from WireValue");
        assert_eq!(decoded, original);

        for variant in [
            Kind::Empty,
            Kind::Tag("hi".to_owned()),
            Kind::Pair(9, false),
        ] {
            let w = to_wire(&variant).unwrap();
            let round: Kind = from_wire(&w).unwrap();
            assert_eq!(round, variant);
        }

        // Exact ±(2^53) boundaries
        let max_safe_plus: i64 = 1_i64 << 53;
        let min_safe_minus: i64 = -(1_i64 << 53);
        assert_eq!(
            to_wire(&max_safe_plus).unwrap(),
            WireValue::String("9007199254740992".to_owned())
        );
        assert_eq!(
            to_wire(&min_safe_minus).unwrap(),
            WireValue::String("-9007199254740992".to_owned())
        );
        assert_eq!(
            from_wire::<i64>(&to_wire(&max_safe_plus).unwrap()).unwrap(),
            max_safe_plus
        );
        assert_eq!(
            from_wire::<i64>(&to_wire(&min_safe_minus).unwrap()).unwrap(),
            min_safe_minus
        );
    }

    #[test]
    fn serde_wire_works_with_scope_and_sync_scope_hydration() {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
        struct Session {
            user: String,
            seq: u64,
        }

        let scope = Scope::new();
        let a = hydratable(
            &scope,
            "session",
            SerdeWire::new(Session {
                user: "Ada".to_owned(),
                seq: 1_u64 << 60,
            }),
        );
        let json = dehydrate_json(&scope);

        let scope2 = Scope::new();
        hydrate_json(&scope2, &json).unwrap();
        let b = hydratable(&scope2, "session", SerdeWire::new(Session::default()));
        assert_eq!(*scope2.get(b), *scope.get(a));

        let sync_scope = SyncScope::new();
        let s_atom = sync_hydratable(
            &sync_scope,
            "session",
            SerdeWire::new(Session {
                user: "Grace".to_owned(),
                seq: u64::MAX,
            }),
        );
        let sync_json = sync_dehydrate_json(&sync_scope);

        let sync_scope2 = SyncScope::new();
        sync_hydrate_json(&sync_scope2, &sync_json).unwrap();
        let s_atom2 = sync_hydratable(&sync_scope2, "session", SerdeWire::new(Session::default()));
        assert_eq!(*sync_scope2.get(s_atom2), *sync_scope.get(s_atom));
    }

    #[test]
    fn wire_value_and_state_patch_serde_helpers_roundtrip() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Envelope {
            #[serde(with = "wire_value")]
            payload: WireValue,
            #[serde(with = "state_patch")]
            patch: StatePatch,
        }

        let env = Envelope {
            payload: WireValue::Array(vec![
                WireValue::Null,
                WireValue::Bool(true),
                WireValue::Int(123),
                WireValue::String((1_i64 << 53).to_string()),
                WireValue::Float(1.5),
            ]),
            patch: StatePatch::set("count", WireValue::Int(42), PatchOrigin::Remote, "srv:9"),
        };

        let encoded = to_wire(&env).unwrap();
        let obj = encoded.as_object().unwrap();
        assert_eq!(
            obj["patch"].as_object().unwrap()["txId"],
            WireValue::String("srv:9".to_owned())
        );
        let decoded: Envelope = from_wire(&encoded).unwrap();
        assert_eq!(decoded, env);
    }

    #[test]
    fn supports_borrowed_deserialization_numeric_bool_map_keys_and_json_helpers() {
        #[derive(Debug, PartialEq, Deserialize)]
        struct Borrowed<'a> {
            name: &'a str,
            #[serde(borrow)]
            tag: alloc::borrow::Cow<'a, str>,
        }

        let wire = WireValue::object([
            ("name", WireValue::from("Ada")),
            ("tag", WireValue::from("zero-copy")),
        ]);
        let decoded: Borrowed<'_> = from_wire(&wire).expect("borrowed deserialize");
        assert_eq!(
            decoded,
            Borrowed {
                name: "Ada",
                tag: alloc::borrow::Cow::Borrowed("zero-copy"),
            }
        );
        assert!(matches!(decoded.tag, alloc::borrow::Cow::Borrowed(_)));

        let mut u32_map = BTreeMap::new();
        u32_map.insert(7_u32, "seven".to_owned());
        u32_map.insert(42_u32, "forty-two".to_owned());
        let wire_u32 = to_wire(&u32_map).unwrap();
        assert_eq!(
            from_wire::<BTreeMap<u32, String>>(&wire_u32).unwrap(),
            u32_map
        );

        let mut i64_map = BTreeMap::new();
        i64_map.insert(i64::MIN, -1_i64);
        i64_map.insert(i64::MAX, 1_i64);
        let json_i64 = to_wire_json(&i64_map).unwrap();
        assert_eq!(
            from_wire_json::<BTreeMap<i64, i64>>(&json_i64).unwrap(),
            i64_map
        );

        let mut bool_map = BTreeMap::new();
        bool_map.insert(false, 0_u8);
        bool_map.insert(true, 1_u8);
        let json_bool = to_wire_json(&bool_map).unwrap();
        assert_eq!(
            from_wire_json::<BTreeMap<bool, u8>>(&json_bool).unwrap(),
            bool_map
        );

        assert!(from_wire_json::<BTreeMap<u32, String>>("{invalid").is_err());

        let wrapped = SerdeWire::new(u32_map);
        assert_eq!(wrapped.try_to_wire().unwrap(), wire_u32);
    }

    #[test]
    fn rejects_compound_map_keys_out_of_range_and_missing_fields() {
        let mut bad_map = BTreeMap::new();
        bad_map.insert((1_i32, 2_i32), "pair");
        let err = to_wire(&bad_map).unwrap_err();
        assert!(format!("{err}").contains("map keys"));
        assert!(SerdeWire::new(bad_map).try_to_wire().is_err());

        let huge = WireValue::Int(300);
        let overflow: Result<u8, SerdeWireError> = from_wire(&huge);
        assert_eq!(
            overflow.unwrap_err().wire_error(),
            Some(&WireError::OutOfRange)
        );

        #[derive(Debug, Deserialize)]
        struct NeedBoth {
            _a: i32,
            _b: i32,
        }
        let mut partial = BTreeMap::new();
        partial.insert("_a".to_owned(), WireValue::Int(1));
        assert!(from_wire::<NeedBoth>(&WireValue::Object(partial)).is_err());
    }

    #[test]
    fn wire_value_and_state_patch_strict_json_rules() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct WireWrap {
            #[serde(with = "crate::wire_value")]
            v: WireValue,
        }

        let big = WireWrap {
            v: WireValue::Int(i64::MAX),
        };
        let big_json = to_wire_json(&big).unwrap();
        assert_eq!(big_json, format!(r#"{{"v":"{}"}}"#, i64::MAX));

        let nan = WireWrap {
            v: WireValue::Float(f64::NAN),
        };
        assert!(to_wire_json(&nan).is_err());
        assert!(to_wire(&f64::INFINITY).is_err());

        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct PatchWrap {
            #[serde(with = "crate::state_patch")]
            p: zwire_protocol::StatePatch,
        }

        let pw = PatchWrap {
            p: zwire_protocol::StatePatch::set(
                "k",
                WireValue::Int(7),
                zwire_protocol::PatchOrigin::Local,
                "tx1",
            ),
        };
        let pjson = to_wire_json(&pw).unwrap();
        assert_eq!(
            pjson,
            r#"{"p":{"key":"k","origin":"local","txId":"tx1","value":7}}"#
        );
        assert_eq!(from_wire_json::<PatchWrap>(&pjson).unwrap(), pw);

        // Reject unknown fields and empty key/txId.
        assert!(
            from_wire_json::<PatchWrap>(
                r#"{"p":{"key":"k","origin":"local","txId":"tx1","value":7,"extra":1}}"#
            )
            .is_err()
        );
        assert!(
            from_wire_json::<PatchWrap>(
                r#"{"p":{"key":"","origin":"local","txId":"tx1","value":7}}"#
            )
            .is_err()
        );
    }

    #[test]
    fn supports_128bit_batch_hydrated_state_and_serde_wire_traits() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct BigNums {
            a: i128,
            b: u128,
            c: i128,
        }
        let nums = BigNums {
            a: i128::MIN,
            b: u128::MAX,
            c: 42,
        };
        let wire = to_wire(&nums).unwrap();
        assert_eq!(from_wire::<BigNums>(&wire).unwrap(), nums);

        let wrapped = SerdeWire::new(nums);
        let w2 = to_wire(&wrapped).unwrap();
        assert_eq!(SerdeWire::<BigNums>::try_from_wire(&w2).unwrap(), wrapped);

        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Envelope {
            #[serde(with = "crate::state_patch_batch")]
            batch: Vec<zwire_protocol::StatePatch>,
            #[serde(with = "crate::hydrated_state")]
            snapshot: zwire_protocol::HydratedState,
        }

        let mut snapshot = BTreeMap::new();
        snapshot.insert("k".to_owned(), WireValue::Int(1));
        let env = Envelope {
            batch: vec![zwire_protocol::StatePatch::set(
                "k",
                WireValue::Int(2),
                zwire_protocol::PatchOrigin::Remote,
                "tx9",
            )],
            snapshot,
        };
        let json = to_wire_json(&env).unwrap();
        assert_eq!(from_wire_json::<Envelope>(&json).unwrap(), env);
    }

    #[test]
    fn v5_wire_frame_deltas_and_collection_patches_roundtrip() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct V5Envelope {
            #[serde(with = "crate::wire_frame")]
            frame: zwire_protocol::WireFrame,
            #[serde(with = "crate::collection_patch_batch")]
            collections: Vec<zwire_protocol::CollectionPatch>,
        }

        let mut fields = BTreeMap::new();
        fields.insert("theme".to_owned(), WireValue::String("dark".to_owned()));
        let frame = zwire_protocol::WireFrame::Patch {
            seq: Some(3),
            tx_id: "tx_batch".to_owned(),
            requires_ack: None,
            patches: vec![
                zwire_protocol::StatePatch::delete(
                    "token",
                    zwire_protocol::PatchOrigin::Local,
                    "tx_del",
                ),
                zwire_protocol::StatePatch::fields(
                    "prefs",
                    fields,
                    vec!["legacy".to_owned()],
                    zwire_protocol::PatchOrigin::Local,
                    "tx_fields",
                ),
            ],
            collections: vec![zwire_protocol::CollectionPatch::upsert(
                "orders",
                WireValue::Int(100),
                zwire_protocol::PatchOrigin::Local,
                "tx_col",
            )],
        };
        let env = V5Envelope {
            frame,
            collections: vec![zwire_protocol::CollectionPatch::clear(
                "orders",
                zwire_protocol::PatchOrigin::Remote,
                "tx_clr",
            )],
        };
        let json = to_wire_json(&env).unwrap();
        assert_eq!(from_wire_json::<V5Envelope>(&json).unwrap(), env);
    }
}

#[cfg(all(doctest, feature = "std"))]
#[doc = include_str!("../README.md")]
mod readme_doctests {}
