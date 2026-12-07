use alloc::borrow::ToOwned;
use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;
use core::slice;
use serde::Deserialize;
use serde::de::{
    self, DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor,
};
use zwire_protocol::{WireCodec, WireError, WireValue};

use crate::SerdeWireError;

/// Deserializes a [`WireValue`] into any [`serde::Deserialize`] type, supporting zero-copy
/// borrowed `&str` and `Cow<str>` fields from `value`.
///
/// Decodes base-10 integer strings produced for `i64` / `u64` values outside `±(2^53 - 1)`
/// and enforces target integer and floating-point bounds via [`WireCodec::from_wire`].
pub fn from_wire<'de, T: Deserialize<'de>>(value: &'de WireValue) -> Result<T, SerdeWireError> {
    T::deserialize(WireDeserializer(value))
}

#[derive(Clone, Copy)]
struct WireDeserializer<'de>(&'de WireValue);

impl<'de> Deserializer<'de> for WireDeserializer<'de> {
    type Error = SerdeWireError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        match self.0 {
            WireValue::Null => visitor.visit_unit(),
            WireValue::Bool(b) => visitor.visit_bool(*b),
            WireValue::Int(i) => visitor.visit_i64(*i),
            WireValue::Float(f) => visitor.visit_f64(*f),
            WireValue::String(s) => visitor.visit_borrowed_str(s),
            WireValue::Array(items) => visitor.visit_seq(WireSeqAccess { iter: items.iter() }),
            WireValue::Object(map) => visitor.visit_map(WireMapAccess {
                iter: map.iter(),
                pending_value: None,
            }),
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_bool(bool::from_wire(self.0)?)
    }

    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let wide = i64::from_wire(self.0)?;
        let narrow = i8::try_from(wide).map_err(|_| WireError::OutOfRange)?;
        visitor.visit_i8(narrow)
    }

    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let wide = i64::from_wire(self.0)?;
        let narrow = i16::try_from(wide).map_err(|_| WireError::OutOfRange)?;
        visitor.visit_i16(narrow)
    }

    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let wide = i64::from_wire(self.0)?;
        let narrow = i32::try_from(wide).map_err(|_| WireError::OutOfRange)?;
        visitor.visit_i32(narrow)
    }

    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_i64(i64::from_wire(self.0)?)
    }

    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let val = match self.0 {
            WireValue::Int(i) => i128::from(*i),
            WireValue::String(s) => {
                let digits = s.strip_prefix('-').unwrap_or(s);
                if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(WireError::TypeMismatch { expected: "i128" }.into());
                }
                s.parse::<i128>().map_err(|_| WireError::OutOfRange)?
            }
            WireValue::Float(f) if f.is_finite() && f % 1.0 == 0.0 => {
                if *f < (i128::MIN as f64)
                    || *f >= 170_141_183_460_469_231_731_687_303_715_884_105_728.0
                {
                    return Err(WireError::OutOfRange.into());
                }
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "finiteness, integrality, and range checked above"
                )]
                let n = *f as i128;
                n
            }
            WireValue::Float(_) => return Err(WireError::OutOfRange.into()),
            _ => return Err(WireError::TypeMismatch { expected: "i128" }.into()),
        };
        visitor.visit_i128(val)
    }

    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let wide = u64::from_wire(self.0)?;
        let narrow = u8::try_from(wide).map_err(|_| WireError::OutOfRange)?;
        visitor.visit_u8(narrow)
    }

    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let wide = u64::from_wire(self.0)?;
        let narrow = u16::try_from(wide).map_err(|_| WireError::OutOfRange)?;
        visitor.visit_u16(narrow)
    }

    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let wide = u64::from_wire(self.0)?;
        let narrow = u32::try_from(wide).map_err(|_| WireError::OutOfRange)?;
        visitor.visit_u32(narrow)
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_u64(u64::from_wire(self.0)?)
    }

    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let val = match self.0 {
            WireValue::Int(i) => u128::try_from(*i).map_err(|_| WireError::OutOfRange)?,
            WireValue::String(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => {
                s.parse::<u128>().map_err(|_| WireError::OutOfRange)?
            }
            WireValue::String(s)
                if s.strip_prefix('-')
                    .is_some_and(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit())) =>
            {
                return Err(WireError::OutOfRange.into());
            }
            WireValue::Float(f) if f.is_finite() && *f >= 0.0 && f % 1.0 == 0.0 => {
                if *f >= 340_282_366_920_938_463_463_374_607_431_768_211_456.0 {
                    return Err(WireError::OutOfRange.into());
                }
                #[expect(
                    clippy::cast_possible_truncation,
                    clippy::cast_sign_loss,
                    reason = "finiteness, non-negativity, integrality, and range checked above"
                )]
                let n = *f as u128;
                n
            }
            WireValue::Float(_) => return Err(WireError::OutOfRange.into()),
            _ => return Err(WireError::TypeMismatch { expected: "u128" }.into()),
        };
        visitor.visit_u128(val)
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_f32(f32::from_wire(self.0)?)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_f64(f64::from_wire(self.0)?)
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let s = self
            .0
            .as_str()
            .ok_or(WireError::TypeMismatch { expected: "char" })?;
        let mut chars = s.chars();
        match (chars.next(), chars.next()) {
            (Some(c), None) => visitor.visit_char(c),
            _ => Err(SerdeWireError::from(WireError::TypeMismatch {
                expected: "single-character string",
            })),
        }
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let s = self
            .0
            .as_str()
            .ok_or(WireError::TypeMismatch { expected: "String" })?;
        visitor.visit_borrowed_str(s)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let items = self
            .0
            .as_array()
            .ok_or(WireError::TypeMismatch { expected: "Array" })?;
        let mut bytes = Vec::with_capacity(items.len());
        for item in items {
            let wide = u64::from_wire(item)?;
            bytes.push(u8::try_from(wide).map_err(|_| WireError::OutOfRange)?);
        }
        visitor.visit_byte_buf(bytes)
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        match self.0 {
            WireValue::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        match self.0 {
            WireValue::Null => visitor.visit_unit(),
            _ => Err(SerdeWireError::from(WireError::TypeMismatch {
                expected: "Null",
            })),
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let items = self
            .0
            .as_array()
            .ok_or(WireError::TypeMismatch { expected: "Array" })?;
        visitor.visit_seq(WireSeqAccess { iter: items.iter() })
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let map = self
            .0
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        visitor.visit_map(WireMapAccess {
            iter: map.iter(),
            pending_value: None,
        })
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        self.deserialize_map(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        match self.0 {
            WireValue::String(s) => visitor.visit_enum(WireEnumAccess {
                variant: s.as_str(),
                value: None,
            }),
            WireValue::Object(map) => {
                if map.len() != 1 {
                    return Err(de::Error::custom(
                        "wire enum object must contain a single variant key",
                    ));
                }
                let (variant, value) = map.iter().next().expect("checked single entry");
                visitor.visit_enum(WireEnumAccess {
                    variant: variant.as_str(),
                    value: Some(value),
                })
            }
            _ => Err(SerdeWireError::from(WireError::TypeMismatch {
                expected: "enum string or single-entry object",
            })),
        }
    }

    fn deserialize_identifier<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        visitor.visit_unit()
    }
}

struct WireSeqAccess<'de> {
    iter: slice::Iter<'de, WireValue>,
}

impl<'de> SeqAccess<'de> for WireSeqAccess<'de> {
    type Error = SerdeWireError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, SerdeWireError> {
        let Some(next) = self.iter.next() else {
            return Ok(None);
        };
        seed.deserialize(WireDeserializer(next)).map(Some)
    }
}

struct WireMapAccess<'de> {
    iter: alloc::collections::btree_map::Iter<'de, String, WireValue>,
    pending_value: Option<&'de WireValue>,
}

impl<'de> MapAccess<'de> for WireMapAccess<'de> {
    type Error = SerdeWireError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, SerdeWireError> {
        let Some((key, value)) = self.iter.next() else {
            return Ok(None);
        };
        self.pending_value = Some(value);
        seed.deserialize(MapKeyDeserializer(key.as_str())).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, SerdeWireError> {
        let value = self
            .pending_value
            .take()
            .ok_or_else(|| SerdeWireError::custom("next_value_seed called without pending key"))?;
        seed.deserialize(WireDeserializer(value))
    }
}

#[derive(Clone, Copy)]
struct MapKeyDeserializer<'de>(&'de str);

impl<'de> Deserializer<'de> for MapKeyDeserializer<'de> {
    type Error = SerdeWireError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_borrowed_str(self.0)
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        match self.0 {
            "true" => visitor.visit_bool(true),
            "false" => visitor.visit_bool(false),
            _ => Err(SerdeWireError::from(WireError::TypeMismatch {
                expected: "bool map key",
            })),
        }
    }

    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_i8(self.0.parse::<i8>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_i16(self.0.parse::<i16>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_i32(self.0.parse::<i32>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_i64(self.0.parse::<i64>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_u8(self.0.parse::<u8>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_u16(self.0.parse::<u16>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_u32(self.0.parse::<u32>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_u64(self.0.parse::<u64>().map_err(|_| WireError::OutOfRange)?)
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        let mut chars = self.0.chars();
        match (chars.next(), chars.next()) {
            (Some(c), None) => visitor.visit_char(c),
            _ => Err(SerdeWireError::from(WireError::TypeMismatch {
                expected: "single-character string",
            })),
        }
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_borrowed_str(self.0)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_borrowed_str(self.0)
    }

    fn deserialize_identifier<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        visitor.visit_borrowed_str(self.0)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeWireError> {
        visitor.visit_some(self)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        visitor.visit_enum(WireEnumAccess {
            variant: self.0,
            value: None,
        })
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        visitor.visit_unit()
    }

    serde::forward_to_deserialize_any! {
        f32 f64 bytes byte_buf unit unit_struct seq tuple tuple_struct map struct
    }
}

struct WireEnumAccess<'de> {
    variant: &'de str,
    value: Option<&'de WireValue>,
}

impl<'de> EnumAccess<'de> for WireEnumAccess<'de> {
    type Error = SerdeWireError;
    type Variant = WireVariantAccess<'de>;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), SerdeWireError> {
        let val = seed.deserialize(de::value::BorrowedStrDeserializer::<SerdeWireError>::new(
            self.variant,
        ))?;
        Ok((val, WireVariantAccess(self.value)))
    }
}

struct WireVariantAccess<'de>(Option<&'de WireValue>);

impl<'de> VariantAccess<'de> for WireVariantAccess<'de> {
    type Error = SerdeWireError;

    fn unit_variant(self) -> Result<(), SerdeWireError> {
        match self.0 {
            None | Some(WireValue::Null) => Ok(()),
            Some(_) => Err(SerdeWireError::custom("expected unit enum variant")),
        }
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, SerdeWireError> {
        let value = self
            .0
            .ok_or_else(|| SerdeWireError::custom("missing payload for newtype variant"))?;
        seed.deserialize(WireDeserializer(value))
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        let value = self
            .0
            .ok_or_else(|| SerdeWireError::custom("missing payload for tuple variant"))?;
        WireDeserializer(value).deserialize_seq(visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, SerdeWireError> {
        let value = self
            .0
            .ok_or_else(|| SerdeWireError::custom("missing payload for struct variant"))?;
        WireDeserializer(value).deserialize_map(visitor)
    }
}

pub(crate) fn deserialize_wire_value<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<WireValue, D::Error> {
    struct WireValueVisitor;

    impl<'de> Visitor<'de> for WireValueVisitor {
        type Value = WireValue;

        fn expecting(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.write_str("a JSON-compatible wire value")
        }

        fn visit_bool<E: de::Error>(self, v: bool) -> Result<WireValue, E> {
            Ok(WireValue::Bool(v))
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<WireValue, E> {
            Ok(v.to_wire())
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<WireValue, E> {
            Ok(v.to_wire())
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<WireValue, E> {
            if !v.is_finite() {
                return Err(de::Error::custom("non-finite float is not valid wire JSON"));
            }
            Ok(WireValue::Float(v))
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<WireValue, E> {
            Ok(WireValue::String(v.to_owned()))
        }

        fn visit_string<E: de::Error>(self, v: String) -> Result<WireValue, E> {
            Ok(WireValue::String(v))
        }

        fn visit_none<E: de::Error>(self) -> Result<WireValue, E> {
            Ok(WireValue::Null)
        }

        fn visit_unit<E: de::Error>(self) -> Result<WireValue, E> {
            Ok(WireValue::Null)
        }

        fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<WireValue, D::Error> {
            deserialize_wire_value(deserializer)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<WireValue, A::Error> {
            let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1024));
            while let Some(elem) = seq.next_element_seed(WireValueSeed)? {
                out.push(elem);
            }
            Ok(WireValue::Array(out))
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<WireValue, A::Error> {
            let mut out = BTreeMap::new();
            while let Some(key) = map.next_key::<String>()? {
                let val = map.next_value_seed(WireValueSeed)?;
                out.insert(key, val);
            }
            Ok(WireValue::Object(out))
        }
    }

    struct WireValueSeed;

    impl<'de> DeserializeSeed<'de> for WireValueSeed {
        type Value = WireValue;

        fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<WireValue, D::Error> {
            deserializer.deserialize_any(WireValueVisitor)
        }
    }

    deserializer.deserialize_any(WireValueVisitor)
}
