use alloc::borrow::ToOwned;
use alloc::collections::BTreeMap;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use serde::ser::{
    self, Serialize, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
    SerializeTuple, SerializeTupleStruct, SerializeTupleVariant, Serializer,
};
use zwire_protocol::{WireCodec, WireValue};

use crate::SerdeWireError;

/// Serializes any [`serde::Serialize`] value into a canonical [`WireValue`].
///
/// `i64` and `u64` values outside JavaScript's exact safe-integer range `±(2^53 - 1)`
/// are encoded as base-10 strings via [`WireCodec::to_wire`].
pub fn to_wire<T: Serialize + ?Sized>(value: &T) -> Result<WireValue, SerdeWireError> {
    value.serialize(WireSerializer)
}

struct WireSerializer;

impl Serializer for WireSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    type SerializeSeq = WireSeqSerializer;
    type SerializeTuple = WireSeqSerializer;
    type SerializeTupleStruct = WireSeqSerializer;
    type SerializeTupleVariant = WireTupleVariantSerializer;
    type SerializeMap = WireMapSerializer;
    type SerializeStruct = WireStructSerializer;
    type SerializeStructVariant = WireStructVariantSerializer;

    fn serialize_bool(self, v: bool) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Bool(v))
    }

    fn serialize_i8(self, v: i8) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_i16(self, v: i16) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_i32(self, v: i32) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_i64(self, v: i64) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_i128(self, v: i128) -> Result<WireValue, SerdeWireError> {
        const MAX_SAFE: i128 = (1_i128 << 53) - 1;
        if (-MAX_SAFE..=MAX_SAFE).contains(&v) {
            Ok(WireValue::Int(v as i64))
        } else {
            Ok(WireValue::String(v.to_string()))
        }
    }

    fn serialize_u8(self, v: u8) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_u16(self, v: u16) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_u32(self, v: u32) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_u64(self, v: u64) -> Result<WireValue, SerdeWireError> {
        Ok(v.to_wire())
    }

    fn serialize_u128(self, v: u128) -> Result<WireValue, SerdeWireError> {
        const MAX_SAFE: u128 = (1_u128 << 53) - 1;
        if v <= MAX_SAFE {
            Ok(WireValue::Int(v as i64))
        } else {
            Ok(WireValue::String(v.to_string()))
        }
    }

    fn serialize_f32(self, v: f32) -> Result<WireValue, SerdeWireError> {
        if !v.is_finite() {
            return Err(ser::Error::custom("non-finite float cannot be serialized"));
        }
        Ok(v.to_wire())
    }

    fn serialize_f64(self, v: f64) -> Result<WireValue, SerdeWireError> {
        if !v.is_finite() {
            return Err(ser::Error::custom("non-finite float cannot be serialized"));
        }
        Ok(v.to_wire())
    }

    fn serialize_char(self, v: char) -> Result<WireValue, SerdeWireError> {
        let mut out = String::new();
        out.push(v);
        Ok(WireValue::String(out))
    }

    fn serialize_str(self, v: &str) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::String(v.to_owned()))
    }

    fn serialize_bytes(self, v: &[u8]) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Array(
            v.iter().map(|&b| WireValue::Int(i64::from(b))).collect(),
        ))
    }

    fn serialize_none(self) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Null)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<WireValue, SerdeWireError> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Null)
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Null)
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::String(variant.to_owned()))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<WireValue, SerdeWireError> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<WireValue, SerdeWireError> {
        let mut map = BTreeMap::new();
        map.insert(variant.to_owned(), value.serialize(self)?);
        Ok(WireValue::Object(map))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, SerdeWireError> {
        Ok(WireSeqSerializer {
            items: Vec::with_capacity(len.unwrap_or(0)),
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, SerdeWireError> {
        Ok(WireSeqSerializer {
            items: Vec::with_capacity(len),
        })
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, SerdeWireError> {
        Ok(WireSeqSerializer {
            items: Vec::with_capacity(len),
        })
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, SerdeWireError> {
        Ok(WireTupleVariantSerializer {
            variant,
            items: Vec::with_capacity(len),
        })
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, SerdeWireError> {
        Ok(WireMapSerializer {
            entries: BTreeMap::new(),
            pending_key: None,
        })
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, SerdeWireError> {
        Ok(WireStructSerializer {
            entries: BTreeMap::new(),
        })
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, SerdeWireError> {
        Ok(WireStructVariantSerializer {
            variant,
            entries: BTreeMap::new(),
        })
    }
}

struct WireSeqSerializer {
    items: Vec<WireValue>,
}

impl SerializeSeq for WireSeqSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    fn serialize_element<T: Serialize + ?Sized>(
        &mut self,
        value: &T,
    ) -> Result<(), SerdeWireError> {
        self.items.push(value.serialize(WireSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Array(self.items))
    }
}

impl SerializeTuple for WireSeqSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    fn serialize_element<T: Serialize + ?Sized>(
        &mut self,
        value: &T,
    ) -> Result<(), SerdeWireError> {
        SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<WireValue, SerdeWireError> {
        SerializeSeq::end(self)
    }
}

impl SerializeTupleStruct for WireSeqSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeWireError> {
        SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<WireValue, SerdeWireError> {
        SerializeSeq::end(self)
    }
}

struct WireTupleVariantSerializer {
    variant: &'static str,
    items: Vec<WireValue>,
}

impl SerializeTupleVariant for WireTupleVariantSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeWireError> {
        self.items.push(value.serialize(WireSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<WireValue, SerdeWireError> {
        let mut map = BTreeMap::new();
        map.insert(self.variant.to_owned(), WireValue::Array(self.items));
        Ok(WireValue::Object(map))
    }
}

struct WireMapSerializer {
    entries: BTreeMap<String, WireValue>,
    pending_key: Option<String>,
}

impl SerializeMap for WireMapSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), SerdeWireError> {
        self.pending_key = Some(key.serialize(WireKeySerializer)?);
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeWireError> {
        let key = self
            .pending_key
            .take()
            .ok_or_else(|| SerdeWireError::custom("serialize_value called without key"))?;
        self.entries.insert(key, value.serialize(WireSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Object(self.entries))
    }
}

struct WireStructSerializer {
    entries: BTreeMap<String, WireValue>,
}

impl SerializeStruct for WireStructSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), SerdeWireError> {
        self.entries
            .insert(key.to_owned(), value.serialize(WireSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<WireValue, SerdeWireError> {
        Ok(WireValue::Object(self.entries))
    }
}

struct WireStructVariantSerializer {
    variant: &'static str,
    entries: BTreeMap<String, WireValue>,
}

impl SerializeStructVariant for WireStructVariantSerializer {
    type Ok = WireValue;
    type Error = SerdeWireError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), SerdeWireError> {
        self.entries
            .insert(key.to_owned(), value.serialize(WireSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<WireValue, SerdeWireError> {
        let mut map = BTreeMap::new();
        map.insert(self.variant.to_owned(), WireValue::Object(self.entries));
        Ok(WireValue::Object(map))
    }
}

struct WireKeySerializer;

impl Serializer for WireKeySerializer {
    type Ok = String;
    type Error = SerdeWireError;

    type SerializeSeq = ser::Impossible<String, SerdeWireError>;
    type SerializeTuple = ser::Impossible<String, SerdeWireError>;
    type SerializeTupleStruct = ser::Impossible<String, SerdeWireError>;
    type SerializeTupleVariant = ser::Impossible<String, SerdeWireError>;
    type SerializeMap = ser::Impossible<String, SerdeWireError>;
    type SerializeStruct = ser::Impossible<String, SerdeWireError>;
    type SerializeStructVariant = ser::Impossible<String, SerdeWireError>;

    fn serialize_str(self, v: &str) -> Result<String, SerdeWireError> {
        Ok(v.to_owned())
    }

    fn serialize_char(self, v: char) -> Result<String, SerdeWireError> {
        let mut s = String::new();
        s.push(v);
        Ok(s)
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<String, SerdeWireError> {
        Ok(variant.to_owned())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<String, SerdeWireError> {
        value.serialize(self)
    }

    fn serialize_bool(self, v: bool) -> Result<String, SerdeWireError> {
        Ok(if v { "true" } else { "false" }.to_owned())
    }
    fn serialize_i8(self, v: i8) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_i16(self, v: i16) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_i32(self, v: i32) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_i64(self, v: i64) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_i128(self, v: i128) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_u8(self, v: u8) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_u16(self, v: u16) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_u32(self, v: u32) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_u64(self, v: u64) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_u128(self, v: u128) -> Result<String, SerdeWireError> {
        Ok(v.to_string())
    }
    fn serialize_f32(self, _v: f32) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_f64(self, _v: f64) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_bytes(self, _v: &[u8]) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_none(self) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_some<T: Serialize + ?Sized>(self, _v: &T) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_unit(self) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_unit_struct(self, _name: &'static str) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<String, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleStruct, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, SerdeWireError> {
        Err(ser::Error::custom(
            "map keys must be strings, booleans, or integers",
        ))
    }
}
