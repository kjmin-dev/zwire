use alloc::borrow::ToOwned;
use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::{self, Write as _};

const MAX_JSON_DEPTH: usize = 128;
const MAX_SAFE_JSON_ABS: u64 = 1 << 53;

/// Language-neutral JSON-compatible value used for hydration snapshots and [`crate::StatePatch`]
/// payloads shared with `@zwire/core`.
#[derive(Debug, Clone, PartialEq)]
pub enum WireValue {
    /// JSON `null`.
    Null,
    /// JSON boolean.
    Bool(bool),
    /// Exact signed 64-bit integer.
    Int(i64),
    /// 64-bit IEEE-754 floating point number.
    Float(f64),
    /// UTF-8 string.
    String(String),
    /// Ordered JSON array.
    Array(Vec<Self>),
    /// Deterministic sorted-key JSON object.
    Object(BTreeMap<String, Self>),
}

/// Errors produced while decoding a [`WireValue`] into a typed Rust value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireError {
    /// Wire value had an unexpected JSON type.
    TypeMismatch {
        /// Expected type name.
        expected: &'static str,
    },
    /// Numeric value was out of range for the target integer type.
    OutOfRange,
    /// Required object field was missing.
    MissingField(&'static str),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TypeMismatch { expected } => write!(f, "wire type mismatch: expected {expected}"),
            Self::OutOfRange => write!(f, "wire integer out of range"),
            Self::MissingField(k) => write!(f, "wire object missing field '{k}'"),
        }
    }
}

impl core::error::Error for WireError {}

/// Errors produced by the built-in zero-dependency JSON parser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonError {
    /// Byte offset where parsing failed.
    pub offset: usize,
    /// Human-readable diagnostic message.
    pub message: String,
}

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JSON error at byte {}: {}", self.offset, self.message)
    }
}

impl core::error::Error for JsonError {}

/// Bidirectional conversion between a Rust value `T` and [`WireValue`].
pub trait WireCodec: Sized + 'static {
    /// Encodes `&self` into a [`WireValue`].
    fn to_wire(&self) -> WireValue;
    /// Decodes a [`WireValue`] into `Self`.
    fn from_wire(value: &WireValue) -> Result<Self, WireError>;
}

impl WireCodec for WireValue {
    #[inline]
    fn to_wire(&self) -> WireValue {
        self.clone()
    }
    #[inline]
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        Ok(value.clone())
    }
}

impl WireCodec for bool {
    #[inline]
    fn to_wire(&self) -> WireValue {
        WireValue::Bool(*self)
    }
    #[inline]
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        match value {
            WireValue::Bool(b) => Ok(*b),
            _ => Err(WireError::TypeMismatch { expected: "bool" }),
        }
    }
}

impl WireCodec for i64 {
    fn to_wire(&self) -> WireValue {
        // Preserve all bits across JavaScript JSON.parse / JSON.stringify.
        if self.unsigned_abs() < MAX_SAFE_JSON_ABS {
            WireValue::Int(*self)
        } else {
            let mut buf = fmt::NumBuffer::new();
            WireValue::String(self.format_into(&mut buf).to_owned())
        }
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        match value {
            WireValue::Int(i) => Ok(*i),
            WireValue::String(s) if is_signed_decimal(s) => {
                s.parse().map_err(|_| WireError::OutOfRange)
            }
            WireValue::Float(f) if f.is_finite() && f % 1.0 == 0.0 => {
                // Reject floats outside exact i64 range (e.g. 2^63 rounds to i64::MAX on `as i64`).
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "finiteness and exact bounds checked via i128"
                )]
                let integer = *f as i128;
                Self::try_from(integer).map_err(|_| WireError::OutOfRange)
            }
            WireValue::Float(_) => Err(WireError::OutOfRange),
            _ => Err(WireError::TypeMismatch { expected: "i64" }),
        }
    }
}

macro_rules! small_integer_codecs {
    ($($ty:ty),+ $(,)?) => { $(
        impl WireCodec for $ty {
            fn to_wire(&self) -> WireValue {
                WireValue::Int(i64::from(*self))
            }
            fn from_wire(value: &WireValue) -> Result<Self, WireError> {
                match value {
                    WireValue::Int(i) => Self::try_from(*i).map_err(|_| WireError::OutOfRange),
                    WireValue::Float(f) if f.is_finite() && f % 1.0 == 0.0 => {
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "finiteness and exact bounds checked via i128"
                        )]
                        let integer = *f as i128;
                        Self::try_from(integer).map_err(|_| WireError::OutOfRange)
                    }
                    WireValue::Float(_) => Err(WireError::OutOfRange),
                    _ => Err(WireError::TypeMismatch { expected: stringify!($ty) }),
                }
            }
        }
    )+ };
}

small_integer_codecs!(i8, i16, i32, u8, u16, u32);

macro_rules! platform_integer_codec {
    ($ty:ty, $wide:ty) => {
        impl WireCodec for $ty {
            fn to_wire(&self) -> WireValue {
                (*self as $wide).to_wire()
            }
            fn from_wire(value: &WireValue) -> Result<Self, WireError> {
                Self::try_from(<$wide>::from_wire(value)?).map_err(|_| WireError::OutOfRange)
            }
        }
    };
}

platform_integer_codec!(isize, i64);
platform_integer_codec!(usize, u64);

impl WireCodec for u64 {
    fn to_wire(&self) -> WireValue {
        // Preserve all bits across JavaScript JSON.parse / JSON.stringify.
        if *self < 1 << 53 {
            WireValue::Int(i64::try_from(*self).expect("safe JSON integer"))
        } else {
            let mut buf = fmt::NumBuffer::new();
            WireValue::String(self.format_into(&mut buf).to_owned())
        }
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        match value {
            WireValue::Int(i) => Self::try_from(*i).map_err(|_| WireError::OutOfRange),
            WireValue::String(s) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => {
                s.parse().map_err(|_| WireError::OutOfRange)
            }
            WireValue::String(s) if is_signed_decimal(s) => Err(WireError::OutOfRange),
            // Older senders encoded the upper half of the range as a float.
            // Widen before range checking to reject a rounded u64::MAX (2^64).
            WireValue::Float(f) if f.is_finite() && *f >= 0.0 && f % 1.0 == 0.0 => {
                #[expect(
                    clippy::cast_sign_loss,
                    clippy::cast_possible_truncation,
                    reason = "finiteness, non-negativity, and integrality checked above"
                )]
                let integer = *f as u128;
                Self::try_from(integer).map_err(|_| WireError::OutOfRange)
            }
            WireValue::Float(_) => Err(WireError::OutOfRange),
            _ => Err(WireError::TypeMismatch { expected: "u64" }),
        }
    }
}

impl WireCodec for f64 {
    #[inline]
    fn to_wire(&self) -> WireValue {
        WireValue::Float(*self)
    }
    #[inline]
    #[expect(
        clippy::cast_precision_loss,
        reason = "JSON integers decode into f64 per IEEE-754 wire semantics"
    )]
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        match value {
            WireValue::Float(v) => Ok(*v),
            WireValue::Int(i) => Ok(*i as Self),
            _ => Err(WireError::TypeMismatch { expected: "f64" }),
        }
    }
}

impl WireCodec for f32 {
    fn to_wire(&self) -> WireValue {
        WireValue::Float(f64::from(*self))
    }
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let wide = f64::from_wire(value)?;
        let narrow = wide as Self;
        if wide.is_finite() && !narrow.is_finite() {
            return Err(WireError::OutOfRange);
        }
        Ok(narrow)
    }
}

impl<T: WireCodec> WireCodec for BTreeMap<String, T> {
    fn to_wire(&self) -> WireValue {
        WireValue::Object(self.iter().map(|(k, v)| (k.clone(), v.to_wire())).collect())
    }
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let fields = value
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        fields
            .iter()
            .map(|(k, v)| Ok((k.clone(), T::from_wire(v)?)))
            .collect()
    }
}

macro_rules! tuple_codec {
    ($($ty:ident $item:ident $index:tt),+) => {
        impl<$($ty: WireCodec),+> WireCodec for ($($ty,)+) {
            fn to_wire(&self) -> WireValue {
                WireValue::Array(Vec::from([$(self.$index.to_wire()),+]))
            }
            fn from_wire(value: &WireValue) -> Result<Self, WireError> {
                match value.as_array() {
                    Some([$($item),+]) => Ok(($($ty::from_wire($item)?,)+)),
                    _ => Err(WireError::TypeMismatch { expected: "fixed-length tuple" }),
                }
            }
        }
    };
}

tuple_codec!(A a 0);
tuple_codec!(A a 0, B b 1);
tuple_codec!(A a 0, B b 1, C c 2);
tuple_codec!(A a 0, B b 1, C c 2, D d 3);

impl WireCodec for String {
    #[inline]
    fn to_wire(&self) -> WireValue {
        WireValue::String(self.clone())
    }
    #[inline]
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        match value {
            WireValue::String(s) => Ok(s.clone()),
            _ => Err(WireError::TypeMismatch { expected: "String" }),
        }
    }
}

impl<T: WireCodec> WireCodec for Option<T> {
    fn to_wire(&self) -> WireValue {
        match self {
            Some(v) => v.to_wire(),
            None => WireValue::Null,
        }
    }
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        match value {
            WireValue::Null => Ok(None),
            other => T::from_wire(other).map(Some),
        }
    }
}

impl<T: WireCodec> WireCodec for Vec<T> {
    fn to_wire(&self) -> WireValue {
        WireValue::Array(self.iter().map(WireCodec::to_wire).collect())
    }
    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        match value {
            WireValue::Array(items) => items.iter().map(T::from_wire).collect(),
            _ => Err(WireError::TypeMismatch { expected: "Array" }),
        }
    }
}

impl From<bool> for WireValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}
impl From<i32> for WireValue {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}
impl From<i64> for WireValue {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl From<f64> for WireValue {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}
impl From<&str> for WireValue {
    fn from(v: &str) -> Self {
        Self::String(v.to_owned())
    }
}
impl From<String> for WireValue {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl WireValue {
    /// Builds a sorted wire object from named fields.
    pub fn object<const N: usize>(fields: [(&str, Self); N]) -> Self {
        Self::Object(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
    }

    #[doc(hidden)]
    pub const fn __derive_object_new() -> BTreeMap<String, Self> {
        BTreeMap::new()
    }

    #[doc(hidden)]
    pub fn __derive_insert(map: &mut BTreeMap<String, Self>, key: &str, value: Self) {
        map.insert(key.to_owned(), value);
    }

    #[doc(hidden)]
    pub const fn __derive_vec_new() -> Vec<Self> {
        Vec::new()
    }

    #[doc(hidden)]
    pub fn __derive_string(s: &str) -> Self {
        Self::String(s.to_owned())
    }

    /// Returns true for a JSON null.
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Reads an integer or floating-point JSON number as binary64.
    pub fn as_f64(&self) -> Option<f64> {
        f64::from_wire(self).ok()
    }

    /// Returns `&str` if this value is [`WireValue::String`].
    #[inline]
    pub const fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns `i64` if this value is [`WireValue::Int`].
    #[inline]
    pub const fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// Returns `bool` if this value is [`WireValue::Bool`].
    #[inline]
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Returns `&[WireValue]` if this value is [`WireValue::Array`].
    #[inline]
    pub const fn as_array(&self) -> Option<&[Self]> {
        match self {
            Self::Array(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    /// Returns `&BTreeMap<String, WireValue>` if this value is [`WireValue::Object`].
    #[inline]
    pub const fn as_object(&self) -> Option<&BTreeMap<String, Self>> {
        match self {
            Self::Object(m) => Some(m),
            _ => None,
        }
    }

    /// Serializes this value into deterministic compact RFC-8259 JSON.
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(64);
        self.write_json(&mut out);
        out
    }

    fn write_json(&self, out: &mut String) {
        enum Frame<'a> {
            Value(&'a WireValue),
            Comma,
            Key(&'a str),
            CloseArray,
            CloseObject,
        }

        let mut stack = Vec::with_capacity(16);
        stack.push(Frame::Value(self));

        while let Some(frame) = stack.pop() {
            match frame {
                Frame::Comma => out.push(','),
                Frame::Key(k) => {
                    write_json_string(k, out);
                    out.push(':');
                }
                Frame::CloseArray => out.push(']'),
                Frame::CloseObject => out.push('}'),
                Frame::Value(val) => match val {
                    Self::Null => out.push_str("null"),
                    Self::Bool(true) => out.push_str("true"),
                    Self::Bool(false) => out.push_str("false"),
                    Self::Int(i) => {
                        let mut buf = fmt::NumBuffer::new();
                        let text = i.format_into(&mut buf);
                        if i.unsigned_abs() < MAX_SAFE_JSON_ABS {
                            out.push_str(text);
                        } else {
                            write_json_string(text, out);
                        }
                    }
                    Self::Float(f) => {
                        if !f.is_finite() {
                            out.push_str("null");
                        } else if *f == 0.0 {
                            out.push_str("0.0");
                        } else {
                            let start = out.len();
                            let _ = write!(out, "{f}");
                            if !out[start..].contains(['.', 'e', 'E']) {
                                out.push_str(".0");
                            }
                        }
                    }
                    Self::String(s) => write_json_string(s, out),
                    Self::Array(arr) => {
                        out.push('[');
                        stack.push(Frame::CloseArray);
                        for (i, item) in arr.iter().enumerate().rev() {
                            stack.push(Frame::Value(item));
                            if i > 0 {
                                stack.push(Frame::Comma);
                            }
                        }
                    }
                    Self::Object(map) => {
                        out.push('{');
                        stack.push(Frame::CloseObject);
                        for (i, (k, v)) in map.iter().enumerate().rev() {
                            stack.push(Frame::Value(v));
                            stack.push(Frame::Key(k));
                            if i > 0 {
                                stack.push(Frame::Comma);
                            }
                        }
                    }
                },
            }
        }
    }

    /// Parses an RFC-8259 JSON string into a [`WireValue`].
    pub fn from_json(input: &str) -> Result<Self, JsonError> {
        let mut parser = JsonParser {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            depth: 0,
        };
        let val = parser.parse_value()?;
        parser.skip_ws();
        if parser.pos != parser.bytes.len() {
            return Err(parser.err("trailing characters after JSON value"));
        }
        Ok(val)
    }
}

fn is_signed_decimal(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

fn write_json_string(s: &str, out: &mut String) {
    out.push('"');
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc = match b {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            0x08 => "\\b",
            0x0C => "\\f",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0x00..=0x1F => {
                if start < i {
                    out.push_str(&s[start..i]);
                }
                let _ = write!(out, "\\u{b:04x}");
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        if start < i {
            out.push_str(&s[start..i]);
        }
        out.push_str(esc);
        start = i + 1;
    }
    if start < bytes.len() {
        out.push_str(&s[start..]);
    }
    out.push('"');
}

struct JsonParser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    depth: usize,
}

impl JsonParser<'_> {
    fn err(&self, msg: &str) -> JsonError {
        JsonError {
            offset: self.pos,
            message: msg.to_owned(),
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn bump(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_value(&mut self) -> Result<WireValue, JsonError> {
        self.skip_ws();
        match self.peek() {
            Some(b'n') => self.parse_literal(b"null", WireValue::Null),
            Some(b't') => self.parse_literal(b"true", WireValue::Bool(true)),
            Some(b'f') => self.parse_literal(b"false", WireValue::Bool(false)),
            Some(b'"') => self.parse_string().map(WireValue::String),
            Some(b'[') => self.parse_array(),
            Some(b'{') => self.parse_object(),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            Some(_) => Err(self.err("unexpected token")),
            None => Err(self.err("unexpected end of input")),
        }
    }

    fn parse_literal(&mut self, lit: &[u8], val: WireValue) -> Result<WireValue, JsonError> {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(val)
        } else {
            Err(self.err("invalid literal"))
        }
    }

    fn parse_string(&mut self) -> Result<String, JsonError> {
        if self.bump() != Some(b'"') {
            return Err(self.err("expected '\"'"));
        }
        let mut chunk_start = self.pos;
        let mut out: Option<String> = None;
        loop {
            while let Some(&b) = self.bytes.get(self.pos) {
                if b == b'"' {
                    let chunk = &self.input[chunk_start..self.pos];
                    self.pos += 1;
                    return Ok(if let Some(mut buf) = out {
                        buf.push_str(chunk);
                        buf
                    } else {
                        chunk.to_owned()
                    });
                }
                if b == b'\\' || b < 0x20 {
                    break;
                }
                self.pos += 1;
            }
            let Some(b) = self.bump() else {
                return Err(self.err("unterminated string"));
            };
            if b < 0x20 {
                return Err(self.err("unescaped control character in string"));
            }
            let buf = out.get_or_insert_with(String::new);
            let chunk_end = self.pos - 1;
            if chunk_start < chunk_end {
                buf.push_str(&self.input[chunk_start..chunk_end]);
            }
            let esc = self.bump().ok_or_else(|| self.err("unterminated escape"))?;
            match esc {
                b'"' => buf.push('"'),
                b'\\' => buf.push('\\'),
                b'/' => buf.push('/'),
                b'b' => buf.push('\u{08}'),
                b'f' => buf.push('\u{0C}'),
                b'n' => buf.push('\n'),
                b'r' => buf.push('\r'),
                b't' => buf.push('\t'),
                b'u' => {
                    let code = self.parse_hex4()?;
                    if (0xD800..=0xDBFF).contains(&code) {
                        // UTF-16 surrogate pair
                        if self.bump() != Some(b'\\') || self.bump() != Some(b'u') {
                            return Err(self.err("expected low surrogate"));
                        }
                        let low = self.parse_hex4()?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return Err(self.err("invalid low surrogate"));
                        }
                        let combined = 0x10000
                            + (((u32::from(code) - 0xD800) << 10) | (u32::from(low) - 0xDC00));
                        let ch = char::from_u32(combined)
                            .ok_or_else(|| self.err("invalid unicode scalar"))?;
                        buf.push(ch);
                    } else {
                        let ch = char::from_u32(u32::from(code))
                            .ok_or_else(|| self.err("invalid unicode scalar"))?;
                        buf.push(ch);
                    }
                }
                _ => return Err(self.err("invalid escape sequence")),
            }
            chunk_start = self.pos;
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, JsonError> {
        let mut val = 0u16;
        for _ in 0..4 {
            let b = self
                .bump()
                .ok_or_else(|| self.err("truncated \\u escape"))?;
            let digit = match b {
                b'0'..=b'9' => u16::from(b - b'0'),
                b'a'..=b'f' => u16::from(b - b'a' + 10),
                b'A'..=b'F' => u16::from(b - b'A' + 10),
                _ => return Err(self.err("invalid hex digit")),
            };
            val = (val << 4) | digit;
        }
        Ok(val)
    }

    fn parse_number(&mut self) -> Result<WireValue, JsonError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(self.err("invalid number")),
        }

        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err("expected digit after decimal point"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err("expected exponent digits"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }

        let slice = core::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| self.err("invalid number UTF-8"))?;

        if !is_float && let Ok(i) = slice.parse::<i64>() {
            return Ok(WireValue::Int(i));
        }
        let f = slice
            .parse::<f64>()
            .map_err(|_| self.err("invalid float literal"))?;
        if !f.is_finite() {
            return Err(self.err("number out of f64 range"));
        }
        Ok(WireValue::Float(f))
    }

    fn parse_array(&mut self) -> Result<WireValue, JsonError> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err(self.err("maximum JSON nesting depth exceeded"));
        }
        self.depth += 1;
        self.pos += 1; // '['
        let mut out = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            self.depth -= 1;
            return Ok(WireValue::Array(out));
        }
        loop {
            let item = match self.parse_value() {
                Ok(v) => v,
                Err(e) => {
                    self.depth -= 1;
                    return Err(e);
                }
            };
            out.push(item);
            self.skip_ws();
            match self.bump() {
                Some(b',') => {}
                Some(b']') => {
                    self.depth -= 1;
                    return Ok(WireValue::Array(out));
                }
                _ => {
                    self.depth -= 1;
                    return Err(self.err("expected ',' or ']' in array"));
                }
            }
        }
    }

    fn parse_object(&mut self) -> Result<WireValue, JsonError> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err(self.err("maximum JSON nesting depth exceeded"));
        }
        self.depth += 1;
        self.pos += 1; // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.depth -= 1;
            return Ok(WireValue::Object(map));
        }
        loop {
            self.skip_ws();
            let key = match self.parse_string() {
                Ok(k) => k,
                Err(e) => {
                    self.depth -= 1;
                    return Err(e);
                }
            };
            self.skip_ws();
            if self.bump() != Some(b':') {
                self.depth -= 1;
                return Err(self.err("expected ':' after object key"));
            }
            let val = match self.parse_value() {
                Ok(v) => v,
                Err(e) => {
                    self.depth -= 1;
                    return Err(e);
                }
            };
            map.insert(key, val);
            self.skip_ws();
            match self.bump() {
                Some(b',') => {}
                Some(b'}') => {
                    self.depth -= 1;
                    return Ok(WireValue::Object(map));
                }
                _ => {
                    self.depth -= 1;
                    return Err(self.err("expected ',' or '}' in object"));
                }
            }
        }
    }
}
