//! State of an authority that another one can take over.

use alloc::borrow::ToOwned;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use crate::frame::{
    WIRE_PROTOCOL_VERSION, WireErrorCode, check_allowed_keys, opt_bool, opt_str, opt_u64,
    req_non_empty_str, req_u64,
};
use crate::ssr::HydratedState;
use crate::wire::{JsonError, WireCodec, WireError, WireValue};

/// What an authority has answered to a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WireDecision {
    /// It was committed.
    Committed {
        /// Id of the transaction.
        tx_id: String,
        /// LSN of the commit, unless it changed nothing.
        seq: Option<u64>,
    },
    /// It was refused.
    Refused {
        /// Id of the transaction.
        tx_id: String,
        /// Why it was refused.
        code: WireErrorCode,
        /// Explanation for people.
        reason: Option<String>,
        /// Whether it may be accepted later.
        retryable: Option<bool>,
    },
}

/// What an authority needs to take over from another one, for example after a restart.
///
/// Its JSON is the same as the one of `encodeCheckpoint()` in `@zwire/core/protocol/authority`.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct WireCheckpoint {
    /// Name of the log.
    pub log_id: String,
    /// Head of the log.
    pub seq: u64,
    /// Committed values of all keys, whether or not they are shared.
    pub state: HydratedState,
    /// Keys that were deleted and not written since.
    pub deleted: Vec<String>,
    /// Committed rows as they go on the wire.
    pub collections: BTreeMap<String, Vec<WireValue>>,
    /// The latest ones for clients that send transactions again, oldest first.
    pub decisions: Vec<WireDecision>,
}

fn array<'a>(
    obj: &'a BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<&'a [WireValue], WireError> {
    let value = obj.get(field).ok_or(WireError::MissingField(field))?;
    value
        .as_array()
        .ok_or(WireError::TypeMismatch { expected: "Array" })
}

fn object<'a>(
    obj: &'a BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<&'a BTreeMap<String, WireValue>, WireError> {
    let value = obj.get(field).ok_or(WireError::MissingField(field))?;
    value
        .as_object()
        .ok_or(WireError::TypeMismatch { expected: "Object" })
}

impl WireCodec for WireDecision {
    fn to_wire(&self) -> WireValue {
        let mut out = BTreeMap::new();
        let mut put = |field: &str, value: Option<WireValue>| {
            if let Some(value) = value {
                out.insert(field.to_owned(), value);
            }
        };
        match self {
            Self::Committed { tx_id, seq } => {
                put("txId", Some(tx_id.to_wire()));
                put("seq", seq.as_ref().map(u64::to_wire));
            }
            Self::Refused {
                tx_id,
                code,
                reason,
                retryable,
            } => {
                put("txId", Some(tx_id.to_wire()));
                put("code", Some(WireValue::String(code.as_str().to_owned())));
                put("reason", reason.as_ref().map(String::to_wire));
                put("retryable", retryable.map(WireValue::Bool));
            }
        }
        WireValue::Object(out)
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let obj = value
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        let tx_id = req_non_empty_str(obj, "txId")?;
        if !obj.contains_key("code") {
            check_allowed_keys(obj, &["txId", "seq"])?;
            let seq = opt_u64(obj, "seq")?;
            return Ok(Self::Committed { tx_id, seq });
        }
        check_allowed_keys(obj, &["txId", "code", "reason", "retryable"])?;
        Ok(Self::Refused {
            tx_id,
            code: WireErrorCode::parse(&req_non_empty_str(obj, "code")?)?,
            reason: opt_str(obj, "reason")?,
            retryable: opt_bool(obj, "retryable")?,
        })
    }
}

impl WireCodec for WireCheckpoint {
    fn to_wire(&self) -> WireValue {
        let rows = self.collections.iter();
        let rows = rows.map(|(name, rows)| (name.clone(), WireValue::Array(rows.clone())));
        let fields = [
            ("v", WireValue::Int(WIRE_PROTOCOL_VERSION.into())),
            ("logId", self.log_id.to_wire()),
            ("seq", self.seq.to_wire()),
            ("state", WireValue::Object(self.state.clone())),
            ("deleted", self.deleted.to_wire()),
            ("collections", WireValue::Object(rows.collect())),
            ("decisions", self.decisions.to_wire()),
        ];
        let fields = fields.map(|(name, value)| (name.to_owned(), value));
        WireValue::Object(fields.into())
    }

    fn from_wire(value: &WireValue) -> Result<Self, WireError> {
        let obj = value
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        let version = obj.get("v").and_then(WireValue::as_i64);
        if version != Some(WIRE_PROTOCOL_VERSION.into()) {
            return Err(WireError::TypeMismatch { expected: "v = 5" });
        }
        let fields = [
            "v",
            "logId",
            "seq",
            "state",
            "deleted",
            "collections",
            "decisions",
        ];
        check_allowed_keys(obj, &fields)?;
        let rows = object(obj, "collections")?.iter();
        let rows = rows.map(|(name, rows)| {
            let expected = "Array of rows";
            let rows = rows.as_array();
            let rows = rows.ok_or(WireError::TypeMismatch { expected })?;
            Ok((name.clone(), rows.to_vec()))
        });
        let deleted = array(obj, "deleted")?.iter().map(String::from_wire);
        let decisions = array(obj, "decisions")?.iter().map(WireDecision::from_wire);
        Ok(Self {
            log_id: req_non_empty_str(obj, "logId")?,
            seq: req_u64(obj, "seq")?,
            state: object(obj, "state")?.clone(),
            deleted: deleted.collect::<Result<_, _>>()?,
            collections: rows.collect::<Result<_, _>>()?,
            decisions: decisions.collect::<Result<_, _>>()?,
        })
    }
}

impl WireCheckpoint {
    /// Encodes it as canonical JSON.
    pub fn to_json(&self) -> String {
        self.to_wire().to_json()
    }

    /// Reads the JSON of [`Self::to_json`].
    pub fn from_json(json: &str) -> Result<Self, JsonError> {
        Self::from_wire(&WireValue::from_json(json)?).map_err(|error| JsonError {
            offset: 0,
            message: format!("{error}"),
        })
    }
}
