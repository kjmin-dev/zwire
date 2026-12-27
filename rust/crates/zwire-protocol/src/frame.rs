//! Wire Protocol v5 opt-in envelope frames (`{ v: 5, type, ... }`), capability negotiation,
//! and v4/v5 auto-detection (`#![no_std]` + `alloc`).

use alloc::borrow::ToOwned;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

use crate::collection::CollectionPatch;
use crate::ssr::HydratedState;
use crate::sync_bridge::StatePatch;
use crate::wire::{JsonError, WireCodec, WireError, WireValue};

/// Wire Protocol v5 envelope version constant.
pub const WIRE_PROTOCOL_VERSION: u8 = 5;

/// Capability identifier exchanged during `hello`/`welcome` negotiation. More may be added.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum WireCapability {
    /// Authoritative `ack`/`nack` settlement linked to `OptimisticLayer`.
    Ack,
    /// Incremental `CollectionPatch` streaming (`upsert`/`delete`/`clear`).
    Collections,
    /// Field-level deltas (`op: "fields"`) for `ObjectStore` / keyed objects.
    Fields,
    /// `ping`/`pong` keepalive and liveness timeout detection.
    Heartbeat,
    /// Monotonic `seq` (LSN), gap detection, `resume(afterSeq)`, and `snapshot` recovery.
    Resume,
    /// Transactions are remembered by `txId` and confirmed, plain writes included, so that a client
    /// can send unanswered ones again after a reconnect. Offered by a `WireAuthority`.
    Retry,
    /// Explicit key deletion (`op: "delete"`) distinct from `null`.
    Tombstone,
    /// Custom application-defined capability string.
    Custom(String),
}

impl WireCapability {
    /// Returns the canonical wire string representation.
    #[inline]
    pub const fn as_str(&self) -> &str {
        match self {
            Self::Ack => "ack",
            Self::Collections => "collections",
            Self::Fields => "fields",
            Self::Heartbeat => "heartbeat",
            Self::Resume => "resume",
            Self::Retry => "retry",
            Self::Tombstone => "tombstone",
            Self::Custom(s) => s.as_str(),
        }
    }

    /// Parses a non-empty wire string into a [`WireCapability`].
    pub fn parse(s: &str) -> Result<Self, WireError> {
        if s.is_empty() {
            return Err(WireError::TypeMismatch {
                expected: "non-empty capability string",
            });
        }
        Ok(match s {
            "ack" => Self::Ack,
            "collections" => Self::Collections,
            "fields" => Self::Fields,
            "heartbeat" => Self::Heartbeat,
            "resume" => Self::Resume,
            "retry" => Self::Retry,
            "tombstone" => Self::Tombstone,
            other => Self::Custom(other.to_owned()),
        })
    }
}

impl fmt::Display for WireCapability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Structured protocol or application error code used in `nack` and `error` frames. More may be added.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum WireErrorCode {
    /// Peer sent an unsupported protocol version.
    UnsupportedVersion,
    /// Frame failed structural or semantic validation.
    InvalidFrame,
    /// Requested `afterSeq` has been evicted from the replay log.
    ResumeExpired,
    /// Sequence gap or out-of-range LSN detected.
    SeqGap,
    /// Authentication or authorization rejected.
    Unauthorized,
    /// Optimistic transaction conflicted with authoritative state.
    Conflict,
    /// Rate limit exceeded.
    RateLimited,
    /// Internal server or runtime error.
    Internal,
    /// Custom application error code.
    Custom(String),
}

impl WireErrorCode {
    /// What an authority answers if a client sent a value that does not decode.
    pub(crate) fn invalid_value() -> Self {
        Self::Custom("INVALID_VALUE".to_owned())
    }

    /// Returns the canonical wire string representation.
    #[inline]
    pub const fn as_str(&self) -> &str {
        match self {
            Self::UnsupportedVersion => "UNSUPPORTED_VERSION",
            Self::InvalidFrame => "INVALID_FRAME",
            Self::ResumeExpired => "RESUME_EXPIRED",
            Self::SeqGap => "SEQ_GAP",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::Conflict => "CONFLICT",
            Self::RateLimited => "RATE_LIMITED",
            Self::Internal => "INTERNAL",
            Self::Custom(s) => s.as_str(),
        }
    }

    /// Parses a non-empty wire string into a [`WireErrorCode`].
    pub fn parse(s: &str) -> Result<Self, WireError> {
        if s.is_empty() {
            return Err(WireError::TypeMismatch {
                expected: "non-empty error code string",
            });
        }
        Ok(match s {
            "UNSUPPORTED_VERSION" => Self::UnsupportedVersion,
            "INVALID_FRAME" => Self::InvalidFrame,
            "RESUME_EXPIRED" => Self::ResumeExpired,
            "SEQ_GAP" => Self::SeqGap,
            "UNAUTHORIZED" => Self::Unauthorized,
            "CONFLICT" => Self::Conflict,
            "RATE_LIMITED" => Self::RateLimited,
            "INTERNAL" => Self::Internal,
            other => Self::Custom(other.to_owned()),
        })
    }
}

impl fmt::Display for WireErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Computes the deterministic lexicographically sorted intersection of two capability lists.
pub fn negotiate_capabilities(
    local: &[WireCapability],
    remote: &[WireCapability],
) -> Vec<WireCapability> {
    let remote_set: BTreeSet<&str> = remote.iter().map(WireCapability::as_str).collect();
    let mut common: BTreeMap<&str, WireCapability> = BTreeMap::new();
    for cap in local {
        let key = cap.as_str();
        if remote_set.contains(key) {
            common.entry(key).or_insert_with(|| cap.clone());
        }
    }
    common.into_values().collect()
}

/// Wire Protocol v5 opt-in envelope frame (`{ "v": 5, "type": ... }`).
#[derive(Debug, Clone, PartialEq)]
pub enum WireFrame {
    /// Client/peer capability negotiation handshake initiation.
    Hello {
        /// Unique peer identifier.
        peer_id: String,
        /// Supported capabilities advertised by this peer.
        capabilities: Vec<WireCapability>,
        /// Optional last applied sequence number to immediately resume from.
        after_seq: Option<u64>,
        /// Optional logical session identifier.
        session_id: Option<String>,
    },
    /// Server/peer handshake response with negotiated capabilities and head LSN.
    Welcome {
        /// Unique server/peer identifier.
        peer_id: String,
        /// Negotiated capability intersection.
        capabilities: Vec<WireCapability>,
        /// Current authoritative head LSN.
        seq: u64,
        /// Optional logical session identifier.
        session_id: Option<String>,
        /// Recommended heartbeat interval in milliseconds.
        heartbeat_ms: Option<u64>,
        /// Whether `hello.after_seq` was served via incremental replay (`true`) or requires snapshot (`false`).
        resumed: Option<bool>,
    },
    /// Incremental state/collection patch batch with optional monotonic LSN.
    Patch {
        /// Transaction identifier for correlation and echo suppression.
        tx_id: String,
        /// Optional monotonic LSN assigned by the authoritative emitter.
        seq: Option<u64>,
        /// State patches in this transaction.
        patches: Vec<StatePatch>,
        /// Incremental collection patches in this transaction.
        collections: Vec<CollectionPatch>,
        /// Optional hint requesting explicit `ack`/`nack`.
        requires_ack: Option<bool>,
    },
    /// Full committed state resync at LSN `seq`.
    Snapshot {
        /// Authoritative LSN corresponding to this snapshot.
        seq: u64,
        /// Committed `HydratedState` map.
        state: HydratedState,
        /// Optional committed collection row snapshots keyed by collection name.
        collections: BTreeMap<String, Vec<WireValue>>,
    },
    /// Request to replay all sequenced frames with `seq > after_seq`.
    Resume {
        /// Last sequence number applied by the requester.
        after_seq: u64,
        /// Optional logical session identifier.
        session_id: Option<String>,
    },
    /// Authoritative confirmation of a client transaction, optionally carrying server patches.
    Ack {
        /// Confirmed client transaction identifier.
        tx_id: String,
        /// Optional assigned LSN.
        seq: Option<u64>,
        /// Optional authoritative patches applied atomically during optimistic settlement.
        patches: Option<Vec<StatePatch>>,
        /// Optional authoritative collection patches applied atomically during settlement.
        collections: Option<Vec<CollectionPatch>>,
    },
    /// Authoritative rejection of a client transaction, triggering optimistic revert.
    Nack {
        /// Rejected client transaction identifier.
        tx_id: String,
        /// Machine-readable rejection code.
        code: WireErrorCode,
        /// Optional human-readable rejection reason.
        reason: Option<String>,
        /// Optional LSN.
        seq: Option<u64>,
        /// Whether the client may retry this transaction.
        retryable: Option<bool>,
        /// Optional corrective patches applied after reverting the optimistic layer.
        patches: Option<Vec<StatePatch>>,
        /// Optional corrective collection patches applied after reverting the optimistic layer.
        collections: Option<Vec<CollectionPatch>>,
    },
    /// Heartbeat probe.
    Ping {
        /// Optional sender timestamp (ms) echoed back in `Pong`.
        ts: Option<u64>,
        /// Optional head LSN watermark.
        seq: Option<u64>,
    },
    /// Heartbeat response.
    Pong {
        /// Echoed timestamp from `Ping`.
        ts: Option<u64>,
        /// Optional head LSN watermark.
        seq: Option<u64>,
    },
    /// Structured protocol or application error frame.
    Error {
        /// Machine-readable error code.
        code: WireErrorCode,
        /// Human-readable error message.
        message: String,
        /// Whether the session can continue without full reconnect.
        recoverable: bool,
        /// Optional correlated transaction identifier.
        tx_id: Option<String>,
        /// Optional correlated LSN.
        seq: Option<u64>,
        /// Optional structured error metadata.
        details: Option<WireValue>,
    },
}

/// Auto-detected wire message: either a backwards-compatible v4 bare `StatePatch[]` array
/// or a v5 [`WireFrame`] object envelope.
#[derive(Debug, Clone, PartialEq)]
pub enum WireMessage {
    /// v4 bare JSON array of [`StatePatch`].
    V4(Vec<StatePatch>),
    /// v5 structured JSON object [`WireFrame`].
    V5(WireFrame),
}

impl WireMessage {
    /// Parses a JSON payload, auto-detecting v4 (`[...]`) vs v5 (`{ "v": 5, ... }`).
    pub fn from_json(json: &str) -> Result<Self, JsonError> {
        let val = WireValue::from_json(json)?;
        match &val {
            WireValue::Array(arr) => {
                let mut patches = Vec::with_capacity(arr.len());
                for item in arr {
                    let patch = StatePatch::from_wire(item).map_err(|e| JsonError {
                        offset: 0,
                        message: format!("{e}"),
                    })?;
                    patches.push(patch);
                }
                Ok(Self::V4(patches))
            }
            WireValue::Object(_) => {
                WireFrame::from_wire(&val)
                    .map(Self::V5)
                    .map_err(|e| JsonError {
                        offset: 0,
                        message: format!("{e}"),
                    })
            }
            _ => Err(JsonError {
                offset: 0,
                message: "expected JSON array (v4) or object (v5 WireFrame)".to_owned(),
            }),
        }
    }

    /// Serializes this message into canonical compact RFC-8259 JSON.
    pub fn to_json(&self) -> String {
        match self {
            Self::V4(patches) => StatePatch::slice_to_json(patches),
            Self::V5(frame) => frame.to_json(),
        }
    }
}

pub(crate) fn check_allowed_keys(
    obj: &BTreeMap<String, WireValue>,
    allowed: &[&str],
) -> Result<(), WireError> {
    for k in obj.keys() {
        if !allowed.contains(&k.as_str()) {
            return Err(WireError::TypeMismatch {
                expected: "valid WireFrame fields",
            });
        }
    }
    Ok(())
}

pub(crate) fn req_non_empty_str(
    obj: &BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<String, WireError> {
    let val = obj.get(field).ok_or(WireError::MissingField(field))?;
    let s = val
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(WireError::TypeMismatch {
            expected: "non-empty String",
        })?;
    Ok(s.to_owned())
}

fn opt_non_empty_str(
    obj: &BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<Option<String>, WireError> {
    let Some(val) = obj.get(field) else {
        return Ok(None);
    };
    let s = val
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(WireError::TypeMismatch {
            expected: "non-empty String",
        })?;
    Ok(Some(s.to_owned()))
}

pub(crate) fn opt_str(
    obj: &BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<Option<String>, WireError> {
    let Some(val) = obj.get(field) else {
        return Ok(None);
    };
    let s = val
        .as_str()
        .ok_or(WireError::TypeMismatch { expected: "String" })?;
    Ok(Some(s.to_owned()))
}

pub(crate) fn opt_bool(
    obj: &BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<Option<bool>, WireError> {
    let Some(val) = obj.get(field) else {
        return Ok(None);
    };
    val.as_bool()
        .map(Some)
        .ok_or(WireError::TypeMismatch { expected: "bool" })
}

pub(crate) fn req_u64(
    obj: &BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<u64, WireError> {
    let val = obj.get(field).ok_or(WireError::MissingField(field))?;
    u64::from_wire(val)
}

pub(crate) fn opt_u64(
    obj: &BTreeMap<String, WireValue>,
    field: &'static str,
) -> Result<Option<u64>, WireError> {
    let Some(val) = obj.get(field) else {
        return Ok(None);
    };
    u64::from_wire(val).map(Some)
}

fn req_capabilities(obj: &BTreeMap<String, WireValue>) -> Result<Vec<WireCapability>, WireError> {
    let val = obj
        .get("capabilities")
        .ok_or(WireError::MissingField("capabilities"))?;
    let arr = val.as_array().ok_or(WireError::TypeMismatch {
        expected: "Array of capability strings",
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or(WireError::TypeMismatch {
            expected: "capability string",
        })?;
        out.push(WireCapability::parse(s)?);
    }
    Ok(out)
}

fn parse_patches_array(val: &WireValue) -> Result<Vec<StatePatch>, WireError> {
    let arr = val.as_array().ok_or(WireError::TypeMismatch {
        expected: "StatePatch array",
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        out.push(StatePatch::from_wire(item)?);
    }
    Ok(out)
}

fn caps_to_wire(caps: &[WireCapability]) -> WireValue {
    WireValue::Array(
        caps.iter()
            .map(|c| WireValue::String(c.as_str().to_owned()))
            .collect(),
    )
}

fn patches_to_wire(patches: &[StatePatch]) -> WireValue {
    WireValue::Array(patches.iter().map(StatePatch::to_wire).collect())
}

fn parse_collection_patches_array(val: &WireValue) -> Result<Vec<CollectionPatch>, WireError> {
    let arr = val.as_array().ok_or(WireError::TypeMismatch {
        expected: "CollectionPatch array",
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        out.push(CollectionPatch::from_wire(item)?);
    }
    Ok(out)
}

fn collection_patches_to_wire(patches: &[CollectionPatch]) -> WireValue {
    WireValue::Array(patches.iter().map(CollectionPatch::to_wire).collect())
}

impl WireFrame {
    /// Encodes this frame as a deterministic [`WireValue::Object`].
    pub fn to_wire(&self) -> WireValue {
        let mut map = BTreeMap::new();
        map.insert(
            "v".to_owned(),
            WireValue::Int(i64::from(WIRE_PROTOCOL_VERSION)),
        );
        match self {
            Self::Hello {
                peer_id,
                capabilities,
                after_seq,
                session_id,
            } => {
                map.insert("type".to_owned(), WireValue::String("hello".to_owned()));
                map.insert("peerId".to_owned(), WireValue::String(peer_id.clone()));
                map.insert("capabilities".to_owned(), caps_to_wire(capabilities));
                if let Some(seq) = after_seq {
                    map.insert("afterSeq".to_owned(), seq.to_wire());
                }
                if let Some(sid) = session_id {
                    map.insert("sessionId".to_owned(), WireValue::String(sid.clone()));
                }
            }
            Self::Welcome {
                peer_id,
                capabilities,
                seq,
                session_id,
                heartbeat_ms,
                resumed,
            } => {
                map.insert("type".to_owned(), WireValue::String("welcome".to_owned()));
                map.insert("peerId".to_owned(), WireValue::String(peer_id.clone()));
                map.insert("capabilities".to_owned(), caps_to_wire(capabilities));
                map.insert("seq".to_owned(), seq.to_wire());
                if let Some(sid) = session_id {
                    map.insert("sessionId".to_owned(), WireValue::String(sid.clone()));
                }
                if let Some(ms) = heartbeat_ms {
                    map.insert("heartbeatMs".to_owned(), ms.to_wire());
                }
                if let Some(r) = resumed {
                    map.insert("resumed".to_owned(), WireValue::Bool(*r));
                }
            }
            Self::Patch {
                tx_id,
                seq,
                patches,
                collections,
                requires_ack,
            } => {
                map.insert("type".to_owned(), WireValue::String("patch".to_owned()));
                map.insert("txId".to_owned(), WireValue::String(tx_id.clone()));
                if let Some(s) = seq {
                    map.insert("seq".to_owned(), s.to_wire());
                }
                if !patches.is_empty() || collections.is_empty() {
                    map.insert("patches".to_owned(), patches_to_wire(patches));
                }
                if !collections.is_empty() {
                    map.insert(
                        "collections".to_owned(),
                        collection_patches_to_wire(collections),
                    );
                }
                if let Some(req) = requires_ack {
                    map.insert("requiresAck".to_owned(), WireValue::Bool(*req));
                }
            }
            Self::Snapshot {
                seq,
                state,
                collections,
            } => {
                map.insert("type".to_owned(), WireValue::String("snapshot".to_owned()));
                map.insert("seq".to_owned(), seq.to_wire());
                map.insert("state".to_owned(), WireValue::Object(state.clone()));
                if !collections.is_empty() {
                    let cols_obj = collections
                        .iter()
                        .map(|(k, rows)| (k.clone(), WireValue::Array(rows.clone())))
                        .collect();
                    map.insert("collections".to_owned(), WireValue::Object(cols_obj));
                }
            }
            Self::Resume {
                after_seq,
                session_id,
            } => {
                map.insert("type".to_owned(), WireValue::String("resume".to_owned()));
                map.insert("afterSeq".to_owned(), after_seq.to_wire());
                if let Some(sid) = session_id {
                    map.insert("sessionId".to_owned(), WireValue::String(sid.clone()));
                }
            }
            Self::Ack {
                tx_id,
                seq,
                patches,
                collections,
            } => {
                map.insert("type".to_owned(), WireValue::String("ack".to_owned()));
                map.insert("txId".to_owned(), WireValue::String(tx_id.clone()));
                if let Some(s) = seq {
                    map.insert("seq".to_owned(), s.to_wire());
                }
                if let Some(ps) = patches {
                    map.insert("patches".to_owned(), patches_to_wire(ps));
                }
                if let Some(cs) = collections {
                    map.insert("collections".to_owned(), collection_patches_to_wire(cs));
                }
            }
            Self::Nack {
                tx_id,
                code,
                reason,
                seq,
                retryable,
                patches,
                collections,
            } => {
                map.insert("type".to_owned(), WireValue::String("nack".to_owned()));
                map.insert("txId".to_owned(), WireValue::String(tx_id.clone()));
                map.insert(
                    "code".to_owned(),
                    WireValue::String(code.as_str().to_owned()),
                );
                if let Some(r) = reason {
                    map.insert("reason".to_owned(), WireValue::String(r.clone()));
                }
                if let Some(s) = seq {
                    map.insert("seq".to_owned(), s.to_wire());
                }
                if let Some(ret) = retryable {
                    map.insert("retryable".to_owned(), WireValue::Bool(*ret));
                }
                if let Some(ps) = patches {
                    map.insert("patches".to_owned(), patches_to_wire(ps));
                }
                if let Some(cs) = collections {
                    map.insert("collections".to_owned(), collection_patches_to_wire(cs));
                }
            }
            Self::Ping { ts, seq } => {
                map.insert("type".to_owned(), WireValue::String("ping".to_owned()));
                if let Some(t) = ts {
                    map.insert("ts".to_owned(), t.to_wire());
                }
                if let Some(s) = seq {
                    map.insert("seq".to_owned(), s.to_wire());
                }
            }
            Self::Pong { ts, seq } => {
                map.insert("type".to_owned(), WireValue::String("pong".to_owned()));
                if let Some(t) = ts {
                    map.insert("ts".to_owned(), t.to_wire());
                }
                if let Some(s) = seq {
                    map.insert("seq".to_owned(), s.to_wire());
                }
            }
            Self::Error {
                code,
                message,
                recoverable,
                tx_id,
                seq,
                details,
            } => {
                map.insert("type".to_owned(), WireValue::String("error".to_owned()));
                map.insert(
                    "code".to_owned(),
                    WireValue::String(code.as_str().to_owned()),
                );
                map.insert("message".to_owned(), WireValue::String(message.clone()));
                map.insert("recoverable".to_owned(), WireValue::Bool(*recoverable));
                if let Some(t) = tx_id {
                    map.insert("txId".to_owned(), WireValue::String(t.clone()));
                }
                if let Some(s) = seq {
                    map.insert("seq".to_owned(), s.to_wire());
                }
                if let Some(d) = details {
                    map.insert("details".to_owned(), d.clone());
                }
            }
        }
        WireValue::Object(map)
    }

    /// Decodes a [`WireValue::Object`] into a validated [`WireFrame`].
    pub fn from_wire(val: &WireValue) -> Result<Self, WireError> {
        let obj = val
            .as_object()
            .ok_or(WireError::TypeMismatch { expected: "Object" })?;
        let version = obj
            .get("v")
            .ok_or(WireError::MissingField("v"))?
            .as_i64()
            .ok_or(WireError::TypeMismatch { expected: "5" })?;
        if version != i64::from(WIRE_PROTOCOL_VERSION) {
            return Err(WireError::TypeMismatch { expected: "v = 5" });
        }
        let kind = req_non_empty_str(obj, "type")?;
        match kind.as_str() {
            "hello" => {
                check_allowed_keys(
                    obj,
                    &[
                        "v",
                        "type",
                        "peerId",
                        "capabilities",
                        "afterSeq",
                        "sessionId",
                    ],
                )?;
                Ok(Self::Hello {
                    peer_id: req_non_empty_str(obj, "peerId")?,
                    capabilities: req_capabilities(obj)?,
                    after_seq: opt_u64(obj, "afterSeq")?,
                    session_id: opt_non_empty_str(obj, "sessionId")?,
                })
            }
            "welcome" => {
                check_allowed_keys(
                    obj,
                    &[
                        "v",
                        "type",
                        "peerId",
                        "capabilities",
                        "seq",
                        "sessionId",
                        "heartbeatMs",
                        "resumed",
                    ],
                )?;
                Ok(Self::Welcome {
                    peer_id: req_non_empty_str(obj, "peerId")?,
                    capabilities: req_capabilities(obj)?,
                    seq: req_u64(obj, "seq")?,
                    session_id: opt_non_empty_str(obj, "sessionId")?,
                    heartbeat_ms: opt_u64(obj, "heartbeatMs")?,
                    resumed: opt_bool(obj, "resumed")?,
                })
            }
            "patch" => {
                check_allowed_keys(
                    obj,
                    &[
                        "v",
                        "type",
                        "txId",
                        "seq",
                        "patches",
                        "collections",
                        "requiresAck",
                    ],
                )?;
                let has_patches = obj.contains_key("patches");
                let has_cols = obj.contains_key("collections");
                if !has_patches && !has_cols {
                    return Err(WireError::MissingField("patches"));
                }
                let patches = match obj.get("patches") {
                    Some(v) => parse_patches_array(v)?,
                    None => Vec::new(),
                };
                let collections = match obj.get("collections") {
                    Some(v) => parse_collection_patches_array(v)?,
                    None => Vec::new(),
                };
                Ok(Self::Patch {
                    tx_id: req_non_empty_str(obj, "txId")?,
                    seq: opt_u64(obj, "seq")?,
                    patches,
                    collections,
                    requires_ack: opt_bool(obj, "requiresAck")?,
                })
            }
            "snapshot" => {
                check_allowed_keys(obj, &["v", "type", "seq", "state", "collections"])?;
                let state = obj
                    .get("state")
                    .ok_or(WireError::MissingField("state"))?
                    .as_object()
                    .ok_or(WireError::TypeMismatch { expected: "Object" })?
                    .clone();
                let mut collections = BTreeMap::new();
                if let Some(cols_val) = obj.get("collections") {
                    let cols_obj = cols_val.as_object().ok_or(WireError::TypeMismatch {
                        expected: "Object map of collection snapshots",
                    })?;
                    for (k, v) in cols_obj {
                        let rows = v.as_array().ok_or(WireError::TypeMismatch {
                            expected: "Array of WireValue rows",
                        })?;
                        collections.insert(k.clone(), rows.to_vec());
                    }
                }
                Ok(Self::Snapshot {
                    seq: req_u64(obj, "seq")?,
                    state,
                    collections,
                })
            }
            "resume" => {
                check_allowed_keys(obj, &["v", "type", "afterSeq", "sessionId"])?;
                Ok(Self::Resume {
                    after_seq: req_u64(obj, "afterSeq")?,
                    session_id: opt_non_empty_str(obj, "sessionId")?,
                })
            }
            "ack" => {
                check_allowed_keys(obj, &["v", "type", "txId", "seq", "patches", "collections"])?;
                let patches = match obj.get("patches") {
                    Some(v) => Some(parse_patches_array(v)?),
                    None => None,
                };
                let collections = match obj.get("collections") {
                    Some(v) => Some(parse_collection_patches_array(v)?),
                    None => None,
                };
                Ok(Self::Ack {
                    tx_id: req_non_empty_str(obj, "txId")?,
                    seq: opt_u64(obj, "seq")?,
                    patches,
                    collections,
                })
            }
            "nack" => {
                check_allowed_keys(
                    obj,
                    &[
                        "v",
                        "type",
                        "txId",
                        "code",
                        "reason",
                        "seq",
                        "retryable",
                        "patches",
                        "collections",
                    ],
                )?;
                let code = WireErrorCode::parse(&req_non_empty_str(obj, "code")?)?;
                let patches = match obj.get("patches") {
                    Some(v) => Some(parse_patches_array(v)?),
                    None => None,
                };
                let collections = match obj.get("collections") {
                    Some(v) => Some(parse_collection_patches_array(v)?),
                    None => None,
                };
                Ok(Self::Nack {
                    tx_id: req_non_empty_str(obj, "txId")?,
                    code,
                    reason: opt_str(obj, "reason")?,
                    seq: opt_u64(obj, "seq")?,
                    retryable: opt_bool(obj, "retryable")?,
                    patches,
                    collections,
                })
            }
            "ping" => {
                check_allowed_keys(obj, &["v", "type", "ts", "seq"])?;
                Ok(Self::Ping {
                    ts: opt_u64(obj, "ts")?,
                    seq: opt_u64(obj, "seq")?,
                })
            }
            "pong" => {
                check_allowed_keys(obj, &["v", "type", "ts", "seq"])?;
                Ok(Self::Pong {
                    ts: opt_u64(obj, "ts")?,
                    seq: opt_u64(obj, "seq")?,
                })
            }
            "error" => {
                check_allowed_keys(
                    obj,
                    &[
                        "v",
                        "type",
                        "code",
                        "message",
                        "recoverable",
                        "txId",
                        "seq",
                        "details",
                    ],
                )?;
                let code = WireErrorCode::parse(&req_non_empty_str(obj, "code")?)?;
                let message = obj
                    .get("message")
                    .ok_or(WireError::MissingField("message"))?
                    .as_str()
                    .ok_or(WireError::TypeMismatch { expected: "String" })?
                    .to_owned();
                let recoverable = obj
                    .get("recoverable")
                    .ok_or(WireError::MissingField("recoverable"))?
                    .as_bool()
                    .ok_or(WireError::TypeMismatch { expected: "bool" })?;
                Ok(Self::Error {
                    code,
                    message,
                    recoverable,
                    tx_id: opt_non_empty_str(obj, "txId")?,
                    seq: opt_u64(obj, "seq")?,
                    details: obj.get("details").cloned(),
                })
            }
            _ => Err(WireError::TypeMismatch {
                expected: "known WireFrame type",
            }),
        }
    }

    /// Serializes this frame into canonical compact RFC-8259 JSON.
    pub fn to_json(&self) -> String {
        self.to_wire().to_json()
    }

    /// Parses a JSON string into a validated [`WireFrame`].
    pub fn from_json(json: &str) -> Result<Self, JsonError> {
        let val = WireValue::from_json(json)?;
        Self::from_wire(&val).map_err(|e| JsonError {
            offset: 0,
            message: format!("{e}"),
        })
    }
}
