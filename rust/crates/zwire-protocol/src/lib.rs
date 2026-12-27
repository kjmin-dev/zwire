//! Open state wire protocols, zero-dependency JSON hydration, [`ExternalSource`],
//! [`SyncBridge`], and [`InspectorHook`] for [`zwire_core::Scope`].
//!
//! 100% wire-compatible with `@zwire/core/protocol` and `spec/protocol.md`.

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod authority;
mod authority_state;
mod checkpoint;
mod collection;
#[cfg(feature = "derive")]
mod derive;
mod external;
mod frame;
mod inspector;
mod outbox;
mod session;
mod session_state;
mod ssr;
#[cfg(feature = "sync")]
mod sync_authority;
mod sync_bridge;
#[cfg(feature = "sync")]
mod sync_collection;
#[cfg(feature = "sync")]
mod sync_session;
#[cfg(feature = "sync")]
mod threaded;
mod wire;
pub use authority::{
    WireAuthority, WireAuthorityOptions, WirePeer, WireTransaction, create_wire_authority,
};
pub use authority_state::SharedFrame;
pub use checkpoint::{WireCheckpoint, WireDecision};
#[cfg(feature = "sync")]
pub use collection::SyncCollectionBridgeTarget;
pub use collection::{
    CollectionBridgeTarget, CollectionPatch, CollectionPatchOp, CollectionSyncAdapter,
    CollectionSyncBridge, CollectionSyncBridgeOptions, CollectionWireDelta,
    coalesce_collection_deltas, create_collection_sync_bridge,
};
#[cfg(feature = "sync")]
pub use sync_authority::{
    SyncWireAuthority, SyncWireAuthorityOptions, SyncWirePeer, SyncWireTransaction,
    create_sync_wire_authority,
};
#[cfg(feature = "sync")]
pub use sync_collection::{
    SyncCollectionSyncAdapter, SyncCollectionSyncBridge, SyncCollectionSyncBridgeOptions,
    create_sync_collection_sync_bridge,
};
#[cfg(feature = "sync")]
pub use sync_session::{
    SyncOptimisticSettlement, SyncSettlementCallbacks, SyncWireFrameAdapter, SyncWireSession,
    SyncWireSessionOptions, create_sync_wire_session,
};
#[cfg(feature = "sync")]
pub use threaded::{
    SyncDevtoolsRecorder, SyncExternalSource, SyncInspectorGuard, SyncInspectorHook,
    ThreadSyncAdapter, ThreadSyncBridge, ThreadSyncBridgeOptions, attach_sync_devtools_recorder,
    attach_sync_inspector, create_thread_sync_bridge, create_thread_sync_bridge_with,
    from_sync_external_source, from_sync_external_source_with_eq, register_sync_hydratable,
    sync_dehydrate, sync_dehydrate_json, sync_delete_keyed, sync_hydratable, sync_hydrate,
    sync_hydrate_json,
};

pub use external::{ExternalSource, from_external_source, from_external_source_with_eq};
pub use frame::{
    WIRE_PROTOCOL_VERSION, WireCapability, WireErrorCode, WireFrame, WireMessage,
    negotiate_capabilities,
};
pub use inspector::{
    ComputeTraceEvent, DevtoolsEvent, DevtoolsRecorder, FlushTraceEvent, InspectorHook,
    WriteTraceEvent, attach_devtools_recorder, attach_inspector,
};
pub use session::{
    HeartbeatStatus, OptimisticSettlement, ReplayLog, ReplayResult, SettlementCallbacks,
    WireFrameAdapter, WireSession, WireSessionOptions, WireSessionRole, WireSessionState,
    create_wire_session,
};
pub use ssr::{
    HydratedState, decode_keyed_wire, dehydrate, dehydrate_json, delete_keyed, encode_keyed_wire,
    encode_keyed_wire_ref, hydratable, hydrate, hydrate_json, register_hydratable,
};
pub use sync_bridge::{
    PatchOp, PatchOrigin, StatePatch, SyncAdapter, SyncBridge, SyncBridgeOptions,
    create_sync_bridge,
};
pub use wire::{JsonError, WireCodec, WireError, WireValue};
#[cfg(feature = "derive")]
pub use zwire_derive::WireCodec;

#[cfg(all(doctest, feature = "std"))]
#[doc = include_str!("../README.md")]
mod readme_doctests {}

#[cfg(test)]
mod tests;
