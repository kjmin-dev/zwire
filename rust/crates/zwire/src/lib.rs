//! **zwire** — zero-dependency, `#![no_std]` (`alloc`) transactional reactive state engine
//! for Rust.
//!
//! Umbrella facade re-exporting:
//! - [`core`] (`zwire-core`) — Zero-global scoped push-pull arena & deadlock-free `SyncScope`
//! - [`tx`] (`zwire-tx`) — Rebaseable `OptimisticLayer`, RAII `OptimisticGuard`, atomic
//!   `try_settle`, and STM read-verify `Draft`
//! - [`collections`] (`zwire-collections`) — Exact 2-level Chunked B-Tree + `O(1)` Top-K
//! - [`protocol`] (`zwire-protocol`) — Zero-dep JSON `WireValue`, out-of-order hydration,
//!   `ExternalSource`, `SyncBridge`, and `InspectorHook` compatible with `@zwire/core`
//! - [`ReactiveCollection`] — First-class reactive `top_k_signal(k)` bridging `collections` + `core`

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

#[cfg(feature = "core")]
mod change_feed;
#[cfg(feature = "core")]
pub mod optics;
#[cfg(feature = "core")]
mod owned;
#[cfg(feature = "core")]
pub mod resource;
#[cfg(feature = "core")]
pub mod store;

#[cfg(feature = "derive")]
pub use zwire_derive::ReactiveStore;
#[cfg(all(feature = "derive", feature = "sync"))]
pub use zwire_derive::SyncReactiveStore;

#[cfg(feature = "collections")]
pub use zwire_collections as collections;
#[cfg(feature = "core")]
pub use zwire_core as core;
#[cfg(feature = "protocol")]
pub use zwire_protocol as protocol;
#[cfg(feature = "tx")]
pub use zwire_tx as tx;

#[cfg(all(feature = "core", feature = "collections"))]
mod key_revisions;
#[cfg(all(feature = "core", feature = "collections"))]
mod pure_reactive_collection;
#[cfg(all(feature = "core", feature = "collections"))]
pub use pure_reactive_collection::PureReactiveCollection;

#[cfg(all(feature = "core", feature = "collections"))]
mod reactive_collection;
#[cfg(all(feature = "core", feature = "collections"))]
pub use reactive_collection::{CollectionChange, ReactiveCollection};

#[cfg(all(feature = "sync", feature = "collections"))]
mod sync_pure_reactive_collection;
#[cfg(all(feature = "sync", feature = "collections"))]
pub use sync_pure_reactive_collection::SyncPureReactiveCollection;

#[cfg(all(feature = "sync", feature = "collections"))]
mod sync_reactive_collection;
#[cfg(all(feature = "sync", feature = "collections"))]
mod sync_top_k;
#[cfg(all(feature = "sync", feature = "collections"))]
pub use sync_reactive_collection::SyncReactiveCollection;

#[cfg(all(feature = "tx", feature = "collections"))]
mod row_log;
#[cfg(all(feature = "collections", feature = "tx"))]
mod transactional_collection;
#[cfg(all(feature = "sync", feature = "tx", feature = "collections"))]
pub use transactional_collection::SyncTransactionalCollection;
#[cfg(all(feature = "tx", feature = "collections"))]
pub use transactional_collection::{RowEdit, TransactionalCollection};

#[cfg(all(feature = "core", feature = "protocol"))]
mod protocol_bridge;
#[cfg(all(feature = "core", feature = "protocol"))]
pub use protocol_bridge::apply_map_store_patch;
#[cfg(all(feature = "sync", feature = "protocol"))]
pub use protocol_bridge::apply_sync_map_store_patch;
#[cfg(all(feature = "tx", feature = "protocol"))]
pub use protocol_bridge::bind_optimistic_layer;
#[cfg(all(feature = "sync", feature = "tx", feature = "protocol"))]
pub use protocol_bridge::bind_sync_optimistic_layer;

/// Convenient re-exports of the most commonly used `zwire` primitives.
pub mod prelude {
    #[cfg(feature = "derive")]
    pub use crate::ReactiveStore;
    #[cfg(all(feature = "derive", feature = "sync"))]
    pub use crate::SyncReactiveStore;
    #[cfg(all(feature = "sync", feature = "tx", feature = "collections"))]
    pub use crate::SyncTransactionalCollection;
    #[cfg(all(feature = "tx", feature = "collections"))]
    pub use crate::TransactionalCollection;
    #[cfg(all(feature = "core", feature = "protocol"))]
    pub use crate::apply_map_store_patch;
    #[cfg(all(feature = "sync", feature = "protocol"))]
    pub use crate::apply_sync_map_store_patch;
    #[cfg(all(feature = "tx", feature = "protocol"))]
    pub use crate::bind_optimistic_layer;
    #[cfg(all(feature = "sync", feature = "tx", feature = "protocol"))]
    pub use crate::bind_sync_optimistic_layer;
    #[cfg(feature = "collections")]
    pub use crate::collections::{AcceptAll, Collection, KeyedCollection, TopKViewId};
    #[cfg(feature = "core")]
    pub use crate::core::{
        Atom, AtomOptions, BatchGuard, Computed, ComputedOptions, CoreError, EvalContext,
        GraphNodeInfo, GraphNodeKind, GraphNodeState, HookGuard, NodeId, Owner, OwnerId, Scope,
        ScopeMode, Scoped, Signal, Subscription, WatchOptions, WeakScope, format_graph_dot,
        format_graph_mermaid,
    };
    #[cfg(feature = "sync")]
    pub use crate::core::{
        SyncAtom, SyncAtomOptions, SyncBatchGuard, SyncCleanupFn, SyncComputed,
        SyncComputedOptions, SyncEvalContext, SyncHookGuard, SyncOwner, SyncScope, SyncScoped,
        SyncSignal, SyncSubscription, WeakSyncScope,
    };
    #[cfg(feature = "core")]
    pub use crate::optics::Lens;
    #[cfg(feature = "protocol")]
    pub use crate::protocol::{
        CollectionBridgeTarget, CollectionPatch, CollectionPatchOp, CollectionSyncAdapter,
        CollectionSyncBridge, CollectionSyncBridgeOptions, CollectionWireDelta, DevtoolsEvent,
        DevtoolsRecorder, ExternalSource, HeartbeatStatus, HydratedState, InspectorHook,
        OptimisticSettlement, PatchOp, PatchOrigin, ReplayLog, ReplayResult, SettlementCallbacks,
        SharedFrame, StatePatch, SyncAdapter, SyncBridge, SyncBridgeOptions, WIRE_PROTOCOL_VERSION,
        WireAuthority, WireAuthorityOptions, WireCapability, WireCheckpoint, WireCodec,
        WireDecision, WireErrorCode, WireFrame, WireFrameAdapter, WireMessage, WirePeer,
        WireSession, WireSessionOptions, WireSessionRole, WireSessionState, WireTransaction,
        WireValue, attach_devtools_recorder, attach_inspector, coalesce_collection_deltas,
        create_collection_sync_bridge, create_sync_bridge, create_wire_authority,
        create_wire_session, decode_keyed_wire, dehydrate, dehydrate_json, delete_keyed,
        encode_keyed_wire, from_external_source, hydratable, hydrate, hydrate_json,
        negotiate_capabilities,
    };
    #[cfg(all(feature = "protocol", feature = "sync"))]
    pub use crate::protocol::{
        SyncCollectionBridgeTarget, SyncCollectionSyncAdapter, SyncCollectionSyncBridge,
        SyncCollectionSyncBridgeOptions, SyncDevtoolsRecorder, SyncExternalSource,
        SyncInspectorGuard, SyncInspectorHook, SyncOptimisticSettlement, SyncSettlementCallbacks,
        SyncWireAuthority, SyncWireAuthorityOptions, SyncWireFrameAdapter, SyncWirePeer,
        SyncWireSession, SyncWireSessionOptions, SyncWireTransaction, ThreadSyncAdapter,
        ThreadSyncBridge, ThreadSyncBridgeOptions, attach_sync_devtools_recorder,
        attach_sync_inspector, create_sync_collection_sync_bridge, create_sync_wire_authority,
        create_sync_wire_session, create_thread_sync_bridge, create_thread_sync_bridge_with,
        from_sync_external_source, from_sync_external_source_with_eq, register_sync_hydratable,
        sync_dehydrate, sync_dehydrate_json, sync_delete_keyed, sync_hydratable, sync_hydrate,
        sync_hydrate_json,
    };
    #[cfg(feature = "sync")]
    pub use crate::resource::SyncResource;
    #[cfg(feature = "core")]
    pub use crate::resource::{Resource, ResourceState};
    #[cfg(feature = "sync")]
    pub use crate::store::SyncMapStore;
    #[cfg(feature = "core")]
    pub use crate::store::{MapStore, MapStoreChange, projection};
    #[cfg(feature = "tx")]
    pub use crate::tx::{
        Draft, DraftBase, DraftError, OptimisticGuard, OptimisticLayer, run_optimistic,
    };
    #[cfg(all(feature = "sync", feature = "tx"))]
    pub use crate::tx::{
        SyncDraft, SyncOptimisticGuard, SyncOptimisticLayer, SyncSettlement, run_sync_optimistic,
    };
    #[cfg(all(feature = "core", feature = "collections"))]
    pub use crate::{CollectionChange, PureReactiveCollection, ReactiveCollection};
    #[cfg(all(feature = "sync", feature = "collections"))]
    pub use crate::{SyncPureReactiveCollection, SyncReactiveCollection};
}

#[cfg(all(
    doctest,
    feature = "std",
    feature = "core",
    feature = "tx",
    feature = "collections",
    feature = "protocol"
))]
#[doc = include_str!("../README.md")]
mod readme_doctests {}
