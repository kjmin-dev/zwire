//! Zero-global scoped push-pull reactive arena for Rust.
//!
//! - Zero runtime dependencies
//! - `#![forbid(unsafe_code)]`
//! - `#![no_std]` with `alloc` (`std` + `sync` enabled by default)

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

#[cfg(feature = "sync")]
mod callbacks;
mod changes;
mod derive;
mod export;
mod flags;
pub mod internal;
#[cfg(feature = "sync")]
mod outbox;
mod owner;
mod panics;
mod scope;
#[cfg(feature = "sync")]
mod sync;
mod teardown;
mod types;

pub use changes::Changes;
pub use export::{format_graph_dot, format_graph_mermaid};
pub use owner::{Owner, Scoped};
pub use scope::{BatchGuard, EvalContext, Scope, WeakScope};
#[cfg(feature = "sync")]
pub use sync::{
    SyncAtom, SyncAtomOptions, SyncBatchGuard, SyncCleanupFn, SyncComputed, SyncComputedOptions,
    SyncEvalContext, SyncHookGuard, SyncScope, SyncSignal, SyncSubscription, WeakSyncScope,
};
pub use types::{
    Atom, AtomOptions, CleanupFn, Computed, ComputedOptions, CoreError, ErrorSource, GraphNodeInfo,
    GraphNodeKind, GraphNodeState, HookGuard, NodeId, OwnerId, ScopeMode, Signal, Subscription,
    WatchOptions,
};
#[cfg(feature = "sync")]
pub use {changes::SyncChanges, owner::SyncOwner, owner::SyncScoped};

#[cfg(test)]
mod tests;

#[cfg(all(doctest, feature = "std"))]
#[doc = include_str!("../README.md")]
mod readme_doctests {}
