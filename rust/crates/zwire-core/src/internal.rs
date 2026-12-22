//! Low-level extension hooks for the strict 2-Tier Star Topology.
//!
//! Companion crates (`zwire-tx`, `zwire-protocol`, `zwire`) compose with
//! `zwire-core` solely through these 5 zero-cost extension slots without creating circular
//! dependencies.

use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::cell::RefCell;
use core::mem::DropGuard;

#[cfg(feature = "sync")]
pub use crate::callbacks::{
    callback_depth, change_writer, run_callback, run_delivery, sync_change_origin,
    with_sync_change_origin,
};
#[cfg(feature = "sync")]
pub use crate::outbox::SyncOutbox;
pub use crate::panics::CallbackPanics;
use crate::scope::{Scope, ScopeInner};
use crate::types::{
    Computed, CoreError, ErrorSource, HookGuard, NodeId, TypedEqFn, UnwatchedCallback,
    WatchedCallback,
};

#[cfg(feature = "sync")]
pub use crate::sync::{
    SyncAtomChange, SyncAtomSnapshot, SyncCommitEvent, SyncComputeGuard, SyncReadVersion, SyncVal,
};

/// Type-erased reference-counted value stored in a single-threaded [`Scope`].
pub type AnyVal = Rc<dyn Any>;

/// An ordered optimistic intent attached to an atom via [`AtomExt`].
#[derive(Clone)]
pub struct LayerIntentRecord {
    /// Monotonic sequence number of the owning optimistic layer.
    pub layer_seq: u64,
    /// Pure intent transformer `(prev_effective) -> next_effective`.
    pub updater: Rc<dyn Fn(&dyn Any) -> AnyVal>,
}

impl core::fmt::Debug for LayerIntentRecord {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("LayerIntentRecord")
            .field("layer_seq", &self.layer_seq)
            .finish_non_exhaustive()
    }
}

/// Extension slot lazily allocated on an atom when optimistic layers or sync keys attach.
pub struct AtomExt {
    /// Committed base value before active optimistic intents are folded.
    pub base_val: AnyVal,
    /// Monotonic version of the committed base value.
    pub base_ver: u64,
    /// Optional registered hydration/sync key.
    pub key: Option<String>,
    /// Active optimistic intents sorted ascending by `layer_seq`.
    pub intents: Vec<LayerIntentRecord>,
}

impl core::fmt::Debug for AtomExt {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("AtomExt")
            .field("base_ver", &self.base_ver)
            .field("key", &self.key)
            .field("intent_count", &self.intents.len())
            .finish_non_exhaustive()
    }
}

/// Interceptor slot installed on a [`Scope`] while a detached `Draft` executes.
pub trait DraftInterceptor {
    /// Intercepts an atom read during a draft.
    fn read_atom(&self, scope: &Scope, id: NodeId) -> Result<AnyVal, CoreError>;
    /// Intercepts an atom direct write during a draft.
    fn write_atom(&self, scope: &Scope, id: NodeId, next: AnyVal) -> Result<(), CoreError>;
    /// Intercepts an atom functional update during a draft.
    fn update_atom(
        &self,
        scope: &Scope,
        id: NodeId,
        updater: &dyn Fn(&dyn Any) -> AnyVal,
    ) -> Result<(), CoreError>;
    /// Intercepts a computed read during a draft.
    fn read_computed(&self, scope: &Scope, id: NodeId) -> Result<AnyVal, CoreError>;
    /// Hands over the value staged for `id`, if any. The caller stages the next one.
    fn take_staged(&self, id: NodeId) -> Option<AnyVal> {
        let _ = id;
        None
    }
    /// Keeps `guard`, which owns atoms that a read of `id` depends on, until the draft is closed.
    fn retain(&self, id: NodeId, guard: &dyn Fn() -> Rc<dyn Any>) {
        let _ = (id, guard);
    }
}

/// Callback invoked whenever a committed atom write occurs.
pub type WriteCaptureFn = Rc<dyn Fn(NodeId, &AnyVal, &AnyVal, u64)>;

/// Instrumentation hooks attached to a [`Scope`] (e.g., `attach_inspector`, `SyncBridge`).
#[derive(Default, Clone)]
pub struct ScopeInstrumentation {
    /// Called after a committed atom write (`id`, `prev_base`, `next_base`, `prev_base_ver`).
    pub on_write: Option<WriteCaptureFn>,
    /// Called after a computed recalculates (`id`, `value`, `changed`, `version`).
    pub on_compute: Option<Rc<dyn Fn(NodeId, &AnyVal, bool, u64)>>,
    /// Called after a scope flush finishes (`effect_count`).
    pub on_flush: Option<Rc<dyn Fn(usize)>>,
    /// Called when an error/panic occurs in compute, effect, or flush hook.
    pub on_error: Option<Rc<dyn Fn(&str, ErrorSource)>>,
}

impl core::fmt::Debug for ScopeInstrumentation {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ScopeInstrumentation")
            .field("on_write", &self.on_write.is_some())
            .field("on_compute", &self.on_compute.is_some())
            .field("on_flush", &self.on_flush.is_some())
            .field("on_error", &self.on_error.is_some())
            .finish()
    }
}

/// Ensures an atom has a lazily allocated [`AtomExt`] slot initialized from its current value.
pub fn ensure_atom_ext(scope: &Scope, id: NodeId) -> Result<(), CoreError> {
    scope.ensure_atom_ext_impl(id)
}

/// Returns the committed base value of an atom (ignoring active optimistic intents).
pub fn get_committed_val(scope: &Scope, id: NodeId) -> Result<AnyVal, CoreError> {
    scope.get_committed_val_impl(id)
}

/// Returns the committed base version of an atom.
pub fn get_committed_ver(scope: &Scope, id: NodeId) -> Result<u64, CoreError> {
    scope.get_committed_ver_impl(id)
}

/// Returns `(effective_val, effective_ver)` of an atom.
pub fn get_effective_val_and_ver(scope: &Scope, id: NodeId) -> Result<(AnyVal, u64), CoreError> {
    scope.get_effective_val_and_ver_impl(id)
}

/// Inserts an optimistic intent in `layer_seq` order and recomputes the atom's effective value.
pub fn push_layer_intent(
    scope: &Scope,
    id: NodeId,
    record: LayerIntentRecord,
) -> Result<(), CoreError> {
    scope.push_layer_intent_impl(id, record)
}

/// Removes all intents belonging to `layer_seq` from an atom's extension slot.
pub fn strip_layer_intents(scope: &Scope, id: NodeId, layer_seq: u64) {
    scope.strip_layer_intents_impl(id, layer_seq);
}

/// Atomically captures `(base_val, base_ver, eff_val, eff_ver)` and optionally strips all
/// optimistic intents belonging to `remove_layer` in a single borrow.
pub fn snapshot_and_strip_layer(
    scope: &Scope,
    id: NodeId,
    remove_layer: Option<u64>,
) -> Option<(AnyVal, u64, AnyVal, u64)> {
    scope.snapshot_and_strip_layer_impl(id, remove_layer)
}

/// Re-folds an atom's committed base through all active optimistic intents and propagates any
/// effective change.
pub fn recompute_atom_effective_value(scope: &Scope, id: NodeId) -> Result<(), CoreError> {
    scope.recompute_atom_effective_value_impl(id)
}

/// Writes directly to an atom's committed base value, bypassing any active draft interceptor.
pub fn write_atom_base_raw(scope: &Scope, id: NodeId, next_base: AnyVal) {
    scope.write_atom_base_raw_impl(id, next_base);
}

/// Atomically restores an atom's committed base and effective snapshot during a `settle()`
/// rollback.
pub fn restore_atom_snapshot(
    scope: &Scope,
    id: NodeId,
    prev_base: AnyVal,
    prev_base_ver: u64,
    prev_eff: &AnyVal,
    prev_eff_ver: u64,
) {
    scope.restore_atom_snapshot_impl(id, prev_base, prev_base_ver, prev_eff, prev_eff_ver);
}

/// Returns `true` while a `Draft` interceptor is currently active on `scope`.
#[inline]
pub fn has_active_draft(scope: &Scope) -> bool {
    scope.has_active_draft_impl()
}

/// Lets the active draft, if any, keep the owner of atom `id` alive, so that it can still verify
/// its reads after the last handle is gone.
pub fn retain_in_draft(scope: &Scope, id: NodeId, guard: impl Fn() -> Rc<dyn Any>) {
    if let Some(draft) = scope.active_draft_impl() {
        draft.retain(id, &guard);
    }
}

/// Changes the value of atom `id` in the active draft. Copies it only if the draft has not staged
/// one yet or somebody else holds it.
///
/// `change` must not read the atom.
pub fn change_in_draft<T: Clone + 'static, R>(
    scope: &Scope,
    id: NodeId,
    change: impl FnOnce(&mut T) -> R,
) -> Result<R, CoreError> {
    let draft = scope.active_draft_impl().ok_or(CoreError::Disposed)?;
    let staged = draft.take_staged(id);
    let was_staged = staged.is_some();
    let value = staged.map_or_else(|| draft.read_atom(scope, id), Ok)?;
    // Whatever happens, a value that was staged stays staged.
    let mut value = DropGuard::new(value, |value| {
        if was_staged {
            let _ = draft.write_atom(scope, id, value);
        }
    });
    if Rc::get_mut(&mut value).is_none() {
        let copy = value.downcast_ref::<T>().cloned();
        *value = Rc::new(copy.ok_or(CoreError::TypeMismatch)?);
    }
    let result = Rc::get_mut(&mut value)
        .and_then(|value| value.downcast_mut::<T>())
        .map(change)
        .ok_or(CoreError::TypeMismatch)?;
    draft.write_atom(scope, id, DropGuard::dismiss(value))?;
    Ok(result)
}

/// Temporarily installs or clears the active [`DraftInterceptor`] on `scope`, restoring the
/// previous interceptor on exit or panic.
pub fn with_draft<R>(
    scope: &Scope,
    draft: Option<Rc<dyn DraftInterceptor>>,
    f: impl FnOnce() -> R,
) -> R {
    scope.with_draft_impl(draft, f)
}

/// Evaluates a computed node's closure directly under a `Draft` overlay with cycle detection and
/// dependency tracking suppressed.
pub fn eval_computed_for_draft(
    scope: &Scope,
    id: NodeId,
    draft: Rc<dyn DraftInterceptor>,
) -> Result<AnyVal, CoreError> {
    scope.eval_computed_for_draft_impl(id, draft)
}

/// Polls an external source atom if `F_EXTERNAL` is set, bypassing draft interception.
pub fn poll_external_if_needed(scope: &Scope, id: NodeId) {
    scope.poll_external_if_needed_impl(id);
}

/// Returns `true` if `id` is a live `F_EXTERNAL` node.
pub fn is_external_node(scope: &Scope, id: NodeId) -> bool {
    scope.is_external_node_impl(id)
}

/// Allocates a unique monotonic token for deduplicating flush hooks or write captures.
pub fn alloc_token(scope: &Scope) -> u64 {
    scope.alloc_token_impl()
}

/// Schedules a deduplicated hook to run before effects at the end of the current batch (or
/// immediately if not batching).
pub fn schedule_flush_hook(scope: &Scope, token: u64, hook: Rc<dyn Fn()>) {
    scope.schedule_flush_hook_impl(token, hook);
}

/// Removes a scheduled flush hook by token.
pub fn remove_flush_hook(scope: &Scope, token: u64) {
    scope.remove_flush_hook_impl(token);
}

/// Registers an atom under a string key, immediately consuming any buffered out-of-order hydrated
/// value.
pub fn register_keyed_atom(scope: &Scope, key: &str, id: NodeId) {
    scope.register_keyed_atom_impl(key, id);
}

/// Stores an out-of-order hydrated value until an atom registers under `key`.
pub fn buffer_hydrated_value(scope: &Scope, key: String, val: AnyVal) {
    scope.buffer_hydrated_value_impl(key, val);
}

/// Deletes a buffered hydrated key if present.
pub fn delete_hydrated_key(scope: &Scope, key: &str) {
    scope.delete_hydrated_key_impl(key);
}

/// Looks up the registered atom [`NodeId`] for `key`.
pub fn find_keyed_atom(scope: &Scope, key: &str) -> Option<NodeId> {
    scope.find_keyed_atom_impl(key)
}

/// Looks up the registered key for an atom [`NodeId`], if any.
pub fn find_atom_key(scope: &Scope, id: NodeId) -> Option<String> {
    scope.find_atom_key_impl(id)
}

/// Lists all currently registered `(key, NodeId)` pairs in deterministic sorted key order.
pub fn keyed_atoms(scope: &Scope) -> Vec<(String, NodeId)> {
    scope.keyed_atoms_impl()
}

/// Pushes a write-capture interceptor (used by `OptimisticLayer::settle()` for atomic rollback).
pub fn push_write_capture(scope: &Scope, token: u64, capture: WriteCaptureFn) {
    scope.push_write_capture_impl(token, capture);
}

/// Pops a write-capture interceptor by token.
pub fn pop_write_capture(scope: &Scope, token: u64) {
    scope.pop_write_capture_impl(token);
}

/// Returns `true` while an atomic write that can still roll back is capturing writes.
pub fn is_capturing_writes(scope: &Scope) -> bool {
    scope.is_capturing_writes_impl()
}

/// Bridge that the changes made right now come from, or 0 for local ones.
pub fn change_origin(scope: &Scope) -> usize {
    scope.change_origin_impl()
}

/// Replaces [`change_origin`] and returns the previous one, which the caller must restore.
pub fn set_change_origin(scope: &Scope, origin: usize) -> usize {
    scope.set_change_origin_impl(origin)
}

/// Attributes the changes and change subscriptions made by `f` to the bridge `origin`.
///
/// A collection does not report a bridge's own patches back to it. `origin` is any nonzero
/// number no other live bridge uses, such as the address of an allocation the bridge owns.
///
/// Runs as a batch, so that effects run afterwards: what they write is a local change.
pub fn with_change_origin<R>(scope: &Scope, origin: usize, f: impl FnOnce() -> R) -> R {
    scope.batch(|| {
        let _restore = DropGuard::new(set_change_origin(scope, origin), |previous| {
            set_change_origin(scope, previous);
        });
        f()
    })
}

/// Commits a value staged by a draft, given a callback that writes the atom's committed base.
pub type DraftCommitFn = Rc<dyn Fn(&Scope, &AnyVal, &dyn Fn(AnyVal))>;

#[derive(Default)]
struct DraftCommits(RefCell<BTreeMap<NodeId, DraftCommitFn>>);

/// Makes drafts commit their staged value of `id` through `commit` instead of replacing the
/// committed value, so an atom that stands for many rows can merge only the staged ones.
pub fn set_draft_commit(scope: &Scope, id: NodeId, commit: DraftCommitFn) {
    let commits = get_or_init_scope_ext(scope, DraftCommits::default);
    let mut map = commits.0.borrow_mut();
    let dead: Vec<_> = map
        .extract_if(.., |id, _| !is_node_alive(scope, *id))
        .collect();
    let previous = map.insert(id, commit);
    drop(map);
    drop((dead, previous));
}

/// Writes a value staged by a draft to the committed base of `id`.
pub fn commit_draft_write(scope: &Scope, id: NodeId, staged: AnyVal) {
    let commits = get_or_init_scope_ext(scope, DraftCommits::default);
    let commit = commits.0.borrow().get(&id).map(Rc::clone);
    match commit {
        Some(commit) => commit(scope, &staged, &|next| {
            write_atom_base_raw(scope, id, next);
        }),
        None => write_atom_base_raw(scope, id, staged),
    }
}

/// Returns `true` if there is an outer write capture or instrumentation `on_write` listener behind
/// the top capture.
pub fn should_forward_captured_write(scope: &Scope) -> bool {
    scope.should_forward_captured_write_impl()
}

/// Returns `true` if there is any active write capture or instrumentation `on_write` listener.
pub fn has_write_listeners(scope: &Scope) -> bool {
    scope.has_write_listeners_impl()
}

/// Forwards a buffered write capture to outer captures / base instrumentation after `settle()`
/// succeeds.
pub fn emit_captured_write(
    scope: &Scope,
    id: NodeId,
    prev_base: &AnyVal,
    next_base: &AnyVal,
    prev_base_ver: u64,
) {
    scope.emit_captured_write_impl(id, prev_base, next_base, prev_base_ver);
}

/// Registers multiplexed scope instrumentation hooks, returning an RAII [`HookGuard`].
pub fn register_instrumentation(scope: &Scope, hooks: ScopeInstrumentation) -> HookGuard {
    scope.register_instrumentation_impl(hooks)
}

/// Creates a read-only `F_EXTERNAL` reactive signal backed by an external snapshot source or
/// incremental collection.
pub fn create_external_signal<T: 'static>(
    scope: &Scope,
    initial: T,
    equals: Option<TypedEqFn<T>>,
    poll: Rc<dyn Fn(&Scope)>,
    on_watched: Option<WatchedCallback>,
    on_unwatched: Option<UnwatchedCallback>,
) -> Computed<T> {
    scope.create_external_signal_impl(initial, equals, poll, on_watched, on_unwatched)
}

/// Silently updates an external signal's cached value and increments its version without
/// propagating (used during unwatched polling or lazy `on_watched` sync).
pub fn update_external_silent<T: 'static>(scope: &Scope, id: NodeId, next: T) -> bool {
    scope.update_external_silent_impl(id, Rc::new(next))
}

/// Publishes `value` as `version` of an externally sourced [`crate::SyncAtom`] unless `gate`
/// already records that version or a newer one, and returns whether it advanced the gate.
///
/// `gate` must be dedicated to `atom` and start at the version of the atom's initial value. The
/// comparison, the subscriber check, and the write share one arena critical section: racing
/// publishers never regress the atom, a subscriber that links before the write is always
/// notified, and `gate >= version` implies the atom already holds that version.
///
/// With `quiet`, a write that finds no subscriber skips commit observers and the effect flush
/// (unwatched pull-on-read pollers and drop syncs); otherwise it behaves like
/// [`crate::SyncScope::set`].
#[cfg(feature = "sync")]
pub fn sync_publish_external_versioned<T: Send + Sync + 'static>(
    scope: &crate::SyncScope,
    atom: crate::SyncAtom<T>,
    gate: &core::sync::atomic::AtomicU64,
    version: u64,
    value: T,
    quiet: bool,
) -> bool {
    scope.publish_external_versioned_impl(atom, gate, version, value, quiet)
}

/// Updates an external signal's value, increments its version, propagates to subscribers, and
/// flushes if outside a batch.
pub fn emit_external<T: 'static>(scope: &Scope, id: NodeId, next: T) -> bool {
    scope.emit_external_impl(id, Rc::new(next))
}

/// Marks an external signal's subscribers dirty/pending during an active batch (used by batched
/// incremental Top-K materialization).
pub fn propagate_external(scope: &Scope, id: NodeId) {
    scope.propagate_external_impl(id);
}

/// Returns the current batch nesting depth (`> 0` when inside `batch()`, `< 0` in SSR mode).
pub fn batch_depth(scope: &Scope) -> i32 {
    scope.batch_depth_impl()
}

/// Returns the number of forward dependency links currently owned by a computed node.
pub fn dep_link_count(scope: &Scope, id: NodeId) -> usize {
    scope.dep_link_count_impl(id)
}

/// Returns the number of active subscriber links attached to an atom or computed node.
pub fn sub_link_count(scope: &Scope, id: NodeId) -> usize {
    scope.sub_link_count_impl(id)
}

/// Returns `true` if `id` is currently watched (`F_WATCHING`).
pub fn is_watching(scope: &Scope, id: NodeId) -> bool {
    scope.is_watching_impl(id)
}

/// Returns `true` if `id` is currently unwatched (`F_UNWATCHED`).
pub fn is_unwatched(scope: &Scope, id: NodeId) -> bool {
    scope.is_unwatched_impl(id)
}

/// Returns the current effective version counter of `id`.
pub fn node_version(scope: &Scope, id: NodeId) -> u64 {
    scope.node_version_impl(id)
}

/// Returns `true` if the atom `id` currently has an allocated [`AtomExt`] slot.
pub fn has_atom_ext(scope: &Scope, id: NodeId) -> bool {
    scope.has_atom_ext_impl(id)
}

/// Returns `true` if `id` refers to a live (non-disposed) node in `scope`.
pub fn is_node_alive(scope: &Scope, id: NodeId) -> bool {
    scope.is_node_alive_impl(id)
}

/// Forwards a diagnostic error message to any attached instrumentation `on_error` hooks.
pub fn report_error(scope: &Scope, message: &str, source: ErrorSource) {
    scope.report_error_impl(message, source);
}

/// Runs `f` with the scope's hydrating flag active so sync bridges do not echo hydrated writes.
pub fn with_hydrating<R>(scope: &Scope, f: impl FnOnce() -> R) -> R {
    scope.with_hydrating_impl(f)
}

/// Returns `true` while `scope` is inside a [`with_hydrating`] block.
pub fn is_hydrating(scope: &Scope) -> bool {
    scope.is_hydrating_impl()
}
/// Gets or lazily initializes a typed per-scope extension object (the zero-global, leak-free
/// Rust equivalent of `WeakMap<Scope, E>`).
pub fn get_or_init_scope_ext<E: 'static>(scope: &Scope, init: impl FnOnce() -> E) -> Rc<E> {
    scope.get_or_init_ext_impl(init)
}

pub(crate) const fn _keep_inner_visible(_: &ScopeInner) {}
