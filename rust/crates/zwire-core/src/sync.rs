//! Thread-safe (`Send + Sync`) scoped push-pull reactive arena with deadlock-free callback
//! execution and zero-allocation stack-frame cycle detection.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::String;
use alloc::sync::{Arc, Weak};
use alloc::vec::Vec;
use core::any::{Any, TypeId};
use core::cell::{Cell, RefCell};
use core::fmt;
use core::marker::PhantomData;
use core::mem::DropGuard;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, RwLock};
use std::thread::{self, ThreadId};

use crate::callbacks::run_callback;
use crate::flags::{
    F_ATOM_INIT, F_CHECK_MASK, F_COMP_INIT, F_DIRTY, F_DISPOSED, F_ERROR, F_EXTERNAL, F_HAS_HOOKS,
    F_HAS_VALUE, F_IS_COMPUTED, F_IS_EFFECT, F_PENDING, F_QUEUED, F_UNWATCHED, F_USER_EFFECT,
    F_WATCHING,
};
use crate::panics::{CallbackPanics, run_contained};
use crate::teardown::{Teardowns, is_sweep_due, sweep};
use crate::types::{
    CoreError, ErrorSource, GraphNodeInfo, GraphNodeKind, GraphNodeState, NodeId, OwnerId,
    ScopeMode, WatchOptions,
};

/// Thread-safe type-erased value held by a sync atom.
pub type SyncVal = Arc<dyn Any + Send + Sync>;

/// Upper bound on concurrent recomputation retries before bailing out of a write storm or
/// self-mutating computed.
const MAX_COMPUTE_RETRIES: usize = 128;
#[path = "sync_eval.rs"]
mod eval;
use eval::{ById, EvalSnapshot, Recorded};
#[path = "sync_extensions.rs"]
mod extensions;
use extensions::{BaseObserver, SyncOverlay};
pub use extensions::{
    SyncAtomChange, SyncAtomSnapshot, SyncCommitEvent, SyncComputeGuard, SyncReadVersion,
};

#[derive(Clone)]
pub(super) enum SyncValSlot {
    I64(i64),
    U64(u64),
    F64(f64),
    I32(i32),
    U32(u32),
    Usize(usize),
    Bool(bool),
    Unit,
    Boxed(SyncVal),
}

impl SyncValSlot {
    #[inline]
    pub(super) fn from_value<T: Send + Sync + 'static>(value: T) -> Self {
        let tid = TypeId::of::<T>();
        let any: &dyn Any = &value;
        if tid == TypeId::of::<i64>() {
            Self::I64(*any.downcast_ref::<i64>().expect("i64"))
        } else if tid == TypeId::of::<u64>() {
            Self::U64(*any.downcast_ref::<u64>().expect("u64"))
        } else if tid == TypeId::of::<f64>() {
            Self::F64(*any.downcast_ref::<f64>().expect("f64"))
        } else if tid == TypeId::of::<i32>() {
            Self::I32(*any.downcast_ref::<i32>().expect("i32"))
        } else if tid == TypeId::of::<u32>() {
            Self::U32(*any.downcast_ref::<u32>().expect("u32"))
        } else if tid == TypeId::of::<usize>() {
            Self::Usize(*any.downcast_ref::<usize>().expect("usize"))
        } else if tid == TypeId::of::<bool>() {
            Self::Bool(*any.downcast_ref::<bool>().expect("bool"))
        } else if tid == TypeId::of::<()>() {
            Self::Unit
        } else {
            Self::Boxed(Arc::new(value))
        }
    }

    #[inline]
    pub(super) fn from_sync_val(val: SyncVal) -> Self {
        if let Some(&v) = val.downcast_ref::<i64>() {
            return Self::I64(v);
        }
        // Each downcast is a virtual call, so ask only once for the other types.
        let tid = (*val).type_id();
        if tid == TypeId::of::<u64>() {
            Self::U64(*val.downcast_ref::<u64>().expect("u64"))
        } else if tid == TypeId::of::<f64>() {
            Self::F64(*val.downcast_ref::<f64>().expect("f64"))
        } else if tid == TypeId::of::<i32>() {
            Self::I32(*val.downcast_ref::<i32>().expect("i32"))
        } else if tid == TypeId::of::<u32>() {
            Self::U32(*val.downcast_ref::<u32>().expect("u32"))
        } else if tid == TypeId::of::<usize>() {
            Self::Usize(*val.downcast_ref::<usize>().expect("usize"))
        } else if tid == TypeId::of::<bool>() {
            Self::Bool(*val.downcast_ref::<bool>().expect("bool"))
        } else if tid == TypeId::of::<()>() {
            Self::Unit
        } else {
            Self::Boxed(val)
        }
    }

    #[inline]
    pub(super) fn is_scalar_type<T: 'static>() -> bool {
        let tid = TypeId::of::<T>();
        tid == TypeId::of::<i64>()
            || tid == TypeId::of::<u64>()
            || tid == TypeId::of::<f64>()
            || tid == TypeId::of::<i32>()
            || tid == TypeId::of::<u32>()
            || tid == TypeId::of::<usize>()
            || tid == TypeId::of::<bool>()
            || tid == TypeId::of::<()>()
    }

    #[inline]
    pub(super) const fn is_inline_scalar(&self) -> bool {
        !matches!(self, Self::Boxed(_))
    }

    #[inline]
    pub(super) fn as_any(&self) -> &dyn Any {
        match self {
            Self::I64(v) => v,
            Self::U64(v) => v,
            Self::F64(v) => v,
            Self::I32(v) => v,
            Self::U32(v) => v,
            Self::Usize(v) => v,
            Self::Bool(v) => v,
            Self::Unit => &(),
            Self::Boxed(v) => &**v,
        }
    }

    #[inline]
    pub(super) fn to_sync_val(&self) -> SyncVal {
        match self {
            Self::I64(v) => Arc::new(*v),
            Self::U64(v) => Arc::new(*v),
            Self::F64(v) => Arc::new(*v),
            Self::I32(v) => Arc::new(*v),
            Self::U32(v) => Arc::new(*v),
            Self::Usize(v) => Arc::new(*v),
            Self::Bool(v) => Arc::new(*v),
            Self::Unit => Arc::new(()),
            Self::Boxed(v) => Arc::clone(v),
        }
    }

    #[inline]
    pub(super) fn into_arc<T: Send + Sync + 'static>(self) -> Result<Arc<T>, CoreError> {
        match self {
            Self::Boxed(v) => v.downcast::<T>().map_err(|_| CoreError::TypeMismatch),
            other => other
                .to_sync_val()
                .downcast::<T>()
                .map_err(|_| CoreError::TypeMismatch),
        }
    }

    #[inline]
    pub(super) fn downcast_ref<T: 'static>(&self) -> Option<&T> {
        self.as_any().downcast_ref::<T>()
    }

    #[inline]
    pub(super) fn scalar_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => a == b,
            (Self::U64(a), Self::U64(b)) => a == b,
            (Self::F64(a), Self::F64(b)) => a == b,
            (Self::I32(a), Self::I32(b)) => a == b,
            (Self::U32(a), Self::U32(b)) => a == b,
            (Self::Usize(a), Self::Usize(b)) => a == b,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Unit, Self::Unit) => true,
            _ => false,
        }
    }
}

#[derive(Clone)]
pub(super) enum SyncEqFn {
    PureScalar,
    Static(fn(&dyn Any, &dyn Any) -> bool),
    Custom(Arc<dyn Fn(&dyn Any, &dyn Any) -> bool + Send + Sync>),
}
type SyncComputeFn =
    Arc<dyn Fn(&SyncEvalContext<'_>, Option<&dyn Any>) -> SyncValSlot + Send + Sync>;
type SyncEffectFn = Arc<dyn Fn(&dyn Any) + Send + Sync>;
type SyncWatchedCallback = Arc<dyn Fn() -> Option<SyncCleanupFn> + Send + Sync>;
type SyncUnwatchedCallback = Arc<dyn Fn() + Send + Sync>;
type SyncTypedEqFn<T> = Arc<dyn Fn(&T, &T) -> bool + Send + Sync>;
type SyncErrorCallback = Arc<dyn Fn(&str, ErrorSource) + Send + Sync>;

/// Optional thread-safe cleanup closure returned from `on_watched` or [`SyncScope::effect`].
pub type SyncCleanupFn = Box<dyn FnOnce() + Send + Sync>;

/// Configuration options for creating a [`SyncAtom<T>`] via [`SyncScope::atom_with`] or
/// [`SyncScope::atom_with_eq`].
pub struct SyncAtomOptions<T: Send + Sync + 'static> {
    equals: Option<SyncTypedEqFn<T>>,
    key: Option<String>,
    label: Option<String>,
    on_watched: Option<SyncWatchedCallback>,
    on_unwatched: Option<SyncUnwatchedCallback>,
}

impl<T: Send + Sync + 'static> fmt::Debug for SyncAtomOptions<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncAtomOptions")
            .field("key", &self.key)
            .field("label", &self.label)
            .field("has_equals", &self.equals.is_some())
            .field("has_on_watched", &self.on_watched.is_some())
            .field("has_on_unwatched", &self.on_unwatched.is_some())
            .finish()
    }
}

impl<T: Send + Sync + 'static> Default for SyncAtomOptions<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Send + Sync + 'static> SyncAtomOptions<T> {
    /// Creates default sync atom options.
    pub fn new() -> Self {
        Self {
            equals: None,
            key: None,
            label: None,
            on_watched: None,
            on_unwatched: None,
        }
    }

    /// Registers this atom under a hydration or synchronization key.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Sets an optional developer label reported by [`SyncScope::inspect_graph`].
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Sets a custom equality comparator used to suppress redundant notifications.
    pub fn equals<F>(mut self, eq: F) -> Self
    where
        F: Fn(&T, &T) -> bool + Send + Sync + 'static,
    {
        self.equals = Some(Arc::new(eq));
        self
    }

    /// Registers a lifecycle hook invoked outside the mutex when subscriber count transitions
    /// `0 -> 1`.
    pub fn on_watched<F>(mut self, hook: F) -> Self
    where
        F: Fn() -> Option<SyncCleanupFn> + Send + Sync + 'static,
    {
        self.on_watched = Some(Arc::new(hook));
        self
    }

    /// Registers a lifecycle hook invoked outside the mutex when subscriber count transitions
    /// `1 -> 0`.
    pub fn on_unwatched<F>(mut self, hook: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_unwatched = Some(Arc::new(hook));
        self
    }
}

/// Configuration options for creating a [`SyncComputed<T>`] via [`SyncScope::computed_with`].
pub struct SyncComputedOptions<T: Send + Sync + 'static> {
    equals: Option<SyncTypedEqFn<T>>,
    label: Option<String>,
    on_watched: Option<SyncWatchedCallback>,
    on_unwatched: Option<SyncUnwatchedCallback>,
}

impl<T: Send + Sync + 'static> fmt::Debug for SyncComputedOptions<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncComputedOptions")
            .field("label", &self.label)
            .field("has_equals", &self.equals.is_some())
            .field("has_on_watched", &self.on_watched.is_some())
            .field("has_on_unwatched", &self.on_unwatched.is_some())
            .finish()
    }
}

impl<T: Send + Sync + 'static> Default for SyncComputedOptions<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Send + Sync + 'static> SyncComputedOptions<T> {
    /// Creates default sync computed options.
    pub fn new() -> Self {
        Self {
            equals: None,
            label: None,
            on_watched: None,
            on_unwatched: None,
        }
    }

    /// Sets a custom equality comparator for early-cutoff propagation.
    pub fn equals<F>(mut self, eq: F) -> Self
    where
        F: Fn(&T, &T) -> bool + Send + Sync + 'static,
    {
        self.equals = Some(Arc::new(eq));
        self
    }

    /// Sets an optional developer label reported by [`SyncScope::inspect_graph`].
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Registers a lifecycle hook invoked outside the mutex when subscriber count transitions
    /// `0 -> 1`.
    pub fn on_watched<F>(mut self, hook: F) -> Self
    where
        F: Fn() -> Option<SyncCleanupFn> + Send + Sync + 'static,
    {
        self.on_watched = Some(Arc::new(hook));
        self
    }

    /// Registers a lifecycle hook invoked outside the mutex when subscriber count transitions
    /// `1 -> 0`.
    pub fn on_unwatched<F>(mut self, hook: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_unwatched = Some(Arc::new(hook));
        self
    }
}

/// Thread-safe RAII guard returned when registering lifecycle or error hooks on a [`SyncScope`].
#[must_use = "dropping a SyncHookGuard immediately unregisters the hook; bind it or call `.detach()`"]
pub struct SyncHookGuard {
    cancel: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl fmt::Debug for SyncHookGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncHookGuard")
            .field("active", &self.cancel.is_some())
            .finish()
    }
}

impl SyncHookGuard {
    fn from_cancel(cancel: Box<dyn FnOnce() + Send + Sync>) -> Self {
        Self {
            cancel: Some(cancel),
        }
    }

    /// Immediately unregisters this hook (idempotent).
    pub fn unregister(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel();
        }
    }

    /// Consumes this guard without unregistering, leaving the hook active until the scope drops.
    pub fn detach(mut self) {
        self.cancel = None;
    }
}

impl Drop for SyncHookGuard {
    fn drop(&mut self) {
        self.unregister();
    }
}

/// Lightweight scope-bound `Copy + Send + Sync` handle to a writable atom in a [`SyncScope`].
pub struct SyncAtom<T: Send + Sync + 'static> {
    pub(crate) id: NodeId,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Send + Sync + 'static> SyncAtom<T> {
    #[inline]
    const fn from_id(id: NodeId) -> Self {
        Self {
            id,
            _marker: PhantomData,
        }
    }

    /// Returns the underlying generational [`NodeId`].
    #[inline]
    pub const fn id(self) -> NodeId {
        self.id
    }

    /// Upcasts this atom into a read-only [`SyncSignal<T>`].
    #[inline]
    pub const fn as_signal(self) -> SyncSignal<T> {
        SyncSignal::from_id(self.id)
    }
}

impl<T: Send + Sync + 'static> Copy for SyncAtom<T> {}
impl<T: Send + Sync + 'static> Clone for SyncAtom<T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}
impl<T: Send + Sync + 'static> PartialEq for SyncAtom<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T: Send + Sync + 'static> Eq for SyncAtom<T> {}
impl<T: Send + Sync + 'static> core::hash::Hash for SyncAtom<T> {
    #[inline]
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl<T: Send + Sync + 'static> fmt::Debug for SyncAtom<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncAtom").field("id", &self.id).finish()
    }
}

/// Lightweight scope-bound `Copy + Send + Sync` handle to a derived computation in a [`SyncScope`].
pub struct SyncComputed<T: Send + Sync + 'static> {
    pub(crate) id: NodeId,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Send + Sync + 'static> SyncComputed<T> {
    #[inline]
    const fn from_id(id: NodeId) -> Self {
        Self {
            id,
            _marker: PhantomData,
        }
    }

    /// Returns the underlying generational [`NodeId`].
    #[inline]
    pub const fn id(self) -> NodeId {
        self.id
    }

    /// Upcasts this computed handle into a read-only [`SyncSignal<T>`].
    #[inline]
    pub const fn as_signal(self) -> SyncSignal<T> {
        SyncSignal::from_id(self.id)
    }
}

impl<T: Send + Sync + 'static> Copy for SyncComputed<T> {}
impl<T: Send + Sync + 'static> Clone for SyncComputed<T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}
impl<T: Send + Sync + 'static> PartialEq for SyncComputed<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T: Send + Sync + 'static> Eq for SyncComputed<T> {}
impl<T: Send + Sync + 'static> core::hash::Hash for SyncComputed<T> {
    #[inline]
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl<T: Send + Sync + 'static> fmt::Debug for SyncComputed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncComputed")
            .field("id", &self.id)
            .finish()
    }
}

/// Unified read-only `Copy + Send + Sync` handle for [`SyncScope`].
pub struct SyncSignal<T: Send + Sync + 'static> {
    pub(crate) id: NodeId,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Send + Sync + 'static> SyncSignal<T> {
    #[inline]
    pub(crate) const fn from_id(id: NodeId) -> Self {
        Self {
            id,
            _marker: PhantomData,
        }
    }

    /// Returns the underlying generational [`NodeId`].
    #[inline]
    pub const fn id(self) -> NodeId {
        self.id
    }
}

impl<T: Send + Sync + 'static> Copy for SyncSignal<T> {}
impl<T: Send + Sync + 'static> Clone for SyncSignal<T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}
impl<T: Send + Sync + 'static> PartialEq for SyncSignal<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T: Send + Sync + 'static> Eq for SyncSignal<T> {}
impl<T: Send + Sync + 'static> core::hash::Hash for SyncSignal<T> {
    #[inline]
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl<T: Send + Sync + 'static> fmt::Debug for SyncSignal<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncSignal").field("id", &self.id).finish()
    }
}

impl<T: Send + Sync + 'static> From<SyncAtom<T>> for SyncSignal<T> {
    #[inline]
    fn from(a: SyncAtom<T>) -> Self {
        a.as_signal()
    }
}

impl<T: Send + Sync + 'static> From<SyncComputed<T>> for SyncSignal<T> {
    #[inline]
    fn from(c: SyncComputed<T>) -> Self {
        c.as_signal()
    }
}

/// Thread-safe RAII subscription handle for [`SyncScope`].
#[must_use = "dropping a SyncSubscription immediately unsubscribes; bind it or call `.detach()`"]
pub struct SyncSubscription {
    cancel: Option<Box<dyn FnOnce() + Send + Sync>>,
    /// Backing node, if cancelling does nothing once that node is gone.
    node: Option<NodeId>,
}

impl fmt::Debug for SyncSubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncSubscription")
            .field("active", &self.cancel.is_some())
            .field("node", &self.node)
            .finish()
    }
}

impl SyncSubscription {
    pub(crate) const fn is_active(&self) -> bool {
        self.cancel.is_some()
    }

    fn new(cancel: Box<dyn FnOnce() + Send + Sync>) -> Self {
        Self {
            cancel: Some(cancel),
            node: None,
        }
    }

    fn for_node(node: NodeId, cancel: Box<dyn FnOnce() + Send + Sync>) -> Self {
        Self {
            cancel: Some(cancel),
            node: Some(node),
        }
    }

    fn noop() -> Self {
        Self {
            cancel: None,
            node: None,
        }
    }

    /// Cancels this subscription immediately (idempotent).
    pub fn unsubscribe(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel();
        }
    }

    /// Detaches this guard so the listener stays registered until the scope drops.
    pub fn detach(mut self) {
        self.cancel = None;
    }
}

impl Drop for SyncSubscription {
    fn drop(&mut self) {
        self.unsubscribe();
    }
}

struct SyncLink {
    dep: NodeId,
    sub: NodeId,
    ver: u64,
    next_dep: Option<u32>,
    prev_sub: Option<u32>,
    next_sub: Option<u32>,
}

struct SyncAtomData {
    overlay: Option<Arc<SyncOverlay>>,
    val: SyncValSlot,
    eq: SyncEqFn,
    base_ver: u64,
}

struct SyncComputedData {
    val: Option<SyncValSlot>,
    /// Projection state that is ahead of `val` because `f` declined to publish it.
    draft: Option<SyncVal>,
    eq: SyncEqFn,
    compute_fn: SyncComputeFn,
    deps: Option<u32>,
    /// Value of `SyncScopeInner::write_epoch` for which `val` was last found current.
    epoch: u64,
}

struct SyncEffectData {
    listener: Option<SyncEffectFn>,
    dep_link: Option<u32>,
    next_queued: Option<u32>,
}

enum SyncNodeKind {
    Atom(SyncAtomData),
    Computed(SyncComputedData),
    Effect(SyncEffectData),
}

struct SyncNode {
    flags: u16,
    version: u64,
    mark: u64,
    subs_head: Option<u32>,
    subs_tail: Option<u32>,
    kind: SyncNodeKind,
}

impl SyncNode {
    #[inline]
    const fn is_unwatched_computed(&self) -> bool {
        (self.flags & (F_IS_COMPUTED | F_UNWATCHED)) == (F_IS_COMPUTED | F_UNWATCHED)
    }
}

struct SyncNodeSlot {
    generation: u32,
    node: Option<SyncNode>,
}

struct SyncHookEntry {
    watched: Vec<(u64, SyncWatchedCallback)>,
    unwatched: Vec<(u64, SyncUnwatchedCallback)>,
    cleanups: Vec<SyncCleanupFn>,
}

struct ThreadBatch {
    depth: u32,
    effects: Vec<NodeId>,
    seen: HashSet<NodeId, ById>,
    after_batch: BTreeMap<u64, Arc<dyn Fn() + Send + Sync>>,
}

enum Teardown {
    Call(SyncCleanupFn),
    Child(WeakSyncScope),
}

impl Teardown {
    fn run(self) {
        match self {
            Self::Call(cleanup) => cleanup(),
            Self::Child(child) => {
                if let Some(child) = child.upgrade() {
                    child.dispose_scope();
                }
            }
        }
    }
}

struct SyncOwnerNode {
    /// Parent owner and the key of this owner in its `children`.
    parent: Option<(OwnerId, u32)>,
    children: Teardowns<OwnerId>,
    nodes: Vec<NodeId>,
    subs: Vec<SyncSubscription>,
    cleanups: Vec<SyncCleanupFn>,
    disposed: bool,
}

struct SyncOwnerSlot {
    generation: u32,
    owner: Option<SyncOwnerNode>,
}

struct SyncScopeInner {
    scope_id: usize,
    mode: ScopeMode,
    disposed: bool,
    flushing: bool,
    cycle: u64,
    /// Counts the changes made to atoms and the disposals in this scope, so that an unwatched
    /// computed can be found current with one comparison. No atom's `version` moves without it. A
    /// computed that reaches an external atom never relies on it: those change without telling the
    /// scope.
    write_epoch: u64,
    next_token: u64,
    nodes: Vec<SyncNodeSlot>,
    free_nodes: Vec<u32>,
    links: Vec<Option<SyncLink>>,
    free_links: Vec<u32>,
    owners: Vec<SyncOwnerSlot>,
    free_owners: Vec<u32>,
    stk: Vec<u32>,
    qh: Option<NodeId>,
    qt: Option<NodeId>,
    thread_batches: HashMap<ThreadId, ThreadBatch, ById>,
    hooks: BTreeMap<NodeId, SyncHookEntry>,
    error_hooks: Vec<(u64, SyncErrorCallback)>,
    extensions: BTreeMap<TypeId, SyncVal>,
    observers: BTreeMap<u64, BaseObserver>,
    compute_observers: BTreeMap<u64, extensions::ComputeObserver>,
    flush_observers: BTreeMap<u64, extensions::FlushObserver>,
    keys: BTreeMap<String, NodeId>,
    /// Inverse of `keys`.
    key_of: BTreeMap<NodeId, String>,
    labels: BTreeMap<NodeId, String>,
    pollers: BTreeMap<NodeId, Arc<dyn Fn() + Send + Sync>>,
    teardowns: Teardowns<Teardown>,
    /// Parent scope and the key of this scope in its `teardowns`.
    parent: Option<(WeakSyncScope, u32)>,
    scheduler: Option<Arc<dyn Fn(Box<dyn FnOnce() + Send>) + Send + Sync>>,
    sched_pending: bool,
}

impl SyncScopeInner {
    fn new(mode: ScopeMode) -> Self {
        Self {
            scope_id: crate::types::next_scope_id(),
            mode,
            disposed: false,
            flushing: false,
            cycle: 0,
            write_epoch: 1,
            next_token: 0,
            nodes: Vec::new(),
            free_nodes: Vec::new(),
            links: Vec::new(),
            free_links: Vec::new(),
            owners: Vec::new(),
            free_owners: Vec::new(),
            stk: Vec::new(),
            qh: None,
            qt: None,
            thread_batches: HashMap::default(),
            hooks: BTreeMap::new(),
            error_hooks: Vec::new(),
            extensions: BTreeMap::new(),
            observers: BTreeMap::new(),
            compute_observers: BTreeMap::new(),
            flush_observers: BTreeMap::new(),
            keys: BTreeMap::new(),
            key_of: BTreeMap::new(),
            labels: BTreeMap::new(),
            pollers: BTreeMap::new(),
            teardowns: Teardowns::default(),
            parent: None,
            scheduler: None,
            sched_pending: false,
        }
    }

    #[inline]
    fn owner(&self, id: OwnerId) -> Option<&SyncOwnerNode> {
        let slot = self.owners.get(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.owner.as_ref()
        } else {
            None
        }
    }

    #[inline]
    fn owner_mut(&mut self, id: OwnerId) -> Option<&mut SyncOwnerNode> {
        let slot = self.owners.get_mut(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.owner.as_mut()
        } else {
            None
        }
    }

    fn alloc_owner_node(&mut self, owner: SyncOwnerNode) -> OwnerId {
        if let Some(index) = self.free_owners.pop() {
            let slot = &mut self.owners[index as usize];
            slot.owner = Some(owner);
            OwnerId {
                scope_id: self.scope_id,
                index,
                generation: slot.generation,
            }
        } else {
            let index = self.owners.len() as u32;
            self.owners.push(SyncOwnerSlot {
                generation: 1,
                owner: Some(owner),
            });
            OwnerId {
                scope_id: self.scope_id,
                index,
                generation: 1,
            }
        }
    }

    fn unwatched_poller(&self, id: NodeId) -> Option<Arc<dyn Fn() + Send + Sync>> {
        let node = self.node(id)?;
        if node.flags & F_EXTERNAL != 0 && node.subs_head.is_none() {
            self.pollers.get(&id).cloned()
        } else {
            None
        }
    }

    /// Makes `key` the only key of `id`, taking it from the atom that holds it.
    fn assign_key(&mut self, id: NodeId, key: String) {
        self.release_key(id);
        if let Some(previous) = self.keys.insert(key.clone(), id) {
            self.key_of.remove(&previous);
        }
        self.key_of.insert(id, key);
    }

    fn release_key(&mut self, id: NodeId) {
        if let Some(key) = self.key_of.remove(&id) {
            self.keys.remove(&key);
        }
    }

    /// Whether the cached value is current, without looking at any dependency.
    ///
    /// Only for a read that stands alone. A read within an evaluation has to walk down to the
    /// atoms, so that the snapshot holds them: if another thread writes one before the next read,
    /// that read would otherwise see the new value next to this one.
    #[inline]
    const fn is_current(&self, node: &SyncNode, c: &SyncComputedData) -> bool {
        (node.flags & F_CHECK_MASK) == 0
            || ((node.flags & (F_DIRTY | F_PENDING)) == 0 && c.epoch == self.write_epoch)
    }

    /// The epoch to remember for a value that was just found current, if it can be relied on. An
    /// effect must run whenever it is asked to.
    #[inline]
    const fn proof(&self, flags: u16) -> u64 {
        if (flags & (F_EXTERNAL | F_USER_EFFECT)) == 0 {
            self.write_epoch
        } else {
            0
        }
    }

    const fn alloc_token(&mut self) -> u64 {
        self.next_token += 1;
        self.next_token
    }

    /// Registers hooks on `dep`. Hands them back if the node is gone, so that the caller drops
    /// them after releasing the lock.
    fn add_hook_entry(
        &mut self,
        dep: NodeId,
        token: u64,
        watched: Option<SyncWatchedCallback>,
        unwatched: Option<SyncUnwatchedCallback>,
    ) -> Option<(Option<SyncWatchedCallback>, Option<SyncUnwatchedCallback>)> {
        let Some(n) = self.node_mut(dep) else {
            return Some((watched, unwatched));
        };
        n.flags |= F_HAS_HOOKS;
        let entry = self.hooks.entry(dep).or_insert_with(|| SyncHookEntry {
            watched: Vec::new(),
            unwatched: Vec::new(),
            cleanups: Vec::new(),
        });
        entry.watched.extend(watched.map(|w| (token, w)));
        entry.unwatched.extend(unwatched.map(|u| (token, u)));
        None
    }

    fn claim_flush_for(&mut self, tid: Option<ThreadId>) -> bool {
        if self.mode != ScopeMode::Ssr && !self.flushing && self.qh.is_some() {
            if !self.thread_batches.is_empty() {
                let tid = tid.unwrap_or_else(|| thread::current().id());
                if self.thread_batches.contains_key(&tid) {
                    return false;
                }
            }
            self.flushing = true;
            true
        } else {
            false
        }
    }

    /// The flags of all `deps` together, if each one is clean and still at the version that was
    /// read. With `check_unwatched`, so is everything below them that nobody watches.
    fn deps_valid(
        &mut self,
        deps: impl Iterator<Item = (NodeId, u64)>,
        check_unwatched: bool,
    ) -> Option<u16> {
        let mut unwatched = Vec::new();
        let mut flags = 0;
        for (dep, ver) in deps {
            let dn = self.unchanged_dep(dep, ver)?;
            flags |= dn.flags;
            if check_unwatched && dn.is_unwatched_computed() {
                unwatched.push(dep);
            }
        }
        self.unwatched_valid(unwatched).then_some(flags)
    }

    /// Like [`Self::deps_valid`], for a list of links.
    fn links_valid(&mut self, head: Option<u32>, check_unwatched: bool) -> Option<u16> {
        let mut unwatched = Vec::new();
        let flags = self.direct_links_valid(head, check_unwatched.then_some(&mut unwatched))?;
        self.unwatched_valid(unwatched).then_some(flags)
    }

    #[inline]
    fn unchanged_dep(&self, dep: NodeId, ver: u64) -> Option<&SyncNode> {
        self.node(dep)
            .filter(|dn| dn.version == ver && (dn.flags & (F_DIRTY | F_PENDING)) == 0)
    }

    fn direct_links_valid(
        &self,
        mut cur: Option<u32>,
        mut unwatched: Option<&mut Vec<NodeId>>,
    ) -> Option<u16> {
        let mut flags = 0;
        while let Some(l_idx) = cur {
            let l = self.link(l_idx);
            let dn = self.unchanged_dep(l.dep, l.ver)?;
            flags |= dn.flags;
            if let Some(unwatched) = &mut unwatched
                && dn.is_unwatched_computed()
            {
                unwatched.push(l.dep);
            }
            cur = l.next_dep;
        }
        Some(flags)
    }

    /// Whether everything below these unwatched computeds is still what they saw.
    fn unwatched_valid(&mut self, mut unwatched: Vec<NodeId>) -> bool {
        if unwatched.is_empty() {
            return true;
        }
        self.cycle += 1;
        let stamp = self.cycle;
        while let Some(id) = unwatched.pop() {
            let Some(n) = self.node_mut(id) else {
                return false;
            };
            if n.mark == stamp {
                continue;
            }
            n.mark = stamp;
            let deps = match &n.kind {
                SyncNodeKind::Computed(c) => c.deps,
                _ => None,
            };
            if self
                .direct_links_valid(deps, Some(&mut unwatched))
                .is_none()
            {
                return false;
            }
        }
        true
    }

    #[inline]
    fn node(&self, id: NodeId) -> Option<&SyncNode> {
        let slot = self.nodes.get(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.node.as_ref()
        } else {
            None
        }
    }

    #[inline]
    fn node_mut(&mut self, id: NodeId) -> Option<&mut SyncNode> {
        let slot = self.nodes.get_mut(id.index as usize)?;
        if id.scope_id == self.scope_id && slot.generation == id.generation {
            slot.node.as_mut()
        } else {
            None
        }
    }

    fn alloc_node(&mut self, node: SyncNode) -> NodeId {
        if let Some(index) = self.free_nodes.pop() {
            let slot = &mut self.nodes[index as usize];
            slot.node = Some(node);
            NodeId {
                scope_id: self.scope_id,
                index,
                generation: slot.generation,
            }
        } else {
            let index = self.nodes.len() as u32;
            self.nodes.push(SyncNodeSlot {
                generation: 1,
                node: Some(node),
            });
            NodeId {
                scope_id: self.scope_id,
                index,
                generation: 1,
            }
        }
    }

    /// Frees a node's slot. Drop the node after releasing the lock.
    #[inline]
    #[must_use = "drop the node after releasing the lock"]
    fn retire_node(&mut self, id: NodeId) -> Option<SyncNode> {
        let slot = &mut self.nodes[id.index as usize];
        let retired = slot.node.take();
        slot.generation = slot.generation.wrapping_add(1).max(1);
        self.free_nodes.push(id.index);
        retired
    }

    /// Ends a subscription: releases its link and its node. The flush queue is linked through the
    /// nodes, so the drain retires a queued one.
    #[inline]
    #[must_use = "drop the node after releasing the lock"]
    fn retire_effect(&mut self, id: NodeId, pending: &mut Vec<(NodeId, bool)>) -> Option<SyncNode> {
        let n = self.node_mut(id)?;
        let SyncNodeKind::Effect(ef) = &n.kind else {
            return None;
        };
        let link_idx = ef.dep_link;
        if (n.flags & F_DISPOSED) != 0 {
            return None;
        }
        n.flags |= F_DISPOSED;
        let queued = (n.flags & F_QUEUED) != 0;
        if let Some(link_idx) = link_idx {
            self.unlink_sub_collect(link_idx, pending);
            self.free_link(link_idx);
        }
        if queued { None } else { self.retire_node(id) }
    }

    fn alloc_link(&mut self, link: SyncLink) -> u32 {
        if let Some(idx) = self.free_links.pop() {
            self.links[idx as usize] = Some(link);
            idx
        } else {
            let idx = self.links.len() as u32;
            self.links.push(Some(link));
            idx
        }
    }

    fn free_link(&mut self, idx: u32) {
        if self.links[idx as usize].take().is_some() {
            self.free_links.push(idx);
        }
    }

    #[inline]
    fn link(&self, idx: u32) -> &SyncLink {
        self.links[idx as usize].as_ref().expect("live sync link")
    }

    #[inline]
    fn link_mut(&mut self, idx: u32) -> &mut SyncLink {
        self.links[idx as usize].as_mut().expect("live sync link")
    }

    fn link_sub_collect(&mut self, link_idx: u32, pending: &mut Vec<(NodeId, bool)>) {
        let dep = self.link(link_idx).dep;
        let Some(dn) = self.node(dep) else {
            return;
        };
        let had_subs = dn.subs_head.is_some();
        let df = dn.flags;

        let prev_tail = dn.subs_tail;
        {
            let l = self.link_mut(link_idx);
            l.prev_sub = prev_tail;
            l.next_sub = None;
        }
        if let Some(dn) = self.node_mut(dep) {
            dn.subs_tail = Some(link_idx);
            if prev_tail.is_none() {
                dn.subs_head = Some(link_idx);
            }
        }
        if let Some(pt) = prev_tail {
            self.link_mut(pt).next_sub = Some(link_idx);
        }

        if !had_subs && (df & F_WATCHING) == 0 {
            if let Some(dn_mut) = self.node_mut(dep) {
                dn_mut.flags = (df & !F_UNWATCHED) | F_WATCHING;
            }
            if (df & F_HAS_HOOKS) != 0 {
                pending.push((dep, true));
            }
            if (df & F_UNWATCHED) != 0 {
                let mut cur = match &self.node(dep).expect("alive").kind {
                    SyncNodeKind::Computed(c) => c.deps,
                    _ => None,
                };
                while let Some(l_idx) = cur {
                    let (ldep, lver, nx) = {
                        let l = self.link(l_idx);
                        (l.dep, l.ver, l.next_dep)
                    };
                    self.link_sub_collect(l_idx, pending);
                    if let Some(ldn) = self.node(ldep) {
                        let diff = ldn.version != lver;
                        let lf = ldn.flags;
                        if let Some(cn) = self.node_mut(dep) {
                            if diff {
                                cn.flags |= F_DIRTY;
                            } else if (lf & (F_DIRTY | F_PENDING)) != 0 {
                                cn.flags |= F_PENDING;
                            }
                        }
                    } else if let Some(cn) = self.node_mut(dep) {
                        cn.flags |= F_DIRTY;
                    }
                    cur = nx;
                }
            }
        }
    }

    fn unlink_sub_collect(&mut self, link_idx: u32, pending: &mut Vec<(NodeId, bool)>) {
        let (dep, prev, next) = {
            let l = self.link_mut(link_idx);
            let p = l.prev_sub.take();
            let n = l.next_sub.take();
            (l.dep, p, n)
        };

        if let Some(nx) = next {
            self.link_mut(nx).prev_sub = prev;
        } else if let Some(dn) = self.node_mut(dep) {
            dn.subs_tail = prev;
        }

        if let Some(pr) = prev {
            self.link_mut(pr).next_sub = next;
            return;
        }

        let became_empty = if let Some(dn) = self.node_mut(dep) {
            dn.subs_head = next;
            next.is_none()
        } else {
            false
        };

        if became_empty {
            let df = self.node(dep).map_or(0, |n| n.flags);
            if (df & F_IS_COMPUTED) != 0 {
                if let Some(dn) = self.node_mut(dep) {
                    dn.flags = (df & !(F_WATCHING | F_PENDING)) | F_UNWATCHED;
                }
                if (df & F_HAS_HOOKS) != 0 {
                    pending.push((dep, false));
                }
                let mut cur = match &self.node(dep).expect("alive").kind {
                    SyncNodeKind::Computed(c) => c.deps,
                    _ => None,
                };
                while let Some(l_idx) = cur {
                    let nx = self.link(l_idx).next_dep;
                    self.unlink_sub_collect(l_idx, pending);
                    cur = nx;
                }
            } else {
                if let Some(dn) = self.node_mut(dep) {
                    dn.flags = df & !F_WATCHING;
                }
                if (df & F_HAS_HOOKS) != 0 {
                    pending.push((dep, false));
                }
            }
        }
    }

    fn replace_computed_deps(
        &mut self,
        comp_id: NodeId,
        recorded: &Recorded,
        pending: &mut Vec<(NodeId, bool)>,
    ) {
        let Some(flags) = self.node(comp_id).map(|n| n.flags) else {
            return;
        };
        let watched = (flags & F_UNWATCHED) == 0;

        // Fast path: reuse existing link chain in-place when dep identity list matches.
        {
            let mut cur = match self.node(comp_id).map(|n| &n.kind) {
                Some(SyncNodeKind::Computed(c)) => c.deps,
                _ => return,
            };
            let mut same_shape = true;
            for (dep, _) in recorded.iter() {
                if let Some(l_idx) = cur {
                    let l = self.link(l_idx);
                    if l.dep != dep {
                        same_shape = false;
                        break;
                    }
                    cur = l.next_dep;
                } else {
                    same_shape = false;
                    break;
                }
            }
            if same_shape && cur.is_none() {
                let mut cur = match self.node(comp_id).map(|n| &n.kind) {
                    Some(SyncNodeKind::Computed(c)) => c.deps,
                    _ => return,
                };
                for (_, ver) in recorded.iter() {
                    let l_idx = cur.expect("verified same length");
                    let l = self.link_mut(l_idx);
                    l.ver = ver;
                    cur = l.next_dep;
                }
                return;
            }
        }

        let mut old = match self.node_mut(comp_id) {
            Some(n) => match &mut n.kind {
                SyncNodeKind::Computed(c) => c.deps.take(),
                _ => return,
            },
            None => return,
        };

        // Attach new links before unlinking old ones so kept dependencies never transiently hit
        // zero subscribers and flicker `on_unwatched` / `on_watched`.
        let mut head: Option<u32> = None;
        let mut tail: Option<u32> = None;
        for (dep, ver) in recorded.iter() {
            let idx = self.alloc_link(SyncLink {
                dep,
                sub: comp_id,
                ver,
                next_dep: None,
                prev_sub: None,
                next_sub: None,
            });
            if let Some(t) = tail {
                self.link_mut(t).next_dep = Some(idx);
            } else {
                head = Some(idx);
            }
            tail = Some(idx);
            if watched {
                self.link_sub_collect(idx, pending);
            }
        }

        if let Some(n) = self.node_mut(comp_id)
            && let SyncNodeKind::Computed(c) = &mut n.kind
        {
            c.deps = head;
        }

        while let Some(l_idx) = old {
            let nx = self.link(l_idx).next_dep;
            if watched {
                self.unlink_sub_collect(l_idx, pending);
            }
            self.free_link(l_idx);
            old = nx;
        }
    }

    fn enqueue_global_effect(&mut self, eff_id: NodeId) {
        let Some(sub_node) = self.node(eff_id) else {
            return;
        };
        let f = sub_node.flags;
        if (f & (F_QUEUED | F_DISPOSED)) != 0 {
            return;
        }
        if let Some(sn) = self.node_mut(eff_id) {
            sn.flags = f | F_QUEUED;
        }
        if let Some(qt) = self.qt {
            if let Some(qn) = self.node_mut(qt)
                && let SyncNodeKind::Effect(ef) = &mut qn.kind
            {
                ef.next_queued = Some(eff_id.index);
            }
        } else {
            self.qh = Some(eff_id);
        }
        self.qt = Some(eff_id);
    }

    fn propagate(&mut self, source: NodeId, first_edge: u32, tid: Option<ThreadId>) {
        let base = self.stk.len();
        let mut e_idx = first_edge;
        let (batch_tid, mut force_stamp) = if self.thread_batches.is_empty() {
            (None, 0u64)
        } else {
            let tid = tid.unwrap_or_else(|| thread::current().id());
            let in_thread_batch = self.thread_batches.contains_key(&tid);
            // When another thread currently holds an active batch, a dirty computed's downstream
            // effects may only exist in that other thread's deferred batch buffer. Use a linear
            // visited stamp so this thread reaches every affected effect at most once.
            let stamp = if self.thread_batches.len() > usize::from(in_thread_batch) {
                self.cycle += 1;
                self.cycle
            } else {
                0u64
            };
            (in_thread_batch.then_some(tid), stamp)
        };

        loop {
            let (e_dep, sub, e_next_sub) = {
                let l = self.link(e_idx);
                (l.dep, l.sub, l.next_sub)
            };

            if let Some(sub_node) = self.node(sub) {
                let f = sub_node.flags;
                let sub_mark = sub_node.mark;
                if (f & F_IS_EFFECT) != 0 {
                    if (f & F_DISPOSED) == 0 {
                        if let Some(btid) = batch_tid {
                            if let Some(tb) = self.thread_batches.get_mut(&btid)
                                && tb.seen.insert(sub)
                            {
                                tb.effects.push(sub);
                            }
                        } else {
                            self.enqueue_global_effect(sub);
                        }
                    }
                } else {
                    if (f & F_ERROR) != 0 && force_stamp == 0 {
                        self.cycle += 1;
                        force_stamp = self.cycle;
                    }
                    let flag = if e_dep == source { F_DIRTY } else { F_PENDING };
                    let forced = force_stamp != 0 && sub_mark != force_stamp;
                    let clean = (f & (F_DIRTY | F_PENDING)) == 0 || forced;
                    let update_flags = clean || flag < (f & F_PENDING);
                    if (update_flags || force_stamp != 0)
                        && let Some(sn) = self.node_mut(sub)
                    {
                        if force_stamp != 0 {
                            sn.mark = force_stamp;
                        }
                        if update_flags {
                            let next_flag = if (f & F_DIRTY) != 0 { F_DIRTY } else { flag };
                            sn.flags = (f & !(F_PENDING | F_ERROR)) | next_flag;
                        }
                    }
                    if clean {
                        let child = self.node(sub).and_then(|n| n.subs_head);
                        if let Some(ch) = child {
                            if let Some(nx) = e_next_sub {
                                self.stk.push(nx);
                            }
                            e_idx = ch;
                            continue;
                        }
                    }
                }
            }

            if let Some(nx) = e_next_sub {
                e_idx = nx;
            } else if self.stk.len() > base {
                e_idx = self.stk.pop().expect("len > base");
            } else {
                return;
            }
        }
    }
}

/// Withdraws a disposed or dropped scope from its parent. Call without holding any lock.
#[inline]
fn detach_from_parent(parent: Option<(WeakSyncScope, u32)>) {
    if let Some((parent, key)) = parent
        && let Some(parent) = parent.upgrade()
    {
        let removed = parent.lock().teardowns.remove(key);
        drop(removed);
    }
}

impl Drop for SyncScopeInner {
    fn drop(&mut self) {
        detach_from_parent(self.parent.take());
        let mut panics = CallbackPanics::default();
        let mut owners = core::mem::take(&mut self.owners);
        while let Some(slot) = owners.pop() {
            if let Some(mut owner) = slot.owner {
                while let Some(mut sub) = owner.subs.pop() {
                    panics.run(|| sub.unsubscribe());
                }
                while let Some(cleanup) = owner.cleanups.pop() {
                    panics.run(cleanup);
                }
            }
        }
        let hooks = core::mem::take(&mut self.hooks);
        for (_, entry) in hooks {
            for cleanup in entry.cleanups {
                panics.run(cleanup);
            }
        }
        panics.finish();
    }
}

struct EvalFrame<'a> {
    node: NodeId,
    parent: Option<&'a Self>,
    snapshot: &'a EvalSnapshot,
}

impl EvalFrame<'_> {
    fn contains(&self, id: NodeId) -> bool {
        let mut cur = Some(self);
        while let Some(f) = cur {
            if f.node == id {
                return true;
            }
            cur = f.parent;
        }
        false
    }
}

/// Stack-scoped evaluation context for [`SyncScope::computed`] closures.
///
/// Tracks dependencies per evaluation call stack so concurrent threads can evaluate different
/// computeds simultaneously without cross-thread tracking interference or false cycles.
pub struct SyncEvalContext<'a> {
    scope: &'a SyncScope,
    frame: Option<&'a EvalFrame<'a>>,
    overlay: Option<&'a dyn Fn(NodeId) -> Result<SyncVal, CoreError>>,
    recorded: Option<&'a RefCell<Recorded>>,
    /// Verdict of a projection, which overrides the equality check.
    publish: Cell<Option<bool>>,
}

impl fmt::Debug for SyncEvalContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncEvalContext")
            .field("tracking", &self.recorded.is_some())
            .finish_non_exhaustive()
    }
}

impl SyncEvalContext<'_> {
    /// Reads and clones the current value of `sig`, recording it as a dependency.
    #[inline]
    pub fn get<T: Clone + Send + Sync + 'static>(&self, sig: impl Into<SyncSignal<T>>) -> T {
        self.try_get(sig)
            .expect("zwire: sync signal read failed inside computed")
    }

    fn read_slot(&self, id: NodeId) -> Result<SyncValSlot, CoreError> {
        if let Some(overlay) = self.overlay {
            return Ok(SyncValSlot::from_sync_val(overlay(id)?));
        }
        let (val, ver) = self.scope.read_raw_with_frame(id, self.frame)?;
        if let Some(rec) = self.recorded {
            rec.borrow_mut().record(id, ver);
        }
        Ok(val)
    }

    /// Fallible version of [`Self::get`], returning [`CoreError::Cycle`] on circular dependencies.
    #[inline]
    pub fn try_get<T: Clone + Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
    ) -> Result<T, CoreError> {
        let slot = self.read_slot(sig.into().id)?;
        slot.downcast_ref::<T>()
            .cloned()
            .ok_or(CoreError::TypeMismatch)
    }

    /// Zero-copy shared `Arc<T>` read, recording `sig` as a dependency.
    #[inline]
    pub fn get_arc<T: Send + Sync + 'static>(&self, sig: impl Into<SyncSignal<T>>) -> Arc<T> {
        self.try_get_arc(sig)
            .expect("zwire: sync signal read failed inside computed")
    }

    /// Fallible zero-copy `Arc<T>` read.
    pub fn try_get_arc<T: Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
    ) -> Result<Arc<T>, CoreError> {
        let slot = self.read_slot(sig.into().id)?;
        slot.into_arc::<T>()
    }

    /// Zero-copy borrow read without requiring `T: Clone`.
    #[inline]
    pub fn with<T: Send + Sync + 'static, R>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        f: impl FnOnce(&T) -> R,
    ) -> R {
        self.try_with(sig, f)
            .expect("zwire: sync signal read failed inside computed")
    }

    /// Fallible zero-copy borrow read.
    #[inline]
    pub fn try_with<T: Send + Sync + 'static, R>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        f: impl FnOnce(&T) -> R,
    ) -> Result<R, CoreError> {
        let slot = self.read_slot(sig.into().id)?;
        let typed = slot.downcast_ref::<T>().ok_or(CoreError::TypeMismatch)?;
        Ok(f(typed))
    }

    /// Reads and clones the current value of `sig` without recording it as a dependency.
    #[inline]
    pub fn peek<T: Clone + Send + Sync + 'static>(&self, sig: impl Into<SyncSignal<T>>) -> T {
        self.try_peek(sig)
            .expect("zwire: sync signal peek failed inside computed")
    }

    /// Fallible untracked read returning [`CoreError`] on cycles or disposed handles.
    #[inline]
    pub fn try_peek<T: Clone + Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
    ) -> Result<T, CoreError> {
        self.untracked(|ucx| ucx.try_get(sig))
    }

    /// Runs `f` without recording any dependencies for the enclosing computed.
    #[inline]
    pub fn untracked<R>(&self, f: impl FnOnce(&SyncEvalContext<'_>) -> R) -> R {
        let ucx = SyncEvalContext {
            scope: self.scope,
            frame: self.frame,
            overlay: self.overlay,
            recorded: None,
            publish: Cell::new(None),
        };
        f(&ucx)
    }

    /// Returns a reference to the owning [`SyncScope`].
    #[inline]
    pub const fn scope(&self) -> &SyncScope {
        self.scope
    }
}

struct SyncScopeShared {
    inner: RwLock<SyncScopeInner>,
    active_batches: AtomicUsize,
    commit_observer_count: AtomicUsize,
}

/// RAII batch guard returned by [`SyncScope::batch_guard`] that flushes the current thread's
/// queued effects on `Drop`.
#[derive(Debug)]
#[must_use = "dropping a SyncBatchGuard immediately flushes the batch"]
pub struct SyncBatchGuard<'a> {
    scope: &'a SyncScope,
    tid: ThreadId,
    _not_send: PhantomData<*const ()>,
}

impl Drop for SyncBatchGuard<'_> {
    fn drop(&mut self) {
        let scope = self.scope;
        let tid = self.tid;
        let (after_batch, claimed_direct) = {
            let mut inner = scope.lock();
            let finished = if let Some(tb) = inner.thread_batches.get_mut(&tid) {
                tb.depth -= 1;
                tb.depth == 0
            } else {
                false
            };
            if finished {
                if let Some(tb) = inner.thread_batches.remove(&tid) {
                    scope.shared.active_batches.fetch_sub(1, Ordering::Release);
                    for eff_id in tb.effects {
                        inner.enqueue_global_effect(eff_id);
                    }
                    if tb.after_batch.is_empty() {
                        let claimed = inner.claim_flush_for(Some(tid));
                        (BTreeMap::new(), Some(claimed))
                    } else {
                        (tb.after_batch, None)
                    }
                } else {
                    (BTreeMap::new(), Some(false))
                }
            } else {
                (BTreeMap::new(), Some(false))
            }
        };
        let mut panics = CallbackPanics::default();
        let claimed = if let Some(c) = claimed_direct {
            c
        } else {
            for callback in after_batch.into_values() {
                panics.run(|| callback());
            }
            scope.lock().claim_flush_for(Some(tid))
        };
        if claimed {
            panics.run(|| scope.flush_scope_claimed());
        }
        panics.finish();
    }
}

/// Thread-safe (`Clone + Send + Sync`) zero-global reactive scope.
///
/// Every user callback (compute functions, equality checks, updaters, hooks, and subscribers)
/// executes strictly outside the internal lock so multi-threaded reads, re-entrant writes, and
/// subscriber updates can never deadlock.
#[derive(Clone)]
pub struct SyncScope {
    shared: Arc<SyncScopeShared>,
}

/// Non-owning weak reference to a [`SyncScope`].
///
/// Store `WeakSyncScope` inside closures captured by the scope itself (`on_watched`, effects,
/// subscriptions) so the scope can drop without leaking `Arc` reference cycles.
#[derive(Clone)]
pub struct WeakSyncScope {
    shared: Weak<SyncScopeShared>,
}

impl fmt::Debug for WeakSyncScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WeakSyncScope")
            .field("alive", &(self.shared.strong_count() > 0))
            .finish()
    }
}

impl WeakSyncScope {
    /// Attempts to upgrade this weak handle into a strong [`SyncScope`], returning `None` if the
    /// scope has already been dropped.
    #[inline]
    pub fn upgrade(&self) -> Option<SyncScope> {
        self.shared.upgrade().map(|shared| SyncScope { shared })
    }
}

impl fmt::Debug for SyncScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("SyncScope");
        if let Ok(inner) = self.shared.inner.try_read() {
            s.field("nodes", &inner.nodes.len())
                .field("active_batches", &inner.thread_batches.len())
                .finish_non_exhaustive()
        } else {
            s.field("state", &"<locked>").finish()
        }
    }
}

impl Default for SyncScope {
    fn default() -> Self {
        Self::new()
    }
}

fn typed_sync_partial_eq<T: PartialEq + 'static>(a: &dyn Any, b: &dyn Any) -> bool {
    match (a.downcast_ref::<T>(), b.downcast_ref::<T>()) {
        (Some(x), Some(y)) => x == y,
        _ => false,
    }
}

fn default_sync_eq<T: PartialEq + Send + Sync + 'static>() -> SyncEqFn {
    if SyncValSlot::is_scalar_type::<T>() {
        SyncEqFn::PureScalar
    } else {
        SyncEqFn::Static(typed_sync_partial_eq::<T>)
    }
}

const fn ptr_only_sync_eq() -> SyncEqFn {
    SyncEqFn::Static(|_a: &dyn Any, _b: &dyn Any| false)
}

fn wrap_sync_typed_eq<T: Send + Sync + 'static>(eq: SyncTypedEqFn<T>) -> SyncEqFn {
    SyncEqFn::Custom(Arc::new(move |a: &dyn Any, b: &dyn Any| {
        match (a.downcast_ref::<T>(), b.downcast_ref::<T>()) {
            (Some(x), Some(y)) => eq(x, y),
            _ => false,
        }
    }))
}

#[inline]
fn sync_values_equal(eq: &SyncEqFn, a: &SyncVal, b: &SyncVal) -> bool {
    match eq {
        SyncEqFn::PureScalar => {
            if Arc::ptr_eq(a, b) {
                return true;
            }
            SyncValSlot::from_sync_val(Arc::clone(a))
                .scalar_eq(&SyncValSlot::from_sync_val(Arc::clone(b)))
        }
        SyncEqFn::Static(f) => Arc::ptr_eq(a, b) || f(&**a, &**b),
        SyncEqFn::Custom(f) => f(&**a, &**b),
    }
}

#[inline]
fn sync_slots_equal(eq: &SyncEqFn, a: &SyncValSlot, b: &SyncValSlot) -> bool {
    match eq {
        SyncEqFn::PureScalar => a.scalar_eq(b),
        SyncEqFn::Static(f) => {
            if let (SyncValSlot::Boxed(ra), SyncValSlot::Boxed(rb)) = (a, b)
                && Arc::ptr_eq(ra, rb)
            {
                return true;
            }
            f(a.as_any(), b.as_any())
        }
        SyncEqFn::Custom(f) => f(a.as_any(), b.as_any()),
    }
}

impl SyncScope {
    /// Creates a new thread-safe client-mode scope.
    pub fn new() -> Self {
        Self::with_mode(ScopeMode::Client)
    }

    /// Creates a new thread-safe SSR-mode scope.
    pub fn ssr() -> Self {
        Self::with_mode(ScopeMode::Ssr)
    }

    /// Creates a new thread-safe scope with the given [`ScopeMode`].
    pub fn with_mode(mode: ScopeMode) -> Self {
        Self {
            shared: Arc::new(SyncScopeShared {
                inner: RwLock::new(SyncScopeInner::new(mode)),
                active_batches: AtomicUsize::new(0),
                commit_observer_count: AtomicUsize::new(0),
            }),
        }
    }

    /// Creates a thread-safe scope with a custom flush scheduler.
    ///
    /// When the outermost batch completes with pending effects, `scheduler` is invoked with a
    /// flush thunk instead of draining synchronously. Call [`Self::flush`] to drain synchronously.
    pub fn with_scheduler(
        mode: ScopeMode,
        scheduler: impl Fn(Box<dyn FnOnce() + Send>) + Send + Sync + 'static,
    ) -> Self {
        let sc = Self::with_mode(mode);
        sc.lock().scheduler = Some(Arc::new(scheduler));
        sc
    }

    /// Creates an isolated child [`SyncScope`] that inherits this scope's mode and scheduler.
    ///
    /// Disposing the parent cascades to the child via a [`WeakSyncScope`] (never a strong `Arc`
    /// clone). Disposing or dropping the child early leaves nothing behind in the parent.
    pub fn child_scope(&self) -> Self {
        let (mode, scheduler, parent_disposed) = {
            let inner = self.read_lock();
            (inner.mode, inner.scheduler.clone(), inner.disposed)
        };
        let child = Self::with_mode(mode);
        child.lock().scheduler = scheduler;
        if parent_disposed {
            child.dispose_scope();
            return child;
        }
        let key = {
            let mut inner = self.lock();
            // Another thread may have disposed this scope meanwhile.
            (!inner.disposed).then(|| inner.teardowns.push(Teardown::Child(child.downgrade())))
        };
        if let Some(key) = key {
            child.lock().parent = Some((self.downgrade(), key));
        } else {
            child.dispose_scope();
        }
        child
    }

    /// Registers a LIFO teardown callback invoked when [`Self::dispose_scope`] runs.
    ///
    /// If the scope is already disposed, `f` runs immediately outside the internal lock.
    pub fn on_dispose(&self, f: impl FnOnce() + Send + Sync + 'static) {
        let already = {
            let mut inner = self.lock();
            if inner.disposed {
                true
            } else {
                inner.teardowns.push(Teardown::Call(Box::new(f)));
                return;
            }
        };
        if already {
            self.untracked(f);
        }
    }

    /// Synchronously drains any pending scheduled effects on this scope.
    pub fn flush(&self) {
        let should_flush = {
            let mut inner = self.lock();
            inner.sched_pending = false;
            let in_batch = inner
                .thread_batches
                .get(&thread::current().id())
                .is_some_and(|b| b.depth > 0);
            if !inner.disposed && !in_batch && !inner.flushing && inner.qh.is_some() {
                inner.flushing = true;
                true
            } else {
                false
            }
        };
        if should_flush {
            self.flush_scope_now();
        }
    }

    /// Creates a thread-safe mutable-draft projection signal.
    ///
    /// `f` mutates a persistent draft in place and returns `true` if the value changed.
    /// `f` runs unlocked on a copy of the last committed draft. The copy is kept only if every
    /// input is still current afterwards, so `f` can run again when evaluations overlap or a
    /// dependency changes meanwhile. `SyncDraft` overlay evaluations always discard their copy.
    pub fn projection<T: Clone + Send + Sync + 'static>(
        &self,
        initial: T,
        f: impl Fn(&SyncEvalContext<'_>, &mut T) -> bool + Send + Sync + 'static,
    ) -> SyncComputed<T> {
        // Every attempt works on a copy of the last committed state, which the engine replaces
        // only together with the node, so a superseded attempt leaves no trace.
        self.create_computed_inner(
            Arc::new(move |cx, prev| {
                let mut state = prev
                    .and_then(|p| p.downcast_ref::<T>())
                    .unwrap_or(&initial)
                    .clone();
                let changed = f(cx, &mut state);
                cx.publish.set(Some(changed));
                SyncValSlot::from_value(state)
            }),
            ptr_only_sync_eq(),
            None,
            None,
            None,
        )
    }

    #[inline]
    fn read_lock(&self) -> std::sync::RwLockReadGuard<'_, SyncScopeInner> {
        self.shared
            .inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[inline]
    fn lock(&self) -> std::sync::RwLockWriteGuard<'_, SyncScopeInner> {
        self.shared
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[inline]
    pub(super) fn has_active_batches(&self) -> bool {
        self.shared.active_batches.load(Ordering::Acquire) != 0
    }

    /// Returns `true` if at least one commit observer is currently registered via
    /// [`Self::observe_commits`].
    #[inline]
    pub fn has_commit_observers(&self) -> bool {
        self.shared.commit_observer_count.load(Ordering::Relaxed) != 0
    }

    /// Returns this scope's execution mode.
    #[inline]
    pub fn mode(&self) -> ScopeMode {
        self.read_lock().mode
    }

    /// Creates a non-owning [`WeakSyncScope`] handle to break `Arc` cycles inside stored
    /// callbacks.
    #[inline]
    pub fn downgrade(&self) -> WeakSyncScope {
        WeakSyncScope {
            shared: Arc::downgrade(&self.shared),
        }
    }

    /// Creates a thread-safe [`SyncAtom<T>`] using `T::eq` for change suppression.
    pub fn atom<T: PartialEq + Send + Sync + 'static>(&self, initial: T) -> SyncAtom<T> {
        self.create_atom_inner(initial, default_sync_eq::<T>(), None, None, None, None)
    }

    /// Creates a thread-safe [`SyncAtom<T>`] with custom [`SyncAtomOptions<T>`].
    ///
    /// Does not require `T: PartialEq` when a custom `.equals(...)` is supplied (or pointer
    /// identity is desired).
    pub fn atom_with<T: Send + Sync + 'static>(
        &self,
        initial: T,
        options: SyncAtomOptions<T>,
    ) -> SyncAtom<T> {
        let eq = match options.equals {
            Some(f) => wrap_sync_typed_eq(f),
            None => ptr_only_sync_eq(),
        };
        self.create_atom_inner(
            initial,
            eq,
            options.on_watched,
            options.on_unwatched,
            options.key,
            options.label,
        )
    }

    /// Creates a thread-safe [`SyncAtom<T>`] with `T: PartialEq` and custom [`SyncAtomOptions<T>`].
    pub fn atom_with_eq<T: PartialEq + Send + Sync + 'static>(
        &self,
        initial: T,
        options: SyncAtomOptions<T>,
    ) -> SyncAtom<T> {
        let eq = match options.equals {
            Some(f) => wrap_sync_typed_eq(f),
            None => default_sync_eq::<T>(),
        };
        self.create_atom_inner(
            initial,
            eq,
            options.on_watched,
            options.on_unwatched,
            options.key,
            options.label,
        )
    }

    fn create_atom_inner<T: Send + Sync + 'static>(
        &self,
        initial: T,
        eq: SyncEqFn,
        on_watched: Option<SyncWatchedCallback>,
        on_unwatched: Option<SyncUnwatchedCallback>,
        key: Option<String>,
        label: Option<String>,
    ) -> SyncAtom<T> {
        let mut inner = self.lock();
        let id = inner.alloc_node(SyncNode {
            flags: F_ATOM_INIT,
            version: 0,
            mark: 0,
            subs_head: None,
            subs_tail: None,
            kind: SyncNodeKind::Atom(SyncAtomData {
                overlay: None,
                val: SyncValSlot::from_value(initial),
                eq,
                base_ver: 0,
            }),
        });
        if on_watched.is_some() || on_unwatched.is_some() {
            let tok = inner.alloc_token();
            drop(inner.add_hook_entry(id, tok, on_watched, on_unwatched));
        }
        if let Some(key) = key {
            inner.assign_key(id, key);
        }
        if let Some(label) = label {
            inner.labels.insert(id, label);
        }
        SyncAtom::from_id(id)
    }

    /// Creates a thread-safe lazy derived [`SyncComputed<T>`] using `T::eq` for early-cutoff
    /// propagation.
    pub fn computed<T: PartialEq + Send + Sync + 'static>(
        &self,
        f: impl Fn(&SyncEvalContext<'_>) -> T + Send + Sync + 'static,
    ) -> SyncComputed<T> {
        self.create_computed_inner(
            Arc::new(move |cx, _prev| SyncValSlot::from_value(f(cx))),
            default_sync_eq::<T>(),
            None,
            None,
            None,
        )
    }

    /// Creates a thread-safe lazy derived [`SyncComputed<T>`] that receives its previous value
    /// (`Option<&T>`).
    pub fn computed_with_prev<T: PartialEq + Send + Sync + 'static>(
        &self,
        f: impl Fn(&SyncEvalContext<'_>, Option<&T>) -> T + Send + Sync + 'static,
    ) -> SyncComputed<T> {
        self.create_computed_inner(
            Arc::new(move |cx, prev| {
                let typed_prev = prev.and_then(|p| p.downcast_ref::<T>());
                SyncValSlot::from_value(f(cx, typed_prev))
            }),
            default_sync_eq::<T>(),
            None,
            None,
            None,
        )
    }

    /// Creates a thread-safe lazy derived [`SyncComputed<T>`] with custom
    /// [`SyncComputedOptions<T>`].
    pub fn computed_with<T: Send + Sync + 'static>(
        &self,
        f: impl Fn(&SyncEvalContext<'_>, Option<&T>) -> T + Send + Sync + 'static,
        options: SyncComputedOptions<T>,
    ) -> SyncComputed<T> {
        let eq = match options.equals {
            Some(eq_fn) => wrap_sync_typed_eq(eq_fn),
            None => ptr_only_sync_eq(),
        };
        self.create_computed_inner(
            Arc::new(move |cx, prev| {
                let typed_prev = prev.and_then(|p| p.downcast_ref::<T>());
                SyncValSlot::from_value(f(cx, typed_prev))
            }),
            eq,
            options.label,
            options.on_watched,
            options.on_unwatched,
        )
    }

    fn create_computed_inner<T: Send + Sync + 'static>(
        &self,
        compute_fn: SyncComputeFn,
        eq: SyncEqFn,
        label: Option<String>,
        on_watched: Option<SyncWatchedCallback>,
        on_unwatched: Option<SyncUnwatchedCallback>,
    ) -> SyncComputed<T> {
        let mut inner = self.lock();
        let id = inner.alloc_node(SyncNode {
            flags: F_COMP_INIT,
            version: 0,
            mark: 0,
            subs_head: None,
            subs_tail: None,
            kind: SyncNodeKind::Computed(SyncComputedData {
                val: None,
                draft: None,
                eq,
                compute_fn,
                deps: None,
                epoch: 0,
            }),
        });
        if on_watched.is_some() || on_unwatched.is_some() {
            let tok = inner.alloc_token();
            drop(inner.add_hook_entry(id, tok, on_watched, on_unwatched));
        }
        if let Some(label) = label {
            inner.labels.insert(id, label);
        }
        SyncComputed::from_id(id)
    }

    /// Reads and clones the current value of `sig`.
    #[inline]
    pub fn get<T: Clone + Send + Sync + 'static>(&self, sig: impl Into<SyncSignal<T>>) -> T {
        self.try_get(sig).expect("zwire: sync signal read failed")
    }

    /// Fallible read returning [`CoreError::Cycle`] or [`CoreError::Disposed`].
    #[inline]
    pub fn try_get<T: Clone + Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
    ) -> Result<T, CoreError> {
        let (slot, _ver) = self.read_raw_with_frame(sig.into().id, None)?;
        slot.downcast_ref::<T>()
            .cloned()
            .ok_or(CoreError::TypeMismatch)
    }

    /// Reads and clones the current value of `sig` without recording a dependency.
    #[inline]
    pub fn peek<T: Clone + Send + Sync + 'static>(&self, sig: impl Into<SyncSignal<T>>) -> T {
        self.try_peek(sig).expect("zwire: sync signal peek failed")
    }

    /// Fallible untracked read returning [`CoreError::Cycle`] or [`CoreError::Disposed`].
    #[inline]
    pub fn try_peek<T: Clone + Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
    ) -> Result<T, CoreError> {
        self.try_get(sig)
    }

    /// Zero-copy shared `Arc<T>` read without requiring `T: Clone`.
    #[inline]
    pub fn get_arc<T: Send + Sync + 'static>(&self, sig: impl Into<SyncSignal<T>>) -> Arc<T> {
        self.try_get_arc(sig)
            .expect("zwire: sync signal read failed")
    }

    /// Fallible zero-copy `Arc<T>` read.
    pub fn try_get_arc<T: Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
    ) -> Result<Arc<T>, CoreError> {
        let (slot, _ver) = self.read_raw_with_frame(sig.into().id, None)?;
        slot.into_arc::<T>()
    }

    /// Zero-copy borrow read executed strictly outside internal mutex locks.
    #[inline]
    pub fn with<T: Send + Sync + 'static, R>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        f: impl FnOnce(&T) -> R,
    ) -> R {
        self.try_with(sig, f)
            .expect("zwire: sync signal read failed")
    }

    /// Fallible zero-copy borrow read executed strictly outside internal mutex locks.
    #[inline]
    pub fn try_with<T: Send + Sync + 'static, R>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        f: impl FnOnce(&T) -> R,
    ) -> Result<R, CoreError> {
        let (slot, _ver) = self.read_raw_with_frame(sig.into().id, None)?;
        let typed = slot.downcast_ref::<T>().ok_or(CoreError::TypeMismatch)?;
        Ok(f(typed))
    }

    fn read_raw_with_frame(
        &self,
        id: NodeId,
        frame: Option<&EvalFrame<'_>>,
    ) -> Result<(SyncValSlot, u64), CoreError> {
        if let Some(f) = frame {
            if let Some(hit) = f.snapshot.get(id) {
                return Ok(hit);
            }
            return self.pull_with_snapshot(id, Some(f), f.snapshot);
        }

        {
            let inner = self.read_lock();
            let node = inner.node(id).ok_or(CoreError::Disposed)?;
            match &node.kind {
                SyncNodeKind::Atom(a) => {
                    if let Some(poll) = inner.unwatched_poller(id) {
                        drop(inner);
                        poll();
                        let inner2 = self.read_lock();
                        let n2 = inner2.node(id).ok_or(CoreError::Disposed)?;
                        let SyncNodeKind::Atom(a2) = &n2.kind else {
                            return Err(CoreError::TypeMismatch);
                        };
                        return Ok((a2.val.clone(), n2.version));
                    }
                    return Ok((a.val.clone(), node.version));
                }
                SyncNodeKind::Computed(c) => {
                    if inner.is_current(node, c)
                        && let Some(val) = &c.val
                    {
                        return Ok((val.clone(), node.version));
                    }
                }
                SyncNodeKind::Effect(_) => return Err(CoreError::Disposed),
            }
        }

        self.pull(id, None)
    }

    /// Writes a new value to a [`SyncAtom<T>`].
    pub fn set<T: Send + Sync + 'static>(&self, atom: SyncAtom<T>, value: T) {
        let slot = SyncValSlot::from_value(value);
        if slot.is_inline_scalar() {
            let fast = {
                let mut inner = self.lock();
                let interested = !inner.observers.is_empty();
                let Some(n) = inner.node_mut(atom.id) else {
                    return;
                };
                match &mut n.kind {
                    SyncNodeKind::Atom(a) => {
                        if a.overlay.is_none() && matches!(a.eq, SyncEqFn::PureScalar) {
                            if a.val.scalar_eq(&slot) {
                                return;
                            }
                            let prev_val = interested.then(|| a.val.to_sync_val());
                            let next_val = interested.then(|| slot.to_sync_val());
                            a.val = slot.clone();
                            n.version += 1;
                            a.base_ver += 1;
                            let new_ver = a.base_ver;
                            let head = n.subs_head;
                            inner.write_epoch += 1;
                            if let Some(head) = head {
                                inner.propagate(atom.id, head, None);
                            }
                            let observers: Vec<_> = if interested {
                                inner.observers.values().cloned().collect()
                            } else {
                                Vec::new()
                            };
                            let claimed = inner.claim_flush_for(None);
                            Some((prev_val, next_val, new_ver, observers, claimed))
                        } else {
                            None
                        }
                    }
                    _ => return,
                }
            };
            if let Some((prev_val, next_val, new_ver, observers, claimed)) = fast {
                let mut panics = CallbackPanics::default();
                if let (Some(previous), Some(next)) = (prev_val, next_val)
                    && !observers.is_empty()
                {
                    let event = SyncCommitEvent {
                        target: atom.id,
                        previous,
                        next,
                        version: new_ver,
                        remote: false,
                    };
                    panics.run(|| {
                        let mut listeners = CallbackPanics::default();
                        for observe in &observers {
                            listeners.run(|| observe(&event));
                        }
                        listeners.finish();
                    });
                }
                if claimed {
                    panics.run(|| self.flush_scope_claimed());
                }
                panics.finish();
                return;
            }
        }
        let value: SyncVal = slot.to_sync_val();
        while self.modify_once(atom.id, |_| Arc::clone(&value)) == Ok(false) {}
    }

    /// Atomically updates an atom. The callback runs unlocked and may run again if
    /// another writer changes the atom before the result is committed.
    ///
    /// No-op if `atom` is disposed or belongs to another scope.
    pub fn update<T: Send + Sync + 'static>(
        &self,
        atom: SyncAtom<T>,
        mut updater: impl FnMut(&T) -> T,
    ) {
        while self.try_update_once(atom, &mut updater) == Ok(false) {}
    }

    /// Mutates a cloned copy of a [`SyncAtom<T>`] in place and writes it back atomically.
    ///
    /// Because [`Self::update`] runs unlocked with optimistic concurrency retries, `f` must be
    /// `FnMut` and idempotent across retries.
    pub fn mutate<T: Clone + Send + Sync + 'static>(
        &self,
        atom: SyncAtom<T>,
        mut f: impl FnMut(&mut T),
    ) {
        self.update(atom, |prev| {
            let mut next = prev.clone();
            f(&mut next);
            next
        });
    }

    /// Runs an updater once, outside the mutex. Returns `Ok(false)` if a competing
    /// write won and the proposed value was discarded.
    pub fn try_update_once<T: Send + Sync + 'static>(
        &self,
        atom: SyncAtom<T>,
        updater: impl FnOnce(&T) -> T,
    ) -> Result<bool, CoreError> {
        self.modify_once(atom.id, |prev| {
            Arc::new(updater(prev.downcast_ref::<T>().expect("typed atom")))
        })
    }

    fn modify_once(
        &self,
        id: NodeId,
        updater: impl FnOnce(&SyncVal) -> SyncVal,
    ) -> Result<bool, CoreError> {
        let snapshot = self.atom_snapshot(id)?;
        let next = updater(snapshot.committed());
        let change = snapshot.with_base(next)?;
        self.publish_atoms(core::slice::from_ref(&change), &[], false)
            .map(|conflict| conflict.is_none())
    }

    /// Begins an RAII thread-local batch that coalesces writes on the current thread until the
    /// returned [`SyncBatchGuard`] is dropped.
    pub fn batch_guard(&self) -> SyncBatchGuard<'_> {
        let tid = thread::current().id();
        {
            let mut inner = self.lock();
            let entry = inner.thread_batches.entry(tid).or_insert_with(|| {
                self.shared.active_batches.fetch_add(1, Ordering::Release);
                ThreadBatch {
                    depth: 0,
                    effects: Vec::new(),
                    seen: HashSet::default(),
                    after_batch: BTreeMap::new(),
                }
            });
            entry.depth += 1;
        }
        SyncBatchGuard {
            scope: self,
            tid,
            _not_send: PhantomData,
        }
    }

    /// Coalesces writes performed on the **current thread** into a single glitch-free flush upon
    /// return (even on panic), without blocking unrelated threads from flushing their own writes.
    pub fn batch<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = self.batch_guard();
        f()
    }

    /// Runs `f` without implicit dependency tracking (for API symmetry with [`crate::Scope`]).
    ///
    /// Inside [`Self::computed`] or [`Self::effect`], use [`SyncEvalContext::untracked`] to
    /// suppress tracking for reads performed through the evaluation context.
    #[inline]
    pub fn untracked<R>(&self, f: impl FnOnce() -> R) -> R {
        f()
    }

    /// Subscribes to `sig`, returning an RAII [`SyncSubscription`].
    pub fn subscribe<T: Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        listener: impl Fn(&T) + Send + Sync + 'static,
    ) -> SyncSubscription {
        let target = sig.into().id;
        let init_flags = {
            let inner = self.read_lock();
            if inner.mode == ScopeMode::Ssr {
                return SyncSubscription::noop();
            }
            match inner.node(target) {
                Some(n) => n.flags,
                None => return SyncSubscription::noop(),
            }
        };
        if (init_flags & F_CHECK_MASK) != 0 && self.pull(target, None).is_err() {
            return SyncSubscription::noop();
        }

        let erased: SyncEffectFn = Arc::new(move |val: &dyn Any| {
            if let Some(typed) = val.downcast_ref::<T>() {
                listener(typed);
            }
        });

        let mut pending_hooks = Vec::new();
        let (eff_id, link_idx) = {
            let mut inner = self.lock();
            let Some(tv) = inner.node(target).map(|n| n.version) else {
                return SyncSubscription::noop();
            };
            let eff_id = inner.alloc_node(SyncNode {
                flags: F_IS_EFFECT,
                version: 0,
                mark: 0,
                subs_head: None,
                subs_tail: None,
                kind: SyncNodeKind::Effect(SyncEffectData {
                    listener: None,
                    dep_link: None,
                    next_queued: None,
                }),
            });
            let link_idx = inner.alloc_link(SyncLink {
                dep: target,
                sub: eff_id,
                ver: tv,
                next_dep: None,
                prev_sub: None,
                next_sub: None,
            });
            if let Some(en) = inner.node_mut(eff_id)
                && let SyncNodeKind::Effect(ef) = &mut en.kind
            {
                ef.dep_link = Some(link_idx);
            }
            inner.link_sub_collect(link_idx, &mut pending_hooks);
            (eff_id, link_idx)
        };

        // Install the cancellation guard before any hook or post-link pull can unwind or fail.
        let subscription = self.subscription_guard(eff_id);
        if !pending_hooks.is_empty() {
            self.fire_pending_hooks(pending_hooks);
        }

        let post_flags = self.read_lock().node(target).map_or(0, |n| n.flags);
        if (post_flags & (F_DIRTY | F_PENDING)) != 0 && self.pull(target, None).is_err() {
            return SyncSubscription::noop();
        }

        {
            let mut inner = self.lock();
            let Some(version) = inner.node(target).map(|n| n.version) else {
                return SyncSubscription::noop();
            };
            let not_queued = inner
                .node(eff_id)
                .is_some_and(|n| (n.flags & F_QUEUED) == 0);
            if not_queued && inner.links[link_idx as usize].is_some() {
                inner.link_mut(link_idx).ver = version;
            }
            if let Some(en) = inner.node_mut(eff_id)
                && let SyncNodeKind::Effect(ef) = &mut en.kind
            {
                ef.listener = Some(erased);
            }
        }

        subscription
    }

    fn subscription_guard(&self, eff_id: NodeId) -> SyncSubscription {
        let weak_sc = self.downgrade();
        SyncSubscription::for_node(
            eff_id,
            Box::new(move || {
                let Some(sc) = weak_sc.upgrade() else {
                    return;
                };
                let mut pending_hooks = Vec::new();
                let retired = sc.lock().retire_effect(eff_id, &mut pending_hooks);
                drop(retired);
                if !pending_hooks.is_empty() {
                    sc.fire_pending_hooks(pending_hooks);
                }
            }),
        )
    }

    /// Registers an auto-tracking thread-safe side effect that runs eagerly once and re-runs
    /// whenever any signal read through [`SyncEvalContext`] changes.
    ///
    /// Any returned [`SyncCleanupFn`] runs strictly outside internal mutexes before the next
    /// re-execution and upon disposal. In [`ScopeMode::Ssr`], returns a no-op subscription without
    /// invoking `f`.
    pub fn effect(
        &self,
        f: impl Fn(&SyncEvalContext<'_>) -> Option<SyncCleanupFn> + Send + Sync + 'static,
    ) -> SyncSubscription {
        if self.read_lock().mode == ScopeMode::Ssr {
            return SyncSubscription::noop();
        }
        let cleanup_slot: Arc<Mutex<Option<SyncCleanupFn>>> = Arc::new(Mutex::new(None));
        let active = Arc::new(AtomicBool::new(true));
        let run_ver = Arc::new(AtomicU64::new(0));

        let cl_runner = Arc::clone(&cleanup_slot);
        let act_runner = Arc::clone(&active);
        let ver_runner = Arc::clone(&run_ver);
        let runner = self.computed_with(
            move |cx, _| {
                let prev_cleanup = cl_runner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(c) = prev_cleanup {
                    cx.untracked(|_| c());
                }
                if !act_runner.load(Ordering::Acquire) {
                    return ver_runner.load(Ordering::Relaxed);
                }
                if let Some(next_cleanup) = f(cx) {
                    if act_runner.load(Ordering::Acquire) {
                        let displaced = cl_runner
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .replace(next_cleanup);
                        if let Some(old) = displaced {
                            cx.untracked(|_| old());
                        }
                    } else {
                        cx.untracked(|_| next_cleanup());
                    }
                }
                ver_runner.fetch_add(1, Ordering::Relaxed) + 1
            },
            SyncComputedOptions::new().equals(|a, b| a == b),
        );
        if let Some(n) = self.lock().node_mut(runner.id) {
            n.flags |= F_USER_EFFECT;
        }

        let sub = {
            let weak_fail = self.downgrade();
            let fail_guard = DropGuard::new(
                (Arc::clone(&active), Arc::clone(&cleanup_slot)),
                |(act, cl)| {
                    act.store(false, Ordering::Release);
                    if let Some(sc) = weak_fail.upgrade() {
                        let _ = sc.dispose(runner);
                    }
                    let pending = cl
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take();
                    if let Some(c) = pending {
                        run_contained(c);
                    }
                },
            );
            let sub = self.subscribe(runner, |_| {});
            drop(DropGuard::dismiss(fail_guard));
            sub
        };

        let weak_sc = self.downgrade();
        let sub_slot = Mutex::new(Some(sub));
        SyncSubscription::new(Box::new(move || {
            active.store(false, Ordering::Release);
            let inner_sub = sub_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(mut s) = inner_sub {
                s.unsubscribe();
            }
            if let Some(sc) = weak_sc.upgrade() {
                let _ = sc.dispose(runner);
            }
            let pending = cleanup_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(c) = pending {
                run_contained(c);
            }
        }))
    }

    /// Subscribes to a derived slice of `sig` produced by `selector`, invoking `listener` only
    /// when the selected `R` value changes (by `PartialEq`).
    ///
    /// Automatically disposes the internal derived [`SyncComputed<R>`] when the returned
    /// [`SyncSubscription`] is dropped.
    pub fn subscribe_selected<T: Send + Sync + 'static, R: PartialEq + Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        selector: impl Fn(&T) -> R + Send + Sync + 'static,
        listener: impl Fn(&R) + Send + Sync + 'static,
    ) -> SyncSubscription {
        let sig = sig.into();
        {
            let inner = self.read_lock();
            if inner.mode == ScopeMode::Ssr || inner.disposed || inner.node(sig.id).is_none() {
                return SyncSubscription::noop();
            }
        }
        let derived = self.computed(move |cx| cx.with(sig, &selector));
        let sub = {
            let weak_fail = self.downgrade();
            let fail_guard = DropGuard::new(derived, |comp| {
                if let Some(sc) = weak_fail.upgrade() {
                    let _ = sc.dispose(comp);
                }
            });
            let sub = self.subscribe(derived, listener);
            let _ = DropGuard::dismiss(fail_guard);
            sub
        };
        if !sub.is_active() {
            let _ = self.dispose(derived);
            return SyncSubscription::noop();
        }
        let weak_sc = self.downgrade();
        let sub_slot = Mutex::new(Some(sub));
        SyncSubscription::new(Box::new(move || {
            let inner_sub = sub_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(mut s) = inner_sub {
                s.unsubscribe();
            }
            if let Some(sc) = weak_sc.upgrade() {
                let _ = sc.dispose(derived);
            }
        }))
    }

    /// Runs a new effect for the first time. `initial` was read before it subscribed to `sig`, so
    /// the value can have changed in between without an announcement. After that, another thread
    /// can run the effect for a later change while this run is still going on. This one then
    /// finishes last, and is followed by one with the latest value.
    fn run_initially<V: Send + Sync + 'static>(
        &self,
        sig: SyncSignal<V>,
        run: &(impl Fn(&V, Option<&V>) -> Option<SyncCleanupFn> + ?Sized),
        initial: Arc<V>,
        latest: &Mutex<Option<Arc<V>>>,
        cleanup_slot: &Mutex<Option<SyncCleanupFn>>,
        active: &AtomicBool,
    ) {
        fn lock<T>(slot: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
            slot.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }
        let mut value = self
            .try_get_arc(sig)
            .unwrap_or_else(|_| Arc::clone(&initial));
        // Values are dropped after the lock is released.
        let outdated = {
            let mut latest = lock(latest);
            match &*latest {
                Some(newer) if !Arc::ptr_eq(newer, &initial) => {
                    Some(core::mem::replace(&mut value, Arc::clone(newer)))
                }
                _ => latest.replace(Arc::clone(&value)),
            }
        };
        drop((outdated, initial));
        self.batch(|| {
            let mut prev: Option<Arc<V>> = None;
            loop {
                if let Some(cleanup) = run(&value, prev.as_deref()) {
                    if active.load(Ordering::Acquire) {
                        let displaced = lock(cleanup_slot).replace(cleanup);
                        if let Some(old) = displaced {
                            old();
                        }
                    } else {
                        cleanup();
                    }
                }
                // Changes made by this run itself are not announced before the batch ends.
                let newer = lock(latest).clone();
                let Some(newer) = newer.filter(|newer| !Arc::ptr_eq(newer, &value)) else {
                    break;
                };
                let outdated = lock(cleanup_slot).take();
                if let Some(cleanup) = outdated {
                    cleanup();
                }
                if !active.load(Ordering::Acquire) {
                    break;
                }
                prev = Some(core::mem::replace(&mut value, newer));
            }
        });
    }

    /// Separates a pure tracked computation (`track`) with `PartialEq` early-cutoff from an
    /// untracked thread-safe side effect (`run`).
    ///
    /// `run` executes eagerly once with `(&initial, None)`, and on every subsequent change of
    /// `track` with `(&next, Some(&prev))` outside internal locks. If another thread changes the
    /// value during the first run, the latest value follows on the calling thread.
    /// Dropping the returned
    /// [`SyncSubscription`] automatically disposes the internal [`SyncComputed<V>`].
    pub fn split_effect<V: PartialEq + Send + Sync + 'static>(
        &self,
        track: impl Fn(&SyncEvalContext<'_>) -> V + Send + Sync + 'static,
        run: impl Fn(&V, Option<&V>) -> Option<SyncCleanupFn> + Send + Sync + 'static,
    ) -> SyncSubscription {
        {
            let inner = self.read_lock();
            if inner.mode == ScopeMode::Ssr || inner.disposed {
                return SyncSubscription::noop();
            }
        }
        let tracked = self.computed(track);
        let init_arc = {
            let weak_fail = self.downgrade();
            let fail_guard = DropGuard::new(tracked, |comp| {
                if let Some(sc) = weak_fail.upgrade() {
                    let _ = sc.dispose(comp);
                }
            });
            let res = self.try_get_arc(tracked);
            let _ = DropGuard::dismiss(fail_guard);
            let Ok(arc) = res else {
                let _ = self.dispose(tracked);
                return SyncSubscription::noop();
            };
            arc
        };

        let run = Arc::new(run);
        let prev_val: Arc<Mutex<Option<Arc<V>>>> =
            Arc::new(Mutex::new(Some(Arc::clone(&init_arc))));
        let cleanup_slot: Arc<Mutex<Option<SyncCleanupFn>>> = Arc::new(Mutex::new(None));
        let active = Arc::new(AtomicBool::new(true));

        let weak_cb = self.downgrade();
        let run_cb = Arc::clone(&run);
        let prev_cb = Arc::clone(&prev_val);
        let cl_cb = Arc::clone(&cleanup_slot);
        let act_cb = Arc::clone(&active);

        let sub = self.subscribe(tracked, move |_| {
            if !act_cb.load(Ordering::Acquire) {
                return;
            }
            let Some(sc) = weak_cb.upgrade() else {
                return;
            };
            let prev_cleanup = cl_cb
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(c) = prev_cleanup {
                c();
            }
            if !act_cb.load(Ordering::Acquire) {
                return;
            }
            let Ok(next_arc) = sc.try_get_arc(tracked) else {
                return;
            };
            let prev = prev_cb
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .replace(Arc::clone(&next_arc));
            if let Some(next_cleanup) = run_cb(&next_arc, prev.as_deref()) {
                if act_cb.load(Ordering::Acquire) {
                    let displaced = cl_cb
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .replace(next_cleanup);
                    if let Some(old) = displaced {
                        old();
                    }
                } else {
                    next_cleanup();
                }
            }
        });

        let weak_sc = self.downgrade();
        let sub_slot = Mutex::new(Some(sub));
        let guard_sub = {
            let active = Arc::clone(&active);
            let cleanup_slot = Arc::clone(&cleanup_slot);
            SyncSubscription::new(Box::new(move || {
                active.store(false, Ordering::Release);
                let inner_sub = sub_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(mut s) = inner_sub {
                    s.unsubscribe();
                }
                if let Some(sc) = weak_sc.upgrade() {
                    let _ = sc.dispose(tracked);
                }
                let pending = cleanup_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(c) = pending {
                    run_contained(c);
                }
            }))
        };

        self.run_initially(
            tracked.into(),
            &*run,
            init_arc,
            &prev_val,
            &cleanup_slot,
            &active,
        );

        guard_sub
    }

    /// Watches `sig` for changes, invoking `cb(prev, next)` outside internal locks with optional
    /// cleanup support.
    ///
    /// When `options.immediate` is `true`, `cb(None, &current)` runs eagerly upon registration. If
    /// another thread changes the value meanwhile, the latest one follows on the calling thread.
    pub fn watch<T: Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        cb: impl Fn(Option<&T>, &T) -> Option<SyncCleanupFn> + Send + Sync + 'static,
        options: WatchOptions,
    ) -> SyncSubscription {
        let sig = sig.into();
        {
            let inner = self.read_lock();
            if inner.mode == ScopeMode::Ssr || inner.disposed {
                return SyncSubscription::noop();
            }
        }
        let Ok(init_arc) = self.try_get_arc(sig) else {
            return SyncSubscription::noop();
        };

        let cb = Arc::new(cb);
        let prev_val: Arc<Mutex<Option<Arc<T>>>> =
            Arc::new(Mutex::new(Some(Arc::clone(&init_arc))));
        let cleanup_slot: Arc<Mutex<Option<SyncCleanupFn>>> = Arc::new(Mutex::new(None));
        let active = Arc::new(AtomicBool::new(true));

        let weak_cb = self.downgrade();
        let cb_sub = Arc::clone(&cb);
        let prev_cb = Arc::clone(&prev_val);
        let cl_cb = Arc::clone(&cleanup_slot);
        let act_cb = Arc::clone(&active);

        let sub = self.subscribe(sig, move |_| {
            if !act_cb.load(Ordering::Acquire) {
                return;
            }
            let Some(sc) = weak_cb.upgrade() else {
                return;
            };
            let prev_cleanup = cl_cb
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(c) = prev_cleanup {
                c();
            }
            if !act_cb.load(Ordering::Acquire) {
                return;
            }
            let Ok(next_arc) = sc.try_get_arc(sig) else {
                return;
            };
            let prev = prev_cb
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .replace(Arc::clone(&next_arc));
            if let Some(next_cleanup) = cb_sub(prev.as_deref(), &next_arc) {
                if act_cb.load(Ordering::Acquire) {
                    let displaced = cl_cb
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .replace(next_cleanup);
                    if let Some(old) = displaced {
                        old();
                    }
                } else {
                    next_cleanup();
                }
            }
        });

        let sub_slot = Mutex::new(Some(sub));
        let guard_sub = {
            let active = Arc::clone(&active);
            let cleanup_slot = Arc::clone(&cleanup_slot);
            SyncSubscription::new(Box::new(move || {
                active.store(false, Ordering::Release);
                let inner_sub = sub_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(mut s) = inner_sub {
                    s.unsubscribe();
                }
                let pending = cleanup_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(c) = pending {
                    run_contained(c);
                }
            }))
        };

        if options.immediate {
            let run = |next: &T, prev: Option<&T>| cb(prev, next);
            self.run_initially(sig, &run, init_arc, &prev_val, &cleanup_slot, &active);
        }

        guard_sub
    }

    /// Registers an `on_watched` hook on `sig` invoked outside internal mutexes when it
    /// transitions `0 -> 1` active subscribers, returning an RAII [`SyncHookGuard`].
    pub fn on_watched<T: Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        hook: impl Fn() -> Option<SyncCleanupFn> + Send + Sync + 'static,
    ) -> SyncHookGuard {
        let dep = sig.into().id;
        let (token, rejected) = {
            let mut inner = self.lock();
            let tok = inner.alloc_token();
            let rejected = inner.add_hook_entry(dep, tok, Some(Arc::new(hook)), None);
            (tok, rejected)
        };
        drop(rejected);
        let weak_sc = self.downgrade();
        SyncHookGuard::from_cancel(Box::new(move || {
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = sc.lock();
                let mut dropped = Vec::new();
                let remove_entry = if let Some(e) = inner.hooks.get_mut(&dep) {
                    let mut i = 0;
                    while i < e.watched.len() {
                        if e.watched[i].0 == token {
                            dropped.push(e.watched.swap_remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    e.watched.is_empty() && e.unwatched.is_empty() && e.cleanups.is_empty()
                } else {
                    false
                };
                if remove_entry {
                    let entry = inner.hooks.remove(&dep);
                    if let Some(n) = inner.node_mut(dep) {
                        n.flags &= !F_HAS_HOOKS;
                    }
                    (dropped, entry)
                } else {
                    (dropped, None)
                }
            };
            drop(removed);
        }))
    }

    /// Registers an `on_unwatched` hook on `sig` invoked outside internal mutexes when it
    /// transitions `1 -> 0` active subscribers, returning an RAII [`SyncHookGuard`].
    pub fn on_unwatched<T: Send + Sync + 'static>(
        &self,
        sig: impl Into<SyncSignal<T>>,
        hook: impl Fn() + Send + Sync + 'static,
    ) -> SyncHookGuard {
        let dep = sig.into().id;
        let (token, rejected) = {
            let mut inner = self.lock();
            let tok = inner.alloc_token();
            let rejected = inner.add_hook_entry(dep, tok, None, Some(Arc::new(hook)));
            (tok, rejected)
        };
        drop(rejected);
        let weak_sc = self.downgrade();
        SyncHookGuard::from_cancel(Box::new(move || {
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = sc.lock();
                let mut dropped = Vec::new();
                let remove_entry = if let Some(e) = inner.hooks.get_mut(&dep) {
                    let mut i = 0;
                    while i < e.unwatched.len() {
                        if e.unwatched[i].0 == token {
                            dropped.push(e.unwatched.swap_remove(i));
                        } else {
                            i += 1;
                        }
                    }
                    e.watched.is_empty() && e.unwatched.is_empty() && e.cleanups.is_empty()
                } else {
                    false
                };
                if remove_entry {
                    let entry = inner.hooks.remove(&dep);
                    if let Some(n) = inner.node_mut(dep) {
                        n.flags &= !F_HAS_HOOKS;
                    }
                    (dropped, entry)
                } else {
                    (dropped, None)
                }
            };
            drop(removed);
        }))
    }

    /// Registers an error hook invoked outside internal mutexes when a computed or subscriber
    /// fails or panics during a scope flush, returning an RAII [`SyncHookGuard`].
    pub fn on_error(
        &self,
        hook: impl Fn(&str, ErrorSource) + Send + Sync + 'static,
    ) -> SyncHookGuard {
        let token = {
            let mut inner = self.lock();
            let tok = inner.alloc_token();
            inner.error_hooks.push((tok, Arc::new(hook)));
            tok
        };
        let weak_sc = self.downgrade();
        SyncHookGuard::from_cancel(Box::new(move || {
            let Some(sc) = weak_sc.upgrade() else {
                return;
            };
            let removed = {
                let mut inner = sc.lock();
                let mut dropped = Vec::new();
                let mut i = 0;
                while i < inner.error_hooks.len() {
                    if inner.error_hooks[i].0 == token {
                        dropped.push(inner.error_hooks.swap_remove(i));
                    } else {
                        i += 1;
                    }
                }
                dropped
            };
            drop(removed);
        }))
    }

    /// Explicitly disposes a dynamic [`SyncAtom`] or [`SyncComputed`], releasing its arena slot,
    /// unlinking dependencies, and firing any `on_unwatched` hooks outside the mutex.
    pub fn dispose<T: Send + Sync + 'static>(&self, sig: impl Into<SyncSignal<T>>) -> bool {
        self.dispose_id(sig.into().id)
    }

    /// Explicitly disposes a dynamic node by its type-erased [`NodeId`].
    pub fn dispose_id(&self, id: NodeId) -> bool {
        let mut pending_hooks = Vec::new();
        let disposed = {
            let mut inner = self.lock();
            let flags = match inner.node(id) {
                Some(n) => n.flags,
                None => return false,
            };
            // A disposed scope abandons its flush queue and unwatches signals as it disposes them.
            if (flags & F_IS_EFFECT) != 0 && !inner.disposed {
                let retired = inner.retire_effect(id, &mut pending_hooks);
                drop(inner);
                drop(retired);
                self.fire_pending_hooks(pending_hooks);
                return (flags & F_DISPOSED) == 0;
            }
            if (flags & F_IS_COMPUTED) != 0 {
                let watched = (flags & F_UNWATCHED) == 0;
                let mut cur = match &mut inner.node_mut(id).expect("alive").kind {
                    SyncNodeKind::Computed(c) => c.deps.take(),
                    _ => None,
                };
                while let Some(l_idx) = cur {
                    let nx = inner.link(l_idx).next_dep;
                    if watched {
                        inner.unlink_sub_collect(l_idx, &mut pending_hooks);
                    }
                    inner.free_link(l_idx);
                    cur = nx;
                }
            }
            let mut sub_cur = inner.node(id).and_then(|n| n.subs_head);
            if let Some(head) = sub_cur {
                inner.propagate(id, head, None);
            }
            while let Some(l_idx) = sub_cur {
                let nx = inner.link(l_idx).next_sub;
                inner.unlink_sub_collect(l_idx, &mut pending_hooks);
                sub_cur = nx;
            }
            inner.write_epoch += 1;
            let disposed = inner.retire_node(id);
            inner.release_key(id);
            inner.labels.remove(&id);
            disposed
        };
        {
            // The hooks stay until the last unwatch event is delivered, but not until effects
            // run: a companion's hook also tracks whether its node still exists.
            let _remove = DropGuard::new(id, |id| {
                let entry = self.lock().hooks.remove(&id);
                let poll = self.lock().pollers.remove(&id);
                drop((entry, poll));
            });
            if !pending_hooks.is_empty() {
                self.fire_pending_hooks(pending_hooks);
            }
        }
        drop(disposed);
        let should_flush = self.lock().claim_flush_for(None);
        if should_flush {
            self.flush_scope_claimed();
        }
        true
    }

    /// Returns `true` if [`Self::dispose_scope`] has been called on this scope.
    pub fn is_disposed(&self) -> bool {
        self.read_lock().disposed
    }

    /// Returns a point-in-time snapshot of all live nodes in this scope's reactive graph.
    ///
    /// Internal backing subscriptions created by [`Self::effect`] are excluded so each user effect
    /// is reported once with [`GraphNodeKind::Effect`].
    pub fn inspect_graph(&self) -> Vec<GraphNodeInfo> {
        let inner = self.read_lock();
        if inner.disposed {
            return Vec::new();
        }
        let sid = inner.scope_id;
        let mut result = Vec::new();
        for (idx, slot) in inner.nodes.iter().enumerate() {
            let Some(node) = slot.node.as_ref() else {
                continue;
            };
            let id = NodeId {
                scope_id: sid,
                index: idx as u32,
                generation: slot.generation,
            };
            if let SyncNodeKind::Effect(eff) = &node.kind
                && let Some(link_idx) = eff.dep_link
                && let Some(link) = inner.links.get(link_idx as usize).and_then(Option::as_ref)
                && inner
                    .node(link.dep)
                    .is_some_and(|dep| (dep.flags & F_USER_EFFECT) != 0)
            {
                continue;
            }
            let kind = match &node.kind {
                SyncNodeKind::Atom(_) => GraphNodeKind::Atom,
                SyncNodeKind::Computed(_) => {
                    if (node.flags & F_USER_EFFECT) != 0 {
                        GraphNodeKind::Effect
                    } else {
                        GraphNodeKind::Computed
                    }
                }
                SyncNodeKind::Effect(_) => GraphNodeKind::Subscription,
            };
            let state = if (node.flags & F_DISPOSED) != 0 {
                GraphNodeState::Disposed
            } else if (node.flags & F_ERROR) != 0 {
                GraphNodeState::Error
            } else if (node.flags & F_DIRTY) != 0 {
                GraphNodeState::Dirty
            } else if (node.flags & F_PENDING) != 0 {
                GraphNodeState::Pending
            } else {
                GraphNodeState::Clean
            };
            let mut dependencies = Vec::new();
            match &node.kind {
                SyncNodeKind::Atom(_) => {}
                SyncNodeKind::Computed(comp) => {
                    let mut cur = comp.deps;
                    while let Some(link_idx) = cur {
                        if let Some(link) =
                            inner.links.get(link_idx as usize).and_then(Option::as_ref)
                        {
                            dependencies.push(link.dep);
                            cur = link.next_dep;
                        } else {
                            break;
                        }
                    }
                }
                SyncNodeKind::Effect(eff) => {
                    if let Some(link_idx) = eff.dep_link
                        && let Some(link) =
                            inner.links.get(link_idx as usize).and_then(Option::as_ref)
                    {
                        dependencies.push(link.dep);
                    }
                }
            }
            let mut subscribers = Vec::new();
            let is_user_effect = (node.flags & F_USER_EFFECT) != 0;
            let mut sub_cur = node.subs_head;
            while let Some(link_idx) = sub_cur {
                if let Some(link) = inner.links.get(link_idx as usize).and_then(Option::as_ref) {
                    let skip = is_user_effect
                        && inner
                            .node(link.sub)
                            .is_some_and(|s| matches!(s.kind, SyncNodeKind::Effect(_)));
                    if !skip {
                        subscribers.push(link.sub);
                    }
                    sub_cur = link.next_sub;
                } else {
                    break;
                }
            }
            let optimistic_layers = match &node.kind {
                SyncNodeKind::Atom(atom) => {
                    atom.overlay.as_ref().map_or_default(|ov| ov.layer_ids())
                }
                SyncNodeKind::Computed(_) | SyncNodeKind::Effect(_) => Vec::new(),
            };
            result.push(GraphNodeInfo {
                id,
                kind,
                label: inner.labels.get(&id).cloned(),
                state,
                version: node.version,
                dependencies,
                subscribers,
                optimistic_layers,
            });
        }
        result
    }

    /// Exports the live reactive dependency graph as a Mermaid `graph LR` diagram.
    #[must_use]
    pub fn to_mermaid(&self) -> String {
        crate::export::format_graph_mermaid(&self.inspect_graph())
    }

    /// Exports the live reactive dependency graph as a Graphviz DOT `digraph zwire` diagram.
    #[must_use]
    pub fn to_dot(&self) -> String {
        crate::export::format_graph_dot(&self.inspect_graph())
    }

    /// Disposes the entire scope, cascading bottom-up LIFO through all live owners, running all
    /// cleanups and unwatch hooks outside internal locks, and releasing all live arena nodes.
    /// Safe to call repeatedly.
    pub fn dispose_scope(&self) {
        let (parent, root_owners): (_, Vec<OwnerId>) = {
            let mut inner = self.lock();
            if inner.disposed {
                return;
            }
            inner.disposed = true;
            let sid = inner.scope_id;
            let owners = inner
                .owners
                .iter()
                .enumerate()
                .filter_map(|(idx, slot)| {
                    slot.owner.as_ref().and_then(|o| {
                        (o.parent.is_none() && !o.disposed).then_some(OwnerId {
                            scope_id: sid,
                            index: idx as u32,
                            generation: slot.generation,
                        })
                    })
                })
                .collect();
            (inner.parent.take(), owners)
        };
        detach_from_parent(parent);

        // Finish the teardown even if user code panics: a second call returns immediately.
        let mut panics = CallbackPanics::default();
        let mut nodes = CallbackPanics::default();
        panics.run(|| {
            self.batch(|| {
                for oid in root_owners.into_iter().rev() {
                    nodes.run(|| self.dispose_owner(oid));
                }

                let live_ids: Vec<NodeId> = {
                    let inner = self.read_lock();
                    let sid = inner.scope_id;
                    inner
                        .nodes
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, slot)| {
                            slot.node.as_ref().map(|_| NodeId {
                                scope_id: sid,
                                index: idx as u32,
                                generation: slot.generation,
                            })
                        })
                        .collect()
                };
                for id in live_ids.into_iter().rev() {
                    nodes.run(|| {
                        let _ = self.dispose_id(id);
                    });
                }
                nodes.finish();
            });
        });

        let (
            remaining_hooks,
            error_hooks,
            observers,
            compute_observers,
            flush_observers,
            pollers,
            extensions,
            mut teardowns,
            scheduler,
        ) = {
            let mut inner = self.lock();
            inner.qh = None;
            inner.qt = None;
            inner.sched_pending = false;
            let error_hooks = core::mem::take(&mut inner.error_hooks);
            let observers = core::mem::take(&mut inner.observers);
            self.shared
                .commit_observer_count
                .store(0, Ordering::Relaxed);
            let compute_observers = core::mem::take(&mut inner.compute_observers);
            let flush_observers = core::mem::take(&mut inner.flush_observers);
            inner.keys.clear();
            inner.key_of.clear();
            inner.labels.clear();
            let pollers = core::mem::take(&mut inner.pollers);
            let extensions = core::mem::take(&mut inner.extensions);
            let remaining_hooks = core::mem::take(&mut inner.hooks);
            let teardowns = core::mem::take(&mut inner.teardowns);
            let scheduler = inner.scheduler.take();
            (
                remaining_hooks,
                error_hooks,
                observers,
                compute_observers,
                flush_observers,
                pollers,
                extensions,
                teardowns,
                scheduler,
            )
        };
        panics.run(|| {
            drop((
                error_hooks,
                observers,
                compute_observers,
                flush_observers,
                pollers,
                extensions,
                scheduler,
            ));
        });
        while let Some(teardown) = teardowns.pop() {
            panics.run(|| teardown.run());
        }
        for (_, entry) in remaining_hooks {
            for cleanup in entry.cleanups {
                panics.run(cleanup);
            }
        }
        panics.finish();
    }

    pub(crate) fn alloc_owner(&self, parent: Option<OwnerId>) -> OwnerId {
        let mut inner = self.lock();
        let parent_disposed =
            inner.disposed || parent.is_some_and(|pid| inner.owner(pid).is_none_or(|p| p.disposed));
        if parent_disposed {
            return OwnerId {
                scope_id: inner.scope_id,
                index: u32::MAX,
                generation: 0,
            };
        }
        let oid = inner.alloc_owner_node(SyncOwnerNode {
            parent: None,
            children: Teardowns::default(),
            nodes: Vec::new(),
            subs: Vec::new(),
            cleanups: Vec::new(),
            disposed: false,
        });
        if let Some(pid) = parent
            && let Some(key) = inner.owner_mut(pid).map(|p| p.children.push(oid))
            && let Some(o) = inner.owner_mut(oid)
        {
            o.parent = Some((pid, key));
        }
        oid
    }

    pub(crate) fn owner_is_disposed(&self, id: OwnerId) -> bool {
        self.read_lock().owner(id).is_none_or(|o| o.disposed)
    }

    pub(crate) fn owner_track_node(&self, owner: OwnerId, node: NodeId) {
        let dispose_now = {
            let mut inner = self.lock();
            match inner.owner_mut(owner) {
                Some(o) if !o.disposed => {
                    if !is_sweep_due(&o.nodes) {
                        o.nodes.push(node);
                        return;
                    }
                    let mut nodes = core::mem::take(&mut o.nodes);
                    drop(sweep(&mut nodes, |&id| inner.node(id).is_some()));
                    nodes.push(node);
                    if let Some(o) = inner.owner_mut(owner) {
                        o.nodes = nodes;
                    }
                    false
                }
                _ => true,
            }
        };
        if dispose_now {
            let _ = self.dispose_id(node);
        }
    }

    pub(crate) fn owner_track_sub(&self, owner: OwnerId, mut sub: SyncSubscription) {
        if !sub.is_active() {
            return;
        }
        let ended = {
            let mut inner = self.lock();
            match inner.owner_mut(owner) {
                Some(o) if !o.disposed => {
                    if !is_sweep_due(&o.subs) {
                        o.subs.push(sub);
                        return;
                    }
                    let mut subs = core::mem::take(&mut o.subs);
                    let ended = sweep(&mut subs, |sub| {
                        sub.node.is_none_or(|id| inner.node(id).is_some())
                    });
                    subs.push(sub);
                    if let Some(o) = inner.owner_mut(owner) {
                        o.subs = subs;
                    }
                    ended
                }
                _ => {
                    drop(inner);
                    sub.unsubscribe();
                    return;
                }
            }
        };
        drop(ended);
    }

    pub(crate) fn owner_on_cleanup(&self, owner: OwnerId, cleanup: SyncCleanupFn) {
        let run_now = {
            let mut inner = self.lock();
            match inner.owner_mut(owner) {
                Some(o) if !o.disposed => {
                    o.cleanups.push(cleanup);
                    return;
                }
                _ => true,
            }
        };
        if run_now {
            run_contained(cleanup);
        }
    }

    pub(crate) fn dispose_owner(&self, owner: OwnerId) {
        let children = {
            let mut inner = self.lock();
            let parent = {
                let Some(o) = inner.owner_mut(owner) else {
                    return;
                };
                if o.disposed {
                    return;
                }
                o.disposed = true;
                o.parent.take()
            };
            if let Some((pid, key)) = parent
                && let Some(p) = inner.owner_mut(pid)
            {
                let _ = p.children.remove(key);
            }
            match inner.owner_mut(owner) {
                Some(o) => core::mem::take(&mut o.children),
                None => return,
            }
        };

        self.batch(|| {
            let mut panics = CallbackPanics::default();
            let mut children = children;
            while let Some(child) = children.pop() {
                panics.run(|| self.dispose_owner(child));
            }
            if let Some(mut retired) = self.retire_owner(owner) {
                while let Some(mut sub) = retired.subs.pop() {
                    panics.run(|| sub.unsubscribe());
                }
                while let Some(cleanup) = retired.cleanups.pop() {
                    panics.run(cleanup);
                }
                while let Some(id) = retired.nodes.pop() {
                    panics.run(|| {
                        let _ = self.dispose_id(id);
                    });
                }
            }
            panics.finish();
        });
    }

    fn retire_owner(&self, owner: OwnerId) -> Option<SyncOwnerNode> {
        let mut inner = self.lock();
        let sid = inner.scope_id;
        let slot = inner.owners.get_mut(owner.index as usize)?;
        if owner.scope_id != sid || slot.generation != owner.generation {
            return None;
        }
        let retired = slot.owner.take();
        slot.generation = slot.generation.wrapping_add(1).max(1);
        inner.free_owners.push(owner.index);
        retired
    }

    /// Returns the number of currently live nodes (atoms + computeds + active effects) in the
    /// arena.
    pub fn live_node_count(&self) -> usize {
        self.read_lock()
            .nodes
            .iter()
            .filter(|slot| slot.node.is_some())
            .count()
    }

    /// Slots allocated for children and `on_dispose` callbacks.
    #[cfg(test)]
    pub(crate) fn teardown_slot_count(&self) -> usize {
        self.read_lock().teardowns.slot_count()
    }

    /// Nodes and subscriptions an owner still lists.
    #[cfg(test)]
    pub(crate) fn owned_entry_count(&self, id: OwnerId) -> usize {
        let inner = self.read_lock();
        inner.owner(id).map_or(0, |o| o.nodes.len() + o.subs.len())
    }

    #[cfg(test)]
    pub(crate) fn sub_link_count(&self, id: NodeId) -> usize {
        let inner = self.read_lock();
        let mut count = 0usize;
        let mut cur = inner.node(id).and_then(|n| n.subs_head);
        while let Some(l_idx) = cur {
            count += 1;
            cur = inner.link(l_idx).next_sub;
        }
        count
    }

    fn fire_pending_hooks(&self, pending: Vec<(NodeId, bool)>) {
        let mut panics = CallbackPanics::default();
        for (dep, is_watched) in pending {
            if is_watched {
                let cbs: Vec<SyncWatchedCallback> = {
                    let inner = self.read_lock();
                    match inner.hooks.get(&dep) {
                        Some(e) => e.watched.iter().map(|(_, f)| Arc::clone(f)).collect(),
                        None => continue,
                    }
                };
                for cb in cbs {
                    if let Some(cleanup) = cb() {
                        let mut inner = self.lock();
                        if inner.node(dep).is_some_and(|n| n.subs_head.is_some())
                            && let Some(entry) = inner.hooks.get_mut(&dep)
                        {
                            entry.cleanups.push(cleanup);
                        } else {
                            drop(inner);
                            cleanup();
                        }
                    }
                }
            } else {
                let (cleanups, unwatched): (Vec<SyncCleanupFn>, Vec<SyncUnwatchedCallback>) = {
                    let mut inner = self.lock();
                    match inner.hooks.get_mut(&dep) {
                        Some(e) => {
                            let cls = core::mem::take(&mut e.cleanups);
                            let uws = e.unwatched.iter().map(|(_, f)| Arc::clone(f)).collect();
                            (cls, uws)
                        }
                        None => continue,
                    }
                };
                for c in cleanups {
                    panics.run(c);
                }
                for u in unwatched {
                    panics.run(|| u());
                }
            }
        }
        panics.finish();
    }

    fn notify_error(&self, msg: &str, source: ErrorSource) {
        let cbs: Vec<SyncErrorCallback> = self
            .read_lock()
            .error_hooks
            .iter()
            .map(|(_, f)| Arc::clone(f))
            .collect();
        for cb in cbs {
            cb(msg, source);
        }
    }

    fn update_computed(
        &self,
        id: NodeId,
        parent_frame: Option<&EvalFrame<'_>>,
        walked: &EvalSnapshot,
    ) -> Result<(SyncValSlot, u64), CoreError> {
        /// Version reported for a nested result that was computed but not committed.
        const UNCOMMITTED_VERSION: u64 = u64::MAX;

        if let Some(pf) = parent_frame
            && pf.contains(id)
        {
            return Err(CoreError::Cycle);
        }

        let mut retries = 0usize;
        loop {
            let (pf_flags, start_ver, start_epoch, compute_fn, prev_val, prev_draft, eq) = {
                let inner = self.read_lock();
                let node = inner.node(id).ok_or(CoreError::Disposed)?;
                match &node.kind {
                    // An overlapping evaluation already committed the current inputs. An effect
                    // that was overtaken must run again all the same: its older run has finished
                    // last, so what it did is what the outside world is left with.
                    SyncNodeKind::Computed(SyncComputedData { val: Some(val), .. })
                        if parent_frame.is_none()
                            && (node.flags & F_CHECK_MASK) == 0
                            && (retries == 0 || (node.flags & F_USER_EFFECT) == 0) =>
                    {
                        return Ok((val.clone(), node.version));
                    }
                    SyncNodeKind::Computed(c) => (
                        node.flags,
                        node.version,
                        inner.write_epoch,
                        Arc::clone(&c.compute_fn),
                        c.val.clone(),
                        c.draft.clone(),
                        c.eq.clone(),
                    ),
                    _ => return Err(CoreError::Disposed),
                }
            };

            // Nested evaluations share the enclosing root's snapshot so diamonds never observe
            // torn reads across concurrent atom writes. A top-level evaluation continues with what
            // the walk that led to it has read, down to the atoms, unless something was written
            // since: looking at all of it again for every level would be quadratic.
            let snap = parent_frame.map_or(walked, |pf| pf.snapshot);
            if parent_frame.is_none() && (retries > 0 || snap.epoch() != start_epoch) {
                snap.reset(start_epoch);
            }

            let this_frame = EvalFrame {
                node: id,
                parent: parent_frame,
                snapshot: snap,
            };
            let recorded = RefCell::new(Recorded::default());
            let cx = SyncEvalContext {
                scope: self,
                frame: Some(&this_frame),
                overlay: None,
                recorded: Some(&recorded),
                publish: Cell::new(None),
            };

            // Mark dirty + error if compute_fn or PartialEq unwinds so downstream subscribers
            // re-propagate and recover on the next upstream write.
            let error_guard = DropGuard::new(id, |id| {
                if let Some(n) = self.lock().node_mut(id) {
                    n.flags |= F_DIRTY | F_ERROR;
                }
            });

            // Run compute closure strictly with ZERO lock held
            let prev_any: Option<&dyn Any> = match &prev_draft {
                Some(draft) => Some(&**draft),
                None => prev_val.as_ref().map(SyncValSlot::as_any),
            };
            let next_val = compute_fn(&cx, prev_any);
            let verdict = cx.publish.get();
            let deps = recorded.into_inner();

            let changed = (pf_flags & F_HAS_VALUE) == 0
                || match (&prev_val, verdict) {
                    (Some(_), Some(publish)) => publish,
                    (Some(pv), None) => !sync_slots_equal(&eq, pv, &next_val),
                    (None, _) => true,
                };
            // Declared before the guard so a value the commit discards is dropped unlocked.
            let mut discarded = None;
            let _ = DropGuard::dismiss(error_guard);

            let mut pending_hooks = Vec::new();
            let mut should_flush = false;
            let mut observers = Vec::new();
            let outcome = {
                let mut inner = self.lock();
                // Optimistic concurrency check: retry if another thread already updated this node
                // OR if any recorded dependency (including transitive unwatched dependencies when
                // a concurrent atom write occurred) mutated or became dirty/pending during eval.
                let node = inner.node(id).ok_or(CoreError::Disposed)?;
                let current_ver = node.version;
                // An unpublished draft does not advance the version, so compare it as well.
                let draft_replaced = verdict.is_some()
                    && match (&node.kind, &prev_draft) {
                        (SyncNodeKind::Computed(c), Some(prev)) => {
                            c.draft.as_ref().is_none_or(|d| !Arc::ptr_eq(d, prev))
                        }
                        (SyncNodeKind::Computed(c), None) => c.draft.is_some(),
                        _ => return Err(CoreError::Disposed),
                    };
                let epoch_changed = inner.write_epoch != snap.epoch();
                let superseded = current_ver != start_ver || draft_replaced;
                if superseded || inner.deps_valid(deps.iter(), epoch_changed).is_none() {
                    if parent_frame.is_some() {
                        // Stay consistent with the parent's snapshot without committing stale data
                        // to the shared arena. The value is reported under a version no node can
                        // hold, so every enclosing evaluation fails its dependency check and the
                        // root retries with a fresh snapshot. Reporting `start_ver` would let the
                        // parent validate this uncommitted value whenever another thread had
                        // already committed the node at that version.
                        Some((next_val, UNCOMMITTED_VERSION))
                    } else if retries + 1 >= MAX_COMPUTE_RETRIES {
                        // Prevent unbounded livelock under sustained write storms or self-mutating
                        // computeds; leave F_DIRTY set so subsequent reads reconcile cleanly.
                        if let Some(n) = inner.node_mut(id) {
                            n.flags |= F_DIRTY;
                        }
                        Some((next_val, current_ver))
                    } else {
                        None
                    }
                } else {
                    inner.replace_computed_deps(id, &deps, &mut pending_hooks);

                    // Promoting a previously-unwatched dynamic dependency via `link_sub_collect`
                    // can discover that its upstream already changed and mark it dirty/pending.
                    if let Some(dep_flags) = inner.deps_valid(deps.iter(), false) {
                        let external = dep_flags & F_EXTERNAL;
                        let proof = if epoch_changed {
                            0
                        } else {
                            inner.proof((pf_flags & F_USER_EFFECT) | external)
                        };
                        let (result_val, result_ver, subs_head) = match inner.node_mut(id) {
                            Some(n) => {
                                n.flags &= !(F_DIRTY | F_PENDING | F_ERROR | F_EXTERNAL);
                                n.flags |= external;
                                if let SyncNodeKind::Computed(c) = &mut n.kind {
                                    c.epoch = proof;
                                }
                                if changed {
                                    n.flags |= F_HAS_VALUE;
                                    n.version += 1;
                                    if let SyncNodeKind::Computed(c) = &mut n.kind {
                                        c.val = Some(next_val.clone());
                                        if verdict.is_some() {
                                            c.draft = None;
                                        }
                                    }
                                    (next_val, n.version, n.subs_head)
                                } else {
                                    let kept = match &mut n.kind {
                                        SyncNodeKind::Computed(c) => {
                                            if verdict.is_some() {
                                                c.draft = Some(next_val.to_sync_val());
                                            }
                                            c.val.clone()
                                        }
                                        _ => None,
                                    };
                                    let kept = match kept {
                                        Some(kept) => {
                                            discarded = Some(next_val);
                                            kept
                                        }
                                        None => next_val,
                                    };
                                    (kept, n.version, None)
                                }
                            }
                            None => return Err(CoreError::Disposed),
                        };

                        if changed {
                            let mut cur = subs_head;
                            while let Some(l_idx) = cur {
                                let (sub_id, nx) = {
                                    let l = inner.link(l_idx);
                                    (l.sub, l.next_sub)
                                };
                                if let Some(sn) = inner.node_mut(sub_id)
                                    && (sn.flags & F_IS_COMPUTED) != 0
                                    && (sn.flags & F_DIRTY) == 0
                                {
                                    let was_clean = (sn.flags & F_PENDING) == 0;
                                    sn.flags = (sn.flags & !F_PENDING) | F_DIRTY;
                                    if was_clean && let Some(ch) = sn.subs_head {
                                        inner.propagate(sub_id, ch, None);
                                    }
                                }
                                cur = nx;
                            }
                            should_flush = inner.claim_flush_for(None);
                        }
                        if !inner.compute_observers.is_empty() {
                            observers.extend(inner.compute_observers.values().cloned());
                        }
                        Some((result_val, result_ver))
                    } else {
                        if let Some(n) = inner.node_mut(id) {
                            n.flags |= F_PENDING;
                            if let SyncNodeKind::Computed(c) = &mut n.kind {
                                c.epoch = 0;
                            }
                        }
                        if parent_frame.is_some() {
                            Some((next_val, UNCOMMITTED_VERSION))
                        } else if retries + 1 >= MAX_COMPUTE_RETRIES {
                            Some((next_val, current_ver))
                        } else {
                            None
                        }
                    }
                }
            };

            drop(discarded);
            if !pending_hooks.is_empty() {
                self.fire_pending_hooks(pending_hooks);
            }
            if should_flush {
                self.flush_scope_claimed();
            }

            if let Some(res) = outcome {
                if !observers.is_empty() {
                    let any_val = res.0.to_sync_val();
                    for observer in observers {
                        observer(id, &any_val, changed, res.1);
                    }
                }
                return Ok(res);
            }

            retries += 1;
            if retries >= 4 {
                thread::yield_now();
            }
        }
    }

    fn pull(
        &self,
        root: NodeId,
        frame: Option<&EvalFrame<'_>>,
    ) -> Result<(SyncValSlot, u64), CoreError> {
        if let Some(f) = frame {
            return self.pull_with_snapshot(root, Some(f), f.snapshot);
        }
        let snap = EvalSnapshot::new(u64::MAX);
        self.pull_with_snapshot(root, None, &snap)
    }

    fn pull_with_snapshot(
        &self,
        root: NodeId,
        frame: Option<&EvalFrame<'_>>,
        snapshot: &EvalSnapshot,
    ) -> Result<(SyncValSlot, u64), CoreError> {
        enum DepAction {
            Changed,
            NeedPull(NodeId, u64, usize),
            AllClean,
        }

        if let Some(hit) = snapshot.get(root) {
            return Ok(hit);
        }

        let mut attempts = 0usize;
        loop {
            let (is_dirty, start_epoch, deps_snapshot) = {
                let inner = self.read_lock();
                if frame.is_none() && snapshot.epoch() == u64::MAX {
                    snapshot.epoch.set(inner.write_epoch);
                }
                let node = inner.node(root).ok_or(CoreError::Disposed)?;
                match &node.kind {
                    SyncNodeKind::Atom(a) => {
                        let res = if let Some(poll) = inner.unwatched_poller(root) {
                            drop(inner);
                            poll();
                            let inner2 = self.read_lock();
                            let n2 = inner2.node(root).ok_or(CoreError::Disposed)?;
                            let SyncNodeKind::Atom(a2) = &n2.kind else {
                                return Err(CoreError::TypeMismatch);
                            };
                            (a2.val.clone(), n2.version)
                        } else {
                            let value = (a.val.clone(), node.version);
                            drop(inner);
                            value
                        };
                        snapshot.insert(root, res.0.clone(), res.1);
                        return Ok(res);
                    }
                    SyncNodeKind::Computed(c) => {
                        if (node.flags & F_CHECK_MASK) == 0
                            && inner.write_epoch == snapshot.epoch()
                            && let Some(val) = &c.val
                        {
                            let res = (val.clone(), node.version);
                            drop(inner);
                            snapshot.insert(root, res.0.clone(), res.1);
                            return Ok(res);
                        }
                        if (node.flags & F_DIRTY) != 0 {
                            (true, inner.write_epoch, Vec::new())
                        } else {
                            let mut out = Vec::new();
                            let mut cur = c.deps;
                            while let Some(l_idx) = cur {
                                let l = inner.link(l_idx);
                                out.push((l.dep, l.ver));
                                cur = l.next_dep;
                            }
                            (false, inner.write_epoch, out)
                        }
                    }
                    SyncNodeKind::Effect(_) => return Err(CoreError::Disposed),
                }
            };

            // Writers can invalidate every validation pass, so fall back to the bounded recompute.
            if is_dirty || attempts >= MAX_COMPUTE_RETRIES {
                let res = self.update_computed(root, frame, snapshot)?;
                snapshot.insert(root, res.0.clone(), res.1);
                return Ok(res);
            }

            let mut any_changed = false;
            let mut dep_idx = 0usize;
            while dep_idx < deps_snapshot.len() {
                let action = {
                    let inner = self.read_lock();
                    let snap_epoch = snapshot.epoch();
                    let mut act = DepAction::AllClean;
                    while dep_idx < deps_snapshot.len() {
                        let (dep, lv) = deps_snapshot[dep_idx];
                        if let Some((_, memo_ver)) = snapshot.get(dep) {
                            if memo_ver != lv {
                                act = DepAction::Changed;
                                break;
                            }
                            dep_idx += 1;
                            continue;
                        }
                        match inner.node(dep) {
                            None => {
                                act = DepAction::Changed;
                                break;
                            }
                            Some(dn) => match &dn.kind {
                                SyncNodeKind::Atom(_) if inner.unwatched_poller(dep).is_some() => {
                                    act = DepAction::NeedPull(dep, lv, dep_idx + 1);
                                    break;
                                }
                                SyncNodeKind::Atom(a) => {
                                    let dep_ver = dn.version;
                                    snapshot.insert(dep, a.val.clone(), dep_ver);
                                    if dep_ver != lv {
                                        act = DepAction::Changed;
                                        break;
                                    }
                                    dep_idx += 1;
                                }
                                SyncNodeKind::Computed(c) => {
                                    if (dn.flags & F_CHECK_MASK) == 0
                                        && inner.write_epoch == snap_epoch
                                        && let Some(val) = &c.val
                                    {
                                        let dep_ver = dn.version;
                                        snapshot.insert(dep, val.clone(), dep_ver);
                                        if dep_ver != lv {
                                            act = DepAction::Changed;
                                            break;
                                        }
                                        dep_idx += 1;
                                    } else if dn.version != lv {
                                        act = DepAction::Changed;
                                        break;
                                    } else {
                                        act = DepAction::NeedPull(dep, lv, dep_idx + 1);
                                        break;
                                    }
                                }
                                SyncNodeKind::Effect(_) => {
                                    act = DepAction::Changed;
                                    break;
                                }
                            },
                        }
                    }
                    act
                };
                match action {
                    DepAction::AllClean => break,
                    DepAction::Changed => {
                        any_changed = true;
                        break;
                    }
                    DepAction::NeedPull(dep, lv, next_idx) => {
                        let (_, new_ver) = self.pull_with_snapshot(dep, frame, snapshot)?;
                        if new_ver != lv {
                            any_changed = true;
                            break;
                        }
                        dep_idx = next_idx;
                    }
                }
            }

            if any_changed {
                let res = self.update_computed(root, frame, snapshot)?;
                snapshot.insert(root, res.0.clone(), res.1);
                return Ok(res);
            }

            attempts += 1;
            if attempts >= 4 {
                thread::yield_now();
            }

            // Re-validate atomically under the write lock before clearing `F_PENDING` so we never
            // erase a concurrent writer's dirty/pending invalidation.
            {
                let mut inner = self.lock();
                let (root_flags, cur_deps, cur_val, cur_ver) = {
                    let node = inner.node(root).ok_or(CoreError::Disposed)?;
                    match &node.kind {
                        SyncNodeKind::Computed(c) => {
                            (node.flags, c.deps, c.val.clone(), node.version)
                        }
                        _ => return Err(CoreError::Disposed),
                    }
                };

                if (root_flags & F_DIRTY) != 0 {
                    if frame.is_some() {
                        drop(inner);
                        let res = self.update_computed(root, frame, snapshot)?;
                        snapshot.insert(root, res.0.clone(), res.1);
                        return Ok(res);
                    }
                    let next_epoch = inner.write_epoch;
                    drop(inner);
                    snapshot.reset(next_epoch);
                    continue;
                }

                let epoch_changed = inner.write_epoch != start_epoch;
                if cur_val.is_some()
                    && let Some(dep_flags) = inner.links_valid(cur_deps, epoch_changed)
                {
                    // It did not run again, but may reach an external atom by now.
                    let external = dep_flags & F_EXTERNAL;
                    let same_epoch = !epoch_changed && start_epoch == snapshot.epoch();
                    let proof = same_epoch.then(|| inner.proof(root_flags | external));
                    if let Some(n) = inner.node_mut(root) {
                        n.flags = (n.flags & !F_PENDING) | external;
                        if let (Some(proof), SyncNodeKind::Computed(c)) = (proof, &mut n.kind) {
                            c.epoch = proof;
                        }
                    }
                    if let Some(val) = cur_val {
                        drop(inner);
                        snapshot.insert(root, val.clone(), cur_ver);
                        return Ok((val, cur_ver));
                    }
                }

                if frame.is_some()
                    && let Some(val) = cur_val
                {
                    // All deps matched `snapshot`, so `val` is consistent with the enclosing
                    // evaluation's snapshot; keep `F_PENDING` intact so the top-level retry
                    // reconciles cleanly.
                    drop(inner);
                    snapshot.insert(root, val.clone(), cur_ver);
                    return Ok((val, cur_ver));
                }

                let next_epoch = inner.write_epoch;
                drop(inner);
                snapshot.reset(next_epoch);
            }
        }
    }

    fn drain_once(&self, phase: &Cell<ErrorSource>, count: &Cell<usize>) {
        loop {
            enum Work {
                Done,
                Skip,
                Invoke(SyncEffectFn, SyncValSlot),
                PullAndRun(NodeId, u32, NodeId, u16),
            }

            phase.set(ErrorSource::Effect);
            let work = {
                let mut inner = self.lock();
                let Some(eff_id) = inner.qh else {
                    return;
                };
                let next_idx = inner.node_mut(eff_id).and_then(|n| match &mut n.kind {
                    SyncNodeKind::Effect(ef) => ef.next_queued.take(),
                    _ => None,
                });
                let next_id = next_idx.and_then(|idx| {
                    let slot = inner.nodes.get(idx as usize)?;
                    Some(NodeId {
                        scope_id: inner.scope_id,
                        index: idx,
                        generation: slot.generation,
                    })
                });
                inner.qh = next_id;
                if next_id.is_none() {
                    inner.qt = None;
                }

                let (disposed, link_idx) = match inner.node_mut(eff_id) {
                    Some(n) => {
                        n.flags &= !F_QUEUED;
                        let disp = (n.flags & F_DISPOSED) != 0;
                        let li = match &n.kind {
                            SyncNodeKind::Effect(ef) => ef.dep_link,
                            _ => None,
                        };
                        (disp, li)
                    }
                    None => (true, None),
                };

                if disposed {
                    if let Some(slot) = inner.nodes.get_mut(eff_id.index as usize)
                        && slot.generation == eff_id.generation
                        && slot.node.is_some()
                    {
                        let retired = slot.node.take();
                        slot.generation = slot.generation.wrapping_add(1).max(1);
                        inner.free_nodes.push(eff_id.index);
                        drop(inner);
                        drop(retired);
                    }
                    Work::Skip
                } else if let Some(li) = link_idx {
                    if inner.links[li as usize].is_some() {
                        let (target, lv) = {
                            let l = inner.link(li);
                            (l.dep, l.ver)
                        };
                        let live_flags = inner.node(target).map(|n| n.flags);
                        let target_flags = live_flags.unwrap_or(0);
                        if live_flags.is_none() {
                            // The signal was disposed, so nothing can notify this again.
                            let retired = inner.retire_effect(eff_id, &mut Vec::new());
                            drop(inner);
                            drop(retired);
                            Work::Skip
                        } else if (target_flags & (F_DIRTY | F_PENDING)) != 0 {
                            Work::PullAndRun(eff_id, li, target, target_flags)
                        } else {
                            let target_info = inner.node(target).and_then(|tn| {
                                if tn.version == lv {
                                    return None;
                                }
                                let val = match &tn.kind {
                                    SyncNodeKind::Atom(a) => a.val.clone(),
                                    SyncNodeKind::Computed(c) => c.val.clone()?,
                                    SyncNodeKind::Effect(_) => return None,
                                };
                                Some((tn.version, val))
                            });
                            if let Some((tv, val)) = target_info {
                                let listener = match &inner.node(eff_id).expect("alive").kind {
                                    SyncNodeKind::Effect(ef) => {
                                        ef.listener.as_ref().map(Arc::clone)
                                    }
                                    _ => return,
                                };
                                if let Some(listener) = listener {
                                    inner.link_mut(li).ver = tv;
                                    Work::Invoke(listener, val)
                                } else {
                                    Work::Skip
                                }
                            } else {
                                Work::Skip
                            }
                        }
                    } else {
                        Work::Skip
                    }
                } else {
                    Work::Done
                }
            };

            match work {
                Work::Done => return,
                Work::Skip => {}
                Work::Invoke(listener, val) => {
                    phase.set(ErrorSource::Effect);
                    count.update(|n| n + 1);
                    listener(val.as_any());
                }
                Work::PullAndRun(eff_id, link_idx, target, mut target_flags) => {
                    let mut pull_attempts = 0_usize;
                    let invoke = loop {
                        let is_user_eff = (target_flags & F_USER_EFFECT) != 0;
                        let err_source = if is_user_eff {
                            ErrorSource::Effect
                        } else {
                            ErrorSource::Compute
                        };
                        if (target_flags & (F_DIRTY | F_PENDING)) != 0 {
                            phase.set(err_source);
                            if let Err(err) = self.pull(target, None) {
                                phase.set(ErrorSource::Effect);
                                let msg = match err {
                                    CoreError::Cycle => "cycle",
                                    CoreError::Disposed => "disposed",
                                    CoreError::TypeMismatch => "type_mismatch",
                                };
                                drop(std::panic::catch_unwind(core::panic::AssertUnwindSafe(
                                    || {
                                        self.notify_error(msg, err_source);
                                    },
                                )));
                                break None;
                            }
                            phase.set(ErrorSource::Effect);
                        }

                        let mut inner = self.lock();
                        let disposed = inner
                            .node(eff_id)
                            .is_none_or(|n| (n.flags & F_DISPOSED) != 0);
                        if disposed || inner.links[link_idx as usize].is_none() {
                            break None;
                        }

                        let next_flags = inner.node(target).map_or(0, |n| n.flags);
                        if (next_flags & (F_DIRTY | F_PENDING)) != 0 {
                            pull_attempts += 1;
                            if pull_attempts >= MAX_COMPUTE_RETRIES {
                                drop(inner);
                                drop(std::panic::catch_unwind(core::panic::AssertUnwindSafe(
                                    || {
                                        self.notify_error("max_compute_retries", err_source);
                                    },
                                )));
                                break None;
                            }
                            target_flags = next_flags;
                            drop(inner);
                            continue;
                        }

                        let lv = inner.link(link_idx).ver;
                        let target_info = inner.node(target).and_then(|tn| {
                            if tn.version == lv {
                                return None;
                            }
                            let val = match &tn.kind {
                                SyncNodeKind::Atom(a) => a.val.clone(),
                                SyncNodeKind::Computed(c) => c.val.clone()?,
                                SyncNodeKind::Effect(_) => return None,
                            };
                            Some((tn.version, val))
                        });
                        if let Some((tv, val)) = target_info {
                            let listener = match &inner.node(eff_id).expect("alive").kind {
                                SyncNodeKind::Effect(ef) => ef.listener.as_ref().map(Arc::clone),
                                _ => return,
                            };
                            if let Some(listener) = listener {
                                inner.link_mut(link_idx).ver = tv;
                                break Some((listener, val));
                            }
                        }
                        break None;
                    };
                    if let Some((listener, val)) = invoke {
                        phase.set(ErrorSource::Effect);
                        count.update(|n| n + 1);
                        listener(val.as_any());
                    }
                }
            }
        }
    }

    fn flush_scope_claimed(&self) {
        let scheduled = {
            let mut inner = self.lock();
            if let Some(sched) = inner.scheduler.clone() {
                inner.flushing = false;
                if inner.sched_pending {
                    return;
                }
                inner.sched_pending = true;
                Some(sched)
            } else {
                None
            }
        };
        if let Some(sched) = scheduled {
            let weak = self.downgrade();
            sched(Box::new(move || {
                if let Some(sc) = weak.upgrade() {
                    sc.flush();
                }
            }));
            return;
        }
        self.flush_scope_now();
    }

    fn flush_scope_now(&self) {
        let guard = DropGuard::new(self, |scope| {
            scope.lock().flushing = false;
        });
        let phase = Cell::new(ErrorSource::Effect);
        let count = Cell::new(0);
        let mut first_panic: Option<Box<dyn Any + Send>> = None;
        loop {
            let res = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
                run_callback(|| self.drain_once(&phase, &count));
            }));
            if let Err(payload) = res {
                let source = phase.replace(ErrorSource::Effect);
                let msg = payload
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("panic");
                drop(std::panic::catch_unwind(core::panic::AssertUnwindSafe(
                    || {
                        self.notify_error(msg, source);
                    },
                )));
                if first_panic.is_none() {
                    first_panic = Some(payload);
                }
            }
            // Atomically observe an empty queue and release `flushing` under the same lock
            // acquisition so concurrent `set()` calls can never strand queued effects or enter
            // `drain_once` concurrently.
            let mut inner = self.lock();
            if inner.qh.is_none() {
                inner.flushing = false;
                let observers: Vec<_> = inner.flush_observers.values().cloned().collect();
                drop(inner);
                let _ = DropGuard::dismiss(guard);
                for observer in observers {
                    run_callback(|| observer(count.get()));
                }
                break;
            }
        }
        // A caller that is already unwinding keeps its own panic; this one was reported above.
        if let Some(payload) = first_panic
            && !thread::panicking()
        {
            std::panic::resume_unwind(payload);
        }
    }
}
