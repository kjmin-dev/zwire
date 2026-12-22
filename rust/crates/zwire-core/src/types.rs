use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::sync::atomic::{AtomicUsize, Ordering};

// Only identity allocation is shared. All graph state belongs to its scope.
pub(crate) fn next_scope_id() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .expect("zwire: scope identifiers exhausted")
}

/// Generational arena identifier for a reactive node inside a [`crate::Scope`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId {
    pub(crate) scope_id: usize,
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

impl NodeId {
    /// Raw arena slot index (for diagnostics / hashing).
    #[inline]
    pub const fn index(self) -> u32 {
        self.index
    }

    /// Generational counter preventing stale handle aliasing.
    #[inline]
    pub const fn generation(self) -> u32 {
        self.generation
    }
}

/// Generational arena identifier for a reactive owner inside a [`crate::Scope`] or `SyncScope`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnerId {
    pub(crate) scope_id: usize,
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

impl OwnerId {
    /// Raw arena slot index (for diagnostics / hashing).
    #[inline]
    pub const fn index(self) -> u32 {
        self.index
    }

    /// Generational counter preventing stale owner handle aliasing.
    #[inline]
    pub const fn generation(self) -> u32 {
        self.generation
    }
}

/// Configuration options for [`crate::Scope::watch`] and `SyncScope::watch`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WatchOptions {
    /// When `true`, invokes the callback immediately upon registration with `(None, &current)`.
    pub immediate: bool,
}

/// Execution mode of a reactive scope.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ScopeMode {
    /// Normal interactive mode: subscriptions fire and watchers are active.
    #[default]
    Client,
    /// Server-side / isolated snapshot mode: subscriptions are no-ops and watchers never attach.
    Ssr,
}

/// Source category reported to instrumentation error hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorSource {
    /// Error during computed evaluation.
    Compute,
    /// Error during subscriber notification.
    Effect,
    /// Error during flush hook execution.
    FlushHook,
}

/// Reactive node kind returned by [`crate::Scope::inspect_graph`] and `SyncScope::inspect_graph`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphNodeKind {
    /// Writable reactive atom.
    Atom,
    /// Lazy derived computation.
    Computed,
    /// User-created reactive effect.
    Effect,
    /// Active signal subscription.
    Subscription,
}

/// Current evaluation state of a node in a graph snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphNodeState {
    /// Up-to-date and clean.
    Clean,
    /// Upstream dependency may have changed; verification pending.
    Pending,
    /// Known stale and needs recomputation on next read.
    Dirty,
    /// Last evaluation failed with an error.
    Error,
    /// Node has been disposed.
    Disposed,
}

/// Snapshot metadata for a live node returned by [`crate::Scope::inspect_graph`] or
/// `SyncScope::inspect_graph`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeInfo {
    /// Generational arena identifier for this node.
    pub id: NodeId,
    /// Reactive node kind.
    pub kind: GraphNodeKind,
    /// Optional developer-supplied label.
    pub label: Option<String>,
    /// Current reactive state.
    pub state: GraphNodeState,
    /// Current monotonic version counter.
    pub version: u64,
    /// Upstream dependency node identifiers.
    pub dependencies: Vec<NodeId>,
    /// Downstream subscriber node identifiers.
    pub subscribers: Vec<NodeId>,
    /// Ordered optimistic layer sequence numbers active on this atom.
    pub optimistic_layers: Vec<u64>,
}

/// Errors returned by fallible signal reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreError {
    /// A dependency cycle was detected while evaluating a computed signal.
    Cycle,
    /// The referenced signal handle has been disposed or belongs to another scope.
    Disposed,
    /// The runtime type stored in the slot did not match the handle type.
    TypeMismatch,
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cycle => write!(f, "zwire: dependency cycle detected"),
            Self::Disposed => write!(f, "zwire: signal handle is disposed or invalid"),
            Self::TypeMismatch => write!(f, "zwire: signal type mismatch"),
        }
    }
}

impl core::error::Error for CoreError {}

/// Lightweight scope-bound `Copy` handle to a writable reactive atom.
pub struct Atom<T: 'static> {
    pub(crate) id: NodeId,
    _marker: PhantomData<fn() -> T>,
}

impl<T: 'static> Atom<T> {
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

    /// Upcasts this atom handle into a read-only [`Signal<T>`].
    #[inline]
    pub const fn as_signal(self) -> Signal<T> {
        Signal::from_id(self.id)
    }
}

impl<T: 'static> Copy for Atom<T> {}
impl<T: 'static> Clone for Atom<T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}
impl<T: 'static> PartialEq for Atom<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T: 'static> Eq for Atom<T> {}
impl<T: 'static> core::hash::Hash for Atom<T> {
    #[inline]
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl<T: 'static> fmt::Debug for Atom<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Atom").field("id", &self.id).finish()
    }
}

/// Lightweight scope-bound `Copy` handle to a lazy derived reactive computation.
pub struct Computed<T: 'static> {
    pub(crate) id: NodeId,
    _marker: PhantomData<fn() -> T>,
}

impl<T: 'static> Computed<T> {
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

    /// Upcasts this computed handle into a read-only [`Signal<T>`].
    #[inline]
    pub const fn as_signal(self) -> Signal<T> {
        Signal::from_id(self.id)
    }
}

impl<T: 'static> Copy for Computed<T> {}
impl<T: 'static> Clone for Computed<T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}
impl<T: 'static> PartialEq for Computed<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T: 'static> Eq for Computed<T> {}
impl<T: 'static> core::hash::Hash for Computed<T> {
    #[inline]
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl<T: 'static> fmt::Debug for Computed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Computed").field("id", &self.id).finish()
    }
}

/// Unified read-only scope-bound `Copy` handle accepted by `get`, `with`, and `subscribe`.
///
/// Both [`Atom<T>`] and [`Computed<T>`] convert into `Signal<T>` via `From`.
pub struct Signal<T: 'static> {
    pub(crate) id: NodeId,
    _marker: PhantomData<fn() -> T>,
}

impl<T: 'static> Signal<T> {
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

impl<T: 'static> Copy for Signal<T> {}
impl<T: 'static> Clone for Signal<T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}
impl<T: 'static> PartialEq for Signal<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T: 'static> Eq for Signal<T> {}
impl<T: 'static> core::hash::Hash for Signal<T> {
    #[inline]
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl<T: 'static> fmt::Debug for Signal<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Signal").field("id", &self.id).finish()
    }
}

impl<T: 'static> From<Atom<T>> for Signal<T> {
    #[inline]
    fn from(a: Atom<T>) -> Self {
        a.as_signal()
    }
}

impl<T: 'static> From<Computed<T>> for Signal<T> {
    #[inline]
    fn from(c: Computed<T>) -> Self {
        c.as_signal()
    }
}

/// Optional cleanup closure returned from an `on_watched` hook.
pub type CleanupFn = Box<dyn FnOnce()>;

pub(crate) type WatchedCallback = Rc<dyn Fn() -> Option<CleanupFn>>;
pub(crate) type UnwatchedCallback = Rc<dyn Fn()>;
pub(crate) type TypedEqFn<T> = Rc<dyn Fn(&T, &T) -> bool>;

/// Configuration options for creating an [`Atom<T>`].
pub struct AtomOptions<T: 'static> {
    pub(crate) equals: Option<TypedEqFn<T>>,
    pub(crate) key: Option<String>,
    pub(crate) label: Option<String>,
    pub(crate) on_watched: Option<WatchedCallback>,
    pub(crate) on_unwatched: Option<UnwatchedCallback>,
}

impl<T: 'static> fmt::Debug for AtomOptions<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AtomOptions")
            .field("has_equals", &self.equals.is_some())
            .field("key", &self.key)
            .field("label", &self.label)
            .field("has_on_watched", &self.on_watched.is_some())
            .field("has_on_unwatched", &self.on_unwatched.is_some())
            .finish()
    }
}

impl<T: 'static> Default for AtomOptions<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: 'static> AtomOptions<T> {
    /// Creates default atom options.
    pub fn new() -> Self {
        Self {
            equals: None,
            key: None,
            label: None,
            on_watched: None,
            on_unwatched: None,
        }
    }

    /// Sets a custom equality comparator used to suppress redundant notifications.
    pub fn equals<F>(mut self, eq: F) -> Self
    where
        F: Fn(&T, &T) -> bool + 'static,
    {
        self.equals = Some(Rc::new(eq));
        self
    }

    /// Registers this atom under a string key for hydration and sync protocols.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Sets an optional developer label reported by [`crate::Scope::inspect_graph`].
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Registers a lifecycle hook invoked when subscriber count transitions `0 -> 1`.
    pub fn on_watched<F>(mut self, hook: F) -> Self
    where
        F: Fn() -> Option<CleanupFn> + 'static,
    {
        self.on_watched = Some(Rc::new(hook));
        self
    }

    /// Registers a lifecycle hook invoked when subscriber count transitions `1 -> 0`.
    pub fn on_unwatched<F>(mut self, hook: F) -> Self
    where
        F: Fn() + 'static,
    {
        self.on_unwatched = Some(Rc::new(hook));
        self
    }
}

/// Configuration options for creating a [`Computed<T>`].
pub struct ComputedOptions<T: 'static> {
    pub(crate) equals: Option<TypedEqFn<T>>,
    pub(crate) label: Option<String>,
    pub(crate) on_watched: Option<WatchedCallback>,
    pub(crate) on_unwatched: Option<UnwatchedCallback>,
}

impl<T: 'static> fmt::Debug for ComputedOptions<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputedOptions")
            .field("has_equals", &self.equals.is_some())
            .field("label", &self.label)
            .field("has_on_watched", &self.on_watched.is_some())
            .field("has_on_unwatched", &self.on_unwatched.is_some())
            .finish()
    }
}

impl<T: 'static> Default for ComputedOptions<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: 'static> ComputedOptions<T> {
    /// Creates default computed options.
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
        F: Fn(&T, &T) -> bool + 'static,
    {
        self.equals = Some(Rc::new(eq));
        self
    }

    /// Sets an optional developer label reported by [`crate::Scope::inspect_graph`].
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Registers a lifecycle hook invoked when subscriber count transitions `0 -> 1`.
    pub fn on_watched<F>(mut self, hook: F) -> Self
    where
        F: Fn() -> Option<CleanupFn> + 'static,
    {
        self.on_watched = Some(Rc::new(hook));
        self
    }

    /// Registers a lifecycle hook invoked when subscriber count transitions `1 -> 0`.
    pub fn on_unwatched<F>(mut self, hook: F) -> Self
    where
        F: Fn() + 'static,
    {
        self.on_unwatched = Some(Rc::new(hook));
        self
    }
}

/// RAII subscription handle that automatically unsubscribes when dropped.
///
/// Call [`Self::unsubscribe`] to tear down early, or [`Self::detach`] to leave the
/// subscription active for the lifetime of the scope.
#[must_use = "dropping a Subscription immediately unsubscribes; bind it or call `.detach()`"]
pub struct Subscription {
    cancel: Option<Box<dyn FnOnce()>>,
    /// Backing node, if cancelling does nothing once that node is gone.
    node: Option<NodeId>,
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription")
            .field("active", &self.cancel.is_some())
            .field("node", &self.node)
            .finish()
    }
}

impl Subscription {
    pub(crate) const fn is_active(&self) -> bool {
        self.cancel.is_some()
    }

    pub(crate) fn new(cancel: Box<dyn FnOnce()>) -> Self {
        Self {
            cancel: Some(cancel),
            node: None,
        }
    }

    pub(crate) fn for_node(node: NodeId, cancel: Box<dyn FnOnce()>) -> Self {
        Self {
            cancel: Some(cancel),
            node: Some(node),
        }
    }

    pub(crate) fn noop() -> Self {
        Self {
            cancel: None,
            node: None,
        }
    }

    pub(crate) const fn node(&self) -> Option<NodeId> {
        self.node
    }

    /// Immediately cancels this subscription (idempotent).
    pub fn unsubscribe(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel();
        }
    }

    /// Consumes this guard without unsubscribing, keeping the listener active until the scope is
    /// dropped.
    pub fn detach(mut self) {
        self.cancel = None;
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.unsubscribe();
    }
}

/// RAII guard returned when registering lifecycle or instrumentation hooks.
#[must_use = "dropping a HookGuard immediately unregisters the hook; bind it or call `.detach()`"]
pub struct HookGuard {
    cancel: Option<Box<dyn FnOnce()>>,
}

impl fmt::Debug for HookGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HookGuard")
            .field("active", &self.cancel.is_some())
            .finish()
    }
}

impl HookGuard {
    /// Constructs a new guard from a cleanup closure (used by companion crates).
    pub fn from_cancel(cancel: Box<dyn FnOnce()>) -> Self {
        Self {
            cancel: Some(cancel),
        }
    }

    /// Unregisters the hook immediately (idempotent).
    pub fn unregister(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel();
        }
    }

    /// Keeps the hook registered for the lifetime of the scope.
    pub fn detach(mut self) {
        self.cancel = None;
    }
}

impl Drop for HookGuard {
    fn drop(&mut self) {
        self.unregister();
    }
}
