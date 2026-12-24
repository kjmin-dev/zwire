//! Snapshot preparation runs user code unlocked. Publication validates every observed
//! generation and revision under the arena lock before installing any value.
use super::{
    Arc, BTreeMap, CoreError, NodeId, SyncEqFn, SyncHookGuard, SyncNodeKind, SyncScope, SyncVal,
    SyncValSlot, TypeId, Vec, sync_values_equal, thread,
};
use alloc::boxed::Box;
use alloc::string::String;
use core::{
    any::Any,
    cell::{Cell, RefCell},
    fmt,
    mem::DropGuard,
    panic::AssertUnwindSafe,
    sync::atomic::{AtomicU64, Ordering},
};
use std::panic::catch_unwind;
use std::thread::ThreadId;

use crate::callbacks::run_callback;
use crate::panics::CallbackPanics;

pub(super) type ComputeObserver = Arc<dyn Fn(NodeId, &SyncVal, bool, u64) + Send + Sync>;
pub(super) type FlushObserver = Arc<dyn Fn(usize) + Send + Sync>;
type Transform = Arc<dyn Fn(&SyncVal) -> SyncVal + Send + Sync>;
pub(super) type BaseObserver = Arc<dyn Fn(&SyncCommitEvent) + Send + Sync>;

pub(super) struct SyncOverlay {
    base: SyncVal,
    version: u64,
    intents: Vec<(u64, Transform)>,
}

impl SyncOverlay {
    pub(super) fn layer_ids(&self) -> Vec<u64> {
        self.intents.iter().map(|(id, _)| *id).collect()
    }
}

/// Immutable, generation-checked atom snapshot used by sync companions.
#[derive(Clone)]
pub struct SyncAtomSnapshot {
    id: NodeId,
    effective: SyncVal,
    version: u64,
    base_ver: u64,
    overlay: Option<Arc<SyncOverlay>>,
    eq: SyncEqFn,
}

impl fmt::Debug for SyncAtomSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncAtomSnapshot")
            .field("id", &self.id)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// Keeps the closure of a computed alive, and with it the internal atoms the closure owns.
#[derive(Clone)]
pub struct SyncComputeGuard(
    #[expect(dead_code, reason = "held for its drop")] super::SyncComputeFn,
);

impl fmt::Debug for SyncComputeGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncComputeGuard").finish_non_exhaustive()
    }
}

/// Read-set entry captured for an atomic verified commit.
#[derive(Debug, Clone, Copy)]
pub struct SyncReadVersion {
    id: NodeId,
    version: u64,
    effective: bool,
}

/// Proposed atom change, prepared against an immutable snapshot outside the mutex.
#[derive(Debug)]
pub struct SyncAtomChange {
    original: SyncAtomSnapshot,
    effective: SyncVal,
    committed: Option<SyncVal>,
    overlay: Option<Arc<SyncOverlay>>,
    changed: bool,
}

impl fmt::Debug for SyncOverlay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncOverlay")
            .field("version", &self.version)
            .field("intents", &self.intents.len())
            .finish_non_exhaustive()
    }
}

/// A committed base write. Optimistic-only changes never produce these events.
#[derive(Debug)]
pub struct SyncCommitEvent {
    /// Generational atom handle.
    pub target: NodeId,
    /// Previous committed base value.
    pub previous: SyncVal,
    /// New committed base value.
    pub next: SyncVal,
    /// New base version.
    pub version: u64,
    /// True for hydration or remote transport writes.
    pub remote: bool,
}

impl SyncAtomChange {
    /// Commit event for a staged base replacement, if the change carries one.
    fn commit_event(&self, remote: bool) -> Option<SyncCommitEvent> {
        self.committed.as_ref().map(|next| SyncCommitEvent {
            target: self.original.id,
            previous: Arc::clone(self.original.committed()),
            next: Arc::clone(next),
            version: self.original.base_version() + 1,
            remote,
        })
    }
}

impl super::SyncScopeInner {
    /// Installs a change whose snapshot was validated under the same lock and propagates it.
    fn apply_atom_change(&mut self, c: &SyncAtomChange) {
        let id = c.original.id;
        let n = self.node_mut(id).expect("validated atom");
        let SyncNodeKind::Atom(a) = &mut n.kind else {
            unreachable!("validated atom")
        };
        a.overlay.clone_from(&c.overlay);
        if c.committed.is_some() {
            a.base_ver += 1;
        }
        if c.changed {
            a.val = SyncValSlot::from_sync_val(Arc::clone(&c.effective));
            n.version += 1;
            let head = n.subs_head;
            self.write_epoch += 1;
            if let Some(head) = head {
                self.propagate(id, head, None);
            }
        }
    }
}

impl SyncAtomSnapshot {
    /// Whether the live atom is still exactly the state this snapshot captured.
    fn matches(&self, version: u64, atom: &super::SyncAtomData) -> bool {
        version == self.version
            && atom.base_ver == self.base_ver
            && match (&atom.overlay, &self.overlay) {
                (None, None) => true,
                (Some(l), Some(r)) => Arc::ptr_eq(l, r),
                _ => false,
            }
    }

    /// Committed value before optimistically transforming the atom.
    pub fn committed(&self) -> &SyncVal {
        self.overlay.as_ref().map_or(&self.effective, |o| &o.base)
    }

    /// Current visible value.
    pub const fn effective(&self) -> &SyncVal {
        &self.effective
    }

    /// Monotonic committed version, excluding optimistic-only changes.
    pub const fn base_version(&self) -> u64 {
        self.base_ver
    }

    /// Captures either the committed or visible version for an STM read set.
    pub const fn read_version(&self, effective: bool) -> SyncReadVersion {
        SyncReadVersion {
            id: self.id,
            effective,
            version: if effective {
                self.version
            } else {
                self.base_version()
            },
        }
    }

    /// Stages a replacement of the committed value. Replays active optimistic intents.
    pub fn with_base(self, next: SyncVal) -> Result<SyncAtomChange, CoreError> {
        self.prepare::<false>(Some(next), None, None, &mut None)
    }

    /// Stages a pure optimistic transformer ordered by layer creation token.
    pub fn with_intent(
        self,
        seq: u64,
        f: impl Fn(&SyncVal) -> SyncVal + Send + Sync + 'static,
    ) -> Result<SyncAtomChange, CoreError> {
        self.prepare::<false>(None, Some((seq, Arc::new(f))), None, &mut None)
    }

    /// Removes one layer, optionally installing an authoritative committed value.
    pub fn without_layer(
        self,
        seq: u64,
        base: Option<SyncVal>,
    ) -> Result<SyncAtomChange, CoreError> {
        self.prepare::<false>(base, None, Some(seq), &mut None)
    }

    /// Prepares removal during rollback. A panicking sibling transform stays registered
    /// for future writes and is skipped for this fold. The first panic is returned to
    /// the caller for propagation after every affected atom has been repaired.
    pub fn rollback_layer(
        self,
        seq: u64,
        panic: &mut Option<Box<dyn Any + Send>>,
    ) -> Result<Option<SyncAtomChange>, CoreError> {
        if !self
            .overlay
            .as_ref()
            .is_some_and(|o| o.intents.iter().any(|(s, _)| *s == seq))
        {
            return Ok(None);
        }
        self.prepare::<true>(None, None, Some(seq), panic).map(Some)
    }

    fn prepare<const RECOVER: bool>(
        self,
        base: Option<SyncVal>,
        insert: Option<(u64, Transform)>,
        remove: Option<u64>,
        panic: &mut Option<Box<dyn Any + Send>>,
    ) -> Result<SyncAtomChange, CoreError> {
        if base
            .as_ref()
            .is_some_and(|next| (**next).type_id() != (**self.committed()).type_id())
        {
            return Err(CoreError::TypeMismatch);
        }
        let committed = base.filter(|next| !sync_values_equal(&self.eq, self.committed(), next));
        if committed.is_none() && insert.is_none() && remove.is_none() {
            return Ok(SyncAtomChange {
                effective: Arc::clone(self.effective()),
                overlay: self.overlay.clone(),
                original: self,
                committed: None,
                changed: false,
            });
        }
        let new_base = committed.as_ref().unwrap_or_else(|| self.committed());
        let (overlay, effective) = if self.overlay.is_some() || insert.is_some() {
            let mut intents = self
                .overlay
                .as_ref()
                .map_or_else(Vec::new, |o| o.intents.clone());
            if let Some(seq) = remove {
                intents.retain(|(s, _)| *s != seq);
            }
            if let Some((seq, f)) = insert {
                let at = intents.partition_point(|(s, _)| *s <= seq);
                intents.insert(at, (seq, f));
            }
            let value = intents.iter().fold(Arc::clone(new_base), |prev, (_, f)| {
                if RECOVER {
                    match catch_unwind(AssertUnwindSafe(|| f(&prev))) {
                        Ok(next) => next,
                        Err(payload) => {
                            panic.get_or_insert(payload);
                            prev
                        }
                    }
                } else {
                    f(&prev)
                }
            });
            if (*value).type_id() != (**new_base).type_id() {
                return Err(CoreError::TypeMismatch);
            }
            if intents.is_empty() {
                (None, value)
            } else {
                let overlay = Arc::new(SyncOverlay {
                    base: Arc::clone(new_base),
                    version: self.base_version() + u64::from(committed.is_some()),
                    intents,
                });
                (Some(overlay), value)
            }
        } else {
            (None, Arc::clone(new_base))
        };
        let changed = if self.overlay.is_none() && overlay.is_none() {
            committed.is_some()
        } else if RECOVER {
            match catch_unwind(AssertUnwindSafe(|| {
                sync_values_equal(&self.eq, &self.effective, &effective)
            })) {
                Ok(equal) => !equal,
                Err(payload) => {
                    panic.get_or_insert(payload);
                    !Arc::ptr_eq(&self.effective, &effective)
                }
            }
        } else {
            !sync_values_equal(&self.eq, &self.effective, &effective)
        };
        Ok(SyncAtomChange {
            original: self,
            effective,
            committed,
            overlay,
            changed,
        })
    }
}

impl SyncScope {
    /// Returns a monotonic per-scope token for layer ordering and flush deduplication.
    pub fn extension_token(&self) -> u64 {
        self.lock().alloc_token()
    }

    /// Looks up a typed per-scope extension. Concurrent initializers may run unlocked,
    /// with only one result retained by the scope.
    pub fn extension<E: Send + Sync + 'static>(&self, init: impl FnOnce() -> E) -> Arc<E> {
        let key = TypeId::of::<E>();
        if let Some(value) = self.read_lock().extensions.get(&key).cloned() {
            return value.downcast::<E>().expect("extension type");
        }
        let fresh: SyncVal = Arc::new(init());
        let stored = Arc::clone(
            self.lock()
                .extensions
                .entry(key)
                .or_insert_with(|| Arc::clone(&fresh)),
        );
        stored.downcast::<E>().expect("extension type")
    }

    /// Registers a key for an existing live sync atom.
    pub fn register_atom_key<T: Send + Sync + 'static>(
        &self,
        atom: super::SyncAtom<T>,
        key: String,
    ) -> Result<(), CoreError> {
        let mut inner = self.lock();
        inner.node(atom.id()).ok_or(CoreError::Disposed)?;
        inner.assign_key(atom.id(), key);
        Ok(())
    }

    /// Returns the currently registered atom for a key.
    pub fn keyed_atom(&self, key: &str) -> Option<NodeId> {
        self.read_lock().keys.get(key).copied()
    }

    /// Looks up the current key for a sync atom.
    pub fn atom_key(&self, id: NodeId) -> Option<String> {
        self.read_lock().key_of.get(&id).cloned()
    }

    /// Looks up the base revision only while the given registration is still current.
    pub fn keyed_base_version(&self, key: &str, id: NodeId) -> Option<u64> {
        let inner = self.read_lock();
        if inner.keys.get(key) != Some(&id) {
            return None;
        }
        let n = inner.node(id)?;
        let SyncNodeKind::Atom(a) = &n.kind else {
            return None;
        };
        Some(a.base_ver)
    }

    /// Whether a generational node handle still belongs to this arena.
    pub fn contains_node(&self, id: NodeId) -> bool {
        self.read_lock().node(id).is_some()
    }

    /// Returns all registered keys in deterministic order.
    pub fn atom_keys(&self) -> BTreeMap<String, NodeId> {
        self.read_lock().keys.clone()
    }

    /// Installs an unwatched source refresh callback. It runs unlocked before direct and
    /// transitive reads of the external atom.
    pub fn set_external_poller<T: Send + Sync + 'static>(
        &self,
        atom: super::SyncAtom<T>,
        poll: impl Fn() + Send + Sync + 'static,
    ) {
        let mut inner = self.lock();
        if let Some(node) = inner.node_mut(atom.id()) {
            node.flags |= super::F_EXTERNAL;
            let previous = inner.pollers.insert(atom.id(), Arc::new(poll));
            // Readers have relied on the scope hearing of every change so far.
            inner.write_epoch += 1;
            drop(inner);
            drop(previous);
        }
    }

    /// Refreshes an unwatched external atom from its source without holding the arena lock.
    pub fn refresh_external(&self, id: NodeId) {
        let poll = self.read_lock().unwatched_poller(id);
        if let Some(poll) = poll {
            poll();
        }
    }

    /// Publishes `value` as `version` of an externally sourced atom unless `gate` already
    /// records that version or a newer one. Exposed strictly via
    /// [`crate::internal::sync_publish_external_versioned`].
    ///
    /// The gate comparison, the subscriber check, and the write share one arena critical
    /// section, so racing publishers can never regress the atom to an older snapshot, a
    /// subscriber that links before the write is always notified, and `gate >= version` implies
    /// the atom already holds that version. Equality runs unlocked against an immutable
    /// snapshot and retries if a competing write lands first.
    ///
    /// With `quiet`, a write that finds no subscriber skips commit observers and the effect
    /// flush (a pull-on-read refresh is not a user-visible commit); a write that does find one
    /// behaves like [`Self::set`]. Returns `true` if this call advanced the gate.
    pub(crate) fn publish_external_versioned_impl<T: Send + Sync + 'static>(
        &self,
        atom: super::SyncAtom<T>,
        gate: &AtomicU64,
        version: u64,
        value: T,
        quiet: bool,
    ) -> bool {
        let next: SyncVal = Arc::new(value);
        loop {
            if gate.load(Ordering::Acquire) >= version {
                return false;
            }
            let Ok(snapshot) = self.atom_snapshot(atom.id()) else {
                return false;
            };
            let Ok(change) = snapshot.with_base(Arc::clone(&next)) else {
                return false;
            };
            let (event, observers, claimed) = {
                let mut inner = self.lock();
                if gate.load(Ordering::Acquire) >= version {
                    return false;
                }
                let Some(n) = inner.node(atom.id()) else {
                    return false;
                };
                let SyncNodeKind::Atom(a) = &n.kind else {
                    return false;
                };
                if !change.original.matches(n.version, a) {
                    continue;
                }
                let silent = quiet && n.subs_head.is_none();
                gate.store(version, Ordering::Release);
                inner.apply_atom_change(&change);
                let event = if silent || inner.observers.is_empty() {
                    None
                } else {
                    change.commit_event(false)
                };
                let observers: Vec<_> = if event.is_some() {
                    inner.observers.values().cloned().collect()
                } else {
                    Vec::new()
                };
                (event, observers, !silent && inner.claim_flush_for(None))
            };
            self.deliver_commits(event.as_slice(), &observers, claimed);
            return true;
        }
    }

    /// Sends an error to attached thread-safe error observers.
    pub fn report_extension_error(&self, message: &str, source: super::ErrorSource) {
        self.notify_error(message, source);
    }

    /// Captures committed values of every keyed atom under a single arena lock.
    pub fn keyed_committed_values(&self) -> Vec<(String, NodeId, SyncVal)> {
        self.keyed_committed_entries()
            .into_iter()
            .map(|(key, id, _, value)| (key, id, value))
            .collect()
    }

    /// Captures committed values of every keyed atom, each with its base revision, under a single
    /// arena lock.
    pub fn keyed_committed_entries(&self) -> Vec<(String, NodeId, u64, SyncVal)> {
        let inner = self.read_lock();
        inner
            .keys
            .iter()
            .filter_map(|(key, id)| {
                let node = inner.node(*id)?;
                let SyncNodeKind::Atom(a) = &node.kind else {
                    return None;
                };
                let value = match &a.overlay {
                    Some(o) => Arc::clone(&o.base),
                    None => a.val.to_sync_val(),
                };
                Some((key.clone(), *id, a.base_ver, value))
            })
            .collect()
    }

    /// Evaluates a signal against a detached atom overlay. Computed callbacks use their
    /// evaluation context normally, without changing cached values or dependency links.
    pub fn evaluate_overlay(
        &self,
        id: NodeId,
        read: impl FnMut(NodeId) -> Result<SyncVal, CoreError>,
    ) -> Result<SyncVal, CoreError> {
        self.evaluate_overlay_retaining(id, read, &mut BTreeMap::new())
    }

    /// Like [`Self::evaluate_overlay`], but adds a guard to `guards` for every computed it
    /// evaluates. While the guards live, so do the internal atoms the computeds own. Drop them
    /// outside of locks.
    pub fn evaluate_overlay_retaining(
        &self,
        id: NodeId,
        read: impl FnMut(NodeId) -> Result<SyncVal, CoreError>,
        guards: &mut BTreeMap<NodeId, SyncComputeGuard>,
    ) -> Result<SyncVal, CoreError> {
        let reader = Cell::new(Some(read));
        let atom_value = |id| {
            let callback = reader.take().ok_or(CoreError::Cycle)?;
            let mut restore = DropGuard::new(callback, |f| reader.set(Some(f)));
            restore(id)
        };
        self.evaluate_overlay_node(
            id,
            &atom_value,
            &RefCell::new(super::BTreeSet::new()),
            &RefCell::new(BTreeMap::new()),
            &RefCell::new(guards),
        )
    }

    fn evaluate_overlay_node(
        &self,
        id: NodeId,
        read: &dyn Fn(NodeId) -> Result<SyncVal, CoreError>,
        active: &RefCell<super::BTreeSet<NodeId>>,
        memo: &RefCell<BTreeMap<NodeId, SyncVal>>,
        guards: &RefCell<&mut BTreeMap<NodeId, SyncComputeGuard>>,
    ) -> Result<SyncVal, CoreError> {
        if let Some(cached) = memo.borrow().get(&id) {
            return Ok(Arc::clone(cached));
        }
        let (compute, previous) = {
            let inner = self.read_lock();
            match &inner.node(id).ok_or(CoreError::Disposed)?.kind {
                SyncNodeKind::Atom(_) => {
                    drop(inner);
                    return read(id);
                }
                SyncNodeKind::Computed(node) => (
                    Arc::clone(&node.compute_fn),
                    match &node.draft {
                        Some(draft) => Some(SyncValSlot::from_sync_val(Arc::clone(draft))),
                        None => node.val.clone(),
                    },
                ),
                SyncNodeKind::Effect(_) => return Err(CoreError::TypeMismatch),
            }
        };
        if !active.borrow_mut().insert(id) {
            return Err(CoreError::Cycle);
        }
        let _restore = DropGuard::new(id, |id| {
            active.borrow_mut().remove(&id);
        });
        guards
            .borrow_mut()
            .entry(id)
            .or_insert_with(|| SyncComputeGuard(Arc::clone(&compute)));
        let next = |dep| self.evaluate_overlay_node(dep, read, active, memo, guards);
        let cx = super::SyncEvalContext {
            scope: self,
            frame: None,
            recorded: None,
            overlay: Some(&next),
            publish: Cell::new(None),
        };
        let prev_any = previous.as_ref().map(SyncValSlot::as_any);
        let val = compute(&cx, prev_any).to_sync_val();
        memo.borrow_mut().insert(id, Arc::clone(&val));
        Ok(val)
    }

    /// Takes a zero-copy immutable snapshot of a live atom.
    pub fn atom_snapshot(&self, id: NodeId) -> Result<SyncAtomSnapshot, CoreError> {
        let inner = self.read_lock();
        let n = inner.node(id).ok_or(CoreError::Disposed)?;
        let SyncNodeKind::Atom(a) = &n.kind else {
            return Err(CoreError::TypeMismatch);
        };
        Ok(SyncAtomSnapshot {
            id,
            effective: a.val.to_sync_val(),
            version: n.version,
            base_ver: a.base_ver,
            overlay: a.overlay.clone(),
            eq: a.eq.clone(),
        })
    }

    /// Validates read versions and publishes all staged changes in one critical section.
    /// Returns the conflicting node if a competing writer changed the snapshot.
    pub fn publish_atoms(
        &self,
        changes: &[SyncAtomChange],
        reads: &[SyncReadVersion],
        remote: bool,
    ) -> Result<Option<NodeId>, CoreError> {
        self.publish_atoms_with(changes, reads, remote, || {})
    }

    /// Like [`Self::publish_atoms`], but runs `companion` unlocked once the changes are
    /// installed, before observers and effects see them. A conflict or an error skips it.
    pub fn publish_atoms_with(
        &self,
        changes: &[SyncAtomChange],
        reads: &[SyncReadVersion],
        remote: bool,
        companion: impl FnOnce(),
    ) -> Result<Option<NodeId>, CoreError> {
        let (events, observers, claimed) = {
            let mut inner = self.lock();
            for read in reads {
                let n = inner.node(read.id).ok_or(CoreError::Disposed)?;
                let SyncNodeKind::Atom(a) = &n.kind else {
                    return Err(CoreError::TypeMismatch);
                };
                let version = if read.effective {
                    n.version
                } else {
                    a.base_ver
                };
                if read.version != version {
                    return Ok(Some(read.id));
                }
            }
            let mut distinct = super::BTreeSet::new();
            for c in changes {
                let snapshot = &c.original;
                let n = inner.node(snapshot.id).ok_or(CoreError::Disposed)?;
                let SyncNodeKind::Atom(a) = &n.kind else {
                    return Err(CoreError::TypeMismatch);
                };
                if changes.len() > 1 && !distinct.insert(snapshot.id) {
                    return Err(CoreError::TypeMismatch);
                }
                if !snapshot.matches(n.version, a) {
                    return Ok(Some(snapshot.id));
                }
            }
            let mut events = Vec::new();
            let interested = !inner.observers.is_empty();
            for c in changes {
                inner.apply_atom_change(c);
                if interested && let Some(event) = c.commit_event(remote) {
                    events.push(event);
                }
            }
            let observers: Vec<_> = if events.is_empty() {
                Vec::new()
            } else {
                inner.observers.values().cloned().collect()
            };
            let claimed = inner.claim_flush_for(None);
            (events, observers, claimed)
        };
        let mut panics = CallbackPanics::default();
        panics.run(companion);
        panics.run(|| self.deliver_commits(&events, &observers, claimed));
        panics.finish();

        Ok(None)
    }

    /// Notifies commit observers and runs a claimed effect flush outside the arena lock.
    fn deliver_commits(
        &self,
        events: &[SyncCommitEvent],
        observers: &[BaseObserver],
        claimed: bool,
    ) {
        let mut panics = CallbackPanics::default();
        if !events.is_empty() {
            let notify = || {
                let mut listeners = CallbackPanics::default();
                for event in events {
                    for observe in observers {
                        listeners.run(|| run_callback(|| observe(event)));
                    }
                }
                listeners.finish();
            };
            panics.run(|| {
                if events.len() > 1 {
                    self.batch(notify);
                } else {
                    notify();
                }
            });
        }
        if claimed {
            panics.run(|| self.flush_scope_claimed());
        }
        panics.finish();
    }

    /// Observes successfully published computed evaluations outside the lock.
    pub fn observe_computes(
        &self,
        observer: impl Fn(NodeId, &SyncVal, bool, u64) + Send + Sync + 'static,
    ) -> SyncHookGuard {
        let token = self.extension_token();
        self.lock()
            .compute_observers
            .insert(token, Arc::new(observer));
        let weak = self.downgrade();
        SyncHookGuard::from_cancel(Box::new(move || {
            if let Some(scope) = weak.upgrade() {
                let previous = scope.lock().compute_observers.remove(&token);
                drop(previous);
            }
        }))
    }

    /// Observes completion of effect flushes and the number of listeners invoked.
    pub fn observe_flushes(
        &self,
        observer: impl Fn(usize) + Send + Sync + 'static,
    ) -> SyncHookGuard {
        let token = self.extension_token();
        self.lock()
            .flush_observers
            .insert(token, Arc::new(observer));
        let weak = self.downgrade();
        SyncHookGuard::from_cancel(Box::new(move || {
            if let Some(scope) = weak.upgrade() {
                let previous = scope.lock().flush_observers.remove(&token);
                drop(previous);
            }
        }))
    }

    /// Observes committed writes outside the arena lock.
    pub fn observe_commits(
        &self,
        observer: impl Fn(&SyncCommitEvent) + Send + Sync + 'static,
    ) -> SyncHookGuard {
        let token = self.extension_token();
        {
            let mut inner = self.lock();
            inner.observers.insert(token, Arc::new(observer));
            self.shared
                .commit_observer_count
                .fetch_add(1, Ordering::Relaxed);
        }
        let weak = self.downgrade();
        SyncHookGuard::from_cancel(Box::new(move || {
            if let Some(sc) = weak.upgrade() {
                let retired = {
                    let mut inner = sc.lock();
                    let retired = inner.observers.remove(&token);
                    if retired.is_some() {
                        sc.shared
                            .commit_observer_count
                            .fetch_sub(1, Ordering::Relaxed);
                    }
                    retired
                };
                drop(retired);
            }
        }))
    }

    /// Runs a deduplicated callback at the current thread's outermost batch boundary.
    pub fn after_batch(&self, token: u64, callback: Arc<dyn Fn() + Send + Sync>) {
        if let Some(callback) = self.after_batch_of(thread::current().id(), token, callback) {
            callback();
        }
    }

    /// Registers a deduplicated callback to run on `thread` at its outermost batch boundary.
    /// Hands it back if that thread is not batching.
    pub fn after_batch_of(
        &self,
        thread: ThreadId,
        token: u64,
        callback: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Arc<dyn Fn() + Send + Sync>> {
        if !self.has_active_batches() {
            return Some(callback);
        }
        let mut inner = self.lock();
        let Some(batch) = inner.thread_batches.get_mut(&thread) else {
            drop(inner);
            return Some(callback);
        };
        let retired = batch.after_batch.insert(token, callback);
        drop(inner);
        drop(retired);
        None
    }
}
