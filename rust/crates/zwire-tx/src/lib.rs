//! Rebaseable optimistic mutation layers, RAII auto-revert guards, atomic zero-flicker settle,
//! and STM read-verify drafts for [`zwire_core::Scope`].
//!
//! - Zero external runtime dependencies
//! - `#![forbid(unsafe_code)]`
//! - `#![no_std]` with `alloc`

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod async_tx;
pub use async_tx::run_optimistic;
#[cfg(feature = "sync")]
pub use async_tx::run_sync_optimistic;

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::any::Any;
use core::cell::RefCell;
use core::fmt;
use core::mem::DropGuard;

use zwire_core::internal::{
    AnyVal, CallbackPanics, DraftInterceptor, LayerIntentRecord, alloc_token, commit_draft_write,
    emit_captured_write, eval_computed_for_draft, get_committed_val, get_committed_ver,
    get_effective_val_and_ver, get_or_init_scope_ext, has_atom_ext, has_write_listeners,
    is_capturing_writes, is_external_node, poll_external_if_needed, pop_write_capture,
    push_layer_intent, push_write_capture, recompute_atom_effective_value, restore_atom_snapshot,
    snapshot_and_strip_layer, strip_layer_intents, with_draft,
};
use zwire_core::{Atom, CoreError, NodeId, Scope, Signal};

#[cfg(feature = "sync")]
mod sync_transactions;
#[cfg(feature = "sync")]
pub use sync_transactions::{
    SyncDraft, SyncOptimisticGuard, SyncOptimisticLayer, SyncSettlement, SyncStage,
    SyncStagedWrite, SyncStages,
};

/// Base view mode for a speculative [`Draft`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum DraftBase {
    /// Read committed base values (ignoring active optimistic layers).
    #[default]
    Committed,
    /// Read effective UI values (including active optimistic layers).
    Effective,
}

/// Errors returned by [`Draft`] operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DraftError {
    /// Operation attempted after the draft was already committed or discarded.
    Closed,
    /// STM read-set verification detected a concurrent write to `node` since it was read.
    StmConflict {
        /// The atom whose version changed between read and verified commit.
        node: NodeId,
    },
    /// Underlying [`CoreError`] (cycle, disposed handle, or type mismatch).
    Core(CoreError),
}

impl From<CoreError> for DraftError {
    #[inline]
    fn from(err: CoreError) -> Self {
        Self::Core(err)
    }
}

impl fmt::Display for DraftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => write!(f, "zwire-tx: draft is already closed"),
            Self::StmConflict { node } => {
                write!(f, "zwire-tx: STM read conflict on node {node:?}")
            }
            Self::Core(e) => write!(f, "{e}"),
        }
    }
}

impl core::error::Error for DraftError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Core(e) => Some(e),
            Self::Closed | Self::StmConflict { .. } => None,
        }
    }
}

struct UndoEntry {
    base_val: AnyVal,
    base_ver: u64,
    eff_val: AnyVal,
    eff_ver: u64,
}

struct WriteRecord {
    id: NodeId,
    prev_base: AnyVal,
    next_base: AnyVal,
    prev_base_ver: u64,
}

/// Finds ids in a list that grows at its end: one by one while it is short, else by index.
#[derive(Default)]
struct Positions(BTreeMap<NodeId, usize>);

impl Positions {
    const LINEAR: usize = 16;

    fn find<T>(&mut self, list: &[T], id: NodeId, id_of: impl Fn(&T) -> NodeId) -> Option<usize> {
        if list.len() <= Self::LINEAR {
            return list.iter().position(|entry| id_of(entry) == id);
        }
        for (at, entry) in list.iter().enumerate().skip(self.0.len()) {
            self.0.insert(id_of(entry), at);
        }
        self.0.get(&id).copied()
    }
}

/// A rebaseable optimistic mutation layer over atoms inside a [`Scope`].
///
/// Overlapping layers fold deterministically in creation order over each atom's committed base
/// value. Concurrent authoritative writes to the base automatically rebase active layers with
/// zero lost updates.
pub struct OptimisticLayer {
    scope: Scope,
    seq: u64,
    active: bool,
    first_touched: Option<NodeId>,
    extra_touched: Vec<NodeId>,
    positions: Positions,
}

impl fmt::Debug for OptimisticLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = usize::from(self.first_touched.is_some()) + self.extra_touched.len();
        f.debug_struct("OptimisticLayer")
            .field("seq", &self.seq)
            .field("active", &self.active)
            .field("touched_count", &count)
            .finish_non_exhaustive()
    }
}

impl OptimisticLayer {
    /// Creates a new active optimistic layer scoped to `scope`.
    pub fn new(scope: &Scope) -> Self {
        let seq = alloc_token(scope);
        Self {
            scope: scope.clone(),
            seq,
            active: true,
            first_touched: None,
            extra_touched: Vec::new(),
            positions: Positions::default(),
        }
    }

    /// Returns `true` if this layer is still active (neither reverted nor settled).
    #[inline]
    pub const fn is_active(&self) -> bool {
        self.active
    }

    /// Converts this layer into an RAII [`OptimisticGuard`] that automatically reverts on `Drop`
    /// unless settled.
    #[inline]
    pub const fn into_guard(self) -> OptimisticGuard {
        OptimisticGuard { layer: self }
    }

    /// Applies an optimistic intent updater to `atom` and immediately propagates the re-folded
    /// effective value.
    ///
    /// No-op if the layer is already inactive.
    pub fn update<T: 'static>(&mut self, atom: Atom<T>, updater: impl Fn(&T) -> T + 'static) {
        if !self.active {
            return;
        }
        let id = atom.id();
        let erased: Rc<dyn Fn(&dyn Any) -> AnyVal> = Rc::new(move |prev: &dyn Any| {
            let typed = prev
                .downcast_ref::<T>()
                .expect("zwire-tx: optimistic updater type mismatch");
            Rc::new(updater(typed))
        });

        let rec = LayerIntentRecord {
            layer_seq: self.seq,
            updater: erased,
        };
        let _ = self.push_raw_intent(id, rec);
    }

    /// Applies a type-erased optimistic intent updater to atom `id`.
    ///
    /// No-op returning `Ok(())` if the layer is already inactive.
    pub fn update_raw(
        &mut self,
        id: NodeId,
        updater: Rc<dyn Fn(&dyn Any) -> AnyVal>,
    ) -> Result<(), CoreError> {
        if !self.active {
            return Ok(());
        }
        let rec = LayerIntentRecord {
            layer_seq: self.seq,
            updater,
        };
        self.push_raw_intent(id, rec)
    }

    /// Applies a type-erased optimistic replacement value to atom `id`.
    ///
    /// No-op returning `Ok(())` if the layer is already inactive.
    pub fn set_raw(&mut self, id: NodeId, next: AnyVal) -> Result<(), CoreError> {
        self.update_raw(id, Rc::new(move |_| Rc::clone(&next)))
    }

    fn push_raw_intent(&mut self, id: NodeId, rec: LayerIntentRecord) -> Result<(), CoreError> {
        let (was_touched, inserted_first) = if self.first_touched == Some(id) {
            (true, false)
        } else if self.first_touched.is_none() {
            self.first_touched = Some(id);
            (false, true)
        } else if self
            .positions
            .find(&self.extra_touched, id, |&id| id)
            .is_some()
        {
            (true, false)
        } else {
            self.extra_touched.push(id);
            (false, false)
        };
        let res = push_layer_intent(&self.scope, id, rec);
        if res.is_err() && !was_touched {
            if inserted_first {
                self.first_touched = None;
            } else {
                self.extra_touched.pop();
                self.positions.0.remove(&id);
            }
        }
        res
    }

    /// Surgically rolls back only this layer's intents inside a single batch, preserving all
    /// sibling active layers.
    pub fn revert(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let Some(first) = self.first_touched.take() else {
            return;
        };
        let extra = core::mem::take(&mut self.extra_touched);
        let seq = self.seq;
        let sc = self.scope.clone();
        sc.batch(|| {
            // Strip all touched atoms first so a panicking sibling intent cannot leave
            // remaining intents permanently leaked.
            strip_layer_intents(&sc, first, seq);
            for &id in &extra {
                strip_layer_intents(&sc, id, seq);
            }
            let _ = recompute_atom_effective_value(&sc, first);
            for id in extra {
                let _ = recompute_atom_effective_value(&sc, id);
            }
        });
    }

    /// Strips this layer without applying a server update.
    pub fn settle(&mut self) {
        self.settle_with(|| {});
    }

    /// Atomically strips this layer and applies `server_update` in a single zero-flicker batch.
    ///
    /// No-op if the layer is already inactive (matching `@zwire/core/tx`'s `settle()`).
    /// If `server_update` panics, every touched or written atom is atomically rolled back to its
    /// exact pre-settle base and effective snapshot.
    pub fn settle_with(&mut self, server_update: impl FnOnce()) {
        if !self.active {
            return;
        }
        let Ok(()) = self.try_settle::<(), !>(|| {
            server_update();
            Ok(())
        });
    }

    /// Atomically strips this layer and applies a fallible `server_update` closure inside a single
    /// zero-flicker batch.
    ///
    /// If `server_update` returns `Err(e)` or panics, every atom touched by this layer or written
    /// inside `server_update` is atomically restored to its pre-settle base state (re-folding any
    /// remaining sibling layers).
    pub fn try_settle<R, E>(
        &mut self,
        server_update: impl FnOnce() -> Result<R, E>,
    ) -> Result<R, E> {
        if !self.active {
            return atomic_writes(&self.scope, &[], None, server_update);
        }
        self.active = false;
        let first = self.first_touched.take();
        if self.extra_touched.is_empty() {
            match first {
                Some(id) => atomic_writes(&self.scope, &[id], Some(self.seq), server_update),
                None => atomic_writes(&self.scope, &[], Some(self.seq), server_update),
            }
        } else {
            let mut touched = Vec::with_capacity(1 + self.extra_touched.len());
            if let Some(id) = first {
                touched.push(id);
            }
            touched.extend(core::mem::take(&mut self.extra_touched));
            atomic_writes(&self.scope, &touched, Some(self.seq), server_update)
        }
    }
}

type SettledHook = (u64, Box<dyn FnOnce()>);

#[derive(Default)]
struct SettledHooks(RefCell<Vec<SettledHook>>);

/// Runs `hook` once no enclosing `settle`, `try_settle`, or draft commit can roll back anymore,
/// right away if there is none. By then a failed one has restored its atoms.
///
/// Companions that keep state outside the arena derive that state from their atoms here. Hooks
/// are deduplicated by `token`.
pub fn on_settled(scope: &Scope, token: u64, hook: impl FnOnce() + 'static) {
    if !is_capturing_writes(scope) {
        hook();
        return;
    }
    let hooks = get_or_init_scope_ext(scope, SettledHooks::default);
    let known = hooks.0.borrow().iter().any(|(t, _)| *t == token);
    if !known {
        hooks.0.borrow_mut().push((token, Box::new(hook)));
    }
}

fn run_settled_hooks(scope: &Scope) {
    if is_capturing_writes(scope) {
        return;
    }
    let hooks = get_or_init_scope_ext(scope, SettledHooks::default).0.take();
    let mut panics = CallbackPanics::default();
    for (_, hook) in hooks {
        panics.run(hook);
    }
    panics.finish();
}

// Snapshot all known targets before applying writes. The capture also records writes
// made re-entrantly and delays publication to inspectors and bridges until success.
fn atomic_writes<R, E>(
    sc: &Scope,
    touched: &[NodeId],
    remove_layer: Option<u64>,
    write: impl FnOnce() -> Result<R, E>,
) -> Result<R, E> {
    sc.batch(|| {
        let mut initial_undo: Vec<(NodeId, UndoEntry, bool)> = Vec::with_capacity(touched.len());
        for &id in touched {
            if let Some((pb, pbv, pe, pev)) = snapshot_and_strip_layer(sc, id, remove_layer) {
                initial_undo.push((
                    id,
                    UndoEntry {
                        base_val: pb,
                        base_ver: pbv,
                        eff_val: pe,
                        eff_ver: pev,
                    },
                    false,
                ));
            }
        }

        let undo: Rc<RefCell<Vec<(NodeId, UndoEntry, bool)>>> = Rc::new(RefCell::new(initial_undo));
        let cap_token = alloc_token(sc);
        let buffered: Option<Rc<RefCell<Vec<WriteRecord>>>> = if has_write_listeners(sc) {
            Some(Rc::new(RefCell::new(Vec::new())))
        } else {
            None
        };
        let undo_cap = Rc::clone(&undo);
        let positions = RefCell::new(Positions::default());
        let buf_cap = buffered.as_ref().map(Rc::clone);
        let sc_cap = sc.downgrade();
        push_write_capture(
            sc,
            cap_token,
            Rc::new(move |id, prev_base, next_base, prev_base_ver| {
                let Some(sc_cap) = sc_cap.upgrade() else {
                    return;
                };
                {
                    let mut list = undo_cap.borrow_mut();
                    let known = positions.borrow_mut().find(&list, id, |&(nid, ..)| nid);
                    if let Some(at) = known {
                        list[at].2 = true;
                    } else {
                        let (pe, pev) = match get_effective_val_and_ver(&sc_cap, id) {
                            Ok(before) if has_atom_ext(&sc_cap, id) => before,
                            // Without layers the write is reported after it moved the version.
                            Ok((_, after)) => (Rc::clone(prev_base), after.wrapping_sub(1)),
                            Err(_) => (Rc::clone(prev_base), prev_base_ver),
                        };
                        list.push((
                            id,
                            UndoEntry {
                                base_val: Rc::clone(prev_base),
                                base_ver: prev_base_ver,
                                eff_val: pe,
                                eff_ver: pev,
                            },
                            true,
                        ));
                    }
                }
                if let Some(buf) = &buf_cap {
                    buf.borrow_mut().push(WriteRecord {
                        id,
                        prev_base: Rc::clone(prev_base),
                        next_base: Rc::clone(next_base),
                        prev_base_ver,
                    });
                }
            }),
        );

        // RAII rollback guard guarantees atomic restoration on BOTH Err and panic!
        let guard = DropGuard::new((sc.clone(), cap_token, Rc::clone(&undo)), |(s, tok, u)| {
            pop_write_capture(&s, tok);
            let entries = core::mem::take(&mut *u.borrow_mut());
            // Restoring runs intents of other layers. If one panics, the rest is still restored,
            // and a panic that caused the rollback is not joined by a second one.
            let mut panics = CallbackPanics::default();
            for (id, entry, _) in entries {
                panics.run(|| {
                    restore_atom_snapshot(
                        &s,
                        id,
                        entry.base_val,
                        entry.base_ver,
                        &entry.eff_val,
                        entry.eff_ver,
                    );
                });
            }
            panics.run(|| run_settled_hooks(&s));
            panics.finish();
        });

        let result = write();
        match result {
            Ok(val) => {
                let (s, tok, _u) = DropGuard::dismiss(guard);
                pop_write_capture(&s, tok);

                if let Some(buffered) = buffered {
                    let writes = core::mem::take(&mut *buffered.borrow_mut());
                    for w in writes {
                        emit_captured_write(sc, w.id, &w.prev_base, &w.next_base, w.prev_base_ver);
                    }
                }
                if remove_layer.is_some() {
                    let entries = undo.borrow();
                    for &(id, _, written) in entries.iter() {
                        if !written {
                            let _ = recompute_atom_effective_value(sc, id);
                        }
                    }
                }
                run_settled_hooks(sc);
                Ok(val)
            }
            Err(err) => {
                drop(guard);
                Err(err)
            }
        }
    })
}

/// RAII wrapper around [`OptimisticLayer`] that automatically calls [`OptimisticLayer::revert`]
/// on `Drop` unless settled.
///
/// Ideal for fallible workflows using `?`: any early error return cleanly rolls back optimistic
/// UI state without manual cleanup.
#[must_use = "dropping an OptimisticGuard immediately reverts its optimistic intents; bind it or settle/revert explicitly"]
#[derive(Debug)]
pub struct OptimisticGuard {
    layer: OptimisticLayer,
}

impl OptimisticGuard {
    /// Creates a new active RAII optimistic guard on `scope`.
    pub fn new(scope: &Scope) -> Self {
        Self {
            layer: OptimisticLayer::new(scope),
        }
    }

    /// Applies an optimistic intent updater to `atom`.
    #[inline]
    pub fn update<T: 'static>(&mut self, atom: Atom<T>, updater: impl Fn(&T) -> T + 'static) {
        self.layer.update(atom, updater);
    }

    /// Consumes this guard and reverts its intents immediately.
    #[inline]
    pub fn revert(mut self) {
        self.layer.revert();
    }

    /// Consumes this guard and settles without a server update.
    #[inline]
    pub fn settle(mut self) {
        self.layer.settle();
    }

    /// Consumes this guard and atomically settles with `server_update`.
    #[inline]
    pub fn settle_with(mut self, server_update: impl FnOnce()) {
        self.layer.settle_with(server_update);
    }

    /// Returns a mutable reference to the underlying [`OptimisticLayer`], allowing interop with
    /// APIs such as `TransactionalCollection::optimistic`.
    #[inline]
    pub const fn layer_mut(&mut self) -> &mut OptimisticLayer {
        &mut self.layer
    }

    /// Consumes this guard and atomically settles with a fallible `server_update`.
    #[inline]
    pub fn try_settle<R, E>(
        mut self,
        server_update: impl FnOnce() -> Result<R, E>,
    ) -> Result<R, E> {
        self.layer.try_settle(server_update)
    }
}

impl Drop for OptimisticGuard {
    fn drop(&mut self) {
        if self.layer.is_active() {
            #[cfg(feature = "std")]
            {
                if std::thread::panicking() {
                    drop(std::panic::catch_unwind(core::panic::AssertUnwindSafe(
                        || {
                            self.layer.revert();
                        },
                    )));
                    return;
                }
            }
            self.layer.revert();
        }
    }
}

// ---------------------------------------------------------------------------
// Detached Speculative Draft + STM Read-Set Conflict Verification
// ---------------------------------------------------------------------------

struct DraftState {
    base: DraftBase,
    closed: bool,
    writes: BTreeMap<NodeId, AnyVal>,
    /// Version and value of every atom that was read.
    reads: BTreeMap<NodeId, (u64, AnyVal)>,
    computed_memo: BTreeMap<NodeId, AnyVal>,
    memo_depth: usize,
    /// Owners of the atoms that were read. A signal or collection may end before the draft.
    guards: BTreeMap<NodeId, Rc<dyn Any>>,
}

struct DraftOverlay {
    state: RefCell<DraftState>,
}

impl DraftOverlay {
    fn retain(&self, id: NodeId, guard: &dyn Fn() -> Rc<dyn Any>) {
        let mut st = self.state.borrow_mut();
        if !st.closed {
            st.guards.entry(id).or_insert_with(guard);
        }
    }

    fn read_atom_raw(&self, scope: &Scope, id: NodeId) -> Result<AnyVal, DraftError> {
        {
            let st = self.state.borrow();
            if st.closed {
                return Err(DraftError::Closed);
            }
            if let Some(staged) = st.writes.get(&id) {
                return Ok(Rc::clone(staged));
            }
            if let Some((_, cached)) = st.reads.get(&id) {
                return Ok(Rc::clone(cached));
            }
        }

        if is_external_node(scope, id) {
            poll_external_if_needed(scope, id);
        }

        let base = self.state.borrow().base;
        let (val, ver) = match base {
            DraftBase::Effective => get_effective_val_and_ver(scope, id)?,
            DraftBase::Committed => (get_committed_val(scope, id)?, get_committed_ver(scope, id)?),
        };

        let mut st = self.state.borrow_mut();
        if st.closed {
            return Err(DraftError::Closed);
        }
        st.reads.entry(id).or_insert_with(|| (ver, Rc::clone(&val)));
        Ok(val)
    }

    fn take_staged(&self, id: NodeId) -> Option<AnyVal> {
        self.state.borrow_mut().writes.remove(&id)
    }

    fn write_atom_raw(&self, id: NodeId, next: AnyVal) -> Result<(), DraftError> {
        let mut st = self.state.borrow_mut();
        if st.closed {
            return Err(DraftError::Closed);
        }
        st.writes.insert(id, next);
        st.computed_memo.clear();
        Ok(())
    }
}

impl DraftInterceptor for DraftOverlay {
    fn read_atom(&self, scope: &Scope, id: NodeId) -> Result<AnyVal, CoreError> {
        self.read_atom_raw(scope, id).map_err(|e| match e {
            DraftError::Core(c) => c,
            DraftError::Closed | DraftError::StmConflict { .. } => CoreError::Disposed,
        })
    }

    fn write_atom(&self, _scope: &Scope, id: NodeId, next: AnyVal) -> Result<(), CoreError> {
        self.write_atom_raw(id, next)
            .map_err(|_| CoreError::Disposed)
    }

    fn update_atom(
        &self,
        scope: &Scope,
        id: NodeId,
        updater: &dyn Fn(&dyn Any) -> AnyVal,
    ) -> Result<(), CoreError> {
        let prev = self.read_atom(scope, id)?;
        let next = updater(&*prev);
        self.write_atom(scope, id, next)
    }

    fn read_computed(&self, scope: &Scope, id: NodeId) -> Result<AnyVal, CoreError> {
        if self.state.borrow().closed {
            return Err(CoreError::Disposed);
        }
        // Re-wrap using a shared Rc passed from Draft::get_computed / Draft::run
        let _ = (scope, id);
        Err(CoreError::Disposed)
    }
}

/// Wrapper holding `Rc<DraftOverlay>` so `read_computed` can pass `Rc<dyn DraftInterceptor>` into
/// `eval_computed_for_draft` cleanly without `Rc::from_raw` or `unsafe`.
struct RcDraftInterceptor(Rc<DraftOverlay>);

impl DraftInterceptor for RcDraftInterceptor {
    fn read_atom(&self, scope: &Scope, id: NodeId) -> Result<AnyVal, CoreError> {
        self.0.read_atom(scope, id)
    }

    fn write_atom(&self, scope: &Scope, id: NodeId, next: AnyVal) -> Result<(), CoreError> {
        self.0.write_atom(scope, id, next)
    }

    fn update_atom(
        &self,
        scope: &Scope,
        id: NodeId,
        updater: &dyn Fn(&dyn Any) -> AnyVal,
    ) -> Result<(), CoreError> {
        self.0.update_atom(scope, id, updater)
    }

    fn read_computed(&self, scope: &Scope, id: NodeId) -> Result<AnyVal, CoreError> {
        {
            let mut st = self.0.state.borrow_mut();
            if st.closed {
                return Err(CoreError::Disposed);
            }
            if let Some(cached) = st.computed_memo.get(&id) {
                return Ok(Rc::clone(cached));
            }
            st.memo_depth += 1;
        }
        let overlay = Rc::clone(&self.0);
        let _memo_guard = DropGuard::new(overlay, |ov| {
            let mut st = ov.state.borrow_mut();
            st.memo_depth = st.memo_depth.saturating_sub(1);
            if st.memo_depth == 0 {
                st.computed_memo.clear();
            }
        });
        let interceptor: Rc<dyn DraftInterceptor> = Rc::new(Self(Rc::clone(&self.0)));
        let val = eval_computed_for_draft(scope, id, interceptor)?;
        self.0
            .state
            .borrow_mut()
            .computed_memo
            .insert(id, Rc::clone(&val));
        Ok(val)
    }

    fn take_staged(&self, id: NodeId) -> Option<AnyVal> {
        self.0.take_staged(id)
    }

    fn retain(&self, id: NodeId, guard: &dyn Fn() -> Rc<dyn Any>) {
        self.0.retain(id, guard);
    }
}

/// Detached speculative transaction with copy-on-write staging and STM read-set conflict
/// verification.
///
/// Automatically discards staged writes on `Drop` if not committed.
pub struct Draft {
    scope: Scope,
    overlay: Rc<DraftOverlay>,
}

impl fmt::Debug for Draft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("Draft");
        if let Ok(st) = self.overlay.state.try_borrow() {
            s.field("base", &st.base)
                .field("closed", &st.closed)
                .field("staged_writes", &st.writes.len())
                .field("tracked_reads", &st.reads.len())
                .finish_non_exhaustive()
        } else {
            s.field("state", &"<borrowed>").finish()
        }
    }
}

impl Draft {
    /// Creates a new speculative draft reading committed base values (`DraftBase::Committed`).
    pub fn new(scope: &Scope) -> Self {
        Self::with_base(scope, DraftBase::Committed)
    }

    /// Creates a new speculative draft with the chosen [`DraftBase`] mode.
    pub fn with_base(scope: &Scope, base: DraftBase) -> Self {
        Self {
            scope: scope.clone(),
            overlay: Rc::new(DraftOverlay {
                state: RefCell::new(DraftState {
                    base,
                    closed: false,
                    writes: BTreeMap::new(),
                    reads: BTreeMap::new(),
                    computed_memo: BTreeMap::new(),
                    memo_depth: 0,
                    guards: BTreeMap::new(),
                }),
            }),
        }
    }

    /// Returns the base view mode (`Committed` or `Effective`).
    #[inline]
    pub fn base(&self) -> DraftBase {
        self.overlay.state.borrow().base
    }

    /// Returns `true` if this draft has already been committed or discarded.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.overlay.state.borrow().closed
    }

    /// Returns `true` while this draft is still open (neither committed nor discarded).
    #[inline]
    pub fn is_open(&self) -> bool {
        !self.is_closed()
    }

    /// Reads the type-erased draft-visible value of atom `id`, recording it in the STM read-set.
    pub fn get_raw(&self, id: NodeId) -> Result<AnyVal, DraftError> {
        self.read_any_via_draft(id)
    }

    /// Stages a type-erased direct write to atom `id` inside this draft.
    pub fn set_raw(&mut self, id: NodeId, next: AnyVal) -> Result<(), DraftError> {
        if self.is_closed() {
            return Err(DraftError::Closed);
        }
        get_committed_ver(&self.scope, id)?;
        self.overlay.write_atom_raw(id, next)
    }

    /// Reads and clones the draft-visible value of an [`Atom<T>`], [`zwire_core::Computed<T>`],
    /// or [`Signal<T>`], recording atoms in the STM read-set.
    pub fn get<T: Clone + 'static>(&self, sig: impl Into<Signal<T>>) -> Result<T, DraftError> {
        let rc = self.get_rc(sig)?;
        Ok((*rc).clone())
    }

    /// Zero-copy `Rc<T>` read inside this draft.
    pub fn get_rc<T: 'static>(&self, sig: impl Into<Signal<T>>) -> Result<Rc<T>, DraftError> {
        if self.is_closed() {
            return Err(DraftError::Closed);
        }
        let id = sig.into().id();
        self.read_any_via_draft(id)?
            .downcast::<T>()
            .map_err(|_| DraftError::Core(CoreError::TypeMismatch))
    }

    fn read_any_via_draft(&self, id: NodeId) -> Result<AnyVal, DraftError> {
        if self.is_closed() {
            return Err(DraftError::Closed);
        }
        if get_committed_val(&self.scope, id).is_ok() {
            return self.overlay.read_atom_raw(&self.scope, id);
        }
        let interceptor = RcDraftInterceptor(Rc::clone(&self.overlay));
        interceptor
            .read_computed(&self.scope, id)
            .map_err(DraftError::from)
    }

    /// Zero-copy borrow read inside this draft.
    pub fn with<T: 'static, R>(
        &self,
        sig: impl Into<Signal<T>>,
        f: impl FnOnce(&T) -> R,
    ) -> Result<R, DraftError> {
        let rc = self.get_rc(sig)?;
        Ok(f(&rc))
    }

    /// Stages a direct write to `atom` inside this draft without affecting the live scope until
    /// commit.
    pub fn set<T: 'static>(&mut self, atom: Atom<T>, value: T) -> Result<(), DraftError> {
        if self.is_closed() {
            return Err(DraftError::Closed);
        }
        get_committed_ver(&self.scope, atom.id())?;
        self.overlay.write_atom_raw(atom.id(), Rc::new(value))
    }

    /// Stages a functional update to `atom` based on its draft-visible value.
    pub fn update<T: 'static>(
        &mut self,
        atom: Atom<T>,
        updater: impl FnOnce(&T) -> T,
    ) -> Result<(), DraftError> {
        let prev = self.overlay.read_atom_raw(&self.scope, atom.id())?;
        let typed = prev
            .downcast_ref::<T>()
            .ok_or(DraftError::Core(CoreError::TypeMismatch))?;
        let next = updater(typed);
        self.overlay.write_atom_raw(atom.id(), Rc::new(next))
    }

    /// Executes `f` while this draft intercepts all `scope.get` / `scope.set` calls transparently.
    pub fn run<R>(&self, f: impl FnOnce() -> R) -> Result<R, DraftError> {
        if self.is_closed() {
            return Err(DraftError::Closed);
        }
        let interceptor: Rc<dyn DraftInterceptor> =
            Rc::new(RcDraftInterceptor(Rc::clone(&self.overlay)));
        Ok(with_draft(&self.scope, Some(interceptor), f))
    }

    /// Commits all staged writes atomically into the scope's committed base without read-set
    /// verification.
    pub fn commit(&mut self) -> Result<(), DraftError> {
        self.commit_impl(false)
    }

    /// Verifies that every atom (and external source) read during this draft still has the exact
    /// same version, then atomically commits all staged writes in a single batch.
    ///
    /// Returns [`DraftError::StmConflict`] (and discards all staged writes) if any read atom
    /// changed concurrently.
    pub fn commit_verified(&mut self) -> Result<(), DraftError> {
        self.commit_impl(true)
    }

    fn commit_impl(&mut self, verify_reads: bool) -> Result<(), DraftError> {
        if self.is_closed() {
            return Err(DraftError::Closed);
        }

        if verify_reads {
            let (base, reads): (DraftBase, Vec<(NodeId, u64)>) = {
                let st = self.overlay.state.borrow();
                (
                    st.base,
                    st.reads.iter().map(|(&id, &(ver, _))| (id, ver)).collect(),
                )
            };

            for &(id, _) in &reads {
                if is_external_node(&self.scope, id) {
                    poll_external_if_needed(&self.scope, id);
                }
            }
            for (id, expected_ver) in reads {
                let version = match base {
                    DraftBase::Effective => {
                        get_effective_val_and_ver(&self.scope, id).map(|(_, version)| version)
                    }
                    DraftBase::Committed => get_committed_ver(&self.scope, id),
                };
                let cur_ver = version.inspect_err(|_| self.discard())?;
                if cur_ver != expected_ver {
                    self.discard();
                    return Err(DraftError::StmConflict { node: id });
                }
            }
        }

        // The guards go away last, once the commit is done and outside of the borrow.
        let (_guards, writes) = {
            let mut st = self.overlay.state.borrow_mut();
            st.closed = true;
            st.reads.clear();
            st.computed_memo.clear();
            (
                core::mem::take(&mut st.guards),
                core::mem::take(&mut st.writes),
            )
        };

        if writes.is_empty() {
            return Ok(());
        }

        let sc = &self.scope;
        let targets: Vec<_> = writes.keys().copied().collect();
        for &id in &targets {
            get_committed_ver(sc, id)?;
        }
        with_draft(sc, None, || {
            atomic_writes(sc, &targets, None, || {
                for (id, val) in writes {
                    commit_draft_write(sc, id, val);
                }
                // An equality or intent callback can dispose any target during a write.
                for &id in &targets {
                    get_committed_ver(sc, id)?;
                }
                Ok(())
            })
        })
    }

    /// Discards all staged writes and closes this draft (idempotent).
    pub fn discard(&mut self) {
        let mut st = self.overlay.state.borrow_mut();
        if st.closed {
            return;
        }
        st.closed = true;
        st.writes.clear();
        st.reads.clear();
        st.computed_memo.clear();
        st.memo_depth = 0;
        let guards = core::mem::take(&mut st.guards);
        drop(st);
        drop(guards);
    }
}

impl Drop for Draft {
    fn drop(&mut self) {
        self.discard();
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(doctest, feature = "std"))]
#[doc = include_str!("../README.md")]
mod readme_doctests {}
