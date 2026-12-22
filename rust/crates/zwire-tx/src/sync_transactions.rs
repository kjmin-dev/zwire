//! Thread-safe transactions stage values outside the arena and publish in one atomic commit.
use crate::{DraftBase, DraftError};
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::any::Any;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::{fmt, mem::DropGuard, panic::AssertUnwindSafe};
use std::collections::HashMap;
use std::panic::{catch_unwind, resume_unwind};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};
use zwire_core::internal::{
    CallbackPanics, SyncComputeGuard, SyncReadVersion, SyncVal, callback_depth,
};
use zwire_core::{CoreError, NodeId, SyncAtom, SyncScope, SyncSignal};

/// A write that a settlement merges into the latest committed value of its atom, so that it can
/// stand for one of many rows kept in there.
///
/// No method is called with a lock held.
pub trait SyncStagedWrite: Any + Send + Sync {
    /// Returns the value to commit over `committed`, or `None` if something the write depends
    /// on has changed since it was read. Runs again whenever a concurrent commit wins.
    fn merge(&self, committed: &SyncVal) -> Option<SyncVal>;
    /// Runs once after `value`, the last result of [`Self::merge`], was committed, and before
    /// observers and effects see it.
    fn installed(&self, value: &SyncVal);
    /// Runs once after the settlement has notified effects.
    fn settled(&self);
}

type StagedWrites = BTreeMap<NodeId, Arc<dyn SyncStagedWrite>>;

/// Writes staged so far by one running [`SyncOptimisticLayer::settle_with`] closure.
#[derive(Default)]
pub struct SyncStage {
    depth: u32,
    writes: Mutex<StagedWrites>,
}

impl fmt::Debug for SyncStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SyncStage").finish_non_exhaustive()
    }
}

impl SyncStage {
    fn lock(&self) -> MutexGuard<'_, StagedWrites> {
        self.writes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the write staged for `id`.
    pub fn get<W: SyncStagedWrite>(&self, id: NodeId) -> Option<Arc<W>> {
        let write = Arc::clone(self.lock().get(&id)?);
        let write: Arc<dyn Any + Send + Sync> = write;
        write.downcast().ok()
    }

    /// Returns the write staged for `id`, staging `init` if there is none.
    pub fn get_or_stage<W: SyncStagedWrite>(&self, id: NodeId, init: impl FnOnce() -> W) -> Arc<W> {
        if let Some(write) = self.get(id) {
            return write;
        }
        let write = Arc::new(init());
        let staged = Arc::clone(&write);
        let replaced = self.lock().insert(id, staged);
        drop(replaced);
        write
    }
}

/// Registry of the settlements being staged on a scope.
#[derive(Debug, Default)]
pub struct SyncStages {
    /// Innermost last, for each thread.
    threads: Mutex<HashMap<ThreadId, Vec<Arc<SyncStage>>>>,
    active: AtomicUsize,
}

impl SyncStages {
    /// The registry of `scope`.
    pub fn of(scope: &SyncScope) -> Arc<Self> {
        scope.extension(Self::default)
    }

    /// Stage of the innermost `settle_with` closure the current thread runs, if any.
    ///
    /// Effects, observers, and change listeners that run meanwhile are not part of the closure:
    /// they react to writes that are already committed, so theirs commit at once as well.
    #[inline]
    pub fn current(&self) -> Option<Arc<SyncStage>> {
        if self.active.load(Ordering::Relaxed) == 0 {
            return None;
        }
        self.find_current()
    }

    fn find_current(&self) -> Option<Arc<SyncStage>> {
        let stage = self
            .lock()
            .get(&thread::current().id())
            .and_then(|stack| stack.last())
            .map(Arc::clone)?;
        (stage.depth == callback_depth()).then_some(stage)
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<ThreadId, Vec<Arc<SyncStage>>>> {
        self.threads.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `f` with a new stage and returns what it staged.
    fn stage<R>(&self, f: impl FnOnce() -> R) -> (R, StagedWrites) {
        let stage = Arc::new(SyncStage {
            depth: callback_depth(),
            ..SyncStage::default()
        });
        let id = thread::current().id();
        self.lock().entry(id).or_default().push(Arc::clone(&stage));
        self.active.fetch_add(1, Ordering::Relaxed);
        let end = DropGuard::new(self, |this| {
            this.active.fetch_sub(1, Ordering::Relaxed);
            let mut threads = this.lock();
            if let Some(stack) = threads.get_mut(&id) {
                stack.pop();
                if stack.is_empty() {
                    threads.remove(&id);
                }
            }
        });
        let result = f();
        drop(end);
        let writes = core::mem::take(&mut *stage.lock());
        (result, writes)
    }
}

/// Detached thread-safe transaction. Reads capture committed or effective revisions and
/// staged writes are visible only through this draft until its atomic commit.
#[derive(Debug)]
pub struct SyncDraft {
    scope: SyncScope,
    base: DraftBase,
    closed: bool,
    reads: BTreeMap<NodeId, (SyncReadVersion, SyncVal)>,
    writes: BTreeMap<NodeId, SyncVal>,
    /// Owners of the atoms that were read. A signal or collection may end before the draft.
    guards: BTreeMap<NodeId, SyncComputeGuard>,
}

impl SyncDraft {
    /// Creates a draft over committed values.
    pub fn new(scope: &SyncScope) -> Self {
        Self::with_base(scope, DraftBase::Committed)
    }

    /// Creates a draft over the selected atom view.
    pub fn with_base(scope: &SyncScope, base: DraftBase) -> Self {
        Self {
            scope: scope.clone(),
            base,
            closed: false,
            reads: BTreeMap::new(),
            writes: BTreeMap::new(),
            guards: BTreeMap::new(),
        }
    }

    /// Returns the draft's base view.
    pub const fn base(&self) -> DraftBase {
        self.base
    }

    /// Returns whether the draft has committed or been discarded.
    pub const fn is_closed(&self) -> bool {
        self.closed
    }

    const fn check_open(&self) -> Result<(), DraftError> {
        if self.closed {
            Err(DraftError::Closed)
        } else {
            Ok(())
        }
    }

    /// Reads a signal against the staged view, capturing every observed atom revision.
    pub fn get_arc<T: Send + Sync + 'static>(
        &mut self,
        signal: impl Into<SyncSignal<T>>,
    ) -> Result<Arc<T>, DraftError> {
        self.check_open()?;
        let Self {
            scope,
            base,
            reads,
            writes,
            guards,
            ..
        } = self;
        let read = |id| Self::read_atom(scope, *base, reads, writes, id);
        let value = scope.evaluate_overlay_retaining(signal.into().id(), read, guards)?;
        value
            .downcast::<T>()
            .map_err(|_| CoreError::TypeMismatch.into())
    }

    fn read_atom(
        scope: &SyncScope,
        base: DraftBase,
        reads: &mut BTreeMap<NodeId, (SyncReadVersion, SyncVal)>,
        writes: &BTreeMap<NodeId, SyncVal>,
        id: NodeId,
    ) -> Result<SyncVal, CoreError> {
        let val = if let Some(next) = writes.get(&id) {
            Arc::clone(next)
        } else {
            if let alloc::collections::btree_map::Entry::Vacant(entry) = reads.entry(id) {
                scope.refresh_external(id);
                let snapshot = scope.atom_snapshot(id)?;
                let effective = base == DraftBase::Effective;
                entry.insert((
                    snapshot.read_version(effective),
                    Arc::clone(if effective {
                        snapshot.effective()
                    } else {
                        snapshot.committed()
                    }),
                ));
            }
            Arc::clone(&reads[&id].1)
        };
        Ok(val)
    }

    /// Reads a staged or captured atom value.
    pub fn get<T: Clone + Send + Sync + 'static>(
        &mut self,
        signal: impl Into<SyncSignal<T>>,
    ) -> Result<T, DraftError> {
        Ok((*self.get_arc(signal)?).clone())
    }

    /// Stages an authoritative atom write.
    pub fn set<T: Send + Sync + 'static>(
        &mut self,
        atom: SyncAtom<T>,
        value: T,
    ) -> Result<(), DraftError> {
        self.check_open()?;
        self.scope.atom_snapshot(atom.id())?;
        self.writes.insert(atom.id(), Arc::new(value));
        Ok(())
    }

    /// Stages a transformation of the latest draft value.
    pub fn update<T: Send + Sync + 'static>(
        &mut self,
        atom: SyncAtom<T>,
        update: impl FnOnce(&T) -> T,
    ) -> Result<(), DraftError> {
        let prev = self.get_arc(atom)?;
        self.set(atom, update(&prev))
    }

    /// Publishes all staged writes atomically.
    pub fn commit(&mut self) -> Result<(), DraftError> {
        self.finish(false, None, &BTreeSet::new(), &StagedWrites::new())
    }

    /// Publishes only when every captured atom revision still matches.
    pub fn commit_verified(&mut self) -> Result<(), DraftError> {
        self.finish(true, None, &BTreeSet::new(), &StagedWrites::new())
    }

    fn finish(
        &mut self,
        verify: bool,
        seq: Option<u64>,
        touched: &BTreeSet<NodeId>,
        staged: &StagedWrites,
    ) -> Result<(), DraftError> {
        self.check_open()?;
        self.closed = true;
        let _guards = core::mem::take(&mut self.guards);
        let reads: Vec<_> = if verify {
            for &id in self.reads.keys() {
                self.scope.refresh_external(id);
            }
            self.reads.values().map(|(version, _)| *version).collect()
        } else {
            Vec::new()
        };
        self.reads.clear();
        let writes = core::mem::take(&mut self.writes);
        let ids: BTreeSet<_> = writes
            .keys()
            .chain(touched)
            .chain(staged.keys())
            .copied()
            .collect();
        loop {
            let mut changes = Vec::with_capacity(ids.len());
            let mut merged = Vec::with_capacity(staged.len());
            for &id in &ids {
                let snapshot = match self.scope.atom_snapshot(id) {
                    Err(CoreError::Disposed)
                        if !writes.contains_key(&id) && !staged.contains_key(&id) =>
                    {
                        continue;
                    }
                    other => other?,
                };
                let base = if let Some(write) = staged.get(&id) {
                    let Some(next) = write.merge(snapshot.committed()) else {
                        return Err(DraftError::StmConflict { node: id });
                    };
                    merged.push((write, Arc::clone(&next)));
                    Some(next)
                } else {
                    writes.get(&id).cloned()
                };
                changes.push(
                    if let Some(seq) = seq
                        && touched.contains(&id)
                    {
                        snapshot.without_layer(seq, base)?
                    } else {
                        snapshot.with_base(base.expect("write target"))?
                    },
                );
            }
            let mut installed = false;
            let mut panics = CallbackPanics::default();
            let mut outcome = Ok(None);
            panics.run(|| {
                outcome = self.scope.publish_atoms_with(&changes, &reads, false, || {
                    installed = true;
                    let mut panics = CallbackPanics::default();
                    for (write, value) in &merged {
                        panics.run(|| write.installed(value));
                    }
                    panics.finish();
                });
            });
            if installed {
                for (write, _) in &merged {
                    panics.run(|| write.settled());
                }
            }
            panics.finish();
            match outcome {
                Ok(None) => return Ok(()),
                Ok(Some(_)) => {}
                Err(CoreError::Disposed) if seq.is_some() => {
                    for &id in writes.keys().chain(staged.keys()) {
                        self.scope.atom_snapshot(id)?;
                    }
                    self.scope.publish_atoms(&[], &reads, false)?;
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
            if let Some(node) = self.scope.publish_atoms(&[], &reads, false)? {
                return Err(DraftError::StmConflict { node });
            }
        }
    }

    /// Discards all staged writes and captured snapshots.
    pub fn discard(&mut self) {
        self.closed = true;
        self.reads.clear();
        self.writes.clear();
        self.guards.clear();
    }
}

/// Staging view for the authoritative part of a sync optimistic settlement.
///
/// Only the owning layer can publish the staged writes together with layer removal.
///
/// ```compile_fail
/// use zwire_tx::SyncSettlement;
/// fn publish_early(stage: &mut SyncSettlement<'_>) { stage.commit().unwrap(); }
/// ```
#[derive(Debug)]
pub struct SyncSettlement<'a> {
    draft: &'a mut SyncDraft,
}

impl SyncSettlement<'_> {
    /// Reads a captured or previously staged value.
    pub fn get<T: Clone + Send + Sync + 'static>(
        &mut self,
        signal: impl Into<SyncSignal<T>>,
    ) -> Result<T, DraftError> {
        self.draft.get(signal)
    }

    /// Reads a captured or staged value without cloning its payload.
    pub fn get_arc<T: Send + Sync + 'static>(
        &mut self,
        signal: impl Into<SyncSignal<T>>,
    ) -> Result<Arc<T>, DraftError> {
        self.draft.get_arc(signal)
    }

    /// Stages an authoritative value.
    pub fn set<T: Send + Sync + 'static>(
        &mut self,
        atom: SyncAtom<T>,
        value: T,
    ) -> Result<(), DraftError> {
        self.draft.set(atom, value)
    }

    /// Stages a transformation of a captured value.
    pub fn update<T: Send + Sync + 'static>(
        &mut self,
        atom: SyncAtom<T>,
        update: impl FnOnce(&T) -> T,
    ) -> Result<(), DraftError> {
        self.draft.update(atom, update)
    }
}

/// A creation-ordered rebaseable optimistic layer over sync atoms.
#[derive(Debug)]
pub struct SyncOptimisticLayer {
    scope: SyncScope,
    seq: u64,
    active: bool,
    touched: BTreeSet<NodeId>,
}

impl SyncOptimisticLayer {
    /// Starts a new layer. Creation order controls replay for overlapping layers.
    pub fn new(scope: &SyncScope) -> Self {
        Self {
            scope: scope.clone(),
            seq: scope.extension_token(),
            active: true,
            touched: BTreeSet::new(),
        }
    }
    /// Whether the layer still accepts intents.
    pub const fn is_active(&self) -> bool {
        self.active
    }
    /// Converts the layer into an auto-reverting guard.
    pub const fn into_guard(self) -> SyncOptimisticGuard {
        SyncOptimisticGuard { layer: self }
    }
    /// Adds a pure transformer. It can run again during rebase or a concurrent retry.
    pub fn update<T: Send + Sync + 'static>(
        &mut self,
        atom: SyncAtom<T>,
        update: impl Fn(&T) -> T + Send + Sync + 'static,
    ) {
        if !self.active {
            return;
        }
        let id = atom.id();
        let f = Arc::new(update);
        self.touched.insert(id);
        while let Ok(snapshot) = self.scope.atom_snapshot(id) {
            let f = Arc::clone(&f);
            let change = snapshot
                .with_intent(self.seq, move |prev| {
                    Arc::new(f(prev.downcast_ref::<T>().expect("typed atom")))
                })
                .expect("typed intent");
            if !matches!(
                self.scope
                    .publish_atoms(core::slice::from_ref(&change), &[], false),
                Ok(Some(_))
            ) {
                break;
            }
        }
    }
    /// Removes this layer's intents together, preserving every sibling layer.
    pub fn revert(&mut self) {
        if self.active {
            self.active = false;
            let touched = core::mem::take(&mut self.touched);
            self.rollback(&touched);
        }
    }

    fn rollback(&self, touched: &BTreeSet<NodeId>) {
        let repair = || {
            let mut first_panic = None;
            loop {
                let mut changes = Vec::new();
                for &id in touched {
                    if let Ok(snapshot) = self.scope.atom_snapshot(id)
                        && let Some(change) = snapshot
                            .rollback_layer(self.seq, &mut first_panic)
                            .expect("typed optimistic intent")
                    {
                        changes.push(change);
                    }
                }
                if changes.is_empty() {
                    break;
                }
                match self.scope.publish_atoms(&changes, &[], false) {
                    Ok(None) => break,
                    // A racing writer or disposer changed a snapshot. Prepare a fresh fold.
                    Ok(Some(_)) | Err(CoreError::Disposed) => {}
                    Err(error) => panic!("invalid rollback snapshot: {error}"),
                }
            }
            if let Some(payload) = first_panic {
                resume_unwind(payload);
            }
        };
        // Graph repair still runs during unwinding; a secondary subscriber/transform
        // panic must never replace the original failure or abort the process.
        if thread::panicking() {
            drop(catch_unwind(AssertUnwindSafe(repair)));
        } else {
            repair();
        }
    }

    /// Removes all intents in this layer.
    pub fn settle(&mut self) {
        self.revert();
    }

    /// Atomically removes this layer and publishes staged authoritative writes.
    ///
    /// An error, read-set conflict, or panic during staging discards all writes and
    /// reverts this layer. Other layers rebase over the latest committed values.
    ///
    /// Writes staged through [`SyncSettlement`] take part, and so do edits of transactional
    /// collections. A direct [`SyncScope::set`] inside `stage` commits at once, along with what
    /// effects write in response.
    pub fn settle_with(
        &mut self,
        stage: impl FnOnce(&mut SyncSettlement<'_>) -> Result<(), DraftError>,
    ) -> Result<(), DraftError> {
        if !self.active {
            return Ok(());
        }
        self.active = false;
        let touched = core::mem::take(&mut self.touched);
        let rollback = DropGuard::new(&touched, |ids| self.rollback(ids));
        let mut draft = SyncDraft::new(&self.scope);
        let stages = SyncStages::of(&self.scope);
        let (staged, writes) = stages.stage(|| stage(&mut SyncSettlement { draft: &mut draft }));
        staged?;
        draft.finish(true, Some(self.seq), &touched, &writes)?;
        let _ = DropGuard::dismiss(rollback);
        Ok(())
    }
}

/// RAII ownership of a sync optimistic layer. Dropping it reverts outstanding intents.
#[derive(Debug)]
#[must_use = "bind the guard to retain its optimistic layer"]
pub struct SyncOptimisticGuard {
    layer: SyncOptimisticLayer,
}

impl SyncOptimisticGuard {
    /// Starts a new guarded layer.
    pub fn new(scope: &SyncScope) -> Self {
        SyncOptimisticLayer::new(scope).into_guard()
    }
    /// Adds a pure rebaseable optimistic transformation.
    pub fn update<T: Send + Sync + 'static>(
        &mut self,
        atom: SyncAtom<T>,
        update: impl Fn(&T) -> T + Send + Sync + 'static,
    ) {
        self.layer.update(atom, update);
    }
    /// Reverts all remaining intents.
    pub fn revert(&mut self) {
        self.layer.revert();
    }
    /// Removes all remaining intents.
    pub fn settle(&mut self) {
        self.layer.settle();
    }
    /// Atomically settles this layer with staged authoritative writes.
    pub fn settle_with(
        &mut self,
        stage: impl FnOnce(&mut SyncSettlement<'_>) -> Result<(), DraftError>,
    ) -> Result<(), DraftError> {
        self.layer.settle_with(stage)
    }
}
impl Drop for SyncOptimisticGuard {
    fn drop(&mut self) {
        self.revert();
    }
}
