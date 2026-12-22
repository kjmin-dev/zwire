//! Thread-safe transactions stage values outside the arena and publish in one atomic commit.
use crate::{DraftBase, DraftError};
use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::{mem::DropGuard, panic::AssertUnwindSafe};
use std::collections::HashMap;
use std::panic::{catch_unwind, resume_unwind};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};
use zwire_core::internal::{CallbackPanics, SyncReadVersion, SyncVal};
use zwire_core::{CoreError, NodeId, SyncAtom, SyncScope, SyncSignal};

type SettledFn = Box<dyn FnOnce() + Send>;

/// Settlements being staged, innermost last, for each thread.
#[derive(Default)]
struct Settlements(Mutex<HashMap<ThreadId, Vec<(u64, Vec<SettledFn>)>>>);

impl Settlements {
    fn lock(&self) -> MutexGuard<'_, HashMap<ThreadId, Vec<(u64, Vec<SettledFn>)>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn begin(&self, token: u64) {
        self.lock()
            .entry(thread::current().id())
            .or_default()
            .push((token, Vec::new()));
    }

    /// Ends the innermost settlement of this thread and returns its deferred work.
    fn end(&self) -> Vec<SettledFn> {
        let mut stacks = self.lock();
        let id = thread::current().id();
        let Some(stack) = stacks.get_mut(&id) else {
            return Vec::new();
        };
        let ended = stack.pop();
        if stack.is_empty() {
            stacks.remove(&id);
        }
        ended.map_or_default(|(_, work)| work)
    }
}

/// Tokens of the settlements the current thread is staging on `scope`, innermost last.
///
/// Companions with state outside the arena use it to keep that state staged until the
/// settlement publishes.
pub fn settlement_stack(scope: &SyncScope) -> Vec<u64> {
    scope
        .extension(Settlements::default)
        .lock()
        .get(&thread::current().id())
        .map_or_default(|stack| stack.iter().map(|(token, _)| *token).collect())
}

/// Runs `commit` when the innermost settlement of the current thread publishes, before any
/// observer or effect sees it. If the settlement fails, or there is none, `commit` is dropped
/// without running.
pub fn on_settled(scope: &SyncScope, commit: impl FnOnce() + Send + 'static) {
    let settlements = scope.extension(Settlements::default);
    if let Some((_, work)) = settlements
        .lock()
        .get_mut(&thread::current().id())
        .and_then(|stack| stack.last_mut())
    {
        work.push(Box::new(commit));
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
        let value = self
            .scope
            .clone()
            .evaluate_overlay(signal.into().id(), |id| self.read_atom(id))?;
        value
            .downcast::<T>()
            .map_err(|_| CoreError::TypeMismatch.into())
    }

    fn read_atom(&mut self, id: NodeId) -> Result<SyncVal, CoreError> {
        let val = if let Some(next) = self.writes.get(&id) {
            Arc::clone(next)
        } else {
            if let alloc::collections::btree_map::Entry::Vacant(entry) = self.reads.entry(id) {
                self.scope.refresh_external(id);
                let snapshot = self.scope.atom_snapshot(id)?;
                let effective = self.base == DraftBase::Effective;
                entry.insert((
                    snapshot.read_version(effective),
                    Arc::clone(if effective {
                        snapshot.effective()
                    } else {
                        snapshot.committed()
                    }),
                ));
            }
            Arc::clone(&self.reads[&id].1)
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
        self.finish(false, None, &BTreeSet::new(), || {})
    }

    /// Publishes only when every captured atom revision still matches.
    pub fn commit_verified(&mut self) -> Result<(), DraftError> {
        self.finish(true, None, &BTreeSet::new(), || {})
    }

    fn finish(
        &mut self,
        verify: bool,
        seq: Option<u64>,
        touched: &BTreeSet<NodeId>,
        on_publish: impl FnOnce(),
    ) -> Result<(), DraftError> {
        self.check_open()?;
        self.closed = true;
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
        let ids: BTreeSet<_> = writes.keys().chain(touched).copied().collect();
        let mut on_publish = Some(on_publish);
        let mut companion = || {
            if let Some(f) = on_publish.take() {
                f();
            }
        };
        loop {
            let mut changes = Vec::with_capacity(ids.len());
            for &id in &ids {
                let snapshot = match self.scope.atom_snapshot(id) {
                    Err(CoreError::Disposed) if !writes.contains_key(&id) => continue,
                    other => other?,
                };
                let base = writes.get(&id).cloned();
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
            match self
                .scope
                .publish_atoms_with(&changes, &reads, false, &mut companion)
            {
                Ok(None) => return Ok(()),
                Ok(Some(_)) => {}
                Err(CoreError::Disposed) if seq.is_some() => {
                    for &id in writes.keys() {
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
    /// Only writes staged through [`SyncSettlement`] take part, along with companion state
    /// deferred by [`on_settled`]. A direct [`SyncScope::set`] inside `stage` commits at once.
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
        let settlements = self.scope.extension(Settlements::default);
        settlements.begin(self.seq);
        let deferred = {
            let staging = DropGuard::new(&*settlements, |s| drop(s.end()));
            stage(&mut SyncSettlement { draft: &mut draft })?;
            DropGuard::dismiss(staging).end()
        };
        draft.finish(true, Some(self.seq), &touched, || {
            let mut panics = CallbackPanics::default();
            for commit in deferred {
                panics.run(commit);
            }
            panics.finish();
        })?;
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
