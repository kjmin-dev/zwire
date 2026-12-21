//! Monomorphized structural projections into a reactive atom.
use zwire_core::{Atom, Computed, Scope};
#[cfg(feature = "sync")]
use zwire_core::{SyncAtom, SyncComputed, SyncScope};

/// Typed projection into a field or substructure of a source value.
/// Implementations can be zero-sized and compose by forwarding both projections.
pub trait Lens<S: 'static, A: 'static>: 'static {
    /// Borrows the focused value inside the source.
    fn view<'a>(&self, source: &'a S) -> &'a A;

    /// Mutably borrows the same focused value inside the source.
    fn view_mut<'a>(&self, source: &'a mut S) -> &'a mut A;

    /// Reads without cloning either the source or its field.
    fn with<R>(&self, scope: &Scope, source: Atom<S>, read: impl FnOnce(&A) -> R) -> R {
        scope.with(source, |s| read(self.view(s)))
    }

    /// Applies a focused mutation using a clone of the current source value.
    fn update(&self, scope: &Scope, source: Atom<S>, write: impl FnOnce(&mut A))
    where
        S: Clone,
    {
        scope.mutate(source, |s| write(self.view_mut(s)));
    }

    /// Allocates a computed emitting changes to just this field.
    fn signal(self, scope: &Scope, source: Atom<S>) -> Computed<A>
    where
        A: Clone + PartialEq,
        Self: Sized,
    {
        scope.computed(move |cx| cx.with(source, |s| self.view(s).clone()))
    }

    /// Reads a focused field on a thread-safe [`SyncScope`] without cloning.
    #[cfg(feature = "sync")]
    fn sync_with<R>(&self, scope: &SyncScope, source: SyncAtom<S>, read: impl FnOnce(&A) -> R) -> R
    where
        S: Send + Sync,
    {
        scope.with(source, |s| read(self.view(s)))
    }

    /// Applies a focused mutation on a thread-safe [`SyncScope`].
    #[cfg(feature = "sync")]
    fn sync_update(&self, scope: &SyncScope, source: SyncAtom<S>, mut write: impl FnMut(&mut A))
    where
        S: Clone + Send + Sync,
    {
        scope.mutate(source, |s| write(self.view_mut(s)));
    }

    /// Allocates a thread-safe [`SyncComputed<A>`] emitting changes to just this field.
    #[cfg(feature = "sync")]
    fn sync_signal(self, scope: &SyncScope, source: SyncAtom<S>) -> SyncComputed<A>
    where
        S: Send + Sync,
        A: Clone + PartialEq + Send + Sync,
        Self: Send + Sync + Sized,
    {
        scope.computed(move |cx| cx.with(source, |s| self.view(s).clone()))
    }
}
