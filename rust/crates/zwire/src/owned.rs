//! Internal nodes that live as long as the handles and signals that read them.
//!
//! The arena keeps a node until it is disposed, and nothing can tell when the last `Copy` handle
//! to it is gone. A closure that reads an internal node therefore captures the node's guard.
use zwire_core::{NodeId, Scope, Signal, WeakScope};

/// Disposes the node behind `handle` when dropped.
pub(crate) struct Owned<H> {
    scope: WeakScope,
    id: NodeId,
    handle: H,
}

impl<H: Copy> Owned<H> {
    pub(crate) fn new<T: 'static>(scope: &Scope, handle: H) -> Self
    where
        H: Into<Signal<T>>,
    {
        Self {
            scope: scope.downgrade(),
            id: handle.into().id(),
            handle,
        }
    }

    pub(crate) const fn handle(&self) -> H {
        self.handle
    }
}

impl<H> Drop for Owned<H> {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.upgrade() {
            scope.dispose_id(self.id);
        }
    }
}

#[cfg(feature = "sync")]
mod sync_owned {
    use zwire_core::{NodeId, SyncScope, SyncSignal, WeakSyncScope};

    /// Disposes the node behind `handle` when dropped, which must happen outside every lock.
    pub(crate) struct SyncOwned<H> {
        scope: WeakSyncScope,
        id: NodeId,
        handle: H,
    }

    impl<H: Copy> SyncOwned<H> {
        pub(crate) fn new<T: Send + Sync + 'static>(scope: &SyncScope, handle: H) -> Self
        where
            H: Into<SyncSignal<T>>,
        {
            Self {
                scope: scope.downgrade(),
                id: handle.into().id(),
                handle,
            }
        }

        pub(crate) const fn handle(&self) -> H {
            self.handle
        }
    }

    impl<H> Drop for SyncOwned<H> {
        fn drop(&mut self) {
            if let Some(scope) = self.scope.upgrade() {
                scope.dispose_id(self.id);
            }
        }
    }
}
#[cfg(feature = "sync")]
pub(crate) use sync_owned::SyncOwned;
