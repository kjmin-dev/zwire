//! Arena-backed hierarchical ownership for dynamic signal graphs.
use alloc::boxed::Box;

use crate::{Atom, CleanupFn, Computed, EvalContext, OwnerId, Scope, Signal, Subscription};
#[cfg(feature = "sync")]
use crate::{
    SyncAtom, SyncCleanupFn, SyncComputed, SyncEvalContext, SyncScope, SyncSignal, SyncSubscription,
};

macro_rules! owner {
    (
        $name:ident,
        $scope:ident,
        $signal:ident,
        $atom:ident,
        $computed:ident,
        $context:ident,
        $sub:ident,
        $cleanup:ident
        $(, $bound:ident)*
    ) => {
        /// RAII handle to an arena-backed reactive owner node in a single scope.
        ///
        /// Disposing an owner cascades bottom-up in LIFO order to all child owners, tracked
        /// subscriptions, registered `on_cleanup` callbacks, and owned signal nodes.
        #[derive(Debug)]
        #[must_use = "hold the owner for the lifetime of its owned resources"]
        pub struct $name<'a> {
            scope: &'a $scope,
            id: OwnerId,
        }

        impl $scope {
            /// Creates a root owner for dynamically allocated nodes, subscriptions, and cleanups.
            pub fn owner(&self) -> $name<'_> {
                $name {
                    scope: self,
                    id: self.alloc_owner(None),
                }
            }

            /// Creates an arena-backed root owner (alias for [`Self::owner`]).
            pub fn create_root(&self) -> $name<'_> {
                self.owner()
            }
        }

        impl<'a> $name<'a> {
            /// Returns the generational [`OwnerId`] of this owner in the scope's owner arena.
            #[inline]
            pub const fn id(&self) -> OwnerId {
                self.id
            }

            /// Returns `true` if this owner has already been disposed.
            #[inline]
            pub fn is_disposed(&self) -> bool {
                self.scope.owner_is_disposed(self.id)
            }

            /// Creates a lexically scoped child owner bound to this owner's borrow lifetime.
            ///
            /// Disposing the parent also cascades to this child if it is still live.
            pub fn child(&self) -> $name<'_> {
                $name {
                    scope: self.scope,
                    id: self.scope.alloc_owner(Some(self.id)),
                }
            }

            /// Creates a runtime child owner whose Rust lifetime is tied to the scope rather than
            /// `&self`, allowing parent disposal to cascade bottom-up LIFO at runtime.
            pub fn child_root(&self) -> $name<'a> {
                $name {
                    scope: self.scope,
                    id: self.scope.alloc_owner(Some(self.id)),
                }
            }

            /// Registers an existing scope-bound node for disposal with this owner.
            pub fn track<T: 'static $(+ $bound)*>(&mut self, signal: impl Into<$signal<T>>) {
                self.scope.owner_track_node(self.id, signal.into().id());
            }

            /// Registers an existing subscription for automatic unsubscription with this owner.
            pub fn track_subscription(&mut self, sub: $sub) {
                self.scope.owner_track_sub(self.id, sub);
            }

            /// Registers a cleanup callback invoked in LIFO order when this owner is disposed.
            pub fn on_cleanup(&mut self, cleanup: impl FnOnce() + 'static $(+ $bound)*) {
                self.scope.owner_on_cleanup(self.id, Box::new(cleanup));
            }

            /// Allocates a writable atom managed by this owner.
            pub fn atom<T: PartialEq + 'static $(+ $bound)*>(&mut self, value: T) -> $atom<T> {
                let atom = self.scope.atom(value);
                self.track(atom);
                atom
            }

            /// Allocates a computed managed by this owner.
            pub fn computed<T: PartialEq + 'static $(+ $bound)*>(
                &mut self,
                read: impl Fn(&$context<'_>) -> T + 'static $(+ $bound)*,
            ) -> $computed<T> {
                let computed = self.scope.computed(read);
                self.track(computed);
                computed
            }

            /// Registers an auto-tracking effect owned by this owner.
            pub fn effect(
                &mut self,
                f: impl Fn(&$context<'_>) -> Option<$cleanup> + 'static $(+ $bound)*,
            ) {
                let sub = self.scope.effect(f);
                self.track_subscription(sub);
            }

            /// Subscribes to `sig` for the lifetime of this owner.
            pub fn subscribe<T: 'static $(+ $bound)*>(
                &mut self,
                sig: impl Into<$signal<T>>,
                listener: impl Fn(&T) + 'static $(+ $bound)*,
            ) {
                let sub = self.scope.subscribe(sig, listener);
                self.track_subscription(sub);
            }

            /// Runs `f` and catches any unwinding panic, routing its message to `handler`.
            #[cfg(feature = "std")]
            pub fn catch_error<R>(
                &mut self,
                f: impl FnOnce(&mut Self) -> R,
                handler: impl FnOnce(&str),
            ) -> Option<R> {
                match std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| f(self))) {
                    Ok(value) => Some(value),
                    Err(payload) => {
                        let msg = payload
                            .downcast_ref::<&str>()
                            .copied()
                            .or_else(|| payload.downcast_ref::<alloc::string::String>().map(alloc::string::String::as_str))
                            .unwrap_or("panic");
                        handler(msg);
                        None
                    }
                }
            }

            /// Disposes this owner and cascades bottom-up LIFO to all child owners, subscriptions,
            /// cleanups, and owned nodes inside a single batch. Safe to call repeatedly.
            pub fn dispose(&mut self) {
                self.scope.dispose_owner(self.id);
            }
        }

        impl Drop for $name<'_> {
            fn drop(&mut self) {
                self.dispose();
            }
        }
    };
}

owner!(
    Owner,
    Scope,
    Signal,
    Atom,
    Computed,
    EvalContext,
    Subscription,
    CleanupFn
);
#[cfg(feature = "sync")]
owner!(
    SyncOwner,
    SyncScope,
    SyncSignal,
    SyncAtom,
    SyncComputed,
    SyncEvalContext,
    SyncSubscription,
    SyncCleanupFn,
    Send,
    Sync
);

/// RAII wrapper pairing a [`Scope`] with a domain value created inside it.
///
/// Dropping `Scoped<T>` automatically calls [`Scope::dispose_scope`].
#[derive(Debug)]
#[must_use = "dropping Scoped<T> immediately disposes its scope"]
pub struct Scoped<T> {
    scope: Scope,
    value: T,
}

impl<T> Scoped<T> {
    /// Creates a new [`Scope`] and builds `T` inside it.
    pub fn new(factory: impl FnOnce(&Scope) -> T) -> Self {
        let scope = Scope::new();
        let value = factory(&scope);
        Self { scope, value }
    }

    /// Creates a child [`Scope`] bound to `parent` and builds `T` inside it.
    pub fn in_parent(parent: &Scope, factory: impl FnOnce(&Scope) -> T) -> Self {
        let scope = parent.child_scope();
        let value = factory(&scope);
        Self { scope, value }
    }

    /// Returns a reference to the owned [`Scope`].
    #[inline]
    pub const fn scope(&self) -> &Scope {
        &self.scope
    }

    /// Disposes the underlying scope immediately.
    #[inline]
    pub fn dispose(&mut self) {
        self.scope.dispose_scope();
    }
}

impl<T> core::ops::Deref for Scoped<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl<T> core::ops::DerefMut for Scoped<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.value
    }
}

impl<T> Drop for Scoped<T> {
    fn drop(&mut self) {
        self.scope.dispose_scope();
    }
}

/// Thread-safe RAII wrapper pairing a [`SyncScope`] with a domain value created inside it.
///
/// Dropping `SyncScoped<T>` automatically calls [`SyncScope::dispose_scope`].
#[cfg(feature = "sync")]
#[derive(Debug)]
#[must_use = "dropping SyncScoped<T> immediately disposes its scope"]
pub struct SyncScoped<T> {
    scope: SyncScope,
    value: T,
}

#[cfg(feature = "sync")]
impl<T> SyncScoped<T> {
    /// Creates a new [`SyncScope`] and builds `T` inside it.
    pub fn new(factory: impl FnOnce(&SyncScope) -> T) -> Self {
        let scope = SyncScope::new();
        let value = factory(&scope);
        Self { scope, value }
    }

    /// Creates a child [`SyncScope`] bound to `parent` and builds `T` inside it.
    pub fn in_parent(parent: &SyncScope, factory: impl FnOnce(&SyncScope) -> T) -> Self {
        let scope = parent.child_scope();
        let value = factory(&scope);
        Self { scope, value }
    }

    /// Returns a reference to the owned [`SyncScope`].
    #[inline]
    pub const fn scope(&self) -> &SyncScope {
        &self.scope
    }

    /// Disposes the underlying scope immediately.
    #[inline]
    pub fn dispose(&mut self) {
        self.scope.dispose_scope();
    }
}

#[cfg(feature = "sync")]
impl<T> core::ops::Deref for SyncScoped<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

#[cfg(feature = "sync")]
impl<T> core::ops::DerefMut for SyncScoped<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.value
    }
}

#[cfg(feature = "sync")]
impl<T> Drop for SyncScoped<T> {
    fn drop(&mut self) {
        self.scope.dispose_scope();
    }
}
