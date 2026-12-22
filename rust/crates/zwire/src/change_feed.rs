//! Ordered delivery of committed row changes.
//!
//! A collection pushes its changes at the commit point, before it notifies any signal, and
//! drains the queue afterwards. A write made by a listener or an effect (or by another thread)
//! therefore queues behind the change being delivered, and every listener sees commit order.
//!
//! Changes carry the bridge they came from (`change_origin`), and a listener that a bridge
//! subscribed does not see that bridge's own patches.
use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::mem::DropGuard;

use zwire_core::internal::{CallbackPanics, alloc_token, change_origin, set_change_origin};
use zwire_core::{CleanupFn, Scope, WeakScope};

/// Identifies a bridge; 0 stands for local writes and ordinary listeners.
type Origin = usize;

#[derive(Clone)]
struct Listener<L> {
    token: u64,
    /// Batches up to this sequence number were committed before the subscription.
    since: u64,
    origin: Origin,
    notify: L,
}

impl<L> Listener<L> {
    const fn wants(&self, seq: u64, origin: Origin) -> bool {
        self.since < seq && (origin == 0 || self.origin != origin)
    }
}

/// Changes of one commit. Most have a single one, which needs no allocation.
pub(crate) enum Changes<C> {
    One(C),
    Many(Vec<C>),
}

impl<C> Default for Changes<C> {
    fn default() -> Self {
        Self::Many(Vec::new())
    }
}

impl<C> Changes<C> {
    #[cfg(feature = "collections")]
    pub(crate) fn push(&mut self, change: C) {
        *self = match core::mem::take(self) {
            Self::One(first) => Self::Many(alloc::vec![first, change]),
            Self::Many(all) if all.is_empty() => Self::One(change),
            Self::Many(mut all) => {
                all.push(change);
                Self::Many(all)
            }
        };
    }

    pub(crate) const fn as_slice(&self) -> &[C] {
        match self {
            Self::One(change) => core::slice::from_ref(change),
            Self::Many(all) => all.as_slice(),
        }
    }

    #[cfg(all(feature = "collections", feature = "sync"))]
    pub(crate) fn map<D>(self, f: impl Fn(C) -> D) -> Changes<D> {
        match self {
            Self::One(change) => Changes::One(f(change)),
            Self::Many(all) => Changes::Many(all.into_iter().map(f).collect()),
        }
    }
}

#[cfg(all(feature = "collections", feature = "tx"))]
impl<C> Extend<C> for Changes<C> {
    fn extend<I: IntoIterator<Item = C>>(&mut self, changes: I) {
        for change in changes {
            self.push(change);
        }
    }
}

type LocalListener<C> = Rc<dyn Fn(&[C])>;

struct Batch<Q> {
    seq: u64,
    origin: Origin,
    changes: Q,
}

/// Change feed of a single-threaded collection.
pub(crate) struct ChangeFeed<C: 'static> {
    scope: WeakScope,
    listeners: RefCell<Rc<[Listener<LocalListener<C>>]>>,
    queue: RefCell<VecDeque<Batch<Changes<C>>>>,
    seq: Cell<u64>,
    draining: Cell<bool>,
}

impl<C: 'static> ChangeFeed<C> {
    pub(crate) fn new(scope: &Scope) -> Rc<Self> {
        Rc::new(Self {
            scope: scope.downgrade(),
            listeners: RefCell::new(Rc::new([])),
            queue: RefCell::default(),
            seq: Cell::new(0),
            draining: Cell::new(false),
        })
    }

    pub(crate) fn subscribe(
        self: &Rc<Self>,
        scope: &Scope,
        notify: impl Fn(&[C]) + 'static,
    ) -> CleanupFn {
        let token = alloc_token(scope);
        let mut listeners = self.listeners.borrow().to_vec();
        listeners.push(Listener {
            token,
            since: self.seq.get(),
            origin: change_origin(scope),
            notify: Rc::new(notify),
        });
        drop(self.listeners.replace(listeners.into()));
        let weak = Rc::downgrade(self);
        Box::new(move || {
            if let Some(this) = weak.upgrade() {
                let mut listeners = this.listeners.borrow().to_vec();
                listeners.retain(|l| l.token != token);
                drop(this.listeners.replace(listeners.into()));
            }
        })
    }

    /// Whether commits have to record their changes.
    pub(crate) fn is_active(&self) -> bool {
        !self.listeners.borrow().is_empty()
    }

    /// Queues `changes` in commit order. Call at the commit point, before running user code.
    pub(crate) fn push(&self, changes: Changes<C>) {
        if !changes.as_slice().is_empty() {
            let origin = self.scope.upgrade().map_or(0, |sc| change_origin(&sc));
            self.push_from(origin, changes);
        }
    }

    pub(crate) fn push_from(&self, origin: Origin, changes: Changes<C>) {
        if !changes.as_slice().is_empty() {
            self.seq.update(|n| n + 1);
            self.queue.borrow_mut().push_back(Batch {
                seq: self.seq.get(),
                origin,
                changes,
            });
        }
    }

    /// Runs `notify`, then delivers everything queued, even if `notify` panics.
    pub(crate) fn deliver_after(&self, notify: impl FnOnce()) {
        if self.queue.borrow().is_empty() {
            notify();
            return;
        }
        let mut panics = CallbackPanics::default();
        panics.run(notify);
        panics.run(|| self.drain());
        panics.finish();
    }

    /// Delivers queued batches in order. A nested call leaves them to the active drain.
    pub(crate) fn drain(&self) {
        if self.queue.borrow().is_empty() || self.draining.replace(true) {
            return;
        }
        let _end = DropGuard::new(&self.draining, |draining| draining.set(false));
        // What a listener writes in response is a local change.
        let scope = self.scope.upgrade();
        let previous = scope.as_ref().map(|sc| set_change_origin(sc, 0));
        let _restore = DropGuard::new((scope, previous), |(scope, previous)| {
            if let (Some(scope), Some(previous)) = (scope, previous) {
                set_change_origin(&scope, previous);
            }
        });
        let mut panics = CallbackPanics::default();
        loop {
            let next = self.queue.borrow_mut().pop_front();
            let Some(batch) = next else { break };
            let listeners = Rc::clone(&self.listeners.borrow());
            for listener in listeners.iter() {
                if listener.wants(batch.seq, batch.origin) {
                    panics.run(|| (listener.notify)(batch.changes.as_slice()));
                }
            }
        }
        panics.finish();
    }
}

#[cfg(feature = "sync")]
mod sync_feed {
    use alloc::boxed::Box;
    use alloc::sync::Arc;
    use alloc::vec::Vec;
    use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Mutex, MutexGuard, PoisonError};
    use std::thread::{self, ThreadId};

    use zwire_core::internal::{CallbackPanics, SyncOutbox, run_delivery, sync_change_origin};
    use zwire_core::{SyncCleanupFn, SyncScope};

    use super::{Batch, Changes, Listener};

    type SyncListener<C> = Arc<dyn Fn(&[C]) + Send + Sync>;
    type Listeners<C> = Arc<[Listener<SyncListener<C>>]>;

    /// Which bridge and thread a commit came from.
    #[derive(Clone, Copy)]
    pub(crate) struct Source {
        origin: usize,
        writer: ThreadId,
    }

    impl Source {
        pub(crate) fn current() -> Self {
            Self {
                origin: sync_change_origin(),
                writer: thread::current().id(),
            }
        }
    }

    impl PartialEq for Source {
        fn eq(&self, other: &Self) -> bool {
            self.origin == other.origin && self.writer == other.writer
        }
    }

    /// Change feed of a thread-safe collection. See [`SyncOutbox`] for what it guarantees.
    ///
    /// `Q` is the queued form of a commit, which [`Self::drain`] expands outside every lock.
    pub(crate) struct SyncChangeFeed<C: 'static, Q> {
        listeners: Mutex<Listeners<C>>,
        active: AtomicUsize,
        seq: AtomicU64,
        outbox: SyncOutbox<(ThreadId, Batch<Q>)>,
    }

    impl<C: 'static, Q: Send + 'static> SyncChangeFeed<C, Q> {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                listeners: Mutex::new(Arc::new([])),
                active: AtomicUsize::new(0),
                seq: AtomicU64::new(0),
                outbox: SyncOutbox::default(),
            })
        }

        fn listeners(&self) -> MutexGuard<'_, Listeners<C>> {
            self.listeners
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        }

        /// Replaces the listeners. The previous ones are dropped after the lock is released.
        fn update(&self, change: impl FnOnce(&mut Vec<Listener<SyncListener<C>>>)) {
            let mut listeners = self.listeners();
            let mut next = listeners.to_vec();
            change(&mut next);
            self.active.store(next.len(), Ordering::SeqCst);
            let previous = core::mem::replace(&mut *listeners, next.into());
            drop(listeners);
            drop(previous);
        }

        pub(crate) fn subscribe(
            self: &Arc<Self>,
            scope: &SyncScope,
            notify: impl Fn(&[C]) + Send + Sync + 'static,
        ) -> SyncCleanupFn {
            let token = scope.extension_token();
            self.update(|listeners| {
                listeners.push(Listener {
                    token,
                    since: self.seq.load(Ordering::SeqCst),
                    origin: sync_change_origin(),
                    notify: Arc::new(notify),
                });
            });
            let weak = Arc::downgrade(self);
            Box::new(move || {
                if let Some(this) = weak.upgrade() {
                    this.update(|listeners| listeners.retain(|l| l.token != token));
                }
            })
        }

        /// Whether commits have to record their changes. Check under the collection's lock.
        pub(crate) fn is_active(&self) -> bool {
            self.active.load(Ordering::SeqCst) != 0
        }

        /// Queues a commit. Call under the collection's write lock so the queue keeps commit
        /// order.
        pub(crate) fn push(&self, source: Source, changes: Q) {
            let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            let batch = Batch {
                seq,
                origin: source.origin,
                changes,
            };
            self.outbox.push((source.writer, batch));
        }

        /// Runs `notify`, then [`Self::drain`], even if `notify` panics.
        pub(crate) fn deliver_after(
            &self,
            notify: impl FnOnce(),
            expand: impl Fn(Q) -> Changes<C>,
        ) {
            if !self.is_active() {
                notify();
                return;
            }
            let mut panics = CallbackPanics::default();
            panics.run(notify);
            panics.run(|| self.drain(expand));
            panics.finish();
        }

        /// Delivers what is queued, unless another thread already does.
        pub(crate) fn drain(&self, expand: impl Fn(Q) -> Changes<C>) {
            self.outbox.drain(|(writer, batch)| {
                run_delivery(writer, || {
                    let listeners = Arc::clone(&self.listeners());
                    let mut audience = listeners
                        .iter()
                        .filter(|l| l.wants(batch.seq, batch.origin))
                        .peekable();
                    if audience.peek().is_none() {
                        return;
                    }
                    let changes = expand(batch.changes);
                    let mut panics = CallbackPanics::default();
                    for listener in audience {
                        panics.run(|| (listener.notify)(changes.as_slice()));
                    }
                    panics.finish();
                });
            });
        }
    }
}
#[cfg(feature = "sync")]
pub(crate) use sync_feed::{Source, SyncChangeFeed};
