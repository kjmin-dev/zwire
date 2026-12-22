//! Ordered delivery of committed row changes.
//!
//! A collection pushes its changes at the commit point, before it notifies any signal, and
//! drains the queue afterwards. A write made by a listener or an effect (or by another thread)
//! therefore queues behind the change being delivered, and every listener sees commit order.
use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::mem::DropGuard;

use zwire_core::CleanupFn;
use zwire_core::internal::CallbackPanics;

/// Identifies the bridge handle a change was applied through; [`LOCAL`] for every other write.
pub(crate) type Origin = usize;
pub(crate) const LOCAL: Origin = 0;

/// Stable identity of a collection handle owned by a sync bridge.
#[cfg(all(feature = "collections", feature = "protocol"))]
pub(crate) fn origin_of<C>(handle: &C) -> Origin {
    core::ptr::from_ref(handle).addr()
}

struct Listener<L> {
    token: u64,
    /// Batches up to this sequence number were committed before the subscription.
    since: u64,
    /// Handle whose own inbound patches this listener must not see again.
    origin: Origin,
    notify: L,
}

struct Batch<Q> {
    seq: u64,
    origin: Origin,
    changes: Q,
}

struct Feed<L, Q> {
    listeners: Vec<Listener<L>>,
    queue: VecDeque<Batch<Q>>,
    seq: u64,
    draining: bool,
}

impl<L: Clone, Q> Feed<L, Q> {
    const fn new() -> Self {
        Self {
            listeners: Vec::new(),
            queue: VecDeque::new(),
            seq: 0,
            draining: false,
        }
    }

    fn add(&mut self, token: u64, origin: Origin, notify: L) {
        self.listeners.push(Listener {
            token,
            since: self.seq,
            origin,
            notify,
        });
    }

    /// Returns the removed listener so that its captures are dropped outside the guard.
    fn remove(&mut self, token: u64) -> Option<Listener<L>> {
        let at = self.listeners.iter().position(|l| l.token == token)?;
        Some(self.listeners.remove(at))
    }

    fn push(&mut self, origin: Origin, changes: Q) {
        self.seq += 1;
        self.queue.push_back(Batch {
            seq: self.seq,
            origin,
            changes,
        });
    }

    fn start(&mut self) -> bool {
        !self.queue.is_empty() && !core::mem::replace(&mut self.draining, true)
    }

    /// Takes the next batch and its audience, or ends the drain when the queue is empty.
    fn next(&mut self) -> Option<(Q, Vec<L>)> {
        let Some(batch) = self.queue.pop_front() else {
            self.draining = false;
            return None;
        };
        let audience = self
            .listeners
            .iter()
            .filter(|l| l.since < batch.seq && (batch.origin == LOCAL || l.origin != batch.origin))
            .map(|l| l.notify.clone())
            .collect();
        Some((batch.changes, audience))
    }
}

type LocalListener<C> = Rc<dyn Fn(&[C])>;

/// Change feed of a single-threaded collection.
pub(crate) struct ChangeFeed<C: 'static> {
    feed: RefCell<Feed<LocalListener<C>, Vec<C>>>,
    origin: Cell<Origin>,
}

impl<C: 'static> ChangeFeed<C> {
    pub(crate) fn new() -> Rc<Self> {
        Rc::new(Self {
            feed: RefCell::new(Feed::new()),
            origin: Cell::new(LOCAL),
        })
    }

    pub(crate) fn subscribe(
        self: &Rc<Self>,
        token: u64,
        origin: Origin,
        listener: LocalListener<C>,
    ) -> CleanupFn {
        self.feed.borrow_mut().add(token, origin, listener);
        let weak = Rc::downgrade(self);
        Box::new(move || {
            if let Some(this) = weak.upgrade() {
                let removed = this.feed.borrow_mut().remove(token);
                drop(removed);
            }
        })
    }

    /// Whether commits have to record their changes.
    pub(crate) fn is_active(&self) -> bool {
        !self.feed.borrow().listeners.is_empty()
    }

    /// Origin attributed to changes pushed right now.
    #[cfg(all(feature = "collections", feature = "tx"))]
    pub(crate) const fn origin(&self) -> Origin {
        self.origin.get()
    }

    /// Attributes every change pushed by `f` to `origin`.
    #[cfg(all(feature = "collections", any(feature = "protocol", feature = "tx")))]
    pub(crate) fn with_origin<R>(&self, origin: Origin, f: impl FnOnce() -> R) -> R {
        let _restore = DropGuard::new(self.origin.replace(origin), |prev| self.origin.set(prev));
        f()
    }

    /// Queues `changes` in commit order. Call at the commit point, before running user code.
    pub(crate) fn push(&self, changes: Vec<C>) {
        self.push_from(self.origin.get(), changes);
    }

    pub(crate) fn push_from(&self, origin: Origin, changes: Vec<C>) {
        if !changes.is_empty() {
            self.feed.borrow_mut().push(origin, changes);
        }
    }

    /// Runs `notify`, then delivers everything queued, even if `notify` panics.
    ///
    /// Writes made meanwhile are local ones, even while a bridge applies a patch.
    pub(crate) fn deliver_after(&self, notify: impl FnOnce()) {
        let _restore = DropGuard::new(self.origin.replace(LOCAL), |prev| self.origin.set(prev));
        if self.feed.borrow().queue.is_empty() {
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
        if !self.feed.borrow_mut().start() {
            return;
        }
        let guard = DropGuard::new(self, |this| this.feed.borrow_mut().draining = false);
        let mut panics = CallbackPanics::default();
        loop {
            let next = self.feed.borrow_mut().next();
            let Some((changes, audience)) = next else {
                break;
            };
            for listener in audience {
                panics.run(|| listener(&changes));
            }
        }
        let _ = DropGuard::dismiss(guard);
        panics.finish();
    }
}

#[cfg(feature = "sync")]
mod sync_feed {
    use alloc::boxed::Box;
    use alloc::sync::Arc;
    use alloc::vec::Vec;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex, MutexGuard, PoisonError};

    use zwire_core::SyncCleanupFn;
    use zwire_core::internal::CallbackPanics;

    use super::{Feed, Origin};

    type SyncListener<C> = Arc<dyn Fn(&[C]) + Send + Sync>;

    /// Change feed of a thread-safe collection.
    ///
    /// One thread drains at a time, so a writer can return while another thread is still
    /// delivering its change. `Q` is the queued form of a commit, which [`Self::deliver_after`]
    /// expands outside every lock.
    pub(crate) struct SyncChangeFeed<C: 'static, Q> {
        feed: Mutex<Feed<SyncListener<C>, Q>>,
        listeners: AtomicUsize,
    }

    impl<C: 'static, Q: Send + 'static> SyncChangeFeed<C, Q> {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                feed: Mutex::new(Feed::new()),
                listeners: AtomicUsize::new(0),
            })
        }

        fn lock(&self) -> MutexGuard<'_, Feed<SyncListener<C>, Q>> {
            self.feed.lock().unwrap_or_else(PoisonError::into_inner)
        }

        pub(crate) fn subscribe(
            self: &Arc<Self>,
            token: u64,
            origin: Origin,
            listener: SyncListener<C>,
        ) -> SyncCleanupFn {
            self.lock().add(token, origin, listener);
            self.listeners.fetch_add(1, Ordering::SeqCst);
            let weak = Arc::downgrade(self);
            Box::new(move || {
                if let Some(this) = weak.upgrade() {
                    let removed = this.lock().remove(token);
                    if removed.is_some() {
                        this.listeners.fetch_sub(1, Ordering::SeqCst);
                    }
                    drop(removed);
                }
            })
        }

        /// Whether commits have to record their changes. Check under the collection's lock.
        pub(crate) fn is_active(&self) -> bool {
            self.listeners.load(Ordering::SeqCst) != 0
        }

        /// Queues a commit. Call under the collection's write lock so the queue keeps commit
        /// order.
        pub(crate) fn push(&self, origin: Origin, changes: Q) {
            self.lock().push(origin, changes);
        }

        /// Runs `notify`, then delivers everything queued, even if `notify` panics. A batch
        /// queued while another thread drains is delivered by that thread.
        pub(crate) fn deliver_after(&self, notify: impl FnOnce(), expand: impl Fn(Q) -> Vec<C>) {
            if !self.is_active() {
                notify();
                return;
            }
            let mut panics = CallbackPanics::default();
            panics.run(notify);
            if self.lock().start() {
                loop {
                    let next = self.lock().next();
                    let Some((changes, audience)) = next else {
                        break;
                    };
                    // Also contains panics of rows dropped with the batch.
                    panics.run(|| {
                        if audience.is_empty() {
                            drop(changes);
                            return;
                        }
                        let changes = expand(changes);
                        let mut listeners = CallbackPanics::default();
                        for listener in audience {
                            listeners.run(|| listener(&changes));
                        }
                        listeners.finish();
                    });
                }
            }
            panics.finish();
        }
    }
}
#[cfg(feature = "sync")]
pub(crate) use sync_feed::SyncChangeFeed;
