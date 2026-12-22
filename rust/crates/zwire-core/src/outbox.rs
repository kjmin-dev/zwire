//! Ordered hand-over of committed work to user callbacks, shared by many writer threads.
use alloc::collections::VecDeque;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use core::mem::DropGuard;

use crate::callbacks::{callback_depth, run_callback};
use crate::panics::CallbackPanics;

/// Entries that may wait before writers have to wait as well.
const CAPACITY: usize = 64;
/// Entries one call delivers before it hands the rest to another writer.
const BUDGET: usize = 16;

struct State<Q> {
    queue: VecDeque<Q>,
    draining: bool,
    /// The draining thread has used up its budget and wants to be relieved.
    overdue: bool,
    /// Tickets of the threads that wait for their turn, in order of arrival.
    waiting: VecDeque<u64>,
    next_ticket: u64,
    /// The waiting thread the role was handed to. `draining` stays set until it wakes up, so
    /// that no other writer can take the role first and starve it.
    successor: Option<u64>,
}

/// FIFO queue that one thread at a time drains into a callback, outside every lock.
///
/// - Entries are delivered in the order of [`Self::push`]. Push under the lock that orders the
///   commits.
/// - A [`Self::drain`] that finds another thread draining returns at once; that thread delivers
///   its entry. This is also what a callback gets that writes back, so it cannot deadlock.
/// - The queue is bounded: once it is full, `drain` waits for its turn to deliver. Threads that
///   are inside a callback never wait, and only they can exceed the bound.
/// - A call is bounded: a thread that has delivered its share hands over to the one that has
///   waited longest, or else to the next one that calls `drain`. Without either the queue no
///   longer grows, and it finishes the rest.
///
/// A caller must therefore not hold a lock that the callback needs.
pub struct SyncOutbox<Q> {
    state: Mutex<State<Q>>,
    turn: Condvar,
}

impl<Q> core::fmt::Debug for SyncOutbox<Q> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SyncOutbox").finish_non_exhaustive()
    }
}

impl<Q> Default for SyncOutbox<Q> {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                queue: VecDeque::new(),
                draining: false,
                overdue: false,
                waiting: VecDeque::new(),
                next_ticket: 0,
                successor: None,
            }),
            turn: Condvar::new(),
        }
    }
}

impl<Q> SyncOutbox<Q> {
    fn lock(&self) -> MutexGuard<'_, State<Q>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues an entry. Runs no user code.
    pub fn push(&self, entry: Q) {
        self.lock().queue.push_back(entry);
    }

    /// Delivers queued entries in order. Every entry is delivered even if `deliver` panics; the
    /// first panic is resumed at the end.
    pub fn drain(&self, mut deliver: impl FnMut(Q)) {
        let mut state = self.lock();
        if state.draining {
            if callback_depth() > 0 || (state.queue.len() <= CAPACITY && !state.overdue) {
                return;
            }
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            state.waiting.push_back(ticket);
            state = self
                .turn
                .wait_while(state, |s| s.waiting.contains(&ticket))
                .unwrap_or_else(PoisonError::into_inner);
            if state.successor != Some(ticket) {
                // The queue ran empty, so this thread's entry has been delivered.
                return;
            }
            state.successor = None;
        }
        let Some(mut entry) = state.queue.pop_front() else {
            return;
        };
        state.draining = true;
        state.overdue = false;
        drop(state);

        let stop = DropGuard::new(self, |this| {
            let mut state = this.lock();
            state.draining = false;
            state.waiting.clear();
            this.turn.notify_all();
        });
        let mut panics = CallbackPanics::default();
        let mut delivered = 0;
        run_callback(|| {
            loop {
                panics.run(|| deliver(entry));
                delivered += 1;
                let mut state = self.lock();
                if state.queue.is_empty() {
                    // Stop under the same lock, or an entry pushed right now would be stranded.
                    state.draining = false;
                    if !state.waiting.is_empty() {
                        state.waiting.clear();
                        self.turn.notify_all();
                    }
                    break;
                }
                if delivered >= BUDGET {
                    if let Some(successor) = state.waiting.pop_front() {
                        state.successor = Some(successor);
                        self.turn.notify_all();
                        break;
                    }
                    state.overdue = true;
                }
                entry = state.queue.pop_front().expect("queue is not empty");
            }
        });
        let _ = DropGuard::dismiss(stop);
        panics.finish();
    }
}
