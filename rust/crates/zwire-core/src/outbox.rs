//! Ordered hand-over of committed work to user callbacks, shared by many writer threads.
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::mem::DropGuard;
use core::time::Duration;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use crate::callbacks::{is_delivering, run_draining};
use crate::panics::CallbackPanics;

/// Entries that may be queued before writers slow down.
const CAPACITY: usize = 64;
/// Queue length at which all waiting writers go on.
const ROOM: usize = CAPACITY / 2;
/// Shortest time between two writers that go on one by one, to save context switches.
const PACE: Duration = Duration::from_micros(100);
/// Time a thread delivers before it hands the rest to a writer that comes along.
const SHIFT: Duration = Duration::from_millis(1);
/// Longest time without any delivery that a writer waits.
const STALL: Duration = Duration::from_millis(50);
/// Most deliveries to let pass before a writer waits again after a stall.
const MAX_BACKOFF: u64 = 1024;
/// Longest time that a writer waits at all.
const PATIENCE: Duration = Duration::from_millis(100);

struct State<Q> {
    queue: VecDeque<Q>,
    draining: bool,
    /// The draining thread has done its share and wants to be relieved.
    overdue: bool,
    /// Threads waiting for room or for their turn, in order of arrival.
    waiting: VecDeque<(u64, Arc<Condvar>)>,
    next_ticket: u64,
    /// The waiting thread the role was handed to. `draining` stays set until it wakes up.
    successor: Option<u64>,
    /// Number of entries taken for delivery so far.
    delivered: u64,
    /// Nobody waits until `delivered` gets here, because waiting has just proved useless.
    resume_at: u64,
    /// Deliveries to let pass after the next stall. Doubles with each one in a row.
    backoff: u64,
}

/// FIFO queue that one thread at a time drains into a callback, outside every lock.
///
/// In order of priority:
///
/// 1. [`Self::drain`] never blocks indefinitely. If the callback makes no progress, for
///    instance because it waits for the calling thread, the call returns after a short timeout
///    and leaves its entry to the draining thread. The next calls then do not wait at all until
///    there has been progress, and need more of it each time that happens again.
/// 2. Entries are delivered in the order of [`Self::push`], and none is left behind: whoever
///    drains goes on until the queue is empty or another thread has taken over. Push under the
///    lock that orders the commits.
/// 3. As far as that allows, the backlog and the work of one call are bounded. A thread that
///    finds the queue full waits for room. One that has delivered for a while hands over to the
///    next thread that calls `drain`.
///
/// A callback may write back: threads inside a delivery only queue their entries.
/// A caller must not hold a lock that the callback needs, because it may have to deliver entries
/// of other threads.
pub struct SyncOutbox<Q> {
    state: Mutex<State<Q>>,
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
                delivered: 0,
                resume_at: 0,
                backoff: 1,
            }),
        }
    }
}

impl<Q> State<Q> {
    /// Whether the calling thread should wait, given that another one is draining.
    fn should_wait(&self) -> bool {
        (self.overdue || self.queue.len() > CAPACITY) && self.delivered >= self.resume_at
    }

    fn release_waiting(&mut self) {
        for (_, waiting) in self.waiting.drain(..) {
            waiting.notify_one();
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
            if is_delivering() || !state.should_wait() {
                return;
            }
            let Some(relieved) = Self::wait_for_turn(state) else {
                return;
            };
            state = relieved;
        }
        let Some(mut entry) = state.queue.pop_front() else {
            state.draining = false;
            return;
        };
        state.delivered += 1;
        state.draining = true;
        state.overdue = false;
        drop(state);

        let stop = DropGuard::new(self, |this| {
            let mut state = this.lock();
            state.draining = false;
            state.release_waiting();
        });
        let mut panics = CallbackPanics::default();
        // Both start with the second entry: most calls deliver a single one.
        let mut started = None;
        let mut released = None;
        run_draining(|| {
            loop {
                panics.run(|| deliver(entry));
                let mut state = self.lock();
                let Some(next) = state.queue.pop_front() else {
                    // Stop under the same lock, or an entry pushed right now would be stranded.
                    state.draining = false;
                    state.release_waiting();
                    break;
                };
                let now = Instant::now();
                state.overdue =
                    state.overdue || now.duration_since(*started.get_or_insert(now)) >= SHIFT;
                if state.overdue
                    && let Some((successor, turn)) = state.waiting.pop_front()
                {
                    state.queue.push_front(next);
                    state.successor = Some(successor);
                    drop(state);
                    turn.notify_one();
                    break;
                }
                if state.queue.len() <= ROOM {
                    state.release_waiting();
                } else if state.queue.len() < CAPACITY
                    && now.duration_since(*released.get_or_insert(now)) >= PACE
                    && let Some((_, waiting)) = state.waiting.pop_front()
                {
                    released = Some(now);
                    waiting.notify_one();
                }
                state.delivered += 1;
                entry = next;
            }
        });
        let _ = DropGuard::dismiss(stop);
        panics.finish();
    }

    /// Waits for room in the queue, for a limited time. Returns the state if the calling thread
    /// has to drain now.
    fn wait_for_turn(mut state: MutexGuard<'_, State<Q>>) -> Option<MutexGuard<'_, State<Q>>> {
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        let turn = Arc::new(Condvar::new());
        state.waiting.push_back((ticket, Arc::clone(&turn)));
        let begin = Instant::now();
        loop {
            let before = state.delivered;
            let (woken, timeout) = turn
                .wait_timeout(state, STALL)
                .unwrap_or_else(PoisonError::into_inner);
            state = woken;
            if state.successor == Some(ticket) {
                state.successor = None;
                state.backoff = 1;
                return Some(state);
            }
            let Some(at) = state.waiting.iter().position(|(t, _)| *t == ticket) else {
                state.backoff = 1;
                return None;
            };
            if !timeout.timed_out() {
                continue;
            }
            let stalled = state.delivered == before;
            if stalled || begin.elapsed() >= PATIENCE {
                state.waiting.remove(at);
                if stalled && state.delivered >= state.resume_at {
                    state.resume_at = state.delivered + state.backoff;
                    state.backoff = (state.backoff * 2).min(MAX_BACKOFF);
                }
                return None;
            }
        }
    }
}
