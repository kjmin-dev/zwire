//! What the current thread is doing on behalf of the engine: whether it runs user callbacks,
//! which bridge the change it applies came from, and whose change it is delivering.
//!
//! This describes the call stack, not reactive state, so it lives in a thread local that every
//! entry restores on exit.
use core::cell::Cell;
use core::mem::DropGuard;
use std::thread::{self, ThreadId};

#[derive(Clone, Copy)]
struct Context {
    depth: u32,
    delivering: bool,
    origin: usize,
    writer: Option<ThreadId>,
}

thread_local! {
    static CONTEXT: Cell<Context> = const {
        Cell::new(Context { depth: 0, delivering: false, origin: 0, writer: None })
    };
}

#[inline]
fn with_context<R>(change: impl FnOnce(&mut Context), f: impl FnOnce() -> R) -> R {
    let previous = CONTEXT.get();
    let mut next = previous;
    change(&mut next);
    CONTEXT.set(next);
    let _restore = DropGuard::new(previous, |previous| CONTEXT.set(previous));
    f()
}

/// Number of effects, observers, and change listeners the current thread is inside of.
#[inline]
pub fn callback_depth() -> u32 {
    CONTEXT.get().depth
}

/// Runs a user callback. What it writes is a local change, whatever is being applied outside.
#[inline]
pub fn run_callback<R>(f: impl FnOnce() -> R) -> R {
    with_context(
        |cx| {
            cx.depth += 1;
            cx.origin = 0;
            cx.writer = None;
        },
        f,
    )
}

/// Whether the current thread delivers queued entries somewhere up its call stack. Others may
/// wait for it, so it must not wait for them.
#[inline]
pub(crate) fn is_delivering() -> bool {
    CONTEXT.get().delivering
}

/// Like [`run_callback`], for the thread that drains a queue.
#[inline]
pub(crate) fn run_draining<R>(f: impl FnOnce() -> R) -> R {
    with_context(
        |cx| {
            cx.depth += 1;
            cx.delivering = true;
            cx.origin = 0;
            cx.writer = None;
        },
        f,
    )
}

/// Like [`run_callback`], for delivering a change that `writer` committed.
#[inline]
pub fn run_delivery<R>(writer: ThreadId, f: impl FnOnce() -> R) -> R {
    with_context(
        |cx| {
            cx.depth += 1;
            cx.origin = 0;
            cx.writer = Some(writer);
        },
        f,
    )
}

/// Thread that committed the change being delivered; the current one outside a delivery.
#[inline]
pub fn change_writer() -> ThreadId {
    CONTEXT
        .get()
        .writer
        .unwrap_or_else(|| thread::current().id())
}

/// Bridge that the changes made right now come from, or 0 for local ones.
#[inline]
pub fn sync_change_origin() -> usize {
    CONTEXT.get().origin
}

/// Attributes the changes and change subscriptions made by `f` to the bridge `origin`, so that
/// a collection does not report the bridge's own patches back to it.
///
/// `origin` is any nonzero number no other live bridge uses, such as the address of an
/// allocation the bridge owns.
#[inline]
pub fn with_sync_change_origin<R>(origin: usize, f: impl FnOnce() -> R) -> R {
    with_context(|cx| cx.origin = origin, f)
}
