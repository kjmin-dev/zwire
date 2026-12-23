//! Containment for user callbacks that must all run even when one of them panics.
#[cfg(feature = "std")]
use alloc::boxed::Box;
#[cfg(feature = "std")]
use core::{any::Any, panic::AssertUnwindSafe};
#[cfg(feature = "std")]
use std::{panic::catch_unwind, thread};

/// Collects the first panic of a sequence of callbacks so the remaining ones still run.
///
/// Without `std` a panic cannot be caught and propagates immediately.
#[derive(Debug, Default)]
#[must_use = "call `finish` to propagate the first panic"]
pub struct CallbackPanics {
    #[cfg(feature = "std")]
    first: Option<Box<dyn Any + Send>>,
}

impl CallbackPanics {
    /// Runs `f`, keeping its panic payload if no earlier callback panicked.
    #[inline]
    pub fn run(&mut self, f: impl FnOnce()) {
        core::cfg_select! {
            feature = "std" => {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(f)) {
                    self.first.get_or_insert(payload);
                }
            }
            _ => { f(); }
        }
    }

    /// Resumes the first panic, unless the thread is already unwinding: a second panic would
    /// abort the process and mask the original failure.
    #[cfg(feature = "std")]
    #[inline]
    pub fn finish(self) {
        if let Some(payload) = self.first
            && !thread::panicking()
        {
            std::panic::resume_unwind(payload);
        }
    }

    /// Does nothing: without `std` every panic has already propagated.
    #[cfg(not(feature = "std"))]
    pub const fn finish(self) {}
}

/// Runs `f`, discarding its panic when the thread is already unwinding.
pub(crate) fn run_contained(f: impl FnOnce()) {
    #[cfg(feature = "std")]
    if thread::panicking() {
        drop(catch_unwind(AssertUnwindSafe(f)));
        return;
    }
    f();
}
