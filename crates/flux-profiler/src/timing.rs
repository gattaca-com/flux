//! Scoped timer guards for manual instrumentation and `#[timed]`.
//!
//! Until [`QUEUE_DIR`](crate::queue_dir::QUEUE_DIR) is locked (via
//! [`enable_profiler`](crate::enable_profiler)), guards allocate nothing — one
//! atomic load per call, so unprofiled code touches no shmem. Locked, each
//! guard records frame open/close marks into the per-thread profiler rings,
//! with hardware counters (`perf`) and allocation deltas (`alloc-profile`)
//! riding alongside when enabled.
//!
//! Under `disable-profiling`, [`TimerGuard`] and [`LazyGuard`] become
//! zero-sized types with no `Drop`, and [`guard_if!`](crate::guard_if) skips
//! evaluating its condition.
//!
//! Guards are `!Send` and `!Sync`: each open/close pair must stay on the
//! thread that opened it, and guards on the same thread must close in LIFO
//! (reverse) order of opening so the drainer pairs closes with their opens.
//! Every span name must be a compile-time string literal (in `.rodata`) so the
//! cross-process reader can resolve it from the binary.

use std::marker::PhantomData;

#[cfg(not(feature = "disable-profiling"))]
use super::{
    mark::Mark,
    producer::{self, Producers},
};

/// Drop-based timer scope used by `#[timed]` and [`guard`]. Records a frame
/// open on construction and a close on every exit path — normal return, `?`,
/// early `return`, or panic unwind.
///
/// Guards on a thread must close in reverse order of opening. Zero-sized with
/// no `Drop` under `disable-profiling`; `!Send` and `!Sync` in all builds.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(not(feature = "disable-profiling"))]
pub struct TimerGuard {
    open: Option<(&'static Producers, &'static str)>,
    // Producers come from thread-local storage backed by an SPMC ring, so
    // dropping a guard on another thread would race or UAF after thread exit.
    _not_send: PhantomData<*const ()>,
}

/// Drop-based timer scope used by `#[timed]` and [`guard`].
///
/// Zero-sized with no `Drop` under `disable-profiling`; `!Send` and `!Sync` in
/// all builds.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(feature = "disable-profiling")]
pub struct TimerGuard {
    _not_send: PhantomData<*const ()>,
}

impl TimerGuard {
    /// Opens a span named `name` that closes when the guard is dropped.
    ///
    /// `name` must be a compile-time string literal (in `.rodata`).
    #[inline]
    pub fn new(name: &'static str) -> Self {
        #[cfg(not(feature = "disable-profiling"))]
        {
            let open = producer::thread_producers().map(|producers| {
                producers.push(Mark::open(name));
                (producers, name)
            });
            Self { open, _not_send: PhantomData }
        }
        #[cfg(feature = "disable-profiling")]
        {
            let _ = name;
            Self { _not_send: PhantomData }
        }
    }

    #[doc(hidden)]
    #[cfg(not(feature = "disable-profiling"))]
    #[inline]
    pub fn __new_if(cond: bool, name: &'static str) -> Self {
        if cond { Self::new(name) } else { Self { open: None, _not_send: PhantomData } }
    }

    #[doc(hidden)]
    #[cfg(feature = "disable-profiling")]
    #[inline]
    pub const fn __noop() -> Self {
        Self { _not_send: PhantomData }
    }

    /// Ends the span early without introducing a nested block or triggering
    /// `clippy::drop_non_drop` under `disable-profiling`.
    ///
    /// Must only be called when this guard is the innermost open span on the
    /// current thread.
    #[allow(clippy::unused_self)]
    #[inline]
    pub fn finish(self) {}
}

#[cfg(not(feature = "disable-profiling"))]
impl Drop for TimerGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some((producers, name)) = self.open {
            producers.push(Mark::close(name));
        }
    }
}

/// Opens a [`TimerGuard`] named `name` for the enclosing scope.
///
/// Shorthand for [`TimerGuard::new`]. Zero-cost under `disable-profiling`.
/// `name` must be a compile-time string literal (in `.rodata`).
#[inline]
pub fn guard(name: &'static str) -> TimerGuard {
    TimerGuard::new(name)
}

/// Drop guard that opens a profiler span on the first [`enter`](Self::enter)
/// call and closes it on drop, so poll or drain loops emit nothing when idle.
///
/// Subsequent `enter` calls are no-ops. Because the span opens at `enter`
/// rather than declaration, declare `LazyGuard` after any outer guard that
/// outlives it so frames still close in LIFO order.
///
/// Zero-sized with no `Drop` under `disable-profiling`; `!Send` and `!Sync` in
/// all builds.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(not(feature = "disable-profiling"))]
pub struct LazyGuard(Option<TimerGuard>);

/// Drop guard that opens a profiler span on the first [`enter`](Self::enter)
/// call and closes it on drop, so poll or drain loops emit nothing when idle.
///
/// Zero-sized with no `Drop` under `disable-profiling`; `!Send` and `!Sync` in
/// all builds.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(feature = "disable-profiling")]
pub struct LazyGuard(PhantomData<*const ()>);

impl LazyGuard {
    /// Creates an idle guard that emits no marks until [`enter`](Self::enter)
    /// is called.
    #[inline]
    pub const fn new() -> Self {
        #[cfg(not(feature = "disable-profiling"))]
        {
            Self(None)
        }
        #[cfg(feature = "disable-profiling")]
        {
            Self(PhantomData)
        }
    }

    /// Opens the span named `name` on the first call; subsequent calls are
    /// no-ops.
    ///
    /// `name` must be a compile-time string literal (in `.rodata`).
    #[allow(clippy::needless_pass_by_ref_mut, clippy::unused_self)]
    #[inline]
    pub fn enter(&mut self, name: &'static str) {
        #[cfg(not(feature = "disable-profiling"))]
        {
            self.0.get_or_insert_with(|| TimerGuard::new(name));
        }
        #[cfg(feature = "disable-profiling")]
        let _ = name;
    }

    /// Ends the span early (if entered) without introducing a nested block or
    /// triggering `clippy::drop_non_drop` under `disable-profiling`.
    ///
    /// Must only be called when this guard is the innermost open span on the
    /// current thread.
    #[allow(clippy::unused_self)]
    #[inline]
    pub fn finish(self) {}
}

impl Default for LazyGuard {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

/// Attempts `try_fast`; if it returns `Some(val)`, returns `val` without
/// emitting a profiler span. Otherwise opens a [`TimerGuard`] named `name`
/// around `slow`.
///
/// Intended for contended lock acquisitions, cache misses, or blocking
/// fallbacks where the fast path should emit no marks:
///
/// ```ignore
/// let guard = flux_profiler::try_or_time(
///     "cache::read_contended",
///     || lock.try_read(),
///     || lock.read(),
/// );
/// ```
///
/// `try_fast` always runs so program behavior is identical with and without
/// `disable-profiling`; only the [`TimerGuard`] around `slow` compiles out.
/// `name` must be a compile-time string literal (in `.rodata`).
#[inline]
pub fn try_or_time<T>(
    name: &'static str,
    try_fast: impl FnOnce() -> Option<T>,
    slow: impl FnOnce() -> T,
) -> T {
    try_fast().unwrap_or_else(|| {
        let _guard = TimerGuard::new(name);
        slow()
    })
}

/// Opens a [`TimerGuard`] only when `cond` holds.
///
/// Under `disable-profiling`, `cond` is typechecked as `bool` and `name` as
/// `&'static str`, but neither expression is evaluated at runtime — `cond`
/// must not carry required side effects.
///
/// `name` must be a compile-time string literal (in `.rodata`).
#[cfg(not(feature = "disable-profiling"))]
#[macro_export]
macro_rules! guard_if {
    ($cond:expr, $name:expr) => {
        $crate::TimerGuard::__new_if($cond, $name)
    };
}

/// Opens a [`TimerGuard`] only when `cond` holds.
///
/// Under `disable-profiling`, `cond` is typechecked as `bool` and `name` as
/// `&'static str`, but neither expression is evaluated at runtime — `cond`
/// must not carry required side effects.
///
/// `name` must be a compile-time string literal (in `.rodata`).
#[cfg(feature = "disable-profiling")]
#[macro_export]
macro_rules! guard_if {
    ($cond:expr, $name:expr) => {{
        if false {
            let _: bool = $cond;
            let _: &'static str = $name;
        }
        $crate::TimerGuard::__noop()
    }};
}

#[cfg(test)]
mod tests {
    use crate::{guard_if, test_shmem::ShmemGuard, timed};

    #[timed]
    fn timed_default_name(x: u64) -> u64 {
        x * 2
    }

    #[timed("custom_label")]
    fn timed_custom_name(x: u64) -> Result<u64, &'static str> {
        if x == 0 { Err("zero") } else { Ok(x + 1) }
    }

    #[test]
    fn timed_macro_expands_and_runs() {
        let _guard = ShmemGuard::new();

        assert_eq!(timed_default_name(7), 14);
        assert_eq!(timed_custom_name(0), Err("zero"));
        assert_eq!(timed_custom_name(41), Ok(42));
    }

    #[cfg(not(feature = "disable-profiling"))]
    #[test]
    fn guard_helpers_record_expected_frames() {
        use std::thread;

        use crate::{InProcessReader, LazyGuard, guard, reader::tests::open_frames, try_or_time};

        let _shmem = ShmemGuard::new();
        let reader = InProcessReader::start();

        thread::Builder::new()
            .name("timing-helpers-test".to_owned())
            .spawn(|| {
                let g = guard("manual::finish");
                g.finish();

                let _yes = guard_if!(true, "cond::taken");
                let _no = guard_if!(false, "cond::skipped");

                let idle = LazyGuard::new();
                idle.finish();

                let mut lazy = LazyGuard::new();
                lazy.enter("lazy::first");
                lazy.enter("lazy::second");
                lazy.finish();

                let fast = try_or_time("slow::not_taken", || Some(10u32), || panic!("not called"));
                assert_eq!(fast, 10);

                let slow = try_or_time("slow::taken", || None, || 20u32);
                assert_eq!(slow, 20);
            })
            .expect("spawn test thread")
            .join()
            .expect("test thread panicked");

        let events = reader.collect();
        assert_eq!(open_frames(&events, "manual::finish"), 1);
        assert_eq!(open_frames(&events, "cond::taken"), 1);
        assert_eq!(open_frames(&events, "cond::skipped"), 0);
        assert_eq!(open_frames(&events, "lazy::first"), 1);
        assert_eq!(open_frames(&events, "lazy::second"), 0);
        assert_eq!(open_frames(&events, "slow::not_taken"), 0);
        assert_eq!(open_frames(&events, "slow::taken"), 1);
    }

    #[cfg(feature = "disable-profiling")]
    #[test]
    fn guard_if_skips_condition_when_disabled() {
        let mut cond_ran = false;
        let _g = guard_if!(
            {
                cond_ran = true;
                true
            },
            "disabled::cond"
        );
        assert!(!cond_ran);
    }
}
