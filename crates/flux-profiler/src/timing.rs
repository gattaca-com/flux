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
//! zero-sized types with no `Drop`, [`guard_if!`](crate::guard_if) skips
//! evaluating its condition, and [`try_or_time`] calls the slow path directly.
//!
//! Every span name passed to these helpers must be a compile-time string
//! literal (in `.rodata`) so the cross-process reader can resolve it from the
//! binary.

#[cfg(not(feature = "disable-profiling"))]
use super::{
    mark::Mark,
    producer::{self, Producers},
};

/// Drop-based timer scope used by `#[timed]` and [`guard`]. Records a frame
/// open on construction and a close on every exit path — normal return, `?`,
/// early `return`, or panic unwind.
///
/// Zero-sized with no `Drop` under `disable-profiling`.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(not(feature = "disable-profiling"))]
pub struct TimerGuard {
    open: Option<(&'static Producers, &'static str)>,
}

/// Drop-based timer scope used by `#[timed]` and [`guard`].
///
/// Zero-sized with no `Drop` under `disable-profiling`.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(feature = "disable-profiling")]
pub struct TimerGuard;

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
            Self { open }
        }
        #[cfg(feature = "disable-profiling")]
        {
            let _ = name;
            Self
        }
    }

    #[doc(hidden)]
    #[cfg(not(feature = "disable-profiling"))]
    #[inline]
    pub fn __new_if(cond: bool, name: &'static str) -> Self {
        if cond { Self::new(name) } else { Self { open: None } }
    }

    #[doc(hidden)]
    #[cfg(feature = "disable-profiling")]
    #[inline]
    pub const fn __noop() -> Self {
        Self
    }

    /// Ends the span early without introducing a nested block.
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

#[cfg(not(feature = "disable-profiling"))]
enum LazyState {
    Idle,
    Active(&'static Producers, &'static str),
    Inactive,
}

/// Drop guard that opens a profiler span on the first [`enter`](Self::enter)
/// call and closes it on drop, so poll or drain loops emit nothing when idle.
///
/// Subsequent `enter` calls are no-ops. Zero-sized with no `Drop` under
/// `disable-profiling`.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(not(feature = "disable-profiling"))]
pub struct LazyGuard {
    state: LazyState,
}

/// Drop guard that opens a profiler span on the first [`enter`](Self::enter)
/// call and closes it on drop, so poll or drain loops emit nothing when idle.
///
/// Zero-sized with no `Drop` under `disable-profiling`.
#[must_use = "guard closes the span when dropped; bind it to a variable"]
#[cfg(feature = "disable-profiling")]
pub struct LazyGuard;

impl LazyGuard {
    /// Creates an idle guard that emits no marks until [`enter`](Self::enter)
    /// is called.
    #[inline]
    pub const fn new() -> Self {
        #[cfg(not(feature = "disable-profiling"))]
        {
            Self { state: LazyState::Idle }
        }
        #[cfg(feature = "disable-profiling")]
        {
            Self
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
            if matches!(self.state, LazyState::Idle) {
                self.state =
                    producer::thread_producers().map_or(LazyState::Inactive, |producers| {
                        producers.push(Mark::open(name));
                        LazyState::Active(producers, name)
                    });
            }
        }
        #[cfg(feature = "disable-profiling")]
        let _ = name;
    }

    /// Ends the span early (if entered) without introducing a nested block.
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

#[cfg(not(feature = "disable-profiling"))]
impl Drop for LazyGuard {
    #[inline]
    fn drop(&mut self) {
        if let LazyState::Active(producers, name) = self.state {
            producers.push(Mark::close(name));
        }
    }
}

/// Attempts `try_fast`; if it returns `Some(val)`, returns `val` without
/// emitting a profiler span. Otherwise opens a [`TimerGuard`] named `name`
/// around `slow`.
///
/// Intended for contended lock acquisitions or blocking fallbacks where the
/// uncontended fast path should emit no marks:
///
/// ```ignore
/// let guard = flux_profiler::try_or_time(
///     "cache::read_contended",
///     || lock.try_read(),
///     || lock.read(),
/// );
/// ```
///
/// Under `disable-profiling`, `try_fast` is typechecked but never called, and
/// `slow` runs directly. `name` must be a compile-time string literal (in
/// `.rodata`).
#[inline]
pub fn try_or_time<T>(
    name: &'static str,
    try_fast: impl FnOnce() -> Option<T>,
    slow: impl FnOnce() -> T,
) -> T {
    #[cfg(not(feature = "disable-profiling"))]
    {
        if let Some(val) = try_fast() {
            return val;
        }
        let _guard = guard(name);
        slow()
    }
    #[cfg(feature = "disable-profiling")]
    {
        let _ = (name, try_fast);
        slow()
    }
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
    use crate::{LazyGuard, guard, guard_if, test_shmem::ShmemGuard, timed, try_or_time};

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

        use crate::InProcessReader;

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
        let count_opens = |name: &str| {
            events
                .threads()
                .flat_map(|t| t.marks.iter().filter(|m| m.is_open()))
                .filter(|m| events.meta().names.get(&m.id).is_some_and(|n| n == name))
                .count()
        };

        assert_eq!(count_opens("manual::finish"), 1);
        assert_eq!(count_opens("cond::taken"), 1);
        assert_eq!(count_opens("cond::skipped"), 0);
        assert_eq!(count_opens("lazy::first"), 1);
        assert_eq!(count_opens("lazy::second"), 0);
        assert_eq!(count_opens("slow::not_taken"), 0);
        assert_eq!(count_opens("slow::taken"), 1);
    }

    #[cfg(feature = "disable-profiling")]
    #[test]
    fn guards_are_zero_cost_when_disabled() {
        use crate::TimerGuard;

        assert_eq!(std::mem::size_of::<TimerGuard>(), 0);
        assert!(!std::mem::needs_drop::<TimerGuard>());
        assert_eq!(std::mem::size_of::<LazyGuard>(), 0);
        assert!(!std::mem::needs_drop::<LazyGuard>());

        let g = guard("disabled::guard");
        g.finish();

        let mut cond_ran = false;
        let _g = guard_if!(
            {
                cond_ran = true;
                true
            },
            "disabled::cond"
        );
        assert!(!cond_ran);

        let mut lazy = LazyGuard::new();
        lazy.enter("disabled::lazy");
        lazy.finish();

        let val = try_or_time(
            "disabled::slow",
            || -> Option<u32> { panic!("fast path must not run") },
            || 42u32,
        );
        assert_eq!(val, 42);
    }
}
