use std::sync::{Arc, OnceLock};

use governor::{clock::Clock as GovernorClock, nanos::Nanos as GovernorNanos};
use quanta::Mock;

use crate::Nanos;

pub type Clock = quanta::Clock;

#[derive(Clone, Debug)]
pub enum OurClockForNanos {
    Clock(Clock),
    System,
}

impl OurClockForNanos {
    #[inline]
    pub fn raw(&self) -> u64 {
        match self {
            Self::Clock(clock) => clock.raw(),
            Self::System => {
                let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
                // CLOCK_REALTIME with a valid pointer cannot fail, and the kernel rejects
                // setting it before the epoch, so tv_sec is never negative.
                unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &raw mut ts) };
                debug_assert!(ts.tv_sec >= 0);
                ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
            }
        }
    }

    #[inline]
    pub fn now(&self) -> Nanos {
        Nanos(self.raw())
    }
}

impl GovernorClock for OurClockForNanos {
    type Instant = GovernorNanos;

    fn now(&self) -> Self::Instant {
        GovernorNanos::new(self.raw())
    }
}

// might be mocked
static GLOBAL_CLOCK: OnceLock<OurClockForNanos> = OnceLock::new();
// never mocked
static GLOBAL_CLOCK_NON_MOCKED: OnceLock<Clock> = OnceLock::new();

#[inline]
pub fn init_global_with_mock() -> Arc<Mock> {
    let (mock, controller) = Clock::mock();
    let mock = GLOBAL_CLOCK.get_or_init(|| OurClockForNanos::Clock(mock));
    // this is in some effort to never not have 2 threads racing to initialize
    // different mocks and/or global clock before mock
    assert_eq!(mock.raw(), 0, "Do not initialize the global mock clock from 2 different threads");
    controller.increment(1);
    controller
}

#[inline]
pub fn global_clock() -> &'static OurClockForNanos {
    GLOBAL_CLOCK.get_or_init(|| OurClockForNanos::System)
}

#[inline]
pub fn global_clock_not_mocked() -> &'static Clock {
    GLOBAL_CLOCK_NON_MOCKED.get_or_init(Clock::new)
}

static NANOS_PER_TICK: OnceLock<u64> = OnceLock::new();
static TICKS_PER_NANO: OnceLock<u64> = OnceLock::new();
/// A tick is a fraction of a nanosecond - 0.2330078 of one at 4.3GHz - and an
/// integer cannot hold that, so the rate is kept multiplied by
/// `2^FRACTION_BITS` and shifted back down after each conversion. Whatever is
/// too small to fit in those bits is lost, and a lost fraction is a clock that
/// runs slow:
///
///   whole number (old `ticks_per_micro`: 3792 of a true 3792.87)  20 s/day
///   16 bits                                                       5.7 s/day
///   24 bits                                                       22 ms/day
///   32 bits                                                       86 us/day
const FRACTION_BITS: u32 = 32;
const ONE: u128 = 1 << FRACTION_BITS;

#[inline]
fn nanos_per_tick() -> u64 {
    *NANOS_PER_TICK.get_or_init(|| {
        let clock = global_clock_not_mocked();
        let rate = clock.delta_as_nanos(0, ONE as u64);
        #[cfg(target_os = "linux")]
        let rate = undo_slew(rate, || unslewed_rate(clock));
        rate
    })
}

/// NTP corrects the clock's frequency by at most 500 ppm. A larger gap between
/// the slewed and the raw clock means a step is being slewed out right now.
#[cfg(target_os = "linux")]
const MAX_STEADY_PPM: u64 = 500;

/// quanta measures the tick rate once, against `CLOCK_MONOTONIC`. Just after
/// boot the time daemon may be slewing that clock (chrony: by up to 8.3%), and
/// the process would keep the wrong rate for life. In that case use the rate
/// against `CLOCK_MONOTONIC_RAW`, which is never slewed. Otherwise keep
/// quanta's: it includes the NTP frequency correction the raw clock lacks.
#[cfg(target_os = "linux")]
fn undo_slew(rate: u64, unslewed: impl FnOnce() -> Option<u64>) -> u64 {
    // Without a usable TSC quanta's ticks are already nanoseconds.
    if u128::from(rate) == ONE {
        return rate;
    }
    match unslewed() {
        Some(raw)
            if u128::from(rate.abs_diff(raw)) * 1_000_000 >
                u128::from(raw) * u128::from(MAX_STEADY_PPM) =>
        {
            tracing::warn!(
                slewed = rate,
                unslewed = raw,
                "system clock is being slewed, calibrating against the raw clock"
            );
            raw
        }
        _ => rate,
    }
}

/// Nanoseconds per tick, times `ONE`, over 10 ms of `CLOCK_MONOTONIC_RAW`.
/// Runs once per process, right after quanta's own calibration (up to 200 ms).
#[cfg(target_os = "linux")]
fn unslewed_rate(clock: &Clock) -> Option<u64> {
    const WINDOW_NS: u64 = 10_000_000;

    // Of a few tries keep the one that was interrupted least.
    let sample = || {
        (0..16)
            .filter_map(|_| {
                let before = clock.raw();
                let nanos = monotonic_raw_nanos()?;
                let took = clock.raw().saturating_sub(before);
                Some((took, before + took / 2, nanos))
            })
            .min()
    };
    let (_, start_ticks, start_nanos) = sample()?;
    while monotonic_raw_nanos()? < start_nanos + WINDOW_NS {
        std::hint::spin_loop();
    }
    let (_, end_ticks, end_nanos) = sample()?;

    let ticks = u128::from(end_ticks.checked_sub(start_ticks)?);
    let nanos = u128::from(end_nanos.checked_sub(start_nanos)?);
    u64::try_from((nanos * ONE).checked_div(ticks)?).ok()
}

#[cfg(target_os = "linux")]
fn monotonic_raw_nanos() -> Option<u64> {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `ts` is a valid timespec for the call to write to.
    let ok = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &raw mut ts) } == 0;
    ok.then(|| ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64)
}

/// Rates are stored times `ONE`, so `nanos_per_tick()` holds `0.233 * ONE`.
/// The reverse rate has to come out stored the same way:
///
/// ```text
/// ONE * ONE / (0.233 * ONE) = 4.29 * ONE
/// ```
#[inline]
fn ticks_per_nano() -> u64 {
    *TICKS_PER_NANO.get_or_init(|| (ONE * ONE / u128::from(nanos_per_tick())) as u64)
}

#[inline]
fn scale(value: u64, rate: u64) -> u64 {
    ((u128::from(value) * u128::from(rate)) >> FRACTION_BITS) as u64
}

#[inline]
pub(super) fn ticks_to_nanos(ticks: u64) -> u64 {
    scale(ticks, nanos_per_tick())
}

/// A u64 of ticks runs out after ~136 years at 4GHz, and so does this.
#[inline]
pub(super) fn nanos_to_ticks(nanos: u64) -> u64 {
    scale(nanos, ticks_per_nano())
}
