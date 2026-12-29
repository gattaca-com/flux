pub mod metrics;
mod stack;

use core::sync::atomic::{AtomicU8, AtomicU32, AtomicUsize, Ordering, fence};
use std::{
    os::fd::RawFd,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration as StdDuration, Instant},
};

use flux_timing::Duration;
use flux_utils::{
    SHORT_TYPENAME_CAP, ShortTypename, ThreadNiceness, get_tid, short_typename, thread_boot,
};
use tracing::{Level, info, span};

pub use crate::tile::stack::{TileStack, attach_stack, stack_runner};
use crate::{
    spine::{FluxSpine, ScopedSpine, SpineAdapter},
    tile::stack::{AttachedTile, Runnable},
};

pub type TileID = u16;
pub type TileName = ShortTypename;

#[derive(Clone, Debug)]
pub struct TileConfig {
    cores: Vec<usize>,
    thread_niceness: Option<ThreadNiceness>,
    min_loop_duration: Option<Duration>,
    stack_size: Option<usize>,
    metrics: bool,
    #[cfg_attr(not(feature = "park"), allow(dead_code))]
    park: bool,
}

impl TileConfig {
    pub fn new(core: usize, thread_niceness: Option<ThreadNiceness>) -> Self {
        Self {
            cores: vec![core],
            thread_niceness,
            min_loop_duration: None,
            stack_size: None,
            metrics: true,
            #[cfg(feature = "park")]
            park: true,
            #[cfg(not(feature = "park"))]
            park: false,
        }
    }

    /// Boot a tile with a background (non-hot-path) config.
    /// Supports optional vsync pacing and inherits the process niceness.
    pub fn background(core: Option<usize>, min_loop_duration: Option<Duration>) -> Self {
        Self::background_on_cores(core.into_iter().collect(), min_loop_duration)
    }

    /// Background config pinned to a set of cores. Empty pins nowhere.
    pub fn background_on_cores(cores: Vec<usize>, min_loop_duration: Option<Duration>) -> Self {
        Self {
            cores,
            thread_niceness: None,
            min_loop_duration,
            stack_size: None,
            metrics: true,
            park: false,
        }
    }

    /// Cores the tile is pinned to on startup. Empty means unpinned.
    pub fn cores(&self) -> &[usize] {
        &self.cores
    }

    /// Stack size of the tile thread in bytes.
    pub fn with_stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = Some(bytes);
        self
    }

    pub fn without_metrics(mut self) -> Self {
        self.metrics = false;
        self
    }

    /// Parks the tile when a loop does no work. It wakes on a spine producer
    /// signal and, on Linux, on what it reports in [`Tile::wait_sources`].
    /// Elsewhere a tile that reports any fd or deadline does not park.
    pub fn with_park(mut self) -> Self {
        self.park = true;
        self
    }
}

/// Tile is a fixed execution unit pinned to a CPU core.
pub trait Tile<S: FluxSpine>: Send + Sized {
    /// This is tile’s primary business logic. Called repeatedly until stop flag
    /// is set.
    ///
    /// Work tracking is automatic via adapter.consume/produce* methods.
    /// For non-consume/produce work (e.g. business logic ticks), call
    /// `adapter.mark_work()`.
    fn loop_body(&mut self, _adapter: &mut SpineAdapter<S>);

    /// Called once on the attaching thread after adapter construction, before
    /// the worker starts. Use this to establish broadcast subscriptions
    /// before starting producers.
    fn on_attach(&mut self, _adapter: &mut SpineAdapter<S>) {}

    /// User init before loop. State setup etc.
    /// Called repeatedly until it returns true.
    fn try_init(&mut self, _adapter: &mut SpineAdapter<S>) -> bool {
        true
    }

    /// Asked before each idle wait of a parked tile. A tile that waits on
    /// sockets, disk or timers pushes their fds and returns its earliest
    /// deadline, instead of blocking in `loop_body`. Work the wait depends
    /// on, such as queued submissions, must be flushed here.
    fn wait_sources(&mut self, _fds: &mut Vec<RawFd>) -> Option<Instant> {
        None
    }

    /// User teardown after `scoped_stop_flag` is flipped on.
    fn teardown(self, _adapter: &mut SpineAdapter<S>) {}

    /// Tile name for logging, tracing, metrics. No heap allocation.
    fn name(&self) -> TileName {
        short_typename::<Self>()
    }
}

/// Boot and run a tile thread.
/// Configures affinity and niceness, then executes the tile lifecycle.
/// Does not exit until the global stop flag is set.
pub fn attach_tile<'a, S, T>(tile: T, spine: &mut ScopedSpine<'a, '_, S>, config: TileConfig)
where
    S: FluxSpine,
    T: Tile<S> + 'a,
{
    let name = tile.name();
    let stack_size = config.stack_size;
    let run = tile_runner(tile, spine, config);
    spawn(name, stack_size, run, spine);
}

fn spawn<'a, S>(
    name: TileName,
    stack_size: Option<usize>,
    run: impl FnOnce() + Send + 'a,
    spine: &ScopedSpine<'a, '_, S>,
) {
    let mut builder = std::thread::Builder::new().name(name.as_str().to_owned());
    if let Some(bytes) = stack_size {
        builder = builder.stack_size(bytes);
    }
    builder.spawn_scoped(spine.scope, run).expect("spawn tile thread");
}

/// The tile's whole life as one closure.
///
/// Call it to run the tile on the calling thread, which is what a single-tile
/// process wants rather than leaving that thread parked in
/// [`start`](crate::spine::FluxSpine). [`attach_tile`] spawns it instead.
pub fn tile_runner<'a, S, T>(
    tile: T,
    spine: &mut ScopedSpine<'a, '_, S>,
    config: TileConfig,
) -> impl FnOnce() + Send + use<'a, S, T>
where
    S: FluxSpine,
    T: Tile<S> + 'a,
{
    let stop_flag = spine.stop_flag.clone();
    let name = tile.name();
    let tile = AttachedTile::connect(tile, spine, config.metrics, config.min_loop_duration);
    move || run(name, tile, &config, &stop_flag)
}

fn run<M: Runnable>(name: TileName, mut runnable: M, config: &TileConfig, stop_flag: &AtomicUsize) {
    let _span = span!(Level::INFO, "", tile = %name).entered();
    thread_boot(&config.cores, config.thread_niceness);
    // The default 50 us slack makes every timed wait end ~50 us late.
    // SAFETY: no pointer arguments.
    #[cfg(target_os = "linux")]
    unsafe {
        libc::prctl(libc::PR_SET_TIMERSLACK, 1 as libc::c_ulong, 0, 0, 0)
    };

    #[cfg(all(feature = "park", target_os = "linux"))]
    let mut waiter = None;

    while !runnable.try_init() {
        if stop_flag.load(Ordering::Relaxed) != 0 {
            runnable.teardown();
            info!("Tile exited before initialisation. teardown complete");
            return;
        }
        std::hint::spin_loop();
    }
    info!(tid = get_tid(), "Tile init complete");

    #[cfg(feature = "park")]
    let mut expected = crate::park::SIGNAL.read_counter();
    #[cfg(feature = "park")]
    let mut fds = Vec::new();

    loop {
        let worked = runnable.turn();

        if stop_flag.load(Ordering::Relaxed) != 0 {
            break;
        }

        #[cfg(feature = "park")]
        {
            if config.park && !worked && runnable.can_park() {
                fds.clear();
                let deadline = runnable.wait_sources(&mut fds);
                if fds.is_empty() && deadline.is_none() {
                    crate::park::SIGNAL.park(expected);
                } else {
                    // Without eventfds only a tile with nothing else to
                    // wait on can park.
                    #[cfg(target_os = "linux")]
                    {
                        let timeout =
                            deadline.map(|at| at.saturating_duration_since(Instant::now()));
                        waiter
                            .get_or_insert_with(|| crate::park::SIGNAL.add_waiter())
                            .wait(expected, &fds, timeout);
                    }
                }
            }
            expected = crate::park::SIGNAL.read_counter();
        }
        #[cfg(not(feature = "park"))]
        let _ = worked;
    }

    runnable.teardown();

    #[cfg(feature = "park")]
    crate::park::SIGNAL.signal();

    info!("Tile teardown complete");
}

const MAX_TILES: usize = 255;

#[repr(C)]
struct AtomicTileName {
    /// Even = stable (`0` = empty or published); odd = write in progress.
    seq: AtomicU32,
    len: AtomicU32,
    bytes: [AtomicU8; SHORT_TYPENAME_CAP],
}

impl std::fmt::Debug for AtomicTileName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.read() {
            Some(name) => f.debug_tuple("AtomicTileName").field(&name.as_str()).finish(),
            None => f.write_str("AtomicTileName(<empty>)"),
        }
    }
}

impl AtomicTileName {
    const fn new() -> Self {
        Self {
            seq: AtomicU32::new(0),
            len: AtomicU32::new(0),
            bytes: [const { AtomicU8::new(0) }; SHORT_TYPENAME_CAP],
        }
    }

    fn read(&self) -> Option<TileName> {
        for _ in 0..64 {
            let s1 = self.seq.load(Ordering::Acquire);
            if s1 & 1 != 0 {
                std::hint::spin_loop();
                continue;
            }
            let len = self.len.load(Ordering::Relaxed) as usize;
            if len == 0 {
                fence(Ordering::Acquire);
                if self.seq.load(Ordering::Relaxed) == s1 {
                    return None;
                }
                continue;
            }
            if len > SHORT_TYPENAME_CAP {
                return None;
            }
            let mut buf = [0u8; SHORT_TYPENAME_CAP];
            for (dst, src) in buf[..len].iter_mut().zip(self.bytes[..len].iter()) {
                *dst = src.load(Ordering::Relaxed);
            }
            fence(Ordering::Acquire);
            if self.seq.load(Ordering::Relaxed) == s1 {
                return std::str::from_utf8(&buf[..len]).ok().map(TileName::from_str_truncate);
            }
        }
        None
    }

    fn is_in_progress(&self) -> bool {
        self.seq.load(Ordering::Acquire) & 1 != 0
    }

    fn write(&self, name: TileName) {
        let odd = self.seq.load(Ordering::Relaxed) | 1;
        self.seq.store(odd, Ordering::Relaxed);
        fence(Ordering::Release);
        let src = name.as_str().as_bytes();
        self.len.store(src.len() as u32, Ordering::Relaxed);
        for (dst, &b) in self.bytes.iter().zip(src.iter()) {
            dst.store(b, Ordering::Relaxed);
        }
        self.seq.store(odd.wrapping_add(1), Ordering::Release);
    }
}

fn is_pid_alive(pid: u32) -> bool {
    let Ok(pid_t) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if pid_t <= 0 {
        return false;
    }
    let rc = unsafe { libc::kill(pid_t, 0) };
    if rc == 0 {
        #[cfg(target_os = "linux")]
        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            let state = stat
                .rfind(')')
                .and_then(|idx| stat[idx + 1..].trim_start().as_bytes().first().copied());
            if matches!(state, Some(b'Z' | b'X' | b'x')) {
                return false;
            }
        }
        return true;
    }
    !matches!(std::io::Error::last_os_error().raw_os_error(), Some(libc::ESRCH))
}

static LOCAL_TILE_INFO_LOCK: Mutex<()> = Mutex::new(());

struct TileInfoLockGuard<'a> {
    info: &'a TileInfo,
    holder: u32,
    _local: MutexGuard<'static, ()>,
}

impl Drop for TileInfoLockGuard<'_> {
    fn drop(&mut self) {
        let _ =
            self.info.lock.compare_exchange(self.holder, 0, Ordering::Release, Ordering::Relaxed);
    }
}

#[derive(Debug)]
#[repr(C, align(64))]
pub struct TileInfo {
    lock: AtomicU32,
    tiles: [AtomicTileName; MAX_TILES],
}

impl TileInfo {
    fn lock(&self) -> TileInfoLockGuard<'_> {
        const DEAD_CHECK_INTERVAL: StdDuration = StdDuration::from_millis(10);
        const STALE_LOCK_TIMEOUT: StdDuration = StdDuration::from_secs(2);

        let local = LOCAL_TILE_INFO_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let me = std::process::id().max(1);
        if self.lock.compare_exchange(0, me, Ordering::Acquire, Ordering::Relaxed).is_ok() {
            return TileInfoLockGuard { info: self, holder: me, _local: local };
        }

        let mut observed_holder = 0u32;
        let mut observed_since = Instant::now();
        let mut next_check = observed_since + DEAD_CHECK_INTERVAL;
        let mut spins = 0u32;
        loop {
            match self.lock.compare_exchange_weak(0, me, Ordering::Acquire, Ordering::Relaxed) {
                Ok(_) => return TileInfoLockGuard { info: self, holder: me, _local: local },
                Err(0) => std::hint::spin_loop(),
                Err(holder) if holder == me => {
                    let _ =
                        self.lock.compare_exchange(holder, 0, Ordering::AcqRel, Ordering::Relaxed);
                    observed_holder = 0;
                }
                Err(holder) => {
                    if holder == observed_holder {
                        spins = spins.wrapping_add(1);
                        if spins.trailing_zeros() >= 6 {
                            std::thread::yield_now();
                            let now = Instant::now();
                            if now >= next_check {
                                let timed_out =
                                    now.duration_since(observed_since) >= STALE_LOCK_TIMEOUT;
                                if timed_out || !is_pid_alive(holder) {
                                    let _ = self.lock.compare_exchange(
                                        holder,
                                        0,
                                        Ordering::AcqRel,
                                        Ordering::Relaxed,
                                    );
                                    observed_holder = 0;
                                } else {
                                    next_check = now + DEAD_CHECK_INTERVAL;
                                }
                            }
                        } else {
                            std::hint::spin_loop();
                        }
                    } else {
                        observed_holder = holder;
                        observed_since = Instant::now();
                        next_check = observed_since + DEAD_CHECK_INTERVAL;
                        spins = 0;
                    }
                }
            }
        }
    }

    pub fn tile_name(&self, slot: usize) -> Option<TileName> {
        self.tiles.get(slot)?.read()
    }

    pub fn register_tile(&self, name: TileName) -> u16 {
        assert!(!name.is_empty(), "tile name must not be empty");
        let _guard = self.lock();
        for (i, slot) in self.tiles.iter().enumerate() {
            if !slot.is_in_progress() && slot.read() == Some(name) {
                return i as u16;
            }
        }
        for (i, slot) in self.tiles.iter().enumerate() {
            if slot.is_in_progress() || slot.read().is_none() {
                slot.write(name);
                return i as u16;
            }
        }
        unreachable!("had more than 255 tiles!")
    }
}

impl Default for TileInfo {
    fn default() -> Self {
        Self { lock: AtomicU32::new(0), tiles: [const { AtomicTileName::new() }; MAX_TILES] }
    }
}
