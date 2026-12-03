#[cfg(feature = "park")]
use std::{os::fd::RawFd, time::Instant};

use flux_timing::{Duration, IngestionTime};
use flux_utils::vsync;
use tracing::{Level, Span, span};

use super::{Tile, TileConfig, TileName, run, spawn};
use crate::{
    spine::{FluxSpine, ScopedSpine, SpineAdapter},
    tile::metrics::TileMetrics,
};

/// What a runner thread drives: one tile, or a stack of them as nested
/// [`Stacked`] layers. Statically dispatched; its items are public only so
/// they can appear in [`TileStack`]'s type, and are unnameable outside this
/// module.
pub trait Runnable: Send {
    fn try_init(&mut self) -> bool;
    /// Runs one loop and reports whether it did work.
    fn turn(&mut self) -> bool;
    #[cfg(feature = "park")]
    fn can_park(&self) -> bool;
    #[cfg(feature = "park")]
    fn wait_sources(&mut self, fds: &mut Vec<RawFd>) -> Option<Instant>;
    fn teardown(self);
}

pub struct AttachedTile<S: FluxSpine, T> {
    tile: T,
    adapter: SpineAdapter<S>,
    metrics: Option<TileMetrics>,
    min_loop_duration: Option<Duration>,
    initialized: bool,
}

impl<S: FluxSpine, T: Tile<S>> AttachedTile<S, T> {
    pub(super) fn connect(
        mut tile: T,
        spine: &mut ScopedSpine<'_, '_, S>,
        metrics: bool,
        min_loop_duration: Option<Duration>,
    ) -> Self {
        let mut adapter =
            SpineAdapter::connect_tile_with_stop_flag(&tile, spine.spine, spine.stop_flag.clone());
        tile.on_attach(&mut adapter);
        let metrics =
            metrics.then(|| TileMetrics::new(spine.spine.base_dir(), S::app_name(), tile.name()));
        Self { tile, adapter, metrics, min_loop_duration, initialized: false }
    }
}

impl<S: FluxSpine, T: Tile<S>> Runnable for AttachedTile<S, T> {
    fn try_init(&mut self) -> bool {
        if !self.initialized {
            self.initialized = self.tile.try_init(&mut self.adapter);
        }
        self.initialized
    }

    #[inline]
    fn turn(&mut self) -> bool {
        let Self { tile, adapter, metrics, min_loop_duration, .. } = self;
        let ingestion_t = IngestionTime::now();
        paced_turn(
            metrics,
            *min_loop_duration,
            || ingestion_t,
            || {
                adapter.begin_loop(ingestion_t);
                tile.loop_body(adapter);
                adapter.did_work()
            },
        )
    }

    #[cfg(feature = "park")]
    fn can_park(&self) -> bool {
        !self.adapter.waker_registered()
    }

    #[cfg(feature = "park")]
    fn wait_sources(&mut self, fds: &mut Vec<RawFd>) -> Option<Instant> {
        self.tile.wait_sources(fds)
    }

    fn teardown(self) {
        let Self { tile, mut adapter, .. } = self;
        tile.teardown(&mut adapter);
    }
}

/// Wraps one turn in the metrics window and loop pacing. `now` is called only
/// when metrics are on.
#[inline]
fn paced_turn(
    metrics: &mut Option<TileMetrics>,
    min_loop_duration: Option<Duration>,
    now: impl FnOnce() -> IngestionTime,
    turn: impl FnOnce() -> bool,
) -> bool {
    if let Some(m) = metrics {
        m.begin(now());
    }
    let worked = vsync(min_loop_duration, turn);
    if let Some(m) = metrics {
        m.end(worked);
    }
    worked
}

impl Runnable for () {
    fn try_init(&mut self) -> bool {
        true
    }

    #[inline]
    fn turn(&mut self) -> bool {
        false
    }

    #[cfg(feature = "park")]
    fn can_park(&self) -> bool {
        true
    }

    #[cfg(feature = "park")]
    fn wait_sources(&mut self, _fds: &mut Vec<RawFd>) -> Option<Instant> {
        None
    }

    fn teardown(self) {}
}

/// A tile layered on the earlier members of a stack. The tile is boxed so the
/// stack moves as a few pointers.
pub struct Stacked<A, S: FluxSpine, T> {
    rest: A,
    span: Span,
    tile: Box<AttachedTile<S, T>>,
}

/// Runs `f` inside `span`, never inlined so the thread's stack holds one
/// tile's frame at a time.
#[inline(never)]
fn isolated<R>(span: &Span, f: impl FnOnce() -> R) -> R {
    let _span = span.enter();
    f()
}

/// Earlier tiles first; teardown in reverse.
impl<A: Runnable, S: FluxSpine, T: Tile<S>> Runnable for Stacked<A, S, T> {
    /// Every tile gets a call each round, so none waits on another's
    /// `loop_body` before its own `try_init` returns.
    #[inline]
    fn try_init(&mut self) -> bool {
        self.rest.try_init() & isolated(&self.span, || self.tile.try_init())
    }

    #[inline]
    fn turn(&mut self) -> bool {
        self.rest.turn() | isolated(&self.span, || self.tile.turn())
    }

    #[cfg(feature = "park")]
    fn can_park(&self) -> bool {
        self.rest.can_park() && self.tile.can_park()
    }

    #[cfg(feature = "park")]
    fn wait_sources(&mut self, fds: &mut Vec<RawFd>) -> Option<Instant> {
        let rest = self.rest.wait_sources(fds);
        let own = isolated(&self.span, || self.tile.wait_sources(fds));
        rest.into_iter().chain(own).min()
    }

    fn teardown(self) {
        isolated(&self.span, || (*self.tile).teardown());
        self.rest.teardown();
    }
}

/// Tiles that share one thread: each turn runs every member once, in the
/// order they were added. Add producers before their consumers so a message
/// between members lands in the same turn.
///
/// Each member keeps its own adapter, metrics and span. A long member turn
/// delays every other member. No member's `loop_body` runs until every
/// member's `try_init` has returned true.
pub struct TileStack<M> {
    name: TileName,
    config: TileConfig,
    members: M,
}

impl TileStack<()> {
    /// `config` applies to the stack's thread. Its metrics flag also covers
    /// every member, and its loop pacing applies to the whole turn.
    pub fn new(name: &str, config: TileConfig) -> Self {
        Self { name: TileName::from_str_truncate(name), config, members: () }
    }
}

impl<M: Runnable> TileStack<M> {
    pub fn add<'a, S: FluxSpine, T: Tile<S> + 'a>(
        self,
        tile: T,
        spine: &mut ScopedSpine<'a, '_, S>,
    ) -> TileStack<Stacked<M, S, T>> {
        let span = span!(parent: None, Level::INFO, "", tile = %tile.name());
        let tile = AttachedTile::connect(tile, spine, self.config.metrics, None);
        TileStack {
            name: self.name,
            config: self.config,
            members: Stacked { rest: self.members, span, tile: Box::new(tile) },
        }
    }
}

struct RunningStack<M> {
    members: M,
    metrics: Option<TileMetrics>,
    min_loop_duration: Option<Duration>,
}

impl<M: Runnable> Runnable for RunningStack<M> {
    fn try_init(&mut self) -> bool {
        self.members.try_init()
    }

    #[inline]
    fn turn(&mut self) -> bool {
        let Self { members, metrics, min_loop_duration } = self;
        paced_turn(metrics, *min_loop_duration, IngestionTime::now, || members.turn())
    }

    #[cfg(feature = "park")]
    fn can_park(&self) -> bool {
        self.members.can_park()
    }

    #[cfg(feature = "park")]
    fn wait_sources(&mut self, fds: &mut Vec<RawFd>) -> Option<Instant> {
        self.members.wait_sources(fds)
    }

    fn teardown(self) {
        self.members.teardown();
    }
}

/// Runs the stack's members on one spawned thread, until the stop flag is set.
pub fn attach_stack<'a, S: FluxSpine, M: Runnable + 'a>(
    stack: TileStack<M>,
    spine: &mut ScopedSpine<'a, '_, S>,
) {
    let name = stack.name;
    let stack_size = stack.config.stack_size;
    let run = stack_runner(stack, spine);
    spawn(name, stack_size, run, spine);
}

/// The stack's whole life as one closure, like
/// [`tile_runner`](super::tile_runner).
pub fn stack_runner<'a, S: FluxSpine, M: Runnable + 'a>(
    stack: TileStack<M>,
    spine: &mut ScopedSpine<'a, '_, S>,
) -> impl FnOnce() + Send + use<'a, S, M> {
    let TileStack { name, config, members } = stack;
    let stop_flag = spine.stop_flag.clone();
    let metrics =
        config.metrics.then(|| TileMetrics::new(spine.spine.base_dir(), S::app_name(), name));
    let running = RunningStack { members, metrics, min_loop_duration: config.min_loop_duration };
    move || run(name, running, &config, &stop_flag)
}
