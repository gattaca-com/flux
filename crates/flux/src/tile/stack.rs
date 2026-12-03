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

/// What a runner thread drives: one tile, or a stack of them.
pub(crate) trait Runnable: Send {
    fn try_init(&mut self) -> bool;
    /// Runs one loop and reports whether it did work.
    fn turn(&mut self) -> bool;
    #[cfg(feature = "park")]
    fn can_park(&self) -> bool;
    #[cfg(feature = "park")]
    fn wait_sources(&mut self, fds: &mut Vec<RawFd>) -> Option<Instant>;
    fn teardown(self: Box<Self>);
}

pub(crate) struct AttachedTile<S: FluxSpine, T> {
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

    fn teardown(self: Box<Self>) {
        let Self { tile, mut adapter, .. } = *self;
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

/// Tiles that share one thread: each turn runs every member once, in the
/// order they were added. Add producers before their consumers so a message
/// between members lands in the same turn.
///
/// Each member keeps its own adapter and metrics. Its span covers `try_init`,
/// `wait_sources` and `teardown`; `loop_body` runs in the stack's span. A long
/// member turn delays every other member. No member's `loop_body` runs until
/// every member's `try_init` has returned true.
pub struct TileStack<'a> {
    name: TileName,
    config: TileConfig,
    members: Vec<Member<'a>>,
}

struct Member<'a> {
    span: Span,
    tile: Box<dyn Runnable + 'a>,
}

impl<'a> TileStack<'a> {
    /// `config` applies to the stack's thread. Its metrics flag also covers
    /// every member, and its loop pacing applies to the whole turn.
    pub fn new(name: &str, config: TileConfig) -> Self {
        Self { name: TileName::from_str_truncate(name), config, members: Vec::new() }
    }

    pub fn add<S: FluxSpine + 'a, T: Tile<S> + 'a>(
        mut self,
        tile: T,
        spine: &mut ScopedSpine<'a, '_, S>,
    ) -> Self {
        let span = span!(parent: None, Level::INFO, "", tile = %tile.name());
        let tile = AttachedTile::connect(tile, spine, self.config.metrics, None);
        self.members.push(Member { span, tile: Box::new(tile) });
        self
    }
}

struct RunningStack<'a> {
    members: Vec<Member<'a>>,
    metrics: Option<TileMetrics>,
    min_loop_duration: Option<Duration>,
}

impl Runnable for RunningStack<'_> {
    /// Every member gets a call each round, so none waits on another's
    /// `loop_body` before its own `try_init` returns.
    fn try_init(&mut self) -> bool {
        let mut ready = true;
        for member in &mut self.members {
            ready &= member.span.in_scope(|| member.tile.try_init());
        }
        ready
    }

    #[inline]
    fn turn(&mut self) -> bool {
        let Self { members, metrics, min_loop_duration } = self;
        paced_turn(metrics, *min_loop_duration, IngestionTime::now, || {
            let mut worked = false;
            for member in members.iter_mut() {
                worked |= member.tile.turn();
            }
            worked
        })
    }

    #[cfg(feature = "park")]
    fn can_park(&self) -> bool {
        self.members.iter().all(|member| member.tile.can_park())
    }

    #[cfg(feature = "park")]
    fn wait_sources(&mut self, fds: &mut Vec<RawFd>) -> Option<Instant> {
        self.members
            .iter_mut()
            .filter_map(|member| member.span.in_scope(|| member.tile.wait_sources(fds)))
            .min()
    }

    fn teardown(self: Box<Self>) {
        for Member { span, tile } in self.members.into_iter().rev() {
            span.in_scope(|| tile.teardown());
        }
    }
}

/// Runs the stack's members on one spawned thread, until the stop flag is set.
pub fn attach_stack<'a, S: FluxSpine>(stack: TileStack<'a>, spine: &mut ScopedSpine<'a, '_, S>) {
    let name = stack.name;
    let stack_size = stack.config.stack_size;
    let run = stack_runner(stack, spine);
    spawn(name, stack_size, run, spine);
}

/// The stack's whole life as one closure, like
/// [`tile_runner`](super::tile_runner).
pub fn stack_runner<'a, S: FluxSpine>(
    stack: TileStack<'a>,
    spine: &mut ScopedSpine<'a, '_, S>,
) -> impl FnOnce() + Send + use<'a, S> {
    let TileStack { name, config, members } = stack;
    let stop_flag = spine.stop_flag.clone();
    let metrics =
        config.metrics.then(|| TileMetrics::new(spine.spine.base_dir(), S::app_name(), name));
    let running = RunningStack { members, metrics, min_loop_duration: config.min_loop_duration };
    move || run(name, Box::new(running), &config, &stop_flag)
}
