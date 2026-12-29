//! Joins a run's per-thread shmem rings into retained events by sequence
//! number: the producer pushes a mark and its counter samples back-to-back,
//! so entry N of every ring belongs to the same `#[timed]` event. Ring
//! overruns are consumed at the join, so the
//! retained events are always well-formed, sample-aligned stacks and
//! folds/exports need no gap handling of their own.
//!
//! Frame names are resolved as marks are drained, not at read time: a
//! cross-process reader reads them from the live producer's binary, which may
//! be gone by then.

use std::io;

use flux_communication::QueueError;
use rustc_hash::FxHashMap;
use tracing::warn;

use super::{
    allocator::AllocSample,
    fxt,
    mark::{MISSED_ID, Mark},
    perf::{PerfSample, Schema},
    queue_dir::QueueDir,
    ring_drainer::Rings,
    socket_clock::SocketClocks,
    symbols::FrameResolver,
};

/// A drain's render/match labels: frame-id → resolved name, and the perf event
/// vocabulary the counter samples are positional in.
#[derive(Clone)]
pub struct FlamegraphMeta {
    pub names: FxHashMap<u64, String>,
    pub schema: Schema,
}

/// How much of a thread's stream was lost since the last
/// [dump](EventsDrainer::dump_and_release) (ever, when none ran).
///
/// `missed` events were overwritten in a ring before the reader drained them
/// (producer outran reader), and `dropped` drained closes were discarded
/// because a gap took their open. The gaps themselves are retained as
/// `<missed>` frames.
#[derive(Clone, Copy, Default)]
pub struct Loss {
    pub missed: u64,
    pub dropped: u64,
}

impl Loss {
    pub fn is_lossy(&self) -> bool {
        self.missed > 0 || self.dropped > 0
    }
}

/// One drained thread's retained event stream: `marks[i]`, `perf[i]` and
/// `alloc[i]` belong to the same `#[timed]` event (a sample slice is empty
/// when its ring is absent).
pub struct ThreadEvents<'a> {
    pub name: &'a str,
    pub tid: u64,
    /// Assigned when the thread's ring is first seen and unchanged after, so a
    /// thread keeps it across dumps even in the ones it produced nothing for —
    /// what lets an export identify it in every segment it wrote.
    pub id: u64,
    pub marks: &'a [Mark],
    pub perf: &'a [PerfSample],
    pub alloc: &'a [AllocSample],
    pub loss: Loss,
    /// Newest time already written for this thread. A new clock sample can move
    /// time back a little, and each thread's events have to stay in order.
    pub last_written_ns: u64,
}

fn split_token(token: &str) -> (&str, u64) {
    token
        .rsplit_once('-')
        .and_then(|(name, tid)| tid.parse::<u64>().ok().map(|tid| (name, tid)))
        .unwrap_or((token, 0))
}

pub struct EventsDrainer {
    dir: QueueDir,
    threads: FxHashMap<String, Option<ThreadDrainer>>,
    meta: FlamegraphMeta,
    names_bytes: usize,
    clocks: SocketClocks,
    min_frame_ns: u64,
}

impl EventsDrainer {
    pub(super) fn new(dir: QueueDir, schema: Schema) -> Self {
        let mut names = FxHashMap::default();
        let missed = "<missed>".to_string();
        let names_bytes = missed.capacity() + size_of::<(u64, String)>();
        names.insert(MISSED_ID, missed);
        let meta = FlamegraphMeta { names, schema };
        Self {
            dir,
            threads: FxHashMap::default(),
            meta,
            names_bytes,
            clocks: SocketClocks::calibrate(),
            min_frame_ns: 0,
        }
    }

    /// Discard a completed top-level frame (the close that empties the stack)
    /// as it is drained when it spans less than `min` — assumed to be an idle
    /// poll rather than a trace of interest. Frames still open at export and
    /// `<missed>` gap spans are always kept.
    pub fn filter_short_frames(&mut self, min: std::time::Duration) {
        self.min_frame_ns = min.as_nanos().try_into().unwrap_or(u64::MAX);
    }

    pub(super) fn poll(&mut self, resolver: &impl FrameResolver) -> bool {
        for thread in self.dir.event_threads() {
            // Threads are only ever added, so the count is the next free id.
            let id = self.threads.len() as u64 + 1;
            self.threads.entry(thread).or_insert_with_key(|token| {
                ThreadDrainer::open(&self.dir, token, id)
                    .inspect_err(
                        |e| warn!(%token, %e, "event ring present but unreadable; skipped"),
                    )
                    .ok()
            });
        }
        self.poll_attached(resolver)
    }

    pub(super) fn poll_attached(&mut self, resolver: &impl FrameResolver) -> bool {
        let mut more = false;
        for thread in self.threads.values_mut().flatten() {
            more |= thread.poll(
                &mut self.meta.names,
                &mut self.names_bytes,
                resolver,
                &self.clocks,
                self.min_frame_ns,
            );
        }
        more
    }

    pub fn threads(&self) -> impl Iterator<Item = ThreadEvents<'_>> {
        self.threads.iter().filter_map(|(token, t)| {
            let t = t.as_ref()?;
            let (name, tid) = split_token(token);
            Some(ThreadEvents {
                name,
                tid,
                id: t.id,
                marks: &t.events.marks,
                perf: &t.events.perf,
                alloc: &t.events.alloc,
                loss: t.loss(),
                last_written_ns: t.last_written_ns,
            })
        })
    }

    pub fn meta(&self) -> &FlamegraphMeta {
        &self.meta
    }

    pub fn retained_bytes(&self) -> usize {
        self.threads.values().flatten().map(ThreadDrainer::retained_bytes).sum::<usize>() +
            self.names_bytes
    }

    pub fn write_trace(&self, out: impl io::Write) -> io::Result<()> {
        fxt::write(self.threads(), &self.meta, &self.clocks, out)
    }

    pub fn fxt_trace(&self) -> Vec<u8> {
        fxt::trace(self.threads(), &self.meta, &self.clocks)
    }

    pub fn dump_and_release(&mut self, out: impl io::Write) -> io::Result<()> {
        let dumped = self.threads.iter().filter_map(|(token, t)| {
            let t = t.as_ref()?;
            let n = t.completed_len();
            let loss = t.loss();
            (n > 0 || loss.is_lossy()).then(|| {
                let (name, tid) = split_token(token);
                ThreadEvents {
                    name,
                    tid,
                    id: t.id,
                    marks: &t.events.marks[..n],
                    perf: &t.events.perf[..n.min(t.events.perf.len())],
                    alloc: &t.events.alloc[..n.min(t.events.alloc.len())],
                    loss,
                    last_written_ns: t.last_written_ns,
                }
            })
        });
        fxt::write(dumped, &self.meta, &self.clocks, out)?;
        self.release();
        self.clocks.recalibrate();
        Ok(())
    }

    /// Loss stays a per-interval delta, so an accumulating caller sees each
    /// loss once.
    pub fn release(&mut self) {
        for thread in self.threads.values_mut().flatten() {
            thread.release_dumped(&self.clocks);
        }
    }
}

/// Index-aligned event vecs, appended only as a unit so an event's samples
/// never separate from its mark; a sample vec stays empty when its ring is
/// absent.
#[derive(Default)]
struct EventsData {
    marks: Vec<Mark>,
    perf: Vec<PerfSample>,
    alloc: Vec<AllocSample>,
}

impl EventsData {
    fn push(&mut self, mark: Mark, perf: Option<PerfSample>, alloc: Option<AllocSample>) {
        self.marks.push(mark);
        self.perf.extend(perf);
        self.alloc.extend(alloc);
    }

    fn reserve(&mut self, additional: usize, has_perf: bool, has_alloc: bool) {
        self.marks.reserve(additional);
        if has_perf {
            self.perf.reserve(additional);
        }
        if has_alloc {
            self.alloc.reserve(additional);
        }
    }

    fn last_samples(&self) -> (Option<PerfSample>, Option<AllocSample>) {
        (self.perf.last().copied(), self.alloc.last().copied())
    }

    /// Remove the `dumped` events an export just wrote, keeping room for the
    /// next interval. Shrinking every release would reallocate the retained
    /// stream each interval, so only a peak past `MAX_OVERSHOOT` is reclaimed —
    /// until then it pins `retained_bytes`, the daemon's memory budget.
    fn release(&mut self, dumped: usize) {
        const KEEP_INTERVALS: usize = 2;
        const MIN_EVENTS: usize = 1 << 12;
        const MAX_OVERSHOOT: usize = 4;

        let target_capacity = (self.marks.len() * KEEP_INTERVALS).max(MIN_EVENTS);
        self.marks.drain(..dumped);
        self.perf.drain(..dumped.min(self.perf.len()));
        self.alloc.drain(..dumped.min(self.alloc.len()));

        if self.marks.capacity() > target_capacity * MAX_OVERSHOOT {
            self.marks.shrink_to(target_capacity);
            self.perf.shrink_to(target_capacity);
            self.alloc.shrink_to(target_capacity);
        }
    }

    fn truncate(&mut self, len: usize) {
        self.marks.truncate(len);
        self.perf.truncate(len);
        self.alloc.truncate(len);
    }

    fn retained_bytes(&self) -> usize {
        self.marks.capacity() * size_of::<Mark>() +
            self.perf.capacity() * size_of::<PerfSample>() +
            self.alloc.capacity() * size_of::<AllocSample>()
    }
}

struct ThreadDrainer {
    rings: Rings,
    id: u64,
    events: EventsData,
    /// Stack of opens whose close hasn't arrived yet.
    open_ids: Vec<u64>,
    /// Retained index of the current top-level frame's open, the truncation
    /// point when the frame closes below the short-frame threshold.
    frame_start: usize,
    /// Set when an overlapping close splits the current top-level frame, so
    /// short-frame filtering does not drop the reopened tail in isolation.
    frame_has_overlap: bool,
    unmatched_closes: u64,
    expected_seq: u64,
    /// Loss totals already reported by earlier dumps; a dump reports the
    /// delta so no interval's loss is reported twice.
    dumped_loss: Loss,
    /// Newest time written for this thread, so a new clock sample cannot put a
    /// later mark before an earlier one.
    last_written_ns: u64,
}

impl ThreadDrainer {
    fn open(dir: &QueueDir, token: &str, id: u64) -> Result<Self, QueueError> {
        Ok(Self {
            rings: Rings::open(dir, token)?,
            id,
            events: EventsData::default(),
            open_ids: Vec::new(),
            frame_start: 0,
            frame_has_overlap: false,
            unmatched_closes: 0,
            expected_seq: 0,
            dumped_loss: Loss::default(),
            last_written_ns: 0,
        })
    }

    fn poll(
        &mut self,
        names: &mut FxHashMap<u64, String>,
        names_bytes: &mut usize,
        resolver: &impl FrameResolver,
        clocks: &SocketClocks,
        min_frame_ns: u64,
    ) -> bool {
        let more = self.rings.drain();
        let slowest_cursor = self.rings.slowest_cursor();

        while let Some((seq, mark)) = self.rings.marks.pop_ready(slowest_cursor) {
            let (perf, alloc) = self.take_samples(seq);

            if seq != self.expected_seq {
                self.record_gap(mark.ts, perf, alloc);
            }
            self.expected_seq = seq + 1;

            if mark.is_open() {
                let id = mark.id;
                names.entry(id).or_insert_with(|| {
                    let name = resolver
                        .resolve(id, mark.name_len())
                        .unwrap_or_else(|| format!("unknown_{id}"));
                    *names_bytes += name.capacity() + size_of::<(u64, String)>();
                    name
                });
                if self.open_ids.is_empty() {
                    self.frame_start = self.events.marks.len();
                }
                self.open_ids.push(id);
                self.events.push(mark, perf, alloc);
            } else if self.open_ids.last() == Some(&mark.id) {
                self.open_ids.pop();
                self.events.push(mark, perf, alloc);
                if self.open_ids.is_empty() {
                    if min_frame_ns != 0 && !self.frame_has_overlap {
                        self.drop_short_top_frame(mark.ts, clocks, min_frame_ns);
                    }
                    self.frame_has_overlap = false;
                }
            } else {
                self.close_overlapping(mark, perf.as_ref(), alloc.as_ref());
            }
        }
        more
    }

    /// Out-of-order or unmatched close (the LIFO fast path is handled inline
    /// in [`poll`](Self::poll)).
    ///
    /// FXT duration tracks are strictly LIFO, so an overlapping close unwinds
    /// the spans opened above it, closes the target, and reopens them at the
    /// same timestamp and counter sample.
    #[cold]
    #[inline(never)]
    fn close_overlapping(
        &mut self,
        mark: Mark,
        perf: Option<&PerfSample>,
        alloc: Option<&AllocSample>,
    ) {
        let search_len = self.open_ids.len().saturating_sub(1);
        let Some(pos) = self.open_ids[..search_len].iter().rposition(|&id| id == mark.id) else {
            self.unmatched_closes += 1;
            return;
        };
        let perf = perf.copied();
        let alloc = alloc.copied();
        let unwind_count = self.open_ids.len() - pos - 1;
        self.events.reserve(2 * unwind_count + 1, perf.is_some(), alloc.is_some());
        for &id in self.open_ids[pos + 1..].iter().rev() {
            self.events.push(Mark::from_parts(id, mark.ts, false), perf, alloc);
        }
        self.events.push(mark, perf, alloc);
        self.open_ids.remove(pos);
        if pos == 0 {
            self.frame_start = self.events.marks.len();
            self.frame_has_overlap = true;
        }
        for &id in &self.open_ids[pos..] {
            self.events.push(Mark::from_parts(id, mark.ts, true), perf, alloc);
        }
    }

    /// Discard the just-closed top-level frame if it completed in less than
    /// `min_frame_ns`: truncate the retained events back to its open.
    #[cold]
    fn drop_short_top_frame(&mut self, close_ts: u64, clocks: &SocketClocks, min_frame_ns: u64) {
        let open_ts = self.events.marks[self.frame_start].ts;
        if clocks.resolve_ns(close_ts).saturating_sub(clocks.resolve_ns(open_ts)) < min_frame_ns {
            self.events.truncate(self.frame_start);
        }
    }

    /// The samples pushed with mark `seq`, or the last retained ones if a
    /// ring lost it to a hole; `None` when the ring doesn't exist.
    fn take_samples(&mut self, seq: u64) -> (Option<PerfSample>, Option<AllocSample>) {
        let (last_perf, last_alloc) = self.events.last_samples();
        (
            self.rings.perf.as_mut().map(|ring| ring.take_at(seq, last_perf)),
            self.rings.alloc.as_mut().map(|ring| ring.take_at(seq, last_alloc)),
        )
    }

    /// Record a ring hole: every pending open spans it and will never see its
    /// real close (that close later arrives unmatched and drops), so close
    /// them all at the last retained mark and keep the gap as a `<missed>`
    /// frame carrying the gap's time and counter delta.
    fn record_gap(
        &mut self,
        gap_end_ts: u64,
        perf: Option<PerfSample>,
        alloc: Option<AllocSample>,
    ) {
        let Some(gap_start_ts) = self.events.marks.last().map(|mark| mark.ts) else {
            return;
        };
        let (last_perf, last_alloc) = self.events.last_samples();
        while let Some(id) = self.open_ids.pop() {
            self.events.push(Mark::from_parts(id, gap_start_ts, false), last_perf, last_alloc);
        }
        self.frame_has_overlap = false;
        self.events.push(Mark::from_parts(MISSED_ID, gap_start_ts, true), last_perf, last_alloc);
        self.events.push(Mark::from_parts(MISSED_ID, gap_end_ts, false), perf, alloc);
    }

    fn loss(&self) -> Loss {
        Loss {
            missed: self.rings.missed() - self.dumped_loss.missed,
            dropped: self.unmatched_closes - self.dumped_loss.dropped,
        }
    }

    /// Retained events forming completed top-level frames — everything except
    /// the top-level frame still open (and its completed subframes).
    fn completed_len(&self) -> usize {
        if self.open_ids.is_empty() { self.events.marks.len() } else { self.frame_start }
    }

    fn release_dumped(&mut self, clocks: &SocketClocks) {
        let n = self.completed_len();
        if let Some(last) = self.events.marks[..n].last() {
            self.last_written_ns = self.last_written_ns.max(clocks.resolve_ns(last.ts));
        }
        self.events.release(n);
        // The in-flight top-level frame's open (if any) is now at index 0.
        self.frame_start = 0;
        self.dumped_loss = Loss { missed: self.rings.missed(), dropped: self.unmatched_closes };
    }

    fn retained_bytes(&self) -> usize {
        self.events.retained_bytes() +
            self.rings.retained_bytes() +
            self.open_ids.capacity() * size_of::<u64>()
    }
}

#[cfg(test)]
mod tests;
