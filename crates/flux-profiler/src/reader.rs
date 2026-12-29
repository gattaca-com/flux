use std::{
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use super::{
    drainer::EventsDrainer,
    perf::Schema,
    queue_dir::{QUEUE_DIR, QueueDir, enable_profiler, in_process_app},
    symbols::{CrossProcessSymbolsResolver, InProcessSymbolsResolver},
};

pub struct CrossProcessReader {
    drainer: EventsDrainer,
    resolver: CrossProcessSymbolsResolver,
    pid: u32,
}

impl CrossProcessReader {
    pub fn attach(app: &str) -> Option<Self> {
        let dir = QueueDir::new(app);
        let pid = dir.live_pid()?;
        let schema = dir.perf_schema().unwrap_or_else(Schema::empty);
        Some(Self {
            drainer: EventsDrainer::new(dir, schema),
            resolver: CrossProcessSymbolsResolver::new(pid),
            pid,
        })
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn filter_short_frames(&mut self, min: Duration) {
        self.drainer.filter_short_frames(min);
    }

    pub fn poll(&mut self) -> bool {
        self.drainer.poll(&self.resolver)
    }

    /// Drains already-discovered thread rings without scanning for new ones.
    pub fn poll_attached(&mut self) -> bool {
        self.drainer.poll_attached(&self.resolver)
    }

    pub fn events(&self) -> &EventsDrainer {
        &self.drainer
    }

    pub fn dump_and_release(&mut self, out: impl std::io::Write) -> std::io::Result<()> {
        self.drainer.dump_and_release(out)
    }

    pub fn release(&mut self) {
        self.drainer.release();
    }
}

const STATE_RUNNING: u8 = 0;
const STATE_DRAIN: u8 = 1;
const STATE_ABORT: u8 = 2;

pub struct InProcessReader {
    state: Arc<AtomicU8>,
    handle: Option<JoinHandle<EventsDrainer>>,
}

impl InProcessReader {
    pub fn start() -> Self {
        enable_profiler(&in_process_app());
        let dir = QUEUE_DIR.get().expect("enable_profiler locked it").clone();
        let state = Arc::new(AtomicU8::new(STATE_RUNNING));
        let handle = {
            let state = state.clone();
            thread::Builder::new()
                .name("flamegraph-reader".to_owned())
                .spawn(move || Self::run(&state, dir))
                .expect("spawn flamegraph reader")
        };
        Self { state, handle: Some(handle) }
    }

    pub fn collect(mut self) -> EventsDrainer {
        self.state.store(STATE_DRAIN, Ordering::Release);
        self.handle.take().expect("reader thread already joined").join().unwrap_or_else(|_| {
            let dir = QUEUE_DIR.get().expect("start locked it").clone();
            EventsDrainer::new(dir, Schema::local().clone())
        })
    }

    fn run(state: &AtomicU8, dir: QueueDir) -> EventsDrainer {
        let mut drainer = EventsDrainer::new(dir, Schema::local().clone());
        loop {
            match state.load(Ordering::Acquire) {
                STATE_ABORT => break,
                STATE_DRAIN => {
                    if !drainer.poll(&InProcessSymbolsResolver) {
                        break;
                    }
                }
                _ => {
                    let more = drainer.poll(&InProcessSymbolsResolver);
                    if !more && state.load(Ordering::Acquire) == STATE_RUNNING {
                        thread::sleep(Duration::from_millis(1));
                    }
                }
            }
        }
        drainer
    }
}

impl Drop for InProcessReader {
    fn drop(&mut self) {
        self.state.store(STATE_ABORT, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::significant_drop_tightening)] // RAII guards held to scope end
    use std::thread;

    use super::*;
    use crate::{mark::Mark, producer, queue_dir::RING_CAPACITY, test_shmem::ShmemGuard};

    fn record_open(name: &'static str) {
        producer::thread_producers().expect("profiler enabled").push(Mark::open(name));
    }

    fn record_close(name: &'static str) {
        producer::thread_producers().expect("profiler enabled").push(Mark::close(name));
    }

    pub(crate) fn open_frames(events: &EventsDrainer, name: &str) -> usize {
        events
            .threads()
            .flat_map(|t| t.marks.iter().filter(|m| m.is_open()))
            .filter(|m| events.meta().names.get(&m.id).is_some_and(|n| n == name))
            .count()
    }

    fn lossy(events: &EventsDrainer) -> bool {
        events.threads().any(|t| t.loss.is_lossy())
    }

    #[test]
    fn drain_discovers_every_thread_ring() {
        let _guard = ShmemGuard::new();
        let reader = InProcessReader::start();

        let spawn = |tag: &'static str, reps: usize| {
            thread::Builder::new()
                .name(format!("drainer-{tag}"))
                .spawn(move || {
                    let (outer, inner) = ("outer", "inner");
                    for _ in 0..reps {
                        record_open(outer);
                        record_open(inner);
                        record_close(inner);
                        record_close(outer);
                    }
                })
                .unwrap()
        };

        spawn("a", 3).join().unwrap();
        spawn("b", 5).join().unwrap();

        let events = reader.collect();
        assert!(!lossy(&events), "test rings are larger than the few marks produced");
        assert_eq!(open_frames(&events, "outer"), 8, "both threads' outer frames");
        assert_eq!(open_frames(&events, "inner"), 8, "both threads' inner frames");
    }

    #[test]
    fn same_named_threads_do_not_share_a_ring() {
        use std::sync::{Arc, Barrier};

        let _guard = ShmemGuard::new();
        let reader = InProcessReader::start();

        let barrier = Arc::new(Barrier::new(2));
        let spawn = |reps: usize| {
            let barrier = barrier.clone();
            thread::Builder::new()
                .name("dup".to_owned())
                .spawn(move || {
                    for _ in 0..reps {
                        record_open("work");
                        record_close("work");
                    }
                    barrier.wait();
                })
                .unwrap()
        };

        let a = spawn(3);
        let b = spawn(5);
        a.join().unwrap();
        b.join().unwrap();

        let events = reader.collect();
        assert!(!lossy(&events));
        assert_eq!(events.threads().count(), 2, "one ring per thread despite the shared name");
        assert!(events.threads().all(|t| t.name == "dup"), "tid is stripped back off for display");
        let mut tids: Vec<u64> = events.threads().map(|t| t.tid).collect();
        tids.sort_unstable();
        tids.dedup();
        assert_eq!(tids.len(), 2, "each ring carries its own tid");
        assert_eq!(open_frames(&events, "work"), 8, "3 + 5 opens across both rings");
    }

    #[test]
    fn flamegraph_reader_resolves_names_cross_process() {
        let guard = ShmemGuard::new();
        enable_profiler("test");

        thread::Builder::new()
            .name("remote-producer".to_owned())
            .spawn(|| {
                let (alpha, beta) = ("alpha", "beta");
                for _ in 0..4 {
                    record_open(alpha);
                    record_open(beta);
                    record_close(beta);
                    record_close(alpha);
                }
            })
            .unwrap()
            .join()
            .unwrap();

        let mut reader = CrossProcessReader::attach(guard.app()).expect("pid published");
        reader.poll();

        assert!(!lossy(reader.events()));
        assert_eq!(open_frames(reader.events(), "alpha"), 4, "name resolved from on-disk binary");
        assert_eq!(open_frames(reader.events(), "beta"), 4);

        reader.poll();
        reader.poll();
        assert_eq!(open_frames(reader.events(), "alpha"), 4, "re-poll of a static ring grew it");
        assert_eq!(open_frames(reader.events(), "beta"), 4);
    }

    #[test]
    fn exports_fxt_trace() {
        let guard = ShmemGuard::new();
        enable_profiler("test");

        thread::Builder::new()
            .name("trace-producer".to_owned())
            .spawn(|| {
                let (outer, inner) = ("outer", "inner");
                record_open(outer);
                record_open(inner);
                record_close(inner);
                record_close(outer);
            })
            .unwrap()
            .join()
            .unwrap();

        let mut reader = CrossProcessReader::attach(guard.app()).expect("pid published");
        reader.poll();

        let trace = reader.events().fxt_trace();
        assert_eq!(&trace[..8], b"\x10\x00\x04FxT\x16\x00", "FXT magic record");
        assert!(contains(&trace, b"trace-producer"), "track named after the thread");
        assert!(contains(&trace, b"outer") && contains(&trace, b"inner"), "frame names present");
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    /// Synthetic closes retain calls whose real closes were lost. Allow one
    /// extra accounted mark per gap because this producer never nests calls.
    #[test]
    fn stress_loss_accounting_does_not_exceed_production() {
        const CALLS: u64 = 10_000_000;
        const ATTEMPTS: usize = 5;
        let _guard = ShmemGuard::new();
        let mut lossy_run = None;
        for attempt in 0..ATTEMPTS {
            let reader = InProcessReader::start();
            let producer = format!("stress-producer-{attempt}");
            thread::Builder::new()
                .name(producer.clone())
                .spawn(|| {
                    for _ in 0..CALLS {
                        record_open("stress_work");
                        record_close("stress_work");
                    }
                })
                .unwrap()
                .join()
                .unwrap();

            let events = reader.collect();
            // Scheduling can let the reader keep pace. Keep each retry's
            // accounting isolated to its uniquely named producer thread.
            if events.threads().any(|t| t.name == producer && t.loss.is_lossy()) {
                lossy_run = Some((events, producer));
                break;
            }
        }
        let (events, producer) =
            lossy_run.expect("no attempt overran the ring despite lapping it many times over");
        let thread = events.threads().find(|t| t.name == producer).expect("producer reported");
        let closes = |name| {
            thread
                .marks
                .iter()
                .filter(|mark| {
                    !mark.is_open() && events.meta().names.get(&mark.id).is_some_and(|n| n == name)
                })
                .count() as u64
        };
        let retained = closes("stress_work");
        let gaps = closes("<missed>");
        let missed = thread.loss.missed;
        let dropped = thread.loss.dropped;
        let produced_marks = 2 * CALLS;
        println!(
            "produced={produced_marks} retained_calls={retained} missed={missed} \
             dropped={dropped} gaps={gaps}"
        );
        assert!(retained > 0, "reader retained nothing despite polling throughout");
        assert!(retained <= CALLS, "more calls retained than were made");
        assert!(
            missed + 2 * retained + dropped <= produced_marks + gaps,
            "reported loss exceeds production: missed={missed} retained_calls={retained} \
             dropped={dropped} gaps={gaps} produced_marks={produced_marks}"
        );
    }

    #[test]
    fn overrun_is_reported_as_missed_events() {
        let guard = ShmemGuard::new();
        enable_profiler("test");

        thread::Builder::new()
            .name("overrun-producer".to_owned())
            .spawn(|| {
                for _ in 0..RING_CAPACITY {
                    record_open("work");
                    record_close("work");
                }
            })
            .unwrap()
            .join()
            .unwrap();

        let mut reader = CrossProcessReader::attach(guard.app()).expect("pid published");
        reader.poll();

        assert!(lossy(reader.events()), "the loss must be reported");
        assert_eq!(
            open_frames(reader.events(), "work"),
            0,
            "no samples fabricated from the lost prefix"
        );
    }

    #[test]
    fn dropping_in_process_reader_stops_background_thread() {
        use std::sync::{Barrier, atomic::AtomicBool};

        let _guard = ShmemGuard::new();
        let reader = InProcessReader::start();
        let state = Arc::clone(&reader.state);

        // Drop the reader while a busy producer is actively pushing marks: Drop
        // must abort promptly and join the background thread instead of hanging.
        let started = Arc::new(Barrier::new(2));
        let keep_producing = Arc::new(AtomicBool::new(true));
        let started_bg = Arc::clone(&started);
        let flag = Arc::clone(&keep_producing);
        let producer = thread::Builder::new()
            .name("drop-busy-producer".to_owned())
            .spawn(move || {
                record_open("busy");
                record_close("busy");
                started_bg.wait();
                while flag.load(Ordering::Relaxed) {
                    record_open("busy");
                    record_close("busy");
                }
            })
            .unwrap();

        started.wait();
        drop(reader);
        assert_eq!(state.load(Ordering::Acquire), STATE_ABORT);
        assert_eq!(
            Arc::strong_count(&state),
            1,
            "reader thread must have exited before Drop returned"
        );

        keep_producing.store(false, Ordering::Relaxed);
        producer.join().unwrap();
    }
}
