use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use flux::{
    communication::{ShmemData, cleanup_shmem},
    persistence::Persistable,
    spine::{SpineAdapter, SpineQueue},
    tile::{Tile, TileConfig, TileInfo, TileName, TileStack, attach_stack, attach_tile},
};
use flux_timing::Duration;
use flux_utils::directories::{shmem_dir_data_with_base, shmem_dir_queues_with_base};
use serde::{Deserialize, Serialize};
use spine_derive::from_spine;
use type_hash_derive::TypeHash;

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, TypeHash)]
#[repr(C)]
struct MsgA(u64);

impl Persistable for MsgA {
    const PERSIST_DIR: &'static str = "msg_a";
}

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, TypeHash)]
#[repr(C)]
struct MsgB(u8);

impl Persistable for MsgB {
    const PERSIST_DIR: &'static str = "msg_b";
}

#[from_spine("spine-test-app")]
#[derive(Debug)]
struct TestSpine {
    pub tile_info: ShmemData<TileInfo>,
    #[queue(size(2usize.pow(14)))]
    pub qa: SpineQueue<MsgA>,
    #[queue(size(2usize.pow(14)))]
    pub qb: SpineQueue<MsgB>,
}

#[from_spine("spine-pair-timer-test", per_producer_consumer_timers)]
#[derive(Debug)]
struct PairTimerSpine {
    pub tile_info: ShmemData<TileInfo>,
    pub qa: SpineQueue<MsgA>,
}

#[derive(Clone, Copy, Default)]
struct Writer;

impl Tile<TestSpine> for Writer {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<TestSpine>) {
        adapter.produce(MsgA(42));
    }
}

#[derive(Clone)]
struct Reader {
    received: Arc<AtomicU64>,
}

impl Tile<TestSpine> for Reader {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<TestSpine>) {
        let mut got_one = false;
        adapter.consume(|m: MsgA, _| {
            self.received.store(m.0, Ordering::Relaxed);
            got_one = true;
        });
        if got_one {
            adapter.request_stop_scope();
        }
    }
}

fn all_files_under(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    if !root.exists() {
        return out;
    }
    for entry in std::fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if path.is_dir() {
            out.extend(all_files_under(&path));
        } else {
            out.push(path);
        }
    }
    out
}

#[derive(Clone, Copy, Default)]
struct PairProducerA;

impl Tile<PairTimerSpine> for PairProducerA {
    fn loop_body(&mut self, _adapter: &mut SpineAdapter<PairTimerSpine>) {}

    fn name(&self) -> TileName {
        TileName::from_str_truncate("pair_producer_a")
    }
}

impl Tile<TestSpine> for PairProducerA {
    fn loop_body(&mut self, _adapter: &mut SpineAdapter<TestSpine>) {}

    fn name(&self) -> TileName {
        TileName::from_str_truncate("pair_producer_a")
    }
}

#[derive(Clone, Copy, Default)]
struct PairProducerB;

impl Tile<PairTimerSpine> for PairProducerB {
    fn loop_body(&mut self, _adapter: &mut SpineAdapter<PairTimerSpine>) {}

    fn name(&self) -> TileName {
        TileName::from_str_truncate("pair_producer_b")
    }
}

impl Tile<TestSpine> for PairProducerB {
    fn loop_body(&mut self, _adapter: &mut SpineAdapter<TestSpine>) {}

    fn name(&self) -> TileName {
        TileName::from_str_truncate("pair_producer_b")
    }
}

#[derive(Clone, Copy, Default)]
struct PairConsumer;

impl Tile<PairTimerSpine> for PairConsumer {
    fn loop_body(&mut self, _adapter: &mut SpineAdapter<PairTimerSpine>) {}

    fn name(&self) -> TileName {
        TileName::from_str_truncate("pair_consumer")
    }
}

impl Tile<TestSpine> for PairConsumer {
    fn loop_body(&mut self, _adapter: &mut SpineAdapter<TestSpine>) {}

    fn name(&self) -> TileName {
        TileName::from_str_truncate("pair_consumer")
    }
}

/// Creates a spine with a custom temp `base_dir`, attaches two tiles
/// (writer + reader), runs until the reader receives a message, then
/// asserts that every shared-memory file was created inside the
/// specified `base_dir` and nowhere else.
#[test]
fn all_shmem_files_reside_in_base_dir() {
    let tmp = tempfile::tempdir().expect("create temp dir");
    let base = tmp.path();

    let mut spine = TestSpine::new_with_base_dir(base, None);

    let got = Arc::new(AtomicU64::new(0));

    std::thread::scope(|scope| {
        let mut scoped = flux::spine::ScopedSpine::new(&mut spine, scope, None, None);

        attach_tile(
            Reader { received: got.clone() },
            &mut scoped,
            TileConfig::background(None, None),
        );
        attach_tile(
            Writer,
            &mut scoped,
            TileConfig::background(None, Some(Duration::from_millis(10))),
        );
    });

    assert_eq!(got.load(Ordering::Relaxed), 42, "reader should have received the value");

    let files = all_files_under(base);
    assert!(!files.is_empty(), "expected at least one shmem file inside {}", base.display());

    let queues_dir = shmem_dir_queues_with_base(base, "spine-test-app");
    assert!(queues_dir.is_dir(), "queues dir should exist: {}", queues_dir.display());

    let data_dir = shmem_dir_data_with_base(base, "spine-test-app");
    assert!(data_dir.is_dir(), "data dir should exist: {}", data_dir.display());

    let tile_info_file = data_dir.join("TileInfo");
    assert!(tile_info_file.exists(), "TileInfo shmem should exist at {}", tile_info_file.display());

    let queue_files: Vec<_> = files
        .iter()
        .filter(|p| {
            let name = p.file_name().unwrap().to_string_lossy();
            name.contains("InternalMessage")
        })
        .collect();
    assert!(
        queue_files.len() >= 2,
        "expected at least 2 queue files (MsgA + MsgB), got {}: {:?}",
        queue_files.len(),
        queue_files
    );

    let timing_files_exists = files.iter().any(|p| {
        let name = p.file_name().unwrap().to_string_lossy();
        name.starts_with("timing-")
    });
    assert!(timing_files_exists, "expected timing shmem files, found none");

    let latency_files_exists = files.iter().any(|p| {
        let name = p.file_name().unwrap().to_string_lossy();
        name.starts_with("latency-")
    });
    assert!(latency_files_exists, "expected latency shmem files, found none");

    let metrics_files_exists = files.iter().any(|p| {
        let name = p.file_name().unwrap().to_string_lossy();
        name.starts_with("tilemetrics-")
    });
    assert!(metrics_files_exists, "expected tilemetrics shmem files inside base_dir, found none");

    for f in &files {
        assert!(
            f.starts_with(base),
            "shmem file {} is NOT inside base_dir {}",
            f.display(),
            base.display()
        );
    }

    cleanup_shmem(base);
}

#[test]
fn per_producer_consumer_timer_files_are_created() {
    let tmp = tempfile::tempdir().expect("create temp dir");
    let base = tmp.path();

    let mut spine = PairTimerSpine::new_with_base_dir(base, None);
    let mut producer_a = SpineAdapter::connect_tile(&PairProducerA, &mut spine);
    let mut producer_b = SpineAdapter::connect_tile(&PairProducerB, &mut spine);
    let mut consumer = SpineAdapter::connect_tile(&PairConsumer, &mut spine);

    consumer.subscribe_broadcast::<MsgA>();

    let mut sum = 0;
    producer_a.produce(MsgA(1));
    producer_b.produce(MsgA(2));
    consumer.consume(|msg: MsgA, _| {
        sum += msg.0;
    });

    assert_eq!(sum, 3);

    let files = all_files_under(base);
    for expected in [
        "timing-pair_consumer-pair_producer_a-MsgA",
        "latency-pair_consumer-pair_producer_a-MsgA",
        "timing-pair_consumer-pair_producer_b-MsgA",
        "latency-pair_consumer-pair_producer_b-MsgA",
    ] {
        assert!(
            files.iter().any(|path| path.file_name().is_some_and(|name| name == expected)),
            "expected {expected}, found {files:?}",
        );
    }

    cleanup_shmem(base);
}

#[test]
fn ad_hoc_consume_with_producer_timers_creates_pair_timer_files() {
    let tmp = tempfile::tempdir().expect("create temp dir");
    let base = tmp.path();

    let mut spine = TestSpine::new_with_base_dir(base, None);
    let mut producer_a = SpineAdapter::connect_tile(&PairProducerA, &mut spine);
    let mut producer_b = SpineAdapter::connect_tile(&PairProducerB, &mut spine);
    let mut consumer = SpineAdapter::connect_tile(&PairConsumer, &mut spine);

    consumer.subscribe_broadcast::<MsgA>();

    let mut sum = 0;
    producer_a.produce(MsgA(1));
    producer_b.produce(MsgA(2));
    consumer.consume_with_producer_timers(|msg: MsgA, _| {
        sum += msg.0;
    });

    assert_eq!(sum, 3);

    let files = all_files_under(base);
    for expected in [
        "timing-pair_consumer-pair_producer_a-MsgA",
        "latency-pair_consumer-pair_producer_a-MsgA",
        "timing-pair_consumer-pair_producer_b-MsgA",
        "latency-pair_consumer-pair_producer_b-MsgA",
    ] {
        assert!(
            files.iter().any(|path| path.file_name().is_some_and(|name| name == expected)),
            "expected {expected}, found {files:?}",
        );
    }

    cleanup_shmem(base);
}

#[test]
fn on_attach_subscribes_before_runner_starts() {
    struct Subscriber {
        attaching_thread: std::thread::ThreadId,
        attached: Arc<AtomicU64>,
        received: Arc<AtomicU64>,
    }

    impl Tile<TestSpine> for Subscriber {
        fn on_attach(&mut self, adapter: &mut SpineAdapter<TestSpine>) {
            assert_eq!(std::thread::current().id(), self.attaching_thread);
            self.attached.fetch_add(1, Ordering::Relaxed);
            adapter.subscribe_broadcast::<MsgA>();
        }

        fn try_init(&mut self, _: &mut SpineAdapter<TestSpine>) -> bool {
            assert_eq!(self.attached.load(Ordering::Relaxed), 1);
            true
        }

        fn loop_body(&mut self, adapter: &mut SpineAdapter<TestSpine>) {
            adapter.consume(|msg: MsgA, _| {
                self.received.fetch_add(msg.0, Ordering::Relaxed);
            });
            adapter.request_stop_scope();
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let mut spine = TestSpine::new_with_base_dir(tmp.path(), None);
    let attached = Arc::new(AtomicU64::new(0));
    let received = Arc::new(AtomicU64::new(0));
    std::thread::scope(|scope| {
        let mut scoped = flux::spine::ScopedSpine::new(&mut spine, scope, None, None);
        let run = flux::tile::tile_runner(
            Subscriber {
                attaching_thread: std::thread::current().id(),
                attached: attached.clone(),
                received: received.clone(),
            },
            &mut scoped,
            TileConfig::background(None, None).without_metrics(),
        );
        assert_eq!(attached.load(Ordering::Relaxed), 1);
        let mut producer = SpineAdapter::connect_tile(&Writer, scoped.spine);
        producer.produce(MsgA(42));
        scope.spawn(run).join().unwrap();
    });
    assert_eq!(attached.load(Ordering::Relaxed), 1);
    assert_eq!(received.load(Ordering::Relaxed), 42);
    cleanup_shmem(tmp.path());
}

#[test]
fn stack_delivers_within_a_turn_and_tears_down_in_reverse() {
    struct Source {
        log: Arc<std::sync::Mutex<Vec<&'static str>>>,
        sent: bool,
    }

    impl Tile<TestSpine> for Source {
        fn loop_body(&mut self, adapter: &mut SpineAdapter<TestSpine>) {
            if !std::mem::replace(&mut self.sent, true) {
                adapter.produce(MsgA(7));
            }
        }

        fn teardown(self, _: &mut SpineAdapter<TestSpine>) {
            self.log.lock().unwrap().push("source");
        }
    }

    struct Sink {
        log: Arc<std::sync::Mutex<Vec<&'static str>>>,
        turns: u64,
        received_on_turn: Arc<AtomicU64>,
    }

    impl Tile<TestSpine> for Sink {
        fn on_attach(&mut self, adapter: &mut SpineAdapter<TestSpine>) {
            adapter.subscribe_broadcast::<MsgA>();
        }

        fn loop_body(&mut self, adapter: &mut SpineAdapter<TestSpine>) {
            self.turns += 1;
            let mut got = false;
            adapter.consume(|_: MsgA, _| got = true);
            if got {
                self.received_on_turn.store(self.turns, Ordering::Relaxed);
                adapter.request_stop_scope();
            }
        }

        fn teardown(self, _: &mut SpineAdapter<TestSpine>) {
            self.log.lock().unwrap().push("sink");
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let mut spine = TestSpine::new_with_base_dir(tmp.path(), None);
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let received_on_turn = Arc::new(AtomicU64::new(0));
    std::thread::scope(|scope| {
        let mut scoped = flux::spine::ScopedSpine::new(&mut spine, scope, None, None);
        let stack = TileStack::new("stack", TileConfig::background(None, None).without_metrics())
            .add(Source { log: log.clone(), sent: false }, &mut scoped)
            .add(
                Sink { log: log.clone(), turns: 0, received_on_turn: received_on_turn.clone() },
                &mut scoped,
            );
        attach_stack(stack, &mut scoped);
    });
    assert_eq!(received_on_turn.load(Ordering::Relaxed), 1);
    assert_eq!(*log.lock().unwrap(), ["sink", "source"]);
    cleanup_shmem(tmp.path());
}
