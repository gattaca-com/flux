// `#[from_spine]` emits `extern "C"` FFI checks for queue message types.
#![allow(improper_ctypes)]

use std::{
    collections::HashMap,
    fs,
    io::{ErrorKind, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration as StdDuration, Instant},
};

use flux::{
    communication::{ShmemData, cleanup_shmem},
    spine::{ScopedSpine, SpineAdapter, SpineProducer, SpineQueue},
    tile::{Tile, TileConfig, TileInfo, attach_tile},
};
use flux_gather::{
    Blob, BlobCache, BlobConsumer, BlobEvent, BlobHandler, BlobIo, BlobReader, BlobReceiver,
    BlobShipper, FileToken, GatherQueues, IncomingBlob, ReadError, Token,
};
use flux_timing::{Duration, InternalMessage, Nanos};
use flux_utils::ArrayStr;
use flux_versioned_types::{
    HasVersionedLeaves, Scratch, Versioned, VersionedLeaves, leaves::name_is_path_component,
    versioned_struct,
};
use spine_derive::from_spine;
use type_hash_derive::type_hash_lock;

versioned_struct!(Price =>
    #[type_hash_lock(hash = 5743759228102669910)]
    PriceV1 { pub id: u64, pub value: u64 }
);

versioned_struct!(Fill =>
    #[type_hash_lock(hash = 12390809355146961144)]
    FillV1 { pub id: u64, pub qty: u64 }
);

versioned_struct!(Ignored =>
    #[type_hash_lock(hash = 3345810391355477536)]
    IgnoredV1 { pub x: u64 }
);

versioned_struct!(SlotEnd =>
    #[type_hash_lock(hash = 220327059579474723)]
    SlotEndV1 { pub slot: u64 }
);

#[derive(Clone, Copy, Debug, VersionedLeaves, type_hash_derive::TypeHash)]
enum Telemetry {
    Price(Price),
    Fill(Fill),
    SlotEnd(SlotEnd),
}

versioned_struct!(TestMeta =>
    #[type_hash_lock(hash = 2679133347977192113)]
    TestMetaV1 { pub slot: u64, pub n_blobs: u64, pub instance: ArrayStr<16> }
);

const _: () = assert!(size_of::<TestMeta>() == 40);

impl TestMeta {
    fn path(&self, base: &Path, type_name: &str) -> PathBuf {
        base.join(self.instance.as_str()).join(type_name).join(format!("{}.bin", self.slot))
    }
}

fn test_meta(slot: u64, n_blobs: u64) -> TestMeta {
    TestMeta { slot, n_blobs, instance: ArrayStr::from_str_truncate("inst") }
}

#[from_spine("gather-test")]
#[derive(Debug)]
struct GatherTestSpine {
    pub tile_info: ShmemData<TileInfo>,
    #[queue(size(2usize.pow(10)), gather)]
    pub prices: SpineQueue<Price>,
    #[queue(size(2usize.pow(10)), mtu(1024), gather)]
    pub fills: SpineQueue<Fill>,
    #[queue(size(2usize.pow(10)))]
    pub ignored: SpineQueue<Ignored>,
    #[queue(size(64))]
    pub slot_end: SpineQueue<SlotEnd>,
}

struct Gatherer {
    ready: Arc<AtomicBool>,
    cache: BlobCache,
    shipper: BlobShipper,
    writer: BlobIo,
    base: PathBuf,
    last_slot: u64,
}

impl Gatherer {
    fn flush(&mut self, slot: u64) {
        let meta = test_meta(slot, self.cache.n_blobs() as u64);
        self.cache.flush(&meta, 1, |blob| {
            self.shipper.ship(blob);
            if blob.type_name() != Fill::NAME {
                self.writer
                    .write(blob, &meta.path(&self.base, blob.type_name()))
                    .expect("queue write");
            }
        });
        self.last_slot = slot;
    }
}

impl Tile<GatherTestSpine> for Gatherer {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<GatherTestSpine>) {
        GatherTestSpine::gather_into(adapter, &mut self.cache);
        let mut boundary = None;
        if adapter.consume_internal_message_one(|m: &mut InternalMessage<SlotEnd>, _| {
            boundary = Some(*m);
        }) {
            // rings are independent; drain again so the closing slot is complete
            GatherTestSpine::gather_into(adapter, &mut self.cache);
            let m = boundary.unwrap();
            self.cache.push(&m);
            self.flush(m.slot);
        }
        if self.shipper.drive() | self.writer.poll() {
            adapter.mark_work();
        }
        self.ready.store(true, Ordering::Relaxed);
    }

    fn teardown(mut self, adapter: &mut SpineAdapter<GatherTestSpine>) {
        GatherTestSpine::gather_into(adapter, &mut self.cache);
        self.flush(self.last_slot + 1);
        self.writer.drain();
        let deadline = Instant::now() + StdDuration::from_millis(200);
        while Instant::now() < deadline {
            self.shipper.drive();
            std::thread::sleep(StdDuration::from_millis(1));
        }
    }
}

#[from_spine("gather-test-recv")]
#[derive(Debug)]
struct RecvSpine {
    pub tile_info: ShmemData<TileInfo>,
    #[queue(size(64), mtu(1 << 20))]
    pub blobs: SpineQueue<IncomingBlob>,
    #[queue(size(64))]
    pub disconnect: SpineQueue<Token>,
    #[queue(size(1 << 10))]
    pub telemetry: SpineQueue<Telemetry>,
}

#[derive(Clone, Debug)]
struct Seen {
    meta: TestMeta,
    type_name: String,
    n_messages: u32,
}

/// Every file the receiver writes is loaded back once its write is reported
/// and compared with the bytes that were written.
#[derive(Default)]
struct RoundTrips {
    ok: AtomicUsize,
    problems: Mutex<Vec<String>>,
}

impl RoundTrips {
    fn problem(&self, problem: String) {
        self.problems.lock().unwrap().push(problem);
    }
}

struct RecordingHandler {
    io: BlobIo,
    base: PathBuf,
    seen: Arc<Mutex<Vec<Seen>>>,
    done: Arc<AtomicBool>,
    scratch: Scratch,
    writing: HashMap<FileToken, (PathBuf, Vec<u8>)>,
    loading: HashMap<FileToken, Vec<u8>>,
    round_trips: Arc<RoundTrips>,
}

impl RecordingHandler {
    fn pump(&mut self) -> bool {
        let mut written = Vec::new();
        let loading = &mut self.loading;
        let round_trips = &self.round_trips;
        let reaped = self.io.poll_with(|event| match event {
            BlobEvent::Written { file } => written.push(file),
            BlobEvent::Read { file, bytes } => match loading.remove(&file) {
                Some(expected) if expected == bytes => {
                    round_trips.ok.fetch_add(1, Ordering::Relaxed);
                }
                Some(_) => round_trips.problem(format!("{file:?}: loaded bytes differ")),
                None => round_trips.problem(format!("{file:?}: read never requested")),
            },
            BlobEvent::Failed { file, error } => round_trips.problem(format!("{file:?}: {error}")),
        });
        for file in written {
            let Some((path, bytes)) = self.writing.remove(&file) else {
                self.round_trips.problem(format!("{file:?}: write never requested"));
                continue;
            };
            match self.io.read(&path) {
                Ok(token) => {
                    self.loading.insert(token, bytes);
                }
                Err(error) => self.round_trips.problem(format!("{}: {error}", path.display())),
            }
        }
        reaped
    }
}

impl Tile<RecvSpine> for RecordingHandler {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<RecvSpine>) {
        if self.pump() {
            adapter.mark_work();
        }
    }

    fn teardown(mut self, _adapter: &mut SpineAdapter<RecvSpine>) {
        let deadline = Instant::now() + StdDuration::from_secs(5);
        while !(self.writing.is_empty() && self.loading.is_empty()) && Instant::now() < deadline {
            self.pump();
            std::thread::sleep(StdDuration::from_millis(1));
        }
        let outstanding = self.writing.len() + self.loading.len();
        if outstanding > 0 {
            self.round_trips.problem(format!("{outstanding} round trips outstanding at teardown"));
        }
        self.io.drain();
    }
}

impl BlobHandler<RecvSpine, TestMeta> for RecordingHandler {
    fn on_blob(
        &mut self,
        meta: &TestMeta,
        blob: &Blob,
        producers: &mut <RecvSpine as flux::spine::FluxSpine>::Producers,
    ) {
        // Both come from the peer.
        if !(name_is_path_component(meta.instance.as_str()) &&
            name_is_path_component(blob.type_name()))
        {
            return;
        }
        let path = meta.path(&self.base, blob.type_name());
        let file = self.io.write(blob, &path).expect("queue write");
        self.writing.insert(file, (path, blob.as_bytes().to_vec()));
        {
            let mut seen = self.seen.lock().unwrap();
            seen.push(Seen {
                meta: *meta,
                type_name: blob.type_name().to_owned(),
                n_messages: blob.header.n_messages,
            });
            if seen.len() >= EXPECTED_BLOBS {
                self.done.store(true, Ordering::Relaxed);
            }
        }
        let decoded = Telemetry::decode_blob::<TestMeta>(blob, &mut self.scratch)
            .expect("gathered blobs hold Telemetry leaves")
            .expect("blob decodes");
        let replica: &SpineProducer<Telemetry> = producers.as_ref();
        for msg in &decoded.1 {
            replica.produce_without_first(msg);
        }
    }
}

const N_SLOTS: u64 = 3;
const PRICES_PER_SLOT: u64 = 5;
const FILLS_PER_SLOT: u64 = 3;
const IGNORED_PER_SLOT: u64 = 2;
const PARTIAL_PRICES: u64 = 2;
const EXPECTED_BLOBS: usize = 10;
const EXPECTED_REPLICA_MSGS: usize =
    (N_SLOTS * (PRICES_PER_SLOT + FILLS_PER_SLOT + 1) + PARTIAL_PRICES) as usize;

struct ReplicaReader {
    seen: Arc<Mutex<Vec<InternalMessage<Telemetry>>>>,
}

impl Tile<RecvSpine> for ReplicaReader {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<RecvSpine>) {
        adapter.consume_internal_message(|m: &mut InternalMessage<Telemetry>, _| {
            self.seen.lock().unwrap().push(*m);
        });
    }
}
const DEADLINE: StdDuration = StdDuration::from_secs(20);
const RECEIVER_DEADLINE: StdDuration = StdDuration::from_secs(30);
static PORT_LOCK: Mutex<()> = Mutex::new(());

struct ShmemGuard(PathBuf);
impl Drop for ShmemGuard {
    fn drop(&mut self) {
        cleanup_shmem(&self.0);
    }
}

fn free_loopback() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind free port");
    let addr = listener.local_addr().expect("listener addr");
    drop(listener);
    addr
}

fn background() -> TileConfig {
    TileConfig::background(None, Some(Duration::from_millis(1)))
}

struct StopTile {
    stop: Arc<AtomicBool>,
    replica: Arc<Mutex<Vec<InternalMessage<Telemetry>>>>,
    want_replica: usize,
    receiver_done: Arc<AtomicBool>,
    deadline: Instant,
}

impl Tile<RecvSpine> for StopTile {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<RecvSpine>) {
        if self.replica.lock().unwrap().len() >= self.want_replica ||
            self.stop.load(Ordering::Relaxed) ||
            Instant::now() > self.deadline
        {
            self.receiver_done.store(true, Ordering::Relaxed);
            adapter.request_stop_scope();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_receiver(
    base: PathBuf,
    disk: PathBuf,
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
    replica: Arc<Mutex<Vec<InternalMessage<Telemetry>>>>,
    stop: Arc<AtomicBool>,
    receiver_done: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
    round_trips: Arc<RoundTrips>,
    want_replica: usize,
    deadline: Instant,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let spine = RecvSpine::new_with_base_dir(&base, None);
        spine.start(None, None, |scoped| {
            attach_tile(BlobReceiver::new(addr), scoped, background());
            attach_tile(
                BlobConsumer::new(RecordingHandler {
                    io: BlobIo::new(),
                    base: disk,
                    seen,
                    done,
                    scratch: Scratch::new(),
                    writing: HashMap::new(),
                    loading: HashMap::new(),
                    round_trips,
                }),
                scoped,
                background(),
            );
            attach_tile(ReplicaReader { seen: replica.clone() }, scoped, background());
            attach_tile(
                StopTile { stop, replica, want_replica, receiver_done, deadline },
                scoped,
                background(),
            );
        });
        cleanup_shmem(&base);
    })
}

struct ProducerTile {
    next_slot: u64,
    ready: Arc<AtomicBool>,
    waited_since: Instant,
    partial_at: Option<Instant>,
    seen: Arc<Mutex<Vec<Seen>>>,
    done: Arc<AtomicBool>,
    receiver_done: Arc<AtomicBool>,
    deadline: Instant,
}

impl ProducerTile {
    fn slot_received(&self, slot: u64) -> bool {
        self.seen.lock().unwrap().iter().filter(|r| r.meta.slot == slot).count() >= 3
    }

    fn expired(&self) -> bool {
        self.done.load(Ordering::Relaxed) ||
            self.receiver_done.load(Ordering::Relaxed) ||
            Instant::now() > self.deadline
    }
}

impl Tile<GatherTestSpine> for ProducerTile {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<GatherTestSpine>) {
        if !self.ready.load(Ordering::Relaxed) {
            // consumers subscribe at their first read
            if self.waited_since.elapsed() < StdDuration::from_secs(5) {
                return;
            }
        }
        if self.partial_at.is_none() {
            if self.next_slot <= N_SLOTS {
                if self.next_slot > 1 && !self.slot_received(self.next_slot - 1) && !self.expired()
                {
                    return;
                }
                let slot = self.next_slot;
                for i in 0..PRICES_PER_SLOT {
                    adapter.produce(Price { id: slot * 100 + i, value: i });
                }
                for i in 0..FILLS_PER_SLOT {
                    let id = slot * 1000 + i;
                    let payload = id.to_le_bytes();
                    adapter
                        .produce_with_dcache(
                            Fill { id, qty: i },
                            Some((payload.len(), |buf: &mut [u8]| {
                                buf.copy_from_slice(&payload);
                            })),
                        )
                        .expect("fill dcache produce");
                }
                for i in 0..IGNORED_PER_SLOT {
                    adapter.produce(Ignored { x: slot * 10 + i });
                }
                adapter.produce(SlotEnd { slot });
                self.next_slot += 1;
            } else {
                if !self.slot_received(N_SLOTS) && !self.expired() {
                    return;
                }
                for i in 0..PARTIAL_PRICES {
                    adapter.produce(Price { id: 400 + i, value: i });
                }
                self.partial_at = Some(Instant::now());
            }
        } else if self.expired() ||
            Instant::now() > self.partial_at.unwrap() + StdDuration::from_millis(500)
        {
            adapter.request_stop_scope();
        }
    }
}

#[test]
fn gather_end_to_end_sender_to_receiver() {
    let _port = PORT_LOCK.lock().unwrap();
    let send_base = tempfile::tempdir().expect("send base");
    let recv_base = tempfile::tempdir().expect("recv base");
    let send_disk_tmp = tempfile::tempdir().expect("send disk");
    let recv_disk_tmp = tempfile::tempdir().expect("recv disk");
    let send_disk = send_disk_tmp.path().to_path_buf();
    let recv_disk = recv_disk_tmp.path().to_path_buf();
    let _send_shmem = ShmemGuard(send_base.path().to_path_buf());
    let _recv_shmem = ShmemGuard(recv_base.path().to_path_buf());
    let addr = free_loopback();

    let seen: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
    let replica: Arc<Mutex<Vec<InternalMessage<Telemetry>>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let receiver_done = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let round_trips = Arc::new(RoundTrips::default());
    let deadline = Instant::now() + DEADLINE;
    let ready = Arc::new(AtomicBool::new(false));

    let receiver = spawn_receiver(
        recv_base.path().to_path_buf(),
        recv_disk.clone(),
        addr,
        seen.clone(),
        replica.clone(),
        stop,
        receiver_done.clone(),
        done.clone(),
        round_trips.clone(),
        EXPECTED_REPLICA_MSGS,
        Instant::now() + RECEIVER_DEADLINE,
    );
    std::thread::sleep(StdDuration::from_millis(500));
    let t0 = Nanos::now();

    let mut spine = GatherTestSpine::new_with_base_dir(send_base.path(), None);
    std::thread::scope(|scope| {
        let mut scoped = ScopedSpine::new(&mut spine, scope, None, None);
        attach_tile(
            ProducerTile {
                next_slot: 1,
                ready: ready.clone(),
                waited_since: Instant::now(),
                partial_at: None,
                seen: seen.clone(),
                done,
                receiver_done,
                deadline,
            },
            &mut scoped,
            background(),
        );
        attach_tile(
            Gatherer {
                ready: ready.clone(),
                cache: BlobCache::new(),
                shipper: BlobShipper::builder(vec![addr]).connect(),
                writer: BlobIo::new(),
                base: send_disk.clone(),
                last_slot: 0,
            },
            &mut scoped,
            background(),
        );
    });
    receiver.join().expect("receiver thread");
    let t1 = Nanos::now();

    let seen: Vec<Seen> = seen.lock().unwrap().clone();
    assert_hook_records(&seen);
    assert_disk_identity(&send_disk, &recv_disk);
    assert_round_trips(&round_trips);
    assert_decoded_content(&send_disk, &recv_disk);
    assert_single_blob_replay(&recv_disk);
    let replica: Vec<InternalMessage<Telemetry>> = replica.lock().unwrap().clone();
    assert_replica_round_trip(&replica, t0, t1);
    assert_rewrite_replaces(&recv_disk);

    cleanup_shmem(send_base.path());
}

fn assert_hook_records(seen: &[Seen]) {
    assert_eq!(seen.len(), EXPECTED_BLOBS, "hook records: {seen:?}");
    for record in seen {
        assert_eq!(record.meta.instance.as_str(), "inst", "{record:?}");
    }
    for slot in 1..=N_SLOTS {
        let batch: Vec<&Seen> = seen.iter().filter(|r| r.meta.slot == slot).collect();
        assert_eq!(batch.len(), 3, "slot {slot}: {batch:?}");
        let mut names: Vec<&str> = batch.iter().map(|r| r.type_name.as_str()).collect();
        names.sort_unstable();
        assert_eq!(names, [Fill::NAME, Price::NAME, SlotEnd::NAME], "slot {slot}");
        assert!(batch.iter().all(|r| r.meta.n_blobs == 3), "slot {slot}: {batch:?}");
        assert!(!batch.iter().any(|r| r.type_name == Ignored::NAME), "slot {slot}");
    }
    let tail: Vec<&Seen> = seen.iter().filter(|r| r.meta.slot == N_SLOTS + 1).collect();
    assert_eq!(tail.len(), 1, "slot 4: {tail:?}");
    assert_eq!(tail[0].type_name, Price::NAME);
    assert_eq!(tail[0].meta.n_blobs, 1);
    assert_eq!(tail[0].n_messages, 2);
}

fn assert_round_trips(round_trips: &RoundTrips) {
    let problems = round_trips.problems.lock().unwrap().clone();
    assert!(problems.is_empty(), "round trips: {problems:?}");
    assert_eq!(round_trips.ok.load(Ordering::Relaxed), EXPECTED_BLOBS, "files loaded back");
}

/// A rewrite goes through unlink and link and leaves nothing else in the
/// directory.
fn assert_rewrite_replaces(recv_disk: &Path) {
    let path = test_meta(1, 3).path(recv_disk, Price::NAME);
    let replacement = fs::read(test_meta(2, 3).path(recv_disk, Price::NAME)).expect("read slot 2");
    assert_ne!(fs::read(&path).expect("read slot 1"), replacement);
    let dir = path.parent().expect("slot dir");
    let entries = fs::read_dir(dir).expect("read dir").count();

    let mut scratch = Scratch::new();
    let blob = scratch.load(&replacement).expect("blob");
    let mut io = BlobIo::new();
    let token = io.write(blob, &path).expect("queue rewrite");
    let mut events = Vec::new();
    let deadline = Instant::now() + StdDuration::from_secs(5);
    while events.is_empty() {
        assert!(Instant::now() < deadline, "rewrite never reported");
        io.poll_with(|event| {
            events.push(match event {
                BlobEvent::Written { file } => (file, true),
                BlobEvent::Read { file, .. } | BlobEvent::Failed { file, .. } => (file, false),
            });
        });
        std::thread::sleep(StdDuration::from_millis(1));
    }
    io.drain();
    assert_eq!(events, vec![(token, true)]);
    assert_eq!(fs::read(&path).expect("read rewritten"), replacement);
    assert_eq!(fs::read_dir(dir).expect("read dir").count(), entries);
}

fn assert_disk_identity(send_disk: &Path, recv_disk: &Path) {
    for slot in 1..=N_SLOTS {
        for name in [Price::NAME, SlotEnd::NAME] {
            let send_file = test_meta(slot, 3).path(send_disk, name);
            let recv_file = test_meta(slot, 3).path(recv_disk, name);
            assert_eq!(
                fs::read(&send_file).expect("read send file"),
                fs::read(&recv_file).expect("read recv file"),
                "{name} slot {slot} byte identity"
            );
        }
        assert!(
            !test_meta(slot, 3).path(send_disk, Fill::NAME).exists(),
            "Fill is disk-skipped on the sender, slot {slot}"
        );
        assert!(
            test_meta(slot, 3).path(recv_disk, Fill::NAME).exists(),
            "Fill slot {slot} on the receiver"
        );
    }
    assert_eq!(
        fs::read(test_meta(N_SLOTS + 1, 1).path(send_disk, Price::NAME)).expect("read send slot 4"),
        fs::read(test_meta(N_SLOTS + 1, 1).path(recv_disk, Price::NAME)).expect("read recv slot 4")
    );
}

fn assert_decoded_content(send_disk: &Path, recv_disk: &Path) {
    let mut reader = BlobReader::new();
    for slot in 1..=N_SLOTS {
        let file = test_meta(slot, 3).path(recv_disk, Price::NAME);
        let decoded = reader.read::<TestMeta, Telemetry>(&file).expect("decode price file");
        assert_eq!(decoded.len(), 1);
        let (meta, msgs) = &decoded[0];
        assert_eq!(meta.slot, slot);
        assert_eq!(meta.n_blobs, 3);
        assert_eq!(msgs.len(), PRICES_PER_SLOT as usize);
        for (i, msg) in msgs.iter().enumerate() {
            let i = i as u64;
            match msg.data() {
                Telemetry::Price(price) => {
                    assert_eq!(price.id, slot * 100 + i);
                    assert_eq!(price.value, i);
                }
                other => panic!("slot {slot} price file held {other:?}"),
            }
        }
        let leaves = reader.read::<TestMeta, Price>(&file).expect("decode price leaves");
        assert_eq!(leaves.len(), 1);
        assert_eq!(leaves[0].1.len(), PRICES_PER_SLOT as usize);
        for (i, msg) in leaves[0].1.iter().enumerate() {
            let i = i as u64;
            assert_eq!(msg.data().id, slot * 100 + i);
            assert_eq!(msg.data().value, i);
        }
        assert!(
            matches!(reader.read::<TestMeta, Ignored>(&file), Err(ReadError::ForeignType { .. })),
            "price file is foreign to Ignored"
        );

        let fill_file = test_meta(slot, 3).path(recv_disk, Fill::NAME);
        let decoded = reader.read::<TestMeta, Fill>(&fill_file).expect("decode fill file");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].1.len(), FILLS_PER_SLOT as usize);
        for (i, msg) in decoded[0].1.iter().enumerate() {
            let i = i as u64;
            assert_eq!(msg.data().id, slot * 1000 + i);
            assert_eq!(msg.data().qty, i);
        }
    }
    let tail = test_meta(N_SLOTS + 1, 1).path(recv_disk, Price::NAME);
    let decoded = reader.read::<TestMeta, Telemetry>(&tail).expect("decode slot-4 file");
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].0.slot, N_SLOTS + 1);
    assert_eq!(decoded[0].1.len(), PARTIAL_PRICES as usize);

    for disk in [send_disk, recv_disk] {
        assert!(
            !disk.join("inst").join(Ignored::NAME).exists(),
            "no ignored dir under {}",
            disk.display()
        );
    }
}

fn assert_single_blob_replay(recv_disk: &Path) {
    let file = test_meta(1, 3).path(recv_disk, Price::NAME);
    let bytes = fs::read(&file).expect("read price file");
    let mut reader = BlobReader::new();
    let mut count = 0;
    reader
        .for_each_blob(&file, |blob| {
            count += 1;
            assert_eq!(blob.as_bytes(), bytes.as_slice());
            Ok(())
        })
        .expect("walk blobs");
    assert_eq!(count, 1);
}

fn assert_replica_round_trip(replica: &[InternalMessage<Telemetry>], t0: Nanos, t1: Nanos) {
    assert_eq!(replica.len(), EXPECTED_REPLICA_MSGS, "replica messages: {replica:?}");
    let mut prices = Vec::new();
    let mut fills = Vec::new();
    let mut slots = Vec::new();
    for msg in replica {
        assert!(
            msg.publish_t() >= t0 && msg.publish_t() <= t1,
            "publish_t outside window: {msg:?}"
        );
        assert!(
            msg.ingestion_time().real() >= t0 && msg.ingestion_time().real() <= t1,
            "ingestion real outside window: {msg:?}"
        );
        match msg.data() {
            Telemetry::Price(price) => prices.push((msg.publish_t(), price.id)),
            Telemetry::Fill(fill) => fills.push((msg.publish_t(), fill.id)),
            Telemetry::SlotEnd(slot_end) => slots.push((msg.publish_t(), slot_end.slot)),
        }
    }
    let mut expected_prices = Vec::new();
    for slot in 1..=N_SLOTS {
        for i in 0..PRICES_PER_SLOT {
            expected_prices.push(slot * 100 + i);
        }
    }
    for i in 0..PARTIAL_PRICES {
        expected_prices.push(400 + i);
    }
    let price_ids: Vec<u64> = prices.iter().map(|(_, id)| *id).collect();
    assert_eq!(price_ids, expected_prices, "price ids in production order");
    let mut expected_fills = Vec::new();
    for slot in 1..=N_SLOTS {
        for i in 0..FILLS_PER_SLOT {
            expected_fills.push(slot * 1000 + i);
        }
    }
    let fill_ids: Vec<u64> = fills.iter().map(|(_, id)| *id).collect();
    assert_eq!(fill_ids, expected_fills, "fill ids in production order");
    let slot_ids: Vec<u64> = slots.iter().map(|(_, slot)| *slot).collect();
    assert_eq!(slot_ids, vec![1, 2, 3], "slot ends in order");
    for series in [&prices, &fills, &slots] {
        for w in series.windows(2) {
            assert!(w[1].0.0 + 1_000 >= w[0].0.0, "publish_t went backwards: {:?}", (w[0], w[1]));
        }
    }
}

#[test]
fn non_blob_peer_is_disconnected() {
    let _port = PORT_LOCK.lock().unwrap();
    let recv_base = tempfile::tempdir().expect("recv base");
    let recv_disk_tmp = tempfile::tempdir().expect("recv disk");
    let recv_disk = recv_disk_tmp.path().to_path_buf();
    let _recv_shmem = ShmemGuard(recv_base.path().to_path_buf());
    let addr = free_loopback();

    let seen: Arc<Mutex<Vec<Seen>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let receiver_done = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let deadline = Instant::now() + DEADLINE;

    let replica: Arc<Mutex<Vec<InternalMessage<Telemetry>>>> = Arc::new(Mutex::new(Vec::new()));
    let receiver = spawn_receiver(
        recv_base.path().to_path_buf(),
        recv_disk,
        addr,
        seen.clone(),
        replica,
        stop.clone(),
        receiver_done,
        done,
        Arc::new(RoundTrips::default()),
        usize::MAX,
        deadline,
    );
    std::thread::sleep(StdDuration::from_millis(500));

    let mut stream = TcpStream::connect(addr).expect("connect receiver");
    let payload = [0xABu8; 200];
    let mut frame = Vec::with_capacity(12 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&12345u64.to_le_bytes());
    frame.extend_from_slice(&payload);
    stream.write_all(&frame).expect("write non-blob frame");

    stream.set_read_timeout(Some(StdDuration::from_secs(5))).expect("read timeout");
    let mut byte = [0u8; 1];
    let dropped = loop {
        match stream.read(&mut byte) {
            Ok(0) => break true,
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => {
                break matches!(
                    error.kind(),
                    ErrorKind::ConnectionReset |
                        ErrorKind::ConnectionAborted |
                        ErrorKind::BrokenPipe |
                        ErrorKind::UnexpectedEof
                );
            }
        }
    };
    stop.store(true, Ordering::Relaxed);
    assert!(dropped, "receiver kept the non-blob peer connected");
    assert!(seen.lock().unwrap().is_empty(), "hook saw blobs from a non-blob peer");

    receiver.join().expect("receiver thread");
    cleanup_shmem(recv_base.path());
}

#[cfg(feature = "park")]
struct OneShotHandler {
    got: Arc<AtomicBool>,
}

#[cfg(feature = "park")]
impl Tile<RecvSpine> for OneShotHandler {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<RecvSpine>) {
        if self.got.load(Ordering::Acquire) {
            adapter.request_stop_scope();
        }
    }
}

#[cfg(feature = "park")]
impl BlobHandler<RecvSpine, TestMeta> for OneShotHandler {
    fn on_blob(
        &mut self,
        _meta: &TestMeta,
        _blob: &Blob,
        _producers: &mut <RecvSpine as flux::spine::FluxSpine>::Producers,
    ) {
        self.got.store(true, Ordering::Release);
    }
}

#[cfg(feature = "park")]
struct ReceiverGuard {
    stop_flag: Option<Arc<AtomicUsize>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

#[cfg(feature = "park")]
impl Drop for ReceiverGuard {
    fn drop(&mut self) {
        if let Some(flag) = self.stop_flag.take() {
            flag.store(1, Ordering::Release);
            flux::park::SIGNAL.signal();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(feature = "park")]
#[test]
fn parked_blob_receiver_wakes_on_incoming_tcp() {
    let _port = PORT_LOCK.lock().unwrap();
    let recv_base = tempfile::tempdir().expect("recv base");
    let _recv_shmem = ShmemGuard(recv_base.path().to_path_buf());
    let addr = free_loopback();

    let got = Arc::new(AtomicBool::new(false));
    let got_tile = Arc::clone(&got);
    let base = recv_base.path().to_path_buf();
    let (flag_tx, flag_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let receiver = std::thread::spawn(move || {
        let spine = RecvSpine::new_with_base_dir(&base, None);
        spine.start(None, None, |scoped| {
            let _ = flag_tx.send(Arc::clone(&scoped.stop_flag));
            attach_tile(
                BlobReceiver::new(addr),
                scoped,
                TileConfig::background(None, None).with_park(),
            );
            attach_tile(
                BlobConsumer::new(OneShotHandler { got: got_tile }),
                scoped,
                TileConfig::background(None, None).with_park(),
            );
        });
        cleanup_shmem(&base);
        let _ = done_tx.send(());
    });
    let stop_flag =
        flag_rx.recv_timeout(StdDuration::from_secs(5)).expect("receiver spine never started");
    // Dropped before `_recv_shmem` and `_port` so the receiver always stops and
    // joins cleanly on any assertion failure.
    let mut receiver_guard = ReceiverGuard { stop_flag: Some(stop_flag), handle: Some(receiver) };

    let deadline = Instant::now() + StdDuration::from_secs(5);
    let mut stream = loop {
        match TcpStream::connect(addr) {
            Ok(stream) => break stream,
            Err(_) if Instant::now() < deadline => std::thread::yield_now(),
            Err(err) => panic!("couldn't connect to parked BlobReceiver: {err}"),
        }
    };

    // Wait until BlobReceiver enters sleep so the test exercises waking from an
    // idle wait on incoming TCP traffic.
    #[cfg(target_os = "linux")]
    {
        let park_deadline = Instant::now() + StdDuration::from_secs(2);
        let mut parked = false;
        while Instant::now() < park_deadline {
            parked = fs::read_dir("/proc/self/task").into_iter().flatten().flatten().any(|entry| {
                fs::read_to_string(entry.path().join("comm"))
                    .ok()
                    .is_some_and(|c| c.trim() == "BlobReceiver") &&
                    fs::read_to_string(entry.path().join("stat"))
                        .ok()
                        .and_then(|s| {
                            s.rsplit_once(')').map(|(_, rest)| rest.trim_start().starts_with('S'))
                        })
                        .unwrap_or(false)
            });
            if parked {
                break;
            }
            std::thread::yield_now();
        }
        assert!(parked, "BlobReceiver never parked before TCP frame was sent");
    }

    let mut cache = BlobCache::new();
    cache.push(&InternalMessage::new(flux_timing::TrackingTimestamp::default(), Price {
        id: 7,
        value: 9,
    }));
    let meta = test_meta(1, 1);
    let mut payload = Vec::new();
    cache.flush(&meta, 1, |blob| payload = blob.as_bytes().to_vec());
    assert!(!payload.is_empty());

    let mut frame = Vec::with_capacity(12 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&0u64.to_le_bytes());
    frame.extend_from_slice(&payload);
    stream.write_all(&frame).expect("send blob frame");
    stream.flush().expect("flush blob frame");

    done_rx
        .recv_timeout(StdDuration::from_secs(5))
        .expect("parked BlobReceiver did not wake on incoming TCP frame");
    receiver_guard.handle.take().unwrap().join().expect("receiver thread");
    receiver_guard.stop_flag = None;
    assert!(got.load(Ordering::Acquire));
}
