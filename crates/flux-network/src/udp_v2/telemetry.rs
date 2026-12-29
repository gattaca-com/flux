use std::{
    fs::{File, TryLockError},
    io::{self, Read},
    net::{IpAddr, Ipv6Addr, SocketAddr},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use flux::{type_hash::TypeHash, type_hash_derive::TypeHash};
use flux_communication::{
    QueueError, ReadError, cleanup_flink,
    queue::{ConsumerBare, Producer, Queue, QueueType},
};
use flux_timing::{Instant, Nanos};
use flux_utils::directories::{local_share_dir, shmem_dir_queues_with_base};
use mio::Token;
use rustc_hash::FxHashMap;
use tracing::warn;

use crate::NetworkTelemetry;

const QUEUE_SIZE: usize = 1 << 15;
/// Concurrent writers per group that get SPMC queues of their own.
const MAX_LANES: usize = 8;
const LANE_DRAIN_BUDGET: usize = 64;
const MAX_DRAIN_ROUNDS: usize = QUEUE_SIZE / LANE_DRAIN_BUDGET;
const RESCAN_INTERVAL: Duration = Duration::from_secs(1);
/// Fits any shm object name `shared_memory` generates.
const OS_ID_BUF: usize = 128;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, TypeHash)]
pub struct PeerId {
    pub token: u64,
    /// IPv4 addresses are stored mapped.
    pub ip: [u8; 16],
    pub port: u16,
}

impl PeerId {
    pub(crate) fn new(token: Token, addr: SocketAddr) -> Self {
        let ip = match addr.ip() {
            IpAddr::V4(ip) => ip.to_ipv6_mapped(),
            IpAddr::V6(ip) => ip,
        };
        Self { token: token.0 as u64, ip: ip.octets(), port: addr.port() }
    }

    pub fn token(&self) -> Token {
        Token(self.token as usize)
    }

    pub fn addr(&self) -> SocketAddr {
        SocketAddr::new(Ipv6Addr::from(self.ip).to_canonical(), self.port)
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, TypeHash)]
pub struct UdpSend {
    pub peer: PeerId,
    pub sent_at: Instant,
    pub bytes: u32,
    pub datagrams: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, TypeHash)]
pub struct UdpRetransmit {
    pub peer: PeerId,
    pub sent_at: Instant,
    pub bytes: u32,
    pub retries: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, TypeHash)]
pub struct UdpLatency {
    pub peer: PeerId,
    pub sent_at: Nanos,
    pub received_at: Nanos,
}

/// A round trip on the sender's clock: from sending a packet, or a
/// publisher's ping, to processing the ack that covers it.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, TypeHash)]
pub struct UdpRtt {
    pub peer: PeerId,
    pub sent_at: Instant,
    pub received_at: Instant,
    /// A ping's round trip, rather than a data packet's, which also counts
    /// the queueing and processing before the receiver acks.
    pub ping: bool,
}

/// An event type with its own queue per writer.
trait Record: Copy + Default + TypeHash {
    const STREAM: &'static str;

    fn event(self) -> TelemetryEvent;
    fn cache(cache: &mut QueueCache) -> &mut CachedQueues<Self>;
}

impl Record for UdpSend {
    const STREAM: &'static str = "udp_sends";

    fn event(self) -> TelemetryEvent {
        TelemetryEvent::Send(self)
    }

    fn cache(cache: &mut QueueCache) -> &mut CachedQueues<Self> {
        &mut cache.sends
    }
}

impl Record for UdpRetransmit {
    const STREAM: &'static str = "udp_retransmits";

    fn event(self) -> TelemetryEvent {
        TelemetryEvent::Retransmit(self)
    }

    fn cache(cache: &mut QueueCache) -> &mut CachedQueues<Self> {
        &mut cache.retransmits
    }
}

impl Record for UdpLatency {
    const STREAM: &'static str = "udp_latency";

    fn event(self) -> TelemetryEvent {
        TelemetryEvent::Latency(self)
    }

    fn cache(cache: &mut QueueCache) -> &mut CachedQueues<Self> {
        &mut cache.latency
    }
}

impl Record for UdpRtt {
    const STREAM: &'static str = "udp_rtt";

    fn event(self) -> TelemetryEvent {
        TelemetryEvent::Rtt(self)
    }

    fn cache(cache: &mut QueueCache) -> &mut CachedQueues<Self> {
        &mut cache.rtt
    }
}

/// `.` here against `_` in [`shared_file`] keeps the two disjoint for any group
/// name.
fn lane_file<T: Record>(dir: &Path, lane: usize, group_name: &str) -> PathBuf {
    dir.join(format!("{}.lane{lane}.{group_name}", T::STREAM))
}

/// The queue shared by writers without a lane, and by older versions.
fn shared_file<T: Record>(dir: &Path, group_name: &str) -> PathBuf {
    dir.join(format!("{}_{group_name}", T::STREAM))
}

/// By flink path: the shm object it named when opened, and the queue in it.
type CachedQueues<T> = FxHashMap<PathBuf, (String, Queue<T>)>;

/// Queue mappings live as long as the process, so reopening a queue must reuse
/// its mapping. Never held across opening a queue, which can block.
#[derive(Default)]
struct QueueCache {
    sends: CachedQueues<UdpSend>,
    retransmits: CachedQueues<UdpRetransmit>,
    latency: CachedQueues<UdpLatency>,
    rtt: CachedQueues<UdpRtt>,
}

fn queue_cache() -> MutexGuard<'static, QueueCache> {
    static QUEUE_CACHE: OnceLock<Mutex<QueueCache>> = OnceLock::new();
    QUEUE_CACHE.get_or_init(Mutex::default).lock().unwrap_or_else(PoisonError::into_inner)
}

fn cached_queue<T: Record>(file: &Path, os_id: &str) -> Option<Queue<T>> {
    let queue = match T::cache(&mut queue_cache()).get(file) {
        Some((cached_os_id, queue)) if cached_os_id == os_id => *queue,
        _ => return None,
    };
    shm_backing_exists(os_id).then_some(queue)
}

fn cache_queue<T: Record>(file: &Path, os_id: &str, queue: Queue<T>) {
    T::cache(&mut queue_cache()).insert(file.to_owned(), (os_id.to_owned(), queue));
}

fn shm_backing_exists(os_id: &str) -> bool {
    !cfg!(target_os = "linux") || Path::new("/dev/shm").join(os_id.trim_start_matches('/')).exists()
}

/// The shm object a flink names. `None` also for a flink still being created,
/// which is empty.
fn read_os_id_buf<'a>(file: &Path, buf: &'a mut [u8; OS_ID_BUF]) -> Option<&'a str> {
    let len = File::open(file).ok()?.read(buf).ok()?;
    let os_id = std::str::from_utf8(&buf[..len]).ok()?.trim();
    (!os_id.is_empty()).then_some(os_id)
}

fn open_or_create_lane_cached<T: Record>(file: &Path) -> Queue<T> {
    let mut buf = [0; OS_ID_BUF];
    if let Some(os_id) = read_os_id_buf(file, &mut buf) &&
        let Some(queue) = cached_queue(file, os_id) &&
        last_write_finished(queue)
    {
        return queue;
    }
    let mut queue = Queue::create_or_open_shared(file, QUEUE_SIZE, QueueType::SPMC);
    if !last_write_finished(queue) {
        // Opening only replaces segments with an odd slot version, not ones whose
        // writer died after claiming a position but before touching the slot.
        if let Err(err) = cleanup_flink(file) {
            warn!(%err, "couldn't replace udp telemetry lane");
        }
        queue = Queue::create_or_open_shared(file, QUEUE_SIZE, QueueType::SPMC);
    }
    if last_write_finished(queue) &&
        let Some(os_id) = read_os_id_buf(file, &mut buf)
    {
        cache_queue(file, os_id, queue);
    }
    queue
}

/// Whether a lane's previous writer finished its last write. If not, readers
/// would stall on that slot every lap. Only valid while holding the lane.
fn last_write_finished<T: Copy>(queue: Queue<T>) -> bool {
    let Some(last) = queue.count().checked_sub(1) else { return true };
    let len = queue.n_slots();
    ConsumerBare::new(queue, "").slot_version(last & (len - 1)) == 2 * (last / len + 1) as u64
}

fn try_open_cached<T: Record>(file: &Path, os_id: &str) -> Result<Queue<T>, QueueError> {
    if let Some(queue) = cached_queue(file, os_id) {
        return Ok(queue);
    }
    if !shm_backing_exists(os_id) {
        return Err(QueueError::NonExistingFile);
    }
    let queue = Queue::try_open_shared(file)?;
    // Replaced since `os_id` was read: which segment got opened is unknown, so
    // leave it to the next scan.
    if read_os_id_buf(file, &mut [0; OS_ID_BUF]) != Some(os_id) {
        return Err(QueueError::NonExistingFile);
    }
    cache_queue(file, os_id, queue);
    Ok(queue)
}

/// Locks a lane's directory, which dropping the file, or dying, unlocks.
///
/// A directory of its own because flink opens lock the queue directory and
/// replace flinks, and `cleanup_shmem` takes every regular file for a flink.
fn try_claim_lane_dir(lock_dir: &Path) -> io::Result<Option<File>> {
    for _ in 0..2 {
        std::fs::create_dir_all(lock_dir)?;
        let owner = match File::open(lock_dir) {
            Ok(owner) => owner,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        match owner.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(err)) => return Err(err),
        }
        // A cleanup may have removed the directory before it was locked.
        let held = owner.metadata()?;
        if std::fs::metadata(lock_dir)
            .is_ok_and(|linked| (linked.dev(), linked.ino()) == (held.dev(), held.ino()))
        {
            return Ok(Some(owner));
        }
    }
    Ok(None)
}

fn claim_lane(dir: &Path, group_name: &str) -> Option<(usize, File)> {
    (0..MAX_LANES).find_map(|lane| {
        match try_claim_lane_dir(&dir.join(format!("udp_lane.{lane}.{group_name}"))) {
            Ok(owner) => owner.map(|owner| (lane, owner)),
            Err(err) => {
                warn!(?err, group = group_name, lane, "couldn't lock udp telemetry lane");
                None
            }
        }
    })
}

struct TelemetryProducers {
    sends: Producer<UdpSend>,
    retransmits: Producer<UdpRetransmit>,
    // TODO: a `Timer` here, once timers stop costing two shmem files per name
    // (see the TODO on `flux_communication::Timer`).
    latency: Producer<UdpLatency>,
    rtt: Producer<UdpRtt>,
    /// Holds the lane; `None` on the shared queues.
    _owner: Option<File>,
}

impl TelemetryProducers {
    fn open(dir: &Path, group_name: &str) -> Self {
        let Some((lane, owner)) = claim_lane(dir, group_name) else {
            warn!(
                group = group_name,
                max_lanes = MAX_LANES,
                "no UDP telemetry SPMC lane available; falling back to shared MPMC queues"
            );
            return Self {
                sends: shared_producer(dir, group_name),
                retransmits: shared_producer(dir, group_name),
                latency: shared_producer(dir, group_name),
                rtt: shared_producer(dir, group_name),
                _owner: None,
            };
        };
        Self {
            sends: lane_producer(dir, lane, group_name),
            retransmits: lane_producer(dir, lane, group_name),
            latency: lane_producer(dir, lane, group_name),
            rtt: lane_producer(dir, lane, group_name),
            _owner: Some(owner),
        }
    }
}

fn lane_producer<T: Record>(dir: &Path, lane: usize, group_name: &str) -> Producer<T> {
    open_or_create_lane_cached(&lane_file::<T>(dir, lane, group_name)).into()
}

fn shared_producer<T: Record>(dir: &Path, group_name: &str) -> Producer<T> {
    Queue::create_or_open_shared(shared_file::<T>(dir, group_name), QUEUE_SIZE, QueueType::MPMC)
        .into()
}

pub(crate) struct Telemetry {
    producers: Option<TelemetryProducers>,
}

impl Telemetry {
    pub(crate) fn new(telemetry: NetworkTelemetry, group_name: &str) -> Self {
        let NetworkTelemetry::Enabled { app_name } = telemetry else {
            return Self { producers: None };
        };
        Self::enabled_in_dir(&shmem_dir_queues_with_base(local_share_dir(), app_name), group_name)
    }

    fn enabled_in_dir(dir: &Path, group_name: &str) -> Self {
        Self { producers: Some(TelemetryProducers::open(dir, group_name)) }
    }

    #[inline]
    pub(crate) fn send(&mut self, event: &UdpSend) {
        if let Some(producers) = &mut self.producers {
            producers.sends.produce(event);
        }
    }

    #[inline]
    pub(crate) fn retransmit(&mut self, event: &UdpRetransmit) {
        if let Some(producers) = &mut self.producers {
            producers.retransmits.produce(event);
        }
    }

    #[inline]
    pub(crate) fn latency(&mut self, peer: PeerId, sent_at: Nanos) {
        if let Some(producers) = &mut self.producers {
            producers.latency.produce(&UdpLatency { peer, sent_at, received_at: Nanos::now() });
        }
    }

    #[inline]
    pub(crate) fn rtt(&mut self, event: &UdpRtt) {
        if let Some(producers) = &mut self.producers {
            producers.rtt.produce(event);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TelemetryEvent {
    Send(UdpSend),
    Retransmit(UdpRetransmit),
    Latency(UdpLatency),
    Rtt(UdpRtt),
    /// The reader fell behind and missed events.
    Lapped,
}

enum LaneSlot<T: Copy> {
    Empty,
    Attached {
        os_id: String,
        consumer: ConsumerBare<T>,
    },
    /// Not retried until the flink names another segment: validating a poisoned
    /// one takes 100ms.
    Failed {
        os_id: String,
    },
}

/// Distinct per reader so two readers in the same process don't share a
/// collaborative cursor on late-discovered queues. The counter goes first so
/// 64-byte group-label truncation can't strip it.
fn reader_label() -> &'static str {
    static NEXT_READER: AtomicUsize = AtomicUsize::new(0);
    let id = NEXT_READER.fetch_add(1, Ordering::Relaxed);
    Box::leak(format!("{id}.udp_tel").into_boxed_str())
}

/// One event type's queues: a slot per lane, then the shared queue.
struct StreamConsumers<T: Copy> {
    paths: [PathBuf; MAX_LANES + 1],
    lanes: [LaneSlot<T>; MAX_LANES + 1],
    /// Indices of the attached `lanes`.
    active: Vec<usize>,
    label: &'static str,
}

impl<T: Record> StreamConsumers<T> {
    fn new(dir: &Path, group_name: &str, label: &'static str) -> Self {
        Self {
            paths: std::array::from_fn(|idx| {
                if idx < MAX_LANES {
                    lane_file::<T>(dir, idx, group_name)
                } else {
                    shared_file::<T>(dir, group_name)
                }
            }),
            lanes: std::array::from_fn(|_| LaneSlot::Empty),
            active: Vec::with_capacity(MAX_LANES + 1),
            label,
        }
    }

    fn discover(&mut self, from_start: bool) {
        let mut buf = [0; OS_ID_BUF];
        for (path, slot) in self.paths.iter().zip(&mut self.lanes) {
            let Some(os_id) = read_os_id_buf(path, &mut buf) else {
                // Keep any attached consumer alive across flink cleanup or transient
                // read errors; a replacement is picked up by its new `os_id`.
                continue;
            };
            if let LaneSlot::Attached { os_id: seen, .. } | LaneSlot::Failed { os_id: seen } = slot &&
                seen == os_id
            {
                continue;
            }
            match try_open_cached(path, os_id) {
                Ok(queue) => {
                    let mut consumer = ConsumerBare::new(queue, self.label);
                    if from_start {
                        // Collaborative cursor starts at 0 so queues created after
                        // `TelemetryReader::open` don't lose their first events.
                        consumer.try_init_collaborative();
                    } else {
                        consumer.subscribe_broadcast();
                    }
                    *slot = LaneSlot::Attached { os_id: os_id.to_owned(), consumer };
                }
                Err(QueueError::NonExistingFile) => {}
                Err(err @ (QueueError::UnInitialized | QueueError::ShmemError(_))) => {
                    warn!(?err, file = %path.display(), "couldn't open udp telemetry queue");
                }
                Err(err) => {
                    warn!(?err, file = %path.display(), "invalid udp telemetry queue");
                    *slot = LaneSlot::Failed { os_id: os_id.to_owned() };
                }
            }
        }
        self.active.clear();
        self.active.extend(
            (0..self.lanes.len())
                .filter(|&idx| matches!(self.lanes[idx], LaneSlot::Attached { .. })),
        );
    }

    /// Reads up to `LANE_DRAIN_BUDGET` events from each queue. Returns whether
    /// there were any.
    fn drain_round(&mut self, on_event: &mut impl FnMut(TelemetryEvent)) -> bool {
        let mut progressed = false;
        let mut event = T::default();
        for &idx in &self.active {
            let LaneSlot::Attached { consumer, .. } = &mut self.lanes[idx] else { continue };
            for _ in 0..LANE_DRAIN_BUDGET {
                match consumer.try_consume(&mut event) {
                    Ok(()) => {
                        progressed = true;
                        on_event(event.event());
                    }
                    Err(ReadError::Empty) => break,
                    Err(ReadError::SpedPast) => {
                        progressed = true;
                        on_event(TelemetryEvent::Lapped);
                        consumer.reset();
                        break;
                    }
                }
            }
        }
        progressed
    }
}

pub struct TelemetryReader {
    sends: StreamConsumers<UdpSend>,
    retransmits: StreamConsumers<UdpRetransmit>,
    latency: StreamConsumers<UdpLatency>,
    rtt: StreamConsumers<UdpRtt>,
    last_scan: std::time::Instant,
}

impl TelemetryReader {
    /// Reads the events of every writer of `group_name` from now on. Writers
    /// that start later are picked up by [`Self::drain`].
    pub fn open(app_name: &str, group_name: &str) -> Self {
        Self::open_in_dir(&shmem_dir_queues_with_base(local_share_dir(), app_name), group_name)
    }

    fn open_in_dir(dir: &Path, group_name: &str) -> Self {
        let label = reader_label();
        let mut reader = Self {
            sends: StreamConsumers::new(dir, group_name, label),
            retransmits: StreamConsumers::new(dir, group_name, label),
            latency: StreamConsumers::new(dir, group_name, label),
            rtt: StreamConsumers::new(dir, group_name, label),
            last_scan: std::time::Instant::now(),
        };
        reader.discover_lanes(false);
        if reader.sends.active.is_empty() &&
            reader.retransmits.active.is_empty() &&
            reader.latency.active.is_empty() &&
            reader.rtt.active.is_empty()
        {
            warn!(group = group_name, dir = %dir.display(), "no udp telemetry");
        }
        reader
    }

    fn discover_lanes(&mut self, from_start: bool) {
        self.sends.discover(from_start);
        self.retransmits.discover(from_start);
        self.latency.discover(from_start);
        self.rtt.discover(from_start);
    }

    /// Passes on the events written since the last call. Bounded, so writers
    /// that keep up with the reader can leave some for the next call.
    pub fn drain(&mut self, mut on_event: impl FnMut(TelemetryEvent)) {
        for _ in 0..MAX_DRAIN_ROUNDS {
            // `|`: every stream gets its turn each round.
            let progressed = self.sends.drain_round(&mut on_event) |
                self.retransmits.drain_round(&mut on_event) |
                self.latency.drain_round(&mut on_event) |
                self.rtt.drain_round(&mut on_event);
            if !progressed {
                break;
            }
        }
        // After draining: a rescan drops the consumers of replaced queues.
        if self.last_scan.elapsed() >= RESCAN_INTERVAL {
            self.last_scan = std::time::Instant::now();
            self.discover_lanes(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::process::{Child, Command, Stdio};

    use flux_communication::{cleanup_shmem, queue::QueueHeader};

    use super::*;

    const GROUP: &str = "group";
    const CHILD_DIR: &str = "FLUX_UDP_TELEMETRY_TEST_DIR";

    /// Unlinks the shm objects even when a test fails.
    struct TestDir(tempfile::TempDir);

    impl TestDir {
        fn new() -> Self {
            Self(tempfile::tempdir().unwrap())
        }
    }

    impl std::ops::Deref for TestDir {
        type Target = Path;

        fn deref(&self) -> &Path {
            self.0.path()
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            cleanup_shmem(self.0.path());
        }
    }

    struct KillOnDrop(Child);

    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    /// Reruns one test of this module in a process of its own.
    fn rerun(test: &str, dir: &Path) -> KillOnDrop {
        let module = module_path!().split_once("::").unwrap().1;
        KillOnDrop(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &format!("{module}::{test}")])
                .env(CHILD_DIR, dir)
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    fn send(writer: &mut Telemetry, bytes: u32) {
        writer.send(&UdpSend { bytes, ..UdpSend::default() });
    }

    fn drain(reader: &mut TelemetryReader) -> Vec<TelemetryEvent> {
        let mut events = Vec::new();
        reader.drain(|event| events.push(event));
        events
    }

    fn drain_sends(reader: &mut TelemetryReader) -> Vec<u32> {
        let mut bytes: Vec<_> = drain(reader)
            .into_iter()
            .map(|event| match event {
                TelemetryEvent::Send(send) => send.bytes,
                event => panic!("unexpected {event:?}"),
            })
            .collect();
        bytes.sort_unstable();
        bytes
    }

    #[test]
    fn writers_beyond_the_lanes_share_the_mpmc_queues() {
        let dir = TestDir::new();
        let mut writers = std::thread::scope(|s| {
            [(); MAX_LANES + 2]
                .map(|()| s.spawn(|| Telemetry::enabled_in_dir(&dir, GROUP)))
                .map(|writer| writer.join().unwrap())
        });

        let mut files: Vec<_> = std::fs::read_dir(&*dir)
            .unwrap()
            .map(Result::unwrap)
            .filter(|entry| entry.file_type().unwrap().is_file())
            .map(|entry| entry.file_name().into_string().unwrap())
            .collect();
        let mut expected = Vec::new();
        for stream in ["udp_sends", "udp_retransmits", "udp_latency", "udp_rtt"] {
            expected.extend((0..MAX_LANES).map(|lane| format!("{stream}.lane{lane}.{GROUP}")));
            expected.push(format!("{stream}_{GROUP}"));
        }
        files.sort_unstable();
        expected.sort_unstable();
        assert_eq!(files, expected);

        let mut reader = TelemetryReader::open_in_dir(&dir, GROUP);
        for (id, writer) in writers.iter_mut().enumerate() {
            let peer = PeerId { token: id as u64, ..PeerId::default() };
            writer.send(&UdpSend { peer, ..UdpSend::default() });
            writer.retransmit(&UdpRetransmit { peer, ..UdpRetransmit::default() });
            writer.latency(peer, Nanos::default());
            writer.rtt(&UdpRtt { peer, ..UdpRtt::default() });
        }
        let mut tokens = [const { Vec::new() }; 4];
        reader.drain(|event| match event {
            TelemetryEvent::Send(e) => tokens[0].push(e.peer.token),
            TelemetryEvent::Retransmit(e) => tokens[1].push(e.peer.token),
            TelemetryEvent::Latency(e) => tokens[2].push(e.peer.token),
            TelemetryEvent::Rtt(e) => tokens[3].push(e.peer.token),
            TelemetryEvent::Lapped => panic!("lapped"),
        });
        for mut tokens in tokens {
            tokens.sort_unstable();
            assert_eq!(tokens, (0..writers.len() as u64).collect::<Vec<_>>());
        }
    }

    #[test]
    fn groups_named_like_lanes_stay_apart() {
        let dir = TestDir::new();
        let groups = ["foo", "foo.lane0", "lane0.foo"];
        let mut writers = groups.map(|group| Telemetry::enabled_in_dir(&dir, group));
        let mut readers = groups.map(|group| TelemetryReader::open_in_dir(&dir, group));
        for (writer, bytes) in writers.iter_mut().zip(1..) {
            send(writer, bytes);
        }
        for (reader, bytes) in readers.iter_mut().zip(1..) {
            assert_eq!(drain_sends(reader), [bytes]);
        }
    }

    #[test]
    fn recreated_writers_reuse_mappings_until_cleanup() {
        // Other tests map queues too, so count mappings in a process of its own.
        let Some(dir) = std::env::var_os(CHILD_DIR) else {
            let dir = TestDir::new();
            let mut child = rerun("recreated_writers_reuse_mappings_until_cleanup", &dir);
            assert!(child.0.wait().unwrap().success());
            return;
        };
        let dir = Path::new(&dir);
        let mappings = || {
            let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
            maps.lines().filter(|line| line.contains("/dev/shm/")).count()
        };

        drop(Telemetry::enabled_in_dir(dir, GROUP));
        let mut reader = TelemetryReader::open_in_dir(dir, GROUP);
        if cfg!(target_os = "linux") {
            assert_eq!(mappings(), 4);
        }
        for bytes in 0..16 {
            let mut writer = Telemetry::enabled_in_dir(dir, GROUP);
            send(&mut writer, bytes);
            assert_eq!(drain_sends(&mut reader), [bytes]);
        }
        if cfg!(target_os = "linux") {
            assert_eq!(mappings(), 4);
        }

        cleanup_shmem(dir);
        assert!(!dir.exists());

        let mut writer = Telemetry::enabled_in_dir(dir, GROUP);
        let mut reader = TelemetryReader::open_in_dir(dir, GROUP);
        send(&mut writer, 100);
        assert_eq!(drain_sends(&mut reader), [100]);
    }

    #[test]
    fn killed_writers_lane_is_taken_over() {
        if let Some(dir) = std::env::var_os(CHILD_DIR) {
            let dir = Path::new(&dir);
            let mut writer = Telemetry::enabled_in_dir(dir, GROUP);
            send(&mut writer, 11);
            std::fs::create_dir(dir.join("ready")).unwrap();
            loop {
                std::thread::park();
            }
        }

        let dir = TestDir::new();
        let _: Queue<UdpSend> = open_or_create_lane_cached(&lane_file::<UdpSend>(&dir, 0, GROUP));
        let mut reader = TelemetryReader::open_in_dir(&dir, GROUP);
        let mut child = rerun("killed_writers_lane_is_taken_over", &dir);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !dir.join("ready").exists() {
            assert!(child.0.try_wait().unwrap().is_none(), "writer exited");
            assert!(std::time::Instant::now() < deadline, "writer not ready");
            std::thread::yield_now();
        }
        assert_eq!(drain_sends(&mut reader), [11]);
        drop(child);

        let mut writer = Telemetry::enabled_in_dir(&dir, GROUP);
        assert!(!lane_file::<UdpSend>(&dir, 1, GROUP).exists());
        send(&mut writer, 22);
        assert_eq!(drain_sends(&mut reader), [22]);
    }

    #[test]
    fn lane_with_an_unfinished_write_is_replaced() {
        let dir = TestDir::new();
        let mut writer = Telemetry::enabled_in_dir(&dir, GROUP);
        send(&mut writer, 1);
        drop(writer);
        // A writer that died between claiming a position and writing its slot.
        QueueHeader::open_shared(lane_file::<UdpSend>(&dir, 0, GROUP))
            .unwrap()
            .count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut reader = TelemetryReader::open_in_dir(&dir, GROUP);

        let mut writer = Telemetry::enabled_in_dir(&dir, GROUP);
        reader.discover_lanes(true);
        send(&mut writer, 2);
        assert_eq!(drain_sends(&mut reader), [2]);
        assert_eq!(writer.producers.unwrap().sends.queue.count(), 1);
    }

    #[test]
    fn reader_follows_new_shared_and_replaced_queues() {
        let dir = TestDir::new();
        let mut reader = TelemetryReader::open_in_dir(&dir, GROUP);
        let mut reader2 = TelemetryReader::open_in_dir(&dir, GROUP);

        // Late writers that send before the next rescan must not lose their first
        // events, and independent readers in the same process must each see them.
        let mut first = Telemetry::enabled_in_dir(&dir, GROUP);
        send(&mut first, 1);
        reader.discover_lanes(true);
        reader2.discover_lanes(true);
        assert_eq!(drain_sends(&mut reader), [1]);
        assert_eq!(drain_sends(&mut reader2), [1]);

        let mut second = Telemetry::enabled_in_dir(&dir, GROUP);
        send(&mut first, 2);
        send(&mut second, 3);
        reader.discover_lanes(true);
        reader2.discover_lanes(true);
        assert_eq!(drain_sends(&mut reader), [2, 3]);
        assert_eq!(drain_sends(&mut reader2), [2, 3]);

        let mut shared = Producer::from(Queue::create_or_open_shared(
            dir.join("udp_sends_group"),
            QUEUE_SIZE,
            QueueType::MPMC,
        ));
        send(&mut first, 4);
        shared.produce(&UdpSend { bytes: 5, ..UdpSend::default() });
        reader.discover_lanes(true);
        assert_eq!(drain_sends(&mut reader), [4, 5]);

        // Unlinking flinks while a writer is live must not detach the reader;
        // replacing the queue switches over after the old queue's tail is drained.
        send(&mut first, 6);
        drop(first);
        let lane = lane_file::<UdpSend>(&dir, 0, GROUP);
        cleanup_flink(&lane).unwrap();
        reader.discover_lanes(true);
        assert_eq!(drain_sends(&mut reader), [6]);

        let mut replacement =
            Producer::from(Queue::create_or_open_shared(&lane, QUEUE_SIZE, QueueType::SPMC));
        replacement.produce(&UdpSend { bytes: 7, ..UdpSend::default() });
        send(&mut second, 8);
        reader.discover_lanes(true);
        assert_eq!(drain_sends(&mut reader), [7, 8]);
    }

    #[test]
    fn drain_is_fair_and_bounded() {
        let dir = TestDir::new();
        let mut writers = [(); 2].map(|()| Telemetry::enabled_in_dir(&dir, GROUP));
        let mut reader = TelemetryReader::open_in_dir(&dir, GROUP);

        for _ in 0..200 {
            send(&mut writers[0], 0);
            send(&mut writers[1], 1);
        }
        for _ in 0..10 {
            writers[0].rtt(&UdpRtt::default());
        }
        let events = drain(&mut reader);
        assert_eq!(events.len(), 410);
        let is_send = |event: &TelemetryEvent, lane| matches!(event, TelemetryEvent::Send(send) if send.bytes == lane);
        let lane_0_end = events.iter().rposition(|event| is_send(event, 0)).unwrap();
        let before = &events[..lane_0_end];
        assert!(before.iter().any(|event| is_send(event, 1)));
        assert_eq!(
            before.iter().filter(|event| matches!(event, TelemetryEvent::Rtt(_))).count(),
            10
        );

        // Every event read is replaced, so the lane never runs dry.
        for _ in 0..LANE_DRAIN_BUDGET {
            send(&mut writers[0], 0);
        }
        writers[0].rtt(&UdpRtt::default());
        let (mut sends, mut rtts) = (0, 0);
        reader.drain(|event| match event {
            TelemetryEvent::Send(_) => {
                sends += 1;
                send(&mut writers[0], 0);
            }
            TelemetryEvent::Rtt(_) => rtts += 1,
            event => panic!("unexpected {event:?}"),
        });
        assert_eq!((sends, rtts), (QUEUE_SIZE, 1));
    }

    #[test]
    fn lapped_reader_resumes_at_the_head() {
        let dir = TestDir::new();
        let mut writer = Telemetry::enabled_in_dir(&dir, GROUP);
        let mut reader = TelemetryReader::open_in_dir(&dir, GROUP);
        for _ in 0..QUEUE_SIZE + 10 {
            send(&mut writer, 0);
        }
        assert_eq!(drain(&mut reader), [TelemetryEvent::Lapped]);
        send(&mut writer, 1);
        assert_eq!(drain_sends(&mut reader), [1]);
    }
}
