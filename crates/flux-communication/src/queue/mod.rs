use std::{
    alloc::Layout,
    borrow::Borrow,
    collections::HashMap,
    mem::size_of,
    ops::Deref,
    path::Path,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU8, AtomicU32, AtomicUsize, Ordering, fence},
    },
    time::{Duration, Instant},
};

#[allow(clippy::significant_drop_tightening)]
fn broadcast_id_for(label: &str, queue: &str) -> usize {
    static COUNTERS: OnceLock<Mutex<HashMap<(String, String), usize>>> = OnceLock::new();
    let mut map = COUNTERS.get_or_init(|| Mutex::new(HashMap::new())).lock().unwrap();
    let id = map.entry((label.to_owned(), queue.to_owned())).or_insert(0);
    let result = *id;
    *id += 1;
    result
}

fn binary_name() -> &'static str {
    static NAME: OnceLock<String> = OnceLock::new();
    NAME.get_or_init(|| {
        std::env::current_exe()
            .ok()
            .and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
            .unwrap_or_else(|| "unknown".to_owned())
    })
}

fn current_pid() -> u32 {
    std::process::id()
}

/// Session start counts, by queue mapping address.
fn session_starts() -> &'static Mutex<HashMap<usize, usize>> {
    static STARTS: OnceLock<Mutex<HashMap<usize, usize>>> = OnceLock::new();
    STARTS.get_or_init(Default::default)
}

/// The session start, at most half the ring back from the producer's next
/// write `count`. Half a ring of margin keeps the producer from lapping the
/// first read; session start is for one-shot start-up messages, not a fast
/// queue's backlog.
fn capped_session_start(session: usize, count: usize, len: usize) -> usize {
    session.max(count.saturating_sub(len / 2))
}

/// Where a consumer's first read starts: a broadcast consumer's own read, or
/// the first read of a collaborative group in this process.
#[derive(Debug, Clone, Copy)]
#[repr(u8)]
pub enum StartPosition {
    /// The producer's next write.
    Live,
    /// The queue's count when this process opened it, at most half the ring
    /// back from the producer's next write.
    Session,
}

/// Try to extract a PID from a consumer group label.
///
/// Labels follow the format `binary[PID].rest` — this function
/// looks for the `[…]` segment and parses the number inside.
fn pid_from_label(label: &str) -> Option<u32> {
    let start = label.find('[')? + 1;
    let end = label[start..].find(']')? + start;
    label[start..end].parse().ok()
}

/// Check whether a process with the given PID is still alive.
///
/// Uses `kill(pid, 0)` on Unix (treating `EPERM` as alive) so it avoids
/// filesystem I/O and works off Linux and under `hidepid`.
fn is_pid_alive(pid: u32) -> bool {
    let Ok(pid_t) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if pid_t <= 0 {
        return false;
    }
    let rc = unsafe { libc::kill(pid_t, 0) };
    if rc == 0 {
        return true;
    }
    !matches!(std::io::Error::last_os_error().raw_os_error(), Some(libc::ESRCH))
}

/// Liveness check for contended lock reclamation. Extends [`is_pid_alive`] on
/// Linux with a `/proc/<pid>/stat` check so unreaped zombies (`Z`/`X`) do not
/// stall lock recovery.
fn is_lock_holder_alive(pid: u32) -> bool {
    if !is_pid_alive(pid) {
        return false;
    }
    #[cfg(target_os = "linux")]
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        let state = stat
            .rfind(')')
            .and_then(|idx| stat[idx + 1..].trim_start().as_bytes().first().copied());
        if matches!(state, Some(b'Z' | b'X' | b'x')) {
            return false;
        }
    }
    true
}

mod segment;

use flux_timing::Nanos;
use flux_utils::{ArrayStr, safe_panic};
pub(crate) use segment::Flink;
pub use segment::{MappedQueueReplacement, set_mapped_queue_replacement};
use type_hash::TypeHash;

use crate::{
    Seqlock,
    error::{EmptyError, QueueError, ReadError},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum QueueType {
    Unknown,
    MPMC,
    SPMC,
}

pub const MAX_GROUPS: usize = 256;
pub const GROUP_LABEL_LEN: usize = 64;

#[derive(Debug)]
#[repr(C, align(64))]
pub struct AlignedCursor {
    pub cursor: AtomicUsize,
    // 0 for broadcast and eager collaborative cursors (which sit 1 ahead of
    // the oldest unread slot); 1 for lazy collaborative cursors (which point
    // directly at the next unclaimed slot).
    is_lazy: AtomicU8,
}

// Older layouts keep a group label length (<= 64) at the magic's offset, so
// their segments never validate.
const QUEUE_MAGIC: u64 = 0xF1C0_9E0E_7A5E_D1D5;
const HEADER_VERSION: u32 = 2;

#[repr(C)]
struct AtomicGroupLabel {
    /// Even = stable (`0` = empty or published); odd = write in progress.
    seq: AtomicU32,
    len: AtomicU32,
    bytes: [AtomicU8; GROUP_LABEL_LEN],
}

impl std::fmt::Debug for AtomicGroupLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.read() {
            Some(label) => f.debug_tuple("AtomicGroupLabel").field(&label.as_str()).finish(),
            None => f.write_str("AtomicGroupLabel(<empty>)"),
        }
    }
}

impl AtomicGroupLabel {
    fn read(&self) -> Option<ArrayStr<GROUP_LABEL_LEN>> {
        // Bounded spin so a process that died mid-write cannot hang observers.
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
            if len > GROUP_LABEL_LEN {
                return None;
            }
            let mut buf = [0u8; GROUP_LABEL_LEN];
            for (dst, src) in buf[..len].iter_mut().zip(self.bytes[..len].iter()) {
                *dst = src.load(Ordering::Relaxed);
            }
            fence(Ordering::Acquire);
            if self.seq.load(Ordering::Relaxed) == s1 {
                return std::str::from_utf8(&buf[..len]).ok().map(ArrayStr::from_str_truncate);
            }
        }
        None
    }

    fn is_in_progress(&self) -> bool {
        self.seq.load(Ordering::Acquire) & 1 != 0
    }

    /// Publishes `key` and runs `before_publish` inside the odd-sequence write
    /// window so concurrent readers never pair the new label with stale cursor
    /// state. Caller must hold `group_lock`.
    fn write_with<R>(
        &self,
        key: ArrayStr<GROUP_LABEL_LEN>,
        before_publish: impl FnOnce() -> R,
    ) -> R {
        // `| 1` keeps an already-odd sequence (from a crashed writer) odd until
        // the closing `wrapping_add(1)` publishes an even version.
        let odd = self.seq.load(Ordering::Relaxed) | 1;
        self.seq.store(odd, Ordering::Relaxed);
        fence(Ordering::Release);
        let src = key.as_str().as_bytes();
        self.len.store(src.len() as u32, Ordering::Relaxed);
        for (dst, &b) in self.bytes.iter().zip(src.iter()) {
            dst.store(b, Ordering::Relaxed);
        }
        let result = before_publish();
        self.seq.store(odd.wrapping_add(1), Ordering::Release);
        result
    }
}

static LOCAL_GROUP_LOCK: Mutex<()> = Mutex::new(());

struct GroupLockGuard<'a> {
    header: &'a QueueHeader,
    holder: u32,
    _local: std::sync::MutexGuard<'static, ()>,
}

impl Drop for GroupLockGuard<'_> {
    fn drop(&mut self) {
        let _ = self.header.group_lock.compare_exchange(
            self.holder,
            0,
            Ordering::Release,
            Ordering::Relaxed,
        );
    }
}

#[derive(Debug)]
#[repr(C, align(64))]
pub struct QueueHeader {
    pub queue_type: QueueType,   // 1
    is_initialized: AtomicU8,    // 2 — Release-stored once every other field is written
    signal_on_produce: AtomicU8, // 3 — produces wake parked tile threads (`park` feature)
    _pad1: u8,                   // 4
    group_lock: AtomicU32,       // 8 — holder PID (0 = unlocked)
    pub elsize: usize,           // 16
    pub mask: usize,             // 24
    pub count: AtomicUsize,      // 32
    magic: u64,                  // 40
    type_hash: u64,              // 48
    created_at_ns: u64,          // 56 — unix epoch
    header_version: u32,         // 60
    creator_pid: u32,            /* 64 */

    group_labels: [AtomicGroupLabel; MAX_GROUPS],
    group_cursors: [AlignedCursor; MAX_GROUPS],
}

/// Who created a queue segment, and for which element type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueIdentity {
    pub type_hash: u64,
    pub creator_pid: u32,
    pub created_at: Nanos,
}

impl std::fmt::Display for QueueIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "type hash {:#018x}, created by pid {} at {}",
            self.type_hash, self.creator_pid, self.created_at
        )
    }
}

#[allow(dead_code)]
impl QueueHeader {
    /// in bytes
    pub fn size_of(&self) -> usize {
        (self.mask + 1) * self.elsize
    }

    pub fn len(&self) -> usize {
        self.mask + 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Casts a raw mapping pointer to a mutable [`QueueHeader`] reference.
    ///
    /// # Safety
    ///
    /// `ptr` must be non-null, 64-byte aligned, valid for reads and writes for
    /// `'static`, and not aliased by any other `&QueueHeader` or
    /// `&mut QueueHeader`.
    pub unsafe fn from_ptr(ptr: *mut u8) -> &'static mut Self {
        #[allow(clippy::cast_ptr_alignment)]
        unsafe {
            &mut *ptr.cast::<Self>()
        }
    }

    pub fn is_initialized(&self) -> bool {
        self.is_initialized.load(Ordering::Acquire) == 1
    }

    pub fn elsize(&self) -> usize {
        self.elsize
    }

    /// `None` for segments whose header layout differs from this code's.
    pub fn identity(&self) -> Option<QueueIdentity> {
        self.check_layout().is_ok().then_some(QueueIdentity {
            type_hash: self.type_hash,
            creator_pid: self.creator_pid,
            created_at: Nanos(self.created_at_ns),
        })
    }

    pub fn open_shared<S: AsRef<Path>>(path: S) -> Result<&'static Self, QueueError> {
        let ptr = Flink(path.as_ref()).open(|ptr, len| {
            let header = Self::from_mapping(ptr, len)?;
            header.check_layout()?;
            #[allow(clippy::cast_ptr_alignment)]
            Ok(ptr.cast::<Self>().cast_const())
        })?;
        // SAFETY: `Flink::open` validated `len >= size_of::<Self>()` and leaked
        // the page-aligned mapping for `'static`.
        Ok(unsafe { &*ptr })
    }

    /// The header of a mapping of `len` bytes at `ptr`, once its creator
    /// finished initialising it. Creators initialise under the directory lock
    /// every opener takes, so an uninitialised header was abandoned.
    fn from_mapping<'a>(ptr: *const u8, len: usize) -> Result<&'a Self, QueueError> {
        if len < size_of::<Self>() {
            return Err(QueueError::TooSmall);
        }
        // SAFETY: `len >= size_of::<Self>()` and shm mappings are page-aligned;
        // callers tie `'a` to the live mapping.
        #[allow(clippy::cast_ptr_alignment)]
        let header = unsafe { &*ptr.cast::<Self>() };
        if !header.is_initialized() {
            return Err(QueueError::UnInitialized);
        }
        Ok(header)
    }

    fn init(&mut self, queue_type: QueueType, len: usize, elsize: usize, type_hash: u64) {
        let created_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        self.queue_type = queue_type;
        self.mask = len - 1;
        self.elsize = elsize;
        self.count = AtomicUsize::new(0);
        self.magic = QUEUE_MAGIC;
        self.header_version = HEADER_VERSION;
        self.type_hash = type_hash;
        self.created_at_ns = created_at;
        self.creator_pid = std::process::id();
        self.is_initialized.store(1, Ordering::Release);
    }

    /// Whether the rest of the header has the layout this code reads.
    fn check_layout(&self) -> Result<(), QueueError> {
        if self.magic != QUEUE_MAGIC {
            return Err(QueueError::MissingMagic);
        }
        if self.header_version != HEADER_VERSION {
            return Err(QueueError::HeaderVersionChanged(self.header_version, HEADER_VERSION));
        }
        Ok(())
    }

    /// Checks everything a reader relies on before touching slots, in order:
    /// magic, header version, queue type, element type, element size, length.
    fn validate(
        &self,
        mapped_len: usize,
        type_hash: u64,
        elsize: usize,
        min_len: usize,
        expected_type: Option<QueueType>,
    ) -> Result<(), QueueError> {
        self.check_layout()?;
        // Read as a byte: the segment may hold a value that is no `QueueType`.
        let queue_type = unsafe { (&raw const self.queue_type).cast::<u8>().read() };
        if ![QueueType::Unknown, QueueType::MPMC, QueueType::SPMC]
            .into_iter()
            .any(|t| t as u8 == queue_type)
        {
            return Err(QueueError::UnInitialized);
        }
        if let Some(expected) = expected_type &&
            self.queue_type != expected
        {
            return Err(QueueError::QueueTypeChanged(self.queue_type, expected));
        }
        if self.type_hash != type_hash {
            return Err(QueueError::TypeHashChanged(self.type_hash, type_hash));
        }
        if self.elsize != elsize {
            return Err(QueueError::ElementSizeChanged(self.elsize, elsize));
        }
        let Some(len) = self.mask.checked_add(1).filter(|len| len.is_power_of_two()) else {
            return Err(QueueError::LengthNotPowerOfTwo);
        };
        let required = len.checked_mul(elsize).and_then(|n| n.checked_add(size_of::<Self>()));
        if len < min_len || required.is_none_or(|required| mapped_len < required) {
            return Err(QueueError::TooSmall);
        }
        Ok(())
    }

    /// Acquires `group_lock` by recording this process's PID (assuming all
    /// processes sharing the segment live in the same PID namespace).
    ///
    /// Intra-process callers serialize on `LOCAL_GROUP_LOCK` first, so seeing
    /// our own PID in `group_lock` proves a prior instance with the same PID
    /// died holding the lock (e.g. a container restart) and is reclaimed
    /// immediately. Dead peer PIDs (including Linux zombies) are reclaimed
    /// after `DEAD_CHECK_INTERVAL`, and a bounded `STALE_LOCK_TIMEOUT` guards
    /// against PID reuse or cross-namespace crashes.
    fn lock_groups(&self) -> GroupLockGuard<'_> {
        const DEAD_CHECK_INTERVAL: Duration = Duration::from_millis(10);
        const STALE_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

        let local = LOCAL_GROUP_LOCK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let me = current_pid().max(1);
        if self.group_lock.compare_exchange(0, me, Ordering::Acquire, Ordering::Relaxed).is_ok() {
            return GroupLockGuard { header: self, holder: me, _local: local };
        }

        let mut observed_holder = 0u32;
        let mut observed_since = Instant::now();
        let mut next_check = observed_since + DEAD_CHECK_INTERVAL;
        let mut spins = 0u32;
        loop {
            match self.group_lock.compare_exchange_weak(0, me, Ordering::Acquire, Ordering::Relaxed)
            {
                Ok(_) => return GroupLockGuard { header: self, holder: me, _local: local },
                Err(0) => std::hint::spin_loop(),
                Err(holder) if holder == me => {
                    // No other thread in this process can hold `group_lock` while
                    // `LOCAL_GROUP_LOCK` is held, so `holder == me` is stale.
                    let _ = self.group_lock.compare_exchange(
                        holder,
                        0,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    );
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
                                if timed_out || !is_lock_holder_alive(holder) {
                                    if timed_out {
                                        tracing::warn!(
                                            holder,
                                            "reclaiming stale queue group lock after timeout"
                                        );
                                    }
                                    let _ = self.group_lock.compare_exchange(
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

    pub fn find_or_insert_group(&self, key: &str) -> *const AtomicUsize {
        self.find_or_insert_group_at(key, false, |_| 0).0
    }

    /// The cursor for `key`, and its start if this call took the slot. A slot
    /// this call takes starts at `initial(count)`, sampled under the lock; an
    /// existing slot keeps its value. `initial` runs under the lock, so it
    /// must only compute.
    fn find_or_insert_group_at(
        &self,
        key: &str,
        lazy: bool,
        initial: impl FnOnce(usize) -> usize,
    ) -> (*const AtomicUsize, Option<usize>) {
        let key = ArrayStr::<GROUP_LABEL_LEN>::from_str_truncate(key);
        let _guard = self.lock_groups();

        // 1. Exact match — reuse the existing slot
        for i in 0..MAX_GROUPS {
            if !self.group_labels[i].is_in_progress() && self.group_labels[i].read() == Some(key) {
                if lazy {
                    self.group_cursors[i].is_lazy.store(1, Ordering::Relaxed);
                }
                return (&raw const self.group_cursors[i].cursor, None);
            }
        }
        // 2. Empty, abandoned mid-write, or dead-PID slot
        for i in 0..MAX_GROUPS {
            let reclaimable = self.group_labels[i].is_in_progress() ||
                self.group_labels[i].read().is_none_or(|existing| {
                    pid_from_label(existing.as_str()).is_some_and(|pid| !is_pid_alive(pid))
                });
            if reclaimable {
                let start = self.group_labels[i].write_with(key, || {
                    let start = initial(self.count.load(Ordering::Relaxed));
                    self.group_cursors[i].cursor.store(start, Ordering::Relaxed);
                    self.group_cursors[i].is_lazy.store(u8::from(lazy), Ordering::Relaxed);
                    start
                });
                return (&raw const self.group_cursors[i].cursor, Some(start));
            }
        }

        panic!("no group slots available (max {MAX_GROUPS} groups)");
    }

    /// Returns all active consumer group slots as owned `(label, cursor_value)`
    /// pairs.
    pub fn active_groups(&self) -> Vec<(ArrayStr<GROUP_LABEL_LEN>, usize)> {
        let mut out = Vec::new();
        for i in 0..MAX_GROUPS {
            let Some(label) = self.group_labels[i].read() else {
                continue;
            };
            if pid_from_label(label.as_str()).is_none_or(is_pid_alive) {
                let cursor = self.group_cursors[i].cursor.load(Ordering::Relaxed);
                out.push((label, cursor));
            }
        }
        out
    }

    pub fn max_writable_msgs_without_speeding_past(&self) -> usize {
        let mut min_cursor = self.count.load(Ordering::Relaxed);
        for i in 0..MAX_GROUPS {
            let Some(label) = self.group_labels[i].read() else {
                continue;
            };
            if pid_from_label(label.as_str()).is_none_or(is_pid_alive) {
                let slot = &self.group_cursors[i];
                let cursor = slot.cursor.load(Ordering::Relaxed);
                let unread_from = if slot.is_lazy.load(Ordering::Relaxed) != 0 {
                    cursor
                } else {
                    cursor.saturating_sub(1)
                };
                min_cursor = min_cursor.min(unread_from);
            }
        }
        self.len().saturating_sub(self.count.load(Ordering::Relaxed).saturating_sub(min_cursor))
    }
}

//TODO @lopo: this should in reality really also implement drop and most likely
// return an Arc instead of &'static or whatever.
#[repr(C, align(64))]
pub struct InnerQueue<T> {
    pub(crate) header: QueueHeader,
    buffer: [Seqlock<T>],
}

impl<T: Copy> InnerQueue<T> {
    /// Allocs (unshared) memory and initializes a new queue from it.
    ///     `QueueType::MPMC` = multi producer multi consumer
    ///     `QueueType::SPMC` = single producer multi consumer
    fn new(len: usize, queue_type: QueueType) -> *const Self {
        let real_len = len.next_power_of_two();
        let size = size_of::<QueueHeader>() + real_len * size_of::<Seqlock<T>>();

        unsafe {
            let ptr = std::alloc::alloc_zeroed(
                Layout::array::<u8>(size).unwrap().align_to(64).unwrap().pad_to_align(),
            );
            // Why real len you may ask. The size of the fat pointer ONLY includes the
            // length of the unsized part of the struct i.e. the buffer.
            Self::from_uninitialized_ptr(ptr, real_len, queue_type, 0)
        }
    }

    const fn size_of(len: usize) -> usize {
        size_of::<QueueHeader>() + len * size_of::<Seqlock<T>>()
    }

    fn from_uninitialized_ptr(
        ptr: *mut u8,
        len: usize,
        queue_type: QueueType,
        type_hash: u64,
    ) -> *const Self {
        unsafe {
            let q = std::ptr::slice_from_raw_parts_mut(ptr, len) as *mut Self;
            (*q).header.init(queue_type, len, size_of::<Seqlock<T>>(), type_hash);
            q
        }
    }

    // Note: Calling any fns below this comment (fns that touch `count`) from
    // anywhere that's not a producer -> false sharing

    #[inline]
    pub fn count(&self) -> usize {
        self.header.count.load(Ordering::Relaxed)
    }

    #[inline]
    pub(crate) fn load(&self, pos: usize) -> &Seqlock<T> {
        unsafe { self.buffer.get_unchecked(pos) }
    }

    #[inline]
    fn last_count(&self) -> usize {
        self.count().saturating_sub(1)
    }

    #[inline]
    pub fn count_at(&self, pos: usize, version: u64) -> usize {
        ((version as usize - 2) / 2) * self.len() + (pos & self.header.mask)
    }

    #[allow(dead_code)]
    fn version_of(&self, pos: usize) -> u64 {
        self.load(pos).version()
    }

    #[inline]
    fn produce(&self, item: &T) -> usize {
        let mask = self.header.mask;
        match self.header.queue_type {
            QueueType::Unknown => panic!("Unknown queue"),
            QueueType::MPMC => {
                let next_count = self.header.count.fetch_add(1, Ordering::AcqRel);
                self.load(next_count & mask).write(item);
                next_count
            }
            QueueType::SPMC => {
                // The single producer owns the position so it doesn't need a locked
                // read-modify-write.
                let next_count = self.header.count.load(Ordering::Relaxed);
                self.header.count.store(next_count.wrapping_add(1), Ordering::Relaxed);
                self.load(next_count & mask).write(item);
                next_count
            }
        }
    }

    #[inline]
    fn consume(&self, el: &mut T, ri: usize, ri_ver: u64) -> Result<(), ReadError> {
        self.load(ri).read_with_version(el, ri_ver)
    }

    #[inline]
    fn consume_always(&self, el: &mut T, ri: usize) -> Result<(), EmptyError> {
        self.load(ri).read(el)
    }

    #[inline]
    fn len(&self) -> usize {
        self.header.mask + 1
    }

    // This exists just to check the state of the queue for debugging purposes
    #[allow(dead_code)]
    fn verify(&self) {
        let mut prev_v = self.load(0).version();
        let mut n_changes = 0;
        for i in 1..=self.header.mask {
            let lck = self.load(i);
            let v = lck.version();
            assert!(v & 1 != 1, "odd version at {i}: {prev_v} -> {v}");
            if v != prev_v && v & 1 == 0 {
                n_changes += 1;
                println!("version change at {i}: {prev_v} -> {v}");
                prev_v = v;
            }
        }
        assert!(n_changes <= 1, "what");
    }

    #[inline]
    fn produce_first(&self, item: &T) -> usize {
        match self.header.queue_type {
            QueueType::Unknown => panic!("Unknown queue"),
            QueueType::MPMC => self.produce(item),
            QueueType::SPMC => {
                let m = self.header.mask;
                let c = self.count();
                let p = c & m;
                let lock = self.load(p);
                if lock.version() & 1 == 1 {
                    lock.write_unpoison(item);
                    p
                } else {
                    self.produce(item)
                }
            }
        }
    }

    #[inline]
    pub fn n_slots(&self) -> usize {
        self.header.len()
    }

    /// Whether produces on this queue wake parked tile threads. Spine queues
    /// set this at creation; side-channel queues (profiler, metrics, timers)
    /// leave it off so high-rate produces don't turn into per-message
    /// futex/waker syscalls.
    #[inline]
    pub fn signal_on_produce(&self) -> bool {
        self.header.signal_on_produce.load(Ordering::Relaxed) != 0
    }

    #[inline]
    pub fn set_signal_on_produce(&self, enabled: bool) {
        self.header.signal_on_produce.store(enabled as u8, Ordering::Relaxed);
    }

    pub(crate) fn check_poison(&self) -> Result<(), QueueError> {
        // A slot left odd this long has no live writer. A false positive while
        // other processes map the queue panics this process, so err on the long
        // side; this only costs time when a slot is odd.
        const MAX_CHECK_TIME: Duration = Duration::from_millis(100);
        for i in 0..=self.header.mask {
            let lck = self.load(i);

            if lck.version() & 1 == 0 {
                continue;
            }
            let curt = Instant::now();
            while lck.version() & 1 == 1 {
                if curt.elapsed() > MAX_CHECK_TIME {
                    return Err(QueueError::ElementPoisoned(i));
                }
            }
        }
        Ok(())
    }

    pub fn max_writable_msgs_without_speeding_past(&self) -> usize {
        self.header.max_writable_msgs_without_speeding_past()
    }
}

impl<T: Copy + TypeHash> InnerQueue<T> {
    fn create_or_open_shared(shmem_file: &Path, len: usize, typ: QueueType) -> *const Self {
        let len = len.next_power_of_two();
        Flink(shmem_file).create_or_open::<T, _>(
            Self::size_of(len),
            |ptr, mapped_len| Self::open_initialized(ptr, mapped_len, len, Some(typ)),
            |ptr| Self::from_uninitialized_ptr(ptr, len, typ, T::TYPE_HASH),
        )
    }

    fn open_shared(shmem_file: &Path) -> Result<*const Self, QueueError> {
        // min_len 0: any length the creator chose is fine for an attach-only open.
        Flink(shmem_file).open(|ptr, mapped_len| Self::open_initialized(ptr, mapped_len, 0, None))
    }

    fn open_initialized(
        ptr: *mut u8,
        mapped_len: usize,
        min_len: usize,
        expected_type: Option<QueueType>,
    ) -> Result<*const Self, QueueError> {
        let q = Self::open_validated(ptr, mapped_len, min_len, expected_type)?;
        unsafe { (*q).check_poison() }?;
        Ok(q)
    }

    /// Validates everything but poison, which is checked last.
    fn open_validated(
        ptr: *mut u8,
        mapped_len: usize,
        min_len: usize,
        expected_type: Option<QueueType>,
    ) -> Result<*const Self, QueueError> {
        let header = QueueHeader::from_mapping(ptr, mapped_len)?;
        header.validate(
            mapped_len,
            T::TYPE_HASH,
            size_of::<Seqlock<T>>(),
            min_len,
            expected_type,
        )?;
        Ok(std::ptr::slice_from_raw_parts_mut(ptr, header.len()) as *const Self)
    }
}

#[allow(clippy::non_send_fields_in_send_ty)]
unsafe impl<T: Send> Send for InnerQueue<T> {}
unsafe impl<T: Send> Sync for InnerQueue<T> {}

impl<T: std::fmt::Debug> std::fmt::Debug for InnerQueue<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Queue:\nHeader:\n{:?}", self.header)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Queue<T> {
    inner: *const InnerQueue<T>,
}

impl<T: Copy> Queue<T> {
    pub fn new(len: usize, queue_type: QueueType) -> Self {
        Self { inner: InnerQueue::new(len, queue_type) }.with_session_start()
    }

    /// Size in bytes of the queue region for `len` slots
    pub(crate) fn byte_size(len: usize) -> usize {
        InnerQueue::<T>::size_of(len)
    }

    fn group_cursor(&self, key: &str) -> *const AtomicUsize {
        self.group_cursor_at(key, false, |_| 0).0
    }

    fn group_cursor_at(
        &self,
        key: &str,
        lazy: bool,
        initial: impl FnOnce(usize) -> usize,
    ) -> (*const AtomicUsize, Option<usize>) {
        self.header.find_or_insert_group_at(key, lazy, initial)
    }

    /// Record the current count as this mapping's session start, for
    /// [`StartPosition::Session`] consumers. Every constructor calls it.
    pub(crate) fn mark_session_start(&self) {
        session_starts().lock().unwrap().insert(self.inner.cast::<u8>().addr(), self.count());
    }

    fn with_session_start(self) -> Self {
        self.mark_session_start();
        self
    }

    fn session_start(&self) -> usize {
        session_starts().lock().unwrap()[&self.inner.cast::<u8>().addr()]
    }

    /// Advance the collaborative-group cursor for `label` to the producer's
    /// current write count, allocating the group slot if it does not exist.
    /// Never rewinds (uses `fetch_max`).
    ///
    /// Use when joining a group whose backlog is meaningless — for instance,
    /// when queued payloads index into an external arena that has since been
    /// recycled, so replaying the ring would only surface stale references.
    ///
    /// MUST be called before any consumer in the group has begun consuming.
    /// Calling it while members are actively consuming can race with
    /// concurrent claims and silently lose any messages the producer wrote in
    /// the fast-forward window. Typical pattern: invoke once from the spine
    /// owner, immediately before attaching the group's tiles.
    pub fn fast_forward_collaborative_group(&self, label: &str) {
        let key = format!("{}[{}].{}.collab", binary_name(), current_pid(), label);
        let cursor = self.group_cursor(&key);
        let head = self.count();
        unsafe { (*cursor).fetch_max(head, Ordering::Relaxed) };
    }

    pub fn active_groups(&self) -> Vec<(ArrayStr<GROUP_LABEL_LEN>, usize)> {
        self.header.active_groups()
    }
}

impl<T: Copy + TypeHash> Queue<T> {
    /// Opens the queue at `shmem_file`, creating it if missing. A segment
    /// whose layout or [`QueueType`] does not match, or with a slot its writer
    /// died mid-write, is replaced when no other process maps it. On Linux,
    /// while others do, this panics and names them; elsewhere it cannot see
    /// them.
    pub fn create_or_open_shared<P: AsRef<Path>>(
        shmem_file: P,
        len: usize,
        queue_type: QueueType,
    ) -> Self {
        Self { inner: InnerQueue::create_or_open_shared(shmem_file.as_ref(), len, queue_type) }
            .with_session_start()
    }

    pub fn open_shared<P: AsRef<Path>>(shmem_file: P) -> Self {
        Self::try_open_shared(shmem_file).expect("Couldn't open shared queue, was it initialized?")
    }

    /// Open an existing shared-memory queue, returning an error instead of
    /// panicking if the queue is invalid (e.g. poisoned, wrong element type).
    pub fn try_open_shared<P: AsRef<Path>>(shmem_file: P) -> Result<Self, QueueError> {
        Ok(Self { inner: InnerQueue::open_shared(shmem_file.as_ref())? }.with_session_start())
    }

    /// Initialise a new queue at a pre-mapped pointer. The caller owns the
    /// mapping.
    pub(crate) fn from_raw_init(ptr: *mut u8, len: usize, typ: QueueType) -> Self {
        Self { inner: InnerQueue::from_uninitialized_ptr(ptr, len, typ, T::TYPE_HASH) }
    }

    /// Open an existing queue at a pre-mapped pointer of `mapped_len` bytes,
    /// validating that it holds at least `len` slots of `T`. Poison is left to
    /// [`InnerQueue::check_poison`].
    pub(crate) fn from_raw_validated(
        ptr: *mut u8,
        mapped_len: usize,
        len: usize,
        expected_type: Option<QueueType>,
    ) -> Result<Self, QueueError> {
        Ok(Self { inner: InnerQueue::<T>::open_validated(ptr, mapped_len, len, expected_type)? })
    }
}

unsafe impl<T: Send> Send for Queue<T> {}
unsafe impl<T: Send> Sync for Queue<T> {}

impl<T> Borrow<InnerQueue<T>> for Queue<T> {
    fn borrow(&self) -> &InnerQueue<T> {
        unsafe { &*self.inner }
    }
}

impl<T> Deref for Queue<T> {
    type Target = InnerQueue<T>;

    fn deref(&self) -> &Self::Target {
        unsafe { &*self.inner }
    }
}

impl<T> AsRef<InnerQueue<T>> for Queue<T> {
    fn as_ref(&self) -> &InnerQueue<T> {
        unsafe { &*self.inner }
    }
}

/// Simply exists for the automatic `produce_first`
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Producer<T> {
    pub produced_first: u8, // 1
    pub queue: Queue<T>,
}
impl<T: Copy> From<Queue<T>> for Producer<T> {
    fn from(queue: Queue<T>) -> Self {
        Self { produced_first: 0, queue }
    }
}

impl<T: Copy> Producer<T> {
    #[inline]
    pub fn produce(&mut self, msg: &T) -> usize {
        let next_count = if self.produced_first == 0 {
            self.produced_first = 1;
            self.queue.produce_first(msg)
        } else {
            self.queue.produce(msg)
        };

        #[cfg(feature = "park")]
        if self.queue.signal_on_produce() {
            crate::park::SIGNAL.signal();
        }

        next_count
    }
    pub fn max_writable_msgs_without_speeding_past(&self) -> usize {
        self.queue.max_writable_msgs_without_speeding_past()
    }

    #[inline]
    pub fn produce_without_first(&self, msg: &T) -> usize {
        let next_count = self.queue.produce(msg);

        #[cfg(feature = "park")]
        if self.queue.signal_on_produce() {
            crate::park::SIGNAL.signal();
        }

        next_count
    }
}

impl<T> AsMut<Self> for Producer<T> {
    fn as_mut(&mut self) -> &mut Self {
        self
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ConsumerBare<T> {
    pos: usize,                   // 8
    mask: usize,                  // 16
    expected_version: u64,        // 24
    is_running: u8,               // 25
    exclusive_cursor: bool,       // 26: cursor written only by this consumer (broadcast)
    start: Option<StartPosition>, // 27: None until set; see `set_start`
    shift: u8,                    // 28: (mask + 1).trailing_zeros() as u8
    _pad: [u8; 4],                // 32
    cursor: *const AtomicUsize,   // 40
    label: &'static str,          // 56 (ptr + len)
    queue: Queue<T>,              // 72 fat ptr: (usize, pointer)
}

unsafe impl<T: Send> Send for ConsumerBare<T> {}

impl<T: Copy> ConsumerBare<T> {
    pub fn new(queue: Queue<T>, label: &'static str) -> Self {
        Self {
            pos: usize::MAX,
            mask: queue.header.mask,
            expected_version: 0,
            is_running: 1,
            exclusive_cursor: false,
            start: None,
            shift: (queue.header.mask + 1).trailing_zeros() as u8,
            _pad: [0; 4],
            cursor: std::ptr::null(),
            label,
            queue,
        }
    }

    #[cfg(test)]
    pub fn new_broadcast_test(queue: Queue<T>) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);

        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let label = std::boxed::Box::leak(format!("{id}").into_boxed_str());

        let mut s = Self::new(queue, label);
        s.try_init_broadcast();
        s
    }

    #[cfg(test)]
    pub fn new_collaborative_test(queue: Queue<T>, label: &'static str) -> Self {
        let mut s = Self::new(queue, label);
        s.try_init_collaborative();
        s
    }

    #[cfg(test)]
    pub fn new_collaborative_lazy_test(queue: Queue<T>, label: &'static str) -> Self {
        let mut s = Self::new(queue, label);
        s.try_init_collaborative_lazy();
        s
    }

    #[inline]
    fn get_pos(&self, count: usize) -> usize {
        count & self.mask
    }

    /// Sets the shared collaborative cursor pointer for this consumer.
    ///
    /// # Safety
    ///
    /// `cursor` must be non-null, properly aligned for `AtomicUsize`, and
    /// remain valid for atomic reads and writes for the lifetime of this
    /// consumer and any copies made from it (`ConsumerBare` is `Copy`).
    pub unsafe fn set_collaborative_cursor(&mut self, cursor: *const AtomicUsize) {
        self.cursor = cursor;
        self.exclusive_cursor = false;
    }

    /// Moves this consumer to the queue's head, skipping every message it
    /// hasn't read, and returns that count. Its cursor must be initialized
    /// (not unsubscribed or in lazy collaborative mode).
    #[inline]
    pub fn reset(&mut self) -> usize {
        assert!(
            !self.cursor.is_null() && self.pos != usize::MAX,
            "reset requires an initialized non-lazy consumer cursor"
        );
        let count = self.queue.count();
        self.set_broadcast_pos(count);
        count
    }

    #[deprecated(note = "renamed to `reset`")]
    #[inline]
    pub fn recover_after_error(&mut self) -> usize {
        self.reset()
    }

    /// If lapped: update count to continue from current position
    /// within the current rotation instead of resetting to the head
    /// of the queue. Returns the count resumed on, `None` if not lapped.
    /// Broadcast only, useful when sampling from very busy queues.
    #[inline]
    pub fn resync(&mut self) -> Option<usize> {
        // Unsubscribed: `pos` indexes nothing and the cursor may be null.
        if self.pos == usize::MAX {
            return None;
        }
        let version = self.queue.load(self.pos).version() & !1;
        if version <= self.expected_version {
            return None;
        }
        let count = self.queue.count_at(self.pos, version);
        self.set_broadcast_pos(count);
        Some(count)
    }

    #[inline]
    fn set_pos(&mut self, count: usize) {
        self.pos = self.get_pos(count);
        let lap = count >> self.shift;
        self.expected_version = (lap * 2 + 2) as u64;
    }

    #[inline]
    fn set_broadcast_pos(&mut self, count: usize) {
        self.set_pos(count);
        unsafe { &*self.cursor }.store(count + 1, Ordering::Relaxed);
    }

    #[inline]
    fn acquire_specific_slot(&mut self, delta: usize) {
        let cursor = unsafe { &*self.cursor };
        let prev = if self.exclusive_cursor {
            // Only this consumer writes a broadcast cursor, so a plain load + store
            // is enough and avoids the `lock xadd` (a full barrier on x86) that
            // `fetch_add` compiles to.
            let prev = cursor.load(Ordering::Relaxed);
            cursor.store(prev + delta, Ordering::Relaxed);
            prev
        } else {
            cursor.fetch_add(delta, Ordering::Relaxed)
        };
        self.set_pos(prev + delta - 1);
    }

    #[inline]
    fn acquire_next_slot(&mut self) {
        self.acquire_specific_slot(1);
    }

    #[inline]
    fn acquire_earliest_available_slot(&mut self) {
        let collaborative_cursor = unsafe { &*self.cursor };
        let delta = self
            .queue
            .count()
            .saturating_sub(collaborative_cursor.load(Ordering::Relaxed) + self.queue.len())
            .max(1);

        self.acquire_specific_slot(delta);
    }

    #[inline]
    fn recover_collaborative_lazy(&mut self) {
        if self.exclusive_cursor {
            self.acquire_earliest_available_slot();
        } else {
            let target = self.queue.count().saturating_sub(self.queue.len());
            unsafe { &*self.cursor }.fetch_max(target, Ordering::Relaxed);
        }
    }

    /// Start where a first read would, set by [`Self::set_start`], without
    /// consuming; repeated calls are no-ops. Otherwise, subscription starts on
    /// the first read. Queue overwrite still applies. For broadcast
    /// consumption only.
    #[inline]
    pub fn subscribe_broadcast(&mut self) {
        self.try_init_broadcast();
    }

    /// Where the first read starts. Unset, a broadcast consumer starts
    /// [`StartPosition::Live`] and a collaborative group at count 0. A group
    /// takes the start of the member that reads first. No effect once
    /// subscribed.
    pub fn set_start(&mut self, start: StartPosition) {
        self.start = Some(start);
    }

    #[inline]
    fn try_init_broadcast(&mut self) {
        if self.pos == usize::MAX {
            self.init_broadcast_or_panic();
        }
    }

    #[cold]
    #[inline(never)]
    fn init_broadcast_or_panic(&mut self) {
        assert!(
            self.cursor.is_null(),
            "cannot use broadcast reads on a consumer with a collaborative cursor"
        );
        self.init_broadcast();
    }

    #[inline(never)]
    fn init_broadcast(&mut self) {
        let id = broadcast_id_for(self.label, std::any::type_name::<T>());
        let id = if id == 0 { "" } else { &format!(".{id}") };

        self.cursor = self.queue.group_cursor(&format!(
            "{}[{}].{}{}.broadcast",
            binary_name(),
            current_pid(),
            self.label,
            id
        ));
        self.exclusive_cursor = true;

        let Some(StartPosition::Session) = self.start else {
            self.set_broadcast_pos(self.queue.count());
            return;
        };
        let session = self.queue.session_start();
        let start = capped_session_start(session, self.queue.count(), self.queue.len());
        self.set_broadcast_pos(start);
        self.warn_skipped(session, start);
    }

    fn warn_skipped(&self, session: usize, start: usize) {
        if session < start {
            tracing::warn!(
                label = self.label,
                queue = std::any::type_name::<T>(),
                skipped = start - session,
                "session backlog over half the ring"
            );
        }
    }

    #[inline]
    pub fn try_init_collaborative(&mut self) {
        if self.pos == usize::MAX {
            self.init_collaborative_or_panic();
        }
    }

    #[cold]
    #[inline(never)]
    fn init_collaborative_or_panic(&mut self) {
        assert!(
            self.cursor.is_null(),
            "cannot mix lazy and eager collaborative reads on the same consumer"
        );
        self.init_collaborative();
    }

    #[inline]
    fn try_init_collaborative_lazy(&mut self) {
        if self.cursor.is_null() {
            self.init_collaborative_cursor(true);
        }
    }

    #[inline(never)]
    fn init_collaborative(&mut self) {
        self.init_collaborative_cursor(false);
        self.acquire_next_slot();
    }

    #[inline(never)]
    fn init_collaborative_cursor(&mut self, lazy: bool) {
        // Only the member that creates the group's cursor sets where it starts,
        // so a later member cannot move a group that is already reading.
        let start = self.start;
        let session = match start {
            Some(StartPosition::Session) => self.queue.session_start(),
            Some(StartPosition::Live) | None => 0,
        };
        let len = self.queue.len();
        let key = format!("{}[{}].{}.collab", binary_name(), current_pid(), self.label);
        let (cursor, created) = self.queue.group_cursor_at(&key, lazy, |count| match start {
            Some(StartPosition::Live) => count,
            Some(StartPosition::Session) => capped_session_start(session, count, len),
            None => 0,
        });
        self.cursor = cursor;
        if let (Some(StartPosition::Session), Some(first)) = (start, created) {
            self.warn_skipped(session, first);
        }
    }

    /// Nonblocking consume returning either Ok(()) or a `ReadError`
    #[inline]
    pub fn try_consume(&mut self, el: &mut T) -> Result<(), ReadError> {
        self.try_init_broadcast();
        self.queue.consume(el, self.pos, self.expected_version)?;
        self.acquire_next_slot();
        Ok(())
    }

    /// Like `try_consume` but also returns `(slot_pos, slot_version)` for the
    /// consumed slot.
    #[inline]
    pub fn try_consume_with_epoch(&mut self, el: &mut T) -> Result<(usize, u64), ReadError> {
        self.try_init_broadcast();
        let slot_pos = self.pos;
        let slot_ver = self.expected_version;
        self.queue.consume(el, slot_pos, slot_ver)?;
        self.acquire_next_slot();
        Ok((slot_pos, slot_ver))
    }

    /// Nonblocking collaborative consume that claims a slot on the shared
    /// cursor only once it is ready, avoiding head-of-line blocking when
    /// workers run variable-duration or slow jobs.
    #[inline]
    pub fn try_consume_collaborative_lazy(&mut self, el: &mut T) -> Result<(), ReadError> {
        self.try_consume_with_epoch_collaborative_lazy(el).map(|_| ())
    }

    #[cold]
    #[inline(never)]
    fn handle_collaborative_sped_past(&self, cursor: &AtomicUsize, seq: usize) -> Option<usize> {
        // Reload before treating this as a group overrun: another worker may
        // have already claimed `seq` while we were stalled.
        let current = cursor.load(Ordering::Relaxed);
        if current != seq {
            return Some(current);
        }
        let target = self.queue.count().saturating_sub(self.queue.len()).max(seq + 1);
        let prev = cursor.fetch_max(target, Ordering::Relaxed);
        if prev != seq {
            return Some(prev.max(target));
        }
        None
    }

    #[cold]
    #[inline(never)]
    fn handle_collaborative_seqlock_overrun(&mut self) -> ReadError {
        self.recover_collaborative_lazy();
        ReadError::SpedPast
    }

    /// Like `try_consume_collaborative_lazy` but also returns
    /// `(slot_pos, slot_version)` for the consumed slot.
    #[inline]
    pub fn try_consume_with_epoch_collaborative_lazy(
        &mut self,
        el: &mut T,
    ) -> Result<(usize, u64), ReadError> {
        self.try_init_collaborative_lazy();
        if self.exclusive_cursor {
            return self.try_consume_with_epoch(el);
        }
        assert_eq!(
            self.pos,
            usize::MAX,
            "cannot mix eager and lazy collaborative reads on the same consumer"
        );
        let cursor = unsafe { &*self.cursor };
        let mask = self.mask;
        let shift = self.shift;
        let mut seq = cursor.load(Ordering::Relaxed);

        loop {
            let pos = seq & mask;
            let expected_ver = ((seq >> shift) * 2 + 2) as u64;
            let slot = self.queue.load(pos);
            let ver = slot.version.load(Ordering::Acquire);

            if ver < expected_ver {
                return Err(ReadError::Empty);
            }

            if ver > expected_ver {
                if let Some(next_seq) = self.handle_collaborative_sped_past(cursor, seq) {
                    seq = next_seq;
                    continue;
                }
                return Err(ReadError::SpedPast);
            }

            match cursor.compare_exchange_weak(seq, seq + 1, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => {
                    return match slot.read_validated(el, expected_ver) {
                        Ok(()) => Ok((pos, expected_ver)),
                        Err(_) => Err(self.handle_collaborative_seqlock_overrun()),
                    };
                }
                Err(actual) => seq = actual,
            }
        }
    }

    #[inline]
    pub fn slot_version(&self, slot_pos: usize) -> u64 {
        self.queue.load(slot_pos).version.load(Ordering::Acquire)
    }

    /// Blocking consume
    #[inline]
    pub fn blocking_consume(&mut self, el: &mut T) {
        loop {
            match self.try_consume(el) {
                Ok(()) => {
                    return;
                }
                Err(ReadError::Empty) => {
                    #[cfg(target_arch = "x86_64")]
                    unsafe {
                        std::arch::x86_64::_mm_pause();
                    };
                }
                Err(ReadError::SpedPast) => {
                    self.reset();
                }
            }
        }
    }

    pub fn set_collaborative_group(&mut self, group_label: &'static str) {
        self.label = group_label;
    }

    /// Initializes a `ConsumerBare<T>` in place at `consumer_ptr`.
    ///
    /// # Safety
    ///
    /// `consumer_ptr` must be non-null, properly aligned, and valid for writes
    /// to an uninitialized `ConsumerBare<T>`.
    pub unsafe fn init_header(consumer_ptr: *mut Self, queue: Queue<T>, label: &'static str) {
        unsafe {
            consumer_ptr.write(Self::new(queue, label));
        }
    }

    #[inline]
    pub fn queue_message_count(&self) -> usize {
        (*self.queue).count()
    }

    #[inline]
    fn try_consume_last(&mut self, message: &mut T) -> Result<(), EmptyError> {
        self.try_init_broadcast();
        let last_count = self.queue.last_count();
        if last_count < self.queue.count_at(self.pos, self.expected_version) {
            return Err(EmptyError::Empty);
        }

        self.queue.consume_always(message, self.get_pos(last_count))?;
        self.set_broadcast_pos(last_count + 1);
        Ok(())
    }
}

impl<T> AsMut<Self> for ConsumerBare<T> {
    fn as_mut(&mut self) -> &mut Self {
        self
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Consumer<T: 'static + Copy> {
    bare: ConsumerBare<T>,
    message: T,
    should_log: bool,
    on_lap: Option<fn()>,
}

impl<T: 'static + Copy> Consumer<T> {
    #[allow(clippy::uninit_assumed_init)]
    fn from_bare(bare: ConsumerBare<T>) -> Self {
        Self {
            bare,
            message: unsafe { std::mem::MaybeUninit::uninit().assume_init() },
            should_log: true,
            on_lap: None,
        }
    }

    pub fn new(queue: Queue<T>, label: &'static str) -> Self {
        Self::from_bare(ConsumerBare::new(queue, label))
    }

    #[cfg(test)]
    pub fn new_broadcast_test(queue: Queue<T>) -> Self {
        Self::from_bare(ConsumerBare::new_broadcast_test(queue))
    }

    #[cfg(test)]
    pub fn new_collaborative_test(queue: Queue<T>, label: &'static str) -> Self {
        Self::from_bare(ConsumerBare::new_collaborative_test(queue, label))
    }

    #[cfg(test)]
    pub fn new_collaborative_lazy_test(queue: Queue<T>, label: &'static str) -> Self {
        Self::from_bare(ConsumerBare::new_collaborative_lazy_test(queue, label))
    }

    /// Subscribe without consuming; see [`ConsumerBare::subscribe_broadcast`].
    #[inline]
    pub fn subscribe_broadcast(&mut self) {
        self.bare.subscribe_broadcast();
    }

    /// See [`ConsumerBare::set_start`].
    pub fn set_start(&mut self, start: StartPosition) {
        self.bare.set_start(start);
    }

    /// Replaces the default diagnostic when `consume`,
    /// `consume_collaborative`, or `consume_collaborative_lazy` encounters
    /// [`ReadError::SpedPast`]. The callback runs once per recovery, even with
    /// logging disabled. Reads that return the error to the caller leave
    /// reporting and recovery to the caller.
    pub fn set_on_lap(&mut self, on_lap: fn()) {
        self.on_lap = Some(on_lap);
    }

    /// Maybe consume one message in a queue with error recovery,
    /// and return whether one was read
    #[inline]
    pub fn consume<F>(&mut self, mut f: F) -> bool
    where
        F: FnMut(&mut T),
    {
        loop {
            match self.bare.try_consume(&mut self.message) {
                Ok(()) => {
                    f(&mut self.message);
                    return true;
                }
                Err(ReadError::SpedPast) => {
                    self.recover_broadcast();
                }
                Err(ReadError::Empty) => return false,
            }
        }
    }

    #[inline]
    pub fn consume_last<F>(&mut self, mut f: F) -> bool
    where
        F: FnMut(&mut T),
    {
        match self.bare.try_consume_last(&mut self.message) {
            Ok(()) => {
                f(&mut self.message);
                true
            }
            Err(EmptyError::Empty) => false,
        }
    }

    #[inline(never)]
    fn recover_broadcast(&mut self) {
        if let Some(on_lap) = self.on_lap {
            on_lap();
        } else if self.should_log {
            safe_panic!(
                "Consumer<{}> got sped past. Lost {} messages",
                std::any::type_name::<T>(),
                self.bare.queue.len()
            );
        }
        self.bare.reset();
    }

    #[cold]
    #[inline(never)]
    fn report_collaborative_lap(&self) {
        if let Some(on_lap) = self.on_lap {
            on_lap();
        } else if self.should_log {
            safe_panic!("Consumer<{}> collaborative got sped past.", std::any::type_name::<T>());
        }
    }

    #[inline]
    pub fn consume_collaborative<F>(&mut self, mut f: F) -> bool
    where
        F: FnMut(&mut T),
    {
        self.bare.try_init_collaborative();

        match self
            .bare
            .queue
            .load(self.bare.pos)
            .read_with_version(&mut self.message, self.bare.expected_version)
        {
            Ok(()) => {
                f(&mut self.message);
                self.bare.acquire_next_slot();
                true
            }
            Err(ReadError::Empty) => false,
            Err(ReadError::SpedPast) => {
                self.report_collaborative_lap();
                self.bare.acquire_earliest_available_slot();
                false
            }
        }
    }

    /// Like [`Self::consume_collaborative`], but claims a slot on the shared
    /// cursor only once it is ready instead of pre-claiming future slots.
    /// Do not mix eager and lazy collaborative reads on the same consumer or
    /// group.
    #[inline]
    pub fn consume_collaborative_lazy<F>(&mut self, mut f: F) -> bool
    where
        F: FnMut(&mut T),
    {
        match self.bare.try_consume_collaborative_lazy(&mut self.message) {
            Ok(()) => {
                f(&mut self.message);
                true
            }
            Err(ReadError::Empty) => false,
            Err(ReadError::SpedPast) => {
                self.report_collaborative_lap();
                if self.bare.exclusive_cursor {
                    self.bare.acquire_earliest_available_slot();
                }
                false
            }
        }
    }

    /// Consumes one message, returning `(&message, slot_pos, slot_ver)`.
    #[inline]
    pub fn try_consume_with_epoch(&mut self) -> Result<(&T, usize, u64), ReadError> {
        let (pos, ver) = self.bare.try_consume_with_epoch(&mut self.message)?;
        Ok((&self.message, pos, ver))
    }

    #[inline]
    pub fn try_consume_with_epoch_collaborative(&mut self) -> Result<(&T, usize, u64), ReadError> {
        self.bare.try_init_collaborative();
        let slot_pos = self.bare.pos;
        let slot_ver = self.bare.expected_version;
        self.bare.queue.consume(&mut self.message, slot_pos, slot_ver)?;
        self.bare.acquire_next_slot();
        Ok((&self.message, slot_pos, slot_ver))
    }

    /// Like [`Self::try_consume_with_epoch_collaborative`], but claims a slot
    /// only once it is ready instead of pre-claiming future slots.
    #[inline]
    pub fn try_consume_with_epoch_collaborative_lazy(
        &mut self,
    ) -> Result<(&T, usize, u64), ReadError> {
        let (slot_pos, slot_ver) =
            self.bare.try_consume_with_epoch_collaborative_lazy(&mut self.message)?;
        Ok((&self.message, slot_pos, slot_ver))
    }

    #[inline]
    pub fn slot_version(&self, slot_pos: usize) -> u64 {
        self.bare.slot_version(slot_pos)
    }

    /// See [`ConsumerBare::reset`].
    #[inline]
    pub fn reset(&mut self) {
        self.bare.reset();
    }

    #[deprecated(note = "renamed to `reset`")]
    #[inline]
    pub fn recover_after_error(&mut self) {
        self.reset();
    }

    /// See [`ConsumerBare::resync`].
    #[inline]
    pub fn resync(&mut self) -> Option<usize> {
        self.bare.resync()
    }

    #[inline]
    pub fn recover_collaborative_after_error(&mut self) {
        self.bare.acquire_earliest_available_slot();
    }

    #[inline]
    pub fn recover_collaborative_lazy_after_error(&mut self) {
        self.bare.recover_collaborative_lazy();
    }

    #[inline]
    pub fn without_log(self) -> Self {
        Self { should_log: false, ..self }
    }

    #[inline]
    pub fn queue_message_count(&self) -> usize {
        self.bare.queue_message_count()
    }

    pub fn set_logging(&mut self, arg: bool) {
        self.should_log = arg;
    }

    pub fn set_collaborative_group(&mut self, group_label: &'static str) {
        self.bare.set_collaborative_group(group_label);
    }
}

#[cfg(test)]
mod tests_basic;

#[cfg(test)]
mod tests_collaborative;
