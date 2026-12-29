//! Segment inspection: PID info, poison detection, backing file size, queue
//! stats.

use std::{
    collections::HashMap,
    fs::File,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

pub use flux_communication::is_pid_alive;
use flux_communication::{ShmemKind, array::ArrayHeader, queue::QueueHeader};
use flux_timing::Nanos;
use shared_memory::ShmemConf;

use super::DiscoveredEntry;
/// Metadata about an attached process, gathered from `/proc`.
#[derive(Clone, Debug)]
pub struct PidInfo {
    pub pid: u32,
    pub alive: bool,
    pub name: String,
    pub cmdline: String,
    pub start_time: String,
}

impl PidInfo {
    /// Gather process metadata for a single PID from `/proc`.
    pub fn gather(pid: u32) -> Self {
        let alive = is_pid_alive(pid);
        if !alive {
            return Self {
                pid,
                alive: false,
                name: String::new(),
                cmdline: String::new(),
                start_time: String::new(),
            };
        }

        let name = std::fs::read_to_string(format!("/proc/{pid}/comm"))
            .map(|s| s.trim().to_string())
            .unwrap_or_default();

        let cmdline = std::fs::read(format!("/proc/{pid}/cmdline"))
            .map(|bytes| {
                bytes
                    .split(|&b| b == 0)
                    .filter(|s| !s.is_empty())
                    .map(|s| String::from_utf8_lossy(s).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default();

        let start_time = Self::read_start_time(pid).unwrap_or_default();

        Self { pid, alive, name, cmdline, start_time }
    }

    /// Gather process metadata for all given PIDs.
    pub fn for_pids(pids: &[u32]) -> Vec<Self> {
        pids.iter().map(|&pid| Self::gather(pid)).collect()
    }

    /// Read `AT_CLKTCK` from /proc/self/auxv (ELF auxiliary vector).
    /// Falls back to 100 if the file can't be read.  Cached after the first
    /// call since the value never changes.
    fn clock_ticks_per_sec() -> u64 {
        static CACHE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        *CACHE.get_or_init(|| {
            const AT_CLKTCK: u64 = 17;
            let Ok(data) = std::fs::read("/proc/self/auxv") else {
                return 100;
            };
            for chunk in data.chunks_exact(16) {
                let a_type = u64::from_ne_bytes(chunk[..8].try_into().unwrap());
                if a_type == 0 {
                    break;
                }
                if a_type == AT_CLKTCK {
                    return u64::from_ne_bytes(chunk[8..16].try_into().unwrap());
                }
            }
            100
        })
    }

    fn read_start_time(pid: u32) -> Option<String> {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let after_comm = stat.rsplit_once(')')?.1;
        let fields: Vec<&str> = after_comm.split_whitespace().collect();
        let starttime_ticks: u64 = fields.get(19)?.parse().ok()?;
        let ticks_per_sec = Self::clock_ticks_per_sec();

        let proc_stat = std::fs::read_to_string("/proc/stat").ok()?;
        let btime_line = proc_stat.lines().find(|l| l.starts_with("btime "))?;
        let btime_secs: u64 = btime_line.split_whitespace().nth(1)?.parse().ok()?;

        let start_secs = btime_secs + starttime_ticks / ticks_per_sec;
        Some(Nanos::from_secs(start_secs).with_fmt_utc("%Y-%m-%dT%H:%M:%SZ"))
    }
}
/// Summary of poisoned (stuck mid-write) seqlock slots in a shared memory
/// segment.
#[derive(Clone, Debug)]
pub struct PoisonInfo {
    pub n_poisoned: usize,
    pub first_slot: usize,
    pub total_slots: usize,
}

impl PoisonInfo {
    /// Scan a segment's seqlock buffer for poisoned slots.
    ///
    /// Works for both `Queue` and `SeqlockArray` — both use the same pattern:
    /// a `repr(C, align(64))` header followed by `Seqlock<T>` slots where the
    /// first 8 bytes of each slot are the `AtomicU64` version.
    pub fn check(entry: &DiscoveredEntry) -> Option<Self> {
        let os_id = os_id_from_entry(entry)?;
        let file = File::open(entry.backing_path()?).ok()?;
        match entry.kind {
            ShmemKind::Queue => Self::check_queue(&os_id, &file),
            ShmemKind::SeqlockArray => Self::check_array(&os_id, &file),
            _ => None,
        }
    }

    /// Quick O(1) poison check that only inspects the slot at the current write
    /// position. Returns Some(true) if poison detected, Some(false) if no
    /// poison, None if unable to check.
    ///
    /// Uses the cached `backing_path` to derive the OS shmem id, avoiding a
    /// flink file read and the `shared_memory` crate's 5×50 ms retry loop.
    pub fn check_quick(entry: &DiscoveredEntry) -> Option<bool> {
        let os_id = os_id_from_entry(entry)?;
        match entry.kind {
            ShmemKind::Queue => Self::check_queue_quick(&os_id),
            ShmemKind::SeqlockArray => Self::check_array_quick(&os_id),
            _ => None,
        }
    }

    fn check_queue(os_id: &str, file: &File) -> Option<Self> {
        const HEADER_SIZE: usize = std::mem::size_of::<QueueHeader>();

        let shmem = ShmemConf::new().os_id(os_id).open().ok()?;
        let base = shmem.as_ptr();
        let shmem_len = shmem.len();

        if shmem_len < HEADER_SIZE {
            return None;
        }

        #[allow(clippy::cast_ptr_alignment)]
        let header = unsafe { &*(base as *const QueueHeader) };
        if !header.is_initialized() || header.elsize == 0 {
            return None;
        }

        let n_slots = header.mask.checked_add(1)?;
        let elsize = header.elsize;

        if n_slots.checked_mul(elsize)?.checked_add(HEADER_SIZE)? > shmem_len {
            return None;
        }

        Self::scan_seqlock_slots(file, HEADER_SIZE as u64, n_slots, elsize)
    }

    fn check_array(os_id: &str, file: &File) -> Option<Self> {
        const HEADER_SIZE: usize = std::mem::size_of::<ArrayHeader>();

        let shmem = ShmemConf::new().os_id(os_id).open().ok()?;
        let base = shmem.as_ptr();
        let shmem_len = shmem.len();

        if shmem_len < std::mem::size_of::<ArrayHeader>() {
            return None;
        }

        #[allow(clippy::cast_ptr_alignment)]
        let header = unsafe { &*(base as *const ArrayHeader) };
        if !header.is_initialized() || header.elsize == 0 {
            return None;
        }

        let n_slots = header.bufsize;
        let elsize = header.elsize;

        if n_slots.checked_mul(elsize)?.checked_add(HEADER_SIZE)? > shmem_len {
            return None;
        }

        Self::scan_seqlock_slots(file, HEADER_SIZE as u64, n_slots, elsize)
    }

    fn check_queue_quick(os_id: &str) -> Option<bool> {
        const HEADER_SIZE: usize = std::mem::size_of::<QueueHeader>();

        let shmem = ShmemConf::new().os_id(os_id).open().ok()?;
        let base = shmem.as_ptr();
        let shmem_len = shmem.len();

        if shmem_len < HEADER_SIZE {
            return None;
        }

        #[allow(clippy::cast_ptr_alignment)]
        let header = unsafe { &*(base as *const QueueHeader) };
        if !header.is_initialized() || header.elsize == 0 {
            return None;
        }

        let elsize = header.elsize;
        let count = header.count.load(Ordering::Acquire);

        // Calculate the write position (last written slot)
        let write_pos = count & header.mask;

        if HEADER_SIZE + write_pos * elsize + std::mem::size_of::<AtomicU64>() > shmem_len {
            return None;
        }

        // Check only the slot at the write position
        #[allow(clippy::cast_ptr_alignment)]
        let slot_ptr = unsafe { base.add(HEADER_SIZE + write_pos * elsize) } as *const AtomicU64;
        let version1 = unsafe { &*slot_ptr }.load(Ordering::Acquire);

        if version1 & 1 == 0 {
            return Some(false); // Even version, not poisoned
        }

        // Yield and check again to confirm poison
        std::thread::yield_now();
        let version2 = unsafe { &*slot_ptr }.load(Ordering::Acquire);

        Some(version2 & 1 != 0) // Still odd = poisoned
    }

    fn check_array_quick(os_id: &str) -> Option<bool> {
        const HEADER_SIZE: usize = std::mem::size_of::<ArrayHeader>();

        let shmem = ShmemConf::new().os_id(os_id).open().ok()?;
        let base = shmem.as_ptr();
        let shmem_len = shmem.len();

        if shmem_len < std::mem::size_of::<ArrayHeader>() {
            return None;
        }

        #[allow(clippy::cast_ptr_alignment)]
        let header = unsafe { &*(base as *const ArrayHeader) };
        if !header.is_initialized() || header.elsize == 0 {
            return None;
        }

        // For arrays we don't have a write position — check the first slot
        // as a heuristic.
        if HEADER_SIZE + std::mem::size_of::<AtomicU64>() > shmem_len {
            return None;
        }

        // Check the first slot
        #[allow(clippy::cast_ptr_alignment)]
        let slot_ptr = unsafe { base.add(HEADER_SIZE) } as *const AtomicU64;
        let version1 = unsafe { &*slot_ptr }.load(Ordering::Acquire);

        if version1 & 1 == 0 {
            return Some(false); // Even version, not poisoned
        }

        // Yield and check again to confirm poison
        std::thread::yield_now();
        let version2 = unsafe { &*slot_ptr }.load(Ordering::Acquire);

        Some(version2 & 1 != 0) // Still odd = poisoned
    }

    /// Walk `n_slots` seqlock slots starting at `buf_offset` with stride
    /// `elsize`, reading the version at offset 0 of each slot.
    ///
    /// Two snapshot reads separated by a yield — if a slot's version is odd in
    /// both reads it's stuck (poisoned).
    ///
    /// Reads via `pread` so sparse tmpfs holes in `/dev/shm` do not fault in
    /// physical pages.
    fn scan_seqlock_slots(
        file: &File,
        buf_offset: u64,
        n_slots: usize,
        elsize: usize,
    ) -> Option<Self> {
        const VER_SIZE: usize = std::mem::size_of::<u64>();
        const CHUNK_BYTES: usize = 64 * 1024;

        if elsize < VER_SIZE || n_slots == 0 {
            return None;
        }

        let read_version = |slot: usize| -> Option<u64> {
            let rel = (slot as u64).checked_mul(elsize as u64)?;
            let off = buf_offset.checked_add(rel)?;
            let mut buf = [0u8; VER_SIZE];
            file.read_exact_at(&mut buf, off).ok()?;
            Some(u64::from_ne_bytes(buf))
        };

        let mut odd_slots: Vec<usize> = Vec::new();
        if elsize <= 4096 {
            let slots_per_chunk = (CHUNK_BYTES / elsize).max(1);
            let mut chunk = vec![0u8; slots_per_chunk * elsize];
            let mut base_slot = 0;
            while base_slot < n_slots {
                let count = slots_per_chunk.min(n_slots - base_slot);
                let byte_len = count * elsize;
                let Some(rel) = (base_slot as u64).checked_mul(elsize as u64) else {
                    break;
                };
                let Some(off) = buf_offset.checked_add(rel) else {
                    break;
                };
                if file.read_exact_at(&mut chunk[..byte_len], off).is_err() {
                    break;
                }
                for k in 0..count {
                    let off = k * elsize;
                    let v = u64::from_ne_bytes(chunk[off..off + VER_SIZE].try_into().unwrap());
                    if v & 1 != 0 {
                        odd_slots.push(base_slot + k);
                    }
                }
                base_slot += count;
            }
        } else {
            for i in 0..n_slots {
                let Some(v) = read_version(i) else {
                    break;
                };
                if v & 1 != 0 {
                    odd_slots.push(i);
                }
            }
        }

        if odd_slots.is_empty() {
            return None;
        }

        std::thread::yield_now();

        let mut first_slot = None;
        let mut n_poisoned = 0;
        for &i in &odd_slots {
            if read_version(i).is_some_and(|v| v & 1 != 0) {
                n_poisoned += 1;
                if first_slot.is_none() {
                    first_slot = Some(i);
                }
            }
        }

        if n_poisoned > 0 {
            Some(Self { n_poisoned, first_slot: first_slot.unwrap(), total_slots: n_slots })
        } else {
            None
        }
    }
}
/// Return the size (in bytes) of the shared memory backing file.
pub fn backing_file_size(flink: &str) -> Option<u64> {
    let shmem = ShmemConf::new().flink(flink).open().ok()?;
    Some(shmem.len() as u64)
}

/// Read the OS shared-memory ID (first line of the flink file).
pub fn read_shmem_os_id(flink: &str) -> Option<String> {
    std::fs::read_to_string(flink).ok().map(|s| s.trim().to_string())
}

/// Map a flink's OS ID to the `/dev/shm/` path that appears in
/// `/proc/<pid>/fd/`.
///
/// The flink file stores the `shm_open` name (e.g. `/shmem_ABC123`); the
/// kernel exposes the backing file as `/dev/shm/shmem_ABC123`.
pub fn resolve_backing_path(flink: &str) -> Option<PathBuf> {
    let os_id = read_shmem_os_id(flink)?;
    let raw = if os_id.starts_with('/') {
        format!("/dev/shm{os_id}")
    } else {
        format!("/dev/shm/{os_id}")
    };
    Some(std::fs::canonicalize(&raw).unwrap_or_else(|_| PathBuf::from(raw)))
}

/// Single pass over `/proc/*/fd/` → map from backing-file path to PIDs.
///
/// Only entries under `/dev/shm/` are collected, so non-shmem fds are
/// skipped cheaply by checking the readlink target prefix.
pub fn scan_proc_fds() -> HashMap<PathBuf, Vec<u32>> {
    let mut map: HashMap<PathBuf, Vec<u32>> = HashMap::new();

    let Ok(proc_iter) = std::fs::read_dir("/proc") else {
        return map;
    };

    for proc_entry in proc_iter.flatten() {
        let fname = proc_entry.file_name();
        let Some(pid) = fname.to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };

        let fd_dir = format!("/proc/{pid}/fd");
        let Ok(fd_iter) = std::fs::read_dir(&fd_dir) else {
            continue;
        };

        for fd_entry in fd_iter.flatten() {
            if let Ok(target) = std::fs::read_link(fd_entry.path()) {
                if target.starts_with("/dev/shm/") {
                    map.entry(target).or_default().push(pid);
                }
            }
        }
    }

    // Sort + dedup each pid list for deterministic output.
    for pids in map.values_mut() {
        pids.sort_unstable();
        pids.dedup();
    }

    map
}
/// Derive the `shm_open` OS id from a `DiscoveredEntry`'s cached backing path.
///
/// The backing path is `/dev/shm/<id>` so the OS id is `/<id>` (the path
/// relative to `/dev/shm`).  Falls back to reading the flink file if no
/// cached path is available.
fn os_id_from_entry(entry: &DiscoveredEntry) -> Option<String> {
    entry.backing_path.as_ref().map_or_else(
        || read_shmem_os_id(&entry.flink),
        |bp| bp.strip_prefix("/dev/shm").ok().map(|rel| format!("/{}", rel.display())),
    )
}

impl DiscoveredEntry {
    /// Resolve the `/dev/shm/` backing path for this entry's flink.
    pub fn backing_path(&self) -> Option<PathBuf> {
        self.backing_path.clone().or_else(|| resolve_backing_path(&self.flink))
    }

    /// Look up PIDs attached to this entry using a pre-built proc-fd map.
    pub fn pids(&self, proc_map: &HashMap<PathBuf, Vec<u32>>) -> Vec<u32> {
        self.backing_path().and_then(|backing| proc_map.get(&backing)).cloned().unwrap_or_default()
    }
}
/// Queue statistics read from shared memory.
#[derive(Clone, Debug)]
pub struct QueueStats {
    pub writes: usize,
    pub fill: usize,
    pub capacity: usize,
}

impl QueueStats {
    /// Read queue statistics from shared memory without leaking.
    pub fn read(flink: &str) -> Option<Self> {
        let shmem = ShmemConf::new().flink(flink).open().ok()?;
        if shmem.len() < std::mem::size_of::<QueueHeader>() {
            return None;
        }

        #[allow(clippy::cast_ptr_alignment)]
        let header = unsafe { &*(shmem.as_ptr() as *const QueueHeader) };
        if !header.is_initialized() {
            return None;
        }
        let writes = header.count.load(Ordering::Relaxed);
        let mask = header.mask;
        let capacity = mask + 1;
        let fill = writes & mask;
        Some(Self { writes, fill, capacity })
    }
}

/// A consumer group's label and cursor position, read from shared memory.
#[derive(Clone, Debug)]
pub struct ConsumerGroupInfo {
    pub label: String,
    pub cursor: usize,
    /// Consumption rate (messages per second), computed from cursor deltas over
    /// time. Populated by the TUI tick loop, not by the initial read.
    pub msgs_per_sec: Option<f64>,
}

/// Read consumer groups from a queue's shared memory header.
///
/// Opens the shmem backing the given flink, reads all active group slots
/// from the `QueueHeader`, and returns owned `ConsumerGroupInfo` values.
/// Returns an empty `Vec` if the segment cannot be opened or is not an
/// initialized queue.
pub fn read_consumer_groups(flink: &str) -> Vec<ConsumerGroupInfo> {
    let Ok(shmem) = ShmemConf::new().flink(flink).open() else {
        return Vec::new();
    };
    if shmem.len() < std::mem::size_of::<QueueHeader>() {
        return Vec::new();
    }
    #[allow(clippy::cast_ptr_alignment)]
    let header = unsafe { &*(shmem.as_ptr() as *const QueueHeader) };
    if !header.is_initialized() {
        return Vec::new();
    }
    header
        .active_groups()
        .into_iter()
        .map(|(label, cursor)| ConsumerGroupInfo {
            label: label.to_owned(),
            cursor,
            msgs_per_sec: None,
        })
        .collect()
}
/// Format a byte count as a human-readable string using binary units (KiB, MiB,
/// GiB).
pub fn format_bytes(bytes: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;

    if bytes >= GIB {
        format!("{:.1} GiB", bytes as f64 / GIB as f64)
    } else if bytes >= MIB {
        format!("{:.1} MiB", bytes as f64 / MIB as f64)
    } else if bytes >= KIB {
        format!("{:.1} KiB", bytes as f64 / KIB as f64)
    } else {
        format!("{bytes} B")
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use super::*;

    #[test]
    fn poison_check_finds_late_slot_without_faulting_sparse_pages() {
        const HEADER_SIZE: usize = std::mem::size_of::<QueueHeader>();

        // 16 MiB each; element sizes cover the chunked and per-slot reads.
        for (elsize, n_slots, poisoned_slot) in
            [(64usize, 1usize << 18, (1usize << 18) - 3), (8192, 2048, 2045)]
        {
            let tmp = tempfile::tempdir().unwrap();
            let flink = tmp.path().join("SparseQueue");
            // Owns the segment: dropping it unlinks the backing file.
            let shmem = ShmemConf::new()
                .size(HEADER_SIZE + n_slots * elsize)
                .flink(&flink)
                .create()
                .unwrap();
            let base = shmem.as_ptr();
            #[allow(clippy::cast_ptr_alignment)]
            unsafe {
                let header = &mut *base.cast::<QueueHeader>();
                header.elsize = elsize;
                header.mask = n_slots - 1;
                // `is_initialized` is private, at byte 1.
                *base.add(1) = 1;
                let version = base.add(HEADER_SIZE + poisoned_slot * elsize).cast::<AtomicU64>();
                (*version).store(3, Ordering::Release);
            }

            let entry = DiscoveredEntry {
                kind: ShmemKind::Queue,
                app_name: "test".to_owned(),
                type_name: "Test".to_owned(),
                flink: flink.to_string_lossy().into_owned(),
                elem_size: elsize,
                capacity: n_slots,
                queue_writes: None,
                queue_fill: None,
                backing_path: resolve_backing_path(flink.to_str().unwrap()),
                backing_size: shmem.len(),
                poison_quick: None,
            };
            let blocks = || std::fs::metadata(entry.backing_path().unwrap()).unwrap().blocks();

            let blocks_before = blocks();
            let info = PoisonInfo::check(&entry).expect("should detect poisoned slot");
            assert_eq!(
                (info.n_poisoned, info.first_slot, info.total_slots),
                (1, poisoned_slot, n_slots)
            );
            assert_eq!(blocks(), blocks_before, "scan allocated sparse pages (elsize {elsize})");
        }
    }
}
