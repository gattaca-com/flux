use std::{
    alloc::{self, Layout},
    cell::UnsafeCell,
    mem::size_of_val,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Debug, Clone, Copy, type_hash_derive::TypeHash)]
pub struct DCacheRef {
    pub offset: usize,
    pub len: usize,
}

impl DCacheRef {
    pub const NONE: Self = Self { offset: 0, len: 0 };

    #[inline]
    pub fn is_none(self) -> bool {
        self.len == 0
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DCacheError {
    #[error("data length {0} exceeds capacity {1}")]
    DataLenExceedsCapacity(usize, usize),
    #[error("output buffer {0} too small for {1} bytes")]
    BufferTooSmall(usize, usize),
    #[error("Invalid offset {0} for a reserved slot of length {1}")]
    InvalidWriteIntoOffset(usize, usize),
    #[error("producer overrun consumer during payload read")]
    SpedPast,
    #[error("reserving zero")]
    ReserveZero,
}

/// Ring buffer data storage inspired by Firedancer's `dcache`. Provides
/// synchronised multi-producer allocation and leaves read-write ordering and
/// epoch tracking to the caller.
///
/// Intended use: the caller exchanges [`DCacheRef`]s through an external
/// ordered channel (e.g. a spine queue) and the channel's Release/Acquire
/// pair is the synchronisation point for the payload bytes stored here.
///
/// Epoch tracking should be done via the spine queue seqlock:
/// use `try_consume_with_epoch` + `slot_version` on the consumer side.
#[repr(C, align(64))]
pub struct DCache {
    reserved: AtomicUsize,
    /// Maximum payload length accepted by `reserve` (`0` = full `capacity()`).
    max_entry_len: AtomicUsize,
    _pad: [u8; CACHELINE - 2 * size_of::<AtomicUsize>()],
    data: UnsafeCell<[u8]>,
}

unsafe impl Send for DCache {}
unsafe impl Sync for DCache {}

const CACHELINE: usize = 64;

impl DCache {
    /// Minimum dcache capacity so that `queue_depth` live entries plus one
    /// in-flight entry being written before its queue slot advances — including
    /// up to one wrap-skip gap of `aligned_mtu - 64` bytes — never overlap.
    pub fn required_capacity(queue_depth: usize, mtu: usize) -> usize {
        let aligned_mtu =
            mtu.checked_next_multiple_of(CACHELINE).expect("dcache mtu alignment overflow");
        queue_depth
            .checked_add(2)
            .and_then(|slots| slots.checked_mul(aligned_mtu))
            .expect("dcache required_capacity overflow")
    }

    #[allow(clippy::cast_ptr_alignment)]
    pub fn from_ptr(ptr: *mut u8, n: usize) -> *const Self {
        assert!(n.is_power_of_two() && n.is_multiple_of(CACHELINE));
        std::ptr::slice_from_raw_parts_mut(ptr, n) as *const Self
    }

    /// Interprets a pre-mapped cacheline-aligned buffer of `64 + n` bytes as a
    /// [`DCache`] and records `mtu` as the maximum accepted entry length.
    ///
    /// # Safety
    ///
    /// `ptr` must be non-null, 64-byte aligned, and valid for atomic reads and
    /// writes across `64 + n` bytes for the lifetime of any resulting
    /// [`DCache`] reference.
    #[allow(clippy::cast_ptr_alignment)]
    pub unsafe fn from_ptr_with_mtu(ptr: *mut u8, n: usize, mtu: usize) -> *const Self {
        assert!(!ptr.is_null() && (ptr as usize).is_multiple_of(CACHELINE));
        assert!(mtu > 0 && mtu <= n, "mtu ({mtu}) must be in 1..={n}");
        let dc = Self::from_ptr(ptr, n);
        unsafe { (*dc).max_entry_len.store(mtu, Ordering::Release) };
        dc
    }

    pub fn new(n: usize) -> Arc<Self> {
        assert!(n.is_power_of_two() && n.is_multiple_of(CACHELINE));
        let layout = Layout::from_size_align(CACHELINE + n, CACHELINE).unwrap();
        unsafe {
            let ptr = alloc::alloc_zeroed(layout);
            if ptr.is_null() {
                alloc::handle_alloc_error(layout);
            }
            #[allow(clippy::cast_ptr_alignment)]
            Arc::from(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, n) as *mut Self))
        }
    }

    /// Allocates a [`DCache`] of `n` bytes that rejects reservations larger
    /// than `mtu` bytes.
    pub fn new_with_mtu(n: usize, mtu: usize) -> Arc<Self> {
        assert!(mtu > 0 && mtu <= n, "mtu ({mtu}) must be in 1..={n}");
        let dc = Self::new(n);
        dc.max_entry_len.store(mtu, Ordering::Release);
        dc
    }

    /// Maximum single-entry payload length accepted by [`Self::reserve`].
    #[inline]
    pub fn max_entry_len(&self) -> usize {
        let cap = self.capacity();
        let limit = self.max_entry_len.load(Ordering::Acquire);
        if limit == 0 || limit > cap { cap } else { limit }
    }

    /// Sets `max_entry_len` from `0` (legacy unset mapping) to `mtu`, returning
    /// the resulting stored value.
    #[inline]
    pub fn init_max_entry_len_if_unset(&self, mtu: usize) -> usize {
        assert!(
            mtu > 0 && mtu <= self.capacity(),
            "mtu ({mtu}) must be in 1..={}",
            self.capacity()
        );
        match self.max_entry_len.compare_exchange(0, mtu, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => mtu,
            Err(existing) => existing,
        }
    }

    #[inline]
    pub fn write<F>(&self, len: usize, f: F) -> Result<DCacheRef, DCacheError>
    where
        F: FnOnce(&mut [u8]),
    {
        let r = self.reserve(len)?;
        self.write_into(r, 0, f)?;
        Ok(r)
    }

    /// Reserves a slot of `len` bytes and returns a [`DCacheRef`].
    #[inline]
    pub fn reserve(&self, len: usize) -> Result<DCacheRef, DCacheError> {
        if len == 0 {
            return Err(DCacheError::ReserveZero);
        }

        let n = self.capacity();
        let max_len = self.max_entry_len();
        if len > max_len {
            return Err(DCacheError::DataLenExceedsCapacity(len, max_len));
        }

        let slot_size = Self::next_multiple_of_64(len);

        loop {
            let curr = self.reserved.load(Ordering::Relaxed);
            let from_ix = curr & (n - 1);
            let (actual, next) = if from_ix + len > n {
                let aligned = (curr | (n - 1)) + 1;
                (aligned, aligned + slot_size)
            } else {
                (curr, curr + slot_size)
            };
            if self
                .reserved
                .compare_exchange_weak(curr, next, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                return Ok(DCacheRef { offset: actual, len });
            }
        }
    }

    /// Calls `f` with a mutable view of `r`'s data region starting at `offset`.
    #[inline]
    pub fn write_into<F, R>(&self, r: DCacheRef, offset: usize, f: F) -> Result<R, DCacheError>
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        if offset > r.len {
            return Err(DCacheError::InvalidWriteIntoOffset(offset, r.len));
        }
        let (base, offset_ix) = self.deref(r)?;
        let buf =
            unsafe { std::slice::from_raw_parts_mut(base.add(offset_ix + offset), r.len - offset) };
        Ok(f(buf))
    }

    #[inline]
    pub fn read(&self, r: DCacheRef, buf: &mut [u8]) -> Result<(), DCacheError> {
        if r.len > buf.len() {
            return Err(DCacheError::BufferTooSmall(buf.len(), r.len));
        }
        let (base, offset_ix) = self.deref(r)?;
        unsafe { std::ptr::copy_nonoverlapping(base.add(offset_ix), buf.as_mut_ptr(), r.len) };
        Ok(())
    }

    /// Copies `r` into `buf` and verifies via [`Self::reserved`] both before
    /// and after the copy that no subsequent reservation lapped `r`'s region.
    #[inline]
    pub fn read_checked(&self, r: DCacheRef, buf: &mut [u8]) -> Result<(), DCacheError> {
        if r.len > buf.len() {
            return Err(DCacheError::BufferTooSmall(buf.len(), r.len));
        }
        let (base, offset_ix) = self.deref(r)?;
        let cap = self.capacity();
        if self.reserved.load(Ordering::Acquire).wrapping_sub(r.offset) > cap {
            return Err(DCacheError::SpedPast);
        }
        unsafe { std::ptr::copy_nonoverlapping(base.add(offset_ix), buf.as_mut_ptr(), r.len) };
        // Order the payload reads strictly before re-checking `reserved`.
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.reserved.load(Ordering::Acquire).wrapping_sub(r.offset) > cap {
            return Err(DCacheError::SpedPast);
        }
        Ok(())
    }

    /// Applies `f` to the payload slice without copying.
    #[inline]
    pub fn map<T, F>(&self, r: DCacheRef, f: F) -> Result<T, DCacheError>
    where
        F: FnOnce(&[u8]) -> T,
    {
        let (base, offset_ix) = self.deref(r)?;
        Ok(unsafe { f(std::slice::from_raw_parts(base.add(offset_ix), r.len)) })
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        size_of_val(&self.data)
    }

    #[inline]
    fn deref(&self, r: DCacheRef) -> Result<(*mut u8, usize), DCacheError> {
        let n = self.capacity();
        let base = self.data.get().cast::<u8>();
        let offset_ix = r.offset & (n - 1);
        if r.len > n - offset_ix {
            return Err(DCacheError::DataLenExceedsCapacity(r.len, n));
        }
        Ok((base, offset_ix))
    }

    #[inline]
    fn next_multiple_of_64(x: usize) -> usize {
        (x + 63) & !63
    }
}

#[derive(Clone, Copy)]
pub struct DCachePtr(*const DCache);

unsafe impl Send for DCachePtr {}
unsafe impl Sync for DCachePtr {}

impl DCachePtr {
    #[allow(clippy::missing_safety_doc)]
    pub unsafe fn from_raw(ptr: *const DCache) -> Self {
        Self(ptr)
    }
}

impl std::ops::Deref for DCachePtr {
    type Target = DCache;

    fn deref(&self) -> &DCache {
        unsafe { &*self.0 }
    }
}

impl std::fmt::Debug for DCachePtr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DCachePtr({:p})", self.0)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::UnsafeCell,
        collections::VecDeque,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        thread,
    };

    use super::*;

    struct TestQueue<T> {
        lock: AtomicBool,
        q: UnsafeCell<VecDeque<T>>,
        writers_done: AtomicUsize,
    }

    unsafe impl<T: Send> Send for TestQueue<T> {}
    unsafe impl<T: Send> Sync for TestQueue<T> {}

    impl<T> TestQueue<T> {
        fn new() -> Self {
            Self {
                lock: AtomicBool::new(false),
                q: UnsafeCell::new(VecDeque::new()),
                writers_done: AtomicUsize::new(0),
            }
        }

        fn lock(&self) {
            while self.lock.swap(true, Ordering::AcqRel) {
                std::hint::spin_loop();
            }
        }

        fn unlock(&self) {
            self.lock.store(false, Ordering::Release);
        }

        fn push(&self, item: T) {
            self.lock();
            unsafe { (*self.q.get()).push_back(item) };
            self.unlock();
        }

        fn writer_done(&self) {
            self.writers_done.fetch_add(1, Ordering::AcqRel);
        }

        fn pop(&self, n_writers: usize) -> Option<T> {
            loop {
                self.lock();
                let item = unsafe { (*self.q.get()).pop_front() };
                self.unlock();
                if item.is_some() {
                    return item;
                }
                if self.writers_done.load(Ordering::Acquire) == n_writers {
                    return None;
                }
                std::hint::spin_loop();
            }
        }
    }

    #[test]
    fn roundtrip() {
        let dc = DCache::new(64);
        let r = dc.write(5, |s| s.copy_from_slice(b"hello")).unwrap();
        let reader = dc;
        let mut buf = [0u8; 5];
        reader.read(r, &mut buf).unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn no_wrap() {
        // First write(10): from_ix=0, fits → offset=0, reserved=64.
        // Second write(80): from_ix=64, 64+80=144>128 → skip to lap 128.
        // offset=128, from_ix=0, data at [0,80).
        let dc = DCache::new(128);
        let reader = dc.clone();
        let _ = dc.write(10, |s| s.fill(0xAA)).unwrap();
        let r = dc.write(80, |s| s.fill(0xBB)).unwrap();
        assert_eq!(r.offset, 128);
        let mut buf = [0u8; 80];
        reader.read(r, &mut buf).unwrap();
        assert!(buf.iter().all(|&b| b == 0xBB));
    }

    #[test]
    fn map_contiguous() {
        let dc = DCache::new(64);
        let r = dc.write(5, |s| s.copy_from_slice(b"hello")).unwrap();
        let reader = dc;
        let got = reader.map(r, <[u8]>::to_vec).unwrap();
        assert_eq!(got, b"hello");
    }

    #[test]
    fn map_lap_boundary() {
        let dc = DCache::new(128);
        let reader = dc.clone();
        let _ = dc.write(10, |s| s.fill(0xAA)).unwrap();
        let r = dc.write(80, |s| s.fill(0xBB)).unwrap();
        assert_eq!(r.offset, 128);
        let got = reader.map(r, <[u8]>::to_vec).unwrap();
        assert!(got.iter().all(|&b| b == 0xBB));
    }

    #[test]
    fn len_too_large() {
        let dc = DCache::new(64);
        assert!(matches!(dc.write(65, |_| {}), Err(DCacheError::DataLenExceedsCapacity(65, 64))));
        let r = dc.write(2, |s| s.copy_from_slice(b"AB")).unwrap();
        let reader = dc;
        let mut small = [0u8; 1];
        assert!(matches!(reader.read(r, &mut small), Err(DCacheError::BufferTooSmall(1, 2))));
    }

    #[test]
    fn cacheline_aligned_offsets() {
        let dc = DCache::new(1024);
        let sizes = [1usize, 63, 64, 65, 127, 128];
        let mut expected = 0usize;
        for size in sizes {
            let r = dc.write(size, |_| {}).unwrap();
            assert_eq!(r.offset, expected, "wrong offset for size {size}");
            assert_eq!(r.offset % 64, 0, "offset not cacheline-aligned for size {size}");
            expected += size.next_multiple_of(64);
        }
    }

    #[test]
    fn spsc() {
        const N: usize = 16;
        const MSG: usize = 8;

        let writer = DCache::new(1024);
        let reader = Arc::new(writer.clone());
        let q: Arc<TestQueue<(DCacheRef, [u8; MSG])>> = Arc::new(TestQueue::new());

        let q_w = Arc::clone(&q);
        let write_handle = thread::spawn(move || {
            for i in 0..N {
                let payload = [i as u8; MSG];
                let r = writer.write(MSG, |s| s.copy_from_slice(&payload)).unwrap();
                q_w.push((r, payload));
            }
            q_w.writer_done();
        });

        let read_handle = thread::spawn(move || {
            while let Some((r, expected)) = q.pop(1) {
                let mut buf = [0u8; MSG];
                reader.read(r, &mut buf).unwrap();
                assert_eq!(buf, expected);
            }
        });

        write_handle.join().unwrap();
        read_handle.join().unwrap();
    }

    #[test]
    fn mpmc() {
        const N_WRITERS: usize = 4;
        const N: usize = 16;
        const MSG: usize = 8;

        let writer = DCache::new(4096);
        let reader = Arc::new(writer.clone());
        let q: Arc<TestQueue<(DCacheRef, [u8; MSG])>> = Arc::new(TestQueue::new());

        let write_handles: Vec<_> = (0..N_WRITERS)
            .map(|w| {
                let dc = writer.clone();
                let q_w = Arc::clone(&q);
                thread::spawn(move || {
                    for i in 0..N {
                        let payload = [(w * N + i) as u8; MSG];
                        let r = dc.write(MSG, |s| s.copy_from_slice(&payload)).unwrap();
                        q_w.push((r, payload));
                    }
                    q_w.writer_done();
                })
            })
            .collect();

        let read_handle = thread::spawn(move || {
            while let Some((r, expected)) = q.pop(N_WRITERS) {
                let mut buf = [0u8; MSG];
                reader.read(r, &mut buf).unwrap();
                assert_eq!(buf, expected);
            }
        });

        for h in write_handles {
            h.join().unwrap();
        }
        read_handle.join().unwrap();
    }

    #[test]
    fn mtu_limit_enforced_by_reserve() {
        let cap = DCache::required_capacity(2, 64).next_power_of_two();
        assert_eq!(cap, 256);
        let dc = DCache::new_with_mtu(cap, 64);
        assert_eq!(dc.max_entry_len(), 64);
        assert!(dc.write(64, |s| s.fill(0xAA)).is_ok());
        assert!(matches!(dc.write(65, |_| {}), Err(DCacheError::DataLenExceedsCapacity(65, 64))));
        assert!(matches!(dc.reserve(cap), Err(DCacheError::DataLenExceedsCapacity(256, 64))));
    }

    #[test]
    fn required_capacity_prevents_wrap_skip_overlap() {
        // Mixed-size sequences that previously overlapped before the queue slot
        // version changed: depth=1/mtu=128, depth=2/mtu=320, depth=4/mtu=192.
        for (depth, mtu, lead_writes) in [(1usize, 128usize, 1usize), (2, 320, 4), (4, 192, 2)] {
            let cap = DCache::required_capacity(depth, mtu).next_power_of_two();
            let dc = DCache::new_with_mtu(cap, mtu);
            for _ in 0..lead_writes {
                dc.write(64, |s| s.fill(0x11)).unwrap();
            }
            let mut live = Vec::new();
            for i in 0..=depth {
                let tag = (i as u8) + 1;
                let r = dc.write(mtu, |s| s.fill(tag)).unwrap();
                live.push((r, tag));
            }
            // All `depth + 1` consecutive max-MTU writes must remain unlapped.
            let mut buf = vec![0u8; mtu];
            for (r, tag) in live {
                dc.read_checked(r, &mut buf).unwrap();
                assert!(buf.iter().all(|&b| b == tag), "overlap at depth={depth} mtu={mtu}");
            }
        }
    }

    #[test]
    fn read_checked_detects_lapped_entry() {
        let dc = DCache::new_with_mtu(256, 64);
        let first = dc.write(64, |s| s.fill(0xAA)).unwrap();
        for _ in 0..4 {
            dc.write(64, |s| s.fill(0xBB)).unwrap();
        }
        let mut buf = [0u8; 64];
        assert!(matches!(dc.read_checked(first, &mut buf), Err(DCacheError::SpedPast)));
    }
}
