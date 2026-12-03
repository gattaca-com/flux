#[cfg(not(target_os = "linux"))]
use std::sync::Mutex;
use std::{
    cell::UnsafeCell,
    hint::spin_loop,
    mem::MaybeUninit,
    sync::atomic::{AtomicU32, AtomicUsize, Ordering},
};
#[cfg(target_os = "linux")]
use std::{os::fd::RawFd, sync::atomic::AtomicI32, time::Duration};

use mio::Waker;

pub const MAX_SIGNAL_WAKERS: usize = 8;
#[cfg(target_os = "linux")]
pub const MAX_THREAD_WAITERS: usize = 64;

struct WakerSlot {
    waker: UnsafeCell<MaybeUninit<Waker>>,
}

// SAFETY: a slot is written at most once before publication, then only read
// through shared references until `Signal` is dropped with exclusive access.
unsafe impl Sync for WakerSlot {}

impl WakerSlot {
    const fn uninit() -> Self {
        Self { waker: UnsafeCell::new(MaybeUninit::uninit()) }
    }

    fn write(&self, waker: Waker) {
        // SAFETY: each slot is reserved by a single successful `register_waker` call.
        unsafe {
            (*self.waker.get()).write(waker);
        }
    }

    unsafe fn get(&self) -> &Waker {
        // SAFETY: callers only read slots below `published_wakers`, which are
        // initialized and never mutated again.
        unsafe { &*(*self.waker.get()).as_ptr() }
    }

    unsafe fn drop_initialized(&mut self) {
        // SAFETY: callers only drop slots known to have been initialized.
        unsafe {
            self.waker.get_mut().assume_init_drop();
        }
    }
}

// A claimed slot holds its waiter's eventfd only while the waiter is in `wait`.
#[cfg(target_os = "linux")]
const SLOT_BUSY: RawFd = -1;
#[cfg(target_os = "linux")]
const SLOT_FREE: RawFd = -2;

/// A thread's registration with [`Signal::wait`]. Its eventfd is never closed,
/// so a signaller that read it from a slot never writes to a reused fd.
#[cfg(target_os = "linux")]
pub struct Waiter {
    slot: usize,
    eventfd: RawFd,
}

pub struct Signal {
    counter: AtomicU32,
    /// Lets `signal` skip `FUTEX_WAKE` while no thread is in `park`.
    #[cfg(target_os = "linux")]
    futex_parked: AtomicU32,
    /// Claimed in order and never freed, so the first free slot ends a scan.
    #[cfg(target_os = "linux")]
    waiters: [AtomicI32; MAX_THREAD_WAITERS],
    reserved_wakers: AtomicUsize,
    published_wakers: AtomicUsize,
    wakers: [WakerSlot; MAX_SIGNAL_WAKERS],
    #[cfg(not(target_os = "linux"))]
    cond: std::sync::Condvar,
    #[cfg(not(target_os = "linux"))]
    mutex: Mutex<()>,
}

pub static SIGNAL: Signal = Signal::new();

impl Default for Signal {
    fn default() -> Self {
        Self::new()
    }
}

impl Signal {
    pub const fn new() -> Self {
        Self {
            counter: AtomicU32::new(0),
            #[cfg(target_os = "linux")]
            futex_parked: AtomicU32::new(0),
            #[cfg(target_os = "linux")]
            waiters: [const { AtomicI32::new(SLOT_FREE) }; MAX_THREAD_WAITERS],
            reserved_wakers: AtomicUsize::new(0),
            published_wakers: AtomicUsize::new(0),
            wakers: [const { WakerSlot::uninit() }; MAX_SIGNAL_WAKERS],
            #[cfg(not(target_os = "linux"))]
            cond: std::sync::Condvar::new(),
            #[cfg(not(target_os = "linux"))]
            mutex: Mutex::new(()),
        }
    }

    /// Read the current state of the atomic counter.
    #[inline]
    pub fn read_counter(&self) -> u32 {
        self.counter.load(Ordering::Acquire)
    }

    /// Signal the sticky event. Increment the counter, wake all parked threads
    /// via `FUTEX_WAKE` (on Linux) or Condvar (on non-Linux), all waiting
    /// waiters, and all registered mio Wakers. A busy waiter costs an atomic
    /// load, not a syscall.
    pub fn signal(&self) {
        // SeqCst pairs with `wait` and `park`: either the signaller sees a
        // waiter idle or parked, or that waiter sees the new count.
        self.counter.fetch_add(1, Ordering::SeqCst);

        #[cfg(target_os = "linux")]
        {
            for slot in &self.waiters {
                let eventfd = slot.load(Ordering::SeqCst);
                if eventfd == SLOT_FREE {
                    break;
                }
                if eventfd >= 0 {
                    let one = 1u64;
                    // SAFETY: writes 8 bytes from a live u64. A full counter
                    // fails with EAGAIN and leaves the fd readable.
                    unsafe { libc::write(eventfd, (&raw const one).cast(), 8) };
                }
            }
        }
        #[cfg(target_os = "linux")]
        if self.futex_parked.load(Ordering::SeqCst) > 0 {
            unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.counter.as_ptr(),
                    libc::FUTEX_WAKE,
                    libc::c_int::MAX,
                    std::ptr::null::<libc::timespec>(),
                    std::ptr::null::<libc::c_int>(),
                    0 as libc::c_int,
                );
            }
        }

        #[cfg(not(target_os = "linux"))]
        {
            // Acquire lock to avoid race conditions with wait, though Condvar::notify_all
            // itself doesn't require the lock to be held.
            self.cond.notify_all();
        }

        let published_wakers = self.published_wakers.load(Ordering::Acquire);
        for slot in &self.wakers[..published_wakers] {
            // SAFETY: `published_wakers` is only advanced after slots in the initialized
            // prefix have been written, and initialized slots are never mutated
            // again.
            let waker = unsafe { slot.get() };
            if let Err(e) = waker.wake() {
                tracing::warn!("Failed to wake mio waker: {e}");
            }
        }
    }

    /// Park the current thread if the atomic counter is still equal to
    /// `expected`.
    pub fn park(&self, expected: u32) {
        #[cfg(target_os = "linux")]
        {
            self.futex_parked.fetch_add(1, Ordering::SeqCst);
            unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.counter.as_ptr(),
                    libc::FUTEX_WAIT,
                    expected as libc::c_int,
                    std::ptr::null::<libc::timespec>(),
                    std::ptr::null::<libc::c_int>(),
                    0 as libc::c_int,
                );
            }
            self.futex_parked.fetch_sub(1, Ordering::SeqCst);
        }

        #[cfg(not(target_os = "linux"))]
        {
            let mut guard = self.mutex.lock().unwrap();
            while self.counter.load(Ordering::Acquire) == expected {
                guard = self.cond.wait(guard).unwrap();
            }
        }
    }

    /// Register a `mio::Waker` instance. It will be woken whenever `signal` is
    /// called.
    ///
    /// # Panics
    ///
    /// Panics if more than [`MAX_SIGNAL_WAKERS`] are registered.
    pub fn register_waker(&self, waker: Waker) {
        let Ok(slot) =
            self.reserved_wakers.fetch_update(Ordering::AcqRel, Ordering::Acquire, |registered| {
                (registered < MAX_SIGNAL_WAKERS).then_some(registered + 1)
            })
        else {
            panic!("cannot register more than {MAX_SIGNAL_WAKERS} signal wakers");
        };

        self.wakers[slot].write(waker);

        while self
            .published_wakers
            .compare_exchange_weak(slot, slot + 1, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            spin_loop();
        }
    }
}

#[cfg(target_os = "linux")]
impl Signal {
    pub fn add_waiter(&self) -> Waiter {
        // SAFETY: no pointer arguments.
        let eventfd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        assert!(eventfd >= 0, "eventfd: {}", std::io::Error::last_os_error());
        // SeqCst keeps a signaller that stopped at this free slot ordered
        // before any later `wait` through it or a slot after it.
        let slot = self
            .waiters
            .iter()
            .position(|slot| {
                slot.compare_exchange(SLOT_FREE, SLOT_BUSY, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            })
            .unwrap_or_else(|| panic!("more than {MAX_THREAD_WAITERS} waiters"));
        Waiter { slot, eventfd }
    }

    /// Blocks until the counter moves past `expected`, a signal reaches
    /// `waiter`, an fd in `fds` turns readable, or `timeout` passes.
    pub fn wait(
        &self,
        waiter: &mut Waiter,
        expected: u32,
        fds: &[RawFd],
        timeout: Option<Duration>,
    ) {
        const MAX_FDS: usize = 16;
        assert!(fds.len() < MAX_FDS, "more than {} wait fds", MAX_FDS - 1);

        let slot = &self.waiters[waiter.slot];
        let eventfd = waiter.eventfd;
        slot.store(eventfd, Ordering::SeqCst);
        if self.counter.load(Ordering::SeqCst) == expected {
            let mut pollfds =
                [libc::pollfd { fd: eventfd, events: libc::POLLIN, revents: 0 }; MAX_FDS];
            for (pollfd, &fd) in pollfds[1..].iter_mut().zip(fds) {
                pollfd.fd = fd;
            }
            let timeout = timeout.map(|timeout| libc::timespec {
                tv_sec: timeout.as_secs() as libc::time_t,
                tv_nsec: timeout.subsec_nanos() as libc::c_long,
            });
            let timeout = timeout.as_ref().map_or(std::ptr::null(), std::ptr::from_ref);
            // SAFETY: `pollfds` and `timeout` outlive the call. An interrupted
            // wait only returns early.
            unsafe {
                libc::ppoll(
                    pollfds.as_mut_ptr(),
                    fds.len() as libc::nfds_t + 1,
                    timeout,
                    std::ptr::null(),
                )
            };
            if pollfds[0].revents & libc::POLLIN != 0 {
                let mut count = 0u64;
                // SAFETY: reads 8 bytes into a live u64; the fd is non-blocking.
                unsafe { libc::read(eventfd, (&raw mut count).cast(), 8) };
            }
        }
        // A signaller that still reads the eventfd only causes a spurious wakeup.
        slot.store(SLOT_BUSY, Ordering::Relaxed);
    }
}

impl Drop for Signal {
    fn drop(&mut self) {
        let initialized = *self.published_wakers.get_mut();

        for slot in &mut self.wakers[..initialized] {
            // SAFETY: `published_wakers` is the initialized prefix.
            unsafe {
                slot.drop_initialized();
            }
        }
    }
}
