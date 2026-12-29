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
const SLOT_NEVER_CLAIMED: RawFd = -2;
#[cfg(target_os = "linux")]
const SLOT_RELEASED: RawFd = -3;
#[cfg(target_os = "linux")]
const NO_EVENTFD: RawFd = -1;

/// A thread's registration with [`Signal`]; dropping it frees the slot.
#[cfg(target_os = "linux")]
pub struct Waiter<'a> {
    signal: &'a Signal,
    slot: usize,
    /// The slot's eventfd first, then the fds of the current wait.
    pollfds: Vec<libc::pollfd>,
}

#[cfg(target_os = "linux")]
impl Waiter<'_> {
    /// Blocks until the counter moves past `expected`, a signal reaches this
    /// waiter, an fd in `fds` turns readable, or `timeout` passes.
    pub fn wait(&mut self, expected: u32, fds: &[RawFd], timeout: Option<Duration>) {
        let slot = &self.signal.waiters[self.slot];
        slot.store(self.pollfds[0].fd, Ordering::SeqCst);
        if self.signal.counter.load(Ordering::SeqCst) == expected {
            self.block(fds, timeout);
        }
        // A signaller that still reads the eventfd only causes a spurious wakeup.
        slot.store(SLOT_BUSY, Ordering::Relaxed);
    }

    fn block(&mut self, fds: &[RawFd], timeout: Option<Duration>) {
        self.pollfds.truncate(1);
        self.pollfds.extend(fds.iter().map(|&fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        }));
        let timeout = timeout.map(|timeout| libc::timespec {
            tv_sec: timeout.as_secs() as libc::time_t,
            tv_nsec: timeout.subsec_nanos() as libc::c_long,
        });
        let timeout = timeout.as_ref().map_or(std::ptr::null(), std::ptr::from_ref);
        // SAFETY: `pollfds` and `timeout` outlive the call. An interrupted
        // wait only returns early.
        unsafe {
            libc::ppoll(
                self.pollfds.as_mut_ptr(),
                self.pollfds.len() as libc::nfds_t,
                timeout,
                std::ptr::null(),
            )
        };
        let eventfd = &self.pollfds[0];
        if eventfd.revents & libc::POLLIN != 0 {
            let mut count = 0u64;
            // SAFETY: reads 8 bytes into a live u64; the fd is non-blocking.
            unsafe { libc::read(eventfd.fd, (&raw mut count).cast(), 8) };
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.signal.waiters[self.slot].store(SLOT_RELEASED, Ordering::Release);
    }
}

pub struct Signal {
    counter: AtomicU32,
    /// Lets `signal` skip `FUTEX_WAKE` while no thread is in `park`.
    #[cfg(target_os = "linux")]
    futex_parked: AtomicU32,
    /// Claimed lowest first, and a released slot never returns to
    /// `SLOT_NEVER_CLAIMED`, so the first such slot ends a scan.
    #[cfg(target_os = "linux")]
    waiters: [AtomicI32; MAX_THREAD_WAITERS],
    /// Created on a slot's first claim and closed only when the `Signal`
    /// drops, so a signaller that read an fd from a released slot never
    /// writes to a reused fd. `NO_EVENTFD` until then.
    #[cfg(target_os = "linux")]
    eventfds: [AtomicI32; MAX_THREAD_WAITERS],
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
            waiters: [const { AtomicI32::new(SLOT_NEVER_CLAIMED) }; MAX_THREAD_WAITERS],
            #[cfg(target_os = "linux")]
            eventfds: [const { AtomicI32::new(NO_EVENTFD) }; MAX_THREAD_WAITERS],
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
                if eventfd == SLOT_NEVER_CLAIMED {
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
            // Lock the waiter mutex after advancing `counter` so `notify_all`
            // cannot land between a waiter's counter check and `cond.wait`.
            let _guard = self.mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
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
    pub fn add_waiter(&self) -> Waiter<'_> {
        // SeqCst keeps a signaller that stopped at this never-claimed slot
        // ordered before any later `wait` through it or a slot after it.
        let slot = self
            .waiters
            .iter()
            .position(|slot| {
                let state = slot.load(Ordering::SeqCst);
                (state == SLOT_NEVER_CLAIMED || state == SLOT_RELEASED) &&
                    slot.compare_exchange(state, SLOT_BUSY, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
            })
            .unwrap_or_else(|| panic!("more than {MAX_THREAD_WAITERS} waiters"));
        // Only the slot's owner touches its eventfd, and the claim above
        // orders this after the last owner's release.
        let mut eventfd = self.eventfds[slot].load(Ordering::Relaxed);
        if eventfd == NO_EVENTFD {
            // SAFETY: no pointer arguments.
            eventfd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
            assert!(eventfd >= 0, "eventfd: {}", std::io::Error::last_os_error());
            self.eventfds[slot].store(eventfd, Ordering::Relaxed);
        }
        // A count left by the slot's last waiter costs one spurious wakeup.
        let mut pollfds = Vec::with_capacity(16);
        pollfds.push(libc::pollfd { fd: eventfd, events: libc::POLLIN, revents: 0 });
        Waiter { signal: self, slot, pollfds }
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

        #[cfg(target_os = "linux")]
        for eventfd in &mut self.eventfds {
            let eventfd = *eventfd.get_mut();
            if eventfd != NO_EVENTFD {
                // SAFETY: the `Signal` owns it, and `&mut self` rules out a
                // waiter or signaller still using it.
                unsafe { libc::close(eventfd) };
            }
        }
    }
}
