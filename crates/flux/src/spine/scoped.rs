#[cfg(feature = "park")]
use std::sync::{Mutex, Once, Weak};
use std::{
    panic::PanicHookInfo,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread::{self, ScopedJoinHandle},
    time::Duration,
};

use signal_hook::{
    consts::{SIGINT, SIGQUIT, SIGTERM},
    flag as signal_flag,
};

pub struct ScopedSpine<'a, 'b: 'a, S> {
    pub spine: &'b mut S,
    pub scope: &'a thread::Scope<'a, 'b>,
    pub stop_flag: Arc<AtomicUsize>,
}

#[cfg(feature = "park")]
static PARK_STOP_FLAGS: Mutex<Vec<Weak<AtomicUsize>>> = Mutex::new(Vec::new());

#[cfg(feature = "park")]
static PARK_SIGNAL_WATCHER: Once = Once::new();

#[cfg(feature = "park")]
fn register_park_signal_watcher(stop_flag: &Arc<AtomicUsize>) {
    {
        let mut flags = PARK_STOP_FLAGS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        flags.retain(|w| w.strong_count() > 0);
        flags.push(Arc::downgrade(stop_flag));
    }
    PARK_SIGNAL_WATCHER.call_once(|| {
        let mut signals = signal_hook::iterator::Signals::new([SIGTERM, SIGINT, SIGQUIT])
            .expect("register park signal watcher");
        thread::Builder::new()
            .name("flux-sig-park".to_owned())
            .spawn(move || {
                for sig in signals.forever() {
                    // Publish `sig` with Release before `SIGNAL.signal()` so
                    // tiles waking from `park` are guaranteed to observe it,
                    // including spines whose `register_usize` action runs after
                    // this watcher's pipe write.
                    let mut flags =
                        PARK_STOP_FLAGS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    flags.retain(|weak| {
                        weak.upgrade().is_some_and(|flag| {
                            flag.store(sig as usize, Ordering::Release);
                            true
                        })
                    });
                    drop(flags);
                    crate::park::SIGNAL.signal();
                }
            })
            .expect("spawn park signal watcher");
    });
}

// Note: this is unecassary if every thread in a process runs as a tile.
// We just have this here in case the process runs some threads as
// non-tiles
fn spawn_signal_handler_fallback(stop_flag: Arc<AtomicUsize>, grace: Duration) {
    thread::spawn(move || {
        loop {
            let sig = stop_flag.load(Ordering::Acquire);
            if sig != 0 {
                #[cfg(feature = "park")]
                crate::park::SIGNAL.signal();
                thread::sleep(grace);
                let _ = signal_hook::low_level::emulate_default_handler(sig as libc::c_int);
            }
            thread::sleep(Duration::from_secs(1));
        }
    });
}

#[allow(clippy::type_complexity)]
fn setup_panic_hook(
    stop_flag: Arc<AtomicUsize>,
    on_panic: Option<Box<dyn Fn(&PanicHookInfo<'_>) + Sync + Send>>,
) {
    let original_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic_info| {
        stop_flag.store(SIGINT as usize, Ordering::Release);
        #[cfg(feature = "park")]
        crate::park::SIGNAL.signal();
        if let Some(on_panic) = &on_panic {
            on_panic(panic_info);
        }
        original_hook(panic_info);
    }));
}

impl<'a, 'b: 'a, S> ScopedSpine<'a, 'b, S> {
    /// Pass through `Some` `custom_signal_handler` if you want a custom signal
    /// handler. Field is equal to the grace (sleep) time it will give to
    /// Tile teardown before shutting down the process.
    #[allow(clippy::type_complexity)]
    pub fn new(
        spine: &'b mut S,
        scope: &'a thread::Scope<'a, 'b>,
        on_panic: Option<Box<dyn Fn(&PanicHookInfo<'_>) + Sync + Send>>,
        custom_signal_handler: Option<Duration>,
    ) -> Self {
        const SIGTERM_U: usize = SIGTERM as usize;
        const SIGINT_U: usize = SIGINT as usize;
        const SIGQUIT_U: usize = SIGQUIT as usize;
        let stop_flag = Arc::new(AtomicUsize::new(0));
        signal_flag::register_usize(SIGTERM, Arc::clone(&stop_flag), SIGTERM_U)
            .expect("register SIGTERM");
        signal_flag::register_usize(SIGINT, Arc::clone(&stop_flag), SIGINT_U)
            .expect("register SIGINT");
        signal_flag::register_usize(SIGQUIT, Arc::clone(&stop_flag), SIGQUIT_U)
            .expect("register SIGQUIT");

        #[cfg(feature = "park")]
        register_park_signal_watcher(&stop_flag);

        setup_panic_hook(Arc::clone(&stop_flag), on_panic);
        if let Some(grace) = custom_signal_handler {
            spawn_signal_handler_fallback(Arc::clone(&stop_flag), grace);
        }

        Self { spine, scope, stop_flag }
    }

    #[inline]
    pub fn spawn<F, T>(&self, f: F) -> ScopedJoinHandle<'a, T>
    where
        F: FnOnce() -> T + Send + 'a,
        T: Send + 'a,
    {
        self.scope.spawn(f)
    }
}
