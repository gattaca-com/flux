#[cfg(feature = "park")]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::Duration,
    };

    use flux::park::Signal;

    #[test]
    fn test_park_unpark() {
        let signal = Arc::new(Signal::new());
        let signal_clone = signal.clone();
        let parked = Arc::new(AtomicBool::new(false));
        let parked_clone = parked.clone();

        let counter = signal.read_counter();

        let handle = thread::spawn(move || {
            parked_clone.store(true, Ordering::Release);
            signal_clone.park(counter);
            parked_clone.store(false, Ordering::Release);
        });

        // Wait for thread to run and park
        thread::sleep(Duration::from_millis(50));
        assert!(parked.load(Ordering::Acquire));

        // Signal to unpark
        signal.signal();

        handle.join().unwrap();
        assert!(!parked.load(Ordering::Acquire));
    }

    #[test]
    fn test_sticky_behavior() {
        let signal = Signal::new();
        let counter = signal.read_counter();

        // Signal first (sticky)
        signal.signal();

        // Park with old counter should not block
        let start = std::time::Instant::now();
        signal.park(counter);
        assert!(start.elapsed() < Duration::from_millis(50));
    }

    #[test]
    fn test_mio_waker() {
        let signal = Signal::new();
        let mut poll = mio::Poll::new().unwrap();
        let waker = mio::Waker::new(poll.registry(), mio::Token(42)).unwrap();

        signal.register_waker(waker);

        signal.signal();

        let mut events = mio::Events::with_capacity(10);
        poll.poll(&mut events, Some(Duration::from_millis(500))).unwrap();

        let mut found = false;
        for event in &events {
            if event.token() == mio::Token(42) {
                found = true;
            }
        }

        assert!(found, "mio waker was not woken");
    }

    #[cfg(target_os = "linux")]
    mod waiter {
        use std::{
            os::fd::AsRawFd,
            sync::{
                Arc,
                atomic::{AtomicU32, Ordering},
            },
            thread,
            time::{Duration, Instant},
        };

        use flux::park::Signal;

        const LONG: Option<Duration> = Some(Duration::from_secs(5));

        #[test]
        fn signal_wakes_a_waiting_thread() {
            let signal = Arc::new(Signal::new());
            let expected = signal.read_counter();
            let waiting = signal.clone();
            let handle = thread::spawn(move || {
                let mut waiter = waiting.add_waiter();
                let started = Instant::now();
                waiter.wait(expected, &[], LONG);
                started.elapsed()
            });
            thread::sleep(Duration::from_millis(50));
            signal.signal();
            assert!(handle.join().unwrap() < Duration::from_secs(1));
        }

        #[test]
        fn signal_before_the_wait_is_not_lost() {
            let signal = Signal::new();
            let mut waiter = signal.add_waiter();
            let expected = signal.read_counter();
            signal.signal();
            let started = Instant::now();
            waiter.wait(expected, &[], LONG);
            assert!(started.elapsed() < Duration::from_secs(1));
        }

        #[test]
        fn readable_fd_ends_the_wait() {
            let signal = Signal::new();
            let mut waiter = signal.add_waiter();
            let (reader, mut writer) = std::io::pipe().unwrap();
            std::io::Write::write_all(&mut writer, b"x").unwrap();
            let started = Instant::now();
            waiter.wait(signal.read_counter(), &[reader.as_raw_fd()], LONG);
            assert!(started.elapsed() < Duration::from_secs(1));
        }

        #[test]
        fn dropped_waiter_frees_its_slot_for_a_woken_successor() {
            let signal = Signal::new();
            for _ in 0..2 * flux::park::MAX_THREAD_WAITERS {
                drop(signal.add_waiter());
            }
            let mut waiter = signal.add_waiter();
            let expected = signal.read_counter();
            signal.signal();
            let started = Instant::now();
            waiter.wait(expected, &[], LONG);
            assert!(started.elapsed() < Duration::from_secs(1));
        }

        #[test]
        fn signal_reaches_a_waiter_behind_a_released_slot() {
            let signal = Signal::new();
            let released = signal.add_waiter();
            let mut waiter = signal.add_waiter();
            drop(released);
            let expected = signal.read_counter();
            let started = Instant::now();
            thread::scope(|scope| {
                scope.spawn(|| {
                    thread::sleep(Duration::from_millis(50));
                    signal.signal();
                });
                waiter.wait(expected, &[], LONG);
            });
            assert!(started.elapsed() < Duration::from_secs(1));
        }

        #[test]
        fn waits_on_more_fds_than_one_tile_reports() {
            let signal = Signal::new();
            let mut waiter = signal.add_waiter();
            let pipes: Vec<_> = (0..32).map(|_| std::io::pipe().unwrap()).collect();
            std::io::Write::write_all(&mut &pipes[31].1, b"x").unwrap();
            let fds: Vec<_> = pipes.iter().map(|(reader, _)| reader.as_raw_fd()).collect();
            let started = Instant::now();
            waiter.wait(signal.read_counter(), &fds, LONG);
            assert!(started.elapsed() < Duration::from_secs(1));
        }

        /// Lockstep rounds: the signaller signals once per round, only after
        /// every waiter saw the last one, so a lost wakeup can only end in a
        /// timeout. Waiters also release and reclaim slots mid-run.
        #[test]
        fn no_wakeup_is_lost_under_churn() {
            const WAITERS: usize = 16;
            const ROUNDS: u32 = 5_000;
            const TIMEOUT: Duration = Duration::from_secs(1);

            let signal = Signal::new();
            let acks = [const { AtomicU32::new(0) }; WAITERS];
            let timeouts = AtomicU32::new(0);
            thread::scope(|scope| {
                for (i, ack) in acks.iter().enumerate() {
                    let (signal, timeouts) = (&signal, &timeouts);
                    scope.spawn(move || {
                        let mut waiter = signal.add_waiter();
                        for round in 1..=ROUNDS {
                            loop {
                                let seen = signal.read_counter();
                                if seen >= round {
                                    break;
                                }
                                let started = Instant::now();
                                waiter.wait(seen, &[], Some(TIMEOUT));
                                if started.elapsed() >= TIMEOUT {
                                    timeouts.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            ack.store(round, Ordering::Release);
                            if round as usize % WAITERS == i {
                                drop(waiter);
                                waiter = signal.add_waiter();
                            }
                        }
                    });
                }

                for round in 1..=ROUNDS {
                    while acks.iter().any(|ack| ack.load(Ordering::Acquire) < round - 1) {
                        std::hint::spin_loop();
                    }
                    signal.signal();
                }
            });
            assert_eq!(timeouts.load(Ordering::Relaxed), 0, "lost wakeups");
        }
    }
}
