use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use flux::{
    communication::{ShmemData, cleanup_shmem},
    spine::{SpineAdapter, SpineQueue},
    tile::{Tile, TileConfig, TileInfo, attach_tile},
};
use flux_timing::Duration;
use serde::{Deserialize, Serialize};
use spine_derive::from_spine;
use type_hash_derive::TypeHash;

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, TypeHash)]
#[repr(C)]
struct TestMsg(u64);

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, TypeHash)]
#[repr(C)]
struct OtherTestMsg(u8);

#[from_spine("test-app")]
#[derive(Debug)]
struct MySpine {
    pub tile_info: ShmemData<TileInfo>,
    #[queue(size(2usize.pow(14)))]
    pub q: SpineQueue<TestMsg>,
    #[queue(size(2usize.pow(14)))]
    pub q2: SpineQueue<OtherTestMsg>,
}

#[derive(Clone, Copy, Default)]
struct ProducerTile {
    val: u64,
}

impl Tile<MySpine> for ProducerTile {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<MySpine>) {
        adapter.produce(TestMsg(self.val));
    }
}

#[derive(Clone)]
struct ConsumerTile {
    received: Arc<AtomicU64>,
}

impl Tile<MySpine> for ConsumerTile {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<MySpine>) {
        let mut received_one = false;
        adapter.consume(|m: TestMsg, _producers| {
            self.received.store(m.0, Ordering::Relaxed);
            received_one = true;
        });
        if received_one {
            adapter.request_stop_scope();
        }
    }
}

#[test]
fn end_to_end_send_receive_and_exit() {
    let tmp = tempfile::tempdir().expect("create temp dir");
    let base = tmp.path();
    let mut spine = MySpine::new_with_base_dir(base, None);

    let got = Arc::new(AtomicU64::new(0));
    let want = 42u64;

    std::thread::scope(|scope| {
        let mut scoped = flux::spine::ScopedSpine::new(&mut spine, scope, None, None);

        attach_tile(
            ProducerTile { val: want },
            &mut scoped,
            TileConfig::background(None, Some(Duration::from_millis(10))),
        );
        attach_tile(
            ConsumerTile { received: got.clone() },
            &mut scoped,
            TileConfig::background(None, None),
        );
    });

    cleanup_shmem(base);

    assert_eq!(got.load(Ordering::Relaxed), want);
}

#[cfg(feature = "park")]
fn run_park_signal_child() {
    use std::{
        io::Write,
        os::fd::RawFd,
        sync::atomic::AtomicUsize,
        time::{Duration as StdDuration, Instant},
    };

    struct IdleParkTile {
        ready: Arc<AtomicUsize>,
        torn_down: Arc<AtomicUsize>,
        announced: bool,
    }

    impl Tile<MySpine> for IdleParkTile {
        fn loop_body(&mut self, _adapter: &mut SpineAdapter<MySpine>) {
            if !self.announced {
                self.announced = true;
                self.ready.fetch_add(1, Ordering::Release);
            }
        }

        fn teardown(self, _adapter: &mut SpineAdapter<MySpine>) {
            self.torn_down.fetch_add(1, Ordering::Release);
        }
    }

    struct IdleFdParkTile {
        read_fd: RawFd,
        write_fd: RawFd,
        ready: Arc<AtomicUsize>,
        torn_down: Arc<AtomicUsize>,
        announced: bool,
    }

    impl Drop for IdleFdParkTile {
        fn drop(&mut self) {
            unsafe {
                libc::close(self.read_fd);
                libc::close(self.write_fd);
            }
        }
    }

    impl Tile<MySpine> for IdleFdParkTile {
        fn wait_sources(&mut self, fds: &mut Vec<RawFd>) -> Option<Instant> {
            fds.push(self.read_fd);
            None
        }

        fn loop_body(&mut self, _adapter: &mut SpineAdapter<MySpine>) {
            if !self.announced {
                self.announced = true;
                self.ready.fetch_add(1, Ordering::Release);
            }
        }

        fn teardown(self, _adapter: &mut SpineAdapter<MySpine>) {
            self.torn_down.fetch_add(1, Ordering::Release);
        }
    }

    let tmp = tempfile::tempdir().expect("create temp dir");
    let base = tmp.path();
    let mut spine = MySpine::new_with_base_dir(base, None);
    let ready = Arc::new(AtomicUsize::new(0));
    let torn_down = Arc::new(AtomicUsize::new(0));

    let mut pipe_fds = [-1; 2];
    assert_eq!(unsafe { libc::pipe(pipe_fds.as_mut_ptr()) }, 0);

    std::thread::scope(|scope| {
        let mut scoped = flux::spine::ScopedSpine::new(&mut spine, scope, None, None);
        attach_tile(
            IdleParkTile {
                ready: Arc::clone(&ready),
                torn_down: Arc::clone(&torn_down),
                announced: false,
            },
            &mut scoped,
            TileConfig::background(None, None).with_park(),
        );
        attach_tile(
            IdleFdParkTile {
                read_fd: pipe_fds[0],
                write_fd: pipe_fds[1],
                ready: Arc::clone(&ready),
                torn_down: Arc::clone(&torn_down),
                announced: false,
            },
            &mut scoped,
            TileConfig::background(None, None).with_park(),
        );

        let deadline = Instant::now() + StdDuration::from_secs(5);
        while ready.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < deadline, "parked tiles never reached loop_body");
            std::thread::yield_now();
        }
        println!("\nready");
        std::io::stdout().flush().unwrap();
    });

    cleanup_shmem(base);
    assert_eq!(torn_down.load(Ordering::Acquire), 2);
    println!("teardown");
    std::io::stdout().flush().unwrap();
}

#[cfg(all(feature = "park", target_os = "linux"))]
fn wait_for_child_tiles_parked(pid: u32) {
    use std::time::{Duration as StdDuration, Instant};

    let task_dir = format!("/proc/{pid}/task");
    let park_deadline = Instant::now() + StdDuration::from_secs(2);
    let mut parked = 0;
    while Instant::now() < park_deadline {
        parked = std::fs::read_dir(&task_dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|entry| {
                let comm = std::fs::read_to_string(entry.path().join("comm")).ok();
                let is_tile = comm
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|n| n == "IdleParkTile" || n == "IdleFdParkTile");
                if !is_tile {
                    return false;
                }
                std::fs::read_to_string(entry.path().join("stat"))
                    .ok()
                    .and_then(|s| {
                        s.rsplit_once(')').map(|(_, rest)| rest.trim_start().starts_with('S'))
                    })
                    .unwrap_or(false)
            })
            .count();
        if parked >= 2 {
            break;
        }
        std::thread::yield_now();
    }
    assert!(parked >= 2, "expected both idle tiles to park before SIGTERM, saw {parked}");
}

#[cfg(feature = "park")]
#[test]
fn sigterm_wakes_parked_idle_tiles() {
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
        time::{Duration as StdDuration, Instant},
    };

    const CHILD_ENV: &str = "FLUX_PARK_SIGNAL_CHILD";

    struct ChildGuard(Option<std::process::Child>);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    if std::env::var_os(CHILD_ENV).is_some() {
        run_park_signal_child();
        return;
    }

    let exe = std::env::current_exe().expect("test binary path");
    let mut child = ChildGuard(Some(
        Command::new(exe)
            .args(["--exact", "sigterm_wakes_parked_idle_tiles", "--nocapture"])
            .env(CHILD_ENV, "1")
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn child test process"),
    ));

    let stdout = child.0.as_mut().unwrap().stdout.take().expect("child stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });

    let deadline = Instant::now() + StdDuration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(remaining) {
            Ok(line) if line.trim().ends_with("ready") => break,
            Ok(_) => {}
            Err(err) => panic!("child never reported ready: {err}"),
        }
    }

    #[cfg(target_os = "linux")]
    wait_for_child_tiles_parked(child.0.as_ref().unwrap().id());

    let child_pid = child.0.as_ref().unwrap().id() as libc::pid_t;
    assert_eq!(unsafe { libc::kill(child_pid, libc::SIGTERM) }, 0);

    let exit_deadline = Instant::now() + StdDuration::from_secs(5);
    let mut saw_teardown = false;
    while !saw_teardown {
        let remaining = exit_deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(remaining) {
            Ok(line) if line.trim() == "teardown" => saw_teardown = true,
            Ok(_) => {}
            Err(err) => panic!("parked child did not exit cleanly after SIGTERM: {err}"),
        }
    }

    let mut proc = child.0.take().unwrap();
    let status = loop {
        if let Some(status) = proc.try_wait().expect("poll child status") {
            break status;
        }
        if Instant::now() >= exit_deadline {
            let _ = proc.kill();
            let _ = proc.wait();
            panic!("child did not terminate after teardown");
        }
        std::thread::yield_now();
    };
    assert!(status.success(), "child exited with {status}");
}
