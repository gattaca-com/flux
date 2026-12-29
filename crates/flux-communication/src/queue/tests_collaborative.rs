use std::{
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

const GROUP_LABEL: &str = "group_label";

use rand::Rng;

use crate::{
    ReadError,
    queue::{Consumer, ConsumerBare, InnerQueue, Producer, Queue, QueueType, StartPosition},
};

fn get_collaborative_consumer<T: Copy + 'static>(q: &Queue<T>) -> Consumer<T> {
    Consumer::new_collaborative_test(*q, GROUP_LABEL).without_log()
}

#[test]
fn collaborative_consume_race_with_write() {
    let q: Queue<usize> = Queue::new(16, QueueType::MPMC);
    let inner: &InnerQueue<usize> = &q;
    // Subscribe before reserving the slot so the probe reads that same slot.
    let mut probe = ConsumerBare::new_broadcast_test(q);
    // Advance count without writing the seqlock — mirrors the gap between
    // `next_count()` (increments count) and `lock.write()` inside `produce()`.
    inner.header.count.fetch_add(1, Ordering::Release);

    let mut val = 0;
    assert_eq!(
        probe.try_consume(&mut val),
        Err(ReadError::Empty),
        "unwritten slot must appear empty (write in-flight)"
    );

    let barrier = Arc::new(Barrier::new(2));
    let b2 = Arc::clone(&barrier);
    let handle = std::thread::spawn(move || {
        let mut c = get_collaborative_consumer(&q);
        let mut received = 0;
        b2.wait();
        // consume_collaborative returns false when the slot isn't ready yet;
        // loop until the in-flight write completes.
        while !c.consume_collaborative(|x| received = *x) {}
        received
    });

    barrier.wait();
    std::thread::sleep(Duration::from_micros(500));
    inner.load(0).write(&42);

    assert_eq!(handle.join().unwrap(), 42);
}

#[test]
fn collaborative_sped_past() {
    // capacity=4, produce 7 → ring slots 0,1,2 written twice (seqlock version 4).
    // Consumer claims absolute slots 0,1,2 expecting version 2, finds 4 → SpedPast.
    // Each SpedPast advances the consumer to the next unclaimed slot; messages
    // 0,1,2 are lost.
    for typ in [QueueType::SPMC, QueueType::MPMC] {
        let q: Queue<usize> = Queue::new(4, typ);
        let mut p = Producer::from(q);
        let mut c = get_collaborative_consumer(&q);

        for i in 0..7 {
            p.produce(&i);
        }

        let mut received = Vec::new();
        while received.len() < 4 {
            c.consume_collaborative(|x| received.push(*x));
        }

        assert_eq!(received, [3, 4, 5, 6]);
    }
}

#[test]
fn collaborative_basic() {
    for typ in [QueueType::SPMC, QueueType::MPMC] {
        let q = Queue::new(16, typ);
        let mut p = Producer::from(q);
        let mut c = get_collaborative_consumer(&q);
        let mut m = 0;

        p.produce(&1);
        assert!(c.consume_collaborative(|x| m = *x));
        assert_eq!(m, 1);
        assert!(!c.consume_collaborative(|x| m = *x));

        for i in 0..16 {
            p.produce(&i);
        }
        for i in 0..16 {
            assert!(c.consume_collaborative(|x| m = *x));
            assert_eq!(m, i);
        }
        assert!(!c.consume_collaborative(|x| m = *x));
    }
}

#[test]
fn collaborative_multiple_groups() {
    fn drain_sum(consumers: Vec<Consumer<usize>>) -> (usize, usize) {
        let handles: Vec<_> = consumers
            .into_iter()
            .map(|mut c| {
                std::thread::spawn(move || {
                    let mut sum = 0;
                    let mut count = 0;
                    while c.consume_collaborative(|x| {
                        sum += *x;
                        count += 1;
                    }) {}
                    (sum, count)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .fold((0, 0), |(s, c), (s2, c2)| (s + s2, c + c2))
    }

    // Two independent collaborative groups (each with its own cursor). Each group
    // should receive every message exactly once, split among its consumers.
    const N: usize = 32;
    const CONSUMERS_PER_GROUP: usize = 2;

    let q: Queue<usize> = Queue::new(64, QueueType::MPMC);
    let mut p = Producer::from(q);

    let get_consumer = |q: &Queue<usize>, label: &'static str| {
        Consumer::new_collaborative_test(*q, label).without_log()
    };

    let mut group_a = Vec::new();
    let mut group_b = Vec::new();
    for _ in 0..CONSUMERS_PER_GROUP {
        group_a.push(get_consumer(&q, "group_a"));
        group_b.push(get_consumer(&q, "group_b"));
    }

    for i in 0..N {
        p.produce(&i);
    }

    let expected_sum: usize = (0..N).sum();

    let (sum_a, count_a) = drain_sum(group_a);
    let (sum_b, count_b) = drain_sum(group_b);

    assert_eq!(count_a, N, "group A must receive every message exactly once");
    assert_eq!(count_b, N, "group B must receive every message exactly once");
    assert_eq!(sum_a, expected_sum, "group A must see full stream sum");
    assert_eq!(sum_b, expected_sum, "group B must see full stream sum");
}

#[test]
fn collaborative_and_broadcast_coexist() {
    fn spawn_drain<F>(mut step: F) -> std::thread::JoinHandle<(usize, usize)>
    where
        F: FnMut(&mut dyn FnMut(&mut usize)) -> bool + Send + 'static,
    {
        std::thread::spawn(move || {
            let mut sum = 0;
            let mut count = 0;
            while step(&mut |x: &mut usize| {
                sum += *x;
                count += 1;
            }) {}
            (sum, count)
        })
    }

    const N: usize = 8;
    let q: Queue<usize> = Queue::new(16, QueueType::MPMC);
    let mut p = Producer::from(q);

    // Two broadcast consumers — do NOT claim collab slots.
    let mut bc1 = Consumer::new_broadcast_test(q);
    let mut bc2 = Consumer::new_broadcast_test(q);

    // Two collaborative consumers — each claims a slot via .collaborative().
    let mut cc1 = get_collaborative_consumer(&q);
    let mut cc2 = get_collaborative_consumer(&q);

    for i in 0..N {
        p.produce(&i);
    }

    let expected_sum: usize = (0..N).sum();

    let bt1 = spawn_drain(move |f| bc1.consume(f));
    let bt2 = spawn_drain(move |f| bc2.consume(f));
    let ct1 = spawn_drain(move |f| cc1.consume_collaborative(f));
    let ct2 = spawn_drain(move |f| cc2.consume_collaborative(f));

    let (bs1, bn1) = bt1.join().unwrap();
    let (bs2, bn2) = bt2.join().unwrap();
    let (cs1, cn1) = ct1.join().unwrap();
    let (cs2, cn2) = ct2.join().unwrap();

    assert_eq!(bn1 + bn2, 2 * N, "broadcast delivers every message to every consumer");
    assert_eq!(bs1 + bs2, expected_sum * 2);

    assert_eq!(cn1 + cn2, N, "collaborative delivers every message to exactly one consumer");
    assert_eq!(cs1 + cs2, expected_sum);
}

#[test]
fn perf_test_collaborative_consumers() {
    const N: usize = 200_000;
    const SIZE: usize = 100_000;
    const CONSUMERS: usize = 4;
    const STOP: u64 = u64::MAX;

    let q: Queue<u64> = Queue::new(SIZE.next_power_of_two(), QueueType::SPMC);
    let mut p = Producer::from(q);

    let start = Instant::now();
    let barrier = Arc::new(Barrier::new(CONSUMERS + 1));

    let mut consumer_handles = Vec::new();
    for _ in 0..CONSUMERS {
        let barrier = Arc::clone(&barrier);
        let mut c = get_collaborative_consumer(&q);

        consumer_handles.push(std::thread::spawn(move || {
            barrier.wait();
            let mut sum_ns: u64 = 0;
            let mut count: usize = 0;
            loop {
                let mut stop = false;
                c.consume_collaborative(|ts| {
                    if *ts == STOP {
                        stop = true;
                    } else {
                        let recv_ns = start.elapsed().as_nanos() as u64;
                        sum_ns += recv_ns.saturating_sub(*ts);
                        count += 1;
                    }
                });
                if stop {
                    break;
                }
            }
            (sum_ns, count)
        }));
    }

    let producer = {
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            let mut rng = rand::rng();
            barrier.wait();
            for _ in 0..N {
                std::thread::sleep(Duration::from_micros(rng.random_range(0..=10)));
                let ts = start.elapsed().as_nanos() as u64;
                p.produce(&ts);
            }
            for _ in 0..(2 * CONSUMERS) {
                p.produce(&STOP);
            }
        })
    };

    let (total_sum, total_count) = consumer_handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .fold((0u64, 0usize), |(s, c), (s2, c2)| (s + s2, c + c2));
    producer.join().unwrap();

    assert_eq!(total_count, N, "received all {N} messages");
    println!("latency ({total_count} msgs) — mean: {}ns", total_sum / total_count as u64);
}

#[test]
fn fast_forward_skips_backlog() {
    const LABEL: &str = "ff_single";
    let q: Queue<usize> = Queue::new(64, QueueType::MPMC);
    let mut p = Producer::from(q);

    for i in 0..30 {
        p.produce(&i);
    }

    q.fast_forward_collaborative_group(LABEL);

    let mut c = Consumer::new_collaborative_test(q, LABEL).without_log();

    let mut received = Vec::new();
    assert!(
        !c.consume_collaborative(|x| received.push(*x)),
        "post-fast-forward consumer must not see the backlog",
    );
    assert!(received.is_empty());

    for i in 100..105 {
        p.produce(&i);
    }
    while c.consume_collaborative(|x| received.push(*x)) {}
    assert_eq!(received, vec![100, 101, 102, 103, 104]);
}

#[test]
fn fast_forward_no_gaps_with_multiple_consumers() {
    const LABEL: &str = "ff_multi";
    const CONSUMERS: usize = 4;
    const POST: usize = 16;

    let q: Queue<usize> = Queue::new(64, QueueType::MPMC);
    let mut p = Producer::from(q);

    for i in 0..30 {
        p.produce(&i);
    }

    q.fast_forward_collaborative_group(LABEL);

    let mut consumers: Vec<_> =
        (0..CONSUMERS).map(|_| Consumer::new_collaborative_test(q, LABEL).without_log()).collect();

    for i in 100..(100 + POST) {
        p.produce(&i);
    }

    let mut received = Vec::new();
    for _ in 0..(POST * 4) {
        for c in &mut consumers {
            c.consume_collaborative(|x| received.push(*x));
        }
        if received.len() >= POST {
            break;
        }
    }

    received.sort_unstable();
    assert_eq!(
        received,
        (100..(100 + POST)).collect::<Vec<_>>(),
        "every post-fast-forward message must be delivered exactly once across the group",
    );
}

#[test]
fn collaborative_group_starts_at_session_start_or_live() {
    let q = Queue::new(16, QueueType::MPMC);
    let mut p = Producer::from(q);
    p.produce(&1u64);
    q.mark_session_start();
    p.produce(&2);
    let mut msg = 0;

    let mut first = ConsumerBare::new(q, "session_group");
    first.set_start(StartPosition::Session);
    first.try_init_collaborative();
    p.produce(&3);
    // A later member's start does not move a group that is already reading.
    let mut later = ConsumerBare::new(q, "session_group");
    later.set_start(StartPosition::Live);
    later.try_init_collaborative();
    first.try_consume(&mut msg).unwrap();
    assert_eq!(msg, 2);
    later.try_consume(&mut msg).unwrap();
    assert_eq!(msg, 3);

    let mut live = ConsumerBare::new(q, "live_group");
    live.set_start(StartPosition::Live);
    live.try_init_collaborative();
    assert_eq!(live.try_consume(&mut msg), Err(ReadError::Empty));
    p.produce(&4);
    live.try_consume(&mut msg).unwrap();
    assert_eq!(msg, 4);
}

#[test]
fn collaborative_lazy_hol_non_blocking() {
    use std::sync::atomic::AtomicBool;

    // 1. Init-time HOL: worker A initializes but never consumes; worker B must
    //    consume every produced message including slot 0.
    let q: Queue<usize> = Queue::new(32, QueueType::SPMC);
    let mut p = Producer::from(q);
    let _stalled = Consumer::new_collaborative_lazy_test(q, "hol_init").without_log();
    let mut active = Consumer::new_collaborative_lazy_test(q, "hol_init").without_log();

    for i in 0..10 {
        p.produce(&i);
    }
    let mut got = Vec::new();
    while active.consume_collaborative_lazy(|x| got.push(*x)) {}
    assert_eq!(got, (0..10).collect::<Vec<_>>());

    // 2. Post-pop HOL (`try_consume_with_epoch_collaborative_lazy`, the dcache
    //    path): worker A pops item 0 and stalls on a slow job; worker B must drain
    //    items 1..10 without waiting for worker A.
    let q: Queue<usize> = Queue::new(32, QueueType::SPMC);
    let mut p = Producer::from(q);
    let mut worker_a = Consumer::new_collaborative_lazy_test(q, "hol_epoch").without_log();
    let mut worker_b = Consumer::new_collaborative_lazy_test(q, "hol_epoch").without_log();

    p.produce(&0);
    let (&first, _, _) = worker_a.try_consume_with_epoch_collaborative_lazy().unwrap();
    assert_eq!(first, 0);

    for i in 1..10 {
        p.produce(&i);
    }
    let mut got_b = Vec::new();
    while let Ok((&val, _, _)) = worker_b.try_consume_with_epoch_collaborative_lazy() {
        got_b.push(val);
    }
    assert_eq!(got_b, (1..10).collect::<Vec<_>>());

    // 3. Callback HOL (`consume_collaborative_lazy`): worker A blocks inside its
    //    callback on item 0 while worker B processes items 1..10.
    let q: Queue<usize> = Queue::new(32, QueueType::SPMC);
    let mut p = Producer::from(q);
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(AtomicBool::new(false));
    p.produce(&0);

    let entered_a = Arc::clone(&entered);
    let release_a = Arc::clone(&release);
    let handle_a = std::thread::spawn(move || {
        let mut c = Consumer::new_collaborative_lazy_test(q, "hol_cb").without_log();
        let mut seen = usize::MAX;
        assert!(c.consume_collaborative_lazy(|x| {
            seen = *x;
            entered_a.wait();
            while !release_a.load(Ordering::Acquire) {
                std::hint::spin_loop();
            }
        }));
        seen
    });

    entered.wait();
    for i in 1..10 {
        p.produce(&i);
    }
    let mut worker_b = Consumer::new_collaborative_lazy_test(q, "hol_cb").without_log();
    let mut callback_items = Vec::new();
    while worker_b.consume_collaborative_lazy(|x| callback_items.push(*x)) {}
    assert_eq!(callback_items, (1..10).collect::<Vec<_>>());

    release.store(true, Ordering::Release);
    assert_eq!(handle_a.join().unwrap(), 0);

    // 4. Stalled-after-Empty: worker A polls an empty queue and stops polling;
    //    worker B must still consume messages produced afterward.
    let q: Queue<usize> = Queue::new(16, QueueType::SPMC);
    let mut p = Producer::from(q);
    let mut stalled_after_empty =
        Consumer::new_collaborative_lazy_test(q, "hol_empty").without_log();
    let mut peer = Consumer::new_collaborative_lazy_test(q, "hol_empty").without_log();
    assert_eq!(
        stalled_after_empty.try_consume_with_epoch_collaborative_lazy(),
        Err(ReadError::Empty)
    );
    for i in 0..5 {
        p.produce(&i);
    }
    let mut peer_got = Vec::new();
    while peer.consume_collaborative_lazy(|x| peer_got.push(*x)) {}
    assert_eq!(peer_got, [0, 1, 2, 3, 4]);
}

#[test]
fn collaborative_lazy_after_broadcast_init_reads_next_slot() {
    let q: Queue<usize> = Queue::new(8, QueueType::SPMC);
    let mut p = Producer::from(q);
    let mut c = Consumer::new(q, "mixed_bc_collab").without_log();

    // First poll initializes the consumer as broadcast (cursor is one ahead).
    assert_eq!(c.try_consume_with_epoch(), Err(ReadError::Empty));
    p.produce(&21);

    // Subsequent lazy collaborative poll must preserve the broadcast cursor
    // convention and read slot 0 instead of skipping it.
    let (&val, _, _) = c.try_consume_with_epoch_collaborative_lazy().unwrap();
    assert_eq!(val, 21);
    assert_eq!(c.try_consume_with_epoch_collaborative_lazy(), Err(ReadError::Empty));

    // Overrunning a broadcast-initialized consumer must recover instead of
    // sticking on `SpedPast` forever.
    for i in 0..20 {
        p.produce(&i);
    }
    let mut recovered = Vec::new();
    for _ in 0..16 {
        c.consume_collaborative_lazy(|x| recovered.push(*x));
    }
    assert!(!recovered.is_empty(), "broadcast-initialized consumer must recover from SpedPast");
    assert_eq!(*recovered.last().unwrap(), 19);
}

#[test]
fn collaborative_lazy_invokes_on_lap_callback() {
    static LAPS: AtomicUsize = AtomicUsize::new(0);
    fn on_lap() {
        LAPS.fetch_add(1, Ordering::Relaxed);
    }

    let q: Queue<usize> = Queue::new(4, QueueType::SPMC);
    let mut p = Producer::from(q);
    let mut c = Consumer::new_collaborative_lazy_test(q, "lazy_on_lap").without_log();
    c.set_on_lap(on_lap);

    for i in 0..10 {
        p.produce(&i);
    }
    assert!(!c.consume_collaborative_lazy(|_| {}));
    assert_eq!(LAPS.load(Ordering::Relaxed), 1);

    let mut got = Vec::new();
    while c.consume_collaborative_lazy(|x| got.push(*x)) {}
    assert_eq!(got, [6, 7, 8, 9]);
}

#[test]
fn collaborative_lazy_max_writable_msgs_matches_drained_capacity() {
    for cap in [1usize, 4] {
        let q: Queue<usize> = Queue::new(cap, QueueType::SPMC);
        let mut p = Producer::from(q);
        let mut c = Consumer::new_collaborative_lazy_test(q, "writable_collab").without_log();

        assert_eq!(p.max_writable_msgs_without_speeding_past(), cap);
        for i in 0..cap {
            p.produce(&i);
            assert_eq!(p.max_writable_msgs_without_speeding_past(), cap - (i + 1));
        }
        let mut drained = Vec::new();
        while c.consume_collaborative_lazy(|x| drained.push(*x)) {}
        assert_eq!(drained, (0..cap).collect::<Vec<_>>());
        assert_eq!(p.max_writable_msgs_without_speeding_past(), cap);
    }
}

#[test]
fn collaborative_lazy_start_position_and_fast_forward() {
    let q: Queue<u64> = Queue::new(16, QueueType::MPMC);
    let mut p = Producer::from(q);
    p.produce(&1);
    q.mark_session_start();
    p.produce(&2);

    let mut first = Consumer::new(q, "lazy_session_group").without_log();
    first.set_start(StartPosition::Session);
    let mut got = 0;
    assert!(first.consume_collaborative_lazy(|x| got = *x));
    assert_eq!(got, 2);

    p.produce(&3);
    let mut later = Consumer::new(q, "lazy_session_group").without_log();
    later.set_start(StartPosition::Live);
    assert!(later.consume_collaborative_lazy(|x| got = *x));
    assert_eq!(got, 3);

    let mut live = Consumer::new(q, "lazy_live_group").without_log();
    live.set_start(StartPosition::Live);
    assert!(!live.consume_collaborative_lazy(|x| got = *x));
    p.produce(&4);
    assert!(live.consume_collaborative_lazy(|x| got = *x));
    assert_eq!(got, 4);

    // Fast-forward before attaching lazy consumers must skip backlog and mark
    // the group lazy once they attach.
    let q_ff: Queue<usize> = Queue::new(16, QueueType::SPMC);
    let mut p_ff = Producer::from(q_ff);
    for i in 0..10 {
        p_ff.produce(&i);
    }
    q_ff.fast_forward_collaborative_group("lazy_ff");
    let mut c_ff = Consumer::new(q_ff, "lazy_ff").without_log();
    assert!(!c_ff.consume_collaborative_lazy(|_| {}));
    assert_eq!(p_ff.max_writable_msgs_without_speeding_past(), 16);
    p_ff.produce(&99);
    let mut v = 0;
    assert!(c_ff.consume_collaborative_lazy(|x| v = *x));
    assert_eq!(v, 99);
}

#[test]
fn collaborative_lazy_mpmc_out_of_order_writes() {
    let q: Queue<usize> = Queue::new(16, QueueType::MPMC);
    let inner: &InnerQueue<usize> = &q;
    let mut c1 = Consumer::new_collaborative_lazy_test(q, "mpmc_ooo").without_log();
    let mut c2 = Consumer::new_collaborative_lazy_test(q, "mpmc_ooo").without_log();

    // Reserve slots 0, 1, 2 out of order: write 1 and 2 while 0 is in flight.
    inner.header.count.fetch_add(3, Ordering::AcqRel);
    inner.load(1).write(&101);
    inner.load(2).write(&102);

    let mut received = Vec::new();
    assert!(!c1.consume_collaborative_lazy(|x| received.push(*x)));
    assert!(!c2.consume_collaborative_lazy(|x| received.push(*x)));
    assert!(received.is_empty(), "must not skip unwritten slot 0");

    // Complete slot 0 write; all three messages become visible in order.
    inner.load(0).write(&100);
    while c1.consume_collaborative_lazy(|x| received.push(*x)) ||
        c2.consume_collaborative_lazy(|x| received.push(*x))
    {}
    assert_eq!(received, [100, 101, 102]);
}

#[test]
fn collaborative_lazy_concurrent_sped_past_recovery() {
    const CAP: usize = 8;
    const WORKERS: usize = 8;
    const INITIAL: usize = 100;
    const AFTER: usize = CAP;

    // 1. Idempotent `recover_collaborative_lazy_after_error` after `SpedPast`.
    let q: Queue<usize> = Queue::new(4, QueueType::SPMC);
    let mut p = Producer::from(q);
    let mut c = Consumer::new_collaborative_lazy_test(q, "sped_epoch").without_log();
    for i in 0..7 {
        p.produce(&i);
    }
    assert_eq!(c.try_consume_with_epoch_collaborative_lazy(), Err(ReadError::SpedPast));
    c.recover_collaborative_lazy_after_error();
    let mut got = Vec::new();
    while let Ok((&v, _, _)) = c.try_consume_with_epoch_collaborative_lazy() {
        got.push(v);
    }
    assert_eq!(got, [3, 4, 5, 6]);

    // 2. Concurrent multi-worker SpedPast: 8 workers hit overrun simultaneously.
    //    Cursor must advance once via fetch_max without multi-worker overshoot,
    //    delivering every surviving in-ring slot (92..100) and all later slots.
    let q: Queue<usize> = Queue::new(CAP, QueueType::SPMC);
    let mut p = Producer::from(q);
    // Initialize every worker before producing so all start at cursor 0.
    let mut workers = Vec::with_capacity(WORKERS);
    for _ in 0..WORKERS {
        workers.push(Consumer::new_collaborative_lazy_test(q, "sped_concurrent").without_log());
    }

    for i in 0..INITIAL {
        p.produce(&i);
    }

    let barrier = Arc::new(Barrier::new(WORKERS));
    let handles: Vec<_> = workers
        .into_iter()
        .map(|mut w| {
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                let mut vals = Vec::new();
                barrier.wait();
                // Loop until queue is drained past the initial burst.
                for _ in 0..64 {
                    w.consume_collaborative_lazy(|x| vals.push(*x));
                }
                vals
            })
        })
        .collect();

    let mut recovered: Vec<usize> = handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
    recovered.sort_unstable();
    assert_eq!(
        recovered,
        ((INITIAL - CAP)..INITIAL).collect::<Vec<_>>(),
        "must deliver every surviving slot without overshoot or duplicates"
    );

    // Subsequent messages must be delivered immediately without gaps.
    let mut c_after = Consumer::new_collaborative_lazy_test(q, "sped_concurrent").without_log();
    for i in INITIAL..(INITIAL + AFTER) {
        p.produce(&i);
    }
    let mut post = Vec::new();
    while c_after.consume_collaborative_lazy(|x| post.push(*x)) {}
    assert_eq!(post, (INITIAL..(INITIAL + AFTER)).collect::<Vec<_>>());
}

fn assert_lazy_exact_delivery(
    q: Queue<usize>,
    label: &'static str,
    consumers: usize,
    total: usize,
    produce: impl FnOnce(&Barrier, &AtomicUsize),
) {
    let consumed = Arc::new(AtomicUsize::new(0));
    let seen: Arc<Vec<AtomicUsize>> = Arc::new((0..total).map(|_| AtomicUsize::new(0)).collect());
    let barrier = Arc::new(Barrier::new(consumers + 1));

    let consumer_handles: Vec<_> = (0..consumers)
        .map(|_| {
            let mut c = Consumer::new_collaborative_lazy_test(q, label);
            let consumed = Arc::clone(&consumed);
            let seen = Arc::clone(&seen);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                while consumed.load(Ordering::Acquire) < total {
                    match c.try_consume_with_epoch_collaborative_lazy() {
                        Ok((&id, _, _)) => {
                            let prev = seen[id].fetch_add(1, Ordering::Relaxed);
                            assert_eq!(prev, 0, "duplicate delivery of message {id}");
                            consumed.fetch_add(1, Ordering::Release);
                        }
                        Err(ReadError::Empty) => std::hint::spin_loop(),
                        Err(ReadError::SpedPast) => panic!("unexpected SpedPast"),
                    }
                }
            })
        })
        .collect();

    produce(&barrier, &consumed);

    for h in consumer_handles {
        h.join().unwrap();
    }
    assert_eq!(consumed.load(Ordering::Acquire), total);
    for (id, count) in seen.iter().enumerate() {
        assert_eq!(count.load(Ordering::Relaxed), 1, "message {id} not delivered exactly once");
    }
}

#[test]
fn collaborative_lazy_many_threads_exact_delivery() {
    const PRODUCERS: usize = 4;
    const CONSUMERS: usize = 8;
    const PER_PRODUCER: usize = 20_000;
    const TOTAL: usize = PRODUCERS * PER_PRODUCER;

    let q: Queue<usize> = Queue::new(TOTAL.next_power_of_two(), QueueType::MPMC);
    assert_lazy_exact_delivery(q, "many_threads_mpmc", CONSUMERS, TOTAL, |barrier, _| {
        let prod_barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let producer_handles: Vec<_> = (0..PRODUCERS)
            .map(|pid| {
                let mut p = Producer::from(q);
                let prod_barrier = Arc::clone(&prod_barrier);
                std::thread::spawn(move || {
                    prod_barrier.wait();
                    let base = pid * PER_PRODUCER;
                    for i in 0..PER_PRODUCER {
                        p.produce(&(base + i));
                    }
                })
            })
            .collect();
        barrier.wait();
        prod_barrier.wait();
        for h in producer_handles {
            h.join().unwrap();
        }
    });
}

#[test]
fn collaborative_lazy_multi_lap_wrap_around() {
    const CONSUMERS: usize = 8;
    const LAP_CAP: usize = 64;
    const BATCH: usize = LAP_CAP / 2;
    const BATCHES: usize = 1000;

    let q: Queue<usize> = Queue::new(LAP_CAP, QueueType::SPMC);
    assert_lazy_exact_delivery(
        q,
        "many_threads_laps",
        CONSUMERS,
        BATCH * BATCHES,
        |barrier, consumed| {
            let mut p = Producer::from(q);
            barrier.wait();
            for b in 0..BATCHES {
                let start = b * BATCH;
                for id in start..(start + BATCH) {
                    p.produce(&id);
                }
                let target = start + BATCH;
                while consumed.load(Ordering::Acquire) < target {
                    std::hint::spin_loop();
                }
            }
        },
    );
}

#[test]
fn lazy_then_non_lazy_reads_panic_instead_of_indexing_usize_max() {
    type Case = (&'static str, fn(&mut Consumer<usize>));
    let q: Queue<usize> = Queue::new(8, QueueType::SPMC);

    let cases: [Case; 5] = [
        ("consume", |c| {
            let _ = c.consume(|_| {});
        }),
        ("try_consume_with_epoch", |c| {
            let _ = c.try_consume_with_epoch();
        }),
        ("consume_collaborative", |c| {
            let _ = c.consume_collaborative(|_| {});
        }),
        ("try_consume_with_epoch_collaborative", |c| {
            let _ = c.try_consume_with_epoch_collaborative();
        }),
        ("consume_last", |c| {
            let _ = c.consume_last(|_| {});
        }),
    ];

    for (name, call) in cases {
        let mut c = Consumer::new(q, "lazy_mix_panic");
        assert!(!c.consume_collaborative_lazy(|_| {}));
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || call(&mut c)));
        assert!(res.is_err(), "{name} after lazy collaborative read must panic");
    }

    // Mixing eager collaborative followed by lazy collaborative must also panic.
    let mut eager = Consumer::new(q, "eager_then_lazy_panic");
    assert!(!eager.consume_collaborative(|_| {}));
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _ = eager.consume_collaborative_lazy(|_| {});
    }));
    assert!(res.is_err(), "lazy read after eager collaborative read must panic");

    // Broadcast subscription followed by lazy read and `consume_last` stays valid.
    let mut p = Producer::from(q);
    let mut bc = Consumer::new(q, "bc_lazy_last");
    bc.subscribe_broadcast();
    assert!(!bc.consume_collaborative_lazy(|_| {}));
    p.produce(&10);
    p.produce(&20);
    let mut got = None;
    assert!(bc.consume_last(|v| got = Some(*v)));
    assert_eq!(got, Some(20));
}
