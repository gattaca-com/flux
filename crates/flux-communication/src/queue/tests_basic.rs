use std::sync::atomic::Ordering;

use crate::{
    QueueError, ReadError,
    queue::{ConsumerBare, Producer, Queue, QueueHeader, QueueType, StartPosition},
};

#[test]
fn headersize() {
    assert_eq!(34880, std::mem::size_of::<QueueHeader>());
    assert_eq!(72, std::mem::size_of::<ConsumerBare<[u8; 60]>>());
}

#[test]
fn basic() {
    for typ in [QueueType::SPMC, QueueType::MPMC] {
        let q = Queue::new(16, typ);
        let mut p = Producer::from(q);
        let mut c = ConsumerBare::new_broadcast_test(q);
        p.produce(&1);
        let mut m = 0;

        assert_eq!(c.try_consume(&mut m), Ok(()));
        assert_eq!(m, 1);
        assert!(matches!(c.try_consume(&mut m), Err(ReadError::Empty)));
        for i in 0..16 {
            p.produce(&i);
        }
        for i in 0..16 {
            c.try_consume(&mut m).unwrap();
            assert_eq!(m, i);
        }

        assert!(matches!(c.try_consume(&mut m), Err(ReadError::Empty)));

        for _ in 0..20 {
            p.produce(&1);
        }

        assert!(matches!(c.try_consume(&mut m), Err(ReadError::SpedPast)));
    }
}

fn multithread(n_writers: usize, n_readers: usize, tot_messages: usize) {
    // Queue must hold all messages to prevent wrap-around: with a small ring, a
    // slow reader can overshoot the seqlock version across a lap boundary and
    // deadlock on Empty.
    let q = Queue::new(tot_messages.next_power_of_two(), QueueType::MPMC);

    let mut readhandles = Vec::new();
    for _ in 0..n_readers {
        let mut c1 = ConsumerBare::new_broadcast_test(q);
        let cons = std::thread::spawn(move || {
            let mut count = 0;
            let mut sum = 0;
            let mut m = 0;
            while count < tot_messages {
                c1.blocking_consume(&mut m);
                count += 1;
                sum += m;
            }
            assert_eq!(sum, (0..tot_messages).sum::<usize>());
        });
        readhandles.push(cons);
    }
    let mut writehandles = Vec::new();
    for n in 0..n_writers {
        let mut p1 = Producer::from(q);
        let prod1 = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            let mut c = n;
            while c < tot_messages {
                p1.produce(&c);
                c += n_writers;
                std::thread::yield_now();
            }
        });
        writehandles.push(prod1);
    }

    for h in readhandles {
        h.join().unwrap();
    }
    for h in writehandles {
        h.join().unwrap();
    }
}

#[test]
fn multithread_1_2() {
    multithread(1, 2, 100_000);
}

#[test]
fn multithread_1_4() {
    multithread(1, 4, 100_000);
}

#[test]
fn multithread_2_4() {
    multithread(2, 4, 100_000);
}

#[test]
fn multithread_4_4() {
    multithread(4, 4, 100_000);
}

#[test]
fn multithread_8_8() {
    multithread(8, 8, 100_000);
}

#[test]
fn basic_shared() {
    for typ in [QueueType::SPMC, QueueType::MPMC] {
        let path = std::path::Path::new("/dev/shm/blabla_test");
        let _ = std::fs::remove_file(path);
        let q = Queue::create_or_open_shared(path, 16, typ);
        let mut p = Producer::from(q);
        let mut c = ConsumerBare::new_broadcast_test(q);

        p.produce(&1);
        let mut m = 0;

        assert_eq!(c.try_consume(&mut m), Ok(()));
        assert_eq!(m, 1);
        assert!(matches!(c.try_consume(&mut m), Err(ReadError::Empty)));
        for i in 0..16 {
            p.produce(&i);
        }
        for i in 0..16 {
            c.try_consume(&mut m).unwrap();
            assert_eq!(m, i);
        }

        assert!(matches!(c.try_consume(&mut m), Err(ReadError::Empty)));

        for _ in 0..20 {
            p.produce(&1);
        }

        assert!(matches!(c.try_consume(&mut m), Err(ReadError::SpedPast)));
        let _ = crate::cleanup::cleanup_flink(path);
    }
}

#[test]
fn active_groups_round_trip() {
    let q = Queue::<u64>::new(16, QueueType::SPMC);
    let header: &mut QueueHeader = &mut unsafe { &mut *q.inner.cast_mut() }.header;

    // Initially no groups.
    assert!(header.active_groups().is_empty());

    // Register two groups and write cursor values.
    let cursor_a = header.find_or_insert_group("app.stream.broadcast");
    unsafe { &*cursor_a }.store(42, Ordering::Relaxed);

    let cursor_b = header.find_or_insert_group("relay.stream.collab");
    unsafe { &*cursor_b }.store(100, Ordering::Relaxed);

    let groups = header.active_groups();
    assert_eq!(groups.len(), 2);

    let (label_a, val_a) = &groups[0];
    assert_eq!(*label_a, "app.stream.broadcast");
    assert_eq!(*val_a, 42);

    let (label_b, val_b) = &groups[1];
    assert_eq!(*label_b, "relay.stream.collab");
    assert_eq!(*val_b, 100);

    // Same key returns existing slot — no duplicate.
    let cursor_a2 = header.find_or_insert_group("app.stream.broadcast");
    assert_eq!(cursor_a, cursor_a2);
    assert_eq!(header.active_groups().len(), 2);
}

#[test]
fn validate_rejects_overflowing_length_and_undefined_queue_type() {
    let q = Queue::<u64>::new(16, QueueType::SPMC);
    let header: &mut QueueHeader = &mut unsafe { &mut *q.inner.cast_mut() }.header;
    let (hash, elsize) = (header.type_hash, header.elsize);
    let mapped_len = std::mem::size_of::<QueueHeader>() + header.size_of();
    assert!(header.validate(mapped_len, hash, elsize, 0).is_ok());

    let mask = header.mask;
    header.mask = usize::MAX >> 1;
    assert!(matches!(header.validate(mapped_len, hash, elsize, 0), Err(QueueError::TooSmall)));
    header.mask = usize::MAX;
    assert!(matches!(
        header.validate(mapped_len, hash, elsize, 0),
        Err(QueueError::LengthNotPowerOfTwo)
    ));
    header.mask = mask;

    unsafe { (&raw mut header.queue_type).cast::<u8>().write(3) };
    assert!(header.validate(mapped_len, hash, elsize, 0).is_err());
}

#[test]
fn pid_from_label_parsing() {
    use super::pid_from_label;

    // Standard broadcast label with PID
    assert_eq!(pid_from_label("builder[12345].telemetry.broadcast"), Some(12345));

    // Collaborative label with PID
    assert_eq!(pid_from_label("relay[99].events.collab"), Some(99));

    // No PID bracket — legacy label
    assert_eq!(pid_from_label("builder.telemetry.broadcast"), None);

    // Empty label
    assert_eq!(pid_from_label(""), None);

    // Malformed bracket contents
    assert_eq!(pid_from_label("builder[abc].x.broadcast"), None);

    // Multiple brackets — first one is used
    assert_eq!(pid_from_label("app[1][2].x"), Some(1));
}

#[test]
fn dead_pid_slot_reclaimed() {
    let q = Queue::<u64>::new(16, QueueType::SPMC);
    let header: &mut QueueHeader = &mut unsafe { &mut *q.inner.cast_mut() }.header;

    // Fill a slot with a label referencing a PID that (almost certainly) doesn't
    // exist.
    let dead_pid_label = "ghost[999999999].stream.broadcast";
    let cursor = header.find_or_insert_group(dead_pid_label);
    unsafe { &*cursor }.store(42, Ordering::Relaxed);

    assert!(header.active_groups().is_empty());

    let new_cursor = header.find_or_insert_group("app.new.broadcast");
    assert_eq!(cursor, new_cursor);

    let groups = header.active_groups();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].0, "app.new.broadcast");
}

#[test]
fn max_writable_msgs_matches_safe_writes_before_overwrite() {
    for typ in [QueueType::SPMC, QueueType::MPMC] {
        let q = Queue::new(8, typ);
        let mut p = Producer::from(q);
        let mut c = ConsumerBare::new_broadcast_test(q);
        let mut m = 0;

        for i in 0..5 {
            p.produce(&i);
        }
        for i in 0..2 {
            c.try_consume(&mut m).unwrap();
            assert_eq!(m, i);
        }

        let writable = p.max_writable_msgs_without_speeding_past();
        assert_eq!(writable, 5);

        for i in 5..5 + writable {
            p.produce(&i);
        }
        assert_eq!(p.max_writable_msgs_without_speeding_past(), 0);

        for i in 2..10 {
            c.try_consume(&mut m).unwrap();
            assert_eq!(m, i);
        }

        assert!(matches!(c.try_consume(&mut m), Err(ReadError::Empty)));
    }
}

#[test]
fn explicit_subscription_preserves_messages_before_first_read() {
    for typ in [QueueType::SPMC, QueueType::MPMC] {
        let q = Queue::new(16, typ);
        let mut p = Producer::from(q);
        let mut subscribed = ConsumerBare::new(q, "explicit");
        let mut lazy = ConsumerBare::new(q, "lazy");
        p.produce(&0u64);
        let mut session = ConsumerBare::new(q, "session");
        session.set_start(StartPosition::Session);
        p.produce(&1u64);
        subscribed.subscribe_broadcast();
        p.produce(&2);
        subscribed.subscribe_broadcast();
        let mut msg = 0;
        subscribed.try_consume(&mut msg).unwrap();
        assert_eq!(msg, 2);
        assert_eq!(lazy.try_consume(&mut msg), Err(ReadError::Empty));
        p.produce(&3);
        subscribed.subscribe_broadcast();
        subscribed.try_consume(&mut msg).unwrap();
        assert_eq!(msg, 3);
        lazy.try_consume(&mut msg).unwrap();
        assert_eq!(msg, 3);
        for expected in 0..=3 {
            session.try_consume(&mut msg).unwrap();
            assert_eq!(msg, expected);
        }
        assert_eq!(subscribed.try_consume(&mut msg), Err(ReadError::Empty));
        for value in 0..32 {
            p.produce(&value);
        }
        assert_eq!(subscribed.try_consume(&mut msg), Err(ReadError::SpedPast));
        let mut late = ConsumerBare::new(q, "late");
        late.set_start(StartPosition::Session);
        late.try_consume(&mut msg).unwrap();
        assert_eq!(msg, 24);
    }
}

#[test]
fn shared_queue_records_session_start_at_open() {
    let path = std::path::Path::new("/dev/shm/flux_session_start_test");
    let _ = std::fs::remove_file(path);
    let created = Queue::create_or_open_shared(path, 16, QueueType::SPMC);
    let mut p = Producer::from(created);
    p.produce(&1u64);
    let opened = Queue::<u64>::open_shared(path);
    p.produce(&2);
    let mut msg = 0;
    let mut from_created = ConsumerBare::new(created, "created");
    from_created.set_start(StartPosition::Session);
    for expected in 1..=2 {
        from_created.try_consume(&mut msg).unwrap();
        assert_eq!(msg, expected);
    }
    let mut from_opened = ConsumerBare::new(opened, "opened");
    from_opened.set_start(StartPosition::Session);
    from_opened.try_consume(&mut msg).unwrap();
    assert_eq!(msg, 2);
    let _ = crate::cleanup::cleanup_flink(path);
}

#[test]
fn broadcast_cursor_advances_without_rmw() {
    let q = Queue::new(16, QueueType::SPMC);
    let mut p = Producer::from(q);
    let mut c = ConsumerBare::new_broadcast_test(q);
    assert!(c.exclusive_cursor);
    let start = unsafe { &*c.cursor }.load(Ordering::Relaxed);

    let mut m = 0;
    for i in 0..40 {
        p.produce(&i);
        c.try_consume(&mut m).unwrap();
        assert_eq!(m, i);
    }
    assert_eq!(unsafe { &*c.cursor }.load(Ordering::Relaxed), start + 40);

    let collab = ConsumerBare::new_collaborative_test(q, "broadcast_cursor_advances_without_rmw");
    assert!(!collab.exclusive_cursor);
}

#[test]
fn consumer_handles_types_with_invalid_bit_patterns() {
    use super::Consumer;
    use crate::{Seqlock, error::ReadError};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[repr(u8)]
    enum Flag {
        Off = 1,
        On = 2,
    }

    let bq = Queue::<bool>::new(4, QueueType::SPMC);
    let mut bp = Producer::from(bq);
    let mut bc = Consumer::new_broadcast_test(bq);
    let bc_copy = bc;
    assert!(!format!("{bc_copy:?}").is_empty());
    assert!(!bc.consume(|_| unreachable!()));
    assert!(!bc.consume_last(|_| unreachable!()));

    bp.produce(&true);
    let mut seen = None;
    assert!(bc.consume(|v| seen = Some(*v)));
    assert_eq!(seen, Some(true));

    bp.produce(&false);
    let (val, _, _) = bc.try_consume_with_epoch().unwrap();
    assert!(!*val);

    let eq = Queue::<Flag>::new(4, QueueType::SPMC);
    let mut ep = Producer::from(eq);
    let mut ec = Consumer::new_collaborative_test(eq, "flag_eager");
    let mut lc = Consumer::new_collaborative_lazy_test(eq, "flag_lazy");
    assert!(!format!("{ec:?}").is_empty());
    assert!(!format!("{lc:?}").is_empty());
    assert!(!ec.consume_collaborative(|_| unreachable!()));
    assert!(!lc.consume_collaborative_lazy(|_| unreachable!()));

    ep.produce(&Flag::On);
    let mut eager_got = None;
    assert!(ec.consume_collaborative(|v| eager_got = Some(*v)));
    assert_eq!(eager_got, Some(Flag::On));

    let mut lazy_got = None;
    assert!(lc.consume_collaborative_lazy(|v| lazy_got = Some(*v)));
    assert_eq!(lazy_got, Some(Flag::On));

    ep.produce(&Flag::Off);
    assert_eq!(*ec.try_consume_with_epoch_collaborative().unwrap().0, Flag::Off);
    assert_eq!(*lc.try_consume_with_epoch_collaborative_lazy().unwrap().0, Flag::Off);

    // Public `read_with_version` must reject unwritten (0) and odd versions.
    let lock = Seqlock::new(Flag::On);
    let mut out = Flag::Off;
    lock.set_version_unsafe(0);
    assert_eq!(lock.read_with_version(&mut out, 0), Err(ReadError::Empty));
    lock.set_version_unsafe(3);
    assert_eq!(lock.read_with_version(&mut out, 3), Err(ReadError::Empty));
    assert_eq!(out, Flag::Off);
}
