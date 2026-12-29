use flux::{
    communication::{Timer, cleanup_shmem},
    timing::Nanos,
    utils::directories::shmem_dir,
};
use flux_timekeeper::timekeeper::TimeKeeper;

const APP_NAME: &str = "timekeeper-idle-timers-test";

fn shm_mapping_count() -> usize {
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    maps.lines().filter(|line| line.contains("/dev/shm/")).count()
}

#[test]
fn rescans_reuse_the_queues_of_idle_timers() {
    let shmem = shmem_dir(APP_NAME);
    cleanup_shmem(&shmem);
    let _timer = Timer::new(APP_NAME, "idle");
    let mut timekeeper = TimeKeeper::default();

    timekeeper.check_new_queues(APP_NAME);
    let mappings_after_first_scan = shm_mapping_count();
    for _ in 0..3 {
        timekeeper.check_new_queues(APP_NAME);
    }
    let mappings_after_rescans = shm_mapping_count();
    let listed_while_idle = timekeeper.timers.len();

    // Replacing an idle timer's backing queues must still be picked up on rescan.
    cleanup_shmem(&shmem);
    let mut timer = Timer::new(APP_NAME, "idle");
    timer.emit_processing_from_nanos(Nanos(0), Nanos(1_000));
    timekeeper.check_new_queues(APP_NAME);
    cleanup_shmem(&shmem);

    assert_eq!(mappings_after_rescans, mappings_after_first_scan);
    assert_eq!(listed_while_idle, 0);
    assert!(timekeeper.timers.contains_key("idle"));
}
