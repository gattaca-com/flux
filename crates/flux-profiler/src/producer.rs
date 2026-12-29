use std::cell::Cell;

use flux_communication::queue::Producer;
use flux_utils::get_tid;

#[cfg(feature = "alloc-profile")]
use super::allocator::{self, AllocSample};
#[cfg(feature = "perf")]
use super::perf::{PerfSample, read};
use super::{mark::Mark, queue_dir::QUEUE_DIR};

thread_local! {
    // Copy cell with no TLS destructor: a guard stored in another thread-local
    // may drop after other TLS destructors have run, and the leaked Producers
    // stays valid for process lifetime alongside its shmem rings.
    static PRODUCERS: Cell<Option<&'static Producers>> = const { Cell::new(None) };
}

pub(crate) struct Producers {
    marks: Producer<Mark>,
    #[cfg(feature = "perf")]
    perf: Producer<PerfSample>,
    #[cfg(feature = "alloc-profile")]
    alloc: Producer<AllocSample>,
}

impl Producers {
    fn for_current_thread() -> Self {
        let dir = QUEUE_DIR.get().expect("enable_profiler locks the queue dir before production");
        let token = thread_token();
        // Create companion sample rings before the marks ring: readers discover
        // threads via the marks ring and look up the sample rings once.
        #[cfg(feature = "perf")]
        let perf = Producer::from(dir.ring::<PerfSample>(&token));
        #[cfg(feature = "alloc-profile")]
        let alloc = Producer::from(dir.ring::<AllocSample>(&token));
        let marks = Producer::from(dir.ring::<Mark>(&token));
        Self {
            marks,
            #[cfg(feature = "perf")]
            perf,
            #[cfg(feature = "alloc-profile")]
            alloc,
        }
    }

    #[inline]
    pub(crate) fn push(&self, mark: Mark) {
        // Rings arrive freshly created (never adopted from a crashed writer),
        // so the per-call unpoison pass of plain `produce` is unnecessary.
        self.marks.produce_without_first(&mark);
        #[cfg(feature = "perf")]
        self.perf.produce_without_first(&read().unwrap_or_default());
        #[cfg(feature = "alloc-profile")]
        self.alloc.produce_without_first(&allocator::read());
    }
}

fn thread_token() -> String {
    let thread = std::thread::current();
    let name = thread.name().map_or_else(|| format!("{:?}", thread.id()), ToOwned::to_owned);
    format!("{name}-{}", get_tid())
}

#[inline]
pub(crate) fn thread_producers() -> Option<&'static Producers> {
    QUEUE_DIR.get()?;
    PRODUCERS.with(|cell| Some(cell.get().unwrap_or_else(|| init_thread_producers(cell))))
}

#[cold]
fn init_thread_producers(cell: &Cell<Option<&'static Producers>>) -> &'static Producers {
    let producers = Box::leak(Box::new(Producers::for_current_thread()));
    cell.set(Some(producers));
    producers
}
