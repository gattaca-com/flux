use shared_memory::ShmemError;
use thiserror::Error;

#[derive(Error, Debug, Copy, Clone, PartialEq, Eq)]
pub enum EmptyError {
    #[error("Lock empty")]
    Empty,
}

#[derive(Error, Debug, Copy, Clone, PartialEq, Eq)]
#[repr(u8)]
pub enum ReadError {
    #[error("Got sped past")]
    SpedPast,
    #[error("Lock empty")]
    Empty,
}

#[derive(Error, Debug)]
#[repr(u8)]
pub enum QueueError {
    #[error("Queue not initialized or header invalid")]
    UnInitialized,
    #[error("Queue length not power of two")]
    LengthNotPowerOfTwo,
    #[error("Segment has no queue header magic (not a queue, or created before queue identity)")]
    MissingMagic,
    #[error("Queue header version changed from {0} to {1}")]
    HeaderVersionChanged(u32, u32),
    #[error("Element type hash changed from {0:#018x} to {1:#018x}")]
    TypeHashChanged(u64, u64),
    #[error("Queue type changed from {0:?} to {1:?}")]
    QueueTypeChanged(crate::queue::QueueType, crate::queue::QueueType),
    #[error(
        "Element size changed from {0} to {1}. Need to reinit the queue after detaching processes"
    )]
    ElementSizeChanged(usize, usize),
    #[error("Element at {0} poisoned. Need to reinit the queue after detaching processes")]
    ElementPoisoned(usize),
    #[error("Shared memory file does not exist")]
    NonExistingFile,
    #[error("Preexisting shared memory too small")]
    TooSmall,
    #[error("Segment is {0} bytes, expected {1}")]
    SizeChanged(usize, usize),
    #[error("Shmem error")]
    ShmemError(#[from] ShmemError),
}
