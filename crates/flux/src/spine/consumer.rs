use std::{
    ops::Deref,
    path::{Path, PathBuf},
};

use flux_timing::{Instant, InternalMessage};
use flux_utils::{DCachePtr, ShortTypename, short_typename};

use crate::{
    Timer,
    communication::{ReadError, ShmemData, queue},
    spine::{DCacheMsg, FluxSpine, SpineProducers, SpineQueue},
    tile::{Tile, TileInfo, TileName},
};

const PRODUCER_TIMER_SLOTS: usize = 256;
const UNKNOWN_PRODUCER_TIMER_SLOT: usize = PRODUCER_TIMER_SLOTS - 1;

#[derive(Clone, Copy, Debug)]
enum ConsumerTimerKey {
    Single,
    Producer(usize),
}

#[derive(Clone, Debug)]
struct ProducerTimerConfig {
    base_dir: PathBuf,
    app_name: &'static str,
    consumer_name: TileName,
    message_name: ShortTypename,
    tile_info: ShmemData<TileInfo>,
}

impl ProducerTimerConfig {
    fn new<D, S>(
        base_dir: D,
        consumer_name: TileName,
        message_name: ShortTypename,
        tile_info: ShmemData<TileInfo>,
    ) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
    {
        Self {
            base_dir: base_dir.as_ref().to_path_buf(),
            app_name: S::app_name(),
            consumer_name,
            message_name,
            tile_info,
        }
    }

    fn single_timer(&self) -> Timer {
        self.new_timer(None)
    }

    fn new_timer(&self, producer_name: Option<String>) -> Timer {
        let name = producer_name.map_or_else(
            || format!("{}-{}", self.consumer_name, self.message_name),
            |producer_name| {
                format!("{}-{}-{}", self.consumer_name, producer_name, self.message_name)
            },
        );
        Timer::new_with_base_dir(&self.base_dir, self.app_name, name)
    }

    fn producer_name(&self, slot: usize) -> String {
        self.tile_info
            .tiles
            .get(slot)
            .filter(|name| !name.is_empty())
            .map_or_else(|| format!("producer-{slot}"), ToString::to_string)
    }
}

#[derive(Clone, Debug)]
enum ConsumerTimers {
    Single(Timer),
    PerProducer { config: ProducerTimerConfig, timers: Box<[Option<Timer>]> },
}

impl ConsumerTimers {
    fn single<D, S>(base_dir: D, consumer_name: TileName, message_name: ShortTypename) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
    {
        Self::Single(Timer::new_with_base_dir(
            base_dir,
            S::app_name(),
            format!("{consumer_name}-{message_name}"),
        ))
    }

    fn single_from_config(config: &ProducerTimerConfig) -> Self {
        Self::Single(config.single_timer())
    }

    fn per_producer<D, S>(
        base_dir: D,
        consumer_name: TileName,
        message_name: ShortTypename,
        tile_info: ShmemData<TileInfo>,
    ) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
    {
        Self::per_producer_from_config(ProducerTimerConfig::new::<_, S>(
            base_dir,
            consumer_name,
            message_name,
            tile_info,
        ))
    }

    fn per_producer_from_config(config: ProducerTimerConfig) -> Self {
        Self::PerProducer { config, timers: vec![None; PRODUCER_TIMER_SLOTS].into_boxed_slice() }
    }

    fn producer_slot(tile_id: u16) -> usize {
        let tile_id = usize::from(tile_id);
        if tile_id < UNKNOWN_PRODUCER_TIMER_SLOT { tile_id } else { UNKNOWN_PRODUCER_TIMER_SLOT }
    }

    fn timer_mut(&mut self, key: ConsumerTimerKey) -> &mut Timer {
        match self {
            Self::Single(timer) => timer,
            Self::PerProducer { config, timers } => {
                let ConsumerTimerKey::Producer(slot) = key else {
                    unreachable!("single timer key used with per-producer timers")
                };
                if timers[slot].is_none() {
                    let producer_name = if slot == UNKNOWN_PRODUCER_TIMER_SLOT {
                        "unknown-producer".to_owned()
                    } else {
                        config.producer_name(slot)
                    };
                    timers[slot] = Some(config.new_timer(Some(producer_name)));
                }
                timers[slot].as_mut().expect("timer was just initialised")
            }
        }
    }

    fn start_for<T>(&mut self, msg: &InternalMessage<T>) -> ConsumerTimerKey {
        let key = match self {
            Self::Single(_) => ConsumerTimerKey::Single,
            Self::PerProducer { .. } => {
                ConsumerTimerKey::Producer(Self::producer_slot(msg.tile_id()))
            }
        };
        self.timer_mut(key).start();
        key
    }

    fn record_processing_and_latency_from(&mut self, key: ConsumerTimerKey, ingestion_t: Instant) {
        self.timer_mut(key).record_processing_and_latency_from(ingestion_t);
    }
}

#[derive(Clone, Debug)]
pub struct SpineConsumer<T: 'static + Copy> {
    timers: ConsumerTimers,
    producer_timer_config: Option<ProducerTimerConfig>,
    ad_hoc_producer_timers: Option<ConsumerTimers>,
    pub inner: queue::Consumer<InternalMessage<T>>,
}

impl<T: 'static + Copy> Deref for SpineConsumer<T> {
    type Target = queue::Consumer<InternalMessage<T>>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<T: 'static + Copy> SpineConsumer<T> {
    #[inline]
    pub fn attach<D, S, Tl>(base_dir: D, tile: &Tl, queue: SpineQueue<T>) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
        Tl: Tile<S>,
    {
        let label = tile.name();
        let timer_label: &'static str = Box::leak(label.as_str().to_owned().into_boxed_str());
        let timers = ConsumerTimers::single::<_, S>(base_dir, label, short_typename::<T>());

        Self {
            timers,
            producer_timer_config: None,
            ad_hoc_producer_timers: None,
            inner: queue::Consumer::new(queue, timer_label),
        }
    }

    #[inline]
    pub fn attach_with_tile_info<D, S, Tl>(
        base_dir: D,
        tile: &Tl,
        queue: SpineQueue<T>,
        tile_info: ShmemData<TileInfo>,
    ) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
        Tl: Tile<S>,
    {
        let label = tile.name();
        let timer_label: &'static str = Box::leak(label.as_str().to_owned().into_boxed_str());
        let config =
            ProducerTimerConfig::new::<_, S>(base_dir, label, short_typename::<T>(), tile_info);
        let timers = ConsumerTimers::single_from_config(&config);

        Self {
            timers,
            producer_timer_config: Some(config),
            ad_hoc_producer_timers: None,
            inner: queue::Consumer::new(queue, timer_label),
        }
    }

    #[inline]
    pub fn attach_with_producer_timers<D, S, Tl>(
        base_dir: D,
        tile: &Tl,
        queue: SpineQueue<T>,
        tile_info: ShmemData<TileInfo>,
    ) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
        Tl: Tile<S>,
    {
        let label = tile.name();
        let timer_label: &'static str = Box::leak(label.as_str().to_owned().into_boxed_str());
        let config =
            ProducerTimerConfig::new::<_, S>(base_dir, label, short_typename::<T>(), tile_info);
        let timers = ConsumerTimers::per_producer_from_config(config.clone());

        Self {
            timers,
            producer_timer_config: Some(config),
            ad_hoc_producer_timers: None,
            inner: queue::Consumer::new(queue, timer_label),
        }
    }

    #[inline]
    fn producer_timers_or_init<'a>(
        timers: &'a mut ConsumerTimers,
        producer_timer_config: Option<&ProducerTimerConfig>,
        ad_hoc_producer_timers: &'a mut Option<ConsumerTimers>,
    ) -> &'a mut ConsumerTimers {
        if matches!(timers, ConsumerTimers::PerProducer { .. }) {
            return timers;
        }

        ad_hoc_producer_timers.get_or_insert_with(|| {
            let config = producer_timer_config
                .cloned()
                .expect("producer timer metadata unavailable for this consumer");
            ConsumerTimers::per_producer_from_config(config)
        })
    }

    #[inline]
    pub fn consume<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(T, &mut P),
    {
        self.inner.consume(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m.into_data(), producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_with_producer_timers<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(T, &mut P),
    {
        let Self { timers, producer_timer_config, ad_hoc_producer_timers, inner } = self;
        let timers = Self::producer_timers_or_init(
            timers,
            producer_timer_config.as_ref(),
            ad_hoc_producer_timers,
        );

        inner.consume(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = timers.start_for(m);
            f(m.into_data(), producers);
            timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_maybe_track<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(T, &mut P) -> bool,
    {
        self.inner.consume(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            if f(m.into_data(), producers) {
                self.timers.record_processing_and_latency_from(
                    timer,
                    producers.timestamp().ingestion_t.into(),
                );
            }
        })
    }

    #[inline]
    pub fn consume_filtered<P, F, Pred>(
        &mut self,
        producers: &mut P,
        predicate: Pred,
        mut f: F,
    ) -> bool
    where
        P: SpineProducers,
        F: FnMut(T, &mut P),
        Pred: Fn(&T) -> bool,
    {
        self.inner.consume(|m| {
            if !predicate(m) {
                return;
            }
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m.into_data(), producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_collaborative<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(T, &mut P),
    {
        self.inner.consume_collaborative(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m.into_data(), producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_collaborative_lazy<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(T, &mut P),
    {
        self.inner.consume_collaborative_lazy(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m.into_data(), producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_last<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(T, &mut P),
    {
        self.inner.consume_last(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m.into_data(), producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_internal_message<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(&mut InternalMessage<T>, &mut P),
    {
        self.inner.consume(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m, producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_internal_message_maybe_track<P, F>(
        &mut self,
        producers: &mut P,
        mut f: F,
    ) -> bool
    where
        P: SpineProducers,
        F: FnMut(&mut InternalMessage<T>, &mut P) -> bool,
    {
        self.inner.consume(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            if f(m, producers) {
                self.timers.record_processing_and_latency_from(
                    timer,
                    producers.timestamp().ingestion_t.into(),
                );
            }
        })
    }

    #[inline]
    pub fn consume_internal_message_filtered<P, F, Pred>(
        &mut self,
        producers: &mut P,
        predicate: Pred,
        mut f: F,
    ) -> bool
    where
        P: SpineProducers,
        F: FnMut(&mut InternalMessage<T>, &mut P),
        Pred: Fn(&InternalMessage<T>) -> bool,
    {
        self.inner.consume(|m| {
            if !predicate(m) {
                return;
            }
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m, producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_internal_message_last<P, F>(&mut self, producers: &mut P, mut f: F) -> bool
    where
        P: SpineProducers,
        F: FnMut(&mut InternalMessage<T>, &mut P),
    {
        self.inner.consume_last(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            f(m, producers);
            self.timers.record_processing_and_latency_from(
                timer,
                producers.timestamp().ingestion_t.into(),
            );
        })
    }

    #[inline]
    pub fn consume_internal_message_last_maybe_track<P, F>(
        &mut self,
        producers: &mut P,
        mut f: F,
    ) -> bool
    where
        P: SpineProducers,
        F: FnMut(&mut InternalMessage<T>, &mut P) -> bool,
    {
        self.inner.consume_last(|m| {
            *producers.timestamp_mut().ingestion_t_mut() = m.ingestion_time();
            let timer = self.timers.start_for(m);
            if f(m, producers) {
                self.timers.record_processing_and_latency_from(
                    timer,
                    producers.timestamp().ingestion_t.into(),
                );
            }
        })
    }
}

#[derive(Debug)]
pub enum DCacheRead<T, R> {
    Ok((T, R)),
    /// Message consumed but no dcache ref present; payload not read.
    NoRef(T),
    /// Consumer got sped past.
    SpedPast,
    /// A message was dequeued but the payload could not be safely read
    /// (producer lapped the consumer in either the queue seqlock or dcache).
    Lost(T),
}

#[derive(Clone, Copy, Debug)]
#[repr(C, align(64))]
struct AlignedChunk([u8; 64]);

#[derive(Debug)]
pub struct SpineDCacheConsumer<T: 'static + Copy> {
    timers: ConsumerTimers,
    pub inner: queue::Consumer<InternalMessage<DCacheMsg<T>>>,
    dcache: DCachePtr,
    /// Reusable 64-byte-aligned buffer for staging and validating dcache
    /// payloads before exposing bytes to user callbacks, preserving `DCache`'s
    /// cacheline alignment while preventing torn reads from reaching callbacks.
    scratch: Vec<AlignedChunk>,
}

impl<T: 'static + Copy> Clone for SpineDCacheConsumer<T> {
    fn clone(&self) -> Self {
        Self {
            timers: self.timers.clone(),
            inner: self.inner,
            dcache: self.dcache,
            scratch: Vec::new(),
        }
    }
}

impl<T: 'static + Copy> Deref for SpineDCacheConsumer<T> {
    type Target = queue::Consumer<InternalMessage<DCacheMsg<T>>>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<T: 'static + Copy> SpineDCacheConsumer<T> {
    #[inline]
    pub fn attach<D, S, Tl>(
        base_dir: D,
        tile: &Tl,
        queue: SpineQueue<DCacheMsg<T>>,
        dcache: DCachePtr,
    ) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
        Tl: Tile<S>,
    {
        let label = tile.name();
        let timer_label: &'static str = Box::leak(label.as_str().to_owned().into_boxed_str());
        let timers = ConsumerTimers::single::<_, S>(base_dir, label, short_typename::<T>());
        Self {
            timers,
            inner: queue::Consumer::new(queue, timer_label),
            dcache,
            scratch: Vec::new(),
        }
    }

    #[inline]
    pub fn attach_with_producer_timers<D, S, Tl>(
        base_dir: D,
        tile: &Tl,
        queue: SpineQueue<DCacheMsg<T>>,
        dcache: DCachePtr,
        tile_info: ShmemData<TileInfo>,
    ) -> Self
    where
        D: AsRef<Path>,
        S: FluxSpine,
        Tl: Tile<S>,
    {
        let label = tile.name();
        let timer_label: &'static str = Box::leak(label.as_str().to_owned().into_boxed_str());
        let timers =
            ConsumerTimers::per_producer::<_, S>(base_dir, label, short_typename::<T>(), tile_info);
        Self {
            timers,
            inner: queue::Consumer::new(queue, timer_label),
            dcache,
            scratch: Vec::new(),
        }
    }

    #[inline]
    pub(crate) fn consume<P, R, F>(
        &mut self,
        producers: &mut P,
        mut read: F,
    ) -> Option<DCacheRead<T, R>>
    where
        P: SpineProducers,
        F: FnMut(T, &[u8]) -> R,
    {
        self.consume_internal_message(producers, |msg, payload| read(**msg, payload)).map(|res| {
            match res {
                DCacheRead::Ok((msg, r)) => DCacheRead::Ok((msg.into_data(), r)),
                DCacheRead::Lost(msg) => DCacheRead::Lost(msg.into_data()),
                DCacheRead::NoRef(msg) => DCacheRead::NoRef(msg.into_data()),
                DCacheRead::SpedPast => DCacheRead::SpedPast,
            }
        })
    }

    #[inline]
    pub(crate) fn consume_collaborative<P, R, F>(
        &mut self,
        producers: &mut P,
        mut read: F,
    ) -> Option<DCacheRead<T, R>>
    where
        P: SpineProducers,
        F: FnMut(T, &[u8], &mut P) -> R,
    {
        self.consume_collaborative_internal_message(producers, |msg, payload, p| {
            read(**msg, payload, p)
        })
        .map(Self::unwrap_dcache_read)
    }

    #[inline]
    pub(crate) fn consume_collaborative_lazy<P, R, F>(
        &mut self,
        producers: &mut P,
        mut read: F,
    ) -> Option<DCacheRead<T, R>>
    where
        P: SpineProducers,
        F: FnMut(T, &[u8], &mut P) -> R,
    {
        self.consume_collaborative_lazy_internal_message(producers, |msg, payload, p| {
            read(**msg, payload, p)
        })
        .map(Self::unwrap_dcache_read)
    }

    #[inline]
    fn unwrap_dcache_read<R>(res: DCacheRead<InternalMessage<T>, R>) -> DCacheRead<T, R> {
        match res {
            DCacheRead::Ok((msg, r)) => DCacheRead::Ok((msg.into_data(), r)),
            DCacheRead::Lost(msg) => DCacheRead::Lost(msg.into_data()),
            DCacheRead::NoRef(msg) => DCacheRead::NoRef(msg.into_data()),
            DCacheRead::SpedPast => DCacheRead::SpedPast,
        }
    }

    #[inline]
    pub(crate) fn consume_collaborative_internal_message<P, R, F>(
        &mut self,
        producers: &mut P,
        read: F,
    ) -> Option<DCacheRead<InternalMessage<T>, R>>
    where
        P: SpineProducers,
        F: FnMut(&InternalMessage<T>, &[u8], &mut P) -> R,
    {
        let res = self.inner.try_consume_with_epoch_collaborative().map(|(&m, p, v)| (m, p, v));
        self.finish_collaborative_dcache(res, false, producers, read)
    }

    #[inline]
    pub(crate) fn consume_collaborative_lazy_internal_message<P, R, F>(
        &mut self,
        producers: &mut P,
        read: F,
    ) -> Option<DCacheRead<InternalMessage<T>, R>>
    where
        P: SpineProducers,
        F: FnMut(&InternalMessage<T>, &[u8], &mut P) -> R,
    {
        let res =
            self.inner.try_consume_with_epoch_collaborative_lazy().map(|(&m, p, v)| (m, p, v));
        self.finish_collaborative_dcache(res, true, producers, read)
    }

    #[inline]
    fn stage_dcache_payload(
        &mut self,
        dref: flux_utils::DCacheRef,
        slot_pos: usize,
        slot_ver: u64,
    ) -> Option<&[u8]> {
        if self.inner.slot_version(slot_pos) != slot_ver {
            return None;
        }
        if dref.len > self.dcache.capacity() {
            return None;
        }
        let chunks = dref.len.div_ceil(64);
        if self.scratch.len() < chunks {
            self.scratch.resize(chunks, AlignedChunk([0; 64]));
        }
        // SAFETY: `AlignedChunk` is `#[repr(C, align(64))]` wrapping `[u8; 64]`,
        // all bytes are initialized, and `chunks * 64 >= dref.len`.
        let dst = unsafe {
            std::slice::from_raw_parts_mut(self.scratch.as_mut_ptr().cast::<u8>(), dref.len)
        };
        if self.dcache.read_checked(dref, dst).is_err() {
            return None;
        }
        if self.inner.slot_version(slot_pos) != slot_ver {
            return None;
        }
        Some(unsafe { std::slice::from_raw_parts(self.scratch.as_ptr().cast::<u8>(), dref.len) })
    }

    #[inline]
    fn finish_collaborative_dcache<P, R, F>(
        &mut self,
        res: Result<(InternalMessage<DCacheMsg<T>>, usize, u64), ReadError>,
        lazy: bool,
        producers: &mut P,
        mut read: F,
    ) -> Option<DCacheRead<InternalMessage<T>, R>>
    where
        P: SpineProducers,
        F: FnMut(&InternalMessage<T>, &[u8], &mut P) -> R,
    {
        Some(match res {
            Ok((msg, slot_pos, slot_ver)) => {
                let ingestion_t = msg.ingestion_time();
                *producers.timestamp_mut().ingestion_t_mut() = ingestion_t;
                let dref = msg.data().dref;
                if dref.is_none() {
                    return Some(DCacheRead::NoRef(msg.with_data(msg.data().data)));
                }
                let user_msg = msg.with_data(msg.data().data);
                let timer = self.timers.start_for(&msg);
                let Some(payload) = self.stage_dcache_payload(dref, slot_pos, slot_ver) else {
                    return Some(DCacheRead::Lost(user_msg));
                };
                let extracted = read(&user_msg, payload, &mut *producers);
                self.timers.record_processing_and_latency_from(timer, ingestion_t.into());
                DCacheRead::Ok((user_msg, extracted))
            }
            Err(ReadError::SpedPast) => {
                if lazy {
                    self.inner.recover_collaborative_lazy_after_error();
                } else {
                    self.inner.recover_collaborative_after_error();
                }
                DCacheRead::SpedPast
            }
            Err(ReadError::Empty) => return None,
        })
    }

    /// Consumes the metadata header of a dcache-backed message without staging
    /// or copying its dcache payload (for consumers such as gatherers that only
    /// inspect the descriptor/metadata).
    #[inline]
    pub(crate) fn consume_metadata_internal_message<P>(
        &mut self,
        producers: &mut P,
    ) -> Option<Result<InternalMessage<T>, ReadError>>
    where
        P: SpineProducers,
    {
        match self.inner.try_consume_with_epoch() {
            Ok((&msg, _, _)) => {
                let ingestion_t = msg.ingestion_time();
                *producers.timestamp_mut().ingestion_t_mut() = ingestion_t;
                let timer = self.timers.start_for(&msg);
                let user_msg = msg.with_data(msg.data().data);
                self.timers.record_processing_and_latency_from(timer, ingestion_t.into());
                Some(Ok(user_msg))
            }
            Err(ReadError::SpedPast) => {
                self.inner.reset();
                Some(Err(ReadError::SpedPast))
            }
            Err(ReadError::Empty) => None,
        }
    }

    #[inline]
    pub(crate) fn consume_internal_message<P, R, F>(
        &mut self,
        producers: &mut P,
        mut read: F,
    ) -> Option<DCacheRead<InternalMessage<T>, R>>
    where
        P: SpineProducers,
        F: FnMut(&InternalMessage<T>, &[u8]) -> R,
    {
        match self.inner.try_consume_with_epoch() {
            Ok((&msg, slot_pos, slot_ver)) => {
                let ingestion_t = msg.ingestion_time();
                *producers.timestamp_mut().ingestion_t_mut() = ingestion_t;
                let dref = msg.data().dref;
                if dref.is_none() {
                    return Some(DCacheRead::NoRef(msg.with_data(msg.data().data)));
                }
                let user_msg = msg.with_data(msg.data().data);
                let timer = self.timers.start_for(&msg);
                let Some(payload) = self.stage_dcache_payload(dref, slot_pos, slot_ver) else {
                    return Some(DCacheRead::Lost(user_msg));
                };
                let extracted = read(&user_msg, payload);
                self.timers.record_processing_and_latency_from(timer, ingestion_t.into());
                Some(DCacheRead::Ok((user_msg, extracted)))
            }
            Err(ReadError::SpedPast) => {
                self.inner.reset();
                Some(DCacheRead::SpedPast)
            }
            Err(ReadError::Empty) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use flux_communication::queue::{Producer, Queue, QueueType};
    use flux_timing::TrackingTimestamp;
    use flux_utils::{DCache, DCachePtr};

    use super::*;

    struct DummyProducers(TrackingTimestamp);

    impl SpineProducers for DummyProducers {
        fn timestamp(&self) -> &TrackingTimestamp {
            &self.0
        }

        fn timestamp_mut(&mut self) -> &mut TrackingTimestamp {
            &mut self.0
        }
    }

    #[test]
    fn torn_dcache_slot_never_invokes_callback() {
        let dir = tempfile::tempdir().unwrap();
        let q = Queue::<InternalMessage<DCacheMsg<u64>>>::new(2, QueueType::SPMC);
        let dcache = DCache::new_with_mtu(256, 64);
        let dcache_ptr = unsafe { DCachePtr::from_raw(std::sync::Arc::as_ptr(&dcache)) };

        let mut producer = Producer::from(q);
        let dref = dcache.write(8, |s| s.copy_from_slice(b"original")).unwrap();
        let msg = InternalMessage::new(TrackingTimestamp::default(), DCacheMsg::new(7, Some(dref)));
        producer.produce(&msg);

        let timers = ConsumerTimers::Single(Timer::new_with_base_dir(
            dir.path(),
            "dcache-torn-test",
            "test-timer",
        ));
        let mut consumer = SpineDCacheConsumer {
            timers,
            inner: queue::Consumer::new(q, "torn-test"),
            dcache: dcache_ptr,
            scratch: Vec::new(),
        };
        let mut producers = DummyProducers(TrackingTimestamp::default());

        // Matching version delivers 64-byte-aligned verified payload bytes.
        let mut seen = Vec::new();
        let mut ptr_addr = 0usize;
        let ok = consumer.finish_collaborative_dcache(
            Ok((msg, 0, 2)),
            false,
            &mut producers,
            |_, payload, _| {
                ptr_addr = payload.as_ptr() as usize;
                seen.extend_from_slice(payload);
            },
        );
        assert!(matches!(ok, Some(DCacheRead::Ok((m, ()))) if *m == 7));
        assert_eq!(&seen, b"original");
        assert_eq!(ptr_addr % 64, 0, "staged payload must remain 64-byte aligned");

        // Advance ONLY `dcache` past a full lap while slot 0's seqlock version
        // stays unchanged (e.g., MPMC wrap-ahead or direct dcache write): must
        // return `Lost` and never invoke the callback.
        for _ in 0..4 {
            dcache.write(64, |s| s.fill(0xCC)).unwrap();
        }
        assert_eq!(consumer.inner.slot_version(0), 2);
        let mut called_on_dcache_lap = false;
        let lost_dcache = consumer.finish_collaborative_dcache(
            Ok((msg, 0, 2)),
            false,
            &mut producers,
            |_, _, _| {
                called_on_dcache_lap = true;
            },
        );
        assert!(matches!(lost_dcache, Some(DCacheRead::Lost(m)) if *m == 7));
        assert!(!called_on_dcache_lap, "callback must never run on a lapped dcache slot");

        // Also advance slot 0 past version 2 (producer wrapped queue slot) and
        // ensure the callback never runs.
        let dref2 = dcache.write(8, |s| s.copy_from_slice(b"lapped!!")).unwrap();
        let msg2 =
            InternalMessage::new(TrackingTimestamp::default(), DCacheMsg::new(8, Some(dref2)));
        producer.produce(&msg2);
        producer.produce(&msg2);
        assert_ne!(consumer.inner.slot_version(0), 2);

        let mut called = false;
        let lost = consumer.finish_collaborative_dcache(
            Ok((msg, 0, 2)),
            false,
            &mut producers,
            |_, _, _| {
                called = true;
            },
        );
        assert!(matches!(lost, Some(DCacheRead::Lost(m)) if *m == 7));
        assert!(!called, "user callback must never run on a lapped/torn dcache slot");
    }
}
