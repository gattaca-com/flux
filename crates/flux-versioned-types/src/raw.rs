//! One wire and disk format for batches of versioned leaves. The bytes of a
//! [`Blob`] are the format: send `as_bytes`, receive `from_bytes`, a file is
//! concatenated blobs.
//!
//! ```text
//! [BlobHeader 144 B][user metadata, padded to 8][zstd( [TrackingTimestampWire x n][Leaf x n] )]
//! ```
//!
//! `type_hash` is the plain `TYPE_HASH` of the version that wrote the blob (no
//! XOR). `version` pins the header, timestamp record, and zstd; bump it when
//! any of them change.

use std::{collections::VecDeque, mem::MaybeUninit};

use byte_stable::ByteStable;
use flux_timing::{IngestionTime, InternalMessage, Nanos};
use flux_utils::{ArrayStr, TruncatingVec};
use rustc_hash::FxHashMap;
use zstd::zstd_safe::{self, CCtx, CParameter, InBuffer, OutBuffer, ResetDirective};

use crate::{
    blob::TrackingTimestampWire,
    leaves::{Decoded, HasVersionedLeaves, Versioned, VisitorVersionedLeaf},
};

pub const MAGIC: [u8; 8] = *b"FLUXBLOB";
pub const FORMAT_VERSION: u32 = 1;
pub const TYPE_NAME_LEN: usize = 64;
/// Sections and the blob itself pack to this. Leaves may need up to
/// `LEAF_ALIGN_MAX`; their region pads accordingly.
pub const ALIGN: usize = 8;
/// Max leaf alignment (`u128`); the leaf region pads to the header-carried
/// alignment so 8-aligned types keep byte-identical blobs.
pub const LEAF_ALIGN_MAX: usize = 16;
/// The most a conforming zstd frame expands per input byte: a block
/// regenerates at most 128 KiB, and the smallest block that does is a 4-byte
/// RLE block (3-byte header plus the repeated byte). Frame headers only lower
/// the ratio, so no conforming frame regenerates a longer `decompressed_len`.
const ZSTD_MAX_RATIO: u64 = 128 * 1024 / 4;

// The header is read by native reinterpretation; x86_64 layout is the format.
const _: () = assert!(cfg!(target_endian = "little") && size_of::<usize>() == 8);
const _: () = assert!(size_of::<ArrayStr<TYPE_NAME_LEN>>() == size_of::<usize>() + TYPE_NAME_LEN);

fn round8(n: u64) -> Option<u64> {
    n.checked_add(7).map(|m| m & !7)
}

#[derive(Clone, Copy, byte_stable_derive::ByteStable)]
#[repr(C)]
pub struct BlobHeader {
    pub magic: [u8; 8],
    pub version: u32,
    pub metadata_len: u32,
    pub n_messages: u32,
    /// `align_of` the leaf type; 0 in pre-alignment blobs means 8.
    leaf_align: u32,
    pub type_hash: u64,
    pub metadata_type_hash: u64,
    pub compressed_len: u64,
    /// Timestamps plus pad-to-`leaf_align` plus packed leaves, for the
    /// version that wrote the blob.
    pub decompressed_len: u64,
    /// Min/max publish time in the batch. Advisory, not validated.
    pub publish_t_first: Nanos,
    pub publish_t_last: Nanos,
    pub type_name: ArrayStr<TYPE_NAME_LEN>,
}

const _: () = assert!(size_of::<BlobHeader>() == 144 && align_of::<BlobHeader>() == ALIGN);

#[repr(C)]
pub struct Blob {
    pub header: BlobHeader,
    /// Words, not bytes, so the type has no trailing padding at any length.
    tail: [u64],
}

#[derive(Debug)]
pub enum DecodeError {
    TooShort { needed: usize, got: usize },
    Unaligned,
    BadMagic,
    UnsupportedVersion(u32),
    BadTypeName,
    UnknownTypeHash(u64),
    LengthMismatch { expected: usize, got: usize },
    InvalidValue,
    Zstd(std::io::Error),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self, f)
    }
}

impl std::error::Error for DecodeError {}

/// 16-byte aligned byte buffer so decoded leaves cast directly. It keeps the
/// capacity of its longest fill since the last [`settle`](Self::settle).
#[derive(Default)]
pub struct Scratch {
    /// Initialized through the longest fill since the last settle.
    words: TruncatingVec<u128>,
    len: usize,
    /// Peak reserved word count since the last settle, when uninitialized
    /// scratch space was reserved past `words.len()`.
    peak_words: usize,
    /// Each fill starts afresh, so the buffer shrinks back after a burst.
    truncating: bool,
    decompressor: Option<zstd::bulk::Decompressor<'static>>,
}

impl Scratch {
    pub fn new() -> Self {
        Self::default()
    }

    /// A scratch that shrinks back to the median of its recent fills once a
    /// burst has passed, as [`TruncatingVec`] does.
    pub fn truncating() -> Self {
        Self { truncating: true, ..Self::default() }
    }

    /// Ends a period of fills, such as a slot's: records its longest fill and,
    /// once a burst has passed, shrinks back to the median of recent periods'
    /// as [`TruncatingVec`] does.
    pub fn settle(&mut self) {
        let peak = self.words.len().max(std::mem::take(&mut self.peak_words));
        self.words.clear_recording(peak);
        self.len = 0;
    }

    /// In bytes.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.words.capacity() * LEAF_ALIGN_MAX
    }

    pub fn resize(&mut self, len: usize) {
        let words = len.div_ceil(LEAF_ALIGN_MAX);
        if self.truncating {
            self.words.refill(words, 0);
        } else if words > self.words.len() {
            self.words.resize(words, 0);
        }
        let old = self.len;
        self.len = len;
        if len > old {
            self.as_mut_bytes()[old..len].fill(0);
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &byte_stable::slice_as_bytes(&self.words)[..self.len]
    }

    pub fn as_mut_bytes(&mut self) -> &mut [u8] {
        &mut byte_stable::u128s_as_bytes_mut(&mut self.words)[..self.len]
    }

    fn decompress(&mut self, compressed: &[u8], len: usize) -> Result<(), DecodeError> {
        let n_words = len.div_ceil(LEAF_ALIGN_MAX);
        if self.truncating {
            self.words.refill(n_words, 0);
        }
        let decompressor = match &mut self.decompressor {
            Some(decompressor) => decompressor,
            none => none.insert(zstd::bulk::Decompressor::new().map_err(DecodeError::Zstd)?),
        };
        let longest = self.words.len();
        self.words.reserve(n_words.saturating_sub(longest));
        // SAFETY: the buffer has room for `n_words` words, initialized below
        // `longest`, and a `u128` is 16 bytes with no padding.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(
                self.words.as_mut_ptr().cast::<MaybeUninit<u8>>(),
                n_words * LEAF_ALIGN_MAX,
            )
        };
        let mut out = Uninit { bytes: &mut bytes[..len], filled: 0 };
        let written = decompressor.decompress_to_buffer(compressed, &mut out);
        let filled = out.filled;
        // Past `filled` lie the last word's padding and, after a failed
        // decode, whatever zstd left there, possibly its own uninitialized
        // bytes.
        bytes[filled..].fill(MaybeUninit::new(0));
        // SAFETY: every byte of the first `n_words` words is now written or
        // zeroed, and the words below `longest` stay initialized.
        unsafe { self.words.set_len(longest.max(n_words)) };
        self.len = filled;
        let written = written.map_err(DecodeError::Zstd)?;
        if written != len {
            return Err(DecodeError::LengthMismatch { expected: len, got: written });
        }
        Ok(())
    }

    /// For buffers that are not 8-aligned, such as `DiskIo` reads.
    pub fn load(&mut self, bytes: &[u8]) -> Result<&Blob, DecodeError> {
        self.resize(bytes.len());
        self.as_mut_bytes().copy_from_slice(bytes);
        Blob::from_bytes(self.as_bytes())
    }

    /// Passes an `OutBuffer` over at least `min_spare` uninitialized bytes
    /// starting at `written` into `f`, returning `(bytes_written, f_result)`.
    fn write_zstd<R>(
        &mut self,
        written: usize,
        min_spare: usize,
        f: impl FnOnce(&mut OutBuffer<'_, Uninit<'_>>) -> R,
    ) -> (usize, R) {
        let need_words = (written + min_spare).div_ceil(LEAF_ALIGN_MAX);
        self.peak_words = self.peak_words.max(need_words);
        let longest = self.words.len();
        self.words.reserve(need_words.saturating_sub(longest));
        let cap_bytes = self.words.capacity() * LEAF_ALIGN_MAX;
        // SAFETY: `written <= longest * LEAF_ALIGN_MAX <= cap_bytes`, and
        // `u128` has no padding.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(
                self.words.as_mut_ptr().cast::<MaybeUninit<u8>>(),
                cap_bytes,
            )
        };
        let mut uninit = Uninit { bytes: &mut bytes[written..], filled: 0 };
        let mut out = OutBuffer::around(&mut uninit);
        let res = f(&mut out);
        let filled = uninit.filled;
        let end = written + filled;
        let end_words = end.div_ceil(LEAF_ALIGN_MAX);
        if end_words > longest {
            bytes[end..end_words * LEAF_ALIGN_MAX].fill(MaybeUninit::new(0));
            // SAFETY: bytes below `written` were already initialized, zstd
            // wrote `written..end`, and `end..end_words * LEAF_ALIGN_MAX` was
            // just zeroed.
            unsafe { self.words.set_len(end_words) };
        }
        (filled, res)
    }

    fn finish_blob(&mut self, header: &BlobHeader, written: usize) {
        let padded = written.next_multiple_of(ALIGN);
        let bytes = byte_stable::u128s_as_bytes_mut(&mut self.words);
        bytes[..size_of::<BlobHeader>()].copy_from_slice(ByteStable::as_bytes(header));
        bytes[written..padded].fill(0);
        self.len = padded;
    }
}

/// Bytes zstd writes without their being initialized first.
struct Uninit<'a> {
    bytes: &'a mut [MaybeUninit<u8>],
    /// Its first bytes that were written.
    filled: usize,
}

// SAFETY: `filled` counts only bytes that were written, and the pointer and
// capacity are those of `bytes`.
unsafe impl zstd::zstd_safe::WriteBuf for Uninit<'_> {
    fn as_slice(&self) -> &[u8] {
        // SAFETY: the first `filled` bytes were written.
        unsafe { std::slice::from_raw_parts(self.bytes.as_ptr().cast(), self.filled) }
    }

    fn capacity(&self) -> usize {
        self.bytes.len()
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.bytes.as_mut_ptr().cast()
    }

    unsafe fn filled_until(&mut self, n: usize) {
        self.filled = n;
    }
}

impl Blob {
    /// Borrows the first blob in `bytes`; `bytes` must be 8-aligned.
    pub fn from_bytes(bytes: &[u8]) -> Result<&Self, DecodeError> {
        if !(bytes.as_ptr() as usize).is_multiple_of(ALIGN) {
            return Err(DecodeError::Unaligned);
        }
        let header_len = size_of::<BlobHeader>();
        if bytes.len() < header_len {
            return Err(DecodeError::TooShort { needed: header_len, got: bytes.len() });
        }
        // Magic before the cast so legacy frames are `BadMagic`, not `BadTypeName`.
        let magic_at = core::mem::offset_of!(BlobHeader, magic);
        if bytes[magic_at..magic_at + MAGIC.len()] != MAGIC {
            return Err(DecodeError::BadMagic);
        }
        let version_at = core::mem::offset_of!(BlobHeader, version);
        let version =
            u32::from_le_bytes(bytes[version_at..version_at + 4].try_into().expect("4 bytes"));
        if version != FORMAT_VERSION {
            return Err(DecodeError::UnsupportedVersion(version));
        }
        if !BlobHeader::is_valid(&bytes[..header_len]) {
            return Err(DecodeError::BadTypeName);
        }
        let header = match byte_stable::cast_slice::<BlobHeader>(&bytes[..header_len]) {
            Ok(headers) => headers[0],
            Err(byte_stable::CastError::Unaligned) => return Err(DecodeError::Unaligned),
            Err(byte_stable::CastError::Length { .. } | byte_stable::CastError::ZeroSized) => {
                return Err(DecodeError::TooShort { needed: header_len, got: bytes.len() });
            }
            Err(byte_stable::CastError::Invalid { .. }) => {
                return Err(DecodeError::BadTypeName);
            }
        };
        let need = round8(u64::from(header.metadata_len))
            .and_then(|meta| round8(header.compressed_len).and_then(|comp| meta.checked_add(comp)))
            .and_then(|tail| tail.checked_add(header_len as u64))
            .and_then(|need| usize::try_from(need).ok());
        let Some(need) = need else {
            return Err(DecodeError::TooShort { needed: usize::MAX, got: bytes.len() });
        };
        if bytes.len() < need {
            return Err(DecodeError::TooShort { needed: need, got: bytes.len() });
        }
        let words = (need - header_len) / ALIGN;
        #[allow(clippy::cast_ptr_alignment)]
        let ptr =
            core::ptr::slice_from_raw_parts(bytes.as_ptr().cast::<u64>(), words) as *const Self;
        // Safety: 8-aligned, `need` bytes in bounds, header validated, `u64` tail
        // accepts any pattern; the slice length is the tail word count.
        Ok(unsafe { &*ptr })
    }

    pub fn as_bytes(&self) -> &[u8] {
        // Safety: header is `ByteStable` and the tail is `u64`s, so every byte
        // is initialized and nothing has interior mutability.
        unsafe {
            core::slice::from_raw_parts(
                core::ptr::from_ref(self).cast::<u8>(),
                size_of::<BlobHeader>() + self.tail.len() * ALIGN,
            )
        }
    }

    pub fn is<T: Versioned>(&self) -> bool {
        T::VERSION_HASHES.contains(&self.header.type_hash)
    }

    pub fn type_name(&self) -> &str {
        self.header.type_name.as_str()
    }

    pub fn user_metadata_bytes(&self) -> &[u8] {
        &byte_stable::slice_as_bytes(&self.tail)[..self.header.metadata_len as usize]
    }

    pub fn compressed(&self) -> &[u8] {
        let meta_pad = (self.header.metadata_len as usize).next_multiple_of(ALIGN);
        let len = self.header.compressed_len as usize;
        &byte_stable::slice_as_bytes(&self.tail)[meta_pad..meta_pad + len]
    }

    pub fn user_metadata<U: Versioned>(&self) -> Result<U, DecodeError> {
        let Some(size) = U::version_size(self.header.metadata_type_hash) else {
            return Err(DecodeError::UnknownTypeHash(self.header.metadata_type_hash));
        };
        if self.header.metadata_len as usize != size {
            return Err(DecodeError::LengthMismatch {
                expected: size,
                got: self.header.metadata_len as usize,
            });
        }
        let out =
            U::decode_versions(self.header.metadata_type_hash, self.user_metadata_bytes(), 1)?;
        Ok(out[0])
    }

    /// Rebuilt `publish_t` carries sub-millisecond clock noise across hosts;
    /// `ingestion_time().real()` and `tile_id` are exact.
    pub fn decode<U: Versioned, T: Versioned>(&self, scratch: &mut Scratch) -> Decoded<U, T> {
        let mut msgs = Vec::new();
        let meta = self.decode_into::<U, T, _>(scratch, |msg| {
            if msgs.capacity() == 0 {
                msgs.reserve_exact(self.header.n_messages as usize);
            }
            msgs.push(msg);
        })?;
        Ok((meta, msgs))
    }

    /// [`decode`](Self::decode), handing each message to `f` as it decodes.
    /// Nothing reaches `f` on error.
    pub fn decode_into<U: Versioned, T: Versioned, F: FnMut(InternalMessage<T>)>(
        &self,
        scratch: &mut Scratch,
        f: F,
    ) -> Result<U, DecodeError> {
        if !self.is::<T>() {
            return Err(DecodeError::UnknownTypeHash(self.header.type_hash));
        }
        let meta = self.user_metadata::<U>()?;
        self.decompress_payload::<T>(scratch)?;
        self.decode_range_into(scratch, 0, self.header.n_messages as usize, f)?;
        Ok(meta)
    }

    /// Decompresses the messages into `payload` once, for
    /// [`decode_range_into`](Self::decode_range_into) to decode a few at a
    /// time.
    pub fn decompress_payload<T: Versioned>(
        &self,
        payload: &mut Scratch,
    ) -> Result<(), DecodeError> {
        let layout = self.layout::<T>()?;
        payload.decompress(self.compressed(), layout.len)
    }

    /// Messages `start..start + n`, from the `payload`
    /// [`decompress_payload`](Self::decompress_payload) filled. Nothing reaches
    /// `f` on error.
    pub fn decode_range_into<T: Versioned, F: FnMut(InternalMessage<T>)>(
        &self,
        payload: &Scratch,
        start: usize,
        n: usize,
        mut f: F,
    ) -> Result<(), DecodeError> {
        let layout = self.layout::<T>()?;
        let total = self.header.n_messages as usize;
        let bytes = payload.as_bytes();
        if bytes.len() != layout.len {
            return Err(DecodeError::LengthMismatch { expected: layout.len, got: bytes.len() });
        }
        let Some(end) = start.checked_add(n).filter(|&end| end <= total) else {
            return Err(DecodeError::TooShort { needed: start.saturating_add(n), got: total });
        };
        let (ts_bytes, rest) = bytes.split_at(layout.ts_len);
        let leaf_bytes = &rest[layout.leaf_off - layout.ts_len..]
            [start * layout.leaf_size..end * layout.leaf_size];
        let ts = size_of::<TrackingTimestampWire>();
        let mut stamps = ref_timestamps(&ts_bytes[start * ts..end * ts], n)?.iter();
        let now = IngestionTime::now();
        T::decode_versions_each(self.header.type_hash, leaf_bytes, n, |leaf| {
            if let Some(stamp) = stamps.next() {
                f(InternalMessage::new(stamp.to_tracking_timestamp_at(now), leaf));
            }
        })
    }

    /// Where the timestamps and leaves sit in the decompressed messages,
    /// checked against the header.
    fn layout<T: Versioned>(&self) -> Result<Layout, DecodeError> {
        if !self.is::<T>() {
            return Err(DecodeError::UnknownTypeHash(self.header.type_hash));
        }
        // Untrusted header: pin `decompressed_len` before allocating.
        let n = u64::from(self.header.n_messages);
        let leaf_size = T::version_size(self.header.type_hash)
            .ok_or(DecodeError::UnknownTypeHash(self.header.type_hash))?
            as u64;
        let ts_len = n * size_of::<TrackingTimestampWire>() as u64;
        // Pre-alignment blobs carry 0; their leaves are 8-aligned.
        let align = u64::from(self.header.leaf_align).max(ALIGN as u64);
        let leaf_off = ts_len.next_multiple_of(align);
        let expected = leaf_off + n * leaf_size;
        if self.header.decompressed_len != expected {
            return Err(DecodeError::LengthMismatch {
                expected: usize::try_from(expected).unwrap_or(usize::MAX),
                got: usize::try_from(self.header.decompressed_len).unwrap_or(usize::MAX),
            });
        }
        if expected > self.header.compressed_len.saturating_mul(ZSTD_MAX_RATIO) {
            return Err(DecodeError::TooShort {
                needed: expected.div_ceil(ZSTD_MAX_RATIO) as usize,
                got: self.header.compressed_len as usize,
            });
        }
        Ok(Layout {
            ts_len: ts_len as usize,
            leaf_off: leaf_off as usize,
            leaf_size: leaf_size as usize,
            len: expected as usize,
        })
    }
}

struct Layout {
    ts_len: usize,
    leaf_off: usize,
    leaf_size: usize,
    len: usize,
}

fn ref_timestamps(bytes: &[u8], n: usize) -> Result<&[TrackingTimestampWire], DecodeError> {
    let stamps = byte_stable::cast_slice::<TrackingTimestampWire>(bytes).map_err(|e| match e {
        byte_stable::CastError::Unaligned => DecodeError::Unaligned,
        byte_stable::CastError::Length { .. } => DecodeError::LengthMismatch {
            expected: n * size_of::<TrackingTimestampWire>(),
            got: bytes.len(),
        },
        byte_stable::CastError::Invalid { .. } | byte_stable::CastError::ZeroSized => {
            DecodeError::InvalidValue
        }
    })?;
    if stamps.len() != n {
        return Err(DecodeError::LengthMismatch {
            expected: n * size_of::<TrackingTimestampWire>(),
            got: bytes.len(),
        });
    }
    Ok(stamps)
}

const ZERO_PAD: [u8; LEAF_ALIGN_MAX] = [0; LEAF_ALIGN_MAX];

struct ActiveFlush {
    name: &'static str,
    meta_len: u32,
    comp_off: usize,
    meta_type_hash: u64,
    decompressed_len: usize,
    comp_written: usize,
}

const CHUNK_MIN: usize = 4 * 1024;
const CHUNK_MAX: usize = 4 * 1024 * 1024;

/// An append-only byte queue in chunks of at most [`CHUNK_MAX`]. Growing never
/// copies what it holds: doubling one multi-GiB buffer stalls its thread for
/// about a second. Reading frees each chunk once it is consumed.
#[derive(Default)]
struct ChunkedBytes {
    chunks: VecDeque<Vec<u8>>,
    /// Bytes of the first chunk already consumed.
    read: usize,
    len: usize,
}

impl ChunkedBytes {
    #[inline]
    fn push<T: ByteStable>(&mut self, value: &T) {
        self.len += size_of::<T>();
        if let Some(last) = self.chunks.back_mut() &&
            last.capacity() - last.len() >= size_of::<T>()
        {
            Self::append(last, value);
            return;
        }
        self.push_new_chunk(value);
    }

    #[cold]
    fn push_new_chunk<T: ByteStable>(&mut self, value: &T) {
        let size = self.len.next_power_of_two().clamp(CHUNK_MIN, CHUNK_MAX).max(size_of::<T>());
        let mut chunk = Vec::with_capacity(size);
        Self::append(&mut chunk, value);
        self.chunks.push_back(chunk);
    }

    #[inline]
    fn append<T: ByteStable>(chunk: &mut Vec<u8>, value: &T) {
        value.write_bytes(&mut chunk.spare_capacity_mut()[..size_of::<T>()]);
        // Safety: `ByteStable::write_bytes` initialized all `size_of::<T>()` bytes.
        unsafe { chunk.set_len(chunk.len() + size_of::<T>()) };
    }

    /// The next unread bytes, at most `max`; empty once all are consumed.
    fn peek(&self, max: usize) -> &[u8] {
        let Some(first) = self.chunks.front() else { return &[] };
        let unread = &first[self.read..];
        &unread[..unread.len().min(max)]
    }

    /// Consumes `n` bytes that [`peek`](Self::peek) returned.
    fn consume(&mut self, n: usize) {
        self.read += n;
        self.len -= n;
        if self.chunks.front().is_some_and(|first| self.read == first.len()) {
            self.chunks.pop_front();
            self.read = 0;
        }
    }
}

struct TypedBuffer {
    type_hash: u64,
    align: u32,
    n_messages: u32,
    publish_t_first: Nanos,
    publish_t_last: Nanos,
    timestamps: ChunkedBytes,
    /// Zeros a flush still has to write between the timestamps and the leaves.
    pad: usize,
    leaves: ChunkedBytes,
}

impl TypedBuffer {
    /// The next bytes a flush compresses, at most `max`; empty at the end.
    fn peek(&self, max: usize) -> &[u8] {
        if self.timestamps.len > 0 {
            self.timestamps.peek(max)
        } else if self.pad > 0 {
            &ZERO_PAD[..self.pad.min(max)]
        } else {
            self.leaves.peek(max)
        }
    }

    /// Consumes `n` bytes that [`peek`](Self::peek) returned.
    fn consume(&mut self, n: usize) {
        if self.timestamps.len > 0 {
            self.timestamps.consume(n);
        } else if self.pad > 0 {
            self.pad -= n;
        } else {
            self.leaves.consume(n);
        }
    }
}

/// Buffers messages per leaf type; [`flush`](Self::flush) emits one [`Blob`]
/// per type.
#[derive(Default)]
pub struct BlobCache {
    buffers: FxHashMap<&'static str, TypedBuffer>,
    build: Scratch,
    cctx: Option<CCtx<'static>>,
    active: Option<ActiveFlush>,
}

impl BlobCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push<T: HasVersionedLeaves>(&mut self, msg: &InternalMessage<T>) {
        assert!(self.active.is_none(), "cannot push to BlobCache while a flush is in progress");
        let mut push = Push {
            cache: &mut *self,
            timestamp: TrackingTimestampWire::from(msg.tracking_timestamp()),
        };
        msg.data().visit_leaf(&mut push);
    }

    pub fn is_empty(&self) -> bool {
        self.buffers.values().all(|buf| buf.n_messages == 0)
    }

    pub fn n_messages(&self) -> usize {
        self.buffers.values().map(|buf| buf.n_messages as usize).sum()
    }

    pub fn n_blobs(&self) -> usize {
        self.buffers.values().filter(|buf| buf.n_messages > 0).count()
    }

    /// Every type's blob, in name order, as [`flush_next`](Self::flush_next)
    /// emits them. The `&Blob` is valid only inside `sink`.
    pub fn flush<U: Versioned>(
        &mut self,
        user_meta: &U,
        zstd_level: i32,
        mut sink: impl FnMut(&Blob),
    ) {
        while self.flush_next(user_meta, zstd_level, &mut sink) {}
    }

    /// Emits the blob of the first non-empty type by name and empties that
    /// type, so a caller can spread a flush over several calls. Returns
    /// `false`, without calling `sink`, once every type is empty. The `&Blob`
    /// is valid only inside `sink`.
    pub fn flush_next<U: Versioned>(
        &mut self,
        user_meta: &U,
        zstd_level: i32,
        sink: impl FnOnce(&Blob),
    ) -> bool {
        self.flush_step(user_meta, zstd_level, usize::MAX, sink)
    }

    /// Advances compression of the first non-empty type by up to `budget_bytes`
    /// of uncompressed input, invoking `sink` when that type's blob completes
    /// and emptying it. Returns `false`, without calling `sink`, once every
    /// type is empty. The `&Blob` is valid only inside `sink`.
    ///
    /// A caller that starts a blob with `flush_step` must finish it (via
    /// further `flush_step`, [`flush_next`](Self::flush_next), or
    /// [`flush`](Self::flush) calls) before calling [`push`](Self::push).
    pub fn flush_step<U: Versioned>(
        &mut self,
        user_meta: &U,
        zstd_level: i32,
        budget_bytes: usize,
        sink: impl FnOnce(&Blob),
    ) -> bool {
        let active = if let Some(active) = &mut self.active {
            active
        } else {
            let Some((&name, buf)) = self
                .buffers
                .iter_mut()
                .filter(|(_, buf)| buf.n_messages > 0)
                .min_by_key(|(name, _)| **name)
            else {
                return false;
            };
            let meta_len = size_of::<U>();
            let comp_off = size_of::<BlobHeader>() + meta_len.next_multiple_of(ALIGN);
            let leaf_off = buf.timestamps.len.next_multiple_of(buf.align as usize);
            let decompressed_len = leaf_off + buf.leaves.len;
            buf.pad = leaf_off - buf.timestamps.len;
            self.build.resize(comp_off);
            let tail = &mut self.build.as_mut_bytes()[size_of::<BlobHeader>()..comp_off];
            user_meta.copy_to_bytes(&mut tail[..meta_len]);
            tail[meta_len..].fill(0);

            let cctx = self.cctx.get_or_insert_with(CCtx::default);
            cctx.reset(ResetDirective::SessionAndParameters).expect("zstd cctx reset failed");
            cctx.set_parameter(CParameter::CompressionLevel(zstd_level))
                .expect("zstd compression level failed");
            cctx.set_pledged_src_size(Some(decompressed_len as u64))
                .expect("zstd pledged src size failed");

            self.active.insert(ActiveFlush {
                name,
                meta_len: meta_len as u32,
                comp_off,
                meta_type_hash: U::TYPE_HASH,
                decompressed_len,
                comp_written: 0,
            })
        };

        let buf = self.buffers.get_mut(active.name).expect("active flush buffer exists");
        let cctx = self.cctx.as_mut().expect("active flush cctx initialized");
        let out_chunk = CCtx::out_size().min(zstd_safe::compress_bound(active.decompressed_len));
        let mut remaining = budget_bytes.max(1);
        while remaining > 0 {
            let slice = buf.peek(remaining);
            if slice.is_empty() {
                break;
            }
            let take = slice.len();
            let mut inp = InBuffer::around(slice);
            while inp.pos < inp.src.len() {
                let written = active.comp_off + active.comp_written;
                let (n, res) = self
                    .build
                    .write_zstd(written, out_chunk, |out| cctx.compress_stream(out, &mut inp));
                res.expect("zstd stream compression failed");
                active.comp_written += n;
            }
            buf.consume(take);
            remaining -= take;
        }
        if !buf.peek(1).is_empty() {
            return true;
        }

        loop {
            let written = active.comp_off + active.comp_written;
            let (n, left) = self.build.write_zstd(written, out_chunk, |out| cctx.end_stream(out));
            active.comp_written += n;
            if left.expect("zstd stream end failed") == 0 {
                break;
            }
        }

        let active = self.active.take().expect("active flush present");
        let header = BlobHeader {
            magic: MAGIC,
            version: FORMAT_VERSION,
            metadata_len: active.meta_len,
            n_messages: buf.n_messages,
            leaf_align: buf.align,
            type_hash: buf.type_hash,
            metadata_type_hash: active.meta_type_hash,
            compressed_len: active.comp_written as u64,
            decompressed_len: active.decompressed_len as u64,
            publish_t_first: buf.publish_t_first,
            publish_t_last: buf.publish_t_last,
            type_name: ArrayStr::from_str_truncate(active.name),
        };
        buf.n_messages = 0;

        self.build.finish_blob(&header, active.comp_off + active.comp_written);
        sink(Blob::from_bytes(self.build.as_bytes()).expect("freshly built blob is valid"));
        if self.is_empty() {
            self.build.settle();
        }
        true
    }
}

struct Push<'a> {
    cache: &'a mut BlobCache,
    timestamp: TrackingTimestampWire,
}

impl VisitorVersionedLeaf for Push<'_> {
    fn visit_leaf<L: Versioned>(&mut self, leaf: &L) {
        const { assert!(align_of::<L>() <= LEAF_ALIGN_MAX) };
        let timestamp = self.timestamp;
        let buf = self.cache.buffers.entry(L::NAME).or_insert_with(|| TypedBuffer {
            type_hash: L::TYPE_HASH,
            align: align_of::<L>() as u32,
            n_messages: 0,
            publish_t_first: Nanos(0),
            publish_t_last: Nanos(0),
            timestamps: ChunkedBytes::default(),
            pad: 0,
            leaves: ChunkedBytes::default(),
        });
        // Min/max: one leaf type can arrive from several queues.
        let publish = timestamp.publish_t_real;
        if buf.n_messages == 0 {
            buf.publish_t_first = publish;
            buf.publish_t_last = publish;
        } else {
            buf.publish_t_first = buf.publish_t_first.min(publish);
            buf.publish_t_last = buf.publish_t_last.max(publish);
        }
        buf.timestamps.push(&timestamp);
        buf.leaves.push(leaf);
        buf.n_messages += 1;
    }
}
