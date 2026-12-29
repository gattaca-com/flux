use core::{
    mem::MaybeUninit,
    ops::{Deref, DerefMut},
};
use std::{
    fmt::Debug,
    ops::{Index, IndexMut, RangeFull},
};

use type_hash::{TypeHash, fnv1a64_str, hash_layout_of, hash_u64};

/// Creates an [`ArrayVec`] with the given elements.
///
/// `array_vec![a, b, c]` creates an `ArrayVec` containing `a`, `b`, `c`.
/// `array_vec![x; N]` creates an `ArrayVec` with `N` copies of `x`.
#[macro_export]
macro_rules! array_vec {
    () => {
        $crate::ArrayVec::new()
    };
    ($elem:expr; $n:expr) => {{
        let mut v = $crate::ArrayVec::new();
        v.resize($n, $elem);
        v
    }};
    ($($elem:expr),+ $(,)?) => {{
        let mut v = $crate::ArrayVec::new();
        $(v.push($elem);)+
        v
    }};
}

/// A fixed-capacity, stack-allocated vector whose elements are
/// `Copy`, and which is itself `Copy`.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct ArrayVec<T: Copy, const N: usize> {
    len: usize,
    data: [MaybeUninit<T>; N],
}

// Safety: `#[repr(C)]` with `LAYOUT_PROOF` ruling out padding in `T` and around
// `len`/`data`. `ALL_BYTES_INIT` is `false` because slots past `len` may be
// uninitialized; `write_bytes` copies only `len` and `data[..len]` and zeroes
// the tail in `dst`. `is_valid` checks `len <= N` and validates `data[..len]`
// (arbitrary initialized tail bytes are valid for `MaybeUninit<T>`).
// `T: ByteStable` has no `UnsafeCell`.
unsafe impl<T: byte_stable::ByteStable, const N: usize> byte_stable::ByteStable for ArrayVec<T, N> {
    const LAYOUT_PROOF: () = {
        let () = T::LAYOUT_PROOF;
        assert!(
            size_of::<Self>() == size_of::<usize>() + size_of::<[T; N]>() &&
                core::mem::offset_of!(Self, data) == size_of::<usize>(),
            "ArrayVec<T, N> has padding and cannot be shipped as bytes"
        );
    };
    const ALL_BYTES_INIT: bool = false;

    #[inline]
    fn is_valid(bytes: &[u8]) -> bool {
        let () = Self::LAYOUT_PROOF;
        if bytes.len() != size_of::<Self>() {
            return false;
        }
        let len = usize::from_ne_bytes(bytes[..size_of::<usize>()].try_into().unwrap());
        if len > N {
            return false;
        }
        let elem_size = size_of::<T>();
        if elem_size == 0 {
            return len == 0 || T::is_valid(&bytes[size_of::<usize>()..size_of::<usize>()]);
        }
        let end = size_of::<usize>() + len * elem_size;
        bytes[size_of::<usize>()..end].chunks_exact(elem_size).all(T::is_valid)
    }

    #[inline]
    fn write_bytes(&self, dst: &mut [MaybeUninit<u8>]) {
        let () = Self::LAYOUT_PROOF;
        assert_eq!(dst.len(), size_of::<Self>());
        let (len_dst, data_dst) = dst.split_at_mut(size_of::<usize>());
        let len_bytes = self.len.to_ne_bytes();
        // Safety: both sides are `size_of::<usize>()` bytes.
        unsafe {
            core::ptr::copy_nonoverlapping(
                len_bytes.as_ptr().cast::<MaybeUninit<u8>>(),
                len_dst.as_mut_ptr(),
                size_of::<usize>(),
            );
        }
        let elem_size = size_of::<T>();
        if elem_size == 0 {
            return;
        }
        let used = self.len * elem_size;
        let (used_dst, tail_dst) = data_dst.split_at_mut(used);
        if T::ALL_BYTES_INIT {
            // Safety: `0..self.len` are initialized `T`s with all bytes
            // initialized and no padding (`T::LAYOUT_PROOF` + `T::ALL_BYTES_INIT`).
            unsafe {
                core::ptr::copy_nonoverlapping(
                    self.data.as_ptr().cast::<MaybeUninit<u8>>(),
                    used_dst.as_mut_ptr(),
                    used,
                );
            }
        } else {
            for (elem, chunk) in self.as_slice().iter().zip(used_dst.chunks_exact_mut(elem_size)) {
                elem.write_bytes(chunk);
            }
        }
        tail_dst.fill(MaybeUninit::new(0));
    }
}

const MAX_SIZE: usize = u16::MAX as usize;

impl<T: Copy, const N: usize> ArrayVec<T, N> {
    #[inline(always)]
    pub const fn new() -> Self {
        assert!(N < MAX_SIZE);
        Self { len: 0, data: [MaybeUninit::uninit(); N] }
    }

    #[inline(always)]
    pub const fn capacity(&self) -> usize {
        N
    }

    #[inline(always)]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    pub const fn is_full(&self) -> bool {
        self.len() == N
    }

    #[inline(always)]
    pub fn clear(&mut self) {
        // No drop needed because `T: Copy`
        self.len = 0;
    }

    /// Panics if full.
    #[inline(always)]
    pub const fn push(&mut self, value: T) {
        let len = self.len();
        assert!(len < N, "push capacity overflow");
        self.data[len].write(value);
        self.len = len + 1;
    }

    /// Tries to place an element onto the end of the vec.
    /// Returns back the element if the capacity is exhausted,
    /// otherwise returns None.
    #[inline]
    pub fn try_push(&mut self, value: T) -> Option<T> {
        let len = self.len();
        if len == N {
            return Some(value);
        }
        unsafe {
            self.data.get_unchecked_mut(len).write(value);
        }
        self.len = len + 1;
        None
    }

    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        let len = self.len();
        if len == 0 {
            return None;
        }
        let new_len = len - 1;
        self.len = new_len;
        Some(unsafe { self.data.get_unchecked(new_len).assume_init_read() })
    }

    #[inline]
    pub fn get(&self, index: usize) -> Option<&T> {
        if index >= self.len() {
            return None;
        }
        Some(unsafe { self.data.get_unchecked(index).assume_init_ref() })
    }

    #[inline]
    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        if index >= self.len() {
            return None;
        }
        Some(unsafe { self.data.get_unchecked_mut(index).assume_init_mut() })
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[T] {
        let len = self.len();
        unsafe { core::slice::from_raw_parts(self.data.as_ptr().cast::<T>(), len) }
    }

    #[inline(always)]
    pub fn as_mut_slice(&mut self) -> &mut [T] {
        let len = self.len();
        unsafe { core::slice::from_raw_parts_mut(self.data.as_mut_ptr().cast::<T>(), len) }
    }

    #[inline]
    pub fn iter(&self) -> std::slice::Iter<'_, T> {
        self.as_slice().iter()
    }

    #[inline]
    pub fn resize_with<F: FnMut() -> T>(&mut self, new_len: usize, mut func: F) {
        match new_len.checked_sub(self.len) {
            None => self.truncate(new_len),
            Some(new_elements) => {
                for _ in 0..new_elements {
                    self.push(func());
                }
            }
        }
    }

    #[inline]
    pub fn resize(&mut self, new_len: usize, value: T) {
        self.resize_with(new_len, || value);
    }

    #[inline]
    pub fn truncate(&mut self, new_len: usize) {
        if new_len >= self.len {
            return;
        }
        self.len = new_len;
    }
}

impl<T: Copy, const N: usize> Default for ArrayVec<T, N> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Copy, const N: usize> Deref for ArrayVec<T, N> {
    type Target = [T];
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Copy, const N: usize> DerefMut for ArrayVec<T, N> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl<T: Copy + Debug, const N: usize> core::fmt::Debug for ArrayVec<T, N> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_list().entries(self.as_slice().iter()).finish()
    }
}

impl<T: Copy, const N: usize> From<[T; N]> for ArrayVec<T, N> {
    #[inline]
    fn from(arr: [T; N]) -> Self {
        let data = arr.map(MaybeUninit::new);

        Self { len: N, data }
    }
}

impl<T: Copy, const N: usize> Index<usize> for ArrayVec<T, N> {
    type Output = T;

    #[inline(always)]
    fn index(&self, idx: usize) -> &Self::Output {
        assert!(idx < self.len());
        unsafe { self.data.get_unchecked(idx).assume_init_ref() }
    }
}

impl<T: Copy, const N: usize> Index<RangeFull> for ArrayVec<T, N> {
    type Output = [T];

    #[inline]
    fn index(&self, _: RangeFull) -> &Self::Output {
        self.as_slice()
    }
}

impl<T: Copy, const N: usize> IndexMut<usize> for ArrayVec<T, N> {
    #[inline(always)]
    fn index_mut(&mut self, idx: usize) -> &mut Self::Output {
        assert!(idx < self.len());
        unsafe { self.data.get_unchecked_mut(idx).assume_init_mut() }
    }
}

impl<T: Copy, const N: usize> IndexMut<RangeFull> for ArrayVec<T, N> {
    #[inline]
    fn index_mut(&mut self, _: RangeFull) -> &mut Self::Output {
        self.as_mut_slice()
    }
}

impl<T: Copy + PartialEq, const N: usize> PartialEq for ArrayVec<T, N> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<T: Copy + Eq, const N: usize> Eq for ArrayVec<T, N> {}

impl<T: Copy + Ord, const N: usize> Ord for ArrayVec<T, N> {
    #[inline]
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl<T: Copy + PartialOrd, const N: usize> PartialOrd for ArrayVec<T, N> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        self.as_slice().partial_cmp(other.as_slice())
    }
}

impl<'a, T: Copy, const N: usize> IntoIterator for &'a ArrayVec<T, N> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, T: Copy, const N: usize> IntoIterator for &'a mut ArrayVec<T, N> {
    type Item = &'a mut T;
    type IntoIter = std::slice::IterMut<'a, T>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.iter_mut()
    }
}

pub struct IntoIter<T: Copy, const N: usize> {
    vec: ArrayVec<T, N>,
    idx: usize,
}

impl<T: Copy, const N: usize> Iterator for IntoIter<T, N> {
    type Item = T;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.vec.len {
            return None;
        }
        let item = unsafe { self.vec.data.get_unchecked(self.idx).assume_init_read() };
        self.idx += 1;
        Some(item)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.vec.len - self.idx;
        (rem, Some(rem))
    }
}

impl<T: Copy, const N: usize> IntoIterator for ArrayVec<T, N> {
    type Item = T;
    type IntoIter = IntoIter<T, N>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        IntoIter { vec: self, idx: 0 }
    }
}

impl<T: Copy, const N: usize> Extend<T> for ArrayVec<T, N> {
    #[inline]
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        for t in iter {
            self.push(t);
        }
    }
}

impl<T: Copy, const N: usize> FromIterator<T> for ArrayVec<T, N> {
    #[inline]
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut a = Self::new();
        for t in iter {
            a.push(t);
        }
        a
    }
}

/// Bytes past `len` are zero. Byte views need `N % 8 == 0` (no trailing
/// padding).
#[derive(Clone, Copy)]
#[repr(C)]
pub struct ArrayStr<const N: usize> {
    len: usize,
    data: [u8; N],
}

impl<const N: usize> Default for ArrayStr<N> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

// Safety: zeroed tail, UTF-8 validated below, plain data.
unsafe impl<const N: usize> byte_stable::ByteStable for ArrayStr<N> {
    const LAYOUT_PROOF: () = assert!(
        N.is_multiple_of(8) && size_of::<Self>() == size_of::<usize>() + N,
        "ArrayStr<N> can only be shipped as bytes when N is a multiple of 8"
    );

    #[inline]
    fn is_valid(bytes: &[u8]) -> bool {
        let Some(len_bytes) = bytes.get(..size_of::<usize>()) else { return false };
        let len = usize::from_ne_bytes(len_bytes.try_into().unwrap());
        len <= N &&
            bytes
                .get(size_of::<usize>()..size_of::<usize>() + len)
                .is_some_and(|s| core::str::from_utf8(s).is_ok())
    }
}

impl<const N: usize> ArrayStr<N> {
    #[inline]
    pub const fn new() -> Self {
        assert!(N < MAX_SIZE);
        Self { len: 0, data: [0; N] }
    }

    /// Inherent so it wins over `ByteStable::as_bytes` (the whole value).
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.as_slice()
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        // Safety: every writer keeps `data[..len]` valid UTF-8.
        unsafe { core::str::from_utf8_unchecked(self.as_slice()) }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        &self.data[..self.len]
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub const fn is_full(&self) -> bool {
        self.len == N
    }

    /// Push a single ASCII byte. Panics if full or non-ASCII.
    #[inline]
    pub(crate) fn push_byte(&mut self, b: u8) {
        assert!(b.is_ascii(), "push_byte requires ASCII");
        assert!(self.len < N, "push capacity overflow");
        self.data[self.len] = b;
        self.len += 1;
    }

    /// Push str, truncating at char boundary if exceeds capacity.
    #[inline]
    pub const fn push_str_truncate(&mut self, s: &str) {
        let avail = N - self.len;
        let mut take = if s.len() < avail { s.len() } else { avail };
        // Truncate at char boundary to preserve UTF-8 validity.
        while take > 0 && !s.is_char_boundary(take) {
            take -= 1;
        }
        let bytes = s.as_bytes().split_at(take).0;
        let mut i = 0;
        while i < bytes.len() {
            self.data[self.len] = bytes[i];
            self.len += 1;
            i += 1;
        }
    }

    /// Create from str, truncating at char boundary if exceeds capacity.
    #[inline]
    pub const fn from_str_truncate(s: &str) -> Self {
        let mut out = Self::new();
        out.push_str_truncate(s);
        out
    }
}

/// Error returned when string exceeds `ArrayStr` capacity.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("string length {len} exceeds capacity {capacity}; use from_str_truncate() to truncate")]
pub struct ArrayStrTooLong {
    pub len: usize,
    pub capacity: usize,
}

impl<const N: usize> TryFrom<&str> for ArrayStr<N> {
    type Error = ArrayStrTooLong;

    #[inline]
    fn try_from(s: &str) -> Result<Self, Self::Error> {
        if s.len() > N {
            return Err(ArrayStrTooLong { len: s.len(), capacity: N });
        }
        Ok(Self::from_str_truncate(s))
    }
}

impl<const N: usize> TryFrom<ArrayVec<u8, N>> for ArrayStr<N> {
    type Error = core::str::Utf8Error;

    #[inline]
    fn try_from(buf: ArrayVec<u8, N>) -> Result<Self, Self::Error> {
        core::str::from_utf8(buf.as_slice())?;
        let mut out = Self::new();
        out.data[..buf.len()].copy_from_slice(buf.as_slice());
        out.len = buf.len();
        Ok(out)
    }
}

impl<const N: usize> Deref for ArrayStr<N> {
    type Target = str;
    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl<const N: usize> AsRef<str> for ArrayStr<N> {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl<const N: usize> core::fmt::Display for ArrayStr<N> {
    #[inline]
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<const N: usize> core::fmt::Write for ArrayStr<N> {
    #[inline]
    fn write_str(&mut self, s: &str) -> core::fmt::Result {
        let fits = s.len() <= N - self.len;
        self.push_str_truncate(s);
        if fits { Ok(()) } else { Err(core::fmt::Error) }
    }
}

impl<const N: usize> core::fmt::Debug for ArrayStr<N> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "\"{}\"", self.as_str())
    }
}

impl<const N: usize> PartialEq for ArrayStr<N> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const N: usize> Eq for ArrayStr<N> {}

impl<const N: usize> core::hash::Hash for ArrayStr<N> {
    #[inline]
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl<const N: usize> Ord for ArrayStr<N> {
    #[inline]
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl<const N: usize> PartialOrd for ArrayStr<N> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: TypeHash + Copy, const N: usize> TypeHash for ArrayVec<T, N> {
    const TYPE_HASH: u64 = {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        h = fnv1a64_str(h, "ArrayVec");
        h = hash_u64(h, T::TYPE_HASH);
        h = hash_u64(h, N as u64);
        h = hash_layout_of::<Self>(h);
        h
    };
}

impl<const N: usize> TypeHash for ArrayStr<N> {
    const TYPE_HASH: u64 = {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        h = fnv1a64_str(h, "ArrayStr");
        h = hash_u64(h, N as u64);
        h = hash_layout_of::<Self>(h);
        h
    };
}

mod serde_impl {
    use core::fmt;

    use serde::{
        Deserialize, Deserializer, Serialize, Serializer,
        de::{Error as DeError, SeqAccess, Visitor},
    };

    use super::ArrayVec;

    impl<T, const N: usize> Serialize for ArrayVec<T, N>
    where
        T: Copy + Serialize,
    {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            self.as_slice().serialize(serializer)
        }
    }

    impl<'de, T, const N: usize> Deserialize<'de> for ArrayVec<T, N>
    where
        T: Copy + Deserialize<'de>,
    {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct ArrayVecVisitor<T, const N: usize>(core::marker::PhantomData<T>);

            impl<'de, T, const N: usize> Visitor<'de> for ArrayVecVisitor<T, N>
            where
                T: Copy + Deserialize<'de>,
            {
                type Value = ArrayVec<T, N>;

                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    write!(f, "a sequence with at most {N} elements")
                }

                fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
                where
                    A: SeqAccess<'de>,
                {
                    let mut out = ArrayVec::<T, N>::new();
                    while let Some(elem) = seq.next_element::<T>()? {
                        if out.try_push(elem).is_some() {
                            return Err(A::Error::custom("ArrayVec capacity exceeded"));
                        }
                    }
                    Ok(out)
                }
            }

            deserializer.deserialize_seq(ArrayVecVisitor::<T, N>(core::marker::PhantomData))
        }
    }

    // A string, not the byte sequence it is stored as: self-describing formats
    // are unreadable otherwise, and bincode encodes both as a u64 length
    // followed by the bytes, so the encoding is unchanged.
    impl<const N: usize> Serialize for super::ArrayStr<N> {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            serializer.serialize_str(self.as_str())
        }
    }

    impl<'de, const N: usize> Deserialize<'de> for super::ArrayStr<N> {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: Deserializer<'de>,
        {
            struct ArrayStrVisitor<const N: usize>;

            impl<const N: usize> Visitor<'_> for ArrayStrVisitor<N> {
                type Value = super::ArrayStr<N>;

                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    write!(f, "a string of at most {N} bytes")
                }

                fn visit_str<E: DeError>(self, v: &str) -> Result<Self::Value, E> {
                    Self::Value::try_from(v).map_err(E::custom)
                }
            }

            deserializer.deserialize_str(ArrayStrVisitor::<N>)
        }
    }
}

#[cfg(feature = "bytes")]
mod bytes_impl {
    use bytes::buf::UninitSlice;

    use super::ArrayVec;

    unsafe impl<const N: usize> bytes::BufMut for ArrayVec<u8, N> {
        #[inline]
        fn remaining_mut(&self) -> usize {
            N - self.len()
        }

        #[inline]
        fn chunk_mut(&mut self) -> &mut UninitSlice {
            let len = self.len();
            unsafe {
                UninitSlice::from_raw_parts_mut(
                    self.data.as_mut_ptr().add(len).cast::<u8>(),
                    N - len,
                )
            }
        }

        #[inline]
        unsafe fn advance_mut(&mut self, cnt: usize) {
            self.len += cnt;
        }
    }
}

#[cfg(feature = "wincode")]
mod wincode_impl {
    use std::mem::{self, MaybeUninit};

    use wincode::{
        TypeMeta,
        config::ConfigCore,
        io::{Reader, Writer},
        len::SeqLen,
    };

    use super::ArrayVec;
    type BatchWireLen = wincode::len::BincodeLen;

    fn can_write_zero_copy<T, C>() -> bool
    where
        C: ConfigCore,
        T: wincode::SchemaWrite<C, Src = T>,
    {
        matches!(<T as wincode::SchemaWrite<C>>::TYPE_META, TypeMeta::Static {
            size: _,
            zero_copy: true
        })
    }

    fn can_read_zero_copy<'de, T, C>() -> bool
    where
        C: ConfigCore,
        T: wincode::SchemaRead<'de, C, Dst = T>,
    {
        matches!(<T as wincode::SchemaRead<'de, C>>::TYPE_META, TypeMeta::Static {
            size: _,
            zero_copy: true
        })
    }

    unsafe impl<T, C, const N: usize> wincode::SchemaWrite<C> for ArrayVec<T, N>
    where
        C: ConfigCore,
        T: Copy + wincode::SchemaWrite<C, Src = T>,
    {
        type Src = Self;

        #[inline]
        fn size_of(src: &Self::Src) -> wincode::WriteResult<usize> {
            let len = src.len();
            let len_bytes = <BatchWireLen as SeqLen<C>>::write_bytes_needed(len)?;

            if can_write_zero_copy::<T, C>() {
                return Ok(len_bytes + len * mem::size_of::<T>());
            }

            let mut total = len_bytes;
            for x in src.as_slice() {
                total += <T as wincode::SchemaWrite<C>>::size_of(x)?;
            }
            Ok(total)
        }

        #[inline]
        fn write(mut writer: impl Writer, src: &Self::Src) -> wincode::WriteResult<()> {
            let total_bytes = Self::size_of(src)?;
            let mut w = unsafe { writer.as_trusted_for(total_bytes)? };
            <BatchWireLen as SeqLen<C>>::write(w.by_ref(), src.len())?;

            if can_write_zero_copy::<T, C>() {
                let slice = src.as_slice();
                unsafe {
                    w.write_slice_t(slice)?;
                }
            } else {
                for item in src.as_slice() {
                    <T as wincode::SchemaWrite<C>>::write(w.by_ref(), item)?;
                }
            }
            w.finish()?;
            Ok(())
        }
    }

    unsafe impl<'de, T, C, const N: usize> wincode::SchemaRead<'de, C> for ArrayVec<T, N>
    where
        C: ConfigCore,
        T: Copy + wincode::SchemaRead<'de, C, Dst = T>,
    {
        type Dst = Self;

        fn read(
            mut reader: impl Reader<'de>,
            dst: &mut MaybeUninit<Self::Dst>,
        ) -> wincode::ReadResult<()> {
            let len = <BatchWireLen as SeqLen<C>>::read(reader.by_ref())?;
            if len > N {
                return Err(wincode::ReadError::LengthEncodingOverflow("too many values"));
            }

            let mut arr = Self::new();
            if can_read_zero_copy::<'de, T, C>() {
                unsafe {
                    let dst_slice: &mut [MaybeUninit<T>] =
                        core::slice::from_raw_parts_mut(arr.data.as_mut_ptr(), len);
                    reader.copy_into_slice_t(dst_slice)?;
                }
                arr.len = len;
            } else {
                for _ in 0..len {
                    let mut tmp = MaybeUninit::<T>::uninit();
                    <T as wincode::SchemaRead<'de, C>>::read(reader.by_ref(), &mut tmp)?;
                    arr.push(unsafe { tmp.assume_init() });
                }
            }

            dst.write(arr);
            Ok(())
        }
    }

    unsafe impl<C: ConfigCore, const N: usize> wincode::SchemaWrite<C> for super::ArrayStr<N> {
        type Src = Self;

        #[inline]
        fn size_of(src: &Self::Src) -> wincode::WriteResult<usize> {
            let mut tmp = ArrayVec::<u8, N>::new();
            tmp.extend(src.as_slice().iter().copied());
            <ArrayVec<u8, N> as wincode::SchemaWrite<C>>::size_of(&tmp)
        }

        #[inline]
        fn write(writer: impl Writer, src: &Self::Src) -> wincode::WriteResult<()> {
            let mut tmp = ArrayVec::<u8, N>::new();
            tmp.extend(src.as_slice().iter().copied());
            <ArrayVec<u8, N> as wincode::SchemaWrite<C>>::write(writer, &tmp)
        }
    }

    unsafe impl<'de, C: ConfigCore, const N: usize> wincode::SchemaRead<'de, C> for super::ArrayStr<N> {
        type Dst = Self;

        fn read(
            reader: impl Reader<'de>,
            dst: &mut MaybeUninit<Self::Dst>,
        ) -> wincode::ReadResult<()> {
            let buf = <ArrayVec<u8, N> as wincode::SchemaRead<'de, C>>::get(reader)?;
            let value = Self::try_from(buf).map_err(wincode::ReadError::InvalidUtf8Encoding)?;
            dst.write(value);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simple() {
        let mut v: ArrayVec<u32, 4> = ArrayVec::new();
        assert!(v.is_empty());
        v.push(1);
        v.push(2);
        assert_eq!(v.as_slice(), &[1, 2]);
        assert_eq!(v.pop(), Some(2));
        assert_eq!(v.pop(), Some(1));
        assert_eq!(v.pop(), None);
        for i in 1..5 {
            v.push(i);
        }
        assert!(v.try_push(5).is_some());
    }

    #[test]
    fn copy() {
        let mut a: ArrayVec<u16, 4> = ArrayVec::new();
        a.push(10);
        a.push(20);

        let b = a;
        assert_eq!(a.as_slice(), b.as_slice());
    }

    #[test]
    fn macro_list() {
        let v: ArrayVec<u32, 4> = array_vec![1, 2, 3];
        assert_eq!(v.as_slice(), &[1, 2, 3]);
    }

    #[test]
    fn macro_repeat() {
        let v: ArrayVec<u32, 4> = array_vec![42; 3];
        assert_eq!(v.as_slice(), &[42, 42, 42]);
    }

    #[test]
    fn macro_empty() {
        let v: ArrayVec<u32, 4> = array_vec![];
        assert!(v.is_empty());
    }

    #[test]
    fn macro_trailing_comma() {
        let v: ArrayVec<u32, 4> = array_vec![1, 2,];
        assert_eq!(v.as_slice(), &[1, 2]);
    }

    #[test]
    fn byte_stable_round_trip_and_validation() {
        use byte_stable::{ByteStable, CastError, cast_slice, words_as_bytes_mut};

        let mut v: ArrayVec<bool, 8> = ArrayVec::new();
        v.push(true);
        v.push(false);
        v.push(true);
        assert_eq!(v.pop(), Some(true));

        let mut words = [0u64; 2];
        let buf = words_as_bytes_mut(&mut words);
        v.copy_to_bytes(buf);
        let decoded = cast_slice::<ArrayVec<bool, 8>>(buf).unwrap();
        assert_eq!(decoded, [v]);

        // Arbitrary tail bytes past `len` (even invalid `bool` patterns) are valid.
        buf[size_of::<usize>() + 2..].fill(0xff);
        assert_eq!(cast_slice::<ArrayVec<bool, 8>>(buf).unwrap(), [v]);

        // Invalid element inside `..len` is rejected.
        buf[size_of::<usize>() + 1] = 2;
        assert_eq!(cast_slice::<ArrayVec<bool, 8>>(buf), Err(CastError::Invalid { index: 0 }));

        // `len > N` is rejected.
        buf[size_of::<usize>() + 1] = 0;
        buf[..size_of::<usize>()].copy_from_slice(&9usize.to_ne_bytes());
        assert_eq!(cast_slice::<ArrayVec<bool, 8>>(buf), Err(CastError::Invalid { index: 0 }));
    }

    mod arraystr {
        use super::*;
        use crate::short_typename;

        struct MyTile;
        struct GenericTile<T>(std::marker::PhantomData<T>);

        #[test]
        fn short_typename_simple() {
            let name = short_typename::<MyTile>();
            assert_eq!(name.as_str(), "MyTile");
        }

        #[test]
        fn short_typename_generic() {
            let name = short_typename::<GenericTile<u32>>();
            assert_eq!(name.as_str(), "GenericTile<u32>");
        }

        #[test]
        fn from_str_truncate() {
            let s = const { ArrayStr::<16>::from_str_truncate("hello") };
            assert_eq!(s.as_str(), "hello");
            assert_eq!(s.len(), 5);
        }

        #[test]
        fn display() {
            let s = ArrayStr::<16>::from_str_truncate("test");
            let formatted = format!("{s}");
            assert_eq!(formatted, "test");
        }

        #[test]
        fn copy_semantics() {
            let a = ArrayStr::<16>::from_str_truncate("abc");
            let b = a;
            assert_eq!(a.as_str(), b.as_str());
        }

        /// Records written while `ArrayStr` serialized as a byte sequence have
        /// to keep loading, so the two encodings must stay identical.
        #[test]
        fn bincode_encoding_matches_a_byte_sequence() {
            let value = ArrayStr::<16>::from_str_truncate("greedy");
            let as_bytes: Vec<u8> = value.as_str().bytes().collect();

            let bytes = bincode::serialize(&value).unwrap();
            assert_eq!(bytes, bincode::serialize(&as_bytes).unwrap());
            assert_eq!(bincode::deserialize::<ArrayStr<16>>(&bytes).unwrap().as_str(), "greedy");
        }

        #[test]
        fn bincode_rejects_a_value_over_capacity() {
            let bytes = bincode::serialize(&"abcde").unwrap();

            assert!(bincode::deserialize::<ArrayStr<4>>(&bytes).is_err());
        }
    }
}

#[cfg(all(test, feature = "wincode"))]
mod wincode_tests {
    use super::*;

    #[test]
    fn simple() {
        const N: usize = 40;
        let mut v1: ArrayVec<u32, N> = ArrayVec::new();
        for i in 0..N as u32 {
            v1.push(i);
        }
        let bytes = wincode::serialize(&v1).unwrap();
        let v2 = wincode::deserialize::<ArrayVec<u32, N>>(bytes.as_slice()).unwrap();
        assert_eq!(v1.as_slice(), v2.as_slice());
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    #[test]
    fn non_pod() {
        let data = vec![42; 100];
        let mut v: ArrayVec<&[u8], 1> = ArrayVec::new();
        v.push(&data);

        let bytes = wincode::serialize(&v).unwrap();
        assert!(
            contains(&bytes, &data),
            "serialized output should contain slice payload bytes; got: {bytes:?}"
        );
    }

    #[test]
    fn arraystr() {
        let value = ArrayStr::<16>::from_str_truncate("hello");

        let bytes = wincode::serialize(&value).unwrap();
        let decoded = wincode::deserialize::<ArrayStr<16>>(bytes.as_slice()).unwrap();

        assert_eq!(decoded.as_str(), "hello");
    }

    #[test]
    fn arraystr_rejects_invalid_utf8() {
        let mut invalid = ArrayVec::<u8, 4>::new();
        invalid.push(0xff);
        let bytes = wincode::serialize(&invalid).unwrap();

        assert!(wincode::deserialize::<ArrayStr<4>>(bytes.as_slice()).is_err());
    }
}
