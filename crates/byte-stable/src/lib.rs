//! `Copy` types whose in-memory bytes are a stable, validated wire format.
//! Flux-owned so it can be implemented for foreign types behind features.

#![no_std]

use core::{
    mem::{self, MaybeUninit},
    slice,
};

/// # Safety
///
/// 1. No padding: `Self` is `repr(C)`, `repr(transparent)` or `repr(u8)`.
/// 2. Every byte of every value is initialized, unless `ALL_BYTES_INIT` is
///    `false`.
/// 3. `is_valid` accepts exactly the valid values. Callers pass
///    `size_of::<Self>()` bytes aligned to `align_of::<Self>()`.
/// 4. No `UnsafeCell`.
/// 5. `write_bytes` initializes every byte of `out` with bytes `is_valid`
///    accepts.
pub unsafe trait ByteStable: Copy + 'static {
    /// Asserts point 1. Evaluated by every byte view, so a padded type does not
    /// build.
    const LAYOUT_PROOF: ();

    /// `false` when a value can hold uninitialized bytes, such as unused
    /// capacity, or has a field that can. Such a type has no byte view:
    /// `as_bytes` and [`slice_as_bytes`] do not build for it, and it must
    /// override `write_bytes`.
    const ALL_BYTES_INIT: bool = true;

    fn is_valid(bytes: &[u8]) -> bool;

    #[inline]
    fn as_bytes(&self) -> &[u8] {
        slice_as_bytes(slice::from_ref(self))
    }

    /// Writes the value's wire bytes. Panics unless `out` is
    /// `size_of::<Self>()` long.
    #[inline]
    fn write_bytes(&self, out: &mut [MaybeUninit<u8>]) {
        const { assert!(Self::ALL_BYTES_INIT, "override write_bytes when ALL_BYTES_INIT is false") };
        out.copy_from_slice(slice_as_uninit_bytes(slice::from_ref(self)));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastError {
    Unaligned,
    Length { got: usize, size: usize },
    Invalid { index: usize },
    ZeroSized,
}

impl core::fmt::Display for CastError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Debug::fmt(self, f)
    }
}

pub fn cast_slice<T: ByteStable>(bytes: &[u8]) -> Result<&[T], CastError> {
    let size = mem::size_of::<T>();
    if size == 0 {
        return Err(CastError::ZeroSized);
    }
    if !(bytes.as_ptr() as usize).is_multiple_of(mem::align_of::<T>()) {
        return Err(CastError::Unaligned);
    }
    if !bytes.len().is_multiple_of(size) {
        return Err(CastError::Length { got: bytes.len(), size });
    }
    if let Some(index) = bytes.chunks_exact(size).position(|chunk| !T::is_valid(chunk)) {
        return Err(CastError::Invalid { index });
    }
    // Safety: aligned, whole elements, each validated, borrow carried over.
    Ok(unsafe { slice::from_raw_parts(bytes.as_ptr().cast::<T>(), bytes.len() / size) })
}

#[inline]
pub fn slice_as_bytes<T: ByteStable>(values: &[T]) -> &[u8] {
    let () = T::LAYOUT_PROOF;
    const { assert!(T::ALL_BYTES_INIT, "no byte view of a type that can hold uninitialized bytes") };
    // Safety: points 1 and 2 (no padding, so no inter-element gaps, and every
    // byte initialized) and point 4.
    unsafe { slice::from_raw_parts(values.as_ptr().cast::<u8>(), mem::size_of_val(values)) }
}

/// The bytes of `values`, whether or not `T` initializes them all.
#[inline]
pub fn slice_as_uninit_bytes<T: ByteStable>(values: &[T]) -> &[MaybeUninit<u8>] {
    let () = T::LAYOUT_PROOF;
    // Safety: `MaybeUninit<u8>` accepts any byte, initialized or not, and
    // point 4.
    unsafe {
        slice::from_raw_parts(values.as_ptr().cast::<MaybeUninit<u8>>(), mem::size_of_val(values))
    }
}

/// Only `u64`: every byte pattern is a valid `u64`, so arbitrary writes are
/// fine.
#[inline]
pub fn words_as_bytes_mut(words: &mut [u64]) -> &mut [u8] {
    // Safety: padding-free, any pattern valid, exclusive borrow carried over.
    unsafe { slice::from_raw_parts_mut(words.as_mut_ptr().cast::<u8>(), mem::size_of_val(words)) }
}

/// Only `u128`: every byte pattern is a valid `u128`, so arbitrary writes
/// are fine. Backs 16-aligned scratch buffers.
#[inline]
pub fn u128s_as_bytes_mut(words: &mut [u128]) -> &mut [u8] {
    // Safety: padding-free, any pattern valid, exclusive borrow carried over.
    unsafe { slice::from_raw_parts_mut(words.as_mut_ptr().cast::<u8>(), mem::size_of_val(words)) }
}

macro_rules! impl_any_pattern {
    ($($t:ty),* $(,)?) => {$(
        // Safety: padding-free, every bit pattern valid.
        unsafe impl ByteStable for $t {
            const LAYOUT_PROOF: () = ();

            #[inline]
            fn is_valid(_bytes: &[u8]) -> bool {
                true
            }
        }
    )*};
}

impl_any_pattern!(u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize, f32, f64);

// Safety: one byte, valid iff 0 or 1.
unsafe impl ByteStable for bool {
    const LAYOUT_PROOF: () = ();

    #[inline]
    fn is_valid(bytes: &[u8]) -> bool {
        bytes.first().is_some_and(|b| *b < 2)
    }
}

// Safety: no padding beyond `T`'s own, validity is elementwise.
unsafe impl<T: ByteStable, const N: usize> ByteStable for [T; N] {
    const LAYOUT_PROOF: () = T::LAYOUT_PROOF;
    const ALL_BYTES_INIT: bool = T::ALL_BYTES_INIT;

    #[inline]
    fn is_valid(bytes: &[u8]) -> bool {
        let size = mem::size_of::<T>();
        size == 0 || bytes.chunks_exact(size).all(T::is_valid)
    }
}

// Safety: `repr(transparent)` over `[u8; 16]`, every pattern valid.
#[cfg(feature = "uuid")]
unsafe impl ByteStable for uuid::Uuid {
    const LAYOUT_PROOF: () = assert!(mem::size_of::<Self>() == 16 && mem::align_of::<Self>() == 1);

    #[inline]
    fn is_valid(_bytes: &[u8]) -> bool {
        true
    }
}

// Safety: `repr(transparent)` over `[u8; N]`, every pattern valid.
#[cfg(feature = "alloy")]
unsafe impl<const N: usize> ByteStable for alloy_primitives::FixedBytes<N> {
    const LAYOUT_PROOF: () = assert!(mem::size_of::<Self>() == N && mem::align_of::<Self>() == 1);

    #[inline]
    fn is_valid(_bytes: &[u8]) -> bool {
        true
    }
}

// Safety: `repr(transparent)` over `FixedBytes<20>`, every pattern valid.
#[cfg(feature = "alloy")]
unsafe impl ByteStable for alloy_primitives::Address {
    const LAYOUT_PROOF: () = assert!(mem::size_of::<Self>() == 20 && mem::align_of::<Self>() == 1);

    #[inline]
    fn is_valid(_bytes: &[u8]) -> bool {
        true
    }
}

// Safety: `repr(transparent)` over `[u64; LIMBS]`; valid iff the top limb fits
// `MASK`, which is exact only when `LIMBS == BITS.div_ceil(64)`.
#[cfg(feature = "alloy")]
unsafe impl<const BITS: usize, const LIMBS: usize> ByteStable
    for alloy_primitives::Uint<BITS, LIMBS>
{
    const LAYOUT_PROOF: () =
        assert!(mem::size_of::<Self>() == 8 * LIMBS && LIMBS == BITS.div_ceil(64));

    #[inline]
    fn is_valid(bytes: &[u8]) -> bool {
        if LIMBS == 0 {
            return true;
        }
        let Some(top) = bytes.len().checked_sub(8).and_then(|at| bytes.get(at..)) else {
            return false;
        };
        let mut limb = [0u8; 8];
        limb.copy_from_slice(top);
        u64::from_ne_bytes(limb) & !Self::MASK == 0
    }
}

// Safety: one `Uint<BITS, LIMBS>` field with no `repr`; matching its size and
// alignment puts the field at offset 0 with no padding. Its values are the
// `Uint`'s bits read as two's complement, so validity is the `Uint`'s.
#[cfg(feature = "alloy")]
unsafe impl<const BITS: usize, const LIMBS: usize> ByteStable
    for alloy_primitives::Signed<BITS, LIMBS>
{
    const LAYOUT_PROOF: () = {
        let () = <alloy_primitives::Uint<BITS, LIMBS> as ByteStable>::LAYOUT_PROOF;
        assert!(
            mem::size_of::<Self>() == mem::size_of::<alloy_primitives::Uint<BITS, LIMBS>>() &&
                mem::align_of::<Self>() ==
                    mem::align_of::<alloy_primitives::Uint<BITS, LIMBS>>()
        );
    };

    #[inline]
    fn is_valid(bytes: &[u8]) -> bool {
        <alloy_primitives::Uint<BITS, LIMBS> as ByteStable>::is_valid(bytes)
    }
}
