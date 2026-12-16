use std::{
    collections::VecDeque,
    ops::{Deref, DerefMut, RangeBounds},
    vec,
};

/// How many lengths a [`Default`] buffer remembers.
pub const DEFAULT_HISTORY: usize = 10;

/// A reused buffer that gives back a burst's allocation.
///
/// Each [`clear`](Self::clear), [`refill`](Self::refill) and
/// [`restore`](Self::restore) records the length of the fill it ends. Once
/// capacity exceeds twice the upper median of the last `history` lengths, it
/// shrinks to that median; the slack stops a buffer that swings around its
/// median from reallocating on every fill.
///
/// The slice is exposed mutably but the `Vec` is not, so every fill ends
/// through one of those three; `truncate` and `drain` trim within a fill, and
/// `set_len` extends one.
#[derive(Clone, Debug)]
pub struct TruncatingVec<T> {
    vec: Vec<T>,
    lens: VecDeque<usize>,
    history: usize,
}

impl<T> TruncatingVec<T> {
    pub fn new(history: usize) -> Self {
        assert!(history > 0, "TruncatingVec history must be non-zero");
        Self { vec: Vec::new(), lens: VecDeque::new(), history }
    }

    pub fn clear(&mut self) {
        self.clear_recording(self.vec.len());
    }

    /// Clears the buffer while recording `len` as the fill length, for callers
    /// that reserve uninitialized working capacity past `self.len()`.
    pub fn clear_recording(&mut self, len: usize) {
        let median = self.record(len);
        self.vec.clear();
        if self.vec.capacity() > 2 * median {
            self.vec.shrink_to(median);
        }
    }

    /// Starts a fill of `len` elements: records the last fill's length and
    /// shrinks as [`Self::clear`] does, but never below `len`, and keeps the
    /// elements up to `len` unless it shrank, writing `value` only where the
    /// buffer grows.
    pub fn refill(&mut self, len: usize, value: T)
    where
        T: Clone,
    {
        let keep = self.record(self.vec.len()).max(len);
        if self.vec.capacity() > 2 * keep {
            self.vec.clear();
            self.vec.shrink_to(keep);
        }
        self.vec.resize(len, value);
    }

    /// Records a fill of `len` and returns the upper median of the recent
    /// fills.
    fn record(&mut self, len: usize) -> usize {
        if self.lens.len() == self.history {
            self.lens.pop_front();
        }
        self.lens.push_back(len);
        // Counting instead of sorting a copy needs no scratch buffer.
        let mid = self.lens.len() / 2;
        self.lens
            .iter()
            .copied()
            .find(|&len| {
                let below = self.lens.iter().filter(|&&l| l < len).count();
                below <= mid && mid < below + self.lens.iter().filter(|&&l| l == len).count()
            })
            .expect("a length was just recorded")
    }

    /// Moves the buffer out, as for an I/O call that takes ownership of it;
    /// [`Self::restore`] puts it back.
    pub fn lend(&mut self) -> Vec<T> {
        std::mem::take(&mut self.vec)
    }

    /// Puts back a buffer from [`Self::lend`] and clears it, recording its
    /// length as [`Self::clear`] does.
    pub fn restore(&mut self, vec: Vec<T>) {
        self.vec = vec;
        self.clear();
    }

    #[inline]
    pub fn push(&mut self, value: T) {
        self.vec.push(value);
    }

    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        self.vec.reserve(additional);
    }

    #[inline]
    pub fn resize(&mut self, new_len: usize, value: T)
    where
        T: Clone,
    {
        self.vec.resize(new_len, value);
    }

    /// As [`Vec::as_mut_ptr`]: valid for writes up to the capacity, for a
    /// writer to fill before [`Self::set_len`] takes it in.
    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut T {
        self.vec.as_mut_ptr()
    }

    /// # Safety
    ///
    /// As [`Vec::set_len`]: `len` is within capacity and every element below
    /// it is initialized.
    #[inline]
    pub unsafe fn set_len(&mut self, len: usize) {
        // SAFETY: the caller upholds `Vec::set_len`'s contract.
        unsafe { self.vec.set_len(len) }
    }

    #[inline]
    pub fn truncate(&mut self, len: usize) {
        self.vec.truncate(len);
    }

    #[inline]
    pub fn drain<R: RangeBounds<usize>>(&mut self, range: R) -> vec::Drain<'_, T> {
        self.vec.drain(range)
    }

    pub fn shrink_to_fit(&mut self) {
        self.vec.shrink_to_fit();
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.vec.capacity()
    }
}

impl<T> Default for TruncatingVec<T> {
    fn default() -> Self {
        Self::new(DEFAULT_HISTORY)
    }
}

impl<T> Deref for TruncatingVec<T> {
    type Target = [T];

    #[inline]
    fn deref(&self) -> &[T] {
        &self.vec
    }
}

impl<T> DerefMut for TruncatingVec<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.vec
    }
}

impl<T> Extend<T> for TruncatingVec<T> {
    #[inline]
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        self.vec.extend(iter);
    }
}

impl<'a, T: Copy + 'a> Extend<&'a T> for TruncatingVec<T> {
    #[inline]
    fn extend<I: IntoIterator<Item = &'a T>>(&mut self, iter: I) {
        self.vec.extend(iter);
    }
}

impl<'a, T> IntoIterator for &'a TruncatingVec<T> {
    type IntoIter = std::slice::Iter<'a, T>;
    type Item = &'a T;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.vec.iter()
    }
}
