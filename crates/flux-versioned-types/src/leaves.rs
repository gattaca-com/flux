//! Leaves and the families that hold them.
//!
//! A *leaf* is a `ByteStable` type with a roll chain ([`Versioned`]). A
//! *family* is an enum of newtype variants holding leaves or other families
//! ([`HasVersionedLeaves`], derived with `#[derive(VersionedLeaves)]`).
//!
//! A blob is identified by two things: its wire name, which says which
//! message this is, and its type hash, which says how to decode it. The name
//! is the leaf's [`Versioned::NAME`]; to reuse a payload under a second name,
//! wrap it in its own leaf type. Names must be unique across a family tree;
//! the derive checks that at compile time.

use flux_timing::InternalMessage;

use crate::raw::{Blob, DecodeError, Scratch, TYPE_NAME_LEN};

pub type Decoded<U, T> = Result<(U, Vec<InternalMessage<T>>), DecodeError>;

pub trait Versioned: type_hash::TypeHash + byte_stable::ByteStable {
    /// Alias name unless overridden with `#[wire_name = ".."]`.
    const NAME: &'static str;

    /// Oldest first.
    const VERSION_HASHES: &'static [u64];

    fn version_size(type_hash: u64) -> Option<usize>;

    /// Casts `bytes` as `n` values of the version `type_hash` names and
    /// migrates them to `Self`. Zero-sized versions have no bytes, so `n` is
    /// the only source of the count.
    fn decode_versions(type_hash: u64, bytes: &[u8], n: usize) -> Result<Vec<Self>, DecodeError>;

    /// [`decode_versions`](Self::decode_versions), handing each value to `f`
    /// in order instead of collecting them. Nothing reaches `f` on error.
    fn decode_versions_each<F: FnMut(Self)>(
        type_hash: u64,
        bytes: &[u8],
        n: usize,
        mut f: F,
    ) -> Result<(), DecodeError> {
        for value in Self::decode_versions(type_hash, bytes, n)? {
            f(value);
        }
        Ok(())
    }
}

pub trait VisitorVersionedLeaf {
    fn visit_leaf<L: Versioned>(&mut self, leaf: &L);
}

/// Takes the leaf type a wire name resolves to, with how its values become
/// `F`.
pub trait VisitorLeafType<F> {
    fn visit_leaf_type<L: Versioned>(&mut self, wrap: impl Fn(L) -> F);
}

/// `visitor` behind one variant of family `F`, which `wrap` builds from `S`.
#[doc(hidden)]
pub struct WrapLeafType<'a, V, S, F> {
    pub visitor: &'a mut V,
    pub wrap: fn(S) -> F,
}

impl<V: VisitorLeafType<F>, S, F> VisitorLeafType<S> for WrapLeafType<'_, V, S, F> {
    fn visit_leaf_type<L: Versioned>(&mut self, into: impl Fn(L) -> S) {
        let wrap = self.wrap;
        self.visitor.visit_leaf_type::<L>(move |leaf| wrap(into(leaf)));
    }
}

pub trait HasVersionedLeaves: Copy {
    /// Wire name of every leaf position reachable from this type.
    const LEAF_NAMES: &'static [&'static str];

    fn visit_leaf<V: VisitorVersionedLeaf>(&self, visitor: &mut V);

    /// Hands `visitor` the leaf type at wire name `name`; false when no leaf
    /// position has that name.
    fn visit_leaf_type<V: VisitorLeafType<Self>>(name: &str, visitor: &mut V) -> bool;

    /// `None` when `blob`'s name and type match none of this type's positions.
    fn decode_blob<U: Versioned>(blob: &Blob, scratch: &mut Scratch) -> Option<Decoded<U, Self>>;

    /// [`decode_blob`](Self::decode_blob), handing each message to `f` as it
    /// decodes.
    fn decode_blob_into<U: Versioned, F: FnMut(InternalMessage<Self>)>(
        blob: &Blob,
        scratch: &mut Scratch,
        mut f: F,
    ) -> Option<Result<U, DecodeError>> {
        Some(Self::decode_blob::<U>(blob, scratch)?.map(|(meta, msgs)| {
            for msg in msgs {
                f(msg);
            }
            meta
        }))
    }

    /// Decompresses `blob`'s messages into `payload` for
    /// [`decode_blob_range_into`](Self::decode_blob_range_into); `None` as for
    /// [`decode_blob`](Self::decode_blob).
    fn decompress_blob(blob: &Blob, payload: &mut Scratch) -> Option<Result<(), DecodeError>>;

    /// Messages `start..start + n` of `blob`, from the `payload`
    /// [`decompress_blob`](Self::decompress_blob) filled.
    fn decode_blob_range_into<F: FnMut(InternalMessage<Self>)>(
        blob: &Blob,
        payload: &Scratch,
        start: usize,
        n: usize,
        f: F,
    ) -> Option<Result<(), DecodeError>>;
}

pub const fn concat_names<const N: usize>(parts: &[&'static [&'static str]]) -> [&'static str; N] {
    let mut out = [""; N];
    let mut k = 0;
    let mut p = 0;
    while p < parts.len() {
        let mut i = 0;
        while i < parts[p].len() {
            out[k] = parts[p][i];
            k += 1;
            i += 1;
        }
        p += 1;
    }
    assert!(k == N);
    out
}

pub const fn str_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

pub const fn names_disjoint(a: &[&str], b: &[&str]) -> bool {
    let mut i = 0;
    while i < a.len() {
        let mut j = 0;
        while j < b.len() {
            if str_eq(a[i], b[j]) {
                return false;
            }
            j += 1;
        }
        i += 1;
    }
    true
}

pub const fn name_fits(name: &str) -> bool {
    name.len() <= TYPE_NAME_LEN
}

/// Whether `name` is one path component.
///
/// It must be non-empty, not `.` or `..`, and free of `/`, `\` and NUL. On a
/// receiver a blob's `type_name` and any sender-supplied metadata are
/// untrusted; check them with this before using them as a path component.
pub fn name_is_path_component(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && !name.contains(['/', '\\', '\0'])
}
