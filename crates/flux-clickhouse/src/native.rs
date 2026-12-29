//! Native block format: cursor primitives, type parsing, block decoding,
//! and transposition of `RowBinary` rows into a column-major block.

use std::collections::HashMap;

const LOW_CARDINALITY_VERSION: u64 = 1;
const NEEDS_GLOBAL_DICTIONARY: u64 = 1 << 8;
const HAS_ADDITIONAL_KEYS: u64 = 1 << 9;
const NEEDS_DICTIONARY_UPDATE: u64 = 1 << 10;
/// The server's own limit on a `FixedString` width.
const MAX_FIXED_STRING_WIDTH: usize = 0xFF_FFFF;
/// Deepest type nesting accepted; every walk over a type recurses per level.
const MAX_TYPE_DEPTH: usize = 32;

/// One column of a native block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_name: String,
}

/// A decoded block: the column headers and one entry per cell.
///
/// Cells carry the value's native bytes, `None` for a NULL, little-endian for
/// numbers, unprefixed for strings, and `RowBinary` for the composite types:
/// count then elements for an array or a map, fields back to back for a
/// tuple.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Output {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
}

pub(crate) fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(crate) fn put_string(out: &mut Vec<u8>, bytes: &[u8]) {
    put_uvarint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

const COMPRESS_METHOD_LZ4: u8 = 0x82;
const COMPRESS_METHOD_ZSTD: u8 = 0x90;
const CHECKSUM_LEN: usize = 16;
/// The compressed envelope header: the method byte, the envelope size
/// including the header, and the decompressed size.
const COMPRESSED_HEADER_LEN: usize = 9;

/// The codec this client compresses its blocks with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Codec {
    Lz4,
    Zstd(i32),
}

/// Wraps `raw` in one compressed envelope: the checksum over the header and
/// the payload, then the header, then the payload.
pub(crate) fn compress_block(raw: &[u8], codec: Codec) -> Vec<u8> {
    let (method, payload) = match codec {
        Codec::Lz4 => (COMPRESS_METHOD_LZ4, lz4_flex::block::compress(raw)),
        Codec::Zstd(level) => {
            (COMPRESS_METHOD_ZSTD, zstd::bulk::compress(raw, level).expect("zstd compression"))
        }
    };
    let mut envelope = Vec::with_capacity(COMPRESSED_HEADER_LEN + payload.len());
    envelope.push(method);
    envelope.extend_from_slice(&((COMPRESSED_HEADER_LEN + payload.len()) as u32).to_le_bytes());
    envelope.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    envelope.extend_from_slice(&payload);
    let mut out = Vec::with_capacity(CHECKSUM_LEN + envelope.len());
    out.extend_from_slice(&checksum(&envelope));
    out.extend_from_slice(&envelope);
    out
}

/// Reads one compressed envelope in either codec, verifying the checksum
/// before anything is trusted. `budget` caps the declared size before it is
/// allocated; breaching it sets [`Cursor::too_large`] rather than `invalid`.
pub(crate) fn read_compressed(cursor: &mut Cursor<'_>, budget: usize) -> Option<Vec<u8>> {
    let wire = cursor.bytes(CHECKSUM_LEN)?;
    let method = cursor.u8()?;
    if method != COMPRESS_METHOD_LZ4 && method != COMPRESS_METHOD_ZSTD {
        return cursor.fail("unknown compression method")
    }
    let compressed = cursor.u32()? as usize;
    let original = cursor.u32()? as usize;
    let Some(payload_len) = compressed.checked_sub(COMPRESSED_HEADER_LEN) else {
        return cursor.fail("compressed size smaller than its header")
    };
    if original > budget {
        cursor.too_large = true;
        return None
    }
    let payload = cursor.bytes(payload_len)?;
    let mut envelope = Vec::with_capacity(compressed);
    envelope.push(method);
    envelope.extend_from_slice(&(compressed as u32).to_le_bytes());
    envelope.extend_from_slice(&(original as u32).to_le_bytes());
    envelope.extend_from_slice(payload);
    if wire != checksum(&envelope) {
        return cursor.fail("compressed block failed its checksum")
    }
    let raw = if method == COMPRESS_METHOD_LZ4 {
        lz4_flex::block::decompress(payload, original).ok()
    } else {
        zstd::bulk::decompress(payload, original).ok().filter(|raw| raw.len() == original)
    };
    if let Some(raw) = raw {
        return Some(raw)
    }
    cursor.fail("compressed block does not decompress")
}

/// The envelope checksum: `CityHash` 1.0.2, the version the server pins, with
/// its words on the wire high word first.
fn checksum(envelope: &[u8]) -> [u8; CHECKSUM_LEN] {
    let hash = cityhash_rs::cityhash_102_128(envelope);
    let mut out = [0; CHECKSUM_LEN];
    out[..8].copy_from_slice(&((hash >> 64) as u64).to_le_bytes());
    out[8..].copy_from_slice(&(hash as u64).to_le_bytes());
    out
}

/// Appends `raw` as one block, compressed when the query negotiated it.
pub(crate) fn push_block(out: &mut Vec<u8>, raw: &[u8], codec: Option<Codec>) {
    if let Some(codec) = codec {
        out.extend_from_slice(&compress_block(raw, codec));
    } else {
        out.extend_from_slice(raw);
    }
}

/// Reader over one receive buffer. Every method yields `None` when the bytes
/// ran out, which the caller reads as "wait for more"; a stream that can never
/// parse is caught by the client's output budget instead. Malformed content
/// that is recognisably wrong sets [`Cursor::invalid`].
pub(crate) struct Cursor<'a> {
    data: &'a [u8],
    pub(crate) invalid: Option<&'static str>,
    pub(crate) too_large: bool,
    /// Bytes that low cardinality keys may still expand into. Every key copies
    /// a dictionary value, so their size is not bounded by the bytes received.
    pub(crate) budget: usize,
    /// Decoded dictionary bytes beyond their wire representation.
    pub(crate) expanded_excess: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, invalid: None, too_large: false, budget: usize::MAX, expanded_excess: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        let (first, rest) = self.data.split_first()?;
        self.data = rest;
        Some(*first)
    }

    pub(crate) fn bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        if self.data.len() < len {
            return None
        }
        let (head, rest) = self.data.split_at(len);
        self.data = rest;
        Some(head)
    }

    pub(crate) fn uvarint(&mut self) -> Option<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(value)
            }
        }
        self.fail("varint longer than 64 bits")
    }

    pub(crate) fn string(&mut self) -> Option<&'a [u8]> {
        let len = self.uvarint()? as usize;
        self.bytes(len)
    }

    pub(crate) fn owned_string(&mut self) -> Option<String> {
        let bytes = self.string()?;
        Some(String::from_utf8_lossy(bytes).into_owned())
    }

    pub(crate) fn i32(&mut self) -> Option<i32> {
        Some(i32::from_le_bytes(self.bytes(4)?.try_into().ok()?))
    }

    pub(crate) fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.bytes(4)?.try_into().ok()?))
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.bytes(8)?.try_into().ok()?))
    }

    pub(crate) fn fail<T>(&mut self, reason: &'static str) -> Option<T> {
        self.invalid = Some(reason);
        None
    }
}

/// The wire layout of a column, which is all the client needs of a type: its
/// fixed width, or how its parts nest.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Type {
    Fixed(usize),
    Str,
    Nullable(Box<Type>),
    Array(Box<Type>),
    Tuple(Vec<Type>),
    LowCardinality(Box<Type>),
}

impl Type {
    fn parse(name: &str) -> Option<Self> {
        Self::parse_nested(name, 0)
    }

    fn parse_nested(name: &str, depth: usize) -> Option<Self> {
        if depth > MAX_TYPE_DEPTH {
            return None
        }
        let depth = depth + 1;
        let name = name.trim();
        if let Some(args) = Self::args(name, "Nullable") {
            return Some(Self::Nullable(Box::new(Self::parse_nested(args, depth)?)))
        }
        if let Some(args) = Self::args(name, "Array") {
            return Some(Self::Array(Box::new(Self::parse_nested(args, depth)?)))
        }
        if let Some(args) = Self::args(name, "LowCardinality") {
            return Some(Self::LowCardinality(Box::new(Self::parse_nested(args, depth)?)))
        }
        if let Some(args) = Self::args(name, "Tuple") {
            return Some(Self::Tuple(
                Self::split(args)
                    .iter()
                    .map(|arg| Self::parse_field(arg, depth))
                    .collect::<Option<_>>()?,
            ))
        }
        // A map is laid out like the array of pairs it is.
        if let Some(args) = Self::args(name, "Map") {
            let [key, value] = Self::split(args)[..] else { return None };
            let pair = Self::Tuple(vec![
                Self::parse_nested(key, depth)?,
                Self::parse_nested(value, depth)?,
            ]);
            return Some(Self::Array(Box::new(pair)))
        }
        // A zero width would let a column of any row count consume no input.
        if let Some(len) = Self::args(name, "FixedString") {
            let width = len.trim().parse().ok()?;
            return (1..=MAX_FIXED_STRING_WIDTH).contains(&width).then_some(Self::Fixed(width))
        }
        if let Some(args) = Self::args(name, "Decimal") {
            let precision: u32 = Self::split(args).first()?.parse().ok()?;
            return Some(Self::Fixed(match precision {
                0..=9 => 4,
                10..=18 => 8,
                19..=38 => 16,
                39..=76 => 32,
                _ => return None,
            }))
        }
        Some(match name.split('(').next().unwrap_or(name) {
            "String" => Self::Str,
            "Bool" | "Int8" | "UInt8" | "Enum8" => Self::Fixed(1),
            "Int16" | "UInt16" | "Enum16" | "Date" => Self::Fixed(2),
            "Int32" | "UInt32" | "Float32" | "Date32" | "DateTime" | "IPv4" | "Decimal32" => {
                Self::Fixed(4)
            }
            "Int64" | "UInt64" | "Float64" | "DateTime64" | "Decimal64" => Self::Fixed(8),
            "Int128" | "UInt128" | "UUID" | "IPv6" | "Decimal128" => Self::Fixed(16),
            "Int256" | "UInt256" | "Decimal256" => Self::Fixed(32),
            _ => return None,
        })
    }

    /// A tuple field, which may carry a name before its type.
    fn parse_field(field: &str, depth: usize) -> Option<Self> {
        Self::parse_nested(field, depth).or_else(|| {
            let (name, ty) = field.split_once(' ')?;
            // Only a quoted name holds a parenthesis, and a field starting with
            // a backtick fails the direct parse at once; reparsing a type from
            // its first space would walk the same nesting again, doubling work
            // per level.
            if name.contains('(') && !name.starts_with('`') {
                return None
            }
            Self::parse_nested(ty, depth)
        })
    }

    /// The arguments of `Name(...)`, if that is what this type is.
    fn args<'a>(name: &'a str, outer: &str) -> Option<&'a str> {
        name.strip_prefix(outer)?.strip_prefix('(')?.strip_suffix(')')
    }

    /// Splits type arguments on the commas that separate them, leaving those
    /// nested inside parentheses or enum labels alone.
    fn split(args: &str) -> Vec<&str> {
        let mut parts = Vec::new();
        let (mut depth, mut quoted, mut start) = (0u32, false, 0);
        for (at, character) in args.char_indices() {
            match character {
                '\'' => quoted = !quoted,
                '(' if !quoted => depth += 1,
                ')' if !quoted => depth = depth.saturating_sub(1),
                ',' if !quoted && depth == 0 => {
                    parts.push(args[start..at].trim());
                    start = at + 1;
                }
                _ => {}
            }
        }
        parts.push(args[start..].trim());
        parts
    }

    /// The type a low cardinality dictionary stores, and whether index zero is
    /// reserved for NULL.
    fn dictionary(&self) -> (&Self, bool) {
        match self {
            Self::Nullable(inner) => (inner, true),
            other => (other, false),
        }
    }

    /// Whether `ColumnBuf` and `transpose` can encode values of this type.
    fn can_encode(&self) -> bool {
        match self {
            Self::Fixed(_) | Self::Str => true,
            Self::Nullable(inner) | Self::Array(inner) => inner.can_encode(),
            Self::Tuple(fields) => fields.iter().all(Self::can_encode),
            Self::LowCardinality(inner) => {
                let (leaf, _) = inner.dictionary();
                matches!(leaf, Self::Fixed(_) | Self::Str)
            }
        }
    }

    /// Reads one `RowBinary` value into the column buffers.
    fn transpose(&self, cursor: &mut Cursor<'_>, buf: &mut ColumnBuf) -> Option<()> {
        match (self, buf) {
            (Self::Fixed(width), ColumnBuf::Leaf(values)) => {
                values.extend_from_slice(cursor.bytes(*width)?);
            }
            (Self::Str, ColumnBuf::Leaf(values)) => {
                let text = cursor.string()?;
                put_string(values, text);
            }
            (Self::Nullable(inner), ColumnBuf::Nullable { nulls, values }) => {
                let is_null = cursor.u8()?;
                nulls.push(is_null);
                if is_null == 0 {
                    inner.transpose(cursor, values)?;
                } else {
                    inner.write_default(values);
                }
            }
            (Self::Array(inner), ColumnBuf::Array { offsets, len, values }) => {
                let count = cursor.uvarint()?;
                let Some(new_len) = len.checked_add(count) else {
                    return cursor.fail("array element count overflows")
                };
                *len = new_len;
                offsets.extend_from_slice(&len.to_le_bytes());
                for _ in 0..count {
                    inner.transpose(cursor, values)?;
                }
            }
            (Self::Tuple(fields), ColumnBuf::Tuple(values)) => {
                for (field, value) in fields.iter().zip(values) {
                    field.transpose(cursor, value)?;
                }
            }
            (Self::LowCardinality(inner), ColumnBuf::Dictionary { dict, index, keys, entries }) => {
                let (leaf, nullable) = inner.dictionary();
                if nullable && cursor.u8()? != 0 {
                    keys.push(0);
                    return Some(())
                }
                let mut value = ColumnBuf::Leaf(Vec::new());
                leaf.transpose(cursor, &mut value)?;
                let ColumnBuf::Leaf(value) = value else { unreachable!("a leaf stays a leaf") };
                let next = index.len() as u64 + u64::from(nullable);
                keys.push(*index.entry(value.clone()).or_insert_with(|| {
                    dict.extend_from_slice(&value);
                    *entries += 1;
                    next
                }));
            }
            _ => return cursor.fail("column buffer does not match its type"),
        }
        Some(())
    }

    /// Writes the placeholder a NULL still occupies in the values array.
    fn write_default(&self, buf: &mut ColumnBuf) {
        match (self, buf) {
            (Self::Fixed(width), ColumnBuf::Leaf(values)) => values.resize(values.len() + width, 0),
            (Self::Str, ColumnBuf::Leaf(values)) => values.push(0),
            (Self::Nullable(inner), ColumnBuf::Nullable { nulls, values }) => {
                nulls.push(1);
                inner.write_default(values);
            }
            (Self::Array(_), ColumnBuf::Array { offsets, len, .. }) => {
                offsets.extend_from_slice(&len.to_le_bytes());
            }
            (Self::Tuple(fields), ColumnBuf::Tuple(values)) => {
                for (field, value) in fields.iter().zip(values) {
                    field.write_default(value);
                }
            }
            (Self::LowCardinality(_), ColumnBuf::Dictionary { keys, .. }) => keys.push(0),
            _ => unreachable!("column buffer is built from its own type"),
        }
    }

    // Native format puts every nested dictionary version before the column data.
    fn read_prefix(&self, cursor: &mut Cursor<'_>) -> Option<()> {
        match self {
            Self::LowCardinality(_) => {
                if cursor.u64()? != LOW_CARDINALITY_VERSION {
                    return cursor.fail("unknown low cardinality version")
                }
            }
            Self::Nullable(inner) | Self::Array(inner) => inner.read_prefix(cursor)?,
            Self::Tuple(fields) => {
                for field in fields {
                    field.read_prefix(cursor)?;
                }
            }
            Self::Fixed(_) | Self::Str => {}
        }
        Some(())
    }

    /// Reads a whole column, returning each row's value in `RowBinary` form.
    fn read_column(&self, cursor: &mut Cursor<'_>, rows: usize) -> Option<Vec<Vec<u8>>> {
        // Every row of every type takes at least one byte, so a larger count
        // cannot be satisfied by what has arrived; checking before allocating
        // keeps a forged count from sizing buffers.
        if rows > cursor.remaining() {
            return None
        }
        match self {
            Self::Fixed(width) => {
                (0..rows).map(|_| cursor.bytes(*width).map(<[u8]>::to_vec)).collect()
            }
            Self::Str => (0..rows)
                .map(|_| {
                    let text = cursor.string()?;
                    let mut cell = Vec::with_capacity(text.len() + 1);
                    put_string(&mut cell, text);
                    Some(cell)
                })
                .collect(),
            Self::Nullable(inner) => {
                let nulls = cursor.bytes(rows)?.to_vec();
                let values = inner.read_column(cursor, rows)?;
                Some(
                    nulls
                        .into_iter()
                        .zip(values)
                        .map(|(is_null, value)| {
                            let mut cell = vec![is_null];
                            if is_null == 0 {
                                cell.extend_from_slice(&value);
                            }
                            cell
                        })
                        .collect(),
                )
            }
            Self::Array(inner) => {
                let mut ends = Vec::with_capacity(rows);
                for _ in 0..rows {
                    ends.push(cursor.u64()? as usize);
                }
                let total = ends.last().copied().unwrap_or(0);
                if ends.windows(2).any(|pair| pair[0] > pair[1]) {
                    return cursor.fail("array offsets are not monotonic")
                }
                let values = inner.read_column(cursor, total)?;
                let mut cells = Vec::with_capacity(rows);
                let mut start = 0;
                for end in ends {
                    let mut cell = Vec::new();
                    put_uvarint(&mut cell, (end - start) as u64);
                    for value in &values[start..end] {
                        cell.extend_from_slice(value);
                    }
                    cells.push(cell);
                    start = end;
                }
                Some(cells)
            }
            Self::Tuple(fields) => {
                let mut cells = vec![Vec::new(); rows];
                for field in fields {
                    for (cell, value) in cells.iter_mut().zip(field.read_column(cursor, rows)?) {
                        cell.extend_from_slice(&value);
                    }
                }
                Some(cells)
            }
            Self::LowCardinality(inner) => Self::read_dictionary(cursor, inner, rows),
        }
    }

    /// Reads a low cardinality column: the dictionary, then one key per row.
    fn read_dictionary(cursor: &mut Cursor<'_>, inner: &Self, rows: usize) -> Option<Vec<Vec<u8>>> {
        if rows == 0 {
            return Some(Vec::new())
        }
        let start_remaining = cursor.remaining();
        let flags = cursor.u64()?;
        if flags & NEEDS_GLOBAL_DICTIONARY != 0 {
            return cursor.fail("low cardinality global dictionaries are not supported")
        }
        let key_width = match flags & 0xff {
            0 => 1,
            1 => 2,
            2 => 4,
            3 => 8,
            _ => return cursor.fail("unknown low cardinality key width"),
        };
        let dictionary_len = cursor.u64()? as usize;
        let (leaf, nullable) = inner.dictionary();
        let dictionary = leaf.read_column(cursor, dictionary_len)?;
        if cursor.u64()? as usize != rows {
            return cursor.fail("low cardinality key count does not match the block")
        }
        let mut cells = Vec::with_capacity(rows);
        let mut decoded = 0;
        for _ in 0..rows {
            let mut key = 0;
            for (shift, byte) in cursor.bytes(key_width)?.iter().enumerate() {
                key |= usize::from(*byte) << (8 * shift);
            }
            let Some(value) = dictionary.get(key) else {
                return cursor.fail("low cardinality key outside the dictionary")
            };
            let cell = match (nullable, key) {
                (true, 0) => vec![1],
                (true, _) => [&[0][..], value].concat(),
                (false, _) => value.clone(),
            };
            decoded += cell.len();
            if decoded > cursor.budget {
                cursor.too_large = true;
                return None
            }
            cells.push(cell);
        }
        cursor.budget -= decoded;
        let dict_wire = start_remaining - cursor.remaining();
        cursor.expanded_excess =
            cursor.expanded_excess.saturating_add(decoded.saturating_sub(dict_wire));
        Some(cells)
    }

    /// Strips the `RowBinary` framing a caller does not want to see: the null
    /// flag becomes `None`, and a string loses its length prefix.
    fn cell(&self, mut value: Vec<u8>) -> Option<Vec<u8>> {
        match self {
            Self::Nullable(inner) => {
                let is_null = value.remove(0) != 0;
                if is_null { None } else { inner.cell(value) }
            }
            Self::LowCardinality(inner) => inner.cell(value),
            Self::Str => {
                let prefix = value.iter().position(|byte| byte & 0x80 == 0)? + 1;
                Some(value.split_off(prefix))
            }
            _ => Some(value),
        }
    }
}

/// A block half-decoded when the bytes ran out: the columns done so far and
/// how many block bytes they spanned, so the next attempt resumes after them.
pub(crate) struct BlockResume {
    columns: Vec<Column>,
    rows: Vec<Vec<Option<Vec<u8>>>>,
    row_count: usize,
    column_count: usize,
    consumed: usize,
    expanded: usize,
    expanded_excess: usize,
}

impl BlockResume {
    /// Reads the block header: info fields and the column and row counts.
    fn read_header(cursor: &mut Cursor<'_>) -> Option<Self> {
        let start = cursor.remaining();
        loop {
            match cursor.uvarint()? {
                0 => break,
                1 => cursor.bytes(1)?,
                2 => cursor.bytes(4)?,
                _ => return cursor.fail("unknown block info field"),
            };
        }
        let column_count = cursor.uvarint()? as usize;
        let row_count = cursor.uvarint()? as usize;
        // Each column takes at least one byte per row, which bounds the cells
        // allocated below by the bytes that have arrived.
        if column_count.saturating_mul(row_count.max(1)).max(row_count) > cursor.remaining() {
            return None
        }
        Some(Self {
            columns: Vec::with_capacity(column_count),
            rows: vec![Vec::with_capacity(column_count); row_count],
            row_count,
            column_count,
            consumed: start - cursor.remaining(),
            expanded: 0,
            expanded_excess: 0,
        })
    }
}

/// Column-major buffers mirroring one [`Type`]'s nesting.
enum ColumnBuf {
    Leaf(Vec<u8>),
    Nullable { nulls: Vec<u8>, values: Box<ColumnBuf> },
    Array { offsets: Vec<u8>, len: u64, values: Box<ColumnBuf> },
    Tuple(Vec<ColumnBuf>),
    Dictionary { dict: Vec<u8>, index: HashMap<Vec<u8>, u64>, keys: Vec<u64>, entries: u64 },
}

impl ColumnBuf {
    fn new(ty: &Type) -> Self {
        match ty {
            Type::Fixed(_) | Type::Str => Self::Leaf(Vec::new()),
            Type::Nullable(inner) => {
                Self::Nullable { nulls: Vec::new(), values: Box::new(Self::new(inner)) }
            }
            Type::Array(inner) => {
                Self::Array { offsets: Vec::new(), len: 0, values: Box::new(Self::new(inner)) }
            }
            Type::Tuple(fields) => Self::Tuple(fields.iter().map(Self::new).collect()),
            Type::LowCardinality(inner) => {
                // A nullable dictionary reserves index zero for the NULL a key
                // of zero stands for.
                let (leaf, nullable) = inner.dictionary();
                let mut dict = Self::Leaf(Vec::new());
                if nullable {
                    leaf.write_default(&mut dict);
                }
                let Self::Leaf(dict) = dict else { unreachable!("a leaf stays a leaf") };
                Self::Dictionary {
                    dict,
                    index: HashMap::new(),
                    keys: Vec::new(),
                    entries: u64::from(nullable),
                }
            }
        }
    }

    fn write_prefix(&self, out: &mut Vec<u8>) {
        match self {
            Self::Dictionary { .. } => {
                out.extend_from_slice(&LOW_CARDINALITY_VERSION.to_le_bytes());
            }
            Self::Nullable { values, .. } | Self::Array { values, .. } => values.write_prefix(out),
            Self::Tuple(fields) => {
                for field in fields {
                    field.write_prefix(out);
                }
            }
            Self::Leaf(_) => {}
        }
    }

    fn write(self, out: &mut Vec<u8>) {
        match self {
            Self::Leaf(values) => out.extend_from_slice(&values),
            Self::Nullable { nulls, values } => {
                out.extend_from_slice(&nulls);
                values.write(out);
            }
            Self::Array { offsets, values, .. } => {
                out.extend_from_slice(&offsets);
                values.write(out);
            }
            Self::Tuple(fields) => {
                for field in fields {
                    field.write(out);
                }
            }
            Self::Dictionary { dict, keys, entries, .. } => {
                if keys.is_empty() {
                    return;
                }
                let (key_type, key_width) = match entries {
                    0..=0xff => (0, 1),
                    0x100..=0xffff => (1, 2),
                    0x1_0000..=0xffff_ffff => (2, 4),
                    _ => (3, 8),
                };
                let flags = key_type | HAS_ADDITIONAL_KEYS | NEEDS_DICTIONARY_UPDATE;
                out.extend_from_slice(&flags.to_le_bytes());
                out.extend_from_slice(&entries.to_le_bytes());
                out.extend_from_slice(&dict);
                out.extend_from_slice(&(keys.len() as u64).to_le_bytes());
                for key in keys {
                    out.extend_from_slice(&key.to_le_bytes()[..key_width]);
                }
            }
        }
    }
}

impl Output {
    /// Appends an empty block, which ends external tables and insert data.
    pub(crate) fn write_empty(out: &mut Vec<u8>) {
        Self::write_info(out);
        put_uvarint(out, 0);
        put_uvarint(out, 0);
    }

    /// Appends the `RowBinary` `body` as a block laid out for `columns`, whose
    /// types the server sent in its header block.
    pub(crate) fn write_rowbinary(
        columns: &[Column],
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        let types = columns
            .iter()
            .map(|column| Type::parse(&column.type_name).filter(Type::can_encode))
            .collect::<Option<Vec<_>>>()
            .ok_or("insert into a column type this client cannot encode")?;
        if columns.is_empty() && !body.is_empty() {
            return Err("insert header has no columns for non-empty body")
        }
        let mut bufs: Vec<_> = types.iter().map(ColumnBuf::new).collect();
        let mut cursor = Cursor::new(body);
        let mut rows = 0;
        while cursor.remaining() > 0 {
            for (ty, buf) in types.iter().zip(&mut bufs) {
                if ty.transpose(&mut cursor, buf).is_none() {
                    return Err(cursor.invalid.unwrap_or("insert row ended mid-value"))
                }
            }
            rows += 1;
        }
        Self::write_info(out);
        put_uvarint(out, columns.len() as u64);
        put_uvarint(out, rows);
        for (column, buf) in columns.iter().zip(bufs) {
            put_string(out, column.name.as_bytes());
            put_string(out, column.type_name.as_bytes());
            if rows != 0 {
                buf.write_prefix(out);
                buf.write(out);
            }
        }
        Ok(())
    }

    /// Decodes a block, resuming after the columns a previous attempt finished
    /// instead of decoding them again: native packets carry no length, so a
    /// block split across segments would otherwise be re-decoded per segment.
    pub(crate) fn read_resume(
        cursor: &mut Cursor<'_>,
        resume: &mut Option<BlockResume>,
    ) -> Option<Self> {
        let state = match resume {
            Some(state) => {
                cursor.bytes(state.consumed)?;
                cursor.budget = cursor.budget.saturating_sub(state.expanded);
                cursor.expanded_excess = state.expanded_excess;
                state
            }
            None => resume.insert(BlockResume::read_header(cursor)?),
        };
        while state.columns.len() < state.column_count {
            let before = cursor.remaining();
            let budget_before = cursor.budget;
            let name = cursor.owned_string()?;
            let type_name = cursor.owned_string()?;
            let Some(ty) = Type::parse(&type_name) else {
                return cursor.fail("server sent a column type this client cannot decode")
            };
            if state.row_count != 0 {
                ty.read_prefix(cursor)?;
            }
            for (row, value) in state.rows.iter_mut().zip(ty.read_column(cursor, state.row_count)?)
            {
                row.push(ty.cell(value));
            }
            state.columns.push(Column { name, type_name });
            state.consumed += before - cursor.remaining();
            state.expanded = state.expanded.saturating_add(budget_before - cursor.budget);
            state.expanded_excess = cursor.expanded_excess;
        }
        Some(Self {
            columns: std::mem::take(&mut state.columns),
            rows: std::mem::take(&mut state.rows),
        })
    }

    fn write_info(out: &mut Vec<u8>) {
        put_uvarint(out, 1);
        out.push(0);
        put_uvarint(out, 2);
        out.extend_from_slice(&(-1i32).to_le_bytes());
        put_uvarint(out, 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_low_cardinality_prefixes() {
        let columns = vec![Column {
            name: "x".into(),
            type_name: "Tuple(Array(LowCardinality(String)), Array(LowCardinality(Nullable(String))), Array(LowCardinality(String)))".into(),
        }];
        let rows =
            [(vec!["", ""], vec![None, Some("")], Vec::<&str>::new()), (vec![], vec![], vec![])];
        let mut body = Vec::new();
        let mut cells = Vec::new();
        for row in &rows {
            let start = body.len();
            crate::rowbinary::encode(&mut body, row).unwrap();
            cells.push(vec![Some(body[start..].to_vec())]);
        }

        // ClickHouse Native layout: all dictionary versions precede tuple data,
        // including the dictionary of the array with no elements.
        let mut expected = Vec::new();
        Output::write_info(&mut expected);
        expected.extend_from_slice(&[1, 2]);
        put_string(&mut expected, columns[0].name.as_bytes());
        put_string(&mut expected, columns[0].type_name.as_bytes());
        for word in [1u64, 1, 1, 2, 2, 0x600, 1] {
            expected.extend_from_slice(&word.to_le_bytes());
        }
        expected.push(0);
        expected.extend_from_slice(&2u64.to_le_bytes());
        expected.extend_from_slice(&[0, 0]);
        for word in [2u64, 2, 0x600, 2] {
            expected.extend_from_slice(&word.to_le_bytes());
        }
        expected.extend_from_slice(&[0, 0]);
        expected.extend_from_slice(&2u64.to_le_bytes());
        expected.extend_from_slice(&[0, 1]);
        expected.extend_from_slice(&[0; 16]);

        let mut encoded = Vec::new();
        Output::write_rowbinary(&columns, &body, &mut encoded).unwrap();
        assert_eq!(encoded, expected);
        let mut cursor = Cursor::new(&expected);
        let decoded = Output::read_resume(&mut cursor, &mut None).unwrap();
        assert_eq!(decoded, Output { columns, rows: cells });
        assert_eq!(cursor.remaining(), 0);
    }

    fn block(column_count: u64, row_count: u64, type_name: &str, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        Output::write_info(&mut out);
        put_uvarint(&mut out, column_count);
        put_uvarint(&mut out, row_count);
        put_string(&mut out, b"x");
        put_string(&mut out, type_name.as_bytes());
        out.extend_from_slice(data);
        out
    }

    fn decode(bytes: &[u8]) -> (Option<Output>, Option<&'static str>) {
        let mut cursor = Cursor::new(bytes);
        let output = Output::read_resume(&mut cursor, &mut None);
        (output, cursor.invalid)
    }

    #[test]
    fn huge_block_counts_wait_for_data() {
        assert_eq!(decode(&block(1 << 62, 1 << 62, "UInt8", &[])), (None, None));
    }

    #[test]
    fn oversized_array_total_waits_for_data() {
        let data = (1u64 << 40).to_le_bytes();
        assert_eq!(decode(&block(1, 1, "Array(Tuple(UInt8))", &data)), (None, None));
    }

    #[test]
    fn low_cardinality_expansion_is_bounded_by_the_output_budget() {
        let (rows, value) = (64, [b'x'; 64]);
        let width = value.len();
        let mut data = Vec::new();
        for word in [LOW_CARDINALITY_VERSION, 0, 1] {
            data.extend_from_slice(&word.to_le_bytes());
        }
        put_string(&mut data, &value);
        data.extend_from_slice(&(rows as u64).to_le_bytes());
        data.resize(data.len() + rows, 0);
        let mut packet = Vec::new();
        put_uvarint(&mut packet, crate::SERVER_DATA);
        put_string(&mut packet, b"");
        packet.extend_from_slice(&block(1, rows as u64, "LowCardinality(String)", &data));
        let read = |budget| crate::Packet::read(&packet, false, budget, &mut None);
        assert!(matches!(read(rows * width), Err(crate::Error::TooLarge)));
        assert!(matches!(read(rows * (width + 1)), Ok(Some(_))));
    }

    #[test]
    fn zero_width_fixed_string_is_rejected() {
        let data = (1u64 << 40).to_le_bytes();
        assert_eq!(
            decode(&block(1, 1, "Array(FixedString(0))", &data)),
            (None, Some("server sent a column type this client cannot decode"))
        );
    }

    #[test]
    fn over_deep_type_is_rejected() {
        let nested = |depth| format!("{}UInt8{}", "Array(".repeat(depth), ")".repeat(depth));
        assert_eq!(Type::parse(&nested(100_000)), None);
        assert!(Type::parse(&nested(MAX_TYPE_DEPTH)).is_some());
    }

    #[test]
    fn unparseable_named_tuples_fail_promptly() {
        let depth = MAX_TYPE_DEPTH;
        let name = format!("{}x{}", "Tuple(Tuple(a ".repeat(depth), "))".repeat(depth));
        let started = std::time::Instant::now();
        assert_eq!(Type::parse(&name), None);
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(Type::parse("Tuple(`a(b)` UInt8)").is_some());
    }

    #[test]
    fn nullable_non_canonical_null_flags_decode_as_none() {
        // Nullable(UInt8): flag 2 is non-zero -> NULL (not Some([])).
        let (out, invalid) = decode(&block(1, 2, "Nullable(UInt8)", &[0, 2, 7, 9]));
        assert_eq!(invalid, None);
        assert_eq!(out.unwrap().rows, vec![vec![Some(vec![7])], vec![None]]);

        // Nested Nullable(Nullable(UInt8)) with outer flag 2 must not panic.
        let (out, invalid) = decode(&block(1, 1, "Nullable(Nullable(UInt8))", &[2, 0, 5]));
        assert_eq!(invalid, None);
        assert_eq!(out.unwrap().rows, vec![vec![None]]);

        // Nullable(String): flag 0 + empty string -> Some(b""), flag 1 and 2 -> None.
        let (out, invalid) = decode(&block(1, 3, "Nullable(String)", &[0, 1, 2, 0, 0, 0]));
        assert_eq!(invalid, None);
        assert_eq!(out.unwrap().rows, vec![vec![Some(Vec::new())], vec![None], vec![None]]);
    }

    #[test]
    fn write_rowbinary_rejects_empty_columns_non_leaf_low_cardinality_and_array_overflow() {
        let mut out = Vec::new();
        assert_eq!(
            Output::write_rowbinary(&[], &[1], &mut out),
            Err("insert header has no columns for non-empty body")
        );
        assert!(Output::write_rowbinary(&[], &[], &mut out).is_ok());

        for bad_type in [
            "LowCardinality(Nullable(Array(String)))",
            "LowCardinality(Nullable(Tuple(UInt8)))",
            "LowCardinality(Nullable(LowCardinality(String)))",
            "LowCardinality(Array(String))",
            "Tuple(LowCardinality(Nullable(Array(String))))",
        ] {
            let cols = [Column { name: "c".into(), type_name: bad_type.into() }];
            out.clear();
            assert_eq!(
                Output::write_rowbinary(&cols, &[], &mut out),
                Err("insert into a column type this client cannot encode"),
                "type {bad_type} should be rejected"
            );
        }

        // Row 1: 1-element Array(UInt8) ([1, 42]); Row 2: count = u64::MAX (overflows
        // len).
        let cols = [Column { name: "a".into(), type_name: "Array(UInt8)".into() }];
        let mut body = vec![1, 42];
        put_uvarint(&mut body, u64::MAX);
        out.clear();
        assert_eq!(
            Output::write_rowbinary(&cols, &body, &mut out),
            Err("array element count overflows")
        );
    }
}
