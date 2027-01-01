// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

mod iter;

#[cfg(test)]
mod iter_test;

pub use iter::Iter;

use super::block::{
    Block, Decodable, Decoder, DecoderMeta, Encodable, Encoder, ParsedItem, TRAILER_START_MARKER,
    Trailer, decoder::read_leb128, hash_index::Reader as HashIndexReader,
};
use crate::changed_in_range::{EntryValue, PointEntry};
use crate::io::Cursor;
use crate::io::{LittleEndian, ReadBytesExt};
use crate::key::InternalKey;
use crate::table::block::hash_index::{MARKER_CONFLICT, MARKER_FREE};
use crate::table::util::{SliceIndexes, compare_prefixed_slice};
use crate::value::KeyVersion;
use crate::{InternalValue, SeqNo, Slice, ValueType};
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
use core::ops::Bound;

/// The error of a data block entry that does not decode under a checksum that
/// holds, built only when it is returned.
#[cold]
fn undecodable_entry() -> crate::Error {
    crate::Error::InvalidHeader("data block: an entry does not decode")
}

/// The value-only result of a point read: the matched entry's version, its
/// value a slice of the block's bytes.
pub(crate) fn value_of(item: &DataBlockParsedItem, bytes: &Slice) -> KeyVersion {
    KeyVersion {
        value: item
            .value
            .as_ref()
            .map_or_else(Slice::empty, |v| bytes.slice(v.0..v.1)),
        seqno: item.seqno,
        value_type: item.value_type,
    }
}

/// [`value_of`] as the block's public reads return it.
fn value_parts(item: &DataBlockParsedItem, bytes: &Slice) -> (ValueType, SeqNo, Slice) {
    let version = value_of(item, bytes);
    (version.value_type, version.seqno, version.value)
}

impl Decodable<DataBlockParsedItem> for InternalValue {
    // Called once per probe of a data block's binary search: kept inline in
    // the search loop, as the block's other searches keep it.
    #[inline]
    fn parse_restart_key<'a>(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        data: &'a [u8],
        entries_end: usize,
    ) -> Option<(&'a [u8], SeqNo)> {
        // Slice-based decode (see `parse_full` / `read_leb128`).
        let buf: &[u8] = reader.get_ref();
        let mut pos = usize::try_from(reader.position()).ok()?;

        let value_type = *buf.get(pos)?;
        pos += 1;
        if value_type == TRAILER_START_MARKER {
            return None;
        }

        let (seqno, np) = read_leb128!(buf, pos);
        pos = np;

        let (key_len_raw, np) = read_leb128!(buf, pos);
        pos = np;
        let key_len = usize::try_from(key_len_raw)
            .ok()
            .filter(|&k| u16::try_from(k).is_ok())?;
        let key_start = offset.checked_add(pos)?;
        let key_end = key_start.checked_add(key_len)?;
        if key_end > entries_end {
            return None;
        }
        pos = pos.checked_add(key_len)?;

        let key = data.get(key_start..key_end)?;
        reader.set_position(pos as u64);
        Some((key, seqno))
    }

    fn parse_full(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        entries_end: usize,
    ) -> Option<DataBlockParsedItem> {
        // Slice-based decode: read from the cursor's buffer through a local
        // index instead of `Cursor::read_u8` per byte; advance the cursor once
        // at the end. See `read_leb128`.
        let buf: &[u8] = reader.get_ref();
        let mut pos = usize::try_from(reader.position()).ok()?;

        let value_type = *buf.get(pos)?;
        pos += 1;
        if value_type == TRAILER_START_MARKER {
            return None;
        }

        // The block's seqno-coding bit rides on its first entry only (see
        // `seqno_deltas`); on any other head it is an unknown type byte.
        let value_type = if offset == 0 {
            value_type & !SEQNO_DELTAS
        } else {
            value_type
        };
        let value_type = ValueType::try_from(value_type).ok()?;

        let (seqno, np) = read_leb128!(buf, pos);
        pos = np;

        let (key_len_raw, np) = read_leb128!(buf, pos);
        pos = np;
        // key_len is encoded as a u16 varint on the wire.
        let key_len = usize::try_from(key_len_raw)
            .ok()
            .filter(|&k| u16::try_from(k).is_ok())?;
        let key_start = offset.checked_add(pos)?;
        if key_start > entries_end {
            return None;
        }
        let key_end = key_start.checked_add(key_len)?;
        if key_end > entries_end {
            return None;
        }
        pos = pos.checked_add(key_len)?;

        let is_value = !value_type.is_tombstone();

        let val_len: usize = if is_value {
            let (val_len_raw, np) = read_leb128!(buf, pos);
            pos = np;
            // val_len is encoded as a u32 varint on the wire.
            usize::try_from(val_len_raw)
                .ok()
                .filter(|&v| u32::try_from(v).is_ok())?
        } else {
            0
        };
        let val_offset = offset.checked_add(pos)?;
        if val_offset > entries_end {
            return None;
        }
        let val_end = val_offset.checked_add(val_len)?;
        if val_end > entries_end {
            return None;
        }
        pos = pos.checked_add(val_len)?;
        reader.set_position(pos as u64);

        Some(if is_value {
            DataBlockParsedItem {
                value_type,
                seqno,
                prefix: None,
                key: SliceIndexes(key_start, key_end),
                value: Some(SliceIndexes(val_offset, val_end)),
            }
        } else {
            DataBlockParsedItem {
                value_type,
                seqno,
                prefix: None,
                key: SliceIndexes(key_start, key_end),
                value: None, // TODO: enum value/tombstone, so value is not Option for values
            }
        })
    }

    fn parse_truncated(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        base_key_offset: usize,
        base_key_end: usize,
        base_seqno: Option<SeqNo>,
        entries_end: usize,
    ) -> Option<DataBlockParsedItem> {
        Self::parse_truncated_in_walk(
            reader,
            offset,
            base_key_offset,
            base_key_end,
            base_seqno,
            entries_end,
        )
    }

    // Expanded in the walk, so the entry stays in registers until it is written
    // to the caller. Returned by a call, it is copied from the stack: its
    // one-byte kind is loaded back as part of a wider word right after it was
    // stored, and every entry waits for that store.
    #[expect(
        clippy::inline_always,
        reason = "past the size the inliner takes, and the point is the expansion"
    )]
    #[inline(always)]
    fn parse_truncated_in_walk(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        base_key_offset: usize,
        base_key_end: usize,
        base_seqno: Option<SeqNo>,
        entries_end: usize,
    ) -> Option<DataBlockParsedItem> {
        // Slice-based decode (see `parse_full` / `read_leb128`).
        let buf: &[u8] = reader.get_ref();
        let mut pos = usize::try_from(reader.position()).ok()?;

        let value_type = *buf.get(pos)?;
        pos += 1;
        if value_type == TRAILER_START_MARKER {
            return None;
        }
        // Only the block's first entry carries the seqno-coding bit, so a
        // flagged byte here fails the conversion like any other unknown type.
        let value_type = ValueType::try_from(value_type).ok()?;

        let (stored, np) = read_leb128!(buf, pos);
        pos = np;
        let seqno = match base_seqno {
            Some(head) => seqno_from_delta(stored, head),
            None => stored,
        };

        let (shared_raw, np) = read_leb128!(buf, pos);
        pos = np;
        let shared_prefix_len = usize::try_from(shared_raw)
            .ok()
            .filter(|&k| u16::try_from(k).is_ok())?;
        let (rest_raw, np) = read_leb128!(buf, pos);
        pos = np;
        let rest_key_len = usize::try_from(rest_raw)
            .ok()
            .filter(|&k| u16::try_from(k).is_ok())?;

        if base_key_end < base_key_offset || base_key_end > offset {
            return None;
        }
        // base_key_end is the byte offset where the restart head's key ends.
        // (base_key_end - base_key_offset) == restart_key_len, so this check
        // rejects shared_prefix_len > restart_key_len.
        let prefix_end = base_key_offset.checked_add(shared_prefix_len)?;
        if prefix_end > base_key_end {
            return None;
        }

        let key_offset = offset.checked_add(pos)?;
        if key_offset > entries_end {
            return None;
        }
        let key_end = key_offset.checked_add(rest_key_len)?;
        if key_end > entries_end {
            return None;
        }
        pos = pos.checked_add(rest_key_len)?;

        let is_value = !value_type.is_tombstone();

        let val_len: usize = if is_value {
            let (val_len_raw, np) = read_leb128!(buf, pos);
            pos = np;
            usize::try_from(val_len_raw)
                .ok()
                .filter(|&v| u32::try_from(v).is_ok())?
        } else {
            0
        };
        let val_offset = offset.checked_add(pos)?;
        if val_offset > entries_end {
            return None;
        }
        let val_end = val_offset.checked_add(val_len)?;
        if val_end > entries_end {
            return None;
        }
        pos = pos.checked_add(val_len)?;
        reader.set_position(pos as u64);

        Some(if is_value {
            DataBlockParsedItem {
                value_type,
                seqno,
                prefix: Some(SliceIndexes(base_key_offset, prefix_end)),
                key: SliceIndexes(key_offset, key_end),
                value: Some(SliceIndexes(val_offset, val_end)),
            }
        } else {
            DataBlockParsedItem {
                value_type,
                seqno,
                prefix: Some(SliceIndexes(base_key_offset, prefix_end)),
                key: SliceIndexes(key_offset, key_end),
                value: None,
            }
        })
    }

    fn seqno_deltas(entries: &[u8]) -> bool {
        entries
            .first()
            .is_some_and(|&byte| byte & SEQNO_DELTAS != 0)
    }
}

/// Set on the value-type byte of a block's first entry when the block's
/// non-head entries store their seqnos relative to their restart head's
/// rather than in full. Value types are 0..=5 and the trailer marker is 255,
/// so the bit never collides. It is set once per block rather than on every
/// head, where it would cost the compressor a literal per interval.
const SEQNO_DELTAS: u8 = 0x80;

/// The encoder's state: the current restart head's seqno, whether the block
/// stores seqno deltas, and whether the bit saying so is still to be written.
#[derive(Clone, Copy, Debug, Default)]
pub struct SeqnoCoding {
    head: SeqNo,
    deltas: bool,
    mark: bool,
}

impl SeqnoCoding {
    fn new(deltas: bool) -> Self {
        Self {
            head: 0,
            deltas,
            mark: deltas,
        }
    }
}

/// LEB128 length of `value`.
#[inline]
fn varint_len(value: u64) -> u32 {
    // 1 byte per started 7 bits, zero still one byte: ceil(bits / 7) for
    // bits in 1..=64 equals (9 * bits + 64) / 64, a multiply and a shift.
    let bits = 64 - (value | 1).leading_zeros();
    (9 * bits + 64) >> 6
}

/// Whether a block stores its non-head seqnos relative to their restart
/// head's: only when that takes fewer bytes than storing them in full.
/// Sequential writes give small deltas; seqnos scattered over a wide range
/// (random keys) give deltas as wide as the seqnos plus a sign bit, and even
/// at equal length such deltas compress worse than the seqnos, so those
/// blocks stay full.
fn block_uses_deltas(items: &[InternalValue], restart_interval: u8) -> bool {
    let (mut full, mut delta) = (0u64, 0u64);
    for interval in items.chunks(usize::from(restart_interval)) {
        let Some((head, rest)) = interval.split_first() else {
            continue;
        };
        for item in rest {
            full += u64::from(varint_len(item.key.seqno));
            delta += u64::from(varint_len(seqno_delta(item.key.seqno, head.key.seqno)));
        }
    }
    delta < full
}

/// A non-head entry's seqno as stored: the zigzag-encoded wrapping difference
/// from its restart head's, small in either direction (a later key written
/// later, an older version of the head's key).
/// Most bytes an entry's head takes: the type byte, a u64 LEB128 (10 bytes)
/// and two u16 LEB128s (3 bytes each).
const ENTRY_HEAD_MAX: usize = 1 + 10 + 3 + 3;

/// An entry's fixed fields, LEB128-encoded on the stack and written to the
/// block in one call rather than byte by byte.
struct EntryHead {
    buf: [u8; ENTRY_HEAD_MAX],
    len: usize,
}

impl EntryHead {
    #[inline]
    fn new(type_byte: u8) -> Self {
        let mut buf = [0; ENTRY_HEAD_MAX];
        buf[0] = type_byte;
        Self { buf, len: 1 }
    }

    /// Appends `value` as LEB128. The callers put one u64 and at most two
    /// u16 values, which `ENTRY_HEAD_MAX` holds.
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        clippy::cast_possible_truncation,
        reason = "len stays below ENTRY_HEAD_MAX for the fields the callers put; the low 7 bits are kept on purpose"
    )]
    fn put(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.buf[self.len] = (value as u8) | 0x80;
            value >>= 7;
            self.len += 1;
        }
        self.buf[self.len] = value as u8;
        self.len += 1;
    }

    #[inline]
    #[expect(clippy::indexing_slicing, reason = "len <= ENTRY_HEAD_MAX")]
    fn bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

/// Writes a value's LEB128 length and its bytes.
#[inline]
#[expect(
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "a u32 takes at most 5 LEB128 bytes; the low 7 bits are kept on purpose"
)]
fn write_value<W: crate::io::Write>(writer: &mut W, value: &[u8]) -> crate::Result<()> {
    #[expect(clippy::cast_possible_truncation, reason = "values are u32 length max")]
    let mut len = u64::from(value.len() as u32);
    let mut buf = [0u8; 5];
    let mut n = 0;
    while len >= 0x80 {
        buf[n] = (len as u8) | 0x80;
        len >>= 7;
        n += 1;
    }
    buf[n] = len as u8;
    writer.write_all(&buf[..=n])?;
    writer.write_all(value)?;
    Ok(())
}

#[inline]
fn seqno_delta(seqno: SeqNo, head_seqno: SeqNo) -> u64 {
    #[expect(
        clippy::cast_possible_wrap,
        reason = "the wrapping difference is reinterpreted as signed on purpose"
    )]
    let delta = seqno.wrapping_sub(head_seqno) as i64;
    #[expect(
        clippy::cast_sign_loss,
        reason = "zigzag maps the signed delta onto u64 bit for bit"
    )]
    let zigzag = ((delta << 1) ^ (delta >> 63)) as u64;
    zigzag
}

/// The inverse of [`seqno_delta`]: the seqno a stored delta names under its
/// restart head's. Every u64 decodes to some seqno, so a corrupt delta reads
/// as a wrong seqno, which the block checksum is there to catch.
#[inline]
fn seqno_from_delta(zigzag: u64, head_seqno: SeqNo) -> SeqNo {
    #[expect(
        clippy::cast_possible_wrap,
        reason = "zigzag decode reinterprets the low bit as the sign"
    )]
    let delta = ((zigzag >> 1) as i64) ^ -((zigzag & 1) as i64);
    #[expect(
        clippy::cast_sign_loss,
        reason = "the signed delta is applied as a wrapping difference"
    )]
    head_seqno.wrapping_add(delta as u64)
}

/// The encoder's state is the block's seqno coding: the entries after a
/// restart head store their seqno either as a delta from the head's or in
/// full, as the [`SEQNO_DELTAS`] bit on the block's first entry says.
impl Encodable<SeqnoCoding> for InternalValue {
    fn encode_full_into<W: crate::io::Write>(
        &self,
        writer: &mut W,
        coding: &mut SeqnoCoding,
    ) -> crate::Result<()> {
        // We encode restart markers as:
        // [value type (| seqno coding on the first)] [seqno] [user key len] [user key] [value len] [value]
        // 1                                          2       3              4          5?           6?

        let flag = if core::mem::take(&mut coding.mark) {
            SEQNO_DELTAS
        } else {
            0
        };
        let mut head = EntryHead::new(u8::from(self.key.value_type) | flag); // 1
        head.put(self.key.seqno); // 2
        coding.head = self.key.seqno;

        #[expect(clippy::cast_possible_truncation, reason = "keys are u16 length max")]
        head.put(u64::from(self.key.user_key.len() as u16)); // 3
        writer.write_all(head.bytes())?;
        writer.write_all(&self.key.user_key)?; // 4

        // NOTE: Only write value len + value if we are actually a value
        if !self.is_tombstone() {
            write_value(writer, &self.value)?; // 5, 6
        }

        Ok(())
    }

    fn encode_truncated_into<W: crate::io::Write>(
        &self,
        writer: &mut W,
        coding: &mut SeqnoCoding,
        shared_len: usize,
    ) -> crate::Result<()> {
        // We encode truncated values as:
        // [value type] [seqno or delta] [shared prefix len] [rest key len] [rest key] [value len] [value]
        // 1            2                3                   4              5          6?          7?

        let mut head = EntryHead::new(u8::from(self.key.value_type)); // 1
        let seqno = if coding.deltas {
            seqno_delta(self.key.seqno, coding.head)
        } else {
            self.key.seqno
        };
        head.put(seqno); // 2

        // TODO: maybe we can skip this varint altogether if prefix truncation = false

        #[expect(clippy::cast_possible_truncation, reason = "keys are u16 length max")]
        head.put(u64::from(shared_len as u16)); // 3

        let rest_len = self.key().len() - shared_len;

        #[expect(clippy::cast_possible_truncation, reason = "keys are u16 length max")]
        head.put(u64::from(rest_len as u16)); // 4
        writer.write_all(head.bytes())?;

        #[expect(
            clippy::expect_used,
            reason = "the shared len should not be greater than key length"
        )]
        let truncated_user_key = self
            .key
            .user_key
            .get(shared_len..)
            .expect("should be in bounds");

        writer.write_all(truncated_user_key)?; // 5

        // NOTE: Only write value len + value if we are actually a value
        if !self.is_tombstone() {
            write_value(writer, &self.value)?; // 6, 7
        }

        Ok(())
    }

    fn key(&self) -> &[u8] {
        &self.key.user_key
    }
}

#[derive(Debug)]
pub struct DataBlockParsedItem {
    pub value_type: ValueType,
    pub seqno: SeqNo,
    pub prefix: Option<SliceIndexes>,
    pub key: SliceIndexes,
    pub value: Option<SliceIndexes>,
}

impl ParsedItem<InternalValue> for DataBlockParsedItem {
    fn compare_key(
        &self,
        needle: &[u8],
        bytes: &[u8],
        cmp: &dyn crate::comparator::UserComparator,
    ) -> core::cmp::Ordering {
        // SAFETY: slice indexes come from the block parser which validates them
        // during decoding. The block format guarantees they are within bounds.
        if let Some(prefix) = &self.prefix {
            let prefix = unsafe { bytes.get_unchecked(prefix.0..prefix.1) };
            let rest_key = unsafe { bytes.get_unchecked(self.key.0..self.key.1) };
            compare_prefixed_slice(prefix, rest_key, needle, cmp)
        } else {
            // The no-prefix branch has no allocation to avoid — `compare()` on
            // a contiguous slice is already optimal for any comparator. Adding
            // an `is_lexicographic()` short-circuit here costs custom
            // comparators an extra `dyn` vtable call per linear-scan step
            // without any matching saving on the default path (where `<[u8]>::cmp`
            // and `DefaultUserComparator::compare` lower to the same memcmp).
            // The lex fast path is intentionally kept ONLY on the prefix branch
            // above (where `compare_prefixed_slice_lexicographic` avoids the
            // prefix+suffix concatenation allocation) and at the binary-search
            // predicate construction sites in `iter.rs` (where one
            // `is_lexicographic()` call is hoisted to amortise across all
            // O(log restarts) BS probes).
            let key = unsafe { bytes.get_unchecked(self.key.0..self.key.1) };
            cmp.compare(key, needle)
        }
    }

    fn seqno(&self) -> SeqNo {
        self.seqno
    }

    fn key_offset(&self) -> usize {
        self.key.0
    }

    fn key_end_offset(&self) -> usize {
        self.key.1
    }

    fn materialize(&self, bytes: &Slice) -> InternalValue {
        // NOTE: We consider the prefix and key slice indexes to be trustworthy
        #[expect(clippy::indexing_slicing)]
        let key = if let Some(prefix) = &self.prefix {
            let prefix_key = &bytes[prefix.0..prefix.1];
            let rest_key = &bytes[self.key.0..self.key.1];
            Slice::fused(prefix_key, rest_key)
        } else {
            bytes.slice(self.key.0..self.key.1)
        };
        self.with_key(key, bytes)
    }
}

/// An entry of a data block as [`DataBlock::try_for_each_shape`] hands it out:
/// what sizes a rewrite of it, its key built only on demand.
pub(crate) struct EntryShape<'a> {
    pub(crate) value_type: ValueType,
    pub(crate) seqno: SeqNo,
    pub(crate) key_len: usize,
    pub(crate) value: &'a [u8],
    item: &'a DataBlockParsedItem,
    bytes: &'a Slice,
}

impl EntryShape<'_> {
    /// The entry's user key, rebuilt from its prefix where it shares one.
    pub(crate) fn key(&self) -> Slice {
        // NOTE: We consider the prefix and key slice indexes to be trustworthy
        #[expect(clippy::indexing_slicing)]
        match &self.item.prefix {
            Some(prefix) => Slice::fused(
                &self.bytes[prefix.0..prefix.1],
                &self.bytes[self.item.key.0..self.item.key.1],
            ),
            None => self.bytes.slice(self.item.key.0..self.item.key.1),
        }
    }
}

impl DataBlockParsedItem {
    /// [`ParsedItem::materialize`] for a reader taking a whole block, row
    /// after row: a key rebuilt from its prefix lands in `keys` rather than in
    /// an allocation of its own.
    pub(crate) fn materialize_in(
        &self,
        bytes: &Slice,
        keys: &mut crate::slice::KeyChunks,
    ) -> InternalValue {
        // NOTE: We consider the prefix and key slice indexes to be trustworthy
        #[expect(clippy::indexing_slicing)]
        let key = if let Some(prefix) = &self.prefix {
            keys.fuse(&bytes[prefix.0..prefix.1], &bytes[self.key.0..self.key.1])
        } else {
            bytes.slice(self.key.0..self.key.1)
        };
        self.with_key(key, bytes)
    }

    fn with_key(&self, key: Slice, bytes: &Slice) -> InternalValue {
        let key = InternalKey::new(key, self.seqno, self.value_type);

        let value = self
            .value
            .as_ref()
            .map_or_else(Slice::empty, |v| bytes.slice(v.0..v.1));

        InternalValue { key, value }
    }
}

// TODO: allow disabling binary index (for meta block)
// -> saves space in metadata blocks
// -> point reads then need to use iter().find() to find stuff (which is fine)
// see https://github.com/fjall-rs/lsm-tree/issues/185

/// Block that contains key-value pairs (user data)
#[derive(Clone)]
#[repr(transparent)]
pub struct DataBlock {
    pub inner: Block,
}

/// Seqno-aware binary search positioning the decoder's forward cursor at the
/// last restart interval whose head key is below `needle` (or equal with a
/// seqno at least the snapshot boundary). Borrows the comparator: the lex fast
/// path is statically dispatched and inlinable, the custom-comparator branch
/// keeps the `dyn UserComparator::compare` call. Mirrors
/// [`Iter::seek_to_key_seqno`] but drives the decoder directly. A seek that
/// lands nowhere leaves the decoder exhausted, so the scan after it reads no
/// entry and finds nothing: the caller needs no outcome of its own.
fn seek_data_block(
    decoder: &mut Decoder<'_, InternalValue, DataBlockParsedItem>,
    needle: &[u8],
    seqno: SeqNo,
    comparator: &crate::comparator::SharedComparator,
) {
    let _landed = if comparator.is_lexicographic() {
        decoder.seek(
            |head_key, head_seqno| match head_key.cmp(needle) {
                core::cmp::Ordering::Less => true,
                core::cmp::Ordering::Equal => head_seqno >= seqno,
                core::cmp::Ordering::Greater => false,
            },
            false,
        )
    } else {
        decoder.seek(
            |head_key, head_seqno| match comparator.compare(head_key, needle) {
                core::cmp::Ordering::Less => true,
                core::cmp::Ordering::Equal => head_seqno >= seqno,
                core::cmp::Ordering::Greater => false,
            },
            false,
        )
    };
}

impl DataBlock {
    /// Interprets a block as a data block.
    ///
    /// The caller needs to make sure the block is actually a data block
    /// (e.g. by checking the block type, this is typically done in the `load_block` routine)
    #[must_use]
    pub fn new(inner: Block) -> Self {
        Self { inner }
    }

    /// Reads a block held elsewhere as a data block, without taking it: for
    /// a block held in place in the cache. As for [`Self::new`], the caller
    /// makes sure it is one, with no per-KV checksum footer to strip.
    #[must_use]
    pub(crate) const fn view(inner: &Block) -> &Self {
        // SAFETY: `DataBlock` is `repr(transparent)` over its one field, a
        // `Block`, so the two have the same layout and the reference keeps
        // the borrow's lifetime.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            &*core::ptr::from_ref(inner).cast::<Self>()
        }
    }

    /// Builds a `DataBlock` from a freshly loaded block, transparently
    /// stripping the per-KV checksum footer when the SST carries one.
    ///
    /// `has_kv_footer` comes from the per-SST descriptor
    /// (`ParsedMeta::kv_checksum_algo.is_some()`), NOT from a per-block header
    /// flag: data blocks omit the `block_flags` byte (it lives in the
    /// descriptor), so the caller supplies the table-wide footer state. When
    /// `false` this is identical to [`Self::new`]; when `true` it splits the
    /// footer off and stores only the inner standard data-block slice, so
    /// every downstream read path — `try_iter`, `point_read`, seek, trailer —
    /// operates unchanged. The per-KV digests are NOT verified here (that is
    /// the scrub / paranoid path, see [`Self::verify_kv_checked`]); the
    /// block-level checksum already validated the on-disk bytes at load time.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTrailer`] if a footer-bearing block's
    /// footer is structurally malformed.
    /// Reconstructs a columnar row group's row entries from its row pages, in
    /// block-index order, WITHOUT re-encoding them to a row-major block. The
    /// scan path iterates these directly (no serialize + re-parse round-trip);
    /// [`Self::from_column_batch`] re-encodes on top of this for the
    /// byte-based point-read path.
    ///
    /// Adds to `gathered` the values that had to be rebuilt from sub-columns,
    /// as each is rebuilt, so a group refused after one still counts it; zero
    /// when every value is a view into the column buffer. What decoding the
    /// pages copied is counted where they are decoded.
    #[cfg(feature = "columnar")]
    pub(crate) fn column_batch_entries(
        pages: impl IntoIterator<Item = crate::table::columnar::ColumnBatch>,
        gathered: &mut usize,
    ) -> crate::Result<Vec<InternalValue>> {
        let mut entries = Vec::new();
        for batch in pages {
            // Consuming, zero-copy untranspose: row keys / values are views
            // into the page's column buffers rather than per-row copies.
            let rows = crate::table::columnar::column_batch_into_entries(batch, gathered)?;
            // The writer never writes an empty row page, so a zero-row one is
            // corrupt; reject it before any consumer with a non-empty
            // precondition.
            if rows.is_empty() {
                return Err(crate::Error::InvalidHeader(
                    "columnar: empty reconstructed data block",
                ));
            }
            if entries.is_empty() {
                entries = rows;
            } else {
                entries.extend(rows);
            }
        }
        if entries.is_empty() {
            return Err(crate::Error::InvalidHeader(
                "columnar: empty reconstructed data block",
            ));
        }
        Ok(entries)
    }

    /// As [`Self::column_batch_entries`], but drops rows whose global position
    /// is marked deleted in `deletes`. `block_start_row` is the group's first
    /// row position (block-index order). Returns `Ok(None)` when every row is
    /// deleted (the caller skips the group). The rebuilt-byte count covers every
    /// row, masked ones included: they were rebuilt before the mask ran.
    #[cfg(feature = "columnar")]
    pub(crate) fn column_batch_entries_masked(
        pages: impl IntoIterator<Item = crate::table::columnar::ColumnBatch>,
        deletes: &crate::table::delete_bitmap::DeleteBitmap,
        block_start_row: u32,
        gathered: &mut usize,
    ) -> crate::Result<Option<Vec<InternalValue>>> {
        let entries = Self::column_batch_entries(pages, gathered)?;
        // Each row's position is `block_start_row + index`. The bitmap is
        // u32-positional and `build_position_bitmap` rejects segments past
        // u32::MAX rows at write time, but a corrupt zone-map `block_start_row`
        // could still push the sum over, so fail explicitly rather than wrapping
        // back to 0 (which would mask the wrong rows).
        let mut kept = Vec::with_capacity(entries.len());
        for (index, entry) in entries.into_iter().enumerate() {
            let offset = u32::try_from(index).map_err(|_| {
                crate::Error::InvalidHeader("columnar: block row index exceeds u32::MAX")
            })?;
            let Some(pos) = block_start_row.checked_add(offset) else {
                return Err(crate::Error::InvalidHeader(
                    "columnar: row position exceeds u32::MAX",
                ));
            };
            if !deletes.contains(pos) {
                kept.push(entry);
            }
        }
        if kept.is_empty() {
            return Ok(None);
        }
        Ok(Some(kept))
    }

    /// Reconstructs a row-major data block from a columnar row group: rebuild
    /// the entries and re-encode them row-major in memory, so every existing
    /// row read path is reused unchanged.
    ///
    /// Also adds to `gathered` the bytes of the values rebuilt from sub-columns
    /// on the way, as [`Self::column_batch_entries`] counts them: that rebuild
    /// is a gather of its own, separate from the encode that then copies the
    /// rebuilt values into the block.
    #[cfg(feature = "columnar")]
    pub(crate) fn from_column_batch(
        pages: impl IntoIterator<Item = crate::table::columnar::ColumnBatch>,
        restart_interval: u8,
        gathered: &mut usize,
    ) -> crate::Result<Self> {
        let entries = Self::column_batch_entries(pages, gathered)?;
        Self::encode_entries_to_block(&entries, restart_interval)
    }

    /// A row block holding the one entry a columnar point read found, for a
    /// caller that keeps the block its value lies in: the pinned read.
    #[cfg(feature = "columnar")]
    pub(crate) fn of_entry(entry: &InternalValue, restart_interval: u8) -> crate::Result<Self> {
        Self::encode_entries_to_block(core::slice::from_ref(entry), restart_interval)
    }

    /// As [`Self::from_column_batch`], but drops rows whose global position is
    /// marked deleted in `deletes`. `block_start_row` is the position of this
    /// group's first row within the segment (block-index order).
    ///
    /// Returns `Ok(None)` when every row in the group is deleted: the row
    /// encoder has a non-empty precondition, so a fully-deleted group is
    /// reported as "nothing to yield" and the caller skips it. Also adds the
    /// rebuilt-value bytes to `gathered`, as [`Self::from_column_batch`] does.
    #[cfg(feature = "columnar")]
    pub(crate) fn from_column_batch_masked(
        pages: impl IntoIterator<Item = crate::table::columnar::ColumnBatch>,
        restart_interval: u8,
        deletes: &crate::table::delete_bitmap::DeleteBitmap,
        block_start_row: u32,
        gathered: &mut usize,
    ) -> crate::Result<Option<Self>> {
        let kept = Self::column_batch_entries_masked(pages, deletes, block_start_row, gathered)?;
        kept.map(|kept| Self::encode_entries_to_block(&kept, restart_interval))
            .transpose()
    }

    /// Re-encodes reconstructed columnar `entries` into a row-major data block.
    /// In-memory, so a fixed restart interval yields a correct iterable block.
    #[cfg(feature = "columnar")]
    fn encode_entries_to_block(
        entries: &[InternalValue],
        restart_interval: u8,
    ) -> crate::Result<Self> {
        let mut buf = Vec::new();
        Self::encode_into(&mut buf, entries, restart_interval, 0.0)?;
        let len = u32::try_from(buf.len())
            .map_err(|_| crate::Error::InvalidHeader("columnar: re-encoded block exceeds u32"))?;
        let header = crate::table::block::Header {
            block_type: crate::table::block::BlockType::Data,
            block_flags: 0,
            // In memory only, never written, so bound to no place.
            stored_checksum: crate::checksum::Checksum::from_raw(crate::hash::hash128(&buf)),
            data_length: len,
            uncompressed_length: len,
        };
        // Columnar blocks carry no per-KV checksum footer.
        Self::from_loaded(
            crate::table::block::Block {
                header,
                data: crate::Slice::from(buf),
            },
            false,
        )
    }

    pub(crate) fn from_loaded(block: Block, has_kv_footer: bool) -> crate::Result<Self> {
        use crate::table::block::kv_checksum;

        if !has_kv_footer {
            return Ok(Self::new(block));
        }

        // Determine the inner-slice length by splitting the footer, then
        // keep a zero-copy sub-slice of the original block bytes.
        let array_start = kv_checksum::split_inner(&block.data)?.len();
        let mut header = block.header;
        // The footer was part of the (decompressed) payload, so shrink
        // `uncompressed_length` to the stripped inner length. Leaving it at
        // the footered length makes the in-memory block inconsistent and
        // makes cache weighing over-count footer bytes. `array_start` is a
        // prefix of the original payload, so it fits the same u32.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "array_start <= original uncompressed_length, which is u32"
        )]
        {
            header.uncompressed_length = array_start as u32;
        }
        // Clear the footer flag so the in-memory block doesn't advertise a
        // footer that has just been stripped. (SST data blocks already decode
        // with block_flags == 0 since they omit the byte, so this is a no-op
        // there; it keeps the stripped block honest if a flag was ever set —
        // matching the same clear in `verify_kv_checked`.)
        header.block_flags &= !crate::table::block::header::block_flags::KV_CHECKSUM_FOOTER;
        Ok(Self::new(Block {
            header,
            data: block.data.slice(..array_start),
        }))
    }

    /// Accesses the inner raw bytes
    #[must_use]
    pub fn as_slice(&self) -> &Slice {
        &self.inner.data
    }

    #[must_use]
    pub fn get_hash_index_reader(&self) -> Option<HashIndexReader<'_>> {
        use core::mem::size_of;

        let trailer = Trailer::new(&self.inner);

        // NOTE: Skip restart interval (u8), binary index step size (u8)
        // and binary stuff (2x u32)
        let offset = size_of::<u8>() + size_of::<u8>() + size_of::<u32>() + size_of::<u32>();

        let mut reader = unwrap!(trailer.as_slice().get(offset..));

        let hash_index_len = unwrap!(reader.read_u32::<LittleEndian>());
        let hash_index_offset = unwrap!(reader.read_u32::<LittleEndian>());

        if hash_index_len == 0 {
            debug_assert_eq!(
                0, hash_index_offset,
                "hash index offset should be 0 if its length is 0"
            );
            None
        } else {
            Some(HashIndexReader::new(
                &self.inner.data,
                hash_index_offset,
                hash_index_len,
            ))
        }
    }

    /// Test-only: the `(offset, len)` span of the embedded hash index within
    /// this block's (footer-stripped) `inner.data`, or `None` when the block
    /// carries no hash index. Used by the forgery helpers to corrupt the
    /// hash index in place.
    #[cfg(test)]
    pub(crate) fn hash_index_span(&self) -> Option<(usize, usize)> {
        use core::mem::size_of;

        let trailer = Trailer::new(&self.inner);
        let offset = size_of::<u8>() + size_of::<u8>() + size_of::<u32>() + size_of::<u32>();
        let mut reader = trailer.as_slice().get(offset..)?;
        let hash_index_len = reader.read_u32::<LittleEndian>().ok()?;
        let hash_index_offset = reader.read_u32::<LittleEndian>().ok()?;
        if hash_index_len == 0 {
            return None;
        }
        Some((hash_index_offset as usize, hash_index_len as usize))
    }

    /// Returns the number of hash buckets.
    #[must_use]
    pub fn hash_bucket_count(&self) -> Option<usize> {
        self.get_hash_index_reader()
            .map(|reader| reader.bucket_count())
    }

    /// Performs a point read for a single key/seqno pair.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTag`] if the wrapped block is not a data
    /// or meta block, or [`crate::Error::InvalidTrailer`] if the block trailer
    /// is malformed.
    ///
    /// # Breaking change
    ///
    /// Previously returned `Option<InternalValue>`; now returns
    /// `Result<Option<InternalValue>>` so trailer corruption is surfaced
    /// instead of silently skipped.
    pub fn point_read(
        &self,
        needle: &[u8],
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
    ) -> crate::Result<Option<InternalValue>> {
        self.point_read_hashed(needle, None, seqno, comparator)
    }

    /// [`Self::point_read`], given [`crate::hash::hash64`] of `needle` when
    /// the caller holds it, which a block's hash index then looks up instead
    /// of hashing the needle again.
    pub(crate) fn point_read_hashed(
        &self,
        needle: &[u8],
        key_hash: Option<u64>,
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
    ) -> crate::Result<Option<InternalValue>> {
        self.point_read_with(needle, key_hash, seqno, comparator, None, |item, bytes| {
            item.materialize(bytes)
        })
    }

    /// Like [`Self::point_read`], but positioned by a retrieval-ribbon locator
    /// `slot` instead of the in-block binary search.
    ///
    /// `slot` is the restart index (`is_entry == false`) or the exact entry
    /// index (`is_entry == true`, mapped to its restart via the block's
    /// `restart_interval`). The scan jumps straight to that restart head and
    /// proceeds forward, skipping the binary search. If the block has no binary
    /// index or the restart is out of range, it falls back to the seqno-aware
    /// seek, so a stale hint never returns a wrong answer.
    ///
    /// # Errors
    ///
    /// Propagates a trailer/decoder error (same conditions as
    /// [`Self::point_read`]).
    pub fn point_read_at_slot(
        &self,
        slot: u64,
        is_entry: bool,
        needle: &[u8],
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
    ) -> crate::Result<Option<InternalValue>> {
        self.point_read_with(
            needle,
            None,
            seqno,
            comparator,
            Some((slot, is_entry)),
            DataBlockParsedItem::materialize,
        )
    }

    /// Value-only point read: returns `(value_type, seqno, value)` without
    /// reconstructing the entry key.
    ///
    /// On the value-returning `get` path the caller has the needle and never
    /// reads the matched entry's key bytes, so fusing the delta-encoded key (an
    /// allocation + copy per hit) is pure waste. The value is a zero-copy
    /// sub-slice of the cached block, mirroring the `RocksDB` `PinnableSlice`.
    pub fn point_read_value(
        &self,
        needle: &[u8],
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
    ) -> crate::Result<Option<(ValueType, SeqNo, Slice)>> {
        self.point_read_with(needle, None, seqno, comparator, None, value_parts)
    }

    /// [`Self::point_read_found`] on a data block whose role was checked and
    /// whose trailer was parsed into `layout` before: the cached block's own
    /// (see [`crate::cache::HeldBlock::layout`]). Neither is done again here.
    #[expect(
        clippy::too_many_arguments,
        reason = "the point read's own arguments, plus the layout it searches with"
    )]
    pub(crate) fn point_read_in_layout<R>(
        &self,
        layout: DecoderMeta,
        needle: &[u8],
        key_hash: Option<u64>,
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
        slot_hint: Option<(u64, bool)>,
        extract: impl FnOnce(&DataBlockParsedItem, &Slice) -> R,
    ) -> Option<R> {
        self.search(
            Decoder::from_meta(&self.inner, layout),
            needle,
            key_hash,
            seqno,
            comparator,
            slot_hint,
            extract,
        )
    }

    /// The block's trailer, for reads of several keys in it to search with
    /// [`Self::point_read_in_layout`] without parsing it again per key.
    ///
    /// # Errors
    ///
    /// As [`Self::point_read`]: a block of another role, or a malformed
    /// trailer.
    pub(crate) fn layout(&self) -> crate::Result<DecoderMeta> {
        self.check_role()?;
        Ok(Decoder::<InternalValue, DataBlockParsedItem>::try_new(&self.inner)?.meta())
    }

    /// Refuses a block of a role other than the two that share the data
    /// block's encoding, Data and Meta.
    #[inline]
    fn check_role(&self) -> crate::Result<()> {
        use crate::table::block::BlockType;

        if matches!(
            self.inner.header.block_type,
            BlockType::Data | BlockType::Meta
        ) {
            return Ok(());
        }
        Err(crate::Error::InvalidTag((
            "BlockType",
            self.inner.header.block_type.into(),
        )))
    }

    /// The point read of `needle` at `seqno`, returning what `extract` takes
    /// of the version found ([`value_of`] or
    /// [`DataBlockParsedItem::materialize`]), from the restart head `slot_hint`
    /// names when given (see [`Self::point_read_at_slot`]).
    ///
    /// # Errors
    ///
    /// As [`Self::point_read`].
    pub(crate) fn point_read_found<R>(
        &self,
        needle: &[u8],
        key_hash: Option<u64>,
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
        slot_hint: Option<(u64, bool)>,
        extract: impl FnOnce(&DataBlockParsedItem, &Slice) -> R,
    ) -> crate::Result<Option<R>> {
        self.point_read_with(needle, key_hash, seqno, comparator, slot_hint, extract)
    }

    /// Value-only counterpart of [`Self::point_read_at_slot`]: positioned by a
    /// retrieval-ribbon locator `slot`, returns `(value_type, seqno, value)`.
    ///
    /// # Errors
    ///
    /// Propagates a trailer/decoder error (same conditions as
    /// [`Self::point_read_value`]).
    pub fn point_read_value_at_slot(
        &self,
        slot: u64,
        is_entry: bool,
        needle: &[u8],
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
    ) -> crate::Result<Option<(ValueType, SeqNo, Slice)>> {
        self.point_read_with(
            needle,
            None,
            seqno,
            comparator,
            Some((slot, is_entry)),
            value_parts,
        )
    }

    /// Shared point-read seek + scan, parameterized over how the matched entry
    /// is turned into a result. `point_read` materializes a full
    /// [`InternalValue`]; `point_read_value` extracts only the value.
    ///
    /// `slot_hint` (`Some((slot, is_entry))`) positions the scan directly at a
    /// retrieval-ribbon locator's restart head instead of binary-searching;
    /// `None` keeps the default hash-index / seqno-seek positioning.
    ///
    /// Drives the [`Decoder`] directly rather than through [`Iter`]: point reads
    /// are forward-only seek + scan, so the double-ended peeking wrapper is pure
    /// overhead here. The hash / binary index readers are built from the
    /// decoder's trailer metadata (parsed once in `try_new`), avoiding the
    /// per-lookup trailer re-parse a fresh reader off the block would incur.
    /// The seqno-aware seek closure borrows the comparator, so no `Arc`
    /// refcount bump happens per lookup.
    #[inline]
    fn point_read_with<R>(
        &self,
        needle: &[u8],
        key_hash: Option<u64>,
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
        slot_hint: Option<(u64, bool)>,
        extract: impl FnOnce(&DataBlockParsedItem, &Slice) -> R,
    ) -> crate::Result<Option<R>> {
        self.check_role()?;

        // try_new validates + caches all trailer fields once.
        let decoder = Decoder::<InternalValue, DataBlockParsedItem>::try_new(&self.inner)?;
        Ok(self.search(
            decoder, needle, key_hash, seqno, comparator, slot_hint, extract,
        ))
    }

    /// The seek and scan of [`Self::point_read_with`], from a decoder already
    /// built over this block.
    #[expect(
        clippy::too_many_arguments,
        reason = "the point read's own arguments, plus the decoder it searches with"
    )]
    #[inline]
    fn search<R>(
        &self,
        mut decoder: Decoder<'_, InternalValue, DataBlockParsedItem>,
        needle: &[u8],
        key_hash: Option<u64>,
        seqno: SeqNo,
        comparator: &crate::comparator::SharedComparator,
        slot_hint: Option<(u64, bool)>,
        extract: impl FnOnce(&DataBlockParsedItem, &Slice) -> R,
    ) -> Option<R> {
        if let Some((slot, is_entry)) = slot_hint {
            // Retrieval-ribbon positioning: jump straight to the restart head the
            // key's newest version lives in, skipping the binary search. For
            // Entry precision the slot is an exact entry index, mapped to its
            // restart via the block's restart_interval.
            let restart_idx = if is_entry {
                slot.checked_div(u64::from(decoder.restart_interval()))
                    .unwrap_or(slot)
            } else {
                slot
            };
            let restart_idx = usize::try_from(restart_idx).unwrap_or(usize::MAX);
            match decoder.cached_binary_index_reader() {
                Some(binary_index_reader) if restart_idx < binary_index_reader.len() => {
                    let offset: usize = binary_index_reader.get(restart_idx);
                    decoder.set_lo_offset(offset);
                }
                // No binary index, or a stale/out-of-range restart (corruption /
                // format drift): fall back to the seqno-aware seek so the hint
                // can never produce a wrong answer.
                _ => seek_data_block(&mut decoder, needle, seqno, comparator),
            }
        } else if let Some(hash_index_reader) = decoder.cached_hash_index_reader() {
            debug_assert!(
                key_hash.is_none_or(|hash| hash == crate::hash::hash64(needle)),
                "the hash of the needle"
            );
            match hash_index_reader.get(key_hash.unwrap_or_else(|| crate::hash::hash64(needle))) {
                MARKER_FREE => return None,
                // NOTE: Fallback to seqno-aware binary search on a hash conflict.
                MARKER_CONFLICT => seek_data_block(&mut decoder, needle, seqno, comparator),
                idx => match decoder.cached_binary_index_reader() {
                    Some(binary_index_reader) => {
                        let offset: usize = binary_index_reader.get(usize::from(idx));
                        decoder.set_lo_offset(offset);
                    }
                    None => seek_data_block(&mut decoder, needle, seqno, comparator),
                },
            }
        } else {
            // NOTE: Seqno-aware binary search reduces linear scanning by skipping most
            // restart intervals that contain only versions newer than the target seqno
            seek_data_block(&mut decoder, needle, seqno, comparator);
        }

        // Linear scan (forward-only; the decoder is its own Iterator). An entry
        // is looked at where it was parsed to: moved out, its fields just
        // stored one by one are loaded two at a time, and each of those loads
        // waits for the stores to reach the cache.
        while let Some(item) = &decoder.next() {
            match item.compare_key(needle, &self.inner.data, comparator.as_ref()) {
                core::cmp::Ordering::Greater => {
                    // We are past our searched key
                    return None;
                }
                core::cmp::Ordering::Equal => {
                    // If key is same as needle, check sequence number
                }
                core::cmp::Ordering::Less => {
                    // We are before our searched key
                    continue;
                }
            }

            if item.seqno >= seqno {
                continue;
            }

            return Some(extract(item, &self.inner.data));
        }

        None
    }

    /// Creates a fallible iterator over the data block.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTag`] if the block is not a data or meta
    /// block, or [`crate::Error::InvalidTrailer`] if the block trailer is
    /// malformed (e.g. `restart_interval == 0`).
    pub fn try_iter(
        &self,
        comparator: crate::comparator::SharedComparator,
    ) -> crate::Result<Iter<'_>> {
        Ok(Iter::new(&self.inner.data, self.try_decoder()?, comparator))
    }

    /// The decoder [`Self::try_iter`] walks, with its errors.
    fn try_decoder(&self) -> crate::Result<Decoder<'_, InternalValue, DataBlockParsedItem>> {
        use crate::table::block::BlockType;

        // DataBlock is used for both Data and Meta blocks (same encoding).
        if !matches!(
            self.inner.header.block_type,
            BlockType::Data | BlockType::Meta
        ) {
            return Err(crate::Error::InvalidTag((
                "BlockType",
                self.inner.header.block_type.into(),
            )));
        }
        Decoder::try_new(&self.inner)
    }

    /// Hands `visit` the entries whose key lies in `keys` and whose seqno lies
    /// in `seqnos` (inclusive), in block order, where they lie in the block,
    /// until it answers `true`; whether it did.
    ///
    /// Nothing is allocated per entry: a key stored without its shared prefix
    /// is put together in `key_buf`.
    ///
    /// # Errors
    ///
    /// As [`Self::try_iter`], an entry that does not decode, and the first
    /// error `visit` returns.
    pub(crate) fn visit_window(
        &self,
        keys: (Bound<&[u8]>, Bound<&[u8]>),
        seqnos: (SeqNo, SeqNo),
        comparator: &crate::comparator::SharedComparator,
        key_buf: &mut Vec<u8>,
        mut visit: impl FnMut(PointEntry<'_>) -> crate::Result<bool>,
    ) -> crate::Result<bool> {
        use core::cmp::Ordering;

        let bytes: &[u8] = &self.inner.data;
        let cmp = comparator.as_ref();
        let mut decoder = self.try_decoder()?;
        // The lower bound, until the walk is past it.
        let mut lower = match keys.0 {
            Bound::Included(lo) => Some((lo, Ordering::Less)),
            Bound::Excluded(lo) => Some((lo, Ordering::Equal)),
            Bound::Unbounded => None,
        };
        if let Some((lo, _)) = lower {
            seek_data_block(&mut decoder, lo, SeqNo::MAX, comparator);
        }

        for item in decoder.by_ref() {
            if let Some((lo, last_below)) = lower {
                if item.compare_key(lo, bytes, cmp) <= last_below {
                    continue;
                }
                lower = None;
            }
            let past_upper = match keys.1 {
                Bound::Included(hi) => item.compare_key(hi, bytes, cmp) == Ordering::Greater,
                Bound::Excluded(hi) => item.compare_key(hi, bytes, cmp) != Ordering::Less,
                Bound::Unbounded => false,
            };
            if past_upper {
                return Ok(false);
            }
            if item.seqno < seqnos.0 || item.seqno > seqnos.1 {
                continue;
            }

            // The parser checked the indexes against the block's bytes.
            #[expect(clippy::indexing_slicing, reason = "indexes the parser checked")]
            let (rest, value) = (
                &bytes[item.key.0..item.key.1],
                item.value.as_ref().map_or(&[][..], |v| &bytes[v.0..v.1]),
            );
            let key = if let Some(prefix) = &item.prefix {
                key_buf.clear();
                #[expect(clippy::indexing_slicing, reason = "indexes the parser checked")]
                key_buf.extend_from_slice(&bytes[prefix.0..prefix.1]);
                key_buf.extend_from_slice(rest);
                key_buf.as_slice()
            } else {
                rest
            };
            // No record has an empty key or one longer than a `u16` counts, yet
            // the parser takes both: it bounds a prefix and a rest, not their sum.
            if !(1..=usize::from(u16::MAX)).contains(&key.len()) {
                return Err(undecodable_entry());
            }
            if visit(PointEntry {
                key,
                kind: item.value_type,
                seqno: item.seqno,
                value: EntryValue::Stored(value),
            })? {
                return Ok(true);
            }
        }
        if decoder.front_damaged() {
            return Err(undecodable_entry());
        }
        Ok(false)
    }

    #[must_use]
    pub fn iter(&self, comparator: crate::comparator::SharedComparator) -> Iter<'_> {
        Iter::new(
            &self.inner.data,
            Decoder::<InternalValue, DataBlockParsedItem>::new(&self.inner),
            comparator,
        )
    }

    /// Hands every entry of the block to `f`, in block order, as what it is
    /// without building it: its value type, seqno, user key length and value
    /// bytes, its key built only when asked for (see [`EntryShape::key`]).
    ///
    /// # Errors
    ///
    /// Propagates a block-decode failure from [`try_iter`](Self::try_iter),
    /// an entry that does not decode, and the first error `f` returns.
    pub(crate) fn try_for_each_shape(
        &self,
        comparator: crate::comparator::SharedComparator,
        mut f: impl FnMut(EntryShape<'_>) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let bytes = &self.inner.data;
        let mut items = self.try_iter(comparator)?;
        for item in items.by_ref() {
            let prefix_len = item.prefix.as_ref().map_or(0, |p| p.1 - p.0);
            // The parser checked the indexes against the block's bytes.
            #[expect(clippy::indexing_slicing, reason = "indexes the parser checked")]
            let value = item.value.as_ref().map_or(&[][..], |v| &bytes[v.0..v.1]);
            f(EntryShape {
                value_type: item.value_type,
                seqno: item.seqno,
                key_len: prefix_len + (item.key.1 - item.key.0),
                value,
                item: &item,
                bytes,
            })?;
        }
        items.check_front_reached_end()
    }

    /// The user key of the block's FIRST (lowest) entry, or `None` when the block
    /// decodes to no entries. Repair uses it to derive a resurrection-mode
    /// restriction that keeps the whole first readable (straddling) block.
    ///
    /// # Errors
    ///
    /// Propagates a block-decode failure from [`try_iter`](Self::try_iter).
    #[cfg(feature = "std")]
    pub(crate) fn first_user_key(
        &self,
        comparator: crate::comparator::SharedComparator,
    ) -> crate::Result<Option<crate::UserKey>> {
        match self.try_iter(comparator)?.next() {
            Some(item) => Ok(Some(item.materialize(&self.inner.data).key.user_key)),
            None => Ok(None),
        }
    }

    /// Validates the binary index against the sequentially derived restart
    /// heads (see [`Decoder::verify_binary_index`]): the sequential decode
    /// never reads the pointers, so a forged pointer passes every
    /// entry-level cross-check while seeks trust it and can start at the
    /// wrong restart head.
    ///
    /// # Errors
    ///
    /// [`crate::Error::InvalidHeader`] when a pointer disagrees with its
    /// restart head; [`crate::Error::InvalidTrailer`] on a malformed trailer.
    #[cfg_attr(
        not(feature = "std"),
        allow(
            dead_code,
            reason = "reconcile-gate check; the verify/scrub consumers are std-gated"
        )
    )]
    pub(crate) fn verify_binary_index(&self) -> crate::Result<()> {
        Decoder::<InternalValue, DataBlockParsedItem>::verify_binary_index(&self.inner)
    }

    /// Returns the binary index length (number of pointers).
    ///
    /// The number of pointers is equal to the number of restart intervals.
    #[must_use]
    pub fn binary_index_len(&self) -> u32 {
        use core::mem::size_of;

        let trailer = Trailer::new(&self.inner);

        // NOTE: Skip restart interval (u8) and binary index step size (u8)
        let offset = 2 * size_of::<u8>();
        let mut reader = unwrap!(trailer.as_slice().get(offset..));

        unwrap!(reader.read_u32::<LittleEndian>())
    }

    /// Returns the number of items in the block.
    #[must_use]
    #[expect(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        Trailer::new(&self.inner).item_count()
    }

    pub fn encode_into_vec(
        items: &[InternalValue],
        restart_interval: u8,
        hash_index_ratio: f32,
    ) -> crate::Result<Vec<u8>> {
        let mut buf = vec![];

        Self::encode_into(&mut buf, items, restart_interval, hash_index_ratio)?;

        Ok(buf)
    }

    /// Builds an data block.
    ///
    /// # Panics
    ///
    /// Panics if the given item array if empty.
    pub fn encode_into(
        writer: &mut Vec<u8>,
        items: &[InternalValue],
        restart_interval: u8,
        hash_index_ratio: f32,
    ) -> crate::Result<()> {
        Self::encode_hashed_into(writer, items, None, restart_interval, hash_index_ratio)
    }

    /// [`Self::encode_into`], given [`crate::hash::hash64`] of each item's
    /// user key, `key_hashes[i]` for `items[i]`, when the caller holds them:
    /// the hash index buckets the items by them instead of hashing each key
    /// again.
    ///
    /// # Panics
    ///
    /// Panics if the given item array if empty.
    pub(crate) fn encode_hashed_into(
        writer: &mut Vec<u8>,
        items: &[InternalValue],
        key_hashes: Option<&[u64]>,
        restart_interval: u8,
        hash_index_ratio: f32,
    ) -> crate::Result<()> {
        debug_assert!(key_hashes.is_none_or(|hashes| hashes.len() == items.len()));
        #[expect(clippy::expect_used, reason = "the chunk should not be empty")]
        let first_key = &items
            .first()
            .expect("chunk should not be empty")
            .key
            .user_key;

        let mut serializer = Encoder::<'_, SeqnoCoding, InternalValue>::new(
            writer,
            items.len(),
            restart_interval,
            hash_index_ratio,
            first_key,
        );

        serializer.state = SeqnoCoding::new(block_uses_deltas(items, restart_interval));

        for (at, item) in items.iter().enumerate() {
            let key_hash = key_hashes.and_then(|hashes| hashes.get(at).copied());
            serializer.write_hashed(item, key_hash)?;
        }

        serializer.finish()
    }

    /// Builds a per-KV-checked data block: the standard data-block payload
    /// followed by a per-KV checksum footer. The block role stays `Data`.
    ///
    /// Footer presence is recorded out-of-band in the per-SST meta descriptor
    /// (`descriptor#kv_checksum`), NOT in a per-block header flag: SST data
    /// blocks omit the `block_flags` byte on disk, so `header.block_flags`
    /// decodes as `0` and the read path consults the descriptor (not the
    /// header) to decide whether to strip the footer.
    ///
    /// `digests` MUST be in the same order as `items` (digest `i` belongs to
    /// entry `i` in scan order) and computed via
    /// [`kv_checksum::kv_digest`](super::block::kv_checksum) over each entry's
    /// logical content. The writer computes the digests when it compiles the
    /// block; a `None` for an unavailable algorithm is the caller's
    /// responsibility to reject before reaching this point.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTrailer`] if `digests.len()` does not
    /// equal `items.len()`: the footer's `count` field would disagree with
    /// the stored digest array, so the write is rejected rather than
    /// producing structurally-corrupt on-disk data (validated at runtime,
    /// not only via a debug assertion that vanishes in release builds).
    ///
    /// # Panics
    ///
    /// Panics if `items` is empty (same contract as [`Self::encode_into`]).
    #[cfg(test)]
    pub(crate) fn encode_kv_checked_into(
        writer: &mut Vec<u8>,
        items: &[InternalValue],
        digests: &[u64],
        algo: crate::runtime_config::ChecksumAlgorithm,
        restart_interval: u8,
        hash_index_ratio: f32,
    ) -> crate::Result<()> {
        Self::encode_kv_checked_hashed_into(
            writer,
            items,
            None,
            digests,
            algo,
            restart_interval,
            hash_index_ratio,
        )
    }

    /// Builds a per-KV-checked data block as `encode_kv_checked_into` does,
    /// given each item's key hash as [`Self::encode_hashed_into`] takes them.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTrailer`] if `digests.len()` does not
    /// equal `items.len()`.
    ///
    /// # Panics
    ///
    /// Panics if `items` is empty (same contract as [`Self::encode_into`]).
    pub(crate) fn encode_kv_checked_hashed_into(
        writer: &mut Vec<u8>,
        items: &[InternalValue],
        key_hashes: Option<&[u64]>,
        digests: &[u64],
        algo: crate::runtime_config::ChecksumAlgorithm,
        restart_interval: u8,
        hash_index_ratio: f32,
    ) -> crate::Result<()> {
        if items.len() != digests.len() {
            return Err(crate::Error::InvalidTrailer);
        }
        Self::encode_hashed_into(
            writer,
            items,
            key_hashes,
            restart_interval,
            hash_index_ratio,
        )?;
        super::block::kv_checksum::append_footer(writer, digests, algo);
        Ok(())
    }

    /// Verifies every entry of a footer-bearing data block against its
    /// stored per-KV digest (the scrub / paranoid path).
    ///
    /// `footer_wrapped` is the full on-disk data-block payload INCLUDING the
    /// per-KV checksum footer (i.e. the bytes as loaded, before
    /// [`Self::from_loaded`] strips them). This splits the footer, decodes the
    /// inner standard data block, and for each entry in scan order recomputes
    /// the logical-content digest and compares it to the stored value.
    ///
    /// When `expected_algo` is `Some`, the footer's own algorithm tag must
    /// match it (the per-SST `descriptor#kv_checksum` algorithm): a divergence
    /// means a writer bug or corruption flipped the tag, which would otherwise
    /// let the scrub verify digests under the wrong algorithm and silently
    /// return `Ok`. `None` skips the cross-check (the footer's self-described
    /// algorithm is then authoritative).
    ///
    /// # Errors
    ///
    /// - [`crate::Error::InvalidTrailer`] if the footer is malformed, its
    ///   entry count disagrees with the decoded block, or its algorithm tag
    ///   diverges from `expected_algo`.
    /// - [`crate::Error::FeatureUnsupported`] if the footer's algorithm is not
    ///   compiled into this build.
    /// - [`crate::Error::ChecksumMismatch`] on the first entry whose recomputed
    ///   logical-content digest disagrees with the stored one (corruption of
    ///   the entry bytes or the stored digest).
    #[cfg_attr(
        not(feature = "std"),
        allow(
            dead_code,
            reason = "core+alloc per-KV scrub; the verify/scrub consumer is std-gated, so unused under no_std"
        )
    )]
    pub(crate) fn verify_kv_checked(
        footer_wrapped: &Slice,
        header: super::block::Header,
        comparator: crate::comparator::SharedComparator,
        expected_algo: Option<crate::runtime_config::ChecksumAlgorithm>,
    ) -> crate::Result<()> {
        use super::block::ParsedItem;

        let mut probe = KvDigestProbe::open(footer_wrapped, header, expected_algo)?;

        // Decode the inner slice through the standard data-block path. Reuse
        // the real header (Copy) but present the inner slice as a consistent
        // plain Data block: clear the per-KV footer flag and shrink
        // `uncompressed_length` to the stripped length so the in-memory block
        // matches its bytes (the type gate then passes and no field lies).
        let mut inner_header = header;
        inner_header.block_flags &= !super::block::header::block_flags::KV_CHECKSUM_FOOTER;
        let inner_len = probe.inner_len();
        #[expect(
            clippy::cast_possible_truncation,
            reason = "split.inner is a prefix of the footered payload, which fits u32"
        )]
        {
            inner_header.uncompressed_length = inner_len as u32;
        }
        // Zero-copy: the inner payload is a prefix of `footer_wrapped`, so take
        // a refcounted sub-slice of the caller's owning `Slice` rather than
        // `Slice::from(&[u8])` (which would copy ~block_size bytes per block on
        // the scrub path).
        let inner = Self::new(Block {
            header: inner_header,
            data: footer_wrapped.slice(..inner_len),
        });
        let inner_data = inner.inner.data.clone();

        for parsed in inner.try_iter(comparator)? {
            probe.observe(&parsed.materialize(&inner_data))?;
        }
        probe.finish()
    }
}

/// Verifies entries against a block's per-KV digest footer, one entry at a
/// time and in scan order.
///
/// Fed either by decoding the block ([`DataBlock::verify_kv_checked`]) or from
/// entries a caller has ALREADY decoded (the reconcile walk, which materializes
/// each block once for every gate). Both feed the same rule, so the gate does
/// not pay a second decode of a block the walk just decoded.
pub(crate) struct KvDigestProbe<'a> {
    /// The split footer: the digest array, borrowed rather than expanded.
    split: super::block::kv_checksum::SplitFull<'a>,
    /// How many entries have been observed, which is also the next digest's
    /// index in scan order.
    seen: usize,
}

#[cfg_attr(
    not(feature = "std"),
    expect(
        dead_code,
        reason = "core+alloc per-KV scrub; the verify/scrub consumers are std-gated"
    )
)]
impl<'a> KvDigestProbe<'a> {
    /// Splits `footer_wrapped`'s per-KV footer and runs the checks that judge
    /// the footer itself, before any entry is looked at.
    ///
    /// # Errors
    ///
    /// - [`crate::Error::InvalidTrailer`] when the footer is malformed, or its
    ///   self-described algorithm diverges from `expected_algo` (the per-SST
    ///   `descriptor#kv_checksum` algorithm). A flipped tag would otherwise let
    ///   the verification run under the wrong algorithm and silently pass.
    ///   `None` skips that cross-check, leaving the footer authoritative.
    /// - [`crate::Error::InvalidTag`] when the block is not a Data block. Only
    ///   Data blocks carry per-KV footers, so a non-Data header is corruption
    ///   or a caller bug: rejecting beats coercing the type, which would verify
    ///   a non-Data payload as if it were Data.
    pub(crate) fn open(
        footer_wrapped: &'a Slice,
        header: super::block::Header,
        expected_algo: Option<crate::runtime_config::ChecksumAlgorithm>,
    ) -> crate::Result<Self> {
        let split = super::block::kv_checksum::split_full(footer_wrapped)?;
        if let Some(expected) = expected_algo
            && split.algo != expected
        {
            return Err(crate::Error::InvalidTrailer);
        }
        if header.block_type != super::block::BlockType::Data {
            return Err(crate::Error::InvalidTag((
                "BlockType",
                header.block_type.into(),
            )));
        }
        Ok(Self { split, seen: 0 })
    }

    /// Length of the footer-stripped inner payload, for a caller that decodes
    /// the block itself.
    pub(crate) fn inner_len(&self) -> usize {
        self.split.inner.len()
    }

    /// Checks the next entry in scan order against its stored digest.
    ///
    /// # Errors
    ///
    /// - [`crate::Error::InvalidTrailer`] when the footer holds no digest for
    ///   this position (it claims fewer entries than the block decodes to).
    /// - [`crate::Error::FeatureUnsupported`] when the footer's algorithm is
    ///   not compiled into this build.
    /// - [`crate::Error::ChecksumMismatch`] when the recomputed
    ///   logical-content digest disagrees with the stored one.
    pub(crate) fn observe(&mut self, item: &crate::InternalValue) -> crate::Result<()> {
        // Read the stored digest on demand from the borrowed footer bytes
        // (no owned Vec<u64> materialization — see `SplitFull`).
        let Some(stored) = self.split.digest(self.seen) else {
            return Err(crate::Error::InvalidTrailer);
        };
        let Some(recomputed) = super::block::kv_checksum::kv_digest(item, self.split.algo) else {
            return Err(crate::Error::FeatureUnsupported("kv-checksum-algorithm"));
        };
        if recomputed != stored {
            return Err(crate::Error::ChecksumMismatch {
                got: crate::Checksum::from_raw(u128::from(recomputed)),
                expected: crate::Checksum::from_raw(u128::from(stored)),
            });
        }
        self.seen += 1;
        Ok(())
    }

    /// Judges the entry count once every entry has been observed.
    ///
    /// # Errors
    ///
    /// [`crate::Error::InvalidTrailer`] when the footer claims a different
    /// entry count than the block decoded to — structural inconsistency, not a
    /// content mismatch.
    pub(crate) fn finish(self) -> crate::Result<()> {
        if self.seen == self.split.count() {
            Ok(())
        } else {
            Err(crate::Error::InvalidTrailer)
        }
    }
}

#[cfg(test)]
#[expect(clippy::expect_used, clippy::indexing_slicing)]
mod tests;
