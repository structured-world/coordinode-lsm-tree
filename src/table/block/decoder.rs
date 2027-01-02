// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::{
    TRAILER_START_MARKER, binary_index::Reader as BinaryIndexReader,
    hash_index::Reader as HashIndexReader,
};
use crate::io::{LittleEndian, ReadBytesExt};
use crate::{
    SeqNo, Slice,
    table::{Block, block::Trailer},
};
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
use core::marker::PhantomData;

use crate::io::Cursor;

/// Decodes one LEB128 varint from `$buf` at byte offset `$pos`, evaluating to
/// `(u64, usize)`: the value and the position just past it.
///
/// A macro, not a function, so the whole decode (single-byte fast path **and**
/// the multi-byte continuation) expands inline at the call site. This is the
/// hottest cost on the point-read path's block-entry parse, where several
/// varints are decoded per entry; as a `#[inline]` function it still showed up
/// as a standalone hot symbol (LLVM declined to inline the body once the loop
/// made it large enough), so each varint paid a call. The macro removes that
/// call for every case and lets the decode fuse with the caller's bounds checks
/// and constants. Reads through a plain slice index (no `Cursor::read_u8`
/// `read_exact`-per-byte) and rejects an overlong (> 64-bit) encoding, matching
/// `VarintReader::read_u64_varint`.
///
/// On a truncated buffer (`?` on the bounds-checked load) or an overlong
/// encoding it returns `None` from the **enclosing** function, so every call
/// site must sit in a function returning `Option`.
macro_rules! read_leb128 {
    ($buf:expr, $pos:expr) => {{
        let buf: &[u8] = $buf;
        let start: usize = $pos;
        let first = *buf.get(start)?;
        if first < 0x80 {
            // Single-byte fast path (the common case: small keys, seqnos,
            // shared/rest lengths). One bounds-checked load, a compare, done.
            (u64::from(first), start + 1)
        } else {
            // Multi-byte continuation: fold in the low 7 bits already read,
            // then loop. Block offsets / sizes routinely land here, so this
            // path is inlined too rather than outlined.
            let mut result = u64::from(first & 0x7f);
            let mut shift = 7u32;
            let mut p = start + 1;
            loop {
                let byte = *buf.get(p)?;
                p += 1;
                // The 10th byte (shift == 63) can only carry bit 63; any higher
                // payload bit (mask 0x7e) would overflow u64. Reject before
                // folding it in so a corrupt overlong encoding fails the decode
                // instead of silently truncating to a wrapped value.
                if shift == 63 && (byte & 0x7e) != 0 {
                    return None;
                }
                result |= u64::from(byte & 0x7f) << shift;
                if byte & 0x80 == 0 {
                    break (result, p);
                }
                shift += 7;
                if shift >= 64 {
                    return None;
                }
            }
        }
    }};
}
pub(crate) use read_leb128;

/// Function form of [`read_leb128!`] for the unit tests, which assert on the
/// `Option` return directly. Returns the decoded `(value, position)` or `None`
/// on a truncated or overlong encoding. Production call sites use the macro so
/// the decode inlines; a non-test caller that prefers the function form can lift
/// this out of the `cfg(test)` gate.
#[cfg(test)]
fn read_leb128_fn(buf: &[u8], pos: usize) -> Option<(u64, usize)> {
    Some(read_leb128!(buf, pos))
}

/// Validates that `restart_interval` and `binary_index_step_size` read from a
/// block trailer are within their allowed ranges.
///
/// Returns `Err(crate::Error::InvalidTrailer)` on malformed values that would
/// otherwise trigger an assertion failure deeper in the decoder.
fn validate_trailer_fields(restart_interval: u8, binary_index_step_size: u8) -> crate::Result<()> {
    if restart_interval == 0 {
        return Err(crate::Error::InvalidTrailer);
    }
    if binary_index_step_size != 2 && binary_index_step_size != 4 {
        return Err(crate::Error::InvalidTrailer);
    }
    Ok(())
}

/// Represents an object that was parsed from a byte array
///
/// Parsed items only hold references to their keys and values, use `materialize` to create an owned value.
pub trait ParsedItem<M> {
    /// Compares this item's key with a needle using the given comparator.
    ///
    /// We can not access the key directly because it may be comprised of prefix + suffix.
    fn compare_key(
        &self,
        needle: &[u8],
        bytes: &[u8],
        cmp: &dyn crate::comparator::UserComparator,
    ) -> core::cmp::Ordering;

    /// Returns the item's seqno.
    fn seqno(&self) -> SeqNo;

    /// Returns the byte offset of the key's start position.
    fn key_offset(&self) -> usize;

    /// Returns one-past-the-end byte offset of the key.
    fn key_end_offset(&self) -> usize;

    /// Converts the parsed representation to an owned value.
    fn materialize(&self, bytes: &Slice) -> M;
}

/// Describes an object that can be parsed from a block, either a full item (restart head), or a truncated item
pub trait Decodable<ParsedItem> {
    /// Parses the key of the next restart head from a reader.
    ///
    /// This is the fast path for binary-search probes: it skips full-item
    /// decode and only extracts `(key, seqno)`. `entries_end` bounds the
    /// key span so malformed lengths cannot leak into trailer/index bytes.
    fn parse_restart_key<'a>(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        data: &'a [u8],
        entries_end: usize,
    ) -> Option<(&'a [u8], SeqNo)>;

    /// Parses a restart head from a reader.
    ///
    /// `offset` is the position of the item to read in the block's byte slice.
    fn parse_full(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        entries_end: usize,
    ) -> Option<ParsedItem>;

    /// Whether a block whose entry region starts with `entries` stores the
    /// seqnos of its non-head items relative to their restart head's.
    fn seqno_deltas(entries: &[u8]) -> bool {
        let _ = entries;
        false
    }

    /// Parses a (possibly) prefix truncated item from a reader. `base_seqno`
    /// is its restart head's seqno when the block stores seqno deltas
    /// (see [`Self::seqno_deltas`]), `None` when it stores them in full.
    fn parse_truncated(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        base_key_offset: usize,
        base_key_end: usize,
        base_seqno: Option<SeqNo>,
        entries_end: usize,
    ) -> Option<ParsedItem>;

    /// [`Self::parse_truncated`] for the forward walk, which runs it once per
    /// entry: an implementation may expand it in place there.
    #[inline]
    fn parse_truncated_in_walk(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        base_key_offset: usize,
        base_key_end: usize,
        base_seqno: Option<SeqNo>,
        entries_end: usize,
    ) -> Option<ParsedItem> {
        Self::parse_truncated(
            reader,
            offset,
            base_key_offset,
            base_key_end,
            base_seqno,
            entries_end,
        )
    }
}

#[derive(Debug)]
struct LoScanner {
    offset: usize,
    remaining_in_interval: usize,
    base_key_offset: Option<usize>,
    base_key_end: Option<usize>,
    /// The current restart head's seqno. Read only while `base_key_offset` is
    /// set.
    base_seqno: SeqNo,
}

#[derive(Clone, Debug)]
struct HiScanner {
    offset: usize,
    ptr_idx: usize,
    stack: Vec<usize>, // TODO: SmallVec?
    base_key_offset: Option<usize>,
    base_key_end: Option<usize>,
    /// See [`LoScanner::base_seqno`].
    base_seqno: SeqNo,
}

/// Generic block decoder for RocksDB-style blocks
///
/// Supports prefix truncation and binary search index (through restart intervals).
pub struct Decoder<'a, Item: Decodable<Parsed>, Parsed: ParsedItem<Item>> {
    block: &'a Block,
    phantom: PhantomData<(Item, Parsed)>,

    lo_scanner: LoScanner,
    hi_scanner: HiScanner,

    // Cached metadata
    restart_interval: u8,
    /// See [`Decodable::seqno_deltas`].
    seqno_deltas: bool,
    /// See [`Self::front_damaged`]. Kept here and not in the scanners, whose
    /// 8-byte fields would pad each flag to 8 bytes: beside the other
    /// single-byte fields it takes padding the decoder has anyway.
    front_damaged: bool,
    /// The same for the back end. See [`Self::damaged`].
    back_damaged: bool,
    binary_index_step_size: u8,
    binary_index_offset: u32,
    binary_index_len: u32,
    hash_index_len: u32,
    hash_index_offset: u32,
    cached_entries_end: Option<usize>,
}

// A seek builds a decoder for every block it opens. A flag put into one of the
// scanners costs 8 bytes, where the decoder's own single-byte fields have room
// for it: the block, the two scanners, 24 bytes of small fields and the end of
// the entries. Checked in test builds alone: the layout is the compiler's, and
// another one must not fail the build of a crate that depends on this one.
#[cfg(all(test, target_pointer_width = "64"))]
const _: () = {
    use crate::{InternalValue, table::data_block::DataBlockParsedItem};
    assert!(size_of::<LoScanner>() == 56);
    assert!(size_of::<HiScanner>() == 80);
    assert!(
        size_of::<Decoder<'_, InternalValue, DataBlockParsedItem>>()
            == 8 + size_of::<LoScanner>() + size_of::<HiScanner>() + 24 + 16
    );
};

/// Pre-parsed block-trailer metadata, extracted once and reused across
/// many [`Decoder`] constructions over the same block.
///
/// All fields are small `Copy` integers read from the fixed trailer plus
/// the derived `cached_entries_end`. Parsing the trailer (six reads +
/// validation + `compute_entries_end`) is identical on every call, so a
/// long-lived index that decodes the same block on every point read
/// (e.g. [`crate::table::block_index::FullBlockIndex`]) can parse once at
/// construction and hand this struct to [`Decoder::from_meta`] thereafter,
/// turning per-lookup trailer parsing into a few field copies.
#[derive(Clone, Copy, Debug)]
pub struct DecoderMeta {
    restart_interval: u8,
    binary_index_step_size: u8,
    binary_index_offset: u32,
    binary_index_len: u32,
    hash_index_len: u32,
    hash_index_offset: u32,
    cached_entries_end: usize,
}

impl DecoderMeta {
    /// Where in the block payload a search for a key starts: the middle of the
    /// binary index.
    #[inline]
    pub(crate) const fn search_start(&self) -> usize {
        self.binary_index_offset as usize
            + self.binary_index_len as usize / 2 * self.binary_index_step_size as usize
    }
}

/// A block's trailer as [`DecoderMeta`], parsed by the first read that asks
/// for it and kept for the reads after it, which then build their decoder
/// with [`Decoder::from_meta`]. A trailer that does not parse keeps nothing:
/// every read that asks gets the error [`Decoder::try_new`] gives.
pub(crate) struct TrailerLayout(spin::Once<DecoderMeta>);

impl TrailerLayout {
    pub(crate) const fn unparsed() -> Self {
        Self(spin::Once::new())
    }

    /// The trailer of `block`, which this layout is kept for.
    ///
    /// # Errors
    ///
    /// As [`Decoder::try_new`] on a malformed trailer.
    #[inline]
    pub(crate) fn of<Item: Decodable<Parsed>, Parsed: ParsedItem<Item>>(
        &self,
        block: &Block,
    ) -> crate::Result<DecoderMeta> {
        self.0
            .try_call_once(|| Ok(Decoder::<Item, Parsed>::try_new(block)?.meta()))
            .copied()
    }
}

impl Clone for TrailerLayout {
    fn clone(&self) -> Self {
        self.0
            .get()
            .map_or_else(Self::unparsed, |meta| Self(spin::Once::initialized(*meta)))
    }
}

// Test-only: the binary-index forge patches pointer bytes in place and needs
// the trailer-derived layout; production readers go through the decoder.
/// Read-only views used by the on-disk forgery helpers, which need a block's
/// real binary-index geometry to aim a forged pointer at it. Compiled in
/// every feature subset alongside those helpers, whose own consumers are
/// feature-gated.
#[cfg(test)]
#[allow(
    dead_code,
    reason = "consumed by a forge helper whose tests are feature-gated"
)]
impl DecoderMeta {
    /// Byte offset of the binary index within the block payload.
    #[must_use]
    pub(crate) fn binary_index_offset(&self) -> u32 {
        self.binary_index_offset
    }

    /// Number of binary-index pointers (one per restart head).
    #[must_use]
    pub(crate) fn binary_index_len(&self) -> u32 {
        self.binary_index_len
    }

    /// Width of one binary-index pointer in bytes (2 or 4).
    #[must_use]
    pub(crate) fn binary_index_step_size(&self) -> u8 {
        self.binary_index_step_size
    }
}

impl<'a, Item: Decodable<Parsed>, Parsed: ParsedItem<Item>> Decoder<'a, Item, Parsed> {
    #[must_use]
    pub fn restart_interval(&self) -> u8 {
        self.restart_interval
    }

    /// Byte length of the entry region (offset where the trailer begins).
    /// Test-only: lets headerless-decode tests slice the exact entry region.
    /// Only the zstd partial-decode / lazy-block tests use it, so it is gated
    /// to that feature to stay dead-code-clean in the default test build.
    #[cfg(all(test, feature = "zstd"))]
    #[must_use]
    pub(crate) fn entries_end_for_test(&self) -> Option<usize> {
        self.cached_entries_end
    }

    /// Entry-region bytes the decoder parses. Single seam for byte access so a
    /// lazily-decoded backing (decode only the inner blocks a read covers) can
    /// later replace the resident slice without touching every read site.
    /// Returns `'a`-lifetime bytes (tied to the block, not `&self`), preserving
    /// the disjoint borrow that lets reads coexist with scanner-state mutation.
    #[inline]
    fn entries(&self) -> &'a [u8] {
        &self.block.data
    }

    /// Extracts the reusable trailer metadata from a fully-constructed
    /// decoder so future decodes of the same block can skip the trailer
    /// parse via [`Self::from_meta`].
    ///
    /// # Panics
    ///
    /// Panics if `cached_entries_end` was never computed, which cannot
    /// happen for a decoder built by [`Self::try_new`] / [`Self::new`]
    /// (both populate it before returning).
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "try_new/new always populate cached_entries_end before returning"
    )]
    pub fn meta(&self) -> DecoderMeta {
        DecoderMeta {
            restart_interval: self.restart_interval,
            binary_index_step_size: self.binary_index_step_size,
            binary_index_offset: self.binary_index_offset,
            binary_index_len: self.binary_index_len,
            hash_index_len: self.hash_index_len,
            hash_index_offset: self.hash_index_offset,
            cached_entries_end: self
                .cached_entries_end
                .expect("cached_entries_end populated by constructor"),
        }
    }

    /// Builds a decoder from a block plus already-parsed [`DecoderMeta`],
    /// skipping the trailer read + validation + `compute_entries_end` that
    /// [`Self::try_new`] performs. The caller guarantees `meta` was
    /// produced by [`Self::meta`] on a decoder of the SAME block layout
    /// (same trailer), so no validation is repeated.
    ///
    /// This is the parse-once fast path for hot read loops: the owning
    /// index parses the trailer once and reuses `meta` on every lookup.
    #[must_use]
    pub fn from_meta(block: &'a Block, meta: DecoderMeta) -> Self {
        Self {
            block,
            phantom: PhantomData,

            lo_scanner: LoScanner {
                offset: 0,
                remaining_in_interval: 0,
                base_key_offset: None,
                base_key_end: None,
                base_seqno: 0,
            },

            hi_scanner: HiScanner {
                offset: 0,
                ptr_idx: usize::try_from(meta.binary_index_len).unwrap_or(usize::MAX),
                stack: Vec::new(),
                base_key_offset: None,
                base_key_end: None,
                base_seqno: 0,
            },

            restart_interval: meta.restart_interval,
            seqno_deltas: Item::seqno_deltas(&block.data),
            front_damaged: false,
            back_damaged: false,
            binary_index_step_size: meta.binary_index_step_size,
            binary_index_offset: meta.binary_index_offset,
            binary_index_len: meta.binary_index_len,
            hash_index_len: meta.hash_index_len,
            hash_index_offset: meta.hash_index_offset,
            cached_entries_end: Some(meta.cached_entries_end),
        }
    }

    /// Creates a new block decoder, returning an error on malformed trailer
    /// fields instead of panicking.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTrailer`] when:
    /// - the block is too small to contain a trailer,
    /// - `restart_interval` is zero,
    /// - `binary_index_step_size` is not 2 or 4, or
    /// - binary/hash-index layout metadata is inconsistent.
    pub fn try_new(block: &'a Block) -> crate::Result<Self> {
        let trailer = Trailer::try_new(block)?;
        let mut reader = trailer.as_slice();

        let restart_interval = reader.read_u8().map_err(|_| crate::Error::InvalidTrailer)?;
        let binary_index_step_size = reader.read_u8().map_err(|_| crate::Error::InvalidTrailer)?;

        validate_trailer_fields(restart_interval, binary_index_step_size)?;

        let binary_index_len = reader
            .read_u32::<LittleEndian>()
            .map_err(|_| crate::Error::InvalidTrailer)?;
        let binary_index_offset = reader
            .read_u32::<LittleEndian>()
            .map_err(|_| crate::Error::InvalidTrailer)?;
        let hash_index_len = reader
            .read_u32::<LittleEndian>()
            .map_err(|_| crate::Error::InvalidTrailer)?;
        let hash_index_offset = reader
            .read_u32::<LittleEndian>()
            .map_err(|_| crate::Error::InvalidTrailer)?;

        let mut decoder = Self {
            block,
            phantom: PhantomData,

            lo_scanner: LoScanner {
                offset: 0,
                remaining_in_interval: 0,
                base_key_offset: None,
                base_key_end: None,
                base_seqno: 0,
            },

            hi_scanner: HiScanner {
                offset: 0,
                ptr_idx: usize::try_from(binary_index_len).unwrap_or(usize::MAX),
                stack: Vec::new(),
                base_key_offset: None,
                base_key_end: None,
                base_seqno: 0,
            },

            restart_interval,
            seqno_deltas: Item::seqno_deltas(&block.data),
            front_damaged: false,
            back_damaged: false,

            binary_index_step_size,
            binary_index_offset,
            binary_index_len,
            hash_index_len,
            hash_index_offset,
            cached_entries_end: None,
        };
        decoder.cached_entries_end = Some(
            decoder
                .compute_entries_end()
                .ok_or_else(|| crate::Error::InvalidTrailer)?,
        );
        Ok(decoder)
    }

    /// Creates a new block decoder.
    ///
    /// # Panics
    ///
    /// Panics on any block corruption detected by [`Self::try_new`]:
    /// undersized blocks, invalid trailer fields, or inconsistent
    /// binary/hash-index layout metadata. Prefer `try_new` in I/O paths
    /// where corrupt blocks should produce a structured error.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "infallible wrapper for test/non-I/O paths"
    )]
    pub fn new(block: &'a Block) -> Self {
        Self::try_new(block).expect("valid block trailer")
    }

    /// Builds a forward-only decoder over a block whose bytes are JUST the
    /// entry region, with NO trailer (restart array / binary index / hash
    /// index). Used for partial-decode reads, where `block.data` is the
    /// contiguous decompressed prefix of a subset of inner zstd blocks (the
    /// trailer lives in a later inner block that was skipped).
    ///
    /// Only forward iteration ([`Iterator::next`]) is valid: there is no
    /// index, so seeking / binary search / backward iteration are unsupported.
    /// `restart_interval` must match the value the block was encoded with
    /// (per-SST constant from `TableMeta`); restart heads are positional, so
    /// the forward scan reconstructs every key from byte 0 without the trailer.
    /// `entries_end` is the length of the entry region (== `block.data.len()`
    /// for a clean prefix); a partial prefix may end mid-entry, in which case
    /// the final truncated entry parses to `None` and iteration stops cleanly
    /// before it.
    ///
    /// # Panics
    ///
    /// Panics if `restart_interval == 0` (a zero interval has no restart heads,
    /// so positional restart tracking is undefined).
    #[cfg(feature = "zstd")]
    #[must_use]
    pub(crate) fn new_forward_headerless(
        block: &'a Block,
        restart_interval: u8,
        entries_end: usize,
    ) -> Self {
        assert!(
            restart_interval > 0,
            "restart_interval must be non-zero for headerless forward decode",
        );
        Self {
            block,
            phantom: PhantomData,
            lo_scanner: LoScanner {
                offset: 0,
                remaining_in_interval: 0,
                base_key_offset: None,
                base_key_end: None,
                base_seqno: 0,
            },
            // No backward cursor: base_key_offset stays None so `next` never
            // treats the (zeroed) hi_scanner.offset as an upper bound.
            hi_scanner: HiScanner {
                offset: 0,
                ptr_idx: 0,
                stack: Vec::new(),
                base_key_offset: None,
                base_key_end: None,
                base_seqno: 0,
            },
            restart_interval,
            // The coding flag sits in the first entry, which a prefix holds.
            seqno_deltas: Item::seqno_deltas(&block.data),
            front_damaged: false,
            back_damaged: false,
            // No trailer/index: keep these zeroed. Forward `next` reads neither.
            binary_index_step_size: 2,
            binary_index_offset: 0,
            binary_index_len: 0,
            hash_index_len: 0,
            hash_index_offset: 0,
            cached_entries_end: Some(entries_end),
        }
    }

    /// Forward-scan a headerless block, returning the byte offset of every
    /// restart head, the count of complete entries, and the byte offset just
    /// past the last complete entry. Used to synthesize a binary-index trailer
    /// over a decoded prefix (whose tail may be a truncated entry, which this
    /// scan stops cleanly before — see [`Self::new_forward_headerless`]).
    #[cfg(feature = "zstd")]
    pub(crate) fn scan_restart_offsets(mut self) -> (Vec<u32>, usize, usize) {
        let mut restart_offsets = Vec::new();
        let mut item_count = 0usize;
        // `next()` clobbers `lo_scanner.offset` to `data.len()` when it stops on
        // a truncated tail entry, so track the end of the last COMPLETE entry
        // ourselves rather than reading the post-loop scanner offset.
        let mut last_complete_end = 0usize;
        loop {
            let is_restart = self.lo_scanner.remaining_in_interval == 0;
            let head = self.lo_scanner.offset;
            if self.next().is_none() {
                break;
            }
            if is_restart {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "block offsets are far below u32::MAX"
                )]
                restart_offsets.push(head as u32);
            }
            item_count += 1;
            last_complete_end = self.lo_scanner.offset;
        }
        (restart_offsets, item_count, last_complete_end)
    }

    // Inlined into each seek: out of line, the decoder's fields are reloaded
    // through its pointer at every probe of the block search.
    #[inline]
    fn binary_index_bounds(&self) -> Option<(usize, usize)> {
        let step_size = match self.binary_index_step_size {
            2 | 4 => usize::from(self.binary_index_step_size),
            _ => return None,
        };
        let binary_index_len = usize::try_from(self.binary_index_len).ok()?;
        if binary_index_len == 0 {
            return None;
        }
        let binary_index_bytes = binary_index_len.checked_mul(step_size)?;
        let binary_index_offset = usize::try_from(self.binary_index_offset).ok()?;
        let binary_index_end = binary_index_offset.checked_add(binary_index_bytes)?;
        let trailer_offset = Trailer::new(self.block).trailer_offset();
        let hash_index_len = usize::try_from(self.hash_index_len).ok()?;
        let hash_index_offset = usize::try_from(self.hash_index_offset).ok()?;

        if (hash_index_len == 0) != (hash_index_offset == 0) {
            return None;
        }

        if hash_index_offset > trailer_offset {
            return None;
        }

        if hash_index_offset > 0 {
            let hash_index_end = hash_index_offset.checked_add(hash_index_len)?;
            if hash_index_end != trailer_offset {
                return None;
            }
        }

        let binary_index_limit = if hash_index_offset > 0 {
            hash_index_offset
        } else {
            trailer_offset
        };
        if binary_index_offset == 0 || binary_index_end != binary_index_limit {
            return None;
        }

        Some((binary_index_offset, binary_index_end))
    }

    // The layout is checked once, where the decoder is built: `try_new` fails
    // on a block without a valid binary index, `from_meta` takes the fields of
    // a decoder `try_new` built, and the headerless decoder has none (length
    // 0). Checking it again here repeated that work at every seek.
    #[inline]
    fn get_binary_index_reader(&self) -> Option<BinaryIndexReader<'_>> {
        if self.binary_index_len == 0 {
            return None;
        }

        Some(BinaryIndexReader::new(
            &self.block.data,
            self.binary_index_offset,
            self.binary_index_len,
            self.binary_index_step_size,
        ))
    }

    /// Binary index reader built from the trailer metadata cached at
    /// construction, with no re-parse of the block trailer. Returns `None`
    /// if the cached layout is inconsistent (mirrors the validation in
    /// [`Self::get_binary_index_reader`]).
    pub(crate) fn cached_binary_index_reader(&self) -> Option<BinaryIndexReader<'_>> {
        self.get_binary_index_reader()
    }

    /// Validates the block's BINARY INDEX against the sequentially derived
    /// restart heads: pointer `i` must hold the byte offset of restart head
    /// `i`, and the pointer count must match the head count. The sequential
    /// decode never reads the pointers, so a forged pointer is invisible to
    /// every entry-level cross-check while the seek path trusts it and can
    /// start at the wrong restart head, silently missing keys. A block
    /// without a binary index has nothing to authenticate (seeks fall back
    /// to sequential scanning).
    ///
    /// # Errors
    ///
    /// [`crate::Error::InvalidHeader`] when the pointer list disagrees with
    /// the restart heads; [`crate::Error::InvalidTrailer`] when the trailer
    /// is malformed.
    #[cfg_attr(
        not(feature = "std"),
        allow(
            // Deliberately `allow`, not `expect`: the delegating data/index-block
            // callers keep this live under some alloc-only feature combinations,
            // so an `expect(dead_code)` would be an unfulfilled-expectation
            // warning there. `allow` is the config-agnostic suppression.
            dead_code,
            reason = "reconcile-gate check; the verify/scrub consumers are std-gated"
        )
    )]
    pub(crate) fn verify_binary_index(block: &'a Block) -> crate::Result<()> {
        let probe = Self::try_new(block)?;
        let Some(reader) = probe.get_binary_index_reader() else {
            return Ok(());
        };
        let mut scan = Self::try_new(block)?;
        let mut heads: Vec<usize> = Vec::new();
        loop {
            let is_restart = scan.lo_scanner.remaining_in_interval == 0;
            let head = scan.lo_scanner.offset;
            if scan.next().is_none() {
                break;
            }
            if is_restart {
                heads.push(head);
            }
        }
        if reader.len() != heads.len() {
            return Err(crate::Error::InvalidHeader(
                "binary index pointer count disagrees with the block's restart heads",
            ));
        }
        for (idx, head) in heads.iter().enumerate() {
            if reader.get(idx) != *head {
                return Err(crate::Error::InvalidHeader(
                    "a binary index pointer disagrees with its restart head",
                ));
            }
        }
        Ok(())
    }

    /// Hash index reader built from the trailer metadata cached at
    /// construction, with no re-parse of the block trailer. Returns `None`
    /// when the block carries no hash index (`hash_index_len == 0`).
    pub(crate) fn cached_hash_index_reader(&self) -> Option<HashIndexReader<'_>> {
        if self.hash_index_len == 0 {
            return None;
        }
        Some(HashIndexReader::new(
            &self.block.data,
            self.hash_index_offset,
            self.hash_index_len,
        ))
    }

    fn reader_at(data: &[u8], offset: usize) -> Option<Cursor<&[u8]>> {
        if offset >= data.len() {
            return None;
        }
        Some(Cursor::new(data.get(offset..)?))
    }

    #[inline]
    fn get_key_at(&self, pos: usize, entries_end: usize) -> Option<(&[u8], SeqNo)> {
        if pos >= entries_end {
            return None;
        }
        let bytes = self.entries();
        let mut cursor = Self::reader_at(bytes, pos)?;
        Item::parse_restart_key(&mut cursor, pos, bytes, entries_end)
    }

    fn partition_point<F>(&self, pred: F) -> Option<(/* offset */ usize, /* idx */ usize)>
    where
        F: Fn(&[u8], SeqNo) -> bool,
    {
        // The first pass over the binary index emulates `Iterator::partition_point` over the
        // restart heads that are in natural key order.  We keep track of both the byte offset and
        // the restart index because callers need the offset to seed the linear scanner, while the
        // index is sometimes reused (for example by `seek_upper`).
        //
        // In contrast to the usual `partition_point`, we intentionally return the *last* restart
        // entry when the predicate continues to hold for every head key.  Forward scans rely on
        // this behaviour to land on the final restart interval and resume the linear scan there
        // instead of erroneously reporting "not found".
        let binary_index = self.get_binary_index_reader()?;
        let entries_end = self.entries_end()?;

        debug_assert!(
            binary_index.len() >= 1,
            "binary index should never be empty",
        );

        let mut left: usize = 0;
        let mut right = binary_index.len();

        if right == 0 {
            return None;
        }

        while left < right {
            let mid = usize::midpoint(left, right);

            let offset = binary_index.get(mid);

            let (head_key, head_seqno) = self.get_key_at(offset, entries_end)?;

            if pred(head_key, head_seqno) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }

        if left == 0 {
            return Some((0, 0));
        }

        if left == binary_index.len() {
            let idx = binary_index.len() - 1;
            let offset = binary_index.get(idx);
            return Some((offset, idx));
        }

        let offset = binary_index.get(left - 1);

        Some((offset, left - 1))
    }

    // TODO:
    fn partition_point_2<F>(&self, pred: F) -> Option<(/* offset */ usize, /* idx */ usize)>
    where
        F: Fn(&[u8], SeqNo) -> bool,
    {
        // `partition_point_2` mirrors `partition_point` but keeps the *next* restart entry instead
        // of the previous one. This variant is used exclusively by reverse scans (`seek_upper`)
        // that want the first restart whose head key exceeds the predicate. Returning the raw
        // offset preserves the ability to reuse linear scanning infrastructure without duplicating
        // decoder logic.
        let binary_index = self.get_binary_index_reader()?;
        let entries_end = self.entries_end()?;

        debug_assert!(
            binary_index.len() >= 1,
            "binary index should never be empty",
        );

        let mut left: usize = 0;
        let mut right = binary_index.len();

        if right == 0 {
            return None;
        }

        while left < right {
            let mid = usize::midpoint(left, right);

            let offset = binary_index.get(mid);

            let (head_key, head_seqno) = self.get_key_at(offset, entries_end)?;

            if pred(head_key, head_seqno) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }

        if left == binary_index.len() {
            let idx = binary_index.len() - 1;
            let offset = binary_index.get(idx);
            return Some((offset, idx));
        }

        let offset = binary_index.get(left);

        Some((offset, left))
    }

    pub fn set_lo_offset(&mut self, offset: usize) {
        self.lo_scanner.offset = offset;
    }

    /// Resets reverse-scan state so the next `next_back()` starts from the
    /// right edge of the block rather than any previously seeded upper bound.
    pub fn reset_back_cursor(&mut self) {
        self.hi_scanner.ptr_idx = usize::try_from(self.binary_index_len).unwrap_or(usize::MAX);
        self.hi_scanner.stack.clear();
        self.hi_scanner.base_key_offset = None;
        self.hi_scanner.base_key_end = None;
        self.back_damaged = false;
    }

    fn poison_back_cursor(&mut self) {
        self.back_damaged = true;
        // Clamp rather than clear: setting base_key_offset = Some(0) keeps
        // the upper bound visible to next(), so forward iteration also stops.
        // Clearing to None would let next() continue past the corrupted
        // interval because it only enforces the ceiling when base_key_offset
        // is Some.
        self.clamp_upper_to_lo();
    }

    fn clamp_upper_to_lo(&mut self) {
        self.hi_scanner.offset = self.lo_scanner.offset;
        self.hi_scanner.ptr_idx = usize::MAX;
        self.hi_scanner.stack.clear();
        self.hi_scanner.base_key_offset = Some(0);
        self.hi_scanner.base_key_end = Some(0);
    }

    /// Ends both ends: neither yields another entry until a seek.
    pub(crate) fn exhaust(&mut self) {
        let end = self.entries().len();

        self.lo_scanner.offset = end;
        self.lo_scanner.remaining_in_interval = 0;
        self.lo_scanner.base_key_offset = None;
        self.lo_scanner.base_key_end = None;

        self.hi_scanner.offset = end;
        self.hi_scanner.ptr_idx = usize::MAX;
        self.hi_scanner.stack.clear();
        self.hi_scanner.base_key_offset = Some(0);
        self.hi_scanner.base_key_end = Some(0);
    }

    /// Parses the truncated entry at the front, which `reader` stands at, and
    /// moves the front past it.
    #[inline]
    fn parse_front_truncated(
        &mut self,
        mut reader: Cursor<&[u8]>,
        entries_end: usize,
    ) -> Option<Parsed> {
        let (base_key_offset, base_key_end, base_seqno) = self.lo_base();
        #[expect(clippy::expect_used, reason = "a head was parsed before this entry")]
        let parsed = Item::parse_truncated_in_walk(
            &mut reader,
            self.lo_scanner.offset,
            base_key_offset.expect("should parse truncated item"),
            base_key_end.expect("should parse truncated item"),
            base_seqno,
            entries_end,
        );
        if parsed.is_some() {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "blocks do not even come close to 4 GiB in size"
            )]
            {
                self.lo_scanner.offset += reader.position() as usize;
            }
            self.lo_scanner.remaining_in_interval -= 1;
        } else {
            self.end_front();
        }
        parsed
    }

    /// Parses the restart head at the front, which `reader` stands at, and moves
    /// the front past it. The entries after it are truncated against its key.
    #[inline]
    fn parse_front_head(
        &mut self,
        mut reader: Cursor<&[u8]>,
        entries_end: usize,
    ) -> Option<Parsed> {
        let parsed = Item::parse_full(&mut reader, self.lo_scanner.offset, entries_end);
        if let Some(item) = &parsed {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "blocks do not even come close to 4 GiB in size"
            )]
            {
                self.lo_scanner.offset += reader.position() as usize;
            }
            self.lo_scanner.base_key_offset = Some(item.key_offset());
            self.lo_scanner.base_key_end = Some(item.key_end_offset());
            self.lo_scanner.base_seqno = item.seqno();
            self.lo_scanner.remaining_in_interval = usize::from(self.restart_interval) - 1;
        } else {
            self.end_front();
        }
        parsed
    }

    /// Ends the front where no entry parses, and records whether that is the
    /// end of the entries, which is exactly where the trailer begins.
    ///
    /// Out of line: compared in `next`, the end of the entries would stay live
    /// across the parse of every entry for a check made once per block.
    #[cold]
    #[inline(never)]
    fn end_front(&mut self) {
        self.front_damaged = Some(self.lo_scanner.offset) != self.entries_end();
        self.lo_scanner.offset = self.entries().len();
        self.lo_scanner.remaining_in_interval = 0;
        self.lo_scanner.base_key_offset = None;
        self.lo_scanner.base_key_end = None;
    }

    /// Whether the front stopped at bytes that do not decode rather than at
    /// the end of the entries. `next` returns `None` for both, so a reader
    /// that must not lose an entry asks once the front is exhausted.
    ///
    /// Means nothing for a block built by `new_forward_headerless`, whose last
    /// entry may be cut off.
    pub(crate) fn front_damaged(&self) -> bool {
        self.front_damaged
    }

    /// Whether either end stopped at bytes that do not decode: the back end
    /// caps the front too, so `next` and `next_back` alike may end short of an
    /// entry because of it. See [`Self::front_damaged`].
    pub(crate) fn damaged(&self) -> bool {
        self.front_damaged || self.back_damaged
    }

    /// [`Self::damaged`], forgotten once asked. The cursors stay where they
    /// are: a walk that is over calls [`Self::exhaust`] too.
    pub(crate) fn take_damage(&mut self) -> bool {
        let damaged = self.damaged();
        self.front_damaged = false;
        self.back_damaged = false;
        damaged
    }

    /// Seeks using the given predicate.
    ///
    /// Returns `false` if the key does not possible exist.
    #[must_use]
    pub fn seek(&mut self, pred: impl Fn(&[u8], SeqNo) -> bool, second_partition: bool) -> bool {
        // Index blocks historically used `second_partition` because with restart_interval=1 each
        // restart head is also an item boundary, so the "next restart head" is the lower bound we
        // want. Once restart intervals can be larger than 1, jumping to the next restart head
        // would skip all items in the current interval. In that case we must keep using the
        // current interval and linearly scan within it.
        let use_next_restart = second_partition && self.restart_interval == 1;

        let result = if use_next_restart {
            self.partition_point_2(&pred)
        } else {
            self.partition_point(&pred)
        };

        // Binary index lookup
        let Some((offset, _)) = result else {
            // No restart head to land on: an index or a head that does not
            // decode, since a block holds at least one entry.
            self.exhaust();
            self.front_damaged = true;
            return false;
        };

        if use_next_restart
            && self
                .entries_end()
                .and_then(|entries_end| self.get_key_at(offset, entries_end))
                .is_some_and(|(key, seqno)| pred(key, seqno))
        {
            // `second_partition == true` means we ran the "look one restart ahead" search used by
            // index blocks. When the predicate is still true at the chosen restart head it means
            // the caller asked us to seek strictly beyond the last entry. In that case we skip any
            // costly parsing and flip both scanners into an "exhausted" state so the outer iterator
            // immediately reports EOF.
            self.exhaust();
            return false;
        }

        self.lo_scanner.offset = offset;
        self.lo_scanner.remaining_in_interval = 0;
        self.lo_scanner.base_key_offset = None;
        self.lo_scanner.base_key_end = None;

        true
    }

    /// Seeks the upper bound using the given predicate.
    ///
    /// Returns `false` if the key does not possible exist.
    #[must_use]
    pub fn seek_upper(
        &mut self,
        pred: impl Fn(&[u8], SeqNo) -> bool,
        second_partition: bool,
    ) -> bool {
        let use_next_restart = second_partition && self.restart_interval == 1;

        let result = if use_next_restart {
            self.partition_point_2(&pred)
        } else {
            self.partition_point(&pred)
        };

        // Binary index lookup
        let Some((offset, idx)) = result else {
            // As for `seek`: a head that does not decode.
            self.exhaust();
            self.back_damaged = true;
            return false;
        };

        self.hi_scanner.offset = offset;
        self.hi_scanner.ptr_idx = idx;
        self.hi_scanner.stack.clear();
        self.hi_scanner.base_key_offset = None;
        self.hi_scanner.base_key_end = None;

        self.fill_stack();
        if self.hi_scanner.stack.is_empty() {
            // `fill_stack` failed to decode the selected upper interval and poisoned the
            // reverse scanner. Fail closed by turning the upper cursor into a zero-width bound
            // at the current forward offset so bounded scans cannot continue past the limit.
            self.clamp_upper_to_lo();
            return false;
        }

        true
    }

    fn parse_current_item(
        reader: &mut Cursor<&[u8]>,
        offset: usize,
        (base_key_offset, base_key_end, base_seqno): (Option<usize>, Option<usize>, Option<SeqNo>),
        is_restart: bool,
        entries_end: usize,
    ) -> Option<Parsed> {
        if is_restart {
            Item::parse_full(reader, offset, entries_end)
        } else {
            #[expect(clippy::expect_used, reason = "we trust the is_restart flag")]
            Item::parse_truncated(
                reader,
                offset,
                base_key_offset.expect("should parse truncated item"),
                base_key_end.expect("should parse truncated item"),
                base_seqno,
                entries_end,
            )
        }
    }

    /// The seqno a truncated item under a head of seqno `head` is stored
    /// relative to, if the block stores deltas.
    #[inline]
    fn seqno_base(&self, head: SeqNo) -> Option<SeqNo> {
        self.seqno_deltas.then_some(head)
    }

    /// The forward cursor's restart head: key span and seqno base.
    #[inline]
    fn lo_base(&self) -> (Option<usize>, Option<usize>, Option<SeqNo>) {
        (
            self.lo_scanner.base_key_offset,
            self.lo_scanner.base_key_end,
            self.seqno_base(self.lo_scanner.base_seqno),
        )
    }

    /// The backward cursor's restart head: key span and seqno base.
    #[inline]
    fn hi_base(&self) -> (Option<usize>, Option<usize>, Option<SeqNo>) {
        (
            self.hi_scanner.base_key_offset,
            self.hi_scanner.base_key_end,
            self.seqno_base(self.hi_scanner.base_seqno),
        )
    }

    #[inline]
    fn compute_entries_end(&self) -> Option<usize> {
        let (binary_index_offset, _) = self.binary_index_bounds()?;
        if self.block.data.get(binary_index_offset - 1).copied()? != TRAILER_START_MARKER {
            return None;
        }
        Some(binary_index_offset - 1)
    }

    fn entries_end(&self) -> Option<usize> {
        self.cached_entries_end
    }

    fn fill_stack(&mut self) {
        // Always rebuild from clean state: consume_stack_top may have partially
        // drained the stack (e.g. early return on offset < lo_scanner.offset),
        // leaving stale offsets from the previous interval.
        self.hi_scanner.stack.clear();
        self.hi_scanner.base_key_offset = None;
        self.hi_scanner.base_key_end = None;

        let Some(entries_end) = self.entries_end() else {
            self.poison_back_cursor();
            return;
        };
        let Some(binary_index) = self.get_binary_index_reader() else {
            self.poison_back_cursor();
            return;
        };
        if self.hi_scanner.ptr_idx >= binary_index.len() {
            // Stack/base_key already cleared at function entry.
            return;
        }

        {
            self.hi_scanner.offset = binary_index.get(self.hi_scanner.ptr_idx);

            let offset = self.hi_scanner.offset;
            let Some(mut reader) = Self::reader_at(self.entries(), offset) else {
                self.poison_back_cursor();
                return;
            };

            #[expect(
                clippy::cast_possible_truncation,
                reason = "blocks do not even come close to 4 GiB in size"
            )]
            let parsed_restart =
                Item::parse_full(&mut reader, offset, entries_end).inspect(|item| {
                    self.hi_scanner.offset += reader.position() as usize;
                    self.hi_scanner.base_key_offset = Some(item.key_offset());
                    self.hi_scanner.base_key_end = Some(item.key_end_offset());
                    self.hi_scanner.base_seqno = item.seqno();
                });

            if parsed_restart.is_some() {
                self.hi_scanner.stack.push(offset);
            } else {
                self.poison_back_cursor();
                return;
            }
        }

        for _ in 1..self.restart_interval {
            let offset = self.hi_scanner.offset;
            let Some(mut reader) = Self::reader_at(self.entries(), offset) else {
                self.poison_back_cursor();
                return;
            };

            #[expect(clippy::expect_used, reason = "base key offset is expected to exist")]
            #[expect(
                clippy::cast_possible_truncation,
                reason = "blocks do not even come close to 4 GiB in size"
            )]
            if Item::parse_truncated(
                &mut reader,
                offset,
                self.hi_scanner.base_key_offset.expect("should exist"),
                self.hi_scanner.base_key_end.expect("should exist"),
                self.seqno_base(self.hi_scanner.base_seqno),
                entries_end,
            )
            .inspect(|_| {
                self.hi_scanner.offset += reader.position() as usize;
            })
            .is_some()
            {
                self.hi_scanner.stack.push(offset);
            } else {
                if offset < entries_end {
                    self.poison_back_cursor();
                    return;
                }
                break;
            }
        }
    }

    fn consume_stack_top(&mut self) -> Option<Parsed> {
        let offset = self.hi_scanner.stack.pop()?;
        let entries_end = self.entries_end()?;

        if self.lo_scanner.offset > 0 && offset < self.lo_scanner.offset {
            return None;
        }

        self.hi_scanner.offset = offset;

        let is_restart = self.hi_scanner.stack.is_empty();

        let mut reader = Self::reader_at(self.entries(), offset)?;

        Self::parse_current_item(&mut reader, offset, self.hi_base(), is_restart, entries_end)
    }

    pub fn advance_while(&mut self, pred: impl Fn(&Parsed, &[u8]) -> bool) {
        let Some(entries_end) = self.entries_end() else {
            return;
        };

        loop {
            let hi_offset = if self.hi_scanner.base_key_offset.is_some() {
                Some(self.hi_scanner.offset)
            } else {
                None
            };
            if hi_offset.is_some_and(|hi| self.lo_scanner.offset >= hi) {
                break;
            }

            let is_restart = self.lo_scanner.remaining_in_interval == 0;

            let Some(mut reader) = Self::reader_at(self.entries(), self.lo_scanner.offset) else {
                break;
            };

            let Some(item) = Self::parse_current_item(
                &mut reader,
                self.lo_scanner.offset,
                self.lo_base(),
                is_restart,
                entries_end,
            ) else {
                break;
            };

            if !pred(&item, self.entries()) {
                break;
            }

            #[expect(
                clippy::cast_possible_truncation,
                reason = "blocks do not even come close to 4 GiB in size"
            )]
            {
                let Some(next_offset) = self
                    .lo_scanner
                    .offset
                    .checked_add(reader.position() as usize)
                else {
                    break;
                };
                if hi_offset.is_some_and(|hi| next_offset > hi) {
                    break;
                }
                self.lo_scanner.offset = next_offset;
            }

            if is_restart {
                self.lo_scanner.base_key_offset = Some(item.key_offset());
                self.lo_scanner.base_key_end = Some(item.key_end_offset());
                self.lo_scanner.base_seqno = item.seqno();
                self.lo_scanner.remaining_in_interval = usize::from(self.restart_interval) - 1;
            } else {
                self.lo_scanner.remaining_in_interval -= 1;
            }
        }
    }

    pub fn trim_back_to_upper_bound(
        &mut self,
        cmp: impl Fn(&Parsed, &[u8]) -> core::cmp::Ordering,
    ) {
        let Some(entries_end) = self.entries_end() else {
            return;
        };

        let mut last_popped = None;

        while let Some(&offset) = self.hi_scanner.stack.last() {
            let is_restart = self.hi_scanner.stack.len() == 1;

            let Some(mut reader) = Self::reader_at(self.entries(), offset) else {
                break;
            };

            let Some(item) = Self::parse_current_item(
                &mut reader,
                offset,
                self.hi_base(),
                is_restart,
                entries_end,
            ) else {
                break;
            };

            if cmp(&item, self.entries()) != core::cmp::Ordering::Greater {
                break;
            }

            last_popped = Some(offset);
            self.hi_scanner.stack.pop();
        }

        let Some(candidate_offset) = last_popped else {
            return;
        };

        // `candidate_offset` is the first item with key > needle, and it stays
        // in the bound: the block it names may hold `needle` itself (a needle
        // between two end keys) or the older versions of a `needle` whose
        // versions run on past the block ending at it.
        self.hi_scanner.stack.push(candidate_offset);

        let Some(&offset) = self.hi_scanner.stack.last() else {
            return;
        };
        let is_restart = self.hi_scanner.stack.len() == 1;

        let Some(mut reader) = Self::reader_at(self.entries(), offset) else {
            return;
        };

        #[expect(
            clippy::cast_possible_truncation,
            reason = "blocks do not even come close to 4 GiB in size"
        )]
        if Self::parse_current_item(&mut reader, offset, self.hi_base(), is_restart, entries_end)
            .is_some()
        {
            self.hi_scanner.offset = offset + reader.position() as usize;
        }
    }

    /// Moves the back cursor down to the lowest remaining item `above` holds
    /// for, dropping the items after it; returns whether the next
    /// `next_back` yields an item `above` holds for.
    ///
    /// `above` must hold for an upper part of the block: false up to some
    /// item, true from it on. `head_above` is the same test on a restart
    /// head's `(key, seqno)`, which a binary search over the restart heads
    /// asks. Items the back has handed out are never brought back: an
    /// interval is refilled only below the one the back stands in. Nothing
    /// is dropped when no remaining item is above, or only one is.
    ///
    /// An item before the front cursor is the front's, read or held peeked
    /// above this decoder, and never reaches the back here: it counts as not
    /// above, which keeps the test an upper part of the block.
    pub fn trim_back_above(
        &mut self,
        head_above: impl Fn(&[u8], SeqNo) -> bool,
        above: impl Fn(&Parsed, &[u8]) -> bool,
    ) -> bool {
        // As `consume_stack_top` decides what the back may still yield.
        let lo = self.lo_scanner.offset;
        let reachable = |offset: usize| lo == 0 || offset >= lo;
        let head_above =
            |key: &[u8], seqno: SeqNo, offset: usize| reachable(offset) && head_above(key, seqno);
        let above =
            |item: &Parsed, bytes: &[u8], offset: usize| reachable(offset) && above(item, bytes);

        // A back past the first interval is used up, whatever its stack still
        // lists: `next_back` yields nothing more, and refilling an interval
        // here would hand out again what it already did.
        if self.hi_scanner.ptr_idx == usize::MAX {
            return false;
        }
        // The back's next item sits on top of the stack: load the interval
        // below a used-up one, as `next_back` would.
        if self.hi_scanner.stack.is_empty() {
            if self.hi_scanner.ptr_idx == 0 {
                return false;
            }
            self.hi_scanner.ptr_idx -= 1;
            self.fill_stack();
            if self.hi_scanner.stack.is_empty() {
                return false;
            }
        }
        let current = self.hi_scanner.ptr_idx;

        // The heads up to `below` are not above: the lowest item above is in
        // the last of them, past its head, or is the next one's head.
        let Some(below) =
            self.partition_count(|key, seqno, offset| !head_above(key, seqno, offset))
        else {
            return false;
        };
        let Some(last_below) = below.checked_sub(1) else {
            // Every head is above: the lowest item above is the first one.
            if current != 0 {
                self.hi_scanner.ptr_idx = 0;
                self.fill_stack();
            }
            return self.keep_head_only();
        };
        match last_below.cmp(&current) {
            // The lowest item above is past what the back still holds, so
            // nothing it holds is above.
            core::cmp::Ordering::Greater => false,
            core::cmp::Ordering::Equal => self.trim_stack_above(&above),
            core::cmp::Ordering::Less => {
                let held = (self.hi_scanner.clone(), self.back_damaged);
                self.hi_scanner.ptr_idx = last_below;
                self.fill_stack();
                if self.top_above(&above) == Some(true) {
                    return self.trim_stack_above(&above);
                }
                // Nothing in that interval is above: the lowest item above
                // is the next head. The interval the back stands in keeps
                // only its head; one below it is loaded whole first.
                let next = last_below + 1;
                if next == current {
                    (self.hi_scanner, self.back_damaged) = held;
                } else {
                    self.hi_scanner.ptr_idx = next;
                    self.fill_stack();
                }
                self.keep_head_only()
            }
        }
    }

    /// Drops everything the back still holds: neither cursor yields another
    /// item.
    pub fn drop_back(&mut self) {
        self.clamp_upper_to_lo();
    }

    /// How many restart heads `pred` holds for, `pred` being true up to some
    /// head and false from it on.
    fn partition_count(&self, pred: impl Fn(&[u8], SeqNo, usize) -> bool) -> Option<usize> {
        let binary_index = self.get_binary_index_reader()?;
        let entries_end = self.entries_end()?;
        let mut left = 0usize;
        let mut right = binary_index.len();
        while left < right {
            let mid = usize::midpoint(left, right);
            let offset = binary_index.get(mid);
            let (key, seqno) = self.get_key_at(offset, entries_end)?;
            if pred(key, seqno, offset) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        Some(left)
    }

    /// The item at `depth` in the back's stack, parsed.
    fn stack_item(&self, depth: usize) -> Option<Parsed> {
        let &offset = self.hi_scanner.stack.get(depth)?;
        let entries_end = self.entries_end()?;
        let mut reader = Self::reader_at(self.entries(), offset)?;
        Self::parse_current_item(&mut reader, offset, self.hi_base(), depth == 0, entries_end)
    }

    /// Whether the item at `depth` in the back's stack is above; `None` when
    /// there is none.
    fn stack_item_above(
        &self,
        depth: usize,
        above: &impl Fn(&Parsed, &[u8], usize) -> bool,
    ) -> Option<bool> {
        let &offset = self.hi_scanner.stack.get(depth)?;
        self.stack_item(depth)
            .map(|item| above(&item, self.entries(), offset))
    }

    /// Whether the back's next item is above; `None` when there is none.
    fn top_above(&self, above: &impl Fn(&Parsed, &[u8], usize) -> bool) -> Option<bool> {
        let depth = self.hi_scanner.stack.len().checked_sub(1)?;
        self.stack_item_above(depth, above)
    }

    /// Pops the stack while the item below the top is above too, so the top
    /// is the lowest item above in the interval; whether the top is above.
    fn trim_stack_above(&mut self, above: &impl Fn(&Parsed, &[u8], usize) -> bool) -> bool {
        while let Some(depth) = self.hi_scanner.stack.len().checked_sub(2) {
            if self.stack_item_above(depth, above) == Some(true) {
                self.hi_scanner.stack.pop();
            } else {
                break;
            }
        }
        self.end_back_at_top();
        self.top_above(above).unwrap_or(false)
    }

    /// Keeps only the interval's head, which is above; `true`.
    fn keep_head_only(&mut self) -> bool {
        self.hi_scanner.stack.truncate(1);
        self.end_back_at_top();
        !self.hi_scanner.stack.is_empty()
    }

    /// Ends what the front may read just past the back's next item, as a
    /// trimmed upper bound does.
    fn end_back_at_top(&mut self) {
        let Some(&offset) = self.hi_scanner.stack.last() else {
            return;
        };
        let Some(entries_end) = self.entries_end() else {
            return;
        };
        let is_restart = self.hi_scanner.stack.len() == 1;
        let Some(mut reader) = Self::reader_at(self.entries(), offset) else {
            return;
        };
        #[expect(
            clippy::cast_possible_truncation,
            reason = "blocks do not even come close to 4 GiB in size"
        )]
        if Self::parse_current_item(&mut reader, offset, self.hi_base(), is_restart, entries_end)
            .is_some()
        {
            self.hi_scanner.offset = offset + reader.position() as usize;
        }
    }

    /// Whether the low cursor stands at or before the upper bound, so the item
    /// that ends at it lies inside the bound. Always true with no bound set.
    #[must_use]
    pub fn lo_within_upper_bound(&self) -> bool {
        self.hi_scanner.base_key_offset.is_none()
            || self.lo_scanner.offset <= self.hi_scanner.offset
    }

    #[must_use]
    pub fn upper_stack_tail_cmp(
        &self,
        cmp: impl Fn(&Parsed, &[u8]) -> core::cmp::Ordering,
    ) -> Option<core::cmp::Ordering> {
        let &offset = self.hi_scanner.stack.last()?;
        let entries_end = self.entries_end()?;
        let is_restart = self.hi_scanner.stack.len() == 1;

        let mut reader = Self::reader_at(self.entries(), offset)?;

        let item =
            Self::parse_current_item(&mut reader, offset, self.hi_base(), is_restart, entries_end)?;

        Some(cmp(&item, self.entries()))
    }

    #[must_use]
    pub fn advance_upper_restart_interval(&mut self) -> bool {
        let Some(next_idx) = self.hi_scanner.ptr_idx.checked_add(1) else {
            return false;
        };
        let Ok(binary_index_len) = usize::try_from(self.binary_index_len) else {
            return false;
        };
        if next_idx >= binary_index_len {
            return false;
        }

        self.hi_scanner.ptr_idx = next_idx;
        self.hi_scanner.stack.clear();
        self.hi_scanner.base_key_offset = None;
        self.hi_scanner.base_key_end = None;
        self.fill_stack();

        if self.hi_scanner.stack.is_empty() {
            self.clamp_upper_to_lo();
            return false;
        }

        true
    }
}

impl<Item: Decodable<Parsed>, Parsed: ParsedItem<Item>> Iterator for Decoder<'_, Item, Parsed> {
    type Item = Parsed;

    fn next(&mut self) -> Option<Self::Item> {
        let entries_end = self.entries_end()?;
        if self.lo_scanner.offset >= self.entries().len() {
            return None;
        }

        if self.hi_scanner.base_key_offset.is_some()
            && self.lo_scanner.offset >= self.hi_scanner.offset
        {
            return None;
        }

        let reader = Cursor::new(self.entries().get(self.lo_scanner.offset..)?);
        if self.lo_scanner.remaining_in_interval == 0 {
            self.parse_front_head(reader, entries_end)
        } else {
            self.parse_front_truncated(reader, entries_end)
        }
    }
}

impl<Item: Decodable<Parsed>, Parsed: ParsedItem<Item>> DoubleEndedIterator
    for Decoder<'_, Item, Parsed>
{
    fn next_back(&mut self) -> Option<Self::Item> {
        if let Some(top) = self.consume_stack_top() {
            return Some(top);
        }

        // NOTE: If we wrapped, we are at the end
        // This is safe to do, because there cannot be that many restart intervals
        if self.hi_scanner.ptr_idx == usize::MAX {
            return None;
        }

        self.hi_scanner.ptr_idx = self.hi_scanner.ptr_idx.wrapping_sub(1);

        // NOTE: If we wrapped, we are at the end
        // This is safe to do, because there cannot be that many restart intervals
        if self.hi_scanner.ptr_idx == usize::MAX {
            return None;
        }

        self.fill_stack();

        self.consume_stack_top()
    }
}

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "corruption regression tests intentionally mutate encoded bytes and assert parser rejection paths"
)]
mod tests;
