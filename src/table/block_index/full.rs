// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::SeqNo;
use crate::comparator::SharedComparator;
use crate::table::block::{BlockType, Decoder, DecoderMeta, ParsedItem};
use crate::table::block_index::{BlockIndexIter, iter::OwnedIndexBlockIter};
use crate::table::index_block::IndexBlockParsedItem;
use crate::table::{BlockHandle, IndexBlock, KeyedBlockHandle};

/// Seqno-aware binary search positioning a freshly-built index decoder at the
/// first block handle whose `end_key >= needle` (or equal with a head seqno at
/// least the snapshot boundary). Borrows the comparator (lex fast path is
/// statically dispatched). Mirrors `index_block::Iter::seek_with_cache_resets`
/// but drives the decoder directly: a fresh decoder has no peek/back-cursor
/// state to reset, so those resets (and the double-ended peeking wrapper) are
/// pure overhead on the point-read path.
///
/// Inlined into each walk: out of line, the decoder is the caller's, behind
/// a pointer the search's calls may write through, so every step of the
/// search loads its fields again.
#[expect(
    clippy::inline_always,
    reason = "the decoder's fields stay in registers only inside its owner"
)]
#[inline(always)]
pub(super) fn seek_index_block(
    decoder: &mut Decoder<'_, KeyedBlockHandle, IndexBlockParsedItem>,
    needle: &[u8],
    seqno: SeqNo,
    comparator: &SharedComparator,
) -> bool {
    let landed = if comparator.is_lexicographic() {
        decoder.seek(
            |end_key, s| match end_key.cmp(needle) {
                core::cmp::Ordering::Greater => false,
                core::cmp::Ordering::Less => true,
                core::cmp::Ordering::Equal => s >= seqno,
            },
            true,
        )
    } else {
        decoder.seek(
            |end_key, s| match comparator.compare(end_key, needle) {
                core::cmp::Ordering::Greater => false,
                core::cmp::Ordering::Less => true,
                core::cmp::Ordering::Equal => s >= seqno,
            },
            true,
        )
    };
    if !landed {
        return false;
    }

    // Restart heads only carry every Nth handle's key; scan within the landed
    // interval to the first handle that actually covers the needle.
    if decoder.restart_interval() > 1 {
        decoder.advance_while(|item, bytes| {
            match item.compare_key(needle, bytes, comparator.as_ref()) {
                core::cmp::Ordering::Greater => false,
                core::cmp::Ordering::Less => true,
                core::cmp::Ordering::Equal => item.seqno() >= seqno,
            }
        });
    }

    true
}

/// How a point read's walk of one index block ended.
pub(super) enum Walk<T> {
    /// The visit found what it looked for.
    Found(T),
    /// A block ending past the key was visited: no later block holds it.
    Past,
    /// The index block ran out first: the key may be in the next one.
    Exhausted,
    /// The walk needs an index block that is not at hand.
    Lacks,
}

impl<T> Walk<T> {
    pub(super) fn found(self) -> Option<T> {
        match self {
            Self::Found(found) => Some(found),
            Self::Past | Self::Exhausted | Self::Lacks => None,
        }
    }
}

/// Visits, in order, the data block handles of `decoder`'s index block that
/// may hold `needle` at `seqno`, until `visit` finds it or a block ending
/// past `needle` was visited. The handles are read in place: no end key is
/// copied out of the index block, nor a count on its buffer changed.
pub(super) fn walk_index_block<T>(
    mut decoder: Decoder<'_, KeyedBlockHandle, IndexBlockParsedItem>,
    data: &[u8],
    needle: &[u8],
    seqno: SeqNo,
    comparator: &SharedComparator,
    visit: &mut impl FnMut(&BlockHandle) -> crate::Result<Option<T>>,
) -> crate::Result<Walk<T>> {
    if !seek_index_block(&mut decoder, needle, seqno, comparator) {
        return Ok(Walk::Exhausted);
    }
    for item in decoder {
        let handle = BlockHandle::new(item.offset, item.size).with_row_group(item.row_group);
        if let Some(found) = visit(&handle)? {
            return Ok(Walk::Found(found));
        }
        // A block holding no version the read sees still ends the walk when
        // its end key is past the needle: the key cannot be in a later one.
        if item.compare_key(needle, data, comparator.as_ref()) == core::cmp::Ordering::Greater {
            return Ok(Walk::Past);
        }
    }
    Ok(Walk::Exhausted)
}

/// Index that translates item keys to data block handles
///
/// The index is fully loaded into memory.
pub struct FullBlockIndex {
    block: IndexBlock,
    comparator: SharedComparator,
    /// Trailer metadata parsed once at construction. The point-read walk
    /// ([`Self::point_read_walk`]) reuses it instead of re-parsing the
    /// trailer on every lookup.
    meta: DecoderMeta,
}

impl FullBlockIndex {
    /// Creates a new full block index.
    ///
    /// Eagerly validates the block trailer so that subsequent `iter()` calls
    /// cannot panic on malformed blocks.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTag`] if `block` is not an index block,
    /// or [`crate::Error::InvalidTrailer`] if the block trailer is malformed.
    pub fn new(block: IndexBlock, comparator: SharedComparator) -> crate::Result<Self> {
        if block.inner.header.block_type != BlockType::Index {
            return Err(crate::Error::InvalidTag((
                "BlockType",
                block.inner.header.block_type.into(),
            )));
        }
        // Validate trailer layout once at construction so later iter() calls
        // cannot panic, and keep the parsed metadata so the point-read hot
        // path can build decoders without re-parsing the trailer.
        let meta = Decoder::<KeyedBlockHandle, IndexBlockParsedItem>::try_new(&block.inner)?.meta();
        Ok(Self {
            block,
            comparator,
            meta,
        })
    }

    pub fn inner(&self) -> &IndexBlock {
        &self.block
    }

    /// [`walk_index_block`] over this pinned index, with the trailer parsed
    /// at construction: a point read pays neither a count on the block's
    /// buffer nor a trailer parse. Range scans keep the owned
    /// [`Self::forward_reader`].
    pub(super) fn point_read_walk<T>(
        &self,
        needle: &[u8],
        seqno: SeqNo,
        visit: &mut impl FnMut(&BlockHandle) -> crate::Result<Option<T>>,
    ) -> crate::Result<Walk<T>> {
        walk_index_block(
            Decoder::from_meta(&self.block.inner, self.meta),
            &self.block.inner.data,
            needle,
            seqno,
            &self.comparator,
            visit,
        )
    }

    pub fn forward_reader(&self, needle: &[u8], seqno: SeqNo) -> Option<Iter> {
        let mut it = self.iter();
        if it.seek_lower(needle, seqno) {
            Some(it)
        } else {
            None
        }
    }

    pub fn iter(&self) -> Iter {
        Iter(OwnedIndexBlockIter::from_validated_block(
            self.block.clone(),
            self.comparator.clone(),
        ))
    }
}

pub struct Iter(OwnedIndexBlockIter);

impl BlockIndexIter for Iter {
    fn rewind(&mut self) {
        self.0.rewind();
    }

    fn seek_lower(&mut self, key: &[u8], seqno: SeqNo) -> bool {
        self.0.seek_lower(key, seqno)
    }

    fn seek_upper(&mut self, key: &[u8], seqno: SeqNo) -> bool {
        self.0.seek_upper(key, seqno)
    }
}

impl Iterator for Iter {
    type Item = crate::Result<KeyedBlockHandle>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }
}

impl DoubleEndedIterator for Iter {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.0.next_back()
    }
}
