// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::{
    SeqNo,
    comparator::SharedComparator,
    table::{IndexBlock, KeyedBlockHandle, block::ParsedItem, index_block::Iter as IndexBlockIter},
};
use self_cell::self_cell;

self_cell!(
    pub struct OwnedIndexBlockIter {
        owner: IndexBlock,

        #[covariant]
        dependent: IndexBlockIter,
    }
);

impl OwnedIndexBlockIter {
    /// Creates an owned iterator from a block and a comparator.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTrailer`] if the block trailer is
    /// malformed (e.g. `restart_interval == 0`).
    pub(crate) fn from_block(
        block: IndexBlock,
        comparator: SharedComparator,
    ) -> crate::Result<Self> {
        Self::try_new(block, |b| b.try_iter(comparator))
    }

    /// Creates an owned iterator from a pre-validated block.
    ///
    /// Uses the infallible [`IndexBlock::iter`] path, which delegates to
    /// [`crate::table::block::Decoder::new`]. The decoder still parses the
    /// trailer bytes (it needs the field values), but the caller's
    /// prior validation guarantees the internal `expect` cannot fire,
    /// making the call effectively infallible and removing `Result`
    /// overhead from the hot path.
    ///
    /// # Safety contract (logical)
    ///
    /// The caller **must** have already validated both:
    ///
    /// - the block trailer (e.g. via
    ///   [`crate::table::block::Decoder::try_new`] or a prior successful
    ///   `from_block` call); and
    /// - that the wrapped block is an index block satisfying the same
    ///   `BlockType::Index` invariant checked by `try_iter`.
    ///
    /// Calling this on a block that violates either invariant may panic
    /// inside the decoder or produce nonsensical iteration results.
    pub(crate) fn from_validated_block(block: IndexBlock, comparator: SharedComparator) -> Self {
        Self::new(block, |b| b.iter(comparator))
    }

    /// Creates an owned iterator with optional lower/upper seek bounds.
    ///
    /// The lower bound `lo`, if provided, seeks the forward cursor to the
    /// first entry at or after `(key, seqno)`. Returns `None` if no such
    /// entry exists.
    ///
    /// The upper bound `hi`, if provided, seeds the internal upper-bound
    /// cursor via `seek_upper_bound_cursor`.
    ///
    /// This always positions the back cursor for reverse iteration and may
    /// also cap forward iteration in compressed index blocks
    /// (`restart_interval > 1`) where upper-bound seeking trims the right
    /// edge of the active decoder window.
    ///
    /// Returns `Ok(None)` when the requested range is empty: if `lo > hi`,
    /// if the lower-bound seek finds no entry, or if the upper-bound cursor
    /// seek reports failure.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::InvalidTrailer`] if the block trailer is
    /// malformed, and [`crate::Error::InvalidHeader`] if a seek met an entry
    /// that does not decode: whether the range is empty is then unknown.
    pub(crate) fn from_block_with_bounds(
        block: IndexBlock,
        comparator: SharedComparator,
        lo: Option<(&[u8], SeqNo)>,
        hi: Option<(&[u8], SeqNo)>,
    ) -> crate::Result<Option<Self>> {
        // Short-circuit contradictory bounds: lo > hi means an empty range.
        if let (Some((lo_key, _)), Some((hi_key, _))) = (lo, hi)
            && comparator.compare(lo_key, hi_key) == core::cmp::Ordering::Greater
        {
            return Ok(None);
        }

        let mut iter = Self::from_block(block, comparator)?;

        // Use incremental bound-cursor methods: seek_lower_bound_cursor
        // resets front but preserves back; seek_upper_bound_cursor preserves
        // front (the candidate seeded by seek_lower's peek()).
        if let Some((key, seqno)) = lo
            && !iter.with_dependent_mut(|_, m| m.seek_lower_bound_cursor(key, seqno))?
        {
            return iter.empty_unless_damaged();
        }
        if let Some((key, seqno)) = hi
            && !iter.with_dependent_mut(|_, m| m.seek_upper_bound_cursor(key, seqno))?
        {
            return iter.empty_unless_damaged();
        }

        Ok(Some(iter))
    }

    /// What a seek that landed on nothing means: an empty range, unless it
    /// stopped at an entry that does not decode.
    fn empty_unless_damaged(&mut self) -> crate::Result<Option<Self>> {
        if self.with_dependent_mut(|_, m| m.damaged()) {
            Err(undecodable_entry())
        } else {
            Ok(None)
        }
    }

    /// Starts the walk over, at both ends of the block and without bounds.
    pub(crate) fn rewind(&mut self) {
        self.with_dependent_mut(|block, iter| iter.rewind(block));
    }

    /// Full lower-bound re-seek: resets both front and back caches.
    ///
    /// Returns whether there is anything to walk: an entry, or the error of
    /// one that does not decode, which the walk then yields.
    ///
    /// For incremental bound positioning that preserves the back cache,
    /// `from_block_with_bounds` uses `seek_lower_bound_cursor` internally.
    pub(crate) fn seek_lower(&mut self, needle: &[u8], seqno: SeqNo) -> bool {
        self.with_dependent_mut(|_, m| m.seek(needle, seqno) || m.damaged())
    }

    /// Upper-bound seek for forward-limit positioning.
    ///
    /// Preserves the current front cursor and re-seeks only the back cursor,
    /// so this tightens the existing forward window instead of performing a
    /// full upper re-seek. Returns as [`Self::seek_lower`] does.
    pub(crate) fn seek_upper(&mut self, needle: &[u8], seqno: SeqNo) -> bool {
        // The block iterator's own upper seek: it keeps the front, re-seeks the
        // back, and answers false for an empty range or a poisoned cursor.
        self.with_dependent_mut(|_, m| m.seek_upper(needle, seqno) || m.damaged())
    }
}

/// The error of an index entry that does not decode under a checksum that
/// holds, built only when it is returned.
#[cold]
fn undecodable_entry() -> crate::Error {
    crate::Error::InvalidHeader("index block: an entry does not decode")
}

/// What a walk that found no further entry yields: nothing at the end of the
/// block, the error at an entry that does not decode. Out of line, so the
/// iterator's `next` stays small enough to inline.
#[cold]
#[inline(never)]
fn end_of_walk(iter: &mut IndexBlockIter<'_>) -> Option<crate::Result<KeyedBlockHandle>> {
    iter.end_damaged_walk().then(|| Err(undecodable_entry()))
}

/// Yields the error of an entry that does not decode once, in place of the end
/// of the block, whichever end meets it: the blocks from it on are lost to the
/// walk, not absent. Neither end yields anything after it.
impl Iterator for OwnedIndexBlockIter {
    type Item = crate::Result<KeyedBlockHandle>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.with_dependent_mut(|block, iter| match iter.next() {
            Some(item) => Some(Ok(item.materialize(&block.inner.data))),
            None => end_of_walk(iter),
        })
    }
}

impl DoubleEndedIterator for OwnedIndexBlockIter {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        self.with_dependent_mut(|block, iter| match iter.next_back() {
            Some(item) => Some(Ok(item.materialize(&block.inner.data))),
            None => end_of_walk(iter),
        })
    }
}

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    clippy::doc_markdown,
    clippy::cast_possible_truncation,
    clippy::indexing_slicing,
    reason = "test code"
)]
mod tests;
