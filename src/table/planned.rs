// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The data blocks a batched read plans for a key batch.

use super::BlockHandle;
use smallvec::SmallVec;

/// The data blocks planned for a key batch in key order, each with the
/// positions (into the batch) of the keys it reads. The positions of every
/// block share one list, each block ending its run of them, so a plan
/// allocates at most twice however many blocks it holds, and not at all for
/// one key: in a large tree the keys of a batch rarely share a table.
#[derive(Debug, Default)]
pub(crate) struct PlannedBlocks {
    /// Each block, with the end of its run in `positions`.
    blocks: SmallVec<(BlockHandle, usize), 1>,
    positions: SmallVec<usize, 2>,
}

impl PlannedBlocks {
    /// Whether no block is planned.
    pub(crate) fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// How many blocks are planned.
    pub(crate) fn len(&self) -> usize {
        self.blocks.len()
    }

    /// How many keys the blocks list together, a key listed in two blocks
    /// counted twice.
    pub(crate) fn key_count(&self) -> usize {
        self.positions.len()
    }

    /// Lists the key at `pos` in the block being planned.
    pub(crate) fn push_key(&mut self, pos: usize) {
        self.positions.push(pos);
    }

    /// Ends the block being planned, at `handle`, with the keys listed since
    /// the last block ended.
    pub(crate) fn end_block(&mut self, handle: BlockHandle) {
        self.blocks.push((handle, self.positions.len()));
    }

    /// The keys of the last block planned.
    pub(crate) fn last_keys(&self) -> Option<&[usize]> {
        let (_, end) = *self.blocks.last()?;
        let start = self
            .blocks
            .len()
            .checked_sub(2)
            .and_then(|before| self.blocks.get(before))
            .map_or(0, |&(_, end)| end);
        self.positions.get(start..end)
    }

    /// The blocks in key order, each with the positions of its keys.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (BlockHandle, &[usize])> {
        let mut start = 0;
        self.blocks.iter().map(move |&(handle, end)| {
            // Each block's run ends at or after the one before it.
            let keys = self.positions.get(start..end).unwrap_or_default();
            start = end;
            (handle, keys)
        })
    }
}
