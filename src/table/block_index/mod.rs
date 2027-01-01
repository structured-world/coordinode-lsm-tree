// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

mod full;
pub(crate) mod iter;
mod two_level;
mod volatile;

pub(crate) use full::FullBlockIndex;
pub(crate) use two_level::TwoLevelBlockIndex;
pub(crate) use volatile::VolatileBlockIndex;

use self::full::Walk;
use super::KeyedBlockHandle;
use crate::SeqNo;
use crate::table::util::{BlockRef, ReadCharge, cached_held_block};

pub(crate) trait BlockIndex {
    fn forward_reader(&self, needle: &[u8], seqno: SeqNo) -> Option<BlockIndexIterImpl>;
    fn iter(&self) -> BlockIndexIterImpl;
}

pub(crate) trait BlockIndexIter:
    DoubleEndedIterator<Item = crate::Result<KeyedBlockHandle>>
{
    /// Starts the walk over at the table's first block, without bounds,
    /// wherever it stood.
    fn rewind(&mut self);
    /// Starts the walk over at the first block that may hold `key`, without an
    /// upper bound, wherever the walk stood.
    fn seek_lower(&mut self, key: &[u8], seqno: SeqNo) -> bool;
    /// Bounds the walk [`Self::seek_lower`] started, before anything is read
    /// from it.
    fn seek_upper(&mut self, key: &[u8], seqno: SeqNo) -> bool;
}

pub(crate) enum BlockIndexIterImpl {
    Full(self::full::Iter),
    Volatile(self::volatile::Iter),
    TwoLevel(self::two_level::Iter),
    PastLost(alloc::boxed::Box<PastLost>),
}

/// A walk that leaves out the blocks known to be unreadable: a compaction's
/// alone, which records what they held as lost.
pub(crate) struct PastLost {
    walk: BlockIndexIterImpl,
    lost: alloc::sync::Arc<super::lost_blocks::LostBlocks>,
}

impl PastLost {
    /// The next handle `pull` takes from the walk that is of no lost block.
    fn readable(
        &mut self,
        mut pull: impl FnMut(&mut BlockIndexIterImpl) -> Option<crate::Result<KeyedBlockHandle>>,
    ) -> Option<crate::Result<KeyedBlockHandle>> {
        loop {
            match pull(&mut self.walk)? {
                Ok(handle) if self.lost.contains(handle.offset().0) => {}
                other => return Some(other),
            }
        }
    }
}

impl BlockIndexIterImpl {
    /// This walk without the blocks of `lost`.
    #[must_use]
    pub(crate) fn past_lost(self, lost: alloc::sync::Arc<super::lost_blocks::LostBlocks>) -> Self {
        Self::PastLost(alloc::boxed::Box::new(PastLost { walk: self, lost }))
    }

    /// This walk with its block loads charged as `charge` says, for a walk
    /// that is not a caller's read: opening, verifying or reclaiming a table,
    /// compaction, a scrub, a report.
    #[must_use]
    pub(crate) fn with_charge(mut self, charge: crate::table::util::ReadCharge) -> Self {
        self.set_charge(charge);
        self
    }

    fn set_charge(&mut self, charge: crate::table::util::ReadCharge) {
        match self {
            Self::Volatile(i) => i.charge = charge,
            Self::TwoLevel(i) => i.charge = charge,
            // A pinned index loads nothing while it is walked.
            Self::Full(_) => {}
            Self::PastLost(i) => i.walk.set_charge(charge),
        }
    }

    /// This walk with every block it reads from the file paced by `pace`,
    /// told the bytes just before each read is made.
    #[must_use]
    pub(crate) fn with_pace(mut self, pace: crate::table::util::Pacer) -> Self {
        self.set_pace(pace);
        self
    }

    fn set_pace(&mut self, pace: crate::table::util::Pacer) {
        match self {
            Self::Volatile(i) => i.pace = Some(pace),
            Self::TwoLevel(i) => i.pace = Some(pace),
            // A pinned index loads nothing while it is walked.
            Self::Full(_) => {}
            Self::PastLost(i) => i.walk.set_pace(pace),
        }
    }

    /// [`Iterator::next`], an index block read from the file taken through
    /// `fd`, which the lookup's other block reads share.
    pub(crate) fn next_with(
        &mut self,
        fd: &crate::table::util::LookupFd,
    ) -> Option<crate::Result<KeyedBlockHandle>> {
        match self {
            Self::Full(i) => i.next(),
            Self::Volatile(i) => i.next_with(fd),
            Self::TwoLevel(i) => i.next_with(fd),
            Self::PastLost(i) => i.readable(|walk| walk.next_with(fd)),
        }
    }

    /// [`DoubleEndedIterator::next_back`], an index block read from the file
    /// taken through `fd`, which the scan's other block reads share.
    pub(crate) fn next_back_with(
        &mut self,
        fd: &crate::table::util::LookupFd,
    ) -> Option<crate::Result<KeyedBlockHandle>> {
        match self {
            Self::Full(i) => i.next_back(),
            Self::Volatile(i) => i.next_back_with(fd),
            Self::TwoLevel(i) => i.next_back_with(fd),
            Self::PastLost(i) => i.readable(|walk| walk.next_back_with(fd)),
        }
    }
}

impl BlockIndexIter for BlockIndexIterImpl {
    fn rewind(&mut self) {
        match self {
            Self::Full(i) => i.rewind(),
            Self::Volatile(i) => i.rewind(),
            Self::TwoLevel(i) => i.rewind(),
            Self::PastLost(i) => i.walk.rewind(),
        }
    }

    fn seek_lower(&mut self, key: &[u8], seqno: SeqNo) -> bool {
        match self {
            Self::Full(i) => i.seek_lower(key, seqno),
            Self::Volatile(i) => i.seek_lower(key, seqno),
            Self::TwoLevel(i) => i.seek_lower(key, seqno),
            Self::PastLost(i) => i.walk.seek_lower(key, seqno),
        }
    }

    fn seek_upper(&mut self, key: &[u8], seqno: SeqNo) -> bool {
        match self {
            Self::Full(i) => i.seek_upper(key, seqno),
            Self::Volatile(i) => i.seek_upper(key, seqno),
            Self::TwoLevel(i) => i.seek_upper(key, seqno),
            Self::PastLost(i) => i.walk.seek_upper(key, seqno),
        }
    }
}

impl Iterator for BlockIndexIterImpl {
    type Item = crate::Result<KeyedBlockHandle>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Full(i) => i.next(),
            Self::Volatile(i) => i.next(),
            Self::TwoLevel(i) => i.next(),
            Self::PastLost(i) => i.readable(Iterator::next),
        }
    }
}

impl DoubleEndedIterator for BlockIndexIterImpl {
    fn next_back(&mut self) -> Option<<Self as Iterator>::Item> {
        match self {
            Self::Full(i) => i.next_back(),
            Self::Volatile(i) => i.next_back(),
            Self::TwoLevel(i) => i.next_back(),
            Self::PastLost(i) => i.readable(DoubleEndedIterator::next_back),
        }
    }
}

impl BlockIndexImpl {
    /// Visits, in order, the data blocks a point read of `needle` at `seqno`
    /// may find it in, until `visit` finds it (returned) or a block ending
    /// past `needle` was visited (`None`). An index block read from the file
    /// is read through `fd`, which the lookup's other block reads share.
    ///
    /// The index blocks are read where they lie: a pinned index in the
    /// table, an unpinned one or a partition held in place in the cache. A
    /// point read so changes no count on an index block's buffer, which
    /// every reader of the table shares, and copies out no end key.
    pub(crate) fn point_read_walk<T>(
        &self,
        needle: &[u8],
        seqno: SeqNo,
        fd: &crate::table::util::LookupFd,
        visit: impl FnMut(&super::BlockHandle) -> crate::Result<Option<T>>,
    ) -> crate::Result<Option<T>> {
        Ok(self.walk(needle, seqno, &Loaded(fd), visit)?.found())
    }

    /// [`Self::point_read_walk`] over the index blocks the cache holds:
    /// `cold` when the walk needs one it does not.
    pub(crate) fn cached_walk<T>(
        &self,
        needle: &[u8],
        seqno: SeqNo,
        cold: T,
        visit: impl FnMut(&super::BlockHandle) -> crate::Result<Option<T>>,
    ) -> crate::Result<Option<T>> {
        Ok(match self.walk(needle, seqno, &Cached, visit)? {
            Walk::Lacks => Some(cold),
            walk => walk.found(),
        })
    }

    /// The walk of a point read, its unpinned index blocks taken from
    /// `blocks`.
    #[inline]
    fn walk<T>(
        &self,
        needle: &[u8],
        seqno: SeqNo,
        blocks: &impl IndexBlocks,
        mut visit: impl FnMut(&super::BlockHandle) -> crate::Result<Option<T>>,
    ) -> crate::Result<Walk<T>> {
        use self::full::{seek_index_block, walk_index_block};
        use crate::table::block::Decoder;
        use crate::table::index_block::IndexBlockParsedItem;

        Ok(match self {
            Self::Full(index) => index.point_read_walk(needle, seqno, &mut visit)?,
            Self::VolatileFull(index) => {
                let Some(block) = blocks.whole(index)? else {
                    return Ok(Walk::Lacks);
                };
                walk_index_block(
                    block.decoder()?,
                    &block.data,
                    needle,
                    seqno,
                    &index.comparator,
                    &mut visit,
                )?
            }
            Self::TwoLevel(index) => {
                let top = &index.top_level_index.inner;
                let mut partitions = Decoder::from_meta(
                    top,
                    index
                        .top_level_layout
                        .of::<KeyedBlockHandle, IndexBlockParsedItem>(top)?,
                );
                // A seek that lands nowhere leaves the decoder exhausted, so
                // the key past every partition is told by the next one alone.
                let _landed = seek_index_block(&mut partitions, needle, seqno, &index.comparator);
                // The partition the seek lands on is the only one walked. It
                // ends at the first (key, seqno) at or past the needle that the
                // snapshot sees, so it holds a block ending there: that block
                // holds the newest version the read sees, or ends past the key.
                // The walk ends in it, found or past, and no later partition
                // can hold what this one did not.
                let Some(item) = partitions.next() else {
                    return Ok(Walk::Exhausted);
                };
                let handle = super::BlockHandle::new(item.offset, item.size);
                let Some(block) = blocks.partition(index, &handle)? else {
                    return Ok(Walk::Lacks);
                };
                let walk = walk_index_block(
                    block.decoder()?,
                    &block.data,
                    needle,
                    seqno,
                    &index.comparator,
                    &mut visit,
                )?;
                debug_assert!(
                    !matches!(walk, Walk::Exhausted),
                    "a point read's walk ends in the partition its seek lands on"
                );
                walk
            }
            Self::Closed => Walk::Exhausted,
        })
    }
}

/// Where a point read's walk takes the index blocks a table does not pin.
trait IndexBlocks {
    /// The one block of an unpartitioned index; `None` when it is not at hand.
    fn whole<'i>(&self, index: &'i VolatileBlockIndex) -> crate::Result<Option<BlockRef<'i>>>;

    /// The partition of `index` at `handle`; `None` when it is not at hand.
    fn partition<'i>(
        &self,
        index: &'i TwoLevelBlockIndex,
        handle: &super::BlockHandle,
    ) -> crate::Result<Option<BlockRef<'i>>>;
}

/// From the cache, or else read from the file through this descriptor.
struct Loaded<'f>(&'f crate::table::util::LookupFd);

impl IndexBlocks for Loaded<'_> {
    #[inline]
    fn whole<'i>(&self, index: &'i VolatileBlockIndex) -> crate::Result<Option<BlockRef<'i>>> {
        index.point_read_block(self.0).map(Some)
    }

    #[inline]
    fn partition<'i>(
        &self,
        index: &'i TwoLevelBlockIndex,
        handle: &super::BlockHandle,
    ) -> crate::Result<Option<BlockRef<'i>>> {
        index.point_read_partition(handle, self.0).map(Some)
    }
}

/// From the cache alone.
struct Cached;

impl IndexBlocks for Cached {
    fn whole<'i>(&self, index: &'i VolatileBlockIndex) -> crate::Result<Option<BlockRef<'i>>> {
        let held = cached_held_block(
            index.table_id,
            &index.cache,
            &index.handle,
            super::BlockType::Index,
            #[cfg(feature = "metrics")]
            &index.metrics,
            ReadCharge::Foreground,
        )?;
        Ok(held.map(BlockRef::Held))
    }

    fn partition<'i>(
        &self,
        index: &'i TwoLevelBlockIndex,
        handle: &super::BlockHandle,
    ) -> crate::Result<Option<BlockRef<'i>>> {
        let held = cached_held_block(
            index.table_id,
            &index.cache,
            handle,
            super::BlockType::Index,
            #[cfg(feature = "metrics")]
            &index.metrics,
            ReadCharge::Foreground,
        )?;
        Ok(held.map(BlockRef::Held))
    }
}

/// The block index stores references to the positions of blocks on a file and their size
///
/// __________________
/// |                |
/// |     BLOCK0     |
/// |________________| <- 'G': 0x0
/// |                |
/// |     BLOCK1     |
/// |________________| <- 'M': 0x...
/// |                |
/// |     BLOCK2     |
/// |________________| <- 'Z': 0x...
///
/// The block information can be accessed by key.
/// Because the blocks are sorted, any entries not covered by the index (it is sparse) can be
/// found by finding the highest block that has a lower or equal end key than the searched key (by performing in-memory binary search).
/// In the diagram above, searching for 'J' yields the block starting with 'G'.
/// 'J' must be in that block, because the next block starts with 'M').
pub enum BlockIndexImpl {
    Full(FullBlockIndex),
    VolatileFull(VolatileBlockIndex),
    TwoLevel(TwoLevelBlockIndex),

    /// Sentinel used during [`Drop`] to release file handles before
    /// deleting the underlying table file. Not constructed outside `Drop`.
    #[doc(hidden)]
    Closed,
}

impl BlockIndex for BlockIndexImpl {
    fn forward_reader(&self, needle: &[u8], seqno: SeqNo) -> Option<BlockIndexIterImpl> {
        match self {
            Self::Full(index) => index
                .forward_reader(needle, seqno)
                .map(BlockIndexIterImpl::Full),
            Self::VolatileFull(index) => {
                let mut it = index.iter();

                if it.seek_lower(needle, seqno) {
                    Some(BlockIndexIterImpl::Volatile(it))
                } else {
                    None
                }
            }
            Self::TwoLevel(index) => {
                let mut it = index.iter();

                if it.seek_lower(needle, seqno) {
                    Some(BlockIndexIterImpl::TwoLevel(it))
                } else {
                    None
                }
            }
            Self::Closed => None,
        }
    }

    fn iter(&self) -> BlockIndexIterImpl {
        match self {
            Self::Full(index) => BlockIndexIterImpl::Full(index.iter()),
            Self::VolatileFull(index) => BlockIndexIterImpl::Volatile(index.iter()),
            Self::TwoLevel(index) => BlockIndexIterImpl::TwoLevel(index.iter()),
            // Closed is only used during Drop — iter() is unreachable.
            Self::Closed => unreachable!("iter() called on Closed block index"),
        }
    }
}
