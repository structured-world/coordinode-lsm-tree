// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A read of one table's blocks for a batch of keys, advanced one dependent
//! stage at a time: the filter blocks the keys are checked against, then the
//! index blocks that locate the keys that passed, and last the data blocks
//! that hold them.
//!
//! Every stage's blocks are known from what the stage before it returned,
//! before any of them is read, so a caller holding many tables' reads can ask
//! for the blocks of one stage of all of them together and read them in one
//! batch. The read never reads a block itself and never waits: it names the
//! blocks it lacks and holds the ones it is given. What it holds is what it
//! answers from, so a block the cache evicts between two stages is not read
//! twice; the blocks it decodes go into the cache as well.

use alloc::vec::Vec;
use smallvec::SmallVec;

use super::block_index::{BlockIndexImpl, iter::OwnedIndexBlockIter};
use super::filter::block::FilterBlock;
use super::planned::PlannedBlocks;
use super::probe_stats::PlanCounts;
use super::{Block, BlockHandle, BlockType, FilterSource, IndexBlock, KeyedBlockHandle, Table};
use crate::SeqNo;

/// How a table enters a staged read of a key batch.
#[expect(
    clippy::large_enum_variant,
    reason = "moved once per table into the level's read, which holds it unboxed: a box is an allocation per table"
)]
pub(crate) enum StagedStart<'t> {
    /// The table holds nothing any key of the batch can read: the batch is
    /// empty, or the table lies above the snapshot.
    Nothing,
    /// The table is read serially: every block of a Page-ECC table, its
    /// filter and index blocks too, needs the load path's own recovery. A
    /// columnar table is staged like a row table: only its data blocks are
    /// reconstructed, by the load its read hands out for them.
    Serial,
    /// The table is read in stages.
    Staged(StagedRead<'t>),
}

/// Which blocks a stage reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// The filter blocks the keys are checked against.
    Filter,
    /// The index blocks locating the keys that passed.
    Index,
    /// Planned: the data blocks and the keys in each are known.
    Done,
}

/// A staged read of one table for a key batch; see the module docs.
///
/// Its lists hold in place what one key needs: in a large tree the keys of a
/// batch rarely share a table, and each list would be an allocation per key.
pub(crate) struct StagedRead<'t> {
    table: &'t Table,
    /// The snapshot in the table's local seqno space.
    table_seqno: SeqNo,
    stage: Stage,
    /// The positions (into the key batch) still being read.
    passing: SmallVec<usize, 2>,
    /// Where the filter of each of them is, until the filters are asked.
    filters: SmallVec<FilterSource<'t>, 1>,
    /// The blocks this stage lacks, cold in the cache.
    need: SmallVec<BlockHandle, 1>,
    /// The blocks held, by their offset in the table file.
    held: SmallVec<(u64, Block), 1>,
    /// The loads of needed blocks this read leads, by offset: published as
    /// each block is supplied, given up when the read ends before that.
    leads: Vec<(u64, crate::cache::BlockLead<'t>)>,
    /// Whether this read may lead the loads of the blocks it needs: only when
    /// its driver completes the reads itself.
    lead_loads: bool,
    /// What the filters answered, counted once the plan is.
    tally: PlanCounts,
    /// Whether the table's locator is asked for the data blocks of the keys
    /// that passed, before the index.
    ask_locator: bool,
    /// The data blocks the locator named, each with the positions of the keys
    /// it named it for.
    located: PlannedBlocks,
    /// Once planned: each data block of the index and the positions of the
    /// keys in it.
    blocks: PlannedBlocks,
}

/// What a finished [`StagedRead`] plans.
pub(crate) struct StagedPlan {
    /// The snapshot in the table's local seqno space.
    pub(crate) table_seqno: SeqNo,
    /// The blocks the table's locator named, in file order. A key its block
    /// does not hold is to be looked for through the index, and counts nothing
    /// in `tally`.
    pub(crate) located: PlannedBlocks,
    /// The blocks the index names, in key order, for the other keys.
    pub(crate) blocks: PlannedBlocks,
    /// What the filters answered.
    pub(crate) tally: PlanCounts,
}

impl<'t> StagedRead<'t> {
    /// Opens the staged read of `table` for `sorted_keys` (each with its hash,
    /// sorted by the table's comparator) at the snapshot `seqno`. `lead_loads`
    /// says whether it may lead the cold loads of the blocks it needs, and
    /// `ask_locator` whether the table's locator, if it has one, names the data
    /// blocks: the index block a key would read is then not read at all.
    pub(crate) fn start(
        table: &'t Table,
        sorted_keys: &[(&[u8], u64)],
        seqno: SeqNo,
        lead_loads: bool,
        ask_locator: bool,
    ) -> StagedStart<'t> {
        if table.metadata.ecc_params.is_some() {
            return StagedStart::Serial;
        }
        if sorted_keys.is_empty() {
            return StagedStart::Nothing;
        }
        let Some(table_seqno) = seqno.checked_sub(table.global_seqno()) else {
            return StagedStart::Nothing;
        };
        if table.metadata.seqnos.0 >= table_seqno {
            return StagedStart::Nothing;
        }
        // A key below a tight-space restriction is read nowhere here, as a
        // point read reads it nowhere: its rows live in the table that
        // superseded the punched-out prefix.
        // Sized for the whole batch, which a filter of the collect would not
        // hint: it is grown key by key otherwise.
        let mut passing = SmallVec::with_capacity(sorted_keys.len());
        for (pos, (key, _)) in sorted_keys.iter().enumerate() {
            if !table.is_below_restriction(key) {
                passing.push(pos);
            }
        }
        if passing.is_empty() {
            return StagedStart::Nothing;
        }
        let mut read = Self {
            table,
            table_seqno,
            stage: Stage::Filter,
            filters: SmallVec::with_capacity(passing.len()),
            passing,
            need: SmallVec::new(),
            held: SmallVec::new(),
            leads: Vec::new(),
            lead_loads,
            tally: PlanCounts::default(),
            // The pages of a columnar table are read by a load of its own.
            ask_locator: ask_locator && !table.is_chunk_special(),
            located: PlannedBlocks::default(),
            blocks: PlannedBlocks::default(),
        };
        for at in 0..read.passing.len() {
            #[expect(
                clippy::indexing_slicing,
                reason = "`at` indexes `passing`, whose entries index `sorted_keys`, by construction"
            )]
            let (key, _) = sorted_keys[read.passing[at]];
            let filter = table.filter_source(key);
            if let FilterSource::Block(handle) = &filter {
                read.want(**handle, BlockType::Filter);
            }
            read.filters.push(filter);
        }
        StagedStart::Staged(read)
    }

    /// The blocks this stage lacks and their type; none once it has them all,
    /// when [`Self::advance`] moves the read on.
    pub(crate) fn need(&self) -> (BlockType, &[BlockHandle]) {
        let block_type = match self.stage {
            Stage::Filter => BlockType::Filter,
            Stage::Index | Stage::Done => BlockType::Index,
        };
        (block_type, &self.need)
    }

    /// Whether the read is planned: [`Self::into_plan`] has its answer.
    pub(crate) fn is_done(&self) -> bool {
        self.stage == Stage::Done
    }

    /// The decoded bytes of the blocks this read holds, which a compressed
    /// block can make far more than it was read as.
    pub(crate) fn held_bytes(&self) -> u64 {
        self.held
            .iter()
            .map(|(_, block)| block.data.len() as u64)
            .sum()
    }

    /// Holds `frame`, the on-disk bytes of the needed block at `handle`, and
    /// puts the decoded block in the cache.
    ///
    /// # Errors
    ///
    /// Propagates a decode or corruption error; the read is then to be done
    /// serially.
    pub(crate) fn supply(&mut self, handle: BlockHandle, frame: crate::Slice) -> crate::Result<()> {
        let (block_type, _) = self.need();
        let offset = *handle.offset();
        let block = self
            .table
            .decode_block_from_frame(frame, offset, block_type)?;
        self.table
            .cache
            .insert_block(self.table.global_id(), handle.offset(), block.clone());
        if let Some(at) = self.leads.iter().position(|(at, _)| *at == offset) {
            self.leads.swap_remove(at).1.publish(&block);
        }
        self.need.retain(|h| h.offset() != handle.offset());
        self.held.push((offset, block));
        Ok(())
    }

    /// Moves the read on once this stage holds every block it needs: the
    /// filters answer, the index is walked, and the next stage's blocks
    /// become what the read lacks. A stage whose blocks are all at hand is
    /// passed at once.
    ///
    /// # Errors
    ///
    /// Propagates a filter or index decode error; the read is then to be done
    /// serially.
    pub(crate) fn advance(&mut self, sorted_keys: &[(&[u8], u64)]) -> crate::Result<()> {
        debug_assert!(self.need.is_empty(), "a stage advanced before its blocks");
        loop {
            match self.stage {
                Stage::Filter => {
                    let filtered = self.check_filters(sorted_keys)?;
                    // The filters are answered: none of their blocks is read
                    // again, so none is kept beyond what the cache keeps.
                    self.held
                        .retain(|(_, block)| block.header.block_type != BlockType::Filter);
                    self.ask_locator(sorted_keys, filtered)?;
                    if self.passing.is_empty() {
                        self.stage = Stage::Done;
                        self.held.clear();
                        return Ok(());
                    }
                    self.stage = Stage::Index;
                    self.want_index(sorted_keys);
                }
                Stage::Index => {
                    if self.walk_index(sorted_keys)? {
                        // Planned: the index blocks are not walked again, and
                        // the plan holds the keys each data block reads.
                        self.stage = Stage::Done;
                        self.held.clear();
                        self.passing = SmallVec::new();
                    }
                }
                Stage::Done => return Ok(()),
            }
            if !self.need.is_empty() {
                return Ok(());
            }
        }
    }

    /// The planned data blocks, each with the positions of the keys in it,
    /// and what the filters answered.
    pub(crate) fn into_plan(self) -> StagedPlan {
        StagedPlan {
            table_seqno: self.table_seqno,
            located: self.located,
            blocks: self.blocks,
            tally: self.tally,
        }
    }

    /// Holds the needed blocks another read has cached since the stage found
    /// them missing, so the stage reads only what is still cold. Done when the
    /// stage is handed out: one deferred under the level's budget can wait
    /// while other reads fill the cache.
    pub(crate) fn take_cached(&mut self) {
        let (block_type, _) = self.need();
        let table = self.table;
        let held = &mut self.held;
        let leads = &mut self.leads;
        self.need
            .retain(|handle| match table.cached_block(handle, block_type) {
                Some(block) => {
                    let offset = *handle.offset();
                    // A load this read already leads for it hands the cached
                    // block to its waiters rather than leaving them on a read
                    // that is never issued.
                    if let Some(at) = leads.iter().position(|(led, _)| *led == offset) {
                        leads.swap_remove(at).1.publish(&block);
                    }
                    held.push((offset, block));
                    false
                }
                None => true,
            });
    }

    /// Claims the loads of the blocks this stage needs, once the stage is
    /// handed out to be read, so a point read missing one of them meanwhile
    /// waits for this read rather than reading it again. A block already led
    /// here is not claimed again.
    pub(crate) fn claim_loads(&mut self) {
        let (block_type, _) = self.need();
        for at in 0..self.need.len() {
            let Some(&handle) = self.need.get(at) else {
                continue;
            };
            let offset = *handle.offset();
            if self.leads.iter().any(|(led, _)| *led == offset) {
                continue;
            }
            if let Some(lead) = self
                .table
                .claim_batched_block(&handle, block_type, self.lead_loads)
            {
                self.leads.push((offset, lead));
            }
        }
    }

    /// Records that the stage needs the block at `handle`, unless it is held
    /// or asked for already, or the cache has it, in which case it is held.
    fn want(&mut self, handle: BlockHandle, block_type: BlockType) {
        let offset = *handle.offset();
        if self.held.iter().any(|(at, _)| *at == offset)
            || self.need.iter().any(|h| *h.offset() == offset)
        {
            return;
        }
        if let Some(block) = self.table.cached_block(&handle, block_type) {
            self.held.push((offset, block));
            return;
        }
        // Claimed only once the stage is handed out (`claim_loads`): a stage
        // the level defers would otherwise hold a load no read has started,
        // and a point read missing the block would wait on it.
        self.need.push(handle);
    }

    /// The held block at `offset`.
    fn held(&self, offset: u64) -> Option<&Block> {
        self.held
            .iter()
            .find(|(at, _)| *at == offset)
            .map(|(_, block)| block)
    }

    /// Checks every key against its filter, keeping the ones that pass, in
    /// place: the keys kept are moved down over the ones skipped, which are
    /// counted here. Returns whether a filter let the kept ones through.
    #[expect(
        clippy::indexing_slicing,
        reason = "`at` and `kept <= at` index `passing`, whose entries index `sorted_keys`, by construction"
    )]
    fn check_filters(&mut self, sorted_keys: &[(&[u8], u64)]) -> crate::Result<bool> {
        let mut filtered = false;
        let mut kept = 0;
        for (at, filter) in core::mem::take(&mut self.filters).iter().enumerate() {
            let pos = self.passing[at];
            let (_, hash) = sorted_keys[pos];
            let answer = match filter {
                FilterSource::None => Table::answer_bloom(None, hash)?,
                FilterSource::Pinned(block) => Table::answer_bloom(Some(block), hash)?,
                FilterSource::Block(handle) => {
                    let block = self.held(*handle.offset()).ok_or_else(not_held)?;
                    Table::answer_bloom(Some(FilterBlock::view(block)), hash)?
                }
                FilterSource::PastPartitions => super::BloomResult::PastPartitions,
            };
            if answer.should_skip() {
                Table::tally_bloom(&mut self.tally, &answer);
            } else {
                filtered |= answer.has_filter();
                // `kept <= at`: the slot is one already checked.
                self.passing[kept] = pos;
                kept += 1;
            }
        }
        self.passing.truncate(kept);
        Ok(filtered)
    }

    /// Plans the data blocks the table's locator names for the passing keys,
    /// and leaves passing the ones it names none for, counted as let through
    /// if a filter answered (`filtered`).
    #[expect(
        clippy::indexing_slicing,
        reason = "`passing` indexes `sorted_keys`, by construction"
    )]
    fn ask_locator(&mut self, sorted_keys: &[(&[u8], u64)], filtered: bool) -> crate::Result<()> {
        if self.ask_locator
            && !self.passing.is_empty()
            && let Some(locator) = &self.table.locator_index
        {
            let locator = locator.probes()?;
            // Every key's memory is asked for before any of it is read.
            let aimed: SmallVec<_, 1> = self
                .passing
                .iter()
                .map(|&pos| locator.aim(sorted_keys[pos].1))
                .collect();
            let mut located: SmallVec<(BlockHandle, usize), 1> =
                SmallVec::with_capacity(aimed.len());
            let mut kept = 0;
            for (at, aimed) in aimed.iter().enumerate() {
                let pos = self.passing[at];
                if let Some((handle, _)) = locator.locate(aimed)? {
                    located.push((*handle, pos));
                } else {
                    // `kept <= at`: the slot is one already asked about.
                    self.passing[kept] = pos;
                    kept += 1;
                }
            }
            self.passing.truncate(kept);
            // A locator names any block for a key the table does not hold, so
            // the keys of one block need not be neighbours.
            located.sort_unstable_by_key(|&(handle, pos)| (*handle.offset(), pos));
            for of_block in located.chunk_by(|(a, _), (b, _)| a.offset() == b.offset()) {
                for &(_, pos) in of_block {
                    self.located.push_key(pos);
                }
                self.located.end_block(of_block[0].0);
            }
        }
        if filtered {
            self.tally.probes.probes += self.passing.len() as u64;
        }
        Ok(())
    }

    /// Asks for the index blocks that locate the passing keys.
    fn want_index(&mut self, sorted_keys: &[(&[u8], u64)]) {
        let table = self.table;
        match &*table.block_index {
            BlockIndexImpl::VolatileFull(index) => {
                self.want(index.handle, BlockType::Index);
            }
            BlockIndexImpl::TwoLevel(index) => {
                let comparator = table.comparator.clone();
                for at in 0..self.passing.len() {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "`at` indexes `passing`, whose entries index `sorted_keys`, by construction"
                    )]
                    let (key, _) = sorted_keys[self.passing[at]];
                    // Only asks ahead: an entry that does not decode is the
                    // error of the walk, which seeks this key too.
                    let partition = OwnedIndexBlockIter::from_block_with_bounds(
                        index.top_level_index.clone(),
                        comparator.clone(),
                        Some((key, self.table_seqno)),
                        None,
                    )
                    .ok()
                    .flatten()
                    .and_then(|mut it| it.next()?.ok());
                    if let Some(partition) = partition {
                        self.want(*partition.as_ref(), BlockType::Index);
                    }
                }
            }
            BlockIndexImpl::Full(_) | BlockIndexImpl::Closed => {}
        }
    }

    /// Walks the index over the passing keys, planning the data blocks: it is
    /// sought at each key that lies past the entry before it, so a sparse
    /// batch over a large table reads and decodes only the entries and
    /// partitions its keys fall in, and it steps to the next entry only where
    /// a key equal to an entry's end may continue into it. `Ok(false)` when
    /// the walk reached an index partition not yet held, which is then what
    /// the read lacks.
    fn walk_index(&mut self, sorted_keys: &[(&[u8], u64)]) -> crate::Result<bool> {
        // A partition the cache has is held at once and the walk starts over,
        // in this loop rather than by recursion, however many cached
        // partitions the keys cross.
        loop {
            match self.walk_index_once(sorted_keys)? {
                Walk::Planned => return Ok(true),
                Walk::Lacks => return Ok(false),
                Walk::Again => {}
            }
        }
    }

    /// One walk of the index for [`Self::walk_index`].
    fn walk_index_once(&mut self, sorted_keys: &[(&[u8], u64)]) -> crate::Result<Walk> {
        let Some(&first) = self.passing.first() else {
            return Ok(Walk::Planned);
        };
        let Some(&(first_key, _)) = sorted_keys.get(first) else {
            return Ok(Walk::Planned);
        };
        let seqno = self.table_seqno;
        let comparator = self.table.comparator.clone();
        let mut plan = DataPlan::new(&self.passing);
        let mut lacks: Option<BlockHandle> = None;

        match &*self.table.block_index {
            BlockIndexImpl::Full(index) => {
                let mut walk = index.forward_reader(first_key, seqno);
                while let Some(handle) = walk.as_mut().and_then(Iterator::next) {
                    let handle = handle?;
                    if !plan.feed(&handle, sorted_keys, self.table) {
                        break;
                    }
                    if let Some(key) = plan.seek_past(&handle, sorted_keys, self.table) {
                        walk = index.forward_reader(key, seqno);
                    }
                }
            }
            BlockIndexImpl::VolatileFull(index) => {
                let block = IndexBlock::new(
                    self.held(*index.handle.offset())
                        .ok_or_else(not_held)?
                        .clone(),
                );
                let open = |key: &[u8]| {
                    OwnedIndexBlockIter::from_block_with_bounds(
                        block.clone(),
                        comparator.clone(),
                        Some((key, seqno)),
                        None,
                    )
                };
                let mut walk = open(first_key)?;
                while let Some(handle) = walk.as_mut().and_then(Iterator::next) {
                    let handle = handle?;
                    if !plan.feed(&handle, sorted_keys, self.table) {
                        break;
                    }
                    if let Some(key) = plan.seek_past(&handle, sorted_keys, self.table) {
                        walk = open(key)?;
                    }
                }
            }
            BlockIndexImpl::TwoLevel(index) => {
                let held = &self.held;
                let partition_of = |handle: &KeyedBlockHandle| {
                    let handle = *handle.as_ref();
                    held.iter()
                        .find(|(at, _)| *at == *handle.offset())
                        .map(|(_, block)| IndexBlock::new(block.clone()))
                        .ok_or(handle)
                };
                // The top-level entries from the partition being walked on,
                // and the entries of that partition.
                let mut partitions: Option<OwnedIndexBlockIter> = None;
                let mut entries: Option<OwnedIndexBlockIter> = None;
                let mut seek: Option<&[u8]> = Some(first_key);
                'walk: loop {
                    if let Some(key) = seek.take() {
                        let bound = Some((key, seqno));
                        partitions = OwnedIndexBlockIter::from_block_with_bounds(
                            index.top_level_index.clone(),
                            comparator.clone(),
                            bound,
                            None,
                        )?;
                        let Some(partition) = partitions.as_mut().and_then(Iterator::next) else {
                            break;
                        };
                        match partition_of(&partition?) {
                            Ok(block) => {
                                entries = OwnedIndexBlockIter::from_block_with_bounds(
                                    block,
                                    comparator.clone(),
                                    bound,
                                    None,
                                )?;
                            }
                            Err(handle) => {
                                lacks = Some(handle);
                                break;
                            }
                        }
                    }
                    let handle = loop {
                        if let Some(handle) = entries.as_mut().and_then(Iterator::next) {
                            break handle?;
                        }
                        // The partition is walked: its next one continues it.
                        let Some(partition) = partitions.as_mut().and_then(Iterator::next) else {
                            break 'walk;
                        };
                        match partition_of(&partition?) {
                            Ok(block) => {
                                entries = OwnedIndexBlockIter::from_block_with_bounds(
                                    block,
                                    comparator.clone(),
                                    None,
                                    None,
                                )?;
                            }
                            Err(handle) => {
                                lacks = Some(handle);
                                break 'walk;
                            }
                        }
                    };
                    if !plan.feed(&handle, sorted_keys, self.table) {
                        break;
                    }
                    seek = plan.seek_past(&handle, sorted_keys, self.table);
                }
            }
            BlockIndexImpl::Closed => {}
        }

        if let Some(handle) = lacks {
            self.want(handle, BlockType::Index);
            // The cache had it and it is held now: walk again.
            return Ok(if self.need.is_empty() {
                Walk::Again
            } else {
                Walk::Lacks
            });
        }
        let blockless = plan.blockless();
        self.table
            .tally_blockless(&mut self.tally, self.table_seqno, blockless);
        self.blocks = plan.blocks;
        Ok(Walk::Planned)
    }
}

/// How one walk of the index ended.
enum Walk {
    /// The data blocks are planned.
    Planned,
    /// An index partition is to be read.
    Lacks,
    /// An index partition the cache held was taken: the walk starts over.
    Again,
}

/// The error of a stage that advanced without a block it needs, built only
/// when it is returned: one built eagerly would be dropped on every key that
/// finds its block.
#[cold]
fn not_held() -> crate::Error {
    crate::Error::InvalidHeader("staged read: a stage advanced without a block it needs")
}

/// The data blocks a walk of the index plans for the passing keys, with the
/// same boundary rule as the serial planner: a key equal to a block's end key
/// is listed in that block and the next, since a version of it may continue
/// across the boundary.
struct DataPlan<'p> {
    passing: &'p [usize],
    /// The next passing key to place.
    p: usize,
    blocks: PlannedBlocks,
}

impl<'p> DataPlan<'p> {
    fn new(passing: &'p [usize]) -> Self {
        Self {
            passing,
            p: 0,
            blocks: PlannedBlocks::default(),
        }
    }

    /// Where the walk continues after `handle`: the next passing key to place
    /// when it lies past `handle`'s end, so the index is sought there instead
    /// of walked entry by entry; `None` to take the entry after `handle`,
    /// which a key equal to its end continues into.
    fn seek_past<'k>(
        &self,
        handle: &KeyedBlockHandle,
        sorted_keys: &[(&'k [u8], u64)],
        table: &Table,
    ) -> Option<&'k [u8]> {
        let &pos = self.passing.get(self.p)?;
        let &(key, _) = sorted_keys.get(pos)?;
        (table.comparator.compare(key, handle.end_key()) == core::cmp::Ordering::Greater)
            .then_some(key)
    }

    /// Places the keys the index entry `handle` covers; `false` once every
    /// passing key is placed and the walk can stop.
    fn feed(
        &mut self,
        handle: &KeyedBlockHandle,
        sorted_keys: &[(&[u8], u64)],
        table: &Table,
    ) -> bool {
        let Some(&first) = self.passing.get(self.p) else {
            return false;
        };
        let Some(&(first_key, _)) = sorted_keys.get(first) else {
            return false;
        };
        let end_key = handle.end_key();
        if table.comparator.compare(first_key, end_key) == core::cmp::Ordering::Greater {
            return true;
        }
        while let Some(&pos) = self.passing.get(self.p) {
            let Some(&(key, _)) = sorted_keys.get(pos) else {
                break;
            };
            match table.comparator.compare(key, end_key) {
                core::cmp::Ordering::Greater => break,
                core::cmp::Ordering::Less => {
                    self.blocks.push_key(pos);
                    self.p += 1;
                }
                core::cmp::Ordering::Equal => {
                    self.blocks.push_key(pos);
                    break;
                }
            }
        }
        self.blocks.end_block(*handle.as_ref());
        self.p < self.passing.len()
    }

    /// The passing keys past the last block, none of which a block holds; a
    /// key equal to the last block's end key is listed in it and not counted.
    fn blockless(&self) -> usize {
        let listed = self.blocks.last_keys();
        self.passing
            .iter()
            .skip(self.p)
            .filter(|pos| !listed.is_some_and(|keys| keys.contains(pos)))
            .count()
    }
}

#[cfg(test)]
mod tests;
