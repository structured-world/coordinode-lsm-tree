// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The point read of tables that waits for nothing: it answers from the blocks
//! and rows the cache holds, where they lie, and says so when one is missing.
//! A block the system holds in memory it reads itself, if it may: there is no
//! wait to overlap with others. A batch asks it first, so only the keys that
//! need the device pay for the stages that overlap their reads.
//!
//! The keys of a batch are answered a group at a time, every step taken for
//! the whole group before the next one: the filter, the row cache, the
//! locator, the data blocks. Each step first asks the processor for the memory
//! all of its keys need and then uses it, so the cache misses of a group
//! overlap where those of single reads follow one another, and a block several
//! neighbouring keys need is looked up in the cache once.
//!
//! A group takes the keys as they come, whatever tables of the run they fall
//! in: in a large tree the keys of a batch rarely share a table, and a group
//! of one table's keys would be one key.

use super::data_block::{DataBlock, DataBlockParsedItem, value_of};
use super::filter::block::{FilterBlock, FilterProbes};
use super::filter::ribbon::burr::wire::AimedHash;
use super::locator::{LentLocated, LocatorProbes};
use super::probe_stats::{PlanCounts, ProbeCounts};
use super::util::{BlockRef, LookupFd, ReadCharge, admit_cached_block, cached_held_block};
use super::{Block, BlockHandle, BlockType, FilterSource, Table, apply_global_seqno};
use crate::cache::{AimedBlock, AimedRow};
use crate::fs::FsFile;
use crate::value::KeyVersion;
use crate::{InternalValue, SeqNo, TableId};
use alloc::sync::Arc;
use arrayvec::ArrayVec;

/// The most keys answered together.
///
/// A group should ask for no less memory at once than a core fetches at once:
/// today's cores have 10 to about 28 line fill buffers, and the leanest step
/// asks for one line per key. It should ask for no more than the first-level
/// cache keeps until it is used: the widest step asks for four lines per key,
/// so 32 keys take 8 KiB of the 32 KiB the smallest of those caches has.
pub(crate) const GROUP: usize = 32;

/// One thing per key of a group, held in place.
///
/// Filled where it lies and never returned or collected: a move copies the
/// room of all [`GROUP`] keys, however few there are.
type PerKey<T> = ArrayVec<T, GROUP>;

/// The reads a batch makes, in one level, of blocks the cache lacks and the
/// system holds in memory. The first block it does not hold ends them: where
/// one is on the device the others mostly are, and each would cost a call.
pub(crate) struct MemoryReads {
    on: bool,
    /// How many keys the level is asked for.
    keys: usize,
    /// What the blocks read may still add to the cache: half of it at first,
    /// weighed decoded, so a batch does not replace all it holds.
    room: Option<u64>,
    /// The file of the table last read.
    file: Option<(TableId, Arc<dyn FsFile>)>,
    held: crate::held_reads::HeldReads,
}

/// The blocks last read for the keys of a run, for the next of them: the keys
/// follow in order, from group to group too, so those that need the same block
/// are answered from one read of it whether the cache keeps it or not. One for
/// every run: between two groups of one run come those of the others.
#[derive(Default)]
pub(crate) struct LastReads {
    /// The filter block the last group ended with.
    filter: LastRead,
    /// The data block a locator named the last group ended with.
    located: LastRead,
    /// The data block last read for the index.
    indexed: LastRead,
}

/// A block read, with its table and offset.
#[derive(Default)]
struct LastRead(Option<(TableId, u64, BlockRef<'static>)>);

impl LastRead {
    /// The block, if it is the one at `handle` of `table`.
    #[inline]
    fn get(&self, table: TableId, handle: &BlockHandle) -> Option<&BlockRef<'static>> {
        match &self.0 {
            Some((of, offset, block)) if *of == table && *offset == *handle.offset() => Some(block),
            _ => None,
        }
    }

    /// Takes the block out, if it is the one at `handle` of `table`.
    #[inline]
    fn take(&mut self, table: TableId, handle: &BlockHandle) -> Option<BlockRef<'static>> {
        self.get(table, handle)?;
        self.0.take().map(|(_, _, block)| block)
    }

    /// Keeps `held`, the block at `handle` of `table`, if it was read: the
    /// cache keeps one it lends.
    #[inline]
    fn keep(&mut self, table: TableId, handle: &BlockHandle, held: Option<BlockRef<'_>>) {
        if let Some(BlockRef::Read(block)) = held {
            self.0 = Some((table, *handle.offset(), BlockRef::Read(block)));
        }
    }
}

/// The most keys of a level whose blocks are read one by one where a queue
/// would send the reads of all of them to the system in one call.
///
/// A read of its own costs its call, and the stages cost much the same however
/// few reads they send together, so the two meet where the calls saved pay for
/// the stages: at the cost of the stages over the cost of a call.
///
/// Measured on blocks of 4 KiB the page cache holds, both ways in turn on one
/// host: one by one a batch takes 4.5 us less at 3 keys, as long at 14, 5 us
/// more at 24 and 92 us more at 100. Between 10 and 24 keys the two are within
/// 5% of each other, so a machine where they meet elsewhere loses little.
pub(crate) const KEYS_BEFORE_ONE_CALL: usize = 14;

impl MemoryReads {
    /// Those of one level asked for `keys` keys, none if not `on`.
    pub(crate) fn of_level(on: bool, keys: usize) -> Self {
        Self {
            on,
            keys,
            room: None,
            file: None,
            held: crate::held_reads::HeldReads::default(),
        }
    }
}

/// What a table answers without waiting for a key it may hold a version of
/// that the snapshot sees.
pub(crate) enum AtHand {
    /// The newest version the snapshot sees.
    Found(KeyVersion),
    /// Not to be told without a read, or not here: the blocks of a Page-ECC or
    /// columnar table, and those with per-entry checksums, have load paths of
    /// their own.
    Cold,
    /// The locator or the cached index names this data block, which is to be
    /// read. It holds the key's newest version if the table holds the key; a
    /// key not found in it is to be looked for through the index.
    Located(BlockHandle),
}

/// A table and its position in the run it is of.
#[derive(Clone, Copy)]
pub(crate) struct Place<'a> {
    pub(crate) table: &'a Table,
    pub(crate) pos: usize,
}

/// A key to look up.
pub(crate) struct Asked<'a, 'k> {
    /// Its position in the group, below [`GROUP`].
    pub(crate) at: usize,
    pub(crate) key: &'k [u8],
    /// Its filter hash.
    pub(crate) hash: u64,
    /// The one table that may hold it.
    pub(crate) place: Place<'a>,
}

/// One of the tables the keys of a group fall in, and what is worked out once
/// for all of its keys there.
struct Part<'a> {
    place: Place<'a>,
    tells: Tells,
    /// The snapshot in the table's own seqnos.
    seqno: SeqNo,
    /// Its filter, if that is pinned whole.
    filter: Option<GroupFilter<'a>>,
    locator: Locator<'a>,
    /// The keys told, by what each counts.
    counted: Counted,
}

/// The keys of a group one table told, by what each of them counts: a bit per
/// key, at its position in the group, so a key can be left out later.
#[derive(Clone, Copy, Default)]
pub(crate) struct Counted {
    /// Ruled out by the filter.
    skipped: u32,
    /// Past the last partition of the filter.
    past_partitions: u32,
    /// Looked for past the filter.
    read: u32,
    /// Of those read, the ones a filter let through and no block holds.
    blockless: u32,
    /// Whether the keys read were asked of a filter.
    has_filter: bool,
    /// Whether the snapshot sees every version of the table, so one it does
    /// not find is not there.
    sees_all: bool,
}

impl Counted {
    /// What the keys but those of `left_out` count.
    pub(crate) const fn plan(&self, left_out: u32) -> PlanCounts {
        const fn keys(told: u32, left_out: u32) -> usize {
            // Most are empty or, in a tree of many tables, of one key, and
            // counting bits takes a dozen instructions where the processor is
            // not known to do it.
            let told = told & !left_out;
            if told == 0 {
                0
            } else if told.is_power_of_two() {
                1
            } else {
                told.count_ones() as usize
            }
        }
        let skipped = keys(self.skipped, left_out);
        let read = keys(self.read, left_out);
        let blockless = keys(self.blockless, left_out);
        let ruled_out = skipped + keys(self.past_partitions, left_out);
        PlanCounts {
            probes: ProbeCounts {
                probes: (skipped + if self.has_filter { read } else { 0 }) as u64,
                negatives: (skipped + if self.sees_all { blockless } else { 0 }) as u64,
            },
            filter_queries: ruled_out + blockless,
            filter_skips: ruled_out,
            point_reads: read,
        }
    }
}

/// What a table can tell of any key at the snapshot.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tells {
    /// The snapshot predates the table, so every key is absent.
    Absent,
    /// Its blocks have load paths of their own, so every key is cold.
    Cold,
    /// What its cached blocks say.
    Blocks,
}

/// A table's locator, taken apart when the first of its keys passes the filter.
enum Locator<'a> {
    NotAsked,
    None,
    Probes(LocatorProbes<'a>),
    Unreadable,
}

impl<'a> Part<'a> {
    fn of(place: Place<'a>, snapshot: SeqNo) -> Self {
        let table = place.table;
        let (tells, seqno) = match snapshot.checked_sub(table.global_seqno()) {
            Some(seqno) if table.metadata.seqnos.0 < seqno => {
                if table.metadata.kv_checksum_algo.is_some() || table.is_chunk_special() {
                    (Tells::Cold, seqno)
                } else {
                    (Tells::Blocks, seqno)
                }
            }
            _ => (Tells::Absent, 0),
        };
        Self {
            place,
            tells,
            seqno,
            filter: None,
            locator: Locator::NotAsked,
            counted: Counted {
                has_filter: true,
                sees_all: seqno > table.metadata.seqnos.1,
                ..Counted::default()
            },
        }
    }

    /// Where the locator keeps `hash`, asked of the processor; `None` without
    /// a locator that can be read.
    fn aim_locator(&mut self, hash: u64) -> Option<AimedHash> {
        if matches!(self.locator, Locator::NotAsked) {
            self.locator = match &self.place.table.locator_index {
                None => Locator::None,
                Some(locator) => match locator.probes() {
                    Ok(probes) => Locator::Probes(probes),
                    Err(error) => {
                        not_answered(&error);
                        Locator::Unreadable
                    }
                },
            };
        }
        match &self.locator {
            Locator::Probes(probes) => Some(probes.aim(hash)),
            _ => None,
        }
    }
}

/// A key of the group still to be told.
struct Wanted<'a, 'k> {
    at: usize,
    key: &'k [u8],
    hash: u64,
    /// Its table, among the group's.
    part: usize,
    filter: Filter<'a>,
    /// Where the step at hand looks it up: in the filter, then the locator.
    aimed: Option<AimedHash>,
    /// Its place in the row cache, if its row goes through that, and whether
    /// the cache held one.
    row: Option<AimedRow<'a>>,
    row_held: bool,
    /// Whether the row gate simulates the read.
    sampled: bool,
    /// The data block the locator names, among the group's, and its slot.
    located: Option<(usize, Option<(u64, bool)>)>,
}

/// Where the filter of a key is.
#[derive(Clone, Copy)]
enum Filter<'a> {
    /// The table has none it can consult.
    None,
    /// Pinned, in the key's [`Part`].
    Pinned,
    /// In the block at this handle, asked of the processor and not yet read.
    Named(&'a BlockHandle),
    /// In this one of the group's filter blocks.
    Block(usize),
}

/// One block of the cache for the consecutive keys that need it.
struct SharedBlock<'a> {
    part: usize,
    handle: BlockHandle,
    lookup: AimedBlock<'a>,
    /// The block, once the cache was found to hold it or it was read.
    held: Option<BlockRef<'a>>,
}

/// A failure of a cached block, which the read that goes on reports.
fn not_answered(error: &crate::Error) {
    log::debug!("a cached block did not answer, its key is read: {error}");
}

/// What a filter block can say of its keys.
enum GroupFilter<'a> {
    /// Its filter answers.
    Probes(FilterProbes<'a>),
    /// No filter is installed in it, so it lets every key through.
    LetsAllThrough,
    /// It is not cached or does not parse.
    Unreadable,
}

impl<'a> GroupFilter<'a> {
    fn of(block: &'a FilterBlock) -> Self {
        match block.probes() {
            Ok(Some(probes)) => Self::Probes(probes),
            Ok(None) => Self::LetsAllThrough,
            Err(error) => {
                not_answered(&error);
                Self::Unreadable
            }
        }
    }

    /// Where the filter keeps `hash`, asked of the processor.
    fn aim(&self, hash: u64) -> Option<AimedHash> {
        match self {
            Self::Probes(probes) => Some(probes.aim(hash)),
            Self::LetsAllThrough | Self::Unreadable => None,
        }
    }
}

/// Gives a key of table `part` the block at `handle`: the last of `blocks` if
/// it is that one, otherwise a new one after it, aimed at in the cache. Returns
/// its position.
///
/// The caller has every block [ask](AimedBlock::ask) for its entry once all of
/// the group's are aimed at: asked here, each would wait for the memory aiming
/// at it has only just asked for.
#[inline]
fn share_block<'a>(
    blocks: &mut PerKey<SharedBlock<'a>>,
    table: &'a Table,
    part: usize,
    handle: BlockHandle,
) -> usize {
    let shared = blocks
        .last()
        .is_some_and(|last| last.part == part && last.handle.offset() == handle.offset());
    if !shared {
        let lookup = table.cache.aim_block(table.global_id(), handle.offset());
        blocks.push(SharedBlock {
            part,
            handle,
            lookup,
            held: None,
        });
    }
    blocks.len() - 1
}

impl<'a> SharedBlock<'a> {
    /// Holds the block, if the cache holds it and it is one of `block_type`.
    #[cfg_attr(
        not(feature = "metrics"),
        expect(unused_variables, reason = "the metrics count the table's loads")
    )]
    #[inline]
    fn hold(&mut self, table: &Table, block_type: BlockType) -> Option<&BlockRef<'a>> {
        let held = self.lookup.held().filter(|held| {
            admit_cached_block(
                held,
                block_type,
                #[cfg(feature = "metrics")]
                &table.metrics,
                ReadCharge::Foreground,
            )
            .inspect_err(not_answered)
            .is_ok()
        });
        self.held = held.map(BlockRef::Held);
        self.held.as_ref()
    }
}

/// Leaves in `keys` those `wanted` still wants, in their order.
#[inline]
#[expect(
    clippy::indexing_slicing,
    reason = "positions below the length, and none past the one looked at"
)]
fn keep<T>(keys: &mut PerKey<T>, mut wanted: impl FnMut(&mut T) -> bool) {
    let all = keys.as_mut_slice();
    let mut kept = 0;
    for at in 0..all.len() {
        if wanted(&mut all[at]) {
            if kept != at {
                all.swap(kept, at);
            }
            kept += 1;
        }
    }
    keys.truncate(kept);
}

/// Point-reads up to [`GROUP`] keys as [`Table::get`] does, reading nothing
/// from the files but what `reads` may: `asked` names them, in key order, each
/// with the table that may hold it. Every key but the absent ones is handed to `tell` once, with
/// its position and its table, in no order. `last` goes from group to group of
/// one run.
///
/// `counted` is given each table with the keys it told and what they count. A
/// key told [`AtHand::Cold`] or [`AtHand::Located`] is not among them: it is
/// read, and counted, elsewhere.
///
/// A block that fails to decode is told cold too, so the read that goes on
/// reports it.
pub(crate) fn get_group_at_hand<'a, 'k>(
    asked: impl Iterator<Item = Asked<'a, 'k>>,
    snapshot: SeqNo,
    reads: &mut MemoryReads,
    last: &mut LastReads,
    tell: impl FnMut(usize, Place<'a>, AtHand),
    mut counted: impl FnMut(&'a Table, Counted),
) {
    let mut parts: PerKey<Part<'a>> = PerKey::new();
    answer_group(asked, snapshot, reads, last, &mut parts, tell);
    for part in &parts {
        counted(part.place.table, part.counted);
    }
}

/// [`get_group_at_hand`], leaving in `parts` the tables and the keys they told.
#[expect(
    clippy::indexing_slicing,
    reason = "a key's table and blocks are positions among the group's"
)]
fn answer_group<'a, 'k>(
    asked: impl Iterator<Item = Asked<'a, 'k>>,
    snapshot: SeqNo,
    reads: &mut MemoryReads,
    last: &mut LastReads,
    parts: &mut PerKey<Part<'a>>,
    mut tell: impl FnMut(usize, Place<'a>, AtHand),
) {
    let mut keys: PerKey<Wanted<'a, 'k>> = PerKey::new();
    // Whether a filter is in a block to be looked up.
    let mut named = false;
    for asked in asked {
        let table = asked.place.table;
        let same = parts
            .last()
            .is_some_and(|last| core::ptr::eq(last.place.table, table));
        if !same {
            parts.push(Part::of(asked.place, snapshot));
        }
        let at_part = parts.len() - 1;
        let part = &mut parts[at_part];
        if part.tells == Tells::Absent || table.is_below_restriction(asked.key) {
            continue;
        }
        if part.tells == Tells::Cold {
            tell(asked.at, asked.place, AtHand::Cold);
            continue;
        }
        let (filter, aimed) = if let Some(filter) = &part.filter {
            (Filter::Pinned, filter.aim(asked.hash))
        } else {
            match table.filter_source(asked.key) {
                FilterSource::None => {
                    part.counted.has_filter = false;
                    (Filter::None, None)
                }
                FilterSource::Pinned(block) => {
                    let filter = part.filter.insert(GroupFilter::of(block));
                    (Filter::Pinned, filter.aim(asked.hash))
                }
                FilterSource::PastPartitions => {
                    part.counted.past_partitions |= 1 << asked.at;
                    continue;
                }
                FilterSource::Block(handle) => {
                    crate::prefetch::prefetch_value(handle);
                    named = true;
                    (Filter::Named(handle), None)
                }
            }
        };
        keys.push(Wanted {
            at: asked.at,
            key: asked.key,
            hash: asked.hash,
            part: at_part,
            filter,
            aimed,
            row: None,
            row_held: false,
            sampled: false,
            located: None,
        });
    }

    if named {
        let mut filter_blocks: PerKey<SharedBlock<'a>> = PerKey::new();
        for key in &mut keys {
            if let Filter::Named(handle) = key.filter {
                let table = parts[key.part].place.table;
                key.filter =
                    Filter::Block(share_block(&mut filter_blocks, table, key.part, *handle));
            }
        }
        for block in &filter_blocks {
            block.lookup.ask();
        }
        for block in &mut filter_blocks {
            let table = parts[block.part].place.table;
            if let Some(held) = block.hold(table, BlockType::Filter) {
                // The header of the filter, which parsing it reads.
                crate::prefetch::prefetch_read(held.data.as_ptr());
            }
        }
        for block in filter_blocks
            .iter_mut()
            .filter(|block| block.held.is_none())
        {
            let table = parts[block.part].place.table;
            block.held = last.filter.take(table.id(), &block.handle).or_else(|| {
                table
                    .block_in_memory(&block.handle, BlockType::Filter, reads)
                    .map(BlockRef::Read)
            });
        }
        let mut filters: PerKey<GroupFilter<'_>> = PerKey::new();
        for block in &filter_blocks {
            filters.push(match &block.held {
                Some(held) => GroupFilter::of(FilterBlock::view(held)),
                None => GroupFilter::Unreadable,
            });
        }
        for key in &mut keys {
            if let Filter::Block(block) = key.filter {
                key.aimed = filters[block].aim(key.hash);
            }
        }
        filter_group(&mut keys, parts, &filters, &mut tell);
        drop(filters);
        if let Some(block) = filter_blocks.last_mut() {
            let table = parts[block.part].place.table;
            last.filter
                .keep(table.id(), &block.handle, block.held.take());
        }
    } else {
        filter_group(&mut keys, parts, &[], &mut tell);
    }

    if keys.iter().any(|key| key.row.is_some()) {
        rows_of_group(&mut keys, parts, &mut tell);
    }
    if !keys.is_empty() {
        search_group(&mut keys, parts, reads, last, &mut tell);
    }
}

/// Leaves in `keys` those their filters let through, each aimed at in the row
/// cache or, if its row does not go through that, in the locator. Counts the
/// ones a filter rules out, and tells cold those whose filter cannot be read;
/// `filters` are the filters of the group's filter blocks.
#[expect(
    clippy::indexing_slicing,
    reason = "a key's table and filter block are positions among the group's"
)]
fn filter_group<'a>(
    keys: &mut PerKey<Wanted<'a, '_>>,
    parts: &mut PerKey<Part<'a>>,
    filters: &[GroupFilter<'_>],
    tell: &mut impl FnMut(usize, Place<'a>, AtHand),
) {
    let parts = parts.as_mut_slice();
    keep(keys, |key| {
        let part = &mut parts[key.part];
        let answer = match key.filter {
            Filter::None => Ok(true),
            // Every named block was looked up: the key is read if one was not,
            // as a table whose filter is in blocks has none pinned.
            Filter::Pinned | Filter::Named(_) => part
                .filter
                .as_ref()
                .map_or(Err(()), |filter| lets_through(filter, key.aimed.as_ref())),
            Filter::Block(block) => lets_through(&filters[block], key.aimed.as_ref()),
        };
        match answer {
            Ok(true) => {}
            Ok(false) => {
                part.counted.skipped |= 1 << key.at;
                return false;
            }
            Err(()) => {
                tell(key.at, part.place, AtHand::Cold);
                return false;
            }
        }
        let table = part.place.table;
        if table.cache.row_cache_enabled() {
            // Under the same gate as a single read.
            let (admitted, sampled, _) = table.row_read(key.hash, part.seqno);
            key.sampled = sampled;
            if admitted {
                key.row = Some(table.cache.aim_row(table.global_id(), key.hash));
                return true;
            }
        }
        key.aimed = part.aim_locator(key.hash);
        true
    });
}

/// Whether `filter` lets a key through, `Err` if it cannot say.
#[inline]
fn lets_through(filter: &GroupFilter<'_>, aimed: Option<&AimedHash>) -> Result<bool, ()> {
    match (filter, aimed) {
        (GroupFilter::Probes(probes), Some(aimed)) => {
            probes.contains(aimed).map_err(|error| not_answered(&error))
        }
        (GroupFilter::LetsAllThrough, _) => Ok(true),
        _ => Err(()),
    }
}

/// Tells the keys whose rows the row cache holds, and leaves the others in
/// `keys`, aimed at in the locator.
#[expect(
    clippy::indexing_slicing,
    reason = "a key's table is a position among the group's"
)]
fn rows_of_group<'a>(
    keys: &mut PerKey<Wanted<'a, '_>>,
    parts: &mut PerKey<Part<'a>>,
    tell: &mut impl FnMut(usize, Place<'a>, AtHand),
) {
    let parts = parts.as_mut_slice();
    for row in keys.iter().filter_map(|key| key.row.as_ref()) {
        row.ask();
    }
    keep(keys, |key| {
        let Some(lookup) = &key.row else {
            return true;
        };
        let part = &mut parts[key.part];
        if let Some(mut row) = lookup.get(key.key) {
            if !key.sampled && row.seqno < part.seqno {
                part.counted.read |= 1 << key.at;
                row.seqno = apply_global_seqno(row.seqno, part.place.table.global_seqno());
                tell(key.at, part.place, AtHand::Found(row));
                return false;
            }
            key.row_held = true;
        }
        key.aimed = part.aim_locator(key.hash);
        true
    });
}

/// Tells the keys of `keys` from their tables' data blocks: the ones the
/// locators name, then those the indexes do.
#[expect(
    clippy::indexing_slicing,
    reason = "a key's table and data block are positions among the group's"
)]
fn search_group<'a>(
    keys: &mut PerKey<Wanted<'a, '_>>,
    parts: &mut PerKey<Part<'a>>,
    reads: &mut MemoryReads,
    last: &mut LastReads,
    tell: &mut impl FnMut(usize, Place<'a>, AtHand),
) {
    let parts = parts.as_mut_slice();
    // What the locators name for the keys left, asked of the processor.
    let mut named: PerKey<Option<LentLocated<'a>>> = PerKey::new();
    keep(keys, |key| {
        let part = &parts[key.part];
        let located = match (&part.locator, &key.aimed) {
            (Locator::Probes(probes), Some(aimed)) => probes.locate(aimed),
            (Locator::Unreadable, _) => {
                tell(key.at, part.place, AtHand::Cold);
                return false;
            }
            _ => Ok(None),
        };
        match located {
            Ok(located) => {
                named.push(located);
                true
            }
            Err(error) => {
                not_answered(&error);
                tell(key.at, part.place, AtHand::Cold);
                false
            }
        }
    });
    let mut blocks: PerKey<SharedBlock<'a>> = PerKey::new();
    for (key, named) in keys.iter_mut().zip(&named) {
        key.located = named.map(|(handle, hint)| {
            let table = parts[key.part].place.table;
            (share_block(&mut blocks, table, key.part, *handle), hint)
        });
    }
    for block in &blocks {
        block.lookup.ask();
    }
    for block in &mut blocks {
        let table = parts[block.part].place.table;
        if let Some(held) = block.hold(table, BlockType::Data)
            && let Ok(layout) = held.layout::<InternalValue, DataBlockParsedItem>()
        {
            crate::prefetch::prefetch_read(held.data.as_ptr().wrapping_add(layout.search_start()));
        }
    }

    // The block last read, kept for the keys after its first: they follow one
    // another, so one at a time is enough.
    let mut read: Option<usize> = None;
    for key in keys.iter_mut() {
        let part = &mut parts[key.part];
        let table = part.place.table;
        if let Some((at, _)) = key.located
            && read != Some(at)
        {
            if let Some(done) = read.take() {
                blocks[done].held = None;
            }
            let block = &mut blocks[at];
            if block.held.is_none() {
                block.held = last.located.take(table.id(), &block.handle).or_else(|| {
                    table
                        .block_in_memory(&block.handle, BlockType::Data, reads)
                        .map(BlockRef::Read)
                });
                if block.held.is_some() {
                    read = Some(at);
                }
            }
        }
        let located = key.located.map(|(block, hint)| {
            let block = &blocks[block];
            (&block.handle, block.held.as_ref().map(|held| (held, hint)))
        });
        let indexed = &mut last.indexed;
        let found = table.search_at_hand(key.key, part.seqno, key.hash, located, reads, indexed);
        let told = match found {
            Ok(Some((mut told, block))) => {
                if let AtHand::Found(item) = &mut told {
                    part.counted.read |= 1 << key.at;
                    table.found_at_hand(item, key, part.seqno, block);
                }
                told
            }
            Ok(None) => {
                part.counted.read |= 1 << key.at;
                if part.counted.has_filter {
                    part.counted.blockless |= 1 << key.at;
                }
                continue;
            }
            Err(error) => {
                not_answered(&error);
                AtHand::Cold
            }
        };
        tell(key.at, part.place, told);
    }
    if let Some(at) = read {
        let block = &mut blocks[at];
        let table = parts[block.part].place.table;
        last.located
            .keep(table.id(), &block.handle, block.held.take());
    }
}

impl Table {
    /// Point-reads `key` as [`Table::get`] does, reading nothing from the
    /// file: [`get_group_at_hand`] of one key, counting nothing.
    #[cfg(test)]
    pub(crate) fn get_at_hand(&self, key: &[u8], seqno: SeqNo, key_hash: u64) -> Option<AtHand> {
        let asked = Asked {
            at: 0,
            key,
            hash: key_hash,
            place: Place {
                table: self,
                pos: 0,
            },
        };
        let mut answer = None;
        get_group_at_hand(
            core::iter::once(asked),
            seqno,
            &mut MemoryReads::of_level(false, 1),
            &mut LastReads::default(),
            |_, _, told| answer = Some(told),
            |_, _| {},
        );
        answer
    }

    /// Whether the snapshot `seqno` sees every version the table holds, and so
    /// the newest one of each key.
    pub(crate) fn newest_seen_at(&self, seqno: SeqNo) -> bool {
        seqno
            .checked_sub(self.global_seqno())
            .is_some_and(|seqno| seqno > self.metadata.seqnos.1)
    }

    /// Counts `keys` lookups answered by the block the locator named, which
    /// passed the filter and are held by the table.
    pub(crate) fn count_located(&self, keys: usize) {
        let mut counts = PlanCounts {
            point_reads: keys,
            ..PlanCounts::default()
        };
        if self.has_filter() {
            counts.probes.probes = keys as u64;
        }
        self.count_plan(counts);
    }

    /// The block at `handle` if the system holds it in memory and `reads` may
    /// still read, which it may not once a block was not to be had.
    #[inline]
    fn block_in_memory(
        &self,
        handle: &BlockHandle,
        block_type: BlockType,
        reads: &mut MemoryReads,
    ) -> Option<Block> {
        if !reads.on {
            return None;
        }
        let block = self.read_in_memory(handle, block_type, reads);
        reads.on = block.is_some();
        block
    }

    /// Reads the block at `handle` if the system holds it in memory, and does
    /// with it as a single read missing the cache does: caches it, within the
    /// room of `reads`, and hands it to the reads that wait for it. A failure
    /// is left to the read that goes on, which meets it again.
    fn read_in_memory(
        &self,
        handle: &BlockHandle,
        block_type: BlockType,
        reads: &mut MemoryReads,
    ) -> Option<Block> {
        self.check_block_size(handle)
            .inspect_err(not_answered)
            .ok()?;
        let timer = crate::cache::Cache::time_load();
        if !matches!(&reads.file, Some((table, _)) if *table == self.id()) {
            if reads.keys > KEYS_BEFORE_ONE_CALL && self.fs.reads_by_descriptor() {
                return None;
            }
            // The one held is let go before another is asked for.
            reads.file = None;
            let file = self.open_file().inspect_err(not_answered).ok()?;
            reads.file = Some((self.id(), file));
        }
        let (_, file) = reads.file.as_ref()?;
        let offset = *handle.offset();
        let frame = reads.held.read(
            self.cache.held_streak(),
            self.on_solid_device(),
            file.as_ref(),
            offset,
            handle.size() as usize,
            crate::slice::UnfilledSlice::new,
        )?;
        self.record_batched_read(block_type, core::slice::from_ref(handle));
        let lead = self.claim_batched_block(handle, block_type, true);
        let block = self
            .decode_block_from_frame(frame, offset, block_type)
            .inspect_err(not_answered)
            .ok()?;
        let room = reads.room.get_or_insert_with(|| self.cache.capacity() / 2);
        let weight = crate::cache::block_weight(&block);
        if weight <= *room {
            *room -= weight;
            self.cache
                .insert_block(self.global_id(), handle.offset(), block.clone());
        }
        if let Some(lead) = lead {
            lead.publish(&block);
        }
        self.cache
            .record_block_load(self.global_id(), handle.offset(), timer);
        Some(block)
    }

    /// Looks `key` up in the data blocks that may hold it: the one the locator
    /// names first, with the block itself if it is at hand, then those the
    /// index does. A version found comes with its block, for the row gate's
    /// simulation.
    #[expect(
        clippy::type_complexity,
        reason = "the located block's handle, its hold and the slot hint, taken apart at once"
    )]
    fn search_at_hand(
        &self,
        key: &[u8],
        seqno: SeqNo,
        key_hash: u64,
        located: Option<(&BlockHandle, Option<(&BlockRef<'_>, Option<(u64, bool)>)>)>,
        reads: &mut MemoryReads,
        last: &mut LastRead,
    ) -> crate::Result<Option<(AtHand, (u64, u64))>> {
        let search = |handle: &BlockHandle, block: &BlockRef<'_>, hint| -> crate::Result<_> {
            let layout = block.layout::<InternalValue, DataBlockParsedItem>()?;
            Ok(DataBlock::view(block)
                .point_read_in_layout(
                    layout,
                    key,
                    Some(key_hash),
                    seqno,
                    &self.comparator,
                    hint,
                    value_of,
                )
                .map(|item| {
                    (
                        AtHand::Found(item),
                        (*handle.offset(), block.data.len() as u64),
                    )
                }))
        };
        if let Some((handle, held)) = located {
            let Some((block, hint)) = held else {
                return Ok(Some((AtHand::Located(*handle), (0, 0))));
            };
            if let Some(found) = search(handle, block, hint)? {
                return Ok(Some(found));
            }
        }
        let cold = (AtHand::Cold, (0, 0));
        self.block_index.cached_walk(key, seqno, cold, |handle| {
            if let Some(block) = last.get(self.id(), handle) {
                return search(handle, block, None);
            }
            let cached = cached_held_block(
                self.global_id(),
                &self.cache,
                handle,
                BlockType::Data,
                #[cfg(feature = "metrics")]
                &self.metrics,
                ReadCharge::Foreground,
            )?;
            if let Some(block) = cached {
                return search(handle, &BlockRef::Held(block), None);
            }
            let Some(block) = self.block_in_memory(handle, BlockType::Data, reads) else {
                // The blocks before it hold no version the snapshot sees, so
                // this one holds the newest, if the table holds the key.
                return Ok(Some((AtHand::Located(*handle), (0, 0))));
            };
            let block = BlockRef::Read(block);
            let found = search(handle, &block, None);
            last.keep(self.id(), handle, Some(block));
            found
        })
    }

    /// Finishes `item`, found in the data block at offset `block.0` of
    /// `block.1` bytes, as [`Table::get`] does: only a read that sees the
    /// table's newest versions may cache the row.
    fn found_at_hand(
        &self,
        item: &mut KeyVersion,
        read: &mut Wanted<'_, '_>,
        seqno: SeqNo,
        block: (u64, u64),
    ) {
        if seqno > self.metadata.seqnos.1 {
            if !read.row_held
                && let Some(row) = read.row.take()
            {
                let detached =
                    self.cache
                        .insert_row(row, read.key, item.seqno, item.value_type, &item.value);
                #[cfg(feature = "metrics")]
                self.metrics.record_gather(detached);
                #[cfg(not(feature = "metrics"))]
                let _ = detached;
            }
            if read.sampled {
                let (_, _, gate) = self.row_read(read.hash, seqno);
                let fd = LookupFd::default();
                fd.note_data_block(block.0, block.1);
                let lens = (read.key.len(), item.value.len());
                self.play_row_read(gate, read.hash, lens, &fd, read.row_held);
            }
        }
        item.seqno = apply_global_seqno(item.seqno, self.global_seqno());
    }
}
