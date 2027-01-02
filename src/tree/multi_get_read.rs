// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! A multi-get as a machine: the memtables answer what they hold when it
//! starts, the version's levels are read for the rest, and each key's newest
//! version is then turned into its value: a separated value is read through
//! the read's queue, and a merge walks its sources table by table, the data
//! blocks of each table it reads coming through the queue. It reads the one
//! version its context holds for the whole read and never opens, reads or
//! waits itself.

// Reading what the page cache holds without waiting is Linux's alone.
#[cfg(all(feature = "std", target_os = "linux"))]
mod large;
#[cfg(all(test, feature = "std", target_os = "linux"))]
mod tests;

use super::Tree;
use super::key_order::Twin;
use super::read_job::{
    BlockRequest, Job, JobDone, MergeLocated, ReadCtx, ReadMachine, ReadSink, TableAt, Values,
};
use super::tables_read::TablesRead;
use crate::blob_tree::{ValuePlan, ValueRead, ValueTurn};
use crate::fs::FsFile;
use crate::range::{MergeTable, MergeWalk, TableFilter};
use crate::table::BlockHandle;
use crate::value::KeyVersion;
use crate::{InternalValue, Table, UserValue};
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use alloc::vec::Vec;

/// A separated value read through the read's queue: the key it is for, its
/// indirection, the record to read and the blob file it is in.
struct BlobRead<'a> {
    idx: usize,
    item: KeyVersion,
    read: ValueRead<'a>,
    /// The slot of its blob file in [`MultiGetRead::blob_files`].
    slot: usize,
    /// The other values of the batch in the frame this reads, a block holding
    /// many and being read once for all of them: the first of their chain in
    /// [`MultiGetRead::waiters`], [`NO_WAITER`] for none.
    waiters: u32,
}

/// The reads of separated values the system holds in memory, made where the
/// values are planned.
struct MemoryValues {
    on: bool,
    /// The blob file last read.
    file: Option<(crate::vlog::BlobFileId, Arc<dyn FsFile>)>,
    /// The block last read of each blob file, by its frame, for the other
    /// values of the batch in it: the cache may not keep it. The one before it
    /// is of no more use, as values are asked for in key order and a blob file
    /// keeps them so.
    blocks: crate::HashMap<crate::vlog::BlobFileId, (u32, crate::vlog::accessor::HeldFrame)>,
    held: crate::held_reads::HeldReads,
}

impl MemoryValues {
    /// The value of `key` that `read` reads, if it lies in a block read before.
    fn in_block_read(&self, key: &[u8], read: &ValueRead<'_>) -> Option<UserValue> {
        let (frame, block) = self.blocks.get(&read.vhandle.blob_file_id)?;
        if *frame != read.vhandle.frame {
            return None;
        }
        crate::blob_tree::BlobSource::value_in_frame(block, read.vhandle.index, key)
    }
}

/// The large values of a batch planned and not read yet, to be read together.
#[cfg(all(feature = "std", target_os = "linux"))]
type LargeReads<'a> = Vec<large::LargeRead<'a>>;

/// The end of a chain of [`Waiter`]s.
const NO_WAITER: u32 = u32::MAX;

/// A value of the batch that waits on the read of another's frame: its key
/// index, its entry, where it lies in the frame, and the next of the chain.
/// One list holds the waiters of every read, so a batch allocates for them
/// once rather than per frame.
struct Waiter {
    idx: usize,
    item: KeyVersion,
    index: u16,
    next: u32,
}

/// A blob file the value reads go through: opened once, when the read has
/// room for another file, and given back once its last read is back.
struct BlobSlot {
    id: crate::vlog::BlobFileId,
    /// The file, while it is open.
    file: Option<Arc<dyn FsFile>>,
    /// Its reads not yet back.
    reads_out: usize,
}

/// A user of a file, waiting for room under the read's file cap.
#[derive(Clone, Copy)]
enum FileWait {
    /// The blob file of a slot in [`MultiGetRead::blob_files`].
    Blob(usize),
    /// The table a merge, by its slot in [`MultiGetRead::merges`], is at.
    Merge(usize),
}

/// A read out after the levels: a separated value's record, or a data block
/// of the table a merge is reading.
enum ValueReadOut<'a> {
    Blob(BlobRead<'a>),
    MergeBlock {
        table: &'a Table,
        handle: BlockHandle,
        /// The merges waiting on it, by their slots in
        /// [`MultiGetRead::merges`]: it is the next block of each.
        waiters: Vec<usize>,
    },
}

/// The merge of one key, walked table by table.
struct MergeKey<'a> {
    idx: usize,
    /// What resolves it, once every table was walked.
    operator: &'a Arc<dyn crate::merge_operator::MergeOperator>,
    walk: MergeWalk<'a>,
    /// The table being read, once handed out.
    table: Option<MergeTable<'a>>,
    /// What that table's filters said, once located.
    filter: Option<TableFilter>,
    /// The table's file, and its blocks that can hold versions of the key,
    /// in index order, so newest first.
    file: Option<Arc<dyn FsFile>>,
    handles: Vec<BlockHandle>,
    /// The next of those blocks to take versions from. They are taken one at
    /// a time down to the first base, as the table's reader takes them: the
    /// history beneath a base is hidden by it and is not read.
    next_block: usize,
    /// The table's versions of the key taken so far, newest first.
    versions: Vec<InternalValue>,
    /// Whether a block taken holds a version of the key at all.
    found: bool,
    /// The block being read failed to read or decode.
    failed: bool,
    /// Whether it holds one of the read's files: from the locate of its table
    /// until the table is over.
    holds_file: bool,
}

/// What answers a key a version of which was lost to damage.
enum LostAnswer {
    /// Nothing can: the lost version may be the newest.
    Damaged(crate::Error),
    /// A merge on its own path, which tells whether the base it stops at is
    /// newer than the lost version.
    Merge,
}

/// The multi-get of the keys of its context.
pub(super) struct MultiGetRead<'a, K> {
    ctx: &'a ReadCtx<K>,
    /// Each key's newest version, from the memtables or the levels.
    entries: Vec<Option<KeyVersion>>,
    /// The read of the levels, while it goes on.
    tables: Option<TablesRead<'a, K>>,
    /// The keys asked again, which the levels are not read for.
    twins: Vec<Twin>,
    /// The key indices the levels are read for, in key order, where separated
    /// values may be read by them and the keys were asked in another order or
    /// some of them twice.
    /// A blob file keeps its values in key order, so reads made in it go
    /// forward through the file: measured on values of 1 and 4 KiB the page
    /// cache holds, each then takes 0.5 us less in the kernel.
    by_key: Vec<usize>,
    /// Whether every entry was turned into a value or handed out as a job.
    resolved: bool,
    results: Vec<Option<UserValue>>,
    /// Value jobs not yet back.
    jobs: usize,
    /// The failure of the lowest key a value job failed for: the one a
    /// resolve in key order would report.
    failure: Option<(usize, crate::Error)>,
    /// The reads out after the levels, by tag; `None` once back.
    reads: Vec<Option<ValueReadOut<'a>>>,
    /// The blob files the value reads go through, each opened once.
    blob_files: Vec<BlobSlot>,
    /// The most files the value reads and the merges hold at once: as many
    /// as the descriptor cache keeps, as a level's chunk spans, so a cache
    /// evicting a file can close it; set by the first file asked for.
    file_cap: Option<usize>,
    /// The files held: blob files open or opening, tables a merge is at.
    files_held: usize,
    /// The users of a file waiting for room under the cap, first come first.
    file_waits: VecDeque<FileWait>,
    /// Values whose read failed or did not check out, to read on their own
    /// path, which reports what is wrong as a single read would.
    alone: Vec<(usize, KeyVersion)>,
    /// Values another read has in flight or has cached since they were
    /// planned, each with its hold on that read, to take from it, waiting for
    /// it if need be, once nothing else of this one is out: a read waiting
    /// while it leads loads could wait on one that waits on it.
    later: Vec<(usize, InternalValue, crate::cache::SharedBlob)>,
    /// The merges walked, by slot; `None` once over.
    merges: Vec<Option<MergeKey<'a>>>,
    /// Merges whose block is back, to move on next.
    merges_ready: Vec<usize>,
    /// Merges with a block to read and no room for it under the read budget,
    /// in the order they asked.
    merges_parked: VecDeque<usize>,
    /// The tag of each merge block being read, by table and offset: a merge
    /// needing a block another merge is reading waits on that read.
    merge_blocks_out: crate::HashMap<(crate::GlobalTableId, u64), usize>,
    /// The bytes of the merge blocks being read. They stay within half the
    /// cache, as a level's chunk does, so the buffers out never dwarf the
    /// cache they are read for; one block is always let out.
    merge_bytes_out: u64,
    /// What the merges' blocks may still take of the cache, as a level read
    /// keeps its blocks within half of it; set by the first block back.
    merge_room: Option<u64>,
    /// Value reads whose blob file is open, by tag, not yet handed out.
    blobs_ready: VecDeque<usize>,
    /// The tag of the read queued for each blob frame, by its file and number,
    /// or for one record of it, by the record's index too: a value another
    /// read of the batch brings waits on that read. Asked only while the
    /// values are planned, before any read is back, so nothing is taken out
    /// of it.
    frames_out: crate::HashMap<(crate::vlog::BlobFileId, u32, Option<u16>), usize>,
    /// The values waiting on another value's read, chained per read from
    /// [`BlobRead::waiters`]; `None` once taken.
    waiters: Vec<Option<Waiter>>,
    /// The bytes of the value reads out, and of those back and not decoded.
    blob_bytes_out: usize,
    /// The value reads handed out and not yet back.
    blob_reads_out: usize,
    /// The leads of the value reads out, by tag: other reads missing one of
    /// those values wait for it. As long as the last tag that has one, so
    /// empty where loads are not shared, and apart from the reads, which are
    /// moved whole.
    leads: Vec<Option<crate::cache::BlobLead<'a>>>,
    /// Value reads back and not decoded, offered to the reads waiting on them
    /// while this one decodes the next, latest last.
    offered: Vec<(BlobRead<'a>, crate::cache::BlobOffer<'a>)>,
}

/// The most bytes of separated values out at once, one value always let out:
/// each value is checked as it is back, while what the read just copied is
/// still in the processor's cache, instead of after a batch larger than that
/// cache. Measured on 64 values of 1 MiB and 16 of 4 MiB: 8 MiB takes the
/// checksum's cache misses from 48.8M to 3.7M; 1 and 2 MiB windows read
/// slower than none.
pub(crate) const BLOB_WINDOW: usize = 8 << 20;

impl<'a, K: AsRef<[u8]>> MultiGetRead<'a, K> {
    /// The multi-get of `ctx`'s keys: the memtables are read here, and the
    /// keys they do not hold are left for the levels, in key order.
    #[expect(
        clippy::indexing_slicing,
        reason = "indices are generated from 0..n, always in bounds"
    )]
    pub(super) fn new(ctx: &'a ReadCtx<K>) -> Self {
        let keys = &ctx.keys;
        let n = keys.len();
        let super_version = &ctx.super_version;
        // The memtables first: a batch they answer whole skips the hashing.
        let mut entries: Vec<Option<KeyVersion>> = alloc::vec![None; n];
        let mut remaining: Vec<(usize, u64)> = Vec::with_capacity(n);
        for idx in 0..n {
            let key = keys[idx].as_ref();
            if let Some(entry) = super_version.active_memtable.get(key, ctx.seqno) {
                entries[idx] = Some(entry.into());
                continue;
            }
            if let Some(entry) =
                Tree::get_internal_entry_from_sealed_memtables(super_version, key, ctx.seqno)
            {
                entries[idx] = Some(entry.into());
                continue;
            }
            remaining.push((idx, crate::hash::hash64(key)));
        }

        let twins = super::key_order::sort_unique(&mut remaining, keys, ctx.comparator.as_ref());
        // Where a key is asked again its one read comes first all the same.
        let in_order = matches!(ctx.values, Values::Inline)
            || (twins.is_empty() && remaining.is_sorted_by_key(|&(idx, _)| idx));
        let by_key = if in_order {
            Vec::new()
        } else {
            remaining.iter().map(|&(idx, _)| idx).collect()
        };
        let tables = (!remaining.is_empty()).then(|| TablesRead::new(ctx, remaining));

        Self {
            ctx,
            entries,
            tables,
            twins,
            by_key,
            resolved: false,
            results: alloc::vec![None; n],
            jobs: 0,
            failure: None,
            reads: Vec::new(),
            blob_files: Vec::new(),
            file_cap: None,
            files_held: 0,
            file_waits: VecDeque::new(),
            alone: Vec::new(),
            later: Vec::new(),
            merges: Vec::new(),
            merges_ready: Vec::new(),
            merges_parked: VecDeque::new(),
            merge_blocks_out: crate::HashMap::default(),
            merge_bytes_out: 0,
            merge_room: None,
            blobs_ready: VecDeque::new(),
            frames_out: crate::HashMap::default(),
            waiters: Vec::new(),
            blob_bytes_out: 0,
            blob_reads_out: 0,
            leads: Vec::new(),
            offered: Vec::new(),
        }
    }

    /// Hands out the value reads whose file is open, first come first, while
    /// the bytes out stay within the window; one read is always let out. Each
    /// is claimed as it goes out, not when it is planned, so a read waiting on
    /// it waits for that one read, never for the window's turn.
    fn issue_blobs(&mut self, out: &mut impl ReadSink<'a>) {
        let ctx = self.ctx;
        let Values::Blob(source) = &ctx.values else {
            return;
        };
        let version = ctx.version();
        let leads = out.leads_loads();
        while let Some(&tag) = self.blobs_ready.front() {
            let Some(Some(ValueReadOut::Blob(pending))) = self.reads.get(tag) else {
                self.blobs_ready.pop_front();
                continue;
            };
            let len = pending.read.len;
            if self.blob_bytes_out > 0 && self.blob_bytes_out + len > BLOB_WINDOW {
                return;
            }
            let Some(file) = self
                .blob_files
                .get(pending.slot)
                .and_then(|slot| slot.file.as_ref())
                .map(Arc::clone)
            else {
                self.blobs_ready.pop_front();
                continue;
            };
            if leads {
                match source.claim_read(&pending.read) {
                    ValueTurn::Read(None) => {}
                    ValueTurn::Read(lead) => {
                        if self.leads.len() <= tag {
                            self.leads.resize_with(tag + 1, || None);
                        }
                        if let Some(slot) = self.leads.get_mut(tag) {
                            *slot = lead;
                        }
                    }
                    ValueTurn::Later(shared) => {
                        self.blobs_ready.pop_front();
                        self.leave_for_later(tag, &shared);
                        continue;
                    }
                }
            }
            source.count_issued(version, &pending.read);
            out.read(BlockRequest {
                tag,
                fs: &pending.read.blob_file.0.fs,
                cache: &source.cache,
                file,
                offset: pending.read.offset,
                buf: crate::fs::QueuedBuf::recycled(len),
                parts: crate::file::parts_of(len, source.cold),
            });
            self.blob_bytes_out += len;
            self.blob_reads_out += 1;
            self.blobs_ready.pop_front();
        }
    }

    /// Gives up the value read `tag`, not handed out, for its values to be
    /// taken from `shared`, the read that has them (see [`Self::later`]).
    fn leave_for_later(&mut self, tag: usize, shared: &crate::cache::SharedBlob) {
        let Some(ValueReadOut::Blob(pending)) = self.reads.get_mut(tag).and_then(Option::take)
        else {
            debug_assert!(false, "only a value read is given up");
            return;
        };
        self.take_later(pending, shared);
    }

    /// Leaves the values of `pending`, whose read is not this one's to decode,
    /// to be taken from `shared`, the read that has them.
    fn take_later(&mut self, pending: BlobRead<'a>, shared: &crate::cache::SharedBlob) {
        let mut next = pending.waiters;
        while let Some(waiter) = self.waiters.get_mut(next as usize).and_then(Option::take) {
            next = waiter.next;
            let item = waiter.item.into_entry(self.ctx.key(waiter.idx));
            self.later.push((waiter.idx, item, shared.clone()));
        }
        let item = pending.item.into_entry(self.ctx.key(pending.idx));
        self.later.push((pending.idx, item, shared.clone()));
        self.blob_file_read_over(pending.slot);
    }

    /// Counts one read of the blob file in `slot` as over. With its last read
    /// the file is given back: the descriptor cache can close it, and another
    /// file can be opened in its place.
    fn blob_file_read_over(&mut self, slot: usize) {
        if let Some(slot) = self.blob_files.get_mut(slot) {
            slot.reads_out -= 1;
            if slot.reads_out == 0 {
                slot.file = None;
                self.files_held -= 1;
            }
        }
    }

    /// Turns every key's newest version into its value: a tombstone, or a
    /// version a range tombstone covers, has none; a merge operand, with a
    /// merge operator, and a blob indirection are handed out as jobs.
    #[expect(
        clippy::indexing_slicing,
        reason = "indices are generated from 0..n, always in bounds"
    )]
    fn resolve(&mut self, out: &mut impl ReadSink<'a>) {
        let ctx = self.ctx;
        // Asked once for the batch: each key would take the memtable's lock
        // and walk every level to find there is none.
        let holds_range_tombstones = Tree::holds_range_tombstones(&ctx.super_version);
        if ctx.version().holds_damaged_ranges() {
            self.answer_lost(out);
        }
        let mut in_memory = MemoryValues {
            on: out.reads_in_memory(),
            file: None,
            blocks: crate::HashMap::default(),
            held: crate::held_reads::HeldReads::default(),
        };
        // Then the keys the first pass leaves out: those the memtables
        // answered. Nothing was found of those asked again (see `answer`).
        let mut left = self.entries.len();
        #[cfg(all(feature = "std", target_os = "linux"))]
        let mut large = LargeReads::new();
        let by_key = core::mem::take(&mut self.by_key);
        let first = by_key.len();
        for (at, idx) in by_key.into_iter().chain(0..self.entries.len()).enumerate() {
            if at == first {
                #[cfg(all(feature = "std", target_os = "linux"))]
                self.read_large(core::mem::take(&mut large), left, &mut in_memory);
            }
            let Some(entry) = self.entries[idx].take() else {
                continue;
            };
            let unseen = left;
            left -= 1;
            if entry.value_type.is_tombstone() {
                continue;
            }
            if holds_range_tombstones
                && Tree::is_suppressed_by_range_tombstones(
                    &ctx.super_version,
                    ctx.key(idx),
                    entry.seqno,
                    ctx.seqno,
                    ctx.comparator.as_ref(),
                )
            {
                continue;
            }
            if entry.value_type.is_merge_operand() {
                // Without a merge operator the operand is the value, as a
                // single-key read returns it. Operands are stored inline in a
                // blob tree too, so the merge result is a plain value.
                if let Some(operator) = &ctx.merge_operator {
                    self.jobs += 1;
                    self.merges.push(Some(MergeKey {
                        idx,
                        operator,
                        walk: MergeWalk::new(&ctx.super_version, ctx.key(idx), ctx.seqno),
                        table: None,
                        filter: None,
                        file: None,
                        handles: Vec::new(),
                        next_block: 0,
                        versions: Vec::new(),
                        found: false,
                        failed: false,
                        holds_file: false,
                    }));
                    self.step_merge(self.merges.len() - 1, out);
                } else {
                    self.results[idx] = Some(entry.value);
                }
                continue;
            }
            if entry.value_type.is_damaged() {
                self.jobs += 1;
                let lost = entry.into_entry(ctx.key(idx)).key.damaged();
                self.value_done(idx, Err(lost));
                continue;
            }
            // A cell row resolves its references from the value log as an
            // indirection does.
            let Values::Blob(source) = &ctx.values else {
                self.results[idx] = Some(entry.value);
                continue;
            };
            if !entry.value_type.is_indirection() && !entry.value_type.is_cell_row() {
                self.results[idx] = Some(entry.value);
                continue;
            }
            match source.plan_value(ctx.version(), ctx.key(idx), &entry) {
                ValuePlan::Ready(value) => self.results[idx] = Some(value),
                ValuePlan::Alone => {
                    out.job(Job::Blob {
                        idx,
                        item: entry.into_entry(ctx.key(idx)),
                    });
                    self.jobs += 1;
                }
                ValuePlan::Read(read) => {
                    if read.in_block
                        && let Some(value) = in_memory.in_block_read(ctx.key(idx), &read)
                    {
                        self.results[idx] = Some(value);
                        continue;
                    }
                    // A block is read here, however large: put off, it would be
                    // read for each of its values.
                    #[cfg(all(feature = "std", target_os = "linux"))]
                    if in_memory.on && !read.in_block && read.len >= large::MIN_LEN {
                        large.push(large::LargeRead {
                            idx,
                            key: ctx.key(idx),
                            item: entry,
                            read,
                        });
                        continue;
                    }
                    if in_memory.on
                        && let Some(value) = self.value_in_memory(idx, &read, &mut in_memory)
                    {
                        self.results[idx] = Some(value);
                    } else {
                        self.queue_blob(idx, entry, read, unseen);
                    }
                }
            }
        }
        #[cfg(all(feature = "std", target_os = "linux"))]
        self.read_large(large, left, &mut in_memory);
    }

    /// Takes the values of `large` the system holds in memory and queues the
    /// rest. One not to be had so turns `reads` off, as a small one does. At
    /// most `unseen` more values of the batch are still to be queued.
    #[cfg(all(feature = "std", target_os = "linux"))]
    fn read_large(&mut self, large: LargeReads<'a>, unseen: usize, reads: &mut MemoryValues) {
        let ctx = self.ctx;
        let Values::Blob(source) = &ctx.values else {
            return;
        };
        if large.is_empty() {
            return;
        }
        let values = if reads.on {
            large::values_in_memory(source, ctx.version(), &large)
        } else {
            alloc::vec![None; large.len()]
        };
        let mut left = unseen + large.len();
        for (large, value) in large.into_iter().zip(values) {
            if value.is_none() {
                reads.on = false;
                self.queue_blob(large.idx, large.item, large.read, left);
            } else if let Some(result) = self.results.get_mut(large.idx) {
                *result = value;
            }
            left -= 1;
        }
    }

    /// The values, once every key read has its own: a key asked again takes it
    /// from there, so nothing is read, merged or decoded for it twice.
    fn answer(&mut self) -> Vec<Option<UserValue>> {
        for twin in &self.twins {
            let value = self.results.get(twin.read_as).cloned().flatten();
            if let Some(result) = self.results.get_mut(twin.idx) {
                *result = value;
            }
        }
        core::mem::take(&mut self.results)
    }

    /// Answers each key a version lost to damage stands in the way of, and
    /// takes the version found of it. Ahead of every value of the batch: once
    /// a version is taken, its key looks like one nothing was found of.
    #[cold]
    #[inline(never)]
    fn answer_lost(&mut self, out: &mut impl ReadSink<'a>) {
        let mut again = alloc::vec![false; self.entries.len()];
        for twin in &self.twins {
            if let Some(again) = again.get_mut(twin.idx) {
                *again = true;
            }
        }
        for (idx, again) in again.into_iter().enumerate() {
            // Its one read answers for it, and nothing was found of it here.
            if again {
                continue;
            }
            let Some(lost) = self.lost_answer(idx) else {
                continue;
            };
            if let Some(entry) = self.entries.get_mut(idx) {
                *entry = None;
            }
            self.jobs += 1;
            match lost {
                LostAnswer::Damaged(error) => self.value_done(idx, Err(error)),
                LostAnswer::Merge => out.job(Job::Merge { idx }),
            }
        }
    }

    /// What answers the key at `idx` in place of the version found of it, when
    /// a version lost to damage may stand in the way: `None` when the found
    /// one is newer than every version lost, and is the answer. Told from the
    /// version the batch found, never from another lookup, which could see a
    /// write that landed while the read was suspended.
    #[cold]
    fn lost_answer(&self, idx: usize) -> Option<LostAnswer> {
        let ctx = self.ctx;
        let (newest_lost, range) = Tree::newest_lost_version(
            &ctx.super_version,
            ctx.key(idx),
            ctx.seqno,
            ctx.comparator.as_ref(),
        )?;
        match self.entries.get(idx).and_then(Option::as_ref) {
            // The operands go down to a base, which may be the lost version.
            Some(entry) if entry.value_type.is_merge_operand() && ctx.merge_operator.is_some() => {
                Some(LostAnswer::Merge)
            }
            Some(entry) if entry.seqno > newest_lost => None,
            _ => Some(LostAnswer::Damaged(super::lost_versions::damaged(range))),
        }
    }

    /// The value of the key at `idx`, if the system holds what `read` reads of
    /// it in memory: nothing is waited for then, and where each read of a queue
    /// is a call of its own there is nothing to gain by queueing it. The first
    /// value not to be had so turns `reads` off, as the others mostly are not
    /// either.
    #[inline(never)]
    fn value_in_memory(
        &self,
        idx: usize,
        read: &ValueRead<'a>,
        reads: &mut MemoryValues,
    ) -> Option<UserValue> {
        reads.on = false;
        let Values::Blob(source) = &self.ctx.values else {
            return None;
        };
        // A large value is read in parts if some of it is on the device, and
        // the part copied before that is found out would be copied again.
        if read.blob_file.0.fs.reads_by_descriptor()
            || crate::file::may_split(read.len, source.cold)
        {
            return None;
        }
        let id = read.vhandle.blob_file_id;
        if !matches!(&reads.file, Some((of, _)) if *of == id) {
            // The one held is let go before another is asked for.
            reads.file = None;
            reads.file = Some((id, source.open_blob_file(read.blob_file).ok()?));
        }
        let (_, file) = reads.file.as_ref()?;
        let mut block = None;
        let value = source.value_in_memory(
            self.ctx.version(),
            self.ctx.key(idx),
            read,
            file.as_ref(),
            &mut reads.held,
            &mut block,
        )?;
        if let Some(block) = block {
            reads.blocks.insert(id, (read.vhandle.frame, block));
        }
        reads.on = true;
        Some(value)
    }

    /// Queues `read` for the value `item`, the newest version of the key at
    /// `idx`, stands for: with the read of the same frame another value of
    /// the batch asked for, or as one of its own once its file is open. At
    /// most `unseen` values of the batch, this one among them, are still to be
    /// queued.
    // Out of line: inlined into the loop over the keys it cost a batch whose
    // values are all in memory 12 instructions a key.
    #[inline(never)]
    fn queue_blob(&mut self, idx: usize, item: KeyVersion, read: ValueRead<'a>, unseen: usize) {
        self.jobs += 1;
        // A record holds one value of its frame alone: no other is taken from
        // its read.
        let frame = (
            read.vhandle.blob_file_id,
            read.vhandle.frame,
            read.record.then_some(read.vhandle.index),
        );
        // A batch of more waiters than a chain can number reads the rest each
        // on its own read.
        if let Some(&tag) = self.frames_out.get(&frame)
            && let Some(Some(ValueReadOut::Blob(first))) = self.reads.get_mut(tag)
            && let Ok(at) = u32::try_from(self.waiters.len())
            && at != NO_WAITER
        {
            self.waiters.push(Some(Waiter {
                idx,
                item,
                index: read.vhandle.index,
                next: first.waiters,
            }));
            first.waiters = at;
            return;
        }
        self.frames_out.insert(frame, self.reads.len());
        let id = read.vhandle.blob_file_id;
        let held = self.blob_files.iter().position(|slot| slot.id == id);
        let slot = held.unwrap_or_else(|| {
            Self::note_file_cap(
                &mut self.file_cap,
                read.blob_file
                    .file_accessor()
                    .as_descriptor_table()
                    .map(crate::descriptor_table::DescriptorTable::capacity),
            );
            self.blob_files.push(BlobSlot {
                id,
                file: None,
                reads_out: 0,
            });
            let slot = self.blob_files.len() - 1;
            self.file_waits.push_back(FileWait::Blob(slot));
            slot
        });
        if self.reads.capacity() == 0 {
            // Room for a read of every key not looked at yet: growing it would
            // copy every read queued so far.
            self.reads.reserve(unseen);
        }
        self.reads.push(Some(ValueReadOut::Blob(BlobRead {
            idx,
            item,
            read,
            slot,
            waiters: NO_WAITER,
        })));
    }

    /// Takes back the blob file opened for `slot` and hands `out` the value
    /// reads waiting on it; reads of a file that would not open go on their
    /// own path, which reports why.
    fn blob_opened<S: ReadSink<'a>>(
        &mut self,
        slot: usize,
        file: crate::Result<Arc<dyn FsFile>>,
        out: &mut S,
    ) {
        let Values::Blob(_) = &self.ctx.values else {
            debug_assert!(false, "a blob file opened for a read of inline values");
            return;
        };
        let Ok(file) = file else {
            for pending in &mut self.reads {
                if let Some(ValueReadOut::Blob(read)) = pending.take_if(
                    |pending| matches!(pending, ValueReadOut::Blob(read) if read.slot == slot),
                ) {
                    self.alone.push((read.idx, read.item));
                    let mut next = read.waiters;
                    while let Some(waiter) =
                        self.waiters.get_mut(next as usize).and_then(Option::take)
                    {
                        next = waiter.next;
                        self.alone.push((waiter.idx, waiter.item));
                    }
                }
            }
            self.files_held -= 1;
            return;
        };
        let mut issued = 0usize;
        let ready = self.blobs_ready.len();
        for (tag, pending) in self.reads.iter().enumerate() {
            let Some(ValueReadOut::Blob(pending)) = pending else {
                continue;
            };
            if pending.slot != slot {
                continue;
            }
            self.blobs_ready.push_back(tag);
            issued += 1;
        }
        // In the order they lie in the file, whatever order the keys were
        // asked in: values next to each other are then read as one.
        if let Some(of_file) = self.blobs_ready.make_contiguous().get_mut(ready..) {
            of_file.sort_unstable_by_key(|&tag| match self.reads.get(tag) {
                Some(Some(ValueReadOut::Blob(pending))) => pending.read.offset,
                _ => 0,
            });
        }
        // Held until its last read is back.
        if let Some(held) = self.blob_files.get_mut(slot) {
            held.reads_out = issued;
            if issued > 0 {
                held.file = Some(file);
                self.issue_blobs(out);
                return;
            }
        }
        self.files_held -= 1;
    }

    /// Takes back a read out after the levels.
    fn value_read_done(&mut self, done: crate::fs::ReadDone) {
        match self.reads.get_mut(done.tag).and_then(Option::take) {
            Some(ValueReadOut::Blob(pending)) => self.blob_read_done(pending, done),
            Some(ValueReadOut::MergeBlock {
                table,
                handle,
                waiters,
            }) => self.merge_block_done(table, &handle, &waiters, done),
            None => debug_assert!(false, "a read handed back twice or never asked for"),
        }
    }

    /// Takes back a value read: checked and taken as the key's value, or, when
    /// it failed or does not check out, left to the value's own path. One that
    /// other reads wait on, with more reads of this one still to come back, is
    /// offered to them instead: they decode it while this one takes the next,
    /// where they would otherwise wait for one thread to decode the batch.
    fn blob_read_done(&mut self, pending: BlobRead<'a>, done: crate::fs::ReadDone) {
        self.blob_reads_out -= 1;
        // Handed on with the value, or, when there is none, let go here so the
        // reads waiting on it read for themselves.
        let lead = self.leads.get_mut(done.tag).and_then(Option::take);
        // A read reported done and left short goes on its own path, as a
        // failed one does.
        let frame = match done.result {
            Ok(()) => done.buf.into_slice(),
            Err(_) => None,
        };
        let (lead, frame) = match (lead, frame) {
            (Some(lead), Some(frame)) if self.blob_reads_out > 0 && lead.has_waiters() => {
                self.offered.push((pending, lead.offer(frame)));
                return;
            }
            read => read,
        };
        let finished = match (&self.ctx.values, frame) {
            (Values::Blob(source), Some(frame)) => source
                .finish_value(
                    self.ctx.version(),
                    self.ctx.key(pending.idx),
                    pending.read.value_at(),
                    &frame,
                    lead,
                )
                .unwrap_or((None, None)),
            _ => (None, None),
        };
        self.blob_finished(pending, finished);
    }

    /// Takes back the value reads offered to others: one nobody took is
    /// decoded here, one taken is left to be taken from the read that has it.
    /// The latest first, as those waiting take the earliest first.
    #[inline(never)]
    fn take_back_offered(&mut self) {
        while let Some((pending, offer)) = self.offered.pop() {
            match offer.take_back() {
                Ok((lead, bytes)) => {
                    let finished = match &self.ctx.values {
                        Values::Blob(source) => source.finish_offered(
                            self.ctx.version(),
                            self.ctx.key(pending.idx),
                            pending.read.value_at(),
                            &bytes,
                            lead,
                        ),
                        Values::Inline => (None, None),
                    };
                    self.blob_finished(pending, finished);
                }
                Err(shared) => {
                    self.blob_bytes_out -= pending.read.len;
                    self.take_later(pending, &shared);
                }
            }
        }
    }

    /// Takes the value a read of this batch was decoded to, with the frame it
    /// lies in when that holds other values; without one, the value goes on
    /// its own path.
    #[inline]
    fn blob_finished(
        &mut self,
        pending: BlobRead<'a>,
        (value, decoded): (Option<UserValue>, Option<crate::vlog::accessor::HeldFrame>),
    ) {
        self.blob_bytes_out -= pending.read.len;
        self.blob_file_read_over(pending.slot);
        match value {
            Some(value) => self.value_done(pending.idx, Ok(Some(value))),
            None => self.alone.push((pending.idx, pending.item)),
        }
        // The other values of the batch in the frame are taken out of it as
        // it was read and checked: each waits on this read because its
        // indirection names this frame, and lies there at its own index.
        let mut next = pending.waiters;
        while let Some(waiter) = self.waiters.get_mut(next as usize).and_then(Option::take) {
            next = waiter.next;
            let key = self.ctx.key(waiter.idx);
            let ready = decoded.as_ref().and_then(|frame| {
                crate::blob_tree::BlobSource::value_in_frame(frame, waiter.index, key)
            });
            match ready {
                Some(value) => self.value_done(waiter.idx, Ok(Some(value))),
                None => self.alone.push((waiter.idx, waiter.item)),
            }
        }
    }

    /// Takes the final value of the key at `idx`, or the failure of reading
    /// it: the lowest key's failure is the one a resolve in key order reports.
    fn value_done(&mut self, idx: usize, value: crate::Result<Option<UserValue>>) {
        self.jobs -= 1;
        match value {
            Ok(value) => {
                if let Some(slot) = self.results.get_mut(idx) {
                    *slot = value;
                }
            }
            Err(error) => {
                if self.failure.as_ref().is_none_or(|(held, _)| idx < *held) {
                    self.failure = Some((idx, error));
                }
            }
        }
    }

    /// Moves the merge in `slot` on to its next table, asking `out` to locate
    /// it, or, with no table left, resolves it.
    fn step_merge(&mut self, slot: usize, out: &mut impl ReadSink<'a>) {
        let Some(entry) = self.merges.get_mut(slot) else {
            return;
        };
        if let Some(merge) = entry
            && let Some(next) = merge.walk.next_table()
        {
            // Located once the read has room for its file.
            Self::note_file_cap(&mut self.file_cap, next.table.descriptor_capacity());
            merge.table = Some(next);
            merge.filter = None;
            self.file_waits.push_back(FileWait::Merge(slot));
            return;
        }
        if let Some(merge) = entry.take() {
            // A blob tree's merge may read its base from the value log as it
            // resolves, which blocks: that goes out as a job. Any other merge
            // resolves from what it holds.
            if self.ctx.merge_base.is_some() {
                out.job(Job::MergeFinish {
                    idx: merge.idx,
                    read: merge.walk.into_read(),
                });
                return;
            }
            let value = merge
                .walk
                .finish(merge.operator, None)
                .map(|entry| entry.map(|entry| entry.value));
            self.value_done(merge.idx, value);
        }
    }

    /// Gives up walking the merge in `slot` and resolves it on its own path,
    /// which reads every source again and reports what failed as a single
    /// read would.
    fn merge_alone(&mut self, slot: usize, out: &mut impl ReadSink<'a>) {
        if let Some(merge) = self.merges.get_mut(slot).and_then(Option::take) {
            if merge.holds_file {
                self.files_held -= 1;
            }
            out.job(Job::Merge { idx: merge.idx });
        }
    }

    /// Sets the read's file cap from the first file asked for: as many files
    /// as `capacity`, the descriptor cache's, keeps, at least one; no bound
    /// without a cache, as a level read has none then.
    fn note_file_cap(cap: &mut Option<usize>, capacity: Option<u64>) {
        cap.get_or_insert_with(|| {
            capacity.map_or(usize::MAX, |capacity| {
                usize::try_from(capacity).unwrap_or(usize::MAX).max(1)
            })
        });
    }

    /// Hands out the opens of blob files and the locates of tables waiting
    /// for room under the file cap, first come first, while there is room.
    fn open_files(&mut self, out: &mut impl ReadSink<'a>) {
        let cap = self.file_cap.unwrap_or(usize::MAX);
        while self.files_held < cap {
            let Some(wait) = self.file_waits.pop_front() else {
                return;
            };
            match wait {
                FileWait::Blob(slot) => {
                    let Some(blob) = self.blob_files.get(slot) else {
                        continue;
                    };
                    out.job(Job::OpenBlob {
                        tag: slot,
                        blob_file: blob.id,
                    });
                }
                FileWait::Merge(slot) => {
                    let Some(merge) = self.merges.get_mut(slot).and_then(Option::as_mut) else {
                        continue;
                    };
                    let Some((level, run, pos)) = merge.table.as_ref().map(|next| next.at) else {
                        continue;
                    };
                    out.job(Job::MergeLocate {
                        tag: slot,
                        idx: merge.idx,
                        table: TableAt { level, run, pos },
                    });
                    merge.holds_file = true;
                }
            }
            self.files_held += 1;
        }
    }

    /// Takes back the table the merge in `slot` located: versions read in
    /// the job are taken at once; the blocks that can hold them are taken
    /// next, one at a time, down to the first base.
    fn merge_located(
        &mut self,
        slot: usize,
        located: crate::Result<MergeLocated>,
        out: &mut impl ReadSink<'a>,
    ) {
        let (filter, file, handles) = match located {
            Ok(MergeLocated::Versions(versions)) => {
                self.take_merge_table(slot, versions, out);
                return;
            }
            Ok(MergeLocated::Blocks {
                filter,
                file,
                blocks,
            }) => (filter, file, blocks),
            Err(_) => {
                self.merge_alone(slot, out);
                return;
            }
        };
        let Some(merge) = self.merges.get_mut(slot).and_then(Option::as_mut) else {
            return;
        };
        merge.filter = Some(filter);
        merge.file = Some(file);
        merge.handles = handles;
        merge.next_block = 0;
        merge.found = false;
        merge.failed = false;
        if self.advance_merge(slot, out) {
            self.merges_parked.push_back(slot);
        }
    }

    /// Moves the merge in `slot` through its table's blocks: those the cache
    /// holds are taken at once; the first it lacks is read through the queue,
    /// or waited on when another merge is reading it. Past its last block,
    /// or its first base, the table is over. `true` when the block to read
    /// has no room under the read budget yet: the merge is to be moved on
    /// again once reads are back.
    fn advance_merge(&mut self, slot: usize, out: &mut impl ReadSink<'a>) -> bool {
        let ctx = self.ctx;
        loop {
            let Some(merge) = self.merges.get_mut(slot).and_then(Option::as_mut) else {
                return false;
            };
            let Some(table) = merge.table.as_ref().map(|next| next.table) else {
                return false;
            };
            if merge.failed {
                self.merge_alone(slot, out);
                return false;
            }
            let Some(&handle) = merge.handles.get(merge.next_block) else {
                self.finish_merge_table(slot, out);
                return false;
            };
            if let Some(block) = table.cached_data_block(&handle) {
                Self::take_block(merge, table, &block, ctx);
                continue;
            }
            // A size no block of the table can have is refused before a
            // buffer is allocated for it, as a level read refuses it; the
            // merge's own path reports it.
            if table.check_block_size(&handle).is_err() {
                self.merge_alone(slot, out);
                return false;
            }
            // A block another merge is reading is waited on, not read again.
            let place = (table.global_id(), *handle.offset());
            if let Some(&tag) = self.merge_blocks_out.get(&place)
                && let Some(Some(ValueReadOut::MergeBlock { waiters, .. })) =
                    self.reads.get_mut(tag)
            {
                waiters.push(slot);
                return false;
            }
            let size = u64::from(handle.size());
            // Bounded: what is out stays within the budget plus one block.
            if self.merge_bytes_out > 0
                && self.merge_bytes_out + size > (table.cache_capacity() / 2).max(1)
            {
                return true;
            }
            let Some(file) = merge.file.as_ref().map(Arc::clone) else {
                self.merge_alone(slot, out);
                return false;
            };
            // This read bypasses the per-block load path that charges every
            // other read.
            table.record_batched_read(
                crate::table::block::BlockType::Data,
                core::slice::from_ref(&handle),
            );
            let tag = self.reads.len();
            out.read(BlockRequest {
                tag,
                fs: &table.fs,
                cache: &table.cache,
                file,
                offset: *handle.offset(),
                // Its size is checked above.
                buf: crate::fs::QueuedBuf::new(handle.size() as usize),
                parts: table.read_parts(handle.size() as usize),
            });
            self.merge_bytes_out += size;
            self.merge_blocks_out.insert(place, tag);
            self.reads.push(Some(ValueReadOut::MergeBlock {
                table,
                handle,
                waiters: alloc::vec![slot],
            }));
            return false;
        }
    }

    /// Takes the versions of the key out of `block`, the next block of the
    /// merge's table, ending the table at the first base: the versions
    /// beneath it are hidden by it.
    fn take_block(
        merge: &mut MergeKey<'a>,
        table: &Table,
        block: &crate::table::DataBlock,
        ctx: &ReadCtx<K>,
    ) {
        let (versions, found) = table.key_versions(block, ctx.key(merge.idx), ctx.seqno);
        merge.found |= found;
        let base = versions
            .iter()
            .any(|version| !version.key.value_type.is_merge_operand());
        merge.versions.extend(versions);
        merge.next_block = if base {
            merge.handles.len()
        } else {
            merge.next_block + 1
        };
    }

    /// Takes back a block of a table merges are reading: decoded once, kept
    /// in the cache while it fits half of it, and its versions taken by every
    /// merge waiting on it. One that fails sends those merges on their own
    /// path.
    fn merge_block_done(
        &mut self,
        table: &'a Table,
        handle: &BlockHandle,
        waiters: &[usize],
        done: crate::fs::ReadDone,
    ) {
        self.merge_blocks_out
            .remove(&(table.global_id(), *handle.offset()));
        self.merge_bytes_out -= u64::from(handle.size());
        let frame = match done.result {
            Ok(()) => done.buf.into_slice(),
            Err(_) => None,
        };
        let block = frame.and_then(|frame| {
            let room = self
                .merge_room
                .get_or_insert_with(|| table.cache_capacity() / 2);
            table
                .decode_data_block_keeping(frame, handle, room, None)
                .ok()
        });
        let ctx = self.ctx;
        for &slot in waiters {
            let Some(merge) = self.merges.get_mut(slot).and_then(Option::as_mut) else {
                continue;
            };
            match &block {
                Some(block) => Self::take_block(merge, table, block, ctx),
                None => merge.failed = true,
            }
            self.merges_ready.push(slot);
        }
    }

    /// Ends the table the merge in `slot` is reading: settles the filter's
    /// false positive as the table's reader does, and moves the merge on with
    /// the versions its blocks held.
    fn finish_merge_table(&mut self, slot: usize, out: &mut impl ReadSink<'a>) {
        let Some(merge) = self.merges.get_mut(slot).and_then(Option::as_mut) else {
            return;
        };
        let (Some(table), Some(filter)) =
            (merge.table.as_ref().map(|next| next.table), merge.filter)
        else {
            self.merge_alone(slot, out);
            return;
        };
        filter.settle(table, merge.found);
        let versions = core::mem::take(&mut merge.versions);
        merge.handles = Vec::new();
        merge.file = None;
        self.take_merge_table(slot, versions, out);
    }

    /// Moves on the merges whose blocks are back, then those waiting for room
    /// under the read budget, first come first, while there is room.
    fn move_merges(&mut self, out: &mut impl ReadSink<'a>) {
        while let Some(&slot) = self.merges_parked.front() {
            if self.advance_merge(slot, out) {
                break;
            }
            self.merges_parked.pop_front();
        }
        for slot in core::mem::take(&mut self.merges_ready) {
            if self.advance_merge(slot, out) {
                self.merges_parked.push_back(slot);
            }
        }
    }

    /// Takes `versions`, the versions of the key the table the merge in
    /// `slot` is at holds, newest first, and moves the merge on.
    fn take_merge_table(
        &mut self,
        slot: usize,
        versions: Vec<InternalValue>,
        out: &mut impl ReadSink<'a>,
    ) {
        let Some(merge) = self.merges.get_mut(slot).and_then(Option::as_mut) else {
            return;
        };
        merge.table = None;
        merge.filter = None;
        // The table is over: its file is given back.
        if core::mem::take(&mut merge.holds_file) {
            self.files_held -= 1;
        }
        if merge.walk.take_table(versions.into_iter().map(Ok)).is_err() {
            self.merge_alone(slot, out);
            return;
        }
        self.step_merge(slot, out);
    }
}

impl<'a, K: AsRef<[u8]>> ReadMachine<'a> for MultiGetRead<'a, K> {
    /// Each key's value, in the order the keys were asked.
    type Output = crate::Result<Vec<Option<UserValue>>>;

    fn pump<S: ReadSink<'a>>(&mut self, out: &mut S) -> Option<Self::Output> {
        if let Some(tables) = &mut self.tables {
            let read = tables.pump(&mut self.entries, out)?;
            self.tables = None;
            if let Err(error) = read {
                return Some(Err(error));
            }
        }
        if !self.resolved {
            self.resolved = true;
            self.resolve(out);
            // Every value was at hand: nothing below has work, as each piece
            // of it is counted among the jobs.
            if self.jobs == 0 && self.failure.is_none() {
                return Some(Ok(self.answer()));
            }
        }
        if !self.offered.is_empty() {
            self.take_back_offered();
        }
        // Counted among the jobs already, as the reads they replace were.
        for (idx, item) in self.alone.drain(..) {
            out.job(Job::Blob {
                idx,
                item: item.into_entry(self.ctx.key(idx)),
            });
        }
        self.move_merges(out);
        self.open_files(out);
        self.issue_blobs(out);
        // Counted among the jobs already too: with no other left, no load is
        // led here any more, and nothing else is out for the one job that takes
        // them all to hold up.
        if !self.later.is_empty() && self.jobs == self.later.len() {
            out.job(Job::BlobsShared {
                later: core::mem::take(&mut self.later),
            });
        }
        if self.jobs > 0 {
            return None;
        }
        if let Some((_, error)) = self.failure.take() {
            return Some(Err(error));
        }
        Some(Ok(self.answer()))
    }

    fn job_done<S: ReadSink<'a>>(&mut self, done: JobDone, out: &mut S) {
        match done {
            JobDone::Value { idx, value } => self.value_done(idx, value),
            JobDone::BlobsShared { taken } => {
                for (idx, value) in taken {
                    self.value_done(idx, value.map(Some));
                }
            }
            JobDone::MergeLocated { tag, located } => self.merge_located(tag, located, out),
            done => {
                if let Some(tables) = &mut self.tables {
                    tables.job_done(done, out);
                } else if let JobDone::Opened { tag, file } = done {
                    self.blob_opened(tag, file, out);
                } else {
                    debug_assert!(false, "a job handed back to a read that did not ask for it");
                }
            }
        }
    }

    // The levels are read before any value is, so a read back while they
    // are being read is theirs, and one back after is a value's.
    fn read_done(&mut self, done: crate::fs::ReadDone) {
        if let Some(tables) = &mut self.tables {
            tables.read_done(done);
        } else {
            self.value_read_done(done);
        }
    }
}
