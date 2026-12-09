// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! One chunk of a level's data blocks as a machine: it point-reads the blocks
//! at hand, names the work the others need, and takes each block back as it
//! arrives. It never opens, reads or waits itself; whoever drives it carries
//! the work out.

use super::read_job::{BlockRequest, Job, ReadSink};
use super::{BlockTask, TaskBlock, Tree};
use crate::table::SpecialRead;
use crate::{InternalValue, TableId, fs::FsFile};
use alloc::sync::Arc;
use alloc::vec::Vec;

/// A table file a chunk's reads go through, by table.
pub(super) type ChunkFile = (TableId, Arc<dyn FsFile>);

/// A block to read whole into `buf` from `offset`, the block of task `index`,
/// from the file in `slot` of the chunk's files.
struct Fill {
    index: usize,
    slot: usize,
    offset: u64,
    buf: crate::fs::QueuedBuf,
}

/// The read of one chunk of block tasks for `keys`. The chunk's tasks are
/// not held: every call takes them again, and the indices it takes and hands
/// out are positions in them.
pub(super) struct ChunkRead<'k, K> {
    keys: &'k [K],
    /// The reads of the blocks the chunk lacks, in task order.
    fills: Vec<Fill>,
    /// The files those reads go through, once per table (a table's tasks are
    /// consecutive), `None` while a file is being opened.
    files: Vec<(TableId, Option<Arc<dyn FsFile>>)>,
    /// `(task index, key index, entry)` for every key found so far.
    hits: Vec<(usize, usize, InternalValue)>,
    /// The loads this chunk leads, by task index: published as each block is
    /// decoded, given up if the chunk ends before that.
    leads: Vec<(usize, crate::cache::BlockLead<'k>)>,
    /// The lowest task whose block failed to decode, and why: held rather than
    /// returned, so reads still in flight are not abandoned, and the lowest
    /// wins as a decode in task order would.
    decode_failure: Option<(usize, crate::Error)>,
}

impl<'k, K: AsRef<[u8]>> ChunkRead<'k, K> {
    /// Point-reads every task of `chunk` whose block is held, and asks `out`
    /// for the jobs the others need first: a Page-ECC or columnar table's
    /// load, handed back through [`Self::loaded`], and the files to open for
    /// the reads [`Self::take_reads`] then hands out, handed back through
    /// [`Self::opened`]. Returns the read and how many jobs it asked for.
    ///
    /// `carried` is the previous chunk's last file: taken over when this
    /// chunk's first read is from its table, and let go otherwise, before any
    /// file of this chunk is asked for.
    ///
    /// # Errors
    ///
    /// A held block's point read fails, or a block to read has a size no block
    /// of its table can have (refused before its buffer is allocated). A chunk
    /// that fails has asked for nothing.
    pub(super) fn start<'s>(
        chunk: &[BlockTask<'k>],
        task_keys: &[(usize, u64)],
        cached: &[TaskBlock],
        keys: &'k [K],
        carried: &mut Option<ChunkFile>,
        out: &mut impl ReadSink<'s>,
    ) -> crate::Result<(Self, usize)> {
        let mut read = Self {
            keys,
            fills: Vec::new(),
            files: Vec::new(),
            hits: Vec::new(),
            leads: Vec::new(),
            decode_failure: None,
        };
        // Whatever can fail comes first, so a failed chunk hands out no job.
        // The blocks to read are claimed, so a point read missing one of them
        // meanwhile waits for this chunk instead of reading it again.
        let lead = out.leads_loads();
        for (index, (task, block)) in chunk.iter().zip(cached).enumerate() {
            match block {
                TaskBlock::Held(block) => {
                    Tree::read_task_keys(task, task_keys, index, block, keys, &mut read.hits)?;
                }
                TaskBlock::Read => {
                    task.table.check_block_size(&task.handle)?;
                    if let Some(lead) = task.table.claim_batched_block(
                        &task.handle,
                        crate::table::block::BlockType::Data,
                        lead,
                    ) {
                        read.leads.push((index, lead));
                    }
                }
                TaskBlock::Load => {}
            }
        }
        // A Page-ECC or columnar block is read as bytes with the others where
        // its table can rebuild it from them, and loaded in a job where not.
        // A chunk with no such block, the common one, allocates nothing here.
        let special: Vec<Option<(u64, usize)>> =
            if cached.iter().any(|block| matches!(block, TaskBlock::Load)) {
                chunk
                    .iter()
                    .zip(cached)
                    .map(|(task, block)| match block {
                        TaskBlock::Load => match task.table.batched_special_read(&task.handle) {
                            SpecialRead::Bytes { offset, len } => Some((offset, len)),
                            SpecialRead::Load => None,
                        },
                        TaskBlock::Held(_) | TaskBlock::Read => None,
                    })
                    .collect()
            } else {
                Vec::new()
            };
        let special_of = |index: usize| special.get(index).copied().flatten();
        let mut jobs = 0usize;
        for (index, (task, block)) in chunk.iter().zip(cached).enumerate() {
            if matches!(block, TaskBlock::Load) && special_of(index).is_none() {
                // A columnar group is not rebuilt for the batch's keys: the
                // job reads them through the group's pages.
                let keys = if task.table.reads_keys_through_pages() {
                    task.keys(task_keys).iter().map(|&(idx, _)| idx).collect()
                } else {
                    Vec::new()
                };
                out.job(Job::Load {
                    index,
                    table: task.at,
                    handle: task.handle,
                    seqno: task.table_seqno,
                    keys,
                });
                jobs += 1;
            }
        }
        let mut carry = carried.take();
        for (index, (task, block)) in chunk.iter().zip(cached).enumerate() {
            let (offset, len) = match (block, special_of(index)) {
                // Its size is checked above.
                (TaskBlock::Read, _) => (*task.handle.offset(), task.handle.size() as usize),
                (TaskBlock::Load, Some(read)) => read,
                _ => continue,
            };
            let buf = crate::fs::QueuedBuf::new(len);
            let id = task.table.id();
            if read.files.last().is_none_or(|&(last, _)| last != id) {
                let file = match carry.take() {
                    Some((carried_id, file)) if carried_id == id => Some(file),
                    // Another table's file is let go before this one is asked
                    // for: a scrutinee left unbound lives to the end of the
                    // match.
                    other => {
                        drop(other);
                        out.job(Job::Open {
                            tag: read.files.len(),
                            table: task.at,
                        });
                        jobs += 1;
                        None
                    }
                };
                read.files.push((id, file));
            }
            read.fills.push(Fill {
                index,
                slot: read.files.len() - 1,
                offset,
                buf,
            });
        }
        Ok((read, jobs))
    }

    /// Takes back the file opened for the job tagged `slot`.
    pub(super) fn opened(&mut self, slot: usize, file: Arc<dyn FsFile>) {
        if let Some((_, held)) = self.files.get_mut(slot) {
            *held = Some(file);
        }
    }

    /// Hands `out` the reads of `chunk`'s blocks in task order, each tagged
    /// with its task's index, once every file asked for is back, and charges
    /// them as issued; returns how many. The last file is left in `carried`
    /// for the next chunk, which takes it when it goes on with the same table.
    ///
    /// # Errors
    ///
    /// A file a read goes through was never handed back; then no read is
    /// handed out.
    pub(super) fn take_reads<'a>(
        &mut self,
        chunk: &[BlockTask<'a>],
        carried: &mut Option<ChunkFile>,
        out: &mut impl ReadSink<'a>,
    ) -> crate::Result<usize> {
        let unopened = self.fills.iter().any(|fill| {
            chunk.get(fill.index).is_none()
                || !matches!(self.files.get(fill.slot), Some((_, Some(_))))
        });
        if unopened {
            return Err(crate::Error::Io(crate::io::Error::new(
                crate::io::ErrorKind::Other,
                "a chunk read was handed out before its file was opened",
            )));
        }
        let count = self.fills.len();
        for Fill {
            index,
            slot,
            offset,
            buf,
        } in core::mem::take(&mut self.fills)
        {
            let (Some(task), Some((_, Some(file)))) = (chunk.get(index), self.files.get(slot))
            else {
                unreachable!("every fill's task and file are checked above");
            };
            // These reads bypass the per-block load path that charges every
            // other read.
            let role = if task.special {
                task.table.special_read_role()
            } else {
                crate::table::block::BlockType::Data
            };
            task.table
                .record_batched_read(role, core::slice::from_ref(&task.handle));
            out.read(BlockRequest {
                tag: index,
                fs: &task.table.fs,
                cache: &task.table.cache,
                file: Arc::clone(file),
                offset,
                buf,
            });
        }
        *carried = core::mem::take(&mut self.files)
            .into_iter()
            .last()
            .and_then(|(id, file)| Some((id, file?)));
        Ok(count)
    }

    /// Takes back the load of task `index` of `chunk`: its block, whose keys
    /// are read here, or the versions the job found of them itself.
    ///
    /// # Errors
    ///
    /// The point read of the block fails.
    pub(super) fn loaded(
        &mut self,
        chunk: &[BlockTask<'_>],
        task_keys: &[(usize, u64)],
        index: usize,
        loaded: super::read_job::Loaded,
    ) -> crate::Result<()> {
        match loaded {
            super::read_job::Loaded::Entries(entries) => {
                self.hits
                    .extend(entries.into_iter().map(|(key, item)| (index, key, item)));
                Ok(())
            }
            super::read_job::Loaded::Block(block) => {
                let (Some(block), Some(task)) = (block, chunk.get(index)) else {
                    return Ok(());
                };
                Tree::read_task_keys(task, task_keys, index, &block, self.keys, &mut self.hits)
            }
        }
    }

    /// Takes back the read of task `index` of `chunk` as its on-disk `frame`:
    /// decoded (a Page-ECC or columnar block checked and rebuilt by its
    /// table), kept in the cache while it fits in `keep_room`, and
    /// point-read.
    pub(super) fn read(
        &mut self,
        chunk: &[BlockTask<'_>],
        task_keys: &[(usize, u64)],
        index: usize,
        frame: crate::Slice,
        keep_room: &mut u64,
    ) {
        let Some(task) = chunk.get(index) else {
            return;
        };
        let resolved = if task.special {
            self.read_special(task, task_keys, index, &frame, keep_room)
        } else {
            let lead = self
                .leads
                .iter()
                .position(|(at, _)| *at == index)
                .map(|at| self.leads.swap_remove(at).1);
            Tree::resolve_block_task(
                task,
                task_keys,
                index,
                frame,
                keep_room,
                lead,
                self.keys,
                &mut self.hits,
            )
        };
        if let Err(e) = resolved
            && self
                .decode_failure
                .as_ref()
                .is_none_or(|(held, _)| index < *held)
        {
            self.decode_failure = Some((index, e));
        }
    }

    /// Point-reads the keys of `task`, a Page-ECC or columnar table's, in the
    /// `frame` read for it. A columnar group's keys are read through its
    /// pages, taken from the frame: the group is not rebuilt into a row
    /// block. A Page-ECC block is decoded and its keys read in it.
    fn read_special(
        &mut self,
        task: &BlockTask<'_>,
        task_keys: &[(usize, u64)],
        index: usize,
        frame: &crate::Slice,
        keep_room: &mut u64,
    ) -> crate::Result<()> {
        #[cfg(feature = "columnar")]
        if task.table.reads_keys_through_pages() {
            let (keys, hits) = (self.keys, &mut self.hits);
            let own = task.keys(task_keys);
            return task.table.columnar_frame_entries(
                &task.handle,
                frame,
                own.len(),
                |n| {
                    own.get(n)
                        .and_then(|&(idx, _)| keys.get(idx))
                        .map_or(&[][..], AsRef::as_ref)
                },
                task.table_seqno,
                |n, item| {
                    if let Some(&(idx, _)) = own.get(n) {
                        hits.push((index, idx, item));
                    }
                },
            );
        }
        match task
            .table
            .decode_special_block(&task.handle, frame, keep_room)?
        {
            Some(block) => {
                Tree::read_task_keys(task, task_keys, index, &block, self.keys, &mut self.hits)
            }
            None => Ok(()),
        }
    }

    /// Applies what `chunk` found once every block is back, keeping the
    /// highest-seqno hit per key in `results`, and adds the `(table, key)`
    /// pairs a read found to `found` when it is kept.
    ///
    /// Hits are applied in task order: tasks follow the level's runs newest
    /// first, and at an equal seqno the first task's entry is the one a
    /// single-key read returns, whatever order the blocks arrived in.
    ///
    /// # Errors
    ///
    /// The lowest task whose block failed to decode.
    pub(super) fn finish(
        self,
        chunk: &[BlockTask<'_>],
        results: &mut [Option<InternalValue>],
        found: Option<&mut Vec<(crate::TableId, usize)>>,
    ) -> crate::Result<()> {
        let Self {
            mut hits,
            decode_failure,
            ..
        } = self;
        if let Some((_, e)) = decode_failure {
            return Err(e);
        }
        // A task holds each key once, so only the order across tasks matters.
        hits.sort_unstable_by_key(|&(task, _, _)| task);
        if let Some(found) = found {
            found.extend(
                hits.iter()
                    .filter_map(|&(task, kidx, _)| Some((chunk.get(task)?.table.id(), kidx))),
            );
        }
        for (_, kidx, item) in hits {
            Tree::keep_highest(results, kidx, item);
        }
        Ok(())
    }
}
