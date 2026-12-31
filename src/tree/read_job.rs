// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! What a read is about and what it asks its driver for. A read holds its
//! context (the version it reads, its keys, how a version becomes a value)
//! and hands out block reads and jobs; a job names tables by their place in
//! the version and keys by their index, so it holds no borrow and can be
//! carried out on any thread against the same context.

use super::Tree;
use crate::comparator::SharedComparator;
use crate::merge_operator::MergeOperator;
use crate::table::probe_stats::PlanCounts;
use crate::table::{BlockHandle, BlockTaskPlan};
use crate::version::{SnapshotRef, Version};
use crate::{InternalValue, SeqNo, Table, UserValue, fs::FsFile};
use alloc::sync::Arc;
use alloc::vec::Vec;

/// How a key's newest version becomes its value.
pub(crate) enum Values {
    /// Stored inline: the version is the value.
    Inline,
    /// A blob tree's: an indirection is followed into the value log.
    Blob(crate::blob_tree::BlobSource),
}

/// What a read is about: the version it holds for its whole life, its keys,
/// and how it reads them.
pub(crate) struct ReadCtx<K> {
    pub super_version: SnapshotRef,
    pub keys: Vec<K>,
    pub seqno: SeqNo,
    pub comparator: SharedComparator,
    pub merge_operator: Option<Arc<dyn MergeOperator>>,
    /// Where a merge reads a base kept in the value log; set for a blob
    /// tree and its index.
    pub merge_base: Option<crate::blob_tree::BlobSource>,
    pub values: Values,
    /// The most filter and index bytes a level's staged read holds.
    pub metadata_budget: u64,
}

impl<K: AsRef<[u8]>> ReadCtx<K> {
    /// The version the read holds.
    pub(super) fn version(&self) -> &Version {
        &self.super_version.version
    }

    /// The key at `idx`; empty for an index no key has, which no read hands
    /// out.
    pub(super) fn key(&self, idx: usize) -> &[u8] {
        self.keys.get(idx).map_or(&[], AsRef::as_ref)
    }
}

/// A table's place in a version: its level, its run in the level, and its
/// position in the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TableAt {
    pub(super) level: usize,
    pub(super) run: usize,
    pub(super) pos: usize,
}

impl TableAt {
    /// The table at this place in `version`.
    pub(super) fn table(self, version: &Version) -> Option<&Table> {
        version.level(self.level)?.get(self.run)?.get(self.pos)
    }
}

/// A table no longer at the place a job names: the job's version is the
/// one it was planned against, so this is a defect, reported rather than
/// panicking.
fn misplaced() -> crate::Error {
    crate::Error::Io(crate::io::Error::new(
        crate::io::ErrorKind::Other,
        "a read job names a table its version does not hold",
    ))
}

/// A block read: `buf` filled whole from `file` at `offset`, and handed back
/// with `tag`.
pub(super) struct BlockRequest<'a> {
    pub(super) tag: usize,
    /// The backend `file` was opened through, whose queue takes the read.
    pub(super) fs: &'a Arc<dyn crate::fs::Fs>,
    /// The cache the block is read for, whose load-time estimate the wait
    /// for it is timed into.
    pub(super) cache: &'a crate::cache::Cache,
    pub(super) file: Arc<dyn FsFile>,
    pub(super) offset: u64,
    pub(super) buf: crate::fs::QueuedBuf,
}

/// Work a read asks for that is not one block read: it may block, so its
/// driver runs it wherever it likes, against the read's context, and hands
/// back what [`Self::run`] returns.
pub(super) enum Job {
    /// Opens a table's file.
    Open { tag: usize, table: TableAt },
    /// Plans a table serially for the keys of `keys`: its blocks need the
    /// load path, or a stage of it failed.
    Plan {
        at: usize,
        table: TableAt,
        keys: Vec<(usize, u64)>,
    },
    /// Reads the keys of the batch that fall in a columnar group, named by
    /// their indices in `keys`, through the group's pages at `seqno`, the
    /// table's own: no block is built.
    #[cfg(feature = "columnar")]
    Load {
        index: usize,
        table: TableAt,
        handle: BlockHandle,
        seqno: crate::SeqNo,
        keys: Vec<usize>,
    },
    /// Resolves the keys of `remaining` against a level key by key, run by
    /// run: the level's staged resolve could not plan a table of it or read
    /// a block of its plan.
    Serial {
        level: usize,
        remaining: Vec<(usize, u64)>,
    },
    /// Resolves the merge operands of the key at `idx`, reading every
    /// version of it below the newest.
    Merge { idx: usize },
    /// Reads the key at `idx` on its own, failing when its answer was lost to
    /// damage.
    Checked { idx: usize },
    /// Reads the value the indirection `item`, the newest version of the key
    /// at `idx`, points to in the value log.
    Blob { idx: usize, item: InternalValue },
    /// Takes the values other reads are loading, as they come: for each, its
    /// key's index, its indirection and its hold on that read.
    BlobsShared {
        later: Vec<(usize, InternalValue, crate::cache::SharedBlob)>,
    },
    /// Opens the blob file `blob_file` for the value read tagged `tag`.
    OpenBlob {
        tag: usize,
        blob_file: crate::vlog::BlobFileId,
    },
    /// Asks `table`'s filters about the key at `idx` for the merge tagged
    /// `tag`, and finds the data blocks of the table that can hold its
    /// versions, for the read to bring in.
    MergeLocate {
        tag: usize,
        idx: usize,
        table: TableAt,
    },
    /// Resolves the merge of the key at `idx` from what its walk read: a base
    /// kept in the value log is read here.
    MergeFinish {
        idx: usize,
        read: crate::range::MergeRead,
    },
}

/// What [`Job::MergeLocate`] found.
pub(super) enum MergeLocated {
    /// The table's versions of the key, newest first, read already: the
    /// filter ruled the table out, or the table is read through its own
    /// reader (a Page-ECC, columnar or restricted one).
    Versions(Vec<InternalValue>),
    /// The data blocks that can hold its versions, and the file they are
    /// read through; their versions are taken out once they are in hand,
    /// and `filter`'s false positive settled.
    Blocks {
        filter: crate::range::TableFilter,
        file: Arc<dyn FsFile>,
        blocks: Vec<BlockHandle>,
    },
}

/// A finished [`Job`].
pub(super) enum JobDone {
    Opened {
        tag: usize,
        file: crate::Result<Arc<dyn FsFile>>,
    },
    Planned {
        at: usize,
        plan: crate::Result<Option<BlockTaskPlan>>,
        tally: PlanCounts,
    },
    /// The versions [`Job::Load`] found of the keys it named, by key index.
    #[cfg(feature = "columnar")]
    Loaded {
        index: usize,
        entries: crate::Result<Vec<(usize, InternalValue)>>,
    },
    Serial {
        result: crate::Result<super::tables_read::SerialLevel>,
    },
    /// The value of the key at `idx`, from a merge or a blob read.
    Value {
        idx: usize,
        value: crate::Result<Option<UserValue>>,
    },
    /// The values [`Job::BlobsShared`] took, each with its key's index.
    BlobsShared {
        taken: Vec<(usize, crate::Result<UserValue>)>,
    },
    /// A table of the merge tagged `tag`, located.
    MergeLocated {
        tag: usize,
        located: crate::Result<MergeLocated>,
    },
}

impl Job {
    /// Carries the job out on the calling thread, against the context of the
    /// read that asked for it.
    pub(super) fn run<K: AsRef<[u8]>>(self, ctx: &ReadCtx<K>) -> JobDone {
        let version = ctx.version();
        match self {
            Self::Open { tag, table } => JobDone::Opened {
                tag,
                file: table
                    .table(version)
                    .ok_or_else(misplaced)
                    .and_then(Table::open_file),
            },
            Self::Plan { at, table, keys } => {
                let mut tally = PlanCounts::default();
                let batch: Vec<(&[u8], u64)> = keys
                    .iter()
                    .map(|&(idx, hash)| (ctx.key(idx), hash))
                    .collect();
                let plan = table
                    .table(version)
                    .ok_or_else(misplaced)
                    .and_then(|table| table.plan_block_tasks(&batch, ctx.seqno, &mut tally));
                JobDone::Planned { at, plan, tally }
            }
            #[cfg(feature = "columnar")]
            Self::Load {
                index,
                table,
                handle,
                seqno,
                keys,
            } => JobDone::Loaded {
                index,
                entries: table
                    .table(version)
                    .ok_or_else(misplaced)
                    .and_then(|table| {
                        // One group per job: nothing else of the lookup
                        // shares its file here.
                        let fd = crate::table::util::LookupFd::default();
                        let mut entries = Vec::with_capacity(keys.len());
                        table.columnar_point_entries(
                            &handle,
                            keys.len(),
                            |n| keys.get(n).map_or(&[][..], |&idx| ctx.key(idx)),
                            seqno,
                            &fd,
                            |n, item| entries.extend(keys.get(n).map(|&idx| (idx, item))),
                        )?;
                        Ok(entries)
                    }),
            },
            Self::Serial { level, remaining } => JobDone::Serial {
                result: version.level(level).ok_or_else(misplaced).and_then(|on| {
                    Tree::resolve_level_serially(
                        level == 0,
                        on,
                        remaining,
                        &ctx.keys,
                        ctx.seqno,
                        ctx.comparator.as_ref(),
                    )
                }),
            },
            Self::Merge { idx } => JobDone::Value {
                idx,
                value: match &ctx.merge_operator {
                    Some(merge_operator) => Tree::resolve_point_merge(
                        &ctx.super_version,
                        ctx.key(idx),
                        ctx.seqno,
                        merge_operator,
                        ctx.merge_base.as_ref(),
                    ),
                    None => Err(misplaced()),
                },
            },
            Self::Checked { idx } => JobDone::Value {
                idx,
                value: Self::read_alone(ctx, ctx.key(idx)),
            },
            Self::Blob { idx, item } => JobDone::Value {
                idx,
                value: match &ctx.values {
                    Values::Blob(source) => source.value(version, item).map(Some),
                    Values::Inline => Ok(Some(item.value)),
                },
            },
            Self::BlobsShared { later } => JobDone::BlobsShared {
                taken: match &ctx.values {
                    Values::Blob(source) => source.take_shared(version, later),
                    Values::Inline => Vec::new(),
                },
            },
            Self::OpenBlob { tag, blob_file } => JobDone::Opened {
                tag,
                file: match (&ctx.values, version.blob_files.get(blob_file)) {
                    (Values::Blob(source), Some(blob_file)) => source.open_blob_file(blob_file),
                    _ => Err(misplaced()),
                },
            },
            Self::MergeLocate { tag, idx, table } => JobDone::MergeLocated {
                tag,
                located: table
                    .table(version)
                    .ok_or_else(misplaced)
                    .and_then(|table| locate(table, ctx.key(idx), ctx.seqno)),
            },
            Self::MergeFinish { idx, read } => JobDone::Value {
                idx,
                value: match &ctx.merge_operator {
                    Some(operator) => read
                        .finish(&ctx.super_version, operator, ctx.merge_base.as_ref())
                        .and_then(|entry| {
                            entry
                                .map(|entry| {
                                    Tree::merged_value(
                                        &ctx.super_version,
                                        entry,
                                        ctx.merge_base.as_ref(),
                                    )
                                })
                                .transpose()
                        }),
                    None => Err(misplaced()),
                },
            },
        }
    }

    /// The value of `key` as a read of it alone answers.
    fn read_alone<K: AsRef<[u8]>>(
        ctx: &ReadCtx<K>,
        key: &[u8],
    ) -> crate::Result<Option<UserValue>> {
        let Some(entry) = Tree::get_internal_entry_from_version(
            &ctx.super_version,
            key,
            ctx.seqno,
            ctx.comparator.as_ref(),
        )?
        else {
            return Ok(None);
        };
        match (&ctx.merge_operator, &ctx.values) {
            (Some(merge_operator), _) if entry.key.value_type.is_merge_operand() => {
                Tree::resolve_point_merge(
                    &ctx.super_version,
                    key,
                    ctx.seqno,
                    merge_operator,
                    ctx.merge_base.as_ref(),
                )
            }
            (_, Values::Blob(source)) => source.value(ctx.version(), entry).map(Some),
            (_, Values::Inline) if entry.key.value_type.is_damaged() => Err(entry.key.damaged()),
            (_, Values::Inline) => Ok(Some(entry.value)),
        }
    }
}

/// Asks `table`'s filters about `key`, counting the probe, and either reads
/// the table's versions of it at `seqno` here, through the table's reader,
/// or finds the data blocks that can hold them, for the batch to read: a
/// table the filter rules out has none, and a Page-ECC or columnar table's
/// blocks, or a restricted table's, are read through the reader that loads,
/// rebuilds and bounds them.
///
/// # Errors
///
/// The versions, the index or the file fail to read.
fn locate(table: &Table, key: &[u8], seqno: SeqNo) -> crate::Result<MergeLocated> {
    let filter = crate::range::TableFilter::of(table, key);
    if filter.absent() || table.is_chunk_special() || table.is_restricted() {
        let mut versions = Vec::new();
        for version in filter.versions(table, key, seqno) {
            let version = version?;
            // Older versions are hidden by the first base.
            let base = !version.key.value_type.is_merge_operand();
            versions.push(version);
            if base {
                break;
            }
        }
        return Ok(MergeLocated::Versions(versions));
    }
    let (file, blocks) = table.key_blocks(key)?;
    Ok(MergeLocated::Blocks {
        filter,
        file,
        blocks,
    })
}

/// Where a read's asks go as it makes them. A driver that submits a block
/// read the moment it is asked for takes it here directly, with no list in
/// between; a job is carried out only after the pass that asked for it,
/// since it hands its result back to the read.
pub(super) trait ReadSink<'a> {
    /// Takes a job the read asks for.
    fn job(&mut self, job: Job);

    /// Takes a block read the read asks for.
    fn read(&mut self, read: BlockRequest<'a>);

    /// Whether the read may lead the cold loads of the blocks it asks for,
    /// so a point read missing one meanwhile waits for it. Only a driver that
    /// completes the reads it is handed on its own, on one thread, may: a read
    /// a caller resumes at will could hold a lead for as long as it likes.
    fn leads_loads(&self) -> bool {
        false
    }
}

/// What a read asks for, kept until its driver takes it: jobs, then reads.
pub(super) struct ReadWork<'a> {
    pub(super) jobs: Vec<Job>,
    pub(super) reads: Vec<BlockRequest<'a>>,
}

impl ReadWork<'_> {
    pub(super) const fn new() -> Self {
        Self {
            jobs: Vec::new(),
            reads: Vec::new(),
        }
    }
}

impl<'a> ReadSink<'a> for ReadWork<'a> {
    fn job(&mut self, job: Job) {
        self.jobs.push(job);
    }

    fn read(&mut self, read: BlockRequest<'a>) {
        self.reads.push(read);
    }
}

/// A read the caller drives: it asks for work through `pump`, and takes each
/// piece back as it finishes, until `pump` hands out its answer.
pub(super) trait ReadMachine<'a> {
    /// What the read answers once it is over.
    type Output;

    /// Moves the read on as far as what is back takes it, asking `out` for
    /// the work it needs next; `Some` once the read is over and nothing of it
    /// is out.
    fn pump<S: ReadSink<'a>>(&mut self, out: &mut S) -> Option<Self::Output>;

    /// Takes back a finished job, asking `out` for the work it unblocks: a
    /// file back is read through at once, without waiting for the next pump.
    fn job_done<S: ReadSink<'a>>(&mut self, done: JobDone, out: &mut S);

    /// Takes back a finished block read.
    fn read_done(&mut self, done: crate::fs::ReadDone);
}
