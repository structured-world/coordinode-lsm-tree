// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! The staged read of a level's tables as a machine: it decides which filter
//! and index blocks each table needs next and takes them back as they arrive,
//! and never submits, reads or waits itself. Whoever drives it carries the
//! reads out and hands each result back.

use super::level_at_hand::TableSpan;
use super::read_job::{BlockRequest, Job, ReadSink, TableAt};
use super::{BlockTask, LevelRead, LevelTable, LevelTasks, TaskKeys, Tree};
use crate::table::planned::PlannedBlocks;
use crate::table::probe_stats::PlanCounts;
use crate::table::staged::{StagedPlan, StagedRead, StagedStart};
use crate::{SeqNo, Table, table::BlockHandle};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::ops::Range;

/// A table left to the serial planner, which is planned over its span of the
/// batch and handed back through [`LevelStages::planned`].
pub(super) struct StagePlan {
    pub(super) at: usize,
    pub(super) table: TableAt,
    pub(super) keys: Range<usize>,
}

/// Which tables' locators name the data blocks of the keys, sparing the reads
/// of index blocks.
#[derive(Clone, Copy)]
enum Locators {
    /// Every table's: a key its block does not hold is looked for again, and
    /// no other table of the level holds it.
    All,
    /// Those of the tables whose newest versions the snapshot sees. Among
    /// several runs a version found only in a later look comes after the
    /// answers of older runs, and there it all but never happens: a table that
    /// holds the key holds its newest version in the block named.
    OfNewestSeen,
    /// None: the keys looked for again.
    Nones,
}

/// Tells that a staged read `failed`, for `why`, and its table goes to the
/// serial planner.
#[cold]
#[inline(never)]
fn left_to_planner(failed: &str, why: &dyn core::fmt::Display) {
    log::debug!("a staged level read {failed}, it is planned serially: {why}");
}

/// A key that the block named for it, by its table's locator or by a cached
/// index, does not hold.
pub(super) struct Elsewhere<'a> {
    pub(super) table: &'a Table,
    pub(super) at: TableAt,
    pub(super) key: (usize, u64),
}

/// The staged read of a level's `tables` for their spans of `batch`.
pub(super) struct LevelStages<'a> {
    tables: Vec<LevelTable<'a>>,
    locators: Locators,
    batch: Vec<(&'a [u8], u64)>,
    seqno: SeqNo,
    metadata_budget: u64,
    /// What each read asked for is for: its tag is its position here.
    asked: Vec<(usize, BlockHandle)>,
    /// At most as many tables hold a file open for their stages as the
    /// descriptor cache keeps open: a level wider than that, read stage by
    /// stage all at once, would otherwise open a file per table and run the
    /// process out of descriptors. A table whose stages are over lets its
    /// file go and its place with it, so the tables waiting for a place
    /// always get one.
    open_cap: usize,
    /// Whether a table keeps its file once its stages are over, for its data
    /// blocks: when all the files the level can read fit under the cap.
    keep_files: bool,
    /// How many tables hold a place under the cap.
    in_stage: usize,
    /// The filter and index bytes every table holds together.
    meta_total: u64,
    /// Whether the last pass left a table waiting for a place under the cap,
    /// or for room under the budget.
    deferred: bool,
}

impl<'a> LevelStages<'a> {
    /// The staged read of `spans`, the tables of `level` in level order, for
    /// their keys of `remaining` (indices into `keys` with their filter
    /// hashes, in key order), at the snapshot `seqno`. Each table's read begins
    /// once it has a place to read in. Beside them the level reads up to
    /// `others` tables whose blocks are located already.
    #[expect(
        clippy::indexing_slicing,
        reason = "remaining's indices are valid key indices"
    )]
    pub(super) fn new<K: AsRef<[u8]>>(
        level: &crate::version::Level,
        spans: Vec<TableSpan<'a>>,
        others: usize,
        remaining: &[(usize, u64)],
        keys: &'a [K],
        seqno: SeqNo,
        metadata_budget: u64,
    ) -> Self {
        // The batch the level is read for, once: each table covers a span of
        // it, in every run alike.
        let batch: Vec<(&'a [u8], u64)> = remaining
            .iter()
            .map(|&(idx, hash)| (keys[idx].as_ref(), hash))
            .collect();
        let locators = if level.run_count() == 1 {
            Locators::All
        } else {
            Locators::OfNewestSeen
        };
        let mut stages = Self::of_spans(spans, locators, batch, seqno, metadata_budget);
        stages.keep_files = stages.tables.len() + others <= stages.open_cap;
        stages
    }

    /// The staged read that looks through the indexes for the keys of
    /// `elsewhere`, each in the one table named with it. Returned with the keys
    /// in the order its tables cover them.
    pub(super) fn looking_again<K: AsRef<[u8]>>(
        mut elsewhere: Vec<Elsewhere<'a>>,
        keys: &'a [K],
        comparator: &dyn crate::comparator::UserComparator,
        seqno: SeqNo,
        metadata_budget: u64,
    ) -> (Self, Vec<(usize, u64)>) {
        let key_of = |one: &Elsewhere<'_>| keys.get(one.key.0).map_or(&[][..], AsRef::as_ref);
        // Tables in level order, newest run first, and the keys of each in
        // key order: they come from the blocks named for them, in no order.
        elsewhere.sort_unstable_by(|a, b| {
            (a.at.run, a.at.pos)
                .cmp(&(b.at.run, b.at.pos))
                .then_with(|| comparator.compare(key_of(a), key_of(b)))
        });
        let mut spans: Vec<TableSpan<'a>> = Vec::with_capacity(elsewhere.len());
        for (key, one) in elsewhere.iter().enumerate() {
            TableSpan::add(&mut spans, one.table, one.at, key);
        }
        let batch = elsewhere
            .iter()
            .filter_map(|one| Some((keys.get(one.key.0)?.as_ref(), one.key.1)))
            .collect();
        let staged = elsewhere.iter().map(|one| one.key).collect();
        let stages = Self::of_spans(spans, Locators::Nones, batch, seqno, metadata_budget);
        (stages, staged)
    }

    fn of_spans(
        spans: Vec<TableSpan<'a>>,
        locators: Locators,
        batch: Vec<(&'a [u8], u64)>,
        seqno: SeqNo,
        metadata_budget: u64,
    ) -> Self {
        let tables: Vec<LevelTable<'a>> = spans
            .into_iter()
            .map(|TableSpan { table, at, keys }| LevelTable::new(table, at, keys))
            .collect();
        let open_cap = Tree::open_cap(tables.iter().map(|entry| entry.table));
        Self {
            keep_files: tables.len() <= open_cap,
            tables,
            locators,
            batch,
            seqno,
            metadata_budget,
            asked: Vec::new(),
            open_cap,
            in_stage: 0,
            meta_total: 0,
            deferred: false,
        }
    }

    /// Whether none of the level's tables waits on a read or an open.
    pub(super) fn idle(&self) -> bool {
        self.tables.iter().all(|entry| entry.waiting == 0)
    }

    /// Whether the last pass left a table waiting: one that will move once a
    /// table in flight is back, or once nothing is.
    pub(super) fn deferred(&self) -> bool {
        self.deferred
    }

    /// One pass over the level: every table with none of its blocks in flight
    /// moves on as far as the blocks it holds take it, and asks for the next
    /// stage's blocks once its read lacks some, as long as it has a place
    /// under the cap and room under the budget. The files to open and the
    /// reads asked for are appended to `out`.
    #[expect(
        clippy::indexing_slicing,
        reason = "`at` indexes the level's tables; a table's span lies in `batch`"
    )]
    pub(super) fn pump<S: ReadSink<'a>>(&mut self, out: &mut S) {
        self.deferred = false;
        // Whether a table before the one at hand holds metadata blocks: the
        // first that does is never held back, so the level advances.
        let mut held_before = false;
        for at in 0..self.tables.len() {
            let first_holder = !held_before;
            let entry = &mut self.tables[at];
            if entry.waiting > 0 {
                held_before = true;
                continue;
            }
            let keys = &self.batch[entry.keys.clone()];
            if matches!(entry.read, LevelRead::Pending) {
                if self.in_stage >= self.open_cap {
                    self.deferred = true;
                    continue;
                }
                let ask_locator = match self.locators {
                    Locators::All => true,
                    Locators::OfNewestSeen => entry.table.newest_seen_at(self.seqno),
                    Locators::Nones => false,
                };
                entry.read = match StagedRead::start(
                    entry.table,
                    keys,
                    self.seqno,
                    out.leads_loads(),
                    ask_locator,
                ) {
                    StagedStart::Nothing => LevelRead::Nothing,
                    StagedStart::Serial => LevelRead::Serial,
                    StagedStart::Staged(read) => LevelRead::Staged(read),
                };
            }
            // Whether the table's next stage is to be read through the file it
            // holds.
            let mut ask = false;
            while let LevelRead::Staged(read) = &mut entry.read
                && !read.is_done()
            {
                let (_, need) = read.need();
                if need.is_empty() {
                    // A stage passed lets go of the blocks it alone read.
                    if read.advance(keys).is_ok() {
                        entry.meta.settle(&mut self.meta_total, read.held_bytes());
                    } else {
                        entry.read = LevelRead::Serial;
                        entry.meta.settle(&mut self.meta_total, 0);
                    }
                    continue;
                }
                let table: &'a Table = entry.table;
                // A table with no place under the cap waits before any of its
                // stage's buffers is allocated: it is passed over again on
                // every pass until a place frees. This never holds back the
                // first table holding blocks while the places are taken by
                // tables after it: a table starts only with a place free and
                // asks for its file in the same visit unless it is not the
                // first holder, and a holder before it gives its place back at
                // its own visit, earlier in the pass, the moment it is over.
                if entry.file.is_none() && self.in_stage >= self.open_cap {
                    self.deferred = true;
                    entry.passed_over = true;
                    break;
                }
                // Nor is any allocated for a stage past the budget, unless no
                // table before this one holds blocks: then it goes on even
                // alone above the budget, or the level would stop.
                let mut asked_bytes: u64 = need.iter().map(|handle| u64::from(handle.size())).sum();
                if !first_holder && self.meta_total + asked_bytes > self.metadata_budget {
                    self.deferred = true;
                    entry.passed_over = true;
                    break;
                }
                // A size no block can have is refused before any buffer is
                // allocated for it, or its file opened; the serial planner then
                // reports the corruption as the load path does.
                if need
                    .iter()
                    .any(|handle| table.check_block_size(handle).is_err())
                {
                    entry.read = LevelRead::Serial;
                    entry.meta.settle(&mut self.meta_total, 0);
                    break;
                }
                // A table's file is opened before its first stage is read, and
                // held for every later one. The stage's bytes count as in
                // flight while it is opened, so the tables after it see the
                // level as they would with its reads out; its reads are asked
                // for the moment the file is back.
                // Admitted: the blocks other reads cached while the stage
                // waited are held, and the loads of the rest are claimed now,
                // not when they were found, so a deferred stage leads none.
                if core::mem::take(&mut entry.passed_over) {
                    read.take_cached();
                    let (_, need) = read.need();
                    if need.is_empty() {
                        continue;
                    }
                    asked_bytes = need.iter().map(|handle| u64::from(handle.size())).sum();
                }
                read.claim_loads();
                if entry.file.is_none() {
                    out.expect_jobs(self.batch.len() - entry.keys.start);
                    out.job(Job::Open {
                        tag: at,
                        table: entry.at,
                    });
                    entry.staged = true;
                    self.in_stage += 1;
                    entry.opening = asked_bytes;
                    entry.meta.in_flight += asked_bytes;
                    entry.meta.settle(&mut self.meta_total, read.held_bytes());
                    entry.waiting += 1;
                    break;
                }
                ask = true;
                break;
            }
            if ask {
                self.ask_stage(at, out);
            }
            let entry = &mut self.tables[at];
            // A table whose stages are over, or that is left to the serial
            // planner, lets its file go on a level wider than the cap: its
            // data blocks are then read through the file their chunk opens,
            // and holding this one would keep a descriptor per table of the
            // level open until the whole level is read.
            if entry.waiting == 0 && entry.read.is_over() {
                if !self.keep_files {
                    entry.file = None;
                }
                if entry.staged {
                    entry.staged = false;
                    self.in_stage -= 1;
                }
                // Planned, or left to the serial planner: the blocks its
                // stages held are its read's no more.
                entry.meta.settle(&mut self.meta_total, 0);
            }
            held_before |= entry.meta.held > 0;
        }
    }

    /// Asks `out` for the reads of the stage the table at `at` lacks, through
    /// the file it holds; the pass that reached the stage admitted it under
    /// the cap and the budget. Both callers hold a staged read with its file:
    /// `pump` asks in the visit that found both, `opened` just took the file
    /// back, and no pass changes a table's read while its open is out.
    #[expect(clippy::indexing_slicing, reason = "`at` indexes the level's tables")]
    fn ask_stage<S: ReadSink<'a>>(&mut self, at: usize, out: &mut S) {
        let entry = &mut self.tables[at];
        if let (LevelRead::Staged(read), Some(file)) = (&entry.read, &entry.file) {
            let table: &'a Table = entry.table;
            let (block_type, need) = read.need();
            let asked_bytes: u64 = need.iter().map(|handle| u64::from(handle.size())).sum();
            table.record_batched_read(block_type, need);
            entry.meta.in_flight += asked_bytes;
            entry.meta.settle(&mut self.meta_total, read.held_bytes());
            if self.asked.capacity() == 0 {
                // A stage reads at most a block a key, whatever tables ask.
                self.asked.reserve(self.batch.len());
                out.expect_reads(self.batch.len());
            }
            for handle in need {
                out.read(BlockRequest {
                    tag: self.asked.len(),
                    fs: &table.fs,
                    cache: &table.cache,
                    file: Arc::clone(file),
                    offset: *handle.offset(),
                    buf: crate::fs::QueuedBuf::new(handle.size() as usize),
                    // Only values and data blocks are read in parts.
                    parts: 1,
                });
                self.asked.push((at, *handle));
                // Counted once the request is out: an unwind in the loop
                // leaves only the requests already asked waiting, so a read a
                // caller keeps after a caught panic still completes them and
                // moves on.
                entry.waiting += 1;
            }
        }
    }

    /// Takes back the file of the table at `at`, opened for its next stage,
    /// and asks `out` for that stage's reads at once. A table whose file does
    /// not open is planned serially.
    #[expect(
        clippy::indexing_slicing,
        reason = "`at` tagged an open job of this level, which indexes its tables"
    )]
    pub(super) fn opened<S: ReadSink<'a>>(
        &mut self,
        at: usize,
        file: crate::Result<Arc<dyn crate::fs::FsFile>>,
        out: &mut S,
    ) {
        let entry = &mut self.tables[at];
        entry.waiting -= 1;
        entry.meta.in_flight -= core::mem::take(&mut entry.opening);
        match file {
            Ok(file) => {
                entry.file = Some(file);
                self.ask_stage(at, out);
            }
            Err(error) => {
                left_to_planner("could not open a table", &error);
                entry.read = LevelRead::Serial;
                entry.meta.settle(&mut self.meta_total, 0);
            }
        }
    }

    /// Takes back the read tagged `tag`: `result` is how it went, and `buf`
    /// holds the block when it went well. A read that loses a block is
    /// dropped, and its table planned serially.
    #[expect(
        clippy::indexing_slicing,
        reason = "a tag indexes `asked`, whose entries index the level's tables, by construction"
    )]
    pub(super) fn complete(
        &mut self,
        tag: usize,
        result: crate::io::Result<()>,
        buf: crate::fs::QueuedBuf,
    ) {
        let (at, handle) = self.asked[tag];
        let entry = &mut self.tables[at];
        entry.waiting -= 1;
        // Back from flight: held from here on decoded, if at all.
        entry.meta.in_flight -= u64::from(handle.size());
        let LevelRead::Staged(read) = &mut entry.read else {
            entry.meta.settle(&mut self.meta_total, 0);
            return;
        };
        let supplied = match result {
            // A read reported done and left short is a lost block too.
            Ok(()) => buf
                .into_slice()
                .is_some_and(|frame| read.supply(handle, frame).is_ok()),
            Err(error) => {
                left_to_planner("lost a block of a table", &error);
                false
            }
        };
        if supplied {
            let held = read.held_bytes();
            entry.meta.settle(&mut self.meta_total, held);
        } else {
            entry.read = LevelRead::Serial;
            entry.meta.settle(&mut self.meta_total, 0);
        }
    }

    /// Whether [`Self::serial_plans`] has any.
    pub(super) fn needs_plans(&self) -> bool {
        self.tables.iter().any(|entry| entry.read.needs_plan())
    }

    /// The tables the stages left to the serial planner, in level order, once
    /// no stage is in flight: those a stage gave up on, and any whose stages
    /// did not finish.
    pub(super) fn serial_plans(&self) -> Vec<StagePlan> {
        self.tables
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.read.needs_plan())
            .map(|(at, entry)| StagePlan {
                at,
                table: entry.at,
                keys: entry.keys.clone(),
            })
            .collect()
    }

    /// Takes back the serial plan of the table at `at`: `None` when it covers
    /// none of its keys, with the filter probes planning took in `tally`.
    pub(super) fn planned(
        &mut self,
        at: usize,
        plan: Option<crate::table::BlockTaskPlan>,
        tally: PlanCounts,
    ) {
        if let Some(entry) = self.tables.get_mut(at) {
            // No plan is an empty one, which allocates nothing.
            let (table_seqno, blocks): (SeqNo, PlannedBlocks) =
                plan.map_or_default(|(_, seqno, _, blocks)| (seqno, blocks));
            entry.read = LevelRead::Planned(table_seqno, blocks, tally);
        }
    }

    /// The level's data block tasks in level order, each with the indices
    /// into the caller's keys of the keys it reads, from the positions of
    /// `remaining` the batch was built from; and per table the filter probes
    /// planning took, not yet counted. They follow the tasks in `located`,
    /// planned before with keys of their own.
    #[expect(
        clippy::indexing_slicing,
        reason = "a plan's positions lie in its table's span, which lies in the batch built from `remaining`"
    )]
    pub(super) fn into_tasks(
        self,
        remaining: &[(usize, u64)],
        located: (Vec<BlockTask<'a>>, TaskKeys),
    ) -> LevelTasks<'a> {
        let (mut tasks, mut task_keys) = located;
        // Most keys are read in one block of their own.
        tasks.reserve(remaining.len());
        task_keys.reserve(remaining.len());
        let mut probes: Vec<(&'a Table, PlanCounts)> = Vec::with_capacity(self.tables.len());
        for LevelTable {
            table,
            at,
            keys,
            read,
            mut file,
            ..
        } in self.tables
        {
            let StagedPlan {
                table_seqno,
                located,
                blocks,
                mut tally,
            } = match read {
                LevelRead::Staged(read) => read.into_plan(),
                LevelRead::Planned(table_seqno, blocks, tally) => StagedPlan {
                    table_seqno,
                    located: PlannedBlocks::default(),
                    blocks,
                    tally,
                },
                LevelRead::Pending | LevelRead::Serial | LevelRead::Nothing => continue,
            };
            // Every key a block task reads passed the table's gates, once
            // however many blocks it is looked for in: blocks go in key
            // order, so a key read in two is the last of one and the first of
            // the next.
            let mut last = None;
            for &pos in blocks.iter().flat_map(|(_, positions)| positions) {
                debug_assert!(
                    last.is_none_or(|last| last <= pos),
                    "positions in key order"
                );
                if last != Some(pos) {
                    tally.point_reads += 1;
                }
                last = Some(pos);
            }
            if tally != PlanCounts::default() {
                probes.push((table, tally));
            }
            let special = table.is_chunk_special();
            tasks.reserve(located.len() + blocks.len());
            task_keys.reserve(located.key_count() + blocks.key_count());
            for (plan, located) in [(&located, true), (&blocks, false)] {
                for (handle, positions) in plan.iter() {
                    let start = task_keys.len();
                    task_keys.extend(positions.iter().map(|&pos| remaining[keys.start + pos]));
                    tasks.push(BlockTask {
                        table,
                        at,
                        handle,
                        table_seqno,
                        special,
                        located,
                        keys: start..task_keys.len(),
                        file: file.take(),
                    });
                }
            }
        }
        (tasks, task_keys, probes)
    }
}
