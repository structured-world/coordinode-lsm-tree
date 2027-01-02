// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The part of a level's resolve that waits for nothing: the keys whose blocks
//! the cache holds are answered where the blocks lie, as single reads answer
//! them, and so are those whose blocks the system holds in memory, where the
//! driver lets them be read. A key whose data block its table's locator or
//! cached index names goes straight to the read of that block, and only the
//! others go through the stages that overlap the reads of their filter and
//! index blocks.

use super::read_job::TableAt;
use super::{BlockTask, TaskKeys};
use crate::comparator::{DefaultUserComparator, UserComparator};
use crate::table::BlockHandle;
use crate::table::at_hand::{
    Asked, AtHand, Counted, GROUP, LastReads, MemoryReads, Place, get_group_at_hand,
};
use crate::table::probe_stats::PlanCounts;
use crate::value::KeyVersion;
use crate::version::{Level, Run};
use crate::{SeqNo, Table};
use alloc::vec::Vec;

/// What a batch asks every level for.
pub(super) struct Lookup<'k, K> {
    pub(super) keys: &'k [K],
    pub(super) comparator: &'k dyn UserComparator,
    /// The snapshot.
    pub(super) seqno: SeqNo,
}

/// The keys of a level the cache does not tell, as `(key index, filter hash)`
/// in the batch's order.
#[derive(Default)]
pub(super) struct NotTold<'a> {
    /// How many keys the cache did answer: the ones neither here nor among
    /// [`keys`](Self::keys) have no version in the level.
    pub(super) answered: usize,
    /// All of them.
    pub(super) keys: Vec<(usize, u64)>,
    /// The ones the stages are to locate.
    pub(super) staged: Vec<(usize, u64)>,
    /// The tables those fall in, each with its span of `staged`.
    pub(super) spans: Vec<TableSpan<'a>>,
    /// The reads of the blocks the locators or the indexes named for the
    /// others.
    pub(super) located: Vec<BlockTask<'a>>,
    pub(super) located_keys: TaskKeys,
}

impl<'a> NotTold<'a> {
    /// Makes one read of each block `located` names, for all of its keys.
    fn read_located(&mut self, mut located: Vec<LocatedKey<'a>>, seqno: SeqNo) {
        // By place in the level, not by key: the keys of a block need only be
        // together, and the reads of a file then go forward.
        located.sort_unstable_by_key(|key| (key.at.pos, *key.handle.offset()));
        // The blocks the stages find for the other keys join these.
        let keys = located.len() + self.staged.len();
        self.located_keys.reserve(keys);
        self.located.reserve(keys);
        for LocatedKey {
            key,
            table,
            at,
            handle,
        } in located
        {
            let start = self.located_keys.len();
            self.located_keys.push(key);
            if let Some(last) = self.located.last_mut()
                && last.at.pos == at.pos
                && last.handle.offset() == handle.offset()
            {
                last.keys.end = self.located_keys.len();
                continue;
            }
            self.located.push(BlockTask {
                table,
                at,
                handle,
                table_seqno: seqno - table.global_seqno(),
                special: false,
                located: true,
                keys: start..self.located_keys.len(),
                file: None,
            });
        }
    }
}

/// A table of a level and the consecutive keys of a batch that fall in it.
pub(super) struct TableSpan<'a> {
    pub(super) table: &'a Table,
    pub(super) at: TableAt,
    pub(super) keys: core::ops::Range<usize>,
}

impl<'a> TableSpan<'a> {
    /// Adds the key at `key` of the batch, which falls in `table`, to the last
    /// of `spans` if that is the table's, or to one of its own.
    pub(super) fn add(spans: &mut Vec<Self>, table: &'a Table, at: TableAt, key: usize) {
        if let Some(last) = spans.last_mut()
            && last.at == at
        {
            last.keys.end = key + 1;
            return;
        }
        spans.push(Self {
            table,
            at,
            keys: key..key + 1,
        });
    }
}

/// A key of a one-run level with the data block its table's locator or index
/// names.
struct LocatedKey<'a> {
    key: (usize, u64),
    table: &'a Table,
    at: TableAt,
    handle: BlockHandle,
}

/// Where the keys of a batch are in one run. They come in order, so each is
/// looked for from the table the one before it was found at.
struct RunCursor<'a, 'c> {
    run: &'a Run<Table>,
    /// The order of the keys, where it is not that of their bytes: asked once
    /// for the cursor, in place of a call for every comparison.
    own_order: Option<&'c dyn UserComparator>,
    /// The first table not ending before the last key; `None` before the
    /// first.
    pos: Option<usize>,
    /// That table, if the last key falls in it.
    place: Option<Place<'a>>,
    /// The tables of the run there are for each key.
    stride: usize,
}

impl<'a, 'c> RunCursor<'a, 'c> {
    /// Before the first of `keys` keys, which `comparator` orders.
    fn new(run: &'a Run<Table>, keys: usize, comparator: &'c dyn UserComparator) -> Self {
        Self {
            run,
            own_order: (!comparator.is_lexicographic()).then_some(comparator),
            pos: None,
            place: None,
            stride: run.len() / keys.max(1),
        }
    }

    /// Moves on to `key`, which no earlier key is past, and returns the table
    /// it falls in.
    #[inline]
    fn seek(&mut self, key: &[u8]) -> Option<Place<'a>> {
        match self.own_order {
            None => self.seek_by(key, &DefaultUserComparator),
            Some(comparator) => self.seek_by(key, comparator),
        }
    }

    /// [`Self::seek`] in the order of `comparator`.
    #[inline]
    fn seek_by<C: UserComparator + ?Sized>(
        &mut self,
        key: &[u8],
        comparator: &C,
    ) -> Option<Place<'a>> {
        use core::cmp::Ordering;

        let from = match self.pos {
            None => 0,
            Some(pos) => {
                let last = self.run.get(pos)?.metadata.key_range.max();
                if comparator.compare(key, last) == Ordering::Greater {
                    pos + 1
                } else if self.place.is_some() {
                    return self.place;
                } else {
                    // The key before lay in the gap in front of this table.
                    pos
                }
            }
        };
        let pos = if self.pos == Some(from) {
            from
        } else {
            self.run.seek_from(key, from, self.stride, comparator)
        };
        self.pos = Some(pos);
        self.place = self
            .run
            .get(pos)
            .filter(|table| {
                comparator.compare(table.metadata.key_range.min(), key) != Ordering::Greater
            })
            .map(|table| Place { table, pos });
        self.place
    }
}

/// The keys of `group` that `open` has a bit for at their positions, each with
/// the table it falls in of the run `cursor` goes through, kept from group to
/// group; those in none are left out.
#[inline]
#[expect(clippy::indexing_slicing, reason = "the keys of a group index `keys`")]
fn asked_of_run<'s, 'a, K: AsRef<[u8]>>(
    cursor: &'s mut RunCursor<'a, '_>,
    group: &'s [(usize, u64)],
    open: u32,
    keys: &'s [K],
) -> impl Iterator<Item = Asked<'a, 's>> {
    group
        .iter()
        .enumerate()
        .filter_map(move |(at, &(idx, hash))| {
            if open & (1 << at) == 0 {
                return None;
            }
            let key = keys[idx].as_ref();
            cursor.seek(key).map(|place| Asked {
                at,
                key,
                hash,
                place,
            })
        })
}

/// Counts what `table` told of a group, but for the keys of `left_out`.
fn count(table: &Table, counted: Counted, left_out: u32) {
    let counts = counted.plan(left_out);
    if counts != PlanCounts::default() {
        table.count_plan(counts);
    }
}

/// [`resolve_at_hand`] of a level of one run, whose keys are answered a group
/// at a time, whatever tables they fall in.
#[expect(
    clippy::indexing_slicing,
    reason = "the indices of `remaining` index `results`, and a position told of a group lies in it"
)]
fn resolve_run_at_hand<'a, K: AsRef<[u8]>>(
    run: &'a Run<Table>,
    level_idx: usize,
    remaining: &[(usize, u64)],
    lookup: &Lookup<'_, K>,
    results: &mut [Option<KeyVersion>],
    reads: &mut MemoryReads,
) -> NotTold<'a> {
    let &Lookup {
        keys,
        comparator,
        seqno,
    } = lookup;
    let mut not_told = NotTold::default();
    let mut located: Vec<LocatedKey<'a>> = Vec::new();
    let mut cursor = RunCursor::new(run, remaining.len(), comparator);
    // Where the keys told cold fall in the run, by position in the group.
    let mut cold_at = [0_usize; GROUP];
    let mut last = LastReads::default();
    for group in remaining.chunks(GROUP) {
        let asked = asked_of_run(&mut cursor, group, u32::MAX, keys);
        // A bit per key of the group, set in any order and read in the
        // group's.
        let (mut untold, mut staged) = (0_u32, 0_u32);
        get_group_at_hand(
            asked,
            seqno,
            reads,
            &mut last,
            |at_group, place, told| {
                let bit = 1 << at_group;
                match told {
                    AtHand::Found(item) => {
                        results[group[at_group].0] = Some(item);
                        not_told.answered += 1;
                    }
                    AtHand::Cold => {
                        untold |= bit;
                        staged |= bit;
                        cold_at[at_group] = place.pos;
                    }
                    AtHand::Located(handle) => {
                        untold |= bit;
                        if located.capacity() == 0 {
                            // Where one block is not cached, the others
                            // mostly are not.
                            located.reserve(remaining.len());
                        }
                        located.push(LocatedKey {
                            key: group[at_group],
                            table: place.table,
                            at: TableAt {
                                level: level_idx,
                                run: 0,
                                pos: place.pos,
                            },
                            handle,
                        });
                    }
                }
            },
            |table, counted| count(table, counted, 0),
        );
        if untold != 0 && not_told.keys.capacity() == 0 {
            not_told.keys.reserve(remaining.len());
        }
        if staged != 0 && not_told.staged.capacity() == 0 {
            not_told.staged.reserve(remaining.len());
            not_told.spans.reserve(remaining.len().min(run.len()));
        }
        while untold != 0 {
            let at_group = untold.trailing_zeros() as usize;
            untold &= untold - 1;
            not_told.keys.push(group[at_group]);
            if staged & (1 << at_group) != 0 {
                let pos = cold_at[at_group];
                let at = TableAt {
                    level: level_idx,
                    run: 0,
                    pos,
                };
                TableSpan::add(&mut not_told.spans, &run[pos], at, not_told.staged.len());
                not_told.staged.push(group[at_group]);
            }
        }
    }
    if !located.is_empty() {
        not_told.read_located(located, seqno);
    }
    not_told
}

/// Answers in `results` the keys of `remaining` (indices into `keys` with
/// their filter hashes, in key order and each once) that `level`, the version's
/// level `level_idx`, holds and the cache or `reads` can tell so, and returns
/// the ones they cannot tell. A key neither answered nor returned has no
/// version in the level.
pub(super) fn resolve_at_hand<'a, K: AsRef<[u8]>>(
    level: &'a Level,
    level_idx: usize,
    remaining: &[(usize, u64)],
    lookup: &Lookup<'_, K>,
    results: &mut [Option<KeyVersion>],
    reads: &mut MemoryReads,
) -> NotTold<'a> {
    let mut level_runs = level.iter();
    if let (Some(run), None) = (level_runs.next(), level_runs.next()) {
        resolve_run_at_hand(run, level_idx, remaining, lookup, results, reads)
    } else {
        resolve_runs_at_hand(level, level_idx, remaining, lookup, results, reads)
    }
}

/// [`resolve_at_hand`] of a level of several runs, out of line: it is as large
/// as that of one run, which most levels are.
#[inline(never)]
#[expect(
    clippy::indexing_slicing,
    reason = "the indices of `remaining` index `results`, and a position told of a group lies in it"
)]
fn resolve_runs_at_hand<'a, K: AsRef<[u8]>>(
    level: &'a Level,
    level_idx: usize,
    remaining: &[(usize, u64)],
    lookup: &Lookup<'_, K>,
    results: &mut [Option<KeyVersion>],
    reads: &mut MemoryReads,
) -> NotTold<'a> {
    let &Lookup {
        keys,
        comparator,
        seqno,
    } = lookup;
    let mut runs: Vec<(RunCursor<'a, '_>, LastReads)> = level
        .iter()
        .map(|run| {
            let cursor = RunCursor::new(run, remaining.len(), comparator);
            (cursor, LastReads::default())
        })
        .collect();
    let mut not_told = NotTold::default();
    // What each table told of the group at hand. Counted once every run was
    // asked: a key an older run cannot tell is read, and counted, elsewhere.
    let mut told_by: Vec<(&'a Table, Counted)> = Vec::new();

    for group in remaining.chunks(GROUP) {
        // A bit per key: those a further run may hold a newer version of,
        // those a run could not tell, and those a run answered.
        let mut open = u32::MAX;
        let (mut untold, mut found) = (0_u32, 0_u32);
        for (cursor, last) in &mut runs {
            let asked = asked_of_run(cursor, group, open, keys);
            get_group_at_hand(
                asked,
                seqno,
                reads,
                last,
                |at_group, _, told| {
                    let bit = 1 << at_group;
                    let newest = &mut results[group[at_group].0];
                    match told {
                        // Among several runs an answer waits for them all, in
                        // their order, which the stages keep: a block the
                        // locator names is not read ahead of them.
                        AtHand::Cold | AtHand::Located(_) => {
                            open &= !bit;
                            untold |= bit;
                            *newest = None;
                        }
                        AtHand::Found(item) => {
                            found |= bit;
                            // The runs go newest first: at an equal seqno the
                            // first one's version stands.
                            if newest
                                .as_ref()
                                .is_none_or(|newest| newest.seqno < item.seqno)
                            {
                                // A snapshot sees seqnos below its own: no
                                // other run holds a newer version than the
                                // one just under it.
                                if item.seqno.checked_add(1) == Some(seqno) {
                                    open &= !bit;
                                }
                                *newest = Some(item);
                            }
                        }
                    }
                },
                |table, counted| told_by.push((table, counted)),
            );
        }
        for &(table, counted) in &told_by {
            count(table, counted, untold);
        }
        told_by.clear();
        not_told.answered += (found & !untold).count_ones() as usize;
        while untold != 0 {
            let key = group[untold.trailing_zeros() as usize];
            untold &= untold - 1;
            not_told.keys.push(key);
            not_told.staged.push(key);
        }
    }
    // Every run is asked for the keys any of them could not tell.
    not_told.spans = spans_of_runs(level, level_idx, &not_told.staged, keys, comparator);
    not_told
}

/// The tables of every run of `level`, newest run first, that the keys of
/// `staged` fall in.
#[expect(clippy::indexing_slicing, reason = "the keys of a batch index `keys`")]
pub(super) fn spans_of_runs<'a, K: AsRef<[u8]>>(
    level: &'a Level,
    level_idx: usize,
    staged: &[(usize, u64)],
    keys: &[K],
    comparator: &dyn UserComparator,
) -> Vec<TableSpan<'a>> {
    let mut spans = Vec::new();
    for (run_idx, run) in level.iter().enumerate() {
        let mut cursor = RunCursor::new(run, staged.len(), comparator);
        for (key, &(idx, _)) in staged.iter().enumerate() {
            if let Some(Place { table, pos }) = cursor.seek(keys[idx].as_ref()) {
                let at = TableAt {
                    level: level_idx,
                    run: run_idx,
                    pos,
                };
                TableSpan::add(&mut spans, table, at, key);
            }
        }
    }
    spans
}

#[cfg(test)]
mod tests;
