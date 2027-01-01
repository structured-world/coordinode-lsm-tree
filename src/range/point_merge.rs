// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Merge resolution of one key, read source by source.
//!
//! The memtables are read first, then the tables that may hold a version of
//! the key or a range tombstone over it, newest first, by the highest seqno
//! each holds, as `RocksDB`'s `Version::Get` collects operands in its
//! `MergeContext`. Once a base is found (a value, a point tombstone, or a range
//! tombstone holding the key), a source whose highest seqno is below it holds
//! only versions the base hides and tombstones too old to hide anything the
//! merge reads, so neither is looked at. Ordering by seqno rather than by level
//! keeps the stop right where a deeper table holds newer data, as an ingestion
//! with caller-chosen seqnos can place it.
//!
//! [`MergeWalk`] holds that walk; a reader drives it table by table. A point
//! read does so on the calling thread ([`resolve_point_merge`]); a batched
//! read brings each table's blocks in with its other reads first, then reads
//! the versions the same way.

use super::{FilterAnswer, FilterQuery, filter_answer, seqno_filter, table_reader};
use crate::{
    InternalValue, SeqNo, UserKey, ValueType,
    blob_tree::BlobSource,
    key::InternalKey,
    memtable::Memtable,
    merge_operator::MergeOperator,
    mvcc_stream::{MvccStream, ValueLog},
    table::Table,
    version::SuperVersion,
};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
use core::ops::Bound;

/// A table to look at. A read holds one for every table that may matter to its
/// key, so the level and the run are kept as narrow as a version stores them.
#[derive(Clone, Copy)]
struct TableSource<'v> {
    highest_seqno: SeqNo,
    table: &'v Table,
    /// Its position in the run.
    pos: usize,
    /// Its run in the level.
    run: u32,
    /// Its place in the point read's order, memtables newest first, then the
    /// levels top down. Two sources holding the key at one seqno are ordered
    /// by it, which the highest seqno, taken over every key, cannot stand for.
    rank: u32,
    level: u8,
    /// Whether the key lies in its key range. Outside of it the table can only
    /// hold a range tombstone over the key: one reaching past that range.
    may_hold_key: bool,
}

/// The merge of one key, read source by source: [`Self::next_table`] hands
/// the next table out, [`Self::take_table`] takes its versions of the key, and
/// once no table is left [`Self::finish`] resolves them.
pub(crate) struct MergeWalk<'v> {
    super_version: &'v SuperVersion,
    key: UserKey,
    seqno: SeqNo,
    /// The tables to look at, the highest seqno first.
    tables: Vec<TableSource<'v>>,
    /// The next table to look at.
    next: usize,
    /// Each version with the rank of the source it was read from.
    entries: Vec<(u32, InternalValue)>,
    /// The seqno of the newest range tombstone over the key the read sees.
    hiding: Option<SeqNo>,
    /// The seqno of the newest base found: what is below it is hidden.
    floor: Option<SeqNo>,
    /// The table handed out and not taken back: where its versions start, and
    /// its rank.
    pending: Option<(usize, u32)>,
}

/// A table [`MergeWalk::next_table`] hands out, and its place in the version:
/// level, run in the level, position in the run.
pub(crate) struct MergeTable<'v> {
    pub table: &'v Table,
    pub at: (usize, usize, usize),
}

impl<'v> MergeWalk<'v> {
    /// The merge of `key` at `seqno` in `super_version`: the memtables are
    /// read, and the tables the base found there does not rule out are found
    /// and ordered, none looked at yet.
    pub(crate) fn new(super_version: &'v SuperVersion, key: &[u8], seqno: SeqNo) -> Self {
        let mut walk = Self {
            super_version,
            key: UserKey::from(key),
            seqno,
            tables: Vec::new(),
            next: 0,
            entries: Vec::new(),
            hiding: None,
            floor: None,
            pending: None,
        };
        let mut rank = 0;
        for memtable in core::iter::once(&super_version.active_memtable)
            .chain(super_version.sealed_memtables.iter().rev())
        {
            if let Some(highest) = memtable.get_highest_seqno()
                && !walk.is_below_floor(highest)
            {
                walk.take_memtable(memtable, rank);
            }
            rank += 1;
        }
        walk.find_tables(key, rank);
        walk
    }

    /// Whether a source of this highest seqno holds only what the base found
    /// so far hides.
    fn is_below_floor(&self, highest_seqno: SeqNo) -> bool {
        self.floor.is_some_and(|floor| highest_seqno < floor)
    }

    /// Takes the versions of the key `memtable` holds, and its range
    /// tombstones over it.
    fn take_memtable(&mut self, memtable: &Memtable, rank: u32) {
        let seqno = self.seqno;
        let entries_before = self.entries.len();
        let mut hiding = self.hiding;
        memtable.for_each_range_tombstone_containing(&self.key, |rt| {
            if rt.visible_at(seqno) {
                hiding = hiding.max(Some(rt.seqno));
            }
        });
        self.hiding = hiding;
        let range = (
            Bound::Included(InternalKey::bound(
                self.key.clone(),
                SeqNo::MAX,
                ValueType::Tombstone,
            )),
            Bound::Included(InternalKey::bound(self.key.clone(), 0, ValueType::Value)),
        );
        let Ok(()) = take_versions::<core::convert::Infallible>(
            memtable
                .range_entries(range)
                .filter(|entry| seqno_filter(entry.seqno(), seqno))
                .map(|entry| Ok(entry.internal_value())),
            rank,
            &mut self.entries,
        );
        self.raise_floor(entries_before);
    }

    /// Finds the tables to look at for `key`, ranked from `rank` on.
    fn find_tables(&mut self, key: &[u8], mut rank: u32) {
        let comparator = self.super_version.active_memtable.comparator.as_ref();
        let bounds = (Bound::Included(key), Bound::Included(key));
        // A version stores a level as a u8 and a run as a u32, so they fit. The
        // counter comes second: first, it is counted once past the last level.
        for (level, level_idx) in self.super_version.version.iter_levels().zip(0_u8..) {
            for (run, run_idx) in level.iter().zip(0_u32..) {
                let (lo, holding) = run
                    .range_overlap_indexes_cmp::<&[u8], _, _>(&bounds, comparator)
                    .and_then(|(lo, hi)| Some((lo, run.get(lo..=hi)?)))
                    .unwrap_or_default();
                let holding_at = lo..lo + holding.len();
                // A tombstone can reach past the key range of its table, so
                // the other tables of the run are found by what their
                // tombstones span.
                let (first, tables) = if run.holds_range_tombstones() {
                    (0, run.get(..).unwrap_or_default())
                } else {
                    (lo, holding)
                };
                for (pos, table) in (first..).zip(tables) {
                    let highest_seqno = table.get_highest_seqno();
                    if self.is_below_floor(highest_seqno) {
                        continue;
                    }
                    let may_hold_key = holding_at.contains(&pos)
                        && table.check_key_range_overlap_cmp(&bounds, comparator);
                    if !may_hold_key && !table.tombstones().may_hold(key, comparator) {
                        continue;
                    }
                    self.tables.push(TableSource {
                        highest_seqno,
                        table,
                        pos,
                        run: run_idx,
                        rank,
                        level: level_idx,
                        may_hold_key,
                    });
                    rank += 1;
                }
            }
        }
        self.tables.sort_unstable_by(|a, b| {
            b.highest_seqno
                .cmp(&a.highest_seqno)
                .then(a.rank.cmp(&b.rank))
        });
    }

    /// Hands the next table out, its range tombstones over the key taken
    /// already; `None` once no table left can hold a version the base found so
    /// far does not hide.
    pub(crate) fn next_table(&mut self) -> Option<MergeTable<'v>> {
        debug_assert!(
            self.pending.is_none(),
            "a table handed out was not taken back"
        );
        let comparator = self.super_version.active_memtable.comparator.as_ref();
        while let Some(&source) = self.tables.get(self.next) {
            if self.is_below_floor(source.highest_seqno) {
                // Every table left holds a highest seqno at most this one's.
                self.next = self.tables.len();
                break;
            }
            self.next += 1;
            self.hiding = self.hiding.max(
                source
                    .table
                    .tombstones()
                    .newest_over(&self.key, self.floor, self.seqno, comparator),
            );
            self.floor = self.floor.max(self.hiding);
            if source.may_hold_key {
                self.pending = Some((self.entries.len(), source.rank));
                return Some(MergeTable {
                    table: source.table,
                    at: (usize::from(source.level), source.run as usize, source.pos),
                });
            }
        }
        None
    }

    /// Takes `versions`, the versions of the key the table handed out last
    /// holds at the merge's seqno, newest first.
    ///
    /// # Errors
    ///
    /// A version fails to read.
    pub(crate) fn take_table(
        &mut self,
        versions: impl Iterator<Item = crate::Result<InternalValue>>,
    ) -> crate::Result<()> {
        let Some((entries_before, rank)) = self.pending.take() else {
            debug_assert!(false, "versions handed back for no table");
            return Ok(());
        };
        take_versions(versions, rank, &mut self.entries)?;
        self.raise_floor(entries_before);
        Ok(())
    }

    /// Whether the merge ends at a base newer than `seqno`, so that nothing at
    /// or below it is read.
    ///
    /// # Errors
    ///
    /// A version fails to read.
    pub(crate) fn ends_above(mut self, seqno: SeqNo) -> crate::Result<bool> {
        loop {
            if self.floor.is_some_and(|floor| floor > seqno) {
                return Ok(true);
            }
            let Some(next) = self.next_table() else {
                break;
            };
            // Every table left holds a highest seqno at most this one's.
            if next.table.get_highest_seqno() <= seqno {
                break;
            }
            let versions =
                TableFilter::of(next.table, &self.key).versions(next.table, &self.key, self.seqno);
            self.take_table(versions)?;
        }
        Ok(false)
    }

    /// Raises the floor to the newest base among the versions read since
    /// `entries_before` and the range tombstones read so far.
    fn raise_floor(&mut self, entries_before: usize) {
        let bases = self
            .entries
            .get(entries_before..)
            .unwrap_or_default()
            .iter()
            .filter(|(_, entry)| !entry.key.value_type.is_merge_operand())
            .map(|(_, entry)| entry.key.seqno);
        self.floor = self.floor.max(bases.max()).max(self.hiding);
    }

    /// The value the operands read make over the newest base, or `None` when
    /// the key reads as deleted. `blob_source` reads a base kept in the value
    /// log, which only a blob tree's index holds.
    ///
    /// # Errors
    ///
    /// The merge operator fails, or a base in the value log fails to read.
    pub(crate) fn finish(
        self,
        merge_operator: &Arc<dyn MergeOperator>,
        blob_source: Option<&BlobSource>,
    ) -> crate::Result<Option<InternalValue>> {
        let super_version = self.super_version;
        self.into_read()
            .finish(super_version, merge_operator, blob_source)
    }

    /// What the walk read, holding no borrow, to resolve elsewhere: a base in
    /// the value log is read as the merge resolves, which may block.
    pub(crate) fn into_read(self) -> MergeRead {
        MergeRead {
            entries: self.entries,
            hiding: self.hiding,
        }
    }
}

/// The versions and tombstones a [`MergeWalk`] read of one key, holding no
/// borrow of the version it read them from.
pub(crate) struct MergeRead {
    entries: Vec<(u32, InternalValue)>,
    hiding: Option<SeqNo>,
}

impl MergeRead {
    /// [`MergeWalk::finish`] over what the walk read in `super_version`.
    ///
    /// # Errors
    ///
    /// The merge operator fails, or a base in the value log fails to read.
    pub(crate) fn finish(
        self,
        super_version: &SuperVersion,
        merge_operator: &Arc<dyn MergeOperator>,
        blob_source: Option<&BlobSource>,
    ) -> crate::Result<Option<InternalValue>> {
        self.finish_with(
            super_version,
            merge_operator,
            blob_source.map(|source| ValueLog {
                source,
                version: &super_version.version,
            }),
        )
    }

    /// [`Self::finish`], a base read from `value_log`.
    fn finish_with(
        self,
        super_version: &SuperVersion,
        merge_operator: &Arc<dyn MergeOperator>,
        value_log: impl crate::mvcc_stream::SeparatedBase,
    ) -> crate::Result<Option<InternalValue>> {
        let Self {
            mut entries,
            hiding,
        } = self;
        // No version sits below seqno 0, so it stands for no tombstone.
        let hiding = hiding.unwrap_or(0);
        // Newest first; at one seqno the newer source first, as the point read
        // and a merging read take it. Stable: one batch's operands of the key
        // share a seqno and a source, and an operator may depend on their
        // order, which each source hands over as written.
        entries.sort_by(|(a_rank, a), (b_rank, b)| {
            b.key.seqno.cmp(&a.key.seqno).then(a_rank.cmp(b_rank))
        });
        let Some((_, head)) = entries.first() else {
            return Ok(None);
        };
        if head.key.seqno < hiding {
            return Ok(None);
        }

        let resolved = MvccStream::new_with_comparator(
            entries.into_iter().map(|(_, entry)| Ok(entry)),
            Some(Arc::clone(merge_operator)),
            super_version.active_memtable.comparator.clone(),
        )
        .with_value_log(value_log)
        .with_suppression_below(hiding)
        .next()
        .transpose()?;
        Ok(resolved.filter(|value| !value.key.is_tombstone()))
    }
}

/// What a table's filters said of a merge's key, the probe counted.
#[derive(Clone, Copy)]
pub(crate) struct TableFilter(FilterAnswer);

impl TableFilter {
    /// Asks `table`'s filters about `key`, counting the probe they answer.
    pub(crate) fn of(table: &Table, key: &[u8]) -> Self {
        // The partition-aware filter seeks by the key itself.
        Self(filter_answer(
            FilterQuery {
                prefix: None,
                key_hash: Some(crate::hash::hash64(key)),
                bloom_key: Some(key),
                #[cfg(feature = "metrics")]
                metrics: None,
            },
            table,
        ))
    }

    /// Whether a filter rules the table out.
    pub(crate) fn absent(self) -> bool {
        self.0 == FilterAnswer::Absent
    }

    /// Counts the false positive of the probe a filter let through when
    /// `table`, read for the key, `found` no version of it at all, as the
    /// table's reader counts it in [`Self::versions`].
    pub(crate) fn settle(self, table: &Table, found: bool) {
        if !found && self.0.passed() && table.probe_stats().is_some() {
            table.count_probes(crate::table::probe_stats::ProbeCounts {
                probes: 0,
                negatives: 1,
            });
        }
    }

    /// `table`'s versions of `key` at `seqno`, newest first, read through the
    /// table's reader, which counts the filter's false positive when it holds
    /// none. Nothing for a table the filter ruled out.
    pub(crate) fn versions<'t>(
        self,
        table: &'t Table,
        key: &[u8],
        seqno: SeqNo,
    ) -> impl Iterator<Item = crate::Result<InternalValue>> + 't {
        let reader = (!self.absent()).then(|| {
            let key = UserKey::from(key);
            table_reader(
                self.0,
                table,
                (Bound::Included(key.clone()), Bound::Included(key)),
                seqno,
            )
        });
        reader.into_iter().flatten()
    }
}

/// Resolves the merge of `key` at `seqno` in `super_version`: the value the
/// operands visible there make over the newest base, or `None` when the key
/// reads as deleted. `blob_source` reads a base kept in the value log, which
/// only a blob tree's index holds.
pub(crate) fn resolve_point_merge(
    super_version: &SuperVersion,
    key: &[u8],
    seqno: SeqNo,
    merge_operator: &Arc<dyn MergeOperator>,
    blob_source: Option<&BlobSource>,
) -> crate::Result<Option<InternalValue>> {
    read_operands(super_version, key, seqno)?.finish(merge_operator, blob_source)
}

/// [`resolve_point_merge`] for a read that wants a row written as cells: a
/// base stored whole is refused with [`crate::Error::BlobRef`] before it is
/// read or merged.
pub(crate) fn resolve_point_merge_cells(
    super_version: &SuperVersion,
    key: &[u8],
    seqno: SeqNo,
    merge_operator: &Arc<dyn MergeOperator>,
    blob_source: &BlobSource,
) -> crate::Result<Option<InternalValue>> {
    let walk = read_operands(super_version, key, seqno)?;
    walk.into_read().finish_with(
        super_version,
        merge_operator,
        crate::mvcc_stream::CellRowsOnly(ValueLog {
            source: blob_source,
            version: &super_version.version,
        }),
    )
}

/// The walk of the merge of `key` at `seqno`, every table it needs read.
///
/// # Errors
///
/// [`crate::Error::Damaged`] when the merge reaches a version lost to damage,
/// as an operand or the base it folds may be missing, or whatever reading a
/// version fails with.
fn read_operands<'v>(
    super_version: &'v SuperVersion,
    key: &[u8],
    seqno: SeqNo,
) -> crate::Result<MergeWalk<'v>> {
    let lost = crate::Tree::lost_version(
        super_version,
        key,
        seqno,
        super_version.active_memtable.comparator.as_ref(),
    );
    let mut walk = MergeWalk::new(super_version, key, seqno);
    while let Some(next) = walk.next_table() {
        // A table is handed out while no base is newer than it, and every one
        // left holds a highest seqno at most this one's.
        if let Some((newest_lost, range)) = lost
            && next.table.get_highest_seqno() <= newest_lost
        {
            return Err(crate::tree::lost_versions::damaged(range));
        }
        let filter = TableFilter::of(next.table, key);
        walk.take_table(filter.versions(next.table, key, seqno))?;
    }
    match lost {
        Some((newest_lost, range)) if walk.floor.is_none_or(|floor| floor <= newest_lost) => {
            Err(crate::tree::lost_versions::damaged(range))
        }
        _ => Ok(walk),
    }
}

/// Takes one source's versions of the key, newest first, down to its first
/// base: the source's older versions are hidden by it. Each is kept with the
/// source's recency `rank`.
fn take_versions<E>(
    versions: impl Iterator<Item = Result<InternalValue, E>>,
    rank: u32,
    entries: &mut Vec<(u32, InternalValue)>,
) -> Result<(), E> {
    for version in versions {
        let version = version?;
        let base = !version.key.value_type.is_merge_operand();
        entries.push((rank, version));
        if base {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
