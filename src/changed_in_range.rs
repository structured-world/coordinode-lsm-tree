// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Change detection for a key range within a seqno window.
//!
//! [`Tree::has_changed_in_range`] and [`BlobTree::has_changed_in_range`]
//! answer whether the tree holds a record in a key range with a seqno in
//! `[from, end)` that the caller counts as a change. The caller passes a
//! function that inspects each record met and decides whether it qualifies;
//! the walk stops at the first that does.
//!
//! [`Tree::has_changed_in_range`]: crate::Tree::has_changed_in_range
//! [`BlobTree::has_changed_in_range`]: crate::BlobTree::has_changed_in_range

use crate::{
    InternalValue, SeqNo, UserKey, UserValue, ValueType,
    comparator::UserComparator,
    memtable::Memtable,
    range_tombstone::RangeTombstone,
    version::{SuperVersion, Version},
};
use core::{cmp::Ordering, ops::Bound};

/// A physical record met during a change-detection walk.
///
/// This is cheaper than [`ScanSinceEvent`](crate::ScanSinceEvent): it borrows
/// the record where it lies, and a separated value is read only when asked
/// for.
#[derive(Clone, Debug)]
pub enum ChangeRecord<'a> {
    /// A point record: a value, a merge operand, or a tombstone.
    Point {
        /// The record's user key.
        key: &'a [u8],
        /// What was written: a value, a merge operand, a point tombstone,
        /// a weak tombstone, an indirection (on a `BlobTree`), or a value
        /// lost to damage ([`ValueType::DamagedValue`]), whose `value` is
        /// `None` and fails to be read.
        kind: ValueType,
        /// The seqno at which the record was committed.
        seqno: SeqNo,
        /// The value of this very version, not of the key's newest. `None`
        /// until [`ChangeVerdict::ReadValue`] asks for it where it has to be
        /// put together first: a KV-separated value, and a
        /// [`ValueType::CellRow`], even one none of whose cells is separated.
        /// `Some` for every other record, and empty for a tombstone, which
        /// carries none.
        value: Option<&'a [u8]>,
    },

    /// A range tombstone whose span overlaps the queried key range.
    RangeTombstone {
        /// Inclusive lower bound of the deleted range.
        start_key: &'a [u8],
        /// Exclusive upper bound of the deleted range.
        end_key: &'a [u8],
        /// The seqno at which the range deletion was committed.
        seqno: SeqNo,
    },
}

/// What the predicate function answers for each record met.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ChangeVerdict {
    /// This record is a change; the walk stops and the query returns `true`.
    Changed,

    /// This record is not a change; the walk continues to the next record.
    Skip,

    /// Read the value and ask again: the function is called a second time for
    /// the same record with the value filled in.
    ///
    /// Only for a point record whose `value` is `None`: a KV-separated value or
    /// a [`ValueType::CellRow`], on a `BlobTree`. For any other record it
    /// decides nothing, and the query fails rather than pass a possible change
    /// over.
    ReadValue,
}

/// A point entry borrowed from where it lies: a loaded block or a memtable's
/// arena.
pub(crate) struct PointEntry<'a, V = EntryValue<'a>> {
    pub(crate) key: &'a [u8],
    pub(crate) kind: ValueType,
    pub(crate) seqno: SeqNo,
    pub(crate) value: V,
}

/// The value of a [`PointEntry`] of a table as it is stored.
pub(crate) enum EntryValue<'a> {
    /// Its bytes, where they lie.
    Stored(&'a [u8]),
    /// A cell row split into columns: called at most once, and only for a
    /// caller that asks for the value, since it puts the row together.
    #[cfg(feature = "columnar")]
    CellRow(&'a mut dyn FnMut() -> crate::Result<UserValue>),
}

/// How the walk takes an entry's value. A memtable's is always bytes, and its
/// walk is compiled for them alone, without telling the forms of
/// [`EntryValue`] apart for every entry.
trait StoredValue {
    /// The bytes, if they lie together.
    fn bytes(&self) -> Option<&[u8]>;

    /// The value on its own, put together if need be.
    fn into_owned(self) -> crate::Result<UserValue>;
}

impl StoredValue for &[u8] {
    fn bytes(&self) -> Option<&[u8]> {
        Some(self)
    }

    fn into_owned(self) -> crate::Result<UserValue> {
        Ok(self.into())
    }
}

impl StoredValue for EntryValue<'_> {
    fn bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Stored(bytes) => Some(bytes),
            #[cfg(feature = "columnar")]
            Self::CellRow(_) => None,
        }
    }

    fn into_owned(self) -> crate::Result<UserValue> {
        match self {
            Self::Stored(bytes) => Ok(bytes.into()),
            #[cfg(feature = "columnar")]
            Self::CellRow(build) => build(),
        }
    }
}

/// The keys and the seqnos a query covers, in the tree comparator's order.
pub(crate) struct Window<'a> {
    pub(crate) lo: Bound<&'a [u8]>,
    pub(crate) hi: Bound<&'a [u8]>,
    /// The first seqno covered.
    pub(crate) from: SeqNo,
    /// The last seqno covered.
    pub(crate) last: SeqNo,
    pub(crate) comparator: &'a dyn UserComparator,
}

impl Window<'_> {
    /// Whether no key lies between the bounds.
    pub(crate) fn holds_no_key(&self) -> bool {
        match (self.lo, self.hi) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
            (Bound::Included(lo), Bound::Included(hi)) => {
                self.comparator.compare(lo, hi) == Ordering::Greater
            }
            (Bound::Included(lo) | Bound::Excluded(lo), Bound::Excluded(hi))
            | (Bound::Excluded(lo), Bound::Included(hi)) => {
                self.comparator.compare(lo, hi) != Ordering::Less
            }
        }
    }

    pub(crate) fn holds_seqno(&self, seqno: SeqNo) -> bool {
        seqno >= self.from && seqno <= self.last
    }

    /// Whether a deletion ending before `end` reaches the lower bound. Its end
    /// is exclusive, so one ending at the bound does not.
    pub(crate) fn reached_by_end(&self, end: &[u8]) -> bool {
        match self.lo {
            Bound::Included(lo) | Bound::Excluded(lo) => {
                self.comparator.compare(end, lo) == Ordering::Greater
            }
            Bound::Unbounded => true,
        }
    }

    /// Whether a deletion starting at `start` starts within the upper bound.
    pub(crate) fn reached_by_start(&self, start: &[u8]) -> bool {
        match self.hi {
            Bound::Included(hi) => self.comparator.compare(start, hi) != Ordering::Greater,
            Bound::Excluded(hi) => self.comparator.compare(start, hi) == Ordering::Less,
            Bound::Unbounded => true,
        }
    }

    pub(crate) fn meets_tombstone(&self, tombstone: &RangeTombstone) -> bool {
        self.holds_seqno(tombstone.seqno)
            && self.reached_by_end(&tombstone.end)
            && self.reached_by_start(&tombstone.start)
    }
}

/// One query's walk: the caller's function, and how a separated value is read.
struct Walk<P, V> {
    judge: P,
    read_value: V,
}

impl<P, V> Walk<P, V>
where
    P: FnMut(&ChangeRecord<'_>) -> crate::Result<ChangeVerdict>,
    V: FnMut(&Version, InternalValue) -> crate::Result<UserValue>,
{
    fn tombstone(&mut self, tombstone: &RangeTombstone) -> crate::Result<bool> {
        decided((self.judge)(&ChangeRecord::RangeTombstone {
            start_key: &tombstone.start,
            end_key: &tombstone.end,
            seqno: tombstone.seqno,
        })?)
    }

    #[inline]
    fn point<S: StoredValue>(
        &mut self,
        version: &Version,
        entry: PointEntry<'_, S>,
    ) -> crate::Result<bool> {
        let PointEntry {
            key,
            kind,
            seqno,
            value,
        } = entry;
        // A damaged value has none to show: asking for it reports the damage.
        let separated = kind.is_indirection() || kind.is_cell_row() || kind.is_damaged();
        let verdict = (self.judge)(&ChangeRecord::Point {
            key,
            kind,
            seqno,
            value: if separated { None } else { value.bytes() },
        })?;
        if separated && verdict == ChangeVerdict::ReadValue {
            return self.resolved_point(
                version,
                PointEntry {
                    key,
                    kind,
                    seqno,
                    value,
                },
            );
        }
        decided(verdict)
    }

    /// Asks about `entry` again with its value read. Out of line: it reads a
    /// file or puts a row together, and the walk over entries nobody asks the
    /// value of stays small.
    #[cold]
    #[inline(never)]
    fn resolved_point<S: StoredValue>(
        &mut self,
        version: &Version,
        entry: PointEntry<'_, S>,
    ) -> crate::Result<bool> {
        let PointEntry {
            key,
            kind,
            seqno,
            value,
        } = entry;
        // The resolver owns what it resolves; what is copied is a handle or a
        // row, only for a value about to be resolved.
        let item = InternalValue::from_components(key, value.into_owned()?, seqno, kind);
        if kind.is_damaged() {
            return Err(item.key.damaged());
        }
        let value = (self.read_value)(version, item)?;
        decided((self.judge)(&ChangeRecord::Point {
            key,
            kind,
            seqno,
            value: Some(&value),
        })?)
    }

    /// The tombstones, then the points, of one memtable.
    fn memtable(
        &mut self,
        version: &Version,
        memtable: &Memtable,
        window: &Window<'_>,
        keys: (
            Bound<&crate::key::InternalKey>,
            Bound<&crate::key::InternalKey>,
        ),
    ) -> crate::Result<bool> {
        if memtable
            .get_highest_seqno()
            .is_none_or(|highest| highest < window.from)
        {
            return Ok(false);
        }

        // Taken one at a time: no lock is held while the caller's function
        // runs, and none is copied but the one it is asked about.
        let mut met = memtable.next_range_tombstone_in(None, window);
        while let Some(tombstone) = met {
            if self.tombstone(&tombstone)? {
                return Ok(true);
            }
            met = memtable.next_range_tombstone_in(Some(&tombstone), window);
        }

        for entry in memtable.range_entries(keys) {
            let seqno = entry.seqno();
            if !window.holds_seqno(seqno) {
                continue;
            }
            let entry = PointEntry {
                key: entry.user_key(),
                kind: entry.value_type(),
                seqno,
                value: entry.value_bytes(),
            };
            if self.point(version, entry)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Whether `verdict`, given where there is no value left to read, is a change.
fn decided(verdict: ChangeVerdict) -> crate::Result<bool> {
    match verdict {
        ChangeVerdict::Changed => Ok(true),
        ChangeVerdict::Skip => Ok(false),
        ChangeVerdict::ReadValue => Err(crate::Error::FeatureUnsupported(
            "has_changed_in_range: ReadValue for a record that has no separate value to read",
        )),
    }
}

/// Whether `snapshot` holds a record with a key in `keys` and a seqno in
/// `[from, last]` that `judge` counts as a change. `read_value` reads a
/// separated value from the version it is handed.
///
/// What costs no block read is asked first: the memtables, the tables' range
/// tombstones, then the tables' blocks.
pub(crate) fn holds_change(
    snapshot: &SuperVersion,
    keys: &(Bound<UserKey>, Bound<UserKey>),
    (from, last): (SeqNo, SeqNo),
    comparator: &dyn UserComparator,
    judge: impl FnMut(&ChangeRecord<'_>) -> crate::Result<ChangeVerdict>,
    read_value: impl FnMut(&Version, InternalValue) -> crate::Result<UserValue>,
) -> crate::Result<bool> {
    let window = Window {
        lo: keys.0.as_ref().map(AsRef::as_ref),
        hi: keys.1.as_ref().map(AsRef::as_ref),
        from,
        last,
        comparator,
    };
    if window.holds_no_key() {
        return Ok(false);
    }
    snapshot.check_holds_since(from)?;

    let version = &snapshot.version;
    let mut walk = Walk { judge, read_value };

    let internal_keys = crate::range::user_to_internal_bounds(keys);
    for memtable in
        core::iter::once(&snapshot.active_memtable).chain(snapshot.sealed_memtables.iter().rev())
    {
        let keys = (internal_keys.0.as_ref(), internal_keys.1.as_ref());
        if walk.memtable(version, memtable, &window, keys)? {
            return Ok(true);
        }
    }

    // Asked whatever the table's key range, which does not bound them.
    for tombstone in version
        .iter_tables()
        .flat_map(crate::Table::visible_range_tombstones)
    {
        if window.meets_tombstone(&tombstone) && walk.tombstone(&tombstone)? {
            return Ok(true);
        }
    }

    let keys = (window.lo, window.hi);
    for table in version.iter_tables() {
        if table
            .metadata
            .key_range
            .overlaps_with_bounds_cmp(&keys, comparator)
            && table.visit_seqno_range(from, last, keys, |entry| walk.point(version, entry))?
        {
            return Ok(true);
        }
    }

    // Nothing left says that there was a change, and a lost record may be one.
    if version.holds_damaged_ranges()
        && let Some(lost) = version.damaged_range_within(keys, (from, last), comparator)
    {
        return Err(crate::Error::Damaged(alloc::boxed::Box::new(lost)));
    }
    Ok(false)
}

/// The change query over trees no public call builds: an entry damaged under
/// a valid checksum, a restricted view, a blob tree's index on its own.
#[cfg(test)]
#[expect(clippy::expect_used, reason = "test code")]
mod tests {
    use super::{ChangeRecord, ChangeVerdict};
    use crate::{
        AbstractTree, BlobTree, Config, Guard as _, KvSeparationOptions, SequenceNumberCounter,
        Tree,
        config::{
            BlockSizePolicy, CompressionPolicy, DirectoryLock, PinningPolicy, RestartIntervalPolicy,
        },
        inspect::{iter_data_block_entries, read_top_level_index_entries},
        table::{
            block::TRAILER_START_MARKER,
            block_index::{BlockIndex as _, BlockIndexImpl},
        },
        tree::NewFolderNames,
    };
    use core::ops::Bound;

    /// A value type no build knows.
    const UNKNOWN_VALUE_TYPE: u8 = 0x7E;

    fn open(path: &std::path::Path, restart_interval: u8) -> crate::Result<Tree> {
        let config = Config::new(
            path,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
        .data_block_restart_interval_policy(RestartIntervalPolicy::all(restart_interval));
        Tree::open(config, DirectoryLock::Acquire, NewFolderNames::Synced).map(|(tree, _)| tree)
    }

    /// Keys `a` to `e` at seqnos 1 to 5 in one table whose last entry no longer
    /// decodes, its value type overwritten, though its block's checksum holds.
    fn tree_with_undecodable_last_entry(
        path: &std::path::Path,
        restart_interval: u8,
        value_type: u8,
    ) -> crate::Result<Tree> {
        let (table_path, block_off) = {
            let tree = open(path, restart_interval)?;
            for (seqno, key) in (1..).zip(["a", "b", "c", "d", "e"]) {
                tree.insert(key, "value", seqno);
            }
            tree.flush_active_memtable(0)?;
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("one table");
            let handle = table.block_index.iter().next().expect("one block")?;
            (
                table.path.to_path_buf(),
                usize::try_from(handle.as_ref().offset().0).expect("offset fits usize"),
            )
        };
        crate::test_forge::forge_undecodable_last_entry(&table_path, block_off, value_type)?;
        open(path, restart_interval)
    }

    /// An entry that does not decode is a failed read. Taken for the end of its
    /// block, it would answer "no change" for the write it holds.
    #[test]
    fn has_changed_in_range_entry_undecodable_under_valid_checksum_returns_error()
    -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let tree = tree_with_undecodable_last_entry(folder.path(), 16, UNKNOWN_VALUE_TYPE)?;

        let answer =
            tree.has_changed_in_range::<&str, _, _>(.., 5, 6, |_| Ok(ChangeVerdict::Changed));
        assert!(answer.is_err(), "the lost write read as {answer:?}");
        Ok(())
    }

    /// The same when the seek to the lower bound is what meets the entry: every
    /// entry is a restart head here, and the search for "e" reads its own.
    #[test]
    fn has_changed_in_range_restart_head_undecodable_at_lower_bound_returns_error()
    -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let tree = tree_with_undecodable_last_entry(folder.path(), 1, TRAILER_START_MARKER)?;

        let answer = tree.has_changed_in_range("e".., 5, 6, |_| Ok(ChangeVerdict::Changed));
        assert!(answer.is_err(), "the lost write read as {answer:?}");
        Ok(())
    }

    /// No record has an empty key, so an entry that decodes to one is damage: it
    /// is not offered, inline or separated.
    #[test]
    fn has_changed_in_range_entry_without_key_under_valid_checksum_returns_error()
    -> crate::Result<()> {
        for verdict in [ChangeVerdict::Changed, ChangeVerdict::ReadValue] {
            let folder = tempfile::tempdir()?;
            let open = || {
                let config = Config::new(
                    folder.path(),
                    SequenceNumberCounter::default(),
                    SequenceNumberCounter::default(),
                )
                .data_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
                .with_kv_separation(Some(
                    KvSeparationOptions::default().separation_threshold(100),
                ));
                BlobTree::open(config, DirectoryLock::Acquire, NewFolderNames::Synced)
                    .map(|(tree, _)| tree)
            };
            let (table_path, block_off) = {
                let tree = open()?;
                tree.insert([1, b'k'], vec![7_u8; 1_000], 5);
                tree.flush_active_memtable(0)?;
                let version = tree.index.current_version();
                let table = version.iter_tables().next().expect("one table");
                let handle = table.block_index.iter().next().expect("one block")?;
                (
                    table.path.to_path_buf(),
                    usize::try_from(handle.as_ref().offset().0).expect("offset fits usize"),
                )
            };
            crate::test_forge::forge_first_entry_without_key(&table_path, block_off)?;

            let answer = open()?.has_changed_in_range::<&str, _, _>(.., 5, 6, |_| Ok(verdict));
            assert!(
                matches!(answer, Err(crate::Error::InvalidHeader(_))),
                "{verdict:?}: {answer:?}"
            );
        }
        Ok(())
    }

    /// A key's shared prefix and its own bytes each fit a key, but not the two
    /// together: the entry is damage, not a record to offer or to resolve.
    #[test]
    fn has_changed_in_range_entry_with_key_too_long_under_valid_checksum_returns_error()
    -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let (table_path, block_off) = {
            let tree = open(folder.path(), 16)?;
            let mut longest = vec![b'x'; usize::from(u16::MAX)];
            if let Some(shared) = longest.first_mut() {
                *shared = b'k';
            }
            tree.insert("k", "value", 1);
            tree.insert(longest, [3, 0, 0, 0], 2);
            tree.flush_active_memtable(0)?;
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("one table");
            let handle = table.block_index.iter().next().expect("one block")?;
            (
                table.path.to_path_buf(),
                usize::try_from(handle.as_ref().offset().0).expect("offset fits usize"),
            )
        };
        crate::test_forge::forge_second_entry_key_too_long(&table_path, block_off)?;

        for verdict in [ChangeVerdict::Changed, ChangeVerdict::ReadValue] {
            let answer =
                open(folder.path(), 16)?
                    .has_changed_in_range::<&str, _, _>(.., 2, 3, |_| Ok(verdict));
            assert!(
                matches!(answer, Err(crate::Error::InvalidHeader(_))),
                "{verdict:?}: {answer:?}"
            );
        }
        Ok(())
    }

    /// Which index block of a table loses an entry, and how the table's index
    /// is held.
    #[derive(Clone, Copy, Debug)]
    enum DamagedIndex {
        /// The one index block, pinned.
        Pinned,
        /// The one index block, loaded by each walk.
        Unpinned,
        /// The top level of a partitioned index.
        TopLevel,
        /// The one partition of a partitioned index.
        Partition,
    }

    impl DamagedIndex {
        const ALL: [Self; 4] = [
            Self::Pinned,
            Self::Unpinned,
            Self::TopLevel,
            Self::Partition,
        ];

        fn is_partitioned(self) -> bool {
            matches!(self, Self::TopLevel | Self::Partition)
        }
    }

    /// Opens a tree whose tables hold their index as `damaged` names it.
    fn open_indexed(path: &std::path::Path, damaged: DamagedIndex) -> crate::Result<Tree> {
        let pinned = matches!(damaged, DamagedIndex::Pinned);
        let config = Config::new(
            path,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_size_policy(BlockSizePolicy::all(256))
        .index_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
        .index_block_restart_interval_policy(RestartIntervalPolicy::all(1))
        .index_block_partitioning_policy(PinningPolicy::all(damaged.is_partitioned()))
        .index_block_pinning_policy(PinningPolicy::all(pinned));
        Tree::open(config, DirectoryLock::Acquire, NewFolderNames::Synced).map(|(tree, _)| tree)
    }

    /// Keys `key-a` to `key-e` at seqnos 1 to 5, a block each, in one table
    /// whose index is still whole.
    fn tree_of_five_blocks(path: &std::path::Path, damaged: DamagedIndex) -> crate::Result<Tree> {
        let tree = open_indexed(path, damaged)?;
        // A partitioned index is so from its first entry.
        tree.update_runtime_config(|c| c.index_partition_spill_threshold = 0)?;
        for (seqno, key) in (1..).zip(["key-a", "key-b", "key-c", "key-d", "key-e"]) {
            tree.insert(key, [0_u8; 512], seqno);
        }
        tree.flush_active_memtable(0)?;
        {
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("one table");
            assert_eq!(table.block_index.iter().count(), 5, "a block per key");
            assert!(
                matches!(
                    (&*table.block_index, damaged),
                    (BlockIndexImpl::Full(_), DamagedIndex::Pinned)
                        | (BlockIndexImpl::VolatileFull(_), DamagedIndex::Unpinned)
                        | (
                            BlockIndexImpl::TwoLevel(_),
                            DamagedIndex::TopLevel | DamagedIndex::Partition
                        )
                ),
                "the index {damaged:?} names"
            );
            assert_eq!(
                read_top_level_index_entries(&table.path)?.len(),
                if damaged.is_partitioned() { 1 } else { 5 },
                "{damaged:?}"
            );
        }
        Ok(tree)
    }

    /// [`tree_of_five_blocks`], its index no longer naming the block of `key-e`
    /// or, for a top level, of any key: the entry does not decode, though its
    /// block's checksum holds.
    fn tree_with_undecodable_index_entry(
        path: &std::path::Path,
        damaged: DamagedIndex,
    ) -> crate::Result<Tree> {
        let (table_path, table_id) = {
            let tree = tree_of_five_blocks(path, damaged)?;
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("one table");
            (table.path.to_path_buf(), table.id())
        };
        let forge = |section: &[u8], nth| {
            crate::test_forge::forge_index_entry_undecodable(&table_path, table_id, section, nth)
        };
        match damaged {
            DamagedIndex::Pinned | DamagedIndex::Unpinned => {
                forge(b"tli", 4)?;
                forge(b"tli_tail", 4)?;
            }
            DamagedIndex::TopLevel => {
                forge(b"tli", 0)?;
                forge(b"tli_tail", 0)?;
            }
            DamagedIndex::Partition => forge(b"index", 4)?,
        }
        open_indexed(path, damaged)
    }

    /// A walk taken from both ends in turn meets each block once, also when the
    /// partition that the back end loaded holds what is left for the front.
    #[test]
    fn index_walked_from_both_ends_yields_each_block_once() -> crate::Result<()> {
        for held in DamagedIndex::ALL {
            let folder = tempfile::tempdir()?;
            let tree = tree_of_five_blocks(folder.path(), held)?;
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("one table");

            for back_first in [false, true] {
                let mut walk = table.block_index.iter();
                let (mut front, mut back) = (Vec::new(), Vec::new());
                for step in 0..5 {
                    let from_back = (step % 2 == 0) == back_first;
                    let (next, met) = if from_back {
                        (walk.next_back(), &mut back)
                    } else {
                        (walk.next(), &mut front)
                    };
                    met.push(next.expect("a block is left")?.end_key().to_vec());
                }
                assert!(walk.next().is_none(), "{held:?}");
                assert!(walk.next_back().is_none(), "{held:?}");
                front.extend(back.into_iter().rev());
                assert_eq!(
                    front,
                    [b"key-a", b"key-b", b"key-c", b"key-d", b"key-e"],
                    "{held:?}, back first: {back_first}"
                );
            }
        }
        Ok(())
    }

    /// The damaged entry is an error of a walk from the back, given once, and
    /// of the readers that open the file without a tree.
    #[test]
    fn index_entry_undecodable_is_an_error_from_the_back_and_of_inspection() -> crate::Result<()> {
        for damaged in DamagedIndex::ALL {
            let folder = tempfile::tempdir()?;
            let tree = tree_with_undecodable_index_entry(folder.path(), damaged)?;
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("one table");

            let mut walk = table.block_index.iter();
            let last = walk.next_back();
            assert!(
                matches!(last, Some(Err(crate::Error::InvalidHeader(_)))),
                "{damaged:?}: {last:?}"
            );
            assert!(walk.next_back().is_none(), "{damaged:?}: reported once");
            assert!(walk.next().is_none(), "{damaged:?}: the walk is over");

            if !matches!(damaged, DamagedIndex::Partition) {
                let entries = read_top_level_index_entries(&table.path);
                assert!(
                    matches!(entries, Err(crate::Error::InvalidHeader(_))),
                    "{damaged:?}: {entries:?}"
                );
            }
            // Of a partitioned index, the reader of data blocks supports none.
            if !damaged.is_partitioned() {
                let entries = iter_data_block_entries(&table.path).map(Iterator::count);
                assert!(
                    matches!(entries, Err(crate::Error::InvalidHeader(_))),
                    "{damaged:?}: {entries:?} entries"
                );
            }
        }
        Ok(())
    }

    /// An index entry that does not decode hides the blocks from it on. Taken
    /// for the end of the index, met by the walk or by the seek to the lower
    /// bound, it would answer "no change" for the writes they hold; the change
    /// stream would end short.
    #[test]
    fn index_entry_undecodable_under_valid_checksum_returns_error() -> crate::Result<()> {
        for damaged in DamagedIndex::ALL {
            let folder = tempfile::tempdir()?;
            let tree = tree_with_undecodable_index_entry(folder.path(), damaged)?;

            for lo in ["key-a", "key-e"] {
                let answer = tree.has_changed_in_range(lo.., 5, 6, |_| Ok(ChangeVerdict::Changed));
                assert!(answer.is_err(), "{damaged:?} from {lo}: {answer:?}");
            }
            let answer =
                tree.has_changed_in_range::<&str, _, _>(.., 5, 6, |_| Ok(ChangeVerdict::Changed));
            assert!(answer.is_err(), "{damaged:?}: {answer:?}");

            let events = tree.scan_since_seqno(0).map(Iterator::count);
            assert!(events.is_err(), "{damaged:?}: {events:?} events");

            // A range scan shares the index iterator.
            let lost = tree
                .iter(crate::SeqNo::MAX, None)
                .any(|entry| entry.key().is_err());
            assert!(lost, "{damaged:?}: a range scan ended short");
        }
        Ok(())
    }

    /// The table of a flush that held nothing but a range deletion carries one
    /// synthetic weak tombstone, so that it has an index. Nobody wrote it: the
    /// query offers the deletion alone, wherever the window starts.
    #[test]
    fn has_changed_in_range_table_of_range_tombstones_offers_no_synthetic_record()
    -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), 16)?;
        tree.remove_range("c", "f", 5);
        tree.remove_range("a", "d", 7);
        tree.flush_active_memtable(0)?;

        for from in [0, 5] {
            let mut met = Vec::new();
            tree.has_changed_in_range::<&str, _, _>(.., from, 10, |record| {
                let is_deletion = matches!(record, ChangeRecord::RangeTombstone { .. });
                let (ChangeRecord::RangeTombstone { seqno, .. }
                | ChangeRecord::Point { seqno, .. }) = record;
                met.push((*seqno, is_deletion));
                Ok(ChangeVerdict::Skip)
            })?;
            met.sort_unstable();
            assert_eq!(met, [(5, true), (7, true)], "from {from}");
        }
        Ok(())
    }

    /// The same for a columnar table, whose rows the walk reads another way.
    #[cfg(feature = "columnar")]
    #[test]
    fn has_changed_in_range_columnar_table_of_range_tombstones_offers_no_synthetic_record()
    -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), 16)?;
        tree.update_runtime_config(|cfg| cfg.columnar = true)?;
        tree.remove_range("c", "f", 5);
        tree.flush_active_memtable(0)?;
        assert_eq!(points_met(&tree)?, [] as [crate::SeqNo; 0]);
        Ok(())
    }

    /// Left out of the count of weak deletions, the synthetic record is still
    /// a deletion to a columnar scan: a key-only one yields no row for it, as
    /// a point read finds none.
    #[cfg(feature = "columnar")]
    #[test]
    fn columnar_scan_of_range_tombstones_alone_yields_no_synthetic_row() -> crate::Result<()> {
        use crate::table::columnar::COL_USER_KEY;

        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), 16)?;
        tree.update_runtime_config(|cfg| cfg.columnar = true)?;
        tree.remove_range("c", "f", 5);
        tree.flush_active_memtable(0)?;
        assert_eq!(tree.weak_tombstone_count(), 0);
        assert!(tree.get("c", crate::SeqNo::MAX)?.is_none());

        let rows = tree
            .columnar_scan(&[COL_USER_KEY], None, crate::SeqNo::MAX, ..)?
            .map(|batch| batch.map(|b| b.row_count))
            .sum::<crate::Result<u32>>()?;
        assert_eq!(rows, 0);
        Ok(())
    }

    /// A damaged page fails the query, never answers it with a miss: a page
    /// whose checksum tells and one whose checksum holds, among the pages every
    /// query reads and among the values read once a row is to be handed out,
    /// whether the group is read at once or in those two steps.
    #[cfg(feature = "columnar")]
    #[test]
    fn has_changed_in_range_damaged_column_page_returns_error() -> crate::Result<()> {
        use crate::table::columnar::{COL_SEQNO, COL_VALUE};

        for column in [COL_SEQNO, COL_VALUE] {
            for resealed in [false, true] {
                let folder = tempfile::tempdir()?;
                let (path, group_off) = {
                    let tree = open(folder.path(), 16)?;
                    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
                    for (seqno, key) in (1..).zip(["a", "b", "c", "d"]) {
                        tree.insert(key, "value", seqno);
                    }
                    tree.flush_active_memtable(0)?;
                    assert_eq!(points_met(&tree)?, [1, 2, 3, 4]);
                    assert_eq!(points_met_since(&tree, 3)?, [3, 4]);

                    let version = tree.current_version();
                    let table = version.iter_tables().next().expect("one table");
                    let group = table.block_index.iter().next().expect("one row group")?;
                    let group_off = usize::try_from(group.offset().0).expect("offset fits");
                    (table.path.to_path_buf(), group_off)
                };
                crate::test_forge::forge_page_of_another_column(
                    &path, group_off, column, resealed,
                )?;

                let tree = open(folder.path(), 16)?;
                for from in [0, 3] {
                    let answer = points_met_since(&tree, from);
                    let expected = if resealed {
                        matches!(answer, Err(crate::Error::InvalidHeader(_)))
                    } else {
                        matches!(answer, Err(crate::Error::ChecksumMismatch { .. }))
                    };
                    assert!(
                        expected,
                        "column {column}, resealed: {resealed}, from {from}: {answer:?}"
                    );
                }
            }
        }
        Ok(())
    }

    /// A row group whose directory names no key, seqno and value-type column has
    /// rows nobody can read: an error, not a group without changes, whether the
    /// group is read at once, in two steps, or for a range of keys.
    #[cfg(feature = "columnar")]
    #[test]
    fn has_changed_in_range_group_without_row_columns_returns_error() -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let (path, group_off) = {
            let tree = open(folder.path(), 16)?;
            tree.update_runtime_config(|cfg| cfg.columnar = true)?;
            for (seqno, key) in (1..).zip(["a", "b", "c", "d"]) {
                tree.insert(key, "value", seqno);
            }
            tree.flush_active_memtable(0)?;
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("one table");
            let group = table.block_index.iter().next().expect("one row group")?;
            (
                table.path.to_path_buf(),
                usize::try_from(group.offset().0).expect("offset fits"),
            )
        };
        crate::test_forge::forge_group_without_row_columns(&path, group_off)?;

        let tree = open(folder.path(), 16)?;
        for (lo, from) in [("", 0), ("", 3), ("b", 0)] {
            let lo = if lo.is_empty() {
                Bound::Unbounded
            } else {
                Bound::Included(lo)
            };
            let keys = (lo, Bound::Unbounded);
            let answer = tree
                .has_changed_in_range::<&str, _, _>(keys, from, 10, |_| Ok(ChangeVerdict::Changed));
            assert!(
                matches!(answer, Err(crate::Error::InvalidHeader(_))),
                "from {lo:?} at {from}: {answer:?}"
            );
        }
        Ok(())
    }

    /// The seqnos of the point records met in `[0, 10)`.
    fn points_met(tree: &Tree) -> crate::Result<Vec<crate::SeqNo>> {
        points_met_since(tree, 0)
    }

    /// The seqnos of the point records met in `[from, 10)`.
    fn points_met_since(tree: &Tree, from: crate::SeqNo) -> crate::Result<Vec<crate::SeqNo>> {
        let mut met = Vec::new();
        tree.has_changed_in_range::<&str, _, _>(.., from, 10, |record| {
            if let ChangeRecord::Point { seqno, .. } = record {
                met.push(*seqno);
            }
            Ok(ChangeVerdict::Skip)
        })?;
        Ok(met)
    }

    /// A weak deletion somebody did write is offered, though it has the key and
    /// the seqno the synthetic one of its table would have: at seqno 0 too,
    /// where the highest seqno the table records for its entries is that of a
    /// table without.
    #[test]
    fn has_changed_in_range_written_weak_tombstone_beside_range_tombstone_is_offered()
    -> crate::Result<()> {
        for seqno in [0, 6] {
            let folder = tempfile::tempdir()?;
            let tree = open(folder.path(), 16)?;
            tree.remove_range("c", "f", seqno);
            tree.remove_weak("c", seqno);
            tree.flush_active_memtable(0)?;
            assert_eq!(points_met(&tree)?, [seqno]);
        }
        Ok(())
    }

    /// The synthetic entry of a range deletion at seqno 0 is told from a written
    /// one there as well, and no compaction turns one into a written one.
    #[test]
    fn has_changed_in_range_synthetic_record_is_never_offered() -> crate::Result<()> {
        for seqno in [0, 6] {
            let folder = tempfile::tempdir()?;
            let tree = open(folder.path(), 16)?;
            tree.remove_range("c", "f", seqno);
            tree.flush_active_memtable(0)?;
            assert!(points_met(&tree)?.is_empty(), "flushed at {seqno}");

            tree.insert("a", "value", 7);
            tree.flush_active_memtable(0)?;
            tree.major_compact(u64::MAX, 0)?;
            assert_eq!(points_met(&tree)?, [7], "compacted at {seqno}");
        }
        Ok(())
    }

    /// A compaction that keeps every version writes the synthetic entry of a
    /// range deletion beside an older value of its key: still not a deletion
    /// somebody wrote.
    #[test]
    fn has_changed_in_range_synthetic_record_compacted_with_older_value_is_not_offered()
    -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        synthetic_record_beside_older_value(&open(folder.path(), 16)?)
    }

    /// The same of a columnar table.
    #[cfg(feature = "columnar")]
    #[test]
    fn has_changed_in_range_columnar_synthetic_record_compacted_with_older_value_is_not_offered()
    -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), 16)?;
        tree.update_runtime_config(|cfg| cfg.columnar = true)?;
        synthetic_record_beside_older_value(&tree)
    }

    fn synthetic_record_beside_older_value(tree: &Tree) -> crate::Result<()> {
        tree.insert("c", "value", 4);
        tree.flush_active_memtable(0)?;
        tree.remove_range("c", "f", 5);
        tree.flush_active_memtable(0)?;
        assert_eq!(points_met(tree)?, [4], "flushed");

        tree.major_compact(u64::MAX, 0)?;
        assert_eq!(points_met(tree)?, [4], "compacted");
        assert!(tree.get("c", crate::SeqNo::MAX)?.is_none());
        assert!(tree.get("c", 5)?.is_some());
        Ok(())
    }

    /// The same where tables of range deletions alone lie in one run, first,
    /// in the middle and last of it, and where a merge takes no other table.
    #[test]
    fn has_changed_in_range_synthetic_records_of_one_run_are_not_offered_once_compacted()
    -> crate::Result<()> {
        for values in [true, false] {
            let folder = tempfile::tempdir()?;
            let tree = open(folder.path(), 16)?;
            if values {
                for key in ["b", "h", "n"] {
                    tree.insert(key, "value", 1);
                }
                tree.flush_active_memtable(0)?;
            }
            for (seqno, (key, end)) in (2..).zip([("b", "c"), ("d", "e"), ("h", "i"), ("n", "o")]) {
                if key == "d" && values {
                    tree.insert(key, "value", seqno);
                } else {
                    tree.remove_range(key, end, seqno);
                }
                tree.flush_active_memtable(0)?;
            }
            let written: &[crate::SeqNo] = if values { &[1, 1, 1, 3] } else { &[] };
            let met = |tree: &Tree| {
                points_met(tree).map(|mut met| {
                    met.sort_unstable();
                    met
                })
            };
            assert_eq!(met(&tree)?, written, "flushed");
            tree.major_compact(u64::MAX, 0)?;
            assert_eq!(met(&tree)?, written, "compacted");
            for key in ["b", "h", "n"] {
                assert!(tree.get(key, crate::SeqNo::MAX)?.is_none(), "{key}");
            }

            let mut deletions = 0;
            tree.has_changed_in_range::<&str, _, _>(.., 0, 10, |record| {
                deletions += usize::from(matches!(record, ChangeRecord::RangeTombstone { .. }));
                Ok(ChangeVerdict::Skip)
            })?;
            assert_eq!(deletions, if values { 3 } else { 4 });
        }
        Ok(())
    }

    /// What a compaction reads to find an input without written entries is its
    /// own work: counted to it, and never to the reads made for callers. Nor is
    /// what it reads to look for an entry tied with the synthetic one.
    #[cfg(feature = "metrics")]
    #[test]
    fn major_compact_charges_the_look_for_synthetic_records_to_itself() -> crate::Result<()> {
        for columnar in [false, cfg!(feature = "columnar")] {
            for beside_values in [false, true] {
                let folder = tempfile::tempdir()?;
                let config = Config::new(
                    folder.path(),
                    SequenceNumberCounter::default(),
                    SequenceNumberCounter::default(),
                )
                .use_cache(alloc::sync::Arc::new(crate::Cache::with_capacity_bytes(0)))
                .index_block_pinning_policy(PinningPolicy::all(false));
                let (tree, _) = Tree::open(config, DirectoryLock::Acquire, NewFolderNames::Synced)?;
                tree.update_runtime_config(|cfg| cfg.columnar = columnar)?;
                if beside_values {
                    // Its seqnos reach past the deletion's, so only the block
                    // tells that no entry is tied with it.
                    tree.insert("c", "value", 4);
                    tree.insert("x", "value", 9);
                    tree.flush_active_memtable(0)?;
                }
                for (seqno, (key, end)) in (5..).zip([("c", "f"), ("m", "p")]) {
                    tree.remove_range(key, end, seqno);
                    tree.flush_active_memtable(0)?;
                }

                let case = format!("columnar: {columnar}, beside values: {beside_values}");
                let before = (tree.metrics().block_io(), tree.metrics().bytes_copied());
                let ran = tree.major_compact(u64::MAX, 0)?;
                assert!(ran.work.measured.read > 0, "{case}");
                assert_eq!(
                    (tree.metrics().block_io(), tree.metrics().bytes_copied()),
                    before,
                    "{case}"
                );
            }
        }
        Ok(())
    }

    /// The one entry of a table that holds range tombstones too may be a
    /// written one of any kind: a compaction keeps it.
    #[test]
    fn major_compact_one_written_entry_beside_range_tombstone_is_kept() -> crate::Result<()> {
        for key in ["a", "c"] {
            let folder = tempfile::tempdir()?;
            let tree = open(folder.path(), 16)?;
            tree.remove_range("c", "f", 5);
            tree.insert(key, "value", 6);
            tree.flush_active_memtable(0)?;
            tree.insert("x", "value", 7);
            tree.flush_active_memtable(0)?;

            tree.major_compact(u64::MAX, 0)?;
            assert!(tree.get(key, crate::SeqNo::MAX)?.is_some(), "{key}");

            let folder = tempfile::tempdir()?;
            let tree = open(folder.path(), 16)?;
            tree.insert(key, "value", 1);
            tree.flush_active_memtable(0)?;
            tree.remove_range("c", "f", 5);
            tree.remove(key, 6);
            tree.flush_active_memtable(0)?;

            tree.major_compact(u64::MAX, 0)?;
            assert!(tree.get(key, crate::SeqNo::MAX)?.is_none(), "{key}");
            let mut met = points_met(&tree)?;
            met.sort_unstable();
            assert_eq!(met, [1, 6], "{key}");
        }
        Ok(())
    }

    /// A range tombstone hides only what is strictly older, so of a value with
    /// its seqno the synthetic entry alone hides the one at its start. A
    /// compaction must not bring that value back.
    #[test]
    fn major_compact_value_tied_with_range_tombstone_reads_as_before() -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), 16)?;
        tree.insert("c", "value", 5);
        tree.insert("d", "value", 5);
        tree.flush_active_memtable(0)?;
        tree.remove_range("c", "f", 5);
        tree.flush_active_memtable(0)?;

        for state in ["flushed", "compacted"] {
            assert!(tree.get("c", crate::SeqNo::MAX)?.is_none(), "{state}");
            assert!(tree.get("d", crate::SeqNo::MAX)?.is_some(), "{state}");
            tree.major_compact(u64::MAX, 0)?;
        }
        Ok(())
    }

    /// A restricted view answers for its live suffix alone, whether the query
    /// has no lower bound, or starts below the restriction, at it, or above it.
    #[test]
    fn visit_seqno_range_restricted_view_meets_only_live_keys() -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        meets_only_live_keys(&open(folder.path(), 16)?)
    }

    /// The same for a columnar table.
    #[cfg(feature = "columnar")]
    #[test]
    fn visit_seqno_range_restricted_columnar_view_meets_only_live_keys() -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), 16)?;
        tree.update_runtime_config(|cfg| cfg.columnar = true)?;
        meets_only_live_keys(&tree)
    }

    /// A range that ends below the bound of a restricted view holds none of its
    /// keys, so no block of the view is read for it: damage to the first live
    /// one is no error of that query. A range ending on the bound does read it.
    #[test]
    fn visit_seqno_range_below_restriction_reads_no_block() -> crate::Result<()> {
        use std::io::{Seek, SeekFrom, Write};

        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), 16)?;
        for n in 0..500 {
            tree.insert(format!("k{n:04}"), "value", 5);
        }
        tree.flush_active_memtable(0)?;
        let version = tree.current_version();
        let table = version
            .iter_tables()
            .next()
            .expect("one table")
            .with_restriction("k0250".into());

        let first_live = table
            .block_index
            .iter()
            .find(|block| {
                block
                    .as_ref()
                    .is_ok_and(|block| block.end_key().as_ref() >= b"k0250".as_slice())
            })
            .expect("a live block")?;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(table.path.as_ref())?;
        file.seek(SeekFrom::Start(first_live.as_ref().offset().0))?;
        file.write_all(&[0xFF; 64])?;

        let visit = |hi| table.visit_seqno_range(5, 5, (Bound::Unbounded, hi), |_| Ok(true));
        for hi in [
            Bound::Included(b"k0100".as_slice()),
            Bound::Excluded(b"k0250"),
        ] {
            let answer = visit(hi);
            assert!(matches!(answer, Ok(false)), "to {hi:?}: {answer:?}");
        }
        assert!(visit(Bound::Included(b"k0250")).is_err());
        Ok(())
    }

    fn meets_only_live_keys(tree: &Tree) -> crate::Result<()> {
        let keys: Vec<String> = (0..500).map(|n| format!("k{n:04}")).collect();
        for key in &keys {
            tree.insert(key, "value", 5);
        }
        tree.flush_active_memtable(0)?;
        let version = tree.current_version();
        let table = version
            .iter_tables()
            .next()
            .expect("one table")
            .with_restriction("k0250".into());

        for (lo, first_live) in [
            (None, 250),
            (Some("k0000"), 250),
            (Some("k0249"), 250),
            (Some("k0250"), 250),
            (Some("k0300"), 300),
        ] {
            let lower = lo.map_or(Bound::Unbounded, |lo| Bound::Included(lo.as_bytes()));
            let mut met = Vec::new();
            table.visit_seqno_range(5, 5, (lower, Bound::Unbounded), |entry| {
                met.push(String::from_utf8_lossy(entry.key).into_owned());
                Ok(false)
            })?;
            assert_eq!(
                met,
                keys.get(first_live..).expect("a suffix"),
                "from {lo:?}"
            );
        }
        Ok(())
    }

    /// A blob tree's index has no blob files of its own to read from: asked for
    /// a separated value, it fails rather than pass the record over.
    #[test]
    fn has_changed_in_range_read_value_on_index_of_blob_tree_returns_error() -> crate::Result<()> {
        let folder = tempfile::tempdir()?;
        let config = Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(100),
        ));
        let (tree, _) = BlobTree::open(config, DirectoryLock::Acquire, NewFolderNames::Synced)?;
        tree.insert("k", vec![7_u8; 1_000], 5);
        tree.flush_active_memtable(0)?;

        let answer = tree
            .index
            .has_changed_in_range::<&str, _, _>(.., 5, 6, |_| Ok(ChangeVerdict::ReadValue));
        assert!(
            matches!(answer, Err(crate::Error::FeatureUnsupported(_))),
            "{answer:?}"
        );
        Ok(())
    }

    /// The change stream reads the same blocks: a lost entry is an error there
    /// too, not a shorter stream.
    #[test]
    fn scan_since_seqno_entry_undecodable_under_valid_checksum_returns_error() -> crate::Result<()>
    {
        let folder = tempfile::tempdir()?;
        let tree = tree_with_undecodable_last_entry(folder.path(), 16, UNKNOWN_VALUE_TYPE)?;

        let events = tree.scan_since_seqno(0).map(Iterator::count);
        assert!(events.is_err(), "the lost write read as {events:?} events");
        Ok(())
    }

    /// Walks one row page of `batch`, filled with the columns at the indexes
    /// `intrinsic` names, over every key and seqno, passing each row over; how
    /// many rows were handed out. `group` is the position of the page's first
    /// row among those the table's deletions name.
    #[cfg(feature = "columnar")]
    #[expect(clippy::indexing_slicing, reason = "the batch has the columns named")]
    fn walk_page(
        batch: &crate::table::columnar::ColumnBatch,
        intrinsic: &[usize],
        group: u32,
    ) -> crate::Result<usize> {
        use crate::table::column_page::{PageId, PageStamp};
        use crate::table::columnar::{Column, DecodeBudget, ValueColumns, WindowPage};

        let rows = batch.row_count;
        let stamp = |column_id| PageStamp {
            group_tag: 1,
            id: PageId { column_id, part: 0 },
            row_page: 0,
        };
        let encoded: Vec<crate::Slice> = batch
            .columns
            .iter()
            .map(|column| {
                column
                    .encode_page(
                        rows,
                        stamp(column.column_id),
                        crate::config::ColumnEncoding::Auto,
                    )
                    .map(crate::Slice::from)
            })
            .collect::<crate::Result<_>>()?;
        let parse =
            |at: usize| Column::parse_page(&encoded[at], rows, stamp(batch.columns[at].column_id));

        let comparator = crate::comparator::default_comparator();
        let window = super::Window {
            lo: Bound::Unbounded,
            hi: Bound::Unbounded,
            from: 0,
            last: crate::SeqNo::MAX,
            comparator: comparator.as_ref(),
        };
        let bitmap = crate::table::delete_bitmap::DeleteBitmap::new();
        let mut budget = DecodeBudget::default();
        let mut page = WindowPage::new(0, 0, rows, Some((&bitmap, group)))?;
        for &at in intrinsic {
            page.add(parse(at)?, &mut budget)?;
        }
        page.narrow(&window)?;
        let mut values = ValueColumns::default();
        values.add(rows, parse(3)?, &mut budget)?;
        values.finish()?;
        let mut met = 0;
        page.visit(&values, &window, &mut 0, &mut |_| {
            met += 1;
            Ok(false)
        })?;
        Ok(met)
    }

    /// A walk over a row page reads its key, seqno and value-type columns: a
    /// page lacking one, holding another in its place, or holding a row that
    /// is none, is refused, never read as one without rows to hand out.
    #[cfg(feature = "columnar")]
    #[test]
    #[expect(clippy::indexing_slicing, reason = "the batch has the columns named")]
    fn a_walk_over_a_malformed_row_page_is_refused() {
        use crate::table::columnar::{ColumnBatch, WindowPage, entries_to_column_batch};

        let entry = |key: &str, seqno| {
            crate::InternalValue::from_components(key, "value", seqno, crate::ValueType::Value)
        };
        let batch = entries_to_column_batch(&[entry("a", 5), entry("b", 3)]).expect("batch");
        let refused = |batch: &ColumnBatch, columns: &[usize], group| match walk_page(
            batch, columns, group,
        ) {
            Err(error) => format!("{error:?}"),
            Ok(met) => panic!("columns {columns:?} at {group}: {met} rows"),
        };
        assert_eq!(walk_page(&batch, &[0, 1, 2], 0).expect("a whole page"), 2);
        assert!(refused(&batch, &[0, 1], 0).contains("missing the intrinsic columns"));
        assert!(refused(&batch, &[0, 1, 2, 3], 0).contains("unexpected intrinsic column layout"));
        assert!(refused(&batch, &[0, 1, 2], u32::MAX).contains("position exceeds u32::MAX"));

        let mut nullable_keys = batch.clone();
        nullable_keys.columns[0].validity = Some(vec![0b11]);
        assert!(
            refused(&nullable_keys, &[0, 1, 2], 0).contains("unexpected intrinsic column layout")
        );

        let mut unknown_type = batch.clone();
        unknown_type.columns[2].data = vec![0, 0xFF].into();
        assert!(refused(&unknown_type, &[0, 1, 2], 0).contains("ValueType"));

        let mut empty_key = batch;
        // Three offsets, none of them past the first: two keys of no bytes.
        empty_key.columns[0].data = vec![0_u8; 12].into();
        assert!(refused(&empty_key, &[0, 1, 2], 0).contains("user key is empty"));

        assert!(WindowPage::new(0, 0, 0, None).is_err(), "a page of no rows");
    }
}
