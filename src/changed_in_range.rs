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
        /// a weak tombstone, or an indirection (on a `BlobTree`).
        kind: ValueType,
        /// The seqno at which the record was committed.
        seqno: SeqNo,
        /// The value of this very version, not of the key's newest. `None`
        /// for a KV-separated value until [`ChangeVerdict::ReadValue`] asks
        /// for it; always `Some` for an inline value, and empty for a
        /// tombstone, which carries none.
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
    /// Only for a point record whose `value` is `None` (a KV-separated value
    /// on a `BlobTree`). For any other record it decides nothing, and the
    /// query fails rather than pass a possible change over.
    ReadValue,
}

/// A point entry borrowed from where it lies: a loaded block or a memtable's
/// arena.
#[derive(Clone, Copy)]
pub(crate) struct PointEntry<'a> {
    pub(crate) key: &'a [u8],
    pub(crate) kind: ValueType,
    pub(crate) seqno: SeqNo,
    pub(crate) value: &'a [u8],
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
    fn holds_no_key(&self) -> bool {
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

    fn holds_seqno(&self, seqno: SeqNo) -> bool {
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

    fn point(&mut self, version: &Version, entry: PointEntry<'_>) -> crate::Result<bool> {
        let PointEntry {
            key,
            kind,
            seqno,
            value,
        } = entry;
        let separated = kind.is_indirection() || kind.is_cell_row();
        let verdict = (self.judge)(&ChangeRecord::Point {
            key,
            kind,
            seqno,
            value: (!separated).then_some(value),
        })?;
        if !separated || verdict != ChangeVerdict::ReadValue {
            return decided(verdict);
        }

        // The resolver owns what it resolves; the copy is a handle's, made
        // only for a value about to be read from its file.
        let item = InternalValue::from_components(key, value, seqno, kind);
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
            let value = entry.value();
            let entry = PointEntry {
                key: entry.user_key(),
                kind: entry.value_type(),
                seqno,
                value: &value,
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
    Ok(false)
}
