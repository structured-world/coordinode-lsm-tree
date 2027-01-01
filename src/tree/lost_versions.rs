// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Point reads over the key ranges tables list as lost to damage: whether what
//! a read of a key would answer with is newer than every version lost of it.

use super::{TableEntry, TableEntryWithBlock, TablePointLookup, TableValue, Tree};
use crate::{
    DamagedRange, InternalValue, PinnableSlice, SeqNo, Table, UserKey, comparator::UserComparator,
    memtable::Memtable, range::MergeWalk, version::SuperVersion,
};
use alloc::sync::Arc;
#[cfg(feature = "columnar")]
use alloc::vec::Vec;
use core::ops::Bound;

/// A version of a key as a table lookup finds it, kept when it is a tombstone.
struct WithTombstones<T>(T);

impl<T: TablePointLookup> TablePointLookup for WithTombstones<T> {
    fn lookup(
        table: &Table,
        key: &[u8],
        seqno: SeqNo,
        key_hash: u64,
    ) -> crate::Result<Option<Self>> {
        Ok(T::lookup(table, key, seqno, key_hash)?.map(Self))
    }

    fn entry_seqno(&self) -> SeqNo {
        self.0.entry_seqno()
    }

    fn filter_tombstone(self) -> Option<Self> {
        Some(self)
    }
}

/// The newest version of a key a read sees, a tombstone too, by where it was
/// found.
enum NewestVersion<T> {
    InMemory(InternalValue),
    InTable(T),
}

impl<T: TablePointLookup> NewestVersion<T> {
    fn seqno(&self) -> SeqNo {
        match self {
            Self::InMemory(entry) => entry.key.seqno,
            Self::InTable(found) => found.entry_seqno(),
        }
    }
}

/// The newest version lost of a key a read asks for: the highest seqno it can
/// have, and the range that lists it.
pub(crate) type LostVersion<'a> = (SeqNo, &'a DamagedRange);

/// The error of a read that would answer with a version no newer than a lost
/// one `range` lists.
#[cold]
pub(crate) fn damaged(range: &DamagedRange) -> crate::Error {
    crate::Error::Damaged(alloc::boxed::Box::new(range.clone()))
}

/// How far down its versions a read of a key goes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadDepth {
    /// To the newest version, whatever it is.
    NewestVersion,
    /// Through the merge operands on top to the first other version.
    ThroughOperands,
}

impl Tree {
    /// [`Self::newest_lost_version`], for a read of any version: one that lists
    /// no damaged range is told by a flag.
    #[inline]
    pub(crate) fn lost_version<'a>(
        super_version: &'a SuperVersion,
        key: &'a [u8],
        seqno: SeqNo,
        comparator: &'a dyn UserComparator,
    ) -> Option<LostVersion<'a>> {
        if super_version.version.holds_damaged_ranges() {
            Self::newest_lost_version(super_version, key, seqno, comparator)
        } else {
            None
        }
    }

    /// [`Self::get_value`] of a key with a `lost` version. Like its siblings
    /// below it stays out of line, so that a read of any other key does not pay
    /// for its registers and stack.
    ///
    /// # Errors
    ///
    /// As [`Self::newest_version_above`].
    #[cold]
    #[inline(never)]
    pub(super) fn value_above_lost(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
        lost: LostVersion<'_>,
    ) -> crate::Result<Option<TableValue>> {
        let newest = match Self::newest_version_above::<TableValue>(
            super_version,
            key,
            seqno,
            comparator,
            lost,
        )? {
            NewestVersion::InMemory(entry) => (entry.key.value_type, entry.key.seqno, entry.value),
            NewestVersion::InTable(found) => found,
        };
        Ok(newest.filter_tombstone().filter(|(_, entry_seqno, _)| {
            !Self::is_suppressed_by_range_tombstones(
                super_version,
                key,
                *entry_seqno,
                seqno,
                comparator,
            )
        }))
    }

    /// [`Self::get_internal_entry_from_version`] of a key with a `lost` version.
    ///
    /// # Errors
    ///
    /// As [`Self::newest_version_above`].
    #[cold]
    #[inline(never)]
    pub(super) fn entry_above_lost(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
        lost: LostVersion<'_>,
    ) -> crate::Result<Option<InternalValue>> {
        let (NewestVersion::InMemory(entry) | NewestVersion::InTable(entry)) =
            Self::newest_version_above::<TableEntry>(super_version, key, seqno, comparator, lost)?;
        Ok(entry.filter_tombstone().filter(|entry| {
            !Self::is_suppressed_by_range_tombstones(
                super_version,
                key,
                entry.key.seqno,
                seqno,
                comparator,
            )
        }))
    }

    /// [`Self::resolve_or_passthrough_pinned`] of a key with a `lost` version.
    ///
    /// # Errors
    ///
    /// As [`Self::newest_version_above`], or whatever resolving the version
    /// fails with.
    #[cold]
    #[inline(never)]
    pub(super) fn pinned_above_lost(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        merge_operator: Option<&Arc<dyn crate::MergeOperator>>,
        comparator: &dyn UserComparator,
        blob_source: impl FnOnce() -> Option<crate::blob_tree::BlobSource>,
        lost: LostVersion<'_>,
    ) -> crate::Result<Option<PinnableSlice>> {
        let (entry, block) = match Self::newest_version_above::<TableEntryWithBlock>(
            super_version,
            key,
            seqno,
            comparator,
            lost,
        )? {
            NewestVersion::InMemory(entry) => (entry, None),
            NewestVersion::InTable((entry, block)) => (entry, Some(block)),
        };
        Self::resolve_pinned_entry(
            super_version,
            key,
            entry,
            seqno,
            merge_operator,
            comparator,
            |value| match block {
                Some(block) => PinnableSlice::pinned(block, value),
                None => PinnableSlice::owned(value),
            },
            blob_source,
        )
    }

    /// The newest version of `key` a read at `seqno` sees, a tombstone too,
    /// when it is newer than the `lost` one. The one lookup the read makes: the
    /// version is both what is judged and what answers.
    ///
    /// # Errors
    ///
    /// [`Error::Damaged`](crate::Error::Damaged) when it is not newer or there
    /// is none, or whatever reading it fails with.
    fn newest_version_above<T: TablePointLookup>(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
        (newest_lost, range): LostVersion<'_>,
    ) -> crate::Result<NewestVersion<T>> {
        Self::newest_version::<T>(super_version, key, seqno, comparator)?
            .filter(|newest| newest.seqno() > newest_lost)
            .ok_or_else(|| damaged(range))
    }

    /// Fails when a scan of `bounds` at `seqno` would meet a version lost to
    /// damage that nothing newer deletes.
    ///
    /// # Errors
    ///
    /// [`Error::Damaged`](crate::Error::Damaged) then, or whatever telling
    /// fails with.
    #[cfg(feature = "columnar")]
    #[inline]
    pub(crate) fn check_range_not_lost(
        &self,
        super_version: &SuperVersion,
        bounds: (&Bound<UserKey>, &Bound<UserKey>),
        seqno: SeqNo,
    ) -> crate::Result<()> {
        if super_version.version.holds_damaged_ranges() {
            self.find_lost_in_range(super_version, bounds, seqno)
        } else {
            Ok(())
        }
    }

    #[cfg(feature = "columnar")]
    #[cold]
    fn find_lost_in_range(
        &self,
        super_version: &SuperVersion,
        bounds: (&Bound<UserKey>, &Bound<UserKey>),
        seqno: SeqNo,
    ) -> crate::Result<()> {
        let mut tombstones: Vec<_> = core::iter::once(&super_version.active_memtable)
            .chain(super_version.sealed_memtables.iter())
            .flat_map(|memtable| memtable.range_tombstones_sorted())
            .collect();
        tombstones.extend(
            super_version
                .version
                .iter_tables()
                .flat_map(Table::visible_range_tombstones)
                .map(alloc::borrow::Cow::into_owned),
        );
        let tombstones: Vec<_> = tombstones.into_iter().map(|rt| (rt, seqno)).collect();
        let state = crate::range::IterState {
            version: super_version.clone(),
            ephemeral: None,
            merge_operator: self.config.merge_operator.clone(),
            blob_source: None,
            comparator: self.config.comparator.clone(),
            prefix_hash: None,
            #[cfg(feature = "metrics")]
            metrics: None,
        };
        // No rows are asked for, so none is merged.
        let chain = crate::damaged_range::scan::LostChain::default();
        crate::damaged_range::scan::LostInScan::of(&state, &tombstones, bounds, seqno, &chain)
            .and_then(|mut lost| lost.next(crate::damaged_range::scan::Side::Front, || None))
            .map_or(Ok(()), |found| found.map(|_| ()))
    }

    /// The newest version of `key` lost to damage that a read at `seqno` would
    /// see.
    #[cold]
    pub(crate) fn newest_lost_version<'a>(
        super_version: &'a SuperVersion,
        key: &'a [u8],
        seqno: SeqNo,
        comparator: &'a dyn UserComparator,
    ) -> Option<LostVersion<'a>> {
        super_version
            .version
            .sorted_damaged_ranges(comparator)
            .near((Bound::Included(key), Bound::Included(key)), comparator)
            .filter(|range| range.lowest_seqno() < seqno)
            .filter_map(|range| {
                // A seqno below `seqno` exists, the range's lowest.
                let highest = range.highest_lost_of(key, comparator)?.min(seqno - 1);
                Some((highest, range))
            })
            .filter(|(highest, _)| {
                !Self::is_suppressed_by_range_tombstones(
                    super_version,
                    key,
                    *highest,
                    seqno,
                    comparator,
                )
            })
            .max_by_key(|(highest, _)| *highest)
    }

    /// Fails when a scan at `seqno` that resolved `key` by going to `depth`,
    /// under `overlay`, a memtable with its own cutoff, answers with a version
    /// no newer than one lost to damage. A point read, which has the version it
    /// answers with, asks no lookup for it ([`Self::newest_version_above`]).
    ///
    /// # Errors
    ///
    /// [`Error::Damaged`](crate::Error::Damaged) then, or whatever reading the
    /// versions of the key fails with.
    #[cold]
    pub(crate) fn check_versions_not_lost(
        super_version: &SuperVersion,
        overlay: Option<&(Arc<Memtable>, SeqNo)>,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
        depth: ReadDepth,
    ) -> crate::Result<()> {
        let Some((newest_lost, range)) =
            Self::newest_lost_version(super_version, key, seqno, comparator)
        else {
            return Ok(());
        };
        // What ends the read above the lost version may lie in any source, a
        // base of the same seqno as an operand on top of it included.
        let ends_above = overlay.is_some_and(|(memtable, cutoff)| {
            overlay_ends_above(memtable, *cutoff, key, newest_lost, depth)
        }) || match depth {
            ReadDepth::NewestVersion => {
                Self::newest_version::<TableValue>(super_version, key, seqno, comparator)?
                    .is_some_and(|newest| newest.seqno() > newest_lost)
            }
            ReadDepth::ThroughOperands => {
                MergeWalk::new(super_version, key, seqno).ends_above(newest_lost)?
            }
        };
        if ends_above {
            Ok(())
        } else {
            Err(damaged(range))
        }
    }

    /// The newest version of `key` a read at `seqno` sees, a tombstone too.
    fn newest_version<T: TablePointLookup>(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
    ) -> crate::Result<Option<NewestVersion<T>>> {
        let in_memory = super_version
            .active_memtable
            .get(key, seqno)
            .or_else(|| Self::get_internal_entry_from_sealed_memtables(super_version, key, seqno));
        if let Some(entry) = in_memory {
            return Ok(Some(NewestVersion::InMemory(entry)));
        }
        let found = Self::find_in_tables::<WithTombstones<T>>(
            &super_version.version,
            key,
            seqno,
            crate::hash::hash64(key),
            comparator,
        )?;
        Ok(found.map(|found| NewestVersion::InTable(found.0)))
    }
}

/// Whether a read of `key` going to `depth` ends in `overlay`, read at
/// `cutoff`, at something newer than `seqno`.
fn overlay_ends_above(
    overlay: &Memtable,
    cutoff: SeqNo,
    key: &[u8],
    seqno: SeqNo,
    depth: ReadDepth,
) -> bool {
    let mut deleted = false;
    overlay.for_each_range_tombstone_containing(key, |rt| {
        deleted |= rt.visible_at(cutoff) && rt.seqno > seqno;
    });
    if deleted {
        return true;
    }
    let versions = crate::range::internal_bounds(
        &Bound::Included(UserKey::from(key)),
        &Bound::Included(UserKey::from(key)),
    );
    overlay
        .range_internal(versions)
        .take_while(|version| version.key.seqno > seqno)
        .filter(|version| version.key.seqno < cutoff)
        .any(|version| {
            depth == ReadDepth::NewestVersion || !version.key.value_type.is_merge_operand()
        })
}

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test code"
)]
mod tests;
