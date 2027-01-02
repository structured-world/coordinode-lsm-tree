// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Point reads over the key ranges tables list as lost to damage: whether what
//! a read of a key would answer with is newer than every version lost of it.

use super::{TableEntry, TableEntryWithBlock, TablePointLookup, Tree};
use crate::{
    DamagedRange, InternalValue, PinnableSlice, SeqNo, Table, UserKey,
    comparator::UserComparator,
    memtable::Memtable,
    range::MergeWalk,
    value::KeyVersion,
    version::{SuperVersion, Version},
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

    fn is_tombstone(&self) -> bool {
        // It is judged by its seqno like any other version.
        false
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

/// Of each range `version` lists that lost a version of `key` a read at `seqno`
/// would see, the newest such version. Tombstones over them are not looked at.
pub(crate) fn lost_versions_of<'a>(
    version: &'a Version,
    key: &'a [u8],
    seqno: SeqNo,
    comparator: &'a dyn UserComparator,
) -> impl Iterator<Item = LostVersion<'a>> {
    version
        .sorted_damaged_ranges(comparator)
        .near((Bound::Included(key), Bound::Included(key)), comparator)
        .filter(move |range| range.lowest_seqno() < seqno)
        .filter_map(move |range| {
            // A seqno below `seqno` exists, the range's lowest.
            let highest = range.highest_lost_of(key, comparator)?.min(seqno - 1);
            Some((highest, range))
        })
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
    ) -> crate::Result<Option<KeyVersion>> {
        let newest: KeyVersion =
            match Self::newest_version_above(super_version, key, seqno, comparator, lost)? {
                NewestVersion::InMemory(entry) => entry.into(),
                NewestVersion::InTable(found) => found,
            };
        let hidden = newest.is_tombstone()
            || Self::is_suppressed_by_range_tombstones(
                super_version,
                key,
                newest.seqno,
                seqno,
                comparator,
            );
        Ok((!hidden).then_some(newest))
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
        let hidden = entry.is_tombstone()
            || Self::is_suppressed_by_range_tombstones(
                super_version,
                key,
                entry.key.seqno,
                seqno,
                comparator,
            );
        Ok((!hidden).then_some(entry))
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
        let mut tombstones = Vec::new();
        for memtable in core::iter::once(&super_version.active_memtable)
            .chain(super_version.sealed_memtables.iter())
        {
            // Over every key: what is left of a lost range is reported whole,
            // past the bounds too.
            memtable.for_each_visible_range_tombstone(
                (Bound::Unbounded, Bound::Unbounded),
                seqno,
                |rt| tombstones.push((rt.clone(), seqno)),
            );
        }
        tombstones.extend(
            super_version
                .version
                .iter_tables()
                .flat_map(Table::visible_range_tombstones)
                .map(|rt| (rt.into_owned(), seqno)),
        );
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
        crate::damaged_range::scan::LostInScan::of(&state, &tombstones, bounds, seqno)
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
        lost_versions_of(&super_version.version, key, seqno, comparator)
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

    /// Whether a read of `key` at `seqno` going to `depth`, under `overlay`, a
    /// memtable with its own cutoff, ends at something newer than `lost`. Looks
    /// the key up, so it may see a write a scan begun before does not.
    ///
    /// # Errors
    ///
    /// Whatever reading the versions of the key fails with.
    #[cold]
    pub(crate) fn read_ends_above(
        super_version: &SuperVersion,
        overlay: Option<&(Arc<Memtable>, SeqNo)>,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
        depth: ReadDepth,
        lost: SeqNo,
    ) -> crate::Result<bool> {
        // What ends the read above the lost version may lie in any source, a
        // base of the same seqno as an operand on top of it included.
        if overlay.is_some_and(|(memtable, cutoff)| {
            overlay_ends_above(memtable, *cutoff, key, lost, depth)
        }) {
            return Ok(true);
        }
        match depth {
            ReadDepth::NewestVersion => {
                Ok(
                    Self::newest_version::<KeyVersion>(super_version, key, seqno, comparator)?
                        .is_some_and(|newest| newest.seqno() > lost),
                )
            }
            ReadDepth::ThroughOperands => {
                MergeWalk::new(super_version, key, seqno).ends_above(lost)
            }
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
        .range_entries(versions)
        .take_while(|version| version.seqno() > seqno)
        .filter(|version| version.seqno() < cutoff)
        .any(|version| {
            depth == ReadDepth::NewestVersion || !version.value_type().is_merge_operand()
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
