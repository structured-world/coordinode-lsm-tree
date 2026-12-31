// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Point reads over the key ranges tables list as lost to damage: whether what
//! a read of a key would answer with is newer than every version lost of it.

use super::{TablePointLookup, Tree};
use crate::{
    DamagedRange, SeqNo, Table, UserKey, comparator::UserComparator, memtable::Memtable,
    range::MergeWalk, version::SuperVersion,
};
use alloc::sync::Arc;
#[cfg(feature = "columnar")]
use alloc::vec::Vec;
use core::ops::Bound;

/// The seqno of a version of a key as it is found: a tombstone too.
struct VersionFound(SeqNo);

impl TablePointLookup for VersionFound {
    fn lookup(
        table: &Table,
        key: &[u8],
        seqno: SeqNo,
        key_hash: u64,
    ) -> crate::Result<Option<Self>> {
        Ok(table
            .get_value(key, seqno, key_hash)?
            .map(|(_, seqno, _)| Self(seqno)))
    }

    fn entry_seqno(&self) -> SeqNo {
        self.0
    }

    fn filter_tombstone(self) -> Option<Self> {
        Some(self)
    }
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
    /// Fails when a read of `key` at `seqno` going to `depth` would answer
    /// with a version no newer than one lost to damage.
    ///
    /// # Errors
    ///
    /// [`Error::Damaged`](crate::Error::Damaged) then, or whatever reading the
    /// versions of the key fails with.
    #[inline]
    pub(crate) fn check_not_lost(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
        depth: ReadDepth,
    ) -> crate::Result<()> {
        if super_version.version.holds_damaged_ranges() {
            Self::check_versions_not_lost(super_version, None, key, seqno, comparator, depth)
        } else {
            Ok(())
        }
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
        crate::damaged_range::scan::LostInScan::of(&state, &tombstones, bounds, seqno)
            .and_then(|mut lost| lost.next(crate::damaged_range::scan::Side::Front, || None))
            .map_or(Ok(()), |found| found.map(|_| ()))
    }

    /// The newest version of `key` lost to damage that a read at `seqno` would
    /// see, by the highest seqno it can have, and the range that lists it.
    pub(crate) fn newest_lost_version<'a>(
        super_version: &'a SuperVersion,
        key: &'a [u8],
        seqno: SeqNo,
        comparator: &'a dyn UserComparator,
    ) -> Option<(SeqNo, &'a DamagedRange)> {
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

    /// [`Self::check_not_lost`] of a version known to list damaged ranges,
    /// read under `overlay`, a memtable with its own cutoff.
    ///
    /// # Errors
    ///
    /// As [`Self::check_not_lost`].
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
                Self::newest_seqno_of(super_version, key, seqno, comparator)?
                    .is_some_and(|newest| newest > newest_lost)
            }
            ReadDepth::ThroughOperands => {
                MergeWalk::new(super_version, key, seqno).ends_above(newest_lost)?
            }
        };
        if ends_above {
            Ok(())
        } else {
            Err(crate::Error::Damaged(alloc::boxed::Box::new(range.clone())))
        }
    }

    /// The seqno of the newest version of `key` a read at `seqno` sees, a
    /// tombstone too.
    fn newest_seqno_of(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
    ) -> crate::Result<Option<SeqNo>> {
        let in_memory = super_version
            .active_memtable
            .get(key, seqno)
            .or_else(|| Self::get_internal_entry_from_sealed_memtables(super_version, key, seqno));
        if let Some(entry) = in_memory {
            return Ok(Some(entry.key.seqno));
        }
        let found = Self::find_in_tables::<VersionFound>(
            &super_version.version,
            key,
            seqno,
            crate::hash::hash64(key),
            comparator,
        )?;
        Ok(found.map(|found| found.0))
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
