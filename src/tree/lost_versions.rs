// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Point reads over the key ranges tables list as lost to damage: whether what
//! a read of a key would answer with is newer than every version lost of it.

use super::{TablePointLookup, Tree};
use crate::{
    DamagedRange, SeqNo, Table, ValueType, comparator::UserComparator, memtable::Memtable,
    version::SuperVersion,
};
#[cfg(feature = "columnar")]
use crate::{
    UserKey,
    damaged_range::scan::{LostInScan, Side},
};
use alloc::sync::Arc;
#[cfg(feature = "columnar")]
use alloc::vec::Vec;
#[cfg(feature = "columnar")]
use core::ops::Bound;

/// A version of a key as it is found: a tombstone too.
struct VersionFound {
    value_type: ValueType,
    seqno: SeqNo,
}

impl TablePointLookup for VersionFound {
    fn lookup(
        table: &Table,
        key: &[u8],
        seqno: SeqNo,
        key_hash: u64,
    ) -> crate::Result<Option<Self>> {
        Ok(table
            .get_value(key, seqno, key_hash)?
            .map(|(value_type, seqno, _)| Self { value_type, seqno }))
    }

    fn entry_seqno(&self) -> SeqNo {
        self.seqno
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
        LostInScan::of(&state, &tombstones, bounds, seqno)
            .and_then(|mut lost| lost.next(Side::Front, || None))
            .map_or(Ok(()), |found| found.map(|_| ()))
    }

    /// The newest version of `key` lost to damage that a read at `seqno` would
    /// see, by the highest seqno it can have, and the range that lists it.
    pub(crate) fn newest_lost_version(
        super_version: &SuperVersion,
        key: &[u8],
        seqno: SeqNo,
        comparator: &dyn UserComparator,
    ) -> Option<(SeqNo, DamagedRange)> {
        super_version
            .version
            .listed_damaged_ranges()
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
        let key_hash = crate::hash::hash64(key);
        let mut below = seqno;
        let mut below_in_overlay = overlay.map_or(seqno, |(_, cutoff)| *cutoff);
        loop {
            let overlaid = overlay.and_then(|(memtable, _)| memtable.get(key, below_in_overlay));
            let found = match overlaid
                .or_else(|| super_version.active_memtable.get(key, below))
                .or_else(|| {
                    Self::get_internal_entry_from_sealed_memtables(super_version, key, below)
                }) {
                Some(entry) => Some(VersionFound {
                    value_type: entry.key.value_type,
                    seqno: entry.key.seqno,
                }),
                None => Self::find_in_tables::<VersionFound>(
                    &super_version.version,
                    key,
                    below,
                    key_hash,
                    comparator,
                )?,
            };
            match found {
                Some(found) if found.seqno > newest_lost => {
                    if depth == ReadDepth::NewestVersion || !found.value_type.is_merge_operand() {
                        return Ok(());
                    }
                    below = below.min(found.seqno);
                    below_in_overlay = found.seqno;
                }
                _ => return Err(crate::Error::Damaged(alloc::boxed::Box::new(range))),
            }
        }
    }
}
