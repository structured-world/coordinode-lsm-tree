// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What a table records as lost to damage: the ranges of keys it lists, and
//! its entries whose value, or a cell of it, is marked as lost.

use super::Table;
use crate::{SeqNo, damaged_range::DamagedRange};
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

impl Table {
    /// Whether the table lists a range of keys lost to damage.
    pub(crate) fn lists_damage(&self) -> bool {
        !self.0.damaged_ranges.is_empty()
    }

    /// Whether the table lists ranges of lost keys and holds nothing else. Its
    /// one row is made up ([`DamagedRange::stand_in_row`]): the lowest seqno
    /// recorded, which only such a table has at the end of the seqno space,
    /// has every read pass it by, and a walk over whole tables asks here.
    pub(crate) fn holds_marks_alone(&self) -> bool {
        self.metadata.seqnos.0 == SeqNo::MAX
    }

    /// Whether `entry` of this table is the made-up row of a table of marks
    /// alone, which no lookup finds by design.
    #[cfg(feature = "std")]
    pub(super) fn is_made_up(&self, entry: &crate::InternalValue) -> bool {
        entry.key.seqno == SeqNo::MAX && self.holds_marks_alone()
    }

    /// The ranges of keys the table lists as lost, as this view shows them and
    /// at the seqnos the tree reads them.
    pub(crate) fn listed_damaged_ranges(&self) -> impl Iterator<Item = DamagedRange> + '_ {
        self.0
            .damaged_ranges
            .iter()
            .filter_map(|range| match &self.1 {
                Some(bound) => range.part_from_key(bound, self.comparator.as_ref()),
                None => Some(range.clone()),
            })
            .map(|range| range.raised_by(self.global_seqno()))
    }

    /// Adds to `lost` a range of one key for each entry whose value, or a cell
    /// of it, was lost.
    ///
    /// # Errors
    ///
    /// Fails when a block of a table holding such entries cannot be read.
    pub(crate) fn collect_damaged_values(&self, lost: &mut Vec<DamagedRange>) -> crate::Result<()> {
        if self.metadata.damaged_value_count == 0 {
            return Ok(());
        }
        for entry in self.range(..) {
            let entry = entry?;
            let key = entry.key;
            if key.value_type.is_damaged()
                || (key.value_type.is_cell_row()
                    && crate::blob_tree::field_row::holds_lost_cell(&entry.value)?)
            {
                lost.push(DamagedRange::new(
                    key.user_key.clone(),
                    key.user_key,
                    key.seqno,
                    key.seqno,
                ));
            }
        }
        Ok(())
    }
}
