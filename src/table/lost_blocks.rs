// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The data blocks of a table that cannot be read back, found when a
//! compaction over the table fails on one, so that its next run passes over
//! them and records what they held as lost.

use super::Table;
use crate::{
    SeqNo,
    blob_tree::{
        FragmentationEntry, FragmentationMap,
        links::{collect_indirections, fold_blob_links},
    },
    damaged_range::DamagedRange,
    vlog::BlobFileId,
};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

/// The blocks of one table that cannot be read back.
#[derive(Debug, Default)]
pub(crate) struct LostBlocks {
    /// Where the blocks lie in the file, an offset and a length each,
    /// ascending.
    extents: Vec<(u64, u64)>,
    /// What the blocks held, neighbouring ones as one range, at the seqnos the
    /// table stores.
    ranges: Vec<DamagedRange>,
    /// The blob objects only the blocks' rows owned.
    references: LostReferences,
}

/// The blob objects the rows of lost blocks owned: garbage once a compaction
/// replaces the table, as no row that could release them is left.
#[derive(Clone, Debug, Default)]
pub(crate) struct LostReferences {
    /// What they take in each blob file.
    pub(crate) garbage: FragmentationMap,
    /// Those the lost rows of cells owned, as
    /// [`Table::owned_blob_objects`] lists them.
    pub(crate) cell_objects: Vec<(BlobFileId, u64)>,
}

impl LostBlocks {
    /// The blob objects only the blocks' rows owned.
    pub(crate) fn references(&self) -> &LostReferences {
        &self.references
    }

    /// Whether the block at `offset` is one of them.
    pub(crate) fn contains(&self, offset: u64) -> bool {
        self.extents
            .binary_search_by_key(&offset, |&(at, _)| at)
            .is_ok()
    }

    /// Whether every block of `other` is one of these.
    pub(crate) fn include(&self, other: &Self) -> bool {
        other.extents.iter().all(|&(at, _)| self.contains(at))
    }

    /// Where those from byte `from` on lie, an offset and a length each,
    /// ascending.
    #[cfg(feature = "std")]
    pub(crate) fn extents_from(&self, from: u64) -> &[(u64, u64)] {
        let first = self.extents.partition_point(|&(at, _)| at < from);
        self.extents.get(first..).unwrap_or_default()
    }
}

impl Table {
    /// The blocks [`Self::find_lost_blocks`] found, `None` when it was never
    /// asked or found none.
    pub(crate) fn lost_blocks(&self) -> Option<Arc<LostBlocks>> {
        self.0.lost_blocks.get()
    }

    /// Reads every live data block from the file, past the cache, and keeps
    /// those that fail twice as lost. Returns them, `None` when there is none.
    ///
    /// Rows a block still holds are never read around its damage: the block is
    /// lost whole.
    ///
    /// # Errors
    ///
    /// Fails, keeping nothing, when a read fails for a reason that is not the
    /// block's own bytes, or when the block index cannot be read.
    #[cfg(feature = "std")]
    pub(crate) fn find_lost_blocks(&self) -> crate::Result<Option<Arc<LostBlocks>>> {
        self.find_lost_blocks_counting(&|_| {})
    }

    /// [`Self::find_lost_blocks`], telling `read` the bytes of a block each
    /// time it is read from the file, also when the search then fails.
    ///
    /// # Errors
    ///
    /// As [`Self::find_lost_blocks`].
    pub(crate) fn find_lost_blocks_counting(
        &self,
        read: &dyn Fn(u64),
    ) -> crate::Result<Option<Arc<LostBlocks>>> {
        loop {
            let mark = self.0.lost_blocks.begin_search();
            let lost = self.search_lost_blocks(read)?.map(Arc::new);
            if self.0.lost_blocks.keep(lost.clone(), mark) {
                return Ok(lost);
            }
        }
    }

    /// The blocks that cannot be read back now, `count` told what is read.
    fn search_lost_blocks(&self, count: &dyn Fn(u64)) -> crate::Result<Option<LostBlocks>> {
        // Damage to a row nobody wrote loses nothing, and no merge reads it.
        if self.holds_marks_alone() {
            return Ok(None);
        }
        let known = self.lost_blocks();
        let mut lost = LostBlocks::default();
        // The last key of the block before, when it was read, with the seqno
        // its versions not in that block are below, and whether the block
        // before was lost.
        let mut before = None;
        let mut extends = false;
        // What the rows read back reference in blob files.
        let links_blobs = self.regions.linked_blob_files.is_some();
        let mut held = crate::HashMap::default();
        let mut held_cells = Vec::new();

        let punch = self.punch_offset()?;
        for keyed in self.untraced_index_walk() {
            let keyed = keyed?;
            let handle = *keyed.as_ref();
            let offset = handle.offset().0;
            if offset < punch {
                continue;
            }
            // A compaction follows the rows' references too: a block with one
            // that does not decode is as lost to it as one that fails whole.
            let read = Self::twice_or_damage(|| {
                let block = self.decode_from_disk(&handle);
                // A damaged block was read too, a refused one was not.
                if block
                    .as_ref()
                    .map_or_else(crate::Error::is_block_damage, |_| true)
                {
                    count(u64::from(handle.size()));
                }
                let block = block?;
                let last = block.entries.last();
                let ends_in_operand = last.is_some_and(|row| row.key.value_type.is_merge_operand());
                let references = if links_blobs {
                    collect_indirections(&block.entries)?
                } else {
                    Vec::new()
                };
                Ok((references, ends_in_operand))
            })?;
            let error = match read {
                Ok((references, ends_in_operand)) => {
                    fold_blob_links(&mut held, &mut held_cells, &references);
                    extends = false;
                    // Below an operand its base may follow at the same seqno.
                    // No row is at the last one, so the sum does not overflow.
                    let below = keyed.seqno() + SeqNo::from(ends_in_operand);
                    before = Some((keyed.end_key().clone(), below));
                    continue;
                }
                Err(error) => error,
            };
            if !known.as_ref().is_some_and(|known| known.contains(offset)) {
                log::error!(
                    "table {} at {}: the data block at offset {offset} cannot be read back \
                     ({error}); a compaction records its keys as damaged",
                    self.metadata.id,
                    self.path.display(),
                );
            }

            let (lowest, highest) = self.seqnos_of_block(offset);
            let end = keyed.end_key().clone();
            let range = match before.take() {
                Some((start, seqno)) => {
                    DamagedRange::new(start, end, lowest, highest).with_start_below(seqno)
                }
                // Nothing before it in this view.
                None => DamagedRange::new(self.first_live_key(), end, lowest, highest),
            };
            lost.extents.push((offset, u64::from(handle.size())));
            match lost.ranges.last_mut() {
                Some(last) if extends => last.extend_over(range),
                _ => lost.ranges.push(range),
            }
            extends = true;
        }

        if links_blobs && !lost.extents.is_empty() {
            lost.references = if self.1.is_none() {
                self.references_besides(&held, held_cells)?
            } else {
                // The table's links count the rows of the part a slice took
                // over too, which this view cannot tell from the lost ones.
                known.map_or_default(|k| k.references.clone())
            };
        }

        Ok((!lost.extents.is_empty()).then_some(lost))
    }

    /// The lowest key this view of the table can hold.
    fn first_live_key(&self) -> crate::UserKey {
        let min = self.metadata.key_range.min();
        match &self.1 {
            Some(bound) if self.comparator.compare(min, bound) == core::cmp::Ordering::Less => {
                bound.clone()
            }
            _ => min.clone(),
        }
    }

    /// The seqnos the rows of the block at `offset` lie within: the block's
    /// own where the table records them, else the table's.
    fn seqnos_of_block(&self, offset: u64) -> (SeqNo, SeqNo) {
        self.seqno_bounds
            .bounds_for(offset)
            .unwrap_or(self.metadata.seqnos)
    }

    /// What `read` makes of a block, or why the block cannot be read back. A
    /// block that fails once and is then read is not damaged.
    fn twice_or_damage<T>(
        read: impl Fn() -> crate::Result<T>,
    ) -> crate::Result<Result<T, crate::Error>> {
        match read() {
            Ok(block) => return Ok(Ok(block)),
            Err(e) if e.is_block_damage() => {}
            Err(e) => return Err(e),
        }
        match read() {
            Ok(block) => Ok(Ok(block)),
            Err(e) if e.is_block_damage() => Ok(Err(e)),
            Err(e) => Err(e),
        }
    }

    /// The blob objects the table records as its own besides those the rows
    /// read back hold: `held` by blob file, `held_cells` those of rows of
    /// cells.
    ///
    /// Objects a damaged record leaves unknown are left out: they stay
    /// counted as live, which keeps their file longer and loses nothing.
    fn references_besides(
        &self,
        held: &crate::HashMap<BlobFileId, super::writer::LinkedFile>,
        mut held_cells: Vec<(BlobFileId, u64)>,
    ) -> crate::Result<LostReferences> {
        let recorded = self
            .untraced_blob_file_references()
            .and_then(|links| Ok((links.unwrap_or_default(), self.owned_blob_objects()?)));
        let (links, owned) = match recorded {
            Ok(recorded) => recorded,
            Err(e) if e.is_block_damage() => {
                log::warn!(
                    "table {}: its blob links cannot be read ({e}); values its lost blocks held \
                     stay counted as live",
                    self.metadata.id,
                );
                return Ok(LostReferences::default());
            }
            Err(e) => return Err(e),
        };

        let mut references = LostReferences::default();
        for link in links {
            let (len, bytes, on_disk, block) =
                held.get(&link.blob_file_id).map_or((0, 0, 0, 0), |held| {
                    (held.len, held.bytes, held.on_disk_bytes, held.block_bytes)
                });
            // Rows that hold more than the table records leave the record in
            // doubt.
            let (Some(len), Some(bytes), Some(on_disk), Some(block)) = (
                link.len.checked_sub(len),
                link.bytes.checked_sub(bytes),
                link.on_disk_bytes.checked_sub(on_disk),
                link.block_bytes.checked_sub(block),
            ) else {
                continue;
            };
            if len > 0 {
                references.garbage.add(
                    link.blob_file_id,
                    FragmentationEntry::new(len, bytes, on_disk).with_block_bytes(block),
                );
            }
        }
        held_cells.sort_unstable();
        references.cell_objects = owned;
        references
            .cell_objects
            .retain(|object| held_cells.binary_search(object).is_err());
        Ok(references)
    }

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

    /// The ranges of keys whose rows this table does not have: those it
    /// lists, and those of its blocks `lost` names, as this view shows them
    /// and at the seqnos the tree reads them.
    pub(crate) fn damaged_ranges_with(&self, lost: Option<&LostBlocks>) -> Vec<DamagedRange> {
        self.0
            .damaged_ranges
            .iter()
            .chain(lost.into_iter().flat_map(|lost| &lost.ranges))
            .filter_map(|range| match &self.1 {
                Some(bound) => range.part_from_key(bound, self.comparator.as_ref()),
                None => Some(range.clone()),
            })
            .map(|range| range.raised_by(self.global_seqno()))
            .collect()
    }

    /// The ranges of keys the blocks `lost` names held, those a slice cut this
    /// view past included, at the seqnos the tree reads them.
    pub(crate) fn ranges_of<'a>(
        &'a self,
        lost: &'a LostBlocks,
    ) -> impl Iterator<Item = DamagedRange> + 'a {
        lost.ranges
            .iter()
            .map(|range| range.clone().raised_by(self.global_seqno()))
    }

    /// The ranges the table lists, as [`Self::damaged_ranges_with`] hands them
    /// out, without those of blocks found lost since: a read of such a block
    /// still fails on its own.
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

    /// Has this view of a file pass over the blocks found lost through another
    /// view of it.
    #[cfg(feature = "std")]
    pub(crate) fn keep_lost_blocks_of(&self, other: &Self) {
        self.0.lost_blocks.take_over(&other.0.lost_blocks);
    }

    /// Where the first data block at byte `live_start` or later that was
    /// punched out lies: one a tight-space pass gave up as damaged.
    ///
    /// # Errors
    ///
    /// Fails when the block index or a block's place in the file cannot be
    /// read.
    #[cfg(feature = "std")]
    pub(crate) fn first_excised_block(&self, live_start: u64) -> crate::Result<Option<u64>> {
        let file = self
            .fs
            .open(&self.path, &crate::fs::FsOpenOptions::new().read(true))?;
        for keyed in self.untraced_index_walk() {
            let handle = *keyed?.as_ref();
            let offset = handle.offset().0;
            if offset >= live_start && Self::block_is_zeroed_in(&*file, &handle, &mut |_| {})? {
                return Ok(Some(offset));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
