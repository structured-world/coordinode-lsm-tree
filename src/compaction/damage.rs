// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What one compaction run learned about damage in its inputs.

use crate::{
    DamagedRange, HashMap, HashSet, InternalValue, Table, TableId, UserValue, ValueType,
    blob_tree::{field_row::mark_lost_cells, handle::BlobIndirection},
    table::lost_blocks::LostBlocks,
    version::Version,
    vlog::{BlobFileId, LostFrames, ValueHandle},
};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
// no-std: spin mirrors parking_lot's Mutex API without an allocator.
#[cfg(feature = "std")]
use parking_lot::Mutex;
use portable_atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
#[cfg(not(feature = "std"))]
use spin::Mutex;

/// What was known to be lost in the files of a version when an attempt at a
/// compaction started. Another compaction may find more meanwhile, and a
/// restore put a file back: the attempt passes over, records and charges the
/// same losses throughout.
#[derive(Default)]
pub(crate) struct KnownLosses {
    blocks: HashMap<TableId, Arc<LostBlocks>>,
    frames: HashMap<BlobFileId, Arc<LostFrames>>,
}

impl KnownLosses {
    fn of(version: &Version) -> Self {
        Self {
            blocks: version
                .iter_tables()
                .filter_map(|table| Some((table.id(), table.lost_blocks()?)))
                .collect(),
            frames: version
                .blob_files
                .iter()
                .filter_map(|file| Some((file.id(), file.lost_frames()?)))
                .collect(),
        }
    }

    /// The blocks of `table` known to be lost.
    pub(crate) fn blocks_of(&self, table: &Table) -> Option<&Arc<LostBlocks>> {
        self.blocks.get(&table.id())
    }

    /// The frames of blob file `id` known to be lost.
    pub(crate) fn frames_of(&self, id: BlobFileId) -> Option<&Arc<LostFrames>> {
        self.frames.get(&id)
    }

    /// The ranges of keys whose rows `table` does not have: those it lists,
    /// and those of its blocks known to be lost.
    pub(crate) fn damaged_ranges(&self, table: &Table) -> Vec<DamagedRange> {
        table.damaged_ranges_with(self.blocks_of(table).map(|lost| &**lost))
    }

    /// Whether `table` misses rows of any range of keys.
    pub(crate) fn has_damage(&self, table: &Table) -> bool {
        table.lists_damage() || self.blocks_of(table).is_some()
    }

    /// Whether a table of `version` misses rows of any range of keys.
    pub(crate) fn any_damage(&self, version: &Version) -> bool {
        !self.blocks.is_empty() || version.holds_damaged_ranges()
    }

    /// Whether what a merge of `inputs` recorded as lost still is: no file was
    /// put back since. A blob file that left `version` has no value to put
    /// back.
    pub(crate) fn still_lost(&self, version: &Version, inputs: &HashSet<TableId>) -> bool {
        self.blocks
            .iter()
            .filter(|&(id, _)| inputs.contains(id))
            .all(|(&id, lost)| {
                version
                    .get_table(id)
                    .and_then(Table::lost_blocks)
                    .is_some_and(|now| now.include(lost))
            })
            && self.frames.iter().all(|(&id, lost)| {
                version
                    .blob_files
                    .get(id)
                    .is_none_or(|file| file.lost_frames().is_some_and(|now| now.include(lost)))
            })
    }
}

/// The values in blob files that cannot be read back, for the merge that
/// rewrites the rows pointing at them.
pub(crate) struct LostObjects(Arc<KnownLosses>);

impl LostObjects {
    /// Those among `known`, `None` when there is none.
    pub(crate) fn of(known: Arc<KnownLosses>) -> Option<Self> {
        (!known.frames.is_empty()).then_some(Self(known))
    }

    fn holds(&self, handle: &ValueHandle) -> bool {
        self.0
            .frames_of(handle.blob_file_id)
            .is_some_and(|frames| frames.contains(handle.frame))
    }

    /// Rewrites `row` when it points at a lost value: a value kept in a blob
    /// file as one lost to damage, a row of cells with the lost cells marked.
    /// Returns the entry as it was, of a row of cells the lost references
    /// alone: what the rewritten one no longer points at.
    ///
    /// # Errors
    ///
    /// Fails when the pointer or the row of cells is malformed.
    pub(crate) fn mark(&self, row: &mut InternalValue) -> crate::Result<Option<InternalValue>> {
        let released = match row.key.value_type {
            ValueType::Indirection => {
                let pointer = BlobIndirection::decode_slice(&row.value)?;
                if !self.holds(&pointer.vhandle) {
                    return Ok(None);
                }
                let released = row.clone();
                row.key.value_type = ValueType::DamagedValue;
                row.value = UserValue::empty();
                released
            }
            ValueType::CellRow => {
                let Some(marked) = mark_lost_cells(&row.value, |cell| self.holds(&cell.vhandle))?
                else {
                    return Ok(None);
                };
                row.value = marked.row.into();
                InternalValue {
                    key: row.key.clone(),
                    value: marked.released.into(),
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(released))
    }
}

/// The damage a run met: whether it found some no run knew of, which its next
/// attempt passes over, and how much of it the installed outputs record.
///
/// The damage itself is kept by the files it lies in, for as long as they are
/// open, so an attempt after this one, or another compaction, finds it there.
#[derive(Default)]
pub(crate) struct DamageLedger {
    found: AtomicBool,
    recorded: AtomicUsize,
    /// Rows rewritten as lost and written to outputs not installed yet.
    uninstalled: AtomicUsize,
    /// The blob files a read of the run failed in.
    suspects: Mutex<Vec<BlobFileId>>,
    /// What the attempt takes as lost, from its first ask on.
    known: Mutex<Option<Arc<KnownLosses>>>,
}

impl DamageLedger {
    /// What the attempt takes as lost: what was known of the files of
    /// `version` when it first asked.
    pub(super) fn known_losses(&self, version: &Version) -> Arc<KnownLosses> {
        Arc::clone(
            self.known
                .lock()
                .get_or_insert_with(|| Arc::new(KnownLosses::of(version))),
        )
    }

    /// Takes nothing as lost, for an attempt that passes over no damage.
    pub(super) fn no_known_losses(&self) -> Arc<KnownLosses> {
        Arc::clone(self.known.lock().get_or_insert_default())
    }

    /// Has the next ask take what is known by then: a tight-space slice cuts
    /// its inputs past damage it finds only there, and the next one reads
    /// what is left of them.
    #[cfg(feature = "std")]
    pub(super) fn renew_known_losses(&self) {
        *self.known.lock() = None;
    }

    /// The ledger of the attempt after this one: what this one installed stays
    /// installed.
    pub(crate) fn next_attempt(&self) -> Self {
        Self {
            recorded: AtomicUsize::new(self.recorded()),
            ..Self::default()
        }
    }

    /// Notes damage no run knew of before.
    pub(crate) fn note_found(&self) {
        self.found.store(true, Relaxed);
    }

    /// Whether the run found damage no run knew of before.
    pub(crate) fn found(&self) -> bool {
        self.found.load(Relaxed)
    }

    /// Counts a row rewritten as lost that an output was given.
    pub(crate) fn wrote_lost_row(&self) {
        self.uninstalled.fetch_add(1, Relaxed);
    }

    /// Counts what the outputs just installed record: `ranges` of keys, and the
    /// rows rewritten as lost.
    pub(crate) fn installed(&self, ranges: usize) {
        let rows = self.uninstalled.swap(0, Relaxed);
        self.recorded.fetch_add(ranges + rows, Relaxed);
    }

    /// How many losses the installed outputs record.
    pub(crate) fn recorded(&self) -> usize {
        self.recorded.load(Relaxed)
    }

    /// Notes that a read of blob file `id` failed on what the file holds.
    pub(crate) fn suspect(&self, id: BlobFileId) {
        let mut suspects = self.suspects.lock();
        if !suspects.contains(&id) {
            suspects.push(id);
        }
    }

    /// `read`, of something blob file `id` holds, noting the file when it
    /// failed on what the file holds.
    pub(crate) fn noting_damage_in<T>(
        &self,
        id: BlobFileId,
        read: crate::Result<T>,
    ) -> crate::Result<T> {
        read.inspect_err(|e| {
            if e.is_block_damage() {
                self.suspect(id);
            }
        })
    }

    /// The blob files a read of the run failed in, which are forgotten.
    pub(crate) fn take_suspects(&self) -> Vec<BlobFileId> {
        core::mem::take(&mut *self.suspects.lock())
    }
}

#[cfg(all(test, feature = "std"))]
#[expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test code"
)]
mod tests;
