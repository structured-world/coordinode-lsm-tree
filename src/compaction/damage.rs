// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What one compaction run learned about damage in its inputs.

use crate::{
    InternalValue, UserValue, ValueType,
    blob_tree::{field_row::mark_lost_cells, handle::BlobIndirection},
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

/// The values in blob files that cannot be read back, for the merge that
/// rewrites the rows pointing at them.
pub(crate) struct LostObjects {
    files: Vec<(BlobFileId, Arc<LostFrames>)>,
    damage: Arc<DamageLedger>,
}

impl LostObjects {
    /// Those known in the blob files of `version`, `None` when there is none.
    /// What the merge rewrites as lost is counted in `damage`.
    pub(crate) fn of(version: &Version, damage: &Arc<DamageLedger>) -> Option<Self> {
        let files: Vec<_> = version
            .blob_files
            .iter()
            .filter_map(|file| Some((file.id(), file.lost_frames()?)))
            .collect();
        (!files.is_empty()).then(|| Self {
            files,
            damage: Arc::clone(damage),
        })
    }

    fn holds(&self, handle: &ValueHandle) -> bool {
        self.files
            .iter()
            .any(|(id, frames)| *id == handle.blob_file_id && frames.contains(handle.frame))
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
        self.damage.unwritten.fetch_add(1, Relaxed);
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
    /// Rows rewritten as lost into outputs not installed yet.
    unwritten: AtomicUsize,
    /// The blob files a read of the run failed in.
    suspects: Mutex<Vec<BlobFileId>>,
}

impl DamageLedger {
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

    /// Counts what the outputs just installed record: `ranges` of keys, and the
    /// rows rewritten as lost.
    pub(crate) fn installed(&self, ranges: usize) {
        let rows = self.unwritten.swap(0, Relaxed);
        self.recorded.fetch_add(ranges + rows, Relaxed);
    }

    /// Forgets the rows rewritten into outputs that go uninstalled.
    #[cfg(feature = "std")]
    pub(crate) fn discard_outputs(&self) {
        self.unwritten.store(0, Relaxed);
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
