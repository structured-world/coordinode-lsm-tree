// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::{Memtable, tree::inner::MemtableId};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

/// Stores references to all sealed memtables
///
/// Memtable IDs are monotonically increasing, so we don't really
/// need a search tree; also there are only a handful of them at most.
#[derive(Clone, Default)]
pub(crate) struct SealedMemtables(Vec<Arc<Memtable>>);

impl SealedMemtables {
    /// Copy-and-writes a new list with additional Memtable.
    pub(crate) fn add(&self, memtable: Arc<Memtable>) -> Self {
        let mut copy = self.clone();
        copy.0.push(memtable);
        copy
    }

    /// Copy-and-writes a new list with the specified Memtable removed.
    pub(crate) fn remove(&self, id_to_remove: MemtableId) -> Self {
        let mut copy = self.clone();
        copy.0.retain(|mt| mt.id != id_to_remove);
        copy
    }

    pub(crate) fn iter(&self) -> impl DoubleEndedIterator<Item = &Arc<Memtable>> {
        self.0.iter()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Every sealed memtable, oldest first.
    pub(crate) fn as_slice(&self) -> &[Arc<Memtable>] {
        &self.0
    }

    /// The id of the newest sealed memtable, `None` when none is sealed.
    pub(crate) fn newest_id(&self) -> Option<MemtableId> {
        self.0.last().map(|mt| mt.id)
    }

    /// The oldest sealed memtables with an id at most `through` whose sizes
    /// sum to at most `max_bytes`, and always the oldest one of them when
    /// there is one. Memtables are sealed in the order their ids grow, so
    /// the list is ordered by id and the result is an oldest prefix.
    pub(crate) fn oldest_within(&self, max_bytes: u64, through: MemtableId) -> &[Arc<Memtable>] {
        debug_assert!(
            self.0.is_sorted_by_key(|mt| mt.id),
            "sealed memtables are ordered by id"
        );
        let mut taken = 0;
        // In-memory sizes: their sum stays far below u64::MAX.
        let mut total = 0;
        for mt in &self.0 {
            if mt.id > through {
                break;
            }
            let size = mt.size();
            if taken > 0 && total + size > max_bytes {
                break;
            }
            total += size;
            taken += 1;
        }
        // `taken` counts entries of the list, so it never passes its end.
        self.0.get(..taken).unwrap_or_default()
    }
}
