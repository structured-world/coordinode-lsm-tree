// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What a compaction found unreadable in a file, kept by the file while it is
//! open.

use alloc::sync::Arc;
// no-std: spin mirrors parking_lot's Mutex API without an allocator.
#[cfg(feature = "std")]
use parking_lot::Mutex;
#[cfg(not(feature = "std"))]
use spin::Mutex;

/// What the last search of a file found lost in it, for the next compaction to
/// pass over. Read by compactions alone.
pub(crate) struct KnownLoss<T>(Mutex<State<T>>);

struct State<T> {
    lost: Option<Arc<T>>,
    /// How often the file's content was put back, which leaves what a search
    /// begun before read of it out of date.
    restores: u64,
}

impl<T> Default for KnownLoss<T> {
    fn default() -> Self {
        Self(Mutex::new(State {
            lost: None,
            restores: 0,
        }))
    }
}

impl<T> KnownLoss<T> {
    /// What is known to be lost.
    pub(crate) fn get(&self) -> Option<Arc<T>> {
        self.0.lock().lost.clone()
    }

    /// The mark a search takes before its first read, for [`Self::keep`].
    pub(crate) fn begin_search(&self) -> u64 {
        self.0.lock().restores
    }

    /// Replaces what is known with what the search begun at `mark` found.
    /// Returns `false`, keeping nothing, when the content was put back since:
    /// the search may have read the damage before.
    #[must_use]
    pub(crate) fn keep(&self, lost: Option<T>, mark: u64) -> bool {
        let mut state = self.0.lock();
        if state.restores != mark {
            return false;
        }
        state.lost = lost.map(Arc::new);
        true
    }

    /// Takes over what `other`, of another view of the file, knows.
    #[cfg(feature = "std")]
    pub(crate) fn take_over(&self, other: &Self) {
        let lost = other.get();
        self.0.lock().lost = lost;
    }

    /// Forgets what is known, the file's content being put back. Returns
    /// whether anything was.
    #[cfg(feature = "std")]
    pub(crate) fn forget(&self) -> bool {
        let mut state = self.0.lock();
        state.restores += 1;
        state.lost.take().is_some()
    }
}

#[cfg(test)]
mod tests;
