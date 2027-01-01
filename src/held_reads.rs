// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Reads of bytes the page cache likely holds, made so that a batch learns at
//! the first one it does not.
//!
//! A read that is not to wait (`preadv2`, `RWF_NOWAIT`) costs more than a plain
//! one, for which a batch learns when to stop reading one by one. Where nothing
//! has had to wait for long, most of that is paid for nothing: the reads are
//! then plain but for one in [`PROBE_EVERY`], which goes on telling.

use crate::Slice;
use crate::fs::FsFile;
use crate::slice::UnfilledSlice;
use portable_atomic::{AtomicU32, Ordering::Relaxed};

/// Of how many reads one is told not to wait, once waits are unlikely.
///
/// It leaves an eighth of what telling costs, and where the reads turn cold
/// about as many of them wait, one after another, before one tells.
const PROBE_EVERY: u32 = 8;

/// The reads held in a row after which waits of `wait_ns` each are unlikely.
///
/// What telling cost them is then what being wrong costs, so the two together
/// never pass twice the lesser: [`PROBE_EVERY`] such waits, over the 0.2 us by
/// which a told read of 1 or 4 KiB takes longer (measured on Linux 7.3 with
/// Btrfs).
const fn unlikely_after(wait_ns: u32) -> u32 {
    PROBE_EVERY * (wait_ns / 200)
}

/// On a device that seeks, or that nothing is known of: 10 ms a wait.
const UNLIKELY_AFTER: u32 = unlikely_after(10_000_000);

/// On one known not to rotate: a wait of 1 ms, several times what a small read
/// of such a device takes (0.1 to 0.4 ms on a virtual disk).
const UNLIKELY_AFTER_SOLID: u32 = unlikely_after(1_000_000);

/// The reads told not to wait since one last would have, over every read that
/// shares it.
#[derive(Default)]
pub(crate) struct HeldStreak(AtomicU32);

impl HeldStreak {
    /// Whether it is long enough for a wait to be unlikely on a device that is
    /// `solid`, known not to rotate, or is not.
    fn is_long(&self, solid: bool) -> bool {
        let long = if solid {
            UNLIKELY_AFTER_SOLID
        } else {
            UNLIKELY_AFTER
        };
        self.0.load(Relaxed) >= long
    }

    /// Adds `reads` held. Called only until the streak is long: reads that all
    /// find what they ask for then share it without writing it.
    fn add(&self, reads: u32) {
        // No overflow: each caller saw it below the bound, and adds a few.
        self.0.fetch_add(reads, Relaxed);
    }

    fn end(&self) {
        if self.0.load(Relaxed) != 0 {
            self.0.store(0, Relaxed);
        }
    }
}

/// The reads of one batch, one after another.
#[derive(Default)]
pub(crate) struct HeldReads {
    /// The reads told not to wait so far, each held.
    told: u32,
    /// How many of the next reads are plain.
    plain: u32,
}

impl HeldReads {
    /// The `size` bytes of `file` at `offset`, read into what `memory` makes;
    /// `None` if the page cache does not hold them, the backend cannot tell or
    /// the read fails. Waits for the device, `solid` if it is known not to
    /// rotate, only where that is unlikely.
    pub(crate) fn read(
        &mut self,
        streak: &HeldStreak,
        solid: bool,
        file: &dyn FsFile,
        offset: u64,
        size: usize,
        memory: fn(usize) -> UnfilledSlice,
    ) -> Option<Slice> {
        // Of a larger one the telling is a small part.
        if size as u64 <= crate::file::ASK_PIECE && self.next_is_plain() {
            return crate::file::read_whole(file, offset, size, memory);
        }
        let read = crate::file::read_if_held(file, offset, size, memory);
        self.note(streak, solid, read.is_some());
        read
    }

    /// Whether the next read is a plain one, which it then is.
    #[inline]
    fn next_is_plain(&mut self) -> bool {
        if self.plain == 0 {
            return false;
        }
        self.plain -= 1;
        true
    }

    /// Takes whether a read told not to wait was `held`.
    #[inline]
    fn note(&mut self, streak: &HeldStreak, solid: bool, held: bool) {
        if !held {
            streak.end();
            return;
        }
        if streak.is_long(solid) {
            self.plain = PROBE_EVERY - 1;
            return;
        }
        // Added a few at a time, for batches at once not to write the streak
        // at every read; the first at once, or small batches would add none.
        self.told += 1;
        if self.told == 1 {
            streak.add(1);
        } else if self.told % PROBE_EVERY == 1 {
            streak.add(PROBE_EVERY);
        }
    }
}

#[cfg(test)]
mod tests;
