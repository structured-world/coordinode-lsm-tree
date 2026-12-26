// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Which chunked values are being read in order, by the reads of their ranges
//! that go to the file, and what of each to ask for ahead.
//!
//! A value's file is opened with the kernel's readahead off, since a lookup
//! must not wait for its neighbours, so a reader of consecutive ranges would
//! wait for the device at every chunk. Only a read that follows the one before
//! it in the same value is read ahead of; one that lands anywhere else ends the
//! run, so scattered reads ask for nothing they do not need.
//!
//! A slot is one word, read and written without a lock: two values that share
//! one, or two readers of one value, at worst end each other's run, or ask for
//! bytes a moment twice. No read depends on what it says.

use core::ops::Range;
use portable_atomic::{AtomicU64, Ordering};

/// Values followed at once. More readers than that share slots and are read
/// ahead of less.
const SLOTS: usize = 64;

/// Bits of a chunk's number a slot holds: a value of more chunks is not read
/// ahead past them.
const CHUNK_BITS: u32 = 24;

/// The most chunks asked for ahead; fits a slot's byte.
const MOST_CHUNKS: u32 = 128;

/// The most bytes asked for ahead of a reader.
const MOST_BYTES: u32 = 1 << 20;

/// The least bytes asked for at once, but at a value's end: about what a device
/// reads in the time it takes to come to them, so smaller requests would cost
/// more than what they bring.
const REQUEST_BYTES: u32 = 64 << 10;

/// Where the value's tag is in a slot's word: above the chunk's number and the
/// byte of how many are ahead.
const TAG_SHIFT: u32 = CHUNK_BITS + 8;

/// One slot's word: the value's tag, its last chunk read, and how many chunks
/// past it are asked for.
#[derive(Clone, Copy)]
struct Stream {
    tag: u32,
    last: u32,
    ahead: u32,
}

impl Stream {
    const fn unpack(word: u64) -> Self {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "each field is masked to its bits"
        )]
        Self {
            tag: (word >> TAG_SHIFT) as u32,
            last: (word >> 8) as u32 & ((1 << CHUNK_BITS) - 1),
            ahead: word as u32 & 0xFF,
        }
    }

    const fn pack(self) -> u64 {
        (self.tag as u64) << TAG_SHIFT | (self.last as u64) << 8 | self.ahead as u64
    }
}

/// The values read in order of late, by the hash of their place.
pub(crate) struct ReadStreams {
    slots: [AtomicU64; SLOTS],
}

impl ReadStreams {
    pub(crate) const fn new() -> Self {
        Self {
            slots: [const { AtomicU64::new(0) }; SLOTS],
        }
    }

    /// Notes that chunks `read`, not empty, of the `count` chunks of
    /// `chunk_size` bytes of the value hashed to `value` are about to be read
    /// from the file, and returns the chunks to ask for ahead of that read, if
    /// it goes on where the last one ended and there is room for a request of
    /// them within the bound.
    pub(crate) fn note(
        &self,
        value: u64,
        read: &Range<u32>,
        count: u32,
        chunk_size: u32,
    ) -> Option<Range<u32>> {
        let last = read.end.checked_sub(1)?;
        if read.end >= 1 << CHUNK_BITS {
            return None;
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the low bits pick the slot"
        )]
        let slot = self.slots.get(value as usize % SLOTS)?;
        // Never zero, which an unused slot holds.
        let tag = (value >> TAG_SHIFT) as u32 | 1;
        let was = Stream::unpack(slot.load(Ordering::Relaxed));
        let known = was.tag == tag;
        if known && last == was.last {
            return None;
        }
        // A range that starts inside the last chunk read goes on from it too.
        let goes_on =
            known && last > was.last && (read.start == was.last || read.start == was.last + 1);
        if !goes_on {
            let fresh = Stream {
                tag,
                last,
                ahead: 0,
            };
            slot.store(fresh.pack(), Ordering::Relaxed);
            return None;
        }
        let step = last - was.last;
        // A read past all that was asked for ahead has none of it left.
        let ahead = was.ahead.saturating_sub(step);
        let chunk_size = chunk_size.max(1);
        let most = (MOST_BYTES / chunk_size).clamp(1, MOST_CHUNKS);
        let least = (REQUEST_BYTES / chunk_size).clamp(1, most);
        // Two for each one read, so what is ahead grows until it is all it may
        // be, and by the reader's own pace from then on. A reader that catches up
        // with a request waits for all of it: asked for in one once half was
        // read, the chunks ahead were waited for together.
        let from = read.end + ahead;
        let to = (from + (2 * step).max(least))
            .min(read.end + most)
            .min(count)
            .max(from);
        if to - from < least && to < count {
            slot.store(Stream { tag, last, ahead }.pack(), Ordering::Relaxed);
            return None;
        }
        let asked = Stream {
            tag,
            last,
            ahead: to - read.end,
        };
        slot.store(asked.pack(), Ordering::Relaxed);
        (from < to).then_some(from..to)
    }
}

#[cfg(test)]
mod tests;
