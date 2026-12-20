// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Buffers of the values too large for the value arena, reused across
//! memtables.
//!
//! A buffer freed to the allocator comes back as fresh pages the next memtable
//! faults in one by one, and a value of a megabyte faults hundreds of them. A
//! memtable hands its buffers to a process-wide pool when it drops, and the
//! next memtable copies its large values into them, already mapped.

use crate::byteview::ByteView;
use crate::value::UserValue;
use alloc::collections::{BTreeMap, VecDeque};
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
// `parking_lot::Mutex` (std: userspace fast path) / `spin::Mutex` (no_std).
// Locked once per large value, whose copy costs far more.
#[cfg(feature = "std")]
use parking_lot::Mutex;
#[cfg(not(feature = "std"))]
use spin::Mutex;

/// Buffer size for a value of `len` bytes: its length rounded up to an eighth
/// of the power of two below it, so a buffer is at most 12.5% larger than its
/// value and values of close sizes share buffers. `None` when that size does
/// not fit `u32`.
pub(super) fn buffer_size(len: u32) -> Option<u32> {
    // An eighth of the highest power of two in `len`; values here exceed
    // 64 KiB, so the step is at least 8 KiB. Below 8 bytes the step is one
    // byte: the length itself.
    let step = 1u32 << len.checked_ilog2()?.saturating_sub(3);
    len.checked_next_multiple_of(step)
}

/// Buffers dropped memtables hand to the next ones, of any tree.
///
/// Process-wide, as the arena's block pool is: it holds raw memory and no
/// data. It keeps at most the buffer bytes of the largest memtable dropped
/// lately: a memtable that held more raises that bound to its bytes, and each
/// one holding values that held fewer lowers it by an eighth, at least to its
/// own bytes. A memtable without values (the empty one a tree closes with)
/// leaves the bound as it is.
pub(crate) struct BufferPool {
    held: Mutex<Held>,
}

/// What the pool holds: buffers by size, each list oldest first with the
/// number of the hand-back that brought the buffer, their total bytes, the
/// most it keeps.
struct Held {
    by_size: BTreeMap<u32, VecDeque<(u64, Buffer)>>,
    next_number: u64,
    bytes: usize,
    bound: usize,
}

/// The data base of a shared heap region, held by one owner.
struct Buffer(*mut u8);

// SAFETY: a buffer is plain memory with one owner at a time, the pool or one
// memtable, moved between them under a lock.
unsafe impl Send for Buffer {}

/// The pool every memtable takes its large-value buffers from.
pub(crate) static BUFFERS: BufferPool = BufferPool::new();

impl BufferPool {
    pub(crate) const fn new() -> Self {
        Self {
            held: Mutex::new(Held {
                by_size: BTreeMap::new(),
                next_number: 0,
                bytes: 0,
                bound: 0,
            }),
        }
    }

    /// Test-only: bytes of the buffers the pool holds.
    #[cfg(test)]
    pub(crate) fn pooled_bytes(&self) -> usize {
        self.held.lock().bytes
    }

    /// The pooled buffer of exactly `size` bytes handed back last, whose pages
    /// are the likeliest still cached.
    fn take(&self, size: u32) -> Option<*mut u8> {
        let mut held = self.held.lock();
        let list = held.by_size.get_mut(&size)?;
        let (_, buffer) = list.pop_back()?;
        if list.is_empty() {
            held.by_size.remove(&size);
        }
        held.bytes -= size as usize;
        drop(held);
        Some(buffer.0)
    }

    /// Takes back `unviewed` buffers from a memtable whose buffers came to
    /// `memtable_bytes`, `had_values` saying whether it held any value.
    fn give(&self, unviewed: Vec<(*mut u8, u32)>, memtable_bytes: usize, had_values: bool) {
        let mut guard = self.held.lock();
        let held = &mut *guard;
        if memtable_bytes >= held.bound {
            held.bound = memtable_bytes;
        } else if had_values {
            held.bound = (held.bound - held.bound.div_ceil(8)).max(memtable_bytes);
        }
        let number = held.next_number;
        held.next_number += 1;
        for (ptr, size) in unviewed {
            held.by_size
                .entry(size)
                .or_default()
                .push_back((number, Buffer(ptr)));
            held.bytes += size as usize;
        }
        // The buffers handed back longest ago go first: once memtables take
        // values of another size, the old size's buffers are never taken.
        let mut evicted = Vec::new();
        while held.bytes > held.bound {
            let oldest = held
                .by_size
                .iter()
                .filter_map(|(size, list)| list.front().map(|(n, _)| (*n, *size)))
                .min();
            let Some((_, size)) = oldest else {
                break;
            };
            let Some(list) = held.by_size.get_mut(&size) else {
                break;
            };
            let buffer = list.pop_front();
            if list.is_empty() {
                held.by_size.remove(&size);
            }
            if let Some((_, buffer)) = buffer {
                held.bytes -= size as usize;
                evicted.push((buffer, size));
            }
        }
        drop(guard);
        for (buffer, size) in evicted {
            // SAFETY: the pool owned the only reference to every buffer it
            // held, each a `size`-byte shared heap region.
            unsafe { ByteView::shared_heap_release(buffer.0, size) };
        }
    }
}

impl Drop for BufferPool {
    fn drop(&mut self) {
        for (size, buffers) in core::mem::take(&mut self.held.get_mut().by_size) {
            for (_, buffer) in buffers {
                // SAFETY: as in `give`.
                unsafe { ByteView::shared_heap_release(buffer.0, size) };
            }
        }
    }
}

/// The large-value buffers of one memtable, handed to the pool when it drops.
pub(crate) struct LargeValues {
    /// Every buffer the memtable took, with its size; the memtable holds a
    /// reference to each until it drops.
    buffers: Mutex<Vec<(*mut u8, u32)>>,
    /// Whether the memtable held any value, set as it drops.
    had_values: bool,
    pool: &'static BufferPool,
}

// SAFETY: the buffers are shared heap regions whose reference counts are
// atomic; the list is only touched under its lock or with `&mut self`.
unsafe impl Send for LargeValues {}
// SAFETY: as above.
unsafe impl Sync for LargeValues {}

impl LargeValues {
    /// An empty set on the shared [`BUFFERS`] pool.
    pub(crate) fn new() -> Self {
        Self::with_pool(&BUFFERS)
    }

    /// [`Self::new`], taking buffers from `pool` and handing them back to it.
    pub(crate) fn with_pool(pool: &'static BufferPool) -> Self {
        Self {
            buffers: Mutex::new(Vec::new()),
            had_values: false,
            pool,
        }
    }

    /// `bytes` copied into a buffer the memtable keeps, or `None` when the
    /// buffer size does not fit `u32`.
    pub(crate) fn copy_in(&self, bytes: &[u8]) -> Option<UserValue> {
        let len = u32::try_from(bytes.len()).ok()?;
        let size = buffer_size(len)?;
        let ptr = self
            .pool
            .take(size)
            .unwrap_or_else(|| ByteView::alloc_shared_heap(size));
        // Recorded before anything else can unwind, so the memtable releases
        // the buffer whatever happens below.
        self.buffers.lock().push((ptr, size));
        // SAFETY: the buffer is `size >= len` bytes, unique to this memtable
        // (fresh, or one the pool held with no view left), and the copy fills
        // the `len` bytes the view exposes before any view exists; nothing
        // writes them again while the memtable holds the buffer.
        unsafe {
            core::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr, bytes.len());
            Some(UserValue::from_view(ByteView::view_of_shared(
                ptr, 0, len, size,
            )))
        }
    }

    /// Records whether the memtable held any value, before its values drop.
    pub(crate) fn set_had_values(&mut self, had_values: bool) {
        self.had_values = had_values;
    }
}

impl Drop for LargeValues {
    fn drop(&mut self) {
        let buffers = core::mem::take(self.buffers.get_mut());
        let mut total = 0;
        let mut unviewed = Vec::new();
        for (ptr, size) in buffers {
            total += size as usize;
            // SAFETY: the memtable holds a reference to every buffer it took,
            // and with its values gone no view of one can be taken any more.
            if unsafe { ByteView::shared_heap_is_unique(ptr) } {
                unviewed.push((ptr, size));
            } else {
                // A reader still holds the value; the buffer goes with its
                // last view.
                // SAFETY: the memtable gives up the reference it owns.
                unsafe { ByteView::shared_heap_release(ptr, size) };
            }
        }
        self.pool.give(unviewed, total, self.had_values);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, reason = "test code")]
mod tests;
