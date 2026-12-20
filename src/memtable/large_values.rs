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
use alloc::collections::btree_map::Entry;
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
/// value and values of close sizes share buffers. A length whose rounding
/// would pass `u32` keeps its exact size.
pub(super) fn buffer_size(len: u32) -> u32 {
    // An eighth of the highest power of two in `len`; values here exceed
    // 64 KiB, so the step is at least 8 KiB. Below 8 bytes the step is one
    // byte (the length itself): the subtraction stops at zero by design.
    let step = 1u32 << len.checked_ilog2().unwrap_or(0).saturating_sub(3);
    len.checked_next_multiple_of(step).unwrap_or(len)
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

/// One reference to a shared heap region of `size` bytes, released when it
/// drops. Owning the reference, not a bare pointer, a buffer goes back to the
/// allocator whichever owner (the pool, a memtable, a list on its way between
/// them) an unwinding allocation leaves it with.
struct Buffer {
    base: *mut u8,
    size: u32,
}

// SAFETY: a buffer is plain memory whose reference count is atomic; each
// `Buffer` is one owner's reference, moved between owners under a lock.
unsafe impl Send for Buffer {}

impl Buffer {
    /// A fresh region of `size` bytes and the only reference to it.
    fn alloc(size: u32) -> Self {
        Self {
            base: ByteView::alloc_shared_heap(size),
            size,
        }
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        // SAFETY: `base` / `size` come from `alloc_shared_heap`, and this
        // buffer owns the reference it releases.
        unsafe { ByteView::shared_heap_release(self.base, self.size) };
    }
}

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
    fn take(&self, size: u32) -> Option<Buffer> {
        let mut held = self.held.lock();
        let list = held.by_size.get_mut(&size)?;
        let (_, buffer) = list.pop_back()?;
        if list.is_empty() {
            held.by_size.remove(&size);
        }
        held.bytes -= size as usize;
        drop(held);
        Some(buffer)
    }

    /// Takes back `unviewed` buffers from a memtable whose buffers came to
    /// `memtable_bytes`, `had_values` saying whether it held any value.
    fn give(&self, unviewed: Vec<Buffer>, memtable_bytes: usize, had_values: bool) {
        let mut guard = self.held.lock();
        let held = &mut *guard;
        if memtable_bytes >= held.bound {
            held.bound = memtable_bytes;
        } else if had_values {
            held.bound = (held.bound - held.bound.div_ceil(8)).max(memtable_bytes);
        }
        let number = held.next_number;
        held.next_number += 1;
        for buffer in unviewed {
            let size = buffer.size;
            // A new size's queue holds its buffer before the map sees it: a
            // push that unwinds then leaves no empty queue behind, which the
            // eviction below would take for the oldest and stop at.
            match held.by_size.entry(size) {
                Entry::Occupied(mut queue) => queue.get_mut().push_back((number, buffer)),
                Entry::Vacant(slot) => {
                    let mut queue = VecDeque::new();
                    queue.push_back((number, buffer));
                    slot.insert(queue);
                }
            }
            held.bytes += size as usize;
        }
        // The buffers handed back longest ago go first: once memtables take
        // values of another size, the old size's buffers are never taken.
        // A list in the map is never empty, so while the pool holds more than
        // its bound there is an oldest buffer to take.
        let mut evicted = Vec::new();
        while held.bytes > held.bound
            && let Some((&size, list)) = held
                .by_size
                .iter_mut()
                .min_by_key(|(_, list)| list.front().map(|(number, _)| *number))
            && let Some((_, buffer)) = list.pop_front()
        {
            if list.is_empty() {
                held.by_size.remove(&size);
            }
            held.bytes -= size as usize;
            evicted.push(buffer);
        }
        drop(guard);
        // Freed outside the lock.
        drop(evicted);
    }
}

/// The large-value buffers of one memtable, handed to the pool when it drops.
pub(crate) struct LargeValues {
    /// Every buffer the memtable took; the memtable holds a reference to each
    /// until it drops.
    buffers: Mutex<Vec<Buffer>>,
    /// Whether the memtable held any value, set as it drops.
    had_values: bool,
    pool: &'static BufferPool,
}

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

    /// `bytes` copied into a buffer the memtable keeps.
    ///
    /// # Panics
    ///
    /// On more than `u32::MAX` bytes, as every value constructor does.
    pub(crate) fn copy_in(&self, bytes: &[u8]) -> UserValue {
        #[expect(clippy::expect_used, reason = "a value is at most u32::MAX bytes")]
        let len = u32::try_from(bytes.len()).expect("byte slice too long");
        let size = buffer_size(len);
        let buffer = self.pool.take(size).unwrap_or_else(|| Buffer::alloc(size));
        // SAFETY: the buffer is `size >= len` bytes, unique to this memtable
        // (fresh, or one the pool held with no view left), and the copy fills
        // the `len` bytes the view exposes before any view exists; nothing
        // writes them again while the memtable holds the buffer.
        let value = unsafe {
            core::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.base, bytes.len());
            UserValue::from_view(ByteView::view_of_shared(buffer.base, 0, len, size))
        };
        // A push that unwinds drops `buffer` and `value`, releasing both
        // references.
        self.buffers.lock().push(buffer);
        value
    }

    /// Records whether the memtable held any value, before its values drop.
    pub(crate) fn set_had_values(&mut self, had_values: bool) {
        self.had_values = had_values;
    }
}

impl Drop for LargeValues {
    fn drop(&mut self) {
        let mut buffers = core::mem::take(self.buffers.get_mut());
        let mut total = 0;
        // A buffer a reader still holds is freed by its last view, not pooled:
        // handing it back from there would put a pool check in the drop of
        // every view. `retain` drops the memtable's reference to such a buffer
        // and keeps the unviewed ones in place for the pool.
        buffers.retain(|buffer| {
            total += buffer.size as usize;
            // SAFETY: the memtable holds a reference to every buffer it took,
            // and with its values gone no view of one can be taken any more.
            unsafe { ByteView::shared_heap_is_unique(buffer.base) }
        });
        self.pool.give(buffers, total, self.had_values);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "test code")]
mod tests;
