// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Memory of the values a batched read handed out, kept for the next batch.
//!
//! A batch allocates its values one after another, and its caller frees them
//! together. An allocator that gives the free end of its heap back to the
//! system then does so once a batch, and every page of the next batch's values
//! is faulted in again: measured on glibc, 28.8 us a value of 16 KiB against
//! 9.9 us with the memory kept. Values read one at a time escape it only where
//! some other allocation lies above them, so those read by `get` are kept here
//! too.
//!
//! Each thread takes from a shard of its own, and memory goes back to the
//! shard it was taken from, whichever thread frees it: a thread finds what it
//! read into last, likely in its processor's cache, and meets no other thread
//! on the way. The bytes all shards may keep are one sum, dealt out as they
//! ask.

use alloc::alloc::{Layout, alloc, dealloc, handle_alloc_error};
#[cfg(feature = "std")]
use kept::{SHARDS, free_all, give_to, let_go_of, take_from};

/// The smallest value whose memory is kept, one page: smaller ones share their
/// pages.
pub(super) const MIN: usize = 4 << 10;

/// The largest value whose memory is kept.
pub(super) const LARGEST: usize = 16 << 20;

/// The read buffer of a process that sets none (see [`set_read_buffer_size`]).
#[cfg(feature = "std")]
pub const DEFAULT_READ_BUFFER_SIZE: usize = 16 << 20;

/// Sets the most memory, in bytes, the process keeps for the values its reads
/// return: [`DEFAULT_READ_BUFFER_SIZE`] unless set, 0 to keep none.
///
/// A batched read (`multi_get`) and a `get` read separated values of 4 KiB to
/// 16 MiB into memory of their own. It comes free
/// when the caller drops them. Given back to the system it has to be zeroed for
/// the next read, which for large values takes longer than the read itself.
/// What is kept here the next read fills as it is.
///
/// It is one buffer for the process, shared by its trees and threads, and
/// bounds the memory kept while no value uses it; the values a caller holds
/// come on top. It changes the time of a read, never its result. It takes
/// effect at once, a smaller size by giving the rest back to the allocator.
///
/// Raise it where several threads read batches of large values at once and
/// there is memory to spare: up to the bytes of one batch times the threads
/// reading, beyond which it does nothing. Lower it, or set 0, where memory is
/// short or values are small. A single batch larger than the buffer keeps its
/// start and has the rest in huge pages where the system has them (Linux),
/// which are given back with it.
///
/// Without effect on the values of a build with the `bytes_1` feature, which
/// come from the allocator each time.
///
/// # Examples
///
/// ```
/// // Eight threads read batches of 30 values of 1 MiB.
/// lsm_tree::set_read_buffer_size(8 * 30 * 1_024 * 1_024);
/// assert_eq!(lsm_tree::read_buffer_size(), 240 * 1_024 * 1_024);
/// ```
#[cfg(feature = "std")]
pub fn set_read_buffer_size(bytes: usize) {
    kept::set_limit(bytes);
}

/// The most memory the process keeps for the values of its reads, as
/// [`set_read_buffer_size`] last set it.
#[cfg(feature = "std")]
#[must_use]
pub fn read_buffer_size() -> usize {
    kept::limit()
}

/// Sizes a doubling is cut into: a value's memory is at most a sixteenth larger
/// than the value, so buffers of nearly one size serve each other.
const STEPS: usize = 16;

/// Where an allocation goes back to: the shard it was asked of, with
/// [`PAST_ROOM`] if that does not keep it, or [`MAPPED`].
pub(super) type Home = u8;

/// Set in the [`Home`] of memory asked for past the start of its batch, which
/// goes back to the allocator: its shard is only told.
#[cfg(feature = "std")]
const PAST_ROOM: Home = 1 << 6;

/// The [`Home`] of memory in a [`region`].
#[cfg(all(feature = "std", target_os = "linux"))]
const MAPPED: Home = 1 << 7;

const ALIGN: usize = core::mem::align_of::<super::byteview::HeapAllocationHeader>();

/// What an allocation has before its value.
const HEADER: usize = size_of::<super::byteview::HeapAllocationHeader>();

/// The class of an allocation of `size` bytes and the bytes it really has;
/// `None` for one that is not kept.
///
/// Classes are of values, without the header: values are of round sizes more
/// often than not, and with it each would take the next class, a sixteenth
/// larger.
fn class_of(size: usize) -> Option<(usize, usize)> {
    if !(HEADER + MIN..=HEADER + LARGEST).contains(&size) {
        return None;
    }
    let value = size - HEADER;
    let room = value.next_multiple_of((1 << value.ilog2()) / STEPS);
    // Rounded up it may have reached the next doubling.
    let doubling = room.ilog2();
    let step = (room - (1 << doubling)) / ((1 << doubling) / STEPS);
    let class = (doubling - MIN.ilog2()) as usize * STEPS + step;
    Some((class, HEADER + room))
}

/// The bytes an allocation [`take`] made for `size` has.
fn capacity(size: usize) -> usize {
    class_of(size).map_or(size, |(_, capacity)| capacity)
}

/// The bytes that memory for `size` bytes which goes back to `home` takes.
pub(super) fn held(size: usize, home: Home) -> usize {
    #[cfg(all(feature = "std", target_os = "linux"))]
    if home == MAPPED {
        return region::slot_len(size);
    }
    let _: Home = home;
    capacity(size)
}

fn layout(size: usize) -> Layout {
    Layout::from_size_align(size, ALIGN).expect("a slice's length fits 32 bits")
}

/// Memory for `size` bytes, uninitialized: kept memory if this thread's shard
/// has some. [`give`] takes it back, told the shard returned here.
pub(super) fn take(size: usize) -> (*mut u8, Home) {
    // no-std: none is kept, what is freed goes back to the allocator at once:
    // a small device has no memory to keep idle.
    #[cfg(not(feature = "std"))]
    let home = 0;
    #[cfg(feature = "std")]
    let home = {
        const { assert!(SHARDS <= PAST_ROOM as usize, "a shard fits below the mark") };
        let shard = crate::thread_shard::this_threads_shard();
        let mut home = shard as Home;
        if let Some((class, _)) = class_of(size) {
            let (kept, start) = take_from(shard, class);
            if !start {
                home |= PAST_ROOM;
            }
            if let Some(memory) = kept {
                return (memory, home);
            }
        }
        home
    };
    (allocate(size), home)
}

/// New memory for `size` bytes, with the capacity of its class.
fn allocate(size: usize) -> *mut u8 {
    let layout = layout(capacity(size));
    // SAFETY: a slice on the heap has a header, so the size is not zero.
    let memory = unsafe { alloc(layout) };
    if memory.is_null() {
        handle_alloc_error(layout);
    }
    memory
}

/// Memory set aside for one value of a batch and not written to yet.
#[cfg(all(feature = "std", target_os = "linux"))]
pub(super) struct Reserved {
    size: usize,
    memory: ReservedAt,
}

#[cfg(all(feature = "std", target_os = "linux"))]
enum ReservedAt {
    /// Memory [`take`] would give, and where it goes back to.
    Heap(*mut u8, Home),
    Region(region::Place),
}

// SAFETY: the memory is its own, and is given back from any thread.
#[cfg(all(feature = "std", target_os = "linux"))]
unsafe impl Send for Reserved {}

#[cfg(all(feature = "std", target_os = "linux"))]
impl Reserved {
    /// The memory and where it goes back to, for [`give`].
    pub(super) fn open(self) -> (*mut u8, Home) {
        let this = core::mem::ManuallyDrop::new(self);
        match this.memory {
            ReservedAt::Heap(memory, home) => (memory, home),
            ReservedAt::Region(place) => (place.open(), MAPPED),
        }
    }
}

#[cfg(all(feature = "std", target_os = "linux"))]
impl Drop for Reserved {
    fn drop(&mut self) {
        // SAFETY: made for this size, and nobody opened it.
        unsafe {
            match self.memory {
                ReservedAt::Heap(memory, home) => give(memory, self.size, home),
                ReservedAt::Region(place) => place.close(self.size),
            }
        }
    }
}

/// Memory for the values of a batch, of `sizes` bytes: as [`take`] gives each,
/// but for those past the start of the batch: if all are to be let go of
/// `together`, these lie side by side in a region of huge pages, where the
/// system has them.
#[cfg(all(feature = "std", target_os = "linux"))]
pub(super) fn reserve(
    sizes: impl Iterator<Item = usize>,
    together: bool,
) -> alloc::vec::Vec<Reserved> {
    let shard = crate::thread_shard::this_threads_shard();
    let past_room = shard as Home | PAST_ROOM;
    let mut past: alloc::vec::Vec<usize> = alloc::vec::Vec::new();
    // `None` for those past the start, in the order of `past`.
    let taken: alloc::vec::Vec<_> = sizes
        .map(|size| {
            let (kept, start) = match class_of(size) {
                Some((class, _)) => take_from(shard, class),
                None => (None, false),
            };
            let home = if start { shard as Home } else { past_room };
            let memory = kept.or_else(|| start.then(|| allocate(size)));
            if memory.is_none() {
                past.push(size);
            }
            (size, memory.map(|memory| ReservedAt::Heap(memory, home)))
        })
        .collect();
    let mut places = together
        .then(|| region::map(&past))
        .flatten()
        .map(alloc::vec::Vec::into_iter);
    if places.is_some() {
        // Outside the heap: what is read next does not lie above them.
        let classes = past.iter().filter_map(|&size| class_of(size));
        let_go_of(shard, classes.map(|(class, _)| class));
    }
    taken
        .into_iter()
        .map(|(size, memory)| Reserved {
            size,
            memory: memory.unwrap_or_else(|| match places.as_mut().and_then(Iterator::next) {
                Some(place) => ReservedAt::Region(place),
                None => ReservedAt::Heap(allocate(size), past_room),
            }),
        })
        .collect()
}

/// Takes back memory [`take`] gave for `size` bytes, and keeps it if it may.
///
/// # Safety
///
/// `memory` and `home` came from [`take`] or [`Reserved::open`] with this
/// `size`, and nothing uses the memory.
pub(super) unsafe fn give(memory: *mut u8, size: usize, home: Home) {
    #[cfg(not(feature = "std"))]
    let _: Home = home;
    #[cfg(all(feature = "std", target_os = "linux"))]
    if home == MAPPED {
        // SAFETY: the caller's promise is the same.
        unsafe { region::let_go(memory, size) };
        return;
    }
    #[cfg(feature = "std")]
    if let Some((class, _)) = class_of(size) {
        if home & PAST_ROOM == 0 {
            // SAFETY: `take` allocated the class's bytes, and the caller is
            // done with them; what comes back is out of every shard.
            unsafe { free_all(give_to(usize::from(home), memory, class)) };
            return;
        }
        let_go_of(usize::from(home & !PAST_ROOM), core::iter::once(class));
    }
    // SAFETY: allocated with this layout, and the caller is done with it.
    unsafe { dealloc(memory, layout(capacity(size))) };
}

#[cfg(feature = "std")]
mod kept;
#[cfg(all(feature = "std", target_os = "linux"))]
pub(super) mod region;

#[cfg(all(test, feature = "std"))]
mod tests;
