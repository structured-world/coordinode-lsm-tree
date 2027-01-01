// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Memory of the values reads handed out, kept for the next ones.
//!
//! Values are allocated one after another, and a caller that holds many frees
//! them together. An allocator that gives the free end of its heap back to the
//! system then does so each time, and every page of the next values is faulted
//! in again: measured on glibc, 28.8 us a value of 16 KiB against 9.9 us with
//! the memory kept. Below, a batch is the values asked for before any is let go
//! of.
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
/// A `get` reads a separated value of 4 KiB to 16 MiB into memory of its own.
/// It comes free when the caller drops the value. Given back to the system it
/// has to be zeroed for the next read, which for large values takes longer than
/// the read itself. What is kept here the next read fills as it is.
///
/// It is one buffer for the process, shared by its trees and threads, and
/// bounds the memory kept while no value uses it; the values a caller holds
/// come on top. It changes the time of a read, never its result. It takes
/// effect at once, a smaller size by giving the rest back to the allocator.
///
/// Raise it where several threads hold many large values at once and there is
/// memory to spare: up to the bytes one thread holds times the threads reading,
/// beyond which it does nothing. Lower it, or set 0, where memory is short or
/// values are small. Of values held together that exceed the buffer, the memory
/// of those read first is kept.
///
/// Without effect on the values of a build with the `bytes_1` feature, which
/// come from the allocator each time.
///
/// # Examples
///
/// ```
/// // Eight threads hold 30 values of 1 MiB each at a time.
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
/// [`PAST_ROOM`] if that does not keep it. Seven bits: that is what a reference
/// count leaves it.
pub(super) type Home = u8;

/// Set in the [`Home`] of memory asked for past the start of its batch, which
/// goes back to the allocator: its shard is only told.
#[cfg(feature = "std")]
const PAST_ROOM: Home = 1 << 6;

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
pub(super) fn capacity(size: usize) -> usize {
    class_of(size).map_or(size, |(_, capacity)| capacity)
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

/// Takes back memory [`take`] gave for `size` bytes, and keeps it if it may.
///
/// # Safety
///
/// `memory` and `home` came from [`take`] with this `size`, and nothing uses
/// the memory.
pub(super) unsafe fn give(memory: *mut u8, size: usize, home: Home) {
    #[cfg(not(feature = "std"))]
    let _: Home = home;
    #[cfg(feature = "std")]
    if let Some((class, _)) = class_of(size) {
        if home & PAST_ROOM == 0 {
            // SAFETY: `take` allocated the class's bytes, and the caller is
            // done with them; what comes back is out of every shard.
            unsafe { free_all(give_to(usize::from(home), memory, class)) };
            return;
        }
        let_go_of(usize::from(home & !PAST_ROOM), class);
    }
    // SAFETY: allocated with this layout, and the caller is done with it.
    unsafe { dealloc(memory, layout(capacity(size))) };
}

#[cfg(feature = "std")]
mod kept;

#[cfg(all(test, feature = "std"))]
mod tests;
