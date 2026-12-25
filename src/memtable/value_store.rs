// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Lock-free segmented value storage for the memtable skiplist.
//!
//! Values are stored in fixed-size segments (64 K entries each), allocated
//! lazily via `AtomicPtr` CAS.  Reads are wait-free (one atomic load +
//! pointer dereference), writes are lock-free (atomic `fetch_add` on the
//! index counter + CAS for new segment allocation).
//!
//! This replaces `Mutex<Vec<UserValue>>` which serialised all value accesses
//! and caused 15-27% throughput regression under concurrent reads.

use super::own_line::OwnLine;
use crate::value::UserValue;
#[cfg(not(feature = "std"))]
use alloc::{boxed::Box, vec::Vec};

use core::ptr;
use core::sync::atomic::{AtomicPtr, AtomicU32, Ordering};

/// Number of entries per segment.  2^16 = 65 536.
const SEGMENT_SHIFT: u32 = 16;

/// Entries per segment.
const SEGMENT_SIZE: usize = 1 << SEGMENT_SHIFT;

/// Bitmask for within-segment offset.
#[expect(
    clippy::cast_possible_truncation,
    reason = "SEGMENT_SIZE = 65536, fits in u32"
)]
const SEGMENT_MASK: u32 = SEGMENT_SIZE as u32 - 1;

/// Maximum segments: enough for every value a memtable can hold. Each value
/// belongs to a skiplist node of at least `MIN_NODE_SIZE` bytes in an arena of
/// 2^32 bytes, so 2341 segments (an 18 KiB pointer table, written in full by
/// [`ValueStore::new`]) cover them.
const MAX_SEGMENTS: usize =
    (u32::MAX as usize / super::skiplist::MIN_NODE_SIZE as usize) / SEGMENT_SIZE + 1;

/// A lock-free append-only store for [`UserValue`] entries.
///
/// Entries are addressed by a u32 index returned from
/// [`reserve`](Self::reserve) and filled by [`write`](Self::write).
/// Reads via [`get`](Self::get) are wait-free.  The store never shrinks —
/// it is dropped in bulk when the memtable is dropped.
pub(crate) struct ValueStore {
    /// Segment pointers: null until allocated, the torn marker (`TORN_ADDR`)
    /// while an allocation a write waited on has failed (a later failure
    /// leaves it torn), then a real segment, which is never modified.
    segments: Box<[AtomicPtr<UserValue>]>,

    /// Next index to allocate (monotonically increasing). Every insert moves
    /// it, so it keeps off the segment table every read goes through.
    next_idx: OwnLine<AtomicU32>,

    /// Test-only faults: the next segment allocation fails (unwinding as the
    /// default `no_std` handler does), and fresh segments come filled with a
    /// nonzero pattern, as a reused heap chunk may.
    #[cfg(test)]
    fail_next_segment: core::sync::atomic::AtomicBool,
    #[cfg(test)]
    scribble_segments: core::sync::atomic::AtomicBool,
}

// Send+Sync derived automatically: all fields (Box<[AtomicPtr<_>]>, AtomicU32)
// are Send+Sync.

impl ValueStore {
    /// Creates a new empty store.
    ///
    /// Allocates the segment-pointer array (~18 KiB on 64-bit).
    pub(crate) fn new() -> Self {
        // Vec optimizes the repeated-null pattern into a single memset.
        // Using Box::new_zeroed_slice would be cleaner but requires nightly.
        let mut segments = Vec::with_capacity(MAX_SEGMENTS);
        for _ in 0..MAX_SEGMENTS {
            segments.push(AtomicPtr::new(ptr::null_mut()));
        }

        Self {
            segments: segments.into_boxed_slice(),
            next_idx: OwnLine(AtomicU32::new(0)),
            #[cfg(test)]
            fail_next_segment: core::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            scribble_segments: core::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Test-only: makes the next segment allocation fail by panicking.
    #[cfg(test)]
    pub(crate) fn fail_next_segment_for_test(&self) {
        self.fail_next_segment.store(true, Ordering::Relaxed);
    }

    /// Test-only: fills every segment allocated from now on with a nonzero
    /// pattern before use.
    #[cfg(test)]
    pub(crate) fn scribble_segments_for_test(&self) {
        self.scribble_segments.store(true, Ordering::Relaxed);
    }

    /// Appends a value and returns its index.
    ///
    /// The value MOVES into its slot: the caller's handle becomes the stored
    /// one, so appending costs no refcount traffic.
    ///
    /// # Panics
    ///
    /// Panics when the segment table is exhausted, rather than writing past
    /// it. Unreachable in practice: the table covers every value the arena
    /// backing their nodes can hold, and the arena reports exhaustion first.
    #[cfg(test)]
    pub(crate) fn append(&self, value: UserValue) -> u32 {
        let idx = self.reserve();
        // SAFETY: `idx` was just reserved and is written once, here.
        unsafe { self.write(idx, value) };
        idx
    }

    /// Reserves the next index, unique to the caller, for one
    /// [`write`](Self::write).
    ///
    /// # Panics
    ///
    /// When the segment table is exhausted, rather than handing out an index
    /// past it; see the comment in the body for when that can happen.
    pub(crate) fn reserve(&self) -> u32 {
        // One atomic RMW rather than a CAS loop guarding the bound: inserts
        // that run to completion cannot get there. Every value belongs to one
        // skiplist node occupying at least `MIN_NODE_SIZE` arena bytes, and
        // arena offsets are `u32` (2^32 bytes total), so the arena panics on
        // exhaustion before the counter leaves the table. An insert whose node
        // allocation panics has still taken an index (and written its slot,
        // which `Drop` frees) but no arena bytes, so a caller that catches
        // that panic and retries consumes the one segment of slack the table
        // has beyond the arena's bound, and then this assert.
        //
        // The assert is therefore a real one, not a `debug_assert`: the bound
        // above holds only for inserts that complete, and when it is broken
        // the failure mode must be loud rather than an out-of-bounds write. It
        // costs one compare against a constant on a perfectly predicted
        // branch, touches no memory, and keeps the
        // single-RMW reservation; a CAS loop would charge the hot path for a
        // path that cannot be taken. A refused index is never written, and
        // `Drop` skips it: it lies past every segment.
        let idx = self.next_idx.fetch_add(1, Ordering::Relaxed);
        assert!(
            ((idx >> SEGMENT_SHIFT) as usize) < MAX_SEGMENTS,
            "ValueStore::reserve: index space exhausted"
        );
        idx
    }

    /// Reserves the next index as a [`Reservation`], which leaves its slot an
    /// empty value if it is dropped unwritten.
    ///
    /// # Panics
    ///
    /// As [`reserve`](Self::reserve).
    pub(crate) fn reserve_slot(&self) -> Reservation<'_> {
        Reservation {
            store: self,
            idx: self.reserve(),
        }
    }

    /// Leaves the reserved, unwritten slot of `idx` an empty value, for an
    /// insert that unwinds before its write. Allocates nothing, since it runs
    /// while unwinding: a segment not allocated yet is marked torn, so the
    /// write that allocates it fills every slot with an empty value.
    #[cold]
    #[inline(never)]
    #[expect(
        clippy::indexing_slicing,
        reason = "seg_idx < MAX_SEGMENTS, checked by reserve"
    )]
    fn abandon(&self, idx: u32) {
        let seg_idx = (idx >> SEGMENT_SHIFT) as usize;
        let slot = (idx & SEGMENT_MASK) as usize;
        let segment = &self.segments[seg_idx];

        let mut seg_ptr = segment.load(Ordering::Acquire);
        if seg_ptr.is_null() {
            match segment.compare_exchange(seg_ptr, torn(), Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(actual) => seg_ptr = actual,
            }
        }
        // A torn segment is filled with empty values when it is allocated.
        if seg_ptr.addr() <= TORN_ADDR {
            return;
        }
        // SAFETY: the segment is allocated, and the reservation makes `slot`
        // unique to this caller, which never wrote it.
        unsafe { ptr::write(seg_ptr.add(slot), UserValue::empty()) };
    }

    /// Moves `value` into the slot of `idx`: the caller's handle becomes the
    /// stored one, so the insert path does no refcount traffic.
    ///
    /// # Safety
    ///
    /// `idx` came from [`reserve`](Self::reserve) and is written exactly once,
    /// before any reader can reach it.
    #[expect(
        clippy::indexing_slicing,
        reason = "seg_idx < MAX_SEGMENTS, checked by reserve"
    )]
    pub(crate) unsafe fn write(&self, idx: u32, value: UserValue) {
        let seg_idx = (idx >> SEGMENT_SHIFT) as usize;
        let slot = (idx & SEGMENT_MASK) as usize;

        self.ensure_segment(seg_idx);

        // SAFETY: ensure_segment guarantees the segment is allocated, and the
        // reservation makes `slot` unique: no two threads write it. The write
        // precedes the node's publication (the skiplist CAS), so a reader sees
        // the value only once it is fully written.
        unsafe {
            let seg_ptr = self.segments[seg_idx].load(Ordering::Acquire);
            debug_assert!(seg_ptr.addr() > TORN_ADDR);
            ptr::write(seg_ptr.add(slot), value);
        }
    }

    /// Indices reserved so far: one per value, written or about to be.
    pub(crate) fn len(&self) -> usize {
        self.next_idx.load(Ordering::Relaxed) as usize
    }

    /// Test-only: positions the reservation counter so a test can reach the
    /// end of the index space without performing 4 billion appends.
    #[cfg(test)]
    pub(crate) fn set_next_idx_for_test(&self, idx: u32) {
        self.next_idx.store(idx, Ordering::Relaxed);
    }

    /// Reads a value by index (wait-free).
    ///
    /// # Safety
    ///
    /// `idx` must have been returned by [`reserve`](Self::reserve) and written
    /// by [`write`](Self::write), and the caller must establish happens-before
    /// (typically via the skiplist CAS chain) to ensure that write is complete.
    #[expect(
        clippy::indexing_slicing,
        reason = "idx came from reserve, which keeps seg_idx < MAX_SEGMENTS"
    )]
    pub(crate) unsafe fn get_ref(&self, idx: u32) -> &UserValue {
        let seg_idx = (idx >> SEGMENT_SHIFT) as usize;
        let slot = (idx & SEGMENT_MASK) as usize;

        // SAFETY: the caller guarantees happens-before via the skiplist CAS.
        // The value at `idx` was fully written by `write()`.  Acquire pairs
        // with the AcqRel CAS in ensure_segment. A written value stays where it
        // is, unchanged, until the store drops, which the borrow prevents.
        unsafe {
            let seg_ptr = self.segments[seg_idx].load(Ordering::Acquire);
            debug_assert!(seg_ptr.addr() > TORN_ADDR);
            &*seg_ptr.add(slot)
        }
    }

    /// [`Self::get_ref`], as a handle that outlives the store.
    ///
    /// # Safety
    ///
    /// As [`Self::get_ref`].
    pub(crate) unsafe fn get(&self, idx: u32) -> UserValue {
        // SAFETY: the caller's contract is the same.
        unsafe { self.get_ref(idx) }.clone()
    }

    /// Ensures the segment at `seg_idx` is allocated.
    #[expect(
        clippy::indexing_slicing,
        reason = "seg_idx < MAX_SEGMENTS enforced by caller"
    )]
    fn ensure_segment(&self, seg_idx: usize) {
        let segment = &self.segments[seg_idx];
        let current = segment.load(Ordering::Acquire);
        // One compare, as a null check was: a real segment lies above both
        // null and the torn marker.
        if current.addr() <= TORN_ADDR {
            self.allocate_segment(seg_idx, current);
        }
    }

    /// Allocates segment `seg_idx`, found null or torn as `current`.
    #[cold]
    #[inline(never)]
    #[expect(
        clippy::indexing_slicing,
        reason = "seg_idx < MAX_SEGMENTS enforced by caller"
    )]
    fn allocate_segment(&self, seg_idx: usize, mut current: *mut UserValue) {
        let segment = &self.segments[seg_idx];
        // A segment of uninitialised slots, each initialised by its own
        // `write` before anything reads or drops it, so the memory is left
        // as it comes: zeroing it cleared 2 MiB per segment, most of which a
        // small memtable never touches, and a heap chunk that glibc hands
        // back cleared it on every new memtable. Only a torn segment is
        // filled with empty values, below.
        #[expect(
            clippy::expect_used,
            reason = "Layout::array with compile-time-known size cannot fail"
        )]
        let layout =
            alloc::alloc::Layout::array::<UserValue>(SEGMENT_SIZE).expect("segment layout");

        // SAFETY: layout is non-zero (SEGMENT_SIZE > 0, UserValue is non-ZST).
        // The cast to *mut UserValue is safe because alloc returns memory
        // with alignment >= align_of::<UserValue>() (Layout::array sets
        // alignment to align_of::<UserValue>()).
        #[expect(
            clippy::cast_ptr_alignment,
            reason = "Layout::array ensures correct alignment"
        )]
        let raw = unsafe { alloc::alloc::alloc(layout) }.cast::<UserValue>();
        #[cfg(test)]
        let injected = self.fail_next_segment.swap(false, Ordering::Relaxed);
        #[cfg(test)]
        let raw = if injected {
            // SAFETY: raw came from alloc(layout) just above.
            unsafe { alloc::alloc::dealloc(raw.cast::<u8>(), layout) };
            ptr::null_mut()
        } else {
            raw
        };

        if raw.is_null() {
            // The failing write's slot stays unwritten, and an allocation
            // error handler may unwind (the default one does without `std`),
            // so its index is taken. Marking the segment torn makes the write
            // that allocates it later fill every slot with an empty value,
            // which `Drop` frees as nothing. A segment another
            // write allocated meanwhile holds the slot, to be written now.
            if let Err(actual) =
                segment.compare_exchange(current, torn(), Ordering::AcqRel, Ordering::Acquire)
                && actual.addr() > TORN_ADDR
            {
                return;
            }
            // Tests stand in an unwinding handler for the real one, which
            // aborts the process under `std`.
            #[cfg(not(test))]
            alloc::alloc::handle_alloc_error(layout);
            #[cfg(test)]
            panic!("ValueStore: segment allocation failure");
        }
        #[cfg(test)]
        if self.scribble_segments.load(Ordering::Relaxed) {
            // SAFETY: raw spans layout.size() bytes it owns alone.
            unsafe { ptr::write_bytes(raw.cast::<u8>(), 0xA5, layout.size()) };
        }

        let mut filled = false;
        loop {
            if current == torn() && !filled {
                // Every slot gets an empty value, not zeroed memory: a zeroed
                // `Bytes` (the `bytes_1` backend) is no value at all.
                for slot in 0..SEGMENT_SIZE {
                    // SAFETY: slot < SEGMENT_SIZE lies in raw, which no other
                    // thread can reach before the CAS below publishes it.
                    unsafe { ptr::write(raw.add(slot), UserValue::empty()) };
                }
                filled = true;
            }
            match segment.compare_exchange(current, raw, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(actual) if actual.addr() > TORN_ADDR => {
                    // Lost the race: no write reached raw, and an empty value
                    // owns nothing, so freeing it drops nothing.
                    // SAFETY: raw was just allocated with this layout.
                    unsafe { alloc::alloc::dealloc(raw.cast::<u8>(), layout) };
                    return;
                }
                // Null turned torn under us: fill raw and install it there.
                Err(actual) => current = actual,
            }
        }
    }
}

/// A reserved slot of a [`ValueStore`], to be written once.
///
/// The store drops every slot below its count as a value, so a slot must hold
/// one even when its insert unwinds before writing it (a failed allocation of
/// the node or of the value's buffer unwinds without `std`). Dropped unwritten,
/// a reservation leaves the slot an empty value; written, it is forgotten, so
/// the insert that completes pays nothing for it.
pub(crate) struct Reservation<'s> {
    store: &'s ValueStore,
    idx: u32,
}

impl Reservation<'_> {
    /// The reserved index.
    pub(crate) fn idx(&self) -> u32 {
        self.idx
    }

    /// Moves `value` into the reserved slot.
    ///
    /// The slot is written before the node that refers to it is published, so
    /// a reader reaches it only once it is fully written.
    pub(crate) fn write(self, value: UserValue) {
        // A write that unwinds on its segment's allocation leaves the slot to
        // the torn segment's fill, not to `Drop`.
        let this = core::mem::ManuallyDrop::new(self);
        // SAFETY: `idx` came from `reserve`, and consuming the reservation
        // makes this its only write.
        unsafe { this.store.write(this.idx, value) };
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.store.abandon(self.idx);
    }
}

/// Address of the torn marker: a segment whose allocation failed while a
/// write that reserved one of its slots was waiting on it. No allocation of a
/// `UserValue` array lies at it, as it is not aligned for one.
const TORN_ADDR: usize = 1;

/// The torn marker, never dereferenced.
fn torn() -> *mut UserValue {
    ptr::without_provenance_mut(TORN_ADDR)
}

impl Default for ValueStore {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for ValueStore {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "seg_idx < MAX_SEGMENTS (65536), fits in u32"
    )]
    fn drop(&mut self) {
        let total = self.next_idx.load(Ordering::Relaxed);
        if total == 0 {
            return;
        }

        // Only iterate segments that could contain initialised entries. An
        // index `reserve` refused lies past the table and was never written.
        let max_seg_idx = (((total - 1) >> SEGMENT_SHIFT) as usize + 1).min(MAX_SEGMENTS);

        for seg_idx in 0..max_seg_idx {
            #[expect(
                clippy::indexing_slicing,
                reason = "seg_idx < max_seg_idx <= MAX_SEGMENTS"
            )]
            let seg_ptr = self.segments[seg_idx].load(Ordering::Relaxed);

            // Null or torn: no allocation, and no slot of it was written.
            if seg_ptr.addr() <= TORN_ADDR {
                continue;
            }

            // Drop initialised slots in this segment.
            let seg_start = (seg_idx as u32) << SEGMENT_SHIFT;
            // `.min(total)` is the real bound (segment end clamped to the live
            // count); the saturating add just guards the intermediate u32 sum
            // before that clamp.
            let seg_end = seg_start.saturating_add(SEGMENT_SIZE as u32).min(total);

            if seg_start < total {
                let count = (seg_end - seg_start) as usize;
                for i in 0..count {
                    // SAFETY: slots 0..count were initialised via ptr::write:
                    // by write(), or with an empty value by a `Reservation`
                    // its insert dropped unwritten while unwinding; a slot
                    // whose segment was not allocated then lies in a segment
                    // filled with empty values when it was allocated after all. A write over an empty value
                    // leaks nothing, as an empty value owns nothing.
                    // We're the only thread running (Drop is &mut).
                    unsafe {
                        ptr::drop_in_place(seg_ptr.add(i));
                    }
                }
            }

            // Deallocate the segment.
            #[expect(
                clippy::expect_used,
                reason = "Layout::array with compile-time-known size cannot fail"
            )]
            let layout =
                alloc::alloc::Layout::array::<UserValue>(SEGMENT_SIZE).expect("segment layout");
            // SAFETY: `seg_ptr` is a real segment (null and torn were skipped
            // above), so it came from `alloc(layout)` in `allocate_segment()`;
            // all initialised entries were dropped above,
            // and `Drop` has exclusive access — so this frees that allocation
            // exactly once with the original layout.
            unsafe {
                alloc::alloc::dealloc(seg_ptr.cast::<u8>(), layout);
            }
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    reason = "tests use expect/unwrap and narrow casts for brevity"
)]
mod tests;
