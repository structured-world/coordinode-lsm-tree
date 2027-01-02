// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Memory of a batch's values past what is kept, as one mapping of huge pages.
//!
//! Fresh memory is mostly paid for in page faults: read out of the page cache
//! into it, a value of 1 MiB takes 1341 us on pages of 4 KiB and 320 us on huge
//! ones (measured on Linux 7.3). A value rarely fills huge pages of its own, so
//! the values of a batch lie in them side by side.
//!
//! The mapping goes with the last of its values. Before that, huge pages none
//! of them lies in any more go back, whole, each time half of those in use are
//! done with: a caller that holds on to some values of a batch holds less than
//! twice the huge pages they lie in, and a batch let go of together costs a few
//! calls and not one a value. Giving back a part of a huge page would have the
//! system split it, and every return has all processors that run the process
//! forget its addresses.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::ptr::NonNull;
use core::sync::atomic::{AtomicUsize, Ordering};

/// What lies before a value's memory: the address of its [`Region`], and on a
/// system of 32 bits what the reference count behind it is aligned with.
const LEAD: usize = size_of::<NonNull<Region>>().next_multiple_of(super::ALIGN);
const _: () = assert!(
    LEAD.is_multiple_of(super::ALIGN) && LINE.is_multiple_of(super::ALIGN),
    "a value's memory is aligned as one of the allocator is"
);

/// The size of a huge page the system gives to a mapping that asks for them;
/// zero while it is not known to give any.
static HUGE_PAGE: AtomicUsize = AtomicUsize::new(0);

/// Where values begin, a multiple of it: a line of the processor's cache, for
/// neighbours written by two threads not to share one.
const LINE: usize = 64;

/// The most regions mapped at once, once [`HUGE_PAGE`] is set.
static MOST: AtomicUsize = AtomicUsize::new(0);

/// The regions mapped.
static MAPPED: AtomicUsize = AtomicUsize::new(0);

/// Whether `mode`, what the system says of its huge pages, gives them to a
/// mapping that asks: it marks the choice made with brackets.
pub(super) fn grants(mode: &str) -> bool {
    mode.contains("[always]") || mode.contains("[madvise]")
}

/// Finds out, once a process, whether the system has huge pages to give.
/// Called as a tree opens, so a read only looks at the answer.
pub(crate) fn detect_huge_pages() {
    static ASKED: std::sync::Once = std::sync::Once::new();
    ASKED.call_once(|| {
        let say = |path: &str| std::fs::read_to_string(path).ok();
        let number = |path: &str| say(path)?.trim().parse::<usize>().ok();
        if !say("/sys/kernel/mm/transparent_hugepage/enabled").is_some_and(|mode| grants(&mode)) {
            return;
        }
        let Some(huge) = number("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size") else {
            return;
        };
        if !huge.is_power_of_two() {
            return;
        }
        // A process at its limit of mappings can allocate nothing large any
        // more: half of them stay for all else it does.
        let most = number("/proc/sys/vm/max_map_count").unwrap_or(0) / 2;
        MOST.store(most, Ordering::Relaxed);
        // Last, and seen first by whoever reads the other.
        HUGE_PAGE.store(huge, Ordering::Release);
    });
}

/// One mapping, and which of it is in use.
pub(super) struct Region {
    base: *mut libc::c_void,
    len: usize,
    /// The values not let go of.
    live: AtomicUsize,
    huge: usize,
    /// The first huge page.
    first: NonNull<u8>,
    /// Of each huge page, the values not let go of that lie in it.
    values_in: Box<[AtomicUsize]>,
    /// The huge pages some value lies in.
    in_use: AtomicUsize,
}

impl Region {
    /// The huge pages the `len` bytes at `slot` lie in.
    fn huge_pages(&self, slot: NonNull<u8>, len: usize) -> core::ops::RangeInclusive<usize> {
        let at = slot.addr().get() - self.first.addr().get();
        at / self.huge..=(at + len - 1) / self.huge
    }

    /// Counts the value of `len` bytes at `slot` out of its huge pages, and
    /// gives those done with back if half of what was in use is.
    ///
    /// # Safety
    ///
    /// The value counts among the live and is not used again.
    unsafe fn leave(&self, slot: NonNull<u8>, len: usize) {
        let left = self.values_in[self.huge_pages(slot, len)]
            .iter()
            .filter(|values| values.fetch_sub(1, Ordering::AcqRel) == 1)
            .count();
        if left == 0 {
            return;
        }
        let before = self.in_use.fetch_sub(left, Ordering::AcqRel);
        // Each halving is seen once: by the one who takes the count past it.
        if (before - left).checked_ilog2() == before.checked_ilog2() {
            return;
        }
        let mut at = 0;
        for run in self
            .values_in
            .chunk_by(|a, b| is_done_with(a) == is_done_with(b))
        {
            if run.iter().all(is_done_with) {
                // SAFETY: whole huge pages of the mapping, which is there as
                // the value counts among the live. No value lies in them, and
                // none ever will again. A failure leaves them until the
                // mapping goes.
                unsafe {
                    libc::madvise(
                        self.first.as_ptr().add(at * self.huge).cast(),
                        run.len() * self.huge,
                        libc::MADV_DONTNEED,
                    );
                }
            }
            at += run.len();
        }
    }
}

/// Whether the huge page of this count has no value left in it.
fn is_done_with(values: &AtomicUsize) -> bool {
    values.load(Ordering::Acquire) == 0
}

/// The place of one value in a region.
#[derive(Clone, Copy)]
pub(super) struct Place {
    region: NonNull<Region>,
    slot: NonNull<u8>,
}

/// The bytes of a region a value of `size` bytes has.
pub(super) fn slot_len(size: usize) -> usize {
    (LEAD + size).next_multiple_of(LINE)
}

/// Places for values of `sizes` bytes, in a region of their own; `None` if they
/// do not fill a huge page or the system has none to give.
pub(super) fn map(sizes: &[usize]) -> Option<Vec<Place>> {
    let huge = HUGE_PAGE.load(Ordering::Acquire);
    if huge == 0 {
        return None;
    }
    // Nobody has allocated these: what they add up to may not fit the address
    // space of a system of 32 bits.
    let total = sizes
        .iter()
        .try_fold(0_usize, |total, &size| total.checked_add(slot_len(size)))?;
    if total < huge {
        return None;
    }
    // Whole huge pages, and room to start at one; what is not touched takes no
    // memory.
    let pages = total.div_ceil(huge);
    let len = (pages + 1).checked_mul(huge)?;
    // No pointer may be moved further than this within one mapping.
    if len > isize::MAX as usize {
        return None;
    }
    if MAPPED.fetch_add(1, Ordering::Relaxed) >= MOST.load(Ordering::Relaxed) {
        MAPPED.fetch_sub(1, Ordering::Relaxed);
        return None;
    }
    // SAFETY: a new mapping, of nothing that exists.
    let base = unsafe {
        libc::mmap(
            core::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if base == libc::MAP_FAILED {
        MAPPED.fetch_sub(1, Ordering::Relaxed);
        return None;
    }
    // Refused, it is memory all the same.
    // SAFETY: the mapping made above.
    unsafe { libc::madvise(base, len, libc::MADV_HUGEPAGE) };
    let lead = base.addr().next_multiple_of(huge) - base.addr();
    // SAFETY: less than a huge page lies before the first, and there is one
    // more than the values need.
    let first = unsafe { NonNull::new_unchecked(base.cast::<u8>().add(lead)) };
    let region = Region {
        base,
        len,
        live: AtomicUsize::new(sizes.len()),
        huge,
        first,
        values_in: (0..pages).map(|_| AtomicUsize::new(0)).collect(),
        in_use: AtomicUsize::new(pages),
    };
    let mut at = 0;
    let slots: Vec<_> = sizes
        .iter()
        .map(|&size| {
            // SAFETY: the slots add up to `total`.
            let slot = unsafe { first.add(at) };
            at += slot_len(size);
            for values in &region.values_in[region.huge_pages(slot, slot_len(size))] {
                values.fetch_add(1, Ordering::Relaxed);
            }
            slot
        })
        .collect();
    let region = NonNull::from(Box::leak(Box::new(region)));
    Some(
        slots
            .into_iter()
            .map(|slot| Place { region, slot })
            .collect(),
    )
}

impl Place {
    /// Its memory, for the value it was made for, which [`let_go`] takes back.
    /// Written to here first: the thread that asks takes the page fault.
    pub(super) fn open(self) -> *mut u8 {
        // SAFETY: the slot starts at a multiple of `LINE` and has room for this
        // and the value behind it.
        unsafe {
            self.slot.cast().write(self.region);
            self.slot.as_ptr().add(LEAD)
        }
    }

    /// Gives it back unopened.
    ///
    /// # Safety
    ///
    /// It was made for `size` bytes and is not used again.
    pub(super) unsafe fn close(self, size: usize) {
        // SAFETY: the value counts among the live, so the region is there.
        let region = unsafe { self.region.as_ref() };
        // The last one leaves its huge pages to go with the mapping. Before it
        // is counted out: after that the mapping may be gone, and another in
        // its place.
        if region.live.load(Ordering::Acquire) != 1 {
            // SAFETY: as the caller promises, and it is counted out below.
            unsafe { region.leave(self.slot, slot_len(size)) };
        }
        if region.live.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        // SAFETY: the last value of the region is gone, and `map` leaked it.
        let region = unsafe { Box::from_raw(self.region.as_ptr()) };
        // SAFETY: the whole mapping, which nothing refers to.
        let gone = unsafe { libc::munmap(region.base, region.len) };
        debug_assert_eq!(0, gone, "a mapping is taken back whole");
        MAPPED.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Gives back the memory [`Place::open`] gave for `size` bytes.
///
/// # Safety
///
/// `memory` came from there with this `size`, and nothing uses it.
pub(super) unsafe fn let_go(memory: *mut u8, size: usize) {
    // SAFETY: `open` wrote the region's address right before the memory.
    unsafe {
        let slot = NonNull::new_unchecked(memory.sub(LEAD));
        let region = slot.cast::<NonNull<Region>>().read();
        Place { region, slot }.close(size);
    }
}

#[cfg(test)]
mod tests;
