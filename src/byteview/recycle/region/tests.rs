// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::super::super::ByteView;
use super::super::{LARGEST, read_buffer_size, set_read_buffer_size};
use super::*;

const HUGE: usize = 2 << 20;

/// Has the process map regions, at most `most`, whatever this system says of
/// its huge pages: memory it gives none for is mapped all the same.
fn allow(most: usize) {
    MOST.store(most, Ordering::Relaxed);
    HUGE_PAGE.store(HUGE, Ordering::Release);
}

/// How many of the `len` bytes from the page `at` on are in memory; `None` if
/// they are not mapped.
fn resident(at: *const u8, len: usize) -> Option<usize> {
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap();
    let mut pages = std::vec![0_u8; len.div_ceil(page)];
    let rc = unsafe { libc::mincore(at.cast_mut().cast(), len, pages.as_mut_ptr()) };
    (rc == 0).then(|| pages.iter().filter(|&&page| page & 1 != 0).count() * page)
}

/// Whether the system takes back memory it is told is done with: an emulated
/// one may keep it until it is unmapped.
fn takes_back() -> bool {
    unsafe {
        let access = libc::PROT_READ | libc::PROT_WRITE;
        let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS;
        let memory = libc::mmap(core::ptr::null_mut(), HUGE, access, flags, -1, 0);
        assert_ne!(libc::MAP_FAILED, memory);
        memory.cast::<u8>().write_bytes(1, HUGE);
        assert_eq!(0, libc::madvise(memory, HUGE, libc::MADV_DONTNEED));
        let left = resident(memory.cast(), HUGE).unwrap();
        assert_eq!(0, libc::munmap(memory, HUGE));
        left == 0
    }
}

/// Huge pages are there for a mapping that asks unless the system says never.
#[test]
fn huge_pages_are_granted_unless_never() {
    assert!(grants("[always] madvise never\n"));
    assert!(grants("always [madvise] never\n"));
    assert!(!grants("always madvise [never]\n"));
    assert!(!grants(""));
}

/// No region is made where there are no huge pages, for what does not fill
/// one or adds up to more than the address space, or past the most mapped at
/// once, and a refusal is not counted.
#[test]
fn a_region_not_to_be_had_is_refused() {
    HUGE_PAGE.store(0, Ordering::Release);
    assert!(map(&[HUGE]).is_none(), "the system has none");
    allow(1);
    assert!(map(&[]).is_none());
    assert!(map(&[HUGE / 4; 3]).is_none());
    assert!(map(&[usize::MAX / 4; 5]).is_none());
    assert!(map(&[usize::MAX - HUGE]).is_none(), "once rounded up");
    assert!(map(&[isize::MAX as usize / 4; 5]).is_none());
    let places = map(&[HUGE]).unwrap();
    assert!(map(&[HUGE]).is_none(), "one is mapped");
    assert_eq!(1, MAPPED.load(Ordering::Relaxed));
    for place in places {
        unsafe { place.close(HUGE) };
    }
    assert_eq!(0, MAPPED.load(Ordering::Relaxed));
}

/// The values not let go of hold less than twice the huge pages they lie in,
/// whatever the order the others go in, their bytes stay as they were, and the
/// mapping goes with the last.
#[test]
fn a_value_kept_does_not_hold_the_memory_of_its_batch() {
    const SIZES: [usize; 20] = {
        let mut sizes = [(1 << 20) + 8; 20];
        // One over several huge pages, and small ones that share one.
        sizes[3] = 5 << 20;
        sizes[8] = 64 << 10;
        sizes[9] = 100_001;
        sizes
    };
    allow(1);
    let takes_back = takes_back();
    let count = SIZES.len();
    // From the first, from the last, and all over; the last one let go of is
    // the one kept.
    let orders: [fn(usize, usize) -> usize; 3] =
        [|i, _| i, |i, count| count - 1 - i, |i, count| i * 7 % count];
    for (order, nth) in orders.into_iter().enumerate() {
        let mut memory: std::vec::Vec<_> = map(&SIZES)
            .unwrap()
            .into_iter()
            .zip(SIZES)
            .zip(1_u8..)
            .map(|((place, size), mark)| {
                let memory = place.open();
                assert!(memory.addr().is_multiple_of(super::super::ALIGN));
                unsafe { memory.write_bytes(mark, size) };
                Some((memory, size, mark))
            })
            .collect();
        let (first, ..) = memory[0].unwrap();
        let first = unsafe { first.sub(LEAD) };
        assert!(first.addr().is_multiple_of(HUGE));
        let total: usize = SIZES.iter().map(|&size| slot_len(size)).sum();
        let len = total.next_multiple_of(HUGE);
        for i in 0..count {
            let mut in_use: std::vec::Vec<usize> = memory
                .iter()
                .flatten()
                .flat_map(|&(memory, size, _)| {
                    let at = memory.addr() - first.addr();
                    (at / HUGE)..=((at + size - 1) / HUGE)
                })
                .collect();
            in_use.dedup();
            let held = resident(first, len).unwrap();
            assert!(
                !takes_back || held < 2 * HUGE * in_use.len(),
                "{order}, {i}: {held}"
            );
            let (memory, size, mark) = memory[nth(i, count)].take().unwrap();
            let bytes = unsafe { core::slice::from_raw_parts(memory, size) };
            assert!(bytes.iter().all(|&byte| byte == mark), "{order}, {i}");
            unsafe { let_go(memory, size) };
        }
        assert_eq!(0, MAPPED.load(Ordering::Relaxed));
        assert_eq!(None, resident(first, HUGE));
    }
}

/// The values of a batch past what is kept lie in one region, each with its own
/// bytes whichever thread opens and drops it, one never opened among them.
#[test]
fn views_past_the_start_of_a_batch_share_a_region() {
    const LEN: usize = 1_000_000;
    allow(1);
    let count = 2 * read_buffer_size() / LEN;
    for _ in 0..3 {
        let mut reserved = ByteView::reserve(core::iter::repeat_n(LEN, count), true);
        assert_eq!(1, MAPPED.load(Ordering::Relaxed));
        drop(reserved.pop());
        let views: std::vec::Vec<_> = std::thread::scope(|scope| {
            let threads: std::vec::Vec<_> = reserved
                .into_iter()
                .enumerate()
                .map(|(mark, view)| {
                    scope.spawn(move || {
                        let mut view = unsafe { view.open() };
                        view.get_mut().unwrap().fill(mark as u8);
                        view
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        for (mark, view) in views.iter().enumerate() {
            assert_eq!(LEN, view.len());
            assert!(view.iter().all(|&byte| byte == mark as u8), "{mark}");
        }
        let last = views.last().unwrap();
        assert!(last.is_recycled() && last.is_unique());
        let (_, size) = last.heap_allocation().unwrap();
        assert_eq!(slot_len(LEN + size_of::<u64>()), size);
        std::thread::spawn(move || drop(views)).join().unwrap();
        assert_eq!(0, MAPPED.load(Ordering::Relaxed));
    }
}

/// A batch held in a region takes nothing of what may be kept: it lies outside
/// the heap, so the memory of a value read meanwhile is kept and holds none of
/// it.
#[test]
fn a_value_read_beside_a_batch_in_a_region_is_kept() {
    const LEN: usize = 16 << 10;
    allow(1);
    set_read_buffer_size(1 << 20);
    let batch = ByteView::reserve(core::iter::repeat_n(2 << 20, 3), true);
    assert_eq!(1, MAPPED.load(Ordering::Relaxed));
    drop(unsafe { ByteView::with_size_recycled(LEN) });
    assert_eq!(LEN, super::super::kept::sums().0);
    drop(batch);
    assert_eq!(0, MAPPED.load(Ordering::Relaxed));
}

/// Values not let go of together share nothing, and lengths held inline or
/// past every size kept come back as asked.
#[test]
fn views_reserved_apart_or_of_any_length_work_as_others_do() {
    allow(1);
    let apart = ByteView::reserve(core::iter::repeat_n(1_000_000, 40), false);
    assert_eq!(0, MAPPED.load(Ordering::Relaxed));
    drop(apart);
    let lens = [0, 20, 21, 5_000, LARGEST + 1, 3];
    for (view, len) in ByteView::reserve(lens.into_iter(), true)
        .into_iter()
        .zip(lens)
    {
        let mut view = unsafe { view.open() };
        view.get_mut().unwrap().fill(9);
        assert_eq!(std::vec![9; len], *view);
    }
    assert_eq!(0, MAPPED.load(Ordering::Relaxed));
}
