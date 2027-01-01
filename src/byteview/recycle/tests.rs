// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::super::ByteView;
use super::super::byteview::INLINE_SIZE;
use super::kept::{CLASSES, GRAIN, Pool, class_bytes};
use super::*;
use std::vec::Vec;

/// What the process keeps in the tests that do not set it.
const LIMIT: usize = DEFAULT_READ_BUFFER_SIZE;

/// A pool that may keep `room` bytes.
fn pool_with(room: usize) -> Pool {
    let mut pool = Pool::new();
    pool.room = room;
    pool
}

/// The class of the memory of a value of `len` bytes.
fn class_for(len: usize) -> usize {
    class_of(HEADER + len).unwrap().0
}

/// Memory for a value of `len` bytes, put into `pool`.
fn put(pool: &mut Pool, len: usize) -> *mut u8 {
    let (class, capacity) = class_of(HEADER + len).unwrap();
    let memory = unsafe { alloc(layout(capacity)) };
    unsafe { pool.put(memory, class) };
    memory
}

/// Frees what `pool` holds.
fn drain(pool: &mut Pool) {
    while !pool.oldest.is_null() {
        let kept = pool.oldest;
        let class = unsafe { (*kept).class };
        unsafe {
            pool.unlink(kept);
            dealloc(kept.cast(), layout(HEADER + class_bytes(class)));
        }
    }
    assert_empty(pool);
}

/// Nothing is left in `pool`, nor in any of its lists.
fn assert_empty(pool: &Pool) {
    assert_eq!(0, pool.bytes);
    assert!(pool.oldest.is_null() && pool.newest.is_null());
    assert!(pool.classes.iter().all(|class| class.is_null()));
}

/// Every value kept fits its class with at most a sixteenth to spare, one of a
/// round size with nothing, and a class names one size: memory of a class
/// serves any request of it.
#[test]
fn a_class_holds_its_values_with_at_most_a_sixteenth_to_spare() {
    let of_value = |len: usize| class_of(HEADER + len);
    let mut len = MIN;
    while len <= LARGEST {
        for len in [len - 1, len, len + 1] {
            let Some((class, capacity)) = of_value(len) else {
                assert!(!(MIN..=LARGEST).contains(&len));
                continue;
            };
            assert!(class < CLASSES);
            let room = class_bytes(class);
            assert_eq!(capacity, HEADER + room, "of {len}");
            assert!(len <= room && room - len < len / 16 + 1);
        }
        len += len / 37 + 1;
    }
    for doubling in MIN.ilog2()..=LARGEST.ilog2() {
        assert_eq!(1 << doubling, class_bytes(class_for(1 << doubling)));
    }
    assert_eq!(None, of_value(MIN - 1));
    assert_eq!(Some((0, HEADER + MIN)), of_value(MIN));
    assert_eq!(Some((CLASSES - 1, HEADER + LARGEST)), of_value(LARGEST));
    assert_eq!(None, of_value(LARGEST + 1));
}

/// Memory comes back to a request of its own class only, the last given first.
#[test]
fn a_pool_gives_memory_of_the_class_asked_for_latest_first() {
    let mut pool = Pool::new();
    let first = put(&mut pool, 16 << 10);
    let other = put(&mut pool, 64 << 10);
    let last = put(&mut pool, 16 << 10);
    let class = class_for(16 << 10);
    assert_eq!(None, pool.take(class_for(32 << 10)));
    let taken = [pool.take(class), pool.take(class), pool.take(class)];
    assert_eq!([Some(last), Some(first), None], taken);
    assert_eq!(64 << 10, pool.bytes);
    assert_eq!(other, pool.oldest.cast());
    for memory in taken.into_iter().flatten() {
        unsafe { dealloc(memory, layout(HEADER + (16 << 10))) };
    }
    drain(&mut pool);
}

/// Over its room the pool lets go of what earlier batches left, the longest
/// kept first, whatever its size, and of no more than it must: a size no longer read does not hold the
/// room for good.
#[test]
fn a_pool_over_its_room_lets_go_of_what_it_kept_longest() {
    let mut pool = pool_with(16 << 20);
    let oldest = put(&mut pool, 4 << 20);
    let kept = put(&mut pool, 4 << 20);
    put(&mut pool, 8 << 20);
    assert!(pool.trim().is_null(), "full, not over");
    let absent = class_for(16 << 10);
    assert_eq!(None, pool.take(absent), "the next batch asks for memory");
    put(&mut pool, 16 << 10);
    let out = pool.trim();
    assert_eq!(oldest, out.cast());
    assert_eq!((12 << 20) + (16 << 10), pool.bytes, "one was enough");
    assert_eq!(kept, pool.oldest.cast());
    assert!(pool.trim().is_null());
    unsafe { free_all(out) };
    drain(&mut pool);
}

/// Of a batch larger than its room the pool keeps the values given back first,
/// however far past the room the batch goes, and the next batch reads into
/// them again. A value given back later lies higher in the allocator's heap,
/// and kept there holds all the free memory below it from going back to the
/// system: after 100 values of 4 MiB that was 415 MiB.
#[test]
fn a_pool_keeps_the_start_of_a_batch_larger_than_its_room() {
    const SIZE: usize = 64 << 10;
    let class = class_for(SIZE);
    let mut pool = pool_with(4 * SIZE);
    let mut start: Vec<*mut u8> = Vec::new();
    for batch in [5, 7, 8, 11] {
        // The values of a batch, the ones out of the pool first.
        let taken: Vec<_> = core::iter::from_fn(|| pool.take(class)).collect();
        assert_eq!(start.len(), taken.len());
        assert!(taken.iter().all(|memory| start.contains(memory)));
        start = taken;
        for &memory in &start {
            unsafe { pool.put(memory, class) };
            assert!(pool.trim().is_null());
        }
        for _ in start.len()..batch {
            let memory = put(&mut pool, SIZE);
            let out = pool.trim();
            if out.is_null() {
                start.push(memory);
            }
            unsafe { free_all(out) };
        }
        assert_eq!(4, start.len(), "of a batch of {batch}");
        assert_eq!(4 * SIZE, pool.bytes);
    }
    drain(&mut pool);
}

/// It is the start of a large batch that is kept whatever the order its values
/// are let go of in. Those let go of first, when that is from the end, lie at
/// the top of the allocator's heap, and kept they held 415 MiB after 100 values
/// of 4 MiB.
#[test]
fn the_start_of_a_large_batch_is_kept_when_it_is_let_go_of_from_its_end() {
    const LEN: usize = (1 << 20) - 64;
    let read = |values: usize| -> Vec<_> {
        (0..values)
            .map(|_| unsafe { ByteView::with_size_recycled(LEN) })
            .collect()
    };
    for _ in 0..3 {
        let batch = read(3 * (LIMIT >> 20));
        let start: Vec<_> = batch
            .iter()
            .take(LIMIT >> 20)
            .map(|view| view.as_ptr())
            .collect();
        batch.into_iter().rev().for_each(drop);
        let (bytes, room) = kept::sums();
        assert_eq!(LIMIT, bytes);
        assert_eq!(LIMIT, room);
        let next = read(LIMIT >> 20);
        assert!(next.iter().all(|view| start.contains(&view.as_ptr())));
    }
}

/// Values of a round size that add up to the read buffer fit it: each was held
/// to be a sixteenth larger once its reference count was added, so the last of
/// a batch of 1000 values of 16 KiB were read into new memory every time.
#[test]
fn a_batch_of_round_values_as_large_as_the_read_buffer_is_kept_whole() {
    const LEN: usize = 16 << 10;
    let read = || -> Vec<_> {
        (0..LIMIT / LEN)
            .map(|_| unsafe { ByteView::with_size_recycled(LEN) })
            .collect()
    };
    let at = |views: &[ByteView]| -> Vec<usize> {
        views.iter().map(|view| view.as_ptr().addr()).collect()
    };
    let first = read();
    let first_at = at(&first);
    drop(first);
    assert_eq!(LIMIT, kept::sums().0);
    assert!(at(&read()).iter().all(|at| first_at.contains(at)));
}

/// What earlier batches left makes room for the start of a batch larger than
/// the room: a size no longer read does not hold it.
#[test]
fn the_start_of_a_large_batch_takes_the_room_of_what_earlier_ones_left() {
    const SIZE: usize = 64 << 10;
    let (class, old) = (class_for(SIZE), class_for(32 << 10));
    let mut pool = pool_with(4 * SIZE);
    for _ in 0..8 {
        put(&mut pool, 32 << 10);
        assert!(pool.trim().is_null());
    }
    assert_eq!(None, pool.take(class));
    let first = put(&mut pool, SIZE);
    unsafe { free_all(pool.trim()) };
    for _ in 1..7 {
        put(&mut pool, SIZE);
        unsafe { free_all(pool.trim()) };
    }
    assert!(pool.classes[old].is_null());
    assert_eq!(first, pool.oldest.cast());
    assert_eq!(4 * SIZE, pool.bytes);
    drain(&mut pool);
}

/// All shards together keep no more than the limit, whatever is given back to
/// them, and a thread that starts reading once another has filled it and gone
/// gets that one's room: the memory it reads into comes back to it.
#[test]
fn an_idle_threads_room_goes_to_the_threads_that_read() {
    const LEN: usize = 60 << 10;
    let read_and_drop = |values: usize| {
        let views: Vec<_> = (0..values)
            .map(|_| unsafe { ByteView::with_size_recycled(LEN) })
            .collect();
        views.iter().map(|view| view.as_ptr().addr()).collect()
    };
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let each = class_bytes(class_for(LEN));
                let _: Vec<usize> = read_and_drop(LIMIT / each);
            })
            .join()
            .unwrap();
    });
    let (bytes, room) = kept::sums();
    assert!(bytes > LIMIT - 2 * GRAIN, "filled: {bytes}");
    assert!(bytes <= room && room <= LIMIT);

    let mut last: Vec<usize> = Vec::new();
    let mut reused = 0;
    // Each shard is asked in turn, so its room comes within a round of asks
    // for every grain of it.
    for _ in 0..2 * SHARDS {
        let now: Vec<usize> = read_and_drop(40);
        reused = now.iter().filter(|&at| last.contains(at)).count();
        last = now;
        let (bytes, room) = kept::sums();
        assert!(bytes <= room && room <= LIMIT, "{bytes} in {room}");
    }
    assert_eq!(40, reused, "a batch reads into the memory of the last");
}

/// The process keeps as much as it is set to, from the moment it is: more of a
/// batch that did not fit, at once no more than a smaller size, whichever
/// thread's memory is over it, and nothing at zero.
#[test]
fn the_read_buffer_keeps_what_it_is_set_to_keep() {
    const LEN: usize = (1 << 20) - 64;
    let batch = |values: usize| -> Vec<usize> {
        let views: Vec<_> = (0..values)
            .map(|_| unsafe { ByteView::with_size_recycled(LEN) })
            .collect();
        views.iter().map(|view| view.as_ptr().addr()).collect()
    };
    let within = |limit: usize| {
        assert_eq!(limit, read_buffer_size());
        let (bytes, room) = kept::sums();
        assert!(
            bytes <= room && room <= limit,
            "{bytes} in {room} of {limit}"
        );
        bytes
    };
    assert_eq!(DEFAULT_READ_BUFFER_SIZE, read_buffer_size());

    set_read_buffer_size(48 << 20);
    let first = batch(40);
    assert_eq!(40 << 20, within(48 << 20));
    assert!(batch(40).iter().all(|at| first.contains(at)), "kept whole");

    // Another thread's shard gives up its room as well as this one's.
    set_read_buffer_size(64 << 20);
    std::thread::spawn(move || batch(20)).join().unwrap();
    assert_eq!(60 << 20, within(64 << 20));
    set_read_buffer_size(5 << 20);
    assert!(within(5 << 20) <= 5 << 20);

    set_read_buffer_size(0);
    assert_eq!(0, within(0));
    batch(3);
    assert_eq!(0, within(0));

    set_read_buffer_size(usize::MAX);
    batch(40);
    let (bytes, _) = kept::sums();
    assert_eq!(40 << 20, bytes, "as much as there is to keep");
    set_read_buffer_size(4 << 20);
    batch(40);
    assert_eq!(4 << 20, within(4 << 20));
}

/// A value larger than the whole read buffer is not kept, and once it is let go
/// of, on whichever thread, the memory of later values is again: it counted
/// into its batch for good, and its shard kept nothing any more.
#[test]
fn values_are_kept_again_after_one_larger_than_the_read_buffer() {
    const LEN: usize = 16 << 10;
    let read = |len: usize| unsafe { ByteView::with_size_recycled(len) };
    set_read_buffer_size(64 << 10);

    drop(read(128 << 10));
    assert_eq!(0, kept::sums().0, "larger than all that may be kept");
    drop(read(LEN));
    assert_eq!(LEN, kept::sums().0);

    // While it is held, what is read after it lies above it in the heap.
    set_read_buffer_size(0);
    set_read_buffer_size(64 << 10);
    let large = read(128 << 10);
    drop(read(LEN));
    assert_eq!(0, kept::sums().0, "past the start of what is held");
    std::thread::spawn(move || drop(large)).join().unwrap();
    drop(read(LEN));
    assert_eq!(LEN, kept::sums().0);
}

/// Sizes set while threads read leave the sums right: what is kept stays within
/// the last of them, and none of it is lost to later batches.
#[test]
fn a_read_buffer_set_while_threads_read_ends_at_its_last_size() {
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..300 {
                    let views: Vec<_> = (0..12)
                        .map(|_| unsafe { ByteView::with_size_recycled(300_000) })
                        .collect();
                    drop(views);
                }
            });
        }
        for round in 0..200 {
            set_read_buffer_size([32 << 20, 0, 1 << 20, 7 << 20][round % 4]);
        }
        set_read_buffer_size(2 << 20);
    });
    let (bytes, room) = kept::sums();
    assert!(bytes <= room && room <= 2 << 20, "{bytes} in {room}");
    // Room is taken by who gives back, every byte of it still there to take.
    set_read_buffer_size(3 << 20);
    let views: Vec<_> = (0..12)
        .map(|_| unsafe { ByteView::with_size_recycled(1 << 19) })
        .collect();
    drop(views);
    assert_eq!(3 << 20, kept::sums().1);
}

/// Memory freed on another thread goes back to the thread that read into it,
/// which reads into it again.
#[test]
fn memory_freed_elsewhere_goes_back_to_the_thread_it_was_taken_by() {
    const LEN: usize = 555_555;
    let view = unsafe { ByteView::with_size_recycled(LEN) };
    let at = view.as_ptr().addr();
    std::thread::spawn(move || {
        drop(view);
        let other = unsafe { ByteView::with_size_recycled(LEN) };
        assert_ne!(at, other.as_ptr().addr(), "not this thread's");
    })
    .join()
    .unwrap();
    let again = unsafe { ByteView::with_size_recycled(LEN) };
    assert_eq!(at, again.as_ptr().addr());
}

/// Taking memory out of the middle of both lists leaves the rest linked.
#[test]
fn a_pool_stays_whole_whatever_is_taken_out_of_it() {
    let mut pool = Pool::new();
    let memory: Vec<_> = (0..5).map(|_| put(&mut pool, 5_000)).collect();
    let each = class_bytes(class_for(5_000));
    for at in [2, 0, 4] {
        unsafe {
            pool.unlink(memory[at].cast());
            dealloc(memory[at], layout(HEADER + each));
        }
    }
    assert_eq!(2 * each, pool.bytes);
    assert_eq!(memory[1], pool.oldest.cast());
    assert_eq!(memory[3], pool.newest.cast());
    drain(&mut pool);
}

/// A recycled view counts its references as any other, and its memory goes
/// back with the last of them, a part of it no less than the whole.
#[test]
fn a_recycled_view_gives_its_memory_back_with_its_last_reference() {
    // A size no other test asks for: the pool is the process's.
    const LEN: usize = 777_777;
    let mut view = unsafe { ByteView::with_size_recycled(LEN) };
    view.get_mut().unwrap().fill(7);
    let at = view.as_ptr();
    assert!(view.is_recycled() && view.is_unique());
    assert_eq!(1, view.ref_count());
    let (_, size) = view.heap_allocation().unwrap();
    assert!(size > LEN && size < LEN + LEN / 16 + 16);

    let part = view.slice(100..200);
    assert_eq!(2, view.ref_count());
    assert!(!view.is_unique() && view.get_mut().is_none());
    drop(view);
    let meanwhile = unsafe { ByteView::with_size_recycled(LEN) };
    assert_ne!(at, meanwhile.as_ptr(), "the part still holds it");
    assert_eq!([7; 100], *part);
    drop(part);

    let again = unsafe { ByteView::with_size_recycled(LEN) };
    assert_eq!(at, again.as_ptr());
}

/// Views too small or too large to keep, and inline ones, work as others do.
#[test]
fn a_view_outside_the_sizes_kept_is_freed() {
    for len in [0, INLINE_SIZE, INLINE_SIZE + 1, 1_000, LARGEST + 1] {
        let mut view = unsafe { ByteView::with_size_recycled(len) };
        view.get_mut().unwrap().fill(3);
        assert_eq!(len, view.len());
        assert_eq!(len > INLINE_SIZE, view.is_recycled());
        assert!(view.clone().iter().all(|&byte| byte == 3));
        assert!(view.is_unique());
    }
}

/// Memory given and taken by several threads at once is never handed to two.
#[test]
fn recycled_memory_has_one_owner_across_threads() {
    std::thread::scope(|scope| {
        for mark in 1..=4u8 {
            scope.spawn(move || {
                for _ in 0..200 {
                    let views: Vec<_> = (0..8)
                        .map(|_| {
                            let mut view = unsafe { ByteView::with_size_recycled(9_000) };
                            view.get_mut().unwrap().fill(mark);
                            view
                        })
                        .collect();
                    std::thread::yield_now();
                    assert!(views.iter().all(|v| v.iter().all(|&b| b == mark)));
                }
            });
        }
    });
}
