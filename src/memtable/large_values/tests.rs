use super::*;

const MIB: usize = 1 << 20;

fn value(len: usize, fill: u8) -> Vec<u8> {
    vec![fill; len]
}

/// A pool of one test, built at run time and leaked for the `'static` borrow a
/// memtable's set takes.
fn pool() -> &'static BufferPool {
    alloc::boxed::Box::leak(alloc::boxed::Box::new(BufferPool::new()))
}

/// A buffer is the length rounded up to an eighth of its power of two, so it
/// wastes at most 12.5%, and an exact power of two takes no slack.
#[test]
fn buffer_size_rounds_to_an_eighth_of_the_power_of_two() {
    assert_eq!(buffer_size(64 * 1024 + 1), 72 * 1024);
    assert_eq!(buffer_size(1 << 20), 1 << 20);
    assert_eq!(buffer_size((1 << 20) + 1), (1 << 20) + (128 << 10));
    assert_eq!(buffer_size(4 << 20), 4 << 20);
    assert_eq!(buffer_size(5), 5);
}

/// A length whose rounding would pass `u32` keeps its exact size, as does an
/// empty one: every length a value can have has a buffer size.
#[test]
fn buffer_size_keeps_lengths_past_the_last_step_exact() {
    assert_eq!(buffer_size(0), 0);
    assert_eq!(buffer_size(u32::MAX), u32::MAX);
    let last_rounded = u32::MAX - (u32::MAX % (1 << 28));
    assert_eq!(buffer_size(last_rounded), last_rounded);
    assert_eq!(buffer_size(last_rounded + 1), last_rounded + 1);
}

/// The value reads back the bytes copied in, not the buffer's slack.
#[test]
fn copy_in_holds_the_bytes() {
    let values = LargeValues::with_pool(pool());
    let bytes: Vec<u8> = (0..(MIB + 3))
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let stored = values.copy_in(&bytes);
    assert_eq!(&*stored, &bytes[..]);
}

/// A dropped memtable's buffers no reader holds go to the pool, and the next
/// memtable's value of the same size lands in the same buffer.
#[test]
fn next_memtable_reuses_a_dropped_ones_buffer() {
    let pool = pool();
    let mut first = LargeValues::with_pool(pool);
    let at = first.copy_in(&value(MIB, 1)).as_ptr();
    first.set_had_values(true);
    drop(first);
    assert_eq!(pool.pooled_bytes(), MIB);

    let second = LargeValues::with_pool(pool);
    let reused = second.copy_in(&value(MIB, 2));
    assert_eq!(reused.as_ptr(), at);
    assert!(
        reused.iter().all(|&b| b == 2),
        "old bytes must be overwritten"
    );
    assert_eq!(pool.pooled_bytes(), 0);
}

/// A buffer of another size is not handed out for a value: a value takes only
/// a buffer of its own size.
#[test]
fn buffer_of_another_size_is_not_reused() {
    let pool = pool();
    let mut first = LargeValues::with_pool(pool);
    let at = first.copy_in(&value(MIB, 1)).as_ptr();
    first.set_had_values(true);
    drop(first);

    let second = LargeValues::with_pool(pool);
    let other = second.copy_in(&value(2 * MIB, 3));
    assert_ne!(other.as_ptr(), at);
    assert_eq!(pool.pooled_bytes(), MIB);
}

/// A value a reader still holds keeps its buffer out of the pool, readable
/// after the memtable is gone; the pool takes only the unviewed ones.
#[test]
fn viewed_buffer_stays_with_its_reader() {
    let pool = pool();
    let mut values = LargeValues::with_pool(pool);
    let held = values.copy_in(&value(MIB, 7));
    let dropped = values.copy_in(&value(MIB, 8));
    drop(dropped);
    values.set_had_values(true);
    drop(values);

    assert_eq!(
        pool.pooled_bytes(),
        MIB,
        "only the unviewed buffer is pooled"
    );
    assert!(held.iter().all(|&b| b == 7));
    assert_eq!(held.len(), MIB);
}

/// The pool keeps no more than the largest memtable's buffers: past that it
/// releases the buffers handed back longest ago.
#[test]
fn pool_keeps_at_most_the_largest_memtables_bytes() {
    let pool = pool();
    // One memtable fixes the bound at 2 MiB.
    let mut big = LargeValues::with_pool(pool);
    drop(big.copy_in(&value(MIB, 1)));
    drop(big.copy_in(&value(MIB, 1)));
    big.set_had_values(true);
    drop(big);
    assert_eq!(pool.pooled_bytes(), 2 * MIB);

    // A second memtable, live while the first's buffers are pooled, takes
    // them and two fresh 4 MiB ones; its drop raises the bound to 10 MiB.
    let mut next = LargeValues::with_pool(pool);
    for len in [MIB, MIB, 4 * MIB, 4 * MIB] {
        drop(next.copy_in(&value(len, 2)));
    }
    next.set_had_values(true);
    drop(next);
    assert_eq!(pool.pooled_bytes(), 10 * MIB);

    // A memtable of one 1 MiB value lowers the bound by an eighth, to
    // 8.75 MiB. It takes the second memtable's 1 MiB buffer handed back last
    // and returns it; the buffers of the second memtable go first, until the
    // pool fits: a 1 MiB one, then a 4 MiB one.
    let mut small = LargeValues::with_pool(pool);
    drop(small.copy_in(&value(MIB, 3)));
    small.set_had_values(true);
    drop(small);
    assert_eq!(pool.pooled_bytes(), 5 * MIB);
}

/// Once memtables take values of another size, the old size's buffers go
/// before the new ones: a pool full of buffers nobody takes would hand every
/// new memtable fresh memory.
#[test]
fn buffers_of_a_size_no_longer_taken_go_first() {
    let pool = pool();
    let mut ones = LargeValues::with_pool(pool);
    drop(ones.copy_in(&value(MIB, 1)));
    drop(ones.copy_in(&value(MIB, 1)));
    ones.set_had_values(true);
    drop(ones);

    let mut two = LargeValues::with_pool(pool);
    let at = two.copy_in(&value(2 * MIB, 2)).as_ptr();
    two.set_had_values(true);
    drop(two);
    assert_eq!(pool.pooled_bytes(), 2 * MIB);

    let next = LargeValues::with_pool(pool);
    assert_eq!(next.copy_in(&value(2 * MIB, 3)).as_ptr(), at);
}

/// Taking a size's last pooled buffer keeps the size's list, so the memtable
/// that hands the buffer back puts it in the same list instead of a new one.
#[test]
fn a_size_list_stays_when_its_last_buffer_is_taken() {
    let pool = pool();
    let mut first = LargeValues::with_pool(pool);
    drop(first.copy_in(&value(MIB, 1)));
    first.set_had_values(true);
    drop(first);

    let mut second = LargeValues::with_pool(pool);
    drop(second.copy_in(&value(MIB, 2)));
    let size = u32::try_from(MIB).unwrap();
    let list = |pool: &BufferPool| {
        pool.held
            .lock()
            .by_size
            .get(&size)
            .map(|list| (list.len(), core::ptr::from_ref(list)))
            .unwrap()
    };
    let (emptied_len, list_at) = list(pool);
    assert_eq!(emptied_len, 0);
    second.set_had_values(true);
    drop(second);

    assert_eq!(list(pool), (1, list_at));
}

/// An emptied list does not stop eviction: with the 1 MiB list empty, a
/// shrinking bound still evicts the 2 MiB buffer behind it.
#[test]
fn eviction_passes_over_an_empty_size_list() {
    let pool = pool();
    let mut first = LargeValues::with_pool(pool);
    drop(first.copy_in(&value(MIB, 1)));
    drop(first.copy_in(&value(2 * MIB, 1)));
    first.set_had_values(true);
    drop(first);
    assert_eq!(pool.pooled_bytes(), 3 * MIB);

    // A reader keeps the 1 MiB value past its memtable, so its buffer stays
    // out of the pool and the 1 MiB list is left empty.
    let mut reader_held = LargeValues::with_pool(pool);
    let held = reader_held.copy_in(&value(MIB, 2));
    reader_held.set_had_values(true);
    drop(reader_held);
    assert_eq!(pool.pooled_bytes(), 2 * MIB);

    // Memtables of small values lower the bound an eighth each, from
    // 2.625 MiB to below 2 MiB on the fourth.
    for _ in 0..4 {
        let mut small_values = LargeValues::with_pool(pool);
        small_values.set_had_values(true);
        drop(small_values);
    }
    assert_eq!(pool.pooled_bytes(), 0);
    assert!(held.iter().all(|&b| b == 2));
}

/// A buffer an unwind leaves on its way to an owner (a push that fails to
/// allocate, which unwinds without `std`) gives its reference back: the
/// reader's view is the region's only one afterwards.
#[test]
fn buffer_dropped_by_an_unwind_releases_its_reference() {
    let size = u32::try_from(MIB).unwrap();
    let buffer = Buffer::alloc(size);
    // SAFETY: the buffer holds a reference and its bytes are written before
    // the view exposes them.
    let view = unsafe {
        core::ptr::write_bytes(buffer.base, 5, MIB);
        ByteView::view_of_shared(buffer.base, 0, size, size)
    };
    let base = buffer.base;
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _owned = buffer;
        panic!("allocation failed");
    }));
    assert!(unwound.is_err());
    // SAFETY: the view holds a reference, and no new view can be taken.
    assert!(unsafe { ByteView::shared_heap_is_unique(base) });
    assert!(view.iter().all(|&b| b == 5));
}

/// A memtable dropped without values, as a tree's last one is, says nothing
/// of the size memtables reach and leaves the bound alone.
#[test]
fn memtable_without_values_keeps_the_bound() {
    let pool = pool();
    let mut big = LargeValues::with_pool(pool);
    drop(big.copy_in(&value(MIB, 1)));
    drop(big.copy_in(&value(MIB, 1)));
    big.set_had_values(true);
    drop(big);

    let mut empty = LargeValues::with_pool(pool);
    empty.set_had_values(false);
    drop(empty);
    assert_eq!(pool.pooled_bytes(), 2 * MIB);

    // Small values only: the bound comes down an eighth, a buffer goes.
    let mut small_values = LargeValues::with_pool(pool);
    small_values.set_had_values(true);
    drop(small_values);
    assert_eq!(pool.pooled_bytes(), MIB);
}
