// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What `has_changed_in_range` holds does not grow with the records it passes
//! over. Alone in its binary: the allocator counts for the whole process.

// The crate's `mimalloc` feature installs its own global allocator, and a
// program links one: built with it, there is nothing here (CI runs it without).
#![cfg(not(feature = "mimalloc"))]

use lsm_tree::{
    AbstractTree, AnyTree, Cache, ChangeVerdict, Config, SequenceNumberCounter, get_tmp_folder,
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call is passed on to the system allocator as it came.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Relaxed) + layout.size();
        PEAK.fetch_max(held, Relaxed);
        // SAFETY: the caller's contract is the system allocator's.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Relaxed);
        // SAFETY: `ptr` came from `alloc` above with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The most a query passing over `records` entries and as many range
/// tombstones held above what was held before it.
fn peak_of_query(records: u64, flushed: bool) -> lsm_tree::Result<usize> {
    let folder = get_tmp_folder();
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    // Blocks read must not stay held by the cache.
    .use_cache(Arc::new(Cache::with_capacity_bytes(0)))
    .open()?;
    let AnyTree::Standard(tree) = tree else {
        panic!("expected Standard tree");
    };
    for n in 0..records {
        tree.insert(format!("key-{n:08}"), "value", 5);
        if !flushed {
            // A table keeps its tombstones in memory whoever asks.
            tree.remove_range(format!("key-{n:08}"), format!("key-{n:08}x"), 5);
        }
    }
    if flushed {
        tree.flush_active_memtable(0)?;
    }

    let mut met = 0_u64;
    let before = HELD.load(Relaxed);
    PEAK.store(before, Relaxed);
    let changed = tree.has_changed_in_range::<&str, _, _>(.., 5, 6, |_| {
        met += 1;
        Ok(ChangeVerdict::Skip)
    })?;
    let peak = PEAK.load(Relaxed) - before;
    assert!(!changed);
    assert_eq!(met, if flushed { records } else { 2 * records });
    Ok(peak)
}

/// Twenty times the records, the same memory. Collecting the records, or the
/// tombstones of a memtable, would multiply it.
#[test]
fn memory_held_does_not_grow_with_records_passed_over() -> lsm_tree::Result<()> {
    for flushed in [false, true] {
        let few = peak_of_query(1_000, flushed)?;
        let many = peak_of_query(20_000, flushed)?;
        assert!(
            many <= few + 16 * 1_024,
            "flushed {flushed}: {few} bytes for 1000 records, {many} for 20000",
        );
    }
    Ok(())
}
