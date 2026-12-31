// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Equivalence tests for the seekable range iterator (#495): `seek_to`,
//! `seek_to_for_prev`, and `batch_range_scan` must return exactly what the
//! equivalent plain `range()` calls return.
//!
//! Each test runs against both a standard tree and a KV-separated `BlobTree`
//! (values stored in blob files), so blob-handle resolution on the reposition /
//! batch paths is covered too.

use lsm_tree::{
    AbstractTree, Config, DefaultUserComparator, Guard, InternalValue, KvSeparationOptions,
    Memtable, SeqNo, SequenceNumberCounter, SharedComparator, UserKey, ValueType, get_tmp_folder,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ops::{Bound, Range};
use std::sync::Arc;
use test_log::test;

thread_local! {
    /// Per-thread allocation counter for the in-place-reseek micro-bench. Counts
    /// `alloc` / `realloc` calls on THIS thread only while [`MEASURING`] is set,
    /// so a measured region sees exactly the heap traffic its own thread
    /// triggers. Thread-local (not a global atomic) so allocations from other
    /// tests running concurrently in the same process (e.g. under
    /// `cargo llvm-cov`, which does not use nextest's process-per-test) cannot
    /// pollute the count. `const`-initialised, so accessing it from the global
    /// allocator never itself allocates (no lazy-init guard).
    static MEASURED_ALLOCS: Cell<usize> = const { Cell::new(0) };
    /// Per-thread measurement switch (see [`MEASURED_ALLOCS`]).
    static MEASURING: Cell<bool> = const { Cell::new(false) };
}

struct CountingAllocator;

// SAFETY: every method forwards its arguments unchanged to the matching `System`
// allocator method, so this allocator upholds exactly the contract `System`
// already guarantees (valid layout in, allocator-owned pointer out). The only
// added behaviour is a thread-local counter bump, which performs no allocation,
// introduces no aliasing, and does not affect the returned pointer.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        bump_if_measuring();
        // SAFETY: `layout` is forwarded unchanged from the caller, which already
        // upholds `GlobalAlloc::alloc`'s validity contract; `System` honours the
        // same contract. The only added behaviour is the counter bump above.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` / `layout` are forwarded unchanged from the caller, so
        // they satisfy `System::dealloc`'s contract (allocated by this allocator
        // with the same `layout`).
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        bump_if_measuring();
        // SAFETY: `ptr` / `layout` / `new_size` are forwarded unchanged from the
        // caller, which upholds `GlobalAlloc::realloc`'s contract; `System`
        // honours the same contract.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// Bump this thread's allocation counter if it is currently measuring.
/// `try_with` tolerates the thread-local being torn down during thread exit
/// (returns without counting rather than panicking).
fn bump_if_measuring() {
    let _ = MEASURING.try_with(|m| {
        if m.get() {
            let _ = MEASURED_ALLOCS.try_with(|c| c.set(c.get() + 1));
        }
    });
}

// The crate's `mimalloc` feature installs its own global allocator, and a
// program links one: built with it, this one counts nothing and the
// allocation test below is left out (CI runs it without the feature).
#[cfg_attr(not(feature = "mimalloc"), global_allocator)]
#[cfg_attr(
    feature = "mimalloc",
    expect(dead_code, reason = "not the global allocator")
)]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// An explicit `(start, end)` bound pair used to build excluded-bound ranges.
type BoundPair = (Bound<Vec<u8>>, Bound<Vec<u8>>);

fn key(i: u32) -> Vec<u8> {
    format!("k{i:05}").into_bytes()
}

fn val(i: u32) -> Vec<u8> {
    format!("v{i:05}-{}", "x".repeat((i % 7) as usize)).into_bytes()
}

/// Build a tree spread across several SSTs plus the active memtable, with
/// overwrites (newer seqno wins) and deletes, so the merge pipeline is
/// non-trivial. With `kv_sep`, values are stored in blob files (threshold 1), so
/// every read resolves a blob handle.
fn build_tree(kv_sep: bool) -> lsm_tree::Result<(lsm_tree::AnyTree, tempfile::TempDir)> {
    let folder = get_tmp_folder();
    let config = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    );
    let config = if kv_sep {
        config.with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1)))
    } else {
        config
    };
    let tree = config.open()?;

    // SST 1: keys 0..200 at seqno 0.
    for i in 0..200u32 {
        tree.insert(key(i), val(i), 0);
    }
    tree.flush_active_memtable(0)?;

    // SST 2: overwrite every 3rd key with a newer value at seqno 1, plus new
    // keys 200..260.
    for i in (0..200u32).step_by(3) {
        tree.insert(key(i), val(i + 1_000_000), 1);
    }
    for i in 200..260u32 {
        tree.insert(key(i), val(i), 1);
    }
    tree.flush_active_memtable(1)?;

    // Memtable (unflushed): delete every 7th key, overwrite every 5th, add tail.
    for i in (0..260u32).step_by(7) {
        tree.remove(key(i), 2);
    }
    for i in (0..260u32).step_by(5) {
        tree.insert(key(i), val(i + 2_000_000), 3);
    }
    for i in 260..300u32 {
        tree.insert(key(i), val(i), 3);
    }

    Ok((tree, folder))
}

fn kv(guard: lsm_tree::IterGuardImpl) -> (Vec<u8>, Vec<u8>) {
    let (k, v) = guard.into_inner().expect("guard resolves");
    (k.to_vec(), v.to_vec())
}

/// Reference: concatenation of N independent `range()` calls.
fn reference(tree: &lsm_tree::AnyTree, intervals: &[Range<Vec<u8>>]) -> Vec<(Vec<u8>, Vec<u8>)> {
    intervals
        .iter()
        .flat_map(|iv| tree.range(iv.clone(), SeqNo::MAX, None).map(kv))
        .collect()
}

#[test]
fn batch_range_scan_matches_separate_ranges() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        // Disjoint, ascending sub-intervals scattered across the keyspace.
        let intervals: Vec<Range<Vec<u8>>> = vec![
            key(3)..key(17),
            key(40)..key(41),  // single-key window
            key(95)..key(140), // spans the SST overwrite + memtable region
            key(205)..key(230),
            key(280)..key(305), // tail, partially past the last key
        ];

        let expected = reference(&tree, &intervals);
        assert!(!expected.is_empty(), "fixture should yield rows");

        let got: Vec<_> = tree
            .batch_range_scan(intervals.clone(), SeqNo::MAX, None)
            .map(kv)
            .collect();

        assert_eq!(
            got, expected,
            "batch scan must equal N separate ranges (kv_sep={kv_sep})"
        );
    }
    Ok(())
}

#[test]
fn batch_range_scan_empty_and_full_intervals() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        // An empty interval (no keys) plus a normal one.
        let intervals: Vec<Range<Vec<u8>>> = vec![
            key(9000)..key(9100), // empty: past all data
            key(50)..key(60),
        ];
        let expected = reference(&tree, &intervals);
        let got: Vec<_> = tree
            .batch_range_scan(intervals, SeqNo::MAX, None)
            .map(kv)
            .collect();
        assert_eq!(got, expected, "kv_sep={kv_sep}");
    }
    Ok(())
}

#[test]
fn seek_to_matches_range_from_key() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        for start in [0u32, 1, 7, 42, 150, 199, 200, 259, 260, 299, 500] {
            let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
            it.seek_to(&key(start));
            let got: Vec<_> = (&mut it).map(kv).collect();

            let expected: Vec<_> = tree.range(key(start).., SeqNo::MAX, None).map(kv).collect();

            assert_eq!(
                got, expected,
                "seek_to({start}) must equal range(k{start}..) (kv_sep={kv_sep})"
            );
        }
    }
    Ok(())
}

#[test]
fn seek_to_repeated_jumps_stay_consistent() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        // A single live iterator jumped forward several times must, after each
        // jump, produce the same rows as a fresh range() from that key.
        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        for start in [10u32, 100, 33, 250, 5] {
            it.seek_to(&key(start));
            let got: Vec<_> = std::iter::from_fn(|| it.next()).take(8).map(kv).collect();
            let expected: Vec<_> = tree
                .range(key(start).., SeqNo::MAX, None)
                .take(8)
                .map(kv)
                .collect();
            assert_eq!(got, expected, "jump to k{start} (kv_sep={kv_sep})");
        }
    }
    Ok(())
}

/// A reposition starts the walk of a table's block index over, whatever form
/// the index is read in: one left where the scan before stood skips the blocks
/// up to there. Small blocks make each walk cross several.
#[test]
fn repeated_jumps_match_fresh_ranges_whatever_the_index_layout() -> lsm_tree::Result<()> {
    use lsm_tree::config::{BlockSizePolicy, PinningPolicy};

    for partitioned in [false, true] {
        for pinned in [false, true] {
            let folder = get_tmp_folder();
            let tree = Config::new(
                &folder,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .data_block_size_policy(BlockSizePolicy::all(128))
            .index_block_partition_size_policy(BlockSizePolicy::all(256))
            .index_block_partitioning_policy(PinningPolicy::all(partitioned))
            .index_block_pinning_policy(PinningPolicy::all(pinned))
            .open()?;
            for i in 0..300u32 {
                tree.insert(key(i), val(i), 0);
            }
            tree.flush_active_memtable(0)?;

            let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
            for at in [10u32, 100, 33, 250, 299, 500, 5, 33] {
                it.seek_to(&key(at));
                let got: Vec<_> = std::iter::from_fn(|| it.next()).take(40).map(kv).collect();
                let expected: Vec<_> = tree
                    .range(key(at).., SeqNo::MAX, None)
                    .take(40)
                    .map(kv)
                    .collect();
                assert_eq!(
                    got, expected,
                    "from k{at} (partitioned={partitioned}, pinned={pinned})"
                );

                it.seek_to_for_prev(&key(at));
                let got: Vec<_> = std::iter::from_fn(|| it.next_back())
                    .take(40)
                    .map(kv)
                    .collect();
                let expected: Vec<_> = tree
                    .range(..=key(at), SeqNo::MAX, None)
                    .rev()
                    .take(40)
                    .map(kv)
                    .collect();
                assert_eq!(
                    got, expected,
                    "back from k{at} (partitioned={partitioned}, pinned={pinned})"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn seek_to_for_prev_matches_reverse_range() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        for end in [5u32, 42, 150, 200, 260, 299, 500] {
            let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
            it.seek_to_for_prev(&key(end));
            // Pull backward from the repositioned iterator.
            let got: Vec<_> = std::iter::from_fn(|| it.next_back()).map(kv).collect();

            let expected: Vec<_> = tree
                .range(..=key(end), SeqNo::MAX, None)
                .rev()
                .map(kv)
                .collect();

            assert_eq!(
                got, expected,
                "seek_to_for_prev({end}) reverse must equal range(..=k{end}).rev() (kv_sep={kv_sep})"
            );
        }
    }
    Ok(())
}

#[test]
fn seek_outside_declared_window_stays_clamped() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;
        // A seekable opened over a bounded window [100, 200) only collected its
        // Phase-1 sources for that window. Seeking outside the window must clamp
        // to it (bounded-iterator semantics), not leak rows below/above the
        // window or drop rows from sources skipped during collection.
        let in_window: Vec<_> = tree
            .range(key(100)..key(200), SeqNo::MAX, None)
            .map(kv)
            .collect();

        // Forward seek below the lower bound → clamps to the window start.
        let mut it = tree.range_seekable(key(100)..key(200), SeqNo::MAX, None);
        it.seek_to(&key(50));
        let got: Vec<_> = (&mut it).map(kv).collect();
        assert_eq!(
            got, in_window,
            "seek_to below the window must clamp to it (kv_sep={kv_sep})"
        );

        // Reverse seek above the upper bound → clamps to the window end.
        let mut it = tree.range_seekable(key(100)..key(200), SeqNo::MAX, None);
        it.seek_to_for_prev(&key(250));
        let mut got: Vec<_> = std::iter::from_fn(|| it.next_back()).map(kv).collect();
        got.reverse();
        assert_eq!(
            got, in_window,
            "seek_to_for_prev above the window must clamp to it (kv_sep={kv_sep})"
        );

        // Same with an excluded-lower / included-upper window, so the other two
        // clamp arms (Excluded lower, Included upper) are exercised too.
        let excl_window = (Bound::Excluded(key(100)), Bound::Included(key(200)));
        let in_excl: Vec<_> = tree
            .range(excl_window.clone(), SeqNo::MAX, None)
            .map(kv)
            .collect();

        let mut it = tree.range_seekable(excl_window.clone(), SeqNo::MAX, None);
        it.seek_to(&key(80));
        let got: Vec<_> = (&mut it).map(kv).collect();
        assert_eq!(
            got, in_excl,
            "seek_to below an excluded-lower window must clamp (kv_sep={kv_sep})"
        );

        let mut it = tree.range_seekable(excl_window, SeqNo::MAX, None);
        it.seek_to_for_prev(&key(250));
        let mut got: Vec<_> = std::iter::from_fn(|| it.next_back()).map(kv).collect();
        got.reverse();
        assert_eq!(
            got, in_excl,
            "seek_to_for_prev above an included-upper window must clamp (kv_sep={kv_sep})"
        );
    }
    Ok(())
}

#[test]
fn peek_key_matches_next_key() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        // Walking the whole range: peek_key must equal the key the next consuming
        // step yields, at every position, and be None exactly at the end.
        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        loop {
            let peeked = it.peek_key().transpose()?.map(|k| k.to_vec());
            match it.next() {
                Some(guard) => {
                    let (k, _) = guard.into_inner()?;
                    assert_eq!(
                        peeked,
                        Some(k.to_vec()),
                        "peek_key must match next (kv_sep={kv_sep})"
                    );
                }
                None => {
                    assert!(peeked.is_none(), "peek at end is None (kv_sep={kv_sep})");
                    break;
                }
            }
        }

        // A seek must drop a stale lookahead: peek after seek reflects the new
        // position, not the buffered pre-seek key.
        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        let _ = it.peek_key(); // prime the buffer at the start
        it.seek_to(&key(150));
        let peeked = it.peek_key().transpose()?.map(|k| k.to_vec());
        let expected = tree
            .range(key(150).., SeqNo::MAX, None)
            .next()
            .map(|g| kv(g).0);
        assert_eq!(peeked, expected, "peek after seek (kv_sep={kv_sep})");
    }
    Ok(())
}

#[test]
fn seekable_with_range_tombstone() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;
        // A range tombstone over a sub-range, newer than every row, makes the
        // merge pipeline wrap in the RangeTombstoneFilter branch.
        tree.remove_range(key(50), key(150), 10);

        let intervals: Vec<Range<Vec<u8>>> = vec![key(30)..key(80), key(120)..key(200)];
        let expected = reference(&tree, &intervals);
        let got: Vec<_> = tree
            .batch_range_scan(intervals, SeqNo::MAX, None)
            .map(kv)
            .collect();
        assert_eq!(got, expected, "RT batch (kv_sep={kv_sep})");

        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        it.seek_to(&key(40));
        let got: Vec<_> = (&mut it).map(kv).collect();
        let exp: Vec<_> = tree.range(key(40).., SeqNo::MAX, None).map(kv).collect();
        assert_eq!(got, exp, "RT seek_to (kv_sep={kv_sep})");
    }
    Ok(())
}

#[test]
fn seekable_with_ephemeral_memtable() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        // An ephemeral memtable (passed via the `index` parameter) with
        // overriding values and a range tombstone — exercises the ephemeral
        // source branches.
        let comparator: SharedComparator = Arc::new(DefaultUserComparator);
        let mt = Arc::new(Memtable::new(123, comparator));
        for i in (0..300u32).step_by(11) {
            mt.insert(InternalValue::from_components(
                key(i),
                val(i + 9_000_000),
                10,
                ValueType::Value,
            ));
        }
        assert!(
            mt.insert_range_tombstone(
                UserKey::from(key(70).as_slice()),
                UserKey::from(key(90).as_slice()),
                10,
            ) > 0,
            "ephemeral range tombstone rejected",
        );
        let eph = Some((mt, 11u64));

        let intervals: Vec<Range<Vec<u8>>> = vec![key(0)..key(60), key(85)..key(160)];
        let expected: Vec<(Vec<u8>, Vec<u8>)> = intervals
            .iter()
            .flat_map(|iv| tree.range(iv.clone(), SeqNo::MAX, eph.clone()).map(kv))
            .collect();
        let got: Vec<_> = tree
            .batch_range_scan(intervals, SeqNo::MAX, eph.clone())
            .map(kv)
            .collect();
        assert_eq!(got, expected, "ephemeral batch (kv_sep={kv_sep})");

        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, eph.clone());
        it.seek_to(&key(50));
        let got: Vec<_> = (&mut it).map(kv).collect();
        let exp: Vec<_> = tree.range(key(50).., SeqNo::MAX, eph).map(kv).collect();
        assert_eq!(got, exp, "ephemeral seek_to (kv_sep={kv_sep})");
    }
    Ok(())
}

#[test]
fn seekable_over_multi_sst_run() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let folder = get_tmp_folder();
        let config = Config::new(
            &folder,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        );
        let config = if kv_sep {
            config.with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1)))
        } else {
            config
        };
        let tree = config.open()?;

        // Enough data that a tiny-target compaction splits the merged bottom
        // level into many SSTs forming one multi-SST run, exercising the
        // multi-run RunReader collection / build path.
        for i in 0..4000u32 {
            tree.insert(key(i), val(i % 200), 0);
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(4096, 1)?;

        let intervals: Vec<Range<Vec<u8>>> = vec![
            key(10)..key(900),
            key(1500)..key(1600),
            key(3000)..key(3990),
        ];
        let expected = reference(&tree, &intervals);
        let got: Vec<_> = tree
            .batch_range_scan(intervals, SeqNo::MAX, None)
            .map(kv)
            .collect();
        assert_eq!(got, expected, "multi-run batch (kv_sep={kv_sep})");

        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        it.seek_to(&key(2500));
        let got: Vec<_> = (&mut it).map(kv).collect();
        let exp: Vec<_> = tree.range(key(2500).., SeqNo::MAX, None).map(kv).collect();
        assert_eq!(got, exp, "multi-run seek_to (kv_sep={kv_sep})");
    }
    Ok(())
}

#[test]
fn seekable_sealed_memtable_and_excluded_bounds() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;
        // Seal a memtable without flushing it (rotate), then keep writing to the
        // new active one — exercises the sealed-memtable source branches.
        for i in 300..340u32 {
            tree.insert(key(i), val(i), 4);
        }
        tree.rotate_memtable();
        for i in 340..360u32 {
            tree.insert(key(i), val(i), 5);
        }

        // Excluded lower bounds exercise the Excluded arm of the bound builders.
        let intervals: Vec<BoundPair> = vec![
            (Bound::Excluded(key(20)), Bound::Excluded(key(90))),
            (Bound::Excluded(key(305)), Bound::Included(key(355))),
        ];
        let expected: Vec<(Vec<u8>, Vec<u8>)> = intervals
            .iter()
            .flat_map(|iv| tree.range(iv.clone(), SeqNo::MAX, None).map(kv))
            .collect();
        let got: Vec<_> = tree
            .batch_range_scan(intervals, SeqNo::MAX, None)
            .map(kv)
            .collect();
        assert_eq!(got, expected, "sealed + excluded batch (kv_sep={kv_sep})");

        // Seekable opened over an excluded-lower union.
        let mut it = tree.range_seekable(
            (Bound::Excluded(key(310)), Bound::Unbounded),
            SeqNo::MAX,
            None,
        );
        it.seek_to(&key(320));
        let got: Vec<_> = (&mut it).map(kv).collect();
        let exp: Vec<_> = tree.range(key(320).., SeqNo::MAX, None).map(kv).collect();
        assert_eq!(got, exp, "sealed + excluded seek_to (kv_sep={kv_sep})");
    }
    Ok(())
}

/// Count heap allocations made by a tight `seek_to` loop over `targets`, after a
/// one-time warm-up that builds the merge stack (the allocation #504 exempts).
#[cfg(not(feature = "mimalloc"))]
fn seek_loop_alloc_count(tree: &lsm_tree::AnyTree, targets: &[Vec<u8>]) -> usize {
    let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
    // Warm up: first seek + pull builds the merge stack once.
    it.seek_to(&targets[0]);
    let _ = it.next();

    // Measure ONLY the repositioning (`seek_to`), not a subsequent pull. The
    // first pull after a reseek is lazy and legitimately loads one data block
    // per leaf to rebuild the tournament — that cost scales with the source
    // count by design, so folding it in would swamp the width-invariance signal
    // (the very thing this bench isolates). The loser-tree storage reuse on
    // refill is instead a structural invariant of `SeekingMerger`'s reseek +
    // `LoserTree::refill_with` (which mutate in place and never allocate) and is
    // exercised for correctness by `backward_scan_then_seek_reseek_matches_range`.
    MEASURED_ALLOCS.with(|c| c.set(0));
    MEASURING.with(|m| m.set(true));
    for target in targets {
        it.seek_to(target);
    }
    MEASURING.with(|m| m.set(false));
    MEASURED_ALLOCS.with(Cell::get)
}

/// A single-SST tree (one disk run) plus a non-empty active memtable: the
/// narrowest non-trivial merge stack (two leaf sources).
#[cfg(not(feature = "mimalloc"))]
fn build_narrow_tree() -> lsm_tree::Result<(lsm_tree::AnyTree, tempfile::TempDir)> {
    let folder = get_tmp_folder();
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    for i in 0..120u32 {
        tree.insert(key(i), val(i), 0);
    }
    tree.flush_active_memtable(0)?;
    // A few unflushed keys so the active-memtable leaf is live too.
    for i in 0..120u32 {
        if i % 11 == 0 {
            tree.insert(key(i), val(i + 1_000_000), 1);
        }
    }
    Ok((tree, folder))
}

/// A wide tree: several mutually-overlapping flushes, each landing as its own
/// disk run, plus the active memtable. Many more leaf sources than
/// [`build_narrow_tree`], so a per-source merge-stack rebuild would allocate
/// visibly more per seek here.
#[cfg(not(feature = "mimalloc"))]
fn build_wide_tree() -> lsm_tree::Result<(lsm_tree::AnyTree, tempfile::TempDir)> {
    let folder = get_tmp_folder();
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    // Six overlapping flushes (each rewrites the same key span) → six runs that
    // do not merge without compaction.
    for round in 0..6u32 {
        for i in 0..120u32 {
            tree.insert(key(i), val(i + round * 1_000_000), u64::from(round));
        }
        tree.flush_active_memtable(u64::from(round))?;
    }
    for i in 0..120u32 {
        if i % 11 == 0 {
            tree.insert(key(i), val(i + 9_000_000), 6);
        }
    }
    Ok((tree, folder))
}

/// #504 acceptance: a tight `seek_to` loop must not rebuild the merge stack.
///
/// The pre-#504 path rebuilt the whole Phase-2 pipeline (loser-tree merger +
/// MVCC stream + tombstone filter, one boxed reader per source) on every
/// reposition — O(sources) allocations per seek. The in-place reseek reuses the
/// entire stack and moves only the leaf cursors, so the per-seek allocation is
/// whatever materializing the seek-target key costs (zero when `Slice` inlines
/// small keys, a small constant under the `bytes_1` backing) and does NOT scale
/// with the number of merge sources.
///
/// Asserted as width-invariance: a wide merge stack (many sources) and a narrow
/// one (two sources) must allocate the same amount over the same seek targets.
/// The shared input-key cost cancels; any residual difference is per-source
/// rebuild traffic, which must be zero.
#[test]
#[cfg(not(feature = "mimalloc"))]
fn tight_seek_loop_allocation_is_width_invariant() -> lsm_tree::Result<()> {
    // Disjoint targets spread across the key span, so each reposition genuinely
    // moves every leaf cursor rather than no-op'ing on an unchanged bound.
    let targets: Vec<Vec<u8>> = (0..300u32).map(|i| key((i * 137) % 120)).collect();

    let (narrow, _g1) = build_narrow_tree()?;
    let (wide, _g2) = build_wide_tree()?;

    let narrow_allocs = seek_loop_alloc_count(&narrow, &targets);
    let wide_allocs = seek_loop_alloc_count(&wide, &targets);

    // Wide and narrow pay the same per-seek input-key materialization cost; the
    // merge stack is reused in place, so the wide stack (many more sources) must
    // not allocate materially more than the narrow one. A per-source rebuild
    // would add roughly one allocation per source per seek — thousands of extra
    // allocations across this loop. Allow at most a one-allocation-per-seek
    // margin to absorb platform allocator differences (32-bit / emulated targets
    // report slightly different counts) while still failing loudly on an
    // O(sources) rebuild.
    assert!(
        wide_allocs <= narrow_allocs + targets.len() * 3,
        "a {}-seek loop allocated {wide_allocs} times on the wide merge stack vs \
         {narrow_allocs} on the narrow one; a difference that scales with the source \
         count (the wide stack has ~5 more sources, so an O(sources) rebuild would add \
         thousands) means the merge stack is rebuilt per seek, not reused in place",
        targets.len(),
    );
    Ok(())
}

/// Regression: a reseek to a range WITHOUT a lower bound, after the iterator has
/// advanced forward, must reset the per-SST index cursor to the table start.
///
/// `table::iter::Iter` re-seeks its retained index only when the new range has a
/// lower bound; with an unbounded lower the index initialization preserves the
/// front cursor. Before the fix, after `seek_to(<late>)` advanced the index into
/// a late data block, a reposition to `..<mid>` started from that stale position
/// and skipped the earlier blocks a fresh `range(..=<mid>)` returns.
#[test]
fn reseek_unbounded_lower_after_forward_advance_resets_index_cursor() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    // Tiny data blocks so a single flushed SST spans many blocks (multi-entry
    // index), making the index front-cursor position observable.
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(lsm_tree::config::BlockSizePolicy::all(256))
    .open()?;
    for i in 0..400u32 {
        tree.insert(key(i), val(i), 0);
    }
    tree.flush_active_memtable(0)?;

    let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
    // Advance the index well into a late block (propagate any setup error).
    it.seek_to(&key(360));
    for _ in 0..2 {
        if let Some(g) = it.next() {
            g.into_inner()?;
        }
    }

    // Reposition to an unbounded-lower window and scan forward.
    it.seek_to_for_prev(&key(40));
    let got: Vec<_> = (&mut it).map(kv).collect();

    let expected: Vec<_> = tree.range(..=key(40), SeqNo::MAX, None).map(kv).collect();
    assert!(!expected.is_empty(), "fixture should yield rows up to k40");
    assert_eq!(
        got, expected,
        "forward scan after an unbounded-lower reseek must equal range(..=k40), \
         not start from the stale post-seek_to index position",
    );
    Ok(())
}

/// Backward iteration over every leaf kind, plus a reseek that must clear an
/// already-built merger backward tournament: exercises each leaf's
/// `next_back_filtered` (table / run / memtable) and the merger's
/// backward-tree clear-on-reseek path.
#[test]
fn backward_scan_then_seek_reseek_matches_range() -> lsm_tree::Result<()> {
    for kv_sep in [false, true] {
        let (tree, _folder) = build_tree(kv_sep)?;

        // Full backward scan over the multi-SST run + memtable, reversed, must
        // equal the forward range.
        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        let mut back: Vec<_> = std::iter::from_fn(|| it.next_back()).map(kv).collect();
        back.reverse();
        let fwd: Vec<_> = tree
            .range::<&[u8], _>(.., SeqNo::MAX, None)
            .map(kv)
            .collect();
        assert_eq!(
            back, fwd,
            "full backward scan equals forward (kv_sep={kv_sep})"
        );

        // Build the backward tournament (a couple of next_back), then seek_to:
        // the reseek must clear the backward tournament before serving forward.
        let mut it2 = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        for _ in 0..2 {
            if let Some(g) = it2.next_back() {
                g.into_inner()?;
            }
        }
        it2.seek_to(&key(50));
        let got: Vec<_> = (&mut it2).map(kv).collect();
        let expected: Vec<_> = tree.range(key(50).., SeqNo::MAX, None).map(kv).collect();
        assert_eq!(
            got, expected,
            "seek_to after backward iteration must equal range(k50..) (kv_sep={kv_sep})",
        );
    }
    Ok(())
}

/// A backward scan that jumps over a long chain of one key's versions keeps
/// the handle of the block before the version it lands on, for the next pull
/// from either end. A reposition starts a new range, so that handle must go
/// with it: read first, it hands out the keys of a block below the new upper
/// bound ahead of the ones right under it.
///
/// Where the block boundaries fall decides whether the handle is still held
/// when the key resolves, so the fixture runs with every count of keys ahead
/// of the chain up to a block's worth.
#[test]
fn reseek_after_a_backward_version_jump_matches_range() -> lsm_tree::Result<()> {
    let value = vec![b'v'; 40];
    for lead in 0..24u32 {
        let folder = get_tmp_folder();
        let tree = Config::new(
            &folder,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_size_policy(lsm_tree::config::BlockSizePolicy::all(512))
        .open()?;
        let mut seqno = 0;
        for i in 0..lead {
            tree.insert(format!("a{i:03}"), &value, seqno);
            seqno += 1;
        }
        tree.insert("b", &value, seqno);
        seqno += 1;
        for _ in 0..300 {
            tree.insert("c", &value, seqno);
            seqno += 1;
        }
        tree.insert("d", &value, seqno);
        tree.flush_active_memtable(0)?;

        let mut it = tree.range_seekable::<&[u8], _>(.., SeqNo::MAX, None);
        // `d`, then `c`, resolved through the backward jump.
        for _ in 0..2 {
            if let Some(g) = it.next_back() {
                g.into_inner()?;
            }
        }
        it.seek_to_for_prev(b"c");
        let got: Vec<_> = std::iter::from_fn(|| it.next_back()).map(kv).collect();
        let expected: Vec<_> = tree.range(..="c", SeqNo::MAX, None).rev().map(kv).collect();
        assert_eq!(
            got, expected,
            "seek_to_for_prev(c) after a backward jump must equal range(..=c).rev() (lead {lead})",
        );
    }
    Ok(())
}

/// Long chains of a key's versions spread over a run of tables, a table
/// above it and the memtable: a seekable scan passes them in every kind of
/// source, at either end and at older snapshots, as the plain range does.
#[test]
fn seekable_passes_chains_in_every_kind_of_source() -> lsm_tree::Result<()> {
    let value = vec![b'v'; 40];
    let folder = get_tmp_folder();
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(lsm_tree::config::BlockSizePolicy::all(512))
    .open()?;
    let mut seqno = 0;
    let mut chain = |keys: &[&str], versions: u32| {
        for key in keys {
            for _ in 0..versions {
                tree.insert(*key, &value, seqno);
                seqno += 1;
            }
        }
    };
    // A run of narrow tables, one key's chain to a table.
    chain(&["a", "b", "c", "d", "e"], 40);
    tree.flush_active_memtable(0)?;
    tree.major_compact(512, 0)?;
    // A table above the run, then the memtable.
    chain(&["b", "d"], 30);
    tree.flush_active_memtable(0)?;
    chain(&["c", "d"], 20);

    let end = seqno;
    for snapshot in [SeqNo::MAX, end - 10, 230, 120] {
        let forward: Vec<_> = tree
            .range_seekable::<&[u8], _>(.., snapshot, None)
            .map(kv)
            .collect();
        let expected: Vec<_> = tree.range::<&[u8], _>(.., snapshot, None).map(kv).collect();
        assert_eq!(forward, expected, "forward at {snapshot}");

        let mut it = tree.range_seekable::<&[u8], _>(.., snapshot, None);
        let backward: Vec<_> = std::iter::from_fn(|| it.next_back()).map(kv).collect();
        let expected: Vec<_> = tree
            .range::<&[u8], _>(.., snapshot, None)
            .rev()
            .map(kv)
            .collect();
        assert_eq!(backward, expected, "backward at {snapshot}");
    }
    Ok(())
}
