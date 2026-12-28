// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What range tombstones cost a read, by how many there are and how many merge
//! operands each key holds.
//!
//! One flushed table of `KEYS` keys, each a base and its operands, and narrow
//! tombstones between the keys, which delete nothing, so every row reaches the
//! reader and every operand is checked against them. The tombstones come
//! `older` than the data or `newer`, the case that cannot be told by seqno.
//! `operands none` has no merge operator at all: the ordinary scan, which takes
//! the path of a lone table where one with an operator cannot.
//! - `first_row`: a scan built and read to its first row, its setup;
//! - `forward` and `reverse`: whole scans, in ns per row;
//! - `get`: every point read timed alone.
//!
//! A whole scan is one timing sample and `get` one per read. Timings are printed
//! directly, as the median over `RT_MERGE_SAMPLES` passes (default 5), with P99
//! and P999 where there are enough samples to tell them from the maximum, and
//! after them what a whole forward scan allocates: how many times, and its peak
//! in bytes above where it began.
//!
//! With the `columnar` feature, a columnar scan of the same rows as well, in
//! one table or cut into disjoint ones, each a group the scan reads on its
//! own, under tombstones of the first table that each lie in one group
//! (`narrow`) or reach from the first to the last (`reaching`), or that lie in
//! the table of the rows around them (`own`). Their keys are too long to be
//! stored inline, as real ones are.
//! `RT_MERGE_ONLY=columnar` runs these alone.
//!
//! And point reads over many tables that each hold tombstones across the whole
//! key space, none of them over a key read, by where the rows lie: written
//! after every tombstone, in the memtable (`memtable`) or in a table (`table`),
//! or the bases written before them all and the operands after (`split`), where
//! no table can be left out. `RT_MERGE_ONLY=tables` runs these alone.

use lsm_tree::{
    AbstractTree, AnyTree, Config, Guard, MergeOperator, SeqNo, SequenceNumberCounter, UserValue,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

struct Counting;

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: forwards to `System` as it is called, and only counts on the side.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        let live = LIVE.fetch_add(layout.size(), Relaxed) + layout.size();
        PEAK.fetch_max(live, Relaxed);
        // SAFETY: the caller's layout, passed on.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        // SAFETY: `ptr` came from `alloc` with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

// A program links one global allocator, and the crate's `mimalloc` feature
// installs its own: built with it, this one counts nothing.
#[cfg_attr(not(feature = "mimalloc"), global_allocator)]
#[cfg_attr(
    feature = "mimalloc",
    expect(dead_code, reason = "not the global allocator")
)]
static ALLOCATOR: Counting = Counting;

const KEYS: u32 = 20_000;
const GETS: u32 = 2_000;
const DEFAULT_SAMPLES: usize = 5;

struct Concat;

impl MergeOperator for Concat {
    fn merge(
        &self,
        _key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<UserValue> {
        let len = base_value.map_or(0, <[u8]>::len) + operands.len();
        Ok(vec![0_u8; len].into())
    }
}

/// Key `i`, leaving the odd keys to the tombstones.
fn key(i: u32) -> [u8; 4] {
    (i * 2).to_be_bytes()
}

/// A tree of `KEYS` keys of `operands` operands each and `tombstones` range
/// tombstones between them, and the seqno reading all of it. `None` operands
/// leaves the merge operator out.
fn fill(
    folder: &tempfile::TempDir,
    tombstones: u32,
    operands: Option<u32>,
    newer: bool,
) -> lsm_tree::Result<(AnyTree, SeqNo)> {
    let tree = Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(operands.map(|_| Arc::new(Concat) as Arc<dyn MergeOperator>))
    .open()?;

    let mut seqno = 1;
    let delete = |seqno: &mut SeqNo| {
        for i in 0..tombstones {
            let at = (u64::from(i) * u64::from(KEYS) / u64::from(tombstones)) as u32 * 2 + 1;
            tree.remove_range(
                at.to_be_bytes().to_vec(),
                (at + 1).to_be_bytes().to_vec(),
                *seqno,
            );
            *seqno += 1;
        }
    };
    if !newer {
        delete(&mut seqno);
    }
    for i in 0..KEYS {
        tree.insert(key(i), [0_u8; 8], seqno);
        seqno += 1;
        for _ in 0..operands.unwrap_or(0) {
            tree.merge(key(i), [1_u8; 8], seqno);
            seqno += 1;
        }
    }
    if newer {
        delete(&mut seqno);
    }
    tree.flush_active_memtable(0)?;
    Ok((tree, seqno))
}

/// Median of `samples`, with P99 and P999 only where there are enough samples
/// to tell them from the maximum.
fn percentiles(mut samples: Vec<f64>) -> String {
    samples.sort_by(f64::total_cmp);
    let mut parts = vec![format!("{:.0}", samples[samples.len() / 2])];
    for (label, per_mille) in [("p99", 990), ("p999", 999)] {
        let index = samples.len() * per_mille / 1_000;
        if index + 1 < samples.len() {
            parts.push(format!("{label} {:.0}", samples[index]));
        }
    }
    parts.join(" ")
}

/// `passes` runs of `pass`, each one sample in ns per `per`.
fn timed(
    passes: usize,
    per: u32,
    mut pass: impl FnMut() -> lsm_tree::Result<()>,
) -> lsm_tree::Result<String> {
    let mut samples = Vec::with_capacity(passes);
    for _ in 0..passes {
        let start = Instant::now();
        pass()?;
        samples.push(start.elapsed().as_nanos() as f64 / f64::from(per));
    }
    Ok(percentiles(samples))
}

/// Where the tombstones of [`columnar_scans`] lie.
#[cfg(feature = "columnar")]
#[derive(Clone, Copy, PartialEq)]
enum Spread {
    /// In the first table, narrow, spread between the keys of all tables.
    Narrow,
    /// In the first table, each over the keys of all tables.
    Reaching,
    /// Narrow, each in the table of the rows around it.
    Own,
}

/// Columnar scans to their first batch and whole, over `tables` disjoint
/// tables under `tombstones` tombstones.
#[cfg(feature = "columnar")]
fn columnar_scans(
    passes: usize,
    tables: u32,
    tombstones: u32,
    spread: Spread,
) -> lsm_tree::Result<()> {
    use lsm_tree::table::columnar::COL_USER_KEY;

    /// Key `at` behind a prefix that keeps it out of the inline form.
    fn long_key(at: u32) -> Vec<u8> {
        [
            b"a prefix of 28 bytes, shared".as_slice(),
            &at.to_be_bytes(),
        ]
        .concat()
    }

    let folder = tempfile::tempdir()?;
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    let AnyTree::Standard(tree) = tree else {
        panic!("a standard tree");
    };
    tree.update_runtime_config(|config| config.columnar = true)?;

    let mut seqno = 1;
    // The narrow tombstone `i` begins at the odd key after row `after(i)`.
    let after = |i: u32| (u64::from(i) * u64::from(KEYS) / u64::from(tombstones)) as u32;
    let mut written = 0;
    if spread != Spread::Own {
        for i in 0..tombstones {
            let (start, end) = if spread == Spread::Reaching {
                (i, KEYS * 2 + i)
            } else {
                (after(i) * 2 + 1, after(i) * 2 + 2)
            };
            tree.remove_range(long_key(start), long_key(end), seqno);
            seqno += 1;
        }
        written = tombstones;
    }
    for i in 0..KEYS {
        tree.insert(long_key(i * 2), [0_u8; 8], seqno);
        seqno += 1;
        while written < tombstones && after(written) == i {
            tree.remove_range(long_key(i * 2 + 1), long_key(i * 2 + 2), seqno);
            seqno += 1;
            written += 1;
        }
        if (i + 1) % (KEYS / tables) == 0 {
            tree.flush_active_memtable(0)?;
        }
    }

    let first_batch = timed(passes, 1, || {
        let batch = tree
            .columnar_scan(&[COL_USER_KEY][..], None, seqno, ..)?
            .next();
        assert!(batch.is_some());
        Ok(())
    })?;
    let whole = || -> lsm_tree::Result<()> {
        let mut rows = 0;
        for batch in tree.columnar_scan(&[COL_USER_KEY][..], None, seqno, ..)? {
            rows += batch?.row_count;
        }
        assert_eq!(rows, KEYS);
        Ok(())
    };
    let scan = timed(passes, KEYS, whole)?;

    let before = LIVE.load(Relaxed);
    PEAK.store(before, Relaxed);
    let allocations_before = ALLOCATIONS.load(Relaxed);
    whole()?;
    let allocations = ALLOCATIONS.load(Relaxed) - allocations_before;
    let peak = PEAK.load(Relaxed) - before;

    let reach = match spread {
        Spread::Narrow => "narrow",
        Spread::Reaching => "reaching",
        Spread::Own => "own",
    };
    println!(
        "columnar tables {tables} tombstones {tombstones} {reach}: \
         first_batch {first_batch} ns, scan {scan} ns/row, \
         {allocations} allocations, peak {peak} bytes",
    );
    Ok(())
}

/// Where the rows of [`gets_over_tables`] lie.
#[derive(Clone, Copy, Debug)]
enum Rows {
    Memtable,
    Table,
    Split,
}

/// Point reads of `GETS` keys of `operands` operands each, over `tables`
/// tables of `tombstones` tombstones each.
fn gets_over_tables(
    passes: usize,
    tables: u32,
    tombstones: u32,
    operands: u32,
    rows: Rows,
) -> lsm_tree::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(Concat) as Arc<dyn MergeOperator>))
    .open()?;

    let mut seqno = 1;
    let bases = |seqno: &mut SeqNo| {
        for i in 0..GETS {
            tree.insert(key(i), [0_u8; 8], *seqno);
            *seqno += 1;
        }
    };
    if matches!(rows, Rows::Split) {
        bases(&mut seqno);
        tree.flush_active_memtable(0)?;
    }
    for _ in 0..tables {
        for i in 0..tombstones {
            // The first and the last lie at the ends, so each table's
            // tombstones span every key.
            let last = u64::from(tombstones - 1).max(1);
            let at = (u64::from(i) * u64::from(GETS) / last) as u32 * 2;
            let start = at.saturating_sub(1);
            tree.remove_range(
                start.to_be_bytes().to_vec(),
                [start.to_be_bytes().as_slice(), &[0]].concat(),
                seqno,
            );
            seqno += 1;
        }
        tree.flush_active_memtable(0)?;
    }
    if !matches!(rows, Rows::Split) {
        bases(&mut seqno);
    }
    for _ in 0..operands {
        for i in 0..GETS {
            tree.merge(key(i), [1_u8; 8], seqno);
            seqno += 1;
        }
    }
    if matches!(rows, Rows::Table) {
        tree.flush_active_memtable(0)?;
    }

    // Key 0 is left out: the first tombstone of each table begins there.
    let mut gets = Vec::with_capacity(passes * GETS as usize);
    for _ in 0..passes {
        for i in 1..GETS {
            let at = key(i);
            let start = Instant::now();
            let value = tree.get(at, seqno)?;
            gets.push(start.elapsed().as_nanos() as f64);
            assert!(value.is_some());
        }
    }
    let get = percentiles(gets);

    let before = LIVE.load(Relaxed);
    PEAK.store(before, Relaxed);
    let allocations_before = ALLOCATIONS.load(Relaxed);
    for i in 1..GETS {
        assert!(tree.get(key(i), seqno)?.is_some());
    }
    let allocations = ALLOCATIONS.load(Relaxed) - allocations_before;
    let peak = PEAK.load(Relaxed) - before;

    println!(
        "tables {tables} tombstones {tombstones} operands {operands} rows {rows:?}: \
         get {get} ns, {:.1} allocations a get, peak {peak} bytes",
        allocations as f64 / f64::from(GETS - 1),
    );
    Ok(())
}

fn main() -> lsm_tree::Result<()> {
    #[cfg(feature = "mimalloc")]
    eprintln!(
        "range_tombstone_merge: built with the mimalloc feature, allocation counts, bytes and peak heap read zero"
    );
    let passes = std::env::var("RT_MERGE_SAMPLES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_SAMPLES);

    let only = std::env::var("RT_MERGE_ONLY").ok();
    let runs = |part: &str| only.as_deref().is_none_or(|only| only == part);

    #[cfg(feature = "columnar")]
    if runs("columnar") {
        for tables in [1, 32] {
            for tombstones in [0, 64, 1_000, 10_000] {
                for spread in [Spread::Narrow, Spread::Reaching, Spread::Own] {
                    columnar_scans(passes, tables, tombstones, spread)?;
                }
            }
        }
    }
    if runs("tables") {
        for tables in [1, 16, 64] {
            for tombstones in [2, 64, 1_000] {
                for operands in [0, 4] {
                    for rows in [Rows::Memtable, Rows::Table, Rows::Split] {
                        gets_over_tables(passes, tables, tombstones, operands, rows)?;
                    }
                }
            }
        }
    }
    if only.is_some() {
        return Ok(());
    }

    for (tombstones, operands, newer) in [0, 1, 4, 16, 64, 256, 1_000, 10_000]
        .into_iter()
        .flat_map(|tombstones| {
            [None, Some(0), Some(1), Some(16)].map(|operands| (tombstones, operands))
        })
        .flat_map(|(tombstones, operands)| [false, true].map(|newer| (tombstones, operands, newer)))
    {
        let folder = tempfile::tempdir()?;
        let (tree, seqno) = fill(&folder, tombstones, operands, newer)?;
        let age = if newer { "newer" } else { "older" };
        let operands = operands.map_or_else(|| "none".to_owned(), |n| n.to_string());

        let first_row = timed(passes, 1, || {
            let row = tree.iter(seqno, None).next();
            assert!(row.is_some());
            Ok(())
        })?;
        let forward = timed(passes, KEYS, || {
            let mut rows = 0;
            for row in tree.iter(seqno, None) {
                row.into_inner()?;
                rows += 1;
            }
            assert_eq!(rows, KEYS);
            Ok(())
        })?;
        let reverse = timed(passes, KEYS, || {
            let mut rows = 0;
            for row in tree.iter(seqno, None).rev() {
                row.into_inner()?;
                rows += 1;
            }
            assert_eq!(rows, KEYS);
            Ok(())
        })?;

        let mut gets = Vec::with_capacity(passes * GETS as usize);
        for _ in 0..passes {
            for i in 0..GETS {
                let at = key(i * (KEYS / GETS));
                let start = Instant::now();
                let value = tree.get(at, seqno)?;
                gets.push(start.elapsed().as_nanos() as f64);
                assert!(value.is_some());
            }
        }
        let get = percentiles(gets);

        let before = LIVE.load(Relaxed);
        PEAK.store(before, Relaxed);
        let allocations_before = ALLOCATIONS.load(Relaxed);
        for row in tree.iter(seqno, None) {
            row.into_inner()?;
        }
        let allocations = ALLOCATIONS.load(Relaxed) - allocations_before;
        let peak = PEAK.load(Relaxed) - before;

        println!(
            "tombstones {tombstones} {age} operands {operands}: first_row {first_row} ns, \
             forward {forward} ns/row, reverse {reverse} ns/row, get {get} ns, \
             scan {allocations} allocations, peak {peak} bytes",
        );
    }
    Ok(())
}
