// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Reads that walk a memtable and keep the entries of a seqno window: the
//! change stream, the range estimates, the projected scan (feature
//! `columnar`) and a merge point read at an old snapshot.
//!
//! In the `1pct` cases the walk passes 99 of 100 entries over, so they show
//! what an entry costs that is not kept; in the `all` cases it keeps every
//! one, so they show whether deciding first costs the kept ones anything.
//! The `tombstones` cases do the same over range tombstones, one of them a
//! scan that meets none of those the memtable holds.
//! Keys and values are too long to be held inline in a handle.

#![expect(
    clippy::expect_used,
    reason = "benchmark setup favors concise panic messages"
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{Criterion, criterion_group, criterion_main};
use lsm_tree::{
    AbstractTree, AnyTree, Config, MergeOperator, SeqNo, SequenceNumberCounter, Tree, UserValue,
};
use tempfile::TempDir;

#[path = "util/percentiles.rs"]
mod percentiles;
use percentiles::report_percentiles;

const ENTRIES: u64 = 100_000;
const ONE_PERCENT: u64 = ENTRIES / 100;

/// Operands newer than the snapshot the merge point read is made at.
const NEWER_OPERANDS: u64 = 1_000;

/// Range tombstones of the memtable the `tombstones` cases read.
const TOMBSTONES: u64 = 10_000;

/// A read under its name, and what it answers.
type Case<'a> = (&'static str, u64, Box<dyn Fn() -> u64 + 'a>);

/// Keeps the newest operand.
struct Newest;

impl MergeOperator for Newest {
    fn merge(
        &self,
        _key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<UserValue> {
        Ok(operands.last().copied().or(base).unwrap_or_default().into())
    }
}

fn open(configure: impl FnOnce(Config) -> Config) -> (TempDir, Tree) {
    let dir = TempDir::new().expect("tempdir");
    let any = configure(Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    ))
    .open()
    .expect("open");
    let AnyTree::Standard(tree) = any else {
        panic!("expected Standard tree");
    };
    (dir, tree)
}

/// A tree of one memtable, every hundredth entry written at seqno `hundredth`
/// and the others at `others`.
fn build(hundredth: SeqNo, others: SeqNo) -> (TempDir, Tree) {
    let (dir, tree) = open(|config| config);
    for i in 0..ENTRIES {
        let seqno = if i % 100 == 0 { hundredth } else { others };
        tree.insert(
            format!("tenant/0001/object/{i:016}").as_bytes(),
            [7_u8; 100].as_slice(),
            seqno,
        );
    }
    (dir, tree)
}

/// A tree of one memtable holding a hundred entries and `TOMBSTONES` range
/// tombstones past them, each over a range of its own, every hundredth written
/// at seqno 2 and the others at 1.
fn build_tombstones() -> (TempDir, Tree) {
    let (dir, tree) = open(|config| config);
    for i in 0..100 {
        tree.insert(
            format!("tenant/0001/object/{i:016}").as_bytes(),
            [7_u8; 100].as_slice(),
            0,
        );
    }
    for i in 0..TOMBSTONES {
        let key = |end: &str| format!("tenant/0002/object/{i:016}/{end}");
        let seqno = if i % 100 == 0 { 2 } else { 1 };
        tree.remove_range(key("a"), key("b"), seqno);
    }
    (dir, tree)
}

/// Runs `op` `iters` times for Criterion's `iter_custom` and reports the tail
/// latency of one call.
fn timed(label: &str, iters: u64, op: &dyn Fn() -> u64) -> Duration {
    let mut samples = Vec::with_capacity(iters as usize);
    let started = Instant::now();
    for _ in 0..iters {
        let call = Instant::now();
        std::hint::black_box(op());
        samples.push(call.elapsed());
    }
    let total = started.elapsed();
    report_percentiles(label, samples);
    total
}

fn bench_memtable_walks(c: &mut Criterion) {
    // One in a hundred is new: what a change stream from seqno 2 keeps.
    let (_few_new_dir, few_new) = build(2, 1);
    let (_sealed_dir, sealed) = build(2, 1);
    sealed.rotate_memtable().expect("a memtable to seal");
    // One in a hundred is old: what a snapshot at seqno 2 sees.
    let (_few_old_dir, few_old) = build(1, 2);

    let changes =
        |tree: &Tree, from: SeqNo| tree.scan_since_seqno(from).expect("scan").count() as u64;
    let stats = |tree: &Tree, seqno: SeqNo| {
        tree.approximate_range_stats::<&[u8], _>(.., seqno)
            .expect("stats")
            .key_count
    };
    let cardinality = |tree: &Tree, seqno: SeqNo| {
        tree.approximate_range_cardinality::<&[u8], _>(.., seqno)
            .expect("cardinality")
            .rows
    };

    // A scan of the entries meets none of the tombstones, a change stream from
    // seqno 2 one in a hundred.
    let (_tombstones_dir, tombstones) = build_tombstones();
    let scanned = || {
        let entries = b"tenant/0001/".as_slice()..b"tenant/0001/object/0000000000000010".as_slice();
        tombstones.range(entries, SeqNo::MAX, None).count() as u64
    };

    // One key whose newest operands all lie past the snapshot, and the same
    // number of operands all read.
    let (_merge_dir, merges) = open(|config| config.with_merge_operator(Some(Arc::new(Newest))));
    let key = b"tenant/0001/object/0000000000000001".as_slice();
    for seqno in 0..=NEWER_OPERANDS {
        merges.merge(key, [7_u8; 100].as_slice(), seqno);
    }
    let merged = |seqno: SeqNo| {
        let value = merges.get(key, seqno).expect("get").expect("a value");
        value.len() as u64
    };

    let mut cases: Vec<Case<'_>> = vec![
        (
            "scan_since_active_1pct",
            ONE_PERCENT,
            Box::new(|| changes(&few_new, 2)),
        ),
        (
            "scan_since_active_all",
            ENTRIES,
            Box::new(|| changes(&few_new, 0)),
        ),
        (
            "scan_since_sealed_1pct",
            ONE_PERCENT,
            Box::new(|| changes(&sealed, 2)),
        ),
        (
            "scan_since_sealed_all",
            ENTRIES,
            Box::new(|| changes(&sealed, 0)),
        ),
        (
            "range_stats_1pct",
            ONE_PERCENT,
            Box::new(|| stats(&few_old, 2)),
        ),
        (
            "range_cardinality_1pct",
            ONE_PERCENT,
            Box::new(|| cardinality(&few_old, 2)),
        ),
        ("scan_of_10_beside_tombstones", 10, Box::new(scanned)),
        (
            "scan_since_tombstones_1pct",
            TOMBSTONES / 100,
            Box::new(|| changes(&tombstones, 2)),
        ),
        (
            "scan_since_tombstones_all",
            TOMBSTONES + 100,
            Box::new(|| changes(&tombstones, 0)),
        ),
    ];

    #[cfg(feature = "columnar")]
    {
        use lsm_tree::table::columnar::{COL_USER_KEY, COL_VALUE};

        let projected = |tree: &Tree, seqno: SeqNo| {
            tree.columnar_scan(&[COL_USER_KEY, COL_VALUE], None, seqno, ..)
                .expect("scan")
                .map(|batch| u64::from(batch.expect("batch").row_count))
                .sum::<u64>()
        };
        let few_old = &few_old;
        cases.push((
            "columnar_scan_1pct",
            ONE_PERCENT,
            Box::new(move || projected(few_old, 2)),
        ));
        cases.push((
            "columnar_scan_all",
            ENTRIES,
            Box::new(move || projected(few_old, SeqNo::MAX)),
        ));
    }

    cases.push(("merge_get_below_1000_newer", 100, Box::new(|| merged(1))));
    cases.push((
        "merge_get_of_1000_operands",
        100,
        Box::new(|| merged(SeqNo::MAX)),
    ));

    let mut group = c.benchmark_group("memtable_walks");
    for (case, expected, op) in &cases {
        assert_eq!(op(), *expected, "{case}: what the walk keeps");
        group.bench_function(*case, |b| {
            b.iter_custom(|iters| timed(case, iters, op.as_ref()));
        });
    }
    group.finish();
}

criterion_group!(benches, bench_memtable_walks);
criterion_main!(benches);
