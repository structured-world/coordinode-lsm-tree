// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! `Tree::has_changed_in_range` against answering the same question with the
//! change stream, whose first event that qualifies answers it.
//!
//! Over a table: a change met at once, one behind many records passed over, a
//! miss whose tables all lie outside the window, and a miss that reads every
//! block (a table without per-block bounds, each block holding both sides of
//! the window). Over a columnar table (feature `columnar`): the same but the
//! third, and records passed over in many short runs of row pages within large
//! row groups, and rows split into cells, passed over with their values not
//! asked for (the query alone). Over a memtable: every record passed over, with
//! values small enough for its arena and with larger ones.
//!
//! With the `metrics` feature, what the first query of a case read from the
//! file and copied is printed as well.

#![expect(
    clippy::expect_used,
    reason = "benchmark setup favors concise panic messages"
)]

use std::time::{Duration, Instant};

use criterion::{Criterion, criterion_group, criterion_main};
use lsm_tree::config::BlockSizePolicy;
use lsm_tree::runtime_config::RuntimeConfig;
use lsm_tree::{
    AbstractTree, AnyTree, ChangeVerdict, Config, InsertValue, SeqNo, SequenceNumberCounter, Tree,
    UserValue,
};
use tempfile::TempDir;

#[path = "util/percentiles.rs"]
mod percentiles;
use percentiles::report_percentiles;

const ENTRIES: u64 = 100_000;

/// The settings of a tree with or without per-block seqno bounds and columnar
/// tables.
fn settings(seqno_in_index: bool, columnar: bool) -> RuntimeConfig {
    let mut settings = RuntimeConfig::default();
    settings.seqno_in_index = seqno_in_index;
    settings.columnar = columnar;
    settings
}

/// A tree of one memtable, entry `i` written at `seqno_of(i)`, every one with
/// `value`: bytes are copied in, a `UserValue` is shared by all the entries.
fn build_memtable(
    settings: RuntimeConfig,
    value: impl InsertValue + Copy,
    seqno_of: impl Fn(u64) -> SeqNo,
) -> (TempDir, Tree) {
    build_memtable_with(
        |config| config.with_runtime_config(settings),
        value,
        seqno_of,
    )
}

/// [`build_memtable`] in a tree opened with what `configure` sets.
fn build_memtable_with(
    configure: impl FnOnce(Config) -> Config,
    value: impl InsertValue + Copy,
    seqno_of: impl Fn(u64) -> SeqNo,
) -> (TempDir, Tree) {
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
    for i in 0..ENTRIES {
        tree.insert(format!("key{i:08}").as_bytes(), value, seqno_of(i));
    }
    (dir, tree)
}

/// [`build_memtable`], flushed to one table.
fn build_table(
    settings: RuntimeConfig,
    value: &UserValue,
    seqno_of: impl Fn(u64) -> SeqNo,
) -> (TempDir, Tree) {
    let (dir, tree) = build_memtable(settings, value, seqno_of);
    tree.flush_active_memtable(0).expect("flush");
    (dir, tree)
}

/// Runs `op` `iters` times for Criterion's `iter_custom` and reports the tail
/// latency of one call.
fn timed(label: &str, iters: u64, op: impl Fn() -> bool) -> Duration {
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

fn bench_changed_in_range(c: &mut Criterion) {
    let small_value: UserValue = b"value".into();
    // Seqnos alternate between 1 and 1000, so no block lies outside a window
    // between the two and only its entries say so.
    let both_sides = |i| if i % 2 == 0 { 1 } else { 1_000 };
    let (_ordered_dir, ordered) = build_table(settings(true, false), &small_value, |i| i);
    let (_mixed_dir, mixed) = build_table(settings(false, false), &small_value, both_sides);
    // Bytes to copy, too long to be held in a handle itself: they go to the
    // arena. A buffer handed over is kept as it is, so the entries share the
    // one large one, which is too long for the arena.
    let (_small_dir, small) = build_memtable(settings(true, false), [7_u8; 100].as_slice(), |i| i);
    let large_value: UserValue = vec![7; 128 * 1_024].into();
    let (_large_dir, large) = build_memtable(settings(true, false), &large_value, |i| i);

    // (case, tree, from, end, records passed over before one is a change)
    let mut cases = vec![
        ("found_at_once", &ordered, 0, ENTRIES, 0),
        ("found_behind_50k", &ordered, 0, ENTRIES, 50_000),
        ("miss_outside_window", &ordered, ENTRIES, ENTRIES + 1, 0),
        ("miss_reading_blocks", &mixed, 10, 20, 0),
        ("memtable_small_values", &small, 0, ENTRIES, usize::MAX),
        ("memtable_large_values", &large, 0, ENTRIES, usize::MAX),
    ];

    // Values no encoding makes a constant of: a column of them has a size.
    let columnar_value: UserValue = (0..=199).collect::<Vec<u8>>().into();
    let columnar = cfg!(feature = "columnar").then(|| {
        // Row groups of thousands of row pages, a few pages within the window
        // and a few outside it by turns: many short runs of pages to read.
        let runs = build_memtable_with(
            |config| {
                config
                    .with_runtime_config(settings(false, true))
                    .columnar_row_group_size_policy(BlockSizePolicy::all(4 * 1_024 * 1_024))
                    .columnar_page_size_policy(BlockSizePolicy::all(1_024))
            },
            &columnar_value,
            |i| if i / 16 % 2 == 0 { 1 } else { 1_000 },
        );
        runs.1.flush_active_memtable(0).expect("flush");
        (
            build_table(settings(true, true), &columnar_value, |i| i),
            build_table(settings(false, true), &columnar_value, both_sides),
            runs,
        )
    });
    if let Some(((_, ordered), (_, mixed), (_, runs))) = &columnar {
        cases.extend([
            ("columnar_found_at_once", ordered, 0, ENTRIES, 0),
            ("columnar_found_behind_50k", ordered, 0, ENTRIES, 50_000),
            ("columnar_miss_reading_blocks", mixed, 10, 20, 0),
            ("columnar_many_short_runs", runs, 0, 20, usize::MAX),
        ]);
    }

    let mut group = c.benchmark_group("changed_in_range");
    for (case, tree, from, end, passed_over) in cases {
        let changed = || {
            let mut met = 0;
            tree.has_changed_in_range::<&str, _, _>(.., from, end, |_| {
                met += 1;
                Ok(if met > passed_over {
                    ChangeVerdict::Changed
                } else {
                    ChangeVerdict::Skip
                })
            })
            .expect("query")
        };
        let streamed = || {
            tree.scan_since_seqno_in_range::<&str, _>(from, ..)
                .expect("scan")
                .filter(|event| event.seqno() < end)
                .nth(passed_over)
                .is_some()
        };
        #[cfg(feature = "metrics")]
        let (read, copied) = (tree.metrics().bytes_read(), tree.metrics().bytes_copied());
        let answer = changed();
        #[cfg(feature = "metrics")]
        eprintln!(
            "{case}: the first query read {} bytes and copied {}",
            tree.metrics().bytes_read() - read,
            tree.metrics().bytes_copied() - copied,
        );
        assert_eq!(answer, streamed(), "{case}: the two must agree");

        let label = format!("{case}/has_changed_in_range");
        group.bench_function(&label, |b| {
            b.iter_custom(|iters| timed(&label, iters, changed));
        });
        let label = format!("{case}/scan_since_seqno_in_range");
        group.bench_function(&label, |b| {
            b.iter_custom(|iters| timed(&label, iters, streamed));
        });
    }
    #[cfg(feature = "columnar")]
    {
        let (_dir, tree) = build_cell_rows();
        let changed = || {
            tree.has_changed_in_range::<&str, _, _>(.., 0, ENTRIES, |_| Ok(ChangeVerdict::Skip))
                .expect("query")
        };
        #[cfg(feature = "metrics")]
        let (read, copied) = (tree.metrics().bytes_read(), tree.metrics().bytes_copied());
        assert!(!changed());
        #[cfg(feature = "metrics")]
        eprintln!(
            "columnar_cell_rows: the first query read {} bytes and copied {}",
            tree.metrics().bytes_read() - read,
            tree.metrics().bytes_copied() - copied,
        );
        let label = "columnar_cell_rows/has_changed_in_range";
        group.bench_function(label, |b| {
            b.iter_custom(|iters| timed(label, iters, changed));
        });
    }
    group.finish();
}

/// A columnar table of rows split into three cells each, none of them long
/// enough to be separated, entry `i` written at seqno `i`.
#[cfg(feature = "columnar")]
fn build_cell_rows() -> (TempDir, lsm_tree::BlobTree) {
    use lsm_tree::blob_tree::field_row::{FIRST_FIELD_COLUMN, Field};

    let dir = TempDir::new().expect("tempdir");
    let any = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(lsm_tree::KvSeparationOptions::default()))
    .with_runtime_config(settings(false, true))
    .open()
    .expect("open");
    let AnyTree::Blob(tree) = any else {
        panic!("expected Blob tree");
    };
    let body: Vec<u8> = (0..=199).collect();
    for i in 0..ENTRIES {
        let number = i.to_le_bytes();
        let fields = [
            Field::bytes(FIRST_FIELD_COLUMN, b"draft"),
            Field::bytes(FIRST_FIELD_COLUMN + 1, &number),
            Field::bytes(FIRST_FIELD_COLUMN + 2, &body),
        ];
        tree.insert_cells(format!("key{i:08}").as_bytes(), &fields, i)
            .expect("insert");
    }
    tree.flush_active_memtable(0).expect("flush");
    (dir, tree)
}

criterion_group!(benches, bench_changed_in_range);
criterion_main!(benches);
