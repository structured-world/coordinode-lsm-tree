// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! `Tree::has_changed_in_range` against answering the same question with the
//! change stream, whose first event that qualifies answers it.
//!
//! Four cases: a change met at once, one behind many records passed over, a
//! miss whose tables all lie outside the window, and a miss that reads every
//! block (a table without per-block bounds, each block holding both sides of
//! the window).

#![expect(
    clippy::expect_used,
    reason = "benchmark setup favors concise panic messages"
)]

use std::time::{Duration, Instant};

use criterion::{Criterion, criterion_group, criterion_main};
use lsm_tree::runtime_config::RuntimeConfig;
use lsm_tree::{AbstractTree, AnyTree, ChangeVerdict, Config, SeqNo, SequenceNumberCounter, Tree};
use tempfile::TempDir;

#[path = "util/percentiles.rs"]
mod percentiles;
use percentiles::report_percentiles;

const ENTRIES: u64 = 100_000;

/// A tree of one flushed table, entry `i` written at `seqno_of(i)`.
fn build_tree(seqno_in_index: bool, seqno_of: impl Fn(u64) -> SeqNo) -> (TempDir, Tree) {
    let dir = TempDir::new().expect("tempdir");
    let mut rc = RuntimeConfig::default();
    rc.seqno_in_index = seqno_in_index;
    let any = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_runtime_config(rc)
    .open()
    .expect("open");
    let AnyTree::Standard(tree) = any else {
        panic!("expected Standard tree");
    };
    for i in 0..ENTRIES {
        tree.insert(format!("key{i:08}").as_bytes(), b"value", seqno_of(i));
    }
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
    let (_ordered_dir, ordered) = build_tree(true, |i| i);
    // Seqnos alternate between 1 and 1000, so no block lies outside a window
    // between the two and only its entries say so.
    let (_mixed_dir, mixed) = build_tree(false, |i| if i % 2 == 0 { 1 } else { 1_000 });

    // (case, tree, from, end, records passed over before one is a change)
    let cases = [
        ("found_at_once", &ordered, 0, ENTRIES, 0),
        ("found_behind_50k", &ordered, 0, ENTRIES, 50_000),
        ("miss_outside_window", &ordered, ENTRIES, ENTRIES + 1, 0),
        ("miss_reading_blocks", &mixed, 10, 20, 0),
    ];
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
        assert_eq!(changed(), streamed(), "{case}: the two must agree");

        let label = format!("{case}/has_changed_in_range");
        group.bench_function(&label, |b| {
            b.iter_custom(|iters| timed(&label, iters, changed));
        });
        let label = format!("{case}/scan_since_seqno_in_range");
        group.bench_function(&label, |b| {
            b.iter_custom(|iters| timed(&label, iters, streamed));
        });
    }
    group.finish();
}

criterion_group!(benches, bench_changed_in_range);
criterion_main!(benches);
