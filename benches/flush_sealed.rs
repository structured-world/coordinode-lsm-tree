// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What reading several sealed memtables costs per entry: a flush that merges
//! them into tables, and a pin that hands their entries out.
//!
//! The trees live on [`MemFs`](lsm_tree::fs::MemFs) without compression, so no
//! device and no codec hides the merge.
//!
//! | arm | layout | what a memtable holds |
//! |---|---|---|
//! | `flush` | `ascending` | a contiguous slice of the keys, as a load in key order leaves it |
//! | `flush` | `shuffled` | a share of the keys spread over the whole range |
//! | `flush` | `overwrite` | a version of every key |
//! | `pin` | `distinct` | entries of one key and seqno never repeat |
//! | `pin` | `repeated` | every key written four times at one seqno |
//!
//! Every line is one JSON object with the median, p99 and p999 over the
//! rounds, in nanoseconds per entry. A round is one whole flush or walk, so
//! p99 takes 100 rounds and p999 1000; with fewer it is `null`.
//! `FLUSH_SEALED_ENTRIES` (default 100000) sets the entries per tree,
//! `FLUSH_SEALED_ROUNDS` (default 7) the trees per case.

#![expect(
    clippy::expect_used,
    reason = "benchmark setup favors concise panic messages"
)]

use lsm_tree::fs::MemFs;
use lsm_tree::{AbstractTree, AnyTree, Config, SequenceNumberCounter};
use std::time::{Duration, Instant};

const MEMTABLES: [u64; 3] = [2, 4, 16];
/// Times a key is written at one seqno in the `repeated` layout.
const REPEATS: u64 = 4;

#[derive(Clone, Copy)]
enum Layout {
    Ascending,
    Shuffled,
    Overwrite,
    Repeated,
}

impl Layout {
    /// The key and seqno of write `i` of `entries`, `per_memtable` to a
    /// memtable.
    fn write(self, i: u64, entries: u64, per_memtable: u64) -> (u64, u64) {
        match self {
            Self::Ascending => (i, i),
            Self::Shuffled => (i * spread(entries) % entries, i),
            Self::Overwrite => (i % per_memtable, i),
            Self::Repeated => (i / REPEATS, i / REPEATS),
        }
    }
}

/// The factor that spreads `entries` shuffled keys: a prime that does not
/// divide `entries`, or keys would repeat. A count both divide is far past
/// what fits in memory.
fn spread(entries: u64) -> u64 {
    const FIRST: u64 = 15_485_863;
    const SECOND: u64 = 15_485_867;
    if entries.is_multiple_of(FIRST) {
        SECOND
    } else {
        FIRST
    }
}

/// The nanoseconds per entry below which `per_mille` of the sorted `samples`
/// lie, or `null` where they are too few for a sample of its own.
fn percentile(samples: &[Duration], per_mille: usize, written: u64) -> String {
    if samples.len() * (1_000 - per_mille) < 1_000 {
        return "null".to_owned();
    }
    samples
        .get(samples.len() * per_mille / 1_000)
        .map_or_else(|| "null".to_owned(), |s| per_entry(*s, written))
}

fn per_entry(elapsed: Duration, written: u64) -> String {
    format!("{:.2}", elapsed.as_nanos() as f64 / written as f64)
}

/// A tree with `entries` writes in `memtables` sealed memtables, and the number
/// of writes it holds.
fn sealed_tree(layout: Layout, memtables: u64, entries: u64) -> (AnyTree, u64) {
    let visible = SequenceNumberCounter::default();
    let tree = Config::new("/bench", SequenceNumberCounter::default(), visible.clone())
        .with_fs(MemFs::new())
        .open()
        .expect("open");
    let per_memtable = entries / memtables;
    let written = per_memtable * memtables;
    for i in 0..written {
        let (key, seqno) = layout.write(i, written, per_memtable);
        tree.insert(format!("key_{key:012}"), [0xAB_u8; 100], seqno);
        if (i + 1).is_multiple_of(per_memtable) {
            assert!(tree.rotate_memtable().is_some(), "a memtable is sealed");
        }
    }
    // A pin holds what is below the visible seqno.
    visible.fetch_max(written);
    (tree, written)
}

fn time_flush(tree: &AnyTree) -> Duration {
    let lock = tree.get_flush_lock();
    let started = Instant::now();
    let flushed = tree.flush(&lock, 0).expect("flush");
    let elapsed = started.elapsed();
    assert!(flushed.is_some(), "the flush writes the memtables");
    elapsed
}

fn time_pin(tree: &AnyTree, written: u64) -> Duration {
    let pin = tree.pin();
    let started = Instant::now();
    let mut seen = 0;
    for entry in pin.memtable_entries() {
        std::hint::black_box(&entry);
        seen += 1;
    }
    let elapsed = started.elapsed();
    assert_eq!(seen, written, "the pin hands out every entry");
    elapsed
}

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    // A test run builds and runs a bench target too: one small round then.
    let (entries, rounds) = if std::env::args().any(|a| a == "--bench") {
        (
            env_or("FLUSH_SEALED_ENTRIES", 100_000).max(64),
            env_or("FLUSH_SEALED_ROUNDS", 7).max(1),
        )
    } else {
        (1_600, 1)
    };
    let cases = [
        ("flush", "ascending", Layout::Ascending),
        ("flush", "shuffled", Layout::Shuffled),
        ("flush", "overwrite", Layout::Overwrite),
        ("pin", "distinct", Layout::Shuffled),
        ("pin", "repeated", Layout::Repeated),
    ];
    for (arm, label, layout) in cases {
        for memtables in MEMTABLES {
            let mut samples: Vec<Duration> = Vec::new();
            let mut written = 0;
            for _ in 0..rounds {
                let (tree, count) = sealed_tree(layout, memtables, entries);
                written = count;
                samples.push(if arm == "flush" {
                    time_flush(&tree)
                } else {
                    time_pin(&tree, written)
                });
            }
            samples.sort_unstable();
            let median = samples
                .get(samples.len() / 2)
                .expect("at least one round ran");
            println!(
                "{{\"case\":\"{arm}/{label}/m{memtables}\",\"ns_per_entry\":{},\"p99\":{},\"p999\":{}}}",
                per_entry(*median, written),
                percentile(&samples, 990, written),
                percentile(&samples, 999, written),
            );
        }
    }
}
