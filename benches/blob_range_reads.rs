// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Large values read by byte ranges, as a file system reads its files.
//!
//! Values of 32 MiB, stored as they are, read in order by ranges of 4 KiB,
//! 128 KiB and 1 MiB, and at random by ranges of 4 KiB and 512 KiB; cold, the
//! page cache holding none of the value files, and warm. Under each blob cache
//! policy. Prints the bandwidth of each arm and the mean, median, p99 and p999 of a
//! read, per round. Not a Criterion bench: a cold pass is one operation, all of
//! its reads after one drop of the page cache, and is told from a warm one by
//! what the device read during it. Two builds are compared a process against a
//! process, one pass of each arm in it, where Criterion takes ten at the least
//! and reports no percentile of the single reads.
//!
//! The page cache is dropped by advice, which only Linux takes, and only of
//! files on a disk: the values lie under the build's folder, not in a `/tmp`
//! that may be memory. An arm the device was then asked nothing for, or where
//! that cannot be told, is printed as `dropped`, not `cold`.
//!
//! `RANGE_ARMS` names the arms to run, as `Never/ordered/128,Always/random/4`,
//! and `RANGE_ROUNDS` how many rounds of them: all, and three, by default.

use lsm_tree::config::BlobCacheFill;
use lsm_tree::fs::{FileHint, Fs, FsOpenOptions, StdFs};
use lsm_tree::{
    AbstractTree, AnyTree, BlobTree, Cache, CompressionType, Config, KvSeparationOptions, SeqNo,
    SequenceNumberCounter,
};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const VALUE_LEN: u64 = 32 << 20;
const VALUES: u64 = 4;
const ROUNDS: usize = 3;
const RANDOM_READS: usize = 1_000;

type Outcome<T> = Result<T, Box<dyn std::error::Error>>;

fn open(path: &Path, fill: BlobCacheFill) -> Outcome<BlobTree> {
    let AnyTree::Blob(tree) = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(Arc::new(Cache::with_capacity_bytes(64 << 20)))
    .blob_compression(CompressionType::None)
    .blob_cache_fill(fill)
    .with_kv_separation(Some(KvSeparationOptions::default()))
    .open()?
    else {
        return Err("a tree with kv separation opens as a blob tree".into());
    };
    Ok(tree)
}

/// Drops the pages of every file under `path` from the page cache.
fn drop_pages(path: &Path) -> Outcome<()> {
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            drop_pages(&entry.path())?;
            continue;
        }
        let file = StdFs.open(&entry.path(), &FsOpenOptions::new().read(true).write(true))?;
        // Only clean pages are dropped.
        file.sync_all()?;
        file.hint(FileHint::WriteOnce)?;
    }
    Ok(())
}

/// Bytes this process had the device read so far, where the kernel tells.
fn device_bytes() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    let line = io.lines().find_map(|l| l.strip_prefix("read_bytes: "))?;
    line.parse().ok()
}

fn quantile(sorted: &[Duration], per_mille: usize) -> Duration {
    let rank = (sorted.len() * per_mille).div_ceil(1_000).max(1) - 1;
    sorted.get(rank).copied().unwrap_or_default()
}

fn main() -> Outcome<()> {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    {
        let tree = open(dir.path(), BlobCacheFill::Never)?;
        for i in 0..VALUES {
            let value: Vec<u8> = (0..VALUE_LEN / 8)
                .flat_map(|_| next().to_le_bytes())
                .collect();
            tree.insert(i.to_be_bytes(), value, i);
        }
        tree.flush_active_memtable(0)?;
    }

    let arms = std::env::var("RANGE_ARMS").ok();
    let rounds = match std::env::var("RANGE_ROUNDS") {
        Ok(rounds) => rounds.parse()?,
        Err(_) => ROUNDS,
    };
    for round in 1..=rounds {
        for fill in [BlobCacheFill::Never, BlobCacheFill::Always] {
            for (order, len) in [
                ("ordered", 4_u64 << 10),
                ("ordered", 128 << 10),
                ("ordered", 1 << 20),
                ("random", 4 << 10),
                ("random", 512 << 10),
            ] {
                let arm = format!("{fill:?}/{order}/{}", len >> 10);
                if arms
                    .as_ref()
                    .is_some_and(|arms| arms.split(',').all(|named| named != arm))
                {
                    continue;
                }
                let reads: Vec<(u64, u64)> = if order == "ordered" {
                    (0..VALUES)
                        .flat_map(|i| (0..VALUE_LEN / len).map(move |at| (i, at * len)))
                        .collect()
                } else {
                    (0..RANDOM_READS)
                        .map(|_| (next() % VALUES, next() % (VALUE_LEN - len)))
                        .collect()
                };
                for drops in [true, false] {
                    // A tree of its own, so the block cache starts empty.
                    let tree = open(dir.path(), fill)?;
                    if drops {
                        drop_pages(dir.path())?;
                    }
                    let device = device_bytes();
                    let mut wall = Vec::with_capacity(reads.len());
                    let started = Instant::now();
                    for &(value, at) in &reads {
                        let start = Instant::now();
                        let part = tree.get_range(value.to_be_bytes(), at..at + len, SeqNo::MAX)?;
                        wall.push(start.elapsed());
                        assert_eq!(part.map(|part| part.len() as u64), Some(len));
                    }
                    let took = started.elapsed();
                    let pages = match (drops, device) {
                        (false, _) => "warm",
                        (true, Some(before)) if device_bytes() > Some(before) => "cold",
                        (true, _) => "dropped",
                    };
                    wall.sort_unstable();
                    #[expect(
                        clippy::cast_precision_loss,
                        reason = "bench-sized counts of bytes and reads"
                    )]
                    let mib = (reads.len() as u64 * len) as f64 / f64::from(1 << 20);
                    println!(
                        "range round={round} fill={fill:?} order={order} kib={} pages={pages} \
                         mib_s={:.0} mean={:?} p50={:?} p99={:?} p999={:?}",
                        len >> 10,
                        mib / took.as_secs_f64(),
                        wall.iter().sum::<Duration>().div_f64(wall.len() as f64),
                        quantile(&wall, 500),
                        quantile(&wall, 990),
                        quantile(&wall, 999),
                    );
                }
            }
        }
    }
    Ok(())
}
