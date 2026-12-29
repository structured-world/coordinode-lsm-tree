// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Which objects a block cache refuses, by what a tree stores and how big the
//! cache is.
//!
//! Each workload writes about `DATA_BYTES` of values under each cache of
//! `CACHES` and reads random keys twice: a first pass to fill the cache, a
//! second to time what stayed. The row cache is off, or its hits would answer
//! before any block or blob is looked up.
//!
//! Per workload and cache it prints the second pass's time per read, then what
//! the cache did over both: the share of the entries offered and of their bytes
//! that were refused, the size most refusals fell under, the weight held as
//! large entries, and the fullest shard over the mean.
//!
//! Random reads over more than the cache say little about a refusal: most of
//! what was refused would have been evicted unused. So each configuration then
//! reads a hot set of `HOT_BYTES`, which every cache here could hold, twice, and
//! prints the second pass's time and what was refused meanwhile: a refusal there
//! is an object the cache had room to keep and a next read wanted. Separated
//! values are cached for this bench, which is not the default.
//!
//! `cargo test` runs a small data set and a few reads, `cargo bench` all of it.
//! `CENSUS_WORKLOADS`, as `blobs,columnar`, runs only the workloads whose name
//! contains one of those; an argument may be the value of a test runner's
//! option, so none is taken for a name.

use lsm_tree::{
    AbstractTree, AdmissionCensus, AnyTree, Cache, CompressionType, Config, KvSeparationOptions,
    SeqNo, SequenceNumberCounter,
    config::{BlobCacheFill, BlockSizePolicy, CompressionPolicy},
    runtime_config::RuntimeConfig,
};
use std::sync::Arc;
use std::time::Instant;

const CACHES: [u64; 5] = [4 << 20, 16 << 20, 64 << 20, 256 << 20, 1 << 30];
const DATA_BYTES: u64 = 512 << 20;
const HOT_BYTES: u64 = 2 << 20;
const HOT_READS: u64 = 5_000;

/// What a tree stores, and how.
#[derive(Clone, Copy)]
struct Workload {
    name: &'static str,
    value_len: usize,
    block_size: u32,
    zstd: bool,
    columnar: bool,
    separated: bool,
}

const WORKLOADS: [Workload; 6] = [
    Workload {
        name: "rows_4k",
        value_len: 200,
        block_size: 4 << 10,
        zstd: false,
        columnar: false,
        separated: false,
    },
    Workload {
        name: "rows_256k",
        value_len: 200,
        block_size: 256 << 10,
        zstd: false,
        columnar: false,
        separated: false,
    },
    Workload {
        name: "rows_512k_zstd",
        value_len: 200,
        block_size: 512 << 10,
        zstd: true,
        columnar: false,
        separated: false,
    },
    Workload {
        name: "columnar",
        value_len: 200,
        block_size: 4 << 10,
        zstd: false,
        columnar: true,
        separated: false,
    },
    Workload {
        name: "blobs_128k",
        value_len: 128 << 10,
        block_size: 4 << 10,
        zstd: false,
        columnar: false,
        separated: true,
    },
    Workload {
        name: "blobs_1m",
        value_len: 1 << 20,
        block_size: 4 << 10,
        zstd: false,
        columnar: false,
        separated: true,
    },
];

fn key(i: u64) -> [u8; 16] {
    let mut key = [b'k'; 16];
    key[8..].copy_from_slice(&i.to_be_bytes());
    key
}

/// Values that stay compressible but are not one repeated byte.
fn value(i: u64, len: usize) -> Vec<u8> {
    let mut value = vec![0_u8; len];
    for (at, chunk) in value.chunks_mut(8).enumerate() {
        let word = (i ^ (at as u64 >> 4)).to_le_bytes();
        chunk.copy_from_slice(&word[..chunk.len()]);
    }
    value
}

fn open(
    folder: &tempfile::TempDir,
    workload: &Workload,
    cache: &Arc<Cache>,
) -> lsm_tree::Result<AnyTree> {
    let compression = if workload.zstd {
        CompressionType::zstd(3)?
    } else {
        CompressionType::None
    };
    let mut runtime = RuntimeConfig::default();
    runtime.columnar = workload.columnar;
    let mut config = Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(Arc::clone(cache))
    .with_runtime_config(runtime)
    .data_block_size_policy(BlockSizePolicy::all(workload.block_size))
    .data_block_compression_policy(CompressionPolicy::all(compression));
    if workload.separated {
        config = config
            .with_kv_separation(Some(KvSeparationOptions::default()))
            .blob_cache_fill(BlobCacheFill::Always);
    }
    config.open()
}

/// The next value of a xorshift generator.
fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Reads `reads` random keys among the first `keys`, timing each.
fn pass(tree: &AnyTree, keys: u64, reads: u64) -> lsm_tree::Result<Vec<u64>> {
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    let mut samples = Vec::with_capacity(reads as usize);
    for _ in 0..reads {
        let at = key(next(&mut state) % keys);
        let began = Instant::now();
        std::hint::black_box(tree.get(at, SeqNo::MAX)?);
        samples.push(began.elapsed().as_nanos() as u64);
    }
    samples.sort_unstable();
    Ok(samples)
}

/// The size most refusals fell under.
fn commonest_refusal(census: &AdmissionCensus) -> String {
    match census
        .refused_sizes
        .iter()
        .enumerate()
        .max_by_key(|(_, count)| **count)
    {
        Some((bucket, count)) if *count > 0 => format!("under {} KiB", (1_u64 << bucket) >> 10),
        _ => "none".to_owned(),
    }
}

/// The 99.9th percentile of sorted `samples`, or `n/a` where fewer than a
/// thousand of them leave it no sample of its own.
fn p999(samples: &[u64]) -> String {
    if samples.len() < 1_000 {
        return "n/a".to_owned();
    }
    samples[samples.len() * 999 / 1_000].to_string()
}

/// The mean of `samples`, never empty: where about half of the reads hit, the
/// median is the border between a hit and a miss and says little alone.
fn mean(samples: &[u64]) -> u64 {
    samples.iter().sum::<u64>() / samples.len() as u64
}

fn main() -> lsm_tree::Result<()> {
    // `cargo test` runs a bench target too: a small data set then.
    let measuring = std::env::args().any(|a| a == "--bench");
    let (data_bytes, reads_per_mille) = if measuring {
        (DATA_BYTES, 1_000)
    } else {
        (DATA_BYTES / 64, 50)
    };
    let named = std::env::var("CENSUS_WORKLOADS").ok();
    for workload in &WORKLOADS {
        if named
            .as_ref()
            .is_some_and(|named| !named.split(',').any(|n| workload.name.contains(n)))
        {
            continue;
        }
        let keys = data_bytes / workload.value_len as u64;
        // Blobs copy their value on every read: fewer of them.
        // At least one read, or the small run of 1 MiB values reads none.
        let reads = (keys.min(100_000) * reads_per_mille / 1_000).max(1);
        for capacity in CACHES {
            let folder = tempfile::tempdir()?;
            let cache = Arc::new(Cache::with_capacity_bytes(capacity).with_row_cache(false));
            let tree = open(&folder, workload, &cache)?;
            for i in 0..keys {
                tree.insert(key(i), value(i, workload.value_len), i);
            }
            tree.flush_active_memtable(0)?;
            pass(&tree, keys, reads)?;
            let samples = pass(&tree, keys, reads)?;
            let census = cache.admission_census();
            println!(
                "{} cache {} MiB: p50 {} p99 {} p999 {} mean {} ns; refused {:.1}% of entries, {:.1}% of bytes, commonest {}; large {} KiB, shard {} KiB, occupancy skew {:.2}",
                workload.name,
                capacity >> 20,
                samples[samples.len() / 2],
                samples[samples.len() * 99 / 100],
                p999(&samples),
                mean(&samples),
                census.refused_ratio() * 100.0,
                census.refused_bytes_ratio() * 100.0,
                commonest_refusal(&census),
                census.large_bytes >> 10,
                census.shard_capacity >> 10,
                census.occupancy_skew(),
            );

            let hot_keys = (HOT_BYTES / workload.value_len as u64).max(1);
            let hot_reads = HOT_READS * reads_per_mille / 1_000;
            pass(&tree, hot_keys, hot_reads)?;
            let hot = pass(&tree, hot_keys, hot_reads)?;
            let after = cache.admission_census();
            println!(
                "{} cache {} MiB hot: p50 {} p99 {} p999 {} mean {} ns; refused {} of {} offered",
                workload.name,
                capacity >> 20,
                hot[hot.len() / 2],
                hot[hot.len() * 99 / 100],
                p999(&hot),
                mean(&hot),
                after.refused - census.refused,
                after.offered - census.offered,
            );
        }
    }
    Ok(())
}
