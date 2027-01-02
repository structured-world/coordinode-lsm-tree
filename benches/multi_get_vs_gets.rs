// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! One `multi_get` of a batch of keys against the same keys read one by one:
//! a batch must never cost more than the `get`s it replaces.
//!
//! Values of 256 B lie in the tables, larger ones in blob files. The keys are
//! drawn at random or taken in a row, on the standard file system and on
//! `io_uring`, from four places:
//!
//! - `rows`: the row cache holds every row (256 B only);
//! - `blocks`: the block cache holds every block a read needs of the tables,
//!   and the page cache the values kept in blob files;
//! - `pages`: the page cache holds the files, the block cache other blocks. The
//!   tables of the trees with values of 128 KiB and more fit even this small
//!   cache, as a tree at work has them: there only the values are read;
//! - `disk`: neither holds anything (Linux only, where the page cache can be
//!   told to let a file go).
//!
//! The two sides are timed in pairs on the same keys, taking turns at going
//! first, and what each finds is prepared before it alike, so neither is
//! warmed by the other. Where a batch takes microseconds, the last reads before
//! it are the timed side's own: made by `get` for both, they left the code of
//! `get` in the processor's caches and that of `multi_get` out of them.
//!
//! Printed per case: the median time of either side, the median of the pairs'
//! ratios, how many pairs the batch won, and the slow end of either side: the
//! highest percentile the pairs are enough for.
//!
//! Environment: `BENCH_DIR` a directory to keep the trees in, which a later
//! run reads without writing them again; `BENCH_VALUES` the value sizes to
//! run (`256,16384`); `BENCH_STATES` the places (`blocks,disk`);
//! `BENCH_PAIRS` the pairs per case.

use lsm_tree::fs::{Fs, StdFs};
use lsm_tree::{
    AbstractTree, AnyTree, Cache, Config, KvSeparationOptions, SeqNo, SequenceNumberCounter,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

/// Value sizes, each with the records that make its tree 1 GiB, fewer where
/// they are small enough for the index to matter instead.
const VALUES: [(usize, u64); 5] = [
    (256, 1_000_000),
    (16 << 10, 65_536),
    (128 << 10, 8_192),
    (1 << 20, 1_024),
    (4 << 20, 256),
];

const BATCHES: [usize; 3] = [10, 100, 1_000];

/// The most bytes one batch answers with: a larger one measures the memory it
/// is read into.
const MOST_ANSWERED: usize = 512 << 20;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Rows,
    Blocks,
    Pages,
    Disk,
}

impl Place {
    const ALL: [(Self, &'static str); 4] = [
        (Self::Rows, "rows"),
        (Self::Blocks, "blocks"),
        (Self::Pages, "pages"),
        (Self::Disk, "disk"),
    ];
}

/// Seeded alike in every run, so two builds read the same keys.
struct Draw(u64);

impl Draw {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn key(i: u64) -> String {
    format!("key{i:010}")
}

/// The file system a case runs on: one for all its trees, as a program keeps
/// it, and with it the ring a batch reads through.
fn file_system(uring: bool) -> lsm_tree::Result<Arc<dyn Fs>> {
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    if uring {
        return Ok(Arc::new(lsm_tree::fs::IoUringFs::new()?));
    }
    let _ = uring;
    Ok(Arc::new(StdFs))
}

fn open(dir: &Path, fs: &Arc<dyn Fs>, place: Place, value_len: usize) -> lsm_tree::Result<AnyTree> {
    let cache = match place {
        Place::Rows | Place::Blocks => 2 << 30,
        Place::Pages | Place::Disk => 1 << 20,
    };
    Config::new(
        dir,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(Arc::new(
        Cache::with_capacity_bytes(cache)
            .with_row_cache(place == Place::Rows)
            // Adapting, it sends some reads of a cached row to its block.
            .with_adaptive_row_cache(false),
    ))
    .with_kv_separation((value_len > 256).then(KvSeparationOptions::default))
    .with_shared_fs(Arc::clone(fs))
    .open()
}

/// Writes `count` records of incompressible values, in one level. Each value
/// starts with the number of its record, which tells whose answer it is.
fn write(dir: &Path, value_len: usize, count: u64) -> lsm_tree::Result<()> {
    let tree = open(dir, &file_system(false)?, Place::Pages, value_len)?;
    let mut draw = Draw(0x9E37_79B9_7F4A_7C15);
    let mut value = vec![0u8; value_len];
    let mut unflushed = 0;
    for i in 0..count {
        for chunk in value.chunks_mut(8) {
            chunk.copy_from_slice(&draw.next().to_le_bytes()[..chunk.len()]);
        }
        value[..8].copy_from_slice(&i.to_le_bytes());
        tree.insert(key(i), value.as_slice(), i);
        unflushed += value_len;
        if unflushed >= 64 << 20 {
            tree.flush_active_memtable(0)?;
            unflushed = 0;
        }
    }
    tree.flush_active_memtable(0)?;
    tree.major_compact(64 << 20, u64::MAX)?;
    Ok(())
}

/// Tells the page cache to let go of every file under `dir`.
#[cfg(target_os = "linux")]
fn evict(dir: &Path) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;

    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            evict(&path)?;
            continue;
        }
        let file = std::fs::File::open(&path)?;
        // SAFETY: takes the descriptor, open here, and no memory.
        let refused =
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if refused != 0 {
            return Err(std::io::Error::from_raw_os_error(refused));
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn evict(_: &Path) -> std::io::Result<()> {
    unreachable!("the disk is measured on Linux alone")
}

fn median(samples: &mut [f64]) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples.get(samples.len() / 2).copied().unwrap_or(f64::NAN)
}

/// The slow end of `sorted` samples: the highest percentile there are enough of
/// them for, by its name, or else the slowest.
fn tail(sorted: &[f64]) -> (&'static str, f64) {
    let (name, at) = match sorted.len() {
        1_000.. => ("p99.9", sorted.len() * 999 / 1_000),
        100.. => ("p99", sorted.len() * 99 / 100),
        len => ("max", len.saturating_sub(1)),
    };
    (name, sorted.get(at).copied().unwrap_or(f64::NAN))
}

/// Reads `keys` as the side being timed does.
fn read(
    tree: &AnyTree,
    keys: &[String],
    batched: bool,
) -> lsm_tree::Result<Vec<Option<lsm_tree::UserValue>>> {
    if batched {
        tree.multi_get(keys, SeqNo::MAX)
    } else {
        keys.iter().map(|key| tree.get(key, SeqNo::MAX)).collect()
    }
}

/// Runs one case: `pairs` pairs of `batch` keys of the tree in `dir`.
fn run(
    dir: &Path,
    (value_len, count): (usize, u64),
    uring: bool,
    (place, place_name): (Place, &str),
    in_row: bool,
    batch: usize,
    pairs: usize,
) -> lsm_tree::Result<()> {
    let fs = file_system(uring)?;
    let mut tree = open(dir, &fs, place, value_len)?;
    let mut draw = Draw(0xD1B5_4A32_D192_ED03);
    let (mut gets, mut batches, mut ratios) = (Vec::new(), Vec::new(), Vec::new());
    for pair in 0..pairs {
        let records: Vec<u64> = if in_row {
            let first = draw.next() % (count - batch as u64 + 1);
            (first..first + batch as u64).collect()
        } else {
            (0..batch).map(|_| draw.next() % count).collect()
        };
        let keys: Vec<String> = records.iter().copied().map(key).collect();
        let mut times = [0.0f64; 2];
        for turn in 0..2 {
            let batched = (pair + turn) % 2 == 0;
            match place {
                Place::Rows | Place::Blocks => {
                    // Read twice: a row is cached on its second read at the
                    // latest. By `get`, the one side that caches rows.
                    for key in keys.iter().chain(&keys) {
                        tree.get(key, SeqNo::MAX)?;
                    }
                    read(&tree, &keys, batched)?;
                }
                Place::Pages => {
                    for key in &keys {
                        tree.get(key, SeqNo::MAX)?;
                    }
                    // The small cache is left with other blocks.
                    let others: Vec<String> = (0..(4 << 20) / (value_len.max(4 << 10)))
                        .map(|_| key(draw.next() % count))
                        .collect();
                    for others in others.chunks(batch) {
                        read(&tree, others, batched)?;
                    }
                }
                Place::Disk => {
                    // Opened anew: the block cache still holds what the other
                    // side read. Closed first, as a tree locks its folder.
                    drop(tree);
                    tree = open(dir, &fs, place, value_len)?;
                    evict(dir)?;
                }
            }
            let start = Instant::now();
            let found = read(&tree, &keys, batched)?;
            let took = start.elapsed().as_secs_f64() * 1e6;
            assert_eq!(found.len(), keys.len(), "an answer for every key");
            for (record, value) in records.iter().zip(&found) {
                let value = value.as_ref().expect("every key exists");
                assert_eq!(value.len(), value_len, "record {record}");
                assert_eq!(value[..8], record.to_le_bytes(), "record {record}");
            }
            times[usize::from(batched)] = took;
        }
        let [singles, batched] = times;
        gets.push(singles);
        batches.push(batched);
        ratios.push(batched / singles);
    }
    let won = ratios.iter().filter(|ratio| **ratio < 1.0).count();
    let medians = (median(&mut gets), median(&mut batches), median(&mut ratios));
    let ((slow, of_gets), (_, of_batches)) = (tail(&gets), tail(&batches));
    println!(
        "{value_len} B, {}, {place_name}, {}, batch {batch}: gets {:.1} us, multi_get {:.1} us, ratio {:.3}, won {won}/{pairs}, {slow} {of_gets:.1} us and {of_batches:.1} us",
        if uring { "io_uring" } else { "std" },
        if in_row { "in a row" } else { "random" },
        medians.0,
        medians.1,
        medians.2,
    );
    Ok(())
}

/// Whether `name` is among the comma-separated names of the variable `var`,
/// or the variable is not set.
fn asked(var: &str, name: &str) -> bool {
    std::env::var(var).map_or(true, |list| list.split(',').any(|one| one.trim() == name))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let kept = std::env::var_os("BENCH_DIR").map(std::path::PathBuf::from);
    let pairs = std::env::var("BENCH_PAIRS")
        .ok()
        .map(|pairs| pairs.parse::<usize>())
        .transpose()?;
    for (value_len, count) in VALUES {
        if !asked("BENCH_VALUES", &value_len.to_string()) {
            continue;
        }
        let scratch = tempfile::tempdir()?;
        let dir = kept
            .as_deref()
            .unwrap_or_else(|| scratch.path())
            .join(value_len.to_string());
        if !dir.exists() {
            // Named once whole, so an interrupted write is not read later.
            let unfinished = dir.with_extension("part");
            write(&unfinished, value_len, count)?;
            std::fs::rename(&unfinished, &dir)?;
        }
        for (place, place_name) in Place::ALL {
            if !asked("BENCH_STATES", place_name)
                || (place == Place::Rows && value_len > 256)
                || (place == Place::Disk && !cfg!(target_os = "linux"))
            {
                continue;
            }
            for uring in [false, true] {
                if uring && !cfg!(all(target_os = "linux", feature = "io-uring")) {
                    continue;
                }
                for in_row in [false, true] {
                    for batch in BATCHES {
                        if batch * value_len > MOST_ANSWERED || batch as u64 > count {
                            continue;
                        }
                        let pairs = pairs.unwrap_or(match place {
                            Place::Disk => 11,
                            _ if batch * value_len > 32 << 20 => 21,
                            _ => 101,
                        });
                        run(
                            &dir,
                            (value_len, count),
                            uring,
                            (place, place_name),
                            in_row,
                            batch,
                            pairs,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}
