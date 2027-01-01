// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What the read back of `finish_verified` costs, and what it costs others.
//!
//! - **Time of the finish** on the in-memory file system, where a read is a
//!   copy and the work per portion shows undiluted by a device: `finish`, and
//!   `finish_verified` with no rate and with one too high to ever wait for.
//! - **Point reads beside the finish** on the real file system (the one
//!   `TMPDIR` is on): another tree is read at random, from the device, while a
//!   replacement is verified, with no rate and with one. The page cache is
//!   dropped on both sides first, which only Linux can do; elsewhere the reads
//!   come from memory and this part says little.
//!
//! Not a criterion harness: a verified finish consumes its ingestion, and the
//! second part measures the reads beside it rather than the finish itself.

use lsm_tree::{
    AbstractTree, AnyIngestion, AnyTree, Cache, CompressionType, Config, KvSeparationOptions,
    SeqNo, SequenceNumberCounter, config::CompressionPolicy, fs::MemFs,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

#[path = "util/percentiles.rs"]
mod percentiles;

const VALUE_LEN: usize = 4_096;
const MIB: u64 = 1 << 20;

/// Content of one in-memory ingestion, and how many of each are timed.
const MEMORY_MIB: u64 = 64;
const MEMORY_ROUNDS: usize = 15;

/// A rate whose one-second burst covers every file, so no request waits.
const NEVER_WAITS: u64 = 1 << 40;

/// Content of the replacement and of the tree read beside it, on disk.
const DISK_MIB: u64 = 256;
const DISK_ROUNDS: usize = 4;
const DISK_RATE: u64 = 64 * MIB;

fn config(path: &Path, blob: bool) -> Config {
    Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(CompressionType::None))
    // Small and without rows, so a point read goes to the file.
    .use_cache(Arc::new(
        Cache::with_capacity_bytes(256 * 1_024).with_row_cache(false),
    ))
    .with_kv_separation(blob.then(|| KvSeparationOptions::default().separation_threshold(1)))
}

fn rows(mib: u64) -> u64 {
    mib * MIB / VALUE_LEN as u64
}

fn prepared(tree: &AnyTree, mib: u64) -> lsm_tree::Result<AnyIngestion<'_>> {
    let mut ingestion = tree.replacing_ingestion()?;
    let mut value = vec![0xCD; VALUE_LEN];
    for row in 0..rows(mib) {
        value[..8].copy_from_slice(&row.to_le_bytes());
        ingestion.write(row.to_be_bytes(), value.as_slice())?;
    }
    Ok(ingestion)
}

#[derive(Clone, Copy)]
enum Finish {
    Plain,
    Verified { rate: u64 },
}

fn finish_in_memory(blob: bool, finish: Finish) -> lsm_tree::Result<Duration> {
    let tree = config(Path::new("/bench"), blob)
        .with_fs(MemFs::new())
        .open()?;
    if let Finish::Verified { rate } = finish {
        tree.compaction_rate_limiter().set_rate(rate);
    }
    let ingestion = prepared(&tree, MEMORY_MIB)?;
    let started = Instant::now();
    match finish {
        Finish::Plain => ingestion.finish()?,
        Finish::Verified { .. } => ingestion.finish_verified()?,
    };
    Ok(started.elapsed())
}

fn time_of_the_finish() -> lsm_tree::Result<()> {
    let arms = [
        ("finish", Finish::Plain),
        ("verified, no rate", Finish::Verified { rate: 0 }),
        (
            "verified, rate never waits",
            Finish::Verified { rate: NEVER_WAITS },
        ),
    ];
    for (kind, blob) in [("tables", false), ("blob files", true)] {
        let mut times = arms.map(|_| Vec::with_capacity(MEMORY_ROUNDS));
        // Arms alternate, so a slow spell of the host falls on all of them.
        for _ in 0..MEMORY_ROUNDS {
            for ((_, finish), times) in arms.iter().zip(&mut times) {
                times.push(finish_in_memory(blob, *finish)?);
            }
        }
        for ((arm, _), mut times) in arms.iter().zip(times) {
            times.sort_unstable();
            println!(
                "memory, {MEMORY_MIB} MiB of {kind}, {arm}: min {:?}, median {:?}",
                times[0],
                times[times.len() / 2],
            );
        }
    }
    Ok(())
}

/// Writes out and drops from the page cache every file under `folder`.
#[cfg(target_os = "linux")]
fn drop_page_cache(folder: &Path) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    for entry in std::fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_dir() {
            drop_page_cache(&path)?;
            continue;
        }
        let file = std::fs::File::open(&path)?;
        file.sync_all()?;
        // SAFETY: the descriptor is open for the whole call, which takes no
        // pointer.
        let failed =
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if failed != 0 {
            return Err(std::io::Error::from_raw_os_error(failed));
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
#[expect(clippy::unnecessary_wraps, reason = "the signature Linux needs")]
fn drop_page_cache(_folder: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Reads random rows of `tree` while `beside` runs; returns what each read
/// took and how long `beside` did.
fn reads_beside(
    tree: &AnyTree,
    seed: u64,
    beside: impl FnOnce() -> lsm_tree::Result<()>,
) -> lsm_tree::Result<(Vec<Duration>, Duration)> {
    let over = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut state = seed;
            let mut took = Vec::new();
            while !over.load(Relaxed) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let key = (state % rows(DISK_MIB)).to_be_bytes();
                let started = Instant::now();
                let value = tree.get(key, SeqNo::MAX)?;
                took.push(started.elapsed());
                assert!(value.is_some(), "every row was written");
            }
            Ok::<_, lsm_tree::Error>(took)
        });
        let started = Instant::now();
        let outcome = beside();
        let elapsed = started.elapsed();
        // Set on a failure too, or the reader would never end.
        over.store(true, Relaxed);
        let took = reader.join().expect("the reader does not panic")?;
        outcome.map(|()| (took, elapsed))
    })
}

fn reads_beside_the_finish() -> lsm_tree::Result<()> {
    let read_dir = tempfile::tempdir()?;
    let read = config(read_dir.path(), false).open()?;
    prepared(&read, DISK_MIB)?.finish()?;

    let arms = [
        ("alone", None),
        ("beside verified, no rate", Some(0)),
        ("beside verified, 64 MiB/s", Some(DISK_RATE)),
    ];
    let mut reads = arms.map(|_| Vec::new());
    let mut spans = arms.map(|_| Duration::ZERO);
    for round in 0..DISK_ROUNDS {
        for (at, (_, rate)) in arms.iter().enumerate() {
            // The same rows for every arm of a round, other ones each round.
            let seed = round as u64 + 1;
            let (took, span) = if let Some(rate) = rate {
                let dir = tempfile::tempdir()?;
                let tree = config(dir.path(), false).open()?;
                tree.compaction_rate_limiter().set_rate(*rate);
                let ingestion = prepared(&tree, DISK_MIB)?;
                drop_page_cache(dir.path())?;
                drop_page_cache(read_dir.path())?;
                reads_beside(&read, seed, || ingestion.finish_verified().map(|_| ()))?
            } else {
                drop_page_cache(read_dir.path())?;
                reads_beside(&read, seed, || {
                    std::thread::sleep(Duration::from_secs(1));
                    Ok(())
                })?
            };
            reads[at].extend(took);
            spans[at] += span;
        }
    }
    for (((arm, _), reads), span) in arms.iter().zip(reads).zip(spans) {
        println!(
            "disk, {DISK_MIB} MiB, point reads {arm}: {:.0} reads/s, {:?} per round",
            reads.len() as f64 / span.as_secs_f64(),
            span / DISK_ROUNDS as u32,
        );
        percentiles::report_percentiles(arm, reads);
    }
    Ok(())
}

fn main() -> lsm_tree::Result<()> {
    time_of_the_finish()?;
    reads_beside_the_finish()
}
