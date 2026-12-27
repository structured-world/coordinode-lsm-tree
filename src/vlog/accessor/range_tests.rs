// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What reads of byte ranges of a chunked value ask of the file.

use crate::config::BlobCacheFill;
use crate::fs::{Fault, FaultFs, FaultInjector, FaultOp, FaultRule, StdFs};
use crate::{
    AbstractTree, AnyTree, BlobTree, CompressionType, Config, KvSeparationOptions, SeqNo,
    SequenceNumberCounter,
};
use alloc::sync::Arc;
use test_log::test;

const CHUNK: usize = 64 * 1_024;
const LEN: usize = 32 * CHUNK;
const FILLS: [BlobCacheFill; 2] = [BlobCacheFill::Always, BlobCacheFill::Never];

/// A reopened tree of one value of [`LEN`] bytes in chunks of [`CHUNK`], its
/// head read before, and the injector counting the reads of its files.
fn tree_of_chunks(
    folder: &std::path::Path,
    fill: BlobCacheFill,
    compression: CompressionType,
) -> crate::Result<(BlobTree, Vec<u8>, Arc<FaultInjector>)> {
    let config = || {
        Config::new(
            folder,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .blob_compression(compression)
        .blob_cache_fill(fill)
        .with_kv_separation(Some(KvSeparationOptions::default().chunk_size(
            core::num::NonZeroU32::new(u32::try_from(CHUNK).expect("fits")).expect("not zero"),
        )))
    };
    let value: Vec<u8> = (0..LEN).map(|i| (i / 7 % 251) as u8).collect();
    {
        let tree = config().open()?;
        tree.insert("k", &value, 0);
        tree.flush_active_memtable(0)?;
    }
    let fs = FaultFs::new(StdFs);
    let injector = fs.injector();
    let AnyTree::Blob(tree) = config().with_shared_fs(Arc::new(fs)).open()? else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    tree.get_range("k", 0..0, SeqNo::MAX)?.expect("present");
    injector.clear();
    Ok((tree, value, injector))
}

fn part(tree: &BlobTree, from: usize, to: usize) -> crate::Result<crate::UserValue> {
    Ok(tree
        .get_range("k", from as u64..to as u64, SeqNo::MAX)?
        .expect("present"))
}

fn compressions() -> Vec<CompressionType> {
    vec![
        CompressionType::None,
        #[cfg(feature = "lz4")]
        CompressionType::Lz4,
    ]
}

/// A range over many chunks reads each once: in one request for them all where
/// none is kept, and where they are cached each by its own, into the memory it
/// is kept in.
#[test]
fn a_range_across_chunks_reads_each_once() -> crate::Result<()> {
    for compression in compressions() {
        for fill in FILLS {
            let folder = tempfile::tempdir()?;
            let (tree, value, injector) = tree_of_chunks(folder.path(), fill, compression)?;
            let (from, to) = (CHUNK + 5, 9 * CHUNK + 7);
            assert_eq!(*part(&tree, from, to)?, value[from..to]);
            let requests = match fill {
                // The head is read again where nothing is cached.
                BlobCacheFill::Never => 2,
                BlobCacheFill::Always => 9,
            };
            assert_eq!(injector.read_count(), requests, "{fill:?} {compression:?}");
        }
    }
    Ok(())
}

/// Chunks the cache holds are not read again, those it lacks on each side of
/// them are read once each, and none is kept inside what the reader got.
#[test]
fn a_range_reads_only_the_chunks_the_cache_lacks() -> crate::Result<()> {
    for compression in compressions() {
        let folder = tempfile::tempdir()?;
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Always, compression)?;
        part(&tree, 5 * CHUNK, 5 * CHUNK + 1)?;
        injector.clear();
        let read = part(&tree, 0, 12 * CHUNK)?;
        assert_eq!(*read, value[..12 * CHUNK]);
        assert_eq!(injector.read_count(), 11, "{compression:?}");

        injector.clear();
        let held = read.as_ptr_range();
        for chunk in 0..12 {
            let from = chunk * CHUNK + 9;
            let again = part(&tree, from, from + 100)?;
            assert_eq!(*again, value[from..from + 100]);
            assert!(!held.contains(&again.as_ptr()), "chunk {chunk}");
        }
        assert_eq!(injector.read_count(), 0, "every chunk is cached");
    }
    Ok(())
}

/// A value read whole after a range of it was cached asks once for each run
/// of chunks it lacks, compressed ones too.
#[test]
fn a_whole_read_asks_once_for_each_run_of_chunks_it_lacks() -> crate::Result<()> {
    for compression in compressions() {
        let folder = tempfile::tempdir()?;
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Always, compression)?;
        part(&tree, 5 * CHUNK, 5 * CHUNK + 1)?;
        injector.clear();
        assert_eq!(*tree.get("k", SeqNo::MAX)?.expect("present"), value[..]);
        assert_eq!(injector.read_count(), 2, "{compression:?}");
    }
    Ok(())
}

/// A value read in order has its next chunks asked for ahead, each once, so
/// a chunk does not wait for the device when the reader comes to it.
#[test]
fn a_value_read_in_order_is_read_ahead() -> crate::Result<()> {
    for step in [4_096, CHUNK, 3 * CHUNK] {
        for fill in FILLS {
            let folder = tempfile::tempdir()?;
            let (tree, value, injector) =
                tree_of_chunks(folder.path(), fill, CompressionType::None)?;
            for from in (0..LEN).step_by(step) {
                let to = (from + step).min(LEN);
                assert_eq!(*part(&tree, from, to)?, value[from..to]);
            }
            let ahead = injector.prefetches_for("blobs");
            assert!(
                ahead.is_sorted_by(|a, b| a.0 + a.1 <= b.0),
                "no byte asked for twice: {ahead:?}"
            );
            let bytes: u64 = ahead.iter().map(|&(_, len)| len).sum();
            assert!(
                bytes as usize >= LEN - 2 * step.max(CHUNK),
                "step {step} {fill:?}: {bytes} bytes ahead of {LEN}"
            );
            assert!(bytes as usize <= LEN);
        }
    }
    Ok(())
}

/// Reads that jump about a value ask for nothing ahead: it would be read for
/// nobody.
#[test]
fn a_value_read_out_of_order_is_not_read_ahead() -> crate::Result<()> {
    for fill in FILLS {
        let folder = tempfile::tempdir()?;
        let (tree, value, injector) = tree_of_chunks(folder.path(), fill, CompressionType::None)?;
        for i in 0..64 {
            let from = i * 13 % 32 * CHUNK + 100;
            assert_eq!(*part(&tree, from, from + 4_096)?, value[from..from + 4_096]);
        }
        assert!(injector.prefetches_for("blobs").is_empty(), "{fill:?}");
    }
    Ok(())
}

/// Chunks that are cached and out of the page cache are asked of the device as
/// a whole before the first is read, so they do not wait for it one after
/// another; chunks the page cache holds are asked for by their reads alone.
#[cfg(target_os = "linux")]
#[test]
fn cached_chunks_read_cold_are_asked_of_the_device_at_once() -> crate::Result<()> {
    use crate::fs::FsFile as _;

    let folder = crate::table::tests::build_disk_folder()?;
    let (tree, value, injector) =
        tree_of_chunks(folder.path(), BlobCacheFill::Always, CompressionType::None)?;
    let path = std::fs::read_dir(folder.path().join("blobs"))?
        .next()
        .expect("the flush wrote a blob file")?
        .path();
    let file = std::fs::File::open(&path)?;
    file.sync_all()?;
    if !crate::table::tests::evicts(&file)? {
        return Ok(());
    }
    let read = |chunk: usize| -> crate::Result<Vec<(u64, u64)>> {
        injector.clear();
        let (from, to) = (chunk * CHUNK, (chunk + 3) * CHUNK);
        let got = injector.lending_descriptors(|| part(&tree, from, to))?;
        assert_eq!(*got, value[from..to]);
        assert_eq!(injector.read_count(), 3, "each chunk once");
        Ok(injector.prefetches_for("blobs"))
    };

    file.hint(crate::fs::FileHint::WriteOnce)?;
    let asked = read(20)?;
    assert_eq!(asked.len(), 1, "at once: {asked:?}");
    assert!(
        asked.iter().all(|&(_, len)| len >= 3 * CHUNK as u64),
        "all of them: {asked:?}"
    );

    std::fs::read(&path)?;
    assert_eq!(read(8)?, [] as [(u64, u64); 0], "held by the page cache");
    Ok(())
}

/// A value the page cache holds is read in order with nothing asked for ahead;
/// where the reader comes to a part it does not hold, asking starts there. One
/// it holds nothing of is asked for ahead but for its first reads, though each
/// read brings in the page its last chunk shares with the next.
#[cfg(target_os = "linux")]
#[test]
fn a_value_is_read_ahead_where_the_page_cache_does_not_hold_it() -> crate::Result<()> {
    use crate::fs::FsFile as _;
    use std::io::Read as _;

    for step in [4_096, CHUNK, 3 * CHUNK] {
        let held_of = [u64::MAX, LEN as u64 / 2, 0];
        for (fill, held) in FILLS
            .into_iter()
            .flat_map(|fill| held_of.map(|held| (fill, held)))
        {
            let folder = crate::table::tests::build_disk_folder()?;
            let (tree, value, injector) =
                tree_of_chunks(folder.path(), fill, CompressionType::None)?;
            let path = std::fs::read_dir(folder.path().join("blobs"))?
                .next()
                .expect("the flush wrote a blob file")?
                .path();
            let file = std::fs::File::open(&path)?;
            file.sync_all()?;
            if !crate::table::tests::evicts(&file)? {
                return Ok(());
            }
            // Read ahead by the kernel, half of so small a file would be all.
            file.hint(crate::fs::FileHint::Random)?;
            (&file).take(held).read_to_end(&mut Vec::new())?;
            assert_eq!(
                crate::file::is_cold(&file, LEN as u64 / 2 + 4_096),
                held != u64::MAX
            );

            injector.lending_descriptors(|| -> crate::Result<()> {
                for from in (0..LEN).step_by(step) {
                    let to = (from + step).min(LEN);
                    assert_eq!(*part(&tree, from, to)?, value[from..to]);
                }
                Ok(())
            })?;
            let asked = injector.prefetches_for("blobs");
            let bytes: u64 = asked.iter().map(|&(_, len)| len).sum();
            let least = match held {
                u64::MAX => 0,
                held => LEN as u64 - held - 2 * step.max(CHUNK) as u64,
            };
            assert!(bytes >= least, "step {step} {fill:?} {held}: {asked:?}");
            assert_eq!(asked.is_empty(), held == u64::MAX, "step {step} {fill:?}");
            // A read across the edge of the held part is asked for as a whole.
            assert!(
                asked.iter().all(|&(at, len)| at + len > held),
                "step {step} {fill:?}: {asked:?}"
            );
        }
    }
    Ok(())
}

/// A backend that refuses to read ahead fails no read.
#[test]
fn a_refused_read_ahead_fails_no_read() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (tree, value, injector) =
        tree_of_chunks(folder.path(), BlobCacheFill::Never, CompressionType::None)?;
    injector.arm(FaultRule::new(
        FaultOp::Prefetch,
        Fault::Error(crate::io::ErrorKind::PermissionDenied),
    ));
    for from in (0..LEN).step_by(CHUNK) {
        assert_eq!(*part(&tree, from, from + CHUNK)?, value[from..from + CHUNK]);
    }
    assert_ne!(injector.prefetches_for("blobs"), [] as [(u64, u64); 0]);
    Ok(())
}

/// A read of chunks that fails at any of them is the reader's error and leaves
/// no load registered; the next read asks for the failed chunk and those after
/// it alone, as the ones read before it are whole and cached.
#[test]
fn a_failed_read_of_chunks_is_reported_and_leaves_no_load_behind() -> crate::Result<()> {
    for read_before in 0..4 {
        let folder = tempfile::tempdir()?;
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Always, CompressionType::None)?;
        injector.arm(
            FaultRule::new(
                FaultOp::ReadAt,
                Fault::Error(crate::io::ErrorKind::PermissionDenied),
            )
            .on_path("blobs")
            .skip(read_before),
        );
        assert!(
            tree.get_range("k", 0..4 * CHUNK as u64, SeqNo::MAX)
                .is_err(),
            "after {read_before}"
        );
        assert_eq!(tree.index.config.cache.loads_in_flight(), 0);
        injector.clear();
        assert_eq!(*part(&tree, 0, 4 * CHUNK)?, value[..4 * CHUNK]);
        assert_eq!(injector.read_count() as u64, 4 - read_before);
    }
    Ok(())
}

/// A range over chunks one request read, stored as they are, is a view of what
/// was read, and nothing is copied. Over chunks that are cached it is gathered
/// out of them, each byte of it copied once and none beside it. A range of
/// little of what was read is gathered too, so it does not hold the rest.
#[cfg(feature = "metrics")]
#[test]
fn a_range_copies_no_byte_twice() -> crate::Result<()> {
    for fill in FILLS {
        let folder = tempfile::tempdir()?;
        let (tree, value, _) = tree_of_chunks(folder.path(), fill, CompressionType::None)?;
        let gathered = |bytes: usize| match fill {
            BlobCacheFill::Never => 0,
            BlobCacheFill::Always => bytes as u64,
        };
        let copied = |from: usize, to: usize| -> crate::Result<u64> {
            let before = tree.metrics().bytes_copied();
            assert_eq!(*part(&tree, from, to)?, value[from..to]);
            Ok(tree.metrics().bytes_copied() - before)
        };
        assert_eq!(
            copied(5, 4 * CHUNK - 7)?,
            gathered(4 * CHUNK - 12),
            "{fill:?}"
        );
        // The value's last chunks, up to its end.
        assert_eq!(
            copied(LEN - 2 * CHUNK, LEN)?,
            gathered(2 * CHUNK),
            "{fill:?}"
        );
        let (from, to) = (7 * CHUNK - 10, 7 * CHUNK + 10);
        assert_eq!(copied(from, to)?, 20, "{fill:?}");
    }
    Ok(())
}
