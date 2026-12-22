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

/// A range over many chunks asks the file once for them all: read one chunk
/// at a time, each waited for the device in its turn.
#[test]
fn a_range_across_chunks_is_read_in_one_request() -> crate::Result<()> {
    for compression in compressions() {
        for fill in FILLS {
            let folder = tempfile::tempdir()?;
            let (tree, value, injector) = tree_of_chunks(folder.path(), fill, compression)?;
            let (from, to) = (CHUNK + 5, 9 * CHUNK + 7);
            assert_eq!(*part(&tree, from, to)?, value[from..to]);
            // The head is read again only where nothing is cached.
            let head = usize::from(fill == BlobCacheFill::Never);
            assert_eq!(injector.read_count(), head + 1, "{fill:?} {compression:?}");
        }
    }
    Ok(())
}

/// Chunks the cache holds are not read again: what is missing on each side of
/// them is one request, and the chunks cached out of a request keep none of it.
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
        assert_eq!(injector.read_count(), 2, "{compression:?}");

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

/// A failed read of a run of chunks is the reader's error, caches nothing and
/// leaves no load registered; the next read of them succeeds.
#[test]
fn a_failed_read_of_chunks_is_reported_and_leaves_nothing_behind() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (tree, value, injector) =
        tree_of_chunks(folder.path(), BlobCacheFill::Always, CompressionType::None)?;
    injector.arm(
        FaultRule::new(
            FaultOp::ReadAt,
            Fault::Error(crate::io::ErrorKind::PermissionDenied),
        )
        .on_path("blobs"),
    );
    assert!(
        tree.get_range("k", 0..4 * CHUNK as u64, SeqNo::MAX)
            .is_err()
    );
    assert_eq!(tree.index.config.cache.loads_in_flight(), 0);
    injector.clear();
    assert_eq!(*part(&tree, 0, 4 * CHUNK)?, value[..4 * CHUNK]);
    assert_eq!(injector.read_count(), 1);
    Ok(())
}

/// A range over chunks one request read, stored as they are, is a view of what
/// was read: nothing is copied but what the cache keeps. A range of little of
/// what was read is gathered, so it does not hold the rest.
#[cfg(feature = "metrics")]
#[test]
fn a_range_read_in_one_request_is_not_gathered() -> crate::Result<()> {
    for fill in FILLS {
        let folder = tempfile::tempdir()?;
        let (tree, value, _) = tree_of_chunks(folder.path(), fill, CompressionType::None)?;
        let kept = |chunks: usize| match fill {
            BlobCacheFill::Never => 0,
            BlobCacheFill::Always => chunks * CHUNK,
        };
        let copied = |from: usize, to: usize| -> crate::Result<u64> {
            let before = tree.metrics().bytes_copied();
            assert_eq!(*part(&tree, from, to)?, value[from..to]);
            Ok(tree.metrics().bytes_copied() - before)
        };
        assert_eq!(copied(5, 4 * CHUNK - 7)?, kept(4) as u64, "{fill:?}");
        // The value's last chunks, up to its end.
        assert_eq!(copied(LEN - 2 * CHUNK, LEN)?, kept(2) as u64, "{fill:?}");
        let (from, to) = (7 * CHUNK - 10, 7 * CHUNK + 10);
        assert_eq!(copied(from, to)?, kept(2) as u64 + 20, "{fill:?}");
    }
    Ok(())
}
