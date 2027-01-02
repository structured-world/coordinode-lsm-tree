// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What reads of byte ranges of a chunked value ask of the file.

use super::{Accessor, AskAhead, ChunkLeads, Reader, chunks_span};
use crate::cache::{BlobFrameAt, ChunkClaim};
use crate::config::BlobCacheFill;
use crate::fs::{Fault, FaultFs, FaultInjector, FaultOp, FaultRule, StdFs};
use crate::vlog::blob_file::frame::FrameKind;
use crate::{
    AbstractTree, AnyTree, BlobTree, Cache, CompressionType, Config, KvSeparationOptions, SeqNo,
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
    let cache = Arc::new(Cache::with_capacity_bytes(16 << 20));
    tree_of_chunks_in(folder, fill, compression, &cache)
}

/// [`tree_of_chunks`], its blocks and values cached in `cache`.
fn tree_of_chunks_in(
    folder: &std::path::Path,
    fill: BlobCacheFill,
    compression: CompressionType,
    cache: &Arc<Cache>,
) -> crate::Result<(BlobTree, Vec<u8>, Arc<FaultInjector>)> {
    tree_of_chunks_on(FaultFs::new(StdFs), folder, fill, compression, cache)
}

/// [`tree_of_chunks_in`] read through `fs`.
fn tree_of_chunks_on(
    fs: FaultFs<impl crate::fs::Fs + 'static>,
    folder: &std::path::Path,
    fill: BlobCacheFill,
    compression: CompressionType,
    cache: &Arc<Cache>,
) -> crate::Result<(BlobTree, Vec<u8>, Arc<FaultInjector>)> {
    let value = write_chunks(folder, compression)?;
    let (tree, injector) = open_chunks(fs, folder, fill, compression, cache)?;
    Ok((tree, value, injector))
}

fn config_of_chunks(folder: &std::path::Path, compression: CompressionType) -> Config {
    Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .blob_compression(compression)
    .with_kv_separation(Some(KvSeparationOptions::default().chunk_size(
        core::num::NonZeroU32::new(u32::try_from(CHUNK).expect("fits")).expect("not zero"),
    )))
}

/// Writes the tree [`open_chunks`] opens, and returns its value.
fn write_chunks(folder: &std::path::Path, compression: CompressionType) -> crate::Result<Vec<u8>> {
    let value: Vec<u8> = (0..LEN).map(|i| (i / 7 % 251) as u8).collect();
    let tree = config_of_chunks(folder, compression).open()?;
    tree.insert("k", &value, 0);
    tree.flush_active_memtable(0)?;
    Ok(value)
}

/// The tree [`write_chunks`] wrote, read through `fs`, the value's head read
/// before.
fn open_chunks(
    fs: FaultFs<impl crate::fs::Fs + 'static>,
    folder: &std::path::Path,
    fill: BlobCacheFill,
    compression: CompressionType,
    cache: &Arc<Cache>,
) -> crate::Result<(BlobTree, Arc<FaultInjector>)> {
    let injector = fs.injector();
    let AnyTree::Blob(tree) = config_of_chunks(folder, compression)
        .blob_cache_fill(fill)
        .use_cache(Arc::clone(cache))
        .with_shared_fs(Arc::new(fs))
        .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    tree.get_range("k", 0..0, SeqNo::MAX)?.expect("present");
    injector.clear();
    Ok((tree, injector))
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

/// A batch asks the file for a large value as a single read does: cold in four
/// parts where the strategy splits, otherwise, and held by the page cache, in
/// one request.
#[cfg(target_os = "linux")]
#[test]
fn a_batch_reads_a_large_value_in_as_many_requests_as_a_get() -> crate::Result<()> {
    batch_requests_of_a_large_value(|| StdFs)
}

/// As above through a ring, which would take the cold value in one request.
#[cfg(io_uring_fs)]
#[test]
fn a_batch_on_a_ring_reads_a_large_value_in_as_many_requests_as_a_get() -> crate::Result<()> {
    if !crate::fs::is_io_uring_available() {
        eprintln!("no io_uring here: nothing to test");
        return Ok(());
    }
    batch_requests_of_a_large_value(|| crate::fs::IoUringFs::new().expect("io_uring is available"))
}

/// A batch reads what the page cache holds as it plans the value, by the file's
/// descriptor, so that no read is asked of the file.
#[cfg(target_os = "linux")]
fn batch_requests_of_a_large_value<F: crate::fs::Fs + 'static>(
    fs: impl Fn() -> F,
) -> crate::Result<()> {
    use crate::fs::FsFile as _;
    use crate::io_policy::IoStrategy;

    // Written once: each case reads it through a tree and a cache of its own.
    let folder = crate::table::tests::build_disk_folder()?;
    let value = write_chunks(folder.path(), CompressionType::None)?;
    for fill in FILLS {
        for splits in [true, false] {
            let read = |cold: bool, batched: bool| -> crate::Result<Option<usize>> {
                let (tree, injector) = open_chunks(
                    FaultFs::new(fs()),
                    folder.path(),
                    fill,
                    CompressionType::None,
                    &Arc::new(Cache::with_capacity_bytes(16 << 20)),
                )?;
                tree.index
                    .runtime_config
                    .set_io_strategy(IoStrategy::for_scheduler(splits).on_device(Some(false)));
                let version = tree.current_version();
                let blob_file = version.blob_files.iter().next().expect("one blob file");
                let file = std::fs::File::open(&blob_file.0.path)?;
                file.sync_all()?;
                if !crate::table::tests::evicts(&file)? {
                    return Ok(None);
                }
                if !cold {
                    std::fs::read(&blob_file.0.path)?;
                }
                file.hint(crate::fs::FileHint::Random)?;
                // The table's blocks are cached first: only the value is read.
                tree.index.get("k", SeqNo::MAX)?.expect("present");
                injector.clear();
                let got = injector.lending_descriptors(|| {
                    if batched {
                        // Three keys: fewer are read by single reads.
                        let mut got = tree.multi_get(["k", "none", "nor"], SeqNo::MAX)?;
                        assert_eq!(got.split_off(1), [None, None]);
                        Ok(got.pop().flatten())
                    } else {
                        tree.get("k", SeqNo::MAX)
                    }
                })?;
                assert_eq!(got.as_deref(), Some(&value[..]));
                Ok(Some(injector.read_count()))
            };
            for (cold, requests) in [(true, if splits { 4 } else { 1 }), (false, 1)] {
                let (Some(of_get), Some(of_batch)) = (read(cold, false)?, read(cold, true)?) else {
                    return Ok(());
                };
                assert_eq!(of_get, requests, "{fill:?}, cold {cold}, splits {splits}");
                let of_file = if cold { of_get } else { 0 };
                assert_eq!(of_batch, of_file, "{fill:?}, cold {cold}, splits {splits}");
            }
        }
    }
    Ok(())
}

/// Values that lie next to each other in their file are asked of the device as
/// one, in whatever order a batch asks for their keys, and each key still gets
/// its own.
#[test]
fn neighbouring_values_are_asked_for_as_one_in_whatever_order_they_are_asked() -> crate::Result<()>
{
    const VALUES: u8 = 8;
    let folder = tempfile::tempdir()?;
    let config = || {
        Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .blob_compression(CompressionType::None)
        .with_kv_separation(Some(KvSeparationOptions::default()))
    };
    {
        let tree = config().open()?;
        for i in 0..VALUES {
            tree.insert([i], vec![i; 16_384], 0);
        }
        tree.flush_active_memtable(0)?;
    }
    let fs = FaultFs::new(StdFs);
    let injector = fs.injector();
    let tree = config().with_shared_fs(Arc::new(fs)).open()?;
    injector.clear();
    // Coprime to the count, so each key once.
    let keys: Vec<[u8; 1]> = (0..VALUES).map(|i| [i * 5 % VALUES]).collect();
    for ([key], got) in keys.iter().zip(tree.multi_get(&keys, SeqNo::MAX)?) {
        assert_eq!(got.as_deref(), Some(&vec![*key; 16_384][..]));
    }
    let asked = injector.prefetches_for("blobs");
    let [(_, size)] = asked[..] else {
        panic!("one stretch: {asked:?}");
    };
    assert!(size >= u64::from(VALUES) * 16_384, "all of them: {asked:?}");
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

/// A batch takes a value all of whose chunks ranges of it left cached from
/// them, without a read, as a single read does.
#[test]
fn a_batch_takes_a_value_of_cached_chunks_without_a_read() -> crate::Result<()> {
    for compression in compressions() {
        let folder = tempfile::tempdir()?;
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Always, compression)?;
        for chunk in 0..LEN / CHUNK {
            part(&tree, chunk * CHUNK, chunk * CHUNK + 1)?;
        }
        // The table's blocks are cached first: only the value could be read.
        tree.index.get("k", SeqNo::MAX)?.expect("present");
        injector.clear();
        // Three keys: fewer are read by single reads.
        let got = tree.multi_get(["k", "none", "nor"], SeqNo::MAX)?;
        assert_eq!(got.first().and_then(Option::as_deref), Some(&value[..]));
        assert_eq!(got.get(1..), Some(&[None, None][..]));
        assert_eq!(injector.read_count(), 0, "{compression:?}");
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

/// The chunks of a value whose head is cached are read straight into the value
/// as a value of one frame is: cold in parts where the strategy splits, and
/// otherwise, or held by the page cache, in one request.
#[cfg(target_os = "linux")]
#[test]
fn cold_chunks_of_a_cached_head_are_read_in_parts_as_a_value_is() -> crate::Result<()> {
    use crate::fs::FsFile as _;
    use crate::io_policy::IoStrategy;

    for (splits, cold, requests) in [(true, true, 4), (true, false, 1), (false, true, 1)] {
        // On the disk under the build's own folder: a memory file system keeps
        // the pages a drop asks to free, and no read is cold.
        let folder = crate::table::tests::build_disk_folder()?;
        let fill = BlobCacheFill::Always;
        let (tree, value, injector) = tree_of_chunks(folder.path(), fill, CompressionType::None)?;
        tree.index
            .runtime_config
            .set_io_strategy(IoStrategy::for_scheduler(splits).on_device(Some(false)));
        let version = tree.current_version();
        let blob_file = version.blob_files.iter().next().expect("one blob file");
        let file = std::fs::File::open(&blob_file.0.path)?;
        file.sync_all()?;
        if !crate::table::tests::evicts(&file)? {
            return Ok(());
        }
        if !cold {
            std::fs::read(&blob_file.0.path)?;
        }
        file.hint(crate::fs::FileHint::Random)?;
        // The table's blocks are cached first: only the value is read.
        tree.index.get("k", SeqNo::MAX)?.expect("present");
        injector.clear();
        let got = injector.lending_descriptors(|| tree.get("k", SeqNo::MAX))?;
        assert_eq!(got.as_deref(), Some(&value[..]));
        assert_eq!(
            injector.read_count(),
            requests,
            "splits {splits}, cold {cold}"
        );
    }
    Ok(())
}

/// A value cached whole weighs what it keeps in memory: read at once and
/// handed out as it lies it keeps its head's table too, and put together out of
/// its chunks it keeps nothing of the head's read but a copy of its entries.
#[test]
fn a_value_cached_whole_weighs_the_table_it_keeps() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let fill = BlobCacheFill::Always;
    let (tree, value, _) = tree_of_chunks(folder.path(), fill, CompressionType::None)?;
    let cache = &tree.index.config.cache;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let id = tree.index.id();
    let at = BlobFrameAt {
        blob_file_id: blob_file.id(),
        frame: 0,
    };
    let head = cache.get_blob_frame(id, at).expect("read before");
    let (offset, head_len) = Reader::frame_span(blob_file, 0)?;
    let (_, end) = chunks_span(blob_file, 0, &(0..32))?;
    let stored = u32::try_from(end - offset).expect("fits");

    let (at_once, ..) = accessor(&version, fill)
        .whole_at_once(id, blob_file, at, offset, head_len, stored, cache)?;
    assert_eq!(at_once.header.kind, FrameKind::Single);
    assert_eq!(*at_once.payload, value[..]);
    assert_eq!(at_once.key(0), Some(&b"k"[..]));
    let kept = head.entries.len() + head.payload.len() + LEN;
    let weight = at_once.weight();
    assert!(weight >= kept as u64, "{weight} of {kept}");

    assert_eq!(*tree.get("k", SeqNo::MAX)?.expect("present"), value[..]);
    let gathered = cache.get_blob_frame(id, at).expect("cached whole");
    assert_eq!(gathered.header.kind, FrameKind::Single);
    assert_eq!(*gathered.entries, *head.entries);

    // Neither weighs more than what it was admitted by.
    assert!(weight.max(gathered.weight()) <= head.whole_weight());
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

/// A read that lands inside the chunk after the one read last does not go on
/// from it: it left out the bytes before it, and is by chance where scattered
/// reads of a value of a hundred chunks are once in a hundred. Nothing is asked
/// for ahead of it. One that starts where that chunk does goes on.
#[test]
fn a_read_inside_the_next_chunk_is_not_read_ahead() -> crate::Result<()> {
    for fill in FILLS {
        for (skipped, goes_on) in [(1, false), (CHUNK / 2, false), (0, true)] {
            for len in [100, 2 * CHUNK] {
                let folder = tempfile::tempdir()?;
                let (tree, value, injector) =
                    tree_of_chunks(folder.path(), fill, CompressionType::None)?;
                part(&tree, 4 * CHUNK, 4 * CHUNK + 100)?;
                let from = 5 * CHUNK + skipped;
                assert_eq!(*part(&tree, from, from + len)?, value[from..from + len]);
                let asked = injector.prefetches_for("blobs");
                assert_eq!(
                    !asked.is_empty(),
                    goes_on,
                    "{fill:?}, {skipped} skipped, {len} read: {asked:?}"
                );
            }
        }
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

/// An accessor of `version`'s blob files caching as `fill` says.
fn accessor(version: &crate::version::Version, fill: BlobCacheFill) -> Accessor<'_> {
    Accessor::new(
        &version.blob_files,
        fill,
        #[cfg(feature = "metrics")]
        None,
    )
}

/// A chunked value whose recorded length does not end where a frame does is
/// not read by that length: its head is, and then the chunks the head lists.
#[test]
fn a_value_recorded_with_a_length_that_ends_inside_a_frame_is_read_by_its_head() -> crate::Result<()>
{
    for compression in compressions() {
        let folder = tempfile::tempdir()?;
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Never, compression)?;
        let version = tree.current_version();
        let blob_file = version.blob_files.iter().next().expect("one blob file");
        let vhandle = crate::vlog::ValueHandle {
            blob_file_id: blob_file.id(),
            frame: 0,
            index: 0,
        };
        let got = accessor(&version, BlobCacheFill::Never)
            .get_stored(
                tree.index.id(),
                b"k",
                &vhandle,
                super::Stored::Frames(1),
                &tree.index.config.cache,
            )?
            .expect("present");
        assert_eq!(*got, value, "{compression:?}");
        assert_eq!(injector.read_count(), 2, "its head, then its chunks");
    }
    Ok(())
}

/// A chunk another read is loading is taken from it, not read again, and this
/// read caches it where its own policy says so though the other's did not;
/// the chunks after it are read as ever.
#[test]
fn a_chunk_another_read_loads_is_taken_from_it_and_cached() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let cache = Arc::new(
        Cache::with_capacity_bytes(16 << 20).with_load_coalescing_after(core::time::Duration::ZERO),
    );
    let (tree, value, injector) = tree_of_chunks_in(
        folder.path(),
        BlobCacheFill::Always,
        CompressionType::None,
        &cache,
    )?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let id = tree.index.id();
    let uncached = accessor(&version, BlobCacheFill::Never);
    let head = uncached.frame(id, blob_file, 0, None)?;
    let chunk = uncached.chunk_missed(id, blob_file, &head, 0, 0, None, None)?;
    let place = BlobFrameAt {
        blob_file_id: blob_file.id(),
        frame: 1,
    };
    let ChunkClaim::Lead(lead) = cache.claim_chunk(id, place) else {
        panic!("nothing else loads the chunk");
    };
    injector.clear();

    std::thread::scope(|scope| -> crate::Result<()> {
        let reader = scope.spawn(|| part(&tree, 5, 4 * CHUNK));
        while cache.load_waiters() < 1 {
            assert!(!reader.is_finished(), "the reader did not wait");
            std::thread::yield_now();
        }
        lead.publish(&cache, id, place, &Arc::new((*chunk).clone()), false);
        let got = reader.join().expect("the reader returns")?;
        assert_eq!(*got, value[5..4 * CHUNK]);
        Ok(())
    })?;
    assert_eq!(injector.read_count(), 3, "the three other chunks");
    assert!(cache.contains_blob_frame(id, place), "cached by the reader");
    assert_eq!(cache.loads_in_flight(), 0);
    Ok(())
}

/// A chunk taken from another read of it is cached by a read whose policy says
/// so, one that counts nothing too, and left alone by one whose does not.
#[test]
fn a_shared_chunk_is_cached_as_the_policy_of_the_read_that_takes_it_says() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (tree, _, _) = tree_of_chunks(folder.path(), BlobCacheFill::Always, CompressionType::None)?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let (id, cache) = (tree.index.id(), &tree.index.config.cache);
    let place = BlobFrameAt {
        blob_file_id: blob_file.id(),
        frame: 1,
    };
    let uncached = accessor(&version, BlobCacheFill::Never);
    let head = uncached.frame(id, blob_file, 0, None)?;
    let chunk = uncached.chunk_missed(id, blob_file, &head, 0, 0, None, None)?;
    let shared = Arc::new((*chunk).clone());
    for fill in [BlobCacheFill::Never, BlobCacheFill::Always] {
        accessor(&version, fill).take_shared(id, place, cache, &shared);
        assert_eq!(
            cache.contains_blob_frame(id, place),
            fill.fills(),
            "{fill:?}"
        );
    }
    Ok(())
}

/// A chunk another read caches while this one looks for it is either found or
/// this read's to load, never both, and none is left registered.
#[test]
fn a_chunk_cached_beside_the_look_for_it_is_found_or_led() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let cache = Arc::new(
        Cache::with_capacity_bytes(16 << 20).with_load_coalescing_after(core::time::Duration::ZERO),
    );
    let fill = BlobCacheFill::Always;
    let (tree, _, _) = tree_of_chunks_in(folder.path(), fill, CompressionType::None, &cache)?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let id = tree.index.id();
    let reader = accessor(&version, fill);
    let head = reader.frame(id, blob_file, 0, None)?;
    let chunk = reader.chunk_missed(id, blob_file, &head, 0, 0, None, None)?;
    let chunk = Arc::new((*chunk).clone());
    // A place of its own each round, none of them the file's.
    let frame = core::cell::Cell::new(1_000);
    crate::race::race_rounds(
        4_000,
        || {
            let place = BlobFrameAt {
                blob_file_id: blob_file.id(),
                frame: frame.replace(frame.get() + 1),
            };
            Ok(((place, Arc::clone(&chunk)), place))
        },
        |(place, chunk)| cache.insert_blob_frame(id, place, chunk),
        |place| {
            let mut leads = ChunkLeads::new();
            let found = reader.chunk_held(id, place, &cache, 0, &mut leads);
            (found, leads.len())
        },
        |(), (found, led)| {
            assert_eq!(led, usize::from(found.is_none()));
            assert!(found.is_none_or(|found| Arc::ptr_eq(&found, &chunk)));
            assert_eq!(cache.loads_in_flight(), 0);
            Ok(())
        },
    )
}

/// A read refused as one that does not wait has no later one tried so: what
/// the page cache holds is looked up instead. Chunks the file does not list
/// are not asked for, nor told to be.
#[test]
fn a_refused_read_that_does_not_wait_is_not_tried_again() -> crate::Result<()> {
    use crate::vlog::read_streams::AskWhen;

    let folder = tempfile::tempdir()?;
    let (tree, _, injector) =
        tree_of_chunks(folder.path(), BlobCacheFill::Never, CompressionType::None)?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let id = tree.index.id();
    let file = accessor(&version, BlobCacheFill::Never).file(id, blob_file)?;
    let head = BlobFrameAt {
        blob_file_id: blob_file.id(),
        frame: 0,
    };
    let streams = Cache::with_capacity_bytes(1 << 20);
    let note = |at: u32| {
        let chunk = u32::try_from(CHUNK).expect("fits");
        streams.note_chunks_read(id, head, &(at..at + 1), true, 32, chunk)
    };
    assert_eq!(note(0), None, "nothing read before it");
    streams.chunks_found_held(id, head, 0);
    assert_eq!(note(1).map(|ahead| ahead.when), Some(AskWhen::OnceItWaits));

    let ask = |chunks| AskAhead {
        streams: &streams,
        tree_id: id,
        head,
        last: 1,
        chunks,
    };
    Accessor::ask_waiting(blob_file, file.as_ref(), &ask(32..34), true);
    assert!(injector.prefetches_for("blobs").is_empty(), "past the last");
    let next = note(2).expect("read in order still");
    assert_eq!(next.when, AskWhen::UnlessHeld);

    Accessor::ask_waiting(blob_file, file.as_ref(), &ask(next.chunks.clone()), false);
    let (start, end) = chunks_span(blob_file, 0, &next.chunks)?;
    assert_eq!(injector.prefetches_for("blobs"), [(start, end - start)]);
    Ok(())
}

/// A read of a value's extent that finds no head there hands the frame out as
/// it is, holding its own bytes, with no chunks to it.
#[test]
fn an_extent_that_starts_with_no_head_is_its_one_frame() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let AnyTree::Blob(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(KvSeparationOptions::default()))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    let value = vec![7_u8; 100_000];
    tree.insert("k", &value, 0);
    tree.flush_active_memtable(0)?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let (offset, len) = Reader::frame_span(blob_file, 0)?;
    let at = BlobFrameAt {
        blob_file_id: blob_file.id(),
        frame: 0,
    };
    let (frame, chunks, area) = accessor(&version, BlobCacheFill::Always).whole_at_once(
        tree.index.id(),
        blob_file,
        at,
        offset,
        len,
        u32::try_from(len).expect("fits"),
        &tree.index.config.cache,
    )?;
    assert_eq!(frame.header.kind, FrameKind::Single);
    assert_eq!(*frame.payload, value[..]);
    assert!(chunks.is_empty() && area.is_none());
    Ok(())
}

/// A run read in parts at once whose file no longer tells what the page cache
/// holds of it is read chunk by chunk, the chunks after it asked for first.
#[cfg(target_os = "linux")]
#[test]
fn a_long_run_of_a_file_that_stops_telling_asks_for_what_follows_it() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    let fill = BlobCacheFill::Always;
    let (tree, value, injector) = tree_of_chunks(folder.path(), fill, CompressionType::None)?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let id = tree.index.id();
    let cache = &tree.index.config.cache;
    let file = std::fs::File::open(&blob_file.0.path)?;
    let (start, end) = chunks_span(blob_file, 0, &(0..2))?;
    if crate::file::holds(&file, start, end - start) != Some(true) {
        eprintln!("the page cache does not tell of what was just written: none to test");
        return Ok(());
    }
    let splitting = accessor(&version, fill).splitting(crate::table::util::ColdReads {
        parts: 4,
        solid: true,
    });
    let head = splitting.frame(id, blob_file, 0, None)?;
    let read = |chunks: core::ops::Range<usize>| -> crate::Result<()> {
        let (from, to) = (chunks.start * CHUNK, chunks.end * CHUNK);
        let range = from as u64..to as u64;
        let got =
            splitting.read_covering(id, blob_file, &head, 0, range, Some(cache), Some(cache))?;
        assert_eq!(*got, value[from..to]);
        Ok(())
    };
    injector.lending_descriptors(|| read(0..1).and_then(|()| read(1..2)))?;
    assert!(injector.prefetches_for("blobs").is_empty(), "held so far");

    injector.clear();
    read(2..18)?;
    assert_eq!(injector.read_count(), 16, "a read a chunk");
    let (after, _) = chunks_span(blob_file, 0, &(18..19))?;
    let asked = injector.prefetches_for("blobs");
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert_eq!(asked[0].0, after, "right after the run");
    Ok(())
}

/// A value whose head alone is cached is read whole in one request of its
/// chunks, and that read is timed as a load of them, so reads of them know
/// whether waiting for another's is worth it.
#[test]
fn a_whole_read_of_a_cached_head_is_one_request_and_is_timed() -> crate::Result<()> {
    use crate::inflight::override_load_sampling_on_this_thread as sample_loads;

    for compression in compressions() {
        let folder = tempfile::tempdir()?;
        sample_loads(Some(false));
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Always, compression)?;
        // The table's blocks, so the value's chunks alone are left to load.
        tree.get_range("k", 0..0, SeqNo::MAX)?.expect("present");
        let cache = &tree.index.config.cache;
        assert_eq!(cache.load_estimates_total(), 0, "nothing timed yet");
        sample_loads(Some(true));
        let got = tree.get("k", SeqNo::MAX);
        sample_loads(None);
        assert_eq!(*got?.expect("present"), value[..]);
        assert_eq!(injector.read_count(), 1, "{compression:?}");
        assert!(cache.load_estimates_total() > 0, "{compression:?}");
    }
    Ok(())
}

/// The chunks of a value too heavy to be cached whole, read with its head, are
/// each cached apart but for one the cache holds, which is taken from there;
/// fewer bytes than its chunks take are refused.
#[test]
fn chunks_read_with_their_head_are_cached_but_for_those_held() -> crate::Result<()> {
    for compression in compressions() {
        let folder = tempfile::tempdir()?;
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Always, compression)?;
        let cache = &tree.index.config.cache;
        let id = tree.index.id();
        part(&tree, 3 * CHUNK, 3 * CHUNK + 1)?;
        let version = tree.current_version();
        let blob_file = version.blob_files.iter().next().expect("one blob file");
        let place = |chunk: u32| BlobFrameAt {
            blob_file_id: blob_file.id(),
            frame: chunk + 1,
        };
        let held = cache.get_blob_frame(id, place(3)).expect("just read");

        let filling = accessor(&version, BlobCacheFill::Always);
        let head = filling.frame(id, blob_file, 0, None)?;
        let count = u32::try_from(LEN / CHUNK).expect("fits");
        let (start, end) = chunks_span(blob_file, 0, &(0..count))?;
        let bytes = std::fs::read(&blob_file.0.path)?;
        let area = crate::Slice::from(&bytes[start as usize..end as usize]);
        let at = BlobFrameAt {
            blob_file_id: blob_file.id(),
            frame: 0,
        };
        injector.clear();

        let short = area.slice(..area.len() - 1);
        let refused = filling.chunks_of_read(id, blob_file, &head, at, &short, cache);
        assert!(
            matches!(refused, Err(crate::Error::InvalidHeader(_))),
            "{refused:?}"
        );
        let got = filling.chunks_of_read(id, blob_file, &head, at, &area, cache)?;
        assert_eq!(*got, value[..], "{compression:?}");
        assert_eq!(injector.read_count(), 0, "out of the bytes given alone");
        let still = cache.get_blob_frame(id, place(3)).expect("held");
        assert!(Arc::ptr_eq(&still, &held), "the held chunk was replaced");
        assert!((0..count).all(|chunk| cache.contains_blob_frame(id, place(chunk))));
    }
    Ok(())
}

/// Chunks past those the head lists, and a held frame that is no chunk of it,
/// are refused before anything is read into the value.
#[test]
fn chunks_that_are_not_the_heads_are_refused() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (tree, _, injector) =
        tree_of_chunks(folder.path(), BlobCacheFill::Never, CompressionType::None)?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let id = tree.index.id();
    let accessor = accessor(&version, BlobCacheFill::Never);
    let head = accessor.frame(id, blob_file, 0, None)?;
    assert_eq!(head.header.kind, FrameKind::Head);
    injector.clear();

    let count = u32::try_from(LEN / CHUNK).expect("fits");
    let past = accessor.chunks(id, blob_file, &head, 0, &(count - 2..count + 1), None, None);
    assert!(matches!(past, Err(crate::Error::InvalidHeader(_))));

    let held = [Some(Arc::new((*head).clone()))];
    let whole = accessor.read_chunks_whole(id, blob_file, &head, 0, &held);
    assert!(
        matches!(whole, Err(crate::Error::InvalidHeader(_))),
        "{whole:?}"
    );
    assert_eq!(injector.read_count(), 0);
    Ok(())
}

/// Where the reader of a value the page cache holds comes to a part it does
/// not hold, a large read of it goes in parts at once, whether it is cached or
/// not, and the chunks after it are asked for before it waits. Chunks after
/// the read that the page cache holds are not asked for.
#[cfg(target_os = "linux")]
#[test]
fn a_cold_read_in_order_asks_only_for_what_is_not_held() -> crate::Result<()> {
    use crate::fs::FsFile as _;
    use std::os::unix::fs::FileExt as _;

    for (fill, rest_held) in FILLS.into_iter().flat_map(|f| [(f, false), (f, true)]) {
        let folder = crate::table::tests::build_disk_folder()?;
        let (tree, value, injector) = tree_of_chunks(folder.path(), fill, CompressionType::None)?;
        let version = tree.current_version();
        let blob_file = version.blob_files.iter().next().expect("one blob file");
        let id = tree.index.id();
        let streams = &tree.index.config.cache;
        let cache = fill.fills().then_some(&**streams);
        let splitting = accessor(&version, fill).splitting(crate::table::util::ColdReads {
            parts: 4,
            solid: true,
        });
        let head = splitting.frame(id, blob_file, 0, None)?;
        let read = |chunks: core::ops::Range<usize>| -> crate::Result<()> {
            let (from, to) = (chunks.start * CHUNK, chunks.end * CHUNK);
            let range = from as u64..to as u64;
            let got = injector.lending_descriptors(|| {
                splitting.read_covering(id, blob_file, &head, 0, range, cache, Some(streams))
            })?;
            assert_eq!(*got, value[from..to]);
            Ok(())
        };

        let file = std::fs::File::open(&blob_file.0.path)?;
        file.sync_all()?;
        if !crate::table::tests::evicts(&file)? {
            return Ok(());
        }
        // Read ahead by the kernel, more than what is read would be held.
        file.hint(crate::fs::FileHint::Random)?;
        let (held_from, _) = chunks_span(blob_file, 0, &(0..1))?;
        file.read_exact_at(&mut vec![0; 3 * CHUNK], held_from)?;
        read(0..1)?;
        read(1..2)?;
        assert!(injector.prefetches_for("blobs").is_empty(), "held so far");

        // Sixteen chunks are the least that is read in parts.
        file.hint(crate::fs::FileHint::WriteOnce)?;
        file.hint(crate::fs::FileHint::Random)?;
        let (rest, end) = chunks_span(blob_file, 0, &(18..32))?;
        if rest_held {
            file.read_exact_at(&mut vec![0; (end - rest) as usize], rest)?;
        }
        injector.clear();
        read(2..18)?;
        assert_eq!(injector.read_count(), 4, "{fill:?}: in four parts");
        let asked = injector.prefetches_for("blobs");
        if rest_held {
            assert!(asked.is_empty(), "{fill:?}: {asked:?}");
        } else {
            assert_eq!(asked.len(), 1, "{fill:?}: {asked:?}");
            assert_eq!(asked[0].0, rest, "{fill:?}: right after the read");
        }
    }
    Ok(())
}

/// Cached chunks read in order that the page cache holds are asked for by their
/// reads alone; the first of them it does not hold asks for the rest of its
/// run and for the chunks after it before it waits, wherever in the run it is.
#[cfg(target_os = "linux")]
#[test]
fn the_first_chunk_that_waits_asks_for_the_rest_of_its_run() -> crate::Result<()> {
    use crate::fs::FsFile as _;
    use std::os::unix::fs::FileExt as _;

    for held_of_run in 0..3 {
        let folder = crate::table::tests::build_disk_folder()?;
        let (tree, value, injector) =
            tree_of_chunks(folder.path(), BlobCacheFill::Always, CompressionType::None)?;
        let version = tree.current_version();
        let blob_file = version.blob_files.iter().next().expect("one blob file");
        let file = std::fs::File::open(&blob_file.0.path)?;
        file.sync_all()?;
        if !crate::table::tests::evicts(&file)? {
            return Ok(());
        }
        // Read ahead by the kernel, more than what is read would be held.
        file.hint(crate::fs::FileHint::Random)?;
        let (start, end) = chunks_span(blob_file, 0, &(0..9 + held_of_run))?;
        file.read_exact_at(&mut vec![0; (end - start) as usize], start)?;

        // A read of what is held, tried before one that waits, goes past the
        // injector: it counts the chunks read without that try, or in vain.
        if crate::table::tests::refuses_nowait(&file)? {
            eprintln!("the file system under the build refuses such reads: none to test");
            return Ok(());
        }
        let run = |at: usize, counted: usize| -> crate::Result<Vec<(u64, u64)>> {
            injector.clear();
            let (from, to) = (at * CHUNK, (at + 3) * CHUNK);
            let got = injector.lending_descriptors(|| part(&tree, from, to))?;
            assert_eq!(*got, value[from..to]);
            assert_eq!(injector.read_count(), counted, "chunks from {at}");
            Ok(injector.prefetches_for("blobs"))
        };
        // Known to be held from the second read on, which looks that up.
        for (at, counted) in [(0, 3), (3, 3), (6, 0)] {
            assert!(run(at, counted)?.is_empty(), "held at {at}");
        }
        let asked = run(9, 3 - held_of_run as usize)?;
        let (_, run_end) = chunks_span(blob_file, 0, &(9..12))?;
        let first = 9 + held_of_run;
        let (waits, _) = chunks_span(blob_file, 0, &(first..first + 1))?;
        // The run's last chunk is asked for by its own read.
        if held_of_run < 2 {
            assert_eq!(asked[0], (waits, run_end - waits), "{held_of_run} held");
        }
        assert_eq!(asked.len(), if held_of_run < 2 { 2 } else { 1 });
        assert_eq!(asked[asked.len() - 1].0, run_end, "the chunks after it");
    }
    Ok(())
}

/// A backend that refuses to be asked for a run of cold chunks at once fails
/// no read of them: each is read by its own request.
#[cfg(target_os = "linux")]
#[test]
fn a_refused_request_for_cold_chunks_fails_no_read() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    let (tree, value, injector) =
        tree_of_chunks(folder.path(), BlobCacheFill::Always, CompressionType::None)?;
    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("one blob file");
    let file = std::fs::File::open(&blob_file.0.path)?;
    file.sync_all()?;
    if !crate::table::tests::evicts(&file)? {
        return Ok(());
    }
    injector.arm(FaultRule::new(
        FaultOp::Prefetch,
        Fault::Error(crate::io::ErrorKind::PermissionDenied),
    ));
    let got = injector.lending_descriptors(|| part(&tree, 4 * CHUNK, 7 * CHUNK))?;
    assert_eq!(*got, value[4 * CHUNK..7 * CHUNK]);
    assert_eq!(injector.prefetches_for("blobs").len(), 1, "it was asked");
    assert_eq!(injector.read_count(), 3);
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
