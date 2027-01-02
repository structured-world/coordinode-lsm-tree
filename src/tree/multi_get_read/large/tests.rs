// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

use super::{
    LargeRead, MIN_LEN, MIN_SHARE, Ordering, SHARING, Sharing, running, share, values_with, wanted,
};
use crate::blob_tree::{BlobSource, ValuePlan};
use crate::{
    AbstractTree, AnyTree, BlobTree, Cache, Config, KvSeparationOptions, SeqNo,
    SequenceNumberCounter,
};
use alloc::sync::Arc;

/// With [`KEYS`] of them, enough for every thread a read may run on after the
/// first, and for the last ones to lie in huge pages where the system has some.
const LEN: usize = 1 << 20;
const KEYS: u8 = 20;
const _: () = assert!(
    (KEYS as u64 - 1) * LEN as u64
        >= crate::runtime_config::RuntimeConfig::DEFAULT_READ_THREADS as u64 * MIN_SHARE
        && LEN >= MIN_LEN
);

fn open_as(
    folder: &std::path::Path,
    compression: crate::CompressionType,
) -> crate::Result<BlobTree> {
    let tree = Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(crate::fs::StdFs))
    .use_cache(Arc::new(Cache::with_capacity_bytes(1 << 20)))
    .with_kv_separation(Some(KvSeparationOptions::default()))
    .blob_compression(compression)
    .open()?;
    match tree {
        AnyTree::Blob(tree) => Ok(tree),
        AnyTree::Standard(_) => panic!("a tree with kv separation opens as a blob tree"),
    }
}

/// A tree in `folder` with a value for each of [`KEYS`] keys, its files read
/// into the page cache.
fn write(folder: &std::path::Path) -> crate::Result<BlobTree> {
    write_as(folder, crate::CompressionType::None)
}

fn write_as(
    folder: &std::path::Path,
    compression: crate::CompressionType,
) -> crate::Result<BlobTree> {
    let tree = open_as(folder, compression)?;
    for i in 0..KEYS {
        tree.insert([i], alloc::vec![i; LEN], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    for blob_file in tree.current_version().blob_files.iter() {
        std::fs::read(&blob_file.0.path)?;
    }
    // It locks its folder while it is open.
    drop(tree);
    open_as(folder, compression)
}

/// Whether the system tells what the page cache holds of `tree`'s values: one
/// that does not, as an emulated one, has none to be read in memory.
fn tells(tree: &BlobTree) -> crate::Result<bool> {
    for blob_file in tree.current_version().blob_files.iter() {
        let file = std::fs::File::open(&blob_file.0.path)?;
        if crate::table::tests::refuses_nowait(&file)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Breaks the stored value of `key`.
fn corrupt(tree: &BlobTree, key: u8) -> crate::Result<()> {
    for blob_file in tree.current_version().blob_files.iter() {
        let mut bytes = std::fs::read(&blob_file.0.path)?;
        let Some(at) = bytes.windows(64).position(|bytes| bytes == [key; 64]) else {
            panic!("the value is stored as it is");
        };
        if let Some(byte) = bytes.get_mut(at) {
            *byte ^= 0xFF;
        }
        std::fs::write(&blob_file.0.path, &bytes)?;
    }
    Ok(())
}

/// The reads of every key's value, and what they are read through.
fn with_reads<R>(
    tree: &BlobTree,
    read: impl FnOnce(&BlobSource, &crate::version::Version, &[LargeRead<'_>]) -> R,
) -> crate::Result<R> {
    let Some(source) = tree.index.blob_source() else {
        panic!("a blob tree has a value log");
    };
    let snapshot = tree.index.snapshot_for_read(SeqNo::MAX)?;
    let keys: alloc::vec::Vec<[u8; 1]> = (0..KEYS).map(|i| [i]).collect();
    let mut reads = alloc::vec::Vec::new();
    for (idx, key) in keys.iter().enumerate() {
        let Some(item) = tree.index.get_internal_entry(key, SeqNo::MAX)? else {
            panic!("key {idx} was written");
        };
        let item = item.into();
        let ValuePlan::Read(read) = source.plan_value(&snapshot.version, key, &item) else {
            panic!("the value of {idx} is one read");
        };
        reads.push(LargeRead {
            idx,
            key,
            item,
            read,
        });
    }
    Ok(read(&source, &snapshot.version, &reads))
}

/// A batch has work for a thread per value and per share of bytes, and wants no
/// more of them than a read may run on, the caller's among them.
#[test]
fn a_batch_wants_threads_for_its_work_within_the_limit() {
    let asked = |values, shares, most| wanted(values, shares * MIN_SHARE, most);
    assert_eq!(asked(100, 50, 4), 3);
    assert_eq!(asked(100, 50, 16), 15, "the limit");
    assert_eq!(asked(600, 1 << 12, 4), 3, "8 GiB");
    assert_eq!(asked(100, 3, 16), 2, "a share each");
    assert_eq!(asked(2, 50, 16), 1, "a value each");
    for (values, bytes, most) in [
        (100, 50 * MIN_SHARE, 1),
        (100, 50 * MIN_SHARE, 0),
        (100, 2 * MIN_SHARE - 1, 4),
        (1, 50 * MIN_SHARE, 4),
        (0, 0, 4),
    ] {
        let wants = wanted(values, bytes, most);
        assert_eq!(wants, 0, "{values} of {bytes} on {most}");
    }
}

/// Batches that ask for processors one after another get alike, whoever comes
/// first, and all there are go to a batch alone.
#[test]
fn idle_processors_are_shared_evenly_by_the_batches_read_at_once() {
    assert_eq!(share(7, 1), 7);
    assert_eq!(share(0, 1), 0);
    assert_eq!(share(0, 4), 0);
    let mut idle = 4;
    for asked in 0..4 {
        let taken = share(idle, 4);
        assert_eq!(taken, 1, "{asked}");
        idle -= taken;
    }
    assert_eq!(share(idle, 4), 0, "none is left");
}

/// A batch counts among those read at once until it is done.
#[test]
fn a_batch_is_counted_until_it_is_read() {
    let first = Sharing::begin();
    assert_eq!(first.batches(), 1);
    let second = Sharing::begin();
    assert_eq!(first.batches(), 2);
    drop(first);
    assert_eq!(second.batches(), 1);
    drop(second);
    assert_eq!(SHARING.load(Ordering::Relaxed), 0);
}

/// The threads a tree lets a read run on are those its configuration says, and
/// a change of it holds for the reads that begin after.
#[test]
fn a_blob_source_reads_on_the_threads_its_tree_is_set_to() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let AnyTree::Blob(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(KvSeparationOptions::default()))
    .read_threads(7)
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    let threads = || tree.index.blob_source().map(|source| source.read_threads);
    assert_eq!(threads(), Some(7));
    tree.update_runtime_config(|runtime| runtime.read_threads = 1)?;
    assert_eq!(threads(), Some(1));
    Ok(())
}

/// Every value comes back in the place of its read, whether other threads take
/// some of them or every processor is taken.
#[test]
fn large_values_in_memory_with_and_without_idle_processors_are_all_read() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    let tree = write(folder.path())?;
    if !tells(&tree)? {
        return Ok(());
    }
    for idle in [0, 1, 8] {
        let values = with_reads(&tree, |source, version, reads| {
            values_with(source, version, reads, || idle)
        })?;
        assert_eq!(values.len(), usize::from(KEYS));
        for (i, value) in (0..KEYS).zip(&values) {
            let expected = alloc::vec![i; LEN];
            assert_eq!(value.as_deref(), Some(&expected[..]), "{idle}: {i}");
        }
        assert_eq!(SHARING.load(Ordering::Relaxed), 0, "{idle}: none is read");
    }
    // Too few bytes for another thread: the system is not asked of its load.
    let values = with_reads(&tree, |source, version, reads| {
        let (few, _) = reads.split_at(3);
        values_with(source, version, few, || panic!("no need to ask"))
    })?;
    assert_eq!(values.iter().flatten().count(), 3);
    Ok(())
}

/// A value stored as it is counts with what is read of it, a compressed one
/// with what it is decompressed to on top: both are written.
#[cfg(feature = "lz4")]
#[test]
fn the_work_of_a_compressed_value_is_its_read_and_its_decompressing() -> crate::Result<()> {
    for compression in [crate::CompressionType::None, crate::CompressionType::Lz4] {
        let folder = crate::table::tests::build_disk_folder()?;
        let tree = write_as(folder.path(), compression)?;
        with_reads(&tree, |_, _, reads| {
            for large in reads {
                let decompressed = match compression {
                    crate::CompressionType::None => 0,
                    _ => LEN,
                };
                assert!(large.read.len > 0);
                assert_eq!(
                    large.work(),
                    (large.read.len + decompressed) as u64,
                    "{compression:?}"
                );
            }
        })?;
    }
    Ok(())
}

/// Compressed values are all read too, and lie in the memory the batch before
/// them left, whichever thread decompressed them: taken from a shard of its
/// own, a helping thread's share would be new memory every time.
#[cfg(all(feature = "lz4", not(feature = "bytes_1")))]
#[test]
fn a_batch_of_compressed_values_lies_in_the_memory_of_the_one_before() -> crate::Result<()> {
    // Within what is kept between batches, and work for more than one thread.
    const FEW: usize = 8;
    const { assert!(FEW * LEN < crate::DEFAULT_READ_BUFFER_SIZE) };
    const { assert!(((FEW - 1) * LEN) as u64 > 2 * MIN_SHARE) };
    let folder = crate::table::tests::build_disk_folder()?;
    let tree = write_as(folder.path(), crate::CompressionType::Lz4)?;
    if !tells(&tree)? {
        return Ok(());
    }
    for idle in [0, 8] {
        let lies_at = || {
            let values = with_reads(&tree, |source, version, reads| {
                let (few, _) = reads.split_at(FEW);
                assert!(few.iter().all(LargeRead::is_compressed));
                values_with(source, version, few, || idle)
            })?;
            for (i, value) in (0..KEYS).zip(&values) {
                let expected = alloc::vec![i; LEN];
                assert_eq!(value.as_deref(), Some(&expected[..]), "{idle}: {i}");
            }
            let mut at: alloc::vec::Vec<_> = values
                .iter()
                .flatten()
                .map(|value| value.as_ptr())
                .collect();
            at.sort_unstable();
            crate::Result::Ok(at)
        };
        let before = lies_at()?;
        assert_eq!(before.len(), FEW, "{idle}");
        assert_eq!(lies_at()?, before, "{idle}");
    }
    Ok(())
}

/// A value that does not check out is left out on either path, never handed
/// over broken or in another's place.
#[test]
fn a_corrupt_large_value_in_memory_is_not_returned() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    let tree = write(folder.path())?;
    corrupt(&tree, 7)?;
    for idle in [0, 1, 8] {
        let values = with_reads(&tree, |source, version, reads| {
            values_with(source, version, reads, || idle)
        })?;
        assert_eq!(values.get(7), Some(&None), "{idle}");
        for (i, value) in (0..KEYS).zip(&values) {
            if let Some(value) = value {
                assert_eq!(**value, alloc::vec![i; LEN][..], "{idle}: {i}");
            }
        }
    }
    let keys: alloc::vec::Vec<_> = (0..KEYS).map(|i| [i]).collect();
    assert!(tree.multi_get(&keys, SeqNo::MAX).is_err());
    Ok(())
}

/// A batch answers in the order its keys were asked, a key asked twice and one
/// never written among them.
#[test]
fn a_batch_of_large_values_with_a_repeated_key_answers_in_order() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    let tree = write(folder.path())?;
    let mut keys: alloc::vec::Vec<_> = (0..=KEYS).rev().map(|i| [i]).collect();
    keys.push([3]);
    let values = tree.multi_get(&keys, SeqNo::MAX)?;
    assert_eq!(values.len(), keys.len());
    for (&[key], value) in keys.iter().zip(values) {
        let expected = (key < KEYS).then(|| alloc::vec![key; LEN]);
        assert_eq!(value.as_deref(), expected.as_deref(), "{key}");
    }
    Ok(())
}

/// The running threads are read out of what the system says, this one at least
/// among them, and out of nothing else.
#[test]
fn running_threads_of_a_loadavg_are_the_first_of_its_fourth_field() {
    assert_eq!(running("0.20 0.18 0.12 3/80 11206\n"), Some(3));
    for text in [
        "",
        "0.20 0.18 0.12",
        "0.20 0.18 0.12 3 11206",
        "a b c d/80 1",
    ] {
        assert_eq!(running(text), None, "{text}");
    }
    let Ok(now) = std::fs::read_to_string("/proc/loadavg") else {
        panic!("the system tells its load");
    };
    assert!(running(&now).is_some_and(|running| running > 0), "{now}");
}
