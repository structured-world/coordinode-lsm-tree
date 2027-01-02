// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

use super::{MultiGetRead, ValueReadOut};
use crate::tree::read_job::{BlockRequest, Job, ReadCtx, ReadMachine, ReadSink, Values};
use crate::{
    AbstractTree, AnyTree, BlobTree, Cache, Config, KvSeparationOptions, SeqNo,
    SequenceNumberCounter, UserValue,
};
use alloc::sync::Arc;

const KEYS: u8 = 16;
const LEN: usize = 4 * 1_024;

/// Opens the tree in `folder` on the standard file system, whose queue makes
/// a call of each read, with a cache of its own, so nothing is cached: each
/// value in a frame of its own if `framed`, packed with others otherwise.
fn open(folder: &std::path::Path, framed: bool) -> crate::Result<BlobTree> {
    let options = KvSeparationOptions::default();
    let options = if framed {
        options.block_size(0)
    } else {
        options
    };
    let tree = Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(crate::fs::StdFs))
    .use_cache(Arc::new(Cache::with_capacity_bytes(16 << 20)))
    .with_kv_separation(Some(options))
    .blob_compression(crate::CompressionType::None)
    .open()?;
    match tree {
        AnyTree::Blob(tree) => Ok(tree),
        AnyTree::Standard(_) => panic!("a tree with kv separation opens as a blob tree"),
    }
}

/// Writes the values of the tree in `folder` and brings its files into the
/// page cache. Returns whether the system tells what that holds: one that does
/// not, as an emulated one, has no value to be read in place.
fn write(folder: &std::path::Path, framed: bool) -> crate::Result<bool> {
    let tree = open(folder, framed)?;
    for i in 0..KEYS {
        tree.insert([i], [i; LEN], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let version = tree.current_version();
    for table in version.iter_tables() {
        std::fs::read(&*table.path)?;
    }
    let mut tells = true;
    for blob_file in version.blob_files.iter() {
        std::fs::read(&blob_file.0.path)?;
        let file = std::fs::File::open(&blob_file.0.path)?;
        tells &= !crate::table::tests::refuses_nowait(&file)?;
    }
    Ok(tells)
}

/// Counts what a read asks of its driver, which reads on the calling thread.
#[derive(Default)]
struct Asked {
    jobs: usize,
    reads: usize,
}

impl<'a> ReadSink<'a> for Asked {
    fn job(&mut self, _: Job) {
        self.jobs += 1;
    }

    fn read(&mut self, _: BlockRequest<'a>) {
        self.reads += 1;
    }

    fn reads_in_memory(&self) -> bool {
        true
    }
}

/// The context of a multi-get of `keys`.
fn context(tree: &BlobTree, keys: Vec<[u8; 1]>) -> crate::Result<ReadCtx<[u8; 1]>> {
    let Some(source) = tree.index.blob_source() else {
        panic!("a blob tree has a value log");
    };
    Ok(ReadCtx {
        super_version: tree.index.snapshot_for_read(SeqNo::MAX)?,
        keys,
        seqno: SeqNo::MAX,
        comparator: crate::comparator::default_comparator(),
        merge_operator: None,
        merge_base: Some(source.clone()),
        values: Values::Blob(source),
        metadata_budget: crate::config::DEFAULT_MULTI_GET_METADATA_BUDGET,
    })
}

/// What a multi-get of `keys` answers in its first pass, `None` if it goes on,
/// and how many jobs and reads that pass asks for.
#[expect(clippy::type_complexity, reason = "an answer and two counts")]
fn first_pass(
    tree: &BlobTree,
    keys: Vec<[u8; 1]>,
) -> crate::Result<(Option<crate::Result<Vec<Option<UserValue>>>>, usize, usize)> {
    let ctx = context(tree, keys)?;
    let mut asked = Asked::default();
    let answer = MultiGetRead::new(&ctx).pump(&mut asked);
    Ok((answer, asked.jobs, asked.reads))
}

/// Separated values the page cache holds are read where they are planned: the
/// batch is answered in its first pass, with no job and no queued read.
#[test]
fn a_batch_of_values_in_the_page_cache_is_answered_in_one_pass() -> crate::Result<()> {
    for framed in [false, true] {
        // Not a file system of memory, which may refuse to tell.
        let folder = crate::table::tests::build_disk_folder()?;
        if !write(folder.path(), framed)? {
            return Ok(());
        }
        let tree = open(folder.path(), framed)?;
        let (answer, jobs, reads) = first_pass(&tree, (0..=KEYS).map(|i| [i]).collect())?;
        assert_eq!((jobs, reads), (0, 0), "framed {framed}");
        let Some(answer) = answer else {
            panic!("framed {framed}: the first pass answers");
        };
        for (i, found) in (0..).zip(answer?) {
            let expected = (i < KEYS).then_some([i; LEN]);
            assert_eq!(found.as_deref(), expected.as_ref().map(|v| &v[..]), "{i}");
        }
    }
    Ok(())
}

/// The values of a batch in one compressed block are taken out of one decode of
/// it, though the cache keeps none: decoded for each, a block would cost the
/// batch as many times as it holds values of it. Whether the block is a small
/// read or a large one.
#[cfg(feature = "lz4")]
#[test]
fn values_of_one_block_the_cache_does_not_keep_are_decoded_once() -> crate::Result<()> {
    // All of them in one block, compressed to little or not at all.
    let small = |i: u8| alloc::vec![i; LEN];
    let large = |i: u8| {
        let mut state = 0x9E37_79B9_7F4A_7C15 ^ u64::from(i);
        crate::table::tests::incompressible(&mut state, LEN)
    };
    for (name, value) in [
        ("small", &small as &dyn Fn(u8) -> Vec<u8>),
        ("large", &large),
    ] {
        let folder = crate::table::tests::build_disk_folder()?;
        let open = || -> crate::Result<BlobTree> {
            let tree = Config::new(
                folder.path(),
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(Arc::new(crate::fs::StdFs))
            .use_cache(Arc::new(Cache::with_capacity_bytes(0)))
            .with_kv_separation(Some(KvSeparationOptions::default().block_size(128 << 10)))
            .blob_compression(crate::CompressionType::Lz4)
            .open()?;
            match tree {
                AnyTree::Blob(tree) => Ok(tree),
                AnyTree::Standard(_) => panic!("a tree with kv separation opens as a blob tree"),
            }
        };
        {
            let tree = open()?;
            for i in 0..KEYS {
                tree.insert([i], value(i), u64::from(i));
            }
            tree.flush_active_memtable(0)?;
        }
        let tree = open()?;
        for blob_file in tree.current_version().blob_files.iter() {
            std::fs::read(&blob_file.0.path)?;
            let file = std::fs::File::open(&blob_file.0.path)?;
            if crate::table::tests::refuses_nowait(&file)? {
                return Ok(());
            }
        }
        // Brings the table's blocks into the page cache.
        tree.get([0], SeqNo::MAX)?;

        let (answer, jobs, reads) = first_pass(&tree, (0..KEYS).rev().map(|i| [i]).collect())?;
        assert_eq!((jobs, reads), (0, 0), "{name}");
        let Some(answer) = answer else {
            panic!("{name}: the first pass answers");
        };
        let found: Vec<UserValue> = answer?.into_iter().rev().flatten().collect();
        assert_eq!(found.len(), usize::from(KEYS), "{name}");
        for (i, found) in (0..).zip(&found) {
            assert!(**found == *value(i), "{name}: {i}");
        }
        // The values of a decoded block lie in it one right behind the other.
        for pair in found.windows(2) {
            let [one, next] = pair else {
                panic!("windows of two");
            };
            assert_eq!(
                one.as_ptr_range().end,
                next.as_ptr(),
                "{name}: of one decode"
            );
        }
    }
    Ok(())
}

/// A key asked again takes the value read for it: a batch of values the page
/// cache holds is answered in its first pass all the same, whatever order the
/// keys come in. A large batch mostly repeats some key, and one that did was
/// once left to the queue whole.
#[test]
fn a_batch_with_a_repeated_key_in_the_page_cache_is_answered_in_one_pass() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    if !write(folder.path(), true)? {
        return Ok(());
    }
    for keys in [
        alloc::vec![[3], [5], [3]],
        alloc::vec![[3], [3], [5], [5], [5]],
        alloc::vec![[9], [KEYS], [2], [9], [KEYS], [2]],
    ] {
        let tree = open(folder.path(), true)?;
        let (answer, jobs, reads) = first_pass(&tree, keys.clone())?;
        assert_eq!((jobs, reads), (0, 0), "{keys:?}");
        let Some(answer) = answer else {
            panic!("{keys:?}: the first pass answers");
        };
        for (&[key], found) in keys.iter().zip(answer?) {
            let expected = (key < KEYS).then_some([key; LEN]);
            assert_eq!(found.as_deref(), expected.as_ref().map(|v| &v[..]), "{key}");
        }
    }
    Ok(())
}

/// A key asked again whose value is not to be had in place takes what the one
/// read queued for it brings, and fails as that does.
#[test]
fn a_repeated_key_left_to_the_queue_is_read_once() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    if !write(folder.path(), true)? {
        return Ok(());
    }
    let tree = open(folder.path(), true)?;
    corrupt_the_value_of_seven(&tree)?;

    let keys = alloc::vec![[7], [5], [7], [5]];
    let ctx = context(&tree, keys.clone())?;
    let mut read = MultiGetRead::new(&ctx);
    assert!(read.pump(&mut Asked::default()).is_none());
    assert_eq!(read.reads.iter().flatten().count(), 1, "one read of 7");
    assert_eq!(
        (read.jobs, read.waiters.len()),
        (1, 0),
        "nothing else waits"
    );
    let in_place: Vec<_> = read.results.iter().flatten().collect();
    assert_eq!(in_place, [&[5; LEN]], "5 once too");
    assert!(tree.multi_get(&keys, SeqNo::MAX).is_err());
    Ok(())
}

/// Breaks the stored value of the key 7 in every blob file of `tree`.
fn corrupt_the_value_of_seven(tree: &BlobTree) -> crate::Result<()> {
    for blob_file in tree.current_version().blob_files.iter() {
        let mut bytes = std::fs::read(&blob_file.0.path)?;
        let Some(at) = bytes.windows(64).position(|bytes| bytes == [7; 64]) else {
            panic!("the value is stored as it is");
        };
        if let Some(byte) = bytes.get_mut(at) {
            *byte ^= 0xFF;
        }
        std::fs::write(&blob_file.0.path, &bytes)?;
    }
    Ok(())
}

/// Values are read in key order, which is how a blob file keeps them, whatever
/// order the keys are asked in: the reads then go forward through the file.
/// The value that does not check out ends the reads in place, so the keys left
/// to the queue are it and those after it.
#[test]
fn values_in_the_page_cache_are_read_in_key_order() -> crate::Result<()> {
    let folder = crate::table::tests::build_disk_folder()?;
    if !write(folder.path(), true)? {
        return Ok(());
    }
    let tree = open(folder.path(), true)?;
    corrupt_the_value_of_seven(&tree)?;

    let keys = alloc::vec![[9], [5], [8], [6], [7]];
    let ctx = context(&tree, keys.clone())?;
    let mut read = MultiGetRead::new(&ctx);
    assert!(read.pump(&mut Asked::default()).is_none());
    let queued: Vec<_> = read
        .reads
        .iter()
        .flatten()
        .map(|read| match read {
            ValueReadOut::Blob(read) => ctx.keys.get(read.idx).copied(),
            ValueReadOut::MergeBlock { .. } => panic!("no key is merged"),
        })
        .collect();
    assert_eq!(queued, [Some([7]), Some([8]), Some([9])]);
    let answered: Vec<_> = read.results.iter().map(Option::is_some).collect();
    assert_eq!(answered, [false, true, false, true, false], "{keys:?}");
    Ok(())
}

/// A value whose bytes in the page cache do not check out is not answered from
/// them: the batch reads it on and fails as the single read does.
#[test]
fn a_corrupt_value_in_the_page_cache_fails_the_batch_as_it_fails_the_get() -> crate::Result<()> {
    for framed in [false, true] {
        let folder = crate::table::tests::build_disk_folder()?;
        write(folder.path(), framed)?;
        let tree = open(folder.path(), framed)?;
        corrupt_the_value_of_seven(&tree)?;

        let keys = alloc::vec![[6], [7], [8]];
        let (answer, jobs, _) = first_pass(&tree, keys.clone())?;
        assert!(answer.is_none(), "framed {framed}: the value is read on");
        assert_eq!(jobs, 1, "framed {framed}");
        let (Err(of_get), Err(of_batch)) =
            (tree.get([7], SeqNo::MAX), tree.multi_get(&keys, SeqNo::MAX))
        else {
            panic!("framed {framed}: a corrupt value is not returned");
        };
        assert_eq!(
            core::mem::discriminant(&of_get),
            core::mem::discriminant(&of_batch),
            "get: {of_get:?}, multi_get: {of_batch:?}"
        );
    }
    Ok(())
}
