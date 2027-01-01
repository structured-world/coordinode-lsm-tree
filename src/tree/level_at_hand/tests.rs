// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::{Lookup, resolve_at_hand};
use crate::config::{
    BlockSizePolicy, BloomConstructionPolicy, FilterAdvisor, FilterPolicy, FilterPolicyEntry,
};
use crate::table::at_hand::{AtHand, MemoryReads};
use crate::value::KeyVersion;
use crate::{AbstractTree, AnyTree, Cache, Config, SeqNo, SequenceNumberCounter, Table};
use alloc::sync::Arc;

const KEYS: u32 = 1_000;

fn key(i: u32) -> String {
    format!("key{i:06}")
}

fn hash(key: &str) -> u64 {
    crate::hash::hash64(key.as_bytes())
}

/// Opens the tree in `folder` with a cache of its own, so nothing is cached;
/// small blocks, so keys far apart lie in different ones; counting probes.
fn open(folder: &std::path::Path, cache: Cache) -> crate::Result<AnyTree> {
    Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(BlockSizePolicy::all(256))
    .filter_policy(FilterPolicy::all(FilterPolicyEntry::Bloom(
        BloomConstructionPolicy::BitsPerKey(1.0),
    )))
    .filter_advisor(Some(FilterAdvisor::new(u64::MAX)))
    .use_cache(Arc::new(cache))
    .open()
}

fn cache() -> Cache {
    Cache::with_capacity_bytes(16 << 20).with_row_cache(false)
}

fn tables(tree: &AnyTree) -> Vec<Table> {
    tree.current_version().iter_tables().cloned().collect()
}

/// What level `level` tells of `keys`, sorted, at `seqno`: the answers and
/// the positions of the keys it cannot tell.
fn at_hand(
    tree: &AnyTree,
    level_idx: usize,
    keys: &[String],
    seqno: SeqNo,
) -> (Vec<Option<KeyVersion>>, Vec<usize>) {
    let (results, cold, _) = at_hand_with_located(tree, level_idx, keys, seqno);
    (results, cold)
}

/// As [`at_hand`], with the positions of the keys it cannot tell whose data
/// block the locator names.
fn at_hand_with_located(
    tree: &AnyTree,
    level_idx: usize,
    keys: &[String],
    seqno: SeqNo,
) -> (Vec<Option<KeyVersion>>, Vec<usize>, Vec<usize>) {
    let version = tree.current_version();
    let Some(level) = version.level(level_idx) else {
        panic!("the version has the level");
    };
    let remaining: Vec<(usize, u64)> = keys
        .iter()
        .enumerate()
        .map(|(idx, key)| (idx, hash(key)))
        .collect();
    let mut results = alloc::vec![None; keys.len()];
    let not_told = resolve_at_hand(
        level,
        level_idx,
        &remaining,
        &Lookup {
            keys,
            comparator: tree.tree_config().comparator.as_ref(),
            seqno,
        },
        &mut results,
        &mut MemoryReads::of_level(false, keys.len()),
    );
    assert_eq!(
        not_told.answered,
        results.iter().filter(|found| found.is_some()).count(),
        "the answers it counts are the ones it gave"
    );
    let positions = |keys: &[(usize, u64)]| keys.iter().map(|&(idx, _)| idx).collect();
    let cold = positions(&not_told.keys);
    let located = positions(&not_told.located_keys);
    (results, cold, located)
}

/// The data block a locator names holds a key's newest versions only. A
/// snapshot below them is answered from the later block the index names, and
/// a key is counted once however many blocks it took.
#[test]
fn a_snapshot_below_the_located_block_reads_the_older_version() -> crate::Result<()> {
    // Each version overflows a block, so a key's two lie in different ones.
    let (old, new) = ("old".repeat(100), "new".repeat(100));
    let folder = tempfile::tempdir()?;
    {
        let tree = open(folder.path(), cache())?;
        for i in 0..KEYS {
            tree.insert(key(i), old.as_str(), 1);
            tree.insert(key(i), new.as_str(), 2);
        }
        tree.flush_active_memtable(0)?;
    }
    for (snapshot, expected) in [(2, &old), (SeqNo::MAX, &new)] {
        let tree = open(folder.path(), cache())?;
        // Brings the filter in, and one key's data blocks.
        tree.get(key(0), SeqNo::MAX)?;
        let keys: Vec<String> = (KEYS / 2..KEYS).map(key).collect();
        let (_, _, located) = at_hand_with_located(&tree, 0, &keys, snapshot);
        assert_eq!(located, (0..keys.len()).collect::<Vec<_>>());

        let [table] = <[Table; 1]>::try_from(tables(&tree)).unwrap_or_else(|_| panic!("one table"));
        let Some(stats) = table.probe_stats() else {
            panic!("the table counts its probes");
        };
        let before = (stats.probes(), stats.negatives());
        for (key, found) in keys.iter().zip(tree.multi_get(&keys, snapshot)?) {
            assert_eq!(found.as_deref(), Some(expected.as_bytes()), "{key}");
        }
        assert_eq!(
            (stats.probes() - before.0, stats.negatives() - before.1),
            (u64::from(KEYS / 2), 0),
            "(probes, negatives) at snapshot {snapshot}"
        );
    }
    Ok(())
}

/// Without a locator the cached index names the block of a key as it is looked
/// for, so an uncached one goes straight to its read: no filter is asked and no
/// index walked for it again. A key's version in a later block than the one
/// named, and a key the filter let through that no block holds, are answered
/// and counted as single reads do.
#[test]
fn an_uncached_block_the_cached_index_names_is_read_without_the_stages() -> crate::Result<()> {
    use crate::config::LocatorPolicy;

    // Each version overflows a block, so a key's two lie in different ones.
    let value = |i: u32, seqno: SeqNo| format!("{i}@{seqno}").repeat(60);
    let folder = tempfile::tempdir()?;
    let config = || {
        Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_size_policy(BlockSizePolicy::all(256))
        .filter_policy(FilterPolicy::all(FilterPolicyEntry::Bloom(
            BloomConstructionPolicy::BitsPerKey(1.0),
        )))
        .filter_advisor(Some(FilterAdvisor::new(u64::MAX)))
        .locator_policy(LocatorPolicy::disabled())
        .use_cache(Arc::new(cache()))
    };
    {
        let tree = config().open()?;
        for i in (0..KEYS).step_by(2) {
            tree.insert(key(i), value(i, 1), 1);
            tree.insert(key(i), value(i, 2), 2);
        }
        tree.flush_active_memtable(0)?;
    }
    let keys: Vec<String> = (KEYS / 2..KEYS).map(key).collect();
    for (snapshot, seen) in [(2, 1), (SeqNo::MAX, 2)] {
        let read = |batched: bool| -> crate::Result<_> {
            let tree = config().open()?;
            // Brings the filter and the index in, and one key's data blocks.
            tree.get(key(0), SeqNo::MAX)?;
            let (_, cold, located) = at_hand_with_located(&tree, 0, &keys, snapshot);
            assert!(cold.len() >= keys.len() / 2, "the keys held are not cached");
            assert_eq!(located, cold, "at {snapshot}");
            let [table] =
                <[Table; 1]>::try_from(tables(&tree)).unwrap_or_else(|_| panic!("one table"));
            let Some(stats) = table.probe_stats() else {
                panic!("the table counts its probes");
            };
            let before = (stats.probes(), stats.negatives());
            let found = if batched {
                tree.multi_get(&keys, snapshot)?
            } else {
                keys.iter()
                    .map(|key| tree.get(key, snapshot))
                    .collect::<crate::Result<_>>()?
            };
            let counted = (stats.probes() - before.0, stats.negatives() - before.1);
            Ok((found, counted))
        };
        let (of_gets, of_batch) = (read(false)?, read(true)?);
        assert_eq!(of_batch, of_gets, "at {snapshot}");
        for (i, found) in (KEYS / 2..KEYS).zip(&of_batch.0) {
            let expected = (i % 2 == 0).then(|| value(i, seen));
            assert_eq!(found.as_deref(), expected.as_deref().map(str::as_bytes));
        }
    }
    Ok(())
}

/// Blocks the page cache holds are read where the batch looks for them, whether
/// a locator or the index names them, and cached: a batch of a tree just
/// written leaves nothing to the stages, and one bound to a cache with no room
/// for its blocks answers all the same.
#[cfg(target_os = "linux")]
#[test]
fn a_batch_of_blocks_in_the_page_cache_is_told_without_the_stages() -> crate::Result<()> {
    for (capacity, runs) in [(16 << 20, 1), (16 << 20, 3), (1 << 10, 1)] {
        // Not a file system of memory, which may refuse to tell.
        let folder = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))?;
        let small = || Cache::with_capacity_bytes(capacity).with_row_cache(false);
        {
            let tree = open(folder.path(), cache())?;
            for seqno in 1..=runs {
                for i in (0..KEYS).step_by(2) {
                    tree.insert(key(i), format!("{i}@{seqno}"), seqno);
                }
                tree.flush_active_memtable(0)?;
            }
        }
        // One that does not tell, as an emulated one, leaves all to the stages.
        let mut tells = true;
        for table in tables(&open(folder.path(), cache())?) {
            std::fs::read(&*table.path)?;
            let file = std::fs::File::open(&*table.path)?;
            tells &= !crate::table::tests::refuses_nowait(&file)?;
        }
        let tree = open(folder.path(), small())?;
        let version = tree.current_version();
        let Some(level) = version.level(0) else {
            panic!("the version has the level");
        };
        let keys: Vec<String> = (0..KEYS).map(key).collect();
        let remaining: Vec<(usize, u64)> = keys
            .iter()
            .enumerate()
            .map(|(idx, key)| (idx, hash(key)))
            .collect();
        let mut results = alloc::vec![None; keys.len()];
        let not_told = resolve_at_hand(
            level,
            0,
            &remaining,
            &Lookup {
                keys: &keys,
                comparator: tree.tree_config().comparator.as_ref(),
                seqno: SeqNo::MAX,
            },
            &mut results,
            // As few as are read one by one on every file system.
            &mut MemoryReads::of_level(true, 1),
        );
        let found = results.iter().filter(|found| found.is_some()).count();
        assert_eq!(not_told.answered, found);
        assert_eq!(found > 0, tells, "{runs} runs, a cache of {capacity} bytes");
        for (i, told) in (0..).zip(&results) {
            if let Some(told) = told {
                assert_eq!(&*told.value, format!("{i}@{runs}").as_bytes());
            }
        }
        let found = tree.multi_get(&keys, SeqNo::MAX)?;
        for (i, found) in (0..KEYS).zip(&found) {
            let expected = (i % 2 == 0).then(|| format!("{i}@{runs}"));
            assert_eq!(found.as_deref(), expected.as_deref().map(str::as_bytes));
        }
    }
    Ok(())
}

/// Through a ring a level asked for more keys than pay for the stages leaves
/// blocks the page cache holds to them, to be read in one call; one asked for
/// no more reads them where it looks, as a level of any size does through a
/// file system that makes a call of each read.
#[cfg(io_uring_fs)]
#[test]
fn a_large_batch_of_blocks_in_the_page_cache_is_left_to_the_ring() -> crate::Result<()> {
    use crate::table::at_hand::KEYS_BEFORE_ONE_CALL;

    if !crate::fs::is_io_uring_available() {
        eprintln!("no io_uring here: nothing to test");
        return Ok(());
    }
    // Not a file system of memory, which may refuse to tell.
    let folder = crate::table::tests::build_disk_folder()?;
    {
        let tree = open(folder.path(), cache())?;
        for i in 0..KEYS {
            tree.insert(key(i), key(i), 1);
        }
        tree.flush_active_memtable(0)?;
        for table in tables(&tree) {
            std::fs::read(&*table.path)?;
        }
    }
    for (ring, asked, read) in [
        (true, KEYS_BEFORE_ONE_CALL, true),
        (true, KEYS_BEFORE_ONE_CALL + 1, false),
        (false, KEYS_BEFORE_ONE_CALL + 1, true),
    ] {
        let fs: Arc<dyn crate::fs::Fs> = if ring {
            Arc::new(crate::fs::IoUringFs::new()?)
        } else {
            Arc::new(crate::fs::StdFs)
        };
        let tree = Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .use_cache(Arc::new(cache()))
        .open()?;
        let version = tree.current_version();
        let Some(level) = version.level(0) else {
            panic!("the version has the level");
        };
        let keys: Vec<String> = (0..KEYS).step_by(50).take(asked).map(key).collect();
        assert_eq!(keys.len(), asked);
        let remaining: Vec<(usize, u64)> = keys
            .iter()
            .enumerate()
            .map(|(idx, key)| (idx, hash(key)))
            .collect();
        let mut results = alloc::vec![None; keys.len()];
        let not_told = resolve_at_hand(
            level,
            0,
            &remaining,
            &Lookup {
                keys: &keys,
                comparator: tree.tree_config().comparator.as_ref(),
                seqno: SeqNo::MAX,
            },
            &mut results,
            &mut MemoryReads::of_level(true, keys.len()),
        );
        let expected = if read { asked } else { 0 };
        assert_eq!(not_told.answered, expected, "ring {ring}, {asked} keys");
        for (key, found) in keys.iter().zip(tree.multi_get(&keys, SeqNo::MAX)?) {
            assert_eq!(found.as_deref(), Some(key.as_bytes()));
        }
    }
    Ok(())
}

/// A located block that fails its checksum fails the batch as it fails the
/// single read, and the keys of the other blocks still read.
#[test]
fn a_corrupt_located_block_fails_the_batch_as_it_fails_the_get() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let tree = open(folder.path(), cache())?;
        for i in 0..KEYS {
            tree.insert(key(i), key(i), 1);
        }
        tree.flush_active_memtable(0)?;
    }
    let tree = open(folder.path(), cache())?;
    // Brings the filter in while the last block is read, not the first.
    tree.get(key(KEYS - 1), SeqNo::MAX)?;
    let [table] = <[Table; 1]>::try_from(tables(&tree)).unwrap_or_else(|_| panic!("one table"));
    // The data blocks come first: this byte lies in the first one.
    let mut bytes = std::fs::read(&*table.path)?;
    let Some(byte) = bytes.get_mut(64) else {
        panic!("the table is longer than its first block");
    };
    *byte ^= 0xFF;
    std::fs::write(&*table.path, &bytes)?;

    let keys = [key(0), key(KEYS / 2)];
    let (_, _, located) = at_hand_with_located(&tree, 0, &keys, SeqNo::MAX);
    assert_eq!(located, [0, 1]);
    let [corrupt, sound] = &keys;
    let of_get = tree.get(corrupt, SeqNo::MAX);
    let of_batch = tree.multi_get(&keys, SeqNo::MAX);
    assert!(
        matches!(
            (&of_get, &of_batch),
            (
                Err(crate::Error::ChecksumMismatch { .. }),
                Err(crate::Error::ChecksumMismatch { .. })
            )
        ),
        "get: {of_get:?}, multi_get: {of_batch:?}"
    );
    assert_eq!(
        tree.multi_get([sound], SeqNo::MAX)?,
        [Some(crate::Slice::from(sound.as_bytes()))]
    );
    Ok(())
}

/// Every probe of a batch counts once, whether the key was told from the
/// cache or read in the stages after the cache could not tell it: the one-bit
/// filter lets absent keys through to both.
#[test]
fn a_batch_half_cached_answers_as_gets_and_counts_each_key_once() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let tree = open(folder.path(), cache())?;
        for i in (0..=KEYS).step_by(2) {
            tree.insert(key(i), key(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    let tree = open(folder.path(), cache())?;
    let warmed: Vec<String> = (0..KEYS / 2).map(key).collect();
    for key in &warmed {
        tree.get(key, SeqNo::MAX)?;
    }
    let keys: Vec<String> = (0..KEYS).map(key).collect();
    let (_, cold) = at_hand(&tree, 0, &keys, SeqNo::MAX);
    assert!(
        !cold.is_empty() && cold.len() < keys.len(),
        "some keys are told and some are not: {} cold",
        cold.len()
    );

    let [table] = <[Table; 1]>::try_from(tables(&tree)).unwrap_or_else(|_| panic!("one table"));
    let Some(stats) = table.probe_stats() else {
        panic!("the table counts its probes");
    };
    let before = (stats.probes(), stats.negatives());
    let found = tree.multi_get(&keys, SeqNo::MAX)?;
    for (i, found) in (0..KEYS).zip(&found) {
        let expected = (i % 2 == 0).then(|| key(i));
        assert_eq!(found.as_deref(), expected.as_deref().map(str::as_bytes));
    }
    assert_eq!(
        (stats.probes() - before.0, stats.negatives() - before.1),
        (u64::from(KEYS), u64::from(KEYS / 2)),
        "(probes, negatives)"
    );
    Ok(())
}

/// A key whose older version is cached and whose newer one is not is not
/// told from the cache: the older version would be a wrong answer. Neither
/// is what its cached run counted kept.
#[test]
fn a_key_a_newer_run_holds_uncached_is_not_told_from_the_older_run() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let tree = open(folder.path(), cache())?;
        for (value, seqno) in [("old", 1), ("new", 2)] {
            for i in 0..KEYS {
                tree.insert(key(i), value, seqno);
            }
            tree.flush_active_memtable(0)?;
        }
    }
    let tree = open(folder.path(), cache())?;
    let of_seqno = |seqno: SeqNo| {
        tables(&tree)
            .into_iter()
            .find(|table| table.get_highest_seqno() == seqno)
            .unwrap_or_else(|| panic!("a table of seqno {seqno}"))
    };
    let (older, newer) = (of_seqno(1), of_seqno(2));
    let keys = [key(500)];
    let [wanted] = &keys;
    assert!(
        older
            .get(wanted.as_bytes(), SeqNo::MAX, hash(wanted))?
            .is_some()
    );
    assert!(matches!(
        older.get_at_hand(wanted.as_bytes(), SeqNo::MAX, hash(wanted)),
        Some(AtHand::Found(_))
    ));

    let probes = || {
        older
            .probe_stats()
            .map(crate::table::probe_stats::ProbeStats::probes)
    };
    let before = probes();
    let (results, cold) = at_hand(&tree, 0, &keys, SeqNo::MAX);
    assert_eq!((results, cold), (alloc::vec![None], alloc::vec![0]));
    assert_eq!(probes(), before, "an untold key counts nothing");
    assert_eq!(
        tree.multi_get(&keys, SeqNo::MAX)?,
        [Some(crate::Slice::from("new"))]
    );

    // Both cached: the newer version is the answer.
    newer.get(wanted.as_bytes(), SeqNo::MAX, hash(wanted))?;
    let (results, cold) = at_hand(&tree, 0, &keys, SeqNo::MAX);
    assert_eq!(cold, [] as [usize; 0]);
    let [Some(found)] = results.as_slice() else {
        panic!("the key is told");
    };
    assert_eq!(&*found.value, b"new");
    Ok(())
}

/// Keys asked in any order, some of them twice, are read as they are in key
/// order: one read a data block, whether a locator or the index names it, and
/// every place in the batch answered.
#[test]
fn a_shuffled_batch_with_repeated_keys_reads_each_block_once() -> crate::Result<()> {
    // Coprime to the count, so the walk meets every key once.
    let shuffled: Vec<u32> = (0..KEYS).map(|i| i * 377 % KEYS).collect();
    let keys: Vec<String> = shuffled.iter().chain(&shuffled).copied().map(key).collect();
    // Among several runs the index names the blocks, in one the locator does.
    for runs in [1, 2] {
        let folder = tempfile::tempdir()?;
        {
            let tree = open(folder.path(), cache())?;
            for seqno in 1..=runs {
                for i in 0..KEYS {
                    tree.insert(key(i), key(i), seqno);
                }
                tree.flush_active_memtable(0)?;
            }
        }
        let tree = open(folder.path(), cache())?;
        let level = tree.current_version();
        let Some(level) = level.level(0) else {
            panic!("the version has the level");
        };
        // As a batch hands them down: in key order and each once.
        let mut remaining: Vec<(usize, u64)> = keys
            .iter()
            .enumerate()
            .take(shuffled.len())
            .map(|(idx, key)| (idx, hash(key)))
            .collect();
        remaining.sort_unstable_by_key(|&(idx, _)| shuffled.get(idx));
        let mut results = alloc::vec![None; keys.len()];
        let not_told = resolve_at_hand(
            level,
            0,
            &remaining,
            &Lookup {
                keys: &keys,
                comparator: tree.tree_config().comparator.as_ref(),
                seqno: SeqNo::MAX,
            },
            &mut results,
            &mut MemoryReads::of_level(false, keys.len()),
        );
        assert_eq!(not_told.keys, remaining, "nothing is cached");
        if runs == 1 {
            let blocks: u64 = tables(&tree)
                .iter()
                .map(|table| table.metadata.data_block_count)
                .sum();
            assert_eq!(not_told.located.len() as u64, blocks);
            assert_eq!(not_told.staged, []);
        } else {
            assert_eq!(not_told.staged, remaining);
            assert!(not_told.located.is_empty());
        }
        for (key, found) in keys.iter().zip(tree.multi_get(&keys, SeqNo::MAX)?) {
            assert_eq!(found.as_deref(), Some(key.as_bytes()));
        }
    }
    Ok(())
}

/// Keys spread over many groups, tables, filter partitions and data blocks are
/// told as single reads answer them, each counted once, with a locator and
/// without one, whatever way the filter is kept.
#[test]
fn a_cached_run_of_tables_tells_a_batch_as_gets_do_however_its_filters_lie() -> crate::Result<()> {
    use crate::config::{LocatorPolicy, PinningPolicy};

    // Every other key is absent; so are the ones past either end.
    let keys: Vec<String> = (0..KEYS + 10).map(key).collect();
    let held = |i: u32| (100..KEYS).contains(&i) && i.is_multiple_of(2);
    for (partitioned, pinned, locator) in [
        (false, false, true),
        (false, true, true),
        (true, false, true),
        (true, false, false),
    ] {
        let case = format!("partitioned {partitioned}, pinned {pinned}, locator {locator}");
        let folder = tempfile::tempdir()?;
        let config = || {
            let config = Config::new(
                folder.path(),
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .data_block_size_policy(BlockSizePolicy::all(256))
            .filter_block_partitioning_policy(PinningPolicy::all(partitioned))
            .filter_block_partition_size_policy(BlockSizePolicy::all(64))
            .filter_block_pinning_policy(PinningPolicy::all(pinned))
            .filter_advisor(Some(FilterAdvisor::new(u64::MAX)))
            .use_cache(Arc::new(cache()));
            if locator {
                config
            } else {
                config.locator_policy(LocatorPolicy::disabled())
            }
        };
        {
            let tree = config().open()?;
            for i in (0..KEYS).filter(|&i| held(i)) {
                tree.insert(key(i), key(i), u64::from(i));
            }
            tree.flush_active_memtable(0)?;
            tree.major_compact(4_096, 0)?;
            // The folder is locked until the replaced files are removed.
            tree.close().wait();
        }
        let tree = config().open()?;
        let tables = tables(&tree);
        assert!(tables.len() > 2, "{case}: {} tables", tables.len());
        let of_gets = |seqno| -> crate::Result<Vec<Option<crate::Slice>>> {
            keys.iter().map(|key| tree.get(key, seqno)).collect()
        };
        // Brings every block in.
        of_gets(SeqNo::MAX)?;
        let level = tree
            .current_version()
            .iter_levels()
            .position(|level| !level.is_empty())
            .unwrap_or_else(|| panic!("a level holds the tables"));
        let probes = || -> (u64, u64) {
            tables.iter().filter_map(Table::probe_stats).fold(
                (0, 0),
                |(probes, negatives), stats| {
                    (probes + stats.probes(), negatives + stats.negatives())
                },
            )
        };
        for seqno in [SeqNo::MAX, 501] {
            let before = probes();
            let single = of_gets(seqno)?;
            let after_gets = probes();
            let (told, cold) = at_hand(&tree, level, &keys, seqno);
            let after_batch = probes();
            assert_eq!(cold, [] as [usize; 0], "{case}: every block is cached");
            for ((i, told), single) in (0..).zip(&told).zip(&single) {
                let told = told.as_ref().map(|item| &*item.value);
                assert_eq!(told, single.as_deref(), "{case}: key {i} at {seqno}");
                let seen = held(i) && u64::from(i) < seqno;
                assert_eq!(told.is_some(), seen, "{case}: key {i} at {seqno}");
            }
            assert_eq!(
                (after_batch.0 - after_gets.0, after_batch.1 - after_gets.1),
                (after_gets.0 - before.0, after_gets.1 - before.1),
                "{case}: (probes, negatives) at {seqno}"
            );
        }
    }
    Ok(())
}

/// The keys of one group fall in many tables, some of them cached: those are
/// told, each of the others is read from its own table, and every key answers
/// and counts as a single read does.
#[test]
fn a_group_over_many_half_cached_tables_answers_and_counts_as_gets() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    {
        let tree = open(folder.path(), cache())?;
        for i in (0..KEYS).step_by(2) {
            tree.insert(key(i), key(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(1_024, 0)?;
    }
    // Two neighbours of which one is held, far from the next two.
    let keys: Vec<String> = (0..KEYS)
        .filter(|i| i % 90 < 2)
        .chain([KEYS + 5])
        .map(key)
        .collect();
    let read = |batched: bool| -> crate::Result<_> {
        let tree = open(folder.path(), cache())?;
        let tables = tables(&tree);
        assert!(tables.len() > 10, "{} tables", tables.len());
        for i in (0..KEYS).filter(|i| i % 180 < 2) {
            tree.get(key(i), SeqNo::MAX)?;
        }
        let level = tree
            .current_version()
            .iter_levels()
            .position(|level| !level.is_empty())
            .unwrap_or_else(|| panic!("a level holds the tables"));
        let (told, cold) = at_hand(&tree, level, &keys, SeqNo::MAX);
        assert!(cold.is_sorted(), "in key order");
        assert!(!cold.is_empty() && told.iter().any(Option::is_some));
        let counted = || -> Vec<_> {
            tables
                .iter()
                .filter_map(Table::probe_stats)
                .map(|stats| (stats.probes(), stats.negatives()))
                .collect()
        };
        let before = counted();
        let found: Vec<Option<crate::Slice>> = if batched {
            tree.multi_get(&keys, SeqNo::MAX)?
        } else {
            keys.iter()
                .map(|key| tree.get(key, SeqNo::MAX))
                .collect::<crate::Result<_>>()?
        };
        let counts: Vec<_> = before
            .iter()
            .zip(counted())
            .map(|(before, after)| (after.0 - before.0, after.1 - before.1))
            .collect();
        assert_eq!(counts.len(), tables.len());
        Ok((found, counts))
    };
    let (of_gets, of_batch) = (read(false)?, read(true)?);
    assert_eq!(of_batch, of_gets);
    for (key, found) in keys.iter().zip(&of_batch.0) {
        let held = key
            .strip_prefix("key")
            .and_then(|i| i.parse::<u32>().ok())
            .is_some_and(|i| i < KEYS && i.is_multiple_of(2));
        assert_eq!(found.as_deref(), held.then_some(key.as_bytes()));
    }
    Ok(())
}

/// Several runs whose blocks are partly cached, over many groups: a key takes
/// its newest version whichever run holds it, one that any run cannot tell is
/// read from all of them, and every probe counts once.
#[test]
fn a_batch_over_half_cached_runs_answers_and_counts_as_gets() -> crate::Result<()> {
    const RUNS: u32 = 4;

    let folder = tempfile::tempdir()?;
    {
        let tree = open(folder.path(), cache())?;
        for run in 0..RUNS {
            // A key lies in some of the runs, at a seqno that need not follow
            // the order the runs were written in.
            for i in (0..KEYS).filter(|i| (i + run) % 3 != 0) {
                let seqno = (i + run) % RUNS + 1;
                tree.insert(key(i), format!("{i}@{seqno}"), u64::from(seqno));
            }
            tree.flush_active_memtable(0)?;
        }
    }
    let keys: Vec<String> = (0..KEYS + 40).map(key).collect();
    for seqno in [SeqNo::MAX, u64::from(RUNS) + 1, 3, 1] {
        let read = |batched: bool| -> crate::Result<_> {
            let tree = open(folder.path(), cache())?;
            assert_eq!(tree.l0_run_count(), RUNS as usize);
            for i in (0..KEYS).filter(|i| i % 100 < 50) {
                tree.get(key(i), SeqNo::MAX)?;
            }
            let (told, cold) = at_hand(&tree, 0, &keys, seqno);
            assert!(cold.is_sorted(), "in key order");
            if seqno > 1 {
                assert!(!cold.is_empty() && told.iter().any(Option::is_some));
            }
            assert!(
                cold.iter().all(|&i| told.get(i) == Some(&None)),
                "a key to be read has no answer yet"
            );
            let tables = tables(&tree);
            let counted = || -> Vec<_> {
                tables
                    .iter()
                    .filter_map(Table::probe_stats)
                    .map(|stats| (stats.probes(), stats.negatives()))
                    .collect()
            };
            let before = counted();
            let found: Vec<Option<crate::Slice>> = if batched {
                tree.multi_get(&keys, seqno)?
            } else {
                keys.iter()
                    .map(|key| tree.get(key, seqno))
                    .collect::<crate::Result<_>>()?
            };
            let counts: Vec<_> = before
                .iter()
                .zip(counted())
                .map(|(before, after)| (after.0 - before.0, after.1 - before.1))
                .collect();
            assert_eq!(counts.len(), RUNS as usize);
            Ok((found, counts))
        };
        let (of_gets, of_batch) = (read(false)?, read(true)?);
        assert_eq!(of_batch.0, of_gets.0, "at {seqno}");
        // At a seqno just under the snapshot a single read stops, and the
        // stages of a batch ask every run.
        if seqno == SeqNo::MAX {
            assert_eq!(of_batch.1, of_gets.1, "(probes, negatives)");
        }
        for (i, found) in (0..).zip(&of_batch.0) {
            let newest = (0..RUNS)
                .filter(|run| i < KEYS && (i + run) % 3 != 0)
                .map(|run| (i + run) % RUNS + 1)
                .filter(|&held| u64::from(held) < seqno)
                .max();
            let expected = newest.map(|held| format!("{i}@{held}"));
            assert_eq!(
                found.as_deref(),
                expected.as_deref().map(str::as_bytes),
                "key {i} at {seqno}"
            );
        }
    }
    Ok(())
}

/// With no filter cached, the locators name the data blocks once the filters
/// are read. The one-bit filters let absent keys through, whose block holds no
/// version of them, and an old snapshot sees versions past the block named:
/// both are found through the index as single reads find them, in one run and
/// among several, and every probe counts once.
#[test]
fn a_cold_batch_with_misses_in_located_blocks_answers_and_counts_as_gets() -> crate::Result<()> {
    use crate::config::PinningPolicy;

    // A version overflows a block, so a key's versions lie in different ones.
    let value = |i: u32, seqno: SeqNo| format!("{i}@{seqno}").repeat(60);
    for runs in [1, 3] {
        let folder = tempfile::tempdir()?;
        let config = || {
            Config::new(
                folder.path(),
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .data_block_size_policy(BlockSizePolicy::all(256))
            .filter_policy(FilterPolicy::all(FilterPolicyEntry::Bloom(
                BloomConstructionPolicy::BitsPerKey(1.0),
            )))
            .filter_block_pinning_policy(PinningPolicy::all(false))
            .filter_advisor(Some(FilterAdvisor::new(u64::MAX)))
            .use_cache(Arc::new(cache()))
        };
        {
            let tree = config().open()?;
            for run in 0..runs {
                // Two versions of every other key, in the runs in turn, so a
                // key lies in some runs and is absent from the others.
                for i in (run..200).step_by(2) {
                    for seqno in [u64::from(run) * 2 + 1, u64::from(run) * 2 + 2] {
                        tree.insert(key(i), value(i, seqno), seqno);
                    }
                }
                tree.flush_active_memtable(0)?;
            }
        }
        let keys: Vec<String> = (0..210).map(key).collect();
        let newest = u64::from(runs) * 2 + 1;
        for seqno in (1..=newest).chain([SeqNo::MAX]) {
            let read = |batched: bool| -> crate::Result<_> {
                let tree = config().open()?;
                let found = if batched {
                    tree.multi_get(&keys, seqno)?
                } else {
                    keys.iter()
                        .map(|key| tree.get(key, seqno))
                        .collect::<crate::Result<_>>()?
                };
                let counted: Vec<(u64, u64)> = tables(&tree)
                    .iter()
                    .filter_map(Table::probe_stats)
                    .map(|stats| (stats.probes(), stats.negatives()))
                    .collect();
                assert_eq!(counted.len(), runs as usize);
                Ok((found, counted))
            };
            let ((of_gets, gets_counted), (of_batch, batch_counted)) = (read(false)?, read(true)?);
            assert_eq!(of_batch, of_gets, "{runs} runs at {seqno}");
            // A single read stops at the run whose version no other can be
            // newer than; the batch asks every run.
            if runs == 1 {
                assert_eq!(batch_counted, gets_counted, "at {seqno}");
            }
            if seqno == SeqNo::MAX {
                assert!(batch_counted.iter().all(|&(probes, _)| probes <= 210));
            }
        }
    }
    Ok(())
}

/// Of a batch whose rows and blocks are partly cached, the rows answer their
/// keys, the cached blocks theirs, and only the rest is read.
#[test]
fn a_batch_of_rows_blocks_and_uncached_keys_answers_as_gets() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let rows = || {
        Cache::with_capacity_bytes(16 << 20)
            .with_row_cache(true)
            .with_adaptive_row_cache(false)
    };
    {
        let tree = open(folder.path(), rows())?;
        for i in 0..KEYS {
            tree.insert(key(i), key(i), 1);
        }
        tree.flush_active_memtable(0)?;
    }
    let tree = open(folder.path(), rows())?;
    // Leaves a row for each, and the blocks around them.
    for i in (0..KEYS / 2).step_by(7) {
        tree.get(key(i), SeqNo::MAX)?;
    }
    let keys: Vec<String> = (0..KEYS).map(key).collect();
    let (told, cold) = at_hand(&tree, 0, &keys, SeqNo::MAX);
    assert!(cold.is_sorted(), "in key order");
    assert!(!cold.is_empty() && cold.len() < keys.len());
    for (i, told) in told.iter().enumerate() {
        assert_eq!(told.is_some(), !cold.contains(&i), "key {i}");
    }
    for (key, found) in keys.iter().zip(tree.multi_get(&keys, SeqNo::MAX)?) {
        assert_eq!(found.as_deref(), Some(key.as_bytes()));
    }
    Ok(())
}

/// The keys a level tells and does not hold go down with those its stages
/// read and did not find, in key order, so the level below finds them all.
#[test]
fn keys_absent_from_a_half_cached_level_are_found_in_the_level_below() -> crate::Result<()> {
    // Wide enough that a level takes many blocks, some of which stay cold.
    let (above, below) = ("above".repeat(40), "below".repeat(40));
    let folder = tempfile::tempdir()?;
    {
        let tree = open(folder.path(), cache())?;
        for i in 0..KEYS {
            tree.insert(key(i), below.as_str(), 1);
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, 0)?;
        for i in (0..KEYS).step_by(3) {
            tree.insert(key(i), above.as_str(), 2);
        }
        tree.flush_active_memtable(0)?;
    }
    let tree = open(folder.path(), cache())?;
    for i in (0..KEYS).filter(|i| i % 200 < 100) {
        tree.get(key(i), SeqNo::MAX)?;
    }
    let keys: Vec<String> = (0..KEYS).map(key).collect();
    let (_, cold) = at_hand(&tree, 0, &keys, SeqNo::MAX);
    assert!(
        !cold.is_empty() && cold.len() < keys.len(),
        "some keys are told and some are not: {} cold, data blocks {:?}",
        cold.len(),
        tables(&tree)
            .iter()
            .map(|table| table.metadata.data_block_count)
            .collect::<Vec<_>>()
    );
    for (i, found) in (0..KEYS).zip(tree.multi_get(&keys, SeqNo::MAX)?) {
        let expected = if i % 3 == 0 { &above } else { &below };
        assert_eq!(found.as_deref(), Some(expected.as_bytes()), "key {i}");
    }
    Ok(())
}

/// A batch fills the row cache and is answered from it, as single reads are,
/// and a row newer than the snapshot does not answer: the older version the
/// snapshot sees does.
#[test]
fn a_batch_caches_its_rows_and_a_snapshot_sees_past_them() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let rows = Cache::with_capacity_bytes(16 << 20)
        .with_row_cache(true)
        .with_adaptive_row_cache(false);
    let tree = open(folder.path(), rows)?;
    tree.insert(key(1), "old", 1);
    tree.insert(key(1), "new", 5);
    tree.flush_active_memtable(0)?;
    let [table] = <[Table; 1]>::try_from(tables(&tree)).unwrap_or_else(|_| panic!("one table"));
    let keys = [key(1)];
    let [wanted] = &keys;
    let row = || {
        table
            .cache
            .get_row(
                table.global_id(),
                hash(wanted),
                wanted.as_bytes(),
                crate::InternalValue::clone,
            )
            .ok()
    };

    // The first batch reads the block into the cache, the second takes the
    // row out of it.
    for _ in 0..2 {
        assert_eq!(
            tree.multi_get(&keys, SeqNo::MAX)?,
            [Some(crate::Slice::from("new"))]
        );
    }
    let Some(cached) = row() else {
        panic!("the batch cached the row");
    };
    assert_eq!((&*cached.value, cached.key.seqno), (&b"new"[..], 5));
    assert_eq!(
        tree.multi_get(&keys, SeqNo::MAX)?,
        [Some(crate::Slice::from("new"))],
        "from the row"
    );
    assert_eq!(
        tree.multi_get(&keys, 5)?,
        [Some(crate::Slice::from("old"))],
        "a snapshot below the row"
    );
    assert_eq!(tree.multi_get(&keys, 1)?, [None], "below every version");
    Ok(())
}
