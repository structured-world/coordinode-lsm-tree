// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A scan that reads its data blocks ahead returns what one that reads each
//! block by itself returns: the read-ahead changes how many requests bring
//! the blocks, never which entries the scan sees or in what order.

use lsm_tree::runtime_config::RuntimeConfig;
use lsm_tree::{AbstractTree, AnyTree, Cache, Config, Guard, SeqNo, SequenceNumberCounter};
use std::sync::Arc;
use test_log::test;

const KEYS: u64 = 20_000;

fn key(i: u64) -> Vec<u8> {
    format!("key-{i:08}").into_bytes()
}

fn value(i: u64) -> Vec<u8> {
    let mut value = vec![(i % 251) as u8; 200];
    value[..8].copy_from_slice(&i.to_le_bytes());
    value
}

/// A tree of [`KEYS`] entries in a few tables, behind a cache that holds a
/// fiftieth of them, so a scan reads nearly every block from its file. It
/// reads up to `ahead` bytes ahead.
fn tree(ahead: u32) -> lsm_tree::Result<(tempfile::TempDir, AnyTree)> {
    tree_stored(ahead, |config| config)
}

/// [`tree`] with its blocks stored as `stored` configures them: compressed,
/// encrypted, followed by parity.
fn tree_stored(
    ahead: u32,
    stored: impl FnOnce(Config) -> Config,
) -> lsm_tree::Result<(tempfile::TempDir, AnyTree)> {
    let dir = tempfile::tempdir()?;
    let tree = stored(
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .use_cache(Arc::new(Cache::with_capacity_bytes(128 * 1_024)))
        .scan_read_ahead(ahead),
    )
    .open()?;
    for i in 0..KEYS {
        tree.insert(key(i), value(i), 0);
        if i % 6_000 == 5_999 {
            tree.flush_active_memtable(0)?;
        }
    }
    tree.flush_active_memtable(0)?;
    Ok((dir, tree))
}

/// Every key and value a scan of `tree` over `range` returns, in its order.
fn scanned(
    tree: &AnyTree,
    range: std::ops::Range<u64>,
    reverse: bool,
) -> lsm_tree::Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let range = key(range.start)..key(range.end);
    let entries = tree.range(range, SeqNo::MAX, None).map(|guard| {
        let (key, value) = guard.into_inner()?;
        Ok((key.to_vec(), value.to_vec()))
    });
    if reverse {
        entries.rev().collect()
    } else {
        entries.collect()
    }
}

/// A full scan, forward and backward, and ranges that start and end inside
/// blocks, with the read-ahead at its default, at one block's worth, and off.
#[test]
fn a_scan_reading_ahead_returns_what_one_reading_each_block_does() -> lsm_tree::Result<()> {
    let (_plain_dir, plain) = tree(0)?;
    let expected: Vec<_> = (0..KEYS).map(|i| (key(i), value(i))).collect();
    assert_eq!(scanned(&plain, 0..KEYS, false)?, expected);

    for ahead in [RuntimeConfig::DEFAULT_SCAN_READ_AHEAD, 4 * 1_024, 9_000] {
        let (_dir, tree) = tree(ahead)?;
        // Twice: the second scan finds some blocks in the cache between the
        // ones it reads, which breaks its runs of blocks read in a row.
        for _ in 0..2 {
            assert_eq!(scanned(&tree, 0..KEYS, false)?, expected, "ahead {ahead}");
        }
        let mut backward = expected.clone();
        backward.reverse();
        assert_eq!(scanned(&tree, 0..KEYS, true)?, backward, "ahead {ahead}");

        for range in [17..18, 500..1_733, 5_990..6_010, 11_999..19_998] {
            let want = expected
                .get(range.start as usize..range.end as usize)
                .expect("a range of the keys");
            assert_eq!(scanned(&tree, range.clone(), false)?, want, "ahead {ahead}");
            assert_eq!(
                scanned(&tree, range.clone(), false)?,
                scanned(&plain, range, false)?,
            );
        }
    }
    Ok(())
}

/// A scan read from both ends returns every entry once: the block handles
/// its front took from the index ahead of itself, to learn how far a window
/// may reach, are read by the back when it comes to them.
#[test]
fn a_scan_reading_ahead_from_the_front_is_finished_from_the_back() -> lsm_tree::Result<()> {
    let (_dir, tree) = tree(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD)?;
    let entry = |guard: lsm_tree::IterGuardImpl| -> lsm_tree::Result<(Vec<u8>, Vec<u8>)> {
        let (key, value) = guard.into_inner()?;
        Ok((key.to_vec(), value.to_vec()))
    };

    // Far enough from the front for windows, stopping inside a table and at
    // a table's first entries, then the rest from the back.
    for front in [300, 2_750, 6_003, 17_000] {
        let mut scan = tree.range(key(0)..key(KEYS), SeqNo::MAX, None);
        let mut seen = Vec::new();
        for _ in 0..front {
            seen.push(entry(scan.next().expect("an entry from the front"))?);
        }
        let mut back = Vec::new();
        while let Some(guard) = scan.next_back() {
            back.push(entry(guard)?);
        }
        back.reverse();
        seen.append(&mut back);
        let expected: Vec<_> = (0..KEYS).map(|i| (key(i), value(i))).collect();
        assert_eq!(seen.len(), expected.len(), "front {front}");
        assert_eq!(seen, expected, "front {front}");
    }
    Ok(())
}

/// A block taken out of a window is decoded where it lies in it, whatever
/// form it was stored in: uncompressed, compressed by each codec, encrypted,
/// followed by parity, and those together. The scan returns what the entries
/// were, forward and backward, and so does one that reads each block by
/// itself.
#[test]
fn a_scan_reading_ahead_decodes_every_stored_form_of_a_block() -> lsm_tree::Result<()> {
    use lsm_tree::{CompressionType, config::CompressionPolicy};

    let expected: Vec<_> = (0..KEYS).map(|i| (key(i), value(i))).collect();
    let mut backward = expected.clone();
    backward.reverse();

    let codecs = [
        CompressionType::None,
        #[cfg(feature = "lz4")]
        CompressionType::Lz4,
        #[cfg(feature = "zstd")]
        CompressionType::Zstd(3),
    ];
    for codec in codecs {
        for (encrypted, parity) in [(false, false), (true, false), (false, true), (true, true)] {
            if encrypted && !cfg!(feature = "encryption") || parity && !cfg!(feature = "page_ecc") {
                continue;
            }
            for ahead in [RuntimeConfig::DEFAULT_SCAN_READ_AHEAD, 0] {
                let (_dir, tree) = tree_stored(ahead, |config| {
                    #[cfg_attr(
                        not(any(feature = "encryption", feature = "page_ecc")),
                        expect(unused_mut, reason = "set only under encryption or page_ecc")
                    )]
                    let mut config =
                        config.data_block_compression_policy(CompressionPolicy::all(codec));
                    #[cfg(feature = "encryption")]
                    if encrypted {
                        config = config.with_encryption(Some(Arc::new(
                            lsm_tree::Aes256GcmProvider::new(&[0x42; 32]),
                        )));
                    }
                    #[cfg(feature = "page_ecc")]
                    if parity {
                        config = config.page_ecc(true);
                    }
                    config
                })?;
                let form =
                    format!("{codec:?}, encrypted {encrypted}, parity {parity}, ahead {ahead}");
                assert_eq!(scanned(&tree, 0..KEYS, false)?, expected, "{form}");
                assert_eq!(scanned(&tree, 0..KEYS, true)?, backward, "{form}");
            }
        }
    }
    Ok(())
}

/// What a scan read from its files: the data blocks it loaded, the bytes it
/// asked for, and the requests that asked.
#[cfg(feature = "metrics")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Read {
    loads: usize,
    bytes: u64,
    requests: u64,
}

/// What a full scan of `tree` reads from its files.
#[cfg(feature = "metrics")]
fn counted(tree: &AnyTree) -> lsm_tree::Result<Read> {
    counted_over(tree, 0..KEYS)
}

/// What a scan of `tree` over `range` reads from its files.
#[cfg(feature = "metrics")]
fn counted_over(tree: &AnyTree, range: std::ops::Range<u64>) -> lsm_tree::Result<Read> {
    let before = Read {
        loads: tree.metrics().data_block_load_count(),
        bytes: tree.metrics().data_block_io(),
        requests: tree.metrics().data_block_io_requests(),
    };
    let entries = (range.end - range.start) as usize;
    assert_eq!(scanned(tree, range, false)?.len(), entries);
    Ok(Read {
        loads: tree.metrics().data_block_load_count() - before.loads,
        bytes: tree.metrics().data_block_io() - before.bytes,
        requests: tree.metrics().data_block_io_requests() - before.requests,
    })
}

/// The read-ahead is turned off and on with the tree open: the scans opened
/// after the change read by it, with no table reopened. Off, a scan asks its
/// files for the blocks it loads and no more, as the scan of a tree opened
/// without read-ahead does; on again, it asks for its windows.
#[cfg(feature = "metrics")]
#[test]
fn a_live_tree_turns_its_read_ahead_off_and_on() -> lsm_tree::Result<()> {
    let (_plain_dir, plain) = tree(0)?;
    let (_dir, live) = tree(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD)?;
    let AnyTree::Standard(handle) = &live else {
        unreachable!("a tree with no key-value separation");
    };

    let without = counted(&plain)?;
    let ahead = counted(&live)?;
    assert_eq!(ahead.loads, without.loads);
    assert!(
        ahead.requests * 4 < without.requests,
        "self-check: it reads ahead, {ahead:?} against {without:?}",
    );

    handle.update_runtime_config(|runtime| runtime.scan_read_ahead = 0)?;
    // Both trees have been scanned once: their caches hold the same blocks.
    assert_eq!(counted(&live)?, counted(&plain)?, "turned off");

    handle.update_runtime_config(|runtime| runtime.scan_read_ahead = 64 * 1_024)?;
    let again = counted(&live)?;
    let without = counted(&plain)?;
    assert_eq!(again.loads, without.loads);
    assert!(
        again.requests * 2 < without.requests,
        "reading ahead again, {again:?} against {without:?}",
    );
    Ok(())
}

/// A scan that reads ahead asks its files for the blocks it loads and for
/// nothing else, in far fewer requests: a window ends with a whole block, so
/// no byte is asked for twice and none that the scan does not take.
#[cfg(feature = "metrics")]
#[test]
fn a_scan_reading_ahead_asks_for_the_blocks_it_loads_and_no_more() -> lsm_tree::Result<()> {
    let (_plain_dir, plain) = tree(0)?;
    let (_dir, ahead) = tree(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD)?;
    let without = counted(&plain)?;
    let with = counted(&ahead)?;
    assert!(without.loads > 500, "self-check: the scan loads its blocks");
    assert_eq!(without.requests, without.loads as u64, "a request a block");
    assert_eq!(with.loads, without.loads);
    assert_eq!(with.bytes, without.bytes);
    assert!(
        with.requests * 10 < without.requests,
        "{with:?} reading ahead, {without:?} without",
    );
    Ok(())
}

/// A table of blocks larger than the first window is read ahead as any
/// other: a window has room for the block it starts with and the one after
/// it, whatever their size, and grows from there. The bytes asked for stay
/// those of the blocks loaded.
#[cfg(feature = "metrics")]
#[test]
fn a_scan_reads_ahead_through_blocks_larger_than_its_first_window() -> lsm_tree::Result<()> {
    use lsm_tree::config::BlockSizePolicy;

    for block in [8 * 1_024, 16 * 1_024, 48 * 1_024] {
        let sized = |config: Config| config.data_block_size_policy(BlockSizePolicy::all(block));
        let (_plain_dir, plain) = tree_stored(0, sized)?;
        let (_dir, ahead) = tree_stored(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD, sized)?;
        let without = counted(&plain)?;
        let with = counted(&ahead)?;
        assert!(without.loads >= 60, "self-check: {without:?} at {block}");
        assert_eq!(with.loads, without.loads, "blocks of {block}");
        assert_eq!(with.bytes, without.bytes, "blocks of {block}");
        assert!(
            with.requests * 2 < without.requests,
            "blocks of {block}: {with:?} reading ahead, {without:?} without",
        );
    }
    Ok(())
}

/// A scan does not read ahead a block it would pass on the index alone: a
/// key with versions enough to fill blocks leaves blocks that hold only its
/// older versions, which the scan steps over without loading. A window ends
/// before such a block, so the bytes asked for stay those of the blocks
/// loaded. The tree is runs of keys written once, each run long enough for
/// the scan to read ahead, with a key of many versions after each.
#[cfg(feature = "metrics")]
#[test]
fn a_scan_reading_ahead_reads_no_block_of_older_versions_alone() -> lsm_tree::Result<()> {
    const RUNS: u64 = 30;
    const RUN: u64 = 120;
    const VERSIONS: u64 = 80;
    // The keys of a run, then the key of many versions.
    const KEYS: u64 = RUNS * (RUN + 1);
    let versions = |i: u64| if i % (RUN + 1) == RUN { VERSIONS } else { 1 };

    let build = |ahead: u32| -> lsm_tree::Result<(tempfile::TempDir, AnyTree)> {
        let dir = tempfile::tempdir()?;
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .use_cache(Arc::new(Cache::with_capacity_bytes(128 * 1_024)))
        .scan_read_ahead(ahead)
        .open()?;
        for i in 0..KEYS {
            for version in 0..versions(i) {
                tree.insert(key(i), value(i + version), version);
            }
        }
        tree.flush_active_memtable(0)?;
        Ok((dir, tree))
    };
    let read = |tree: &AnyTree| -> lsm_tree::Result<Read> {
        let before = Read {
            loads: tree.metrics().data_block_load_count(),
            bytes: tree.metrics().data_block_io(),
            requests: tree.metrics().data_block_io_requests(),
        };
        // The newest version of each key.
        let newest: Vec<_> = (0..KEYS)
            .map(|i| (key(i), value(i + versions(i) - 1)))
            .collect();
        assert_eq!(scanned(tree, 0..KEYS, false)?, newest);
        Ok(Read {
            loads: tree.metrics().data_block_load_count() - before.loads,
            bytes: tree.metrics().data_block_io() - before.bytes,
            requests: tree.metrics().data_block_io_requests() - before.requests,
        })
    };

    let (_plain_dir, plain) = build(0)?;
    let (_dir, ahead) = build(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD)?;
    let without = read(&plain)?;
    let with = read(&ahead)?;
    assert!(without.loads >= 150, "self-check: {without:?}");
    // Fewer requests, though each key of many versions ends a window.
    assert!(
        with.requests * 4 < without.requests * 3,
        "self-check: it reads ahead, {with:?} against {without:?}",
    );
    assert_eq!(with.loads, without.loads);
    assert_eq!(with.bytes, without.bytes);
    Ok(())
}

/// A scan over part of a table reads nothing past its range: a window ends
/// with the last block the range reaches, though the table goes on after it.
#[cfg(feature = "metrics")]
#[test]
fn a_scan_reading_ahead_reads_nothing_past_its_range() -> lsm_tree::Result<()> {
    let (_plain_dir, plain) = tree(0)?;
    let (_dir, ahead) = tree(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD)?;
    // Each inside one table of the tree, ending well before the table does;
    // the last is a few blocks long.
    for range in [100..2_500, 6_100..9_000, 12_050..12_120] {
        let without = counted_over(&plain, range.clone())?;
        let with = counted_over(&ahead, range.clone())?;
        assert!(without.loads >= 3, "self-check: {range:?} reads blocks");
        assert_eq!(with.loads, without.loads, "{range:?}");
        assert_eq!(with.bytes, without.bytes, "{range:?}");
        assert!(with.requests < without.requests, "{range:?}");
    }
    Ok(())
}

/// A scan does not read again a block the cache holds: a window ends before
/// it, and the scan reads on after it. Behind a cache that holds everything
/// it is given, a few blocks are read first by point reads; the scan then
/// asks its files for the other blocks alone.
#[cfg(feature = "metrics")]
#[test]
fn a_scan_reading_ahead_reads_no_block_the_cache_holds() -> lsm_tree::Result<()> {
    let roomy = |config: Config| config.use_cache(Arc::new(Cache::with_capacity_bytes(64 << 20)));
    let (_plain_dir, plain) = tree_stored(0, roomy)?;
    let (_dir, ahead) = tree_stored(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD, roomy)?;

    let mut reads = Vec::new();
    for tree in [&plain, &ahead] {
        // Blocks apart from one another, and two next to each other.
        for i in [40, 700, 713, 3_000, 9_500, 9_501, 15_000, 19_990] {
            assert_eq!(tree.get(key(i), SeqNo::MAX)?.as_deref(), Some(&*value(i)));
        }
        reads.push(counted(tree)?);
    }
    let [without, with] = reads[..] else {
        unreachable!("two trees");
    };
    assert!(without.loads > 500, "self-check: the scan loads its blocks");
    assert_eq!(with.loads, without.loads);
    assert_eq!(with.bytes, without.bytes);
    assert!(
        with.requests * 5 < without.requests,
        "{with:?} reading ahead, {without:?} without",
    );
    Ok(())
}
