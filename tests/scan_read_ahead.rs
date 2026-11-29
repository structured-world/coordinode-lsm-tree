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

/// The data blocks a full scan of `tree` loads and the bytes it asks of its
/// files for them.
#[cfg(feature = "metrics")]
fn counted(tree: &AnyTree) -> lsm_tree::Result<(usize, u64)> {
    let (loads, bytes) = (
        tree.metrics().data_block_load_count(),
        tree.metrics().data_block_io(),
    );
    assert_eq!(scanned(tree, 0..KEYS, false)?.len(), KEYS as usize);
    Ok((
        tree.metrics().data_block_load_count() - loads,
        tree.metrics().data_block_io() - bytes,
    ))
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

    let (plain_loads, plain_bytes) = counted(&plain)?;
    let (ahead_loads, ahead_bytes) = counted(&live)?;
    assert_eq!(ahead_loads, plain_loads);
    assert!(ahead_bytes > plain_bytes, "self-check: it reads ahead");

    handle.update_runtime_config(|runtime| runtime.scan_read_ahead = 0)?;
    // Both trees have been scanned once: their caches hold the same blocks.
    assert_eq!(counted(&live)?, counted(&plain)?, "turned off");

    handle.update_runtime_config(|runtime| runtime.scan_read_ahead = 64 * 1_024)?;
    let (again_loads, again_bytes) = counted(&live)?;
    let (plain_loads, plain_bytes) = counted(&plain)?;
    assert_eq!(again_loads, plain_loads);
    assert!(
        again_bytes > plain_bytes,
        "{again_bytes} bytes asked for reading ahead again, {plain_bytes} without",
    );
    Ok(())
}

/// A scan loads the same blocks however they were read. What it asked of
/// its files is what it read: the windows, which reach past the blocks the
/// scan then took out of them (the tail of a window, a block a window ends
/// inside and the next begins with), so more bytes than the blocks alone.
#[cfg(feature = "metrics")]
#[test]
fn a_scan_reading_ahead_counts_the_blocks_it_took_and_the_bytes_it_asked_for()
-> lsm_tree::Result<()> {
    let (_plain_dir, plain) = tree(0)?;
    let (_dir, ahead) = tree(RuntimeConfig::DEFAULT_SCAN_READ_AHEAD)?;
    let (plain_loads, plain_bytes) = counted(&plain)?;
    let (ahead_loads, ahead_bytes) = counted(&ahead)?;
    assert!(plain_loads > 500, "self-check: the scan loads its blocks");
    assert_eq!(ahead_loads, plain_loads);
    assert!(
        ahead_bytes > plain_bytes && ahead_bytes < plain_bytes * 2,
        "{ahead_bytes} bytes asked for reading ahead, {plain_bytes} without",
    );
    Ok(())
}
