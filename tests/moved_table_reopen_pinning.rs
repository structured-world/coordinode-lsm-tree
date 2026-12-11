// A table flushed into L0 and moved to the last level without a rewrite keeps
// serving point reads as cheaply after a reopen as before it.
//
// A flush writes its table with the L0 filter shape (one block, not
// partitioned) and opens it with the L0 pinning policy. A trivial move only
// edits the version, so in the running process the table keeps its pinned
// filter. A reopen decides pinning again from the table's current level,
// where the filter is not pinned; a single filter block the block cache
// cannot admit is then read from the file by every get.

#![cfg(feature = "metrics")]

use lsm_tree::{AbstractTree, Cache, Config, SequenceNumberCounter, get_tmp_folder};
use std::sync::Arc;
use test_log::test;

const KEYS: u64 = 300_000;
const GETS: u64 = 500;

fn key(i: u64) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
    key[8..].copy_from_slice(&i.to_be_bytes());
    key
}

fn open(folder: &std::path::Path) -> lsm_tree::Result<lsm_tree::AnyTree> {
    Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    // A small cache: a single filter block of the table is heavier than it
    // admits.
    .use_cache(Arc::new(Cache::with_capacity_bytes(256 * 1_024)))
    .open()
}

/// Filter and index bytes read from the file over `GETS` gets of present
/// keys, after a warm-up of the same gets.
fn read_bytes(tree: &lsm_tree::AnyTree) -> lsm_tree::Result<(u64, u64)> {
    let pass = || -> lsm_tree::Result<()> {
        for j in 0..GETS {
            let i = j * 7_919 % KEYS;
            assert!(tree.get(key(i), u64::MAX)?.is_some(), "key {i}");
        }
        Ok(())
    };
    pass()?;
    let metrics = tree.metrics();
    let (filter, index) = (metrics.filter_block_io(), metrics.index_block_io());
    pass()?;
    Ok((
        metrics.filter_block_io() - filter,
        metrics.index_block_io() - index,
    ))
}

#[test]
fn a_moved_table_reads_no_more_after_a_reopen() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let before = {
        let tree = open(folder.path())?;
        for i in 0..KEYS {
            tree.insert(key(i), [0u8; 8], i);
        }
        tree.flush_active_memtable(0)?;
        tree.compact(Arc::new(lsm_tree::compaction::Leveled::default()), u64::MAX)?;
        assert_eq!(tree.level_table_count(0), Some(0), "the table left L0");
        assert_eq!(
            tree.level_table_count(6),
            Some(1),
            "moved to the last level"
        );
        read_bytes(&tree)?
    };
    let after = read_bytes(&open(folder.path())?)?;
    eprintln!(
        "filter and index bytes read over {GETS} gets: before {before:?}, after reopen {after:?}"
    );
    assert!(
        after.0 <= before.0 + GETS * 4_096 && after.1 <= before.1 + GETS * 4_096,
        "a reopen made the same gets read more: before {before:?}, after {after:?}"
    );
    Ok(())
}
