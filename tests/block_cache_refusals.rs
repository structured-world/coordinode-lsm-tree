// A block the cache could hold by weight but has no room for among the large
// entries it holds is refused as surely as one too heavy for it: each read of
// it reads the file again. The refusal counter and the cache's census count
// both kinds.
#![cfg(feature = "metrics")]

use lsm_tree::{
    AbstractTree, Cache, Config, SequenceNumberCounter, config::BlockSizePolicy, get_tmp_folder,
};
use std::sync::Arc;

/// Two shards of 1 MiB: a block of [`BLOCK`] is a large entry, under half of
/// the cache, so within what the cache keeps by weight.
const CACHE: u64 = 2 * 1024 * 1024;
const BLOCK: u32 = 700 * 1024;
const VALUE: usize = 1024;
const KEYS: u64 = 4 * 1024;

fn key(i: u64) -> [u8; 8] {
    i.to_be_bytes()
}

/// Six blocks read once each, in order: the first two fit the large entries'
/// room, the rest find it held by entries not yet read again, which a cold
/// block does not displace.
#[test]
fn a_large_block_refused_for_room_counts_as_refused() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let cache = Arc::new(Cache::with_capacity_bytes(CACHE).with_row_cache(false));
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(Arc::clone(&cache))
    .data_block_size_policy(BlockSizePolicy::all(BLOCK))
    .open()?;
    for i in 0..KEYS {
        tree.insert(key(i), vec![b'v'; VALUE], 0);
    }
    tree.flush_active_memtable(0)?;

    let per_block = u64::from(BLOCK) / VALUE as u64;
    let mut i = 0;
    while i < KEYS {
        assert!(tree.get(key(i), 1)?.is_some(), "a written key");
        i += per_block;
    }

    let refused = tree.metrics().block_cache_refused_count();
    assert!(refused > 0, "no data block counted refused");
    let bytes = tree.metrics().block_cache_refused_bytes();
    assert!(
        bytes / refused as u64 <= CACHE / 2,
        "{bytes} bytes over {refused} blocks: only blocks the cache keeps by weight"
    );
    let census = cache.admission_census();
    assert!(
        census.refused >= refused as u64,
        "the census saw {} refusals, the tree {refused}",
        census.refused
    );
    assert!(
        census.large_bytes > 0,
        "the first blocks went in as large entries"
    );
    Ok(())
}
