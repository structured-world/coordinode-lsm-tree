// A cache of no bytes is how a caller turns caching off: every read is answered
// from the files, and nothing is kept, by the row cache either.

use lsm_tree::{
    AbstractTree, Cache, Config, KvSeparationOptions, SeqNo, SequenceNumberCounter, get_tmp_folder,
};
use std::sync::Arc;

const KEYS: usize = 2_000;

fn key(i: usize) -> String {
    format!("key{i:06}")
}

/// Every eighth value is large enough to be separated.
fn value(i: usize) -> Vec<u8> {
    let len = if i.is_multiple_of(8) { 4_096 } else { 64 };
    vec![u8::try_from(i % 251).expect("fits"); len]
}

#[test]
fn a_tree_whose_cache_has_no_room_reads_everything_and_keeps_nothing() -> lsm_tree::Result<()> {
    for separated in [false, true] {
        for rows in [false, true] {
            let folder = get_tmp_folder();
            let cache = Arc::new(
                Cache::with_capacity_bytes(0)
                    .with_row_cache(rows)
                    .with_adaptive_row_cache(false),
            );
            let tree = Config::new(
                &folder,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .use_cache(Arc::clone(&cache))
            .with_kv_separation(separated.then(KvSeparationOptions::default))
            .open()?;
            for i in 0..KEYS {
                tree.insert(key(i), value(i), 0);
            }
            tree.flush_active_memtable(0)?;

            // Twice: the second time would find what the first one kept.
            for _ in 0..2 {
                for i in 0..KEYS {
                    assert_eq!(
                        tree.get(key(i), SeqNo::MAX)?.as_deref(),
                        Some(&value(i)[..])
                    );
                }
                assert_eq!(tree.get("key", SeqNo::MAX)?, None);
                let keys: Vec<String> = (0..KEYS).map(key).collect();
                for (i, got) in tree.multi_get(&keys, SeqNo::MAX)?.iter().enumerate() {
                    assert_eq!(got.as_deref(), Some(&value(i)[..]), "key {i}");
                }
            }
            assert_eq!(cache.size(), 0, "separated {separated}, rows {rows}");
        }
    }
    Ok(())
}
