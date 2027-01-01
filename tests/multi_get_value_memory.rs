//! The memory a `multi_get` hands its values out in serves the next one once
//! the caller lets go of them.
#![cfg(not(feature = "bytes_1"))]

use lsm_tree::{
    AbstractTree, AnyTree, Cache, CompressionType, Config, KvSeparationOptions, SeqNo,
    SequenceNumberCounter, Slice, fs::StdFs, get_tmp_folder,
};
use std::{collections::BTreeSet, sync::Arc};

const KEYS: u32 = 40;

/// Half of a value is noise and half one byte, so that a codec stores it
/// compressed, in more than a page.
fn value(i: u32) -> Vec<u8> {
    let mut state = u64::from(i) + 0x9E37_79B9_7F4A_7C15;
    (0..16_384)
        .map(|at| {
            if at % 1_024 < 512 {
                return 7;
            }
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn tree(folder: &std::path::Path, codec: CompressionType) -> lsm_tree::Result<AnyTree> {
    let tree = Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(StdFs))
    // No value outlives the caller in a cache.
    .use_cache(Arc::new(Cache::with_capacity_bytes(0)))
    .blob_compression(codec)
    .with_kv_separation(Some(KvSeparationOptions::default()))
    .open()?;
    for i in 0..KEYS {
        tree.insert(i.to_be_bytes(), value(i), 0);
    }
    tree.flush_active_memtable(0)?;
    Ok(tree)
}

fn batch(tree: &AnyTree) -> lsm_tree::Result<Vec<Slice>> {
    let keys: Vec<_> = (0..KEYS).map(u32::to_be_bytes).collect();
    let values: Vec<_> = tree
        .multi_get(&keys, SeqNo::MAX)?
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(KEYS as usize, values.len());
    for (i, got) in (0..KEYS).zip(&values) {
        assert_eq!(value(i), **got, "value {i}");
    }
    Ok(values)
}

fn places(values: &[Slice]) -> BTreeSet<*const u8> {
    values.iter().map(|value| value.as_ptr()).collect()
}

fn a_batch_reads_into_memory_let_go_of(codec: CompressionType) -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = tree(folder.path(), codec)?;

    let first = batch(&tree)?;
    let held = places(&first);
    // Values still held keep their memory, and their bytes.
    let second = batch(&tree)?;
    assert!(held.is_disjoint(&places(&second)));
    for (i, got) in (0..KEYS).zip(&first) {
        assert_eq!(value(i), **got, "value {i}");
    }

    let mut free = held;
    free.append(&mut places(&second));
    drop((first, second));
    let third = places(&batch(&tree)?);
    let reused = third.intersection(&free).count();
    assert_eq!(KEYS as usize, reused, "values in memory let go of");
    Ok(())
}

#[test]
fn values_stored_as_they_are_are_read_into_memory_let_go_of() -> lsm_tree::Result<()> {
    a_batch_reads_into_memory_let_go_of(CompressionType::None)
}

#[cfg(feature = "lz4")]
#[test]
fn compressed_values_are_decoded_into_memory_let_go_of() -> lsm_tree::Result<()> {
    a_batch_reads_into_memory_let_go_of(CompressionType::Lz4)
}
