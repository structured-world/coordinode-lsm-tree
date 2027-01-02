//! A batched read over a table whose filter or index is damaged hands the
//! table to the serial path, which reports the damage as a read of each key
//! alone reports it.

use crate::config::{BlockSizePolicy, PinningPolicy};
use crate::{AbstractTree, AnyTree, Config, SeqNo, SequenceNumberCounter};
use test_log::test;

const KEYS: u32 = 2_000;

fn key(i: u32) -> String {
    format!("k{i:06}")
}

/// A tree in `dir` whose filters and indexes are partitioned at every level,
/// from the first entry and in partitions small enough that a table has
/// many, and read on demand rather than pinned: a batch reads them in its
/// stages.
fn tree(dir: &std::path::Path) -> crate::Result<AnyTree> {
    tree_with_filters(dir, true)
}

/// A tree as [`tree`]'s, whose filters are partitioned when
/// `partitioned_filters` holds and whole otherwise.
fn tree_with_filters(dir: &std::path::Path, partitioned_filters: bool) -> crate::Result<AnyTree> {
    let runtime = crate::runtime_config::RuntimeConfig {
        index_partition_spill_threshold: 0,
        ..Default::default()
    };
    Config::new(
        dir,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_runtime_config(runtime)
    .filter_block_pinning_policy(PinningPolicy::all(false))
    .index_block_pinning_policy(PinningPolicy::all(false))
    .data_block_size_policy(BlockSizePolicy::all(512))
    .filter_block_partitioning_policy(PinningPolicy::all(partitioned_filters))
    .filter_block_partition_size_policy(BlockSizePolicy::all(256))
    .index_block_partitioning_policy(PinningPolicy::all(true))
    .index_block_partition_size_policy(BlockSizePolicy::all(256))
    .open()
}

/// Writes the keys into one table of the tree `open` opens in `dir`, and
/// returns its path and id.
fn write_table(
    dir: &std::path::Path,
    open: fn(&std::path::Path) -> crate::Result<AnyTree>,
) -> crate::Result<(std::path::PathBuf, crate::TableId)> {
    let tree = open(dir)?;
    for i in 0..KEYS {
        tree.insert(key(i), "value", u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let version = tree.current_version();
    let table = version.iter_tables().next().expect("the keys make a table");
    Ok((table.path.to_path_buf(), table.id()))
}

/// The batch's answer, and each key's alone, on the tree `open` reopens in
/// `dir`: both fail, the batch as the single reads do.
fn assert_batch_fails_as_single_reads(
    dir: &std::path::Path,
    open: fn(&std::path::Path) -> crate::Result<AnyTree>,
) -> crate::Result<()> {
    let keys: Vec<String> = (0..KEYS).step_by(40).map(key).collect();
    let single = {
        let tree = open(dir)?;
        keys.iter()
            .map(|key| tree.get(key, SeqNo::MAX))
            .collect::<crate::Result<Vec<_>>>()
    };
    let batched = open(dir)?.multi_get(&keys, SeqNo::MAX);
    let single = single.expect_err("the case under test: a read of the damaged table fails");
    let batched = batched.expect_err("the batch fails as the single reads do");
    assert_eq!(
        core::mem::discriminant(&batched),
        core::mem::discriminant(&single),
        "batched {batched:?}, single {single:?}"
    );
    Ok(())
}

/// A filter partition that reads clean but does not decode as a filter fails
/// the stage that asks it: the batch reads the table serially, which reports
/// the damage.
#[test]
fn a_filter_partition_that_does_not_decode_fails_the_batch_as_single_reads() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let (path, _) = write_table(dir.path(), tree)?;
    crate::test_forge::forge_fill_section_payload(&path, b"filter", 0xFF)?;
    assert_batch_fails_as_single_reads(dir.path(), tree)
}

/// A whole filter, so the index partitions are the first stage a batch reads.
fn tree_with_whole_filters(dir: &std::path::Path) -> crate::Result<AnyTree> {
    tree_with_filters(dir, false)
}

/// A table whose index addresses blocks past any block size fails the batch
/// as it fails a read of each key alone, rather than answering from it.
#[test]
fn an_index_handle_past_any_block_size_fails_the_batch_as_single_reads() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let (path, id) = write_table(dir.path(), tree_with_whole_filters)?;
    crate::test_forge::forge_tli_mirrors_oversized_handles(&path, id)?;
    assert_batch_fails_as_single_reads(dir.path(), tree_with_whole_filters)
}

/// A tree whose filters and indexes are whole, and whose data blocks the index
/// alone names.
fn tree_with_whole_indexes(dir: &std::path::Path) -> crate::Result<AnyTree> {
    Config::new(
        dir,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .filter_block_pinning_policy(PinningPolicy::all(false))
    .index_block_pinning_policy(PinningPolicy::all(false))
    .locator_policy(crate::config::LocatorPolicy::disabled())
    .open()
}

/// So does one whose index addresses data blocks past any block size: no
/// buffer of that size is asked for.
#[test]
fn a_data_block_handle_past_any_block_size_fails_the_batch_as_single_reads() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let (path, id) = write_table(dir.path(), tree_with_whole_indexes)?;
    crate::test_forge::forge_tli_mirrors_oversized_handles(&path, id)?;
    assert_batch_fails_as_single_reads(dir.path(), tree_with_whole_indexes)
}
