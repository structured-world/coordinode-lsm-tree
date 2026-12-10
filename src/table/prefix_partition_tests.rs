//! A partitioned filter indexes the prefixes of its keys, partition by
//! partition, and a prefix scan asks the partitions its range reaches.

use super::{BlockType, CompressionType, FilterBlock, KeyFilterAnswer, LookupFd, Table};
use crate::config::{BlockSizePolicy, PinningPolicy};
use crate::{AbstractTree, AnyTree, Config, SeqNo, SequenceNumberCounter, UserKey};
use alloc::sync::Arc;
use test_log::test;

/// Groups of keys: `g000:` through `g049:`, each over 100 keys.
const GROUPS: u32 = 50;
const PER_GROUP: u32 = 100;

/// The bytes through the first `:`.
struct UpToColon;
impl crate::PrefixExtractor for UpToColon {
    fn name(&self) -> &'static str {
        "up-to-colon"
    }

    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        Box::new(
            key.iter()
                .position(|&b| b == b':')
                .and_then(|at| key.get(..=at))
                .into_iter(),
        )
    }
}

fn key(group: u32, i: u32) -> String {
    format!("g{group:03}:{i:03}")
}

/// A tree whose filters are partitioned at every level into partitions of
/// 256 bytes, so a group's 100 keys run across partition ends.
fn tree(dir: &std::path::Path, extractor: bool) -> crate::Result<AnyTree> {
    let config = Config::new(
        dir,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(BlockSizePolicy::all(512))
    .filter_block_partitioning_policy(PinningPolicy::all(true))
    .filter_block_partition_size_policy(BlockSizePolicy::all(256));
    let config = if extractor {
        config.prefix_extractor(Arc::new(UpToColon))
    } else {
        config
    };
    config.open()
}

/// Writes every group's keys and compacts them into the last level.
fn fill(tree: &AnyTree) -> crate::Result<()> {
    let mut seqno = 0;
    for group in 0..GROUPS {
        for i in 0..PER_GROUP {
            tree.insert(key(group, i), "value", seqno);
            seqno += 1;
        }
    }
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 0)?;
    Ok(())
}

fn the_table(tree: &AnyTree) -> Table {
    let version = tree.current_version();
    let mut tables = version.iter_tables();
    let table = tables.next().expect("the keys make a table").clone();
    assert!(tables.next().is_none(), "one table");
    assert!(
        table.pinned_filter_index.is_some(),
        "the case under test: a partitioned filter"
    );
    table
}

/// What `table`'s filter says of `prefix`, asked as a scan over it asks.
fn prefix_answer(table: &Table, prefix: &[u8]) -> crate::Result<Option<KeyFilterAnswer>> {
    let (lower, upper) = crate::range::prefix_to_range(prefix);
    table.prefix_filter_answer(
        crate::hash::hash64(prefix),
        (
            lower.as_ref().map(AsRef::as_ref),
            upper.as_ref().map(AsRef::as_ref),
        ),
    )
}

/// The partitions of `table`'s filter, each as its last key and its filter.
fn partitions(table: &Table) -> crate::Result<Vec<(UserKey, FilterBlock)>> {
    let index = table
        .pinned_filter_index
        .as_ref()
        .expect("a partitioned filter");
    let mut partitions = Vec::new();
    for at in 0..index.len() {
        let handle = index.handle(at).expect("a partition below the count");
        let end = index.end_key(at).expect("a partition below the count");
        let block = table.load_block(
            &handle,
            BlockType::Filter,
            CompressionType::None,
            #[cfg(zstd_any)]
            None,
            &LookupFd::default(),
        )?;
        partitions.push((UserKey::from(end), FilterBlock::new(block)));
    }
    Ok(partitions)
}

/// A prefix scan over a table whose partitioned filter holds no key under the
/// prefix skips the table by the filter, reading none of its data blocks:
/// the prefix lies within the table's key range, between two groups, so only
/// the filter can rule it out. Before partitions indexed prefixes, every such
/// scan read a data block.
#[cfg(feature = "metrics")]
#[test]
fn a_prefix_scan_skips_a_partitioned_table_holding_no_key_under_it() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = tree(dir.path(), true)?;
    fill(&tree)?;
    let table = the_table(&tree);
    assert_eq!(
        table.metadata.prefix_extractor.as_deref(),
        Some(&b"up-to-colon"[..]),
        "the table names the extractor its partitions index"
    );
    assert!(table.prefix_filter.is_some());

    let metrics = Arc::clone(&table.metrics);
    let (loads, skips) = (
        metrics.data_block_load_count(),
        metrics.prefix_bloom_skips(),
    );
    // Between two groups, inside the table's key range: past the last group
    // the key range alone rules a prefix out.
    let gaps = GROUPS - 1;
    for group in 0..gaps {
        // `g007x:` sorts after every `g007:` key and before `g008:`.
        let absent = format!("g{group:03}x:");
        assert_eq!(
            tree.prefix(&absent, SeqNo::MAX, None).count(),
            0,
            "{absent}"
        );
    }
    assert_eq!(
        metrics.data_block_load_count(),
        loads,
        "data blocks read by scans of prefixes the table holds no key under"
    );
    assert_eq!(
        metrics.prefix_bloom_skips() - skips,
        gaps as usize,
        "each scan skipped the table by its filter"
    );

    // A prefix the table holds is let through and read whole.
    for group in [0, 7, GROUPS - 1] {
        let present = format!("g{group:03}:");
        assert_eq!(
            tree.prefix(&present, SeqNo::MAX, None).count(),
            PER_GROUP as usize,
            "{present}"
        );
    }
    Ok(())
}

/// Every partition holds the prefix of every key it covers, so a prefix whose
/// keys run across a partition's end is found from each partition they fall
/// in: no false negative wherever a scan's range starts. The verification
/// probe, which a repair trusts, agrees.
#[test]
fn every_partition_holds_the_prefixes_of_its_keys() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = tree(dir.path(), true)?;
    fill(&tree)?;
    let table = the_table(&tree);
    let partitions = partitions(&table)?;
    assert!(partitions.len() > 10, "{} partitions", partitions.len());

    let mut spanning = 0;
    let mut at = 0;
    for group in 0..GROUPS {
        let prefix = format!("g{group:03}:");
        let hash = crate::hash::hash64(prefix.as_bytes());
        let mut first_partition = None;
        for i in 0..PER_GROUP {
            let key = key(group, i);
            while partitions
                .get(at)
                .is_some_and(|(end, _)| key.as_bytes() > end.as_ref())
            {
                at += 1;
            }
            let (_, filter) = partitions.get(at).expect("a partition covers the key");
            assert!(
                filter.maybe_contains_hash(hash)?,
                "partition {at} covers {key} yet answers its prefix absent"
            );
            first_partition.get_or_insert(at);
        }
        if first_partition != Some(at) {
            spanning += 1;
        }
        assert_eq!(
            prefix_answer(&table, prefix.as_bytes())?,
            Some(KeyFilterAnswer::MayContain),
            "{prefix}"
        );
    }
    assert!(
        spanning >= 10,
        "the case under test: groups across a partition's end, {spanning} of them"
    );

    let extractor: Arc<dyn crate::PrefixExtractor> = Arc::new(UpToColon);
    table
        .verify_reconcile_gates(Some(&extractor), false)
        .map_err(|(gate, e)| {
            log::error!("gate {gate:?} failed");
            e
        })?;
    Ok(())
}

/// A table whose partitioned filter was written without prefixes names no
/// extractor, as every table partitioned before partitions indexed prefixes:
/// opened under an extractor, its filter is not asked of a prefix, and a scan
/// reads it whole.
#[test]
fn a_partitioned_filter_without_prefixes_is_not_asked_of_one() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let tree = tree(dir.path(), false)?;
        fill(&tree)?;
    }
    let tree = tree(dir.path(), true)?;
    let table = the_table(&tree);
    assert_eq!(table.metadata.prefix_extractor, None);
    assert!(table.prefix_filter.is_none());
    assert_eq!(prefix_answer(&table, b"g007:")?, None);
    assert_eq!(prefix_answer(&table, b"g007x:")?, None);
    assert_eq!(
        tree.prefix("g007:", SeqNo::MAX, None).count(),
        PER_GROUP as usize
    );
    Ok(())
}

/// A range past the last partition, which a table's key range reaches only by
/// a range tombstone's end, is ruled out by the partition index alone, no
/// filter answering, so no probe is counted for it.
#[test]
fn a_prefix_past_the_last_partition_is_ruled_out_by_the_index() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = tree(dir.path(), true)?;
    fill(&tree)?;
    let table = the_table(&tree);
    assert_eq!(
        prefix_answer(&table, b"h:")?,
        Some(KeyFilterAnswer::PastPartitions)
    );
    Ok(())
}

/// A range open below starts at the first partition: a prefix in it is found
/// there, and one no partition the range reaches holds is ruled out.
#[test]
fn a_range_open_below_asks_from_the_first_partition() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = tree(dir.path(), true)?;
    fill(&tree)?;
    let table = the_table(&tree);
    let answer = |prefix: &[u8], upper: &[u8]| {
        table.prefix_filter_answer(
            crate::hash::hash64(prefix),
            (
                core::ops::Bound::Unbounded,
                core::ops::Bound::Excluded(upper),
            ),
        )
    };
    assert_eq!(
        answer(b"g000:", b"g001")?,
        Some(KeyFilterAnswer::MayContain)
    );
    assert_eq!(answer(b"g000x:", b"g000y")?, Some(KeyFilterAnswer::Absent));
    Ok(())
}

/// A prefix scan whose range a table's key range reaches only by a range
/// tombstone's end lies past the table's last partition: the scan skips the
/// table by the partition index alone, reading none of its data blocks and
/// probing none of its filter's partitions.
#[cfg(feature = "metrics")]
#[test]
fn a_prefix_scan_past_the_last_partition_skips_the_table_unprobed() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = tree(dir.path(), true)?;
    let mut seqno = 0;
    for group in 0..GROUPS {
        for i in 0..PER_GROUP {
            tree.insert(key(group, i), "value", seqno);
            seqno += 1;
        }
    }
    // Past every key: the table's key range runs on to its end.
    tree.remove_range("h", "j", seqno);
    tree.flush_active_memtable(0)?;
    let table = the_table(&tree);
    assert_eq!(
        prefix_answer(&table, b"h:")?,
        Some(KeyFilterAnswer::PastPartitions),
        "the case under test: a range past the last partition"
    );

    let metrics = Arc::clone(&table.metrics);
    let (loads, skips, queries) = (
        metrics.data_block_load_count(),
        metrics.prefix_bloom_skips(),
        metrics.filter_queries(),
    );
    assert_eq!(tree.prefix("h:", SeqNo::MAX, None).count(), 0);
    assert_eq!(metrics.data_block_load_count(), loads, "data blocks read");
    assert_eq!(metrics.prefix_bloom_skips() - skips, 1, "the table skipped");
    assert_eq!(
        metrics.filter_queries(),
        queries,
        "filter partitions probed"
    );
    Ok(())
}

/// A partition index whose block reads clean but holds an entry that does not
/// decode fails the table's open. Its walk would end at that entry as at the
/// last partition, and a scan or a point read would take the end for no
/// partition left to hold its prefix or key, skipping rows the table holds.
#[test]
fn a_partition_index_entry_that_does_not_decode_fails_the_open() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("0");
    let mut writer = crate::table::Writer::new(path.clone(), 0, 0, Arc::new(crate::fs::StdFs))?
        .use_partitioned_filter()
        .use_filter_partition_size(256)
        .use_prefix_extractor(Some(Arc::new(UpToColon)));
    let mut seqno = 0;
    for group in 0..GROUPS {
        for i in 0..PER_GROUP {
            writer.write(crate::InternalValue::from_components(
                key(group, i).into_bytes(),
                b"value".to_vec(),
                seqno,
                crate::ValueType::Value,
            ))?;
            seqno += 1;
        }
    }
    let Some((_, checksum)) = writer.finish()? else {
        panic!("the table is written");
    };
    let recover = || {
        Table::recover(crate::table::RecoverParams::new(
            path.clone(),
            checksum,
            0,
            Arc::new(crate::fs::StdFs),
            crate::comparator::default_comparator(),
            Arc::new(crate::Cache::with_capacity_bytes(1_000_000)),
        ))
    };
    assert!(
        recover()?.pinned_filter_index.is_some(),
        "the case under test: a partitioned filter, its index read at open"
    );

    crate::test_forge::forge_filter_index_first_entry_undecodable(&path, 0)?;
    assert!(
        matches!(recover(), Err(crate::Error::InvalidTrailer)),
        "an undecodable partition index entry fails the open",
    );
    Ok(())
}

/// A filter's partitions whose read ahead the file refuses are read as each
/// is probed: the table opens, and prefix scans answer as they would.
#[test]
fn a_refused_read_ahead_of_the_filter_partitions_still_opens_the_table() -> crate::Result<()> {
    use crate::fs::{Fault, FaultOp, FaultRule};
    let fault = crate::fs::FaultFs::new(crate::fs::MemFs::new());
    let injector = fault.injector();
    injector.arm(FaultRule::new(
        FaultOp::Prefetch,
        Fault::Error(crate::io::ErrorKind::Unsupported),
    ));
    let tree = Config::new(
        "/refused",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .data_block_size_policy(BlockSizePolicy::all(512))
    .filter_block_partitioning_policy(PinningPolicy::all(true))
    .filter_block_partition_size_policy(BlockSizePolicy::all(256))
    .prefix_extractor(Arc::new(UpToColon))
    .open()?;
    fill(&tree)?;
    let table = the_table(&tree);
    let name = table
        .path
        .file_name()
        .expect("a table file")
        .to_string_lossy()
        .into_owned();
    assert!(
        !injector.prefetches_for(&name).is_empty(),
        "the case under test: the read ahead was asked for, and refused"
    );
    assert_eq!(
        tree.prefix("g007:", SeqNo::MAX, None).count(),
        PER_GROUP as usize
    );
    assert_eq!(tree.prefix("g007x:", SeqNo::MAX, None).count(), 0);
    Ok(())
}

/// Opening a table asks for its filter's partitions, the whole section in one
/// background read: a cold read of a key or a prefix no table holds then finds
/// the partition it probes in the page cache, rather than waiting on the
/// device for it table after table.
#[test]
fn opening_a_table_asks_for_its_filter_partitions_in_one_read() -> crate::Result<()> {
    let fault = crate::fs::FaultFs::new(crate::fs::MemFs::new());
    let injector = fault.injector();
    let tree = Config::new(
        "/prefetch",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .data_block_size_policy(BlockSizePolicy::all(512))
    .filter_block_partitioning_policy(PinningPolicy::all(true))
    .filter_block_partition_size_policy(BlockSizePolicy::all(256))
    .prefix_extractor(Arc::new(UpToColon))
    .open()?;
    fill(&tree)?;
    let table = the_table(&tree);
    let name = table
        .path
        .file_name()
        .expect("a table file")
        .to_string_lossy()
        .into_owned();
    let section = table
        .regions
        .filter
        .expect("a partitioned filter writes its partitions' section");
    let asked = injector.prefetches_for(&name);
    assert!(
        asked.contains(&(section.offset().0, u64::from(section.size()))),
        "the partitions' section {section:?} among {asked:?}",
    );
    Ok(())
}
