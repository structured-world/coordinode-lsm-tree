use crate::blob_tree::handle::Stored;
use crate::{AbstractTree, Config, SeqNo, SequenceNumberCounter, config::CompressionPolicy};
use test_log::test;

// NOTE: Tests that versions of the same key stay
// in the same table even if it needs to be rotated
//
// This avoids tables' key ranges overlapping
//
// http://github.com/fjall-rs/lsm-tree/commit/f46b6fe26a1e90113dc2dbb0342db160a295e616
#[test]
fn table_multi_writer_same_key_norotate() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
    .index_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
    .open()?;

    tree.insert("a", "a1".repeat(4_000), 0);
    tree.insert("a", "a2".repeat(4_000), 1);
    tree.insert("a", "a3".repeat(4_000), 2);
    tree.insert("a", "a4".repeat(4_000), 3);
    tree.insert("a", "a5".repeat(4_000), 4);
    tree.flush_active_memtable(0)?;
    assert_eq!(1, tree.table_count());
    assert_eq!(1, tree.len(SeqNo::MAX, None)?);

    tree.major_compact(1_024, 0)?;
    assert_eq!(1, tree.table_count());
    assert_eq!(1, tree.len(SeqNo::MAX, None)?);

    Ok(())
}

/// A compaction that cuts one table's values into many tables links each
/// output to the shared blob file over its own keys only: the key span a
/// link records restarts at every rotation instead of carrying the previous
/// output's first key.
#[test]
fn each_rotated_table_links_its_blob_file_over_its_own_keys() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(crate::KvSeparationOptions::default()))
    .open()?;
    // Enough rows that the index side alone spans several data blocks.
    for i in 0..3_000u32 {
        tree.insert(format!("key{i:05}"), "v".repeat(2_048), u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    assert_eq!(tree.blob_file_count(), 1);

    tree.major_compact(1_024, 1_000)?;
    let version = tree.current_version();
    let tables: Vec<_> = version.iter_tables().collect();
    assert!(tables.len() > 1, "the compaction cut several tables");
    for table in tables {
        let Some(links) = table.list_blob_file_references()? else {
            panic!("every value is separated");
        };
        let [link] = links.as_slice() else {
            panic!("one blob file backs every value: {links:?}");
        };
        assert_eq!(&link.first_key, table.metadata.key_range.min());
        assert_eq!(&link.last_key, table.metadata.key_range.max());
    }
    Ok(())
}

/// A synced flush cut into more tables than [`crate::fs::KEEP_OPEN_LIMIT`]
/// keeps only that many writing handles open for its install: the rest are
/// synced through the handle they were written with and closed at their
/// rotation, so a flush of thousands of tables does not hold a descriptor for
/// each and fail at the process's limit on every retry, and none is synced by
/// a handle opened after its inode may have left memory with its writeback
/// error.
#[test]
fn a_flush_of_many_tables_keeps_a_bounded_number_of_files_open() -> crate::Result<()> {
    use crate::fs::{FaultFs, StdFs, SyncKind};
    use crate::{InternalValue, UserKey};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let faulty = FaultFs::new(StdFs);
    let injector = faulty.injector();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(faulty);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        1,
        0,
        fs,
    )?
    .use_durability(crate::config::FlushDurability::Deferred)
    .use_keep_open(true);
    let tables = 3 * crate::fs::KEEP_OPEN_LIMIT;
    for i in 0..tables {
        mw.write(InternalValue::from_components(
            UserKey::from(format!("key{i:05}").into_bytes()),
            vec![0u8; 4_096],
            0,
            crate::ValueType::Value,
        ))?;
    }
    let written = mw.finish()?;
    assert_eq!(written.tables.len(), tables, "one table per key");
    assert_eq!(written.kept.len(), crate::fs::KEEP_OPEN_LIMIT);
    let synced: Vec<std::path::PathBuf> = injector
        .take_syncs()
        .into_iter()
        .filter(|(_, kind)| matches!(kind, SyncKind::File | SyncKind::FileData))
        .map(|(path, _)| path)
        .collect();
    assert_eq!(
        synced.len(),
        tables - crate::fs::KEEP_OPEN_LIMIT,
        "each table past the limit is synced before it closes"
    );
    for (id, _) in &written.kept {
        assert!(
            !synced.iter().any(|path| path.ends_with(id.to_string())),
            "a table kept open is left to the install's sync: {id}"
        );
    }
    Ok(())
}

/// The blob files a table links are handed to its writer only when it
/// rotates, and it writes them at `finish`: the table is full once they no
/// longer fit its target, before they reach the writer.
#[test]
fn the_linked_blob_files_count_toward_a_full_table() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        u64::MAX,
        1,
        fs,
    )?;
    // A block large enough that the table's size, not the state it holds for
    // `finish`, decides.
    mw.write(InternalValue::from_components(
        UserKey::from(b"a" as &[u8]),
        vec![0u8; 65_536],
        0,
        crate::ValueType::Value,
    ))?;
    mw.writer.spill_block()?;
    mw.target_size = mw.writer.output_size_hint() + 100;
    assert!(mw.writer.held_state_bytes() < mw.target_size);
    assert!(!mw.table_full());
    let key = UserKey::from(b"a" as &[u8]);
    for blob_file_id in 0..10 {
        mw.linked_blobs
            .register(blob_file_id, 1, Stored::Frames(1), &key, true);
    }
    assert!(mw.table_full(), "ten linked files take 464 bytes");
    Ok(())
}

/// Each linked blob file is an entry in the multi-writer's map and, once the
/// table rotates, a copy in its writer, far more than the 40 bytes it takes
/// on disk: the held state counts both, so a table linking many files is full
/// by its memory before its size.
#[test]
fn the_linked_blob_files_count_toward_the_held_state() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    const FILES: u64 = 1_000;
    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        u64::MAX,
        1,
        fs,
    )?;
    mw.write(InternalValue::from_components(
        UserKey::from(b"a" as &[u8]),
        b"v".to_vec(),
        0,
        crate::ValueType::Value,
    ))?;
    mw.writer.spill_block()?;
    let key = UserKey::from(b"a" as &[u8]);
    for blob_file_id in 0..FILES {
        mw.linked_blobs
            .register(blob_file_id, 1, Stored::Frames(1), &key, true);
    }
    // Their bytes on disk fit; their entries in memory do not.
    let linked = mw.linked_blobs.section_len();
    mw.target_size = mw.writer.output_size_hint() + linked + 100;
    assert!(mw.writer.held_state_bytes() + FILES * 64 >= mw.target_size);
    assert!(mw.table_full(), "{FILES} linked files held in memory");
    Ok(())
}

/// A columnar batch lands whole, so what an output holds before it, not after,
/// is what the next output carries anyway: a first batch holding more than the
/// target fills its table, and the next batch goes to a new one.
#[cfg(feature = "columnar")]
#[test]
fn a_first_columnar_batch_past_the_target_fills_its_table() -> crate::Result<()> {
    use crate::{InternalValue, fs::StdFs, table::columnar::entries_to_column_batch};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        u64::MAX,
        1,
        fs,
    )?
    .use_columnar(true);
    let entries: Vec<InternalValue> = (0..2_000u32)
        .map(|i| {
            InternalValue::from_components(
                format!("key{i:06}").into_bytes(),
                b"v".to_vec(),
                0,
                crate::ValueType::Value,
            )
        })
        .collect();
    mw.write_columnar_batch(&entries_to_column_batch(&entries)?)?;
    // Its bytes fit the target; the state it holds for `finish` does not.
    mw.target_size = mw.writer.output_size_hint() + 1;
    assert!(mw.writer.held_state_bytes() >= mw.target_size);
    assert!(mw.table_full(), "the first batch holds past the target");
    Ok(())
}

/// Rotation hands the linked blob files to the finishing writer and frees the
/// map, so a large map does not stay allocated under the next table, where
/// nothing counts it.
#[test]
fn rotation_frees_the_linked_blob_map() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        u64::MAX,
        1,
        fs,
    )?;
    mw.write(InternalValue::from_components(
        UserKey::from(b"a" as &[u8]),
        b"v".to_vec(),
        0,
        crate::ValueType::Value,
    ))?;
    let key = UserKey::from(b"a" as &[u8]);
    for blob_file_id in 0..1_000 {
        mw.linked_blobs
            .register(blob_file_id, 1, Stored::Frames(1), &key, true);
    }
    mw.pinned_key = Some(UserKey::from(b"b" as &[u8]));
    mw.rotate_at(None)?;
    assert_eq!(mw.linked_blobs.capacity(), 0);
    Ok(())
}

// Regression (#32): compaction clip must preserve RT covering gap between
// output tables.  Before the fix, MultiWriter clipped each RT to
// [first_key, upper_bound(last_key)) — RTs in the gap were dropped by all
// tables.  The fix clips to [first_key, next_table_first_key) during
// rotation, covering the gap, and widens key_range so point reads find it.
#[test]
fn clip_preserves_rt_covering_gap_between_output_tables() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().join("tables");
    std::fs::create_dir_all(&base_path)?;

    let id_gen = SequenceNumberCounter::default();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Tiny target_size to force rotation between "l" and "q"
    let mut mw =
        super::MultiWriter::new(base_path.clone(), id_gen, 100, 1, fs)?.use_clip_range_tombstones();

    mw.set_range_tombstones(vec![RangeTombstone::new(
        UserKey::from(b"m" as &[u8]),
        UserKey::from(b"p" as &[u8]),
        20,
    )]);

    // Table 1: keys [a, l]  — values large enough to fill a 4 KiB data
    // block and push file_pos past target_size so rotation fires on "q".
    mw.write(InternalValue::from_components(
        UserKey::from(b"a" as &[u8]),
        vec![0u8; 4_000],
        1,
        crate::ValueType::Value,
    ))?;
    mw.write(InternalValue::from_components(
        UserKey::from(b"l" as &[u8]),
        vec![0u8; 4_000],
        2,
        crate::ValueType::Value,
    ))?;
    // Table 2: keys [q, z]  — rotation happens before "q"
    mw.write(InternalValue::from_components(
        UserKey::from(b"q" as &[u8]),
        vec![0u8; 4_000],
        3,
        crate::ValueType::Value,
    ))?;
    mw.write(InternalValue::from_components(
        UserKey::from(b"z" as &[u8]),
        vec![0u8; 4_000],
        4,
        crate::ValueType::Value,
    ))?;

    let results = mw.finish()?.tables;
    assert!(
        results.len() >= 2,
        "expected 2+ output tables to verify gap, got {}",
        results.len(),
    );

    // Recover each output table and count preserved RTs
    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024));
    let comparator: crate::SharedComparator = Arc::new(crate::DefaultUserComparator);
    let mut total_rts = 0;

    for (table_id, checksum) in &results {
        let table = crate::Table::recover(crate::table::RecoverParams::new(
            base_path.join(table_id.to_string()),
            *checksum,
            *table_id,
            Arc::new(StdFs),
            comparator.clone(),
            cache.clone(),
        ))?;
        total_rts += table.range_tombstones().len();
    }

    assert!(
        total_rts > 0,
        "BUG: RT [m,p)@20 was dropped by compaction clip — \
         no output table preserved it (gap between tables)",
    );

    Ok(())
}

/// The keys a writer answers for, `[lower, upper)`, `None` for an end of
/// the key space.
type Answered<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

/// An output's key range and the range tombstones it holds.
type Output = (
    (Vec<u8>, Vec<u8>),
    Vec<crate::range_tombstone::RangeTombstone>,
);

/// Writes `keys` through a clipping writer holding the range tombstone
/// `[b, k)@20` and, when `outside` is given, keeping its pieces past the
/// outputs for tables outside the compaction; returns each output's key
/// range and tombstones.
fn clipped_outputs(keys: &[&[u8]], outside: Option<Answered<'_>>) -> crate::Result<Vec<Output>> {
    Ok(clipped_tables(keys, outside)?
        .iter()
        .map(|table| {
            let range = &table.metadata.key_range;
            (
                (range.min().to_vec(), range.max().to_vec()),
                table.range_tombstones().to_vec(),
            )
        })
        .collect())
}

/// The tables [`clipped_outputs`] describes.
fn clipped_tables(
    keys: &[&[u8]],
    outside: Option<Answered<'_>>,
) -> crate::Result<Vec<crate::Table>> {
    clipped_tables_ending(keys, outside, None)
}

/// [`clipped_tables`] of a writer told, once the rows are written, to end
/// before `end`.
fn clipped_tables_ending(
    keys: &[&[u8]],
    outside: Option<Answered<'_>>,
    end: Option<&[u8]>,
) -> crate::Result<Vec<crate::Table>> {
    use crate::range_tombstone::RangeTombstone;
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().join("tables");
    std::fs::create_dir_all(&base_path)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        64 * 1_024 * 1_024,
        1,
        fs,
    )?
    .use_clip_range_tombstones()
    // A compaction's outputs record their inputs and the output before them.
    .use_lineage(Some(vec![1_000]))
    .use_lineage_whole_run(true);
    let rt = RangeTombstone::new(
        UserKey::from(b"b".as_slice()),
        UserKey::from(b"k".as_slice()),
        20,
    );
    mw.set_range_tombstones(vec![rt.clone()]);
    if let Some((lower, upper)) = outside {
        mw.keep_tombstones_outside(super::TombstonesOutside {
            tombstones: vec![rt],
            lower: lower.map(UserKey::from),
            upper: upper.map(UserKey::from),
        });
    }
    for (seqno, key) in (1..).zip(keys) {
        mw.write(InternalValue::from_components(
            UserKey::from(*key),
            b"v".as_slice(),
            seqno,
            crate::ValueType::Value,
        ))?;
    }
    if let Some(end) = end {
        mw.answer_below(UserKey::from(end));
    }

    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024));
    let comparator: crate::SharedComparator = Arc::new(crate::DefaultUserComparator);
    mw.finish()?
        .tables
        .iter()
        .map(|(table_id, checksum)| {
            crate::Table::recover(crate::table::RecoverParams::new(
                base_path.join(table_id.to_string()),
                *checksum,
                *table_id,
                Arc::new(StdFs),
                comparator.clone(),
                cache.clone(),
            ))
        })
        .collect()
}

/// A pass that ends its slice early keeps no piece of a tombstone past that
/// end, and an end past the one it answers for widens nothing. Guards against a
/// slice deleting keys that the next one answers for.
#[test]
fn a_slice_ended_early_keeps_tombstones_up_to_its_end_only() -> crate::Result<()> {
    let greatest_end = |answered: Answered<'_>, end: &[u8]| -> crate::Result<Option<Vec<u8>>> {
        let tables = clipped_tables_ending(&[b"e", b"f"], Some(answered), Some(end))?;
        Ok(tables
            .iter()
            .flat_map(crate::Table::range_tombstones)
            .map(|rt| rt.end.to_vec())
            .max())
    };
    // The tombstone ends at `k`.
    assert_eq!(
        greatest_end((None, None), b"h")?.as_deref(),
        Some(&b"h"[..])
    );
    assert_eq!(
        greatest_end((None, Some(b"j")), b"h")?.as_deref(),
        Some(&b"h"[..])
    );
    assert_eq!(
        greatest_end((None, Some(b"h")), b"j")?.as_deref(),
        Some(&b"h"[..])
    );
    Ok(())
}

/// The outputs' lineage chain follows key order with pieces kept both below
/// and past the rows: manifest repair reads an unbroken chain's ranges from
/// its head's least key to its tail's greatest, so a table below the rows
/// chained after them would let a chain missing the rows' table claim its
/// keys.
#[test]
fn the_lineage_chain_follows_key_order_around_kept_pieces() -> crate::Result<()> {
    let tables = clipped_tables(&[b"e", b"f"], Some((None, None)))?;
    assert_eq!(tables.len(), 3, "below, rows, past");
    let ids: Vec<_> = tables.iter().map(crate::Table::id).collect();
    let Some(head) = tables.iter().find(|t| {
        !t.metadata
            .lineage_prev
            .is_some_and(|prev| ids.contains(&prev))
    }) else {
        panic!("the chain has a head");
    };
    let mut chain = vec![head];
    while let Some(next) = tables
        .iter()
        .find(|t| t.metadata.lineage_prev == chain.last().map(|t| t.id()))
    {
        chain.push(next);
    }
    let mins: Vec<_> = chain
        .iter()
        .map(|t| t.metadata.key_range.min().to_vec())
        .collect();
    assert_eq!(chain.len(), tables.len(), "one unbroken chain: {mins:?}");
    assert!(mins.is_sorted(), "chained in key order: {mins:?}");
    Ok(())
}

/// Whether some output both answers for `key` by its key range and holds a
/// tombstone covering it: what a point read of `key` needs to see it deleted.
fn deletes(outputs: &[Output], key: &[u8]) -> bool {
    outputs.iter().any(|((min, max), rts)| {
        min.as_slice() <= key
            && key <= max.as_slice()
            && rts
                .iter()
                .any(|rt| rt.start.as_ref() <= key && key < rt.end.as_ref())
    })
}

/// A tombstone reaching past the outputs' last key keeps its piece there for
/// a table outside the compaction: without it, a key of that table in the
/// piece's span reads back once the inputs are gone. A last output's clip
/// ends just past its last key, which alone would leave `[c\0, k)` to no one.
#[test]
fn a_tombstone_past_the_last_key_keeps_its_piece_for_tables_outside() -> crate::Result<()> {
    let outputs = clipped_outputs(&[b"a", b"c"], Some((None, None)))?;
    assert!(
        deletes(&outputs, b"bb"),
        "the piece among the keys: {outputs:?}"
    );
    assert!(
        deletes(&outputs, b"j"),
        "the piece past the last key: {outputs:?}"
    );
    assert_eq!(
        outputs.len(),
        2,
        "the piece past the keys is an output of its own"
    );
    Ok(())
}

/// The same below the first key: a writer whose keys start past a
/// tombstone's start keeps the piece before them.
#[test]
fn a_tombstone_before_the_first_key_keeps_its_piece_for_tables_outside() -> crate::Result<()> {
    let outputs = clipped_outputs(&[b"e", b"f"], Some((None, None)))?;
    assert!(
        deletes(&outputs, b"bb"),
        "the piece before the first key: {outputs:?}"
    );
    assert!(
        deletes(&outputs, b"j"),
        "the piece past the last key: {outputs:?}"
    );
    Ok(())
}

/// A writer keeps pieces only within the keys it answers for: past its upper
/// bound another range's writer does.
#[test]
fn a_kept_piece_stops_at_the_keys_the_writer_answers_for() -> crate::Result<()> {
    let outputs = clipped_outputs(&[b"a", b"c"], Some((None, Some(b"f"))))?;
    assert!(deletes(&outputs, b"e"), "below the bound: {outputs:?}");
    assert!(!deletes(&outputs, b"g"), "past the bound: {outputs:?}");
    Ok(())
}

/// A tombstone no table outside the compaction overlaps is clipped to the
/// outputs as before: no output of its own.
#[test]
fn without_tables_outside_a_tombstone_stays_clipped_to_the_outputs() -> crate::Result<()> {
    let outputs = clipped_outputs(&[b"a", b"c"], None)?;
    assert_eq!(outputs.len(), 1, "{outputs:?}");
    assert!(!deletes(&outputs, b"j"), "{outputs:?}");
    Ok(())
}

// Edge case (#32): RT spans past the next table's first key, so
// clipped.end == clip_upper.  Widening last_key to clip_upper would
// make adjacent tables' key_ranges overlap and break Run::get_for_key_cmp.
// Verify the RT is still written but key_range stays disjoint.
#[test]
fn clip_rt_spanning_next_table_does_not_overlap_key_ranges() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().join("tables");
    std::fs::create_dir_all(&base_path)?;

    let id_gen = SequenceNumberCounter::default();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    let mut mw =
        super::MultiWriter::new(base_path.clone(), id_gen, 100, 1, fs)?.use_clip_range_tombstones();

    // RT [m, r) — end "r" > next table's first key "q", so after
    // clipping to [first_key, clip_upper="q") the clipped.end == "q".
    mw.set_range_tombstones(vec![crate::range_tombstone::RangeTombstone::new(
        UserKey::from(b"m" as &[u8]),
        UserKey::from(b"r" as &[u8]),
        20,
    )]);

    // Table 1: [a, l]
    mw.write(InternalValue::from_components(
        UserKey::from(b"a" as &[u8]),
        vec![0u8; 4_000],
        1,
        crate::ValueType::Value,
    ))?;
    mw.write(InternalValue::from_components(
        UserKey::from(b"l" as &[u8]),
        vec![0u8; 4_000],
        2,
        crate::ValueType::Value,
    ))?;
    // Table 2: [q, z]
    mw.write(InternalValue::from_components(
        UserKey::from(b"q" as &[u8]),
        vec![0u8; 4_000],
        3,
        crate::ValueType::Value,
    ))?;
    mw.write(InternalValue::from_components(
        UserKey::from(b"z" as &[u8]),
        vec![0u8; 4_000],
        4,
        crate::ValueType::Value,
    ))?;

    let results = mw.finish()?.tables;
    assert!(results.len() >= 2);

    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024));
    let comparator: crate::SharedComparator = Arc::new(crate::DefaultUserComparator);

    let mut tables = Vec::new();
    for (table_id, checksum) in &results {
        tables.push(crate::Table::recover(crate::table::RecoverParams::new(
            base_path.join(table_id.to_string()),
            *checksum,
            *table_id,
            Arc::new(StdFs),
            comparator.clone(),
            cache.clone(),
        ))?);
    }

    // Key ranges must be disjoint: table1.max < table2.min
    let t1_max = tables[0].metadata.key_range.max();
    let t2_min = tables[1].metadata.key_range.min();
    assert!(
        t1_max.as_ref() < t2_min.as_ref(),
        "key_ranges must be disjoint: table1.max={t1_max:?} must be < table2.min={t2_min:?}",
    );

    // RT must still be written to at least one output table
    let total_rts: usize = tables.iter().map(|t| t.range_tombstones().len()).sum();
    assert!(
        total_rts > 0,
        "RT [m,r)@20 must be preserved in at least one output table",
    );

    Ok(())
}

// NOTE: Follow-up fix for non-disjoint output
//
// https://github.com/fjall-rs/lsm-tree/commit/1609a57c2314420b858d826790ecd1442aa76720
#[test]
fn table_multi_writer_same_key_norotate_2() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
    .index_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
    .open()?;

    tree.insert("a", "a1".repeat(4_000), 0);
    tree.insert("a", "a1".repeat(4_000), 1);
    tree.insert("a", "a1".repeat(4_000), 2);
    tree.insert("b", "a1".repeat(4_000), 0);
    tree.insert("c", "a1".repeat(4_000), 0);
    tree.insert("c", "a1".repeat(4_000), 1);
    tree.flush_active_memtable(0)?;
    assert_eq!(1, tree.table_count());
    assert_eq!(3, tree.len(SeqNo::MAX, None)?);

    tree.major_compact(1_024, 0)?;
    assert_eq!(3, tree.table_count());
    assert_eq!(3, tree.len(SeqNo::MAX, None)?);

    Ok(())
}

// D5b round-trip: the retrieval-ribbon locator section must survive the real
// table writer + reader path. With the policy enabled every inserted key
// recovers a `(block_id, slot)` from the on-disk section (validating the
// writer's per-key block_id/slot accumulation, not just synthetic inputs);
// with the policy disabled the section is absent entirely (zero bytes, the
// byte-identical guarantee).
#[test]
#[expect(
    clippy::expect_used,
    reason = "test asserts a freshly-written section is present + recovers"
)]
fn locator_section_round_trips_through_writer() -> crate::Result<()> {
    use crate::config::{LocatorPolicyEntry, LocatorPrecision};
    use crate::table::block::BlockType;
    use crate::table::locator::locate;
    use crate::{CompressionType, InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    // Small data blocks + many small KVs → many data blocks, so block_id is
    // non-trivial and the accumulation across block boundaries is exercised.
    let n = 2_000u64;

    let write_and_recover =
        |base: &std::path::Path, entry: LocatorPolicyEntry| -> crate::Result<crate::Table> {
            std::fs::create_dir_all(base)?;
            let mut mw = super::MultiWriter::new(
                base.to_path_buf(),
                SequenceNumberCounter::default(),
                64 * 1_024 * 1_024,
                1,
                fs.clone(),
            )?
            .use_data_block_size(4_096)
            .use_locator(entry);
            for i in 0..n {
                mw.write(InternalValue::from_components(
                    UserKey::from(i.to_be_bytes().as_slice()),
                    vec![0u8; 64],
                    1,
                    crate::ValueType::Value,
                ))?;
            }
            let results = mw.finish()?.tables;
            assert_eq!(results.len(), 1, "single output table expected");
            let (table_id, checksum) = results[0];
            crate::Table::recover(crate::table::RecoverParams::new(
                base.join(table_id.to_string()),
                checksum,
                table_id,
                Arc::new(StdFs),
                Arc::new(crate::DefaultUserComparator),
                Arc::new(crate::Cache::with_capacity_bytes(1 << 20)),
            ))
        };

    // 1) Enabled (auto widths): section present, every key recovers.
    let base_on = folder.path().join("on");
    let table = write_and_recover(
        &base_on,
        LocatorPolicyEntry::Enabled {
            precision: LocatorPrecision::Restart,
            block_id_bits: None,
            slot_bits: None,
        },
    )?;
    let handle = table
        .regions
        .locator
        .expect("locator section must be present when enabled");
    let block = table.load_block(
        &handle,
        BlockType::Locator,
        CompressionType::None,
        #[cfg(zstd_any)]
        None,
        &crate::table::util::LookupFd::default(),
    )?;
    let section_bytes: &[u8] = &block.data;
    let num_blocks = table.metadata.data_block_count;
    assert!(num_blocks > 1, "test should produce multiple data blocks");
    for i in 0..n {
        let h = crate::hash::hash64(&i.to_be_bytes());
        let (block_id, _slot) =
            locate(section_bytes, h)?.unwrap_or_else(|| panic!("inserted key {i} must locate"));
        assert!(
            block_id < num_blocks,
            "key {i}: block_id {block_id} >= data_block_count {num_blocks}",
        );
    }

    // 2) Disabled (default): no section (zero bytes, byte-identical).
    let base_off = folder.path().join("off");
    let table_off = write_and_recover(&base_off, LocatorPolicyEntry::None)?;
    assert!(
        table_off.regions.locator.is_none(),
        "disabled policy must emit no locator section",
    );

    Ok(())
}

/// A filter transformation whose record TRIGGERS the rotation belongs to the
/// output that would have received it — the NEW one. Rotation runs before
/// the triggering record is inserted, so at that moment the live counter
/// already carries its verdict; judging the finishing output by the live
/// counter would mark the UNTOUCHED old output transformed and leave the
/// transformed new output plain — after manifest loss, repair could then
/// discard the transformed output as derived and resurrect the pre-filter
/// value from its inputs.
#[test]
fn a_transform_on_the_rotation_boundary_belongs_to_the_new_output() -> crate::Result<()> {
    use crate::fs::StdFs;
    use crate::{InternalValue, UserKey};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    std::fs::create_dir_all(&base_path)?;

    let id_gen = SequenceNumberCounter::default();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let marker = Arc::new(portable_atomic::AtomicU64::new(0));

    // A target the two 4 KiB fillers pass once their block is written, and a
    // single key with the tail every table writes does not: rotation fires on
    // the key AFTER the fillers.
    let mut mw = super::MultiWriter::new(base_path.clone(), id_gen, 12_000, 1, fs)?
        .use_lineage(Some(vec![7, 8]))
        .use_transform_marker(Arc::clone(&marker));

    // Output 1: untouched keys.
    for key in [b"a" as &[u8], b"l"] {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            vec![0u8; 4_000],
            1,
            crate::ValueType::Value,
        ))?;
    }
    // The filter TRANSFORMS the next record (a Remove verdict replaces it
    // with a tombstone) — the adapter ticks the marker BEFORE the write, and
    // the write's rotation happens before the record is inserted.
    marker.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    mw.write(InternalValue::from_components(
        UserKey::from(b"q" as &[u8]),
        vec![],
        2,
        crate::ValueType::Tombstone,
    ))?;
    mw.write(InternalValue::from_components(
        UserKey::from(b"z" as &[u8]),
        vec![0u8; 100],
        3,
        crate::ValueType::Value,
    ))?;

    let results = mw.finish()?.tables;
    assert_eq!(
        results.len(),
        2,
        "the boundary transform forces two outputs"
    );

    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024));
    let comparator: crate::SharedComparator = Arc::new(crate::DefaultUserComparator);
    let mut lineages = Vec::new();
    for (table_id, checksum) in &results {
        let table = crate::Table::recover(crate::table::RecoverParams::new(
            base_path.join(table_id.to_string()),
            *checksum,
            *table_id,
            Arc::new(StdFs),
            comparator.clone(),
            cache.clone(),
        ))?;
        lineages.push((
            table.metadata.lineage.clone(),
            table.metadata.lineage_transformed,
        ));
    }
    assert_eq!(
        lineages,
        vec![(Some(vec![7, 8]), false), (Some(vec![7, 8]), true),],
        "both outputs keep their lineage; only the output holding the \
         transformed record carries the transformed marker",
    );
    Ok(())
}

/// Regression: output rotation must recognise a NEW user key by byte
/// identity, not by byte order. `MultiWriter::write` used `current_key <
/// new_key` to detect the next key, which under a comparator whose order is
/// not the byte order (here: reversed) is false for every key after the
/// first, so `target_size` was never consulted and the whole stream landed
/// in one table. Keys arrive in comparator order (descending bytes), each
/// with a value that fills a whole 4 KiB data block (so the block spills and
/// the size hint grows past the 100-byte target before the next key):
/// every key after the first must open a new output.
#[test]
fn multi_writer_rotates_under_a_non_lexicographic_comparator() -> crate::Result<()> {
    use crate::fs::StdFs;
    use crate::{InternalValue, UserKey};
    use std::sync::Arc;

    #[derive(Debug)]
    struct ReverseComparator;
    impl crate::comparator::UserComparator for ReverseComparator {
        fn name(&self) -> &'static str {
            "reverse-test"
        }
        fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
            b.cmp(a)
        }
        fn is_lexicographic(&self) -> bool {
            false
        }
    }

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    std::fs::create_dir_all(&base_path)?;

    let id_gen = SequenceNumberCounter::default();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(base_path, id_gen, 100, 1, fs)?
        .set_comparator(Arc::new(ReverseComparator));

    // Comparator order for a reversed comparator: byte-descending.
    for key in [b"z" as &[u8], b"l", b"a"] {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            vec![0u8; 4_096],
            1,
            crate::ValueType::Value,
        ))?;
    }

    let results = mw.finish()?.tables;
    assert_eq!(
        results.len(),
        3,
        "each new key exceeds the 100-byte target, so every key after the first opens a new output"
    );
    Ok(())
}

fn recover_outputs(
    base_path: &std::path::Path,
    results: &[(crate::TableId, crate::Checksum)],
) -> crate::Result<Vec<crate::Table>> {
    use crate::fs::StdFs;
    use std::sync::Arc;

    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024));
    let comparator: crate::SharedComparator = Arc::new(crate::DefaultUserComparator);
    results
        .iter()
        .map(|(table_id, checksum)| {
            crate::Table::recover(crate::table::RecoverParams::new(
                base_path.join(table_id.to_string()),
                *checksum,
                *table_id,
                Arc::new(StdFs),
                comparator.clone(),
                cache.clone(),
            ))
        })
        .collect()
}

/// A flush cuts each range tombstone into the zones of the outputs it spans
/// instead of copying the whole set into every output: the pieces of one
/// tombstone chain up to exactly its range, the first output reaches below
/// the memtable's first key and the last one above its last key.
#[test]
fn a_flush_cuts_each_tombstone_into_the_outputs_it_spans() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    // Every key passes the target with the tail every table writes, and the
    // few tombstones a rotation carries stay well under half of it.
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        4_000,
        1,
        fs,
    )?;
    let tombstones = [
        (b"a" as &[u8], b"c" as &[u8], 20),
        (b"k", b"r", 21),
        (b"w", b"zz", 22),
    ];
    mw.set_range_tombstones(
        tombstones
            .iter()
            .map(|&(start, end, seqno)| {
                RangeTombstone::new(UserKey::from(start), UserKey::from(end), seqno)
            })
            .collect(),
    );
    // Each key fills a block of its own and passes the target once written,
    // so the outputs' zones are (.., l), [l, q), [q, x), [x, ..).
    for key in [b"b" as &[u8], b"l", b"q", b"x"] {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            vec![0u8; 5_000],
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    assert_eq!(tables.len(), 4);

    let mut pieces: Vec<(SeqNo, Vec<u8>, Vec<u8>)> = tables
        .iter()
        .flat_map(|table| table.range_tombstones().iter())
        .map(|rt| (rt.seqno, rt.start.to_vec(), rt.end.to_vec()))
        .collect();
    pieces.sort();
    assert_eq!(pieces.len(), 6, "1 + 3 + 2 zones spanned: {pieces:?}");
    for &(start, end, seqno) in &tombstones {
        let own: Vec<_> = pieces.iter().filter(|p| p.0 == seqno).collect();
        assert_eq!(own.first().map(|p| p.1.as_slice()), Some(start));
        assert_eq!(own.last().map(|p| p.2.as_slice()), Some(end));
        for pair in own.windows(2) {
            assert_eq!(
                pair[0].2, pair[1].1,
                "pieces of @{seqno} must chain: {own:?}"
            );
        }
    }
    assert_eq!(tables[0].metadata.key_range.min().as_ref(), b"a");
    assert_eq!(tables[3].metadata.key_range.max().as_ref(), b"zz");
    Ok(())
}

/// A flush's tombstones starting past its last key reach no key's rotation
/// check: they are checked at their starts, so they spread over outputs of
/// tombstones alone near the target instead of all landing in the last one.
#[test]
fn a_flush_splits_its_tombstones_past_the_last_key() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    // Small enough that the tail an output of tombstones alone writes is a
    // good part of it.
    const TARGET: u64 = 12 * 1_024;
    const TOMBSTONES: usize = 2_000;

    // Pseudo-random bounds, so no codec shrinks the tombstone block.
    let bound = |seed: usize, mut key: Vec<u8>| {
        let mut state = (seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        while key.len() < 64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            key.extend_from_slice(&state.to_le_bytes());
        }
        key
    };
    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?;
    let tombstones: Vec<_> = (0..TOMBSTONES)
        .map(|i| {
            let prefix = format!("z{i:08}").into_bytes();
            let mut start = prefix.clone();
            start.push(0);
            let mut end = prefix;
            end.push(1);
            RangeTombstone::new(
                UserKey::from(bound(2 * i, start)),
                UserKey::from(bound(2 * i + 1, end)),
                5,
            )
        })
        .collect();
    mw.set_range_tombstones(tombstones.clone());
    for key in [b"a" as &[u8], b"b", b"c"] {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            b"v".to_vec(),
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    assert!(tables.len() > 1, "the tombstones must spread over outputs");

    let mut written: Vec<_> = tables
        .iter()
        .flat_map(|table| table.range_tombstones().iter())
        .map(|rt| (rt.start.to_vec(), rt.end.to_vec()))
        .collect();
    written.sort();
    let expected: Vec<_> = tombstones
        .iter()
        .map(|rt| (rt.start.to_vec(), rt.end.to_vec()))
        .collect();
    assert_eq!(written, expected, "each tombstone written once, whole");
    // Each output closes once it reaches the target, counting the tail, and
    // the sentinel block an output of tombstones alone writes: it passes the
    // target by the last entry at most.
    for table in &tables {
        let file_size = std::fs::metadata(base_path.join(table.id().to_string()))?.len();
        assert!(
            file_size <= TARGET + 512,
            "output of {file_size} bytes with {} tombstones overran the {TARGET}-byte target",
            table.range_tombstones().len(),
        );
    }
    Ok(())
}

/// Under a key-domain policy, the first output past the last key ends at its
/// domain's end and the pieces from there go to an output of tombstones alone;
/// every output of tombstones alone after it holds no key and so no domain.
/// Each tombstone past the last key is still written once, whatever number of
/// outputs it spreads over: closing a later one at the rows' domain end again
/// rewrote everything from that end on, once per output.
#[test]
fn a_flush_under_key_domains_writes_each_tombstone_past_the_last_key_once() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    /// One domain per first byte.
    struct FirstByte;
    impl crate::KeyDomains for FirstByte {
        fn domain_end(&self, key: &[u8]) -> Option<UserKey> {
            match key.first() {
                Some(&b) if b < u8::MAX => Some(UserKey::from([b + 1].as_slice())),
                _ => None,
            }
        }
    }

    const TARGET: u64 = 12 * 1_024;
    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?
    .use_key_domains(Some(Arc::new(FirstByte)));
    let tombstones: Vec<_> = (0..2_000usize)
        .map(|i| {
            let prefix = format!("z{i:08}").into_bytes();
            let mut start = prefix.clone();
            start.push(0);
            let mut end = prefix;
            end.push(1);
            RangeTombstone::new(
                UserKey::from(random_bound_of(2 * i, start, 64)),
                UserKey::from(random_bound_of(2 * i + 1, end, 64)),
                5,
            )
        })
        .collect();
    mw.set_range_tombstones(tombstones.clone());
    // Every row in the domain `[a, b)`, every tombstone past it.
    for key in [b"a1" as &[u8], b"a2", b"a3"] {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            b"v".to_vec(),
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    assert!(
        tables.len() > 2,
        "self-check: the tombstones spread over several outputs of their own"
    );

    let mut written: Vec<_> = tables
        .iter()
        .flat_map(|table| table.range_tombstones().iter())
        .map(|rt| (rt.start.to_vec(), rt.end.to_vec()))
        .collect();
    written.sort();
    let expected: Vec<_> = tombstones
        .iter()
        .map(|rt| (rt.start.to_vec(), rt.end.to_vec()))
        .collect();
    assert_eq!(written.len(), expected.len(), "each tombstone written once");
    assert_eq!(written, expected, "each tombstone written once, whole");
    Ok(())
}

/// The outputs `finish` opens for tombstones past the last key count toward
/// whether the writer's directory entries are durable: one made as its table
/// is written, past a pool that ran dry, leaves the install to sync the
/// folder, or a crash could lose a table the manifest names.
#[test]
fn an_output_opened_at_finish_counts_toward_entry_durability() -> crate::Result<()> {
    use crate::{
        InternalValue, UserKey,
        fs::{StdFs, SyncMode},
        range_tombstone::RangeTombstone,
        table::file_pool::TableFilePools,
    };
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    // A batch of three made ahead, its first file taken by another write: the
    // writer's first output and one more take pooled files, durable by name,
    // and every later one is made. Only the outputs `finish` opens then make
    // the writer's entries not durable.
    let pools = Arc::new(TableFilePools::new(
        SequenceNumberCounter::default(),
        3,
        SyncMode::Normal,
    ));
    drop(pools.claim_as(
        &base_path,
        &fs,
        None,
        true,
        crate::fs::WriteOrigin::FlushTable,
        None,
    )?);
    let mut mw = super::MultiWriter::from_pool(
        base_path,
        super::TableFiles::new(pools, None, crate::fs::WriteOrigin::FlushTable, None),
        12 * 1_024,
        0,
        fs,
    )?;
    mw.set_range_tombstones(
        (0..2_000usize)
            .map(|i| {
                let prefix = format!("z{i:08}").into_bytes();
                let mut start = prefix.clone();
                start.push(0);
                let mut end = prefix;
                end.push(1);
                RangeTombstone::new(
                    UserKey::from(random_bound_of(2 * i, start, 64)),
                    UserKey::from(random_bound_of(2 * i + 1, end, 64)),
                    5,
                )
            })
            .collect(),
    );
    mw.write(InternalValue::from_components(
        UserKey::from(b"a" as &[u8]),
        b"v".to_vec(),
        1,
        crate::ValueType::Value,
    ))?;

    let written = mw.finish()?;
    assert!(
        written.tables.len() > 1,
        "self-check: the tombstones spread over outputs opened at finish"
    );
    assert!(
        !written.entries_durable,
        "an output made past the dry pool is not durable by name"
    );
    Ok(())
}

/// Every table carries its tail, and closing a table does not shed it: a
/// target below the tail and a block still gives tables of a block each, not
/// of one key each.
#[test]
fn a_target_below_the_table_tail_still_fills_a_block() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    const KEYS: u32 = 4_000;
    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        4_096,
        1,
        fs,
    )?;
    let mut bytes = 0;
    for i in 0..KEYS {
        let key = format!("key{i:06}").into_bytes();
        let value = random_bound_of(i as usize, Vec::new(), 24);
        bytes += key.len() + value.len() + crate::table::writer::ENTRY_HEAD;
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            value,
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = mw.finish()?.tables.len();
    // A block each, closed past nine tenths of 4 KiB by what its entries
    // count, and a partial one at the end.
    let blocks = bytes / crate::table::writer::nearly_full(4_096) + 1;
    assert!(
        tables <= blocks,
        "{tables} tables for {KEYS} keys in {blocks} blocks",
    );
    Ok(())
}

/// An output of tombstones alone carries its synthetic table, which closing
/// it does not shed. With a target below that table, the outputs past the
/// last key still take a block's worth of tombstones each, by their bytes or
/// the entries they hold, not one tombstone each.
#[test]
fn outputs_of_tombstones_alone_below_their_fixed_table_fill_a_block() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TOMBSTONES: usize = 300;
    let tombstones: Vec<_> = (0..TOMBSTONES)
        .map(|i| {
            let prefix = format!("z{i:08}").into_bytes();
            let mut start = prefix.clone();
            start.push(0);
            let mut end = prefix;
            end.push(1);
            RangeTombstone::new(
                UserKey::from(random_bound(2 * i, start)),
                UserKey::from(random_bound(2 * i + 1, end)),
                5,
            )
        })
        .collect();
    let (_folder, tables) = flush_outputs(4_096, &[b"a"], tombstones)?;
    // A block's worth of these entries in memory is several of them. The
    // first output holds the record, the last whatever is left.
    let alone = tables
        .get(1..tables.len().saturating_sub(1))
        .unwrap_or_default();
    assert!(!alone.is_empty(), "the tombstones must spread over outputs");
    for table in alone {
        assert!(
            table.range_tombstones().len() >= 4,
            "an output of {} tombstones among {} outputs",
            table.range_tombstones().len(),
            tables.len(),
        );
    }
    Ok(())
}

/// An output of tombstones alone builds the filter over its sentinel at
/// `finish`: with an extractor yielding every prefix of a long bound, that
/// build takes a good part of the target, so such outputs close on fewer
/// tombstones than without it.
#[test]
fn outputs_of_tombstones_alone_count_their_sentinel_filter_build() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    const LEN: usize = 4_000;
    let target =
        2 * crate::table::filter::ribbon::burr::builder::build_peak_bytes(LEN + 1, false) as u64;
    let outputs = |extractor: Option<Arc<dyn crate::prefix::PrefixExtractor>>| {
        let folder = tempfile::tempdir()?;
        let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
        let mut mw = super::MultiWriter::new(
            folder.path().to_path_buf(),
            SequenceNumberCounter::default(),
            target,
            1,
            fs,
        )?
        .use_prefix_extractor(extractor);
        mw.set_range_tombstones(
            (0..64)
                .map(|i| {
                    let prefix = format!("z{i:08}").into_bytes();
                    let mut start = prefix.clone();
                    start.push(0);
                    let mut end = prefix;
                    end.push(1);
                    RangeTombstone::new(
                        UserKey::from(random_bound_of(2 * i, start, LEN)),
                        UserKey::from(random_bound_of(2 * i + 1, end, LEN)),
                        5,
                    )
                })
                .collect(),
        );
        mw.write(InternalValue::from_components(
            UserKey::from(b"a" as &[u8]),
            b"v".to_vec(),
            1,
            crate::ValueType::Value,
        ))?;
        crate::Result::Ok(mw.finish()?.tables.len())
    };
    let plain = outputs(None)?;
    let with_prefixes = outputs(Some(Arc::new(AllPrefixes)))?;
    assert!(
        2 * with_prefixes >= 3 * plain,
        "{with_prefixes} outputs with the prefixes, {plain} without",
    );
    Ok(())
}

/// A tombstone spanning many keys is carried into every output, like the
/// tail every table ends with, and closing one sheds none of it: with a
/// target below that tail, the outputs still take a block's worth of keys
/// each, not one key each.
#[test]
fn a_carried_tombstone_does_not_close_a_table_on_every_key() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const KEYS: usize = 1_000;
    let keys: Vec<Vec<u8>> = (0..KEYS).map(|i| format!("k{i:05}").into_bytes()).collect();
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let tombstone = RangeTombstone::new(
        UserKey::from(b"k" as &[u8]),
        UserKey::from(b"l" as &[u8]),
        5,
    );
    let (_folder, tables) = flush_outputs(4_096, &keys, vec![tombstone])?;
    assert!(
        tables.len() <= KEYS / 20,
        "{} outputs for {KEYS} keys",
        tables.len(),
    );
    Ok(())
}

/// A tombstone past the last key with a long bound sizes the synthetic table
/// every output of tombstones alone is estimated with; the short ones before
/// it still pack a block's worth into each such output, not one each.
#[test]
fn one_long_trailing_bound_does_not_fragment_the_tombstones_before_it() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TOMBSTONES: usize = 200;
    let mut tombstones: Vec<_> = (0..TOMBSTONES)
        .map(|i| {
            let start = format!("x{i:05}").into_bytes();
            let mut end = start.clone();
            end.push(0);
            RangeTombstone::new(UserKey::from(start), UserKey::from(end), 5)
        })
        .collect();
    tombstones.push(RangeTombstone::new(
        UserKey::from(random_bound_of(1, b"y".to_vec(), 20_000)),
        UserKey::from(b"z" as &[u8]),
        5,
    ));
    let (_folder, tables) = flush_outputs(4_096, &[b"a"], tombstones)?;
    assert!(
        tables.len() <= TOMBSTONES / 4,
        "{} outputs for {TOMBSTONES} short tombstones",
        tables.len(),
    );
    Ok(())
}

/// The first tombstones past a flush's last key can all share one start: the
/// output holding the records has no tombstone yet, and the check at that
/// start still counts the group, so it does not land on that output.
#[test]
fn a_flush_counts_a_first_start_group_past_its_records() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TARGET: u64 = 32 * 1_024;
    let keys: Vec<Vec<u8>> = (0..100).map(|i| format!("k{i:05}").into_bytes()).collect();
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    // The group alone passes the target.
    let group = (0..600)
        .map(|i| {
            RangeTombstone::new(
                UserKey::from(b"y" as &[u8]),
                UserKey::from(random_bound(i, b"y\x01".to_vec())),
                5,
            )
        })
        .collect();
    let (folder, tables) = flush_outputs(TARGET, &keys, group)?;
    let Some(records) = tables.first() else {
        panic!("a flush writes an output");
    };
    let file_size = std::fs::metadata(folder.path().join(records.id().to_string()))?.len();
    assert!(
        file_size <= TARGET + 4 * 1_024,
        "the output of records took {} tombstones in {file_size} bytes",
        records.range_tombstones().len(),
    );
    Ok(())
}

/// Every byte prefix of a key is a token.
struct AllPrefixes;

impl crate::prefix::PrefixExtractor for AllPrefixes {
    fn name(&self) -> &'static str {
        "all-prefixes"
    }

    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        Box::new((1..=key.len()).filter_map(|end| key.get(..end)))
    }
}

/// An output of tombstones alone writes a sentinel entry, and each section
/// the writer is configured for records it: a partitioned index and filter,
/// the zone map, the seqno bounds, the locator, and a filter holding the
/// sentinel's prefixes. The split counts all of them, so such an output still
/// ends near its target.
#[test]
fn a_flush_counts_every_section_of_an_output_of_tombstones_alone() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    const TARGET: u64 = 32 * 1_024;
    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?
    .use_adaptive_index(0)
    .use_partitioned_filter()
    .use_zone_map(true)
    .use_seqno_in_index(true)
    .use_locator(crate::config::LocatorPolicyEntry::Enabled {
        precision: crate::config::LocatorPrecision::Entry,
        block_id_bits: None,
        slot_bits: None,
    })
    .use_prefix_extractor(Some(Arc::new(AllPrefixes)));
    let tombstones: Vec<_> = (0..40)
        .map(|i| {
            let prefix = format!("z{i:08}").into_bytes();
            let mut start = prefix.clone();
            start.push(0);
            let mut end = prefix;
            end.push(1);
            RangeTombstone::new(
                UserKey::from(random_bound_of(2 * i, start, 1_000)),
                UserKey::from(random_bound_of(2 * i + 1, end, 1_000)),
                5,
            )
        })
        .collect();
    mw.set_range_tombstones(tombstones);
    mw.write(InternalValue::from_components(
        UserKey::from(b"a" as &[u8]),
        b"v".to_vec(),
        1,
        crate::ValueType::Value,
    ))?;
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    assert!(tables.len() > 1, "the tombstones must spread over outputs");
    for table in &tables {
        let file_size = std::fs::metadata(base_path.join(table.id().to_string()))?.len();
        assert!(
            file_size <= TARGET + 512,
            "output of {file_size} bytes with {} tombstones overran the {TARGET}-byte target",
            table.range_tombstones().len(),
        );
    }
    Ok(())
}

/// `key` extended to 64 bytes with a pseudo-random tail from `seed`, so no
/// codec shrinks a block of such bounds.
fn random_bound(seed: usize, key: Vec<u8>) -> Vec<u8> {
    random_bound_of(seed, key, 64)
}

/// `key` extended to at least `len` bytes with a pseudo-random tail.
fn random_bound_of(seed: usize, mut key: Vec<u8>, len: usize) -> Vec<u8> {
    let mut state = (seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    while key.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        key.extend_from_slice(&state.to_le_bytes());
    }
    key
}

/// A flush over `keys` with `tombstones`, recovered.
fn flush_outputs(
    target: u64,
    keys: &[&[u8]],
    tombstones: Vec<crate::range_tombstone::RangeTombstone>,
) -> crate::Result<(tempfile::TempDir, Vec<crate::Table>)> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        target,
        1,
        fs,
    )?;
    mw.set_range_tombstones(tombstones);
    for &key in keys {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            b"v".to_vec(),
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    Ok((folder, tables))
}

/// The tombstones sharing the greatest start follow no later start at which
/// the output could be checked: the check at their start counts them, so
/// they are split from what came before instead of overrunning its output.
#[test]
fn a_flush_counts_the_last_start_group_before_it_lands() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TARGET: u64 = 32 * 1_024;
    let disjoint = (0..100).map(|i| {
        let prefix = format!("x{i:08}").into_bytes();
        let mut start = prefix.clone();
        start.push(0);
        let mut end = prefix;
        end.push(1);
        RangeTombstone::new(
            UserKey::from(random_bound(2 * i, start)),
            UserKey::from(random_bound(2 * i + 1, end)),
            5,
        )
    });
    let group = (0..200).map(|i| {
        RangeTombstone::new(
            UserKey::from(b"y" as &[u8]),
            UserKey::from(random_bound(1_000 + i, b"y\x01".to_vec())),
            5,
        )
    });
    let tombstones: Vec<_> = disjoint.chain(group).collect();
    let (folder, tables) = flush_outputs(TARGET, &[b"a", b"b", b"c"], tombstones)?;
    for table in &tables {
        let file_size = std::fs::metadata(folder.path().join(table.id().to_string()))?.len();
        assert!(
            file_size <= TARGET + 4 * 1_024,
            "output of {file_size} bytes with {} tombstones overran the {TARGET}-byte target",
            table.range_tombstones().len(),
        );
    }
    Ok(())
}

/// The check at the last start counts the group starting there by its
/// entries in memory as well as its bytes: a group of short tombstones whose
/// bytes fit but whose entries do not is split from what came before.
#[test]
fn a_flush_counts_the_entries_of_the_last_start_group() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TARGET: u64 = 32 * 1_024;
    // Sized by an entry: the group alone fits the target, not with the rest.
    let entry = core::mem::size_of::<RangeTombstone>() as u64;
    let group_len = u16::try_from(TARGET * 7 / 8 / entry).unwrap_or(u16::MAX);
    let disjoint_len = u16::try_from(TARGET / 4 / entry).unwrap_or(u16::MAX);
    let disjoint = (0..disjoint_len).map(|i| {
        let mut start = b"x".to_vec();
        start.extend_from_slice(&i.to_be_bytes());
        let mut end = start.clone();
        end.push(0);
        RangeTombstone::new(UserKey::from(start), UserKey::from(end), 5)
    });
    let group = (0..group_len).map(|i| {
        let mut end = b"y\x01".to_vec();
        end.extend_from_slice(&i.to_be_bytes());
        RangeTombstone::new(UserKey::from(b"y" as &[u8]), UserKey::from(end), 5)
    });
    let tombstones: Vec<_> = disjoint.chain(group).collect();
    let (_folder, tables) = flush_outputs(TARGET, &[b"a", b"b", b"c"], tombstones)?;
    for table in &tables {
        let held = table.range_tombstones().len() as u64 * entry;
        assert!(
            held <= TARGET,
            "{} tombstone entries hold {held} bytes against the {TARGET}-byte target",
            table.range_tombstones().len(),
        );
    }
    Ok(())
}

/// Tombstones overlapping one another cannot be split below their overlap:
/// every output from their common span holds a piece of each. An output is
/// not rotated when what it would carry into the next fills half the target,
/// so such a set lands in one output instead of in one per key.
#[test]
fn an_overlapping_set_past_the_target_is_not_carried_from_output_to_output() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TOMBSTONES: usize = 3_000;
    let tombstones = (0..TOMBSTONES)
        .map(|i| {
            RangeTombstone::new(
                UserKey::from(b"a" as &[u8]),
                UserKey::from(random_bound(i, b"z".to_vec())),
                5,
            )
        })
        .collect();
    let keys: Vec<Vec<u8>> = (0..10).map(|i| format!("k{i}").into_bytes()).collect();
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let (_folder, tables) = flush_outputs(32 * 1_024, &keys, tombstones)?;
    let pieces: usize = tables.iter().map(|t| t.range_tombstones().len()).sum();
    assert!(
        pieces <= 2 * TOMBSTONES,
        "{pieces} pieces over {} outputs for {TOMBSTONES} tombstones",
        tables.len(),
    );
    Ok(())
}

/// Short overlapping tombstones fill an output by the entries they hold in
/// memory long before their bytes do; what a rotation would carry is judged
/// the same way, so they are not carried from output to output either.
#[test]
fn short_overlapping_tombstones_are_not_carried_by_their_memory() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TOMBSTONES: u16 = 800;
    let tombstones = (0..TOMBSTONES)
        .map(|i| {
            let mut end = b"z".to_vec();
            end.extend_from_slice(&i.to_be_bytes());
            RangeTombstone::new(UserKey::from(b"a" as &[u8]), UserKey::from(end), 5)
        })
        .collect();
    let keys: Vec<Vec<u8>> = (0..10).map(|i| format!("k{i}").into_bytes()).collect();
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let (_folder, tables) = flush_outputs(32 * 1_024, &keys, tombstones)?;
    let pieces: usize = tables.iter().map(|t| t.range_tombstones().len()).sum();
    assert!(
        pieces <= 2 * usize::from(TOMBSTONES),
        "{pieces} pieces over {} outputs for {TOMBSTONES} tombstones",
        tables.len(),
    );
    Ok(())
}

/// Each tombstone piece holds its bounds in memory besides its entry, and
/// the block buffer holds them again: an output of long-bounded tombstones
/// is full by both copies, not by its encoded bytes alone.
#[test]
fn a_flush_output_holds_its_tombstone_bounds_within_the_target() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TARGET: u64 = 64 * 1_024;
    const KEYS: usize = 400;
    let key = |i: usize| format!("{i:05}").into_bytes();
    let tombstones = (0..KEYS)
        .map(|i| {
            let mut start = key(i);
            start.push(0);
            let mut end = key(i);
            end.push(1);
            RangeTombstone::new(
                UserKey::from(random_bound_of(2 * i, start, 500)),
                UserKey::from(random_bound_of(2 * i + 1, end, 500)),
                5,
            )
        })
        .collect();
    let keys: Vec<Vec<u8>> = (0..KEYS).map(key).collect();
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let (_folder, tables) = flush_outputs(TARGET, &keys, tombstones)?;
    let entry = core::mem::size_of::<RangeTombstone>() as u64;
    for table in &tables {
        // Entries, their bounds, and the block they are encoded into.
        let held: u64 = table
            .range_tombstones()
            .iter()
            .map(|rt| {
                let bounds = (rt.start.len() + rt.end.len()) as u64;
                entry + bounds + 12 + bounds
            })
            .sum();
        assert!(
            held <= TARGET + 2 * 1_024,
            "{} tombstones hold {held} bytes against the {TARGET}-byte target",
            table.range_tombstones().len(),
        );
    }
    Ok(())
}

/// An output of many short tombstone pieces holds each as an entry in memory
/// until `finish`, far larger than its encoded bytes: the held state counts
/// the entries, so such an output rotates by its memory near the target.
#[test]
fn a_flush_output_holds_its_tombstone_entries_within_the_target() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TARGET: u64 = 32 * 1_024;
    const KEYS: usize = 4_000;
    let key = |i: usize| format!("{i:05}").into_bytes();
    // Four short tombstones in the gap after each key.
    let tombstones = (0..KEYS)
        .flat_map(|i| {
            (0..4_u8).map(move |j| {
                let mut start = key(i);
                start.push(2 * j);
                let mut end = key(i);
                end.push(2 * j + 1);
                RangeTombstone::new(UserKey::from(start), UserKey::from(end), 5)
            })
        })
        .collect();
    let keys: Vec<Vec<u8>> = (0..KEYS).map(key).collect();
    let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let (_folder, tables) = flush_outputs(TARGET, &keys, tombstones)?;
    let entry = core::mem::size_of::<RangeTombstone>() as u64;
    for table in &tables {
        let held = table.range_tombstones().len() as u64 * entry;
        assert!(
            held <= TARGET,
            "{} tombstone entries hold {held} bytes against the {TARGET}-byte target",
            table.range_tombstones().len(),
        );
    }
    Ok(())
}

/// An output of tombstones alone takes its key range from them in the
/// comparator's order, not in byte order: under a reversed comparator the
/// byte-wise least start and greatest end leave the ends of the range out.
#[test]
fn an_output_of_tombstones_alone_orders_its_range_by_the_comparator() -> crate::Result<()> {
    use crate::{UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    #[derive(Debug)]
    struct ReverseComparator;
    impl crate::comparator::UserComparator for ReverseComparator {
        fn name(&self) -> &'static str {
            "reverse-test"
        }
        fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
            b.cmp(a)
        }
        fn is_lexicographic(&self) -> bool {
            false
        }
    }

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let comparator: crate::SharedComparator = Arc::new(ReverseComparator);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        u64::MAX,
        1,
        fs,
    )?
    .set_comparator(comparator.clone());
    // In reverse order "z" < "y" < "m" < "a".
    mw.set_range_tombstones(vec![
        RangeTombstone::new(
            UserKey::from(b"z" as &[u8]),
            UserKey::from(b"m" as &[u8]),
            5,
        ),
        RangeTombstone::new(
            UserKey::from(b"y" as &[u8]),
            UserKey::from(b"a" as &[u8]),
            6,
        ),
    ]);
    let results = mw.finish()?.tables;
    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024));
    for (table_id, checksum) in &results {
        let table = crate::Table::recover(crate::table::RecoverParams::new(
            base_path.join(table_id.to_string()),
            *checksum,
            *table_id,
            Arc::new(StdFs),
            comparator.clone(),
            cache.clone(),
        ))?;
        assert_eq!(table.metadata.key_range.min().as_ref(), b"z");
        assert_eq!(table.metadata.key_range.max().as_ref(), b"a");
    }
    assert_eq!(results.len(), 1);
    Ok(())
}

/// A compaction's last output cuts its tombstones past its last key in the
/// comparator's order. The byte successor of the last key sorts before it
/// under a reversed comparator, so cutting there would leave the last key out
/// of the tombstone over it.
#[test]
fn a_last_output_keeps_its_last_key_under_its_tombstone_in_comparator_order() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    #[derive(Debug)]
    struct ReverseComparator;
    impl crate::comparator::UserComparator for ReverseComparator {
        fn name(&self) -> &'static str {
            "reverse-test"
        }
        fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
            b.cmp(a)
        }
    }

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let comparator: crate::SharedComparator = Arc::new(ReverseComparator);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        u64::MAX,
        1,
        fs,
    )?
    .set_comparator(comparator.clone())
    .use_clip_range_tombstones();
    // In reverse order "c" < "b" < "a" < "A": the tombstone covers "a", the
    // output's last key.
    mw.set_range_tombstones(vec![RangeTombstone::new(
        UserKey::from(b"b" as &[u8]),
        UserKey::from(b"A" as &[u8]),
        5,
    )]);
    for key in [b"c" as &[u8], b"a"] {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            b"v".to_vec(),
            1,
            crate::ValueType::Value,
        ))?;
    }
    let results = mw.finish()?.tables;
    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024));
    let [(table_id, checksum)] = results.as_slice() else {
        panic!("one output, got {}", results.len());
    };
    let table = crate::Table::recover(crate::table::RecoverParams::new(
        base_path.join(table_id.to_string()),
        *checksum,
        *table_id,
        Arc::new(StdFs),
        comparator.clone(),
        cache,
    ))?;
    let covers_a = table.range_tombstones().iter().any(|rt| {
        comparator.compare(&rt.start, b"a") != core::cmp::Ordering::Greater
            && comparator.compare(b"a", &rt.end) == core::cmp::Ordering::Less
    });
    assert!(
        covers_a,
        "the last key lies under its tombstone: {:?}",
        table.range_tombstones()
    );
    Ok(())
}

/// Each output of a flush visits only the tombstones overlapping its zone, not
/// the whole set: disjoint tombstones spread over many outputs cost a bounded
/// number of comparisons each, however many outputs the flush writes.
#[test]
fn a_flush_cuts_each_zone_without_rescanning_every_tombstone() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::MemFs, range_tombstone::RangeTombstone};
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    #[derive(Debug, Default)]
    struct CountingComparator(AtomicU64);
    impl crate::comparator::UserComparator for CountingComparator {
        fn name(&self) -> &'static str {
            "counting-test"
        }
        fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
            self.0.fetch_add(1, Ordering::Relaxed);
            a.cmp(b)
        }
    }

    // Comparisons a flush of `n` keys, each followed by a tombstone of its
    // own and each filling an output, makes.
    let comparisons = |n: u32| -> crate::Result<u64> {
        // In memory: a device would sync each of the many outputs, for up to a
        // minute, and the comparisons are the same.
        let folder = std::path::PathBuf::from("/tables");
        let fs: Arc<dyn crate::fs::Fs> = Arc::new(MemFs::new());
        fs.create_dir_all(&folder)?;
        let comparator = Arc::new(CountingComparator::default());
        let mut mw = super::MultiWriter::new(folder, SequenceNumberCounter::default(), 1, 1, fs)?
            .set_comparator(comparator.clone());
        let key = |i: u32| format!("k{i:06}").into_bytes();
        mw.set_range_tombstones(
            (0..n)
                .map(|i| {
                    let (mut start, mut end) = (key(i), key(i));
                    start.push(0);
                    end.push(1);
                    RangeTombstone::new(UserKey::from(start), UserKey::from(end), 5)
                })
                .collect(),
        );
        for i in 0..n {
            mw.write(InternalValue::from_components(
                UserKey::from(key(i)),
                vec![0u8; 5_000],
                1,
                crate::ValueType::Value,
            ))?;
        }
        let outputs = mw.finish()?.tables.len();
        assert!(outputs >= n as usize / 2, "{outputs} outputs for {n} keys");
        Ok(comparator.0.load(Ordering::Relaxed))
    };
    let (small, large) = (comparisons(200)?, comparisons(800)?);
    // Four times the keys, tombstones and outputs: a linear cost grows about
    // fourfold, one rescanning every tombstone per output sixteenfold.
    assert!(
        large < 6 * small,
        "{small} comparisons for 200 keys, {large} for 800"
    );
    Ok(())
}

/// Tombstones open at the first key can fill a small target before any record
/// reaches the writer; the writer still takes that record, so no output holds
/// tombstones alone, written whole past the clip, over its neighbours' keys.
#[test]
fn tombstones_open_at_the_first_key_do_not_rotate_an_empty_output() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        100,
        1,
        fs,
    )?
    .use_clip_range_tombstones();
    mw.set_range_tombstones(
        (0..10u8)
            .map(|i| {
                RangeTombstone::new(
                    UserKey::from(vec![b'a', i]),
                    UserKey::from(b"z" as &[u8]),
                    20,
                )
            })
            .collect(),
    );
    for key in [b"b" as &[u8], b"l", b"q"] {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            vec![0u8; 4_000],
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    for table in &tables {
        assert!(
            table.metadata.item_count > 0,
            "an output of tombstones alone: {:?}",
            table.metadata.key_range,
        );
    }
    for pair in tables.windows(2) {
        assert!(
            pair[0].metadata.key_range.max() < pair[1].metadata.key_range.min(),
            "clipped outputs must not overlap: {:?} then {:?}",
            pair[0].metadata.key_range,
            pair[1].metadata.key_range,
        );
    }
    Ok(())
}

/// Tombstones starting at a compaction's last key follow no later key whose
/// check would count them: the check at that key counts them, since they go
/// where the key goes, so they do not land on an output already near its
/// target.
#[test]
fn a_compaction_counts_the_tombstones_starting_at_its_last_key() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    const TARGET: u64 = 32 * 1_024;
    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?
    .use_clip_range_tombstones();
    // Clipped to the last key, each piece is a short block entry; a thousand
    // of them do not fit beside the keys before.
    mw.set_range_tombstones(
        (0..1_000)
            .map(|i| {
                RangeTombstone::new(
                    UserKey::from(b"m" as &[u8]),
                    UserKey::from(random_bound(i, b"m\x01".to_vec())),
                    20,
                )
            })
            .collect(),
    );
    let keys = (0..70).map(|i| format!("a{i:03}").into_bytes());
    for (i, key) in keys.chain([b"m".to_vec()]).enumerate() {
        mw.write(InternalValue::from_components(
            UserKey::from(key),
            random_bound_of(10_000 + i, Vec::new(), 250),
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    for table in &tables {
        let file_size = std::fs::metadata(base_path.join(table.id().to_string()))?.len();
        assert!(
            file_size <= TARGET + 4 * 1_024,
            "output of {file_size} bytes with {} tombstones overran the {TARGET}-byte target",
            table.range_tombstones().len(),
        );
    }
    Ok(())
}

/// A flush widens an output's key range to the tombstone pieces it writes, and
/// the meta block holds that range twice: an output whose tombstone reaches
/// below its first key with a long start counts the widened meta.
#[test]
fn a_flush_output_counts_its_key_range_widened_by_tombstones() -> crate::Result<()> {
    use crate::{UserKey, range_tombstone::RangeTombstone};

    const TARGET: u64 = 256 * 1_024;
    let tombstone = RangeTombstone::new(
        UserKey::from(random_bound_of(1, b"0".to_vec(), 30_000)),
        UserKey::from(b"a" as &[u8]),
        5,
    );
    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: std::sync::Arc<dyn crate::fs::Fs> = std::sync::Arc::new(crate::fs::StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?;
    mw.set_range_tombstones(vec![tombstone]);
    for i in 0..2_000 {
        mw.write(crate::InternalValue::from_components(
            UserKey::from(format!("a{i:05}").into_bytes()),
            random_bound_of(10_000 + i, Vec::new(), 250),
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;
    assert!(tables.len() > 1, "the keys must spread over outputs");
    for table in &tables {
        let file_size = std::fs::metadata(base_path.join(table.id().to_string()))?.len();
        assert!(
            file_size <= TARGET + 8 * 1_024,
            "output of {file_size} bytes spanning {} bytes of keys overran the {TARGET}-byte target",
            table.metadata.key_range.min().len() + table.metadata.key_range.max().len(),
        );
    }
    Ok(())
}

/// A flush output's share of the range tombstones counts toward a full table,
/// so an output carrying many of them still ends near its target.
#[test]
fn a_flush_output_counts_its_tombstones_toward_a_full_table() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, range_tombstone::RangeTombstone};
    use std::sync::Arc;

    const TARGET: u64 = 32 * 1_024;
    const KEYS: usize = 2_000;

    let key = |i: usize| format!("{i:08}").into_bytes();
    // Tombstone bounds take pseudo-random tails, so no codec shrinks the
    // tombstone block below the entries it holds.
    let tail = |seed: usize, mut key: Vec<u8>, len: usize| {
        let mut state = (seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        while key.len() < len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            key.extend_from_slice(&state.to_le_bytes());
        }
        key
    };
    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?;
    // One tombstone in the gap after each key: about 140 bytes of block entry
    // against a few dozen bytes of data.
    mw.set_range_tombstones(
        (0..KEYS)
            .map(|i| {
                let mut start = key(i);
                start.push(0);
                let mut end = key(i);
                end.push(1);
                RangeTombstone::new(
                    UserKey::from(tail(2 * i, start, 64)),
                    UserKey::from(tail(2 * i + 1, end, 64)),
                    5,
                )
            })
            .collect(),
    );
    for i in 0..KEYS {
        mw.write(InternalValue::from_components(
            UserKey::from(key(i)),
            vec![0u8; 8],
            1,
            crate::ValueType::Value,
        ))?;
    }
    let tables = recover_outputs(&base_path, &mw.finish()?.tables)?;

    let tombstones: usize = tables.iter().map(|t| t.range_tombstones().len()).sum();
    assert_eq!(tombstones, KEYS, "each tombstone lies in one zone");
    // The forming data block is outside the estimate, and the filter and index
    // are re-estimated every 256 keys, so an output may pass its target by
    // that block and those keys' entries (4 KiB covers 16 bytes a key). Each
    // output here closes on its first block, whose size is the table's data
    // size.
    for table in &tables {
        assert_eq!(table.metadata.data_block_count, 1);
        let file_size = std::fs::metadata(base_path.join(table.id().to_string()))?.len();
        assert!(
            file_size <= TARGET + table.metadata.file_size + 4_096,
            "output of {file_size} bytes with {} tombstones and {} data bytes \
             overran the {TARGET}-byte target",
            table.range_tombstones().len(),
            table.metadata.file_size,
        );
    }
    Ok(())
}

/// Key `i` of the alignment fixtures, ordered as its index.
fn seq_key(i: u32) -> Vec<u8> {
    format!("{i:06}").into_bytes()
}

/// The index a key of the alignment fixtures was made from.
fn key_index(key: &[u8]) -> u32 {
    std::str::from_utf8(key).unwrap().parse().unwrap()
}

/// The boundaries at the largest keys `marks` of the tables below, each
/// followed by one table of `after_bytes` starting at the next key.
fn marks_at(marks: &[u32], after_bytes: u64) -> std::sync::Arc<[super::Boundary]> {
    marks
        .iter()
        .map(|&i| super::Boundary {
            key: crate::UserKey::from(seq_key(i)),
            after: vec![(crate::UserKey::from(seq_key(i + 1)), after_bytes)],
        })
        .collect()
}

/// Writes keys `keys`, one 1000-byte value each, through a writer of
/// `target`, aligned to `marks` when given, and returns each output's first
/// and last key index and its size on disk.
fn aligned_outputs(
    keys: core::ops::Range<u32>,
    target: u64,
    marks: Option<&[u32]>,
) -> crate::Result<Vec<(u32, u32, u64)>> {
    bounded_outputs(keys, target, marks, None)
}

/// Like [`aligned_outputs`], the writer told that key `upper` is the last it
/// can be handed, as a writer of one key range of a compaction is.
fn bounded_outputs(
    keys: core::ops::Range<u32>,
    target: u64,
    marks: Option<&[u32]>,
    upper: Option<u32>,
) -> crate::Result<Vec<(u32, u32, u64)>> {
    use crate::{InternalValue, UserKey, fs::StdFs, version::run::Ranged};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        target,
        1,
        fs,
    )?;
    if let Some(marks) = marks {
        mw = mw.use_cut_alignment(marks_at(marks, target), None);
    }
    if let Some(upper) = upper {
        mw.limit_cut_alignment(UserKey::from(seq_key(upper)));
    }
    for i in keys {
        mw.write(InternalValue::from_components(
            UserKey::from(seq_key(i)),
            vec![b'v'; 1_000],
            1,
            crate::ValueType::Value,
        ))?;
    }
    let results = mw.finish()?.tables;
    Ok(recover_outputs(&base_path, &results)?
        .iter()
        .map(|table| {
            (
                key_index(table.key_range().min()),
                key_index(table.key_range().max()),
                table.file_size(),
            )
        })
        .collect())
}

/// Over a densely divided level below, every output but the last ends on a
/// boundary and lands within half the target and twice it. The first output
/// ends at the first boundary past half the target, not near ninety percent:
/// the floor rises with the boundaries the output crossed, not with the
/// boundaries still ahead in the stream.
///
/// The writer judges an output by an estimate that bounds what `finish`
/// appends from above, so a file lands a little below the share it was cut
/// at: the target is large enough for that margin to stay a few percent.
#[test]
fn aligned_outputs_end_on_boundaries_within_the_size_band() -> crate::Result<()> {
    const TARGET: u64 = 400_000;
    const GAP: u32 = 70;
    let marks: Vec<u32> = (0..10_000).step_by(GAP as usize).collect();
    let outputs = aligned_outputs(0..10_000, TARGET, Some(&marks))?;
    assert!(outputs.len() > 10, "{} outputs", outputs.len());

    let (_, rest) = outputs.split_last().unwrap();
    for &(first, last, size) in rest {
        assert!(
            marks.contains(&last),
            "output {first}..={last} ends off a boundary"
        );
        assert!(
            size >= TARGET * 45 / 100,
            "output {first}..={last}: {size} bytes"
        );
        assert!(
            size <= 2 * TARGET + 16_384,
            "output {first}..={last}: {size} bytes"
        );
    }
    let (_, _, first_size) = outputs[0];
    assert!(
        first_size <= TARGET / 2 + u64::from(GAP) * 1_000 + 16_384,
        "the first output waited past the first boundary beyond half the target: {first_size} bytes"
    );
    Ok(())
}

/// Over a sparsely divided level below, outputs still land within half the
/// target and twice it: one that meets no boundary past half the target grows
/// toward the next, and ends at twice the target if none comes.
#[test]
fn sparse_boundaries_keep_outputs_in_the_size_band() -> crate::Result<()> {
    const TARGET: u64 = 400_000;
    let marks: Vec<u32> = (0..10_000).step_by(1_100).collect();
    let outputs = aligned_outputs(0..10_000, TARGET, Some(&marks))?;
    let (_, rest) = outputs.split_last().unwrap();
    for &(first, last, size) in rest {
        assert!(
            size >= TARGET * 45 / 100,
            "output {first}..={last}: {size} bytes"
        );
        assert!(
            size <= 2 * TARGET + 16_384,
            "output {first}..={last}: {size} bytes"
        );
    }
    Ok(())
}

/// A stream ending shortly after a cut leaves a short last output: nothing is
/// left to grow it, which is the one place an output is below half the target.
#[test]
fn a_stream_ending_after_a_cut_leaves_a_short_last_output() -> crate::Result<()> {
    const TARGET: u64 = 400_000;
    let marks: Vec<u32> = (0..10_000).step_by(70).collect();
    let (_, first_last, _) = aligned_outputs(0..10_000, TARGET, Some(&marks))?[0];
    let outputs = aligned_outputs(0..first_last + 21, TARGET, Some(&marks))?;
    assert_eq!(outputs.len(), 2, "{outputs:?}");
    let (_, _, last_size) = outputs[1];
    assert!(last_size < TARGET / 2, "the last output: {last_size} bytes");
    Ok(())
}

/// A writer told the last key of its range ends its outputs at the target past
/// its last boundary there, where a writer of the whole stream, seeing a
/// boundary further on, grows its output toward it.
#[test]
fn a_writer_bounded_by_its_range_does_not_wait_for_a_boundary_past_it() -> crate::Result<()> {
    const TARGET: u64 = 400_000;
    let marks = [100, 5_000];
    let bounded = bounded_outputs(0..2_000, TARGET, Some(&marks), Some(1_999))?;
    let (_, rest) = bounded.split_last().unwrap();
    for &(first, last, size) in rest.iter().filter(|(first, _, _)| *first > 100) {
        assert!(
            size <= TARGET + 16_384,
            "output {first}..={last} of a bounded writer: {size} bytes"
        );
    }
    let whole = aligned_outputs(0..2_000, TARGET, Some(&marks))?;
    assert!(
        whole
            .iter()
            .any(|&(first, _, size)| first > 100 && size > TARGET * 3 / 2),
        "the whole stream waits for the boundary at 5000: {whole:?}"
    );
    Ok(())
}

/// With no boundary below, an aligned writer cuts where a writer without
/// alignment does: an empty level below writes today's outputs.
#[test]
fn no_boundaries_cut_at_the_target_as_without_alignment() -> crate::Result<()> {
    let plain = aligned_outputs(0..600, 40_000, None)?;
    let empty = aligned_outputs(0..600, 40_000, Some(&[]))?;
    assert_eq!(plain, empty);
    Ok(())
}

/// Past the last boundary no boundary is ahead: outputs there end at the
/// target, not at twice it.
#[test]
fn past_the_last_boundary_outputs_end_at_the_target() -> crate::Result<()> {
    const TARGET: u64 = 40_000;
    let outputs = aligned_outputs(0..1_000, TARGET, Some(&[100]))?;
    let (_, rest) = outputs.split_last().unwrap();
    for &(first, last, size) in rest.iter().filter(|(first, _, _)| *first > 100) {
        assert!(
            size <= TARGET + 8_192,
            "output {first}..={last} past the last boundary: {size} bytes"
        );
    }
    Ok(())
}

/// A writer whose first key lies past many boundaries counts none of them: it
/// cuts as a writer handed only the boundaries from its first key on, as a
/// sub-compaction over the upper half does against the whole list.
#[test]
fn boundaries_before_the_first_key_are_not_counted_by_the_writer() -> crate::Result<()> {
    let all: Vec<u32> = (0..1_000).step_by(7).collect();
    let ahead: Vec<u32> = all.iter().copied().filter(|&m| m >= 500).collect();
    assert_eq!(
        aligned_outputs(500..1_000, 40_000, Some(&all))?,
        aligned_outputs(500..1_000, 40_000, Some(&ahead))?,
    );
    Ok(())
}

/// A key whose versions pass twice the target stays in one output: the key
/// is never split, whatever the size bounds.
#[test]
fn a_key_past_twice_the_target_is_not_split() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs, version::run::Ranged};
    use std::sync::Arc;

    const TARGET: u64 = 40_000;
    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let marks: Vec<u32> = (0..100).collect();
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?
    .use_cut_alignment(marks_at(&marks, TARGET), None);
    for i in 0..10 {
        let versions = if i == 5 { 200 } else { 1 };
        for seqno in (1..=versions).rev() {
            mw.write(InternalValue::from_components(
                UserKey::from(seq_key(i)),
                vec![b'v'; 1_000],
                seqno,
                crate::ValueType::Value,
            ))?;
        }
    }
    let results = mw.finish()?.tables;
    let tables = recover_outputs(&base_path, &results)?;
    let holding: Vec<_> = tables
        .iter()
        .filter(|table| {
            let range = table.key_range();
            key_index(range.min()) <= 5 && 5 <= key_index(range.max())
        })
        .collect();
    assert_eq!(holding.len(), 1, "the key's versions are in one output");
    assert!(holding[0].file_size() > 2 * TARGET);
    Ok(())
}

/// A reversed comparator over the mirrored keys and boundaries cuts the same
/// outputs as the byte comparator: the stream and the boundaries are walked
/// in the comparator's order, never in byte order.
#[test]
fn a_reversed_comparator_aligns_as_the_byte_comparator() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    #[derive(Debug)]
    struct ReverseComparator;
    impl crate::comparator::UserComparator for ReverseComparator {
        fn name(&self) -> &'static str {
            "reverse-test"
        }
        fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
            b.cmp(a)
        }
        fn is_lexicographic(&self) -> bool {
            false
        }
    }

    const TARGET: u64 = 40_000;
    let marks: Vec<u32> = (0..999).step_by(7).collect();
    let forward: Vec<u64> = aligned_outputs(0..999, TARGET, Some(&marks))?
        .iter()
        .map(|&(first, last, _)| u64::from(last - first + 1))
        .collect();

    let folder = tempfile::tempdir()?;
    let base_path = folder.path().to_path_buf();
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    // Stream position `t` holds key `998 - t`; a boundary after position `m`
    // is the key at that position.
    let mirrored: Vec<u32> = marks.iter().map(|&m| 998 - m).collect();
    let mut mw = super::MultiWriter::new(
        base_path.clone(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?
    .set_comparator(Arc::new(ReverseComparator))
    .use_cut_alignment(marks_at(&mirrored, TARGET), None);
    for t in 0..999 {
        mw.write(InternalValue::from_components(
            UserKey::from(seq_key(998 - t)),
            vec![b'v'; 1_000],
            1,
            crate::ValueType::Value,
        ))?;
    }
    let results = mw.finish()?.tables;
    let reversed: Vec<u64> = recover_outputs(&base_path, &results)?
        .iter()
        .map(|table| table.metadata.item_count)
        .collect();
    assert_eq!(forward, reversed);
    Ok(())
}

/// A group to copy whole that holds a boundary between its keys, with the
/// output already past the share it would be cut at there, is written key by
/// key when its bytes cost less than the table the output would otherwise
/// straddle, and copied when they cost more. An output not yet at that share,
/// or a group holding no boundary, is copied.
#[test]
fn a_group_holding_a_boundary_is_split_only_when_cheaper() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    const TARGET: u64 = 40_000;
    let writer = |keys: u32| -> crate::Result<(tempfile::TempDir, super::MultiWriter)> {
        let folder = tempfile::tempdir()?;
        let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
        let mut mw = super::MultiWriter::new(
            folder.path().to_path_buf(),
            SequenceNumberCounter::default(),
            TARGET,
            1,
            fs,
        )?
        .use_cut_alignment(marks_at(&[50], TARGET), None);
        for i in 0..keys {
            mw.write(InternalValue::from_components(
                UserKey::from(seq_key(i)),
                vec![b'v'; 1_000],
                1,
                crate::ValueType::Value,
            ))?;
        }
        Ok((folder, mw))
    };
    let row = |i: u32| {
        InternalValue::from_components(
            UserKey::from(seq_key(i)),
            vec![b'v'; 1_000],
            1,
            crate::ValueType::Value,
        )
    };

    // Past half the target, a group from key 31 to 60 holds the boundary at 50.
    let (_folder, mw) = writer(31)?;
    let load = mw.output_load();
    let (cut, crossing) = mw.decide_cut(&seq_key(31));
    assert!(!cut, "no boundary is crossed at the group's first key");
    assert!(mw.splits_cheaper_than_straddling(load, crossing, &row(60), 1_000));
    assert!(!mw.splits_cheaper_than_straddling(load, crossing, &row(60), 1_000_000));
    assert!(
        !mw.splits_cheaper_than_straddling(load, crossing, &row(50), 1_000),
        "a group ending on the boundary does not straddle it"
    );

    // Below half the target the output would not end there anyway.
    let (_folder, small) = writer(5)?;
    let (_, crossing) = small.decide_cut(&seq_key(5));
    assert!(!small.splits_cheaper_than_straddling(small.output_load(), crossing, &row(60), 1_000));
    Ok(())
}

/// A copied group crossing a boundary does not count it toward the output's
/// floor when the output held less than half the target before the group:
/// written key by key, the output reaches the boundary below half and does not
/// count it either, though the copy takes it past half.
#[test]
fn a_copied_group_counts_no_boundary_it_crosses_below_half() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    const TARGET: u64 = 40_000;
    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?
    .use_cut_alignment(marks_at(&[50, 100], TARGET), None);
    let row = |i: u32| {
        InternalValue::from_components(
            UserKey::from(seq_key(i)),
            vec![b'v'; 1_000],
            1,
            crate::ValueType::Value,
        )
    };
    // About 10 KB written, a quarter of the target.
    for i in 0..10 {
        mw.write(row(i))?;
    }
    // Keys 45 to 74 hold the boundary at 50 and take the output past half.
    let group: Vec<InternalValue> = (45..75).map(row).collect();
    let compression = mw.data_block_compression;
    let copied = mw.carry_into(
        (compression, Some(crate::table::meta::ValueLayout::Whole)),
        (&group, 30_000),
        |writer, _| {
            for item in &group {
                writer.write(item.clone())?;
            }
            Ok(true)
        },
    )?;
    assert!(copied, "the group is copied");
    assert!(
        mw.output_load()
            .is_some_and(|load| load.reaches(TARGET / 2)),
        "the copy takes the output past half the target"
    );

    let Some(alignment) = &mw.alignment else {
        panic!("the writer is aligned");
    };
    let next = alignment.crossing(&seq_key(101), mw.comparator.as_ref());
    assert_eq!(next.passed, 1, "the boundary at 50 is behind");
    assert_eq!(
        alignment.floor_percent(next),
        50,
        "the boundary the copy crossed below half does not raise the floor"
    );
    Ok(())
}

/// A group whose copy would take an aligned output past twice the target is
/// written key by key, so the output ends at the ceiling as written rows would
/// make it, whether or not the group holds a boundary; a smaller group is
/// copied. Opening a fresh output, only a group past the ceiling on its own is
/// written so.
#[test]
fn a_group_whose_copy_would_pass_twice_the_target_is_written_by_rows() -> crate::Result<()> {
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    const TARGET: u64 = 40_000;
    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut mw = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        TARGET,
        1,
        fs,
    )?
    .use_cut_alignment(marks_at(&[50], TARGET), None);
    let row = |i: u32| {
        InternalValue::from_components(
            UserKey::from(seq_key(i)),
            vec![b'v'; 1_000],
            1,
            crate::ValueType::Value,
        )
    };
    for i in 0..31 {
        mw.write(row(i))?;
    }

    // Keys 31 to 40 hold no boundary; the output holds about 31 KB.
    let load = mw.output_load();
    let (cut, crossing) = mw.decide_cut(&seq_key(31));
    assert!(!cut);
    assert!(
        mw.writes_group_by_rows(load, false, crossing, &row(40), 60_000),
        "a 60 KB copy would take a 31 KB output past 80 KB"
    );
    assert!(!mw.writes_group_by_rows(load, false, crossing, &row(40), 1_000));
    // Into a fresh output, only a group past the ceiling alone.
    assert!(mw.writes_group_by_rows(load, true, crossing, &row(40), 100_000));
    assert!(!mw.writes_group_by_rows(load, true, crossing, &row(40), 60_000));
    Ok(())
}

/// A flush cut at a small configured target writes tables whose key ranges
/// follow each other without overlapping and together span exactly the keys
/// flushed: the cut lands between keys, never inside one table's range.
#[test]
fn a_rotated_flush_writes_tables_of_adjacent_disjoint_key_ranges() -> crate::Result<()> {
    use crate::version::run::Ranged;

    let folder = tempfile::tempdir()?;
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
    .table_target_size(64 * 1_024)
    .open()?;
    let keys = 2_000u64;
    for i in 0..keys {
        tree.insert(i.to_be_bytes(), vec![b'v'; 200], i);
    }
    tree.flush_active_memtable(0)?;

    let version = tree.current_version();
    let l0 = version.l0();
    assert_eq!(l0.run_count(), 1, "one flush is one run");
    let tables: Vec<_> = l0.iter().flat_map(|run| run.iter()).collect();
    assert!(tables.len() >= 4, "{} tables", tables.len());

    let first = tables.first().unwrap().key_range();
    let last = tables.last().unwrap().key_range();
    assert_eq!(first.min().as_ref(), 0u64.to_be_bytes());
    assert_eq!(last.max().as_ref(), (keys - 1).to_be_bytes());
    for pair in tables.windows(2) {
        let (left, right) = (pair[0].key_range(), pair[1].key_range());
        assert!(
            left.max() < right.min(),
            "tables overlap or are out of order: {left:?} then {right:?}",
        );
    }
    let counted: u64 = tables.iter().map(|table| table.metadata.item_count).sum();
    assert_eq!(counted, keys, "every flushed key in exactly one table");
    Ok(())
}

/// A partly carried group is judged by a bound on what it writes, not by its
/// source group: rows a filter or a merge made larger are rebuilt into pages
/// past the source's size, and the bound covers them.
#[cfg(feature = "columnar")]
#[test]
fn a_partly_carried_group_is_bounded_by_the_rows_it_rebuilds() {
    use crate::{InternalValue, UserKey};

    let rows: Vec<InternalValue> = (0..10)
        .map(|i| {
            InternalValue::from_components(
                UserKey::from(seq_key(i)),
                vec![b'v'; 6_000],
                1,
                crate::ValueType::Value,
            )
        })
        .collect();
    let payload: u64 = rows
        .iter()
        .map(|row| (row.key.user_key.len() + row.value.len()) as u64)
        .sum();
    // A 1 KB source whose rows were replaced by 60 KB of values.
    let bound = super::partly_carried_bound(1_000, &rows);
    assert!(
        bound >= payload + 1_000,
        "bound {bound} under {payload} bytes of rows"
    );
}

/// A tombstone clipped to an output takes the output's keys as its ends, which
/// may be far longer than its own: short tombstones over the outputs of long
/// keys that key domains cut, one per domain, are bounded by those keys, so
/// the outputs take no more than their bound.
#[test]
fn clipped_tombstones_are_bounded_by_the_keys_they_take() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::writer::RewriteLoad;
    use crate::{InternalValue, UserKey, fs::StdFs};
    use std::sync::Arc;

    /// One domain per first byte.
    struct FirstByte;
    impl crate::KeyDomains for FirstByte {
        fn domain_end(&self, key: &[u8]) -> Option<UserKey> {
            match key.first() {
                Some(&b) if b < u8::MAX => Some(UserKey::from([b + 1].as_slice())),
                _ => None,
            }
        }
    }

    const DOMAINS: u8 = 100;
    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let writer = |path: std::path::PathBuf| {
        super::MultiWriter::new(
            path,
            SequenceNumberCounter::default(),
            64 * 1024 * 1024,
            1,
            fs.clone(),
        )
        .map(|w| {
            w.use_clip_range_tombstones()
                .use_key_domains(Some(Arc::new(FirstByte)))
        })
    };
    // Tombstones of one-byte ends, each spanning every domain.
    let tombstones: Vec<RangeTombstone> = (0..100u64)
        .map(|seqno| {
            RangeTombstone::new(
                UserKey::from(b"\x01" as &[u8]),
                UserKey::from(b"\xff" as &[u8]),
                seqno,
            )
        })
        .collect();
    // A row of a 1 KB key in each domain.
    let rows: Vec<InternalValue> = (0..DOMAINS)
        .map(|domain| {
            let mut key = vec![0x10 + domain];
            key.resize(1_000, b'k');
            InternalValue::from_components(key, b"v".to_vec(), 1_000, crate::ValueType::Value)
        })
        .collect();

    let mut load = RewriteLoad::default();
    for row in &rows {
        load.take_entry(
            row.key.user_key.len() as u64,
            row.value.len() as u64,
            row.key.seqno,
            1,
        );
    }
    load.range_tombstones = tombstones.len() as u64;
    load.range_tombstone_bytes = 2 * tombstones.len() as u64;
    load.longest_key = 1_000;
    std::fs::create_dir_all(folder.path().join("probe"))?;
    let probe = super::BoundProbe::new(writer(folder.path().join("probe"))?)?;
    // An output more per domain past the first, as the space check counts them.
    let bound = probe.rewrite_bound(&load, u64::from(DOMAINS) - 1);

    let base = folder.path().join("tables");
    std::fs::create_dir_all(&base)?;
    let mut mw = writer(base.clone())?;
    mw.set_range_tombstones(tombstones);
    for row in rows {
        mw.write(row)?;
    }
    let tables = mw.finish()?.tables;
    assert!(tables.len() > 2, "{} outputs", tables.len());
    let mut written = 0;
    for (id, _) in &tables {
        written += std::fs::metadata(base.join(id.to_string()))?.len();
    }
    assert!(
        written <= bound,
        "{} outputs take {written} bytes past the bound of {bound}",
        tables.len()
    );
    Ok(())
}

/// The outputs of range tombstones alone take each tombstone's piece once per
/// side, however many runs the pieces fall into: the bound grows with the
/// tombstones in step, so twice as many cost twice as much, not four times.
#[test]
fn tombstone_only_outputs_are_bounded_in_step_with_their_tombstones() -> crate::Result<()> {
    use crate::{fs::StdFs, table::writer::RewriteLoad};
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let writer = super::MultiWriter::new(
        folder.path().to_path_buf(),
        SequenceNumberCounter::default(),
        64 * 1024 * 1024,
        1,
        fs,
    )?
    .use_clip_range_tombstones();
    let probe = super::BoundProbe::new(writer)?;
    let bound = |tombstones: u64| {
        probe.rewrite_bound(
            &RewriteLoad {
                entries: 1,
                key_bytes: 16,
                value_bytes: 100,
                filter_hashes: 1,
                longest_key: 16,
                longest_value: Some(100),
                range_tombstones: tombstones,
                range_tombstone_bytes: tombstones * 32,
                ..RewriteLoad::default()
            },
            0,
        )
    };
    let none = bound(0);
    let (some, twice) = (bound(1_000) - none, bound(2_000) - none);
    assert!(
        twice <= 2 * some,
        "1000 tombstones take {some} bytes past none, 2000 take {twice}"
    );
    Ok(())
}
