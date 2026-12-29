use super::*;
use crate::table::columnar::entries_to_column_batch;
use crate::{InternalValue, ValueType};
use test_log::test;

/// A scan with no segments, only the fields `globalize_seqnos` reads.
fn empty_scan(metrics: alloc::sync::Arc<crate::Metrics>) -> ColumnarScan {
    ColumnarScan {
        groups: alloc::collections::VecDeque::new(),
        deletions: ScanDeletions::default(),
        current: None,
        projection: Vec::new(),
        fields: Vec::new(),
        projector: None,
        declared: false,
        resolver: None,
        cells: None,
        predicate: None,
        support: PredicateSupport::Exact,
        comparator: crate::comparator::default_comparator(),
        seqno: SeqNo::MAX,
        lo: Bound::Unbounded,
        hi: Bound::Unbounded,
        budget: crate::config::DEFAULT_COLUMNAR_SCAN_BUDGET,
        peak_payload: core::cell::Cell::new(0),
        oversized: core::cell::Cell::new(0),
        stepping: false,
        metrics,
    }
}

/// Globalizing a seqno column rewrites it row by row into a new buffer. When a
/// later row's effective seqno overflows, the rows before it were already
/// written, and those bytes must be charged even though the batch is refused.
#[test]
fn globalize_seqnos_charges_the_rows_rewritten_before_an_overflow() -> crate::Result<()> {
    let mut batch = entries_to_column_batch(&[
        InternalValue::from_components(b"a", b"v", 1, ValueType::Value),
        InternalValue::from_components(b"b", b"v", u64::MAX - 1, ValueType::Value),
    ])?;
    let metrics = alloc::sync::Arc::new(crate::Metrics::default());
    let scan = empty_scan(metrics.clone());

    let result = scan.globalize_seqnos(&mut batch, 5);
    assert!(
        matches!(result, Err(Error::InvalidHeader(m)) if m.contains("overflows")),
        "the second row's effective seqno must overflow, got {result:?}",
    );
    assert_eq!(
        metrics.bytes_copied(),
        8,
        "the first row's rewritten seqno was written before the overflow",
    );
    Ok(())
}

/// A table records one value layout, so an ingestion that writes a row and
/// then a columnar batch leaves each in a table of its own layout: the row's
/// value whole, the batch's split into its fields.
#[test]
fn an_ingestion_of_rows_and_batches_writes_one_value_layout_per_table() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::table::columnar::{Column, TypeTag};
    use crate::table::meta::ValueLayout;

    let folder = crate::get_tmp_folder();
    let any = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .open()?;
    let crate::AnyTree::Standard(tree) = &any else {
        panic!("a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;

    let mut batch = entries_to_column_batch(&[InternalValue::from_components(
        b"b",
        b"ignored",
        0,
        ValueType::Value,
    )])?;
    batch.columns.pop();
    batch.columns.push(Column {
        column_id: 3,
        type_tag: TypeTag::Fixed(4),
        validity: None,
        data: alloc::vec![1, 0, 0, 0].into(),
    });
    let mut ingestion = any.ingestion()?;
    ingestion.write(b"a".to_vec(), b"row".to_vec())?;
    ingestion.write_columnar_batch(&batch)?;
    ingestion.finish()?;

    let version = tree.current_version();
    let mut layouts: Vec<(Vec<u8>, ValueLayout)> = version
        .iter_tables()
        .map(|t| (t.metadata.key_range.min().to_vec(), t.metadata.value_layout))
        .collect();
    layouts.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        alloc::vec![
            (b"a".to_vec(), ValueLayout::Whole),
            (b"b".to_vec(), ValueLayout::Split),
        ],
        layouts,
    );
    Ok(())
}

/// A row after a batch the ingestion still holds is written after it: the
/// tables come out in the order of their keys, the batch's first.
#[test]
fn a_row_after_a_held_batch_is_written_after_it() -> crate::Result<()> {
    use crate::table::meta::ValueLayout;
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let folder = crate::get_tmp_folder();
    let any = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    let crate::AnyTree::Standard(tree) = &any else {
        panic!("a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    let batch = entries_to_column_batch(&[InternalValue::from_components(
        b"a",
        b"v",
        0,
        ValueType::Value,
    )])?;
    let mut ingestion = any.ingestion()?;
    ingestion.write_columnar_batch(&batch)?;
    ingestion.write(b"b".to_vec(), b"v".to_vec())?;
    ingestion.finish()?;

    let version = tree.current_version();
    let mut tables: Vec<(crate::TableId, Vec<u8>, ValueLayout)> = version
        .iter_tables()
        .map(|t| {
            (
                t.id(),
                t.metadata.key_range.min().to_vec(),
                t.metadata.value_layout,
            )
        })
        .collect();
    tables.sort_by_key(|(id, _, _)| *id);
    let order: Vec<(Vec<u8>, ValueLayout)> = tables
        .into_iter()
        .map(|(_, key, layout)| (key, layout))
        .collect();
    assert_eq!(
        alloc::vec![
            (b"a".to_vec(), ValueLayout::Split),
            (b"b".to_vec(), ValueLayout::Whole),
        ],
        order,
    );
    Ok(())
}

/// A group is handed the tombstones of a memtable that reach it, without a copy
/// of their keys being kept when no group follows; those starting past the
/// group are left out, and none comes out where each ends below the group.
#[test]
fn scan_deletions_over_a_group_leaves_out_what_does_not_reach_it() {
    let cmp = crate::comparator::default_comparator();
    let cmp = cmp.as_ref();
    let group = |min: &[u8], max: &[u8]| Group {
        segments: alloc::vec![Segment {
            source: Source::Memtable(alloc::sync::Arc::new(crate::memtable::Memtable::new(
                0,
                crate::comparator::default_comparator(),
            ))),
            min: min.into(),
            max: max.into(),
            global: 0,
            visibility: SeqnoVisibility::All,
            may_dup: true,
            recency_rank: 0,
            whole: true,
            cells: false,
        }],
        max: max.into(),
    };
    let found: Vec<Deletion> = alloc::vec![
        (b"c".into(), b"p".into(), 1),
        (b"m".into(), b"n".into(), 2),
        (b"x".into(), b"z".into(), 3),
    ];
    let expected: Vec<Deletion> = found.iter().take(2).cloned().collect();
    let of = |found: Vec<Deletion>| ScanDeletions {
        seqno: 9,
        ahead: alloc::vec![DeletionSource::Memtable(found.into())].into(),
        entered: Vec::new(),
    };
    let mut deletions = of(found);
    assert_eq!(expected, deletions.over(&group(b"m", b"q"), None, cmp));
    assert!(deletions.entered.is_empty(), "no group follows");

    let mut below = of(alloc::vec![(b"c".into(), b"m".into(), 1)]);
    assert!(
        below.over(&group(b"m", b"q"), None, cmp).is_empty(),
        "an end is exclusive, so the only tombstone holds no key of the group"
    );
}

/// A table cut at a bound hands out its tombstones from the bound on: one that
/// lies below it is left out, one that crosses it begins there. Rows below the
/// bound are another table's, which the tombstone must not hide.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn scan_deletions_of_a_restricted_table_begin_at_its_bound() -> crate::Result<()> {
    use crate::AbstractTree;

    let folder = crate::get_tmp_folder();
    let any = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .open()?;
    for key in ["a", "f", "m"] {
        any.insert(key, "v", 1);
    }
    any.remove_range("b", "c", 2);
    any.remove_range("d", "h", 3);
    any.remove_range("k", "l", 4);
    any.flush_active_memtable(0)?;
    let version = any.current_version();
    let table = version.iter_tables().next().expect("a table");

    let cmp = crate::comparator::default_comparator();
    let group = Group {
        segments: Vec::new(),
        max: b"z".into(),
    };
    let mut source = DeletionSource::Table(table.with_restriction(b"f".into()), 0..3);
    let mut over = Vec::new();
    source.take_over(&group, 9, cmp.as_ref(), &mut over);
    let expected: Vec<Deletion> =
        alloc::vec![(b"f".into(), b"h".into(), 3), (b"k".into(), b"l".into(), 4),];
    assert_eq!(expected, over);
    assert!(source.next_start().is_none(), "none is left");
    Ok(())
}

/// The sweep finds a row covered exactly when some tombstone over it is
/// newer than the row, whatever the tombstones' overlap and the order of
/// their seqnos: checked against every tombstone in turn, over keys that
/// ascend and repeat.
#[test]
fn a_tombstone_sweep_covers_what_a_check_of_every_tombstone_covers() {
    let cmp = crate::comparator::default_comparator();
    let cmp = cmp.as_ref();
    let key = |i: u8| alloc::vec![b'k', i];
    let rts: Vec<(UserKey, UserKey, SeqNo)> = [
        (0u8, 4u8, 3u64),
        (2, 30, 1),
        (5, 20, 9),
        (10, 12, 15),
        (11, 25, 6),
        (18, 19, 20),
        (40, 41, 7),
    ]
    .into_iter()
    .map(|(start, end, seqno)| (key(start).into(), key(end).into(), seqno))
    .collect();
    let every = |k: &[u8], eff: SeqNo| {
        rts.iter().any(|(start, end, seqno)| {
            eff < *seqno
                && cmp.compare(k, start) != core::cmp::Ordering::Less
                && cmp.compare(k, end) == core::cmp::Ordering::Less
        })
    };
    for eff in [0u64, 2, 5, 8, 14, 19, 25] {
        let mut sweep = TombstoneSweep::new(rts.clone(), cmp);
        for i in (0u8..45).flat_map(|i| [i, i]) {
            let k = key(i);
            assert_eq!(
                every(&k, eff),
                sweep.covers(&k, eff, cmp),
                "key {i} at seqno {eff}"
            );
        }
    }
}
