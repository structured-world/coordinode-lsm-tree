// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::*;
use crate::{
    BlobTree, ChangeRecord, ChangeVerdict, MergeOperator, UserValue,
    blob_tree::field_row::{BaseCells, Field, MergedCell},
    compaction::{covered::covered_tables, state::hidden_set::HiddenSet},
    table::column_type::TypeTag,
};
use test_log::test;

/// A cell every row of a scene of cells keeps in place.
const SMALL: u16 = FIRST_FIELD_COLUMN;
/// The cell the row [`VICTIM`] lost.
const GONE: u16 = SMALL + 1;
const VICTIM: u32 = 2;

fn with_blob_files(config: Config) -> Config {
    config.with_kv_separation(Some(KvSeparationOptions::default()))
}

fn blob_tree(scene: &Scene) -> &BlobTree {
    let AnyTree::Blob(tree) = scene.tree() else {
        unreachable!("a blob tree");
    };
    tree
}

fn standard_tree(scene: &Scene) -> &crate::Tree {
    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("no blob files");
    };
    tree
}

/// What a scan of the key `i` alone returns, forward and backward.
fn scans(scene: &Scene, i: u32) -> [Vec<crate::Result<Vec<u8>>>; 2] {
    let one = || scene.tree().range(key(i)..=key(i), SeqNo::MAX, None);
    let value = |item: crate::IterGuardImpl| item.into_inner().map(|(_, value)| value.to_vec());
    [one().map(value).collect(), one().rev().map(value).collect()]
}

#[track_caller]
fn assert_scans_fail_as_damaged(scene: &Scene, i: u32) {
    for scan in scans(scene, i) {
        assert!(matches!(&scan[..], [Err(Error::Damaged(_))]), "{scan:?}");
    }
}

/// Three rows of cells from seqno 1, one of which lost a cell, and after them a
/// value lost whole.
fn with_a_lost_cell(configure: impl Fn(Config) -> Config + 'static) -> crate::Result<(Scene, u32)> {
    let mut scene = Scene::new(move |config| with_blob_files(configure(config)))?;
    let mut rows = Vec::new();
    for i in 1..=3 {
        let name = key(i);
        let second = if i == VICTIM {
            RowCell::Lost { size: 300 }
        } else {
            RowCell::Value(b"whole")
        };
        let row = encode_row(&[
            RowField::bytes(SMALL, RowCell::Value(&name)),
            RowField::bytes(GONE, second),
        ])?;
        let seqno = SeqNo::from(i);
        rows.push(InternalValue::from_components(
            name,
            row,
            seqno,
            ValueType::CellRow,
        ));
    }
    rows.push(InternalValue::from_components(
        key(4),
        b"",
        4,
        ValueType::DamagedValue,
    ));
    scene.register(rows, &[])?;
    scene.seqno = 10;
    Ok((scene, 4))
}

/// A tree that keeps large values in blob files reads past a loss as one that
/// keeps them in place: the newest version answers only when it is newer.
#[test]
fn tree_with_blob_files_never_answers_with_an_older_version() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, _) = marked_with(move |config| with_blob_files(layout.apply(config)))?;
        let mut lost = lost_keys();
        let (put, deleted) = (*LOST.start(), *LOST.end());
        scene.put(put);
        scene.delete(deleted);
        lost.remove(&put);
        lost.remove(&deleted);
        for step in 0..3 {
            scene.check(SeqNo::MAX, &lost)?;
            let entry = |i: u32| scene.tree().get_internal_entry(&key(i), SeqNo::MAX);
            assert_damaged_at(put + 1, &entry(put + 1));
            let found = entry(put)?.expect("written over the loss");
            assert_eq!(found.key.user_key.as_ref(), key(put));
            assert!(entry(deleted)?.is_none(), "{layout:?}, step {step}");
            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
    }
    Ok(())
}

/// A batch that asks for a key twice answers both, and fails for a lost one
/// however often it is asked for.
#[test]
fn batch_with_a_repeated_key_over_a_lost_range_answers_each() -> crate::Result<()> {
    let (mut scene, _) = marked(Layout::Row)?;
    let put = *LOST.start();
    scene.put(put);
    let batch = |keys: [u32; 4]| scene.tree().multi_get(keys.map(key), SeqNo::MAX);
    let read = batch([put, 3, put, 3])?;
    for (i, read) in [put, 3, put, 3].into_iter().zip(&read) {
        assert_eq!(read.as_deref(), scene.truth(i, SeqNo::MAX), "key {i}");
    }
    assert_damaged_at(put + 1, &batch([put + 1, 3, put + 1, 3]));
    Ok(())
}

/// Separated values are read in key order whatever order they are asked in, and
/// the keys once more after that: a key answered by then is not taken for one
/// nothing was found of, and a lost one still fails the batch.
#[test]
fn batch_of_separated_values_out_of_order_over_a_lost_range_answers_each() -> crate::Result<()> {
    let (mut scene, _) = marked_with(|config| {
        Layout::Row.apply(config).with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(64),
        ))
    })?;
    let (put, deleted) = (*LOST.start(), *LOST.end());
    scene.put(put);
    scene.delete(deleted);
    scene.flush()?;
    // Read over the lost range too: the newer versions alone answer there.
    let asked = [61, put, 7, deleted, 61, 3, put, 200, 5];
    let batch = |keys: &[u32]| {
        scene
            .tree()
            .multi_get(keys.iter().map(|&i| key(i)), SeqNo::MAX)
    };
    for (i, read) in asked.into_iter().zip(batch(&asked)?) {
        assert_eq!(read.as_deref(), scene.truth(i, SeqNo::MAX), "key {i}");
    }
    let lost = put + 1;
    assert_damaged_at(lost, &batch(&[61, lost, 7, 61, 3]));
    Ok(())
}

/// A row read ahead of the failure that comes before it is returned from
/// whichever end is asked next, once.
#[test]
fn row_read_ahead_of_a_failure_is_returned_from_the_other_end() -> crate::Result<()> {
    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    let row =
        |i: u32| InternalValue::from_components(key(i), b"kept", SeqNo::from(i), ValueType::Value);
    let range = DamagedRange::new(key(40).into(), key(49).into(), 1, 5);
    scene.register(vec![row(39), row(50)], &[range])?;
    let index = |item: crate::IterGuardImpl| item.into_inner().map(|(key, _)| index_of(&key));

    for seekable in [false, true] {
        let open = |from: u32, to: u32| -> Box<dyn DoubleEndedIterator<Item = _>> {
            let (bounds, all) = (key(from)..key(to), SeqNo::MAX);
            if seekable {
                Box::new(scene.tree().range_seekable(bounds, all, None).map(index))
            } else {
                Box::new(scene.tree().range(bounds, all, None).map(index))
            }
        };
        let mut items = open(40, 60);
        assert!(matches!(items.next(), Some(Err(Error::Damaged(_)))));
        assert!(matches!(items.next_back(), Some(Ok(50))), "{seekable}");
        assert!(items.next().is_none() && items.next_back().is_none());

        let mut items = open(30, 50);
        assert!(matches!(items.next_back(), Some(Err(Error::Damaged(_)))));
        assert!(matches!(items.next(), Some(Ok(39))), "{seekable}");
        assert!(items.next_back().is_none() && items.next().is_none());
    }
    Ok(())
}

/// A scan that is moved back judges each row anew: one written since over a
/// merge chain that reached the loss is returned.
#[test]
fn row_written_over_a_lost_chain_is_returned_after_a_seek() -> crate::Result<()> {
    let (mut scene, _) = marked_with(|config| {
        Layout::Row
            .apply(config)
            .with_merge_operator(Some(Arc::new(Concat)))
    })?;
    let first = *LOST.start();
    scene.tree().merge(key(first), b"+", scene.seqno);
    scene.seqno += 1;
    let mut items = scene
        .tree()
        .range_seekable(key(first)..=key(first + 5), SeqNo::MAX, None);
    let index = |item: crate::IterGuardImpl| item.into_inner().map(|(key, _)| index_of(&key));
    let met: Vec<_> = items.by_ref().map(index).collect();
    assert!(matches!(met[..], [Err(Error::Damaged(_))]), "{met:?}");

    let value = scene.value(first);
    scene.tree().insert(key(first), value, scene.seqno);
    items.seek_to(&key(first));
    let met: Vec<_> = items.map(index).collect();
    assert!(
        matches!(
            met[..],
            [Ok(40), Err(Error::Damaged(_))] | [Err(Error::Damaged(_)), Ok(40)]
        ),
        "{met:?}"
    );
    Ok(())
}

/// A write or a deletion that lands over a merge chain the scan is already at
/// does not make up for the loss under it: the operands are never merged onto
/// the version older than the loss, which the scan would take for the base.
#[test]
fn write_landing_during_a_scan_does_not_hide_the_loss_under_a_chain() -> crate::Result<()> {
    let first = *LOST.start();
    for deleted in [false, true] {
        for seekable in [false, true] {
            for backward in [false, true] {
                let (mut scene, _) = marked_with(|config| {
                    Layout::Row
                        .apply(config)
                        .with_merge_operator(Some(Arc::new(Concat)))
                })?;
                scene.tree().merge(key(first), b"+", scene.seqno);
                scene.seqno += 1;
                // Keeps the scan busy at either end until the write has landed.
                let bounds = key(first - 1)..=key(LOST.end() + 1);
                let tree = scene.tree();
                let mut items: Box<dyn DoubleEndedIterator<Item = _>> = if seekable {
                    Box::new(tree.range_seekable(bounds, SeqNo::MAX, None))
                } else {
                    Box::new(tree.range(bounds, SeqNo::MAX, None))
                };
                let mut next = || {
                    let item = if backward {
                        items.next_back()
                    } else {
                        items.next()
                    };
                    item.map(|item| {
                        item.into_inner()
                            .map(|(key, value)| (index_of(&key), value))
                    })
                };
                let outside = next().expect("a row outside of the range")?;
                assert!(!LOST.contains(&outside.0), "self-check");
                if deleted {
                    tree.remove_range(key(first), key(first + 1), scene.seqno);
                } else {
                    tree.insert(key(first), b"new", scene.seqno);
                }

                let mut failures = 0;
                while let Some(met) = next() {
                    match met {
                        // The write itself may still be met.
                        Ok((i, value)) if i == first => assert_eq!(
                            value.as_ref(),
                            b"new",
                            "deleted: {deleted}, seekable: {seekable}, backward: {backward}"
                        ),
                        Ok((i, _)) => assert!(!LOST.contains(&i), "key {i}"),
                        Err(Error::Damaged(_)) => failures += 1,
                        Err(e) => return Err(e),
                    }
                }
                assert_eq!(failures, 1);
            }
        }
    }
    Ok(())
}

/// A scan of one key finds the loss overwritten, but its rows were read before
/// the write: an older row fails it, the new one or none does not.
#[test]
fn scan_of_one_key_fails_when_its_rows_miss_the_write_over_the_loss() -> crate::Result<()> {
    use crate::damaged_range::scan::{LostInScan, Side};

    let (mut scene, _) = marked(Layout::Row)?;
    let first = *LOST.start();
    let row =
        |seqno: SeqNo| InternalValue::from_components(key(first), b"row", seqno, ValueType::Value);
    let written = scene.seqno;
    scene.put(first);
    let tree = standard_tree(&scene);
    let state = crate::range::IterState {
        version: tree.get_version_for_snapshot(SeqNo::MAX)?,
        ephemeral: None,
        merge_operator: None,
        blob_source: None,
        comparator: tree.config.comparator.clone(),
        prefix_hash: None,
        #[cfg(feature = "metrics")]
        metrics: None,
    };
    let bound = core::ops::Bound::Included(crate::UserKey::from(key(first)));
    for side in [Side::Front, Side::Back] {
        let scan = |mut rows: Vec<InternalValue>| {
            let mut lost = LostInScan::of(&state, &[], (&bound, &bound), SeqNo::MAX)
                .expect("the key lies in a lost range");
            core::iter::from_fn(move || lost.next(side, || rows.pop().map(Ok))).collect::<Vec<_>>()
        };
        let older = scan(vec![row(1)]);
        assert!(matches!(older[..], [Err(Error::Damaged(_))]), "{older:?}");
        let newer = scan(vec![row(written)]);
        assert!(
            matches!(&newer[..], [Ok(row)] if row.key.seqno == written),
            "{newer:?}"
        );
        assert!(scan(Vec::new()).is_empty());
    }
    Ok(())
}

/// What [`Interrupted`] runs, and how many comparisons before it does.
type Interrupt = (usize, Box<dyn FnOnce()>);

std::thread_local! {
    static INTERRUPT: core::cell::RefCell<Option<Interrupt>> =
        const { core::cell::RefCell::new(None) };
}

/// Byte order, with [`INTERRUPT`] run amid a comparison of this thread.
struct Interrupted;

impl crate::UserComparator for Interrupted {
    fn name(&self) -> &'static str {
        "interrupted"
    }

    fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
        let due = INTERRUPT.with_borrow_mut(|interrupt| match interrupt {
            Some((0, _)) => interrupt.take(),
            Some((left, _)) => {
                *left -= 1;
                None
            }
            None => None,
        });
        if let Some((_, run)) = due {
            run();
        }
        a.cmp(b)
    }
}

/// A write over a loss that lands at any point of a scan of its key, its
/// opening included, is either returned or leaves the loss to fail the scan:
/// the key is never passed over as if nothing had been there.
#[test]
fn write_landing_at_any_point_of_a_scan_never_hides_the_key() -> crate::Result<()> {
    let first = *LOST.start();
    for seekable in [false, true] {
        for backward in [false, true] {
            for memtable_has_rows in [false, true] {
                let mut outcomes = [0; 2];
                for point in 0.. {
                    let scene = Scene::new(|config| {
                        Layout::Row.apply(config).comparator(Arc::new(Interrupted))
                    })?;
                    let range = DamagedRange::new(key(first).into(), key(first + 9).into(), 1, 5);
                    scene.register(Vec::new(), &[range])?;
                    if memtable_has_rows {
                        scene.tree().insert(key(0), b"other", 9);
                    }
                    let tree = scene.tree().clone();
                    let write = Box::new(move || {
                        tree.insert(key(first), b"new", 10);
                    });
                    INTERRUPT.set(Some((point, write)));
                    let bounds = key(first)..=key(first);
                    let mut items: Box<dyn DoubleEndedIterator<Item = _>> = if seekable {
                        Box::new(scene.tree().range_seekable(bounds, SeqNo::MAX, None))
                    } else {
                        Box::new(scene.tree().range(bounds, SeqNo::MAX, None))
                    };
                    let mut met = Vec::new();
                    while let Some(item) = if backward {
                        items.next_back()
                    } else {
                        items.next()
                    } {
                        met.push(item.into_inner().map(|(_, value)| value.to_vec()));
                    }
                    drop(items);
                    let in_time = INTERRUPT.take().is_none();
                    match &met[..] {
                        [Ok(value)] if value == b"new" => outcomes[0] += 1,
                        [Err(Error::Damaged(_))] => outcomes[1] += 1,
                        // Landed once the scan had looked for what ends the
                        // loss: both are met.
                        [Err(Error::Damaged(_)), Ok(value)]
                        | [Ok(value), Err(Error::Damaged(_))]
                            if value == b"new" =>
                        {
                            outcomes[1] += 1;
                        }
                        _ => panic!(
                            "point {point}, seekable: {seekable}, backward: {backward}, \
                             rows: {memtable_has_rows}: {met:?}"
                        ),
                    }
                    if !in_time {
                        break;
                    }
                }
                assert!(outcomes.iter().all(|&n| n > 0), "{outcomes:?}");
            }
        }
    }
    Ok(())
}

/// Refuses every merge.
struct Refuse;

impl MergeOperator for Refuse {
    fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<UserValue> {
        Err(Error::MergeOperator)
    }
}

/// What a scan's own rows fail with comes through among the failures of what
/// was lost, and is not taken for one of them.
#[test]
fn scan_over_a_lost_range_passes_a_failed_merge_on() -> crate::Result<()> {
    let (scene, _) = marked_with(|config| {
        Layout::Row
            .apply(config)
            .with_merge_operator(Some(Arc::new(Refuse)))
    })?;
    let refused = LOST.end() + 1;
    for i in [*LOST.start(), refused] {
        scene.tree().merge(key(i), b"+", scene.seqno);
    }
    let failures: Vec<_> = scene
        .tree()
        .range(key(*LOST.start())..=key(refused), SeqNo::MAX, None)
        .filter_map(|item| item.into_inner().err())
        .collect();
    assert!(
        matches!(&failures[..], [Error::Damaged(_), Error::MergeOperator]),
        "{failures:?}"
    );
    Ok(())
}

/// Sets the small cell to the last operand and keeps the others.
struct SetSmall;

impl MergeOperator for SetSmall {
    fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<UserValue> {
        Err(Error::MergeOperator)
    }

    fn merges_cells(&self) -> bool {
        true
    }

    fn merge_cells(
        &self,
        _: &[u8],
        base: Option<&BaseCells<'_>>,
        operands: &[&[u8]],
    ) -> crate::Result<Vec<MergedCell>> {
        let set = MergedCell::Value {
            column: SMALL,
            tag: TypeTag::Bytes,
            bytes: (*operands.last().unwrap()).into(),
        };
        let kept = base.into_iter().flat_map(BaseCells::columns);
        Ok(core::iter::once(set)
            .chain(
                kept.filter(|column| column.column != SMALL)
                    .map(|column| MergedCell::Kept(column.column)),
            )
            .collect())
    }
}

/// A merge by cells passes a lost cell on, and a compaction leaves the operand
/// over the row: folded, the cell would be lost at a newer seqno.
#[test]
fn merge_by_cells_over_a_lost_cell_keeps_the_others() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (scene, _) = with_a_lost_cell(move |config| {
            layout
                .apply(config)
                .with_merge_operator(Some(Arc::new(SetSmall)))
        })?;
        for i in [VICTIM, VICTIM + 1] {
            scene.tree().merge(key(i), b"set", scene.seqno);
        }
        for step in 0..3 {
            for i in [VICTIM, VICTIM + 1] {
                let row = blob_tree(&scene).get_cells(key(i), SeqNo::MAX)?.unwrap();
                assert_eq!(row.resolve(SMALL)?.unwrap(), b"set", "step {step}");
                if i == VICTIM {
                    assert_damaged_at(i, &row.resolve(GONE));
                } else {
                    assert_eq!(row.resolve(GONE)?.unwrap(), b"whole", "step {step}");
                }
            }
            assert_scans_fail_as_damaged(&scene, VICTIM);
            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
    }
    Ok(())
}

/// A scan does not ask a cell operator to merge past lost rows: it would build
/// a row of the operand alone.
#[test]
fn cell_operator_is_not_asked_to_merge_past_a_lost_range() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |config| {
            with_blob_files(layout.apply(config)).with_merge_operator(Some(Arc::new(SetSmall)))
        })?;
        for i in [*LOST.start(), LOST.end() + 1] {
            let fields = [Field::bytes(SMALL, b"old"), Field::bytes(GONE, b"kept")];
            blob_tree(&scene).insert_cells(key(i), &fields, scene.seqno)?;
        }
        scene.flush()?;
        scene.seqno = 10;
        let range = DamagedRange::new(
            key(*LOST.start()).into(),
            key(*LOST.end()).into(),
            2,
            scene.seqno - 1,
        );
        scene.register(Vec::new(), &[range])?;
        for i in [*LOST.start(), LOST.end() + 1] {
            scene.tree().merge(key(i), b"set", scene.seqno);
        }
        // Both keys in one scan, so that one pipeline merges either.
        let cells = blob_tree(&scene)
            .range_cells(key(*LOST.start())..=key(LOST.end() + 1), SeqNo::MAX)?
            .collect::<Vec<_>>();
        let [Err(Error::Damaged(_)), Ok(row)] = &cells[..] else {
            panic!("{layout:?}: {} items", cells.len());
        };
        assert_eq!(row.resolve(SMALL)?.unwrap(), b"set");
        assert_eq!(row.resolve(GONE)?.unwrap(), b"kept");
        assert_scans_fail_as_damaged(&scene, *LOST.start());
    }
    Ok(())
}

/// Operands over a lost value have nothing to merge onto, whichever way they
/// are read, and stay over it through a compaction.
#[test]
fn merge_onto_a_lost_value_fails() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let scene = Scene::new(move |config| {
            layout
                .apply(config)
                .with_merge_operator(Some(Arc::new(Concat)))
        })?;
        append(
            standard_tree(&scene),
            &[(1, 1, Some(b"one")), (2, 2, None), (3, 3, Some(b"three"))],
        );
        for i in [1, 2] {
            scene.tree().merge(key(i), b"+", 10);
        }
        for step in 0..3 {
            assert_damaged_at(2, &scene.tree().get(key(2), SeqNo::MAX));
            assert_damaged_at(2, &scene.tree().multi_get([key(2), key(3)], SeqNo::MAX));
            assert_scans_fail_as_damaged(&scene, 2);
            for scan in scans(&scene, 1) {
                assert!(
                    matches!(&scan[..], [Ok(value)] if value == b"one+"),
                    "{layout:?}, step {step}: {scan:?}"
                );
            }
            // The failure ends its key alone.
            let keys = scene.tree().iter(SeqNo::MAX, None);
            let read: Vec<_> = keys.map(|item| item.into_inner().is_ok()).collect();
            assert_eq!(read, [true, false, true], "{layout:?}, step {step}");
            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
    }
    Ok(())
}

/// A row that lost a cell is no value a filter could judge: one that removes
/// every row leaves it, and the other cells still read.
#[test]
fn row_with_a_lost_cell_is_kept_without_asking_the_filter() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (scene, lost_whole) = with_a_lost_cell(move |config| {
            layout
                .apply(config)
                .with_compaction_filter_factory(Some(Arc::new(RemoveAll)))
        })?;
        scene.compact_all()?;
        for i in 1..=4 {
            assert_eq!(
                scene.tree().contains_key(key(i), SeqNo::MAX)?,
                i == VICTIM || i == lost_whole,
                "{layout:?}: key {i}"
            );
        }
        let row = blob_tree(&scene)
            .get_cells(key(VICTIM), SeqNo::MAX)?
            .unwrap();
        assert_eq!(row.resolve(SMALL)?.unwrap(), key(VICTIM));
        assert_damaged_at(VICTIM, &row.resolve(GONE));
    }
    Ok(())
}

/// A value lost whole has no cells to hand out, a scan of cells says so where
/// it meets it, and the index fails for it as the tree does.
#[test]
fn lost_value_has_no_cells() -> crate::Result<()> {
    let (scene, lost) = with_a_lost_cell(|config| Layout::Row.apply(config))?;
    let tree = blob_tree(&scene);
    let all = SeqNo::MAX;
    let cells = tree.get_cells(key(lost), all).map(|row| row.is_some());
    assert_damaged_at(lost, &cells);
    let rows: Vec<_> = tree
        .range_cells::<Vec<u8>, _>(.., all)?
        .map(|row| row.map(|row| index_of(row.key())))
        .collect();
    assert!(
        matches!(rows[..], [Ok(1), Ok(2), Ok(3), Err(Error::Damaged(_))]),
        "{rows:?}"
    );
    assert_damaged_at(lost, &tree.index.get(key(lost), all));
    assert_damaged_at(lost, &tree.index.get_pinned(key(lost), all));
    Ok(())
}

/// A change scan that takes in a lost value or cell fails, and one from after
/// them does not.
#[test]
fn change_scan_fails_over_a_lost_value_and_a_lost_cell() -> crate::Result<()> {
    let (scene, lost) = with_a_lost_cell(|config| Layout::Row.apply(config))?;
    let tree = blob_tree(&scene);
    let changes = |since: SeqNo| {
        tree.scan_since_seqno(since)
            .map(|changes| changes.map(|_| ()).count())
    };
    // The rows were written at the seqnos of their numbers.
    assert!(matches!(changes(1), Err(Error::Damaged(_))));
    assert_damaged_at(lost, &changes(3));
    assert_eq!(changes(5)?, 0);

    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    let tree = standard_tree(&scene);
    append(tree, &[(1, 1, Some(b"one")), (2, 2, None)]);
    append(tree, &[(3, 3, Some(b"three"))]);
    let changes = |since: SeqNo| {
        tree.scan_since_seqno(since)
            .map(|changes| changes.map(|_| ()).count())
    };
    assert_damaged_at(2, &changes(1));
    assert_eq!(changes(3)?, 1);
    Ok(())
}

/// A change query passes over a lost value it is not asked to read.
#[test]
fn change_query_fails_only_when_it_reads_a_lost_value() -> crate::Result<()> {
    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    append(standard_tree(&scene), &[(2, 2, None)]);
    for flushed in [false, true] {
        if flushed {
            scene.flush()?;
        }
        let ask = |verdict: ChangeVerdict| {
            standard_tree(&scene).has_changed_in_range(key(2)..=key(2), 0, 5, |record| {
                let ChangeRecord::Point { kind, value, .. } = record else {
                    unreachable!("nothing was deleted");
                };
                assert_eq!(*kind, ValueType::DamagedValue);
                assert!(value.is_none());
                Ok(verdict)
            })
        };
        assert!(!ask(ChangeVerdict::Skip)?, "flushed: {flushed}");
        assert!(ask(ChangeVerdict::Changed)?, "flushed: {flushed}");
        assert_damaged_at(2, &ask(ChangeVerdict::ReadValue));
    }
    Ok(())
}

/// The newer versions of a lost range's first key were read back: a query for
/// changes of that key alone fails only when its window holds the older ones.
#[test]
fn change_query_of_a_range_start_asks_what_it_lost_alone() -> crate::Result<()> {
    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    let range = DamagedRange::new(key(40).into(), key(49).into(), 2, 9).with_start_below(5);
    scene.register(Vec::new(), &[range])?;
    let changed = |i: u32, from: SeqNo| {
        standard_tree(&scene)
            .has_changed_in_range(key(i)..=key(i), from, 20, |_| Ok(ChangeVerdict::Skip))
    };
    assert_damaged_at(40, &changed(40, 4));
    assert!(!changed(40, 5)?);
    assert_damaged_at(41, &changed(41, 5));
    Ok(())
}

/// A projected scan fails over a lost cell of a column it reads, in a row it
/// returns or cannot judge, and over a value lost whole; a row its predicate
/// drops fails nothing.
#[cfg(feature = "columnar")]
#[test]
fn projected_scan_fails_over_a_lost_cell_it_needs() -> crate::Result<()> {
    use crate::{
        Absent, ProjectedField, Projection,
        table::columnar_predicate::{ColumnRangePredicate, PredicateApply},
    };

    for &layout in LAYOUTS {
        let (scene, lost_whole) = with_a_lost_cell(move |config| layout.apply(config))?;
        let scan = |columns: &[u16], judged: Option<(u16, Vec<u8>)>, last: u32| {
            let mut projection = Projection::new();
            for &column in columns {
                let field = ProjectedField::new(column, TypeTag::Bytes, Absent::Null)?;
                projection = projection.field(field);
            }
            let predicate = judged.map(|(column_id, equal)| ColumnRangePredicate {
                column_id,
                lower: Some(equal.clone()),
                upper: Some(equal),
                apply: PredicateApply::Filter,
            });
            let bounds = ..=crate::UserKey::from(key(last));
            let mut rows = 0;
            for batch in blob_tree(&scene).columnar_scan(
                projection,
                predicate.as_ref(),
                SeqNo::MAX,
                bounds,
            )? {
                rows += batch?.row_count;
            }
            crate::Result::Ok(rows)
        };
        let both = [SMALL, GONE];
        // From a table of whole rows, and from what a compaction wrote.
        for step in 0..2 {
            assert_eq!(scan(&[SMALL], None, 3)?, 3, "{layout:?}, step {step}");
            assert_damaged_at(VICTIM, &scan(&both, None, 3));
            assert_damaged_at(VICTIM, &scan(&both, Some((SMALL, key(VICTIM))), 3));
            assert_eq!(scan(&both, Some((SMALL, key(3))), 3)?, 1);
            // Whether the row matches cannot be told.
            let whole = Some((GONE, b"whole".to_vec()));
            assert_damaged_at(VICTIM, &scan(&both, whole, 3));

            let by_key = Some((SMALL, key(1)));
            assert_damaged_at(lost_whole, &scan(&[SMALL], None, 4));
            assert_damaged_at(lost_whole, &scan(&[SMALL], by_key, 4));
            // Without its value the row is there.
            assert_eq!(scan(&[], None, 4)?, 4, "{layout:?}, step {step}");
            scene.tree().major_compact(u64::MAX, 0)?;
        }
    }
    Ok(())
}

/// The columns an ingested row was split into are its value: a scan that reads
/// one by its id, or judges rows by it, fails at a row whose value was lost.
#[cfg(feature = "columnar")]
#[test]
fn projected_scan_of_a_column_by_id_fails_at_a_lost_value() -> crate::Result<()> {
    use crate::table::{
        columnar::{COL_SEQNO, COL_USER_KEY, COL_VALUE, Column, entries_to_column_batch},
        columnar_predicate::{ColumnRangePredicate, PredicateApply},
    };
    const OWN: u16 = COL_VALUE + 1;

    let scene = Scene::new(|config| Layout::Columnar.apply(config))?;
    let row = |i: u32, kind| InternalValue::from_components(key(i), b"", 0, kind);
    let mut batch = entries_to_column_batch(&[
        row(1, ValueType::Value),
        row(2, ValueType::DamagedValue),
        row(3, ValueType::Value),
    ])?;
    batch.columns.pop();
    batch.columns.push(Column {
        column_id: OWN,
        type_tag: TypeTag::Fixed(4),
        validity: None,
        data: [1u32, 2, 3]
            .iter()
            .flat_map(|n| n.to_le_bytes())
            .collect::<Vec<u8>>()
            .into(),
    });
    let mut ingestion = scene.tree().ingestion()?;
    ingestion.write_columnar_batch(&batch)?;
    ingestion.finish()?;

    let scan = |projection: &[u16], judged: Option<u16>, from: u32| {
        let predicate = judged.map(|column_id| ColumnRangePredicate {
            column_id,
            lower: Some(vec![0; 4]),
            upper: None,
            apply: PredicateApply::Filter,
        });
        let bounds = crate::UserKey::from(key(from))..;
        let mut rows = 0;
        for batch in standard_tree(&scene).columnar_scan(
            projection,
            predicate.as_ref(),
            SeqNo::MAX,
            bounds,
        )? {
            rows += batch?.row_count;
        }
        crate::Result::Ok(rows)
    };
    // One table alone, and merged with one that overlaps it.
    for merged in [false, true] {
        if merged {
            standard_tree(&scene).insert(key(0), b"", 50);
            standard_tree(&scene).insert(key(9), b"", 51);
        }
        for read in [scan(&[COL_USER_KEY, OWN], None, 1), scan(&[OWN], None, 1)] {
            assert!(
                matches!(read, Err(Error::Damaged(_))),
                "merged: {merged}: {read:?}"
            );
        }
        let judged = scan(&[COL_USER_KEY], Some(OWN), 1);
        assert!(
            matches!(judged, Err(Error::Damaged(_))),
            "merged: {merged}: {judged:?}"
        );
        let others = 3 + u32::from(merged);
        assert_eq!(scan(&[COL_USER_KEY, COL_SEQNO], None, 1)?, others);
    }
    Ok(())
}

/// The marks of a table written with encryption, with parity or with both are
/// written that way too, and read back.
#[test]
fn marks_of_a_transformed_table_read_back() -> crate::Result<()> {
    type Transform = fn(Config) -> Config;

    #[cfg(feature = "encryption")]
    fn encrypted(config: Config) -> Config {
        let key = crate::encryption::Aes256GcmProvider::new(&[7; 32]);
        config.with_encryption(Some(Arc::new(key)))
    }

    let transforms: &[Transform] = &[
        |config| config,
        #[cfg(feature = "encryption")]
        encrypted,
        #[cfg(feature = "page_ecc")]
        |config| config.page_ecc(true),
        #[cfg(all(feature = "encryption", feature = "page_ecc"))]
        |config| encrypted(config).page_ecc(true),
    ];
    for &layout in LAYOUTS {
        for (at, &transform) in transforms.iter().enumerate() {
            let (mut scene, _) = marked_with(move |config| transform(layout.apply(config)))?;
            // Registered as it was, the table is now written as configured.
            scene.tree().major_compact(u64::MAX, 0)?;
            for _ in 0..2 {
                scene.check(SeqNo::MAX, &lost_keys())?;
                assert_eq!(scene.tree().damaged_ranges()?.len(), 1, "transform {at}");
                scene.reopen()?;
            }
        }
    }
    Ok(())
}

/// What a table of marks alone says of itself is what it lost: its seqnos, not
/// those of its made-up row, and of a restricted view only the part it shows.
#[test]
fn table_of_marks_alone_reports_what_it_lost() -> crate::Result<()> {
    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    let ranges = [
        DamagedRange::new(key(40).into(), key(49).into(), 3, 5),
        DamagedRange::new(key(60).into(), key(69).into(), 2, 4),
    ];
    scene.register(Vec::new(), &ranges)?;
    let version = scene.tree().current_version();
    let table = version.iter_tables().next().unwrap();
    assert!(table.holds_marks_alone());
    assert_eq!(table.seqno_range(), Some((2, 5)));

    let shown = |from: u32| -> Vec<_> {
        let view = table.with_restriction(key(from).into());
        view.listed_damaged_ranges().collect()
    };
    assert_eq!(shown(30), ranges);
    let cut = DamagedRange::new(key(45).into(), key(49).into(), 3, 5);
    assert_eq!(shown(45), [cut, ranges[1].clone()]);
    assert_eq!(shown(50), ranges[1..]);
    Ok(())
}

/// A tombstone over all rows of a table drops it only when it covers all the
/// table lost too: that would go with the table.
#[test]
fn table_is_dropped_as_deleted_only_with_all_it_lost() -> crate::Result<()> {
    for (to, dropped) in [(42, false), (50, true)] {
        let mut scene = Scene::new(|config| Layout::Row.apply(config))?;
        let row = InternalValue::from_components(key(41), b"row", 1, ValueType::Value);
        let range = DamagedRange::new(key(41).into(), key(49).into(), 1, 5);
        scene.register(vec![row], &[range])?;
        scene.seqno = 10;
        scene.delete_range(41, to);
        scene.flush()?;
        let version = scene.tree().current_version();
        let marked = version.iter_tables().find(|t| t.lists_damage()).unwrap();
        let covered = covered_tables(
            &version,
            ABOVE_ALL,
            &HiddenSet::default(),
            crate::comparator::default_comparator().as_ref(),
        );
        let expected = dropped.then(|| vec![marked.id()]);
        assert_eq!(covered.map(|(ids, _)| ids), expected, "up to {to}");
    }
    Ok(())
}

/// A compaction keeps a tombstone over what a table it does not take has lost,
/// past the keys of that table's rows too.
#[test]
fn compaction_keeps_a_tombstone_over_a_loss_outside_of_it() -> crate::Result<()> {
    let mut scene = Scene::new(|config| Layout::Row.apply(config))?;
    let row = InternalValue::from_components(key(41), b"row", 1, ValueType::Value);
    let range = DamagedRange::new(key(41).into(), key(49).into(), 1, 5);
    scene.register(vec![row], &[range])?;
    scene.tree().compact(Arc::new(MoveDown(0, 4)), 0)?;
    scene.seqno = 10;
    scene.delete_range(45, 50);
    scene.put(60);
    scene.flush()?;
    for step in 0..2 {
        assert_damaged_at(44, &scene.tree().get(key(44), SeqNo::MAX));
        assert_eq!(scene.tree().get(key(46), SeqNo::MAX)?, None, "step {step}");
        scene.tree().compact(Arc::new(PullDown(0, 2)), ABOVE_ALL)?;
    }
    Ok(())
}
