//! Values and cells lost from blob files, met by every reader that takes a
//! value apart or puts one together.

use super::{other_paths::Concat, *};
use crate::{
    BlobTree, ChangeRecord, ChangeVerdict, MergeOperator, UserValue,
    blob_tree::field_row::{BaseCells, FIRST_FIELD_COLUMN, Field, MergedCell, row_refs},
    table::column_type::TypeTag,
};
use test_log::test;

/// A cell short enough to stay in its row: the row's key.
const SMALL: u16 = FIRST_FIELD_COLUMN;
/// Cells kept in blob files.
const LARGE: [u16; 2] = [SMALL + 1, SMALL + 2];
/// The rows of a scene of cells.
const ROWS: u32 = 100;
/// The row whose second large cell a scene of cells loses.
const VICTIM: u32 = 42;

fn body(i: u32, column: u16) -> Vec<u8> {
    vec![i.to_le_bytes()[0] ^ column.to_le_bytes()[0]; 300]
}

fn blob_tree(scene: &Scene) -> &BlobTree {
    let AnyTree::Blob(tree) = scene.tree() else {
        unreachable!("a blob tree");
    };
    tree
}

/// Reads every value, and keeps it.
fn reading() -> AskFilter {
    AskFilter::new(|item| item.value().map(|_| Verdict::Keep))
}

/// `config` with a filter that reads every value a compaction meets.
fn read_by_a_filter(config: Config) -> Config {
    config.with_compaction_filter_factory(Some(Arc::new(reading())))
}

fn write_cells(scene: &mut Scene, rows: impl Iterator<Item = u32>) -> crate::Result<()> {
    for i in rows {
        blob_tree(scene).insert_cells(
            key(i),
            &[
                Field::bytes(SMALL, &key(i)),
                Field::bytes(LARGE[0], &body(i, LARGE[0])),
                Field::bytes(LARGE[1], &body(i, LARGE[1])),
            ],
            scene.seqno,
        )?;
        scene.seqno += 1;
    }
    Ok(())
}

/// Damages the frame of the last large cell of row `i`.
fn damage_last_cell(scene: &Scene, i: u32) -> crate::Result<()> {
    let entry = scene
        .tree()
        .get_internal_entry(&key(i), SeqNo::MAX)?
        .unwrap();
    let handle = row_refs(&entry.value)?[1].0.vhandle;
    let version = scene.tree().current_version();
    let blob = version.blob_files.get(handle.blob_file_id).unwrap();
    let (start, end) = blob.frame_span(handle.frame).unwrap();
    damage_at(&*scene.fs, blob.path(), start + (end - start) / 2);
    Ok(())
}

/// Rows of cells, one of which lost its last, found by a filter that read it.
/// Every version keeps its seqno.
fn with_a_lost_cell(layout: Layout) -> crate::Result<Scene> {
    let mut scene = Scene::new(move |fs| read_by_a_filter(Frames::Single.config(fs, layout)))?;
    write_cells(&mut scene, 0..ROWS)?;
    scene.flush()?;
    damage_last_cell(&scene, VICTIM)?;
    let result = scene.tree().major_compact(u64::MAX, 0)?;
    assert_eq!(result.damage_recorded, 1, "{layout:?}");
    Ok(scene)
}

/// Whole values, some of them lost with the frame they lay in.
fn with_lost_values(frames: Frames, layout: Layout) -> crate::Result<(Scene, BTreeSet<u32>)> {
    let mut scene = Scene::new(move |fs| read_by_a_filter(frames.config(fs, layout)))?;
    for i in 0..KEYS {
        scene.put(i, frames.value_len());
    }
    scene.flush()?;
    let lost = damage_frame(&scene, 102);
    let result = scene.tree().major_compact(u64::MAX, 0)?;
    assert_eq!(result.damage_recorded, lost.len(), "{layout:?} {frames:?}");
    Ok((scene, lost))
}

/// Sets the small cell to the last operand and keeps the others, reading the
/// last large one first when the operand asks for it.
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
        let operand = *operands.last().unwrap();
        if let Some(base) = base
            && operand == b"read"
        {
            base.cell(LARGE[1])?;
        }
        let kept = base.into_iter().flat_map(BaseCells::columns);
        Ok(core::iter::once(MergedCell::Value {
            column: SMALL,
            tag: TypeTag::Bytes,
            bytes: operand.into(),
        })
        .chain(
            kept.filter(|column| column.column != SMALL)
                .map(|column| MergedCell::Kept(column.column)),
        )
        .collect())
    }
}

/// Has `scene` merge with [`SetSmall`], and its compactions ask no filter.
fn merge_by_cells(scene: &mut Scene, layout: Layout) -> crate::Result<()> {
    scene.config = Box::new(move |fs| {
        Frames::Single
            .config(fs, layout)
            .with_merge_operator(Some(Arc::new(SetSmall)))
    });
    scene.reopen()
}

/// What a scan of the key `i` alone returns, forward and backward.
fn scans(scene: &Scene, i: u32) -> [Vec<crate::Result<Vec<u8>>>; 2] {
    let one = || scene.tree().range(key(i)..=key(i), SeqNo::MAX, None);
    let value = |item: crate::IterGuardImpl| item.into_inner().map(|(_, value)| value.to_vec());
    [one().map(value).collect(), one().rev().map(value).collect()]
}

fn assert_scans_fail_as_damaged(scene: &Scene, i: u32) {
    for scan in scans(scene, i) {
        assert!(matches!(&scan[..], [Err(Error::Damaged(_))]), "{scan:?}");
    }
}

/// Damage a filter's own read meets is recorded as damage the merge meets is.
#[test]
fn compaction_whose_filter_reads_a_damaged_value_marks_it() -> crate::Result<()> {
    for &layout in LAYOUTS {
        for frames in [Frames::Single, Frames::Packed, Frames::Chunked] {
            let (mut scene, lost) = with_lost_values(frames, layout)?;
            scene.check(SeqNo::MAX, &lost)?;
            scene.reopen()?;
            scene.check(SeqNo::MAX, &lost)?;
        }
    }
    Ok(())
}

/// A filter that removes every row is not asked about one it could not read:
/// what is left of the row stays.
#[test]
fn row_with_a_lost_cell_is_kept_without_asking_the_filter() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = with_a_lost_cell(layout)?;
        scene.config = Box::new(move |fs| {
            let remove = AskFilter::new(|_| Ok(Verdict::Remove));
            Frames::Single
                .config(fs, layout)
                .with_compaction_filter_factory(Some(Arc::new(remove)))
        });
        scene.reopen()?;
        scene.compact_all()?;
        for i in 0..ROWS {
            assert_eq!(
                scene.tree().contains_key(key(i), SeqNo::MAX)?,
                i == VICTIM,
                "{layout:?}: key {i}"
            );
        }
        let row = blob_tree(&scene)
            .get_cells(key(VICTIM), SeqNo::MAX)?
            .unwrap();
        assert_eq!(row.resolve(LARGE[0])?.unwrap(), body(VICTIM, LARGE[0]));
        assert_damaged_at(VICTIM, &row.resolve(LARGE[1]));
    }
    Ok(())
}

/// A merge by cells passes a lost cell on, unless it asks for its bytes, and a
/// compaction leaves the operands over the row: folded, the cell would be lost
/// at a newer seqno.
#[test]
fn merge_by_cells_over_a_lost_cell_keeps_the_others() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = with_a_lost_cell(layout)?;
        merge_by_cells(&mut scene, layout)?;
        let merge = |scene: &mut Scene, i: u32, operand: &[u8]| {
            scene.tree().merge(key(i), operand, scene.seqno);
            scene.seqno += 1;
        };
        for i in [VICTIM, VICTIM + 1] {
            merge(&mut scene, i, b"set");
        }
        // From the memtable, from a table, and after a compaction.
        for step in 0..3 {
            let get = |i| blob_tree(&scene).get_cells(key(i), SeqNo::MAX);
            let row = get(VICTIM)?.unwrap();
            assert_eq!(row.resolve(SMALL)?.unwrap(), b"set", "step {step}");
            assert_eq!(row.resolve(LARGE[0])?.unwrap(), body(VICTIM, LARGE[0]));
            assert_damaged_at(VICTIM, &row.resolve(LARGE[1]));
            drop(row);
            assert_scans_fail_as_damaged(&scene, VICTIM);

            let whole = get(VICTIM + 1)?.unwrap();
            assert_eq!(whole.resolve(SMALL)?.unwrap(), b"set");
            assert_eq!(
                whole.resolve(LARGE[1])?.unwrap(),
                body(VICTIM + 1, LARGE[1])
            );
            drop(whole);
            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
        merge(&mut scene, VICTIM, b"read");
        assert_damaged_at(
            VICTIM,
            &blob_tree(&scene)
                .get_cells(key(VICTIM), SeqNo::MAX)
                .map(|row| row.is_some()),
        );
        assert_scans_fail_as_damaged(&scene, VICTIM);
    }
    Ok(())
}

/// A scan does not ask a cell operator to merge past rows a block lost: it
/// would build a row of the operand alone.
#[test]
fn cell_operator_is_not_asked_to_merge_past_a_mark() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |fs| Frames::Single.config(fs, layout))?;
        write_cells(&mut scene, 0..KEYS)?;
        scene.flush()?;
        let lost = scene.damage_block(&scene.table_in(0), 100)?;
        scene.pull_down(0, 3)?;
        merge_by_cells(&mut scene, layout)?;
        let (first, intact) = (*lost.first().unwrap(), lost.last().unwrap() + 5);
        for i in [first, intact] {
            scene.tree().merge(key(i), b"set", scene.seqno);
        }
        assert_scans_fail_as_damaged(&scene, first);
        for scan in scans(&scene, intact) {
            assert!(matches!(&scan[..], [Ok(_)]), "{layout:?}: {scan:?}");
        }
    }
    Ok(())
}

/// Operands over a lost value have nothing to merge onto, whichever way they
/// are read, and stay over it through a compaction.
#[test]
fn merge_onto_a_lost_value_fails() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, lost) = with_lost_values(Frames::Single, layout)?;
        scene.config = Box::new(move |fs| {
            Frames::Single
                .config(fs, layout)
                .with_merge_operator(Some(Arc::new(Concat)))
        });
        scene.reopen()?;
        let (i, intact) = (*lost.first().unwrap(), 200);
        for i in [i, intact] {
            scene.tree().merge(key(i), b"+", scene.seqno);
        }
        let mut expected = scene.truth(intact, SeqNo::MAX).unwrap().clone();
        expected.extend_from_slice(b"+");
        for step in 0..3 {
            assert_damaged_at(i, &scene.tree().get(key(i), SeqNo::MAX));
            assert_damaged_at(i, &scene.tree().multi_get([key(i), key(3)], SeqNo::MAX));
            assert_scans_fail_as_damaged(&scene, i);
            for scan in scans(&scene, intact) {
                assert!(
                    matches!(&scan[..], [Ok(value)] if *value == expected),
                    "{layout:?}, step {step}: {scan:?}"
                );
            }
            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
    }
    Ok(())
}

/// A compaction that folds an operand onto a damaged value finds the damage by
/// that read, and marks the value.
#[test]
fn compaction_that_merges_onto_a_damaged_value_marks_it() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| {
        Frames::Single
            .config(fs, Layout::Row)
            .with_merge_operator(Some(Arc::new(Concat)))
    })?;
    for i in 0..KEYS {
        scene.put(i, 200);
    }
    scene.flush()?;
    scene.tree().merge(key(102), b"+", scene.seqno);
    let lost = {
        // The value under the operand is the newest a snapshot below it sees.
        let entry = scene
            .tree()
            .get_internal_entry(&key(102), scene.seqno)?
            .unwrap();
        let handle = BlobIndirection::decode_slice(&entry.value)?.vhandle;
        let version = scene.tree().current_version();
        let blob = version.blob_files.get(handle.blob_file_id).unwrap();
        let (start, end) = blob.frame_span(handle.frame).unwrap();
        damage_at(&*scene.fs, blob.path(), start + (end - start) / 2);
        BTreeSet::from([102])
    };
    scene.flush()?;
    assert_eq!(scene.compact_all()?.damage_recorded, 1);
    scene.check(SeqNo::MAX, &lost)
}

/// A batch with a lost value fails as a read of it alone does, an item of a
/// scan has no size for it, and its cells are lost with it.
#[test]
fn lost_value_fails_in_a_batch_and_has_no_size_or_cells() -> crate::Result<()> {
    let (scene, lost) = with_lost_values(Frames::Packed, Layout::Row)?;
    let tree = scene.tree();
    let i = *lost.first().unwrap();
    assert_damaged_at(i, &tree.multi_get([key(3), key(i), key(200)], SeqNo::MAX));
    assert_damaged_at(
        i,
        &blob_tree(&scene)
            .get_cells(key(i), SeqNo::MAX)
            .map(|row| row.is_some()),
    );

    let mut without_size = 0;
    for (i, item) in (0..KEYS).zip(tree.iter(SeqNo::MAX, None)) {
        let size = item.size();
        if lost.contains(&i) {
            assert_damaged_at(i, &size);
            without_size += 1;
        } else {
            assert_eq!(size?, 200, "key {i}");
        }
    }
    assert_eq!(without_size, lost.len());
    Ok(())
}

/// The table a lost value is recorded in answers for it as the tree does.
#[test]
fn index_read_of_a_lost_value_fails() -> crate::Result<()> {
    let (scene, lost) = with_lost_values(Frames::Single, Layout::Row)?;
    let index = &blob_tree(&scene).index;
    let i = *lost.first().unwrap();
    assert_damaged_at(i, &index.get(key(i), SeqNo::MAX));
    assert_damaged_at(i, &index.get_pinned(key(i), SeqNo::MAX));
    Ok(())
}

/// A change scan that takes in what was lost fails, and one from after it gives
/// every change.
#[test]
fn change_scan_fails_over_a_lost_value_and_a_lost_cell() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (values, lost) = with_lost_values(Frames::Single, layout)?;
        let i = *lost.first().unwrap();
        for (scene, i, rows) in [(values, i, KEYS), (with_a_lost_cell(layout)?, VICTIM, ROWS)] {
            let tree = blob_tree(&scene);
            // Each key was written at the seqno after its number.
            let lost_at = SeqNo::from(i) + 1;
            let changes = |since| Ok::<_, Error>(tree.scan_since_seqno(since)?.map(|_| ()).count());
            assert_damaged_at(i, &changes(0));
            assert_damaged_at(i, &changes(lost_at));
            assert_eq!(changes(lost_at + 1)?, (rows - i - 1) as usize);
        }
    }
    Ok(())
}

/// A change query passes over a lost value it is not asked to read.
#[test]
fn change_query_fails_only_when_it_reads_a_lost_value() -> crate::Result<()> {
    let (scene, lost) = with_lost_values(Frames::Single, Layout::Row)?;
    let i = *lost.first().unwrap();
    let ask = |verdict: ChangeVerdict| {
        blob_tree(&scene).has_changed_in_range(key(i)..=key(i), 0, scene.seqno, |record| {
            let ChangeRecord::Point { kind, value, .. } = record else {
                unreachable!("nothing was deleted");
            };
            assert_eq!(*kind, crate::ValueType::DamagedValue);
            assert!(value.is_none());
            Ok(verdict)
        })
    };
    assert!(!ask(ChangeVerdict::Skip)?);
    assert!(ask(ChangeVerdict::Changed)?);
    assert_damaged_at(i, &ask(ChangeVerdict::ReadValue));
    Ok(())
}

/// A projected scan fails over a lost cell of a column it reads, in a row it
/// returns or cannot judge, and over a lost value whole; a row its predicate
/// drops fails nothing.
#[cfg(feature = "columnar")]
#[test]
fn projected_scan_fails_over_a_lost_cell_it_needs() -> crate::Result<()> {
    use crate::{
        Absent, ProjectedField, Projection,
        table::columnar_predicate::{ColumnRangePredicate, PredicateApply},
    };

    let scan = |scene: &Scene, columns: &[u16], judged: Option<(u16, Vec<u8>)>| {
        let mut projection = Projection::new();
        for &column in columns {
            projection =
                projection.field(ProjectedField::new(column, TypeTag::Bytes, Absent::Null)?);
        }
        let predicate = judged.map(|(column_id, equal)| ColumnRangePredicate {
            column_id,
            lower: Some(equal.clone()),
            upper: Some(equal),
            apply: PredicateApply::Filter,
        });
        let mut rows = 0;
        for batch in
            blob_tree(scene).columnar_scan(projection, predicate.as_ref(), SeqNo::MAX, ..)?
        {
            rows += batch?.row_count;
        }
        crate::Result::Ok(rows)
    };
    for &layout in LAYOUTS {
        let mut scene = with_a_lost_cell(layout)?;
        // Beside a second table, so that the scan merges the two.
        for overlapped in [false, true] {
            if overlapped {
                write_cells(&mut scene, [0, ROWS - 1].into_iter())?;
                scene.flush()?;
            }
            let all = [SMALL, LARGE[1]];
            assert_eq!(scan(&scene, &[SMALL, LARGE[0]], None)?, ROWS, "{layout:?}");
            assert_damaged_at(VICTIM, &scan(&scene, &all, None));
            assert_damaged_at(VICTIM, &scan(&scene, &all, Some((SMALL, key(VICTIM)))));
            assert_eq!(scan(&scene, &all, Some((SMALL, key(VICTIM + 1))))?, 1);
            // Whether the row matches cannot be told.
            let other = body(VICTIM + 1, LARGE[1]);
            assert_damaged_at(VICTIM, &scan(&scene, &all, Some((LARGE[1], other))));
        }

        // A value written whole, lost as such.
        let mut scene = Scene::new(move |fs| read_by_a_filter(Frames::Single.config(fs, layout)))?;
        write_cells(&mut scene, 0..ROWS)?;
        scene.put(ROWS, 200);
        scene.flush()?;
        assert_eq!(damage_frame(&scene, ROWS), BTreeSet::from([ROWS]));
        scene.tree().major_compact(u64::MAX, 0)?;
        assert_damaged_at(ROWS, &scan(&scene, &[SMALL], None));
    }
    Ok(())
}

/// Rows rewritten as lost by the parts of a split compaction are counted as
/// those of a whole one.
#[test]
fn split_compaction_counts_the_values_it_marks() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |fs| {
            Frames::Single
                .config(fs, layout)
                .compaction_threads(4)
                .subcompaction_min_bytes(0)
        })?;
        for i in 0..KEYS {
            scene.put(i, 200);
        }
        scene.flush()?;
        for i in (0..KEYS).filter(|i| i % 4 < 2) {
            scene.put(i, 200);
        }
        scene.flush()?;
        // Many tables in the last level: where the next compaction splits. It
        // also moves the values left in the first blob file, now half dead.
        scene.tree().major_compact(1_024, ABOVE_ALL)?;
        assert!(scene.tree().table_count() > 4);
        let mut lost = damage_frame(&scene, 102);
        lost.extend(damage_frame(&scene, 250));
        assert_eq!(scene.compact_all()?.damage_recorded, 2, "{layout:?}");
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// A split compaction whose filter meets lost values marks them in each part,
/// and moves no blob file, which is what keeps one from being split.
#[test]
fn split_compaction_whose_filter_reads_lost_values_counts_them() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |fs| {
            read_by_a_filter(Frames::Single.config(fs, layout))
                .compaction_threads(4)
                .subcompaction_min_bytes(0)
        })?;
        for i in 0..KEYS {
            scene.put(i, 200);
        }
        scene.flush()?;
        scene.tree().major_compact(1_024, ABOVE_ALL)?;
        assert!(scene.tree().table_count() > 4);
        let mut lost = damage_frame(&scene, 102);
        lost.extend(damage_frame(&scene, 250));
        assert_eq!(scene.compact_all()?.damage_recorded, 2, "{layout:?}");
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// A read of a value the environment refuses a filter says nothing about the
/// value: the compaction fails, and the next one has nothing to mark.
#[test]
fn value_a_filter_is_refused_is_not_marked() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| read_by_a_filter(Frames::Single.config(fs, Layout::Row)))?;
    for i in 0..KEYS {
        scene.put(i, 200);
    }
    scene.flush()?;
    let (file, frame) = frame_of(scene.tree(), 102).unwrap();
    let start = {
        let version = scene.tree().current_version();
        let blob = version.blob_files.get(file).unwrap();
        blob.frame_span(frame).unwrap().0
    };
    assert!(compact_refused_each_read_at(&scene, start)? > 0);
    scene.check(SeqNo::MAX, &no_loss())
}

/// The values a lost block held are garbage as the table's blob links tell, and
/// only where those add up with the blob file: a count damaged by one value, in
/// links that carry no checksum, leaves all of them counted as live. Nothing is
/// then freed that a row still reads.
#[test]
fn values_of_a_lost_block_stay_live_when_the_link_count_is_damaged() -> crate::Result<()> {
    for miscounted in [false, true] {
        let mut scene = Scene::new(|fs| Frames::Single.config(fs, Layout::Row))?;
        for i in 0..KEYS {
            scene.put(i, 200);
        }
        scene.flush()?;
        let (file, _) = frame_of(scene.tree(), 102).unwrap();
        let table = scene.table_in(0);
        let lost = scene.damage_block(&table, 102)?;
        if miscounted {
            let mut bytes = read_file(&*scene.fs, &table.path);
            let links = table.regions.linked_blob_files.unwrap().offset().0;
            // Past the number of records and the blob file's id.
            let count = usize::try_from(links).unwrap() + 4 + 8;
            assert_eq!(bytes[count..count + 8], u64::from(KEYS).to_le_bytes());
            bytes[count] += 1;
            write_file(&*scene.fs, &table.path, &bytes);
        }
        drop(table);
        assert_eq!(scene.compact_all()?.damage_recorded, 1);

        let version = scene.tree().current_version();
        let garbage = version.gc_stats().get(&file).map_or(0, |entry| entry.len);
        let expected = if miscounted { 0 } else { lost.len() };
        assert_eq!(garbage, expected, "miscounted: {miscounted}");
        drop(version);
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// Compacts with the first read at `offset` of a file refused, then the second
/// and so on, until none is left to refuse. Each refusal fails the compaction,
/// and no loss is ever listed. Returns how many there were.
fn compact_refused_each_read_at(scene: &Scene, offset: u64) -> crate::Result<u64> {
    let mut refused = 0;
    loop {
        let denied = FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied));
        let denied = denied.at_offset(offset).skip(refused).once();
        scene.injector.arm(denied);
        let result = scene.compact_all();
        let hit = scene.injector.exhausted_rules() > 0;
        scene.injector.clear();
        assert_eq!(scene.tree().damaged_ranges()?, []);
        if !hit {
            assert_eq!(result?.damage_recorded, 0);
            return Ok(refused);
        }
        assert!(
            matches!(&result, Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied),
            "read {refused}: {result:?}"
        );
        refused += 1;
    }
}

/// Rows of cells of which the second half of each four keep their objects in a
/// blob file the next compaction moves.
fn half_dead_cells(config: impl Fn(&Arc<dyn Fs>) -> Config + 'static) -> crate::Result<Scene> {
    let mut scene = Scene::new(config)?;
    write_cells(&mut scene, 0..ROWS)?;
    scene.flush()?;
    write_cells(&mut scene, (0..ROWS).filter(|i| i % 4 < 2))?;
    scene.flush()?;
    scene.compact_all()?;
    Ok(scene)
}

/// A read of a cell the environment refuses a compaction that moves it fails
/// the compaction, and the next one moves the cell.
#[test]
fn cell_a_move_is_refused_is_not_marked() -> crate::Result<()> {
    let scene = half_dead_cells(|fs| Frames::Single.config(fs, Layout::Row))?;
    let start = {
        let entry = scene
            .tree()
            .get_internal_entry(&key(VICTIM), SeqNo::MAX)?
            .unwrap();
        let handle = row_refs(&entry.value)?[1].0.vhandle;
        let version = scene.tree().current_version();
        let blob = version.blob_files.get(handle.blob_file_id).unwrap();
        blob.frame_span(handle.frame).unwrap().0
    };
    let refused = compact_refused_each_read_at(&scene, start)?;
    assert!(refused > 1, "self-check: the scan of the file and the copy");
    for i in 0..ROWS {
        let row = blob_tree(&scene).get_cells(key(i), SeqNo::MAX)?.unwrap();
        assert_eq!(row.resolve(LARGE[1])?.unwrap(), body(i, LARGE[1]), "{i}");
    }
    Ok(())
}

/// Cells moved into files of another codec are decoded on the way, which finds
/// the damage as a check of a copy does.
#[cfg(feature = "lz4")]
#[test]
fn move_of_cells_to_another_codec_marks_the_damaged_one() -> crate::Result<()> {
    use crate::CompressionType;

    let config = |fs: &Arc<dyn Fs>, codec| {
        let config = Frames::Single.config(fs, Layout::Row);
        config.blob_compression(codec)
    };
    let mut scene = half_dead_cells(move |fs| config(fs, CompressionType::Lz4))?;
    scene.config = Box::new(move |fs| config(fs, CompressionType::None));
    scene.reopen()?;
    damage_last_cell(&scene, VICTIM)?;
    assert_eq!(scene.compact_all()?.damage_recorded, 1);
    for i in 0..ROWS {
        let row = blob_tree(&scene).get_cells(key(i), SeqNo::MAX)?.unwrap();
        assert_eq!(row.resolve(LARGE[0])?.unwrap(), body(i, LARGE[0]), "{i}");
        let last = row.resolve(LARGE[1]);
        if i == VICTIM {
            assert_damaged_at(i, &last);
        } else {
            assert_eq!(last?.unwrap(), body(i, LARGE[1]), "{i}");
        }
    }
    Ok(())
}

/// A value punched out of a blob file is found by the head of its frames, past
/// the values in chunks that are all there.
#[test]
fn value_in_chunks_that_was_punched_out_is_found_by_its_head() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| Frames::Chunked.config(fs, Layout::Row))?;
    for i in 0..3 {
        scene.put(i, Frames::Chunked.value_len());
    }
    scene.flush()?;
    let (file, head) = frame_of(scene.tree(), 2).unwrap();
    let version = scene.tree().current_version();
    let blob = version.blob_files.get(file).unwrap();
    assert!(head > 2, "self-check: the values before it have chunks");
    assert_eq!(blob.first_excised_frame()?, None);

    let mut bytes = read_file(&*scene.fs, blob.path());
    let (start, _) = blob.frame_span(head).unwrap();
    let last = u32::try_from(blob.frame_count()).unwrap() - 1;
    let (_, end) = blob.frame_span(last).unwrap();
    bytes[usize::try_from(start).unwrap()..usize::try_from(end).unwrap()].fill(0);
    write_file(&*scene.fs, blob.path(), &bytes);
    assert_eq!(blob.first_excised_frame()?, Some(start));
    Ok(())
}

/// Slices over rows of cells mark a lost cell and a lost block of rows once
/// each, whichever slice gets there, and every other cell still reads.
#[test]
fn tight_pass_over_lost_cells_and_rows_keeps_every_other_cell() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| Frames::Single.config(fs, Layout::Row))?;
    write_cells(&mut scene, 0..KEYS)?;
    scene.flush()?;
    write_cells(&mut scene, (0..KEYS).filter(|i| i % 4 < 2))?;
    scene.flush()?;
    scene.compact_all()?;
    scene.reopen()?;
    tight_space::make_space_tight(scene.tree())?;
    // Of the half still in the first file.
    let victim = 102;
    damage_last_cell(&scene, victim)?;
    let rows = {
        let version = scene.tree().current_version();
        let table = version.iter_tables().next().unwrap().clone();
        scene.damage_block(&table, KEYS - 20)?
    };
    assert!(!rows.contains(&victim), "self-check");

    let result = scene.compact_all()?;
    assert!(
        scene.injector.punches_for("").len() > 2,
        "self-check: the pass runs in slices"
    );
    assert_eq!(result.damage_recorded, 2);
    for reopened in [false, true] {
        for i in 0..KEYS {
            let row = blob_tree(&scene).get_cells(key(i), SeqNo::MAX);
            if rows.contains(&i) {
                assert_damaged_at(i, &row.map(|row| row.is_some()));
                continue;
            }
            let row = row?.unwrap();
            assert_eq!(row.resolve(LARGE[0])?.unwrap(), body(i, LARGE[0]), "{i}");
            let last = row.resolve(LARGE[1]);
            if i == victim {
                assert_damaged_at(i, &last);
            } else {
                assert_eq!(last?.unwrap(), body(i, LARGE[1]), "{i}");
            }
        }
        if !reopened {
            scene.reopen()?;
        }
    }
    Ok(())
}

/// A merge that nobody asks for the objects it drops still marks the rows of
/// lost ones, and fails on a pointer it cannot read rather than pass it on.
#[test]
fn merge_marks_lost_objects_without_a_watcher_of_drops() -> crate::Result<()> {
    use crate::{InternalValue, compaction::stream::CompactionStream};

    let mut scene = Scene::new(|fs| Frames::Single.config(fs, Layout::Row))?;
    for i in 0..KEYS {
        scene.put(i, 200);
    }
    scene.flush()?;
    damage_frame(&scene, 102);
    let (file, _) = frame_of(scene.tree(), 102).unwrap();
    let version = scene.tree().current_version();
    version
        .blob_files
        .get(file)
        .unwrap()
        .find_lost_frames()?
        .expect("the frame is damaged");
    let merged = |row: InternalValue| {
        let known = crate::compaction::damage::DamageLedger::default().known_losses(&version);
        let lost = crate::compaction::damage::LostObjects::of(known);
        assert!(lost.is_some());
        CompactionStream::new(core::iter::once(Ok(row)), 0)
            .with_lost_objects(lost)
            .collect::<Vec<_>>()
    };

    let row = scene
        .tree()
        .get_internal_entry(&key(102), SeqNo::MAX)?
        .unwrap();
    let rows = merged(row.clone());
    assert!(
        matches!(&rows[..], [Ok(row)] if row.key.value_type == crate::ValueType::DamagedValue),
        "{rows:?}"
    );

    let mut cut = row;
    cut.value = cut.value.slice(..1);
    let rows = merged(cut);
    assert!(matches!(&rows[..], [Err(_)]), "{rows:?}");
    Ok(())
}

/// A search for lost frames that a read error stops keeps nothing: the frame
/// may be readable later.
#[test]
fn search_for_lost_frames_that_cannot_read_keeps_nothing() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| Frames::Chunked.config(fs, Layout::Row))?;
    for i in 0..KEYS {
        scene.put(i, Frames::Chunked.value_len());
    }
    scene.flush()?;
    let (file, frame) = frame_of(scene.tree(), 102).unwrap();
    damage_frame(&scene, 102);
    let version = scene.tree().current_version();
    let blob = version.blob_files.get(file).unwrap();
    assert_eq!(blob.lost_extents_from(0), []);

    let denied = FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied));
    scene.injector.arm(denied.skip(5).once());
    let failed = blob.find_lost_frames();
    assert!(
        matches!(&failed, Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied),
        "{failed:?}"
    );
    assert!(blob.lost_frames().is_none());

    // The extent takes in the chunks the frame heads.
    assert!(blob.find_lost_frames()?.unwrap().contains(frame));
    let (start, end) = blob.frame_span(frame).unwrap();
    let extents = blob.lost_extents_from(0);
    assert!(
        matches!(extents[..], [(at, len)] if at == start && len > Frames::Chunked.value_len() as u64),
        "{extents:?}, the head ends at {end}"
    );
    assert_eq!(blob.lost_extents_from(start + 1), []);
    Ok(())
}

/// A frame counts as given up only when all of it is zeros, not when its start
/// was damaged.
#[test]
fn frame_with_a_damaged_start_is_not_taken_for_an_excised_one() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| Frames::Single.config(fs, Layout::Row))?;
    for i in 0..KEYS {
        scene.put(i, 200);
    }
    scene.flush()?;
    let (file, frame) = frame_of(scene.tree(), 102).unwrap();
    let version = scene.tree().current_version();
    let blob = version.blob_files.get(file).unwrap();
    let (start, end) = blob.frame_span(frame).unwrap();
    let (from, to) = (
        usize::try_from(start).unwrap(),
        usize::try_from(end).unwrap(),
    );
    assert_eq!(blob.first_excised_frame()?, None);
    let mut bytes = read_file(&*scene.fs, blob.path());
    bytes[from..from + 4].fill(0);
    write_file(&*scene.fs, blob.path(), &bytes);
    assert_eq!(blob.first_excised_frame()?, None);
    bytes[from..to].fill(0);
    write_file(&*scene.fs, blob.path(), &bytes);
    assert_eq!(blob.first_excised_frame()?, Some(start));
    Ok(())
}

/// The marks of an encrypted table are encrypted with it, and read back.
#[cfg(feature = "encryption")]
#[test]
fn marks_of_an_encrypted_table_read_back() -> crate::Result<()> {
    use crate::encryption::Aes256GcmProvider;

    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |fs| {
            config_on(fs, layout).with_encryption(Some(Arc::new(Aes256GcmProvider::new(&[7; 32]))))
        })?;
        for i in 0..KEYS {
            scene.put(i, 150);
        }
        scene.flush()?;
        let lost = scene.damage_block(&scene.table_in(0), 100)?;
        assert_eq!(scene.pull_down(0, 3)?.damage_recorded, 1);
        for _ in 0..2 {
            scene.check(SeqNo::MAX, &lost)?;
            scene.reopen()?;
        }
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}
