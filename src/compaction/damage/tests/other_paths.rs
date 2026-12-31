//! Marks met outside a plain read or compaction: repair, checkpoints, salvage,
//! merges, repositioned and projected scans, compactions in parallel.

use super::*;
use crate::version::recovery::{log_id_of, snapshot_id_of};
use test_log::test;

/// A tree of [`two_levels`] whose newer table lost a block and was compacted.
fn with_a_mark(layout: Layout) -> crate::Result<(Scene, BTreeSet<u32>)> {
    let scene = two_levels(layout)?;
    let lost = scene.damage_block(&scene.table_in(0), 100)?;
    scene.pull_down(0, 3)?;
    Ok((scene, lost))
}

pub(super) fn remove_manifest(scene: &Scene) -> crate::Result<()> {
    let mut removed = 0;
    for entry in scene.fs.read_dir(&std::path::absolute("/db").unwrap())? {
        if snapshot_id_of(&entry.file_name).is_some() || log_id_of(&entry.file_name).is_some() {
            scene.fs.remove_file(&entry.path)?;
            removed += 1;
        }
    }
    assert!(removed > 0, "self-check: there was a manifest");
    Ok(())
}

/// A manifest rebuilt from the tables keeps their marks: they lie in the
/// tables, whether or not the repair may salvage.
#[test]
fn repair_after_manifest_loss_keeps_the_marks() -> crate::Result<()> {
    for &layout in LAYOUTS {
        for salvage in [false, true] {
            let (mut scene, lost) = with_a_mark(layout)?;
            scene.tree = None;
            remove_manifest(&scene)?;
            let report = (scene.config)(&scene.fs).repair_with_salvage(salvage)?;
            assert_eq!(report.unreadable, 0, "{layout:?}: {report:?}");
            assert_eq!(report.salvaged, 0, "{layout:?}: {report:?}");
            scene.reopen()?;
            scene.check(SeqNo::MAX, &lost)?;
            scene.compact_all()?;
            scene.check(SeqNo::MAX, &lost)?;
        }
    }
    Ok(())
}

/// The salvage of a table with marks, damaged once more, keeps them in the
/// copy it writes.
#[test]
fn salvage_of_a_table_with_marks_keeps_them() -> crate::Result<()> {
    let (mut scene, lost) = with_a_mark(Layout::Row)?;
    let table = scene.table_in(3);
    let dropped = scene.damage_block(&table, 250)?;
    assert!(dropped.is_disjoint(&lost));
    drop(table);
    scene.tree = None;
    remove_manifest(&scene)?;
    let report = (scene.config)(&scene.fs).repair_with_salvage(true)?;
    assert_eq!(report.salvaged, 1, "{report:?}");
    scene.reopen()?;
    for &i in &lost {
        assert_damaged_at(i, &scene.tree().get(key(i), SeqNo::MAX));
    }
    assert_eq!(scene.tree().damaged_ranges()?.len(), 1);
    Ok(())
}

/// A checkpoint takes the marks along, and reads as the tree it was taken of.
#[test]
fn checkpoint_of_a_tree_with_marks_reads_alike() -> crate::Result<()> {
    for frames in [None, Some(Frames::Packed)] {
        let (mut scene, lost) = match frames {
            None => with_a_mark(Layout::Row)?,
            Some(frames) => {
                let scene = half_dead_blobs(frames, Layout::Row)?;
                let lost = damage_frame(&scene, 102);
                scene.compact_all()?;
                (scene, lost)
            }
        };
        let target = std::path::absolute("/checkpoint").unwrap();
        scene.tree().create_checkpoint(&target)?;
        let mut config = (scene.config)(&scene.fs);
        config.path = target;
        scene.tree = Some(config.open()?);
        scene.check(SeqNo::MAX, &lost)?;
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

struct Concat;

impl crate::MergeOperator for Concat {
    fn merge(
        &self,
        _key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<crate::UserValue> {
        let mut value = base.unwrap_or(b"none").to_vec();
        for operand in operands {
            value.extend_from_slice(operand);
        }
        Ok(value.into())
    }
}

/// Operands newer than a mark merge onto a version that may be lost: the merge
/// fails, unless a put or a delete over the mark ends the chain first.
#[test]
fn merge_chain_that_reaches_a_mark_fails() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = two_levels(layout)?;
        scene.config =
            Box::new(move |fs| config_on(fs, layout).with_merge_operator(Some(Arc::new(Concat))));
        scene.reopen()?;
        let lost = scene.damage_block(&scene.table_in(0), 100)?;
        scene.pull_down(0, 3)?;

        let mut keys = lost.iter().copied();
        let (reaches, put) = (keys.next().unwrap(), keys.next().unwrap());
        scene.put(put, 10);
        let mut expected = scene.truth(put, SeqNo::MAX).unwrap().clone();
        expected.extend_from_slice(b"+");
        for i in [reaches, put] {
            scene.tree().merge(key(i), b"+", scene.seqno);
        }
        scene.seqno += 1;

        // From the memtable, from a table, and folded by a compaction.
        for step in 0..3 {
            let read = |i: u32| scene.tree().get(key(i), SeqNo::MAX);
            assert_damaged_at(reaches, &read(reaches));
            assert_damaged_at(reaches, &scene.tree().multi_get([key(reaches)], SeqNo::MAX));
            assert_eq!(
                read(put)?.as_deref(),
                Some(expected.as_slice()),
                "{layout:?}, step {step}"
            );
            let scanned: Vec<_> = scene
                .tree()
                .range(key(reaches)..=key(put), SeqNo::MAX, None)
                .map(Guard::into_inner)
                .collect();
            assert!(
                scanned
                    .iter()
                    .any(|row| matches!(row, Err(Error::Damaged(_)))),
                "{layout:?}, step {step}: {scanned:?}"
            );
            assert!(
                scanned
                    .iter()
                    .flatten()
                    .all(|(k, _)| k.as_ref() != key(reaches)),
                "{layout:?}, step {step}: {scanned:?}"
            );
            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
    }
    Ok(())
}

/// A scan moved to a key reads from there as one opened there, over a mark, in
/// it and past it.
#[test]
fn repositioned_scan_meets_a_mark_as_a_new_one_does() -> crate::Result<()> {
    type Row = Result<Vec<u8>, ()>;
    fn row(item: crate::Result<(crate::UserKey, crate::UserValue)>) -> crate::Result<Row> {
        match item {
            Ok((key, _)) => Ok(Ok(key.to_vec())),
            Err(Error::Damaged(_)) => Ok(Err(())),
            Err(e) => Err(e),
        }
    }
    let (scene, lost) = with_a_mark(Layout::Row)?;
    let (first, last) = (*lost.first().unwrap(), *lost.last().unwrap());
    let tree = scene.tree();
    let mut moved = tree.range_seekable::<Vec<u8>, _>(.., SeqNo::MAX, None);
    for at in [0, first, first + 1, last, last + 1, first - 3, KEYS - 1, 5] {
        moved.seek_to(&key(at));
        let rows = moved
            .by_ref()
            .take(12)
            .map(|item| row(item.into_inner()))
            .collect::<crate::Result<Vec<_>>>()?;
        let expected = tree
            .range(key(at).., SeqNo::MAX, None)
            .take(12)
            .map(|item| row(item.into_inner()))
            .collect::<crate::Result<Vec<_>>>()?;
        assert_eq!(rows, expected, "from key {at}");
    }
    Ok(())
}

/// A projected scan returns batches, with no place for a lost range among
/// them: it fails when its keys and snapshot meet one, and only then.
#[cfg(feature = "columnar")]
#[test]
fn projected_scan_fails_only_over_a_mark() -> crate::Result<()> {
    use crate::table::columnar::COL_USER_KEY;

    let (scene, lost) = with_a_mark(Layout::Columnar)?;
    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("no blob files");
    };
    let rows = |from: u32, to: u32, snapshot: SeqNo| {
        let bounds = crate::UserKey::from(key(from))..crate::UserKey::from(key(to));
        let mut rows = 0;
        for batch in tree.columnar_scan(&[COL_USER_KEY][..], None, snapshot, bounds)? {
            rows += batch?.row_count;
        }
        crate::Result::Ok(rows)
    };
    let (first, last) = (*lost.first().unwrap(), *lost.last().unwrap());
    let written = |from: u32, to: u32, snapshot: SeqNo| {
        u32::try_from(
            (from..to)
                .filter(|&i| scene.truth(i, snapshot).is_some())
                .count(),
        )
        .unwrap()
    };
    let met = rows(first - 5, last + 5, SeqNo::MAX);
    assert!(matches!(met, Err(Error::Damaged(_))), "{met:?}");
    // The range starts on the last key read back before the block.
    for (from, to, snapshot) in [
        (0, first - 1, SeqNo::MAX),
        (last + 1, KEYS, SeqNo::MAX),
        (0, KEYS, SeqNo::from(KEYS) + 1),
    ] {
        assert_eq!(rows(from, to, snapshot)?, written(from, to, snapshot));
    }
    Ok(())
}

/// A compaction split between threads writes each part of a mark where its
/// keys go.
#[test]
fn parallel_parts_of_a_compaction_each_mark_their_keys() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |fs| {
            config_on(fs, layout)
                .compaction_threads(4)
                .subcompaction_min_bytes(0)
        })?;
        for i in 0..KEYS {
            scene.put(i, 150);
        }
        scene.flush()?;
        // Many tables in the last level: where the next compaction splits.
        scene.tree().major_compact(4_096, 0)?;
        assert!(scene.tree().table_count() > 4);
        for i in 0..KEYS {
            scene.put(i, 150);
        }
        scene.flush()?;
        let table = scene.table_in(0);
        let mut lost = BTreeSet::new();
        for at in (20..KEYS).step_by(40) {
            lost.extend(scene.damage_block(&table, at)?);
        }
        drop(table);
        scene.tree().major_compact(u64::MAX, 0)?;
        assert!(
            scene.tree().table_count() > 1,
            "self-check: the compaction was split"
        );
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}
