//! Marks met outside a plain read or compaction: repair, checkpoints, salvage,
//! merges, repositioned and projected scans, compactions in parallel.

use super::*;
use crate::{
    resumable::Step,
    version::recovery::{log_id_of, snapshot_id_of},
};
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

#[derive(Clone)]
pub(super) struct Concat;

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
            let rows: Vec<_> = scanned
                .iter()
                .flatten()
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect();
            assert_eq!(
                rows,
                [(key(put), expected.clone())],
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

/// A point read under a mark looks its key up once: the version found is what
/// is held against the lost one, and what answers. A merge looks its newest
/// operand up, then reads the chain, once as well.
#[test]
fn point_read_over_a_mark_reads_the_block_of_its_key_once() -> crate::Result<()> {
    use core::sync::atomic::{AtomicU32, Ordering};

    let (mut scene, lost) = with_a_mark_and(Concat)?;
    let mut keys = lost.iter().copied();
    let mut next = || keys.next().unwrap();
    let (put, deleted, merged) = (next(), next(), next());
    scene.put(put, 80);
    scene.delete(deleted);
    scene.put(merged, 80);
    let mut chain = scene.truth(merged, SeqNo::MAX).unwrap().clone();
    chain.extend_from_slice(b"+");
    scene.tree().merge(key(merged), b"+", scene.seqno);
    scene.flush()?;

    let table = scene.table_in(0);
    let block = table.punch_offset_for(&key(put))?;
    assert_eq!(table.punch_offset_for(&key(merged))?, block, "self-check");
    let reads = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&reads);
    scene.injector.hook_read_at(
        table.path.file_name().unwrap().to_str().unwrap(),
        block,
        Arc::new(move || {
            seen.fetch_add(1, Ordering::SeqCst);
        }),
    );
    let tree = scene.tree();
    let all = SeqNo::MAX;
    for (i, expected, lookups) in [
        (put, scene.truth(put, all).cloned(), 1),
        (deleted, None, 1),
        (merged, Some(chain), 2),
    ] {
        reads.store(0, Ordering::SeqCst);
        assert_eq!(tree.get(key(i), all)?.as_deref(), expected.as_deref());
        assert_eq!(reads.swap(0, Ordering::SeqCst), lookups, "get of {i}");
        let pinned = tree.get_pinned(key(i), all)?;
        assert_eq!(pinned.as_ref().map(AsRef::as_ref), expected.as_deref());
        assert_eq!(
            reads.swap(0, Ordering::SeqCst),
            lookups,
            "get_pinned of {i}"
        );
        assert_eq!(tree.contains_key(key(i), all)?, expected.is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 1, "contains_key of {i}");
    }
    Ok(())
}

/// The scene of [`with_a_mark`] read with `operator`.
fn with_a_mark_and(
    operator: impl crate::MergeOperator + Clone,
) -> crate::Result<(Scene, BTreeSet<u32>)> {
    let (mut scene, lost) = with_a_mark(Layout::Row)?;
    scene.config = Box::new(move |fs| {
        config_on(fs, Layout::Row).with_merge_operator(Some(Arc::new(operator.clone())))
    });
    scene.reopen()?;
    Ok((scene, lost))
}

/// What a forward and a backward scan and a repositioned one of the key `i`
/// alone return.
fn scans_of(
    scene: &Scene,
    i: u32,
    overlay: Option<&(Arc<crate::Memtable>, SeqNo)>,
) -> Vec<Vec<crate::Result<Vec<u8>>>> {
    fn value(item: impl Guard) -> crate::Result<Vec<u8>> {
        item.into_inner().map(|(_, value)| value.to_vec())
    }
    let tree = scene.tree();
    let one = || key(i)..=key(i);
    let mut moved = tree.range_seekable(one(), SeqNo::MAX, overlay.cloned());
    moved.seek_to(&key(i));
    vec![
        tree.range(one(), SeqNo::MAX, overlay.cloned())
            .map(value)
            .collect(),
        tree.range(one(), SeqNo::MAX, overlay.cloned())
            .rev()
            .map(value)
            .collect(),
        moved.map(value).collect(),
    ]
}

/// An operand over a put of the same seqno in an older source merges onto it:
/// both are newer than what was lost.
#[test]
fn merge_onto_a_base_of_the_same_seqno_reads_over_a_mark() -> crate::Result<()> {
    let (mut scene, lost) = with_a_mark_and(Concat)?;
    let i = *lost.first().unwrap();
    let seqno = scene.seqno;
    scene.put(i, 10);
    scene.flush()?;
    scene.tree().merge(key(i), b"+", seqno);
    let mut expected = scene.truth(i, SeqNo::MAX).unwrap().clone();
    expected.extend_from_slice(b"+");

    assert_eq!(
        scene.tree().get(key(i), SeqNo::MAX)?.as_deref(),
        Some(expected.as_slice())
    );
    for scan in scans_of(&scene, i, None) {
        assert!(
            matches!(&scan[..], [Ok(value)] if *value == expected),
            "{scan:?}"
        );
    }
    Ok(())
}

/// The base an operand of the same seqno merges onto lies under it in one
/// table, in the block after: lost with that block, the operand read back
/// before it does not answer for the key.
#[test]
fn base_of_the_same_seqno_lost_behind_its_operand_fails_the_key() -> crate::Result<()> {
    const MERGED: u32 = 100;
    let mut scene = Scene::new(|fs| {
        // The lost block's own seqnos are recorded: none is below the base's.
        let runtime = crate::runtime_config::RuntimeConfig {
            seqno_in_index: true,
            ..Default::default()
        };
        config_on(fs, Layout::Row)
            .with_runtime_config(runtime)
            .with_merge_operator(Some(Arc::new(Concat)))
    })?;
    let mut base = 0;
    for i in 0..KEYS {
        if i == MERGED {
            base = scene.seqno;
        }
        scene.put(i, 150);
    }
    scene.flush()?;
    // Larger than a block, so it ends its own.
    scene.tree().merge(key(MERGED), [b'+'; 1_200], base);
    scene.flush()?;
    scene.pull_down(0, 2)?;

    let table = scene.table_in(2);
    let blocks: Vec<_> = table
        .untraced_index_walk()
        .map(|keyed| keyed.map(|keyed| (*keyed.as_ref(), index_of(keyed.end_key()))))
        .collect::<crate::Result<_>>()?;
    let operand = blocks.iter().position(|&(_, end)| end == MERGED).unwrap();
    let (block, end) = blocks[operand + 1];
    assert!(end > MERGED, "self-check: the base lies in the next block");
    damage_at(&*scene.fs, &table.path, block.offset().0 + 100);
    drop(table);

    scene.pull_down(2, 3)?;
    let lost = (MERGED..=end).collect();
    for _ in 0..2 {
        scene.check(SeqNo::MAX, &lost)?;
        scene.compact_all()?;
        scene.reopen()?;
    }
    scene.check(SeqNo::MAX, &lost)
}

/// A base in an overlay above the overlay's own cutoff is not one the scan
/// sees: what the tree's operand merges onto is still lost.
#[test]
fn overlay_base_above_its_cutoff_does_not_end_a_merge_over_a_mark() -> crate::Result<()> {
    let (scene, lost) = with_a_mark_and(Concat)?;
    let i = *lost.first().unwrap();
    let overlay = Arc::new(crate::Memtable::new(
        999,
        crate::comparator::default_comparator(),
    ));
    overlay.insert(crate::InternalValue::from_components(
        key(i),
        b"unseen",
        scene.seqno,
        crate::ValueType::Value,
    ));
    scene.tree().merge(key(i), b"+", scene.seqno + 1);

    for scan in scans_of(&scene, i, Some(&(Arc::clone(&overlay), scene.seqno))) {
        assert!(matches!(&scan[..], [Err(Error::Damaged(_))]), "{scan:?}");
    }
    // Seen, it is what the operand merges onto.
    for scan in scans_of(&scene, i, Some(&(overlay, scene.seqno + 1))) {
        assert!(
            matches!(&scan[..], [Ok(value)] if value == b"unseen+"),
            "{scan:?}"
        );
    }
    Ok(())
}

/// A deletion of the range in an overlay ends a read over a mark, once the
/// overlay's cutoff shows it.
#[test]
fn overlay_deletion_over_a_mark_leaves_nothing_lost() -> crate::Result<()> {
    let (scene, lost) = with_a_mark_and(Concat)?;
    let i = *lost.first().unwrap();
    let overlay = Arc::new(crate::Memtable::new(
        999,
        crate::comparator::default_comparator(),
    ));
    let _ = overlay.insert_range_tombstone(key(i).into(), key(i + 1).into(), scene.seqno);
    for scan in scans_of(&scene, i, Some(&(Arc::clone(&overlay), scene.seqno))) {
        assert!(matches!(&scan[..], [Err(Error::Damaged(_))]), "{scan:?}");
    }
    for scan in scans_of(&scene, i, Some(&(overlay, scene.seqno + 1))) {
        assert!(scan.is_empty(), "{scan:?}");
    }
    Ok(())
}

/// A key of a batch whose operands lie over a mark is merged down to its base,
/// and fails when that is the lost version.
#[test]
fn batch_merges_over_a_mark_as_a_single_read_does() -> crate::Result<()> {
    let (mut scene, lost) = with_a_mark_and(Concat)?;
    let (reaches, put) = (*lost.first().unwrap(), *lost.last().unwrap());
    scene.put(put, 10);
    for i in [reaches, put] {
        scene.tree().merge(key(i), b"+", scene.seqno);
    }
    let mut merged = scene.truth(put, SeqNo::MAX).unwrap().clone();
    merged.extend_from_slice(b"+");
    let intact = scene.truth(1, SeqNo::MAX).unwrap();
    for flushed in [false, true] {
        if flushed {
            scene.flush()?;
        }
        let batch = |i: u32| scene.tree().multi_get([key(1), key(i)], SeqNo::MAX);
        let values = batch(put)?;
        assert_eq!(
            values.iter().map(Option::as_deref).collect::<Vec<_>>(),
            [Some(intact.as_slice()), Some(merged.as_slice())]
        );
        assert_damaged_at(reaches, &batch(reaches));
    }
    Ok(())
}

/// Resumes a multi-get until it is done, running all it asks for.
fn run_to_end(mut step: Step) -> crate::Result<Vec<Option<crate::UserValue>>> {
    loop {
        let mut read = match step {
            Step::Done(values) => return values,
            Step::Pending(read) => read,
        };
        for job in read.take_jobs() {
            let outcome = job.run();
            read.complete_job(outcome);
        }
        for mut block in read.take_reads() {
            let result = block.buf.read_from(block.file.as_ref(), block.offset);
            read.complete_read(block.tag, result, block.buf);
        }
        step = read.resume();
    }
}

/// A suspended multi-get merges the operands over a mark down to their base,
/// and fails when that is the lost version.
#[test]
fn suspended_multi_get_merges_over_a_mark_as_a_single_read_does() -> crate::Result<()> {
    let (mut scene, lost) = with_a_mark_and(Concat)?;
    let (reaches, put) = (*lost.first().unwrap(), *lost.last().unwrap());
    scene.put(put, 10);
    scene.flush()?;
    for i in [reaches, put] {
        scene.tree().merge(key(i), b"+", scene.seqno);
    }
    scene.flush()?;
    let mut merged = scene.truth(put, SeqNo::MAX).unwrap().clone();
    merged.extend_from_slice(b"+");
    let read =
        |asked: [u32; 2]| run_to_end(scene.tree().start_multi_get(asked.map(key), SeqNo::MAX)?);
    let values = read([1, put])?;
    assert_eq!(
        values.iter().map(Option::as_deref).collect::<Vec<_>>(),
        [
            scene.truth(1, SeqNo::MAX).map(Vec::as_slice),
            Some(merged.as_slice())
        ]
    );
    assert_damaged_at(reaches, &read([1, reaches]));
    Ok(())
}

/// A read the environment refuses while a scan is over a mark is the scan's
/// failure as it is: the scan neither takes it for damage nor leaves the row
/// out in silence.
#[test]
fn scan_over_a_mark_passes_a_refused_read_on() -> crate::Result<()> {
    let (scene, lost) = with_a_mark_and(Concat)?;
    let (first, last) = (*lost.first().unwrap(), *lost.last().unwrap());
    // Newer than what was lost of their keys, one of them a merge.
    scene.tree().insert(key(last), b"new", scene.seqno);
    scene.tree().merge(key(last), b"+", scene.seqno + 1);
    scene.tree().merge(key(first), b"+", scene.seqno + 1);
    scene.flush()?;
    let scan = |backward: bool| -> Vec<Result<Vec<u8>, Error>> {
        let items = scene.tree().range(key(first)..=key(last), SeqNo::MAX, None);
        let row = |item: crate::IterGuardImpl| item.into_inner().map(|(key, _)| key.to_vec());
        if backward {
            items.rev().map(row).collect()
        } else {
            items.map(row).collect()
        }
    };
    for backward in [false, true] {
        let rows = |scan: &[Result<Vec<u8>, Error>]| -> Vec<Vec<u8>> {
            scan.iter().flatten().cloned().collect()
        };
        let whole = scan(backward);
        assert_eq!(rows(&whole), [key(last)], "{whole:?}");
        let mut refused = 0;
        for skip in 0.. {
            scene.injector.arm(
                FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
                    .skip(skip)
                    .once(),
            );
            let met = scan(backward);
            let hit = scene.injector.exhausted_rules() > 0;
            scene.injector.clear();
            if !hit {
                break;
            }
            if met.iter().any(
                |row| matches!(row, Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied),
            ) {
                refused += 1;
            } else {
                // A read with another way to its bytes goes on without them.
                assert_eq!(
                    format!("{met:?}"),
                    format!("{whole:?}"),
                    "backward: {backward}, read {skip}"
                );
            }
        }
        assert!(refused > 2, "self-check: {refused} refused reads");
    }
    Ok(())
}

/// A suspended multi-get over a mark answers from the versions it started
/// with: a write landing below its ceiling meanwhile neither replaces a newer
/// value than the lost one nor stands in for it. A key asked twice is answered
/// twice.
#[test]
fn suspended_multi_get_over_a_mark_does_not_see_a_later_write() -> crate::Result<()> {
    let (mut scene, lost) = with_a_mark(Layout::Row)?;
    let (rewritten, still_lost) = (*lost.first().unwrap(), *lost.last().unwrap());
    let seqno = scene.seqno;
    scene.put(rewritten, 10);
    // Leaves seqnos below the read's ceiling for the late writes.
    scene.seqno += 10;
    scene.put(KEYS - 1, 10);
    scene.flush()?;
    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("a standard tree");
    };
    let read = |asked: &[u32]| {
        let step = tree.start_multi_get(asked.iter().map(|&i| key(i)), SeqNo::MAX)?;
        assert!(matches!(step, Step::Pending(_)), "the read is suspended");
        for &i in asked {
            tree.insert(key(i), b"late", seqno + 1);
        }
        run_to_end(step)
    };

    let expected = scene.truth(rewritten, SeqNo::MAX).unwrap().as_slice();
    let values = read(&[rewritten, rewritten])?;
    assert_eq!(
        values.iter().map(Option::as_deref).collect::<Vec<_>>(),
        [Some(expected); 2]
    );
    assert_damaged_at(still_lost, &read(&[still_lost]));
    Ok(())
}

/// Refuses a base it did not write, as an operator over typed values does.
#[derive(Clone)]
struct OntoNothing;

impl crate::MergeOperator for OntoNothing {
    fn merge(
        &self,
        key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<crate::UserValue> {
        match base {
            Some(_) => Err(Error::MergeOperator),
            None => Concat.merge(key, base, operands),
        }
    }
}

/// An operator is not asked to merge onto what lies below a lost version: the
/// read fails as damaged, not with the operator's refusal of the wrong base.
#[test]
fn operator_is_not_asked_to_merge_past_a_mark() -> crate::Result<()> {
    let (scene, lost) = with_a_mark_and(OntoNothing)?;
    let i = *lost.first().unwrap();
    scene.tree().merge(key(i), b"+", scene.seqno);
    assert_damaged_at(i, &scene.tree().get(key(i), SeqNo::MAX));
    for scan in scans_of(&scene, i, None) {
        assert!(matches!(&scan[..], [Err(Error::Damaged(_))]), "{scan:?}");
    }

    // Where nothing was lost the refusal is the scan's.
    let intact = (lost.last().unwrap() + 2..KEYS)
        .find(|&i| scene.truth(i, SeqNo::MAX).is_some())
        .unwrap();
    scene.tree().merge(key(intact), b"+", scene.seqno + 1);
    for scan in scans_of(&scene, intact, None) {
        assert!(matches!(&scan[..], [Err(Error::MergeOperator)]), "{scan:?}");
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
