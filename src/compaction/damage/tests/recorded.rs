//! What a compaction reports: the losses its outputs record, no other, and
//! the work of every attempt it took.

use super::*;
use test_log::test;

/// A lost value whose row a range deletion takes is not in the output, so it
/// is not counted.
#[test]
fn damage_recorded_of_values_partly_deleted_counts_those_kept() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = half_dead_blobs(Frames::Packed, layout)?;
        let mut lost = damage_frame(&scene, 102);
        assert!(lost.len() > 1, "self-check: a block of several values");
        let first = lost.pop_first().unwrap();
        scene.delete_range(first, first + 1);
        scene.flush()?;

        let result = scene.compact_all()?;
        assert_eq!(result.damage_recorded, lost.len(), "{layout:?}");
        assert_eq!(scene.tree().damaged_ranges()?.len(), lost.len());
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// A lost block whose keys were all deleted since leaves nothing to record.
#[test]
fn damage_recorded_of_a_block_deleted_whole_is_zero() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = two_levels(layout)?;
        let table = scene.table_in(0);
        let lost = scene.damage_block(&table, 100)?;
        drop(table);
        // From the key before the block on, whose older versions it may hold.
        let (first, last) = (*lost.first().unwrap(), *lost.last().unwrap());
        scene.delete_range(first - 2, last + 1);
        scene.flush()?;

        assert_eq!(scene.compact_all()?.damage_recorded, 0, "{layout:?}");
        assert_eq!(scene.tree().damaged_ranges()?, []);
        scene.check(SeqNo::MAX, &no_loss())?;
    }
    Ok(())
}

/// The work of the attempt that failed on the damage was done too: the report
/// holds what every attempt read, in its estimate as well.
#[test]
fn work_of_a_compaction_run_again_past_damage_holds_every_attempt() -> crate::Result<()> {
    let compact = |known: bool| {
        let scene = two_levels(Layout::Row)?;
        let table = scene.table_in(0);
        scene.damage_block(&table, KEYS - 20)?;
        assert!(!known || table.find_lost_blocks()?.is_some(), "self-check");
        drop(table);
        let result = scene.compact_all()?;
        assert_eq!(result.damage_recorded, 1);
        crate::Result::Ok(result.work)
    };
    let (twice, once) = (compact(false)?, compact(true)?);
    assert!(
        twice.measured.read > once.measured.read,
        "{} read in two attempts, {} in one",
        twice.measured.read,
        once.measured.read
    );
    assert_eq!(twice.measured.written, once.measured.written);
    assert!(twice.estimate.contains(&twice.measured));
    assert_eq!(twice.error(), once.error(), "of the attempt that installed");
    Ok(())
}

/// The search for the damage adds up the blob links of every table of the tree.
/// Those it reads from a file, of a table the compaction does not take in, are
/// its work, and those kept from before are not.
#[test]
fn work_of_a_search_for_damage_holds_the_blob_links_it_reads() -> crate::Result<()> {
    let compact = |links_kept: bool| {
        let mut scene = Scene::new(|fs| Frames::Single.config(fs, Layout::Row))?;
        for _ in 0..3 {
            for i in 0..KEYS {
                scene.put(i, 200);
            }
            scene.flush()?;
            if scene.tree().table_count() == 1 {
                scene.pull_down(0, 3)?;
            }
        }
        scene.reopen()?;
        let beside = scene.table_in(3);
        let version = scene.tree().current_version();
        let inputs: Vec<_> = version
            .level(0)
            .unwrap()
            .iter()
            .flat_map(|r| r.iter())
            .collect();
        assert_eq!(inputs.len(), 2, "self-check: a merge of two tables");
        for table in &inputs {
            table.blob_links()?;
        }
        scene.damage_block(inputs[0], 100)?;
        if links_kept {
            assert_eq!(beside.blob_links()?.len(), 1, "self-check");
        }
        let size = beside.regions.linked_blob_files.unwrap().size();
        drop(version);
        let result = scene.pull_down(0, 2)?;
        assert_eq!(result.damage_recorded, 1);
        crate::Result::Ok((result.work.measured.read, u64::from(size)))
    };
    let ((kept, size), (read, _)) = (compact(true)?, compact(false)?);
    assert_eq!(read - kept, size, "{read} read, {kept} with the links kept");
    Ok(())
}

/// The attempt that failed reads its inputs back to find what is lost, and that
/// is work too. Told by its size: beside the attempt that installed, the run
/// read more than the inputs hold, which one attempt alone cannot.
#[test]
fn work_of_a_compaction_run_again_past_damage_holds_the_search_for_it() -> crate::Result<()> {
    let compact = |blobs: bool, known: bool| {
        // Near the end, so that the attempt fails late.
        let victim = KEYS - 2;
        let scene = if blobs {
            let scene = half_dead_blobs(Frames::Single, Layout::Row)?;
            damage_frame(&scene, victim);
            scene
        } else {
            let scene = two_levels(Layout::Row)?;
            scene.damage_block(&scene.table_in(0), victim)?;
            scene
        };
        let version = scene.tree().current_version();
        let mut inputs = 0;
        for table in version.iter_tables() {
            inputs += read_file(&*scene.fs, &table.path).len();
            if known && !blobs {
                table.find_lost_blocks()?;
            }
        }
        if blobs {
            let (file, _) = frame_of(scene.tree(), victim).expect("a separated value");
            let blob = version.blob_files.get(file).unwrap();
            inputs += read_file(&*scene.fs, blob.path()).len();
            if known {
                assert!(blob.find_lost_frames()?.is_some(), "self-check");
            }
        }
        drop(version);
        let result = scene.compact_all()?;
        assert_eq!(result.damage_recorded, 1);
        crate::Result::Ok((result.work.measured.read, inputs as u64))
    };
    for blobs in [false, true] {
        let ((unknown, inputs), (known, _)) = (compact(blobs, false)?, compact(blobs, true)?);
        assert!(
            unknown - known > inputs,
            "blobs: {blobs}, {unknown} read past unknown damage, {known} past known, of {inputs}"
        );
    }
    Ok(())
}
