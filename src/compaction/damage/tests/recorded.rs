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
