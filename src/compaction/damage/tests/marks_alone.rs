//! Tables that hold marks and no row: what stands for their rows shows in no
//! read, no merge and no copy.

use super::*;
use crate::{
    compaction::{Choice, CompactionState, CompactionStrategy, Input},
    version::Version,
};
use test_log::test;

/// Takes the tables a test names.
struct Take {
    takes: fn(&Table) -> bool,
    to: u8,
    target_size: u64,
}

impl CompactionStrategy for Take {
    fn get_name(&self) -> &'static str {
        "take"
    }

    fn choose(&self, version: &Version, _: &Config, _: &CompactionState) -> Choice {
        Choice::Merge(Input {
            table_ids: version
                .iter_tables()
                .filter(|table| (self.takes)(table))
                .map(Table::id)
                .collect(),
            dest_level: self.to,
            canonical_level: self.to,
            target_size: self.target_size,
        })
    }
}

fn every(_: &Table) -> bool {
    true
}

/// Two versions of each key in level 3, the parts of the split compaction that
/// merged them one table each. Of every key past the first part all was lost
/// when `damaged`, which leaves the other parts marks alone.
///
/// Returns the keys of the first part's end, and the lost ones.
fn split(layout: Layout, watermark: SeqNo) -> crate::Result<(Scene, u32, BTreeSet<u32>)> {
    let merge_all = |scene: &Scene, target_size| {
        let strategy = Take {
            takes: every,
            to: 3,
            target_size,
        };
        scene.tree().compact(Arc::new(strategy), watermark)
    };
    let written = || -> crate::Result<Scene> {
        let mut scene = Scene::new(move |fs| {
            config_on(fs, layout)
                .columnar_row_group_size_policy(BlockSizePolicy::all(1_024))
                .compaction_threads(4)
                .subcompaction_min_bytes(0)
        })?;
        // Each row fills a block, so a block ends with each table.
        for i in 0..KEYS {
            scene.put(i, 1_100);
        }
        scene.flush()?;
        // Where the next compaction splits.
        merge_all(&scene, 4_096)?;
        for i in 0..KEYS {
            scene.put(i, 1_100);
        }
        scene.flush()?;
        Ok(scene)
    };
    let intact = written()?;
    merge_all(&intact, u64::MAX)?;
    let ends: Vec<_> = intact
        .tree()
        .current_version()
        .iter_tables()
        .map(|table| index_of(table.metadata.key_range.max()))
        .collect();
    assert!(ends.len() > 2, "self-check: split in {ends:?}");
    let end = *ends.iter().min().unwrap();

    let scene = written()?;
    let lost: BTreeSet<u32> = (end + 1..KEYS).collect();
    for table in scene.tree().current_version().iter_tables() {
        let range = &table.metadata.key_range;
        for &i in lost.range(index_of(range.min())..=index_of(range.max())) {
            let block = table.punch_offset_for(&key(i))?;
            damage_at(&*scene.fs, &table.path, block + 100);
        }
    }
    merge_all(&scene, u64::MAX)?;
    let version = scene.tree().current_version();
    let alone = version.iter_tables().filter(|t| t.lists_damage()).count();
    assert_eq!(alone, ends.len() - 1, "self-check");
    assert_eq!(version.iter_tables().count(), ends.len(), "self-check");
    drop(version);
    Ok((scene, end, lost))
}

/// Damages the block of the one row each table of marks alone has.
fn damage_made_up_rows(scene: &Scene) {
    let version = scene.tree().current_version();
    let mut damaged = 0;
    for table in version.iter_tables().filter(|t| t.holds_marks_alone()) {
        damage_at(&*scene.fs, &table.path, 20);
        damaged += 1;
    }
    assert!(damaged > 0, "self-check");
}

/// The row is nobody's: its damage loses nothing more, to a compaction or to a
/// salvage, and a check of the tables, a query for changes and the list of what
/// was lost do not meet it.
#[test]
fn made_up_row_of_marks_alone_is_not_counted_as_written() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, end, lost) = split(layout, 0)?;
        let listed = scene.tree().damaged_ranges()?;
        for table in scene.tree().current_version().iter_tables() {
            assert_eq!(table.holds_marks_alone(), table.lists_damage());
            if table.lists_damage() {
                let (lowest, highest) = table.seqno_range().unwrap();
                assert!(lowest <= highest && highest < scene.seqno);
                assert_eq!(table.tombstone_count(), 0);
                assert!(!table.holds_entry_for_maintenance(
                    0,
                    SeqNo::MAX,
                    (core::ops::Bound::Unbounded, core::ops::Bound::Unbounded),
                    None,
                )?);
            }
        }
        let AnyTree::Standard(tree) = scene.tree() else {
            unreachable!("no blob files");
        };
        // Since the last write nothing changed.
        let window = (scene.seqno, SeqNo::MAX);
        let changed = tree.has_changed_in_range(key(end)..=key(end), window.0, window.1, |_| {
            Ok(crate::ChangeVerdict::Changed)
        })?;
        assert!(!changed);
        assert_eq!(tree.scan_since_seqno(scene.seqno)?.count(), 0);
        assert_verified(&mut scene)?;

        damage_made_up_rows(&scene);
        for table in scene.tree().current_version().iter_tables() {
            assert!(table.find_lost_blocks()?.is_none(), "{layout:?}");
        }
        scene.close();
        other_paths::remove_manifest(&scene)?;
        let report = (scene.config)(&scene.fs).repair_with_salvage(true)?;
        assert_eq!(report.unreadable, 0, "{report:?}");
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
        assert_eq!(scene.tree().damaged_ranges()?, listed);
        assert_verified(&mut scene)?;

        damage_made_up_rows(&scene);
        let result = scene.tree().major_compact(u64::MAX, 0)?;
        assert_eq!(result.damage_recorded, 0, "{layout:?}");
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// The key a mark starts at was read back and went to the part before. The
/// table of the mark does not hide it, whichever of the two lies in the higher
/// level.
#[test]
fn table_of_marks_alone_does_not_hide_the_key_its_mark_starts_at() -> crate::Result<()> {
    check_key_a_mark_starts_at(0)
}

/// As [`table_of_marks_alone_does_not_hide_the_key_its_mark_starts_at`], with
/// the seqnos zeroed.
#[test]
fn table_of_marks_alone_does_not_hide_a_zeroed_key_its_mark_starts_at() -> crate::Result<()> {
    check_key_a_mark_starts_at(ABOVE_ALL)
}

fn check_key_a_mark_starts_at(watermark: SeqNo) -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, end, lost) = split(layout, watermark)?;
        let listed = scene.tree().damaged_ranges()?;
        assert!(
            listed.iter().any(|r| index_of(r.start()) == end),
            "self-check: a mark starts at the key before it"
        );
        scene.check(SeqNo::MAX, &lost)?;

        // The rows go below the marks, then all of it into one level.
        for (takes, to) in [
            ((|t| !t.lists_damage()) as fn(&Table) -> bool, 5),
            (every, 6),
            (every, 6),
        ] {
            let strategy = Take {
                takes,
                to,
                target_size: u64::MAX,
            };
            scene.tree().compact(Arc::new(strategy), watermark)?;
            scene.check(SeqNo::MAX, &lost)?;
            scene.reopen()?;
            scene.check(SeqNo::MAX, &lost)?;
        }
    }
    Ok(())
}
