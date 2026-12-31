//! What is known to be lost changing beside a compaction: a file put back, or
//! damage another one found.

use super::*;
use crate::TreeFile;
use test_log::test;

/// A tree with a file to damage, one per kind.
struct Victim {
    scene: Scene,
    file: TreeFile,
    path: crate::path::PathBuf,
    copy: crate::path::PathBuf,
}

impl Victim {
    /// Each kind of file, copied while it was intact and damaged since.
    fn each() -> crate::Result<[Self; 2]> {
        let copy = std::path::absolute("/copy").unwrap();

        let scene = two_levels(Layout::Row)?;
        let table = scene.table_in(0);
        let path = (*table.path).clone();
        write_file(&*scene.fs, &copy, &read_file(&*scene.fs, &path));
        scene.damage_block(&table, 100)?;
        let table = Self {
            file: TreeFile::Table(table.id()),
            scene,
            path,
            copy: copy.clone(),
        };

        let scene = half_dead_blobs(Frames::Single, Layout::Row)?;
        // Of the half still in the first file.
        let (id, _) = frame_of(scene.tree(), 102).unwrap();
        let version = scene.tree().current_version();
        let path = version.blob_files.get(id).unwrap().path().to_path_buf();
        drop(version);
        write_file(&*scene.fs, &copy, &read_file(&*scene.fs, &path));
        damage_frame(&scene, 102);
        let blob = Self {
            file: TreeFile::BlobFile(id),
            scene,
            path,
            copy,
        };
        Ok([table, blob])
    }

    /// Has the file looked through for what is lost in it, as a compaction
    /// that failed on it does.
    fn find_losses(&self) -> crate::Result<bool> {
        let version = self.scene.tree().current_version();
        match self.file {
            TreeFile::Table(id) => version.get_table(id).unwrap().find_lost_blocks(),
            TreeFile::BlobFile(id) => version.blob_files.get(id).unwrap().find_lost_frames(),
        }
    }
}

/// Losses found in a file go when the file is put back, by a copy or from
/// outside: the next compaction reads its values and records none.
#[test]
fn file_put_back_after_its_losses_were_found_is_compacted_whole() -> crate::Result<()> {
    for from_outside in [false, true] {
        for mut victim in Victim::each()? {
            let case = format!("{:?}, from outside: {from_outside}", victim.file);
            assert!(victim.find_losses()?, "self-check: {case}");
            if from_outside {
                let intact = read_file(&*victim.scene.fs, &victim.copy);
                write_file(&*victim.scene.fs, &victim.path, &intact);
            }
            let tree = victim.scene.tree();
            let replaced = tree.restore_file(victim.file, &victim.copy)?;
            assert_eq!(replaced, !from_outside, "{case}");

            let scene = &mut victim.scene;
            assert_eq!(scene.compact_all()?.damage_recorded, 0, "{case}");
            assert_eq!(scene.tree().damaged_ranges()?, [], "{case}");
            scene.check(SeqNo::MAX, &no_loss())?;
            scene.reopen()?;
            scene.check(SeqNo::MAX, &no_loss())?;
        }
    }
    Ok(())
}

/// A file put back while a compaction that passed over its losses is about to
/// install has its values kept: the compaction installs nothing, and the next
/// one merges the whole file.
#[test]
fn file_put_back_before_the_install_that_records_its_losses_keeps_its_values() -> crate::Result<()>
{
    for mut victim in Victim::each()? {
        let case = format!("{:?}", victim.file);
        let restored = Arc::new(core::sync::atomic::AtomicBool::new(false));
        let (tree, done) = (victim.scene.tree().clone(), Arc::clone(&restored));
        let (file, copy) = (victim.file, victim.copy.clone());
        victim
            .scene
            .tree()
            .tree_config()
            .arm_before_output_install(move || {
                let replaced = tree.restore_file(file, &copy).unwrap();
                done.store(replaced, core::sync::atomic::Ordering::SeqCst);
            });

        let scene = &mut victim.scene;
        let result = scene.compact_all()?;
        assert!(
            restored.load(core::sync::atomic::Ordering::SeqCst),
            "self-check: {case}"
        );
        assert_eq!(result.damage_recorded, 0, "{case}");
        assert_eq!(scene.tree().damaged_ranges()?, [], "{case}");
        scene.check(SeqNo::MAX, &no_loss())?;

        assert_eq!(scene.compact_all()?.damage_recorded, 0, "{case}");
        scene.check(SeqNo::MAX, &no_loss())?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &no_loss())?;
    }
    Ok(())
}

/// Blocks another search finds lost once a compaction has read them are not
/// lost to its output: the blob values their rows point at stay referenced.
#[test]
fn losses_found_after_an_input_was_read_are_not_charged_to_its_output() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| Frames::Single.config(fs, Layout::Row))?;
    for i in 0..KEYS {
        scene.put(i, 200);
    }
    scene.flush()?;
    let table = scene.table_in(0);
    let mut blocks = BTreeSet::new();
    for i in 0..KEYS {
        blocks.insert(table.punch_offset_for(&key(i))?);
    }
    let found = Arc::new(core::sync::atomic::AtomicBool::new(false));
    let (fs, done) = (Arc::clone(&scene.fs), Arc::clone(&found));
    scene
        .tree()
        .tree_config()
        .arm_before_output_install(move || {
            for &block in &blocks {
                damage_at(&*fs, &table.path, block + 40);
            }
            let any = table.find_lost_blocks().unwrap();
            done.store(any, core::sync::atomic::Ordering::SeqCst);
        });

    assert_eq!(scene.compact_all()?.damage_recorded, 0);
    assert!(
        found.load(core::sync::atomic::Ordering::SeqCst),
        "self-check: the blocks were found lost"
    );
    let version = scene.tree().current_version();
    assert!(
        version.gc_stats().is_empty(),
        "no value lost its row: {:?}",
        version.gc_stats()
    );
    drop(version);
    scene.check(SeqNo::MAX, &no_loss())?;
    scene.compact_all()?;
    scene.check(SeqNo::MAX, &no_loss())?;
    scene.reopen()?;
    scene.check(SeqNo::MAX, &no_loss())
}
