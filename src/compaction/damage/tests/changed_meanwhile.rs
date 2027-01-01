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
            TreeFile::Table(id) => {
                let lost = version.get_table(id).unwrap().find_lost_blocks()?;
                Ok(lost.is_some())
            }
            TreeFile::BlobFile(id) => {
                let lost = version.blob_files.get(id).unwrap().find_lost_frames()?;
                Ok(lost.is_some())
            }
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

/// A restore whose file a compaction rewrites without its losses while the copy
/// is read puts nothing back: the file is no longer the tree's.
#[test]
fn restore_of_a_file_a_compaction_dropped_meanwhile_fails() -> crate::Result<()> {
    for mut victim in Victim::each()? {
        let case = format!("{:?}", victim.file);
        assert!(victim.find_losses()?, "self-check: {case}");
        let recorded = Arc::new(core::sync::atomic::AtomicUsize::new(0));
        let (tree, count) = (victim.scene.tree().clone(), Arc::clone(&recorded));
        victim.scene.injector.hook_read_at(
            "copy",
            0,
            Arc::new(move || {
                let result = tree.major_compact(u64::MAX, ABOVE_ALL).unwrap();
                count.fetch_add(result.damage_recorded, core::sync::atomic::Ordering::SeqCst);
            }),
        );
        let restored = victim.scene.tree().restore_file(victim.file, &victim.copy);
        // The hook holds the tree.
        victim.scene.injector.clear();
        assert_eq!(
            recorded.load(core::sync::atomic::Ordering::SeqCst),
            1,
            "self-check: {case}"
        );
        assert!(
            matches!(restored, Err(Error::FileNotInTree(file)) if file == victim.file),
            "{case}: {restored:?}"
        );
        assert_eq!(victim.scene.tree().damaged_ranges()?.len(), 1, "{case}");
        victim.scene.reopen()?;
        assert_eq!(victim.scene.tree().damaged_ranges()?.len(), 1, "{case}");
    }
    Ok(())
}

/// Damage another search finds after a compaction started, and before it
/// reaches it, is not new when the compaction fails on it, yet the attempt did
/// not pass over it: it runs again, as over damage it found itself.
#[test]
fn damage_found_by_another_search_during_a_merge_is_passed_over() -> crate::Result<()> {
    for mut victim in Victim::each()? {
        let case = format!("{:?}", victim.file);
        let lost = match victim.file {
            // Every key the block may have held.
            TreeFile::Table(_) => {
                let table = victim.scene.table_in(0);
                let block = table.punch_offset_for(&key(100))?;
                let mut lost = BTreeSet::new();
                for i in 0..KEYS {
                    if table.punch_offset_for(&key(i))? == block {
                        lost.insert(i);
                    }
                }
                lost
            }
            TreeFile::BlobFile(_) => BTreeSet::from([102]),
        };

        let tree = Arc::new(std::sync::Mutex::new(None::<AnyTree>));
        let (file, asked) = (victim.file, Arc::clone(&tree));
        // The first row the merge hands out comes well before the damage.
        let filter = AskFilter::new(move |_| {
            let first = asked.lock().unwrap().take();
            if let Some(tree) = first {
                let version = tree.current_version();
                match file {
                    TreeFile::Table(id) => {
                        version.get_table(id).unwrap().find_lost_blocks()?;
                    }
                    TreeFile::BlobFile(id) => {
                        version.blob_files.get(id).unwrap().find_lost_frames()?;
                    }
                }
            }
            Ok(Verdict::Keep)
        });
        let scene = &mut victim.scene;
        let config = core::mem::replace(&mut scene.config, Box::new(|_| unreachable!()));
        scene.config = Box::new(move |fs| {
            config(fs).with_compaction_filter_factory(Some(Arc::new(filter.clone())))
        });
        scene.reopen()?;
        *tree.lock().unwrap() = Some(scene.tree().clone());

        let result = scene.compact_all()?;
        assert!(tree.lock().unwrap().is_none(), "self-check: {case}");
        assert_eq!(result.damage_recorded, 1, "{case}");
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// A compaction that passed over all there is to find and still failed on
/// damage, which was gone when looked for, ends with that failure: run again
/// it might meet the same without end.
#[test]
fn damage_gone_when_looked_for_ends_the_compaction() -> crate::Result<()> {
    const FLEETING: u32 = 150;

    /// What a filter damages before it reads, and puts back after.
    type Place = (Arc<dyn Fs>, crate::path::PathBuf, u64);
    let place = Arc::new(std::sync::Mutex::new(None::<Place>));
    let asked = Arc::clone(&place);
    let filter = AskFilter::new(move |item| {
        if index_of(item.key()) != FLEETING {
            return item.value().map(|_| Verdict::Keep);
        }
        let Some((fs, path, at)) = asked.lock().unwrap().take() else {
            return Ok(Verdict::Keep);
        };
        damage_at(&*fs, &path, at);
        let read = item.value().map(|_| Verdict::Keep);
        damage_at(&*fs, &path, at);
        read
    });
    let mut scene = Scene::new(move |fs| {
        Frames::Single
            .config(fs, Layout::Row)
            .with_compaction_filter_factory(Some(Arc::new(filter.clone())))
    })?;
    for i in 0..KEYS {
        scene.put(i, 200);
    }
    scene.flush()?;
    {
        let (file, frame) = frame_of(scene.tree(), FLEETING).unwrap();
        let version = scene.tree().current_version();
        let blob = version.blob_files.get(file).unwrap();
        let (start, end) = blob.frame_span(frame).unwrap();
        let at = start + (end - start) / 2;
        *place.lock().unwrap() = Some((Arc::clone(&scene.fs), blob.path().to_path_buf(), at));
    }
    let mut lost = damage_frame(&scene, 10);
    lost.extend(scene.damage_block(&scene.table_in(0), KEYS - 5)?);
    assert!(!lost.contains(&FLEETING), "self-check");

    let failed = scene.compact_all();
    assert!(place.lock().unwrap().is_none(), "self-check");
    assert!(
        failed.as_ref().is_err_and(Error::is_block_damage),
        "{failed:?}"
    );
    assert_eq!(scene.tree().damaged_ranges()?, []);

    // The value and the block.
    assert_eq!(scene.compact_all()?.damage_recorded, 2);
    scene.check(SeqNo::MAX, &lost)
}

/// A blob file put back while a search reads it is searched again: what the
/// search found is no longer in the file.
#[test]
fn search_during_which_a_blob_file_is_put_back_starts_over() -> crate::Result<()> {
    use core::sync::atomic::{AtomicU32, Ordering::SeqCst};

    let mut scene = Scene::new(|fs| Frames::Single.config(fs, Layout::Row))?;
    for i in 0..KEYS {
        scene.put(i, 200);
    }
    scene.flush()?;
    let (file, frame) = frame_of(scene.tree(), 102).unwrap();
    let blob = {
        let version = scene.tree().current_version();
        version.blob_files.get(file).unwrap().clone()
    };
    let path = blob.path().to_path_buf();
    let (start, _) = blob.frame_span(frame).unwrap();
    let intact = read_file(&*scene.fs, &path);
    damage_frame(&scene, 102);

    let reads = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&reads);
    let (searched, fs, to) = (blob.clone(), Arc::clone(&scene.fs), path.clone());
    scene.injector.hook_read_at(
        path.to_str().unwrap(),
        start,
        Arc::new(move || match seen.fetch_add(1, SeqCst) {
            // The two reads of the first search see the damage, which the
            // second one does not.
            0 => {
                searched.0.lost_frames.forget();
            }
            2 => write_file(&*fs, &to, &intact),
            _ => {}
        }),
    );
    let found = blob.find_lost_frames()?.is_some();
    // The hook holds the file.
    scene.injector.clear();
    assert!(!found && blob.lost_frames().is_none());
    assert_eq!(reads.load(SeqCst), 3);
    Ok(())
}

/// A file that failed several reads is looked through once.
#[test]
fn suspect_named_twice_is_listed_once() {
    let ledger = crate::compaction::damage::DamageLedger::default();
    for id in [1, 2, 1] {
        ledger.suspect(id);
    }
    assert_eq!(ledger.take_suspects(), [1, 2]);
    assert_eq!(ledger.take_suspects(), [] as [u64; 0]);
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
            let any = table.find_lost_blocks().unwrap().is_some();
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
