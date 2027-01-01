//! Tight-space passes over inputs damaged past the cut: the damage is punched
//! out with the part a slice took over, and marked by the slice that gets
//! there.

use super::*;
use crate::{TreeFile, fs::CrashFs};
use test_log::test;

const VALUE_LEN: usize = 600;

/// Where the damage lies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Table,
    BlobFile,
}

const TARGETS: [Target; 2] = [Target::Table, Target::BlobFile];

fn config(fs: &Arc<dyn Fs>, target: Target) -> Config {
    let config = config_on(fs, Layout::Row);
    match target {
        Target::Table => config,
        Target::BlobFile => config.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(64)
                .age_cutoff(1.0)
                .staleness_threshold(0.1),
        )),
    }
}

pub(super) fn make_space_tight(tree: &AnyTree) -> crate::Result<()> {
    leave_room(tree, 4)
}

/// Leaves room for one part in `parts` of what the tree takes.
fn leave_room(tree: &AnyTree, parts: u64) -> crate::Result<()> {
    let used = tree.storage_stats()?.used_bytes;
    let limit = |c: &mut crate::runtime_config::RuntimeConfig| {
        c.storage_admission_check = true;
        c.storage_limit_bytes = Some(used + used / parts);
        c.tight_space_compaction = true;
    };
    match tree {
        AnyTree::Standard(tree) => tree.update_runtime_config(limit),
        AnyTree::Blob(tree) => tree.update_runtime_config(limit),
    }
}

/// The tree [`damaged_and_short_of_space`] damages, as a power loss after its
/// close leaves it.
fn overlapping_versions(target: Target) -> crate::Result<Base> {
    let crash = CrashFs::new(MemFs::new());
    let fault = FaultFs::new(crash.clone());
    let injector = fault.injector();
    let mut scene = Scene::on(Arc::new(fault), injector, move |fs| config(fs, target))?;
    for i in 0..KEYS {
        scene.put(i, VALUE_LEN);
    }
    scene.flush()?;
    for i in (0..KEYS).step_by(2) {
        scene.put(i, VALUE_LEN);
    }
    scene.flush()?;
    if target == Target::BlobFile {
        scene.compact_all()?;
    }
    // The close names the flushed tables in the manifest: one it does not name
    // is taken back after a crash only while it reads whole.
    let base = Base::of(scene);
    crash.crash();
    Ok(base)
}

/// The copy of `base` on `fs`, whose next major compaction runs in slices, over damage
/// near the end of its keys. Returns the keys whose latest value is lost, and
/// the damaged file.
fn damaged_and_short_of_space(
    base: &Base,
    fs: Arc<dyn Fs>,
    injector: Arc<FaultInjector>,
    target: Target,
) -> crate::Result<(Scene, BTreeSet<u32>, TreeFile)> {
    let scene = base.scene_on(fs, injector, move |fs| config(fs, target))?;
    make_space_tight(scene.tree())?;

    let (lost, file) = match target {
        Target::Table => {
            let version = scene.tree().current_version();
            // The newer table: what lies under its lost rows is older.
            let table = version
                .iter_tables()
                .max_by_key(|table| table.id())
                .unwrap()
                .clone();
            let lost = scene.damage_block(&table, KEYS - 20)?;
            (lost, TreeFile::Table(table.id()))
        }
        Target::BlobFile => {
            // An odd key's value lies in a file the pass relocates.
            let i = KEYS - 21;
            let (file, _) = frame_of(scene.tree(), i).unwrap();
            (damage_frame(&scene, i), TreeFile::BlobFile(file))
        }
    };
    Ok((scene, lost, file))
}

fn on_faulty_memory(target: Target) -> crate::Result<(Scene, BTreeSet<u32>, TreeFile)> {
    let base = overlapping_versions(target)?;
    let fault = FaultFs::new(base.disk()?);
    let injector = fault.injector();
    damaged_and_short_of_space(&base, Arc::new(fault), injector, target)
}

/// Whether the version of `i` a read is to return is known to be lost: a block
/// may have held any key of its range, and held the even ones.
fn wrote_lost(i: u32, target: Target) -> bool {
    target == Target::BlobFile || i % 2 == 0
}

/// How many losses are recorded: a block of a table is one range, a frame of a
/// blob file one a value.
fn marks_of(lost: &BTreeSet<u32>, target: Target) -> usize {
    match target {
        Target::Table => 1,
        Target::BlobFile => lost.len(),
    }
}

/// Every key outside `lost` reads its latest value, and one whose latest value
/// was lost reads no older one. The damage may not be marked yet: until it is,
/// a value of a packed block whose own record checks still reads.
fn assert_lost_alone_fails(scene: &Scene, lost: &BTreeSet<u32>, target: Target, case: &str) {
    let mut failed = 0;
    for i in 0..KEYS {
        let read = match scene.tree().get(key(i), SeqNo::MAX) {
            Err(_) if lost.contains(&i) => {
                failed += 1;
                continue;
            }
            read => read.unwrap(),
        };
        assert!(
            !(target == Target::Table && lost.contains(&i) && wrote_lost(i, target)),
            "{case}: lost key {i} reads {read:?}"
        );
        let version = scene.written[&i]
            .iter()
            .position(|(_, value)| value.as_deref() == read.as_deref());
        assert_eq!(
            version,
            Some(scene.written[&i].len() - 1),
            "{case}: the version key {i} reads"
        );
    }
    assert!(failed > 0, "{case}: no read met the damage");
}

/// The pass runs to its end, where the same damage refuses it with the option
/// off, and marks what was lost.
#[test]
fn tight_pass_over_damage_past_the_cut_completes_and_marks_it() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, lost, _) = on_faulty_memory(target)?;
        let result = scene.compact_all()?;
        assert!(
            scene.injector.punches_for("").len() > 2,
            "self-check: the pass runs in slices ({target:?})"
        );
        assert_eq!(
            result.damage_recorded,
            marks_of(&lost, target),
            "{target:?}"
        );
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
        assert_eq!(
            scene.tree().damaged_ranges()?.len(),
            marks_of(&lost, target)
        );
    }
    Ok(())
}

/// A file whose last frame is lost too is taken over whole: nothing past the
/// last frame read keeps it in the tree.
#[test]
fn tight_pass_over_a_lost_last_frame_lets_go_of_the_file() -> crate::Result<()> {
    let (mut scene, mut lost, _) = on_faulty_memory(Target::BlobFile)?;
    let (last, _) = frame_of(scene.tree(), KEYS - 1).unwrap();
    lost.extend(damage_frame(&scene, KEYS - 1));

    let result = scene.compact_all()?;
    assert_eq!(result.damage_recorded, lost.len());
    let version = scene.tree().current_version();
    assert!(version.blob_files.get(last).is_none(), "blob file {last}");
    drop(version);
    scene.check(SeqNo::MAX, &lost)?;
    scene.reopen()?;
    scene.check(SeqNo::MAX, &lost)
}

/// Between the slice that cuts a damaged file and the one that reaches the
/// damage, a read of it fails as of data punched out, a copy cannot put the
/// file back, on the open tree or the closed one, and the tree opens.
#[test]
fn damage_punched_by_a_slice_reads_as_excised_until_it_is_marked() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, lost, file) = on_faulty_memory(target)?;
        let path = match file {
            TreeFile::Table(id) => {
                let version = scene.tree().current_version();
                (*version.get_table(id).unwrap().path).clone()
            }
            TreeFile::BlobFile(id) => {
                let version = scene.tree().current_version();
                version.blob_files.get(id).unwrap().path().to_path_buf()
            }
        };
        let copy = std::path::absolute("/copy").unwrap();
        write_file(&*scene.fs, &copy, &read_file(&*scene.fs, &path));

        scene
            .tree()
            .tree_config()
            .fail_tight_after_first_slice
            .store(true, core::sync::atomic::Ordering::SeqCst);
        assert!(scene.compact_all().is_err(), "the pass stops");
        assert!(!scene.injector.punches_for("").is_empty(), "{target:?}");

        for reopened in [false, true] {
            for &i in lost.iter().filter(|&&i| wrote_lost(i, target)) {
                let read = scene.tree().get(key(i), SeqNo::MAX);
                assert!(
                    matches!(read, Err(Error::Excised { .. })),
                    "{target:?}, reopened: {reopened}: {read:?}"
                );
            }
            assert_lost_alone_fails(&scene, &lost, target, "cut");
            let restored = scene.tree().restore_file(file, &copy);
            assert!(
                matches!(restored, Err(Error::Excised { .. })),
                "{target:?}, reopened: {reopened}: {restored:?}"
            );
            // The digest of what is left is the one the version records.
            assert_verified_digests(&scene)?;
            scene.reopen()?;
        }
        scene.tree = None;
        let restored = (scene.config)(&scene.fs).restore_file(file, &copy);
        assert!(
            matches!(restored, Err(Error::Excised { .. })),
            "{target:?}, closed: {restored:?}"
        );
        scene.reopen()?;

        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
        assert_eq!(
            scene.tree().damaged_ranges()?.len(),
            marks_of(&lost, target),
            "{target:?}"
        );
    }
    Ok(())
}

/// An input whose rows end before a slice does is gone with that slice, though
/// it lists keys past the cut as lost: they stay marked, and the older versions
/// under them never read.
#[test]
fn slice_that_consumes_an_input_keeps_what_it_lost_past_the_cut() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| config(fs, Target::Table))?;
    for i in 0..KEYS {
        scene.put(i, VALUE_LEN);
    }
    scene.flush()?;
    scene.pull_down(0, 6)?;
    for i in (0..KEYS).step_by(2) {
        scene.put(i, VALUE_LEN);
    }
    scene.flush()?;

    // Everything but its first rows.
    let table = scene.table_in(0);
    let mut lost = BTreeSet::new();
    let mut at = 20;
    while at < KEYS - 1 {
        let block = scene.damage_block(&table, at)?;
        at = block.last().unwrap() + 1;
        lost.extend(block);
    }
    // Past the table's last key, which is even.
    lost.remove(&(KEYS - 1));
    drop(table);
    scene.pull_down(0, 3)?;
    scene.check(SeqNo::MAX, &lost)?;

    make_space_tight(scene.tree())?;
    scene
        .tree()
        .tree_config()
        .fail_tight_after_first_slice
        .store(true, core::sync::atomic::Ordering::SeqCst);
    assert!(scene.compact_all().is_err(), "the pass stops");
    let version = scene.tree().current_version();
    assert!(
        version.level(3).unwrap().is_empty() && !version.level(6).unwrap().is_empty(),
        "self-check: the slice consumed the marked input alone"
    );
    assert!(
        version
            .iter_tables()
            .any(|table| table.restrict_lower_bound().is_some()),
        "self-check: the slice ended before the keys did"
    );
    drop(version);

    scene.check(SeqNo::MAX, &lost)?;
    scene.reopen()?;
    scene.check(SeqNo::MAX, &lost)?;
    scene.compact_all()?;
    scene.check(SeqNo::MAX, &lost)?;
    assert_eq!(scene.tree().damaged_ranges()?.len(), 1);
    Ok(())
}

/// A slice reads rows past its end that the next one writes: a lost value among
/// them is counted once.
#[test]
fn damage_recorded_of_a_pass_in_slices_counts_each_value_once() -> crate::Result<()> {
    const DELETED: u32 = 60;
    let mut scene = Scene::new(|fs| {
        let config = config(fs, Target::BlobFile);
        let options = config.kv_separation_opts.clone().unwrap();
        // One value a frame.
        config.with_kv_separation(Some(options.block_size(0)))
    })?;
    // Two files with garbage to reclaim, one holding the older and the other
    // the newer version of every key left. The older one is read below the
    // watermark, so both stay.
    let mut watermark = 0;
    for _ in 0..2 {
        for i in 0..DELETED {
            scene.put(i, VALUE_LEN);
        }
        scene.delete_range(0, DELETED);
        watermark = scene.seqno;
        for i in DELETED..KEYS {
            scene.put(i, VALUE_LEN);
        }
        scene.flush()?;
    }
    scene.tree().major_compact(u64::MAX, watermark)?;
    scene.reopen()?;
    make_space_tight(scene.tree())?;

    // The older version of each key: a slice ends within a key whose newer one
    // no longer fits, with the lost one behind it.
    let lost: BTreeSet<u32> = (DELETED..KEYS).collect();
    let version = scene.tree().current_version();
    for &i in &lost {
        let entry = scene.tree().get_internal_entry(&key(i), watermark)?;
        let handle = BlobIndirection::decode_slice(&entry.unwrap().value)?.vhandle;
        let blob = version.blob_files.get(handle.blob_file_id).unwrap();
        let (start, end) = blob.frame_span(handle.frame).unwrap();
        damage_at(&*scene.fs, blob.path(), start + (end - start) / 2);
    }
    drop(version);

    let result = scene.tree().major_compact(u64::MAX, watermark)?;
    assert!(result.tables_out > 1, "self-check: several slices");
    assert_eq!(result.damage_recorded, lost.len());
    scene.check(SeqNo::MAX, &no_loss())?;
    scene.check(watermark, &lost)
}

/// Slices over damage keep what a deletion of a range hides hidden, on either
/// side of the damage, and mark the damage alone.
#[test]
fn tight_pass_over_damage_keeps_a_deleted_range_deleted() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, lost, _) = on_faulty_memory(target)?;
        assert!(lost.first().unwrap() > &200, "self-check: {lost:?}");
        scene.delete_range(40, 200);
        // Not known to be old enough to be dropped with what it hides.
        let watermark = scene.seqno - 1;
        scene.flush()?;
        make_space_tight(scene.tree())?;
        let result = scene.tree().major_compact(u64::MAX, watermark)?;
        assert!(
            scene.injector.punches_for("").len() > 2,
            "self-check: the pass runs in slices ({target:?})"
        );
        assert_eq!(
            result.damage_recorded,
            marks_of(&lost, target),
            "{target:?}"
        );
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// A file put back while a slice passes over what was lost in it has its values
/// kept: the slice installs nothing, and the next pass reads the whole file.
#[test]
fn file_put_back_during_a_slice_that_passes_over_its_losses_keeps_its_values() -> crate::Result<()>
{
    for target in TARGETS {
        let (mut scene, _, file) = on_faulty_memory(target)?;
        let version = scene.tree().current_version();
        let path = match file {
            TreeFile::Table(id) => (*version.get_table(id).unwrap().path).clone(),
            TreeFile::BlobFile(id) => version.blob_files.get(id).unwrap().path().to_path_buf(),
        };
        drop(version);
        // Undoes the inversion the scene damaged the file with.
        let copy = std::path::absolute("/copy").unwrap();
        let bytes = read_file(&*scene.fs, &path);
        write_file(&*scene.fs, &copy, &bytes);
        let offset = match file {
            TreeFile::Table(_) => {
                scene
                    .tree()
                    .current_version()
                    .iter_tables()
                    .find(|table| *table.path == path)
                    .unwrap()
                    .punch_offset_for(&key(KEYS - 20))?
                    + 100
            }
            TreeFile::BlobFile(id) => {
                let version = scene.tree().current_version();
                let (_, frame) = frame_of(scene.tree(), KEYS - 21).unwrap();
                let (start, end) = version
                    .blob_files
                    .get(id)
                    .unwrap()
                    .frame_span(frame)
                    .unwrap();
                start + (end - start) / 2 - 20
            }
        };
        damage_at(&*scene.fs, &copy, offset);

        // The losses are known before the pass, and the file is put back as its
        // first slice reads the first block of a table.
        let version = scene.tree().current_version();
        let found = match file {
            TreeFile::Table(id) => version.get_table(id).unwrap().find_lost_blocks()?.is_some(),
            TreeFile::BlobFile(id) => version
                .blob_files
                .get(id)
                .unwrap()
                .find_lost_frames()?
                .is_some(),
        };
        assert!(found, "self-check: {target:?}");
        let table = version.iter_tables().next().unwrap();
        let first = table.punch_offset_for(&key(0))?;
        let read = table.path.to_str().unwrap().to_owned();
        drop(version);
        let tree = Arc::new(std::sync::Mutex::new(Some(scene.tree().clone())));
        let asked = Arc::clone(&tree);
        scene.injector.hook_read_at(
            read,
            first,
            Arc::new(move || {
                let open = asked.lock().unwrap().take();
                if let Some(open) = open {
                    assert!(open.restore_file(file, &copy).unwrap());
                }
            }),
        );

        let result = scene.compact_all()?;
        scene.injector.clear();
        assert!(tree.lock().unwrap().is_none(), "self-check: {target:?}");
        assert_eq!(result.damage_recorded, 0, "{target:?}");
        assert_eq!(scene.tree().damaged_ranges()?, [], "{target:?}");
        scene.check(SeqNo::MAX, &no_loss())?;
        assert_eq!(scene.compact_all()?.damage_recorded, 0, "{target:?}");
        scene.check(SeqNo::MAX, &no_loss())?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &no_loss())?;
    }
    Ok(())
}

/// A file a slice cut past its damage, damaged again since, and a copy of it
/// taken between the two.
struct CutFile {
    scene: Scene,
    file: TreeFile,
    path: crate::path::PathBuf,
    copy: crate::path::PathBuf,
    /// What the file holds now.
    bytes: Vec<u8>,
}

impl CutFile {
    fn new(target: Target) -> crate::Result<Self> {
        let (mut scene, _, file) = on_faulty_memory(target)?;
        scene
            .tree()
            .tree_config()
            .fail_tight_after_first_slice
            .store(true, core::sync::atomic::Ordering::SeqCst);
        assert!(scene.compact_all().is_err(), "the pass stops");
        // The view a slice installed is pinned to its descriptor, and a file
        // read through one is not replaced.
        scene.reopen()?;

        let version = scene.tree().current_version();
        let (path, start) = match file {
            TreeFile::Table(id) => {
                let table = version.get_table(id).unwrap();
                let bound = table.restrict_lower_bound().expect("a cut table");
                ((*table.path).clone(), table.punch_offset_for(bound)?)
            }
            TreeFile::BlobFile(id) => {
                let blob = version.blob_files.get(id).unwrap();
                (blob.path().to_path_buf(), blob.live_data_start())
            }
        };
        drop(version);
        assert!(start > 0, "self-check: the slice cut the file");

        let mut bytes = read_file(&*scene.fs, &path);
        let copy = std::path::absolute("/copy-of-the-cut").unwrap();
        write_file(&*scene.fs, &copy, &bytes);
        bytes[usize::try_from(start).unwrap() + 8] ^= 1;
        write_file(&*scene.fs, &path, &bytes);
        Ok(Self {
            scene,
            file,
            path,
            copy,
            bytes,
        })
    }
}

/// The names in the folder of `path`.
fn names_beside(fs: &dyn Fs, path: &Path) -> crate::Result<BTreeSet<String>> {
    let entries = fs.read_dir(path.parent().unwrap())?;
    Ok(entries.into_iter().map(|e| e.file_name).collect())
}

/// Whichever access a restore is refused, it fails with that refusal and leaves
/// the folder as it was: it must not take what it could not look at for whole.
#[test]
fn restore_refused_an_access_to_a_cut_copy_leaves_the_folder() -> crate::Result<()> {
    for target in TARGETS {
        let CutFile {
            scene,
            file,
            path,
            copy,
            bytes,
        } = CutFile::new(target)?;
        let before = names_beside(&*scene.fs, &path)?;
        for op in [FaultOp::Open, FaultOp::ReadAt] {
            let mut refused = 0;
            for skip in 0.. {
                let denied = FaultRule::new(op, Fault::Error(ErrorKind::PermissionDenied));
                scene.injector.arm(denied.skip(skip).once());
                let restored = scene.tree().restore_file(file, &copy);
                let hit = scene.injector.exhausted_rules() > 0;
                scene.injector.clear();
                match restored {
                    Err(Error::Excised { .. }) => {}
                    // A heal attestation that cannot be read is reported as
                    // `InvalidData`, whatever kept it from being read.
                    Err(Error::Io(e))
                        if hit
                            && matches!(
                                e.kind(),
                                ErrorKind::PermissionDenied | ErrorKind::InvalidData
                            ) =>
                    {
                        refused += 1;
                    }
                    other => panic!("{target:?}, {op:?} {skip}: {other:?}"),
                }
                assert_eq!(read_file(&*scene.fs, &path), bytes, "{target:?}");
                assert_eq!(names_beside(&*scene.fs, &path)?, before, "{target:?}");
                if !hit {
                    break;
                }
            }
            assert!(refused > 0, "{target:?}: no {op:?} was refused");
        }
    }
    Ok(())
}

/// A copy taken of a file after a slice punched its damage out holds the
/// recorded content and lacks the values too: a restore from it, on the open
/// tree or the closed one, is refused and leaves the folder as it was.
#[test]
fn restore_from_a_copy_of_a_file_already_cut_is_refused_as_excised() -> crate::Result<()> {
    for target in TARGETS {
        let CutFile {
            mut scene,
            file,
            path,
            copy,
            bytes,
        } = CutFile::new(target)?;
        let names = |fs: &dyn Fs| names_beside(fs, &path);
        let before = names(&*scene.fs)?;
        let open = scene.tree().restore_file(file, &copy);
        assert!(
            matches!(open, Err(Error::Excised { .. })),
            "{target:?}: {open:?}"
        );
        assert_eq!(read_file(&*scene.fs, &path), bytes, "{target:?}");
        assert_eq!(names(&*scene.fs)?, before, "{target:?}");

        scene.tree = None;
        let before = names(&*scene.fs)?;
        let closed = (scene.config)(&scene.fs).restore_file(file, &copy);
        assert!(
            matches!(closed, Err(Error::Excised { .. })),
            "{target:?}, closed: {closed:?}"
        );
        assert_eq!(read_file(&*scene.fs, &path), bytes, "{target:?}, closed");
        assert_eq!(names(&*scene.fs)?, before, "{target:?}, closed");
    }
    Ok(())
}

/// A slice that ends within the first frame of a blob file cuts nothing off
/// its start, and punches the damaged frames behind it out all the same: a
/// restore says that the values are gone, not that the file is whole.
#[test]
fn restore_of_a_file_cut_within_its_first_frame_is_refused_as_excised() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| {
        let config = config(fs, Target::BlobFile);
        let options = config.kv_separation_opts.clone().unwrap();
        // Many values a frame.
        config.with_kv_separation(Some(options.block_size(60_000)))
    })?;
    for i in 0..KEYS {
        scene.put(i, VALUE_LEN);
    }
    scene.flush()?;
    for i in (0..KEYS).step_by(2) {
        scene.put(i, VALUE_LEN);
    }
    scene.flush()?;
    scene.compact_all()?;
    scene.reopen()?;
    leave_room(scene.tree(), 10)?;

    let (file, last) = frame_of(scene.tree(), KEYS - 1).unwrap();
    assert!(
        last > 0,
        "self-check: the file has a frame behind the first"
    );
    damage_frame(&scene, KEYS - 1);
    scene
        .tree()
        .tree_config()
        .fail_tight_after_first_slice
        .store(true, core::sync::atomic::Ordering::SeqCst);
    assert!(scene.compact_all().is_err(), "the pass stops");
    scene.reopen()?;
    let path = {
        let version = scene.tree().current_version();
        let blob = version.blob_files.get(file).unwrap();
        assert_eq!(blob.live_data_start(), 0, "self-check: no prefix is cut");
        assert!(
            blob.first_excised_frame()?.is_some(),
            "self-check: the damage is punched out"
        );
        blob.path().to_path_buf()
    };
    let copy = std::path::absolute("/copy").unwrap();
    write_file(&*scene.fs, &copy, &read_file(&*scene.fs, &path));

    let file = TreeFile::BlobFile(file);
    let open = scene.tree().restore_file(file, &copy);
    assert!(matches!(open, Err(Error::Excised { .. })), "{open:?}");
    scene.close();
    let closed = (scene.config)(&scene.fs).restore_file(file, &copy);
    assert!(matches!(closed, Err(Error::Excised { .. })), "{closed:?}");
    Ok(())
}

/// The manifest lost between the slices, a salvaging repair rebuilds a tree
/// that opens with every key outside the damage, the first ones after the
/// punched prefix and after the lost block among them.
#[test]
fn salvaging_repair_between_slices_keeps_every_other_key() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, lost, _) = on_faulty_memory(target)?;
        scene
            .tree()
            .tree_config()
            .fail_tight_after_first_slice
            .store(true, core::sync::atomic::Ordering::SeqCst);
        assert!(scene.compact_all().is_err(), "the pass stops");
        scene.tree = None;
        other_paths::remove_manifest(&scene)?;
        let report = (scene.config)(&scene.fs).repair_with_salvage(true)?;
        scene.reopen()?;
        for i in (0..KEYS).filter(|i| !lost.contains(i)) {
            assert_eq!(
                scene.tree().get(key(i), SeqNo::MAX)?.as_deref(),
                scene.truth(i, SeqNo::MAX).map(Vec::as_slice),
                "{target:?}: key {i}, {report:?}"
            );
        }
    }
    Ok(())
}

/// A slice that punches out all a blob file still held leaves a table whose
/// other rows are whole: a repair, with the manifest or without one, loses the
/// rows of the lost values alone, not the inline rows beside them nor those of
/// other blob files.
#[test]
fn repair_over_a_blob_file_punched_whole_keeps_the_rows_beside_its_values() -> crate::Result<()> {
    let is_inline = |i: u32| i % 4 == 3;
    for manifest_lost in [true, false] {
        let fault = FaultFs::new(MemFs::new());
        let injector = fault.injector();
        let mut scene = Scene::on(Arc::new(fault), injector, |fs| config(fs, Target::BlobFile))?;
        for i in 0..KEYS {
            scene.put(i, if is_inline(i) { 20 } else { VALUE_LEN });
        }
        scene.flush()?;
        for i in (0..KEYS).step_by(2) {
            scene.put(i, VALUE_LEN);
        }
        scene.flush()?;
        scene.compact_all()?;
        scene.reopen()?;
        leave_room(scene.tree(), 10)?;

        // All the first file holds but the values of the first keys.
        let (file, _) = frame_of(scene.tree(), 1).unwrap();
        let path = {
            let version = scene.tree().current_version();
            version.blob_files.get(file).unwrap().path().to_path_buf()
        };
        let mut lost = BTreeSet::new();
        for i in (21..KEYS).step_by(4) {
            if !lost.contains(&i) {
                lost.extend(damage_frame(&scene, i));
            }
        }

        scene
            .tree()
            .tree_config()
            .fail_tight_after_first_slice
            .store(true, core::sync::atomic::Ordering::SeqCst);
        assert!(scene.compact_all().is_err(), "the pass stops");
        let referenced = lost
            .iter()
            .filter(|&&i| frame_of(scene.tree(), i).is_some_and(|(of, _)| of == file))
            .count();
        assert!(referenced > 0, "self-check: lost values past the cut");
        assert!(scene.fs.exists(&path)?, "self-check: the file is there");
        scene.tree = None;
        if manifest_lost {
            other_paths::remove_manifest(&scene)?;
        }

        let report = (scene.config)(&scene.fs).repair_with_salvage(true)?;
        scene.reopen()?;
        for i in 0..KEYS {
            let read = scene.tree().get(key(i), SeqNo::MAX);
            if lost.contains(&i) {
                assert!(!matches!(read, Ok(Some(_))), "lost key {i} reads {read:?}");
                continue;
            }
            assert_eq!(
                read?.as_deref(),
                scene.truth(i, SeqNo::MAX).map(Vec::as_slice),
                "manifest lost: {manifest_lost}, key {i}, {report:?}"
            );
        }
    }
    Ok(())
}

/// A table whose values lie in a blob file with punched out frames is rewritten
/// without the lost ones, and keeps the range it deletes with its other rows:
/// left out, it would take them along, and the older rows under the deletion
/// would read again. The next repair takes the rewritten table for whole.
#[test]
fn repair_over_punched_out_frames_keeps_the_deleted_range_of_a_table() -> crate::Result<()> {
    for every_frame in [false, true] {
        let mut scene = Scene::new(|fs| config(fs, Target::BlobFile))?;
        for i in 0..200 {
            scene.put(i, VALUE_LEN);
        }
        scene.flush()?;
        // The deletion starts below the first row written beside it.
        scene.delete_range(40, 60);
        for i in 200..KEYS {
            scene.put(i, VALUE_LEN);
        }
        scene.flush()?;

        let (file, _) = frame_of(scene.tree(), 250).unwrap();
        let (path, holes) = {
            let version = scene.tree().current_version();
            let blob = version.blob_files.get(file).unwrap();
            let frames = u32::try_from(blob.frame_count()).unwrap();
            let holes: Vec<_> = (0..frames)
                .filter(|&frame| every_frame || frame_of(scene.tree(), 250) == Some((file, frame)))
                .map(|frame| blob.frame_span(frame).unwrap())
                .collect();
            (blob.path().to_path_buf(), holes)
        };
        let lost: BTreeSet<u32> = (200..KEYS)
            .filter(|&i| every_frame || frame_of(scene.tree(), i) == frame_of(scene.tree(), 250))
            .collect();
        assert!(every_frame || lost.len() < 50, "self-check: {lost:?}");
        scene.close();
        for (start, end) in holes {
            scene.fs.punch_hole(&path, start, end - start)?;
        }

        for run in 0..2 {
            scene.close();
            other_paths::remove_manifest(&scene)?;
            let report = (scene.config)(&scene.fs).repair_with_salvage(true)?;
            scene.reopen()?;
            for i in 0..KEYS {
                let expected = scene.truth(i, SeqNo::MAX).filter(|_| !lost.contains(&i));
                assert_eq!(
                    scene.tree().get(key(i), SeqNo::MAX)?.as_deref(),
                    expected.map(Vec::as_slice),
                    "every frame: {every_frame}, repair {run}, key {i}, {report:?}"
                );
            }
        }
    }
    Ok(())
}

/// An intact copy of a blob file under another name keeps every row of a repair
/// without the manifest, though the copy under the file's own name was punched
/// out whole, and whatever a third copy lost.
#[test]
fn repair_over_a_blob_file_punched_whole_takes_an_intact_copy_of_it() -> crate::Result<()> {
    for damaged_copy_too in [false, true] {
        let mut scene = Scene::new(|fs| config(fs, Target::BlobFile))?;
        for i in 0..KEYS {
            scene.put(i, VALUE_LEN);
        }
        scene.flush()?;
        let (file, _) = frame_of(scene.tree(), 0).unwrap();
        let (path, data) = {
            let version = scene.tree().current_version();
            let blob = version.blob_files.get(file).unwrap();
            let frames = u32::try_from(blob.frame_count()).unwrap();
            let (start, _) = blob.frame_span(0).unwrap();
            let (_, end) = blob.frame_span(frames - 1).unwrap();
            (blob.path().to_path_buf(), (start, end - start))
        };
        scene.close();
        other_paths::remove_manifest(&scene)?;

        let intact = read_file(&*scene.fs, &path);
        write_file(
            &*scene.fs,
            &path.with_file_name(format!("00{file}")),
            &intact,
        );
        if damaged_copy_too {
            // Ahead of the intact one in the order of names.
            let copy = path.with_file_name(format!("0{file}"));
            write_file(&*scene.fs, &copy, &intact);
            damage_at(&*scene.fs, &copy, data.0 + data.1 / 2);
        }
        scene.fs.punch_hole(&path, data.0, data.1)?;

        let report = (scene.config)(&scene.fs).repair_with_salvage(true)?;
        scene.reopen()?;
        for i in 0..KEYS {
            assert_eq!(
                scene.tree().get(key(i), SeqNo::MAX)?.as_deref(),
                scene.truth(i, SeqNo::MAX).map(Vec::as_slice),
                "a damaged copy too: {damaged_copy_too}, key {i}, {report:?}"
            );
        }
    }
    Ok(())
}

/// A slice cut a file past its damage and recorded it without the damage, and
/// the crash came before the damage was punched out. Returns the closed scene,
/// the keys whose latest value is lost, the file, and its bytes from before the
/// damage.
fn crashed_before_the_punch(
    target: Target,
) -> crate::Result<(Scene, BTreeSet<u32>, crate::path::PathBuf, Vec<u8>)> {
    let (mut scene, lost, file) = on_faulty_memory(target)?;
    let (path, damaged_at) = {
        let version = scene.tree().current_version();
        match file {
            TreeFile::Table(id) => {
                let table = version.get_table(id).unwrap();
                let block = table.punch_offset_for(&key(KEYS - 20))?;
                ((*table.path).clone(), block + 100)
            }
            TreeFile::BlobFile(id) => {
                let (_, frame) = frame_of(scene.tree(), KEYS - 21).unwrap();
                let blob = version.blob_files.get(id).unwrap();
                let (start, end) = blob.frame_span(frame).unwrap();
                (blob.path().to_path_buf(), start + (end - start) / 2 - 20)
            }
        }
    };
    // Damaged once more the same way, the bytes are what they were.
    let scratch = std::path::absolute("/undamaged").unwrap();
    write_file(&*scene.fs, &scratch, &read_file(&*scene.fs, &path));
    damage_at(&*scene.fs, &scratch, damaged_at);
    let intact = read_file(&*scene.fs, &scratch);

    scene
        .tree()
        .tree_config()
        .fail_tight_after_first_slice
        .store(true, core::sync::atomic::Ordering::SeqCst);
    let unpunched = FaultRule::new(FaultOp::PunchHole, Fault::Error(ErrorKind::Other));
    scene.injector.arm(unpunched);
    let damaged = read_file(&*scene.fs, &path);
    assert!(scene.compact_all().is_err(), "the pass stops");
    scene.close();
    scene.injector.clear();
    assert!(
        read_file(&*scene.fs, &path) == damaged,
        "self-check: {target:?} is not punched"
    );
    Ok((scene, lost, path, intact))
}

/// Gives the closed tree a second copy of the file at `path`, holding `bytes`:
/// a table in the folder of another route, a blob file under another spelling
/// of its id.
fn add_copy(
    scene: &mut Scene,
    target: Target,
    path: &crate::path::Path,
    bytes: &[u8],
) -> crate::Result<()> {
    match target {
        Target::Table => {
            let other = std::path::absolute("/other").unwrap();
            let tables = other.join(crate::file::TABLES_FOLDER);
            scene.fs.create_dir_all(&tables)?;
            write_file(&*scene.fs, &tables.join(path.file_name().unwrap()), bytes);
            scene.config = Box::new(move |fs| {
                config(fs, target).level_routes(vec![crate::config::LevelRoute {
                    levels: 3..4,
                    path: other.clone(),
                    fs: Arc::clone(fs),
                }])
            });
        }
        Target::BlobFile => {
            let id = path.file_name().unwrap().to_str().unwrap();
            write_file(&*scene.fs, &path.with_file_name(format!("0{id}")), bytes);
        }
    }
    Ok(())
}

/// A tree that holds a second copy of the cut file opens after such a crash:
/// the cut file is told by what it holds besides the damage, and the intact
/// copy, which is not what was recorded, does not stand in the way.
#[test]
fn crash_before_the_damage_is_punched_opens_beside_an_intact_copy() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, lost, path, intact) = crashed_before_the_punch(target)?;
        add_copy(&mut scene, target, &path, &intact)?;
        let unreadable = (scene.config)(&scene.fs).unreadable_files()?;
        assert!(unreadable.is_empty(), "{target:?}: {unreadable:?}");
        for _ in 0..2 {
            scene.reopen()?;
            assert_lost_alone_fails(&scene, &lost, target, "crashed");
        }
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// A repair after such a crash takes the intact copy over the damaged one and
/// loses nothing.
#[test]
fn repair_before_the_damage_is_punched_takes_an_intact_copy() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, _, path, intact) = crashed_before_the_punch(target)?;
        add_copy(&mut scene, target, &path, &intact)?;
        (scene.config)(&scene.fs).repair_with_salvage(true)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &BTreeSet::new())?;
    }
    Ok(())
}

/// The unfinished replacement of an interrupted repair does not keep the next
/// repair after such a crash from running.
#[test]
fn repair_before_the_damage_is_punched_drops_an_abandoned_replacement() -> crate::Result<()> {
    let (mut scene, _, path, intact) = crashed_before_the_punch(Target::Table)?;
    let id = path.file_name().unwrap().to_str().unwrap();
    let suffix = crate::file::REPAIR_TMP_SUFFIX;
    let abandoned = path.with_file_name(format!("{id}{suffix}"));
    write_file(&*scene.fs, &abandoned, &intact[..intact.len() / 2]);
    (scene.config)(&scene.fs).repair_with_salvage(true)?;
    scene.reopen()?;
    assert!(!scene.fs.exists(&abandoned)?);
    assert_eq!(
        scene.tree().get(key(KEYS - 1), SeqNo::MAX)?.as_deref(),
        scene.truth(KEYS - 1, SeqNo::MAX).map(Vec::as_slice),
    );
    Ok(())
}

/// A copy of the cut file damaged elsewhere too is not the recorded one: the
/// tree is refused rather than opened on it.
#[test]
fn crash_before_the_damage_is_punched_refuses_copies_damaged_past_it() -> crate::Result<()> {
    let (mut scene, _, path, intact) = crashed_before_the_punch(Target::BlobFile)?;
    add_copy(&mut scene, Target::BlobFile, &path, &intact)?;
    let id = path.file_name().unwrap().to_str().unwrap();
    let (_, last) = {
        let blob = crate::vlog::recover_blob_file(
            &path,
            id.parse().unwrap(),
            crate::Checksum::from_raw(0),
            0,
            &scene.fs,
            #[cfg(zstd_any)]
            &crate::compression::ZstdDictionaries::new(),
        )?;
        let frames = u32::try_from(blob.frame_count()).unwrap();
        blob.frame_span(frames - 1).unwrap()
    };
    damage_at(&*scene.fs, &path, last - 60);
    let refused = scene.reopen();
    assert!(matches!(refused, Err(Error::Unrecoverable)), "{refused:?}");
    Ok(())
}

/// A checkpoint between the slices reads as the tree, and the pass finishes
/// on it as on the tree.
#[test]
fn checkpoint_between_slices_finishes_the_pass_on_its_own() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, lost, _) = on_faulty_memory(target)?;
        scene
            .tree()
            .tree_config()
            .fail_tight_after_first_slice
            .store(true, core::sync::atomic::Ordering::SeqCst);
        assert!(scene.compact_all().is_err(), "the pass stops");
        let checkpoint = std::path::absolute("/checkpoint").unwrap();
        scene.tree().create_checkpoint(&checkpoint)?;

        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
        let mut config = (scene.config)(&scene.fs);
        config.path = checkpoint;
        scene.tree = Some(config.open()?);
        assert_lost_alone_fails(&scene, &lost, target, "checkpoint");
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// Every live file holds what the version records of it.
fn assert_verified_digests(scene: &Scene) -> crate::Result<()> {
    let version = scene.tree().current_version();
    for table in version.iter_tables() {
        let start = match table.restrict_lower_bound() {
            Some(bound) => table.punch_offset_for(bound)?,
            None => 0,
        };
        let bytes = read_file(&*scene.fs, &table.path);
        let live = &bytes[usize::try_from(start).unwrap()..];
        assert_eq!(digest_of(live), table.checksum(), "table {}", table.id());
    }
    for blob in version.blob_files.iter() {
        let bytes = read_file(&*scene.fs, blob.path());
        let live = &bytes[usize::try_from(blob.live_data_start()).unwrap()..];
        assert_eq!(digest_of(live), blob.checksum(), "blob file {}", blob.id());
    }
    Ok(())
}

fn digest_of(bytes: &[u8]) -> crate::Checksum {
    crate::Checksum::from_raw(crate::hash::hash128(bytes))
}

/// The power going out at any sync of the pass leaves a tree that opens, reads
/// everything but what was lost, and finishes the work.
#[test]
fn power_loss_at_any_sync_of_a_pass_over_damage_leaves_a_tree_that_opens() -> crate::Result<()> {
    for target in TARGETS {
        let base = overlapping_versions(target)?;
        let fault = FaultFs::new(base.disk()?);
        let injector = fault.injector();
        let (scene, ..) = damaged_and_short_of_space(&base, Arc::new(fault), injector, target)?;
        drop(scene.injector.take_syncs());
        scene.compact_all()?;
        let syncs = scene.injector.take_syncs().len();
        drop(scene);

        for kept in 0..=syncs {
            let case = format!("{target:?}, sync {kept} of {syncs}");
            let crash = CrashFs::new(base.disk()?);
            let fault = FaultFs::new(crash.clone());
            let injector = fault.injector();
            let (mut scene, lost, _) =
                damaged_and_short_of_space(&base, Arc::new(fault), injector, target)?;
            if kept < syncs {
                scene.injector.power_off_after_syncs(kept);
            }
            // The power going out fails the pass; what it left is what this
            // checks.
            drop(scene.compact_all());
            scene.tree = None;
            crash.crash();

            scene.fs = Arc::new(crash);
            scene.reopen()?;
            assert_lost_alone_fails(&scene, &lost, target, &case);
            scene.compact_all()?;
            scene.check(SeqNo::MAX, &lost)?;
        }
    }
    Ok(())
}

/// With the option off the pass is refused as before.
#[test]
fn tight_pass_over_damage_past_the_cut_is_refused_with_the_option_off() -> crate::Result<()> {
    for target in TARGETS {
        let (mut scene, lost, file) = on_faulty_memory(target)?;
        scene.config = Box::new(move |fs| config(fs, target).salvage_on_compaction(false));
        scene.reopen()?;
        make_space_tight(scene.tree())?;
        let refused = scene.compact_all();
        assert!(
            matches!(&refused, Err(Error::CutOverDamage { file: named, .. }) if *named == file),
            "{target:?}: {refused:?}"
        );
        assert_lost_alone_fails(&scene, &lost, target, "refused");
    }
    Ok(())
}
