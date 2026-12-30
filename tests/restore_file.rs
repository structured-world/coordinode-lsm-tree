// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Putting one damaged or missing file of a tree back from an intact copy, on
//! an open tree and on a closed one.

use lsm_tree::config::LevelRoute;
use lsm_tree::fs::{
    CrashFs, Fault, FaultFs, FaultOp, FaultRule, Fs, FsOpenOptions, MemFs, StdFs, SyncMode,
};
use lsm_tree::io::ErrorKind;
use lsm_tree::{
    AbstractTree, AnyTree, Cache, Config, Error, KvSeparationOptions, SeqNo, SequenceNumberCounter,
    TreeFile,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use test_log::test;

mod common;

const KEYS: u32 = 400;

fn key(i: u32) -> String {
    format!("key{i:06}")
}

/// Incompressible enough that every file holds many blocks.
fn value(i: u32, generation: u32) -> Vec<u8> {
    let mut state = u64::from(i) << 32 | u64::from(generation) | 1;
    (0..256)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 56) as u8
        })
        .collect()
}

/// A config whose reads all come from the files: no block is cached.
fn config(path: &Path, blobs: bool) -> Config {
    let config = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(Arc::new(Cache::with_capacity_bytes(0)));
    if blobs {
        config.with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1)))
    } else {
        config
    }
}

fn write_generation(tree: &AnyTree, generation: u32, keys: std::ops::Range<u32>) {
    for i in keys {
        tree.insert(key(i), value(i, generation), SeqNo::from(generation));
    }
}

/// The file the tests damage: the only table, or the only blob file.
fn only_file(tree: &AnyTree, blobs: bool) -> TreeFile {
    let version = tree.current_version();
    if blobs {
        let mut ids = version.blob_files.list_ids();
        let id = *ids.next().expect("a blob file");
        assert!(ids.next().is_none(), "one blob file");
        TreeFile::BlobFile(id)
    } else {
        let mut tables = version.iter_tables();
        let id = tables.next().expect("a table").id();
        assert!(tables.next().is_none(), "one table");
        TreeFile::Table(id)
    }
}

fn path_in(root: &Path, file: TreeFile) -> PathBuf {
    match file {
        TreeFile::Table(id) => root.join("tables").join(id.to_string()),
        TreeFile::BlobFile(id) => root.join("blobs").join(id.to_string()),
    }
}

/// Paths of a tree on the host file system beside its checkpoint and a copy
/// of one of its files that shares no inode with either.
struct Dirs {
    _root: tempfile::TempDir,
    tree: PathBuf,
    checkpoint: PathBuf,
    copy: PathBuf,
}

/// A tree of one flush with a checkpoint of it and an independent copy of the
/// file the tests damage.
fn tree_with_checkpoint(blobs: bool) -> lsm_tree::Result<(Dirs, AnyTree, TreeFile)> {
    let root = tempfile::tempdir()?;
    let dirs = Dirs {
        tree: root.path().join("tree"),
        checkpoint: root.path().join("checkpoint"),
        copy: root.path().join("copy"),
        _root: root,
    };
    let tree = config(&dirs.tree, blobs).open()?;
    write_generation(&tree, 1, 0..KEYS);
    tree.flush_active_memtable(0)?;
    tree.create_checkpoint(&dirs.checkpoint)?;
    let file = only_file(&tree, blobs);
    let (live, linked) = (path_in(&dirs.tree, file), path_in(&dirs.checkpoint, file));
    std::fs::copy(&linked, &dirs.copy)?;
    // A checkpoint clones the file where the file system can: these tests are
    // about the link it makes everywhere else.
    std::fs::remove_file(&linked)?;
    std::fs::hard_link(&live, &linked)?;
    Ok((dirs, tree, file))
}

/// Compares contents without printing whole files when they differ.
#[track_caller]
fn assert_same_bytes(expected: &[u8], found: &[u8]) {
    let differs = expected.iter().zip(found).position(|(a, b)| a != b);
    assert_eq!(
        (expected.len(), None),
        (found.len(), differs),
        "length and first differing byte",
    );
}

fn assert_generation(
    tree: &AnyTree,
    generation: u32,
    keys: std::ops::Range<u32>,
) -> lsm_tree::Result<()> {
    for i in keys {
        assert_eq!(
            tree.get(key(i), SeqNo::MAX)?.as_deref(),
            Some(value(i, generation).as_slice()),
            "key {i}",
        );
    }
    Ok(())
}

fn first_failing_read(tree: &AnyTree) -> Option<Error> {
    (0..KEYS).find_map(|i| tree.get(key(i), SeqNo::MAX).err())
}

/// What the folders of a tree hold, to show that nothing was left behind.
///
/// Without the empty files under the ids of tables to come: an open tree makes
/// them in the background, at any time.
fn names_in(folder: &Path) -> std::io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.parse::<u64>().is_err() || entry.metadata()?.len() > 0 {
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

/// Reads that failed on a damaged file succeed after the restore, and data
/// written since the checkpoint, flushed or not, is kept.
#[test]
fn restore_file_open_tree_serves_damaged_file_and_keeps_newer_data() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        // The damage is near the start of the file, whose keys stay current.
        const FLUSHED: u32 = KEYS - 20;
        const UNFLUSHED: u32 = KEYS - 10;
        let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
        write_generation(&tree, 2, FLUSHED..UNFLUSHED);
        tree.flush_active_memtable(0)?;
        write_generation(&tree, 3, UNFLUSHED..KEYS);

        let live = path_in(&dirs.tree, file);
        common::corrupt_data_region(&live)?;
        assert!(
            first_failing_read(&tree).is_some(),
            "self-check: the damage is met by reads (blobs: {blobs})",
        );
        let version = tree.current_version().id();

        assert!(tree.restore_file(file, &dirs.copy)?);

        assert_generation(&tree, 1, 0..FLUSHED)?;
        assert_generation(&tree, 2, FLUSHED..UNFLUSHED)?;
        assert_generation(&tree, 3, UNFLUSHED..KEYS)?;
        assert_eq!(
            version,
            tree.current_version().id(),
            "the content is the recorded one: no version is made",
        );

        // And across a reopen, but for what was never flushed.
        drop(tree);
        let tree = config(&dirs.tree, blobs).open()?;
        assert_generation(&tree, 1, 0..FLUSHED)?;
        assert_generation(&tree, 2, FLUSHED..UNFLUSHED)?;
        assert_generation(&tree, 1, UNFLUSHED..KEYS)?;
    }
    Ok(())
}

/// Blocks cached from the old file serve the same content after a restore.
#[test]
fn restore_file_open_tree_keeps_cached_blocks_valid() -> lsm_tree::Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("tree");
    let tree = config(&path, false)
        .use_cache(Arc::new(Cache::with_capacity_bytes(64 * 1024 * 1024)))
        .open()?;
    write_generation(&tree, 1, 0..KEYS);
    tree.flush_active_memtable(0)?;
    let file = only_file(&tree, false);
    let live = path_in(&path, file);
    let copy = root.path().join("copy");
    std::fs::copy(&live, &copy)?;

    assert_generation(&tree, 1, 0..KEYS / 2)?;
    common::corrupt_data_region(&live)?;
    assert!(tree.restore_file(file, &copy)?);
    assert_generation(&tree, 1, 0..KEYS)
}

/// A checkpoint's link to the damaged inode is damaged alike: refused by its
/// digest, with the live file untouched and nothing left beside it.
#[test]
fn restore_file_copy_damaged_alike_is_refused_and_live_file_untouched() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
        let live = path_in(&dirs.tree, file);
        let linked = path_in(&dirs.checkpoint, file);
        common::corrupt_data_region(&live)?;
        let damaged = std::fs::read(&live)?;
        assert_same_bytes(&damaged, &std::fs::read(&linked)?);
        let folder = live.parent().expect("a folder");
        let names = names_in(folder)?;

        match tree.restore_file(file, &linked) {
            Err(Error::CopyMismatch {
                file: named,
                got,
                expected,
            }) => {
                assert_eq!(file, named);
                assert_ne!(got, expected);
            }
            other => panic!("expected CopyMismatch, got {other:?}"),
        }
        assert_same_bytes(&damaged, &std::fs::read(&live)?);
        assert_eq!(names, names_in(folder)?);

        // The closed tree judges it the same way.
        drop(tree);
        assert!(matches!(
            config(&dirs.tree, blobs).restore_file(file, &linked),
            Err(Error::CopyMismatch { .. })
        ));
        assert_same_bytes(&damaged, &std::fs::read(&live)?);
        assert_eq!(names, names_in(folder)?);
    }
    Ok(())
}

/// A copy cut short and an empty one are other content, not an I/O failure.
#[test]
fn restore_file_truncated_copy_is_refused() -> lsm_tree::Result<()> {
    let (dirs, tree, file) = tree_with_checkpoint(false)?;
    common::corrupt_data_region(&path_in(&dirs.tree, file))?;
    let whole = std::fs::read(&dirs.copy)?;
    for len in [0, whole.len() - 1] {
        std::fs::write(&dirs.copy, &whole[..len])?;
        assert!(matches!(
            tree.restore_file(file, &dirs.copy),
            Err(Error::CopyMismatch { .. })
        ));
    }
    Ok(())
}

/// A removed name is put back from the checkpoint's link as a file of its own:
/// damage to it later does not reach the checkpoint.
#[test]
fn restore_file_removed_name_is_put_back_apart_from_the_checkpoint() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
        let live = path_in(&dirs.tree, file);
        let linked = path_in(&dirs.checkpoint, file);
        let intact = std::fs::read(&linked)?;
        std::fs::remove_file(&live)?;

        assert!(tree.restore_file(file, &linked)?);
        assert_generation(&tree, 1, 0..KEYS)?;
        assert_same_bytes(&intact, &std::fs::read(&live)?);

        common::corrupt_data_region(&live)?;
        assert_same_bytes(&intact, &std::fs::read(&linked)?);
    }
    Ok(())
}

/// How a file is made to keep the tree from opening.
#[derive(Clone, Copy, Debug)]
enum Loss {
    Missing,
    TailCut,
    TailDamaged,
}

/// A file that keeps the tree from opening is listed by its id, put back in
/// the closed tree's folder, and the tree opens with all it held.
#[test]
fn restore_file_closed_tree_opens_after_the_listed_file_is_put_back() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        for loss in [Loss::Missing, Loss::TailCut, Loss::TailDamaged] {
            let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
            write_generation(&tree, 2, 0..10);
            tree.flush_active_memtable(0)?;
            drop(tree);
            assert!(config(&dirs.tree, blobs).unreadable_files()?.is_empty());

            let live = path_in(&dirs.tree, file);
            let mut bytes = std::fs::read(&live)?;
            std::fs::remove_file(&live)?;
            let len = bytes.len();
            match loss {
                Loss::Missing => {}
                Loss::TailCut => std::fs::write(&live, &bytes[..len / 2])?,
                Loss::TailDamaged => {
                    bytes[len - 300..].fill(0xA5);
                    std::fs::write(&live, &bytes)?;
                }
            }
            assert!(config(&dirs.tree, blobs).open().is_err());

            let listed = config(&dirs.tree, blobs).unreadable_files()?;
            assert_eq!(1, listed.len(), "{loss:?}, blobs: {blobs}: {listed:?}");
            assert_eq!(file, listed[0].file);
            assert_eq!(live, listed[0].path);
            let missing =
                matches!(&listed[0].cause, Error::Io(e) if e.kind() == ErrorKind::NotFound);
            assert_eq!(missing, matches!(loss, Loss::Missing), "{listed:?}");

            assert!(config(&dirs.tree, blobs).restore_file(file, &dirs.copy)?);
            assert!(config(&dirs.tree, blobs).unreadable_files()?.is_empty());
            let tree = config(&dirs.tree, blobs).open()?;
            assert_generation(&tree, 2, 0..10)?;
            assert_generation(&tree, 1, 10..KEYS)?;
        }
    }
    Ok(())
}

/// Every file that keeps the tree from opening is listed, not the first alone.
#[test]
fn unreadable_files_lists_every_missing_file() -> lsm_tree::Result<()> {
    let (dirs, tree, blob) = tree_with_checkpoint(true)?;
    let table = tree
        .current_version()
        .iter_tables()
        .next()
        .map(|table| TreeFile::Table(table.id()))
        .expect("a table");
    drop(tree);
    for file in [table, blob] {
        std::fs::remove_file(path_in(&dirs.tree, file))?;
    }
    let listed: Vec<_> = config(&dirs.tree, true)
        .unreadable_files()?
        .into_iter()
        .map(|entry| entry.file)
        .collect();
    assert_eq!(vec![table, blob], listed);
    Ok(())
}

/// Damage in the data of a file does not stop an open, so it is not listed,
/// and the closed form still puts the file back.
#[test]
fn restore_file_closed_tree_takes_a_file_with_damaged_data() -> lsm_tree::Result<()> {
    let (dirs, tree, file) = tree_with_checkpoint(false)?;
    drop(tree);
    common::corrupt_data_region(&path_in(&dirs.tree, file))?;
    assert!(config(&dirs.tree, false).unreadable_files()?.is_empty());
    assert!(config(&dirs.tree, false).restore_file(file, &dirs.copy)?);
    assert_generation(&config(&dirs.tree, false).open()?, 1, 0..KEYS)
}

/// A table missing from the folder its level is routed to goes back there.
#[test]
fn restore_file_closed_tree_puts_a_routed_table_back_in_its_route() -> lsm_tree::Result<()> {
    let root = tempfile::tempdir()?;
    let hot = root.path().join("hot");
    let routed = || {
        config(&root.path().join("tree"), false).level_routes(vec![LevelRoute {
            levels: 0..2,
            path: hot.clone(),
            fs: Arc::new(StdFs),
        }])
    };
    let checkpoint = root.path().join("checkpoint");
    let tree = routed().open()?;
    write_generation(&tree, 1, 0..KEYS);
    tree.flush_active_memtable(0)?;
    tree.create_checkpoint(&checkpoint)?;
    let file = only_file(&tree, false);
    drop(tree);
    let live = path_in(&hot, file);
    std::fs::remove_file(&live)?;

    let listed = routed().unreadable_files()?;
    assert_eq!(vec![live.clone()], [listed[0].path.clone()]);
    assert!(routed().restore_file(file, &path_in(&checkpoint, file))?);
    assert!(live.exists());
    assert_generation(&routed().open()?, 1, 0..KEYS)
}

/// The files of an encrypted tree are judged as they lie on disk, and those an
/// open cannot decrypt are listed as damaged.
#[cfg(feature = "encryption")]
#[test]
fn restore_file_closed_encrypted_tree_opens_after_the_restore() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        let root = tempfile::tempdir()?;
        let path = root.path().join("tree");
        let encrypted = || {
            let key = lsm_tree::Aes256GcmProvider::new(&[0x42; 32]);
            config(&path, blobs).with_encryption(Some(Arc::new(key)))
        };
        let tree = encrypted().open()?;
        write_generation(&tree, 1, 0..KEYS);
        tree.flush_active_memtable(0)?;
        let file = only_file(&tree, blobs);
        drop(tree);
        let live = path_in(&path, file);
        let intact = std::fs::read(&live)?;
        let copy = root.path().join("copy");
        std::fs::write(&copy, &intact)?;
        assert!(encrypted().unreadable_files()?.is_empty());

        let mut damaged = intact.clone();
        let tail = damaged.len() - 300;
        damaged[tail..].fill(0xA5);
        std::fs::write(&live, &damaged)?;
        let listed = encrypted().unreadable_files()?;
        assert_eq!(vec![file], [listed[0].file], "{listed:?}");

        assert!(encrypted().restore_file(file, &copy)?);
        assert_generation(&encrypted().open()?, 1, 0..KEYS)?;
    }
    Ok(())
}

/// A call for an intact file changes nothing and does not even need the copy.
#[test]
fn restore_file_intact_file_is_left_as_it_is() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
        let live = path_in(&dirs.tree, file);
        let modified = std::fs::metadata(&live)?.modified()?;
        let absent = dirs.tree.join("no such copy");
        assert!(!tree.restore_file(file, &absent)?);
        drop(tree);
        assert!(!config(&dirs.tree, blobs).restore_file(file, &absent)?);
        assert_eq!(modified, std::fs::metadata(&live)?.modified()?);
    }
    Ok(())
}

#[test]
fn restore_file_unknown_id_is_not_in_the_tree() -> lsm_tree::Result<()> {
    let (dirs, tree, _) = tree_with_checkpoint(true)?;
    let unknown = [TreeFile::Table(9_999), TreeFile::BlobFile(9_999)];
    for file in unknown {
        assert!(matches!(
            tree.restore_file(file, &dirs.copy),
            Err(Error::FileNotInTree(named)) if named == file
        ));
    }
    drop(tree);
    for file in unknown {
        assert!(matches!(
            config(&dirs.tree, true).restore_file(file, &dirs.copy),
            Err(Error::FileNotInTree(named)) if named == file
        ));
    }
    Ok(())
}

/// Without a descriptor table an open tree reads each file through one
/// descriptor for good: refused, while the closed form does the job.
#[test]
fn restore_file_pinned_descriptor_is_refused_on_the_open_tree() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
        drop(tree);
        let pinned = || config(&dirs.tree, blobs).use_descriptor_table(None);
        let tree = pinned().open()?;
        let live = path_in(&dirs.tree, file);
        common::corrupt_data_region(&live)?;
        let damaged = std::fs::read(&live)?;

        assert!(matches!(
            tree.restore_file(file, &dirs.copy),
            Err(Error::DescriptorPinned(named)) if named == file
        ));
        assert_eq!(damaged, std::fs::read(&live)?);

        // Repaired from outside, the path is intact and the reads are not.
        let beside = dirs.tree.join("beside");
        std::fs::copy(&dirs.copy, &beside)?;
        std::fs::rename(&beside, &live)?;
        assert!(first_failing_read(&tree).is_some(), "self-check");
        assert!(matches!(
            tree.restore_file(file, &dirs.copy),
            Err(Error::DescriptorPinned(named)) if named == file
        ));
        drop(tree);
        let tree = pinned().open()?;
        assert!(!tree.restore_file(file, &dirs.copy)?);
        assert_generation(&tree, 1, 0..KEYS)?;
        drop(tree);

        common::corrupt_data_region(&live)?;
        assert!(pinned().restore_file(file, &dirs.copy)?);
        assert_generation(&pinned().open()?, 1, 0..KEYS)?;
    }
    Ok(())
}

/// The path of `file` under another spelling of its id, which an open takes
/// for the same file.
fn respelled(live: &Path, file: TreeFile) -> PathBuf {
    let (TreeFile::Table(id) | TreeFile::BlobFile(id)) = file;
    live.with_file_name(format!("0{id}"))
}

/// A file an open finds under another spelling of its id is found by the
/// closed forms too: intact it is left alone, damaged it is replaced there.
#[test]
fn restore_file_closed_tree_finds_a_file_under_another_spelling() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
        drop(tree);
        let live = path_in(&dirs.tree, file);
        let respelled = respelled(&live, file);
        std::fs::rename(&live, &respelled)?;
        let folder = live.parent().expect("a folder");
        let names = names_in(folder)?;

        assert!(config(&dirs.tree, blobs).unreadable_files()?.is_empty());
        let absent = dirs.tree.join("no such copy");
        assert!(!config(&dirs.tree, blobs).restore_file(file, &absent)?);

        std::fs::write(&respelled, b"cut")?;
        let listed = config(&dirs.tree, blobs).unreadable_files()?;
        assert_eq!(1, listed.len(), "{listed:?}");
        assert_eq!(respelled, listed[0].path);
        assert!(config(&dirs.tree, blobs).restore_file(file, &dirs.copy)?);
        assert_eq!(names, names_in(folder)?);
        assert_generation(&config(&dirs.tree, blobs).open()?, 1, 0..KEYS)?;
    }
    Ok(())
}

/// Beside a file that does not read, another of the same id that reads but
/// holds other content does not let the tree open, so the file is listed.
#[test]
fn unreadable_files_lists_a_file_whose_twin_holds_other_content() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        let (dirs, tree, file) = tree_with_checkpoint(blobs)?;
        drop(tree);
        let live = path_in(&dirs.tree, file);
        let twin = respelled(&live, file);
        std::fs::copy(&dirs.copy, &twin)?;
        std::fs::remove_file(&live)?;
        std::fs::write(&live, b"cut")?;
        assert!(
            config(&dirs.tree, blobs).unreadable_files()?.is_empty(),
            "an intact twin is the file",
        );

        common::corrupt_data_region(&twin)?;
        assert!(config(&dirs.tree, blobs).open().is_err());
        let listed = config(&dirs.tree, blobs).unreadable_files()?;
        assert_eq!(1, listed.len(), "blobs: {blobs}: {listed:?}");
        assert_eq!((file, &live), (listed[0].file, &listed[0].path));

        assert!(config(&dirs.tree, blobs).restore_file(file, &dirs.copy)?);
        assert_generation(&config(&dirs.tree, blobs).open()?, 1, 0..KEYS)?;
    }
    Ok(())
}

/// The closed forms refuse a tree that is open, a folder without a manifest
/// and a copy that is not there, each as what it is.
#[test]
fn restore_file_closed_tree_names_what_it_cannot_start_on() -> lsm_tree::Result<()> {
    let (dirs, tree, file) = tree_with_checkpoint(false)?;
    assert!(matches!(
        config(&dirs.tree, false).restore_file(file, &dirs.copy),
        Err(Error::Locked(_))
    ));
    assert!(matches!(
        config(&dirs.tree, false).unreadable_files(),
        Err(Error::Locked(_))
    ));
    common::corrupt_data_region(&path_in(&dirs.tree, file))?;
    let absent = dirs.tree.join("no such copy");
    assert!(matches!(
        tree.restore_file(file, &absent),
        Err(Error::Io(e)) if e.kind() == ErrorKind::NotFound
    ));
    drop(tree);

    let empty = tempfile::tempdir()?;
    assert!(matches!(
        config(empty.path(), false).unreadable_files(),
        Err(Error::Io(e)) if e.kind() == ErrorKind::NotFound
    ));

    // An interrupted `restore_pinned` is finished by itself alone.
    std::fs::write(dirs.tree.join("restoring"), b"")?;
    assert!(matches!(
        config(&dirs.tree, false).restore_file(file, &dirs.copy),
        Err(Error::Io(e)) if e.kind() == ErrorKind::InvalidData
    ));
    Ok(())
}

/// Reads running during restores finish, each with the content or with the
/// damage; none sees anything else, and those after a restore all succeed.
#[test]
fn restore_file_concurrent_reads_see_the_content_or_the_damage() -> lsm_tree::Result<()> {
    let (dirs, tree, file) = tree_with_checkpoint(false)?;
    let live = path_in(&dirs.tree, file);
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| -> lsm_tree::Result<()> {
        // Also when an assertion below unwinds: the scope joins the readers.
        let _stop = StopReaders(&done);
        for reader in 0..4 {
            let (tree, done) = (&tree, &done);
            scope.spawn(move || {
                let mut i = reader;
                while !done.load(Ordering::Relaxed) {
                    if let Ok(found) = tree.get(key(i % KEYS), SeqNo::MAX) {
                        assert_eq!(found.as_deref(), Some(value(i % KEYS, 1).as_slice()));
                    }
                    i += 7;
                }
            });
        }
        (0..30).try_for_each(|_| {
            common::corrupt_data_region(&live)?;
            assert!(tree.restore_file(file, &dirs.copy)?);
            // No stale descriptor outlives the call.
            assert_generation(&tree, 1, 0..KEYS)
        })
    })
}

/// Ends the reader loops when dropped.
struct StopReaders<'a>(&'a AtomicBool);

impl Drop for StopReaders<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

// The rest runs in memory, over layers that fail or cut the power.

const COPY: &str = "/copy";

/// The tree's folder as the config spells it, with a drive on Windows: the
/// layers tell files apart by the spelling of their paths.
fn root() -> PathBuf {
    std::path::absolute("/db").expect("a current directory")
}

fn read_all(fs: &dyn Fs, path: &Path) -> lsm_tree::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut file = fs.open(path, &FsOpenOptions::new().read(true))?;
    std::io::Read::read_to_end(&mut file, &mut bytes)?;
    Ok(bytes)
}

fn write_synced(fs: &dyn Fs, path: &Path, bytes: &[u8]) -> lsm_tree::Result<()> {
    let options = FsOpenOptions::new().write(true).create(true).truncate(true);
    let mut file = fs.open(path, &options)?;
    std::io::Write::write_all(&mut file, bytes)?;
    file.sync_all()?;
    fs.sync_directory(path.parent().expect("a folder"))?;
    Ok(())
}

/// A closed tree in memory whose first file is damaged.
struct Damaged {
    crash: CrashFs,
    fault: Arc<FaultFs<CrashFs>>,
    file: TreeFile,
    live: PathBuf,
    intact: Vec<u8>,
    damaged: Vec<u8>,
}

impl Damaged {
    fn new(blobs: bool) -> lsm_tree::Result<Self> {
        let crash = CrashFs::new(MemFs::new());
        let fault = Arc::new(FaultFs::new(crash.clone()));
        let tree = config(&root(), blobs)
            .with_shared_fs(fault.clone())
            .open()?;
        write_generation(&tree, 1, 0..KEYS);
        tree.flush_active_memtable(0)?;
        let file = only_file(&tree, blobs);
        write_generation(&tree, 2, 0..10);
        tree.flush_active_memtable(0)?;
        drop(tree);

        let live = path_in(&root(), file);
        let intact = read_all(&*fault, &live)?;
        let mut damaged = intact.clone();
        damaged[600] ^= 0xFF;
        write_synced(&*fault, &live, &damaged)?;
        write_synced(&*fault, Path::new(COPY), &intact)?;
        Ok(Self {
            crash,
            fault,
            file,
            live,
            intact,
            damaged,
        })
    }

    fn config(&self, blobs: bool) -> Config {
        config(&root(), blobs).with_shared_fs(self.fault.clone())
    }

    /// Restores the file through the open tree or the closed one's folder.
    fn restore(&self, tree: Option<&AnyTree>, blobs: bool) -> lsm_tree::Result<bool> {
        match tree {
            Some(tree) => tree.restore_file(self.file, Path::new(COPY)),
            None => self.config(blobs).restore_file(self.file, Path::new(COPY)),
        }
    }

    fn temporaries(&self) -> lsm_tree::Result<usize> {
        let folder = self.live.parent().expect("a folder");
        Ok(self
            .crash
            .read_dir(folder)?
            .iter()
            .filter(|entry| entry.file_name.contains(".healtmp-"))
            .count())
    }
}

/// A failure before the rename is an I/O error that leaves the live file
/// untouched and no temporary one.
#[test]
fn restore_file_failure_before_the_rename_leaves_the_live_file() -> lsm_tree::Result<()> {
    let refused = Fault::Error(ErrorKind::PermissionDenied);
    for open in [false, true] {
        for op in [
            FaultOp::Write,
            FaultOp::SyncAll,
            FaultOp::Rename,
            FaultOp::Open,
        ] {
            let case = Damaged::new(false)?;
            let tree = if open {
                Some(case.config(false).open()?)
            } else {
                None
            };
            let rule = FaultRule::new(op, refused);
            case.fault.injector().arm(match op {
                // The live path, which is the rename's destination.
                FaultOp::Rename => rule.on_path(case.live.to_string_lossy()),
                _ => rule.on_path(".healtmp-"),
            });
            assert!(
                matches!(
                    case.restore(tree.as_ref(), false),
                    Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied
                ),
                "{op:?}, open: {open}",
            );
            case.fault.injector().clear();
            assert_same_bytes(&case.damaged, &read_all(&case.crash, &case.live)?);
            assert_eq!(0, case.temporaries()?, "{op:?}, open: {open}");
            assert!(case.restore(tree.as_ref(), false)?);
        }
    }
    Ok(())
}

/// A bad sector in the live file is damage, a refused access is not: the one
/// is restored, the other reported with nothing changed.
#[test]
fn restore_file_live_read_failure_is_damage_unless_access_is_refused() -> lsm_tree::Result<()> {
    let case = Damaged::new(false)?;
    let on_live = |kind| {
        FaultRule::new(FaultOp::ReadAt, Fault::Error(kind)).on_path(case.live.to_string_lossy())
    };
    let injector = case.fault.injector();
    injector.arm(on_live(ErrorKind::PermissionDenied));
    assert!(matches!(
        case.restore(None, false),
        Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied
    ));
    injector.clear();
    assert_same_bytes(&case.damaged, &read_all(&case.crash, &case.live)?);

    injector.arm(on_live(ErrorKind::Other));
    assert!(case.restore(None, false)?);
    injector.clear();
    assert_same_bytes(&case.intact, &read_all(&case.crash, &case.live)?);
    Ok(())
}

/// After a failed folder sync the outcome is unknown: the new file is served
/// at once, and a repeated call settles it.
#[test]
fn restore_file_failed_folder_sync_is_settled_by_a_repeated_call() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        for open in [false, true] {
            let case = Damaged::new(blobs)?;
            let tree = if open {
                Some(case.config(blobs).open()?)
            } else {
                None
            };
            let folder = case.live.parent().expect("a folder").to_string_lossy();
            case.fault.injector().arm(
                FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
                    .on_path(folder)
                    .times(2),
            );
            for _ in 0..2 {
                match case.restore(tree.as_ref(), blobs) {
                    Err(e @ Error::RestoreOutcomeUnknown(_)) => {
                        assert!(
                            std::error::Error::source(&e).is_some(),
                            "the sync's failure is reachable",
                        );
                    }
                    other => panic!("expected RestoreOutcomeUnknown, got {other:?}"),
                }
                assert_same_bytes(&case.intact, &read_all(&case.crash, &case.live)?);
                if let Some(tree) = &tree {
                    assert_generation(tree, 1, 10..KEYS)?;
                }
            }
            assert!(
                !case.restore(tree.as_ref(), blobs)?,
                "the file is in place: only its name is settled",
            );
            drop(tree);
            case.crash.crash();
            assert_same_bytes(&case.intact, &read_all(&case.crash, &case.live)?);
        }
    }
    Ok(())
}

/// A restore stopped at any change it makes, by the process dying there or by
/// a power loss, leaves the damaged file or the intact one, and the next open
/// removes the temporary one.
#[test]
fn restore_file_stopped_at_any_change_leaves_the_old_file_or_the_intact_one() -> lsm_tree::Result<()>
{
    for blobs in [false, true] {
        for power_loss in [false, true] {
            let mut stopped_at = 0;
            let (mut kept_old, mut left_temporary) = (0, 0);
            loop {
                let case = Damaged::new(blobs)?;
                // Ordered syncs are the weakest a power loss can meet, and
                // the ones under which the simulator loses a rename as a
                // disk does: both names as they were.
                let mode = if power_loss {
                    SyncMode::Barrier
                } else {
                    SyncMode::Normal
                };
                let injector = case.fault.injector();
                let changes_before = injector.change_count();
                injector.stop_after_changes(stopped_at);
                let returned = case
                    .config(blobs)
                    .sync_mode(mode)
                    .restore_file(case.file, Path::new(COPY));
                let stopped = injector.change_count() - changes_before > stopped_at;
                if power_loss {
                    case.crash.crash();
                }
                let found = read_all(&case.crash, &case.live)?;
                assert!(
                    found == case.intact || found == case.damaged,
                    "stopped at {stopped_at}, blobs: {blobs}, power loss: {power_loss}",
                );
                if returned.is_ok() {
                    // Under ordered syncs too: nothing is owed a later one.
                    assert!(found == case.intact, "a restore that returned was lost");
                }
                kept_old += usize::from(found == case.damaged);
                left_temporary += case.temporaries()?;

                // A process of its own: the injector stopped the first for good.
                let fs: Arc<dyn Fs> = Arc::new(case.crash.clone());
                let reopened = config(&root(), blobs).with_shared_fs(fs);
                let tree = reopened.open()?;
                assert_eq!(0, case.temporaries()?, "stopped at {stopped_at}");
                tree.restore_file(case.file, Path::new(COPY))?;
                assert_generation(&tree, 2, 0..10)?;
                assert_generation(&tree, 1, 10..KEYS)?;

                if returned.is_ok() {
                    break;
                }
                // A failure of its own would never let the loop end.
                assert!(stopped, "stopped at {stopped_at}: {returned:?}");
                stopped_at += 1;
                assert!(stopped_at < 100, "a restore makes a handful of changes");
            }
            assert!(kept_old > 0, "self-check: some stops precede the rename");
            assert!(
                power_loss || left_temporary > 0,
                "self-check: some stops leave a temporary file",
            );
        }
    }
    Ok(())
}

/// The temporary file of a blob file found under another spelling of its id is
/// removed by the next open as any other is.
#[test]
fn restore_file_stopped_under_another_spelling_leaves_nothing_after_an_open() -> lsm_tree::Result<()>
{
    let case = Damaged::new(true)?;
    let respelled = respelled(&case.live, case.file);
    case.crash.rename(&case.live, &respelled)?;
    let tree = case.config(true).open()?;
    // Creating the temporary file is the last change let through.
    case.fault.injector().stop_after_changes(1);
    assert!(case.restore(Some(&tree), true).is_err());
    drop(tree);
    assert_eq!(1, case.temporaries()?, "self-check: one is left behind");

    let fs: Arc<dyn Fs> = Arc::new(case.crash.clone());
    let tree = config(&root(), true).with_shared_fs(fs).open()?;
    assert_eq!(0, case.temporaries()?);
    assert!(tree.restore_file(case.file, Path::new(COPY))?);
    assert_generation(&tree, 1, 10..KEYS)
}

/// The cost is the one file's: no other file of the tree is read, and what is
/// written is its length, once.
#[test]
fn restore_file_reads_and_writes_the_one_file() -> lsm_tree::Result<()> {
    for blobs in [false, true] {
        for open in [false, true] {
            let case = Damaged::new(blobs)?;
            let tree = if open {
                Some(case.config(blobs).open()?)
            } else {
                None
            };
            let injector = case.fault.injector();
            let mut others = 0;
            for folder in ["tables", "blobs"] {
                let folder = root().join(folder);
                if !case.crash.exists(&folder)? {
                    continue;
                }
                for entry in case.crash.read_dir(&folder)? {
                    let path = folder.join(&entry.file_name);
                    if path != case.live {
                        others += 1;
                        for op in [FaultOp::Open, FaultOp::Read, FaultOp::ReadAt] {
                            injector.arm(
                                FaultRule::new(op, Fault::Error(ErrorKind::Other))
                                    .on_path(path.to_string_lossy()),
                            );
                        }
                    }
                }
            }
            assert!(others > 0, "self-check: the tree holds other files");

            let written_before: usize = injector.writes_for("").iter().sum();
            assert!(case.restore(tree.as_ref(), blobs)?);
            let written: usize = injector.writes_for("").iter().sum();
            assert_eq!(
                case.intact.len(),
                written - written_before,
                "blobs: {blobs}, open: {open}",
            );
            injector.clear();
        }
    }
    Ok(())
}
