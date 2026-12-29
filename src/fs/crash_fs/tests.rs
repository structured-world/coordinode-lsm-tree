use super::*;
use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
use crate::io::ErrorKind;
use std::io::{Read, Seek, SeekFrom, Write};
use test_log::test;

/// Reads the full content of `path` through `fs`.
fn read(fs: &dyn Fs, path: &str) -> Vec<u8> {
    let mut file = fs
        .open(Path::new(path), &FsOpenOptions::new().read(true))
        .expect("open for read");
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).expect("read_to_end");
    buf
}

#[test]
fn synced_content_survives_crash() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"durable").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();

    fs.crash();
    assert_eq!(read(&fs, "/d/a"), b"durable");
}

/// A file whose entry a directory sync made durable is still there after a
/// power loss even when none of its bytes was ever synced: empty, the bytes
/// written since being what no sync covered. Without that directory sync it
/// is gone; a directory made durable the same way stays a directory, under a
/// barrier as under a full sync.
#[test]
fn a_file_whose_entry_was_synced_survives_empty() {
    for mode in [SyncMode::Full, SyncMode::Barrier] {
        let fs = CrashFs::new(MemFs::new());
        fs.create_dir_all(Path::new("/d")).unwrap();
        fs.sync_directory(Path::new("/")).unwrap();

        let mut kept = fs
            .open(
                Path::new("/d/kept"),
                &FsOpenOptions::new().write(true).create_new(true),
            )
            .unwrap();
        fs.create_dir(Path::new("/d/sub")).unwrap();
        fs.sync_directory_with(Path::new("/d"), mode).unwrap();
        kept.write_all(b"never synced").unwrap();
        drop(kept);
        drop(
            fs.open(
                Path::new("/d/lost"),
                &FsOpenOptions::new().write(true).create_new(true),
            )
            .unwrap(),
        );
        // A barrier's entries are durable once the device is flushed.
        fs.sync_device(Path::new("/d")).unwrap();

        fs.crash();
        assert_eq!(read(&fs, "/d/kept"), b"", "{mode:?}");
        assert!(!fs.exists(Path::new("/d/lost")).unwrap(), "{mode:?}");
        assert!(fs.metadata(Path::new("/d/sub")).unwrap().is_dir, "{mode:?}");
    }
}

/// A new file's directory entry is durable only once its directory is synced:
/// a file whose content was synced but whose directory never was is lost,
/// and a sync of another directory does not save it.
#[test]
fn a_synced_file_in_an_unsynced_directory_is_lost() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    fs.create_dir_all(Path::new("/e")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"synced").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(Path::new("/e")).unwrap();

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/a")).unwrap(),
        "a file whose directory entry was never synced does not survive a crash"
    );
}

/// Tracking folders, a folder whose entry its parent never had synced is lost
/// on a crash with everything under it, files whose bytes and entries were
/// synced and folders inside it included; a folder whose entry was synced
/// stays. Without tracking, every folder stays.
#[test]
fn a_folder_whose_entry_was_never_synced_is_lost_with_what_it_holds() {
    for tracking in [true, false] {
        let fs = CrashFs::new(MemFs::new());
        let fs = if tracking { fs.tracking_folders() } else { fs };
        fs.create_dir_all(Path::new("/d")).unwrap();
        fs.sync_directory(Path::new("/")).unwrap();
        fs.create_dir_all(Path::new("/d/sub/inner")).unwrap();
        fs.sync_directory(Path::new("/d/sub")).unwrap();
        let mut file = fs
            .open(
                Path::new("/d/sub/a"),
                &FsOpenOptions::new().write(true).create_new(true),
            )
            .unwrap();
        file.write_all(b"synced").unwrap();
        file.sync_all().unwrap();
        drop(file);
        fs.sync_directory(Path::new("/d/sub")).unwrap();

        fs.crash();
        assert!(fs.exists(Path::new("/d")).unwrap(), "tracking: {tracking}");
        assert_eq!(
            fs.exists(Path::new("/d/sub")).unwrap(),
            !tracking,
            "tracking: {tracking}"
        );
        if !tracking {
            assert_eq!(read(&fs, "/d/sub/a"), b"synced");
        }
    }
}

/// A folder's entry under a barrier sync is durable once the device is
/// flushed, and lost with the barrier without it; a folder made by one
/// `create_dir` is tracked as one made by `create_dir_all`.
#[test]
fn a_folder_entry_behind_a_barrier_needs_the_device_flush() {
    for flushed in [false, true] {
        let fs = CrashFs::new(MemFs::new()).tracking_folders();
        fs.create_dir(Path::new("/d")).unwrap();
        fs.sync_directory_with(Path::new("/"), SyncMode::Barrier)
            .unwrap();
        if flushed {
            fs.sync_device(Path::new("/")).unwrap();
        }
        fs.crash();
        assert_eq!(
            fs.exists(Path::new("/d")).unwrap(),
            flushed,
            "flushed: {flushed}"
        );
    }
}

/// A rename's new name is an entry of its own: without a sync of its
/// directory it is lost, and the old name was removed.
#[test]
fn a_rename_without_a_directory_sync_is_lost() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/src"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();
    fs.rename(Path::new("/d/src"), Path::new("/d/dst")).unwrap();

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/dst")).unwrap(),
        "a renamed-to name whose directory was not synced does not survive a crash"
    );
}

/// Every operation that makes or removes a directory entry, every write that
/// resolves the entry it lands on, and a directory sync, runs with the
/// namespace held, so none lands inside another: not a write to a file other
/// than the one it resolved, not a
/// creation between a sync's backend call and what the sync is credited
/// with, not a removal between an open's existence probe and the open, not a
/// new entry at a renamed-away path before the rename checks it. Each waits
/// while another holds the namespace.
#[test]
fn namespace_operations_wait_for_one_in_flight() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    for name in ["/d/gone", "/d/src", "/d/linked", "/d/written"] {
        let mut f = fs
            .open(
                Path::new(name),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        f.write_all(b"x").unwrap();
    }

    type Operation = (&'static str, fn(&CrashFs));
    let operations: [Operation; 9] = [
        ("directory sync", |fs| {
            fs.sync_directory(Path::new("/d")).unwrap();
        }),
        ("create", |fs| {
            fs.open(
                Path::new("/d/new"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        }),
        ("remove", |fs| fs.remove_file(Path::new("/d/gone")).unwrap()),
        ("rename", |fs| {
            fs.rename(Path::new("/d/src"), Path::new("/d/moved"))
                .unwrap();
        }),
        ("hard link", |fs| {
            fs.hard_link(Path::new("/d/linked"), Path::new("/d/link"))
                .unwrap();
        }),
        // A write resolves the entry it lands on before the backend follows
        // the same path: a symlink replaced in between would leave the
        // simulator tracking one file while the bytes went to another.
        ("write", |fs| {
            fs.open(Path::new("/d/written"), &FsOpenOptions::new().write(true))
                .unwrap();
        }),
        ("punch hole", |fs| {
            fs.punch_hole(Path::new("/d/written"), 0, 1).unwrap();
        }),
        ("truncate", |fs| {
            fs.truncate_file(Path::new("/d/written")).unwrap();
        }),
        ("directory removal", |fs| {
            fs.remove_dir_all(Path::new("/d")).unwrap();
        }),
    ];
    for (name, operation) in operations {
        let held = fs.namespace.lock();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let worker = {
            let fs = fs.clone();
            std::thread::spawn(move || {
                operation(&fs);
                done_tx.send(()).unwrap();
            })
        };
        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_millis(200))
                .is_err(),
            "{name} must wait while the namespace is held"
        );
        drop(held);
        done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("{name} proceeds once the namespace is free"));
        worker.join().unwrap();
    }
}

/// A rename onto its own path changes nothing on disk (POSIX rename(2): same
/// file, no-op), so a file that was durable before it stays durable.
#[test]
fn a_rename_onto_itself_keeps_a_durable_file() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"durable").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();
    fs.rename(Path::new("/d/a"), Path::new("/d/a")).unwrap();

    fs.crash();
    assert_eq!(read(&fs, "/d/a"), b"durable");
}

/// A rename between two hard links of one file is a no-op on a POSIX
/// filesystem (rename(2): both names refer to the same file), so both durable
/// names survive a crash.
#[cfg(unix)]
#[test]
fn a_rename_between_links_of_one_file_keeps_both_names() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let src = dir.path().join("src");
    let link = dir.path().join("link");

    let mut f = fs
        .open(&src, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"durable").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.hard_link(&src, &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    fs.rename(&link, &src).unwrap();
    assert!(
        fs.exists(&link).unwrap(),
        "the backend treated the rename as a no-op"
    );

    fs.crash();
    assert_eq!(read(&fs, src.to_str().unwrap()), b"durable");
    assert_eq!(read(&fs, link.to_str().unwrap()), b"durable");
}

/// A rename between two symlinks to one file moves the source entry over the
/// destination, as rename(2) acts on the entries and not on what they point
/// to: the destination is a new entry, lost on a crash before its directory
/// is synced.
#[cfg(unix)]
#[test]
fn a_rename_between_symlinks_to_one_file_moves_the_entry() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let target = dir.path().join("target");
    let a = dir.path().join("a");
    let b = dir.path().join("b");

    let mut f = fs
        .open(&target, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"durable").unwrap();
    f.sync_all().unwrap();
    drop(f);
    std::os::unix::fs::symlink(&target, &a).unwrap();
    std::os::unix::fs::symlink(&target, &b).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    fs.rename(&a, &b).unwrap();
    assert!(!fs.exists(&a).unwrap(), "the source entry was moved");

    fs.crash();
    assert!(
        !b.exists(),
        "a renamed-to entry whose directory was not synced does not survive a crash"
    );
    assert_eq!(read(&fs, target.to_str().unwrap()), b"durable");
}

/// Two hard links of one file share its bytes, so a sync through one name
/// makes them durable under the other: with the synced name removed, a crash
/// leaves the other name holding the synced bytes, not the ones it was linked
/// with.
#[cfg(any(unix, windows))]
#[test]
fn a_sync_through_one_hard_link_is_durable_through_the_other() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let src = dir.path().join("src");
    let link = dir.path().join("link");

    let mut f = fs
        .open(&src, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"v1").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.hard_link(&src, &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    let mut f = fs
        .open(&link, &FsOpenOptions::new().write(true).truncate(true))
        .unwrap();
    f.write_all(b"v2").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.remove_file(&link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    fs.crash();
    assert_eq!(read(&fs, src.to_str().unwrap()), b"v2");
}

/// A pre-existing file linked to a new name keeps its durable bytes under its
/// own name: a write through it that is never synced is rolled back on a
/// crash, not taken for a new file and removed.
#[cfg(any(unix, windows))]
#[test]
fn a_linked_pre_existing_file_keeps_its_durable_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let link = dir.path().join("link");
    std::fs::write(&src, b"durable").unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    fs.hard_link(&src, &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    let mut f = fs
        .open(&src, &FsOpenOptions::new().write(true).truncate(true))
        .unwrap();
    f.write_all(b"unsynced").unwrap();
    drop(f);

    fs.crash();
    assert_eq!(read(&fs, src.to_str().unwrap()), b"durable");
    assert_eq!(read(&fs, link.to_str().unwrap()), b"durable");
}

/// Removing one name of a hard-linked file keeps what the file went through:
/// an unsynced write made through the removed name is still unsynced under
/// the surviving one, so a later write through it does not take those bytes
/// for its baseline, and a crash rolls them back.
#[cfg(any(unix, windows))]
#[test]
fn removing_a_hard_link_keeps_the_file_touched() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let link = dir.path().join("link");
    std::fs::write(&src, b"durable").unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    fs.hard_link(&src, &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    let mut f = fs
        .open(&link, &FsOpenOptions::new().write(true).truncate(true))
        .unwrap();
    f.write_all(b"unsynced").unwrap();
    drop(f);
    fs.remove_file(&link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    // A write through the surviving name, never synced either.
    let f = fs
        .open(&src, &FsOpenOptions::new().write(true).append(true))
        .unwrap();
    drop(f);

    fs.crash();
    assert_eq!(read(&fs, src.to_str().unwrap()), b"durable");
}

/// Renaming another file over one name of a hard-linked file replaces that
/// name only: an unsynced write the file got through it is still unsynced
/// under the surviving name, so a crash rolls it back there.
#[cfg(any(unix, windows))]
#[test]
fn renaming_over_a_hard_link_keeps_the_file_touched() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let link = dir.path().join("link");
    let other = dir.path().join("other");
    std::fs::write(&src, b"durable").unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    fs.hard_link(&src, &link).unwrap();
    let mut f = fs
        .open(&other, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"other").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(dir.path()).unwrap();

    let mut f = fs
        .open(&link, &FsOpenOptions::new().write(true).truncate(true))
        .unwrap();
    f.write_all(b"unsynced").unwrap();
    drop(f);
    fs.rename(&other, &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    // A write through the surviving name, never synced either.
    let f = fs
        .open(&src, &FsOpenOptions::new().write(true).append(true))
        .unwrap();
    drop(f);

    fs.crash();
    assert_eq!(read(&fs, src.to_str().unwrap()), b"durable");
    assert_eq!(read(&fs, link.to_str().unwrap()), b"other");
}

/// What a [`DuringFs`] runs once, while the next removal or rename is under
/// way.
type Hook = Arc<spin::Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// A backend over a [`MemFs`] that runs a hook while a removal or a rename
/// is under way, between the two halves of the simulator's step.
struct DuringFs {
    inner: MemFs,
    hook: Hook,
}

impl DuringFs {
    fn run_hook(&self) {
        let hook = self.hook.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl Fs for DuringFs {
    fn open(&self, path: &Path, opts: &FsOpenOptions) -> io::Result<Box<dyn FsFile>> {
        self.inner.open(path, opts)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.create_dir_all(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<FsDirEntry>> {
        self.inner.read_dir(path)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.run_hook();
        self.inner.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_dir_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.run_hook();
        self.inner.rename(from, to)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        self.inner.metadata(path)
    }

    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_directory(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.inner.exists(path)
    }
}

/// A file the run never touched, removed or renamed while a barrier sync on
/// another thread queues its step first, is back when a power loss loses
/// that step: the removal or rename is ordered behind the sync, and what the
/// file held before it is kept for the crash to put back.
#[test]
fn a_step_queued_by_a_concurrent_barrier_sync_keeps_the_file_it_takes() {
    for rename in [false, true] {
        let mem = MemFs::new();
        mem.create_dir_all(Path::new("/d")).unwrap();
        mem.open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap()
        .write_all(b"A")
        .unwrap();
        let hook: Hook = Arc::default();
        let fs = CrashFs::new(DuringFs {
            inner: mem,
            hook: Arc::clone(&hook),
        });
        let mut other = fs
            .open(
                Path::new("/d/o"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        other.write_all(b"O").unwrap();
        // The other thread's sync lands while the step is under way: after
        // the simulator looked at the queue, before it records the step.
        *hook.lock() = Some(Box::new(move || {
            other.sync_all_with(SyncMode::Barrier).unwrap();
        }));
        let kept = fs.ordered_steps();
        assert_eq!(kept, 0, "self-check: nothing is queued before the step");
        if rename {
            fs.rename(Path::new("/d/a"), Path::new("/d/b")).unwrap();
        } else {
            fs.remove_file(Path::new("/d/a")).unwrap();
        }
        assert!(hook.lock().is_none(), "self-check: the sync ran");

        fs.crash_keeping(kept);
        assert_eq!(read(&fs, "/d/a"), b"A", "rename: {rename}");
    }
}

/// The removal of a name that has another hard link, issued behind a barrier
/// sync, is ordered like the sync: a power loss that loses it brings the
/// name back as a link of the same file, and one that keeps it does not. A
/// backend whose hard links are names of one file: on `MemFs` a link is a
/// copy, with no group of names to keep.
#[cfg(unix)]
#[test]
fn a_lost_removal_of_a_hard_link_brings_the_link_back() {
    for keep_all in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap().to_owned();
        let (a, b) = (format!("{root}/a"), format!("{root}/b"));
        let fs = CrashFs::new(crate::fs::StdFs);
        write_synced(&fs, &root, &a, b"A", SyncMode::Full);
        fs.hard_link(Path::new(&a), Path::new(&b)).unwrap();
        fs.sync_directory(dir.path()).unwrap();
        write_synced(&fs, &root, &format!("{root}/x"), b"X", SyncMode::Barrier);
        let kept = fs.ordered_steps();
        fs.remove_file(Path::new(&b)).unwrap();
        assert!(fs.ordered_steps() > kept, "the removal is queued");

        if keep_all {
            fs.crash_keeping(fs.ordered_steps());
            assert!(!fs.exists(Path::new(&b)).unwrap());
            assert_eq!(read(&fs, &a), b"A");
        } else {
            fs.crash_keeping(kept);
            assert_eq!(read(&fs, &b), b"A");
            assert!(
                fs.same_file(Path::new(&a), Path::new(&b)).unwrap(),
                "a link of the same file, not a copy"
            );
        }
    }
}

/// A symbolic link the run never touched, removed or renamed behind a
/// barrier sync, is back as it was when a power loss loses that step, and
/// moved when the power loss keeps it.
#[cfg(unix)]
#[test]
fn a_symlink_behind_a_lost_step_is_put_back() {
    for rename in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap().to_owned();
        let target = dir.path().join("target");
        let link = dir.path().join("link");
        let moved = dir.path().join("moved");
        std::fs::write(&target, b"T").unwrap();
        std::os::unix::fs::symlink("target", &link).unwrap();
        let build = || {
            let fs = CrashFs::new(crate::fs::StdFs);
            write_synced(&fs, &root, &format!("{root}/x"), b"X", SyncMode::Barrier);
            let kept = fs.ordered_steps();
            if rename {
                fs.rename(&link, &moved).unwrap();
            } else {
                fs.remove_file(&link).unwrap();
            }
            (fs, kept)
        };

        let (fs, kept) = build();
        fs.crash_keeping(kept);
        assert_eq!(
            fs.read_link(&link).unwrap(),
            Some(PathBuf::from("target")),
            "rename: {rename}"
        );
        assert!(!moved.exists(), "rename: {rename}");

        let (fs, _) = build();
        fs.crash_keeping(fs.ordered_steps());
        assert_eq!(fs.read_link(&link).unwrap(), None, "rename: {rename}");
        assert_eq!(
            fs.read_link(&moved).unwrap(),
            rename.then(|| PathBuf::from("target")),
            "rename: {rename}"
        );
    }
}

/// A hard link of a symlink is a second name of the symlink, not of the file
/// it points to (Linux `linkat(2)` without `AT_SYMLINK_FOLLOW`): the two
/// names hold no bytes of their own, so no durable image is kept under them.
#[cfg(target_os = "linux")]
#[test]
fn a_hard_link_of_a_symlink_keeps_no_image_under_the_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target");
    let link = dir.path().join("link");
    let alias = dir.path().join("alias");
    let fs = CrashFs::new(crate::fs::StdFs);
    let mut f = fs
        .open(&target, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"v1").unwrap();
    f.sync_all().unwrap();
    drop(f);
    std::os::unix::fs::symlink("target", &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    fs.hard_link(&link, &alias).unwrap();
    let state = fs.state.lock();
    assert!(
        !state.durable.contains_key(&link) && !state.durable.contains_key(&alias),
        "no image is kept under a symlink's names"
    );
    assert!(
        state.link_group.is_empty(),
        "the symlink's names are not grouped"
    );
}

/// A write follows as many symlinks as Linux does, `MAX_SYMLINKS`, and the
/// chain ends at the entry past the last of them; one more link than that is
/// refused, as the kernel refuses it with `ELOOP`.
#[cfg(unix)]
#[test]
fn a_write_follows_as_many_symlinks_as_linux_and_no_more() {
    let dir = tempfile::tempdir().unwrap();
    // Resolved, so that a symlink above the temporary directory (`/var` on
    // macOS) does not count towards the chain.
    let base = std::fs::canonicalize(dir.path()).unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let target = base.join("target");
    // link{i} -> link{i+1}, the last of them -> target.
    let chain = |links: usize| -> std::path::PathBuf {
        for i in 0..links {
            let next = if i + 1 == links {
                String::from("target")
            } else {
                format!("link{}-{}", links, i + 1)
            };
            std::os::unix::fs::symlink(next, base.join(format!("link{links}-{i}"))).unwrap();
        }
        base.join(format!("link{links}-0"))
    };

    let at_the_limit = chain(MAX_SYMLINKS);
    assert_eq!(fs.entry_of(&at_the_limit).unwrap(), target);
    let past_the_limit = chain(MAX_SYMLINKS + 1);
    let error = fs.entry_of(&past_the_limit).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
}

/// An open that may only create (`create_new`, `O_EXCL`) does not follow a
/// final symlink: the backend refuses an existing symlink with
/// `AlreadyExists`, whatever the link points to, a cycle included, and the
/// simulator gives that answer, not one of its own.
#[cfg(unix)]
#[test]
fn a_create_new_open_of_a_symlink_is_refused_as_existing() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    std::os::unix::fs::symlink("b", &a).unwrap();
    std::os::unix::fs::symlink("a", &b).unwrap();

    let error = fs
        .open(&a, &FsOpenOptions::new().write(true).create_new(true))
        .err()
        .expect("an existing name is refused");
    assert_eq!(error.kind(), ErrorKind::AlreadyExists);
}

/// Hard-linking a dangling symlink links the symlink itself (Linux
/// `linkat(2)` without `AT_SYMLINK_FOLLOW`): the link the backend made is
/// reported as made, though no file stands behind it to compare.
#[cfg(target_os = "linux")]
#[test]
fn hard_linking_a_dangling_symlink_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let link = dir.path().join("link");
    let alias = dir.path().join("alias");
    std::os::unix::fs::symlink("missing", &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    fs.hard_link(&link, &alias).unwrap();
    assert!(
        std::fs::symlink_metadata(&alias).is_ok(),
        "the backend made it"
    );
}

/// A rename between two hard links of one dangling symlink changes nothing
/// (rename(2): both names refer to the same file), though the link points
/// nowhere: both durable names survive a crash.
#[cfg(target_os = "linux")]
#[test]
fn a_rename_between_links_of_a_dangling_symlink_keeps_both_names() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let link = dir.path().join("link");
    let alias = dir.path().join("alias");
    std::os::unix::fs::symlink("missing", &link).unwrap();
    fs.hard_link(&link, &alias).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    fs.rename(&alias, &link).unwrap();
    assert!(
        std::fs::symlink_metadata(&alias).is_ok(),
        "the backend treated the rename as a no-op"
    );

    fs.crash();
    assert!(std::fs::symlink_metadata(&link).is_ok());
    assert!(std::fs::symlink_metadata(&alias).is_ok());
}

/// An open that creates through a dangling symlink makes the symlink's
/// target, not the symlink: the target is the new entry, lost on a crash
/// before its directory is synced, and the symlink, already durable, stays.
#[cfg(unix)]
#[test]
fn a_create_through_a_dangling_symlink_makes_its_target() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let link = dir.path().join("link");
    let target = dir.path().join("target");
    std::os::unix::fs::symlink("target", &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    let mut f = fs
        .open(&link, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    assert!(target.exists(), "the open created the target");

    fs.crash();
    assert!(
        std::fs::symlink_metadata(&link).is_ok(),
        "the durable symlink survives"
    );
    assert!(
        !target.exists(),
        "a created entry whose directory was not synced does not survive a crash"
    );

    // Once the directory is synced, the created target is durable.
    let mut f = fs
        .open(&link, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(dir.path()).unwrap();
    fs.crash();
    assert_eq!(read(&fs, target.to_str().unwrap()), b"data");
}

/// A file named through a symlinked directory is the file named through the
/// real one: an entry made through either spelling is made durable by a sync
/// of the directory under either, and an unsynced write through one is not
/// taken for the baseline by a later write through the other.
#[cfg(unix)]
#[test]
fn a_symlinked_directory_names_the_files_of_the_real_one() {
    let dir = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(dir.path()).unwrap();
    let real = base.join("real");
    let alias = base.join("alias");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink("real", &alias).unwrap();
    std::fs::write(real.join("old"), b"v1").unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);

    let mut f = fs
        .open(
            &alias.join("new"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(&real).unwrap();

    let mut f = fs
        .open(
            &alias.join("old"),
            &FsOpenOptions::new().write(true).truncate(true),
        )
        .unwrap();
    f.write_all(b"v2").unwrap();
    drop(f);
    let f = fs
        .open(
            &real.join("old"),
            &FsOpenOptions::new().write(true).append(true),
        )
        .unwrap();
    drop(f);
    assert_eq!(
        fs.state
            .lock()
            .durable
            .get(&real.join("old"))
            .map(Vec::as_slice),
        Some(&b"v1"[..]),
        "the unsynced write through the symlinked directory is not a baseline"
    );

    fs.crash();
    assert_eq!(read(&fs, real.join("new").to_str().unwrap()), b"data");
    assert_eq!(read(&fs, real.join("old").to_str().unwrap()), b"v1");
}

/// A path through `..` names the file the backend resolves it to: an entry
/// made as `sub/../d/f` is the entry `d/f`, made durable by a sync of `d`,
/// and a sync through that spelling is durable under every hard link of the
/// file.
#[cfg(unix)]
#[test]
fn a_dot_dot_spelling_names_the_file_it_resolves_to() {
    let dir = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(dir.path()).unwrap();
    let d = base.join("d");
    let sub = base.join("sub");
    std::fs::create_dir(&d).unwrap();
    std::fs::create_dir(&sub).unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);

    let mut f = fs
        .open(
            &sub.join("../d/f"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"v1").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.hard_link(&d.join("f"), &d.join("link")).unwrap();
    fs.sync_directory(&d).unwrap();

    let mut f = fs
        .open(
            &sub.join("../d/f"),
            &FsOpenOptions::new().write(true).truncate(true),
        )
        .unwrap();
    f.write_all(b"v2").unwrap();
    f.sync_all().unwrap();
    drop(f);
    assert_eq!(
        fs.state
            .lock()
            .durable
            .get(&d.join("link"))
            .map(Vec::as_slice),
        Some(&b"v2"[..]),
        "a sync through another spelling is durable under the hard link"
    );

    fs.crash();
    assert_eq!(read(&fs, d.join("f").to_str().unwrap()), b"v2");
    assert_eq!(read(&fs, d.join("link").to_str().unwrap()), b"v2");
}

/// What a sync covered is told through a symlink as through the file it points
/// to. Guards against looking the content up under the link's own name, which
/// no sync is recorded under.
#[cfg(unix)]
#[test]
fn synced_content_through_a_symlink_is_that_of_its_target() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let target = dir.path().join("target");
    let link = dir.path().join("link");
    std::os::unix::fs::symlink("target", &link).unwrap();

    let mut f = fs
        .open(&link, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();

    for name in [&target, &link] {
        assert_eq!(
            fs.synced_content(name).as_deref(),
            Some(&b"data"[..]),
            "{}",
            name.display()
        );
    }
}

/// A sync through a handle opened only for reading is as durable as any:
/// opened through a symlink, it makes the file the link points to durable,
/// and removing the link afterwards keeps that.
#[cfg(unix)]
#[test]
fn a_read_only_sync_through_a_symlink_makes_its_target_durable() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let target = dir.path().join("target");
    let link = dir.path().join("link");

    let mut f = fs
        .open(&target, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"data").unwrap();
    drop(f);
    std::os::unix::fs::symlink("target", &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    let f = fs.open(&link, &FsOpenOptions::new().read(true)).unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.remove_file(&link).unwrap();
    fs.sync_directory(dir.path()).unwrap();

    fs.crash();
    assert_eq!(read(&fs, target.to_str().unwrap()), b"data");
}

/// A directory is the one the backend reaches, whatever the spelling: on a
/// filesystem that ignores case, a sync of `D` covers an entry made in `d`.
#[test]
fn a_sync_of_a_differently_cased_directory_covers_its_entries() {
    let dir = tempfile::tempdir().unwrap();
    let lower = dir.path().join("d");
    let upper = dir.path().join("D");
    std::fs::create_dir(&lower).unwrap();
    if !upper.exists() {
        // A case-sensitive filesystem: `D` is another directory.
        return;
    }
    let fs = CrashFs::new(crate::fs::StdFs);

    let mut f = fs
        .open(
            &lower.join("f"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(&upper).unwrap();

    fs.crash();
    assert_eq!(read(&fs, lower.join("f").to_str().unwrap()), b"data");
}

/// A rename that changes only the case of a name is a rename, even where the
/// filesystem still finds the old spelling: its new entry is lost on a crash
/// before its directory is synced, as any rename's is.
#[test]
fn a_rename_that_changes_only_the_case_is_a_rename() {
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join("probe");
    std::fs::write(&probe, b"").unwrap();
    if !dir.path().join("PROBE").exists() {
        // A case-sensitive filesystem: the two spellings are two files.
        return;
    }
    let fs = CrashFs::new(crate::fs::StdFs);
    let upper = dir.path().join("Foo");
    let lower = dir.path().join("foo");
    let mut f = fs
        .open(&upper, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(dir.path()).unwrap();

    fs.rename(&upper, &lower).unwrap();
    assert!(
        fs.state
            .lock()
            .pending_entries
            .contains(&fs.name_of(&lower).unwrap()),
        "the new spelling is an entry its directory has not made durable"
    );
}

/// A rename from another case of an existing name to that name changes
/// nothing on a filesystem that ignores case: the durable file survives a
/// crash under its name.
#[test]
fn a_rename_from_another_case_onto_the_same_name_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join("probe");
    std::fs::write(&probe, b"").unwrap();
    if !dir.path().join("PROBE").exists() {
        // A case-sensitive filesystem: the two spellings are two files.
        return;
    }
    let fs = CrashFs::new(crate::fs::StdFs);
    let name = dir.path().join("Foo");
    let mut f = fs
        .open(&name, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(dir.path()).unwrap();

    fs.rename(&dir.path().join("FOO"), &name).unwrap();

    fs.crash();
    assert_eq!(read(&fs, name.to_str().unwrap()), b"data");
}

/// A backend that does not resolve `..` keeps a name through it as a name of
/// its own: `MemFs` holds `/d/../a` apart from `/a`, so the simulator tracks
/// it under that spelling and a crash makes no file at `/a`.
#[test]
fn a_dot_dot_name_stays_literal_on_a_backend_that_keeps_it() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d/..")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/../a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d/..")).unwrap();

    fs.crash();
    assert_eq!(read(&fs, "/d/../a"), b"data");
    assert!(!fs.exists(Path::new("/a")).unwrap());
}

/// A fault layer composes above the simulator, so the probes the simulator
/// makes for its own bookkeeping see the disk: a fault that makes the source
/// look absent to the caller does not turn a rename between two links of one
/// file into a move, and both durable names survive a crash.
#[cfg(unix)]
#[test]
fn a_fault_above_the_simulator_leaves_a_no_op_rename_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let crash = CrashFs::new(crate::fs::StdFs);
    let fs = FaultFs::new(crash.clone());
    let injector = fs.injector();
    let src = dir.path().join("src");
    let link = dir.path().join("link");

    let mut f = fs
        .open(&src, &FsOpenOptions::new().write(true).create(true))
        .unwrap();
    f.write_all(b"durable").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.hard_link(&src, &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    injector.arm(
        FaultRule::new(FaultOp::Metadata, Fault::Error(ErrorKind::Other))
            .on_path(link.display().to_string()),
    );
    fs.rename(&link, &src).unwrap();
    injector.clear();

    crash.crash();
    assert_eq!(read(&crash, src.to_str().unwrap()), b"durable");
    assert_eq!(read(&crash, link.to_str().unwrap()), b"durable");
}

#[test]
fn unsynced_tail_is_rolled_back() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"durable").unwrap();
    f.sync_all().unwrap();
    // Append more, but never sync: this tail must vanish on crash.
    f.write_all(b"+volatile").unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();

    fs.crash();
    assert_eq!(
        read(&fs, "/d/a"),
        b"durable",
        "only the bytes durable at the last fsync survive"
    );
}

#[test]
fn never_synced_file_vanishes_on_crash() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/ghost"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"never synced").unwrap();
    drop(f);

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/ghost")).unwrap(),
        "a file written but never fsynced does not survive a crash"
    );
}

#[test]
fn re_sync_advances_the_durable_image() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let opts = FsOpenOptions::new().write(true).create(true).truncate(true);

    let mut f = fs.open(Path::new("/d/a"), &opts).unwrap();
    f.write_all(b"v1").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();

    let mut f = fs.open(Path::new("/d/a"), &opts).unwrap();
    f.write_all(b"v2-longer").unwrap();
    f.sync_all().unwrap();
    drop(f);

    let mut f = fs.open(Path::new("/d/a"), &opts).unwrap();
    f.write_all(b"v3-unsynced").unwrap();
    drop(f);

    fs.crash();
    assert_eq!(
        read(&fs, "/d/a"),
        b"v2-longer",
        "crash rolls back to the most recent synced image, not the first"
    );
}

#[test]
fn unsynced_truncate_is_rolled_back() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"12345").unwrap();
    f.sync_all().unwrap();
    // Shrink without syncing: the truncate must not be durable.
    f.set_len(2).unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();

    fs.crash();
    assert_eq!(
        read(&fs, "/d/a"),
        b"12345",
        "an un-synced truncate is undone, restoring the synced length"
    );
}

#[test]
fn rename_carries_the_durable_image() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/src"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);

    fs.rename(Path::new("/d/src"), Path::new("/d/dst")).unwrap();
    fs.sync_directory(Path::new("/d")).unwrap();

    // Append to the renamed file without syncing.
    let mut f = fs
        .open(
            Path::new("/d/dst"),
            &FsOpenOptions::new().write(true).append(true),
        )
        .unwrap();
    f.write_all(b"+more").unwrap();
    drop(f);

    fs.crash();
    assert_eq!(
        read(&fs, "/d/dst"),
        b"data",
        "the durable image follows the rename; the un-synced append is undone"
    );
    assert!(
        !fs.exists(Path::new("/d/src")).unwrap(),
        "the renamed-away source does not reappear after a crash"
    );
}

#[test]
fn delegates_the_full_surface_transparently() {
    // With no crash invoked, CrashFs must be a faithful pass-through to its
    // inner backend across the whole Fs / FsFile surface. Exercises every
    // delegating method so a regression in any forward is caught.
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    fs.create_dir(Path::new("/d/sub")).unwrap();

    // Open + the full FsFile surface.
    let mut f = fs
        .open(
            Path::new("/d/f"),
            &FsOpenOptions::new().read(true).write(true).create(true),
        )
        .unwrap();
    f.write_all(b"hello world").unwrap();
    f.flush().unwrap();
    f.sync_data().unwrap();
    f.sync_all().unwrap();
    f.sync_data_with(SyncMode::Normal).unwrap();
    f.sync_all_with(SyncMode::Full).unwrap();
    assert_eq!(f.seek(SeekFrom::Start(0)).unwrap(), 0);
    let mut buf = [0u8; 5];
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 5);
    assert_eq!(&buf, b"hello");
    assert_eq!(FsFile::metadata(&*f).unwrap().len, 11);
    f.set_len(11).unwrap();
    f.hint(FileHint::Sequential).unwrap();
    // MemFs is single-process: the lock is vacuous but must still delegate.
    assert!(f.try_lock_exclusive().unwrap());
    f.lock_exclusive().unwrap();
    drop(f);

    // Fs-level metadata / existence / listing.
    assert_eq!(fs.metadata(Path::new("/d/f")).unwrap().len, 11);
    assert!(fs.exists(Path::new("/d/f")).unwrap());
    assert!(!fs.exists(Path::new("/d/missing")).unwrap());
    assert!(!fs.read_dir(Path::new("/d")).unwrap().is_empty());

    // Directory + whole-file sync.
    fs.sync_directory(Path::new("/d")).unwrap();
    fs.sync_directory_with(Path::new("/d"), SyncMode::Full)
        .unwrap();

    // Identity / capability probes forward to the inner backend.
    assert!(fs.backend_id().is_some());
    // `inner()` hands back the wrapped backend (used to reopen after a crash).
    assert_eq!(fs.inner().backend_id(), fs.backend_id());
    let _ = fs.volume_id(Path::new("/d"));
    assert!(fs.capabilities(Path::new("/d")).punch_hole);
    assert_eq!(fs.available_space(Path::new("/d")).unwrap(), u64::MAX);

    // Copy-style operations (MemFs implements link/reflink as byte copies).
    fs.hard_link(Path::new("/d/f"), Path::new("/d/link"))
        .unwrap();
    assert_eq!(read(&fs, "/d/link"), b"hello world");
    fs.reflink_file(Path::new("/d/f"), Path::new("/d/clone"))
        .unwrap();
    assert_eq!(read(&fs, "/d/clone"), b"hello world");

    // Best-effort capability hooks: MemFs leaves the defaults (no-op / unsupported).
    fs.try_disable_cow(Path::new("/d/f")).unwrap();
    fs.punch_hole(Path::new("/d/f"), 0, 4).unwrap();
    let _ = fs.hard_link_count(Path::new("/d/f"));

    // Truncate-to-zero reclaim + removal.
    fs.truncate_file(Path::new("/d/clone")).unwrap();
    assert_eq!(fs.metadata(Path::new("/d/clone")).unwrap().len, 0);
    fs.remove_file(Path::new("/d/link")).unwrap();
    assert!(!fs.exists(Path::new("/d/link")).unwrap());
}

#[test]
fn pre_existing_contents_are_treated_as_durable() {
    // A file that already exists when the wrapper is created is "already
    // durable" per the contract: opening it for an unsynced write and crashing
    // must roll it back to its original bytes, not remove it.
    let mem = MemFs::new();
    mem.create_dir_all(Path::new("/d")).unwrap();
    {
        let mut f = mem
            .open(
                Path::new("/d/pre"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        f.write_all(b"original").unwrap();
    }
    let fs = CrashFs::new(mem);

    let mut f = fs
        .open(
            Path::new("/d/pre"),
            &FsOpenOptions::new().write(true).append(true),
        )
        .unwrap();
    f.write_all(b"+unsynced").unwrap();
    drop(f);

    fs.crash();
    assert_eq!(
        read(&fs, "/d/pre"),
        b"original",
        "a pre-existing file rolls back to its initial contents, not removed"
    );
}

#[test]
fn rename_over_synced_destination_does_not_resurrect_it() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    // Synced destination holding "old".
    let mut dst = fs
        .open(
            Path::new("/d/dst"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    dst.write_all(b"old").unwrap();
    dst.sync_all().unwrap();
    drop(dst);

    // Unsynced source, then replace the destination with it.
    let mut src = fs
        .open(
            Path::new("/d/src"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    src.write_all(b"new").unwrap();
    drop(src);
    fs.rename(Path::new("/d/src"), Path::new("/d/dst")).unwrap();

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/dst")).unwrap(),
        "an unsynced rename over a synced destination does not crash back to the stale destination"
    );
}

#[test]
fn remove_dir_all_clears_crash_state_under_the_directory() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut f = fs
        .open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"A").unwrap();
    f.sync_all().unwrap();
    drop(f);

    fs.remove_dir_all(Path::new("/d")).unwrap();

    // crash() must not resurrect (or panic recreating) a file whose directory
    // was removed.
    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/a")).unwrap(),
        "a file under a removed directory is not resurrected by crash()"
    );
}

#[test]
fn hard_linked_durable_file_rolls_back_not_removed() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut src = fs
        .open(
            Path::new("/d/src"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    src.write_all(b"data").unwrap();
    src.sync_all().unwrap();
    drop(src);

    fs.hard_link(Path::new("/d/src"), Path::new("/d/link"))
        .unwrap();
    fs.sync_directory(Path::new("/d")).unwrap();

    // Open the durable copy for an unsynced write, then crash.
    let mut l = fs
        .open(
            Path::new("/d/link"),
            &FsOpenOptions::new().write(true).append(true),
        )
        .unwrap();
    l.write_all(b"+x").unwrap();
    drop(l);

    fs.crash();
    assert_eq!(
        read(&fs, "/d/link"),
        b"data",
        "a hard-linked durable copy rolls back to the linked bytes, not removed"
    );
}

#[test]
fn reflinked_durable_file_rolls_back_not_removed() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    let mut src = fs
        .open(
            Path::new("/d/src"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    src.write_all(b"data").unwrap();
    src.sync_all().unwrap();
    drop(src);

    fs.reflink_file(Path::new("/d/src"), Path::new("/d/clone"))
        .unwrap();
    fs.sync_directory(Path::new("/d")).unwrap();

    let mut c = fs
        .open(
            Path::new("/d/clone"),
            &FsOpenOptions::new().write(true).append(true),
        )
        .unwrap();
    c.write_all(b"+x").unwrap();
    drop(c);

    fs.crash();
    assert_eq!(
        read(&fs, "/d/clone"),
        b"data",
        "a reflinked durable copy rolls back to the cloned bytes, not removed"
    );
}

#[test]
fn hard_linked_pre_existing_untouched_source_survives_crash() {
    // A hard link whose source already existed when the wrapper was created
    // (durable on disk, but never touched through CrashFs this run) must survive
    // a crash carrying the source's bytes. The copy was made from durable
    // content, so crash() must restore it, not remove it as if un-synced.
    let mem = MemFs::new();
    mem.create_dir_all(Path::new("/d")).unwrap();
    {
        let mut f = mem
            .open(
                Path::new("/d/src"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        f.write_all(b"durable").unwrap();
    }
    let fs = CrashFs::new(mem);

    // Source is pre-existing and never touched through the wrapper, so it has
    // no captured durable image yet; the link must still inherit its baseline.
    fs.hard_link(Path::new("/d/src"), Path::new("/d/link"))
        .unwrap();
    fs.sync_directory(Path::new("/d")).unwrap();

    fs.crash();
    assert!(
        fs.exists(Path::new("/d/link")).unwrap(),
        "a hard link from a pre-existing durable source must not be removed on crash"
    );
    assert_eq!(
        read(&fs, "/d/link"),
        b"durable",
        "the hard link rolls back to the source's durable bytes"
    );
}

#[test]
fn reflinked_pre_existing_untouched_source_survives_crash() {
    // Reflink counterpart: a clone of a pre-existing durable source (never
    // touched through the wrapper) must survive a crash with the source's bytes.
    let mem = MemFs::new();
    mem.create_dir_all(Path::new("/d")).unwrap();
    {
        let mut f = mem
            .open(
                Path::new("/d/src"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        f.write_all(b"durable").unwrap();
    }
    let fs = CrashFs::new(mem);

    fs.reflink_file(Path::new("/d/src"), Path::new("/d/clone"))
        .unwrap();
    fs.sync_directory(Path::new("/d")).unwrap();

    fs.crash();
    assert!(
        fs.exists(Path::new("/d/clone")).unwrap(),
        "a reflink from a pre-existing durable source must not be removed on crash"
    );
    assert_eq!(
        read(&fs, "/d/clone"),
        b"durable",
        "the reflink rolls back to the source's durable bytes"
    );
}

// The `# Panics` contract: crash() surfaces an inner-backend failure loudly
// rather than silently under-testing recovery. Driven by wrapping a FaultFs as
// the inner backend and failing the operation crash() performs.

#[test]
#[should_panic(expected = "removing un-synced")]
fn crash_panics_when_removing_an_unsynced_file_fails() {
    let fault = FaultFs::new(MemFs::new());
    let inj = fault.injector();
    let fs = CrashFs::from_shared(Arc::new(fault));
    fs.create_dir_all(Path::new("/d")).unwrap();
    // Unsynced file: touched, no durable image -> crash() takes the remove path.
    let mut f = fs
        .open(
            Path::new("/d/ghost"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"x").unwrap();
    drop(f);
    // Make the inner remove fail with a non-NotFound error.
    inj.arm(FaultRule::new(
        FaultOp::RemoveFile,
        Fault::Error(ErrorKind::Other),
    ));
    fs.crash();
}

#[test]
#[should_panic(expected = "reopening")]
fn crash_panics_when_restore_open_fails() {
    let fault = FaultFs::new(MemFs::new());
    let inj = fault.injector();
    let fs = CrashFs::from_shared(Arc::new(fault));
    fs.create_dir_all(Path::new("/d")).unwrap();
    let mut f = fs
        .open(
            Path::new("/d/f"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap(); // durable image recorded
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();
    // The rollback reopen now fails.
    inj.arm(FaultRule::new(
        FaultOp::Open,
        Fault::Error(ErrorKind::Other),
    ));
    fs.crash();
}

#[test]
#[should_panic(expected = "rewriting durable image")]
fn crash_panics_when_restore_write_fails() {
    let fault = FaultFs::new(MemFs::new());
    let inj = fault.injector();
    let fs = CrashFs::from_shared(Arc::new(fault));
    fs.create_dir_all(Path::new("/d")).unwrap();
    let mut f = fs
        .open(
            Path::new("/d/f"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"data").unwrap();
    f.sync_all().unwrap();
    drop(f);
    fs.sync_directory(Path::new("/d")).unwrap();
    // Rollback reopen succeeds (Open not armed), but the rewrite fails.
    inj.arm(FaultRule::new(
        FaultOp::Write,
        Fault::Error(ErrorKind::Other),
    ));
    fs.crash();
}

/// A name a lost removal brings back is a link again or the crash fails: a
/// link the backend refuses must not pass for a restored one.
#[cfg(any(unix, windows))]
#[test]
#[should_panic(expected = "crash(): linking")]
fn crash_panics_when_linking_a_restored_name_fails() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fault = FaultFs::new(crate::fs::StdFs);
    let inj = fault.injector();
    let fs = CrashFs::new(fault);
    let [a, b, x] = ["a", "b", "x"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, a.to_str().unwrap(), b"A", SyncMode::Normal);
    fs.hard_link(&a, &b).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    write_synced(&fs, folder, x.to_str().unwrap(), b"X", SyncMode::Barrier);
    fs.remove_file(&b).unwrap();
    inj.arm(FaultRule::new(
        FaultOp::HardLink,
        Fault::Error(ErrorKind::Other),
    ));
    fs.crash();
}

#[test]
fn baseline_read_failure_surfaces_from_open() {
    // A failed baseline read must NOT be swallowed into "no durable image" (which
    // would later remove a pre-existing file on crash); it must surface from open().
    let fault = FaultFs::new(MemFs::new());
    let inj = fault.injector();
    fault.create_dir_all(Path::new("/d")).unwrap();
    {
        let mut f = fault
            .open(
                Path::new("/d/pre"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        std::io::Write::write_all(&mut f, b"original").unwrap();
    }
    let fs = CrashFs::from_shared(Arc::new(fault));

    // Fail the baseline read (FsFile::read) on the first write-open of the file.
    inj.arm(FaultRule::new(
        FaultOp::Read,
        Fault::Error(ErrorKind::Other),
    ));
    assert!(
        fs.open(
            Path::new("/d/pre"),
            &FsOpenOptions::new().write(true).append(true),
        )
        .is_err(),
        "a failed baseline read surfaces from open(), it is not silently dropped"
    );
}

/// A hard link the backend made is a new entry even when reading its source's
/// baseline then fails: its directory was never synced, so a crash removes it
/// rather than keeping an entry the simulator never recorded.
#[test]
fn a_hard_link_whose_baseline_read_fails_does_not_survive_a_crash() {
    let fault = FaultFs::new(MemFs::new());
    let inj = fault.injector();
    fault.create_dir_all(Path::new("/d")).unwrap();
    {
        let mut f = fault
            .open(
                Path::new("/d/pre"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        std::io::Write::write_all(&mut f, b"original").unwrap();
    }
    let fs = CrashFs::from_shared(Arc::new(fault));

    // The link is made; reading the untouched source's baseline then fails.
    inj.arm(FaultRule::new(
        FaultOp::Read,
        Fault::Error(ErrorKind::Other),
    ));
    assert!(
        fs.hard_link(Path::new("/d/pre"), Path::new("/d/link"))
            .is_err()
    );
    assert!(
        fs.exists(Path::new("/d/link")).unwrap(),
        "the backend made it"
    );

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/link")).unwrap(),
        "an entry whose directory was never synced does not survive a crash"
    );
}

#[test]
fn hard_link_of_unsynced_source_does_not_survive_crash() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    // Never-synced source.
    let mut f = fs
        .open(
            Path::new("/d/src"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"unsynced").unwrap();
    drop(f);
    // Link it without ever syncing or opening the destination.
    fs.hard_link(Path::new("/d/src"), Path::new("/d/link"))
        .unwrap();

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/link")).unwrap(),
        "a link to a never-synced source carries no durable image and is removed on crash"
    );
}

#[test]
fn reflink_of_unsynced_source_does_not_survive_crash() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    let mut f = fs
        .open(
            Path::new("/d/src"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"unsynced").unwrap();
    drop(f);
    fs.reflink_file(Path::new("/d/src"), Path::new("/d/clone"))
        .unwrap();

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/clone")).unwrap(),
        "a reflink of a never-synced source carries no durable image and is removed on crash"
    );
}

#[test]
fn reopening_an_unsynced_file_does_not_promote_it_to_durable() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    let mut f = fs
        .open(
            Path::new("/d/f"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    f.write_all(b"unsynced").unwrap();
    drop(f);
    // Re-open for writing WITHOUT syncing: the un-synced bytes must not be
    // captured as a durable baseline.
    drop(
        fs.open(Path::new("/d/f"), &FsOpenOptions::new().write(true))
            .unwrap(),
    );

    fs.crash();
    assert!(
        !fs.exists(Path::new("/d/f")).unwrap(),
        "re-opening a never-synced file does not promote its un-synced bytes to durable"
    );
}

#[test]
fn independent_files_have_independent_durability() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();

    // a: synced. b: not synced.
    let mut a = fs
        .open(
            Path::new("/d/a"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    a.write_all(b"A").unwrap();
    a.sync_all().unwrap();
    drop(a);

    let mut b = fs
        .open(
            Path::new("/d/b"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    b.write_all(b"B").unwrap();
    drop(b);
    fs.sync_directory(Path::new("/d")).unwrap();

    fs.crash();
    assert_eq!(read(&fs, "/d/a"), b"A", "synced file survives");
    // The directory sync made b's entry durable, not its bytes.
    assert_eq!(
        read(&fs, "/d/b"),
        b"",
        "the un-synced sibling loses its bytes independently"
    );
}

/// Writes `content` to the new file `path` and syncs it and its directory
/// `dir` under `mode`.
fn write_synced(fs: &CrashFs, dir: &str, path: &str, content: &[u8], mode: SyncMode) {
    let mut file = fs
        .open(
            Path::new(path),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    file.write_all(content).unwrap();
    file.sync_all_with(mode).unwrap();
    drop(file);
    fs.sync_directory_with(Path::new(dir), mode).unwrap();
}

/// A barrier keeps writes in order but makes none durable: a power loss
/// before the device is flushed loses what it synced.
#[test]
fn a_barrier_sync_is_lost_without_a_device_flush() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Barrier);

    assert_eq!(
        fs.ordered_steps(),
        2,
        "the file sync and the directory sync"
    );
    fs.crash();
    assert!(!fs.exists(Path::new("/d/a")).unwrap());
}

/// A device flush makes durable everything synced on the device before it.
#[test]
fn a_device_flush_makes_the_barrier_syncs_durable() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Barrier);
    fs.sync_device(Path::new("/d")).unwrap();

    assert_eq!(fs.ordered_steps(), 0);
    fs.crash();
    assert_eq!(read(&fs, "/d/a"), b"A");
}

/// A power loss keeps a prefix of the barrier syncs, in the order they were
/// issued: a file synced after another never survives without it.
#[test]
fn a_crash_keeps_a_prefix_of_the_barrier_syncs() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Barrier);
    write_synced(&fs, "/d", "/d/b", b"B", SyncMode::Barrier);

    // The first file and its entry, not the second.
    fs.crash_keeping(2);
    assert_eq!(read(&fs, "/d/a"), b"A");
    assert!(!fs.exists(Path::new("/d/b")).unwrap());
}

/// A full sync flushes the device cache with everything ordered before it.
#[test]
fn a_full_sync_makes_the_earlier_barrier_syncs_durable() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Barrier);
    write_synced(&fs, "/d", "/d/b", b"B", SyncMode::Full);

    fs.crash();
    assert_eq!(read(&fs, "/d/a"), b"A");
    assert_eq!(read(&fs, "/d/b"), b"B");
}

/// The content a barrier synced follows its file through a rename, and a
/// removed file takes what was ordered for it along.
#[test]
fn a_barrier_sync_follows_a_rename_and_goes_with_a_removal() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/tmp", b"T", SyncMode::Barrier);
    fs.rename(Path::new("/d/tmp"), Path::new("/d/current"))
        .unwrap();
    fs.sync_directory_with(Path::new("/d"), SyncMode::Barrier)
        .unwrap();
    write_synced(&fs, "/d", "/d/gone", b"G", SyncMode::Barrier);
    fs.remove_file(Path::new("/d/gone")).unwrap();
    fs.sync_device(Path::new("/d")).unwrap();

    fs.crash();
    assert_eq!(read(&fs, "/d/current"), b"T");
    assert!(!fs.exists(Path::new("/d/tmp")).unwrap());
    assert!(!fs.exists(Path::new("/d/gone")).unwrap());
}

/// A barrier orders the removal of a durable file behind the syncs before it:
/// a power loss that loses one of them loses the removal too, and one that
/// keeps them all keeps the removal.
#[test]
fn a_removal_behind_a_lost_barrier_sync_is_lost_with_it() {
    let removed_after = |kept: usize| {
        let fs = CrashFs::new(MemFs::new());
        fs.create_dir_all(Path::new("/d")).unwrap();
        write_synced(&fs, "/d", "/d/old", b"O", SyncMode::Full);
        write_synced(&fs, "/d", "/d/new", b"N", SyncMode::Barrier);
        fs.remove_file(Path::new("/d/old")).unwrap();
        assert_eq!(fs.ordered_steps(), 3, "two syncs and the removal");
        fs.crash_keeping(kept);
        fs.exists(Path::new("/d/old")).unwrap()
    };
    assert!(removed_after(0), "nothing kept: the old file stays");
    assert!(removed_after(2), "the syncs kept, the removal lost");
    assert!(!removed_after(3), "everything kept: the removal too");
}

/// A file a barrier synced and that was removed before the device was
/// flushed exists only in the queue: a power loss keeps it exactly when it
/// keeps its syncs and loses its removal, and keeps the removal too when it
/// keeps everything.
#[test]
fn a_removal_of_a_file_only_the_queue_holds_is_ordered_behind_its_syncs() {
    let exists_after = |kept: usize| {
        let fs = CrashFs::new(MemFs::new());
        fs.create_dir_all(Path::new("/d")).unwrap();
        write_synced(&fs, "/d", "/d/f", b"F", SyncMode::Barrier);
        fs.remove_file(Path::new("/d/f")).unwrap();
        assert_eq!(fs.ordered_steps(), 3, "two syncs and the removal");
        fs.crash_keeping(kept);
        fs.exists(Path::new("/d/f"))
            .unwrap()
            .then(|| read(&fs, "/d/f"))
    };
    assert_eq!(exists_after(0), None, "nothing kept: never there");
    assert_eq!(exists_after(1), None, "its entry lost: gone with it");
    assert_eq!(
        exists_after(2),
        Some(b"F".to_vec()),
        "its syncs kept, the removal lost"
    );
    assert_eq!(exists_after(3), None, "everything kept: removed");
}

/// A file made under the name of one removed behind a barrier sync is lost
/// with that removal when a power loss keeps neither: the old file stays,
/// with its old bytes, rather than the name going missing.
#[test]
fn a_name_remade_behind_a_lost_removal_keeps_the_old_file() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/old", b"O", SyncMode::Full);
    write_synced(&fs, "/d", "/d/new", b"N", SyncMode::Barrier);
    fs.remove_file(Path::new("/d/old")).unwrap();
    write_synced(&fs, "/d", "/d/old", b"R", SyncMode::Barrier);

    // The first two syncs kept, the removal and all after it lost.
    fs.crash_keeping(2);
    assert_eq!(read(&fs, "/d/old"), b"O");
}

/// A file made under the name of one removed behind a barrier sync, and then
/// renamed away, takes only what came after the removal along: a power loss
/// that loses the removal brings the old file back under its name, and the
/// renamed one, never synced into its folder, is gone.
#[test]
fn a_rename_of_a_name_remade_behind_a_lost_removal_leaves_the_old_file() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/old", b"O", SyncMode::Full);
    write_synced(&fs, "/d", "/d/new", b"N", SyncMode::Barrier);
    fs.remove_file(Path::new("/d/old")).unwrap();
    write_synced(&fs, "/d", "/d/old", b"R", SyncMode::Barrier);
    fs.rename(Path::new("/d/old"), Path::new("/d/moved"))
        .unwrap();

    // The first two syncs kept, the removal and all after it lost.
    fs.crash_keeping(2);
    assert_eq!(read(&fs, "/d/old"), b"O");
    assert!(!fs.exists(Path::new("/d/moved")).unwrap());
}

/// A rename onto a name whose removal is queued behind a barrier sync is
/// ordered behind that removal: a power loss that loses the removal leaves
/// both files as they were.
#[test]
fn a_rename_onto_a_name_removed_behind_a_lost_barrier_leaves_both_files() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Full);
    write_synced(&fs, "/d", "/d/b", b"B", SyncMode::Full);
    write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
    fs.remove_file(Path::new("/d/a")).unwrap();
    fs.rename(Path::new("/d/b"), Path::new("/d/a")).unwrap();

    // The first two syncs kept, the removal and all after it lost.
    fs.crash_keeping(2);
    assert_eq!(read(&fs, "/d/a"), b"A");
    assert_eq!(read(&fs, "/d/b"), b"B");
}

/// A rename behind a barrier sync is one step of the namespace: whatever
/// prefix of the syncs a power loss keeps, both names are either as they were
/// before it or as it left them, never half of each.
#[test]
fn a_rename_behind_a_barrier_is_kept_or_lost_whole() {
    let build = || {
        let fs = CrashFs::new(MemFs::new());
        fs.create_dir_all(Path::new("/d")).unwrap();
        write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Full);
        write_synced(&fs, "/d", "/d/b", b"B", SyncMode::Full);
        write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
        fs.rename(Path::new("/d/b"), Path::new("/d/a")).unwrap();
        // The rename's own entry, made durable behind it.
        fs.sync_directory_with(Path::new("/d"), SyncMode::Barrier)
            .unwrap();
        fs
    };
    let count = build().ordered_steps();
    for kept in 0..=count {
        let fs = build();
        fs.crash_keeping(kept);
        let state = |path: &str| fs.exists(Path::new(path)).unwrap().then(|| read(&fs, path));
        let (a, b) = (state("/d/a"), state("/d/b"));
        assert!(
            (a.as_deref(), b.as_deref()) == (Some(&b"A"[..]), Some(&b"B"[..]))
                || (a.as_deref(), b.as_deref()) == (Some(&b"B"[..]), None),
            "kept {kept} of {count}: a = {a:?}, b = {b:?}"
        );
    }
}

/// Writes `content` to the new file `path` without syncing anything.
fn write_unsynced(fs: &CrashFs, path: &str, content: &[u8]) {
    let mut file = fs
        .open(
            Path::new(path),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    file.write_all(content).unwrap();
}

/// A kept rename of a file whose bytes were never synced replaces the
/// destination with a file that has no durable bytes: neither name is left.
#[test]
fn a_kept_rename_of_a_never_synced_file_leaves_neither_name() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Full);
    write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
    write_unsynced(&fs, "/d/b", b"B");
    fs.rename(Path::new("/d/b"), Path::new("/d/a")).unwrap();

    fs.crash_keeping(fs.ordered_steps());
    assert!(!fs.exists(Path::new("/d/a")).unwrap());
    assert!(!fs.exists(Path::new("/d/b")).unwrap());
}

/// A lost rename onto a name whose entry was never synced leaves that name
/// as the kept steps left it, without an entry, and the source as it was.
#[test]
fn a_lost_rename_onto_an_unsynced_name_drops_that_name() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/b", b"B", SyncMode::Full);
    write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
    write_unsynced(&fs, "/d/a", b"A");
    let kept = fs.ordered_steps();
    fs.rename(Path::new("/d/b"), Path::new("/d/a")).unwrap();

    fs.crash_keeping(kept);
    assert!(!fs.exists(Path::new("/d/a")).unwrap());
    assert_eq!(read(&fs, "/d/b"), b"B");
}

/// Hard links keep their removals and renames immediate behind a queued
/// removal, and the name left alone in a link group renames in the queue:
/// once every step is kept, the file is under the last name.
#[test]
fn linked_names_beside_a_queued_removal_end_under_the_last_name() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Full);
    write_synced(&fs, "/d", "/d/c", b"C", SyncMode::Full);
    write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
    fs.remove_file(Path::new("/d/c")).unwrap();
    fs.hard_link(Path::new("/d/a"), Path::new("/d/l")).unwrap();
    fs.rename(Path::new("/d/a"), Path::new("/d/m")).unwrap();
    fs.remove_file(Path::new("/d/l")).unwrap();
    fs.rename(Path::new("/d/m"), Path::new("/d/n")).unwrap();
    fs.sync_directory_with(Path::new("/d"), SyncMode::Barrier)
        .unwrap();

    fs.crash_keeping(fs.ordered_steps());
    assert_eq!(read(&fs, "/d/n"), b"A");
    for gone in ["/d/a", "/d/c", "/d/l", "/d/m"] {
        assert!(!fs.exists(Path::new(gone)).unwrap(), "{gone}");
    }
}

/// A folder removed whole takes its queued removals and renames with it: a
/// crash brings none of its names back.
#[test]
fn a_removed_folder_drops_its_queued_steps() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d/sub")).unwrap();
    write_synced(&fs, "/d/sub", "/d/sub/p", b"P", SyncMode::Full);
    write_synced(&fs, "/d/sub", "/d/sub/q", b"Q", SyncMode::Full);
    write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
    fs.remove_file(Path::new("/d/sub/p")).unwrap();
    fs.rename(Path::new("/d/sub/q"), Path::new("/d/sub/r"))
        .unwrap();
    fs.remove_dir_all(Path::new("/d/sub")).unwrap();

    fs.crash_keeping(0);
    assert!(!fs.exists(Path::new("/d/sub")).unwrap());
}

/// A kept rename keeps its destination when the step after it that takes
/// the name again (a removal, or a rename away) is lost: the name holds the
/// renamed file, as the kept prefix left it.
#[test]
fn a_kept_rename_survives_a_lost_step_that_takes_its_name() {
    for rename_away in [false, true] {
        let fs = CrashFs::new(MemFs::new());
        fs.create_dir_all(Path::new("/d")).unwrap();
        write_synced(&fs, "/d", "/d/b", b"B", SyncMode::Full);
        write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
        fs.rename(Path::new("/d/b"), Path::new("/d/a")).unwrap();
        let kept = fs.ordered_steps();
        if rename_away {
            fs.rename(Path::new("/d/a"), Path::new("/d/c")).unwrap();
        } else {
            fs.remove_file(Path::new("/d/a")).unwrap();
        }
        assert!(fs.ordered_steps() > kept, "the later step is queued");

        fs.crash_keeping(kept);
        assert_eq!(read(&fs, "/d/a"), b"B", "rename away: {rename_away}");
        assert!(!fs.exists(Path::new("/d/b")).unwrap());
    }
}

/// Two files the simulator never touched, one renamed over the other behind
/// a barrier sync, are both back as they were when a power loss loses the
/// rename.
#[test]
fn untouched_files_renamed_behind_a_lost_barrier_keep_their_bytes() {
    let mem = MemFs::new();
    mem.create_dir_all(Path::new("/d")).unwrap();
    for (name, bytes) in [("/d/a", b"A"), ("/d/b", b"B")] {
        let mut file = mem
            .open(
                Path::new(name),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        file.write_all(bytes).unwrap();
    }
    let fs = CrashFs::new(mem);
    write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
    fs.rename(Path::new("/d/b"), Path::new("/d/a")).unwrap();

    fs.crash_keeping(0);
    assert_eq!(read(&fs, "/d/a"), b"A");
    assert_eq!(read(&fs, "/d/b"), b"B");
}

/// The synced content of a file is known under the name it has now, in both
/// sync modes, and a file made anew under an old name has none of it.
#[test]
fn synced_content_follows_the_file_not_the_name() {
    for mode in [SyncMode::Normal, SyncMode::Barrier] {
        let fs = CrashFs::new(MemFs::new());
        fs.create_dir_all(Path::new("/d")).unwrap();
        write_synced(&fs, "/d", "/d/a", b"A", mode);
        fs.rename(Path::new("/d/a"), Path::new("/d/b")).unwrap();
        assert_eq!(
            fs.synced_content(Path::new("/d/b")).as_deref(),
            Some(&b"A"[..]),
            "{mode:?}"
        );
        assert_eq!(fs.synced_content(Path::new("/d/a")), None, "{mode:?}");

        let mut file = fs
            .open(
                Path::new("/d/a"),
                &FsOpenOptions::new().write(true).create(true),
            )
            .unwrap();
        file.write_all(b"new").unwrap();
        assert_eq!(fs.synced_content(Path::new("/d/a")), None, "{mode:?}");
        fs.remove_file(Path::new("/d/b")).unwrap();
        assert_eq!(fs.synced_content(Path::new("/d/b")), None, "{mode:?}");
    }
}

/// A sync through one hard link is known under the other in both sync modes,
/// before a device flush as after it. Guards against a barrier's bytes being
/// looked up by the name they were synced through alone.
#[cfg(any(unix, windows))]
#[test]
fn synced_content_is_known_under_every_hard_link() {
    for mode in [SyncMode::Normal, SyncMode::Barrier] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().to_str().unwrap();
        let fs = CrashFs::new(crate::fs::StdFs);
        let src = dir.path().join("src");
        let link = dir.path().join("link");
        write_synced(&fs, folder, src.to_str().unwrap(), b"v1", mode);
        fs.hard_link(&src, &link).unwrap();
        write_synced(&fs, folder, link.to_str().unwrap(), b"v2", mode);
        for name in [&src, &link] {
            assert_eq!(
                fs.synced_content(name).as_deref(),
                Some(&b"v2"[..]),
                "{mode:?} {}",
                name.display()
            );
        }
    }
}

/// The bytes a barrier synced are known under every link of the file they were
/// synced in, wherever it was renamed to since, and under no name a later file
/// took over. Guards against a rename being followed for the name asked alone.
#[cfg(any(unix, windows))]
#[test]
fn synced_content_follows_a_renamed_file_to_its_links() {
    for mode in [SyncMode::Normal, SyncMode::Barrier] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().to_str().unwrap();
        let fs = CrashFs::new(crate::fs::StdFs);
        let [a, b, c] = ["a", "b", "c"].map(|name| dir.path().join(name));
        write_synced(&fs, folder, a.to_str().unwrap(), b"A", mode);
        fs.rename(&a, &b).unwrap();
        fs.hard_link(&b, &c).unwrap();
        for name in [&b, &c] {
            assert_eq!(
                fs.synced_content(name).as_deref(),
                Some(&b"A"[..]),
                "{mode:?} {}",
                name.display()
            );
        }
        // A link outlives the name it was made from.
        fs.remove_file(&b).unwrap();
        assert_eq!(
            fs.synced_content(&c).as_deref(),
            Some(&b"A"[..]),
            "{mode:?}"
        );
        assert_eq!(fs.synced_content(&b), None, "{mode:?}");
    }
}

/// A name linked to another file than the one last synced under it has the
/// synced bytes of its new file. Guards against the old file's bytes being
/// found through the name it had.
#[cfg(any(unix, windows))]
#[test]
fn synced_content_of_a_link_is_not_that_of_the_file_it_replaced() {
    for mode in [SyncMode::Normal, SyncMode::Barrier] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().to_str().unwrap();
        let fs = CrashFs::new(crate::fs::StdFs);
        let [old, new] = ["old", "new"].map(|name| dir.path().join(name));
        write_synced(&fs, folder, new.to_str().unwrap(), b"new", mode);
        write_synced(&fs, folder, old.to_str().unwrap(), b"old", mode);
        fs.remove_file(&old).unwrap();
        fs.hard_link(&new, &old).unwrap();
        for name in [&old, &new] {
            assert_eq!(
                fs.synced_content(name).as_deref(),
                Some(&b"new"[..]),
                "{mode:?} {}",
                name.display()
            );
        }
    }
}

/// Two files removed under one name each keep their own synced bytes. Guards
/// against a removal being told apart by the name alone: the later file's bytes
/// were then taken for those of the earlier one, which lives on in a link.
#[cfg(any(unix, windows))]
#[test]
fn synced_content_of_a_link_is_not_that_of_a_later_file_under_a_removed_name() {
    for mode in [SyncMode::Normal, SyncMode::Barrier] {
        // The later file with a link of its own, and without one.
        for linked in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let folder = dir.path().to_str().unwrap();
            let fs = CrashFs::new(crate::fs::StdFs);
            let [a, b, c] = ["a", "b", "c"].map(|name| dir.path().join(name));
            write_synced(&fs, folder, a.to_str().unwrap(), b"A", mode);
            fs.hard_link(&a, &c).unwrap();
            fs.remove_file(&a).unwrap();
            write_synced(&fs, folder, a.to_str().unwrap(), b"B", mode);
            if linked {
                fs.hard_link(&a, &b).unwrap();
            }
            fs.remove_file(&a).unwrap();
            assert_eq!(
                fs.synced_content(&c).as_deref(),
                Some(&b"A"[..]),
                "{mode:?}, linked {linked}"
            );
            assert_eq!(
                fs.synced_content(&b).as_deref(),
                linked.then_some(&b"B"[..]),
                "{mode:?}, linked {linked}"
            );
        }
    }
}

/// A power loss that loses two removals of one name brings back the file the
/// first of them took. Guards against the name being linked to the file made
/// under it in between.
#[cfg(any(unix, windows))]
#[test]
fn a_name_removed_twice_comes_back_as_the_file_it_first_named() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [a, b, c, x] = ["a", "b", "c", "x"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, a.to_str().unwrap(), b"A", SyncMode::Normal);
    fs.hard_link(&a, &c).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    write_synced(&fs, folder, x.to_str().unwrap(), b"X", SyncMode::Barrier);
    fs.remove_file(&a).unwrap();
    write_synced(&fs, folder, a.to_str().unwrap(), b"B", SyncMode::Barrier);
    fs.hard_link(&a, &b).unwrap();
    fs.remove_file(&a).unwrap();

    fs.crash_keeping(0);
    assert_eq!(read(&fs, a.to_str().unwrap()), b"A");
    assert_eq!(read(&fs, c.to_str().unwrap()), b"A");
}

/// The bytes a barrier synced through a name stay with the file's link once
/// that name is removed, and a file made under the name since does not lend the
/// link its own. Guards against an image being given to whatever has its name
/// when the steps are settled.
#[cfg(any(unix, windows))]
#[test]
fn a_link_keeps_the_bytes_synced_through_a_name_removed_and_taken_again() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [a, c] = ["a", "c"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, a.to_str().unwrap(), b"A", SyncMode::Barrier);
    fs.hard_link(&a, &c).unwrap();
    fs.sync_directory_with(dir.path(), SyncMode::Barrier)
        .unwrap();
    fs.remove_file(&a).unwrap();
    write_synced(&fs, folder, a.to_str().unwrap(), b"B", SyncMode::Barrier);

    fs.crash_keeping(fs.ordered_steps());
    assert_eq!(read(&fs, a.to_str().unwrap()), b"B");
    assert_eq!(read(&fs, c.to_str().unwrap()), b"A");
}

/// A file whose link is lost with its own removal is still there under its
/// first name. Guards against a lost removal bringing back only what another
/// name still holds.
#[cfg(any(unix, windows))]
#[test]
fn a_lost_removal_brings_the_file_back_without_the_link_lost_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [a, c, x] = ["a", "c", "x"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, a.to_str().unwrap(), b"A", SyncMode::Normal);
    write_synced(&fs, folder, x.to_str().unwrap(), b"X", SyncMode::Barrier);
    fs.hard_link(&a, &c).unwrap();
    fs.remove_file(&a).unwrap();

    fs.crash_keeping(0);
    assert_eq!(read(&fs, a.to_str().unwrap()), b"A");
    assert!(!fs.exists(&c).unwrap());
}

/// A file with a link, renamed onto a name whose removal is still queued,
/// keeps that name when a power loss loses the removal: such a rename is not
/// queued. Guards against the name going back to the file it was removed from.
#[cfg(any(unix, windows))]
#[test]
fn a_lost_removal_does_not_take_the_name_from_a_linked_file_renamed_onto_it() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [name, name_link, moved, moved_link, other] =
        ["name", "name-link", "moved", "moved-link", "other"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, name.to_str().unwrap(), b"A", SyncMode::Normal);
    write_synced(&fs, folder, moved.to_str().unwrap(), b"C", SyncMode::Normal);
    fs.hard_link(&name, &name_link).unwrap();
    fs.hard_link(&moved, &moved_link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    write_synced(
        &fs,
        folder,
        other.to_str().unwrap(),
        b"X",
        SyncMode::Barrier,
    );
    let kept = fs.ordered_steps();
    fs.remove_file(&name).unwrap();
    assert_eq!(fs.ordered_steps(), kept + 1, "the removal is queued");
    fs.rename(&moved, &name).unwrap();
    assert_eq!(fs.ordered_steps(), kept + 1, "the rename is not");

    fs.crash_keeping(0);
    assert_eq!(read(&fs, name.to_str().unwrap()), b"C");
    assert_eq!(read(&fs, name_link.to_str().unwrap()), b"A");
    assert_eq!(read(&fs, moved_link.to_str().unwrap()), b"C");
    assert!(!fs.exists(&moved).unwrap());
    assert!(
        fs.same_file(&name, &moved_link).unwrap(),
        "the two names are still one file, not a file and its copy"
    );
    // So what is synced through one is durable under the other.
    write_synced(&fs, folder, name.to_str().unwrap(), b"D", SyncMode::Normal);
    fs.crash();
    assert_eq!(read(&fs, moved_link.to_str().unwrap()), b"D");
}

/// The same onto a name another rename still queued had put a file under: the
/// name stays the linked file's, whether that rename is kept or lost. Guards
/// against either rename's bytes being given to the wrong file.
#[cfg(any(unix, windows))]
#[test]
fn a_queued_rename_does_not_take_the_name_from_a_linked_file_renamed_onto_it() {
    for keeps_the_rename in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().to_str().unwrap();
        let fs = CrashFs::new(crate::fs::StdFs);
        let [name, before, moved, moved_link, other] =
            ["name", "before", "moved", "moved-link", "other"].map(|name| dir.path().join(name));
        for (path, content) in [(&name, b"A"), (&before, b"B"), (&moved, b"C")] {
            write_synced(
                &fs,
                folder,
                path.to_str().unwrap(),
                content,
                SyncMode::Normal,
            );
        }
        fs.hard_link(&moved, &moved_link).unwrap();
        fs.sync_directory(dir.path()).unwrap();
        write_synced(
            &fs,
            folder,
            other.to_str().unwrap(),
            b"X",
            SyncMode::Barrier,
        );
        fs.rename(&before, &name).unwrap();
        let kept = fs.ordered_steps();
        fs.rename(&moved, &name).unwrap();
        assert_eq!(fs.ordered_steps(), kept, "the second rename is not queued");
        assert_eq!(fs.synced_content(&name).as_deref(), Some(&b"C"[..]));

        fs.crash_keeping(if keeps_the_rename { kept } else { 0 });
        assert_eq!(read(&fs, moved_link.to_str().unwrap()), b"C");
        assert_eq!(fs.exists(&before).unwrap(), !keeps_the_rename);
        // The entry of the second rename was synced by nothing. Without the
        // first one lost, its name was there before.
        if fs.exists(&name).unwrap() {
            assert_eq!(read(&fs, name.to_str().unwrap()), b"C");
            assert!(fs.same_file(&name, &moved_link).unwrap());
        } else {
            assert!(keeps_the_rename, "the name had a durable entry");
        }
    }
}

/// The same of the name a queued rename moved its file off. Guards against a
/// power loss that keeps that rename dropping the bytes of the linked file put
/// there since, and against one that loses it bringing the moved file back
/// there beside its new name.
#[cfg(any(unix, windows))]
#[test]
fn a_queued_rename_does_not_take_its_old_name_from_a_linked_file_renamed_onto_it() {
    for keeps_the_rename in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().to_str().unwrap();
        let fs = CrashFs::new(crate::fs::StdFs);
        let [name, before, moved, moved_link, other] =
            ["name", "before", "moved", "moved-link", "other"].map(|name| dir.path().join(name));
        for (path, content) in [(&name, b"A"), (&before, b"B"), (&moved, b"C")] {
            write_synced(
                &fs,
                folder,
                path.to_str().unwrap(),
                content,
                SyncMode::Normal,
            );
        }
        fs.hard_link(&moved, &moved_link).unwrap();
        fs.sync_directory(dir.path()).unwrap();
        write_synced(
            &fs,
            folder,
            other.to_str().unwrap(),
            b"X",
            SyncMode::Barrier,
        );
        fs.rename(&before, &name).unwrap();
        let kept = fs.ordered_steps();
        fs.rename(&moved, &before).unwrap();
        assert_eq!(fs.ordered_steps(), kept, "the second rename is not queued");
        assert_eq!(fs.synced_content(&before).as_deref(), Some(&b"C"[..]));

        fs.crash_keeping(if keeps_the_rename { kept } else { 0 });
        assert_eq!(read(&fs, moved_link.to_str().unwrap()), b"C");
        let expected: &[u8] = if keeps_the_rename { b"B" } else { b"A" };
        assert_eq!(read(&fs, name.to_str().unwrap()), expected);
        // The entry of the second rename was synced by nothing. Without the
        // first one lost, its name was there before.
        if fs.exists(&before).unwrap() {
            assert_eq!(read(&fs, before.to_str().unwrap()), b"C");
        } else {
            assert!(keeps_the_rename, "the name had a durable entry");
        }
    }
}

/// Bytes a barrier synced through one hard link stay with the file when that
/// name is given to another. Guards against them being dropped with the name:
/// the other link then fell back to what was durable before.
#[cfg(any(unix, windows))]
#[test]
fn a_link_keeps_the_bytes_synced_through_a_name_replaced_since() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [name, link, new] = ["name", "link", "new"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, name.to_str().unwrap(), b"A", SyncMode::Normal);
    write_synced(&fs, folder, new.to_str().unwrap(), b"N", SyncMode::Normal);
    fs.hard_link(&name, &link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    write_synced(&fs, folder, name.to_str().unwrap(), b"B", SyncMode::Barrier);
    fs.rename(&new, &name).unwrap();
    assert_eq!(fs.synced_content(&link).as_deref(), Some(&b"B"[..]));

    fs.crash_keeping(fs.ordered_steps());
    assert_eq!(read(&fs, link.to_str().unwrap()), b"B");
}

/// Bytes a barrier synced through a name stay with the file when its other link
/// is renamed back onto that name, over a linked file made there since. Guards
/// against the file being taken for one no sync covered, as the rename first
/// parted it from the name it has left.
#[cfg(any(unix, windows))]
#[test]
fn a_link_renamed_onto_the_name_it_was_synced_through_keeps_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [a, b, c] = ["a", "b", "c"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, a.to_str().unwrap(), b"0", SyncMode::Normal);
    fs.hard_link(&a, &b).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    write_synced(&fs, folder, a.to_str().unwrap(), b"A", SyncMode::Barrier);
    fs.remove_file(&a).unwrap();
    let mut file = fs
        .open(&a, &FsOpenOptions::new().write(true).create_new(true))
        .unwrap();
    file.write_all(b"new").unwrap();
    drop(file);
    fs.hard_link(&a, &c).unwrap();

    fs.rename(&b, &a).unwrap();
    assert_eq!(fs.synced_content(&a).as_deref(), Some(&b"A"[..]));
    assert_eq!(fs.synced_content(&c), None, "the file made since");

    fs.sync_directory(dir.path()).unwrap();
    fs.crash();
    assert_eq!(read(&fs, a.to_str().unwrap()), b"A");
}

/// A file no sync covered, renamed off a name a queued removal took, onto one
/// with a hard link: neither the file nor the names come back but as they were.
/// Guards against the file being taken for a synced one or for a linked one.
#[cfg(any(unix, windows))]
#[test]
fn an_unsynced_file_renamed_off_a_removed_name_is_lost_with_the_rename() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [name, to, to_link, other] =
        ["name", "to", "to-link", "other"].map(|name| dir.path().join(name));
    write_synced(&fs, folder, name.to_str().unwrap(), b"A", SyncMode::Normal);
    write_synced(&fs, folder, to.to_str().unwrap(), b"T", SyncMode::Normal);
    fs.hard_link(&to, &to_link).unwrap();
    fs.sync_directory(dir.path()).unwrap();
    write_synced(
        &fs,
        folder,
        other.to_str().unwrap(),
        b"X",
        SyncMode::Barrier,
    );
    fs.remove_file(&name).unwrap();
    let mut file = fs
        .open(&name, &FsOpenOptions::new().write(true).create_new(true))
        .unwrap();
    file.write_all(b"new").unwrap();
    drop(file);
    fs.rename(&name, &to).unwrap();
    assert_eq!(fs.synced_content(&to), None);
    assert_eq!(fs.synced_content(&to_link).as_deref(), Some(&b"T"[..]));

    fs.crash_keeping(0);
    assert_eq!(read(&fs, name.to_str().unwrap()), b"A");
    assert_eq!(read(&fs, to_link.to_str().unwrap()), b"T");
    assert!(!fs.exists(&to).unwrap());
}

/// A path that leads nowhere, through symlinks that go round, has no synced
/// content. Guards against the question failing instead of being answered.
#[cfg(unix)]
#[test]
fn synced_content_of_a_symlink_cycle_is_none() {
    let dir = tempfile::tempdir().unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    let [a, b] = ["a", "b"].map(|name| dir.path().join(name));
    std::os::unix::fs::symlink("b", &a).unwrap();
    std::os::unix::fs::symlink("a", &b).unwrap();
    assert!(fs.entry_of(&a).is_err(), "self-check: it leads nowhere");
    assert_eq!(fs.synced_content(&a), None);
}

/// Runs `check` over a backend where a hard link is a copy and over one where
/// it is a second name of one file, each with a folder of its own.
#[cfg(any(unix, windows))]
fn with_copied_and_shared_links(check: impl Fn(&dyn Fn() -> CrashFs, &str)) {
    check(&|| CrashFs::new(MemFs::new()), "/d");
    let dir = tempfile::tempdir().unwrap();
    let made = core::cell::Cell::new(0);
    let folder = dir.path().join("d");
    check(
        &|| {
            // The runs share the folder, each finding it empty.
            if made.replace(made.get() + 1) > 0 {
                std::fs::remove_dir_all(&folder).unwrap();
            }
            CrashFs::new(crate::fs::StdFs)
        },
        folder.to_str().unwrap(),
    );
}

/// The files `a` holding `A` and `b` holding `B`, durable with their entries,
/// then the removal of `a` behind a barrier sync and `b` linked in its place.
#[cfg(any(unix, windows))]
fn replaced_behind_a_barrier(fs: &CrashFs, folder: &str) {
    fs.create_dir_all(Path::new(folder)).unwrap();
    let [a, b, x] = ["a", "b", "x"].map(|name| format!("{folder}/{name}"));
    write_synced(fs, folder, &a, b"A", SyncMode::Full);
    write_synced(fs, folder, &b, b"B", SyncMode::Full);
    write_synced(fs, folder, &x, b"X", SyncMode::Barrier);
    fs.remove_file(Path::new(&a)).unwrap();
    fs.hard_link(Path::new(&b), Path::new(&a)).unwrap();
}

/// What `path` holds, `None` when it is not there.
#[cfg(any(unix, windows))]
fn held(fs: &CrashFs, path: &str) -> Option<Vec<u8>> {
    fs.exists(Path::new(path)).unwrap().then(|| read(fs, path))
}

/// A link made from a name whose removal is still queued has the bytes of the
/// file the name holds now. Guards against the image of a file put under such
/// a name being taken for the removed file's, which left the link empty.
#[cfg(any(unix, windows))]
#[test]
fn a_link_of_a_name_replaced_behind_a_barrier_has_the_new_bytes() {
    with_copied_and_shared_links(|new, folder| {
        let fs = new();
        replaced_behind_a_barrier(&fs, folder);
        let [a, b, c] = ["a", "b", "c"].map(|name| format!("{folder}/{name}"));
        fs.hard_link(Path::new(&a), Path::new(&c)).unwrap();
        assert_eq!(
            fs.synced_content(Path::new(&c)).as_deref(),
            Some(&b"B"[..]),
            "{folder}"
        );
        fs.sync_directory(Path::new(folder)).unwrap();

        fs.crash();
        for name in [&a, &b, &c] {
            assert_eq!(held(&fs, name).as_deref(), Some(&b"B"[..]), "{name}");
        }
    });
}

/// Whatever prefix of the steps a power loss keeps, a name replaced by a link
/// holds the removed file, nothing, or the new one, and the link made from it
/// the new one or nothing. Guards against the new file's bytes going under the
/// name before its removal is kept: a lost removal then brought them back in
/// place of the removed file's.
#[cfg(any(unix, windows))]
#[test]
fn a_name_replaced_behind_a_barrier_is_never_half_replaced() {
    with_copied_and_shared_links(|new, folder| {
        let [a, b, c] = ["a", "b", "c"].map(|name| format!("{folder}/{name}"));
        let build = || {
            let fs = new();
            replaced_behind_a_barrier(&fs, folder);
            fs.hard_link(Path::new(&a), Path::new(&c)).unwrap();
            fs.sync_directory_with(Path::new(folder), SyncMode::Barrier)
                .unwrap();
            fs
        };
        let count = build().ordered_steps();
        let mut seen = Vec::new();
        for kept in 0..=count {
            let fs = build();
            fs.crash_keeping(kept);
            assert_eq!(held(&fs, &b).as_deref(), Some(&b"B"[..]), "kept {kept}");
            let state = (held(&fs, &a), held(&fs, &c));
            if seen.last() != Some(&state) {
                seen.push(state);
            }
        }
        assert_eq!(
            seen,
            [
                (Some(b"A".to_vec()), None),
                (None, None),
                (Some(b"B".to_vec()), Some(b"B".to_vec())),
            ],
            "{folder}"
        );
    });
}

/// The entry of a file made durable by a barrier says nothing of a file linked
/// under its name since: with every step kept, the name is gone until a sync
/// covers the new entry. Guards against the first entry's sync being taken for
/// the second one's.
#[cfg(any(unix, windows))]
#[test]
fn a_synced_entry_does_not_make_a_later_link_of_its_name_durable() {
    with_copied_and_shared_links(|new, folder| {
        let [a, b] = ["a", "b"].map(|name| format!("{folder}/{name}"));
        for synced in [false, true] {
            for kept in 0.. {
                let fs = new();
                fs.create_dir_all(Path::new(folder)).unwrap();
                write_synced(&fs, folder, &b, b"B", SyncMode::Full);
                write_synced(&fs, folder, &a, b"A", SyncMode::Barrier);
                let first_synced = fs.ordered_steps();
                fs.remove_file(Path::new(&a)).unwrap();
                fs.hard_link(Path::new(&b), Path::new(&a)).unwrap();
                if synced {
                    fs.sync_directory_with(Path::new(folder), SyncMode::Barrier)
                        .unwrap();
                }
                let steps = fs.ordered_steps();

                fs.crash_keeping(kept);
                let expected = if kept == first_synced {
                    Some(&b"A"[..])
                } else if synced && kept == steps {
                    Some(&b"B"[..])
                } else {
                    None
                };
                let case = format!("{folder}, entry synced: {synced}, {kept} of {steps} kept");
                assert_eq!(held(&fs, &a).as_deref(), expected, "{case}");
                assert_eq!(held(&fs, &b).as_deref(), Some(&b"B"[..]), "{case}");
                if kept == steps {
                    break;
                }
            }
        }
    });
}

/// A name replaced behind a barrier and then renamed away leaves its new file
/// under the last name, and a power loss that loses it all brings back the
/// file removed first. Guards against the rename moving the removed file's
/// bytes with the name.
#[cfg(any(unix, windows))]
#[test]
fn a_name_replaced_behind_a_barrier_and_renamed_moves_the_new_file() {
    with_copied_and_shared_links(|new, folder| {
        let [a, b, c] = ["a", "b", "c"].map(|name| format!("{folder}/{name}"));
        for lost in [false, true] {
            let fs = new();
            replaced_behind_a_barrier(&fs, folder);
            fs.rename(Path::new(&a), Path::new(&c)).unwrap();
            assert_eq!(
                fs.synced_content(Path::new(&c)).as_deref(),
                Some(&b"B"[..]),
                "{folder}"
            );
            if !lost {
                fs.sync_directory(Path::new(folder)).unwrap();
            }

            fs.crash_keeping(0);
            let (old, new) = if lost {
                (Some(&b"A"[..]), None)
            } else {
                (None, Some(&b"B"[..]))
            };
            assert_eq!(held(&fs, &a).as_deref(), old, "{folder}, lost {lost}");
            assert_eq!(held(&fs, &c).as_deref(), new, "{folder}, lost {lost}");
            assert_eq!(held(&fs, &b).as_deref(), Some(&b"B"[..]), "{folder}");
        }
    });
}

/// A file the simulator never touched, linked behind a barrier sync and then
/// written through the link, is back as it was when a power loss loses it
/// all. Guards against the bytes it had before the run being kept only with
/// the link, whose steps are the ones lost.
#[cfg(any(unix, windows))]
#[test]
fn an_untouched_file_linked_behind_a_lost_barrier_keeps_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let [b, c, x] = ["b", "c", "x"].map(|name| format!("{folder}/{name}"));
    std::fs::write(&b, b"B").unwrap();
    let fs = CrashFs::new(crate::fs::StdFs);
    write_synced(&fs, folder, &x, b"X", SyncMode::Barrier);
    fs.hard_link(Path::new(&b), Path::new(&c)).unwrap();
    write_unsynced(&fs, &c, b"never synced");

    fs.crash_keeping(0);
    assert_eq!(held(&fs, &b).as_deref(), Some(&b"B"[..]));
    assert_eq!(held(&fs, &c), None);
}

/// Two names of one file, one of them removed behind a barrier sync and the
/// other then renamed away or replaced by a rename, are one file again when a
/// power loss loses both steps: what is written through one is read through
/// the other after a further loss. Guards against the lost rename bringing the
/// name back without its group, so that the second loss tore the names apart.
#[cfg(any(unix, windows))]
#[test]
fn a_lost_rename_of_a_linked_name_restores_its_links() {
    for replaced in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().to_str().unwrap();
        let [a, link, c] = ["a", "link", "c"].map(|name| format!("{folder}/{name}"));
        let fs = CrashFs::new(crate::fs::StdFs);
        write_synced(&fs, folder, &a, b"A", SyncMode::Full);
        write_synced(&fs, folder, &c, b"C", SyncMode::Full);
        fs.hard_link(Path::new(&a), Path::new(&link)).unwrap();
        fs.sync_directory(Path::new(folder)).unwrap();
        write_synced(&fs, folder, &a, b"B", SyncMode::Barrier);
        let kept = fs.ordered_steps();
        fs.remove_file(Path::new(&link)).unwrap();
        let (from, to) = if replaced { (&c, &a) } else { (&a, &c) };
        fs.rename(Path::new(from), Path::new(to)).unwrap();

        fs.crash_keeping(kept);
        assert_eq!(held(&fs, &a).as_deref(), Some(&b"B"[..]), "{replaced}");
        assert_eq!(held(&fs, &link).as_deref(), Some(&b"B"[..]), "{replaced}");
        assert_eq!(held(&fs, &c).as_deref(), Some(&b"C"[..]), "{replaced}");
        assert!(
            fs.same_file(Path::new(&a), Path::new(&link)).unwrap(),
            "{replaced}"
        );

        write_synced(&fs, folder, &link, b"D", SyncMode::Full);
        fs.crash();
        assert_eq!(held(&fs, &a).as_deref(), Some(&b"D"[..]), "{replaced}");
    }
}

/// A linked name renamed behind a barrier sync, with the rename kept by the
/// power loss, holds its file under the new name and is gone from the old one.
#[cfg(any(unix, windows))]
#[test]
fn a_kept_rename_of_a_linked_name_moves_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().to_str().unwrap();
    let [a, link, c] = ["a", "link", "c"].map(|name| format!("{folder}/{name}"));
    let fs = CrashFs::new(crate::fs::StdFs);
    write_synced(&fs, folder, &a, b"A", SyncMode::Full);
    fs.hard_link(Path::new(&a), Path::new(&link)).unwrap();
    fs.sync_directory(Path::new(folder)).unwrap();
    write_synced(&fs, folder, &a, b"B", SyncMode::Barrier);
    fs.remove_file(Path::new(&link)).unwrap();
    fs.rename(Path::new(&a), Path::new(&c)).unwrap();
    fs.sync_directory_with(Path::new(folder), SyncMode::Barrier)
        .unwrap();

    fs.crash_keeping(fs.ordered_steps());
    assert_eq!(held(&fs, &a), None);
    assert_eq!(held(&fs, &link), None);
    assert_eq!(held(&fs, &c).as_deref(), Some(&b"B"[..]));
}

/// A linked name renamed over one that a barrier sync wrote, removed since or
/// still there, holds the renamed file after a power loss that keeps every
/// step: neither the queued removal of the old file nor its queued sync
/// reaches the file that has the name now.
#[cfg(any(unix, windows))]
#[test]
fn a_linked_name_renamed_over_a_queued_one_keeps_its_file() {
    for removed in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().to_str().unwrap();
        let [a, link, over] = ["a", "link", "over"].map(|name| format!("{folder}/{name}"));
        let fs = CrashFs::new(crate::fs::StdFs);
        write_synced(&fs, folder, &a, b"A", SyncMode::Full);
        fs.hard_link(Path::new(&a), Path::new(&link)).unwrap();
        fs.sync_directory(Path::new(folder)).unwrap();
        write_synced(&fs, folder, &over, b"old", SyncMode::Barrier);
        if removed {
            fs.remove_file(Path::new(&over)).unwrap();
        }
        fs.rename(Path::new(&a), Path::new(&over)).unwrap();
        // The renamed file's bytes are then found under no other name of it.
        fs.remove_file(Path::new(&link)).unwrap();
        fs.sync_directory_with(Path::new(folder), SyncMode::Barrier)
            .unwrap();

        fs.crash_keeping(fs.ordered_steps());
        assert_eq!(held(&fs, &over).as_deref(), Some(&b"A"[..]), "{removed}");
        assert_eq!(held(&fs, &a), None, "{removed}");
        assert_eq!(held(&fs, &link), None, "{removed}");
    }
}

/// A power loss asked to keep more steps than were issued keeps them all.
#[test]
fn a_crash_keeping_more_steps_than_issued_keeps_every_one() {
    let fs = CrashFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d")).unwrap();
    write_synced(&fs, "/d", "/d/a", b"A", SyncMode::Barrier);

    fs.crash_keeping(fs.ordered_steps() + 1);
    assert_eq!(read(&fs, "/d/a"), b"A");
    assert_eq!(fs.ordered_steps(), 0);
}

/// A file the simulator never touched, removed behind a barrier sync, keeps
/// the bytes it had before the run when a power loss loses the removal.
#[test]
fn an_untouched_file_removed_behind_a_lost_barrier_keeps_its_bytes() {
    let mem = MemFs::new();
    mem.create_dir_all(Path::new("/d")).unwrap();
    let mut file = mem
        .open(
            Path::new("/d/f"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .unwrap();
    file.write_all(b"F").unwrap();
    drop(file);
    let fs = CrashFs::new(mem);
    write_synced(&fs, "/d", "/d/x", b"X", SyncMode::Barrier);
    fs.remove_file(Path::new("/d/f")).unwrap();

    fs.crash_keeping(0);
    assert_eq!(read(&fs, "/d/f"), b"F");
}
