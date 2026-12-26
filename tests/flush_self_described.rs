// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A synced flush writes no manifest edit: its tables carry the flush's number,
//! their place in its run and the run's length, and it returns once they and
//! their folders are synced. The open installs every whole flush above the
//! manifest's watermark from the tables themselves, and leaves out a flush a
//! power loss cut short, which never returned, and a failed one whose
//! memtables a later flush wrote again, whole or not.

use lsm_tree::fs::{CrashFs, Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
use lsm_tree::{AbstractTree, AnyTree, Config, KvSeparationOptions, SequenceNumberCounter};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use test_log::test;

const DB: &str = "/db";

/// `path` as a tree opened at it names it.
fn at(path: &str) -> PathBuf {
    std::path::absolute(path).expect("an absolute path")
}

/// A disk a power loss can take, and the backend a tree runs on it through.
struct Disk {
    crash: CrashFs,
    fs: Arc<FaultFs<CrashFs>>,
}

impl Disk {
    fn new() -> Self {
        Self::over(CrashFs::new(MemFs::new()))
    }

    /// The disk `crash` as it came back from a power loss.
    fn over(crash: CrashFs) -> Self {
        Self {
            fs: Arc::new(FaultFs::new(crash.clone())),
            crash,
        }
    }

    fn fs(&self) -> Arc<dyn Fs> {
        self.fs.clone()
    }

    /// Fails the next `op` on a path containing `path`.
    fn fail_once(&self, op: FaultOp, path: &str) {
        self.fs.injector().arm(
            FaultRule::new(op, Fault::Error(lsm_tree::io::ErrorKind::Other))
                .on_path(path)
                .once(),
        );
    }

    /// Cuts the power under `tree` and returns the disk as it comes back:
    /// what was never synced is gone, and the tree, dropped after it, changes
    /// nothing on its way out.
    fn power_loss(self, tree: AnyTree) -> CrashFs {
        for op in [
            FaultOp::Open,
            FaultOp::RemoveFile,
            FaultOp::Rename,
            FaultOp::CreateDir,
            FaultOp::CreateDirAll,
            FaultOp::SyncDirectory,
            FaultOp::HardLink,
            FaultOp::RemoveDir,
            FaultOp::RemoveDirAll,
        ] {
            self.fs.injector().arm(FaultRule::new(
                op,
                Fault::Error(lsm_tree::io::ErrorKind::Other),
            ));
        }
        self.crash.crash();
        drop(tree);
        self.crash
    }
}

/// A tree at [`DB`] on `fs`, without a table file pool: a flush makes its
/// table's directory entry, so losing the folder's sync loses the table.
fn config(fs: Arc<dyn Fs>) -> Config {
    counted_config(fs, SequenceNumberCounter::default())
}

/// [`config`] whose sequence numbers come from `seqno`, so a test that
/// takes its versions from it sees the flushes bound their floor by it.
fn counted_config(fs: Arc<dyn Fs>, seqno: SequenceNumberCounter) -> Config {
    Config::new(DB, seqno, SequenceNumberCounter::default())
        .with_shared_fs(fs)
        .table_file_pool(0)
}

/// [`config`] with every value kept apart in blob files.
fn blob_config(fs: Arc<dyn Fs>) -> Config {
    config(fs).with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1)))
}

/// The value of `key` the latest snapshot reads, as text.
fn value(tree: &AnyTree, key: &str) -> lsm_tree::Result<Option<String>> {
    Ok(tree
        .get(key, u64::MAX)?
        .map(|v| String::from_utf8_lossy(&v).into_owned()))
}

/// The files in `folder` on `fs` named like tables or blob files and holding
/// data. A folder or file that cannot be read fails the inventory.
fn data_files(fs: &dyn Fs, folder: &Path) -> lsm_tree::Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs.read_dir(folder)? {
        let Ok(id) = entry.file_name.parse::<u64>() else {
            continue;
        };
        if fs.metadata(&folder.join(&entry.file_name))?.len > 0 {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

/// The bytes the manifest's edit logs at [`DB`] hold, all generations.
fn edit_log_bytes(fs: &dyn Fs) -> lsm_tree::Result<u64> {
    let mut bytes = 0;
    for entry in fs.read_dir(&at(DB))? {
        if entry.file_name.starts_with("edits-") {
            bytes += fs.metadata(&at(DB).join(&entry.file_name))?.len;
        }
    }
    Ok(bytes)
}

/// Flushes that returned survive a power loss right after them, tables and
/// blob files, though no manifest edit names them. Guards against a flush
/// returning before its files are synced, and against an open that installs
/// only what the manifest names.
#[test]
fn flushes_that_returned_survive_a_power_loss_without_an_edit() -> lsm_tree::Result<()> {
    let big = "x".repeat(4_096);
    let disk = Disk::new();
    let tree = blob_config(disk.fs()).open()?;
    let logged = edit_log_bytes(&disk.crash)?;
    for (seqno, key) in [(0, "a"), (1, "b"), (2, "c")] {
        tree.insert(key, &big, seqno);
        tree.flush_active_memtable(0)?;
    }
    assert_eq!(
        edit_log_bytes(&disk.crash)?,
        logged,
        "a synced flush writes no manifest edit"
    );
    let crash = disk.power_loss(tree);

    let disk = Disk::over(crash);
    let tree = blob_config(disk.fs()).open()?;
    for key in ["a", "b", "c"] {
        assert_eq!(value(&tree, key)?.as_deref(), Some(big.as_str()), "{key}");
    }
    assert_eq!(tree.table_count(), 3);
    assert_eq!(tree.blob_file_count(), 3);

    // The open recorded them: a further flush and power loss keep all four.
    tree.insert("d", &big, 3);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    let tree = blob_config(Arc::new(crash)).open()?;
    for key in ["a", "b", "c", "d"] {
        assert_eq!(value(&tree, key)?.as_deref(), Some(big.as_str()), "{key}");
    }
    assert_eq!(tree.table_count(), 4);
    Ok(())
}

/// [`config`] with level 0 routed to `/fast` on `fs`, or with no route.
fn routed(fs: Arc<dyn Fs>, route: bool) -> Config {
    let config = config(fs.clone());
    if route {
        config.level_routes(vec![lsm_tree::config::LevelRoute {
            levels: 0..1,
            path: at("/fast"),
            fs,
        }])
    } else {
        config
    }
}

/// After a power loss, an open without a level route the tree had refuses,
/// for a flush that returned may lie there with no manifest naming it; with
/// the route back, the open takes the flush in. Guards against an open that
/// does not see a route's tables installing a tree without the data the
/// flush acknowledged.
#[test]
fn an_unclean_open_without_a_route_the_tree_had_refuses() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = routed(disk.fs(), true).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let result = routed(Arc::new(crash.clone()), false).open();
    assert!(
        matches!(result, Err(lsm_tree::Error::MissingRoute { ref folder }) if folder == "../fast/tables"),
        "the open without the route refuses: {:?}",
        result.err()
    );
    let tree = routed(Arc::new(crash), true).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    Ok(())
}

/// After a power loss, an open whose route's folder is gone (its volume not
/// mounted) refuses rather than make the folder anew and miss the flush that
/// lies there. Guards against a boot that starts the store before its volume
/// is mounted dropping acknowledged data.
#[test]
fn an_unclean_open_with_a_route_folder_missing_refuses() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = routed(disk.fs(), true).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    // The volume is not mounted: its folder is not there.
    crash.remove_dir_all(&at("/fast"))?;
    let result = routed(Arc::new(crash), true).open();
    assert!(
        matches!(result, Err(lsm_tree::Error::MissingRoute { .. })),
        "the open with the route's folder missing refuses: {:?}",
        result.err()
    );
    Ok(())
}

/// After a clean close the manifest names every flush, so the tree opens
/// without a route it had. Guards against the route check refusing a tree
/// that can lose nothing by it.
#[test]
fn a_clean_close_lets_a_route_go() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = routed(disk.fs(), true).open()?;
    drop(tree);
    let tree = routed(disk.fs(), false).open()?;
    drop(tree);

    // The same tree after a power loss instead keeps asking for it.
    let disk = Disk::new();
    let tree = routed(disk.fs(), true).open()?;
    let crash = disk.power_loss(tree);
    assert!(matches!(
        routed(Arc::new(crash), false).open(),
        Err(lsm_tree::Error::MissingRoute { .. })
    ));
    Ok(())
}

/// After a power loss a repair run without a route the tree had refuses, as
/// an open does, and leaves the store as it was. Guards against a repair that
/// scans only the folders it is given publishing a manifest without the flush
/// that lies in the route, and without reporting it lost.
#[test]
fn an_unclean_repair_without_a_route_the_tree_had_refuses() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = routed(disk.fs(), true).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let result = routed(Arc::new(crash.clone()), false).repair();
    assert!(
        matches!(result, Err(lsm_tree::Error::MissingRoute { ref folder }) if folder == "../fast/tables"),
        "the repair without the route refuses: {:?}",
        result.err()
    );
    let tree = routed(Arc::new(crash), true).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    Ok(())
}

/// A repair of a manifest that does not load still refuses while a route its
/// snapshot records is left out. Guards against a damaged edit log turning
/// the repair into a rebuild from the configured folders alone, which drops
/// the flushes that lie in the route.
#[test]
fn a_repair_of_a_damaged_manifest_without_a_route_refuses() -> lsm_tree::Result<()> {
    use lsm_tree::fs::FsOpenOptions;
    use std::io::{Seek, SeekFrom, Write};

    let disk = Disk::new();
    let tree = routed(disk.fs(), true).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    // An edit in the log, so there is a committed record to damage.
    tree.persist_flushes()?;
    tree.insert("b", "2", 1);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let log = crash
        .read_dir(&at(DB))?
        .into_iter()
        .find(|entry| entry.file_name.starts_with("edits-"))
        .map(|entry| at(DB).join(entry.file_name))
        .expect("an edit log");
    let len = crash.metadata(&log)?.len;
    assert!(len > 0, "the edit log holds the edit");
    let mut file = crash.open(&log, &FsOpenOptions::new().read(true).write(true))?;
    let at_byte = len / 2;
    let mut byte = [0u8];
    file.read_at(&mut byte, at_byte)?;
    file.seek(SeekFrom::Start(at_byte))?;
    file.write_all(&[byte[0] ^ 0xFF])?;
    file.sync_all()?;
    drop(file);
    assert!(
        routed(Arc::new(crash.clone()), true).open().is_err(),
        "the damaged edit fails the open"
    );

    let result = routed(Arc::new(crash.clone()), false).repair();
    assert!(
        matches!(result, Err(lsm_tree::Error::MissingRoute { ref folder }) if folder == "../fast/tables"),
        "the repair without the route refuses: {:?}",
        result.err()
    );
    // With the route the repair rebuilds both flushes.
    routed(Arc::new(crash.clone()), true).repair()?;
    let tree = routed(Arc::new(crash), true).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "b")?.as_deref(), Some("2"));
    Ok(())
}

/// A flush whose table sync fails never returned, and is gone after a power
/// loss; the flush before it stays, and a later one survives the next power
/// loss. Guards against an open that serves a table that never reached the
/// disk, and against a later flush taking the lost one's number and mixing
/// with what it left.
#[test]
fn a_flush_whose_table_did_not_reach_the_disk_is_gone() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("kept", "1", 0);
    tree.flush_active_memtable(0)?;

    tree.insert("lost", "2", 1);
    disk.fail_once(FaultOp::SyncData, "tables");
    assert!(
        tree.flush_active_memtable(0).is_err(),
        "the flush fails on its table's sync"
    );
    let crash = disk.power_loss(tree);

    let disk = Disk::over(crash);
    let tree = config(disk.fs()).open()?;
    assert_eq!(value(&tree, "kept")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "lost")?, None, "the flush never returned");
    assert_eq!(tree.table_count(), 1);

    tree.insert("after", "3", 2);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let tree = config(Arc::new(crash.clone())).open()?;
    assert_eq!(value(&tree, "kept")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "after")?.as_deref(), Some("3"));
    assert_eq!(value(&tree, "lost")?, None);
    assert_eq!(tree.table_count(), 2);
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?.len(),
        2,
        "no table of the lost flush is left on disk"
    );
    Ok(())
}

/// As above, with the table's bytes durable and its directory entry not.
/// Guards against an open that reads a missing table as an error.
#[test]
fn a_flush_whose_table_entry_did_not_reach_the_disk_is_gone() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("kept", "1", 0);
    tree.flush_active_memtable(0)?;

    tree.insert("lost", "2", 1);
    disk.fail_once(FaultOp::SyncDirectory, "tables");
    assert!(
        tree.flush_active_memtable(0).is_err(),
        "the flush fails on its folder's sync"
    );
    let crash = disk.power_loss(tree);

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "kept")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "lost")?, None);
    assert_eq!(tree.table_count(), 1);
    Ok(())
}

/// A blob file that did not reach the disk leaves its flush out too: its
/// table may be whole, but it points at values that are gone. Guards against
/// an open that checks a flush's tables and not its blob files.
#[test]
fn a_flush_whose_blob_file_did_not_reach_the_disk_is_gone() -> lsm_tree::Result<()> {
    // Pooled tables: a table's directory entry is durable before the flush
    // writes it, so the table reaches the disk with its data sync, while the
    // blob file's entry needs the folder sync that fails.
    let open = |fs| blob_config(fs).table_file_pool(4).open();
    let big = "x".repeat(4_096);
    let disk = Disk::new();
    let tree = open(disk.fs())?;
    tree.insert("kept", &big, 0);
    tree.flush_active_memtable(0)?;

    tree.insert("lost", &big, 1);
    disk.fail_once(FaultOp::SyncDirectory, "blobs");
    // The process dies before the failed flush removes its files.
    disk.fs.injector().arm(FaultRule::new(
        FaultOp::RemoveFile,
        Fault::Error(lsm_tree::io::ErrorKind::Other),
    ));
    assert!(
        tree.flush_active_memtable(0).is_err(),
        "the flush fails on its blob file's folder sync"
    );
    let crash = disk.power_loss(tree);
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?.len(),
        2,
        "self-check: the failed flush's table reaches the open, which must \
         leave it out for its blob file"
    );
    assert_eq!(
        data_files(&crash, &at(DB).join("blobs"))?.len(),
        1,
        "self-check: its blob file does not"
    );

    let tree = open(Arc::new(crash))?;
    assert_eq!(value(&tree, "kept")?.as_deref(), Some(big.as_str()));
    assert_eq!(value(&tree, "lost")?, None);
    assert_eq!(tree.blob_file_count(), 1);
    Ok(())
}

/// A flush is installed whole or not at all: with one table of its run gone,
/// none of the others is served. Guards against an open that installs the
/// tables of a flush it finds, rather than the flush.
#[test]
fn a_flush_missing_a_table_of_its_run_is_left_out_whole() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).table_target_size(1_024).open()?;
    tree.insert("kept", "1", 0);
    tree.flush_active_memtable(0)?;
    let before = data_files(&disk.crash, &at(DB).join("tables"))?;

    let filler = "y".repeat(256);
    for i in 0..64u64 {
        tree.insert(format!("run-{i:03}"), &filler, 1 + i);
    }
    tree.flush_active_memtable(0)?;
    let run: Vec<u64> = data_files(&disk.crash, &at(DB).join("tables"))?
        .into_iter()
        .filter(|id| !before.contains(id))
        .collect();
    assert!(
        run.len() >= 2,
        "self-check: the flush wrote a run of tables"
    );
    let crash = disk.power_loss(tree);

    crash.remove_file(&at(DB).join("tables").join(run[run.len() / 2].to_string()))?;
    let tree = config(Arc::new(crash)).table_target_size(1_024).open()?;
    assert_eq!(value(&tree, "kept")?.as_deref(), Some("1"));
    for i in 0..64u64 {
        assert_eq!(value(&tree, &format!("run-{i:03}"))?, None, "run-{i:03}");
    }
    assert_eq!(tree.table_count(), 1);
    Ok(())
}

/// A clear decides every flush before it: their tables, still on disk after a
/// power loss that took the clear's deletions, are not installed again.
/// Guards against cleared data coming back from a flush's own description.
#[test]
fn a_cleared_flush_does_not_come_back_after_a_power_loss() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    for (seqno, key) in [(0, "a"), (1, "b")] {
        tree.insert(key, "1", seqno);
        tree.flush_active_memtable(0)?;
    }
    // The clear's deletions never happen: its tables reach the open.
    disk.fs.injector().arm(FaultRule::new(
        FaultOp::RemoveFile,
        Fault::Error(lsm_tree::io::ErrorKind::Other),
    ));
    tree.clear()?;
    let crash = disk.power_loss(tree);
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?.len(),
        2,
        "self-check: both cleared tables are on disk"
    );

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "a")?, None);
    assert_eq!(value(&tree, "b")?, None);
    assert_eq!(tree.table_count(), 0);
    Ok(())
}

/// A flush that collects history under a watermark above every sequence number
/// it holds raises the recovered retention floor no further than the live
/// install did. Guards against an open that restores the watermark itself as
/// the floor and refuses every snapshot the counter can still hand out.
#[test]
fn a_flush_collecting_all_history_keeps_later_snapshots_after_a_power_loss() -> lsm_tree::Result<()>
{
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.insert("a", "2", 1);
    tree.flush_active_memtable(u64::MAX)?;
    let live = tree.oldest_retained_seqno();
    assert!(
        live < 5,
        "self-check: the live floor is bounded, got {live:?}"
    );
    assert_eq!(
        tree.get("a", 5)?.as_deref(),
        Some(&b"2"[..]),
        "a later snapshot reads before the power loss"
    );
    let crash = disk.power_loss(tree);

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(tree.oldest_retained_seqno(), live);
    assert_eq!(
        tree.get("a", 5)?.as_deref(),
        Some(&b"2"[..]),
        "the same snapshot reads after it"
    );
    Ok(())
}

/// Flushes of the oldest sealed memtables describe themselves as full
/// flushes do: after a power loss the open finds every partial flush that
/// returned, restores the retention floor the live install raised, and loses
/// only the memtable still sealed. Guards against a partial flush taking a
/// flush number or a floor that the open reads as a flush that never
/// returned.
#[test]
fn partial_flushes_that_returned_survive_a_power_loss() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    // Versions taken from the tree's counter, which bounds a flush's floor.
    let seqno = SequenceNumberCounter::default();
    let tree = counted_config(disk.fs(), seqno.clone()).open()?;
    tree.insert("a", "1", seqno.next());
    tree.insert("a", "2", seqno.next());
    tree.rotate_memtable();
    tree.insert("b", "1", seqno.next());
    tree.rotate_memtable();
    tree.insert("c", "1", seqno.next());
    let through = tree.seal_active_memtable(1).expect("three are sealed");

    let lock = tree.get_flush_lock();
    // The oldest, collecting the history below its watermark.
    assert!(
        tree.flush_oldest_within(&lock, u64::MAX, 1, through)?
            .is_some()
    );
    // The next one, collecting nothing.
    assert!(tree.flush_oldest_within(&lock, 0, 1, through)?.is_some());
    drop(lock);
    assert_eq!(tree.sealed_memtable_count(), 1, "c stays sealed");
    let live = tree.oldest_retained_seqno();
    assert!(
        (1..5).contains(&live),
        "self-check: the oldest flush raised the floor, bounded by the counter, got {live:?}"
    );
    let crash = disk.power_loss(tree);

    let disk = Disk::over(crash);
    let tree = config(disk.fs()).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("2"));
    assert_eq!(value(&tree, "b")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "c")?, None, "only flushed memtables survive");
    assert_eq!(tree.table_count(), 2);
    assert_eq!(tree.oldest_retained_seqno(), live);

    // The open recorded them: a further partial flush and power loss keep all.
    tree.insert("c", "2", 4);
    let through = tree.seal_active_memtable(1).expect("one is sealed");
    let lock = tree.get_flush_lock();
    assert!(tree.flush_oldest_within(&lock, 0, 1, through)?.is_some());
    drop(lock);
    let crash = disk.power_loss(tree);
    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("2"));
    assert_eq!(value(&tree, "b")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "c")?.as_deref(), Some("2"));
    assert_eq!(tree.table_count(), 3);
    assert_eq!(
        tree.oldest_retained_seqno(),
        live,
        "a flush collecting nothing keeps the floor"
    );
    Ok(())
}

/// A flush survives a reopen that routes level 0 elsewhere: its tables are
/// found in the folder they were written to. Guards against an open that
/// looks for self-described flushes in the current level-0 folder only and
/// sweeps the earlier one's tables as orphans.
#[test]
fn a_flush_survives_a_reopen_that_routes_level_zero_elsewhere() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let fs: Arc<dyn Fs> = Arc::new(crash);
    let tree = config(fs.clone())
        .level_routes(vec![lsm_tree::config::LevelRoute {
            levels: 0..1,
            path: at("/hot"),
            fs,
        }])
        .open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    assert_eq!(tree.table_count(), 1);
    Ok(())
}

/// A flush whose table holds a damaged data block is left out: a power loss
/// can keep a table's entry and trailer and lose blocks before them, when the
/// flush never returned. Guards against an open that checks a found table's
/// trailer only and serves a flush whose blocks do not read.
#[test]
fn a_flush_whose_table_has_a_damaged_block_is_left_out() -> lsm_tree::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("kept", "1", 0);
    tree.flush_active_memtable(0)?;
    let before = data_files(&disk.crash, &at(DB).join("tables"))?;
    tree.insert("torn", "x".repeat(512), 1);
    tree.flush_active_memtable(0)?;
    let torn: Vec<u64> = data_files(&disk.crash, &at(DB).join("tables"))?
        .into_iter()
        .filter(|id| !before.contains(id))
        .collect();
    assert_eq!(torn.len(), 1, "self-check: the flush wrote one table");
    let crash = disk.power_loss(tree);

    // The first data block starts the file: overwrite bytes inside it.
    let path = at(DB).join("tables").join(torn[0].to_string());
    let mut file = crash.open(&path, &lsm_tree::fs::FsOpenOptions::new().write(true))?;
    file.seek(SeekFrom::Start(40))?;
    file.write_all(&[0xA5; 16])?;
    file.sync_all()?;
    drop(file);

    let tree = config(Arc::new(crash.clone())).open()?;
    assert_eq!(value(&tree, "kept")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "torn")?, None, "the damaged flush is left out");
    assert_eq!(tree.table_count(), 1);
    assert!(
        crash.exists(&path.with_file_name(format!("{}.torn-flush", torn[0])))?,
        "its table is set aside, not removed"
    );
    Ok(())
}

/// A flush that returned and was damaged since fails the open: a later
/// flush's tables record that it returned, so the damage is the medium's and
/// is reported, not read as a flush a power loss cut short. Guards against an
/// open that drops acknowledged data and serves older versions in its place.
#[test]
fn a_returned_flush_with_a_damaged_block_fails_the_open() -> lsm_tree::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let before = data_files(&disk.crash, &at(DB).join("tables"))?;
    tree.insert("a", "x".repeat(512), 1);
    tree.flush_active_memtable(0)?;
    let returned: Vec<u64> = data_files(&disk.crash, &at(DB).join("tables"))?
        .into_iter()
        .filter(|id| !before.contains(id))
        .collect();
    assert_eq!(returned.len(), 1, "self-check: the flush wrote one table");
    // The flush after it records that it returned.
    tree.insert("b", "2", 2);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let path = at(DB).join("tables").join(returned[0].to_string());
    let mut file = crash.open(&path, &lsm_tree::fs::FsOpenOptions::new().write(true))?;
    file.seek(SeekFrom::Start(40))?;
    file.write_all(&[0xA5; 16])?;
    file.sync_all()?;
    drop(file);

    assert!(
        matches!(
            config(Arc::new(crash.clone())).open(),
            Err(lsm_tree::Error::DamagedFlush { .. })
        ),
        "the damage to a returned flush is reported"
    );
    assert!(crash.exists(&path)?, "its table is kept for a repair");
    Ok(())
}

/// Bytes no compression shrinks: a blob value's frame then holds them as they
/// are, so a byte at a known place of the file is a byte of its payload.
fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ seed;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

/// The data files `step` adds to `folder`.
fn added_by(
    fs: &dyn Fs,
    folder: &Path,
    step: impl FnOnce() -> lsm_tree::Result<()>,
) -> lsm_tree::Result<Vec<u64>> {
    let before = data_files(fs, folder)?;
    step()?;
    Ok(data_files(fs, folder)?
        .into_iter()
        .filter(|id| !before.contains(id))
        .collect())
}

/// Overwrites 16 bytes of `path` on `fs` at `offset`, durably.
fn damage(fs: &CrashFs, path: &Path, offset: u64) -> lsm_tree::Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut file = fs.open(path, &lsm_tree::fs::FsOpenOptions::new().write(true))?;
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(&[0xA5; 16])?;
    file.sync_all()?;
    Ok(())
}

/// A flush that returned and of which no table is found fails the open: the
/// flush after it names it as returned, so its loss is the medium's. Guards
/// against an open that passes without acknowledged writes.
#[test]
fn a_returned_flush_with_no_table_left_fails_the_open() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let returned = added_by(&disk.crash, &tables, || {
        tree.insert("a", "new", 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert_eq!(returned.len(), 1, "self-check: the flush wrote one table");
    tree.insert("b", "2", 2);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    crash.remove_file(&tables.join(returned[0].to_string()))?;
    assert!(
        matches!(
            config(Arc::new(crash)).open(),
            Err(lsm_tree::Error::Unrecoverable)
        ),
        "the loss of a returned flush is reported"
    );
    Ok(())
}

/// A blob flush whose files are whole is taken in after a power loss with its
/// values read back, one of them too large for a frame and stored as a head
/// and chunks. Guards against the frame check an open runs refusing a whole
/// flush.
#[test]
fn a_whole_blob_flush_with_chunked_values_is_taken_in() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = blob_config(disk.fs()).open()?;
    let big = noise(4 << 20, 7);
    tree.insert("big", &big, 0);
    for i in 0..200u64 {
        tree.insert(format!("k{i:04}"), noise(64, i), 1 + i);
    }
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let tree = blob_config(Arc::new(crash)).open()?;
    assert_eq!(tree.get("big", u64::MAX)?.as_deref(), Some(big.as_slice()));
    assert_eq!(
        tree.get("k0199", u64::MAX)?.as_deref(),
        Some(noise(64, 199).as_slice())
    );
    Ok(())
}

/// A repair of a store that lost a returned flush whole reports the loss as
/// unscopable, so a caller replays its whole journal. Guards against a report
/// that tells the caller only the tail needs replaying while the lost flush's
/// writes lie below it.
#[test]
fn a_repair_reports_a_returned_flush_with_no_table_left() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let returned = added_by(&disk.crash, &tables, || {
        tree.insert("a", "new", 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    tree.insert("b", "2", 2);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    crash.remove_file(&tables.join(returned[0].to_string()))?;

    let report = config(Arc::new(crash)).repair()?;
    assert!(
        !report.unknowable_losses.is_empty(),
        "the lost flush is reported: {report:?}"
    );
    assert_eq!(
        report.wal_replay_scope(),
        lsm_tree::WalReplayScope::FullHistory
    );
    Ok(())
}

/// A repair of a store that lost one table of a returned flush reports the
/// loss as unscopable: the surviving tables do not bound what the missing one
/// held. Guards against a report that tells the caller only the tail needs
/// replaying.
#[test]
fn a_repair_reports_a_returned_flush_missing_a_table() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let open = |fs| config(fs).table_target_size(1_024);
    let tree = open(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let filler = "y".repeat(256);
    let returned = added_by(&disk.crash, &tables, || {
        for i in 0..64u64 {
            tree.insert(format!("k{i:03}"), &filler, 1 + i);
        }
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert!(
        returned.len() > 1,
        "self-check: the flush wrote several tables"
    );
    tree.insert("z", "2", 100);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    crash.remove_file(&tables.join(returned[0].to_string()))?;

    let report = open(Arc::new(crash)).repair()?;
    assert_eq!(
        report.wal_replay_scope(),
        lsm_tree::WalReplayScope::FullHistory,
        "the missing table is reported: {report:?}"
    );
    Ok(())
}

/// Files in a tables folder that do not open, under a table's name or a
/// set-aside one, carry no flush mark: the open passes over them and reads
/// the flushes that are whole. Guards against an open refused by a file it
/// cannot tie to any flush.
#[test]
fn files_that_do_not_open_are_passed_over() -> lsm_tree::Result<()> {
    use std::io::Write;
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    let tables = at(DB).join("tables");
    for name in ["900", "901.torn-flush"] {
        let mut file = crash.open(
            &tables.join(name),
            &lsm_tree::fs::FsOpenOptions::new().write(true).create(true),
        )?;
        file.write_all(&[0x5A; 4_096])?;
        file.sync_all()?;
    }
    // A folder under a table's name is no table either.
    crash.create_dir_all(&tables.join("902"))?;

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    Ok(())
}

/// A blob file of a synced flush that cannot be opened for a reason other
/// than its absence fails the open, and a retry that can open it takes the
/// flush in. Guards against a read fault taken for a missing file, which
/// leaves the flush out.
#[test]
fn a_blob_file_that_cannot_be_opened_fails_the_open() -> lsm_tree::Result<()> {
    use lsm_tree::io::ErrorKind;
    let disk = Disk::new();
    let tree = blob_config(disk.fs()).open()?;
    tree.insert("a", noise(8_192, 1), 0);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let faulty = FaultFs::new(crash.clone());
    faulty.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::PermissionDenied)).on_path("blobs"),
    );
    assert!(
        blob_config(Arc::new(faulty)).open().is_err(),
        "the fault fails the open"
    );
    let tree = blob_config(Arc::new(crash)).open()?;
    assert_eq!(
        tree.get("a", u64::MAX)?.as_deref(),
        Some(noise(8_192, 1).as_slice())
    );
    Ok(())
}

/// A blob flush of several tables that refer to one blob file takes the file
/// in once, and reads every value back after a power loss.
#[test]
fn a_blob_flush_of_several_tables_takes_its_blob_file_in_once() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let open = |fs| blob_config(fs).table_target_size(1_024).open();
    let tree = open(disk.fs())?;
    for i in 0..2_000u64 {
        tree.insert(format!("k{i:04}"), noise(64, i), i);
    }
    tree.flush_active_memtable(0)?;
    assert!(
        tree.table_count() > 1,
        "self-check: the flush wrote several tables"
    );
    assert_eq!(
        tree.blob_file_count(),
        1,
        "self-check: the tables share one blob file"
    );
    let crash = disk.power_loss(tree);

    let tree = open(Arc::new(crash))?;
    assert_eq!(tree.blob_file_count(), 1, "the blob file is taken in once");
    for i in (0..2_000u64).step_by(97) {
        assert_eq!(
            tree.get(format!("k{i:04}"), u64::MAX)?.as_deref(),
            Some(noise(64, i).as_slice())
        );
    }
    Ok(())
}

/// A table set aside from a cut-short flush still names the flush before it
/// as returned: an open retried after one that set it aside and failed reads
/// the same evidence. Guards against a retried open or repair that no longer
/// sees the loss of a returned flush only the set-aside table named.
#[test]
fn a_set_aside_table_still_names_the_flush_before_it() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let returned = added_by(&disk.crash, &tables, || {
        tree.insert("a", "new", 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    let witness = added_by(&disk.crash, &tables, || {
        tree.insert("b", "2", 2);
        tree.flush_active_memtable(0).map(drop)
    })?;
    let crash = disk.power_loss(tree);
    // The returned flush is lost, and the flush that names it was set aside
    // by an attempt that failed before it raised the watermark.
    crash.remove_file(&tables.join(returned[0].to_string()))?;
    crash.rename(
        &tables.join(witness[0].to_string()),
        &tables.join(format!("{}.torn-flush", witness[0])),
    )?;

    assert!(
        matches!(
            config(Arc::new(crash)).open(),
            Err(lsm_tree::Error::Unrecoverable)
        ),
        "the loss of the returned flush is still found"
    );
    Ok(())
}

/// A repair without a manifest leaves a store that opens beside a table set
/// aside by an earlier open: its manifest covers the flushes that table names,
/// which no other file may tell of any more. Guards against a repair that
/// passes the set-aside table over while the next open reads it and refuses.
#[test]
fn a_repair_without_a_manifest_covers_the_flushes_a_set_aside_table_names() -> lsm_tree::Result<()>
{
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    let tables = at(DB).join("tables");
    let returned = added_by(&disk.crash, &tables, || {
        tree.insert("a", "new", 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    let witness = added_by(&disk.crash, &tables, || {
        tree.insert("b", "2", 2);
        tree.flush_active_memtable(0).map(drop)
    })?;
    let crash = disk.power_loss(tree);
    crash.remove_file(&tables.join(returned[0].to_string()))?;
    crash.rename(
        &tables.join(witness[0].to_string()),
        &tables.join(format!("{}.torn-flush", witness[0])),
    )?;
    for entry in crash.read_dir(&at(DB))? {
        if entry.file_name.starts_with('v') || entry.file_name.starts_with("edits-") {
            crash.remove_file(&entry.path)?;
        }
    }

    let report = config(Arc::new(crash.clone())).repair()?;
    assert_eq!(
        report.wal_replay_scope(),
        lsm_tree::WalReplayScope::FullHistory,
        "the lost manifest is reported: {report:?}"
    );
    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(tree.get("a", u64::MAX)?.as_deref(), Some(&b"old"[..]));
    assert_eq!(tree.get("b", u64::MAX)?, None, "set aside, not taken in");
    Ok(())
}

/// A repair of a store that lost a returned flush, named only by a later flush
/// it sets aside, leaves a store that opens: its manifest covers the flushes
/// the set-aside tables name. Guards against a repair that reports success
/// while the next open reads the set-aside evidence again and refuses.
#[test]
fn a_repair_past_a_set_aside_flush_leaves_a_store_that_opens() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let open = |fs| config(fs).table_target_size(1_024);
    let tree = open(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let returned = added_by(&disk.crash, &tables, || {
        tree.insert("a", "new", 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert_eq!(returned.len(), 1, "self-check: the flush wrote one table");
    // The latest flush, of several tables naming the returned one, cut short.
    let filler = "y".repeat(256);
    let torn = added_by(&disk.crash, &tables, || {
        for i in 0..64u64 {
            tree.insert(format!("k{i:03}"), &filler, 10 + i);
        }
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert!(
        torn.len() > 1,
        "self-check: the latest flush wrote several tables"
    );
    let crash = disk.power_loss(tree);
    crash.remove_file(&tables.join(returned[0].to_string()))?;
    crash.remove_file(&tables.join(torn[0].to_string()))?;

    let report = open(Arc::new(crash.clone())).repair()?;
    assert_eq!(
        report.wal_replay_scope(),
        lsm_tree::WalReplayScope::FullHistory,
        "the lost flush is reported: {report:?}"
    );
    let tree = open(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("old"));
    Ok(())
}

/// An open that fails on a damaged returned flush leaves the store as it
/// found it: a retry fails the same way. Guards against the first open
/// setting aside the cut-short flush whose tables named the damaged one, so a
/// retry no longer knows it returned and opens without it.
#[test]
fn a_failed_open_on_a_damaged_returned_flush_fails_again() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let open = |fs| config(fs).table_target_size(1_024).open();
    let tree = open(disk.fs())?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let damaged = added_by(&disk.crash, &tables, || {
        tree.insert("a", "x".repeat(512), 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert_eq!(damaged.len(), 1, "self-check: the flush wrote one table");
    // The latest flush, of several tables naming the damaged one, cut short.
    let filler = "y".repeat(256);
    let torn = added_by(&disk.crash, &tables, || {
        for i in 0..64u64 {
            tree.insert(format!("k{i:03}"), &filler, 10 + i);
        }
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert!(
        torn.len() > 1,
        "self-check: the latest flush wrote several tables"
    );
    let crash = disk.power_loss(tree);
    damage(&crash, &tables.join(damaged[0].to_string()), 40)?;
    crash.remove_file(&tables.join(torn[0].to_string()))?;

    for attempt in ["first", "retried"] {
        assert!(
            matches!(
                open(Arc::new(crash.clone())),
                Err(lsm_tree::Error::DamagedFlush { .. })
            ),
            "the {attempt} open reports the damaged returned flush"
        );
    }
    Ok(())
}

/// An open that meets a returned flush damaged on disk, one of whose tables
/// does not read whole, is answered by a repair in the one-call path. Guards
/// against `open_or_repair` returning the open's error for damage a repair
/// salvages, as it does for a damaged table the manifest names.
#[test]
fn open_or_repair_repairs_a_damaged_returned_flush() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let open = |fs| config(fs).table_target_size(1_024);
    let tree = open(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let damaged = added_by(&disk.crash, &tables, || {
        tree.insert("a", "x".repeat(512), 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert_eq!(damaged.len(), 1, "self-check: the flush wrote one table");
    // A later flush, whose tables name the damaged one as returned.
    tree.insert("b", "2", 2);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    damage(&crash, &tables.join(damaged[0].to_string()), 40)?;

    let (tree, report) = open(Arc::new(crash)).open_or_repair(lsm_tree::RepairPolicy::default())?;
    assert!(report.is_some(), "the open is answered by a repair");
    assert_eq!(value(&tree, "b")?.as_deref(), Some("2"));
    Ok(())
}

/// A returned flush missing one of its tables while the others are found is
/// damage, not a folder the configuration left out: one flush writes all its
/// tables into one folder. The one-call path repairs it. Guards against such a
/// flush being refused like one of which no table is found.
#[test]
fn open_or_repair_repairs_a_returned_flush_missing_a_table() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let open = |fs| config(fs).table_target_size(1_024);
    let tree = open(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let filler = "y".repeat(256);
    let returned = added_by(&disk.crash, &tables, || {
        for i in 0..64u64 {
            tree.insert(format!("k{i:03}"), &filler, 1 + i);
        }
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert!(
        returned.len() > 1,
        "self-check: the flush wrote several tables"
    );
    tree.insert("z", "2", 100);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    crash.remove_file(&tables.join(returned[0].to_string()))?;

    let (tree, report) = open(Arc::new(crash)).open_or_repair(lsm_tree::RepairPolicy::default())?;
    let Some(report) = report else {
        panic!("the open is answered by a repair");
    };
    assert_eq!(
        report.wal_replay_scope(),
        lsm_tree::WalReplayScope::FullHistory,
        "the missing table is reported: {report:?}"
    );
    assert_eq!(value(&tree, "z")?.as_deref(), Some("2"));
    Ok(())
}

/// A returned flush of which no table is found is not repaired in the
/// one-call path: a store opened without the level route its tables lie on
/// looks the same, and a repair there would drop them. Guards against the
/// automatic repair of a damaged flush reaching this case too.
#[test]
fn open_or_repair_refuses_a_returned_flush_with_no_table_left() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let returned = added_by(&disk.crash, &tables, || {
        tree.insert("a", "new", 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    tree.insert("b", "2", 2);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    crash.remove_file(&tables.join(returned[0].to_string()))?;

    assert!(
        matches!(
            config(Arc::new(crash)).open_or_repair(lsm_tree::RepairPolicy::default()),
            Err(lsm_tree::Error::Unrecoverable)
        ),
        "the open's error is returned, nothing repaired"
    );
    Ok(())
}

/// Flushes whose tables need a dictionary the manifest references and the
/// tree no longer holds fail the open, with nothing repaired and nothing
/// removed: the tables are whole. Guards against such tables being passed
/// over as ones that do not open, which left them to the sweep, and against
/// the automatic repair of a damaged flush reaching a failure that is not the
/// tables' bytes.
#[cfg(feature = "zstd")]
#[test]
fn open_or_repair_refuses_a_returned_flush_without_its_dictionary() -> lsm_tree::Result<()> {
    use lsm_tree::config::CompressionPolicy;
    use lsm_tree::{CompressionType, ZstdDictionary};

    let mut samples = Vec::new();
    for i in 0u32..500 {
        samples.extend_from_slice(format!("key-{i:05}value-{i:05}-padding").as_bytes());
    }
    let dictionary = ZstdDictionary::new(&samples);
    let id = dictionary.id();
    let compressed = |fs| -> lsm_tree::Result<Config> {
        Ok(config(fs)
            .data_block_compression_policy(CompressionPolicy::all(CompressionType::zstd_dict(
                3, id,
            )?))
            .zstd_dictionary(Some(Arc::new(ZstdDictionary::new(&samples)))))
    };
    let disk = Disk::new();
    // No flush persisted: no table the manifest names needs the dictionary,
    // so only the flushes' own tables meet its absence.
    let tree = compressed(disk.fs())?.open()?;
    for i in 0u32..100 {
        tree.insert(
            format!("key-{i:05}"),
            format!("value-{i:05}-padding"),
            1 + u64::from(i),
        );
    }
    tree.flush_active_memtable(0)?;
    // A later flush, whose tables name the one above as returned.
    tree.insert("b", "2", 200);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    crash.remove_file(&at(DB).join("dicts").join(id.to_string()))?;

    let before = data_files(&crash, &at(DB).join("tables"))?;
    assert!(!before.is_empty(), "self-check: the flushes' tables");
    let result = config(Arc::new(crash.clone())).open_or_repair(lsm_tree::RepairPolicy::default());
    assert!(
        matches!(result, Err(lsm_tree::Error::ZstdDictMismatch { .. })),
        "the open's error is returned, nothing repaired: {:?}",
        result.err()
    );
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?,
        before,
        "the flushes' tables stay where they are"
    );
    Ok(())
}

/// A table set aside as a cut-short flush's, needing a dictionary the tree no
/// longer holds, does not fail the open: no flush it names is above the
/// watermark that needs it read. Guards against the open requiring every
/// dictionary a table in the folder names, set aside or not.
#[cfg(feature = "zstd")]
#[test]
fn a_set_aside_table_without_its_dictionary_does_not_fail_the_open() -> lsm_tree::Result<()> {
    use lsm_tree::config::CompressionPolicy;
    use lsm_tree::{CompressionType, ZstdDictionary};

    let mut samples = Vec::new();
    for i in 0u32..500 {
        samples.extend_from_slice(format!("key-{i:05}value-{i:05}-padding").as_bytes());
    }
    let id = ZstdDictionary::new(&samples).id();
    let disk = Disk::new();
    let tree = config(disk.fs())
        .data_block_compression_policy(CompressionPolicy::all(CompressionType::zstd_dict(3, id)?))
        .zstd_dictionary(Some(Arc::new(ZstdDictionary::new(&samples))))
        .open()?;
    let tables = at(DB).join("tables");
    let torn = added_by(&disk.crash, &tables, || {
        for i in 0u32..100 {
            tree.insert(
                format!("key-{i:05}"),
                format!("value-{i:05}-padding"),
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0).map(drop)
    })?;
    let crash = disk.power_loss(tree);
    crash.rename(
        &tables.join(torn[0].to_string()),
        &tables.join(format!("{}.torn-flush", torn[0])),
    )?;
    crash.remove_file(&at(DB).join("dicts").join(id.to_string()))?;

    config(Arc::new(crash)).open()?;
    Ok(())
}

/// A returned flush whose blob file cannot be read for a reason that is not
/// its bytes' is not reported as damaged: `open_or_repair` would repair it
/// and the repair drop a blob file a retry could read. Guards against any
/// failed blob read grading the flush as damage the bytes prove.
#[test]
fn a_blob_read_failing_for_no_reason_of_its_bytes_is_not_damage() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = blob_config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    // A later flush, whose tables name the first as returned.
    tree.insert("b", "2", 1);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    let blobs = data_files(&crash, &at(DB).join("blobs"))?;
    let Some(first) = blobs.first() else {
        panic!("self-check: the flush wrote a blob file");
    };
    let blob = at(DB).join("blobs").join(first.to_string());

    let disk = Disk::over(crash);
    for op in [FaultOp::Read, FaultOp::ReadAt] {
        disk.fs.injector().arm(
            FaultRule::new(op, Fault::Error(lsm_tree::io::ErrorKind::Other))
                .on_path(blob.to_str().unwrap_or_default()),
        );
    }
    let result = blob_config(disk.fs()).open();
    assert!(
        !matches!(result, Ok(_) | Err(lsm_tree::Error::DamagedFlush { .. })),
        "the open neither succeeds nor reports damage: {:?}",
        result.err()
    );
    Ok(())
}

/// A repair that keeps a damaged returned flush for its scan removes a blob
/// file no table references and no manifest names without reading it. Guards
/// against such a file, unreadable but removable, failing every repair once
/// the sweep that used to remove it unread is skipped for the scan.
#[test]
fn a_repair_removes_an_unreadable_orphan_blob_unread() -> lsm_tree::Result<()> {
    use lsm_tree::io::ErrorKind;
    use std::io::Write;
    let disk = Disk::new();
    let open = |fs| blob_config(fs).table_target_size(1_024);
    let tree = open(disk.fs()).open()?;
    tree.insert("a", "old", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let damaged = added_by(&disk.crash, &tables, || {
        tree.insert("a", "x".repeat(512), 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert_eq!(damaged.len(), 1, "self-check: the flush wrote one table");
    // A later flush, whose tables name the damaged one as returned.
    tree.insert("b", "2", 2);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    damage(&crash, &tables.join(damaged[0].to_string()), 40)?;
    let orphan = at(DB).join("blobs").join("900");
    let mut file = crash.open(
        &orphan,
        &lsm_tree::fs::FsOpenOptions::new().write(true).create(true),
    )?;
    file.write_all(&[0x5A; 4_096])?;
    file.sync_all()?;
    drop(file);

    let disk = Disk::over(crash);
    disk.fs.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::PermissionDenied))
            .on_path(orphan.to_str().unwrap_or_default()),
    );
    open(disk.fs()).repair()?;
    assert!(
        !disk.crash.exists(&orphan)?,
        "the orphan blob file is removed"
    );
    Ok(())
}

/// A flush that failed, below one that returned, is a flush that never
/// returned: the table of it a power loss kept is set aside, and the open
/// reads the retry that did return. Guards against an open that takes every
/// number below a returned one as returned and refuses the store.
#[test]
fn a_failed_flush_below_a_returned_one_is_set_aside() -> lsm_tree::Result<()> {
    use lsm_tree::io::ErrorKind;
    let disk = Disk::new();
    // Pooled table files: their names are durable before a flush writes
    // them, so a table whose sync succeeded survives the power loss.
    let open = |fs| {
        Config::new(
            DB,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .table_target_size(1_024)
        .table_file_refill_inline(true)
        .open()
    };
    let tree = open(disk.fs())?;
    let filler = "y".repeat(256);
    for i in 0..64u64 {
        tree.insert(format!("k{i:03}"), &filler, i);
    }
    // One table's sync fails, so the flush fails with the others synced; its
    // removal of them fails too.
    let injector = disk.fs.injector();
    injector.arm(
        FaultRule::new(FaultOp::SyncData, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .skip(1)
            .once(),
    );
    injector
        .arm(FaultRule::new(FaultOp::RemoveFile, Fault::Error(ErrorKind::Other)).on_path("tables"));
    assert!(
        tree.flush_active_memtable(0).is_err(),
        "self-check: the flush fails"
    );
    injector.clear();
    // The retry returns, and the flush after it names it.
    let lock = tree.get_flush_lock();
    tree.flush(&lock, 0)?;
    drop(lock);
    tree.insert("z", "last", 100);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    let tables = at(DB).join("tables");
    let set_aside = |crash: &CrashFs| -> lsm_tree::Result<usize> {
        Ok(crash
            .read_dir(&tables)?
            .iter()
            .filter(|entry| entry.file_name.ends_with(".torn-flush"))
            .count())
    };
    assert_eq!(set_aside(&crash)?, 0, "self-check: nothing set aside yet");

    let tree = open(Arc::new(crash.clone()))?;
    for i in (0..64u64).step_by(7) {
        assert_eq!(
            value(&tree, &format!("k{i:03}"))?.as_deref(),
            Some(filler.as_str()),
            "k{i:03}"
        );
    }
    assert_eq!(value(&tree, "z")?.as_deref(), Some("last"));
    // The values above are all the retry's: the failed flush's tables that
    // survived are set aside under their own names, not taken in.
    assert!(
        set_aside(&crash)? > 0,
        "the failed flush's surviving tables are set aside"
    );
    Ok(())
}

/// A flush that failed after writing whole tables, which could not be
/// removed, is not taken in beside the retry that wrote its memtables again,
/// when the process dies before a persist names the retry. Guards against an
/// open that holds every entry of those memtables twice (a merge operand
/// applied twice).
#[test]
fn a_whole_failed_flush_is_not_taken_in_beside_its_retry() -> lsm_tree::Result<()> {
    use lsm_tree::io::ErrorKind;
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    tree.insert("b", "2", 1);
    // The table is written and synced whole; the folder's sync fails, and so
    // does the removal of the table.
    let injector = disk.fs.injector();
    injector.arm(
        FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );
    injector
        .arm(FaultRule::new(FaultOp::RemoveFile, Fault::Error(ErrorKind::Other)).on_path("tables"));
    assert!(
        tree.flush_active_memtable(0).is_err(),
        "self-check: the flush fails"
    );
    injector.clear();
    let lock = tree.get_flush_lock();
    tree.flush(&lock, 0)?;
    drop(lock);

    // The process dies: the disk keeps everything, the close persists nothing.
    for op in [FaultOp::Open, FaultOp::RemoveFile, FaultOp::Rename] {
        injector.arm(FaultRule::new(op, Fault::Error(ErrorKind::Other)));
    }
    drop(tree);
    let crash = disk.crash.clone();
    // The first flush's table, the failed attempt's and the retry's all
    // reach the reopen.
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?.len(),
        3,
        "self-check: both attempts' tables are on the disk"
    );

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "b")?.as_deref(), Some("2"));
    assert_eq!(
        tree.table_count(),
        2,
        "the retry's table and the first flush's, not the failed one beside them"
    );
    Ok(())
}

/// A flush that failed after writing a whole table, which could not be
/// removed, stays out after a clean close of a tree with no level route: the
/// close records that the manifest decides it. Guards against a close that
/// skips its edit for such a tree and leaves the failed flush to an open,
/// which takes in the table of the last flush above the recorded watermark.
#[test]
fn a_whole_failed_flush_stays_out_after_a_clean_close() -> lsm_tree::Result<()> {
    use lsm_tree::io::ErrorKind;
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    tree.insert("b", "2", 1);
    // The table is written and synced whole; the folder's sync fails, and so
    // does the removal of the table.
    let injector = disk.fs.injector();
    injector.arm(
        FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );
    injector
        .arm(FaultRule::new(FaultOp::RemoveFile, Fault::Error(ErrorKind::Other)).on_path("tables"));
    assert!(
        tree.flush_active_memtable(0).is_err(),
        "self-check: the flush fails"
    );
    injector.clear();
    // A clean close: nothing fails.
    drop(tree);
    let crash = disk.crash.clone();
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?.len(),
        2,
        "self-check: the failed flush's table is on the disk"
    );

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "b")?, None, "the failed flush is not taken in");
    assert_eq!(tree.table_count(), 1, "only the first flush's table");
    Ok(())
}

/// A flush whose blob file kept its trailer and lost frames is not taken in:
/// the latest flush, which never returned, is set aside, and the open reads
/// without it. Guards against an open that adopts the blob file on its index
/// and fails every read of its values after.
#[test]
fn a_flush_whose_blob_frames_did_not_reach_the_disk_is_left_out() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = blob_config(disk.fs()).open()?;
    tree.insert("a", noise(8_192, 1), 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let blobs = at(DB).join("blobs");
    let torn = added_by(&disk.crash, &blobs, || {
        tree.insert("b", noise(8_192, 2), 1);
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert_eq!(torn.len(), 1, "self-check: the flush wrote one blob file");
    let crash = disk.power_loss(tree);
    // A payload byte of the value's frame, well inside it.
    damage(&crash, &blobs.join(torn[0].to_string()), 2_048)?;

    let tree = blob_config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "b")?, None, "the flush is left out");
    assert!(value(&tree, "a")?.is_some());
    Ok(())
}

/// A repair that keeps a returned flush's damaged table for its scan keeps the
/// blob files it refers to: the rows the scan salvages read their values.
/// Guards against a sweep that removes them before the scan runs.
#[test]
fn a_repair_keeps_the_blob_files_of_a_damaged_returned_flush() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = blob_config(disk.fs()).open()?;
    tree.insert("0", "x", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let tables = at(DB).join("tables");
    let damaged = added_by(&disk.crash, &tables, || {
        for i in 0..2_000u64 {
            tree.insert(format!("k{i:04}"), noise(64, i), 1 + i);
        }
        tree.flush_active_memtable(0).map(drop)
    })?;
    assert_eq!(damaged.len(), 1, "self-check: the flush wrote one table");
    tree.insert("z", "x", 10_000);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    // The first data block: the later rows still read.
    damage(&crash, &tables.join(damaged[0].to_string()), 40)?;

    let disk = Disk::over(crash);
    let report = blob_config(disk.fs()).repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 1,
        "self-check: the scan salvages the table"
    );
    let tree = blob_config(disk.fs()).open()?;
    assert_eq!(
        tree.get("k1999", u64::MAX)?.as_deref(),
        Some(noise(64, 1_999).as_slice()),
        "a salvaged row reads its value"
    );
    Ok(())
}

/// A flush of several tables, with range tombstones across them, reads the
/// same after a power loss as before: the open places its tables as the
/// flush's install did, each a run of its own that the placement merges when
/// disjoint.
#[test]
fn a_flush_of_overlapping_tables_reads_the_same_after_a_power_loss() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).table_target_size(1_024).open()?;
    let filler = "y".repeat(256);
    for i in 0..64u64 {
        tree.insert(format!("run-{i:03}"), &filler, i);
    }
    tree.flush_active_memtable(0)?;
    tree.remove_range("run-010", "run-050", 100);
    for i in 0..64u64 {
        tree.insert(format!("run-{i:03}"), "new", 200 + i);
    }
    tree.remove_range("run-020", "run-030", 300);
    tree.flush_active_memtable(0)?;
    let expected: Vec<Option<String>> = (0..64u64)
        .map(|i| value(&tree, &format!("run-{i:03}")))
        .collect::<lsm_tree::Result<_>>()?;
    let crash = disk.power_loss(tree);

    let tree = config(Arc::new(crash)).table_target_size(1_024).open()?;
    for (i, want) in (0..64u64).zip(&expected) {
        assert_eq!(&value(&tree, &format!("run-{i:03}"))?, want, "run-{i:03}");
    }
    Ok(())
}

/// An open that installs a flush whose files never reached the disk (its
/// process died before their sync) makes them durable before a manifest names
/// them: a power loss after that open keeps the tree openable. Guards against
/// an open that persists a manifest naming tables only the page cache holds.
#[test]
fn an_open_syncs_the_flushes_it_installs() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    // The process dies inside the flush's sync: its table is written and
    // stays, unsynced.
    disk.fs.injector().arm(FaultRule::new(
        FaultOp::RemoveFile,
        Fault::Error(lsm_tree::io::ErrorKind::Other),
    ));
    disk.fail_once(FaultOp::SyncData, "tables");
    assert!(
        tree.flush_active_memtable(0).is_err(),
        "the flush fails on its table's sync"
    );
    // Nothing more is written on the way out.
    for op in [FaultOp::Open, FaultOp::Rename] {
        disk.fs.injector().arm(FaultRule::new(
            op,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        ));
    }
    drop(tree);
    disk.fs.injector().clear();

    // Power is lost right after the open: only what the open synced stays,
    // with no later persist to make the table durable for it.
    let tree = config(disk.fs()).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    let crash = disk.power_loss(tree);

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    Ok(())
}

/// A repair over a manifest that loads keeps the flushes that returned since
/// it last persisted. Guards against the repair's sweep of tables the
/// manifest does not name removing ones an open installs from their own
/// description.
#[test]
fn a_repair_keeps_the_flushes_no_manifest_names_yet() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    tree.insert("b", "2", 1);
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);

    let fs: Arc<dyn Fs> = Arc::new(crash);
    config(fs.clone()).repair()?;
    let tree = config(fs).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("1"));
    assert_eq!(value(&tree, "b")?.as_deref(), Some("2"));
    Ok(())
}

/// A repair decides every flush whose table it found, the ones it leaves out
/// included: a flush table the rebuilt manifest leaves out, still on disk when
/// its removal after the commit fails, is not installed by the next open.
/// Guards against a rebuilt manifest that decides only the flushes of the
/// tables it keeps.
#[test]
fn a_flush_a_repair_left_out_stays_out() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    // The later flush's table stays on disk after the compaction that took it
    // in, as when the power goes before its removal; the earlier one is gone.
    let later = at(DB).join("tables").join("1");
    disk.fs.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        )
        .on_path(later.to_str().unwrap_or_default()),
    );
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    tree.insert("a", "2", 1);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(tree.table_count(), 1);
    let crash = disk.power_loss(tree);
    // The earlier input is gone, whether its removal ran before the power
    // went or not.
    match crash.remove_file(&at(DB).join("tables").join("0")) {
        Ok(()) => {}
        Err(e) if e.kind() == lsm_tree::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?,
        [1, 2],
        "self-check: the later input stayed beside the output"
    );

    // The manifest is lost: the repair rebuilds one from the tables.
    for entry in crash.read_dir(&at(DB))? {
        if entry.file_name.starts_with('v') || entry.file_name.starts_with("edits-") {
            crash.remove_file(&at(DB).join(&entry.file_name))?;
        }
    }
    let disk = Disk::over(crash);
    disk.fs.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        )
        .on_path(later.to_str().unwrap_or_default()),
    );
    // The repair commits its manifest, leaving the input out, and its removal
    // of that input fails after the commit.
    match config(disk.fs()).repair() {
        Err(lsm_tree::Error::RepairedButUnopened { report, cause }) => {
            assert!(
                matches!(*cause, lsm_tree::Error::Io(_)),
                "the failure is the removal after the commit: {cause:?}"
            );
            assert_eq!(report.excluded_files.len(), 1, "the input is left out");
        }
        other => panic!("self-check: the repair commits, then fails its cleanup: {other:?}"),
    }
    disk.fs.injector().clear();

    let tree = config(disk.fs()).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("2"));
    assert_eq!(tree.table_count(), 1, "a left-out flush came back");
    Ok(())
}

/// Two versions of `"a"` in one flush that collects the older, taken from
/// `seqno`. Returns the retention floor the flush raised.
fn flush_collecting(tree: &AnyTree, seqno: &SequenceNumberCounter) -> lsm_tree::Result<u64> {
    tree.insert("a", "x".repeat(512), seqno.next());
    tree.insert("a", "y".repeat(512), seqno.next());
    tree.flush_active_memtable(seqno.get())?;
    let floor = tree.retention_floor();
    assert!(floor > 0, "self-check: the flush collected history");
    Ok(floor)
}

/// Two flushed versions of `"a"` and a compaction that collects the older, so
/// the floor it raises is in the manifest alone. Returns that floor.
fn compact_collecting(tree: &AnyTree, seqno: &SequenceNumberCounter) -> lsm_tree::Result<u64> {
    for version in ["1", "2"] {
        tree.insert("a", version, seqno.next());
        tree.flush_active_memtable(0)?;
    }
    tree.major_compact(u64::MAX, seqno.get())?;
    let floor = tree.retention_floor();
    assert!(floor > 0, "self-check: the compaction collected history");
    Ok(floor)
}

/// Removes every manifest file of the tree at [`DB`].
fn lose_manifest(crash: &CrashFs) -> lsm_tree::Result<()> {
    for entry in crash.read_dir(&at(DB))? {
        if entry.file_name.starts_with('v') || entry.file_name.starts_with("edits-") {
            crash.remove_file(&at(DB).join(&entry.file_name))?;
        }
    }
    Ok(())
}

/// The one manifest file of the tree at [`DB`] whose name begins with `prefix`.
fn manifest_file(crash: &CrashFs, prefix: &str) -> lsm_tree::Result<PathBuf> {
    let mut names = crash
        .read_dir(&at(DB))?
        .into_iter()
        .map(|entry| entry.file_name)
        .filter(|name| name.starts_with(prefix));
    let name = names.next().expect("a manifest file");
    assert_eq!(names.next(), None, "self-check: one generation");
    Ok(at(DB).join(name))
}

/// The retention floor of the tree a repair of the disk `crash` leaves, with
/// `next` the counter's restored value.
fn floor_after_repair(crash: CrashFs, next: u64) -> lsm_tree::Result<u64> {
    let open =
        |crash: &CrashFs| counted_config(Arc::new(crash.clone()), SequenceNumberCounter::new(next));
    open(&crash).repair()?;
    Ok(open(&crash).open()?.retention_floor())
}

/// A returned flush the medium damaged is not taken in whole, and the history
/// it collected is gone all the same: the repair beside the readable manifest
/// keeps the floor its tables record. Guards against a repair serving the
/// snapshots that flush had made unanswerable.
#[test]
fn a_repair_keeps_the_floor_of_a_damaged_returned_flush() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let seqno = SequenceNumberCounter::default();
    let tree = counted_config(disk.fs(), seqno.clone()).open()?;
    let tables = at(DB).join("tables");
    let mut floor = 0;
    let damaged = added_by(&disk.crash, &tables, || {
        floor = flush_collecting(&tree, &seqno)?;
        Ok(())
    })?;
    // A later flush, whose table names the damaged one as returned.
    tree.insert("b", "2", seqno.next());
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    damage(&crash, &tables.join(damaged[0].to_string()), 40)?;

    assert_eq!(floor_after_repair(crash, seqno.get())?, floor);
    Ok(())
}

/// With the manifest gone, a floor a flush raised is still in its table, and
/// the repair takes it from there. Guards against a rebuilt tree answering
/// snapshots its own tables say were collected.
#[test]
fn a_repair_without_a_manifest_keeps_the_floor_a_flush_records() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let seqno = SequenceNumberCounter::default();
    let tree = counted_config(disk.fs(), seqno.clone()).open()?;
    let floor = flush_collecting(&tree, &seqno)?;
    let crash = disk.power_loss(tree);
    lose_manifest(&crash)?;

    assert_eq!(floor_after_repair(crash, seqno.get())?, floor);
    Ok(())
}

/// A table a `clear` dropped says nothing about the content that followed,
/// for which the caller lowered the floor. Guards against a repair raising the
/// floor again from a replaced table the power loss left behind.
#[test]
fn a_repair_takes_no_floor_from_a_table_a_clear_dropped() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let seqno = SequenceNumberCounter::default();
    let tree = counted_config(disk.fs(), seqno.clone()).open()?;
    let tables = at(DB).join("tables");
    let dropped = added_by(&disk.crash, &tables, || {
        flush_collecting(&tree, &seqno).map(drop)
    })?;
    let dropped = tables.join(dropped[0].to_string());
    disk.fs.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        )
        .on_path(dropped.to_str().unwrap_or_default()),
    );
    tree.clear()?;
    tree.lower_retention_floor(0)?;
    tree.insert("b", "2", seqno.next());
    tree.flush_active_memtable(0)?;
    let crash = disk.power_loss(tree);
    assert!(
        crash.exists(&dropped)?,
        "self-check: the dropped table is on disk"
    );
    lose_manifest(&crash)?;

    assert_eq!(floor_after_repair(crash, seqno.get())?, 0);
    Ok(())
}

/// An edit log damaged at its end still says, before the damage, what floor
/// the tree had, a lowered one included: the table of a flush that log
/// already decided does not raise it again. Guards against a repair that
/// drops the whole manifest over one damaged edit.
#[test]
fn a_repair_keeps_the_floor_recorded_before_a_damaged_edit() -> lsm_tree::Result<()> {
    for lowered in [false, true] {
        let disk = Disk::new();
        let seqno = SequenceNumberCounter::default();
        let tree = counted_config(disk.fs(), seqno.clone()).open()?;
        let mut floor = if lowered {
            flush_collecting(&tree, &seqno)?
        } else {
            compact_collecting(&tree, &seqno)?
        };
        if lowered {
            tree.lower_retention_floor(floor - 1)?;
            floor -= 1;
        }
        let intact = edit_log_bytes(&disk.crash)?;
        tree.insert("b", "2", seqno.next());
        tree.flush_active_memtable(0)?;
        tree.persist_flushes()?;
        assert!(
            edit_log_bytes(&disk.crash)? > intact,
            "self-check: one more edit"
        );
        let crash = disk.power_loss(tree);
        // Past the record's length and checksum, in its payload.
        damage(&crash, &manifest_file(&crash, "edits-")?, intact + 12)?;

        assert_eq!(
            floor_after_repair(crash, seqno.get())?,
            floor,
            "lowered: {lowered}"
        );
    }
    Ok(())
}

/// A snapshot that does not open leaves its edit log readable, and the log
/// says the floor. Guards against a repair that reads the log only through
/// the snapshot.
#[test]
fn a_repair_keeps_the_floor_the_log_of_a_lost_snapshot_records() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let seqno = SequenceNumberCounter::default();
    let tree = counted_config(disk.fs(), seqno.clone()).open()?;
    let floor = compact_collecting(&tree, &seqno)?;
    let crash = disk.power_loss(tree);
    crash
        .open(
            &manifest_file(&crash, "v")?,
            &lsm_tree::fs::FsOpenOptions::new()
                .write(true)
                .truncate(true),
        )?
        .sync_all()?;

    assert_eq!(floor_after_repair(crash, seqno.get())?, floor);
    Ok(())
}

/// A compaction of flushed tables decides their flushes: the inputs it
/// replaced, still on disk after a power loss that took their deletion, are
/// not installed beside its output. Guards against a flush's tables coming
/// back next to the table that replaced them.
#[test]
fn a_compacted_flush_does_not_come_back_beside_its_output() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = config(disk.fs()).open()?;
    tree.insert("a", "1", 0);
    tree.flush_active_memtable(0)?;
    tree.insert("a", "2", 1);
    tree.flush_active_memtable(0)?;
    // The inputs' deletions never happen: they reach the open.
    disk.fs.injector().arm(FaultRule::new(
        FaultOp::RemoveFile,
        Fault::Error(lsm_tree::io::ErrorKind::Other),
    ));
    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(tree.table_count(), 1);
    let crash = disk.power_loss(tree);
    assert_eq!(
        data_files(&crash, &at(DB).join("tables"))?.len(),
        3,
        "self-check: both inputs and the output are on disk"
    );

    let tree = config(Arc::new(crash)).open()?;
    assert_eq!(value(&tree, "a")?.as_deref(), Some("2"));
    assert_eq!(tree.table_count(), 1);
    Ok(())
}
