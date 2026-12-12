// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Compactions whose durability waits for `persist_flushes`: what a deferred
//! compaction syncs, which files it keeps for the persisted version and when
//! it lets them go, what a power loss leaves before, during and after the
//! barrier, and how the space checks count the files it keeps.

use lsm_tree::config::{CompactionDurability, FlushDurability};
use lsm_tree::fs::{
    CountingFs, CrashFs, Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs, WriteOrigin,
};
use lsm_tree::{AbstractTree, AnyTree, Config, Error, KvSeparationOptions, SequenceNumberCounter};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use test_log::test;

const DB: &str = "/db";

/// `path` as a tree opened at it names it: a config makes its path absolute,
/// which on Windows puts a drive in front of `/db`.
fn at(path: &str) -> PathBuf {
    std::path::absolute(path).expect("an absolute path")
}

/// The tables folder of the tree at [`DB`].
fn tables() -> PathBuf {
    at(DB).join("tables")
}

/// A disk a power loss can take, and the backend a tree runs on it through.
struct Disk {
    crash: CrashFs,
    fs: Arc<FaultFs<CrashFs>>,
}

impl Disk {
    fn new() -> Self {
        let crash = CrashFs::new(MemFs::new());
        Self {
            fs: Arc::new(FaultFs::new(crash.clone())),
            crash,
        }
    }

    /// The backend a tree runs on.
    fn fs(&self) -> Arc<dyn Fs> {
        self.fs.clone()
    }

    /// Cuts the power under `tree` and returns the disk as it comes back. The
    /// process goes down with the power: the tree, dropped after it, changes
    /// nothing on the disk on its way out, and what was never synced is gone.
    /// A file the tree let go of is truncated before it is unlinked, unless
    /// its link count cannot be read: that probe fails too, so a held input
    /// dropped with the tree keeps its bytes.
    fn power_loss(self, tree: AnyTree) -> CrashFs {
        self.fs.injector().clear();
        for op in [
            FaultOp::Open,
            FaultOp::RemoveFile,
            FaultOp::Rename,
            FaultOp::CreateDir,
            FaultOp::CreateDirAll,
            FaultOp::SyncDirectory,
            FaultOp::HardLink,
            FaultOp::HardLinkCount,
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

/// A tree at [`DB`] on `fs` whose flushes and compactions both wait for
/// `persist_flushes`, with no table file pool: a refill would sync the folder
/// for files of its own.
fn deferred(fs: Arc<dyn Fs>) -> Config {
    Config::new(
        DB,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs)
    .flush_durability(FlushDurability::Deferred)
    .compaction_durability(CompactionDurability::Deferred)
    .table_file_pool(0)
}

/// The tree under `config`, failing the test when it does not open.
fn open(config: Config) -> AnyTree {
    config.open().expect("the tree opens")
}

/// The value of `key`, as a string.
fn value(tree: &AnyTree, key: &str) -> Option<String> {
    tree.get(key, u64::MAX)
        .expect("get")
        .map(|v| String::from_utf8(v.to_vec()).expect("utf-8 value"))
}

/// The ids of the files in `folder` on `fs` named like tables and holding
/// data: an empty one is a pooled file, kept for a table to come.
fn table_files(fs: &dyn Fs, folder: &Path) -> Vec<u64> {
    let mut ids: Vec<u64> = fs
        .read_dir(folder)
        .expect("tables folder")
        .into_iter()
        .filter_map(|entry| {
            let id = entry.file_name.parse::<u64>().ok()?;
            let len = fs.metadata(&folder.join(&entry.file_name)).ok()?.len;
            (len > 0).then_some(id)
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// The ids of the tables `tree` names.
fn named_tables(tree: &AnyTree) -> Vec<u64> {
    let mut ids: Vec<u64> = tree
        .current_version()
        .iter_tables()
        .map(lsm_tree::Table::id)
        .collect();
    ids.sort_unstable();
    ids
}

/// Three keys, each flushed into a table of its own, and persisted.
fn three_persisted_tables(tree: &AnyTree) -> lsm_tree::Result<()> {
    for (seqno, key) in [(0, "a"), (1, "b"), (2, "c")] {
        tree.insert(key, "v", seqno);
        tree.flush_active_memtable(0)?;
    }
    tree.persist_flushes()
}

/// A deferred compaction issues no sync of a table, a blob file, a folder or
/// the manifest; the barrier issues them. Guards against a writer, a folder
/// sync or a manifest edit left on the compaction path, which would put the
/// tree's own syncs back beside the caller's log.
#[test]
fn a_deferred_compaction_syncs_nothing_until_the_barrier() -> lsm_tree::Result<()> {
    let fs = Arc::new(CountingFs::new(Arc::new(MemFs::new())));
    let tree = open(deferred(fs.clone()));
    three_persisted_tables(&tree)?;

    let before = fs.stats().snapshot();
    tree.major_compact(u64::MAX, 0)?;
    let compacted = fs
        .stats()
        .snapshot()
        .since(&before)
        .expect("one counter set");
    assert_eq!(compacted.syncs(), 0, "the compaction synced: {compacted:?}");
    assert_eq!(tree.table_count(), 1);
    for key in ["a", "b", "c"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
    }

    let before = fs.stats().snapshot();
    tree.persist_flushes()?;
    let persisted = fs
        .stats()
        .snapshot()
        .since(&before)
        .expect("one counter set");
    assert!(
        persisted.origin(WriteOrigin::CompactionTable).syncs >= 1,
        "the barrier syncs the output: {persisted:?}"
    );
    assert!(
        persisted.origin(WriteOrigin::Manifest).syncs >= 1,
        "the barrier writes the manifest: {persisted:?}"
    );
    Ok(())
}

/// Under the default durability a compaction still syncs its output and the
/// manifest on its own. Guards against the setting leaking into the default,
/// whose callers rely on a compaction that returns being durable.
#[test]
fn a_synced_compaction_syncs_its_output_and_the_manifest() -> lsm_tree::Result<()> {
    let fs = Arc::new(CountingFs::new(Arc::new(MemFs::new())));
    let tree = open(deferred(fs.clone()).compaction_durability(CompactionDurability::Synced));
    three_persisted_tables(&tree)?;

    let before = fs.stats().snapshot();
    tree.major_compact(u64::MAX, 0)?;
    let compacted = fs
        .stats()
        .snapshot()
        .since(&before)
        .expect("one counter set");
    assert!(
        compacted.origin(WriteOrigin::CompactionTable).syncs >= 1,
        "the output is synced: {compacted:?}"
    );
    assert!(
        compacted.origin(WriteOrigin::Manifest).syncs >= 1,
        "the manifest is written: {compacted:?}"
    );
    assert_eq!(tree.held_bytes(), 0, "nothing is held for a later persist");
    Ok(())
}

/// A deferred compaction keeps its inputs on disk and counts them as held
/// until the barrier, which lets them go. Guards against an input unlinked
/// while the manifest on disk still names it, which a power loss would turn
/// into a tree that cannot open, and against held bytes that never return to
/// zero.
#[test]
fn the_inputs_stay_on_disk_until_the_barrier() -> lsm_tree::Result<()> {
    let mem = MemFs::new();
    let tree = open(deferred(Arc::new(mem.clone())));
    three_persisted_tables(&tree)?;
    let inputs = named_tables(&tree);
    assert_eq!(tree.held_bytes(), 0);

    tree.major_compact(u64::MAX, 0)?;
    let output = named_tables(&tree);
    assert_eq!(output.len(), 1);
    let mut on_disk = inputs.clone();
    on_disk.extend(&output);
    on_disk.sort_unstable();
    assert_eq!(
        table_files(&mem, &tables()),
        on_disk,
        "the inputs stay beside the output"
    );
    assert!(tree.held_bytes() > 0, "the inputs are held");
    #[cfg(feature = "metrics")]
    if let AnyTree::Standard(t) = &tree {
        assert_eq!(t.metrics().held_bytes(), tree.held_bytes());
    }

    tree.persist_flushes()?;
    assert_eq!(tree.held_bytes(), 0, "the barrier lets them go");
    assert_eq!(
        table_files(&mem, &tables()),
        output,
        "only the output is left"
    );
    #[cfg(feature = "metrics")]
    if let AnyTree::Standard(t) = &tree {
        assert_eq!(t.metrics().held_bytes(), 0);
    }
    Ok(())
}

/// Two compactions before one barrier: the output of the first, consumed by
/// the second, is named by no persisted version and goes at once, while the
/// inputs of the first stay until the barrier. Guards against an intermediate
/// output kept for a persist that will never name it, and against the first
/// compaction's inputs going with it.
#[test]
fn a_chain_of_compactions_lets_go_of_its_intermediate_output_at_once() -> lsm_tree::Result<()> {
    let mem = MemFs::new();
    let tree = open(deferred(Arc::new(mem.clone())));
    for (seqno, key) in [(0, "a"), (1, "b")] {
        tree.insert(key, "v", seqno);
        tree.flush_active_memtable(0)?;
    }
    tree.persist_flushes()?;
    let persisted = named_tables(&tree);

    tree.major_compact(u64::MAX, 0)?;
    let intermediate = named_tables(&tree);
    tree.insert("c", "v", 2);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 0)?;
    let output = named_tables(&tree);
    assert_eq!(output.len(), 1);
    assert!(!intermediate.contains(&output[0]));

    let mut expected = persisted.clone();
    expected.extend(&output);
    expected.sort_unstable();
    assert_eq!(
        table_files(&mem, &tables()),
        expected,
        "the persisted inputs and the last output, nothing in between"
    );

    tree.persist_flushes()?;
    assert_eq!(table_files(&mem, &tables()), output);
    for key in ["a", "b", "c"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
    }
    Ok(())
}

/// A power loss after a deferred compaction and before the barrier opens the
/// tree at the last persisted state: its inputs with every key, and no output
/// left on disk. Guards against a compaction's version reaching the manifest
/// before its output is synced, and against an output left as an orphan.
#[test]
fn a_power_loss_before_the_barrier_reopens_at_the_inputs() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(deferred(disk.fs()));
    three_persisted_tables(&tree)?;
    let inputs = named_tables(&tree);
    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(tree.table_count(), 1);

    let crash = disk.power_loss(tree);
    let tree = open(deferred(Arc::new(crash.clone())));
    assert_eq!(named_tables(&tree), inputs, "the persisted state");
    for key in ["a", "b", "c"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
    }
    assert_eq!(
        table_files(&crash, &tables()),
        inputs,
        "no output is left on disk"
    );
    assert_eq!(tree.held_bytes(), 0);
    Ok(())
}

/// What the barrier persisted survives a power loss, with no input left.
/// Guards against a barrier that writes the manifest without syncing the
/// compaction's output.
#[test]
fn a_power_loss_after_the_barrier_keeps_the_compaction() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(deferred(disk.fs()));
    three_persisted_tables(&tree)?;
    tree.major_compact(u64::MAX, 0)?;
    let output = named_tables(&tree);
    tree.persist_flushes()?;

    let crash = disk.power_loss(tree);
    let tree = open(deferred(Arc::new(crash.clone())));
    assert_eq!(named_tables(&tree), output);
    for key in ["a", "b", "c"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
    }
    assert_eq!(table_files(&crash, &tables()), output);
    Ok(())
}

/// The tree with three persisted tables and a deferred compaction of them
/// installed on `disk`, with its tables before and after the compaction.
fn compacted_unpersisted(disk: &Disk) -> lsm_tree::Result<(AnyTree, Vec<u64>, Vec<u64>)> {
    let tree = open(deferred(disk.fs()));
    three_persisted_tables(&tree)?;
    let inputs = named_tables(&tree);
    tree.major_compact(u64::MAX, 0)?;
    let output = named_tables(&tree);
    Ok((tree, inputs, output))
}

/// A power loss after each sync of a barrier over a deferred compaction: the
/// tree opens either at the inputs or at the output, every key there, every
/// file it names present and no other table left on disk. Guards against a
/// barrier whose order of syncs lets a manifest naming the output reach the
/// disk before the output does.
#[test]
fn a_power_loss_at_any_sync_of_the_barrier_opens_one_whole_state() -> lsm_tree::Result<()> {
    // How many syncs a barrier that runs to the end makes.
    let disk = Disk::new();
    let (tree, _, _) = compacted_unpersisted(&disk)?;
    drop(disk.fs.injector().take_syncs());
    tree.persist_flushes()?;
    let syncs = disk.fs.injector().take_syncs().len();
    assert!(syncs > 0, "the barrier syncs");

    for kept in 0..=syncs {
        let disk = Disk::new();
        let (tree, inputs, output) = compacted_unpersisted(&disk)?;
        disk.fs.injector().power_off_after_syncs(kept);
        let persisted = tree.persist_flushes();

        let crash = disk.power_loss(tree);
        let tree = open(deferred(Arc::new(crash.clone())));
        let named = named_tables(&tree);
        assert!(
            named == inputs || named == output,
            "after {kept} syncs: opened at {named:?}, neither {inputs:?} nor {output:?}"
        );
        if persisted.is_ok() {
            assert_eq!(named, output, "after {kept} syncs: an acknowledged barrier");
        }
        for key in ["a", "b", "c"] {
            assert_eq!(
                value(&tree, key).as_deref(),
                Some("v"),
                "after {kept} syncs: {key}"
            );
        }
        assert_eq!(
            table_files(&crash, &tables()),
            named,
            "after {kept} syncs: the tables on disk"
        );
        assert_eq!(tree.held_bytes(), 0, "after {kept} syncs");
    }
    Ok(())
}

/// A barrier that wrote the manifest and then failed to remove the inputs
/// leaves them as orphans, which the next open removes. Guards against a
/// failed removal that reopens with a file no version names, or fails the
/// barrier that already made its state durable.
#[test]
fn inputs_a_barrier_fails_to_remove_are_removed_on_open() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(deferred(disk.fs()));
    three_persisted_tables(&tree)?;
    let inputs = named_tables(&tree);
    tree.major_compact(u64::MAX, 0)?;
    let output = named_tables(&tree);

    disk.fs.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        )
        .on_path("tables"),
    );
    tree.persist_flushes()?;
    assert_eq!(
        tree.held_bytes(),
        0,
        "nothing is held once the manifest names the output"
    );
    // Truncated before the unlink, which failed: the entries are left.
    for id in &inputs {
        assert!(
            disk.crash.exists(&tables().join(id.to_string()))?,
            "the removal of {id} failed"
        );
    }

    let crash = disk.power_loss(tree);
    let tree = open(deferred(Arc::new(crash.clone())));
    assert_eq!(named_tables(&tree), output);
    assert_eq!(
        table_files(&crash, &tables()),
        output,
        "the orphans are removed"
    );
    for key in ["a", "b", "c"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
    }
    Ok(())
}

/// A blob tree's deferred compaction keeps the blob files its persisted
/// version names, and a power loss before the barrier reopens with every
/// value. Guards against a blob file dropped with the compaction while the
/// manifest on disk still names it.
#[test]
fn a_blob_trees_deferred_compaction_survives_a_power_loss() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let config = || {
        deferred(disk.fs())
            .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1)))
    };
    let tree = open(config());
    for seqno in 0..3_u64 {
        tree.insert("k", format!("value-{seqno}"), seqno);
        tree.insert(format!("other-{seqno}"), "x".repeat(64), seqno);
        tree.flush_active_memtable(0)?;
    }
    tree.persist_flushes()?;
    tree.major_compact(u64::MAX, u64::MAX)?;
    assert_eq!(value(&tree, "k").as_deref(), Some("value-2"));

    let crash = disk.power_loss(tree);
    let tree = open(
        deferred(Arc::new(crash))
            .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1))),
    );
    assert_eq!(value(&tree, "k").as_deref(), Some("value-2"));
    for seqno in 0..3_u64 {
        assert_eq!(
            value(&tree, &format!("other-{seqno}")).as_deref(),
            Some("x".repeat(64).as_str())
        );
    }
    Ok(())
}

/// The space check that refuses writes counts the held inputs as used, and
/// stops counting them once the barrier lets them go. Guards against a tight
/// disk filled past its quota by files only the persisted version still
/// names.
#[test]
fn the_write_quota_counts_the_held_bytes() -> lsm_tree::Result<()> {
    let tree = match open(deferred(Arc::new(MemFs::new()))) {
        AnyTree::Standard(tree) => tree,
        AnyTree::Blob(_) => panic!("expected a standard tree"),
    };
    for round in 0..3_u64 {
        for i in 0..200_u64 {
            tree.insert(
                format!("key{i:05}"),
                format!("value-{round}"),
                round * 200 + i,
            );
        }
        tree.flush_active_memtable(0)?;
    }
    tree.persist_flushes()?;
    tree.major_compact(u64::MAX, u64::MAX)?;
    let held = tree.held_bytes();
    assert!(held > 0);
    let current = tree.storage_stats()?.used_bytes;

    // A quota no write fits under: the refusal reports what the gate counts.
    tree.update_runtime_config(|c| {
        c.storage_admission_check = true;
        c.storage_limit_bytes = Some(1);
    })?;
    match tree.try_insert("k", "v", 1_000) {
        Err(Error::StorageFull { used, .. }) => {
            assert_eq!(used, current + held, "the held inputs count as used");
        }
        other => panic!("expected StorageFull, got {other:?}"),
    }

    tree.persist_flushes()?;
    assert_eq!(tree.held_bytes(), 0);
    match tree.try_insert("k", "v", 1_001) {
        Err(Error::StorageFull { used, .. }) => {
            assert_eq!(used, current, "nothing held once the barrier let them go");
        }
        other => panic!("expected StorageFull, got {other:?}"),
    }
    Ok(())
}

/// With writeback turned on, a file no sync follows until the barrier asks
/// for none, a deferred flush's table and a deferred compaction's alike,
/// while a synced flush still does. Guards against writeback pushing out
/// tables a compaction removes before any persist needs them, on the device
/// the caller's log syncs on.
#[test]
fn writeback_is_asked_only_for_files_a_sync_follows() -> lsm_tree::Result<()> {
    let fill = |tree: &AnyTree, base: u64| -> lsm_tree::Result<()> {
        for i in 0..2_000_u64 {
            tree.insert(format!("key{i:06}"), "v".repeat(100), base + i);
        }
        tree.flush_active_memtable(0)
    };

    let fs = Arc::new(CountingFs::new(Arc::new(MemFs::new())));
    let tree = open(deferred(fs.clone()).writeback_bytes(4_096));
    fill(&tree, 0)?;
    fill(&tree, 10_000)?;
    tree.major_compact(u64::MAX, 0)?;
    tree.persist_flushes()?;
    let deferred_writes = fs.stats().snapshot();
    assert_eq!(
        deferred_writes.origin(WriteOrigin::FlushTable).writebacks,
        0,
        "a deferred flush: {deferred_writes:?}"
    );
    assert_eq!(
        deferred_writes
            .origin(WriteOrigin::CompactionTable)
            .writebacks,
        0,
        "a deferred compaction: {deferred_writes:?}"
    );

    let fs = Arc::new(CountingFs::new(Arc::new(MemFs::new())));
    let tree = open(
        deferred(fs.clone())
            .flush_durability(FlushDurability::Synced)
            .writeback_bytes(4_096),
    );
    fill(&tree, 0)?;
    assert!(
        fs.stats()
            .snapshot()
            .origin(WriteOrigin::FlushTable)
            .writebacks
            > 0,
        "a synced flush still asks for writeback"
    );
    Ok(())
}
