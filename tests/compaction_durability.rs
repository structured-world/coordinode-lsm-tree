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

/// Waits until no table of `ids` on `fs` is an emptied file still waiting for
/// the background deleter's unlink, for at most a few seconds.
fn settle_removals(fs: &dyn Fs, ids: &[u64]) {
    let pending = || {
        ids.iter().any(|id| {
            fs.metadata(&tables().join(id.to_string()))
                .is_ok_and(|meta| meta.len == 0)
        })
    };
    for _ in 0..500 {
        if !pending() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("the background deleter did not unlink {ids:?}");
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

/// Synced flushes, which no manifest names yet and an open installs from
/// their own description, consumed by a deferred compaction before any
/// barrier: a power loss keeps every key they returned. Guards against such
/// an input let go once the current version stops naming it, while the
/// compaction's output is not yet durable and the manifest never named the
/// input, which would lose writes a flush acknowledged.
#[test]
fn a_deferred_compaction_keeps_synced_flushes_it_consumes_until_the_barrier() -> lsm_tree::Result<()>
{
    for blobs in [false, true] {
        let disk = Disk::new();
        let config = |fs: Arc<dyn Fs>| {
            let config = deferred(fs).flush_durability(FlushDurability::Synced);
            if blobs {
                config.with_kv_separation(Some(
                    KvSeparationOptions::default().separation_threshold(1),
                ))
            } else {
                config
            }
        };
        let tree = open(config(disk.fs()));
        for (seqno, key) in [(0, "a"), (1, "b"), (2, "c")] {
            tree.insert(key, "v", seqno);
            tree.flush_active_memtable(0)?;
        }
        let inputs = named_tables(&tree);
        tree.major_compact(u64::MAX, 0)?;
        assert_eq!(tree.table_count(), 1);
        let held = tree.held_bytes();
        // A file let go of is emptied at once and unlinked by the background
        // deleter: let it finish before the power goes, as it would long
        // before a barrier.
        settle_removals(&disk.crash, &inputs);

        let crash = disk.power_loss(tree);
        let tree = open(config(Arc::new(crash)));
        for key in ["a", "b", "c"] {
            assert_eq!(
                value(&tree, key).as_deref(),
                Some("v"),
                "blobs={blobs}: {key}"
            );
        }
        assert!(held > 0, "blobs={blobs}: the flushes were counted as held");
    }
    Ok(())
}

/// The persisted watermark a caller trims its log by keeps counting synced
/// flushes a deferred compaction consumed before any barrier: they stay on
/// disk and an open still installs them. Guards against the watermark going
/// back because a compaction ran, which would hold back a caller's trim.
#[test]
fn the_persisted_seqno_keeps_synced_flushes_a_deferred_compaction_consumed() -> lsm_tree::Result<()>
{
    let tree = open(deferred(Arc::new(MemFs::new())).flush_durability(FlushDurability::Synced));
    for seqno in 0..3_u64 {
        tree.insert(format!("k{seqno}"), "v", seqno);
        tree.flush_active_memtable(0)?;
    }
    assert_eq!(tree.get_highest_persisted_seqno(), Some(2));
    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(
        tree.get_highest_persisted_seqno(),
        Some(2),
        "the consumed flushes are still durable"
    );
    tree.persist_flushes()?;
    assert_eq!(tree.get_highest_persisted_seqno(), Some(2));
    Ok(())
}

/// A barrier that synced a deferred flush's table and then failed leaves it
/// unacknowledged; a deferred compaction consuming it must not take it for a
/// durable flush an open would find. Guards against the persisted watermark
/// naming a write a power loss takes, which would let a caller trim records
/// its log still has to replay.
#[test]
fn a_flush_a_failed_barrier_synced_is_not_counted_as_durable() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(deferred(disk.fs()));
    for (seqno, key) in [(0, "a"), (1, "b")] {
        tree.insert(key, "v", seqno);
        tree.flush_active_memtable(0)?;
    }
    // The tables' syncs pass; the sync of their folder fails.
    disk.fs.injector().arm(
        FaultRule::new(
            FaultOp::SyncDirectory,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        )
        .on_path("tables")
        .once(),
    );
    assert!(tree.persist_flushes().is_err(), "the barrier fails");
    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(
        tree.get_highest_persisted_seqno(),
        None,
        "nothing the barrier failed to persist is durable"
    );
    Ok(())
}

/// A tree whose close-time persist fails keeps on disk every file the
/// manifest it falls back to names: the inputs of a deferred compaction, let
/// go of in memory, stay for the next open. Guards against a failed close
/// unlinking files the persisted manifest still names, which would leave a
/// tree that does not open.
#[test]
fn a_failed_close_keeps_the_inputs_the_manifest_names() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(deferred(disk.fs()));
    three_persisted_tables(&tree)?;
    let inputs = named_tables(&tree);
    tree.major_compact(u64::MAX, 0)?;

    // The close-time persist cannot open the manifest log to write it.
    disk.fs.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(lsm_tree::io::ErrorKind::Other))
            .on_path("edits-"),
    );
    drop(tree);
    disk.fs.injector().clear();

    let tree = open(deferred(disk.fs()));
    assert_eq!(named_tables(&tree), inputs, "the persisted state");
    for key in ["a", "b", "c"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
    }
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

/// A deferred compaction that relocates a blob file writes the copy unsynced
/// and keeps the stale file for the persisted version, which a power loss
/// before the barrier reopens with every value from. Guards against the
/// relocated copy taken for durable by the persisted version, and against the
/// stale file removed while the manifest on disk still names it.
#[test]
fn a_deferred_blob_relocation_keeps_the_stale_file_until_the_barrier() -> lsm_tree::Result<()> {
    let big = "neptune!".repeat(16_000);
    let new_big = "winter!".repeat(16_000);
    let disk = Disk::new();
    let config = |fs: Arc<dyn Fs>| {
        deferred(fs)
            .with_kv_separation(Some(KvSeparationOptions::default().age_cutoff(1.0)))
            .blob_compression(lsm_tree::CompressionType::None)
    };
    let fs = Arc::new(CountingFs::new(disk.fs()));
    let tree = open(config(fs.clone()));
    tree.insert("big", big.as_str(), 0);
    tree.insert("big2", big.as_str(), 0);
    tree.flush_active_memtable(0)?;
    tree.insert("big", new_big.as_str(), 1);
    tree.flush_active_memtable(0)?;
    // The first records the stale value, the second relocates its file.
    tree.major_compact(64_000_000, 1_000)?;
    tree.persist_flushes()?;
    let before = fs.stats().snapshot();
    tree.major_compact(64_000_000, 1_000)?;
    let relocated = fs
        .stats()
        .snapshot()
        .since(&before)
        .expect("one counter set");
    assert!(
        relocated.origin(WriteOrigin::CompactionBlob).bytes > 0,
        "a blob file was relocated: {relocated:?}"
    );
    assert_eq!(relocated.syncs(), 0, "the relocation synced: {relocated:?}");
    assert!(tree.held_bytes() > 0, "the stale blob file is held");

    let crash = disk.power_loss(tree);
    let tree = open(config(Arc::new(crash)));
    assert_eq!(value(&tree, "big").as_deref(), Some(new_big.as_str()));
    assert_eq!(value(&tree, "big2").as_deref(), Some(big.as_str()));
    Ok(())
}

/// A deferred trivial move rewrites nothing and syncs nothing, and a power
/// loss before the barrier reopens with the table where the manifest left it.
/// Guards against a move that writes the manifest on its own.
#[test]
fn a_deferred_move_writes_nothing_until_the_barrier() -> lsm_tree::Result<()> {
    let fs = Arc::new(CountingFs::new(Arc::new(MemFs::new())));
    let tree = open(deferred(fs.clone()));
    tree.insert("a", "v", 0);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;

    let before = fs.stats().snapshot();
    tree.compact(Arc::new(lsm_tree::compaction::MoveDown(0, 2)), 0)?;
    let moved = fs
        .stats()
        .snapshot()
        .since(&before)
        .expect("one counter set");
    assert_eq!(moved.syncs(), 0, "the move synced: {moved:?}");
    assert_eq!(tree.held_bytes(), 0, "a move lets go of no file");
    assert_eq!(tree.level_table_count(2), Some(1), "moved in memory");

    let before = fs.stats().snapshot();
    tree.persist_flushes()?;
    let persisted = fs
        .stats()
        .snapshot()
        .since(&before)
        .expect("one counter set");
    assert!(
        persisted.origin(WriteOrigin::Manifest).syncs >= 1,
        "the barrier writes the move: {persisted:?}"
    );
    assert_eq!(value(&tree, "a").as_deref(), Some("v"));
    Ok(())
}

/// A power loss after a deferred move and before the barrier reopens the
/// table where the manifest left it, and after the barrier where it moved.
/// Guards against a move that reaches the manifest without a barrier, and
/// against a barrier that leaves it out.
#[test]
fn a_deferred_move_reaches_the_manifest_only_at_the_barrier() -> lsm_tree::Result<()> {
    for barrier in [false, true] {
        let disk = Disk::new();
        let tree = open(deferred(disk.fs()));
        tree.insert("a", "v", 0);
        tree.flush_active_memtable(0)?;
        tree.persist_flushes()?;
        tree.compact(Arc::new(lsm_tree::compaction::MoveDown(0, 2)), 0)?;
        if barrier {
            tree.persist_flushes()?;
        }

        let crash = disk.power_loss(tree);
        let tree = open(deferred(Arc::new(crash)));
        let (level, other) = if barrier { (2, 0) } else { (0, 2) };
        assert_eq!(
            tree.level_table_count(level),
            Some(1),
            "barrier={barrier}: the table's level"
        );
        assert_eq!(tree.level_table_count(other), Some(0), "barrier={barrier}");
        assert_eq!(value(&tree, "a").as_deref(), Some("v"), "barrier={barrier}");
    }
    Ok(())
}

/// After an install whose manifest write failed, a deferred compaction writes
/// the manifest on its own: the failed append may have left a torn record,
/// which an open refuses the store over until a rotation supersedes it.
/// Guards against a deferred install leaving that record for a power loss to
/// find.
#[test]
fn a_deferred_compaction_after_a_failed_write_rotates_the_manifest() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(deferred(disk.fs()));
    for (seqno, key) in [(0, "a"), (1, "b")] {
        tree.insert(key, "v", seqno);
        tree.flush_active_memtable(0)?;
    }
    disk.fs.injector().arm(
        FaultRule::new(FaultOp::Write, Fault::Error(lsm_tree::io::ErrorKind::Other))
            .on_path("edits-")
            .once(),
    );
    assert!(tree.persist_flushes().is_err(), "the barrier fails");

    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(
        tree.held_bytes(),
        0,
        "the compaction persisted on its own, holding nothing"
    );

    let crash = disk.power_loss(tree);
    let tree = open(deferred(Arc::new(crash)));
    for key in ["a", "b"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
    }
    assert_eq!(tree.table_count(), 1, "the compaction is durable");
    Ok(())
}

/// A row reusing a reference into a blob file a deferred relocation wrote,
/// flushed by a synced flush: the flush's acknowledgement covers the object
/// its table names, so a power loss before the barrier keeps the row. Guards
/// against a synced flush whose table points into a blob file no sync has
/// made durable, which an open would then have to take for a torn flush.
#[test]
fn a_synced_flush_reusing_a_relocated_reference_survives_a_power_loss() -> lsm_tree::Result<()> {
    use lsm_tree::blob_tree::field_row::{Cell, FIRST_FIELD_COLUMN, Field};

    let status = FIRST_FIELD_COLUMN;
    let body_column = FIRST_FIELD_COLUMN + 1;
    let body = vec![b'b'; 64_000];
    let junk = vec![b'j'; 64_000];
    let disk = Disk::new();
    let config = |fs: Arc<dyn Fs>| {
        deferred(fs)
            .flush_durability(FlushDurability::Synced)
            .with_kv_separation(Some(
                KvSeparationOptions::default()
                    .separation_threshold(64)
                    .age_cutoff(1.0),
            ))
            .blob_compression(lsm_tree::CompressionType::None)
    };
    let AnyTree::Blob(tree) = open(config(disk.fs())) else {
        panic!("a blob tree");
    };
    tree.insert_cells(
        "doc",
        &[
            Field::bytes(status, b"draft"),
            Field::bytes(body_column, &body),
        ],
        0,
    )?;
    tree.insert("junk", junk.as_slice(), 0);
    tree.flush_active_memtable(0)?;
    tree.insert("junk", "small", 1);
    tree.flush_active_memtable(0)?;
    // The blob file the body lies in, read through the row's reference.
    let body_file = |tree: &lsm_tree::BlobTree| -> lsm_tree::Result<u64> {
        let row = tree.get_cells("doc", u64::MAX)?.expect("the row");
        let field = row
            .fields()?
            .into_iter()
            .find(|field| field.column == body_column)
            .expect("the body");
        let Cell::Ref(reference) = field.cell else {
            panic!("the body is a reference");
        };
        Ok(reference.blob_file_id())
    };
    let written = body_file(&tree)?;
    // The first records the stale value, the second relocates its file, and
    // the body with it, into a file no sync has made durable.
    tree.major_compact(64_000_000, 1_000)?;
    tree.major_compact(64_000_000, 1_000)?;
    let relocated = body_file(&tree)?;
    assert_ne!(relocated, written, "the body was relocated");
    assert!(tree.held_bytes() > 0, "the relocation was deferred");

    let row = tree.get_cells("doc", u64::MAX)?.expect("the row");
    let body_ref = row
        .fields()?
        .into_iter()
        .find(|field| field.column == body_column)
        .expect("the body");
    tree.insert_cells("doc", &[Field::bytes(status, b"final"), body_ref], 2)?;
    drop(row);
    tree.flush_active_memtable(0)?;

    let crash = disk.power_loss(AnyTree::Blob(tree));
    let AnyTree::Blob(tree) = open(config(Arc::new(crash))) else {
        panic!("a blob tree");
    };
    let row = tree.get_cells("doc", u64::MAX)?.expect("the row survives");
    let fields = row.fields()?;
    assert!(matches!(fields[0].cell, Cell::Value(b"final")));
    assert_eq!(
        row.resolve(body_column)?.as_deref(),
        Some(body.as_slice()),
        "the body reads from the relocated file"
    );
    assert_eq!(body_file(&tree)?, relocated);
    Ok(())
}

/// A synced flush that links no pending blob file does not depend on one: a
/// blob file a deferred relocation wrote and a failed barrier could not sync
/// fails only what names it. Guards against an inline-only flush refused, and
/// refused again on every retry, over a file it never references.
#[test]
fn a_synced_flush_does_not_depend_on_a_blob_file_it_does_not_link() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(
        deferred(disk.fs())
            .flush_durability(FlushDurability::Synced)
            .with_kv_separation(Some(
                KvSeparationOptions::default()
                    .separation_threshold(1_024)
                    .age_cutoff(1.0),
            ))
            .blob_compression(lsm_tree::CompressionType::None),
    );
    tree.insert("big", "b".repeat(64_000), 0);
    tree.insert("big2", "b".repeat(64_000), 0);
    tree.flush_active_memtable(0)?;
    tree.insert("big", "small", 1);
    tree.flush_active_memtable(0)?;
    // The second compaction relocates the file into one no sync has made
    // durable; a barrier then fails to sync it.
    tree.major_compact(64_000_000, 1_000)?;
    tree.major_compact(64_000_000, 1_000)?;
    disk.fs.injector().arm(
        FaultRule::new(
            FaultOp::SyncData,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        )
        .on_path("blobs")
        .once(),
    );
    assert!(tree.persist_flushes().is_err(), "the barrier fails");

    tree.insert("inline", "v", 2);
    tree.flush_active_memtable(0)?;
    assert_eq!(value(&tree, "inline").as_deref(), Some("v"));
    Ok(())
}

/// A deferred compaction whose forced rotation fails leaves no trace of its
/// outputs in what the next barrier syncs: the run removes them, and the
/// barrier persists what is installed. Guards against a barrier that tries to
/// sync an output the failed install never published and the run removed.
#[test]
fn a_failed_rotation_leaves_no_output_for_the_next_barrier() -> lsm_tree::Result<()> {
    let disk = Disk::new();
    let tree = open(deferred(disk.fs()));
    for (seqno, key) in [(0, "a"), (1, "b")] {
        tree.insert(key, "v", seqno);
        tree.flush_active_memtable(0)?;
    }
    // A failed append leaves a rotation pending.
    disk.fs.injector().arm(
        FaultRule::new(FaultOp::Write, Fault::Error(lsm_tree::io::ErrorKind::Other))
            .on_path("edits-")
            .once(),
    );
    assert!(tree.persist_flushes().is_err(), "the barrier fails");
    // The compaction's forced rotation fails too.
    disk.fs.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(lsm_tree::io::ErrorKind::Other))
            .on_path(".tmp")
            .once(),
    );
    assert!(
        tree.major_compact(u64::MAX, 0).is_err(),
        "the rotation fails"
    );
    disk.fs.injector().clear();

    tree.persist_flushes()?;
    for key in ["a", "b"] {
        assert_eq!(value(&tree, key).as_deref(), Some("v"), "{key}");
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
