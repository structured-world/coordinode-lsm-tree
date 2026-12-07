// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A compaction that fails before it installs its result leaves none of the
//! files it created on disk, finished or not, without waiting for the orphan
//! sweep of the next open, and its inputs stay as they were.

#![cfg(feature = "std")]

use lsm_tree::compaction::filter::{CompactionFilter, Context, Factory, ItemAccessor, Verdict};
use lsm_tree::config::{BlockSizePolicy, KvSeparationOptions};
use lsm_tree::fs::{Fault, FaultFs, FaultInjector, FaultOp, FaultRule, StdFs};
use lsm_tree::io::ErrorKind;
use lsm_tree::{
    AbstractTree, AnyTree, Config, MAX_SEQNO, MergeOperator, SequenceNumberCounter, UserValue,
};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use test_log::test;

const KEYS: u64 = 2_000;

/// Above every seqno the fixtures write, so a merge may collect the versions
/// it shadows and fold operands onto their base.
const PAST_EVERY_VERSION: u64 = 10 * KEYS;

fn key(i: u64) -> String {
    format!("key_{i:08}")
}

/// Above the separation threshold of the KV-separated fixtures.
fn value(i: u64, generation: u64) -> Vec<u8> {
    let mut v = format!("gen{generation}-{i}-").into_bytes();
    v.resize(220, b'v');
    v
}

/// Every file name in `folder`, but the empty ones when `skip_empty`; none
/// when the folder does not exist. A file unlinked in the background between
/// the listing and its length is gone, so it is not counted.
fn files(folder: &Path, skip_empty: bool) -> std::io::Result<BTreeSet<String>> {
    let entries = match std::fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        Err(e) => return Err(e),
    };
    let mut names = BTreeSet::new();
    for entry in entries {
        let entry = entry?;
        if skip_empty {
            match entry.metadata() {
                Ok(meta) if meta.len() > 0 => {}
                Ok(_) => continue,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
        }
        names.insert(entry.file_name().to_string_lossy().into_owned());
    }
    Ok(names)
}

/// The table and the blob files of the tree at `root`, as `folder/name`. An
/// empty file under a table name is one the tables folder keeps for tables to
/// come, which any write may make and the next one takes: no output of a
/// compaction.
fn on_disk(root: &Path) -> std::io::Result<BTreeSet<String>> {
    let mut all = BTreeSet::new();
    for folder in ["tables", "blobs"] {
        all.extend(
            files(&root.join(folder), folder == "tables")?
                .into_iter()
                .map(|name| format!("{folder}/{name}")),
        );
    }
    Ok(all)
}

struct Fixture {
    tree: AnyTree,
    injector: Arc<FaultInjector>,
    dir: tempfile::TempDir,
}

fn open(configure: impl FnOnce(Config) -> Config) -> lsm_tree::Result<Fixture> {
    let dir = tempfile::tempdir()?;
    let fs = FaultFs::new(StdFs);
    let injector = fs.injector();
    let tree = configure(
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_size_policy(BlockSizePolicy::all(512))
        .with_fs(fs),
    )
    .open()?;
    Ok(Fixture {
        tree,
        injector,
        dir,
    })
}

/// Fails every `op` under `folder` once `skip` of them have passed.
fn io_error(op: FaultOp, folder: &str, skip: u64) -> FaultRule {
    FaultRule::new(op, Fault::Error(ErrorKind::Other))
        .on_path(folder)
        .skip(skip)
}

/// Arms `rules`, runs a major compaction that must fail, and checks that no
/// table or blob file appeared that was not there before it and that every key
/// still reads `expected`, all without reopening the tree. A file can only go
/// meanwhile: an input an earlier merge retired is unlinked in the background.
fn assert_fails_cleanly(
    f: &Fixture,
    rules: impl IntoIterator<Item = FaultRule>,
    target_size: u64,
    expected: impl Fn(u64) -> Vec<u8>,
) -> lsm_tree::Result<()> {
    assert_fails_cleanly_at(f, rules, target_size, PAST_EVERY_VERSION, expected)
}

/// [`assert_fails_cleanly`] for a compaction under `gc_watermark`.
fn assert_fails_cleanly_at(
    f: &Fixture,
    rules: impl IntoIterator<Item = FaultRule>,
    target_size: u64,
    gc_watermark: u64,
    expected: impl Fn(u64) -> Vec<u8>,
) -> lsm_tree::Result<()> {
    let before = on_disk(f.dir.path())?;
    for rule in rules {
        f.injector.arm(rule);
    }
    let result = f.tree.major_compact(target_size, gc_watermark);
    f.injector.clear();

    assert!(
        result.is_err(),
        "the injected fault must fail the compaction: {result:?}"
    );
    let left_behind: BTreeSet<String> = on_disk(f.dir.path())?
        .difference(&before)
        .cloned()
        .collect();
    assert!(
        left_behind.is_empty(),
        "the failed compaction must leave none of its files behind: {left_behind:?}",
    );
    for i in 0..KEYS {
        assert_eq!(
            f.tree.get(key(i), MAX_SEQNO)?.as_deref(),
            Some(expected(i).as_slice()),
            "key {i} after the failed compaction",
        );
    }
    Ok(())
}

/// The outputs written before the failing one are finished, the failing one
/// is partial: neither stays.
#[test]
fn a_merge_failing_to_write_an_output_leaves_none_of_its_tables() -> lsm_tree::Result<()> {
    let f = open(|c| c)?;
    for i in 0..KEYS {
        f.tree.insert(key(i), value(i, 0), i);
    }
    f.tree.flush_active_memtable(0)?;

    assert_fails_cleanly(
        &f,
        [io_error(FaultOp::Write, "tables", 8)],
        16 * 1024,
        |i| value(i, 0),
    )
}

/// A read error part-way through the inputs stops a merge that has already
/// finished outputs of its own.
#[test]
fn a_merge_failing_to_read_an_input_leaves_none_of_its_tables() -> lsm_tree::Result<()> {
    // Past two of the 2 MiB chunks a merge reads its input in, by position,
    // so the second positioned read from the tables folder is the input's,
    // mid-merge: the outputs are reopened only once the input is read through.
    fn large(i: u64) -> Vec<u8> {
        let mut v = value(i, 0);
        v.resize(2_600, b'v');
        v
    }

    let f = open(|c| c)?;
    for i in 0..KEYS {
        f.tree.insert(key(i), large(i), i);
    }
    f.tree.flush_active_memtable(0)?;

    assert_fails_cleanly(
        &f,
        [io_error(FaultOp::ReadAt, "tables", 1)],
        256 * 1024,
        large,
    )
}

/// Two columnar tables of disjoint keys written as the output level writes
/// them, so a merge keeping every version copies their groups.
#[cfg(feature = "columnar")]
fn copying_fixture() -> lsm_tree::Result<Fixture> {
    let f = open(|c| c)?;
    let AnyTree::Standard(tree) = &f.tree else {
        panic!("expected standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.data_block_compression_policy =
            lsm_tree::config::CompressionPolicy::all(lsm_tree::CompressionType::None);
    })?;
    for i in 0..KEYS / 2 {
        f.tree.insert(key(i), value(i, 0), i);
    }
    f.tree.flush_active_memtable(0)?;
    for i in KEYS / 2..KEYS {
        f.tree.insert(key(i), value(i, 0), i);
    }
    f.tree.flush_active_memtable(0)?;
    Ok(f)
}

/// The same read error in a merge that copies its inputs' row groups: the
/// scan that records them and the raw read of a group fail the merge as a
/// row read does, and leave nothing behind. The merge keeps every version,
/// as one that zeroed seqnos would change every row and copy nothing.
#[cfg(all(feature = "columnar", feature = "metrics"))]
#[test]
fn a_merge_copying_groups_failing_to_read_leaves_none_of_its_tables() -> lsm_tree::Result<()> {
    // The control: without faults the same merge copies groups.
    let control = copying_fixture()?;
    control.tree.major_compact(16 * 1024, 0)?;
    let AnyTree::Standard(control_tree) = &control.tree else {
        panic!("expected standard tree");
    };
    assert!(
        control_tree.metrics().compaction_groups_carried() > 0,
        "the fixture's merge copies groups"
    );

    let f = copying_fixture()?;
    for skip in [2, 6, 12] {
        assert_fails_cleanly_at(
            &f,
            [
                io_error(FaultOp::ReadAt, "tables", skip),
                io_error(FaultOp::Read, "tables", skip),
            ],
            16 * 1024,
            0,
            |i| value(i, 0),
        )?;
    }
    // Every read of the tables is positioned (the scans' and the open of a
    // finished output's, which reads its end at once), so later positioned
    // reads, deeper into the merge, fail it as cleanly.
    for skip in [20, 30, 40] {
        assert_fails_cleanly_at(
            &f,
            [io_error(FaultOp::ReadAt, "tables", skip)],
            16 * 1024,
            0,
            |i| value(i, 0),
        )?;
    }
    Ok(())
}

/// One failed sub-compaction aborts the install: the outputs its siblings
/// finished go as well as its own.
#[test]
fn a_failed_sub_compaction_leaves_none_of_the_compactions_tables() -> lsm_tree::Result<()> {
    let f = open(|c| c.compaction_threads(4).subcompaction_min_bytes(0))?;
    for i in 0..KEYS {
        f.tree.insert(key(i), value(i, 0), i);
    }
    f.tree.flush_active_memtable(0)?;
    // Several bottom-level tables give the next merge boundaries to split on.
    f.tree.major_compact(4_096, 0)?;
    for i in 0..KEYS {
        f.tree.insert(key(i), value(i, 1), KEYS + i);
    }
    f.tree.flush_active_memtable(0)?;

    // A finished output is synced last, so the third sync fails one
    // sub-compaction after two outputs are complete on disk, however many
    // writes each took.
    assert_fails_cleanly(
        &f,
        [io_error(FaultOp::SyncData, "tables", 2)],
        u64::MAX,
        |i| value(i, 1),
    )
}

/// A merge that relocates the live frames of a stale blob file stops part-way
/// through: neither its relocated blob files nor its tables stay.
#[test]
fn a_failed_relocation_leaves_none_of_its_blob_files() -> lsm_tree::Result<()> {
    let f = open(|c| {
        c.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(64)
                .age_cutoff(1.0)
                .staleness_threshold(0.1)
                .file_target_size(16 * 1024),
        ))
    })?;
    for i in 0..KEYS {
        f.tree.insert(key(i), value(i, 0), i);
    }
    f.tree.flush_active_memtable(0)?;
    // Half of the first generation goes stale. The first merge drops it and
    // records the dead half, so the next one relocates the rest.
    for i in (0..KEYS).step_by(2) {
        f.tree.insert(key(i), value(i, 1), KEYS + i);
    }
    f.tree.flush_active_memtable(0)?;
    f.tree.major_compact(u64::MAX, PAST_EVERY_VERSION)?;

    // The relocation writes four blob files, so the third write fails it
    // part-way through, after two of them are finished.
    assert_fails_cleanly(&f, [io_error(FaultOp::Write, "blobs", 2)], u64::MAX, |i| {
        value(i, u64::from(i % 2 == 0))
    })
}

/// Rewrites every value to one above the separation threshold, so a
/// compaction writes it to the value log.
struct Grow;

impl CompactionFilter for Grow {
    fn filter_item(&mut self, _: ItemAccessor<'_>, _: &Context) -> lsm_tree::Result<Verdict> {
        Ok(Verdict::ReplaceValue(vec![b'r'; 300].into()))
    }
}

struct GrowFactory;

impl Factory for GrowFactory {
    fn name(&self) -> &str {
        "grow"
    }
    fn make_filter(&self, _: &Context) -> Box<dyn CompactionFilter> {
        Box::new(Grow)
    }
}

/// A compaction filter that rewrites values into the value log fails part-way
/// through: the blob files it wrote go.
#[test]
fn a_failed_filter_rewrite_leaves_none_of_its_blob_files() -> lsm_tree::Result<()> {
    let f = open(|c| {
        c.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(100)
                .file_target_size(16 * 1024),
        ))
        .with_compaction_filter_factory(Some(Arc::new(GrowFactory)))
    })?;
    for i in 0..KEYS {
        f.tree.insert(key(i), format!("small-{i}"), i);
    }
    f.tree.flush_active_memtable(0)?;

    assert_fails_cleanly(&f, [io_error(FaultOp::Write, "blobs", 4)], u64::MAX, |i| {
        format!("small-{i}").into_bytes()
    })
}

/// The same filter, its rewrites written whole but the value log file holding
/// them failing to sync as it is finished: the compaction fails before it
/// produces its tables, and neither the blob file nor a table stays.
#[test]
fn a_filter_rewrite_failing_to_finish_its_blob_file_leaves_none_of_its_files()
-> lsm_tree::Result<()> {
    // One blob file holds every rewrite, so the only sync in the blobs folder
    // is the one that finishes it.
    let f = open(|c| {
        c.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(100)
                .file_target_size(64 << 20),
        ))
        .with_compaction_filter_factory(Some(Arc::new(GrowFactory)))
    })?;
    for i in 0..KEYS {
        f.tree.insert(key(i), format!("small-{i}"), i);
    }
    f.tree.flush_active_memtable(0)?;

    assert_fails_cleanly(
        &f,
        [io_error(FaultOp::SyncData, "blobs", 0)],
        u64::MAX,
        |i| format!("small-{i}").into_bytes(),
    )
}

struct Concat;

impl MergeOperator for Concat {
    fn merge(
        &self,
        _key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<UserValue> {
        let mut result = base.unwrap_or_default().to_vec();
        for op in operands {
            result.extend_from_slice(op);
        }
        Ok(result.into())
    }
}

/// Folding operands onto a base in the value log writes the merged value back
/// to the value log; a failure part-way through leaves none of those files.
#[test]
fn a_failed_fold_onto_a_separated_base_leaves_none_of_its_blob_files() -> lsm_tree::Result<()> {
    let f = open(|c| {
        c.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(100)
                .file_target_size(16 * 1024),
        ))
        .with_merge_operator(Some(Arc::new(Concat)))
    })?;
    for i in 0..KEYS {
        f.tree.insert(key(i), value(i, 0), i);
    }
    f.tree.flush_active_memtable(0)?;
    for i in 0..KEYS {
        f.tree.merge(key(i), "_A", KEYS + i);
    }
    f.tree.flush_active_memtable(0)?;

    assert_fails_cleanly(&f, [io_error(FaultOp::Write, "blobs", 4)], u64::MAX, |i| {
        let mut v = value(i, 0);
        v.extend_from_slice(b"_A");
        v
    })
}
