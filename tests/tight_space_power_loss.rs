// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A tight-space pass cut short by a power loss at any of its syncs.
//!
//! The pass installs one version edit per slice, then publishes each surviving
//! input's restriction sidecar and punches the prefix the slice consumed. A
//! crash anywhere in that sequence must reopen into a tree whose every key
//! reads its latest value: a reader never lands in a punched prefix, and no
//! slice's rows are both served from its output and dropped from its input.

use lsm_tree::config::BlockSizePolicy;
use lsm_tree::fs::{CrashFs, FaultFs, Fs, MemFs};
use lsm_tree::{AbstractTree, AnyTree, Config, KvSeparationOptions, SeqNo, SequenceNumberCounter};
use std::sync::{Arc, Mutex};

const KEYS: u32 = 2_000;

fn key(i: u32) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

/// What generation `generation` writes under key `i`.
fn value(i: u32, generation: u8, blobs: bool) -> Vec<u8> {
    let len = if blobs { 200 } else { 64 };
    let mut v = vec![generation; len];
    v[..4].copy_from_slice(&i.to_le_bytes());
    v
}

fn open_on(fs: &Arc<dyn Fs>, blobs: bool) -> lsm_tree::Result<AnyTree> {
    config_on(fs, blobs).open()
}

fn config_on(fs: &Arc<dyn Fs>, blobs: bool) -> Config {
    let config = Config::new(
        "/db",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(BlockSizePolicy::all(1_024))
    .with_shared_fs(Arc::clone(fs));
    if blobs {
        config.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(64)
                .age_cutoff(1.0)
                .staleness_threshold(0.1)
                .file_target_size(48 * 1_024),
        ))
    } else {
        config
    }
}

/// The generation key `i` reads after the second one: every key of a
/// standard tree, the even keys of a KV-separated one, which the second
/// generation overwrites to leave the first one's blob files half dead.
fn latest(i: u32, blobs: bool) -> u8 {
    if blobs && i % 2 == 1 { 1 } else { 2 }
}

/// The gc watermark of the passes: above every write, so a merge may drop
/// what the second generation shadows and relocate the live blobs.
const WATERMARK: SeqNo = 4 * KEYS as SeqNo;

fn update(
    tree: &AnyTree,
    f: impl Fn(&mut lsm_tree::runtime_config::RuntimeConfig),
) -> lsm_tree::Result<()> {
    match tree {
        AnyTree::Standard(t) => t.update_runtime_config(f),
        AnyTree::Blob(t) => t.update_runtime_config(f),
    }
}

/// A tree on `fs` holding two flushed, overlapping generations, with a quota
/// that leaves room for a slice of their merge but not for all of it, and
/// tight-space compaction enabled. A KV-separated tree's merge relocates the
/// live blobs of the half-dead first generation: a merge with room to spare
/// learns how much of each blob file is dead first.
fn before_pass(fs: &Arc<dyn Fs>, blobs: bool) -> lsm_tree::Result<AnyTree> {
    let tree = open_on(fs, blobs)?;
    let mut seqno = 0;
    for generation in [1u8, 2] {
        for i in (0..KEYS).filter(|i| generation == 1 || latest(*i, blobs) == 2) {
            tree.insert(key(i), value(i, generation, blobs), seqno);
            seqno += 1;
        }
        tree.flush_active_memtable(0)?;
    }
    if blobs {
        tree.major_compact(64 * 1024 * 1024, WATERMARK)?;
    }
    let used = tree.storage_stats()?.used_bytes;
    update(&tree, |c| {
        c.storage_admission_check = true;
        c.storage_limit_bytes = Some(used + used / 4);
        c.tight_space_compaction = true;
    })?;
    Ok(tree)
}

fn pass(tree: &AnyTree) -> lsm_tree::Result<lsm_tree::compaction::CompactionResult> {
    tree.major_compact(64 * 1024 * 1024, WATERMARK)
}

/// Removes every file of the tree's own folder, the manifest among them, and
/// leaves its tables and blob files.
fn lose_manifest(fs: &Arc<dyn Fs>) -> lsm_tree::Result<()> {
    // The tree's folder is under a drive letter on Windows.
    for entry in fs.read_dir(&std::path::absolute("/db")?)? {
        if !entry.is_dir {
            fs.remove_file(&entry.path)?;
        }
    }
    Ok(())
}

/// How many tests share the points one pass is stopped at. Each point has a
/// tree of its own, so the runner can take the shares side by side.
const SHARES: usize = 4;

/// The points of `0..=last` in the share `share`: every [`SHARES`]-th one, so
/// the later points, which cost more, spread over all the shares.
fn points_of(share: usize, last: usize) -> impl Iterator<Item = usize> {
    (share..=last).step_by(SHARES)
}

/// A module `$name` of [`SHARES`] tests, which together call `$check` for
/// every point.
macro_rules! test_in_shares {
    ($name:ident, $check:ident($arg:expr)) => {
        mod $name {
            #[test]
            fn first_share() -> lsm_tree::Result<()> {
                super::$check($arg, 0)
            }

            #[test]
            fn second_share() -> lsm_tree::Result<()> {
                super::$check($arg, 1)
            }

            #[test]
            fn third_share() -> lsm_tree::Result<()> {
                super::$check($arg, 2)
            }

            #[test]
            fn fourth_share() -> lsm_tree::Result<()> {
                super::$check($arg, 3)
            }
        }
    };
}

#[test]
fn shares_of_the_points_cover_each_exactly_once() {
    // No point at all past the first, fewer than the shares, and uneven ones.
    for last in [0, 2, 3, 4, 157] {
        let mut points = (0..SHARES)
            .flat_map(|share| points_of(share, last))
            .collect::<Vec<_>>();
        points.sort_unstable();
        assert_eq!(points, (0..=last).collect::<Vec<_>>());
    }
}

test_in_shares!(
    repair_keeps_the_slices_of_a_tight_space_pass_cut_short,
    repair_after_a_pass_cut_at_each_sync(false)
);
test_in_shares!(
    repair_keeps_the_slices_of_a_relocating_pass_cut_short,
    repair_after_a_pass_cut_at_each_sync(true)
);

/// A pass a power loss cuts short, and then the manifest lost too: the slices
/// installed before the loss hold the only copy of the keys their inputs were
/// restricted past, so a repair must keep them beside those inputs. Every key
/// reads its latest value after it.
fn repair_after_a_pass_cut_at_each_sync(blobs: bool, share: usize) -> lsm_tree::Result<()> {
    let (_, clean) = crash_stack();
    let fs: Arc<dyn Fs> = clean.clone();
    let tree = before_pass(&fs, blobs)?;
    drop(clean.injector().take_syncs());
    pass(&tree)?;
    let syncs = clean.injector().take_syncs().len();
    drop(tree);

    for kept in points_of(share, syncs) {
        let (crash, fault) = crash_stack();
        let fs: Arc<dyn Fs> = fault.clone();
        let tree = before_pass(&fs, blobs)?;
        if kept < syncs {
            fault.injector().power_off_after_syncs(kept);
        }
        // The power going out fails the pass; what the repair makes of the
        // files it left is what this checks.
        drop(pass(&tree));
        drop(tree);
        crash.crash();

        let fs: Arc<dyn Fs> = Arc::new(crash.clone());
        lose_manifest(&fs)?;
        let report = config_on(&fs, blobs).repair()?;
        let tree = open_on(&fs, blobs)?;
        let wrong = (0..KEYS)
            .filter(|&i| {
                !tree.get(key(i), SeqNo::MAX).is_ok_and(|read| {
                    read.as_deref() == Some(value(i, latest(i, blobs), blobs).as_slice())
                })
            })
            .collect::<Vec<_>>();
        assert!(
            wrong.is_empty(),
            "{} keys from {:?} after a power loss at sync {kept} of {syncs} \
             (blobs: {blobs}): {report:?}",
            wrong.len(),
            wrong.first(),
        );
    }
    Ok(())
}

/// Joins operands onto the base value in the order they were written, so a
/// read shows one left out as well as one applied twice.
struct JoinOperands;
impl lsm_tree::MergeOperator for JoinOperands {
    fn merge(
        &self,
        _key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<lsm_tree::UserValue> {
        let mut out = base_value.unwrap_or_default().to_vec();
        for operand in operands {
            out.extend_from_slice(operand);
        }
        Ok(out.into())
    }
}

/// The keys of the tree [`merging_tree`] fills, and how many of the first of
/// them its last table holds: few enough that the first slice consumes it
/// whole.
const MERGED_KEYS: u32 = 600;
const SHORT_TABLE_KEYS: u32 = 20;

fn merging_config(fs: &Arc<dyn Fs>) -> Config {
    config_on(fs, false).with_merge_operator(Some(Arc::new(JoinOperands)))
}

/// A tree of a table of base values and two of operands on them, with
/// tight-space compaction enabled as in [`before_pass`].
fn merging_tree(fs: &Arc<dyn Fs>) -> lsm_tree::Result<AnyTree> {
    let tree = merging_config(fs).open()?;
    let mut seqno = 0;
    for (generation, keys) in [(1u8, MERGED_KEYS), (2, MERGED_KEYS), (3, SHORT_TABLE_KEYS)] {
        for i in 0..keys {
            if generation == 1 {
                tree.insert(key(i), value(i, generation, false), seqno);
            } else {
                tree.merge(key(i), value(i, generation, false), seqno);
            }
            seqno += 1;
        }
        tree.flush_active_memtable(0)?;
    }
    let used = tree.storage_stats()?.used_bytes;
    update(&tree, |c| {
        c.storage_admission_check = true;
        c.storage_limit_bytes = Some(used + used / 4);
        c.tight_space_compaction = true;
    })?;
    Ok(tree)
}

/// How far the removal of the files a slice let go of came. It runs on a
/// thread of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Removed {
    /// It had not started when the process was killed.
    Nothing,
    /// It had one file left to remove when the process was killed.
    AllButTheLast,
    /// It had done all it was asked for when the process was killed.
    AskedBefore,
    /// The process was not killed: the disk refused every change to it from
    /// the stop on but these removals.
    AskedAfterToo,
}

test_in_shares!(
    repair_applies_each_operand_once_after_a_pass_killed_before_removals,
    repair_after_a_pass_stopped_at_each_change(super::Removed::Nothing)
);
test_in_shares!(
    repair_applies_each_operand_once_after_a_pass_killed_amid_removals,
    repair_after_a_pass_stopped_at_each_change(super::Removed::AllButTheLast)
);
test_in_shares!(
    repair_applies_each_operand_once_after_a_pass_killed_past_removals,
    repair_after_a_pass_stopped_at_each_change(super::Removed::AskedBefore)
);
test_in_shares!(
    repair_applies_no_operand_twice_after_a_pass_the_disk_refused,
    repair_after_a_pass_stopped_at_each_change(super::Removed::AskedAfterToo)
);

/// A pass stopped after any one change it makes to the disk, and then the
/// manifest lost: between two inputs' restrictions, or before an input it
/// consumed whole is removed, the repair still applies every operand once.
/// Only where the process outlived the changes refused to it may the repair
/// refuse the store instead.
fn repair_after_a_pass_stopped_at_each_change(
    removed: Removed,
    share: usize,
) -> lsm_tree::Result<()> {
    let clean = FaultFs::new(MemFs::new());
    let injector = clean.injector();
    injector.hold_removals_of_other_threads();
    let fs: Arc<dyn Fs> = Arc::new(clean);
    let tree = merging_tree(&fs)?;
    let before = injector.change_count();
    pass(&tree)?;
    let changes = injector.change_count() - before;
    assert!(
        injector.punches_for("").len() > 2,
        "self-check: the pass runs in slices",
    );
    drop(tree);

    for made in points_of(share, changes) {
        let disk = MemFs::new();
        let faulty = FaultFs::new(disk.clone());
        let injector = faulty.injector();
        injector.hold_removals_of_other_threads();
        let fs: Arc<dyn Fs> = Arc::new(faulty);
        let tree = merging_tree(&fs)?;
        // `None` until the stop: a pass past its last change is killed at its
        // end, with every removal asked for.
        let asked_before = Arc::new(Mutex::new(None));
        injector.stop_in_change(made, 0, {
            let (injector, asked_before) = (injector.clone(), asked_before.clone());
            move || {
                if let Ok(mut paths) = asked_before.lock() {
                    *paths = Some(injector.take_held_removals());
                }
            }
        });
        // The stop fails the pass; what the repair makes of the files it left
        // is what this checks.
        drop(pass(&tree));
        drop(tree);
        let mut gone = Vec::new();
        if removed != Removed::Nothing {
            let asked = asked_before.lock().expect("no test thread panicked").take();
            gone = asked.unwrap_or_else(|| injector.take_held_removals());
        }
        if removed == Removed::AllButTheLast {
            gone.pop();
        }
        if removed == Removed::AskedAfterToo {
            gone.extend(injector.take_held_removals());
        }
        for path in gone {
            disk.remove_file(&path)?;
        }

        let fs: Arc<dyn Fs> = Arc::new(disk);
        lose_manifest(&fs)?;
        let case = format!("stopped after {made} of {changes} changes, removed: {removed:?}");
        let report = merging_config(&fs).repair();
        if removed == Removed::AskedAfterToo
            && matches!(report, Err(lsm_tree::Error::Unrecoverable))
        {
            // An input gone while the others carry no restriction reads as a
            // run that lost an output: refused, never read wrong.
            continue;
        }
        assert!(report.is_ok(), "{case}: {report:?}");
        let tree = merging_config(&fs).open()?;
        for i in 0..MERGED_KEYS {
            let mut expected = value(i, 1, false);
            expected.extend(value(i, 2, false));
            if i < SHORT_TABLE_KEYS {
                expected.extend(value(i, 3, false));
            }
            let read = tree.get(key(i), SeqNo::MAX)?;
            assert!(
                read.as_deref() == Some(expected.as_slice()),
                "{case}: key {i} reads {:?} of {} bytes: {report:?}",
                read.as_ref().map(|value| value.len()),
                expected.len(),
            );
        }
    }
    Ok(())
}

/// A crash simulator and a fault layer over it the tree runs on.
fn crash_stack() -> (CrashFs, Arc<FaultFs<CrashFs>>) {
    let crash = CrashFs::new(MemFs::new());
    let fault = Arc::new(FaultFs::new(crash.clone()));
    (crash, fault)
}

test_in_shares!(
    tight_space_pass_survives_a_power_loss_at_every_sync,
    reopen_after_a_pass_cut_at_each_sync(false)
);
test_in_shares!(
    relocating_pass_survives_a_power_loss_at_every_sync,
    reopen_after_a_pass_cut_at_each_sync(true)
);

/// A power loss after any sync of a tight-space pass reopens into a tree
/// whose every key reads its latest value: the slices installed before
/// the loss serve their keys, the inputs serve the rest, and no read reaches
/// a prefix a slice punched.
fn reopen_after_a_pass_cut_at_each_sync(blobs: bool, share: usize) -> lsm_tree::Result<()> {
    let (_, clean) = crash_stack();
    let fs: Arc<dyn Fs> = clean.clone();
    let tree = before_pass(&fs, blobs)?;
    let tables_before = tree.table_count();
    drop(clean.injector().take_syncs());
    pass(&tree)?;
    let tables_after = tree.table_count();
    let syncs = clean.injector().take_syncs().len();
    assert!(
        !clean.injector().punches_for("").is_empty(),
        "self-check: the pass is a tight-space one, it punches (blobs: {blobs})",
    );
    assert!(
        tree.table_count() > 1 && tree.table_count() != tables_before,
        "self-check: the pass rewrote the inputs in slices (blobs: {blobs})",
    );
    drop(tree);

    for kept in points_of(share, syncs) {
        let (crash, fault) = crash_stack();
        let fs: Arc<dyn Fs> = fault.clone();
        let tree = before_pass(&fs, blobs)?;
        if kept < syncs {
            fault.injector().power_off_after_syncs(kept);
        }
        // The power going out fails the pass; the reopen after the crash
        // is what this checks either way.
        let returned = pass(&tree).is_ok();
        drop(tree);
        crash.crash();

        let fs: Arc<dyn Fs> = Arc::new(crash.clone());
        let tree = open_on(&fs, blobs)?;
        if returned {
            assert_eq!(
                tables_after,
                tree.table_count(),
                "a pass that returned was lost (sync {kept} of {syncs}, blobs: {blobs})",
            );
        }
        for i in 0..KEYS {
            assert_eq!(
                tree.get(key(i), SeqNo::MAX)?.as_deref(),
                Some(value(i, latest(i, blobs), blobs).as_slice()),
                "key {i} after a power loss at sync {kept} of {syncs} (blobs: {blobs})",
            );
        }
    }
    Ok(())
}
