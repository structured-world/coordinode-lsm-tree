// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Executable proof of the external-WAL recipe specified in
//! `docs/external-wal.md`: drive the documented contract end-to-end through a
//! crash and recovery, and assert the recovered state is byte-for-byte what a
//! non-crashed run produced. The contract-guard tests additionally prove that a
//! deliberately wrong recovery (collapsing ops to `insert`, re-applying a merge
//! at or below the watermark, or replaying from the raw persisted maximum
//! instead of the gap-free watermark) is *detectably* wrong.

#![cfg(feature = "std")]

#[path = "external_wal/fuzz_recovery.rs"]
mod fuzz_recovery;
#[path = "external_wal/reference_wal.rs"]
mod reference_wal;

use lsm_tree::compaction::filter::{
    CompactionFilter, Context as FilterContext, Factory, ItemAccessor, Verdict,
};
use lsm_tree::fs::{CrashFs, Fs, MemFs};
// `Guard` (the re-exported `IterGuard` trait) is required for `into_inner()` on
// scan results.
use lsm_tree::{
    AbstractTree, AnyTree, Config, Guard, MAX_SEQNO, MergeOperator, SequenceNumberCounter,
    UserValue, WriteBatch,
};
use reference_wal::{BatchEntry, ReferenceWal, WalOp, WalRecord};
use std::path::Path;
use std::sync::Arc;

/// Counter merge operator: base + sum of i64 little-endian operands. Re-applying
/// an operand folds it twice, which is exactly the footgun the strict `> W`
/// replay boundary exists to prevent.
struct CounterMerge;

impl MergeOperator for CounterMerge {
    fn merge(
        &self,
        _key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<UserValue> {
        let mut counter: i64 = match base_value {
            Some(bytes) if bytes.len() == 8 => {
                i64::from_le_bytes(bytes.try_into().expect("checked length"))
            }
            Some(_) => return Err(lsm_tree::Error::MergeOperator),
            None => 0,
        };
        for operand in operands {
            if operand.len() != 8 {
                return Err(lsm_tree::Error::MergeOperator);
            }
            counter = counter
                .checked_add(i64::from_le_bytes(
                    (*operand).try_into().expect("checked length"),
                ))
                .ok_or(lsm_tree::Error::MergeOperator)?;
        }
        Ok(counter.to_le_bytes().to_vec().into())
    }
}

/// The same sum, saying that a fold of operands is an operand again, so a
/// compaction that does not see the base folds them into one.
struct ComposingCounterMerge;

impl MergeOperator for ComposingCounterMerge {
    fn merge(
        &self,
        key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<UserValue> {
        CounterMerge.merge(key, base_value, operands)
    }

    fn composes_operands(&self) -> bool {
        true
    }
}

/// Opens (or reopens) a tree at `folder` with the counter merge operator. The
/// SAME operator must be configured on reopen, or merge resolution on read would
/// fail.
fn open_tree(folder: &Path) -> AnyTree {
    Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open()
    .expect("open tree")
}

/// Opens (or reopens) a tree at `folder` on an injected filesystem, with the
/// counter merge operator. Used by the `CrashFs` power-loss variant.
fn open_tree_on(folder: &Path, fs: Arc<dyn Fs>) -> AnyTree {
    Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .with_shared_fs(fs)
    .open()
    .expect("open tree")
}

/// Applies one logged record at its original seqno with its original operation,
/// never collapsing to `insert`. This is the "apply" half of log-before-apply
/// and the whole of replay.
fn apply(tree: &AnyTree, record: &WalRecord) -> lsm_tree::Result<()> {
    let seqno = record.seqno;
    match &record.op {
        WalOp::Insert { key, value } => {
            tree.insert(key.as_slice(), value.as_slice(), seqno);
        }
        WalOp::Remove { key } => {
            tree.remove(key.as_slice(), seqno);
        }
        WalOp::RemoveWeak { key } => {
            tree.remove_weak(key.as_slice(), seqno);
        }
        WalOp::RemoveRange { start, end } => {
            tree.remove_range(start.as_slice(), end.as_slice(), seqno);
        }
        WalOp::Merge { key, value } => {
            tree.merge(key.as_slice(), value.as_slice(), seqno);
        }
        WalOp::Batch { entries } => {
            let mut batch = WriteBatch::new();
            for entry in entries {
                match entry {
                    BatchEntry::Insert { key, value } => {
                        batch.insert(key.as_slice(), value.as_slice())
                    }
                    BatchEntry::Remove { key } => batch.remove(key.as_slice()),
                    BatchEntry::RemoveWeak { key } => batch.remove_weak(key.as_slice()),
                    BatchEntry::Merge { key, value } => {
                        batch.merge(key.as_slice(), value.as_slice())
                    }
                }
            }
            tree.apply_batch(batch, seqno)?;
        }
    }
    Ok(())
}

/// The full visible state at `MAX_SEQNO` as sorted `(key, value)` pairs: the
/// byte-identity fingerprint two runs must agree on.
fn snapshot(tree: &AnyTree) -> Vec<(Vec<u8>, Vec<u8>)> {
    tree.iter(MAX_SEQNO, None)
        .map(|guard| {
            let (key, value) = guard.into_inner().expect("scan entry");
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

/// A deterministic workload exercising every logged write kind: `insert`,
/// `remove`, `remove_weak`, `remove_range`, `merge`, and a `WriteBatch` (which
/// itself mixes insert / remove_weak / merge). Seqnos `0..=FLUSH_AFTER` are
/// flushed (durable) before the crash; `> FLUSH_AFTER` live only in the lost
/// memtable and must be recovered from the WAL.
const FLUSH_AFTER: u64 = 6;

fn workload() -> Vec<WalRecord> {
    let i64op = |n: i64| n.to_le_bytes().to_vec();
    vec![
        WalRecord {
            seqno: 0,
            op: WalOp::Insert {
                key: b"apple".to_vec(),
                value: b"red".to_vec(),
            },
        },
        WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"banana".to_vec(),
                value: b"yellow".to_vec(),
            },
        },
        WalRecord {
            seqno: 2,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(5),
            },
        },
        WalRecord {
            seqno: 3,
            op: WalOp::Insert {
                key: b"cherry".to_vec(),
                value: b"dark".to_vec(),
            },
        },
        WalRecord {
            seqno: 4,
            op: WalOp::Batch {
                entries: vec![
                    BatchEntry::Insert {
                        key: b"date".to_vec(),
                        value: b"brown".to_vec(),
                    },
                    BatchEntry::RemoveWeak {
                        key: b"banana".to_vec(),
                    },
                    BatchEntry::Merge {
                        key: b"counter".to_vec(),
                        value: i64op(3),
                    },
                ],
            },
        },
        WalRecord {
            seqno: 5,
            op: WalOp::Remove {
                key: b"apple".to_vec(),
            },
        },
        WalRecord {
            seqno: 6,
            op: WalOp::RemoveRange {
                start: b"cherry".to_vec(),
                end: b"date".to_vec(),
            },
        },
        // ---- flush boundary: W = 6 ----
        WalRecord {
            seqno: 7,
            op: WalOp::Insert {
                key: b"elderberry".to_vec(),
                value: b"purple".to_vec(),
            },
        },
        WalRecord {
            seqno: 8,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(2),
            },
        },
        WalRecord {
            seqno: 9,
            op: WalOp::Insert {
                key: b"fig".to_vec(),
                value: b"green".to_vec(),
            },
        },
        WalRecord {
            seqno: 10,
            op: WalOp::Remove {
                key: b"elderberry".to_vec(),
            },
        },
    ]
}

/// The reference WAL preserves every op kind across a round-trip and `trim_through`
/// drops exactly the records at or below the watermark.
#[test]
fn reference_wal_round_trips_and_trims_below_the_watermark() -> std::io::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("round_trip.wal");

    let records = workload();
    let mut wal = ReferenceWal::create(&path)?;
    for record in &records {
        wal.append(record)?;
    }
    assert_eq!(
        wal.records()?,
        records,
        "round-trip preserves every op kind and seqno",
    );

    wal.trim_through(FLUSH_AFTER)?;
    let kept = wal.records()?;
    assert!(
        kept.iter().all(|r| r.seqno > FLUSH_AFTER),
        "trim drops every record at or below W: {kept:?}",
    );
    assert_eq!(
        kept,
        records
            .iter()
            .filter(|r| r.seqno > FLUSH_AFTER)
            .cloned()
            .collect::<Vec<_>>(),
        "trim keeps the above-W suffix verbatim",
    );
    Ok(())
}

/// The headline contract test: run the documented recipe end-to-end through a
/// crash (drop the tree, keep the SST dir + WAL) and assert the recovered state
/// is byte-for-byte what a non-crashed run produced, for every write kind.
#[test]
fn external_wal_recipe_survives_crash_and_recovers_identical_state() -> lsm_tree::Result<()> {
    let work = workload();

    // Reference: a single no-crash run of the whole workload.
    let ref_dir = tempfile::tempdir()?;
    let reference = {
        let tree = open_tree(ref_dir.path());
        for record in &work {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };

    // Recipe run: log-before-apply, flush, trim to W, more writes, then crash.
    let dir = tempfile::tempdir()?;
    let wal_path = dir.path().join("external.wal");
    {
        let tree = open_tree(dir.path());
        let mut wal = ReferenceWal::create(&wal_path)?;

        // Phase 1, durable prefix: apply in strict seqno order through the flush.
        for record in work.iter().filter(|r| r.seqno <= FLUSH_AFTER) {
            wal.append(record)?; // log ...
            apply(&tree, record)?; // ... before apply
        }
        tree.flush_active_memtable(0)?;
        let w = tree
            .get_highest_persisted_seqno()
            .expect("flushed tree has a persisted watermark");
        assert_eq!(
            w, FLUSH_AFTER,
            "gap-free in-order apply: W == persisted maximum"
        );
        wal.trim_through(w)?; // the prefix is durable; drop it from the WAL

        // Phase 2, post-flush writes that live only in the active memtable.
        for record in work.iter().filter(|r| r.seqno > FLUSH_AFTER) {
            wal.append(record)?;
            apply(&tree, record)?;
        }

        // Crash: drop the tree, losing the unflushed memtable. The SST directory
        // and the WAL persist on disk.
        drop(tree);
    }

    // Recovery: reopen (recovers from SSTs up to W) and replay strictly above W.
    let recovered = {
        let tree = open_tree(dir.path());
        let wal = ReferenceWal::open(&wal_path)?;
        for record in wal.records()? {
            assert!(
                record.seqno > FLUSH_AFTER,
                "the trimmed WAL holds only records above W",
            );
            apply(&tree, &record)?;
        }
        snapshot(&tree)
    };

    assert_eq!(
        recovered, reference,
        "recovered state is byte-for-byte the non-crashed run's state",
    );
    Ok(())
}

/// Whether the visible state contains `key`.
fn has_key(state: &[(Vec<u8>, Vec<u8>)], key: &[u8]) -> bool {
    state.iter().any(|(k, _)| k.as_slice() == key)
}

/// The counter value folded by [`CounterMerge`], if the key is present.
fn counter_of(tree: &AnyTree) -> Option<i64> {
    tree.get("counter", MAX_SEQNO)
        .expect("counter read")
        .map(|v| i64::from_le_bytes((*v).try_into().expect("8-byte counter")))
}

/// Contract guard:the **original operation** must be replayed, never collapsed
/// to `insert`. A `remove` recovered as an `insert` resurrects the key, so a
/// collapsing recovery is detectably wrong.
#[test]
fn collapsing_a_remove_to_insert_is_detectably_wrong() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let wal_path = dir.path().join("external.wal");

    // insert "k" (durable), then remove "k" above the watermark.
    {
        let tree = open_tree(dir.path());
        let mut wal = ReferenceWal::create(&wal_path)?;
        let insert = WalRecord {
            seqno: 0,
            op: WalOp::Insert {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        };
        wal.append(&insert)?;
        apply(&tree, &insert)?;
        tree.flush_active_memtable(0)?;
        let w = tree.get_highest_persisted_seqno().expect("flushed");
        wal.trim_through(w)?;
        let remove = WalRecord {
            seqno: 1,
            op: WalOp::Remove { key: b"k".to_vec() },
        };
        wal.append(&remove)?;
        apply(&tree, &remove)?;
        drop(tree);
    }
    let records = ReferenceWal::open(&wal_path)?.records()?;

    // Correct replay: the original `remove` wins, "k" is absent.
    let correct = {
        let tree = open_tree(dir.path());
        for record in &records {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };
    assert!(!has_key(&correct, b"k"), "the replayed remove deletes k");

    // Wrong replay: collapse the surviving record to an insert of its key.
    let wrong = {
        let tree = open_tree(dir.path());
        for record in &records {
            if let WalOp::Remove { key } = &record.op {
                tree.insert(key.as_slice(), b"resurrected".as_slice(), record.seqno);
            } else {
                apply(&tree, record)?;
            }
        }
        snapshot(&tree)
    };
    assert!(
        has_key(&wrong, b"k"),
        "collapsing the remove to an insert resurrects k, detectably wrong",
    );
    assert_ne!(correct, wrong, "the two recoveries must diverge");
    Ok(())
}

/// Contract guard:a merge operand at or below the watermark `W` is already
/// folded into the persisted SSTs; re-applying it on recovery folds it twice.
/// The strict `> W` boundary prevents this; replaying every record double-counts.
#[test]
fn re_applying_a_merge_at_or_below_the_watermark_double_counts() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let wal_path = dir.path().join("external.wal");
    let i64op = |n: i64| n.to_le_bytes().to_vec();

    // merge +5, +3 (durable: counter persists as 8), then +2 above the watermark.
    // NOTE: the WAL is deliberately NOT trimmed here, so the persisted operands
    // are still present for a wrong replay to re-fold.
    let w;
    {
        let tree = open_tree(dir.path());
        let mut wal = ReferenceWal::create(&wal_path)?;
        for (seqno, delta) in [(0u64, 5i64), (1, 3)] {
            let rec = WalRecord {
                seqno,
                op: WalOp::Merge {
                    key: b"counter".to_vec(),
                    value: i64op(delta),
                },
            };
            wal.append(&rec)?;
            apply(&tree, &rec)?;
        }
        tree.flush_active_memtable(0)?;
        w = tree.get_highest_persisted_seqno().expect("flushed");
        assert_eq!(w, 1, "both operands persisted, gap-free");
        let above = WalRecord {
            seqno: 2,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(2),
            },
        };
        wal.append(&above)?;
        apply(&tree, &above)?;
        drop(tree);
    }
    let records = ReferenceWal::open(&wal_path)?.records()?;

    // Correct replay: only the operand above W (+2) is re-applied: 8 + 2 = 10.
    let correct = {
        let tree = open_tree(dir.path());
        for record in records.iter().filter(|r| r.seqno > w) {
            apply(&tree, record)?;
        }
        counter_of(&tree)
    };
    assert_eq!(
        correct,
        Some(10),
        "strict > W replay yields the true counter"
    );

    // Wrong replay: re-apply every record, re-folding the persisted +5 and +3:
    // 8 + 5 + 3 + 2 = 18.
    let wrong = {
        let tree = open_tree(dir.path());
        for record in &records {
            apply(&tree, record)?;
        }
        counter_of(&tree)
    };
    assert_eq!(
        wrong,
        Some(18),
        "re-applying the at-or-below-W operands double-counts, detectably wrong",
    );
    assert_ne!(correct, wrong);
    Ok(())
}

/// Contract guard:replay must use the gap-free watermark `W`, not the raw
/// persisted maximum. A record that was logged but not applied (a crash between
/// the log write and the apply) sits below a higher applied-and-flushed seqno;
/// `W` stays below the gap, so `> W` replays it, while `> raw_maximum` skips it
/// and loses the write.
#[test]
fn replaying_from_the_raw_maximum_skips_a_logged_but_unapplied_gap() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let wal_path = dir.path().join("external.wal");

    // Apply + flush seqno 0 ("a"). Then log seqno 1 ("gap") WITHOUT applying it
    // (the crash window between log-before-apply's step 2 and step 3). Then
    // log + apply + flush seqno 2 ("b"). The applied-and-persisted prefix is 0
    // (the gap at 1 is unapplied), so W = 0 while the raw persisted maximum = 2.
    {
        let tree = open_tree(dir.path());
        let mut wal = ReferenceWal::create(&wal_path)?;

        let a = WalRecord {
            seqno: 0,
            op: WalOp::Insert {
                key: b"a".to_vec(),
                value: b"0".to_vec(),
            },
        };
        wal.append(&a)?;
        apply(&tree, &a)?;
        tree.flush_active_memtable(0)?;

        // Logged, fsynced, but the process "dies" before applying it.
        let gap = WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"gap".to_vec(),
                value: b"1".to_vec(),
            },
        };
        wal.append(&gap)?;
        // (no apply)

        let b = WalRecord {
            seqno: 2,
            op: WalOp::Insert {
                key: b"b".to_vec(),
                value: b"2".to_vec(),
            },
        };
        wal.append(&b)?;
        apply(&tree, &b)?;
        tree.flush_active_memtable(0)?;

        let raw_max = tree.get_highest_persisted_seqno().expect("flushed");
        assert_eq!(raw_max, 2, "the raw persisted maximum jumps past the gap");
        // The caller's gap-free applied-and-persisted watermark is 0, NOT 2.
        wal.trim_through(0)?; // keeps seqnos 1 and 2
        drop(tree);
    }
    let records = ReferenceWal::open(&wal_path)?.records()?;

    // Correct replay (> W = 0): re-applies the gap (1) and re-applies b (2,
    // already persisted, and the same value again). "gap" is recovered.
    let correct = {
        let tree = open_tree(dir.path());
        for record in records.iter().filter(|r| r.seqno > 0) {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };
    assert!(
        has_key(&correct, b"gap"),
        "the logged-but-unapplied gap is recovered"
    );

    // Wrong replay (> raw maximum = 2): skips the gap at seqno 1 entirely.
    let wrong = {
        let tree = open_tree(dir.path());
        for record in records.iter().filter(|r| r.seqno > 2) {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };
    assert!(
        !has_key(&wrong, b"gap"),
        "replaying from the raw maximum loses the gap record, detectably wrong",
    );
    assert_ne!(correct, wrong);
    Ok(())
}

/// The recipe recovers through the fault-injection harness: the engine runs on a
/// `CrashFs` over an in-memory disk whose `crash()` drops every unsynced write (a
/// stronger crash than a clean drop). The reference WAL stays on the caller's
/// real disk, unaffected by the engine's power loss, and replay above `W`
/// reconstructs the lost tail.
#[test]
fn external_wal_recipe_recovers_through_the_crash_fs_harness() -> lsm_tree::Result<()> {
    let work = workload();

    // Reference: a single no-crash run on the default filesystem.
    let ref_dir = tempfile::tempdir()?;
    let reference = {
        let tree = open_tree(ref_dir.path());
        for record in &work {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };

    let db_dir = tempfile::tempdir()?; // engine storage path (keys into MemFs)
    let wal_dir = tempfile::tempdir()?; // the caller's WAL, on the real disk
    let wal_path = wal_dir.path().join("external.wal");

    // An in-memory disk under a crash-injecting wrapper. `mem` is held so the
    // post-crash state survives the tree teardown for the reopen.
    let mem = MemFs::new();
    let crash = Arc::new(CrashFs::from_shared(Arc::new(mem.clone())));
    {
        let tree = open_tree_on(db_dir.path(), crash.clone());
        let mut wal = ReferenceWal::create(&wal_path)?;

        for record in work.iter().filter(|r| r.seqno <= FLUSH_AFTER) {
            wal.append(record)?;
            apply(&tree, record)?;
        }
        tree.flush_active_memtable(0)?;
        let w = tree
            .get_highest_persisted_seqno()
            .expect("flushed tree has a persisted watermark");
        wal.trim_through(w)?;
        for record in work.iter().filter(|r| r.seqno > FLUSH_AFTER) {
            wal.append(record)?;
            apply(&tree, record)?;
        }

        // Power loss: drop every unsynced engine write, then tear the tree down.
        // The flushed SSTs were synced, so they survive; the unflushed memtable
        // (seqnos above W) does not.
        crash.crash();
        drop(tree);
    }

    // Recover on the surviving in-memory disk and replay strictly above W.
    let recovered = {
        let tree = open_tree_on(db_dir.path(), Arc::new(mem.clone()));
        let wal = ReferenceWal::open(&wal_path)?;
        for record in wal.records()? {
            apply(&tree, &record)?;
        }
        snapshot(&tree)
    };

    assert_eq!(
        recovered, reference,
        "recovery through the crash harness reproduces the non-crashed state",
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// § Replay after repair (docs/external-wal.md section 4)
// ---------------------------------------------------------------------------

/// The section 4 workload: puts on both sides of the to-be-lost range, merge
/// operands before AND after the first flush (so some survive the repair and
/// some are lost with the excluded SST), and a memtable-only tail record.
fn repair_workload() -> Vec<WalRecord> {
    let i64op = |n: i64| n.to_le_bytes().to_vec();
    vec![
        WalRecord {
            seqno: 0,
            op: WalOp::Insert {
                key: b"a1".to_vec(),
                value: b"v1".to_vec(),
            },
        },
        WalRecord {
            seqno: 1,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(5),
            },
        },
        WalRecord {
            seqno: 2,
            op: WalOp::Insert {
                key: b"a2".to_vec(),
                value: b"v2".to_vec(),
            },
        },
        WalRecord {
            seqno: 3,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(7),
            },
        },
        // --- first flush: everything above lands in the SST the crash damages
        WalRecord {
            seqno: 4,
            op: WalOp::Insert {
                key: b"z9".to_vec(),
                value: b"v9".to_vec(),
            },
        },
        WalRecord {
            seqno: 5,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(11),
            },
        },
        // --- second flush: the SST above SURVIVES the repair
        WalRecord {
            seqno: 6,
            op: WalOp::Insert {
                key: b"m1".to_vec(),
                value: b"mv".to_vec(),
            },
        },
        // --- memtable only: lost with the crash, covered by the tail replay
    ]
}

/// Builds the crashed-and-damaged store: applies `records` with a flush after
/// each seqno in `flush_after`, drops the tree, corrupts the FIRST flushed
/// SST's leading data block, and removes the manifest. Returns the WAL (fully
/// retained: the archive-retention deployment from the spec).
fn crashed_store_with(
    folder: &Path,
    records: &[WalRecord],
    flush_after: &[u64],
) -> lsm_tree::Result<ReferenceWal> {
    let wal_path = folder.join("wal.log");
    let mut wal = ReferenceWal::create(&wal_path).expect("create wal");
    {
        let tree = open_tree(folder);
        for record in records {
            wal.append(record).expect("wal append");
            apply(&tree, record)?;
            if flush_after.contains(&record.seqno) {
                tree.flush_active_memtable(0)?;
            }
        }
    }

    // The first flushed SST holds seqnos 0..=3 (keys a1, a2, counter). Corrupt
    // its leading data block: whole-file recovery still parses the metadata
    // (so the repair can report the lost coverage), but block verification
    // fails and a plain repair excludes the table.
    let sst1 = folder.join("tables").join("0");
    let mut bytes = std::fs::read(&sst1).expect("read sst");
    for b in bytes.get_mut(8..24).expect("sst larger than 24 bytes") {
        *b ^= 0xFF;
    }
    std::fs::write(&sst1, &bytes).expect("write corruption");

    // The crash also took the manifest.
    for entry in std::fs::read_dir(folder).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path()).expect("remove manifest file");
        }
    }
    Ok(wal)
}

/// The section 4 workload with flushes after seqnos 3 and 5 (see
/// [`repair_workload`]).
fn crashed_repairable_store(folder: &Path) -> lsm_tree::Result<ReferenceWal> {
    crashed_store_with(folder, &repair_workload(), &[3, 5])
}

/// A workload whose to-be-lost SST carries a RANGE DELETION and a BATCH: the
/// section 4 replay must select the range record by span overlap and replay
/// the batch per entry (merge entries presence-checked), or the tombstoned
/// key resurrects and the batch's writes vanish.
fn range_and_batch_workload() -> Vec<WalRecord> {
    let i64op = |n: i64| n.to_le_bytes().to_vec();
    vec![
        WalRecord {
            seqno: 0,
            op: WalOp::Insert {
                key: b"a1".to_vec(),
                value: b"v1".to_vec(),
            },
        },
        WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"d5".to_vec(),
                value: b"doomed".to_vec(),
            },
        },
        WalRecord {
            seqno: 2,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(5),
            },
        },
        WalRecord {
            seqno: 3,
            op: WalOp::RemoveRange {
                start: b"d".to_vec(),
                end: b"e".to_vec(),
            },
        },
        WalRecord {
            seqno: 4,
            op: WalOp::Batch {
                entries: vec![
                    BatchEntry::Insert {
                        key: b"b1".to_vec(),
                        value: b"bv".to_vec(),
                    },
                    BatchEntry::Merge {
                        key: b"counter".to_vec(),
                        value: i64op(7),
                    },
                ],
            },
        },
        // --- first flush: everything above lands in the SST the crash damages
        WalRecord {
            seqno: 5,
            op: WalOp::Insert {
                key: b"z9".to_vec(),
                value: b"v9".to_vec(),
            },
        },
        // --- second flush: the SST above SURVIVES the repair
        WalRecord {
            seqno: 6,
            op: WalOp::Insert {
                key: b"m1".to_vec(),
                value: b"mv".to_vec(),
            },
        },
        // --- memtable only: lost with the crash, covered by the tail replay
    ]
}

/// Whether `key` falls inside the inclusive `[lo, hi]` coverage bounds (the
/// default bytewise comparator, matching the tree under test).
fn key_in_coverage(key: &[u8], lo: &[u8], hi: &[u8]) -> bool {
    key >= lo && key <= hi
}

/// One zone the reconciliation must cover: a reported lost key range, or —
/// when any loss is UNSCOPABLE (`unknowable_losses`) — the whole keyspace.
enum LostZone<'a> {
    /// The inclusive `[lo, hi]` bounds of one `lost_coverage` entry.
    Range(&'a [u8], &'a [u8]),
    /// No bounds exist: reconcile every retained record.
    WholeKeyspace,
}

impl LostZone<'_> {
    /// Whether a point operation's key falls inside the zone.
    fn covers_key(&self, key: &[u8]) -> bool {
        match self {
            Self::Range(lo, hi) => key_in_coverage(key, lo, hi),
            Self::WholeKeyspace => true,
        }
    }

    /// Whether a range deletion's half-open `[start, end)` span overlaps the
    /// zone.
    fn overlaps_span(&self, start: &[u8], end: &[u8]) -> bool {
        match self {
            Self::Range(lo, hi) => start <= *hi && *lo < end,
            Self::WholeKeyspace => true,
        }
    }

    /// The zone as scan bounds for the surviving-operand presence check.
    fn scan_bounds(&self) -> (std::ops::Bound<&[u8]>, std::ops::Bound<&[u8]>) {
        use std::ops::Bound;
        match self {
            Self::Range(lo, hi) => (Bound::Included(*lo), Bound::Included(*hi)),
            Self::WholeKeyspace => (Bound::Unbounded, Bound::Unbounded),
        }
    }
}

/// Whether `op` is a write of `key` that hides everything older of it: any but
/// a merge operand. A weak delete is one: until it is collected with its put it
/// hides the key as any delete does, and an operand after it folds onto nothing.
fn hides_older_history(op: &WalOp, key: &[u8]) -> bool {
    match op {
        WalOp::Insert { key: k, .. } | WalOp::Remove { key: k } | WalOp::RemoveWeak { key: k } => {
            k == key
        }
        WalOp::RemoveRange { start, end } => key >= start.as_slice() && key < end.as_slice(),
        WalOp::Merge { .. } => false,
        WalOp::Batch { entries } => entries.iter().any(|entry| match entry {
            BatchEntry::Insert { key: k, .. }
            | BatchEntry::Remove { key: k }
            | BatchEntry::RemoveWeak { key: k } => k == key,
            BatchEntry::Merge { .. } => false,
        }),
    }
}

/// The section 4 reconciliation, exactly as specified: [`replay_lost`], then
/// one major compaction of what it wrote and what survived. A read takes a key
/// from the memtable before it looks at a table, however old the record there,
/// so until then a replayed record hides a newer survivor.
fn reconcile_after_repair(
    tree: &AnyTree,
    records: &[WalRecord],
    report: &lsm_tree::RepairReport,
    w: u64,
    floor: Option<u64>,
) -> lsm_tree::Result<()> {
    reconcile_merging_by(&CounterMerge, tree, records, false, report, w, floor)
}

/// As [`reconcile_after_repair`], for a tree that merges by `operator` and a
/// log of which it is known whether it is whole.
fn reconcile_merging_by(
    operator: &dyn MergeOperator,
    tree: &AnyTree,
    records: &[WalRecord],
    log_is_whole: bool,
    report: &lsm_tree::RepairReport,
    w: u64,
    floor: Option<u64>,
) -> lsm_tree::Result<()> {
    replay_lost(operator, tree, records, log_is_whole, report, w, floor)?;
    // At a watermark of 0, so that nothing is collected before the replayed
    // records and the survivors are in one order.
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 0)?;
    assert!(
        is_merged_whole(tree),
        "the compaction left tables out: make room for it and run it again",
    );
    Ok(())
}

/// Whether every table is in the last level. A major compaction short of room or
/// of write budget returns `Ok` too, having merged some of the tables or none.
fn is_merged_whole(tree: &AnyTree) -> bool {
    let last_level = (0..)
        .map_while(|level| tree.level_table_count(level))
        .last();
    last_level == Some(tree.table_count())
}

/// The replay of section 4: the tail above `w` less the merge operands an
/// earlier run persisted, then per lost zone the retained records at or below
/// the bound the report gives, less the merge operands that survived (a multiset
/// from `scan_since_seqno_in_range`) and the records a survivor stands for. An operand tied with a replayed write of its
/// key is replayed either way.
/// `floor` is the retention floor of the lost tree, `None` when not known.
/// An UNSCOPABLE loss (`unknowable_losses`) has no bounds, so the whole
/// keyspace is reconciled in ONE pass — running the per-range passes on top
/// of it would subtract the same survivors twice and double-fold merges.
/// `operator` is the one the tree merges by. `log_is_whole` says that `records`
/// are all since the store was created, which only the caller can tell: no
/// seqno does. It counts only for a key with no base in the log, under an
/// operator that composes or where operands share a seqno; `false` is the safe
/// answer.
fn replay_lost(
    operator: &dyn MergeOperator,
    tree: &AnyTree,
    records: &[WalRecord],
    log_is_whole: bool,
    report: &lsm_tree::RepairReport,
    w: u64,
    floor: Option<u64>,
) -> lsm_tree::Result<()> {
    use lsm_tree::{ScanSinceEvent, WalReplayScope};

    // No compaction folded, zeroed or collected a record above this seqno. A
    // floor known to be 0 says that nothing was, seqno 0 included.
    let folded_through = floor.unwrap_or(u64::MAX);

    // The logged writes that hide every older entry of their key, by key and
    // seqno. Replayed, one is the newest entry of its seqno and hides the
    // operands of that seqno in the tables, so those are replayed with it.
    let mut point_writes = std::collections::HashSet::new();
    let mut weak_deletes = std::collections::HashSet::new();
    for record in records {
        for write in Write::all_of(&record.op) {
            match write {
                Write::Point { key, .. } => {
                    point_writes.insert((key, record.seqno));
                }
                Write::WeakDelete { key } => {
                    weak_deletes.insert((key, record.seqno));
                }
                Write::Operand { .. } | Write::Range { .. } => {}
            }
        }
    }

    // Tail replay (section 3), less the operands an earlier run of this
    // procedure persisted before it was cut short.
    let mut persisted = SurvivingOperands::new();
    if let Some(above_w) = w.checked_add(1) {
        let everywhere = LostZone::WholeKeyspace.scan_bounds();
        for event in events_since(tree, above_w, everywhere)? {
            if let ScanSinceEvent::MergeOperand {
                key,
                operand,
                seqno,
            } = event
            {
                *persisted
                    .entry((key.to_vec(), seqno, operand.to_vec()))
                    .or_default() += 1;
            }
        }
    }
    // The keys and seqnos at which an operand is replayed beside one that
    // survived: which of the two came first is the log's to say.
    let mut tied: std::collections::BTreeSet<(Vec<u8>, u64)> = std::collections::BTreeSet::new();
    let survived_at = seqnos_of(&persisted);
    for record in records.iter().filter(|r| r.seqno > w) {
        let seqno = record.seqno;
        apply_where(tree, record, |write| match write {
            Write::Operand { key, value } => {
                if point_writes.contains(&(key, seqno)) || weak_deletes.contains(&(key, seqno)) {
                    return true;
                }
                let is_lost = !take_survivor(&mut persisted, key, seqno, value);
                if is_lost && survived_at.contains(&(key.to_vec(), seqno)) {
                    tied.insert((key.to_vec(), seqno));
                }
                is_lost
            }
            Write::Point { .. } | Write::WeakDelete { .. } | Write::Range { .. } => true,
        })?;
    }

    let ceiling = match report.wal_replay_scope() {
        WalReplayScope::TailOnly => {
            return restore_order(operator, tree, records, log_is_whole, &tied);
        }
        // The bound takes the floor of the repaired tree in. One that is not
        // the floor the tree had bounds nothing.
        WalReplayScope::LostUpTo(b) if floor.is_some() => b,
        WalReplayScope::LostUpTo(_) | WalReplayScope::FullHistory => u64::MAX,
    };

    let zones: Vec<LostZone> = if report.unknowable_losses.is_empty() {
        // COALESCE overlapping / touching ranges into one zone each, so a
        // record in the overlap of two lost coverages is processed exactly
        // once. (The per-pass survivor scan does see the previous pass's
        // replays — the scan covers the active memtable — but correctness
        // must not hinge on that subtlety.)
        let mut ranges: Vec<(&[u8], &[u8])> = report
            .lost_coverage
            .iter()
            .map(|(_, lo, hi, _)| (lo.as_ref(), hi.as_ref()))
            .collect();
        // A range deletion is replayed whole, so it also lands on keys outside
        // the lost range, zeroed survivors newer than it among them: the zone
        // grows by the span of each it replays, to be reconciled there too.
        for (lo, hi) in &mut ranges {
            let mut grew = true;
            while grew {
                grew = false;
                for record in records {
                    if let WalOp::RemoveRange { start, end } = &record.op
                        && LostZone::Range(lo, hi).overlaps_span(start, end)
                        && (start.as_slice() < *lo || end.as_slice() > *hi)
                    {
                        *lo = (*lo).min(start);
                        *hi = (*hi).max(end);
                        grew = true;
                    }
                }
            }
        }
        ranges.sort();
        let mut coalesced: Vec<(&[u8], &[u8])> = Vec::new();
        for (lo, hi) in ranges {
            match coalesced.last_mut() {
                Some((_, chi)) if lo <= *chi => {
                    if hi > *chi {
                        *chi = hi;
                    }
                }
                _ => coalesced.push((lo, hi)),
            }
        }
        coalesced
            .into_iter()
            .map(|(lo, hi)| LostZone::Range(lo, hi))
            .collect()
    } else {
        vec![LostZone::WholeKeyspace]
    };

    for zone in zones {
        // Surviving merge applications inside the zone, as a multiset of
        // (key, seqno, operand): the scan delivers one event per application
        // the tree will make, which is exactly the set to subtract.
        let mut survived = SurvivingOperands::new();
        // A compaction-FOLDED merge chain leaves a plain surviving value at
        // the chain head's seqno and no operand events, so absence from the
        // multiset does not prove an operand was lost. Track the highest
        // value / point tombstone per key (and the range tombstones) among
        // the survivors that can stand for older records: those a compaction
        // may have folded into, at or below `folded_through`. A survivor
        // above it stands for none, and a snapshot below it reads the lost.
        let mut stands_for_older: std::collections::HashMap<Vec<u8>, u64> =
            std::collections::HashMap::new();
        // Values the bottom level zeroed: older than any real seqno, and of
        // unknown age.
        let mut zeroed: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        let mut surviving_range_tombstones: Vec<(Vec<u8>, Vec<u8>, u64)> = Vec::new();
        for event in events_since(tree, 0, zone.scan_bounds())? {
            match event {
                ScanSinceEvent::MergeOperand {
                    key,
                    operand,
                    seqno,
                } => {
                    *survived
                        .entry((key.to_vec(), seqno, operand.to_vec()))
                        .or_default() += 1;
                }
                // A weak (single-delete) tombstone stands for nothing: it
                // never incorporates the key's older history — it annihilates
                // exactly its matching put during compaction and can then
                // expose an older value. Skipping the records below it would
                // leave that put in a lost SST, and the weak delete to
                // consume a different, older value than the source's pair.
                // Replayed beside its surviving self it still deletes the
                // same key at the same seqno, so no presence tracking is
                // needed either.
                ScanSinceEvent::WeakTombstone { .. } => {}
                ScanSinceEvent::Insert { key, seqno, .. }
                | ScanSinceEvent::InsertCells { key, seqno, .. }
                | ScanSinceEvent::PointTombstone { key, seqno } => {
                    if seqno == 0 && folded_through > 0 {
                        zeroed.insert(key.to_vec());
                    } else if seqno > 0 && seqno <= folded_through {
                        let newest = stands_for_older.entry(key.to_vec()).or_default();
                        *newest = (*newest).max(seqno);
                    }
                }
                ScanSinceEvent::RangeTombstone {
                    start_key,
                    end_key,
                    seqno,
                } => {
                    if seqno <= folded_through {
                        surviving_range_tombstones.push((
                            start_key.to_vec(),
                            end_key.to_vec(),
                            seqno,
                        ));
                    }
                }
            }
        }
        // Under an operator that composes, a surviving operand may be several,
        // and nothing tells which: the log decides these keys by itself. With
        // a floor known to be 0 none was composed.
        let settled = if floor == Some(0) {
            SettledKeys::new()
        } else {
            settled_keys(
                operator,
                records,
                log_is_whole,
                &survived,
                &stands_for_older,
                folded_through.min(w),
            )?
        };
        let is_settled = |key: &[u8], seqno: u64| {
            settled
                .get(key)
                .is_some_and(|(through, _)| seqno <= *through)
        };
        // A zeroed value may be older than a lost record at or below
        // `folded_through`, or newer. The log decides: holding a write that
        // hides older history, it holds everything after it too, so replaying
        // the key needs nothing of the zeroed value.
        zeroed.retain(|key| {
            !records.iter().any(|record| {
                record.seqno <= folded_through && hides_older_history(&record.op, key)
            })
        });
        let rt_covered = |key: &[u8], seqno: u64| {
            // STRICT `<`, matching the engine's suppression rule
            // (`kv_seqno < rt.seqno`): a record TIED with the tombstone's
            // caller-assigned seqno survives a read, so it must replay.
            surviving_range_tombstones
                .iter()
                .any(|(s, e, rt)| key >= s.as_slice() && key < e.as_slice() && seqno < *rt)
        };
        // An OPERAND tied with the survivor is part of the folded chain (the
        // fold incorporated operands at and below the chain head's seqno), so
        // its check is `<=`. A zeroed value below that survivor is older than
        // it, so it decides only for a key that has no such survivor.
        let operand_superseded = |key: &[u8], seqno: u64| {
            stands_for_older.get(key).map_or_else(
                || seqno <= folded_through && zeroed.contains(key),
                |&survivor| seqno <= survivor,
            ) || rt_covered(key, seqno)
        };
        // A POINT record TIED with the survivor replays: equal-seqno point
        // values resolve by SOURCE recency, not by seqno, so the seqno
        // cannot decide the tie — replaying every tied WAL record in WAL
        // order does (the memtable keeps them all, a read finds the one
        // applied last, and the memtable is the newest source).
        let point_superseded = |key: &[u8], seqno: u64| {
            stands_for_older.get(key).is_some_and(|&v| seqno < v) || rt_covered(key, seqno)
        };
        // A WEAK delete replays below a newer surviving value: the value does
        // not "incorporate" it — they coexist physically, and once that value
        // is itself annihilated, the tree would expose the put the lost weak
        // delete had consumed at the source.
        let weak_superseded = |key: &[u8], seqno: u64| rt_covered(key, seqno);
        let survived_at = seqnos_of(&survived);

        for record in records
            .iter()
            .filter(|r| r.seqno <= ceiling && r.seqno <= w)
        {
            let seqno = record.seqno;
            apply_where(tree, record, |write| match write {
                Write::Operand { key, value } => {
                    let hidden_by_a_replayed_write = (point_writes.contains(&(key, seqno))
                        && !point_superseded(key, seqno))
                        || (weak_deletes.contains(&(key, seqno)) && !weak_superseded(key, seqno));
                    if !zone.covers_key(key) || is_settled(key, seqno) {
                        return false;
                    }
                    if hidden_by_a_replayed_write {
                        return true;
                    }
                    // Left out if it survived, or is folded into (or hidden
                    // by) a surviving value or tombstone.
                    let is_lost = !(take_survivor(&mut survived, key, seqno, value)
                        || operand_superseded(key, seqno));
                    if is_lost && survived_at.contains(&(key.to_vec(), seqno)) {
                        tied.insert((key.to_vec(), seqno));
                    }
                    is_lost
                }
                Write::WeakDelete { key } => {
                    zone.covers_key(key) && !is_settled(key, seqno) && !weak_superseded(key, seqno)
                }
                // A record a survivor stands for is left out; one TIED with
                // that survivor replays (see `point_superseded`).
                Write::Point { key, .. } => {
                    zone.covers_key(key) && !is_settled(key, seqno) && !point_superseded(key, seqno)
                }
                // Selected by SPAN OVERLAP with the lost coverage (its
                // half-open `[start, end)` against the inclusive `[lo, hi]`),
                // and replayed blindly: idempotent at its original seqno.
                Write::Range { start, end } => zone.overlaps_span(start, end),
            })?;
        }
        // The newest entry of its seqno, such a value or delete hides the
        // operand that survived there and all below it.
        for (key, (seqno, logged)) in settled {
            logged.write_to(tree, &key, seqno);
        }
    }
    restore_order(operator, tree, records, log_is_whole, &tied)
}

/// Where a replayed operand shares its seqno with one that survived, it is the
/// newer of the two in the tree, whichever was logged first. The value the log
/// gives the key at that seqno, put there, hides both; a snapshot from before
/// it does not see the put. A log that does not reach the base of the key
/// gives none, and the order stays as it is.
fn restore_order(
    operator: &dyn MergeOperator,
    tree: &AnyTree,
    records: &[WalRecord],
    log_is_whole: bool,
    tied: &std::collections::BTreeSet<(Vec<u8>, u64)>,
) -> lsm_tree::Result<()> {
    let history = in_seqno_order(records);
    for (key, seqno) in tied {
        logged_at(operator, &history, log_is_whole, key, *seqno)?.write_to(tree, key, *seqno);
    }
    Ok(())
}

/// The keys and seqnos of these operands.
fn seqnos_of(operands: &SurvivingOperands) -> std::collections::HashSet<(Vec<u8>, u64)> {
    operands
        .keys()
        .map(|(key, seqno, _)| (key.clone(), *seqno))
        .collect()
}

/// Every record of `tree` within `bounds` at or above `seqno`.
fn events_since(
    tree: &AnyTree,
    seqno: u64,
    bounds: (std::ops::Bound<&[u8]>, std::ops::Bound<&[u8]>),
) -> lsm_tree::Result<Vec<lsm_tree::ScanSinceEvent>> {
    Ok(match tree {
        AnyTree::Standard(tree) => tree
            .scan_since_seqno_in_range::<&[u8], _>(seqno, bounds)?
            .collect(),
        AnyTree::Blob(tree) => tree
            .scan_since_seqno_in_range::<&[u8], _>(seqno, bounds)?
            .collect(),
    })
}

/// The keys whose highest operand among `survived`, at or below
/// `folded_through`, may be several composed into one, with its seqno and what
/// the log says of the key there; none unless `operator` composes. The
/// bytes of the operand do not tell which it took in: others may give the same,
/// and the operator may refuse in one fold what it composed in two. A key whose
/// log does not reach back to its base has no value: any operand logged up to
/// that seqno may be in the one that survived. Without a base in it, a log
/// reaches back only if it is whole.
fn settled_keys(
    operator: &dyn MergeOperator,
    records: &[WalRecord],
    log_is_whole: bool,
    survived: &SurvivingOperands,
    stands_for_older: &std::collections::HashMap<Vec<u8>, u64>,
    folded_through: u64,
) -> lsm_tree::Result<SettledKeys> {
    let mut settled = SettledKeys::new();
    if !operator.composes_operands() {
        return Ok(settled);
    }
    let mut highest: std::collections::HashMap<&[u8], u64> = std::collections::HashMap::new();
    for (key, seqno, _) in survived.keys().filter(|(_, at, _)| *at <= folded_through) {
        let at = highest.entry(key).or_default();
        *at = (*at).max(*seqno);
    }
    let history = in_seqno_order(records);
    for (key, through) in highest {
        // A newer survivor hides the operand, and decides.
        if stands_for_older.get(key).is_some_and(|&at| at >= through) {
            continue;
        }
        let logged = logged_at(operator, &history, log_is_whole, key, through)?;
        settled.insert(key.to_vec(), (through, logged));
    }
    Ok(settled)
}

/// The records by seqno, those of one seqno as they were logged: a caller
/// applies concurrent writes in any order, and a fold has one.
fn in_seqno_order(records: &[WalRecord]) -> Vec<&WalRecord> {
    let mut history: Vec<&WalRecord> = records.iter().collect();
    history.sort_by_key(|record| record.seqno);
    history
}

/// What a log says of a key at one seqno.
enum Logged {
    /// Nothing: it does not reach back to what the operands fold onto.
    Unknown,
    /// The key has no value: a delete, with no operand after it.
    Deleted,
    Value(UserValue),
}

impl Logged {
    /// Puts it into the tree as the newest entry of `key` at `seqno`.
    fn write_to(self, tree: &AnyTree, key: &[u8], seqno: u64) {
        match self {
            Self::Unknown => {}
            Self::Deleted => {
                tree.remove(key, seqno);
            }
            Self::Value(value) => {
                tree.insert(key, value, seqno);
            }
        }
    }
}

/// What `history` says of `key` at the seqno `through`. An operator is asked
/// only where there is an operand, as in a read: with none, the last put has
/// its own value and a deleted key has none.
fn logged_at(
    operator: &dyn MergeOperator,
    history: &[&WalRecord],
    log_is_whole: bool,
    key: &[u8],
    through: u64,
) -> lsm_tree::Result<Logged> {
    let mut reaches_base = log_is_whole;
    let mut base: Option<(u64, &[u8])> = None;
    let mut operands: Vec<(u64, &[u8])> = Vec::new();
    for record in history.iter().filter(|record| record.seqno <= through) {
        for write in Write::all_of(&record.op) {
            match write {
                Write::Operand { key: k, value } if k == key => {
                    operands.push((record.seqno, value));
                }
                Write::Point { key: k, value } if k == key => {
                    reaches_base = true;
                    base = value.map(|value| (record.seqno, value));
                    operands.clear();
                }
                Write::WeakDelete { key: k } if k == key => {
                    reaches_base = true;
                    base = None;
                    operands.clear();
                }
                // One tied with the deletion is not hidden by it.
                Write::Range { start, end } if key >= start && key < end => {
                    reaches_base = true;
                    base = base.filter(|(at, _)| *at >= record.seqno);
                    operands.retain(|(at, _)| *at >= record.seqno);
                }
                _ => {}
            }
        }
    }
    if !reaches_base {
        return Ok(Logged::Unknown);
    }
    let base = base.map(|(_, value)| value);
    if operands.is_empty() {
        return Ok(base.map_or(Logged::Deleted, |value| Logged::Value(value.into())));
    }
    let operands: Vec<&[u8]> = operands.iter().map(|(_, value)| *value).collect();
    operator.merge(key, base, &operands).map(Logged::Value)
}

/// By key, the seqno up to which the log decides it and what it says there.
type SettledKeys = std::collections::HashMap<Vec<u8>, (u64, Logged)>;

/// Merge operands the tree holds, as a multiset of `(key, seqno, operand)`.
type SurvivingOperands = std::collections::HashMap<(Vec<u8>, u64, Vec<u8>), usize>;

/// Whether the tree holds this operand, which is then taken out of `survived`.
fn take_survivor(survived: &mut SurvivingOperands, key: &[u8], seqno: u64, value: &[u8]) -> bool {
    match survived.get_mut(&(key.to_vec(), seqno, value.to_vec())) {
        Some(count) if *count > 0 => {
            *count -= 1;
            true
        }
        _ => false,
    }
}

/// One write of a logged record, by what decides whether it is replayed.
enum Write<'a> {
    /// A put, or a point delete, which has no value.
    Point {
        key: &'a [u8],
        value: Option<&'a [u8]>,
    },
    /// A weak (single) delete.
    WeakDelete { key: &'a [u8] },
    /// A merge operand.
    Operand { key: &'a [u8], value: &'a [u8] },
    /// A range deletion of `[start, end)`.
    Range { start: &'a [u8], end: &'a [u8] },
}

impl<'a> Write<'a> {
    fn of_entry(entry: &'a BatchEntry) -> Self {
        match entry {
            BatchEntry::Insert { key, value } => Self::Point {
                key,
                value: Some(value),
            },
            BatchEntry::Remove { key } => Self::Point { key, value: None },
            BatchEntry::RemoveWeak { key } => Self::WeakDelete { key },
            BatchEntry::Merge { key, value } => Self::Operand { key, value },
        }
    }

    /// The writes of `op`: one, or one per entry of a batch.
    fn all_of(op: &'a WalOp) -> Vec<Self> {
        match op {
            WalOp::Insert { key, value } => vec![Self::Point {
                key,
                value: Some(value),
            }],
            WalOp::Remove { key } => vec![Self::Point { key, value: None }],
            WalOp::RemoveWeak { key } => vec![Self::WeakDelete { key }],
            WalOp::Merge { key, value } => vec![Self::Operand { key, value }],
            WalOp::RemoveRange { start, end } => vec![Self::Range { start, end }],
            WalOp::Batch { entries } => entries.iter().map(Self::of_entry).collect(),
        }
    }
}

/// Applies the writes of `record` that `replays` picks, each at the record's
/// seqno. A batch is a group of standalone writes sharing one seqno, so each of
/// its entries is picked by itself.
fn apply_where(
    tree: &AnyTree,
    record: &WalRecord,
    mut replays: impl FnMut(Write<'_>) -> bool,
) -> lsm_tree::Result<()> {
    let WalOp::Batch { entries } = &record.op else {
        if Write::all_of(&record.op).into_iter().all(replays) {
            apply(tree, record)?;
        }
        return Ok(());
    };
    for entry in entries {
        if !replays(Write::of_entry(entry)) {
            continue;
        }
        match entry {
            BatchEntry::Insert { key, value } => {
                tree.insert(key.as_slice(), value.as_slice(), record.seqno);
            }
            BatchEntry::Remove { key } => {
                tree.remove(key.as_slice(), record.seqno);
            }
            BatchEntry::RemoveWeak { key } => {
                tree.remove_weak(key.as_slice(), record.seqno);
            }
            BatchEntry::Merge { key, value } => {
                tree.merge(key.as_slice(), value.as_slice(), record.seqno);
            }
        }
    }
    Ok(())
}

/// Executable proof of section 4: a crash that also damages a flushed SST is
/// recovered by repair + the documented reconciliation, byte-for-byte to the
/// non-crashed run — including merge operands split across a lost and a
/// surviving SST, which is the case the presence check exists for.
#[test]
fn repair_and_reconciled_replay_recover_identical_state() -> lsm_tree::Result<()> {
    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in repair_workload() {
            apply(&tree, &record)?;
        }
        snapshot(&tree)
    };

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal = crashed_repairable_store(crash_dir.path())?;

    // One-call recovery entry point; no salvage, so the damaged SST is
    // excluded and its coverage reported.
    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        !report.lost_coverage.is_empty(),
        "the excluded SST's coverage must be reported: {report:?}",
    );
    let [(_, _, _, bound)] = report.lost_coverage.as_slice() else {
        panic!("one excluded SST: {report:?}");
    };
    assert_eq!(*bound, Some(3), "the lost SST topped out at seqno 3");
    // The crash took the manifest too: nothing says what else the store
    // held, so the whole history is reconciled.
    assert_eq!(
        report.wal_replay_scope(),
        lsm_tree::WalReplayScope::FullHistory,
    );

    // W: everything through the last flush (seqno 5) was applied and
    // persisted before the crash; the WAL retained the full history (the
    // archive-retention deployment).
    reconcile_after_repair(&tree, &wal.records()?, &report, 5, None)?;

    assert_eq!(
        snapshot(&tree),
        reference,
        "repair + reconciled replay must reproduce the non-crashed state",
    );
    assert_eq!(
        counter_of(&tree),
        Some(5 + 7 + 11),
        "each merge operand folded exactly once across the lost and the \
         surviving SST",
    );
    Ok(())
}

/// Two lost SSTs with OVERLAPPING coverage must not double-process a record
/// in the overlap: the reconciliation coalesces overlapping ranges into one
/// zone, so a lost merge operand folds exactly once and a blind put replays
/// exactly once regardless of how many lost tables covered its key.
#[test]
fn reconciled_replay_coalesces_overlapping_loss_ranges() -> lsm_tree::Result<()> {
    let i64op = |n: i64| n.to_le_bytes().to_vec();
    let records = vec![
        WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"a1".to_vec(),
                value: b"v1".to_vec(),
            },
        },
        WalRecord {
            seqno: 2,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(5),
            },
        },
        // --- flush: SST [a1, counter], damaged below
        WalRecord {
            seqno: 3,
            op: WalOp::Insert {
                key: b"b1".to_vec(),
                value: b"v3".to_vec(),
            },
        },
        WalRecord {
            seqno: 4,
            op: WalOp::Insert {
                key: b"z9".to_vec(),
                value: b"v4".to_vec(),
            },
        },
        // --- flush: SST [b1, z9], damaged below — overlaps [a1, counter]
        WalRecord {
            seqno: 5,
            op: WalOp::Insert {
                key: b"m5".to_vec(),
                value: b"mv".to_vec(),
            },
        },
        // --- memtable only: covered by the tail replay
    ];

    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in &records {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal_path = crash_dir.path().join("wal.log");
    let mut wal = ReferenceWal::create(&wal_path).expect("create wal");
    {
        let tree = open_tree(crash_dir.path());
        for record in &records {
            wal.append(record).expect("wal append");
            apply(&tree, record)?;
            if record.seqno == 2 || record.seqno == 4 {
                tree.flush_active_memtable(0)?;
            }
        }
    }
    // Damage BOTH flushed SSTs' leading data blocks: their metadata still
    // parses, so both overlapping coverages are reported. The empty files the
    // folder keeps for tables to come are no SSTs.
    for entry in std::fs::read_dir(crash_dir.path().join("tables")).expect("read tables dir") {
        let entry = entry.expect("dir entry");
        if entry.file_name().to_string_lossy().parse::<u64>().is_err()
            || entry.metadata().expect("metadata").len() == 0
        {
            continue;
        }
        let path = entry.path();
        let mut bytes = std::fs::read(&path).expect("read sst");
        for b in bytes.get_mut(8..24).expect("sst larger than 24 bytes") {
            *b ^= 0xFF;
        }
        std::fs::write(&path, &bytes).expect("write corruption");
    }
    for entry in std::fs::read_dir(crash_dir.path()).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path()).expect("remove manifest file");
        }
    }

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert_eq!(
        report.lost_coverage.len(),
        2,
        "both overlapping coverages are reported: {report:?}",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 4, None)?;

    assert_eq!(
        snapshot(&tree),
        reference,
        "a record in the overlap of two lost ranges must be processed once",
    );
    assert_eq!(
        counter_of(&tree),
        Some(5),
        "the lost operand in the overlap folds exactly once",
    );
    Ok(())
}

/// The engine suppresses a record under a range tombstone only STRICTLY
/// below it (`kv_seqno < rt.seqno`): a record TIED with the tombstone's
/// caller-assigned seqno survives a read. The reconciliation's coverage test
/// must use the same strict comparison, or a lost record tied with a
/// surviving range tombstone is skipped and the repaired tree diverges from
/// the pre-loss one.
#[test]
fn reconciled_replay_keeps_records_tied_with_surviving_range_tombstones() -> lsm_tree::Result<()> {
    let records = vec![
        WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"a1".to_vec(),
                value: b"v1".to_vec(),
            },
        },
        WalRecord {
            seqno: 2,
            op: WalOp::Insert {
                key: b"x7".to_vec(),
                value: b"vx".to_vec(),
            },
        },
        // --- flush: SST [a1, x7], damaged below
        WalRecord {
            seqno: 2,
            op: WalOp::RemoveRange {
                start: b"x".to_vec(),
                end: b"y".to_vec(),
            },
        },
        WalRecord {
            seqno: 3,
            op: WalOp::Insert {
                key: b"z9".to_vec(),
                value: b"v3".to_vec(),
            },
        },
        // --- flush: the surviving SST carries the TIED range tombstone
        WalRecord {
            seqno: 4,
            op: WalOp::Insert {
                key: b"m1".to_vec(),
                value: b"mv".to_vec(),
            },
        },
        // --- memtable only: covered by the tail replay
    ];

    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in &records {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };
    assert!(
        reference.iter().any(|(k, _)| k == b"x7"),
        "the tied record survives a read of the healthy tree: {reference:?}",
    );

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal_path = crash_dir.path().join("wal.log");
    let mut wal = ReferenceWal::create(&wal_path).expect("create wal");
    {
        let tree = open_tree(crash_dir.path());
        let mut flushed_first = false;
        for record in &records {
            wal.append(record).expect("wal append");
            apply(&tree, record)?;
            if record.seqno == 2 && !flushed_first {
                // After the point inserts, BEFORE the tied range deletion.
                flushed_first = true;
                tree.flush_active_memtable(0)?;
            } else if record.seqno == 3 {
                tree.flush_active_memtable(0)?;
            }
        }
    }
    // Damage the FIRST SST's leading data block: metadata still parses, so
    // its coverage is reported; the tombstone-bearing SST survives.
    let sst = crash_dir.path().join("tables").join("0");
    let mut bytes = std::fs::read(&sst).expect("read sst");
    for b in bytes.get_mut(8..24).expect("sst larger than 24 bytes") {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes).expect("write corruption");
    for entry in std::fs::read_dir(crash_dir.path()).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path()).expect("remove manifest file");
        }
    }

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        !report.lost_coverage.is_empty(),
        "the excluded SST's coverage must be reported: {report:?}",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 3, None)?;

    assert_eq!(
        snapshot(&tree),
        reference,
        "a lost record tied with a surviving range tombstone must be replayed",
    );
    Ok(())
}

/// A surviving weak (single-delete) tombstone must NOT stand for older
/// records: unlike a value or a regular tombstone it does not incorporate the
/// key's older history — it annihilates exactly its matching put during
/// compaction and can then expose an older value. When that matching put sat
/// in a lost SST, skipping its replay leaves the weak delete to consume a
/// DIFFERENT (older) value than the source's pair — diverging both the
/// intermediate snapshots and the compacted end state.
#[test]
fn reconciled_replay_restores_the_put_a_surviving_weak_delete_pairs_with() -> lsm_tree::Result<()> {
    let records = vec![
        WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"w1".to_vec(),
                value: b"old".to_vec(),
            },
        },
        // --- flush: SST 0 (survives) holds the OLDER value
        WalRecord {
            seqno: 2,
            op: WalOp::Insert {
                key: b"w1".to_vec(),
                value: b"mid".to_vec(),
            },
        },
        // --- flush: SST 1 (damaged below) holds the put the weak delete pairs with
        WalRecord {
            seqno: 3,
            op: WalOp::RemoveWeak {
                key: b"w1".to_vec(),
            },
        },
        // --- flush: SST 2 (survives) holds the weak tombstone
    ];

    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in &records {
            apply(&tree, record)?;
        }
        assert_eq!(
            tree.get(b"w1", 3)?.as_deref(),
            Some(b"mid".as_slice()),
            "self-check: a snapshot below the weak delete reads the paired put",
        );
        snapshot(&tree)
    };

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal_path = crash_dir.path().join("wal.log");
    let mut wal = ReferenceWal::create(&wal_path).expect("create wal");
    {
        let tree = open_tree(crash_dir.path());
        for record in &records {
            wal.append(record).expect("wal append");
            apply(&tree, record)?;
            tree.flush_active_memtable(0)?;
        }
    }
    // Damage the SECOND SST's leading data block: metadata still parses, so
    // its coverage is reported; the weak-tombstone-bearing SST survives.
    let sst = crash_dir.path().join("tables").join("1");
    let mut bytes = std::fs::read(&sst).expect("read sst");
    for b in bytes.get_mut(8..24).expect("sst larger than 24 bytes") {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes).expect("write corruption");
    for entry in std::fs::read_dir(crash_dir.path()).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path()).expect("remove manifest file");
        }
    }

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        !report.lost_coverage.is_empty(),
        "the excluded SST's coverage must be reported: {report:?}",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 3, None)?;

    assert_eq!(
        tree.get(b"w1", 3)?.as_deref(),
        Some(b"mid".as_slice()),
        "the put the surviving weak delete pairs with must be replayed: \
         skipped, it would leave the older value to be consumed instead",
    );
    assert_eq!(
        snapshot(&tree),
        reference,
        "the reconciled tree mirrors the healthy tree's visible state",
    );
    Ok(())
}

/// A LOST weak (single-delete) tombstone must replay even when a NEWER
/// surviving point value stands for the key's older records: a weak delete is
/// not "incorporated" by a newer value — they coexist physically, and once
/// that newer value is itself annihilated by a later weak delete, the tree
/// exposes the put the lost weak tombstone had consumed at the source.
#[test]
fn reconciled_replay_restores_a_weak_delete_under_a_newer_survivor() -> lsm_tree::Result<()> {
    let records = vec![
        WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"w".to_vec(),
                value: b"old".to_vec(),
            },
        },
        // --- flush: SST 0 (survives) holds the put the LOST weak delete consumed
        WalRecord {
            seqno: 2,
            op: WalOp::RemoveWeak { key: b"w".to_vec() },
        },
        // --- flush: SST 1 (damaged below) holds the weak delete
        WalRecord {
            seqno: 3,
            op: WalOp::Insert {
                key: b"w".to_vec(),
                value: b"mid".to_vec(),
            },
        },
        // --- flush: SST 2 (survives) holds the newer value
        WalRecord {
            seqno: 4,
            op: WalOp::RemoveWeak { key: b"w".to_vec() },
        },
        // --- flush: SST 3 (survives) — annihilates the newer value later
    ];

    // Reference: the same workload on a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    {
        let tree = open_tree(reference_dir.path());
        for record in &records {
            apply(&tree, record)?;
            tree.flush_active_memtable(0)?;
        }
        assert_eq!(
            tree.get(b"w", 3)?,
            None,
            "self-check: below the newer value the weak delete hides the put",
        );
    }

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal_path = crash_dir.path().join("wal.log");
    let mut wal = ReferenceWal::create(&wal_path).expect("create wal");
    {
        let tree = open_tree(crash_dir.path());
        for record in &records {
            wal.append(record).expect("wal append");
            apply(&tree, record)?;
            tree.flush_active_memtable(0)?;
        }
    }
    // Damage the SECOND SST's leading data block: the weak delete is lost.
    let sst = crash_dir.path().join("tables").join("1");
    let mut bytes = std::fs::read(&sst).expect("read sst");
    for b in bytes.get_mut(8..24).expect("sst larger than 24 bytes") {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes).expect("write corruption");
    for entry in std::fs::read_dir(crash_dir.path()).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path()).expect("remove manifest file");
        }
    }

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        !report.lost_coverage.is_empty(),
        "the excluded SST's coverage must be reported: {report:?}",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 4, None)?;

    assert_eq!(
        tree.get(b"w", 3)?,
        None,
        "the lost weak delete must replay below the newer value: \
         without it a snapshot below that value exposes the put the source's \
         weak delete had consumed (and a later compaction makes that \
         permanent once the newer value is annihilated)",
    );
    Ok(())
}

/// A LOST put tied by caller-assigned seqno with a SURVIVING older put must
/// replay: equal-seqno point values are resolved by source recency, not by
/// seqno, so skipping the tied record leaves the repaired tree serving
/// whichever value the fallback table order picked. Replaying every tied WAL
/// record in WAL order converges the tie authoritatively — the memtable keeps
/// them all, a read finds the LAST one applied, and the memtable is the newest
/// source.
#[test]
fn reconciled_replay_restores_a_put_tied_with_a_surviving_older_put() -> lsm_tree::Result<()> {
    let records = vec![
        WalRecord {
            seqno: 7,
            op: WalOp::Insert {
                key: b"tie".to_vec(),
                value: b"old".to_vec(),
            },
        },
        // --- flush: SST 0 (survives) holds the OLDER tied put
        WalRecord {
            seqno: 7,
            op: WalOp::Insert {
                key: b"tie".to_vec(),
                value: b"new".to_vec(),
            },
        },
        // --- flush: SST 1 (damaged below) holds the NEWER tied put
    ];

    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in &records {
            apply(&tree, record)?;
        }
        assert_eq!(
            tree.get(b"tie", 8)?.as_deref(),
            Some(b"new".as_slice()),
            "self-check: the newer source wins the tie in the healthy tree",
        );
        snapshot(&tree)
    };

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal_path = crash_dir.path().join("wal.log");
    let mut wal = ReferenceWal::create(&wal_path).expect("create wal");
    {
        let tree = open_tree(crash_dir.path());
        for record in &records {
            wal.append(record).expect("wal append");
            apply(&tree, record)?;
            tree.flush_active_memtable(0)?;
        }
    }
    // Damage the SECOND SST's leading data block: metadata still parses, so
    // its coverage is reported; the older tied put's SST survives.
    let sst = crash_dir.path().join("tables").join("1");
    let mut bytes = std::fs::read(&sst).expect("read sst");
    for b in bytes.get_mut(8..24).expect("sst larger than 24 bytes") {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes).expect("write corruption");
    for entry in std::fs::read_dir(crash_dir.path()).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path()).expect("remove manifest file");
        }
    }

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        !report.lost_coverage.is_empty(),
        "the excluded SST's coverage must be reported: {report:?}",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 7, None)?;

    assert_eq!(
        tree.get(b"tie", 8)?.as_deref(),
        Some(b"new".as_slice()),
        "a lost put tied with a surviving put must replay — the tie resolves \
         by source recency, and the WAL's order is the authority",
    );
    assert_eq!(
        snapshot(&tree),
        reference,
        "the reconciled tree mirrors the healthy tree's visible state",
    );
    Ok(())
}

/// A merge chain FOLDED by compaction leaves no `MergeOperand` events: the
/// surviving SST holds a plain `Value` carrying the chain head's seqno. When
/// an unrelated lost table's coarse key range covers that key, the archived
/// operands are absent from the survivor multiset — the reconciliation must
/// still not reapply them on top of the already-folded value.
#[test]
fn reconciled_replay_skips_operands_folded_into_surviving_values() -> lsm_tree::Result<()> {
    let i64op = |n: i64| n.to_le_bytes().to_vec();
    // The floor is not known, so seqnos start at 1: a survivor at seqno 0 is
    // then always one the bottom level zeroed.
    let records = vec![
        WalRecord {
            seqno: 1,
            op: WalOp::Insert {
                key: b"counter".to_vec(),
                value: i64op(1),
            },
        },
        WalRecord {
            seqno: 2,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(5),
            },
        },
        WalRecord {
            seqno: 3,
            op: WalOp::Merge {
                key: b"counter".to_vec(),
                value: i64op(7),
            },
        },
        // --- flush + major compaction: the chain folds (and the bottommost
        //     pass zeroes the survivor's seqno)
        WalRecord {
            seqno: 4,
            op: WalOp::Insert {
                key: b"a1".to_vec(),
                value: b"v1".to_vec(),
            },
        },
        WalRecord {
            seqno: 5,
            op: WalOp::Insert {
                key: b"z5".to_vec(),
                value: b"v5".to_vec(),
            },
        },
        // --- flush: the [a1, z5] SST is the one the crash damages
        WalRecord {
            seqno: 6,
            op: WalOp::Insert {
                key: b"m9".to_vec(),
                value: b"mv".to_vec(),
            },
        },
        // --- memtable only: covered by the tail replay
    ];

    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in &records {
            apply(&tree, record)?;
        }
        snapshot(&tree)
    };

    // The crashed store: the counter chain folds via compaction, then the
    // unrelated [a1, z5] SST is flushed, damaged, and the manifest removed.
    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal_path = crash_dir.path().join("wal.log");
    let mut wal = ReferenceWal::create(&wal_path).expect("create wal");
    {
        let tree = open_tree(crash_dir.path());
        for record in &records {
            wal.append(record).expect("wal append");
            apply(&tree, record)?;
            if record.seqno == 3 {
                tree.flush_active_memtable(0)?;
                // GC watermark far above the chain: the operands fold, and
                // the bottommost pass zeroes the surviving value's seqno.
                tree.major_compact(u64::MAX, 1_000)?;
            }
            if record.seqno == 5 {
                tree.flush_active_memtable(0)?;
            }
        }
    }
    // The freshly flushed [a1, z5] SST has the HIGHEST table id (the
    // compaction output was allocated earlier). Corrupt its leading data
    // block: metadata still parses, so its coverage is reported. The empty
    // files the folder keeps for tables to come are no SSTs.
    let tables = crash_dir.path().join("tables");
    let damaged = std::fs::read_dir(&tables)
        .expect("read tables dir")
        .filter_map(|e| {
            let e = e.expect("dir entry");
            if e.metadata().expect("metadata").len() == 0 {
                return None;
            }
            e.file_name()
                .to_string_lossy()
                .parse::<u64>()
                .ok()
                .map(|id| (id, e.path()))
        })
        .max_by_key(|(id, _)| *id)
        .map(|(_, path)| path)
        .expect("a flushed SST");
    let mut bytes = std::fs::read(&damaged).expect("read sst");
    for b in bytes.get_mut(8..24).expect("sst larger than 24 bytes") {
        *b ^= 0xFF;
    }
    std::fs::write(&damaged, &bytes).expect("write corruption");
    for entry in std::fs::read_dir(crash_dir.path()).expect("read dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path()).expect("remove manifest file");
        }
    }

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        report
            .lost_coverage
            .iter()
            .any(|(_, lo, hi, _)| key_in_coverage(b"counter", lo, hi)),
        "the coarse lost range must cover the folded key for this scenario: {report:?}",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 5, None)?;

    assert_eq!(
        snapshot(&tree),
        reference,
        "operands folded into a surviving value must not be reapplied",
    );
    assert_eq!(
        counter_of(&tree),
        Some(1 + 5 + 7),
        "the folded chain counts each operand exactly once",
    );
    Ok(())
}

/// An UNSCOPABLE loss (`unknowable_losses`: the excluded SST's metadata never
/// parsed) reports no key range at all, so `FullHistory` cannot be served by
/// iterating `lost_coverage` — the reconciliation must scan and reconcile
/// retained records across the ENTIRE keyspace, merge presence checks
/// included, or the lost table's pre-watermark records are never replayed.
#[test]
fn reconciled_replay_covers_the_whole_keyspace_for_unknowable_losses() -> lsm_tree::Result<()> {
    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in repair_workload() {
            apply(&tree, &record)?;
        }
        snapshot(&tree)
    };

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal = crashed_store_with(crash_dir.path(), &repair_workload(), &[3, 5])?;
    // Deepen the damage: the whole first SST is garbage, so not even its
    // metadata parses — the loss is unscopable.
    std::fs::write(
        crash_dir.path().join("tables").join("0"),
        b"not a table at all",
    )
    .expect("overwrite sst");

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        report.lost_coverage.is_empty(),
        "an unparseable SST has no coverage to report: {report:?}",
    );
    // The unparseable SST, beside the manifest the store lost.
    assert_eq!(
        report.unknowable_losses,
        [
            crash_dir.path().join("tables").join("0"),
            crash_dir.path().join("manifest"),
        ],
        "the unparseable SST is an unscopable loss: {report:?}",
    );
    assert_eq!(
        report.wal_replay_scope(),
        lsm_tree::WalReplayScope::FullHistory,
        "no bound can scope the damage",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 5, None)?;

    assert_eq!(
        snapshot(&tree),
        reference,
        "the whole-keyspace reconciliation must recover the unscopable loss",
    );
    assert_eq!(
        counter_of(&tree),
        Some(5 + 7 + 11),
        "lost operands replayed, the surviving one subtracted — exactly once each",
    );
    Ok(())
}

/// Section 4 covers EVERY logged write kind: a range deletion in the lost SST
/// replays by span overlap with the lost coverage, and a batch replays per
/// entry with the same treatment its standalone form gets (merge entries
/// subtract the survivors). Skipping either resurrects the tombstoned key
/// and loses the batch's writes.
#[test]
fn reconciled_replay_covers_range_deletions_and_batches() -> lsm_tree::Result<()> {
    // Reference: the same workload applied to a healthy tree.
    let reference_dir = tempfile::tempdir().expect("tempdir");
    let reference = {
        let tree = open_tree(reference_dir.path());
        for record in range_and_batch_workload() {
            apply(&tree, &record)?;
        }
        snapshot(&tree)
    };

    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal = crashed_store_with(crash_dir.path(), &range_and_batch_workload(), &[4, 5])?;

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    assert!(
        !report.lost_coverage.is_empty(),
        "the excluded SST's coverage must be reported: {report:?}",
    );

    reconcile_after_repair(&tree, &wal.records()?, &report, 5, None)?;

    assert_eq!(
        snapshot(&tree),
        reference,
        "the reconciliation must replay the range deletion (no resurrected \
         d5) and the batch's entries (b1 present, counter complete)",
    );
    assert_eq!(
        counter_of(&tree),
        Some(5 + 7),
        "both lost merge operands — standalone and batched — folded once",
    );
    Ok(())
}

/// Contract guard: skipping the presence check — replaying every retained
/// lost-range merge operand up to `W` instead of subtracting the survivors —
/// double-folds the operand that SURVIVED the repair in the second SST. The
/// wrong recovery is detectably wrong, which is why section 4 demands the
/// `scan_since_seqno_in_range` multiset subtraction rather than any
/// seqno-window heuristic.
#[test]
fn blindly_replaying_lost_range_merges_double_counts() -> lsm_tree::Result<()> {
    let crash_dir = tempfile::tempdir().expect("tempdir");
    let wal = crashed_repairable_store(crash_dir.path())?;

    let (tree, repaired) = Config::new(
        crash_dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = repaired.expect("the damaged store opens only after a repair");
    let w = 5;

    // The WRONG reconciliation: the correct tail, then every retained record
    // whose key falls in a lost range replayed up to `W` — no survivor
    // subtraction. The +5 and +7 operands were genuinely lost (replaying them
    // is right), but the surviving +11 at seqno 5 is inside `key range × ≤ W`
    // and folds a second time.
    let records = wal.records().expect("wal records");
    for record in records.iter().filter(|r| r.seqno > w) {
        apply(&tree, record)?;
    }
    for (_, lo, hi, _) in &report.lost_coverage {
        for record in records.iter().filter(|r| r.seqno <= w) {
            let key = match &record.op {
                WalOp::Insert { key, .. }
                | WalOp::Remove { key }
                | WalOp::RemoveWeak { key }
                | WalOp::Merge { key, .. } => key,
                WalOp::RemoveRange { .. } | WalOp::Batch { .. } => continue,
            };
            if key_in_coverage(key, lo, hi) {
                apply(&tree, record)?;
            }
        }
    }

    assert_eq!(
        counter_of(&tree),
        Some(5 + 7 + 11 + 11),
        "without the survivor subtraction the surviving operand folds twice",
    );
    Ok(())
}

/// One step of the life of a store that loses a table (see [`LossyStore`]).
enum Step {
    /// Apply this write, which the caller has logged.
    Write(WalRecord),
    /// Flush at a GC watermark of 0, which collects nothing.
    Flush,
    /// Flush into a table the crash damages.
    FlushLost,
    /// The crash damages the table written last.
    LoseNewest,
    /// Flush at this GC watermark: the memtable's chains fold below it.
    FlushFolding(u64),
    /// Major compaction at this GC watermark: chains fold below it, and the
    /// bottom level zeroes the seqnos of what is left there.
    Compact(u64),
    /// As `Compact`, cutting a table after every block. Run over several
    /// tables it is split by key range, and a split compaction also drops the
    /// range tombstones it has applied in full.
    CompactSplit(u64),
    /// Moves the tables of level 0 to this level as they are.
    MoveTo(u8),
    /// Merges level 0 into level 1 at this GC watermark: chains whose base lies
    /// further down keep their operands, or are composed.
    CompactAboveTheBase(u64),
}

impl Step {
    fn run(&self, tree: &AnyTree) -> lsm_tree::Result<()> {
        match self {
            Self::Write(record) => apply(tree, record),
            Self::LoseNewest => Ok(()),
            Self::Flush | Self::FlushLost => tree.flush_active_memtable(0),
            Self::FlushFolding(watermark) => tree.flush_active_memtable(*watermark),
            Self::Compact(watermark) => tree.major_compact(u64::MAX, *watermark).map(|_| ()),
            Self::CompactSplit(watermark) => tree.major_compact(1, *watermark).map(|_| ()),
            Self::MoveTo(level) => tree
                .compact(Arc::new(lsm_tree::compaction::MoveDown(0, *level)), 0)
                .map(|_| ()),
            Self::CompactAboveTheBase(watermark) => tree
                .compact(Arc::new(lsm_tree::compaction::PullDown(0, 1)), *watermark)
                .map(|_| ()),
        }
    }
}

fn put(seqno: u64, key: &str, value: &str) -> Step {
    Step::Write(WalRecord {
        seqno,
        op: WalOp::Insert {
            key: key.into(),
            value: value.into(),
        },
    })
}

fn set_counter(seqno: u64, value: i64) -> Step {
    Step::Write(WalRecord {
        seqno,
        op: WalOp::Insert {
            key: b"counter".to_vec(),
            value: value.to_le_bytes().to_vec(),
        },
    })
}

fn add(seqno: u64, delta: i64) -> Step {
    Step::Write(WalRecord {
        seqno,
        op: WalOp::Merge {
            key: b"counter".to_vec(),
            value: delta.to_le_bytes().to_vec(),
        },
    })
}

fn remove_weak(seqno: u64, key: &str) -> Step {
    Step::Write(WalRecord {
        seqno,
        op: WalOp::RemoveWeak { key: key.into() },
    })
}

fn remove_range(seqno: u64, start: &str, end: &str) -> Step {
    Step::Write(WalRecord {
        seqno,
        op: WalOp::RemoveRange {
            start: start.into(),
            end: end.into(),
        },
    })
}

/// A store that lost one table, with what its caller kept: the log and the
/// retention floor.
struct LossyStore {
    dir: tempfile::TempDir,
    wal: ReferenceWal,
    /// The highest flushed seqno: every write of the steps is flushed.
    w: u64,
    /// The retention floor when the store went down.
    floor: u64,
    operator: Arc<dyn MergeOperator>,
    /// Whether the log holds every record since the store was created.
    log_is_whole: bool,
}

impl LossyStore {
    /// Trims the log, and notes whether that took a record from it.
    fn trim_through(&mut self, seqno: u64) -> lsm_tree::Result<()> {
        let logged = self.wal.records()?.len();
        self.wal.trim_through(seqno)?;
        self.log_is_whole &= self.wal.records()?.len() == logged;
        Ok(())
    }

    /// The floor covers everything the steps fold only while install seqnos
    /// lie above the writes, so the counter starts past them all.
    const FIRST_INSTALL_SEQNO: u64 = 1_000;

    fn config(folder: &Path) -> Config {
        Config::new(
            folder,
            SequenceNumberCounter::new(Self::FIRST_INSTALL_SEQNO),
            SequenceNumberCounter::default(),
        )
        .with_merge_operator(Some(Arc::new(CounterMerge)))
        .compaction_threads(4)
        .subcompaction_min_bytes(0)
    }

    /// The table written last: the highest id among the files that hold one
    /// (the folder keeps empty files for tables to come).
    fn newest_table(folder: &Path) -> lsm_tree::Result<std::path::PathBuf> {
        let mut newest = None;
        for entry in std::fs::read_dir(folder.join("tables"))? {
            let entry = entry?;
            // The tree removes what a compaction consumed in the background,
            // so a file listed here may be gone by now: not the newest one.
            match entry.metadata() {
                Ok(metadata) if metadata.len() == 0 => continue,
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            }
            if let Ok(id) = entry.file_name().to_string_lossy().parse::<u64>() {
                newest = newest.max(Some((id, entry.path())));
            }
        }
        let (_, path) = newest.expect("a step flushed a table");
        Ok(path)
    }

    fn new(steps: &[Step]) -> lsm_tree::Result<Self> {
        Self::new_filtered_by(steps, None)
    }

    /// As [`Self::new`], the compactions of the steps running under `filter`.
    fn new_filtered_by(steps: &[Step], filter: Option<Arc<dyn Factory>>) -> lsm_tree::Result<Self> {
        Self::new_under(steps, Arc::new(CounterMerge), filter)
    }

    /// As [`Self::new_filtered_by`], the store merging by `operator`.
    fn new_under(
        steps: &[Step],
        operator: Arc<dyn MergeOperator>,
        filter: Option<Arc<dyn Factory>>,
    ) -> lsm_tree::Result<Self> {
        let dir = tempfile::tempdir()?;
        let mut wal = ReferenceWal::create(dir.path().join("wal.log"))?;
        let mut w = 0u64;
        let mut lost = None;
        let floor = {
            let tree = Self::config(dir.path())
                .with_merge_operator(Some(operator.clone()))
                .with_compaction_filter_factory(filter)
                .open()?;
            for step in steps {
                if let Step::Write(record) = step {
                    wal.append(record)?;
                    w = w.max(record.seqno);
                }
                step.run(&tree)?;
                if matches!(step, Step::FlushLost | Step::LoseNewest) {
                    lost = Some(Self::newest_table(dir.path())?);
                }
            }
            tree.retention_floor()
        };

        let lost = lost.expect("a step loses a table");
        let mut bytes = std::fs::read(&lost)?;
        for byte in bytes.get_mut(8..24).expect("a table is longer") {
            *byte ^= 0xFF;
        }
        std::fs::write(&lost, bytes)?;
        Ok(Self {
            dir,
            wal,
            w,
            floor,
            operator,
            log_is_whole: true,
        })
    }

    /// Loses the manifest too, repairs the store and replays its log over the
    /// whole keyspace, the floor being known.
    fn recover(&self) -> lsm_tree::Result<AnyTree> {
        self.recover_with(Some(self.floor))
    }

    /// As [`Self::recover`], with this floor, `None` when not known.
    fn recover_with(&self, floor: Option<u64>) -> lsm_tree::Result<AnyTree> {
        self.recover_seeding(floor.map(|floor| floor.min(self.w)), floor)
    }

    /// As [`Self::recover_with`], the repair being given `seed` instead of
    /// the floor capped at the highest seqno written.
    fn recover_seeding(&self, seed: Option<u64>, floor: Option<u64>) -> lsm_tree::Result<AnyTree> {
        for entry in std::fs::read_dir(self.dir.path())? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name
                .strip_prefix('v')
                .is_some_and(|rest| rest.parse::<u64>().is_ok())
            {
                std::fs::remove_file(entry.path())?;
            }
        }
        self.repair_and_replay(seed, floor, lsm_tree::WalReplayScope::FullHistory)
    }

    /// Repairs the store beside its manifest, so the report scopes the loss,
    /// and replays its log for the lost range alone. The repair is given no
    /// floor: it takes the one the manifest records, which is the one to
    /// reconcile by.
    fn recover_beside_manifest(&self, lost_up_to: u64) -> lsm_tree::Result<AnyTree> {
        let tree = self.repair_and_replay(
            None,
            Some(self.floor),
            lsm_tree::WalReplayScope::LostUpTo(lost_up_to),
        )?;
        assert_eq!(
            tree.retention_floor(),
            self.floor,
            "the repair keeps the recorded floor",
        );
        Ok(tree)
    }

    fn repair_and_replay(
        &self,
        seed: Option<u64>,
        floor: Option<u64>,
        scope: lsm_tree::WalReplayScope,
    ) -> lsm_tree::Result<AnyTree> {
        let mut config =
            Self::config(self.dir.path()).with_merge_operator(Some(self.operator.clone()));
        if let Some(seed) = seed {
            config = config.repair_retention_floor(seed);
        }
        let report = config.repair()?;
        assert_eq!(
            report.lost_coverage.len(),
            1,
            "one table left out: {report:?}"
        );
        assert_eq!(report.wal_replay_scope(), scope, "{report:?}");
        let tree = config.open()?;
        reconcile_merging_by(
            self.operator.as_ref(),
            &tree,
            &self.wal.records()?,
            self.log_is_whole,
            &report,
            self.w,
            floor,
        )?;
        Ok(tree)
    }
}

/// The seqnos the surviving values of `key` have in the store before any
/// replay, for the premise of a test on what a compaction left there.
fn value_seqnos(steps: &[Step], key: &[u8]) -> lsm_tree::Result<Vec<u64>> {
    let dir = tempfile::tempdir()?;
    let tree = LossyStore::config(dir.path()).open()?;
    for step in steps {
        step.run(&tree)?;
    }
    let AnyTree::Standard(tree) = &tree else {
        panic!("a standard tree");
    };
    Ok(tree
        .scan_since_seqno_in_range::<&[u8], _>(0, key..=key)?
        .filter_map(|event| match event {
            lsm_tree::ScanSinceEvent::Insert { seqno, .. } => Some(seqno),
            _ => None,
        })
        .collect())
}

/// The value of `key` a read at snapshot `at` returns, as text.
fn text_at(tree: &AnyTree, key: &str, at: u64) -> lsm_tree::Result<Option<String>> {
    Ok(tree
        .get(key, at)?
        .map(|value| String::from_utf8_lossy(&value).into_owned()))
}

/// The value of the counter a read at snapshot `at` returns.
fn counter_at(tree: &AnyTree, at: u64) -> lsm_tree::Result<Option<i64>> {
    Ok(tree
        .get("counter", at)?
        .map(|value| i64::from_le_bytes(value[..].try_into().expect("8 bytes"))))
}

/// Replaces the value of every key starting with `secret`.
struct Redact;

impl CompactionFilter for Redact {
    fn filter_item(
        &mut self,
        item: ItemAccessor<'_>,
        _ctx: &FilterContext,
    ) -> lsm_tree::Result<Verdict> {
        // Its own output is kept: a replacement is a change, equal or not.
        Ok(
            if item.key().starts_with(b"secret") && *item.value()? != *b"redacted" {
                Verdict::ReplaceValue(b"redacted".into())
            } else {
                Verdict::Keep
            },
        )
    }
}

struct RedactFactory;

impl Factory for RedactFactory {
    fn name(&self) -> &str {
        "redact"
    }

    fn make_filter(&self, _ctx: &FilterContext) -> Box<dyn CompactionFilter> {
        Box::new(Redact)
    }
}

/// The log holds what was written, not what a filter made of it: a put is
/// replayed over its own rewritten survivor, and only a compaction with the
/// filter gives the verdict back. It has to run before readers are let in, or
/// they read the bytes the filter took out.
#[test]
fn reconciled_replay_over_a_filtered_survivor_needs_the_filter_again() -> lsm_tree::Result<()> {
    let store = LossyStore::new_filtered_by(
        &[
            put(5, "secret", "written"),
            Step::Flush,
            Step::Compact(0),
            put(6, "a", "1"),
            put(7, "z", "1"),
            Step::FlushLost,
        ],
        Some(Arc::new(RedactFactory)),
    )?;
    assert!(
        store.floor > store.w,
        "premise: the filter raised the floor over the log"
    );

    {
        let tree = store.recover_beside_manifest(store.floor)?;
        assert_eq!(
            text_at(&tree, "secret", MAX_SEQNO)?.as_deref(),
            Some("written"),
            "the replayed put is the newest of its seqno",
        );
    }

    let tree = LossyStore::config(store.dir.path())
        .with_compaction_filter_factory(Some(Arc::new(RedactFactory)))
        .open()?;
    let before = table_ids(&tree)?;
    tree.major_compact(u64::MAX, 0)?;
    assert!(before.is_disjoint(&table_ids(&tree)?), "every table is new");
    assert_eq!(
        text_at(&tree, "secret", MAX_SEQNO)?.as_deref(),
        Some("redacted"),
        "the filter is asked again, though every table was in the last level",
    );
    for key in ["a", "z"] {
        assert_eq!(
            text_at(&tree, key, MAX_SEQNO)?.as_deref(),
            Some("1"),
            "the lost {key} is replayed",
        );
    }

    // The pass raised the floor over the log, so the highest seqno written is
    // no watermark to publish: one above the floor is the least that is served.
    let floor = tree.retention_floor();
    assert!(floor > store.w, "the pass raised the floor over the log");
    for refused in [store.w + 1, floor] {
        assert!(
            matches!(
                tree.get("secret", refused),
                Err(lsm_tree::Error::SnapshotBelowRetention { .. })
            ),
            "a watermark of {refused} is refused",
        );
    }
    assert_eq!(
        text_at(&tree, "secret", floor + 1)?.as_deref(),
        Some("redacted")
    );
    for key in ["a", "z"] {
        assert_eq!(text_at(&tree, key, floor + 1)?.as_deref(), Some("1"));
    }

    // A caller that died before it noted the pass runs it again after the
    // restart, its counter past the floor. The filter keeps what it wrote, so
    // the watermark published above the floor holds.
    drop(tree);
    let tree = Config::new(
        store.dir.path(),
        SequenceNumberCounter::new(floor + 1),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(CounterMerge)))
    .with_compaction_filter_factory(Some(Arc::new(RedactFactory)))
    .open()?;
    let before = table_ids(&tree)?;
    tree.major_compact(u64::MAX, 0)?;
    assert!(before.is_disjoint(&table_ids(&tree)?), "every table is new");
    assert_eq!(tree.retention_floor(), floor, "nothing was changed");
    assert_eq!(
        text_at(&tree, "secret", floor + 1)?.as_deref(),
        Some("redacted")
    );
    drop(tree);

    // The report is acknowledged only after the pass, so a caller that died
    // before that gets it again and runs everything once more, the replay under
    // the floor the pass has raised.
    let config = LossyStore::config(store.dir.path());
    let (tree, report) = config.open_or_repair(lsm_tree::RepairPolicy::default())?;
    let report = report.expect("still owed");
    let raised = tree.retention_floor();
    reconcile_after_repair(&tree, &store.wal.records()?, &report, store.w, Some(raised))?;
    drop(tree);
    let tree = LossyStore::config(store.dir.path())
        .with_compaction_filter_factory(Some(Arc::new(RedactFactory)))
        .open()?;
    tree.major_compact(u64::MAX, 0)?;
    assert!(tree.acknowledge_repair_report(report.id)?);
    for (key, value) in [("secret", "redacted"), ("a", "1"), ("z", "1")] {
        assert_eq!(text_at(&tree, key, MAX_SEQNO)?.as_deref(), Some(value));
    }
    Ok(())
}

/// The ids of every table the tree holds.
fn table_ids(tree: &AnyTree) -> lsm_tree::Result<std::collections::BTreeSet<u64>> {
    Ok(tree
        .level_segment_stats()?
        .iter()
        .flat_map(|level| &level.segments)
        .map(|segment| segment.table_id)
        .collect())
}

/// The pass with the filter answers `Ok` when it had no room to run. The last
/// level says nothing then, as every table is in it from before; the ids of
/// the tables do. Guards against readers let in on bytes the filter never saw.
#[test]
fn a_filter_pass_is_not_done_while_a_table_from_before_it_is_left() -> lsm_tree::Result<()> {
    let mem = MemFs::with_capacity(u64::MAX);
    let dir = tempfile::tempdir()?;
    let config = || LossyStore::config(dir.path()).with_shared_fs(Arc::new(mem.clone()));
    {
        let tree = config().open()?;
        for step in [
            put(1, "secret", "written"),
            Step::Flush,
            put(2, "z", "1"),
            Step::Flush,
            Step::Compact(0),
        ] {
            step.run(&tree)?;
        }
    }

    let tree = config()
        .with_compaction_filter_factory(Some(Arc::new(RedactFactory)))
        .open()?;
    let before = table_ids(&tree)?;
    mem.set_capacity(tree.storage_stats()?.used_bytes + 1);
    let AnyTree::Standard(standard) = &tree else {
        panic!("a standard tree");
    };
    standard.update_runtime_config(|c| c.storage_admission_check = true)?;
    tree.major_compact(u64::MAX, 0)?;
    assert!(is_merged_whole(&tree), "the last level holds every table");
    assert_eq!(table_ids(&tree)?, before, "none was rewritten");
    assert_eq!(
        text_at(&tree, "secret", MAX_SEQNO)?.as_deref(),
        Some("written"),
    );

    mem.set_capacity(u64::MAX);
    tree.major_compact(u64::MAX, 0)?;
    assert!(before.is_disjoint(&table_ids(&tree)?), "every table is new");
    assert_eq!(
        text_at(&tree, "secret", MAX_SEQNO)?.as_deref(),
        Some("redacted"),
    );
    Ok(())
}

/// Nothing was folded, so the newer value that survived does not stand for the
/// lost older one: a snapshot between the two reads the older one, and it is
/// above the floor, so it is served.
#[test]
fn reconciled_replay_with_a_known_floor_restores_a_lost_record_below_a_newer_survivor()
-> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "old"),
        Step::FlushLost,
        put(5, "k", "new"),
        Step::Flush,
    ])?;
    assert_eq!(store.floor, 0, "premise: nothing was folded");

    let tree = store.recover()?;
    assert_eq!(text_at(&tree, "k", 3)?.as_deref(), Some("old"));
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?.as_deref(), Some("new"));
    Ok(())
}

/// The value of `k` was zeroed before its next version was written and lost.
/// Collecting another key then raised the floor above that version, which
/// makes it neither folded nor superseded: it is the key's newest value.
#[test]
fn reconciled_replay_restores_a_record_newer_than_a_zeroed_survivor() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "zeroed"),
        Step::Flush,
        Step::Compact(3),
        put(5, "k", "newest"),
        Step::FlushLost,
        put(6, "other", "a"),
        put(7, "other", "b"),
        Step::FlushFolding(9),
    ])?;
    assert_eq!(
        store.floor, 8,
        "premise: the floor rose past the lost record"
    );

    let tree = store.recover()?;
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?.as_deref(), Some("newest"));
    Ok(())
}

/// The floor covers the lost record but not the survivor: a snapshot between
/// the two is served, and it reads the lost value.
#[test]
fn reconciled_replay_restores_a_record_below_the_floor_when_its_survivor_is_above()
-> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(3, "k", "old"),
        Step::FlushLost,
        put(4, "other", "a"),
        put(5, "other", "b"),
        Step::FlushFolding(7),
        put(10, "k", "new"),
        Step::Flush,
    ])?;
    assert_eq!(store.floor, 6, "premise: between the lost and the survivor");

    let tree = store.recover()?;
    assert_eq!(text_at(&tree, "k", 8)?.as_deref(), Some("old"));
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?.as_deref(), Some("new"));
    Ok(())
}

/// A surviving range tombstone above the floor hides the lost record only from
/// the snapshots above the tombstone.
#[test]
fn reconciled_replay_restores_a_record_under_a_range_tombstone_above_the_floor()
-> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "deleted later"),
        Step::FlushLost,
        put(2, "other", "a"),
        put(3, "other", "b"),
        Step::FlushFolding(4),
        remove_range(6, "j", "l"),
        put(7, "z", "z"),
        Step::Flush,
    ])?;
    assert_eq!(store.floor, 3, "premise: below the range tombstone");

    let tree = store.recover()?;
    assert_eq!(text_at(&tree, "k", 5)?.as_deref(), Some("deleted later"));
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
    Ok(())
}

/// A lost range tombstone above the floor comes back at its own seqno: the
/// surviving value is hidden from the snapshots above the tombstone, and still
/// read by those below it.
#[test]
fn reconciled_replay_restores_a_lost_range_tombstone_above_the_floor() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(2, "k", "deleted later"),
        put(3, "other", "a"),
        put(4, "other", "b"),
        Step::FlushFolding(5),
        remove_range(7, "j", "l"),
        put(8, "z", "z"),
        Step::FlushLost,
    ])?;
    assert_eq!(store.floor, 4, "premise: below the range tombstone");

    let tree = store.recover()?;
    assert_eq!(text_at(&tree, "k", 7)?.as_deref(), Some("deleted later"));
    assert_eq!(text_at(&tree, "k", 8)?, None);
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
    Ok(())
}

/// A deployment that collects everything records a floor far above its seqnos.
/// Handed to the repair as it is, it refuses the latest state; capped at the
/// highest seqno the deployment wrote, it refuses only what was collected. The
/// replay decides by the recorded value either way.
#[test]
fn repair_with_a_recorded_floor_above_the_seqnos_serves_the_latest_state_once_capped()
-> lsm_tree::Result<()> {
    let collect_all = MAX_SEQNO;
    let recorded = collect_all - 1;
    let steps = || {
        [
            set_counter(1, 1),
            add(2, 5),
            Step::Flush,
            Step::Compact(collect_all),
            add(3, 7),
            Step::FlushLost,
        ]
    };

    let store = LossyStore::new(&steps())?;
    let latest = store.w + 1;
    let tree = store.recover_seeding(Some(recorded), Some(recorded))?;
    assert!(
        matches!(
            tree.get("counter", latest),
            Err(lsm_tree::Error::SnapshotBelowRetention { .. })
        ),
        "the recorded value refuses the latest state",
    );

    let store = LossyStore::new(&steps())?;
    let tree = store.recover_with(Some(recorded))?;
    assert_eq!(counter_at(&tree, latest)?, Some(1 + 5 + 7));
    assert!(
        matches!(
            tree.get("counter", store.w),
            Err(lsm_tree::Error::SnapshotBelowRetention { .. })
        ),
        "a collected snapshot stays refused",
    );
    Ok(())
}

/// A chain folded at or below the floor whose value kept the seqno of the
/// chain's head: its operands are in the value, the one above it was lost.
#[test]
fn reconciled_replay_counts_a_chain_folded_at_its_head_seqno_once() -> lsm_tree::Result<()> {
    // The range tombstone covers the key, so the fold may not zero the value.
    let folded = || {
        vec![
            remove_range(1, "c", "d"),
            set_counter(2, 1),
            add(3, 5),
            add(4, 7),
            Step::FlushFolding(6),
        ]
    };
    assert_eq!(
        value_seqnos(&folded(), b"counter")?,
        [4],
        "premise: folded into one value at the head's seqno",
    );

    let mut steps = folded();
    steps.extend([add(8, 11), Step::FlushLost]);
    let store = LossyStore::new(&steps)?;
    assert_eq!(store.floor, 5, "premise: the floor covers the whole chain");

    let tree = store.recover()?;
    assert_eq!(counter_at(&tree, 7)?, Some(1 + 5 + 7));
    assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5 + 7 + 11));
    Ok(())
}

/// The steps of a chain folded into a value the bottom level zeroed, with one
/// more operand above the floor in the table that is lost.
fn zeroed_chain_steps() -> lsm_tree::Result<Vec<Step>> {
    let folded = || {
        vec![
            set_counter(1, 1),
            add(2, 5),
            add(3, 7),
            Step::Flush,
            Step::Compact(5),
        ]
    };
    assert_eq!(
        value_seqnos(&folded(), b"counter")?,
        [0],
        "premise: folded into one zeroed value",
    );
    let mut steps = folded();
    steps.extend([add(8, 11), Step::FlushLost]);
    Ok(steps)
}

/// A chain folded into a zeroed value, the log still holding its first put:
/// the chain is replayed whole and hides the zeroed value.
#[test]
fn reconciled_replay_counts_a_zeroed_chain_with_its_put_logged_once() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&zeroed_chain_steps()?)?;
    assert_eq!(store.floor, 4, "premise: the floor covers the folded chain");

    let tree = store.recover()?;
    assert_eq!(counter_at(&tree, 7)?, Some(1 + 5 + 7));
    assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5 + 7 + 11));
    Ok(())
}

/// The same chain with its put trimmed from the log: the zeroed value stands
/// for the operands up to the floor, and not for the one above it.
#[test]
fn reconciled_replay_counts_a_zeroed_chain_with_its_put_trimmed_once() -> lsm_tree::Result<()> {
    let mut store = LossyStore::new(&zeroed_chain_steps()?)?;
    store.trim_through(1)?;

    let tree = store.recover()?;
    assert_eq!(counter_at(&tree, 7)?, Some(1 + 5 + 7));
    assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5 + 7 + 11));
    Ok(())
}

/// A value zeroed below the floor does not stand for a record lost above it.
#[test]
fn reconciled_replay_restores_a_record_above_the_floor_beside_a_zeroed_survivor()
-> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "zeroed"),
        Step::Flush,
        Step::Compact(3),
        put(5, "k", "new"),
        Step::FlushLost,
    ])?;
    assert_eq!(store.floor, 2, "premise: below the lost record");

    let tree = store.recover()?;
    assert_eq!(text_at(&tree, "k", 4)?.as_deref(), Some("zeroed"));
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?.as_deref(), Some("new"));
    Ok(())
}

/// With a floor known to be 0 nothing was zeroed, so seqno 0 is a genuine
/// write, on the lost side and on the surviving one alike.
#[test]
fn reconciled_replay_with_a_floor_known_to_be_zero_replays_every_lost_record()
-> lsm_tree::Result<()> {
    let lost_first = LossyStore::new(&[
        put(0, "k", "first"),
        put(1, "k", "second"),
        Step::FlushLost,
        put(4, "k", "new"),
        Step::Flush,
    ])?;
    assert_eq!(lost_first.floor, 0, "premise: nothing was folded");
    let tree = lost_first.recover()?;
    assert_eq!(text_at(&tree, "k", 1)?.as_deref(), Some("first"));
    assert_eq!(text_at(&tree, "k", 3)?.as_deref(), Some("second"));
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?.as_deref(), Some("new"));

    let mut lost_operand =
        LossyStore::new(&[set_counter(0, 1), Step::Flush, add(2, 5), Step::FlushLost])?;
    // Without the put in the log, a zeroed value would stand for the operand.
    lost_operand.trim_through(0)?;
    let tree = lost_operand.recover()?;
    assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5));
    Ok(())
}

/// Without a known floor every survivor may stand for older records: the
/// latest state comes back and a folded operand counts once.
#[test]
fn reconciled_replay_without_a_known_floor_restores_the_latest_state() -> lsm_tree::Result<()> {
    // The whole log, then one that lost the put the chain folded onto.
    for trimmed_through in [0, 1] {
        let mut store = LossyStore::new(&[
            set_counter(1, 1),
            add(2, 5),
            add(3, 7),
            put(4, "k", "old"),
            Step::Flush,
            Step::Compact(6),
            put(7, "k", "lost"),
            put(8, "only lost", "x"),
            Step::FlushLost,
            put(9, "k", "new"),
            Step::Flush,
        ])?;
        store.trim_through(trimmed_through)?;

        let tree = store.recover_with(None)?;
        assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5 + 7));
        assert_eq!(text_at(&tree, "k", MAX_SEQNO)?.as_deref(), Some("new"));
        assert_eq!(
            text_at(&tree, "only lost", MAX_SEQNO)?.as_deref(),
            Some("x")
        );
    }
    Ok(())
}

/// Weakly deletes `k`, which was written once, and collects the delete first in
/// the memtable, then in the whole tree: it must never read as present again.
fn assert_weak_delete_holds(tree: &AnyTree) -> lsm_tree::Result<()> {
    assert_eq!(text_at(tree, "k", MAX_SEQNO)?.as_deref(), Some("once"));
    tree.remove_weak("k", 20);
    assert_eq!(text_at(tree, "k", MAX_SEQNO)?, None);
    tree.flush_active_memtable(30)?;
    assert_eq!(text_at(tree, "k", MAX_SEQNO)?, None);
    tree.major_compact(u64::MAX, 30)?;
    assert_eq!(text_at(tree, "k", MAX_SEQNO)?, None);
    Ok(())
}

/// The zeroed value of a key and its replayed put are one write: a weak delete
/// that takes the put must not bring the zeroed copy back.
#[test]
fn weak_delete_after_replay_keeps_a_zeroed_survivor_deleted() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "once"),
        Step::Flush,
        Step::Compact(3),
        put(5, "other", "lost"),
        Step::FlushLost,
    ])?;
    assert_weak_delete_holds(&store.recover()?)
}

/// The same for a put that survived at its own seqno.
#[test]
fn weak_delete_after_replay_keeps_a_survivor_of_the_same_seqno_deleted() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "once"),
        Step::Flush,
        put(5, "other", "lost"),
        Step::FlushLost,
    ])?;
    assert_eq!(store.floor, 0, "premise: nothing was folded");
    assert_weak_delete_holds(&store.recover()?)
}

/// The put survived zeroed and its weak delete was lost: replayed, the delete
/// has to take the survivor with it, not a second copy of the put alone.
#[test]
fn reconciled_replay_pairs_a_lost_weak_delete_with_a_zeroed_put() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "once"),
        Step::Flush,
        Step::Compact(3),
        remove_weak(5, "k"),
        Step::FlushLost,
        put(6, "other", "a"),
        put(7, "other", "b"),
        Step::FlushFolding(9),
    ])?;
    assert_eq!(store.floor, 8, "premise: the floor covers the weak delete");
    let tree = store.recover()?;
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
    tree.flush_active_memtable(30)?;
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
    tree.major_compact(u64::MAX, 30)?;
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
    Ok(())
}

/// A weak delete ends the history of its key for the operands after it, so a
/// logged one decides beside a zeroed value as any delete does. Replayed, it
/// hides that value: an operand left out as folded into it would be gone. The
/// operand is lost in one case, and folded into the zeroed value in the other.
#[test]
fn reconciled_replay_counts_an_operand_after_a_logged_weak_delete_once() -> lsm_tree::Result<()> {
    let lost = vec![
        set_counter(1, 1),
        Step::Flush,
        Step::Compact(3),
        remove_weak(5, "counter"),
        add(6, 7),
        Step::FlushLost,
        put(7, "other", "a"),
        put(8, "other", "b"),
        Step::FlushFolding(10),
    ];
    let folded = vec![
        set_counter(1, 1),
        remove_weak(5, "counter"),
        add(6, 7),
        Step::Flush,
        Step::Compact(10),
        put(11, "other", "lost"),
        Step::FlushLost,
    ];
    for (case, steps) in [("lost", lost), ("folded", folded)] {
        let mut store = LossyStore::new(&steps)?;
        assert_eq!(store.floor, 9, "premise: the floor covers both, {case}");
        // The put the zeroed value may stand for is no longer logged.
        store.trim_through(1)?;

        let tree = store.recover()?;
        assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(7), "{case}");
        tree.major_compact(u64::MAX, 30)?;
        assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(7), "collected, {case}");
    }
    Ok(())
}

/// Under an operator that composes, a compaction that does not see the base of
/// a chain folds its operands into one, and its bytes do not tell which it took
/// in. The value the log gives the key replaces it. Guards against those being
/// added again beside it, and against a lost operand from below them being left
/// out as one of them while the log reaches back to the base.
#[test]
fn reconciled_replay_counts_operands_composed_into_one_once() -> lsm_tree::Result<()> {
    let counter = b"counter".as_slice();
    let composed = |steps: &[Step]| -> lsm_tree::Result<Vec<(u64, i64)>> {
        let dir = tempfile::tempdir()?;
        let tree = LossyStore::config(dir.path())
            .with_merge_operator(Some(Arc::new(ComposingCounterMerge)))
            .open()?;
        for step in steps {
            step.run(&tree)?;
        }
        let bounds = (
            std::ops::Bound::Included(counter),
            std::ops::Bound::Included(counter),
        );
        Ok(events_since(&tree, 0, bounds)?
            .into_iter()
            .filter_map(|event| match event {
                lsm_tree::ScanSinceEvent::MergeOperand { operand, seqno, .. } => Some((
                    seqno,
                    i64::from_le_bytes(operand.as_ref().try_into().expect("a counter")),
                )),
                _ => None,
            })
            .collect())
    };
    let whole = || {
        vec![
            set_counter(1, 1),
            Step::Flush,
            Step::MoveTo(6),
            add(2, 5),
            Step::Flush,
            add(3, 7),
            Step::Flush,
            Step::CompactAboveTheBase(5),
            put(6, "other", "lost"),
            Step::FlushLost,
        ]
    };
    let beside_a_lost_one = || {
        vec![
            set_counter(1, 1),
            Step::Flush,
            Step::MoveTo(6),
            add(2, 5),
            Step::FlushLost,
            Step::MoveTo(5),
            add(3, 7),
            Step::Flush,
            add(4, 9),
            Step::Flush,
            Step::CompactAboveTheBase(6),
        ]
    };
    // The operator refuses the last two of the chain, whose sum overflows, and
    // not the whole of it.
    let refused_in_part = || {
        vec![
            set_counter(1, -10),
            Step::Flush,
            Step::MoveTo(6),
            add(2, -1),
            Step::Flush,
            add(3, i64::MAX),
            Step::Flush,
            add(4, 1),
            Step::Flush,
            Step::CompactAboveTheBase(6),
            put(7, "other", "lost"),
            Step::FlushLost,
        ]
    };
    // Composed in two steps, the last two first. The operator refuses the same
    // operands in one, so no fold of logged ones gives the bytes that survived.
    let regrouped = || {
        vec![
            set_counter(1, -10),
            Step::Flush,
            Step::MoveTo(6),
            add(2, 5),
            Step::FlushLost,
            Step::MoveTo(5),
            add(4, 1),
            Step::Flush,
            add(5, -1),
            Step::Flush,
            Step::CompactAboveTheBase(6),
            // A concurrent writer applies its lower seqno late.
            add(3, i64::MAX),
            Step::Flush,
            Step::CompactAboveTheBase(6),
        ]
    };
    // The first two cancel out, so the bytes are those of the last as logged.
    let offsetting = || {
        vec![
            set_counter(1, 1),
            Step::Flush,
            Step::MoveTo(6),
            add(2, 5),
            Step::Flush,
            add(3, -5),
            Step::Flush,
            add(4, 7),
            Step::Flush,
            Step::CompactAboveTheBase(6),
            put(7, "other", "lost"),
            Step::FlushLost,
        ]
    };
    // Merged into and never put: the log is whole, and there is no base in it.
    let never_put = || {
        vec![
            add(1, 5),
            Step::FlushLost,
            Step::MoveTo(5),
            add(2, 7),
            Step::Flush,
            add(3, 9),
            Step::Flush,
            Step::CompactAboveTheBase(6),
        ]
    };
    // Seqno 0 is one as any other: the first seqno does not tell a whole log
    // from a trimmed one.
    let never_put_from_zero = || {
        vec![
            add(0, 5),
            Step::FlushLost,
            Step::MoveTo(5),
            add(1, 7),
            Step::Flush,
            add(2, 9),
            Step::Flush,
            Step::CompactAboveTheBase(4),
        ]
    };
    let put_at_zero = || {
        vec![
            set_counter(0, 100),
            Step::Flush,
            Step::MoveTo(6),
            add(1, 5),
            Step::FlushLost,
            Step::MoveTo(5),
            add(2, 7),
            Step::Flush,
            add(3, 9),
            Step::Flush,
            Step::CompactAboveTheBase(5),
        ]
    };
    for (steps, expected) in [
        (never_put_from_zero(), [(0, 5), (2, 16)]),
        (put_at_zero(), [(1, 5), (3, 16)]),
    ] {
        let mut parts = composed(&steps)?;
        parts.sort_unstable();
        assert_eq!(parts, expected, "premise");
    }
    let mut parts = composed(&regrouped())?;
    parts.sort_unstable();
    assert_eq!(parts, [(2, 5), (5, i64::MAX)], "premise");
    assert_eq!(composed(&offsetting())?, [(4, 7)], "premise");
    let mut parts = composed(&never_put())?;
    parts.sort_unstable();
    assert_eq!(parts, [(1, 5), (3, 16)], "premise");
    assert_eq!(composed(&refused_in_part())?, [(4, i64::MAX)], "premise");
    assert_eq!(composed(&whole())?, [(3, 12)], "premise: composed");
    let mut both = composed(&beside_a_lost_one())?;
    both.sort_unstable();
    assert_eq!(both, [(2, 5), (4, 16)], "premise: the lost one was not");

    let mut wrong = Vec::new();
    for (case, steps, trimmed_through, value) in [
        ("whole", whole(), None, 1 + 5 + 7),
        // The log no longer holds all it took in.
        ("whole", whole(), Some(2), 1 + 5 + 7),
        (
            "beside a lost one",
            beside_a_lost_one(),
            None,
            1 + 5 + 7 + 9,
        ),
        // Without the base in the log the lost one looks like one taken in, and
        // is not added: it stays lost, and nothing is counted twice.
        ("beside a lost one", beside_a_lost_one(), Some(1), 1 + 7 + 9),
        ("refused in part", refused_in_part(), None, i64::MAX - 10),
        ("regrouped", regrouped(), None, i64::MAX - 5),
        ("offsetting", offsetting(), None, 1 + 7),
        ("offsetting", offsetting(), Some(2), 1 + 7),
        ("never put", never_put(), None, 5 + 7 + 9),
        ("never put, from 0", never_put_from_zero(), None, 5 + 7 + 9),
        ("put at 0", put_at_zero(), None, 100 + 5 + 7 + 9),
        ("put at 0", put_at_zero(), Some(0), 100 + 7 + 9),
    ] {
        for is_floor_known in [true, false] {
            // The recovery changes the store, so each has one of its own.
            let mut store = LossyStore::new_under(&steps, Arc::new(ComposingCounterMerge), None)?;
            if let Some(through) = trimmed_through {
                store.trim_through(through)?;
            }
            let floor = is_floor_known.then_some(store.floor);
            let tree = store.recover_with(floor)?;
            let read = counter_at(&tree, MAX_SEQNO)?;
            if read != Some(value) {
                wrong.push((case, trimmed_through, floor, read, value));
            }
        }
    }
    assert_eq!(wrong, [], "case, trimmed through, floor, read, expected");
    Ok(())
}

/// A delete with the seqno of the newest composed operand, logged after it, ends
/// the history of the key, and it is the record that was lost. Guards against
/// the key coming back with what the operator makes of no operands at all.
#[test]
fn reconciled_replay_deletes_a_key_whose_logged_history_ends_in_a_delete() -> lsm_tree::Result<()> {
    let remove = || {
        Step::Write(WalRecord {
            seqno: 3,
            op: WalOp::Remove {
                key: b"counter".to_vec(),
            },
        })
    };
    let ending_in = |last: Step| {
        vec![
            set_counter(1, 1),
            Step::Flush,
            Step::MoveTo(6),
            add(2, 5),
            Step::Flush,
            add(3, 7),
            Step::Flush,
            Step::CompactAboveTheBase(5),
            last,
            Step::FlushLost,
        ]
    };
    let mut wrong = Vec::new();
    for (case, last, value) in [
        ("a delete", remove as fn() -> Step, None),
        ("a weak delete", || remove_weak(3, "counter"), None),
        // As new as the operand, a range deletion does not hide it, and a put
        // is the value by itself.
        ("a range deletion", || remove_range(3, "c", "d"), Some(7)),
        ("a put", || set_counter(3, 100), Some(100)),
    ] {
        for trimmed_through in [None, Some(1)] {
            for is_floor_known in [true, false] {
                let steps = ending_in(last());
                let mut store =
                    LossyStore::new_under(&steps, Arc::new(ComposingCounterMerge), None)?;
                assert_eq!(store.floor, 4, "premise: the operands were composed");
                if let Some(through) = trimmed_through {
                    store.trim_through(through)?;
                }
                let tree = store.recover_with(is_floor_known.then_some(store.floor))?;
                let read = counter_at(&tree, MAX_SEQNO)?;
                if read != value {
                    wrong.push((case, trimmed_through, is_floor_known, read, value));
                }
            }
        }
    }
    assert_eq!(wrong, [], "case, trimmed, floor known, read, expected");
    Ok(())
}

/// A floor known to be 0 says that nothing was folded, so no surviving operand
/// is a composed one, not even at seqno 0. Guards against one lost at that
/// seqno being left out as taken in, whether or not the log is whole.
#[test]
fn reconciled_replay_with_a_floor_known_to_be_zero_takes_no_operand_for_composed()
-> lsm_tree::Result<()> {
    let steps = [
        add(0, 5),
        Step::FlushLost,
        add(0, 7),
        Step::Flush,
        put(1, "other", "x"),
        Step::Flush,
    ];
    for is_whole in [true, false] {
        let mut store = LossyStore::new_under(&steps, Arc::new(ComposingCounterMerge), None)?;
        assert_eq!(store.floor, 0, "premise: nothing was folded");
        store.log_is_whole = is_whole;
        let tree = store.recover()?;
        assert_eq!(
            counter_at(&tree, MAX_SEQNO)?,
            Some(5 + 7),
            "log whole: {is_whole}"
        );
    }
    Ok(())
}

/// Appends its operands to the base, so their order shows.
struct AppendMerge;

impl MergeOperator for AppendMerge {
    fn merge(
        &self,
        _key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<UserValue> {
        let mut text = base_value.unwrap_or_default().to_vec();
        for operand in operands {
            text.extend_from_slice(operand);
        }
        Ok(text.into())
    }
}

/// Of two operands with one seqno the first was lost. Replayed, it is newer in
/// the tree than the one that survived, and a read merges the two the wrong way
/// round. Guards against that, and against a snapshot from before that seqno
/// losing the records under the value that puts them right.
#[test]
fn reconciled_replay_keeps_the_order_of_operands_of_one_seqno() -> lsm_tree::Result<()> {
    let append = |seqno: u64, text: &str| {
        Step::Write(WalRecord {
            seqno,
            op: WalOp::Merge {
                key: b"k".to_vec(),
                value: text.into(),
            },
        })
    };
    let onto_a_put = || {
        vec![
            put(1, "k", "base"),
            Step::Flush,
            append(2, "x"),
            append(3, "a"),
            Step::FlushLost,
            append(3, "b"),
            append(4, "c"),
            Step::Flush,
        ]
    };
    let never_put = || vec![append(0, "a"), Step::FlushLost, append(0, "b"), Step::Flush];
    let mut wrong = Vec::new();
    for (case, steps, noted_w, reads) in [
        (
            "onto a put",
            onto_a_put(),
            None,
            vec![(2, "base"), (3, "basex"), (4, "basexab"), (5, "basexabc")],
        ),
        // The caller cannot vouch for more than the put, so all else is tail.
        (
            "in the tail",
            onto_a_put(),
            Some(1),
            vec![(2, "base"), (3, "basex"), (4, "basexab"), (5, "basexabc")],
        ),
        ("never put", never_put(), None, vec![(1, "ab")]),
    ] {
        for is_floor_known in [true, false] {
            let mut store = LossyStore::new_under(&steps, Arc::new(AppendMerge), None)?;
            assert_eq!(store.floor, 0, "premise: nothing was folded");
            store.w = noted_w.unwrap_or(store.w);
            let tree = store.recover_with(is_floor_known.then_some(0))?;
            // Without a known floor only the latest state is promised.
            let promised = if is_floor_known { 0 } else { reads.len() - 1 };
            for (at, expected) in &reads[promised..] {
                let read = text_at(&tree, "k", *at)?;
                if read.as_deref() != Some(*expected) {
                    wrong.push((case, is_floor_known, *at, read, *expected));
                }
            }
        }
    }
    assert_eq!(wrong, [], "case, floor known, snapshot, read, expected");
    Ok(())
}

/// The base of a chain was lost and its operand survived: the replayed put is
/// written after the operand, which still has to fold onto it.
#[test]
fn reconciled_replay_folds_a_surviving_operand_onto_a_lost_put() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[set_counter(1, 1), Step::FlushLost, add(2, 5), Step::Flush])?;
    let tree = store.recover()?;
    assert_eq!(counter_at(&tree, 2)?, Some(1));
    assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5));
    Ok(())
}

/// The process dies once the replay is flushed, or once it is merged too, and
/// before the report is acknowledged: the next start gets the same report and
/// runs the replay again. What the first run persisted of the tail counts once.
#[test]
fn reconciled_replay_repeated_after_a_crash_counts_the_tail_once() -> lsm_tree::Result<()> {
    for merged_before_the_crash in [false, true] {
        let mut store = LossyStore::new(&[
            set_counter(1, 1),
            Step::Flush,
            put(2, "other", "lost"),
            Step::FlushLost,
        ])?;
        // Logged, and never flushed before the store went down.
        for step in [
            add(3, 5),
            add(3, 5),
            put(4, "k", "once"),
            remove_weak(5, "k"),
        ] {
            let Step::Write(record) = step else {
                unreachable!("writes only");
            };
            store.wal.append(&record)?;
        }

        let config = || LossyStore::config(store.dir.path());
        let report = config().repair()?;
        {
            let tree = config().open()?;
            let records = store.wal.records()?;
            let floor = Some(store.floor);
            replay_lost(
                &CounterMerge,
                &tree,
                &records,
                store.log_is_whole,
                &report,
                store.w,
                floor,
            )?;
            tree.flush_active_memtable(0)?;
            if merged_before_the_crash {
                tree.major_compact(u64::MAX, 0)?;
            }
        }

        let tree = config().open()?;
        let records = store.wal.records()?;
        reconcile_after_repair(&tree, &records, &report, store.w, Some(store.floor))?;
        assert_eq!(
            counter_at(&tree, MAX_SEQNO)?,
            Some(1 + 5 + 5),
            "merged before the crash: {merged_before_the_crash}",
        );
        assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
        tree.major_compact(u64::MAX, 30)?;
        assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
    }
    Ok(())
}

/// A record logged and never applied lies below one that was flushed, and the
/// repair, which lost no table, has nothing to say of it. Guards against a
/// caller whose applies leave gaps beginning the replay at the persisted
/// maximum: only its own gap-free prefix covers the record. What survived above
/// that prefix is replayed again and counts once.
#[test]
fn replay_after_repair_from_the_persisted_maximum_skips_a_gap() -> lsm_tree::Result<()> {
    let replayed = |from_the_maximum: bool| -> lsm_tree::Result<_> {
        let dir = tempfile::tempdir()?;
        let config = || LossyStore::config(dir.path());
        let mut records = Vec::new();
        {
            let tree = config().open()?;
            for (step, is_applied) in [
                (set_counter(1, 1), true),
                (put(2, "gap", "logged"), false),
                (add(3, 5), true),
                (put(4, "k", "flushed"), true),
            ] {
                let Step::Write(record) = step else {
                    unreachable!("writes only");
                };
                if is_applied {
                    apply(&tree, &record)?;
                }
                records.push(record);
            }
            tree.flush_active_memtable(0)?;
        }

        let report = config().repair()?;
        assert_eq!(
            report.wal_replay_scope(),
            lsm_tree::WalReplayScope::TailOnly,
            "premise: nothing was lost",
        );
        let tree = config().open()?;
        let floor = tree.retention_floor();
        let persisted = tree.get_highest_persisted_seqno().expect("flushed");
        assert_eq!(persisted, 4, "premise: the maximum is above the gap");
        // The caller noted 1: nothing past the gap at 2 is a gap-free prefix.
        let w = if from_the_maximum {
            persisted
        } else {
            floor.min(1)
        };
        reconcile_after_repair(&tree, &records, &report, w, Some(floor))?;
        assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5));
        assert_eq!(text_at(&tree, "k", MAX_SEQNO)?.as_deref(), Some("flushed"));
        text_at(&tree, "gap", MAX_SEQNO)
    };
    assert_eq!(replayed(false)?.as_deref(), Some("logged"));
    assert_eq!(replayed(true)?, None, "the maximum loses the record");
    Ok(())
}

/// The volume has no room for the merge that ends the replay. The call returns
/// `Ok` all the same, so the place of the tables tells whether it has run.
#[test]
fn replay_is_not_done_while_its_merge_is_skipped_for_space() -> lsm_tree::Result<()> {
    let mem = MemFs::with_capacity(u64::MAX);
    let dir = tempfile::tempdir()?;
    let tree = LossyStore::config(dir.path())
        .with_shared_fs(Arc::new(mem.clone()))
        .open()?;
    // The operand survived; the put below it was lost and is replayed.
    for step in [add(2, 5), Step::Flush, set_counter(1, 1), Step::Flush] {
        step.run(&tree)?;
    }

    let used = tree.storage_stats()?.used_bytes;
    mem.set_capacity(used + 1);
    let AnyTree::Standard(standard) = &tree else {
        panic!("a standard tree");
    };
    standard.update_runtime_config(|c| c.storage_admission_check = true)?;
    tree.major_compact(u64::MAX, 0)?;
    assert!(!is_merged_whole(&tree), "nothing was merged");

    mem.set_capacity(u64::MAX);
    tree.major_compact(u64::MAX, 0)?;
    assert!(is_merged_whole(&tree));
    assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5));
    Ok(())
}

/// A put and an operand of one seqno were folded into a value that survived.
/// The put ties with that value and is replayed on top of it, so the operand
/// the value had taken in has to come back with the put.
#[test]
fn reconciled_replay_keeps_an_operand_folded_onto_a_put_of_its_own_seqno() -> lsm_tree::Result<()> {
    let steps = || {
        [
            // The range tombstone covers the key, so the fold may not zero it.
            remove_range(1, "c", "d"),
            set_counter(2, 1),
            add(2, 5),
            Step::FlushFolding(4),
        ]
    };
    assert_eq!(
        value_seqnos(&steps(), b"counter")?,
        [2],
        "premise: folded into one value at their seqno",
    );

    let mut steps = Vec::from(steps());
    steps.extend([put(5, "a", "lost"), put(6, "z", "lost"), Step::FlushLost]);
    let store = LossyStore::new(&steps)?;
    let tree = store.recover()?;
    assert_eq!(counter_at(&tree, MAX_SEQNO)?, Some(1 + 5));
    Ok(())
}

/// Every seqno in the lost table was zeroed and says nothing of what it held:
/// the report bounds the loss by the retention floor.
#[test]
fn reconciled_replay_restores_a_lost_table_of_zeroed_values() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "a", "x"),
        put(2, "z", "y"),
        Step::Flush,
        Step::Compact(5),
        Step::LoseNewest,
    ])?;
    assert_eq!(store.floor, 4, "premise: the floor covers both");
    let tree = store.recover_beside_manifest(4)?;
    assert_eq!(text_at(&tree, "a", MAX_SEQNO)?.as_deref(), Some("x"));
    assert_eq!(text_at(&tree, "z", MAX_SEQNO)?.as_deref(), Some("y"));
    Ok(())
}

/// A delete the bottom level dropped with the put it hid leaves no survivor. It
/// may lie above every seqno the lost table shows, and the put below them:
/// replaying the put alone would bring the key back. The report's bound takes
/// both in.
#[test]
fn reconciled_replay_keeps_a_key_deleted_above_the_seqnos_lost() -> lsm_tree::Result<()> {
    let store = LossyStore::new(&[
        put(1, "k", "deleted"),
        Step::Flush,
        Step::Write(WalRecord {
            seqno: 6,
            op: WalOp::Remove { key: b"k".to_vec() },
        }),
        Step::Flush,
        Step::Compact(7),
        // Concurrent writers apply their lower seqnos late.
        put(3, "a", "lost"),
        put(4, "z", "lost"),
        Step::FlushLost,
    ])?;
    let tree = store.recover_beside_manifest(6)?;
    assert_eq!(text_at(&tree, "a", MAX_SEQNO)?.as_deref(), Some("lost"));
    assert_eq!(text_at(&tree, "k", MAX_SEQNO)?, None);
    Ok(())
}

/// A range deletion replayed for the lost range reaches a zeroed value outside
/// it that is newer than the deletion: the put behind that value is replayed
/// too, even when it lies above the highest seqno lost.
#[test]
fn reconciled_replay_of_a_range_deletion_keeps_a_newer_zeroed_value_outside_the_loss()
-> lsm_tree::Result<()> {
    // Past the size of a block, so that every key gets a table of its own.
    let newer = "newer than the deletion".repeat(1_000);
    let compacted = || {
        vec![
            remove_range(2, "j", "m"),
            put(3, "a", &newer),
            put(5, "k", &newer),
            put(6, "z", &newer),
            Step::Flush,
            Step::CompactSplit(7),
            // Drops the deletion, which kept the value's seqno from zeroing.
            Step::CompactSplit(7),
            Step::CompactSplit(7),
        ]
    };
    assert_eq!(
        value_seqnos(&compacted(), b"k")?,
        [0],
        "premise: the deletion is gone and the value zeroed",
    );

    // A concurrent writer applies its lower seqno late.
    let mut steps = compacted();
    steps.extend([put(4, "l", "x"), Step::FlushLost]);
    let store = LossyStore::new(&steps)?;

    let tree = store.recover_beside_manifest(6)?;
    assert!(
        text_at(&tree, "k", MAX_SEQNO)? == Some(newer),
        "the deletion hides the newer value",
    );
    assert_eq!(text_at(&tree, "l", MAX_SEQNO)?.as_deref(), Some("x"));
    Ok(())
}

/// A store rebuilt from its whole log answers the snapshots from the first
/// record after the last clear on, and refuses the older ones, as it did
/// before: the rows they saw are not in it, whether the log begins at the clear
/// or reaches back past it. Guards against a floor lowered to 0, under which
/// they read as if those rows had never been.
#[test]
fn rebuild_from_the_whole_log_refuses_snapshots_from_before_the_last_clear() -> lsm_tree::Result<()>
{
    const FIRST: u64 = 20;
    let new_records = |tree: &AnyTree| {
        tree.insert("k", "new", FIRST);
        tree.insert("k", "newer", FIRST + 1);
    };
    for log_begins_at_clear in [true, false] {
        let dir = tempfile::tempdir()?;
        let old_history = |tree: &AnyTree| -> lsm_tree::Result<()> {
            tree.insert("k", "old", 5);
            tree.flush_active_memtable(0)?;
            Ok(())
        };
        {
            let tree = LossyStore::config(dir.path()).open()?;
            old_history(&tree)?;
            tree.clear()?;
            assert!(tree.get("k", 6).is_err(), "premise: the clear refuses it");
            new_records(&tree);
            tree.flush_active_memtable(0)?;
        }
        for entry in std::fs::read_dir(dir.path())? {
            let entry = entry?;
            let name = entry.file_name();
            if name
                .to_string_lossy()
                .strip_prefix('v')
                .is_some_and(|rest| rest.parse::<u64>().is_ok())
            {
                std::fs::remove_file(entry.path())?;
            }
        }

        let config = LossyStore::config(dir.path());
        let report = config.repair()?;
        assert!(
            !report.unknowable_losses.is_empty(),
            "premise: the manifest is lost"
        );
        let tree = config.open()?;
        tree.clear()?;
        if !log_begins_at_clear {
            old_history(&tree)?;
            tree.clear()?;
        }
        new_records(&tree);
        tree.flush_active_memtable(0)?;
        tree.persist_flushes()?;
        tree.lower_retention_floor(FIRST - 1)?;
        assert!(tree.acknowledge_repair_report(report.id)?);
        drop(tree);

        let tree = LossyStore::config(dir.path()).open()?;
        for older in [6, FIRST - 1] {
            assert!(
                matches!(
                    tree.get("k", older),
                    Err(lsm_tree::Error::SnapshotBelowRetention { .. })
                ),
                "snapshot {older}, log begins at the clear: {log_begins_at_clear}"
            );
        }
        assert_eq!(text_at(&tree, "k", FIRST)?, None);
        assert_eq!(text_at(&tree, "k", FIRST + 1)?.as_deref(), Some("new"));
        assert_eq!(text_at(&tree, "k", FIRST + 2)?.as_deref(), Some("newer"));
    }
    Ok(())
}
