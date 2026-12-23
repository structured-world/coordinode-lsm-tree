// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! `has_changed_in_range` answers alike wherever the records lie: on a
//! standard and a KV-separated tree, in the active memtable, a sealed one and
//! a table, with and without per-block seqno bounds. A read that fails is an
//! error, and what the answer does not need is not read.

mod common;

use lsm_tree::{
    AbstractTree, AnyTree, ChangeRecord, ChangeVerdict, Config, KvSeparationOptions, SeqNo,
    SequenceNumberCounter, ValueType, config::BlockSizePolicy, get_tmp_folder,
    runtime_config::RuntimeConfig,
};
use std::{collections::BTreeSet, ops::Bound};
use test_log::test;

const SEPARATED: usize = 100;

fn open(path: &std::path::Path, blob: bool, seqno_in_index: bool) -> lsm_tree::Result<AnyTree> {
    let mut runtime = RuntimeConfig::default();
    runtime.seqno_in_index = seqno_in_index;
    Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_runtime_config(runtime)
    .data_block_size_policy(BlockSizePolicy::all(256))
    .with_kv_separation(
        blob.then(|| KvSeparationOptions::default().separation_threshold(SEPARATED as u32)),
    )
    .open()
}

fn changed(
    tree: &AnyTree,
    range: (Bound<&[u8]>, Bound<&[u8]>),
    (from, end): (SeqNo, SeqNo),
    predicate: impl FnMut(&ChangeRecord<'_>) -> lsm_tree::Result<ChangeVerdict>,
) -> lsm_tree::Result<bool> {
    match tree {
        AnyTree::Standard(tree) => {
            tree.has_changed_in_range::<&[u8], _, _>(range, from, end, predicate)
        }
        AnyTree::Blob(tree) => {
            tree.has_changed_in_range::<&[u8], _, _>(range, from, end, predicate)
        }
    }
}

const ALL: (Bound<&[u8]>, Bound<&[u8]>) = (Bound::Unbounded, Bound::Unbounded);

#[derive(Clone, Copy, Debug)]
enum Place {
    Active,
    Sealed,
    Table,
}

/// Runs `check` over the records `write` leaves, on both trees and with the
/// records in each place.
fn everywhere(
    write: impl Fn(&AnyTree),
    check: impl Fn(&AnyTree, &str) -> lsm_tree::Result<()>,
) -> lsm_tree::Result<()> {
    for blob in [false, true] {
        for place in [Place::Active, Place::Sealed, Place::Table] {
            let folder = get_tmp_folder();
            let tree = open(folder.path(), blob, true)?;
            write(&tree);
            match place {
                Place::Active => {}
                Place::Sealed => assert!(tree.seal_active_memtable(0).is_some()),
                Place::Table => {
                    tree.flush_active_memtable(0)?;
                }
            }
            check(&tree, &format!("blob tree: {blob}, records: {place:?}"))?;
        }
    }
    Ok(())
}

/// The point records met, as `(key, kind, seqno)`, every one passed over.
fn points(
    tree: &AnyTree,
    range: (Bound<&[u8]>, Bound<&[u8]>),
    window: (SeqNo, SeqNo),
) -> lsm_tree::Result<Vec<(Vec<u8>, ValueType, SeqNo)>> {
    let mut met = Vec::new();
    let answer = changed(tree, range, window, |record| {
        if let ChangeRecord::Point {
            key, kind, seqno, ..
        } = record
        {
            met.push((key.to_vec(), *kind, *seqno));
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(!answer, "nothing but records passed over is no change");
    met.sort_by(|a, b| (&a.0, a.2).cmp(&(&b.0, b.2)));
    Ok(met)
}

/// Each kind of tombstone is met as what it is, next to the write it hides.
#[test]
fn tombstones_in_every_source_are_met_with_their_kinds() -> lsm_tree::Result<()> {
    everywhere(
        |tree| {
            tree.insert("a", "v", 1);
            tree.remove("a", 2);
            tree.insert("b", "v", 3);
            tree.remove_weak("b", 4);
        },
        |tree, place| {
            assert_eq!(
                points(tree, ALL, (1, 5))?,
                [
                    (b"a".to_vec(), ValueType::Value, 1),
                    (b"a".to_vec(), ValueType::Tombstone, 2),
                    (b"b".to_vec(), ValueType::Value, 3),
                    (b"b".to_vec(), ValueType::WeakTombstone, 4),
                ],
                "{place}",
            );
            Ok(())
        },
    )
}

/// Every kind of bound against keys on, just inside and just outside it, and
/// the window against seqnos on both sides of both its ends.
#[test]
fn bounds_of_each_kind_in_every_source_cut_exactly() -> lsm_tree::Result<()> {
    everywhere(
        |tree| {
            for (seqno, key) in (1..).zip(["a", "b", "ba", "c", "ca", "d"]) {
                tree.insert(key, "v", seqno);
            }
        },
        |tree, place| {
            let keys = |lo, hi| -> lsm_tree::Result<Vec<String>> {
                Ok(points(tree, (lo, hi), (0, 100))?
                    .into_iter()
                    .map(|(key, ..)| String::from_utf8_lossy(&key).into_owned())
                    .collect())
            };
            let (b, c): (&[u8], &[u8]) = (b"b", b"c");
            assert_eq!(
                keys(Bound::Included(b), Bound::Included(c))?,
                ["b", "ba", "c"],
                "{place}"
            );
            assert_eq!(
                keys(Bound::Included(b), Bound::Excluded(c))?,
                ["b", "ba"],
                "{place}"
            );
            assert_eq!(
                keys(Bound::Excluded(b), Bound::Included(c))?,
                ["ba", "c"],
                "{place}"
            );
            assert_eq!(
                keys(Bound::Excluded(b), Bound::Excluded(c))?,
                ["ba"],
                "{place}"
            );
            assert_eq!(
                keys(Bound::Unbounded, Bound::Excluded(b))?,
                ["a"],
                "{place}"
            );
            assert_eq!(
                keys(Bound::Excluded(c), Bound::Unbounded)?,
                ["ca", "d"],
                "{place}"
            );

            let seqnos: Vec<SeqNo> = points(tree, ALL, (3, 5))?.iter().map(|p| p.2).collect();
            assert_eq!(seqnos, [3, 4], "{place}");
            Ok(())
        },
    )
}

/// The value handed out is the one written at the record's seqno, inline and
/// separated, not the key's newest.
#[test]
fn values_in_every_source_are_of_the_version_met() -> lsm_tree::Result<()> {
    let value = |seqno: SeqNo, len: usize| vec![u8::try_from(seqno).expect("small"); len];
    everywhere(
        |tree| {
            tree.insert("k", value(1, 3), 1);
            tree.insert("k", value(2, 4 * SEPARATED), 2);
            tree.insert("k", value(3, 5), 3);
            tree.insert("k", value(4, 5 * SEPARATED), 4);
        },
        |tree, place| {
            let mut got = Vec::new();
            changed(tree, ALL, (1, 4), |record| match record {
                ChangeRecord::Point { value: None, .. } => Ok(ChangeVerdict::ReadValue),
                ChangeRecord::Point {
                    seqno,
                    value: Some(bytes),
                    ..
                } => {
                    got.push((*seqno, bytes.to_vec()));
                    Ok(ChangeVerdict::Skip)
                }
                ChangeRecord::RangeTombstone { .. } => Ok(ChangeVerdict::Skip),
            })?;
            got.sort();
            assert_eq!(
                got,
                [
                    (1, value(1, 3)),
                    (2, value(2, 4 * SEPARATED)),
                    (3, value(3, 5))
                ],
                "{place}",
            );
            Ok(())
        },
    )
}

/// The function may read the tree: at the tombstone's seqno it finds the
/// version the tombstone deleted.
#[test]
fn read_at_tombstone_seqno_from_within_function_finds_deleted_version() -> lsm_tree::Result<()> {
    everywhere(
        |tree| {
            tree.insert("k", "deleted", 5);
            tree.remove("k", 6);
        },
        |tree, place| {
            let mut found = None;
            changed(tree, ALL, (6, 7), |record| {
                if let ChangeRecord::Point { key, seqno, .. } = record {
                    found = tree.get(key, *seqno)?;
                }
                Ok(ChangeVerdict::Skip)
            })?;
            assert_eq!(found.as_deref(), Some(b"deleted".as_slice()), "{place}");
            Ok(())
        },
    )
}

/// A range tombstone is met by its span. A write above the window from within
/// the function takes the tombstone lock, which the walk must not hold.
#[test]
fn range_tombstones_in_every_source_are_met_by_overlap() -> lsm_tree::Result<()> {
    everywhere(
        |tree| {
            tree.insert("x", "v", 1);
            tree.remove_range("a", "c", 2);
            tree.remove_range("b", "f", 3);
            tree.remove_range("f", "h", 4);
            tree.remove_range("b", "f", 9);
        },
        |tree, place| {
            let met = |lo, hi| -> lsm_tree::Result<BTreeSet<SeqNo>> {
                let mut met = BTreeSet::new();
                changed(tree, (lo, hi), (2, 9), |record| {
                    if let ChangeRecord::RangeTombstone { seqno, .. } = record {
                        met.insert(*seqno);
                        tree.remove_range("a", "z", 1_000 + *seqno);
                    }
                    Ok(ChangeVerdict::Skip)
                })?;
                Ok(met)
            };
            let (c, e, f): (&[u8], &[u8], &[u8]) = (b"c", b"e", b"f");
            assert_eq!(
                met(Bound::Included(c), Bound::Included(e))?,
                [3].into(),
                "starts before the range, reaches in: {place}"
            );
            assert_eq!(
                met(Bound::Included(e), Bound::Excluded(f))?,
                [3].into(),
                "one starting at the excluded end is out: {place}"
            );
            assert_eq!(
                met(Bound::Included(f), Bound::Unbounded)?,
                [4].into(),
                "one ending at the included start is out: {place}"
            );
            assert_eq!(
                met(Bound::Unbounded, Bound::Unbounded)?,
                [2, 3, 4].into(),
                "{place}"
            );
            Ok(())
        },
    )
}

/// A writer at or above `end` completes while the walk is held inside the
/// caller's function.
#[test]
fn writer_above_end_completes_while_walk_is_held() -> lsm_tree::Result<()> {
    everywhere(
        |tree| {
            tree.insert("k", "v", 5);
        },
        |tree, place| {
            let answer = changed(tree, ALL, (5, 6), |_| {
                std::thread::scope(|scope| {
                    let (done, finished) = std::sync::mpsc::channel();
                    scope.spawn(move || {
                        tree.insert("k", "later", 6);
                        tree.remove_range("a", "z", 7);
                        done.send(()).expect("the walk waits for it");
                    });
                    finished
                        .recv_timeout(std::time::Duration::from_secs(30))
                        .expect("the writer must not wait for the walk");
                });
                Ok(ChangeVerdict::Changed)
            })?;
            assert!(answer, "{place}");
            Ok(())
        },
    )
}

/// Random writes, deletions and range deletions over memtables and tables,
/// then a compaction: the records met are those written, for every range,
/// window, tree and table format.
#[test]
fn records_met_over_mixed_sources_match_the_writes() -> lsm_tree::Result<()> {
    // xorshift: the same run every time.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = move |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let key = |n: u64| format!("shared-prefix-{n:03}").into_bytes();

    for (blob, seqno_in_index) in [(false, false), (false, true), (true, false), (true, true)] {
        let folder = get_tmp_folder();
        let tree = open(folder.path(), blob, seqno_in_index)?;
        let mut writes: BTreeSet<(Vec<u8>, SeqNo)> = BTreeSet::new();
        // The writes that are no deletions: one with none of these before it
        // in the queried range deletes nothing there, so the compaction may
        // drop it.
        let mut puts: BTreeSet<(Vec<u8>, SeqNo)> = BTreeSet::new();
        let mut deletions: Vec<(Vec<u8>, Vec<u8>, SeqNo)> = Vec::new();

        for seqno in 1..=400 {
            let at = random(40);
            match random(8) {
                0 => {
                    let (lo, hi) = (key(at), key(at + 1 + random(10)));
                    tree.remove_range(lo.clone(), hi.clone(), seqno);
                    deletions.push((lo, hi, seqno));
                }
                1 => {
                    tree.remove(key(at), seqno);
                    writes.insert((key(at), seqno));
                }
                n => {
                    let len = if n < 4 { 2 * SEPARATED } else { 8 };
                    tree.insert(key(at), vec![b'v'; len], seqno);
                    writes.insert((key(at), seqno));
                    puts.insert((key(at), seqno));
                }
            }
            match seqno {
                120 | 240 => {
                    tree.flush_active_memtable(0)?;
                }
                320 => assert!(tree.seal_active_memtable(0).is_some()),
                _ => {}
            }
        }

        for round in 0..300 {
            if round == 150 {
                tree.flush_active_memtable(0)?;
                tree.major_compact(u64::MAX, 0)?;
            }
            let (lo_key, hi_key) = (key(random(45)), key(random(45)));
            let mut bound = |key| match random(3) {
                0 => Bound::Unbounded,
                1 => Bound::Included(key),
                _ => Bound::Excluded(key),
            };
            let (lo, hi): (Bound<&[u8]>, Bound<&[u8]>) =
                (bound(lo_key.as_slice()), bound(hi_key.as_slice()));
            let from = random(400);
            let end = from + random(200);

            let mut met_points = BTreeSet::new();
            let mut met_deletions = BTreeSet::new();
            changed(&tree, (lo, hi), (from, end), |record| {
                match record {
                    ChangeRecord::Point { key, seqno, .. } => {
                        met_points.insert((key.to_vec(), *seqno));
                    }
                    ChangeRecord::RangeTombstone { seqno, .. } => {
                        met_deletions.insert(*seqno);
                    }
                }
                Ok(ChangeVerdict::Skip)
            })?;

            let empty = match (lo, hi) {
                (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
                (Bound::Included(lo), Bound::Included(hi)) => lo > hi,
                (Bound::Excluded(lo), Bound::Included(hi))
                | (Bound::Included(lo) | Bound::Excluded(lo), Bound::Excluded(hi)) => lo >= hi,
            };
            let holds = |key: &[u8]| std::ops::RangeBounds::<[u8]>::contains(&(lo, hi), key);
            let expected_points: BTreeSet<_> = writes
                .iter()
                .filter(|(key, seqno)| !empty && (from..end).contains(seqno) && holds(key))
                .cloned()
                .collect();
            let expected_deletions: BTreeSet<SeqNo> = deletions
                .iter()
                .filter(|(start, stop, seqno)| {
                    let reaches_lo = match lo {
                        Bound::Included(lo) | Bound::Excluded(lo) => stop.as_slice() > lo,
                        Bound::Unbounded => true,
                    };
                    let starts_before_hi = match hi {
                        Bound::Included(hi) => start.as_slice() <= hi,
                        Bound::Excluded(hi) => start.as_slice() < hi,
                        Bound::Unbounded => true,
                    };
                    !empty && (from..end).contains(seqno) && reaches_lo && starts_before_hi
                })
                .map(|(.., seqno)| *seqno)
                .collect();
            let query = format!(
                "blob {blob}, bounds {seqno_in_index}, round {round}: {lo:?}..{hi:?} [{from}, {end})"
            );
            let invented: Vec<_> = met_points.difference(&expected_points).collect();
            assert!(invented.is_empty(), "{query}: met {invented:?}");
            let missed: Vec<_> = expected_points
                .difference(&met_points)
                .filter(|write| {
                    round < 150
                        || puts.contains(*write)
                        || puts.iter().any(|put| put.0 == write.0 && put.1 < write.1)
                })
                .collect();
            assert!(missed.is_empty(), "{query}: missed {missed:?}");

            assert!(met_deletions.is_subset(&expected_deletions), "{query}");
            let missed: Vec<_> = deletions
                .iter()
                .filter(|(.., seqno)| {
                    expected_deletions.contains(seqno) && !met_deletions.contains(seqno)
                })
                .filter(|(start, stop, seqno)| {
                    round < 150
                        || puts.iter().any(|(key, put)| {
                            put < seqno && (start..stop).contains(&key) && holds(key)
                        })
                })
                .collect();
            assert!(missed.is_empty(), "{query}: missed {missed:?}");
        }
    }
    Ok(())
}

/// A block that fails its checksum is an error, not "no change".
#[test]
fn failing_block_read_returns_error() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    {
        let tree = open(folder.path(), false, true)?;
        for n in 0..200_u32 {
            tree.insert(format!("k{n:04}"), "value", 5);
        }
        tree.flush_active_memtable(0)?;
    }
    for path in common::sorted_sst_paths(folder.path()) {
        common::corrupt_data_region(&path)?;
    }

    let tree = open(folder.path(), false, true)?;
    let answer = changed(&tree, ALL, (5, 6), |_| Ok(ChangeVerdict::Skip));
    assert!(answer.is_err(), "the failed read answered {answer:?}");
    Ok(())
}

/// A separated value that cannot be read is an error, and only for a query
/// that asks for it.
#[test]
fn failing_value_read_returns_error() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    {
        let tree = open(folder.path(), true, true)?;
        // Bytes no compression shrinks, so the damage below lands in them.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let value: Vec<u8> = std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        })
        .take(1_024)
        .flatten()
        .collect();
        tree.insert("k", value, 5);
        tree.flush_active_memtable(0)?;
    }
    let mut damaged = 0;
    for entry in std::fs::read_dir(folder.path().join("blobs"))? {
        let path = entry?.path();
        let mut bytes = std::fs::read(&path)?;
        // Everything but the tail the file is opened by.
        let Some(records) = bytes.len().checked_sub(1_024) else {
            continue;
        };
        for byte in bytes.iter_mut().take(records) {
            *byte ^= 0xFF;
        }
        std::fs::write(&path, &bytes)?;
        damaged += 1;
    }
    assert!(damaged > 0, "premise: the value lies in a blob file");

    let tree = open(folder.path(), true, true)?;
    assert!(changed(&tree, ALL, (5, 6), |_| Ok(ChangeVerdict::Changed))?);
    let answer = changed(&tree, ALL, (5, 6), |record| match record {
        ChangeRecord::Point { value: None, .. } => Ok(ChangeVerdict::ReadValue),
        _ => Ok(ChangeVerdict::Changed),
    });
    assert!(answer.is_err(), "the failed read answered {answer:?}");
    Ok(())
}

/// What the answer does not need is not read: no table block for a change in a
/// memtable, no blob file for a function that asks for no value.
#[cfg(feature = "metrics")]
#[test]
fn unneeded_blocks_and_values_are_not_read() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open(folder.path(), true, true)?;
    tree.insert("a", vec![1; 4 * SEPARATED], 5);
    tree.flush_active_memtable(0)?;
    tree.insert("b", "in the memtable", 6);

    let (blocks, values) = (
        tree.metrics().block_loads(),
        tree.metrics().blob_read_count(),
    );
    assert!(changed(&tree, ALL, (5, 7), |_| Ok(ChangeVerdict::Changed))?);
    assert_eq!(tree.metrics().block_loads(), blocks);

    assert_eq!(points(&tree, ALL, (5, 7))?.len(), 2);
    assert!(
        tree.metrics().block_loads() > blocks,
        "premise: the table was read"
    );
    assert_eq!(tree.metrics().blob_read_count(), values);
    Ok(())
}
