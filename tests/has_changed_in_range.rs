// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Tests for `Tree::has_changed_in_range` and `BlobTree::has_changed_in_range`:
//! boundary conditions on key range and seqno window, record kinds, range
//! tombstones, skip-then-find, concurrent writes, error propagation, and the
//! ingested-table / restricted-view paths.
//!
//! The answer is the same wherever the records lie: on a standard and a
//! KV-separated tree, in the active memtable, a sealed one and a table, with
//! and without per-block seqno bounds. A read that fails is an error, what the
//! answer does not need is not read, and the memory held does not grow with
//! the records passed over.

mod common;

use lsm_tree::{
    AbstractTree, AnyTree, BlobTree, ChangeRecord, ChangeVerdict, Config, KvSeparationOptions,
    MergeOperator, SeqNo, SequenceNumberCounter, Tree, UserValue, ValueType, WriteBatch,
    config::BlockSizePolicy, get_tmp_folder, runtime_config::RuntimeConfig,
};
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::Arc;
use test_log::test;

fn open_tree(path: &std::path::Path) -> lsm_tree::Result<Tree> {
    let any = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    match any {
        AnyTree::Standard(t) => Ok(t),
        AnyTree::Blob(_) => panic!("expected Standard tree"),
    }
}

fn open_blob_tree(path: &std::path::Path) -> lsm_tree::Result<BlobTree> {
    let any = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(KvSeparationOptions::default()))
    .open()?;
    match any {
        AnyTree::Blob(t) => Ok(t),
        AnyTree::Standard(_) => panic!("expected Blob tree"),
    }
}

fn always_changed(_: &ChangeRecord<'_>) -> lsm_tree::Result<ChangeVerdict> {
    Ok(ChangeVerdict::Changed)
}

fn always_skip(_: &ChangeRecord<'_>) -> lsm_tree::Result<ChangeVerdict> {
    Ok(ChangeVerdict::Skip)
}

// ---- empty / degenerate inputs ----

#[test]
fn empty_seqno_window_returns_false() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("a", "v", 5);

    // from == end
    assert!(!tree.has_changed_in_range("a"..="z", 5, 5, always_changed)?);
    // from > end
    assert!(!tree.has_changed_in_range("a"..="z", 10, 5, always_changed)?);
    Ok(())
}

#[test]
fn empty_tree_returns_false() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    assert!(!tree.has_changed_in_range("a"..="z", 0, 100, always_changed)?);
    Ok(())
}

// ---- seqno boundary: from - 1, from, end - 1, end ----

#[test]
fn seqno_boundary_at_from_minus_one() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 4);
    // window [5, 10): seqno 4 is below from
    assert!(!tree.has_changed_in_range("a"..="z", 5, 10, always_changed)?);
    Ok(())
}

#[test]
fn seqno_boundary_at_from() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 5);
    // window [5, 10): seqno 5 is included
    assert!(tree.has_changed_in_range("a"..="z", 5, 10, always_changed)?);
    Ok(())
}

#[test]
fn seqno_boundary_at_end_minus_one() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 9);
    // window [5, 10): seqno 9 is included (end exclusive)
    assert!(tree.has_changed_in_range("a"..="z", 5, 10, always_changed)?);
    Ok(())
}

#[test]
fn seqno_boundary_at_end() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 10);
    // window [5, 10): seqno 10 is excluded
    assert!(!tree.has_changed_in_range("a"..="z", 5, 10, always_changed)?);
    Ok(())
}

// ---- key-range boundary: on, just inside, just outside ----

#[test]
fn key_range_included_bounds() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("b", "v", 1);
    tree.insert("d", "v", 2);
    tree.insert("f", "v", 3);
    // range "c"..="e": only "d" is inside
    assert!(tree.has_changed_in_range("c"..="e", 1, 10, always_changed)?);
    // "b" is before "c"
    assert!(!tree.has_changed_in_range("c"..="e", 1, 2, always_changed)?);
    // "f" is after "e"
    assert!(!tree.has_changed_in_range("c"..="e", 3, 4, always_changed)?);
    Ok(())
}

#[test]
fn key_on_included_bound() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("c", "v", 1);
    tree.insert("e", "v", 2);
    // "c"..="e": both endpoints are included
    assert!(tree.has_changed_in_range("c"..="e", 1, 2, always_changed)?);
    assert!(tree.has_changed_in_range("c"..="e", 2, 3, always_changed)?);
    Ok(())
}

#[test]
fn key_on_excluded_start() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("c", "v", 1);
    // (Bound::Excluded("c"), Bound::Included("z")): "c" is outside
    assert!(!tree.has_changed_in_range::<&str, _, _>(
        (Bound::Excluded("c"), Bound::Included("z")),
        1,
        2,
        always_changed
    )?);
    Ok(())
}

#[test]
fn key_on_excluded_end() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("z", "v", 1);
    // "a"..Bound::Excluded("z"): "z" is outside
    assert!(!tree.has_changed_in_range::<&str, _, _>(
        (Bound::Included("a"), Bound::Excluded("z")),
        1,
        2,
        always_changed
    )?);
    Ok(())
}

#[test]
fn unbounded_range() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("anything", "v", 5);
    assert!(tree.has_changed_in_range::<&[u8], _, _>(.., 5, 6, always_changed)?);
    Ok(())
}

// ---- record kinds: merge operand, point tombstone, weak tombstone ----

struct ConcatMerge;

impl MergeOperator for ConcatMerge {
    fn merge(
        &self,
        _key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<UserValue> {
        let mut out = base.unwrap_or_default().to_vec();
        for op in operands {
            out.extend_from_slice(op);
        }
        Ok(out.into())
    }
}

#[test]
fn merge_operand_is_met() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let any = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(ConcatMerge)))
    .open()?;
    let tree = match any {
        AnyTree::Standard(t) => t,
        AnyTree::Blob(_) => panic!("expected Standard tree"),
    };
    tree.merge("k", "delta", 5);
    let mut seen_kind = None;
    tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if let ChangeRecord::Point { kind, .. } = rec {
            seen_kind = Some(*kind);
        }
        Ok(ChangeVerdict::Changed)
    })?;
    assert_eq!(seen_kind, Some(ValueType::MergeOperand));
    Ok(())
}

#[test]
fn point_tombstone_is_met() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 1);
    tree.remove("k", 5);
    let mut seen_kind = None;
    tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if let ChangeRecord::Point { kind, .. } = rec {
            seen_kind = Some(*kind);
        }
        Ok(ChangeVerdict::Changed)
    })?;
    assert_eq!(seen_kind, Some(ValueType::Tombstone));
    Ok(())
}

#[test]
fn weak_tombstone_is_met() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.remove_weak(b"k", 5);
    let mut seen_kind = None;
    tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if let ChangeRecord::Point { kind, .. } = rec {
            seen_kind = Some(*kind);
        }
        Ok(ChangeVerdict::Changed)
    })?;
    assert_eq!(seen_kind, Some(ValueType::WeakTombstone));
    Ok(())
}

// ---- value changed and changed back ----

#[test]
fn value_changed_and_changed_back_is_still_a_change() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "original", 1);
    tree.insert("k", "modified", 5);
    tree.insert("k", "original", 6);
    // Window [5, 7): both seqno 5 and 6 are in the window, even though the
    // value is back to "original".
    assert!(tree.has_changed_in_range("a"..="z", 5, 7, always_changed)?);
    Ok(())
}

// ---- range tombstones ----

#[test]
fn range_tombstone_overlapping_range_is_met() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    // RT covers [a, m); query range is [d, h].
    tree.remove_range("a", "m", 5);
    let mut seen_rt = false;
    tree.has_changed_in_range("d"..="h", 5, 6, |rec| {
        if matches!(rec, ChangeRecord::RangeTombstone { .. }) {
            seen_rt = true;
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(seen_rt);
    Ok(())
}

#[test]
fn range_tombstone_ending_at_included_start_is_not_met() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    // RT covers [a, d). Query range starts at "d" (included). The RT's
    // exclusive end "d" does not overlap with included start "d".
    tree.remove_range("a", "d", 5);
    assert!(!tree.has_changed_in_range("d"..="z", 5, 6, |rec| {
        if matches!(rec, ChangeRecord::RangeTombstone { .. }) {
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?);
    Ok(())
}

#[test]
fn range_tombstone_starting_at_excluded_end_is_not_met() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    // RT covers [h, z). Query range is ("a", "h") (excluded end).
    tree.remove_range("h", "z", 5);
    assert!(!tree.has_changed_in_range::<&str, _, _>(
        (Bound::Included("a"), Bound::Excluded("h")),
        5,
        6,
        |rec| {
            if matches!(rec, ChangeRecord::RangeTombstone { .. }) {
                return Ok(ChangeVerdict::Changed);
            }
            Ok(ChangeVerdict::Skip)
        }
    )?);
    Ok(())
}

// ---- skip-then-find: records passed over do not hide a change ----

#[test]
fn skip_does_not_hide_later_change_same_key() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v1", 5);
    tree.insert("k", "v2", 6);
    // Skip seqno 6, but seqno 5 is also a change.
    let mut call_count = 0u32;
    let changed = tree.has_changed_in_range("a"..="z", 5, 7, |_rec| {
        call_count += 1;
        if call_count == 1 {
            return Ok(ChangeVerdict::Skip);
        }
        Ok(ChangeVerdict::Changed)
    })?;
    assert!(changed);
    assert!(call_count >= 2);
    Ok(())
}

#[test]
fn skip_does_not_hide_change_in_different_key() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("a", "skip-me", 5);
    tree.insert("b", "real-change", 6);
    let changed = tree.has_changed_in_range("a"..="z", 5, 7, |rec| {
        if let ChangeRecord::Point { key, .. } = rec
            && *key == b"b"
        {
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(changed);
    Ok(())
}

#[test]
fn all_skipped_is_no_change() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    for i in 0..10u64 {
        tree.insert(format!("k{i:02}").as_bytes(), b"v", i + 1);
    }
    assert!(!tree.has_changed_in_range("a"..="z", 1, 11, always_skip)?);
    Ok(())
}

// ---- across sources: active memtable, sealed, SST ----

#[test]
fn change_in_active_memtable() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 5);
    assert!(tree.has_changed_in_range("a"..="z", 5, 6, always_changed)?);
    Ok(())
}

#[test]
fn change_in_sealed_memtable() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 5);
    tree.seal_active_memtable(0);
    // Now "k":5 is in a sealed memtable.
    assert!(tree.has_changed_in_range("a"..="z", 5, 6, always_changed)?);
    Ok(())
}

#[test]
fn change_in_sst() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 5);
    tree.flush_active_memtable(0)?;
    assert!(tree.has_changed_in_range("a"..="z", 5, 6, always_changed)?);
    Ok(())
}

#[test]
fn change_found_across_sources() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    // SST
    tree.insert("a", "sst", 1);
    tree.flush_active_memtable(0)?;
    // Sealed memtable
    tree.insert("b", "sealed", 2);
    tree.seal_active_memtable(0);
    // Active memtable
    tree.insert("c", "active", 3);

    // All three are found.
    let mut keys_seen = Vec::new();
    tree.has_changed_in_range("a"..="z", 1, 4, |rec| {
        if let ChangeRecord::Point { key, .. } = rec {
            keys_seen.push(key.to_vec());
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(keys_seen.contains(&b"a".to_vec()));
    assert!(keys_seen.contains(&b"b".to_vec()));
    assert!(keys_seen.contains(&b"c".to_vec()));
    Ok(())
}

// ---- skip across blocks in an SST ----

#[test]
fn skip_in_one_block_finds_change_in_another() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    // Write enough entries so the SST has multiple data blocks (default 4 KiB
    // blocks, padded keys and values push each entry past a single block).
    let val = [0xABu8; 100];
    for i in 0..200u64 {
        tree.insert(format!("k{i:04}").as_bytes(), val, i + 1);
    }
    tree.flush_active_memtable(0)?;

    // Skip everything except the last key.
    let changed = tree.has_changed_in_range("a"..="z", 1, 201, |rec| {
        if let ChangeRecord::Point { key, .. } = rec
            && key == b"k0199"
        {
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(changed);
    Ok(())
}

// ---- inline value is the version met, not key's newest ----

#[test]
fn value_is_of_the_version_met() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "old", 1);
    tree.insert("k", "new", 10);
    // Window [1, 2): only seqno 1.
    let mut seen_value = None;
    tree.has_changed_in_range("a"..="z", 1, 2, |rec| {
        if let ChangeRecord::Point { value, .. } = rec {
            seen_value = value.map(|v| v.to_vec());
        }
        Ok(ChangeVerdict::Changed)
    })?;
    assert_eq!(seen_value, Some(b"old".to_vec()));
    Ok(())
}

// ---- error propagation ----

#[test]
fn predicate_error_propagates() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 5);
    let result =
        tree.has_changed_in_range("a"..="z", 5, 6, |_| Err(lsm_tree::Error::Unrecoverable));
    assert!(result.is_err());
    Ok(())
}

// ---- concurrent writer at or above `end` ----

#[test]
fn concurrent_writer_above_end_does_not_affect_answer() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "in-window", 5);

    let changed = tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        // Simulate a concurrent writer at seqno >= end.
        tree.insert("k", "concurrent", 100);
        if let ChangeRecord::Point { seqno, .. } = rec
            && *seqno == 5
        {
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(changed);
    Ok(())
}

// ---- ingested table ----

#[test]
fn ingested_table_answers_correctly() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let any = Config::new(
        folder.path(),
        SequenceNumberCounter::new(10),
        SequenceNumberCounter::default(),
    )
    .open()?;

    let mut ingestion = any.ingestion()?;
    ingestion.write("a", "v1")?;
    ingestion.write("b", "v2")?;
    ingestion.finish()?;

    let tree = match &any {
        AnyTree::Standard(t) => t,
        AnyTree::Blob(_) => panic!("expected Standard tree"),
    };

    // Ingested tables get a global seqno; check that the query respects it.
    let seqno = tree.get_highest_seqno().expect("the ingested entries");
    assert!(
        seqno >= 10,
        "premise: seqnos below the ingested one are free"
    );
    assert!(tree.has_changed_in_range("a"..="z", seqno, seqno + 1, always_changed)?);
    // Nothing below the ingested seqno, though the table stores 0 for it.
    assert!(!tree.has_changed_in_range("a"..="z", 0, seqno, always_changed)?);
    // Nothing above it.
    assert!(!tree.has_changed_in_range("a"..="z", seqno + 1, seqno + 2, always_changed)?);
    Ok(())
}

// ---- change in memtable reads no table block ----
// (Structural: the walk stops at the memtable hit without reaching SSTs.)

#[test]
fn change_in_memtable_stops_before_tables() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    // Flush a table first.
    tree.insert("sst-key", "sst-val", 1);
    tree.flush_active_memtable(0)?;
    // Active memtable.
    tree.insert("mem-key", "mem-val", 5);

    let mut seen_keys = Vec::new();
    let changed = tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if let ChangeRecord::Point { key, .. } = rec {
            seen_keys.push(key.to_vec());
        }
        Ok(ChangeVerdict::Changed)
    })?;
    assert!(changed);
    // Only the memtable key was visited (SST key is at seqno 1, out of window).
    assert_eq!(seen_keys, vec![b"mem-key".to_vec()]);
    Ok(())
}

// ---- BlobTree: separated values ----

#[test]
fn blob_tree_no_value_read_when_not_asked() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_blob_tree(folder.path())?;
    let big_value = vec![0xABu8; 128_000];
    tree.insert("k", &big_value, 5);
    tree.flush_active_memtable(0)?;

    // The predicate never asks for the value (always returns Changed on first
    // sight). The blob should not be read.
    let changed = tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if let ChangeRecord::Point { value, .. } = rec {
            // For a separated value, `value` is None on first call.
            assert!(value.is_none(), "blob not read when predicate never asks");
        }
        Ok(ChangeVerdict::Changed)
    })?;
    assert!(changed);
    Ok(())
}

#[test]
fn blob_tree_read_value_resolves_blob() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_blob_tree(folder.path())?;
    let big_value = vec![0xCDu8; 128_000];
    tree.insert("k", &big_value, 5);
    tree.flush_active_memtable(0)?;

    let mut resolved_value = None;
    let changed = tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if let ChangeRecord::Point { value, .. } = rec {
            match value {
                None => return Ok(ChangeVerdict::ReadValue),
                Some(v) => {
                    resolved_value = Some(v.to_vec());
                    return Ok(ChangeVerdict::Changed);
                }
            }
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(changed);
    assert_eq!(resolved_value.as_deref(), Some(big_value.as_slice()));
    Ok(())
}

#[test]
fn blob_tree_seqno_boundaries() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_blob_tree(folder.path())?;
    let big_value = vec![0xEFu8; 128_000];
    tree.insert("k", &big_value, 5);
    tree.flush_active_memtable(0)?;

    assert!(tree.has_changed_in_range("a"..="z", 5, 6, always_changed)?);
    assert!(!tree.has_changed_in_range("a"..="z", 6, 7, always_changed)?);
    Ok(())
}

#[test]
fn blob_tree_range_tombstone() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_blob_tree(folder.path())?;
    tree.remove_range("a", "z", 5);
    let mut seen_rt = false;
    tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if matches!(rec, ChangeRecord::RangeTombstone { .. }) {
            seen_rt = true;
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(seen_rt);
    Ok(())
}

#[test]
fn blob_tree_skip_then_find() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_blob_tree(folder.path())?;
    let big_a = vec![0x11u8; 128_000];
    let big_b = vec![0x22u8; 128_000];
    tree.insert("a", &big_a, 5);
    tree.insert("b", &big_b, 6);
    tree.flush_active_memtable(0)?;

    let changed = tree.has_changed_in_range("a"..="z", 5, 7, |rec| {
        if let ChangeRecord::Point { key, .. } = rec
            && *key == b"b"
        {
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(changed);
    Ok(())
}

// ---- range tombstone across sources ----

#[test]
fn range_tombstone_in_sealed_memtable() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.remove_range("a", "z", 5);
    tree.seal_active_memtable(0);
    let mut seen_rt = false;
    tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if matches!(rec, ChangeRecord::RangeTombstone { .. }) {
            seen_rt = true;
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(seen_rt);
    Ok(())
}

#[test]
fn range_tombstone_in_sst() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.remove_range("a", "z", 5);
    tree.flush_active_memtable(0)?;
    let mut seen_rt = false;
    tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
        if matches!(rec, ChangeRecord::RangeTombstone { .. }) {
            seen_rt = true;
            return Ok(ChangeVerdict::Changed);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    assert!(seen_rt);
    Ok(())
}

// --- history retention ---

/// A compaction that collected the window's write, superseded by a later one,
/// leaves nothing to find: "no change" would let a transaction commit over it.
/// The boundary is the tree's retention floor, so it holds after a reopen.
#[test]
fn window_below_collected_history_returns_snapshot_below_retention() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    {
        // The writes take their seqnos from the tree's own counter, which
        // bounds the floor an install can raise.
        let counter = SequenceNumberCounter::default();
        counter.fetch_max(21);
        let AnyTree::Standard(tree) =
            Config::new(folder.path(), counter, SequenceNumberCounter::default()).open()?
        else {
            panic!("expected Standard tree");
        };
        tree.insert("k", "in the window", 5);
        tree.flush_active_memtable(0)?;
        tree.insert("k", "past the window", 20);
        tree.flush_active_memtable(0)?;
        assert!(tree.has_changed_in_range("a"..="z", 5, 10, always_changed)?);

        tree.major_compact(u64::MAX, 21)?;
        let floor = tree.oldest_retained_seqno();
        assert!(floor >= 5, "premise: the compaction collected the write");
        for from in [0, 5, floor] {
            assert!(
                matches!(
                    tree.has_changed_in_range("a"..="z", from, floor + 1, always_skip),
                    Err(lsm_tree::Error::SnapshotBelowRetention { requested, oldest_retained })
                        if requested == from && oldest_retained == floor
                ),
                "window from {from} under floor {floor}",
            );
        }
    }

    let tree = open_tree(folder.path())?;
    assert!(matches!(
        tree.has_changed_in_range("a"..="z", 5, 10, always_changed),
        Err(lsm_tree::Error::SnapshotBelowRetention { .. })
    ));
    let floor = tree.oldest_retained_seqno();
    assert!(!tree.has_changed_in_range("a"..="z", floor + 1, floor + 2, always_changed)?);
    Ok(())
}

/// A caller that keeps the GC watermark at the window's start loses nothing of
/// the window and is never refused.
#[test]
fn window_starting_at_gc_watermark_is_answered() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    for seqno in 1..=8 {
        tree.insert("k", format!("v{seqno}"), seqno);
        tree.flush_active_memtable(0)?;
    }
    tree.major_compact(u64::MAX, 5)?;
    assert_eq!(
        tree.oldest_retained_seqno(),
        4,
        "premise: history was collected"
    );

    let mut met = Vec::new();
    tree.has_changed_in_range("a"..="z", 5, 8, |rec| {
        if let ChangeRecord::Point { seqno, .. } = rec {
            met.push(*seqno);
        }
        Ok(ChangeVerdict::Skip)
    })?;
    met.sort_unstable();
    assert_eq!(met, [5, 6, 7]);
    Ok(())
}

/// Two operands one batch wrote at seqno 0 lie below a watermark of 1. Folded
/// there, they would leave a floor of 0, the floor of a tree that lost nothing,
/// and the window from 0 would be answered from the one record left. So that
/// watermark folds nothing, in a flush and in a compaction, and the next one
/// does, with a floor that refuses the window, also after a reopen.
#[test]
fn window_from_zero_is_never_answered_from_folded_records() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let counter = SequenceNumberCounter::default();
    let open = || {
        Config::new(
            folder.path(),
            counter.clone(),
            SequenceNumberCounter::default(),
        )
        .with_merge_operator(Some(Arc::new(ConcatMerge)))
        .open()
    };
    let met = |tree: &AnyTree| {
        let AnyTree::Standard(tree) = tree else {
            panic!("expected Standard tree");
        };
        let mut met = Vec::new();
        tree.has_changed_in_range("a"..="z", 0, 1, |rec| {
            if let ChangeRecord::Point { value, .. } = rec {
                met.push(value.map(<[u8]>::to_vec));
            }
            Ok(ChangeVerdict::Skip)
        })
        .map(|_| met)
    };

    {
        let tree = open()?;
        let mut batch = WriteBatch::new();
        batch.merge("k", "x");
        batch.merge("k", "y");
        tree.apply_batch(batch, counter.next())?;
        tree.flush_active_memtable(1)?;
        assert_eq!(met(&tree)?.len(), 2, "the flush keeps both operands");
        tree.major_compact(u64::MAX, 1)?;
        assert_eq!(met(&tree)?.len(), 2, "the compaction keeps both operands");
        assert_eq!(tree.get("k", 1)?.as_deref(), Some(b"xy".as_slice()));

        tree.insert("later", "v", counter.next());
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, 2)?;
        let after = met(&tree);
        assert!(
            matches!(after, Err(lsm_tree::Error::SnapshotBelowRetention { .. })),
            "{after:?}",
        );
    }
    let reopened = met(&open()?);
    assert!(
        matches!(
            reopened,
            Err(lsm_tree::Error::SnapshotBelowRetention { .. })
        ),
        "{reopened:?}",
    );
    Ok(())
}

/// A repair leaves out the table of the window's write, and a newer value of
/// the key survives. That value lies above the retention floor, so nothing was
/// folded into it and it does not stand for the lost one: written back from the
/// caller's log it is met again, and reads are those of the tree before.
#[test]
fn lost_record_below_a_surviving_newer_one_is_met_once_written_back() -> lsm_tree::Result<()> {
    lost_record_is_met_once_written_back(3, 5, (4, 7))
}

/// A floor of 0 refuses no window, one from seqno 0 included, and nothing was
/// folded: the lost record of seqno 0 is written back like any other.
#[test]
fn lost_record_of_seqno_zero_is_met_once_written_back_with_floor_zero() -> lsm_tree::Result<()> {
    lost_record_is_met_once_written_back(0, 0, (0, 1))
}

/// Damages the table flushed first, so that it no longer verifies, and removes
/// the manifest: the next open repairs without that table.
fn lose_first_table_and_manifest(folder: &std::path::Path) -> lsm_tree::Result<()> {
    let table = folder.join("tables").join("0");
    let mut bytes = std::fs::read(&table)?;
    for byte in bytes.get_mut(8..24).expect("a table is longer") {
        *byte ^= 0xFF;
    }
    std::fs::write(&table, bytes)?;
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        let version = name.to_string_lossy();
        let version = version.strip_prefix('v').map(str::parse::<u64>);
        if matches!(version, Some(Ok(_))) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn lost_record_is_met_once_written_back(
    floor: SeqNo,
    lost: SeqNo,
    (from, end): (SeqNo, SeqNo),
) -> lsm_tree::Result<()> {
    let log: [(SeqNo, &str); 2] = [(lost, "in the window"), (9, "past the window")];

    let folder = get_tmp_folder();
    {
        let tree = open_tree(folder.path())?;
        for (seqno, value) in log {
            tree.insert("k", value, seqno);
            tree.flush_active_memtable(0)?;
        }
        assert!(tree.has_changed_in_range("a"..="z", from, end, always_changed)?);
    }

    lose_first_table_and_manifest(folder.path())?;

    let (tree, report) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_retention_floor(floor)
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let AnyTree::Standard(tree) = tree else {
        panic!("expected Standard tree");
    };
    let report = report.expect("a repair ran");
    let [(_, lo, hi, _)] = report.lost_coverage.as_slice() else {
        panic!("one table left out: {report:?}");
    };
    assert_eq!((&**lo, &**hi), (b"k".as_slice(), b"k".as_slice()));
    assert_eq!(
        tree.get("k", SeqNo::MAX)?.as_deref(),
        Some(&b"past the window"[..])
    );
    assert!(
        !tree.has_changed_in_range("a"..="z", from, end, always_changed)?,
        "premise: the write is lost",
    );

    for (seqno, value) in log {
        tree.insert("k", value, seqno);
    }
    assert!(tree.has_changed_in_range("a"..="z", from, end, always_changed)?);
    assert_eq!(tree.get("k", end)?.as_deref(), Some(&b"in the window"[..]));
    assert_eq!(
        tree.get("k", SeqNo::MAX)?.as_deref(),
        Some(&b"past the window"[..])
    );
    Ok(())
}

/// Two values of one key share a seqno and the table of the first is lost. An
/// insert replaces no entry, so once both are written back in their order the
/// query meets the first again and a read returns the second, wherever the two
/// lie.
#[test]
fn lost_record_tied_with_a_later_one_is_met_once_both_are_written_back() -> lsm_tree::Result<()> {
    let log = ["first", "second"];
    let folder = get_tmp_folder();
    {
        let tree = open_tree(folder.path())?;
        for value in log {
            tree.insert("k", value, 5);
            tree.flush_active_memtable(0)?;
        }
    }
    lose_first_table_and_manifest(folder.path())?;

    let (tree, report) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open_or_repair(lsm_tree::RepairPolicy::default())?;
    let AnyTree::Standard(tree) = tree else {
        panic!("expected Standard tree");
    };
    assert_eq!(report.expect("a repair ran").lost_coverage.len(), 1);

    let meets_first = || {
        tree.has_changed_in_range("a"..="z", 5, 6, |rec| {
            let first =
                matches!(rec, ChangeRecord::Point { value: Some(value), .. } if *value == b"first");
            Ok(if first {
                ChangeVerdict::Changed
            } else {
                ChangeVerdict::Skip
            })
        })
    };
    assert!(!meets_first()?, "premise: the first value is lost");

    for value in log {
        tree.insert("k", value, 5);
    }
    let check = |place: &str| -> lsm_tree::Result<()> {
        assert!(meets_first()?, "{place}");
        assert_eq!(
            tree.get("k", 6)?.as_deref(),
            Some(&b"second"[..]),
            "{place}"
        );
        Ok(())
    };
    check("in the memtable")?;
    tree.flush_active_memtable(0)?;
    check("after a flush")?;
    tree.major_compact(u64::MAX, 0)?;
    check("after a compaction")?;
    Ok(())
}

// --- an answer that decides nothing ---

/// Asking for a value the record already carries decides nothing. Read as
/// "not a change" it would lose the write, so it is refused.
#[test]
fn read_value_for_a_record_carrying_its_value_returns_error() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("k", "v", 5);
    let answer = tree.has_changed_in_range("a"..="z", 5, 6, |_| Ok(ChangeVerdict::ReadValue));
    assert!(answer.is_err(), "undecided read as {answer:?}");
    Ok(())
}

// --- what is read ---

/// A table outside the window is passed over by its own seqno bounds: neither
/// its index nor its blocks are read.
#[cfg(feature = "metrics")]
#[test]
fn table_outside_window_reads_no_block() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("a", "old", 1);
    tree.insert("b", "old", 2);
    tree.flush_active_memtable(0)?;

    let before = tree.metrics().block_loads();
    let data_before = tree.metrics().data_block_load_count();
    assert!(!tree.has_changed_in_range("a"..="z", 5, 6, always_changed)?);
    assert_eq!(tree.metrics().block_loads(), before);
    assert_eq!(tree.metrics().data_block_load_count(), data_before);
    Ok(())
}

// --- empty key range ---

#[test]
fn empty_range_excluded_end_equals_start_returns_false() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("a", "v1", 1);
    tree.remove_range("a", "z", 2);
    // Included("m")..Excluded("m") is empty: start equals end, end excluded.
    let range: (Bound<Vec<u8>>, Bound<Vec<u8>>) = (
        Bound::Included(b"m".to_vec()),
        Bound::Excluded(b"m".to_vec()),
    );
    let changed = tree.has_changed_in_range(range, 1, 3, |_rec| Ok(ChangeVerdict::Changed))?;
    assert!(!changed, "empty key range must return false");
    Ok(())
}

#[test]
fn empty_range_reversed_bounds_returns_false() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open_tree(folder.path())?;
    tree.insert("b", "v1", 1);
    // Start > End: "z"..="a" is empty/reversed.
    let range: (Bound<Vec<u8>>, Bound<Vec<u8>>) = (
        Bound::Included(b"z".to_vec()),
        Bound::Included(b"a".to_vec()),
    );
    let changed = tree.has_changed_in_range(range, 1, 2, |_rec| Ok(ChangeVerdict::Changed))?;
    assert!(!changed, "reversed key range must return false");
    Ok(())
}

// --- the same answer wherever the records lie ---

const SEPARATED: usize = 100;

/// Whether tables are columnar: each layout this build writes.
const LAYOUTS: &[bool] = if cfg!(feature = "columnar") {
    &[false, true]
} else {
    &[false]
};

fn open(
    path: &std::path::Path,
    blob: bool,
    seqno_in_index: bool,
    columnar: bool,
) -> lsm_tree::Result<AnyTree> {
    let mut runtime = RuntimeConfig::default();
    runtime.seqno_in_index = seqno_in_index;
    runtime.columnar = columnar;
    Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_runtime_config(runtime)
    .data_block_size_policy(BlockSizePolicy::all(256))
    // Several row pages to a group, several groups to a table.
    .columnar_row_group_size_policy(BlockSizePolicy::all(1_024))
    .columnar_page_size_policy(BlockSizePolicy::all(256))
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
    #[cfg(feature = "columnar")]
    ColumnarTable,
}

/// Runs `check` over the records `write` leaves, on both trees and with the
/// records in each place.
fn everywhere(
    write: impl Fn(&AnyTree),
    check: impl Fn(&AnyTree, &str) -> lsm_tree::Result<()>,
) -> lsm_tree::Result<()> {
    for blob in [false, true] {
        for place in [
            Place::Active,
            Place::Sealed,
            Place::Table,
            #[cfg(feature = "columnar")]
            Place::ColumnarTable,
        ] {
            let folder = get_tmp_folder();
            let columnar = !matches!(place, Place::Active | Place::Sealed | Place::Table);
            let tree = open(folder.path(), blob, true, columnar)?;
            write(&tree);
            match place {
                Place::Active => {}
                Place::Sealed => assert!(tree.seal_active_memtable(0).is_some()),
                _ => {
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
            // The scope joins the writer outside the walk: one that did wait
            // for the walk is let go by its end, and the test fails, not hangs.
            let (answer, in_time) = std::thread::scope(|scope| {
                let mut in_time = false;
                let answer = changed(tree, ALL, (5, 6), |_| {
                    let (done, finished) = std::sync::mpsc::channel();
                    scope.spawn(move || {
                        tree.insert("k", "later", 6);
                        tree.remove_range("a", "z", 7);
                        // Nobody listens any more once the wait timed out.
                        done.send(()).ok();
                    });
                    in_time = finished
                        .recv_timeout(std::time::Duration::from_secs(30))
                        .is_ok();
                    Ok(ChangeVerdict::Changed)
                });
                (answer, in_time)
            });
            assert!(in_time, "the writer must not wait for the walk: {place}");
            assert!(answer?, "{place}");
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

    let shapes = LAYOUTS.iter().flat_map(|&columnar| {
        [(false, false), (false, true), (true, false), (true, true)]
            .map(|(blob, seqno_in_index)| (blob, seqno_in_index, columnar))
    });
    for (blob, seqno_in_index, columnar) in shapes {
        let folder = get_tmp_folder();
        let tree = open(folder.path(), blob, seqno_in_index, columnar)?;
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
                "blob {blob}, bounds {seqno_in_index}, columnar {columnar}, round {round}: \
                 {lo:?}..{hi:?} [{from}, {end})"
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
    for &columnar in LAYOUTS {
        let folder = get_tmp_folder();
        {
            let tree = open(folder.path(), false, true, columnar)?;
            for n in 0..200_u32 {
                tree.insert(format!("k{n:04}"), "value", 5);
            }
            tree.flush_active_memtable(0)?;
        }
        for path in common::sorted_sst_paths(folder.path()) {
            common::corrupt_data_region(&path)?;
        }

        let tree = open(folder.path(), false, true, columnar)?;
        let answer = changed(&tree, ALL, (5, 6), |_| Ok(ChangeVerdict::Skip));
        assert!(
            answer.is_err(),
            "columnar {columnar}: the failed read answered {answer:?}"
        );
    }
    Ok(())
}

/// A separated value that cannot be read is an error, and only for a query
/// that asks for it.
#[test]
fn failing_value_read_returns_error() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    {
        let tree = open(folder.path(), true, true, false)?;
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

    let tree = open(folder.path(), true, true, false)?;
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
    let tree = open(folder.path(), true, true, false)?;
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

// --- what only a columnar table has ---

#[cfg(feature = "columnar")]
mod columnar {
    use super::*;
    use lsm_tree::config::{DeleteStrategy, DeleteStrategyPolicy};
    use lsm_tree::table::columnar::{
        COL_VALUE, Column, ColumnBatch, TypeTag, entries_to_column_batch,
    };
    use lsm_tree::{InternalValue, UserComparator};
    use test_log::test;

    fn key(n: u64) -> Vec<u8> {
        format!("k{n:04}").into_bytes()
    }

    /// A row a compaction deleted in place, by its position, is gone: the query
    /// meets the others alone, also where the deleted ones fill whole groups.
    #[test]
    fn rows_deleted_by_position_are_not_met() -> lsm_tree::Result<()> {
        let folder = get_tmp_folder();
        let AnyTree::Standard(tree) = open(folder.path(), false, true, true)? else {
            panic!("expected Standard tree");
        };
        tree.update_runtime_config(|cfg| {
            cfg.zone_map = true;
            cfg.delete_strategy = DeleteStrategyPolicy::all(DeleteStrategy::MergeOnRead);
        })?;
        for n in 0..200 {
            tree.insert(key(n), format!("value-{n}"), n + 1);
        }
        // A deletion that ends inside a group, whatever the group's rows.
        tree.remove_range(key(0), key(77), 1_000);
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, 5_000)?;
        assert!(
            tree.current_version()
                .iter_tables()
                .any(|table| !table.delete_bitmap().is_empty()),
            "premise: rows were deleted by position"
        );

        let from = tree.oldest_retained_seqno() + 1;
        let met = points(&AnyTree::Standard(tree), ALL, (from, 900))?;
        let expected: Vec<_> = (77..200)
            .filter(|n| n + 1 >= from)
            .map(|n| (key(n), ValueType::Value, n + 1))
            .collect();
        assert!(!expected.is_empty(), "premise: the window is retained");
        assert_eq!(met, expected);
        Ok(())
    }

    /// A value a writer split into columns is handed out as a read returns it,
    /// at the seqno the ingested table was given; also with an absent cell.
    #[test]
    fn value_split_into_columns_is_met_as_a_read_returns_it() -> lsm_tree::Result<()> {
        for nullable in [false, true] {
            let folder = get_tmp_folder();
            let tree = open(folder.path(), false, true, true)?;
            let mut batch: ColumnBatch = entries_to_column_batch(&[
                InternalValue::from_components(b"k0", b"", 0, ValueType::Value),
                InternalValue::from_components(b"k1", b"", 0, ValueType::Value),
            ])?;
            batch.columns.pop();
            // Row 1 of the first column is absent where it may be.
            for (at, validity) in [(0, nullable.then(|| vec![0b01])), (1, None)] {
                batch.columns.push(Column {
                    column_id: COL_VALUE + at,
                    type_tag: TypeTag::Fixed(4),
                    data: vec![1, 0, 0, 0, 2, 0, 0, 0].into(),
                    validity,
                });
            }
            let mut ingestion = tree.ingestion()?;
            ingestion.write_columnar_batch(&batch)?;
            ingestion.finish()?;

            let given = tree.get_highest_seqno().expect("the ingested rows");
            let mut met = Vec::new();
            changed(&tree, ALL, (given, given + 1), |record| {
                if let ChangeRecord::Point {
                    key,
                    seqno,
                    value: Some(value),
                    ..
                } = record
                {
                    met.push((key.to_vec(), *seqno, value.to_vec()));
                }
                Ok(ChangeVerdict::Skip)
            })?;
            let mut expected = Vec::new();
            for key in [b"k0", b"k1"] {
                let read = tree.get(key, SeqNo::MAX)?.expect("ingested");
                expected.push((key.to_vec(), given, read.to_vec()));
            }
            assert_eq!(met, expected, "nullable {nullable}");
        }
        Ok(())
    }

    struct Descending;

    impl UserComparator for Descending {
        fn name(&self) -> &'static str {
            "descending"
        }

        fn compare(&self, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
            b.cmp(a)
        }
    }

    /// Key zones are byte-wise: under another key order they bound no range,
    /// and picking row pages by them would lose the rows between the bounds.
    #[test]
    fn range_under_another_key_order_is_cut_by_that_order() -> lsm_tree::Result<()> {
        let folder = get_tmp_folder();
        let mut runtime = RuntimeConfig::default();
        runtime.columnar = true;
        let tree = Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_runtime_config(runtime)
        .comparator(Arc::new(Descending))
        .columnar_row_group_size_policy(BlockSizePolicy::all(1_024))
        .columnar_page_size_policy(BlockSizePolicy::all(256))
        .open()?;
        for n in 0..200 {
            tree.insert(key(n), "value", 5);
        }
        tree.flush_active_memtable(0)?;

        let (lo, hi) = (key(150), key(20));
        let met = points(&tree, (Bound::Excluded(&lo), Bound::Included(&hi)), (5, 6))?;
        let expected: Vec<_> = (20..150).map(|n| (key(n), ValueType::Value, 5)).collect();
        assert_eq!(met, expected);
        Ok(())
    }

    /// Values are read for the row pages that hold a row in the window, and no
    /// row is put together again: groups whose rows all lie outside the window
    /// cost their keys and seqnos, and one row in it costs one page of values.
    #[cfg(feature = "metrics")]
    #[test]
    fn values_of_rows_outside_window_are_not_read() -> lsm_tree::Result<()> {
        let folder = get_tmp_folder();
        let mut runtime = RuntimeConfig::default();
        runtime.columnar = true;
        let tree = Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_runtime_config(runtime)
        .use_cache(Arc::new(lsm_tree::Cache::with_capacity_bytes(0)))
        .open()?;
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        for n in 0..500 {
            // Bytes no encoding shrinks.
            let value: Vec<u8> = std::iter::repeat_with(|| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()
            })
            .take(64)
            .flatten()
            .collect();
            let seqno = match n {
                250 => 15,
                n if n % 2 == 0 => 1,
                _ => 1_000,
            };
            tree.insert(key(n), value, seqno);
        }
        tree.flush_active_memtable(0)?;

        let copied = tree.metrics().bytes_copied();
        let read = |window, count| -> lsm_tree::Result<u64> {
            let before = tree.metrics().bytes_read();
            assert_eq!(points(&tree, ALL, window)?.len(), count, "{window:?}");
            Ok(tree.metrics().bytes_read() - before)
        };
        let all = read((1, 1_001), 500)?;
        let none = read((20, 30), 0)?;
        let one = read((10, 20), 1)?;
        assert!(none * 5 < all, "{none} bytes for no row, {all} for all");
        assert!(one > none, "premise: the row's value was read");
        assert!(
            one - none <= 2 * 4_096,
            "{} bytes for one row's value",
            one - none
        );
        assert_eq!(tree.metrics().bytes_copied(), copied, "a row was rebuilt");
        Ok(())
    }

    /// A columnar `BlobTree` table of rows split into cells, with a plain value
    /// and a deletion among them, one record per key at seqnos 1 to 99.
    fn cell_rows(path: &std::path::Path) -> lsm_tree::Result<BlobTree> {
        use lsm_tree::blob_tree::field_row::{FIRST_FIELD_COLUMN, Field};

        let mut runtime = RuntimeConfig::default();
        runtime.columnar = true;
        let tree = Config::new(
            path,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(64),
        ))
        .with_runtime_config(runtime)
        .open()?;
        let AnyTree::Blob(tree) = tree else {
            panic!("expected Blob tree");
        };
        for n in 1..100 {
            match n {
                40 => tree.insert(key(n), "plain value", n),
                41 => tree.remove(key(n), n),
                _ => {
                    // Bodies on both sides of the separation threshold.
                    let body = format!("body-{n}").repeat(if n % 2 == 0 { 1 } else { 20 });
                    tree.insert_cells(
                        key(n),
                        &[
                            Field::bytes(FIRST_FIELD_COLUMN, b"draft"),
                            Field::bytes(FIRST_FIELD_COLUMN + 1, body.as_bytes()),
                        ],
                        n,
                    )?
                }
            };
        }
        tree.flush_active_memtable(0)?;
        assert!(
            tree.index
                .current_version()
                .iter_tables()
                .all(|table| table.metadata.columnar),
            "premise: the table is columnar"
        );
        Ok(tree)
    }

    /// A row split into cells is put together only for a function that asks
    /// for its value, and what lies whole beside such rows is handed out where
    /// it lies: passing over them all copies nothing.
    #[cfg(feature = "metrics")]
    #[test]
    fn cell_rows_passed_over_are_not_rebuilt() -> lsm_tree::Result<()> {
        let folder = get_tmp_folder();
        let tree = cell_rows(folder.path())?;

        let copied = tree.metrics().bytes_copied();
        let mut met = 0;
        assert!(
            !tree.has_changed_in_range::<&str, _, _>(.., 1, 100, |record| {
                met += 1;
                if let ChangeRecord::Point { key: at, value, .. } = record {
                    let expected = match *at {
                        at if at == key(40) => Some(&b"plain value"[..]),
                        at if at == key(41) => Some(&b""[..]),
                        _ => None,
                    };
                    assert_eq!(*value, expected);
                }
                Ok(ChangeVerdict::Skip)
            })?
        );
        assert_eq!(met, 99);
        assert_eq!(tree.metrics().bytes_copied(), copied, "a row was rebuilt");
        Ok(())
    }

    /// Asked for, the value of a row split into cells is what a read returns.
    #[test]
    fn cell_row_asked_for_is_met_as_a_read_returns_it() -> lsm_tree::Result<()> {
        let folder = get_tmp_folder();
        let tree = cell_rows(folder.path())?;

        let mut met = Vec::new();
        assert!(
            !tree.has_changed_in_range::<&str, _, _>(.., 1, 100, |record| {
                let ChangeRecord::Point {
                    key, kind, value, ..
                } = record
                else {
                    panic!("no range was deleted");
                };
                Ok(match value {
                    None => ChangeVerdict::ReadValue,
                    Some(value) => {
                        if *kind == ValueType::CellRow {
                            met.push((key.to_vec(), value.to_vec()));
                        }
                        ChangeVerdict::Skip
                    }
                })
            })?
        );
        let mut expected = Vec::new();
        for n in (1..100).filter(|n| ![40, 41].contains(n)) {
            let read = tree.get(key(n), SeqNo::MAX)?.expect("written");
            expected.push((key(n), read.to_vec()));
        }
        assert_eq!(met, expected);
        Ok(())
    }
}

// --- the memory a query holds ---

// The crate's `mimalloc` feature installs its own global allocator, and a
// program links one: built with it, there is nothing here (CI runs it without).
#[cfg(not(feature = "mimalloc"))]
mod memory {
    use lsm_tree::{
        AbstractTree, AnyTree, Cache, ChangeVerdict, Config, SequenceNumberCounter, get_tmp_folder,
    };
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
        sync::Arc,
    };

    struct Counting;

    // Per thread, so that tests running beside this one do not count: the
    // query runs on the thread that asks. Signed, since a thread may free what
    // another allocated.
    thread_local! {
        static HELD: Cell<isize> = const { Cell::new(0) };
        static PEAK: Cell<isize> = const { Cell::new(0) };
    }

    /// Adds `bytes` to what this thread holds. A thread on its way out has no
    /// counters left and counts nothing.
    fn hold(bytes: isize) {
        let _ = HELD.try_with(|held| {
            held.set(held.get() + bytes);
            let _ = PEAK.try_with(|peak| peak.set(peak.get().max(held.get())));
        });
    }

    // SAFETY: every call is passed on to the system allocator as it came.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            // A layout's size never exceeds `isize::MAX`.
            hold(layout.size() as isize);
            // SAFETY: the caller's contract is the system allocator's.
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            hold(-(layout.size() as isize));
            // SAFETY: `ptr` came from `alloc` above with this layout.
            unsafe { System.dealloc(ptr, layout) }
        }
    }

    #[global_allocator]
    static ALLOCATOR: Counting = Counting;

    /// The most a query passing over `records` entries and as many range
    /// tombstones held above what was held before it.
    fn peak_of_query(records: u64, flushed: bool) -> lsm_tree::Result<isize> {
        let folder = get_tmp_folder();
        let tree = Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        // Blocks read must not stay held by the cache.
        .use_cache(Arc::new(Cache::with_capacity_bytes(0)))
        .open()?;
        let AnyTree::Standard(tree) = tree else {
            panic!("expected Standard tree");
        };
        for n in 0..records {
            tree.insert(format!("key-{n:08}"), "value", 5);
            if !flushed {
                // A table keeps its tombstones in memory whoever asks.
                tree.remove_range(format!("key-{n:08}"), format!("key-{n:08}x"), 5);
            }
        }
        if flushed {
            tree.flush_active_memtable(0)?;
        }

        let mut met = 0_u64;
        let before = HELD.get();
        PEAK.set(before);
        let changed = tree.has_changed_in_range::<&str, _, _>(.., 5, 6, |_| {
            met += 1;
            Ok(ChangeVerdict::Skip)
        })?;
        let peak = PEAK.get() - before;
        assert!(!changed);
        assert_eq!(met, if flushed { records } else { 2 * records });
        Ok(peak)
    }

    /// Twenty times the records, the same memory. Collecting the records, or
    /// the tombstones of a memtable, would multiply it.
    #[test]
    fn memory_held_does_not_grow_with_records_passed_over() -> lsm_tree::Result<()> {
        for flushed in [false, true] {
            let few = peak_of_query(1_000, flushed)?;
            let many = peak_of_query(20_000, flushed)?;
            // Over a memtable it allocates nothing at all.
            assert_eq!(few > 0, flushed, "premise: what a block takes is counted");
            assert!(
                many <= few + 16 * 1_024,
                "flushed {flushed}: {few} bytes for 1000 records, {many} for 20000",
            );
        }
        Ok(())
    }
}
