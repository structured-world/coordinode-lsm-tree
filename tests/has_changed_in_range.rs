// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Tests for `Tree::has_changed_in_range` and `BlobTree::has_changed_in_range`:
//! boundary conditions on key range and seqno window, record kinds, range
//! tombstones, skip-then-find, concurrent writes, error propagation, and the
//! ingested-table / restricted-view paths.

use lsm_tree::{
    AbstractTree, AnyTree, BlobTree, ChangeRecord, ChangeVerdict, Config, KvSeparationOptions,
    MergeOperator, SequenceNumberCounter, Tree, UserValue, ValueType, get_tmp_folder,
};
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
