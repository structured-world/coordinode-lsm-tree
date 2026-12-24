// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The change query over trees no public call builds: an entry damaged under
//! a valid checksum, a restricted view, a blob tree's index on its own.

use crate::{
    AbstractTree, AnyTree, ChangeVerdict, Config, KvSeparationOptions, SequenceNumberCounter,
    config::{CompressionPolicy, RestartIntervalPolicy},
    table::{block::TRAILER_START_MARKER, block_index::BlockIndex as _},
};
use core::ops::Bound;

/// A value type no build knows.
const UNKNOWN_VALUE_TYPE: u8 = 0x7E;

fn open(path: &std::path::Path, restart_interval: u8) -> crate::Result<super::Tree> {
    let tree = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
    .data_block_restart_interval_policy(RestartIntervalPolicy::all(restart_interval))
    .open()?;
    let AnyTree::Standard(tree) = tree else {
        panic!("a standard tree");
    };
    Ok(tree)
}

/// Keys `a` to `e` at seqnos 1 to 5 in one table whose last entry no longer
/// decodes, its value type overwritten, though its block's checksum holds.
fn tree_with_undecodable_last_entry(
    path: &std::path::Path,
    restart_interval: u8,
    value_type: u8,
) -> crate::Result<super::Tree> {
    let (table_path, block_off) = {
        let tree = open(path, restart_interval)?;
        for (seqno, key) in (1..).zip(["a", "b", "c", "d", "e"]) {
            tree.insert(key, "value", seqno);
        }
        tree.flush_active_memtable(0)?;
        let version = tree.current_version();
        let table = version.iter_tables().next().expect("one table");
        let handle = table.block_index.iter().next().expect("one block")?;
        (
            table.path.to_path_buf(),
            usize::try_from(handle.as_ref().offset().0).expect("offset fits usize"),
        )
    };
    crate::test_forge::forge_undecodable_last_entry(&table_path, block_off, value_type)?;
    open(path, restart_interval)
}

/// An entry that does not decode is a failed read. Taken for the end of its
/// block, it would answer "no change" for the write it holds.
#[test]
fn has_changed_in_range_entry_undecodable_under_valid_checksum_returns_error() -> crate::Result<()>
{
    let folder = tempfile::tempdir()?;
    let tree = tree_with_undecodable_last_entry(folder.path(), 16, UNKNOWN_VALUE_TYPE)?;

    let answer = tree.has_changed_in_range::<&str, _, _>(.., 5, 6, |_| Ok(ChangeVerdict::Changed));
    assert!(answer.is_err(), "the lost write read as {answer:?}");
    Ok(())
}

/// The same when the seek to the lower bound is what meets the entry: every
/// entry is a restart head here, and the search for "e" reads its own.
#[test]
fn has_changed_in_range_restart_head_undecodable_at_lower_bound_returns_error() -> crate::Result<()>
{
    let folder = tempfile::tempdir()?;
    let tree = tree_with_undecodable_last_entry(folder.path(), 1, TRAILER_START_MARKER)?;

    let answer = tree.has_changed_in_range("e".., 5, 6, |_| Ok(ChangeVerdict::Changed));
    assert!(answer.is_err(), "the lost write read as {answer:?}");
    Ok(())
}

/// A restricted view answers for its live suffix alone, whether the query
/// has no lower bound, or starts below the restriction, at it, or above it.
#[test]
fn visit_seqno_range_restricted_view_meets_only_live_keys() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = open(folder.path(), 16)?;
    let keys: Vec<String> = (0..500).map(|n| format!("k{n:04}")).collect();
    for key in &keys {
        tree.insert(key, "value", 5);
    }
    tree.flush_active_memtable(0)?;
    let version = tree.current_version();
    let table = version
        .iter_tables()
        .next()
        .expect("one table")
        .with_restriction("k0250".into());

    for (lo, first_live) in [
        (None, 250),
        (Some("k0000"), 250),
        (Some("k0249"), 250),
        (Some("k0250"), 250),
        (Some("k0300"), 300),
    ] {
        let lower = lo.map_or(Bound::Unbounded, |lo| Bound::Included(lo.as_bytes()));
        let mut met = Vec::new();
        table.visit_seqno_range(5, 5, (lower, Bound::Unbounded), |entry| {
            met.push(String::from_utf8_lossy(entry.key).into_owned());
            Ok(false)
        })?;
        assert_eq!(
            met,
            keys.get(first_live..).expect("a suffix"),
            "from {lo:?}"
        );
    }
    Ok(())
}

/// A blob tree's index has no blob files of its own to read from: asked for a
/// separated value, it fails rather than pass the record over.
#[test]
fn has_changed_in_range_read_value_on_index_of_blob_tree_returns_error() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(100),
    ))
    .open()?;
    let AnyTree::Blob(tree) = tree else {
        panic!("a blob tree");
    };
    tree.insert("k", vec![7_u8; 1_000], 5);
    tree.flush_active_memtable(0)?;

    let answer = tree
        .index
        .has_changed_in_range::<&str, _, _>(.., 5, 6, |_| Ok(ChangeVerdict::ReadValue));
    assert!(
        matches!(answer, Err(crate::Error::FeatureUnsupported(_))),
        "{answer:?}"
    );
    Ok(())
}

/// The change stream reads the same blocks: a lost entry is an error there
/// too, not a shorter stream.
#[test]
fn scan_since_seqno_entry_undecodable_under_valid_checksum_returns_error() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = tree_with_undecodable_last_entry(folder.path(), 16, UNKNOWN_VALUE_TYPE)?;

    let events = tree.scan_since_seqno(0).map(Iterator::count);
    assert!(events.is_err(), "the lost write read as {events:?} events");
    Ok(())
}
