// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The change query over tables no public call builds: an entry damaged under
//! a valid checksum, a restricted view.

use crate::{
    AbstractTree, AnyTree, ChangeVerdict, Config, SequenceNumberCounter, config::CompressionPolicy,
    table::block_index::BlockIndex as _,
};
use core::ops::Bound;

fn open(path: &std::path::Path) -> crate::Result<super::Tree> {
    let tree = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(crate::CompressionType::None))
    .open()?;
    let AnyTree::Standard(tree) = tree else {
        panic!("a standard tree");
    };
    Ok(tree)
}

/// Five keys in one table whose last entry, the only one in the window
/// `[5, 6)`, no longer decodes though its block's checksum holds.
fn tree_with_undecodable_last_entry(path: &std::path::Path) -> crate::Result<super::Tree> {
    let (table_path, block_off) = {
        let tree = open(path)?;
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
    crate::test_forge::forge_undecodable_last_entry(&table_path, block_off)?;
    open(path)
}

/// An entry that does not decode is a failed read. Taken for the end of its
/// block, it would answer "no change" for the write it holds.
#[test]
fn has_changed_in_range_entry_undecodable_under_valid_checksum_returns_error() -> crate::Result<()>
{
    let folder = tempfile::tempdir()?;
    let tree = tree_with_undecodable_last_entry(folder.path())?;

    let answer = tree.has_changed_in_range::<&str, _, _>(.., 5, 6, |_| Ok(ChangeVerdict::Changed));
    assert!(answer.is_err(), "the lost write read as {answer:?}");
    Ok(())
}

/// A restricted view answers for its live suffix alone, whether the query
/// starts below the bound, at it, or above it.
#[test]
fn visit_seqno_range_restricted_view_meets_only_live_keys() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = open(folder.path())?;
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

    for (lo, first_live) in [(0, 250), (249, 250), (250, 250), (300, 300)] {
        let lo_key = keys.get(lo).expect("a key").as_bytes();
        let mut met = Vec::new();
        table.visit_seqno_range(5, 5, (Bound::Included(lo_key), Bound::Unbounded), |entry| {
            met.push(String::from_utf8_lossy(entry.key).into_owned());
            Ok(false)
        })?;
        assert_eq!(
            met,
            keys.get(first_live..).expect("a suffix"),
            "from key {lo}"
        );
    }
    Ok(())
}

/// The change stream reads the same blocks: a lost entry is an error there
/// too, not a shorter stream.
#[test]
fn scan_since_seqno_entry_undecodable_under_valid_checksum_returns_error() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = tree_with_undecodable_last_entry(folder.path())?;

    let events = tree.scan_since_seqno(0).map(Iterator::count);
    assert!(events.is_err(), "the lost write read as {events:?} events");
    Ok(())
}
