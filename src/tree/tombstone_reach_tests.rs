// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Reads against tables whose range tombstones reach past their key range: a
//! compaction cuts a tombstone at the next output's first key without widening
//! the range up to it, and the writer widens only tables without rows. Every
//! reader has to find such a tombstone by its own span.

use crate::{
    AbstractTree, AnyTree, Config, InternalValue, ScanSinceEvent, SequenceNumberCounter, Tree,
    ValueType, range_tombstone::RangeTombstone,
};
use alloc::sync::Arc;

/// Appends the operands to the base.
struct Concat;

impl crate::MergeOperator for Concat {
    fn merge(
        &self,
        _key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<crate::UserValue> {
        let mut merged = base.map_or_default(<[u8]>::to_vec);
        for operand in operands {
            merged.extend_from_slice(operand);
        }
        Ok(merged.into())
    }
}

fn open(
    folder: &std::path::Path,
    operator: Option<Arc<dyn crate::MergeOperator>>,
) -> crate::Result<Tree> {
    let AnyTree::Standard(tree) = Config::new(
        folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_merge_operator(operator)
    .open()?
    else {
        panic!("a standard tree");
    };
    Ok(tree)
}

/// Registers a table holding the one row `b` at seqno 4 and the deletion of
/// `[b, q)` at seqno 5.
fn register_reaching_table(tree: &Tree) -> crate::Result<()> {
    let id = tree.get_next_table_id();
    let path = tree
        .config
        .path
        .join(crate::file::TABLES_FOLDER)
        .join(id.to_string());
    let mut writer = crate::table::Writer::new(path.clone(), id, 0, tree.config.fs.clone())?;
    writer.write_range_tombstone(RangeTombstone::new("b".into(), "q".into(), 5));
    writer.write(InternalValue::from_components(
        "b",
        "v",
        4,
        ValueType::Value,
    ))?;
    let (_, checksum) = writer.finish()?.expect("the table is not empty");
    let table = crate::Table::recover(crate::table::RecoverParams::new(
        path,
        checksum,
        id,
        tree.config.fs.clone(),
        tree.config.comparator.clone(),
        tree.config.cache.clone(),
    ))?;
    assert_eq!(
        table.metadata.key_range.max().as_ref(),
        b"b",
        "premise: the tombstone reaches past the key range"
    );
    tree.register_tables(
        &[table],
        None,
        None,
        &[],
        0,
        false,
        &crate::abstract_tree::KeptFiles::default(),
    )
}

/// A scope inside the stretch past the rows, which no table's key range
/// reaches, must still get the deletion.
#[test]
fn scoped_scan_tombstone_past_table_key_range_returns_range_tombstone() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = open(folder.path(), None)?;
    register_reaching_table(&tree)?;

    let got: Vec<ScanSinceEvent> = tree
        .scan_since_seqno_in_range(0, b"n".as_slice()..=b"o".as_slice())?
        .collect();
    assert!(
        got.iter()
            .any(|e| matches!(e, ScanSinceEvent::RangeTombstone { seqno: 5, .. })),
        "the deletion over the scope must be delivered: {got:?}",
    );
    Ok(())
}

/// An operand newer than the deletion resolves over nothing: the base below
/// the deletion is gone. Guards against a merge that picks its sources by their
/// row ranges alone, misses the deletion and brings the deleted base back.
#[test]
fn merge_read_tombstone_past_table_key_range_hides_the_base() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = open(folder.path(), Some(Arc::new(Concat)))?;
    tree.insert("n", "base", 1);
    tree.flush_active_memtable(0)?;
    register_reaching_table(&tree)?;
    tree.merge("n", "+", 6);

    let one = tree.get("n", 7)?;
    assert_eq!(one.as_deref(), Some(&b"+"[..]), "a point read");
    let batch = tree.multi_get(["n"], 7)?;
    assert_eq!(
        batch.first().and_then(|value| value.as_deref()),
        Some(&b"+"[..]),
        "a batched read"
    );
    // The deletion is not in the older snapshot, whose base stays.
    assert_eq!(tree.get("n", 5)?.as_deref(), Some(&b"base"[..]));
    Ok(())
}

/// The keys a columnar scan of `range` returns at `seqno`.
#[cfg(feature = "columnar")]
fn scanned_keys(
    tree: &Tree,
    seqno: crate::SeqNo,
    range: core::ops::RangeInclusive<crate::UserKey>,
) -> crate::Result<Vec<Vec<u8>>> {
    use crate::table::columnar::{COL_USER_KEY, bytes_column_row};

    let mut keys = Vec::new();
    for batch in tree.columnar_scan(&[COL_USER_KEY][..], None, seqno, range)? {
        let batch = batch?;
        let column = batch.columns.first().expect("the key column is projected");
        for row in 0..batch.row_count {
            keys.push(bytes_column_row(&column.data, batch.row_count, row)?.to_vec());
        }
    }
    Ok(keys)
}

/// Each group of a columnar scan is given every deletion over it: one inside
/// the group, one from a group before reaching it, one reaching past it, and
/// none that only lies in the gap before it. Guards against a deletion being
/// used up by the first group it covers.
#[cfg(feature = "columnar")]
#[test]
fn columnar_scan_tombstones_across_groups_hide_the_rows_of_each() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = open(folder.path(), None)?;
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    // Four tables of disjoint ranges, so four groups.
    for keys in ["abc", "ghi", "mno", "stu"] {
        for key in keys.chars() {
            tree.insert(key.to_string(), "v", 1);
        }
        tree.flush_active_memtable(0)?;
    }
    for (start, end, seqno) in [
        ("b", "c", 2),
        ("c", "h", 3),
        ("d", "f", 4),
        ("i", "t", 5),
        ("n", "o", 6),
        ("u", "z", 7),
    ] {
        tree.remove_range(start, end, seqno);
    }

    let range = || crate::UserKey::from("a")..=crate::UserKey::from("z");
    assert_eq!(scanned_keys(&tree, 8, range())?, [b"a", b"h", b"t"]);
    // The last three deletions are not in the older snapshot.
    assert_eq!(
        scanned_keys(&tree, 5, range())?,
        [b"a", b"h", b"i", b"m", b"n", b"o", b"s", b"t", b"u"]
    );
    Ok(())
}

/// A columnar scan drops the rows a deletion covers although the table holding
/// it has no row in the scanned range. Guards against a scan that takes the
/// deletions of the tables it reads rows from only, and returns deleted rows:
/// from one table read on its own, and from tables merged.
#[cfg(feature = "columnar")]
#[test]
fn columnar_scan_tombstone_past_table_key_range_hides_the_rows() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = open(folder.path(), None)?;
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    tree.insert("n", "deleted", 1);
    tree.insert("r", "kept", 1);
    tree.flush_active_memtable(0)?;
    register_reaching_table(&tree)?;

    let range = || crate::UserKey::from("m")..=crate::UserKey::from("s");
    assert_eq!(scanned_keys(&tree, 7, range())?, [b"r"], "one table");
    // The deletion is not in the older snapshot.
    assert_eq!(scanned_keys(&tree, 5, range())?, [b"n", b"r"]);

    tree.insert("o", "newer", 6);
    tree.flush_active_memtable(0)?;
    assert_eq!(
        scanned_keys(&tree, 7, range())?,
        [b"o", b"r"],
        "merged tables"
    );
    Ok(())
}
