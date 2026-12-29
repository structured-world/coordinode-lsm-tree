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
    // One or two keys are read one by one: a batch takes three.
    let batch = tree.multi_get(["n", "y", "z"], 7)?;
    let batch: Vec<Option<&[u8]>> = batch.iter().map(Option::as_deref).collect();
    assert_eq!(batch, [Some(&b"+"[..]), None, None], "a batched read");
    // The deletion is not in the older snapshot, whose base stays.
    assert_eq!(tree.get("n", 5)?.as_deref(), Some(&b"base"[..]));
    Ok(())
}

/// The tables a merge of `n` at `seqno` looks into, by their highest seqnos,
/// each taken as holding no version of the key.
fn tables_looked_into(tree: &Tree, seqno: crate::SeqNo) -> crate::Result<Vec<crate::SeqNo>> {
    let version = tree.get_version_for_snapshot(crate::MAX_SEQNO)?;
    let mut walk = crate::range::MergeWalk::new(&version, b"n", seqno);
    let mut seen = Vec::new();
    while let Some(next) = walk.next_table() {
        seen.push(next.table.get_highest_seqno());
        walk.take_table(core::iter::empty())?;
    }
    Ok(seen)
}

/// A merge looks into no table that lies whole below its base, whether that is
/// a row in the memtable or a deletion in a table: neither for rows nor for
/// deletions. Guards against every table with a deletion being searched before
/// the base is known.
#[test]
fn merge_read_over_a_newer_base_looks_into_no_older_table() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let tree = open(folder.path(), Some(Arc::new(Concat)))?;
    for seqno in 1..=3 {
        tree.insert("a", "v", seqno);
        tree.remove_range("m", "o", seqno);
        tree.insert("z", "v", seqno);
        tree.flush_active_memtable(0)?;
    }
    assert_eq!(
        tables_looked_into(&tree, 10)?,
        [3],
        "its deletion hides the older two"
    );
    assert_eq!(tables_looked_into(&tree, 3)?, [3, 2], "3 is not visible");

    tree.merge("n", "+", 4);
    assert_eq!(tables_looked_into(&tree, 10)?, [3], "an operand is no base");
    tree.insert("n", "base", 5);
    tree.merge("n", "+", 6);
    assert_eq!(tables_looked_into(&tree, 10)?, [] as [crate::SeqNo; 0]);
    assert_eq!(tree.get("n", 10)?.as_deref(), Some(&b"base+"[..]));
    assert_eq!(tree.get("n", 5)?.as_deref(), Some(&b"+"[..]));
    Ok(())
}

/// Merges over deletions spread between tables and memtables read as the
/// history says at every snapshot, whatever source holds the newest deletion:
/// the operands above the newest visible base or deletion, over that base.
/// Guards against a source left out that still hides or holds something.
#[test]
fn merge_read_over_deletions_in_any_source_reads_the_history_at_every_seqno() -> crate::Result<()> {
    // `b`ase, `o`perand and `d`eletion, one per seqno from 1 on; a table ends
    // after `|`.
    for history in [
        "bo|d|o|o",
        "b|o|do",
        "bd|o|bo",
        "b|d|b|oo",
        "bo|od|o",
        "d|b|d|o|",
        "b|o|o|d|",
        "dbo|do|bo",
    ] {
        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), Some(Arc::new(Concat)))?;
        let mut seqno = 0;
        let mut value: Option<Vec<u8>> = None;
        let mut expected = Vec::new();
        for step in history.chars() {
            if step == '|' {
                tree.flush_active_memtable(0)?;
                continue;
            }
            seqno += 1;
            let written = seqno.to_string();
            match step {
                'b' => {
                    tree.insert("n", written.as_str(), seqno);
                    value = Some(written.into_bytes());
                }
                'o' => {
                    tree.merge("n", written.as_str(), seqno);
                    value
                        .get_or_insert_default()
                        .extend_from_slice(written.as_bytes());
                }
                _ => {
                    tree.remove_range("m", "o", seqno);
                    value = None;
                }
            }
            expected.push((seqno + 1, value.clone()));
        }
        for (snapshot, value) in expected {
            assert_eq!(
                tree.get("n", snapshot)?.as_deref(),
                value.as_deref(),
                "{history} at {snapshot}"
            );
            // One or two keys are read one by one: a batch takes three.
            let batch = tree.multi_get(["n", "y", "z"], snapshot)?;
            let batch: Vec<Option<&[u8]>> = batch.iter().map(Option::as_deref).collect();
            assert_eq!(
                batch,
                [value.as_deref(), None, None],
                "{history} at {snapshot}, batched"
            );
        }
    }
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

/// Orders keys by their bytes and counts how often it is asked.
#[cfg(feature = "columnar")]
#[derive(Default)]
struct Counting(core::sync::atomic::AtomicUsize);

#[cfg(feature = "columnar")]
impl crate::UserComparator for Counting {
    fn name(&self) -> &'static str {
        "counting"
    }

    fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
        self.0.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        a.cmp(b)
    }
}

/// A columnar scan takes the deletions of a table when it comes to the keys
/// they cover: a caller who stops at the first batch does not pay for those of
/// every table in the range. Guards against all of them being gathered and
/// sorted as the scan is made.
#[cfg(feature = "columnar")]
#[test]
fn columnar_scan_stopped_at_its_first_batch_leaves_later_tombstones_alone() -> crate::Result<()> {
    use core::sync::atomic::Ordering::Relaxed;

    const TABLES: u32 = 32;
    const TOMBSTONES: u32 = 256;

    let folder = tempfile::tempdir()?;
    let comparator = Arc::new(Counting::default());
    let AnyTree::Standard(tree) = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .comparator(comparator.clone())
    .open()?
    else {
        panic!("a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    // Disjoint tables, each with a row at both ends and its deletions between.
    for table in 0..TABLES {
        let key = |at: u32| (table * 10_000 + at).to_be_bytes();
        tree.insert(key(0), "v", 1);
        tree.insert(key(9_999), "v", 1);
        for i in 1..=TOMBSTONES {
            tree.remove_range(key(i * 4), key(i * 4 + 1), 2);
        }
        tree.flush_active_memtable(0)?;
    }

    comparator.0.store(0, Relaxed);
    let mut scan = tree.columnar_scan(
        &[crate::table::columnar::COL_USER_KEY][..],
        None,
        crate::MAX_SEQNO,
        ..,
    )?;
    let first = scan.next().expect("a batch")?;
    assert_eq!(first.row_count, 2);
    let compared = comparator.0.load(Relaxed);
    assert!(
        compared < (TABLES * TOMBSTONES / 4) as usize,
        "{compared} comparisons before the second table"
    );
    let rest: u32 = scan
        .map(|batch| batch.map(|batch| batch.row_count))
        .sum::<crate::Result<_>>()?;
    assert_eq!(rest, 2 * (TABLES - 1));
    Ok(())
}

/// Orders keys by their bytes, and panics once when its countdown runs out.
#[cfg(feature = "columnar")]
#[derive(Default)]
struct PanicsOnce(core::sync::atomic::AtomicUsize);

#[cfg(feature = "columnar")]
impl crate::UserComparator for PanicsOnce {
    fn name(&self) -> &'static str {
        "panics-once"
    }

    fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
        use core::sync::atomic::Ordering::Relaxed;

        // Zero is not armed.
        let left = self.0.load(Relaxed);
        if left > 0 {
            self.0.store(left - 1, Relaxed);
            assert!(left > 1, "the comparator panics");
        }
        a.cmp(b)
    }
}

/// A columnar scan asked on after a panic of the comparator was caught refuses,
/// wherever in it the panic came. Guards against a scan going on without the
/// deletions or the rows the step had taken out: rows shown that are deleted,
/// or an end with rows left.
#[cfg(feature = "columnar")]
#[test]
fn columnar_scan_resumed_after_a_comparator_panic_returns_an_error() -> crate::Result<()> {
    use core::sync::atomic::Ordering::Relaxed;

    let folder = tempfile::tempdir()?;
    let comparator = Arc::new(PanicsOnce::default());
    let AnyTree::Standard(tree) = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .comparator(comparator.clone())
    .open()?
    else {
        panic!("a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    // Disjoint tables, and two that overlap and are merged.
    for keys in ["abc", "ghi", "mno", "np"] {
        for key in keys.chars() {
            tree.insert(key.to_string(), "v", 1);
        }
        tree.flush_active_memtable(0)?;
    }
    // One deletion reaching over all groups, and one of its own in the last.
    tree.remove_range("b", "o", 2);
    tree.remove_range("p", "q", 3);

    let mut panics = 0;
    for countdown in 1.. {
        let mut scan = tree.columnar_scan(
            &[crate::table::columnar::COL_USER_KEY][..],
            None,
            crate::MAX_SEQNO,
            ..,
        )?;
        comparator.0.store(countdown, Relaxed);
        let mut rows = 0;
        let panicked = loop {
            match std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| scan.next())) {
                Ok(Some(batch)) => rows += batch?.row_count,
                Ok(None) => break false,
                Err(_) => break true,
            }
        };
        comparator.0.store(0, Relaxed);
        if !panicked {
            assert_eq!(rows, 2, "`a` and `o` are left");
            break;
        }
        panics += 1;
        for _ in 0..2 {
            let resumed = scan.next();
            assert!(
                matches!(resumed, Some(Err(crate::Error::Io(_)))),
                "panicked at comparison {countdown}, then: {resumed:?}"
            );
        }
    }
    assert!(panics > 10, "premise: the scan compares keys: {panics}");
    Ok(())
}

/// A columnar scan returns the keys a row scan does, at every snapshot and
/// over any range, where each table has deletions of its own and the memtable
/// has some over all of them. Guards against one lost, or left over, as the
/// scan goes from table to table: with the tables disjoint, each read on its
/// own, and with their deletions reaching over others, which are then merged.
#[cfg(feature = "columnar")]
#[test]
fn columnar_scan_over_tables_with_their_own_tombstones_returns_what_a_row_scan_does()
-> crate::Result<()> {
    use crate::Guard;

    const TABLES: u32 = 12;

    let key = |at: u32| crate::UserKey::from(at.to_be_bytes());
    for disjoint in [true, false] {
        let folder = tempfile::tempdir()?;
        let tree = open(folder.path(), None)?;
        tree.update_runtime_config(|cfg| cfg.columnar = true)?;
        // Rows of table `t` lie in `t * 10..t * 10 + 10`; the last ones, and
        // the deletions spread over all tables, stay in the memtable.
        let mut seqno = 1;
        for table in 0..TABLES {
            for at in 0..10 {
                tree.insert(key(table * 10 + at), "v", seqno);
                seqno += 1;
            }
            let in_memtable = table == TABLES - 1;
            for i in 0..4 {
                let (start, len) = if disjoint && !in_memtable {
                    (table * 10 + 1 + i * 2, 1)
                } else {
                    ((table * 37 + i * 29) % 118, 1 + (table + i) % 4 * 11)
                };
                tree.remove_range(key(start), key(start + len), seqno);
                seqno += 1;
            }
            if !in_memtable {
                tree.flush_active_memtable(0)?;
            }
        }
        if disjoint {
            let scan = tree.columnar_scan(
                &[crate::table::columnar::COL_USER_KEY][..],
                None,
                crate::MAX_SEQNO,
                ..,
            )?;
            assert!(
                scan.count() > 6,
                "premise: the scan goes from table to table, a batch from each"
            );
        }

        for (lo, hi) in [(0, 200), (0, 9), (13, 57), (45, 45), (60, 119)] {
            for snapshot in 0..=seqno {
                let mut rows = Vec::new();
                for row in tree.range(key(lo)..=key(hi), snapshot, None) {
                    rows.push(row.key()?.to_vec());
                }
                assert_eq!(
                    scanned_keys(&tree, snapshot, key(lo)..=key(hi))?,
                    rows,
                    "disjoint {disjoint}, {lo}..={hi} at {snapshot}"
                );
            }
        }
    }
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
