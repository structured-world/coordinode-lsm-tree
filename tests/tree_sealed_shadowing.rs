use lsm_tree::{AbstractTree, Config, SeqNo, SequenceNumberCounter, get_tmp_folder};
use test_log::test;

/// Appends each operand to the base behind a separator, so the operands' order
/// and where one ends and the next begins show in the result.
struct Concat;

impl lsm_tree::MergeOperator for Concat {
    fn merge(
        &self,
        _key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> lsm_tree::Result<lsm_tree::UserValue> {
        let mut merged = base_value.unwrap_or_default().to_vec();
        for operand in operands {
            merged.push(b'|');
            merged.extend_from_slice(operand);
        }
        Ok(merged.into())
    }
}

/// Versions of one key and seqno in two sealed memtables read the same before
/// the flush that merges them, after it, and after a compaction: the newer
/// memtable's come first. Guards against the flush merging the older memtable
/// in front, which brings an overwritten value or a deleted key back and, with
/// a watermark above the seqno, drops the last write for good.
#[test]
fn flush_of_equal_versions_in_two_memtables_keeps_the_last_write() -> lsm_tree::Result<()> {
    for blob in [false, true] {
        for watermark in [0, 2] {
            let folder = get_tmp_folder();
            let tree = Config::new(
                folder.path(),
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_merge_operator(Some(std::sync::Arc::new(Concat)))
            .with_kv_separation(
                blob.then(|| lsm_tree::KvSeparationOptions::default().separation_threshold(1)),
            )
            .open()?;

            tree.insert("deleted", "old", 1);
            tree.insert("merged", "base:", 0);
            tree.merge("merged", "x", 1);
            tree.merge("merged", "y", 1);
            tree.insert("overwritten", "old", 1);
            tree.remove("written", 1);
            assert!(tree.rotate_memtable().is_some());
            tree.remove("deleted", 1);
            tree.merge("merged", "z", 1);
            tree.insert("overwritten", "new", 1);
            tree.insert("written", "new", 1);
            assert!(tree.rotate_memtable().is_some());

            let check = |when: &str| -> lsm_tree::Result<()> {
                for (key, expected) in [
                    ("deleted", None),
                    ("merged", Some("base:|x|y|z")),
                    ("overwritten", Some("new")),
                    ("written", Some("new")),
                ] {
                    assert_eq!(
                        tree.get(key, SeqNo::MAX)?.as_deref(),
                        expected.map(str::as_bytes),
                        "{key} {when} (blob: {blob}, watermark: {watermark})"
                    );
                }
                Ok(())
            };
            check("in the memtables")?;
            {
                let flush_lock = tree.get_flush_lock();
                assert!(tree.flush(&flush_lock, watermark)?.is_some());
            }
            check("after the flush")?;
            tree.major_compact(u64::MAX, watermark)?;
            check("after a compaction")?;
        }
    }
    Ok(())
}

#[test]
fn tree_sealed_memtable_tombstone_shadowing() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();

    let path = folder.path();

    let tree = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;

    tree.insert("a", "123", 0);
    assert!(tree.contains_key("a", SeqNo::MAX)?);

    tree.flush_active_memtable(0)?;

    tree.remove("a", 1);
    assert!(!tree.contains_key("a", SeqNo::MAX)?);

    tree.rotate_memtable().unwrap();

    assert!(!tree.contains_key("a", SeqNo::MAX)?);

    {
        let flush_lock = tree.get_flush_lock();
        assert!(tree.flush(&flush_lock, 0)?.unwrap() > 0);
    }

    assert!(!tree.contains_key("a", SeqNo::MAX)?);

    tree.major_compact(u64::MAX, 2)?;

    assert!(!tree.contains_key("a", SeqNo::MAX)?);

    Ok(())
}
