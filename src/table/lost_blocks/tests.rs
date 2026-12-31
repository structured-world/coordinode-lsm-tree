#![expect(
    clippy::expect_used,
    reason = "a fixture without the table or the loss it is about fails the test"
)]

use crate::{
    InternalValue, Table, ValueType,
    blob_tree::handle::{BlobIndirection, Stored},
    coding::Encode,
    fs::StdFs,
    table::{RecoverParams, Writer, writer::LinkedFile},
    vlog::ValueHandle,
};
use alloc::sync::Arc;
use test_log::test;

const ROWS: u32 = 200;

fn key(i: u32) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn indirection(i: u32) -> BlobIndirection {
    BlobIndirection {
        vhandle: ValueHandle {
            blob_file_id: 7,
            frame: i,
            index: 0,
        },
        size: 1_000,
        stored: Stored::Frames(500),
    }
}

/// A table of [`ROWS`] rows in many small blocks that lists a blob file, with
/// `value` giving each row its type and bytes.
fn table_of(
    dir: &std::path::Path,
    value: impl Fn(u32) -> (ValueType, Vec<u8>),
) -> crate::Result<Table> {
    let path = dir.join("1");
    let mut writer = Writer::new(path.clone(), 1, 0, Arc::new(StdFs))?.use_data_block_size(256);
    for i in 0..ROWS {
        let (value_type, bytes) = value(i);
        writer.write(InternalValue::from_components(key(i), bytes, 1, value_type))?;
    }
    writer.link_blob_file(LinkedFile {
        blob_file_id: 7,
        len: ROWS as usize,
        bytes: u64::from(ROWS) * 1_000,
        on_disk_bytes: u64::from(ROWS) * 500,
        block_bytes: 0,
        first_key: key(0).into(),
        last_key: key(ROWS - 1).into(),
    });
    let (_, checksum) = writer.finish()?.expect("the table is written");
    open(path, checksum)
}

fn open(path: std::path::PathBuf, checksum: crate::Checksum) -> crate::Result<Table> {
    Table::recover(RecoverParams::new(
        path,
        checksum,
        1,
        Arc::new(StdFs),
        crate::comparator::default_comparator(),
        Arc::new(crate::Cache::with_capacity_bytes(0)),
    ))
}

/// Checks that the block holding `i` alone was found lost, and names it.
fn assert_lost_alone(table: &Table, i: u32) -> crate::Result<()> {
    assert!(table.find_lost_blocks()?);
    let lost = table.lost_blocks().expect("a block is lost");
    assert_eq!(lost.ranges.len(), 1);
    assert!(lost.contains(table.punch_offset_for(&key(i))?));
    assert!(!lost.contains(table.punch_offset_for(&key(i / 2))?));
    let comparator = crate::comparator::default_comparator();
    let ranges = table.damaged_ranges_with(Some(&lost));
    assert!(
        ranges.iter().any(|range| range
            .highest_lost_of(&key(i), comparator.as_ref())
            .is_some()),
        "{ranges:?}"
    );
    Ok(())
}

/// A row whose blob reference does not decode loses its block, whichever way
/// it is malformed: the compaction could not follow the reference either.
#[test]
fn block_with_a_malformed_reference_is_lost() -> crate::Result<()> {
    let whole = indirection(100).encode_into_vec();
    let mut cut = whole.clone();
    cut.pop();
    // The stored word, two bytes, has its kind in the low bits of the first.
    let mut unknown_kind = whole;
    *unknown_kind
        .iter_mut()
        .nth_back(1)
        .expect("a reference has a stored word") |= 3;
    let malformed = [
        (ValueType::Indirection, cut),
        (ValueType::Indirection, unknown_kind),
        (ValueType::Indirection, Vec::new()),
        // A row of one field, its descriptor cut off.
        (ValueType::CellRow, vec![1, 0, 1, 1]),
    ];
    for bad in malformed {
        let dir = tempfile::tempdir()?;
        let table = table_of(dir.path(), |i| {
            if i == 100 {
                bad.clone()
            } else {
                (ValueType::Indirection, indirection(i).encode_into_vec())
            }
        })?;
        assert_lost_alone(&table, 100)?;
    }
    Ok(())
}

/// A block whose last entry does not decode under a valid checksum is lost:
/// taken for the end of the block, the entry would be gone without a mark.
#[test]
fn block_with_an_undecodable_entry_is_lost() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let table = table_of(dir.path(), |_| (ValueType::Value, vec![b'v'; 20]))?;
    let block = usize::try_from(table.punch_offset_for(&key(100))?).expect("a small file");
    // A value type no row has.
    crate::test_forge::forge_undecodable_last_entry(&table.path, block, 0xEE)?;
    assert_lost_alone(&table, 100)
}
