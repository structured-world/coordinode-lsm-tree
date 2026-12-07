// Rows written as cells inside a write batch: applied with the batch's other
// entries at its seqno, or refused with nothing of the batch written.

use lsm_tree::{
    AbstractTree, AnyTree, BlobTree, Config, KvSeparationOptions, SeqNo, SequenceNumberCounter,
    WriteBatch,
    blob_tree::field_row::{Cell, FIRST_FIELD_COLUMN, Field, RESERVED_COLUMNS, TypeTag},
    get_tmp_folder,
    table::column_type::{ByteOrder, Number, NumberKind},
};
use test_log::test;

/// Cells at or above this many bytes go to a blob file at flush.
const THRESHOLD: u32 = 64;

/// The column of a row's first field.
const STATUS: u16 = FIRST_FIELD_COLUMN;
/// The column of a row's second field.
const BODY: u16 = FIRST_FIELD_COLUMN + 1;

fn open(path: &std::path::Path) -> lsm_tree::Result<BlobTree> {
    let tree = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(THRESHOLD),
    ))
    .blob_compression(lsm_tree::CompressionType::None)
    .open()?;
    let AnyTree::Blob(tree) = tree else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    Ok(tree)
}

/// The logical value a plain read returns for a row of byte fields.
fn framed(cells: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for cell in cells {
        out.extend_from_slice(&u32::try_from(cell.len()).expect("small cell").to_le_bytes());
        out.extend_from_slice(cell);
    }
    out
}

/// A batch holding a row of cells and, on another key, a put and a delete of
/// it is refused as a whole: the row is not readable at any snapshot, before
/// a reopen or after one. Guards a caller committing its batch per tree
/// against a refused batch leaving its rows of cells behind.
#[test]
fn a_refused_batch_leaves_its_cell_row_unwritten() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    {
        let tree = open(folder.path())?;
        let mut batch = WriteBatch::new();
        batch.insert_cells("a", &[Field::bytes(STATUS, b"draft")])?;
        batch.insert("b", "put");
        batch.remove("b");

        let refused = tree.apply_batch(batch, 1);
        assert!(
            matches!(refused, Err(lsm_tree::Error::MixedOperationBatch)),
            "{refused:?}"
        );
        for seqno in [0, 1, 2, SeqNo::MAX] {
            assert!(tree.get("a", seqno)?.is_none(), "at {seqno}");
            assert!(tree.get_cells("a", seqno)?.is_none(), "at {seqno}");
            assert!(tree.get("b", seqno)?.is_none(), "at {seqno}");
        }
        // Something to persist, so the reopen reads a flushed table.
        tree.insert("c", "kept", 2);
        tree.flush_active_memtable(0)?;
    }
    let tree = open(folder.path())?;
    assert_eq!(tree.get("c", SeqNo::MAX)?.as_deref(), Some(&b"kept"[..]));
    assert!(tree.get("a", SeqNo::MAX)?.is_none());
    assert!(tree.get_cells("a", SeqNo::MAX)?.is_none());
    Ok(())
}

/// A row of cells, plain puts and a coverage mark in one batch read at the
/// batch's seqno and none below it; after a flush the row's heavy field lies
/// in a blob file and its light one inline, and both read back.
#[test]
fn a_cell_row_applies_with_the_batch_at_its_seqno() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open(folder.path())?;
    let body = vec![b'b'; 1_000];
    let mut batch = WriteBatch::new();
    batch.insert_cells(
        "doc",
        &[Field::bytes(BODY, &body), Field::bytes(STATUS, b"draft")],
    )?;
    batch.insert("x", "1");
    batch.insert("y", "2");
    batch.insert("journal/covered", "5");
    assert_eq!(batch.len(), 4);
    tree.apply_batch(batch, 5)?;

    for key in ["doc", "x", "y", "journal/covered"] {
        assert!(tree.get(key, 5)?.is_none(), "{key} below the batch's seqno");
        assert!(tree.get(key, 6)?.is_some(), "{key} at the batch's seqno");
    }
    assert_eq!(
        tree.get("doc", 6)?.as_deref(),
        Some(&framed(&[b"draft", &body])[..])
    );

    tree.flush_active_memtable(0)?;
    assert_eq!(tree.blob_file_count(), 1, "the heavy field is separated");
    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("the row");
    let fields = row.fields()?;
    assert_eq!(fields.len(), 2);
    assert_eq!(fields[0].column, STATUS);
    assert_eq!(fields[0].cell, Cell::Value(b"draft"));
    assert_eq!(fields[1].column, BODY);
    assert!(matches!(fields[1].cell, Cell::Ref(_)), "{:?}", fields[1]);
    assert_eq!(row.resolve(BODY)?.as_deref(), Some(&body[..]));
    assert_eq!(
        tree.get("doc", SeqNo::MAX)?.as_deref(),
        Some(&framed(&[b"draft", &body])[..])
    );
    assert_eq!(tree.get("x", SeqNo::MAX)?.as_deref(), Some(&b"1"[..]));
    Ok(())
}

/// A row of cells with any other kind of entry for the same key is refused,
/// and nothing of the batch is written: both take the batch's seqno, and
/// neither would shadow the other.
#[test]
fn a_cell_row_with_another_entry_for_its_key_is_refused() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open(folder.path())?;
    let others: [fn(&mut WriteBatch); 4] = [
        |batch| batch.insert("doc", "plain"),
        |batch| batch.remove("doc"),
        |batch| batch.remove_weak("doc"),
        |batch| batch.merge("doc", "operand"),
    ];
    for (i, other) in others.iter().enumerate() {
        let mut batch = WriteBatch::new();
        batch.insert("unrelated", "kept out too");
        batch.insert_cells("doc", &[Field::bytes(STATUS, b"draft")])?;
        other(&mut batch);
        let refused = tree.apply_batch(batch, 1);
        assert!(
            matches!(refused, Err(lsm_tree::Error::MixedOperationBatch)),
            "case {i}: {refused:?}"
        );
        assert!(tree.get("doc", SeqNo::MAX)?.is_none(), "case {i}");
        assert!(tree.get("unrelated", SeqNo::MAX)?.is_none(), "case {i}");
    }
    // The same entries in the other order are refused alike.
    let mut batch = WriteBatch::new();
    batch.remove("doc");
    batch.insert_cells("doc", &[Field::bytes(STATUS, b"draft")])?;
    assert!(matches!(
        tree.apply_batch(batch, 1),
        Err(lsm_tree::Error::MixedOperationBatch)
    ));
    assert!(tree.get("doc", SeqNo::MAX)?.is_none());
    Ok(())
}

/// A reference is refused when it is added to a batch, which leaves the batch
/// as it was: whether its object is still held is known only when the row is
/// written.
#[test]
fn a_reference_added_to_a_batch_is_refused() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open(folder.path())?;
    let body = vec![b'b'; 1_000];
    tree.insert_cells("doc", &[Field::bytes(BODY, &body)], 0)?;
    tree.flush_active_memtable(0)?;
    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("the row");
    let body_ref = row.fields()?[0];
    assert!(matches!(body_ref.cell, Cell::Ref(_)));

    let mut batch = WriteBatch::new();
    let refused = batch.insert_cells("doc", &[Field::bytes(STATUS, b"final"), body_ref]);
    assert!(
        matches!(refused, Err(lsm_tree::Error::BlobRef(_))),
        "{refused:?}"
    );
    assert!(batch.is_empty());
    Ok(())
}

/// A malformed row is refused when it is added, the batch left as it was: a
/// reserved column, two fields in one column, a fixed-width field of another
/// width, a column below the field ids.
#[test]
fn a_malformed_row_is_refused_when_added() -> lsm_tree::Result<()> {
    let u32_le = TypeTag::Number(Number::new(NumberKind::Unsigned, 4, ByteOrder::Little)?);
    let narrow = [Field {
        column: STATUS,
        tag: u32_le,
        cell: Cell::Value(b"abc"),
    }];
    let reserved = [Field::bytes(RESERVED_COLUMNS, b"a")];
    let twice = [Field::bytes(STATUS, b"a"), Field::bytes(STATUS, b"b")];
    let intrinsic = [Field::bytes(0, b"a")];
    let mut batch = WriteBatch::new();
    for (name, fields) in [
        ("reserved", &reserved[..]),
        ("twice", &twice[..]),
        ("narrow", &narrow[..]),
        ("intrinsic", &intrinsic[..]),
    ] {
        let refused = batch.insert_cells("doc", fields);
        assert!(
            matches!(refused, Err(lsm_tree::Error::CellRow(_))),
            "{name}: {refused:?}"
        );
        assert!(batch.is_empty(), "{name}");
    }
    Ok(())
}

/// A row of cells written through a batch is charged to the write accounting
/// as `insert_cells` charges it, the key and its fields' bytes, not the row's
/// encoding; a refused batch charges nothing.
#[cfg(feature = "metrics")]
#[test]
fn a_cell_row_in_a_batch_is_charged_as_insert_cells_charges_it() -> lsm_tree::Result<()> {
    let body = vec![b'b'; 1_000];
    let fields = [Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)];

    let direct_folder = get_tmp_folder();
    let direct = open(direct_folder.path())?;
    direct.insert_cells("doc", &fields, 0)?;

    let batched_folder = get_tmp_folder();
    let batched = open(batched_folder.path())?;
    let mut refused = WriteBatch::new();
    refused.insert_cells("doc", &fields)?;
    refused.remove("doc");
    assert!(batched.apply_batch(refused, 0).is_err());
    assert_eq!(batched.metrics().accepted_writes().values, 0);
    let mut batch = WriteBatch::new();
    batch.insert_cells("doc", &fields)?;
    batched.apply_batch(batch, 0)?;

    let (direct, batched) = (
        direct.metrics().accepted_writes(),
        batched.metrics().accepted_writes(),
    );
    assert_eq!(batched.values, 1);
    assert_eq!(batched.payload_bytes, direct.payload_bytes);
    assert_eq!(batched.payload_bytes, (3 + 5 + body.len()) as u64);
    Ok(())
}

/// A batch whose entries cannot be built (an empty key, which an entry's
/// constructor refuses with a panic) charges nothing to the write accounting:
/// a caller that catches the panic sees counters for writes that happened.
#[cfg(feature = "metrics")]
#[test]
fn a_batch_that_panics_while_building_charges_nothing() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = open(folder.path())?;
    let mut batch = WriteBatch::new();
    batch.insert_cells("doc", &[Field::bytes(STATUS, b"draft")])?;
    batch.insert("", "no key");
    let applied =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| tree.apply_batch(batch, 0)));
    assert!(applied.is_err(), "an empty key panics");
    let accepted = tree.metrics().accepted_writes();
    assert_eq!((accepted.values, accepted.payload_bytes), (0, 0));
    assert!(tree.get("doc", SeqNo::MAX)?.is_none());
    Ok(())
}

/// A batch holding a row of cells is refused by a standard tree, which writes
/// nothing of it: only a blob tree stores rows of cells.
#[test]
fn a_standard_tree_refuses_a_batch_with_a_cell_row() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    let mut batch = WriteBatch::new();
    batch.insert("plain", "value");
    batch.insert_cells("doc", &[Field::bytes(STATUS, b"draft")])?;
    let refused = tree.apply_batch(batch, 0);
    assert!(
        matches!(refused, Err(lsm_tree::Error::FeatureUnsupported(_))),
        "{refused:?}"
    );
    assert!(tree.get("plain", SeqNo::MAX)?.is_none());
    assert!(tree.get("doc", SeqNo::MAX)?.is_none());
    Ok(())
}
