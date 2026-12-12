// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! A table a columnar batch tore is removed when the ingestion finishes,
//! also on a backend that refuses to unlink a file still held open.

use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, StdFs};
use crate::table::columnar::{Column, ColumnBatch, TypeTag, entries_to_column_batch};
use crate::{AbstractTree, AnyTree, Config, InternalValue, SequenceNumberCounter, ValueType};
use alloc::sync::Arc;

/// A batch of keys `a` and `b` whose value is one bytes sub-column of rows
/// `len` bytes long, of bytes no codec shrinks, so the rows reach the file as
/// the batch is submitted.
fn bytes_batch(a: &[u8], b: &[u8], len: usize) -> ColumnBatch {
    let mut batch = entries_to_column_batch(&[
        InternalValue::from_components(a, b"ignored", 0, ValueType::Value),
        InternalValue::from_components(b, b"ignored", 0, ValueType::Value),
    ])
    .expect("transpose");
    batch.columns.pop();
    let mut data = alloc::vec::Vec::new();
    for off in [0, len, 2 * len] {
        data.extend_from_slice(&u32::try_from(off).expect("row fits").to_le_bytes());
    }
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    data.extend((0..2 * len).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()[0]
    }));
    batch.columns.push(Column {
        column_id: 3,
        type_tag: TypeTag::Bytes,
        validity: None,
        data: data.into(),
    });
    batch
}

/// The table files in `folder` that hold bytes.
///
/// The length is read from the file itself: on Windows a directory entry's
/// metadata is the listing's snapshot, which still says 0 for a file another
/// handle is writing.
fn written_table_files(folder: &std::path::Path) -> alloc::vec::Vec<std::path::PathBuf> {
    std::fs::read_dir(folder.join("tables")).map_or_default(|dir| {
        dir.filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|path| std::fs::metadata(path).is_ok_and(|m| m.len() > 0))
            .collect()
    })
}

/// Asserts that every path in `tables` is gone. A table truncated rather than
/// removed would still be found here; the empty files the table file pool
/// makes ahead of its claims are not tables and are not looked at.
fn assert_removed(tables: &[std::path::PathBuf]) {
    let left: alloc::vec::Vec<&std::path::PathBuf> =
        tables.iter().filter(|path| path.exists()).collect();
    assert!(left.is_empty(), "tables left on disk: {left:?}");
}

/// A write fails part way through a batch, and the ingestion's finish refuses
/// the torn table: its file goes even where the backend will not unlink a
/// file the table writer still holds open, as Windows does.
#[test]
fn a_torn_table_is_removed_where_open_files_cannot_be_unlinked() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    injector.refuse_removing_open_files();
    let any = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(fault))
    .table_target_size(64 << 20)
    .open()?;
    let AnyTree::Standard(tree) = &any else {
        panic!("expected standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.zone_map = true;
    })
    .expect("enable columnar");

    let mut ingest = any.ingestion()?;
    // The first row reaches the file and the write of the second fails.
    injector.arm(
        FaultRule::new(FaultOp::Write, Fault::Error(crate::io::ErrorKind::Other))
            .on_path("tables")
            .skip(1),
    );
    let failed = ingest.write_columnar_batch(&bytes_batch(b"a0", b"a1", 4 << 20));
    injector.clear();
    assert!(failed.is_err(), "the write of a0 and a1 fails");
    let torn = written_table_files(folder.path());
    assert!(
        !torn.is_empty(),
        "the torn table must hold bytes before the finish"
    );

    let finished = ingest.finish();
    assert!(
        matches!(finished, Err(crate::Error::IncompleteBatch)),
        "got {finished:?}",
    );
    assert_removed(&torn);
    Ok(())
}

/// A columnar batch buffered after a row starts the next table when the
/// ingestion finishes. Should opening that table fail, the batch fails
/// before it tears anything, and the table holding the row, which will now
/// never finish, goes with the error rather than staying on disk without its
/// end.
#[test]
fn a_finish_that_fails_before_a_batch_tears_removes_the_table_it_was_writing() -> crate::Result<()>
{
    let folder = crate::get_tmp_folder();
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    let any = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(fault))
    .table_target_size(64 << 20)
    .open()?;
    let AnyTree::Standard(tree) = &any else {
        panic!("expected standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.zone_map = true;
    })
    .expect("enable columnar");

    let mut ingest = any.ingestion()?;
    // A row no codec shrinks, so its table holds bytes on disk.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let row: alloc::vec::Vec<u8> = (0..1 << 20)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect();
    ingest.write(b"a".to_vec(), row)?;
    // A small batch stays buffered until the finish writes it out.
    ingest.write_columnar_batch(&bytes_batch(b"b0", b"b1", 8))?;
    let rows = written_table_files(folder.path());
    assert!(
        !rows.is_empty(),
        "the row's table must hold bytes before the finish"
    );

    injector.arm(
        FaultRule::new(FaultOp::Open, Fault::Error(crate::io::ErrorKind::Other)).on_path("tables"),
    );
    let finished = ingest.finish();
    injector.clear();
    assert!(finished.is_err(), "opening the batch's table fails");
    assert_removed(&rows);
    assert_eq!(any.len(crate::SeqNo::MAX, None)?, 0);
    Ok(())
}
